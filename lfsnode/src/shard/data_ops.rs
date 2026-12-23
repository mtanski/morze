//! Hardlink, reflink, perms/settings, append, seal, and extent-replacement
//! operations for [`ShardEngine`].

use crate::model::{
    DirSettings, FileExtent, FsError, Inode, InodeKind, InodeMeta, ResolvedDirSettings,
};
use crate::shard::{
    slice_extents_for_reflink, validate_extent_ranges, validate_reflink_extents, ShardEngine,
};
use crate::shard_table::InodeId;
use crate::traits::ShardStore;
use crate::wal::WalOp;

impl ShardEngine {
    pub fn hardlink(
        &mut self,
        src_inode: InodeId,
        dst_parent: InodeId,
        dst_name: &str,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let src = self.stat(src_inode)?;
        if src.kind != InodeKind::File {
            return Err(FsError::NotAFile(src_inode));
        }
        let _ = src.nlink.checked_add(1).ok_or_else(|| {
            FsError::InvalidState(format!("nlink overflow on inode {src_inode}"))
        })?;
        let dst = self.stat(dst_parent)?;
        if dst.kind != InodeKind::Dir {
            return Err(FsError::NotADir(dst_parent));
        }
        if self
            .dir_entries
            .contains_key(&(dst_parent, dst_name.to_string()))
        {
            return Err(FsError::AlreadyExists {
                parent: dst_parent,
                name: dst_name.to_string(),
            });
        }
        self.commit_wal(
            WalOp::Hardlink {
                src_inode,
                dst_parent,
                dst_name: dst_name.to_string(),
                now_ms,
            },
            store,
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn reflink(
        &mut self,
        src_inode: InodeId,
        dst_parent: InodeId,
        dst_name: &str,
        src_offset: u64,
        len: Option<u64>,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<InodeId, FsError> {
        let src = self.stat(src_inode)?;
        if src.kind != InodeKind::File {
            return Err(FsError::NotAFile(src_inode));
        }
        let _ = slice_extents_for_reflink(&src.extents, src.meta.size, src_offset, len)?;
        let dst = self.stat(dst_parent)?;
        if dst.kind != InodeKind::Dir {
            return Err(FsError::NotADir(dst_parent));
        }
        if self
            .dir_entries
            .contains_key(&(dst_parent, dst_name.to_string()))
        {
            return Err(FsError::AlreadyExists {
                parent: dst_parent,
                name: dst_name.to_string(),
            });
        }
        let prev_next = self.next_inode;
        let dst_inode = self.alloc_inode()?;
        let op = WalOp::Reflink {
            src_inode,
            dst_parent,
            dst_name: dst_name.to_string(),
            dst_inode,
            src_offset,
            len,
            now_ms,
        };
        if let Err(e) = self.commit_wal(op, store) {
            self.next_inode = prev_next;
            return Err(e);
        }
        Ok(dst_inode)
    }

    pub fn mark_extents_shared(
        &mut self,
        inode: InodeId,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<Inode, FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        if node.extents.iter().any(|e| !e.sealed) {
            return Err(FsError::InvalidState(format!(
                "cannot mark unsealed extents shared on inode {inode}"
            )));
        }
        self.commit_wal(WalOp::MarkExtentsShared { inode, now_ms }, store)?;
        Ok(self.stat(inode)?.clone())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_reflink(
        &mut self,
        parent: InodeId,
        name: &str,
        meta: InodeMeta,
        extents: Vec<FileExtent>,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<InodeId, FsError> {
        let p = self.stat(parent)?;
        if p.kind != InodeKind::Dir {
            return Err(FsError::NotADir(parent));
        }
        if self.dir_entries.contains_key(&(parent, name.to_string())) {
            return Err(FsError::AlreadyExists {
                parent,
                name: name.to_string(),
            });
        }
        let (_, shared_extents) = validate_reflink_extents(&extents)?;
        let prev_next = self.next_inode;
        let inode = self.alloc_inode()?;
        let op = WalOp::CreateReflink {
            parent,
            name: name.to_string(),
            inode,
            meta,
            extents: shared_extents,
            now_ms,
        };
        if let Err(e) = self.commit_wal(op, store) {
            self.next_inode = prev_next;
            return Err(e);
        }
        Ok(inode)
    }

    pub fn set_perms(
        &mut self,
        inode: InodeId,
        uid: u32,
        gid: u32,
        mode: u16,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let _ = self.stat(inode)?;
        self.commit_wal(
            WalOp::SetPerms {
                inode,
                uid,
                gid,
                mode,
                now_ms,
            },
            store,
        )?;
        Ok(())
    }

    pub fn set_dir_settings(
        &mut self,
        inode: InodeId,
        settings: DirSettings,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let _ = self.stat(inode)?;
        self.commit_wal(
            WalOp::SetDirSettings {
                inode,
                settings,
                now_ms,
            },
            store,
        )?;
        Ok(())
    }

    pub fn get_dir_settings(&self, inode: InodeId) -> Result<ResolvedDirSettings, FsError> {
        let mut chain = Vec::new();
        let mut cur = Some(inode);
        while let Some(id) = cur {
            let node = self.stat(id)?;
            if let Some(ref s) = node.settings {
                chain.push(s);
            }
            cur = node.parent;
        }
        let mut resolved = ResolvedDirSettings::default();
        for s in chain.into_iter().rev() {
            resolved.merge_over(s);
        }
        Ok(resolved)
    }

    pub fn commit_rolling_append(
        &mut self,
        inode: InodeId,
        extent: FileExtent,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<u64, FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        if extent.file_offset != node.meta.size {
            return Err(FsError::InvalidAppendOffset {
                expected: node.meta.size,
                got: extent.file_offset,
            });
        }
        let (new_size, _) = validate_extent_ranges(&extent)?;
        self.commit_wal(
            WalOp::CommitRollingAppend {
                inode,
                extent,
                new_size,
                now_ms,
            },
            store,
        )?;
        Ok(new_size)
    }

    pub fn commit_tail_append(
        &mut self,
        inode: InodeId,
        expected_offset: u64,
        added_len: u64,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<u64, FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        if expected_offset != node.meta.size {
            return Err(FsError::InvalidAppendOffset {
                expected: node.meta.size,
                got: expected_offset,
            });
        }
        let tail = node.extents.last().ok_or(FsError::TailSealed(inode))?;
        if tail.sealed {
            return Err(FsError::TailSealed(inode));
        }
        let new_tail_len = tail.len.checked_add(added_len).ok_or_else(|| {
            FsError::InvalidState(format!(
                "tail length overflow for inode {inode}: {} + {added_len}",
                tail.len
            ))
        })?;
        let _ = tail.chunk_offset.checked_add(new_tail_len).ok_or_else(|| {
            FsError::InvalidState(format!(
                "tail chunk range overflow for inode {inode}: {} + {new_tail_len}",
                tail.chunk_offset
            ))
        })?;
        let new_size = node.meta.size.checked_add(added_len).ok_or_else(|| {
            FsError::InvalidState(format!(
                "file size overflow for inode {inode}: {} + {added_len}",
                node.meta.size
            ))
        })?;
        self.commit_wal(
            WalOp::CommitTailAppend {
                inode,
                new_tail_len,
                new_size,
                now_ms,
            },
            store,
        )?;
        Ok(new_size)
    }

    pub fn seal_file(
        &mut self,
        inode: InodeId,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        self.commit_wal(WalOp::SealFile { inode, now_ms }, store)?;
        Ok(())
    }

    pub fn replace_extents(
        &mut self,
        inode: InodeId,
        expected_extents_len: usize,
        new_extents: Vec<FileExtent>,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<Vec<FileExtent>, FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        if node.extents.iter().any(|e| !e.sealed) {
            return Err(FsError::InvalidState(format!(
                "cannot replace extents on inode {inode}: unsealed extent present"
            )));
        }
        if node.extents.len() != expected_extents_len {
            return Err(FsError::InvalidState(format!(
                "extent count mismatch on inode {inode}: expected {expected_extents_len}, got {}",
                node.extents.len()
            )));
        }
        for ext in &new_extents {
            validate_extent_ranges(ext)?;
        }
        let old_extents = node.extents.clone();
        self.commit_wal(
            WalOp::ReplaceExtents {
                inode,
                expected_extents_len,
                new_extents,
                now_ms,
            },
            store,
        )?;
        Ok(old_extents)
    }
}
