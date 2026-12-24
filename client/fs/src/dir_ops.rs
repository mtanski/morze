//! Path resolution, directory operations, links, reflinks, and metadata settings.

use cnode::ChunkId;
use morze_lfs_proto::model::{
    DirEntry, DirSettings, FileExtent, FsShardId, Inode, InodeId, InodeMeta, ResolvedDirSettings,
};
use morze_lfs_proto::wire::{FsRequest, FsResponse, READDIR_DEFAULT_LIMIT};

use crate::{now_ms, split_path, FsClient, FsClientError, ROOT_INODE_ID, ROOT_SHARD_ID};

/// Validate strict monotonicity of a paginated `Readdir` reply.
///
/// Returns `Ok(true)` when pagination should continue with `next_cursor`,
/// `Ok(false)` when pagination is complete, or `Err(FsClientError::Protocol)`
/// if the server claims `has_more` with an empty, equal, or backwards cursor.
pub(crate) fn check_readdir_progress(
    cursor: &str,
    has_more: bool,
    next_cursor: &str,
) -> Result<bool, FsClientError> {
    if !has_more {
        return Ok(false);
    }
    if next_cursor.is_empty() || next_cursor <= cursor {
        return Err(FsClientError::Protocol(format!(
            "non-monotonic readdir cursor: prev={cursor:?}, next={next_cursor:?}"
        )));
    }
    Ok(true)
}

impl FsClient {
    /// Resolve a path to `(parent_shard, parent_inode, leaf_name)`.
    pub fn resolve_parent(
        &mut self,
        path: &str,
    ) -> Result<(FsShardId, InodeId, String), FsClientError> {
        let parts = split_path(path)?;
        if parts.is_empty() {
            return Err(FsClientError::InvalidPath(
                "root path has no parent".to_string(),
            ));
        }
        let mut cur_shard = ROOT_SHARD_ID;
        let mut cur_inode = ROOT_INODE_ID;
        for part in &parts[..parts.len() - 1] {
            let entry = self.lookup_entry(cur_shard, cur_inode, part)?;
            match entry {
                Some(DirEntry::Inode(id)) => {
                    cur_inode = id;
                }
                Some(DirEntry::Delegation {
                    child_shard,
                    child_root_inode,
                }) => {
                    cur_shard = child_shard;
                    cur_inode = child_root_inode;
                }
                None => return Err(FsClientError::NotFound(path.to_string())),
            }
        }
        Ok((cur_shard, cur_inode, parts[parts.len() - 1].to_string()))
    }

    /// Resolve a path to `(shard_id, inode_id)`, following `Delegation` hops.
    pub fn resolve_path(&mut self, path: &str) -> Result<(FsShardId, InodeId), FsClientError> {
        let parts = split_path(path)?;
        let mut cur_shard = ROOT_SHARD_ID;
        let mut cur_inode = ROOT_INODE_ID;
        for part in &parts {
            let entry = self.lookup_entry(cur_shard, cur_inode, part)?;
            match entry {
                Some(DirEntry::Inode(id)) => {
                    cur_inode = id;
                }
                Some(DirEntry::Delegation {
                    child_shard,
                    child_root_inode,
                }) => {
                    cur_shard = child_shard;
                    cur_inode = child_root_inode;
                }
                None => return Err(FsClientError::NotFound(path.to_string())),
            }
        }
        Ok((cur_shard, cur_inode))
    }

    /// Look up a single child entry under `(shard_id, parent)`.
    pub fn lookup_entry(
        &mut self,
        shard_id: FsShardId,
        parent: InodeId,
        name: &str,
    ) -> Result<Option<DirEntry>, FsClientError> {
        match self.call_shard(
            shard_id,
            FsRequest::Lookup {
                shard_id,
                parent,
                name: name.to_string(),
            },
        )? {
            FsResponse::Lookup(entry) => Ok(entry),
            _ => Err(FsClientError::UnexpectedReply("expected Lookup")),
        }
    }

    /// Look up a path and return its [`DirEntry`] if present.
    pub fn lookup(&mut self, path: &str) -> Result<Option<DirEntry>, FsClientError> {
        let parts = split_path(path)?;
        if parts.is_empty() {
            return Ok(Some(DirEntry::Inode(ROOT_INODE_ID)));
        }
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        self.lookup_entry(shard_id, parent, &name)
    }

    /// Create a directory with optional inheritable [`DirSettings`].
    pub fn mkdir(
        &mut self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let meta = InodeMeta::new(0, 0, 0o755, now_ms());
        match self.call_shard(
            shard_id,
            FsRequest::Mkdir {
                shard_id,
                parent,
                name,
                meta,
                settings,
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::Mkdir(id) => Ok(id),
            _ => Err(FsClientError::UnexpectedReply("expected Mkdir")),
        }
    }

    /// Create a file with optional initial [`DirSettings`].
    pub fn create(
        &mut self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let ts = now_ms();
        let meta = InodeMeta::new(0, 0, 0o644, ts);
        let id = match self.call_shard(
            shard_id,
            FsRequest::Create {
                shard_id,
                parent,
                name,
                meta,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::Create(id) => id,
            _ => return Err(FsClientError::UnexpectedReply("expected Create")),
        };
        if let Some(s) = settings {
            match self.call_shard(
                shard_id,
                FsRequest::SetDirSettings {
                    shard_id,
                    dir: id,
                    settings: s,
                    client_id: 0,
                    request_id: 0,
                },
            )? {
                FsResponse::SetDirSettings => {}
                _ => return Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
            }
        }
        Ok(id)
    }

    /// Return the full [`Inode`] metadata for `path`.
    pub fn stat(&mut self, path: &str) -> Result<Inode, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => Ok(ino),
            _ => Err(FsClientError::UnexpectedReply("expected Stat")),
        }
    }

    /// List all entries in directory `path`, enforcing strictly monotonic pagination cursors.
    pub fn readdir(&mut self, path: &str) -> Result<Vec<(String, DirEntry)>, FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        let mut all = Vec::new();
        let mut cursor = String::new();
        loop {
            match self.call_shard(
                shard_id,
                FsRequest::Readdir {
                    shard_id,
                    dir,
                    cursor: cursor.clone(),
                    limit: READDIR_DEFAULT_LIMIT,
                },
            )? {
                FsResponse::Readdir {
                    entries,
                    has_more,
                    next_cursor,
                } => {
                    let keep_going = check_readdir_progress(&cursor, has_more, &next_cursor)?;
                    all.extend(entries);
                    if !keep_going {
                        break;
                    }
                    cursor = next_cursor;
                }
                _ => return Err(FsClientError::UnexpectedReply("expected Readdir")),
            }
        }
        Ok(all)
    }

    /// Unlink a directory entry and return any orphaned chunk IDs ready for GC.
    pub fn unlink(&mut self, path: &str) -> Result<Vec<ChunkId>, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::Unlink {
                shard_id,
                parent,
                name,
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::Unlink(chunks) => Ok(chunks),
            _ => Err(FsClientError::UnexpectedReply("expected Unlink")),
        }
    }

    /// Remove an empty directory.
    pub fn rmdir(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::Rmdir {
                shard_id,
                parent,
                name,
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::Rmdir => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected Rmdir")),
        }
    }

    /// Atomically rename `src` to `dst` within a single shard, GC-ing replaced extents.
    pub fn rename(&mut self, src: &str, dst: &str) -> Result<(), FsClientError> {
        let (src_shard, old_parent, old_name) = self.resolve_parent(src)?;
        let (dst_shard, new_parent, new_name) = self.resolve_parent(dst)?;
        if src_shard != dst_shard {
            return Err(FsClientError::CrossShardRename);
        }
        match self.call_shard(
            src_shard,
            FsRequest::Rename {
                shard_id: src_shard,
                old_parent,
                old_name,
                new_parent,
                new_name,
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::Rename(replaced_extents) => {
                self.gc_replaced_extents(&replaced_extents)?;
                Ok(())
            }
            _ => Err(FsClientError::UnexpectedReply("expected Rename")),
        }
    }

    /// Create a hardlink at `dst` pointing to the existing file inode at `src` (same shard).
    pub fn link(&mut self, src: &str, dst: &str) -> Result<(), FsClientError> {
        let (src_shard, src_inode) = self.resolve_path(src)?;
        let (dst_shard, dst_parent, dst_name) = self.resolve_parent(dst)?;
        if src_shard != dst_shard {
            return Err(FsClientError::CrossShardRename);
        }
        match self.call_shard(
            src_shard,
            FsRequest::Hardlink {
                shard_id: src_shard,
                src_inode,
                dst_parent,
                dst_name,
                now_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::Hardlink => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected Hardlink")),
        }
    }

    /// Create a copy-on-write reflink at `dst` sharing extents with `src`.
    ///
    /// Supports same-shard reflinks directly via `FsRequest::Reflink`, and
    /// cross-shard reflinks via `MarkExtentsShared` on `src` followed by
    /// `CreateReflink` on `dst`.
    pub fn reflink(
        &mut self,
        src: &str,
        dst: &str,
        src_offset: u64,
        len: Option<u64>,
    ) -> Result<InodeId, FsClientError> {
        let (src_shard, src_inode) = self.resolve_path(src)?;
        let (dst_shard, dst_parent, dst_name) = self.resolve_parent(dst)?;
        let ts = now_ms();
        if src_shard == dst_shard {
            match self.call_shard(
                src_shard,
                FsRequest::Reflink {
                    shard_id: src_shard,
                    src_inode,
                    dst_parent,
                    dst_name,
                    src_offset,
                    len,
                    now_ms: ts,
                    client_id: 0,
                    request_id: 0,
                },
            )? {
                FsResponse::Reflink(id) => Ok(id),
                _ => Err(FsClientError::UnexpectedReply("expected Reflink")),
            }
        } else {
            let src_ino = match self.call_shard(
                src_shard,
                FsRequest::MarkExtentsShared {
                    shard_id: src_shard,
                    inode: src_inode,
                    now_ms: ts,
                    client_id: 0,
                    request_id: 0,
                },
            )? {
                FsResponse::MarkExtentsShared(ino) => ino,
                _ => return Err(FsClientError::UnexpectedReply("expected MarkExtentsShared")),
            };
            let (sliced, slice_len, _touched) = morze_lfs_proto::slice_extents_for_reflink(
                &src_ino.extents,
                src_ino.meta.size,
                src_offset,
                len,
            )
            .map_err(|e| FsClientError::Fs(e.to_string()))?;
            let mut meta = InodeMeta::new(src_ino.meta.uid, src_ino.meta.gid, src_ino.meta.mode, ts);
            meta.size = slice_len;
            self.create_reflink_with_extents(dst_shard, dst_parent, dst_name, meta, sliced, ts)
        }
    }

    fn create_reflink_with_extents(
        &mut self,
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        meta: InodeMeta,
        extents: Vec<FileExtent>,
        ts: u64,
    ) -> Result<InodeId, FsClientError> {
        match self.call_shard(
            shard_id,
            FsRequest::CreateReflink {
                shard_id,
                parent,
                name,
                meta,
                extents,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::CreateReflink(id) => Ok(id),
            _ => Err(FsClientError::UnexpectedReply("expected CreateReflink")),
        }
    }

    /// Update ownership and mode bits on `path`.
    pub fn set_perms(
        &mut self,
        path: &str,
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::SetPerms {
                shard_id,
                inode,
                uid,
                gid,
                mode: mode as u32,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::SetPerms => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SetPerms")),
        }
    }

    /// Update sparse [`DirSettings`] on a directory or file inode.
    pub fn set_dir_settings(
        &mut self,
        path: &str,
        settings: DirSettings,
    ) -> Result<(), FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::SetDirSettings {
                shard_id,
                dir,
                settings,
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::SetDirSettings => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
        }
    }

    /// Fetch effective inherited [`ResolvedDirSettings`] for `path`.
    pub fn get_dir_settings(&mut self, path: &str) -> Result<ResolvedDirSettings, FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        match self.call_shard(shard_id, FsRequest::GetDirSettings { shard_id, dir })? {
            FsResponse::GetDirSettings(s) => Ok(s),
            _ => Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
        }
    }

    /// Return `true` when `path` inherits a replicated protection policy.
    pub fn is_replicated_path(&mut self, path: &str) -> Result<bool, FsClientError> {
        let resolved = self.get_dir_settings(path)?;
        Ok(matches!(
            resolved.default_protection,
            morze_lfs_proto::model::FsProtectionSpec::Replicate { .. }
        ))
    }

    /// Seal `path` so no further tail appends are accepted.
    pub fn seal_file(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::SealFile {
                shard_id,
                inode,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readdir_cursor_enforces_strict_monotonicity() {
        // Done when has_more is false regardless of cursor.
        assert!(!check_readdir_progress("b", false, "").unwrap());
        assert!(!check_readdir_progress("b", false, "b").unwrap());
        assert!(!check_readdir_progress("b", false, "a").unwrap());

        // Forward progress allowed.
        assert!(check_readdir_progress("", true, "a").unwrap());
        assert!(check_readdir_progress("a", true, "b").unwrap());
        assert!(check_readdir_progress("file-01", true, "file-02").unwrap());

        // Empty cursor with has_more=true rejected.
        assert!(matches!(
            check_readdir_progress("a", true, ""),
            Err(FsClientError::Protocol(_))
        ));
        assert!(matches!(
            check_readdir_progress("", true, ""),
            Err(FsClientError::Protocol(_))
        ));

        // Equal cursor rejected.
        assert!(matches!(
            check_readdir_progress("same", true, "same"),
            Err(FsClientError::Protocol(_))
        ));

        // Backwards cursor rejected.
        assert!(matches!(
            check_readdir_progress("dir-b", true, "dir-a"),
            Err(FsClientError::Protocol(_))
        ));
        assert!(matches!(
            check_readdir_progress("z", true, "a"),
            Err(FsClientError::Protocol(_))
        ));
    }
}
