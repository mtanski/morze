//! WAL operation application for [`ShardEngine`].

use crate::model::{DirEntry, FsError, Inode};
use crate::shard::{slice_extents_for_reflink, validate_reflink_extents, ShardEngine};
use crate::wal::WalOp;

impl ShardEngine {
    pub(crate) fn apply_op(&mut self, op: &WalOp) -> Result<(), FsError> {
        match op {
            WalOp::Mkdir {
                parent,
                name,
                inode,
                meta,
                settings,
            } => {
                self.inodes.insert(
                    *inode,
                    Inode::new_dir(*inode, Some(*parent), meta.clone(), settings.clone()),
                );
                self.dir_entries
                    .insert((*parent, name.clone()), DirEntry::Inode(*inode));
                if *inode >= self.next_inode {
                    self.next_inode = inode + 1;
                }
            }
            WalOp::Create {
                parent,
                name,
                inode,
                meta,
                settings,
            } => {
                self.inodes.insert(
                    *inode,
                    Inode::new_file(*inode, *parent, meta.clone(), settings.clone()),
                );
                self.dir_entries
                    .insert((*parent, name.clone()), DirEntry::Inode(*inode));
                if *inode >= self.next_inode {
                    self.next_inode = inode + 1;
                }
            }
            WalOp::Unlink {
                parent,
                name,
                inode,
            } => {
                self.dir_entries.remove(&(*parent, name.clone()));
                if let Some(node) = self.inodes.get_mut(inode) {
                    if node.nlink > 1 {
                        node.nlink -= 1;
                    } else {
                        self.inodes.remove(inode);
                    }
                }
            }
            WalOp::Rmdir {
                parent,
                name,
                inode,
            } => {
                self.dir_entries.remove(&(*parent, name.clone()));
                self.inodes.remove(inode);
            }
            WalOp::Rename {
                src_parent,
                src_name,
                dst_parent,
                dst_name,
                inode,
                now_ms,
                replaced_inode,
            } => {
                if src_parent == dst_parent && src_name == dst_name {
                    return Ok(());
                }
                if replaced_inode.is_none()
                    && matches!(
                        self.dir_entries.get(&(*dst_parent, dst_name.clone())),
                        Some(DirEntry::Inode(id)) if id == inode
                    )
                {
                    self.dir_entries.remove(&(*src_parent, src_name.clone()));
                    if let Some(node) = self.inodes.get_mut(inode) {
                        if node.nlink > 1 {
                            node.nlink -= 1;
                        }
                        node.meta.ctime_ms = *now_ms;
                    }
                    return Ok(());
                }
                if let Some(old) = replaced_inode {
                    if let Some(victim) = self.inodes.get_mut(old) {
                        if victim.nlink > 1 {
                            victim.nlink -= 1;
                            victim.meta.ctime_ms = *now_ms;
                        } else {
                            self.inodes.remove(old);
                        }
                    }
                }
                self.dir_entries.remove(&(*src_parent, src_name.clone()));
                self.dir_entries
                    .insert((*dst_parent, dst_name.clone()), DirEntry::Inode(*inode));
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.parent = Some(*dst_parent);
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::SetPerms {
                inode,
                uid,
                gid,
                mode,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.meta.uid = *uid;
                    node.meta.gid = *gid;
                    node.meta.mode = *mode;
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::SetDirSettings {
                inode,
                settings,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.settings = Some(settings.clone());
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::CommitRollingAppend {
                inode,
                extent,
                new_size,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    if let Some(prev) = node.extents.last_mut() {
                        prev.sealed = true;
                    }
                    node.extents.push(extent.clone());
                    node.meta.size = *new_size;
                    node.meta.mtime_ms = *now_ms;
                }
            }
            WalOp::CommitTailAppend {
                inode,
                new_tail_len,
                new_size,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    if let Some(tail) = node.extents.last_mut() {
                        tail.len = *new_tail_len;
                    }
                    node.meta.size = *new_size;
                    node.meta.mtime_ms = *now_ms;
                }
            }
            WalOp::SealFile { inode, now_ms } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    if let Some(tail) = node.extents.last_mut() {
                        tail.sealed = true;
                    }
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::ReplaceExtents {
                inode,
                expected_extents_len: _,
                new_extents,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.extents = new_extents.clone();
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::InstallDelegation {
                parent,
                name,
                child_shard,
                child_root_inode,
                removed_inodes,
            } => {
                for id in removed_inodes {
                    self.inodes.remove(id);
                    self.dir_entries.retain(|(p, _), _| p != id);
                }
                self.dir_entries.insert(
                    (*parent, name.clone()),
                    DirEntry::Delegation {
                        child_shard: *child_shard,
                        child_root_inode: *child_root_inode,
                    },
                );
            }
            WalOp::RemoveDelegationAndImport {
                parent,
                name,
                inodes,
                dir_entries,
            } => {
                for node in inodes {
                    self.inodes.insert(node.id, node.clone());
                }
                for (k, v) in dir_entries {
                    self.dir_entries.insert(k.clone(), v.clone());
                }
                if let Some(root) = inodes.iter().find(|n| n.parent.is_none()) {
                    self.dir_entries
                        .insert((*parent, name.clone()), DirEntry::Inode(root.id));
                    if let Some(r) = self.inodes.get_mut(&root.id) {
                        r.parent = Some(*parent);
                    }
                } else {
                    self.dir_entries.remove(&(*parent, name.clone()));
                }
            }
            WalOp::Hardlink {
                src_inode,
                dst_parent,
                dst_name,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(src_inode) {
                    node.nlink = node.nlink.saturating_add(1);
                    node.meta.ctime_ms = *now_ms;
                }
                self.dir_entries
                    .insert((*dst_parent, dst_name.clone()), DirEntry::Inode(*src_inode));
            }
            WalOp::Reflink {
                src_inode,
                dst_parent,
                dst_name,
                dst_inode,
                src_offset,
                len,
                now_ms,
            } => {
                let Some(src) = self.inodes.get(src_inode) else {
                    return Err(FsError::InodeNotFound(*src_inode));
                };
                let (cloned_extents, dst_size, touched) =
                    slice_extents_for_reflink(&src.extents, src.meta.size, *src_offset, *len)
                        .map_err(FsError::InvalidState)?;
                let mut dst_meta = src.meta.clone();
                dst_meta.size = dst_size;
                dst_meta.ctime_ms = *now_ms;
                dst_meta.mtime_ms = *now_ms;
                if let Some(src_mut) = self.inodes.get_mut(src_inode) {
                    for idx in touched {
                        if let Some(ext) = src_mut.extents.get_mut(idx) {
                            ext.shared = true;
                        }
                    }
                    src_mut.meta.ctime_ms = *now_ms;
                }
                let mut dst = Inode::new_file(*dst_inode, *dst_parent, dst_meta, None);
                dst.extents = cloned_extents;
                dst.nlink = 1;
                self.inodes.insert(*dst_inode, dst);
                self.dir_entries
                    .insert((*dst_parent, dst_name.clone()), DirEntry::Inode(*dst_inode));
                if *dst_inode >= self.next_inode {
                    self.next_inode = dst_inode + 1;
                }
            }
            WalOp::MarkExtentsShared { inode, now_ms } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    for ext in &mut node.extents {
                        ext.shared = true;
                    }
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::CreateReflink {
                parent,
                name,
                inode,
                meta,
                extents,
                now_ms,
            } => {
                let (total_size, shared_extents) = validate_reflink_extents(extents)?;
                let mut dst_meta = meta.clone();
                dst_meta.size = total_size;
                dst_meta.ctime_ms = *now_ms;
                dst_meta.mtime_ms = *now_ms;
                let mut dst = Inode::new_file(*inode, *parent, dst_meta, None);
                dst.extents = shared_extents;
                dst.nlink = 1;
                self.inodes.insert(*inode, dst);
                self.dir_entries
                    .insert((*parent, name.clone()), DirEntry::Inode(*inode));
                if *inode >= self.next_inode {
                    self.next_inode = inode + 1;
                }
            }
        }
        Ok(())
    }
}
