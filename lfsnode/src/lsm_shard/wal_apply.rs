//! Shared WAL-apply dispatcher mirroring committed `WalOp`s across
//! `ShardEngine`, `HotCache`, `LsmMetadataStore` (with incremental `O(1)`
//! `KEY_PREFIX_EXTENT` writes), and mutation overlays.

use std::collections::HashMap;

use crate::lsm_shard::HotCache;
use crate::lsm_store::LsmMetadataStore;
use crate::model::{DirEntry, FileExtent, FsError, Inode};
use crate::shard::{slice_extents_for_reflink, validate_reflink_extents, ShardEngine};
use crate::shard_table::{FsShardId, InodeId};
use crate::wal::WalOp;
use crate::wire::FsRequest;

/// Apply a committed [`WalOp`] to both `ShardEngine` memory and `HotCache`.
pub fn apply_wal_op(engine: &mut ShardEngine, cache: &mut HotCache, op: &WalOp) {
    let mut target = EngineCacheTarget {
        engine,
        cache,
        lsm: None,
        lsn: 0,
        lsm_err: None,
    };
    dispatch_wal_op(&mut target, op);
}

pub(crate) fn apply_and_mirror_wal_op(
    engine: &mut ShardEngine,
    cache: &mut HotCache,
    lsm: Option<&mut LsmMetadataStore>,
    lsn: u64,
    op: &WalOp,
) -> Result<(), FsError> {
    let mut target = EngineCacheTarget {
        engine,
        cache,
        lsm,
        lsn,
        lsm_err: None,
    };
    dispatch_wal_op(&mut target, op);
    if let Some(ref mut store) = target.lsm {
        store.put_applied_lsn(lsn.saturating_add(1), lsn);
    }
    match target.lsm_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

pub(crate) fn apply_op_to_overlay(
    engine: &ShardEngine,
    overlay_inodes: &mut HashMap<InodeId, Option<Inode>>,
    overlay_dirents: &mut HashMap<(InodeId, String), Option<DirEntry>>,
    next_inode: &mut InodeId,
    op: &WalOp,
) {
    let mut target = OverlayTarget {
        engine,
        overlay_inodes,
        overlay_dirents,
        next_inode,
    };
    dispatch_wal_op(&mut target, op);
}

/// Return the newly allocated inode ID produced by `op`, if any.
pub(crate) fn wal_op_allocated_inode(op: &WalOp) -> Option<InodeId> {
    match op {
        WalOp::Mkdir { inode, .. }
        | WalOp::Create { inode, .. }
        | WalOp::Reflink {
            dst_inode: inode, ..
        }
        | WalOp::CreateReflink { inode, .. } => Some(*inode),
        _ => None,
    }
}

/// Record inodes and dirents invalidated/produced by a failed `op` so
/// dependent queued mutations can be drained without committing dangling state.
pub(crate) fn wal_op_tainted_targets(
    op: &WalOp,
    tainted_inodes: &mut std::collections::HashSet<InodeId>,
    tainted_dirents: &mut std::collections::HashSet<(InodeId, String)>,
    tainted_removed_from_dirs: &mut std::collections::HashSet<InodeId>,
) {
    match op {
        WalOp::Mkdir {
            parent,
            name,
            inode,
            ..
        }
        | WalOp::Create {
            parent,
            name,
            inode,
            ..
        }
        | WalOp::CreateReflink {
            parent,
            name,
            inode,
            ..
        }
        | WalOp::Unlink {
            parent,
            name,
            inode,
        } => {
            tainted_inodes.insert(*inode);
            tainted_removed_from_dirs.insert(*parent);
            tainted_dirents.insert((*parent, name.clone()));
        }
        | WalOp::Rmdir {
            parent,
            name,
            inode,
        } => {
            tainted_inodes.insert(*inode);
            tainted_dirents.insert((*parent, name.clone()));
        }
        WalOp::Rename {
            src_parent,
            src_name,
            dst_parent,
            dst_name,
            inode,
            replaced_inode,
            ..
        } => {
            tainted_inodes.insert(*inode);
            tainted_removed_from_dirs.insert(*src_parent);
            if let Some(old) = replaced_inode {
                tainted_inodes.insert(*old);
            }
            tainted_dirents.insert((*src_parent, src_name.clone()));
            tainted_dirents.insert((*dst_parent, dst_name.clone()));
        }
        WalOp::SetPerms { inode, .. }
        | WalOp::SetDirSettings { inode, .. }
        | WalOp::CommitRollingAppend { inode, .. }
        | WalOp::CommitTailAppend { inode, .. }
        | WalOp::SealFile { inode, .. }
        | WalOp::ReplaceExtents { inode, .. }
        | WalOp::MarkExtentsShared { inode, .. } => {
            tainted_inodes.insert(*inode);
        }
        WalOp::InstallDelegation {
            parent,
            name,
            removed_inodes,
            ..
        } => {
            tainted_dirents.insert((*parent, name.clone()));
            tainted_inodes.extend(removed_inodes.iter().copied());
        }
        WalOp::RemoveDelegationAndImport {
            parent,
            name,
            inodes,
            dir_entries,
        } => {
            tainted_dirents.insert((*parent, name.clone()));
            for node in inodes {
                tainted_inodes.insert(node.id);
            }
            for ((p, n), _) in dir_entries {
                tainted_dirents.insert((*p, n.clone()));
            }
        }
        WalOp::Hardlink {
            src_inode,
            dst_parent,
            dst_name,
            ..
        } => {
            tainted_inodes.insert(*src_inode);
            tainted_dirents.insert((*dst_parent, dst_name.clone()));
        }
        WalOp::Reflink {
            src_inode,
            dst_parent,
            dst_name,
            dst_inode,
            ..
        } => {
            tainted_inodes.insert(*src_inode);
            tainted_inodes.insert(*dst_inode);
            tainted_dirents.insert((*dst_parent, dst_name.clone()));
        }
    }
}

/// Return `true` if `op` depends on any inode or dirent in the tainted sets.
pub(crate) fn wal_op_depends_on_tainted(
    op: &WalOp,
    tainted_inodes: &std::collections::HashSet<InodeId>,
    tainted_dirents: &std::collections::HashSet<(InodeId, String)>,
    tainted_removed_from_dirs: &std::collections::HashSet<InodeId>,
) -> bool {
    match op {
        WalOp::Mkdir { parent, name, .. }
        | WalOp::Create { parent, name, .. }
        | WalOp::CreateReflink { parent, name, .. } => {
            tainted_inodes.contains(parent)
                || tainted_dirents.contains(&(*parent, name.clone()))
        }
        WalOp::Unlink {
            parent,
            name,
            inode,
        } => {
            tainted_inodes.contains(parent)
                || tainted_inodes.contains(inode)
                || tainted_dirents.contains(&(*parent, name.clone()))
        }
        WalOp::Rmdir {
            parent,
            name,
            inode,
        } => {
            tainted_inodes.contains(parent)
                || tainted_inodes.contains(inode)
                || tainted_removed_from_dirs.contains(inode)
                || tainted_dirents.contains(&(*parent, name.clone()))
        }
        WalOp::Rename {
            src_parent,
            src_name,
            dst_parent,
            dst_name,
            inode,
            replaced_inode,
            ..
        } => {
            tainted_inodes.contains(src_parent)
                || tainted_inodes.contains(dst_parent)
                || tainted_inodes.contains(inode)
                || replaced_inode.is_some_and(|old| tainted_inodes.contains(&old))
                || tainted_dirents.contains(&(*src_parent, src_name.clone()))
                || tainted_dirents.contains(&(*dst_parent, dst_name.clone()))
        }
        WalOp::SetPerms { inode, .. }
        | WalOp::SetDirSettings { inode, .. }
        | WalOp::CommitRollingAppend { inode, .. }
        | WalOp::CommitTailAppend { inode, .. }
        | WalOp::SealFile { inode, .. }
        | WalOp::ReplaceExtents { inode, .. }
        | WalOp::MarkExtentsShared { inode, .. } => tainted_inodes.contains(inode),
        WalOp::InstallDelegation {
            parent,
            name,
            removed_inodes,
            ..
        } => {
            tainted_inodes.contains(parent)
                || tainted_dirents.contains(&(*parent, name.clone()))
                || removed_inodes.iter().any(|id| tainted_inodes.contains(id))
        }
        WalOp::RemoveDelegationAndImport { parent, name, .. } => {
            tainted_inodes.contains(parent) || tainted_dirents.contains(&(*parent, name.clone()))
        }
        WalOp::Hardlink {
            src_inode,
            dst_parent,
            dst_name,
            ..
        }
        | WalOp::Reflink {
            src_inode,
            dst_parent,
            dst_name,
            ..
        } => {
            tainted_inodes.contains(src_inode)
                || tainted_inodes.contains(dst_parent)
                || tainted_dirents.contains(&(*dst_parent, dst_name.clone()))
        }
    }
}

trait WalTarget {
    fn get_inode(&self, id: InodeId) -> Option<Inode>;
    fn get_dirent(&self, parent: InodeId, name: &str) -> Option<DirEntry>;
    fn put_inode(&mut self, node: Inode);
    fn put_inode_with_extent(&mut self, node: Inode, extent_idx: usize, extent: &FileExtent) {
        let _ = (extent_idx, extent);
        self.put_inode(node);
    }
    fn remove_inode(&mut self, id: InodeId);
    fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry);
    fn remove_dirent(&mut self, parent: InodeId, name: &str);
    fn remove_dir_children(&mut self, parent: InodeId);
    fn advance_next_inode(&mut self, _inode: InodeId) {}
}

struct EngineCacheTarget<'a> {
    engine: &'a mut ShardEngine,
    cache: &'a mut HotCache,
    lsm: Option<&'a mut LsmMetadataStore>,
    lsn: u64,
    lsm_err: Option<FsError>,
}

impl EngineCacheTarget<'_> {
    fn record_lsm_err(&mut self, err: FsError) {
        if self.lsm_err.is_none() {
            self.lsm_err = Some(err);
        }
    }
}

impl WalTarget for EngineCacheTarget<'_> {
    fn get_inode(&self, id: InodeId) -> Option<Inode> {
        self.engine.inodes.get(&id).cloned()
    }

    fn get_dirent(&self, parent: InodeId, name: &str) -> Option<DirEntry> {
        self.engine
            .dir_entries
            .get(&(parent, name.to_string()))
            .cloned()
    }

    fn put_inode(&mut self, node: Inode) {
        let prev_ext_len = self
            .engine
            .inodes
            .get(&node.id)
            .map_or(0, |n| n.extents.len());
        let mut lsm_err = None;
        if let Some(ref mut lsm) = self.lsm {
            if let Err(err) = lsm.put_inode(&node, self.lsn) {
                lsm_err = Some(err);
            }
            for idx in node.extents.len()..prev_ext_len {
                lsm.delete_extent(node.id, idx as u32, self.lsn);
            }
        }
        if let Some(err) = lsm_err {
            self.record_lsm_err(err);
        }
        self.engine.inodes.insert(node.id, node.clone());
        self.cache.put_inode(node);
    }

    fn put_inode_with_extent(&mut self, node: Inode, extent_idx: usize, extent: &FileExtent) {
        let mut lsm_err = None;
        if let Some(ref mut lsm) = self.lsm {
            if let Err(err) = lsm.put_inode_header_only(&node, self.lsn) {
                lsm_err = Some(err);
            }
            if let Err(err) = lsm.put_extent(node.id, extent_idx as u32, extent, self.lsn) {
                if lsm_err.is_none() {
                    lsm_err = Some(err);
                }
            }
        }
        if let Some(err) = lsm_err {
            self.record_lsm_err(err);
        }
        self.engine.inodes.insert(node.id, node.clone());
        self.cache.put_inode(node);
    }

    fn remove_inode(&mut self, id: InodeId) {
        let ext_count = self
            .engine
            .inodes
            .get(&id)
            .map(|n| n.extents.len())
            .unwrap_or(0);
        if let Some(ref mut lsm) = self.lsm {
            lsm.delete_inode(id, self.lsn);
            for idx in 0..ext_count {
                lsm.delete_extent(id, idx as u32, self.lsn);
            }
        }
        self.engine.inodes.remove(&id);
        self.cache.remove_inode(id);
    }

    fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry) {
        if let Some(ref mut lsm) = self.lsm {
            if let Err(err) = lsm.put_dirent(parent, &name, &entry, self.lsn) {
                self.record_lsm_err(err);
            }
        }
        self.engine
            .dir_entries
            .insert((parent, name.clone()), entry.clone());
        self.cache.put_dirent(parent, name, entry);
    }

    fn remove_dirent(&mut self, parent: InodeId, name: &str) {
        if let Some(ref mut lsm) = self.lsm {
            lsm.delete_dirent(parent, name, self.lsn);
        }
        self.engine.dir_entries.remove(&(parent, name.to_string()));
        self.cache.remove_dirent(parent, name);
    }

    fn remove_dir_children(&mut self, parent: InodeId) {
        if let Some(ref mut lsm) = self.lsm {
            for ((_, name), _) in self
                .engine
                .dir_entries
                .range((parent, String::new())..)
                .take_while(|((p, _), _)| *p == parent)
            {
                lsm.delete_dirent(parent, name, self.lsn);
            }
        }
        self.engine.dir_entries.retain(|(p, _), _| *p != parent);
        self.cache.remove_dir_children(parent);
    }

    fn advance_next_inode(&mut self, inode: InodeId) {
        if inode >= self.engine.next_inode {
            self.engine.next_inode = inode + 1;
        }
    }
}

struct OverlayTarget<'a> {
    engine: &'a ShardEngine,
    overlay_inodes: &'a mut HashMap<InodeId, Option<Inode>>,
    overlay_dirents: &'a mut HashMap<(InodeId, String), Option<DirEntry>>,
    next_inode: &'a mut InodeId,
}

impl WalTarget for OverlayTarget<'_> {
    fn get_inode(&self, id: InodeId) -> Option<Inode> {
        if let Some(entry) = self.overlay_inodes.get(&id) {
            return entry.clone();
        }
        self.engine.inodes.get(&id).cloned()
    }

    fn get_dirent(&self, parent: InodeId, name: &str) -> Option<DirEntry> {
        let key = (parent, name.to_string());
        if let Some(entry) = self.overlay_dirents.get(&key) {
            return entry.clone();
        }
        self.engine.dir_entries.get(&key).cloned()
    }

    fn put_inode(&mut self, node: Inode) {
        self.overlay_inodes.insert(node.id, Some(node));
    }

    fn remove_inode(&mut self, id: InodeId) {
        self.overlay_inodes.insert(id, None);
    }

    fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry) {
        self.overlay_dirents.insert((parent, name), Some(entry));
    }

    fn remove_dirent(&mut self, parent: InodeId, name: &str) {
        self.overlay_dirents
            .insert((parent, name.to_string()), None);
    }

    fn remove_dir_children(&mut self, parent: InodeId) {
        let keys: Vec<(InodeId, String)> = self
            .engine
            .dir_entries
            .range((parent, String::new())..)
            .take_while(|((p, _), _)| *p == parent)
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            self.overlay_dirents.insert(key, None);
        }
        let ov_keys: Vec<(InodeId, String)> = self
            .overlay_dirents
            .keys()
            .filter(|(p, _)| *p == parent)
            .cloned()
            .collect();
        for key in ov_keys {
            self.overlay_dirents.insert(key, None);
        }
    }

    fn advance_next_inode(&mut self, inode: InodeId) {
        let next = inode.saturating_add(1);
        if next > *self.next_inode {
            *self.next_inode = next;
        }
    }
}

fn dispatch_wal_op<T: WalTarget>(target: &mut T, op: &WalOp) {
    match op {
        WalOp::Mkdir {
            parent,
            name,
            inode,
            meta,
            settings,
        } => {
            let node = Inode::new_dir(*inode, Some(*parent), meta.clone(), settings.clone());
            target.put_inode(node);
            target.put_dirent(*parent, name.clone(), DirEntry::Inode(*inode));
            target.advance_next_inode(*inode);
        }
        WalOp::Create {
            parent,
            name,
            inode,
            meta,
            settings,
        } => {
            let node = Inode::new_file(*inode, *parent, meta.clone(), settings.clone());
            target.put_inode(node);
            target.put_dirent(*parent, name.clone(), DirEntry::Inode(*inode));
            target.advance_next_inode(*inode);
        }
        WalOp::Unlink {
            parent,
            name,
            inode,
        } => {
            target.remove_dirent(*parent, name);
            if let Some(mut node) = target.get_inode(*inode) {
                if node.nlink > 1 {
                    node.nlink -= 1;
                    target.put_inode(node);
                } else {
                    target.remove_inode(*inode);
                }
            }
        }
        WalOp::Rmdir {
            parent,
            name,
            inode,
        } => {
            target.remove_dirent(*parent, name);
            target.remove_inode(*inode);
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
                return;
            }
            if replaced_inode.is_none()
                && matches!(
                    target.get_dirent(*dst_parent, dst_name),
                    Some(DirEntry::Inode(id)) if id == *inode
                )
            {
                target.remove_dirent(*src_parent, src_name);
                if let Some(mut node) = target.get_inode(*inode) {
                    if node.nlink > 1 {
                        node.nlink -= 1;
                    }
                    node.meta.ctime_ms = *now_ms;
                    target.put_inode(node);
                }
                return;
            }
            if let Some(old) = replaced_inode {
                if let Some(mut victim) = target.get_inode(*old) {
                    if victim.nlink > 1 {
                        victim.nlink -= 1;
                        victim.meta.ctime_ms = *now_ms;
                        target.put_inode(victim);
                    } else {
                        target.remove_inode(*old);
                    }
                }
            }
            target.remove_dirent(*src_parent, src_name);
            target.put_dirent(*dst_parent, dst_name.clone(), DirEntry::Inode(*inode));
            if let Some(mut node) = target.get_inode(*inode) {
                node.parent = Some(*dst_parent);
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::SetPerms {
            inode,
            uid,
            gid,
            mode,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                node.meta.uid = *uid;
                node.meta.gid = *gid;
                node.meta.mode = *mode;
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::SetDirSettings {
            inode,
            settings,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                node.settings = Some(settings.clone());
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::CommitRollingAppend {
            inode,
            extent,
            new_size,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                let prev_sealed = if !node.extents.is_empty() {
                    let prev_idx = node.extents.len() - 1;
                    let prev = &mut node.extents[prev_idx];
                    prev.sealed = true;
                    Some((prev_idx, prev.clone()))
                } else {
                    None
                };
                let new_idx = node.extents.len();
                node.extents.push(extent.clone());
                node.meta.size = *new_size;
                node.meta.mtime_ms = *now_ms;
                if let Some((prev_idx, prev_ext)) = prev_sealed {
                    target.put_inode_with_extent(node.clone(), prev_idx, &prev_ext);
                }
                target.put_inode_with_extent(node, new_idx, extent);
            }
        }
        WalOp::CommitTailAppend {
            inode,
            new_tail_len,
            new_size,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                let updated = if !node.extents.is_empty() {
                    let tail_idx = node.extents.len() - 1;
                    let tail = &mut node.extents[tail_idx];
                    tail.len = *new_tail_len;
                    Some((tail_idx, tail.clone()))
                } else {
                    None
                };
                node.meta.size = *new_size;
                node.meta.mtime_ms = *now_ms;
                if let Some((tail_idx, tail_ext)) = updated {
                    target.put_inode_with_extent(node, tail_idx, &tail_ext);
                } else {
                    target.put_inode(node);
                }
            }
        }
        WalOp::SealFile { inode, now_ms } => {
            if let Some(mut node) = target.get_inode(*inode) {
                let updated = if !node.extents.is_empty() {
                    let tail_idx = node.extents.len() - 1;
                    let tail = &mut node.extents[tail_idx];
                    tail.sealed = true;
                    Some((tail_idx, tail.clone()))
                } else {
                    None
                };
                node.meta.ctime_ms = *now_ms;
                if let Some((tail_idx, tail_ext)) = updated {
                    target.put_inode_with_extent(node, tail_idx, &tail_ext);
                } else {
                    target.put_inode(node);
                }
            }
        }
        WalOp::ReplaceExtents {
            inode,
            expected_extents_len: _,
            new_extents,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                node.extents = new_extents.clone();
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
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
                target.remove_inode(*id);
                target.remove_dir_children(*id);
            }
            target.put_dirent(
                *parent,
                name.clone(),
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
                target.put_inode(node.clone());
            }
            for ((p, child_name), v) in dir_entries {
                target.put_dirent(*p, child_name.clone(), v.clone());
            }
            if let Some(root) = inodes.iter().find(|n| n.parent.is_none()) {
                target.put_dirent(*parent, name.clone(), DirEntry::Inode(root.id));
                if let Some(mut r) = target.get_inode(root.id) {
                    r.parent = Some(*parent);
                    target.put_inode(r);
                }
            } else {
                target.remove_dirent(*parent, name);
            }
        }
        WalOp::Hardlink {
            src_inode,
            dst_parent,
            dst_name,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*src_inode) {
                node.nlink = node.nlink.saturating_add(1);
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
            target.put_dirent(*dst_parent, dst_name.clone(), DirEntry::Inode(*src_inode));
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
            if let Some(mut src) = target.get_inode(*src_inode) {
                if let Ok((cloned_extents, dst_size, touched)) =
                    slice_extents_for_reflink(&src.extents, src.meta.size, *src_offset, *len)
                {
                    let mut dst_meta = src.meta.clone();
                    dst_meta.size = dst_size;
                    dst_meta.ctime_ms = *now_ms;
                    dst_meta.mtime_ms = *now_ms;
                    for idx in touched {
                        if let Some(ext) = src.extents.get_mut(idx) {
                            ext.shared = true;
                        }
                    }
                    src.meta.ctime_ms = *now_ms;
                    target.put_inode(src);

                    let mut dst = Inode::new_file(*dst_inode, *dst_parent, dst_meta, None);
                    dst.extents = cloned_extents;
                    dst.nlink = 1;
                    target.put_inode(dst);
                    target.put_dirent(*dst_parent, dst_name.clone(), DirEntry::Inode(*dst_inode));
                    target.advance_next_inode(*dst_inode);
                }
            }
        }
        WalOp::MarkExtentsShared { inode, now_ms } => {
            if let Some(mut node) = target.get_inode(*inode) {
                for ext in &mut node.extents {
                    ext.shared = true;
                }
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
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
            if let Ok((total_size, shared_extents)) = validate_reflink_extents(extents) {
                let mut dst_meta = meta.clone();
                dst_meta.size = total_size;
                dst_meta.ctime_ms = *now_ms;
                dst_meta.mtime_ms = *now_ms;
                let mut dst = Inode::new_file(*inode, *parent, dst_meta, None);
                dst.extents = shared_extents;
                dst.nlink = 1;
                target.put_inode(dst);
                target.put_dirent(*parent, name.clone(), DirEntry::Inode(*inode));
                target.advance_next_inode(*inode);
            }
        }
    }
}

/// Extract the target `FsShardId` from any [`FsRequest`].
pub fn request_shard_id(req: &FsRequest) -> FsShardId {
    match *req {
        FsRequest::Lookup { shard_id, .. }
        | FsRequest::Stat { shard_id, .. }
        | FsRequest::Readdir { shard_id, .. }
        | FsRequest::Mkdir { shard_id, .. }
        | FsRequest::Create { shard_id, .. }
        | FsRequest::Unlink { shard_id, .. }
        | FsRequest::Rmdir { shard_id, .. }
        | FsRequest::Rename { shard_id, .. }
        | FsRequest::SetPerms { shard_id, .. }
        | FsRequest::SetDirSettings { shard_id, .. }
        | FsRequest::GetDirSettings { shard_id, .. }
        | FsRequest::CommitRollingAppend { shard_id, .. }
        | FsRequest::CommitTailAppend { shard_id, .. }
        | FsRequest::SealFile { shard_id, .. }
        | FsRequest::ReplaceExtents { shard_id, .. }
        | FsRequest::Checkpoint { shard_id }
        | FsRequest::SplitSubtree { shard_id, .. }
        | FsRequest::PrepareMerge { shard_id, .. }
        | FsRequest::CompleteMerge { shard_id, .. }
        | FsRequest::AbortMerge { shard_id, .. }
        | FsRequest::Hardlink { shard_id, .. }
        | FsRequest::Reflink { shard_id, .. }
        | FsRequest::MarkExtentsShared { shard_id, .. }
        | FsRequest::CreateReflink { shard_id, .. } => shard_id,
    }
}
