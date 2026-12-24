//! Read and mutation enqueue methods for [`LsmShard`].

use crate::lsm_shard::wal_apply::{apply_op_to_overlay, wal_op_allocated_inode};
use crate::lsm_shard::{LsmShard, PendingMutation, ReplyTarget};
use crate::model::{DirEntry, FsError, Inode, InodeKind, InodeMeta, ResolvedDirSettings};
use crate::shard::{
    slice_extents_for_reflink, validate_extent_ranges, validate_reflink_extents,
    validate_replace_extents, ShardEngine,
};
use crate::shard_table::InodeId;
use crate::traits::ShardStore;
use crate::wal::WalOp;
use crate::wire::{FsRequest, FsResponse};

impl LsmShard {
    fn alloc_virtual_inode(&mut self) -> Result<InodeId, FsError> {
        let cur = self.virtual_next_inode.unwrap_or(self.engine.next_inode);
        if cur >= self.engine.inode_hi {
            return Err(FsError::InodeRangeExhausted(self.engine.shard_id));
        }
        assert!(
            cur >= self.engine.next_inode,
            "allocated inode {cur} < engine.next_inode {}",
            self.engine.next_inode
        );
        assert!(
            !self.overlay_inodes.contains_key(&cur),
            "allocated inode {cur} already present in overlay_inodes"
        );
        assert!(
            !self
                .next_batch
                .iter()
                .any(|m| wal_op_allocated_inode(&m.op) == Some(cur)),
            "allocated inode {cur} already queued in next_batch"
        );
        self.virtual_next_inode = Some(cur + 1);
        Ok(cur)
    }

    fn effective_inode(&self, id: InodeId) -> Option<Inode> {
        if let Some(ov) = self.overlay_inodes.get(&id) {
            return ov.clone();
        }
        self.engine.inodes.get(&id).cloned()
    }

    fn effective_inode_exists(&self, id: InodeId) -> Option<InodeKind> {
        if let Some(ov) = self.overlay_inodes.get(&id) {
            return ov.as_ref().map(|n| n.kind);
        }
        self.engine.inodes.get(&id).map(|n| n.kind)
    }

    fn effective_dir_entry(&self, parent: InodeId, name: &str) -> Option<DirEntry> {
        let key = (parent, name.to_string());
        if let Some(ov) = self.overlay_dirents.get(&key) {
            return ov.clone();
        }
        self.engine.dir_entries.get(&key).cloned()
    }

    /// `O(log n)` directory emptiness check using `BTreeMap::range` + overlay +
    /// optional LSM 1-entry probe.
    fn effective_dir_has_children(
        &mut self,
        dir: InodeId,
        store: Option<&dyn ShardStore>,
    ) -> Result<bool, FsError> {
        // Check overlay additions first.
        if self
            .overlay_dirents
            .iter()
            .any(|((p, _), v)| *p == dir && v.is_some())
        {
            return Ok(true);
        }
        // Check BTreeMap entries in O(log n + removed_overlay_in_dir).
        for ((_, name), _) in self
            .engine
            .dir_entries
            .range((dir, String::new())..)
            .take_while(|((p, _), _)| *p == dir)
        {
            let key = (dir, name.clone());
            if matches!(self.overlay_dirents.get(&key), Some(None)) {
                continue;
            }
            return Ok(true);
        }
        // Check LSM backing store if cold entries may have been evicted.
        if !self.lsm_degraded {
            if let (Some(ref mut lsm), Some(st)) = (self.lsm.as_mut(), store) {
                let entries = lsm.readdir(st, dir, None, 1)?;
                for (name, _) in entries {
                    let key = (dir, name);
                    if !matches!(self.overlay_dirents.get(&key), Some(None)) {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    pub(super) fn rebuild_overlay(&mut self) {
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        let mut next_inode = self.engine.next_inode;
        let ops: Vec<WalOp> = self.next_batch.iter().map(|m| m.op.clone()).collect();
        for op in &ops {
            apply_op_to_overlay(
                &self.engine,
                &mut self.overlay_inodes,
                &mut self.overlay_dirents,
                &mut next_inode,
                op,
            );
        }
        self.virtual_next_inode = if next_inode > self.engine.next_inode {
            Some(next_inode)
        } else {
            None
        };
    }

    pub fn lookup_cached(&mut self, parent: InodeId, name: &str, now_ms: u64) -> Option<DirEntry> {
        self.heat.record_op(parent, now_ms);
        if let Some(entry) = self.hot_cache.get_dirent(parent, name) {
            return Some(entry.clone());
        }
        let entry = self
            .engine
            .dir_entries
            .get(&(parent, name.to_string()))
            .cloned()?;
        self.hot_cache.put_dirent(parent, name.to_string(), entry.clone());
        Some(entry)
    }

    pub fn stat_cached(&mut self, inode: InodeId, now_ms: u64) -> Result<Inode, FsError> {
        self.heat.record_op(inode, now_ms);
        if let Some(node) = self.hot_cache.get_inode(inode) {
            return Ok(node.clone());
        }
        let node = self.engine.stat(inode)?.clone();
        self.hot_cache.put_inode(node.clone());
        self.touch_inode_clock(inode);
        Ok(node)
    }

    pub fn lookup_with_store(
        &mut self,
        parent: InodeId,
        name: &str,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<Option<DirEntry>, FsError> {
        if let Some(entry) = self.lookup_cached(parent, name, now_ms) {
            return Ok(Some(entry));
        }
        if self.lsm_degraded {
            return Ok(None);
        }
        let Some(ref mut lsm) = self.lsm else {
            return Ok(None);
        };
        let Some(entry) = lsm.get_dirent(store, parent, name)? else {
            return Ok(None);
        };
        self.hot_cache
            .put_dirent(parent, name.to_string(), entry.clone());
        self.engine
            .dir_entries
            .insert((parent, name.to_string()), entry.clone());
        Ok(Some(entry))
    }

    pub fn stat_with_store(
        &mut self,
        inode: InodeId,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<Inode, FsError> {
        if let Ok(node) = self.stat_cached(inode, now_ms) {
            return Ok(node);
        }
        if self.lsm_degraded {
            return Err(FsError::InodeNotFound(inode));
        }
        let Some(ref mut lsm) = self.lsm else {
            return Err(FsError::InodeNotFound(inode));
        };
        let Some(node) = lsm.get_inode(store, inode)? else {
            return Err(FsError::InodeNotFound(inode));
        };
        self.hot_cache.put_inode(node.clone());
        self.engine.inodes.insert(inode, node.clone());
        self.touch_inode_clock(inode);
        Ok(node)
    }

    #[allow(clippy::type_complexity)]
    pub fn readdir_page_with_store(
        &mut self,
        dir: InodeId,
        cursor: &str,
        limit: u32,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(Vec<(String, DirEntry)>, bool, String), FsError> {
        self.heat.record_op(dir, now_ms);
        let page_cap = if limit == 0 {
            crate::wire::READDIR_DEFAULT_LIMIT
        } else {
            limit.clamp(1, crate::wire::READDIR_MAX_LIMIT)
        } as usize;
        if !self.lsm_degraded {
            if let Some(ref mut lsm) = self.lsm {
                return lsm.scan_dir_page(store, dir, cursor, page_cap);
            }
        }
        self.engine.readdir_page(dir, cursor, limit)
    }

    fn fault_inode_if_needed(
        &mut self,
        id: InodeId,
        store: Option<&dyn ShardStore>,
    ) -> Result<(), FsError> {
        if self.engine.inodes.contains_key(&id) || self.overlay_inodes.contains_key(&id) {
            return Ok(());
        }
        if self.lsm_degraded {
            return Ok(());
        }
        let (Some(ref mut lsm), Some(st)) = (self.lsm.as_mut(), store) else {
            return Ok(());
        };
        if let Some(node) = lsm.get_inode(st, id)? {
            self.hot_cache.put_inode(node.clone());
            self.engine.inodes.insert(id, node);
            self.touch_inode_clock(id);
        }
        Ok(())
    }

    fn fault_dirent_if_needed(
        &mut self,
        parent: InodeId,
        name: &str,
        store: Option<&dyn ShardStore>,
    ) -> Result<(), FsError> {
        let key = (parent, name.to_string());
        if self.engine.dir_entries.contains_key(&key) || self.overlay_dirents.contains_key(&key) {
            return Ok(());
        }
        if self.lsm_degraded {
            return Ok(());
        }
        let (Some(ref mut lsm), Some(st)) = (self.lsm.as_mut(), store) else {
            return Ok(());
        };
        if let Some(entry) = lsm.get_dirent(st, parent, name)? {
            self.hot_cache.put_dirent(parent, name.to_string(), entry.clone());
            self.engine.dir_entries.insert(key, entry);
        }
        Ok(())
    }

    fn fault_ancestors_if_needed(
        &mut self,
        id: InodeId,
        store: Option<&dyn ShardStore>,
    ) -> Result<(), FsError> {
        let mut cur = Some(id);
        let mut seen = std::collections::BTreeSet::new();
        while let Some(cur_id) = cur {
            if !seen.insert(cur_id) {
                break;
            }
            self.fault_inode_if_needed(cur_id, store)?;
            cur = self.effective_inode(cur_id).and_then(|n| n.parent);
        }
        Ok(())
    }

    fn fault_mutation_targets(
        &mut self,
        req: &FsRequest,
        store: Option<&dyn ShardStore>,
    ) -> Result<(), FsError> {
        if store.is_none() || self.lsm_degraded || self.lsm.is_none() {
            return Ok(());
        }
        match req {
            FsRequest::Mkdir { parent, name, .. }
            | FsRequest::Create { parent, name, .. } => {
                self.fault_inode_if_needed(*parent, store)?;
                self.fault_dirent_if_needed(*parent, name, store)?;
            }
            FsRequest::Unlink { parent, name, .. }
            | FsRequest::Rmdir { parent, name, .. } => {
                self.fault_inode_if_needed(*parent, store)?;
                self.fault_dirent_if_needed(*parent, name, store)?;
                if let Some(DirEntry::Inode(child)) = self.effective_dir_entry(*parent, name) {
                    self.fault_inode_if_needed(child, store)?;
                }
            }
            FsRequest::Rename {
                old_parent,
                old_name,
                new_parent,
                new_name,
                ..
            } => {
                self.fault_inode_if_needed(*old_parent, store)?;
                self.fault_dirent_if_needed(*old_parent, old_name, store)?;
                if let Some(DirEntry::Inode(src)) = self.effective_dir_entry(*old_parent, old_name)
                {
                    self.fault_inode_if_needed(src, store)?;
                }
                self.fault_ancestors_if_needed(*new_parent, store)?;
                self.fault_dirent_if_needed(*new_parent, new_name, store)?;
                if let Some(DirEntry::Inode(dst)) = self.effective_dir_entry(*new_parent, new_name)
                {
                    self.fault_inode_if_needed(dst, store)?;
                }
            }
            FsRequest::SetPerms { inode, .. }
            | FsRequest::SetDirSettings { dir: inode, .. }
            | FsRequest::CommitRollingAppend { inode, .. }
            | FsRequest::CommitTailAppend { inode, .. }
            | FsRequest::SealFile { inode, .. }
            | FsRequest::ReplaceExtents { inode, .. }
            | FsRequest::MarkExtentsShared { inode, .. } => {
                self.fault_inode_if_needed(*inode, store)?;
            }
            FsRequest::Hardlink {
                src_inode,
                dst_parent,
                dst_name,
                ..
            }
            | FsRequest::Reflink {
                src_inode,
                dst_parent,
                dst_name,
                ..
            } => {
                self.fault_inode_if_needed(*src_inode, store)?;
                self.fault_inode_if_needed(*dst_parent, store)?;
                self.fault_dirent_if_needed(*dst_parent, dst_name, store)?;
            }
            FsRequest::CreateReflink { parent, name, .. } => {
                self.fault_inode_if_needed(*parent, store)?;
                self.fault_dirent_if_needed(*parent, name, store)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub fn has_inode_and_ancestors_cached(&self, id: InodeId) -> bool {
        let mut cur = Some(id);
        let mut seen = std::collections::BTreeSet::new();
        while let Some(cur_id) = cur {
            if !seen.insert(cur_id) {
                return false;
            }
            let Some(node) = self.engine.inodes.get(&cur_id) else {
                return false;
            };
            cur = node.parent;
        }
        true
    }

    pub fn get_dir_settings_with_store(
        &mut self,
        dir: InodeId,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<ResolvedDirSettings, FsError> {
        self.fault_ancestors_if_needed(dir, Some(store))?;
        self.get_dir_settings_cached(dir, now_ms)
    }

    pub fn get_dir_settings_cached(
        &mut self,
        dir: InodeId,
        now_ms: u64,
    ) -> Result<ResolvedDirSettings, FsError> {
        self.heat.record_op(dir, now_ms);
        self.engine.get_dir_settings(dir)
    }

    /// Validate a mutating [`FsRequest`], build its [`WalOp`], apply it to the
    /// speculative overlay, and enqueue it in `next_batch`.
    pub fn enqueue_mutation(
        &mut self,
        req: FsRequest,
        target: ReplyTarget,
        now_ms: u64,
    ) -> Result<(), FsError> {
        self.enqueue_mutation_with_store(req, target, now_ms, None)
    }

    /// Same as [`Self::enqueue_mutation`], also consulting `store` for `O(log n)`
    /// LSM emptiness checks on `Rmdir`.
    pub fn enqueue_mutation_with_store(
        &mut self,
        req: FsRequest,
        target: ReplyTarget,
        now_ms: u64,
        store: Option<&dyn ShardStore>,
    ) -> Result<(), FsError> {
        if self.frozen {
            return Err(FsError::InvalidState(format!(
                "shard {} is frozen for merge",
                self.engine.shard_id
            )));
        }
        self.fault_mutation_targets(&req, store)?;
        let prev_virtual_next_inode = self.virtual_next_inode;
        let (op, response, heat_dir) = match req {
            FsRequest::Mkdir {
                parent,
                name,
                meta,
                settings,
                ..
            } => {
                match self.effective_inode_exists(parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(parent)),
                    None => return Err(FsError::InodeNotFound(parent)),
                }
                if self.effective_dir_entry(parent, &name).is_some() {
                    return Err(FsError::AlreadyExists { parent, name });
                }
                let inode = self.alloc_virtual_inode()?;
                let op = WalOp::Mkdir {
                    parent,
                    name,
                    inode,
                    meta: InodeMeta::new(meta.uid, meta.gid, meta.mode, now_ms),
                    settings,
                };
                (op, FsResponse::Mkdir(inode), parent)
            }
            FsRequest::Create {
                parent,
                name,
                meta,
                now_ms: req_now,
                ..
            } => {
                match self.effective_inode_exists(parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(parent)),
                    None => return Err(FsError::InodeNotFound(parent)),
                }
                if self.effective_dir_entry(parent, &name).is_some() {
                    return Err(FsError::AlreadyExists { parent, name });
                }
                let inode = self.alloc_virtual_inode()?;
                let op = WalOp::Create {
                    parent,
                    name,
                    inode,
                    meta: InodeMeta::new(meta.uid, meta.gid, meta.mode, req_now),
                    settings: None,
                };
                (op, FsResponse::Create(inode), parent)
            }
            FsRequest::Unlink { parent, name, .. } => {
                let inode = match self.effective_dir_entry(parent, &name) {
                    Some(DirEntry::Inode(id)) => id,
                    Some(DirEntry::Delegation {
                        child_shard,
                        child_root_inode,
                    }) => {
                        return Err(FsError::Delegated {
                            parent,
                            name,
                            child_shard,
                            child_root_inode,
                        });
                    }
                    None => return Err(FsError::NotFound { parent, name }),
                };
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                if node.kind != InodeKind::File {
                    return Err(FsError::NotAFile(inode));
                }
                let chunks = if node.nlink <= 1 {
                    ShardEngine::unshared_chunk_ids(&node.extents)
                } else {
                    Vec::new()
                };
                let op = WalOp::Unlink {
                    parent,
                    name,
                    inode,
                };
                (op, FsResponse::Unlink(chunks), parent)
            }
            FsRequest::Rmdir { parent, name, .. } => {
                let inode = match self.effective_dir_entry(parent, &name) {
                    Some(DirEntry::Inode(id)) => id,
                    Some(DirEntry::Delegation {
                        child_shard,
                        child_root_inode,
                    }) => {
                        return Err(FsError::Delegated {
                            parent,
                            name,
                            child_shard,
                            child_root_inode,
                        });
                    }
                    None => return Err(FsError::NotFound { parent, name }),
                };
                match self.effective_inode_exists(inode) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(inode)),
                    None => return Err(FsError::InodeNotFound(inode)),
                }
                if self.effective_dir_has_children(inode, store)? {
                    return Err(FsError::DirNotEmpty(inode));
                }
                let op = WalOp::Rmdir {
                    parent,
                    name,
                    inode,
                };
                (op, FsResponse::Rmdir, parent)
            }
            FsRequest::Rename {
                old_parent,
                old_name,
                new_parent,
                new_name,
                ..
            } => {
                let inode = match self.effective_dir_entry(old_parent, &old_name) {
                    Some(DirEntry::Inode(id)) => id,
                    Some(DirEntry::Delegation {
                        child_shard,
                        child_root_inode,
                    }) => {
                        return Err(FsError::Delegated {
                            parent: old_parent,
                            name: old_name,
                            child_shard,
                            child_root_inode,
                        });
                    }
                    None => {
                        return Err(FsError::NotFound {
                            parent: old_parent,
                            name: old_name,
                        });
                    }
                };
                match self.effective_inode_exists(new_parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(new_parent)),
                    None => return Err(FsError::InodeNotFound(new_parent)),
                }
                let src_kind = self
                    .effective_inode_exists(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                let is_self_rename = old_parent == new_parent && old_name == new_name;
                let replaced_inode = if is_self_rename {
                    None
                } else {
                    match self.effective_dir_entry(new_parent, &new_name) {
                        None => None,
                        Some(DirEntry::Inode(existing_id)) if existing_id == inode => None,
                        Some(DirEntry::Inode(existing_id))
                            if src_kind == InodeKind::File
                                && self.effective_inode_exists(existing_id)
                                    == Some(InodeKind::File) =>
                        {
                            Some(existing_id)
                        }
                        Some(_) => {
                            return Err(FsError::AlreadyExists {
                                parent: new_parent,
                                name: new_name,
                            });
                        }
                    }
                };
                if !is_self_rename && src_kind == InodeKind::Dir {
                    let mut cur = Some(new_parent);
                    while let Some(id) = cur {
                        if id == inode {
                            return Err(FsError::InvalidState(
                                "cannot rename directory into its own subtree".into(),
                            ));
                        }
                        cur = self.effective_inode(id).and_then(|n| n.parent);
                    }
                }
                let replaced_extents = replaced_inode
                    .and_then(|id| self.effective_inode(id))
                    .filter(|n| n.nlink <= 1)
                    .map(|n| n.extents.into_iter().filter(|e| !e.shared).collect())
                    .unwrap_or_default();
                let op = WalOp::Rename {
                    src_parent: old_parent,
                    src_name: old_name,
                    dst_parent: new_parent,
                    dst_name: new_name,
                    inode,
                    now_ms,
                    replaced_inode,
                };
                (op, FsResponse::Rename(replaced_extents), old_parent)
            }
            FsRequest::SetPerms {
                inode,
                uid,
                gid,
                mode,
                mtime_ms,
                ..
            } => {
                if self.effective_inode_exists(inode).is_none() {
                    return Err(FsError::InodeNotFound(inode));
                }
                let op = WalOp::SetPerms {
                    inode,
                    uid,
                    gid,
                    mode: mode as u16,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::SetPerms, inode)
            }
            FsRequest::SetDirSettings { dir, settings, .. } => {
                if self.effective_inode_exists(dir).is_none() {
                    return Err(FsError::InodeNotFound(dir));
                }
                let op = WalOp::SetDirSettings {
                    inode: dir,
                    settings,
                    now_ms,
                };
                (op, FsResponse::SetDirSettings, dir)
            }
            FsRequest::CommitRollingAppend {
                inode,
                extent,
                mtime_ms,
                ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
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
                let op = WalOp::CommitRollingAppend {
                    inode,
                    extent,
                    new_size,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::CommitRollingAppend, inode)
            }
            FsRequest::CommitTailAppend {
                inode,
                new_size,
                mtime_ms,
                ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                if node.kind != InodeKind::File {
                    return Err(FsError::NotAFile(inode));
                }
                let tail = node.extents.last().ok_or(FsError::TailSealed(inode))?;
                if tail.sealed {
                    return Err(FsError::TailSealed(inode));
                }
                let added = new_size.saturating_sub(node.meta.size);
                let new_tail_len = tail.len.checked_add(added).ok_or_else(|| {
                    FsError::InvalidState(format!(
                        "tail length overflow for inode {inode}: {} + {added}",
                        tail.len
                    ))
                })?;
                let _ = tail.chunk_offset.checked_add(new_tail_len).ok_or_else(|| {
                    FsError::InvalidState(format!(
                        "tail chunk range overflow for inode {inode}: {} + {new_tail_len}",
                        tail.chunk_offset
                    ))
                })?;
                let checked_size = node.meta.size.checked_add(added).ok_or_else(|| {
                    FsError::InvalidState(format!(
                        "file size overflow for inode {inode}: {} + {added}",
                        node.meta.size
                    ))
                })?;
                let op = WalOp::CommitTailAppend {
                    inode,
                    new_tail_len,
                    new_size: checked_size,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::CommitTailAppend, inode)
            }
            FsRequest::SealFile {
                inode, mtime_ms, ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                if node.kind != InodeKind::File {
                    return Err(FsError::NotAFile(inode));
                }
                let op = WalOp::SealFile {
                    inode,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::SealFile, inode)
            }
            FsRequest::ReplaceExtents {
                inode,
                expected_extents_len,
                new_extents,
                now_ms: req_now,
                ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                let old_extents =
                    validate_replace_extents(&node, expected_extents_len, &new_extents)?;
                let op = WalOp::ReplaceExtents {
                    inode,
                    expected_extents_len,
                    new_extents,
                    now_ms: req_now,
                };
                (op, FsResponse::ReplaceExtents(old_extents), inode)
            }
            FsRequest::Hardlink {
                src_inode,
                dst_parent,
                dst_name,
                now_ms: req_now,
                ..
            } => {
                let src = self
                    .effective_inode(src_inode)
                    .ok_or(FsError::InodeNotFound(src_inode))?;
                if src.kind != InodeKind::File {
                    return Err(FsError::NotAFile(src_inode));
                }
                let _ = src.nlink.checked_add(1).ok_or_else(|| {
                    FsError::InvalidState(format!("nlink overflow on inode {src_inode}"))
                })?;
                match self.effective_inode_exists(dst_parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(dst_parent)),
                    None => return Err(FsError::InodeNotFound(dst_parent)),
                }
                if self.effective_dir_entry(dst_parent, &dst_name).is_some() {
                    return Err(FsError::AlreadyExists {
                        parent: dst_parent,
                        name: dst_name,
                    });
                }
                let op = WalOp::Hardlink {
                    src_inode,
                    dst_parent,
                    dst_name,
                    now_ms: req_now,
                };
                (op, FsResponse::Hardlink, dst_parent)
            }
            FsRequest::Reflink {
                src_inode,
                dst_parent,
                dst_name,
                src_offset,
                len,
                now_ms: req_now,
                ..
            } => {
                let src = self
                    .effective_inode(src_inode)
                    .ok_or(FsError::InodeNotFound(src_inode))?;
                if src.kind != InodeKind::File {
                    return Err(FsError::NotAFile(src_inode));
                }
                let _ = slice_extents_for_reflink(&src.extents, src.meta.size, src_offset, len)
                    .map_err(FsError::InvalidState)?;
                match self.effective_inode_exists(dst_parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(dst_parent)),
                    None => return Err(FsError::InodeNotFound(dst_parent)),
                }
                if self.effective_dir_entry(dst_parent, &dst_name).is_some() {
                    return Err(FsError::AlreadyExists {
                        parent: dst_parent,
                        name: dst_name,
                    });
                }
                let dst_inode = self.alloc_virtual_inode()?;
                let op = WalOp::Reflink {
                    src_inode,
                    dst_parent,
                    dst_name,
                    dst_inode,
                    src_offset,
                    len,
                    now_ms: req_now,
                };
                (op, FsResponse::Reflink(dst_inode), dst_parent)
            }
            FsRequest::MarkExtentsShared {
                inode,
                now_ms: req_now,
                ..
            } => {
                let mut node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                if node.kind != InodeKind::File {
                    return Err(FsError::NotAFile(inode));
                }
                if node.extents.iter().any(|e| !e.sealed) {
                    return Err(FsError::InvalidState(format!(
                        "cannot mark unsealed extents shared on inode {inode}"
                    )));
                }
                for ext in &mut node.extents {
                    ext.shared = true;
                }
                node.meta.ctime_ms = req_now;
                let op = WalOp::MarkExtentsShared {
                    inode,
                    now_ms: req_now,
                };
                (op, FsResponse::MarkExtentsShared(node), inode)
            }
            FsRequest::CreateReflink {
                parent,
                name,
                meta,
                extents,
                now_ms: req_now,
                ..
            } => {
                match self.effective_inode_exists(parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(parent)),
                    None => return Err(FsError::InodeNotFound(parent)),
                }
                if self.effective_dir_entry(parent, &name).is_some() {
                    return Err(FsError::AlreadyExists { parent, name });
                }
                let (_, shared_extents) = validate_reflink_extents(&extents)?;
                let inode = self.alloc_virtual_inode()?;
                let op = WalOp::CreateReflink {
                    parent,
                    name,
                    inode,
                    meta,
                    extents: shared_extents,
                    now_ms: req_now,
                };
                (op, FsResponse::CreateReflink(inode), parent)
            }
            _ => {
                return Err(FsError::InvalidState(
                    "non-WAL request passed to enqueue_mutation".into(),
                ));
            }
        };

        self.heat.record_op(heat_dir, now_ms);
        let wal_bytes = morze_lfs_proto::disk_codec::encode_wal_op_packed(&op)
            .map_err(FsError::Corrupt)?;
        let framed_len = morze_log::HEADER_LEN.saturating_add(wal_bytes.len());
        if framed_len > morze_log::DEFAULT_MAX_RPC_BYTES {
            self.virtual_next_inode = prev_virtual_next_inode;
            return Err(FsError::RecordTooLarge {
                encoded_bytes: framed_len,
                max_bytes: morze_log::DEFAULT_MAX_RPC_BYTES,
            });
        }
        let mut next_inode = self.virtual_next_inode.unwrap_or(self.engine.next_inode);
        apply_op_to_overlay(
            &self.engine,
            &mut self.overlay_inodes,
            &mut self.overlay_dirents,
            &mut next_inode,
            &op,
        );
        self.virtual_next_inode = if next_inode > self.engine.next_inode {
            Some(next_inode)
        } else {
            None
        };
        self.next_batch.push(PendingMutation {
            op,
            target,
            response,
            wal_bytes,
        });
        Ok(())
    }
}
