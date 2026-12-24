//! Straight-line filesystem client handle executed inside a
//! [`crate::fiber::FiberFsReactor`] fiber.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{CnodeCommand, PoolId, ProtectionSpec};
use cnode::{ChunkId, KvOp};
use morze_cnode_client::{CnodeOp, CnodeOutcome};
use morze_lfs_proto::model::{
    DirEntry, DirSettings, FileExtent, FsShardId, Inode, InodeId, InodeMeta, ResolvedDirSettings,
};
use morze_lfs_proto::wire::{FsRequest, FsResponse, LfsNodeInfo, READDIR_DEFAULT_LIMIT};
use morze_snode_client::{AsyncSnodeOutcome, FiberSnodeHandle, SnodeClientError};
use reactor::fiber::GenericFiberApi;

use crate::async_helpers::{
    checked_file_alloc_len, copy_extent_into, is_definitive_reject, is_stale_epoch_snode,
    plan_range_reads, FsSharedRouting, KV_LIST_LIMIT,
};
use crate::dir_ops::check_readdir_progress;
use crate::fiber::{FsFiberOp, FsFiberOutcome};
use crate::locks_gc::PendingGcRecord;
use crate::rpc::is_failover_rpc_code;
use crate::shard_ops::{lease_key, shard_key};
use crate::{
    fs_prot_to_snode, is_not_found_snode_err, now_ms, snode_prot_to_fs, split_path, FsClientError,
    FS_NODES_PREFIX, ROOT_INODE_ID, ROOT_SHARD_ID,
};

fn unwrap_snode_outcome(r: FsFiberOutcome) -> Option<AsyncSnodeOutcome> {
    match r {
        FsFiberOutcome::Snode(o) => Some(o),
        _ => None,
    }
}

/// Non-blocking straight-line filesystem client handle usable inside a
/// [`crate::fiber::FiberFsReactor`] fiber.
pub struct FiberFsClient<'a, 'b> {
    api: &'a mut GenericFiberApi<'b, FsFiberOp, FsFiberOutcome>,
    routing: Rc<RefCell<FsSharedRouting>>,
}

impl<'a, 'b> FiberFsClient<'a, 'b> {
    pub(crate) fn new(
        api: &'a mut GenericFiberApi<'b, FsFiberOp, FsFiberOutcome>,
        routing: Rc<RefCell<FsSharedRouting>>,
    ) -> Self {
        Self { api, routing }
    }

    fn cnode_call(&mut self, op: CnodeOp) -> Result<CnodeOutcome, FsClientError> {
        match self.api.yield_op(FsFiberOp::Cnode(op)) {
            FsFiberOutcome::Cnode(CnodeOutcome::Error(e)) => Err(e.into()),
            FsFiberOutcome::Cnode(o) => Ok(o),
            _ => Err(FsClientError::UnexpectedReply("expected Cnode outcome")),
        }
    }

    fn lfs_call_addr(
        &mut self,
        addr: SocketAddr,
        op: u8,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, FsClientError> {
        match self.api.yield_op(FsFiberOp::Lfs { addr, op, payload }) {
            FsFiberOutcome::Lfs(res) => res,
            _ => Err(FsClientError::UnexpectedReply("expected Lfs outcome")),
        }
    }

    fn snode_handle(&mut self) -> FiberSnodeHandle<'_, 'b, FsFiberOp, FsFiberOutcome> {
        FiberSnodeHandle::new(self.api, FsFiberOp::Snode, unwrap_snode_outcome)
    }

    fn cnode_kv_get(&mut self, key: String) -> Result<Option<(String, KvEntry)>, FsClientError> {
        match self.cnode_call(CnodeOp::KvGet { key })? {
            CnodeOutcome::KvGet(v) => Ok(v),
            _ => Err(FsClientError::UnexpectedReply("expected KvGet")),
        }
    }

    fn cnode_kv_list_all(&mut self, prefix: &str) -> Result<Vec<(String, KvEntry)>, FsClientError> {
        let mut all = Vec::new();
        let mut cursor = String::new();
        loop {
            match self.cnode_call(CnodeOp::KvList {
                prefix: prefix.to_string(),
                cursor: cursor.clone(),
                limit: KV_LIST_LIMIT,
            })? {
                CnodeOutcome::KvList {
                    entries,
                    next_cursor,
                } => {
                    all.extend(entries);
                    if next_cursor.is_empty() {
                        break;
                    }
                    if next_cursor <= cursor {
                        return Err(FsClientError::Protocol(format!(
                            "non-monotonic kv_list cursor: prev={cursor:?}, next={next_cursor:?}"
                        )));
                    }
                    cursor = next_cursor;
                }
                _ => return Err(FsClientError::UnexpectedReply("expected KvList")),
            }
        }
        Ok(all)
    }

    fn cnode_lease_get(&mut self, key: String) -> Result<Option<LeaseRecord>, FsClientError> {
        match self.cnode_call(CnodeOp::LeaseGet { key })? {
            CnodeOutcome::LeaseGet(v) => Ok(v),
            _ => Err(FsClientError::UnexpectedReply("expected LeaseGet")),
        }
    }

    fn cnode_put_kv(&mut self, key: &str, value: &[u8]) -> Result<(), FsClientError> {
        match self.cnode_call(CnodeOp::Propose(CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Put {
                key: key.to_owned(),
                value: value.to_vec(),
                lease_key: None,
            }],
        }))? {
            CnodeOutcome::Proposed(_) => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected Proposed")),
        }
    }

    fn cnode_delete_kv(&mut self, key: &str) -> Result<(), FsClientError> {
        match self.cnode_call(CnodeOp::Propose(CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Delete {
                key: key.to_owned(),
            }],
        }))? {
            CnodeOutcome::Proposed(_) => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected Proposed")),
        }
    }

    /// Refresh the shared `snode` [`cnode::map::ClusterMap`] from `cnode`.
    pub fn refresh_snode_map(&mut self) -> Result<u64, FsClientError> {
        let map = match self.cnode_call(CnodeOp::GetMap { since_epoch: 0 })? {
            CnodeOutcome::Map(m) => m,
            _ => return Err(FsClientError::UnexpectedReply("expected Map")),
        };
        let epoch = map.map_epoch;
        let _ = self.api.yield_op(FsFiberOp::RefreshSnodeMap { map });
        Ok(epoch)
    }

    /// Discover registered `lfsnode` servers from `cnode` KV prefix `fs/nodes/`.
    pub fn discover_nodes(&mut self) -> Result<Vec<LfsNodeInfo>, FsClientError> {
        let entries = self.cnode_kv_list_all(FS_NODES_PREFIX)?;
        Ok(self.routing.borrow_mut().apply_discovered(entries))
    }

    fn lookup_shard_owner_id(&mut self, shard_id: FsShardId) -> Option<u64> {
        let lease_owner = self
            .cnode_lease_get(lease_key(shard_id))
            .ok()
            .flatten()
            .and_then(|l| l.owner);
        lease_owner.or_else(|| {
            self.cnode_kv_get(shard_key(shard_id))
                .ok()
                .flatten()
                .and_then(|(_, e)| {
                    morze_lfs_proto::disk_codec::decode_shard_record_packed(&e.value).ok()
                })
                .and_then(|rec| rec.leader_lfsnode)
        })
    }

    fn call_shard(
        &mut self,
        shard_id: FsShardId,
        mut req: FsRequest,
    ) -> Result<FsResponse, FsClientError> {
        if self.routing.borrow().nodes.is_empty() {
            self.discover_nodes()?;
        }
        if self.routing.borrow().nodes.is_empty() {
            return Err(FsClientError::NoNodes);
        }
        if req.request_id() == 0 {
            let (cid, rid) = {
                let mut r = self.routing.borrow_mut();
                (r.client_id, r.next_req_id())
            };
            req.set_idempotency_key(cid, rid);
        }
        let op = req.op();
        let payload = req.to_capnp();

        let cached_owner = self.routing.borrow().shard_owners.get(&shard_id).copied();
        if let Some(owner_addr) = cached_owner {
            match self.lfs_call_addr(owner_addr, op, payload.clone()) {
                Ok(body) => return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs),
                Err(FsClientError::Rpc { code, .. }) if is_failover_rpc_code(code) => {
                    self.routing.borrow_mut().shard_owners.remove(&shard_id);
                }
                Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                    self.routing.borrow_mut().shard_owners.remove(&shard_id);
                    let _ = self.discover_nodes();
                }
                Err(e) => return Err(e),
            }
        }

        if let Some(owner_id) = self.lookup_shard_owner_id(shard_id) {
            let owner_addr = self.routing.borrow().owner_addr(owner_id, shard_id);
            if let Some(addr) = owner_addr {
                match self.lfs_call_addr(addr, op, payload.clone()) {
                    Ok(body) => {
                        self.routing.borrow_mut().shard_owners.insert(shard_id, addr);
                        return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                    }
                    Err(FsClientError::Rpc { code, .. }) if is_failover_rpc_code(code) => {}
                    Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                        self.routing.borrow_mut().shard_owners.remove(&shard_id);
                        let _ = self.discover_nodes();
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        let addrs: Vec<SocketAddr> = self.routing.borrow().nodes.values().copied().collect();
        let mut last_err = FsClientError::NoNodes;
        for addr in addrs {
            match self.lfs_call_addr(addr, op, payload.clone()) {
                Ok(body) => {
                    self.routing.borrow_mut().shard_owners.insert(shard_id, addr);
                    return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                }
                Err(FsClientError::Rpc { code, message }) if is_failover_rpc_code(code) => {
                    let _ = self.discover_nodes();
                    if let Some(owner_id) = self.lookup_shard_owner_id(shard_id) {
                        let owner_addr = self.routing.borrow().owner_addr(owner_id, shard_id);
                        if let Some(o_addr) = owner_addr {
                            if o_addr != addr {
                                match self.lfs_call_addr(o_addr, op, payload.clone()) {
                                    Ok(body) => {
                                        self.routing
                                            .borrow_mut()
                                            .shard_owners
                                            .insert(shard_id, o_addr);
                                        return FsResponse::from_capnp(op, &body)
                                            .map_err(FsClientError::Fs);
                                    }
                                    Err(FsClientError::Rpc { code: rc, .. })
                                        if is_failover_rpc_code(rc) => {}
                                    Err(e) => return Err(e),
                                }
                            }
                        }
                    }
                    if matches!(last_err, FsClientError::NoNodes) {
                        last_err = FsClientError::Rpc { code, message };
                    }
                }
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    fn root_meta_pool_id(&mut self) -> Result<PoolId, FsClientError> {
        let (_, entry) = self
            .cnode_kv_get(shard_key(ROOT_SHARD_ID))?
            .ok_or_else(|| FsClientError::Fs("root shard not initialized".to_string()))?;
        let rec = morze_lfs_proto::disk_codec::decode_shard_record_packed(&entry.value)
            .map_err(FsClientError::Fs)?;
        Ok(rec.meta_pool_id)
    }

    fn walk_parts(&mut self, parts: &[&str], path: &str) -> Result<(FsShardId, InodeId), FsClientError> {
        let (mut cur_shard, mut cur_inode) = (ROOT_SHARD_ID, ROOT_INODE_ID);
        for part in parts {
            match self.lookup_entry(cur_shard, cur_inode, part)? {
                Some(DirEntry::Inode(id)) => cur_inode = id,
                Some(DirEntry::Delegation { child_shard, child_root_inode }) => {
                    cur_shard = child_shard;
                    cur_inode = child_root_inode;
                }
                None => return Err(FsClientError::NotFound(path.to_string())),
            }
        }
        Ok((cur_shard, cur_inode))
    }

    /// Resolve `path` to `(parent_shard, parent_inode, leaf_name)`.
    pub fn resolve_parent(&mut self, path: &str) -> Result<(FsShardId, InodeId, String), FsClientError> {
        let parts = split_path(path)?;
        if parts.is_empty() {
            return Err(FsClientError::InvalidPath("root path has no parent".to_string()));
        }
        let (shard, inode) = self.walk_parts(&parts[..parts.len() - 1], path)?;
        Ok((shard, inode, parts[parts.len() - 1].to_string()))
    }

    /// Resolve `path` to `(shard_id, inode_id)`.
    pub fn resolve_path(&mut self, path: &str) -> Result<(FsShardId, InodeId), FsClientError> {
        let parts = split_path(path)?;
        self.walk_parts(&parts, path)
    }

    /// Look up a single child entry under `(shard_id, parent)`.
    pub fn lookup_entry(
        &mut self,
        shard_id: FsShardId,
        parent: InodeId,
        name: &str,
    ) -> Result<Option<DirEntry>, FsClientError> {
        let req = FsRequest::Lookup {
            shard_id,
            parent,
            name: name.to_string(),
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::Lookup(entry) => Ok(entry),
            _ => Err(FsClientError::UnexpectedReply("expected Lookup")),
        }
    }

    /// Look up `path` and return its [`DirEntry`] if present.
    pub fn lookup(&mut self, path: &str) -> Result<Option<DirEntry>, FsClientError> {
        let parts = split_path(path)?;
        if parts.is_empty() {
            return Ok(Some(DirEntry::Inode(ROOT_INODE_ID)));
        }
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        self.lookup_entry(shard_id, parent, &name)
    }

    /// Return the full [`Inode`] metadata for `path`.
    pub fn stat(&mut self, path: &str) -> Result<Inode, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => Ok(ino),
            _ => Err(FsClientError::UnexpectedReply("expected Stat")),
        }
    }

    /// Create a directory with optional inheritable [`DirSettings`].
    pub fn mkdir(
        &mut self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let req = FsRequest::Mkdir {
            shard_id,
            parent,
            name,
            meta: InodeMeta::new(0, 0, 0o755, now_ms()),
            settings,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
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
        let req = FsRequest::Create {
            shard_id,
            parent,
            name,
            meta: InodeMeta::new(0, 0, 0o644, ts),
            now_ms: ts,
            client_id: 0,
            request_id: 0,
        };
        let id = match self.call_shard(shard_id, req)? {
            FsResponse::Create(id) => id,
            _ => return Err(FsClientError::UnexpectedReply("expected Create")),
        };
        if let Some(s) = settings {
            let sreq = FsRequest::SetDirSettings {
                shard_id,
                dir: id,
                settings: s,
                client_id: 0,
                request_id: 0,
            };
            match self.call_shard(shard_id, sreq)? {
                FsResponse::SetDirSettings => {}
                _ => return Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
            }
        }
        Ok(id)
    }

    /// List all entries in `path`, enforcing strictly monotonic pagination cursors.
    pub fn readdir(&mut self, path: &str) -> Result<Vec<(String, DirEntry)>, FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        let mut all = Vec::new();
        let mut cursor = String::new();
        loop {
            let req = FsRequest::Readdir {
                shard_id,
                dir,
                cursor: cursor.clone(),
                limit: READDIR_DEFAULT_LIMIT,
            };
            match self.call_shard(shard_id, req)? {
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
        let req = FsRequest::Unlink {
            shard_id,
            parent,
            name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::Unlink(chunks) => Ok(chunks),
            _ => Err(FsClientError::UnexpectedReply("expected Unlink")),
        }
    }

    /// Remove an empty directory.
    pub fn rmdir(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let req = FsRequest::Rmdir {
            shard_id,
            parent,
            name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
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
        let req = FsRequest::Rename {
            shard_id: src_shard,
            old_parent,
            old_name,
            new_parent,
            new_name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(src_shard, req)? {
            FsResponse::Rename(replaced) => {
                self.gc_replaced_extents(&replaced)?;
                Ok(())
            }
            _ => Err(FsClientError::UnexpectedReply("expected Rename")),
        }
    }

    fn gc_replaced_extents(&mut self, extents: &[FileExtent]) -> Result<(), FsClientError> {
        let mut pending = Vec::new();
        for ext in extents {
            if ext.len > 0 {
                let record = PendingGcRecord::new(ext.pool_id, ext.chunk_id, ext.protection.clone());
                let key = record.kv_key();
                let bytes = record.to_json_bytes()?;
                self.cnode_put_kv(&key, &bytes)?;
                pending.push((key, record));
            }
        }
        let mut first_err: Option<FsClientError> = None;
        for (key, record) in pending {
            let prot = fs_prot_to_snode(&record.protection);
            match self.snode_delete_protected(record.entry.pool_id, record.entry.chunk_id, prot) {
                Ok(_) => {}
                Err(ref err) if is_not_found_snode_err(err) => {}
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err.into());
                    }
                    continue;
                }
            }
            if let Err(err) = self.cnode_delete_kv(&key) {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Create a copy-on-write reflink at `dst` sharing extents with `src`.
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
            let req = FsRequest::Reflink {
                shard_id: src_shard,
                src_inode,
                dst_parent,
                dst_name,
                src_offset,
                len,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            };
            match self.call_shard(src_shard, req)? {
                FsResponse::Reflink(id) => Ok(id),
                _ => Err(FsClientError::UnexpectedReply("expected Reflink")),
            }
        } else {
            let mreq = FsRequest::MarkExtentsShared {
                shard_id: src_shard,
                inode: src_inode,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            };
            let src_ino = match self.call_shard(src_shard, mreq)? {
                FsResponse::MarkExtentsShared(ino) => ino,
                _ => return Err(FsClientError::UnexpectedReply("expected MarkExtentsShared")),
            };
            let (extents, slice_len, _) = morze_lfs_proto::slice_extents_for_reflink(
                &src_ino.extents,
                src_ino.meta.size,
                src_offset,
                len,
            )
            .map_err(FsClientError::Fs)?;
            let mut meta = InodeMeta::new(src_ino.meta.uid, src_ino.meta.gid, src_ino.meta.mode, ts);
            meta.size = slice_len;
            let creq = FsRequest::CreateReflink {
                shard_id: dst_shard,
                parent: dst_parent,
                name: dst_name,
                meta,
                extents,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            };
            match self.call_shard(dst_shard, creq)? {
                FsResponse::CreateReflink(id) => Ok(id),
                _ => Err(FsClientError::UnexpectedReply("expected CreateReflink")),
            }
        }
    }

    /// Seal `path` so no further tail appends are accepted.
    pub fn seal_file(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let req = FsRequest::SealFile {
            shard_id,
            inode,
            mtime_ms: now_ms(),
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::SealFile => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SealFile")),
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

    /// Update sparse [`DirSettings`] on a directory or file inode.
    pub fn set_dir_settings(
        &mut self,
        path: &str,
        settings: DirSettings,
    ) -> Result<(), FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        let req = FsRequest::SetDirSettings {
            shard_id,
            dir,
            settings,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::SetDirSettings => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
        }
    }

    fn with_snode_retry<T>(
        &mut self,
        mut f: impl FnMut(&mut FiberSnodeHandle<'_, 'b, FsFiberOp, FsFiberOutcome>) -> Result<T, SnodeClientError>,
    ) -> Result<T, SnodeClientError> {
        let mut h = self.snode_handle();
        let res = f(&mut h);
        drop(h);
        match res {
            Err(ref err) if is_stale_epoch_snode(err) => {
                let _ = self.refresh_snode_map();
                let mut h = self.snode_handle();
                f(&mut h)
            }
            other => other,
        }
    }

    fn snode_put_protected(&mut self, pool_id: PoolId, chunk_id: ChunkId, data: Vec<u8>, prot: ProtectionSpec) -> Result<(usize, bool), SnodeClientError> {
        self.with_snode_retry(|h| h.put_protected(pool_id, chunk_id, data.clone(), prot))
    }

    fn snode_get_protected(&mut self, pool_id: PoolId, chunk_id: ChunkId, prot: ProtectionSpec) -> Result<Vec<u8>, SnodeClientError> {
        self.with_snode_retry(|h| h.get_protected(pool_id, chunk_id, prot))
    }

    fn snode_get_range_protected(&mut self, pool_id: PoolId, chunk_id: ChunkId, offset: u64, len: u32, prot: ProtectionSpec) -> Result<Vec<u8>, SnodeClientError> {
        self.with_snode_retry(|h| h.get_range_protected(pool_id, chunk_id, offset, len, prot))
    }

    fn snode_delete_protected(&mut self, pool_id: PoolId, chunk_id: ChunkId, prot: ProtectionSpec) -> Result<usize, SnodeClientError> {
        self.with_snode_retry(|h| h.delete_protected(pool_id, chunk_id, prot))
    }

    fn ensure_pool_encoding(&mut self, pool_id: PoolId, prot: ProtectionSpec) {
        if !matches!(
            self.api.yield_op(FsFiberOp::HasPoolEncoding { pool_id, prot }),
            FsFiberOutcome::PoolEncoding(true)
        ) {
            let _ = self.refresh_snode_map();
        }
    }

    /// Read all extents of `path` directly from `snode` (`Replicate`, `Ec`, or `UniformLrc`).
    pub fn read_file(&mut self, path: &str) -> Result<Vec<u8>, FsClientError> {
        let ino = self.stat(path)?;
        let mut out = vec![0u8; checked_file_alloc_len(ino.meta.size)?];
        for ext in &ino.extents {
            if ext.len == 0 {
                continue;
            }
            let prot = fs_prot_to_snode(&ext.protection);
            let chunk = self.snode_get_protected(ext.pool_id, ext.chunk_id, prot)?;
            copy_extent_into(&mut out, ext, &chunk, path)?;
        }
        Ok(out)
    }

    /// Read byte range `[offset, offset + len)` from `path` directly from `snode`
    /// (`Replicate`, `Ec`, or `UniformLrc`).
    pub fn read_range(
        &mut self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        let ino = self.stat(path)?;
        let (mut out, plan) = plan_range_reads(&ino, offset, len)?;
        for (ext, chunk_off, req_len_u32, dst_start) in plan {
            let prot = fs_prot_to_snode(&ext.protection);
            let slice = self.snode_get_range_protected(
                ext.pool_id,
                ext.chunk_id,
                chunk_off,
                req_len_u32,
                prot,
            )?;
            let req_len = req_len_u32 as usize;
            if slice.len() < req_len {
                return Err(FsClientError::Fs(format!(
                    "chunk {} too short at offset {chunk_off}: need {req_len}, got {}",
                    ext.chunk_id,
                    slice.len()
                )));
            }
            out[dst_start..dst_start + req_len].copy_from_slice(&slice[..req_len]);
        }
        Ok(out)
    }

    fn resolve_write_target(
        &mut self,
        path: &str,
    ) -> Result<(FsShardId, InodeId, Inode, PoolId, ProtectionSpec), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let cur = match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let resolved = match self.call_shard(
            shard_id,
            FsRequest::GetDirSettings {
                shard_id,
                dir: inode,
            },
        )? {
            FsResponse::GetDirSettings(s) => s,
            _ => return Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
        };
        let pool_id = match resolved.pool_id {
            Some(p) => p,
            None => self.root_meta_pool_id()?,
        };
        let prot = fs_prot_to_snode(&resolved.default_protection);
        Ok((shard_id, inode, cur, pool_id, prot))
    }

    /// Write `data` to `path` as a sealed chunk under the directory's resolved
    /// protection (`Replicate`, `Ec`, or `UniformLrc`), replacing existing extents.
    pub fn write_file(&mut self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
        let (shard_id, inode, cur, pool_id, prot) = self.resolve_write_target(path)?;
        let chunk_id = self.routing.borrow_mut().next_chunk_id(&prot);
        let new_extents = if !data.is_empty() {
            self.ensure_pool_encoding(pool_id, prot);
            self.snode_put_protected(pool_id, chunk_id, data.to_vec(), prot)?;
            vec![FileExtent {
                file_offset: 0,
                len: data.len() as u64,
                pool_id,
                chunk_id,
                chunk_offset: 0,
                protection: snode_prot_to_fs(&prot),
                sealed: true,
                shared: false,
            }]
        } else {
            Vec::new()
        };
        if cur.extents.is_empty() {
            if let Some(ext) = new_extents.into_iter().next() {
                let req = FsRequest::CommitRollingAppend {
                    shard_id,
                    inode,
                    extent: ext,
                    mtime_ms: now_ms(),
                    client_id: 0,
                    request_id: 0,
                };
                match self.call_shard(shard_id, req) {
                    Ok(FsResponse::CommitRollingAppend) => {}
                    Ok(_) => {
                        let _ = self.snode_delete_protected(pool_id, chunk_id, prot);
                        return Err(FsClientError::UnexpectedReply("expected CommitRollingAppend"));
                    }
                    Err(e) => {
                        if is_definitive_reject(&e) {
                            let _ = self.snode_delete_protected(pool_id, chunk_id, prot);
                        }
                        return Err(e);
                    }
                }
            }
        } else {
            let req = FsRequest::ReplaceExtents {
                shard_id,
                inode,
                expected_extents_len: cur.extents.len(),
                new_extents,
                now_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            };
            match self.call_shard(shard_id, req) {
                Ok(FsResponse::ReplaceExtents(old)) => self.gc_replaced_extents(&old)?,
                Ok(_) => {
                    if !data.is_empty() {
                        let _ = self.snode_delete_protected(pool_id, chunk_id, prot);
                    }
                    return Err(FsClientError::UnexpectedReply("expected ReplaceExtents"));
                }
                Err(e) => {
                    if !data.is_empty() && is_definitive_reject(&e) {
                        let _ = self.snode_delete_protected(pool_id, chunk_id, prot);
                    }
                    return Err(e);
                }
            }
        }
        Ok(data.len() as u64)
    }

    /// Append `data` to `path` as a new sealed extent (`Replicate`, `Ec`, or `UniformLrc`).
    pub fn append_extent(&mut self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
        let (shard_id, inode, cur, pool_id, prot) = self.resolve_write_target(path)?;
        let chunk_id = self.routing.borrow_mut().next_chunk_id(&prot);
        if !data.is_empty() {
            match prot {
                ProtectionSpec::Replicate { .. } => {
                    self.snode_handle()
                        .append(pool_id, chunk_id, 0, data.to_vec(), prot)?;
                    self.seal_extent(pool_id, chunk_id, prot)?;
                }
                ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. } => {
                    self.ensure_pool_encoding(pool_id, prot);
                    self.snode_put_protected(pool_id, chunk_id, data.to_vec(), prot)?;
                }
            }
        }
        let extent = FileExtent {
            file_offset: cur.meta.size,
            len: data.len() as u64,
            pool_id,
            chunk_id,
            chunk_offset: 0,
            protection: snode_prot_to_fs(&prot),
            sealed: true,
            shared: false,
        };
        let req = FsRequest::CommitRollingAppend {
            shard_id,
            inode,
            extent,
            mtime_ms: now_ms(),
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::CommitRollingAppend => Ok(cur.meta.size + data.len() as u64),
            _ => Err(FsClientError::UnexpectedReply("expected CommitRollingAppend")),
        }
    }

    /// Seal a replicated chunk extent directly on `snode`, returning its final length.
    pub fn seal_extent(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<u64, FsClientError> {
        Ok(self.snode_handle().seal(pool_id, chunk_id, prot)?)
    }
}
