//! Tokio async adapter for `morze-fs-client`.
//!
//! Enabled via `features = ["tokio"]`. Provides a `Clone + Send + Sync`
//! [`TokioFsClient`] built on [`TokioCnodeClient`], [`TokioSnodeClient`], and a
//! lightweight `lfsnode` Shinkansen UDP driver task backed by `QueueBearer`.

use std::net::SocketAddr;
use std::sync::Arc;

use cnode::map::{ClusterMap, CnodeCommand, PoolId, ProtectionSpec};
use cnode::wire::Anchor;
use cnode::{ChunkId, KvOp};
use morze_client_core::now_ms;
use morze_cnode_client::TokioCnodeClient;
use morze_lfs_proto::model::{
    DirEntry, DirSettings, FileExtent, FsShardId, Inode, InodeId, InodeMeta,
};
use morze_lfs_proto::wire::{FsRequest, FsResponse, LfsNodeInfo, READDIR_DEFAULT_LIMIT};
use morze_snode_client::TokioSnodeClient;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, RwLock};

use crate::async_helpers::{
    anchor_auth_bytes, checked_file_alloc_len, copy_extent_into, is_definitive_reject,
    plan_range_reads, FsSharedRouting, KV_LIST_LIMIT,
};
use crate::dir_ops::check_readdir_progress;
use crate::locks_gc::PendingGcRecord;
use crate::rpc::is_failover_rpc_code;
use crate::shard_ops::{lease_key, shard_key};
use crate::tokio_driver::{run_lfs_driver, LfsCmd};
use crate::{
    fs_prot_to_snode, is_not_found_snode_err, snode_prot_to_fs, split_path, FsClientError,
    FS_NODES_PREFIX, ROOT_INODE_ID, ROOT_SHARD_ID,
};

const CMD_CHANNEL_CAP: usize = 1024;

/// Async, `Clone + Send + Sync` client for the `morze` distributed filesystem on Tokio.
#[derive(Clone)]
pub struct TokioFsClient {
    cnode: TokioCnodeClient,
    snode: TokioSnodeClient,
    lfs_tx: mpsc::Sender<LfsCmd>,
    routing: Arc<RwLock<FsSharedRouting>>,
    cached_map: Arc<RwLock<Option<ClusterMap>>>,
}

impl TokioFsClient {
    /// Construct a `TokioFsClient` from a cluster [`Anchor`]. Must run inside Tokio.
    pub async fn from_anchor(anchor: &Anchor) -> Result<Self, FsClientError> {
        let cnode = TokioCnodeClient::from_anchor(anchor).await?;
        let initial_map = cnode.get_map(0).await.ok();
        let snode = TokioSnodeClient::from_anchor(anchor).await?;
        let is_ipv6 = anchor.peers.iter().any(|p| {
            p.addr
                .parse::<SocketAddr>()
                .map(|sa| sa.is_ipv6())
                .unwrap_or(false)
        });
        let socket = UdpSocket::bind(if is_ipv6 { "[::]:0" } else { "0.0.0.0:0" }).await?;
        let (lfs_tx, lfs_rx) = mpsc::channel(CMD_CHANNEL_CAP);
        tokio::spawn(run_lfs_driver(socket, anchor_auth_bytes(anchor), lfs_rx));
        let client = Self {
            cnode,
            snode,
            lfs_tx,
            routing: Arc::new(RwLock::new(FsSharedRouting::new())),
            cached_map: Arc::new(RwLock::new(initial_map)),
        };
        let _ = client.discover_nodes().await;
        Ok(client)
    }

    /// Refresh the cached `snode` [`ClusterMap`] from `cnode`.
    pub async fn refresh_map(&self) -> Result<u64, FsClientError> {
        let epoch = self.snode.refresh_map().await?;
        if let Ok(map) = self.cnode.get_map(0).await {
            *self.cached_map.write().await = Some(map);
        }
        Ok(epoch)
    }

    async fn ensure_pool_encoding(&self, pool_id: PoolId, prot: &ProtectionSpec) {
        let has = self
            .cached_map
            .read()
            .await
            .as_ref()
            .and_then(|m| m.pools.get(&pool_id))
            .and_then(|p| p.encoding_id_for(prot))
            .is_some();
        if !has {
            let _ = self.refresh_map().await;
        }
    }

    /// Discover registered `lfsnode` servers from `cnode` KV prefix `fs/nodes/`.
    pub async fn discover_nodes(&self) -> Result<Vec<LfsNodeInfo>, FsClientError> {
        let mut entries = Vec::new();
        let mut cursor = String::new();
        loop {
            let (page, next) = self
                .cnode
                .kv_list_page(FS_NODES_PREFIX.to_string(), cursor.clone(), KV_LIST_LIMIT)
                .await?;
            entries.extend(page);
            if next.is_empty() {
                break;
            }
            if next <= cursor {
                return Err(FsClientError::Protocol(format!(
                    "non-monotonic kv_list cursor: prev={cursor:?}, next={next:?}"
                )));
            }
            cursor = next;
        }
        Ok(self.routing.write().await.apply_discovered(entries))
    }

    async fn cnode_put_kv(&self, key: &str, value: &[u8]) -> Result<(), FsClientError> {
        self.cnode
            .propose(CnodeCommand::KvTxn {
                compares: Vec::new(),
                ops: vec![KvOp::Put {
                    key: key.to_owned(),
                    value: value.to_vec(),
                    lease_key: None,
                }],
            })
            .await?;
        Ok(())
    }

    async fn cnode_delete_kv(&self, key: &str) -> Result<(), FsClientError> {
        self.cnode
            .propose(CnodeCommand::KvTxn {
                compares: Vec::new(),
                ops: vec![KvOp::Delete {
                    key: key.to_owned(),
                }],
            })
            .await?;
        Ok(())
    }

    async fn gc_replaced_extents(&self, extents: &[FileExtent]) -> Result<(), FsClientError> {
        let mut pending = Vec::new();
        for ext in extents {
            if ext.len > 0 {
                let record = PendingGcRecord::new(ext.pool_id, ext.chunk_id, ext.protection.clone());
                let key = record.kv_key();
                let bytes = record.to_json_bytes()?;
                self.cnode_put_kv(&key, &bytes).await?;
                pending.push((key, record));
            }
        }
        let mut first_err: Option<FsClientError> = None;
        for (key, record) in pending {
            let prot = fs_prot_to_snode(&record.protection);
            match self
                .snode
                .delete_protected(record.entry.pool_id, record.entry.chunk_id, prot)
                .await
            {
                Ok(_) => {}
                Err(ref err) if is_not_found_snode_err(err) => {}
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err.into());
                    }
                    continue;
                }
            }
            if let Err(err) = self.cnode_delete_kv(&key).await {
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

    async fn lfs_call_addr(
        &self,
        addr: SocketAddr,
        op: u8,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, FsClientError> {
        let (reply, rx) = oneshot::channel();
        self.lfs_tx
            .send(LfsCmd {
                addr,
                op,
                payload,
                reply,
            })
            .await
            .map_err(|_| FsClientError::Submit("tokio lfs driver stopped".to_string()))?;
        rx.await
            .map_err(|_| FsClientError::Submit("tokio lfs driver dropped reply".to_string()))?
    }

    async fn lookup_shard_owner_id(&self, shard_id: FsShardId) -> Option<u64> {
        let lease_owner = self
            .cnode
            .lease_get(lease_key(shard_id))
            .await
            .ok()
            .flatten()
            .and_then(|l| l.owner);
        if lease_owner.is_some() {
            return lease_owner;
        }
        self.cnode
            .kv_get(shard_key(shard_id))
            .await
            .ok()
            .flatten()
            .and_then(|(_, e)| {
                morze_lfs_proto::disk_codec::decode_shard_record_packed(&e.value).ok()
            })
            .and_then(|rec| rec.leader_lfsnode)
    }

    async fn call_shard(
        &self,
        shard_id: FsShardId,
        mut req: FsRequest,
    ) -> Result<FsResponse, FsClientError> {
        if self.routing.read().await.nodes.is_empty() {
            self.discover_nodes().await?;
        }
        if self.routing.read().await.nodes.is_empty() {
            return Err(FsClientError::NoNodes);
        }
        if req.request_id() == 0 {
            let (cid, rid) = {
                let mut r = self.routing.write().await;
                (r.client_id, r.next_req_id())
            };
            req.set_idempotency_key(cid, rid);
        }
        let op = req.op();
        let payload = req.to_capnp();

        let cached = self.routing.read().await.shard_owners.get(&shard_id).copied();
        if let Some(addr) = cached {
            match self.lfs_call_addr(addr, op, payload.clone()).await {
                Ok(body) => return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs),
                Err(FsClientError::Rpc { code, .. }) if is_failover_rpc_code(code) => {
                    self.routing.write().await.shard_owners.remove(&shard_id);
                }
                Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                    self.routing.write().await.shard_owners.remove(&shard_id);
                    let _ = self.discover_nodes().await;
                }
                Err(e) => return Err(e),
            }
        }

        if let Some(owner_id) = self.lookup_shard_owner_id(shard_id).await {
            let owner_addr = self.routing.read().await.owner_addr(owner_id, shard_id);
            if let Some(addr) = owner_addr {
                match self.lfs_call_addr(addr, op, payload.clone()).await {
                    Ok(body) => {
                        self.routing.write().await.shard_owners.insert(shard_id, addr);
                        return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                    }
                    Err(FsClientError::Rpc { code, .. }) if is_failover_rpc_code(code) => {}
                    Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                        self.routing.write().await.shard_owners.remove(&shard_id);
                        let _ = self.discover_nodes().await;
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        let addrs: Vec<SocketAddr> = self.routing.read().await.nodes.values().copied().collect();
        let mut last_err = FsClientError::NoNodes;
        for addr in addrs {
            match self.lfs_call_addr(addr, op, payload.clone()).await {
                Ok(body) => {
                    self.routing.write().await.shard_owners.insert(shard_id, addr);
                    return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                }
                Err(FsClientError::Rpc { code, message }) if is_failover_rpc_code(code) => {
                    let _ = self.discover_nodes().await;
                    if let Some(owner_id) = self.lookup_shard_owner_id(shard_id).await {
                        let owner_addr = self.routing.read().await.owner_addr(owner_id, shard_id);
                        if let Some(o_addr) = owner_addr {
                            if o_addr != addr {
                                match self.lfs_call_addr(o_addr, op, payload.clone()).await {
                                    Ok(body) => {
                                        self.routing
                                            .write()
                                            .await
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

    async fn root_meta_pool_id(&self) -> Result<PoolId, FsClientError> {
        let (_, entry) = self
            .cnode
            .kv_get(shard_key(ROOT_SHARD_ID))
            .await?
            .ok_or_else(|| FsClientError::Fs("root shard not initialized".to_string()))?;
        let rec = morze_lfs_proto::disk_codec::decode_shard_record_packed(&entry.value)
            .map_err(FsClientError::Fs)?;
        Ok(rec.meta_pool_id)
    }

    async fn lookup_entry(
        &self,
        shard_id: FsShardId,
        parent: InodeId,
        name: &str,
    ) -> Result<Option<DirEntry>, FsClientError> {
        let req = FsRequest::Lookup {
            shard_id,
            parent,
            name: name.to_string(),
        };
        match self.call_shard(shard_id, req).await? {
            FsResponse::Lookup(entry) => Ok(entry),
            _ => Err(FsClientError::UnexpectedReply("expected Lookup")),
        }
    }

    async fn resolve_parent(
        &self,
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
            match self.lookup_entry(cur_shard, cur_inode, part).await? {
                Some(DirEntry::Inode(id)) => cur_inode = id,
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

    async fn resolve_path(&self, path: &str) -> Result<(FsShardId, InodeId), FsClientError> {
        let parts = split_path(path)?;
        let mut cur_shard = ROOT_SHARD_ID;
        let mut cur_inode = ROOT_INODE_ID;
        for part in &parts {
            match self.lookup_entry(cur_shard, cur_inode, part).await? {
                Some(DirEntry::Inode(id)) => cur_inode = id,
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

    /// Look up `path` and return its [`DirEntry`] if present.
    pub async fn lookup(&self, path: &str) -> Result<Option<DirEntry>, FsClientError> {
        if split_path(path)?.is_empty() {
            return Ok(Some(DirEntry::Inode(ROOT_INODE_ID)));
        }
        let (shard_id, parent, name) = self.resolve_parent(path).await?;
        self.lookup_entry(shard_id, parent, &name).await
    }

    /// Return the full [`Inode`] metadata for `path`.
    pub async fn stat(&self, path: &str) -> Result<Inode, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path).await?;
        match self
            .call_shard(shard_id, FsRequest::Stat { shard_id, inode })
            .await?
        {
            FsResponse::Stat(ino) => Ok(ino),
            _ => Err(FsClientError::UnexpectedReply("expected Stat")),
        }
    }

    /// Create a directory with optional inheritable [`DirSettings`].
    pub async fn mkdir(
        &self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path).await?;
        let req = FsRequest::Mkdir {
            shard_id,
            parent,
            name,
            meta: InodeMeta::new(0, 0, 0o755, now_ms()),
            settings,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req).await? {
            FsResponse::Mkdir(id) => Ok(id),
            _ => Err(FsClientError::UnexpectedReply("expected Mkdir")),
        }
    }

    /// Create a file with optional initial [`DirSettings`].
    pub async fn create(
        &self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path).await?;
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
        let id = match self.call_shard(shard_id, req).await? {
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
            match self.call_shard(shard_id, sreq).await? {
                FsResponse::SetDirSettings => {}
                _ => return Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
            }
        }
        Ok(id)
    }

    /// List all entries in `path`, enforcing strictly monotonic pagination cursors.
    pub async fn readdir(&self, path: &str) -> Result<Vec<(String, DirEntry)>, FsClientError> {
        let (shard_id, dir) = self.resolve_path(path).await?;
        let mut all = Vec::new();
        let mut cursor = String::new();
        loop {
            let req = FsRequest::Readdir {
                shard_id,
                dir,
                cursor: cursor.clone(),
                limit: READDIR_DEFAULT_LIMIT,
            };
            match self.call_shard(shard_id, req).await? {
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

    /// Read all extents of `path` directly from `snode` (`Replicate`, `Ec`, or `UniformLrc`).
    pub async fn read_file(&self, path: &str) -> Result<Vec<u8>, FsClientError> {
        let ino = self.stat(path).await?;
        let mut out = vec![0u8; checked_file_alloc_len(ino.meta.size)?];
        for ext in &ino.extents {
            if ext.len == 0 {
                continue;
            }
            let prot = fs_prot_to_snode(&ext.protection);
            let chunk = self
                .snode
                .get_protected(ext.pool_id, ext.chunk_id, prot)
                .await?;
            copy_extent_into(&mut out, ext, &chunk, path)?;
        }
        Ok(out)
    }

    /// Read byte range `[offset, offset + len)` from `path` directly from `snode`.
    pub async fn read_range(
        &self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        let ino = self.stat(path).await?;
        let (mut out, plan) = plan_range_reads(&ino, offset, len)?;
        for (ext, chunk_off, req_len_u32, dst_start) in plan {
            let prot = fs_prot_to_snode(&ext.protection);
            let slice = self
                .snode
                .get_range_protected(ext.pool_id, ext.chunk_id, chunk_off, req_len_u32, prot)
                .await?;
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

    /// Write `data` to `path` as a sealed chunk under the directory's resolved
    /// protection (`Replicate`, `Ec`, or `UniformLrc`).
    pub async fn write_file(&self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path).await?;
        let cur = match self
            .call_shard(shard_id, FsRequest::Stat { shard_id, inode })
            .await?
        {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let resolved = match self
            .call_shard(
                shard_id,
                FsRequest::GetDirSettings {
                    shard_id,
                    dir: inode,
                },
            )
            .await?
        {
            FsResponse::GetDirSettings(s) => s,
            _ => return Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
        };
        let pool_id = match resolved.pool_id {
            Some(p) => p,
            None => self.root_meta_pool_id().await?,
        };
        let prot = fs_prot_to_snode(&resolved.default_protection);
        let chunk_id = self.routing.write().await.next_chunk_id(&prot);
        let new_extents = if !data.is_empty() {
            self.ensure_pool_encoding(pool_id, &prot).await;
            self.snode
                .put_protected(pool_id, chunk_id, data.to_vec(), prot)
                .await?;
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
                match self.call_shard(shard_id, req).await {
                    Ok(FsResponse::CommitRollingAppend) => {}
                    Ok(_) => {
                        let _ = self.snode.delete_protected(pool_id, chunk_id, prot).await;
                        return Err(FsClientError::UnexpectedReply("expected CommitRollingAppend"));
                    }
                    Err(e) => {
                        if is_definitive_reject(&e) {
                            let _ = self.snode.delete_protected(pool_id, chunk_id, prot).await;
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
            match self.call_shard(shard_id, req).await {
                Ok(FsResponse::ReplaceExtents(old)) => self.gc_replaced_extents(&old).await?,
                Ok(_) => {
                    if !data.is_empty() {
                        let _ = self.snode.delete_protected(pool_id, chunk_id, prot).await;
                    }
                    return Err(FsClientError::UnexpectedReply("expected ReplaceExtents"));
                }
                Err(e) => {
                    if !data.is_empty() && is_definitive_reject(&e) {
                        let _ = self.snode.delete_protected(pool_id, chunk_id, prot).await;
                    }
                    return Err(e);
                }
            }
        }
        Ok(data.len() as u64)
    }

    /// Unlink a directory entry and return orphaned chunk IDs ready for GC.
    pub async fn unlink(&self, path: &str) -> Result<Vec<ChunkId>, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path).await?;
        let req = FsRequest::Unlink {
            shard_id,
            parent,
            name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req).await? {
            FsResponse::Unlink(chunks) => Ok(chunks),
            _ => Err(FsClientError::UnexpectedReply("expected Unlink")),
        }
    }

    /// Remove an empty directory.
    pub async fn rmdir(&self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path).await?;
        let req = FsRequest::Rmdir {
            shard_id,
            parent,
            name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req).await? {
            FsResponse::Rmdir => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected Rmdir")),
        }
    }

    /// Create a copy-on-write reflink at `dst` sharing extents with `src`.
    pub async fn reflink(
        &self,
        src: &str,
        dst: &str,
        src_offset: u64,
        len: Option<u64>,
    ) -> Result<InodeId, FsClientError> {
        let (src_shard, src_inode) = self.resolve_path(src).await?;
        let (dst_shard, dst_parent, dst_name) = self.resolve_parent(dst).await?;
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
            match self.call_shard(src_shard, req).await? {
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
            let src_ino = match self.call_shard(src_shard, mreq).await? {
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
            match self.call_shard(dst_shard, creq).await? {
                FsResponse::CreateReflink(id) => Ok(id),
                _ => Err(FsClientError::UnexpectedReply("expected CreateReflink")),
            }
        }
    }

    /// Seal `path` so no further tail appends are accepted.
    pub async fn seal_file(&self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path).await?;
        let req = FsRequest::SealFile {
            shard_id,
            inode,
            mtime_ms: now_ms(),
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req).await? {
            FsResponse::SealFile => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
    }
}
