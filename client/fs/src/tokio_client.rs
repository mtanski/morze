//! Tokio async adapter for `morze-fs-client`.
//!
//! Enabled via `features = ["tokio"]`. Provides a `Clone + Send + Sync`
//! [`TokioFsClient`] built on [`TokioCnodeClient`], [`TokioSnodeClient`], and a
//! lightweight `lfsnode` Shinkansen UDP driver task backed by
//! [`crate::lfs_core::LfsRpcCore<QueueBearer>`], driving the shared sans-IO
//! [`crate::fs_machine`] state machines.

use std::net::SocketAddr;
use std::sync::Arc;

use cnode::map::{ClusterMap, PoolId, ProtectionSpec};
use cnode::wire::Anchor;
use cnode::ChunkId;
use morze_client_core::now_ms;
use morze_cnode_client::{CnodeOp, CnodeOutcome, TokioCnodeClient};
use morze_lfs_proto::model::{DirEntry, DirSettings, FsShardId, Inode, InodeId, InodeMeta};
use morze_lfs_proto::wire::{FsRequest, FsResponse, LfsNodeInfo};
use morze_snode_client::TokioSnodeClient;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, RwLock};

use crate::async_helpers::{anchor_auth_bytes, FsSharedRouting};
use crate::fs_machine::{
    CallShardMachine, DiscoverNodesMachine, FsMachine, FsNeed, FsResume, FsSnodeOp, FsSnodeResult,
    FsStep, ReadFileMachine, ReadRangeMachine, ReaddirMachine, ResolveParentMachine,
    ResolvePathMachine, WriteFileMachine,
};
use crate::tokio_driver::{run_lfs_driver, LfsCmd};
use crate::{split_path, FsClientError, ROOT_INODE_ID};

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

    async fn run_machine<T, M: FsMachine<T>>(&self, mut machine: M) -> Result<T, FsClientError> {
        let mut step = {
            let mut r = self.routing.write().await;
            machine.start(&mut r)
        };
        loop {
            match step {
                FsStep::Done(res) => return res,
                FsStep::Need(need) => {
                    let resume = match need {
                        FsNeed::Cnode(op) => FsResume::Cnode(self.exec_cnode_op(op).await),
                        FsNeed::Snode(op) => FsResume::Snode(self.exec_snode_op(op).await),
                        FsNeed::Lfs { addr, op, payload } => {
                            FsResume::Lfs(self.lfs_call_addr(addr, op, payload).await)
                        }
                        FsNeed::RefreshSnodeMap => {
                            let _ = self.refresh_map().await;
                            FsResume::MapRefreshed
                        }
                        FsNeed::EnsurePoolEncoding { pool_id, prot } => {
                            self.ensure_pool_encoding(pool_id, &prot).await;
                            FsResume::PoolEncodingChecked
                        }
                    };
                    let mut r = self.routing.write().await;
                    step = machine.resume(resume, &mut r);
                }
            }
        }
    }

    async fn exec_cnode_op(&self, op: CnodeOp) -> CnodeOutcome {
        match op {
            CnodeOp::KvGet { key } => match self.cnode.kv_get(key).await {
                Ok(entry) => CnodeOutcome::KvGet(entry),
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::KvList {
                prefix,
                cursor,
                limit,
            } => match self.cnode.kv_list_page(prefix, cursor, limit).await {
                Ok((entries, next_cursor)) => CnodeOutcome::KvList {
                    entries,
                    next_cursor,
                },
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::LeaseGet { key } => match self.cnode.lease_get(key).await {
                Ok(lease) => CnodeOutcome::LeaseGet(lease),
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::Propose(cmd) => match self.cnode.propose(cmd).await {
                Ok(epoch) => CnodeOutcome::Proposed(epoch),
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::GetMap { since_epoch } => match self.cnode.get_map(since_epoch).await {
                Ok(map) => CnodeOutcome::Map(map),
                Err(e) => CnodeOutcome::Error(e),
            },
            other => CnodeOutcome::Error(morze_cnode_client::CnodeClientError::Proto(format!(
                "unsupported cnode op in TokioFsClient: {other:?}"
            ))),
        }
    }

    async fn exec_snode_op(&self, op: FsSnodeOp) -> FsSnodeResult {
        let res = match op {
            FsSnodeOp::GetProtected {
                pool_id,
                chunk_id,
                prot,
            } => self
                .snode
                .get_protected(pool_id, chunk_id, prot)
                .await
                .map(FsSnodeResult::Bytes),
            FsSnodeOp::GetRangeProtected {
                pool_id,
                chunk_id,
                offset,
                len,
                prot,
            } => self
                .snode
                .get_range_protected(pool_id, chunk_id, offset, len, prot)
                .await
                .map(FsSnodeResult::Bytes),
            FsSnodeOp::PutProtected {
                pool_id,
                chunk_id,
                data,
                prot,
            } => self
                .snode
                .put_protected(pool_id, chunk_id, data, prot)
                .await
                .map(|_| FsSnodeResult::PutOk),
            FsSnodeOp::DeleteProtected {
                pool_id,
                chunk_id,
                prot,
            } => self
                .snode
                .delete_protected(pool_id, chunk_id, prot)
                .await
                .map(|_| FsSnodeResult::DeleteOk),
        };
        res.unwrap_or_else(FsSnodeResult::Error)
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
        self.run_machine(DiscoverNodesMachine::new()).await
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

    async fn call_shard(
        &self,
        shard_id: FsShardId,
        req: FsRequest,
    ) -> Result<FsResponse, FsClientError> {
        self.run_machine(CallShardMachine::new(shard_id, req)).await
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
        self.run_machine(ResolveParentMachine::new(path)).await
    }

    async fn resolve_path(&self, path: &str) -> Result<(FsShardId, InodeId), FsClientError> {
        self.run_machine(ResolvePathMachine::new(path)).await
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
        self.run_machine(ReaddirMachine::new(path)).await
    }

    /// Read all extents of `path` directly from `snode` (`Replicate`, `Ec`, or `UniformLrc`).
    pub async fn read_file(&self, path: &str) -> Result<Vec<u8>, FsClientError> {
        self.run_machine(ReadFileMachine::new(path)).await
    }

    /// Read byte range `[offset, offset + len)` from `path` directly from `snode`.
    pub async fn read_range(
        &self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        self.run_machine(ReadRangeMachine::new(path, offset, len))
            .await
    }

    /// Write `data` to `path` as a sealed chunk under the directory's resolved
    /// protection (`Replicate`, `Ec`, or `UniformLrc`).
    pub async fn write_file(&self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
        self.run_machine(WriteFileMachine::new(path, data.to_vec()))
            .await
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
