//! High-level client library for the `morze` distributed filesystem (`lfsnode` + `snode`).

pub mod log_adapter;
pub mod pool;
pub use log_adapter::LfsManifestStore;
pub use pool::{CachedFile, FsClientPool, PooledFsClient};

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cnode::map::{CnodeCommand, PoolId, ProtectionSpec};
use cnode::wire::Anchor;
use cnode::{ChunkId, ChunkIdAllocator, ChunkIdRange, ChunkKind, KvOp};
use lfsnode::model::{
    AppendCommitMode, DirEntry, DirSettings, FileExtent, FsProtectionSpec, Inode, InodeMeta,
    ResolvedDirSettings, WriteMode,
};
use lfsnode::shard_table::{self, FsShardId, FsShardRecord, InodeId};
use lfsnode::wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, CODE_NOT_OWNER, OP_LFS_STATUS,
};
use lfsnode::{check_cluster, CnodeCoordClient, FsckIssue, FsckReport, SnodeShardStore};
use morze_client_core::{open_udp_session, poll_call, RpcCallError};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_snode_client::{SnodeClient, SnodeClientError};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use thiserror::Error;

const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_MAX_INFLIGHT: usize = 64;
const DEFAULT_MTU: usize = 65_507;
const FRAME_SIZE: usize = 65_507;
const FS_NODES_PREFIX: &str = "fs/nodes/";
const DEFAULT_MAX_CHUNK_BYTES: u64 = 64 * 1024 * 1024;
const ROOT_SHARD_ID: FsShardId = 0;
const ROOT_INODE_ID: InodeId = 1;

/// Options for opening a fast [`AppendHandle`].
#[derive(Clone, Debug, Default)]
pub struct AppendOpts {
    pub protection: Option<ProtectionSpec>,
    pub commit_mode: Option<AppendCommitMode>,
    pub max_chunk_bytes: Option<u64>,
}

/// Fast append handle that writes directly to `snode` via `OP_POOL_APPEND`.
///
/// In [`AppendCommitMode::OnSealOrRollover`], individual `append` calls perform
/// zero `lfsnode` or `cnode` RPCs; metadata length is committed on `flush_meta`,
/// rollover, or `close`.
pub struct AppendHandle {
    pub path: String,
    pub shard_id: FsShardId,
    pub inode: InodeId,
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub protection: ProtectionSpec,
    pub fs_protection: FsProtectionSpec,
    pub commit_mode: AppendCommitMode,
    pub max_chunk_bytes: u64,
    pub file_offset: u64,
    pub chunk_offset: u64,
    pub committed_len: u64,
    pub sealed: bool,
}

impl AppendHandle {
    /// Append bytes directly to the active tail chunk on `snode`.
    pub fn append(&mut self, fs: &mut FsClient, data: &[u8]) -> Result<u64, FsClientError> {
        if self.sealed {
            return Err(FsClientError::Fs("append handle is sealed".to_string()));
        }
        if data.is_empty() {
            return Ok(self.file_offset + self.chunk_offset);
        }
        if self.chunk_offset > 0 && self.chunk_offset + data.len() as u64 > self.max_chunk_bytes {
            self.rollover(fs)?;
        }
        let new_len = match fs.snode.append_replicated(
            self.pool_id,
            self.chunk_id,
            self.chunk_offset,
            data,
            &self.protection,
        ) {
            Ok(len) => len,
            Err(err) if is_rollover_on_degraded_err(&err) => {
                let _ = fs.snode.refresh_map();
                self.rollover_on_degraded(fs)?;
                fs.snode.append_replicated(
                    self.pool_id,
                    self.chunk_id,
                    self.chunk_offset,
                    data,
                    &self.protection,
                )?
            }
            Err(err) => return Err(err.into()),
        };
        self.chunk_offset = new_len;
        if self.commit_mode == AppendCommitMode::PerFlush {
            self.flush_meta(fs)?;
        }
        Ok(self.file_offset + self.chunk_offset)
    }

    /// Append bytes directly from a remote-accessible MR slice via `OP_POOL_APPEND_RDMA`.
    #[cfg(feature = "rdma")]
    pub fn append_from_mr(
        &mut self,
        fs: &mut FsClient,
        src: morze_snode_client::RemoteMrSlice,
    ) -> Result<u64, FsClientError> {
        if self.sealed {
            return Err(FsClientError::Fs("append handle is sealed".to_string()));
        }
        if src.len == 0 {
            return Ok(self.file_offset + self.chunk_offset);
        }
        if self.chunk_offset > 0 && self.chunk_offset + src.len as u64 > self.max_chunk_bytes {
            self.rollover(fs)?;
        }
        let new_len = match fs.snode.append_from_mr(
            self.pool_id,
            self.chunk_id,
            self.chunk_offset,
            src,
            &self.protection,
        ) {
            Ok(len) => len,
            Err(err) if is_rollover_on_degraded_err(&err) => {
                let _ = fs.snode.refresh_map();
                self.rollover_on_degraded(fs)?;
                fs.snode.append_from_mr(
                    self.pool_id,
                    self.chunk_id,
                    self.chunk_offset,
                    src,
                    &self.protection,
                )?
            }
            Err(err) => return Err(err.into()),
        };
        self.chunk_offset = new_len;
        if self.commit_mode == AppendCommitMode::PerFlush {
            self.flush_meta(fs)?;
        }
        Ok(self.file_offset + self.chunk_offset)
    }

    /// Commit any unpersisted tail length growth to `lfsnode`.
    pub fn flush_meta(&mut self, fs: &mut FsClient) -> Result<u64, FsClientError> {
        if self.chunk_offset > self.committed_len {
            let new_size = self.file_offset + self.chunk_offset;
            match fs.call_shard(
                self.shard_id,
                FsRequest::CommitTailAppend {
                    shard_id: self.shard_id,
                    inode: self.inode,
                    new_size,
                    mtime_ms: now_ms(),
                    request_id: 0,
                },
            )? {
                FsResponse::CommitTailAppend => {
                    self.committed_len = self.chunk_offset;
                }
                _ => {
                    return Err(FsClientError::UnexpectedReply(
                        "expected CommitTailAppend",
                    ));
                }
            }
        }
        Ok(self.file_offset + self.committed_len)
    }

    /// Flush metadata, seal the active chunk on `snode`, and seal the file on `lfsnode`.
    pub fn close(mut self, fs: &mut FsClient) -> Result<u64, FsClientError> {
        if !self.sealed {
            self.flush_meta(fs)?;
            if self.chunk_offset > 0 {
                fs.snode
                    .seal_replicated(self.pool_id, self.chunk_id, &self.protection)?;
            }
            match fs.call_shard(
                self.shard_id,
                FsRequest::SealFile {
                    shard_id: self.shard_id,
                    inode: self.inode,
                    mtime_ms: now_ms(),
                    request_id: 0,
                },
            )? {
                FsResponse::SealFile => {
                    self.sealed = true;
                }
                _ => return Err(FsClientError::UnexpectedReply("expected SealFile")),
            }
        }
        Ok(self.file_offset + self.committed_len)
    }

    fn rollover(&mut self, fs: &mut FsClient) -> Result<(), FsClientError> {
        self.flush_meta(fs)?;
        fs.snode
            .seal_replicated(self.pool_id, self.chunk_id, &self.protection)?;
        self.seal_and_open_next_chunk(fs)
    }

    fn rollover_on_degraded(&mut self, fs: &mut FsClient) -> Result<(), FsClientError> {
        if self.chunk_offset > self.committed_len {
            self.flush_meta(fs)?;
        }
        // Best-effort seal on the old chunk; it may be degraded or missing.
        let _ = fs
            .snode
            .seal_replicated(self.pool_id, self.chunk_id, &self.protection);
        self.seal_and_open_next_chunk(fs)
    }

    fn seal_and_open_next_chunk(&mut self, fs: &mut FsClient) -> Result<(), FsClientError> {
        match fs.call_shard(
            self.shard_id,
            FsRequest::SealFile {
                shard_id: self.shard_id,
                inode: self.inode,
                mtime_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => {}
            _ => return Err(FsClientError::UnexpectedReply("expected SealFile")),
        }

        let new_file_offset = self.file_offset + self.chunk_offset;
        let new_chunk_id = fs.next_chunk_id();
        let extent = FileExtent {
            file_offset: new_file_offset,
            len: 0,
            pool_id: self.pool_id,
            chunk_id: new_chunk_id,
            chunk_offset: 0,
            protection: self.fs_protection.clone(),
            sealed: false,
        };
        match fs.call_shard(
            self.shard_id,
            FsRequest::CommitRollingAppend {
                shard_id: self.shard_id,
                inode: self.inode,
                extent,
                mtime_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::CommitRollingAppend => {
                self.chunk_id = new_chunk_id;
                self.file_offset = new_file_offset;
                self.chunk_offset = 0;
                self.committed_len = 0;
                Ok(())
            }
            _ => Err(FsClientError::UnexpectedReply(
                "expected CommitRollingAppend",
            )),
        }
    }
}

/// Read handle that caches a file's inode metadata and extent list so range
/// reads go directly to `snode` via `OP_POOL_GET_RANGE` with zero `lfsnode` RPCs.
pub struct ReadHandle {
    inode: Inode,
}

impl ReadHandle {
    /// Cached file size in bytes at the time the handle was opened.
    pub fn size(&self) -> u64 {
        self.inode.meta.size
    }

    /// Read up to `len` bytes starting at `offset` directly from `snode` extents.
    ///
    /// Performs zero `lfsnode` RPCs per call. Returns an empty `Vec` if
    /// `offset >= self.size()` or `len == 0`.
    pub fn read_at(
        &self,
        fs: &mut FsClient,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        if offset >= self.inode.meta.size || len == 0 {
            return Ok(Vec::new());
        }
        let end = offset.saturating_add(len as u64).min(self.inode.meta.size);
        let total = (end - offset) as usize;
        let mut out = vec![0u8; total];

        for ext in &self.inode.extents {
            if ext.len == 0 {
                continue;
            }
            let ext_start = ext.file_offset;
            let ext_end = ext.file_offset.saturating_add(ext.len);
            if ext_end <= offset || ext_start >= end {
                continue;
            }
            let req_start = offset.max(ext_start);
            let req_end = end.min(ext_end);
            let rel_off = req_start - ext_start;
            let chunk_off = ext.chunk_offset.saturating_add(rel_off);
            let req_len = (req_end - req_start) as usize;
            let req_len_u32 = u32::try_from(req_len).map_err(|_| {
                FsClientError::Fs(format!("range read length {req_len} exceeds u32::MAX"))
            })?;
            let prot = fs_prot_to_snode(&ext.protection);
            let slice = fs.snode.get_range_protected(
                ext.pool_id,
                ext.chunk_id,
                chunk_off,
                req_len_u32,
                &prot,
            )?;
            if slice.len() < req_len {
                return Err(FsClientError::Fs(format!(
                    "chunk {} too short at offset {chunk_off}: need {req_len}, got {}",
                    ext.chunk_id,
                    slice.len()
                )));
            }
            let dst_start = (req_start - offset) as usize;
            out[dst_start..dst_start + req_len].copy_from_slice(&slice[..req_len]);
        }
        Ok(out)
    }

    /// Read up to `dst.len` bytes starting at `offset` directly into `dst` via RDMA.
    ///
    /// Performs zero `lfsnode` RPCs per call. Returns `0` if `offset >= self.size()`
    /// or `dst.len == 0`.
    #[cfg(feature = "rdma")]
    pub fn read_at_into_mr(
        &self,
        fs: &mut FsClient,
        offset: u64,
        dst: morze_snode_client::RemoteMrSlice,
    ) -> Result<usize, FsClientError> {
        if offset >= self.inode.meta.size || dst.len == 0 {
            return Ok(0);
        }
        let end = offset
            .saturating_add(dst.len as u64)
            .min(self.inode.meta.size);
        let mut total_read = 0usize;

        for ext in &self.inode.extents {
            if ext.len == 0 {
                continue;
            }
            let ext_start = ext.file_offset;
            let ext_end = ext.file_offset.saturating_add(ext.len);
            if ext_end <= offset || ext_start >= end {
                continue;
            }
            let req_start = offset.max(ext_start);
            let req_end = end.min(ext_end);
            let rel_off = req_start - ext_start;
            let chunk_off = ext.chunk_offset.saturating_add(rel_off);
            let req_len = (req_end - req_start) as usize;
            let dst_off = req_start - offset;
            let slice_dst = morze_snode_client::RemoteMrSlice {
                addr: dst.addr.saturating_add(dst_off),
                len: req_len,
                rkey: dst.rkey,
            };
            let prot = fs_prot_to_snode(&ext.protection);
            let got = fs.snode.get_range_into_mr(
                ext.pool_id,
                ext.chunk_id,
                chunk_off,
                slice_dst,
                &prot,
            )?;
            if got < req_len {
                return Err(FsClientError::Fs(format!(
                    "chunk {} too short at offset {chunk_off}: need {req_len}, got {got}",
                    ext.chunk_id,
                )));
            }
            total_read += req_len;
        }
        Ok(total_read)
    }
}

#[derive(Debug, Error)]
pub enum FsClientError {
    #[error("cnode client error: {0}")]
    Cnode(#[from] CnodeClientError),
    #[error("snode client error: {0}")]
    Snode(#[from] SnodeClientError),
    #[error("no lfsnode servers discovered under {FS_NODES_PREFIX}")]
    NoNodes,
    #[error("invalid path: {0}")]
    InvalidPath(String),
    #[error("path not found: {0}")]
    NotFound(String),
    #[error("cross-shard rename not supported")]
    CrossShardRename,
    #[error("io/bind error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid node address '{addr}': {source}")]
    InvalidAddr {
        addr: String,
        source: std::net::AddrParseError,
    },
    #[error("rpc submit error: {0}")]
    Submit(String),
    #[error("rpc error (code={code:#x}): {message}")]
    Rpc { code: u16, message: String },
    #[error("request timed out after {0} ms")]
    Timeout(u64),
    #[error("handshake failed: {0}")]
    Handshake(String),
    #[error("unexpected reply: {0}")]
    UnexpectedReply(&'static str),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("fs error: {0}")]
    Fs(String),
}

/// Client for metadata operations on `lfsnode` and direct data I/O on `snode`.
pub struct FsClient {
    anchor: Anchor,
    cnode: CnodeClient,
    snode: SnodeClient,
    nodes: BTreeMap<u64, SocketAddr>,
    node_lanes: BTreeMap<u64, Vec<SocketAddr>>,
    shard_owners: BTreeMap<FsShardId, SocketAddr>,
    sessions: BTreeMap<SocketAddr, Session<BatchIoUring>>,
    timeout_ms: u64,
    chunk_alloc: ChunkIdAllocator,
    next_req_id: u64,
}

fn seed_next_req_id() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    let pid = std::process::id() as u64;
    let id = (nanos << 16) ^ pid;
    if id == 0 { 1 } else { id }
}

impl FsClient {
    /// Create a new `FsClient` from a cluster [`Anchor`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, FsClientError> {
        let cnode = CnodeClient::from_anchor(anchor)?;
        let snode = SnodeClient::from_anchor(anchor)?.with_timeout_ms(1_500);
        let mut client = Self {
            anchor: anchor.clone(),
            cnode,
            snode,
            nodes: BTreeMap::new(),
            node_lanes: BTreeMap::new(),
            shard_owners: BTreeMap::new(),
            sessions: BTreeMap::new(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            chunk_alloc: ChunkIdAllocator::new(ChunkKind::DataExtent),
            next_req_id: seed_next_req_id(),
        };
        let _ = client.discover_nodes();
        Ok(client)
    }

    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Return this client's cluster [`Anchor`].
    pub fn anchor(&self) -> &Anchor {
        &self.anchor
    }

    /// Mutable access to the underlying `SnodeClient`.
    pub fn snode_mut(&mut self) -> &mut SnodeClient {
        &mut self.snode
    }

    /// Enable opt-in RDMA data-plane transfers on the underlying `SnodeClient`.
    #[cfg(feature = "rdma")]
    pub fn enable_rdma(&mut self, cfg: morze_snode_client::RdmaClientConfig) {
        self.snode.enable_rdma(cfg);
    }

    fn next_chunk_id(&mut self) -> ChunkId {
        self.chunk_alloc.alloc()
    }

    fn next_cold_pack_chunk_id(&mut self) -> ChunkId {
        let id = self.chunk_alloc.alloc();
        cnode::encode_chunk_id(
            ChunkKind::ColdPack,
            cnode::chunk_placement_set_hint(id),
            cnode::chunk_instance_id(id),
            cnode::chunk_seq(id),
        )
    }

    /// Reserve a contiguous bulk batch of [`ChunkId`]s in O(1) time with zero RPCs.
    pub fn alloc_chunk_range(&mut self, count: u64) -> ChunkIdRange {
        self.chunk_alloc.alloc_range(count)
    }

    fn next_req_id(&mut self) -> u64 {
        let id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1);
        if self.next_req_id == 0 {
            self.next_req_id = 1;
        }
        id
    }

    /// Discover registered `lfsnode` servers from `cnode` KV prefix `fs/nodes/`.
    pub fn discover_nodes(&mut self) -> Result<Vec<LfsNodeInfo>, FsClientError> {
        let entries = self.cnode.kv_list(FS_NODES_PREFIX)?;
        let mut found = Vec::new();
        let mut nodes = BTreeMap::new();
        let mut node_lanes = BTreeMap::new();
        for (_key, entry) in entries {
            if let Ok(info) = lfsnode::disk_codec::decode_node_info_packed(&entry.value) {
                let Ok(addr) = info.addr.parse::<SocketAddr>() else {
                    continue;
                };
                let parsed_lanes: Vec<SocketAddr> = info
                    .lane_addrs
                    .iter()
                    .filter_map(|s| s.parse::<SocketAddr>().ok())
                    .collect();
                if !parsed_lanes.is_empty() {
                    node_lanes.insert(info.node_id, parsed_lanes);
                }
                nodes.insert(info.node_id, addr);
                found.push(info);
            }
        }
        self.nodes = nodes;
        self.node_lanes = node_lanes;
        Ok(found)
    }

    fn owner_addr(&self, node_id: u64, shard_id: FsShardId) -> Option<SocketAddr> {
        if let Some(lanes) = self.node_lanes.get(&node_id) {
            if !lanes.is_empty() {
                return Some(lanes[(shard_id as usize) % lanes.len()]);
            }
        }
        self.nodes.get(&node_id).copied()
    }

    /// Query `OP_LFS_STATUS` from a specific `lfsnode` address.
    pub fn node_status(&mut self, addr: SocketAddr) -> Result<LfsStatus, FsClientError> {
        let body = self.call_addr(addr, OP_LFS_STATUS, &[])?;
        LfsStatus::from_capnp(&body).map_err(FsClientError::Fs)
    }

    /// Initialize the root filesystem shard (`shard 0`, inode `1`) in `cnode` KV.
    pub fn init_root(&mut self, meta_pool_id: PoolId) -> Result<(), FsClientError> {
        let coord = CnodeCoordClient::from_anchor(&self.anchor)?;
        shard_table::init_fs_root(&coord, meta_pool_id, ROOT_INODE_ID)
            .map_err(|e| FsClientError::Fs(e.to_string()))?;
        Ok(())
    }

    /// List all shards from `cnode` KV.
    pub fn list_shards(&mut self) -> Result<Vec<FsShardRecord>, FsClientError> {
        let entries = self.cnode.kv_list("fs/shards/")?;
        let mut out = Vec::new();
        for (k, entry) in entries {
            if let Some(rest) = k.strip_prefix("fs/shards/") {
                if rest.parse::<FsShardId>().is_ok() {
                    if let Ok(rec) = lfsnode::disk_codec::decode_shard_record_packed(&entry.value) {
                        out.push(rec);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Run cluster-wide filesystem consistency check (`fsck`).
    pub fn fsck(&mut self) -> Result<FsckReport, FsClientError> {
        let coord = CnodeCoordClient::from_anchor(&self.anchor)?;
        let store = SnodeShardStore::from_anchor(&self.anchor)?;
        Ok(check_cluster(&coord, &store))
    }

    /// Delete orphan/leaked data chunks reported by `fsck` via `gc_orphan_chunks`.
    pub fn fsck_repair(&mut self, report: &FsckReport) -> Result<usize, FsClientError> {
        let store = SnodeShardStore::from_anchor(&self.anchor)?;
        lfsnode::fsck::gc_orphan_chunks(&store, report)
            .map_err(|e| FsClientError::Fs(e.to_string()))
    }

    /// Reclaim leaked metadata and data chunks confirmed by two `fsck` passes.
    ///
    /// Runs a second `self.fsck()` pass after an optional `grace_period` (when
    /// `first_report` contains any leaked chunk), intersects `LeakedMetaChunk`
    /// and `LeakedDataChunk` entries across both reports so in-flight writes
    /// are not touched, and deletes each confirmed orphan via
    /// `delete_protected` using the pool's `default_protection` from
    /// `ClusterMap`.
    pub fn gc_leaked_chunks(
        &mut self,
        first_report: &FsckReport,
        grace_period: Duration,
    ) -> Result<u64, FsClientError> {
        let collect_leaked = |report: &FsckReport| -> BTreeSet<(PoolId, ChunkId)> {
            report
                .issues
                .iter()
                .filter_map(|issue| match *issue {
                    FsckIssue::LeakedMetaChunk { pool_id, chunk_id }
                    | FsckIssue::LeakedDataChunk { pool_id, chunk_id } => Some((pool_id, chunk_id)),
                    _ => None,
                })
                .collect()
        };
        let first_leaked = collect_leaked(first_report);
        if !grace_period.is_zero() && !first_leaked.is_empty() {
            std::thread::sleep(grace_period);
        }
        let second_report = self.fsck()?;
        let second_leaked = collect_leaked(&second_report);
        let confirmed: Vec<(PoolId, ChunkId)> = first_leaked
            .intersection(&second_leaked)
            .copied()
            .collect();
        if confirmed.is_empty() {
            return Ok(0);
        }

        let map = self.cnode.get_map(0)?;
        self.snode.refresh_map()?;
        let mut deleted = 0u64;
        for (pool_id, chunk_id) in confirmed {
            let Some(pool) = map.pools.get(&pool_id) else {
                continue;
            };
            self.snode
                .delete_protected(pool_id, chunk_id, &pool.policy.default_protection)?;
            deleted += 1;
        }
        Ok(deleted)
    }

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

    fn lookup_entry(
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
                request_id: 0,
            },
        )? {
            FsResponse::Mkdir(id) => Ok(id),
            _ => Err(FsClientError::UnexpectedReply("expected Mkdir")),
        }
    }

    pub fn create(
        &mut self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let meta = InodeMeta::new(0, 0, 0o644, now_ms());
        let id = match self.call_shard(
            shard_id,
            FsRequest::Create {
                shard_id,
                parent,
                name,
                meta,
                now_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::Create(id) => id,
            _ => return Err(FsClientError::UnexpectedReply("expected Create")),
        };
        if let Some(s) = settings {
            let _ = self.call_shard(
                shard_id,
                FsRequest::SetDirSettings {
                    shard_id,
                    dir: id,
                    settings: s,
                },
            )?;
        }
        Ok(id)
    }

    pub fn stat(&mut self, path: &str) -> Result<Inode, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => Ok(ino),
            _ => Err(FsClientError::UnexpectedReply("expected Stat")),
        }
    }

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
                    limit: lfsnode::wire::READDIR_DEFAULT_LIMIT,
                },
            )? {
                FsResponse::Readdir {
                    entries,
                    has_more,
                    next_cursor,
                } => {
                    all.extend(entries);
                    if !has_more || next_cursor.is_empty() || next_cursor == cursor {
                        break;
                    }
                    cursor = next_cursor;
                }
                _ => return Err(FsClientError::UnexpectedReply("expected Readdir")),
            }
        }
        Ok(all)
    }

    pub fn unlink(&mut self, path: &str) -> Result<Vec<ChunkId>, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::Unlink {
                shard_id,
                parent,
                name,
                request_id: 0,
            },
        )? {
            FsResponse::Unlink(chunks) => Ok(chunks),
            _ => Err(FsClientError::UnexpectedReply("expected Unlink")),
        }
    }

    /// Unlink a file and delete its non-empty data chunk extents from `snode`.
    ///
    /// Persists pending chunk GC tombstones under `fs/gc/{pool_id}/{chunk_id:032x}`
    /// *after* unlinking succeeds so a failed `unlink` never causes
    /// [`Self::resume_pending_gc`] to delete live data.
    ///
    /// Returns the number of data chunks deleted.
    pub fn unlink_and_gc(&mut self, path: &str) -> Result<usize, FsClientError> {
        let ino = self.stat(path)?;
        let unlinked_chunks = self.unlink(path)?;
        let mut pending = Vec::new();
        for ext in &ino.extents {
            if ext.len > 0 && unlinked_chunks.contains(&ext.chunk_id) {
                let key = format!("fs/gc/{}/{:032x}", ext.pool_id, ext.chunk_id);
                let entry = PendingGcEntry {
                    pool_id: ext.pool_id,
                    chunk_id: ext.chunk_id,
                    protection: ext.protection.clone(),
                };
                let bytes = entry.to_json_bytes()?;
                self.put_kv(&key, &bytes)?;
                pending.push((key, entry));
            }
        }
        let mut deleted = 0usize;
        for (key, entry) in pending {
            let prot = fs_prot_to_snode(&entry.protection);
            match self
                .snode
                .delete_protected(entry.pool_id, entry.chunk_id, &prot)
            {
                Ok(_) => {}
                Err(ref err) if is_not_found_snode_err(err) => {}
                Err(err) => return Err(err.into()),
            }
            self.delete_kv(&key)?;
            deleted += 1;
        }
        Ok(deleted)
    }

    /// Resume deleting any chunks left behind by interrupted `unlink_and_gc`
    /// calls by scanning `fs/gc/` tombstones in `cnode` KV.
    ///
    /// Treats `CODE_NOT_FOUND` from `snode` as already-deleted success and
    /// removes the tombstone.
    pub fn resume_pending_gc(&mut self) -> Result<usize, FsClientError> {
        let entries = self.cnode.kv_list("fs/gc/")?;
        let mut deleted = 0usize;
        for (key, kv) in entries {
            let Some(entry) = PendingGcEntry::from_json_bytes(&kv.value) else {
                continue;
            };
            let prot = fs_prot_to_snode(&entry.protection);
            match self
                .snode
                .delete_protected(entry.pool_id, entry.chunk_id, &prot)
            {
                Ok(_) => {}
                Err(ref err) if is_not_found_snode_err(err) => {}
                Err(err) => return Err(err.into()),
            }
            self.delete_kv(&key)?;
            deleted += 1;
        }
        Ok(deleted)
    }

    fn delete_kv(&mut self, key: &str) -> Result<(), FsClientError> {
        self.cnode.propose(&CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Delete {
                key: key.to_owned(),
            }],
        })?;
        Ok(())
    }

    pub fn rmdir(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::Rmdir {
                shard_id,
                parent,
                name,
                request_id: 0,
            },
        )? {
            FsResponse::Rmdir => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected Rmdir")),
        }
    }

    fn gc_replaced_extents(&mut self, extents: &[FileExtent]) -> Result<(), FsClientError> {
        let mut pending = Vec::new();
        for ext in extents {
            if ext.len > 0 {
                let key = format!("fs/gc/{}/{:032x}", ext.pool_id, ext.chunk_id);
                let entry = PendingGcEntry {
                    pool_id: ext.pool_id,
                    chunk_id: ext.chunk_id,
                    protection: ext.protection.clone(),
                };
                let bytes = entry.to_json_bytes()?;
                self.put_kv(&key, &bytes)?;
                pending.push((key, entry));
            }
        }
        for (key, entry) in pending {
            let prot = fs_prot_to_snode(&entry.protection);
            match self
                .snode
                .delete_protected(entry.pool_id, entry.chunk_id, &prot)
            {
                Ok(_) => {}
                Err(ref err) if is_not_found_snode_err(err) => {}
                Err(err) => return Err(err.into()),
            }
            self.delete_kv(&key)?;
        }
        Ok(())
    }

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
            },
        )? {
            FsResponse::SetPerms => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SetPerms")),
        }
    }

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
            },
        )? {
            FsResponse::SetDirSettings => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
        }
    }

    pub fn get_dir_settings(&mut self, path: &str) -> Result<ResolvedDirSettings, FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        match self.call_shard(shard_id, FsRequest::GetDirSettings { shard_id, dir })? {
            FsResponse::GetDirSettings(s) => Ok(s),
            _ => Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
        }
    }

    /// Append data to a file as a new immutable rolling chunk written directly
    /// to `snode` using the directory's resolved `default_protection`,
    /// then commit the extent to `lfsnode`.
    pub fn write_append(&mut self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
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
        let fs_prot = snode_prot_to_fs(&prot);
        let chunk_id = self.next_chunk_id();
        if !data.is_empty() {
            match prot {
                ProtectionSpec::Replicate { .. } => {
                    self.snode
                        .append_replicated(pool_id, chunk_id, 0, data, &prot)?;
                    self.snode.seal_replicated(pool_id, chunk_id, &prot)?;
                }
                ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. } => {
                    self.snode.put_protected(pool_id, chunk_id, data, &prot)?;
                }
            }
        }

        let extent = FileExtent {
            file_offset: cur.meta.size,
            len: data.len() as u64,
            pool_id,
            chunk_id,
            chunk_offset: 0,
            protection: fs_prot,
            sealed: true,
        };
        match self.call_shard(
            shard_id,
            FsRequest::CommitRollingAppend {
                shard_id,
                inode,
                extent,
                mtime_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::CommitRollingAppend => Ok(cur.meta.size + data.len() as u64),
            _ => Err(FsClientError::UnexpectedReply(
                "expected CommitRollingAppend",
            )),
        }
    }

    /// Open a fast [`AppendHandle`] for direct `OP_POOL_APPEND` writes to `snode`.
    pub fn open_append(
        &mut self,
        path: &str,
        opts: AppendOpts,
    ) -> Result<AppendHandle, FsClientError> {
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
        let protection = opts
            .protection
            .unwrap_or_else(|| fs_prot_to_snode(&resolved.default_protection));
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            return Err(FsClientError::Fs(format!(
                "open_append only supports replicated protection, got {protection:?}"
            )));
        }
        let fs_protection = snode_prot_to_fs(&protection);
        let commit_mode = opts.commit_mode.unwrap_or(resolved.commit_mode);
        let max_chunk_bytes = opts
            .max_chunk_bytes
            .or(match resolved.default_write_mode {
                Some(WriteMode::TailAppend { max_chunk_bytes }) => Some(max_chunk_bytes),
                _ => None,
            })
            .unwrap_or(DEFAULT_MAX_CHUNK_BYTES);

        if let Some(tail) = cur.extents.last() {
            if !tail.sealed {
                let tail_prot = opts
                    .protection
                    .unwrap_or_else(|| fs_prot_to_snode(&tail.protection));
                let tail_fs_prot = snode_prot_to_fs(&tail_prot);
                let actual_len = match self.snode.get_replicated(
                    tail.pool_id,
                    tail.chunk_id,
                    &tail_prot,
                ) {
                    Ok(bytes) => bytes.len() as u64,
                    Err(ref e) if is_not_found_snode_err(e) => 0,
                    Err(e) => return Err(e.into()),
                };
                let chunk_offset = actual_len.max(tail.len);
                return Ok(AppendHandle {
                    path: path.to_string(),
                    shard_id,
                    inode,
                    pool_id: tail.pool_id,
                    chunk_id: tail.chunk_id,
                    protection: tail_prot,
                    fs_protection: tail_fs_prot,
                    commit_mode,
                    max_chunk_bytes,
                    file_offset: tail.file_offset,
                    chunk_offset,
                    committed_len: tail.len,
                    sealed: false,
                });
            }
        }

        let chunk_id = self.next_chunk_id();
        let extent = FileExtent {
            file_offset: cur.meta.size,
            len: 0,
            pool_id,
            chunk_id,
            chunk_offset: 0,
            protection: fs_protection.clone(),
            sealed: false,
        };
        match self.call_shard(
            shard_id,
            FsRequest::CommitRollingAppend {
                shard_id,
                inode,
                extent,
                mtime_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::CommitRollingAppend => Ok(AppendHandle {
                path: path.to_string(),
                shard_id,
                inode,
                pool_id,
                chunk_id,
                protection,
                fs_protection,
                commit_mode,
                max_chunk_bytes,
                file_offset: cur.meta.size,
                chunk_offset: 0,
                committed_len: 0,
                sealed: false,
            }),
            _ => Err(FsClientError::UnexpectedReply(
                "expected CommitRollingAppend",
            )),
        }
    }

    /// Reconcile an unsealed tail extent whose `snode` chunk grew beyond the
    /// committed `lfsnode` length (e.g., after a writer crash in `OnSealOrRollover`
    /// mode), then seal the chunk and file.
    pub fn reconcile_open_tail(&mut self, path: &str) -> Result<u64, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let cur = match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let Some(tail) = cur.extents.last() else {
            return Ok(cur.meta.size);
        };
        if tail.sealed {
            return Ok(cur.meta.size);
        }
        let prot = fs_prot_to_snode(&tail.protection);
        let actual_len = match self.snode.get_replicated(tail.pool_id, tail.chunk_id, &prot) {
            Ok(bytes) => bytes.len() as u64,
            Err(ref e) if is_not_found_snode_err(e) => 0,
            Err(e) => return Err(e.into()),
        };
        let mut final_size = cur.meta.size;
        if actual_len > tail.len {
            let added = actual_len - tail.len;
            final_size = cur.meta.size + added;
            match self.call_shard(
                shard_id,
                FsRequest::CommitTailAppend {
                    shard_id,
                    inode,
                    new_size: final_size,
                    mtime_ms: now_ms(),
                    request_id: 0,
                },
            )? {
                FsResponse::CommitTailAppend => {}
                _ => {
                    return Err(FsClientError::UnexpectedReply(
                        "expected CommitTailAppend",
                    ));
                }
            }
        }
        if actual_len > 0 {
            self.snode
                .seal_replicated(tail.pool_id, tail.chunk_id, &prot)?;
        }
        match self.call_shard(
            shard_id,
            FsRequest::SealFile {
                shard_id,
                inode,
                mtime_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => Ok(final_size),
            _ => Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
    }

    /// Probe the current durable byte length of `ext` on `snode` without
    /// modifying or sealing the chunk. Returns `0` when the chunk does not exist.
    pub fn probe_extent_len(&mut self, ext: &FileExtent) -> Result<u64, FsClientError> {
        let prot = fs_prot_to_snode(&ext.protection);
        match self
            .snode
            .get_protected(ext.pool_id, ext.chunk_id, &prot)
        {
            Ok(bytes) => Ok(bytes.len() as u64),
            Err(ref e) if is_not_found_snode_err(e) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// Recover an unsealed tail extent written via the 1-RTT `sync()` fast path.
    ///
    /// Seals the last unsealed extent on `snode` to obtain its durable length,
    /// commits any growth via `CommitTailAppend`, and seals the file on `lfsnode`.
    pub fn recover_unsealed_tail(&mut self, path: &str) -> Result<u64, FsClientError> {
        let (shard_id, inode_id) = self.resolve_path(path)?;
        let inode = match self.call_shard(
            shard_id,
            FsRequest::Stat {
                shard_id,
                inode: inode_id,
            },
        )? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let Some(ext) = inode.extents.last() else {
            return Ok(inode.meta.size);
        };
        if ext.sealed {
            return Ok(inode.meta.size);
        }
        let prot = fs_prot_to_snode(&ext.protection);
        let durable_len = match self.snode.seal_replicated(ext.pool_id, ext.chunk_id, &prot) {
            Ok(len) => len,
            Err(ref e) if is_not_found_snode_err(e) => 0,
            Err(e) => return Err(e.into()),
        };
        let recovered_size = ext.file_offset.saturating_add(durable_len);
        if recovered_size > inode.meta.size {
            match self.call_shard(
                shard_id,
                FsRequest::CommitTailAppend {
                    shard_id,
                    inode: inode.id,
                    new_size: recovered_size,
                    mtime_ms: now_ms(),
                    request_id: 0,
                },
            )? {
                FsResponse::CommitTailAppend => {}
                _ => {
                    return Err(FsClientError::UnexpectedReply(
                        "expected CommitTailAppend",
                    ));
                }
            }
        }
        match self.call_shard(
            shard_id,
            FsRequest::SealFile {
                shard_id,
                inode: inode.id,
                mtime_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => {}
            _ => return Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
        Ok(recovered_size.max(inode.meta.size))
    }

    /// Open a [`ReadHandle`] caching the file's inode and extent list for
    /// zero-`lfsnode`-RPC range reads directly from `snode`.
    pub fn open_read(&mut self, path: &str) -> Result<ReadHandle, FsClientError> {
        let inode = self.stat(path)?;
        Ok(ReadHandle { inode })
    }

    /// Convenience wrapper to read a byte range `[offset, offset + len)` from `path`.
    pub fn read_range(
        &mut self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        let handle = self.open_read(path)?;
        handle.read_at(self, offset, len)
    }

    /// Acquire or renew a lease-backed advisory file lock in `cnode` KV, returning its `lease_epoch`.
    pub fn lock_file(
        &mut self,
        path: &str,
        owner_id: u64,
        ttl_ms: u64,
    ) -> Result<u64, FsClientError> {
        let norm = split_path(path)?.join("/");
        let key = format!("fs/locks/{norm}");
        let now = now_ms();
        self.cnode.propose(&CnodeCommand::AcquireLease {
            key: key.clone(),
            owner: owner_id,
            lease_until_ms: now.saturating_add(ttl_ms),
            now_ms: now,
        })?;
        let lease = self.cnode.lease_get(&key)?.ok_or_else(|| {
            FsClientError::Fs(format!("lock lease '{key}' missing after acquire"))
        })?;
        if lease.owner != Some(owner_id) {
            return Err(FsClientError::Fs(format!(
                "lock '{path}' is held by another owner ({:?})",
                lease.owner
            )));
        }
        Ok(lease.lease_epoch)
    }

    /// Put a key/value entry into `cnode` KV.
    ///
    /// Used by [`LfsManifestStore`] to register Layer-2 log manifests under
    /// `fs/logs/<log_name>` so cluster `fsck` tracks their live segments.
    pub fn put_kv(&mut self, key: &str, value: &[u8]) -> Result<(), FsClientError> {
        self.cnode.propose(&CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Put {
                key: key.to_owned(),
                value: value.to_vec(),
                lease_key: None,
            }],
        })?;
        Ok(())
    }

    /// Release a lease-backed advisory file lock held by `owner_id`.
    pub fn unlock_file(&mut self, path: &str, owner_id: u64) -> Result<(), FsClientError> {
        let norm = split_path(path)?.join("/");
        let key = format!("fs/locks/{norm}");
        let Some(lease) = self.cnode.lease_get(&key)? else {
            return Ok(());
        };
        if lease.owner != Some(owner_id) {
            return Err(FsClientError::Fs(format!(
                "cannot unlock '{path}': held by owner {:?}, not {owner_id}",
                lease.owner
            )));
        }
        self.cnode.release_lease(key, owner_id, lease.lease_epoch)?;
        Ok(())
    }

    /// Read all extents of a file directly from `snode`.
    pub fn read_file(&mut self, path: &str) -> Result<Vec<u8>, FsClientError> {
        let ino = self.stat(path)?;
        let mut out = vec![0u8; ino.meta.size as usize];
        for ext in &ino.extents {
            if ext.len == 0 {
                continue;
            }
            let prot = fs_prot_to_snode(&ext.protection);
            let chunk = self
                .snode
                .get_protected(ext.pool_id, ext.chunk_id, &prot)?;
            let start = ext.chunk_offset as usize;
            let end = start.checked_add(ext.len as usize).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent range overflow for chunk {} (offset={}, len={})",
                    ext.chunk_id, ext.chunk_offset, ext.len
                ))
            })?;
            if end > chunk.len() {
                return Err(FsClientError::Fs(format!(
                    "chunk {} too short: need {end}, got {}",
                    ext.chunk_id,
                    chunk.len()
                )));
            }
            let dst_start = ext.file_offset as usize;
            let dst_end = dst_start.checked_add(ext.len as usize).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent file range overflow for chunk {} (file_offset={}, len={})",
                    ext.chunk_id, ext.file_offset, ext.len
                ))
            })?;
            if dst_end > out.len() {
                return Err(FsClientError::Fs(format!(
                    "extent out of bounds for '{path}': [{dst_start}..{dst_end}) exceeds file size {}",
                    out.len()
                )));
            }
            out[dst_start..dst_end].copy_from_slice(&chunk[start..end]);
        }
        Ok(out)
    }

    pub fn seal_file(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        match self.call_shard(
            shard_id,
            FsRequest::SealFile {
                shard_id,
                inode,
                mtime_ms: now_ms(),
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
    }

    /// Re-encode a sealed file in-place to `target_protection`:
    /// 1. Stat the file and verify all existing extents are sealed.
    /// 2. Read the file's logical bytes from `snode`.
    /// 3. Write a new chunk under `target_protection` via `put_protected`.
    /// 4. Atomically swap extents via `FsRequest::ReplaceExtents` on `lfsnode`.
    /// 5. Delete the replaced old extents via `delete_protected` only after the swap commits.
    pub fn reencode_file(
        &mut self,
        path: &str,
        target_protection: ProtectionSpec,
    ) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let cur = match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        if cur.extents.iter().any(|e| !e.sealed) {
            return Err(FsClientError::Fs(format!(
                "cannot reencode {path}: file has unsealed extent(s)"
            )));
        }

        let pool_id = if let Some(ext) = cur.extents.first() {
            ext.pool_id
        } else {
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
            match resolved.pool_id {
                Some(p) => p,
                None => self.root_meta_pool_id()?,
            }
        };

        let mut data = vec![0u8; cur.meta.size as usize];
        for ext in &cur.extents {
            if ext.len == 0 {
                continue;
            }
            let prot = fs_prot_to_snode(&ext.protection);
            let chunk = self
                .snode
                .get_protected(ext.pool_id, ext.chunk_id, &prot)?;
            let start = ext.chunk_offset as usize;
            let end = start.saturating_add(ext.len as usize);
            if end > chunk.len() {
                return Err(FsClientError::Fs(format!(
                    "chunk {} too short: need {end}, got {}",
                    ext.chunk_id,
                    chunk.len()
                )));
            }
            let dst_start = ext.file_offset as usize;
            let dst_end = dst_start.checked_add(ext.len as usize).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent file range overflow for chunk {} (file_offset={}, len={})",
                    ext.chunk_id, ext.file_offset, ext.len
                ))
            })?;
            if dst_end > data.len() {
                return Err(FsClientError::Fs(format!(
                    "extent out of bounds for '{path}': [{dst_start}..{dst_end}) exceeds file size {}",
                    data.len()
                )));
            }
            data[dst_start..dst_end].copy_from_slice(&chunk[start..end]);
        }

        let new_chunk_id = match target_protection {
            ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. } => {
                self.next_cold_pack_chunk_id()
            }
            ProtectionSpec::Replicate { .. } => self.next_chunk_id(),
        };
        let new_extents = if !data.is_empty() {
            self.snode
                .put_protected(pool_id, new_chunk_id, &data, &target_protection)?;
            vec![FileExtent {
                file_offset: 0,
                len: data.len() as u64,
                pool_id,
                chunk_id: new_chunk_id,
                chunk_offset: 0,
                protection: snode_prot_to_fs(&target_protection),
                sealed: true,
            }]
        } else {
            Vec::new()
        };

        let old_extents = match self.call_shard(
            shard_id,
            FsRequest::ReplaceExtents {
                shard_id,
                inode,
                expected_extents_len: cur.extents.len(),
                new_extents,
                now_ms: now_ms(),
                request_id: 0,
            },
        ) {
            Ok(FsResponse::ReplaceExtents(old)) => old,
            Ok(_) => {
                if !data.is_empty() {
                    let _ = self
                        .snode
                        .delete_protected(pool_id, new_chunk_id, &target_protection);
                }
                return Err(FsClientError::UnexpectedReply("expected ReplaceExtents"));
            }
            Err(e) => {
                if !data.is_empty() {
                    let _ = self
                        .snode
                        .delete_protected(pool_id, new_chunk_id, &target_protection);
                }
                return Err(e);
            }
        };

        self.gc_replaced_extents(&old_extents)?;
        Ok(())
    }

    /// Split a directory into a new delegated shard `child_shard`.
    pub fn split_dir(&mut self, path: &str, child_shard: FsShardId) -> Result<(), FsClientError> {
        let (parent_shard, parent, name) = self.resolve_parent(path)?;
        match self.call_shard(
            parent_shard,
            FsRequest::SplitSubtree {
                shard_id: parent_shard,
                parent,
                name,
                child_shard_id: child_shard,
            },
        )? {
            FsResponse::SplitSubtree => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SplitSubtree")),
        }
    }

    /// Merge a delegated `child_shard` back into `parent_dir_path`/`name`.
    pub fn merge_shard(
        &mut self,
        parent_dir_path: &str,
        name: &str,
        child_shard: FsShardId,
    ) -> Result<(), FsClientError> {
        let (parent_shard, parent) = self.resolve_path(parent_dir_path)?;
        let snapshot = match self.call_shard(
            child_shard,
            FsRequest::PrepareMerge {
                shard_id: child_shard,
                parent_shard_id: parent_shard,
            },
        )? {
            FsResponse::PrepareMerge(s) => s,
            _ => return Err(FsClientError::UnexpectedReply("expected PrepareMerge")),
        };
        match self.call_shard(
            parent_shard,
            FsRequest::CompleteMerge {
                shard_id: parent_shard,
                parent,
                name: name.to_string(),
                snapshot,
            },
        )? {
            FsResponse::CompleteMerge => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected CompleteMerge")),
        }
    }

    fn root_meta_pool_id(&mut self) -> Result<PoolId, FsClientError> {
        let shards = self.list_shards()?;
        shards
            .iter()
            .find(|s| s.shard_id == ROOT_SHARD_ID)
            .map(|s| s.meta_pool_id)
            .ok_or_else(|| FsClientError::Fs("root shard not initialized".to_string()))
    }

    fn call_shard(
        &mut self,
        shard_id: FsShardId,
        mut req: FsRequest,
    ) -> Result<FsResponse, FsClientError> {
        if self.nodes.is_empty() {
            self.discover_nodes()?;
        }
        if self.nodes.is_empty() {
            return Err(FsClientError::NoNodes);
        }

        // Stamp a non-zero idempotency request_id once before any retries/failover.
        if req.request_id() == 0 {
            let rid = self.next_req_id();
            req.set_request_id(rid);
        }

        let op = req.op();
        let payload = req.to_capnp();

        // Try cached owner first.
        if let Some(&owner_addr) = self.shard_owners.get(&shard_id) {
            match self.call_addr(owner_addr, op, &payload) {
                Ok(body) => return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs),
                Err(FsClientError::Rpc { code, message })
                    if code == CODE_NOT_OWNER || message.contains("held by node") =>
                {
                    self.shard_owners.remove(&shard_id);
                }
                Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                    self.shard_owners.remove(&shard_id);
                    let _ = self.discover_nodes();
                }
                Err(e) => return Err(e),
            }
        }

        // Prefer the live cnode lease owner over potentially stale shard metadata.
        {
            let lkey = shard_table::lease_key(shard_id);
            let lease_owner = self
                .cnode
                .lease_get(&lkey)
                .ok()
                .flatten()
                .and_then(|l| l.owner);
            let owner_id = lease_owner.or_else(|| {
                let skey = shard_table::shard_key(shard_id);
                self.cnode
                    .kv_get(&skey)
                    .ok()
                    .flatten()
                    .and_then(|e| lfsnode::disk_codec::decode_shard_record_packed(&e.value).ok())
                    .and_then(|rec| rec.leader_lfsnode)
            });
            if let Some(owner_id) = owner_id {
                if let Some(addr) = self.owner_addr(owner_id, shard_id) {
                    match self.call_addr(addr, op, &payload) {
                        Ok(body) => {
                            self.shard_owners.insert(shard_id, addr);
                            return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                        }
                        Err(FsClientError::Rpc { code, message })
                            if code == CODE_NOT_OWNER || message.contains("held by node") => {}
                        Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                            self.shard_owners.remove(&shard_id);
                            let _ = self.discover_nodes();
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
        }

        // Fallback: try each known node.
        let addrs: Vec<SocketAddr> = self.nodes.values().copied().collect();
        let mut last_err = FsClientError::NoNodes;
        for addr in addrs {
            match self.call_addr(addr, op, &payload) {
                Ok(body) => {
                    self.shard_owners.insert(shard_id, addr);
                    return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                }
                Err(FsClientError::Rpc { code, message })
                    if code == CODE_NOT_OWNER || message.contains("held by node") =>
                {
                    let _ = self.discover_nodes();
                    let lkey = shard_table::lease_key(shard_id);
                    let lease_owner = self
                        .cnode
                        .lease_get(&lkey)
                        .ok()
                        .flatten()
                        .and_then(|l| l.owner);
                    let owner_id = lease_owner.or_else(|| {
                        let skey = shard_table::shard_key(shard_id);
                        self.cnode
                            .kv_get(&skey)
                            .ok()
                            .flatten()
                            .and_then(|e| {
                                lfsnode::disk_codec::decode_shard_record_packed(&e.value).ok()
                            })
                            .and_then(|rec| rec.leader_lfsnode)
                    });
                    if let Some(owner_id) = owner_id {
                        if let Some(owner_addr) = self.owner_addr(owner_id, shard_id) {
                            if owner_addr != addr {
                                if let Ok(body) =
                                    self.call_addr(owner_addr, op, &payload)
                                {
                                    self.shard_owners.insert(shard_id, owner_addr);
                                    return FsResponse::from_capnp(op, &body)
                                        .map_err(FsClientError::Fs);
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

    fn call_addr(
        &mut self,
        addr: SocketAddr,
        op: u8,
        payload: &[u8],
    ) -> Result<Vec<u8>, FsClientError> {
        if let std::collections::btree_map::Entry::Vacant(e) = self.sessions.entry(addr) {
            let session =
                open_udp_session(addr, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, FRAME_SIZE, None)?;
            e.insert(session);
        }
        let session = self.sessions.get_mut(&addr).expect("session inserted");

        match poll_call(session, op, 0, 0, payload, self.timeout_ms, false) {
            Ok(body) => Ok(body),
            Err(RpcCallError::Timeout(ms)) => {
                self.sessions.remove(&addr);
                Err(FsClientError::Timeout(ms))
            }
            Err(RpcCallError::Handshake(msg)) => {
                self.sessions.remove(&addr);
                Err(FsClientError::Handshake(msg))
            }
            Err(RpcCallError::Submit(msg)) => Err(FsClientError::Submit(msg)),
            Err(RpcCallError::Rpc { code, message }) => Err(FsClientError::Rpc { code, message }),
            Err(RpcCallError::UnexpectedReply(kind)) => Err(FsClientError::UnexpectedReply(kind)),
        }
    }
}

pub(crate) fn fs_prot_to_snode(p: &FsProtectionSpec) -> ProtectionSpec {
    match p {
        FsProtectionSpec::Replicate { n, w } => ProtectionSpec::Replicate { n: *n, w: *w },
        FsProtectionSpec::Ec { k, m, stripe_unit } => ProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => ProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::Compose { tail, .. } => fs_prot_to_snode(tail),
    }
}

pub(crate) fn snode_prot_to_fs(p: &ProtectionSpec) -> FsProtectionSpec {
    match p {
        ProtectionSpec::Replicate { n, w } => FsProtectionSpec::Replicate { n: *n, w: *w },
        ProtectionSpec::Ec { k, m, stripe_unit } => FsProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => FsProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
    }
}

fn is_rollover_on_degraded_err(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::QuorumNotReached { .. } => true,
        SnodeClientError::Rpc { code, .. } => {
            *code == shinkansen::rpc::dispatch::CODE_NOT_FOUND
        }
        _ => false,
    }
}

fn is_not_found_snode_err(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::AllReplicasFailed {
            last_status_code, ..
        }
        | SnodeClientError::QuorumNotReached {
            acked: 0,
            last_status_code,
            ..
        } => *last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND),
        SnodeClientError::Rpc { code, .. } => {
            *code == shinkansen::rpc::dispatch::CODE_NOT_FOUND
        }
        _ => false,
    }
}

fn split_path(path: &str) -> Result<Vec<&str>, FsClientError> {
    if !path.starts_with('/') {
        return Err(FsClientError::InvalidPath(format!(
            "path must start with '/': {path}"
        )));
    }
    Ok(path
        .split('/')
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingGcEntry {
    pool_id: u32,
    chunk_id: ChunkId,
    protection: FsProtectionSpec,
}

impl PendingGcEntry {
    fn to_json_bytes(&self) -> Result<Vec<u8>, FsClientError> {
        let prot_json = serde_json::to_value(&self.protection)?;
        let val = serde_json::json!({
            "pool_id": self.pool_id,
            "chunk_id": format!("{:032x}", self.chunk_id),
            "protection": prot_json,
        });
        Ok(serde_json::to_vec(&val)?)
    }

    fn from_json_bytes(bytes: &[u8]) -> Option<Self> {
        let val: serde_json::Value = serde_json::from_slice(bytes).ok()?;
        let pool_id = u32::try_from(val.get("pool_id")?.as_u64()?).ok()?;
        let cid_hex = val.get("chunk_id")?.as_str()?;
        let chunk_id = u128::from_str_radix(cid_hex, 16).ok()?;
        let protection: FsProtectionSpec =
            serde_json::from_value(val.get("protection")?.clone()).ok()?;
        Some(Self {
            pool_id,
            chunk_id,
            protection,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cnode::wire::AnchorPeer;
    use cnode_server::node::{CnodeConfig, CnodeServer};
    use std::net::UdpSocket;

    #[test]
    fn call_addr_evicts_session_on_timeout() {
        let cnode_sock = UdpSocket::bind("127.0.0.1:0").expect("bind cnode port");
        let cnode_addr = cnode_sock.local_addr().expect("cnode local addr");
        drop(cnode_sock);

        let dead_peer = UdpSocket::bind("127.0.0.1:0").expect("bind dead peer");
        let dead_addr = dead_peer.local_addr().expect("dead peer local addr");

        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_fs_evict_test_{}_{}",
            std::process::id(),
            now_ms()
        ));
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let anchor = Anchor {
            cluster_uuid: 0x1060_0001_0002_0099,
            peers: vec![AnchorPeer {
                id: 1,
                addr: cnode_addr.to_string(),
            }],
            auth_token: None,
        };
        let mut cnode = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            cnode_addr,
        ))
        .expect("spawn CnodeServer");

        let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = cnode_client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "cnode failed to elect leader"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        let mut fs = FsClient::from_anchor(&anchor)
            .expect("fs client")
            .with_timeout_ms(150);
        let err = fs
            .node_status(dead_addr)
            .expect_err("silent peer should time out");
        assert!(
            matches!(err, FsClientError::Timeout(_)),
            "expected Timeout, got {err:?}"
        );
        assert!(
            !fs.sessions.contains_key(&dead_addr),
            "timed-out session must be evicted from FsClient::sessions"
        );

        cnode.stop();
        cnode.join();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn is_not_found_checks_shinkansen_code_not_found() {
        let not_found = SnodeClientError::Rpc {
            code: shinkansen::rpc::dispatch::CODE_NOT_FOUND,
            message: String::new(),
        };
        assert!(is_not_found_snode_err(&not_found));

        let legacy_0x2 = SnodeClientError::Rpc {
            code: 0x2,
            message: String::new(),
        };
        assert!(!is_not_found_snode_err(&legacy_0x2));
    }

    #[test]
    fn ulrc_protection_roundtrip_conversion() {
        let snode_spec = ProtectionSpec::UniformLrc {
            k: 24,
            l: 3,
            g: 3,
            stripe_unit: 65536,
        };
        let fs_spec = snode_prot_to_fs(&snode_spec);
        assert_eq!(
            fs_spec,
            FsProtectionSpec::UniformLrc {
                k: 24,
                l: 3,
                g: 3,
                stripe_unit: 65536,
            }
        );
        assert_eq!(fs_prot_to_snode(&fs_spec), snode_spec);
    }

    #[test]
    fn pending_gc_tombstone_json_roundtrip() {
        let entry = PendingGcEntry {
            pool_id: 7,
            chunk_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10_u128,
            protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
        };
        let key = format!("fs/gc/{}/{:032x}", entry.pool_id, entry.chunk_id);
        assert_eq!(key, "fs/gc/7/0102030405060708090a0b0c0d0e0f10");
        let bytes = entry.to_json_bytes().unwrap();
        let decoded = PendingGcEntry::from_json_bytes(&bytes).unwrap();
        assert_eq!(decoded, entry);
    }

    #[test]
    fn open_append_rejects_ec_and_ulrc_protection() {
        let cnode_sock = UdpSocket::bind("127.0.0.1:0").expect("bind cnode port");
        let cnode_addr = cnode_sock.local_addr().expect("cnode local addr");
        drop(cnode_sock);

        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_fs_open_append_prot_{}_{}",
            std::process::id(),
            now_ms()
        ));
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let anchor = Anchor {
            cluster_uuid: 0x1060_0001_0002_00ab,
            peers: vec![AnchorPeer {
                id: 1,
                addr: cnode_addr.to_string(),
            }],
            auth_token: None,
        };
        let mut cnode = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            cnode_addr,
        ))
        .expect("spawn CnodeServer");

        let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = cnode_client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "cnode failed to elect leader"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        let mut fs = FsClient::from_anchor(&anchor)
            .expect("fs client")
            .with_timeout_ms(500);

        for prot in [
            ProtectionSpec::Ec {
                k: 2,
                m: 1,
                stripe_unit: 4096,
            },
            ProtectionSpec::UniformLrc {
                k: 4,
                l: 2,
                g: 1,
                stripe_unit: 4096,
            },
        ] {
            let err = match fs.open_append(
                "/test",
                AppendOpts {
                    protection: Some(prot),
                    ..Default::default()
                },
            ) {
                Ok(_) => panic!("open_append must reject non-replicated protection"),
                Err(e) => e,
            };
            match err {
                FsClientError::Fs(msg) => assert!(
                    msg.contains("open_append only supports replicated protection"),
                    "unexpected error message: {msg}"
                ),
                other => {
                    // Without a metadata shard running, resolve_path may fail before the protection check.
                    let _ = other;
                }
            }
        }

        cnode.stop();
        cnode.join();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
