//! Client library for communicating with `snode` storage nodes using `cnode` placement.

#![deny(unused_must_use)]

pub mod async_client;
pub use async_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome,
};
#[cfg(feature = "fiber")]
pub mod fiber_client;
#[cfg(feature = "fiber")]
pub use fiber_client::{
    snode_append, snode_delete, snode_delete_protected, snode_get, snode_get_into_mr,
    snode_get_protected, snode_get_range, snode_get_range_into_mr, snode_get_range_protected,
    snode_put, snode_put_protected, snode_repair_protected, snode_seal, FiberSnodeHandle,
    SnodeFiberOp, SnodeFiberReactor,
};
pub mod rdma;
pub use rdma::{
    RdmaClientConfig, RdmaClientState, RdmaExtentReadOutcome, RdmaExtentReadReq, RdmaHostMode,
    RemoteMrSlice, StripedRdmaOutcome, DEFAULT_RDMA_MAX_OUTSTANDING_BYTES,
    DEFAULT_RDMA_MAX_OUTSTANDING_OPS,
};
#[cfg(feature = "tokio")]
pub mod tokio_client;
#[cfg(feature = "tokio")]
pub use tokio_client::TokioSnodeClient;

#[cfg(test)]
mod async_stripe_tests;
mod pool_admin;
mod rdma_client;
#[cfg(test)]
mod tests;
mod wire;

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};

use cnode::map::{ChunkId, ClusterMap, PgId, PoolId, ProtectionSpec};
use cnode::placement::{
    chunk_pg, chunk_shard, place_chunk, rank_drives, PlacementError, PlacementTarget,
};
use cnode::wire::Anchor;
#[cfg(feature = "iouring")]
use morze_client_core::bind_mux_bearer_on_ring;
use morze_client_core::{bind_mux_bearer, now_ms, open_mux_session, PollBackoff};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_ec::EcError;
use shinkansen::bearer::MuxBearer;
use shinkansen::client::Session;
use thiserror::Error;

pub(crate) use morze_client_core::DefaultBlockingBearer;

#[cfg(feature = "iouring")]
pub(crate) type RingHandle = std::sync::Arc<laneio::Ring>;
#[cfg(not(feature = "iouring"))]
pub(crate) type RingHandle = ();

pub(crate) use wire::*;

/// Pool-aware PUT: `[pool_id: u32 LE][chunk_id: 16B LE][data...]` -> empty OK.
pub const OP_POOL_PUT: u8 = 0x15;
/// Pool-aware GET: `[pool_id: u32 LE][chunk_id: 16B LE]` -> raw bytes OK.
pub const OP_POOL_GET: u8 = 0x16;
/// Pool-aware LIST: `[pool_id: u32 LE][cursor: 16B LE][limit: u32 LE]` -> `[count: u32 LE][chunk_id_0: 16B LE]...`.
pub const OP_POOL_LIST: u8 = 0x17;
/// Pool-aware DELETE: `[pool_id: u32 LE][chunk_id: 16B LE]` -> empty OK.
pub const OP_POOL_DELETE: u8 = 0x18;
/// Pool-aware APPEND: `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][data...]` -> `[new_len: u64 LE]`.
pub const OP_POOL_APPEND: u8 = 0x19;
/// Pool-aware SEAL: `[pool_id: u32 LE][chunk_id: 16B LE]` -> `[final_len: u64 LE]`.
pub const OP_POOL_SEAL: u8 = 0x1A;
/// Pool-aware GET_RANGE: `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][len: u32 LE]` -> raw bytes (clamped at EOF).
pub const OP_POOL_GET_RANGE: u8 = 0x1B;
/// Pool-aware versioned PUT:
/// `[pool_id: u32 LE][chunk_id: 16B LE][ver_epoch: u64 LE][ver_seq: u32 LE][encoding_id: u8][raw_body...]` -> empty OK.
pub const OP_POOL_PUT_VER: u8 = 0x1C;
/// Pool-aware versioned GET:
/// `[pool_id: u32 LE][chunk_id: 16B LE]` -> `[ver_epoch: u64 LE][ver_seq: u32 LE][raw_body...]`.
pub const OP_POOL_GET_VER: u8 = 0x1D;
/// Pool-aware versioned GET_RANGE:
/// `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][len: u32 LE]`
/// -> `[ver_epoch: u64 LE][ver_seq: u32 LE][raw_range_body...]`.
pub const OP_POOL_GET_RANGE_VER: u8 = 0x1E;
/// Pool-aware PG-filtered LIST:
/// `[pool_id: u32 LE][pg_id: u64 LE][pg_count: u64 LE][encoding_filter: u8][cursor: 16B LE][limit: u32 LE]`
/// -> `[count: u32 LE][{chunk_id: 16B LE, encoding_id: u8} * count]`.
pub const OP_POOL_LIST_PG: u8 = 0x1F;
/// Pool-aware zero-copy RETAG:
/// `[pool_id: u32 LE][chunk_id: 16B LE][encoding_id: u8]` -> empty OK.
pub const OP_POOL_RETAG: u8 = 0x20;
/// Pool-aware metadata-only STAT:
/// `[pool_id: u32 LE][chunk_id: 16B LE]` -> `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE]`.
pub const OP_POOL_STAT: u8 = 0x27;

/// Re-exported encoding ID constants matching `cnode::map`.
pub use cnode::map::{ENCODING_ID_ANY, ENCODING_ID_DEFAULT};

/// Returned by `snode` when `req.epoch < installed` map epoch.
pub const CODE_STALE_EPOCH: u16 = 0x0005;
/// Returned by `snode` when appending to a sealed chunk.
pub const CODE_SEALED: u16 = 0x0013;
/// Returned by `snode` when an append offset does not match the chunk's current length.
pub const CODE_OFFSET_MISMATCH: u16 = 0x0014;
/// Returned by `snode` when a requested chunk does not exist.
pub use shinkansen::rpc::dispatch::CODE_NOT_FOUND;

pub(crate) const DEFAULT_TIMEOUT_MS: u64 = 5_000;
pub(crate) const DEFAULT_MAX_INFLIGHT: usize = 64;
pub(crate) const DEFAULT_MTU: usize = 65_507;
pub(crate) const PLACEMENT_CACHE_CAP: usize = 16_384;
pub(crate) const POLL_CLOCK_STRIDE: usize = 128;

#[derive(Debug, Error)]
pub enum SnodeClientError {
    #[error("cnode client error: {0}")]
    Cnode(#[from] CnodeClientError),
    #[error("placement error: {0}")]
    Placement(#[from] PlacementError),
    #[error("erasure coding error: {0}")]
    Ec(#[from] EcError),
    #[error("failed to bind UDP socket {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        source: std::io::Error,
    },
    #[error("invalid target address '{addr}' (port {port}): {message}")]
    InvalidAddr {
        addr: String,
        port: u16,
        message: String,
    },
    #[error("rpc submit error: {0}")]
    Submit(String),
    #[error("rpc error (code={code:#x}): {message}")]
    Rpc { code: u16, message: String },
    #[error("request timed out after {0} ms")]
    Timeout(u64),
    #[error("handshake failed: {0}")]
    Handshake(String),
    #[error("unexpected reply variant: {0}")]
    UnexpectedReply(&'static str),
    #[error("malformed response: {0}")]
    MalformedResponse(&'static str),
    #[error("quorum not reached: acked {acked}, need {need}, last error: {last_error}")]
    QuorumNotReached {
        acked: usize,
        need: usize,
        last_error: String,
        last_status_code: Option<u16>,
    },
    #[error("all replicas failed for chunk {chunk_id:#x}: {last_error}")]
    AllReplicasFailed {
        chunk_id: ChunkId,
        last_error: String,
        last_status_code: Option<u16>,
    },
    #[error("unsupported protection spec: {0}")]
    UnsupportedProtection(&'static str),
    #[error("peer session limit ({0}) reached with no idle peer to evict")]
    TooManyPeers(usize),
    #[error("RDMA direct path requires host fallback: {0}")]
    RdmaFallbackRequired(String),
}

pub(crate) fn is_stale_epoch(err: &SnodeClientError) -> bool {
    matches!(
        err,
        SnodeClientError::Rpc { code, .. }
            | SnodeClientError::QuorumNotReached {
                last_status_code: Some(code),
                ..
            }
            | SnodeClientError::AllReplicasFailed {
                last_status_code: Some(code),
                ..
            }
            if *code == CODE_STALE_EPOCH
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ProtectionKey {
    Replicate {
        n: u8,
        w: u8,
    },
    Ec {
        k: u8,
        m: u8,
        stripe_unit: u32,
    },
    UniformLrc {
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    },
}

impl From<ProtectionSpec> for ProtectionKey {
    fn from(spec: ProtectionSpec) -> Self {
        match spec {
            ProtectionSpec::Replicate { n, w } => Self::Replicate { n, w },
            ProtectionSpec::Ec { k, m, stripe_unit } => Self::Ec { k, m, stripe_unit },
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => Self::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PlacementCacheKey {
    pub(crate) pool_id: PoolId,
    pub(crate) pg_id: PgId,
    pub(crate) protection: ProtectionKey,
}

/// Session routing key: `(device socket address, target lane index)`.
pub type SessionKey = (SocketAddr, u8);

/// Extract a non-empty auth token from an [`Anchor`], if present.
pub(crate) fn anchor_auth_token(anchor: &Anchor) -> Option<Vec<u8>> {
    anchor
        .auth_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map(|t| t.as_bytes().to_vec())
}

/// Build the set of device socket addresses that advertise `RdmaCaps` in `map`.
pub(crate) fn build_rdma_capable_addrs(map: &ClusterMap) -> HashSet<SocketAddr> {
    let mut out = HashSet::new();
    for node in map.nodes.values() {
        for dev in node.devices.values() {
            if dev.rdma.is_some() {
                if let Ok(addr) = format!("{}:{}", node.addr, dev.udp_port).parse::<SocketAddr>() {
                    out.insert(addr);
                }
            }
        }
    }
    out
}

/// Blocking client for issuing pool-aware data-plane RPCs against `snode`
/// servers. Thin synchronous wrapper over [`AsyncSnodeClient<DefaultBlockingBearer>`].
pub struct SnodeClient {
    pub(crate) inner: AsyncSnodeClient<DefaultBlockingBearer>,
    cnode: Option<CnodeClient>,
    anchor: Option<Anchor>,
    completions: Vec<AsyncSnodeCompletion>,
}

impl SnodeClient {
    /// Construct a client from a cluster [`Anchor`] and an already-fetched
    /// [`ClusterMap`] without failing or issuing any network requests.
    ///
    /// Keeps `cnode` uninitialized (`None`) until a map refresh is actually
    /// required (e.g., on `CODE_STALE_EPOCH`).
    pub fn from_map(anchor: &Anchor, map: ClusterMap) -> Result<Self, SnodeClientError> {
        let auth_token = anchor_auth_token(anchor);
        let inner = AsyncSnodeClient::from_map(map).with_auth_token_bytes(auth_token);
        Ok(Self {
            inner,
            cnode: None,
            anchor: Some(anchor.clone()),
            completions: Vec::new(),
        })
    }

    /// Construct a client from a cluster [`Anchor`], fetching the initial [`ClusterMap`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let map = cnode.get_map(0)?;
        let auth_token = anchor_auth_token(anchor);
        let inner = AsyncSnodeClient::from_map(map).with_auth_token_bytes(auth_token);
        Ok(Self {
            inner,
            cnode: Some(cnode),
            anchor: Some(anchor.clone()),
            completions: Vec::new(),
        })
    }

    /// Configure an optional handshake auth token forwarded into `cnode` and
    /// all `snode` `Session` handshakes.
    pub fn with_auth_token(mut self, tok: Option<String>) -> Self {
        if let Some(cnode) = self.cnode.take() {
            self.cnode = Some(cnode.with_auth_token(tok.clone()));
        }
        if let Some(anchor) = self.anchor.as_mut() {
            anchor.auth_token = tok.clone();
        }
        self.inner = self.inner.with_auth_token(tok);
        self
    }

    /// Set the per-RPC timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.inner = self.inner.with_timeout_ms(timeout_ms);
        self
    }

    /// Enable port-per-lane routing (`base_port + lane_id`) for AF_XDP servers.
    pub fn with_port_per_lane(mut self, port_per_lane: bool) -> Self {
        self.inner = self.inner.with_port_per_lane(port_per_lane);
        self
    }

    /// Number of shared `BatchIoUring` bearers currently bound by this client.
    pub fn shared_bearer_count(&self) -> usize {
        self.inner.shared_bearer_count()
    }

    /// Return the currently cached [`ClusterMap`].
    pub fn map(&self) -> &ClusterMap {
        self.inner.map()
    }

    pub(crate) fn has_cnode(&self) -> bool {
        self.cnode.is_some() || self.anchor.is_some()
    }

    /// Refresh the cached [`ClusterMap`] from the `cnode` leader.
    pub fn refresh_map(&mut self) -> Result<&ClusterMap, SnodeClientError> {
        if self.cnode.is_none() {
            if let Some(anchor) = self.anchor.as_ref() {
                let mut cnode = CnodeClient::from_anchor(anchor)?;
                if let Some(tok) = self.inner.auth_token.clone() {
                    if let Ok(s) = String::from_utf8(tok) {
                        cnode = cnode.with_auth_token(Some(s));
                    }
                }
                self.cnode = Some(cnode);
            }
        }
        if let Some(cnode) = self.cnode.as_mut() {
            let mut cached = Some(self.inner.map().clone());
            if cnode.sync_map(&mut cached)? {
                if let Some(map) = cached {
                    self.inner.update_map(map);
                }
            }
        }
        Ok(self.inner.map())
    }

    pub(crate) fn wait_op(&mut self, op_id: AsyncSnodeOpId) -> AsyncSnodeOutcome {
        let mut backoff = PollBackoff::new();
        let mut deferred = Vec::new();
        let mut tick: usize = 0;
        let mut now = now_ms();
        loop {
            if tick == 0 {
                now = now_ms();
            }
            tick = (tick + 1) & (POLL_CLOCK_STRIDE - 1);
            self.completions.clear();
            self.inner.poll_into(now, &mut self.completions);
            let mut found = None;
            for comp in self.completions.drain(..) {
                if comp.op_id == op_id && found.is_none() {
                    found = Some(comp.outcome);
                } else {
                    deferred.push(comp);
                }
            }
            if let Some(outcome) = found {
                if !deferred.is_empty() {
                    self.inner.immediate_completions.append(&mut deferred);
                }
                return outcome;
            }
            if backoff.wait() {
                tick = 0;
            }
        }
    }

    /// Submit and wait for a single operation, refreshing the cluster map and
    /// retrying once on `CODE_STALE_EPOCH` when a `cnode` anchor is available.
    pub(crate) fn run_op<F>(&mut self, submit: F) -> Result<AsyncSnodeOutcome, SnodeClientError>
    where
        F: FnMut(&mut AsyncSnodeClient<DefaultBlockingBearer>, u64) -> Result<AsyncSnodeOpId, SnodeClientError>,
    {
        self.run_op_with_retry(submit, is_stale_epoch)
    }

    /// Submit and wait for a single operation, refreshing the cluster map and
    /// retrying once when `should_retry` returns `true` for an error outcome.
    pub(crate) fn run_op_with_retry<F, P>(
        &mut self,
        mut submit: F,
        should_retry: P,
    ) -> Result<AsyncSnodeOutcome, SnodeClientError>
    where
        F: FnMut(&mut AsyncSnodeClient<DefaultBlockingBearer>, u64) -> Result<AsyncSnodeOpId, SnodeClientError>,
        P: Fn(&SnodeClientError) -> bool,
    {
        let mut refreshed = false;
        loop {
            let ts = now_ms();
            let op_id = match submit(&mut self.inner, ts) {
                Ok(id) => id,
                Err(e) if !refreshed && self.has_cnode() && matches!(e, SnodeClientError::Placement(_)) => {
                    refreshed = true;
                    self.refresh_map()?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            let outcome = self.wait_op(op_id);
            if let AsyncSnodeOutcome::Error(ref err) = outcome {
                if !refreshed && self.has_cnode() && should_retry(err) {
                    refreshed = true;
                    self.refresh_map()?;
                    continue;
                }
            }
            return Ok(outcome);
        }
    }

    /// Drive `inner` until all `op_ids` complete, returning outcomes in matching
    /// order while deferring unrelated completions.
    pub(crate) fn run_many(&mut self, op_ids: &[AsyncSnodeOpId]) -> Vec<AsyncSnodeOutcome> {
        self.inner.poll_many_blocking(op_ids)
    }
}

pub(crate) fn ensure_replicate(protection: &ProtectionSpec) -> Result<(u8, u8), SnodeClientError> {
    match *protection {
        ProtectionSpec::Replicate { n, w } => Ok((n, w)),
        ProtectionSpec::Ec { .. } => Err(SnodeClientError::UnsupportedProtection(
            "erasure coding (Ec) is not supported by this build",
        )),
        ProtectionSpec::UniformLrc { .. } => Err(SnodeClientError::UnsupportedProtection(
            "uniform LRC (UniformLrc) is not supported by this build",
        )),
    }
}

pub(crate) fn full_replica_count(protection: &ProtectionSpec) -> usize {
    match *protection {
        ProtectionSpec::Replicate { n, .. } => n as usize,
        ProtectionSpec::Ec { k, m, .. } => k as usize + m as usize,
        ProtectionSpec::UniformLrc { k, l, g, .. } => k as usize + l as usize + g as usize,
    }
}

pub(crate) fn write_quorum(protection: &ProtectionSpec) -> usize {
    match *protection {
        ProtectionSpec::Replicate { w, .. } => w as usize,
        ProtectionSpec::Ec { k, .. } | ProtectionSpec::UniformLrc { k, .. } => k as usize,
    }
}

pub(crate) fn read_quorum(protection: &ProtectionSpec) -> usize {
    match *protection {
        ProtectionSpec::Replicate { n, w } => (n as usize).saturating_sub(w as usize) + 1,
        ProtectionSpec::Ec { k, .. } | ProtectionSpec::UniformLrc { k, .. } => k as usize,
    }
}

pub(crate) fn place_chunk_or_degraded(
    map: &ClusterMap,
    pool_id: PoolId,
    chunk_id: ChunkId,
    protection: &ProtectionSpec,
    min_quorum: usize,
) -> Result<Vec<PlacementTarget>, SnodeClientError> {
    match place_chunk(map, pool_id, chunk_id, protection) {
        Ok(targets) => Ok(targets),
        Err(PlacementError::InsufficientDrives { .. }) => {
            let pool = map
                .pools
                .get(&pool_id)
                .ok_or(PlacementError::UnknownPool(pool_id))?;
            let pg_id = chunk_pg(chunk_id, pool.pg_count);
            let mut ranked = rank_drives(map, pool_id, pg_id)?;
            ranked.truncate(full_replica_count(protection));
            if ranked.len() >= min_quorum {
                Ok(ranked)
            } else {
                Err(PlacementError::InsufficientDrives {
                    need: min_quorum,
                    got: ranked.len(),
                }
                .into())
            }
        }
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn resolve_target_addr(target: &PlacementTarget) -> Result<SocketAddr, SnodeClientError> {
    let ip: IpAddr = target
        .addr
        .parse()
        .map_err(|e: std::net::AddrParseError| SnodeClientError::InvalidAddr {
            addr: target.addr.clone(),
            port: target.udp_port,
            message: e.to_string(),
        })?;
    Ok(SocketAddr::new(ip, target.udp_port))
}

#[inline]
pub(crate) fn chunk_lane_for(chunk_id: ChunkId, shard_count: usize, lanes: u8) -> u8 {
    let lanes = lanes.max(1) as usize;
    let shard = chunk_shard(chunk_id, shard_count.max(1));
    (shard % lanes) as u8
}

pub(crate) fn target_lane(
    map: &ClusterMap,
    _pool_id: PoolId,
    chunk_id: ChunkId,
    target: &PlacementTarget,
) -> u8 {
    let Some(dev) = map
        .nodes
        .get(&target.node_id)
        .and_then(|n| n.devices.get(&target.device_id))
    else {
        return target.lane;
    };
    chunk_lane_for(chunk_id, dev.shard_count as usize, dev.caps.lanes)
}

#[inline]
pub(crate) fn route_session_addr(base: SocketAddr, lane_id: u8, port_per_lane: bool) -> SocketAddr {
    if port_per_lane && lane_id > 0 {
        SocketAddr::new(base.ip(), base.port().saturating_add(lane_id as u16))
    } else {
        base
    }
}

pub(crate) fn open_shared_session_on_ring(
    mux_bearers: &mut HashMap<SocketAddr, MuxBearer<DefaultBlockingBearer>>,
    target: SocketAddr,
    lane_id: u8,
    port_per_lane: bool,
    shared_ring: Option<&RingHandle>,
    auth_token: Option<&[u8]>,
) -> Result<Session<MuxBearer<DefaultBlockingBearer>>, SnodeClientError> {
    let dest = route_session_addr(target, lane_id, port_per_lane);
    let bind_addr = morze_client_core::bind_addr_for(dest);
    let mux = match mux_bearers.entry(bind_addr) {
        std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
        std::collections::hash_map::Entry::Vacant(e) => {
            #[cfg(feature = "iouring")]
            let bearer = match shared_ring {
                Some(ring) => bind_mux_bearer_on_ring(dest, DEFAULT_MTU, std::sync::Arc::clone(ring)),
                None => bind_mux_bearer(dest, DEFAULT_MTU),
            };
            #[cfg(not(feature = "iouring"))]
            let bearer = {
                let _ = shared_ring;
                bind_mux_bearer(dest, DEFAULT_MTU)
            };
            let bearer = bearer.map_err(|source| SnodeClientError::Bind {
                addr: bind_addr,
                source,
            })?;
            e.insert(bearer)
        }
    };
    let lane = if port_per_lane {
        None
    } else {
        Some(lane_id as usize)
    };
    let mut session = open_mux_session(mux, dest, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, lane);
    session.set_auth_token(auth_token.map(|t| t.to_vec()));
    Ok(session)
}

/// Seed a collision-resistant per-client `ver_epoch` combining millisecond
/// timestamp (upper 42 bits) with per-instance entropy and a monotonic atomic
/// counter (lower 22 bits) so concurrent client instances never mint identical
/// `(ver_epoch, ver_seq)` pairs.
pub(crate) fn initial_write_epoch() -> u64 {
    static INSTANCE_COUNTER: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(1);
    let ts_ms = now_ms();
    let entropy = morze_client_core::mint_client_id();
    let ctr = INSTANCE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tag = ((entropy as u64)
        ^ ((entropy >> 64) as u64).rotate_left(13)
        ^ ctr.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        & 0x003f_ffff;
    let mixed = (ts_ms << 22) | tag;
    if mixed == 0 {
        1
    } else {
        mixed
    }
}

pub(crate) fn initial_write_seq() -> u32 {
    static SEQ_SEED_COUNTER: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(1);
    let ts = now_ms() as u32;
    let entropy = morze_client_core::mint_client_id() as u32;
    let ctr = SEQ_SEED_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed) as u32;
    let seed = ts ^ entropy ^ ctr.wrapping_mul(0x9e37_79b9);
    if seed == 0 {
        1
    } else {
        seed
    }
}

pub(crate) fn encoding_id_for_pool(
    map: &ClusterMap,
    pool_id: PoolId,
    protection: &ProtectionSpec,
) -> Result<u8, SnodeClientError> {
    let pool = map
        .pools
        .get(&pool_id)
        .ok_or(PlacementError::UnknownPool(pool_id))?;
    pool.encoding_id_for(protection)
        .ok_or_else(|| PlacementError::ProtectionNotAllowed.into())
}

pub(crate) fn next_pool_list_cursor(
    cursor: ChunkId,
    last: ChunkId,
) -> Result<Option<ChunkId>, SnodeClientError> {
    if last == ChunkId::MAX {
        return Ok(None);
    }
    let next = last.saturating_add(1);
    if next <= cursor {
        return Err(SnodeClientError::MalformedResponse(
            "non-monotonic OP_POOL_LIST page",
        ));
    }
    Ok(Some(next))
}
