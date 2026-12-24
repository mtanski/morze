//! Client library for communicating with `snode` storage nodes using `cnode` placement.

#![deny(unused_must_use)]

pub mod async_client;
pub use async_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome,
};
pub mod fiber_client;
pub use fiber_client::{
    snode_append, snode_delete, snode_delete_protected, snode_get, snode_get_protected,
    snode_get_range, snode_get_range_protected, snode_put, snode_put_protected, snode_seal,
    FiberSnodeHandle, SnodeFiberOp, SnodeFiberReactor,
};
#[cfg(feature = "tokio")]
pub mod tokio_client;
#[cfg(feature = "tokio")]
pub use tokio_client::TokioSnodeClient;

mod ec;
mod fanout;
mod pool_admin;
mod replicated;
#[cfg(test)]
mod async_stripe_tests;
#[cfg(test)]
mod tests;
mod ulrc;
mod wire;

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};

use cnode::map::{ChunkId, ClusterMap, PgId, PoolId, ProtectionSpec};
use cnode::placement::{
    chunk_pg, chunk_shard, place_chunk, rank_drives, PlacementError, PlacementTarget,
};
use cnode::wire::Anchor;
use morze_client_core::{
    bind_mux_bearer, bind_mux_bearer_on_ring, now_ms, open_mux_session,
};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_ec::EcError;
use shinkansen::bearer::{BatchIoUring, MuxBearer};
use shinkansen::client::Session;
use thiserror::Error;

pub(crate) use fanout::{FanoutSlot, PipelinedOpState, PipelinedSlot, SlotState};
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
pub(crate) const MAX_CLIENT_SESSIONS: usize = 4096;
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
pub(crate) type SessionKey = (SocketAddr, u8);

/// Extract a non-empty auth token from an [`Anchor`], if present.
pub(crate) fn anchor_auth_token(anchor: &Anchor) -> Option<Vec<u8>> {
    anchor
        .auth_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map(|t| t.as_bytes().to_vec())
}

/// Client for issuing pool-aware data-plane RPCs against `snode` servers.
pub struct SnodeClient {
    cnode: CnodeClient,
    map: ClusterMap,
    auth_token: Option<Vec<u8>>,
    mux_bearers: HashMap<SocketAddr, MuxBearer<BatchIoUring>>,
    sessions: HashMap<SessionKey, Session<MuxBearer<BatchIoUring>>>,
    session_ring: Vec<(SessionKey, bool)>,
    session_ring_index: HashMap<SessionKey, usize>,
    session_clock_hand: usize,
    timeout_ms: u64,
    port_per_lane: bool,
    write_seq: u32,
    placement_cache: Vec<(PlacementCacheKey, Vec<SessionKey>, bool)>,
    placement_cache_index: HashMap<PlacementCacheKey, usize>,
    placement_cache_epoch: u64,
    placement_cache_next: usize,
    payload_scratch: Vec<u8>,
    fanout_slots: Vec<FanoutSlot>,
    fanout_addrs: Vec<SessionKey>,
    fanout_payloads: Vec<Vec<u8>>,
    stripe_shards_scratch: Vec<Option<Vec<u8>>>,
    stripe_indices_scratch: Vec<usize>,
    evict_scratch: Vec<SessionKey>,
    drain_events_scratch: Vec<shinkansen::rpc::dispatch::Event>,
}

impl SnodeClient {
    /// Construct a client from a cluster [`Anchor`] and an already-fetched
    /// [`ClusterMap`] without issuing any network requests.
    pub fn from_map(anchor: &Anchor, map: ClusterMap) -> Result<Self, SnodeClientError> {
        let map_epoch = map.map_epoch;
        let cnode = CnodeClient::from_anchor(anchor)?;
        let auth_token = anchor_auth_token(anchor);
        Ok(Self {
            cnode,
            map,
            auth_token,
            mux_bearers: HashMap::new(),
            sessions: HashMap::new(),
            session_ring: Vec::new(),
            session_ring_index: HashMap::new(),
            session_clock_hand: 0,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            port_per_lane: false,
            write_seq: initial_write_seq(),
            placement_cache: Vec::new(),
            placement_cache_index: HashMap::new(),
            placement_cache_epoch: map_epoch,
            placement_cache_next: 0,
            payload_scratch: Vec::new(),
            fanout_slots: Vec::new(),
            fanout_addrs: Vec::new(),
            fanout_payloads: Vec::new(),
            stripe_shards_scratch: Vec::new(),
            stripe_indices_scratch: Vec::new(),
            evict_scratch: Vec::new(),
            drain_events_scratch: Vec::new(),
        })
    }

    /// Construct a client from a cluster [`Anchor`], fetching the initial [`ClusterMap`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let map = cnode.get_map(0)?;
        let map_epoch = map.map_epoch;
        let auth_token = anchor_auth_token(anchor);
        Ok(Self {
            cnode,
            map,
            auth_token,
            mux_bearers: HashMap::new(),
            sessions: HashMap::new(),
            session_ring: Vec::new(),
            session_ring_index: HashMap::new(),
            session_clock_hand: 0,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            port_per_lane: false,
            write_seq: initial_write_seq(),
            placement_cache: Vec::new(),
            placement_cache_index: HashMap::new(),
            placement_cache_epoch: map_epoch,
            placement_cache_next: 0,
            payload_scratch: Vec::new(),
            fanout_slots: Vec::new(),
            fanout_addrs: Vec::new(),
            fanout_payloads: Vec::new(),
            stripe_shards_scratch: Vec::new(),
            stripe_indices_scratch: Vec::new(),
            evict_scratch: Vec::new(),
            drain_events_scratch: Vec::new(),
        })
    }

    /// Configure an optional handshake auth token forwarded into `cnode` and
    /// all `snode` `Session` handshakes.
    pub fn with_auth_token(mut self, tok: Option<String>) -> Self {
        let bytes = tok
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(|t| t.as_bytes().to_vec());
        self.auth_token = bytes.clone();
        self.cnode = self.cnode.with_auth_token(tok);
        for session in self.sessions.values_mut() {
            session.set_auth_token(bytes.clone());
        }
        self
    }

    /// Set the per-RPC timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Enable port-per-lane routing (`base_port + lane_id`) for AF_XDP servers.
    pub fn with_port_per_lane(mut self, port_per_lane: bool) -> Self {
        self.port_per_lane = port_per_lane;
        self
    }

    /// Number of shared `BatchIoUring` bearers currently bound by this client.
    pub fn shared_bearer_count(&self) -> usize {
        self.mux_bearers.len()
    }

    /// Return the currently cached [`ClusterMap`].
    pub fn map(&self) -> &ClusterMap {
        &self.map
    }

    /// Refresh the cached [`ClusterMap`] from the `cnode` leader.
    pub fn refresh_map(&mut self) -> Result<&ClusterMap, SnodeClientError> {
        let mut cached = Some(self.map.clone());
        if self.cnode.sync_map(&mut cached)? {
            if let Some(map) = cached {
                self.map = map;
                self.placement_cache.clear();
                self.placement_cache_index.clear();
                self.placement_cache_next = 0;
                self.placement_cache_epoch = self.map.map_epoch;
            }
        }
        Ok(&self.map)
    }

    fn sync_placement_cache_epoch(&mut self) {
        if self.map.map_epoch != self.placement_cache_epoch {
            self.placement_cache.clear();
            self.placement_cache_index.clear();
            self.placement_cache_next = 0;
            self.placement_cache_epoch = self.map.map_epoch;
        }
    }

    pub(crate) fn resolve_cached_targets_with_refresh(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
        required_quorum: usize,
        refreshed: &mut bool,
    ) -> Result<usize, SnodeClientError> {
        loop {
            self.sync_placement_cache_epoch();
            let pg_id = self
                .map
                .pools
                .get(&pool_id)
                .map(|pool| chunk_pg(chunk_id, pool.pg_count));
            if let Some(pg_id) = pg_id {
                let key = PlacementCacheKey {
                    pool_id,
                    pg_id,
                    protection: (*protection).into(),
                };
                if let Some(&idx) = self.placement_cache_index.get(&key) {
                    if self.placement_cache[idx].1.len() >= required_quorum {
                        self.placement_cache[idx].2 = true;
                        return Ok(idx);
                    }
                }
            }

            let targets = match place_chunk_or_degraded(
                &self.map,
                pool_id,
                chunk_id,
                protection,
                required_quorum,
            ) {
                Ok(t) => t,
                Err(e) => {
                    if !*refreshed {
                        *refreshed = true;
                        self.refresh_map()?;
                        continue;
                    }
                    return Err(e);
                }
            };

            let pg_id = pg_id.expect("pool exists after place_chunk_or_degraded succeeded");
            let key = PlacementCacheKey {
                pool_id,
                pg_id,
                protection: (*protection).into(),
            };
            let mut addrs = Vec::with_capacity(targets.len());
            let mut last_err = None;
            for target in &targets {
                match resolve_target_addr(target) {
                    Ok(addr) => {
                        let lane = target_lane(&self.map, pool_id, chunk_id, target);
                        addrs.push((addr, lane));
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if addrs.is_empty() {
                if let Some(e) = last_err {
                    return Err(e);
                }
            }
            if let Some(&idx) = self.placement_cache_index.get(&key) {
                self.placement_cache[idx].1 = addrs;
                self.placement_cache[idx].2 = true;
                return Ok(idx);
            }
            if self.placement_cache.len() < PLACEMENT_CACHE_CAP {
                let idx = self.placement_cache.len();
                self.placement_cache.push((key, addrs, false));
                self.placement_cache_index.insert(key, idx);
                return Ok(idx);
            }
            let cap = self.placement_cache.len();
            let idx = loop {
                let slot = self.placement_cache_next;
                self.placement_cache_next = (slot + 1) % cap;
                if self.placement_cache[slot].2 {
                    self.placement_cache[slot].2 = false;
                } else {
                    break slot;
                }
            };
            let old_key = self.placement_cache[idx].0;
            self.placement_cache_index.remove(&old_key);
            self.placement_cache[idx] = (key, addrs, false);
            self.placement_cache_index.insert(key, idx);
            return Ok(idx);
        }
    }

    pub(crate) fn lane_for_addr(&self, addr: SocketAddr, pool_id: PoolId, chunk_id: ChunkId) -> u8 {
        let Some(pool) = self.map.pools.get(&pool_id) else {
            return 0;
        };
        let ip = addr.ip().to_string();
        let port = addr.port();
        for node in self.map.nodes.values() {
            if node.addr == ip {
                for dev in node.devices.values() {
                    if dev.udp_port == port {
                        return chunk_lane_for(
                            chunk_id,
                            pool.pg_count,
                            dev.shard_count as usize,
                            dev.caps.lanes,
                        );
                    }
                }
            }
        }
        0
    }

    pub(crate) fn lanes_for_addr(&self, addr: SocketAddr) -> u8 {
        let ip = addr.ip().to_string();
        let port = addr.port();
        for node in self.map.nodes.values() {
            if node.addr == ip {
                for dev in node.devices.values() {
                    if dev.udp_port == port {
                        return dev.caps.lanes.max(1);
                    }
                }
            }
        }
        1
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
pub(crate) fn chunk_lane_for(
    chunk_id: ChunkId,
    pg_count: u64,
    shard_count: usize,
    lanes: u8,
) -> u8 {
    let lanes = lanes.max(1) as usize;
    let shard = chunk_shard(chunk_id, pg_count, shard_count.max(1));
    (shard % lanes) as u8
}

pub(crate) fn target_lane(
    map: &ClusterMap,
    pool_id: PoolId,
    chunk_id: ChunkId,
    target: &PlacementTarget,
) -> u8 {
    let Some(pg_count) = map.pools.get(&pool_id).map(|p| p.pg_count) else {
        return target.lane;
    };
    let Some(dev) = map
        .nodes
        .get(&target.node_id)
        .and_then(|n| n.devices.get(&target.device_id))
    else {
        return target.lane;
    };
    chunk_lane_for(chunk_id, pg_count, dev.shard_count as usize, dev.caps.lanes)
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
    mux_bearers: &mut HashMap<SocketAddr, MuxBearer<BatchIoUring>>,
    target: SocketAddr,
    lane_id: u8,
    port_per_lane: bool,
    shared_ring: Option<&std::sync::Arc<laneio::Ring>>,
    auth_token: Option<&[u8]>,
) -> Result<Session<MuxBearer<BatchIoUring>>, SnodeClientError> {
    let dest = route_session_addr(target, lane_id, port_per_lane);
    let bind_addr = morze_client_core::bind_addr_for(dest);
    let mux = match mux_bearers.entry(bind_addr) {
        std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
        std::collections::hash_map::Entry::Vacant(e) => {
            let bearer = match shared_ring {
                Some(ring) => bind_mux_bearer_on_ring(dest, DEFAULT_MTU, std::sync::Arc::clone(ring)),
                None => bind_mux_bearer(dest, DEFAULT_MTU),
            }
            .map_err(|source| SnodeClientError::Bind {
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

pub(crate) fn initial_write_seq() -> u32 {
    let seed = (now_ms() & 0xFFFF_FFFF) as u32;
    if seed == 0 { 1 } else { seed }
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
