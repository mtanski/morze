//! Client library for communicating with `snode` storage nodes using `cnode` placement.

#![deny(unused_must_use)]

pub mod async_client;
pub use async_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome,
};
pub mod fiber_client;
pub use fiber_client::{
    snode_append, snode_delete, snode_get, snode_get_range, snode_put, snode_seal,
    FiberSnodeHandle, SnodeFiberOp, SnodeFiberReactor,
};
#[cfg(feature = "tokio")]
pub mod tokio_client;
#[cfg(feature = "tokio")]
pub use tokio_client::TokioSnodeClient;

#[cfg(feature = "rdma")]
pub mod rdma;
#[cfg(feature = "rdma")]
pub use rdma::{RdmaClientConfig, RdmaClientState, RemoteMrSlice};

mod ec;
mod pool_admin;
mod replicated;
mod ulrc;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::{SystemTime, UNIX_EPOCH};

use cnode::map::{ChunkId, ClusterMap, PgId, PoolId, ProtectionSpec};
use cnode::placement::{
    chunk_pg, chunk_shard, place_chunk, rank_drives, PlacementError, PlacementTarget,
};
use cnode::wire::Anchor;
use morze_client_core::{
    bind_mux_bearer, bind_mux_bearer_on_ring, open_mux_session, poll_call, PollBackoff,
    RpcCallError,
};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_ec::{parse_shard_header, EcError};
use shinkansen::bearer::{BatchIoUring, MuxBearer};
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use thiserror::Error;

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
/// Returned by `snode` when `req.epoch < installed` map epoch.
pub const CODE_STALE_EPOCH: u16 = 0x0005;
/// Returned by `snode` when appending to a sealed chunk.
pub const CODE_SEALED: u16 = 0x0013;
/// Returned by `snode` when an append offset does not match the chunk's current length.
pub const CODE_OFFSET_MISMATCH: u16 = 0x0014;
/// Returned by `snode` when a requested chunk does not exist.
pub use shinkansen::rpc::dispatch::CODE_NOT_FOUND;

pub(crate) const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_MAX_INFLIGHT: usize = 64;
const DEFAULT_MTU: usize = 65_507;
pub(crate) const PLACEMENT_CACHE_CAP: usize = 16_384;
const MAX_CLIENT_SESSIONS: usize = 4096;
const POLL_CLOCK_STRIDE: usize = 128;

#[derive(Debug, Error)]
pub enum SnodeClientError {
    #[error("cnode client error: {0}")]
    Cnode(#[from] CnodeClientError),
    #[error("placement error: {0}")]
    Placement(#[from] PlacementError),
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
    #[error("erasure coding error: {0}")]
    Ec(#[from] EcError),
    #[error("RDMA direct path requires host fallback: {0}")]
    RdmaFallbackRequired(String),
}

const VERSION_MAGIC: &[u8; 4] = b"MZVR";
const VERSION_HEADER_LEN: usize = 16;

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

/// Client for issuing pool-aware data-plane RPCs against `snode` servers.
pub struct SnodeClient {
    cnode: CnodeClient,
    map: ClusterMap,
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
    evict_scratch: Vec<SessionKey>,
    stripe_shards_scratch: Vec<Option<Vec<u8>>>,
    stripe_indices_scratch: Vec<usize>,
    #[cfg(feature = "rdma")]
    rdma_config: Option<RdmaClientConfig>,
    #[cfg(feature = "rdma")]
    rdma_state: Option<rdma::RdmaClientState>,
}

impl SnodeClient {
    #[cfg(test)]
    pub(crate) fn from_map_for_test(anchor: &Anchor, map: ClusterMap) -> Self {
        Self::from_map(anchor, map).expect("cnode client")
    }

    /// Construct a client from a cluster [`Anchor`] and an already-fetched
    /// [`ClusterMap`] without issuing any network requests.
    pub fn from_map(anchor: &Anchor, map: ClusterMap) -> Result<Self, SnodeClientError> {
        let map_epoch = map.map_epoch;
        let cnode = CnodeClient::from_anchor(anchor)?;
        Ok(Self {
            cnode,
            map,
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
            evict_scratch: Vec::new(),
            stripe_shards_scratch: Vec::new(),
            stripe_indices_scratch: Vec::new(),
            #[cfg(feature = "rdma")]
            rdma_config: None,
            #[cfg(feature = "rdma")]
            rdma_state: None,
        })
    }

    /// Construct a client from a cluster [`Anchor`], fetching the initial [`ClusterMap`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let map = cnode.get_map(0)?;
        let map_epoch = map.map_epoch;
        Ok(Self {
            cnode,
            map,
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
            evict_scratch: Vec::new(),
            stripe_shards_scratch: Vec::new(),
            stripe_indices_scratch: Vec::new(),
            #[cfg(feature = "rdma")]
            rdma_config: None,
            #[cfg(feature = "rdma")]
            rdma_state: None,
        })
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

    fn resolve_cached_targets_with_refresh(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
        min_targets: usize,
        refreshed: &mut bool,
    ) -> Result<usize, SnodeClientError> {
        match self.resolve_cached_targets(pool_id, chunk_id, protection, min_targets) {
            Ok(idx) => Ok(idx),
            Err(SnodeClientError::Placement(_)) if !*refreshed => {
                *refreshed = true;
                self.refresh_map()?;
                self.resolve_cached_targets(pool_id, chunk_id, protection, min_targets)
            }
            Err(e) => Err(e),
        }
    }

    fn resolve_cached_targets(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
        required_quorum: usize,
    ) -> Result<usize, SnodeClientError> {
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

        let targets =
            place_chunk_or_degraded(&self.map, pool_id, chunk_id, protection, required_quorum)?;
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
            Ok(idx)
        } else {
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
            Ok(idx)
        }
    }

    fn fanout_call_cached(
        &mut self,
        cache_idx: usize,
        op: u8,
        epoch: u64,
        required_quorum: usize,
    ) -> FanoutResult {
        let payload = std::mem::take(&mut self.payload_scratch);
        let result =
            self.fanout_call_by_cache_idx(cache_idx, op, epoch, &payload, required_quorum);
        self.payload_scratch = payload;
        result
    }

    fn device_geometry_for_addr(&self, addr: SocketAddr) -> Option<(usize, u8)> {
        let target_ip = addr.ip();
        let target_port = addr.port();
        for node in self.map.nodes.values() {
            let node_ip = node
                .addr
                .parse::<IpAddr>()
                .ok()
                .or_else(|| node.addr.parse::<SocketAddr>().ok().map(|s| s.ip()));
            if node_ip != Some(target_ip) {
                continue;
            }
            for dev in node.devices.values() {
                if dev.udp_port == target_port {
                    return Some((dev.shard_count.max(1) as usize, dev.caps.lanes.max(1)));
                }
            }
        }
        None
    }

    fn device_lanes_for_addr(&self, addr: SocketAddr) -> u8 {
        self.device_geometry_for_addr(addr)
            .map(|(_, lanes)| lanes)
            .unwrap_or(1)
    }

    fn lane_for_addr(&self, addr: SocketAddr, pool_id: PoolId, chunk_id: ChunkId) -> u8 {
        let Some(pg_count) = self.map.pools.get(&pool_id).map(|p| p.pg_count) else {
            return 0;
        };
        if pg_count == 0 || !pg_count.is_power_of_two() {
            return 0;
        }
        let Some((shard_count, lanes)) = self.device_geometry_for_addr(addr) else {
            return 0;
        };
        chunk_lane_for(chunk_id, pg_count, shard_count, lanes)
    }

    fn mark_session_referenced(&mut self, addr: &SessionKey) {
        if let Some(&pos) = self.session_ring_index.get(addr) {
            self.session_ring[pos].1 = true;
        }
    }

    fn remove_session(&mut self, addr: &SessionKey) {
        self.sessions.remove(addr);
        if let Some(pos) = self.session_ring_index.remove(addr) {
            self.session_ring.swap_remove(pos);
            if pos < self.session_ring.len() {
                let moved_key = self.session_ring[pos].0;
                self.session_ring_index.insert(moved_key, pos);
            }
            if self.session_ring.is_empty() {
                self.session_clock_hand = 0;
            } else if pos < self.session_clock_hand {
                self.session_clock_hand -= 1;
            } else if self.session_clock_hand >= self.session_ring.len() {
                self.session_clock_hand = 0;
            }
        }
    }

    fn ensure_session(
        &mut self,
        addr: SessionKey,
        protected: &[SessionKey],
    ) -> Result<(), SnodeClientError> {
        if self.sessions.contains_key(&addr) {
            self.mark_session_referenced(&addr);
            return Ok(());
        }
        while self.sessions.len() >= MAX_CLIENT_SESSIONS {
            if clock_evict_session(
                &mut self.sessions,
                &mut self.session_ring,
                &mut self.session_ring_index,
                &mut self.session_clock_hand,
                protected,
            )
            .is_none()
            {
                break;
            }
        }
        let session = open_shared_session(
            &mut self.mux_bearers,
            addr.0,
            addr.1,
            self.port_per_lane,
        )?;
        self.sessions.insert(addr, session);
        if let Some(&pos) = self.session_ring_index.get(&addr) {
            self.session_ring[pos].1 = false;
        } else {
            let pos = self.session_ring.len();
            self.session_ring.push((addr, false));
            self.session_ring_index.insert(addr, pos);
        }
        Ok(())
    }

    fn call_addr(
        &mut self,
        addr: SessionKey,
        op: u8,
        epoch: u64,
        payload: &[u8],
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.ensure_session(addr, &[])?;
        self.mark_session_referenced(&addr);
        let session = self.sessions.get_mut(&addr).expect("session initialized");
        match poll_call(session, op, 0, epoch, payload, self.timeout_ms, true) {
            Ok(body) => Ok(body),
            Err(RpcCallError::Submit(msg)) => Err(SnodeClientError::Submit(msg)),
            Err(RpcCallError::Rpc { code, message }) => Err(SnodeClientError::Rpc { code, message }),
            Err(RpcCallError::Timeout(ms)) => {
                self.remove_session(&addr);
                Err(SnodeClientError::Timeout(ms))
            }
            Err(RpcCallError::Handshake(msg)) => {
                self.remove_session(&addr);
                Err(SnodeClientError::Handshake(msg))
            }
            Err(RpcCallError::UnexpectedReply(kind)) => {
                Err(SnodeClientError::UnexpectedReply(kind))
            }
        }
    }

    fn fanout_call_by_cache_idx(
        &mut self,
        cache_idx: usize,
        op: u8,
        epoch: u64,
        payload: &[u8],
        required_quorum: usize,
    ) -> FanoutResult {
        let mut result = FanoutResult::default();
        if required_quorum == 0 {
            return result;
        }

        let mut slots = std::mem::take(&mut self.fanout_slots);
        let mut unique_addrs = std::mem::take(&mut self.fanout_addrs);
        unique_addrs.clear();

        let mut slot_count = 0usize;
        let cached_len = self.placement_cache[cache_idx].1.len();
        for i in 0..cached_len {
            let addr = self.placement_cache[cache_idx].1[i];
            if let Err(e) = self.ensure_session(addr, &unique_addrs) {
                result.last_error = e.to_string();
                result.degraded = true;
                continue;
            }
            if !unique_addrs.contains(&addr) {
                unique_addrs.push(addr);
            }
            if slot_count < slots.len() {
                let slot = &mut slots[slot_count];
                slot.addr = addr;
                slot.state = SlotState::NeedSubmit;
                slot.stream_buf.clear();
            } else {
                slots.push(FanoutSlot {
                    addr,
                    state: SlotState::NeedSubmit,
                    stream_buf: Vec::new(),
                });
            }
            slot_count += 1;
        }

        let active_slots = &mut slots[..slot_count];
        let mut remaining = slot_count;
        if remaining < required_quorum {
            self.fanout_slots = slots;
            self.fanout_addrs = unique_addrs;
            return result;
        }

        let is_stream = payload.len() > 8192;
        let deadline_ms = now_ms().saturating_add(self.timeout_ms);
        let mut now = now_ms();
        let mut backoff = PollBackoff::new();
        let mut clock_tick: usize = 0;
        let mut evict_addrs: Vec<SessionKey> = Vec::new();

        loop {
            if clock_tick == 0 {
                now = now_ms();
            }
            clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);

            for slot in active_slots.iter_mut() {
                if slot.state != SlotState::NeedSubmit {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&slot.addr) else {
                    slot.state = SlotState::Done;
                    remaining = remaining.saturating_sub(1);
                    result.degraded = true;
                    continue;
                };
                if let Some(&pos) = self.session_ring_index.get(&slot.addr) {
                    self.session_ring[pos].1 = true;
                }
                let res = if is_stream {
                    session.submit_stream_idempotent(
                        op,
                        0,
                        epoch,
                        payload,
                        self.timeout_ms,
                        now,
                        true,
                    )
                } else {
                    session.submit_small(op, 0, epoch, payload, self.timeout_ms, now, true)
                };
                match res {
                    Ok(id) => slot.state = SlotState::InFlight(id),
                    Err(shinkansen::client::session::SubmitError::Handshake)
                    | Err(shinkansen::client::session::SubmitError::NoCredit) => {}
                    Err(e) => {
                        result.last_error = SnodeClientError::Submit(format!("{e:?}")).to_string();
                        result.degraded = true;
                        slot.state = SlotState::Done;
                        remaining = remaining.saturating_sub(1);
                    }
                }
            }

            evict_addrs.clear();
            for &addr in &unique_addrs {
                let has_active = active_slots
                    .iter()
                    .any(|s| s.addr == addr && s.state != SlotState::Done);
                if !has_active {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&addr) else {
                    continue;
                };
                for event in session.poll(now) {
                    match event {
                        Event::HandshakeFailed { reason } => {
                            let err = SnodeClientError::Handshake(format!("{reason:?}"));
                            result.last_error = err.to_string();
                            result.degraded = true;
                            for slot in active_slots.iter_mut() {
                                if slot.addr == addr && slot.state != SlotState::Done {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                }
                            }
                            if !evict_addrs.contains(&addr) {
                                evict_addrs.push(addr);
                            }
                        }
                        Event::Completed { request_id, reply } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                match reply {
                                    Reply::Ok { body } => {
                                        result.replies.push((addr, body.to_vec()));
                                    }
                                    Reply::Err { code, message } => {
                                        result.record_rpc_error(code, message);
                                    }
                                    Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                        result.degraded = true;
                                        result.last_error =
                                            SnodeClientError::UnexpectedReply("chunk").to_string();
                                    }
                                }
                            }
                        }
                        Event::StreamChunk {
                            request_id, reply, ..
                        } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                match reply {
                                    Reply::Ok { body } | Reply::Chunk { body } => {
                                        slot.stream_buf.extend_from_slice(&body);
                                    }
                                    Reply::Err { code, message }
                                    | Reply::ChunkErr { code, message } => {
                                        slot.state = SlotState::Done;
                                        remaining = remaining.saturating_sub(1);
                                        result.record_rpc_error(code, message);
                                    }
                                }
                            }
                        }
                        Event::StreamCompleted { request_id, .. } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                let body = std::mem::take(&mut slot.stream_buf);
                                result.replies.push((addr, body));
                            }
                        }
                        Event::TimedOut { request_id, .. }
                            if active_slots.iter().any(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) =>
                        {
                            result.degraded = true;
                            result.last_error =
                                SnodeClientError::Timeout(self.timeout_ms).to_string();
                            for slot in active_slots.iter_mut() {
                                if slot.addr == addr && slot.state != SlotState::Done {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                }
                            }
                            if !evict_addrs.contains(&addr) {
                                evict_addrs.push(addr);
                            }
                        }
                        _ => {}
                    }
                }
            }
            for addr in evict_addrs.drain(..) {
                self.remove_session(&addr);
            }

            if result.replies.len() >= required_quorum {
                self.fanout_slots = slots;
                self.fanout_addrs = unique_addrs;
                return result;
            }
            if result.replies.len() + remaining < required_quorum {
                self.fanout_slots = slots;
                self.fanout_addrs = unique_addrs;
                return result;
            }
            if now >= deadline_ms {
                for slot in active_slots.iter() {
                    if slot.state != SlotState::Done {
                        self.remove_session(&slot.addr);
                    }
                }
                result.degraded = true;
                if result.last_error.is_empty() {
                    result.last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                }
                self.fanout_slots = slots;
                self.fanout_addrs = unique_addrs;
                return result;
            }

            if backoff.wait() {
                clock_tick = 0;
            }
        }
    }

    fn fanout_put_shards(
        &mut self,
        addrs: &[SessionKey],
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
        shards: &[Vec<u8>],
    ) -> (usize, bool, String) {
        let count = addrs.len().min(shards.len());
        if count == 0 {
            return (0, false, String::new());
        }
        let mut acked = 0usize;
        let mut stale = false;
        let mut last_error = String::new();

        let mut slots = std::mem::take(&mut self.fanout_slots);
        let mut unique_addrs = std::mem::take(&mut self.fanout_addrs);
        unique_addrs.clear();
        let mut payloads = std::mem::take(&mut self.fanout_payloads);
        let mut payload_count = 0usize;
        let mut slot_count = 0usize;

        for i in 0..count {
            let addr = addrs[i];
            #[cfg(feature = "rdma")]
            if let Some(res) =
                self.try_rdma_put_from_slice(addr, pool_id, chunk_id, epoch, &shards[i])
            {
                match res {
                    Ok(()) => acked += 1,
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(e) => last_error = e.to_string(),
                }
                continue;
            }
            if let Err(e) = self.ensure_session(addr, &unique_addrs) {
                last_error = e.to_string();
                continue;
            }
            if !unique_addrs.contains(&addr) {
                unique_addrs.push(addr);
            }
            if payload_count < payloads.len() {
                payloads[payload_count].clear();
                write_put_payload(&mut payloads[payload_count], pool_id, chunk_id, &shards[i]);
            } else {
                let mut payload = Vec::new();
                write_put_payload(&mut payload, pool_id, chunk_id, &shards[i]);
                payloads.push(payload);
            }
            payload_count += 1;
            if slot_count < slots.len() {
                let slot = &mut slots[slot_count];
                slot.addr = addr;
                slot.state = SlotState::NeedSubmit;
                slot.stream_buf.clear();
            } else {
                slots.push(FanoutSlot {
                    addr,
                    state: SlotState::NeedSubmit,
                    stream_buf: Vec::new(),
                });
            }
            slot_count += 1;
        }

        if slot_count == 0 {
            self.fanout_slots = slots;
            self.fanout_addrs = unique_addrs;
            self.fanout_payloads = payloads;
            return (acked, stale, last_error);
        }

        let active_slots = &mut slots[..slot_count];
        let mut remaining = slot_count;
        let deadline_ms = now_ms().saturating_add(self.timeout_ms);
        let mut now = now_ms();
        let mut backoff = PollBackoff::new();
        let mut clock_tick: usize = 0;
        let mut evict_addrs = std::mem::take(&mut self.evict_scratch);
        evict_addrs.clear();

        loop {
            if clock_tick == 0 {
                now = now_ms();
            }
            clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);

            for (idx, slot) in active_slots.iter_mut().enumerate() {
                if slot.state != SlotState::NeedSubmit {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&slot.addr) else {
                    slot.state = SlotState::Done;
                    remaining = remaining.saturating_sub(1);
                    continue;
                };
                if let Some(&pos) = self.session_ring_index.get(&slot.addr) {
                    self.session_ring[pos].1 = true;
                }
                let payload = &payloads[idx];
                let res = if payload.len() > 8192 {
                    session.submit_stream_idempotent(
                        OP_POOL_PUT,
                        0,
                        epoch,
                        payload,
                        self.timeout_ms,
                        now,
                        true,
                    )
                } else {
                    session.submit_small(
                        OP_POOL_PUT,
                        0,
                        epoch,
                        payload,
                        self.timeout_ms,
                        now,
                        true,
                    )
                };
                match res {
                    Ok(id) => slot.state = SlotState::InFlight(id),
                    Err(shinkansen::client::session::SubmitError::Handshake)
                    | Err(shinkansen::client::session::SubmitError::NoCredit) => {}
                    Err(e) => {
                        last_error = SnodeClientError::Submit(format!("{e:?}")).to_string();
                        slot.state = SlotState::Done;
                        remaining = remaining.saturating_sub(1);
                    }
                }
            }

            evict_addrs.clear();
            for &addr in &unique_addrs {
                if !active_slots
                    .iter()
                    .any(|s| s.addr == addr && s.state != SlotState::Done)
                {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&addr) else {
                    continue;
                };
                for event in session.poll(now) {
                    match event {
                        Event::HandshakeFailed { reason } => {
                            last_error =
                                SnodeClientError::Handshake(format!("{reason:?}")).to_string();
                            for slot in active_slots.iter_mut() {
                                if slot.addr == addr && slot.state != SlotState::Done {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                }
                            }
                            if !evict_addrs.contains(&addr) {
                                evict_addrs.push(addr);
                            }
                        }
                        Event::Completed { request_id, reply } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                match reply {
                                    Reply::Ok { .. } => acked += 1,
                                    Reply::Err { code, message } => {
                                        if code == CODE_STALE_EPOCH {
                                            stale = true;
                                            last_error = format!("stale epoch (code={code:#x})");
                                        } else {
                                            last_error =
                                                SnodeClientError::Rpc { code, message }.to_string();
                                        }
                                    }
                                    Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                        last_error =
                                            SnodeClientError::UnexpectedReply("chunk").to_string();
                                    }
                                }
                            }
                        }
                        Event::StreamChunk {
                            request_id, reply, ..
                        } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                if let Reply::Err { code, message }
                                | Reply::ChunkErr { code, message } = reply
                                {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                    if code == CODE_STALE_EPOCH {
                                        stale = true;
                                        last_error = format!("stale epoch (code={code:#x})");
                                    } else {
                                        last_error =
                                            SnodeClientError::Rpc { code, message }.to_string();
                                    }
                                }
                            }
                        }
                        Event::StreamCompleted { request_id, .. } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                acked += 1;
                            }
                        }
                        Event::TimedOut { request_id, .. }
                            if active_slots.iter().any(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) =>
                        {
                            last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                            for slot in active_slots.iter_mut() {
                                if slot.addr == addr && slot.state != SlotState::Done {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                }
                            }
                            if !evict_addrs.contains(&addr) {
                                evict_addrs.push(addr);
                            }
                        }
                        _ => {}
                    }
                }
            }
            for addr in evict_addrs.drain(..) {
                self.remove_session(&addr);
            }

            if remaining == 0 || now >= deadline_ms {
                if now >= deadline_ms {
                    for slot in active_slots.iter() {
                        if slot.state != SlotState::Done {
                            self.remove_session(&slot.addr);
                        }
                    }
                    if last_error.is_empty() {
                        last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                    }
                }
                self.fanout_slots = slots;
                self.fanout_addrs = unique_addrs;
                self.fanout_payloads = payloads;
                self.evict_scratch = evict_addrs;
                return (acked, stale, last_error);
            }

            if backoff.wait() {
                clock_tick = 0;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(not(feature = "rdma"), allow(unused_variables))]
    fn fanout_get_shards(
        &mut self,
        addrs: &[SessionKey],
        slot_indices: &[usize],
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
        key_payload: &[u8; 20],
        k: u8,
        m: u8,
        total: usize,
        early_stop_count: usize,
        shards: &mut [Option<Vec<u8>>],
        stale: &mut bool,
        last_error: &mut String,
    ) {
        let mut have = shards.iter().filter(|s| s.is_some()).count();
        if have >= early_stop_count || slot_indices.is_empty() {
            return;
        }

        let mut slots = std::mem::take(&mut self.fanout_slots);
        let mut unique_addrs = std::mem::take(&mut self.fanout_addrs);
        unique_addrs.clear();
        let mut slot_count = 0usize;

        for &slot_idx in slot_indices {
            if have >= early_stop_count {
                break;
            }
            if slot_idx >= addrs.len() {
                continue;
            }
            let addr = addrs[slot_idx];
            #[cfg(feature = "rdma")]
            if let Some(res) = self.try_rdma_get_to_vec(addr, pool_id, chunk_id, epoch) {
                match res {
                    Ok(body) => match parse_shard_header(&body) {
                        Ok(hdr)
                            if hdr.k == k && hdr.m == m && (hdr.shard_idx as usize) < total =>
                        {
                            let idx = hdr.shard_idx as usize;
                            if shards[idx].is_none() {
                                shards[idx] = Some(body);
                                have += 1;
                            }
                        }
                        Ok(hdr) => {
                            *last_error = format!(
                                "unexpected shard geometry ({},{}) idx={}",
                                hdr.k, hdr.m, hdr.shard_idx
                            );
                        }
                        Err(e) => *last_error = e.to_string(),
                    },
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        *stale = true;
                        *last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(e) => *last_error = e.to_string(),
                }
                continue;
            }
            if let Err(e) = self.ensure_session(addr, &unique_addrs) {
                *last_error = e.to_string();
                continue;
            }
            if !unique_addrs.contains(&addr) {
                unique_addrs.push(addr);
            }
            if slot_count < slots.len() {
                let slot = &mut slots[slot_count];
                slot.addr = addr;
                slot.state = SlotState::NeedSubmit;
                slot.stream_buf.clear();
            } else {
                slots.push(FanoutSlot {
                    addr,
                    state: SlotState::NeedSubmit,
                    stream_buf: Vec::new(),
                });
            }
            slot_count += 1;
        }

        if slot_count == 0 || have >= early_stop_count {
            self.fanout_slots = slots;
            self.fanout_addrs = unique_addrs;
            return;
        }

        let active_slots = &mut slots[..slot_count];
        let mut remaining = slot_count;
        let deadline_ms = now_ms().saturating_add(self.timeout_ms);
        let mut now = now_ms();
        let mut backoff = PollBackoff::new();
        let mut clock_tick: usize = 0;
        let mut evict_addrs = std::mem::take(&mut self.evict_scratch);
        evict_addrs.clear();

        let record_body = |body: Vec<u8>,
                               shards: &mut [Option<Vec<u8>>],
                               have: &mut usize,
                               last_error: &mut String| {
            match parse_shard_header(&body) {
                Ok(hdr) if hdr.k == k && hdr.m == m && (hdr.shard_idx as usize) < total => {
                    let idx = hdr.shard_idx as usize;
                    if shards[idx].is_none() {
                        shards[idx] = Some(body);
                        *have += 1;
                    }
                }
                Ok(hdr) => {
                    *last_error = format!(
                        "unexpected shard geometry ({},{}) idx={}",
                        hdr.k, hdr.m, hdr.shard_idx
                    );
                }
                Err(e) => *last_error = e.to_string(),
            }
        };

        loop {
            if clock_tick == 0 {
                now = now_ms();
            }
            clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);

            for slot in active_slots.iter_mut() {
                if slot.state != SlotState::NeedSubmit {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&slot.addr) else {
                    slot.state = SlotState::Done;
                    remaining = remaining.saturating_sub(1);
                    continue;
                };
                if let Some(&pos) = self.session_ring_index.get(&slot.addr) {
                    self.session_ring[pos].1 = true;
                }
                match session.submit_small(
                    OP_POOL_GET,
                    0,
                    epoch,
                    key_payload,
                    self.timeout_ms,
                    now,
                    true,
                ) {
                    Ok(id) => slot.state = SlotState::InFlight(id),
                    Err(shinkansen::client::session::SubmitError::Handshake)
                    | Err(shinkansen::client::session::SubmitError::NoCredit) => {}
                    Err(e) => {
                        *last_error = SnodeClientError::Submit(format!("{e:?}")).to_string();
                        slot.state = SlotState::Done;
                        remaining = remaining.saturating_sub(1);
                    }
                }
            }

            evict_addrs.clear();
            for &addr in &unique_addrs {
                if !active_slots
                    .iter()
                    .any(|s| s.addr == addr && s.state != SlotState::Done)
                {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&addr) else {
                    continue;
                };
                for event in session.poll(now) {
                    match event {
                        Event::HandshakeFailed { reason } => {
                            *last_error =
                                SnodeClientError::Handshake(format!("{reason:?}")).to_string();
                            for slot in active_slots.iter_mut() {
                                if slot.addr == addr && slot.state != SlotState::Done {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                }
                            }
                            if !evict_addrs.contains(&addr) {
                                evict_addrs.push(addr);
                            }
                        }
                        Event::Completed { request_id, reply } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                match reply {
                                    Reply::Ok { body } => {
                                        record_body(body.to_vec(), shards, &mut have, last_error);
                                    }
                                    Reply::Err { code, message } => {
                                        if code == CODE_STALE_EPOCH {
                                            *stale = true;
                                            *last_error = format!("stale epoch (code={code:#x})");
                                        } else {
                                            *last_error =
                                                SnodeClientError::Rpc { code, message }.to_string();
                                        }
                                    }
                                    Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                        *last_error =
                                            SnodeClientError::UnexpectedReply("chunk").to_string();
                                    }
                                }
                            }
                        }
                        Event::StreamChunk {
                            request_id, reply, ..
                        } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                match reply {
                                    Reply::Ok { body } | Reply::Chunk { body } => {
                                        slot.stream_buf.extend_from_slice(&body);
                                    }
                                    Reply::Err { code, message }
                                    | Reply::ChunkErr { code, message } => {
                                        slot.state = SlotState::Done;
                                        remaining = remaining.saturating_sub(1);
                                        if code == CODE_STALE_EPOCH {
                                            *stale = true;
                                            *last_error = format!("stale epoch (code={code:#x})");
                                        } else {
                                            *last_error =
                                                SnodeClientError::Rpc { code, message }.to_string();
                                        }
                                    }
                                }
                            }
                        }
                        Event::StreamCompleted { request_id, .. } => {
                            if let Some(slot) = active_slots.iter_mut().find(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                let body = std::mem::take(&mut slot.stream_buf);
                                record_body(body, shards, &mut have, last_error);
                            }
                        }
                        Event::TimedOut { request_id, .. }
                            if active_slots.iter().any(|s| {
                                s.addr == addr && s.state == SlotState::InFlight(request_id)
                            }) =>
                        {
                            *last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                            for slot in active_slots.iter_mut() {
                                if slot.addr == addr && slot.state != SlotState::Done {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                }
                            }
                            if !evict_addrs.contains(&addr) {
                                evict_addrs.push(addr);
                            }
                        }
                        _ => {}
                    }
                }
            }
            for addr in evict_addrs.drain(..) {
                self.remove_session(&addr);
            }

            if have >= early_stop_count || remaining == 0 || now >= deadline_ms {
                if now >= deadline_ms {
                    for slot in active_slots.iter() {
                        if slot.state != SlotState::Done {
                            self.remove_session(&slot.addr);
                        }
                    }
                    if last_error.is_empty() {
                        *last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                    }
                }
                self.fanout_slots = slots;
                self.fanout_addrs = unique_addrs;
                self.evict_scratch = evict_addrs;
                return;
            }

            if backoff.wait() {
                clock_tick = 0;
            }
        }
    }
}

/// CLOCK second-chance eviction over a session table and ring.
fn clock_evict_session<V>(
    sessions: &mut HashMap<SessionKey, V>,
    session_ring: &mut Vec<(SessionKey, bool)>,
    session_ring_index: &mut HashMap<SessionKey, usize>,
    session_clock_hand: &mut usize,
    protected: &[SessionKey],
) -> Option<SessionKey> {
    let len = session_ring.len();
    if len == 0 {
        return None;
    }
    let mut visited = 0usize;
    let mut evicted_pos = None;
    while visited < 2 * len {
        let pos = *session_clock_hand % session_ring.len();
        let (key, referenced) = session_ring[pos];
        *session_clock_hand = (pos + 1) % session_ring.len();
        visited += 1;

        if protected.contains(&key) {
            continue;
        }
        if !sessions.contains_key(&key) {
            evicted_pos = Some(pos);
            break;
        }
        if referenced {
            session_ring[pos].1 = false;
        } else {
            evicted_pos = Some(pos);
            break;
        }
    }
    let pos = evicted_pos?;
    let (key, _) = session_ring.swap_remove(pos);
    session_ring_index.remove(&key);
    if pos < session_ring.len() {
        let moved_key = session_ring[pos].0;
        session_ring_index.insert(moved_key, pos);
    }
    if session_ring.is_empty() {
        *session_clock_hand = 0;
    } else if pos < *session_clock_hand {
        *session_clock_hand -= 1;
    } else if *session_clock_hand >= session_ring.len() {
        *session_clock_hand = 0;
    }
    sessions.remove(&key);
    Some(key)
}

#[derive(Default)]
struct FanoutResult {
    replies: Vec<(SessionKey, Vec<u8>)>,
    stale: bool,
    degraded: bool,
    last_error: String,
    last_status_code: Option<u16>,
    priority_rpc_error: Option<(u16, String)>,
}

impl FanoutResult {
    fn record_rpc_error(&mut self, code: u16, message: String) {
        self.degraded = true;
        self.last_status_code = Some(code);
        if code == CODE_STALE_EPOCH {
            self.stale = true;
            self.last_error = format!("stale epoch (code={code:#x})");
            return;
        }
        if matches!(code, CODE_SEALED | CODE_OFFSET_MISMATCH) {
            self.priority_rpc_error = Some((code, message.clone()));
        }
        self.last_error = SnodeClientError::Rpc { code, message }.to_string();
    }
}

struct PipelinedOpState {
    acked: usize,
    remaining: usize,
    max_len: u64,
    stale: bool,
    last_error: String,
    last_status_code: Option<u16>,
    priority_rpc_error: Option<(u16, String)>,
    payload: Vec<u8>,
}

impl PipelinedOpState {
    fn record_rpc_error(&mut self, code: u16, message: String) {
        self.last_status_code = Some(code);
        if code == CODE_STALE_EPOCH {
            self.stale = true;
            self.last_error = format!("stale epoch (code={code:#x})");
            return;
        }
        if matches!(code, CODE_SEALED | CODE_OFFSET_MISMATCH) {
            self.priority_rpc_error = Some((code, message.clone()));
        }
        self.last_error = SnodeClientError::Rpc { code, message }.to_string();
    }
}

struct PipelinedSlot {
    op_idx: usize,
    addr: SessionKey,
    state: SlotState,
    stream_buf: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotState {
    NeedSubmit,
    InFlight(u64),
    Done,
}

struct FanoutSlot {
    addr: SessionKey,
    state: SlotState,
    stream_buf: Vec<u8>,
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
        ProtectionSpec::Ec { k, .. } => k as usize,
        ProtectionSpec::UniformLrc { k, .. } => k as usize,
    }
}

pub(crate) fn read_quorum(protection: &ProtectionSpec) -> usize {
    match *protection {
        ProtectionSpec::Replicate { n, w } => (n.saturating_sub(w)).saturating_add(1) as usize,
        ProtectionSpec::Ec { k, .. } => k as usize,
        ProtectionSpec::UniformLrc { k, .. } => k as usize,
    }
}

pub(crate) fn place_chunk_or_degraded(
    map: &ClusterMap,
    pool_id: PoolId,
    chunk_id: ChunkId,
    protection: &ProtectionSpec,
    required_quorum: usize,
) -> Result<Vec<PlacementTarget>, PlacementError> {
    match place_chunk(map, pool_id, chunk_id, protection) {
        Ok(targets) => Ok(targets),
        Err(PlacementError::InsufficientDrives { got, .. }) if got >= required_quorum => {
            let pool = map
                .pools
                .get(&pool_id)
                .ok_or(PlacementError::UnknownPool(pool_id))?;
            let pg_id = chunk_pg(chunk_id, pool.pg_count);
            let mut targets = rank_drives(map, pool_id, pg_id)?;
            targets.truncate(got);
            Ok(targets)
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
fn encode_versioned_data(epoch: u64, seq: u32, data: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(VERSION_HEADER_LEN + data.len());
    buf.extend_from_slice(VERSION_MAGIC);
    buf.extend_from_slice(&epoch.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(data);
    buf
}

pub(crate) fn decode_versioned_offset(raw: &[u8]) -> ((u64, u32), usize) {
    if raw.len() >= VERSION_HEADER_LEN && &raw[..4] == VERSION_MAGIC {
        let epoch = u64::from_le_bytes(raw[4..12].try_into().expect("8 bytes"));
        let seq = u32::from_le_bytes(raw[12..16].try_into().expect("4 bytes"));
        ((epoch, seq), VERSION_HEADER_LEN)
    } else {
        ((0, 0), 0)
    }
}

pub(crate) fn decode_versioned_data(raw: &[u8]) -> ((u64, u32), &[u8]) {
    let (ver, offset) = decode_versioned_offset(raw);
    (ver, &raw[offset..])
}

pub(crate) fn select_highest_version(
    reads: Vec<((u64, u32), Vec<u8>)>,
) -> Option<((u64, u32), Vec<u8>)> {
    reads
        .into_iter()
        .max_by_key(|((epoch, seq), data)| (*epoch, *seq, data.len()))
}

pub(crate) fn write_key_payload(buf: &mut Vec<u8>, pool_id: PoolId, chunk_id: ChunkId) {
    buf.clear();
    buf.reserve(20);
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
}

pub(crate) fn write_versioned_put_payload(
    buf: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    epoch: u64,
    seq: u32,
    data: &[u8],
) {
    buf.clear();
    buf.reserve(20 + VERSION_HEADER_LEN + data.len());
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(VERSION_MAGIC);
    buf.extend_from_slice(&epoch.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(data);
}

pub(crate) fn write_append_payload(
    buf: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    data: &[u8],
) {
    buf.clear();
    buf.reserve(28 + data.len());
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(&offset.to_le_bytes());
    buf.extend_from_slice(data);
}

pub(crate) fn write_get_range_payload(
    buf: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    len: u32,
) {
    buf.clear();
    buf.reserve(32);
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(&offset.to_le_bytes());
    buf.extend_from_slice(&len.to_le_bytes());
}

pub(crate) fn encode_key_payload(pool_id: PoolId, chunk_id: ChunkId) -> [u8; 20] {
    let mut buf = [0u8; 20];
    buf[..4].copy_from_slice(&pool_id.to_le_bytes());
    buf[4..20].copy_from_slice(&chunk_id.to_le_bytes());
    buf
}

pub(crate) fn write_put_payload(
    buf: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    data: &[u8],
) {
    buf.clear();
    buf.reserve(20 + data.len());
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(data);
}

pub(crate) fn encode_put_payload(pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(20 + data.len());
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(data);
    buf
}

#[cfg(test)]
fn encode_append_payload(pool_id: PoolId, chunk_id: ChunkId, offset: u64, data: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(28 + data.len());
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(&offset.to_le_bytes());
    buf.extend_from_slice(data);
    buf
}

#[cfg(test)]
fn encode_get_range_payload(pool_id: PoolId, chunk_id: ChunkId, offset: u64, len: u32) -> [u8; 32] {
    let mut buf = [0u8; 32];
    buf[0..4].copy_from_slice(&pool_id.to_le_bytes());
    buf[4..20].copy_from_slice(&chunk_id.to_le_bytes());
    buf[20..28].copy_from_slice(&offset.to_le_bytes());
    buf[28..32].copy_from_slice(&len.to_le_bytes());
    buf
}

pub(crate) fn decode_u64_reply(body: &[u8]) -> Result<u64, SnodeClientError> {
    if body.len() != 8 {
        return Err(SnodeClientError::MalformedResponse(
            "expected 8-byte u64 LE reply",
        ));
    }
    Ok(u64::from_le_bytes(body.try_into().expect("8 bytes")))
}

fn decode_list_response(body: &[u8]) -> Result<Vec<ChunkId>, SnodeClientError> {
    if body.len() < 4 {
        return Err(SnodeClientError::MalformedResponse(
            "list response shorter than 4-byte count",
        ));
    }
    let count = u32::from_le_bytes([body[0], body[1], body[2], body[3]]) as usize;
    let expected = 4usize
        .checked_add(count.saturating_mul(16))
        .ok_or(SnodeClientError::MalformedResponse("list count overflow"))?;
    if body.len() < expected {
        return Err(SnodeClientError::MalformedResponse(
            "list response truncated",
        ));
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let start = 4 + i * 16;
        let bytes: [u8; 16] = body[start..start + 16]
            .try_into()
            .expect("slice length is 16");
        out.push(ChunkId::from_le_bytes(bytes));
    }
    Ok(out)
}

pub(crate) fn resolve_target_addr(target: &PlacementTarget) -> Result<SocketAddr, SnodeClientError> {
    if let Ok(ip) = target.addr.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, target.udp_port));
    }
    if let Ok(mut sock) = target.addr.parse::<SocketAddr>() {
        sock.set_port(target.udp_port);
        return Ok(sock);
    }
    Err(SnodeClientError::InvalidAddr {
        addr: target.addr.clone(),
        port: target.udp_port,
        message: "expected IP address or socket address".to_string(),
    })
}

#[inline]
fn chunk_lane_for(chunk_id: ChunkId, pg_count: u64, shard_count: usize, lanes: u8) -> u8 {
    let lanes = lanes.max(1) as usize;
    if lanes <= 1 {
        return 0;
    }
    let shard_count = shard_count.max(1);
    (chunk_shard(chunk_id, pg_count, shard_count) % lanes) as u8
}

pub(crate) fn target_lane(
    map: &ClusterMap,
    pool_id: PoolId,
    chunk_id: ChunkId,
    target: &PlacementTarget,
) -> u8 {
    let Some(pool) = map.pools.get(&pool_id) else {
        return target.lane;
    };
    let pg_count = pool.pg_count;
    if pg_count == 0 || !pg_count.is_power_of_two() {
        return target.lane;
    }
    let Some(dev) = map
        .nodes
        .get(&target.node_id)
        .and_then(|n| n.devices.get(&target.device_id))
    else {
        return target.lane;
    };
    chunk_lane_for(chunk_id, pg_count, dev.shard_count as usize, dev.caps.lanes)
}

fn merge_list_chunks(merged: &mut Vec<ChunkId>, limit: u32) {
    merged.sort_unstable();
    merged.dedup();
    merged.truncate(limit as usize);
}

#[inline]
fn route_session_addr(base: SocketAddr, lane_id: u8, port_per_lane: bool) -> SocketAddr {
    if port_per_lane && lane_id > 0 {
        SocketAddr::new(base.ip(), base.port().saturating_add(lane_id as u16))
    } else {
        base
    }
}

pub(crate) fn open_shared_session(
    mux_bearers: &mut HashMap<SocketAddr, MuxBearer<BatchIoUring>>,
    target: SocketAddr,
    lane_id: u8,
    port_per_lane: bool,
) -> Result<Session<MuxBearer<BatchIoUring>>, SnodeClientError> {
    open_shared_session_on_ring(mux_bearers, target, lane_id, port_per_lane, None)
}

pub(crate) fn open_shared_session_on_ring(
    mux_bearers: &mut HashMap<SocketAddr, MuxBearer<BatchIoUring>>,
    target: SocketAddr,
    lane_id: u8,
    port_per_lane: bool,
    shared_ring: Option<&std::sync::Arc<laneio::Ring>>,
) -> Result<Session<MuxBearer<BatchIoUring>>, SnodeClientError> {
    let dest = route_session_addr(target, lane_id, port_per_lane);
    let bind_addr = morze_client_core::bind_addr_for(dest);
    let mux = match mux_bearers.entry(bind_addr) {
        std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
        std::collections::hash_map::Entry::Vacant(e) => {
            let bearer = match shared_ring {
                Some(ring) => bind_mux_bearer_on_ring(dest, 65_507, std::sync::Arc::clone(ring)),
                None => bind_mux_bearer(dest, 65_507),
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
    Ok(open_mux_session(
        mux,
        dest,
        DEFAULT_MAX_INFLIGHT,
        DEFAULT_MTU,
        lane,
    ))
}

#[cfg_attr(not(feature = "rdma"), allow(dead_code))]
pub(crate) fn open_session(
    target: SocketAddr,
    lane_id: u8,
    port_per_lane: bool,
) -> Result<Session<MuxBearer<BatchIoUring>>, SnodeClientError> {
    let dest = route_session_addr(target, lane_id, port_per_lane);
    let bind_addr = morze_client_core::bind_addr_for(dest);
    let mux = bind_mux_bearer(dest, 65_507).map_err(|source| SnodeClientError::Bind {
        addr: bind_addr,
        source,
    })?;
    let lane = if port_per_lane {
        None
    } else {
        Some(lane_id as usize)
    };
    Ok(open_mux_session(
        &mux,
        dest,
        DEFAULT_MAX_INFLIGHT,
        DEFAULT_MTU,
        lane,
    ))
}

pub(crate) fn initial_write_seq() -> u32 {
    let seed = (now_ms() & 0xFFFF_FFFF) as u32;
    if seed == 0 { 1 } else { seed }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn next_pool_list_cursor(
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

fn select_range_probe_winners(
    probe_replies: &[(SessionKey, Vec<u8>)],
) -> Option<(usize, Vec<SessionKey>)> {
    let mut best: Option<((u64, u32), usize, usize)> = None;
    let mut winners = Vec::new();
    for (addr, body) in probe_replies {
        let (ver, hdr_len) = decode_versioned_offset(body);
        let data_len = body.len().saturating_sub(hdr_len);
        let candidate = (ver, data_len, hdr_len);
        match best {
            None => {
                best = Some((ver, hdr_len, data_len));
                winners.clear();
                winners.push(*addr);
            }
            Some((bv, bh, bd)) => {
                let cur = (bv, bd, bh);
                if candidate > cur {
                    best = Some((ver, hdr_len, data_len));
                    winners.clear();
                    winners.push(*addr);
                } else if ver == bv && hdr_len == bh {
                    winners.push(*addr);
                }
            }
        }
    }
    best.map(|(_, hdr_len, _)| (hdr_len, winners))
}

fn select_phase2_range_body(
    replies: Vec<(SessionKey, Vec<u8>)>,
    winners: &[SessionKey],
) -> Option<Vec<u8>> {
    let mut best_winner: Option<Vec<u8>> = None;
    let mut best_fallback: Option<Vec<u8>> = None;
    for (addr, body) in replies {
        let dst = if winners.contains(&addr) {
            &mut best_winner
        } else {
            &mut best_fallback
        };
        let replace = dst
            .as_ref()
            .map(|cur| body.len() > cur.len())
            .unwrap_or(true);
        if replace {
            *dst = Some(body);
        }
    }
    best_winner.or(best_fallback)
}
