//! Client library for communicating with `snode` storage nodes using `cnode` placement.

pub mod async_client;
pub use async_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome,
};
pub mod fiber_client;
pub use fiber_client::{
    snode_append, snode_delete, snode_get, snode_get_range, snode_put, snode_seal, SnodeFiberOp,
    SnodeFiberReactor,
};

#[cfg(feature = "rdma")]
pub mod rdma;
#[cfg(feature = "rdma")]
pub use rdma::{RdmaClientConfig, RdmaClientState, RemoteMrSlice};

use std::collections::{BTreeSet, HashMap};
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
use morze_ec::{
    decode_stripe, encode_stripe, parse_shard_header, reconstruct_missing_shards,
    reconstruct_ulrc_local_shard, reconstruct_ulrc_local_strip, stripe_range_shard_spans, EcCodec,
    EcError, RsCodec, UniformCauchyLrcCodec, MZEC_HEADER_LEN,
};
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
    ///
    /// When `false` (default), all lanes share `base_port` and `HELLO` steers
    /// via `session_id` cBPF (`SO_REUSEPORT`).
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

    /// Resolve target `SocketAddr`s for `(pool_id, chunk_id, protection)` using the
    /// PG-keyed placement cache, returning the entry index inside `self.placement_cache`.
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
            // CLOCK second-chance replacement: clear referenced bits until
            // finding the first unreferenced slot to evict.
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
        let result = self.fanout_call_by_cache_idx(cache_idx, op, epoch, &payload, required_quorum);
        self.payload_scratch = payload;
        result
    }

    /// Replicated PUT routed via `cnode::place_chunk`.
    ///
    /// Sends `OP_POOL_PUT` carrying `epoch = self.map.map_epoch` to all `n` targets,
    /// succeeding once `w` acknowledge. Automatically refreshes the [`ClusterMap`]
    /// once on [`CODE_STALE_EPOCH`] and retries.
    pub fn put_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        self.write_seq = self.write_seq.wrapping_add(1);
        let seq = self.write_seq;
        let need = write_quorum(protection);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(pool_id, chunk_id, protection, need, &mut refreshed)?;
            let epoch = self.map.map_epoch;
            write_versioned_put_payload(
                &mut self.payload_scratch,
                pool_id,
                chunk_id,
                epoch,
                seq,
                data,
            );
            let result = self.fanout_call_cached(cache_idx, OP_POOL_PUT, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                return Ok(acked);
            }
            if result.stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Replicated raw append routed via `cnode::place_chunk`, also reporting whether
    /// any replica errored, mismatched, timed out, or was missing from placement before
    /// quorum was reached (`degraded == true`).
    pub fn append_replicated_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<(u64, bool), SnodeClientError> {
        let need = write_quorum(protection);
        let full_n = full_replica_count(protection);
        write_append_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, data);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(pool_id, chunk_id, protection, need, &mut refreshed)?;
            let target_count = self.placement_cache[cache_idx].1.len();
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_APPEND, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                let mut max_len = 0u64;
                for (_, body) in &result.replies {
                    max_len = max_len.max(decode_u64_reply(body)?);
                }
                let degraded = result.degraded || target_count < full_n;
                return Ok((max_len, degraded));
            }
            if result.stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if let Some((code, message)) = result.priority_rpc_error {
                return Err(SnodeClientError::Rpc { code, message });
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Replicated raw append routed via `cnode::place_chunk`.
    ///
    /// Sends `OP_POOL_APPEND` carrying raw `data` (no `MZVR` version header) to all `n`
    /// targets in parallel, succeeding once `w = write_quorum(protection)` acknowledge.
    /// Returns the confirmed chunk length decoded from the quorum replies.
    pub fn append_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        self.append_replicated_checked(pool_id, chunk_id, offset, data, protection)
            .map(|(len, _)| len)
    }

    /// Pipelined multi-chunk parallel append.
    ///
    /// Submits all `ops.len() * N` `OP_POOL_APPEND` RPCs into the persistent `sessions`
    /// in parallel and polls all active sessions in a single event loop until every op
    /// reaches `write_quorum(protection)`. Returns the confirmed `new_len` for each op
    /// in input order.
    pub fn append_pipelined(
        &mut self,
        ops: &[(PoolId, ChunkId, u64, &[u8])],
        protection: &ProtectionSpec,
    ) -> Result<Vec<u64>, SnodeClientError> {
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let need = write_quorum(protection);
        let mut refreshed = false;

        loop {
            let epoch = self.map.map_epoch;
            let mut op_states: Vec<PipelinedOpState> = Vec::with_capacity(ops.len());
            let mut slots: Vec<PipelinedSlot> = Vec::with_capacity(ops.len() * full_replica_count(protection));
            let mut unique_addrs: Vec<SessionKey> = Vec::new();
            let mut pending_ops = ops.len();

            for (op_idx, &(pool_id, chunk_id, offset, data)) in ops.iter().enumerate() {
                let cache_idx = self.resolve_cached_targets_with_refresh(pool_id, chunk_id, protection, need, &mut refreshed)?;
                let mut payload = Vec::with_capacity(28 + data.len());
                write_append_payload(&mut payload, pool_id, chunk_id, offset, data);

                let mut op_remaining = 0usize;
                let mut last_error = String::new();
                // Copy addrs out of placement cache for session setup.
                let cached_addrs = self.placement_cache[cache_idx].1.clone();
                for addr in cached_addrs {
                    if let Err(e) = self.ensure_session(addr, &unique_addrs) {
                        last_error = e.to_string();
                        continue;
                    }
                    if !unique_addrs.contains(&addr) {
                        unique_addrs.push(addr);
                    }
                    slots.push(PipelinedSlot {
                        op_idx,
                        addr,
                        state: SlotState::NeedSubmit,
                        stream_buf: Vec::new(),
                    });
                    op_remaining += 1;
                }
                if need == 0 {
                    pending_ops = pending_ops.saturating_sub(1);
                } else if op_remaining < need {
                    return Err(SnodeClientError::QuorumNotReached {
                        acked: 0,
                        need,
                        last_error,
                        last_status_code: None,
                    });
                }
                op_states.push(PipelinedOpState {
                    acked: 0,
                    remaining: op_remaining,
                    max_len: 0,
                    stale: false,
                    last_error,
                    last_status_code: None,
                    priority_rpc_error: None,
                    payload,
                });
            }

            if pending_ops == 0 {
                return Ok(op_states.into_iter().map(|s| s.max_len).collect());
            }

            let deadline_ms = now_ms().saturating_add(self.timeout_ms);
            let mut now = now_ms();
            let mut backoff = PollBackoff::new();
            let mut clock_tick: usize = 0;

            'poll: loop {
                if clock_tick == 0 {
                    now = now_ms();
                }
                clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);

                for slot in &mut slots {
                    if slot.state != SlotState::NeedSubmit {
                        continue;
                    }
                    let op = &mut op_states[slot.op_idx];
                    if op.acked >= need {
                        slot.state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        continue;
                    }
                    let Some(session) = self.sessions.get_mut(&slot.addr) else {
                        slot.state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        continue;
                    };
                    if let Some(&pos) = self.session_ring_index.get(&slot.addr) {
                        self.session_ring[pos].1 = true;
                    }
                    let is_stream = op.payload.len() > 8192;
                    let res = if is_stream {
                        session.submit_stream_idempotent(
                            OP_POOL_APPEND,
                            0,
                            epoch,
                            &op.payload,
                            self.timeout_ms,
                            now,
                            true,
                        )
                    } else {
                        session.submit_small(
                            OP_POOL_APPEND,
                            0,
                            epoch,
                            &op.payload,
                            self.timeout_ms,
                            now,
                            true,
                        )
                    };
                    match res {
                        Ok(id) => slot.state = SlotState::InFlight(id),
                        Err(shinkansen::client::session::SubmitError::Handshake)
                        | Err(shinkansen::client::session::SubmitError::NoCredit) => {
                            // Handshake or flow credit may still be settling; poll and retry.
                        }
                        Err(e) => {
                            op.last_error = SnodeClientError::Submit(format!("{e:?}")).to_string();
                            slot.state = SlotState::Done;
                            op.remaining = op.remaining.saturating_sub(1);
                        }
                    }
                }

                let mut evict_addrs: Vec<SessionKey> = Vec::new();
                for &addr in &unique_addrs {
                    let has_active = slots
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
                                let msg = err.to_string();
                                for slot in &mut slots {
                                    if slot.addr == addr && slot.state != SlotState::Done {
                                        slot.state = SlotState::Done;
                                        let op = &mut op_states[slot.op_idx];
                                        op.remaining = op.remaining.saturating_sub(1);
                                        op.last_error = msg.clone();
                                    }
                                }
                                if !evict_addrs.contains(&addr) {
                                    evict_addrs.push(addr);
                                }
                            }
                            Event::Completed { request_id, reply } => {
                                if let Some(slot) = slots.iter_mut().find(|s| {
                                    s.addr == addr && s.state == SlotState::InFlight(request_id)
                                }) {
                                    slot.state = SlotState::Done;
                                    let op = &mut op_states[slot.op_idx];
                                    let was_done = op.acked >= need;
                                    op.remaining = op.remaining.saturating_sub(1);
                                    match reply {
                                        Reply::Ok { body } => {
                                            let len = decode_u64_reply(&body)?;
                                            op.max_len = op.max_len.max(len);
                                            op.acked += 1;
                                            if !was_done && op.acked >= need {
                                                pending_ops = pending_ops.saturating_sub(1);
                                            }
                                        }
                                        Reply::Err { code, message } => {
                                            op.record_rpc_error(code, message);
                                        }
                                        Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                            op.last_error =
                                                SnodeClientError::UnexpectedReply("chunk")
                                                    .to_string();
                                        }
                                    }
                                }
                            }
                            Event::StreamChunk {
                                request_id, reply, ..
                            } => {
                                if let Some(slot) = slots.iter_mut().find(|s| {
                                    s.addr == addr && s.state == SlotState::InFlight(request_id)
                                }) {
                                    match reply {
                                        Reply::Ok { body } | Reply::Chunk { body } => {
                                            slot.stream_buf.extend_from_slice(&body);
                                        }
                                        Reply::Err { code, message }
                                        | Reply::ChunkErr { code, message } => {
                                            slot.state = SlotState::Done;
                                            let op = &mut op_states[slot.op_idx];
                                            op.remaining = op.remaining.saturating_sub(1);
                                            op.record_rpc_error(code, message);
                                        }
                                    }
                                }
                            }
                            Event::StreamCompleted { request_id, .. } => {
                                if let Some(slot) = slots.iter_mut().find(|s| {
                                    s.addr == addr && s.state == SlotState::InFlight(request_id)
                                }) {
                                    slot.state = SlotState::Done;
                                    let op = &mut op_states[slot.op_idx];
                                    let was_done = op.acked >= need;
                                    op.remaining = op.remaining.saturating_sub(1);
                                    let len = decode_u64_reply(&slot.stream_buf)?;
                                    slot.stream_buf.clear();
                                    op.max_len = op.max_len.max(len);
                                    op.acked += 1;
                                    if !was_done && op.acked >= need {
                                        pending_ops = pending_ops.saturating_sub(1);
                                    }
                                }
                            }
                            Event::TimedOut { request_id, .. }
                                if slots.iter().any(|s| {
                                    s.addr == addr && s.state == SlotState::InFlight(request_id)
                                }) =>
                            {
                                let msg = SnodeClientError::Timeout(self.timeout_ms).to_string();
                                for slot in &mut slots {
                                    if slot.addr == addr && slot.state != SlotState::Done {
                                        slot.state = SlotState::Done;
                                        let op = &mut op_states[slot.op_idx];
                                        op.remaining = op.remaining.saturating_sub(1);
                                        op.last_error = msg.clone();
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
                for addr in evict_addrs {
                    self.remove_session(&addr);
                }

                if pending_ops == 0 {
                    return Ok(op_states.into_iter().map(|s| s.max_len).collect());
                }
                for op in &op_states {
                    if op.acked < need && op.acked + op.remaining < need {
                        if op.stale && !refreshed {
                            break 'poll;
                        }
                        if let Some((code, message)) = op.priority_rpc_error.clone() {
                            return Err(SnodeClientError::Rpc { code, message });
                        }
                        return Err(SnodeClientError::QuorumNotReached {
                            acked: op.acked,
                            need,
                            last_error: op.last_error.clone(),
                            last_status_code: op.last_status_code,
                        });
                    }
                }
                if now >= deadline_ms {
                    for slot in &slots {
                        if slot.state != SlotState::Done {
                            self.remove_session(&slot.addr);
                        }
                    }
                    for op in &op_states {
                        if op.acked < need {
                            if op.stale && !refreshed {
                                break 'poll;
                            }
                            if let Some((code, message)) = op.priority_rpc_error.clone() {
                                return Err(SnodeClientError::Rpc { code, message });
                            }
                            let last_error = if op.last_error.is_empty() {
                                SnodeClientError::Timeout(self.timeout_ms).to_string()
                            } else {
                                op.last_error.clone()
                            };
                            return Err(SnodeClientError::QuorumNotReached {
                                acked: op.acked,
                                need,
                                last_error,
                                last_status_code: op.last_status_code,
                            });
                        }
                    }
                }

                if backoff.wait() {
                    clock_tick = 0;
                }
            }

            refreshed = true;
            self.refresh_map()?;
        }
    }

    /// Replicated seal routed via `cnode::place_chunk`.
    ///
    /// Sends `OP_POOL_SEAL` to all `n` targets in parallel, succeeding once
    /// `w = write_quorum(protection)` acknowledge. Returns the maximum `final_len`
    /// reported across the quorum.
    pub fn seal_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        let need = write_quorum(protection);
        write_key_payload(&mut self.payload_scratch, pool_id, chunk_id);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(pool_id, chunk_id, protection, need, &mut refreshed)?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_SEAL, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                let mut max_len = 0u64;
                for (_, body) in &result.replies {
                    max_len = max_len.max(decode_u64_reply(body)?);
                }
                return Ok(max_len);
            }
            if result.stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if let Some((code, message)) = result.priority_rpc_error {
                return Err(SnodeClientError::Rpc { code, message });
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Replicated GET that reads from a read quorum `R = n - w + 1` overlapping
    /// every write quorum, and returns the payload with the highest `(epoch, seq, len)`.
    pub fn get_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        write_key_payload(&mut self.payload_scratch, pool_id, chunk_id);
        let r_quorum = read_quorum(protection);
        let mut refreshed = false;

        loop {
            let cache_idx =
                self.resolve_cached_targets_with_refresh(pool_id, chunk_id, protection, r_quorum, &mut refreshed)?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_GET, epoch, r_quorum);
            let reply_count = result.replies.len();

            let is_not_found =
                result.last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if reply_count < r_quorum
                && !refreshed
                && (result.stale || (reply_count == 0 && !is_not_found))
            {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if reply_count < r_quorum {
                if reply_count == 0 {
                    return Err(SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: result.last_error,
                        last_status_code: result.last_status_code,
                    });
                }
                return Err(SnodeClientError::QuorumNotReached {
                    acked: reply_count,
                    need: r_quorum,
                    last_error: result.last_error,
                    last_status_code: result.last_status_code,
                });
            }
            if let Some(((_, offset), mut body)) = result
                .replies
                .into_iter()
                .map(|(_, body)| (decode_versioned_offset(&body), body))
                .max_by_key(|(((epoch, seq), offset), body)| {
                    (*epoch, *seq, body.len().saturating_sub(*offset))
                })
            {
                if offset > 0 {
                    body.drain(..offset);
                }
                return Ok(body);
            }
            return Err(SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Replicated byte-range GET routed via `cnode::place_chunk`.
    ///
    /// Reads from a read quorum `R = n - w + 1` using `OP_POOL_GET_RANGE` and
    /// transparently skips the 16-byte `MZVR` version header written by
    /// `put_replicated` while leaving unversioned `append_replicated` chunks
    /// untouched.
    ///
    /// For `offset == 0`, issues a single RPC for `len + VERSION_HEADER_LEN`
    /// bytes, selects the highest-versioned reply, strips any header, and
    /// truncates to `len`. For `offset > 0`, probes the leading
    /// `VERSION_HEADER_LEN` bytes first to determine whether a version header
    /// is present, then fetches `(offset + hdr_len, len)`.
    /// Refreshes the [`ClusterMap`] once on stale epoch or quorum failure.
    pub fn get_range_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        if offset == 0 {
            let fetch_len = len.saturating_add(VERSION_HEADER_LEN as u32);
            let replies = self.get_range_replicated_raw_replies(
                pool_id, chunk_id, 0, fetch_len, protection,
            )?;
            let ((_, hdr_len), mut body) = replies
                .into_iter()
                .map(|(_, body)| (decode_versioned_offset(&body), body))
                .max_by_key(|(((epoch, seq), hdr_len), body)| {
                    (*epoch, *seq, body.len().saturating_sub(*hdr_len))
                })
                .ok_or_else(|| SnodeClientError::AllReplicasFailed {
                    chunk_id,
                    last_error: "empty reply quorum".to_string(),
                    last_status_code: None,
                })?;
            if hdr_len > 0 {
                body.drain(..hdr_len);
            }
            body.truncate(len as usize);
            return Ok(body);
        }

        let probe_replies = self.get_range_replicated_raw_replies(
            pool_id,
            chunk_id,
            0,
            VERSION_HEADER_LEN as u32,
            protection,
        )?;
        let (hdr_len, winning_addrs) = select_range_probe_winners(&probe_replies).ok_or_else(
            || SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: "empty reply quorum".to_string(),
                last_status_code: None,
            },
        )?;
        let raw_offset = offset.checked_add(hdr_len as u64).ok_or_else(|| {
            SnodeClientError::MalformedResponse("range offset overflow after version header")
        })?;
        let replies =
            self.get_range_replicated_raw_replies(pool_id, chunk_id, raw_offset, len, protection)?;
        select_phase2_range_body(replies, &winning_addrs).ok_or_else(|| {
            SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: "empty reply quorum".to_string(),
                last_status_code: None,
            }
        })
    }

    fn get_range_replicated_raw_replies(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<(SessionKey, Vec<u8>)>, SnodeClientError> {
        write_get_range_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, len);
        let r_quorum = read_quorum(protection);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                r_quorum,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_GET_RANGE, epoch, r_quorum);
            let replies = result.replies;

            let reply_count = replies.len();
            let is_not_found =
                result.last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if reply_count < r_quorum && !refreshed && (result.stale || !is_not_found) {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if reply_count < r_quorum {
                if reply_count == 0 {
                    return Err(SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: result.last_error,
                        last_status_code: result.last_status_code,
                    });
                }
                return Err(SnodeClientError::QuorumNotReached {
                    acked: reply_count,
                    need: r_quorum,
                    last_error: result.last_error,
                    last_status_code: result.last_status_code,
                });
            }
            if reply_count == 0 {
                return Err(SnodeClientError::AllReplicasFailed {
                    chunk_id,
                    last_error: result.last_error,
                    last_status_code: result.last_status_code,
                });
            }
            return Ok(replies);
        }
    }

    /// Replicated DELETE routed via `cnode::place_chunk`.
    pub fn delete_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        write_key_payload(&mut self.payload_scratch, pool_id, chunk_id);
        let need = write_quorum(protection);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(pool_id, chunk_id, protection, need, &mut refreshed)?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_DELETE, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                return Ok(acked);
            }
            let is_not_found =
                result.last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if (result.stale || (acked == 0 && !is_not_found)) && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Erasure-coded PUT: encodes `data` into `k + m` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`. Succeeds once at least
    /// `k` targets acknowledge. Returns `degraded = true` when `acked < k + m`.
    pub fn put_ec_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<bool, SnodeClientError> {
        let (_acked, degraded) = self.put_ec_inner(pool_id, chunk_id, data, k, m, stripe_unit)?;
        Ok(degraded)
    }

    /// Erasure-coded PUT: encodes `data` into `k + m` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`. Succeeds once at least
    /// `k` targets acknowledge.
    pub fn put_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let (acked, _degraded) = self.put_ec_inner(pool_id, chunk_id, data, k, m, stripe_unit)?;
        Ok(acked)
    }

    fn put_ec_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<(usize, bool), SnodeClientError> {
        let codec = RsCodec::new(k, m)?;
        let shards = encode_stripe(&codec, data)?;
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, &protection, need)?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let (acked, stale, last_error) =
                self.fanout_put_shards(&addrs, pool_id, chunk_id, epoch, &shards[..total.min(shards.len())]);

            if acked >= need {
                return Ok((acked, acked < total));
            }
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    /// Erasure-coded GET: fetches data targets `0..k` first; if any are missing
    /// or fail, fetches parity targets `k..k+m` until `k` shards arrive, then
    /// decodes the stripe back into the original payload.
    pub fn get_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let codec = RsCodec::new(k, m)?;
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, &protection, need)?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut shards = std::mem::take(&mut self.stripe_shards_scratch);
            shards.clear();
            shards.resize(total, None);
            let mut stale = false;
            let mut last_error = String::new();

            // Phase 1: fetch systematic data shards 0..k concurrently.
            let mut indices = std::mem::take(&mut self.stripe_indices_scratch);
            indices.clear();
            let data_end = need.min(addrs.len());
            indices.extend(0..data_end);
            self.fanout_get_shards(
                &addrs,
                &indices,
                pool_id,
                chunk_id,
                epoch,
                &key_payload,
                k,
                m,
                total,
                need,
                &mut shards,
                &mut stale,
                &mut last_error,
            );

            // Phase 2: speculatively fetch parity shards k..total concurrently if
            // any data shard failed or did not satisfy quorum.
            let mut have = shards.iter().filter(|s| s.is_some()).count();
            if have < need && addrs.len() > data_end {
                indices.clear();
                indices.extend(data_end..total.min(addrs.len()));
                self.fanout_get_shards(
                    &addrs,
                    &indices,
                    pool_id,
                    chunk_id,
                    epoch,
                    &key_payload,
                    k,
                    m,
                    total,
                    need,
                    &mut shards,
                    &mut stale,
                    &mut last_error,
                );
                have = shards.iter().filter(|s| s.is_some()).count();
            }
            self.stripe_indices_scratch = indices;

            if have >= need {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                return Ok(decoded?);
            }
            shards.clear();
            self.stripe_shards_scratch = shards;
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked: have,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    /// Erasure-coded byte-range GET: decodes the stripe and returns `[offset..offset+len]`.
    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let data = self.get_ec(pool_id, chunk_id, k, m, stripe_unit)?;
        let start = (offset as usize).min(data.len());
        let end = start.saturating_add(len as usize).min(data.len());
        Ok(data[start..end].to_vec())
    }

    /// Erasure-coded DELETE: sends `OP_POOL_DELETE` to all `k + m` targets.
    pub fn delete_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, &protection, need)?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut acked = 0usize;
            let mut stale = false;
            let mut last_error = String::new();
            let mut last_status_code: Option<u16> = None;

            for &addr in addrs.iter().take(total) {
                match self.call_addr(addr, OP_POOL_DELETE, epoch, &key_payload) {
                    Ok(_) => acked += 1,
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        last_status_code = Some(code);
                        last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(SnodeClientError::Rpc { code, message }) => {
                        last_status_code = Some(code);
                        last_error = SnodeClientError::Rpc { code, message }.to_string();
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            }

            if acked >= need {
                return Ok(acked);
            }
            let is_not_found = last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if (stale || (acked == 0 && !is_not_found)) && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    /// Client-side erasure-coded repair: checks all `k + m` acting targets via
    /// `OP_POOL_GET`, reconstructs any missing shards using `RsCodec::plan_repair`
    /// and `reconstruct_missing_shards`, and writes them back via `OP_POOL_PUT`.
    /// Returns the number of shards repaired.
    pub fn repair_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let codec = RsCodec::new(k, m)?;
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, &protection, need)?;
        let addrs = self.placement_cache[cache_idx].1.clone();
        let epoch = self.map.map_epoch;
        let key_payload = encode_key_payload(pool_id, chunk_id);

        let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
        for &addr in addrs.iter().take(total) {
            if let Ok(body) = self.call_addr(addr, OP_POOL_GET, epoch, &key_payload) {
                if let Ok(hdr) = parse_shard_header(&body) {
                    let idx = hdr.shard_idx as usize;
                    if hdr.k == k && hdr.m == m && idx < total && shards[idx].is_none() {
                        shards[idx] = Some(body);
                    }
                }
            }
        }

        let available: Vec<bool> = shards.iter().map(|s| s.is_some()).collect();
        let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(0);
        }

        for &idx in &missing {
            if codec.plan_repair(idx, &available).is_none() {
                return Err(SnodeClientError::Ec(EcError::TooFewShards {
                    required: need,
                    available: available.iter().filter(|&&b| b).count(),
                }));
            }
        }

        let reconstructed = reconstruct_missing_shards(&codec, &mut shards)?;
        let mut repaired = 0usize;
        for idx in reconstructed {
            if let (Some(key), Some(shard_bytes)) = (addrs.get(idx), shards[idx].as_deref()) {
                self.put_to_device(key.0, pool_id, chunk_id, shard_bytes)?;
                repaired += 1;
            }
        }
        Ok(repaired)
    }

    /// Uniform LRC PUT: encodes `data` into `k + g + l` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`. Succeeds once at least
    /// `k` targets acknowledge. Returns `degraded = true` when `acked < k + g + l`.
    #[allow(clippy::too_many_arguments)]
    pub fn put_ulrc_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<bool, SnodeClientError> {
        let (_acked, degraded) =
            self.put_ulrc_inner(pool_id, chunk_id, data, k, l, g, stripe_unit)?;
        Ok(degraded)
    }

    /// Uniform LRC PUT: encodes `data` into `k + g + l` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`. Succeeds once at least
    /// `k` targets acknowledge.
    #[allow(clippy::too_many_arguments)]
    pub fn put_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let (acked, _degraded) =
            self.put_ulrc_inner(pool_id, chunk_id, data, k, l, g, stripe_unit)?;
        Ok(acked)
    }

    #[allow(clippy::too_many_arguments)]
    fn put_ulrc_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<(usize, bool), SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let shards = encode_stripe(&codec, data)?;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let (acked, stale, last_error) =
                self.fanout_put_shards(&addrs, pool_id, chunk_id, epoch, &shards[..total.min(shards.len())]);

            if acked >= need {
                return Ok((acked, acked < total));
            }
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    pub(crate) fn call_get_range_addr(
        &mut self,
        addr: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        epoch: u64,
    ) -> Result<Vec<u8>, SnodeClientError> {
        #[cfg(feature = "rdma")]
        if let Some(res) = self.try_rdma_get_range_to_vec(addr, pool_id, chunk_id, offset, len, epoch)
        {
            return res;
        }
        write_get_range_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, len);
        let payload = std::mem::take(&mut self.payload_scratch);
        let res = self.call_addr(addr, OP_POOL_GET_RANGE, epoch, &payload);
        self.payload_scratch = payload;
        res
    }

    /// Uniform LRC GET with local-group pure-XOR degraded read optimization.
    ///
    /// 1. Fetches data shards `0..k`. If all `k` arrive, decodes immediately with 0 parity I/O.
    /// 2. If any data shard(s) are missing, checks each affected local group; if a group
    ///    is missing only 1 data shard, fetches only its local-group sibling shards
    ///    (`<= r_loc` reads) and recovers it in pure XOR via `reconstruct_ulrc_local_shard`.
    /// 3. Only if a group has `>= 2` missing shards or local recovery fails, fetches
    ///    remaining shards across `0..total` until `k` linearly independent shards arrive
    ///    and decodes via `decode_stripe`.
    pub fn get_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let m = g + l;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut shards = std::mem::take(&mut self.stripe_shards_scratch);
            shards.clear();
            shards.resize(total, None);
            let mut fetched: Vec<bool> = vec![false; total];
            let mut stale = false;
            let mut last_error = String::new();

            // Step 1: fetch systematic data shards 0..k concurrently.
            let mut indices = std::mem::take(&mut self.stripe_indices_scratch);
            indices.clear();
            for slot_idx in 0..need.min(addrs.len()) {
                fetched[slot_idx] = true;
                indices.push(slot_idx);
            }
            self.fanout_get_shards(
                &addrs,
                &indices,
                pool_id,
                chunk_id,
                epoch,
                &key_payload,
                k,
                m,
                total,
                need,
                &mut shards,
                &mut stale,
                &mut last_error,
            );
            if shards[..need].iter().all(Option::is_some) {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                self.stripe_indices_scratch = indices;
                return Ok(decoded?);
            }

            // Step 2: attempt pure-XOR local-group recovery for every group missing
            // only 1 data shard (fetching all missing local siblings concurrently).
            let mut missing_by_group: Vec<Vec<usize>> = vec![Vec::new(); l as usize];
            for idx in 0..need {
                if shards[idx].is_none() {
                    missing_by_group[codec.group_of(idx)].push(idx);
                }
            }
            indices.clear();
            for grp_missing in &missing_by_group {
                if grp_missing.len() != 1 {
                    continue;
                }
                let missing_idx = grp_missing[0];
                for &h in &codec.local_helpers_for(missing_idx) {
                    if h < addrs.len() && shards[h].is_none() && !fetched[h] {
                        fetched[h] = true;
                        indices.push(h);
                    }
                }
            }
            if !indices.is_empty() {
                self.fanout_get_shards(
                    &addrs,
                    &indices,
                    pool_id,
                    chunk_id,
                    epoch,
                    &key_payload,
                    k,
                    m,
                    total,
                    total,
                    &mut shards,
                    &mut stale,
                    &mut last_error,
                );
            }
            for grp_missing in &missing_by_group {
                if grp_missing.len() != 1 {
                    continue;
                }
                let missing_idx = grp_missing[0];
                let helper_indices = codec.local_helpers_for(missing_idx);
                if helper_indices.iter().all(|&h| shards[h].is_some()) {
                    let helpers: Vec<(usize, &[u8])> = helper_indices
                        .iter()
                        .map(|&h| (h, shards[h].as_deref().unwrap()))
                        .collect();
                    match reconstruct_ulrc_local_shard(&codec, missing_idx, &helpers) {
                        Ok(recovered) => shards[missing_idx] = Some(recovered),
                        Err(e) => last_error = e.to_string(),
                    }
                }
            }
            if shards[..need].iter().all(Option::is_some) {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                self.stripe_indices_scratch = indices;
                return Ok(decoded?);
            }

            // Step 3: global fallback across remaining unfetched shards concurrently.
            let can_decode = |s: &[Option<Vec<u8>>]| -> bool {
                let have = s.iter().filter(|x| x.is_some()).count();
                if have < need {
                    return false;
                }
                let avail: Vec<bool> = s.iter().map(Option::is_some).collect();
                (0..need).all(|i| avail[i] || codec.plan_repair(i, &avail).is_some())
            };

            if !can_decode(&shards) {
                indices.clear();
                for slot_idx in 0..addrs.len().min(total) {
                    if !fetched[slot_idx] {
                        fetched[slot_idx] = true;
                        indices.push(slot_idx);
                    }
                }
                if !indices.is_empty() {
                    self.fanout_get_shards(
                        &addrs,
                        &indices,
                        pool_id,
                        chunk_id,
                        epoch,
                        &key_payload,
                        k,
                        m,
                        total,
                        total,
                        &mut shards,
                        &mut stale,
                        &mut last_error,
                    );
                }
            }
            self.stripe_indices_scratch = indices;

            if can_decode(&shards) {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                return Ok(decoded?);
            }
            let have = shards.iter().filter(|x| x.is_some()).count();
            shards.clear();
            self.stripe_shards_scratch = shards;
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked: have,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    /// Uniform LRC byte-range GET using `OP_POOL_GET_RANGE` on only the touched
    /// data shard spans, with local-group pure-XOR strip recovery on single-shard
    /// failure and full `get_ulrc` fallback on multi-shard failures.
    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let m = g + l;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
        let mut refreshed = false;

        'retry: loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            if addrs.len() < total {
                break 'retry;
            }
            let epoch = self.map.map_epoch;

            // Step 1: read the 16-byte MZEC header from the first responsive shard.
            let mut orig_len: Option<u64> = None;
            let mut stale = false;
            for (probe_idx, &addr) in addrs.iter().take(total).enumerate() {
                match self.call_get_range_addr(
                    addr,
                    pool_id,
                    chunk_id,
                    0,
                    MZEC_HEADER_LEN as u32,
                    epoch,
                ) {
                    Ok(hdr_bytes) => match parse_shard_header(&hdr_bytes) {
                        Ok(hdr) if hdr.k == k && hdr.m == m => {
                            if hdr.shard_idx as usize != probe_idx {
                                break 'retry;
                            }
                            orig_len = Some(hdr.orig_len);
                            break;
                        }
                        _ => {}
                    },
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                    }
                    Err(_) => {}
                }
            }

            let Some(orig_len) = orig_len else {
                if stale && !refreshed {
                    refreshed = true;
                    self.refresh_map()?;
                    continue 'retry;
                }
                break 'retry;
            };

            // Step 2: compute touched data-shard byte spans.
            let spans = stripe_range_shard_spans(orig_len, need, offset, len as usize);
            if spans.is_empty() {
                return Ok(Vec::new());
            }

            let total_out: usize = spans.iter().map(|&(_, _, s_len)| s_len).sum();
            let mut out = Vec::with_capacity(total_out);

            // Step 3 & 4: fetch each touched span; on failure, try local-group pure-XOR recovery.
            for (shard_idx, payload_off, span_len) in spans {
                let range_off = (MZEC_HEADER_LEN + payload_off) as u64;
                let Ok(range_len) = u32::try_from(span_len) else {
                    break 'retry;
                };
                match self.call_get_range_addr(
                    addrs[shard_idx],
                    pool_id,
                    chunk_id,
                    range_off,
                    range_len,
                    epoch,
                ) {
                    Ok(bytes) if bytes.len() == span_len => {
                        out.extend_from_slice(&bytes);
                        continue;
                    }
                    Err(SnodeClientError::Rpc { code, .. })
                        if code == CODE_STALE_EPOCH && !refreshed =>
                    {
                        refreshed = true;
                        self.refresh_map()?;
                        continue 'retry;
                    }
                    _ => {}
                }

                // Local-group pure-XOR range recovery using only local siblings.
                let helper_indices = codec.local_helpers_for(shard_idx);
                let mut helper_bufs: Vec<Vec<u8>> = Vec::with_capacity(helper_indices.len());
                let mut local_ok = true;
                for &h in &helper_indices {
                    match self.call_get_range_addr(
                        addrs[h],
                        pool_id,
                        chunk_id,
                        range_off,
                        range_len,
                        epoch,
                    ) {
                        Ok(buf) if buf.len() == span_len => {
                            helper_bufs.push(buf);
                        }
                        Err(SnodeClientError::Rpc { code, .. })
                            if code == CODE_STALE_EPOCH && !refreshed =>
                        {
                            refreshed = true;
                            self.refresh_map()?;
                            continue 'retry;
                        }
                        _ => {
                            local_ok = false;
                            break;
                        }
                    }
                }
                if local_ok {
                    let helper_refs: Vec<&[u8]> =
                        helper_bufs.iter().map(Vec::as_slice).collect();
                    let mut recovered = vec![0u8; span_len];
                    if reconstruct_ulrc_local_strip(&helper_refs, &mut recovered).is_ok() {
                        out.extend_from_slice(&recovered);
                        continue;
                    }
                }

                // Step 5: >= 2 shards missing in this local group -> fall back to get_ulrc.
                break 'retry;
            }

            return Ok(out);
        }

        let data = self.get_ulrc(pool_id, chunk_id, k, l, g, stripe_unit)?;
        let start = (offset as usize).min(data.len());
        let end = start.saturating_add(len as usize).min(data.len());
        Ok(data[start..end].to_vec())
    }

    /// Uniform LRC DELETE: sends `OP_POOL_DELETE` to all `k + g + l` targets.
    pub fn delete_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = k as usize + l as usize + g as usize;
        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut acked = 0usize;
            let mut stale = false;
            let mut last_error = String::new();
            let mut last_status_code: Option<u16> = None;

            for &addr in addrs.iter().take(total) {
                match self.call_addr(addr, OP_POOL_DELETE, epoch, &key_payload) {
                    Ok(_) => acked += 1,
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        last_status_code = Some(code);
                        last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(SnodeClientError::Rpc { code, message }) => {
                        last_status_code = Some(code);
                        last_error = SnodeClientError::Rpc { code, message }.to_string();
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            }

            if acked >= need {
                return Ok(acked);
            }
            let is_not_found = last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if (stale || (acked == 0 && !is_not_found)) && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
                last_status_code,
            });
        }
    }

    /// Client-side Uniform LRC repair: probes 16-byte `MZEC` headers via
    /// `OP_POOL_GET_RANGE`, repairs single-missing-per-group shards in pure XOR
    /// reading ONLY local-group siblings via `reconstruct_ulrc_local_shard`,
    /// and falls back to global `reconstruct_missing_shards` only when a local
    /// group has `>= 2` missing shards. Returns the number of shards repaired.
    pub fn repair_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let m = g + l;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, &protection, need)?;
        let addrs = self.placement_cache[cache_idx].1.clone();
        let epoch = self.map.map_epoch;

        // Step 1: lightweight 16-byte header probe across all acting targets.
        let mut present = vec![false; total];
        for (slot_idx, &addr) in addrs.iter().take(total).enumerate() {
            if let Ok(hdr_bytes) = self.call_get_range_addr(
                addr,
                pool_id,
                chunk_id,
                0,
                MZEC_HEADER_LEN as u32,
                epoch,
            ) {
                if let Ok(hdr) = parse_shard_header(&hdr_bytes) {
                    if hdr.k == k && hdr.m == m && hdr.shard_idx as usize == slot_idx {
                        present[slot_idx] = true;
                    }
                }
            }
        }

        if present.iter().all(|&ok| ok) {
            return Ok(0);
        }

        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
        let mut repaired = 0usize;
        let mut still_missing: Vec<usize> = Vec::new();

        // Step 2: repair single-missing-per-group shards reading ONLY local siblings.
        for grp in 0..(l as usize) {
            let local_parity_idx = need + (g as usize) + grp;
            let grp_members: Vec<usize> = codec.local_group_of(local_parity_idx).to_vec();
            let grp_missing: Vec<usize> = grp_members
                .iter()
                .copied()
                .filter(|&s| !present[s])
                .collect();
            if grp_missing.is_empty() {
                continue;
            }
            if grp_missing.len() == 1 {
                let target_idx = grp_missing[0];
                let helper_indices = codec.local_helpers_for(target_idx);
                let mut helpers_ok = true;
                for &h in &helper_indices {
                    if shards[h].is_some() {
                        continue;
                    }
                    let Some(&addr) = addrs.get(h) else {
                        helpers_ok = false;
                        break;
                    };
                    match self.call_addr(addr, OP_POOL_GET, epoch, &key_payload) {
                        Ok(body) => match parse_shard_header(&body) {
                            Ok(hdr) if hdr.k == k && hdr.m == m && hdr.shard_idx as usize == h => {
                                shards[h] = Some(body);
                            }
                            _ => {
                                present[h] = false;
                                helpers_ok = false;
                                break;
                            }
                        },
                        Err(_) => {
                            present[h] = false;
                            helpers_ok = false;
                            break;
                        }
                    }
                }
                if helpers_ok {
                    let helpers: Vec<(usize, &[u8])> = helper_indices
                        .iter()
                        .map(|&h| (h, shards[h].as_deref().unwrap()))
                        .collect();
                    if let Ok(reconstructed) =
                        reconstruct_ulrc_local_shard(&codec, target_idx, &helpers)
                    {
                        if let Some(key) = addrs.get(target_idx) {
                            self.put_to_device(key.0, pool_id, chunk_id, &reconstructed)?;
                            repaired += 1;
                        }
                        shards[target_idx] = Some(reconstructed);
                        present[target_idx] = true;
                        continue;
                    }
                }
                still_missing.push(target_idx);
            } else {
                still_missing.extend(grp_missing);
            }
        }

        if still_missing.is_empty() {
            return Ok(repaired);
        }

        // Step 3: global fallback when >= 2 shards are missing in any local group.
        for (slot_idx, &addr) in addrs.iter().take(total).enumerate() {
            if !present[slot_idx] || shards[slot_idx].is_some() {
                continue;
            }
            if let Ok(body) = self.call_addr(addr, OP_POOL_GET, epoch, &key_payload) {
                if let Ok(hdr) = parse_shard_header(&body) {
                    let idx = hdr.shard_idx as usize;
                    if hdr.k == k && hdr.m == m && idx < total && shards[idx].is_none() {
                        shards[idx] = Some(body);
                    }
                }
            }
        }

        let available: Vec<bool> = shards.iter().map(Option::is_some).collect();
        let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(repaired);
        }
        for &idx in &missing {
            if codec.plan_repair(idx, &available).is_none() {
                return Err(SnodeClientError::Ec(EcError::TooFewShards {
                    required: need,
                    available: available.iter().filter(|&&b| b).count(),
                }));
            }
        }

        let reconstructed = reconstruct_missing_shards(&codec, &mut shards)?;
        for idx in reconstructed {
            if let (Some(key), Some(shard_bytes)) = (addrs.get(idx), shards[idx].as_deref()) {
                self.put_to_device(key.0, pool_id, chunk_id, shard_bytes)?;
                repaired += 1;
            }
        }
        Ok(repaired)
    }

    /// Dispatch PUT on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`], returning `degraded = true` when fewer than
    /// `full_n` targets acknowledged.
    pub fn put_protected_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<bool, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                let full_n = full_replica_count(protection);
                let acked = self.put_replicated(pool_id, chunk_id, data, protection)?;
                Ok(acked < full_n)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.put_ec_checked(pool_id, chunk_id, data, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.put_ulrc_checked(pool_id, chunk_id, data, k, l, g, stripe_unit),
        }
    }

    /// Dispatch PUT on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn put_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.put_replicated(pool_id, chunk_id, data, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.put_ec(pool_id, chunk_id, data, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.put_ulrc(pool_id, chunk_id, data, k, l, g, stripe_unit),
        }
    }

    /// Dispatch GET on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn get_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.get_replicated(pool_id, chunk_id, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.get_ec(pool_id, chunk_id, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.get_ulrc(pool_id, chunk_id, k, l, g, stripe_unit),
        }
    }

    /// Dispatch byte-range GET on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`],
    /// or [`ProtectionSpec::UniformLrc`].
    pub fn get_range_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.get_range_replicated(pool_id, chunk_id, offset, len, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.get_range_ec(pool_id, chunk_id, offset, len, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.get_range_ulrc(pool_id, chunk_id, offset, len, k, l, g, stripe_unit),
        }
    }

    /// Dispatch DELETE on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn delete_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.delete_replicated(pool_id, chunk_id, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.delete_ec(pool_id, chunk_id, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.delete_ulrc(pool_id, chunk_id, k, l, g, stripe_unit),
        }
    }

    /// Dispatch repair on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn repair_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match *protection {
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.repair_ec(pool_id, chunk_id, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.repair_ulrc(pool_id, chunk_id, k, l, g, stripe_unit),
            ProtectionSpec::Replicate { .. } => {
                let need = read_quorum(protection);
                let cache_idx =
                    self.resolve_cached_targets(pool_id, chunk_id, protection, need)?;
                let addrs = self.placement_cache[cache_idx].1.clone();
                let mut present: Vec<((u64, u32), Vec<u8>)> = Vec::new();
                let mut missing_addrs: Vec<SessionKey> = Vec::new();
                for &key in &addrs {
                    let req = encode_key_payload(pool_id, chunk_id);
                    match self.call_addr(key, OP_POOL_GET, self.map.map_epoch, &req) {
                        Ok(raw) => {
                            let (ver, _) = decode_versioned_data(&raw);
                            present.push((ver, raw));
                        }
                        Err(_) => missing_addrs.push(key),
                    }
                }
                if missing_addrs.is_empty() {
                    return Ok(0);
                }
                let Some((_, best_raw)) = select_highest_version(present) else {
                    return Err(SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: "no healthy replica found for repair".to_string(),
                        last_status_code: None,
                    });
                };
                let mut repaired = 0usize;
                for key in missing_addrs {
                    self.put_to_device(key.0, pool_id, chunk_id, &best_raw)?;
                    repaired += 1;
                }
                Ok(repaired)
            }
        }
    }

    fn list_pool_chunks_lane(
        &mut self,
        key: SessionKey,
        pool_id: PoolId,
        start_cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        const MAX_LIST_PAGE: u32 = 1024;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut cursor = start_cursor;
        let mut payload = [0u8; 24];
        payload[0..4].copy_from_slice(&pool_id.to_le_bytes());
        loop {
            let remaining = limit.saturating_sub(out.len() as u32);
            if remaining == 0 {
                break;
            }
            let page_limit = remaining.min(MAX_LIST_PAGE);
            payload[4..20].copy_from_slice(&cursor.to_le_bytes());
            payload[20..24].copy_from_slice(&page_limit.to_le_bytes());
            let body = self.call_addr(key, OP_POOL_LIST, self.map.map_epoch, &payload)?;
            let page = decode_list_response(&body)?;
            let page_len = page.len();
            let last_id = page.last().copied();
            out.extend(page);
            if (page_len as u32) < page_limit {
                break;
            }
            let Some(last) = last_id else {
                break;
            };
            if last == ChunkId::MAX {
                break;
            }
            cursor = last.saturating_add(1);
        }
        Ok(out)
    }

    /// List chunk IDs in `pool_id` on a specific `snode` address starting at `cursor`.
    ///
    /// Paginates across server pages (up to 1024 entries per RPC) until `limit` entries
    /// are collected or a short page is returned. When the target device advertises more
    /// than one lane in the cached cluster map, queries every lane `0..lanes` and returns
    /// the merged, sorted, deduplicated list truncated to `limit`.
    pub fn list_pool_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        let lanes = self.device_lanes_for_addr(addr);
        if lanes <= 1 {
            return self.list_pool_chunks_lane((addr, 0), pool_id, cursor, limit);
        }

        let mut merged: Vec<ChunkId> = Vec::new();
        for lane_id in 0..lanes {
            merged.extend(self.list_pool_chunks_lane((addr, lane_id), pool_id, cursor, limit)?);
        }
        merge_list_chunks(&mut merged, limit);
        Ok(merged)
    }

    /// List chunk IDs in `pool_id` on a specific `snode` device address.
    pub fn list_device_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        self.list_pool_chunks(addr, pool_id, cursor, limit)
    }

    /// Enumerate all chunk IDs in `pool_id` across every matching `Up` and
    /// `Draining` snode device in the cached cluster map, using monotonic `u128`
    /// pagination across 256-carry boundaries.
    ///
    /// Fails closed if any `Down` node holds a matching non-`Out` device for
    /// `pool_id`, so callers (such as GC or inventory) never observe an
    /// incomplete chunk set silently.
    pub fn list_all_pool_chunks(
        &mut self,
        pool_id: PoolId,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        const PAGE_LIMIT: u32 = 1024;
        let pool = self.map.pools.get(&pool_id).ok_or_else(|| SnodeClientError::Rpc {
            code: CODE_NOT_FOUND,
            message: format!("unknown pool {pool_id}"),
        })?;
        let required_class = pool.policy.device_class;

        let mut addrs: Vec<SocketAddr> = Vec::new();
        for node in self.map.nodes.values() {
            let matching_devs: Vec<_> = node
                .devices
                .values()
                .filter(|d| {
                    d.state != cnode::map::DeviceState::Out
                        && required_class.map_or(true, |c| d.caps.device_class == c)
                })
                .collect();
            if matching_devs.is_empty() {
                continue;
            }
            if node.state == cnode::map::NodeState::Down {
                return Err(SnodeClientError::AllReplicasFailed {
                    chunk_id: 0,
                    last_error: format!(
                        "node {} ({}) is Down with {} matching non-Out device(s) for pool {pool_id}",
                        node.node_id,
                        node.addr,
                        matching_devs.len()
                    ),
                    last_status_code: None,
                });
            }
            // Include both Up and Draining nodes so migrating chunks are never skipped.
            for dev in matching_devs {
                let ip: IpAddr = node.addr.parse().map_err(|e: std::net::AddrParseError| {
                    SnodeClientError::InvalidAddr {
                        addr: node.addr.clone(),
                        port: dev.udp_port,
                        message: e.to_string(),
                    }
                })?;
                let sock = SocketAddr::new(ip, dev.udp_port);
                if !addrs.contains(&sock) {
                    addrs.push(sock);
                }
            }
        }

        let mut all_ids: BTreeSet<ChunkId> = BTreeSet::new();
        for addr in addrs {
            let mut cursor: ChunkId = 0;
            loop {
                let page = self.list_pool_chunks(addr, pool_id, cursor, PAGE_LIMIT)?;
                let page_len = page.len();
                let last_id = page.last().copied();
                all_ids.extend(page);
                if (page_len as u32) < PAGE_LIMIT {
                    break;
                }
                let Some(last) = last_id else {
                    break;
                };
                match next_pool_list_cursor(cursor, last)? {
                    Some(next) => cursor = next,
                    None => break,
                }
            }
        }
        Ok(all_ids.into_iter().collect())
    }

    /// Fetch raw chunk bytes (including any version header) directly from a single `snode` device.
    pub fn get_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        self.call_addr((addr, lane), OP_POOL_GET, self.map.map_epoch, &payload)
    }

    /// Fetch a byte range `[offset, offset + len)` of a chunk directly from a single `snode` device.
    pub fn get_range_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        write_get_range_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, len);
        let payload = std::mem::take(&mut self.payload_scratch);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let res = self.call_addr((addr, lane), OP_POOL_GET_RANGE, self.map.map_epoch, &payload);
        self.payload_scratch = payload;
        res
    }

    /// Write raw chunk bytes directly to a single `snode` device.
    ///
    /// Automatically refreshes the cluster map and retries on
    /// [`CODE_STALE_EPOCH`].
    pub fn put_to_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<(), SnodeClientError> {
        write_put_payload(&mut self.payload_scratch, pool_id, chunk_id, data);
        let payload = std::mem::take(&mut self.payload_scratch);
        let mut out = Ok(());
        for attempt in 0..4 {
            let lane = self.lane_for_addr(addr, pool_id, chunk_id);
            match self.call_addr((addr, lane), OP_POOL_PUT, self.map.map_epoch, &payload) {
                Ok(_) => {
                    out = Ok(());
                    break;
                }
                Err(SnodeClientError::Rpc { code, .. })
                    if code == CODE_STALE_EPOCH && attempt < 3 =>
                {
                    if let Err(e) = self.refresh_map() {
                        out = Err(e);
                        break;
                    }
                }
                Err(e) => {
                    out = Err(e);
                    break;
                }
            }
        }
        self.payload_scratch = payload;
        out
    }

    /// Delete a chunk directly from a single `snode` device.
    ///
    /// Automatically refreshes the cluster map and retries on
    /// [`CODE_STALE_EPOCH`].
    pub fn delete_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<(), SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        for attempt in 0..4 {
            let lane = self.lane_for_addr(addr, pool_id, chunk_id);
            match self.call_addr((addr, lane), OP_POOL_DELETE, self.map.map_epoch, &payload) {
                Ok(_) => return Ok(()),
                Err(SnodeClientError::Rpc { code, .. })
                    if code == CODE_STALE_EPOCH && attempt < 3 =>
                {
                    self.refresh_map()?;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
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
            Err(RpcCallError::UnexpectedReply(kind)) => Err(SnodeClientError::UnexpectedReply(kind)),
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
                    | Err(shinkansen::client::session::SubmitError::NoCredit) => {
                        // Handshake or flow credit may still be settling; poll and retry.
                    }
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

    /// Pipelined multi-shard `OP_POOL_PUT` fan-out across `addrs[0..shards.len()]`.
    ///
    /// Attempts zero-copy RDMA per shard when enabled and falls back to concurrent
    /// multiplexed UDP sessions for all remaining shards, reusing `self.fanout_slots`.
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
                    session.submit_small(OP_POOL_PUT, 0, epoch, payload, self.timeout_ms, now, true)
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
                            last_error = SnodeClientError::Handshake(format!("{reason:?}")).to_string();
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

    /// Parallel multi-shard `OP_POOL_GET` fan-out across `slot_indices`.
    ///
    /// Attempts zero-copy RDMA per slot when enabled, issues all remaining reads
    /// concurrently via shared `mux_bearers` / `Session`s, and returns early as
    /// soon as `early_stop_count` unique valid shards are populated in `shards`.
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
/// Skips `protected` keys and clears `referenced` on hot sessions before
/// evicting the first unreferenced non-protected session.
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
    // At most 2 * len steps: first pass clears `referenced` on non-protected
    // entries, second pass evicts the first unreferenced non-protected entry.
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
            // Stale ring entry; remove it directly.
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

/// Place a chunk strictly via `cnode::place_chunk`, falling back to degraded
/// placement over the remaining live drives when `got >= required_quorum`.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versioned_encode_decode_roundtrip() {
        let encoded = encode_versioned_data(42, 7, b"hello");
        assert_eq!(encoded.len(), VERSION_HEADER_LEN + 5);
        assert_eq!(&encoded[..4], VERSION_MAGIC);
        let (ver, data) = decode_versioned_data(&encoded);
        assert_eq!(ver, (42, 7));
        assert_eq!(data, b"hello");
    }

    #[test]
    fn decode_unversioned_falls_back_to_zero() {
        let raw = b"legacy unversioned payload";
        let (ver, data) = decode_versioned_data(raw);
        assert_eq!(ver, (0, 0));
        assert_eq!(data, raw);
    }

    #[test]
    fn select_highest_version_picks_max_epoch_then_seq() {
        let reads = vec![
            ((1, 10), b"old-epoch".to_vec()),
            ((2, 1), b"newer-epoch-low-seq".to_vec()),
            ((2, 5), b"newest".to_vec()),
            ((0, 0), b"unversioned".to_vec()),
        ];
        let best = select_highest_version(reads).expect("non-empty");
        assert_eq!(best.0, (2, 5));
        assert_eq!(best.1, b"newest");
    }

    #[test]
    fn select_highest_version_equal_version_prefers_longest() {
        let reads = vec![
            ((0, 0), vec![0xAA; 100]),
            ((0, 0), vec![0xBB; 150]),
            ((0, 0), vec![0xCC; 120]),
        ];
        let best = select_highest_version(reads).expect("non-empty");
        assert_eq!(best.0, (0, 0));
        assert_eq!(best.1.len(), 150);
        assert_eq!(best.1[0], 0xBB);

        let same_nonzero = vec![
            ((3, 9), b"short".to_vec()),
            ((3, 9), b"much-longer".to_vec()),
        ];
        let best = select_highest_version(same_nonzero).expect("non-empty");
        assert_eq!(best.0, (3, 9));
        assert_eq!(best.1, b"much-longer");
    }

    #[test]
    fn encode_append_payload_layout() {
        let pool_id: PoolId = 7;
        let chunk_id: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
        let offset: u64 = 4096;
        let data = b"append-bytes";

        let encoded = encode_append_payload(pool_id, chunk_id, offset, data);
        assert_eq!(encoded.len(), 28 + data.len());
        assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), pool_id);
        assert_eq!(
            ChunkId::from_le_bytes(encoded[4..20].try_into().unwrap()),
            chunk_id
        );
        assert_eq!(
            u64::from_le_bytes(encoded[20..28].try_into().unwrap()),
            offset
        );
        assert_eq!(&encoded[28..], data);
    }

    #[test]
    fn encode_get_range_payload_layout() {
        let pool_id: PoolId = 7;
        let chunk_id: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
        let offset: u64 = 4096;
        let len: u32 = 1024;

        let encoded = encode_get_range_payload(pool_id, chunk_id, offset, len);
        assert_eq!(encoded.len(), 32);
        assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), pool_id);
        assert_eq!(
            ChunkId::from_le_bytes(encoded[4..20].try_into().unwrap()),
            chunk_id
        );
        assert_eq!(
            u64::from_le_bytes(encoded[20..28].try_into().unwrap()),
            offset
        );
        assert_eq!(u32::from_le_bytes(encoded[28..32].try_into().unwrap()), len);
    }

    #[test]
    fn decode_u64_reply_validates_length() {
        assert_eq!(decode_u64_reply(&123456789u64.to_le_bytes()).unwrap(), 123456789);
        assert!(matches!(
            decode_u64_reply(&[0u8; 7]),
            Err(SnodeClientError::MalformedResponse(_))
        ));
        assert!(matches!(
            decode_u64_reply(&[0u8; 9]),
            Err(SnodeClientError::MalformedResponse(_))
        ));
        assert!(matches!(
            decode_u64_reply(&[]),
            Err(SnodeClientError::MalformedResponse(_))
        ));
    }

    #[test]
    fn fanout_result_preserves_priority_rpc_errors() {
        let mut r = FanoutResult::default();
        assert!(!r.degraded);
        r.record_rpc_error(CODE_STALE_EPOCH, "stale".to_string());
        assert!(r.stale);
        assert!(r.degraded);
        assert!(r.priority_rpc_error.is_none());

        r.record_rpc_error(CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string());
        assert_eq!(
            r.priority_rpc_error,
            Some((CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string()))
        );

        // Unrelated later error must not overwrite priority RPC error.
        r.record_rpc_error(0x0002, "not found".to_string());
        assert_eq!(
            r.priority_rpc_error,
            Some((CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string()))
        );

        r.record_rpc_error(CODE_SEALED, "chunk sealed".to_string());
        assert_eq!(
            r.priority_rpc_error,
            Some((CODE_SEALED, "chunk sealed".to_string()))
        );
    }

    #[test]
    fn scratch_payload_writers_match_wire_layout() {
        let pool_id: PoolId = 9;
        let chunk_id: ChunkId = 0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00;
        let mut buf = Vec::new();

        write_append_payload(&mut buf, pool_id, chunk_id, 4096, b"hello");
        assert_eq!(buf, encode_append_payload(pool_id, chunk_id, 4096, b"hello"));

        let cap = buf.capacity();
        write_get_range_payload(&mut buf, pool_id, chunk_id, 512, 1024);
        assert_eq!(buf, encode_get_range_payload(pool_id, chunk_id, 512, 1024));
        assert!(buf.capacity() >= cap);

        write_versioned_put_payload(&mut buf, pool_id, chunk_id, 7, 3, b"xyz");
        let expected_ver = encode_versioned_data(7, 3, b"xyz");
        assert_eq!(buf, encode_put_payload(pool_id, chunk_id, &expected_ver));
    }

    #[test]
    fn initial_write_seq_is_nonzero_and_time_seeded() {
        let before = (now_ms() & 0xFFFF_FFFF) as u32;
        let seq = initial_write_seq();
        let after = (now_ms() & 0xFFFF_FFFF) as u32;
        assert_ne!(seq, 0);
        if before <= after {
            assert!(
                seq >= before && seq <= after,
                "seq={seq} not in [{before}, {after}]"
            );
        } else {
            // Wrapped across u32 boundary during the test call.
            assert!(seq >= before || seq <= after);
        }
    }

    #[test]
    fn read_quorum_overlaps_write_quorum() {
        let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
        assert_eq!(read_quorum(&rep32), 2);
        assert_eq!(full_replica_count(&rep32), 3);
        let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
        assert_eq!(read_quorum(&rep33), 1);
        let rep31 = ProtectionSpec::Replicate { n: 3, w: 1 };
        assert_eq!(read_quorum(&rep31), 3);
        let ec42 = ProtectionSpec::Ec {
            k: 4,
            m: 2,
            stripe_unit: 65536,
        };
        assert_eq!(full_replica_count(&ec42), 6);
        let ulrc = ProtectionSpec::UniformLrc {
            k: 16,
            l: 2,
            g: 3,
            stripe_unit: 4096,
        };
        assert_eq!(full_replica_count(&ulrc), 21);
        assert_eq!(write_quorum(&ulrc), 16);
        assert_eq!(read_quorum(&ulrc), 16);
        assert_eq!(
            ProtectionKey::from(ulrc),
            ProtectionKey::UniformLrc {
                k: 16,
                l: 2,
                g: 3,
                stripe_unit: 4096,
            }
        );
    }

    #[test]
    fn chunk_lane_for_matches_chunk_shard_modulo_lanes() {
        let pg_count = 1024;
        let shard_count = 8;
        let lanes = 4u8;
        for id in 0u128..64 {
            let expected = (chunk_shard(id, pg_count, shard_count) % lanes as usize) as u8;
            assert_eq!(chunk_lane_for(id, pg_count, shard_count, lanes), expected);
            assert_eq!(chunk_lane_for(id, pg_count, shard_count, 1), 0);
            assert_eq!(chunk_lane_for(id, pg_count, shard_count, 0), 0);
        }
    }

    #[test]
    fn route_session_addr_single_port_vs_port_per_lane() {
        let base: SocketAddr = "10.77.0.1:9400".parse().unwrap();
        // Single-port UDP mode keeps the base port for every lane (steered by session_id cBPF).
        for lane in 0u8..4 {
            assert_eq!(route_session_addr(base, lane, false), base);
        }
        // Port-per-lane AF_XDP mode maps lane -> base_port + lane.
        for lane in 0u8..4 {
            assert_eq!(
                route_session_addr(base, lane, true),
                SocketAddr::new(base.ip(), 9400 + lane as u16)
            );
        }
    }

    #[test]
    fn merge_list_chunks_sorts_dedups_and_truncates() {
        let mut chunks = vec![9, 3, 5, 3, 1, 7, 5, 2, 8];
        merge_list_chunks(&mut chunks, 4);
        assert_eq!(chunks, vec![1, 2, 3, 5]);
    }

    #[test]
    fn pg_keyed_placement_cache_reuses_entries_across_1000_chunks() {
        use cnode::map::{
            DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
            PoolPolicy,
        };
        use diskio::{DeviceClass, FlushPolicy};
        use std::collections::BTreeMap;

        let pg_count = 64u64;
        let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
        let mut map = ClusterMap::new(1);
        for i in 1u64..=4 {
            let mut devices = BTreeMap::new();
            devices.insert(
                i,
                DeviceRecord {
                    device_id: i,
                    udp_port: 9000 + i as u16,
                    caps: DriveCaps {
                        device_class: DeviceClass::Nvme,
                        alloc_unit_bytes: 4 * 1024 * 1024,
                        lanes: 4,
                    },
                    shard_count: 64,
                    capacity_bytes: 1_000_000_000,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                },
            );
            map.nodes.insert(
                i,
                NodeRecord {
                    node_id: i,
                    addr: format!("127.0.0.{i}"),
                    failure_domain: FailureDomain(vec![("host".to_string(), format!("host-{i}"))]),
                    state: NodeState::Up,
                    lease_until_ms: 60_000,
                    devices,
                },
            );
        }
        map.pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "default".to_string(),
                pg_count,
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "host".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: prot,
                    allowed_protections: vec![prot],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
            },
        );

        let mut client = AsyncSnodeClient::from_map(map);
        let mut first_idx_by_pg: HashMap<PgId, usize> = HashMap::new();
        for chunk_id in 0u128..1_000 {
            let pg_id = chunk_pg(chunk_id, pg_count);
            let idx = client.resolve_cached_targets(1, chunk_id, &prot, 2).unwrap();
            let first = *first_idx_by_pg.entry(pg_id).or_insert(idx);
            assert_eq!(idx, first, "chunk {chunk_id} (pg {pg_id}) missed cache");
        }
        assert_eq!(first_idx_by_pg.len(), pg_count as usize);
        assert_eq!(client.placement_cache.len(), pg_count as usize);
        assert_eq!(client.placement_cache_index.len(), pg_count as usize);
    }

    #[test]
    fn shared_mux_bearer_reuses_one_socket_across_many_peers() {
        let mut mux_bearers: HashMap<SocketAddr, MuxBearer<BatchIoUring>> = HashMap::new();
        let mut sessions = HashMap::new();
        for i in 0u16..64 {
            let addr: SocketAddr = format!("127.0.0.1:{}", 12000 + i).parse().unwrap();
            let lane = (i % 4) as u8;
            let session = open_shared_session(&mut mux_bearers, addr, lane, false)
                .expect("open shared mux session");
            sessions.insert((addr, lane), session);
        }
        assert_eq!(sessions.len(), 64);
        assert_eq!(
            mux_bearers.len(),
            1,
            "all 64 loopback peers must share a single BatchIoUring socket"
        );
    }

    #[test]
    fn placement_cache_clock_preserves_hot_pgs_across_cold_sweep() {
        use cnode::map::{
            DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
            PoolPolicy,
        };
        use diskio::{DeviceClass, FlushPolicy};
        use std::collections::{BTreeMap, HashSet};

        let pg_count = 1u64 << 20;
        let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
        let mut map = ClusterMap::new(1);
        for i in 1u64..=4 {
            let mut devices = BTreeMap::new();
            devices.insert(
                i,
                DeviceRecord {
                    device_id: i,
                    udp_port: 9000 + i as u16,
                    caps: DriveCaps {
                        device_class: DeviceClass::Nvme,
                        alloc_unit_bytes: 4 * 1024 * 1024,
                        lanes: 4,
                    },
                    shard_count: 64,
                    capacity_bytes: 1_000_000_000,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                },
            );
            map.nodes.insert(
                i,
                NodeRecord {
                    node_id: i,
                    addr: format!("127.0.0.{i}"),
                    failure_domain: FailureDomain(vec![("host".to_string(), format!("host-{i}"))]),
                    state: NodeState::Up,
                    lease_until_ms: 60_000,
                    devices,
                },
            );
        }
        map.pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "default".to_string(),
                pg_count,
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "host".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: prot,
                    allowed_protections: vec![prot],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
            },
        );

        let mut client = AsyncSnodeClient::from_map(map);
        let mut seen_pgs = HashSet::new();
        let mut hot_chunks: Vec<(ChunkId, PgId)> = Vec::new();
        let mut next_chunk = 1u128;

        // Collect 4 hot distinct PGs and insert them.
        while hot_chunks.len() < 4 {
            let pg = chunk_pg(next_chunk, pg_count);
            if seen_pgs.insert(pg) {
                client.resolve_cached_targets(1, next_chunk, &prot, 2).unwrap();
                hot_chunks.push((next_chunk, pg));
            }
            next_chunk += 1;
        }
        let hot_slots: Vec<usize> = hot_chunks
            .iter()
            .map(|&(chunk, _)| client.resolve_cached_targets(1, chunk, &prot, 2).unwrap())
            .collect();

        // Fill remaining capacity with cold PGs.
        while client.placement_cache.len() < PLACEMENT_CACHE_CAP {
            let pg = chunk_pg(next_chunk, pg_count);
            if seen_pgs.insert(pg) {
                client.resolve_cached_targets(1, next_chunk, &prot, 2).unwrap();
            }
            next_chunk += 1;
        }

        // Sweep 2 * PLACEMENT_CACHE_CAP cold PGs, re-referencing the hot PGs
        // once per half-revolution so CLOCK gives them second-chance protection.
        let total_cold = 2 * PLACEMENT_CACHE_CAP;
        let refresh_stride = PLACEMENT_CACHE_CAP / 2;
        let mut swept = 0usize;
        let mut first_cold_pg = None;
        while swept < total_cold {
            let pg = chunk_pg(next_chunk, pg_count);
            next_chunk += 1;
            if !seen_pgs.insert(pg) {
                continue;
            }
            if first_cold_pg.is_none() {
                first_cold_pg = Some(pg);
            }
            client
                .resolve_cached_targets(1, next_chunk - 1, &prot, 2)
                .unwrap();
            swept += 1;
            if swept % refresh_stride == 0 {
                for &(chunk, _) in &hot_chunks {
                    client.resolve_cached_targets(1, chunk, &prot, 2).unwrap();
                }
            }
        }

        // Every hot PG must still live at its original slot.
        for (&(chunk, pg), &expected_slot) in hot_chunks.iter().zip(hot_slots.iter()) {
            let key = PlacementCacheKey {
                pool_id: 1,
                pg_id: pg,
                protection: prot.into(),
            };
            assert_eq!(
                client.placement_cache_index.get(&key).copied(),
                Some(expected_slot),
                "hot pg {pg} (chunk {chunk}) must survive 2 * cap cold sweep"
            );
        }

        // Early cold PG must have been evicted.
        let cold_key = PlacementCacheKey {
            pool_id: 1,
            pg_id: first_cold_pg.unwrap(),
            protection: prot.into(),
        };
        assert!(!client.placement_cache_index.contains_key(&cold_key));
    }

    #[test]
    fn session_clock_eviction_preserves_referenced_and_protected_sessions() {
        let keys: Vec<SessionKey> = (0u16..4)
            .map(|i| (format!("127.0.0.1:{}", 13000 + i).parse().unwrap(), 0))
            .collect();

        let mut sessions: HashMap<SessionKey, u32> = HashMap::new();
        let mut ring: Vec<(SessionKey, bool)> = Vec::new();
        let mut ring_index: HashMap<SessionKey, usize> = HashMap::new();
        let mut hand = 0usize;

        for (i, &k) in keys.iter().enumerate() {
            sessions.insert(k, i as u32);
            ring_index.insert(k, ring.len());
            ring.push((k, false));
        }

        // keys[0] is protected, keys[1] is hot (referenced), keys[2] is idle.
        let hot_pos = ring_index[&keys[1]];
        ring[hot_pos].1 = true;
        let evicted =
            clock_evict_session(&mut sessions, &mut ring, &mut ring_index, &mut hand, &[keys[0]]);
        assert_eq!(evicted, Some(keys[2]));
        assert!(sessions.contains_key(&keys[0]));
        assert!(sessions.contains_key(&keys[1]));
        let hot_pos_after = ring_index[&keys[1]];
        assert!(
            !ring[hot_pos_after].1,
            "second-chance pass must clear referenced bit on skipped session"
        );
        assert!(sessions.contains_key(&keys[3]));
        assert_eq!(ring.len(), 3);
        assert_eq!(ring_index.len(), 3);

        // Next eviction with no protected keys evicts idle keys[3] before keys[0].
        let evicted2 = clock_evict_session(&mut sessions, &mut ring, &mut ring_index, &mut hand, &[]);
        assert_eq!(evicted2, Some(keys[3]));
        assert_eq!(ring.len(), 2);
        assert_eq!(ring_index.len(), 2);

        // With all remaining keys protected, eviction returns None cleanly.
        let evicted3 = clock_evict_session(
            &mut sessions,
            &mut ring,
            &mut ring_index,
            &mut hand,
            &[keys[0], keys[1]],
        );
        assert_eq!(evicted3, None);
        assert_eq!(sessions.len(), 2);
    }

    #[test]
    fn get_replicated_returns_quorum_not_reached_when_under_r_quorum() {
        use cnode::map::{FailureDomain, NodeRecord, NodeState, Pool, PoolPolicy};
        use shinkansen::bearer::BatchIoUring;
        use shinkansen::client::Session;
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
        use shinkansen::transport::Budget;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        use std::time::Duration;

        struct OkGetHandler {
            ok_sent: Arc<AtomicBool>,
        }
        impl RpcHandler for OkGetHandler {
            fn tag(&self) -> u8 {
                OP_POOL_GET
            }
            fn name(&self) -> &'static str {
                "ok_get"
            }
            fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
                self.ok_sent.store(true, Ordering::Release);
                let body = encode_versioned_data(1, 1, b"ok");
                HandlerOutcome::Reply(Reply::ok(body))
            }
        }

        struct ErrGetHandler {
            ok_sent: Arc<AtomicBool>,
        }
        impl RpcHandler for ErrGetHandler {
            fn tag(&self) -> u8 {
                OP_POOL_GET
            }
            fn name(&self) -> &'static str {
                "err_get"
            }
            fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
                let deadline = std::time::Instant::now() + Duration::from_millis(200);
                while !self.ok_sent.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                HandlerOutcome::Reply(Reply::err(1, "boom"))
            }
        }

        struct UnchangedMapHandler;
        impl RpcHandler for UnchangedMapHandler {
            fn tag(&self) -> u8 {
                cnode::wire::OP_GET_MAP
            }
            fn name(&self) -> &'static str {
                "get_map"
            }
            fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
                let body = cnode::capnp_codec::GetMapResp {
                    map_epoch: 1,
                    body: cnode::capnp_codec::GetMapBody::Unchanged,
                }
                .to_capnp();
                HandlerOutcome::Reply(Reply::ok(body))
            }
        }

        fn spawn_stub(
            ok: bool,
            ok_sent: Arc<AtomicBool>,
        ) -> (SocketAddr, Arc<AtomicBool>, std::thread::JoinHandle<()>) {
            let local: SocketAddr = "127.0.0.1:0".parse().unwrap();
            let frame_size = 65_507;
            let bearer = BatchIoUring::bind(local, frame_size).unwrap();
            let addr = bearer.local_addr();
            let mut srv = Session::server(bearer, Budget::new(8, frame_size));
            srv.add_handler(Box::new(UnchangedMapHandler));
            if ok {
                srv.add_handler(Box::new(OkGetHandler { ok_sent }));
            } else {
                srv.add_handler(Box::new(ErrGetHandler { ok_sent }));
            }
            let stop = Arc::new(AtomicBool::new(false));
            let stop_c = stop.clone();
            let h = std::thread::spawn(move || {
                let mut events = Vec::new();
                while !stop_c.load(Ordering::Relaxed) {
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64;
                    events.clear();
                    srv.poll_into(now_ms, &mut events);
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
            (addr, stop, h)
        }

        // n=3, w=2 => r_quorum = 2. Only 1 replica replies OK; 2 reply error.
        let ok_sent = Arc::new(AtomicBool::new(false));
        let (a1, s1, h1) = spawn_stub(true, ok_sent.clone());
        let (a2, s2, h2) = spawn_stub(false, ok_sent.clone());
        let (a3, s3, h3) = spawn_stub(false, ok_sent);

        let mut map = ClusterMap::new(1);
        map.map_epoch = 1;
        for (id, addr) in [(1u64, a1), (2u64, a2), (3u64, a3)] {
            let mut devices = std::collections::BTreeMap::new();
            devices.insert(
                id,
                cnode::map::DeviceRecord {
                    device_id: id,
                    udp_port: addr.port(),
                    caps: cnode::map::DriveCaps {
                        device_class: diskio::DeviceClass::Nvme,
                        alloc_unit_bytes: 4 * 1024 * 1024,
                        lanes: 1,
                    },
                    shard_count: 1,
                    capacity_bytes: 1_000_000_000,
                    used_bytes: 0,
                    state: cnode::map::DeviceState::In,
                    rdma: None,
                },
            );
            map.nodes.insert(
                id,
                NodeRecord {
                    node_id: id,
                    addr: addr.to_string(),
                    failure_domain: FailureDomain::default(),
                    state: NodeState::Up,
                    lease_until_ms: u64::MAX,
                    devices,
                },
            );
        }
        map.pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "p1".to_string(),
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: String::new(),
                    flush_policy: diskio::FlushPolicy::None,
                    default_protection: ProtectionSpec::Replicate { n: 3, w: 2 },
                    allowed_protections: vec![ProtectionSpec::Replicate { n: 3, w: 2 }],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
                pg_count: 1,
            },
        );

        let anchor = cnode::wire::Anchor {
            cluster_uuid: 1,
            peers: vec![cnode::wire::AnchorPeer {
                id: 1,
                addr: a1.to_string(),
            }],
            auth_token: None,
        };
        let mut client = SnodeClient::from_map_for_test(&anchor, map)
            .with_timeout_ms(2000);
        let err = client
            .get_replicated(1, 1, &ProtectionSpec::Replicate { n: 3, w: 2 })
            .expect_err("1/2 replies must fail with QuorumNotReached");
        assert!(
            matches!(
                err,
                SnodeClientError::QuorumNotReached { acked: 1, need: 2, .. }
            ),
            "expected QuorumNotReached {{ acked: 1, need: 2 }}, got {err:?}"
        );

        for (s, h) in [(s1, h1), (s2, h2), (s3, h3)] {
            s.store(true, Ordering::Relaxed);
            let _ = h.join();
        }
    }

    #[test]
    fn list_all_pool_chunks_fails_closed_on_down_node() {
        let mut map = ClusterMap::new(1);
        map.map_epoch = 1;
        let pool_id = 7;
        map.pools.insert(
            pool_id,
            cnode::map::Pool {
                pool_id,
                name: "p".into(),
                policy: cnode::map::PoolPolicy {
                    device_class: Some(diskio::DeviceClass::Nvme),
                    failure_domain_level: String::new(),
                    flush_policy: diskio::FlushPolicy::None,
                    default_protection: ProtectionSpec::Replicate { n: 1, w: 1 },
                    allowed_protections: vec![ProtectionSpec::Replicate { n: 1, w: 1 }],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
                pg_count: 1,
            },
        );
        let mut devices = std::collections::BTreeMap::new();
        devices.insert(
            10,
            cnode::map::DeviceRecord {
                device_id: 10,
                udp_port: 19001,
                caps: cnode::map::DriveCaps {
                    device_class: diskio::DeviceClass::Nvme,
                    alloc_unit_bytes: 4 * 1024 * 1024,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1 << 30,
                used_bytes: 0,
                state: cnode::map::DeviceState::In,
                rdma: None,
            },
        );
        map.nodes.insert(
            1,
            cnode::map::NodeRecord {
                node_id: 1,
                addr: "127.0.0.1".into(),
                failure_domain: cnode::map::FailureDomain::default(),
                state: cnode::map::NodeState::Down,
                lease_until_ms: 0,
                devices,
            },
        );

        let anchor = cnode::wire::Anchor {
            cluster_uuid: 1,
            peers: vec![cnode::wire::AnchorPeer {
                id: 1,
                addr: "127.0.0.1:19999".into(),
            }],
            auth_token: None,
        };
        let mut client = SnodeClient::from_map_for_test(&anchor, map);
        let err = client
            .list_all_pool_chunks(pool_id)
            .expect_err("Down node with non-Out matching device must fail closed");
        assert!(
            matches!(err, SnodeClientError::AllReplicasFailed { .. }),
            "expected AllReplicasFailed, got {err:?}"
        );
    }

    #[test]
    fn pool_list_cursor_advances_across_256_carry_and_rejects_non_monotonic() {
        assert_eq!(next_pool_list_cursor(0, 255).unwrap(), Some(256));
        assert_eq!(next_pool_list_cursor(255, 255).unwrap(), Some(256));
        assert_eq!(next_pool_list_cursor(256, 256).unwrap(), Some(257));
        assert_eq!(next_pool_list_cursor(256, ChunkId::MAX).unwrap(), None);
        assert!(matches!(
            next_pool_list_cursor(256, 255),
            Err(SnodeClientError::MalformedResponse(
                "non-monotonic OP_POOL_LIST page"
            ))
        ));
        assert!(matches!(
            next_pool_list_cursor(10, 0),
            Err(SnodeClientError::MalformedResponse(
                "non-monotonic OP_POOL_LIST page"
            ))
        ));
    }

    #[test]
    fn get_range_phase2_prefers_phase1_winning_versioned_replica() {
        let stale: SessionKey = ("127.0.0.1:10001".parse().unwrap(), 0);
        let fresh: SessionKey = ("127.0.0.1:10002".parse().unwrap(), 0);

        let stale_probe = b"unversioned-long-probe-data".to_vec();
        let fresh_probe = encode_versioned_data(2, 7, b"new");
        let (hdr_len, winners) =
            select_range_probe_winners(&[(stale, stale_probe), (fresh, fresh_probe)])
                .expect("winners");
        assert_eq!(hdr_len, VERSION_HEADER_LEN);
        assert_eq!(winners, vec![fresh]);

        // Phase 2: stale replica returns a longer body; fresh winner returns shorter.
        let picked = select_phase2_range_body(
            vec![
                (stale, b"stale-longer-body".to_vec()),
                (fresh, b"short".to_vec()),
            ],
            &winners,
        )
        .expect("picked");
        assert_eq!(picked, b"short");

        // Fallback: if no Phase 1 winner replied in Phase 2, pick longest available.
        let fallback = select_phase2_range_body(
            vec![
                (stale, b"stale-longer-body".to_vec()),
                (("127.0.0.1:10003".parse().unwrap(), 0), b"tiny".to_vec()),
            ],
            &winners,
        )
        .expect("fallback");
        assert_eq!(fallback, b"stale-longer-body");
    }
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
