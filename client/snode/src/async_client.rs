//! Non-blocking, sans-sleep async client for pool-aware `snode` RPCs.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use cnode::map::{ChunkId, ClusterMap, PoolId, ProtectionSpec};
use cnode::placement::chunk_pg;
use cnode::wire::Anchor;
use morze_cnode_client::CnodeClient;
use morze_ec::{
    decode_stripe, encode_stripe, parse_shard_header, reconstruct_ulrc_local_shard, EcCodec,
    RsCodec, UniformCauchyLrcCodec,
};
use shinkansen::bearer::{BatchIoUring, Bearer, MuxBearer, QueueBearer};
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::config::Limits;
use shinkansen::rpc::dispatch::{Event, Reply, CODE_NOT_FOUND};
use shinkansen::transport::Budget;

use crate::{
    decode_u64_reply, decode_versioned_offset, encode_key_payload, encode_put_payload,
    full_replica_count, initial_write_seq, open_shared_session_on_ring, place_chunk_or_degraded,
    read_quorum, resolve_target_addr, route_session_addr, target_lane, write_append_payload,
    write_get_range_payload, write_key_payload, write_quorum, write_versioned_put_payload,
    PlacementCacheKey, SessionKey, SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED,
    CODE_STALE_EPOCH, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, DEFAULT_TIMEOUT_MS, OP_POOL_APPEND,
    OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE, OP_POOL_PUT, OP_POOL_SEAL,
    PLACEMENT_CACHE_CAP, VERSION_HEADER_LEN,
};

const STREAM_THRESHOLD_BYTES: usize = 8192;
const MAX_PEERS: usize = 256;

/// Opaque identifier for an in-flight asynchronous `snode` operation.
pub type AsyncSnodeOpId = u64;

/// Completion record returned by [`AsyncSnodeClient::poll_into`].
#[derive(Debug)]
pub struct AsyncSnodeCompletion {
    pub op_id: AsyncSnodeOpId,
    pub outcome: AsyncSnodeOutcome,
}

/// Terminal outcome for an asynchronous `snode` operation.
#[derive(Debug)]
pub enum AsyncSnodeOutcome {
    AppendOk { new_len: u64, degraded: bool },
    PutOk { acked: usize, degraded: bool },
    GetOk { data: Vec<u8> },
    SealOk { final_len: u64 },
    DeleteOk { acked: usize },
    Error(SnodeClientError),
}

struct PeerState<B: Bearer<Peer = SocketAddr>> {
    session: Session<MuxBearer<B>>,
    pending: VecDeque<(AsyncSnodeOpId, usize)>,
    in_flight: HashMap<u64, (AsyncSnodeOpId, usize)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OpKind {
    AppendReplicated,
    PutReplicated,
    PutEc { k: u8, m: u8 },
    PutUlrc { k: u8, l: u8, g: u8 },
    GetReplicated,
    GetRangeReplicated { strip_header: bool, max_len: u32 },
    GetRangeProbe {
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    },
    GetEc { k: u8, m: u8 },
    GetUlrc { k: u8, l: u8, g: u8 },
    SealReplicated,
    DeleteReplicated,
    DeleteEc { k: u8, m: u8 },
    DeleteUlrc { k: u8, l: u8, g: u8 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotState {
    Pending,
    InFlight(u64),
    Done,
}

struct OpSlot {
    addr: SessionKey,
    state: SlotState,
    /// Optional per-slot payload (used by EC PUT shards).
    payload: Option<Vec<u8>>,
    stream_buf: Vec<u8>,
}

/// Typed two-phase state machine for replicated byte-range reads.
///
/// Phase 1 (`Probing`) records the winning `(epoch, seq)` slots whose header
/// format matches the newest replica. Transitioning to Phase 2 (`Fetching`)
/// consumes `winning_slots` directly so Phase 2 can never ignore Phase 1 winners.
#[derive(Debug, Default)]
enum RangeFetchPhase {
    #[default]
    None,
    Probing {
        best: Option<((u64, u32), usize, usize)>,
        winning_slots: Vec<usize>,
    },
    Fetching {
        winning_slots: Vec<usize>,
        best: Option<Bytes>,
        best_from_winner: bool,
    },
}

struct OpState {
    kind: OpKind,
    op_code: u8,
    chunk_id: ChunkId,
    epoch: u64,
    need: usize,
    full_n: usize,
    target_count: usize,
    deadline_ms: u64,
    shared_payload: Vec<u8>,
    slots: Vec<OpSlot>,
    acked: usize,
    remaining: usize,
    max_len: u64,
    degraded: bool,
    last_error: String,
    last_status_code: Option<u16>,
    priority_rpc_error: Option<(u16, String)>,
    not_found_error: Option<(u16, String)>,
    versioned_reads: Vec<((u64, u32), Bytes)>,
    range_phase: RangeFetchPhase,
    ec_shards: Vec<Option<Vec<u8>>>,
}

impl OpState {
    fn record_rpc_error(&mut self, code: u16, message: String) {
        self.degraded = true;
        self.last_status_code = Some(code);
        if code == CODE_STALE_EPOCH {
            self.last_error = format!("stale epoch (code={code:#x})");
            return;
        }
        if matches!(code, CODE_SEALED | CODE_OFFSET_MISMATCH) {
            self.priority_rpc_error = Some((code, message.clone()));
        } else if code == CODE_NOT_FOUND && self.not_found_error.is_none() {
            self.not_found_error = Some((code, message.clone()));
        }
        self.last_error = SnodeClientError::Rpc { code, message }.to_string();
    }

    fn slot_payload(&self, slot_idx: usize) -> &[u8] {
        self.slots[slot_idx]
            .payload
            .as_deref()
            .unwrap_or(&self.shared_payload)
    }

    fn is_read(&self) -> bool {
        matches!(
            self.kind,
            OpKind::GetReplicated
                | OpKind::GetRangeReplicated { .. }
                | OpKind::GetRangeProbe { .. }
                | OpKind::GetEc { .. }
                | OpKind::GetUlrc { .. }
        )
    }

    fn quorum_error(&self, timeout_ms: u64) -> SnodeClientError {
        if let Some((code, message)) = &self.priority_rpc_error {
            return SnodeClientError::Rpc {
                code: *code,
                message: message.clone(),
            };
        }
        if let Some((code, message)) = &self.not_found_error {
            if self.acked == 0 || !self.is_read() {
                return SnodeClientError::Rpc {
                    code: *code,
                    message: message.clone(),
                };
            }
        }
        let last_error = if self.last_error.is_empty() {
            SnodeClientError::Timeout(timeout_ms).to_string()
        } else {
            self.last_error.clone()
        };
        if self.is_read() && self.acked == 0 {
            SnodeClientError::AllReplicasFailed {
                chunk_id: self.chunk_id,
                last_error,
                last_status_code: self.last_status_code,
            }
        } else {
            SnodeClientError::QuorumNotReached {
                acked: self.acked,
                need: self.need,
                last_error,
                last_status_code: self.last_status_code,
            }
        }
    }

    fn finalize_success(&mut self) -> AsyncSnodeOutcome {
        match self.kind {
            OpKind::AppendReplicated => AsyncSnodeOutcome::AppendOk {
                new_len: self.max_len,
                degraded: self.degraded || self.target_count < self.full_n,
            },
            OpKind::PutReplicated | OpKind::PutEc { .. } | OpKind::PutUlrc { .. } => {
                AsyncSnodeOutcome::PutOk {
                    acked: self.acked,
                    degraded: self.degraded || self.target_count < self.full_n,
                }
            }
            OpKind::GetReplicated => {
                let reads = std::mem::take(&mut self.versioned_reads);
                match reads
                    .into_iter()
                    .max_by_key(|((epoch, seq), data)| (*epoch, *seq, data.len()))
                {
                    Some((_, data)) => AsyncSnodeOutcome::GetOk {
                        data: Vec::from(data),
                    },
                    None => AsyncSnodeOutcome::Error(SnodeClientError::AllReplicasFailed {
                        chunk_id: self.chunk_id,
                        last_error: self.last_error.clone(),
                        last_status_code: self.last_status_code,
                    }),
                }
            }
            OpKind::GetRangeReplicated { max_len, .. } => {
                let best = match &mut self.range_phase {
                    RangeFetchPhase::Fetching { best, .. } => best.take(),
                    _ => None,
                };
                match best {
                    Some(data) => {
                        let mut out = Vec::from(data);
                        out.truncate(max_len as usize);
                        AsyncSnodeOutcome::GetOk { data: out }
                    }
                    None => AsyncSnodeOutcome::Error(SnodeClientError::AllReplicasFailed {
                        chunk_id: self.chunk_id,
                        last_error: self.last_error.clone(),
                        last_status_code: self.last_status_code,
                    }),
                }
            }
            OpKind::GetRangeProbe { .. } => {
                AsyncSnodeOutcome::Error(SnodeClientError::AllReplicasFailed {
                    chunk_id: self.chunk_id,
                    last_error: "range header probe did not transition".to_string(),
                    last_status_code: self.last_status_code,
                })
            }
            OpKind::GetEc { k, m } => match RsCodec::new(k, m) {
                Ok(codec) => match decode_stripe(&codec, &self.ec_shards) {
                    Ok(data) => AsyncSnodeOutcome::GetOk { data },
                    Err(e) => AsyncSnodeOutcome::Error(SnodeClientError::Ec(e)),
                },
                Err(e) => AsyncSnodeOutcome::Error(SnodeClientError::Ec(e)),
            },
            OpKind::GetUlrc { k, l, g } => match UniformCauchyLrcCodec::new(k, l, g) {
                Ok(codec) => {
                    let need = k as usize;
                    // Fast path: if any local group is missing exactly 1 data shard
                    // and has all local sibling helpers, recover it via pure XOR first.
                    for grp in 0..(l as usize) {
                        let missing: Vec<usize> = (0..need)
                            .filter(|&i| codec.group_of(i) == grp && self.ec_shards[i].is_none())
                            .collect();
                        if missing.len() == 1 {
                            let missing_idx = missing[0];
                            let helper_indices = codec.local_helpers_for(missing_idx);
                            if helper_indices
                                .iter()
                                .all(|&h| self.ec_shards.get(h).and_then(|s| s.as_ref()).is_some())
                            {
                                let helpers: Vec<(usize, &[u8])> = helper_indices
                                    .iter()
                                    .map(|&h| (h, self.ec_shards[h].as_deref().unwrap()))
                                    .collect();
                                if let Ok(recovered) =
                                    reconstruct_ulrc_local_shard(&codec, missing_idx, &helpers)
                                {
                                    self.ec_shards[missing_idx] = Some(recovered);
                                }
                            }
                        }
                    }
                    match decode_stripe(&codec, &self.ec_shards) {
                        Ok(data) => AsyncSnodeOutcome::GetOk { data },
                        Err(e) => AsyncSnodeOutcome::Error(SnodeClientError::Ec(e)),
                    }
                }
                Err(e) => AsyncSnodeOutcome::Error(SnodeClientError::Ec(e)),
            },
            OpKind::SealReplicated => AsyncSnodeOutcome::SealOk {
                final_len: self.max_len,
            },
            OpKind::DeleteReplicated | OpKind::DeleteEc { .. } | OpKind::DeleteUlrc { .. } => {
                AsyncSnodeOutcome::DeleteOk { acked: self.acked }
            }
        }
    }

    fn apply_ok_reply(&mut self, slot_idx: usize, body: Bytes) {
        match self.kind {
            OpKind::AppendReplicated | OpKind::SealReplicated => match decode_u64_reply(&body) {
                Ok(len) => {
                    self.max_len = self.max_len.max(len);
                    self.acked += 1;
                }
                Err(e) => {
                    self.degraded = true;
                    self.last_error = e.to_string();
                }
            },
            OpKind::PutReplicated
            | OpKind::PutEc { .. }
            | OpKind::PutUlrc { .. }
            | OpKind::DeleteReplicated
            | OpKind::DeleteEc { .. }
            | OpKind::DeleteUlrc { .. } => {
                self.acked += 1;
            }
            OpKind::GetReplicated => {
                let (ver, offset) = decode_versioned_offset(&body);
                self.versioned_reads.push((ver, body.slice(offset..)));
                self.acked += 1;
            }
            OpKind::GetRangeReplicated { strip_header, .. } => {
                if strip_header {
                    let (ver, hdr_len) = decode_versioned_offset(&body);
                    self.versioned_reads.push((ver, body.slice(hdr_len..)));
                    self.acked += 1;
                    let best = self
                        .versioned_reads
                        .iter()
                        .max_by_key(|((epoch, seq), data)| (*epoch, *seq, data.len()))
                        .map(|(_, data)| data.clone());
                    self.range_phase = RangeFetchPhase::Fetching {
                        winning_slots: Vec::new(),
                        best,
                        best_from_winner: true,
                    };
                } else {
                    if !matches!(self.range_phase, RangeFetchPhase::Fetching { .. }) {
                        self.range_phase = RangeFetchPhase::Fetching {
                            winning_slots: Vec::new(),
                            best: None,
                            best_from_winner: false,
                        };
                    }
                    if let RangeFetchPhase::Fetching {
                        winning_slots,
                        best,
                        best_from_winner,
                    } = &mut self.range_phase
                    {
                        let from_winner = winning_slots.contains(&slot_idx);
                        let replace = match best.as_ref() {
                            None => true,
                            Some(b) => {
                                (from_winner && !*best_from_winner)
                                    || (from_winner == *best_from_winner && body.len() > b.len())
                            }
                        };
                        if replace {
                            *best = Some(body);
                            *best_from_winner = from_winner;
                        }
                    }
                    self.acked += 1;
                }
            }
            OpKind::GetRangeProbe { .. } => {
                let (ver, hdr_len) = decode_versioned_offset(&body);
                let data_len = body.len().saturating_sub(hdr_len);
                let candidate = (ver, data_len, hdr_len);
                if !matches!(self.range_phase, RangeFetchPhase::Probing { .. }) {
                    self.range_phase = RangeFetchPhase::Probing {
                        best: None,
                        winning_slots: Vec::new(),
                    };
                }
                if let RangeFetchPhase::Probing {
                    best,
                    winning_slots,
                } = &mut self.range_phase
                {
                    match *best {
                        None => {
                            *best = Some((ver, hdr_len, data_len));
                            winning_slots.clear();
                            winning_slots.push(slot_idx);
                        }
                        Some((bv, bh, bd)) => {
                            let cur_best = (bv, bd, bh);
                            if candidate > cur_best {
                                *best = Some((ver, hdr_len, data_len));
                                winning_slots.clear();
                                winning_slots.push(slot_idx);
                            } else if ver == bv && hdr_len == bh {
                                winning_slots.push(slot_idx);
                            }
                        }
                    }
                }
                self.acked += 1;
            }
            OpKind::GetEc { k, m } => {
                let total = k as usize + m as usize;
                match parse_shard_header(&body) {
                    Ok(hdr) if hdr.k == k && hdr.m == m && (hdr.shard_idx as usize) < total => {
                        let idx = hdr.shard_idx as usize;
                        if self.ec_shards[idx].is_none() {
                            self.ec_shards[idx] = Some(Vec::from(body));
                            self.acked += 1;
                        }
                    }
                    Ok(hdr) => {
                        self.degraded = true;
                        self.last_error = format!(
                            "unexpected shard geometry RS({},{}) idx={}",
                            hdr.k, hdr.m, hdr.shard_idx
                        );
                    }
                    Err(e) => {
                        self.degraded = true;
                        self.last_error = e.to_string();
                    }
                }
            }
            OpKind::GetUlrc { k, l, g } => {
                let m = g.saturating_add(l);
                let total = k as usize + l as usize + g as usize;
                match parse_shard_header(&body) {
                    Ok(hdr) if hdr.k == k && hdr.m == m && (hdr.shard_idx as usize) < total => {
                        let idx = hdr.shard_idx as usize;
                        if self.ec_shards[idx].is_none() {
                            self.ec_shards[idx] = Some(Vec::from(body));
                            self.acked += 1;
                        }
                    }
                    Ok(hdr) => {
                        self.degraded = true;
                        self.last_error = format!(
                            "unexpected shard geometry ULRC({},{},{}) got MZEC({},{}) idx={}",
                            k, l, g, hdr.k, hdr.m, hdr.shard_idx
                        );
                    }
                    Err(e) => {
                        self.degraded = true;
                        self.last_error = e.to_string();
                    }
                }
            }
        }
    }

    fn ulrc_decodable(&self, k: u8, l: u8, g: u8) -> bool {
        let k_usize = k as usize;
        if self.ec_shards.len() >= k_usize
            && self.ec_shards[..k_usize].iter().all(Option::is_some)
        {
            return true;
        }
        let Ok(codec) = UniformCauchyLrcCodec::new(k, l, g) else {
            return true;
        };
        let avail: Vec<bool> = self.ec_shards.iter().map(Option::is_some).collect();
        (0..k_usize).all(|i| avail[i] || codec.plan_repair(i, &avail).is_some())
    }

    fn take_terminal(&mut self, now_ms: u64, timeout_ms: u64) -> Option<AsyncSnodeOutcome> {
        if self.acked >= self.need {
            if let OpKind::GetUlrc { k, l, g } = self.kind {
                if !self.ulrc_decodable(k, l, g)
                    && self.remaining > 0
                    && now_ms < self.deadline_ms
                {
                    return None;
                }
            }
            return Some(self.finalize_success());
        }
        if self.acked + self.remaining < self.need {
            return Some(AsyncSnodeOutcome::Error(self.quorum_error(timeout_ms)));
        }
        if now_ms >= self.deadline_ms {
            return Some(AsyncSnodeOutcome::Error(self.quorum_error(timeout_ms)));
        }
        None
    }
}

type OpenPeerFn<B> = fn(
    &mut HashMap<SocketAddr, MuxBearer<B>>,
    SocketAddr,
    u8,
    bool,
    Option<&Arc<laneio::Ring>>,
) -> Result<Session<MuxBearer<B>>, SnodeClientError>;

/// Non-blocking, single-threaded, sans-sleep client for pool-aware `snode` RPCs.
///
/// Defaults to `B = BatchIoUring` for direct `io_uring` lane execution (and
/// [`crate::SnodeFiberReactor`]). Instantiate with `B = QueueBearer` via
/// [`AsyncSnodeClient::from_map_sansio`] for pure sans-IO tests or external
/// async runtimes such as Tokio.
pub struct AsyncSnodeClient<B: Bearer<Peer = SocketAddr> = BatchIoUring> {
    map: ClusterMap,
    shared_ring: Option<Arc<laneio::Ring>>,
    mux_bearers: HashMap<SocketAddr, MuxBearer<B>>,
    open_peer: OpenPeerFn<B>,
    peers: HashMap<SessionKey, PeerState<B>>,
    ops: HashMap<AsyncSnodeOpId, OpState>,
    immediate_completions: Vec<AsyncSnodeCompletion>,
    timeout_ms: u64,
    port_per_lane: bool,
    write_seq: u32,
    next_op_id: AsyncSnodeOpId,
    pub(crate) placement_cache: Vec<(PlacementCacheKey, Vec<SessionKey>, bool)>,
    pub(crate) placement_cache_index: HashMap<PlacementCacheKey, usize>,
    placement_cache_epoch: u64,
    placement_cache_next: usize,
    peer_keys_scratch: Vec<SessionKey>,
    target_addrs_scratch: Vec<SessionKey>,
    events_scratch: Vec<Event>,
    evict_scratch: Vec<SessionKey>,
    expired_scratch: Vec<AsyncSnodeOpId>,
    fail_scratch: Vec<(AsyncSnodeOpId, usize)>,
}

impl AsyncSnodeClient<BatchIoUring> {
    /// Construct a client from a cluster [`Anchor`], fetching the initial [`ClusterMap`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let map = cnode.get_map(0)?;
        Ok(Self::from_map(map))
    }

    /// Construct a client from an already-fetched [`ClusterMap`].
    pub fn from_map(map: ClusterMap) -> Self {
        Self::from_map_inner(map, None, open_shared_session_on_ring)
    }

    /// Construct a client from an already-fetched [`ClusterMap`] whose lazily
    /// opened mux bearers share the caller-owned [`laneio::Ring`].
    ///
    /// RX/TX SQEs submitted by those bearers are tagged with
    /// [`laneio::DOMAIN_NETWORK`], leaving `DOMAIN_TCP` and `DOMAIN_DEVICE`
    /// completions parked on the same ring undisturbed.
    pub fn from_map_on_ring(map: ClusterMap, ring: Arc<laneio::Ring>) -> Self {
        Self::from_map_inner(map, Some(ring), open_shared_session_on_ring)
    }
}

fn open_queue_session(
    mux_bearers: &mut HashMap<SocketAddr, MuxBearer<QueueBearer>>,
    target: SocketAddr,
    lane_id: u8,
    port_per_lane: bool,
    _shared_ring: Option<&Arc<laneio::Ring>>,
) -> Result<Session<MuxBearer<QueueBearer>>, SnodeClientError> {
    let dest = route_session_addr(target, lane_id, port_per_lane);
    let bind_addr = morze_client_core::bind_addr_for(dest);
    let mux = mux_bearers
        .get(&bind_addr)
        .expect("QueueBearer mux pre-inserted by from_map_sansio");
    let mut session = Session::client(mux.slot(), Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU), dest);
    let mut limits = Limits::default();
    limits.max_outstanding_smalls = 256;
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    if !port_per_lane {
        session.set_target_lane(lane_id as usize);
    }
    Ok(session)
}

impl AsyncSnodeClient<QueueBearer> {
    /// Construct a pure sans-IO `AsyncSnodeClient` backed by an in-memory
    /// [`QueueBearer`] with the given per-direction queue capacity.
    pub fn from_map_sansio(map: ClusterMap, max_queue_len: usize) -> Self {
        let mut client = Self::from_map_inner(map, None, open_queue_session);
        let v4_bind: SocketAddr = "0.0.0.0:0".parse().expect("valid v4 bind");
        let v4_loop: SocketAddr = "127.0.0.1:0".parse().expect("valid v4 loop");
        let v6_bind: SocketAddr = "[::]:0".parse().expect("valid v6 bind");
        let v6_loop: SocketAddr = "[::1]:0".parse().expect("valid v6 loop");
        let mux = MuxBearer::new(QueueBearer::new(65_507, max_queue_len));
        client.mux_bearers.insert(v4_loop, mux.slot());
        client.mux_bearers.insert(v4_bind, mux.slot());
        client.mux_bearers.insert(v6_loop, mux.slot());
        client.mux_bearers.insert(v6_bind, mux);
        client
    }

    /// Push one inbound datagram received from a socket or test harness.
    pub fn push_rx(&mut self, peer: SocketAddr, data: Vec<u8>) -> bool {
        if let Some(mux) = self.mux_bearers.values().next() {
            mux.with_inner(|q| q.push_rx(peer, data))
        } else {
            false
        }
    }

    /// Pop the oldest outbound datagram produced by the client.
    pub fn pop_tx(&mut self) -> Option<(SocketAddr, Vec<u8>)> {
        self.mux_bearers
            .values()
            .next()
            .and_then(|mux| mux.with_inner(QueueBearer::pop_tx))
    }

    /// Drain all queued outbound datagrams into `out`.
    pub fn drain_tx(&mut self, out: &mut Vec<(SocketAddr, Vec<u8>)>) {
        if let Some(mux) = self.mux_bearers.values().next() {
            mux.with_inner(|q| q.drain_tx(out));
        }
    }

    /// Earliest `now_ms` deadline across all in-flight operations, if any.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.ops.values().map(|o| o.deadline_ms).min()
    }
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    fn from_map_inner(
        map: ClusterMap,
        shared_ring: Option<Arc<laneio::Ring>>,
        open_peer: OpenPeerFn<B>,
    ) -> Self {
        let map_epoch = map.map_epoch;
        Self {
            map,
            shared_ring,
            mux_bearers: HashMap::new(),
            open_peer,
            peers: HashMap::new(),
            ops: HashMap::new(),
            immediate_completions: Vec::new(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            port_per_lane: false,
            write_seq: initial_write_seq(),
            next_op_id: 1,
            placement_cache: Vec::new(),
            placement_cache_index: HashMap::new(),
            placement_cache_epoch: map_epoch,
            placement_cache_next: 0,
            peer_keys_scratch: Vec::new(),
            target_addrs_scratch: Vec::new(),
            events_scratch: Vec::new(),
            evict_scratch: Vec::new(),
            expired_scratch: Vec::new(),
            fail_scratch: Vec::new(),
        }
    }

    /// Set the per-operation timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Enable port-per-lane routing (`base_port + lane_id`) for AF_XDP servers.
    pub fn with_port_per_lane(mut self, port_per_lane: bool) -> Self {
        self.port_per_lane = port_per_lane;
        self
    }

    /// Return the currently cached [`ClusterMap`].
    pub fn map(&self) -> &ClusterMap {
        &self.map
    }

    /// Replace the cached [`ClusterMap`], invalidating the placement cache if epoch changed.
    pub fn update_map(&mut self, map: ClusterMap) {
        if map.map_epoch != self.placement_cache_epoch {
            self.placement_cache.clear();
            self.placement_cache_index.clear();
            self.placement_cache_next = 0;
            self.placement_cache_epoch = map.map_epoch;
        }
        self.map = map;
    }

    /// Return the caller-owned shared [`laneio::Ring`], if constructed via
    /// [`AsyncSnodeClient::from_map_on_ring`].
    pub fn shared_ring(&self) -> Option<&Arc<laneio::Ring>> {
        self.shared_ring.as_ref()
    }

    /// Number of currently in-flight operations.
    pub fn in_flight(&self) -> usize {
        self.ops.len() + self.immediate_completions.len()
    }

    /// Number of shared bearers currently bound by this client.
    pub fn shared_bearer_count(&self) -> usize {
        self.mux_bearers.len()
    }

    /// Number of open peer sessions multiplexed across the shared bearer(s).
    pub fn peer_session_count(&self) -> usize {
        self.peers.len()
    }

    /// Submit a replicated raw append (`OP_POOL_APPEND`).
    #[allow(clippy::too_many_arguments)]
    pub fn submit_append_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let need = write_quorum(prot);
        let full_n = full_replica_count(prot);
        let mut payload = Vec::with_capacity(28 + data.len());
        write_append_payload(&mut payload, pool_id, chunk_id, offset, data);
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::AppendReplicated,
            OP_POOL_APPEND,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a protected PUT (`OP_POOL_PUT`), dispatching on replicate vs EC.
    pub fn submit_put_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        match *prot {
            ProtectionSpec::Replicate { .. } => {
                self.write_seq = self.write_seq.wrapping_add(1);
                let seq = self.write_seq;
                let need = write_quorum(prot);
                let full_n = full_replica_count(prot);
                let epoch = self.map.map_epoch;
                let mut payload = Vec::with_capacity(36 + data.len());
                write_versioned_put_payload(&mut payload, pool_id, chunk_id, epoch, seq, data);
                self.submit_uniform_op(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::PutReplicated,
                    OP_POOL_PUT,
                    need,
                    full_n,
                    payload,
                    now_ms,
                )
            }
            ProtectionSpec::Ec { k, m, .. } => {
                let codec = RsCodec::new(k, m)?;
                let shards = encode_stripe(&codec, data)?;
                self.submit_striped_put(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::PutEc { k, m },
                    k as usize,
                    k as usize + m as usize,
                    &shards,
                    now_ms,
                )
            }
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                let codec = UniformCauchyLrcCodec::new(k, l, g)?;
                let shards = encode_stripe(&codec, data)?;
                self.submit_striped_put(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::PutUlrc { k, l, g },
                    k as usize,
                    codec.total_shards(),
                    &shards,
                    now_ms,
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_striped_put(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        kind: OpKind,
        need: usize,
        full_n: usize,
        shards: &[Vec<u8>],
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, prot, need)?;
        let target_count = self.placement_cache[cache_idx].1.len().min(full_n);
        self.target_addrs_scratch.clear();
        self.target_addrs_scratch
            .extend_from_slice(&self.placement_cache[cache_idx].1[..target_count]);
        let op_id = self.alloc_op_id();
        let epoch = self.map.map_epoch;
        let deadline_ms = now_ms.saturating_add(self.timeout_ms);

        let mut slots = Vec::with_capacity(target_count);
        let mut last_error = String::new();
        for i in 0..target_count {
            let addr = self.target_addrs_scratch[i];
            if let Err(e) = self.ensure_peer(addr) {
                last_error = e.to_string();
                continue;
            }
            let slot_idx = slots.len();
            let payload = encode_put_payload(pool_id, chunk_id, &shards[i]);
            slots.push(OpSlot {
                addr,
                state: SlotState::Pending,
                payload: Some(payload),
                stream_buf: Vec::new(),
            });
            self.peers
                .get_mut(&addr)
                .expect("peer initialized")
                .pending
                .push_back((op_id, slot_idx));
        }

        let remaining = slots.len();
        if remaining < need {
            self.discard_pending_for(op_id);
            return Err(SnodeClientError::QuorumNotReached {
                acked: 0,
                need,
                last_error,
                last_status_code: None,
            });
        }

        self.ops.insert(
            op_id,
            OpState {
                kind,
                op_code: OP_POOL_PUT,
                chunk_id,
                epoch,
                need,
                full_n,
                target_count,
                deadline_ms,
                shared_payload: Vec::new(),
                slots,
                acked: 0,
                remaining,
                max_len: 0,
                degraded: target_count < full_n || remaining < target_count,
                last_error,
                last_status_code: None,
                priority_rpc_error: None,
                not_found_error: None,
                versioned_reads: Vec::new(),
                range_phase: RangeFetchPhase::None,
                ec_shards: Vec::new(),
            },
        );
        self.flush_op_peers(op_id, now_ms);
        Ok(op_id)
    }

    /// Submit a replicated byte-range GET (`OP_POOL_GET_RANGE`).
    ///
    /// Transparently skips the 16-byte `MZVR` version header written by
    /// `put_replicated` while leaving unversioned `append_replicated` chunks
    /// untouched.
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_range_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        if !matches!(prot, ProtectionSpec::Replicate { .. }) {
            return Err(SnodeClientError::Submit(format!(
                "submit_get_range_replicated only supports ProtectionSpec::Replicate, got {prot:?}"
            )));
        }
        if len == 0 {
            let op_id = self.next_op_id;
            self.next_op_id = self.next_op_id.wrapping_add(1).max(1);
            self.immediate_completions.push(AsyncSnodeCompletion {
                op_id,
                outcome: AsyncSnodeOutcome::GetOk { data: Vec::new() },
            });
            return Ok(op_id);
        }
        let need = read_quorum(prot);
        let full_n = full_replica_count(prot);
        let mut payload = Vec::with_capacity(32);
        if offset == 0 {
            let fetch_len = len.saturating_add(VERSION_HEADER_LEN as u32);
            write_get_range_payload(&mut payload, pool_id, chunk_id, 0, fetch_len);
            return self.submit_uniform_op(
                pool_id,
                chunk_id,
                prot,
                OpKind::GetRangeReplicated {
                    strip_header: true,
                    max_len: len,
                },
                OP_POOL_GET_RANGE,
                need,
                full_n,
                payload,
                now_ms,
            );
        }
        write_get_range_payload(
            &mut payload,
            pool_id,
            chunk_id,
            0,
            VERSION_HEADER_LEN as u32,
        );
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::GetRangeProbe {
                pool_id,
                chunk_id,
                offset,
                len,
            },
            OP_POOL_GET_RANGE,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a protected GET (`OP_POOL_GET`), dispatching on replicate vs EC.
    pub fn submit_get_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let mut payload = Vec::with_capacity(20);
        write_key_payload(&mut payload, pool_id, chunk_id);
        match *prot {
            ProtectionSpec::Replicate { .. } => {
                let need = read_quorum(prot);
                let full_n = full_replica_count(prot);
                self.submit_uniform_op(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::GetReplicated,
                    OP_POOL_GET,
                    need,
                    full_n,
                    payload,
                    now_ms,
                )
            }
            ProtectionSpec::Ec { k, m, .. } => {
                let need = k as usize;
                let full_n = k as usize + m as usize;
                self.submit_uniform_op(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::GetEc { k, m },
                    OP_POOL_GET,
                    need,
                    full_n,
                    payload,
                    now_ms,
                )
            }
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                let need = k as usize;
                let full_n = k as usize + l as usize + g as usize;
                self.submit_uniform_op(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::GetUlrc { k, l, g },
                    OP_POOL_GET,
                    need,
                    full_n,
                    payload,
                    now_ms,
                )
            }
        }
    }

    /// Submit a replicated seal (`OP_POOL_SEAL`).
    pub fn submit_seal_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let need = write_quorum(prot);
        let full_n = full_replica_count(prot);
        let payload = encode_key_payload(pool_id, chunk_id).to_vec();
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::SealReplicated,
            OP_POOL_SEAL,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a protected DELETE (`OP_POOL_DELETE`), dispatching on replicate vs EC.
    pub fn submit_delete_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id).to_vec();
        match *prot {
            ProtectionSpec::Replicate { .. } => {
                let need = write_quorum(prot);
                let full_n = full_replica_count(prot);
                self.submit_uniform_op(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::DeleteReplicated,
                    OP_POOL_DELETE,
                    need,
                    full_n,
                    payload,
                    now_ms,
                )
            }
            ProtectionSpec::Ec { k, m, .. } => {
                let need = k as usize;
                let full_n = k as usize + m as usize;
                self.submit_uniform_op(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::DeleteEc { k, m },
                    OP_POOL_DELETE,
                    need,
                    full_n,
                    payload,
                    now_ms,
                )
            }
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                let need = k as usize;
                let full_n = k as usize + l as usize + g as usize;
                self.submit_uniform_op(
                    pool_id,
                    chunk_id,
                    prot,
                    OpKind::DeleteUlrc { k, l, g },
                    OP_POOL_DELETE,
                    need,
                    full_n,
                    payload,
                    now_ms,
                )
            }
        }
    }

    /// Convenience wrapper around [`AsyncSnodeClient::poll_into`].
    ///
    /// Prefer calling `poll_into` directly in new code.
    pub fn poll(&mut self, now_ms: u64, out: &mut Vec<AsyncSnodeCompletion>) {
        self.poll_into(now_ms, out);
    }

    /// Poll all active peer sessions once without sleeping, appending any
    /// completed operations into the caller-provided reusable buffer `out`.
    pub fn poll_into(&mut self, now_ms: u64, out: &mut Vec<AsyncSnodeCompletion>) {
        if !self.immediate_completions.is_empty() {
            out.append(&mut self.immediate_completions);
        }
        self.peer_keys_scratch.clear();
        self.peer_keys_scratch.extend(self.peers.keys().copied());
        self.evict_scratch.clear();

        let keys_len = self.peer_keys_scratch.len();
        for idx in 0..keys_len {
            let addr = self.peer_keys_scratch[idx];
            self.flush_peer_pending(addr, now_ms, Some(out));

            let mut events = std::mem::take(&mut self.events_scratch);
            events.clear();
            if let Some(peer) = self.peers.get_mut(&addr) {
                peer.session.poll_into(now_ms, &mut events);
            } else {
                self.events_scratch = events;
                continue;
            }

            for ev in events.drain(..) {
                self.handle_event(addr, ev, now_ms, out);
            }
            self.events_scratch = events;
        }

        for i in 0..self.evict_scratch.len() {
            let addr = self.evict_scratch[i];
            self.peers.remove(&addr);
        }

        self.expired_scratch.clear();
        for (&op_id, op) in &self.ops {
            if now_ms >= op.deadline_ms {
                self.expired_scratch.push(op_id);
            }
        }
        for i in 0..self.expired_scratch.len() {
            let op_id = self.expired_scratch[i];
            if let Some(mut op) = self.ops.remove(&op_id) {
                let outcome = op
                    .take_terminal(now_ms, self.timeout_ms)
                    .unwrap_or_else(|| AsyncSnodeOutcome::Error(op.quorum_error(self.timeout_ms)));
                out.push(AsyncSnodeCompletion { op_id, outcome });
            }
        }
    }

    fn alloc_op_id(&mut self) -> AsyncSnodeOpId {
        let id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1).max(1);
        id
    }

    fn sync_placement_cache_epoch(&mut self) {
        if self.map.map_epoch != self.placement_cache_epoch {
            self.placement_cache.clear();
            self.placement_cache_index.clear();
            self.placement_cache_next = 0;
            self.placement_cache_epoch = self.map.map_epoch;
        }
    }

    pub(crate) fn resolve_cached_targets(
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

    fn ensure_peer(&mut self, addr: SessionKey) -> Result<(), SnodeClientError> {
        if !self.peers.contains_key(&addr) {
            if self.peers.len() >= MAX_PEERS {
                if let Some(&evict_key) = self
                    .peers
                    .iter()
                    .find(|(_, p)| p.pending.is_empty() && p.in_flight.is_empty())
                    .map(|(k, _)| k)
                {
                    self.peers.remove(&evict_key);
                }
            }
            let session = (self.open_peer)(
                &mut self.mux_bearers,
                addr.0,
                addr.1,
                self.port_per_lane,
                self.shared_ring.as_ref(),
            )?;
            self.peers.insert(
                addr,
                PeerState {
                    session,
                    pending: VecDeque::new(),
                    in_flight: HashMap::new(),
                },
            );
        }
        Ok(())
    }

    fn discard_pending_for(&mut self, op_id: AsyncSnodeOpId) {
        for peer in self.peers.values_mut() {
            peer.pending.retain(|&(id, _)| id != op_id);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_uniform_op(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        kind: OpKind,
        op_code: u8,
        need: usize,
        full_n: usize,
        shared_payload: Vec<u8>,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, prot, need)?;
        let target_count = match kind {
            OpKind::GetEc { k, m } | OpKind::DeleteEc { k, m } => {
                self.placement_cache[cache_idx].1.len().min(k as usize + m as usize)
            }
            OpKind::GetUlrc { k, l, g } | OpKind::DeleteUlrc { k, l, g } => {
                self.placement_cache[cache_idx]
                    .1
                    .len()
                    .min(k as usize + l as usize + g as usize)
            }
            _ => self.placement_cache[cache_idx].1.len(),
        };
        self.target_addrs_scratch.clear();
        self.target_addrs_scratch
            .extend_from_slice(&self.placement_cache[cache_idx].1[..target_count]);
        let op_id = self.alloc_op_id();
        let epoch = self.map.map_epoch;
        let deadline_ms = now_ms.saturating_add(self.timeout_ms);

        let mut slots = Vec::with_capacity(target_count);
        let mut last_error = String::new();
        for i in 0..target_count {
            let addr = self.target_addrs_scratch[i];
            if let Err(e) = self.ensure_peer(addr) {
                last_error = e.to_string();
                continue;
            }
            let slot_idx = slots.len();
            slots.push(OpSlot {
                addr,
                state: SlotState::Pending,
                payload: None,
                stream_buf: Vec::new(),
            });
            self.peers
                .get_mut(&addr)
                .expect("peer initialized")
                .pending
                .push_back((op_id, slot_idx));
        }

        let remaining = slots.len();
        if remaining < need {
            self.discard_pending_for(op_id);
            return Err(SnodeClientError::QuorumNotReached {
                acked: 0,
                need,
                last_error,
                last_status_code: None,
            });
        }

        let ec_shards = match kind {
            OpKind::GetEc { k, m } => vec![None; k as usize + m as usize],
            OpKind::GetUlrc { k, l, g } => vec![None; k as usize + l as usize + g as usize],
            _ => Vec::new(),
        };

        self.ops.insert(
            op_id,
            OpState {
                kind,
                op_code,
                chunk_id,
                epoch,
                need,
                full_n,
                target_count,
                deadline_ms,
                shared_payload,
                slots,
                acked: 0,
                remaining,
                max_len: 0,
                degraded: target_count < full_n || remaining < target_count,
                last_error,
                last_status_code: None,
                priority_rpc_error: None,
                not_found_error: None,
                versioned_reads: Vec::new(),
                range_phase: RangeFetchPhase::None,
                ec_shards,
            },
        );
        self.flush_op_peers(op_id, now_ms);
        Ok(op_id)
    }

    fn flush_op_peers(&mut self, op_id: AsyncSnodeOpId, now_ms: u64) {
        self.peer_keys_scratch.clear();
        if let Some(op) = self.ops.get(&op_id) {
            for slot in &op.slots {
                if !self.peer_keys_scratch.contains(&slot.addr) {
                    self.peer_keys_scratch.push(slot.addr);
                }
            }
        }
        let mut immediate = std::mem::take(&mut self.immediate_completions);
        let len = self.peer_keys_scratch.len();
        for i in 0..len {
            let addr = self.peer_keys_scratch[i];
            self.flush_peer_pending(addr, now_ms, Some(&mut immediate));
        }
        self.immediate_completions = immediate;
    }

    fn flush_peer_pending(
        &mut self,
        addr: SessionKey,
        now_ms: u64,
        out: Option<&mut Vec<AsyncSnodeCompletion>>,
    ) {
        let mut failed_ops: Vec<AsyncSnodeOpId> = Vec::new();
        loop {
            let Some((op_id, slot_idx)) = self
                .peers
                .get(&addr)
                .and_then(|p| p.pending.front().copied())
            else {
                break;
            };

            let Some(op) = self.ops.get_mut(&op_id) else {
                // Op already completed or expired; drop queued send.
                if let Some(peer) = self.peers.get_mut(&addr) {
                    peer.pending.pop_front();
                }
                continue;
            };

            if op.slots[slot_idx].state != SlotState::Pending {
                if let Some(peer) = self.peers.get_mut(&addr) {
                    peer.pending.pop_front();
                }
                continue;
            }

            let op_code = op.op_code;
            let epoch = op.epoch;
            let payload = op.slot_payload(slot_idx);
            let is_stream = payload.len() > STREAM_THRESHOLD_BYTES;

            let Some(peer) = self.peers.get_mut(&addr) else {
                break;
            };
            let res = if is_stream {
                peer.session.submit_stream_idempotent(
                    op_code,
                    0,
                    epoch,
                    payload,
                    self.timeout_ms,
                    now_ms,
                    true,
                )
            } else {
                peer.session.submit_small(
                    op_code,
                    0,
                    epoch,
                    payload,
                    self.timeout_ms,
                    now_ms,
                    true,
                )
            };

            match res {
                Ok(req_id) => {
                    peer.pending.pop_front();
                    peer.in_flight.insert(req_id, (op_id, slot_idx));
                    op.slots[slot_idx].state = SlotState::InFlight(req_id);
                }
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                    // Keep at front of queue; retry on next poll tick.
                    break;
                }
                Err(e) => {
                    peer.pending.pop_front();
                    op.slots[slot_idx].state = SlotState::Done;
                    op.remaining = op.remaining.saturating_sub(1);
                    op.degraded = true;
                    op.last_error = SnodeClientError::Submit(format!("{e:?}")).to_string();
                    failed_ops.push(op_id);
                }
            }
        }
        if let Some(out) = out {
            for op_id in failed_ops {
                self.maybe_finish_op(op_id, now_ms, out);
            }
        }
    }

    fn handle_event(
        &mut self,
        addr: SessionKey,
        event: Event,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        match event {
            Event::HandshakeFailed { reason } => {
                let msg = SnodeClientError::Handshake(format!("{reason:?}")).to_string();
                self.fail_peer_slots(addr, &msg, now_ms, out);
                if !self.evict_scratch.contains(&addr) {
                    self.evict_scratch.push(addr);
                }
            }
            Event::Completed { request_id, reply } => {
                let entry = self
                    .peers
                    .get_mut(&addr)
                    .and_then(|p| p.in_flight.remove(&request_id));
                let Some((op_id, slot_idx)) = entry else {
                    return;
                };
                self.complete_slot(op_id, slot_idx, reply, now_ms, out);
            }
            Event::StreamChunk {
                request_id, reply, ..
            } => {
                let entry = self
                    .peers
                    .get(&addr)
                    .and_then(|p| p.in_flight.get(&request_id).copied());
                let Some((op_id, slot_idx)) = entry else {
                    return;
                };
                let mut finish_err = false;
                if let Some(op) = self.ops.get_mut(&op_id) {
                    if op.slots[slot_idx].state == SlotState::InFlight(request_id) {
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                op.slots[slot_idx].stream_buf.extend_from_slice(&body);
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                op.slots[slot_idx].state = SlotState::Done;
                                op.remaining = op.remaining.saturating_sub(1);
                                op.record_rpc_error(code, message);
                                finish_err = true;
                            }
                        }
                    }
                }
                if finish_err {
                    if let Some(peer) = self.peers.get_mut(&addr) {
                        peer.in_flight.remove(&request_id);
                    }
                    self.maybe_finish_op(op_id, now_ms, out);
                }
            }
            Event::StreamCompleted { request_id, .. } => {
                let entry = self
                    .peers
                    .get_mut(&addr)
                    .and_then(|p| p.in_flight.remove(&request_id));
                let Some((op_id, slot_idx)) = entry else {
                    return;
                };
                if let Some(op) = self.ops.get_mut(&op_id) {
                    if op.slots[slot_idx].state == SlotState::InFlight(request_id) {
                        op.slots[slot_idx].state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        let body = std::mem::take(&mut op.slots[slot_idx].stream_buf);
                        op.apply_ok_reply(slot_idx, Bytes::from(body));
                    }
                }
                self.maybe_finish_op(op_id, now_ms, out);
            }
            Event::TimedOut { request_id, .. } => {
                let has = self
                    .peers
                    .get(&addr)
                    .map(|p| p.in_flight.contains_key(&request_id))
                    .unwrap_or(false);
                if has {
                    let msg = SnodeClientError::Timeout(self.timeout_ms).to_string();
                    self.fail_peer_slots(addr, &msg, now_ms, out);
                    if !self.evict_scratch.contains(&addr) {
                        self.evict_scratch.push(addr);
                    }
                }
            }
            _ => {}
        }
    }

    fn complete_slot(
        &mut self,
        op_id: AsyncSnodeOpId,
        slot_idx: usize,
        reply: Reply,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        if let Some(op) = self.ops.get_mut(&op_id) {
            if op.slots[slot_idx].state == SlotState::Done {
                return;
            }
            op.slots[slot_idx].state = SlotState::Done;
            op.remaining = op.remaining.saturating_sub(1);
            match reply {
                Reply::Ok { body } => {
                    op.apply_ok_reply(slot_idx, body);
                }
                Reply::Err { code, message } => {
                    op.record_rpc_error(code, message);
                }
                Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                    op.degraded = true;
                    op.last_error = SnodeClientError::UnexpectedReply("chunk").to_string();
                }
            }
        }
        self.maybe_finish_op(op_id, now_ms, out);
    }

    fn fail_peer_slots(
        &mut self,
        addr: SessionKey,
        msg: &str,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        self.fail_scratch.clear();
        if let Some(peer) = self.peers.get_mut(&addr) {
            while let Some(pair) = peer.pending.pop_front() {
                self.fail_scratch.push(pair);
            }
            for (_, pair) in peer.in_flight.drain() {
                self.fail_scratch.push(pair);
            }
        }
        for i in 0..self.fail_scratch.len() {
            let (op_id, slot_idx) = self.fail_scratch[i];
            if let Some(op) = self.ops.get_mut(&op_id) {
                if op.slots[slot_idx].state != SlotState::Done {
                    op.slots[slot_idx].state = SlotState::Done;
                    op.remaining = op.remaining.saturating_sub(1);
                    op.degraded = true;
                    op.last_error = msg.to_string();
                }
            }
            self.maybe_finish_op(op_id, now_ms, out);
        }
    }

    fn maybe_finish_op(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        let probe_transition = match self.ops.get(&op_id) {
            Some(op)
                if matches!(op.kind, OpKind::GetRangeProbe { .. }) && op.acked >= op.need =>
            {
                if let OpKind::GetRangeProbe {
                    pool_id,
                    chunk_id,
                    offset,
                    len,
                } = op.kind
                {
                    let hdr_len = match &op.range_phase {
                        RangeFetchPhase::Probing { best, .. } => {
                            best.map(|(_, h, _)| h).unwrap_or(0)
                        }
                        _ => 0,
                    };
                    Some((pool_id, chunk_id, offset, len, hdr_len))
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some((pool_id, chunk_id, offset, len, hdr_len)) = probe_transition {
            let Some(raw_offset) = offset.checked_add(hdr_len as u64) else {
                self.ops.remove(&op_id);
                out.push(AsyncSnodeCompletion {
                    op_id,
                    outcome: AsyncSnodeOutcome::Error(SnodeClientError::MalformedResponse(
                        "range offset overflow after version header",
                    )),
                });
                return;
            };
            let mut slot_addrs = Vec::new();
            let need = if let Some(op) = self.ops.get_mut(&op_id) {
                let winning_slots = match std::mem::take(&mut op.range_phase) {
                    RangeFetchPhase::Probing { winning_slots, .. } => winning_slots,
                    _ => Vec::new(),
                };
                op.kind = OpKind::GetRangeReplicated {
                    strip_header: false,
                    max_len: len,
                };
                write_get_range_payload(&mut op.shared_payload, pool_id, chunk_id, raw_offset, len);
                op.acked = 0;
                op.remaining = 0;
                op.range_phase = RangeFetchPhase::Fetching {
                    winning_slots,
                    best: None,
                    best_from_winner: false,
                };
                op.versioned_reads.clear();
                for (slot_idx, slot) in op.slots.iter_mut().enumerate() {
                    if self.peers.contains_key(&slot.addr) {
                        slot.state = SlotState::Pending;
                        slot.stream_buf.clear();
                        op.remaining += 1;
                        slot_addrs.push((slot.addr, slot_idx));
                    } else {
                        slot.state = SlotState::Done;
                    }
                }
                op.need
            } else {
                return;
            };
            for (addr, slot_idx) in slot_addrs {
                if let Some(peer) = self.peers.get_mut(&addr) {
                    peer.pending
                        .retain(|(id, idx)| !(*id == op_id && *idx == slot_idx));
                    peer.in_flight
                        .retain(|_, (id, idx)| !(*id == op_id && *idx == slot_idx));
                    peer.pending.push_back((op_id, slot_idx));
                }
            }
            if self
                .ops
                .get(&op_id)
                .map(|op| op.remaining < need)
                .unwrap_or(false)
            {
                if let Some(op) = self.ops.remove(&op_id) {
                    out.push(AsyncSnodeCompletion {
                        op_id,
                        outcome: AsyncSnodeOutcome::Error(op.quorum_error(self.timeout_ms)),
                    });
                }
                return;
            }
            self.flush_op_peers(op_id, now_ms);
            return;
        }

        let term = self
            .ops
            .get_mut(&op_id)
            .and_then(|op| op.take_terminal(now_ms, self.timeout_ms));
        if let Some(outcome) = term {
            self.ops.remove(&op_id);
            out.push(AsyncSnodeCompletion { op_id, outcome });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_ulrc_waits_past_linearly_dependent_k_shards_then_decodes() {
        let (k, l, g) = (4u8, 2u8, 1u8);
        let codec = UniformCauchyLrcCodec::new(k, l, g).expect("codec");
        let payload = b"async-client-ulrc-linear-independence-test-payload";
        let encoded = encode_stripe(&codec, payload).expect("encode");

        let mut op = OpState {
            kind: OpKind::GetUlrc { k, l, g },
            op_code: OP_POOL_GET,
            chunk_id: 77,
            epoch: 1,
            need: k as usize,
            full_n: codec.total_shards(),
            target_count: codec.total_shards(),
            deadline_ms: 10_000,
            shared_payload: Vec::new(),
            slots: Vec::new(),
            acked: 0,
            remaining: codec.total_shards(),
            max_len: 0,
            degraded: false,
            last_error: String::new(),
            last_status_code: None,
            priority_rpc_error: None,
            not_found_error: None,
            versioned_reads: Vec::new(),
            range_phase: RangeFetchPhase::None,
            ec_shards: vec![None; codec.total_shards()],
        };

        // Group 0 for ULRC(4,2,1) is [0, 1, 4, 5]: 4 shards that XOR to 0 (rank 3 < 4).
        for idx in [0usize, 1, 4, 5] {
            op.remaining -= 1;
            op.apply_ok_reply(idx, Bytes::from(encoded[idx].clone()));
        }
        assert_eq!(op.acked, 4);
        assert!(
            op.take_terminal(100, 5_000).is_none(),
            "must wait while remaining shards are in flight when k received shards are dependent"
        );

        // Once shard 2 arrives (group 1), rank becomes 4 and GetUlrc finishes cleanly.
        op.remaining -= 1;
        op.apply_ok_reply(2, Bytes::from(encoded[2].clone()));
        match op.take_terminal(100, 5_000) {
            Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data, payload),
            other => panic!("expected GetOk, got {other:?}"),
        }
    }

    #[test]
    fn get_range_phase2_prefers_phase1_winning_versioned_slot() {
        let mut op = OpState {
            kind: OpKind::GetRangeProbe {
                pool_id: 1,
                chunk_id: 42,
                offset: 4,
                len: 16,
            },
            op_code: OP_POOL_GET_RANGE,
            chunk_id: 42,
            epoch: 1,
            need: 2,
            full_n: 2,
            target_count: 2,
            deadline_ms: 10_000,
            shared_payload: Vec::new(),
            slots: Vec::new(),
            acked: 0,
            remaining: 2,
            max_len: 0,
            degraded: false,
            last_error: String::new(),
            last_status_code: None,
            priority_rpc_error: None,
            not_found_error: None,
            versioned_reads: Vec::new(),
            range_phase: RangeFetchPhase::Probing {
                best: None,
                winning_slots: Vec::new(),
            },
            ec_shards: Vec::new(),
        };

        // Phase 1: slot 0 is unversioned and longer; slot 1 is versioned (newer) and shorter.
        let unversioned_probe = Bytes::from_static(b"unversioned-long-probe");
        let versioned_probe = Bytes::from(crate::encode_versioned_data(2, 1, b"new"));
        op.apply_ok_reply(0, unversioned_probe);
        op.apply_ok_reply(1, versioned_probe);
        let winning_slots = match std::mem::take(&mut op.range_phase) {
            RangeFetchPhase::Probing { winning_slots, .. } => winning_slots,
            other => panic!("expected Probing phase, got {other:?}"),
        };
        assert_eq!(winning_slots, vec![1]);

        // Transition to Phase 2 carrying `winning_slots` from Phase 1.
        op.kind = OpKind::GetRangeReplicated {
            strip_header: false,
            max_len: 16,
        };
        op.acked = 0;
        op.remaining = 2;
        op.range_phase = RangeFetchPhase::Fetching {
            winning_slots,
            best: None,
            best_from_winner: false,
        };

        // Slot 0 (stale) arrives first with a longer body, then slot 1 (winner) with shorter.
        op.apply_ok_reply(0, Bytes::from_static(b"stale-longer-body"));
        op.apply_ok_reply(1, Bytes::from_static(b"short"));
        match op.take_terminal(100, 5_000) {
            Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data, b"short"),
            other => panic!("expected GetOk(short), got {other:?}"),
        }
    }

    #[test]
    fn in_flight_tracks_zero_len_get_range_until_polled() {
        let mut client = AsyncSnodeClient::from_map(ClusterMap::new(1));
        assert_eq!(client.in_flight(), 0);
        let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
        let op_id = client
            .submit_get_range_replicated(1, 42, 0, 0, &prot, 100)
            .expect("zero-len get_range succeeds immediately");
        assert_eq!(client.in_flight(), 1);
        let mut out = Vec::new();
        client.poll_into(100, &mut out);
        assert_eq!(client.in_flight(), 0);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].op_id, op_id);
        match &out[0].outcome {
            AsyncSnodeOutcome::GetOk { data } => assert!(data.is_empty()),
            other => panic!("expected empty GetOk, got {other:?}"),
        }
    }

    #[test]
    fn submit_get_range_replicated_rejects_non_replicate_specs() {
        let mut client = AsyncSnodeClient::from_map(ClusterMap::new(1));
        let ec = ProtectionSpec::Ec {
            k: 4,
            m: 2,
            stripe_unit: 4096,
        };
        let ulrc = ProtectionSpec::UniformLrc {
            k: 4,
            l: 2,
            g: 1,
            stripe_unit: 4096,
        };
        assert!(matches!(
            client.submit_get_range_replicated(1, 1, 0, 16, &ec, 100),
            Err(SnodeClientError::Submit(_))
        ));
        assert!(matches!(
            client.submit_get_range_replicated(1, 2, 0, 0, &ulrc, 100),
            Err(SnodeClientError::Submit(_))
        ));
    }
}
