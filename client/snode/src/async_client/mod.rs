//! Non-blocking, sans-sleep async client for pool-aware replicated `snode` RPCs.

mod device;
mod ops;
mod rdma;
mod rdma_connect;
mod rdma_stripe;
mod repair;
#[cfg(not(test))]
mod stripe;
#[cfg(test)]
pub(crate) mod stripe;
#[cfg(not(test))]
mod stripe_range;
#[cfg(test)]
pub(crate) mod stripe_range;

use repair::RepairOpState;
use stripe::StripeOpState;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
#[cfg(feature = "iouring")]
use std::sync::Arc;

use bytes::Bytes;
use cnode::map::{ChunkId, ClusterMap, PoolId};
use cnode::wire::Anchor;
use morze_cnode_client::CnodeClient;
use shinkansen::bearer::{Bearer, MuxBearer, QueueBearer};
use shinkansen::client::Session;
use shinkansen::config::Limits;
use shinkansen::rpc::dispatch::{CODE_NOT_FOUND, CODE_OVERLOADED};
use shinkansen::transport::Budget;

use self::rdma::RdmaOpState;
use self::rdma_connect::RdmaConnectInflight;
use crate::rdma::{RdmaClientConfig, RdmaClientState, StripedRdmaOutcome};
use crate::{
    anchor_auth_token, decode_u64_reply, decode_versioned_reply_bytes, initial_write_epoch,
    initial_write_seq,
    open_shared_session_on_ring, route_session_addr, select_highest_version_bytes,
    DefaultBlockingBearer, PlacementCacheKey, RingHandle, SessionKey, SnodeClientError,
    CODE_OFFSET_MISMATCH, CODE_SEALED, CODE_STALE_EPOCH, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU,
    DEFAULT_TIMEOUT_MS,
};

pub(crate) const STREAM_THRESHOLD_BYTES: usize = 8192;
pub(crate) const MAX_PEERS: usize = 256;
pub(crate) const MAX_OVERLOADED_RETRIES: u8 = 8;

pub(crate) fn overloaded_backoff_ms(attempt: u8) -> u64 {
    1u64 << attempt.min(4)
}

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
    GetMrOk { bytes: usize },
    SealOk { final_len: u64 },
    DeleteOk { acked: usize },
    RepairOk { repaired: usize },
    Error(SnodeClientError),
}

pub(crate) struct PeerState<B: Bearer<Peer = SocketAddr>> {
    pub(crate) session: Session<MuxBearer<B>>,
    pub(crate) pending: VecDeque<(AsyncSnodeOpId, usize)>,
    pub(crate) in_flight: HashMap<u64, (AsyncSnodeOpId, usize)>,
    pub(crate) rdma_connect_inflight: Option<RdmaConnectInflight>,
    pub(crate) rdma_pending: VecDeque<(AsyncSnodeOpId, usize)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OpKind {
    Append,
    Put,
    Get,
    GetRange { max_len: u32 },
    Seal,
    Delete,
    PutStripe,
    DeleteStripe,
    GetStripe,
    GetRangeUlrc,
    GetMr { max_len: usize },
    Repair,
    DirectRaw,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SlotState {
    Pending,
    InFlight(u64),
    Done,
}

pub(crate) struct OpSlot {
    pub(crate) state: SlotState,
    pub(crate) stream_buf: Vec<u8>,
    pub(crate) overloaded_retries: u8,
    pub(crate) retry_at_ms: u64,
    pub(crate) payload: Option<Vec<u8>>,
    pub(crate) shard_idx: usize,
}

pub(crate) struct OpState {
    pub(crate) kind: OpKind,
    pub(crate) op_code: u8,
    pub(crate) chunk_id: ChunkId,
    pub(crate) epoch: u64,
    pub(crate) need: usize,
    pub(crate) full_n: usize,
    pub(crate) target_count: usize,
    pub(crate) deadline_ms: u64,
    pub(crate) shared_payload: Vec<u8>,
    pub(crate) slots: Vec<OpSlot>,
    pub(crate) acked: usize,
    pub(crate) remaining: usize,
    pub(crate) max_len: u64,
    pub(crate) degraded: bool,
    pub(crate) last_error: String,
    pub(crate) last_status_code: Option<u16>,
    pub(crate) priority_rpc_error: Option<(u16, String)>,
    pub(crate) not_found_error: Option<(u16, String)>,
    pub(crate) saw_stale: bool,
    pub(crate) versioned_reads: Vec<((u64, u32), Bytes)>,
    pub(crate) stripe: Option<Box<StripeOpState>>,
}

impl OpState {
    /// Schedule a non-blocking retry for `CODE_OVERLOADED` if retries remain.
    ///
    /// Returns `true` when the slot was transitioned back to `SlotState::Pending`
    /// and should be re-queued on its peer; returns `false` once
    /// `overloaded_retries >= MAX_OVERLOADED_RETRIES`.
    pub(crate) fn schedule_overloaded_retry(
        &mut self,
        slot_idx: usize,
        now_ms: u64,
        code: u16,
        message: &str,
    ) -> bool {
        debug_assert_eq!(code, CODE_OVERLOADED);
        if now_ms >= self.deadline_ms {
            return false;
        }
        let slot = &mut self.slots[slot_idx];
        if slot.overloaded_retries >= MAX_OVERLOADED_RETRIES {
            return false;
        }
        let backoff_ms = overloaded_backoff_ms(slot.overloaded_retries);
        slot.overloaded_retries = slot.overloaded_retries.saturating_add(1);
        slot.retry_at_ms = now_ms.saturating_add(backoff_ms);
        slot.state = SlotState::Pending;
        slot.stream_buf.clear();
        self.last_status_code = Some(code);
        self.last_error.clear();
        let _ = std::fmt::Write::write_fmt(
            &mut self.last_error,
            format_args!("rpc error (code={code:#x}): {message}"),
        );
        true
    }

    pub(crate) fn record_rpc_error(&mut self, code: u16, message: String) {
        self.degraded = true;
        self.last_status_code = Some(code);
        if code == CODE_STALE_EPOCH {
            self.saw_stale = true;
            self.last_error = format!("stale epoch (code={code:#x})");
            return;
        }
        if matches!(code, CODE_SEALED | CODE_OFFSET_MISMATCH) {
            crate::update_priority_rpc_error(
                &mut self.priority_rpc_error,
                code,
                &message,
            );
        } else if code == CODE_NOT_FOUND {
            self.not_found_error = Some((code, message.clone()));
        }
        self.last_error = SnodeClientError::Rpc { code, message }.to_string();
    }

    pub(crate) fn take_terminal(
        &mut self,
        now_ms: u64,
        timeout_ms: u64,
    ) -> Option<AsyncSnodeOutcome> {
        match self.kind {
            OpKind::PutStripe => {
                if self.acked + self.remaining < self.need {
                    return Some(AsyncSnodeOutcome::Error(stripe::stripe_error(
                        self.acked,
                        self.need,
                        self.saw_stale,
                        self.not_found_error.as_ref(),
                        &self.last_error,
                        self.last_status_code,
                        timeout_ms,
                    )));
                }
                if self.remaining > 0 && now_ms < self.deadline_ms {
                    return None;
                }
                if self.acked >= self.need {
                    return Some(self.build_success_outcome());
                }
                return Some(AsyncSnodeOutcome::Error(stripe::stripe_error(
                    self.acked,
                    self.need,
                    self.saw_stale,
                    self.not_found_error.as_ref(),
                    &self.last_error,
                    self.last_status_code,
                    timeout_ms,
                )));
            }
            OpKind::DeleteStripe => {
                if self.remaining > 0 && now_ms < self.deadline_ms {
                    return None;
                }
                if self.acked >= self.need {
                    return Some(self.build_success_outcome());
                }
                return Some(AsyncSnodeOutcome::Error(stripe::stripe_error(
                    self.acked,
                    self.need,
                    self.saw_stale,
                    self.not_found_error.as_ref(),
                    &self.last_error,
                    self.last_status_code,
                    timeout_ms,
                )));
            }
            OpKind::GetStripe | OpKind::GetRangeUlrc | OpKind::GetMr { .. } | OpKind::Repair => {
                return None;
            }
            OpKind::DirectRaw => {
                if self.acked > 0 {
                    return Some(self.build_success_outcome());
                }
                if self.remaining > 0 && now_ms < self.deadline_ms {
                    return None;
                }
                let err = if self.saw_stale {
                    SnodeClientError::Rpc {
                        code: CODE_STALE_EPOCH,
                        message: self.last_error.clone(),
                    }
                } else if let Some((code, msg)) = self.not_found_error.clone() {
                    SnodeClientError::Rpc { code, message: msg }
                } else if let Some(code) = self.last_status_code {
                    SnodeClientError::Rpc {
                        code,
                        message: self.last_error.clone(),
                    }
                } else {
                    self.quorum_error(timeout_ms)
                };
                return Some(AsyncSnodeOutcome::Error(err));
            }
            _ => {}
        }
        if self.acked >= self.need {
            return Some(self.build_success_outcome());
        }
        if self.acked + self.remaining < self.need || now_ms >= self.deadline_ms {
            return Some(AsyncSnodeOutcome::Error(self.quorum_error(timeout_ms)));
        }
        None
    }

    pub(crate) fn quorum_error(&self, timeout_ms: u64) -> SnodeClientError {
        if let Some((code, message)) = self.priority_rpc_error.clone() {
            return SnodeClientError::Rpc { code, message };
        }
        if matches!(
            self.kind,
            OpKind::Get | OpKind::GetRange { .. } | OpKind::GetMr { .. }
        ) && self.acked == 0
        {
            if let Some((code, message)) = self.not_found_error.clone() {
                return SnodeClientError::Rpc { code, message };
            }
            let last_error = if self.last_error.is_empty() {
                SnodeClientError::Timeout(timeout_ms).to_string()
            } else {
                self.last_error.clone()
            };
            return SnodeClientError::AllReplicasFailed {
                chunk_id: self.chunk_id,
                last_error,
                last_status_code: if self.saw_stale {
                    Some(CODE_STALE_EPOCH)
                } else {
                    self.last_status_code
                },
            };
        }
        let last_error = if self.last_error.is_empty() {
            SnodeClientError::Timeout(timeout_ms).to_string()
        } else {
            self.last_error.clone()
        };
        SnodeClientError::QuorumNotReached {
            acked: self.acked,
            need: self.need,
            last_error,
            last_status_code: if self.saw_stale {
                Some(CODE_STALE_EPOCH)
            } else {
                self.last_status_code
            },
        }
    }

    fn build_success_outcome(&mut self) -> AsyncSnodeOutcome {
        let abandoned_overloaded = self
            .slots
            .iter()
            .any(|s| s.state == SlotState::Pending && s.overloaded_retries > 0);
        match self.kind {
            OpKind::Append => {
                let any_overloaded = self.slots.iter().any(|s| s.overloaded_retries > 0);
                AsyncSnodeOutcome::AppendOk {
                    new_len: self.max_len,
                    degraded: self.degraded || self.target_count < self.full_n || any_overloaded,
                }
            }
            OpKind::Put => AsyncSnodeOutcome::PutOk {
                acked: self.acked,
                degraded: self.degraded || self.target_count < self.full_n || abandoned_overloaded,
            },
            OpKind::PutStripe => AsyncSnodeOutcome::PutOk {
                acked: self.acked,
                degraded: self.degraded
                    || self.acked < self.full_n
                    || self.target_count < self.full_n
                    || abandoned_overloaded,
            },
            OpKind::Get => match select_highest_version_bytes(&mut self.versioned_reads) {
                Some((_, data)) => AsyncSnodeOutcome::GetOk {
                    data: data.to_vec(),
                },
                None => AsyncSnodeOutcome::Error(SnodeClientError::AllReplicasFailed {
                    chunk_id: self.chunk_id,
                    last_error: self.last_error.clone(),
                    last_status_code: self.last_status_code,
                }),
            },
            OpKind::GetRange { max_len } => {
                match select_highest_version_bytes(&mut self.versioned_reads) {
                    Some((_, data)) => {
                        let mut out = data.to_vec();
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
            OpKind::Seal => AsyncSnodeOutcome::SealOk {
                final_len: self.max_len,
            },
            OpKind::Delete | OpKind::DeleteStripe => AsyncSnodeOutcome::DeleteOk { acked: self.acked },
            OpKind::GetStripe | OpKind::GetRangeUlrc => {
                unreachable!("stripe GET completion is built by stripe::advance_stripe_op")
            }
            OpKind::GetMr { .. } => {
                unreachable!("RDMA GET completion is built by rdma::advance_rdma_get_op")
            }
            OpKind::Repair => {
                unreachable!("repair completion is built by repair::advance_repair_op")
            }
            OpKind::DirectRaw => match self.versioned_reads.pop() {
                Some((_, data)) => AsyncSnodeOutcome::GetOk {
                    data: data.to_vec(),
                },
                None => AsyncSnodeOutcome::Error(SnodeClientError::MalformedResponse(
                    "missing direct raw reply body",
                )),
            },
        }
    }

    pub(crate) fn apply_ok_reply(&mut self, body: Bytes) {
        match self.kind {
            OpKind::Append | OpKind::Seal => match decode_u64_reply(&body) {
                Ok(len) => {
                    self.max_len = self.max_len.max(len);
                    self.acked += 1;
                }
                Err(e) => {
                    self.degraded = true;
                    self.last_error = e.to_string();
                }
            },
            OpKind::Put | OpKind::PutStripe | OpKind::Delete | OpKind::DeleteStripe => {
                self.acked += 1;
            }
            OpKind::Get | OpKind::GetRange { .. } => {
                match decode_versioned_reply_bytes(body) {
                    Ok((ver, raw)) => {
                        self.versioned_reads.push((ver, raw));
                        self.acked += 1;
                    }
                    Err(e) => {
                        self.degraded = true;
                        self.last_error = e.to_string();
                    }
                }
            }
            OpKind::GetStripe | OpKind::GetRangeUlrc => {
                unreachable!("stripe GET replies go through apply_stripe_ok_reply")
            }
            OpKind::GetMr { .. } => {
                unreachable!("RDMA GET replies go through rdma::apply_rdma_get_reply")
            }
            OpKind::Repair => {
                unreachable!("repair replies go through repair::apply_repair_ok_reply")
            }
            OpKind::DirectRaw => {
                self.versioned_reads.push(((0, 0), body));
                self.acked += 1;
            }
        }
    }
}

pub(crate) type OpenPeerFn<B> = fn(
    &mut HashMap<SocketAddr, MuxBearer<B>>,
    SocketAddr,
    u8,
    bool,
    Option<&RingHandle>,
    Option<&[u8]>,
) -> Result<Session<MuxBearer<B>>, SnodeClientError>;

/// Non-blocking, single-threaded async client over shared [`MuxBearer`] sockets.
///
/// Zero `Mutex`, zero `RwLock`, zero sleeping inside [`poll_into`](Self::poll_into).
pub struct AsyncSnodeClient<B: Bearer<Peer = SocketAddr> = DefaultBlockingBearer> {
    pub(crate) map: ClusterMap,
    pub(crate) rdma_capable_addrs: std::collections::HashSet<SocketAddr>,
    pub(crate) auth_token: Option<Vec<u8>>,
    pub(crate) shared_ring: Option<RingHandle>,
    pub(crate) mux_bearers: HashMap<SocketAddr, MuxBearer<B>>,
    pub(crate) open_peer: OpenPeerFn<B>,
    pub(crate) peers: HashMap<SessionKey, PeerState<B>>,
    pub(crate) ops: HashMap<AsyncSnodeOpId, OpState>,
    pub(crate) repair_ops: HashMap<AsyncSnodeOpId, RepairOpState>,
    pub(crate) rdma_ops: HashMap<AsyncSnodeOpId, RdmaOpState>,
    pub(crate) rdma_config: Option<RdmaClientConfig>,
    pub(crate) rdma_state: Option<RdmaClientState>,
    pub(crate) stripe_orig_len_cache: HashMap<(PoolId, ChunkId, u8, u8), u64>,
    pub(crate) striped_rdma_outcomes: HashMap<AsyncSnodeOpId, StripedRdmaOutcome>,
    pub(crate) rdma_vec_versions: HashMap<AsyncSnodeOpId, (u64, u32)>,
    pub(crate) immediate_completions: Vec<AsyncSnodeCompletion>,
    pub(crate) timeout_ms: u64,
    pub(crate) port_per_lane: bool,
    pub(crate) write_epoch: u64,
    pub(crate) write_seq: u32,
    pub(crate) next_op_id: AsyncSnodeOpId,
    pub(crate) placement_cache: Vec<(PlacementCacheKey, Vec<SessionKey>, bool)>,
    pub(crate) placement_cache_index: HashMap<PlacementCacheKey, usize>,
    pub(crate) placement_cache_epoch: u64,
    pub(crate) placement_cache_next: usize,
    pub(crate) peer_keys_scratch: Vec<SessionKey>,
    pub(crate) target_addrs_scratch: Vec<SessionKey>,
    pub(crate) events_scratch: Vec<shinkansen::rpc::dispatch::Event>,
    pub(crate) evict_scratch: Vec<SessionKey>,
    pub(crate) expired_scratch: Vec<AsyncSnodeOpId>,
    pub(crate) fail_scratch: Vec<(AsyncSnodeOpId, usize)>,
}

impl AsyncSnodeClient<DefaultBlockingBearer> {
    /// Construct from an already-fetched [`ClusterMap`] without network I/O.
    pub fn from_map(map: ClusterMap) -> Self {
        Self::from_map_inner(map, None, open_shared_session_on_ring, None)
    }

    /// Construct from a cluster [`Anchor`], fetching the initial [`ClusterMap`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let map = cnode.get_map(0)?;
        let auth_token = anchor_auth_token(anchor);
        Ok(Self::from_map_inner(
            map,
            None,
            open_shared_session_on_ring,
            auth_token,
        ))
    }
}

#[cfg(feature = "iouring")]
impl AsyncSnodeClient<shinkansen::bearer::BatchIoUring> {
    /// Construct from an already-fetched [`ClusterMap`], attaching every mux
    /// bearer created by this client to the caller-owned shared [`laneio::Ring`].
    pub fn from_map_on_ring(map: ClusterMap, ring: Arc<laneio::Ring>) -> Self {
        Self::from_map_inner(map, Some(ring), open_shared_session_on_ring, None)
    }
}

fn open_sansio_peer(
    mux_bearers: &mut HashMap<SocketAddr, MuxBearer<QueueBearer>>,
    target: SocketAddr,
    lane_id: u8,
    port_per_lane: bool,
    _shared_ring: Option<&RingHandle>,
    auth_token: Option<&[u8]>,
) -> Result<Session<MuxBearer<QueueBearer>>, SnodeClientError> {
    let dest = route_session_addr(target, lane_id, port_per_lane);
    let bind_addr = morze_client_core::bind_addr_for(dest);
    let mux = mux_bearers
        .get(&bind_addr)
        .or_else(|| mux_bearers.values().next())
        .ok_or_else(|| SnodeClientError::Submit("sansio QueueBearer not initialized".into()))?;
    let lane = if port_per_lane {
        None
    } else {
        Some(lane_id as usize)
    };
    let mut session = Session::client(mux.slot(), Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU), dest);
    let limits = Limits {
        max_outstanding_smalls: 256,
        ..Limits::default()
    };
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    if let Some(lane) = lane {
        session.set_target_lane(lane);
    }
    session.set_auth_token(auth_token.map(|t| t.to_vec()));
    Ok(session)
}

impl AsyncSnodeClient<QueueBearer> {
    /// Construct a sans-IO [`AsyncSnodeClient`] backed by a single [`QueueBearer`].
    pub fn from_map_sansio(map: ClusterMap, queue_capacity: usize) -> Self {
        let mut client = Self::from_map_inner(map, None, open_sansio_peer, None);
        let mux = MuxBearer::new(QueueBearer::new(DEFAULT_MTU, queue_capacity));
        let v4_loop: SocketAddr = "127.0.0.1:0".parse().expect("valid ipv4 loopback");
        let v4_bind: SocketAddr = "0.0.0.0:0".parse().expect("valid ipv4 bind");
        let v6_loop: SocketAddr = "[::1]:0".parse().expect("valid ipv6 loopback");
        let v6_bind: SocketAddr = "[::]:0".parse().expect("valid ipv6 bind");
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
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    fn from_map_inner(
        map: ClusterMap,
        shared_ring: Option<RingHandle>,
        open_peer: OpenPeerFn<B>,
        auth_token: Option<Vec<u8>>,
    ) -> Self {
        let map_epoch = map.map_epoch;
        let rdma_capable_addrs = crate::build_rdma_capable_addrs(&map);
        Self {
            map,
            rdma_capable_addrs,
            auth_token,
            shared_ring,
            mux_bearers: HashMap::new(),
            open_peer,
            peers: HashMap::new(),
            ops: HashMap::new(),
            repair_ops: HashMap::new(),
            rdma_ops: HashMap::new(),
            rdma_config: None,
            rdma_state: None,
            stripe_orig_len_cache: HashMap::new(),
            striped_rdma_outcomes: HashMap::new(),
            rdma_vec_versions: HashMap::new(),
            immediate_completions: Vec::new(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            port_per_lane: false,
            write_epoch: initial_write_epoch(),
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

    /// Configure an optional handshake auth token forwarded to every `snode`
    /// `Session` handshake.
    pub fn with_auth_token(mut self, tok: Option<String>) -> Self {
        self.auth_token = tok
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(|t| t.as_bytes().to_vec());
        for peer in self.peers.values_mut() {
            peer.session.set_auth_token(self.auth_token.clone());
        }
        self
    }

    /// Configure the raw auth token bytes directly (used by adapters).
    pub(crate) fn with_auth_token_bytes(mut self, tok: Option<Vec<u8>>) -> Self {
        self.auth_token = tok.filter(|t| !t.is_empty());
        for peer in self.peers.values_mut() {
            peer.session.set_auth_token(self.auth_token.clone());
        }
        self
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
        self.rdma_capable_addrs = crate::build_rdma_capable_addrs(&map);
        self.map = map;
    }

    /// Return `true` if `target` advertises `RdmaCaps` in the cached `ClusterMap`.
    pub(crate) fn target_supports_rdma(&self, target: SessionKey) -> bool {
        self.rdma_capable_addrs.contains(&target.0)
    }

    pub(crate) fn invalidate_stripe_orig_len(&mut self, pool_id: PoolId, chunk_id: ChunkId) {
        self.stripe_orig_len_cache
            .retain(|&(p, c, _, _), _| !(p == pool_id && c == chunk_id));
    }

    pub(crate) fn cache_stripe_orig_len(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        orig_len: u64,
    ) {
        if self.stripe_orig_len_cache.len() >= 4096 {
            self.stripe_orig_len_cache.clear();
        }
        self.stripe_orig_len_cache
            .insert((pool_id, chunk_id, k, m), orig_len);
    }

    /// Return the caller-owned shared [`laneio::Ring`], if constructed via
    /// [`AsyncSnodeClient::from_map_on_ring`].
    #[cfg(feature = "iouring")]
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

    /// Earliest `now_ms` deadline or pending retry timestamp across all in-flight operations, if any.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.ops
            .values()
            .map(|o| {
                let mut earliest = o.deadline_ms;
                for slot in &o.slots {
                    if slot.state == SlotState::Pending && slot.retry_at_ms > 0 {
                        earliest = earliest.min(slot.retry_at_ms);
                    }
                }
                earliest
            })
            .min()
    }
}

impl<B: Bearer<Peer = SocketAddr>> Drop for AsyncSnodeClient<B> {
    fn drop(&mut self) {
        self.release_all_rdma_host_leases();
        self.disconnect_rdma();
    }
}
