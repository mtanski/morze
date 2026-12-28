//! Non-blocking, sans-sleep `cnode` client core generic over any
//! [`shinkansen::bearer::Bearer`].
//!
//! - Use `CnodeClientCore<QueueBearer>` for pure sans-IO tests and external
//!   async runtimes such as Tokio.
//! - Use `CnodeClientCore<BatchIoUring>` (via [`crate::fiber_client::AsyncCnodeClient`])
//!   to drive `cnode` RPCs directly on a lane's shared [`laneio::Ring`].

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;

use cnode::capnp_codec::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq,
    LeaseGetResp, LeaseListReq, LeaseListResp,
};
use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{ClusterMap, CnodeCommand, MapEpoch};
use cnode::wire::{
    CnodeStatus, ConfChangeReq, CODE_NOT_LEADER, OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET,
    OP_KV_LIST, OP_LEASE_GET, OP_LEASE_LIST, OP_PROPOSE, OP_STATUS,
};
use laneio::Ring;
use morze_client_core::bind_mux_bearer_on_ring;
use shinkansen::bearer::{BatchIoUring, Bearer, MuxBearer, QueueBearer};
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::config::Limits;
use shinkansen::rpc::dispatch::{Event, Mutability, Reply};
use shinkansen::transport::Budget;

use crate::{
    check_protocol_version, parse_leader_hint, CnodeClientError, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU,
    DEFAULT_TIMEOUT_MS, FRAME_SIZE, MAX_CLUSTER_MAP_BYTES, MAX_CNODE_PEERS,
};

/// Opaque operation handle returned by [`CnodeClientCore::submit`].
pub type CnodeOpId = u64;

/// Maximum queued operations inside [`CnodeClientCore`].
pub const MAX_PENDING_CNODE_OPS: usize = 1024;
const MAX_MAP_EPOCH_RETRIES: usize = 5;
const MAX_STREAM_REPLY_BYTES: usize = 32 * 1024 * 1024;

/// Asynchronous `cnode` RPC operation.
#[derive(Debug, Clone)]
pub enum CnodeOp {
    Status,
    StatusAt { addr: SocketAddr },
    GetMap { since_epoch: u64 },
    KvGet { key: String },
    KvList { prefix: String, cursor: String, limit: u32 },
    LeaseGet { key: String },
    LeaseList { prefix: String, cursor: String, limit: u32 },
    Propose(CnodeCommand),
    ConfChange(ConfChangeReq),
}

/// Terminal outcome for a [`CnodeOp`].
#[derive(Debug)]
pub enum CnodeOutcome {
    Status(CnodeStatus),
    Map(ClusterMap),
    KvGet(Option<(String, KvEntry)>),
    KvList { entries: Vec<(String, KvEntry)>, next_cursor: String },
    LeaseGet(Option<LeaseRecord>),
    LeaseList { leases: Vec<LeaseRecord>, next_cursor: String },
    Proposed(MapEpoch),
    ConfChanged(Vec<u8>),
    Error(CnodeClientError),
}

/// Completion delivered by [`CnodeClientCore::poll_into`].
#[derive(Debug)]
pub struct CnodeCompletion {
    pub op_id: CnodeOpId,
    pub outcome: CnodeOutcome,
}

struct MapFetchState {
    pinned_epoch: Option<u64>,
    offset: u32,
    total_bytes: u32,
    buf: Vec<u8>,
    epoch_retries: usize,
}

struct ActiveOp {
    op_id: CnodeOpId,
    op: CnodeOp,
    fixed_addr: Option<SocketAddr>,
    wire_op: u8,
    payload: Vec<u8>,
    mutability: Mutability,
    attempts: usize,
    max_attempts: usize,
    req_id: Option<u64>,
    stream_buf: Vec<u8>,
    map_state: Option<MapFetchState>,
    deadline_ms: u64,
}

/// Single-owner, lock-free `cnode` client state machine generic over `B`.
pub struct CnodeClientCore<B: Bearer<Peer = SocketAddr>> {
    peers: Vec<SocketAddr>,
    leader_idx: usize,
    mux: MuxBearer<B>,
    session_addr: SocketAddr,
    session: Session<MuxBearer<B>>,
    auth_token: Option<Vec<u8>>,
    timeout_ms: u64,
    next_op_id: u64,
    queue: VecDeque<ActiveOp>,
    active: Option<ActiveOp>,
    completions: VecDeque<CnodeCompletion>,
    events_scratch: Vec<Event>,
}

impl<B: Bearer<Peer = SocketAddr>> CnodeClientCore<B> {
    fn from_parts(peers: Vec<SocketAddr>, mux: MuxBearer<B>, timeout_ms: u64) -> Result<Self, CnodeClientError> {
        let first = *peers.first().ok_or(CnodeClientError::NoPeers)?;
        let session = make_session(&mux, first, None);
        Ok(Self {
            peers,
            leader_idx: 0,
            mux,
            session_addr: first,
            session,
            auth_token: None,
            timeout_ms,
            next_op_id: 1,
            queue: VecDeque::new(),
            active: None,
            completions: VecDeque::new(),
            events_scratch: Vec::new(),
        })
    }

    /// Configure an optional handshake auth token applied to the active session
    /// and any subsequent reconnected sessions.
    pub fn with_auth_token(mut self, token: Option<Vec<u8>>) -> Self {
        self.auth_token = token.filter(|t| !t.is_empty());
        self.session.set_auth_token(self.auth_token.clone());
        self
    }

    /// Current cached leader address.
    pub fn leader_addr(&self) -> SocketAddr {
        self.peers[self.leader_idx]
    }

    /// Set the per-RPC timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Returns `true` if any operation is active or queued.
    pub fn has_pending(&self) -> bool {
        self.active.is_some() || !self.queue.is_empty() || !self.completions.is_empty()
    }

    /// Earliest `now_ms` deadline for the currently active operation, if any.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.active.as_ref().map(|a| a.deadline_ms)
    }

    /// Submit a new [`CnodeOp`]. Always returns an opaque [`CnodeOpId`].
    pub fn submit(&mut self, op: CnodeOp, now_ms: u64) -> CnodeOpId {
        let op_id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1).max(1);

        if self.queue.len() >= MAX_PENDING_CNODE_OPS {
            self.completions.push_back(CnodeCompletion {
                op_id,
                outcome: CnodeOutcome::Error(CnodeClientError::Submit(format!(
                    "cnode pending queue limit ({MAX_PENDING_CNODE_OPS}) reached"
                ))),
            });
            return op_id;
        }

        let (fixed_addr, wire_op, payload, mutability, map_state) = match &op {
            CnodeOp::Status => (None, OP_STATUS, Vec::new(), Mutability::ReadOnlyIdempotent, None),
            CnodeOp::StatusAt { addr } => (
                Some(*addr),
                OP_STATUS,
                Vec::new(),
                Mutability::ReadOnlyIdempotent,
                None,
            ),
            CnodeOp::GetMap { .. } => {
                let req = GetMapReq {
                    since_epoch: 0,
                    chunk_offset: 0,
                    max_chunk_bytes: 0,
                    expected_epoch: 0,
                };
                (
                    None,
                    OP_GET_MAP,
                    req.to_capnp(),
                    Mutability::ReadOnlyIdempotent,
                    Some(MapFetchState {
                        pinned_epoch: None,
                        offset: 0,
                        total_bytes: 0,
                        buf: Vec::new(),
                        epoch_retries: 0,
                    }),
                )
            }
            CnodeOp::KvGet { key } => (
                None,
                OP_KV_GET,
                KvGetReq { key: key.clone() }.to_capnp(),
                Mutability::ReadOnlyIdempotent,
                None,
            ),
            CnodeOp::KvList {
                prefix,
                cursor,
                limit,
            } => (
                None,
                OP_KV_LIST,
                KvListReq {
                    prefix: prefix.clone(),
                    cursor: cursor.clone(),
                    limit: *limit,
                }
                .to_capnp(),
                Mutability::ReadOnlyIdempotent,
                None,
            ),
            CnodeOp::LeaseGet { key } => (
                None,
                OP_LEASE_GET,
                LeaseGetReq { key: key.clone() }.to_capnp(),
                Mutability::ReadOnlyIdempotent,
                None,
            ),
            CnodeOp::LeaseList {
                prefix,
                cursor,
                limit,
            } => (
                None,
                OP_LEASE_LIST,
                LeaseListReq {
                    prefix: prefix.clone(),
                    cursor: cursor.clone(),
                    limit: *limit,
                }
                .to_capnp(),
                Mutability::ReadOnlyIdempotent,
                None,
            ),
            CnodeOp::Propose(cmd) => (
                None,
                OP_PROPOSE,
                cmd.to_capnp(),
                Mutability::Mutating,
                None,
            ),
            CnodeOp::ConfChange(req) => (
                None,
                OP_CONF_CHANGE,
                req.to_capnp(),
                Mutability::Mutating,
                None,
            ),
        };

        let max_attempts = if fixed_addr.is_some() {
            1
        } else {
            self.peers.len().max(1) * 2
        };

        self.queue.push_back(ActiveOp {
            op_id,
            op,
            fixed_addr,
            wire_op,
            payload,
            mutability,
            attempts: 0,
            max_attempts,
            req_id: None,
            stream_buf: Vec::new(),
            map_state,
            deadline_ms: now_ms.saturating_add(self.timeout_ms),
        });
        op_id
    }

    /// Poll the underlying session, advance state transitions, and drain any
    /// terminal completions into `out`.
    pub fn poll_into(&mut self, now_ms: u64, out: &mut Vec<CnodeCompletion>) {
        if self.active.is_none() {
            self.active = self.queue.pop_front();
            if let Some(a) = self.active.as_mut() {
                a.deadline_ms = now_ms.saturating_add(self.timeout_ms);
            }
        }

        if let Some(target) = self.active_target() {
            if self.session_addr != target {
                self.session = make_session(&self.mux, target, self.auth_token.as_deref());
                self.session_addr = target;
            }
        }

        // Submit the active request once the handshake is established.
        if let Some(active) = self.active.as_mut() {
            if active.req_id.is_none() {
                if now_ms >= active.deadline_ms {
                    let mut op = self.active.take().expect("active");
                    self.handle_failure(&mut op, CnodeClientError::Timeout(self.timeout_ms), now_ms);
                } else {
                    match self.session.submit(
                        active.wire_op,
                        0,
                        0,
                        &active.payload,
                        active.mutability,
                        self.timeout_ms,
                        now_ms,
                    ) {
                        Ok(id) => {
                            active.req_id = Some(id);
                            active.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                        }
                        Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {}
                        Err(err) => {
                            let mut op = self.active.take().expect("active");
                            self.handle_failure(
                                &mut op,
                                CnodeClientError::Submit(err.to_string()),
                                now_ms,
                            );
                        }
                    }
                }
            }
        }

        self.events_scratch.clear();
        self.session.poll_into(now_ms, &mut self.events_scratch);

        let mut i = 0;
        while i < self.events_scratch.len() {
            let ev = std::mem::replace(
                &mut self.events_scratch[i],
                Event::TimedOut { request_id: 0 },
            );
            i += 1;
            let prev_addr = self.session_addr;
            let prev_req = self.active.as_ref().and_then(|a| a.req_id);
            self.on_session_event(ev, now_ms);
            // Stop draining old session events if the session swapped or the
            // active request transitioned (e.g., retry or next GetMap chunk).
            if self.session_addr != prev_addr
                || self.active.as_ref().and_then(|a| a.req_id) != prev_req
            {
                break;
            }
        }

        out.extend(self.completions.drain(..));
    }

    fn active_target(&self) -> Option<SocketAddr> {
        self.active
            .as_ref()
            .map(|a| a.fixed_addr.unwrap_or(self.peers[self.leader_idx]))
    }

    fn on_session_event(&mut self, ev: Event, now_ms: u64) {
        let Some(expected_req) = self.active.as_ref().and_then(|a| a.req_id) else {
            if let Event::HandshakeFailed { reason } = ev {
                if let Some(mut op) = self.active.take() {
                    self.handle_failure(
                        &mut op,
                        CnodeClientError::Handshake(format!("{reason:?}")),
                        now_ms,
                    );
                }
            }
            return;
        };

        match ev {
            Event::Completed { request_id, reply } if request_id == expected_req => {
                let Some(mut op) = self.active.take() else {
                    return;
                };
                op.req_id = None;
                op.stream_buf.clear();
                match reply {
                    Reply::Ok { body } => self.handle_ok_reply(op, &body, now_ms),
                    Reply::Err { code, message } => {
                        self.handle_failure(
                            &mut op,
                            CnodeClientError::Rpc { code, message },
                            now_ms,
                        );
                    }
                    _ => self.completions.push_back(CnodeCompletion {
                        op_id: op.op_id,
                        outcome: CnodeOutcome::Error(CnodeClientError::UnexpectedReply("expected Ok/Err")),
                    }),
                }
            }
            Event::StreamChunk {
                request_id, reply, ..
            } if request_id == expected_req => match reply {
                Reply::Ok { body } | Reply::Chunk { body } => {
                    let overflow = self.active.as_ref().is_some_and(|a| {
                        a.stream_buf.len().saturating_add(body.len()) > MAX_STREAM_REPLY_BYTES
                    });
                    if overflow {
                        if let Some(mut op) = self.active.take() {
                            op.req_id = None;
                            op.stream_buf.clear();
                            self.completions.push_back(CnodeCompletion {
                                op_id: op.op_id,
                                outcome: CnodeOutcome::Error(CnodeClientError::UnexpectedReply(
                                    "stream reply exceeds maximum size",
                                )),
                            });
                        }
                    } else if let Some(active) = self.active.as_mut() {
                        active.stream_buf.extend_from_slice(&body);
                    }
                }
                Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                    if let Some(mut op) = self.active.take() {
                        op.req_id = None;
                        op.stream_buf.clear();
                        self.handle_failure(
                            &mut op,
                            CnodeClientError::Rpc { code, message },
                            now_ms,
                        );
                    }
                }
            },
            Event::StreamCompleted { request_id, .. } if request_id == expected_req => {
                if let Some(mut op) = self.active.take() {
                    op.req_id = None;
                    let body = std::mem::take(&mut op.stream_buf);
                    self.handle_ok_reply(op, &body, now_ms);
                }
            }
            Event::TimedOut { request_id } if request_id == expected_req => {
                if let Some(mut op) = self.active.take() {
                    op.req_id = None;
                    self.handle_failure(
                        &mut op,
                        CnodeClientError::Timeout(self.timeout_ms),
                        now_ms,
                    );
                }
            }
            Event::HandshakeFailed { reason } => {
                if let Some(mut op) = self.active.take() {
                    op.req_id = None;
                    self.handle_failure(
                        &mut op,
                        CnodeClientError::Handshake(format!("{reason:?}")),
                        now_ms,
                    );
                }
            }
            _ => {}
        }
    }

    fn handle_ok_reply(&mut self, mut op: ActiveOp, body: &[u8], now_ms: u64) {
        match &op.op {
            CnodeOp::Status | CnodeOp::StatusAt { .. } => {
                let outcome = CnodeStatus::from_capnp(body)
                    .map_err(|e| CnodeClientError::Proto(e.to_string()))
                    .and_then(|s| check_protocol_version(s.protocol_version).map(|()| s))
                    .map(CnodeOutcome::Status)
                    .unwrap_or_else(CnodeOutcome::Error);
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome,
                });
            }
            CnodeOp::GetMap { .. } => {
                let resp = match GetMapResp::from_capnp(body) {
                    Ok(r) => r,
                    Err(e) => {
                        self.completions.push_back(CnodeCompletion {
                            op_id: op.op_id,
                            outcome: CnodeOutcome::Error(CnodeClientError::Proto(e.to_string())),
                        });
                        return;
                    }
                };
                let GetMapBody::Chunk {
                    offset,
                    total_bytes,
                    has_more,
                    data,
                } = resp.body
                else {
                    self.completions.push_back(CnodeCompletion {
                        op_id: op.op_id,
                        outcome: CnodeOutcome::Error(CnodeClientError::UnexpectedReply("GetMapResp::Chunk")),
                    });
                    return;
                };
                if total_bytes as usize > MAX_CLUSTER_MAP_BYTES {
                    self.completions.push_back(CnodeCompletion {
                        op_id: op.op_id,
                        outcome: CnodeOutcome::Error(CnodeClientError::Proto(format!(
                            "cluster map total_bytes {total_bytes} exceeds limit"
                        ))),
                    });
                    return;
                }
                let st = op.map_state.as_mut().expect("map_state");
                if st.pinned_epoch.is_some_and(|e| e != resp.map_epoch)
                    || offset != st.offset
                {
                    st.epoch_retries += 1;
                    if st.epoch_retries >= MAX_MAP_EPOCH_RETRIES {
                        self.completions.push_back(CnodeCompletion {
                            op_id: op.op_id,
                            outcome: CnodeOutcome::Error(CnodeClientError::Proto(
                                "cluster map changed too many times during fetch".to_string(),
                            )),
                        });
                        return;
                    }
                    st.pinned_epoch = None;
                    st.offset = 0;
                    st.total_bytes = 0;
                    st.buf.clear();
                    op.payload = GetMapReq {
                        since_epoch: 0,
                        chunk_offset: 0,
                        max_chunk_bytes: 0,
                        expected_epoch: 0,
                    }
                    .to_capnp();
                    op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                    self.active = Some(op);
                    return;
                }
                if (has_more && data.is_empty())
                    || st.buf.len().saturating_add(data.len()) > MAX_CLUSTER_MAP_BYTES
                {
                    self.completions.push_back(CnodeCompletion {
                        op_id: op.op_id,
                        outcome: CnodeOutcome::Error(CnodeClientError::Proto(
                            "malformed or empty cluster map chunk".to_string(),
                        )),
                    });
                    return;
                }
                if st.pinned_epoch.is_none() {
                    st.pinned_epoch = Some(resp.map_epoch);
                    st.total_bytes = total_bytes;
                }
                st.buf.extend_from_slice(&data);
                st.offset = st.offset.saturating_add(data.len() as u32);
                if has_more && st.offset < st.total_bytes {
                    op.payload = GetMapReq {
                        since_epoch: 0,
                        chunk_offset: st.offset,
                        max_chunk_bytes: 0,
                        expected_epoch: resp.map_epoch,
                    }
                    .to_capnp();
                    op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                    self.active = Some(op);
                    return;
                }
                let outcome = ClusterMap::from_capnp(&st.buf)
                    .map(CnodeOutcome::Map)
                    .unwrap_or_else(|e| CnodeOutcome::Error(CnodeClientError::Proto(e.to_string())));
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome,
                });
            }
            CnodeOp::KvGet { .. } => {
                let outcome = KvGetResp::from_capnp(body)
                    .map(|r| CnodeOutcome::KvGet(r.entry))
                    .unwrap_or_else(|e| CnodeOutcome::Error(CnodeClientError::Proto(e.to_string())));
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome,
                });
            }
            CnodeOp::KvList { .. } => {
                let outcome = KvListResp::from_capnp(body)
                    .map(|r| CnodeOutcome::KvList {
                        entries: r.entries,
                        next_cursor: r.next_cursor,
                    })
                    .unwrap_or_else(|e| CnodeOutcome::Error(CnodeClientError::Proto(e.to_string())));
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome,
                });
            }
            CnodeOp::LeaseGet { .. } => {
                let outcome = LeaseGetResp::from_capnp(body)
                    .map(|r| CnodeOutcome::LeaseGet(r.record))
                    .unwrap_or_else(|e| CnodeOutcome::Error(CnodeClientError::Proto(e.to_string())));
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome,
                });
            }
            CnodeOp::LeaseList { .. } => {
                let outcome = LeaseListResp::from_capnp(body)
                    .map(|r| CnodeOutcome::LeaseList {
                        leases: r.records,
                        next_cursor: r.next_cursor,
                    })
                    .unwrap_or_else(|e| CnodeOutcome::Error(CnodeClientError::Proto(e.to_string())));
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome,
                });
            }
            CnodeOp::Propose(_) => {
                let outcome = if body.len() >= 8 {
                    let mut arr = [0u8; 8];
                    arr.copy_from_slice(&body[..8]);
                    CnodeOutcome::Proposed(u64::from_le_bytes(arr))
                } else {
                    CnodeOutcome::Error(CnodeClientError::Proto(
                        "short propose reply".to_string(),
                    ))
                };
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome,
                });
            }
            CnodeOp::ConfChange(_) => {
                self.completions.push_back(CnodeCompletion {
                    op_id: op.op_id,
                    outcome: CnodeOutcome::ConfChanged(body.to_vec()),
                });
            }
        }
    }

    fn handle_failure(&mut self, op: &mut ActiveOp, err: CnodeClientError, now_ms: u64) {
        op.attempts += 1;
        let retry_rotate = match &err {
            CnodeClientError::Rpc { code, message } if *code == CODE_NOT_LEADER => {
                if let Some(hint) = parse_leader_hint(message) {
                    if let Some(idx) = self.peers.iter().position(|p| *p == hint) {
                        self.leader_idx = idx;
                    } else if self.peers.len() < MAX_CNODE_PEERS {
                        self.peers.push(hint);
                        self.leader_idx = self.peers.len() - 1;
                    } else {
                        self.leader_idx = (self.leader_idx + 1) % self.peers.len();
                    }
                } else {
                    self.leader_idx = (self.leader_idx + 1) % self.peers.len();
                }
                true
            }
            CnodeClientError::Timeout(_) | CnodeClientError::Handshake(_) => {
                if op.fixed_addr.is_none() {
                    self.leader_idx = (self.leader_idx + 1) % self.peers.len();
                    true
                } else {
                    false
                }
            }
            _ => false,
        };

        if retry_rotate && op.fixed_addr.is_none() && op.attempts < op.max_attempts {
            let next_addr = self.peers[self.leader_idx];
            self.session = make_session(&self.mux, next_addr, self.auth_token.as_deref());
            self.session_addr = next_addr;
            op.req_id = None;
            op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
            self.active = Some(ActiveOp {
                op_id: op.op_id,
                op: op.op.clone(),
                fixed_addr: op.fixed_addr,
                wire_op: op.wire_op,
                payload: op.payload.clone(),
                mutability: op.mutability,
                attempts: op.attempts,
                max_attempts: op.max_attempts,
                req_id: None,
                stream_buf: Vec::new(),
                map_state: op.map_state.take(),
                deadline_ms: op.deadline_ms,
            });
            return;
        }

        // On terminal timeout or handshake failure, replace the session so the
        // next op targeting the same peer starts fresh.
        if matches!(
            err,
            CnodeClientError::Timeout(_) | CnodeClientError::Handshake(_)
        ) {
            self.session = make_session(&self.mux, self.session_addr, self.auth_token.as_deref());
        }

        let terminal_err = if matches!(err, CnodeClientError::Rpc { code, .. } if code == CODE_NOT_LEADER)
            && op.attempts >= op.max_attempts
        {
            CnodeClientError::NotLeader {
                attempts: op.attempts,
                peers: self.peers.len(),
            }
        } else {
            err
        };
        self.completions.push_back(CnodeCompletion {
            op_id: op.op_id,
            outcome: CnodeOutcome::Error(terminal_err),
        });
    }
}

impl CnodeClientCore<QueueBearer> {
    /// Create a pure sans-IO `CnodeClientCore` backed by an in-memory [`QueueBearer`].
    pub fn new_sansio(peers: Vec<SocketAddr>, max_queue_len: usize) -> Result<Self, CnodeClientError> {
        let mux = MuxBearer::new(QueueBearer::new(FRAME_SIZE, max_queue_len));
        Self::from_parts(peers, mux, DEFAULT_TIMEOUT_MS)
    }

    /// Push one inbound datagram received from a socket or test harness.
    pub fn push_rx(&mut self, peer: SocketAddr, data: Vec<u8>) -> bool {
        self.mux.with_inner(|q| q.push_rx(peer, data))
    }

    /// Pop the oldest outbound datagram produced by the client core.
    pub fn pop_tx(&mut self) -> Option<(SocketAddr, Vec<u8>)> {
        self.mux.with_inner(QueueBearer::pop_tx)
    }

    /// Drain all queued outbound datagrams into `out`.
    pub fn drain_tx(&mut self, out: &mut Vec<(SocketAddr, Vec<u8>)>) {
        self.mux.with_inner(|q| q.drain_tx(out));
    }
}

impl CnodeClientCore<BatchIoUring> {
    /// Attach a `CnodeClientCore` directly to a lane's shared [`laneio::Ring`].
    pub fn on_ring(ring: Arc<Ring>, peers: Vec<SocketAddr>) -> Result<Self, CnodeClientError> {
        let first = *peers.first().ok_or(CnodeClientError::NoPeers)?;
        let mux = bind_mux_bearer_on_ring(first, FRAME_SIZE, ring).map_err(|source| {
            CnodeClientError::Bind {
                addr: first,
                source,
            }
        })?;
        Self::from_parts(peers, mux, DEFAULT_TIMEOUT_MS)
    }

    /// Create a standalone `io_uring`-backed `CnodeClientCore` with its own ring.
    pub fn new_iouring(peers: Vec<SocketAddr>) -> Result<Self, CnodeClientError> {
        let first = *peers.first().ok_or(CnodeClientError::NoPeers)?;
        let mux = morze_client_core::bind_mux_bearer(first, FRAME_SIZE).map_err(|source| {
            CnodeClientError::Bind {
                addr: first,
                source,
            }
        })?;
        Self::from_parts(peers, mux, DEFAULT_TIMEOUT_MS)
    }
}

fn make_session<B: Bearer<Peer = SocketAddr>>(
    mux: &MuxBearer<B>,
    target: SocketAddr,
    auth_token: Option<&[u8]>,
) -> Session<MuxBearer<B>> {
    let mut session = Session::client(mux.slot(), Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU), target);
    let mut limits = Limits::default();
    limits.max_outstanding_smalls = 256;
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    session.set_auth_token(auth_token.map(|t| t.to_vec()));
    session
}

#[cfg(test)]
mod tests {
    use super::*;
    use cnode::wire::MORZE_PROTOCOL_VERSION;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Request, RpcHandler};

    struct StatusHandler {
        version: u32,
        not_leader_hint: Option<SocketAddr>,
    }

    impl RpcHandler for StatusHandler {
        fn name(&self) -> &'static str {
            "status"
        }
        fn tag(&self) -> u8 {
            OP_STATUS
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            if let Some(hint) = self.not_leader_hint {
                return HandlerOutcome::Reply(Reply::Err {
                    code: CODE_NOT_LEADER,
                    message: format!("leader={hint}"),
                });
            }
            let status = CnodeStatus {
                node_id: 1,
                role: "Leader".to_string(),
                leader_id: 1,
                leader_addr: None,
                term: 1,
                commit_index: 42,
                applied_index: 42,
                map_epoch: 7,
                nodes: 1,
                pools: 0,
                protocol_version: self.version,
            };
            HandlerOutcome::Reply(Reply::Ok {
                body: bytes::Bytes::from(status.to_capnp()),
            })
        }
    }

    #[test]
    fn sansio_cnode_rotates_on_not_leader_and_checks_version() {
        let follower_addr: SocketAddr = "127.0.0.1:21001".parse().unwrap();
        let leader_addr: SocketAddr = "127.0.0.1:21002".parse().unwrap();
        let client_addr: SocketAddr = "127.0.0.1:21000".parse().unwrap();

        let mut follower = Session::server(QueueBearer::new(FRAME_SIZE, 64), Budget::new(8, DEFAULT_MTU));
        follower.add_handler(Box::new(StatusHandler {
            version: MORZE_PROTOCOL_VERSION,
            not_leader_hint: Some(leader_addr),
        }));
        let mut leader = Session::server(QueueBearer::new(FRAME_SIZE, 64), Budget::new(8, DEFAULT_MTU));
        leader.add_handler(Box::new(StatusHandler {
            version: MORZE_PROTOCOL_VERSION,
            not_leader_hint: None,
        }));

        let mut core = CnodeClientCore::new_sansio(vec![follower_addr, leader_addr], 64)
            .expect("sansio cnode");
        let op_id = core.submit(CnodeOp::Status, 0);

        let mut tx = Vec::new();
        let mut done = Vec::new();
        let mut now_ms = 0u64;
        for _ in 0..80 {
            core.poll_into(now_ms, &mut done);
            if !done.is_empty() {
                break;
            }
            tx.clear();
            core.drain_tx(&mut tx);
            for (dst, pkt) in tx.drain(..) {
                if dst == follower_addr {
                    follower.bearer_ref_mut().push_rx(client_addr, pkt);
                } else if dst == leader_addr {
                    leader.bearer_ref_mut().push_rx(client_addr, pkt);
                }
            }
            let _ = follower.poll(now_ms);
            let _ = leader.poll(now_ms);
            follower.bearer_ref_mut().drain_tx(&mut tx);
            for (_, pkt) in tx.drain(..) {
                core.push_rx(follower_addr, pkt);
            }
            leader.bearer_ref_mut().drain_tx(&mut tx);
            for (_, pkt) in tx.drain(..) {
                core.push_rx(leader_addr, pkt);
            }
            now_ms += 1;
        }
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, op_id);
        match &done[0].outcome {
            CnodeOutcome::Status(s) => assert_eq!(s.map_epoch, 7),
            other => panic!("expected Status outcome, got {other:?}"),
        }
        assert_eq!(core.leader_addr(), leader_addr);
    }

    #[test]
    fn sansio_cnode_stream_chunk_and_completed_reassemble_status() {
        let leader_addr: SocketAddr = "127.0.0.1:21010".parse().unwrap();
        let mut core = CnodeClientCore::new_sansio(vec![leader_addr], 64).expect("sansio cnode");
        let op_id = core.submit(CnodeOp::Status, 0);
        // Move op from queue into active and mark as in-flight.
        let mut active = core.queue.pop_front().expect("queued op");
        active.req_id = Some(99);
        core.active = Some(active);

        let status = CnodeStatus {
            node_id: 3,
            role: "Leader".to_string(),
            leader_id: 3,
            leader_addr: None,
            term: 5,
            commit_index: 12,
            applied_index: 12,
            map_epoch: 19,
            nodes: 2,
            pools: 1,
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        let raw = status.to_capnp();
        let mid = raw.len() / 2;
        core.on_session_event(
            Event::StreamChunk {
                request_id: 99,
                message_seq: 0,
                reply: Reply::Chunk {
                    body: bytes::Bytes::copy_from_slice(&raw[..mid]),
                },
            },
            10,
        );
        core.on_session_event(
            Event::StreamChunk {
                request_id: 99,
                message_seq: 1,
                reply: Reply::Chunk {
                    body: bytes::Bytes::copy_from_slice(&raw[mid..]),
                },
            },
            11,
        );
        core.on_session_event(
            Event::StreamCompleted {
                request_id: 99,
                delivered: 2,
            },
            12,
        );

        let done = core.completions.pop_front().expect("stream completion");
        assert_eq!(done.op_id, op_id);
        match done.outcome {
            CnodeOutcome::Status(s) => {
                assert_eq!(s.node_id, 3);
                assert_eq!(s.map_epoch, 19);
            }
            other => panic!("expected Status outcome, got {other:?}"),
        }
    }

    #[test]
    fn sansio_cnode_list_ops_encode_cursor() {
        let addr: SocketAddr = "127.0.0.1:21020".parse().unwrap();
        let mut core = CnodeClientCore::new_sansio(vec![addr], 64).expect("sansio cnode");
        core.submit(
            CnodeOp::KvList {
                prefix: "p/".to_string(),
                cursor: "p/abc".to_string(),
                limit: 17,
            },
            0,
        );
        let kv_op = core.queue.pop_front().expect("kv op");
        let kv_req = KvListReq::from_capnp(&kv_op.payload).expect("decode KvListReq");
        assert_eq!(kv_req.prefix, "p/");
        assert_eq!(kv_req.cursor, "p/abc");
        assert_eq!(kv_req.limit, 17);

        core.submit(
            CnodeOp::LeaseList {
                prefix: "l/".to_string(),
                cursor: "l/xyz".to_string(),
                limit: 9,
            },
            0,
        );
        let lease_op = core.queue.pop_front().expect("lease op");
        let lease_req = LeaseListReq::from_capnp(&lease_op.payload).expect("decode LeaseListReq");
        assert_eq!(lease_req.prefix, "l/");
        assert_eq!(lease_req.cursor, "l/xyz");
        assert_eq!(lease_req.limit, 9);
    }
}
