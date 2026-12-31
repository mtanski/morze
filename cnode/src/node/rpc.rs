//! Inbound RPC queue, dispatch, pagination, and proposal validation.

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{mpsc, Arc};

use morze_logging::{TAG_AUTH, TAG_RPC};
use prost::Message as ProstMessage;
use raft::eraftpb::{ConfChangeSingle, ConfChangeType, ConfChangeV2, Message as RaftMessage};
use raft::StateRole;
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};

use crate::capnp_codec::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq,
    LeaseGetResp, LeaseListReq, LeaseListResp,
};
use crate::kv::{KvEntry, LeaseRecord};
use crate::map::{CnodeCommand, MapDelta};
use crate::state::ProposeEnvelope;
use crate::wire::{
    ConfChangeReq, CODE_INVALID_REQ, CODE_NOT_LEADER, CODE_RAFT_ERR, CODE_TXN_FAILED,
    OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_KV_LIST, OP_LEASE_GET, OP_LEASE_LIST, OP_PROPOSE,
    OP_RAFT_SNAP_CHUNK, OP_RAFT_STEP, OP_STATUS,
};

use super::snap::{RAFT_SNAP_CHUNK_BYTES, RAFT_SNAP_CHUNK_HEADER_LEN};
use super::{
    encode_proposal_key, verify_raft_frame, CnodeCounters, CnodeServer, DEFAULT_MAP_CHUNK_BYTES,
    MAX_DELTA_RESP_BYTES, MAX_LEASE_MS, MAX_MAP_CHUNK_BYTES, MAX_MAP_DELTAS, RAFT_HMAC_TAG_LEN,
    RAFT_STEP_DIRECT_MAX_BYTES,
};

const DEFAULT_LIST_LIMIT: usize = 1024;
const MAX_LIST_PAGE_BYTES: usize = 512 * 1024;

/// Incoming RPC captured by lightweight `shinkansen` handlers and processed
/// directly on the `CnodeServer` event loop without cross-thread locks.
pub(super) enum IncomingReq {
    RaftStep {
        peer_key: u64,
        payload: Vec<u8>,
    },
    RaftSnapChunk {
        peer_key: u64,
        payload: Vec<u8>,
    },
    Propose {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    GetMap {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    Status {
        peer_key: u64,
        request_id: u64,
    },
    ConfChange {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    KvGet {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    KvList {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    LeaseGet {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    LeaseList {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
}

pub(super) struct QueueHandler {
    pub(super) op: u8,
    pub(super) name: &'static str,
    pub(super) tx: mpsc::SyncSender<IncomingReq>,
    pub(super) counters: Arc<CnodeCounters>,
}

impl QueueHandler {
    fn enqueue_client(&self, req: IncomingReq) -> HandlerOutcome {
        match self.tx.try_send(req) {
            Ok(()) => HandlerOutcome::Pending,
            Err(mpsc::TrySendError::Full(_)) => {
                self.counters.inc_inbound_queue_drops();
                HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server busy"))
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server shutting down"))
            }
        }
    }
}

impl RpcHandler for QueueHandler {
    fn tag(&self) -> u8 {
        self.op
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        match self.op {
            OP_RAFT_STEP => match self.tx.try_send(IncomingReq::RaftStep {
                peer_key: req.peer_key,
                payload: req.payload.to_vec(),
            }) {
                Ok(()) => HandlerOutcome::Reply(Reply::ok(Vec::new())),
                Err(mpsc::TrySendError::Full(_)) => {
                    self.counters.inc_inbound_queue_drops();
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server busy"))
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server shutting down"))
                }
            },
            OP_RAFT_SNAP_CHUNK => match self.tx.try_send(IncomingReq::RaftSnapChunk {
                peer_key: req.peer_key,
                payload: req.payload.to_vec(),
            }) {
                Ok(()) => HandlerOutcome::Reply(Reply::ok(Vec::new())),
                Err(mpsc::TrySendError::Full(_)) => {
                    self.counters.inc_inbound_queue_drops();
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server busy"))
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server shutting down"))
                }
            },
            OP_PROPOSE => self.enqueue_client(IncomingReq::Propose {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_GET_MAP => self.enqueue_client(IncomingReq::GetMap {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_STATUS => self.enqueue_client(IncomingReq::Status {
                peer_key: req.peer_key,
                request_id: req.request_id,
            }),
            OP_CONF_CHANGE => self.enqueue_client(IncomingReq::ConfChange {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_KV_GET => self.enqueue_client(IncomingReq::KvGet {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_KV_LIST => self.enqueue_client(IncomingReq::KvList {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_LEASE_GET => self.enqueue_client(IncomingReq::LeaseGet {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_LEASE_LIST => self.enqueue_client(IncomingReq::LeaseList {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            _ => HandlerOutcome::Reply(Reply::err(CODE_INVALID_REQ, "unknown op")),
        }
    }
}

impl CnodeServer {
    pub(super) fn handle_incoming(&mut self, now_ms: u64) -> bool {
        let mut handled = false;
        while let Ok(req) = self.incoming_rx.try_recv() {
            handled = true;

            match req {
                IncomingReq::RaftStep { peer_key, payload } => {
                    self.handle_raft_step(peer_key, &payload, now_ms);
                }
                IncomingReq::RaftSnapChunk { peer_key, payload } => {
                    self.handle_raft_snap_chunk(peer_key, &payload, now_ms);
                }
                IncomingReq::GetMap {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if !self.require_leader(peer_key, request_id, now_ms) {
                        continue;
                    }
                    let reply = match GetMapReq::from_capnp(&payload) {
                        Ok(req) => Reply::ok(self.build_get_map_resp_bytes(&req)),
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::Status {
                    peer_key,
                    request_id,
                } => {
                    let reply = Reply::ok(self.status().to_capnp());
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::KvGet {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if !self.require_leader(peer_key, request_id, now_ms) {
                        continue;
                    }
                    let reply = match KvGetReq::from_capnp(&payload) {
                        Ok(req) => {
                            let entry = self
                                .state
                                .kv
                                .get(&req.key)
                                .map(|e| (req.key, e.clone()));
                            Reply::ok(KvGetResp { entry }.to_capnp())
                        }
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::KvList {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if !self.require_leader(peer_key, request_id, now_ms) {
                        continue;
                    }
                    let reply = match KvListReq::from_capnp(&payload) {
                        Ok(req) => Reply::ok(paginate_kv(&self.state.kv, &req).to_capnp()),
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::LeaseGet {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if !self.require_leader(peer_key, request_id, now_ms) {
                        continue;
                    }
                    let reply = match LeaseGetReq::from_capnp(&payload) {
                        Ok(req) => {
                            let record = self.state.leases.get(&req.key).cloned().map(|mut rec| {
                                if rec.lease_until_ms <= now_ms {
                                    rec.owner = None;
                                }
                                rec
                            });
                            Reply::ok(LeaseGetResp { record }.to_capnp())
                        }
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::LeaseList {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if !self.require_leader(peer_key, request_id, now_ms) {
                        continue;
                    }
                    let reply = match LeaseListReq::from_capnp(&payload) {
                        Ok(req) => {
                            Reply::ok(paginate_leases(&self.state.leases, &req, now_ms).to_capnp())
                        }
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::Propose {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    self.handle_propose(peer_key, request_id, &payload, now_ms);
                }
                IncomingReq::ConfChange {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    self.handle_conf_change(peer_key, request_id, &payload, now_ms);
                }
            }
        }
        handled
    }

    fn require_leader(&mut self, peer_key: u64, request_id: u64, now_ms: u64) -> bool {
        if self.raw_node.raft.state == StateRole::Leader {
            return true;
        }
        let leader_addr = self.leader_addr().unwrap_or_default();
        self.complete(
            peer_key,
            request_id,
            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
            now_ms,
        );
        false
    }

    fn handle_raft_step(&mut self, peer_key: u64, payload: &[u8], now_ms: u64) {
        // `shinkansen::Session` does not expose a reverse `peer_key -> SocketAddr` lookup,
        // so peer identity is enforced via per-peer HMAC-SHA256 authentication below.
        let _ = peer_key;
        let max_len = if self.raft_auth_enabled {
            8 + RAFT_STEP_DIRECT_MAX_BYTES + RAFT_HMAC_TAG_LEN
        } else {
            8 + RAFT_STEP_DIRECT_MAX_BYTES
        };
        if payload.len() > max_len {
            self.counters.inc_step_decode_errors();
            self.log_warn(
                now_ms,
                TAG_RPC,
                &format!("rejecting oversized OP_RAFT_STEP ({} bytes)", payload.len()),
            );
            return;
        }
        let (tag_opt, body) = if self.raft_auth_enabled {
            if payload.len() < RAFT_HMAC_TAG_LEN {
                self.counters.inc_unknown_peer_drops();
                self.log_warn(
                    now_ms,
                    TAG_AUTH,
                    "rejecting OP_RAFT_STEP with missing/truncated HMAC tag",
                );
                return;
            }
            let (tag, body) = payload.split_at(RAFT_HMAC_TAG_LEN);
            (Some(tag), body)
        } else {
            (None, payload)
        };
        let Some(id_bytes) = body.get(0..8).and_then(|s| <[u8; 8]>::try_from(s).ok()) else {
            self.counters.inc_unknown_peer_drops();
            self.log_warn(
                now_ms,
                TAG_AUTH,
                "rejecting OP_RAFT_STEP shorter than 8-byte sender header",
            );
            return;
        };
        let header_from_id = u64::from_le_bytes(id_bytes);
        if header_from_id == self.id || !self.peers.contains_key(&header_from_id) {
            self.counters.inc_unknown_peer_drops();
            self.log_warn(
                now_ms,
                TAG_AUTH,
                &format!("rejecting OP_RAFT_STEP from unknown/self peer id {header_from_id}"),
            );
            return;
        }
        if let Some(tag) = tag_opt {
            let valid = self
                .raft_key_for_peer(header_from_id)
                .is_some_and(|key| {
                    verify_raft_frame(key, header_from_id, OP_RAFT_STEP, tag, body)
                });
            if !valid {
                self.counters.inc_unknown_peer_drops();
                self.log_warn(
                    now_ms,
                    TAG_AUTH,
                    &format!(
                        "rejecting OP_RAFT_STEP with invalid HMAC tag for peer id {header_from_id}"
                    ),
                );
                return;
            }
        }
        let msg = match RaftMessage::decode(&body[8..]) {
            Ok(m) => m,
            Err(e) => {
                self.counters.inc_step_decode_errors();
                self.log_warn(now_ms, TAG_RPC, &format!("raft step decode error: {e}"));
                return;
            }
        };
        if msg.from != header_from_id || msg.from == self.id || !self.peers.contains_key(&msg.from) {
            self.counters.inc_unknown_peer_drops();
            self.log_warn(
                now_ms,
                TAG_AUTH,
                &format!(
                    "rejecting OP_RAFT_STEP with mismatched sender {} != {header_from_id}",
                    msg.from
                ),
            );
            return;
        }
        if msg.to != 0 && msg.to != self.id {
            self.counters.inc_unknown_peer_drops();
            self.log_warn(
                now_ms,
                TAG_AUTH,
                &format!(
                    "rejecting OP_RAFT_STEP addressed to {} (self={})",
                    msg.to, self.id
                ),
            );
            return;
        }
        if let Err(e) = self.raw_node.step(msg) {
            self.log_warn(now_ms, TAG_RPC, &format!("raft step error: {e}"));
        }
    }

    fn handle_raft_snap_chunk(&mut self, peer_key: u64, payload: &[u8], now_ms: u64) {
        let max_body_len = RAFT_SNAP_CHUNK_HEADER_LEN + RAFT_SNAP_CHUNK_BYTES;
        let max_len = if self.raft_auth_enabled {
            max_body_len + RAFT_HMAC_TAG_LEN
        } else {
            max_body_len
        };
        if payload.len() > max_len {
            self.counters.inc_step_decode_errors();
            self.log_warn(
                now_ms,
                TAG_RPC,
                &format!(
                    "rejecting oversized OP_RAFT_SNAP_CHUNK ({} bytes)",
                    payload.len()
                ),
            );
            return;
        }
        let body = if self.raft_auth_enabled {
            if payload.len() < RAFT_HMAC_TAG_LEN {
                self.counters.inc_unknown_peer_drops();
                self.log_warn(
                    now_ms,
                    TAG_AUTH,
                    "rejecting OP_RAFT_SNAP_CHUNK with missing/truncated HMAC tag",
                );
                return;
            }
            let (tag, body) = payload.split_at(RAFT_HMAC_TAG_LEN);
            let Some(id_bytes) = body.get(0..8).and_then(|s| <[u8; 8]>::try_from(s).ok()) else {
                self.counters.inc_unknown_peer_drops();
                self.log_warn(
                    now_ms,
                    TAG_AUTH,
                    "rejecting OP_RAFT_SNAP_CHUNK shorter than chunk header",
                );
                return;
            };
            let chunk_from_id = u64::from_le_bytes(id_bytes);
            if chunk_from_id == self.id || !self.peers.contains_key(&chunk_from_id) {
                self.counters.inc_unknown_peer_drops();
                self.log_warn(
                    now_ms,
                    TAG_AUTH,
                    &format!(
                        "rejecting OP_RAFT_SNAP_CHUNK from unknown/self peer id {chunk_from_id}"
                    ),
                );
                return;
            }
            let valid = self
                .raft_key_for_peer(chunk_from_id)
                .is_some_and(|key| {
                    verify_raft_frame(key, chunk_from_id, OP_RAFT_SNAP_CHUNK, tag, body)
                });
            if !valid {
                self.counters.inc_unknown_peer_drops();
                self.log_warn(
                    now_ms,
                    TAG_AUTH,
                    &format!(
                        "rejecting OP_RAFT_SNAP_CHUNK with invalid HMAC tag for peer id {chunk_from_id}"
                    ),
                );
                return;
            }
            body
        } else {
            payload
        };

        let peers = &self.peers;
        let self_id = self.id;
        let assembled_opt = self
            .snap_reassembler
            .ingest(peer_key, body, now_ms, |id| {
                id != self_id && peers.contains_key(&id)
            });
        let Some((from_id, assembled)) = assembled_opt else {
            return;
        };
        if from_id == self.id || !self.peers.contains_key(&from_id) {
            self.counters.inc_unknown_peer_drops();
            self.log_warn(
                now_ms,
                TAG_AUTH,
                &format!("rejecting OP_RAFT_SNAP_CHUNK from unknown/self peer id {from_id}"),
            );
            return;
        }
        let msg = match RaftMessage::decode(assembled.as_slice()) {
            Ok(m) => m,
            Err(e) => {
                self.counters.inc_step_decode_errors();
                self.log_warn(
                    now_ms,
                    TAG_RPC,
                    &format!("raft snap decode error from peer {from_id}: {e}"),
                );
                return;
            }
        };
        if msg.from != from_id || msg.from == self.id || !self.peers.contains_key(&msg.from) {
            self.counters.inc_unknown_peer_drops();
            self.log_warn(
                now_ms,
                TAG_AUTH,
                &format!(
                    "rejecting OP_RAFT_SNAP_CHUNK with mismatched/unknown msg.from={} (chunk from_id={from_id})",
                    msg.from
                ),
            );
            return;
        }
        if let Err(e) = self.raw_node.step(msg) {
            self.log_warn(
                now_ms,
                TAG_RPC,
                &format!("raft snap step error from peer {from_id}: {e}"),
            );
        }
    }

    fn handle_propose(&mut self, peer_key: u64, request_id: u64, payload: &[u8], now_ms: u64) {
        if !self.require_leader(peer_key, request_id, now_ms) {
            return;
        }
        let mut env = match ProposeEnvelope::from_capnp(payload) {
            Ok(e) => e,
            Err(e) => {
                self.complete(
                    peer_key,
                    request_id,
                    Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    now_ms,
                );
                return;
            }
        };
        // Fast-path exact-once replay check on the leader.
        if let Some(epoch) = self
            .state
            .lookup_applied_proposal(env.client_id, env.proposal_seq)
        {
            self.complete(
                peer_key,
                request_id,
                Reply::ok(epoch.to_le_bytes().to_vec()),
                now_ms,
            );
            return;
        }
        let max_lease = now_ms.saturating_add(MAX_LEASE_MS);
        match &mut env.command {
            CnodeCommand::ExpireLeases { .. } => {
                self.complete(
                    peer_key,
                    request_id,
                    Reply::err_owned(CODE_INVALID_REQ, "ExpireLeases is internal-only".to_string()),
                    now_ms,
                );
                return;
            }
            CnodeCommand::RegisterNode { lease_until_ms, .. }
            | CnodeCommand::Heartbeat { lease_until_ms, .. } => {
                if *lease_until_ms > max_lease {
                    *lease_until_ms = max_lease;
                }
            }
            CnodeCommand::AcquireLease {
                key,
                lease_until_ms,
                now_ms: cmd_now_ms,
                ttl_ms,
                ..
            }
            | CnodeCommand::RenewLease {
                key,
                lease_until_ms,
                now_ms: cmd_now_ms,
                ttl_ms,
                ..
            } => {
                if key.is_empty() {
                    self.complete(
                        peer_key,
                        request_id,
                        Reply::err_owned(
                            CODE_INVALID_REQ,
                            "lease key must not be empty".to_string(),
                        ),
                        now_ms,
                    );
                    return;
                }
                *cmd_now_ms = now_ms;
                if *ttl_ms > 0 {
                    *lease_until_ms = now_ms.saturating_add(*ttl_ms).min(max_lease);
                } else {
                    *lease_until_ms = (*lease_until_ms).min(max_lease);
                }
            }
            CnodeCommand::KvTxn {
                compares,
                ops,
                now_ms: cmd_now_ms,
            } => {
                *cmd_now_ms = now_ms;
                if ops.iter().any(|op| {
                    matches!(op, morze_cnode_proto::KvOp::Put { key, .. } if key.is_empty())
                }) {
                    self.complete(
                        peer_key,
                        request_id,
                        Reply::err_owned(CODE_INVALID_REQ, "kv key must not be empty".to_string()),
                        now_ms,
                    );
                    return;
                }
                let expired_err = compares.iter().find_map(|cmp| {
                    if let morze_cnode_proto::KvCompare::LeaseEpochEq { lease_key, epoch } = cmp {
                        let valid = self
                            .state
                            .leases
                            .get(lease_key)
                            .filter(|l| l.owner.is_some() && l.lease_until_ms > now_ms)
                            .map(|l| l.lease_epoch);
                        if valid != Some(*epoch) {
                            return Some(format!(
                                "lease {lease_key:?} expired or epoch mismatch: expected {epoch}, got {valid:?}"
                            ));
                        }
                    }
                    None
                });
                if let Some(msg) = expired_err {
                    self.complete(
                        peer_key,
                        request_id,
                        Reply::err_owned(CODE_TXN_FAILED, msg),
                        now_ms,
                    );
                    return;
                }
            }
            _ => {}
        }
        let packed_payload = env.to_capnp_packed();
        let pid = self.next_proposal_id;
        self.next_proposal_id += 1;
        let key = (self.id, self.raw_node.raft.term, pid);
        let ctx = encode_proposal_key(key);
        match self.raw_node.propose(ctx, packed_payload) {
            Ok(()) => {
                self.pending_proposals.insert(key, (peer_key, request_id));
            }
            Err(e) => {
                self.complete(
                    peer_key,
                    request_id,
                    Reply::err_owned(CODE_RAFT_ERR, e.to_string()),
                    now_ms,
                );
            }
        }
    }

    fn handle_conf_change(&mut self, peer_key: u64, request_id: u64, payload: &[u8], now_ms: u64) {
        if !self.require_leader(peer_key, request_id, now_ms) {
            return;
        }
        let req: ConfChangeReq = match ConfChangeReq::from_capnp(payload) {
            Ok(r) => r,
            Err(e) => {
                self.complete(
                    peer_key,
                    request_id,
                    Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    now_ms,
                );
                return;
            }
        };
        let (change_type, node_id, peer_addr_opt) = match req {
            ConfChangeReq::AddVoter { id, addr } => {
                if let Err(e) = addr.parse::<SocketAddr>() {
                    self.complete(
                        peer_key,
                        request_id,
                        Reply::err_owned(
                            CODE_INVALID_REQ,
                            format!("invalid voter addr {addr:?}: {e}"),
                        ),
                        now_ms,
                    );
                    return;
                }
                (ConfChangeType::AddNode, id, Some(addr))
            }
            ConfChangeReq::RemoveVoter { id } => (ConfChangeType::RemoveNode, id, None),
        };
        let cc = ConfChangeV2 {
            changes: vec![ConfChangeSingle {
                change_type: change_type as i32,
                node_id,
            }],
            ..Default::default()
        };
        let pid = self.next_proposal_id;
        self.next_proposal_id += 1;
        let key = (self.id, self.raw_node.raft.term, pid);
        let mut ctx = encode_proposal_key(key);
        if let Some(addr) = peer_addr_opt {
            ctx.extend_from_slice(addr.as_bytes());
        }
        match self.raw_node.propose_conf_change(ctx, cc) {
            Ok(()) => {
                self.pending_proposals.insert(key, (peer_key, request_id));
            }
            Err(e) => {
                self.complete(
                    peer_key,
                    request_id,
                    Reply::err_owned(CODE_RAFT_ERR, e.to_string()),
                    now_ms,
                );
            }
        }
    }

    pub(super) fn cached_map_bytes(&mut self) -> &[u8] {
        if !self.cached_map_valid || self.cached_map_epoch != self.state.map.map_epoch {
            self.cached_map_bytes = self.state.map.to_capnp();
            self.cached_map_epoch = self.state.map.map_epoch;
            self.cached_map_valid = true;
        }
        &self.cached_map_bytes
    }

    pub(super) fn record_map_delta(&mut self, delta: MapDelta) {
        if self
            .map_deltas
            .back()
            .is_some_and(|last| last.to_epoch != delta.from_epoch)
        {
            self.map_deltas.clear();
        }
        self.map_deltas.push_back(delta);
        while self.map_deltas.len() > MAX_MAP_DELTAS {
            self.map_deltas.pop_front();
        }
    }

    pub(super) fn build_get_map_resp_bytes(&mut self, req: &GetMapReq) -> Vec<u8> {
        let current_epoch = self.state.map.map_epoch;
        if req.chunk_offset == 0 && req.since_epoch > 0 {
            if req.since_epoch == current_epoch {
                return GetMapResp {
                    map_epoch: current_epoch,
                    body: GetMapBody::Unchanged,
                }
                .to_capnp();
            }
            if req.since_epoch < current_epoch {
                if let Some(deltas) = collect_deltas(&self.map_deltas, req.since_epoch, current_epoch)
                {
                    let est_records: usize = deltas
                        .iter()
                        .map(|d| {
                            d.upsert_nodes.len()
                                + d.upsert_pools.len()
                                + d.upsert_acting_overrides.len()
                                + d.remove_acting_overrides.len()
                        })
                        .sum();
                    if deltas.len() <= 64 && est_records <= MAX_DELTA_RESP_BYTES / 64 {
                        let encoded = GetMapResp {
                            map_epoch: current_epoch,
                            body: GetMapBody::Deltas(deltas),
                        }
                        .to_capnp();
                        if encoded.len() <= MAX_DELTA_RESP_BYTES {
                            return encoded;
                        }
                    }
                }
            }
        }

        let max_chunk = if req.max_chunk_bytes == 0 {
            DEFAULT_MAP_CHUNK_BYTES
        } else {
            (req.max_chunk_bytes as usize).min(MAX_MAP_CHUNK_BYTES)
        };
        let requested_offset = if req.expected_epoch != 0 && req.expected_epoch != current_epoch {
            0
        } else {
            req.chunk_offset as usize
        };
        let bytes = self.cached_map_bytes();
        let total_bytes = bytes.len();
        let offset = requested_offset.min(total_bytes);
        let end = (offset + max_chunk).min(total_bytes);
        let has_more = end < total_bytes;
        GetMapResp {
            map_epoch: current_epoch,
            body: GetMapBody::Chunk {
                offset: offset as u32,
                total_bytes: total_bytes as u32,
                has_more,
                data: bytes[offset..end].to_vec(),
            },
        }
        .to_capnp()
    }
}

fn collect_deltas(
    ring: &VecDeque<MapDelta>,
    since_epoch: u64,
    target_epoch: u64,
) -> Option<Vec<MapDelta>> {
    if since_epoch >= target_epoch {
        return None;
    }
    let first = ring.front()?;
    let last = ring.back()?;
    if first.from_epoch > since_epoch || last.to_epoch != target_epoch {
        return None;
    }
    let mut out = Vec::new();
    let mut expected = since_epoch;
    for d in ring.iter() {
        if d.to_epoch <= since_epoch {
            continue;
        }
        if d.from_epoch != expected {
            return None;
        }
        expected = d.to_epoch;
        out.push(d.clone());
        if expected == target_epoch {
            return Some(out);
        }
    }
    None
}

fn pad8(n: usize) -> usize {
    (n + 7) & !7
}

fn approx_kv_entry_bytes(key: &str, entry: &KvEntry) -> usize {
    64 + pad8(key.len() + 1)
        + pad8(entry.value.len())
        + entry.lease_key.as_ref().map_or(0, |s| pad8(s.len() + 1))
}

fn approx_lease_record_bytes(rec: &LeaseRecord) -> usize {
    64 + pad8(rec.key.len() + 1)
}

pub(super) fn paginate_kv(map: &BTreeMap<String, KvEntry>, req: &KvListReq) -> KvListResp {
    let limit = if req.limit == 0 {
        DEFAULT_LIST_LIMIT
    } else {
        req.limit as usize
    };
    let mut entries = Vec::new();
    let mut approx_bytes = 64usize;
    let mut has_more = false;
    for (k, v) in prefix_range_after(map, &req.prefix, &req.cursor) {
        let entry_bytes = approx_kv_entry_bytes(k, v);
        if entries.len() >= limit
            || (!entries.is_empty() && approx_bytes + entry_bytes > MAX_LIST_PAGE_BYTES)
        {
            has_more = true;
            break;
        }
        approx_bytes += entry_bytes;
        entries.push((k.clone(), v.clone()));
    }
    let next_cursor = if has_more {
        entries.last().map(|(k, _)| k.clone()).unwrap_or_default()
    } else {
        String::new()
    };
    KvListResp {
        entries,
        has_more,
        next_cursor,
    }
}

pub(super) fn paginate_leases(
    map: &BTreeMap<String, LeaseRecord>,
    req: &LeaseListReq,
    now_ms: u64,
) -> LeaseListResp {
    let limit = if req.limit == 0 {
        DEFAULT_LIST_LIMIT
    } else {
        req.limit as usize
    };
    let mut records = Vec::new();
    let mut approx_bytes = 64usize;
    let mut has_more = false;
    for (_, v) in prefix_range_after(map, &req.prefix, &req.cursor) {
        let rec_bytes = approx_lease_record_bytes(v);
        if records.len() >= limit
            || (!records.is_empty() && approx_bytes + rec_bytes > MAX_LIST_PAGE_BYTES)
        {
            has_more = true;
            break;
        }
        approx_bytes += rec_bytes;
        let mut rec = v.clone();
        if rec.lease_until_ms <= now_ms {
            rec.owner = None;
        }
        records.push(rec);
    }
    let next_cursor = if has_more {
        records.last().map(|r| r.key.clone()).unwrap_or_default()
    } else {
        String::new()
    };
    LeaseListResp {
        records,
        has_more,
        next_cursor,
    }
}

fn prefix_range_after<'a, V>(
    map: &'a BTreeMap<String, V>,
    prefix: &'a str,
    cursor: &'a str,
) -> impl Iterator<Item = (&'a String, &'a V)> {
    let start_bound = if !cursor.is_empty() && cursor >= prefix {
        std::ops::Bound::Excluded(cursor)
    } else {
        std::ops::Bound::Included(prefix)
    };
    map.range::<str, _>((start_bound, std::ops::Bound::Unbounded))
        .take_while(move |(k, _)| k.starts_with(prefix))
}

#[cfg(test)]
pub(super) fn prefix_range<'a, V>(
    map: &'a BTreeMap<String, V>,
    prefix: &'a str,
) -> impl Iterator<Item = (&'a String, &'a V)> {
    prefix_range_after(map, prefix, "")
}
