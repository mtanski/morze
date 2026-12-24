//! Non-blocking `OP_RDMA_CONNECT` QP handshake lifecycle for
//! [`AsyncSnodeClient`].

use std::net::SocketAddr;

use morze_rdma::wire::{RdmaEndpointInfo, OP_RDMA_CONNECT};
use morze_rdma::QpHandle;
use shinkansen::bearer::Bearer;
use shinkansen::client::session::SubmitError;
use shinkansen::rpc::dispatch::Reply;

use super::{AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, SlotState};
use crate::rdma::{decode_connect_reply, should_evict_qp_on_rpc_error};
use crate::{SessionKey, SnodeClientError, CODE_NOT_FOUND, CODE_STALE_EPOCH};

/// In-flight non-blocking `OP_RDMA_CONNECT` handshake tracked on a `PeerState`.
pub(crate) struct RdmaConnectInflight {
    pub(crate) req_id: Option<u64>,
    pub(crate) local_qp: QpHandle,
    pub(crate) local_info: RdmaEndpointInfo,
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    /// Return `Ok(Some(qp_id))` if `addr` already has a connected QP, or
    /// `Ok(None)` after ensuring an `OP_RDMA_CONNECT` handshake is queued on
    /// `addr`'s `PeerState`.
    pub(crate) fn ensure_peer_qp_or_connect(
        &mut self,
        addr: SessionKey,
    ) -> Result<Option<u32>, SnodeClientError> {
        if let Some((qp_id, _)) = self
            .rdma_state
            .as_ref()
            .and_then(|s| s.get_qp(&addr))
        {
            return Ok(Some(qp_id));
        }
        if !self.target_supports_rdma(addr) {
            return Err(SnodeClientError::RdmaFallbackRequired(format!(
                "target {} does not advertise RdmaCaps in ClusterMap",
                addr.0
            )));
        }
        let already_connecting = self
            .peers
            .get(&addr)
            .is_some_and(|p| p.rdma_connect_inflight.is_some());
        if !already_connecting {
            let (local_qp, local_info) = self
                .rdma_state
                .as_mut()
                .ok_or_else(|| {
                    SnodeClientError::Submit("RDMA state is not initialized".to_string())
                })?
                .prepare_local_qp()?;
            if let Some(peer) = self.peers.get_mut(&addr) {
                peer.rdma_connect_inflight = Some(RdmaConnectInflight {
                    req_id: None,
                    local_qp,
                    local_info,
                });
            } else if let Some(state) = self.rdma_state.as_mut() {
                state.destroy_local_qp(local_qp);
                return Err(SnodeClientError::Submit(
                    "peer missing while initiating OP_RDMA_CONNECT".to_string(),
                ));
            }
        }
        Ok(None)
    }

    /// Submit a pending `OP_RDMA_CONNECT` on `addr`'s session if its local QP
    /// has been prepared but not yet assigned a Shinkansen request id.
    pub(crate) fn flush_peer_rdma_connect(
        &mut self,
        addr: SessionKey,
        now_ms: u64,
        failed_ops: &mut Vec<AsyncSnodeOpId>,
    ) {
        let needs_submit = self.peers.get(&addr).is_some_and(|p| {
            p.rdma_connect_inflight
                .as_ref()
                .is_some_and(|c| c.req_id.is_none())
        });
        if !needs_submit {
            return;
        }
        let epoch = self.map.map_epoch;
        let timeout_ms = self.timeout_ms;
        let auth_token = self.auth_token.clone();
        let res = {
            let Some(peer) = self.peers.get_mut(&addr) else {
                return;
            };
            let Some(inflight) = peer.rdma_connect_inflight.as_ref() else {
                return;
            };
            let payload = inflight.local_info.to_bytes();
            peer.session.set_auth_token(auth_token);
            peer.session.submit_small(
                OP_RDMA_CONNECT,
                0,
                epoch,
                &payload,
                timeout_ms,
                now_ms,
                false,
            )
        };
        match res {
            Ok(req_id) => {
                if let Some(inflight) = self
                    .peers
                    .get_mut(&addr)
                    .and_then(|p| p.rdma_connect_inflight.as_mut())
                {
                    inflight.req_id = Some(req_id);
                }
            }
            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {}
            Err(e) => {
                let msg = SnodeClientError::Submit(format!("OP_RDMA_CONNECT submit failed: {e:?}"))
                    .to_string();
                self.fail_peer_rdma_connect(addr, &msg, failed_ops);
            }
        }
    }

    pub(crate) fn handle_rdma_connect_reply(
        &mut self,
        addr: SessionKey,
        reply: Reply,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        let Some(inflight) = self
            .peers
            .get_mut(&addr)
            .and_then(|p| p.rdma_connect_inflight.take())
        else {
            return;
        };
        let connect_res = match reply {
            Reply::Ok { body } => match decode_connect_reply(&body) {
                Ok((qp_id, remote_info)) => match self.rdma_state.as_mut() {
                    Some(state) => {
                        match state.finalize_local_qp(addr, inflight.local_qp, qp_id, remote_info) {
                            Ok(()) => Ok(qp_id),
                            Err(e) => Err(e),
                        }
                    }
                    None => Err(SnodeClientError::Submit(
                        "RDMA state missing during OP_RDMA_CONNECT completion".to_string(),
                    )),
                },
                Err(e) => {
                    if let Some(state) = self.rdma_state.as_mut() {
                        state.destroy_local_qp(inflight.local_qp);
                    }
                    Err(e)
                }
            },
            Reply::Err { code, message } => {
                if let Some(state) = self.rdma_state.as_mut() {
                    state.destroy_local_qp(inflight.local_qp);
                }
                Err(SnodeClientError::Rpc { code, message })
            }
            Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                if let Some(state) = self.rdma_state.as_mut() {
                    state.destroy_local_qp(inflight.local_qp);
                }
                Err(SnodeClientError::UnexpectedReply("chunk"))
            }
        };

        match connect_res {
            Ok(qp_id) => {
                let mut waiting = Vec::new();
                if let Some(peer) = self.peers.get_mut(&addr) {
                    while let Some(pair) = peer.rdma_pending.pop_front() {
                        waiting.push(pair);
                    }
                }
                let mut failed_ops = Vec::new();
                for (op_id, slot_idx) in waiting {
                    let encoded = self.rdma_ops.get(&op_id).map(|rdma_op| {
                        let slot_key = self
                            .ops
                            .get(&op_id)
                            .and_then(|op| op.slots.get(slot_idx))
                            .map(|s| s.shard_idx)
                            .unwrap_or(slot_idx);
                        rdma_op.encode_slot_payload(slot_key, qp_id)
                    });
                    match encoded {
                        Some(Ok(payload)) => {
                            if let Some(op) = self.ops.get_mut(&op_id) {
                                if let Some(slot) = op.slots.get_mut(slot_idx) {
                                    if slot.state == SlotState::Pending {
                                        slot.payload = Some(payload);
                                        if let Some(peer) = self.peers.get_mut(&addr) {
                                            peer.pending.push_back((op_id, slot_idx));
                                        }
                                    }
                                }
                            }
                        }
                        Some(Err(e)) => {
                            if let Some(op) = self.ops.get_mut(&op_id) {
                                if let Some(slot) = op.slots.get_mut(slot_idx) {
                                    if slot.state != SlotState::Done {
                                        slot.state = SlotState::Done;
                                        op.remaining = op.remaining.saturating_sub(1);
                                        op.degraded = true;
                                        op.last_error = e.to_string();
                                        failed_ops.push(op_id);
                                    }
                                }
                            }
                        }
                        None => {}
                    }
                }
                self.flush_peer_pending(addr, now_ms, Some(out));
                for op_id in failed_ops {
                    self.maybe_finish_op(op_id, now_ms, out);
                }
            }
            Err(err) => {
                let mut failed_ops = Vec::new();
                self.fail_peer_rdma_pending_with_err(addr, err, &mut failed_ops);
                for op_id in failed_ops {
                    self.maybe_finish_op(op_id, now_ms, out);
                }
            }
        }
    }

    fn fail_peer_rdma_connect(
        &mut self,
        addr: SessionKey,
        msg: &str,
        failed_ops: &mut Vec<AsyncSnodeOpId>,
    ) {
        if let Some(inflight) = self
            .peers
            .get_mut(&addr)
            .and_then(|p| p.rdma_connect_inflight.take())
        {
            if let Some(state) = self.rdma_state.as_mut() {
                state.destroy_local_qp(inflight.local_qp);
            }
        }
        self.fail_peer_rdma_pending_with_err(
            addr,
            SnodeClientError::Submit(msg.to_string()),
            failed_ops,
        );
    }

    fn fail_peer_rdma_pending_with_err(
        &mut self,
        addr: SessionKey,
        err: SnodeClientError,
        failed_ops: &mut Vec<AsyncSnodeOpId>,
    ) {
        let mut waiting = Vec::new();
        if let Some(peer) = self.peers.get_mut(&addr) {
            while let Some(pair) = peer.rdma_pending.pop_front() {
                waiting.push(pair);
            }
        }
        let msg = err.to_string();
        let status_code = match err {
            SnodeClientError::Rpc { code, .. } => Some(code),
            _ => None,
        };
        for (op_id, slot_idx) in waiting {
            if let Some(op) = self.ops.get_mut(&op_id) {
                if let Some(slot) = op.slots.get_mut(slot_idx) {
                    if slot.state != SlotState::Done {
                        slot.state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        op.degraded = true;
                        op.last_error = msg.clone();
                        if let Some(code) = status_code {
                            op.last_status_code = Some(code);
                            if code == CODE_STALE_EPOCH {
                                op.saw_stale = true;
                            } else if code == CODE_NOT_FOUND {
                                op.not_found_error = Some((code, msg.clone()));
                            }
                        }
                        if !failed_ops.contains(&op_id) {
                            failed_ops.push(op_id);
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn evict_rdma_qp_if_needed(&mut self, addr: &SessionKey, code: u16) {
        if should_evict_qp_on_rpc_error(code) {
            if let Some(state) = self.rdma_state.as_mut() {
                state.evict_qp(addr);
            }
        }
    }
}
