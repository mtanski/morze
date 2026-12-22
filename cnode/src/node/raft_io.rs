//! Raft `Ready` persistence, committed entry apply, and outbound peer transport.

use std::net::SocketAddr;

use morze_logging::{TAG_OUTBOX, TAG_SYSTEM};
use prost::Message as ProstMessage;
use raft::eraftpb::{ConfChangeType, ConfChangeV2, Entry, EntryType, Message as RaftMessage};
use raft::Storage;
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::Reply;
use shinkansen::transport::Budget;

use crate::state::{CnodeState, ProposeEnvelope};
use crate::wire::{
    CODE_INVALID_REQ, CODE_NOT_LEADER, CODE_RAFT_ERR, OP_RAFT_SNAP_CHUNK, OP_RAFT_STEP,
};

use super::snap::{encode_raft_snap_chunks, MAX_SNAPSHOT_PACKED_BYTES};
use super::{
    parse_proposal_key, peer_client_bind_addr, sign_raft_frame, CnodeServer, CLIENT_FRAME_SIZE,
    MAX_OUTBOUND_QUEUE_PER_PEER, PROPOSAL_CTX_LEN, RAFT_STEP_DIRECT_MAX_BYTES, RPC_TIMEOUT_MS,
    SNAPSHOT_INTERVAL,
};

impl CnodeServer {
    pub(super) fn process_ready(&mut self, now_ms: u64) -> bool {
        if !self.raw_node.has_ready() {
            return false;
        }
        let mut ready = self.raw_node.ready();

        // 1. Send messages that don't depend on persistence first.
        if !ready.messages().is_empty() {
            self.send_raft_messages(ready.take_messages(), now_ms);
        }

        // 2. Persist snapshot, entries, and hard state atomically to redb.
        let hs = ready.hs().cloned();
        let entries = ready.entries().to_vec();
        let snap = if ready.snapshot().is_empty() {
            None
        } else {
            Some(ready.snapshot().clone())
        };
        if hs.is_some() || !entries.is_empty() || snap.is_some() {
            if let Err(e) = self
                .raw_node
                .mut_store()
                .persist_ready(hs.as_ref(), &entries, snap.as_ref())
            {
                self.set_fatal(
                    now_ms,
                    format!("cnode-{}: fatal persist_ready error: {e}", self.id),
                );
                return true;
            }
        }

        // 2b. Apply snapshot to CnodeState if delivered.
        if let Some(ref s) = snap {
            if !s.data.is_empty() {
                match CnodeState::from_capnp_packed(&s.data) {
                    Ok(restored) => {
                        self.state = restored;
                        self.cached_map_valid = false;
                        self.map_deltas.clear();
                        let snap_idx = s.get_metadata().index;
                        self.applied_index = self.applied_index.max(snap_idx);
                        self.last_snapshot_index = self.last_snapshot_index.max(snap_idx);
                    }
                    Err(e) => {
                        self.set_fatal(
                            now_ms,
                            format!("cnode-{}: fatal snapshot decode error: {e}", self.id),
                        );
                        return true;
                    }
                }
            }
        }

        // 3. Apply committed entries to CnodeState.
        self.apply_entries(ready.take_committed_entries(), now_ms);

        // 4. Send persisted messages (if any).
        if !ready.persisted_messages().is_empty() {
            self.send_raft_messages(ready.take_persisted_messages(), now_ms);
        }

        // 5. Advance Raft and process light ready.
        let mut light_rd = self.raw_node.advance(ready);
        if let Some(commit) = light_rd.commit_index() {
            let mut hs = self.raw_node.raft.hard_state();
            hs.commit = commit;
            if let Err(e) = self.raw_node.mut_store().persist_ready(Some(&hs), &[], None) {
                self.set_fatal(
                    now_ms,
                    format!("cnode-{}: fatal persist_ready (commit) error: {e}", self.id),
                );
                return true;
            }
        }
        self.send_raft_messages(light_rd.take_messages(), now_ms);
        self.apply_entries(light_rd.take_committed_entries(), now_ms);
        self.raw_node.advance_apply();

        // 6. Trigger automatic snapshot + compaction every SNAPSHOT_INTERVAL applied entries.
        if self.applied_index >= self.last_snapshot_index + SNAPSHOT_INTERVAL {
            let snap_idx = self.applied_index;
            if let Ok(term) = self.raw_node.store().term(snap_idx) {
                let conf_state = self
                    .raw_node
                    .store()
                    .initial_state()
                    .map(|s| s.conf_state)
                    .unwrap_or_default();
                let data = self.state.to_capnp_packed();
                if data.len() > MAX_SNAPSHOT_PACKED_BYTES {
                    self.last_snapshot_index = snap_idx;
                    self.log_warn(
                        now_ms,
                        TAG_SYSTEM,
                        &format!(
                            "skipping snapshot at {snap_idx}: packed size {} exceeds MAX_SNAPSHOT_PACKED_BYTES ({})",
                            data.len(),
                            MAX_SNAPSHOT_PACKED_BYTES
                        ),
                    );
                } else {
                    match self
                        .raw_node
                        .mut_store()
                        .create_snapshot(snap_idx, term, conf_state, data)
                    {
                        Ok(()) => {
                            self.last_snapshot_index = snap_idx;
                        }
                        Err(e) => {
                            self.log_error(
                                now_ms,
                                TAG_SYSTEM,
                                &format!("failed to create snapshot at {snap_idx}: {e}"),
                            );
                        }
                    }
                }
            }
        }
        true
    }

    pub(super) fn apply_entries(&mut self, entries: Vec<Entry>, now_ms: u64) {
        for entry in entries {
            self.applied_index = entry.index;
            let key = parse_proposal_key(&entry.context);

            let reply = match entry.get_entry_type() {
                EntryType::EntryNormal => {
                    if entry.data.is_empty() {
                        None
                    } else {
                        match ProposeEnvelope::from_capnp_packed(&entry.data) {
                            Ok(env) => match self.state.apply_envelope(env) {
                                Ok((epoch, delta_opt)) => {
                                    if let Some(delta) = delta_opt {
                                        self.cached_map_valid = false;
                                        self.record_map_delta(delta);
                                    }
                                    Some(Reply::ok(epoch.to_le_bytes().to_vec()))
                                }
                                Err(e) => Some(Reply::err_owned(e.wire_code(), e.to_string())),
                            },
                            Err(e) => Some(Reply::err_owned(CODE_INVALID_REQ, e.to_string())),
                        }
                    }
                }
                EntryType::EntryConfChangeV2 => match ConfChangeV2::decode(entry.data.as_slice()) {
                    Ok(cc) => {
                        let added_addr = if entry.context.len() > PROPOSAL_CTX_LEN {
                            std::str::from_utf8(&entry.context[PROPOSAL_CTX_LEN..])
                                .ok()
                                .and_then(|s| s.parse::<SocketAddr>().ok())
                        } else {
                            None
                        };
                        match self.raw_node.apply_conf_change(&cc) {
                            Ok(cs) => {
                                if let Err(e) = self.raw_node.mut_store().set_conf_state(&cs) {
                                    self.set_fatal(
                                        now_ms,
                                        format!(
                                            "cnode-{}: fatal set_conf_state error: {e}",
                                            self.id
                                        ),
                                    );
                                }
                                let mut peers_changed = false;
                                for change in &cc.changes {
                                    match change.change_type() {
                                        ConfChangeType::AddNode => {
                                            if let Some(addr) = added_addr {
                                                self.peers.insert(change.node_id, addr);
                                                peers_changed = true;
                                            }
                                        }
                                        ConfChangeType::RemoveNode => {
                                            if self.peers.remove(&change.node_id).is_some() {
                                                peers_changed = true;
                                            }
                                            self.peer_clients.remove(&change.node_id);
                                            self.outbound_queues.remove(&change.node_id);
                                        }
                                        _ => {}
                                    }
                                }
                                if peers_changed {
                                    let entries: Vec<(u64, String)> = self
                                        .peers
                                        .iter()
                                        .map(|(&id, addr)| (id, addr.to_string()))
                                        .collect();
                                    if let Err(e) = self.raw_node.mut_store().save_peers(&entries) {
                                        self.set_fatal(
                                            now_ms,
                                            format!(
                                                "cnode-{}: fatal save_peers error: {e}",
                                                self.id
                                            ),
                                        );
                                    }
                                }
                                Some(Reply::ok(self.state.map.map_epoch.to_le_bytes().to_vec()))
                            }
                            Err(e) => Some(Reply::err_owned(CODE_RAFT_ERR, e.to_string())),
                        }
                    }
                    Err(e) => Some(Reply::err_owned(CODE_INVALID_REQ, e.to_string())),
                },
                _ => None,
            };

            if let (Some(key), Some(reply)) = (key, reply) {
                if let Some((pk, req_id)) = self.pending_proposals.remove(&key) {
                    self.complete(pk, req_id, reply, now_ms);
                }
            }
        }
    }

    pub(super) fn fail_pending_proposals(&mut self, now_ms: u64) {
        let leader_addr = self.leader_addr().unwrap_or_default();
        let drained: Vec<_> = self.pending_proposals.drain().collect();
        for (_, (pk, req_id)) in drained {
            self.complete(
                pk,
                req_id,
                Reply::err_owned(CODE_NOT_LEADER, leader_addr.clone()),
                now_ms,
            );
        }
    }

    pub(super) fn send_raft_messages(&mut self, msgs: Vec<RaftMessage>, now_ms: u64) {
        for msg in msgs {
            let to = msg.to;
            let Some(&addr) = self.peers.get(&to) else {
                continue;
            };
            let payload = msg.encode_to_vec();
            if !self.peer_clients.contains_key(&to) {
                let local = peer_client_bind_addr(addr);
                match BatchIoUring::bind(local, CLIENT_FRAME_SIZE) {
                    Ok(bearer) => {
                        let mut client =
                            Session::client(bearer, Budget::new(32, CLIENT_FRAME_SIZE), addr);
                        client.set_auth_token(self.auth_token.clone());
                        self.peer_clients.insert(to, client);
                    }
                    Err(e) => {
                        self.counters.inc_outbound_submit_errors();
                        self.log_warn(
                            now_ms,
                            TAG_OUTBOX,
                            &format!(
                                "bind peer client bearer for peer {to} ({addr}) failed: {e}"
                            ),
                        );
                        continue;
                    }
                }
            }
            let mut dropped = 0u64;
            let self_id = self.id;
            let q = self.outbound_queues.entry(to).or_default();
            if payload.len() > RAFT_STEP_DIRECT_MAX_BYTES {
                let transfer_id = self.next_snap_transfer_id;
                self.next_snap_transfer_id += 1;
                let chunks = encode_raft_snap_chunks(self_id, transfer_id, &payload);
                for chunk in chunks {
                    let frame = match self.raft_self_key.as_ref() {
                        Some(key) => sign_raft_frame(key, self_id, OP_RAFT_SNAP_CHUNK, &chunk),
                        None => chunk,
                    };
                    if q.len() >= MAX_OUTBOUND_QUEUE_PER_PEER {
                        q.pop_front();
                        dropped += 1;
                    }
                    q.push_back((OP_RAFT_SNAP_CHUNK, frame));
                }
            } else {
                let mut body = Vec::with_capacity(8 + payload.len());
                body.extend_from_slice(&self_id.to_le_bytes());
                body.extend_from_slice(&payload);
                let frame = match self.raft_self_key.as_ref() {
                    Some(key) => sign_raft_frame(key, self_id, OP_RAFT_STEP, &body),
                    None => body,
                };
                if q.len() >= MAX_OUTBOUND_QUEUE_PER_PEER {
                    q.pop_front();
                    dropped += 1;
                }
                q.push_back((OP_RAFT_STEP, frame));
            }
            if dropped > 0 {
                for _ in 0..dropped {
                    self.counters.inc_outbound_queue_drops();
                }
                self.log_warn(
                    now_ms,
                    TAG_OUTBOX,
                    &format!("dropped {dropped} queued outbound Raft message(s) for peer {to}"),
                );
            }
        }
        self.flush_outbound(now_ms);
    }

    pub(super) fn flush_outbound(&mut self, now_ms: u64) -> bool {
        let mut progressed = false;
        let mut warnings: Vec<String> = Vec::new();
        for (&to, client) in self.peer_clients.iter_mut() {
            if !client.poll(now_ms).is_empty() {
                progressed = true;
            }
            let Some(queue) = self.outbound_queues.get_mut(&to) else {
                continue;
            };
            let mut sent = 0usize;
            while let Some((op, payload)) = queue.front() {
                let res = if payload.len() > 8192 {
                    client.submit_stream_idempotent(
                        *op,
                        0,
                        0,
                        payload,
                        RPC_TIMEOUT_MS,
                        now_ms,
                        false,
                    )
                } else {
                    client.submit_small(*op, 0, 0, payload, RPC_TIMEOUT_MS, now_ms, false)
                };
                match res {
                    Ok(_) => {
                        queue.pop_front();
                        sent += 1;
                    }
                    Err(SubmitError::Handshake | SubmitError::NoCredit) => break,
                    Err(e) => {
                        self.counters.inc_outbound_submit_errors();
                        warnings.push(format!(
                            "dropping outbound Raft message to peer {to} (op={op:#x}, {} bytes): {e}",
                            payload.len()
                        ));
                        queue.pop_front();
                    }
                }
            }
            if sent > 0 {
                progressed = true;
            }
        }
        for msg in warnings {
            self.log_warn(now_ms, TAG_OUTBOX, &msg);
        }
        progressed
    }
}
