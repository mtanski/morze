//! Submission and polling state machine methods for [`AsyncSnodeClient`].

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;

use bytes::Bytes;
use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use cnode::placement::chunk_pg;
use shinkansen::bearer::Bearer;
use shinkansen::client::session::SubmitError;
use shinkansen::rpc::dispatch::{Event, Reply, CODE_OVERLOADED};

use super::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, OpKind, OpSlot,
    OpState, PeerState, SlotState, MAX_PEERS, STREAM_THRESHOLD_BYTES,
};
use crate::{
    encode_key_payload, encoding_id_for_pool, ensure_replicate, full_replica_count,
    place_chunk_or_degraded, read_quorum, resolve_target_addr, target_lane, write_append_payload,
    write_get_range_payload, write_quorum, write_versioned_put_ver_payload, PlacementCacheKey,
    SessionKey, SnodeClientError, OP_POOL_APPEND, OP_POOL_DELETE, OP_POOL_GET_RANGE_VER,
    OP_POOL_GET_VER, OP_POOL_PUT_VER, OP_POOL_SEAL, PLACEMENT_CACHE_CAP,
};

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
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
        ensure_replicate(prot)?;
        let need = write_quorum(prot);
        let full_n = full_replica_count(prot);
        let mut payload = Vec::with_capacity(28 + data.len());
        write_append_payload(&mut payload, pool_id, chunk_id, offset, data);
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::Append,
            OP_POOL_APPEND,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a protected PUT using `OP_POOL_PUT_VER` (`0x1C`).
    pub fn submit_put_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        ensure_replicate(prot)?;
        self.write_seq = self.write_seq.wrapping_add(1);
        let seq = self.write_seq;
        let need = write_quorum(prot);
        let full_n = full_replica_count(prot);
        let epoch = self.map.map_epoch;
        let encoding_id = encoding_id_for_pool(&self.map, pool_id, prot)?;
        let mut payload = Vec::with_capacity(33 + data.len());
        write_versioned_put_ver_payload(
            &mut payload,
            pool_id,
            chunk_id,
            epoch,
            seq,
            encoding_id,
            data,
        );
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::Put,
            OP_POOL_PUT_VER,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a protected GET using `OP_POOL_GET_VER` (`0x1D`).
    pub fn submit_get_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        ensure_replicate(prot)?;
        let need = read_quorum(prot);
        let full_n = full_replica_count(prot);
        let payload = encode_key_payload(pool_id, chunk_id).to_vec();
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::Get,
            OP_POOL_GET_VER,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a single-RTT replicated byte-range GET using
    /// `OP_POOL_GET_RANGE_VER` (`0x1E`) at exact logical `offset` and `len`.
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
        ensure_replicate(prot)?;
        if len == 0 {
            let op_id = self.alloc_op_id();
            self.immediate_completions.push(AsyncSnodeCompletion {
                op_id,
                outcome: AsyncSnodeOutcome::GetOk { data: Vec::new() },
            });
            return Ok(op_id);
        }
        let need = read_quorum(prot);
        let full_n = full_replica_count(prot);
        let mut payload = Vec::with_capacity(32);
        write_get_range_payload(&mut payload, pool_id, chunk_id, offset, len);
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::GetRange { max_len: len },
            OP_POOL_GET_RANGE_VER,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a replicated SEAL (`OP_POOL_SEAL`).
    pub fn submit_seal_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        ensure_replicate(prot)?;
        let need = write_quorum(prot);
        let full_n = full_replica_count(prot);
        let payload = encode_key_payload(pool_id, chunk_id).to_vec();
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::Seal,
            OP_POOL_SEAL,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Submit a protected DELETE (`OP_POOL_DELETE`).
    pub fn submit_delete_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        ensure_replicate(prot)?;
        let need = write_quorum(prot);
        let full_n = full_replica_count(prot);
        let payload = encode_key_payload(pool_id, chunk_id).to_vec();
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::Delete,
            OP_POOL_DELETE,
            need,
            full_n,
            payload,
            now_ms,
        )
    }

    /// Convenience wrapper around [`AsyncSnodeClient::poll_into`].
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
                if op.slots.iter().any(|s| s.state == SlotState::Pending) {
                    self.discard_pending_for(op_id);
                }
                let outcome = op
                    .take_terminal(now_ms, self.timeout_ms)
                    .unwrap_or_else(|| AsyncSnodeOutcome::Error(op.quorum_error(self.timeout_ms)));
                out.push(AsyncSnodeCompletion { op_id, outcome });
            }
        }
    }

    pub(crate) fn alloc_op_id(&mut self) -> AsyncSnodeOpId {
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

    pub(crate) fn ensure_peer(&mut self, addr: SessionKey) -> Result<(), SnodeClientError> {
        if !self.peers.contains_key(&addr) {
            if self.peers.len() >= MAX_PEERS {
                if let Some(&evict_key) = self
                    .peers
                    .iter()
                    .find(|(_, p)| p.pending.is_empty() && p.in_flight.is_empty())
                    .map(|(k, _)| k)
                {
                    self.peers.remove(&evict_key);
                } else {
                    return Err(SnodeClientError::TooManyPeers(MAX_PEERS));
                }
            }
            let session = (self.open_peer)(
                &mut self.mux_bearers,
                addr.0,
                addr.1,
                self.port_per_lane,
                self.shared_ring.as_ref(),
                self.auth_token.as_deref(),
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
            slots.push(OpSlot {
                state: SlotState::Pending,
                stream_buf: Vec::new(),
                overloaded_retries: 0,
                retry_at_ms: 0,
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
            },
        );

        for i in 0..self.target_addrs_scratch.len() {
            let addr = self.target_addrs_scratch[i];
            self.flush_peer_pending(addr, now_ms, None);
        }
        Ok(op_id)
    }

    fn flush_peer_pending(
        &mut self,
        addr: SessionKey,
        now_ms: u64,
        out: Option<&mut Vec<AsyncSnodeCompletion>>,
    ) {
        let mut failed_ops: Vec<AsyncSnodeOpId> = Vec::new();
        let max_checks = match self.peers.get(&addr) {
            Some(peer) => peer.pending.len(),
            None => return,
        };
        let mut checked = 0;
        while checked < max_checks {
            checked += 1;
            let Some(peer) = self.peers.get_mut(&addr) else {
                break;
            };
            let Some((op_id, slot_idx)) = peer.pending.pop_front() else {
                break;
            };
            let Some(op) = self.ops.get_mut(&op_id) else {
                continue;
            };
            if op.slots[slot_idx].state != SlotState::Pending {
                continue;
            }
            if now_ms < op.slots[slot_idx].retry_at_ms {
                peer.pending.push_back((op_id, slot_idx));
                continue;
            }
            peer.session.set_auth_token(self.auth_token.clone());
            let payload = &op.shared_payload;
            let res = if payload.len() > STREAM_THRESHOLD_BYTES {
                peer.session.submit_stream_idempotent(
                    op.op_code,
                    0,
                    op.epoch,
                    payload,
                    self.timeout_ms,
                    now_ms,
                    true,
                )
            } else {
                peer.session.submit_small(
                    op.op_code,
                    0,
                    op.epoch,
                    payload,
                    self.timeout_ms,
                    now_ms,
                    true,
                )
            };

            match res {
                Ok(req_id) => {
                    peer.in_flight.insert(req_id, (op_id, slot_idx));
                    op.slots[slot_idx].state = SlotState::InFlight(req_id);
                    op.slots[slot_idx].retry_at_ms = 0;
                }
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                    peer.pending.push_front((op_id, slot_idx));
                    break;
                }
                Err(e) => {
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
                self.complete_slot(addr, op_id, slot_idx, reply, now_ms, out);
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
                let mut retry_overloaded = false;
                if let Some(op) = self.ops.get_mut(&op_id) {
                    if op.slots[slot_idx].state == SlotState::InFlight(request_id) {
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                op.slots[slot_idx].stream_buf.extend_from_slice(&body);
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                if code == CODE_OVERLOADED
                                    && op.schedule_overloaded_retry(
                                        slot_idx, now_ms, code, &message,
                                    )
                                {
                                    retry_overloaded = true;
                                } else {
                                    op.slots[slot_idx].state = SlotState::Done;
                                    op.remaining = op.remaining.saturating_sub(1);
                                    op.record_rpc_error(code, message);
                                    finish_err = true;
                                }
                            }
                        }
                    }
                }
                if retry_overloaded {
                    if let Some(peer) = self.peers.get_mut(&addr) {
                        peer.in_flight.remove(&request_id);
                        peer.pending.push_back((op_id, slot_idx));
                    }
                } else if finish_err {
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
                        op.apply_ok_reply(Bytes::from(body));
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
        addr: SessionKey,
        op_id: AsyncSnodeOpId,
        slot_idx: usize,
        reply: Reply,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        let mut retry_overloaded = false;
        if let Some(op) = self.ops.get_mut(&op_id) {
            if op.slots[slot_idx].state == SlotState::Done {
                return;
            }
            match reply {
                Reply::Ok { body } => {
                    op.slots[slot_idx].state = SlotState::Done;
                    op.remaining = op.remaining.saturating_sub(1);
                    op.apply_ok_reply(body);
                }
                Reply::Err { code, message } => {
                    if code == CODE_OVERLOADED
                        && op.schedule_overloaded_retry(slot_idx, now_ms, code, &message)
                    {
                        retry_overloaded = true;
                    } else {
                        op.slots[slot_idx].state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        op.record_rpc_error(code, message);
                    }
                }
                Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                    op.slots[slot_idx].state = SlotState::Done;
                    op.remaining = op.remaining.saturating_sub(1);
                    op.degraded = true;
                    op.last_error = SnodeClientError::UnexpectedReply("chunk").to_string();
                }
            }
        }
        if retry_overloaded {
            if let Some(peer) = self.peers.get_mut(&addr) {
                peer.pending.push_back((op_id, slot_idx));
            }
            return;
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
        let outcome = match self.ops.get_mut(&op_id) {
            Some(op) => op.take_terminal(now_ms, self.timeout_ms),
            None => return,
        };
        if let Some(outcome) = outcome {
            if let Some(op) = self.ops.remove(&op_id) {
                if op.slots.iter().any(|s| s.state == SlotState::Pending) {
                    self.discard_pending_for(op_id);
                }
            }
            out.push(AsyncSnodeCompletion { op_id, outcome });
        }
    }
}
