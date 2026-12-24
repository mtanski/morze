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

    /// Submit a protected PUT using `OP_POOL_PUT_VER` (`0x1C`) for replicated
    /// pools or per-shard `OP_POOL_PUT` (`0x15`) for EC/ULRC pools.
    pub fn submit_put_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        if !matches!(prot, ProtectionSpec::Replicate { .. }) {
            return self.submit_put_stripe(pool_id, chunk_id, data, prot, now_ms);
        }
        self.write_seq = self.write_seq.wrapping_add(1);
        if self.write_seq == 0 {
            self.write_epoch = self.write_epoch.wrapping_add(1).max(1);
            self.write_seq = 1;
        }
        let ver_epoch = self.write_epoch;
        let seq = self.write_seq;
        let need = write_quorum(prot);
        let full_n = full_replica_count(prot);
        let encoding_id = encoding_id_for_pool(&self.map, pool_id, prot)?;
        let mut payload = Vec::with_capacity(33 + data.len());
        write_versioned_put_ver_payload(
            &mut payload,
            pool_id,
            chunk_id,
            ver_epoch,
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

    /// Submit a protected GET using `OP_POOL_GET_VER` (`0x1D`) for replicated
    /// pools or striped `OP_POOL_GET` (`0x16`) for EC/ULRC pools.
    pub fn submit_get_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        if !matches!(prot, ProtectionSpec::Replicate { .. }) {
            return self.submit_get_stripe(pool_id, chunk_id, prot, None, now_ms);
        }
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
        if !matches!(prot, ProtectionSpec::Replicate { .. }) {
            return self.submit_delete_stripe(pool_id, chunk_id, prot, now_ms);
        }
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
            let kind = self.ops.get(&op_id).map(|op| op.kind);
            match kind {
                Some(OpKind::GetStripe | OpKind::GetRangeUlrc) => {
                    self.advance_stripe_op(op_id, now_ms, out);
                    continue;
                }
                Some(OpKind::GetMr { .. }) => {
                    self.advance_rdma_get_op(op_id, now_ms, out);
                    continue;
                }
                Some(OpKind::Repair) => {
                    self.advance_repair_op(op_id, now_ms, out);
                    continue;
                }
                _ => {}
            }
            if let Some(mut op) = self.ops.remove(&op_id) {
                self.evict_timed_out_op_peers(op_id);
                self.finish_rdma_op(op_id);
                let outcome = op
                    .take_terminal(now_ms, self.timeout_ms)
                    .unwrap_or_else(|| AsyncSnodeOutcome::Error(op.quorum_error(self.timeout_ms)));
                out.push(AsyncSnodeCompletion { op_id, outcome });
            }
        }
    }

    /// Cancel `op_id` on all peers and evict any peer session that still had
    /// `op_id` queued or in-flight when the op's deadline expired.
    ///
    /// Without evicting on deadline expiry, a restarted `snode` bound to the
    /// same UDP port can leave a dead established session cached indefinitely
    /// if the client-side deadline fires before the transport's `Event::TimedOut`.
    fn evict_timed_out_op_peers(&mut self, op_id: AsyncSnodeOpId) {
        self.evict_scratch.clear();
        for (&addr, peer) in &mut self.peers {
            let had_op = peer.pending.iter().any(|&(id, _)| id == op_id)
                || peer.in_flight.values().any(|&(id, _)| id == op_id)
                || peer.rdma_pending.iter().any(|&(id, _)| id == op_id);
            if had_op {
                self.evict_scratch.push(addr);
            }
        }
        self.cancel_op_slots(op_id);
        for i in 0..self.evict_scratch.len() {
            let addr = self.evict_scratch[i];
            if let Some(peer) = self.peers.remove(&addr) {
                if let Some(inflight) = peer.rdma_connect_inflight {
                    if let Some(state) = self.rdma_state.as_mut() {
                        state.destroy_local_qp(inflight.local_qp);
                    }
                }
            }
            if let Some(state) = self.rdma_state.as_mut() {
                state.evict_qp(&addr);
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
                    .find(|(_, p)| {
                        p.pending.is_empty()
                            && p.in_flight.is_empty()
                            && p.rdma_pending.is_empty()
                            && p.rdma_connect_inflight.is_none()
                    })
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
                    rdma_connect_inflight: None,
                    rdma_pending: VecDeque::new(),
                },
            );
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn peer_session_mut(
        &mut self,
        addr: SessionKey,
    ) -> Result<&mut shinkansen::client::Session<shinkansen::bearer::MuxBearer<B>>, SnodeClientError>
    {
        self.ensure_peer(addr)?;
        let peer = self.peers.get_mut(&addr).expect("peer initialized");
        peer.session.set_auth_token(self.auth_token.clone());
        Ok(&mut peer.session)
    }

    #[cfg(test)]
    pub(crate) fn remove_peer_session(&mut self, addr: &SessionKey) {
        self.peers.remove(addr);
    }

    /// Submit a single-device raw RPC directly to `addr` without cluster-map
    /// placement lookup, multiplexed on the shared `peers` session map.
    pub(crate) fn submit_direct_op_at(
        &mut self,
        addr: SessionKey,
        op_code: u8,
        epoch: u64,
        payload: Vec<u8>,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.ensure_peer(addr)?;
        let op_id = self.alloc_op_id();
        let deadline_ms = now_ms.saturating_add(self.timeout_ms);
        self.ops.insert(
            op_id,
            OpState {
                kind: OpKind::DirectRaw,
                op_code,
                chunk_id: 0,
                epoch,
                need: 1,
                full_n: 1,
                target_count: 1,
                deadline_ms,
                shared_payload: payload,
                slots: vec![OpSlot {
                    state: SlotState::Pending,
                    stream_buf: Vec::new(),
                    overloaded_retries: 0,
                    retry_at_ms: 0,
                    payload: None,
                    shard_idx: 0,
                }],
                acked: 0,
                remaining: 1,
                max_len: 0,
                degraded: false,
                last_error: String::new(),
                last_status_code: None,
                priority_rpc_error: None,
                not_found_error: None,
                saw_stale: false,
                versioned_reads: Vec::new(),
                stripe: None,
            },
        );
        self.peers
            .get_mut(&addr)
            .expect("peer initialized")
            .pending
            .push_back((op_id, 0));
        self.flush_peer_pending(addr, now_ms, None);
        let mut out = Vec::new();
        self.maybe_finish_op(op_id, now_ms, &mut out);
        if !out.is_empty() {
            self.immediate_completions.append(&mut out);
        }
        Ok(op_id)
    }

    /// Drive `poll_into` until `op_id` completes, deferring any unrelated
    /// completions back into `immediate_completions` on return.
    pub(crate) fn poll_op_blocking(&mut self, op_id: AsyncSnodeOpId) -> AsyncSnodeOutcome {
        let mut backoff = morze_client_core::PollBackoff::new();
        let mut events = Vec::new();
        let mut deferred = Vec::new();
        let mut tick: usize = 0;
        let mut now = morze_client_core::now_ms();
        loop {
            if tick == 0 {
                now = morze_client_core::now_ms();
            }
            tick = (tick + 1) & (crate::POLL_CLOCK_STRIDE - 1);
            events.clear();
            self.poll_into(now, &mut events);
            let mut found = None;
            for comp in events.drain(..) {
                if comp.op_id == op_id && found.is_none() {
                    found = Some(comp.outcome);
                } else {
                    deferred.push(comp);
                }
            }
            if let Some(outcome) = found {
                if !deferred.is_empty() {
                    self.immediate_completions.append(&mut deferred);
                }
                return outcome;
            }
            if backoff.wait() {
                tick = 0;
            }
        }
    }

    pub(crate) fn cancel_op_slots(&mut self, op_id: AsyncSnodeOpId) {
        for peer in self.peers.values_mut() {
            peer.pending.retain(|&(id, _)| id != op_id);
            peer.in_flight.retain(|_, &mut (id, _)| id != op_id);
            peer.rdma_pending.retain(|&(id, _)| id != op_id);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit_uniform_op(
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
                payload: None,
                shard_idx: i,
            });
            self.peers
                .get_mut(&addr)
                .expect("peer initialized")
                .pending
                .push_back((op_id, slot_idx));
        }

        let remaining = slots.len();
        if remaining < need {
            self.cancel_op_slots(op_id);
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
                saw_stale: false,
                versioned_reads: Vec::new(),
                stripe: None,
            },
        );

        for i in 0..self.target_addrs_scratch.len() {
            let addr = self.target_addrs_scratch[i];
            self.flush_peer_pending(addr, now_ms, None);
        }
        let mut out = Vec::new();
        self.maybe_finish_op(op_id, now_ms, &mut out);
        if !out.is_empty() {
            self.immediate_completions.append(&mut out);
        }
        Ok(op_id)
    }

    pub(crate) fn flush_peer_pending(
        &mut self,
        addr: SessionKey,
        now_ms: u64,
        out: Option<&mut Vec<AsyncSnodeCompletion>>,
    ) {
        let mut failed_ops: Vec<AsyncSnodeOpId> = Vec::new();
        self.flush_peer_rdma_connect(addr, now_ms, &mut failed_ops);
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
            let Some(slot) = op.slots.get(slot_idx) else {
                continue;
            };
            if slot.state != SlotState::Pending {
                continue;
            }
            if now_ms < slot.retry_at_ms {
                peer.pending.push_back((op_id, slot_idx));
                continue;
            }
            peer.session.set_auth_token(self.auth_token.clone());
            let payload = op.slots[slot_idx]
                .payload
                .as_deref()
                .unwrap_or(&op.shared_payload);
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
                let is_rdma_connect = self.peers.get(&addr).is_some_and(|p| {
                    p.rdma_connect_inflight
                        .as_ref()
                        .and_then(|c| c.req_id)
                        == Some(request_id)
                });
                if is_rdma_connect {
                    self.handle_rdma_connect_reply(addr, reply, now_ms, out);
                    return;
                }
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
                    let is_in_flight = op
                        .slots
                        .get(slot_idx)
                        .is_some_and(|s| s.state == SlotState::InFlight(request_id));
                    if is_in_flight {
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                if let Some(slot) = op.slots.get_mut(slot_idx) {
                                    slot.stream_buf.extend_from_slice(&body);
                                }
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                if code == CODE_OVERLOADED
                                    && op.schedule_overloaded_retry(
                                        slot_idx, now_ms, code, &message,
                                    )
                                {
                                    retry_overloaded = true;
                                } else if let Some(slot) = op.slots.get_mut(slot_idx) {
                                    slot.state = SlotState::Done;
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
                let mut stripe_body: Option<Bytes> = None;
                let mut repair_body: Option<Bytes> = None;
                if let Some(op) = self.ops.get_mut(&op_id) {
                    if op
                        .slots
                        .get(slot_idx)
                        .is_some_and(|s| s.state == SlotState::InFlight(request_id))
                    {
                        op.slots[slot_idx].state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        let body = Bytes::from(std::mem::take(&mut op.slots[slot_idx].stream_buf));
                        if matches!(op.kind, OpKind::GetStripe | OpKind::GetRangeUlrc) {
                            stripe_body = Some(body);
                        } else if op.kind == OpKind::Repair {
                            repair_body = Some(body);
                        } else {
                            op.apply_ok_reply(body);
                        }
                    }
                }
                if let Some(body) = stripe_body {
                    self.apply_stripe_ok_reply(op_id, slot_idx, body, now_ms, out);
                } else if let Some(body) = repair_body {
                    self.apply_repair_ok_reply(op_id, slot_idx, body, now_ms, out);
                } else {
                    self.maybe_finish_op(op_id, now_ms, out);
                }
            }
            Event::TimedOut { request_id, .. } => {
                let has = self.peers.get(&addr).is_some_and(|p| {
                    p.in_flight.contains_key(&request_id)
                        || p.rdma_connect_inflight
                            .as_ref()
                            .and_then(|c| c.req_id)
                            == Some(request_id)
                });
                if has {
                    let msg = SnodeClientError::Timeout(self.timeout_ms).to_string();
                    self.fail_peer_slots(addr, &msg, now_ms, out);
                }
                if !self.evict_scratch.contains(&addr) {
                    self.evict_scratch.push(addr);
                }
            }
            _ => {}
        }
    }

    pub(crate) fn complete_slot(
        &mut self,
        addr: SessionKey,
        op_id: AsyncSnodeOpId,
        slot_idx: usize,
        reply: Reply,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        let mut retry_overloaded = false;
        let mut stripe_body: Option<Bytes> = None;
        let mut rdma_get_body: Option<Bytes> = None;
        let mut repair_body: Option<Bytes> = None;
        let mut repair_err = false;
        let mut rdma_evict_code: Option<u16> = None;
        let mut rdma_get_err: Option<(u16, String)> = None;
        if let Some(op) = self.ops.get_mut(&op_id) {
            let Some(slot) = op.slots.get(slot_idx) else {
                return;
            };
            if slot.state == SlotState::Done {
                return;
            }
            match reply {
                Reply::Ok { body } => {
                    op.slots[slot_idx].state = SlotState::Done;
                    op.remaining = op.remaining.saturating_sub(1);
                    if matches!(op.kind, OpKind::GetStripe | OpKind::GetRangeUlrc) {
                        stripe_body = Some(body);
                    } else if matches!(op.kind, OpKind::GetMr { .. }) {
                        rdma_get_body = Some(body);
                    } else if op.kind == OpKind::Repair {
                        repair_body = Some(body);
                    } else {
                        op.apply_ok_reply(body);
                    }
                }
                Reply::Err { code, message } => {
                    if code == CODE_OVERLOADED
                        && op.schedule_overloaded_retry(slot_idx, now_ms, code, &message)
                    {
                        retry_overloaded = true;
                    } else {
                        op.slots[slot_idx].state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        if self.rdma_ops.contains_key(&op_id) {
                            rdma_evict_code = Some(code);
                        }
                        if matches!(op.kind, OpKind::GetMr { .. }) {
                            rdma_get_err = Some((code, message.clone()));
                        }
                        if op.kind == OpKind::Repair {
                            repair_err = true;
                        }
                        op.record_rpc_error(code, message);
                    }
                }
                Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                    op.slots[slot_idx].state = SlotState::Done;
                    op.remaining = op.remaining.saturating_sub(1);
                    op.degraded = true;
                    if op.kind == OpKind::Repair {
                        repair_err = true;
                    }
                    op.last_error = SnodeClientError::UnexpectedReply("chunk").to_string();
                }
            }
        }
        if let Some(code) = rdma_evict_code {
            self.evict_rdma_qp_if_needed(&addr, code);
        }
        if let Some((code, message)) = rdma_get_err {
            self.apply_rdma_get_err(op_id, code, &message);
        }
        if repair_err {
            self.apply_repair_slot_err(op_id, slot_idx);
        }
        if retry_overloaded {
            if let Some(peer) = self.peers.get_mut(&addr) {
                peer.pending.push_back((op_id, slot_idx));
            }
            return;
        }
        if let Some(body) = stripe_body {
            self.apply_stripe_ok_reply(op_id, slot_idx, body, now_ms, out);
        } else if let Some(body) = rdma_get_body {
            self.apply_rdma_get_reply(addr, op_id, slot_idx, body, now_ms, out);
        } else if let Some(body) = repair_body {
            self.apply_repair_ok_reply(op_id, slot_idx, body, now_ms, out);
        } else {
            self.maybe_finish_op(op_id, now_ms, out);
        }
    }

    pub(crate) fn fail_peer_slots(
        &mut self,
        addr: SessionKey,
        msg: &str,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        self.fail_scratch.clear();
        if let Some(peer) = self.peers.get_mut(&addr) {
            if let Some(inflight) = peer.rdma_connect_inflight.take() {
                if let Some(state) = self.rdma_state.as_mut() {
                    state.destroy_local_qp(inflight.local_qp);
                }
            }
            while let Some(pair) = peer.rdma_pending.pop_front() {
                self.fail_scratch.push(pair);
            }
            while let Some(pair) = peer.pending.pop_front() {
                self.fail_scratch.push(pair);
            }
            for (_, pair) in peer.in_flight.drain() {
                self.fail_scratch.push(pair);
            }
        }
        if let Some(state) = self.rdma_state.as_mut() {
            state.evict_qp(&addr);
        }
        let mut affected_ops: Vec<AsyncSnodeOpId> = Vec::with_capacity(self.fail_scratch.len());
        for i in 0..self.fail_scratch.len() {
            let (op_id, slot_idx) = self.fail_scratch[i];
            let mut is_repair = false;
            if let Some(op) = self.ops.get_mut(&op_id) {
                if let Some(slot) = op.slots.get_mut(slot_idx) {
                    if slot.state != SlotState::Done {
                        slot.state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        op.degraded = true;
                        op.last_error = msg.to_string();
                        is_repair = op.kind == OpKind::Repair;
                        if !affected_ops.contains(&op_id) {
                            affected_ops.push(op_id);
                        }
                    }
                }
            }
            if is_repair {
                self.apply_repair_slot_err(op_id, slot_idx);
            }
        }
        for op_id in affected_ops {
            self.maybe_finish_op(op_id, now_ms, out);
        }
    }

    pub(crate) fn maybe_finish_op(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        match self.ops.get(&op_id).map(|op| op.kind) {
            Some(OpKind::GetStripe | OpKind::GetRangeUlrc) => {
                self.advance_stripe_op(op_id, now_ms, out);
                return;
            }
            Some(OpKind::GetMr { .. }) => {
                self.advance_rdma_get_op(op_id, now_ms, out);
                return;
            }
            Some(OpKind::Repair) => {
                self.advance_repair_op(op_id, now_ms, out);
                return;
            }
            None => return,
            _ => {}
        }
        let outcome = match self.ops.get_mut(&op_id) {
            Some(op) => op.take_terminal(now_ms, self.timeout_ms),
            None => return,
        };
        if let Some(outcome) = outcome {
            if self.ops.remove(&op_id).is_some() {
                self.cancel_op_slots(op_id);
                self.finish_rdma_op(op_id);
            }
            out.push(AsyncSnodeCompletion { op_id, outcome });
        }
    }
}
