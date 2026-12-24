//! Sync session pool management and quorum fan-out for [`SnodeClient`].

use std::collections::HashMap;

use cnode::map::{ChunkId, PoolId};
use morze_client_core::{now_ms, poll_call, PollBackoff, RpcCallError};
use morze_ec::parse_shard_header;
use shinkansen::client::session::SubmitError;
use shinkansen::rpc::dispatch::{Event, Reply, CODE_OVERLOADED};

use crate::{
    open_shared_session_on_ring, write_put_payload, SessionKey, SnodeClient, SnodeClientError,
    CODE_NOT_FOUND, CODE_OFFSET_MISMATCH, CODE_SEALED, CODE_STALE_EPOCH, MAX_CLIENT_SESSIONS,
    OP_POOL_GET, OP_POOL_PUT, POLL_CLOCK_STRIDE,
};

const STREAM_THRESHOLD_BYTES: usize = 8192;

pub(crate) fn update_priority_rpc_error(
    slot: &mut Option<(u16, String)>,
    code: u16,
    message: &str,
) {
    if code == CODE_SEALED {
        *slot = Some((code, message.to_string()));
    } else if code == CODE_OFFSET_MISMATCH && !matches!(slot, Some((CODE_SEALED, _))) {
        *slot = Some((code, message.to_string()));
    }
}

#[derive(Default)]
pub(crate) struct FanoutResult {
    pub(crate) replies: Vec<(SessionKey, Vec<u8>)>,
    pub(crate) stale: bool,
    pub(crate) not_found: bool,
    pub(crate) degraded: bool,
    pub(crate) overloaded: bool,
    pub(crate) last_error: String,
    pub(crate) last_status_code: Option<u16>,
    pub(crate) priority_rpc_error: Option<(u16, String)>,
}

impl FanoutResult {
    pub(crate) fn record_rpc_error(&mut self, code: u16, message: String) {
        self.degraded = true;
        self.last_status_code = Some(code);
        if code == CODE_STALE_EPOCH {
            self.stale = true;
            self.last_error = format!("stale epoch (code={code:#x})");
            return;
        }
        if code == CODE_NOT_FOUND {
            self.not_found = true;
        }
        if code == CODE_OVERLOADED {
            self.overloaded = true;
        }
        update_priority_rpc_error(&mut self.priority_rpc_error, code, &message);
        self.last_error = SnodeClientError::Rpc { code, message }.to_string();
    }
}

#[derive(Default)]
pub(crate) struct ShardPutResult {
    pub(crate) acked: usize,
    pub(crate) stale: bool,
    pub(crate) overloaded_indices: Vec<usize>,
    pub(crate) last_error: String,
    pub(crate) last_status_code: Option<u16>,
}

pub(crate) struct ShardGetState<'a> {
    pub(crate) shards: &'a mut [Option<Vec<u8>>],
    pub(crate) stale: &'a mut bool,
    pub(crate) not_found: &'a mut bool,
    pub(crate) last_error: &'a mut String,
    pub(crate) last_status_code: &'a mut Option<u16>,
}

pub(crate) struct PipelinedOpState {
    pub(crate) acked: usize,
    pub(crate) remaining: usize,
    pub(crate) max_len: u64,
    pub(crate) stale: bool,
    pub(crate) last_error: String,
    pub(crate) last_status_code: Option<u16>,
    pub(crate) priority_rpc_error: Option<(u16, String)>,
    pub(crate) payload: Vec<u8>,
}

impl PipelinedOpState {
    pub(crate) fn record_rpc_error(&mut self, code: u16, message: String) {
        self.last_status_code = Some(code);
        if code == CODE_STALE_EPOCH {
            self.stale = true;
            self.last_error = format!("stale epoch (code={code:#x})");
            return;
        }
        update_priority_rpc_error(&mut self.priority_rpc_error, code, &message);
        self.last_error = SnodeClientError::Rpc { code, message }.to_string();
    }
}

pub(crate) struct PipelinedSlot {
    pub(crate) op_idx: usize,
    pub(crate) addr: SessionKey,
    pub(crate) state: SlotState,
    pub(crate) stream_buf: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SlotState {
    NeedSubmit,
    InFlight(u64),
    Done,
}

pub(crate) struct FanoutSlot {
    pub(crate) addr: SessionKey,
    pub(crate) state: SlotState,
    pub(crate) stream_buf: Vec<u8>,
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

impl SnodeClient {
    fn touch_session(&mut self, addr: SessionKey) {
        if let Some(&pos) = self.session_ring_index.get(&addr) {
            self.session_ring[pos].1 = true;
        } else {
            let pos = self.session_ring.len();
            self.session_ring.push((addr, true));
            self.session_ring_index.insert(addr, pos);
        }
    }

    pub(crate) fn ensure_session(
        &mut self,
        addr: SessionKey,
        protected: &[SessionKey],
    ) -> Result<(), SnodeClientError> {
        if self.sessions.contains_key(&addr) {
            self.touch_session(addr);
            return Ok(());
        }
        if self.sessions.len() >= MAX_CLIENT_SESSIONS {
            let _ = clock_evict_session(
                &mut self.sessions,
                &mut self.session_ring,
                &mut self.session_ring_index,
                &mut self.session_clock_hand,
                protected,
            );
        }
        let session = open_shared_session_on_ring(
            &mut self.mux_bearers,
            addr.0,
            addr.1,
            self.port_per_lane,
            None,
            self.auth_token.as_deref(),
        )?;
        self.sessions.insert(addr, session);
        self.touch_session(addr);
        Ok(())
    }

    pub(crate) fn remove_session(&mut self, addr: &SessionKey) {
        self.sessions.remove(addr);
        if let Some(pos) = self.session_ring_index.remove(addr) {
            self.session_ring.swap_remove(pos);
            if pos < self.session_ring.len() {
                let moved = self.session_ring[pos].0;
                self.session_ring_index.insert(moved, pos);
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

    /// Non-blockingly drain stale events on a cached session before submitting
    /// a new request. Returns `false` (and evicts the session) if a previously
    /// abandoned early-quorum request timed out or failed handshake.
    pub(crate) fn drain_session_before_submit(&mut self, addr: SessionKey, now: u64) -> bool {
        let Some(session) = self.sessions.get_mut(&addr) else {
            return true;
        };
        let mut events = std::mem::take(&mut self.drain_events_scratch);
        events.clear();
        session.poll_into(now, &mut events);
        let unhealthy = events
            .iter()
            .any(|ev| matches!(ev, Event::TimedOut { .. } | Event::HandshakeFailed { .. }));
        events.clear();
        self.drain_events_scratch = events;
        if unhealthy {
            self.remove_session(&addr);
            false
        } else {
            true
        }
    }

    pub(crate) fn call_addr(
        &mut self,
        addr: SessionKey,
        op: u8,
        epoch: u64,
        payload: &[u8],
    ) -> Result<Vec<u8>, SnodeClientError> {
        let now = now_ms();
        let _ = self.drain_session_before_submit(addr, now);
        self.ensure_session(addr, &[addr])?;
        let session = self.sessions.get_mut(&addr).expect("session initialized");
        session.set_auth_token(self.auth_token.clone());
        let res = poll_call(session, op, 0, epoch, payload, self.timeout_ms, true).map_err(|err| {
            match err {
                RpcCallError::Submit(s) => SnodeClientError::Submit(s),
                RpcCallError::Rpc { code, message } => SnodeClientError::Rpc { code, message },
                RpcCallError::Timeout(ms) => SnodeClientError::Timeout(ms),
                RpcCallError::Handshake(s) => SnodeClientError::Handshake(s),
                RpcCallError::UnexpectedReply(s) => SnodeClientError::UnexpectedReply(s),
            }
        });
        if matches!(
            res,
            Err(SnodeClientError::Timeout(_)) | Err(SnodeClientError::Handshake(_))
        ) {
            self.remove_session(&addr);
        }
        res
    }

    pub(crate) fn fanout_call_cached(
        &mut self,
        cache_idx: usize,
        op: u8,
        epoch: u64,
        required_quorum: usize,
    ) -> FanoutResult {
        self.fanout_call_cached_excluding(cache_idx, op, epoch, required_quorum, &[], false)
    }

    pub(crate) fn fanout_call_cached_excluding(
        &mut self,
        cache_idx: usize,
        op: u8,
        epoch: u64,
        required_quorum: usize,
        exclude: &[SessionKey],
        wait_in_flight_on_retryable_fail: bool,
    ) -> FanoutResult {
        let mut result = FanoutResult::default();
        let addrs_len = self.placement_cache[cache_idx].1.len();
        if addrs_len == 0 {
            return result;
        }
        let mut slots = std::mem::take(&mut self.fanout_slots);
        let mut unique_addrs = std::mem::take(&mut self.fanout_addrs);
        unique_addrs.clear();
        let mut slot_count = 0usize;
        let now = now_ms();
        let deadline_ms = now.saturating_add(self.timeout_ms);

        for i in 0..addrs_len {
            let addr = self.placement_cache[cache_idx].1[i];
            if !exclude.is_empty() && exclude.contains(&addr) {
                continue;
            }
            let _ = self.drain_session_before_submit(addr, now);
            if let Err(e) = self.ensure_session(addr, &unique_addrs) {
                result.degraded = true;
                result.last_error = e.to_string();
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
        let mut remaining = active_slots.len();
        let is_stream = self.payload_scratch.len() > STREAM_THRESHOLD_BYTES;
        let mut evict_addrs = std::mem::take(&mut self.evict_scratch);
        let mut events = std::mem::take(&mut self.drain_events_scratch);
        let mut backoff = PollBackoff::new();
        let mut clock_tick: usize = 0;
        let mut now = now;

        let ret = loop {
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
                session.set_auth_token(self.auth_token.clone());
                let res = if is_stream {
                    session.submit_stream_idempotent(
                        op,
                        0,
                        epoch,
                        &self.payload_scratch,
                        self.timeout_ms,
                        now,
                        true,
                    )
                } else {
                    session.submit_small(
                        op,
                        0,
                        epoch,
                        &self.payload_scratch,
                        self.timeout_ms,
                        now,
                        true,
                    )
                };
                match res {
                    Ok(id) => slot.state = SlotState::InFlight(id),
                    Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                        // Still polled below so handshake/credit progress and late replies retire.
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
                events.clear();
                session.poll_into(now, &mut events);
                for event in events.drain(..) {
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

            let quorum_reached = result.replies.len() >= required_quorum;
            let quorum_impossible = result.replies.len() + remaining < required_quorum;
            let must_drain_in_flight = wait_in_flight_on_retryable_fail
                && remaining > 0
                && (result.overloaded || result.stale);
            if quorum_reached || (quorum_impossible && !must_drain_in_flight) {
                break result;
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
                break result;
            }

            if backoff.wait() {
                clock_tick = 0;
            }
        };

        self.fanout_slots = slots;
        self.fanout_addrs = unique_addrs;
        self.evict_scratch = evict_addrs;
        events.clear();
        self.drain_events_scratch = events;
        ret
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fanout_put_shards(
        &mut self,
        addrs: &[SessionKey],
        slot_indices: &[usize],
        pool_id: PoolId,
        chunk_id: ChunkId,
        encoding_id: u8,
        epoch: u64,
        shards: &[Vec<u8>],
    ) -> ShardPutResult {
        let mut out = ShardPutResult::default();
        if slot_indices.is_empty() {
            return out;
        }
        let mut slots = std::mem::take(&mut self.fanout_slots);
        let mut unique_addrs = std::mem::take(&mut self.fanout_addrs);
        unique_addrs.clear();
        let mut payloads = std::mem::take(&mut self.fanout_payloads);
        let mut slot_shard_idx = Vec::with_capacity(slot_indices.len());
        let (mut payload_count, mut slot_count) = (0usize, 0usize);
        let now = now_ms();

        for &i in slot_indices {
            let (Some(&addr), Some(shard)) = (addrs.get(i), shards.get(i)) else {
                continue;
            };
            let _ = self.drain_session_before_submit(addr, now);
            if let Err(e) = self.ensure_session(addr, &unique_addrs) {
                out.last_error = e.to_string();
                continue;
            }
            if !unique_addrs.contains(&addr) {
                unique_addrs.push(addr);
            }
            if payload_count < payloads.len() {
                write_put_payload(
                    &mut payloads[payload_count],
                    pool_id,
                    chunk_id,
                    encoding_id,
                    shard,
                );
            } else {
                let mut payload = Vec::new();
                write_put_payload(&mut payload, pool_id, chunk_id, encoding_id, shard);
                payloads.push(payload);
            }
            payload_count += 1;
            slot_shard_idx.push(i);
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
            return out;
        }

        let active_slots = &mut slots[..slot_count];
        let mut remaining = slot_count;
        let deadline_ms = now.saturating_add(self.timeout_ms);
        let (mut now, mut backoff, mut clock_tick) = (now, PollBackoff::new(), 0usize);
        let mut evict_addrs = std::mem::take(&mut self.evict_scratch);
        let mut events = std::mem::take(&mut self.drain_events_scratch);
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
                session.set_auth_token(self.auth_token.clone());
                let payload = &payloads[idx];
                let res = if payload.len() > STREAM_THRESHOLD_BYTES {
                    session.submit_stream_idempotent(
                        OP_POOL_PUT, 0, epoch, payload, self.timeout_ms, now, true,
                    )
                } else {
                    session.submit_small(OP_POOL_PUT, 0, epoch, payload, self.timeout_ms, now, true)
                };
                match res {
                    Ok(id) => slot.state = SlotState::InFlight(id),
                    Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {}
                    Err(e) => {
                        out.last_error = SnodeClientError::Submit(format!("{e:?}")).to_string();
                        slot.state = SlotState::Done;
                        remaining = remaining.saturating_sub(1);
                    }
                }
            }

            evict_addrs.clear();
            for &addr in &unique_addrs {
                if !active_slots.iter().any(|s| s.addr == addr && s.state != SlotState::Done) {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&addr) else {
                    continue;
                };
                events.clear();
                session.poll_into(now, &mut events);
                for event in events.drain(..) {
                    match event {
                        Event::HandshakeFailed { reason } => {
                            out.last_error =
                                SnodeClientError::Handshake(format!("{reason:?}")).to_string();
                            fail_peer_fanout_slots(active_slots, addr, &mut remaining, &mut evict_addrs);
                        }
                        Event::Completed { request_id, reply } => {
                            if let Some((sidx, slot)) = active_slots
                                .iter_mut()
                                .enumerate()
                                .find(|(_, s)| s.addr == addr && s.state == SlotState::InFlight(request_id))
                            {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                match reply {
                                    Reply::Ok { .. } => out.acked += 1,
                                    Reply::Err { code, message } => {
                                        if code == shinkansen::rpc::dispatch::CODE_OVERLOADED {
                                            out.overloaded_indices.push(slot_shard_idx[sidx]);
                                        }
                                        record_shard_err(code, message, &mut out.stale, &mut None, &mut out.last_error, &mut out.last_status_code);
                                    }
                                    Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                        out.last_error = SnodeClientError::UnexpectedReply("chunk").to_string();
                                    }
                                }
                            }
                        }
                        Event::StreamChunk { request_id, reply, .. } => {
                            if let Some((sidx, slot)) = active_slots
                                .iter_mut()
                                .enumerate()
                                .find(|(_, s)| s.addr == addr && s.state == SlotState::InFlight(request_id))
                            {
                                if let Reply::Err { code, message } | Reply::ChunkErr { code, message } = reply {
                                    slot.state = SlotState::Done;
                                    remaining = remaining.saturating_sub(1);
                                    if code == shinkansen::rpc::dispatch::CODE_OVERLOADED {
                                        out.overloaded_indices.push(slot_shard_idx[sidx]);
                                    }
                                    record_shard_err(code, message, &mut out.stale, &mut None, &mut out.last_error, &mut out.last_status_code);
                                }
                            }
                        }
                        Event::StreamCompleted { request_id, .. } => {
                            if let Some(slot) = active_slots
                                .iter_mut()
                                .find(|s| s.addr == addr && s.state == SlotState::InFlight(request_id))
                            {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                out.acked += 1;
                            }
                        }
                        Event::TimedOut { request_id, .. }
                            if active_slots
                                .iter()
                                .any(|s| s.addr == addr && s.state == SlotState::InFlight(request_id)) =>
                        {
                            out.last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                            fail_peer_fanout_slots(active_slots, addr, &mut remaining, &mut evict_addrs);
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
                    if out.last_error.is_empty() {
                        out.last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                    }
                }
                self.fanout_slots = slots;
                self.fanout_addrs = unique_addrs;
                self.fanout_payloads = payloads;
                self.evict_scratch = evict_addrs;
                events.clear();
                self.drain_events_scratch = events;
                return out;
            }
            if backoff.wait() {
                clock_tick = 0;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fanout_get_shards(
        &mut self,
        addrs: &[SessionKey],
        slot_indices: &[usize],
        epoch: u64,
        key_payload: &[u8; 20],
        k: u8,
        m: u8,
        total: usize,
        early_stop_count: usize,
        state: &mut ShardGetState<'_>,
    ) {
        let mut have = state.shards.iter().filter(|s| s.is_some()).count();
        if have >= early_stop_count || slot_indices.is_empty() {
            return;
        }
        let mut slots = std::mem::take(&mut self.fanout_slots);
        let mut unique_addrs = std::mem::take(&mut self.fanout_addrs);
        unique_addrs.clear();
        let mut slot_count = 0usize;
        let now = now_ms();

        for &slot_idx in slot_indices {
            let Some(&addr) = addrs.get(slot_idx) else {
                continue;
            };
            let _ = self.drain_session_before_submit(addr, now);
            if let Err(e) = self.ensure_session(addr, &unique_addrs) {
                *state.last_error = e.to_string();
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
        if slot_count == 0 {
            self.fanout_slots = slots;
            self.fanout_addrs = unique_addrs;
            return;
        }

        let active_slots = &mut slots[..slot_count];
        let mut remaining = slot_count;
        let deadline_ms = now.saturating_add(self.timeout_ms);
        let (mut now, mut backoff, mut clock_tick) = (now, PollBackoff::new(), 0usize);
        let mut evict_addrs = std::mem::take(&mut self.evict_scratch);
        let mut events = std::mem::take(&mut self.drain_events_scratch);
        evict_addrs.clear();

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
                session.set_auth_token(self.auth_token.clone());
                match session.submit_small(OP_POOL_GET, 0, epoch, key_payload, self.timeout_ms, now, true) {
                    Ok(id) => slot.state = SlotState::InFlight(id),
                    Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {}
                    Err(e) => {
                        *state.last_error = SnodeClientError::Submit(format!("{e:?}")).to_string();
                        slot.state = SlotState::Done;
                        remaining = remaining.saturating_sub(1);
                    }
                }
            }

            evict_addrs.clear();
            for &addr in &unique_addrs {
                if !active_slots.iter().any(|s| s.addr == addr && s.state != SlotState::Done) {
                    continue;
                }
                let Some(session) = self.sessions.get_mut(&addr) else {
                    continue;
                };
                events.clear();
                session.poll_into(now, &mut events);
                for event in events.drain(..) {
                    match event {
                        Event::HandshakeFailed { reason } => {
                            *state.last_error =
                                SnodeClientError::Handshake(format!("{reason:?}")).to_string();
                            fail_peer_fanout_slots(active_slots, addr, &mut remaining, &mut evict_addrs);
                        }
                        Event::Completed { request_id, reply } => {
                            if let Some(slot) = active_slots
                                .iter_mut()
                                .find(|s| s.addr == addr && s.state == SlotState::InFlight(request_id))
                            {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                match reply {
                                    Reply::Ok { body } => record_shard_body(
                                        body.to_vec(), k, m, total, state.shards, &mut have, state.last_error,
                                    ),
                                    Reply::Err { code, message } => {
                                        let mut nf = *state.not_found;
                                        record_shard_err(code, message, state.stale, &mut Some(&mut nf), state.last_error, state.last_status_code);
                                        *state.not_found = nf;
                                    }
                                    Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                        *state.last_error = SnodeClientError::UnexpectedReply("chunk").to_string();
                                    }
                                }
                            }
                        }
                        Event::StreamChunk { request_id, reply, .. } => {
                            if let Some(slot) = active_slots
                                .iter_mut()
                                .find(|s| s.addr == addr && s.state == SlotState::InFlight(request_id))
                            {
                                match reply {
                                    Reply::Ok { body } | Reply::Chunk { body } => {
                                        slot.stream_buf.extend_from_slice(&body);
                                    }
                                    Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                        slot.state = SlotState::Done;
                                        remaining = remaining.saturating_sub(1);
                                        let mut nf = *state.not_found;
                                        record_shard_err(code, message, state.stale, &mut Some(&mut nf), state.last_error, state.last_status_code);
                                        *state.not_found = nf;
                                    }
                                }
                            }
                        }
                        Event::StreamCompleted { request_id, .. } => {
                            if let Some(slot) = active_slots
                                .iter_mut()
                                .find(|s| s.addr == addr && s.state == SlotState::InFlight(request_id))
                            {
                                slot.state = SlotState::Done;
                                remaining = remaining.saturating_sub(1);
                                let body = std::mem::take(&mut slot.stream_buf);
                                record_shard_body(body, k, m, total, state.shards, &mut have, state.last_error);
                            }
                        }
                        Event::TimedOut { request_id, .. }
                            if active_slots
                                .iter()
                                .any(|s| s.addr == addr && s.state == SlotState::InFlight(request_id)) =>
                        {
                            *state.last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                            fail_peer_fanout_slots(active_slots, addr, &mut remaining, &mut evict_addrs);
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
                    if state.last_error.is_empty() {
                        *state.last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
                    }
                }
                self.fanout_slots = slots;
                self.fanout_addrs = unique_addrs;
                self.evict_scratch = evict_addrs;
                events.clear();
                self.drain_events_scratch = events;
                return;
            }
            if backoff.wait() {
                clock_tick = 0;
            }
        }
    }
}

fn fail_peer_fanout_slots(
    active_slots: &mut [FanoutSlot],
    addr: SessionKey,
    remaining: &mut usize,
    evict_addrs: &mut Vec<SessionKey>,
) {
    for slot in active_slots.iter_mut() {
        if slot.addr == addr && slot.state != SlotState::Done {
            slot.state = SlotState::Done;
            *remaining = remaining.saturating_sub(1);
        }
    }
    if !evict_addrs.contains(&addr) {
        evict_addrs.push(addr);
    }
}

fn record_shard_err(
    code: u16,
    message: String,
    stale: &mut bool,
    not_found: &mut Option<&mut bool>,
    last_error: &mut String,
    last_status_code: &mut Option<u16>,
) {
    *last_status_code = Some(code);
    if code == CODE_STALE_EPOCH {
        *stale = true;
        *last_error = format!("stale epoch (code={code:#x})");
        return;
    }
    if code == CODE_NOT_FOUND {
        if let Some(nf) = not_found.as_mut() {
            **nf = true;
        }
    }
    *last_error = SnodeClientError::Rpc { code, message }.to_string();
}

fn record_shard_body(
    body: Vec<u8>,
    k: u8,
    m: u8,
    total: usize,
    shards: &mut [Option<Vec<u8>>],
    have: &mut usize,
    last_error: &mut String,
) {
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
}
