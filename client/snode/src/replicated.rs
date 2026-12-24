//! Replicated data-plane operations (`put`, `append`, `seal`, `get`,
//! `get_range`, `delete`) for [`SnodeClient`].

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_client_core::{now_ms, PollBackoff};
use shinkansen::client::session::SubmitError;
use shinkansen::rpc::dispatch::{Event, Reply};

use crate::{
    decode_u64_reply, decode_versioned_reply, encoding_id_for_pool, full_replica_count,
    read_quorum, select_highest_version, write_append_payload, write_get_range_payload,
    write_key_payload, write_quorum, write_versioned_put_ver_payload, PipelinedOpState,
    PipelinedSlot, SessionKey, SlotState, SnodeClient, SnodeClientError, CODE_NOT_FOUND,
    OP_POOL_APPEND, OP_POOL_DELETE, OP_POOL_GET_RANGE_VER, OP_POOL_GET_VER, OP_POOL_PUT_VER,
    OP_POOL_SEAL, POLL_CLOCK_STRIDE,
};

const STREAM_THRESHOLD_BYTES: usize = 8192;
const OVERLOADED_RETRY_MAX: usize = 8;

#[inline]
fn is_overloaded_code(code: Option<u16>) -> bool {
    code == Some(shinkansen::rpc::dispatch::CODE_OVERLOADED)
}

#[inline]
fn sleep_overloaded_backoff(attempt: usize) {
    let ms = (1u64 << attempt.min(4)).min(20);
    std::thread::sleep(std::time::Duration::from_millis(ms));
}

impl SnodeClient {
    /// Replicated versioned PUT routed via `cnode::place_chunk` using
    /// `OP_POOL_PUT_VER` (`0x1C`) with out-of-band `[ver_epoch:8][ver_seq:4]`.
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
        let mut overloaded_retries = 0usize;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            let encoding_id = encoding_id_for_pool(&self.map, pool_id, protection)?;
            write_versioned_put_ver_payload(
                &mut self.payload_scratch,
                pool_id,
                chunk_id,
                epoch,
                seq,
                encoding_id,
                data,
            );
            let result = self.fanout_call_cached(cache_idx, OP_POOL_PUT_VER, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                return Ok(acked);
            }
            if result.stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if (result.overloaded || is_overloaded_code(result.last_status_code))
                && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
            {
                sleep_overloaded_backoff(overloaded_retries);
                overloaded_retries += 1;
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

    /// Replicated raw append (`OP_POOL_APPEND`) routed via `cnode::place_chunk`,
    /// also reporting whether any replica errored, mismatched, timed out, or was
    /// missing from placement before quorum was reached (`degraded == true`).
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
        let mut overloaded_retries = 0usize;
        let mut acked_keys: Vec<SessionKey> = Vec::new();
        let mut max_len = 0u64;
        let mut ever_degraded = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
            let target_count = self.placement_cache[cache_idx].1.len();
            let epoch = self.map.map_epoch;
            let remaining_need = need.saturating_sub(acked_keys.len());
            let result = self.fanout_call_cached_excluding(
                cache_idx,
                OP_POOL_APPEND,
                epoch,
                remaining_need,
                &acked_keys,
                true,
            );
            ever_degraded |= result.degraded;
            for (key, body) in &result.replies {
                if !acked_keys.contains(key) {
                    max_len = max_len.max(decode_u64_reply(body)?);
                    acked_keys.push(*key);
                }
            }
            let acked = acked_keys.len();

            if acked >= need {
                let degraded = ever_degraded || target_count < full_n;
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
            if (result.overloaded || is_overloaded_code(result.last_status_code))
                && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
            {
                sleep_overloaded_backoff(overloaded_retries);
                overloaded_retries += 1;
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

    /// Replicated raw append (`OP_POOL_APPEND`) routed via `cnode::place_chunk`.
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

    /// Pipeline multiple independent replicated appends concurrently over the
    /// same cached `shinkansen::Session`s.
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
            let mut op_states: Vec<PipelinedOpState> = Vec::with_capacity(ops.len());
            let mut slots: Vec<PipelinedSlot> = Vec::new();
            let mut unique_addrs: Vec<SessionKey> = Vec::new();
            let now = now_ms();

            for &(pool_id, chunk_id, offset, data) in ops {
                let cache_idx = self.resolve_cached_targets_with_refresh(
                    pool_id,
                    chunk_id,
                    protection,
                    need,
                    &mut refreshed,
                )?;
                let mut payload = Vec::with_capacity(28 + data.len());
                write_append_payload(&mut payload, pool_id, chunk_id, offset, data);
                let op_idx = op_states.len();
                let mut remaining = 0usize;
                let mut last_error = String::new();
                let addrs_len = self.placement_cache[cache_idx].1.len();
                for i in 0..addrs_len {
                    let addr = self.placement_cache[cache_idx].1[i];
                    let _ = self.drain_session_before_submit(addr, now);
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
                    remaining += 1;
                }
                op_states.push(PipelinedOpState {
                    acked: 0,
                    remaining,
                    max_len: 0,
                    stale: false,
                    last_error,
                    last_status_code: None,
                    priority_rpc_error: None,
                    payload,
                });
            }

            let epoch = self.map.map_epoch;
            let deadline_ms = now.saturating_add(self.timeout_ms);
            let mut pending_ops = op_states.len();
            let mut backoff = PollBackoff::new();
            let mut clock_tick: usize = 0;
            let mut events = std::mem::take(&mut self.drain_events_scratch);
            let mut now = now;

            let outcome: Result<Result<Vec<u64>, SnodeClientError>, ()> = 'poll: loop {
                if clock_tick == 0 {
                    now = now_ms();
                }
                clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);

                for slot in &mut slots {
                    if slot.state != SlotState::NeedSubmit {
                        continue;
                    }
                    let Some(session) = self.sessions.get_mut(&slot.addr) else {
                        slot.state = SlotState::Done;
                        op_states[slot.op_idx].remaining =
                            op_states[slot.op_idx].remaining.saturating_sub(1);
                        continue;
                    };
                    session.set_auth_token(self.auth_token.clone());
                    let payload = &op_states[slot.op_idx].payload;
                    let res = if payload.len() > STREAM_THRESHOLD_BYTES {
                        session.submit_stream_idempotent(
                            OP_POOL_APPEND,
                            0,
                            epoch,
                            payload,
                            self.timeout_ms,
                            now,
                            true,
                        )
                    } else {
                        session.submit_small(
                            OP_POOL_APPEND,
                            0,
                            epoch,
                            payload,
                            self.timeout_ms,
                            now,
                            true,
                        )
                    };
                    match res {
                        Ok(id) => slot.state = SlotState::InFlight(id),
                        Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                            // Polled below so late replies retire and credit frees up.
                        }
                        Err(e) => {
                            let op = &mut op_states[slot.op_idx];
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
                    events.clear();
                    session.poll_into(now, &mut events);
                    for event in events.drain(..) {
                        match event {
                            Event::HandshakeFailed { reason } => {
                                let msg =
                                    SnodeClientError::Handshake(format!("{reason:?}")).to_string();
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
                                        Reply::Ok { body } => match decode_u64_reply(&body) {
                                            Ok(len) => {
                                                op.max_len = op.max_len.max(len);
                                                op.acked += 1;
                                                if !was_done && op.acked >= need {
                                                    pending_ops = pending_ops.saturating_sub(1);
                                                }
                                            }
                                            Err(e) => {
                                                op.last_error = e.to_string();
                                            }
                                        },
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
                                    match decode_u64_reply(&slot.stream_buf) {
                                        Ok(len) => {
                                            op.max_len = op.max_len.max(len);
                                            op.acked += 1;
                                            if !was_done && op.acked >= need {
                                                pending_ops = pending_ops.saturating_sub(1);
                                            }
                                        }
                                        Err(e) => {
                                            op.last_error = e.to_string();
                                        }
                                    }
                                    slot.stream_buf.clear();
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
                    break 'poll Ok(Ok(op_states.into_iter().map(|s| s.max_len).collect()));
                }
                for op in &op_states {
                    if op.acked < need && op.acked + op.remaining < need {
                        if op.stale && !refreshed {
                            break 'poll Err(());
                        }
                        if let Some((code, message)) = op.priority_rpc_error.clone() {
                            break 'poll Ok(Err(SnodeClientError::Rpc { code, message }));
                        }
                        break 'poll Ok(Err(SnodeClientError::QuorumNotReached {
                            acked: op.acked,
                            need,
                            last_error: op.last_error.clone(),
                            last_status_code: op.last_status_code,
                        }));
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
                                break 'poll Err(());
                            }
                            if let Some((code, message)) = op.priority_rpc_error.clone() {
                                break 'poll Ok(Err(SnodeClientError::Rpc { code, message }));
                            }
                            let last_error = if op.last_error.is_empty() {
                                SnodeClientError::Timeout(self.timeout_ms).to_string()
                            } else {
                                op.last_error.clone()
                            };
                            break 'poll Ok(Err(SnodeClientError::QuorumNotReached {
                                acked: op.acked,
                                need,
                                last_error,
                                last_status_code: op.last_status_code,
                            }));
                        }
                    }
                }

                if backoff.wait() {
                    clock_tick = 0;
                }
            };

            events.clear();
            self.drain_events_scratch = events;

            match outcome {
                Ok(res) => return res,
                Err(()) => {
                    refreshed = true;
                    self.refresh_map()?;
                }
            }
        }
    }

    /// Replicated seal routed via `cnode::place_chunk`.
    pub fn seal_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        let need = write_quorum(protection);
        write_key_payload(&mut self.payload_scratch, pool_id, chunk_id);
        let mut refreshed = false;
        let mut overloaded_retries = 0usize;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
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
            if (result.overloaded || is_overloaded_code(result.last_status_code))
                && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
            {
                sleep_overloaded_backoff(overloaded_retries);
                overloaded_retries += 1;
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

    /// Replicated GET using `OP_POOL_GET_VER` (`0x1D`) reading from a read
    /// quorum `R = n - w + 1` and selecting max by `(ver_epoch, ver_seq, len)`.
    pub fn get_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        write_key_payload(&mut self.payload_scratch, pool_id, chunk_id);
        self.get_versioned_quorum(pool_id, chunk_id, OP_POOL_GET_VER, protection)
    }

    /// Single-RTT replicated byte-range GET using `OP_POOL_GET_RANGE_VER`
    /// (`0x1E`) at exact logical `offset` and `len`.
    pub fn get_range_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        crate::ensure_replicate(protection)?;
        if len == 0 {
            return Ok(Vec::new());
        }
        write_get_range_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, len);
        let mut data =
            self.get_versioned_quorum(pool_id, chunk_id, OP_POOL_GET_RANGE_VER, protection)?;
        data.truncate(len as usize);
        Ok(data)
    }

    fn get_versioned_quorum(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        op: u8,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let r_quorum = read_quorum(protection);
        let mut refreshed = false;
        let mut overloaded_retries = 0usize;
        let mut excluded_keys: Vec<SessionKey> = Vec::new();
        let mut reads: Vec<((u64, u32), Vec<u8>)> = Vec::with_capacity(r_quorum);
        let mut last_malformed_err: Option<String> = None;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                r_quorum,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            let remaining_need = r_quorum.saturating_sub(reads.len());
            let result = self.fanout_call_cached_excluding(
                cache_idx,
                op,
                epoch,
                remaining_need,
                &excluded_keys,
                false,
            );
            let mut malformed_in_round = 0usize;
            for (key, body) in result.replies {
                match decode_versioned_reply(&body) {
                    Ok((ver, raw)) => {
                        if !excluded_keys.contains(&key) {
                            excluded_keys.push(key);
                            reads.push((ver, raw.to_vec()));
                        }
                    }
                    Err(e) => {
                        if !excluded_keys.contains(&key) {
                            excluded_keys.push(key);
                        }
                        last_malformed_err = Some(e.to_string());
                        malformed_in_round += 1;
                    }
                }
            }

            if reads.len() >= r_quorum {
                return select_highest_version(reads)
                    .map(|(_, data)| data)
                    .ok_or_else(|| SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: "empty reply quorum".to_string(),
                        last_status_code: None,
                    });
            }

            if malformed_in_round > 0 {
                let total_targets = self.placement_cache[cache_idx].1.len();
                let has_unqueried = self.placement_cache[cache_idx]
                    .1
                    .iter()
                    .any(|k| !excluded_keys.contains(k));
                if has_unqueried && total_targets >= r_quorum {
                    continue;
                }
            }

            let is_not_found = result.last_status_code == Some(CODE_NOT_FOUND);
            let last_error = last_malformed_err
                .clone()
                .filter(|_| result.last_error.is_empty())
                .unwrap_or_else(|| result.last_error.clone());

            if reads.len() < r_quorum
                && is_overloaded_code(result.last_status_code)
                && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
            {
                sleep_overloaded_backoff(overloaded_retries);
                overloaded_retries += 1;
                continue;
            }
            if reads.len() < r_quorum && !refreshed && (result.stale || !is_not_found) {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if reads.is_empty() {
                return Err(SnodeClientError::AllReplicasFailed {
                    chunk_id,
                    last_error,
                    last_status_code: result.last_status_code,
                });
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked: reads.len(),
                need: r_quorum,
                last_error,
                last_status_code: result.last_status_code,
            });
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
        let mut overloaded_retries = 0usize;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_DELETE, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                return Ok(acked);
            }
            if (result.overloaded || is_overloaded_code(result.last_status_code))
                && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
            {
                sleep_overloaded_backoff(overloaded_retries);
                overloaded_retries += 1;
                continue;
            }
            let is_not_found = result.last_status_code == Some(CODE_NOT_FOUND);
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
}
