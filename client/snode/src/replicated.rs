//! Replicated data-plane operations (`put`, `append`, `seal`, `get`,
//! `get_range`, `delete`) for [`SnodeClient`].

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_client_core::PollBackoff;
use shinkansen::rpc::dispatch::{Event, Reply};

use super::{
    decode_u64_reply, decode_versioned_offset, full_replica_count, now_ms, read_quorum,
    select_phase2_range_body, select_range_probe_winners, write_append_payload,
    write_get_range_payload, write_key_payload, write_quorum, write_versioned_put_payload,
    PipelinedOpState, PipelinedSlot, SessionKey, SlotState, SnodeClient, SnodeClientError,
    OP_POOL_APPEND, OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE, OP_POOL_PUT, OP_POOL_SEAL,
    POLL_CLOCK_STRIDE, VERSION_HEADER_LEN,
};

impl SnodeClient {
    /// Replicated PUT routed via `cnode::place_chunk`.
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

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            write_versioned_put_payload(
                &mut self.payload_scratch,
                pool_id,
                chunk_id,
                epoch,
                seq,
                data,
            );
            let result = self.fanout_call_cached(cache_idx, OP_POOL_PUT, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                return Ok(acked);
            }
            if result.stale && !refreshed {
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

    /// Replicated raw append routed via `cnode::place_chunk`, also reporting whether
    /// any replica errored, mismatched, timed out, or was missing from placement before
    /// quorum was reached (`degraded == true`).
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
            let result = self.fanout_call_cached(cache_idx, OP_POOL_APPEND, epoch, need);
            let acked = result.replies.len();

            if acked >= need {
                let mut max_len = 0u64;
                for (_, body) in &result.replies {
                    max_len = max_len.max(decode_u64_reply(body)?);
                }
                let degraded = result.degraded || target_count < full_n;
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
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Replicated raw append routed via `cnode::place_chunk`.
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

    /// Pipelined multi-chunk parallel append.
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
            let epoch = self.map.map_epoch;
            let mut op_states: Vec<PipelinedOpState> = Vec::with_capacity(ops.len());
            let mut slots: Vec<PipelinedSlot> =
                Vec::with_capacity(ops.len() * full_replica_count(protection));
            let mut unique_addrs: Vec<SessionKey> = Vec::new();
            let mut pending_ops = ops.len();

            for (op_idx, &(pool_id, chunk_id, offset, data)) in ops.iter().enumerate() {
                let cache_idx = self.resolve_cached_targets_with_refresh(
                    pool_id,
                    chunk_id,
                    protection,
                    need,
                    &mut refreshed,
                )?;
                let mut payload = Vec::with_capacity(28 + data.len());
                write_append_payload(&mut payload, pool_id, chunk_id, offset, data);

                let mut op_remaining = 0usize;
                let mut last_error = String::new();
                let cached_addrs = self.placement_cache[cache_idx].1.clone();
                for addr in cached_addrs {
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
                    op_remaining += 1;
                }
                if need == 0 {
                    pending_ops = pending_ops.saturating_sub(1);
                } else if op_remaining < need {
                    return Err(SnodeClientError::QuorumNotReached {
                        acked: 0,
                        need,
                        last_error,
                        last_status_code: None,
                    });
                }
                op_states.push(PipelinedOpState {
                    acked: 0,
                    remaining: op_remaining,
                    max_len: 0,
                    stale: false,
                    last_error,
                    last_status_code: None,
                    priority_rpc_error: None,
                    payload,
                });
            }

            if pending_ops == 0 {
                return Ok(op_states.into_iter().map(|s| s.max_len).collect());
            }

            let deadline_ms = now_ms().saturating_add(self.timeout_ms);
            let mut now = now_ms();
            let mut backoff = PollBackoff::new();
            let mut clock_tick: usize = 0;

            'poll: loop {
                if clock_tick == 0 {
                    now = now_ms();
                }
                clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);

                for slot in &mut slots {
                    if slot.state != SlotState::NeedSubmit {
                        continue;
                    }
                    let op = &mut op_states[slot.op_idx];
                    if op.acked >= need {
                        slot.state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        continue;
                    }
                    let Some(session) = self.sessions.get_mut(&slot.addr) else {
                        slot.state = SlotState::Done;
                        op.remaining = op.remaining.saturating_sub(1);
                        continue;
                    };
                    if let Some(&pos) = self.session_ring_index.get(&slot.addr) {
                        self.session_ring[pos].1 = true;
                    }
                    let is_stream = op.payload.len() > 8192;
                    let res = if is_stream {
                        session.submit_stream_idempotent(
                            OP_POOL_APPEND,
                            0,
                            epoch,
                            &op.payload,
                            self.timeout_ms,
                            now,
                            true,
                        )
                    } else {
                        session.submit_small(
                            OP_POOL_APPEND,
                            0,
                            epoch,
                            &op.payload,
                            self.timeout_ms,
                            now,
                            true,
                        )
                    };
                    match res {
                        Ok(id) => slot.state = SlotState::InFlight(id),
                        Err(shinkansen::client::session::SubmitError::Handshake)
                        | Err(shinkansen::client::session::SubmitError::NoCredit) => {}
                        Err(e) => {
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
                    for event in session.poll(now) {
                        match event {
                            Event::HandshakeFailed { reason } => {
                                let err = SnodeClientError::Handshake(format!("{reason:?}"));
                                let msg = err.to_string();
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
                                        Reply::Ok { body } => {
                                            let len = decode_u64_reply(&body)?;
                                            op.max_len = op.max_len.max(len);
                                            op.acked += 1;
                                            if !was_done && op.acked >= need {
                                                pending_ops = pending_ops.saturating_sub(1);
                                            }
                                        }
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
                                    let len = decode_u64_reply(&slot.stream_buf)?;
                                    slot.stream_buf.clear();
                                    op.max_len = op.max_len.max(len);
                                    op.acked += 1;
                                    if !was_done && op.acked >= need {
                                        pending_ops = pending_ops.saturating_sub(1);
                                    }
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
                    return Ok(op_states.into_iter().map(|s| s.max_len).collect());
                }
                for op in &op_states {
                    if op.acked < need && op.acked + op.remaining < need {
                        if op.stale && !refreshed {
                            break 'poll;
                        }
                        if let Some((code, message)) = op.priority_rpc_error.clone() {
                            return Err(SnodeClientError::Rpc { code, message });
                        }
                        return Err(SnodeClientError::QuorumNotReached {
                            acked: op.acked,
                            need,
                            last_error: op.last_error.clone(),
                            last_status_code: op.last_status_code,
                        });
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
                                break 'poll;
                            }
                            if let Some((code, message)) = op.priority_rpc_error.clone() {
                                return Err(SnodeClientError::Rpc { code, message });
                            }
                            let last_error = if op.last_error.is_empty() {
                                SnodeClientError::Timeout(self.timeout_ms).to_string()
                            } else {
                                op.last_error.clone()
                            };
                            return Err(SnodeClientError::QuorumNotReached {
                                acked: op.acked,
                                need,
                                last_error,
                                last_status_code: op.last_status_code,
                            });
                        }
                    }
                }

                if backoff.wait() {
                    clock_tick = 0;
                }
            }

            refreshed = true;
            self.refresh_map()?;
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
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Replicated GET that reads from a read quorum `R = n - w + 1`.
    pub fn get_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        write_key_payload(&mut self.payload_scratch, pool_id, chunk_id);
        let r_quorum = read_quorum(protection);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                r_quorum,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_GET, epoch, r_quorum);
            let reply_count = result.replies.len();

            let is_not_found =
                result.last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if reply_count < r_quorum
                && !refreshed
                && (result.stale || (reply_count == 0 && !is_not_found))
            {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if reply_count < r_quorum {
                if reply_count == 0 {
                    return Err(SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: result.last_error,
                        last_status_code: result.last_status_code,
                    });
                }
                return Err(SnodeClientError::QuorumNotReached {
                    acked: reply_count,
                    need: r_quorum,
                    last_error: result.last_error,
                    last_status_code: result.last_status_code,
                });
            }
            if let Some(((_, offset), mut body)) = result
                .replies
                .into_iter()
                .map(|(_, body)| (decode_versioned_offset(&body), body))
                .max_by_key(|(((epoch, seq), offset), body)| {
                    (*epoch, *seq, body.len().saturating_sub(*offset))
                })
            {
                if offset > 0 {
                    body.drain(..offset);
                }
                return Ok(body);
            }
            return Err(SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: result.last_error,
                last_status_code: result.last_status_code,
            });
        }
    }

    /// Replicated byte-range GET routed via `cnode::place_chunk`.
    pub fn get_range_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        if offset == 0 {
            let fetch_len = len.saturating_add(VERSION_HEADER_LEN as u32);
            let replies = self.get_range_replicated_raw_replies(
                pool_id, chunk_id, 0, fetch_len, protection,
            )?;
            let ((_, hdr_len), mut body) = replies
                .into_iter()
                .map(|(_, body)| (decode_versioned_offset(&body), body))
                .max_by_key(|(((epoch, seq), hdr_len), body)| {
                    (*epoch, *seq, body.len().saturating_sub(*hdr_len))
                })
                .ok_or_else(|| SnodeClientError::AllReplicasFailed {
                    chunk_id,
                    last_error: "empty reply quorum".to_string(),
                    last_status_code: None,
                })?;
            if hdr_len > 0 {
                body.drain(..hdr_len);
            }
            body.truncate(len as usize);
            return Ok(body);
        }

        let probe_replies = self.get_range_replicated_raw_replies(
            pool_id,
            chunk_id,
            0,
            VERSION_HEADER_LEN as u32,
            protection,
        )?;
        let (hdr_len, winning_addrs) = select_range_probe_winners(&probe_replies).ok_or_else(
            || SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: "empty reply quorum".to_string(),
                last_status_code: None,
            },
        )?;
        let raw_offset = offset.checked_add(hdr_len as u64).ok_or_else(|| {
            SnodeClientError::MalformedResponse("range offset overflow after version header")
        })?;
        let replies =
            self.get_range_replicated_raw_replies(pool_id, chunk_id, raw_offset, len, protection)?;
        select_phase2_range_body(replies, &winning_addrs).ok_or_else(|| {
            SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: "empty reply quorum".to_string(),
                last_status_code: None,
            }
        })
    }

    fn get_range_replicated_raw_replies(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<(SessionKey, Vec<u8>)>, SnodeClientError> {
        write_get_range_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, len);
        let r_quorum = read_quorum(protection);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                r_quorum,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_GET_RANGE, epoch, r_quorum);
            let replies = result.replies;

            let reply_count = replies.len();
            let is_not_found =
                result.last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if reply_count < r_quorum && !refreshed && (result.stale || !is_not_found) {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if reply_count < r_quorum {
                if reply_count == 0 {
                    return Err(SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: result.last_error,
                        last_status_code: result.last_status_code,
                    });
                }
                return Err(SnodeClientError::QuorumNotReached {
                    acked: reply_count,
                    need: r_quorum,
                    last_error: result.last_error,
                    last_status_code: result.last_status_code,
                });
            }
            if reply_count == 0 {
                return Err(SnodeClientError::AllReplicasFailed {
                    chunk_id,
                    last_error: result.last_error,
                    last_status_code: result.last_status_code,
                });
            }
            return Ok(replies);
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
            let is_not_found =
                result.last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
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
