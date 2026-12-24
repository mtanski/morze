//! Non-blocking EC and Uniform LRC scatter-gather RDMA reads for
//! [`AsyncSnodeClient`], plus synchronous helpers built directly on top.

use std::net::SocketAddr;

use bytes::Bytes;
use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{parse_shard_header, MZEC_HEADER_LEN};
use morze_rdma::wire::OP_POOL_GET_SHARD_RDMA;
use shinkansen::bearer::Bearer;

use super::rdma::{RdmaOpKind, RdmaOpState};
use super::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, OpKind, OpSlot,
    OpState, SlotState,
};
use crate::rdma::{
    check_span_version, compute_striped_mr_spans, decode_rdma_shard_get_reply,
    write_shard_desc_payload, RemoteMrSlice, StripedRdmaOutcome, RDMA_SHARD_DESC_PAYLOAD_LEN,
};
use crate::{
    encode_key_payload, write_get_range_payload, SessionKey, SnodeClientError, CODE_STALE_EPOCH,
    OP_POOL_GET, OP_POOL_GET_RANGE,
};

pub(crate) enum RdmaStripedPhase {
    Probe {
        probed_orig_len: Option<u64>,
    },
    Fetch {
        orig_len: u64,
        spans: Vec<(usize, u64, RemoteMrSlice)>,
        meta_spans: Vec<(usize, u64, usize, usize)>,
        healthy_mask: Vec<bool>,
        expected_ver: Option<(u64, u32)>,
        total_written: usize,
        saw_len_mismatch: bool,
    },
}

pub(crate) struct RdmaStripedGetState {
    pub(crate) offset: Option<u64>,
    pub(crate) dst: RemoteMrSlice,
    pub(crate) k: u8,
    pub(crate) m: u8,
    pub(crate) addrs: Vec<SessionKey>,
    pub(crate) orig_len_hint: Option<u64>,
    pub(crate) used_hint_or_cache: bool,
    pub(crate) retried_after_stale_hint: bool,
    pub(crate) detailed: bool,
    pub(crate) phase: RdmaStripedPhase,
}

impl RdmaStripedGetState {
    pub(crate) fn encode_slot_payload(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        span_pos: usize,
        qp_id: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let RdmaStripedPhase::Fetch { spans, .. } = &self.phase else {
            return Err(SnodeClientError::Submit(
                "striped RDMA slot payload requested outside Fetch phase".to_string(),
            ));
        };
        let Some(&(shard_idx, range_off, sub_dst)) = spans.get(span_pos) else {
            return Err(SnodeClientError::Submit(format!(
                "striped RDMA span index {span_pos} out of range ({})",
                spans.len()
            )));
        };
        let desc = sub_dst.to_desc(qp_id)?;
        let payload_offset = range_off - MZEC_HEADER_LEN as u64;
        let mut payload = Vec::with_capacity(RDMA_SHARD_DESC_PAYLOAD_LEN);
        write_shard_desc_payload(
            &mut payload,
            pool_id,
            chunk_id,
            payload_offset,
            self.k,
            self.m,
            shard_idx as u8,
            &desc,
        );
        Ok(payload)
    }
}

fn striped_geometry(protection: &ProtectionSpec) -> Result<(u8, u8), SnodeClientError> {
    match *protection {
        ProtectionSpec::Ec { k, m, .. } => Ok((k, m)),
        ProtectionSpec::UniformLrc { k, l, g, .. } => {
            let m = (g as usize)
                .checked_add(l as usize)
                .and_then(|v| u8::try_from(v).ok())
                .ok_or_else(|| {
                    SnodeClientError::RdmaFallbackRequired("ULRC parity count overflow".to_string())
                })?;
            Ok((k, m))
        }
        ProtectionSpec::Replicate { .. } => Err(SnodeClientError::Submit(
            "get_striped_into_mr_detailed called with ProtectionSpec::Replicate".to_string(),
        )),
    }
}

fn partial_fallback_err(healthy_mask: &[bool]) -> SnodeClientError {
    let ok = healthy_mask.iter().filter(|&&h| h).count();
    let total = healthy_mask.len();
    SnodeClientError::RdmaFallbackRequired(format!(
        "striped RDMA read partial ({ok}/{total} spans healthy); host reconstruction required"
    ))
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    /// Submit a non-blocking EC/ULRC scatter-gather RDMA read into `dst`.
    ///
    /// When all requested data-shard spans succeed with matching versions,
    /// completes with `AsyncSnodeOutcome::GetMrOk { bytes }`. When partial or
    /// all spans fail, completes with `Error(SnodeClientError::RdmaFallbackRequired(_))`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit_striped_get_into_mr_at(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        orig_len_hint: Option<u64>,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.submit_striped_get_into_mr_inner(
            pool_id,
            chunk_id,
            offset,
            dst,
            protection,
            orig_len_hint,
            now_ms,
            false,
        )
    }

    /// Submit a non-blocking EC/ULRC scatter-gather RDMA read whose detailed
    /// [`StripedRdmaOutcome`] can be retrieved via [`Self::take_striped_rdma_outcome`]
    /// once its completion arrives from [`Self::poll_into`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit_striped_get_into_mr_detailed_with_hint_at(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        orig_len_hint: Option<u64>,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.submit_striped_get_into_mr_inner(
            pool_id,
            chunk_id,
            offset,
            dst,
            protection,
            orig_len_hint,
            now_ms,
            true,
        )
    }

    /// Retrieve the detailed [`StripedRdmaOutcome`] stored by a completed
    /// detailed striped RDMA operation.
    pub(crate) fn take_striped_rdma_outcome(
        &mut self,
        op_id: AsyncSnodeOpId,
    ) -> Option<StripedRdmaOutcome> {
        self.striped_rdma_outcomes.remove(&op_id)
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_striped_get_into_mr_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        orig_len_hint: Option<u64>,
        now_ms: u64,
        detailed: bool,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let (k, m) = striped_geometry(protection)?;
        if self.rdma_state.is_none() {
            return Err(SnodeClientError::RdmaFallbackRequired(
                "RDMA device is not open".to_string(),
            ));
        }
        let need = k as usize;
        let total = k as usize + m as usize;
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, protection, need)?;
        let addrs = self.placement_cache[cache_idx].1.clone();
        if addrs.len() < need {
            return Err(SnodeClientError::RdmaFallbackRequired(
                "insufficient placement targets for direct striped RDMA".to_string(),
            ));
        }

        let (initial_orig_len, used_hint_or_cache) = if let Some(h) = orig_len_hint {
            (Some(h), true)
        } else if let Some(&cached) = self
            .stripe_orig_len_cache
            .get(&(pool_id, chunk_id, k, m))
        {
            (Some(cached), true)
        } else {
            (None, false)
        };

        let op_id = self.alloc_op_id();
        let striped_state = RdmaStripedGetState {
            offset,
            dst,
            k,
            m,
            addrs,
            orig_len_hint,
            used_hint_or_cache,
            retried_after_stale_hint: false,
            detailed,
            phase: RdmaStripedPhase::Probe {
                probed_orig_len: initial_orig_len,
            },
        };
        self.ops.insert(
            op_id,
            OpState {
                kind: OpKind::GetMr { max_len: dst.len },
                op_code: OP_POOL_GET_RANGE,
                chunk_id,
                epoch: self.map.map_epoch,
                need: 1,
                full_n: total,
                target_count: total,
                deadline_ms: now_ms.saturating_add(self.timeout_ms),
                shared_payload: Vec::new(),
                slots: Vec::new(),
                acked: 0,
                remaining: 0,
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
        self.rdma_ops.insert(
            op_id,
            RdmaOpState {
                pool_id,
                chunk_id,
                kind: RdmaOpKind::StripedGet(striped_state),
                probe_replies: Vec::new(),
                probe_fatal_error: None,
                got_bytes: None,
                got_ver: None,
                track_ver: false,
            },
        );

        let mut out = Vec::new();
        if let Some(orig_len) = initial_orig_len {
            self.begin_striped_fetch(op_id, orig_len, now_ms, &mut out);
        } else {
            self.begin_striped_probe(op_id, now_ms, &mut out);
        }
        if !out.is_empty() {
            self.immediate_completions.append(&mut out);
        }
        Ok(op_id)
    }

    fn begin_striped_probe(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        self.cancel_op_slots(op_id);
        let Some((pool_id, chunk_id, total, addrs)) = self.rdma_ops.get(&op_id).and_then(|r| {
            let RdmaOpKind::StripedGet(s) = &r.kind else {
                return None;
            };
            Some((
                r.pool_id,
                r.chunk_id,
                s.k as usize + s.m as usize,
                s.addrs.clone(),
            ))
        }) else {
            return;
        };

        let mut probe_payload = Vec::with_capacity(32);
        write_get_range_payload(&mut probe_payload, pool_id, chunk_id, 0, MZEC_HEADER_LEN as u32);
        let mut slots = Vec::with_capacity(total.min(addrs.len()));
        let mut to_flush = Vec::with_capacity(total.min(addrs.len()));
        for (idx, &addr) in addrs.iter().take(total).enumerate() {
            if self.ensure_peer(addr).is_err() {
                continue;
            }
            let slot_idx = slots.len();
            slots.push(OpSlot {
                state: SlotState::Pending,
                stream_buf: Vec::new(),
                overloaded_retries: 0,
                retry_at_ms: 0,
                payload: Some(probe_payload.clone()),
                shard_idx: idx,
            });
            self.peers
                .get_mut(&addr)
                .expect("peer initialized")
                .pending
                .push_back((op_id, slot_idx));
            if !to_flush.contains(&addr) {
                to_flush.push(addr);
            }
        }
        if let Some(op) = self.ops.get_mut(&op_id) {
            op.op_code = OP_POOL_GET_RANGE;
            op.remaining = slots.len();
            op.slots = slots;
            op.acked = 0;
            op.need = 1;
            op.saw_stale = false;
            op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
        }
        if let Some(rdma_op) = self.rdma_ops.get_mut(&op_id) {
            if let RdmaOpKind::StripedGet(s) = &mut rdma_op.kind {
                s.phase = RdmaStripedPhase::Probe {
                    probed_orig_len: None,
                };
            }
        }
        for addr in to_flush {
            self.flush_peer_pending(addr, now_ms, None);
        }
        self.advance_rdma_striped_get_op(op_id, now_ms, out);
    }

    fn begin_striped_fetch(
        &mut self,
        op_id: AsyncSnodeOpId,
        orig_len: u64,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        self.cancel_op_slots(op_id);
        let Some((pool_id, chunk_id, k, m, offset, dst, addrs)) =
            self.rdma_ops.get(&op_id).and_then(|r| {
                let RdmaOpKind::StripedGet(s) = &r.kind else {
                    return None;
                };
                Some((
                    r.pool_id,
                    r.chunk_id,
                    s.k,
                    s.m,
                    s.offset,
                    s.dst,
                    s.addrs.clone(),
                ))
            })
        else {
            return;
        };

        let spans = match compute_striped_mr_spans(orig_len, k as usize, offset, dst) {
            Ok(s) => s,
            Err(e) => {
                self.finish_striped_error(op_id, e, out);
                return;
            }
        };
        if spans.is_empty() {
            self.finish_striped_outcome(op_id, StripedRdmaOutcome::Complete(0), out);
            return;
        }
        for &(_, _, sub_dst) in &spans {
            if let Err(e) = sub_dst.to_desc(0) {
                self.finish_striped_error(op_id, e, out);
                return;
            }
        }

        let meta_spans: Vec<(usize, u64, usize, usize)> = spans
            .iter()
            .map(|&(shard_idx, range_off, sub_dst)| {
                let dst_off = (sub_dst.addr - dst.addr) as usize;
                (shard_idx, range_off, dst_off, sub_dst.len)
            })
            .collect();
        let healthy_mask = vec![false; spans.len()];

        let mut slots = Vec::with_capacity(spans.len());
        let mut to_flush = Vec::with_capacity(spans.len());
        for (span_pos, &(shard_idx, range_off, sub_dst)) in spans.iter().enumerate() {
            let Some(&addr) = addrs.get(shard_idx) else {
                continue;
            };
            let has_cached_qp = self
                .rdma_state
                .as_ref()
                .and_then(|s| s.get_qp(&addr))
                .is_some();
            if !has_cached_qp && !self.target_supports_rdma(addr) {
                continue;
            }
            if self.ensure_peer(addr).is_err() {
                continue;
            }
            let Ok(qp_opt) = self.ensure_peer_qp_or_connect(addr) else {
                continue;
            };
            let payload_opt = match qp_opt {
                Some(qp_id) => {
                    let Ok(desc) = sub_dst.to_desc(qp_id) else {
                        continue;
                    };
                    let payload_offset = range_off - MZEC_HEADER_LEN as u64;
                    let mut payload = Vec::with_capacity(RDMA_SHARD_DESC_PAYLOAD_LEN);
                    write_shard_desc_payload(
                        &mut payload,
                        pool_id,
                        chunk_id,
                        payload_offset,
                        k,
                        m,
                        shard_idx as u8,
                        &desc,
                    );
                    Some(payload)
                }
                None => None,
            };
            let slot_idx = slots.len();
            let has_payload = payload_opt.is_some();
            slots.push(OpSlot {
                state: SlotState::Pending,
                stream_buf: Vec::new(),
                overloaded_retries: 0,
                retry_at_ms: 0,
                payload: payload_opt,
                shard_idx: span_pos,
            });
            if let Some(peer) = self.peers.get_mut(&addr) {
                if has_payload {
                    peer.pending.push_back((op_id, slot_idx));
                } else {
                    peer.rdma_pending.push_back((op_id, slot_idx));
                }
                if !to_flush.contains(&addr) {
                    to_flush.push(addr);
                }
            }
        }

        if slots.is_empty() {
            self.finish_striped_error(
                op_id,
                SnodeClientError::RdmaFallbackRequired(
                    "no RDMA queue pairs available for striped read".to_string(),
                ),
                out,
            );
            return;
        }

        if let Some(op) = self.ops.get_mut(&op_id) {
            op.op_code = OP_POOL_GET_SHARD_RDMA;
            op.remaining = slots.len();
            op.need = slots.len();
            op.slots = slots;
            op.acked = 0;
            op.saw_stale = false;
            op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
        }
        if let Some(rdma_op) = self.rdma_ops.get_mut(&op_id) {
            if let RdmaOpKind::StripedGet(s) = &mut rdma_op.kind {
                s.phase = RdmaStripedPhase::Fetch {
                    orig_len,
                    spans,
                    meta_spans,
                    healthy_mask,
                    expected_ver: None,
                    total_written: 0,
                    saw_len_mismatch: false,
                };
            }
        }

        for addr in to_flush {
            self.flush_peer_pending(addr, now_ms, None);
        }
        self.advance_rdma_striped_get_op(op_id, now_ms, out);
    }

    pub(crate) fn apply_rdma_striped_get_reply(
        &mut self,
        op_id: AsyncSnodeOpId,
        slot_idx: usize,
        body: &Bytes,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        let Some(span_pos) = self
            .ops
            .get(&op_id)
            .and_then(|op| op.slots.get(slot_idx))
            .map(|s| s.shard_idx)
        else {
            return;
        };
        let mut cache_entry = None;
        if let Some(rdma_op) = self.rdma_ops.get_mut(&op_id) {
            let (pool_id, chunk_id) = (rdma_op.pool_id, rdma_op.chunk_id);
            if let RdmaOpKind::StripedGet(state) = &mut rdma_op.kind {
                match &mut state.phase {
                    RdmaStripedPhase::Probe { probed_orig_len } => {
                        if probed_orig_len.is_none() {
                            if let Ok(hdr) = parse_shard_header(body) {
                                if hdr.k == state.k && hdr.m == state.m {
                                    *probed_orig_len = Some(hdr.orig_len);
                                    cache_entry =
                                        Some((pool_id, chunk_id, state.k, state.m, hdr.orig_len));
                                }
                            }
                        }
                    }
                    RdmaStripedPhase::Fetch {
                        orig_len,
                        meta_spans,
                        healthy_mask,
                        expected_ver,
                        total_written,
                        saw_len_mismatch,
                        ..
                    } => {
                        if let Some(&(_, _, _, expected_len)) = meta_spans.get(span_pos) {
                            if let Ok((ver, got, reply_orig_len)) =
                                decode_rdma_shard_get_reply(body)
                            {
                                if got as usize != expected_len || reply_orig_len != *orig_len {
                                    *saw_len_mismatch = true;
                                } else if check_span_version(expected_ver, ver).is_ok() {
                                    healthy_mask[span_pos] = true;
                                    *total_written += got as usize;
                                }
                            }
                        }
                    }
                }
            }
        }
        if let Some((pool_id, chunk_id, k, m, orig_len)) = cache_entry {
            self.cache_stripe_orig_len(pool_id, chunk_id, k, m, orig_len);
        }
        self.advance_rdma_striped_get_op(op_id, now_ms, out);
    }

    pub(crate) fn advance_rdma_striped_get_op(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        enum Action {
            Wait,
            BeginFetch(u64),
            RetryProbeAfterStaleHint,
            FinishOutcome(StripedRdmaOutcome),
            FinishError(SnodeClientError),
        }

        let action = {
            let Some(op) = self.ops.get(&op_id) else {
                return;
            };
            let Some(rdma_op) = self.rdma_ops.get(&op_id) else {
                return;
            };
            let RdmaOpKind::StripedGet(state) = &rdma_op.kind else {
                return;
            };
            let done = op.remaining == 0 || now_ms >= op.deadline_ms;
            match &state.phase {
                RdmaStripedPhase::Probe { probed_orig_len } => {
                    if let Some(orig_len) = *probed_orig_len {
                        Action::BeginFetch(orig_len)
                    } else if done {
                        if op.saw_stale {
                            Action::FinishError(SnodeClientError::Rpc {
                                code: CODE_STALE_EPOCH,
                                message: "stale epoch".to_string(),
                            })
                        } else {
                            Action::FinishError(SnodeClientError::RdmaFallbackRequired(
                                "could not probe MZEC header for direct striped RDMA".to_string(),
                            ))
                        }
                    } else {
                        Action::Wait
                    }
                }
                RdmaStripedPhase::Fetch {
                    orig_len,
                    spans,
                    meta_spans,
                    healthy_mask,
                    total_written,
                    saw_len_mismatch,
                    ..
                } => {
                    if !done {
                        Action::Wait
                    } else if op.saw_stale {
                        Action::FinishError(SnodeClientError::Rpc {
                            code: CODE_STALE_EPOCH,
                            message: "stale epoch".to_string(),
                        })
                    } else if *saw_len_mismatch
                        && state.used_hint_or_cache
                        && !state.retried_after_stale_hint
                    {
                        Action::RetryProbeAfterStaleHint
                    } else {
                        let healthy_count = healthy_mask.iter().filter(|&&h| h).count();
                        if healthy_count == spans.len() {
                            Action::FinishOutcome(StripedRdmaOutcome::Complete(*total_written))
                        } else if healthy_count == 0 {
                            Action::FinishError(SnodeClientError::RdmaFallbackRequired(format!(
                                "all {count} striped RDMA spans failed; host reconstruction required",
                                count = spans.len()
                            )))
                        } else {
                            Action::FinishOutcome(StripedRdmaOutcome::Partial {
                                orig_len: *orig_len,
                                spans: meta_spans.clone(),
                                healthy_mask: healthy_mask.clone(),
                                addrs: state.addrs.clone(),
                                epoch: op.epoch,
                            })
                        }
                    }
                }
            }
        };

        match action {
            Action::Wait => {}
            Action::BeginFetch(orig_len) => {
                self.begin_striped_fetch(op_id, orig_len, now_ms, out);
            }
            Action::RetryProbeAfterStaleHint => {
                let key = self.rdma_ops.get_mut(&op_id).and_then(|r| {
                    let (p, c) = (r.pool_id, r.chunk_id);
                    if let RdmaOpKind::StripedGet(s) = &mut r.kind {
                        s.retried_after_stale_hint = true;
                        s.used_hint_or_cache = false;
                        s.orig_len_hint = None;
                        Some((p, c))
                    } else {
                        None
                    }
                });
                if let Some((pool_id, chunk_id)) = key {
                    self.invalidate_stripe_orig_len(pool_id, chunk_id);
                }
                self.begin_striped_probe(op_id, now_ms, out);
            }
            Action::FinishOutcome(striped_outcome) => {
                self.finish_striped_outcome(op_id, striped_outcome, out);
            }
            Action::FinishError(err) => {
                self.finish_striped_error(op_id, err, out);
            }
        }
    }

    fn finish_striped_outcome(
        &mut self,
        op_id: AsyncSnodeOpId,
        striped_outcome: StripedRdmaOutcome,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        self.ops.remove(&op_id);
        self.cancel_op_slots(op_id);
        let detailed = self
            .rdma_ops
            .remove(&op_id)
            .is_some_and(|r| matches!(r.kind, RdmaOpKind::StripedGet(s) if s.detailed));
        let outcome = if detailed {
            let bytes = match &striped_outcome {
                StripedRdmaOutcome::Complete(n) => *n,
                StripedRdmaOutcome::Partial { .. } => 0,
            };
            self.striped_rdma_outcomes.insert(op_id, striped_outcome);
            AsyncSnodeOutcome::GetMrOk { bytes }
        } else {
            match striped_outcome {
                StripedRdmaOutcome::Complete(bytes) => AsyncSnodeOutcome::GetMrOk { bytes },
                StripedRdmaOutcome::Partial { healthy_mask, .. } => {
                    AsyncSnodeOutcome::Error(partial_fallback_err(&healthy_mask))
                }
            }
        };
        out.push(AsyncSnodeCompletion { op_id, outcome });
    }

    fn finish_striped_error(
        &mut self,
        op_id: AsyncSnodeOpId,
        err: SnodeClientError,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        self.ops.remove(&op_id);
        self.cancel_op_slots(op_id);
        self.finish_rdma_op(op_id);
        out.push(AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::Error(err),
        });
    }

    /// Direct zero-copy RDMA read of healthy systematic data shards for
    /// `ProtectionSpec::Ec` or `ProtectionSpec::UniformLrc`, returning
    /// [`StripedRdmaOutcome::Partial`] when some (but not all) spans succeed.
    pub fn get_striped_into_mr_detailed(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<StripedRdmaOutcome, SnodeClientError> {
        self.get_striped_into_mr_detailed_with_hint(
            pool_id, chunk_id, offset, dst, protection, None,
        )
    }

    /// Like [`Self::get_striped_into_mr_detailed`], accepting an optional
    /// `orig_len_hint` to skip the `MZEC` header probe RTT.
    #[allow(clippy::too_many_arguments)]
    pub fn get_striped_into_mr_detailed_with_hint(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        orig_len_hint: Option<u64>,
    ) -> Result<StripedRdmaOutcome, SnodeClientError> {
        let op_id = self.submit_striped_get_into_mr_detailed_with_hint_at(
            pool_id,
            chunk_id,
            offset,
            dst,
            protection,
            orig_len_hint,
            morze_client_core::now_ms(),
        )?;
        match self.poll_op_blocking(op_id) {
            AsyncSnodeOutcome::GetMrOk { bytes } => Ok(self
                .take_striped_rdma_outcome(op_id)
                .unwrap_or(StripedRdmaOutcome::Complete(bytes))),
            AsyncSnodeOutcome::Error(err) => {
                let _ = self.take_striped_rdma_outcome(op_id);
                Err(err)
            }
            _ => {
                let _ = self.take_striped_rdma_outcome(op_id);
                Err(SnodeClientError::UnexpectedReply("expected GetMrOk"))
            }
        }
    }

    /// Direct zero-copy scatter-gather RDMA range read for Reed-Solomon EC.
    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ec_rdma(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        match self.get_striped_into_mr_detailed(pool_id, chunk_id, Some(offset), dst, &protection)? {
            StripedRdmaOutcome::Complete(n) => Ok(n),
            StripedRdmaOutcome::Partial { healthy_mask, .. } => {
                Err(partial_fallback_err(&healthy_mask))
            }
        }
    }

    /// Direct zero-copy scatter-gather RDMA range read for Uniform LRC.
    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ulrc_rdma(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        match self.get_striped_into_mr_detailed(pool_id, chunk_id, Some(offset), dst, &protection)? {
            StripedRdmaOutcome::Complete(n) => Ok(n),
            StripedRdmaOutcome::Partial { healthy_mask, .. } => {
                Err(partial_fallback_err(&healthy_mask))
            }
        }
    }

    /// Fetch a single raw shard from `addr` via `OP_POOL_GET`, reusing this
    /// client's shared `peers` session map without stealing events from other
    /// in-flight async operations.
    pub fn fetch_shard_raw(
        &mut self,
        addr: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id).to_vec();
        let op_id = self.submit_direct_op_at(
            addr,
            OP_POOL_GET,
            epoch,
            payload,
            morze_client_core::now_ms(),
        )?;
        match self.poll_op_blocking(op_id) {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }
}
