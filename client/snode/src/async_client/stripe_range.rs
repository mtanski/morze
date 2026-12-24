//! Non-blocking Uniform LRC byte-range GET (`OP_POOL_GET_RANGE`) state machine
//! for [`AsyncSnodeClient`], with local-group pure-XOR strip recovery and
//! automatic full-stripe decode fallback on multi-shard failures.

use std::net::SocketAddr;

use bytes::Bytes;
use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{
    parse_shard_header, reconstruct_ulrc_local_strip, stripe_range_shard_spans,
    UniformCauchyLrcCodec, MZEC_HEADER_LEN,
};
use shinkansen::bearer::Bearer;

use super::stripe::{
    new_stripe_get_state, range_payload, record_stripe_shard_body, step_stripe_get, stripe_error,
    StripeAction, StripeGetState, StripeOpState, StripeScheme,
};
use super::{AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, OpKind, OpState};
use crate::{encode_key_payload, SessionKey, SnodeClientError, OP_POOL_GET, OP_POOL_GET_RANGE};

#[derive(Clone, Debug)]
pub(crate) struct UlrcHelperState {
    pub(crate) span_len: usize,
    pub(crate) helper_indices: Vec<usize>,
    pub(crate) bufs: Vec<Option<Vec<u8>>>,
}

#[derive(Clone, Debug)]
pub(crate) enum UlrcRangePhase {
    ProbeHeader { next_probe: usize },
    FetchSpan {
        span_idx: usize,
        helpers: Option<UlrcHelperState>,
    },
    FullGet(StripeGetState),
}

#[derive(Clone, Debug)]
pub(crate) struct UlrcRangeState {
    pub(crate) pool_id: PoolId,
    pub(crate) k: u8,
    pub(crate) l: u8,
    pub(crate) g: u8,
    pub(crate) offset: u64,
    pub(crate) len: u32,
    pub(crate) addrs: Vec<SessionKey>,
    pub(crate) spans: Vec<(usize, usize, usize)>,
    pub(crate) out: Vec<u8>,
    pub(crate) phase: UlrcRangePhase,
}

pub(crate) fn start_ulrc_helpers(
    range: &mut UlrcRangeState,
    chunk_id: ChunkId,
    s_idx: usize,
    p_off: usize,
    s_len: usize,
) -> StripeAction {
    let Ok(codec) = UniformCauchyLrcCodec::new(range.k, range.l, range.g) else {
        return StripeAction::FallbackFullGet;
    };
    let Ok(r_len) = u32::try_from(s_len) else {
        return StripeAction::FallbackFullGet;
    };
    let helper_indices = codec.local_helpers_for(s_idx);
    if helper_indices.is_empty() || helper_indices.iter().any(|&h| h >= range.addrs.len()) {
        return StripeAction::FallbackFullGet;
    }
    if let UlrcRangePhase::FetchSpan { helpers, .. } = &mut range.phase {
        *helpers = Some(UlrcHelperState {
            span_len: s_len,
            helper_indices: helper_indices.clone(),
            bufs: vec![None; helper_indices.len()],
        });
    }
    let payload = range_payload(range.pool_id, chunk_id, (MZEC_HEADER_LEN + p_off) as u64, r_len);
    let payloads = vec![payload; helper_indices.len()];
    StripeAction::EnqueueRange(helper_indices, payloads)
}

pub(crate) fn advance_ulrc_span(range: &mut UlrcRangeState, chunk_id: ChunkId) -> StripeAction {
    let cur = match &mut range.phase {
        UlrcRangePhase::FetchSpan { span_idx, helpers } => {
            *helpers = None;
            *span_idx
        }
        _ => return StripeAction::FallbackFullGet,
    };
    let next = cur + 1;
    if next >= range.spans.len() {
        return StripeAction::Finish(AsyncSnodeOutcome::GetOk {
            data: std::mem::take(&mut range.out),
        });
    }
    let (ns_idx, np_off, ns_len) = range.spans[next];
    let Ok(r_len) = u32::try_from(ns_len) else {
        return StripeAction::FallbackFullGet;
    };
    if let UlrcRangePhase::FetchSpan { span_idx, .. } = &mut range.phase {
        *span_idx = next;
    }
    let payload = range_payload(range.pool_id, chunk_id, (MZEC_HEADER_LEN + np_off) as u64, r_len);
    StripeAction::EnqueueRange(vec![ns_idx], vec![payload])
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn step_ulrc_range(
    range: &mut UlrcRangeState,
    chunk_id: ChunkId,
    remaining: usize,
    expired: bool,
    saw_stale: bool,
    not_found_error: Option<&(u16, String)>,
    last_error: &mut String,
    last_status_code: Option<u16>,
    timeout_ms: u64,
    acked_out: &mut usize,
) -> StripeAction {
    if let UlrcRangePhase::FullGet(state) = &mut range.phase {
        return step_stripe_get(
            state,
            remaining,
            expired,
            saw_stale,
            not_found_error,
            last_error,
            last_status_code,
            timeout_ms,
            acked_out,
        );
    }
    if remaining > 0 && !expired {
        return StripeAction::Wait;
    }
    if saw_stale {
        return StripeAction::Finish(AsyncSnodeOutcome::Error(stripe_error(
            0,
            range.k as usize,
            true,
            not_found_error,
            last_error,
            last_status_code,
            timeout_ms,
        )));
    }
    match &mut range.phase {
        UlrcRangePhase::ProbeHeader { next_probe } => {
            if expired {
                // Avoid sequential timeouts on silent/dead nodes; jump straight to parallel FullGet.
                return StripeAction::FallbackFullGet;
            }
            let next = *next_probe + 1;
            if next < range.addrs.len() {
                *next_probe = next;
                let payload = range_payload(range.pool_id, chunk_id, 0, MZEC_HEADER_LEN as u32);
                StripeAction::EnqueueRange(vec![next], vec![payload])
            } else {
                StripeAction::FallbackFullGet
            }
        }
        UlrcRangePhase::FetchSpan { span_idx, helpers } => {
            let (s_idx, p_off, s_len) = range.spans[*span_idx];
            if let Some(hs) = helpers.as_ref() {
                if hs.bufs.iter().all(Option::is_some) {
                    let refs: Vec<&[u8]> = hs
                        .bufs
                        .iter()
                        .map(|b| b.as_deref().expect("checked all Some"))
                        .collect();
                    let mut recovered = vec![0u8; hs.span_len];
                    if reconstruct_ulrc_local_strip(&refs, &mut recovered).is_ok() {
                        range.out.extend_from_slice(&recovered);
                        return advance_ulrc_span(range, chunk_id);
                    }
                }
                StripeAction::FallbackFullGet
            } else {
                start_ulrc_helpers(range, chunk_id, s_idx, p_off, s_len)
            }
        }
        UlrcRangePhase::FullGet(_) => unreachable!(),
    }
}

pub(crate) fn apply_ulrc_range_ok_reply(
    range: &mut UlrcRangeState,
    chunk_id: ChunkId,
    shard_idx: usize,
    body: &Bytes,
    last_error: &mut String,
    acked_out: &mut usize,
) -> StripeAction {
    match &mut range.phase {
        UlrcRangePhase::ProbeHeader { next_probe } => {
            let (k, m) = (range.k, range.l + range.g);
            match parse_shard_header(body) {
                Ok(hdr) if hdr.k == k && hdr.m == m => {
                    if hdr.shard_idx as usize != shard_idx {
                        StripeAction::FallbackFullGet
                    } else {
                        let spans = stripe_range_shard_spans(
                            hdr.orig_len,
                            k as usize,
                            range.offset,
                            range.len as usize,
                        );
                        if spans.is_empty() {
                            StripeAction::Finish(AsyncSnodeOutcome::GetOk { data: Vec::new() })
                        } else {
                            let total_out: usize = spans.iter().map(|&(_, _, l)| l).sum();
                            range.out = Vec::with_capacity(total_out);
                            let (s_idx, p_off, s_len) = spans[0];
                            range.spans = spans;
                            match u32::try_from(s_len) {
                                Ok(r_len) => {
                                    range.phase = UlrcRangePhase::FetchSpan {
                                        span_idx: 0,
                                        helpers: None,
                                    };
                                    let p = range_payload(
                                        range.pool_id,
                                        chunk_id,
                                        (MZEC_HEADER_LEN + p_off) as u64,
                                        r_len,
                                    );
                                    StripeAction::EnqueueRange(vec![s_idx], vec![p])
                                }
                                Err(_) => StripeAction::FallbackFullGet,
                            }
                        }
                    }
                }
                _ => {
                    let next = *next_probe + 1;
                    if next < range.addrs.len() {
                        *next_probe = next;
                        let p = range_payload(range.pool_id, chunk_id, 0, MZEC_HEADER_LEN as u32);
                        StripeAction::EnqueueRange(vec![next], vec![p])
                    } else {
                        StripeAction::FallbackFullGet
                    }
                }
            }
        }
        UlrcRangePhase::FetchSpan { span_idx, helpers } => {
            let (s_idx, p_off, s_len) = range.spans[*span_idx];
            if let Some(hs) = helpers.as_mut() {
                if body.len() == hs.span_len {
                    if let Some(pos) = hs.helper_indices.iter().position(|&h| h == shard_idx) {
                        hs.bufs[pos] = Some(body.to_vec());
                    }
                }
                StripeAction::Wait
            } else if body.len() == s_len {
                range.out.extend_from_slice(body);
                advance_ulrc_span(range, chunk_id)
            } else {
                start_ulrc_helpers(range, chunk_id, s_idx, p_off, s_len)
            }
        }
        UlrcRangePhase::FullGet(state) => {
            record_stripe_shard_body(state.scheme, body, &mut state.shards, last_error);
            *acked_out = state.shards.iter().filter(|s| s.is_some()).count();
            StripeAction::Wait
        }
    }
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit_get_range_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: &ProtectionSpec,
        k: u8,
        l: u8,
        g: u8,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let _ = UniformCauchyLrcCodec::new(k, l, g)?;
        let scheme = StripeScheme::Ulrc { k, l, g };
        let (need, total) = (scheme.k(), scheme.total());
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, prot, need)?;
        let count = self.placement_cache[cache_idx].1.len().min(total);
        if count < total {
            return self.submit_get_stripe(pool_id, chunk_id, prot, Some((offset, len)), now_ms);
        }
        let addrs: Vec<SessionKey> = self.placement_cache[cache_idx].1[..count].to_vec();
        let op_id = self.alloc_op_id();
        self.ops.insert(
            op_id,
            OpState {
                kind: OpKind::GetRangeUlrc,
                op_code: OP_POOL_GET_RANGE,
                chunk_id,
                epoch: self.map.map_epoch,
                need,
                full_n: total,
                target_count: count,
                deadline_ms: now_ms.saturating_add(self.timeout_ms),
                shared_payload: encode_key_payload(pool_id, chunk_id).to_vec(),
                slots: Vec::with_capacity(total),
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
                stripe: Some(Box::new(StripeOpState::UlrcRange(UlrcRangeState {
                    pool_id,
                    k,
                    l,
                    g,
                    offset,
                    len,
                    addrs,
                    spans: Vec::new(),
                    out: Vec::new(),
                    phase: UlrcRangePhase::ProbeHeader { next_probe: 0 },
                }))),
            },
        );

        let probe_payload = range_payload(pool_id, chunk_id, 0, MZEC_HEADER_LEN as u32);
        self.enqueue_stripe_indices(op_id, &[0], Some(&[probe_payload]), now_ms);
        let mut out = Vec::new();
        self.advance_stripe_op(op_id, now_ms, &mut out);
        if !out.is_empty() {
            self.immediate_completions.append(&mut out);
        }
        Ok(op_id)
    }

    pub(crate) fn transition_ulrc_range_to_full_get(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        self.cancel_op_slots(op_id);
        let initial_len = {
            let Some(op) = self.ops.get_mut(&op_id) else {
                return;
            };
            let Some(StripeOpState::UlrcRange(range)) = op.stripe.as_deref_mut() else {
                return;
            };
            let scheme = StripeScheme::Ulrc {
                k: range.k,
                l: range.l,
                g: range.g,
            };
            let addrs = range.addrs.clone();
            let count = addrs.len().min(scheme.k());
            let mut get_state = new_stripe_get_state(scheme, addrs, Some((range.offset, range.len)));
            for i in 0..count {
                get_state.fetched[i] = true;
            }
            range.out.clear();
            range.phase = UlrcRangePhase::FullGet(get_state);
            op.op_code = OP_POOL_GET;
            op.slots.clear();
            op.remaining = 0;
            op.acked = 0;
            op.degraded = true;
            op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
            count
        };
        let initial_indices: Vec<usize> = (0..initial_len).collect();
        self.enqueue_stripe_indices(op_id, &initial_indices, None, now_ms);
        self.advance_stripe_op(op_id, now_ms, out);
    }
}
