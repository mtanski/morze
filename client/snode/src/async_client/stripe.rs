//! Non-blocking EC (`RsCodec`) and Uniform LRC (`UniformCauchyLrcCodec`) stripe
//! state machines for [`AsyncSnodeClient`].
//!
//! Strictly sans-lock and sans-sleep: zero `Mutex`, zero `RwLock`, zero
//! `std::thread::sleep`, and zero blocking I/O.

use std::net::SocketAddr;

use bytes::Bytes;
use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{
    decode_stripe, encode_stripe, parse_shard_header, reconstruct_ulrc_local_shard, EcCodec,
    RsCodec, UniformCauchyLrcCodec, MZEC_HEADER_LEN,
};
use shinkansen::bearer::Bearer;

use super::stripe_range::{
    apply_ulrc_range_ok_reply, step_ulrc_range, UlrcRangePhase, UlrcRangeState,
};
use super::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, OpKind, OpSlot,
    OpState, SlotState,
};
use crate::{
    encode_key_payload, encoding_id_for_pool, write_get_range_payload, write_put_payload,
    SessionKey, SnodeClientError, CODE_NOT_FOUND, CODE_STALE_EPOCH, OP_POOL_DELETE, OP_POOL_GET,
    OP_POOL_PUT,
};

#[derive(Clone, Copy, Debug)]
pub(crate) enum StripeScheme {
    Ec { k: u8, m: u8 },
    Ulrc { k: u8, l: u8, g: u8 },
}

impl StripeScheme {
    pub(crate) fn k(self) -> usize {
        match self {
            Self::Ec { k, .. } | Self::Ulrc { k, .. } => k as usize,
        }
    }

    pub(crate) fn m(self) -> u8 {
        match self {
            Self::Ec { m, .. } => m,
            Self::Ulrc { l, g, .. } => l + g,
        }
    }

    pub(crate) fn total(self) -> usize {
        match self {
            Self::Ec { k, m } => k as usize + m as usize,
            Self::Ulrc { k, l, g } => k as usize + l as usize + g as usize,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum StripeGetPhase {
    /// Initial wave: fetch data shards `0..k`.
    Data,
    /// ULRC optimization: fetch only local-group helper shards for single-erasure groups.
    UlrcLocalHelpers,
    /// Fallback wave: fetch remaining parity/unfetched shards.
    Parity,
}

#[derive(Clone, Debug)]
pub(crate) struct StripeGetState {
    pub(crate) scheme: StripeScheme,
    pub(crate) addrs: Vec<SessionKey>,
    pub(crate) fetched: Vec<bool>,
    pub(crate) shards: Vec<Option<Vec<u8>>>,
    pub(crate) phase: StripeGetPhase,
    pub(crate) slice_range: Option<(u64, u32)>,
}

#[derive(Clone, Debug)]
pub(crate) enum StripeOpState {
    Get(StripeGetState),
    UlrcRange(UlrcRangeState),
}

pub(crate) enum StripeAction {
    Wait,
    Finish(AsyncSnodeOutcome),
    EnqueueGet(Vec<usize>),
    EnqueueRange(Vec<usize>, Vec<Vec<u8>>),
    FallbackFullGet,
}

pub(crate) fn stripe_error(
    acked: usize,
    need: usize,
    saw_stale: bool,
    not_found_error: Option<&(u16, String)>,
    last_error: &str,
    last_status_code: Option<u16>,
    timeout_ms: u64,
) -> SnodeClientError {
    let err_msg = if last_error.is_empty() {
        SnodeClientError::Timeout(timeout_ms).to_string()
    } else {
        last_error.to_string()
    };
    let status = if saw_stale {
        Some(CODE_STALE_EPOCH)
    } else if acked == 0 && not_found_error.is_some() {
        Some(CODE_NOT_FOUND)
    } else {
        last_status_code
    };
    SnodeClientError::QuorumNotReached {
        acked,
        need,
        last_error: err_msg,
        last_status_code: status,
    }
}

pub(crate) fn range_payload(pool_id: PoolId, chunk_id: ChunkId, offset: u64, len: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(32);
    write_get_range_payload(&mut payload, pool_id, chunk_id, offset, len);
    payload
}

pub(crate) fn new_stripe_get_state(
    scheme: StripeScheme,
    addrs: Vec<SessionKey>,
    slice_range: Option<(u64, u32)>,
) -> StripeGetState {
    let total = scheme.total();
    StripeGetState {
        scheme,
        addrs,
        fetched: vec![false; total],
        shards: vec![None; total],
        phase: StripeGetPhase::Data,
        slice_range,
    }
}

pub(crate) fn record_stripe_shard_body(
    scheme: StripeScheme,
    body: &[u8],
    shards: &mut [Option<Vec<u8>>],
    last_error: &mut String,
) {
    let (want_k, want_m, total) = (scheme.k() as u8, scheme.m(), scheme.total());
    match parse_shard_header(body) {
        Ok(hdr) if hdr.k == want_k && hdr.m == want_m && (hdr.shard_idx as usize) < total => {
            let want_payload = match hdr.payload_len() {
                Ok(n) => n,
                Err(e) => {
                    *last_error = e.to_string();
                    return;
                }
            };
            let expected_len = match MZEC_HEADER_LEN.checked_add(want_payload) {
                Some(n) => n,
                None => {
                    *last_error = "shard length overflow".to_string();
                    return;
                }
            };
            if body.len() != expected_len {
                *last_error = format!(
                    "shard {} length mismatch: expected {expected_len}, got {}",
                    hdr.shard_idx,
                    body.len()
                );
                return;
            }
            if let Some(existing_orig_len) = shards
                .iter()
                .filter_map(|s| s.as_deref())
                .find_map(|s| parse_shard_header(s).ok().map(|h| h.orig_len))
            {
                if hdr.orig_len != existing_orig_len {
                    *last_error = format!(
                        "shard {} orig_len mismatch: expected {existing_orig_len}, got {}",
                        hdr.shard_idx, hdr.orig_len
                    );
                    return;
                }
            }
            let idx = hdr.shard_idx as usize;
            if shards[idx].is_none() {
                shards[idx] = Some(body.to_vec());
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

fn can_decode_stripe(scheme: StripeScheme, shards: &[Option<Vec<u8>>]) -> bool {
    let k = scheme.k();
    if shards.iter().filter(|s| s.is_some()).count() < k {
        return false;
    }
    if shards[..k].iter().all(Option::is_some) {
        return true;
    }
    match scheme {
        StripeScheme::Ec { .. } => true,
        StripeScheme::Ulrc { k, l, g } => UniformCauchyLrcCodec::new(k, l, g)
            .map(|codec| {
                let avail: Vec<bool> = shards.iter().map(Option::is_some).collect();
                (0..k as usize).all(|i| avail[i] || codec.plan_repair(i, &avail).is_some())
            })
            .unwrap_or(false),
    }
}

fn decode_stripe_outcome(
    scheme: StripeScheme,
    shards: &[Option<Vec<u8>>],
    slice_range: Option<(u64, u32)>,
) -> AsyncSnodeOutcome {
    let decoded = match scheme {
        StripeScheme::Ec { k, m } => RsCodec::new(k, m)
            .and_then(|c| decode_stripe(&c, shards))
            .map_err(SnodeClientError::from),
        StripeScheme::Ulrc { k, l, g } => UniformCauchyLrcCodec::new(k, l, g)
            .and_then(|c| decode_stripe(&c, shards))
            .map_err(SnodeClientError::from),
    };
    match decoded {
        Ok(mut data) => {
            if let Some((offset, len)) = slice_range {
                let start = usize::try_from(offset).unwrap_or(data.len()).min(data.len());
                let end = start.saturating_add(len as usize).min(data.len());
                data = data[start..end].to_vec();
            }
            AsyncSnodeOutcome::GetOk { data }
        }
        Err(e) => AsyncSnodeOutcome::Error(e),
    }
}

fn ulrc_single_missing_per_group(
    codec: &UniformCauchyLrcCodec,
    k: usize,
    l: usize,
    shards: &[Option<Vec<u8>>],
) -> Vec<usize> {
    let mut missing_by_group: Vec<Vec<usize>> = vec![Vec::new(); l];
    for (idx, shard) in shards.iter().enumerate().take(k) {
        if shard.is_none() {
            missing_by_group[codec.group_of(idx)].push(idx);
        }
    }
    missing_by_group
        .into_iter()
        .filter_map(|g| if g.len() == 1 { Some(g[0]) } else { None })
        .collect()
}

fn try_ulrc_local_reconstruct(
    k: u8,
    l: u8,
    g: u8,
    shards: &mut [Option<Vec<u8>>],
    last_error: &mut String,
) {
    let Ok(codec) = UniformCauchyLrcCodec::new(k, l, g) else {
        return;
    };
    for missing_idx in ulrc_single_missing_per_group(&codec, k as usize, l as usize, shards) {
        let helper_indices = codec.local_helpers_for(missing_idx);
        if helper_indices.iter().all(|&h| shards[h].is_some()) {
            let helpers: Vec<(usize, &[u8])> = helper_indices
                .iter()
                .map(|&h| (h, shards[h].as_deref().expect("checked Some")))
                .collect();
            match reconstruct_ulrc_local_shard(&codec, missing_idx, &helpers) {
                Ok(recovered) => shards[missing_idx] = Some(recovered),
                Err(e) => *last_error = e.to_string(),
            }
        }
    }
}

fn collect_ulrc_helper_indices(
    k: u8,
    l: u8,
    g: u8,
    addrs_len: usize,
    shards: &[Option<Vec<u8>>],
    fetched: &[bool],
) -> Vec<usize> {
    let Ok(codec) = UniformCauchyLrcCodec::new(k, l, g) else {
        return Vec::new();
    };
    let mut to_fetch = Vec::new();
    for missing_idx in ulrc_single_missing_per_group(&codec, k as usize, l as usize, shards) {
        for &h in &codec.local_helpers_for(missing_idx) {
            if h < addrs_len && shards[h].is_none() && !fetched[h] && !to_fetch.contains(&h) {
                to_fetch.push(h);
            }
        }
    }
    to_fetch
}

fn scheme_from_prot(prot: &ProtectionSpec) -> Result<StripeScheme, SnodeClientError> {
    match *prot {
        ProtectionSpec::Ec { k, m, .. } => {
            let _ = RsCodec::new(k, m)?;
            Ok(StripeScheme::Ec { k, m })
        }
        ProtectionSpec::UniformLrc { k, l, g, .. } => {
            let _ = UniformCauchyLrcCodec::new(k, l, g)?;
            Ok(StripeScheme::Ulrc { k, l, g })
        }
        ProtectionSpec::Replicate { .. } => Err(SnodeClientError::UnsupportedProtection(
            "expected Ec or UniformLrc protection spec",
        )),
    }
}

fn encode_prot_stripe(
    prot: &ProtectionSpec,
    data: &[u8],
) -> Result<(StripeScheme, Vec<Vec<u8>>), SnodeClientError> {
    match *prot {
        ProtectionSpec::Ec { k, m, .. } => {
            let codec = RsCodec::new(k, m)?;
            Ok((StripeScheme::Ec { k, m }, encode_stripe(&codec, data)?))
        }
        ProtectionSpec::UniformLrc { k, l, g, .. } => {
            let codec = UniformCauchyLrcCodec::new(k, l, g)?;
            Ok((StripeScheme::Ulrc { k, l, g }, encode_stripe(&codec, data)?))
        }
        ProtectionSpec::Replicate { .. } => Err(SnodeClientError::UnsupportedProtection(
            "expected Ec or UniformLrc protection spec",
        )),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn step_stripe_get(
    state: &mut StripeGetState,
    remaining: usize,
    expired: bool,
    saw_stale: bool,
    not_found_error: Option<&(u16, String)>,
    last_error: &mut String,
    last_status_code: Option<u16>,
    timeout_ms: u64,
    acked_out: &mut usize,
) -> StripeAction {
    let k = state.scheme.k();
    let total = state.scheme.total();
    *acked_out = state.shards.iter().filter(|s| s.is_some()).count();

    if state.shards[..k].iter().all(Option::is_some)
        || (matches!(state.phase, StripeGetPhase::Parity)
            && can_decode_stripe(state.scheme, &state.shards))
    {
        return StripeAction::Finish(decode_stripe_outcome(
            state.scheme,
            &state.shards,
            state.slice_range,
        ));
    }

    if matches!(state.phase, StripeGetPhase::UlrcLocalHelpers) {
        if let StripeScheme::Ulrc { k: ku, l, g } = state.scheme {
            try_ulrc_local_reconstruct(ku, l, g, &mut state.shards, last_error);
            *acked_out = state.shards.iter().filter(|s| s.is_some()).count();
            if state.shards[..k].iter().all(Option::is_some) {
                return StripeAction::Finish(decode_stripe_outcome(
                    state.scheme,
                    &state.shards,
                    state.slice_range,
                ));
            }
        }
    }

    if remaining > 0 && !expired {
        return StripeAction::Wait;
    }

    if saw_stale {
        let have = state.shards.iter().filter(|s| s.is_some()).count();
        return StripeAction::Finish(AsyncSnodeOutcome::Error(stripe_error(
            have,
            k,
            true,
            not_found_error,
            last_error,
            last_status_code,
            timeout_ms,
        )));
    }

    if expired {
        if let StripeScheme::Ulrc { k: ku, l, g } = state.scheme {
            try_ulrc_local_reconstruct(ku, l, g, &mut state.shards, last_error);
            *acked_out = state.shards.iter().filter(|s| s.is_some()).count();
        }
        if can_decode_stripe(state.scheme, &state.shards) {
            return StripeAction::Finish(decode_stripe_outcome(
                state.scheme,
                &state.shards,
                state.slice_range,
            ));
        }
        // Fall through to advance to UlrcLocalHelpers / Parity with a fresh wave deadline.
    }

    if matches!(state.phase, StripeGetPhase::Data) {
        if let StripeScheme::Ulrc { k: ku, l, g } = state.scheme {
            let helpers = collect_ulrc_helper_indices(
                ku,
                l,
                g,
                state.addrs.len(),
                &state.shards,
                &state.fetched,
            );
            if !helpers.is_empty() {
                state.phase = StripeGetPhase::UlrcLocalHelpers;
                for &h in &helpers {
                    state.fetched[h] = true;
                }
                return StripeAction::EnqueueGet(helpers);
            }
        }
    }

    if can_decode_stripe(state.scheme, &state.shards) {
        return StripeAction::Finish(decode_stripe_outcome(
            state.scheme,
            &state.shards,
            state.slice_range,
        ));
    }

    if !matches!(state.phase, StripeGetPhase::Parity) {
        let mut rest = Vec::new();
        for idx in 0..state.addrs.len().min(total) {
            if !state.fetched[idx] {
                state.fetched[idx] = true;
                rest.push(idx);
            }
        }
        if !rest.is_empty() {
            state.phase = StripeGetPhase::Parity;
            return StripeAction::EnqueueGet(rest);
        }
    }

    let have = state.shards.iter().filter(|s| s.is_some()).count();
    StripeAction::Finish(AsyncSnodeOutcome::Error(stripe_error(
        have,
        k,
        saw_stale,
        not_found_error,
        last_error,
        last_status_code,
        timeout_ms,
    )))
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    /// Submit an EC or Uniform LRC PUT (`OP_POOL_PUT` per shard).
    pub(crate) fn submit_put_stripe(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let encoding_id = encoding_id_for_pool(&self.map, pool_id, prot)?;
        let (scheme, shards) = encode_prot_stripe(prot, data)?;
        self.invalidate_stripe_orig_len(pool_id, chunk_id);
        let (need, total) = (scheme.k(), scheme.total());
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, prot, need)?;
        let target_count = self.placement_cache[cache_idx]
            .1
            .len()
            .min(total)
            .min(shards.len());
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
            let mut payload = Vec::with_capacity(21 + shards[i].len());
            write_put_payload(&mut payload, pool_id, chunk_id, encoding_id, &shards[i]);
            let slot_idx = slots.len();
            slots.push(OpSlot {
                state: SlotState::Pending,
                stream_buf: Vec::new(),
                overloaded_retries: 0,
                retry_at_ms: 0,
                payload: Some(payload),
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
                kind: OpKind::PutStripe,
                op_code: OP_POOL_PUT,
                chunk_id,
                epoch,
                need,
                full_n: total,
                target_count,
                deadline_ms,
                shared_payload: Vec::new(),
                slots,
                acked: 0,
                remaining,
                max_len: 0,
                degraded: target_count < total || remaining < target_count,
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

    /// Submit an EC or Uniform LRC DELETE (`OP_POOL_DELETE` to all `total` targets).
    pub(crate) fn submit_delete_stripe(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let scheme = scheme_from_prot(prot)?;
        self.invalidate_stripe_orig_len(pool_id, chunk_id);
        let payload = encode_key_payload(pool_id, chunk_id).to_vec();
        self.submit_uniform_op(
            pool_id,
            chunk_id,
            prot,
            OpKind::DeleteStripe,
            OP_POOL_DELETE,
            scheme.k(),
            scheme.total(),
            payload,
            now_ms,
        )
    }

    /// Submit an EC or Uniform LRC GET (`OP_POOL_GET`), optionally slicing `[offset..offset+len)`.
    pub(crate) fn submit_get_stripe(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        slice_range: Option<(u64, u32)>,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let scheme = scheme_from_prot(prot)?;
        let (need, total) = (scheme.k(), scheme.total());
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, prot, need)?;
        let count = self.placement_cache[cache_idx].1.len().min(total);
        let addrs: Vec<SessionKey> = self.placement_cache[cache_idx].1[..count].to_vec();
        let initial_len = need.min(count);

        let mut state = new_stripe_get_state(scheme, addrs, slice_range);
        for i in 0..initial_len {
            state.fetched[i] = true;
        }
        let op_id = self.alloc_op_id();
        self.ops.insert(
            op_id,
            OpState {
                kind: OpKind::GetStripe,
                op_code: OP_POOL_GET,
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
                degraded: count < total,
                last_error: String::new(),
                last_status_code: None,
                priority_rpc_error: None,
                not_found_error: None,
                saw_stale: false,
                versioned_reads: Vec::new(),
                stripe: Some(Box::new(StripeOpState::Get(state))),
            },
        );

        let initial_indices: Vec<usize> = (0..initial_len).collect();
        self.enqueue_stripe_indices(op_id, &initial_indices, None, now_ms);
        let mut out = Vec::new();
        self.advance_stripe_op(op_id, now_ms, &mut out);
        if !out.is_empty() {
            self.immediate_completions.append(&mut out);
        }
        Ok(op_id)
    }

    /// Submit a protected byte-range GET for `Replicate`, `Ec`, or `UniformLrc`.
    pub fn submit_get_range_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        match *prot {
            ProtectionSpec::Replicate { .. } => {
                self.submit_get_range_replicated(pool_id, chunk_id, offset, len, prot, now_ms)
            }
            ProtectionSpec::Ec { .. } => {
                if len == 0 {
                    return Ok(self.push_immediate_empty_get());
                }
                self.submit_get_stripe(pool_id, chunk_id, prot, Some((offset, len)), now_ms)
            }
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                if len == 0 {
                    return Ok(self.push_immediate_empty_get());
                }
                self.submit_get_range_ulrc(pool_id, chunk_id, offset, len, prot, k, l, g, now_ms)
            }
        }
    }

    fn push_immediate_empty_get(&mut self) -> AsyncSnodeOpId {
        let op_id = self.alloc_op_id();
        self.immediate_completions.push(AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::GetOk { data: Vec::new() },
        });
        op_id
    }

    pub(crate) fn apply_stripe_ok_reply(
        &mut self,
        op_id: AsyncSnodeOpId,
        slot_idx: usize,
        body: Bytes,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        let Some(op) = self.ops.get_mut(&op_id) else {
            return;
        };
        let (chunk_id, shard_idx) = (op.chunk_id, op.slots[slot_idx].shard_idx);
        let action = match op.stripe.as_deref_mut() {
            Some(StripeOpState::Get(state)) => {
                record_stripe_shard_body(state.scheme, &body, &mut state.shards, &mut op.last_error);
                op.acked = state.shards.iter().filter(|s| s.is_some()).count();
                StripeAction::Wait
            }
            Some(StripeOpState::UlrcRange(range)) => apply_ulrc_range_ok_reply(
                range,
                chunk_id,
                shard_idx,
                &body,
                &mut op.last_error,
                &mut op.acked,
            ),
            None => StripeAction::Wait,
        };

        match action {
            StripeAction::Wait => self.advance_stripe_op(op_id, now_ms, out),
            StripeAction::Finish(outcome) => self.finish_op_with(op_id, outcome, out),
            StripeAction::FallbackFullGet => {
                self.transition_ulrc_range_to_full_get(op_id, now_ms, out)
            }
            StripeAction::EnqueueRange(indices, payloads) => {
                if let Some(op) = self.ops.get_mut(&op_id) {
                    op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                }
                self.enqueue_stripe_indices(op_id, &indices, Some(&payloads), now_ms);
                self.advance_stripe_op(op_id, now_ms, out);
            }
            StripeAction::EnqueueGet(indices) => {
                if let Some(op) = self.ops.get_mut(&op_id) {
                    op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                }
                self.enqueue_stripe_indices(op_id, &indices, None, now_ms);
                self.advance_stripe_op(op_id, now_ms, out);
            }
        }
    }

    pub(crate) fn advance_stripe_op(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        loop {
            let (action, expired) = {
                let Some(op) = self.ops.get_mut(&op_id) else {
                    return;
                };
                if !matches!(op.kind, OpKind::GetStripe | OpKind::GetRangeUlrc) {
                    return;
                }
                let expired = now_ms >= op.deadline_ms;
                let timeout_ms = self.timeout_ms;
                let chunk_id = op.chunk_id;
                let act = match op.stripe.as_deref_mut() {
                    Some(StripeOpState::Get(state)) => step_stripe_get(
                        state,
                        op.remaining,
                        expired,
                        op.saw_stale,
                        op.not_found_error.as_ref(),
                        &mut op.last_error,
                        op.last_status_code,
                        timeout_ms,
                        &mut op.acked,
                    ),
                    Some(StripeOpState::UlrcRange(range)) => step_ulrc_range(
                        range,
                        chunk_id,
                        op.remaining,
                        expired,
                        op.saw_stale,
                        op.not_found_error.as_ref(),
                        &mut op.last_error,
                        op.last_status_code,
                        timeout_ms,
                        &mut op.acked,
                    ),
                    None => StripeAction::Wait,
                };
                (act, expired)
            };

            match action {
                StripeAction::Wait => return,
                StripeAction::Finish(outcome) => {
                    self.finish_op_with(op_id, outcome, out);
                    return;
                }
                StripeAction::EnqueueGet(indices) => {
                    if expired {
                        self.retire_stalled_wave(op_id, now_ms);
                    } else if let Some(op) = self.ops.get_mut(&op_id) {
                        op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                    }
                    self.enqueue_stripe_indices(op_id, &indices, None, now_ms);
                }
                StripeAction::EnqueueRange(indices, payloads) => {
                    if expired {
                        self.retire_stalled_wave(op_id, now_ms);
                    } else if let Some(op) = self.ops.get_mut(&op_id) {
                        op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                    }
                    self.enqueue_stripe_indices(op_id, &indices, Some(&payloads), now_ms);
                }
                StripeAction::FallbackFullGet => {
                    self.transition_ulrc_range_to_full_get(op_id, now_ms, out);
                    return;
                }
            }
        }
    }

    fn retire_stalled_wave(&mut self, op_id: AsyncSnodeOpId, now_ms: u64) {
        self.cancel_op_slots(op_id);
        if let Some(op) = self.ops.get_mut(&op_id) {
            for slot in &mut op.slots {
                if slot.state != SlotState::Done {
                    slot.state = SlotState::Done;
                }
            }
            op.remaining = 0;
            op.degraded = true;
            if op.last_error.is_empty() {
                op.last_error = SnodeClientError::Timeout(self.timeout_ms).to_string();
            }
            op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
        }
    }

    pub(crate) fn enqueue_stripe_indices(
        &mut self,
        op_id: AsyncSnodeOpId,
        indices: &[usize],
        payloads: Option<&[Vec<u8>]>,
        now_ms: u64,
    ) {
        let mut to_flush: Vec<SessionKey> = Vec::with_capacity(indices.len());
        for (pos, &shard_idx) in indices.iter().enumerate() {
            let addr_opt = self.ops.get(&op_id).and_then(|op| match op.stripe.as_deref() {
                Some(StripeOpState::Get(s)) => s.addrs.get(shard_idx).copied(),
                Some(StripeOpState::UlrcRange(r)) => match &r.phase {
                    UlrcRangePhase::FullGet(s) => s.addrs.get(shard_idx).copied(),
                    _ => r.addrs.get(shard_idx).copied(),
                },
                None => None,
            });
            let Some(addr) = addr_opt else {
                continue;
            };
            if let Err(e) = self.ensure_peer(addr) {
                if let Some(op) = self.ops.get_mut(&op_id) {
                    op.degraded = true;
                    op.last_error = e.to_string();
                }
                continue;
            }
            let payload = payloads.and_then(|p| p.get(pos).cloned());
            let slot_idx = {
                let Some(op) = self.ops.get_mut(&op_id) else {
                    return;
                };
                let idx = op.slots.len();
                op.slots.push(OpSlot {
                    state: SlotState::Pending,
                    stream_buf: Vec::new(),
                    overloaded_retries: 0,
                    retry_at_ms: 0,
                    payload,
                    shard_idx,
                });
                op.remaining += 1;
                idx
            };
            if let Some(peer) = self.peers.get_mut(&addr) {
                peer.pending.push_back((op_id, slot_idx));
                if !to_flush.contains(&addr) {
                    to_flush.push(addr);
                }
            }
        }
        for addr in to_flush {
            self.flush_peer_pending(addr, now_ms, None);
        }
    }

    fn finish_op_with(
        &mut self,
        op_id: AsyncSnodeOpId,
        outcome: AsyncSnodeOutcome,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        if self.ops.remove(&op_id).is_some() {
            self.cancel_op_slots(op_id);
            out.push(AsyncSnodeCompletion { op_id, outcome });
        }
    }
}
