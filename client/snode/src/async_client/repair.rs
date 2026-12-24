//! Non-blocking, parallel-fanout repair state machine for [`AsyncSnodeClient`].
//!
//! Supports `ProtectionSpec::Replicate`, `ProtectionSpec::Ec`, and
//! `ProtectionSpec::UniformLrc` (with local-group pure-XOR fast path and
//! global Reed-Solomon fallback). Strictly sans-lock and sans-sleep inside
//! `poll_into`; never swallows `CODE_STALE_EPOCH`.

use std::net::SocketAddr;

use bytes::Bytes;
use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{
    parse_shard_header, reconstruct_missing_shards, reconstruct_ulrc_local_shard, EcCodec, EcError,
    RsCodec, UniformCauchyLrcCodec, MZEC_HEADER_LEN,
};
use shinkansen::bearer::Bearer;

use super::stripe::range_payload;
use super::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, OpKind, OpSlot,
    OpState, SlotState,
};
use crate::{
    decode_versioned_reply, encode_key_payload, encoding_id_for_pool, full_replica_count,
    read_quorum, select_highest_version, write_put_payload, write_versioned_put_ver_payload,
    SessionKey, SnodeClientError, CODE_STALE_EPOCH, OP_POOL_GET, OP_POOL_GET_RANGE,
    OP_POOL_GET_VER, OP_POOL_PUT, OP_POOL_PUT_VER,
};

pub(crate) enum RepairPhase {
    ReplicateProbe {
        addrs: Vec<SessionKey>,
        encoding_id: u8,
        present: Vec<((u64, u32), Vec<u8>)>,
        versions: Vec<Option<(u64, u32)>>,
    },
    EcFetch {
        k: u8,
        m: u8,
        addrs: Vec<SessionKey>,
        encoding_id: u8,
        shards: Vec<Option<Vec<u8>>>,
    },
    UlrcProbe {
        k: u8,
        l: u8,
        g: u8,
        addrs: Vec<SessionKey>,
        encoding_id: u8,
        present: Vec<bool>,
    },
    UlrcLocalFetch {
        k: u8,
        l: u8,
        g: u8,
        addrs: Vec<SessionKey>,
        encoding_id: u8,
        present: Vec<bool>,
        shards: Vec<Option<Vec<u8>>>,
        local_targets: Vec<(usize, Vec<usize>)>,
        local_reconstructed: Vec<usize>,
    },
    UlrcGlobalFetch {
        k: u8,
        l: u8,
        g: u8,
        addrs: Vec<SessionKey>,
        encoding_id: u8,
        shards: Vec<Option<Vec<u8>>>,
        local_reconstructed: Vec<usize>,
    },
    WriteBack {
        expected: usize,
    },
}

pub(crate) struct RepairOpState {
    pub(crate) pool_id: PoolId,
    pub(crate) chunk_id: ChunkId,
    pub(crate) phase: RepairPhase,
}

enum RepairTransition {
    Wait,
    Finish(AsyncSnodeOutcome),
    Enqueue {
        op_code: u8,
        shared_payload: Vec<u8>,
        targets: Vec<(usize, SessionKey, Option<Vec<u8>>)>,
        next_phase: RepairPhase,
    },
}

fn stale_epoch_err(last_error: &str) -> SnodeClientError {
    SnodeClientError::Rpc {
        code: CODE_STALE_EPOCH,
        message: if last_error.is_empty() {
            "stale epoch".to_string()
        } else {
            last_error.to_string()
        },
    }
}

fn valid_shard_body(body: &[u8], k: u8, m: u8, total: usize) -> Option<usize> {
    let hdr = parse_shard_header(body).ok()?;
    let idx = hdr.shard_idx as usize;
    if hdr.k != k || hdr.m != m || idx >= total {
        return None;
    }
    let payload_len = hdr.payload_len().ok()?;
    let expected = MZEC_HEADER_LEN.checked_add(payload_len)?;
    if body.len() != expected {
        return None;
    }
    Some(idx)
}

fn build_shard_write_targets(
    pool_id: PoolId,
    chunk_id: ChunkId,
    encoding_id: u8,
    addrs: &[SessionKey],
    shards: &[Option<Vec<u8>>],
    indices: &[usize],
) -> Vec<(usize, SessionKey, Option<Vec<u8>>)> {
    let mut targets = Vec::with_capacity(indices.len());
    for &idx in indices {
        if let (Some(&addr), Some(shard_bytes)) = (addrs.get(idx), shards[idx].as_deref()) {
            let mut payload = Vec::with_capacity(21 + shard_bytes.len());
            write_put_payload(&mut payload, pool_id, chunk_id, encoding_id, shard_bytes);
            targets.push((idx, addr, Some(payload)));
        }
    }
    targets
}

fn plan_global_rs_writeback<C: EcCodec>(
    codec: &C,
    pool_id: PoolId,
    chunk_id: ChunkId,
    encoding_id: u8,
    need: usize,
    total: usize,
    addrs: &[SessionKey],
    mut shards: Vec<Option<Vec<u8>>>,
    mut already_reconstructed: Vec<usize>,
) -> RepairTransition {
    let available: Vec<bool> = shards.iter().map(Option::is_some).collect();
    let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
    if missing.is_empty() && already_reconstructed.is_empty() {
        return RepairTransition::Finish(AsyncSnodeOutcome::RepairOk { repaired: 0 });
    }
    if !missing.is_empty() {
        for &idx in &missing {
            if codec.plan_repair(idx, &available).is_none() {
                let avail_count = available.iter().filter(|&&b| b).count();
                return RepairTransition::Finish(AsyncSnodeOutcome::Error(SnodeClientError::Ec(
                    EcError::TooFewShards {
                        required: need,
                        available: avail_count,
                    },
                )));
            }
        }
        match reconstruct_missing_shards(codec, &mut shards) {
            Ok(reconstructed) => {
                for idx in reconstructed {
                    if !already_reconstructed.contains(&idx) {
                        already_reconstructed.push(idx);
                    }
                }
            }
            Err(e) => {
                return RepairTransition::Finish(AsyncSnodeOutcome::Error(e.into()));
            }
        }
    }
    let targets = build_shard_write_targets(
        pool_id,
        chunk_id,
        encoding_id,
        addrs,
        &shards,
        &already_reconstructed,
    );
    if targets.is_empty() {
        return RepairTransition::Finish(AsyncSnodeOutcome::RepairOk { repaired: 0 });
    }
    let expected = targets.len();
    RepairTransition::Enqueue {
        op_code: OP_POOL_PUT,
        shared_payload: Vec::new(),
        targets,
        next_phase: RepairPhase::WriteBack { expected },
    }
}

fn step_repair(
    repair: &mut RepairOpState,
    op: &OpState,
    expired: bool,
    timeout_ms: u64,
) -> RepairTransition {
    if op.saw_stale {
        return RepairTransition::Finish(AsyncSnodeOutcome::Error(stale_epoch_err(&op.last_error)));
    }
    if op.remaining > 0 && !expired {
        return RepairTransition::Wait;
    }

    let pool_id = repair.pool_id;
    let chunk_id = repair.chunk_id;
    let phase = std::mem::replace(&mut repair.phase, RepairPhase::WriteBack { expected: 0 });

    match phase {
        RepairPhase::ReplicateProbe {
            addrs,
            encoding_id,
            present,
            versions,
        } => {
            let Some(((best_epoch, best_seq), best_raw)) = select_highest_version(present) else {
                return RepairTransition::Finish(AsyncSnodeOutcome::Error(
                    SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: "no healthy replica found for repair".to_string(),
                        last_status_code: op.last_status_code,
                    },
                ));
            };
            let mut stale_or_missing = Vec::new();
            for (idx, &addr) in addrs.iter().enumerate() {
                let needs_repair = match versions[idx] {
                    None => true,
                    Some((ep, seq)) => (ep, seq) < (best_epoch, best_seq),
                };
                if needs_repair {
                    stale_or_missing.push((idx, addr, None));
                }
            }
            if stale_or_missing.is_empty() {
                return RepairTransition::Finish(AsyncSnodeOutcome::RepairOk { repaired: 0 });
            }
            let mut payload = Vec::with_capacity(33 + best_raw.len());
            write_versioned_put_ver_payload(
                &mut payload,
                pool_id,
                chunk_id,
                best_epoch,
                best_seq,
                encoding_id,
                &best_raw,
            );
            let expected = stale_or_missing.len();
            RepairTransition::Enqueue {
                op_code: OP_POOL_PUT_VER,
                shared_payload: payload,
                targets: stale_or_missing,
                next_phase: RepairPhase::WriteBack { expected },
            }
        }
        RepairPhase::EcFetch {
            k,
            m,
            addrs,
            encoding_id,
            shards,
        } => {
            let codec = match RsCodec::new(k, m) {
                Ok(c) => c,
                Err(e) => return RepairTransition::Finish(AsyncSnodeOutcome::Error(e.into())),
            };
            plan_global_rs_writeback(
                &codec,
                pool_id,
                chunk_id,
                encoding_id,
                k as usize,
                k as usize + m as usize,
                &addrs,
                shards,
                Vec::new(),
            )
        }
        RepairPhase::UlrcProbe {
            k,
            l,
            g,
            addrs,
            encoding_id,
            present,
        } => {
            if present.iter().all(|&ok| ok) {
                return RepairTransition::Finish(AsyncSnodeOutcome::RepairOk { repaired: 0 });
            }
            let codec = match UniformCauchyLrcCodec::new(k, l, g) {
                Ok(c) => c,
                Err(e) => return RepairTransition::Finish(AsyncSnodeOutcome::Error(e.into())),
            };
            let need = k as usize;
            let total = codec.total_shards();
            let mut local_targets: Vec<(usize, Vec<usize>)> = Vec::new();
            let mut helper_fetch: Vec<usize> = Vec::new();
            for grp in 0..(l as usize) {
                let local_parity_idx = need + (g as usize) + grp;
                let grp_members = codec.local_group_of(local_parity_idx);
                let grp_missing: Vec<usize> = grp_members
                    .iter()
                    .copied()
                    .filter(|&s| !present[s])
                    .collect();
                if grp_missing.len() == 1 {
                    let target_idx = grp_missing[0];
                    let helpers = codec.local_helpers_for(target_idx);
                    if helpers.iter().all(|&h| h < addrs.len() && present[h]) {
                        for &h in &helpers {
                            if !helper_fetch.contains(&h) {
                                helper_fetch.push(h);
                            }
                        }
                        local_targets.push((target_idx, helpers));
                    }
                }
            }
            let key_payload = encode_key_payload(pool_id, chunk_id).to_vec();
            if !helper_fetch.is_empty() {
                let targets = helper_fetch
                    .into_iter()
                    .map(|idx| (idx, addrs[idx], None))
                    .collect();
                RepairTransition::Enqueue {
                    op_code: OP_POOL_GET,
                    shared_payload: key_payload,
                    targets,
                    next_phase: RepairPhase::UlrcLocalFetch {
                        k,
                        l,
                        g,
                        addrs,
                        encoding_id,
                        present,
                        shards: vec![None; total],
                        local_targets,
                        local_reconstructed: Vec::new(),
                    },
                }
            } else {
                let targets: Vec<(usize, SessionKey, Option<Vec<u8>>)> = addrs
                    .iter()
                    .take(total)
                    .enumerate()
                    .filter(|&(idx, _)| present[idx])
                    .map(|(idx, &addr)| (idx, addr, None))
                    .collect();
                if targets.is_empty() {
                    return RepairTransition::Finish(AsyncSnodeOutcome::Error(
                        SnodeClientError::Ec(EcError::TooFewShards {
                            required: need,
                            available: 0,
                        }),
                    ));
                }
                RepairTransition::Enqueue {
                    op_code: OP_POOL_GET,
                    shared_payload: key_payload,
                    targets,
                    next_phase: RepairPhase::UlrcGlobalFetch {
                        k,
                        l,
                        g,
                        addrs,
                        encoding_id,
                        shards: vec![None; total],
                        local_reconstructed: Vec::new(),
                    },
                }
            }
        }
        RepairPhase::UlrcLocalFetch {
            k,
            l,
            g,
            addrs,
            encoding_id,
            mut present,
            mut shards,
            local_targets,
            mut local_reconstructed,
        } => {
            let codec = match UniformCauchyLrcCodec::new(k, l, g) {
                Ok(c) => c,
                Err(e) => return RepairTransition::Finish(AsyncSnodeOutcome::Error(e.into())),
            };
            let need = k as usize;
            let total = codec.total_shards();
            for (target_idx, helper_indices) in local_targets {
                if helper_indices.iter().all(|&h| shards[h].is_some()) {
                    let helpers: Vec<(usize, &[u8])> = helper_indices
                        .iter()
                        .map(|&h| (h, shards[h].as_deref().expect("checked Some")))
                        .collect();
                    if let Ok(recovered) =
                        reconstruct_ulrc_local_shard(&codec, target_idx, &helpers)
                    {
                        shards[target_idx] = Some(recovered);
                        present[target_idx] = true;
                        if !local_reconstructed.contains(&target_idx) {
                            local_reconstructed.push(target_idx);
                        }
                    }
                }
            }
            let still_missing = (0..total).any(|i| !present[i]);
            if !still_missing {
                let targets = build_shard_write_targets(
                    pool_id,
                    chunk_id,
                    encoding_id,
                    &addrs,
                    &shards,
                    &local_reconstructed,
                );
                if targets.is_empty() {
                    return RepairTransition::Finish(AsyncSnodeOutcome::RepairOk { repaired: 0 });
                }
                let expected = targets.len();
                return RepairTransition::Enqueue {
                    op_code: OP_POOL_PUT,
                    shared_payload: Vec::new(),
                    targets,
                    next_phase: RepairPhase::WriteBack { expected },
                };
            }
            let fetch_targets: Vec<(usize, SessionKey, Option<Vec<u8>>)> = addrs
                .iter()
                .take(total)
                .enumerate()
                .filter(|&(idx, _)| present[idx] && shards[idx].is_none())
                .map(|(idx, &addr)| (idx, addr, None))
                .collect();
            if fetch_targets.is_empty() {
                return plan_global_rs_writeback(
                    &codec,
                    pool_id,
                    chunk_id,
                    encoding_id,
                    need,
                    total,
                    &addrs,
                    shards,
                    local_reconstructed,
                );
            }
            RepairTransition::Enqueue {
                op_code: OP_POOL_GET,
                shared_payload: encode_key_payload(pool_id, chunk_id).to_vec(),
                targets: fetch_targets,
                next_phase: RepairPhase::UlrcGlobalFetch {
                    k,
                    l,
                    g,
                    addrs,
                    encoding_id,
                    shards,
                    local_reconstructed,
                },
            }
        }
        RepairPhase::UlrcGlobalFetch {
            k,
            l,
            g,
            addrs,
            encoding_id,
            shards,
            local_reconstructed,
        } => {
            let codec = match UniformCauchyLrcCodec::new(k, l, g) {
                Ok(c) => c,
                Err(e) => return RepairTransition::Finish(AsyncSnodeOutcome::Error(e.into())),
            };
            plan_global_rs_writeback(
                &codec,
                pool_id,
                chunk_id,
                encoding_id,
                k as usize,
                codec.total_shards(),
                &addrs,
                shards,
                local_reconstructed,
            )
        }
        RepairPhase::WriteBack { expected } => {
            if op.acked >= expected {
                RepairTransition::Finish(AsyncSnodeOutcome::RepairOk { repaired: op.acked })
            } else if let Some(code) = op.last_status_code {
                RepairTransition::Finish(AsyncSnodeOutcome::Error(SnodeClientError::Rpc {
                    code,
                    message: op.last_error.clone(),
                }))
            } else {
                let msg = if op.last_error.is_empty() {
                    SnodeClientError::Timeout(timeout_ms).to_string()
                } else {
                    op.last_error.clone()
                };
                RepairTransition::Finish(AsyncSnodeOutcome::Error(
                    SnodeClientError::QuorumNotReached {
                        acked: op.acked,
                        need: expected,
                        last_error: msg,
                        last_status_code: None,
                    },
                ))
            }
        }
    }
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    /// Submit a non-blocking, parallel-fanout repair operation for `Replicate`,
    /// `Ec`, or `UniformLrc`.
    ///
    /// Completes with `AsyncSnodeOutcome::RepairOk { repaired }`. Never
    /// swallows `CODE_STALE_EPOCH`, allowing callers to refresh their
    /// `ClusterMap` and retry.
    pub fn submit_repair_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        let encoding_id = encoding_id_for_pool(&self.map, pool_id, prot)?;
        let need = read_quorum(prot);
        let full_n = full_replica_count(prot);
        if !matches!(prot, ProtectionSpec::Replicate { .. }) {
            self.invalidate_stripe_orig_len(pool_id, chunk_id);
        }
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, prot, need)?;
        let count = self.placement_cache[cache_idx].1.len().min(full_n);
        let addrs: Vec<SessionKey> = self.placement_cache[cache_idx].1[..count].to_vec();

        let (op_code, shared_payload, targets, phase) = match *prot {
            ProtectionSpec::Replicate { .. } => {
                let key_payload = encode_key_payload(pool_id, chunk_id).to_vec();
                let targets: Vec<(usize, SessionKey, Option<Vec<u8>>)> = addrs
                    .iter()
                    .enumerate()
                    .map(|(i, &addr)| (i, addr, None))
                    .collect();
                let versions = vec![None; addrs.len()];
                (
                    OP_POOL_GET_VER,
                    key_payload,
                    targets,
                    RepairPhase::ReplicateProbe {
                        addrs,
                        encoding_id,
                        present: Vec::new(),
                        versions,
                    },
                )
            }
            ProtectionSpec::Ec { k, m, .. } => {
                let _ = RsCodec::new(k, m)?;
                let total = k as usize + m as usize;
                let key_payload = encode_key_payload(pool_id, chunk_id).to_vec();
                let targets: Vec<(usize, SessionKey, Option<Vec<u8>>)> = addrs
                    .iter()
                    .enumerate()
                    .map(|(i, &addr)| (i, addr, None))
                    .collect();
                (
                    OP_POOL_GET,
                    key_payload,
                    targets,
                    RepairPhase::EcFetch {
                        k,
                        m,
                        addrs,
                        encoding_id,
                        shards: vec![None; total],
                    },
                )
            }
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                let codec = UniformCauchyLrcCodec::new(k, l, g)?;
                let total = codec.total_shards();
                let probe_payload = range_payload(pool_id, chunk_id, 0, MZEC_HEADER_LEN as u32);
                let targets: Vec<(usize, SessionKey, Option<Vec<u8>>)> = addrs
                    .iter()
                    .enumerate()
                    .map(|(i, &addr)| (i, addr, None))
                    .collect();
                (
                    OP_POOL_GET_RANGE,
                    probe_payload,
                    targets,
                    RepairPhase::UlrcProbe {
                        k,
                        l,
                        g,
                        addrs,
                        encoding_id,
                        present: vec![false; total],
                    },
                )
            }
        };

        let op_id = self.alloc_op_id();
        self.ops.insert(
            op_id,
            OpState {
                kind: OpKind::Repair,
                op_code,
                chunk_id,
                epoch: self.map.map_epoch,
                need,
                full_n,
                target_count: count,
                deadline_ms: now_ms.saturating_add(self.timeout_ms),
                shared_payload,
                slots: Vec::with_capacity(targets.len()),
                acked: 0,
                remaining: 0,
                max_len: 0,
                degraded: count < full_n,
                last_error: String::new(),
                last_status_code: None,
                priority_rpc_error: None,
                not_found_error: None,
                saw_stale: false,
                versioned_reads: Vec::new(),
                stripe: None,
            },
        );
        self.repair_ops.insert(
            op_id,
            RepairOpState {
                pool_id,
                chunk_id,
                phase,
            },
        );

        self.enqueue_repair_targets(op_id, targets, now_ms);
        let mut out = Vec::new();
        self.advance_repair_op(op_id, now_ms, &mut out);
        if !out.is_empty() {
            self.immediate_completions.append(&mut out);
        }
        Ok(op_id)
    }

    pub(crate) fn apply_repair_ok_reply(
        &mut self,
        op_id: AsyncSnodeOpId,
        slot_idx: usize,
        body: Bytes,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        let Some(shard_idx) = self
            .ops
            .get(&op_id)
            .and_then(|op| op.slots.get(slot_idx))
            .map(|s| s.shard_idx)
        else {
            return;
        };
        if let Some(repair) = self.repair_ops.get_mut(&op_id) {
            match &mut repair.phase {
                RepairPhase::ReplicateProbe {
                    present, versions, ..
                } => match decode_versioned_reply(&body) {
                    Ok((ver, raw)) => {
                        if let Some(slot) = versions.get_mut(shard_idx) {
                            *slot = Some(ver);
                        }
                        present.push((ver, raw.to_vec()));
                    }
                    Err(e) => {
                        if let Some(op) = self.ops.get_mut(&op_id) {
                            op.last_error = e.to_string();
                        }
                    }
                },
                RepairPhase::EcFetch { k, m, shards, .. } => {
                    let total = *k as usize + *m as usize;
                    if let Some(idx) = valid_shard_body(&body, *k, *m, total) {
                        if shards[idx].is_none() {
                            shards[idx] = Some(body.to_vec());
                        }
                    }
                }
                RepairPhase::UlrcProbe {
                    k, l, g, present, ..
                } => {
                    let m = *g + *l;
                    if let Ok(hdr) = parse_shard_header(&body) {
                        if hdr.k == *k && hdr.m == m && hdr.shard_idx as usize == shard_idx {
                            if let Some(p) = present.get_mut(shard_idx) {
                                *p = true;
                            }
                        }
                    }
                }
                RepairPhase::UlrcLocalFetch {
                    k,
                    l,
                    g,
                    present,
                    shards,
                    ..
                } => {
                    let m = *g + *l;
                    let total = *k as usize + m as usize;
                    if valid_shard_body(&body, *k, m, total) == Some(shard_idx) {
                        shards[shard_idx] = Some(body.to_vec());
                    } else if let Some(p) = present.get_mut(shard_idx) {
                        *p = false;
                    }
                }
                RepairPhase::UlrcGlobalFetch {
                    k, l, g, shards, ..
                } => {
                    let m = *g + *l;
                    let total = *k as usize + m as usize;
                    if let Some(idx) = valid_shard_body(&body, *k, m, total) {
                        if shards[idx].is_none() {
                            shards[idx] = Some(body.to_vec());
                        }
                    }
                }
                RepairPhase::WriteBack { .. } => {
                    if let Some(op) = self.ops.get_mut(&op_id) {
                        op.acked += 1;
                    }
                }
            }
        }
        self.advance_repair_op(op_id, now_ms, out);
    }

    pub(crate) fn apply_repair_slot_err(&mut self, op_id: AsyncSnodeOpId, slot_idx: usize) {
        let Some(shard_idx) = self
            .ops
            .get(&op_id)
            .and_then(|op| op.slots.get(slot_idx))
            .map(|s| s.shard_idx)
        else {
            return;
        };
        if let Some(RepairOpState {
            phase: RepairPhase::UlrcLocalFetch { present, .. },
            ..
        }) = self.repair_ops.get_mut(&op_id)
        {
            if let Some(p) = present.get_mut(shard_idx) {
                *p = false;
            }
        }
    }

    pub(crate) fn advance_repair_op(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        loop {
            let transition = {
                let Some(op) = self.ops.get(&op_id) else {
                    return;
                };
                let Some(repair) = self.repair_ops.get_mut(&op_id) else {
                    return;
                };
                let expired = now_ms >= op.deadline_ms;
                step_repair(repair, op, expired, self.timeout_ms)
            };

            match transition {
                RepairTransition::Wait => return,
                RepairTransition::Finish(outcome) => {
                    self.ops.remove(&op_id);
                    self.repair_ops.remove(&op_id);
                    self.cancel_op_slots(op_id);
                    out.push(AsyncSnodeCompletion { op_id, outcome });
                    return;
                }
                RepairTransition::Enqueue {
                    op_code,
                    shared_payload,
                    targets,
                    next_phase,
                } => {
                    self.cancel_op_slots(op_id);
                    if let Some(op) = self.ops.get_mut(&op_id) {
                        op.op_code = op_code;
                        op.shared_payload = shared_payload;
                        op.slots.clear();
                        op.remaining = 0;
                        op.acked = 0;
                        op.last_error.clear();
                        op.last_status_code = None;
                        op.not_found_error = None;
                        op.deadline_ms = now_ms.saturating_add(self.timeout_ms);
                    }
                    if let Some(repair) = self.repair_ops.get_mut(&op_id) {
                        repair.phase = next_phase;
                    }
                    self.enqueue_repair_targets(op_id, targets, now_ms);
                }
            }
        }
    }

    fn enqueue_repair_targets(
        &mut self,
        op_id: AsyncSnodeOpId,
        targets: Vec<(usize, SessionKey, Option<Vec<u8>>)>,
        now_ms: u64,
    ) {
        let mut to_flush: Vec<SessionKey> = Vec::with_capacity(targets.len());
        for (shard_idx, addr, payload) in targets {
            if let Err(e) = self.ensure_peer(addr) {
                if let Some(op) = self.ops.get_mut(&op_id) {
                    op.degraded = true;
                    op.last_error = e.to_string();
                }
                if let Some(RepairOpState {
                    phase: RepairPhase::UlrcLocalFetch { present, .. },
                    ..
                }) = self.repair_ops.get_mut(&op_id)
                {
                    if let Some(p) = present.get_mut(shard_idx) {
                        *p = false;
                    }
                }
                continue;
            }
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
}
