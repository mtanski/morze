//! Uniform Cauchy LRC (ULRC) repair execution: strip-streamed pure-XOR local
//! repair with global Cauchy RS fallback, `OP_POOL_LIST_PG` encoding filtering,
//! and per-iteration lease renewal.

use std::collections::BTreeSet;

use cnode::{ChunkId, DeviceId, PgId, PoolId};
use morze_ec::{
    parse_shard_header, reconstruct_missing_shards, reconstruct_ulrc_local_strip, EcCodec, EcError,
    ShardHeader, UniformCauchyLrcCodec, MZEC_HEADER_LEN, MZEC_VERSION,
};

use super::{
    assign_missing_shard_targets, collect_devices, list_pg_chunks_by_encoding,
    pg_candidate_devices, resolve_encoding_id, LeaseRenewer, RepairStore,
};
use crate::model::RepairTarget;
use crate::queue::{RepairCoord, RepairError};

/// Strip size in bytes used during pure-XOR local repair of Uniform Cauchy LRC shards.
pub const ULRC_REPAIR_STRIP_BYTES: usize = 256 * 1024;

/// Maximum permitted shard payload size in bytes during repair reconstruction.
pub const MAX_REPAIR_SHARD_BYTES: usize = morze_ec::MAX_EC_SHARD_BYTES;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_ulrc<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    job_id: &str,
    target: &RepairTarget,
    k: u8,
    l: u8,
    g: u8,
    renewer: &mut LeaseRenewer<'_>,
    coord: &mut C,
    store: &mut S,
) -> Result<u64, RepairError> {
    let codec = UniformCauchyLrcCodec::new(k, l, g)
        .map_err(|e| RepairError::Execution(format!("invalid ULRC({k},{l},{g}): {e}")))?;

    match target {
        RepairTarget::Chunk {
            pool_id,
            chunk_id,
            pg_id,
            protection,
            ..
        } => {
            renewer.maybe_renew(coord)?;
            let (encoding_id, live_devices, candidate_devices) = {
                let map = coord.get_map();
                let encoding_id = resolve_encoding_id(map, *pool_id, protection)?;
                let (source_devices, live_devices) = collect_devices(map);
                let candidate_devices =
                    pg_candidate_devices(map, *pool_id, *pg_id, *protection, &source_devices);
                (encoding_id, live_devices, candidate_devices)
            };
            repair_ulrc_chunk(
                job_id,
                &codec,
                k,
                l,
                g,
                encoding_id,
                renewer,
                coord,
                store,
                *pool_id,
                *chunk_id,
                *pg_id,
                &candidate_devices,
                &live_devices,
            )
        }
        RepairTarget::Pg {
            pool_id,
            pg_id,
            protection,
            ..
        } => {
            let (encoding_id, live_devices, pg_count, candidate_devices) = {
                let map = coord.get_map();
                let encoding_id = resolve_encoding_id(map, *pool_id, protection)?;
                let (source_devices, live_devices) = collect_devices(map);
                let pg_count = map
                    .pools
                    .get(pool_id)
                    .ok_or_else(|| {
                        RepairError::Execution(format!("unknown pool {pool_id} for PG repair"))
                    })?
                    .pg_count;
                let candidate_devices =
                    pg_candidate_devices(map, *pool_id, *pg_id, *protection, &source_devices);
                (encoding_id, live_devices, pg_count, candidate_devices)
            };

            let chunks = list_pg_chunks_by_encoding(
                renewer,
                coord,
                store,
                *pool_id,
                *pg_id,
                pg_count,
                encoding_id,
                &candidate_devices,
            )?;

            let mut repaired = 0u64;
            let mut unrecoverable_err: Option<RepairError> = None;
            for cid in chunks {
                renewer.maybe_renew(coord)?;
                match repair_ulrc_chunk(
                    job_id,
                    &codec,
                    k,
                    l,
                    g,
                    encoding_id,
                    renewer,
                    coord,
                    store,
                    *pool_id,
                    cid,
                    *pg_id,
                    &candidate_devices,
                    &live_devices,
                ) {
                    Ok(n) => repaired += n,
                    Err(err @ RepairError::Unrecoverable(_, _)) => {
                        if unrecoverable_err.is_none() {
                            unrecoverable_err = Some(err);
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
            if let Some(err) = unrecoverable_err {
                return Err(err);
            }
            Ok(repaired)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn repair_ulrc_chunk<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    job_id: &str,
    codec: &UniformCauchyLrcCodec,
    k: u8,
    l: u8,
    g: u8,
    encoding_id: u8,
    renewer: &mut LeaseRenewer<'_>,
    coord: &mut C,
    store: &mut S,
    pool_id: PoolId,
    chunk_id: ChunkId,
    pg_id: PgId,
    source_devices: &[DeviceId],
    live_devices: &[DeviceId],
) -> Result<u64, RepairError> {
    let m = g + l;
    let total = k as usize + m as usize;
    let mut present_device: Vec<Option<DeviceId>> = vec![None; total];
    let mut existing_holders: Vec<DeviceId> = Vec::new();
    let mut orig_len: Option<u64> = None;

    // 1. Header-only discovery (no full shard payload reads).
    let mut have_shards = 0usize;
    let mut transient_err: Option<RepairError> = None;
    for &d in source_devices {
        if have_shards >= total {
            break;
        }
        renewer.maybe_renew(coord)?;
        match store.get_range_from_device(pool_id, d, chunk_id, 0, MZEC_HEADER_LEN as u32) {
            Ok(Some(hdr_bytes)) => {
                if let Ok(hdr) = parse_shard_header(&hdr_bytes) {
                    let idx = hdr.shard_idx as usize;
                    if hdr.k == k && hdr.m == m && idx < total {
                        match orig_len {
                            None => orig_len = Some(hdr.orig_len),
                            Some(prev) if prev != hdr.orig_len => {
                                return Err(RepairError::Execution(format!(
                                    "ULRC({k},{l},{g}) inconsistent orig_len for pool {pool_id} chunk {chunk_id}: expected {prev}, got {} on device {d}",
                                    hdr.orig_len
                                )));
                            }
                            Some(_) => {}
                        }
                        existing_holders.push(d);
                        if present_device[idx].is_none() {
                            present_device[idx] = Some(d);
                            have_shards += 1;
                        }
                    }
                }
            }
            Ok(None) => {}
            Err(err) => {
                if transient_err.is_none() {
                    transient_err = Some(err);
                }
            }
        }
    }

    let missing: Vec<usize> = (0..total)
        .filter(|&i| present_device[i].is_none())
        .collect();
    if missing.is_empty() {
        return Ok(0);
    }

    if have_shards < k as usize {
        if let Some(err) = transient_err {
            return Err(err);
        }
        return Err(RepairError::Unrecoverable(
            job_id.to_string(),
            format!(
                "ULRC({k},{l},{g}) unrecoverable for pool {pool_id} chunk {chunk_id}: only {have_shards}/{k} shards available"
            ),
        ));
    }

    let orig_len = orig_len.ok_or_else(|| {
        RepairError::Execution(format!(
            "ULRC({k},{l},{g}) missing orig_len despite {have_shards} shards for pool {pool_id} chunk {chunk_id}"
        ))
    })?;
    let header_template = ShardHeader {
        version: MZEC_VERSION,
        shard_idx: 0,
        k,
        m,
        orig_len,
    };
    let payload_len = header_template.payload_len().map_err(|e| {
        RepairError::Execution(format!(
            "ULRC({k},{l},{g}) invalid orig_len {orig_len} for pool {pool_id} chunk {chunk_id}: {e}"
        ))
    })?;
    if payload_len > MAX_REPAIR_SHARD_BYTES {
        return Err(RepairError::Execution(format!(
            "ULRC({k},{l},{g}) shard payload_len {payload_len} exceeds MAX_REPAIR_SHARD_BYTES ({MAX_REPAIR_SHARD_BYTES}) for pool {pool_id} chunk {chunk_id} (orig_len={orig_len})"
        )));
    }
    let framed_cap = MZEC_HEADER_LEN.checked_add(payload_len).ok_or_else(|| {
        RepairError::Execution(format!(
            "ULRC({k},{l},{g}) framed shard length overflow for pool {pool_id} chunk {chunk_id} (orig_len={orig_len})"
        ))
    })?;

    // 2. Pass 1: strip-streamed pure-XOR local repair reading ONLY local-group siblings.
    let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
    let mut remaining_missing: Vec<usize> = Vec::new();
    let mut out_strip: Vec<u8> = Vec::new();
    let mut helper_strips: Vec<Vec<u8>> = Vec::new();

    for &target_idx in &missing {
        let local_helpers = codec.local_helpers_for(target_idx);
        let can_local_repair =
            !local_helpers.is_empty() && local_helpers.iter().all(|&h| present_device[h].is_some());
        if !can_local_repair {
            remaining_missing.push(target_idx);
            continue;
        }

        let header = ShardHeader {
            version: MZEC_VERSION,
            shard_idx: target_idx as u8,
            k,
            m,
            orig_len,
        };
        let mut framed = Vec::with_capacity(framed_cap);
        framed.extend_from_slice(&header.to_bytes());

        let mut local_ok = true;
        for strip_off in (0..payload_len).step_by(ULRC_REPAIR_STRIP_BYTES) {
            renewer.maybe_renew(coord)?;
            let strip_len = (payload_len - strip_off).min(ULRC_REPAIR_STRIP_BYTES);
            helper_strips.clear();
            for &h_idx in &local_helpers {
                let Some(h_dev) = present_device[h_idx] else {
                    local_ok = false;
                    break;
                };
                let read_off = (MZEC_HEADER_LEN + strip_off) as u64;
                let buf = match store.get_range_from_device(
                    pool_id,
                    h_dev,
                    chunk_id,
                    read_off,
                    strip_len as u32,
                ) {
                    Ok(Some(buf)) => buf,
                    Ok(None) => {
                        present_device[h_idx] = None;
                        local_ok = false;
                        break;
                    }
                    Err(err) => {
                        if transient_err.is_none() {
                            transient_err = Some(err);
                        }
                        present_device[h_idx] = None;
                        local_ok = false;
                        break;
                    }
                };
                if buf.len() != strip_len {
                    present_device[h_idx] = None;
                    local_ok = false;
                    break;
                }
                helper_strips.push(buf);
            }
            if !local_ok {
                break;
            }

            out_strip.resize(strip_len, 0);
            let refs: Vec<&[u8]> = helper_strips.iter().map(Vec::as_slice).collect();
            reconstruct_ulrc_local_strip(&refs, &mut out_strip).map_err(|e| {
                RepairError::Execution(format!(
                    "ULRC({k},{l},{g}) local XOR strip failed for pool {pool_id} chunk {chunk_id} shard {target_idx}: {e}"
                ))
            })?;
            framed.extend_from_slice(&out_strip);
        }

        if local_ok {
            shards[target_idx] = Some(framed);
        } else {
            remaining_missing.push(target_idx);
        }
    }

    // 3. Pass 2: global Cauchy RS fallback only if >= 2 shards were lost or a
    // local helper became unreadable. Re-plan whenever a helper read fails.
    if !remaining_missing.is_empty() {
        loop {
            let available: Vec<bool> = (0..total)
                .map(|i| present_device[i].is_some() || shards[i].is_some())
                .collect();
            let mut needed_helpers: BTreeSet<usize> = BTreeSet::new();
            for &idx in &remaining_missing {
                let Some(plan) = codec.plan_repair(idx, &available) else {
                    if let Some(err) = transient_err {
                        return Err(err);
                    }
                    let have = available.iter().filter(|&&b| b).count();
                    return Err(RepairError::Unrecoverable(
                        job_id.to_string(),
                        format!(
                            "ULRC({k},{l},{g}) unrecoverable for pool {pool_id} chunk {chunk_id}: only {have}/{k} shards available"
                        ),
                    ));
                };
                for h in plan.helper_shards {
                    needed_helpers.insert(h);
                }
            }

            let mut helper_failed = false;
            for h in needed_helpers {
                renewer.maybe_renew(coord)?;
                if shards[h].is_some() {
                    continue;
                }
                let Some(dev) = present_device[h] else {
                    helper_failed = true;
                    break;
                };
                match store.get_from_device(pool_id, dev, chunk_id) {
                    Ok(Some(bytes)) => shards[h] = Some(bytes),
                    Ok(None) => {
                        present_device[h] = None;
                        helper_failed = true;
                        break;
                    }
                    Err(err) => {
                        if transient_err.is_none() {
                            transient_err = Some(err);
                        }
                        present_device[h] = None;
                        helper_failed = true;
                        break;
                    }
                }
            }
            if !helper_failed {
                break;
            }
        }

        reconstruct_missing_shards(codec, &mut shards).map_err(|e| match e {
            EcError::TooFewShards { .. } | EcError::SingularMatrix => {
                if let Some(err) = transient_err.take() {
                    err
                } else {
                    RepairError::Unrecoverable(
                        job_id.to_string(),
                        format!(
                            "ULRC({k},{l},{g}) unrecoverable for pool {pool_id} chunk {chunk_id}: {e}"
                        ),
                    )
                }
            }
            other => RepairError::Execution(format!(
                "ULRC({k},{l},{g}) reconstruct failed for pool {pool_id} chunk {chunk_id}: {other}"
            )),
        })?;
    }

    let placements = assign_missing_shard_targets(
        coord.get_map(),
        pool_id,
        pg_id,
        missing,
        existing_holders,
        live_devices,
        &format!("ULRC({k},{l},{g})"),
        chunk_id,
    )?;

    let mut repaired = 0u64;
    for (shard_idx, dst) in placements {
        renewer.maybe_renew(coord)?;
        let Some(shard_bytes) = shards[shard_idx].as_deref() else {
            return Err(RepairError::Execution(format!(
                "ULRC({k},{l},{g}) missing reconstructed shard {shard_idx} for pool {pool_id} chunk {chunk_id}"
            )));
        };
        store.put_to_device(pool_id, dst, chunk_id, encoding_id, shard_bytes)?;
        if !store.verify_chunk(pool_id, dst, chunk_id, shard_bytes) {
            return Err(RepairError::Execution(format!(
                "verify failed on device {dst} for pool {pool_id} chunk {chunk_id} shard {shard_idx}"
            )));
        }
        repaired += 1;
    }

    Ok(repaired)
}
