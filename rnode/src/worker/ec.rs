//! Reed-Solomon erasure-coded repair execution using `OP_POOL_LIST_PG`
//! encoding filtering and per-iteration lease renewal.

use cnode::{ChunkId, DeviceId, PgId, PoolId};
use morze_ec::{parse_shard_header, reconstruct_missing_shards, EcCodec, EcError, RsCodec};

use super::{
    assign_missing_shard_targets, collect_devices, list_pg_chunks_by_encoding,
    pg_candidate_devices, resolve_encoding_id, LeaseRenewer, RepairStore,
};
use crate::model::RepairTarget;
use crate::queue::{RepairCoord, RepairError};

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_ec<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    job_id: &str,
    target: &RepairTarget,
    k: u8,
    m: u8,
    renewer: &mut LeaseRenewer<'_>,
    coord: &mut C,
    store: &mut S,
) -> Result<u64, RepairError> {
    let codec = RsCodec::new(k, m)
        .map_err(|e| RepairError::Execution(format!("invalid EC({k},{m}): {e}")))?;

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
            repair_ec_chunk(
                job_id,
                &codec,
                k,
                m,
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
                match repair_ec_chunk(
                    job_id,
                    &codec,
                    k,
                    m,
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
fn repair_ec_chunk<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    job_id: &str,
    codec: &RsCodec,
    k: u8,
    m: u8,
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
    let total = k as usize + m as usize;
    let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
    let mut existing_holders: Vec<DeviceId> = Vec::new();
    let mut orig_len: Option<u64> = None;

    let mut have_shards = 0usize;
    let mut transient_err: Option<RepairError> = None;
    for &d in source_devices {
        if have_shards >= total {
            break;
        }
        renewer.maybe_renew(coord)?;
        match store.get_from_device(pool_id, d, chunk_id) {
            Ok(Some(bytes)) => {
                if let Ok(hdr) = parse_shard_header(&bytes) {
                    let idx = hdr.shard_idx as usize;
                    if hdr.k == k && hdr.m == m && idx < total {
                        match orig_len {
                            None => orig_len = Some(hdr.orig_len),
                            Some(prev) if prev != hdr.orig_len => {
                                return Err(RepairError::Execution(format!(
                                    "EC({k},{m}) inconsistent orig_len for pool {pool_id} chunk {chunk_id}: expected {prev}, got {} on device {d}",
                                    hdr.orig_len
                                )));
                            }
                            Some(_) => {}
                        }
                        existing_holders.push(d);
                        if shards[idx].is_none() {
                            shards[idx] = Some(bytes);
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

    let available: Vec<bool> = shards.iter().map(|s| s.is_some()).collect();
    let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
    if missing.is_empty() {
        return Ok(0);
    }

    for &idx in &missing {
        if codec.plan_repair(idx, &available).is_none() {
            if let Some(err) = transient_err {
                return Err(err);
            }
            let have = available.iter().filter(|&&b| b).count();
            return Err(RepairError::Unrecoverable(
                job_id.to_string(),
                format!(
                    "EC({k},{m}) unrecoverable for pool {pool_id} chunk {chunk_id}: only {have}/{k} shards available"
                ),
            ));
        }
    }

    let reconstructed = reconstruct_missing_shards(codec, &mut shards).map_err(|e| match e {
        EcError::TooFewShards { .. } | EcError::SingularMatrix => {
            if let Some(err) = transient_err.take() {
                err
            } else {
                RepairError::Unrecoverable(
                    job_id.to_string(),
                    format!("EC({k},{m}) unrecoverable for pool {pool_id} chunk {chunk_id}: {e}"),
                )
            }
        }
        other => RepairError::Execution(format!(
            "EC({k},{m}) reconstruct failed for pool {pool_id} chunk {chunk_id}: {other}"
        )),
    })?;

    let placements = assign_missing_shard_targets(
        coord.get_map(),
        pool_id,
        pg_id,
        reconstructed,
        existing_holders,
        live_devices,
        &format!("EC({k},{m})"),
        chunk_id,
    )?;

    let mut repaired = 0u64;
    for (shard_idx, dst) in placements {
        renewer.maybe_renew(coord)?;
        let Some(shard_bytes) = shards[shard_idx].as_deref() else {
            return Err(RepairError::Execution(format!(
                "EC({k},{m}) missing reconstructed shard {shard_idx} for pool {pool_id} chunk {chunk_id}"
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
