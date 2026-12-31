//! Versioned replicate repair execution using `OP_POOL_GET_VER` and
//! `OP_POOL_PUT_VER`, failing closed on equal-version byte disagreement.

use std::collections::HashSet;

use cnode::placement::rank_drives;
use cnode::{ChunkId, ClusterMap, DeviceId, MapEpoch, PgId, PoolId};

use super::{
    collect_devices, list_pg_chunks_by_encoding, pg_candidate_devices, resolve_encoding_id,
    LeaseRenewer, RepairStore,
};
use crate::model::RepairTarget;
use crate::queue::{RepairCoord, RepairError};

struct VersionedWinner {
    ver_epoch: u64,
    ver_seq: u32,
    data: Vec<u8>,
    up_to_date_holders: Vec<DeviceId>,
    stale_holders: Vec<DeviceId>,
}

/// Reads versioned replicas from all candidate devices via `OP_POOL_GET_VER`,
/// picks the max `(ver_epoch, ver_seq, len)` winner, and fails closed with
/// `RepairError::Unrecoverable` if two replicas at the winning version disagree
/// on bytes.
fn read_replicate_versioned<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    job_id: &str,
    renewer: &mut LeaseRenewer<'_>,
    coord: &mut C,
    store: &S,
    pool_id: PoolId,
    chunk_id: ChunkId,
    source_devices: &[DeviceId],
) -> Result<Option<VersionedWinner>, RepairError> {
    let mut best_ver: Option<(u64, u32)> = None;
    let mut best_len: usize = 0;
    let mut samples: Vec<(DeviceId, (u64, u32), Vec<u8>)> = Vec::new();

    for &d in source_devices {
        renewer.maybe_renew(coord)?;
        let Some((ver, bytes)) = store.get_versioned_from_device(pool_id, d, chunk_id)? else {
            continue;
        };
        let len = bytes.len();
        let is_newer = match best_ver {
            None => true,
            Some(prev) => ver > prev || (ver == prev && len > best_len),
        };
        if is_newer {
            best_ver = Some(ver);
            best_len = len;
        }
        samples.push((d, ver, bytes));
    }

    let Some(winning_ver) = best_ver else {
        return Ok(None);
    };

    let mut winning_data: Option<Vec<u8>> = None;
    let mut up_to_date_holders = Vec::new();
    let mut stale_holders = Vec::new();

    for (dev, ver, data) in samples {
        if ver == winning_ver {
            match winning_data {
                None => {
                    winning_data = Some(data);
                    up_to_date_holders.push(dev);
                }
                Some(ref expected) if expected == &data => {
                    up_to_date_holders.push(dev);
                }
                Some(_) => {
                    return Err(RepairError::Unrecoverable(
                        job_id.to_string(),
                        format!(
                            "equal-version byte divergence at version ({}, {}) for pool {pool_id} chunk {chunk_id}",
                            winning_ver.0, winning_ver.1
                        ),
                    ));
                }
            }
        } else {
            stale_holders.push(dev);
        }
    }

    let Some(data) = winning_data else {
        return Err(RepairError::Unrecoverable(
            job_id.to_string(),
            format!(
                "no winning replica data at version ({}, {}) for pool {pool_id} chunk {chunk_id}",
                winning_ver.0, winning_ver.1
            ),
        ));
    };
    Ok(Some(VersionedWinner {
        ver_epoch: winning_ver.0,
        ver_seq: winning_ver.1,
        data,
        up_to_date_holders,
        stale_holders,
    }))
}

struct PgPlacementCache {
    map_epoch: MapEpoch,
    ranked_live: Vec<DeviceId>,
    live_set: HashSet<DeviceId>,
}

impl PgPlacementCache {
    fn new(map: &ClusterMap, pool_id: PoolId, pg_id: PgId, live_devices: &[DeviceId]) -> Self {
        let live_set: HashSet<DeviceId> = live_devices.iter().copied().collect();
        let mut ranked_live: Vec<DeviceId> = Vec::with_capacity(live_set.len());
        let mut seen: HashSet<DeviceId> = HashSet::with_capacity(live_set.len());
        if let Ok(ranked) = rank_drives(map, pool_id, pg_id) {
            for t in ranked {
                if live_set.contains(&t.device_id) && seen.insert(t.device_id) {
                    ranked_live.push(t.device_id);
                }
            }
        }
        for &d in live_devices {
            if seen.insert(d) {
                ranked_live.push(d);
            }
        }
        Self {
            map_epoch: map.map_epoch,
            ranked_live,
            live_set,
        }
    }

    fn refresh_if_stale(&mut self, map: &ClusterMap, pool_id: PoolId, pg_id: PgId) {
        if map.map_epoch == self.map_epoch {
            return;
        }
        let (_, live_devices) = collect_devices(map);
        *self = Self::new(map, pool_id, pg_id, &live_devices);
    }

    /// Resolves live repair destination devices for `bad_devices` plus any live
    /// replicas holding an older version than the winning `(ver_epoch, ver_seq)`.
    fn select_targets(
        &self,
        bad_devices: &[DeviceId],
        stale_holders: &[DeviceId],
        up_to_date_holders: &[DeviceId],
    ) -> Vec<DeviceId> {
        let mut used: HashSet<DeviceId> = up_to_date_holders.iter().copied().collect();
        let mut target_set: HashSet<DeviceId> = HashSet::new();
        let mut targets: Vec<DeviceId> = Vec::new();

        // Always refresh any live replica that holds a stale version.
        for &stale in stale_holders {
            if self.live_set.contains(&stale) && target_set.insert(stale) {
                targets.push(stale);
                used.insert(stale);
            }
        }

        for &bad in bad_devices {
            if used.contains(&bad) || target_set.contains(&bad) {
                continue;
            }
            if self.live_set.contains(&bad) {
                target_set.insert(bad);
                targets.push(bad);
                used.insert(bad);
                continue;
            }
            if let Some(&replacement) = self.ranked_live.iter().find(|d| !used.contains(d)) {
                target_set.insert(replacement);
                targets.push(replacement);
                used.insert(replacement);
            }
        }
        targets
    }
}

fn write_and_verify_versioned<S: RepairStore + ?Sized>(
    store: &mut S,
    pool_id: PoolId,
    dst: DeviceId,
    chunk_id: ChunkId,
    ver_epoch: u64,
    ver_seq: u32,
    encoding_id: u8,
    data: &[u8],
) -> Result<(), RepairError> {
    store.put_versioned_to_device(pool_id, dst, chunk_id, ver_epoch, ver_seq, encoding_id, data)?;
    match store.get_versioned_from_device(pool_id, dst, chunk_id)? {
        Some((got_ver, got_data)) if got_ver == (ver_epoch, ver_seq) && got_data == data => Ok(()),
        Some((got_ver, _)) => Err(RepairError::Execution(format!(
            "verify mismatch on device {dst} for pool {pool_id} chunk {chunk_id}: expected ver ({ver_epoch}, {ver_seq}), got ({}, {})",
            got_ver.0, got_ver.1
        ))),
        None => Err(RepairError::Execution(format!(
            "verify readback missing on device {dst} for pool {pool_id} chunk {chunk_id}"
        ))),
    }
}

pub(crate) fn execute_replicate<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    job_id: &str,
    target: &RepairTarget,
    renewer: &mut LeaseRenewer<'_>,
    coord: &mut C,
    store: &mut S,
) -> Result<u64, RepairError> {
    match target {
        RepairTarget::Chunk {
            pool_id,
            chunk_id,
            pg_id,
            bad_devices,
            protection,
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

            let winner = read_replicate_versioned(
                job_id,
                renewer,
                coord,
                store,
                *pool_id,
                *chunk_id,
                &candidate_devices,
            )?
            .ok_or_else(|| {
                RepairError::Unrecoverable(
                    job_id.to_string(),
                    format!("no healthy replica for pool {pool_id} chunk {chunk_id}"),
                )
            })?;

            let placement = PgPlacementCache::new(coord.get_map(), *pool_id, *pg_id, &live_devices);
            let targets = placement.select_targets(
                bad_devices,
                &winner.stale_holders,
                &winner.up_to_date_holders,
            );
            let mut repaired = 0u64;
            for dst in targets {
                renewer.maybe_renew(coord)?;
                write_and_verify_versioned(
                    store,
                    *pool_id,
                    dst,
                    *chunk_id,
                    winner.ver_epoch,
                    winner.ver_seq,
                    encoding_id,
                    &winner.data,
                )?;
                repaired += 1;
            }
            Ok(repaired)
        }
        RepairTarget::Pg {
            pool_id,
            pg_id,
            failed_devices,
            protection,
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

            let mut placement =
                PgPlacementCache::new(coord.get_map(), *pool_id, *pg_id, &live_devices);
            let mut repaired = 0u64;
            let mut unreadable_chunks: Vec<ChunkId> = Vec::new();
            let mut divergent_err: Option<RepairError> = None;

            for cid in chunks {
                renewer.maybe_renew(coord)?;
                let winner = match read_replicate_versioned(
                    job_id,
                    renewer,
                    coord,
                    store,
                    *pool_id,
                    cid,
                    &candidate_devices,
                ) {
                    Ok(Some(w)) => w,
                    Ok(None) => {
                        unreadable_chunks.push(cid);
                        continue;
                    }
                    Err(err @ RepairError::Unrecoverable(_, _)) => {
                        if divergent_err.is_none() {
                            divergent_err = Some(err);
                        }
                        continue;
                    }
                    Err(err) => {
                        return Err(err);
                    }
                };

                placement.refresh_if_stale(coord.get_map(), *pool_id, *pg_id);
                let targets = placement.select_targets(
                    failed_devices,
                    &winner.stale_holders,
                    &winner.up_to_date_holders,
                );
                for dst in targets {
                    renewer.maybe_renew(coord)?;
                    write_and_verify_versioned(
                        store,
                        *pool_id,
                        dst,
                        cid,
                        winner.ver_epoch,
                        winner.ver_seq,
                        encoding_id,
                        &winner.data,
                    )?;
                    repaired += 1;
                }
            }

            if let Some(err) = divergent_err {
                return Err(err);
            }
            if !unreadable_chunks.is_empty() {
                return Err(RepairError::Unrecoverable(
                    job_id.to_string(),
                    format!(
                        "unrecoverable chunks during PG repair for pool {pool_id} pg {pg_id}: {} chunk(s) had zero healthy replicas (first={:?})",
                        unreadable_chunks.len(),
                        &unreadable_chunks[..unreadable_chunks.len().min(4)]
                    ),
                ));
            }
            Ok(repaired)
        }
    }
}
