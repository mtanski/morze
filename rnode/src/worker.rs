//! Sans-IO repair worker that claims and executes repair jobs.

use std::collections::BTreeSet;

use cnode::placement::{chunk_pg, rank_drives};
use cnode::{ChunkId, ClusterMap, DeviceId, DeviceState, NodeId, NodeState, PgId, PoolId, ProtectionSpec};
use morze_ec::{parse_shard_header, reconstruct_missing_shards, EcCodec, EcError, RsCodec};

use crate::model::{RepairJob, RepairTarget};
use crate::queue::{claim_next_job, complete_job, mark_unrecoverable, RepairCoord, RepairError};

/// Storage abstraction used by `RepairWorker` (real `snode` RPC or simulator store).
pub trait RepairStore {
    fn list_device_chunks(&self, pool_id: PoolId, device_id: DeviceId) -> Vec<ChunkId>;
    fn get_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Option<Vec<u8>>;
    fn put_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<(), RepairError>;
    fn verify_chunk(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        expected: &[u8],
    ) -> bool;
}

/// Sans-IO repair worker driving claim -> copy/reconstruct -> verify -> complete.
#[derive(Clone, Debug)]
pub struct RepairWorker {
    pub worker_id: NodeId,
    pub pool_filter: Option<PoolId>,
    pub supports_ec: bool,
}

impl RepairWorker {
    pub fn new(worker_id: NodeId) -> Self {
        Self {
            worker_id,
            pool_filter: None,
            supports_ec: false,
        }
    }

    pub fn with_pool(mut self, pool_id: PoolId) -> Self {
        self.pool_filter = Some(pool_id);
        self
    }

    pub fn with_ec(mut self, supports_ec: bool) -> Self {
        self.supports_ec = supports_ec;
        self
    }

    /// Runs a single repair step: claims the top priority job, repairs it, verifies,
    /// and commits completion under the job lease epoch.
    pub fn tick<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &mut self,
        now_ms: u64,
        lease_ttl_ms: u64,
        coord: &mut C,
        store: &mut S,
    ) -> Result<Option<RepairJob>, RepairError> {
        let Some(job) = claim_next_job(
            coord,
            self.worker_id,
            now_ms,
            lease_ttl_ms,
            self.pool_filter,
            self.supports_ec,
        )?
        else {
            return Ok(None);
        };

        match self.execute_job(&job, coord, store) {
            Ok(repaired_chunks) => {
                let completed = complete_job(coord, &job.job_id, job.lease_epoch, repaired_chunks)?;
                Ok(Some(completed))
            }
            Err(RepairError::Unrecoverable(_, reason)) => {
                let marked = mark_unrecoverable(coord, &job.job_id, job.lease_epoch, reason)?;
                Ok(Some(marked))
            }
            Err(err) => Err(err),
        }
    }

    fn execute_job<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
        job: &RepairJob,
        coord: &C,
        store: &mut S,
    ) -> Result<u64, RepairError> {
        match *job.target.protection() {
            ProtectionSpec::Replicate { .. } => self.execute_replicate(&job.target, coord, store),
            ProtectionSpec::Ec { k, m, .. } => {
                self.execute_ec(&job.job_id, &job.target, k, m, coord, store)
            }
        }
    }

    fn execute_ec<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
        job_id: &str,
        target: &RepairTarget,
        k: u8,
        m: u8,
        coord: &C,
        store: &mut S,
    ) -> Result<u64, RepairError> {
        let codec = RsCodec::new(k, m)
            .map_err(|e| RepairError::Execution(format!("invalid EC({k},{m}): {e}")))?;
        let map = coord.get_map();
        let (source_devices, live_devices) = collect_devices(map);

        match target {
            RepairTarget::Chunk {
                pool_id,
                chunk_id,
                pg_id,
                ..
            } => repair_ec_chunk(
                job_id,
                &codec,
                k,
                m,
                map,
                store,
                *pool_id,
                *chunk_id,
                *pg_id,
                &source_devices,
                &live_devices,
            ),
            RepairTarget::Pg {
                pool_id,
                pg_id,
                ..
            } => {
                let pg_count = map
                    .pools
                    .get(pool_id)
                    .ok_or_else(|| {
                        RepairError::Execution(format!("unknown pool {pool_id} for PG repair"))
                    })?
                    .pg_count;

                let mut chunks: BTreeSet<ChunkId> = BTreeSet::new();
                for &d in &source_devices {
                    for cid in store.list_device_chunks(*pool_id, d) {
                        if chunk_pg(cid, pg_count) == *pg_id {
                            chunks.insert(cid);
                        }
                    }
                }

                let mut repaired = 0u64;
                for cid in chunks {
                    repaired += repair_ec_chunk(
                        job_id,
                        &codec,
                        k,
                        m,
                        map,
                        store,
                        *pool_id,
                        cid,
                        *pg_id,
                        &source_devices,
                        &live_devices,
                    )?;
                }
                Ok(repaired)
            }
        }
    }

    fn execute_replicate<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
        target: &RepairTarget,
        coord: &C,
        store: &mut S,
    ) -> Result<u64, RepairError> {
        let map = coord.get_map();
        let (source_devices, live_devices) = collect_devices(map);

        let read_quorum = match *target.protection() {
            ProtectionSpec::Replicate { w, .. } if w >= 2 => 2,
            _ => 1,
        };

        match target {
            RepairTarget::Chunk {
                pool_id,
                chunk_id,
                pg_id,
                bad_devices,
                ..
            } => {
                let (data, existing_holders) =
                    read_replicate_quorum(store, *pool_id, *chunk_id, &source_devices, read_quorum);
                let data = data.ok_or_else(|| {
                    RepairError::Execution(format!(
                        "no healthy replica for pool {pool_id} chunk {chunk_id}"
                    ))
                })?;

                let targets = select_repair_targets(
                    map,
                    *pool_id,
                    *pg_id,
                    bad_devices,
                    &existing_holders,
                    &live_devices,
                );
                let mut repaired = 0u64;
                for dst in targets {
                    store.put_to_device(*pool_id, dst, *chunk_id, &data)?;
                    if !store.verify_chunk(*pool_id, dst, *chunk_id, &data) {
                        return Err(RepairError::Execution(format!(
                            "verify failed on device {dst} for pool {pool_id} chunk {chunk_id}"
                        )));
                    }
                    repaired += 1;
                }
                Ok(repaired)
            }
            RepairTarget::Pg {
                pool_id,
                pg_id,
                failed_devices,
                ..
            } => {
                let pg_count = map
                    .pools
                    .get(pool_id)
                    .ok_or_else(|| {
                        RepairError::Execution(format!("unknown pool {pool_id} for PG repair"))
                    })?
                    .pg_count;

                let mut chunks: BTreeSet<ChunkId> = BTreeSet::new();
                for &d in &source_devices {
                    for cid in store.list_device_chunks(*pool_id, d) {
                        if chunk_pg(cid, pg_count) == *pg_id {
                            chunks.insert(cid);
                        }
                    }
                }

                let mut repaired = 0u64;
                for cid in chunks {
                    let (data, existing_holders) =
                        read_replicate_quorum(store, *pool_id, cid, &source_devices, read_quorum);
                    let Some(data) = data else {
                        continue;
                    };

                    let targets = select_repair_targets(
                        map,
                        *pool_id,
                        *pg_id,
                        failed_devices,
                        &existing_holders,
                        &live_devices,
                    );
                    for dst in targets {
                        if existing_holders.contains(&dst) {
                            continue;
                        }
                        store.put_to_device(*pool_id, dst, cid, &data)?;
                        if !store.verify_chunk(*pool_id, dst, cid, &data) {
                            return Err(RepairError::Execution(format!(
                                "verify failed on device {dst} for pool {pool_id} chunk {cid}"
                            )));
                        }
                        repaired += 1;
                    }
                }
                Ok(repaired)
            }
        }
    }
}

fn collect_devices(map: &ClusterMap) -> (Vec<DeviceId>, Vec<DeviceId>) {
    let mut source_devices: Vec<DeviceId> = Vec::new();
    let mut live_devices: Vec<DeviceId> = Vec::new();
    for node in map.nodes.values() {
        if node.state == NodeState::Down {
            continue;
        }
        for dev in node.devices.values() {
            if dev.state == DeviceState::In {
                source_devices.push(dev.device_id);
                if node.state == NodeState::Up {
                    live_devices.push(dev.device_id);
                }
            }
        }
    }
    source_devices.sort_unstable();
    live_devices.sort_unstable();
    (source_devices, live_devices)
}

#[allow(clippy::too_many_arguments)]
fn repair_ec_chunk<S: RepairStore + ?Sized>(
    job_id: &str,
    codec: &RsCodec,
    k: u8,
    m: u8,
    map: &ClusterMap,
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

    let mut have_shards = 0usize;
    for &d in source_devices {
        if have_shards >= total {
            break;
        }
        if let Some(bytes) = store.get_from_device(pool_id, d, chunk_id) {
            if let Ok(hdr) = parse_shard_header(&bytes) {
                let idx = hdr.shard_idx as usize;
                if hdr.k == k && hdr.m == m && idx < total {
                    existing_holders.push(d);
                    if shards[idx].is_none() {
                        shards[idx] = Some(bytes);
                        have_shards += 1;
                    }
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
        EcError::TooFewShards { .. } | EcError::SingularMatrix => RepairError::Unrecoverable(
            job_id.to_string(),
            format!(
                "EC({k},{m}) unrecoverable for pool {pool_id} chunk {chunk_id}: {e}"
            ),
        ),
        other => RepairError::Execution(format!(
            "EC({k},{m}) reconstruct failed for pool {pool_id} chunk {chunk_id}: {other}"
        )),
    })?;

    let ideal = rank_drives(map, pool_id, pg_id).map_err(|e| {
        RepairError::Execution(format!(
            "rank_drives failed for pool {pool_id} pg {pg_id}: {e}"
        ))
    })?;

    let mut used: Vec<DeviceId> = existing_holders;
    let mut assigned: Vec<(usize, Option<DeviceId>)> =
        reconstructed.into_iter().map(|idx| (idx, None)).collect();

    // First pass: place missing shards at their ideal placement slot if live and unused.
    for (shard_idx, slot) in &mut assigned {
        if let Some(target) = ideal.get(*shard_idx) {
            if live_devices.contains(&target.device_id) && !used.contains(&target.device_id) {
                used.push(target.device_id);
                *slot = Some(target.device_id);
            }
        }
    }

    // Second pass: place remaining missing shards on the next unused live device.
    let mut placements: Vec<(usize, DeviceId)> = Vec::with_capacity(assigned.len());
    for (shard_idx, slot) in assigned {
        let dst = match slot {
            Some(d) => d,
            None => live_devices
                .iter()
                .copied()
                .find(|d| !used.contains(d))
                .ok_or_else(|| {
                    RepairError::Execution(format!(
                        "EC({k},{m}) insufficient live targets for pool {pool_id} chunk {chunk_id} shard {shard_idx}"
                    ))
                })?,
        };
        if !used.contains(&dst) {
            used.push(dst);
        }
        placements.push((shard_idx, dst));
    }

    let mut repaired = 0u64;
    for (shard_idx, dst) in placements {
        let shard_bytes = shards[shard_idx].as_deref().expect("reconstructed shard");
        store.put_to_device(pool_id, dst, chunk_id, shard_bytes)?;
        if !store.verify_chunk(pool_id, dst, chunk_id, shard_bytes) {
            return Err(RepairError::Execution(format!(
                "verify failed on device {dst} for pool {pool_id} chunk {chunk_id} shard {shard_idx}"
            )));
        }
        repaired += 1;
    }

    Ok(repaired)
}

fn read_replicate_quorum<S: RepairStore + ?Sized>(
    store: &S,
    pool_id: PoolId,
    chunk_id: ChunkId,
    source_devices: &[DeviceId],
    read_quorum: usize,
) -> (Option<Vec<u8>>, Vec<DeviceId>) {
    let mut samples: Vec<Vec<u8>> = Vec::new();
    let mut existing_holders: Vec<DeviceId> = Vec::new();
    for &d in source_devices {
        if let Some(bytes) = store.get_from_device(pool_id, d, chunk_id) {
            existing_holders.push(d);
            if samples.len() < read_quorum {
                samples.push(bytes);
            }
        }
    }
    let chosen = pick_majority_or_longest(samples);
    (chosen, existing_holders)
}

fn pick_majority_or_longest(mut samples: Vec<Vec<u8>>) -> Option<Vec<u8>> {
    if samples.is_empty() {
        return None;
    }
    if samples.len() == 1 {
        return samples.pop();
    }
    let mut best_idx = 0usize;
    let mut best_count = 0usize;
    let mut best_len = 0usize;
    for i in 0..samples.len() {
        let count = samples.iter().filter(|s| *s == &samples[i]).count();
        let len = samples[i].len();
        if count > best_count || (count == best_count && len > best_len) {
            best_idx = i;
            best_count = count;
            best_len = len;
        }
    }
    Some(samples.swap_remove(best_idx))
}

fn is_device_live(map: &ClusterMap, device_id: DeviceId) -> bool {
    map.nodes.values().any(|node| {
        node.state == NodeState::Up
            && node
                .devices
                .get(&device_id)
                .is_some_and(|dev| dev.state == DeviceState::In)
    })
}

/// Resolves repair destination devices for a set of bad/failed devices.
///
/// - If a bad device is currently `Up + In` (e.g. a deleted replica on a live node),
///   repairing onto it directly is valid.
/// - If a bad device is `Down`/`Out`/`Draining`/`Degraded`, never write to it; select
///   a live (`Up + In`) replacement target from `ClusterMap` placement instead.
fn select_repair_targets(
    map: &ClusterMap,
    pool_id: PoolId,
    pg_id: PgId,
    bad_devices: &[DeviceId],
    existing_holders: &[DeviceId],
    live_devices: &[DeviceId],
) -> Vec<DeviceId> {
    let mut ranked_live: Vec<DeviceId> = Vec::new();
    if let Ok(ranked) = rank_drives(map, pool_id, pg_id) {
        for t in ranked {
            if live_devices.contains(&t.device_id) && !ranked_live.contains(&t.device_id) {
                ranked_live.push(t.device_id);
            }
        }
    }
    for &d in live_devices {
        if !ranked_live.contains(&d) {
            ranked_live.push(d);
        }
    }

    let mut used: Vec<DeviceId> = existing_holders.to_vec();
    let mut targets: Vec<DeviceId> = Vec::new();
    for &bad in bad_devices {
        if is_device_live(map, bad) {
            if !targets.contains(&bad) {
                targets.push(bad);
            }
            if !used.contains(&bad) {
                used.push(bad);
            }
            continue;
        }
        if let Some(&replacement) = ranked_live.iter().find(|d| !used.contains(d)) {
            targets.push(replacement);
            used.push(replacement);
        }
    }
    targets
}
