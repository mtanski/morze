//! Sans-IO repair worker that claims and executes repair jobs.

use cnode::placement::{chunk_pg, rank_drives};
use cnode::{ChunkId, ClusterMap, DeviceId, DeviceState, NodeId, NodeState, PgId, PoolId, ProtectionSpec};

use crate::model::{RepairJob, RepairTarget};
use crate::queue::{claim_next_job, complete_job, RepairCoord, RepairError};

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

        let repaired_chunks = self.execute_job(&job, coord, store)?;
        let completed = complete_job(coord, &job.job_id, job.lease_epoch, repaired_chunks)?;
        Ok(Some(completed))
    }

    fn execute_job<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
        job: &RepairJob,
        coord: &C,
        store: &mut S,
    ) -> Result<u64, RepairError> {
        match *job.target.protection() {
            ProtectionSpec::Replicate { .. } => self.execute_replicate(&job.target, coord, store),
            ProtectionSpec::Ec { k, m, .. } => Err(RepairError::Execution(format!(
                "EC({k},{m}) shard reconstruction not yet implemented for job {:?}",
                job.job_id
            ))),
        }
    }

    fn execute_replicate<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
        target: &RepairTarget,
        coord: &C,
        store: &mut S,
    ) -> Result<u64, RepairError> {
        let map = coord.get_map();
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

                let mut chunks: Vec<ChunkId> = Vec::new();
                for &d in &source_devices {
                    for cid in store.list_device_chunks(*pool_id, d) {
                        if chunk_pg(cid, pg_count) == *pg_id && !chunks.contains(&cid) {
                            chunks.push(cid);
                        }
                    }
                }
                chunks.sort_unstable();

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
