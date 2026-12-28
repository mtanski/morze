//! Sans-IO repair worker that claims and executes repair jobs.

use std::collections::BTreeSet;
use std::time::Instant;

use cnode::placement::{chunk_pg, rank_drives};
use cnode::{
    ChunkId, ChunkIdAllocator, ChunkIdRange, ChunkKind, ClusterMap, CnodeCommand, DeviceId,
    DeviceState, NodeId, NodeState, PgId, PoolId, ProtectionSpec,
};
use morze_ec::{
    parse_shard_header, reconstruct_missing_shards, reconstruct_ulrc_local_strip, EcCodec, EcError,
    RsCodec, ShardHeader, UniformCauchyLrcCodec, MZEC_HEADER_LEN, MZEC_VERSION,
};

/// Strip size in bytes used during pure-XOR local repair of Uniform Cauchy LRC shards.
pub const ULRC_REPAIR_STRIP_BYTES: usize = 256 * 1024;

use crate::model::{RepairJob, RepairTarget};
use crate::queue::{
    claim_next_job, complete_job, job_lease_key, mark_unrecoverable, rank_ideal_drives,
    RepairCoord, RepairError,
};

struct LeaseRenewer<'a> {
    job_id: &'a str,
    owner: NodeId,
    lease_epoch: u64,
    lease_ttl_ms: u64,
    base_now_ms: u64,
    last_renew_ms: u64,
    started: Instant,
}

impl<'a> LeaseRenewer<'a> {
    fn new(job: &'a RepairJob, owner: NodeId, now_ms: u64, lease_ttl_ms: u64) -> Self {
        Self {
            job_id: &job.job_id,
            owner,
            lease_epoch: job.lease_epoch,
            lease_ttl_ms,
            base_now_ms: now_ms,
            last_renew_ms: now_ms,
            started: Instant::now(),
        }
    }

    fn maybe_renew<C: RepairCoord + ?Sized>(&mut self, coord: &mut C) -> Result<(), RepairError> {
        if self.lease_ttl_ms == 0 {
            return Ok(());
        }
        let now = self
            .base_now_ms
            .saturating_add(self.started.elapsed().as_millis() as u64);
        let renew_every = (self.lease_ttl_ms / 3).max(1);
        if now.saturating_sub(self.last_renew_ms) < renew_every {
            return Ok(());
        }
        let lkey = job_lease_key(self.job_id);
        coord.propose(CnodeCommand::AcquireLease {
            key: lkey.clone(),
            owner: self.owner,
            lease_until_ms: now.saturating_add(self.lease_ttl_ms),
            now_ms: now,
        })?;
        let current_epoch = coord.lease_get(&lkey)?.map(|l| l.lease_epoch).unwrap_or(0);
        if current_epoch != self.lease_epoch {
            return Err(RepairError::Execution(format!(
                "repair lease lost for job {}: expected epoch {}, got {}",
                self.job_id, self.lease_epoch, current_epoch
            )));
        }
        self.last_renew_ms = now;
        Ok(())
    }
}

/// Storage abstraction used by `RepairWorker` (real `snode` RPC or simulator store).
pub trait RepairStore {
    fn list_device_chunks(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
    ) -> Result<Vec<ChunkId>, RepairError>;
    fn get_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Option<Vec<u8>>;
    fn get_range_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Option<Vec<u8>> {
        let full = self.get_from_device(pool_id, device_id, chunk_id)?;
        let start = (offset as usize).min(full.len());
        let end = start.saturating_add(len as usize).min(full.len());
        Some(full[start..end].to_vec())
    }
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
    pub chunk_alloc: ChunkIdAllocator,
}

impl RepairWorker {
    pub fn new(worker_id: NodeId) -> Self {
        Self {
            worker_id,
            pool_filter: None,
            supports_ec: false,
            chunk_alloc: ChunkIdAllocator::new(ChunkKind::RepairStaging),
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

    /// Override the worker's [`ChunkIdAllocator`] (e.g., for `ColdPack` super-blocks
    /// or deterministic tests).
    pub fn with_chunk_alloc(mut self, chunk_alloc: ChunkIdAllocator) -> Self {
        self.chunk_alloc = chunk_alloc;
        self
    }

    /// Allocate a single tagged [`ChunkId`] in O(1) time with zero RPCs.
    pub fn alloc_chunk_id(&mut self) -> ChunkId {
        self.chunk_alloc.alloc()
    }

    /// Reserve a contiguous bulk batch of tagged [`ChunkId`]s in O(1) time with zero RPCs.
    pub fn alloc_chunk_range(&mut self, count: u64) -> ChunkIdRange {
        self.chunk_alloc.alloc_range(count)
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

        let mut renewer = LeaseRenewer::new(&job, self.worker_id, now_ms, lease_ttl_ms);
        match self.execute_job(&job, &mut renewer, coord, store) {
            Ok(repaired_chunks) => {
                let completed = complete_job(coord, &job.job_id, job.lease_epoch, repaired_chunks)?;
                Ok(Some(completed))
            }
            Err(RepairError::Unrecoverable(_, reason)) => {
                let marked = mark_unrecoverable(coord, &job.job_id, job.lease_epoch, reason)?;
                Ok(Some(marked))
            }
            Err(err) => {
                let _ = coord.propose(CnodeCommand::ReleaseLease {
                    key: job_lease_key(&job.job_id),
                    owner: self.worker_id,
                    lease_epoch: job.lease_epoch,
                });
                Err(err)
            }
        }
    }

    fn execute_job<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
        job: &RepairJob,
        renewer: &mut LeaseRenewer<'_>,
        coord: &mut C,
        store: &mut S,
    ) -> Result<u64, RepairError> {
        match *job.target.protection() {
            ProtectionSpec::Replicate { .. } => {
                self.execute_replicate(&job.job_id, &job.target, renewer, coord, store)
            }
            ProtectionSpec::Ec { k, m, .. } => {
                self.execute_ec(&job.job_id, &job.target, k, m, renewer, coord, store)
            }
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                self.execute_ulrc(&job.job_id, &job.target, k, l, g, renewer, coord, store)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_ulrc<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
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
                let (source_devices, live_devices, candidate_devices) = {
                    let map = coord.get_map();
                    let (source_devices, live_devices) = collect_devices(map);
                    let candidate_devices =
                        pg_candidate_devices(map, *pool_id, *pg_id, *protection, &source_devices);
                    (source_devices, live_devices, candidate_devices)
                };
                let _ = source_devices;
                repair_ulrc_chunk(
                    job_id,
                    &codec,
                    k,
                    l,
                    g,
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
                pool_id, pg_id, ..
            } => {
                let (live_devices, pg_count, candidate_devices) = {
                    let map = coord.get_map();
                    let (source_devices, live_devices) = collect_devices(map);
                    let pg_count = map
                        .pools
                        .get(pool_id)
                        .ok_or_else(|| {
                            RepairError::Execution(format!("unknown pool {pool_id} for PG repair"))
                        })?
                        .pg_count;
                    let candidate_devices = pg_candidate_devices(
                        map,
                        *pool_id,
                        *pg_id,
                        *target.protection(),
                        &source_devices,
                    );
                    (live_devices, pg_count, candidate_devices)
                };

                let mut chunks: BTreeSet<ChunkId> = BTreeSet::new();
                for &d in &candidate_devices {
                    for cid in store.list_device_chunks(*pool_id, d)? {
                        if chunk_pg(cid, pg_count) == *pg_id {
                            chunks.insert(cid);
                        }
                    }
                }

                let mut repaired = 0u64;
                for cid in chunks {
                    renewer.maybe_renew(coord)?;
                    repaired += repair_ulrc_chunk(
                        job_id,
                        &codec,
                        k,
                        l,
                        g,
                        renewer,
                        coord,
                        store,
                        *pool_id,
                        cid,
                        *pg_id,
                        &candidate_devices,
                        &live_devices,
                    )?;
                }
                Ok(repaired)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_ec<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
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
                let map = coord.get_map();
                let (source_devices, live_devices) = collect_devices(map);
                let candidate_devices =
                    pg_candidate_devices(map, *pool_id, *pg_id, *protection, &source_devices);
                repair_ec_chunk(
                    job_id,
                    &codec,
                    k,
                    m,
                    map,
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
                ..
            } => {
                let (live_devices, pg_count, candidate_devices) = {
                    let map = coord.get_map();
                    let (source_devices, live_devices) = collect_devices(map);
                    let pg_count = map
                        .pools
                        .get(pool_id)
                        .ok_or_else(|| {
                            RepairError::Execution(format!("unknown pool {pool_id} for PG repair"))
                        })?
                        .pg_count;
                    let candidate_devices = pg_candidate_devices(
                        map,
                        *pool_id,
                        *pg_id,
                        *target.protection(),
                        &source_devices,
                    );
                    (live_devices, pg_count, candidate_devices)
                };

                let mut chunks: BTreeSet<ChunkId> = BTreeSet::new();
                for &d in &candidate_devices {
                    for cid in store.list_device_chunks(*pool_id, d)? {
                        if chunk_pg(cid, pg_count) == *pg_id {
                            chunks.insert(cid);
                        }
                    }
                }

                let mut repaired = 0u64;
                for cid in chunks {
                    renewer.maybe_renew(coord)?;
                    let map = coord.get_map();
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
                        &candidate_devices,
                        &live_devices,
                    )?;
                }
                Ok(repaired)
            }
        }
    }

    fn execute_replicate<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
        &self,
        job_id: &str,
        target: &RepairTarget,
        renewer: &mut LeaseRenewer<'_>,
        coord: &mut C,
        store: &mut S,
    ) -> Result<u64, RepairError> {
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
                protection,
            } => {
                renewer.maybe_renew(coord)?;
                let (live_devices, candidate_devices) = {
                    let map = coord.get_map();
                    let (source_devices, live_devices) = collect_devices(map);
                    let candidate_devices =
                        pg_candidate_devices(map, *pool_id, *pg_id, *protection, &source_devices);
                    (live_devices, candidate_devices)
                };
                let (data, existing_holders) =
                    read_replicate_quorum(store, *pool_id, *chunk_id, &candidate_devices, read_quorum);
                let data = data.ok_or_else(|| {
                    RepairError::Unrecoverable(
                        job_id.to_string(),
                        format!(
                            "no healthy replica for pool {pool_id} chunk {chunk_id}"
                        ),
                    )
                })?;

                let targets = {
                    let map = coord.get_map();
                    select_repair_targets(
                        map,
                        *pool_id,
                        *pg_id,
                        bad_devices,
                        &existing_holders,
                        &live_devices,
                    )
                };
                let mut repaired = 0u64;
                for dst in targets {
                    renewer.maybe_renew(coord)?;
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
                let (live_devices, pg_count, candidate_devices) = {
                    let map = coord.get_map();
                    let (source_devices, live_devices) = collect_devices(map);
                    let pg_count = map
                        .pools
                        .get(pool_id)
                        .ok_or_else(|| {
                            RepairError::Execution(format!("unknown pool {pool_id} for PG repair"))
                        })?
                        .pg_count;
                    let candidate_devices = pg_candidate_devices(
                        map,
                        *pool_id,
                        *pg_id,
                        *target.protection(),
                        &source_devices,
                    );
                    (live_devices, pg_count, candidate_devices)
                };

                let mut chunks: BTreeSet<ChunkId> = BTreeSet::new();
                for &d in &candidate_devices {
                    for cid in store.list_device_chunks(*pool_id, d)? {
                        if chunk_pg(cid, pg_count) == *pg_id {
                            chunks.insert(cid);
                        }
                    }
                }

                let mut repaired = 0u64;
                let mut unreadable_chunks: Vec<ChunkId> = Vec::new();
                for cid in chunks {
                    renewer.maybe_renew(coord)?;
                    let (data, existing_holders) =
                        read_replicate_quorum(store, *pool_id, cid, &candidate_devices, read_quorum);
                    let Some(data) = data else {
                        unreadable_chunks.push(cid);
                        continue;
                    };

                    let targets = {
                        let map = coord.get_map();
                        select_repair_targets(
                            map,
                            *pool_id,
                            *pg_id,
                            failed_devices,
                            &existing_holders,
                            &live_devices,
                        )
                    };
                    for dst in targets {
                        if existing_holders.contains(&dst) {
                            continue;
                        }
                        renewer.maybe_renew(coord)?;
                        store.put_to_device(*pool_id, dst, cid, &data)?;
                        if !store.verify_chunk(*pool_id, dst, cid, &data) {
                            return Err(RepairError::Execution(format!(
                                "verify failed on device {dst} for pool {pool_id} chunk {cid}"
                            )));
                        }
                        repaired += 1;
                    }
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

fn pg_candidate_devices(
    map: &ClusterMap,
    pool_id: PoolId,
    pg_id: PgId,
    protection: ProtectionSpec,
    source_devices: &[DeviceId],
) -> Vec<DeviceId> {
    let total = protection.total_shards();
    let required_class = map.pools.get(&pool_id).and_then(|p| p.policy.device_class);
    let pool_eligible: Vec<DeviceId> = match required_class {
        None => source_devices.to_vec(),
        Some(cls) => source_devices
            .iter()
            .copied()
            .filter(|dev_id| {
                map.nodes
                    .values()
                    .find_map(|n| n.devices.get(dev_id))
                    .map(|d| d.caps.device_class == cls)
                    .unwrap_or(false)
            })
            .collect(),
    };
    let (Some(mut ideal_ranked), Ok(mut live_ranked)) = (
        rank_ideal_drives(map, pool_id, pg_id),
        rank_drives(map, pool_id, pg_id),
    ) else {
        return pool_eligible;
    };
    ideal_ranked.truncate(total);
    live_ranked.truncate(total);

    let mut candidates: Vec<DeviceId> = ideal_ranked
        .into_iter()
        .map(|(_, dev_id)| dev_id)
        .chain(live_ranked.into_iter().map(|t| t.device_id))
        .filter(|d| pool_eligible.contains(d))
        .collect();
    candidates.sort_unstable();
    candidates.dedup();
    if candidates.len() < total {
        return pool_eligible;
    }
    candidates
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

    // Second pass: place remaining missing shards on the next unused device from rank_drives.
    let mut placements: Vec<(usize, DeviceId)> = Vec::with_capacity(assigned.len());
    for (shard_idx, slot) in assigned {
        let dst = match slot {
            Some(d) => d,
            None => ideal
                .iter()
                .map(|t| t.device_id)
                .find(|d| live_devices.contains(d) && !used.contains(d))
                .ok_or_else(|| {
                    RepairError::Execution(format!(
                        "EC({k},{m}) insufficient ranked live targets for pool {pool_id} chunk {chunk_id} shard {shard_idx}"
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

#[allow(clippy::too_many_arguments)]
fn repair_ulrc_chunk<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    job_id: &str,
    codec: &UniformCauchyLrcCodec,
    k: u8,
    l: u8,
    g: u8,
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

    // 1. Header-only discovery (16 B per candidate device; no full shard payload reads).
    let mut have_shards = 0usize;
    for &d in source_devices {
        if have_shards >= total {
            break;
        }
        if let Some(hdr_bytes) =
            store.get_range_from_device(pool_id, d, chunk_id, 0, MZEC_HEADER_LEN as u32)
        {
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
    }

    let missing: Vec<usize> = (0..total)
        .filter(|&i| present_device[i].is_none())
        .collect();
    if missing.is_empty() {
        return Ok(0);
    }

    if have_shards < k as usize {
        return Err(RepairError::Unrecoverable(
            job_id.to_string(),
            format!(
                "ULRC({k},{l},{g}) unrecoverable for pool {pool_id} chunk {chunk_id}: only {have_shards}/{k} shards available"
            ),
        ));
    }

    let orig_len = orig_len.expect("have_shards >= k >= 1 ensures orig_len is Some");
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
        let mut framed = Vec::with_capacity(MZEC_HEADER_LEN + payload_len);
        framed.extend_from_slice(&header.to_bytes());

        let mut local_ok = true;
        for strip_off in (0..payload_len).step_by(ULRC_REPAIR_STRIP_BYTES) {
            renewer.maybe_renew(coord)?;
            let strip_len = (payload_len - strip_off).min(ULRC_REPAIR_STRIP_BYTES);
            helper_strips.clear();
            for &h_idx in &local_helpers {
                let h_dev = present_device[h_idx].expect("verified present");
                let read_off = (MZEC_HEADER_LEN + strip_off) as u64;
                let buf = store
                    .get_range_from_device(pool_id, h_dev, chunk_id, read_off, strip_len as u32)
                    .ok_or_else(|| {
                        RepairError::Execution(format!(
                            "ULRC({k},{l},{g}) missing local helper shard {h_idx} on device {h_dev} for pool {pool_id} chunk {chunk_id} at offset {read_off}"
                        ))
                    })?;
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

    // 3. Pass 2: global Cauchy RS fallback only if >= 2 shards were lost in a local group.
    if !remaining_missing.is_empty() {
        let available: Vec<bool> = (0..total)
            .map(|i| present_device[i].is_some() || shards[i].is_some())
            .collect();
        let mut needed_helpers: BTreeSet<usize> = BTreeSet::new();
        for &idx in &remaining_missing {
            let Some(plan) = codec.plan_repair(idx, &available) else {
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

        for h in needed_helpers {
            if shards[h].is_some() {
                continue;
            }
            let dev = present_device[h].expect("planned helper must be present");
            let bytes = store
                .get_from_device(pool_id, dev, chunk_id)
                .ok_or_else(|| {
                    RepairError::Execution(format!(
                        "ULRC({k},{l},{g}) helper shard {h} unreadable on device {dev} for pool {pool_id} chunk {chunk_id}"
                    ))
                })?;
            shards[h] = Some(bytes);
        }

        reconstruct_missing_shards(codec, &mut shards).map_err(|e| match e {
            EcError::TooFewShards { .. } | EcError::SingularMatrix => RepairError::Unrecoverable(
                job_id.to_string(),
                format!(
                    "ULRC({k},{l},{g}) unrecoverable for pool {pool_id} chunk {chunk_id}: {e}"
                ),
            ),
            other => RepairError::Execution(format!(
                "ULRC({k},{l},{g}) reconstruct failed for pool {pool_id} chunk {chunk_id}: {other}"
            )),
        })?;
    }

    let ideal = rank_drives(coord.get_map(), pool_id, pg_id).map_err(|e| {
        RepairError::Execution(format!(
            "rank_drives failed for pool {pool_id} pg {pg_id}: {e}"
        ))
    })?;

    let mut used: Vec<DeviceId> = existing_holders;
    let mut assigned: Vec<(usize, Option<DeviceId>)> =
        missing.into_iter().map(|idx| (idx, None)).collect();

    // First pass: place missing shards at their ideal placement slot if live and unused.
    for (shard_idx, slot) in &mut assigned {
        if let Some(target) = ideal.get(*shard_idx) {
            if live_devices.contains(&target.device_id) && !used.contains(&target.device_id) {
                used.push(target.device_id);
                *slot = Some(target.device_id);
            }
        }
    }

    // Second pass: place remaining missing shards on the next unused device from rank_drives.
    let mut placements: Vec<(usize, DeviceId)> = Vec::with_capacity(assigned.len());
    for (shard_idx, slot) in assigned {
        let dst = match slot {
            Some(d) => d,
            None => ideal
                .iter()
                .map(|t| t.device_id)
                .find(|d| live_devices.contains(d) && !used.contains(d))
                .ok_or_else(|| {
                    RepairError::Execution(format!(
                        "ULRC({k},{l},{g}) insufficient ranked live targets for pool {pool_id} chunk {chunk_id} shard {shard_idx}"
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
        if samples.len() >= read_quorum {
            if store.get_range_from_device(pool_id, d, chunk_id, 0, 1).is_some() {
                existing_holders.push(d);
            }
            continue;
        }
        if let Some(bytes) = store.get_from_device(pool_id, d, chunk_id) {
            existing_holders.push(d);
            samples.push(bytes);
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashSet};

    use cnode::{
        CnodeState, DeviceRecord, FailureDomain, KvEntry, LeaseRecord, MapEpoch, PoolPolicy,
    };
    use diskio::FlushPolicy;

    use crate::model::RepairStatus;
    use crate::queue::{enqueue_or_escalate_job, job_key};

    struct TestCoord {
        state: CnodeState,
    }

    impl TestCoord {
        fn new(node_count: u64, protection: ProtectionSpec) -> Self {
            let mut state = CnodeState::new(1);
            for n in 1..=node_count {
                let dev = DeviceRecord {
                    device_id: n,
                    udp_port: 4000 + n as u16,
                    caps: serde_json::from_str(
                        r#"{"device_class":"Nvme","alloc_unit_bytes":4096,"lanes":1}"#,
                    )
                    .unwrap(),
                    shard_count: 1,
                    capacity_bytes: 1_000_000,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                };
                state
                    .apply(CnodeCommand::RegisterNode {
                        node_id: n,
                        addr: format!("127.0.0.1:{}", 5000 + n),
                        failure_domain: FailureDomain(vec![("rack".to_string(), format!("r{n}"))]),
                        devices: vec![dev],
                        lease_until_ms: 100_000,
                    })
                    .unwrap();
            }
            state
                .apply(CnodeCommand::CreatePool {
                    pool_id: 1,
                    name: "data".to_string(),
                    pg_count: 1,
                    policy: PoolPolicy {
                        device_class: None,
                        failure_domain_level: "rack".to_string(),
                        flush_policy: FlushPolicy::Fsync,
                        default_protection: protection,
                        allowed_protections: vec![protection],
                        max_bytes: None,
                        domain_constraints: Vec::new(),
                        is_meta: false,
                    },
                })
                .unwrap();
            Self { state }
        }
    }

    impl RepairCoord for TestCoord {
        fn get_map(&self) -> &ClusterMap {
            &self.state.map
        }

        fn propose(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, RepairError> {
            Ok(self.state.apply(cmd)?)
        }

        fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, RepairError> {
            Ok(self.state.kv.get(key).cloned())
        }

        fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, RepairError> {
            Ok(self
                .state
                .kv
                .range::<str, _>((std::ops::Bound::Included(prefix), std::ops::Bound::Unbounded))
                .take_while(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }

        fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, RepairError> {
            Ok(self.state.leases.get(key).cloned())
        }

        fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, RepairError> {
            Ok(self
                .state
                .leases
                .range::<str, _>((std::ops::Bound::Included(prefix), std::ops::Bound::Unbounded))
                .take_while(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
    }

    #[derive(Default)]
    struct TestStore {
        devices: BTreeMap<(PoolId, DeviceId), BTreeMap<ChunkId, Vec<u8>>>,
        unreadable: HashSet<(DeviceId, ChunkId)>,
    }

    impl RepairStore for TestStore {
        fn list_device_chunks(
            &self,
            pool_id: PoolId,
            device_id: DeviceId,
        ) -> Result<Vec<ChunkId>, RepairError> {
            Ok(self
                .devices
                .get(&(pool_id, device_id))
                .map(|m| m.keys().copied().collect())
                .unwrap_or_default())
        }

        fn get_from_device(
            &self,
            pool_id: PoolId,
            device_id: DeviceId,
            chunk_id: ChunkId,
        ) -> Option<Vec<u8>> {
            if self.unreadable.contains(&(device_id, chunk_id)) {
                return None;
            }
            self.devices
                .get(&(pool_id, device_id))
                .and_then(|m| m.get(&chunk_id).cloned())
        }

        fn put_to_device(
            &mut self,
            pool_id: PoolId,
            device_id: DeviceId,
            chunk_id: ChunkId,
            data: &[u8],
        ) -> Result<(), RepairError> {
            self.devices
                .entry((pool_id, device_id))
                .or_default()
                .insert(chunk_id, data.to_vec());
            Ok(())
        }

        fn verify_chunk(
            &self,
            pool_id: PoolId,
            device_id: DeviceId,
            chunk_id: ChunkId,
            expected: &[u8],
        ) -> bool {
            self.devices
                .get(&(pool_id, device_id))
                .and_then(|m| m.get(&chunk_id))
                .map(|b| b.as_slice() == expected)
                .unwrap_or(false)
        }
    }

    #[test]
    fn execute_replicate_pg_fails_on_unreadable_chunk() {
        let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
        let mut coord = TestCoord::new(3, rep);
        let mut store = TestStore::default();

        // Chunk 1 is readable on devices 1 and 2; chunk 2 is listed on device 1
        // but unreadable on all devices.
        let payload = b"healthy-data".to_vec();
        store.devices.entry((1, 1)).or_default().insert(1, payload.clone());
        store.devices.entry((1, 2)).or_default().insert(1, payload.clone());
        store.devices.entry((1, 1)).or_default().insert(2, b"corrupt".to_vec());
        store.unreadable.insert((1, 2));

        enqueue_or_escalate_job(
            &mut coord,
            "pg-1-0".to_string(),
            RepairTarget::Pg {
                pool_id: 1,
                pg_id: 0,
                failed_devices: vec![3],
                protection: rep,
            },
            2,
            3333,
            false,
            100,
        )
        .unwrap();

        let mut worker = RepairWorker::new(1).with_pool(1);
        let result = worker
            .tick(100, 10_000, &mut coord, &mut store)
            .expect("unreadable PG chunk must mark job Unrecoverable rather than Execution error")
            .expect("job claimed and processed");
        assert_eq!(result.status, RepairStatus::Unrecoverable);
        assert!(
            result
                .last_error
                .as_deref()
                .is_some_and(|m| m.contains("zero healthy replicas")),
            "unexpected last_error: {:?}",
            result.last_error
        );

        // Readable sibling chunk 1 should still have been repaired onto device 3.
        assert_eq!(
            store.devices.get(&(1, 3)).and_then(|m| m.get(&1)),
            Some(&payload)
        );

        // Job must be marked Unrecoverable and its lease released.
        let entry = coord.kv_get(&job_key("pg-1-0")).unwrap().unwrap();
        let job: RepairJob = crate::codec::decode_repair_job(&entry.value).unwrap();
        assert_eq!(job.status, RepairStatus::Unrecoverable);
        let lease = coord
            .lease_get(&job_lease_key("pg-1-0"))
            .unwrap()
            .expect("job lease record present");
        assert_eq!(lease.owner, None);
        assert_eq!(lease.lease_until_ms, 0);
    }

    #[test]
    fn execute_replicate_chunk_zero_replicas_is_unrecoverable() {
        let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
        let mut coord = TestCoord::new(3, rep);
        let mut store = TestStore::default();

        enqueue_or_escalate_job(
            &mut coord,
            "chunk-1-99".to_string(),
            RepairTarget::Chunk {
                pool_id: 1,
                chunk_id: 99,
                pg_id: 0,
                bad_devices: vec![3],
                protection: rep,
            },
            2,
            3333,
            false,
            100,
        )
        .unwrap();

        let mut worker = RepairWorker::new(1).with_pool(1);
        let result = worker
            .tick(100, 10_000, &mut coord, &mut store)
            .expect("zero-replica chunk must mark job Unrecoverable")
            .expect("job processed");
        assert_eq!(result.status, RepairStatus::Unrecoverable);
        assert!(result
            .last_error
            .as_deref()
            .is_some_and(|m| m.contains("no healthy replica")));
        let lease = coord.lease_get(&job_lease_key("chunk-1-99")).unwrap().unwrap();
        assert_eq!(lease.owner, None);
    }

    #[test]
    fn worker_allocates_tagged_collision_free_bulk_chunk_ranges() {
        let mut w1 = RepairWorker::new(1);
        let mut w2 = RepairWorker::new(2).with_chunk_alloc(
            ChunkIdAllocator::new(ChunkKind::ColdPack).with_placement_set(9),
        );

        let single = w1.alloc_chunk_id();
        assert_eq!(cnode::chunk_kind(single), ChunkKind::RepairStaging);
        assert_eq!(cnode::chunk_placement_set_hint(single), 0);

        let r1: Vec<ChunkId> = w1.alloc_chunk_range(512).collect();
        let r2: Vec<ChunkId> = w2.alloc_chunk_range(512).collect();
        assert_eq!(r1.len(), 512);
        assert_eq!(r2.len(), 512);

        let mut seen = HashSet::new();
        assert!(seen.insert(single));
        for id in r1 {
            assert_eq!(cnode::chunk_kind(id), ChunkKind::RepairStaging);
            assert!(seen.insert(id));
        }
        for id in r2 {
            assert_eq!(cnode::chunk_kind(id), ChunkKind::ColdPack);
            assert_eq!(cnode::chunk_placement_set_hint(id), 9);
            assert!(seen.insert(id));
        }
        assert_eq!(seen.len(), 1 + 512 + 512);
    }
}
