//! Sans-IO repair worker that claims and executes repair jobs.

mod ec;
mod replicate;
mod ulrc;

pub use ulrc::{MAX_REPAIR_SHARD_BYTES, ULRC_REPAIR_STRIP_BYTES};

use std::collections::BTreeSet;
use std::time::Instant;

use cnode::placement::rank_drives;
use cnode::{
    ChunkId, ChunkIdAllocator, ChunkIdRange, ChunkKind, ClusterMap, CnodeCommand, DeviceId,
    DeviceState, NodeId, NodeState, PgId, PoolId, ProtectionSpec,
};

use crate::model::RepairJob;
use crate::queue::{
    claim_next_job, complete_job, job_lease_key, mark_unrecoverable, rank_ideal_drives,
    requeue_job, RepairCoord, RepairError,
};

pub(crate) struct LeaseRenewer<'a> {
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

    pub(crate) fn maybe_renew<C: RepairCoord + ?Sized>(
        &mut self,
        coord: &mut C,
    ) -> Result<(), RepairError> {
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
            ttl_ms: self.lease_ttl_ms,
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
    /// Lists `(chunk_id, encoding_id)` pairs belonging to `(pool_id, pg_id)` on
    /// `device_id`, optionally filtered by `encoding_filter` via `OP_POOL_LIST_PG`.
    fn list_pg_chunks_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        pg_id: PgId,
        pg_count: u64,
        encoding_filter: Option<u8>,
    ) -> Result<Vec<(ChunkId, u8)>, RepairError>;

    fn get_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Result<Option<Vec<u8>>, RepairError>;

    /// Reads `(ver_epoch, ver_seq)` alongside raw chunk bytes via `OP_POOL_GET_VER`.
    fn get_versioned_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Result<Option<((u64, u32), Vec<u8>)>, RepairError> {
        let Some(bytes) = self.get_from_device(pool_id, device_id, chunk_id)? else {
            return Ok(None);
        };
        Ok(Some(((0, 0), bytes)))
    }

    fn get_range_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, RepairError> {
        let Some(full) = self.get_from_device(pool_id, device_id, chunk_id)? else {
            return Ok(None);
        };
        let start = (offset as usize).min(full.len());
        let end = start.saturating_add(len as usize).min(full.len());
        Ok(Some(full[start..end].to_vec()))
    }

    fn put_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), RepairError>;

    /// Writes versioned chunk bytes with `encoding_id` via `OP_POOL_PUT_VER`.
    #[allow(clippy::too_many_arguments)]
    fn put_versioned_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        _ver_epoch: u64,
        _ver_seq: u32,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), RepairError> {
        self.put_to_device(pool_id, device_id, chunk_id, encoding_id, data)
    }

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

    pub fn with_chunk_alloc(mut self, chunk_alloc: ChunkIdAllocator) -> Self {
        self.chunk_alloc = chunk_alloc;
        self
    }

    pub fn alloc_chunk_id(&mut self) -> ChunkId {
        self.chunk_alloc.alloc()
    }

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
                if let Err(requeue_err) = requeue_job(
                    coord,
                    &job.job_id,
                    self.worker_id,
                    job.lease_epoch,
                    err.to_string(),
                ) {
                    return Err(RepairError::Execution(format!(
                        "{err}; requeue failed for job {}: {requeue_err}",
                        job.job_id
                    )));
                }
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
                replicate::execute_replicate(&job.job_id, &job.target, renewer, coord, store)
            }
            ProtectionSpec::Ec { k, m, .. } => {
                ec::execute_ec(&job.job_id, &job.target, k, m, renewer, coord, store)
            }
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                ulrc::execute_ulrc(&job.job_id, &job.target, k, l, g, renewer, coord, store)
            }
        }
    }
}

pub(crate) fn resolve_encoding_id(
    map: &ClusterMap,
    pool_id: PoolId,
    protection: &ProtectionSpec,
) -> Result<u8, RepairError> {
    let pool = map
        .pools
        .get(&pool_id)
        .ok_or_else(|| RepairError::Execution(format!("unknown pool {pool_id}")))?;
    pool.encoding_id_for(protection).ok_or_else(|| {
        RepairError::Execution(format!(
            "protection {protection:?} is not registered on pool {pool_id}"
        ))
    })
}

pub(crate) fn collect_devices(map: &ClusterMap) -> (Vec<DeviceId>, Vec<DeviceId>) {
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

pub(crate) fn pg_candidate_devices(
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
pub(crate) fn list_pg_chunks_by_encoding<C: RepairCoord + ?Sized, S: RepairStore + ?Sized>(
    renewer: &mut LeaseRenewer<'_>,
    coord: &mut C,
    store: &S,
    pool_id: PoolId,
    pg_id: PgId,
    pg_count: u64,
    encoding_id: u8,
    candidate_devices: &[DeviceId],
) -> Result<BTreeSet<ChunkId>, RepairError> {
    let mut chunks: BTreeSet<ChunkId> = BTreeSet::new();
    for &d in candidate_devices {
        renewer.maybe_renew(coord)?;
        for (cid, enc) in
            store.list_pg_chunks_from_device(pool_id, d, pg_id, pg_count, Some(encoding_id))?
        {
            if enc == encoding_id {
                chunks.insert(cid);
            }
        }
    }
    Ok(chunks)
}

pub(crate) fn assign_missing_shard_targets(
    map: &ClusterMap,
    pool_id: PoolId,
    pg_id: PgId,
    missing: Vec<usize>,
    existing_holders: Vec<DeviceId>,
    live_devices: &[DeviceId],
    label: &str,
    chunk_id: ChunkId,
) -> Result<Vec<(usize, DeviceId)>, RepairError> {
    let ideal = rank_drives(map, pool_id, pg_id).map_err(|e| {
        RepairError::Execution(format!(
            "rank_drives failed for pool {pool_id} pg {pg_id}: {e}"
        ))
    })?;

    let mut used = existing_holders;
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

    // Second pass: place remaining missing shards on the next unused ranked device.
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
                        "{label} insufficient ranked live targets for pool {pool_id} chunk {chunk_id} shard {shard_idx}"
                    ))
                })?,
        };
        if !used.contains(&dst) {
            used.push(dst);
        }
        placements.push((shard_idx, dst));
    }
    Ok(placements)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashSet};

    use cnode::placement::chunk_pg;
    use cnode::{CnodeState, DeviceRecord, FailureDomain, KvEntry, LeaseRecord, MapEpoch, PoolPolicy};
    use diskio::FlushPolicy;

    use crate::model::{RepairStatus, RepairTarget};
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
        devices: BTreeMap<(PoolId, DeviceId), BTreeMap<ChunkId, ((u64, u32), u8, Vec<u8>)>>,
        unreadable: HashSet<(DeviceId, ChunkId)>,
    }

    impl RepairStore for TestStore {
        fn list_pg_chunks_from_device(
            &self,
            pool_id: PoolId,
            device_id: DeviceId,
            pg_id: PgId,
            pg_count: u64,
            encoding_filter: Option<u8>,
        ) -> Result<Vec<(ChunkId, u8)>, RepairError> {
            Ok(self
                .devices
                .get(&(pool_id, device_id))
                .map(|m| {
                    m.iter()
                        .filter(|(&cid, &(_, enc, _))| {
                            chunk_pg(cid, pg_count) == pg_id
                                && encoding_filter.is_none_or(|f| f == enc)
                        })
                        .map(|(&cid, &(_, enc, _))| (cid, enc))
                        .collect()
                })
                .unwrap_or_default())
        }

        fn get_from_device(
            &self,
            pool_id: PoolId,
            device_id: DeviceId,
            chunk_id: ChunkId,
        ) -> Result<Option<Vec<u8>>, RepairError> {
            Ok(self
                .get_versioned_from_device(pool_id, device_id, chunk_id)?
                .map(|(_, data)| data))
        }

        fn get_versioned_from_device(
            &self,
            pool_id: PoolId,
            device_id: DeviceId,
            chunk_id: ChunkId,
        ) -> Result<Option<((u64, u32), Vec<u8>)>, RepairError> {
            if self.unreadable.contains(&(device_id, chunk_id)) {
                return Ok(None);
            }
            Ok(self
                .devices
                .get(&(pool_id, device_id))
                .and_then(|m| m.get(&chunk_id))
                .map(|&(ver, _, ref data)| (ver, data.clone())))
        }

        fn put_to_device(
            &mut self,
            pool_id: PoolId,
            device_id: DeviceId,
            chunk_id: ChunkId,
            encoding_id: u8,
            data: &[u8],
        ) -> Result<(), RepairError> {
            self.put_versioned_to_device(pool_id, device_id, chunk_id, 0, 0, encoding_id, data)
        }

        fn put_versioned_to_device(
            &mut self,
            pool_id: PoolId,
            device_id: DeviceId,
            chunk_id: ChunkId,
            ver_epoch: u64,
            ver_seq: u32,
            encoding_id: u8,
            data: &[u8],
        ) -> Result<(), RepairError> {
            self.devices
                .entry((pool_id, device_id))
                .or_default()
                .insert(chunk_id, ((ver_epoch, ver_seq), encoding_id, data.to_vec()));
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
                .map(|(_, _, b)| b.as_slice() == expected)
                .unwrap_or(false)
        }
    }

    #[test]
    fn execute_replicate_pg_marks_unrecoverable_on_unreadable_chunk() {
        let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
        let mut coord = TestCoord::new(3, rep);
        let mut store = TestStore::default();

        let payload = b"healthy-data".to_vec();
        store.devices.entry((1, 1)).or_default().insert(1, ((1, 2), 0, payload.clone()));
        store.devices.entry((1, 2)).or_default().insert(1, ((1, 2), 0, payload.clone()));
        store.devices.entry((1, 1)).or_default().insert(2, ((1, 0), 0, b"corrupt".to_vec()));
        store.unreadable.insert((1, 2));

        enqueue_or_escalate_job(
            &mut coord,
            "pg-1-0-0".to_string(),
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
            .expect("unreadable PG chunk must mark job Unrecoverable")
            .expect("job processed");
        assert_eq!(result.status, RepairStatus::Unrecoverable);
        assert!(result
            .last_error
            .as_deref()
            .is_some_and(|m| m.contains("zero healthy replicas")));

        assert_eq!(
            store.devices.get(&(1, 3)).and_then(|m| m.get(&1)).map(|(_, _, b)| b),
            Some(&payload)
        );
        let entry = coord.kv_get(&job_key("pg-1-0-0")).unwrap().unwrap();
        let job = crate::codec::decode_repair_job(&entry.value).unwrap();
        assert_eq!(job.status, RepairStatus::Unrecoverable);
        assert!(coord.lease_get(&job_lease_key("pg-1-0-0")).unwrap().is_none());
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
        assert!(coord.lease_get(&job_lease_key("chunk-1-99")).unwrap().is_none());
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
        let mut seen = HashSet::new();
        assert!(seen.insert(single));
        for id in r1 {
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
