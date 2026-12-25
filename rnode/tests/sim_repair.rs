//! Deterministic multi-worker simulator tests for `rnode`.

use std::collections::{BTreeMap, HashSet};

use cnode::placement::{chunk_pg, rank_drives};
use cnode::{
    ChunkId, ClusterMap, CnodeCommand, DeviceId, DeviceRecord, DeviceState, FailureDomain,
    MapEpoch, MapError, NodeId, NodeState, PoolId, PoolPolicy, ProtectionSpec,
};
use diskio::FlushPolicy;
use morze_ec::{
    decode_stripe, encode_stripe, parse_shard_header, RsCodec, UniformCauchyLrcCodec,
    MZEC_HEADER_LEN,
};
use rnode::{
    claim_next_job, complete_job, enqueue_or_escalate_job, job_lease_key, list_jobs_by_priority,
    scan_cluster_map_for_degraded_pgs, RepairCoord, RepairError, RepairStatus, RepairStore,
    RepairTarget, RepairWorker,
};

struct SimCoord {
    state: cnode::CnodeState,
}

impl SimCoord {
    fn new(node_count: u64, devices_per_node: u64) -> Self {
        let mut state = cnode::CnodeState::new(1);
        let mut dev_id = 1u64;
        for n in 1..=node_count {
            let mut devices = Vec::new();
            for _ in 0..devices_per_node {
                devices.push(DeviceRecord {
                    device_id: dev_id,
                    udp_port: 4000 + dev_id as u16,
                    caps: serde_json::from_str(
                        r#"{"device_class":"Nvme","alloc_unit_bytes":4096,"lanes":1}"#,
                    )
                    .unwrap(),
                    shard_count: 1,
                    capacity_bytes: 1_000_000,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                });
                dev_id += 1;
            }
            state
                .apply(CnodeCommand::RegisterNode {
                    node_id: n,
                    addr: format!("127.0.0.1:{}", 5000 + n),
                    failure_domain: FailureDomain(vec![("rack".to_string(), format!("r{n}"))]),
                    devices,
                    lease_until_ms: 100_000,
                })
                .unwrap();
        }
        Self { state }
    }
    fn add_pool(&mut self, pool_id: PoolId, name: &str, pg_count: u64, protection: ProtectionSpec) {
        self.state
            .apply(CnodeCommand::CreatePool {
                pool_id,
                name: name.to_string(),
                pg_count,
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
    }
}

impl RepairCoord for SimCoord {
    fn get_map(&self) -> &ClusterMap {
        &self.state.map
    }

    fn propose(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, RepairError> {
        Ok(self.state.apply(cmd)?)
    }

    fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, RepairError> {
        Ok(self.state.kv.get(key).cloned())
    }

    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, cnode::KvEntry>, RepairError> {
        Ok(self
            .state
            .kv
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn lease_get(&self, key: &str) -> Result<Option<cnode::LeaseRecord>, RepairError> {
        Ok(self.state.leases.get(key).cloned())
    }

    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, cnode::LeaseRecord>, RepairError> {
        Ok(self
            .state
            .leases
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

struct SimStore {
    devices: BTreeMap<(PoolId, DeviceId), BTreeMap<ChunkId, Vec<u8>>>,
}

impl SimStore {
    fn new() -> Self {
        Self {
            devices: BTreeMap::new(),
        }
    }

    fn seed(&mut self, pool_id: PoolId, device_id: DeviceId, chunk_id: ChunkId, data: Vec<u8>) {
        self.devices
            .entry((pool_id, device_id))
            .or_default()
            .insert(chunk_id, data);
    }
}

impl RepairStore for SimStore {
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
fn priority_ordering_and_dynamic_escalation() {
    let mut coord = SimCoord::new(3, 1);
    let ec_8_2 = ProtectionSpec::Ec {
        k: 8,
        m: 2,
        stripe_unit: 4096,
    };
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };

    // Initially EC(8,2) has 9/10 surviving (slack=1) and Rep(3,2) has 1/3 surviving (slack=0).
    enqueue_or_escalate_job(
        &mut coord,
        "ec-job".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 0,
            failed_devices: vec![1],
            protection: ec_8_2,
        },
        9,
        0,
        false,
        10,
    )
    .unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        "rep-job".to_string(),
        RepairTarget::Pg {
            pool_id: 2,
            pg_id: 0,
            failed_devices: vec![1, 2],
            protection: rep_3_2,
        },
        1,
        0,
        false,
        20,
    )
    .unwrap();

    let ordered = list_jobs_by_priority(&coord).unwrap();
    assert_eq!(ordered[0].0.job_id, "rep-job");
    assert_eq!(ordered[1].0.job_id, "ec-job");

    // Second drive fails on EC(8,2) -> now 8/10 surviving (slack=0, hazard=8).
    enqueue_or_escalate_job(
        &mut coord,
        "ec-job".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 0,
            failed_devices: vec![2],
            protection: ec_8_2,
        },
        8,
        0,
        false,
        30,
    )
    .unwrap();

    let ordered = list_jobs_by_priority(&coord).unwrap();
    assert_eq!(ordered[0].0.job_id, "ec-job");
    assert_eq!(ordered[0].0.surviving_shards, 8);
    assert_eq!(ordered[1].0.job_id, "rep-job");
}

#[test]
fn completed_job_reopens_on_second_failure() {
    let mut coord = SimCoord::new(3, 1);
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let job_id = "pg-1-0".to_string();

    // First failure: device 1 fails.
    enqueue_or_escalate_job(
        &mut coord,
        job_id.clone(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 0,
            failed_devices: vec![1],
            protection: rep_3_2,
        },
        2,
        3333,
        false,
        100,
    )
    .unwrap();

    // Claim and complete the job.
    let claimed = claim_next_job(&mut coord, 10, 10_000, 110, None, false)
        .unwrap()
        .expect("should claim job");
    assert_eq!(claimed.job_id, job_id);
    assert_eq!(claimed.lease_epoch, 1);
    complete_job(&mut coord, &job_id, claimed.lease_epoch, 200).unwrap();

    let after_complete = list_jobs_by_priority(&coord).unwrap();
    assert_eq!(after_complete[0].0.status, RepairStatus::Completed);

    // Second failure on the same PG: device 2 fails.
    let reopened = enqueue_or_escalate_job(
        &mut coord,
        job_id.clone(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 0,
            failed_devices: vec![2],
            protection: rep_3_2,
        },
        2,
        3333,
        false,
        300,
    )
    .unwrap();

    assert_eq!(reopened.status, RepairStatus::Pending);
    assert_eq!(reopened.assigned_worker, None);
    assert_eq!(reopened.repaired_chunks, 0);
    assert_eq!(reopened.last_error, None);
    assert_eq!(reopened.lease_epoch, 1, "lease_epoch stays monotonic");
    match reopened.target {
        RepairTarget::Pg { failed_devices, .. } => assert_eq!(failed_devices, vec![2]),
        other => panic!("unexpected target: {other:?}"),
    }

    // Verify a worker can claim the reopened job again.
    let reclaimed = claim_next_job(&mut coord, 11, 10_000, 310, None, false)
        .unwrap()
        .expect("reopened job must be claimable");
    assert_eq!(reclaimed.job_id, job_id);
    assert_eq!(reclaimed.lease_epoch, 2);
}

#[test]
fn three_workers_repair_distinct_jobs_without_double_completion() {
    let mut coord = SimCoord::new(3, 1);
    let mut store = SimStore::new();
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };

    // Mark device 3 as Out so devices 1 and 2 remain healthy sources.
    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: 3,
            device_id: 3,
            state: DeviceState::Out,
        })
        .unwrap();

    for i in 1..=3u128 {
        store.seed(1, 1, i, format!("payload-{i}").into_bytes());
        enqueue_or_escalate_job(
            &mut coord,
            format!("chunk-{i}"),
            RepairTarget::Chunk {
                pool_id: 1,
                chunk_id: i,
                pg_id: 0,
                bad_devices: vec![3],
                protection: rep_3_2,
            },
            2,
            0,
            false,
            i as u64,
        )
        .unwrap();
    }

    let mut workers = [
        RepairWorker::new(101),
        RepairWorker::new(102),
        RepairWorker::new(103),
    ];

    let mut completed_ids = HashSet::new();
    for w in &mut workers {
        let done = w.tick(100, 1000, &mut coord, &mut store).unwrap().unwrap();
        assert_eq!(done.status, RepairStatus::Completed);
        assert_eq!(done.repaired_chunks, 1);
        assert!(completed_ids.insert(done.job_id));
    }
    assert_eq!(completed_ids.len(), 3);

    // No more work remains.
    for w in &mut workers {
        assert!(w.tick(150, 1000, &mut coord, &mut store).unwrap().is_none());
    }

    // Device 3 is Out so repair must NOT write to it; live replacement device 2 gets the copy.
    for i in 1..=3u128 {
        assert!(store.get_from_device(1, 3, i).is_none());
        assert_eq!(
            store.get_from_device(1, 2, i).unwrap(),
            format!("payload-{i}").into_bytes()
        );
    }
}

#[test]
fn worker_crash_lease_expiry_takeover_and_zombie_fencing() {
    let mut coord = SimCoord::new(2, 1);
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };

    enqueue_or_escalate_job(
        &mut coord,
        "job-1".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: 42,
            pg_id: 0,
            bad_devices: vec![2],
            protection: rep_3_2,
        },
        2,
        0,
        false,
        10,
    )
    .unwrap();

    let w1_claim = claim_next_job(&mut coord, 10, 100, 500, None, false)
        .unwrap()
        .unwrap();
    assert_eq!(w1_claim.assigned_worker, Some(10));
    assert_eq!(w1_claim.lease_epoch, 1);

    // Before expiry, worker 20 cannot claim it.
    assert!(claim_next_job(&mut coord, 20, 400, 500, None, false)
        .unwrap()
        .is_none());

    // Lease expires; worker 20 takes over with epoch 2.
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms: 600 })
        .unwrap();
    let w2_claim = claim_next_job(&mut coord, 20, 600, 500, None, false)
        .unwrap()
        .unwrap();
    assert_eq!(w2_claim.assigned_worker, Some(20));
    assert_eq!(w2_claim.lease_epoch, 2);

    // Zombie worker 10 tries to complete with stale epoch 1 -> rejected with TxnFailed.
    let err = complete_job(&mut coord, "job-1", w1_claim.lease_epoch, 1).unwrap_err();
    assert!(matches!(err, RepairError::Map(MapError::TxnFailed(_))));

    // Active worker 20 succeeds with epoch 2 and lease is released.
    let done = complete_job(&mut coord, "job-1", w2_claim.lease_epoch, 1).unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.assigned_worker, Some(20));
    assert_eq!(done.lease_epoch, 2);
    let lease = coord
        .lease_get(&job_lease_key("job-1"))
        .unwrap()
        .unwrap();
    assert!(lease.owner.is_none());
}

#[test]
fn unrecoverable_job_is_quarantined_without_spin_looping() {
    let mut coord = SimCoord::new(2, 1);
    let mut store = SimStore::new();
    let ec_8_2 = ProtectionSpec::Ec {
        k: 8,
        m: 2,
        stripe_unit: 4096,
    };

    // Only 7/10 surviving -> immediately Unrecoverable.
    let job = enqueue_or_escalate_job(
        &mut coord,
        "lost-ec".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 0,
            failed_devices: vec![1, 2, 3],
            protection: ec_8_2,
        },
        7,
        0,
        false,
        10,
    )
    .unwrap();
    assert_eq!(job.status, RepairStatus::Unrecoverable);

    // Keep node 1 up so cluster map has healthy nodes; worker must not claim lost-ec.
    assert_eq!(coord.get_map().nodes[&1].state, NodeState::Up);
    let mut worker = RepairWorker::new(99 as NodeId);
    assert!(worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .is_none());

    let ordered = list_jobs_by_priority(&coord).unwrap();
    assert_eq!(ordered.len(), 1);
    assert_eq!(ordered[0].0.job_id, "lost-ec");
    assert!(ordered[0].1.is_none());
}

#[test]
fn pg_scanner_only_enqueues_affected_pgs_per_placement() {
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut coord = SimCoord::new(6, 1);
    coord.add_pool(1, "data-a", 64, rep_3_2);
    coord.add_pool(2, "data-b", 64, rep_3_2);

    // Compute which (pool_id, pg_id) pairs actually include device 1 before failing it.
    let mut expected: HashSet<(PoolId, u64)> = HashSet::new();
    for pool_id in [1u32, 2u32] {
        for pg_id in 0..64u64 {
            let ranked = rank_drives(coord.get_map(), pool_id, pg_id).unwrap();
            if ranked[..3].iter().any(|t| t.device_id == 1) {
                expected.insert((pool_id, pg_id));
            }
        }
    }
    assert!(!expected.is_empty());
    assert!(expected.len() < 128);

    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: 1,
            device_id: 1,
            state: DeviceState::Out,
        })
        .unwrap();

    let jobs = scan_cluster_map_for_degraded_pgs(&mut coord, 1000).unwrap();
    let actual: HashSet<(PoolId, u64)> = jobs
        .iter()
        .map(|j| (j.target.pool_id(), j.target.pg_id()))
        .collect();

    assert_eq!(actual, expected);
    for job in &jobs {
        assert_eq!(job.surviving_shards, 2);
        assert_eq!(job.domain_risk_bps, 3333);
        match &job.target {
            RepairTarget::Pg { failed_devices, .. } => assert_eq!(failed_devices, &vec![1]),
            _ => panic!("expected PG repair target"),
        }
    }
}

#[test]
fn pg_repair_scopes_chunks_by_chunk_pg_and_skips_dead_target() {
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let pg_count = 16u64;
    let mut coord = SimCoord::new(4, 1);
    coord.add_pool(1, "data", pg_count, rep_3_2);

    let target_pg = 0u64;
    let ranked = rank_drives(coord.get_map(), 1, target_pg).unwrap();
    let failed_dev = ranked[2].device_id;
    let healthy_src = ranked[0].device_id;

    let c_in_pg = (1..1000u128)
        .find(|&c| chunk_pg(c, pg_count) == target_pg)
        .unwrap();
    let c_other_pg = (1..1000u128)
        .find(|&c| chunk_pg(c, pg_count) != target_pg)
        .unwrap();

    let mut store = SimStore::new();
    store.seed(1, healthy_src, c_in_pg, b"in-pg".to_vec());
    store.seed(1, healthy_src, c_other_pg, b"other-pg".to_vec());

    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: failed_dev,
            device_id: failed_dev,
            state: DeviceState::Out,
        })
        .unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        format!("pg-1-{target_pg}"),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: target_pg,
            failed_devices: vec![failed_dev],
            protection: rep_3_2,
        },
        2,
        3333,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(50).with_pool(1);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);

    // Dead device must NOT have been written to.
    assert!(store.get_from_device(1, failed_dev, c_in_pg).is_none());
    assert!(store.get_from_device(1, failed_dev, c_other_pg).is_none());

    // Live replacement device received c_in_pg, NOT c_other_pg.
    let replacement_dev = (1..=4u64)
        .find(|&d| d != failed_dev && d != healthy_src && store.get_from_device(1, d, c_in_pg).is_some())
        .expect("replacement device should have c_in_pg");
    assert_eq!(
        store.get_from_device(1, replacement_dev, c_in_pg).unwrap(),
        b"in-pg"
    );
    for d in 1..=4u64 {
        if d != healthy_src {
            assert!(
                store.get_from_device(1, d, c_other_pg).is_none(),
                "chunk from other PG must not be copied to device {d}"
            );
        }
    }
}

#[test]
fn multi_pool_isolation_filters_claims_and_store_ops() {
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut coord = SimCoord::new(3, 1);
    coord.add_pool(1, "pool-1", 16, rep_3_2);
    coord.add_pool(2, "pool-2", 16, rep_3_2);

    let mut store = SimStore::new();
    store.seed(1, 1, 42, b"pool1-data".to_vec());
    store.seed(2, 1, 42, b"pool2-data".to_vec());

    // Higher-priority job on pool 2 (surviving=1) and lower-priority job on pool 1 (surviving=2).
    enqueue_or_escalate_job(
        &mut coord,
        "job-pool-2".to_string(),
        RepairTarget::Chunk {
            pool_id: 2,
            chunk_id: 42,
            pg_id: 0,
            bad_devices: vec![2],
            protection: rep_3_2,
        },
        1,
        6666,
        false,
        10,
    )
    .unwrap();
    enqueue_or_escalate_job(
        &mut coord,
        "job-pool-1".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: 42,
            pg_id: 0,
            bad_devices: vec![2],
            protection: rep_3_2,
        },
        2,
        3333,
        false,
        20,
    )
    .unwrap();

    // Worker bound to pool 1 must skip pool 2's job and only repair pool 1.
    let mut worker = RepairWorker::new(77).with_pool(1);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.job_id, "job-pool-1");
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(store.get_from_device(1, 2, 42).unwrap(), b"pool1-data");
    assert!(store.get_from_device(2, 2, 42).is_none());

    // No more pool-1 work left for this worker.
    assert!(worker
        .tick(150, 1000, &mut coord, &mut store)
        .unwrap()
        .is_none());

    // Pool-2 job remains Pending until a pool-2 worker claims it.
    let ordered = list_jobs_by_priority(&coord).unwrap();
    let p2 = ordered.iter().find(|(j, _)| j.job_id == "job-pool-2").unwrap();
    assert_eq!(p2.0.status, RepairStatus::Pending);
}

#[test]
fn replicate_quorum_read_picks_longest_on_mismatch() {
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut coord = SimCoord::new(3, 1);
    coord.add_pool(1, "data", 16, rep_3_2);

    let mut store = SimStore::new();
    // Device 1 has a shorter/truncated replica; device 2 has the longer complete replica.
    // With w=2, execute_replicate must read from up to 2 healthy sources and pick the longest.
    store.put_to_device(1, 1, 77, b"short").unwrap();
    store.put_to_device(1, 2, 77, b"complete-longer-payload").unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        "job-quorum".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: 77,
            pg_id: 0,
            bad_devices: vec![3],
            protection: rep_3_2,
        },
        2,
        3333,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(50);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(
        store.get_from_device(1, 3, 77).unwrap(),
        b"complete-longer-payload"
    );
}

#[test]
fn claim_next_job_skips_ec_for_replicate_only_worker() {
    let mut coord = SimCoord::new(4, 1);
    let ec_4_2 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };

    // Higher-urgency EC job must be skipped when supports_ec is false.
    enqueue_or_escalate_job(
        &mut coord,
        "job-ec".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 0,
            failed_devices: vec![1],
            protection: ec_4_2,
        },
        4,
        5000,
        true,
        1,
    )
    .unwrap();

    assert!(claim_next_job(&mut coord, 10, 100, 500, None, false)
        .unwrap()
        .is_none());

    // Add a lower-urgency replicate job; replicate-only worker claims it instead of EC.
    enqueue_or_escalate_job(
        &mut coord,
        "job-rep".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: 99,
            pg_id: 0,
            bad_devices: vec![2],
            protection: rep_3_2,
        },
        2,
        0,
        false,
        100,
    )
    .unwrap();

    let claimed = claim_next_job(&mut coord, 10, 100, 500, None, false)
        .unwrap()
        .unwrap();
    assert_eq!(claimed.job_id, "job-rep");

    // A worker that supports EC can claim the EC job.
    let ec_claimed = claim_next_job(&mut coord, 20, 100, 500, None, true)
        .unwrap()
        .unwrap();
    assert_eq!(ec_claimed.job_id, "job-ec");
}

#[test]
fn ec_5_2_repair_reconstructs_two_missing_shards() {
    let k = 5u8;
    let m = 2u8;
    let total = (k + m) as u64;
    let ec_5_2 = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(total, 1);
    coord.add_pool(1, "ec-5-2", 16, ec_5_2);

    let codec = RsCodec::new(k, m).unwrap();
    let payload: Vec<u8> = (0..12_345u32).map(|i| (i.wrapping_mul(17) & 0xFF) as u8).collect();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let mut store = SimStore::new();
    let chunk_id: ChunkId = 5001;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    let missing_indices = [1usize, 5usize];
    let missing_devs: Vec<DeviceId> = missing_indices
        .iter()
        .map(|&idx| ideal[idx].device_id)
        .collect();
    for (idx, shard) in shards.iter().enumerate() {
        if !missing_indices.contains(&idx) {
            store.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    enqueue_or_escalate_job(
        &mut coord,
        "ec-5-2-chunk".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: missing_devs,
            protection: ec_5_2,
        },
        5,
        2857,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(1).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 2);

    let recovered: Vec<Option<Vec<u8>>> = ideal
        .iter()
        .take(total as usize)
        .map(|t| store.get_from_device(1, t.device_id, chunk_id))
        .collect();
    assert!(recovered.iter().all(|s| s.is_some()));
    let decoded = decode_stripe(&codec, &recovered).unwrap();
    assert_eq!(decoded, payload);
}

#[test]
fn ec_10_3_repair_reconstructs_three_missing_shards() {
    let k = 10u8;
    let m = 3u8;
    let total = (k + m) as u64;
    let ec_10_3 = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(total, 1);
    coord.add_pool(1, "ec-10-3", 16, ec_10_3);

    let codec = RsCodec::new(k, m).unwrap();
    let payload: Vec<u8> = (0..33_333u32).map(|i| (i.wrapping_mul(29) & 0xFF) as u8).collect();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let mut store = SimStore::new();
    let chunk_id: ChunkId = 10_003;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    let missing_indices = [0usize, 4usize, 11usize];
    let missing_devs: Vec<DeviceId> = missing_indices
        .iter()
        .map(|&idx| ideal[idx].device_id)
        .collect();
    for (idx, shard) in shards.iter().enumerate() {
        if !missing_indices.contains(&idx) {
            store.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    enqueue_or_escalate_job(
        &mut coord,
        "ec-10-3-chunk".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: missing_devs,
            protection: ec_10_3,
        },
        10,
        2307,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(2).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 3);

    let recovered: Vec<Option<Vec<u8>>> = ideal
        .iter()
        .take(total as usize)
        .map(|t| store.get_from_device(1, t.device_id, chunk_id))
        .collect();
    assert!(recovered.iter().all(|s| s.is_some()));
    let decoded = decode_stripe(&codec, &recovered).unwrap();
    assert_eq!(decoded, payload);
}

#[test]
fn ec_5_2_repair_fails_cleanly_with_three_missing_shards() {
    let k = 5u8;
    let m = 2u8;
    let total = (k + m) as u64;
    let ec_5_2 = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(total, 1);
    coord.add_pool(1, "ec-5-2", 16, ec_5_2);

    let codec = RsCodec::new(k, m).unwrap();
    let payload = b"unrecoverable-ec-5-2-payload".to_vec();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let mut store = SimStore::new();
    let chunk_id: ChunkId = 5003;
    let missing_devs = [1u64, 2u64, 3u64]; // only 4 surviving < k=5
    for (idx, shard) in shards.iter().enumerate() {
        let dev_id = (idx + 1) as u64;
        if !missing_devs.contains(&dev_id) {
            store.seed(1, dev_id, chunk_id, shard.clone());
        }
    }

    // Enqueue with surviving_shards=5 so the worker claims it and hits execute_ec's guard.
    enqueue_or_escalate_job(
        &mut coord,
        "ec-5-2-lost".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id: chunk_pg(chunk_id, 16),
            bad_devices: missing_devs.to_vec(),
            protection: ec_5_2,
        },
        5,
        4285,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(3).with_pool(1).with_ec(true);
    let job = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .expect("worker should mark unrecoverable job");
    assert_eq!(job.status, RepairStatus::Unrecoverable);
    let err = job.last_error.as_deref().unwrap_or("");
    assert!(err.contains("only 4/5 shards available"), "got {err:?}");

    // Must not be re-claimed or retried endlessly.
    assert!(worker.tick(200, 1000, &mut coord, &mut store).unwrap().is_none());
}

#[test]
fn ec_repair_errors_when_targets_insufficient_for_missing_shards() {
    let k = 5u8;
    let m = 2u8;
    let total = (k + m) as u64;
    let ec_5_2 = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(total, 1);
    coord.add_pool(1, "ec-5-2", 16, ec_5_2);

    let codec = RsCodec::new(k, m).unwrap();
    let payload = b"insufficient-targets-ec-5-2-payload".to_vec();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let mut store = SimStore::new();
    let chunk_id: ChunkId = 5004;
    let missing_devs = [2u64, 6u64]; // shard indices 1 and 5
    for (idx, shard) in shards.iter().enumerate() {
        let dev_id = (idx + 1) as u64;
        if !missing_devs.contains(&dev_id) {
            store.seed(1, dev_id, chunk_id, shard.clone());
        }
    }

    // Mark the two missing devices Out so all 5 live devices already hold a shard
    // and there are 0 unused live targets left for the 2 reconstructed shards.
    for &dev_id in &missing_devs {
        coord
            .propose(CnodeCommand::SetDeviceState {
                node_id: dev_id,
                device_id: dev_id,
                state: DeviceState::Out,
            })
            .unwrap();
    }

    enqueue_or_escalate_job(
        &mut coord,
        "ec-5-2-no-targets".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id: chunk_pg(chunk_id, 16),
            bad_devices: missing_devs.to_vec(),
            protection: ec_5_2,
        },
        5,
        2857,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(4).with_pool(1).with_ec(true);
    let err = worker.tick(100, 1000, &mut coord, &mut store).unwrap_err();
    assert!(matches!(err, RepairError::Execution(_)), "got {err:?}");
}

#[test]
fn ec_repair_places_reconstructed_shard_at_placement_position() {
    let k = 5u8;
    let m = 2u8;
    let total = (k + m) as usize;
    let ec_5_2 = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    // 9 nodes gives 2 spare live devices beyond the 7 placement slots.
    let mut coord = SimCoord::new(9, 1);
    coord.add_pool(1, "ec-5-2", 16, ec_5_2);

    let chunk_id: ChunkId = 5005;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    assert!(ideal.len() >= total);

    let codec = RsCodec::new(k, m).unwrap();
    let payload: Vec<u8> = (0..8192u32).map(|i| (i.wrapping_mul(13) & 0xFF) as u8).collect();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let missing_indices = [1usize, 5usize];
    let mut store = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if !missing_indices.contains(&idx) {
            store.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    let bad_devices: Vec<DeviceId> = missing_indices
        .iter()
        .map(|&idx| ideal[idx].device_id)
        .collect();
    enqueue_or_escalate_job(
        &mut coord,
        "ec-5-2-placement".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices,
            protection: ec_5_2,
        },
        5,
        2857,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(5).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 2);

    for &idx in &missing_indices {
        let dev = ideal[idx].device_id;
        let got = store
            .get_from_device(1, dev, chunk_id)
            .expect("missing shard should be restored at its ideal device");
        assert_eq!(got, shards[idx], "shard {idx} landed on wrong device {dev}");
    }
    for spare in &ideal[total..] {
        assert!(
            store.get_from_device(1, spare.device_id, chunk_id).is_none(),
            "spare device {} should not receive a shard when ideal slots are live",
            spare.device_id
        );
    }
}

#[test]
fn gc_completed_jobs_removes_only_expired_completed() {
    let mut coord = SimCoord::new(3, 1);
    let rep3 = ProtectionSpec::Replicate { n: 3, w: 2 };
    coord.add_pool(1, "data", 4, rep3);

    enqueue_or_escalate_job(
        &mut coord,
        "old-done".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 0,
            failed_devices: vec![1],
            protection: rep3,
        },
        2,
        100,
        false,
        100,
    )
    .unwrap();
    let j = claim_next_job(&mut coord, 10, 100, 500, None, false)
        .unwrap()
        .unwrap();
    complete_job(&mut coord, &j.job_id, j.lease_epoch, 1).unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        "recent-done".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 1,
            failed_devices: vec![1],
            protection: rep3,
        },
        2,
        100,
        false,
        900,
    )
    .unwrap();
    let j2 = claim_next_job(&mut coord, 10, 900, 500, None, false)
        .unwrap()
        .unwrap();
    complete_job(&mut coord, &j2.job_id, j2.lease_epoch, 1).unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        "old-pending".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: 2,
            failed_devices: vec![1],
            protection: rep3,
        },
        2,
        100,
        false,
        50,
    )
    .unwrap();

    let removed = rnode::gc_completed_jobs(&mut coord, 500, 1000).unwrap();
    assert_eq!(removed, 1);
    let remaining: Vec<String> = list_jobs_by_priority(&coord)
        .unwrap()
        .into_iter()
        .map(|(j, _)| j.job_id)
        .collect();
    assert!(!remaining.contains(&"old-done".to_string()));
    assert!(remaining.contains(&"recent-done".to_string()));
    assert!(remaining.contains(&"old-pending".to_string()));
}

#[test]
fn scanner_uses_pool_policy_is_meta_flag() {
    let mut coord = SimCoord::new(3, 1);
    let rep3 = ProtectionSpec::Replicate { n: 3, w: 2 };
    coord
        .propose(CnodeCommand::CreatePool {
            pool_id: 7,
            name: "control-index".to_string(),
            pg_count: 4,
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::Fsync,
                default_protection: rep3,
                allowed_protections: vec![rep3],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: true,
            },
        })
        .unwrap();
    coord
        .propose(CnodeCommand::SetNodeState {
            node_id: 1,
            state: NodeState::Down,
        })
        .unwrap();
    let jobs = scan_cluster_map_for_degraded_pgs(&mut coord, 1000).unwrap();
    assert!(!jobs.is_empty());
    assert!(jobs.iter().all(|j| j.is_meta_pool));
}

struct RecordingStore {
    inner: SimStore,
    listed_devices: std::cell::RefCell<Vec<DeviceId>>,
    probed_devices: std::cell::RefCell<Vec<DeviceId>>,
}

impl RecordingStore {
    fn new(inner: SimStore) -> Self {
        Self {
            inner,
            listed_devices: std::cell::RefCell::new(Vec::new()),
            probed_devices: std::cell::RefCell::new(Vec::new()),
        }
    }
}

impl RepairStore for RecordingStore {
    fn list_device_chunks(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
    ) -> Result<Vec<ChunkId>, RepairError> {
        self.listed_devices.borrow_mut().push(device_id);
        self.inner.list_device_chunks(pool_id, device_id)
    }

    fn get_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Option<Vec<u8>> {
        self.probed_devices.borrow_mut().push(device_id);
        self.inner.get_from_device(pool_id, device_id, chunk_id)
    }

    fn put_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<(), RepairError> {
        self.inner.put_to_device(pool_id, device_id, chunk_id, data)
    }

    fn verify_chunk(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        expected: &[u8],
    ) -> bool {
        self.inner.verify_chunk(pool_id, device_id, chunk_id, expected)
    }
}

#[test]
fn pg_repair_discovers_chunks_only_on_pg_candidate_devices() {
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let pg_count = 16u64;
    let mut coord = SimCoord::new(10, 1);
    coord.add_pool(1, "data", pg_count, rep_3_2);

    let target_pg = 0u64;
    let mut ideal = rank_drives(coord.get_map(), 1, target_pg).unwrap();
    ideal.truncate(3);
    let healthy_src = ideal[0].device_id;
    let failed_dev = ideal[2].device_id;

    let cid = (1..1000u128)
        .find(|&c| chunk_pg(c, pg_count) == target_pg)
        .unwrap();

    let mut inner = SimStore::new();
    inner.seed(1, healthy_src, cid, b"pg-payload".to_vec());

    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: failed_dev,
            device_id: failed_dev,
            state: DeviceState::Out,
        })
        .unwrap();

    let mut live = rank_drives(coord.get_map(), 1, target_pg).unwrap();
    live.truncate(3);

    let mut expected_candidates: HashSet<DeviceId> = ideal
        .iter()
        .chain(live.iter())
        .map(|t| t.device_id)
        .filter(|&d| d != failed_dev)
        .collect();
    expected_candidates.remove(&failed_dev);
    assert!(expected_candidates.len() < 10);

    let mut store = RecordingStore::new(inner);
    enqueue_or_escalate_job(
        &mut coord,
        format!("pg-1-{target_pg}"),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id: target_pg,
            failed_devices: vec![failed_dev],
            protection: rep_3_2,
        },
        2,
        3333,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(50).with_pool(1);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);

    let listed: HashSet<DeviceId> = store.listed_devices.borrow().iter().copied().collect();
    assert_eq!(listed, expected_candidates);
}

#[test]
fn ec_repair_probes_only_pg_candidate_devices() {
    let k = 4u8;
    let m = 2u8;
    let total = (k + m) as usize;
    let ec_4_2 = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    let pg_count = 16u64;
    // 14 devices in cluster; PG only spans 6 of them.
    let mut coord = SimCoord::new(14, 1);
    coord.add_pool(1, "ec-4-2", pg_count, ec_4_2);

    let codec = RsCodec::new(k, m).unwrap();
    let payload: Vec<u8> = (0..8192u32).map(|i| (i.wrapping_mul(31) & 0xFF) as u8).collect();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let chunk_id: ChunkId = 9001;
    let pg_id = chunk_pg(chunk_id, pg_count);
    let mut ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    ideal.truncate(total);

    let missing_idx = 2usize;
    let failed_dev = ideal[missing_idx].device_id;

    let mut inner = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if idx == missing_idx {
            continue;
        }
        inner.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
    }

    // Mark the missing shard's ideal device Out so live_ranked shifts by one.
    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: failed_dev,
            device_id: failed_dev,
            state: DeviceState::Out,
        })
        .unwrap();

    let mut live = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    live.truncate(total);

    let expected_candidates: HashSet<DeviceId> = ideal
        .iter()
        .chain(live.iter())
        .map(|t| t.device_id)
        .filter(|&d| d != failed_dev)
        .collect();
    assert!(
        expected_candidates.len() < 13,
        "cluster must have unrelated devices outside the PG"
    );

    // 1. Test Chunk-level EC repair scoping.
    let mut chunk_store = RecordingStore::new(inner);
    enqueue_or_escalate_job(
        &mut coord,
        "ec-chunk-scoped".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: vec![failed_dev],
            protection: ec_4_2,
        },
        k + m - 1,
        2000,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(60).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut chunk_store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);

    let probed_chunk: HashSet<DeviceId> =
        chunk_store.probed_devices.borrow().iter().copied().collect();
    assert!(!probed_chunk.is_empty());
    assert!(
        probed_chunk.is_subset(&expected_candidates),
        "chunk EC repair probed unrelated devices: probed={probed_chunk:?}, allowed={expected_candidates:?}"
    );

    // 2. Test PG-level EC repair scoping.
    let mut inner_pg = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if idx == missing_idx {
            continue;
        }
        inner_pg.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
    }
    let mut pg_store = RecordingStore::new(inner_pg);
    enqueue_or_escalate_job(
        &mut coord,
        "ec-pg-scoped".to_string(),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id,
            failed_devices: vec![failed_dev],
            protection: ec_4_2,
        },
        k + m - 1,
        2000,
        false,
        20,
    )
    .unwrap();

    let done_pg = worker
        .tick(200, 1000, &mut coord, &mut pg_store)
        .unwrap()
        .unwrap();
    assert_eq!(done_pg.status, RepairStatus::Completed);
    assert_eq!(done_pg.repaired_chunks, 1);

    let probed_pg: HashSet<DeviceId> =
        pg_store.probed_devices.borrow().iter().copied().collect();
    assert!(!probed_pg.is_empty());
    assert!(
        probed_pg.is_subset(&expected_candidates),
        "PG EC repair probed unrelated devices: probed={probed_pg:?}, allowed={expected_candidates:?}"
    );
}

struct CountingUlrcStore {
    inner: SimStore,
    header_probes: std::cell::RefCell<BTreeMap<DeviceId, usize>>,
    payload_range_reads: std::cell::RefCell<BTreeMap<DeviceId, usize>>,
    payload_bytes_read: std::cell::RefCell<BTreeMap<DeviceId, usize>>,
    full_gets: std::cell::RefCell<BTreeMap<DeviceId, usize>>,
    written_devices: Vec<DeviceId>,
}

impl CountingUlrcStore {
    fn new(inner: SimStore) -> Self {
        Self {
            inner,
            header_probes: std::cell::RefCell::new(BTreeMap::new()),
            payload_range_reads: std::cell::RefCell::new(BTreeMap::new()),
            payload_bytes_read: std::cell::RefCell::new(BTreeMap::new()),
            full_gets: std::cell::RefCell::new(BTreeMap::new()),
            written_devices: Vec::new(),
        }
    }

    fn payload_devices_touched(&self) -> HashSet<DeviceId> {
        self.payload_bytes_read
            .borrow()
            .iter()
            .filter_map(|(&d, &bytes)| (bytes > 0).then_some(d))
            .collect()
    }
}

impl RepairStore for CountingUlrcStore {
    fn list_device_chunks(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
    ) -> Result<Vec<ChunkId>, RepairError> {
        self.inner.list_device_chunks(pool_id, device_id)
    }

    fn get_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Option<Vec<u8>> {
        *self.full_gets.borrow_mut().entry(device_id).or_insert(0) += 1;
        let data = self.inner.get_from_device(pool_id, device_id, chunk_id)?;
        let payload_len = data.len().saturating_sub(MZEC_HEADER_LEN);
        *self
            .payload_bytes_read
            .borrow_mut()
            .entry(device_id)
            .or_insert(0) += payload_len;
        Some(data)
    }

    fn get_range_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Option<Vec<u8>> {
        let is_header_probe = offset == 0 && (len as usize) <= MZEC_HEADER_LEN;
        if is_header_probe {
            *self
                .header_probes
                .borrow_mut()
                .entry(device_id)
                .or_insert(0) += 1;
        } else {
            *self
                .payload_range_reads
                .borrow_mut()
                .entry(device_id)
                .or_insert(0) += 1;
        }
        let full = self.inner.get_from_device(pool_id, device_id, chunk_id)?;
        let start = (offset as usize).min(full.len());
        let end = start.saturating_add(len as usize).min(full.len());
        let slice = full[start..end].to_vec();
        if !is_header_probe {
            *self
                .payload_bytes_read
                .borrow_mut()
                .entry(device_id)
                .or_insert(0) += slice.len();
        }
        Some(slice)
    }

    fn put_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<(), RepairError> {
        self.written_devices.push(device_id);
        self.inner.put_to_device(pool_id, device_id, chunk_id, data)
    }

    fn verify_chunk(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        expected: &[u8],
    ) -> bool {
        self.inner.verify_chunk(pool_id, device_id, chunk_id, expected)
    }
}

fn collect_all_ulrc_shards(
    store: &SimStore,
    pool_id: PoolId,
    chunk_id: ChunkId,
    total: usize,
    node_count: u64,
) -> Vec<Option<Vec<u8>>> {
    let mut recovered: Vec<Option<Vec<u8>>> = vec![None; total];
    for dev_id in 1..=node_count {
        if let Some(bytes) = store.get_from_device(pool_id, dev_id, chunk_id) {
            if let Ok(hdr) = parse_shard_header(&bytes) {
                let idx = hdr.shard_idx as usize;
                if idx < total {
                    recovered[idx] = Some(bytes);
                }
            }
        }
    }
    recovered
}

#[test]
fn ulrc_single_data_shard_repairs_via_local_xor_strip_streaming() {
    let k = 6u8;
    let l = 2u8;
    let g = 2u8;
    let total = (k + l + g) as usize;
    let node_count = (total + 2) as u64;
    let ulrc = ProtectionSpec::UniformLrc {
        k,
        l,
        g,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(node_count, 1);
    coord.add_pool(1, "ulrc-6-2-2", 16, ulrc);

    let codec = UniformCauchyLrcCodec::new(k, l, g).unwrap();
    // 600_000 bytes per shard (> 256 KiB strip size => 3 strips per helper device).
    let shard_payload_len = 600_000usize;
    let payload: Vec<u8> = (0..(k as usize * shard_payload_len))
        .map(|i| ((i.wrapping_mul(37) ^ (i >> 7)) & 0xFF) as u8)
        .collect();
    let shards = encode_stripe(&codec, &payload).unwrap();
    assert_eq!(shards[0].len(), MZEC_HEADER_LEN + shard_payload_len);

    let chunk_id: ChunkId = 20_001;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    let missing_idx = 0usize; // data shard 0
    let failed_dev = ideal[missing_idx].device_id;

    let mut inner = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if idx != missing_idx {
            inner.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    // Mark failed_dev Out so repair places shard 0 on a live replacement drive.
    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: failed_dev,
            device_id: failed_dev,
            state: DeviceState::Out,
        })
        .unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-data-local".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: vec![failed_dev],
            protection: ulrc,
        },
        (total - 1) as u8,
        1000,
        false,
        10,
    )
    .unwrap();

    // Replicate-only worker must NOT claim a UniformLrc job.
    assert!(
        claim_next_job(&mut coord, 99, 50, 1000, Some(1), false)
            .unwrap()
            .is_none()
    );

    let mut store = CountingUlrcStore::new(inner);
    let mut worker = RepairWorker::new(1).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);

    // Zero full-shard gets (pure header probe + strip range reads).
    assert!(
        store.full_gets.borrow().is_empty(),
        "local XOR repair must not perform full-shard get_from_device reads: {:?}",
        store.full_gets.borrow()
    );

    let expected_helpers: HashSet<DeviceId> = codec
        .local_helpers_for(missing_idx)
        .into_iter()
        .map(|h| ideal[h].device_id)
        .collect();
    let touched = store.payload_devices_touched();
    assert_eq!(touched, expected_helpers);
    assert!(
        touched.len() <= codec.max_local_repair_width(),
        "touched {} devices > r_loc {}",
        touched.len(),
        codec.max_local_repair_width()
    );
    assert!(touched.len() < k as usize);

    // Each helper read exactly 3 strips summing to shard_payload_len.
    let expected_strips = shard_payload_len.div_ceil(rnode::worker::ULRC_REPAIR_STRIP_BYTES);
    assert!(expected_strips >= 3);
    for &h_dev in &expected_helpers {
        assert_eq!(store.payload_range_reads.borrow()[&h_dev], expected_strips);
        assert_eq!(store.payload_bytes_read.borrow()[&h_dev], shard_payload_len);
    }

    // Replacement drive received exact missing shard; failed drive was not written.
    assert_eq!(store.written_devices.len(), 1);
    let dst = store.written_devices[0];
    assert_ne!(dst, failed_dev);
    assert_eq!(
        store.inner.get_from_device(1, dst, chunk_id).unwrap(),
        shards[missing_idx]
    );
    let recovered = collect_all_ulrc_shards(&store.inner, 1, chunk_id, total, node_count);
    assert!(recovered.iter().all(|s| s.is_some()));
    assert_eq!(decode_stripe(&codec, &recovered).unwrap(), payload);
}

#[test]
fn ulrc_single_global_parity_shard_repairs_via_local_xor() {
    let k = 16u8;
    let l = 2u8;
    let g = 3u8;
    let total = (k + l + g) as usize; // N = 21, max_local_repair_width = 10
    let node_count = (total + 1) as u64;
    let ulrc = ProtectionSpec::UniformLrc {
        k,
        l,
        g,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(node_count, 1);
    coord.add_pool(1, "ulrc-16-2-3", 16, ulrc);

    let codec = UniformCauchyLrcCodec::new(k, l, g).unwrap();
    // 300_000 bytes per shard (> 256 KiB strip size => 2 strips).
    let shard_payload_len = 300_000usize;
    let payload: Vec<u8> = (0..(k as usize * shard_payload_len))
        .map(|i| ((i.wrapping_mul(53) + 7) & 0xFF) as u8)
        .collect();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let chunk_id: ChunkId = 20_002;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    let missing_idx = k as usize; // first global Cauchy parity shard (index 16)
    let failed_dev = ideal[missing_idx].device_id;

    let mut inner = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if idx != missing_idx {
            inner.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: failed_dev,
            device_id: failed_dev,
            state: DeviceState::Out,
        })
        .unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-global-parity-local".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: vec![failed_dev],
            protection: ulrc,
        },
        (total - 1) as u8,
        500,
        false,
        10,
    )
    .unwrap();

    let mut store = CountingUlrcStore::new(inner);
    let mut worker = RepairWorker::new(2).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);
    assert!(store.full_gets.borrow().is_empty());

    let expected_helpers: HashSet<DeviceId> = codec
        .local_helpers_for(missing_idx)
        .into_iter()
        .map(|h| ideal[h].device_id)
        .collect();
    let touched = store.payload_devices_touched();
    assert_eq!(touched, expected_helpers);
    assert!(touched.len() <= codec.max_local_repair_width());
    assert!(touched.len() < k as usize);

    assert_eq!(store.written_devices.len(), 1);
    let dst = store.written_devices[0];
    assert_eq!(
        store.inner.get_from_device(1, dst, chunk_id).unwrap(),
        shards[missing_idx]
    );
}

#[test]
fn ulrc_single_local_parity_shard_repairs_via_local_xor() {
    let k = 6u8;
    let l = 2u8;
    let g = 2u8;
    let total = (k + l + g) as usize;
    let node_count = (total + 1) as u64;
    let ulrc = ProtectionSpec::UniformLrc {
        k,
        l,
        g,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(node_count, 1);
    coord.add_pool(1, "ulrc-6-2-2", 16, ulrc);

    let codec = UniformCauchyLrcCodec::new(k, l, g).unwrap();
    let shard_payload_len = 300_000usize;
    let payload: Vec<u8> = (0..(k as usize * shard_payload_len))
        .map(|i| ((i.wrapping_mul(19) ^ 0xA5) & 0xFF) as u8)
        .collect();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let chunk_id: ChunkId = 20_003;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    let missing_idx = (k + g) as usize; // first local XOR parity shard (index 8)
    let failed_dev = ideal[missing_idx].device_id;

    let mut inner = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if idx != missing_idx {
            inner.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: failed_dev,
            device_id: failed_dev,
            state: DeviceState::Out,
        })
        .unwrap();

    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-local-parity-local".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: vec![failed_dev],
            protection: ulrc,
        },
        (total - 1) as u8,
        1000,
        false,
        10,
    )
    .unwrap();

    let mut store = CountingUlrcStore::new(inner);
    let mut worker = RepairWorker::new(3).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);
    assert!(store.full_gets.borrow().is_empty());

    let expected_helpers: HashSet<DeviceId> = codec
        .local_helpers_for(missing_idx)
        .into_iter()
        .map(|h| ideal[h].device_id)
        .collect();
    let touched = store.payload_devices_touched();
    assert_eq!(touched, expected_helpers);
    assert!(touched.len() <= codec.max_local_repair_width());
    assert!(touched.len() < k as usize);

    assert_eq!(store.written_devices.len(), 1);
    let dst = store.written_devices[0];
    assert_eq!(
        store.inner.get_from_device(1, dst, chunk_id).unwrap(),
        shards[missing_idx]
    );
}

#[test]
fn ulrc_multi_erasure_same_group_falls_back_to_global_cauchy_rs() {
    let k = 6u8;
    let l = 2u8;
    let g = 2u8;
    let total = (k + l + g) as usize; // guaranteed tolerance = g + 1 = 3
    let node_count = (total + 2) as u64;
    let ulrc = ProtectionSpec::UniformLrc {
        k,
        l,
        g,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(node_count, 1);
    coord.add_pool(1, "ulrc-6-2-2", 16, ulrc);

    let codec = UniformCauchyLrcCodec::new(k, l, g).unwrap();
    let payload: Vec<u8> = (0..120_000usize)
        .map(|i| ((i.wrapping_mul(41) + 11) & 0xFF) as u8)
        .collect();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let chunk_id: ChunkId = 20_004;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();

    // Lose 2 shards in the SAME local group (group 0: shards 0 and 1).
    let missing_indices = [0usize, 1usize];
    assert_eq!(codec.group_of(missing_indices[0]), codec.group_of(missing_indices[1]));
    let missing_devs: Vec<DeviceId> = missing_indices
        .iter()
        .map(|&idx| ideal[idx].device_id)
        .collect();

    let mut inner = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if !missing_indices.contains(&idx) {
            inner.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-multi-erasure".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: missing_devs,
            protection: ulrc,
        },
        (total - missing_indices.len()) as u8,
        2000,
        false,
        10,
    )
    .unwrap();

    let mut store = CountingUlrcStore::new(inner);
    let mut worker = RepairWorker::new(4).with_pool(1).with_ec(true);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 2);

    // Pass 2 global Cauchy RS fallback reads exactly k helper shards via get_from_device.
    assert_eq!(store.full_gets.borrow().len(), k as usize);

    for &idx in &missing_indices {
        let dev = ideal[idx].device_id;
        assert_eq!(
            store.inner.get_from_device(1, dev, chunk_id).unwrap(),
            shards[idx]
        );
    }
    let recovered = collect_all_ulrc_shards(&store.inner, 1, chunk_id, total, node_count);
    assert!(recovered.iter().all(|s| s.is_some()));
    assert_eq!(decode_stripe(&codec, &recovered).unwrap(), payload);
}

#[test]
fn ulrc_unrecoverable_marks_job_unrecoverable() {
    let k = 6u8;
    let l = 2u8;
    let g = 2u8;
    let total = (k + l + g) as usize;
    let ulrc = ProtectionSpec::UniformLrc {
        k,
        l,
        g,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(total as u64, 1);
    coord.add_pool(1, "ulrc-6-2-2", 16, ulrc);

    let codec = UniformCauchyLrcCodec::new(k, l, g).unwrap();
    let payload = b"unrecoverable-ulrc-payload".to_vec();
    let shards = encode_stripe(&codec, &payload).unwrap();

    let chunk_id: ChunkId = 20_005;
    let pg_id = chunk_pg(chunk_id, 16);
    let ideal = rank_drives(coord.get_map(), 1, pg_id).unwrap();

    // Only 5 surviving shards (< k = 6).
    let missing_indices = [0usize, 1, 2, 3, 4];
    let missing_devs: Vec<DeviceId> = missing_indices
        .iter()
        .map(|&idx| ideal[idx].device_id)
        .collect();
    let mut inner = SimStore::new();
    for (idx, shard) in shards.iter().enumerate() {
        if !missing_indices.contains(&idx) {
            inner.seed(1, ideal[idx].device_id, chunk_id, shard.clone());
        }
    }

    // Enqueue with surviving_shards = 6 so the worker claims it and hits repair_ulrc_chunk's guard.
    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-unrecoverable".to_string(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id,
            pg_id,
            bad_devices: missing_devs,
            protection: ulrc,
        },
        k,
        5000,
        false,
        10,
    )
    .unwrap();

    let mut store = CountingUlrcStore::new(inner);
    let mut worker = RepairWorker::new(5).with_pool(1).with_ec(true);
    let job = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .expect("worker should mark unrecoverable ULRC job");
    assert_eq!(job.status, RepairStatus::Unrecoverable);
    let err = job.last_error.as_deref().unwrap_or("");
    assert!(err.contains("only 5/6 shards available"), "got {err:?}");

    // Must not spin-loop on subsequent ticks.
    assert!(worker
        .tick(200, 1000, &mut coord, &mut store)
        .unwrap()
        .is_none());
}

#[test]
fn replicate_quorum_records_third_holder_and_never_overwrites_divergent_replica() {
    let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let pg_count = 1u64;
    // 5 nodes: 1 failed (Out) device from the ideal 3, 3 live holders of the chunk
    // (2 stale + 1 newer/divergent), and 1 live spare replacement device.
    let mut coord = SimCoord::new(5, 1);
    coord.add_pool(1, "rep-3-2", pg_count, rep_3_2);

    let chunk_id: ChunkId = 90_001;
    let pg_id = chunk_pg(chunk_id, pg_count);

    // Pick one of the top-3 ideal devices to mark Out so PG repair runs.
    let initial_ranked = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    let failed_dev = initial_ranked[0].device_id;
    coord
        .propose(CnodeCommand::SetDeviceState {
            node_id: failed_dev,
            device_id: failed_dev,
            state: DeviceState::Out,
        })
        .unwrap();

    // After marking failed_dev Out, live_ranked[0..3] are the 3 candidate devices
    // for this PG, and live_ranked[3] is the 4th live spare device.
    let live_ranked = rank_drives(coord.get_map(), 1, pg_id).unwrap();
    assert_eq!(live_ranked.len(), 4);
    let mut holders: Vec<DeviceId> = live_ranked[..3].iter().map(|t| t.device_id).collect();
    holders.sort_unstable();
    let spare_dev = live_ranked[3].device_id;

    // Seed the first two candidate devices (in ascending DeviceId order) with stale data
    // so read_quorum = 2 is satisfied by them, and seed the 3rd candidate device with
    // newer/divergent data.
    let stale_data = b"stale-replica-v1".to_vec();
    let newer_data = b"newer-divergent-replica-v2-longer".to_vec();
    let mut store = SimStore::new();
    store.seed(1, holders[0], chunk_id, stale_data.clone());
    store.seed(1, holders[1], chunk_id, stale_data.clone());
    store.seed(1, holders[2], chunk_id, newer_data.clone());

    enqueue_or_escalate_job(
        &mut coord,
        format!("pg-1-{pg_id}-p2-1"),
        RepairTarget::Pg {
            pool_id: 1,
            pg_id,
            failed_devices: vec![failed_dev],
            protection: rep_3_2,
        },
        2,
        3333,
        false,
        10,
    )
    .unwrap();

    let mut worker = RepairWorker::new(42).with_pool(1);
    let done = worker
        .tick(100, 1000, &mut coord, &mut store)
        .unwrap()
        .expect("worker should complete PG repair");
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);

    // Device holders[2] MUST have been recorded in existing_holders via the post-quorum
    // probe and skipped by select_repair_targets (NOT overwritten with stale_data).
    assert_eq!(
        store.get_from_device(1, holders[2], chunk_id).unwrap(),
        newer_data,
        "3rd existing holder must NOT be overwritten during repair"
    );

    // Instead, the 4th live spare device (ranked after holders[2]) received the repair copy.
    assert_eq!(
        store.get_from_device(1, spare_dev, chunk_id).unwrap(),
        stale_data,
        "4th live spare device should receive the repaired replica"
    );
    assert!(store.get_from_device(1, failed_dev, chunk_id).is_none());
}
