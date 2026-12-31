//! In-memory deterministic simulation tests for `rnode`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use cnode::placement::{chunk_pg, rank_drives};
use cnode::{
    ClusterMap, CnodeCommand, CnodeState, DeviceId, DeviceRecord, DeviceState, FailureDomain,
    KvEntry, KvListResp, LeaseRecord, MapEpoch, MapError, NodeId, PgId, PoolId,
    PoolPolicy, ProtectionSpec, MAX_POOL_PG_COUNT,
};
use diskio::FlushPolicy;
use morze_ec::{encode_stripe, RsCodec, UniformCauchyLrcCodec, MZEC_HEADER_LEN};
use rnode::{
    claim_next_job, complete_job, enqueue_or_escalate_batch, enqueue_or_escalate_job,
    gc_completed_jobs, job_key, job_lease_key, list_jobs_by_priority,
    scan_cluster_map_for_degraded_pgs, scan_cluster_map_for_degraded_pgs_with_limit,
    RepairCoord, RepairError, RepairStatus, RepairStore, RepairTarget, RepairWorker,
    CLAIM_SCAN_PAGE_LIMIT, GC_TXN_BATCH_SIZE, JOB_KEY_PREFIX, MAX_JOBS_PER_TXN, PRIO_KEY_PREFIX,
};

struct SimCoord {
    state: CnodeState,
    now_ms: u64,
    txn_op_counts: Vec<usize>,
    kv_list_page_calls: RefCell<usize>,
    acquire_lease_calls: usize,
    release_lease_calls: Vec<String>,
    fail_next_kv_txn: bool,
    force_wrong_owner_on_lease_get: RefCell<bool>,
}

impl SimCoord {
    fn new(now_ms: u64) -> Self {
        Self {
            state: CnodeState::new(1),
            now_ms,
            txn_op_counts: Vec::new(),
            kv_list_page_calls: RefCell::new(0),
            acquire_lease_calls: 0,
            release_lease_calls: Vec::new(),
            fail_next_kv_txn: false,
            force_wrong_owner_on_lease_get: RefCell::new(false),
        }
    }

    fn add_node(&mut self, node_id: NodeId, device_id: DeviceId, rack: &str) {
        let dev = DeviceRecord {
            device_id,
            udp_port: 9000 + device_id as u16,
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
        self.state
            .apply(CnodeCommand::RegisterNode {
                node_id,
                addr: format!("127.0.0.1:{}", 8000 + node_id),
                failure_domain: FailureDomain(vec![("rack".to_string(), rack.to_string())]),
                devices: vec![dev],
                lease_until_ms: self.now_ms + 1_000_000,
            })
            .unwrap();
    }

    fn create_pool(
        &mut self,
        pool_id: PoolId,
        name: &str,
        pg_count: u64,
        default_protection: ProtectionSpec,
        allowed_protections: Vec<ProtectionSpec>,
        is_meta: bool,
    ) {
        self.state
            .apply(CnodeCommand::CreatePool {
                pool_id,
                name: name.to_string(),
                pg_count,
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "rack".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection,
                    allowed_protections,
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta,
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
        match &cmd {
            CnodeCommand::KvTxn { ops, .. } => {
                self.txn_op_counts.push(ops.len());
                if self.fail_next_kv_txn {
                    self.fail_next_kv_txn = false;
                    return Err(RepairError::Map(MapError::TxnFailed(
                        "injected claim CAS conflict".to_string(),
                    )));
                }
            }
            CnodeCommand::AcquireLease { .. } => {
                self.acquire_lease_calls += 1;
            }
            CnodeCommand::ReleaseLease { key, .. } => {
                self.release_lease_calls.push(key.clone());
            }
            _ => {}
        }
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

    fn kv_list_page(
        &self,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<KvListResp, RepairError> {
        *self.kv_list_page_calls.borrow_mut() += 1;
        let max = if limit == 0 {
            CLAIM_SCAN_PAGE_LIMIT as usize
        } else {
            limit as usize
        };
        let mut entries = Vec::new();
        let mut has_more = false;
        for (k, v) in self
            .state
            .kv
            .range::<str, _>((std::ops::Bound::Included(prefix), std::ops::Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(prefix))
        {
            if !cursor.is_empty() && k.as_str() <= cursor {
                continue;
            }
            if entries.len() >= max {
                has_more = true;
                break;
            }
            entries.push((k.clone(), v.clone()));
        }
        let next_cursor = if has_more {
            entries.last().map(|(k, _)| k.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        Ok(KvListResp {
            entries,
            has_more,
            next_cursor,
        })
    }

    fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, RepairError> {
        let mut rec = self.state.leases.get(key).cloned();
        if *self.force_wrong_owner_on_lease_get.borrow() {
            *self.force_wrong_owner_on_lease_get.borrow_mut() = false;
            if let Some(ref mut l) = rec {
                l.owner = Some(999);
            }
        }
        Ok(rec)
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
struct SimStore {
    devices: BTreeMap<(PoolId, DeviceId), BTreeMap<u128, ((u64, u32), u8, Vec<u8>)>>,
    range_reads: RefCell<Vec<(DeviceId, u128, u64, u32)>>,
    full_reads: RefCell<Vec<(DeviceId, u128)>>,
    list_pg_filters: RefCell<Vec<(PoolId, DeviceId, PgId, Option<u8>)>>,
    fail_payload_range_on: BTreeSet<(DeviceId, u128)>,
    fail_full_read_on: BTreeSet<(DeviceId, u128)>,
    transient_err_full_on: BTreeSet<(DeviceId, u128)>,
    transient_err_ver_on: BTreeSet<(DeviceId, u128)>,
    transient_err_range_on: BTreeSet<(DeviceId, u128)>,
    put_ver_calls: usize,
    sleep_per_read_ms: u64,
}

impl SimStore {
    fn put_raw(&mut self, pool_id: PoolId, dev: DeviceId, cid: u128, ver: (u64, u32), enc: u8, data: Vec<u8>) {
        self.devices
            .entry((pool_id, dev))
            .or_default()
            .insert(cid, (ver, enc, data));
    }

    fn get_raw(&self, pool_id: PoolId, dev: DeviceId, cid: u128) -> Option<&((u64, u32), u8, Vec<u8>)> {
        self.devices.get(&(pool_id, dev)).and_then(|m| m.get(&cid))
    }

    fn remove(&mut self, pool_id: PoolId, dev: DeviceId, cid: u128) {
        if let Some(m) = self.devices.get_mut(&(pool_id, dev)) {
            m.remove(&cid);
        }
    }
}

impl RepairStore for SimStore {
    fn list_pg_chunks_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        pg_id: PgId,
        pg_count: u64,
        encoding_filter: Option<u8>,
    ) -> Result<Vec<(u128, u8)>, RepairError> {
        self.list_pg_filters
            .borrow_mut()
            .push((pool_id, device_id, pg_id, encoding_filter));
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
        chunk_id: u128,
    ) -> Result<Option<Vec<u8>>, RepairError> {
        if self.sleep_per_read_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(self.sleep_per_read_ms));
        }
        self.full_reads.borrow_mut().push((device_id, chunk_id));
        if self.transient_err_full_on.contains(&(device_id, chunk_id)) {
            return Err(RepairError::Execution(format!(
                "injected transient RPC timeout on device {device_id} chunk {chunk_id}"
            )));
        }
        if self.fail_full_read_on.contains(&(device_id, chunk_id)) {
            return Ok(None);
        }
        Ok(self
            .devices
            .get(&(pool_id, device_id))
            .and_then(|m| m.get(&chunk_id))
            .map(|(_, _, b)| b.clone()))
    }

    fn get_versioned_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: u128,
    ) -> Result<Option<((u64, u32), Vec<u8>)>, RepairError> {
        if self.sleep_per_read_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(self.sleep_per_read_ms));
        }
        self.full_reads.borrow_mut().push((device_id, chunk_id));
        if self.transient_err_ver_on.contains(&(device_id, chunk_id)) {
            return Err(RepairError::Execution(format!(
                "injected transient versioned RPC timeout on device {device_id} chunk {chunk_id}"
            )));
        }
        Ok(self
            .devices
            .get(&(pool_id, device_id))
            .and_then(|m| m.get(&chunk_id))
            .map(|&(ver, _, ref b)| (ver, b.clone())))
    }

    fn get_range_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: u128,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, RepairError> {
        if self.sleep_per_read_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(self.sleep_per_read_ms));
        }
        self.range_reads
            .borrow_mut()
            .push((device_id, chunk_id, offset, len));
        if self.transient_err_range_on.contains(&(device_id, chunk_id)) {
            return Err(RepairError::Execution(format!(
                "injected transient range RPC timeout on device {device_id} chunk {chunk_id}"
            )));
        }
        if offset >= MZEC_HEADER_LEN as u64
            && self.fail_payload_range_on.contains(&(device_id, chunk_id))
        {
            return Ok(None);
        }
        let Some(full) = self
            .devices
            .get(&(pool_id, device_id))
            .and_then(|m| m.get(&chunk_id))
            .map(|(_, _, b)| b)
        else {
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
        chunk_id: u128,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), RepairError> {
        self.put_raw(pool_id, device_id, chunk_id, (0, 0), encoding_id, data.to_vec());
        Ok(())
    }

    fn put_versioned_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: u128,
        ver_epoch: u64,
        ver_seq: u32,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), RepairError> {
        self.put_ver_calls += 1;
        self.put_raw(
            pool_id,
            device_id,
            chunk_id,
            (ver_epoch, ver_seq),
            encoding_id,
            data.to_vec(),
        );
        Ok(())
    }

    fn verify_chunk(&self, pool_id: PoolId, device_id: DeviceId, chunk_id: u128, expected: &[u8]) -> bool {
        self.get_raw(pool_id, device_id, chunk_id)
            .map(|(_, _, b)| b.as_slice() == expected)
            .unwrap_or(false)
    }
}

fn pg_target(pool_id: PoolId, pg_id: PgId, failed: Vec<DeviceId>, protection: ProtectionSpec) -> RepairTarget {
    RepairTarget::Pg {
        pool_id,
        pg_id,
        failed_devices: failed,
        protection,
    }
}

#[test]
fn priority_index_orders_claims_without_full_table_scan() {
    let mut coord = SimCoord::new(100);
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec = ProtectionSpec::Ec {
        k: 8,
        m: 2,
        stripe_unit: 4096,
    };

    enqueue_or_escalate_job(&mut coord, "rep-high".into(), pg_target(1, 0, vec![1], rep), 2, 3333, false, 100).unwrap();
    enqueue_or_escalate_job(&mut coord, "rep-crit".into(), pg_target(1, 1, vec![1, 2], rep), 1, 6666, false, 110).unwrap();
    enqueue_or_escalate_job(&mut coord, "ec-high".into(), pg_target(2, 2, vec![3], ec), 9, 1000, false, 120).unwrap();

    // Dynamic escalation pushes ec-high from HIGH -> CRITICAL ahead of rep-crit.
    enqueue_or_escalate_job(&mut coord, "ec-high".into(), pg_target(2, 2, vec![4], ec), 8, 2000, false, 130).unwrap();

    let listed = list_jobs_by_priority(&coord).unwrap();
    let ids: Vec<_> = listed.iter().map(|(j, _)| j.job_id.as_str()).collect();
    assert_eq!(ids, vec!["ec-high", "rep-crit", "rep-high"]);

    *coord.kv_list_page_calls.borrow_mut() = 0;
    let c1 = claim_next_job(&mut coord, 1, 200, 5_000, None, true).unwrap().unwrap();
    assert_eq!(c1.job_id, "ec-high");
    assert_eq!(*coord.kv_list_page_calls.borrow(), 1);

    let c2 = claim_next_job(&mut coord, 2, 200, 5_000, None, true).unwrap().unwrap();
    assert_eq!(c2.job_id, "rep-crit");

    // Replicate-only worker still claims rep-high when EC jobs are skipped.
    let c3 = claim_next_job(&mut coord, 3, 200, 5_000, None, false).unwrap().unwrap();
    assert_eq!(c3.job_id, "rep-high");
    assert!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().is_empty());
}

#[test]
fn batched_enqueue_and_chunked_gc_cap_at_32_jobs_per_txn() {
    let mut coord = SimCoord::new(100);
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let total = MAX_JOBS_PER_TXN * 2 + 7;
    assert_eq!(MAX_JOBS_PER_TXN, 32);
    assert_eq!(GC_TXN_BATCH_SIZE, 32);

    let items: Vec<_> = (0..total)
        .map(|i| rnode::queue::PendingJobEnqueue {
            job_id: format!("job-{i:04}"),
            target: pg_target(1, i as u64, vec![1], rep),
            surviving_shards: 2,
            domain_risk_bps: 3333,
            is_meta_pool: false,
        })
        .collect();
    enqueue_or_escalate_batch(&mut coord, items, 100).unwrap();
    assert_eq!(coord.txn_op_counts.len(), 3);
    assert_eq!(coord.txn_op_counts, vec![64, 64, 14]);

    for _ in 0..total {
        let j = claim_next_job(&mut coord, 1, 200, 5_000, None, true).unwrap().unwrap();
        complete_job(&mut coord, &j.job_id, j.lease_epoch, 1).unwrap();
    }
    coord.txn_op_counts.clear();
    let deleted = gc_completed_jobs(&mut coord, 10, 500).unwrap();
    assert_eq!(deleted, total);
    assert_eq!(coord.txn_op_counts.len(), 3);
    assert!(coord.txn_op_counts.iter().all(|&n| n <= MAX_JOBS_PER_TXN * 2));
    assert!(coord.kv_list(JOB_KEY_PREFIX).unwrap().is_empty());
}

#[test]
fn claim_releases_lease_on_cas_failure_and_wrong_owner_and_fences_zombie() {
    let mut coord = SimCoord::new(100);
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    enqueue_or_escalate_job(&mut coord, "j1".into(), pg_target(1, 0, vec![1], rep), 2, 3333, false, 100).unwrap();

    // 1. CAS conflict releases lease immediately.
    coord.fail_next_kv_txn = true;
    assert!(claim_next_job(&mut coord, 1, 100, 5_000, None, true).unwrap().is_none());
    assert_eq!(coord.release_lease_calls, vec![job_lease_key("j1")]);

    // 2. Seeing wrong owner on lease_get also issues ReleaseLease.
    coord.release_lease_calls.clear();
    *coord.force_wrong_owner_on_lease_get.borrow_mut() = true;
    assert!(claim_next_job(&mut coord, 1, 100, 5_000, None, true).unwrap().is_none());
    assert_eq!(coord.release_lease_calls, vec![job_lease_key("j1")]);

    // 3. Worker 1 claims, stalls past TTL, worker 2 takes over, zombie worker 1 is fenced.
    let w1 = claim_next_job(&mut coord, 1, 100, 500, None, true).unwrap().unwrap();
    let w2 = claim_next_job(&mut coord, 2, 700, 500, None, true).unwrap().unwrap();
    assert_eq!(w1.job_id, w2.job_id);
    assert!(w2.lease_epoch > w1.lease_epoch);
    assert!(complete_job(&mut coord, &w1.job_id, w1.lease_epoch, 1).is_err());
    let done = complete_job(&mut coord, &w2.job_id, w2.lease_epoch, 1).unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
}

#[test]
fn versioned_replicate_repair_picks_max_version_and_fails_closed_on_divergence() {
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut coord = SimCoord::new(100);
    for i in 1..=3 {
        coord.add_node(i, i, &format!("r{i}"));
    }
    coord.create_pool(1, "data", 16, rep, vec![rep], false);
    let mut store = SimStore::default();

    let cid = 0xAA01u128;
    let pg = chunk_pg(cid, 16);
    // Device 1 has older version (1, 0), device 2 has newer (2, 3), device 3 is missing.
    store.put_raw(1, 1, cid, (1, 0), 0, b"stale-v1".to_vec());
    store.put_raw(1, 2, cid, (2, 3), 0, b"fresh-v2-payload".to_vec());

    enqueue_or_escalate_job(
        &mut coord,
        "rep-ver".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: cid,
            pg_id: pg,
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
    let done = worker.tick(100, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 2); // stale dev 1 + missing dev 3
    assert!(store.put_ver_calls >= 2);
    for d in [1, 2, 3] {
        let &(ver, enc, ref bytes) = store.get_raw(1, d, cid).unwrap();
        assert_eq!(ver, (2, 3));
        assert_eq!(enc, 0);
        assert_eq!(bytes, b"fresh-v2-payload");
    }

    // Equal-version byte divergence MUST fail closed as Unrecoverable without overwriting.
    let div_cid = 0xAA02u128;
    let div_pg = chunk_pg(div_cid, 16);
    store.put_raw(1, 1, div_cid, (5, 1), 0, b"branch-A".to_vec());
    store.put_raw(1, 2, div_cid, (5, 1), 0, b"branch-B".to_vec());
    enqueue_or_escalate_job(
        &mut coord,
        "rep-div".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: div_cid,
            pg_id: div_pg,
            bad_devices: vec![3],
            protection: rep,
        },
        2,
        3333,
        false,
        110,
    )
    .unwrap();

    let marked = worker.tick(110, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(marked.status, RepairStatus::Unrecoverable);
    assert!(marked.last_error.as_deref().unwrap_or("").contains("divergence"));
    assert!(store.get_raw(1, 3, div_cid).is_none());
}

#[test]
fn lease_renewer_fires_during_chunk_and_pg_repairs() {
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut coord = SimCoord::new(100);
    for i in 1..=3 {
        coord.add_node(i, i, &format!("r{i}"));
    }
    coord.create_pool(1, "data", 4, rep, vec![rep], false);
    let mut store = SimStore {
        sleep_per_read_ms: 15,
        ..SimStore::default()
    };

    let cid = 0xBB01u128;
    let pg = chunk_pg(cid, 4);
    store.put_raw(1, 1, cid, (1, 1), 0, b"payload".to_vec());
    store.put_raw(1, 2, cid, (1, 1), 0, b"payload".to_vec());

    enqueue_or_escalate_job(
        &mut coord,
        "chunk-renew".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: cid,
            pg_id: pg,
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
    let done = worker.tick(100, 60, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    // 1 initial claim AcquireLease + at least 1 renewal AcquireLease inside chunk repair.
    assert!(
        coord.acquire_lease_calls >= 2,
        "expected renewal during chunk repair, got {}",
        coord.acquire_lease_calls
    );
}

#[test]
fn scanner_checks_all_encodings_circuit_breaker_and_pg_count_guard() {
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(100);
    for i in 1..=10 {
        coord.add_node(i, i, &format!("r{i}"));
    }
    coord.create_pool(1, "meta-mixed", 16, rep, vec![rep, ec], true);

    // Mark 1/10 (10%) device Out -> within default 15% circuit breaker.
    coord
        .state
        .apply(CnodeCommand::SetDeviceState {
            node_id: 1,
            device_id: 1,
            state: DeviceState::Out,
        })
        .unwrap();

    let jobs = scan_cluster_map_for_degraded_pgs(&mut coord, 100).unwrap();
    assert!(!jobs.is_empty());
    assert!(jobs.iter().all(|j| j.is_meta_pool));
    assert!(jobs.iter().any(|j| matches!(j.target.protection(), ProtectionSpec::Replicate { .. })));
    assert!(jobs.iter().any(|j| matches!(j.target.protection(), ProtectionSpec::Ec { .. })));

    // Mark 2/10 (20%) devices Out -> exceeds 15% default circuit breaker.
    coord
        .state
        .apply(CnodeCommand::SetDeviceState {
            node_id: 2,
            device_id: 2,
            state: DeviceState::Out,
        })
        .unwrap();
    let err = scan_cluster_map_for_degraded_pgs(&mut coord, 200).unwrap_err();
    assert!(matches!(
        err,
        RepairError::CircuitBreakerOpen {
            out_devices: 2,
            total_devices: 10,
            ..
        }
    ));
    // NaN / negative max_out_fraction must fail closed.
    assert!(matches!(
        scan_cluster_map_for_degraded_pgs_with_limit(&mut coord, 200, f64::NAN),
        Err(RepairError::CircuitBreakerOpen { .. })
    ));
    assert!(matches!(
        scan_cluster_map_for_degraded_pgs_with_limit(&mut coord, 200, -0.1),
        Err(RepairError::CircuitBreakerOpen { .. })
    ));
    // Raising max_out_fraction to 0.25 allows the scan to proceed.
    assert!(scan_cluster_map_for_degraded_pgs_with_limit(&mut coord, 200, 0.25).is_ok());

    // Invalid pg_count (> MAX_POOL_PG_COUNT or non-power-of-two) is rejected.
    coord.state.map.pools.get_mut(&1).unwrap().pg_count = MAX_POOL_PG_COUNT * 2;
    assert!(scan_cluster_map_for_degraded_pgs_with_limit(&mut coord, 300, 1.0).is_err());
    coord.state.map.pools.get_mut(&1).unwrap().pg_count = 12;
    assert!(scan_cluster_map_for_degraded_pgs_with_limit(&mut coord, 300, 1.0).is_err());
}

#[test]
fn mixed_encoding_pool_filters_by_encoding_id_and_repairs_ec_and_ulrc() {
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec52 = ProtectionSpec::Ec {
        k: 5,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc = ProtectionSpec::UniformLrc {
        k: 6,
        l: 2,
        g: 2,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(100);
    for i in 1..=10 {
        coord.add_node(i, i, &format!("r{i}"));
    }
    coord.create_pool(1, "mixed", 16, rep, vec![rep, ec52, ulrc], false);
    let mut store = SimStore::default();

    // Put an EC(5,2) chunk (enc=1) with 2 missing shards.
    let ec_cid = 0xCC01u128;
    let ec_pg = chunk_pg(ec_cid, 16);
    let ec_payload: Vec<u8> = (0..10_000usize).map(|i| (i * 19 + 7) as u8).collect();
    let rs = RsCodec::new(5, 2).unwrap();
    let ec_shards = encode_stripe(&rs, &ec_payload).unwrap();
    let ec_ranked = rank_drives(coord.get_map(), 1, ec_pg).unwrap();
    for (idx, shard) in ec_shards.iter().enumerate() {
        if idx != 0 && idx != 4 {
            store.put_raw(1, ec_ranked[idx].device_id, ec_cid, (1, 0), 1, shard.clone());
        }
    }

    // Put a ULRC(6,2,2) chunk (enc=2) in the same PG with 1 missing data shard.
    let ulrc_cid = (0u128..1000).find(|&c| chunk_pg(c, 16) == ec_pg && c != ec_cid).unwrap();
    let ulrc_payload: Vec<u8> = (0..(6 * 300_000usize)).map(|i| ((i * 13 + 3) & 0xFF) as u8).collect();
    let ulrc_codec = UniformCauchyLrcCodec::new(6, 2, 2).unwrap();
    let ulrc_shards = encode_stripe(&ulrc_codec, &ulrc_payload).unwrap();
    let ulrc_helpers = ulrc_codec.local_helpers_for(0);
    let ulrc_helper_devs: BTreeSet<DeviceId> = ulrc_helpers
        .iter()
        .map(|&idx| ec_ranked[idx].device_id)
        .collect();
    for (idx, shard) in ulrc_shards.iter().enumerate() {
        if idx != 0 {
            store.put_raw(1, ec_ranked[idx].device_id, ulrc_cid, (1, 0), 2, shard.clone());
        }
    }

    enqueue_or_escalate_job(
        &mut coord,
        "ec-pg".into(),
        pg_target(1, ec_pg, vec![ec_ranked[0].device_id, ec_ranked[4].device_id], ec52),
        5,
        2857,
        false,
        100,
    )
    .unwrap();
    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-pg".into(),
        pg_target(1, ec_pg, vec![ec_ranked[0].device_id], ulrc),
        9,
        1000,
        false,
        110,
    )
    .unwrap();

    let mut worker = RepairWorker::new(1).with_pool(1).with_ec(true);
    let ec_done = worker.tick(100, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(ec_done.job_id, "ec-pg");
    assert_eq!(ec_done.status, RepairStatus::Completed);
    assert_eq!(ec_done.repaired_chunks, 2);
    assert_eq!(
        store.get_raw(1, ec_ranked[0].device_id, ec_cid).unwrap().2,
        ec_shards[0]
    );
    assert!(store
        .list_pg_filters
        .borrow()
        .iter()
        .all(|&(_, _, pg, enc)| pg == ec_pg && enc == Some(1)));

    // ULRC repair reads payloads ONLY from local-group siblings via strip range reads.
    store.range_reads.borrow_mut().clear();
    store.full_reads.borrow_mut().clear();
    store.list_pg_filters.borrow_mut().clear();
    let ulrc_done = worker.tick(110, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(ulrc_done.job_id, "ulrc-pg");
    assert_eq!(ulrc_done.status, RepairStatus::Completed);
    assert_eq!(ulrc_done.repaired_chunks, 1);
    assert_eq!(
        store.get_raw(1, ec_ranked[0].device_id, ulrc_cid).unwrap().2,
        ulrc_shards[0]
    );
    assert!(store
        .list_pg_filters
        .borrow()
        .iter()
        .all(|&(_, _, pg, enc)| pg == ec_pg && enc == Some(2)));
    assert!(store.full_reads.borrow().is_empty());
    for &(dev, _, off, _) in store.range_reads.borrow().iter() {
        if off >= MZEC_HEADER_LEN as u64 {
            assert!(
                ulrc_helper_devs.contains(&dev),
                "ULRC local repair read payload from non-local device {dev}"
            );
        }
    }

    // Same-group double erasure falls back to global Cauchy RS and succeeds.
    store.remove(1, ec_ranked[0].device_id, ulrc_cid);
    store.remove(1, ec_ranked[1].device_id, ulrc_cid);
    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-global".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: ulrc_cid,
            pg_id: ec_pg,
            bad_devices: vec![ec_ranked[0].device_id, ec_ranked[1].device_id],
            protection: ulrc,
        },
        8,
        2000,
        false,
        120,
    )
    .unwrap();
    let g_done = worker.tick(120, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(g_done.status, RepairStatus::Completed);
    assert_eq!(g_done.repaired_chunks, 2);
    assert_eq!(store.get_raw(1, ec_ranked[0].device_id, ulrc_cid).unwrap().2, ulrc_shards[0]);
    assert_eq!(store.get_raw(1, ec_ranked[1].device_id, ulrc_cid).unwrap().2, ulrc_shards[1]);

    // EC(5,2) with only 4 surviving shards transitions to terminal Unrecoverable.
    for idx in [0, 1, 2] {
        store.remove(1, ec_ranked[idx].device_id, ec_cid);
    }
    enqueue_or_escalate_job(
        &mut coord,
        "ec-lost".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: ec_cid,
            pg_id: ec_pg,
            bad_devices: vec![
                ec_ranked[0].device_id,
                ec_ranked[1].device_id,
                ec_ranked[2].device_id,
            ],
            protection: ec52,
        },
        5, // Claimed recoverable at enqueue; worker discovers only 4/5 shards remain.
        5000,
        false,
        130,
    )
    .unwrap();
    let unrec = worker.tick(130, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(unrec.status, RepairStatus::Unrecoverable);
    let saved = rnode::decode_repair_job(&coord.kv_get(&job_key("ec-lost")).unwrap().unwrap().value).unwrap();
    assert_eq!(saved.status, RepairStatus::Unrecoverable);
    assert!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().is_empty());
}

#[test]
fn in_progress_job_reclaimed_after_expire_leases_clears_owner() {
    let mut coord = SimCoord::new(100);
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    enqueue_or_escalate_job(
        &mut coord,
        "expired-owner-none".into(),
        pg_target(1, 0, vec![1], rep),
        2,
        3333,
        false,
        100,
    )
    .unwrap();

    let w1 = claim_next_job(&mut coord, 1, 100, 500, None, true)
        .unwrap()
        .unwrap();
    assert_eq!(w1.assigned_worker, Some(1));

    // Simulate cnode sweeping expired leases (removes expired lease record).
    coord
        .state
        .apply(CnodeCommand::ExpireLeases {
            now_ms: 700,
            down_out_grace_ms: 0,
        })
        .unwrap();
    assert!(coord
        .lease_get(&job_lease_key("expired-owner-none"))
        .unwrap()
        .is_none());

    // Worker 2 must still discover and reclaim the orphaned InProgress job.
    let w2 = claim_next_job(&mut coord, 2, 700, 500, None, true)
        .unwrap()
        .unwrap();
    assert_eq!(w2.job_id, w1.job_id);
    assert_eq!(w2.assigned_worker, Some(2));
    assert!(w2.lease_epoch > w1.lease_epoch);
    let done = complete_job(&mut coord, &w2.job_id, w2.lease_epoch, 1).unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
}

#[test]
fn ulrc_unreadable_local_helper_falls_back_to_global_and_too_few_marks_unrecoverable() {
    let ulrc = ProtectionSpec::UniformLrc {
        k: 6,
        l: 2,
        g: 2,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(100);
    for i in 1..=10 {
        coord.add_node(i, i, &format!("r{i}"));
    }
    coord.create_pool(1, "ulrc", 16, ulrc, vec![ulrc], false);
    let mut store = SimStore::default();

    let cid = 0xDD01u128;
    let pg = chunk_pg(cid, 16);
    let payload: Vec<u8> = (0..24_576usize).map(|i| ((i * 11 + 3) & 0xFF) as u8).collect();
    let codec = UniformCauchyLrcCodec::new(6, 2, 2).unwrap();
    let shards = encode_stripe(&codec, &payload).unwrap();
    let ranked = rank_drives(coord.get_map(), 1, pg).unwrap();
    for (idx, shard) in shards.iter().enumerate() {
        if idx != 0 {
            store.put_raw(1, ranked[idx].device_id, cid, (1, 0), 0, shard.clone());
        }
    }

    // Fail payload strip reads on one local helper (header probe still succeeds).
    let local_helpers = codec.local_helpers_for(0);
    let bad_local_dev = ranked[local_helpers[0]].device_id;
    store.fail_payload_range_on.insert((bad_local_dev, cid));

    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-fallback".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: cid,
            pg_id: pg,
            bad_devices: vec![ranked[0].device_id],
            protection: ulrc,
        },
        9,
        1000,
        false,
        100,
    )
    .unwrap();

    let mut worker = RepairWorker::new(1).with_pool(1).with_ec(true);
    let done = worker.tick(100, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);
    assert_eq!(store.get_raw(1, ranked[0].device_id, cid).unwrap().2, shards[0]);

    // Now make 5 global shards unreadable on full read so < k=6 remain: must mark Unrecoverable.
    store.remove(1, ranked[0].device_id, cid);
    store.fail_payload_range_on.clear();
    for &idx in &local_helpers {
        store.fail_payload_range_on.insert((ranked[idx].device_id, cid));
    }
    for idx in 1..=5 {
        store.fail_full_read_on.insert((ranked[idx].device_id, cid));
    }
    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-unrec-helpers".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: cid,
            pg_id: pg,
            bad_devices: vec![ranked[0].device_id],
            protection: ulrc,
        },
        9,
        1000,
        false,
        110,
    )
    .unwrap();
    let unrec = worker.tick(110, 10_000, &mut coord, &mut store).unwrap().unwrap();
    assert_eq!(unrec.status, RepairStatus::Unrecoverable);
}

#[test]
fn transient_rpc_errors_requeue_ec_ulrc_and_replicate_without_marking_unrecoverable() {
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc = ProtectionSpec::UniformLrc {
        k: 6,
        l: 2,
        g: 2,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(100);
    for i in 1..=10 {
        coord.add_node(i, i, &format!("r{i}"));
    }
    coord.create_pool(1, "mixed", 16, rep, vec![rep, ec, ulrc], false);
    let mut store = SimStore::default();
    let mut worker = RepairWorker::new(1).with_pool(1).with_ec(true);

    // 1. Replicate: transient RPC error on one peer must requeue (never overwrite or mark Unrecoverable).
    let rep_cid = 0xE101u128;
    let rep_pg = chunk_pg(rep_cid, 16);
    let rep_ranked = rank_drives(coord.get_map(), 1, rep_pg).unwrap();
    store.put_raw(1, rep_ranked[0].device_id, rep_cid, (1, 0), 0, b"v1".to_vec());
    store.transient_err_ver_on.insert((rep_ranked[1].device_id, rep_cid));
    enqueue_or_escalate_job(
        &mut coord,
        "rep-transient".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: rep_cid,
            pg_id: rep_pg,
            bad_devices: vec![rep_ranked[2].device_id],
            protection: rep,
        },
        2,
        3333,
        false,
        100,
    )
    .unwrap();
    let err = worker.tick(100, 10_000, &mut coord, &mut store).unwrap_err();
    assert!(matches!(err, RepairError::Execution(_)));
    let saved = rnode::decode_repair_job(&coord.kv_get(&job_key("rep-transient")).unwrap().unwrap().value).unwrap();
    assert_eq!(saved.status, RepairStatus::Pending);
    assert!(store.get_raw(1, rep_ranked[2].device_id, rep_cid).is_none());
    // Clear job so next test claims cleanly.
    let j = claim_next_job(&mut coord, 1, 110, 10_000, None, true).unwrap().unwrap();
    complete_job(&mut coord, &j.job_id, j.lease_epoch, 0).unwrap();

    // 2. EC: only 3/4 readable shards + 1 peer returning transient error -> requeue, NOT Unrecoverable.
    let ec_cid = 0xE202u128;
    let ec_pg = chunk_pg(ec_cid, 16);
    let ec_ranked = rank_drives(coord.get_map(), 1, ec_pg).unwrap();
    let rs = RsCodec::new(4, 2).unwrap();
    let ec_shards = encode_stripe(&rs, &vec![0xAB; 8192]).unwrap();
    for idx in 0..3 {
        store.put_raw(1, ec_ranked[idx].device_id, ec_cid, (1, 0), 1, ec_shards[idx].clone());
    }
    store.transient_err_full_on.insert((ec_ranked[3].device_id, ec_cid));
    enqueue_or_escalate_job(
        &mut coord,
        "ec-transient".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: ec_cid,
            pg_id: ec_pg,
            bad_devices: vec![ec_ranked[4].device_id, ec_ranked[5].device_id],
            protection: ec,
        },
        4,
        1666,
        false,
        120,
    )
    .unwrap();
    let err = worker.tick(120, 10_000, &mut coord, &mut store).unwrap_err();
    assert!(matches!(err, RepairError::Execution(_)));
    let saved = rnode::decode_repair_job(&coord.kv_get(&job_key("ec-transient")).unwrap().unwrap().value).unwrap();
    assert_eq!(saved.status, RepairStatus::Pending);
    let j = claim_next_job(&mut coord, 1, 130, 10_000, None, true).unwrap().unwrap();
    complete_job(&mut coord, &j.job_id, j.lease_epoch, 0).unwrap();

    // 3. ULRC: only 5/6 readable headers + 1 peer returning transient error -> requeue, NOT Unrecoverable.
    let ulrc_cid = 0xE303u128;
    let ulrc_pg = chunk_pg(ulrc_cid, 16);
    let ulrc_ranked = rank_drives(coord.get_map(), 1, ulrc_pg).unwrap();
    let ulrc_codec = UniformCauchyLrcCodec::new(6, 2, 2).unwrap();
    let ulrc_shards = encode_stripe(&ulrc_codec, &vec![0xCD; 6 * 4096]).unwrap();
    for idx in 0..5 {
        store.put_raw(1, ulrc_ranked[idx].device_id, ulrc_cid, (1, 0), 2, ulrc_shards[idx].clone());
    }
    store.transient_err_range_on.insert((ulrc_ranked[5].device_id, ulrc_cid));
    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-transient".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: ulrc_cid,
            pg_id: ulrc_pg,
            bad_devices: vec![ulrc_ranked[6].device_id],
            protection: ulrc,
        },
        6,
        1000,
        false,
        140,
    )
    .unwrap();
    let err = worker.tick(140, 10_000, &mut coord, &mut store).unwrap_err();
    assert!(matches!(err, RepairError::Execution(_)));
    let saved = rnode::decode_repair_job(&coord.kv_get(&job_key("ulrc-transient")).unwrap().unwrap().value).unwrap();
    assert_eq!(saved.status, RepairStatus::Pending);
    assert!(coord.lease_get(&job_lease_key("ulrc-transient")).unwrap().is_none());
}

#[test]
fn ulrc_rejects_oversized_orig_len_header_without_oom() {
    let ulrc = ProtectionSpec::UniformLrc {
        k: 6,
        l: 2,
        g: 2,
        stripe_unit: 4096,
    };
    let mut coord = SimCoord::new(100);
    for i in 1..=10 {
        coord.add_node(i, i, &format!("r{i}"));
    }
    coord.create_pool(1, "ulrc", 16, ulrc, vec![ulrc], false);
    let mut store = SimStore::default();

    let cid = 0xF001u128;
    let pg = chunk_pg(cid, 16);
    let ranked = rank_drives(coord.get_map(), 1, pg).unwrap();
    // Place 9 valid-magic MZEC headers claiming orig_len = u64::MAX / 2, missing shard 0.
    for idx in 1..10 {
        let hdr = morze_ec::ShardHeader {
            version: morze_ec::MZEC_VERSION,
            shard_idx: idx as u8,
            k: 6,
            m: 4,
            orig_len: u64::MAX / 2,
        };
        store.put_raw(1, ranked[idx].device_id, cid, (1, 0), 0, hdr.to_bytes().to_vec());
    }

    enqueue_or_escalate_job(
        &mut coord,
        "ulrc-huge-orig-len".into(),
        RepairTarget::Chunk {
            pool_id: 1,
            chunk_id: cid,
            pg_id: pg,
            bad_devices: vec![ranked[0].device_id],
            protection: ulrc,
        },
        9,
        1000,
        false,
        100,
    )
    .unwrap();

    let mut worker = RepairWorker::new(1).with_pool(1).with_ec(true);
    let err = worker.tick(100, 10_000, &mut coord, &mut store).unwrap_err();
    assert!(
        matches!(err, RepairError::Execution(ref msg) if msg.contains("MAX_REPAIR_SHARD_BYTES")),
        "expected bounded shard error, got {err:?}"
    );
    let saved = rnode::decode_repair_job(&coord.kv_get(&job_key("ulrc-huge-orig-len")).unwrap().unwrap().value).unwrap();
    assert_eq!(saved.status, RepairStatus::Pending);
}
