use super::*;
use cnode::{CnodeState, PoolId, ProtectionSpec};

struct RecordingCoord {
    state: CnodeState,
    txn_op_counts: Vec<usize>,
    fail_next_kv_txn: bool,
    release_lease_calls: Vec<(String, u64)>,
    kv_list_calls: std::cell::Cell<usize>,
    kv_list_page_calls: std::cell::Cell<usize>,
    lease_get_errors_remaining: std::cell::Cell<usize>,
    force_lease_get_none: std::cell::Cell<bool>,
}

impl RecordingCoord {
    fn new() -> Self {
        Self {
            state: CnodeState::new(1),
            txn_op_counts: Vec::new(),
            fail_next_kv_txn: false,
            release_lease_calls: Vec::new(),
            kv_list_calls: std::cell::Cell::new(0),
            kv_list_page_calls: std::cell::Cell::new(0),
            lease_get_errors_remaining: std::cell::Cell::new(0),
            force_lease_get_none: std::cell::Cell::new(false),
        }
    }
}

impl RepairCoord for RecordingCoord {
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
                        "injected CAS conflict".to_string(),
                    )));
                }
            }
            CnodeCommand::ReleaseLease {
                key, lease_epoch, ..
            } => {
                self.release_lease_calls.push((key.clone(), *lease_epoch));
            }
            _ => {}
        }
        Ok(self.state.apply(cmd)?)
    }

    fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, RepairError> {
        Ok(self.state.kv.get(key).cloned())
    }

    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, RepairError> {
        self.kv_list_calls
            .set(self.kv_list_calls.get().saturating_add(1));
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
        self.kv_list_page_calls
            .set(self.kv_list_page_calls.get().saturating_add(1));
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
        let rem = self.lease_get_errors_remaining.get();
        if rem > 0 {
            self.lease_get_errors_remaining.set(rem - 1);
            return Err(RepairError::Execution("injected lease_get error".into()));
        }
        if self.force_lease_get_none.get() {
            self.force_lease_get_none.set(false);
            return Ok(None);
        }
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

fn make_pg_target(pool_id: PoolId, pg_id: u64, protection: ProtectionSpec) -> RepairTarget {
    RepairTarget::Pg {
        pool_id,
        pg_id,
        failed_devices: vec![3],
        protection,
    }
}

#[test]
fn prio_key_roundtrips_and_orders_ascending() {
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let k_crit = prio_key(
        compute_priority(&rep, 1, 0, false, 10)
            .unwrap()
            .inv_prio_bucket(),
        "j-crit",
    );
    let k_high = prio_key(
        compute_priority(&rep, 2, 0, false, 10)
            .unwrap()
            .inv_prio_bucket(),
        "j-high",
    );
    assert!(k_crit < k_high);
    let (_, id) = parse_prio_key(&k_crit).unwrap();
    assert_eq!(id, "j-crit");
    assert!(parse_prio_key("rnode/prio/12/bad").is_none());
    assert!(parse_prio_key("rnode/jobs/x").is_none());
}

#[test]
fn gc_completed_jobs_batches_at_most_32_jobs_and_clears_prio() {
    let mut coord = RecordingCoord::new();
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let total = GC_TXN_BATCH_SIZE * 2 + 5;
    assert_eq!(GC_TXN_BATCH_SIZE, 32);

    for i in 0..total {
        let id = format!("done-{i:04}");
        let job = enqueue_or_escalate_job(
            &mut coord,
            id.clone(),
            make_pg_target(1, i as u64, rep),
            2,
            3333,
            false,
            10,
        )
        .unwrap();
        let claimed = claim_next_job(&mut coord, 1, 20, 5_000, None, true)
            .unwrap()
            .unwrap();
        assert_eq!(claimed.job_id, job.job_id);
        complete_job(&mut coord, &id, claimed.lease_epoch, 1).unwrap();
    }
    assert!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().is_empty());

    coord.txn_op_counts.clear();
    coord.kv_list_calls.set(0);
    coord.kv_list_page_calls.set(0);
    let deleted = gc_completed_jobs(&mut coord, 100, 1_000).unwrap();
    assert_eq!(deleted, total);
    assert_eq!(coord.kv_list_calls.get(), 0, "GC must paginate via kv_list_page");
    assert!(
        coord.kv_list_page_calls.get() >= 2,
        "expected paginated GC across multiple pages, got {}",
        coord.kv_list_page_calls.get()
    );
    assert_eq!(coord.txn_op_counts.len(), 3);
    assert!(coord.txn_op_counts.iter().all(|&n| n <= GC_TXN_BATCH_SIZE * 2));
    assert!(coord.kv_list(JOB_KEY_PREFIX).unwrap().is_empty());
    assert!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().is_empty());
}

#[test]
fn gc_terminal_jobs_respects_unrecoverable_retention_ttl() {
    let mut coord = RecordingCoord::new();
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let now = DEFAULT_UNRECOVERABLE_RETENTION_MS + 10_000;

    // Old unrecoverable job (age > retention) -> deleted.
    enqueue_or_escalate_job(
        &mut coord,
        "unrec-old".to_string(),
        make_pg_target(1, 0, rep),
        0,
        3333,
        false,
        1_000,
    )
    .unwrap();
    // Recent unrecoverable job (age < retention) -> kept.
    enqueue_or_escalate_job(
        &mut coord,
        "unrec-recent".to_string(),
        make_pg_target(1, 1, rep),
        0,
        3333,
        false,
        now - 1_000,
    )
    .unwrap();
    // Expired completed job -> deleted.
    enqueue_or_escalate_job(
        &mut coord,
        "done-old".to_string(),
        make_pg_target(1, 2, rep),
        2,
        3333,
        false,
        now - 5_000,
    )
    .unwrap();
    let c = claim_next_job(&mut coord, 1, now - 4_000, 5_000, None, true)
        .unwrap()
        .unwrap();
    complete_job(&mut coord, "done-old", c.lease_epoch, 1).unwrap();
    // Pending job -> kept.
    enqueue_or_escalate_job(
        &mut coord,
        "pending-old".to_string(),
        make_pg_target(1, 3, rep),
        2,
        3333,
        false,
        1_000,
    )
    .unwrap();

    let deleted = gc_completed_jobs(&mut coord, 1_000, now).unwrap();
    assert_eq!(deleted, 2);
    assert!(coord.kv_get(&job_key("unrec-old")).unwrap().is_none());
    assert!(coord.kv_get(&job_key("done-old")).unwrap().is_none());
    assert!(coord.kv_get(&job_key("unrec-recent")).unwrap().is_some());
    assert!(coord.kv_get(&job_key("pending-old")).unwrap().is_some());
}

#[test]
fn claim_next_job_cleans_up_lease_on_lease_get_error_and_never_sends_zero_epoch() {
    let mut coord = RecordingCoord::new();
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    enqueue_or_escalate_job(
        &mut coord,
        "job-lease-err".to_string(),
        make_pg_target(1, 0, rep),
        2,
        3333,
        false,
        10,
    )
    .unwrap();

    // 1. Transient lease_get error succeeds on retry -> releases with nonzero epoch.
    coord.lease_get_errors_remaining.set(1);
    let err = claim_next_job(&mut coord, 7, 100, 5_000, None, true).unwrap_err();
    assert!(err.to_string().contains("lease_get"));
    assert_eq!(coord.release_lease_calls.len(), 1);
    assert_eq!(coord.release_lease_calls[0].0, job_lease_key("job-lease-err"));
    assert!(coord.release_lease_calls[0].1 > 0);
    assert!(coord
        .lease_get(&job_lease_key("job-lease-err"))
        .unwrap()
        .is_none());

    // 2. Persistent lease_get error -> never calls ReleaseLease with epoch 0.
    coord.release_lease_calls.clear();
    coord.lease_get_errors_remaining.set(2);
    let err = claim_next_job(&mut coord, 7, 200, 5_000, None, true).unwrap_err();
    assert!(err.to_string().contains("lease_epoch unknown"));
    assert!(coord.release_lease_calls.is_empty());

    // 3. lease_get returning Ok(None) -> never calls ReleaseLease with epoch 0.
    coord.release_lease_calls.clear();
    coord.force_lease_get_none.set(true);
    assert!(claim_next_job(&mut coord, 7, 6_000, 5_000, None, true)
        .unwrap()
        .is_none());
    assert!(coord.release_lease_calls.is_empty());
}

#[test]
fn batched_enqueue_caps_jobs_per_txn_and_syncs_prio_index() {
    let mut coord = RecordingCoord::new();
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    let items: Vec<_> = (0..70)
        .map(|i| PendingJobEnqueue {
            job_id: format!("batch-{i:04}"),
            target: make_pg_target(1, i, rep),
            surviving_shards: if i == 65 { 1 } else { 2 },
            domain_risk_bps: 3333,
            is_meta_pool: false,
        })
        .collect();

    let jobs = enqueue_or_escalate_batch(&mut coord, items, 100).unwrap();
    assert_eq!(jobs.len(), 70);
    assert_eq!(coord.txn_op_counts, vec![64, 64, 12]);
    assert_eq!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().len(), 70);

    let claimed = claim_next_job(&mut coord, 1, 200, 5_000, None, true)
        .unwrap()
        .unwrap();
    assert_eq!(claimed.job_id, "batch-0065");
    assert_eq!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().len(), 69);

    requeue_job(&mut coord, "batch-0065", 1, claimed.lease_epoch, "retry".into()).unwrap();
    assert_eq!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().len(), 70);
}

#[test]
fn claim_next_job_releases_lease_on_cas_conflict() {
    let mut coord = RecordingCoord::new();
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    enqueue_or_escalate_job(
        &mut coord,
        "job-conflict".to_string(),
        make_pg_target(1, 0, rep),
        2,
        3333,
        false,
        10,
    )
    .unwrap();

    coord.fail_next_kv_txn = true;
    let claimed = claim_next_job(&mut coord, 7, 100, 5_000, None, true).unwrap();
    assert!(claimed.is_none());
    assert_eq!(
        coord.release_lease_calls,
        vec![(job_lease_key("job-conflict"), 1)]
    );
    assert!(coord
        .lease_get(&job_lease_key("job-conflict"))
        .unwrap()
        .is_none());
    assert_eq!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().len(), 1);
}

#[test]
fn escalation_replaces_old_prio_key_and_removes_on_unrecoverable() {
    let mut coord = RecordingCoord::new();
    let ec = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    enqueue_or_escalate_job(
        &mut coord,
        "ec-job".to_string(),
        make_pg_target(1, 1, ec),
        5,
        1666,
        false,
        100,
    )
    .unwrap();
    assert_eq!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().len(), 1);

    enqueue_or_escalate_job(
        &mut coord,
        "ec-job".to_string(),
        make_pg_target(1, 1, ec),
        4,
        3333,
        false,
        110,
    )
    .unwrap();
    let prios = coord.kv_list(PRIO_KEY_PREFIX).unwrap();
    assert_eq!(prios.len(), 1);
    let expected_bucket = compute_priority(&ec, 4, 3333, false, 100)
        .unwrap()
        .inv_prio_bucket();
    assert!(prios.contains_key(&prio_key(expected_bucket, "ec-job")));

    let unrec = enqueue_or_escalate_job(
        &mut coord,
        "ec-job".to_string(),
        make_pg_target(1, 1, ec),
        3,
        5000,
        false,
        120,
    )
    .unwrap();
    assert_eq!(unrec.status, RepairStatus::Unrecoverable);
    assert!(coord.kv_list(PRIO_KEY_PREFIX).unwrap().is_empty());
}
