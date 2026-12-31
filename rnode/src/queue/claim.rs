//! Priority-indexed job claiming, lease-fenced completion/quarantine, and
//! retryable requeue transitions.

use std::collections::{BTreeMap, BTreeSet};

use cnode::{CnodeCommand, KvCompare, KvOp, LeaseRecord, MapError, NodeId, PoolId, ProtectionSpec};

use super::{
    job_key, job_lease_key, job_prio_key, load_job, parse_prio_key, prio_key, RepairCoord,
    RepairError, CLAIM_SCAN_PAGE_LIMIT, JOB_KEY_PREFIX, JOB_LEASE_PREFIX,
    MAX_CLAIM_SCAN_CANDIDATES, PRIO_KEY_PREFIX,
};
use crate::codec::{decode_repair_job, encode_repair_job};
use crate::model::{RepairJob, RepairStatus};
use crate::priority::{compute_priority, RepairPriority};

fn release_job_lease<C: RepairCoord + ?Sized>(
    coord: &mut C,
    key: &str,
    owner: NodeId,
    lease_epoch: u64,
) {
    if lease_epoch == 0 {
        return;
    }
    let _ = coord.propose(CnodeCommand::ReleaseLease {
        key: key.to_string(),
        owner,
        lease_epoch,
    });
}

fn job_matches_worker(job: &RepairJob, pool_filter: Option<PoolId>, supports_ec: bool) -> bool {
    if let Some(pid) = pool_filter {
        if job.target.pool_id() != pid {
            return false;
        }
    }
    if !supports_ec
        && matches!(
            job.target.protection(),
            ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. }
        )
    {
        return false;
    }
    true
}

fn select_claim_candidates<C: RepairCoord + ?Sized>(
    coord: &C,
    leases: &BTreeMap<String, LeaseRecord>,
    now_ms: u64,
    pool_filter: Option<PoolId>,
    supports_ec: bool,
    max_candidates: usize,
) -> Result<Vec<(RepairJob, Option<String>)>, RepairError> {
    if max_candidates == 0 {
        return Ok(Vec::new());
    }

    let mut candidates: Vec<(RepairPriority, RepairJob, Option<String>)> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();

    // 1. Reclaim any InProgress jobs whose leases have expired (including leases
    // whose owner was already cleared by `cnode::ExpireLeases`).
    let mut expired_inspected = 0usize;
    for (lkey, lease) in leases {
        if candidates.len() >= max_candidates || expired_inspected >= max_candidates {
            break;
        }
        let Some(job_id) = lkey.strip_prefix(JOB_LEASE_PREFIX) else {
            continue;
        };
        if lease.lease_until_ms > now_ms {
            continue;
        }
        expired_inspected += 1;
        let Some((job, _)) = load_job(coord, job_id)? else {
            continue;
        };
        if job.status != RepairStatus::InProgress {
            continue;
        }
        if !job_matches_worker(&job, pool_filter, supports_ec) {
            continue;
        }
        let Ok(priority) = compute_priority(
            job.target.protection(),
            job.surviving_shards,
            job.domain_risk_bps,
            job.is_meta_pool,
            job.created_at_ms,
        ) else {
            continue;
        };
        let pkey = prio_key(priority.inv_prio_bucket(), &job.job_id);
        seen.insert(job.job_id.clone());
        candidates.push((priority, job, Some(pkey)));
    }

    // 2. Bounded ascending scan of `rnode/prio/{inv_prio:05}/{job_id}`.
    // Stop as soon as we advance past the highest-urgency bucket that yielded
    // at least one claimable job.
    let mut cursor = String::new();
    let mut inspected = 0usize;
    let mut best_bucket: Option<u16> = None;

    'scan: loop {
        if inspected >= max_candidates {
            break;
        }
        let page = coord.kv_list_page(PRIO_KEY_PREFIX, &cursor, CLAIM_SCAN_PAGE_LIMIT)?;
        if page.entries.is_empty() {
            break;
        }
        for (pkey, _entry) in page.entries {
            if inspected >= max_candidates {
                break 'scan;
            }
            inspected += 1;
            let Some((inv_prio, job_id)) = parse_prio_key(&pkey) else {
                continue;
            };
            if let Some(best) = best_bucket {
                if inv_prio > best {
                    break 'scan;
                }
            }
            if seen.contains(job_id) {
                continue;
            }
            let Some((job, _)) = load_job(coord, job_id)? else {
                continue;
            };
            if job.status != RepairStatus::Pending {
                continue;
            }
            if !job_matches_worker(&job, pool_filter, supports_ec) {
                continue;
            }
            let Ok(priority) = compute_priority(
                job.target.protection(),
                job.surviving_shards,
                job.domain_risk_bps,
                job.is_meta_pool,
                job.created_at_ms,
            ) else {
                continue;
            };
            best_bucket = Some(best_bucket.map_or(inv_prio, |b| b.min(inv_prio)));
            seen.insert(job.job_id.clone());
            candidates.push((priority, job, Some(pkey)));
        }
        if !page.has_more || page.next_cursor.is_empty() || page.next_cursor <= cursor {
            break;
        }
        cursor = page.next_cursor;
    }

    // 3. Reclaim orphaned InProgress jobs whose lease record was already removed
    // by `cnode::ExpireLeases` (only when the priority/expired-lease scans found
    // no claimable candidate, preserving the O(1) fast path).
    if candidates.is_empty() {
        let mut job_cursor = String::new();
        let mut job_inspected = 0usize;
        'orphan_scan: loop {
            if candidates.len() >= max_candidates || job_inspected >= max_candidates {
                break;
            }
            let page = coord.kv_list_page(JOB_KEY_PREFIX, &job_cursor, CLAIM_SCAN_PAGE_LIMIT)?;
            if page.entries.is_empty() {
                break;
            }
            for (_jkey, entry) in page.entries {
                if candidates.len() >= max_candidates || job_inspected >= max_candidates {
                    break 'orphan_scan;
                }
                job_inspected += 1;
                let Ok(job) = decode_repair_job(&entry.value) else {
                    continue;
                };
                if job.status != RepairStatus::InProgress || seen.contains(&job.job_id) {
                    continue;
                }
                if !job_matches_worker(&job, pool_filter, supports_ec) {
                    continue;
                }
                let lkey = job_lease_key(&job.job_id);
                let lease_live = leases
                    .get(&lkey)
                    .is_some_and(|l| l.owner.is_some() && l.lease_until_ms > now_ms);
                if lease_live {
                    continue;
                }
                let Ok(priority) = compute_priority(
                    job.target.protection(),
                    job.surviving_shards,
                    job.domain_risk_bps,
                    job.is_meta_pool,
                    job.created_at_ms,
                ) else {
                    continue;
                };
                let pkey = prio_key(priority.inv_prio_bucket(), &job.job_id);
                seen.insert(job.job_id.clone());
                candidates.push((priority, job, Some(pkey)));
            }
            if !page.has_more || page.next_cursor.is_empty() || page.next_cursor <= job_cursor {
                break;
            }
            job_cursor = page.next_cursor;
        }
    }

    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.job_id.cmp(&b.1.job_id)));
    Ok(candidates
        .into_iter()
        .map(|(_, job, pkey)| (job, pkey))
        .collect())
}

/// Claims the highest-priority `Pending` or lease-expired `InProgress` job
/// using the bounded priority index `rnode/prio/{inv_prio:05}/{job_id}`.
///
/// Always releases the acquired lease if the claim CAS fails, the lease
/// disappears, or another worker owns the lease.
pub fn claim_next_job<C: RepairCoord + ?Sized>(
    coord: &mut C,
    worker_id: NodeId,
    now_ms: u64,
    lease_ttl_ms: u64,
    pool_filter: Option<PoolId>,
    supports_ec: bool,
) -> Result<Option<RepairJob>, RepairError> {
    let leases = coord.lease_list(JOB_LEASE_PREFIX)?;
    let candidates = select_claim_candidates(
        coord,
        &leases,
        now_ms,
        pool_filter,
        supports_ec,
        MAX_CLAIM_SCAN_CANDIDATES,
    )?;

    for (mut job, indexed_prio_key) in candidates {
        let lkey = job_lease_key(&job.job_id);
        let lease_until_ms = now_ms.saturating_add(lease_ttl_ms);
        match coord.propose(CnodeCommand::AcquireLease {
            key: lkey.clone(),
            owner: worker_id,
            lease_until_ms,
            now_ms,
            ttl_ms: lease_ttl_ms,
        }) {
            Ok(_) => {}
            Err(RepairError::Map(MapError::LeaseHeld { .. })) => continue,
            Err(e) => return Err(e),
        }

        let lease = match coord.lease_get(&lkey) {
            Ok(Some(lease)) => lease,
            Ok(None) => continue,
            Err(first_err) => {
                // Retry once so a transient read error after AcquireLease can
                // discover the granted epoch and release cleanly without leaking.
                if let Ok(Some(lease)) = coord.lease_get(&lkey) {
                    if lease.owner == Some(worker_id) && lease.lease_epoch > 0 {
                        release_job_lease(coord, &lkey, worker_id, lease.lease_epoch);
                    }
                    return Err(first_err);
                }
                return Err(RepairError::Execution(format!(
                    "lease_get failed after AcquireLease for job {} (lease_epoch unknown; lease {lkey} may remain held until expiry at {lease_until_ms}ms): {first_err}",
                    job.job_id
                )));
            }
        };
        if lease.lease_epoch == 0 {
            continue;
        }
        if lease.owner != Some(worker_id) {
            release_job_lease(coord, &lkey, worker_id, lease.lease_epoch);
            continue;
        }
        let lease_epoch = lease.lease_epoch;

        let jkey = job_key(&job.job_id);
        let entry = match coord.kv_get(&jkey) {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                release_job_lease(coord, &lkey, worker_id, lease_epoch);
                continue;
            }
            Err(e) => {
                release_job_lease(coord, &lkey, worker_id, lease_epoch);
                return Err(e);
            }
        };
        let version = entry.version;

        // Re-decode the latest committed job so we never overwrite a concurrent escalation.
        let latest = match decode_repair_job(&entry.value) {
            Ok(j) => j,
            Err(e) => {
                release_job_lease(coord, &lkey, worker_id, lease_epoch);
                return Err(RepairError::Codec(e));
            }
        };
        if !matches!(latest.status, RepairStatus::Pending | RepairStatus::InProgress)
            || !job_matches_worker(&latest, pool_filter, supports_ec)
        {
            release_job_lease(coord, &lkey, worker_id, lease_epoch);
            continue;
        }
        let latest_prio_key = job_prio_key(&latest);
        job = latest;
        job.status = RepairStatus::InProgress;
        job.assigned_worker = Some(worker_id);
        job.lease_epoch = lease_epoch;

        let value = match encode_repair_job(&job).map_err(RepairError::Codec) {
            Ok(v) => v,
            Err(e) => {
                release_job_lease(coord, &lkey, worker_id, lease_epoch);
                return Err(e);
            }
        };

        let mut ops = Vec::with_capacity(3);
        if let Some(ref pk) = indexed_prio_key {
            ops.push(KvOp::Delete { key: pk.clone() });
        }
        if let Some(lpk) = latest_prio_key {
            if indexed_prio_key.as_deref() != Some(lpk.as_str()) {
                ops.push(KvOp::Delete { key: lpk });
            }
        }
        ops.push(KvOp::Put {
            key: jkey.clone(),
            value,
            lease_key: Some(lkey.clone()),
        });

        match coord.propose(CnodeCommand::KvTxn {
            compares: vec![
                KvCompare::LeaseEpochEq {
                    lease_key: lkey.clone(),
                    epoch: lease_epoch,
                },
                KvCompare::VersionEq {
                    key: jkey,
                    version,
                },
            ],
            ops,
            now_ms: 0,
        }) {
            Ok(_) => return Ok(Some(job)),
            Err(RepairError::Map(MapError::TxnFailed(_))) => {
                release_job_lease(coord, &lkey, worker_id, lease_epoch);
                continue;
            }
            Err(e) => {
                release_job_lease(coord, &lkey, worker_id, lease_epoch);
                return Err(e);
            }
        }
    }

    Ok(None)
}

/// Transitions a leased `InProgress` job back to `Pending` after a retryable
/// failure, re-inserts its priority-index entry, and releases its lease.
pub fn requeue_job<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: &str,
    owner: NodeId,
    lease_epoch: u64,
    error: String,
) -> Result<(), RepairError> {
    let lkey = job_lease_key(job_id);
    let mut txn_err: Option<RepairError> = None;
    if let Some((mut job, version)) = load_job(coord, job_id)? {
        if job.status == RepairStatus::InProgress {
            job.status = RepairStatus::Pending;
            job.assigned_worker = None;
            job.last_error = Some(error);
            let jkey = job_key(job_id);
            let value = encode_repair_job(&job).map_err(RepairError::Codec)?;
            let mut ops = Vec::with_capacity(2);
            if let Some(pk) = job_prio_key(&job) {
                ops.push(KvOp::Put {
                    key: pk,
                    value: Vec::new(),
                    lease_key: None,
                });
            }
            ops.push(KvOp::Put {
                key: jkey.clone(),
                value,
                lease_key: None,
            });
            if let Err(e) = coord.propose(CnodeCommand::KvTxn {
                compares: vec![
                    KvCompare::LeaseEpochEq {
                        lease_key: lkey.clone(),
                        epoch: lease_epoch,
                    },
                    KvCompare::VersionEq {
                        key: jkey,
                        version,
                    },
                ],
                ops,
                now_ms: 0,
            }) {
                txn_err = Some(e);
            }
        }
    }
    release_job_lease(coord, &lkey, owner, lease_epoch);
    if let Some(err) = txn_err {
        return Err(err);
    }
    Ok(())
}

/// Marks a claimed job as `Completed`, fenced by `LeaseEpochEq`, and removes
/// any priority-index entry.
pub fn complete_job<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: &str,
    lease_epoch: u64,
    repaired_chunks: u64,
) -> Result<RepairJob, RepairError> {
    transition_terminal(coord, job_id, lease_epoch, RepairStatus::Completed, Some(repaired_chunks), None)
}

/// Marks a claimed job as terminal `Unrecoverable`, fenced by `LeaseEpochEq`,
/// and removes any priority-index entry.
pub fn mark_unrecoverable<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: &str,
    lease_epoch: u64,
    reason: String,
) -> Result<RepairJob, RepairError> {
    transition_terminal(coord, job_id, lease_epoch, RepairStatus::Unrecoverable, None, Some(reason))
}

fn transition_terminal<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: &str,
    lease_epoch: u64,
    status: RepairStatus,
    repaired_chunks: Option<u64>,
    last_error: Option<String>,
) -> Result<RepairJob, RepairError> {
    let (mut job, version) = load_job(coord, job_id)?
        .ok_or_else(|| RepairError::JobNotFound(job_id.to_string()))?;
    let stale_prio_key = compute_priority(
        job.target.protection(),
        job.surviving_shards,
        job.domain_risk_bps,
        job.is_meta_pool,
        job.created_at_ms,
    )
    .ok()
    .map(|p| prio_key(p.inv_prio_bucket(), &job.job_id));

    job.status = status;
    if let Some(n) = repaired_chunks {
        job.repaired_chunks = n;
    }
    job.last_error = last_error;

    let jkey = job_key(job_id);
    let lkey = job_lease_key(job_id);
    let value = encode_repair_job(&job).map_err(RepairError::Codec)?;
    let mut ops = Vec::with_capacity(2);
    if let Some(pk) = stale_prio_key {
        ops.push(KvOp::Delete { key: pk });
    }
    ops.push(KvOp::Put {
        key: jkey.clone(),
        value,
        lease_key: Some(lkey.clone()),
    });
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: lease_epoch,
            },
            KvCompare::VersionEq {
                key: jkey,
                version,
            },
        ],
        ops,
        now_ms: 0,
    })?;

    if let Some(owner) = job.assigned_worker {
        release_job_lease(coord, &lkey, owner, lease_epoch);
    }
    Ok(job)
}
