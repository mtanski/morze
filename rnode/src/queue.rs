//! Generic-`cnode` KV repair queue with lease-fenced state transitions.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};

use cnode::{
    ClusterMap, CnodeCommand, DeviceId, DeviceState, KvCompare, KvEntry, KvOp, LeaseRecord,
    MapEpoch, MapError, NodeId, NodeState, PgId, PoolId, ProtectionSpec,
};
use morze_placement::{DomainConstraint, PlacementCandidate};
use thiserror::Error;

use crate::codec::{decode_repair_job, encode_repair_job};
use crate::model::{RepairJob, RepairJobId, RepairStatus, RepairTarget};
use crate::priority::{compute_priority, min_recoverable_shards, RepairPriority};

pub const JOB_KEY_PREFIX: &str = "rnode/jobs/";
pub const JOB_LEASE_PREFIX: &str = "rnode/leases/job/";
pub const WORKER_KEY_PREFIX: &str = "rnode/nodes/";

/// Maximum number of `KvOp::Delete` entries included in a single GC `KvTxn`
/// so serialized transactions stay well under the 65,507 B frame limit.
pub const GC_TXN_BATCH_SIZE: usize = 64;

/// Maximum number of highest-priority claimable jobs retained during a single
/// `claim_next_job` scan.
pub const MAX_CLAIM_SCAN_CANDIDATES: usize = 256;

pub fn job_key(job_id: &str) -> String {
    format!("{JOB_KEY_PREFIX}{job_id}")
}

pub fn job_lease_key(job_id: &str) -> String {
    format!("{JOB_LEASE_PREFIX}{job_id}")
}

pub fn worker_key(worker_id: NodeId) -> String {
    format!("{WORKER_KEY_PREFIX}{worker_id}")
}

#[derive(Debug, Error)]
pub enum RepairError {
    #[error("cnode map error: {0}")]
    Map(#[from] MapError),
    #[error("serialization error: {0}")]
    Codec(String),
    #[error("repair job {0:?} not found")]
    JobNotFound(RepairJobId),
    #[error("unrecoverable repair job {0:?}: {1}")]
    Unrecoverable(RepairJobId, String),
    #[error("repair execution failed: {0}")]
    Execution(String),
}

/// Abstract coordinator interface backed by `cnode` (real RPC or in-memory simulator).
pub trait RepairCoord {
    fn get_map(&self) -> &ClusterMap;
    fn propose(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, RepairError>;
    fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, RepairError>;
    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, RepairError>;
    fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, RepairError>;
    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, RepairError>;
}

fn load_job<C: RepairCoord + ?Sized>(
    coord: &C,
    job_id: &str,
) -> Result<Option<(RepairJob, u64)>, RepairError> {
    let key = job_key(job_id);
    match coord.kv_get(&key)? {
        Some(entry) => {
            let job: RepairJob =
                decode_repair_job(&entry.value).map_err(RepairError::Codec)?;
            Ok(Some((job, entry.version)))
        }
        None => Ok(None),
    }
}

/// Enqueues a new repair job or escalates an existing non-completed job.
///
/// If an existing job is not `Completed`, `surviving_shards` is lowered (if worse),
/// `domain_risk_bps` is raised (if worse), and `failed_devices`/`bad_devices` are merged.
/// If `surviving_shards < min_recoverable_shards`, the job is marked `Unrecoverable`.
pub fn enqueue_or_escalate_job<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: RepairJobId,
    target: RepairTarget,
    surviving_shards: u8,
    domain_risk_bps: u16,
    is_meta_pool: bool,
    now_ms: u64,
) -> Result<RepairJob, RepairError> {
    let existing = load_job(coord, &job_id)?;
    let mut prev_for_noop: Option<RepairJob> = None;
    let (mut job, compare) = match existing {
        Some((prev, version)) => {
            if prev.status == RepairStatus::Completed {
                let reopened = RepairJob {
                    job_id: job_id.clone(),
                    target,
                    surviving_shards,
                    domain_risk_bps,
                    is_meta_pool,
                    created_at_ms: now_ms,
                    status: RepairStatus::Pending,
                    assigned_worker: None,
                    lease_epoch: prev.lease_epoch,
                    repaired_chunks: 0,
                    last_error: None,
                };
                (
                    reopened,
                    KvCompare::VersionEq {
                        key: job_key(&job_id),
                        version,
                    },
                )
            } else {
                prev_for_noop = Some(prev.clone());
                let mut merged = prev;
                if surviving_shards < merged.surviving_shards {
                    merged.surviving_shards = surviving_shards;
                }
                if domain_risk_bps > merged.domain_risk_bps {
                    merged.domain_risk_bps = domain_risk_bps;
                }
                if is_meta_pool {
                    merged.is_meta_pool = true;
                }
                match (&mut merged.target, target) {
                    (
                        RepairTarget::Pg {
                            failed_devices: dst,
                            ..
                        },
                        RepairTarget::Pg {
                            failed_devices: src,
                            ..
                        },
                    ) => {
                        for d in src {
                            if !dst.contains(&d) {
                                dst.push(d);
                            }
                        }
                        dst.sort_unstable();
                    }
                    (
                        RepairTarget::Chunk {
                            bad_devices: dst, ..
                        },
                        RepairTarget::Chunk {
                            bad_devices: src, ..
                        },
                    ) => {
                        for d in src {
                            if !dst.contains(&d) {
                                dst.push(d);
                            }
                        }
                        dst.sort_unstable();
                    }
                    (_, new_target) => {
                        merged.target = new_target;
                    }
                }
                (
                    merged,
                    KvCompare::VersionEq {
                        key: job_key(&job_id),
                        version,
                    },
                )
            }
        }
        None => {
            let job = RepairJob {
                job_id: job_id.clone(),
                target,
                surviving_shards,
                domain_risk_bps,
                is_meta_pool,
                created_at_ms: now_ms,
                status: RepairStatus::Pending,
                assigned_worker: None,
                lease_epoch: 0,
                repaired_chunks: 0,
                last_error: None,
            };
            (job, KvCompare::NotExists(job_key(&job_id)))
        }
    };

    let min_rec = min_recoverable_shards(job.target.protection());
    if job.surviving_shards < min_rec {
        job.status = RepairStatus::Unrecoverable;
        job.last_error = Some(format!(
            "surviving shards {} < minimum recoverable {}",
            job.surviving_shards, min_rec
        ));
    }

    if prev_for_noop.as_ref() == Some(&job) {
        return Ok(job);
    }

    let value = encode_repair_job(&job).map_err(RepairError::Codec)?;
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![compare],
        ops: vec![KvOp::Put {
            key: job_key(&job_id),
            value,
            lease_key: None,
        }],
    })?;
    Ok(job)
}

fn build_pool_candidates(
    map: &ClusterMap,
    pool: &cnode::Pool,
) -> (Vec<PlacementCandidate>, Vec<(NodeId, DeviceId)>) {
    let mut candidates: Vec<PlacementCandidate> = Vec::new();
    let mut refs: Vec<(NodeId, DeviceId)> = Vec::new();
    for node in map.nodes.values() {
        for dev in node.devices.values() {
            if let Some(ref required_class) = pool.policy.device_class {
                if dev.caps.device_class != *required_class {
                    continue;
                }
            }
            candidates.push(PlacementCandidate {
                id: dev.device_id,
                weight: dev.capacity_bytes.max(1) as f64,
                domains: node.failure_domain.0.clone(),
                fallback_domain: node.node_id.to_string(),
            });
            refs.push((node.node_id, dev.device_id));
        }
    }
    (candidates, refs)
}

fn rank_ideal_drives_with_candidates(
    map: &ClusterMap,
    pool_id: PoolId,
    pg_id: PgId,
    candidates: &[PlacementCandidate],
    refs: &[(NodeId, DeviceId)],
    constraints: &[DomainConstraint],
) -> Option<Vec<(NodeId, DeviceId)>> {
    if let Some(override_devs) = map.acting_overrides.get(&(pool_id, pg_id)) {
        let mut out = Vec::with_capacity(override_devs.len());
        for &dev_id in override_devs {
            let (node, dev) = map
                .nodes
                .values()
                .find_map(|n| n.devices.get(&dev_id).map(|d| (n, d)))?;
            out.push((node.node_id, dev.device_id));
        }
        return Some(out);
    }

    let selected = morze_placement::rank_candidates(
        u64::from(pool_id),
        pg_id,
        candidates,
        constraints,
        None,
        None,
    );
    Some(selected.into_iter().map(|idx| refs[idx]).collect())
}

/// Rank drives for `(pool_id, pg_id)` treating every node as `Up` and every
/// device as `In`, without cloning `ClusterMap`.
pub(crate) fn rank_ideal_drives(
    map: &ClusterMap,
    pool_id: PoolId,
    pg_id: PgId,
) -> Option<Vec<(NodeId, DeviceId)>> {
    let pool = map.pools.get(&pool_id)?;
    let (candidates, refs) = build_pool_candidates(map, pool);

    let default_constraints;
    let constraints: &[DomainConstraint] = if pool.policy.domain_constraints.is_empty() {
        default_constraints = [DomainConstraint::max_one(&pool.policy.failure_domain_level)];
        &default_constraints
    } else {
        &pool.policy.domain_constraints
    };

    rank_ideal_drives_with_candidates(map, pool_id, pg_id, &candidates, &refs, constraints)
}

/// Scans `ClusterMap` for `Down`/`Draining` nodes and `Out`/`Degraded` devices and
/// enqueues/escalates PG repair jobs only for PGs whose placement includes a bad device.
pub fn scan_cluster_map_for_degraded_pgs<C: RepairCoord + ?Sized>(
    coord: &mut C,
    now_ms: u64,
) -> Result<Vec<RepairJob>, RepairError> {
    let map = coord.get_map();
    let has_bad = map.nodes.values().any(|node| {
        matches!(node.state, NodeState::Down | NodeState::Draining)
            || node
                .devices
                .values()
                .any(|dev| matches!(dev.state, DeviceState::Out | DeviceState::Degraded))
    });
    if !has_bad {
        return Ok(Vec::new());
    }

    let mut pending_enqueues = Vec::new();
    for pool in map.pools.values() {
        let spec = pool.policy.default_protection;
        let total = spec.total_shards();
        let is_meta_pool = pool.policy.is_meta || pool.name.contains("meta");
        let (candidates, refs) = build_pool_candidates(map, pool);
        let default_constraints;
        let constraints: &[DomainConstraint] = if pool.policy.domain_constraints.is_empty() {
            default_constraints = [DomainConstraint::max_one(&pool.policy.failure_domain_level)];
            &default_constraints
        } else {
            &pool.policy.domain_constraints
        };
        for pg_id in 0..pool.pg_count {
            let Some(mut ideal_drives) = rank_ideal_drives_with_candidates(
                map,
                pool.pool_id,
                pg_id,
                &candidates,
                &refs,
                constraints,
            ) else {
                continue;
            };
            ideal_drives.truncate(total);

            let mut failed_devices: Vec<DeviceId> = Vec::new();
            for &(node_id, device_id) in &ideal_drives {
                let is_bad = match map.nodes.get(&node_id) {
                    None => true,
                    Some(node) => {
                        matches!(node.state, NodeState::Down | NodeState::Draining)
                            || node
                                .devices
                                .get(&device_id)
                                .map(|d| matches!(d.state, DeviceState::Out | DeviceState::Degraded))
                                .unwrap_or(true)
                    }
                };
                if is_bad {
                    failed_devices.push(device_id);
                }
            }
            failed_devices.sort_unstable();
            failed_devices.dedup();

            let missing_slots = total.saturating_sub(ideal_drives.len()) + failed_devices.len();
            if missing_slots == 0 {
                continue;
            }

            let denom = total.max(1);
            let surviving = total.saturating_sub(missing_slots) as u8;
            let domain_risk_bps =
                ((missing_slots as u64 * 10_000) / denom as u64).min(10_000) as u16;
            let job_id = format!("pg-{}-{pg_id}", pool.pool_id);
            let target = RepairTarget::Pg {
                pool_id: pool.pool_id,
                pg_id,
                failed_devices,
                protection: spec,
            };
            pending_enqueues.push((job_id, target, surviving, domain_risk_bps, is_meta_pool));
        }
    }

    let mut jobs = Vec::with_capacity(pending_enqueues.len());
    for (job_id, target, surviving, risk, is_meta) in pending_enqueues {
        jobs.push(enqueue_or_escalate_job(
            coord, job_id, target, surviving, risk, is_meta, now_ms,
        )?);
    }
    Ok(jobs)
}

/// Lists all jobs sorted highest urgency first; `Unrecoverable` jobs are placed at the end.
pub fn list_jobs_by_priority<C: RepairCoord + ?Sized>(
    coord: &C,
) -> Result<Vec<(RepairJob, Option<RepairPriority>)>, RepairError> {
    let mut recoverable: Vec<(RepairJob, RepairPriority)> = Vec::new();
    let mut unrecoverable: Vec<RepairJob> = Vec::new();

    for (_key, entry) in coord.kv_list(JOB_KEY_PREFIX)? {
        let job: RepairJob = decode_repair_job(&entry.value).map_err(RepairError::Codec)?;
        if job.status == RepairStatus::Unrecoverable {
            unrecoverable.push(job);
            continue;
        }
        match compute_priority(
            job.target.protection(),
            job.surviving_shards,
            job.domain_risk_bps,
            job.is_meta_pool,
            job.created_at_ms,
        ) {
            Ok(prio) => recoverable.push((job, prio)),
            Err(_) => unrecoverable.push(job),
        }
    }

    recoverable.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.job_id.cmp(&b.0.job_id)));
    unrecoverable.sort_by(|a, b| a.job_id.cmp(&b.job_id));

    let mut out: Vec<(RepairJob, Option<RepairPriority>)> = recoverable
        .into_iter()
        .map(|(j, p)| (j, Some(p)))
        .collect();
    out.extend(unrecoverable.into_iter().map(|j| (j, None)));
    Ok(out)
}

fn release_job_lease<C: RepairCoord + ?Sized>(
    coord: &mut C,
    key: &str,
    owner: NodeId,
    lease_epoch: u64,
) {
    let _ = coord.propose(CnodeCommand::ReleaseLease {
        key: key.to_string(),
        owner,
        lease_epoch,
    });
}

#[derive(Debug)]
struct HeapCandidate {
    priority: RepairPriority,
    job: RepairJob,
}

impl PartialEq for HeapCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.job.job_id == other.job.job_id
    }
}

impl Eq for HeapCandidate {}

impl PartialOrd for HeapCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapCandidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Higher priority wins; tie-break by lexicographically smaller job_id.
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.job.job_id.cmp(&self.job.job_id))
    }
}

/// Select up to `max_candidates` highest-priority claimable jobs without
/// materializing or sorting the entire job table.
fn select_claim_candidates<C: RepairCoord + ?Sized>(
    coord: &C,
    leases: &BTreeMap<String, LeaseRecord>,
    now_ms: u64,
    pool_filter: Option<PoolId>,
    supports_ec: bool,
    max_candidates: usize,
) -> Result<Vec<RepairJob>, RepairError> {
    if max_candidates == 0 {
        return Ok(Vec::new());
    }
    // Min-heap of the top `max_candidates` jobs (worst of the kept set sits at root).
    let mut top: BinaryHeap<Reverse<HeapCandidate>> =
        BinaryHeap::with_capacity(max_candidates.min(64));

    for (_key, entry) in coord.kv_list(JOB_KEY_PREFIX)? {
        let job: RepairJob = decode_repair_job(&entry.value).map_err(RepairError::Codec)?;
        if !matches!(job.status, RepairStatus::Pending | RepairStatus::InProgress) {
            continue;
        }
        if let Some(pid) = pool_filter {
            if job.target.pool_id() != pid {
                continue;
            }
        }
        if !supports_ec
            && matches!(
                job.target.protection(),
                ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. }
            )
        {
            continue;
        }
        if job.status == RepairStatus::InProgress {
            let lkey = job_lease_key(&job.job_id);
            let expired = leases
                .get(&lkey)
                .map(|l| l.owner.is_none() || l.lease_until_ms <= now_ms)
                .unwrap_or(true);
            if !expired {
                continue;
            }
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

        let cand = HeapCandidate { priority, job };
        if top.len() < max_candidates {
            top.push(Reverse(cand));
        } else if let Some(Reverse(worst)) = top.peek() {
            if cand > *worst {
                top.pop();
                top.push(Reverse(cand));
            }
        }
    }

    let mut ranked: Vec<HeapCandidate> = top.into_iter().map(|Reverse(c)| c).collect();
    ranked.sort_by(|a, b| b.cmp(a));
    Ok(ranked.into_iter().map(|c| c.job).collect())
}

/// Claims the highest-priority `Pending` or lease-expired `InProgress` job.
///
/// When `pool_filter` is `Some(pool_id)`, only jobs belonging to that pool are considered.
/// When `supports_ec` is `false`, `ProtectionSpec::Ec` and `ProtectionSpec::UniformLrc`
/// jobs are skipped so replicate-only workers do not enter a claim->fail->reclaim loop.
/// Uses `AcquireLease` followed by a `KvTxn` fenced by `LeaseEpochEq`.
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

    for mut job in candidates {
        let lkey = job_lease_key(&job.job_id);
        let lease_until_ms = now_ms.saturating_add(lease_ttl_ms);
        match coord.propose(CnodeCommand::AcquireLease {
            key: lkey.clone(),
            owner: worker_id,
            lease_until_ms,
            now_ms,
        }) {
            Ok(_) => {}
            Err(RepairError::Map(MapError::LeaseHeld { .. })) => continue,
            Err(e) => return Err(e),
        }

        let Some(lease) = coord.lease_get(&lkey)? else {
            continue;
        };
        if lease.owner != Some(worker_id) {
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
        match coord.propose(CnodeCommand::KvTxn {
            compares: vec![
                KvCompare::LeaseEpochEq {
                    lease_key: lkey.clone(),
                    epoch: lease_epoch,
                },
                KvCompare::VersionEq {
                    key: jkey.clone(),
                    version,
                },
            ],
            ops: vec![KvOp::Put {
                key: jkey,
                value,
                lease_key: Some(lkey.clone()),
            }],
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

/// Marks a claimed job as `Completed`, fenced by `LeaseEpochEq`.
pub fn complete_job<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: &str,
    lease_epoch: u64,
    repaired_chunks: u64,
) -> Result<RepairJob, RepairError> {
    let (mut job, version) = load_job(coord, job_id)?
        .ok_or_else(|| RepairError::JobNotFound(job_id.to_string()))?;

    job.status = RepairStatus::Completed;
    job.repaired_chunks = repaired_chunks;
    job.last_error = None;

    let jkey = job_key(job_id);
    let lkey = job_lease_key(job_id);
    let value = encode_repair_job(&job).map_err(RepairError::Codec)?;
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: lease_epoch,
            },
            KvCompare::VersionEq {
                key: jkey.clone(),
                version,
            },
        ],
        ops: vec![KvOp::Put {
            key: jkey,
            value,
            lease_key: Some(lkey.clone()),
        }],
    })?;

    // Release the job lease cleanly via ReleaseLease without bumping map_epoch.
    if let Some(owner) = job.assigned_worker {
        let _ = coord.propose(CnodeCommand::ReleaseLease {
            key: lkey,
            owner,
            lease_epoch,
        });
    }
    Ok(job)
}

/// Marks a claimed job as `Unrecoverable`, fenced by `LeaseEpochEq`.
pub fn mark_unrecoverable<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: &str,
    lease_epoch: u64,
    reason: String,
) -> Result<RepairJob, RepairError> {
    let (mut job, version) = load_job(coord, job_id)?
        .ok_or_else(|| RepairError::JobNotFound(job_id.to_string()))?;

    job.status = RepairStatus::Unrecoverable;
    job.last_error = Some(reason);

    let jkey = job_key(job_id);
    let lkey = job_lease_key(job_id);
    let value = encode_repair_job(&job).map_err(RepairError::Codec)?;
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: lease_epoch,
            },
            KvCompare::VersionEq {
                key: jkey.clone(),
                version,
            },
        ],
        ops: vec![KvOp::Put {
            key: jkey,
            value,
            lease_key: Some(lkey.clone()),
        }],
    })?;

    // Release the job lease cleanly via ReleaseLease without bumping map_epoch.
    if let Some(owner) = job.assigned_worker {
        let _ = coord.propose(CnodeCommand::ReleaseLease {
            key: lkey,
            owner,
            lease_epoch,
        });
    }
    Ok(job)
}

/// Garbage-collects `Completed` repair jobs older than `max_age_ms` in bounded
/// `KvTxn` batches of at most [`GC_TXN_BATCH_SIZE`] keys.
pub fn gc_completed_jobs<C: RepairCoord + ?Sized>(
    coord: &mut C,
    max_age_ms: u64,
    now_ms: u64,
) -> Result<usize, RepairError> {
    let mut pending: Vec<(String, u64)> = Vec::new();
    for (key, entry) in coord.kv_list(JOB_KEY_PREFIX)? {
        let Ok(job) = decode_repair_job(&entry.value) else {
            continue;
        };
        if job.status == RepairStatus::Completed
            && now_ms.saturating_sub(job.created_at_ms) >= max_age_ms
        {
            pending.push((key, entry.version));
        }
    }
    if pending.is_empty() {
        return Ok(0);
    }

    let mut deleted = 0usize;
    for chunk in pending.chunks(GC_TXN_BATCH_SIZE) {
        let mut compares = Vec::with_capacity(chunk.len());
        let mut ops = Vec::with_capacity(chunk.len());
        for (key, version) in chunk {
            compares.push(KvCompare::VersionEq {
                key: key.clone(),
                version: *version,
            });
            ops.push(KvOp::Delete { key: key.clone() });
        }
        let batch_len = ops.len();
        coord.propose(CnodeCommand::KvTxn { compares, ops })?;
        deleted += batch_len;
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cnode::CnodeState;

    struct RecordingCoord {
        state: CnodeState,
        txn_op_counts: Vec<usize>,
        fail_next_kv_txn: bool,
        release_lease_calls: Vec<String>,
    }

    impl RecordingCoord {
        fn new() -> Self {
            Self {
                state: CnodeState::new(1),
                txn_op_counts: Vec::new(),
                fail_next_kv_txn: false,
                release_lease_calls: Vec::new(),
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

    fn make_job(job_id: &str, status: RepairStatus, created_at_ms: u64, surviving: u8) -> RepairJob {
        RepairJob {
            job_id: job_id.to_string(),
            target: RepairTarget::Pg {
                pool_id: 1,
                pg_id: 0,
                failed_devices: vec![3],
                protection: ProtectionSpec::Replicate { n: 3, w: 2 },
            },
            surviving_shards: surviving,
            domain_risk_bps: 3333,
            is_meta_pool: false,
            created_at_ms,
            status,
            assigned_worker: None,
            lease_epoch: 0,
            repaired_chunks: 0,
            last_error: None,
        }
    }

    #[test]
    fn gc_completed_jobs_batches_into_bounded_txns() {
        let mut coord = RecordingCoord::new();
        let total = GC_TXN_BATCH_SIZE * 2 + 5;
        for i in 0..total {
            let job = make_job(&format!("done-{i:04}"), RepairStatus::Completed, 10, 2);
            let value = encode_repair_job(&job).unwrap();
            coord.state.kv.insert(
                job_key(&job.job_id),
                KvEntry {
                    value,
                    version: 1,
                    lease_key: None,
                },
            );
        }

        let deleted = gc_completed_jobs(&mut coord, 100, 1_000).unwrap();
        assert_eq!(deleted, total);
        assert_eq!(coord.txn_op_counts, vec![GC_TXN_BATCH_SIZE, GC_TXN_BATCH_SIZE, 5]);
        assert!(coord.kv_list(JOB_KEY_PREFIX).unwrap().is_empty());
    }

    #[test]
    fn claim_next_job_releases_lease_on_cas_conflict() {
        let mut coord = RecordingCoord::new();
        let job = make_job("job-conflict", RepairStatus::Pending, 10, 2);
        let value = encode_repair_job(&job).unwrap();
        coord.state.kv.insert(
            job_key(&job.job_id),
            KvEntry {
                value,
                version: 1,
                lease_key: None,
            },
        );

        coord.fail_next_kv_txn = true;
        let claimed = claim_next_job(&mut coord, 7, 100, 5_000, None, true).unwrap();
        assert!(claimed.is_none());
        assert_eq!(
            coord.release_lease_calls,
            vec![job_lease_key("job-conflict")]
        );
        let lease = coord
            .lease_get(&job_lease_key("job-conflict"))
            .unwrap()
            .expect("lease exists");
        assert_eq!(lease.owner, None);
    }

    #[test]
    fn claim_next_job_bounds_scan_and_selects_highest_priority() {
        let mut coord = RecordingCoord::new();
        for i in 0..(MAX_CLAIM_SCAN_CANDIDATES + 20) {
            let surviving = if i == MAX_CLAIM_SCAN_CANDIDATES + 10 { 1 } else { 2 };
            let job = make_job(&format!("job-{i:04}"), RepairStatus::Pending, 100, surviving);
            let value = encode_repair_job(&job).unwrap();
            coord.state.kv.insert(
                job_key(&job.job_id),
                KvEntry {
                    value,
                    version: 1,
                    lease_key: None,
                },
            );
        }

        let claimed = claim_next_job(&mut coord, 1, 500, 5_000, None, true)
            .unwrap()
            .expect("should claim highest-priority job");
        assert_eq!(
            claimed.job_id,
            format!("job-{:04}", MAX_CLAIM_SCAN_CANDIDATES + 10)
        );
    }
}
