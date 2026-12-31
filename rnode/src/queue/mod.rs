//! Generic-`cnode` KV repair queue with priority-indexed claiming and
//! lease-fenced state transitions.

mod claim;
mod scanner;
#[cfg(test)]
mod tests;

pub use claim::{claim_next_job, complete_job, mark_unrecoverable, requeue_job};
pub use scanner::{
    rank_ideal_drives, scan_cluster_map_for_degraded_pgs,
    scan_cluster_map_for_degraded_pgs_with_limit, DEFAULT_MAX_OUT_FRACTION,
};

use std::collections::BTreeMap;

use cnode::{
    ClusterMap, CnodeCommand, KvCompare, KvEntry, KvListResp, KvOp, LeaseRecord, MapEpoch,
    MapError, NodeId,
};
use thiserror::Error;

use crate::codec::{decode_repair_job, encode_repair_job};
use crate::model::{RepairJob, RepairJobId, RepairStatus, RepairTarget};
use crate::priority::{compute_priority, min_recoverable_shards, RepairPriority};

pub const JOB_KEY_PREFIX: &str = "rnode/jobs/";
pub const PRIO_KEY_PREFIX: &str = "rnode/prio/";
pub const JOB_LEASE_PREFIX: &str = "rnode/leases/job/";
pub const WORKER_KEY_PREFIX: &str = "rnode/nodes/";

/// Maximum number of repair jobs mutated in a single `KvTxn` (`OP_PROPOSE`)
/// so serialized transactions stay well under the 65,507 B UDP frame limit.
pub const MAX_JOBS_PER_TXN: usize = 32;

/// Maximum number of terminal jobs deleted in a single GC `KvTxn`.
pub const GC_TXN_BATCH_SIZE: usize = MAX_JOBS_PER_TXN;

/// Page size used when scanning `rnode/jobs/` during GC.
pub const GC_SCAN_PAGE_LIMIT: u32 = 64;

/// Default retention TTL for terminal `Unrecoverable` jobs (7 days).
pub const DEFAULT_UNRECOVERABLE_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Soft byte ceiling per batched `KvTxn` payload (safely below 65,507 B UDP limit).
const MAX_BATCH_TXN_BYTES: usize = 48 * 1024;

/// Hard byte ceiling for a single-job `KvTxn` payload (below 65,507 B UDP limit).
const MAX_SINGLE_TXN_BYTES: usize = 60 * 1024;

/// Page size used when scanning `rnode/prio/` during `claim_next_job`.
pub const CLAIM_SCAN_PAGE_LIMIT: u32 = 64;

/// Maximum number of candidate jobs inspected in a single `claim_next_job` call.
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

/// Formats a priority-index key whose lexicographic order places the highest
/// urgency buckets first (`00000` = most urgent, `65535` = least urgent).
pub fn prio_key(inv_prio: u16, job_id: &str) -> String {
    format!("{PRIO_KEY_PREFIX}{inv_prio:05}/{job_id}")
}

/// Parses `(inv_prio, job_id)` from a key under [`PRIO_KEY_PREFIX`].
pub fn parse_prio_key(key: &str) -> Option<(u16, &str)> {
    let rest = key.strip_prefix(PRIO_KEY_PREFIX)?;
    let (bucket_str, job_id) = rest.split_once('/')?;
    if bucket_str.len() != 5 || job_id.is_empty() {
        return None;
    }
    let inv_prio = bucket_str.parse::<u16>().ok()?;
    Some((inv_prio, job_id))
}

/// Returns the priority-index key for a `Pending` job, or `None` for
/// `InProgress`, `Completed`, or `Unrecoverable` jobs.
pub fn job_prio_key(job: &RepairJob) -> Option<String> {
    if job.status != RepairStatus::Pending {
        return None;
    }
    let prio = compute_priority(
        job.target.protection(),
        job.surviving_shards,
        job.domain_risk_bps,
        job.is_meta_pool,
        job.created_at_ms,
    )
    .ok()?;
    Some(prio_key(prio.inv_prio_bucket(), &job.job_id))
}

/// Input item for [`enqueue_or_escalate_batch`].
#[derive(Clone, Debug)]
pub struct PendingJobEnqueue {
    pub job_id: RepairJobId,
    pub target: RepairTarget,
    pub surviving_shards: u8,
    pub domain_risk_bps: u16,
    pub is_meta_pool: bool,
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
    #[error(
        "repair scanner circuit breaker open: {out_devices}/{total_devices} devices out or down exceeds max_out_fraction {max_out_fraction:.3}"
    )]
    CircuitBreakerOpen {
        out_devices: usize,
        total_devices: usize,
        max_out_fraction: f64,
    },
    #[error("repair execution failed: {0}")]
    Execution(String),
}

/// Abstract coordinator interface backed by `cnode` (real RPC or in-memory simulator).
pub trait RepairCoord {
    fn get_map(&self) -> &ClusterMap;
    fn propose(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, RepairError>;
    fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, RepairError>;
    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, RepairError>;
    fn kv_list_page(
        &self,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<KvListResp, RepairError> {
        let mut entries = Vec::new();
        let mut has_more = false;
        let max = if limit == 0 {
            CLAIM_SCAN_PAGE_LIMIT as usize
        } else {
            limit as usize
        };
        for (k, v) in self.kv_list(prefix)? {
            if !cursor.is_empty() && k.as_str() <= cursor {
                continue;
            }
            if entries.len() >= max {
                has_more = true;
                break;
            }
            entries.push((k, v));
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
    fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, RepairError>;
    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, RepairError>;
}

pub(super) fn load_job<C: RepairCoord + ?Sized>(
    coord: &C,
    job_id: &str,
) -> Result<Option<(RepairJob, u64)>, RepairError> {
    let key = job_key(job_id);
    match coord.kv_get(&key)? {
        Some(entry) => {
            let job = decode_repair_job(&entry.value).map_err(RepairError::Codec)?;
            Ok(Some((job, entry.version)))
        }
        None => Ok(None),
    }
}

struct PreparedEnqueue {
    job: RepairJob,
    compares: Vec<KvCompare>,
    ops: Vec<KvOp>,
    approx_bytes: usize,
    changed: bool,
}

fn prepare_enqueue<C: RepairCoord + ?Sized>(
    coord: &C,
    item: &PendingJobEnqueue,
    now_ms: u64,
) -> Result<PreparedEnqueue, RepairError> {
    let existing = load_job(coord, &item.job_id)?;
    let jkey = job_key(&item.job_id);
    let mut prev_for_noop: Option<RepairJob> = None;
    let mut old_prio_key: Option<String> = None;

    let (mut job, compare) = match existing {
        Some((prev, version)) => {
            old_prio_key = job_prio_key(&prev);
            if prev.status == RepairStatus::Completed {
                let reopened = RepairJob {
                    job_id: item.job_id.clone(),
                    target: item.target.clone(),
                    surviving_shards: item.surviving_shards,
                    domain_risk_bps: item.domain_risk_bps,
                    is_meta_pool: item.is_meta_pool,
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
                        key: jkey.clone(),
                        version,
                    },
                )
            } else {
                prev_for_noop = Some(prev.clone());
                let mut merged = prev;
                if item.surviving_shards < merged.surviving_shards {
                    merged.surviving_shards = item.surviving_shards;
                }
                if item.domain_risk_bps > merged.domain_risk_bps {
                    merged.domain_risk_bps = item.domain_risk_bps;
                }
                if item.is_meta_pool {
                    merged.is_meta_pool = true;
                }
                match (&mut merged.target, &item.target) {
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
                        for &d in src {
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
                        for &d in src {
                            if !dst.contains(&d) {
                                dst.push(d);
                            }
                        }
                        dst.sort_unstable();
                    }
                    (_, new_target) => {
                        merged.target = new_target.clone();
                    }
                }
                (
                    merged,
                    KvCompare::VersionEq {
                        key: jkey.clone(),
                        version,
                    },
                )
            }
        }
        None => {
            let job = RepairJob {
                job_id: item.job_id.clone(),
                target: item.target.clone(),
                surviving_shards: item.surviving_shards,
                domain_risk_bps: item.domain_risk_bps,
                is_meta_pool: item.is_meta_pool,
                created_at_ms: now_ms,
                status: RepairStatus::Pending,
                assigned_worker: None,
                lease_epoch: 0,
                repaired_chunks: 0,
                last_error: None,
            };
            (job, KvCompare::NotExists(jkey.clone()))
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
        return Ok(PreparedEnqueue {
            job,
            compares: Vec::new(),
            ops: Vec::new(),
            approx_bytes: 0,
            changed: false,
        });
    }

    let new_prio_key = job_prio_key(&job);
    let value = encode_repair_job(&job).map_err(RepairError::Codec)?;
    let mut ops = Vec::with_capacity(3);
    // Include both the KvCompare key and KvOp::Put key + framing overhead.
    let mut approx_bytes = 96 + (jkey.len() * 2) + value.len();
    if old_prio_key != new_prio_key {
        if let Some(old_pk) = old_prio_key {
            approx_bytes += 48 + old_pk.len();
            ops.push(KvOp::Delete { key: old_pk });
        }
        if let Some(new_pk) = new_prio_key {
            approx_bytes += 48 + new_pk.len();
            ops.push(KvOp::Put {
                key: new_pk,
                value: Vec::new(),
                lease_key: None,
            });
        }
    }
    ops.push(KvOp::Put {
        key: jkey,
        value,
        lease_key: None,
    });

    Ok(PreparedEnqueue {
        job,
        compares: vec![compare],
        ops,
        approx_bytes,
        changed: true,
    })
}

/// Enqueues a new repair job or escalates an existing non-completed job,
/// keeping `rnode/prio/{inv_prio:05}/{job_id}` synchronized atomically.
pub fn enqueue_or_escalate_job<C: RepairCoord + ?Sized>(
    coord: &mut C,
    job_id: RepairJobId,
    target: RepairTarget,
    surviving_shards: u8,
    domain_risk_bps: u16,
    is_meta_pool: bool,
    now_ms: u64,
) -> Result<RepairJob, RepairError> {
    let item = PendingJobEnqueue {
        job_id,
        target,
        surviving_shards,
        domain_risk_bps,
        is_meta_pool,
    };
    let prepared = prepare_enqueue(coord, &item, now_ms)?;
    if !prepared.changed {
        return Ok(prepared.job);
    }
    if prepared.approx_bytes > MAX_SINGLE_TXN_BYTES {
        return Err(RepairError::Codec(format!(
            "repair job {} transaction size ~{} B exceeds MAX_SINGLE_TXN_BYTES ({MAX_SINGLE_TXN_BYTES})",
            prepared.job.job_id, prepared.approx_bytes
        )));
    }
    coord.propose(CnodeCommand::KvTxn {
        compares: prepared.compares,
        ops: prepared.ops,
        now_ms: 0,
    })?;
    Ok(prepared.job)
}

/// Enqueues or escalates a batch of repair jobs in bounded `KvTxn`s of at most
/// [`MAX_JOBS_PER_TXN`] jobs (and below [`MAX_BATCH_TXN_BYTES`]) per proposal.
///
/// If a batched transaction hits a CAS conflict (`TxnFailed`), each item in
/// that batch is retried individually so one conflict does not abort the rest.
pub fn enqueue_or_escalate_batch<C: RepairCoord + ?Sized>(
    coord: &mut C,
    items: Vec<PendingJobEnqueue>,
    now_ms: u64,
) -> Result<Vec<RepairJob>, RepairError> {
    if items.is_empty() {
        return Ok(Vec::new());
    }

    let mut results = Vec::with_capacity(items.len());
    let mut batch_items: Vec<&PendingJobEnqueue> = Vec::with_capacity(MAX_JOBS_PER_TXN);
    let mut batch_jobs: Vec<RepairJob> = Vec::with_capacity(MAX_JOBS_PER_TXN);
    let mut batch_compares: Vec<KvCompare> = Vec::with_capacity(MAX_JOBS_PER_TXN);
    let mut batch_ops: Vec<KvOp> = Vec::with_capacity(MAX_JOBS_PER_TXN * 3);
    let mut batch_bytes = 64usize;

    let flush_batch = |coord: &mut C,
                       batch_items: &mut Vec<&PendingJobEnqueue>,
                       batch_jobs: &mut Vec<RepairJob>,
                       batch_compares: &mut Vec<KvCompare>,
                       batch_ops: &mut Vec<KvOp>,
                       batch_bytes: &mut usize,
                       results: &mut Vec<RepairJob>|
     -> Result<(), RepairError> {
        if batch_jobs.is_empty() {
            return Ok(());
        }
        let compares = std::mem::take(batch_compares);
        let ops = std::mem::take(batch_ops);
        match coord.propose(CnodeCommand::KvTxn {
            compares,
            ops,
            now_ms: 0,
        }) {
            Ok(_) => {
                results.extend(batch_jobs.drain(..));
                batch_items.clear();
            }
            Err(RepairError::Map(MapError::TxnFailed(_))) => {
                batch_jobs.clear();
                for item in batch_items.drain(..) {
                    results.push(enqueue_or_escalate_job(
                        coord,
                        item.job_id.clone(),
                        item.target.clone(),
                        item.surviving_shards,
                        item.domain_risk_bps,
                        item.is_meta_pool,
                        now_ms,
                    )?);
                }
            }
            Err(e) => return Err(e),
        }
        *batch_bytes = 64;
        Ok(())
    };

    for item in &items {
        let prepared = prepare_enqueue(coord, item, now_ms)?;
        if !prepared.changed {
            results.push(prepared.job);
            continue;
        }
        if prepared.approx_bytes > MAX_SINGLE_TXN_BYTES {
            return Err(RepairError::Codec(format!(
                "repair job {} transaction size ~{} B exceeds MAX_SINGLE_TXN_BYTES ({MAX_SINGLE_TXN_BYTES})",
                prepared.job.job_id, prepared.approx_bytes
            )));
        }
        if !batch_jobs.is_empty()
            && (batch_jobs.len() >= MAX_JOBS_PER_TXN
                || batch_bytes + prepared.approx_bytes > MAX_BATCH_TXN_BYTES)
        {
            flush_batch(
                coord,
                &mut batch_items,
                &mut batch_jobs,
                &mut batch_compares,
                &mut batch_ops,
                &mut batch_bytes,
                &mut results,
            )?;
        }
        batch_bytes += prepared.approx_bytes;
        batch_compares.extend(prepared.compares);
        batch_ops.extend(prepared.ops);
        batch_jobs.push(prepared.job);
        batch_items.push(item);
    }

    flush_batch(
        coord,
        &mut batch_items,
        &mut batch_jobs,
        &mut batch_compares,
        &mut batch_ops,
        &mut batch_bytes,
        &mut results,
    )?;

    Ok(results)
}

/// Lists all jobs sorted highest urgency first; `Unrecoverable` jobs are placed at the end.
pub fn list_jobs_by_priority<C: RepairCoord + ?Sized>(
    coord: &C,
) -> Result<Vec<(RepairJob, Option<RepairPriority>)>, RepairError> {
    let mut recoverable: Vec<(RepairJob, RepairPriority)> = Vec::new();
    let mut unrecoverable: Vec<RepairJob> = Vec::new();

    for (_key, entry) in coord.kv_list(JOB_KEY_PREFIX)? {
        let job = decode_repair_job(&entry.value).map_err(RepairError::Codec)?;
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

/// Garbage-collects `Completed` repair jobs older than `max_age_ms` and
/// `Unrecoverable` repair jobs older than [`DEFAULT_UNRECOVERABLE_RETENTION_MS`]
/// by paginating `rnode/jobs/` via `kv_list_page` and deleting in bounded
/// `KvTxn` batches of at most [`GC_TXN_BATCH_SIZE`] (32) jobs and
/// [`MAX_BATCH_TXN_BYTES`] (48 KiB) per proposal.
pub fn gc_completed_jobs<C: RepairCoord + ?Sized>(
    coord: &mut C,
    max_age_ms: u64,
    now_ms: u64,
) -> Result<usize, RepairError> {
    gc_terminal_jobs(coord, max_age_ms, DEFAULT_UNRECOVERABLE_RETENTION_MS, now_ms)
}

/// Garbage-collects terminal repair jobs (`Completed` older than
/// `completed_max_age_ms`, `Unrecoverable` older than `unrecoverable_max_age_ms`)
/// using paginated `kv_list_page` scans and bounded `KvTxn` batches of at most
/// [`GC_TXN_BATCH_SIZE`] (32) jobs and [`MAX_BATCH_TXN_BYTES`] (48 KiB) per
/// proposal, deleting any corresponding `rnode/prio/` index entries alongside
/// them. Falls back to per-item GC on `TxnFailed`.
pub fn gc_terminal_jobs<C: RepairCoord + ?Sized>(
    coord: &mut C,
    completed_max_age_ms: u64,
    unrecoverable_max_age_ms: u64,
    now_ms: u64,
) -> Result<usize, RepairError> {
    let mut deleted = 0usize;
    let mut batch: Vec<(String, u64, Option<String>)> = Vec::with_capacity(GC_TXN_BATCH_SIZE);
    let mut batch_bytes = 64usize;
    let mut cursor = String::new();

    let flush_gc = |coord: &mut C,
                    batch: &mut Vec<(String, u64, Option<String>)>,
                    batch_bytes: &mut usize,
                    deleted: &mut usize|
     -> Result<(), RepairError> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut compares = Vec::with_capacity(batch.len());
        let mut ops = Vec::with_capacity(batch.len() * 2);
        for (key, version, pk) in batch.iter() {
            compares.push(KvCompare::VersionEq {
                key: key.clone(),
                version: *version,
            });
            ops.push(KvOp::Delete { key: key.clone() });
            if let Some(prio) = pk {
                ops.push(KvOp::Delete { key: prio.clone() });
            }
        }
        match coord.propose(CnodeCommand::KvTxn {
            compares,
            ops,
            now_ms: 0,
        }) {
            Ok(_) => {
                *deleted += batch.len();
            }
            Err(RepairError::Map(MapError::TxnFailed(_))) => {
                for (key, version, pk) in batch.iter() {
                    let mut single_ops = vec![KvOp::Delete { key: key.clone() }];
                    if let Some(prio) = pk {
                        single_ops.push(KvOp::Delete { key: prio.clone() });
                    }
                    match coord.propose(CnodeCommand::KvTxn {
                        compares: vec![KvCompare::VersionEq {
                            key: key.clone(),
                            version: *version,
                        }],
                        ops: single_ops,
                        now_ms: 0,
                    }) {
                        Ok(_) => *deleted += 1,
                        Err(RepairError::Map(MapError::TxnFailed(_))) => {}
                        Err(e) => return Err(e),
                    }
                }
            }
            Err(e) => return Err(e),
        }
        batch.clear();
        *batch_bytes = 64;
        Ok(())
    };

    loop {
        let page = coord.kv_list_page(JOB_KEY_PREFIX, &cursor, GC_SCAN_PAGE_LIMIT)?;
        if page.entries.is_empty() {
            break;
        }
        for (key, entry) in page.entries {
            let Ok(job) = decode_repair_job(&entry.value) else {
                continue;
            };
            let age_ms = now_ms.saturating_sub(job.created_at_ms);
            let expired = match job.status {
                RepairStatus::Completed => age_ms >= completed_max_age_ms,
                RepairStatus::Unrecoverable => age_ms >= unrecoverable_max_age_ms,
                RepairStatus::Pending | RepairStatus::InProgress => false,
            };
            if !expired {
                continue;
            }
            let pk = compute_priority(
                job.target.protection(),
                job.surviving_shards,
                job.domain_risk_bps,
                job.is_meta_pool,
                job.created_at_ms,
            )
            .ok()
            .map(|p| prio_key(p.inv_prio_bucket(), &job.job_id));
            let entry_bytes = 96 + (key.len() * 2) + pk.as_ref().map_or(0, |p| 48 + p.len());
            if entry_bytes > MAX_SINGLE_TXN_BYTES {
                return Err(RepairError::Codec(format!(
                    "GC transaction for key {key} (~{entry_bytes} B) exceeds MAX_SINGLE_TXN_BYTES ({MAX_SINGLE_TXN_BYTES})"
                )));
            }
            if !batch.is_empty()
                && (batch.len() >= GC_TXN_BATCH_SIZE
                    || batch_bytes + entry_bytes > MAX_BATCH_TXN_BYTES)
            {
                flush_gc(coord, &mut batch, &mut batch_bytes, &mut deleted)?;
            }
            batch_bytes += entry_bytes;
            batch.push((key, entry.version, pk));
        }
        if !page.has_more || page.next_cursor.is_empty() || page.next_cursor <= cursor {
            break;
        }
        cursor = page.next_cursor;
    }
    flush_gc(coord, &mut batch, &mut batch_bytes, &mut deleted)?;
    Ok(deleted)
}
