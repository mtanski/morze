//! Five-layer dead-data cleanup and size-based auto-split helpers.
//!
//! 1. Tombstone-ratio compaction & cold-sibling clamped SST rewrite.
//! 2. Shared SST reference decrement (`2 -> 1 -> 0`) on obsolete split chunks.
//! 3. WAL segment trim ordered strictly after `LogManifest` commit.
//! 4. Grace-delayed GC for superseded manifest chunks.
//! 5. Size-based auto-split detection and median split-key selection.

use std::collections::{BTreeSet, HashMap, VecDeque};

use morze_log::{encode_manifest, LogManifest};
use morze_lsm::{CompactionJob, LsmEngine, LsmManifest, SstMeta};

use crate::cluster::ClusterMetaStore;
use crate::meta::{DurableSnapshotProof, ShardZero, ShardZeroLogManifestStore};
use crate::outbox::TempPinTable;

/// Default grace window before obsolete manifest chunks are deleted (30s).
pub const DEFAULT_MANIFEST_GC_GRACE_MS: u64 = 30_000;

/// Summary of a single compaction or clamped-rewrite execution.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionReport {
    /// Number of input SSTables compacted.
    pub files_compacted: u64,
    /// Total bytes written across newly produced SSTable chunks.
    pub bytes_rewritten: u64,
    /// Chunk IDs newly persisted to `ClusterMetaStore`.
    pub new_chunks: Vec<u128>,
    /// Obsolete chunk IDs deleted from `ClusterMetaStore`.
    pub deleted_chunks: Vec<u128>,
    /// Obsolete chunk IDs whose deletion was deferred due to active `TempPin`s.
    pub deferred_chunks: Vec<u128>,
    /// Shared obsolete chunks with their remaining refcount after decrement.
    pub shared_ref_updates: Vec<(u128, u64)>,
}

/// Summary of a single WAL segment trim operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalTrimReport {
    /// Chunk ID of the newly committed `LogManifest`.
    pub manifest_chunk_id: u128,
    /// Monotonic generation recorded in `ShardZeroLogManifestStore`.
    pub generation: u64,
    /// Effective `trimmed_lsn` after the trim.
    pub trimmed_lsn: u64,
    /// Sealed segment chunk IDs deleted after manifest commit.
    pub deleted_chunks: Vec<u128>,
    /// Number of segments remaining in the manifest.
    pub retained_segments: usize,
}

/// Freeze `cf_id`'s active memtable, build an L0 SSTable, persist it to `store`,
/// and commit the flush into `lsm`.
pub fn flush_memtable_to_store(
    lsm: &mut LsmEngine,
    cf_id: u32,
    checkpoint_lsn: u64,
    store: &dyn ClusterMetaStore,
    next_chunk_id: &mut u128,
) -> Result<Option<SstMeta>, String> {
    lsm.freeze_memtable_cf(cf_id);
    let chunk_id = *next_chunk_id;
    let chunk_lo = chunk_id as u64;
    let chunk_hi = (chunk_id >> 64) as u64;
    let Some((meta, bytes)) = lsm.build_l0_sst_cf(cf_id, chunk_lo, chunk_hi) else {
        return Ok(None);
    };
    *next_chunk_id = next_chunk_id.saturating_add(1);
    store.put_chunk(meta.chunk_id_128(), bytes)?;
    lsm.commit_flush_cf(cf_id, meta.clone(), checkpoint_lsn);
    Ok(Some(meta))
}

/// Build a forced rewrite job for the first `shared == true` clamped SST in `cf_id`
/// even if its estimated waste is below `clamped_waste_threshold`.
fn pick_forced_clamped_job(lsm: &LsmEngine, cf_id: u32) -> Option<CompactionJob> {
    let levels = lsm.manifest().cf_levels(cf_id)?;
    for (lvl_idx, level) in levels.iter().enumerate() {
        for meta in level {
            if !meta.shared || (meta.clamp_low.is_none() && meta.clamp_high.is_none()) {
                continue;
            }
            if lvl_idx == 0 {
                if levels.len() < 2 {
                    return Some(CompactionJob {
                        source_level: 0,
                        target_level: 0,
                        input_ssts: levels[0].clone(),
                        is_bottom_level: true,
                    });
                }
                let mut inputs: Vec<SstMeta> = levels[0].clone();
                let (min_k, max_k) = range_of_ssts(&inputs)?;
                for other in &levels[1] {
                    if other.overlaps_range(&min_k, &max_k) {
                        inputs.push(other.clone());
                    }
                }
                let (full_min, full_max) = range_of_ssts(&inputs)?;
                let is_bottom_level = !has_overlap_below(levels, 1, &full_min, &full_max);
                return Some(CompactionJob {
                    source_level: 0,
                    target_level: 1,
                    input_ssts: inputs,
                    is_bottom_level,
                });
            }
            let min_k = meta.effective_min().to_vec();
            let max_k = meta.max_key.clone();
            let is_bottom_level = !has_overlap_below(levels, lvl_idx, &min_k, &max_k);
            return Some(CompactionJob {
                source_level: lvl_idx,
                target_level: lvl_idx,
                input_ssts: vec![meta.clone()],
                is_bottom_level,
            });
        }
    }
    None
}

fn range_of_ssts(ssts: &[SstMeta]) -> Option<(Vec<u8>, Vec<u8>)> {
    let first = ssts.first()?;
    let mut min_k = first.effective_min();
    let mut max_k = first.max_key.as_slice();
    for meta in ssts.iter().skip(1) {
        let em = meta.effective_min();
        if em < min_k {
            min_k = em;
        }
        if meta.max_key.as_slice() > max_k {
            max_k = meta.max_key.as_slice();
        }
    }
    Some((min_k.to_vec(), max_k.to_vec()))
}

fn has_overlap_below(
    levels: &[Vec<SstMeta>],
    level: usize,
    min_key: &[u8],
    max_key: &[u8],
) -> bool {
    for deeper in levels.iter().skip(level + 1) {
        if deeper.iter().any(|m| m.overlaps_range(min_key, max_key)) {
            return true;
        }
    }
    false
}

/// Execute compaction or clamped-sibling rewrite for `cf_id`:
///
/// 1. Select job via `pick_clamped_rewrite_cf` (or forced clamped rewrite) / `pick_compaction_cf`.
/// 2. Load input SST chunks from `store`.
/// 3. Build output SSTs via `build_compaction_cf`.
/// 4. Persist new SST chunks to `store` BEFORE committing the manifest.
/// 5. Commit via `commit_compaction_cf`.
/// 6. Decrement `sys_shared_sst_refs` for `shared == true` obsolete SSTs (deleting
///    the chunk only on the `1 -> 0` transition) and delete unshared obsolete SSTs
///    immediately (unless still referenced by a live SST).
pub fn run_compaction_cf(
    lsm: &mut LsmEngine,
    cf_id: u32,
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    next_chunk_id: &mut u128,
    force_rewrite_clamped: bool,
) -> Result<CompactionReport, String> {
    let job = if force_rewrite_clamped {
        lsm.pick_clamped_rewrite_cf(cf_id)
            .or_else(|| pick_forced_clamped_job(lsm, cf_id))
            .or_else(|| lsm.pick_compaction_cf(cf_id))
    } else {
        lsm.pick_compaction_cf(cf_id)
            .or_else(|| lsm.pick_clamped_rewrite_cf(cf_id))
    };
    let Some(job) = job else {
        return Ok(CompactionReport::default());
    };
    execute_compaction_job(lsm, cf_id, &job, store, shard_zero, next_chunk_id)
}

/// Execute a major compaction across all SSTables in `cf_id` via `LsmEngine::compact_all_cf`.
pub fn run_major_compaction_cf(
    lsm: &mut LsmEngine,
    cf_id: u32,
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    next_chunk_id: &mut u128,
) -> Result<CompactionReport, String> {
    let Some(job) = lsm.compact_all_cf(cf_id) else {
        return Ok(CompactionReport::default());
    };
    execute_compaction_job(lsm, cf_id, &job, store, shard_zero, next_chunk_id)
}

fn execute_compaction_job(
    lsm: &mut LsmEngine,
    cf_id: u32,
    job: &CompactionJob,
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    next_chunk_id: &mut u128,
) -> Result<CompactionReport, String> {
    execute_compaction_job_with_pins(lsm, cf_id, job, store, shard_zero, next_chunk_id, None, 0)
}

/// Staged compaction output whose new SST chunks are persisted to `ClusterMetaStore`
/// but not yet committed to `LsmEngine` or `ShardZero`.
///
/// Callers must either:
/// 1. Persist `new_manifest`, CAS it into `ShardZero` via `update_shard_manifest_fenced`,
///    commit into `LsmEngine`, and call [`finalize_compaction_release`], OR
/// 2. Call [`discard_staged_compaction`] to clean up newly persisted SST chunks.
#[derive(Debug, Clone)]
pub struct StagedCompaction {
    pub report: CompactionReport,
    pub new_manifest: LsmManifest,
    pub obsolete_ssts: Vec<SstMeta>,
    pub live_chunks: BTreeSet<u128>,
}

/// Stage a compaction job by loading inputs, building output SSTs, and persisting all
/// new SST chunks to `store`.
///
/// If persisting any new SST chunk fails, all already-written new chunks from this
/// compaction are deleted before returning the error.
///
/// Does NOT call `commit_compaction_cf`, does NOT decrement `shard_zero.update_shared_ref`,
/// and does NOT delete any obsolete SST chunk.
pub fn stage_compaction_job(
    lsm: &mut LsmEngine,
    cf_id: u32,
    job: &CompactionJob,
    store: &dyn ClusterMetaStore,
    next_chunk_id: &mut u128,
) -> Result<StagedCompaction, String> {
    let mut inputs: HashMap<u64, Vec<u8>> = HashMap::with_capacity(job.input_ssts.len());
    for meta in &job.input_ssts {
        let cid = meta.chunk_id_128();
        let bytes = store
            .get_chunk(cid)?
            .ok_or_else(|| format!("missing compaction input chunk {cid} for sst {}", meta.sst_id))?;
        inputs.insert(meta.sst_id, bytes);
    }

    let out_chunk_id = *next_chunk_id;
    let result = lsm
        .build_compaction_cf(cf_id, job, &inputs, out_chunk_id)
        .map_err(|e| format!("build_compaction_cf failed: {e}"))?;
    let max_used = result
        .new_ssts
        .iter()
        .map(|(meta, _)| meta.chunk_id_128())
        .max()
        .unwrap_or(out_chunk_id);
    *next_chunk_id = out_chunk_id
        .saturating_add((result.new_ssts.len() as u128).max(1))
        .max(max_used.saturating_add(1));

    let mut report = CompactionReport {
        files_compacted: job.input_ssts.len() as u64,
        ..CompactionReport::default()
    };

    // Persist all new SST chunks BEFORE committing the new manifest.
    let mut persisted_new: BTreeSet<u128> = BTreeSet::new();
    for (meta, bytes) in &result.new_ssts {
        let cid = meta.chunk_id_128();
        if !persisted_new.insert(cid) {
            for &written in &report.new_chunks {
                let _ = store.delete_chunk(written);
            }
            return Err(format!(
                "build_compaction_cf produced duplicate output chunk_id {cid} for sst {}",
                meta.sst_id
            ));
        }
        if let Err(e) = store.put_chunk(cid, bytes.clone()) {
            for &written in &report.new_chunks {
                let _ = store.delete_chunk(written);
            }
            return Err(e);
        }
        report.bytes_rewritten = report.bytes_rewritten.saturating_add(bytes.len() as u64);
        report.new_chunks.push(cid);
    }

    let live_chunks = result.new_manifest.all_live_chunk_ids_128();
    Ok(StagedCompaction {
        report,
        new_manifest: result.new_manifest,
        obsolete_ssts: result.obsolete_ssts,
        live_chunks,
    })
}

/// Stage a compaction job for `cf_id` (picking clamped rewrite or regular compaction).
///
/// Does NOT commit into `lsm`, does NOT decrement `shared_ref`, and does NOT delete any
/// obsolete SST chunk. Returns `Ok(None)` when no compaction job is eligible.
pub fn stage_compaction_cf(
    lsm: &mut LsmEngine,
    cf_id: u32,
    store: &dyn ClusterMetaStore,
    next_chunk_id: &mut u128,
    force_rewrite_clamped: bool,
) -> Result<Option<StagedCompaction>, String> {
    let job = if force_rewrite_clamped {
        lsm.pick_clamped_rewrite_cf(cf_id)
            .or_else(|| pick_forced_clamped_job(lsm, cf_id))
            .or_else(|| lsm.pick_compaction_cf(cf_id))
    } else {
        lsm.pick_compaction_cf(cf_id)
            .or_else(|| lsm.pick_clamped_rewrite_cf(cf_id))
    };
    let Some(job) = job else {
        return Ok(None);
    };
    stage_compaction_job(lsm, cf_id, &job, store, next_chunk_id).map(Some)
}

/// Stage a major compaction across all SSTables in `cf_id` via `LsmEngine::compact_all_cf`.
///
/// Does NOT commit into `lsm`, does NOT decrement `shared_ref`, and does NOT delete any
/// obsolete SST chunk. Returns `Ok(None)` when no compaction job is eligible.
pub fn stage_major_compaction_cf(
    lsm: &mut LsmEngine,
    cf_id: u32,
    store: &dyn ClusterMetaStore,
    next_chunk_id: &mut u128,
) -> Result<Option<StagedCompaction>, String> {
    let Some(job) = lsm.compact_all_cf(cf_id) else {
        return Ok(None);
    };
    stage_compaction_job(lsm, cf_id, &job, store, next_chunk_id).map(Some)
}

/// Release obsolete SST chunks after a staged compaction's manifest has been durably
/// committed. Decrements `shard_zero.update_shared_ref(cid, -1)` for `shared` obsolete
/// SSTs and deletes unreferenced unpinned chunks (deferring pinned ones into
/// `staged.report.deferred_chunks`).
pub fn finalize_compaction_release(
    staged: &mut StagedCompaction,
    shard_zero: &ShardZero,
    store: &dyn ClusterMetaStore,
    pins: Option<&TempPinTable>,
    now_ms: u64,
) -> Result<(), String> {
    let mut deleted_set: BTreeSet<u128> = BTreeSet::new();
    let mut deferred_set: BTreeSet<u128> = BTreeSet::new();
    let is_pinned = |cid: u128| pins.is_some_and(|p| p.is_pinned(&cid.to_le_bytes(), now_ms));
    for obs in &staged.obsolete_ssts {
        let cid = obs.chunk_id_128();
        if obs.shared {
            let remaining = shard_zero.update_shared_ref(cid, -1);
            staged.report.shared_ref_updates.push((cid, remaining));
            if remaining == 0 && !staged.live_chunks.contains(&cid) {
                if is_pinned(cid) {
                    if deferred_set.insert(cid) {
                        staged.report.deferred_chunks.push(cid);
                    }
                } else if deleted_set.insert(cid) {
                    store.delete_chunk(cid)?;
                    staged.report.deleted_chunks.push(cid);
                }
            }
        } else if !staged.live_chunks.contains(&cid) {
            if is_pinned(cid) {
                if deferred_set.insert(cid) {
                    staged.report.deferred_chunks.push(cid);
                }
            } else if deleted_set.insert(cid) {
                store.delete_chunk(cid)?;
                staged.report.deleted_chunks.push(cid);
            }
        }
    }
    Ok(())
}

/// Decrement shared refcounts for obsolete SSTs and record all unreferenced obsolete
/// chunk IDs in `staged.report.deferred_chunks` WITHOUT deleting them immediately.
///
/// Used when obsolete SST deletion must wait for `shard_zero` snapshot durability,
/// lane manifest reload, and `PendingManifestGc` grace window / pin checks.
pub fn defer_compaction_release(staged: &mut StagedCompaction, shard_zero: &ShardZero) {
    let mut deferred_set: BTreeSet<u128> = staged.report.deferred_chunks.iter().copied().collect();
    for obs in &staged.obsolete_ssts {
        let cid = obs.chunk_id_128();
        if obs.shared {
            let remaining = shard_zero.update_shared_ref(cid, -1);
            staged.report.shared_ref_updates.push((cid, remaining));
            if remaining == 0 && !staged.live_chunks.contains(&cid) && deferred_set.insert(cid) {
                staged.report.deferred_chunks.push(cid);
            }
        } else if !staged.live_chunks.contains(&cid) && deferred_set.insert(cid) {
            staged.report.deferred_chunks.push(cid);
        }
    }
}

/// Delete all newly persisted SST chunks from a staged compaction whose manifest
/// persistence or fenced commit failed.
pub fn discard_staged_compaction(staged: &StagedCompaction, store: &dyn ClusterMetaStore) {
    for &cid in &staged.report.new_chunks {
        let _ = store.delete_chunk(cid);
    }
}

/// Execute a compaction job, deferring deletion of any obsolete SST chunk that
/// is actively pinned in `pins` at `now_ms`.
#[allow(clippy::too_many_arguments)]
pub fn execute_compaction_job_with_pins(
    lsm: &mut LsmEngine,
    cf_id: u32,
    job: &CompactionJob,
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    next_chunk_id: &mut u128,
    pins: Option<&TempPinTable>,
    now_ms: u64,
) -> Result<CompactionReport, String> {
    let mut staged = stage_compaction_job(lsm, cf_id, job, store, next_chunk_id)?;
    lsm.commit_compaction_cf(cf_id, staged.new_manifest.clone(), &staged.obsolete_ssts);
    staged.live_chunks = lsm.manifest().all_live_chunk_ids_128();
    finalize_compaction_release(&mut staged, shard_zero, store, pins, now_ms)?;
    Ok(staged.report)
}

/// Trim WAL segments strictly before `checkpoint_lsn`.
///
/// Ordering invariant:
/// 1. Persist updated `LogManifest` chunk to `store`.
/// 2. Commit updated pointer via `ShardZeroLogManifestStore`.
/// 3. ONLY THEN delete sealed segment chunks with `end_lsn < checkpoint_lsn`.
pub fn trim_wal_before(
    shard_id: u64,
    store: &dyn ClusterMetaStore,
    log_manifest_store: &ShardZeroLogManifestStore,
    log_manifest: &mut LogManifest,
    checkpoint_lsn: u64,
    next_chunk_id: &mut u128,
) -> Result<WalTrimReport, String> {
    let mut retained = Vec::with_capacity(log_manifest.segments.len());
    let mut to_delete: Vec<u128> = Vec::new();
    for seg in &log_manifest.segments {
        let can_trim = seg.sealed && seg.end_lsn.is_some_and(|end| end < checkpoint_lsn);
        if can_trim {
            to_delete.push(seg.chunk_id);
        } else {
            retained.push(seg.clone());
        }
    }

    let next_trimmed = log_manifest.trimmed_lsn.max(checkpoint_lsn);
    let updated_manifest = LogManifest {
        log_name: log_manifest.log_name.clone(),
        epoch: log_manifest.epoch,
        next_seg_id: log_manifest.next_seg_id,
        trimmed_lsn: next_trimmed,
        segments: retained,
    };

    let manifest_chunk_id = *next_chunk_id;
    let encoded = encode_manifest(&updated_manifest)
        .map_err(|e| format!("encode LogManifest failed: {e}"))?;

    // Step 1: persist updated LogManifest chunk before mutating caller state.
    store.put_chunk(manifest_chunk_id, encoded)?;
    *next_chunk_id = next_chunk_id.saturating_add(1);

    // Step 2: commit pointer durably in Shard 0 FIRST.
    let next_gen = log_manifest_store
        .get(shard_id)
        .map(|p| p.generation.saturating_add(1))
        .unwrap_or(1);
    log_manifest_store.put_durable(shard_id, manifest_chunk_id, next_gen, store)?;

    // Commit caller's manifest view only after durable pointer commit.
    *log_manifest = updated_manifest;

    // Step 3: delete obsolete sealed segments strictly after commit.
    let mut deleted_chunks = Vec::with_capacity(to_delete.len());
    for cid in to_delete {
        store.delete_chunk(cid)?;
        deleted_chunks.push(cid);
    }

    Ok(WalTrimReport {
        manifest_chunk_id,
        generation: next_gen,
        trimmed_lsn: next_trimmed,
        deleted_chunks,
        retained_segments: log_manifest.segments.len(),
    })
}

const GC_RETRY_BASE_BACKOFF_MS: u64 = 1_000;
const GC_RETRY_MAX_BACKOFF_MS: u64 = 60_000;

#[derive(Debug, Clone)]
struct GcEntry {
    chunk_id: u128,
    ready_at_ms: u64,
    attempts: u32,
}

/// Queue holding superseded manifest chunk IDs until `manifest_gc_grace_ms` elapses.
#[derive(Debug, Clone)]
pub struct PendingManifestGc {
    grace_ms: u64,
    queue: VecDeque<GcEntry>,
}

impl Default for PendingManifestGc {
    fn default() -> Self {
        Self::new(DEFAULT_MANIFEST_GC_GRACE_MS)
    }
}

impl PendingManifestGc {
    pub fn new(grace_ms: u64) -> Self {
        Self {
            grace_ms,
            queue: VecDeque::new(),
        }
    }

    pub fn grace_ms(&self) -> u64 {
        self.grace_ms
    }

    pub fn enqueue(&mut self, chunk_id: u128, obsolete_at_ms: u64) {
        self.queue.push_back(GcEntry {
            chunk_id,
            ready_at_ms: obsolete_at_ms.saturating_add(self.grace_ms),
            attempts: 0,
        });
    }

    /// Enqueue an obsolete chunk only after presenting a [`DurableSnapshotProof`]
    /// confirming that the replacement `Shard 0` `MZR2` root pointer has been
    /// durably CAS-committed.
    pub fn enqueue_after_snapshot(
        &mut self,
        chunk_id: u128,
        obsolete_at_ms: u64,
        proof: &DurableSnapshotProof,
    ) {
        assert!(
            proof.manifest_chunk_id() != chunk_id,
            "refusing to enqueue active snapshot manifest chunk {chunk_id:#x} for GC"
        );
        self.enqueue(chunk_id, obsolete_at_ms);
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Delete all queued manifest chunks whose grace window has elapsed as of `now_ms`.
    #[must_use = "handle chunk deletion errors"]
    pub fn drain_ready(
        &mut self,
        now_ms: u64,
        store: &dyn ClusterMetaStore,
    ) -> Result<Vec<u128>, String> {
        self.drain_ready_with_pins(now_ms, store, None)
    }

    /// Delete queued manifest chunks whose grace window has elapsed and that are not
    /// currently held by `pins`.
    #[must_use = "handle chunk deletion errors"]
    pub fn drain_ready_with_pins(
        &mut self,
        now_ms: u64,
        store: &dyn ClusterMetaStore,
        pins: Option<&TempPinTable>,
    ) -> Result<Vec<u128>, String> {
        self.drain_ready_checked(now_ms, store, |chunk_id, ts| {
            pins.is_some_and(|p| p.is_pinned(&chunk_id.to_le_bytes(), ts))
        })
    }

    /// Delete queued manifest chunks whose grace window has elapsed and for which
    /// `is_pinned(chunk_id, now_ms)` returns `false`.
    ///
    /// Allows callers holding a pin table behind a lock to check pins without holding
    /// the lock across `store.delete_chunk` I/O.
    #[must_use = "handle chunk deletion errors"]
    pub fn drain_ready_checked<F>(
        &mut self,
        now_ms: u64,
        store: &dyn ClusterMetaStore,
        is_pinned: F,
    ) -> Result<Vec<u128>, String>
    where
        F: FnMut(u128, u64) -> bool,
    {
        let (deleted, err) = self.drain_ready_checked_partial(now_ms, store, is_pinned);
        match err {
            None => Ok(deleted),
            Some(e) if deleted.is_empty() => Err(e),
            Some(e) => Err(format!("{e} (already deleted chunks: {deleted:?})")),
        }
    }

    /// Delete queued manifest chunks whose grace window has elapsed and for which
    /// `is_pinned(chunk_id, now_ms)` returns `false`, returning both the chunk IDs
    /// deleted and the first error encountered.
    ///
    /// On error, the failing chunk is pushed to the back of the queue with exponential
    /// backoff so healthy entries behind it continue making progress.
    pub fn drain_ready_checked_partial<F>(
        &mut self,
        now_ms: u64,
        store: &dyn ClusterMetaStore,
        mut is_pinned: F,
    ) -> (Vec<u128>, Option<String>)
    where
        F: FnMut(u128, u64) -> bool,
    {
        let mut deleted = Vec::new();
        let mut keep = VecDeque::new();
        let mut retry_later = VecDeque::new();
        let mut first_err = None;
        let count = self.queue.len();
        for _ in 0..count {
            let Some(mut entry) = self.queue.pop_front() else {
                break;
            };
            if now_ms >= entry.ready_at_ms && !is_pinned(entry.chunk_id, now_ms) {
                match store.delete_chunk(entry.chunk_id) {
                    Ok(()) => {
                        deleted.push(entry.chunk_id);
                    }
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                        let shift = entry.attempts.min(6);
                        let backoff = GC_RETRY_BASE_BACKOFF_MS
                            .saturating_mul(1u64 << shift)
                            .min(GC_RETRY_MAX_BACKOFF_MS);
                        entry.attempts = entry.attempts.saturating_add(1);
                        entry.ready_at_ms = now_ms.saturating_add(backoff);
                        retry_later.push_back(entry);
                    }
                }
            } else {
                keep.push_back(entry);
            }
        }
        keep.append(&mut self.queue);
        keep.append(&mut retry_later);
        self.queue = keep;
        (deleted, first_err)
    }
}

/// Return `true` if a shard should trigger an automatic split.
#[inline]
pub fn should_auto_split(shard_size_bytes: u64, split_threshold_bytes: u64) -> bool {
    split_threshold_bytes > 0 && shard_size_bytes >= split_threshold_bytes
}

/// Pick a median split key across all levels and column families of `manifest`,
/// guaranteed to lie strictly inside `(clamp_low, clamp_high)` when bounds exist.
pub fn pick_split_key(manifest: &LsmManifest) -> Option<Vec<u8>> {
    let mut all_keys: Vec<Vec<u8>> = Vec::new();
    let mut clamp_low: Option<&[u8]> = None;
    let mut clamp_high: Option<&[u8]> = None;

    for meta in manifest.iter_all_ssts() {
        if meta.is_empty_effective_range() {
            continue;
        }
        if let Some(lo) = meta.clamp_low.as_deref() {
            clamp_low = match clamp_low {
                None => Some(lo),
                Some(cur) if lo < cur => Some(lo),
                Some(cur) => Some(cur),
            };
        }
        if let Some(hi) = meta.clamp_high.as_deref() {
            clamp_high = match clamp_high {
                None => Some(hi),
                Some(cur) if hi > cur => Some(hi),
                Some(cur) => Some(cur),
            };
        }
        all_keys.push(meta.effective_min().to_vec());
        all_keys.push(meta.max_key.clone());
    }

    if all_keys.is_empty() {
        return None;
    }
    all_keys.sort();
    all_keys.dedup();

    // Filter strictly inside (clamp_low, clamp_high).
    let in_bounds: Vec<Vec<u8>> = all_keys
        .iter()
        .filter(|k| {
            let gt_low = clamp_low.is_none_or(|lo| k.as_slice() > lo);
            let lt_high = clamp_high.is_none_or(|hi| k.as_slice() < hi);
            gt_low && lt_high
        })
        .cloned()
        .collect();

    if in_bounds.len() >= 3 {
        // Interior median strictly between overall min and max.
        let interior = &in_bounds[1..in_bounds.len() - 1];
        return Some(interior[interior.len() / 2].clone());
    }
    if in_bounds.len() == 2 {
        // Prefer midpoint if distinct, otherwise the upper key (still strictly < clamp_high).
        if let Some(mid) = midpoint_key(&in_bounds[0], &in_bounds[1]) {
            let gt_low = clamp_low.is_none_or(|lo| mid.as_slice() > lo);
            let lt_high = clamp_high.is_none_or(|hi| mid.as_slice() < hi);
            if gt_low && lt_high {
                return Some(mid);
            }
        }
        return Some(in_bounds[1].clone());
    }
    if in_bounds.len() == 1 {
        return Some(in_bounds[0].clone());
    }

    // Fallback: compute midpoint strictly between clamp_low and clamp_high if present.
    if let (Some(lo), Some(hi)) = (clamp_low, clamp_high) {
        return midpoint_key(lo, hi);
    }
    None
}

fn midpoint_key(a: &[u8], b: &[u8]) -> Option<Vec<u8>> {
    if a >= b {
        return None;
    }
    let max_len = a.len().max(b.len());
    let mut out = Vec::with_capacity(max_len + 1);
    for i in 0..max_len {
        let ba = a.get(i).copied().unwrap_or(0);
        let bb = b.get(i).copied().unwrap_or(0);
        if ba == bb {
            out.push(ba);
        } else {
            let mid = ba + ((bb - ba) / 2);
            out.push(mid);
            if out.as_slice() > a && out.as_slice() < b {
                return Some(out);
            }
            // Need one extra byte strictly between a and b.
            let next_a = a.get(i + 1).copied().unwrap_or(0);
            let fill = next_a.saturating_add((u8::MAX - next_a) / 2).max(1);
            out.push(fill);
            return if out.as_slice() > a && out.as_slice() < b {
                Some(out)
            } else {
                None
            };
        }
    }
    None
}
