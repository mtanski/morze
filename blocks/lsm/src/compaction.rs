//! Leveled compaction planning, streaming zero-copy k-way merge, and manifest commit.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use crate::column_codec::RowCodec;
use crate::manifest::{LsmManifest, SstMeta};
use crate::sstable::{
    BlockKind, SstBlock, SstBuildResult, SstBuilder, SstError, SstFooter, SstIndex, ValueEntryRef,
    SST_FOOTER_SIZE,
};
use crate::{LsmEngine, LsmError};

/// Description of a compaction job selected by [`LsmEngine::pick_compaction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionJob {
    /// Source LSM level.
    pub source_level: usize,
    /// Target LSM level (`source_level + 1`, or equal for self-rewrite).
    pub target_level: usize,
    /// All input SSTables participating in the merge (source + overlapping target).
    pub input_ssts: Vec<SstMeta>,
    /// True when no deeper level overlaps the compacted key range, allowing
    /// tombstones to be garbage-collected safely.
    pub is_bottom_level: bool,
}

/// Output produced by compaction build methods.
#[derive(Debug, Clone)]
pub struct CompactionResult {
    /// Newly built immutable SSTables `(meta, bytes)` to persist to the target chunk.
    pub new_ssts: Vec<(SstMeta, Vec<u8>)>,
    /// Old SSTables superseded by this compaction (safe to GC after manifest CAS).
    pub obsolete_ssts: Vec<SstMeta>,
    /// Updated manifest ready for `cnode` CAS commit.
    pub new_manifest: LsmManifest,
}

/// Error returned by [`LsmEngine::build_compaction_cf_streaming`].
#[derive(Debug)]
pub enum StreamingCompactionError<E> {
    /// LSM or SST decoding/building error.
    Lsm(LsmError),
    /// Caller-supplied reader, allocator, or sink error.
    Io(E),
}

impl<E> From<LsmError> for StreamingCompactionError<E> {
    fn from(err: LsmError) -> Self {
        Self::Lsm(err)
    }
}

impl<E: fmt::Display> fmt::Display for StreamingCompactionError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Lsm(e) => write!(f, "{e}"),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for StreamingCompactionError<E> {}

fn assert_unique_compaction_chunk_ids_iter<'a>(
    manifest: &LsmManifest,
    new_metas: impl IntoIterator<Item = &'a SstMeta>,
    obsolete_ids: &BTreeSet<u64>,
) {
    let mut live_chunks: BTreeSet<u128> = BTreeSet::new();
    for meta in manifest.iter_all_ssts() {
        if !obsolete_ids.contains(&meta.sst_id) {
            live_chunks.insert(meta.chunk_id_128());
        }
    }
    let mut seen_new: BTreeSet<u128> = BTreeSet::new();
    for meta in new_metas {
        let cid = meta.chunk_id_128();
        assert!(
            seen_new.insert(cid),
            "compaction produced duplicate output chunk_id {cid:#x}"
        );
        assert!(
            !live_chunks.contains(&cid),
            "compaction output chunk_id {cid:#x} collides with a live SST in manifest"
        );
    }
}

/// Assert in release builds that all compaction output `chunk_id`s are pairwise
/// distinct and do not collide with any remaining live SST in `manifest`.
pub(crate) fn assert_unique_compaction_chunk_ids_meta(
    manifest: &LsmManifest,
    new_sst_metas: &[SstMeta],
    obsolete_ids: &BTreeSet<u64>,
) {
    assert_unique_compaction_chunk_ids_iter(manifest, new_sst_metas.iter(), obsolete_ids);
}

/// Assert in release builds that all compaction output `chunk_id`s are pairwise
/// distinct and do not collide with any remaining live SST in `manifest`.
pub(crate) fn assert_unique_compaction_chunk_ids(
    manifest: &LsmManifest,
    new_ssts: &[(SstMeta, Vec<u8>)],
    obsolete_ids: &BTreeSet<u64>,
) {
    assert_unique_compaction_chunk_ids_iter(
        manifest,
        new_ssts.iter().map(|(m, _)| m),
        obsolete_ids,
    );
}

impl LsmEngine {
    /// Select a compaction job for CF `0`.
    pub fn pick_compaction(&self) -> Option<CompactionJob> {
        self.pick_compaction_cf(0)
    }

    /// Select a compaction job for `cf_id` if L0 exceeds its trigger, any non-bottom
    /// level exceeds its byte budget, or any SST meets `tombstone_compaction_ratio`.
    pub fn pick_compaction_cf(&self, cf_id: u32) -> Option<CompactionJob> {
        let levels = self.manifest.cf_levels(cf_id)?;
        let num_levels = levels.len();
        if num_levels < 2 {
            return None;
        }

        // Priority 1: L0 -> L1 when L0 reaches the trigger count.
        if levels[0].len() >= self.config.l0_compaction_trigger {
            let mut inputs: Vec<SstMeta> = levels[0].clone();
            let (min_k, max_k, max_excl) = range_of(&inputs)?;
            for meta in &levels[1] {
                if meta.overlaps_range_bound(&min_k, &max_k, max_excl) {
                    inputs.push(meta.clone());
                }
            }
            let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
            let is_bottom_level =
                !has_overlap_below(levels, 1, &full_min, &full_max, full_max_excl);
            return Some(CompactionJob {
                source_level: 0,
                target_level: 1,
                input_ssts: inputs,
                is_bottom_level,
            });
        }

        // Priority 2: L1..L(n-2) size-triggered compaction into L(level + 1).
        for level in 1..(num_levels - 1) {
            let total_bytes: u64 = levels[level].iter().map(|m| m.size_bytes).sum();
            let exp = (level - 1) as u32;
            let mult = self.config.level_size_multiplier.saturating_pow(exp);
            let threshold = self.config.level_size_base_bytes.saturating_mul(mult);
            if total_bytes > threshold && !levels[level].is_empty() {
                let seed = select_victim_sst(&levels[level], &levels[level + 1]);
                let mut inputs = vec![seed.clone()];
                for meta in &levels[level + 1] {
                    if meta.overlaps_meta(&seed) {
                        inputs.push(meta.clone());
                    }
                }
                let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
                let is_bottom_level =
                    !has_overlap_below(levels, level + 1, &full_min, &full_max, full_max_excl);
                return Some(CompactionJob {
                    source_level: level,
                    target_level: level + 1,
                    input_ssts: inputs,
                    is_bottom_level,
                });
            }
        }

        // Priority 3: tombstone-ratio triggered compaction.
        if self.config.tombstone_compaction_ratio > 0.0 {
            for (lvl_idx, level) in levels.iter().enumerate() {
                for meta in level {
                    if meta.num_entries > 0
                        && meta.tombstone_ratio() >= self.config.tombstone_compaction_ratio
                    {
                        let target_level = (lvl_idx + 1).min(num_levels - 1);
                        let mut inputs = vec![meta.clone()];
                        if lvl_idx == 0 && target_level != 0 {
                            for other in &levels[0] {
                                if other.sst_id != meta.sst_id {
                                    inputs.push(other.clone());
                                }
                            }
                            let (min_k, max_k, max_excl) = range_of(&inputs)?;
                            for other in &levels[target_level] {
                                if other.overlaps_range_bound(&min_k, &max_k, max_excl) {
                                    inputs.push(other.clone());
                                }
                            }
                        } else if target_level != lvl_idx {
                            for other in &levels[target_level] {
                                if other.overlaps_meta(meta) {
                                    inputs.push(other.clone());
                                }
                            }
                        }
                        let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
                        let is_bottom_level = !has_overlap_below(
                            levels,
                            target_level,
                            &full_min,
                            &full_max,
                            full_max_excl,
                        );
                        return Some(CompactionJob {
                            source_level: lvl_idx,
                            target_level,
                            input_ssts: inputs,
                            is_bottom_level,
                        });
                    }
                }
            }
        }

        None
    }

    /// Build a major compaction job collapsing all SSTs in `cf_id` (`L0..Lmax`)
    /// into the bottommost level (`num_levels - 1`).
    pub fn pick_major_compaction_cf(&self, cf_id: u32) -> Option<CompactionJob> {
        let levels = self.manifest.cf_levels(cf_id)?;
        let num_levels = levels.len();
        if num_levels == 0 {
            return None;
        }
        let target_level = num_levels - 1;
        let mut inputs: Vec<SstMeta> = Vec::new();
        let mut min_source: Option<usize> = None;
        for (lvl_idx, level) in levels.iter().enumerate() {
            if !level.is_empty() && min_source.is_none() {
                min_source = Some(lvl_idx);
            }
            inputs.extend(level.iter().cloned());
        }
        if inputs.is_empty() {
            return None;
        }
        Some(CompactionJob {
            source_level: min_source.unwrap_or(0),
            target_level,
            input_ssts: inputs,
            is_bottom_level: true,
        })
    }

    /// Alias for [`LsmEngine::pick_major_compaction_cf`].
    pub fn compact_all_cf(&self, cf_id: u32) -> Option<CompactionJob> {
        self.pick_major_compaction_cf(cf_id)
    }

    /// Select a rewrite job for a `shared == true` SSTable in `cf_id` whose
    /// estimated dead fraction outside `[clamp_low, clamp_high)` exceeds
    /// `config.clamped_waste_threshold`.
    pub fn pick_clamped_rewrite_cf(&self, cf_id: u32) -> Option<CompactionJob> {
        let levels = self.manifest.cf_levels(cf_id)?;
        for (lvl_idx, level) in levels.iter().enumerate() {
            for meta in level {
                if !meta.shared || (meta.clamp_low.is_none() && meta.clamp_high.is_none()) {
                    continue;
                }
                let waste = self.estimate_clamped_waste(meta);
                if waste > self.config.clamped_waste_threshold {
                    if lvl_idx == 0 {
                        if levels.len() < 2 {
                            return None;
                        }
                        let mut inputs: Vec<SstMeta> = levels[0].clone();
                        let (min_k, max_k, max_excl) = range_of(&inputs)?;
                        for other in &levels[1] {
                            if other.overlaps_range_bound(&min_k, &max_k, max_excl) {
                                inputs.push(other.clone());
                            }
                        }
                        let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
                        let is_bottom_level =
                            !has_overlap_below(levels, 1, &full_min, &full_max, full_max_excl);
                        return Some(CompactionJob {
                            source_level: 0,
                            target_level: 1,
                            input_ssts: inputs,
                            is_bottom_level,
                        });
                    }
                    let min_k = meta.effective_min();
                    let (max_k, max_excl) = meta.effective_max();
                    let is_bottom_level =
                        !has_overlap_below(levels, lvl_idx, min_k, max_k, max_excl);
                    return Some(CompactionJob {
                        source_level: lvl_idx,
                        target_level: lvl_idx,
                        input_ssts: vec![meta.clone()],
                        is_bottom_level,
                    });
                }
            }
        }
        None
    }

    fn estimate_clamped_waste(&self, meta: &SstMeta) -> f64 {
        if meta.is_empty_effective_range() {
            return 1.0;
        }
        if let Some(cached) = self.meta_cache.get(meta.sst_id) {
            let entries = cached.index.entries();
            if !entries.is_empty() {
                let mut dead = 0usize;
                for (idx, ie) in entries.iter().enumerate() {
                    let below_lo = meta
                        .clamp_low
                        .as_deref()
                        .is_some_and(|lo| ie.last_key.as_slice() < lo);
                    let above_hi = idx > 0
                        && meta
                            .clamp_high
                            .as_deref()
                            .is_some_and(|hi| entries[idx - 1].last_key.as_slice() >= hi);
                    if below_lo || above_hi {
                        dead += 1;
                    }
                }
                return dead as f64 / entries.len() as f64;
            }
        }
        estimate_key_span_waste(
            &meta.min_key,
            &meta.max_key,
            meta.clamp_low.as_deref(),
            meta.clamp_high.as_deref(),
        )
    }

    /// Build a compaction result for CF `0` from borrowed input SSTable slices
    /// aligned positionally with `job.input_ssts`.
    ///
    /// Assigns sequential unique chunk IDs starting from `output_chunk_id`.
    pub fn build_compaction<S: AsRef<[u8]>>(
        &self,
        job: &CompactionJob,
        input_sst_bytes: &[S],
        output_chunk_id: u128,
    ) -> Result<CompactionResult, LsmError> {
        self.build_compaction_cf(0, job, input_sst_bytes, output_chunk_id)
    }

    /// Build a compaction result for CF `0` using a caller-supplied chunk ID allocator.
    pub fn build_compaction_with_alloc<S, F>(
        &self,
        job: &CompactionJob,
        input_sst_bytes: &[S],
        alloc_chunk_id: F,
    ) -> Result<CompactionResult, LsmError>
    where
        S: AsRef<[u8]>,
        F: FnMut() -> u128,
    {
        self.build_compaction_cf_with_alloc(0, job, input_sst_bytes, alloc_chunk_id)
    }

    /// Build a compaction result for `cf_id` from borrowed input SSTable slices
    /// aligned positionally with `job.input_ssts`.
    ///
    /// Assigns sequential unique chunk IDs starting from `output_chunk_id`.
    pub fn build_compaction_cf<S: AsRef<[u8]>>(
        &self,
        cf_id: u32,
        job: &CompactionJob,
        input_sst_bytes: &[S],
        output_chunk_id: u128,
    ) -> Result<CompactionResult, LsmError> {
        let mut idx = 0usize;
        self.build_compaction_cf_with_alloc(cf_id, job, input_sst_bytes, || {
            let cid = output_chunk_id
                .checked_add(idx as u128)
                .expect("compaction output chunk_id overflow");
            idx += 1;
            cid
        })
    }

    /// Build a compaction result for `cf_id` using a streaming `BinaryHeap` k-way merge
    /// and a caller-supplied chunk ID allocator.
    ///
    /// Input slices are borrowed directly with zero input copying. Output SSTs are
    /// written using [`SstBuilder::add_borrowed`] to avoid cloning keys and values.
    /// Asserts in release builds that all output `chunk_id`s are pairwise distinct
    /// and do not collide with any remaining live SST in `self.manifest`.
    pub fn build_compaction_cf_with_alloc<S, F>(
        &self,
        cf_id: u32,
        job: &CompactionJob,
        input_sst_bytes: &[S],
        mut alloc_chunk_id: F,
    ) -> Result<CompactionResult, LsmError>
    where
        S: AsRef<[u8]>,
        F: FnMut() -> u128,
    {
        if input_sst_bytes.len() != job.input_ssts.len() {
            let missing_id = job
                .input_ssts
                .get(input_sst_bytes.len())
                .or_else(|| job.input_ssts.first())
                .map(|m| m.sst_id)
                .unwrap_or(0);
            return Err(LsmError::MissingCompactionInput(missing_id));
        }

        // Keep each input paired with its original byte slice index before sorting newest-first.
        let mut ordered_inputs: Vec<(&SstMeta, &[u8])> = job
            .input_ssts
            .iter()
            .zip(input_sst_bytes.iter())
            .map(|(m, b)| (m, b.as_ref()))
            .collect();
        ordered_inputs.sort_by(|(a, _), (b, _)| {
            a.level
                .cmp(&b.level)
                .then_with(|| b.sst_id.cmp(&a.sst_id))
        });

        let row_codec = self.cf_row_codec(cf_id);
        let mut readers: Vec<StreamingSstReader<'_>> = Vec::with_capacity(ordered_inputs.len());
        let mut heap = MinRankHeap::with_capacity(ordered_inputs.len());

        for (meta, bytes) in &ordered_inputs {
            let mut reader = StreamingSstReader::new(
                bytes,
                meta.clamp_low.as_deref(),
                meta.clamp_high.as_deref(),
                row_codec.clone(),
            )?;
            let rank = readers.len();
            if reader.advance()? {
                readers.push(reader);
                heap.push(rank, &readers);
            } else {
                readers.push(reader);
            }
        }

        let target_bytes = self.config.target_sst_bytes.max(1024) as usize;
        let target_codec = self.config.compression_for_level(job.target_level);
        let target_pool_id = self.config.pool_id_for_level(job.target_level);
        let mut new_ssts: Vec<(SstMeta, Vec<u8>)> = Vec::new();
        let mut next_id = self.manifest.next_sst_id;
        let mut builder = SstBuilder::with_options(
            self.config.block_size,
            self.config.bits_per_key,
            target_codec,
        )
        .with_row_codec(row_codec.clone());
        let mut last_key = Vec::new();

        while let Some(winner_rank) = heap.pop(&readers) {
            let emit = !(job.is_bottom_level && readers[winner_rank].is_tombstone());
            if emit {
                builder.add_borrowed(
                    readers[winner_rank].current_key(),
                    readers[winner_rank].current_value_ref(),
                )?;
            }
            last_key.clear();
            last_key.extend_from_slice(readers[winner_rank].current_key());

            if readers[winner_rank].advance()? {
                heap.push(winner_rank, &readers);
            }

            while let Some(&peek_rank) = heap.peek() {
                if readers[peek_rank].current_key() != last_key.as_slice() {
                    break;
                }
                let Some(dup_rank) = heap.pop(&readers) else {
                    break;
                };
                if readers[dup_rank].advance()? {
                    heap.push(dup_rank, &readers);
                }
            }

            if emit && builder.estimated_bytes() >= target_bytes {
                let built = builder.finish()?;
                let cid = alloc_chunk_id();
                let meta = make_sst_meta(
                    next_id,
                    cid as u64,
                    (cid >> 64) as u64,
                    job.target_level as u32,
                    target_pool_id,
                    built,
                );
                next_id += 1;
                new_ssts.push(meta);
                builder = SstBuilder::with_options(
                    self.config.block_size,
                    self.config.bits_per_key,
                    target_codec,
                )
                .with_row_codec(row_codec.clone());
            }
        }

        if !builder.is_empty() {
            let built = builder.finish()?;
            let cid = alloc_chunk_id();
            let meta = make_sst_meta(
                next_id,
                cid as u64,
                (cid >> 64) as u64,
                job.target_level as u32,
                target_pool_id,
                built,
            );
            next_id += 1;
            new_ssts.push(meta);
        }

        let obsolete_ids: BTreeSet<u64> = job.input_ssts.iter().map(|m| m.sst_id).collect();
        assert_unique_compaction_chunk_ids(&self.manifest, &new_ssts, &obsolete_ids);

        let new_manifest = finalize_compaction_manifest(
            &self.manifest,
            cf_id,
            job,
            new_ssts.iter().map(|(m, _)| m),
            &obsolete_ids,
            next_id,
        );

        Ok(CompactionResult {
            new_ssts,
            obsolete_ssts: job.input_ssts.clone(),
            new_manifest,
        })
    }

    /// Build a compaction for `cf_id` by streaming input SST blocks one at a time
    /// via `read_range` and flushing each finished output SST immediately to
    /// `write_sst` before starting the next.
    ///
    /// Reads only each input SST's footer and index block up front, holding at most
    /// one decoded data block per input SST in memory during the k-way merge.
    /// Returns `(new_sst_metas, obsolete_ssts, new_manifest)`.
    pub fn build_compaction_cf_streaming<R, F, W, E>(
        &self,
        cf_id: u32,
        job: &CompactionJob,
        mut read_range: R,
        mut alloc_chunk_id: F,
        mut write_sst: W,
    ) -> Result<(Vec<SstMeta>, Vec<SstMeta>, LsmManifest), StreamingCompactionError<E>>
    where
        R: FnMut(u128, u64, u32) -> Result<Vec<u8>, E>,
        F: FnMut() -> Result<u128, E>,
        W: FnMut(&SstMeta, &[u8]) -> Result<(), E>,
    {
        let mut ordered_inputs: Vec<&SstMeta> = job.input_ssts.iter().collect();
        ordered_inputs.sort_by(|a, b| {
            a.level
                .cmp(&b.level)
                .then_with(|| b.sst_id.cmp(&a.sst_id))
        });

        let row_codec = self.cf_row_codec(cf_id);
        let mut readers: Vec<RangeSstReader<'_>> = Vec::with_capacity(ordered_inputs.len());
        let mut heap = MinRankHeap::with_capacity(ordered_inputs.len());

        for meta in &ordered_inputs {
            let mut reader = RangeSstReader::new(meta, row_codec.clone(), &mut read_range)?;
            let rank = readers.len();
            if reader.advance(&mut read_range)? {
                readers.push(reader);
                heap.push(rank, &readers);
            } else {
                readers.push(reader);
            }
        }

        let target_bytes = self.config.target_sst_bytes.max(1024) as usize;
        let target_codec = self.config.compression_for_level(job.target_level);
        let target_pool_id = self.config.pool_id_for_level(job.target_level);
        let mut new_metas: Vec<SstMeta> = Vec::new();
        let mut next_id = self.manifest.next_sst_id;
        let mut builder = SstBuilder::with_options(
            self.config.block_size,
            self.config.bits_per_key,
            target_codec,
        )
        .with_row_codec(row_codec.clone());
        let mut last_key = Vec::new();

        while let Some(winner_rank) = heap.pop(&readers) {
            let emit = !(job.is_bottom_level && readers[winner_rank].is_tombstone());
            if emit {
                builder
                    .add_borrowed(
                        readers[winner_rank].current_key(),
                        readers[winner_rank].current_value_ref(),
                    )
                    .map_err(LsmError::from)?;
            }
            last_key.clear();
            last_key.extend_from_slice(readers[winner_rank].current_key());

            if readers[winner_rank].advance(&mut read_range)? {
                heap.push(winner_rank, &readers);
            }

            while let Some(&peek_rank) = heap.peek() {
                if readers[peek_rank].current_key() != last_key.as_slice() {
                    break;
                }
                let Some(dup_rank) = heap.pop(&readers) else {
                    break;
                };
                if readers[dup_rank].advance(&mut read_range)? {
                    heap.push(dup_rank, &readers);
                }
            }

            if emit && builder.estimated_bytes() >= target_bytes {
                let built = builder.finish().map_err(LsmError::from)?;
                let cid = alloc_chunk_id().map_err(StreamingCompactionError::Io)?;
                let (meta, bytes) = make_sst_meta(
                    next_id,
                    cid as u64,
                    (cid >> 64) as u64,
                    job.target_level as u32,
                    target_pool_id,
                    built,
                );
                next_id += 1;
                write_sst(&meta, &bytes).map_err(StreamingCompactionError::Io)?;
                drop(bytes);
                new_metas.push(meta);
                builder = SstBuilder::with_options(
                    self.config.block_size,
                    self.config.bits_per_key,
                    target_codec,
                )
                .with_row_codec(row_codec.clone());
            }
        }

        if !builder.is_empty() {
            let built = builder.finish().map_err(LsmError::from)?;
            let cid = alloc_chunk_id().map_err(StreamingCompactionError::Io)?;
            let (meta, bytes) = make_sst_meta(
                next_id,
                cid as u64,
                (cid >> 64) as u64,
                job.target_level as u32,
                target_pool_id,
                built,
            );
            next_id += 1;
            write_sst(&meta, &bytes).map_err(StreamingCompactionError::Io)?;
            drop(bytes);
            new_metas.push(meta);
        }

        let obsolete_ids: BTreeSet<u64> = job.input_ssts.iter().map(|m| m.sst_id).collect();
        assert_unique_compaction_chunk_ids_meta(&self.manifest, &new_metas, &obsolete_ids);

        let new_manifest = finalize_compaction_manifest(
            &self.manifest,
            cf_id,
            job,
            new_metas.iter(),
            &obsolete_ids,
            next_id,
        );

        Ok((new_metas, job.input_ssts.clone(), new_manifest))
    }

    /// Validate uniqueness invariants and apply a [`CompactionResult`] to CF `0`.
    pub fn apply_compaction(&mut self, result: &CompactionResult) {
        let obsolete_ids: BTreeSet<u64> =
            result.obsolete_ssts.iter().map(|m| m.sst_id).collect();
        assert_unique_compaction_chunk_ids(&self.manifest, &result.new_ssts, &obsolete_ids);
        self.commit_compaction_cf(0, result.new_manifest.clone(), &result.obsolete_ssts);
    }

    /// Commit a compaction for CF `0` whose new SSTables are durable and whose manifest
    /// CAS has succeeded.
    pub fn commit_compaction(&mut self, new_manifest: LsmManifest, obsolete_ssts: &[SstMeta]) {
        self.commit_compaction_cf(0, new_manifest, obsolete_ssts);
    }

    /// Commit a compaction for `cf_id`, evicting obsolete SSTs from caches.
    pub fn commit_compaction_cf(
        &mut self,
        cf_id: u32,
        new_manifest: LsmManifest,
        obsolete_ssts: &[SstMeta],
    ) {
        let obsolete_ids: BTreeSet<u64> = obsolete_ssts.iter().map(|m| m.sst_id).collect();
        let num_levels = self.config.num_levels;

        let target_is_dropped = self.pending_cf_drops.contains(&cf_id)
            || (cf_id != 0 && !self.manifest.extra_cfs.contains_key(&cf_id));
        if !target_is_dropped {
            let cur_levels = self.manifest.cf_levels_mut(cf_id, num_levels);
            let mut existing_ids: BTreeSet<u64> = BTreeSet::new();
            for level in cur_levels.iter_mut() {
                level.retain(|m| !obsolete_ids.contains(&m.sst_id));
                for m in level.iter() {
                    existing_ids.insert(m.sst_id);
                }
            }
            if let Some(new_levels) = new_manifest.cf_levels(cf_id) {
                let mut touched_levels: BTreeSet<usize> = BTreeSet::new();
                for (lvl_idx, level) in new_levels.iter().enumerate() {
                    for m in level {
                        if !obsolete_ids.contains(&m.sst_id) && existing_ids.insert(m.sst_id) {
                            if cur_levels.len() <= lvl_idx {
                                cur_levels.resize_with(lvl_idx + 1, Vec::new);
                            }
                            cur_levels[lvl_idx].push(m.clone());
                            touched_levels.insert(lvl_idx);
                        }
                    }
                }
                for lvl_idx in touched_levels {
                    if lvl_idx == 0 {
                        cur_levels[0].sort_by_key(|m| m.sst_id);
                    } else {
                        cur_levels[lvl_idx].sort_by(|a, b| a.min_key.cmp(&b.min_key));
                    }
                }
            }
        }

        self.manifest.next_sst_id = self.manifest.next_sst_id.max(new_manifest.next_sst_id);
        self.manifest.manifest_gen = self.manifest.manifest_gen.max(new_manifest.manifest_gen);
        self.manifest.wal_checkpoint_lsn = self
            .manifest
            .wal_checkpoint_lsn
            .max(new_manifest.wal_checkpoint_lsn);

        let drops: Vec<u32> = self.pending_cf_drops.iter().copied().collect();
        for dropped_cf in drops {
            self.manifest.drop_cf(dropped_cf);
        }
        for meta in obsolete_ssts {
            if let Some(ref sc) = self.shared_block_cache {
                let chunk_id = meta.chunk_id_128();
                sc.with_cache_mut(|c| c.evict_chunk(chunk_id));
            } else {
                self.block_cache.evict_sst(meta.sst_id);
            }
            self.meta_cache.remove(meta.sst_id);
        }
        self.meta_cache.compact_queues();
        self.cursor_sst_snapshots.clear();
        if cf_id == 0 {
            self.scan_state = None;
        }
    }
}

fn finalize_compaction_manifest<'a>(
    base: &LsmManifest,
    cf_id: u32,
    job: &CompactionJob,
    new_metas: impl IntoIterator<Item = &'a SstMeta>,
    obsolete_ids: &BTreeSet<u64>,
    next_sst_id: u64,
) -> LsmManifest {
    let mut new_manifest = base.clone();
    let min_levels = job.source_level.max(job.target_level) + 1;
    let levels = new_manifest.cf_levels_mut(cf_id, min_levels);
    for level in levels.iter_mut() {
        level.retain(|m| !obsolete_ids.contains(&m.sst_id));
    }
    for meta in new_metas {
        levels[job.target_level].push(meta.clone());
    }
    if job.target_level == 0 {
        levels[0].sort_by_key(|m| m.sst_id);
    } else {
        levels[job.target_level].sort_by(|a, b| a.min_key.cmp(&b.min_key));
    }
    new_manifest.next_sst_id = next_sst_id;
    new_manifest.manifest_gen += 1;
    new_manifest
}

trait KeyedReader {
    fn current_key(&self) -> &[u8];
}

/// Allocation-free binary min-heap of reader indices ordered by `(current_key, rank)`.
struct MinRankHeap {
    ranks: Vec<usize>,
}

impl MinRankHeap {
    fn with_capacity(cap: usize) -> Self {
        Self {
            ranks: Vec::with_capacity(cap),
        }
    }

    #[inline]
    fn peek(&self) -> Option<&usize> {
        self.ranks.first()
    }

    #[inline]
    fn cmp_ranks<R: KeyedReader>(a: usize, b: usize, readers: &[R]) -> Ordering {
        readers[a]
            .current_key()
            .cmp(readers[b].current_key())
            .then_with(|| a.cmp(&b))
    }

    fn push<R: KeyedReader>(&mut self, rank: usize, readers: &[R]) {
        let mut idx = self.ranks.len();
        self.ranks.push(rank);
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if Self::cmp_ranks(self.ranks[idx], self.ranks[parent], readers) == Ordering::Less {
                self.ranks.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    fn pop<R: KeyedReader>(&mut self, readers: &[R]) -> Option<usize> {
        if self.ranks.is_empty() {
            return None;
        }
        let top = self.ranks.swap_remove(0);
        let len = self.ranks.len();
        let mut idx = 0;
        loop {
            let left = 2 * idx + 1;
            let right = left + 1;
            let mut smallest = idx;
            if left < len
                && Self::cmp_ranks(self.ranks[left], self.ranks[smallest], readers)
                    == Ordering::Less
            {
                smallest = left;
            }
            if right < len
                && Self::cmp_ranks(self.ranks[right], self.ranks[smallest], readers)
                    == Ordering::Less
            {
                smallest = right;
            }
            if smallest == idx {
                break;
            }
            self.ranks.swap(idx, smallest);
            idx = smallest;
        }
        Some(top)
    }
}

fn make_sst_meta(
    sst_id: u64,
    chunk_id: u64,
    chunk_id_hi: u64,
    level: u32,
    pool_id: u32,
    built: SstBuildResult,
) -> (SstMeta, Vec<u8>) {
    let meta = SstMeta {
        sst_id,
        chunk_id,
        level,
        size_bytes: built.bytes.len() as u64,
        min_key: built.min_key,
        max_key: built.max_key,
        num_entries: built.num_entries,
        footer_off: built.footer_off,
        index_off: built.index_off,
        index_len: built.index_len,
        bloom_off: built.bloom_off,
        bloom_len: built.bloom_len,
        chunk_id_hi,
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: built.tombstone_count,
        pool_id,
    };
    (meta, built.bytes)
}

struct StreamingSstReader<'a> {
    bytes: &'a [u8],
    footer_start: usize,
    index: SstIndex,
    next_block_idx: usize,
    current_block: Option<SstBlock>,
    current_pax_values: Option<(Vec<u8>, Vec<u32>)>,
    block_cursor: usize,
    block_entry_idx: u32,
    key_buf: Vec<u8>,
    current_val_range: Option<(usize, usize)>,
    clamp_low: Option<&'a [u8]>,
    clamp_high: Option<&'a [u8]>,
    row_codec: Option<Arc<dyn RowCodec>>,
    done: bool,
}

impl<'a> StreamingSstReader<'a> {
    fn new(
        bytes: &'a [u8],
        clamp_low: Option<&'a [u8]>,
        clamp_high: Option<&'a [u8]>,
        row_codec: Option<Arc<dyn RowCodec>>,
    ) -> Result<Self, LsmError> {
        if bytes.len() < SST_FOOTER_SIZE {
            return Err(LsmError::Sst(SstError::Truncated));
        }
        let footer_start = bytes.len() - SST_FOOTER_SIZE;
        let footer = SstFooter::decode(&bytes[footer_start..])?;
        let idx_start = footer.index_off as usize;
        let idx_end = idx_start
            .checked_add(footer.index_len as usize)
            .ok_or(LsmError::Sst(SstError::Truncated))?;
        if idx_end > footer_start {
            return Err(LsmError::Sst(SstError::Truncated));
        }
        let index = SstIndex::decode(&bytes[idx_start..idx_end])?;
        let next_block_idx = match clamp_low {
            Some(lo) => index.find_block_idx(lo).unwrap_or(index.entries().len()),
            None => 0,
        };
        Ok(Self {
            bytes,
            footer_start,
            index,
            next_block_idx,
            current_block: None,
            current_pax_values: None,
            block_cursor: 0,
            block_entry_idx: 0,
            key_buf: Vec::new(),
            current_val_range: None,
            clamp_low,
            clamp_high,
            row_codec,
            done: false,
        })
    }

    #[inline]
    fn current_key(&self) -> &[u8] {
        &self.key_buf
    }

    #[inline]
    fn is_tombstone(&self) -> bool {
        self.current_val_range.is_none()
    }

    #[inline]
    fn current_value_ref(&self) -> ValueEntryRef<'_> {
        match (
            self.current_block.as_ref(),
            self.current_pax_values.as_ref(),
            self.current_val_range,
        ) {
            (_, Some((vals, _)), Some((start, end))) => ValueEntryRef::Put(&vals[start..end]),
            (Some(block), None, Some((start, end))) => {
                ValueEntryRef::Put(&block.decoded_values()[start..end])
            }
            _ => ValueEntryRef::Tombstone,
        }
    }

    fn advance(&mut self) -> Result<bool, LsmError> {
        if self.done {
            return Ok(false);
        }
        loop {
            if let Some(ref block) = self.current_block {
                while let Some((next_cur, raw_val_range)) = block.decode_entry_offsets_at(
                    self.block_cursor,
                    self.block_entry_idx,
                    &mut self.key_buf,
                ) {
                    let row_idx = self.block_entry_idx as usize;
                    self.block_cursor = next_cur;
                    self.block_entry_idx += 1;
                    let k = self.key_buf.as_slice();
                    if let Some(hi) = self.clamp_high {
                        if k >= hi {
                            self.done = true;
                            self.current_block = None;
                            self.current_pax_values = None;
                            self.current_val_range = None;
                            return Ok(false);
                        }
                    }
                    if let Some(lo) = self.clamp_low {
                        if k < lo {
                            continue;
                        }
                    }
                    self.current_val_range = if let Some((_, ref offs)) = self.current_pax_values {
                        block.live_index_for_row(row_idx).and_then(|live_idx| {
                            let s = *offs.get(live_idx)? as usize;
                            let e = *offs.get(live_idx + 1)? as usize;
                            Some((s, e))
                        })
                    } else {
                        raw_val_range
                    };
                    return Ok(true);
                }
                self.current_block = None;
                self.current_pax_values = None;
                self.current_val_range = None;
            }

            let idx_entries = self.index.entries();
            if self.next_block_idx >= idx_entries.len() {
                self.done = true;
                return Ok(false);
            }
            let ie = &idx_entries[self.next_block_idx];
            self.next_block_idx += 1;
            let b_start = ie.offset as usize;
            let b_end = b_start
                .checked_add(ie.len as usize)
                .ok_or(LsmError::Sst(SstError::Truncated))?;
            if b_end > self.footer_start {
                return Err(LsmError::Sst(SstError::Truncated));
            }
            let block = SstBlock::decode_with_codec_and_schemas(
                &self.bytes[b_start..b_end],
                self.row_codec.clone(),
                self.index.schemas(),
            )?;
            self.current_pax_values = if block.block_kind() == BlockKind::ColumnarPax {
                Some(block.materialize_pax_block()?)
            } else {
                None
            };
            self.current_block = Some(block);
            self.block_cursor = 0;
            self.block_entry_idx = 0;
            self.key_buf.clear();
        }
    }
}

impl<'a> KeyedReader for StreamingSstReader<'a> {
    #[inline]
    fn current_key(&self) -> &[u8] {
        &self.key_buf
    }
}

struct RangeSstReader<'a> {
    chunk_id: u128,
    footer_start: u64,
    index: SstIndex,
    next_block_idx: usize,
    current_block: Option<SstBlock>,
    current_pax_values: Option<(Vec<u8>, Vec<u32>)>,
    block_cursor: usize,
    block_entry_idx: u32,
    key_buf: Vec<u8>,
    current_val_range: Option<(usize, usize)>,
    clamp_low: Option<&'a [u8]>,
    clamp_high: Option<&'a [u8]>,
    row_codec: Option<Arc<dyn RowCodec>>,
    done: bool,
}

impl<'a> KeyedReader for RangeSstReader<'a> {
    #[inline]
    fn current_key(&self) -> &[u8] {
        &self.key_buf
    }
}

impl<'a> RangeSstReader<'a> {
    fn new<R, E>(
        meta: &'a SstMeta,
        row_codec: Option<Arc<dyn RowCodec>>,
        read_range: &mut R,
    ) -> Result<Self, StreamingCompactionError<E>>
    where
        R: FnMut(u128, u64, u32) -> Result<Vec<u8>, E>,
    {
        if meta.size_bytes < SST_FOOTER_SIZE as u64 {
            return Err(StreamingCompactionError::Lsm(LsmError::Sst(
                SstError::Truncated,
            )));
        }
        let chunk_id = meta.chunk_id_128();
        let footer_start = meta.size_bytes - SST_FOOTER_SIZE as u64;
        let footer_bytes = read_range(chunk_id, footer_start, SST_FOOTER_SIZE as u32)
            .map_err(StreamingCompactionError::Io)?;
        let footer = SstFooter::decode(&footer_bytes)
            .map_err(|e| StreamingCompactionError::Lsm(LsmError::Sst(e)))?;
        let idx_start = footer.index_off;
        let idx_end = idx_start
            .checked_add(footer.index_len as u64)
            .ok_or(StreamingCompactionError::Lsm(LsmError::Sst(
                SstError::Truncated,
            )))?;
        if idx_end > footer_start {
            return Err(StreamingCompactionError::Lsm(LsmError::Sst(
                SstError::Truncated,
            )));
        }
        let index_bytes = read_range(chunk_id, idx_start, footer.index_len)
            .map_err(StreamingCompactionError::Io)?;
        let index = SstIndex::decode(&index_bytes)
            .map_err(|e| StreamingCompactionError::Lsm(LsmError::Sst(e)))?;
        let clamp_low = meta.clamp_low.as_deref();
        let clamp_high = meta.clamp_high.as_deref();
        let next_block_idx = match clamp_low {
            Some(lo) => index.find_block_idx(lo).unwrap_or(index.entries().len()),
            None => 0,
        };
        Ok(Self {
            chunk_id,
            footer_start,
            index,
            next_block_idx,
            current_block: None,
            current_pax_values: None,
            block_cursor: 0,
            block_entry_idx: 0,
            key_buf: Vec::new(),
            current_val_range: None,
            clamp_low,
            clamp_high,
            row_codec,
            done: false,
        })
    }

    #[inline]
    fn is_tombstone(&self) -> bool {
        self.current_val_range.is_none()
    }

    #[inline]
    fn current_value_ref(&self) -> ValueEntryRef<'_> {
        match (
            self.current_block.as_ref(),
            self.current_pax_values.as_ref(),
            self.current_val_range,
        ) {
            (_, Some((vals, _)), Some((start, end))) => ValueEntryRef::Put(&vals[start..end]),
            (Some(block), None, Some((start, end))) => {
                ValueEntryRef::Put(&block.decoded_values()[start..end])
            }
            _ => ValueEntryRef::Tombstone,
        }
    }

    fn advance<R, E>(&mut self, read_range: &mut R) -> Result<bool, StreamingCompactionError<E>>
    where
        R: FnMut(u128, u64, u32) -> Result<Vec<u8>, E>,
    {
        if self.done {
            return Ok(false);
        }
        loop {
            if let Some(ref block) = self.current_block {
                while let Some((next_cur, raw_val_range)) = block.decode_entry_offsets_at(
                    self.block_cursor,
                    self.block_entry_idx,
                    &mut self.key_buf,
                ) {
                    let row_idx = self.block_entry_idx as usize;
                    self.block_cursor = next_cur;
                    self.block_entry_idx += 1;
                    let k = self.key_buf.as_slice();
                    if let Some(hi) = self.clamp_high {
                        if k >= hi {
                            self.done = true;
                            self.current_block = None;
                            self.current_pax_values = None;
                            self.current_val_range = None;
                            return Ok(false);
                        }
                    }
                    if let Some(lo) = self.clamp_low {
                        if k < lo {
                            continue;
                        }
                    }
                    self.current_val_range = if let Some((_, ref offs)) = self.current_pax_values {
                        block.live_index_for_row(row_idx).and_then(|live_idx| {
                            let s = *offs.get(live_idx)? as usize;
                            let e = *offs.get(live_idx + 1)? as usize;
                            Some((s, e))
                        })
                    } else {
                        raw_val_range
                    };
                    return Ok(true);
                }
                self.current_block = None;
                self.current_pax_values = None;
                self.current_val_range = None;
            }

            let idx_entries = self.index.entries();
            if self.next_block_idx >= idx_entries.len() {
                self.done = true;
                return Ok(false);
            }
            let ie = &idx_entries[self.next_block_idx];
            self.next_block_idx += 1;
            let b_start = ie.offset;
            let b_end = b_start
                .checked_add(ie.len as u64)
                .ok_or(StreamingCompactionError::Lsm(LsmError::Sst(
                    SstError::Truncated,
                )))?;
            if b_end > self.footer_start {
                return Err(StreamingCompactionError::Lsm(LsmError::Sst(
                    SstError::Truncated,
                )));
            }
            let block_bytes = read_range(self.chunk_id, b_start, ie.len)
                .map_err(StreamingCompactionError::Io)?;
            let block = SstBlock::decode_with_codec_and_schemas(
                &block_bytes,
                self.row_codec.clone(),
                self.index.schemas(),
            )
            .map_err(|e| StreamingCompactionError::Lsm(LsmError::Sst(e)))?;
            self.current_pax_values = if block.block_kind() == BlockKind::ColumnarPax {
                Some(
                    block
                        .materialize_pax_block()
                        .map_err(|e| StreamingCompactionError::Lsm(LsmError::Sst(e)))?,
                )
            } else {
                None
            };
            self.current_block = Some(block);
            self.block_cursor = 0;
            self.block_entry_idx = 0;
            self.key_buf.clear();
        }
    }
}

fn select_victim_sst(source_level: &[SstMeta], next_level: &[SstMeta]) -> SstMeta {
    let mut best_idx = 0usize;
    let mut best_tomb = -1.0f64;
    let mut best_overlap = f64::INFINITY;
    let mut best_id = u64::MAX;

    for (idx, candidate) in source_level.iter().enumerate() {
        let tomb = candidate.tombstone_ratio();
        let overlap_bytes: u64 = next_level
            .iter()
            .filter(|m| m.overlaps_meta(candidate))
            .map(|m| m.size_bytes)
            .sum();
        let overlap_ratio = overlap_bytes as f64 / candidate.size_bytes.max(1) as f64;

        let better = if (tomb - best_tomb).abs() > f64::EPSILON {
            tomb > best_tomb
        } else if (overlap_ratio - best_overlap).abs() > f64::EPSILON {
            overlap_ratio < best_overlap
        } else {
            candidate.sst_id < best_id
        };
        if better {
            best_idx = idx;
            best_tomb = tomb;
            best_overlap = overlap_ratio;
            best_id = candidate.sst_id;
        }
    }
    source_level[best_idx].clone()
}

fn has_overlap_below(
    levels: &[Vec<SstMeta>],
    level: usize,
    min_key: &[u8],
    max_key: &[u8],
    max_exclusive: bool,
) -> bool {
    for deeper in levels.iter().skip(level + 1) {
        if deeper
            .iter()
            .any(|m| m.overlaps_range_bound(min_key, max_key, max_exclusive))
        {
            return true;
        }
    }
    false
}

fn range_of(ssts: &[SstMeta]) -> Option<(Vec<u8>, Vec<u8>, bool)> {
    let mut iter = ssts.iter().filter(|m| !m.is_empty_effective_range());
    let first = match iter.next() {
        Some(m) => m,
        None => {
            let f = ssts.first()?;
            let (max_k, max_excl) = f.effective_max();
            return Some((f.effective_min().to_vec(), max_k.to_vec(), max_excl));
        }
    };
    let mut min_k = first.effective_min();
    let (mut max_k, mut max_excl) = first.effective_max();
    for meta in iter {
        let em = meta.effective_min();
        if em < min_k {
            min_k = em;
        }
        let (eh, eh_excl) = meta.effective_max();
        match eh.cmp(max_k) {
            Ordering::Greater => {
                max_k = eh;
                max_excl = eh_excl;
            }
            Ordering::Equal => {
                max_excl = max_excl && eh_excl;
            }
            Ordering::Less => {}
        }
    }
    Some((min_k.to_vec(), max_k.to_vec(), max_excl))
}

fn key_to_u64_prefix(key: &[u8], common_prefix_len: usize) -> u64 {
    let mut buf = [0u8; 8];
    let slice = if common_prefix_len < key.len() {
        &key[common_prefix_len..]
    } else {
        &[]
    };
    let n = slice.len().min(8);
    buf[..n].copy_from_slice(&slice[..n]);
    u64::from_be_bytes(buf)
}

fn estimate_key_span_waste(
    min_key: &[u8],
    max_key: &[u8],
    clamp_low: Option<&[u8]>,
    clamp_high: Option<&[u8]>,
) -> f64 {
    let mut common = 0usize;
    let max_common = min_key.len().min(max_key.len());
    while common < max_common && min_key[common] == max_key[common] {
        common += 1;
    }
    let full_lo = key_to_u64_prefix(min_key, common);
    let full_hi = key_to_u64_prefix(max_key, common);
    if full_hi <= full_lo {
        return 0.0;
    }
    let eff_lo = match clamp_low {
        Some(lo) if lo > min_key => key_to_u64_prefix(lo, common).clamp(full_lo, full_hi),
        _ => full_lo,
    };
    let eff_hi = match clamp_high {
        Some(hi) if hi <= max_key => key_to_u64_prefix(hi, common).clamp(full_lo, full_hi),
        _ => full_hi,
    };
    if eff_hi <= eff_lo {
        return 1.0;
    }
    let full_span = (full_hi - full_lo) as f64;
    let live_span = (eff_hi - eff_lo) as f64;
    (1.0 - (live_span / full_span)).clamp(0.0, 1.0)
}
