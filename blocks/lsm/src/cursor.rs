//! Bidirectional sans-IO cursor over an [`LsmEngine`] column family.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::manifest::SstMeta;
use crate::sstable::{next_prefix, ValueEntry};
use crate::{LsmEngine, LsmError};

/// Maximum distinct `NeedBlock` requests tracked per logical cursor step before
/// declaring a cycle.
pub const MAX_CURSOR_SEEN_BLOCKS: usize = 4096;

/// Step result returned by [`LsmCursor`] operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CursorStep {
    /// Operation completed (`Some((key, value))` for a live entry, or `None` at boundary).
    Ready(Option<(Vec<u8>, Vec<u8>)>),
    /// Caller must load the SSTable metadata region (index + Bloom) and call
    /// [`LsmEngine::on_meta_loaded`] before retrying.
    NeedMeta {
        /// SSTable identifier.
        sst_id: u64,
        /// Full 128-bit chunk identifier hosting the SSTable.
        chunk_id: u128,
        /// Byte offset of the metadata region.
        offset: u64,
        /// Byte length of the metadata region.
        len: u32,
    },
    /// Caller must load the SSTable data block and call
    /// [`LsmEngine::on_block_loaded`] before retrying.
    NeedBlock {
        /// SSTable identifier.
        sst_id: u64,
        /// Full 128-bit chunk identifier hosting the SSTable.
        chunk_id: u128,
        /// Byte offset of the data block.
        offset: u64,
        /// Byte length of the data block.
        len: u32,
    },
}

/// Bidirectional sans-IO iterator merging active MemTable, frozen MemTables,
/// L0 SSTables, and L1..Lk SSTables for a single column family.
///
/// Strictly enforces per-SST `[clamp_low, clamp_high)` bounds, deduplicates
/// identical keys (newest source wins), skips tombstones, and bumps S3-FIFO
/// `freq` on every block cache hit via `get_arc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingSeek {
    None,
    SeekGe,
    SeekLt,
    First,
    Last,
}

pub struct LsmCursor<'a> {
    engine: &'a mut LsmEngine,
    cf_id: u32,
    current_key: Vec<u8>,
    scratch_key: Vec<u8>,
    bound_key: Vec<u8>,
    valid: bool,
    sst_snapshot: Vec<SstMeta>,
    seen_blocks: BTreeSet<(u128, u64)>,
    pending_seek: PendingSeek,
}

enum BestCandidate {
    None,
    Found {
        key: Vec<u8>,
        rank: usize,
        entry: ValueEntry,
    },
}

impl BestCandidate {
    #[inline]
    fn key(&self) -> Option<&[u8]> {
        match self {
            BestCandidate::None => None,
            BestCandidate::Found { key, .. } => Some(key.as_slice()),
        }
    }

    #[inline]
    fn consider_forward(&mut self, key: &[u8], rank: usize, entry: &ValueEntry) {
        let replace = match self {
            BestCandidate::None => true,
            BestCandidate::Found {
                key: best_k,
                rank: best_r,
                ..
            } => match key.cmp(best_k.as_slice()) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Equal => rank < *best_r,
                std::cmp::Ordering::Greater => false,
            },
        };
        if replace {
            *self = BestCandidate::Found {
                key: key.to_vec(),
                rank,
                entry: entry.clone(),
            };
        }
    }

    #[inline]
    fn consider_forward_owned(&mut self, key: &[u8], rank: usize, entry: ValueEntry) {
        let replace = match self {
            BestCandidate::None => true,
            BestCandidate::Found {
                key: best_k,
                rank: best_r,
                ..
            } => match key.cmp(best_k.as_slice()) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Equal => rank < *best_r,
                std::cmp::Ordering::Greater => false,
            },
        };
        if replace {
            *self = BestCandidate::Found {
                key: key.to_vec(),
                rank,
                entry,
            };
        }
    }

    #[inline]
    fn consider_reverse(&mut self, key: &[u8], rank: usize, entry: &ValueEntry) {
        let replace = match self {
            BestCandidate::None => true,
            BestCandidate::Found {
                key: best_k,
                rank: best_r,
                ..
            } => match key.cmp(best_k.as_slice()) {
                std::cmp::Ordering::Greater => true,
                std::cmp::Ordering::Equal => rank < *best_r,
                std::cmp::Ordering::Less => false,
            },
        };
        if replace {
            *self = BestCandidate::Found {
                key: key.to_vec(),
                rank,
                entry: entry.clone(),
            };
        }
    }

    #[inline]
    fn consider_reverse_owned(&mut self, key: &[u8], rank: usize, entry: ValueEntry) {
        let replace = match self {
            BestCandidate::None => true,
            BestCandidate::Found {
                key: best_k,
                rank: best_r,
                ..
            } => match key.cmp(best_k.as_slice()) {
                std::cmp::Ordering::Greater => true,
                std::cmp::Ordering::Equal => rank < *best_r,
                std::cmp::Ordering::Less => false,
            },
        };
        if replace {
            *self = BestCandidate::Found {
                key: key.to_vec(),
                rank,
                entry,
            };
        }
    }
}

impl<'a> LsmCursor<'a> {
    pub(crate) fn new(engine: &'a mut LsmEngine, cf_id: u32) -> Self {
        let mut sst_snapshot = Vec::new();
        if let Some(levels) = engine.manifest().cf_levels(cf_id) {
            if let Some(l0) = levels.first() {
                let mut l0_sorted: Vec<SstMeta> = l0.clone();
                l0_sorted.sort_by_key(|a| std::cmp::Reverse(a.sst_id));
                sst_snapshot.extend(l0_sorted);
            }
            for level in levels.iter().skip(1) {
                sst_snapshot.extend(level.iter().cloned());
            }
        }
        Self {
            engine,
            cf_id,
            current_key: Vec::new(),
            scratch_key: Vec::new(),
            bound_key: Vec::new(),
            valid: false,
            sst_snapshot,
            seen_blocks: BTreeSet::new(),
            pending_seek: PendingSeek::None,
        }
    }

    /// Clear the internal `NeedBlock` cycle-detection set.
    pub fn reset_seen_blocks(&mut self) {
        self.seen_blocks.clear();
        self.pending_seek = PendingSeek::None;
    }

    fn record_need_block(
        &mut self,
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    ) -> Result<CursorStep, LsmError> {
        if self.seen_blocks.len() >= MAX_CURSOR_SEEN_BLOCKS
            || !self.seen_blocks.insert((chunk_id, offset))
        {
            return Err(LsmError::BlockCycle {
                sst_id,
                chunk_id,
                offset,
            });
        }
        Ok(CursorStep::NeedBlock {
            sst_id,
            chunk_id,
            offset,
            len,
        })
    }

    /// Position at the first live key `>= key`.
    pub fn seek_ge(&mut self, key: &[u8]) -> Result<CursorStep, LsmError> {
        if self.pending_seek != PendingSeek::SeekGe || self.bound_key.as_slice() != key {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::SeekGe;
        }
        self.bound_key.clear();
        self.bound_key.extend_from_slice(key);
        self.step_forward_with_bound(true, false)
    }

    /// Position at the last live key strictly `< key`.
    pub fn seek_lt(&mut self, key: &[u8]) -> Result<CursorStep, LsmError> {
        if self.pending_seek != PendingSeek::SeekLt || self.bound_key.as_slice() != key {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::SeekLt;
        }
        self.bound_key.clear();
        self.bound_key.extend_from_slice(key);
        self.step_reverse_with_bound(true, true)
    }

    /// Position at the smallest live key in the column family.
    pub fn first(&mut self) -> Result<CursorStep, LsmError> {
        if self.pending_seek != PendingSeek::First {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::First;
        }
        self.step_forward_with_bound(false, false)
    }

    /// Position at the largest live key in the column family.
    pub fn last(&mut self) -> Result<CursorStep, LsmError> {
        if self.pending_seek != PendingSeek::Last {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::Last;
        }
        self.step_reverse_with_bound(false, false)
    }

    /// Advance to the next live key strictly greater than the current position.
    pub fn next(&mut self) -> Result<CursorStep, LsmError> {
        if !self.valid {
            return Ok(CursorStep::Ready(None));
        }
        self.pending_seek = PendingSeek::None;
        self.bound_key.clear();
        self.bound_key.extend_from_slice(&self.current_key);
        self.step_forward_with_bound(true, true)
    }

    /// Retreat to the previous live key strictly less than the current position.
    pub fn prev(&mut self) -> Result<CursorStep, LsmError> {
        if !self.valid {
            return Ok(CursorStep::Ready(None));
        }
        self.pending_seek = PendingSeek::None;
        self.bound_key.clear();
        self.bound_key.extend_from_slice(&self.current_key);
        self.step_reverse_with_bound(true, true)
    }

    /// Jump directly to the first live key `>= next_prefix(&current_key[..prefix_len])`
    /// using SST index binary search.
    pub fn seek_next_prefix(&mut self, prefix_len: usize) -> Result<CursorStep, LsmError> {
        if !self.valid {
            return Ok(CursorStep::Ready(None));
        }
        self.pending_seek = PendingSeek::None;
        let plen = prefix_len.min(self.current_key.len());
        self.scratch_key.clear();
        self.scratch_key.extend_from_slice(&self.current_key[..plen]);
        let Some(upper) = next_prefix(&self.scratch_key) else {
            self.valid = false;
            return Ok(CursorStep::Ready(None));
        };
        self.bound_key = upper;
        self.step_forward_with_bound(true, false)
    }

    fn step_forward_with_bound(
        &mut self,
        mut has_bound: bool,
        mut is_excluded: bool,
    ) -> Result<CursorStep, LsmError> {
        let mut candidate_key = Vec::new();
        loop {
            let bound: Bound<&[u8]> = if !has_bound {
                Bound::Unbounded
            } else if is_excluded {
                Bound::Excluded(self.bound_key.as_slice())
            } else {
                Bound::Included(self.bound_key.as_slice())
            };
            let mut best = BestCandidate::None;
            let mut rank = 0usize;

            // 1. Active MemTable.
            if let Some(active) = self.engine.active_memtable_for_cf(self.cf_id) {
                if let Some((k, v)) = first_in_btree(active, bound) {
                    best.consider_forward(k.as_slice(), rank, v);
                }
            }
            rank += 1;

            // 2. Frozen MemTables (newest to oldest).
            if let Some(frozen_list) = self.engine.frozen_memtables_for_cf(self.cf_id) {
                for frozen in frozen_list.iter().rev() {
                    if let Some((k, v)) = first_in_btree(&frozen.entries, bound) {
                        best.consider_forward(k.as_slice(), rank, v);
                    }
                    rank += 1;
                }
            }

            // 3. SSTables (L0 newest-first, then L1..Lk).
            for meta in &self.sst_snapshot {
                if meta.is_empty_effective_range() {
                    rank += 1;
                    continue;
                }
                if has_bound {
                    let bk = self.bound_key.as_slice();
                    if meta.clamp_high.as_deref().is_some_and(|hi| hi <= bk) {
                        rank += 1;
                        continue;
                    }
                    if is_excluded {
                        if meta.max_key.as_slice() <= bk {
                            rank += 1;
                            continue;
                        }
                    } else if meta.max_key.as_slice() < bk {
                        rank += 1;
                        continue;
                    }
                }
                if let Some(best_k) = best.key() {
                    if meta.effective_min() > best_k {
                        rank += 1;
                        continue;
                    }
                }

                // Clone index lookup plan via cached Arc metadata (bumps meta freq).
                let Some(cached_meta) = self.engine.cached_meta_arc(meta.sst_id) else {
                    let (offset, len) = meta.meta_region();
                    return Ok(CursorStep::NeedMeta {
                        sst_id: meta.sst_id,
                        chunk_id: meta.chunk_id_128(),
                        offset,
                        len,
                    });
                };

                let search_start = if has_bound && self.bound_key.as_slice() > meta.effective_min()
                {
                    self.bound_key.as_slice()
                } else {
                    meta.effective_min()
                };
                let entries = cached_meta.index.entries();
                let Some(start_idx) = cached_meta.index.find_block_idx(search_start) else {
                    rank += 1;
                    continue;
                };

                for idx in start_idx..entries.len() {
                    if idx > start_idx {
                        let prev_last = entries[idx - 1].last_key.as_slice();
                        if meta.clamp_high.as_deref().is_some_and(|hi| prev_last >= hi) {
                            break;
                        }
                        if let Some(best_k) = best.key() {
                            if prev_last > best_k {
                                break;
                            }
                        }
                    }
                    let ie = &entries[idx];
                    // Use get_arc so S3-FIFO freq is bumped on every cursor block hit.
                    let Some(block) =
                        self.engine
                            .get_block_arc(meta.chunk_id_128(), meta.sst_id, ie.offset)
                    else {
                        return self.record_need_block(
                            meta.sst_id,
                            meta.chunk_id_128(),
                            ie.offset,
                            ie.len,
                        );
                    };
                    if let Some(entry) = block.first_entry_ge(
                        bound,
                        meta.clamp_low.as_deref(),
                        meta.clamp_high.as_deref(),
                        &mut candidate_key,
                    ) {
                        best.consider_forward_owned(candidate_key.as_slice(), rank, entry);
                        break;
                    }
                }
                rank += 1;
            }

            match best {
                BestCandidate::None => {
                    self.valid = false;
                    self.seen_blocks.clear();
                    self.pending_seek = PendingSeek::None;
                    return Ok(CursorStep::Ready(None));
                }
                BestCandidate::Found {
                    key,
                    entry: ValueEntry::Tombstone,
                    ..
                } => {
                    self.bound_key = key;
                    has_bound = true;
                    is_excluded = true;
                }
                BestCandidate::Found {
                    key,
                    entry: ValueEntry::Put(value),
                    ..
                } => {
                    self.current_key.clear();
                    self.current_key.extend_from_slice(&key);
                    self.valid = true;
                    self.seen_blocks.clear();
                    self.pending_seek = PendingSeek::None;
                    return Ok(CursorStep::Ready(Some((key, value))));
                }
            }
        }
    }

    fn step_reverse_with_bound(
        &mut self,
        mut has_bound: bool,
        mut is_excluded: bool,
    ) -> Result<CursorStep, LsmError> {
        let mut candidate_key = Vec::new();
        loop {
            let bound: Bound<&[u8]> = if !has_bound {
                Bound::Unbounded
            } else if is_excluded {
                Bound::Excluded(self.bound_key.as_slice())
            } else {
                Bound::Included(self.bound_key.as_slice())
            };
            let mut best = BestCandidate::None;
            let mut rank = 0usize;

            // 1. Active MemTable.
            if let Some(active) = self.engine.active_memtable_for_cf(self.cf_id) {
                if let Some((k, v)) = last_in_btree(active, bound) {
                    best.consider_reverse(k.as_slice(), rank, v);
                }
            }
            rank += 1;

            // 2. Frozen MemTables (newest to oldest).
            if let Some(frozen_list) = self.engine.frozen_memtables_for_cf(self.cf_id) {
                for frozen in frozen_list.iter().rev() {
                    if let Some((k, v)) = last_in_btree(&frozen.entries, bound) {
                        best.consider_reverse(k.as_slice(), rank, v);
                    }
                    rank += 1;
                }
            }

            // 3. SSTables (L0 newest-first, then L1..Lk).
            for meta in &self.sst_snapshot {
                if meta.is_empty_effective_range() {
                    rank += 1;
                    continue;
                }
                if has_bound {
                    let bk = self.bound_key.as_slice();
                    if is_excluded {
                        if meta.effective_min() >= bk {
                            rank += 1;
                            continue;
                        }
                    } else if meta.effective_min() > bk {
                        rank += 1;
                        continue;
                    }
                }
                if let Some(best_k) = best.key() {
                    if meta.max_key.as_slice() < best_k {
                        rank += 1;
                        continue;
                    }
                    if meta.clamp_high.as_deref().is_some_and(|hi| hi <= best_k) {
                        rank += 1;
                        continue;
                    }
                }

                let Some(cached_meta) = self.engine.cached_meta_arc(meta.sst_id) else {
                    let (offset, len) = meta.meta_region();
                    return Ok(CursorStep::NeedMeta {
                        sst_id: meta.sst_id,
                        chunk_id: meta.chunk_id_128(),
                        offset,
                        len,
                    });
                };

                let entries = cached_meta.index.entries();
                if entries.is_empty() {
                    rank += 1;
                    continue;
                }

                let bound_opt = if has_bound {
                    Some(self.bound_key.as_slice())
                } else {
                    None
                };
                let upper_hint: Option<&[u8]> = match (bound_opt, meta.clamp_high.as_deref()) {
                    (Some(bk), Some(hi)) => Some(if hi < bk { hi } else { bk }),
                    (Some(bk), None) => Some(bk),
                    (None, Some(hi)) => Some(hi),
                    (None, None) => None,
                };
                let start_idx = match upper_hint {
                    Some(uh) => cached_meta
                        .index
                        .find_block_idx(uh)
                        .unwrap_or(entries.len() - 1),
                    None => entries.len() - 1,
                };

                let mut idx = start_idx;
                loop {
                    let ie = &entries[idx];
                    if meta
                        .clamp_low
                        .as_deref()
                        .is_some_and(|lo| ie.last_key.as_slice() < lo)
                    {
                        break;
                    }
                    if let Some(best_k) = best.key() {
                        if ie.last_key.as_slice() < best_k {
                            break;
                        }
                    }
                    let Some(block) =
                        self.engine
                            .get_block_arc(meta.chunk_id_128(), meta.sst_id, ie.offset)
                    else {
                        return self.record_need_block(
                            meta.sst_id,
                            meta.chunk_id_128(),
                            ie.offset,
                            ie.len,
                        );
                    };
                    if let Some(entry) = block.last_entry_le(
                        bound,
                        meta.clamp_low.as_deref(),
                        meta.clamp_high.as_deref(),
                        &mut candidate_key,
                    ) {
                        best.consider_reverse_owned(candidate_key.as_slice(), rank, entry);
                        break;
                    }
                    if idx == 0 {
                        break;
                    }
                    idx -= 1;
                }
                rank += 1;
            }

            match best {
                BestCandidate::None => {
                    self.valid = false;
                    self.seen_blocks.clear();
                    self.pending_seek = PendingSeek::None;
                    return Ok(CursorStep::Ready(None));
                }
                BestCandidate::Found {
                    key,
                    entry: ValueEntry::Tombstone,
                    ..
                } => {
                    self.bound_key = key;
                    has_bound = true;
                    is_excluded = true;
                }
                BestCandidate::Found {
                    key,
                    entry: ValueEntry::Put(value),
                    ..
                } => {
                    self.current_key.clear();
                    self.current_key.extend_from_slice(&key);
                    self.valid = true;
                    self.seen_blocks.clear();
                    self.pending_seek = PendingSeek::None;
                    return Ok(CursorStep::Ready(Some((key, value))));
                }
            }
        }
    }
}

fn first_in_btree<'a>(
    map: &'a BTreeMap<Vec<u8>, ValueEntry>,
    bound: Bound<&[u8]>,
) -> Option<(&'a Vec<u8>, &'a ValueEntry)> {
    map.range::<[u8], _>((bound, Bound::Unbounded)).next()
}

fn last_in_btree<'a>(
    map: &'a BTreeMap<Vec<u8>, ValueEntry>,
    bound: Bound<&[u8]>,
) -> Option<(&'a Vec<u8>, &'a ValueEntry)> {
    map.range::<[u8], _>((Bound::Unbounded, bound)).next_back()
}
