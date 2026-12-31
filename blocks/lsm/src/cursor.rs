//! Bidirectional sans-IO cursor over an [`LsmEngine`] column family.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use crate::manifest::SstMeta;
use crate::sstable::{next_prefix, ValueEntry};
use crate::{LsmEngine, LsmError};

/// Maximum distinct `NeedBlock` requests tracked per logical cursor step before
/// declaring a cycle.
pub const MAX_CURSOR_SEEN_BLOCKS: usize = 4096;

/// Snapshot of SSTable metadata grouped for fast cursor traversal.
///
/// L0 SSTables may overlap and are stored newest-first. Each `L1+` level is
/// disjoint and sorted by `min_key`, enabling `O(log N)` binary search.
pub(crate) struct CursorSstSnapshot {
    pub(crate) l0: Vec<SstMeta>,
    pub(crate) levels: Vec<Vec<SstMeta>>,
}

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

/// Borrowed key-value entry returned by [`LsmCursor`]'s zero-copy API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CursorEntryRef<'a> {
    /// Borrowed key bytes.
    pub key: &'a [u8],
    /// Borrowed value bytes.
    pub value: &'a [u8],
}

/// Borrowed step result returned by [`LsmCursor`]'s zero-copy API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorStepRef<'a> {
    /// Operation completed (`Some(entry)` for a live entry, or `None` at boundary).
    Ready(Option<CursorEntryRef<'a>>),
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

enum RawStep {
    Ready(bool),
    NeedMeta {
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    },
    NeedBlock {
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingSeek {
    None,
    SeekGe,
    SeekLt,
    First,
    Last,
}

#[derive(Clone)]
enum SourceHead {
    Unprobed,
    Deferred(Vec<u8>),
    Exhausted,
    Ready { key: Vec<u8>, entry: ValueEntry },
}

impl SourceHead {
    #[inline]
    fn key(&self) -> Option<&[u8]> {
        match self {
            SourceHead::Ready { key, .. } => Some(key.as_slice()),
            _ => None,
        }
    }
}

/// Bidirectional sans-IO iterator merging active MemTable, frozen MemTables,
/// L0 SSTables, and disjoint `L1..Lk` SSTables for a single column family.
///
/// Strictly enforces per-SST `[clamp_low, clamp_high)` bounds, deduplicates
/// identical keys (newest source wins), skips tombstones, and bumps S3-FIFO
/// `freq` on every block cache hit via `get_arc`.
pub struct LsmCursor<'a> {
    engine: &'a mut LsmEngine,
    cf_id: u32,
    current_key: Vec<u8>,
    current_val_buf: Vec<u8>,
    scratch_key: Vec<u8>,
    bound_key: Vec<u8>,
    valid: bool,
    sst_snapshot: Arc<CursorSstSnapshot>,
    seen_blocks: BTreeSet<(u128, u64)>,
    pending_seek: PendingSeek,
    heads: Vec<SourceHead>,
    sst_probes: u64,
}

enum ProbeResult {
    None,
    Pruned(Vec<u8>),
    Found(bool),
    NeedMeta {
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    },
    NeedBlock {
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    },
}

impl<'a> LsmCursor<'a> {
    pub(crate) fn new(engine: &'a mut LsmEngine, cf_id: u32) -> Self {
        let sst_snapshot = engine.cursor_sst_snapshot(cf_id);
        Self {
            engine,
            cf_id,
            current_key: Vec::new(),
            current_val_buf: Vec::new(),
            scratch_key: Vec::new(),
            bound_key: Vec::new(),
            valid: false,
            sst_snapshot,
            seen_blocks: BTreeSet::new(),
            pending_seek: PendingSeek::None,
            heads: Vec::new(),
            sst_probes: 0,
        }
    }

    /// Number of SSTable inspections performed since this cursor was created.
    pub fn sst_probes(&self) -> u64 {
        self.sst_probes
    }

    /// Return `true` if the cursor currently rests on a live key-value entry.
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    /// Borrow the current live key, if valid.
    pub fn current_key(&self) -> Option<&[u8]> {
        if self.valid {
            Some(&self.current_key)
        } else {
            None
        }
    }

    /// Borrow the current live key-value entry, if valid.
    pub fn current_ref(&self) -> Option<CursorEntryRef<'_>> {
        if self.valid {
            Some(CursorEntryRef {
                key: &self.current_key,
                value: &self.current_val_buf,
            })
        } else {
            None
        }
    }

    fn finish_step_ref(&self, step: RawStep) -> CursorStepRef<'_> {
        match step {
            RawStep::Ready(true) => CursorStepRef::Ready(Some(CursorEntryRef {
                key: &self.current_key,
                value: &self.current_val_buf,
            })),
            RawStep::Ready(false) => CursorStepRef::Ready(None),
            RawStep::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => CursorStepRef::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            },
            RawStep::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => CursorStepRef::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            },
        }
    }

    fn finish_step_owned(&self, step: RawStep) -> CursorStep {
        match step {
            RawStep::Ready(true) => {
                CursorStep::Ready(Some((self.current_key.clone(), self.current_val_buf.clone())))
            }
            RawStep::Ready(false) => CursorStep::Ready(None),
            RawStep::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => CursorStep::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            },
            RawStep::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => CursorStep::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            },
        }
    }

    fn record_need_block(
        &mut self,
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    ) -> Result<RawStep, LsmError> {
        if !self.seen_blocks.insert((chunk_id, offset))
            || self.seen_blocks.len() > MAX_CURSOR_SEEN_BLOCKS
        {
            return Err(LsmError::BlockCycle {
                sst_id,
                chunk_id,
                offset,
            });
        }
        Ok(RawStep::NeedBlock {
            sst_id,
            chunk_id,
            offset,
            len,
        })
    }

    fn seek_ge_raw(&mut self, key: &[u8]) -> Result<RawStep, LsmError> {
        if self.pending_seek != PendingSeek::SeekGe || self.bound_key.as_slice() != key {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::SeekGe;
        }
        self.bound_key.clear();
        self.bound_key.extend_from_slice(key);
        self.step_forward_with_bound(true, false)
    }

    fn seek_lt_raw(&mut self, key: &[u8]) -> Result<RawStep, LsmError> {
        if self.pending_seek != PendingSeek::SeekLt || self.bound_key.as_slice() != key {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::SeekLt;
        }
        self.bound_key.clear();
        self.bound_key.extend_from_slice(key);
        self.step_reverse_with_bound(true, true)
    }

    fn first_raw(&mut self) -> Result<RawStep, LsmError> {
        if self.pending_seek != PendingSeek::First {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::First;
        }
        self.step_forward_with_bound(false, false)
    }

    fn last_raw(&mut self) -> Result<RawStep, LsmError> {
        if self.pending_seek != PendingSeek::Last {
            self.seen_blocks.clear();
            self.pending_seek = PendingSeek::Last;
        }
        self.step_reverse_with_bound(false, false)
    }

    fn next_raw(&mut self) -> Result<RawStep, LsmError> {
        if !self.valid {
            return Ok(RawStep::Ready(false));
        }
        self.pending_seek = PendingSeek::None;
        self.bound_key.clear();
        self.bound_key.extend_from_slice(&self.current_key);
        self.step_forward_with_bound(true, true)
    }

    fn prev_raw(&mut self) -> Result<RawStep, LsmError> {
        if !self.valid {
            return Ok(RawStep::Ready(false));
        }
        self.pending_seek = PendingSeek::None;
        self.bound_key.clear();
        self.bound_key.extend_from_slice(&self.current_key);
        self.step_reverse_with_bound(true, true)
    }

    /// Position at the first live key `>= key`, borrowing from cursor scratch buffers.
    pub fn seek_ge_ref(&mut self, key: &[u8]) -> Result<CursorStepRef<'_>, LsmError> {
        let step = self.seek_ge_raw(key)?;
        Ok(self.finish_step_ref(step))
    }

    /// Position at the last live key strictly `< key`, borrowing from cursor scratch buffers.
    pub fn seek_lt_ref(&mut self, key: &[u8]) -> Result<CursorStepRef<'_>, LsmError> {
        let step = self.seek_lt_raw(key)?;
        Ok(self.finish_step_ref(step))
    }

    /// Position at the smallest live key in the column family, borrowing from cursor scratch buffers.
    pub fn first_ref(&mut self) -> Result<CursorStepRef<'_>, LsmError> {
        let step = self.first_raw()?;
        Ok(self.finish_step_ref(step))
    }

    /// Position at the largest live key in the column family, borrowing from cursor scratch buffers.
    pub fn last_ref(&mut self) -> Result<CursorStepRef<'_>, LsmError> {
        let step = self.last_raw()?;
        Ok(self.finish_step_ref(step))
    }

    /// Advance to the next live key strictly greater than the current position, borrowing from cursor scratch buffers.
    pub fn next_ref(&mut self) -> Result<CursorStepRef<'_>, LsmError> {
        let step = self.next_raw()?;
        Ok(self.finish_step_ref(step))
    }

    /// Retreat to the previous live key strictly less than the current position, borrowing from cursor scratch buffers.
    pub fn prev_ref(&mut self) -> Result<CursorStepRef<'_>, LsmError> {
        let step = self.prev_raw()?;
        Ok(self.finish_step_ref(step))
    }

    /// Position at the first live key `>= key`.
    pub fn seek_ge(&mut self, key: &[u8]) -> Result<CursorStep, LsmError> {
        let step = self.seek_ge_raw(key)?;
        Ok(self.finish_step_owned(step))
    }

    /// Position at the last live key strictly `< key`.
    pub fn seek_lt(&mut self, key: &[u8]) -> Result<CursorStep, LsmError> {
        let step = self.seek_lt_raw(key)?;
        Ok(self.finish_step_owned(step))
    }

    /// Position at the smallest live key in the column family.
    pub fn first(&mut self) -> Result<CursorStep, LsmError> {
        let step = self.first_raw()?;
        Ok(self.finish_step_owned(step))
    }

    /// Position at the largest live key in the column family.
    pub fn last(&mut self) -> Result<CursorStep, LsmError> {
        let step = self.last_raw()?;
        Ok(self.finish_step_owned(step))
    }

    /// Advance to the next live key strictly greater than the current position.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<CursorStep, LsmError> {
        let step = self.next_raw()?;
        Ok(self.finish_step_owned(step))
    }

    /// Retreat to the previous live key strictly less than the current position.
    pub fn prev(&mut self) -> Result<CursorStep, LsmError> {
        let step = self.prev_raw()?;
        Ok(self.finish_step_owned(step))
    }

    /// Jump directly to the first live key `>= next_prefix(&current_key[..prefix_len])`.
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
        let step = self.step_forward_with_bound(true, false)?;
        Ok(self.finish_step_owned(step))
    }

    fn probe_sst_forward(
        &mut self,
        meta: &SstMeta,
        has_bound: bool,
        is_excluded: bool,
        best_key: Option<&[u8]>,
        candidate_key: &mut Vec<u8>,
        candidate_val: &mut Vec<u8>,
    ) -> ProbeResult {
        if meta.is_empty_effective_range() {
            return ProbeResult::None;
        }
        if has_bound {
            let bk = self.bound_key.as_slice();
            if meta.clamp_high.as_deref().is_some_and(|hi| hi <= bk) {
                return ProbeResult::None;
            }
            if is_excluded {
                if meta.max_key.as_slice() <= bk {
                    return ProbeResult::None;
                }
            } else if meta.max_key.as_slice() < bk {
                return ProbeResult::None;
            }
        }
        if let Some(best_k) = best_key {
            if meta.effective_min() > best_k {
                return ProbeResult::Pruned(meta.effective_min().to_vec());
            }
        }
        self.sst_probes = self.sst_probes.saturating_add(1);
        let Some(cached_meta) = self.engine.cached_meta_arc(meta.sst_id) else {
            let (offset, len) = meta.meta_region();
            return ProbeResult::NeedMeta {
                sst_id: meta.sst_id,
                chunk_id: meta.chunk_id_128(),
                offset,
                len,
            };
        };

        let search_start = if has_bound && self.bound_key.as_slice() > meta.effective_min() {
            self.bound_key.as_slice()
        } else {
            meta.effective_min()
        };
        let entries = cached_meta.index.entries();
        let Some(start_idx) = cached_meta.index.find_block_idx(search_start) else {
            return ProbeResult::None;
        };
        let bound = if !has_bound {
            Bound::Unbounded
        } else if is_excluded {
            Bound::Excluded(self.bound_key.as_slice())
        } else {
            Bound::Included(self.bound_key.as_slice())
        };

        for idx in start_idx..entries.len() {
            if idx > start_idx {
                let prev_last = entries[idx - 1].last_key.as_slice();
                if meta.clamp_high.as_deref().is_some_and(|hi| prev_last >= hi) {
                    break;
                }
                if let Some(best_k) = best_key {
                    if prev_last > best_k {
                        return ProbeResult::Pruned(prev_last.to_vec());
                    }
                }
            }
            let ie = &entries[idx];
            let Some(block) =
                self.engine
                    .get_block_arc(meta.chunk_id_128(), meta.sst_id, ie.offset)
            else {
                return ProbeResult::NeedBlock {
                    sst_id: meta.sst_id,
                    chunk_id: meta.chunk_id_128(),
                    offset: ie.offset,
                    len: ie.len,
                };
            };
            if let Some(is_live) = block.first_entry_ge_into_buf(
                bound,
                meta.clamp_low.as_deref(),
                meta.clamp_high.as_deref(),
                candidate_key,
                candidate_val,
            ) {
                return ProbeResult::Found(is_live);
            }
        }
        ProbeResult::None
    }

    fn probe_sst_reverse(
        &mut self,
        meta: &SstMeta,
        has_bound: bool,
        is_excluded: bool,
        best_key: Option<&[u8]>,
        candidate_key: &mut Vec<u8>,
        candidate_val: &mut Vec<u8>,
    ) -> ProbeResult {
        if meta.is_empty_effective_range() {
            return ProbeResult::None;
        }
        if has_bound {
            let bk = self.bound_key.as_slice();
            if meta.clamp_low.as_deref().is_some_and(|lo| {
                if is_excluded {
                    lo >= bk
                } else {
                    lo > bk
                }
            }) {
                return ProbeResult::None;
            }
            if is_excluded {
                if meta.min_key.as_slice() >= bk {
                    return ProbeResult::None;
                }
            } else if meta.min_key.as_slice() > bk {
                return ProbeResult::None;
            }
        }
        if let Some(best_k) = best_key {
            if meta.max_key.as_slice() < best_k {
                return ProbeResult::Pruned(meta.max_key.clone());
            }
            if let Some(hi) = meta.clamp_high.as_deref() {
                if hi <= best_k {
                    return ProbeResult::Pruned(hi.to_vec());
                }
            }
        }
        self.sst_probes = self.sst_probes.saturating_add(1);
        let Some(cached_meta) = self.engine.cached_meta_arc(meta.sst_id) else {
            let (offset, len) = meta.meta_region();
            return ProbeResult::NeedMeta {
                sst_id: meta.sst_id,
                chunk_id: meta.chunk_id_128(),
                offset,
                len,
            };
        };

        let entries = cached_meta.index.entries();
        if entries.is_empty() {
            return ProbeResult::None;
        }
        let bound = if !has_bound {
            Bound::Unbounded
        } else if is_excluded {
            Bound::Excluded(self.bound_key.as_slice())
        } else {
            Bound::Included(self.bound_key.as_slice())
        };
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
            if let Some(best_k) = best_key {
                if ie.last_key.as_slice() < best_k {
                    return ProbeResult::Pruned(ie.last_key.clone());
                }
            }
            let Some(block) =
                self.engine
                    .get_block_arc(meta.chunk_id_128(), meta.sst_id, ie.offset)
            else {
                return ProbeResult::NeedBlock {
                    sst_id: meta.sst_id,
                    chunk_id: meta.chunk_id_128(),
                    offset: ie.offset,
                    len: ie.len,
                };
            };
            if let Some(is_live) = block.last_entry_le_into_buf(
                bound,
                meta.clamp_low.as_deref(),
                meta.clamp_high.as_deref(),
                &mut self.scratch_key,
                candidate_key,
                candidate_val,
            ) {
                return ProbeResult::Found(is_live);
            }
            if idx == 0 {
                break;
            }
            idx -= 1;
        }
        ProbeResult::None
    }

    fn step_forward_with_bound(
        &mut self,
        mut has_bound: bool,
        mut is_excluded: bool,
    ) -> Result<RawStep, LsmError> {
        let mut candidate_key = Vec::new();
        let mut candidate_val = Vec::new();
        let snapshot = Arc::clone(&self.sst_snapshot);
        let frozen_len = self
            .engine
            .frozen_memtables_for_cf(self.cf_id)
            .map_or(0, |f| f.len());
        let num_sources = 1 + frozen_len + snapshot.l0.len() + snapshot.levels.len();
        let mut heads = std::mem::take(&mut self.heads);
        heads.clear();
        heads.resize(num_sources, SourceHead::Unprobed);

        let update_best = |heads: &[SourceHead], best_rank: &mut Option<usize>, rank: usize| {
            let Some(k) = heads[rank].key() else {
                return;
            };
            let replace = match *best_rank {
                None => true,
                Some(br) => {
                    let Some(bk) = heads[br].key() else {
                        return;
                    };
                    match k.cmp(bk) {
                        std::cmp::Ordering::Less => true,
                        std::cmp::Ordering::Equal => rank < br,
                        std::cmp::Ordering::Greater => false,
                    }
                }
            };
            if replace {
                *best_rank = Some(rank);
            }
        };

        let result = (|| -> Result<RawStep, LsmError> {
            loop {
                let bound: Bound<&[u8]> = if !has_bound {
                    Bound::Unbounded
                } else if is_excluded {
                    Bound::Excluded(self.bound_key.as_slice())
                } else {
                    Bound::Included(self.bound_key.as_slice())
                };
                let mut best_rank: Option<usize> = None;
                let mut rank = 0usize;

                // 1. Active MemTable.
                if matches!(heads[rank], SourceHead::Unprobed) {
                    heads[rank] = self
                        .engine
                        .active_memtable_for_cf(self.cf_id)
                        .and_then(|active| first_in_btree(active, bound))
                        .map_or(SourceHead::Exhausted, |(k, v)| SourceHead::Ready {
                            key: k.clone(),
                            entry: v.clone(),
                        });
                }
                update_best(&heads, &mut best_rank, rank);
                rank += 1;

                // 2. Frozen MemTables (newest to oldest).
                if let Some(frozen_list) = self.engine.frozen_memtables_for_cf(self.cf_id) {
                    for frozen in frozen_list.iter().rev() {
                        if matches!(heads[rank], SourceHead::Unprobed) {
                            heads[rank] = first_in_btree(&frozen.entries, bound).map_or(
                                SourceHead::Exhausted,
                                |(k, v)| SourceHead::Ready {
                                    key: k.clone(),
                                    entry: v.clone(),
                                },
                            );
                        }
                        update_best(&heads, &mut best_rank, rank);
                        rank += 1;
                    }
                }

                // 3. L0 SSTables (may overlap, check newest-first individually).
                for meta in &snapshot.l0 {
                    let needs_probe = match &heads[rank] {
                        SourceHead::Unprobed => true,
                        SourceHead::Deferred(limit) => {
                            let bk = best_rank.and_then(|br| heads[br].key());
                            (has_bound && self.bound_key.as_slice() >= limit.as_slice())
                                || bk.is_none_or(|k| k >= limit.as_slice())
                        }
                        SourceHead::Exhausted | SourceHead::Ready { .. } => false,
                    };
                    if needs_probe {
                        let best_k = best_rank.and_then(|br| heads[br].key());
                        match self.probe_sst_forward(
                            meta,
                            has_bound,
                            is_excluded,
                            best_k,
                            &mut candidate_key,
                            &mut candidate_val,
                        ) {
                            ProbeResult::None => heads[rank] = SourceHead::Exhausted,
                            ProbeResult::Pruned(limit) => heads[rank] = SourceHead::Deferred(limit),
                            ProbeResult::Found(is_live) => {
                                let entry = if is_live {
                                    ValueEntry::Put(std::mem::take(&mut candidate_val))
                                } else {
                                    ValueEntry::Tombstone
                                };
                                heads[rank] = SourceHead::Ready {
                                    key: std::mem::take(&mut candidate_key),
                                    entry,
                                };
                            }
                            ProbeResult::NeedMeta {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                return Ok(RawStep::NeedMeta {
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                });
                            }
                            ProbeResult::NeedBlock {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                return self.record_need_block(sst_id, chunk_id, offset, len);
                            }
                        }
                    }
                    update_best(&heads, &mut best_rank, rank);
                    rank += 1;
                }

                // 4. L1+ SSTables (disjoint, sorted by min_key: binary search per level).
                for level in &snapshot.levels {
                    if level.is_empty() {
                        heads[rank] = SourceHead::Exhausted;
                        rank += 1;
                        continue;
                    }
                    let needs_probe = match &heads[rank] {
                        SourceHead::Unprobed => true,
                        SourceHead::Deferred(limit) => {
                            let bk = best_rank.and_then(|br| heads[br].key());
                            (has_bound && self.bound_key.as_slice() >= limit.as_slice())
                                || bk.is_none_or(|k| k >= limit.as_slice())
                        }
                        SourceHead::Exhausted | SourceHead::Ready { .. } => false,
                    };
                    if needs_probe {
                        let start = if has_bound {
                            let bk = self.bound_key.as_slice();
                            if is_excluded {
                                level.partition_point(|m| m.max_key.as_slice() <= bk)
                            } else {
                                level.partition_point(|m| m.max_key.as_slice() < bk)
                            }
                        } else {
                            0
                        };
                        let best_k = best_rank.and_then(|br| heads[br].key());
                        let mut next_head = SourceHead::Exhausted;
                        for meta in &level[start..] {
                            if let Some(bk) = best_k {
                                if meta.effective_min() > bk {
                                    next_head = SourceHead::Deferred(meta.effective_min().to_vec());
                                    break;
                                }
                            }
                            match self.probe_sst_forward(
                                meta,
                                has_bound,
                                is_excluded,
                                best_k,
                                &mut candidate_key,
                                &mut candidate_val,
                            ) {
                                ProbeResult::None => {}
                                ProbeResult::Pruned(limit) => {
                                    next_head = SourceHead::Deferred(limit);
                                    break;
                                }
                                ProbeResult::Found(is_live) => {
                                    let entry = if is_live {
                                        ValueEntry::Put(std::mem::take(&mut candidate_val))
                                    } else {
                                        ValueEntry::Tombstone
                                    };
                                    next_head = SourceHead::Ready {
                                        key: std::mem::take(&mut candidate_key),
                                        entry,
                                    };
                                    break;
                                }
                                ProbeResult::NeedMeta {
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                } => {
                                    return Ok(RawStep::NeedMeta {
                                        sst_id,
                                        chunk_id,
                                        offset,
                                        len,
                                    });
                                }
                                ProbeResult::NeedBlock {
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                } => {
                                    return self.record_need_block(sst_id, chunk_id, offset, len);
                                }
                            }
                        }
                        heads[rank] = next_head;
                    }
                    update_best(&heads, &mut best_rank, rank);
                    rank += 1;
                }

                let Some(win_rank) = best_rank else {
                    self.valid = false;
                    self.seen_blocks.clear();
                    self.pending_seek = PendingSeek::None;
                    return Ok(RawStep::Ready(false));
                };
                match std::mem::replace(&mut heads[win_rank], SourceHead::Unprobed) {
                    SourceHead::Ready {
                        key,
                        entry: ValueEntry::Tombstone,
                    } => {
                        self.bound_key = key;
                        has_bound = true;
                        is_excluded = true;
                        for head in &mut heads {
                            if head
                                .key()
                                .is_some_and(|k| k == self.bound_key.as_slice())
                            {
                                *head = SourceHead::Unprobed;
                            }
                        }
                    }
                    SourceHead::Ready {
                        mut key,
                        entry: ValueEntry::Put(mut value),
                    } => {
                        std::mem::swap(&mut self.current_key, &mut key);
                        std::mem::swap(&mut self.current_val_buf, &mut value);
                        self.valid = true;
                        self.seen_blocks.clear();
                        self.pending_seek = PendingSeek::None;
                        return Ok(RawStep::Ready(true));
                    }
                    _ => unreachable!("best_rank always references a Ready head"),
                }
            }
        })();
        self.heads = heads;
        result
    }

    fn step_reverse_with_bound(
        &mut self,
        mut has_bound: bool,
        mut is_excluded: bool,
    ) -> Result<RawStep, LsmError> {
        let mut candidate_key = Vec::new();
        let mut candidate_val = Vec::new();
        let snapshot = Arc::clone(&self.sst_snapshot);
        let frozen_len = self
            .engine
            .frozen_memtables_for_cf(self.cf_id)
            .map_or(0, |f| f.len());
        let num_sources = 1 + frozen_len + snapshot.l0.len() + snapshot.levels.len();
        let mut heads = std::mem::take(&mut self.heads);
        heads.clear();
        heads.resize(num_sources, SourceHead::Unprobed);

        let update_best = |heads: &[SourceHead], best_rank: &mut Option<usize>, rank: usize| {
            let Some(k) = heads[rank].key() else {
                return;
            };
            let replace = match *best_rank {
                None => true,
                Some(br) => {
                    let Some(bk) = heads[br].key() else {
                        return;
                    };
                    match k.cmp(bk) {
                        std::cmp::Ordering::Greater => true,
                        std::cmp::Ordering::Equal => rank < br,
                        std::cmp::Ordering::Less => false,
                    }
                }
            };
            if replace {
                *best_rank = Some(rank);
            }
        };

        let result = (|| -> Result<RawStep, LsmError> {
            loop {
                let bound: Bound<&[u8]> = if !has_bound {
                    Bound::Unbounded
                } else if is_excluded {
                    Bound::Excluded(self.bound_key.as_slice())
                } else {
                    Bound::Included(self.bound_key.as_slice())
                };
                let mut best_rank: Option<usize> = None;
                let mut rank = 0usize;

                // 1. Active MemTable.
                if matches!(heads[rank], SourceHead::Unprobed) {
                    heads[rank] = self
                        .engine
                        .active_memtable_for_cf(self.cf_id)
                        .and_then(|active| last_in_btree(active, bound))
                        .map_or(SourceHead::Exhausted, |(k, v)| SourceHead::Ready {
                            key: k.clone(),
                            entry: v.clone(),
                        });
                }
                update_best(&heads, &mut best_rank, rank);
                rank += 1;

                // 2. Frozen MemTables (newest to oldest).
                if let Some(frozen_list) = self.engine.frozen_memtables_for_cf(self.cf_id) {
                    for frozen in frozen_list.iter().rev() {
                        if matches!(heads[rank], SourceHead::Unprobed) {
                            heads[rank] = last_in_btree(&frozen.entries, bound).map_or(
                                SourceHead::Exhausted,
                                |(k, v)| SourceHead::Ready {
                                    key: k.clone(),
                                    entry: v.clone(),
                                },
                            );
                        }
                        update_best(&heads, &mut best_rank, rank);
                        rank += 1;
                    }
                }

                // 3. L0 SSTables (may overlap, check newest-first individually).
                for meta in &snapshot.l0 {
                    let needs_probe = match &heads[rank] {
                        SourceHead::Unprobed => true,
                        SourceHead::Deferred(limit) => {
                            let bk = best_rank.and_then(|br| heads[br].key());
                            (has_bound && self.bound_key.as_slice() <= limit.as_slice())
                                || bk.is_none_or(|k| k <= limit.as_slice())
                        }
                        SourceHead::Exhausted | SourceHead::Ready { .. } => false,
                    };
                    if needs_probe {
                        let best_k = best_rank.and_then(|br| heads[br].key());
                        match self.probe_sst_reverse(
                            meta,
                            has_bound,
                            is_excluded,
                            best_k,
                            &mut candidate_key,
                            &mut candidate_val,
                        ) {
                            ProbeResult::None => heads[rank] = SourceHead::Exhausted,
                            ProbeResult::Pruned(limit) => heads[rank] = SourceHead::Deferred(limit),
                            ProbeResult::Found(is_live) => {
                                let entry = if is_live {
                                    ValueEntry::Put(std::mem::take(&mut candidate_val))
                                } else {
                                    ValueEntry::Tombstone
                                };
                                heads[rank] = SourceHead::Ready {
                                    key: std::mem::take(&mut candidate_key),
                                    entry,
                                };
                            }
                            ProbeResult::NeedMeta {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                return Ok(RawStep::NeedMeta {
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                });
                            }
                            ProbeResult::NeedBlock {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                return self.record_need_block(sst_id, chunk_id, offset, len);
                            }
                        }
                    }
                    update_best(&heads, &mut best_rank, rank);
                    rank += 1;
                }

                // 4. L1+ SSTables (disjoint, sorted by min_key: binary search per level).
                for level in &snapshot.levels {
                    if level.is_empty() {
                        heads[rank] = SourceHead::Exhausted;
                        rank += 1;
                        continue;
                    }
                    let needs_probe = match &heads[rank] {
                        SourceHead::Unprobed => true,
                        SourceHead::Deferred(limit) => {
                            let bk = best_rank.and_then(|br| heads[br].key());
                            (has_bound && self.bound_key.as_slice() <= limit.as_slice())
                                || bk.is_none_or(|k| k <= limit.as_slice())
                        }
                        SourceHead::Exhausted | SourceHead::Ready { .. } => false,
                    };
                    if needs_probe {
                        let end = if has_bound {
                            let bk = self.bound_key.as_slice();
                            if is_excluded {
                                level.partition_point(|m| m.min_key.as_slice() < bk)
                            } else {
                                level.partition_point(|m| m.min_key.as_slice() <= bk)
                            }
                        } else {
                            level.len()
                        };
                        let best_k = best_rank.and_then(|br| heads[br].key());
                        let mut next_head = SourceHead::Exhausted;
                        for meta in level[..end].iter().rev() {
                            if let Some(bk) = best_k {
                                if meta.max_key.as_slice() < bk {
                                    next_head = SourceHead::Deferred(meta.max_key.clone());
                                    break;
                                }
                            }
                            match self.probe_sst_reverse(
                                meta,
                                has_bound,
                                is_excluded,
                                best_k,
                                &mut candidate_key,
                                &mut candidate_val,
                            ) {
                                ProbeResult::None => {}
                                ProbeResult::Pruned(limit) => {
                                    next_head = SourceHead::Deferred(limit);
                                    break;
                                }
                                ProbeResult::Found(is_live) => {
                                    let entry = if is_live {
                                        ValueEntry::Put(std::mem::take(&mut candidate_val))
                                    } else {
                                        ValueEntry::Tombstone
                                    };
                                    next_head = SourceHead::Ready {
                                        key: std::mem::take(&mut candidate_key),
                                        entry,
                                    };
                                    break;
                                }
                                ProbeResult::NeedMeta {
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                } => {
                                    return Ok(RawStep::NeedMeta {
                                        sst_id,
                                        chunk_id,
                                        offset,
                                        len,
                                    });
                                }
                                ProbeResult::NeedBlock {
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                } => {
                                    return self.record_need_block(sst_id, chunk_id, offset, len);
                                }
                            }
                        }
                        heads[rank] = next_head;
                    }
                    update_best(&heads, &mut best_rank, rank);
                    rank += 1;
                }

                let Some(win_rank) = best_rank else {
                    self.valid = false;
                    self.seen_blocks.clear();
                    self.pending_seek = PendingSeek::None;
                    return Ok(RawStep::Ready(false));
                };
                match std::mem::replace(&mut heads[win_rank], SourceHead::Unprobed) {
                    SourceHead::Ready {
                        key,
                        entry: ValueEntry::Tombstone,
                    } => {
                        self.bound_key = key;
                        has_bound = true;
                        is_excluded = true;
                        for head in &mut heads {
                            if head
                                .key()
                                .is_some_and(|k| k == self.bound_key.as_slice())
                            {
                                *head = SourceHead::Unprobed;
                            }
                        }
                    }
                    SourceHead::Ready {
                        mut key,
                        entry: ValueEntry::Put(mut value),
                    } => {
                        std::mem::swap(&mut self.current_key, &mut key);
                        std::mem::swap(&mut self.current_val_buf, &mut value);
                        self.valid = true;
                        self.seen_blocks.clear();
                        self.pending_seek = PendingSeek::None;
                        return Ok(RawStep::Ready(true));
                    }
                    _ => unreachable!("best_rank always references a Ready head"),
                }
            }
        })();
        self.heads = heads;
        result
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
