//! Dynamic-zone variable-extent allocator (`extent_alloc`).
//!
//! Each shard dynamically pulls `zone_size` zones (`UnitId`) from the
//! shared `UnitManager` pool via the lane's `LaneUnitCache` and returns
//! empty/compacted zones back to the global pool (`BLKDISCARD`). No shard
//! or lane has a static disk quota, so skewed growth on one lane never
//! strands free space on another.
//!
//! Inside each owned zone:
//! - `ZoneKind::Packed`: sequential 4 KiB-aligned append cursor for small
//!   writes (`<= 64 KiB` PUTs and small immutable block appends). Tracks
//!   `live_bytes` so fully dead zones return immediately and low-live
//!   sealed zones qualify for background straggler evacuation.
//! - `ZoneKind::FreeExtent`: 2-level hierarchical 4 KiB block bitmap
//!   (`l0: Vec<u64>`, `l1: Vec<u64>` summary words). Supports O(1) `tzcnt`
//!   contiguous run search, O(1) neighbor coalescing on free, and
//!   graceful multi-extent fragmentation via `allocate(want, min_extent)`.

use std::io;

use crate::device::ALIGN;
use crate::unit_manager::{LaneUnitCache, UnitId};
use crate::FxHashMap;

/// Block size for extent offsets and lengths (4 KiB).
pub const EXTENT_BLOCK_SIZE: u64 = ALIGN;

/// One contiguous run of 4 KiB blocks relative to `data_offset`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extent {
    pub offset_blocks: u64,
    pub len_blocks: u32,
}

impl Extent {
    #[inline]
    pub const fn new(offset_blocks: u64, len_blocks: u32) -> Self {
        Self {
            offset_blocks,
            len_blocks,
        }
    }

    #[inline]
    pub const fn byte_offset(&self) -> u64 {
        self.offset_blocks * EXTENT_BLOCK_SIZE
    }

    #[inline]
    pub const fn byte_len(&self) -> u64 {
        self.len_blocks as u64 * EXTENT_BLOCK_SIZE
    }

    #[inline]
    pub const fn end_blocks(&self) -> u64 {
        self.offset_blocks + self.len_blocks as u64
    }
}

/// Inline single-extent list so 99% of chunks allocate zero heap memory.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ExtentList {
    #[default]
    Empty,
    Single(Extent),
    Multi(Vec<Extent>),
}

impl ExtentList {
    #[inline]
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Single(_) => 1,
            Self::Multi(v) => v.len(),
        }
    }

    #[inline]
    pub fn as_slice(&self) -> &[Extent] {
        match self {
            Self::Empty => &[],
            Self::Single(e) => std::slice::from_ref(e),
            Self::Multi(v) => v.as_slice(),
        }
    }

    /// Push `ext`, merging with the previous extent when contiguous.
    pub fn push(&mut self, ext: Extent) {
        if ext.len_blocks == 0 {
            return;
        }
        match self {
            Self::Empty => *self = Self::Single(ext),
            Self::Single(prev) => {
                if prev.end_blocks() == ext.offset_blocks {
                    if let Some(merged) = prev.len_blocks.checked_add(ext.len_blocks) {
                        prev.len_blocks = merged;
                        return;
                    }
                }
                let p = *prev;
                *self = Self::Multi(vec![p, ext]);
            }
            Self::Multi(v) => {
                if let Some(last) = v.last_mut() {
                    if last.end_blocks() == ext.offset_blocks {
                        if let Some(merged) = last.len_blocks.checked_add(ext.len_blocks) {
                            last.len_blocks = merged;
                            return;
                        }
                    }
                }
                v.push(ext);
            }
        }
    }

    pub fn clear(&mut self) {
        *self = Self::Empty;
    }

    pub fn total_blocks(&self) -> u64 {
        self.as_slice().iter().map(|e| e.len_blocks as u64).sum()
    }
}

/// Role of a dynamically owned zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ZoneKind {
    /// Sequential 4 KiB-aligned packing for small chunks & appends.
    Packed,
    /// 2-level bitmap allocator for large contiguous or fragmented extents.
    FreeExtent,
}

/// 2-level hierarchical bitmap over `total_blocks` 4 KiB blocks.
///
/// Bit value `1` = free, `0` = allocated.
#[derive(Clone, Debug)]
pub struct HierarchicalBitmap {
    total_blocks: u32,
    free_blocks: u32,
    /// L0: 1 bit per 4 KiB block (64 blocks per word).
    l0: Vec<u64>,
    /// L1: 1 bit per L0 word (1 if that L0 word has any free bit).
    l1: Vec<u64>,
}

impl HierarchicalBitmap {
    pub fn new_all_free(total_blocks: u32) -> Self {
        let l0_words = (total_blocks as usize).div_ceil(64);
        let l1_words = l0_words.div_ceil(64);
        let mut l0 = vec![u64::MAX; l0_words];
        let tail = total_blocks % 64;
        if tail != 0 && l0_words > 0 {
            l0[l0_words - 1] = (1u64 << tail) - 1;
        }
        let mut l1 = vec![u64::MAX; l1_words];
        let l1_tail = (l0_words % 64) as u32;
        if l1_tail != 0 && l1_words > 0 {
            l1[l1_words - 1] = (1u64 << l1_tail) - 1;
        }
        Self {
            total_blocks,
            free_blocks: total_blocks,
            l0,
            l1,
        }
    }

    #[inline]
    pub fn total_blocks(&self) -> u32 {
        self.total_blocks
    }

    #[inline]
    pub fn free_blocks(&self) -> u32 {
        self.free_blocks
    }

    #[inline]
    pub fn is_all_free(&self) -> bool {
        self.free_blocks == self.total_blocks
    }

    #[inline]
    fn set_l1_bit(&mut self, l0_idx: usize, has_free: bool) {
        let w = l0_idx / 64;
        let b = l0_idx % 64;
        if has_free {
            self.l1[w] |= 1u64 << b;
        } else {
            self.l1[w] &= !(1u64 << b);
        }
    }

    /// Mark `[start, start + len)` allocated (bits -> 0).
    pub fn mark_used(&mut self, start: u32, len: u32) {
        debug_assert!(start + len <= self.total_blocks);
        let mut cur = start;
        let end = start + len;
        while cur < end {
            let wi = (cur / 64) as usize;
            let bi = (cur % 64) as usize;
            let take = (64 - bi).min((end - cur) as usize);
            let mask = if take == 64 {
                u64::MAX
            } else {
                ((1u64 << take) - 1) << bi
            };
            let prev = self.l0[wi];
            let cleared = (prev & mask).count_ones();
            self.l0[wi] = prev & !mask;
            self.free_blocks -= cleared;
            if self.l0[wi] == 0 {
                self.set_l1_bit(wi, false);
            }
            cur += take as u32;
        }
    }

    /// Mark `[start, start + len)` free (bits -> 1). Automatically coalesces
    /// with adjacent free blocks.
    pub fn mark_free(&mut self, start: u32, len: u32) {
        debug_assert!(start + len <= self.total_blocks);
        let mut cur = start;
        let end = start + len;
        while cur < end {
            let wi = (cur / 64) as usize;
            let bi = (cur % 64) as usize;
            let take = (64 - bi).min((end - cur) as usize);
            let mask = if take == 64 {
                u64::MAX
            } else {
                ((1u64 << take) - 1) << bi
            };
            let prev = self.l0[wi];
            let added = (!prev & mask).count_ones();
            self.l0[wi] = prev | mask;
            self.free_blocks += added;
            if self.l0[wi] != 0 {
                self.set_l1_bit(wi, true);
            }
            cur += take as u32;
        }
    }

    /// Find the first contiguous free run of exact length `want`, or `None`.
    pub fn alloc_contiguous(&mut self, want: u32) -> Option<u32> {
        if want == 0 || want > self.free_blocks {
            return None;
        }
        let mut run_start = 0u32;
        let mut run_len = 0u32;

        for (l1i, &l1w) in self.l1.iter().enumerate() {
            if l1w == 0 {
                run_len = 0;
                continue;
            }
            let mut rem_l1 = l1w;
            let base_l0 = l1i * 64;
            let mut expected_l0 = base_l0 + rem_l1.trailing_zeros() as usize;
            if run_len > 0 && expected_l0 * 64 != (run_start + run_len) as usize {
                run_len = 0;
            }
            while rem_l1 != 0 {
                let bit = rem_l1.trailing_zeros() as usize;
                let wi = base_l0 + bit;
                rem_l1 &= rem_l1 - 1;
                if wi != expected_l0 {
                    run_len = 0;
                }
                expected_l0 = wi + 1;

                let w = self.l0[wi];
                if w == u64::MAX {
                    if run_len == 0 {
                        run_start = (wi * 64) as u32;
                    }
                    run_len += 64;
                    if run_len >= want {
                        self.mark_used(run_start, want);
                        return Some(run_start);
                    }
                    continue;
                }

                // Scan runs inside this partially-occupied word.
                let mut pos = 0u32;
                let mut word = w;
                while pos < 64 {
                    if word == 0 {
                        run_len = 0;
                        break;
                    }
                    let tz = word.trailing_zeros();
                    if tz > 0 {
                        run_len = 0;
                        pos += tz;
                        word >>= tz;
                        if pos >= 64 {
                            break;
                        }
                    }
                    let ones = (!word).trailing_zeros().min(64 - pos);
                    if run_len == 0 {
                        run_start = (wi * 64) as u32 + pos;
                    }
                    run_len += ones;
                    if run_len >= want {
                        self.mark_used(run_start, want);
                        return Some(run_start);
                    }
                    pos += ones;
                    if ones == 64 {
                        word = 0;
                    } else {
                        word >>= ones;
                    }
                }
            }
        }
        None
    }

    /// Find the largest contiguous free run `>= min_run` (capped at `max_run`).
    pub fn alloc_largest_run(&mut self, max_run: u32, min_run: u32) -> Option<(u32, u32)> {
        if max_run == 0 || self.free_blocks < min_run {
            return None;
        }
        let mut best: Option<(u32, u32)> = None;
        let mut run_start = 0u32;
        let mut run_len = 0u32;

        let consider = |best: &mut Option<(u32, u32)>, rs: u32, rl: u32| {
            if rl >= min_run && best.is_none_or(|(_, bl)| rl > bl) {
                *best = Some((rs, rl.min(max_run)));
            }
        };

        for (l1i, &l1w) in self.l1.iter().enumerate() {
            if l1w == 0 {
                consider(&mut best, run_start, run_len);
                run_len = 0;
                continue;
            }
            let mut rem_l1 = l1w;
            let base_l0 = l1i * 64;
            let mut expected_l0 = base_l0 + rem_l1.trailing_zeros() as usize;
            if run_len > 0 && expected_l0 * 64 != (run_start + run_len) as usize {
                consider(&mut best, run_start, run_len);
                run_len = 0;
            }
            while rem_l1 != 0 {
                let bit = rem_l1.trailing_zeros() as usize;
                let wi = base_l0 + bit;
                rem_l1 &= rem_l1 - 1;
                if wi != expected_l0 {
                    consider(&mut best, run_start, run_len);
                    run_len = 0;
                }
                expected_l0 = wi + 1;

                let w = self.l0[wi];
                if w == u64::MAX {
                    if run_len == 0 {
                        run_start = (wi * 64) as u32;
                    }
                    run_len += 64;
                    if run_len >= max_run {
                        self.mark_used(run_start, max_run);
                        return Some((run_start, max_run));
                    }
                    continue;
                }

                let mut pos = 0u32;
                let mut word = w;
                while pos < 64 {
                    if word == 0 {
                        consider(&mut best, run_start, run_len);
                        run_len = 0;
                        break;
                    }
                    let tz = word.trailing_zeros();
                    if tz > 0 {
                        consider(&mut best, run_start, run_len);
                        run_len = 0;
                        pos += tz;
                        word >>= tz;
                        if pos >= 64 {
                            break;
                        }
                    }
                    let ones = (!word).trailing_zeros().min(64 - pos);
                    if run_len == 0 {
                        run_start = (wi * 64) as u32 + pos;
                    }
                    run_len += ones;
                    if run_len >= max_run {
                        self.mark_used(run_start, max_run);
                        return Some((run_start, max_run));
                    }
                    pos += ones;
                    if ones == 64 {
                        word = 0;
                    } else {
                        word >>= ones;
                    }
                }
            }
        }
        consider(&mut best, run_start, run_len);
        if let Some((rs, rl)) = best {
            self.mark_used(rs, rl);
            Some((rs, rl))
        } else {
            None
        }
    }
}

/// Metadata for a zone currently owned by one shard on one lane.
#[derive(Clone, Debug)]
pub struct ZoneState {
    pub unit_id: UnitId,
    pub owner_shard: u16,
    pub kind: ZoneKind,
    /// For `Packed`: next 4 KiB-aligned append offset inside this zone.
    pub cursor_blocks: u32,
    /// For `Packed`: live 4 KiB blocks currently referenced in this zone.
    pub live_blocks: u32,
    /// For `Packed`: true once closed (no more appends; eligible for GC).
    pub sealed: bool,
    /// For `FreeExtent`: 2-level free-block bitmap.
    pub bitmap: Option<HierarchicalBitmap>,
}

/// Lane-private manager over dynamically owned zones pulled from the
/// shared `UnitManager` pool.
pub struct LaneZoneAllocator {
    zone_blocks: u32,
    zones: FxHashMap<UnitId, ZoneState>,
    /// Active (unsealed) packed zone per shard.
    active_packed: FxHashMap<u16, UnitId>,
    /// Free-extent zones per shard (searched for large/fragmented allocs).
    extent_zones: FxHashMap<u16, Vec<UnitId>>,
}

impl LaneZoneAllocator {
    pub fn new(zone_size_bytes: u64) -> Self {
        assert!(
            zone_size_bytes >= EXTENT_BLOCK_SIZE
                && zone_size_bytes.is_multiple_of(EXTENT_BLOCK_SIZE),
            "zone_size_bytes must be a non-zero multiple of 4096"
        );
        Self {
            zone_blocks: (zone_size_bytes / EXTENT_BLOCK_SIZE) as u32,
            zones: FxHashMap::default(),
            active_packed: FxHashMap::default(),
            extent_zones: FxHashMap::default(),
        }
    }

    #[inline]
    pub fn zone_blocks(&self) -> u32 {
        self.zone_blocks
    }

    #[inline]
    pub fn zone_base_blocks(&self, unit_id: UnitId) -> u64 {
        unit_id as u64 * self.zone_blocks as u64
    }

    #[inline]
    pub fn unit_of_block(&self, offset_blocks: u64) -> UnitId {
        (offset_blocks / self.zone_blocks as u64) as UnitId
    }

    #[inline]
    pub fn owned_zone_count(&self) -> usize {
        self.zones.len()
    }

    pub fn zone_state(&self, unit_id: UnitId) -> Option<&ZoneState> {
        self.zones.get(&unit_id)
    }

    /// Register a zone rebuilt from checkpoint/WAL on open.
    pub fn restore_zone(&mut self, state: ZoneState) {
        let uid = state.unit_id;
        let shard = state.owner_shard;
        match state.kind {
            ZoneKind::Packed if !state.sealed => {
                self.active_packed.insert(shard, uid);
            }
            ZoneKind::FreeExtent => {
                if state.bitmap.as_ref().is_some_and(|bm| bm.free_blocks() > 0) {
                    self.extent_zones.entry(shard).or_default().push(uid);
                }
            }
            _ => {}
        }
        self.zones.insert(uid, state);
    }

    /// Allocate `want_blocks` sequentially from `shard`'s active packed
    /// zone, pulling a fresh zone from `unit_cache` if needed.
    pub fn alloc_packed(
        &mut self,
        shard: u16,
        want_blocks: u32,
        unit_cache: &mut LaneUnitCache,
    ) -> io::Result<Extent> {
        if want_blocks == 0 || want_blocks > self.zone_blocks {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packed allocation exceeds zone size",
            ));
        }
        let zone_blocks = self.zone_blocks;
        if let Some(&uid) = self.active_packed.get(&shard) {
            if let Some(z) = self.zones.get_mut(&uid) {
                if z.cursor_blocks + want_blocks <= zone_blocks {
                    let start = uid as u64 * zone_blocks as u64 + z.cursor_blocks as u64;
                    z.cursor_blocks += want_blocks;
                    z.live_blocks += want_blocks;
                    return Ok(Extent::new(start, want_blocks));
                }
                z.sealed = true;
            }
            self.active_packed.remove(&shard);
        }

        let uid = unit_cache
            .try_alloc()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::ENOSPC))?;
        let base = self.zone_base_blocks(uid);
        self.zones.insert(
            uid,
            ZoneState {
                unit_id: uid,
                owner_shard: shard,
                kind: ZoneKind::Packed,
                cursor_blocks: want_blocks,
                live_blocks: want_blocks,
                sealed: false,
                bitmap: None,
            },
        );
        self.active_packed.insert(shard, uid);
        Ok(Extent::new(base, want_blocks))
    }

    /// Allocate `want_blocks` from `shard`'s free-extent zones:
    /// 1. Try a single contiguous run in an existing zone.
    /// 2. Pull a fresh zone from `unit_cache` if `want_blocks <= zone_blocks`.
    /// 3. Greedily assemble largest runs `>= min_extent_blocks`.
    /// 4. If still short, fall back to runs `>= 1` block before returning `ENOSPC`.
    pub fn allocate(
        &mut self,
        shard: u16,
        want_blocks: u32,
        min_extent_blocks: u32,
        unit_cache: &mut LaneUnitCache,
    ) -> io::Result<ExtentList> {
        if want_blocks == 0 {
            return Ok(ExtentList::Empty);
        }
        let min_ext = min_extent_blocks.max(1).min(want_blocks);
        let mut out = ExtentList::Empty;
        let mut remaining = want_blocks;

        // 1. Single contiguous run in an existing non-full zone.
        if remaining <= self.zone_blocks {
            if let Some(uids) = self.extent_zones.get_mut(&shard) {
                let mut i = 0;
                while i < uids.len() {
                    let uid = uids[i];
                    let mut became_full = false;
                    let found = self
                        .zones
                        .get_mut(&uid)
                        .and_then(|z| z.bitmap.as_mut())
                        .and_then(|bm| {
                            if bm.free_blocks() == 0 {
                                became_full = true;
                                return None;
                            }
                            let res = bm.alloc_contiguous(remaining);
                            if bm.free_blocks() == 0 {
                                became_full = true;
                            }
                            res
                        });
                    if became_full {
                        uids.swap_remove(i);
                    } else {
                        i += 1;
                    }
                    if let Some(rel) = found {
                        let base = uid as u64 * self.zone_blocks as u64;
                        out.push(Extent::new(base + rel as u64, remaining));
                        return Ok(out);
                    }
                }
            }
        }

        // 2. Pull fresh zones while remaining >= zone_blocks (or to satisfy contiguous).
        while remaining > 0 {
            let take = remaining.min(self.zone_blocks);
            if take == self.zone_blocks || remaining == want_blocks {
                if let Some(uid) = unit_cache.try_alloc() {
                    let mut bm = HierarchicalBitmap::new_all_free(self.zone_blocks);
                    bm.mark_used(0, take);
                    let has_free = bm.free_blocks() > 0;
                    let base = self.zone_base_blocks(uid);
                    self.zones.insert(
                        uid,
                        ZoneState {
                            unit_id: uid,
                            owner_shard: shard,
                            kind: ZoneKind::FreeExtent,
                            cursor_blocks: 0,
                            live_blocks: 0,
                            sealed: false,
                            bitmap: Some(bm),
                        },
                    );
                    if has_free {
                        self.extent_zones.entry(shard).or_default().push(uid);
                    }
                    out.push(Extent::new(base, take));
                    remaining -= take;
                    continue;
                }
            }
            break;
        }

        // 3. Fragmented fallback: largest runs >= min_ext, then >= 1.
        for floor in [min_ext, 1] {
            if remaining == 0 {
                break;
            }
            if let Some(uids) = self.extent_zones.get_mut(&shard) {
                let mut i = 0;
                while i < uids.len() && remaining > 0 {
                    let uid = uids[i];
                    let mut became_full = false;
                    while remaining > 0 {
                        let found = self
                            .zones
                            .get_mut(&uid)
                            .and_then(|z| z.bitmap.as_mut())
                            .and_then(|bm| {
                                if bm.free_blocks() == 0 {
                                    became_full = true;
                                    return None;
                                }
                                let res = bm.alloc_largest_run(remaining, floor);
                                if bm.free_blocks() == 0 {
                                    became_full = true;
                                }
                                res
                            });
                        match found {
                            Some((rel, got)) => {
                                let base = uid as u64 * self.zone_blocks as u64;
                                out.push(Extent::new(base + rel as u64, got));
                                remaining -= got;
                            }
                            None => break,
                        }
                    }
                    if became_full {
                        uids.swap_remove(i);
                    } else {
                        i += 1;
                    }
                }
            }
        }

        if remaining > 0 {
            // Pull additional fresh zone(s) before rolling back on ENOSPC.
            while remaining > 0 {
                let Some(uid) = unit_cache.try_alloc() else {
                    break;
                };
                let take = remaining.min(self.zone_blocks);
                let mut bm = HierarchicalBitmap::new_all_free(self.zone_blocks);
                bm.mark_used(0, take);
                let has_free = bm.free_blocks() > 0;
                let base = self.zone_base_blocks(uid);
                self.zones.insert(
                    uid,
                    ZoneState {
                        unit_id: uid,
                        owner_shard: shard,
                        kind: ZoneKind::FreeExtent,
                        cursor_blocks: 0,
                        live_blocks: 0,
                        sealed: false,
                        bitmap: Some(bm),
                    },
                );
                if has_free {
                    self.extent_zones.entry(shard).or_default().push(uid);
                }
                out.push(Extent::new(base, take));
                remaining -= take;
            }
        }

        if remaining > 0 {
            // Roll back partial allocations cleanly.
            self.free_extents(&out, unit_cache);
            return Err(io::Error::from_raw_os_error(libc::ENOSPC));
        }
        Ok(out)
    }

    /// Release all extents in `extents`. Completely empty zones are
    /// immediately returned to `unit_cache` (global pool `BLKDISCARD`).
    pub fn free_extents(&mut self, extents: &ExtentList, unit_cache: &mut LaneUnitCache) {
        let mut to_release = Vec::new();
        for ext in extents.as_slice() {
            let mut cur = ext.offset_blocks;
            let end = ext.end_blocks();
            while cur < end {
                let uid = self.unit_of_block(cur);
                let zbase = self.zone_base_blocks(uid);
                let zend = zbase + self.zone_blocks as u64;
                let part_end = end.min(zend);
                let part_len = (part_end - cur) as u32;
                let rel = (cur - zbase) as u32;

                let mut empty = false;
                if let Some(z) = self.zones.get_mut(&uid) {
                    match z.kind {
                        ZoneKind::Packed => {
                            z.live_blocks = z.live_blocks.saturating_sub(part_len);
                            if z.live_blocks == 0 && (z.sealed || z.cursor_blocks > 0) {
                                empty = true;
                            }
                        }
                        ZoneKind::FreeExtent => {
                            let owner_shard = z.owner_shard;
                            if let Some(bm) = z.bitmap.as_mut() {
                                let was_full = bm.free_blocks() == 0;
                                bm.mark_free(rel, part_len);
                                if bm.is_all_free() {
                                    empty = true;
                                } else if was_full && bm.free_blocks() > 0 {
                                    self.extent_zones.entry(owner_shard).or_default().push(uid);
                                }
                            }
                        }
                    }
                }
                if empty {
                    if let Some(z) = self.zones.remove(&uid) {
                        if z.kind == ZoneKind::Packed {
                            if self.active_packed.get(&z.owner_shard) == Some(&uid) {
                                self.active_packed.remove(&z.owner_shard);
                            }
                        } else if let Some(v) = self.extent_zones.get_mut(&z.owner_shard) {
                            v.retain(|&u| u != uid);
                        }
                        to_release.push(uid);
                    }
                }
                cur = part_end;
            }
        }
        if !to_release.is_empty() {
            let _ = unit_cache.release(to_release);
        }
    }

    /// Pick a sealed `Packed` zone owned by `shard` whose live ratio is
    /// strictly below `max_live_pct` (e.g. `50`), returning the lowest-live
    /// candidate for background straggler evacuation GC.
    pub fn gc_candidate(&self, shard: u16, max_live_pct: u32) -> Option<UnitId> {
        let cap = self.zone_blocks as u64;
        self.zones
            .values()
            .filter(|z| {
                z.owner_shard == shard
                    && z.kind == ZoneKind::Packed
                    && z.sealed
                    && z.live_blocks > 0
                    && (z.live_blocks as u64 * 100) < (cap * max_live_pct as u64)
            })
            .min_by_key(|z| z.live_blocks)
            .map(|z| z.unit_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unit_manager::{Discarder, UnitManagerConfig, UnitManagerHandle};

    struct NoopDiscarder;
    impl Discarder for NoopDiscarder {
        fn discard_range(&mut self, _unit: UnitId, _offset: u64, _len: u64) -> io::Result<()> {
            Ok(())
        }
    }

    fn test_mgr(unit_count: u32, zone_bytes: u64) -> (UnitManagerHandle, LaneUnitCache) {
        let cfg = UnitManagerConfig {
            alloc_unit_bytes: zone_bytes,
            data_offset: 0,
            unit_count,
            lane_count: 1,
            standby_target: unit_count as usize,
            ring_capacity: 64,
        };
        let (mgr, mut caches) =
            UnitManagerHandle::spawn(cfg, Box::new(NoopDiscarder), &[]);
        // Wait briefly for initial standby fill.
        for _ in 0..100 {
            caches[0].drain_grants();
            if caches[0].standby_len() >= unit_count as usize {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        (mgr, caches.remove(0))
    }

    #[test]
    fn packed_4k_and_64k_zero_waste_and_release() {
        let zone_bytes = 256 * 1024; // 64 blocks
        let (_mgr, mut cache) = test_mgr(2, zone_bytes);
        let mut alloc = LaneZoneAllocator::new(zone_bytes);

        let e1 = alloc.alloc_packed(0, 1, &mut cache).unwrap(); // 4 KiB
        let e2 = alloc.alloc_packed(0, 16, &mut cache).unwrap(); // 64 KiB
        assert_eq!(e1.offset_blocks, 0);
        assert_eq!(e2.offset_blocks, 1);
        assert_eq!(alloc.owned_zone_count(), 1);

        let mut l1 = ExtentList::Empty;
        l1.push(e1);
        let mut l2 = ExtentList::Empty;
        l2.push(e2);
        alloc.free_extents(&l1, &mut cache);
        assert_eq!(alloc.owned_zone_count(), 1);
        alloc.free_extents(&l2, &mut cache);
        assert_eq!(alloc.owned_zone_count(), 0);
    }

    #[test]
    fn fragmented_16m_alloc_and_coalescing() {
        let zone_bytes = 16 * 1024 * 1024; // 4096 blocks
        let (_mgr, mut cache) = test_mgr(1, zone_bytes);
        let mut alloc = LaneZoneAllocator::new(zone_bytes);

        // Allocate 4 x 4 MiB chunks -> fills the 16 MiB zone.
        let mut chunks = Vec::new();
        for _ in 0..4 {
            chunks.push(alloc.allocate(0, 1024, 256, &mut cache).unwrap());
        }
        // Free chunks 0 and 2 (two separate 4 MiB holes).
        alloc.free_extents(&chunks[0], &mut cache);
        alloc.free_extents(&chunks[2], &mut cache);

        // Allocate 8 MiB -> must fragment into two 4 MiB extents.
        let big = alloc.allocate(0, 2048, 256, &mut cache).unwrap();
        assert_eq!(big.total_blocks(), 2048);
        assert_eq!(big.len(), 2);

        // Free everything -> zone returns empty.
        alloc.free_extents(&chunks[1], &mut cache);
        alloc.free_extents(&chunks[3], &mut cache);
        alloc.free_extents(&big, &mut cache);
        assert_eq!(alloc.owned_zone_count(), 0);
    }

    #[test]
    fn skewed_shard_releases_zone_to_other_shard() {
        let zone_bytes = 256 * 1024;
        let (mgr, mut cache) = test_mgr(2, zone_bytes);
        let mut alloc = LaneZoneAllocator::new(zone_bytes);

        // Shard 0 takes both zones.
        let a = alloc.allocate(0, 64, 64, &mut cache).unwrap();
        let b = alloc.allocate(0, 64, 64, &mut cache).unwrap();
        assert!(alloc.allocate(1, 1, 1, &mut cache).is_err());

        // Shard 0 frees zone `a`; after UnitManager discards it, shard 1 can allocate it.
        alloc.free_extents(&a, &mut cache);
        for _ in 0..100 {
            cache.drain_grants();
            if cache.standby_len() > 0 {
                break;
            }
            cache.request_refill(1);
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let c = alloc.allocate(1, 64, 64, &mut cache).unwrap();
        assert_eq!(c.total_blocks(), 64);

        alloc.free_extents(&b, &mut cache);
        alloc.free_extents(&c, &mut cache);
        mgr.shutdown();
    }

    #[test]
    fn gc_candidate_selects_lowest_live_sealed_packed_zone() {
        let zone_bytes = 64 * 1024; // 16 blocks
        let (_mgr, mut cache) = test_mgr(3, zone_bytes);
        let mut alloc = LaneZoneAllocator::new(zone_bytes);

        let e0 = alloc.alloc_packed(0, 12, &mut cache).unwrap();
        let e1 = alloc.alloc_packed(0, 10, &mut cache).unwrap(); // seals zone 0
        assert_ne!(alloc.unit_of_block(e0.offset_blocks), alloc.unit_of_block(e1.offset_blocks));
        let u0 = alloc.unit_of_block(e0.offset_blocks);

        // Free 8 of 12 blocks -> 4/16 = 25% live (< 50%).
        let mut part = ExtentList::Empty;
        part.push(Extent::new(e0.offset_blocks, 8));
        alloc.free_extents(&part, &mut cache);

        assert_eq!(alloc.gc_candidate(0, 50), Some(u0));
    }
}
