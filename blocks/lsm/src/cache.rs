//! Bounded scan-resistant byte-weighted S3-FIFO caches for decoded SSTable
//! data blocks and level-aware SSTable metadata (Yang et al., SOSP '23).
//!
//! Block caches are thin wrappers over [`morze_cache::S3FifoCache`], storing
//! `Arc<SstBlock>` values so cache hits return a cheap refcounted handle safe
//! across cooperative fiber yields with zero block cloning.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::hash::Hash;
use std::sync::Arc;

use morze_cache::S3FifoCache;
use rustc_hash::FxHashMap;

use crate::sstable::SstBlock;

/// Cache key identifying a single data block within an SSTable (`(sst_id, block_offset)`).
pub type BlockKey = (u64, u64);

/// Cache key identifying a data block across multiple shards (`(chunk_id_128, block_offset)`).
pub type SharedBlockKey = (u128, u64);

const MAX_FREQ: u8 = 3;

#[inline]
fn small_target_weight(max_weight: usize) -> usize {
    if max_weight >= 2 {
        (max_weight / 10).max(1)
    } else {
        0
    }
}

#[inline]
fn cache_caps(max_cached_blocks: usize, max_bytes: usize) -> (usize, usize) {
    let ghost_cap = if max_cached_blocks == usize::MAX {
        (max_bytes / 1024).clamp(16, 65_536)
    } else {
        max_cached_blocks
    };
    let weight_cap = if max_bytes > 0 {
        max_bytes
    } else {
        max_cached_blocks.max(1)
    };
    (weight_cap, ghost_cap)
}

/// Zero-`unsafe`, single-threaded byte-weighted and count-bounded S3-FIFO block
/// cache backed by [`morze_cache::S3FifoCache`].
pub struct GenericBlockCache<K> {
    max_blocks: usize,
    max_bytes: usize,
    current_bytes: usize,
    inner: S3FifoCache<K, Arc<SstBlock>>,
    hits: u64,
    misses: u64,
}

impl<K: Copy + Eq + Hash> GenericBlockCache<K> {
    /// Create a count-bounded S3-FIFO block cache (unlimited bytes).
    pub fn new(max_cached_blocks: usize) -> Self {
        Self::with_limits(max_cached_blocks, 0)
    }

    /// Create a byte-bounded S3-FIFO block cache (unlimited block count).
    pub fn with_byte_limit(max_bytes: usize) -> Self {
        Self::with_limits(usize::MAX, max_bytes)
    }

    /// Create a cache enforcing both block-count and byte limits.
    /// A value of `0` for `max_bytes` disables byte-based eviction.
    pub fn with_limits(max_cached_blocks: usize, max_bytes: usize) -> Self {
        let (weight_cap, ghost_cap) = cache_caps(max_cached_blocks, max_bytes);
        Self {
            max_blocks: max_cached_blocks,
            max_bytes,
            current_bytes: 0,
            inner: S3FifoCache::with_capacities(weight_cap, ghost_cap),
            hits: 0,
            misses: 0,
        }
    }

    pub fn capacity(&self) -> usize { self.max_blocks }
    pub fn max_bytes(&self) -> usize { self.max_bytes }
    pub fn current_bytes(&self) -> usize { self.current_bytes }
    pub fn len(&self) -> usize { self.inner.len() }
    pub fn is_empty(&self) -> bool { self.inner.is_empty() }
    pub fn hits(&self) -> u64 { self.hits }
    pub fn misses(&self) -> u64 { self.misses }
    pub fn evictions(&self) -> u64 { self.inner.evictions() }

    /// Look up a cached block without cloning and bump its S3-FIFO `freq`.
    pub fn get(&mut self, key: K) -> Option<&SstBlock> {
        let Some(block) = self.inner.get(&key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        Some(block.as_ref())
    }

    /// Look up a cached block, bump its S3-FIFO `freq`, and return a cheap `Arc` handle.
    pub fn get_arc(&mut self, key: K) -> Option<Arc<SstBlock>> {
        let Some(block) = self.inner.get(&key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        Some(Arc::clone(block))
    }

    /// Look up a cached block without updating S3-FIFO state or counters.
    pub fn peek(&self, key: K) -> Option<&SstBlock> {
        self.inner.peek(&key).map(Arc::as_ref)
    }

    /// Insert a decoded block into the cache, evicting via S3-FIFO if over budget.
    pub fn insert(&mut self, key: K, block: SstBlock) {
        self.insert_arc(key, Arc::new(block));
    }

    /// Insert an `Arc<SstBlock>` into the cache, evicting via S3-FIFO if over budget.
    pub fn insert_arc(&mut self, key: K, block: Arc<SstBlock>) {
        if self.max_blocks == 0 {
            return;
        }
        let block_bytes = block.estimated_bytes();
        let entry_weight = if self.max_bytes > 0 { block_bytes } else { 1 };
        let target_small = if self.max_bytes > 0 {
            small_target_weight(self.max_bytes)
        } else {
            small_target_weight(self.max_blocks)
        };

        // Update existing entry in place first so `current_bytes` reflects the delta.
        if let Some(existing) = self.inner.peek(&key) {
            let old_bytes = existing.estimated_bytes();
            self.current_bytes = self
                .current_bytes
                .saturating_sub(old_bytes)
                .saturating_add(block_bytes);
            self.inner.insert_without_evict(key, block, entry_weight);
            while self.needs_eviction(0, 0) {
                let Some((_, evicted)) = self.inner.evict_one_unprotected_entry(target_small)
                else {
                    break;
                };
                self.current_bytes = self
                    .current_bytes
                    .saturating_sub(evicted.estimated_bytes());
            }
            return;
        }

        // If a single block exceeds `max_bytes`, this loop evicts all prior
        // entries and retains the oversized block as the sole cached entry so
        // cursors waiting on `NeedBlock` always make forward progress.
        while self.needs_eviction(1, block_bytes) {
            let Some((_, evicted)) = self.inner.evict_one_unprotected_entry(target_small) else {
                break;
            };
            self.current_bytes = self
                .current_bytes
                .saturating_sub(evicted.estimated_bytes());
        }

        self.inner.insert_without_evict(key, block, entry_weight);
        self.current_bytes = self.current_bytes.saturating_add(block_bytes);
    }

    #[inline]
    pub fn needs_eviction(&self, incoming_blocks: usize, incoming_bytes: usize) -> bool {
        let over_blocks = self.inner.len().saturating_add(incoming_blocks) > self.max_blocks;
        let over_bytes = self.max_bytes > 0
            && self.current_bytes.saturating_add(incoming_bytes) > self.max_bytes;
        (over_blocks || over_bytes) && self.inner.evictable_len() > 0
    }

    /// Clear all cached blocks and ghost history.
    pub fn clear(&mut self) {
        let (weight_cap, ghost_cap) = cache_caps(self.max_blocks, self.max_bytes);
        self.inner = S3FifoCache::with_capacities(weight_cap, ghost_cap);
        self.current_bytes = 0;
    }
}

/// Per-SSTable S3-FIFO block cache keyed by `(sst_id, block_offset)`.
pub type BlockCache = GenericBlockCache<BlockKey>;

/// Cross-shard S3-FIFO block cache keyed by `(chunk_id_128, block_offset)`.
pub type SharedBlockCache = GenericBlockCache<SharedBlockKey>;

impl BlockCache {
    /// Remove all cached blocks belonging to `sst_id`.
    pub fn evict_sst(&mut self, sst_id: u64) {
        let keys: Vec<BlockKey> = self
            .inner
            .iter()
            .filter_map(|(&k, _, _)| if k.0 == sst_id { Some(k) } else { None })
            .collect();
        for key in keys {
            if let Some(removed) = self.inner.remove(&key) {
                self.current_bytes = self.current_bytes.saturating_sub(removed.estimated_bytes());
            }
        }
    }
}

impl SharedBlockCache {
    /// Remove all cached blocks belonging to `chunk_id`.
    pub fn evict_chunk(&mut self, chunk_id: u128) {
        let keys: Vec<SharedBlockKey> = self
            .inner
            .iter()
            .filter_map(|(&k, _, _)| if k.0 == chunk_id { Some(k) } else { None })
            .collect();
        for key in keys {
            if let Some(removed) = self.inner.remove(&key) {
                self.current_bytes = self.current_bytes.saturating_sub(removed.estimated_bytes());
            }
        }
    }
}

/// Lock-free single-lane cell hosting a [`SharedBlockCache`].
///
/// Mirrors the single-lane ownership discipline: zero mutexes and zero
/// cross-thread atomics on the hot path, guarded by a non-atomic re-entrancy
/// flag (`assert!(!*in_use)`) cleared on drop.
struct LaneBlockCacheCell {
    cache: UnsafeCell<SharedBlockCache>,
    in_use: UnsafeCell<bool>,
}

// Safety: `LaneBlockCache` is strictly single-lane owned. Clones may only be
// shared among shards attached to the same lane reactor thread; concurrent
// access from multiple threads is UB and prohibited by the `unsafe` constructors.
#[allow(unsafe_code)]
unsafe impl Send for LaneBlockCacheCell {}
#[allow(unsafe_code)]
unsafe impl Sync for LaneBlockCacheCell {}

struct InUseGuard {
    flag: *mut bool,
}

impl Drop for InUseGuard {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        // Safety: The owning `LaneBlockCacheCell` outlives the guard, and only
        // one guard exists at a time on the owning lane thread.
        unsafe {
            *self.flag = false;
        }
    }
}

/// Lock-free, single-lane shareable handle to a byte-bounded [`SharedBlockCache`].
///
/// Clones are cheap `Arc::clone`s intended to share one S3-FIFO block cache
/// across all open shards owned by a single lane thread with zero mutexes.
#[derive(Clone)]
pub struct LaneBlockCache(Arc<LaneBlockCacheCell>);

impl LaneBlockCache {
    /// Create a new lane-local shared block cache enforcing both block-count and
    /// byte limits.
    ///
    /// # Safety
    /// All clones of the returned `LaneBlockCache` must only be accessed from a
    /// single lane thread (never concurrently from multiple threads).
    #[allow(unsafe_code)]
    pub unsafe fn new(max_blocks: usize, max_bytes: usize) -> Self {
        Self(Arc::new(LaneBlockCacheCell {
            cache: UnsafeCell::new(SharedBlockCache::with_limits(max_blocks, max_bytes)),
            in_use: UnsafeCell::new(false),
        }))
    }

    /// Create a new byte-bounded lane-local shared block cache (unlimited block count).
    ///
    /// # Safety
    /// All clones of the returned `LaneBlockCache` must only be accessed from a
    /// single lane thread (never concurrently from multiple threads).
    #[allow(unsafe_code)]
    pub unsafe fn with_byte_limit(max_bytes: usize) -> Self {
        Self(Arc::new(LaneBlockCacheCell {
            cache: UnsafeCell::new(SharedBlockCache::with_byte_limit(max_bytes)),
            in_use: UnsafeCell::new(false),
        }))
    }

    /// Borrow the underlying [`SharedBlockCache`] immutably for the duration of `f`.
    ///
    /// Panics if called re-entrantly on the same cache instance.
    #[allow(unsafe_code)]
    pub fn with_cache<R>(&self, f: impl FnOnce(&SharedBlockCache) -> R) -> R {
        let flag = self.0.in_use.get();
        // Safety: Single-lane ownership guarantees no concurrent thread accesses
        // `in_use` or `cache`, and the assertion prevents re-entrant aliasing.
        unsafe {
            assert!(!*flag, "LaneBlockCache re-entrant access detected");
            *flag = true;
            let _guard = InUseGuard { flag };
            f(&*self.0.cache.get())
        }
    }

    /// Borrow the underlying [`SharedBlockCache`] mutably for the duration of `f`.
    ///
    /// Panics if called re-entrantly on the same cache instance.
    #[allow(unsafe_code)]
    pub fn with_cache_mut<R>(&self, f: impl FnOnce(&mut SharedBlockCache) -> R) -> R {
        let flag = self.0.in_use.get();
        // Safety: Single-lane ownership guarantees no concurrent thread accesses
        // `in_use` or `cache`, and the assertion prevents re-entrant aliasing.
        unsafe {
            assert!(!*flag, "LaneBlockCache re-entrant access detected");
            *flag = true;
            let _guard = InUseGuard { flag };
            f(&mut *self.0.cache.get())
        }
    }

    pub fn hits(&self) -> u64 { self.with_cache(SharedBlockCache::hits) }
    pub fn misses(&self) -> u64 { self.with_cache(SharedBlockCache::misses) }
    pub fn evictions(&self) -> u64 { self.with_cache(SharedBlockCache::evictions) }
    pub fn current_bytes(&self) -> usize { self.with_cache(SharedBlockCache::current_bytes) }
    pub fn len(&self) -> usize { self.with_cache(SharedBlockCache::len) }
    pub fn is_empty(&self) -> bool { self.with_cache(SharedBlockCache::is_empty) }
    pub fn max_bytes(&self) -> usize { self.with_cache(SharedBlockCache::max_bytes) }
}

struct MetaEntry<V> {
    value: Arc<V>,
    level: u32,
    bytes: usize,
    freq: u8,
    gen: u64,
}

/// Byte-bounded, level-aware metadata cache (Bloom + index).
///
/// Entries at `level <= pin_max_level` (default `1`, i.e. L0 & L1) are pinned
/// ahead of cold `L2+` entries. When `current_bytes > max_bytes`, cold entries
/// are evicted first using a CLOCK/S3-FIFO sweep; pinned entries are evicted
/// only if pinned bytes alone exceed `max_bytes`.
pub struct ByteMetaCache<V> {
    max_bytes: usize,
    pin_max_level: u32,
    current_bytes: usize,
    next_gen: u64,
    map: FxHashMap<u64, MetaEntry<V>>,
    cold_queue: VecDeque<(u64, u64)>,
    pinned_queue: VecDeque<(u64, u64)>,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl<V> ByteMetaCache<V> {
    /// Create a new level-aware metadata cache with `max_bytes` budget.
    pub fn new(max_bytes: usize, pin_max_level: u32) -> Self {
        Self {
            max_bytes,
            pin_max_level,
            current_bytes: 0,
            next_gen: 1,
            map: FxHashMap::default(),
            cold_queue: VecDeque::new(),
            pinned_queue: VecDeque::new(),
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    pub fn len(&self) -> usize { self.map.len() }
    pub fn is_empty(&self) -> bool { self.map.is_empty() }
    pub fn current_bytes(&self) -> usize { self.current_bytes }
    pub fn max_bytes(&self) -> usize { self.max_bytes }

    /// Total evictions performed.
    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    /// Total cache hits.
    pub fn hits(&self) -> u64 {
        self.hits
    }

    /// Total cache misses.
    pub fn misses(&self) -> u64 {
        self.misses
    }

    /// Borrow a cached metadata entry without mutating hit counters.
    pub fn get(&self, sst_id: u64) -> Option<&V> {
        self.map.get(&sst_id).map(|e| e.value.as_ref())
    }

    /// Look up and bump hit frequency, returning an `Arc<V>` handle.
    pub fn get_arc(&mut self, sst_id: u64) -> Option<Arc<V>> {
        if let Some(entry) = self.map.get_mut(&sst_id) {
            self.hits += 1;
            entry.freq = entry.freq.saturating_add(1).min(MAX_FREQ);
            Some(entry.value.clone())
        } else {
            self.misses += 1;
            None
        }
    }

    /// Insert metadata for `sst_id` at `level` with estimated footprint `bytes`.
    pub fn insert(&mut self, sst_id: u64, level: u32, bytes: usize, value: V) {
        if self.max_bytes == 0 {
            return;
        }
        if bytes > self.max_bytes {
            self.remove(sst_id);
            return;
        }
        if let Some(old) = self.map.remove(&sst_id) {
            self.current_bytes = self.current_bytes.saturating_sub(old.bytes);
        }
        while self.current_bytes.saturating_add(bytes) > self.max_bytes && !self.map.is_empty() {
            if !self.evict_one() {
                break;
            }
        }
        let gen = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1);
        self.current_bytes = self.current_bytes.saturating_add(bytes);
        self.map.insert(
            sst_id,
            MetaEntry {
                value: Arc::new(value),
                level,
                bytes,
                freq: 0,
                gen,
            },
        );
        if level <= self.pin_max_level {
            self.pinned_queue.push_back((sst_id, gen));
        } else {
            self.cold_queue.push_back((sst_id, gen));
        }
    }

    /// Remove metadata for `sst_id`, returning `true` if it was present.
    pub fn remove(&mut self, sst_id: u64) -> bool {
        if let Some(entry) = self.map.remove(&sst_id) {
            self.current_bytes = self.current_bytes.saturating_sub(entry.bytes);
            true
        } else {
            false
        }
    }

    /// Compact stale IDs from the eviction queues when they grow overly large.
    pub fn compact_queues(&mut self) {
        let limit = self.map.len().saturating_mul(2).max(1024);
        if self.cold_queue.len() > limit {
            self.cold_queue.retain(|(id, gen)| {
                self.map
                    .get(id)
                    .is_some_and(|e| e.gen == *gen && e.level > self.pin_max_level)
            });
        }
        if self.pinned_queue.len() > limit {
            self.pinned_queue.retain(|(id, gen)| {
                self.map
                    .get(id)
                    .is_some_and(|e| e.gen == *gen && e.level <= self.pin_max_level)
            });
        }
    }

    fn evict_one(&mut self) -> bool {
        if self.evict_from_queue(false) {
            return true;
        }
        self.evict_from_queue(true)
    }

    fn evict_from_queue(&mut self, pinned: bool) -> bool {
        let queue = if pinned {
            &mut self.pinned_queue
        } else {
            &mut self.cold_queue
        };
        let pin_max = self.pin_max_level;
        let max_iters = queue.len().saturating_mul(4).max(1);
        for _ in 0..max_iters {
            let Some((id, gen)) = queue.pop_front() else {
                return false;
            };
            let matches_tier = match self.map.get(&id) {
                Some(e) => e.gen == gen && (e.level <= pin_max) == pinned,
                None => continue,
            };
            if !matches_tier {
                continue;
            }
            if let Some(entry) = self.map.get_mut(&id) {
                if entry.freq > 0 {
                    entry.freq -= 1;
                    queue.push_back((id, gen));
                    continue;
                }
            }
            if let Some(removed) = self.map.remove(&id) {
                self.current_bytes = self.current_bytes.saturating_sub(removed.bytes);
                self.evictions += 1;
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
#[path = "cache_tests.rs"]
mod tests;
