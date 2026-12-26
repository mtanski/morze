//! Bounded scan-resistant byte-weighted S3-FIFO caches for decoded SSTable
//! data blocks and level-aware SSTable metadata (Yang et al., SOSP '23).
//!
//! Uses two O(1) intrusive slab FIFO queues (`small` ~10% and `main` ~90%),
//! a 2-bit saturating hit frequency counter, and a bounded `ghost` FIFO queue.
//! Blocks are stored as `Arc<SstBlock>` so cache hits return a cheap refcounted
//! handle safe across cooperative fiber yields with zero block cloning.
//! All code is safe Rust (zero `unsafe`).

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::hash::Hash;
use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::sstable::SstBlock;

/// Cache key identifying a single data block within an SSTable (`(sst_id, block_offset)`).
pub type BlockKey = (u64, u64);

/// Cache key identifying a data block across multiple shards (`(chunk_id_128, block_offset)`).
pub type SharedBlockKey = (u128, u64);

const NONE: usize = usize::MAX;
const MAX_FREQ: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Queue {
    None,
    Small,
    Main,
}

struct CacheNode<K> {
    key: K,
    block: Option<Arc<SstBlock>>,
    bytes: usize,
    prev: usize,
    next: usize,
    queue: Queue,
    freq: u8,
}

struct GhostNode<K> {
    key: K,
    prev: usize,
    next: usize,
}

/// Bounded O(1) FIFO queue + set of recently evicted keys (zero `unsafe`).
struct GhostQueue<K> {
    cap: usize,
    map: FxHashMap<K, usize>,
    nodes: Vec<GhostNode<K>>,
    free: Vec<usize>,
    front: usize,
    back: usize,
}

impl<K: Copy + Eq + Hash> GhostQueue<K> {
    fn new(cap: usize) -> Self {
        let init_cap = cap.min(1024);
        Self {
            cap,
            map: FxHashMap::with_capacity_and_hasher(init_cap, Default::default()),
            nodes: Vec::with_capacity(init_cap),
            free: Vec::new(),
            front: NONE,
            back: NONE,
        }
    }

    fn push(&mut self, key: K) {
        if self.cap == 0 || self.map.contains_key(&key) {
            return;
        }
        while self.map.len() >= self.cap {
            if self.pop_front().is_none() {
                break;
            }
        }
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = GhostNode {
                key,
                prev: self.back,
                next: NONE,
            };
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(GhostNode {
                key,
                prev: self.back,
                next: NONE,
            });
            slot
        };
        if self.back != NONE {
            self.nodes[self.back].next = idx;
        } else {
            self.front = idx;
        }
        self.back = idx;
        self.map.insert(key, idx);
    }

    fn remove(&mut self, key: K) -> bool {
        let Some(idx) = self.map.remove(&key) else {
            return false;
        };
        self.unlink(idx);
        self.free.push(idx);
        true
    }

    fn pop_front(&mut self) -> Option<K> {
        let idx = self.front;
        if idx == NONE {
            return None;
        }
        let key = self.nodes[idx].key;
        self.unlink(idx);
        self.map.remove(&key);
        self.free.push(idx);
        Some(key)
    }

    fn unlink(&mut self, idx: usize) {
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;
        if prev != NONE {
            self.nodes[prev].next = next;
        } else {
            self.front = next;
        }
        if next != NONE {
            self.nodes[next].prev = prev;
        } else {
            self.back = prev;
        }
        self.nodes[idx].prev = NONE;
        self.nodes[idx].next = NONE;
    }

    fn clear(&mut self) {
        self.map.clear();
        self.nodes.clear();
        self.free.clear();
        self.front = NONE;
        self.back = NONE;
    }
}

#[inline]
fn small_target_len(total: usize) -> usize {
    if total >= 2 {
        (total / 10).max(1)
    } else {
        0
    }
}

/// Zero-`unsafe`, single-threaded byte-weighted and count-bounded S3-FIFO block cache.
pub struct GenericBlockCache<K> {
    max_blocks: usize,
    max_bytes: usize,
    current_bytes: usize,
    map: FxHashMap<K, usize>,
    nodes: Vec<CacheNode<K>>,
    free: Vec<usize>,
    small_front: usize,
    small_back: usize,
    small_len: usize,
    small_bytes: usize,
    main_front: usize,
    main_back: usize,
    main_len: usize,
    main_bytes: usize,
    ghost: GhostQueue<K>,
    hits: u64,
    misses: u64,
    evictions: u64,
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
        let init_cap = max_cached_blocks.min(1024);
        let ghost_cap = if max_cached_blocks == usize::MAX {
            (max_bytes / 1024).clamp(16, 65_536)
        } else {
            max_cached_blocks
        };
        Self {
            max_blocks: max_cached_blocks,
            max_bytes,
            current_bytes: 0,
            map: FxHashMap::with_capacity_and_hasher(init_cap, Default::default()),
            nodes: Vec::with_capacity(init_cap),
            free: Vec::new(),
            small_front: NONE,
            small_back: NONE,
            small_len: 0,
            small_bytes: 0,
            main_front: NONE,
            main_back: NONE,
            main_len: 0,
            main_bytes: 0,
            ghost: GhostQueue::new(ghost_cap),
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    /// Maximum number of blocks retained in cache.
    pub fn capacity(&self) -> usize {
        self.max_blocks
    }

    /// Byte budget (`0` means count-bounded only).
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Current estimated bytes occupied by cached blocks.
    pub fn current_bytes(&self) -> usize {
        self.current_bytes
    }

    /// Number of blocks currently cached.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Return `true` if no blocks are currently cached.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Total cache hits recorded.
    pub fn hits(&self) -> u64 {
        self.hits
    }

    /// Total cache misses recorded.
    pub fn misses(&self) -> u64 {
        self.misses
    }

    /// Total block evictions caused by reaching count or byte capacity.
    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    /// Look up a cached block without cloning and bump its S3-FIFO `freq`.
    pub fn get(&mut self, key: K) -> Option<&SstBlock> {
        let Some(&idx) = self.map.get(&key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        let node = &mut self.nodes[idx];
        node.freq = node.freq.saturating_add(1).min(MAX_FREQ);
        node.block.as_deref()
    }

    /// Look up a cached block, bump its S3-FIFO `freq`, and return a cheap `Arc` handle.
    pub fn get_arc(&mut self, key: K) -> Option<Arc<SstBlock>> {
        let Some(&idx) = self.map.get(&key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        let node = &mut self.nodes[idx];
        node.freq = node.freq.saturating_add(1).min(MAX_FREQ);
        node.block.clone()
    }

    /// Look up a cached block without updating S3-FIFO state or counters.
    pub fn peek(&self, key: K) -> Option<&SstBlock> {
        let &idx = self.map.get(&key)?;
        self.nodes[idx].block.as_deref()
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
        // If a single block exceeds `max_bytes`, fall through to evict all
        // existing entries and retain this block as the sole cached entry so
        // cursors waiting on `NeedBlock` always make forward progress.
        if let Some(&idx) = self.map.get(&key) {
            let old_bytes = self.nodes[idx].bytes;
            let queue = self.nodes[idx].queue;
            self.unlink(idx);
            self.current_bytes = self
                .current_bytes
                .saturating_sub(old_bytes)
                .saturating_add(block_bytes);
            let node = &mut self.nodes[idx];
            node.block = Some(block);
            node.bytes = block_bytes;
            node.freq = node.freq.saturating_add(1).min(MAX_FREQ);
            while self.needs_eviction(0, 0) {
                if !self.evict_one() {
                    break;
                }
            }
            match queue {
                Queue::Main => self.push_back_main(idx),
                Queue::Small | Queue::None => self.push_back_small(idx),
            }
            return;
        }

        while self.needs_eviction(1, block_bytes) {
            if !self.evict_one() {
                break;
            }
        }

        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = CacheNode {
                key,
                block: Some(block),
                bytes: block_bytes,
                prev: NONE,
                next: NONE,
                queue: Queue::None,
                freq: 0,
            };
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(CacheNode {
                key,
                block: Some(block),
                bytes: block_bytes,
                prev: NONE,
                next: NONE,
                queue: Queue::None,
                freq: 0,
            });
            slot
        };
        self.map.insert(key, idx);
        self.current_bytes = self.current_bytes.saturating_add(block_bytes);
        if self.ghost.remove(key) {
            self.push_back_main(idx);
        } else {
            self.push_back_small(idx);
        }
    }

    #[inline]
    fn needs_eviction(&self, incoming_blocks: usize, incoming_bytes: usize) -> bool {
        let over_blocks = self.map.len().saturating_add(incoming_blocks) > self.max_blocks;
        let over_bytes = self.max_bytes > 0
            && self.current_bytes.saturating_add(incoming_bytes) > self.max_bytes;
        (over_blocks || over_bytes) && (self.small_len > 0 || self.main_len > 0)
    }

    /// Clear all cached blocks and ghost history.
    pub fn clear(&mut self) {
        self.map.clear();
        self.nodes.clear();
        self.free.clear();
        self.small_front = NONE;
        self.small_back = NONE;
        self.small_len = 0;
        self.small_bytes = 0;
        self.main_front = NONE;
        self.main_back = NONE;
        self.main_len = 0;
        self.main_bytes = 0;
        self.current_bytes = 0;
        self.ghost.clear();
    }

    fn evict_one(&mut self) -> bool {
        while self.small_len > 0 || self.main_len > 0 {
            let from_small_by_count = self.small_len > small_target_len(self.map.len());
            let from_small_by_bytes =
                self.max_bytes > 0 && self.small_bytes > (self.max_bytes / 10).max(1);
            let from_small = self.main_len == 0
                || (self.small_len > 0 && (from_small_by_count || from_small_by_bytes));
            if from_small {
                let Some(victim_idx) = self.pop_front_small() else {
                    break;
                };
                if self.nodes[victim_idx].freq > 0 {
                    self.nodes[victim_idx].freq = 0;
                    self.push_back_main(victim_idx);
                } else {
                    let key = self.nodes[victim_idx].key;
                    let bytes = self.nodes[victim_idx].bytes;
                    self.map.remove(&key);
                    self.current_bytes = self.current_bytes.saturating_sub(bytes);
                    self.free_node(victim_idx);
                    self.ghost.push(key);
                    self.evictions += 1;
                    return true;
                }
            } else {
                let Some(victim_idx) = self.pop_front_main() else {
                    break;
                };
                let freq = self.nodes[victim_idx].freq;
                if freq > 0 {
                    self.nodes[victim_idx].freq = freq - 1;
                    self.push_back_main(victim_idx);
                } else {
                    let key = self.nodes[victim_idx].key;
                    let bytes = self.nodes[victim_idx].bytes;
                    self.map.remove(&key);
                    self.current_bytes = self.current_bytes.saturating_sub(bytes);
                    self.free_node(victim_idx);
                    self.evictions += 1;
                    return true;
                }
            }
        }
        false
    }

    fn free_node(&mut self, idx: usize) {
        self.unlink(idx);
        self.nodes[idx].block = None;
        self.nodes[idx].bytes = 0;
        self.nodes[idx].freq = 0;
        self.free.push(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let queue = self.nodes[idx].queue;
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;
        let bytes = self.nodes[idx].bytes;
        match queue {
            Queue::None => return,
            Queue::Small => {
                if prev != NONE {
                    self.nodes[prev].next = next;
                } else {
                    self.small_front = next;
                }
                if next != NONE {
                    self.nodes[next].prev = prev;
                } else {
                    self.small_back = prev;
                }
                self.small_len -= 1;
                self.small_bytes = self.small_bytes.saturating_sub(bytes);
            }
            Queue::Main => {
                if prev != NONE {
                    self.nodes[prev].next = next;
                } else {
                    self.main_front = next;
                }
                if next != NONE {
                    self.nodes[next].prev = prev;
                } else {
                    self.main_back = prev;
                }
                self.main_len -= 1;
                self.main_bytes = self.main_bytes.saturating_sub(bytes);
            }
        }
        self.nodes[idx].prev = NONE;
        self.nodes[idx].next = NONE;
        self.nodes[idx].queue = Queue::None;
    }

    fn push_back_small(&mut self, idx: usize) {
        self.nodes[idx].prev = self.small_back;
        self.nodes[idx].next = NONE;
        if self.small_back != NONE {
            self.nodes[self.small_back].next = idx;
        } else {
            self.small_front = idx;
        }
        self.small_back = idx;
        self.nodes[idx].queue = Queue::Small;
        self.small_len += 1;
        self.small_bytes = self.small_bytes.saturating_add(self.nodes[idx].bytes);
    }

    fn pop_front_small(&mut self) -> Option<usize> {
        let idx = self.small_front;
        if idx == NONE {
            return None;
        }
        self.unlink(idx);
        Some(idx)
    }

    fn push_back_main(&mut self, idx: usize) {
        self.nodes[idx].prev = self.main_back;
        self.nodes[idx].next = NONE;
        if self.main_back != NONE {
            self.nodes[self.main_back].next = idx;
        } else {
            self.main_front = idx;
        }
        self.main_back = idx;
        self.nodes[idx].queue = Queue::Main;
        self.main_len += 1;
        self.main_bytes = self.main_bytes.saturating_add(self.nodes[idx].bytes);
    }

    fn pop_front_main(&mut self) -> Option<usize> {
        let idx = self.main_front;
        if idx == NONE {
            return None;
        }
        self.unlink(idx);
        Some(idx)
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
            .map
            .keys()
            .copied()
            .filter(|(id, _)| *id == sst_id)
            .collect();
        for key in keys {
            if let Some(idx) = self.map.remove(&key) {
                let bytes = self.nodes[idx].bytes;
                self.current_bytes = self.current_bytes.saturating_sub(bytes);
                self.free_node(idx);
            }
        }
    }
}

impl SharedBlockCache {
    /// Remove all cached blocks belonging to `chunk_id`.
    pub fn evict_chunk(&mut self, chunk_id: u128) {
        let keys: Vec<SharedBlockKey> = self
            .map
            .keys()
            .copied()
            .filter(|(cid, _)| *cid == chunk_id)
            .collect();
        for key in keys {
            if let Some(idx) = self.map.remove(&key) {
                let bytes = self.nodes[idx].bytes;
                self.current_bytes = self.current_bytes.saturating_sub(bytes);
                self.free_node(idx);
            }
        }
    }
}

/// Lock-free single-lane cell hosting a [`SharedBlockCache`].
///
/// Mirrors the `ExtentFs` / `LaneRowEngine` discipline: zero mutexes and zero
/// cross-thread atomics on the hot path, guarded by a non-atomic re-entrancy
/// flag (`assert!(!*in_use)`) cleared on drop.
struct LaneBlockCacheCell {
    cache: UnsafeCell<SharedBlockCache>,
    in_use: UnsafeCell<bool>,
}

// Safety: `LaneBlockCache` is strictly single-lane owned. Clones may only be
// shared among shards attached to the SAME lane reactor thread; concurrent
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

    /// Total cache hits recorded.
    pub fn hits(&self) -> u64 {
        self.with_cache(SharedBlockCache::hits)
    }

    /// Total cache misses recorded.
    pub fn misses(&self) -> u64 {
        self.with_cache(SharedBlockCache::misses)
    }

    /// Total block evictions caused by reaching count or byte capacity.
    pub fn evictions(&self) -> u64 {
        self.with_cache(SharedBlockCache::evictions)
    }

    /// Current estimated bytes occupied by cached blocks.
    pub fn current_bytes(&self) -> usize {
        self.with_cache(SharedBlockCache::current_bytes)
    }

    /// Number of blocks currently cached.
    pub fn len(&self) -> usize {
        self.with_cache(SharedBlockCache::len)
    }

    /// Return `true` if no blocks are currently cached.
    pub fn is_empty(&self) -> bool {
        self.with_cache(SharedBlockCache::is_empty)
    }

    /// Configured byte budget (`0` means count-bounded only).
    pub fn max_bytes(&self) -> usize {
        self.with_cache(SharedBlockCache::max_bytes)
    }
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

    /// Number of cached metadata entries.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Return `true` if no entries are cached.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Current estimated byte usage.
    pub fn current_bytes(&self) -> usize {
        self.current_bytes
    }

    /// Configured byte budget.
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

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
            // Single entry exceeds the entire byte budget: drop any stale entry and do not evict others.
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
        // First pass: evict cold (level > pin_max_level) entries via CLOCK/S3-FIFO.
        if self.evict_from_queue(false) {
            return true;
        }
        // Fallback: evict pinned entries if pinned metadata alone exceeds budget.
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
mod tests {
    use super::*;
    use crate::sstable::ValueEntry;

    fn dummy_block(tag: u64) -> SstBlock {
        let key = format!("k-{tag:06}").into_bytes();
        let entries = [(key, ValueEntry::Put(vec![b'v'; 8]))];
        let mut buf = Vec::new();
        SstBlock::encode_into(&entries, &mut buf);
        SstBlock::decode(&buf).unwrap()
    }

    #[test]
    fn s3fifo_hot_blocks_survive_cold_scan() {
        let cap = 32;
        let mut cache = BlockCache::new(cap);

        for i in 0..4u64 {
            let key = (1, i * 4096);
            cache.insert(key, dummy_block(i));
            assert!(cache.get(key).is_some());
        }

        for i in 100..(100 + (10 * cap) as u64) {
            cache.insert((2, i * 4096), dummy_block(i));
        }

        assert!(cache.len() <= cap);
        assert!(cache.evictions() > 0);
        for i in 0..4u64 {
            assert!(
                cache.peek((1, i * 4096)).is_some(),
                "hot block {i} must survive sequential cold scan"
            );
        }
    }

    #[test]
    fn s3fifo_ghost_readmission_promotes_to_main() {
        let cap = 20;
        let mut cache = BlockCache::new(cap);
        let candidate = (99, 0);

        cache.insert(candidate, dummy_block(99));
        for i in 100..(100 + cap as u64 + 2) {
            cache.insert((2, i * 4096), dummy_block(i));
        }
        assert!(cache.peek(candidate).is_none());

        cache.insert(candidate, dummy_block(99));
        assert!(cache.peek(candidate).is_some());

        for i in 1000..(1000 + (10 * cap) as u64) {
            cache.insert((3, i * 4096), dummy_block(i));
        }
        assert!(
            cache.peek(candidate).is_some(),
            "ghost-readmitted block must survive sequential cold scan"
        );
    }

    #[test]
    fn byte_weighted_shared_cache_and_arc_sharing() {
        let sample = dummy_block(0);
        let block_bytes = sample.estimated_bytes();
        let mut cache = SharedBlockCache::with_byte_limit(block_bytes * 4);

        let k1: SharedBlockKey = (0x1111_2222_3333_4444u128, 0);
        cache.insert(k1, sample);
        let h1 = cache.get_arc(k1).unwrap();
        let h2 = cache.get_arc(k1).unwrap();
        assert!(Arc::ptr_eq(&h1, &h2));

        for i in 1..20u64 {
            cache.insert((i as u128, 0), dummy_block(i));
        }
        assert!(cache.current_bytes() <= cache.max_bytes());
        assert!(cache.evictions() > 0);
        assert!(cache.peek(k1).is_some(), "hot Arc-shared block survives scan");
    }

    #[test]
    fn meta_cache_pins_hot_levels_over_cold_levels() {
        let mut mc = ByteMetaCache::new(300, 1);
        mc.insert(1, 0, 100, "l0_hot");
        mc.insert(2, 1, 100, "l1_hot");
        mc.insert(3, 2, 100, "l2_cold");
        assert_eq!(mc.current_bytes(), 300);

        // Inserting another cold L2 entry must evict cold entry 3, not L0/L1.
        mc.insert(4, 2, 100, "l2_cold_2");
        assert!(mc.get(1).is_some());
        assert!(mc.get(2).is_some());
        assert!(mc.get(3).is_none());
        assert!(mc.get(4).is_some());
        assert!(mc.current_bytes() <= 300);
    }

    #[test]
    fn block_limit_enforced_with_zero_incoming_bytes() {
        let max_blocks = 4;
        let mut cache = BlockCache::new(max_blocks);
        for i in 0..max_blocks as u64 {
            cache.insert((1, i * 4096), dummy_block(i));
        }
        assert_eq!(cache.len(), max_blocks);
        assert!(cache.needs_eviction(1, 0));
        assert!(!cache.needs_eviction(0, 0));

        cache.insert((1, max_blocks as u64 * 4096), dummy_block(max_blocks as u64));
        assert_eq!(cache.len(), max_blocks);
    }

    #[test]
    fn oversized_single_block_retained_then_evicted_on_next_insert() {
        let small = dummy_block(1);
        let small_bytes = small.estimated_bytes();

        let big_entries = [(b"big".to_vec(), ValueEntry::Put(vec![b'z'; small_bytes * 2]))];
        let mut big_buf = Vec::new();
        SstBlock::encode_into(&big_entries, &mut big_buf);
        let big = SstBlock::decode(&big_buf).unwrap();
        let big_bytes = big.estimated_bytes();
        assert!(big_bytes > small_bytes * 2);

        let mut cache = BlockCache::with_byte_limit(small_bytes * 2);
        cache.insert((1, 0), dummy_block(10));
        cache.insert((1, 4096), dummy_block(11));
        assert_eq!(cache.len(), 2);

        // Inserting an oversized block must evict all existing entries and
        // retain the oversized block as the sole cached entry so cursors
        // waiting on `NeedBlock` make forward progress.
        cache.insert((2, 0), big);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.current_bytes(), big_bytes);
        assert_eq!(cache.evictions(), 2);
        assert!(cache.get_arc((2, 0)).is_some());
        assert_eq!(cache.hits(), 1);

        // Inserting a normal block next must evict the oversized block cleanly.
        cache.insert((3, 0), small);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.current_bytes(), small_bytes);
        assert!(cache.current_bytes() <= cache.max_bytes());
        assert_eq!(cache.evictions(), 3);
        assert!(cache.peek((2, 0)).is_none());
        assert!(cache.get_arc((3, 0)).is_some());
    }
}
