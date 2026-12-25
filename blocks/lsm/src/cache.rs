//! Bounded scan-resistant S3-FIFO cache for decoded SSTable data blocks
//! keyed by `(sst_id, block_offset)` (Yang et al., SOSP '23).
//!
//! Uses two O(1) intrusive slab FIFO queues (`small` ~10% and `main` ~90%),
//! a 2-bit saturating hit frequency counter, and a bounded `ghost` FIFO queue
//! of evicted `BlockKey` entries. Hits only bump `freq` with zero heap
//! allocations or list relinking. All code is safe Rust (zero `unsafe`).

use rustc_hash::FxHashMap;

use crate::sstable::SstBlock;

/// Cache key identifying a single data block within an immutable SSTable.
pub type BlockKey = (u64, u64);

const NONE: usize = usize::MAX;
const MAX_FREQ: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Queue {
    None,
    Small,
    Main,
}

struct CacheNode {
    key: BlockKey,
    block: Option<SstBlock>,
    prev: usize,
    next: usize,
    queue: Queue,
    freq: u8,
}

struct GhostNode {
    key: BlockKey,
    prev: usize,
    next: usize,
}

/// Bounded O(1) FIFO queue + set of recently evicted `BlockKey` entries (zero `unsafe`).
struct GhostQueue {
    cap: usize,
    map: FxHashMap<BlockKey, usize>,
    nodes: Vec<GhostNode>,
    free: Vec<usize>,
    front: usize, // oldest
    back: usize,  // newest
}

impl GhostQueue {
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

    fn push(&mut self, key: BlockKey) {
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

    fn remove(&mut self, key: BlockKey) -> bool {
        let Some(idx) = self.map.remove(&key) else {
            return false;
        };
        self.unlink(idx);
        self.free.push(idx);
        true
    }

    fn pop_front(&mut self) -> Option<BlockKey> {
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
fn small_target(capacity: usize) -> usize {
    if capacity >= 2 {
        (capacity / 10).max(1)
    } else {
        0
    }
}

/// Zero-`unsafe`, single-threaded bounded S3-FIFO block cache.
pub struct BlockCache {
    capacity: usize,
    map: FxHashMap<BlockKey, usize>,
    nodes: Vec<CacheNode>,
    free: Vec<usize>,
    /// Small FIFO queue (~10% of capacity): oldest at `small_front`, newest at `small_back`.
    small_front: usize,
    small_back: usize,
    small_len: usize,
    /// Main FIFO/CLOCK queue (~90% of capacity): oldest at `main_front`, newest at `main_back`.
    main_front: usize,
    main_back: usize,
    main_len: usize,
    /// Bounded ghost queue of block keys evicted from `small`.
    ghost: GhostQueue,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl BlockCache {
    /// Create a new bounded S3-FIFO cache storing at most `max_cached_blocks` blocks.
    pub fn new(max_cached_blocks: usize) -> Self {
        let init_cap = max_cached_blocks.min(1024);
        Self {
            capacity: max_cached_blocks,
            map: FxHashMap::with_capacity_and_hasher(init_cap, Default::default()),
            nodes: Vec::with_capacity(init_cap),
            free: Vec::new(),
            small_front: NONE,
            small_back: NONE,
            small_len: 0,
            main_front: NONE,
            main_back: NONE,
            main_len: 0,
            ghost: GhostQueue::new(max_cached_blocks),
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    /// Maximum number of blocks retained in cache.
    pub fn capacity(&self) -> usize {
        self.capacity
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

    /// Total block evictions caused by reaching capacity.
    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    /// Look up a cached block without cloning and saturating-increment its
    /// hit frequency (single byte update, no relinking).
    pub fn get(&mut self, key: BlockKey) -> Option<&SstBlock> {
        let Some(&idx) = self.map.get(&key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        let node = &mut self.nodes[idx];
        node.freq = node.freq.saturating_add(1).min(MAX_FREQ);
        node.block.as_ref()
    }

    /// Look up a cached block without updating S3-FIFO state or counters.
    pub fn peek(&self, key: BlockKey) -> Option<&SstBlock> {
        let &idx = self.map.get(&key)?;
        self.nodes[idx].block.as_ref()
    }

    /// Insert a decoded block into the cache, evicting via S3-FIFO if full.
    pub fn insert(&mut self, key: BlockKey, block: SstBlock) {
        if self.capacity == 0 {
            return;
        }
        if let Some(&idx) = self.map.get(&key) {
            let node = &mut self.nodes[idx];
            node.block = Some(block);
            node.freq = node.freq.saturating_add(1).min(MAX_FREQ);
            return;
        }
        if self.map.len() >= self.capacity {
            self.evict_one();
        }
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = CacheNode {
                key,
                block: Some(block),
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
                prev: NONE,
                next: NONE,
                queue: Queue::None,
                freq: 0,
            });
            slot
        };
        self.map.insert(key, idx);
        if self.ghost.remove(key) {
            self.push_back_main(idx);
        } else {
            self.push_back_small(idx);
        }
    }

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
                self.free_node(idx);
            }
        }
    }

    /// Clear all cached blocks and ghost history.
    pub fn clear(&mut self) {
        self.map.clear();
        self.nodes.clear();
        self.free.clear();
        self.small_front = NONE;
        self.small_back = NONE;
        self.small_len = 0;
        self.main_front = NONE;
        self.main_back = NONE;
        self.main_len = 0;
        self.ghost.clear();
    }

    fn evict_one(&mut self) {
        let target_small = small_target(self.capacity);
        while self.len() >= self.capacity && (self.small_len > 0 || self.main_len > 0) {
            let from_small = self.small_len > target_small || self.main_len == 0;
            if from_small {
                let Some(victim_idx) = self.pop_front_small() else {
                    break;
                };
                if self.nodes[victim_idx].freq > 0 {
                    self.nodes[victim_idx].freq = 0;
                    self.push_back_main(victim_idx);
                } else {
                    let key = self.nodes[victim_idx].key;
                    self.map.remove(&key);
                    self.free_node(victim_idx);
                    self.ghost.push(key);
                    self.evictions += 1;
                    return;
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
                    self.map.remove(&key);
                    self.free_node(victim_idx);
                    self.evictions += 1;
                    return;
                }
            }
        }
    }

    fn free_node(&mut self, idx: usize) {
        self.unlink(idx);
        self.nodes[idx].block = None;
        self.nodes[idx].freq = 0;
        self.free.push(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let queue = self.nodes[idx].queue;
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;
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

        // Insert 4 hot blocks and hit each once (freq = 1).
        for i in 0..4u64 {
            let key = (1, i * 4096);
            cache.insert(key, dummy_block(i));
            assert!(cache.get(key).is_some());
        }

        // Sequential scan of 10 * cap cold blocks.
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

        // Re-inserting candidate hits ghost and promotes it directly to main.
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
}
