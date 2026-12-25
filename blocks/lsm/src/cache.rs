//! Bounded LRU cache for decoded SSTable data blocks keyed by `(sst_id, block_offset)`.

use std::collections::HashMap;

use crate::sstable::SstBlock;

/// Cache key identifying a single data block within an immutable SSTable.
pub type BlockKey = (u64, u64);

const NONE: usize = usize::MAX;

struct CacheNode {
    key: BlockKey,
    block: Option<SstBlock>,
    prev: usize,
    next: usize,
    alive: bool,
}

/// Zero-`unsafe`, single-threaded bounded LRU block cache.
pub struct BlockCache {
    capacity: usize,
    map: HashMap<BlockKey, usize>,
    nodes: Vec<CacheNode>,
    free: Vec<usize>,
    head: usize, // most recently used
    tail: usize, // least recently used
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl BlockCache {
    /// Create a new bounded LRU cache storing at most `max_cached_blocks` blocks.
    pub fn new(max_cached_blocks: usize) -> Self {
        Self {
            capacity: max_cached_blocks,
            map: HashMap::with_capacity(max_cached_blocks.min(1024)),
            nodes: Vec::with_capacity(max_cached_blocks.min(1024)),
            free: Vec::new(),
            head: NONE,
            tail: NONE,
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

    /// Look up a cached block without cloning and promote it to MRU on hit.
    pub fn get(&mut self, key: BlockKey) -> Option<&SstBlock> {
        let Some(&idx) = self.map.get(&key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        self.move_to_front(idx);
        self.nodes[idx].block.as_ref()
    }

    /// Look up a cached block without updating LRU order or counters.
    pub fn peek(&self, key: BlockKey) -> Option<&SstBlock> {
        let &idx = self.map.get(&key)?;
        self.nodes[idx].block.as_ref()
    }

    /// Insert a decoded block into the cache, evicting the LRU entry if full.
    pub fn insert(&mut self, key: BlockKey, block: SstBlock) {
        if self.capacity == 0 {
            return;
        }
        if let Some(&idx) = self.map.get(&key) {
            self.nodes[idx].block = Some(block);
            self.move_to_front(idx);
            return;
        }
        if self.map.len() >= self.capacity {
            self.evict_lru();
        }
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = CacheNode {
                key,
                block: Some(block),
                prev: NONE,
                next: NONE,
                alive: true,
            };
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(CacheNode {
                key,
                block: Some(block),
                prev: NONE,
                next: NONE,
                alive: true,
            });
            slot
        };
        self.map.insert(key, idx);
        self.push_front(idx);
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
                self.unlink(idx);
                self.nodes[idx].block = None;
                self.nodes[idx].alive = false;
                self.free.push(idx);
            }
        }
    }

    /// Clear all cached blocks.
    pub fn clear(&mut self) {
        self.map.clear();
        self.nodes.clear();
        self.free.clear();
        self.head = NONE;
        self.tail = NONE;
    }

    fn evict_lru(&mut self) {
        let idx = self.tail;
        if idx == NONE {
            return;
        }
        let key = self.nodes[idx].key;
        self.unlink(idx);
        self.map.remove(&key);
        self.nodes[idx].block = None;
        self.nodes[idx].alive = false;
        self.free.push(idx);
        self.evictions += 1;
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == idx {
            return;
        }
        self.unlink(idx);
        self.push_front(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;
        if prev != NONE {
            self.nodes[prev].next = next;
        } else {
            self.head = next;
        }
        if next != NONE {
            self.nodes[next].prev = prev;
        } else {
            self.tail = prev;
        }
        self.nodes[idx].prev = NONE;
        self.nodes[idx].next = NONE;
    }

    fn push_front(&mut self, idx: usize) {
        self.nodes[idx].prev = NONE;
        self.nodes[idx].next = self.head;
        if self.head != NONE {
            self.nodes[self.head].prev = idx;
        } else {
            self.tail = idx;
        }
        self.head = idx;
    }
}
