//! Generic bounded scan-resistant S3-FIFO cache (Yang et al., SOSP '23).
//!
//! Supports both count-weighted (`weight = 1`, e.g. metadata page caches) and
//! byte-weighted (e.g. SSTable block caches) admission and eviction, plus
//! pinned entries (`Queue::None`) that are excluded from eviction until unpinned.
//!
//! Evictable entries live in two O(1) intrusive slab FIFO queues (`small` ~10%
//! and `main` ~90%) with a 2-bit saturating hit frequency counter and a bounded
//! `ghost` FIFO queue of recently evicted keys. Cache hits only increment a
//! single byte (`freq`) with zero heap allocations or list relinking. All code
//! is safe Rust (zero `unsafe`).

use std::hash::Hash;

use rustc_hash::FxHashMap;

const NONE: usize = usize::MAX;
const MAX_FREQ: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Queue {
    None,
    Small,
    Main,
}

#[derive(Debug)]
struct CacheNode<K, V> {
    key: K,
    value: Option<V>,
    weight: usize,
    prev: usize,
    next: usize,
    queue: Queue,
    freq: u8,
}

#[derive(Debug)]
struct GhostNode<K> {
    key: K,
    prev: usize,
    next: usize,
}

/// Bounded O(1) FIFO queue + set of recently evicted keys (zero `unsafe`).
#[derive(Debug)]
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

    fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
        while self.map.len() > self.cap {
            if self.pop_front().is_none() {
                break;
            }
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

    fn remove(&mut self, key: &K) -> bool {
        let Some(idx) = self.map.remove(key) else {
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
}

#[inline]
fn small_target(max_weight: usize) -> usize {
    if max_weight >= 2 {
        (max_weight / 10).max(1)
    } else {
        0
    }
}

/// Bounded scan-resistant S3-FIFO slab cache with pinned-entry support.
#[derive(Debug)]
pub struct S3FifoCache<K, V> {
    max_weight: usize,
    map: FxHashMap<K, usize>,
    nodes: Vec<CacheNode<K, V>>,
    free: Vec<usize>,
    small_front: usize,
    small_back: usize,
    small_len: usize,
    small_weight: usize,
    main_front: usize,
    main_back: usize,
    main_len: usize,
    main_weight: usize,
    pinned_len: usize,
    pinned_weight: usize,
    ghost: GhostQueue<K>,
    evictions: u64,
}

impl<K: Copy + Eq + Hash, V> S3FifoCache<K, V> {
    /// Construct a count-weighted cache (`weight = 1` per entry) with matching ghost capacity.
    pub fn new(max_entries: usize) -> Self {
        let cap = max_entries.max(1);
        Self::with_capacities(cap, cap)
    }

    /// Construct a cache with explicit evictable weight limit and ghost queue entry cap.
    pub fn with_capacities(max_weight: usize, ghost_cap: usize) -> Self {
        let max_weight = max_weight.max(1);
        let init_cap = max_weight.min(1024);
        Self {
            max_weight,
            map: FxHashMap::with_capacity_and_hasher(init_cap, Default::default()),
            nodes: Vec::with_capacity(init_cap),
            free: Vec::new(),
            small_front: NONE,
            small_back: NONE,
            small_len: 0,
            small_weight: 0,
            main_front: NONE,
            main_back: NONE,
            main_len: 0,
            main_weight: 0,
            pinned_len: 0,
            pinned_weight: 0,
            ghost: GhostQueue::new(ghost_cap),
            evictions: 0,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    #[inline]
    pub fn evictable_len(&self) -> usize {
        self.small_len + self.main_len
    }

    #[inline]
    pub fn pinned_len(&self) -> usize {
        self.pinned_len
    }

    #[inline]
    pub fn evictable_weight(&self) -> usize {
        self.small_weight + self.main_weight
    }

    #[inline]
    pub fn pinned_weight(&self) -> usize {
        self.pinned_weight
    }

    #[inline]
    pub fn max_weight(&self) -> usize {
        self.max_weight
    }

    #[inline]
    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    #[inline]
    pub fn set_max_weight(&mut self, max_weight: usize) {
        self.max_weight = max_weight.max(1);
    }

    #[inline]
    pub fn set_ghost_cap(&mut self, ghost_cap: usize) {
        self.ghost.set_cap(ghost_cap);
    }

    #[inline]
    pub fn contains(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    #[inline]
    pub fn is_pinned(&self, key: &K) -> bool {
        self.map
            .get(key)
            .is_some_and(|&idx| self.nodes[idx].queue == Queue::None)
    }

    /// Look up `key`, bumping its saturating 2-bit hit counter if evictable.
    #[inline]
    pub fn get(&mut self, key: &K) -> Option<&V> {
        let &idx = self.map.get(key)?;
        let node = &mut self.nodes[idx];
        if node.queue != Queue::None {
            node.freq = node.freq.saturating_add(1).min(MAX_FREQ);
        }
        node.value.as_ref()
    }

    /// Look up `key` without modifying S3-FIFO frequency or queue state.
    #[inline]
    pub fn peek(&self, key: &K) -> Option<&V> {
        let &idx = self.map.get(key)?;
        self.nodes[idx].value.as_ref()
    }

    /// Mutably borrow `key`'s value without changing queue membership or frequency.
    #[inline]
    pub fn peek_mut(&mut self, key: &K) -> Option<&mut V> {
        let &idx = self.map.get(key)?;
        self.nodes[idx].value.as_mut()
    }

    /// Insert or refresh an evictable entry, evicting down to `max_weight`.
    pub fn insert_evictable(&mut self, key: K, value: V, weight: usize) {
        self.insert_evictable_except(key, value, weight, |_, _| false);
    }

    /// Insert or refresh an evictable entry without running eviction.
    ///
    /// Callers enforcing custom or dual admission limits (e.g., entry count and
    /// byte weight) should invoke [`Self::evict_one_unprotected`] before calling
    /// this method so an oversized single entry can evict prior entries and stay
    /// cached.
    pub fn insert_without_evict(&mut self, key: K, value: V, weight: usize) {
        if let Some(&idx) = self.map.get(&key) {
            let old_queue = self.nodes[idx].queue;
            let old_weight = self.nodes[idx].weight;
            self.nodes[idx].value = Some(value);
            self.nodes[idx].weight = weight;
            match old_queue {
                Queue::Small => {
                    self.small_weight = self.small_weight - old_weight + weight;
                    self.nodes[idx].freq = self.nodes[idx].freq.saturating_add(1).min(MAX_FREQ);
                }
                Queue::Main => {
                    self.main_weight = self.main_weight - old_weight + weight;
                    self.nodes[idx].freq = self.nodes[idx].freq.saturating_add(1).min(MAX_FREQ);
                }
                Queue::None => {
                    self.pinned_len -= 1;
                    self.pinned_weight -= old_weight;
                    self.push_back_main(idx);
                }
            }
            return;
        }
        let idx = self.alloc_node(key, value, weight);
        self.map.insert(key, idx);
        if self.ghost.remove(&key) {
            self.push_back_main(idx);
        } else {
            self.push_back_small(idx);
        }
    }

    /// Perform a single S3-FIFO eviction pass until one evictable entry is dropped.
    ///
    /// Uses `target_small_weight` to choose between the `small` and `main` queues
    /// (`small_weight > target_small_weight || main_len == 0`). Promotes `small`
    /// entries with `freq > 0` to `main`, decrements `main` entries with `freq > 0`,
    /// pushes evicted `small` keys into `ghost`, and increments [`Self::evictions`].
    /// Returns `false` if no evictable entry exists.
    pub fn evict_one_unprotected(&mut self, target_small_weight: usize) -> bool {
        self.evict_one_unprotected_entry(target_small_weight)
            .is_some()
    }

    /// Like [`Self::evict_one_unprotected`], returning the evicted `(key, value)` pair
    /// so callers tracking secondary budgets (such as byte size on a count-bounded cache)
    /// can update them in O(1).
    pub fn evict_one_unprotected_entry(&mut self, target_small_weight: usize) -> Option<(K, V)> {
        while self.evictable_len() > 0 {
            let from_small = self.small_weight > target_small_weight || self.main_len == 0;
            if from_small {
                let victim_idx = self.pop_front_small()?;
                if self.nodes[victim_idx].freq > 0 {
                    self.nodes[victim_idx].freq = 0;
                    self.push_back_main(victim_idx);
                } else {
                    let key = self.nodes[victim_idx].key;
                    self.map.remove(&key);
                    let val = self.free_node_already_unlinked(victim_idx);
                    self.ghost.push(key);
                    self.evictions += 1;
                    return val.map(|v| (key, v));
                }
            } else {
                let victim_idx = self.pop_front_main()?;
                let freq = self.nodes[victim_idx].freq;
                if freq > 0 {
                    self.nodes[victim_idx].freq = freq - 1;
                    self.push_back_main(victim_idx);
                } else {
                    let key = self.nodes[victim_idx].key;
                    self.map.remove(&key);
                    let val = self.free_node_already_unlinked(victim_idx);
                    self.evictions += 1;
                    return val.map(|v| (key, v));
                }
            }
        }
        None
    }

    /// Insert or refresh an evictable entry, evicting down to `max_weight`
    /// while skipping any entry for which `keep_pinned(k, v)` returns `true`.
    pub fn insert_evictable_except<F>(
        &mut self,
        key: K,
        value: V,
        weight: usize,
        mut keep_pinned: F,
    ) where
        F: FnMut(&K, &V) -> bool,
    {
        self.insert_without_evict(key, value, weight);
        self.evict_except(&mut keep_pinned);
    }

    /// Insert or update a pinned entry (never evicted until unpinned).
    pub fn insert_pinned(&mut self, key: K, value: V, weight: usize) {
        if let Some(&idx) = self.map.get(&key) {
            if self.nodes[idx].queue != Queue::None {
                self.unlink_evictable(idx);
                self.pinned_len += 1;
                self.pinned_weight += weight;
            } else {
                let old_weight = self.nodes[idx].weight;
                self.pinned_weight = self.pinned_weight - old_weight + weight;
            }
            self.nodes[idx].value = Some(value);
            self.nodes[idx].weight = weight;
            self.nodes[idx].freq = 0;
        } else {
            let idx = self.alloc_node(key, value, weight);
            self.map.insert(key, idx);
            self.pinned_len += 1;
            self.pinned_weight += weight;
        }
    }

    /// Pin an existing entry in place (excluding it from eviction) and return `&mut V`.
    pub fn pin(&mut self, key: &K) -> Option<&mut V> {
        let &idx = self.map.get(key)?;
        if self.nodes[idx].queue != Queue::None {
            let w = self.nodes[idx].weight;
            self.unlink_evictable(idx);
            self.pinned_len += 1;
            self.pinned_weight += w;
        }
        self.nodes[idx].value.as_mut()
    }

    /// Move an existing pinned entry into the back of `main` so it becomes evictable.
    /// Returns `true` if the entry existed and transitioned from pinned to evictable.
    pub fn unpin_to_main(&mut self, key: &K) -> bool {
        let Some(&idx) = self.map.get(key) else {
            return false;
        };
        if self.nodes[idx].queue != Queue::None {
            return false;
        }
        let w = self.nodes[idx].weight;
        self.pinned_len -= 1;
        self.pinned_weight -= w;
        self.push_back_main(idx);
        true
    }

    /// Move an existing entry to `new_key`, removing any previous occupant of `new_key`.
    /// Preserves queue membership, pin state, weight, and hit frequency.
    pub fn rekey(&mut self, old_key: &K, new_key: K) {
        if *old_key == new_key {
            return;
        }
        if let Some(evicted_idx) = self.map.remove(&new_key) {
            self.free_node(evicted_idx);
        }
        if let Some(idx) = self.map.remove(old_key) {
            self.nodes[idx].key = new_key;
            self.map.insert(new_key, idx);
        }
    }

    /// Remove and return the value associated with `key`, if present.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let idx = self.map.remove(key)?;
        self.free_node(idx)
    }

    /// Iterate over all entries yielding `(key, value, is_pinned)`.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V, bool)> {
        self.map.values().filter_map(|&idx| {
            let node = &self.nodes[idx];
            node.value
                .as_ref()
                .map(|v| (&node.key, v, node.queue == Queue::None))
        })
    }

    /// Evict evictable entries via S3-FIFO until `evictable_weight() <= max_weight()`.
    pub fn evict_if_needed(&mut self) {
        self.evict_except(|_, _| false);
    }

    /// Evict evictable entries via S3-FIFO until `evictable_weight() <= max_weight()`,
    /// rotating any entry for which `keep_pinned(k, v)` returns `true` to the back of `main`.
    pub fn evict_except<F>(&mut self, mut keep_pinned: F)
    where
        F: FnMut(&K, &V) -> bool,
    {
        let target_small = small_target(self.max_weight);
        let mut skipped = 0usize;
        while self.evictable_weight() > self.max_weight && skipped < self.evictable_len() {
            let from_small = self.small_weight > target_small || self.main_len == 0;
            if from_small {
                let Some(victim_idx) = self.pop_front_small() else {
                    break;
                };
                let key = self.nodes[victim_idx].key;
                let protected = self.nodes[victim_idx]
                    .value
                    .as_ref()
                    .is_some_and(|v| keep_pinned(&key, v));
                if protected {
                    self.push_back_main(victim_idx);
                    skipped += 1;
                    continue;
                }
                if self.nodes[victim_idx].freq > 0 {
                    self.nodes[victim_idx].freq = 0;
                    self.push_back_main(victim_idx);
                } else {
                    self.map.remove(&key);
                    self.free_node_already_unlinked(victim_idx);
                    self.ghost.push(key);
                    self.evictions += 1;
                }
            } else {
                let Some(victim_idx) = self.pop_front_main() else {
                    break;
                };
                let key = self.nodes[victim_idx].key;
                let protected = self.nodes[victim_idx]
                    .value
                    .as_ref()
                    .is_some_and(|v| keep_pinned(&key, v));
                if protected {
                    self.push_back_main(victim_idx);
                    skipped += 1;
                    continue;
                }
                let freq = self.nodes[victim_idx].freq;
                if freq > 0 {
                    self.nodes[victim_idx].freq = freq - 1;
                    self.push_back_main(victim_idx);
                } else {
                    self.map.remove(&key);
                    self.free_node_already_unlinked(victim_idx);
                    self.evictions += 1;
                }
            }
        }
    }

    fn alloc_node(&mut self, key: K, value: V, weight: usize) -> usize {
        if let Some(slot) = self.free.pop() {
            self.nodes[slot] = CacheNode {
                key,
                value: Some(value),
                weight,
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
                value: Some(value),
                weight,
                prev: NONE,
                next: NONE,
                queue: Queue::None,
                freq: 0,
            });
            slot
        }
    }

    fn free_node(&mut self, idx: usize) -> Option<V> {
        if self.nodes[idx].queue != Queue::None {
            self.unlink_evictable(idx);
        } else {
            self.pinned_len -= 1;
            self.pinned_weight -= self.nodes[idx].weight;
        }
        self.nodes[idx].freq = 0;
        self.nodes[idx].weight = 0;
        let val = self.nodes[idx].value.take();
        self.free.push(idx);
        val
    }

    fn free_node_already_unlinked(&mut self, idx: usize) -> Option<V> {
        self.nodes[idx].freq = 0;
        self.nodes[idx].weight = 0;
        let val = self.nodes[idx].value.take();
        self.free.push(idx);
        val
    }

    fn unlink_evictable(&mut self, idx: usize) {
        let queue = self.nodes[idx].queue;
        let weight = self.nodes[idx].weight;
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
                self.small_weight -= weight;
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
                self.main_weight -= weight;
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
        self.small_weight += self.nodes[idx].weight;
    }

    fn pop_front_small(&mut self) -> Option<usize> {
        let idx = self.small_front;
        if idx == NONE {
            return None;
        }
        self.unlink_evictable(idx);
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
        self.main_weight += self.nodes[idx].weight;
    }

    fn pop_front_main(&mut self) -> Option<usize> {
        let idx = self.main_front;
        if idx == NONE {
            return None;
        }
        self.unlink_evictable(idx);
        Some(idx)
    }
}
