//! Bounded scan-resistant S3-FIFO RAM page cache (Yang et al., SOSP '23).
//!
//! Dirty pages are pinned until flushed and never evicted. Clean pages are
//! tracked in two O(1) intrusive slab FIFO queues (`small` ~10% and `main` ~90%)
//! with a 2-bit saturating hit frequency counter and a bounded `ghost` FIFO queue
//! of evicted page IDs. Hits only increment a single byte (`freq`) with zero
//! heap allocations or list relinking. All code is safe Rust (zero `unsafe`).

use rustc_hash::FxHashMap;

use crate::page::Page;

const NONE: usize = usize::MAX;
const MAX_FREQ: u8 = 3;

#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub page: Page,
    pub dirty: bool,
    pub oldest_wal_seq: u64,
    pub mut_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Queue {
    None,
    Small,
    Main,
}

#[derive(Debug)]
struct CacheNode {
    page_id: u32,
    entry: Option<CacheEntry>,
    prev: usize,
    next: usize,
    queue: Queue,
    freq: u8,
}

#[derive(Debug)]
struct GhostNode {
    page_id: u32,
    prev: usize,
    next: usize,
}

/// Bounded O(1) FIFO queue + set of recently evicted page IDs (zero `unsafe`).
#[derive(Debug)]
struct GhostQueue {
    cap: usize,
    map: FxHashMap<u32, usize>,
    nodes: Vec<GhostNode>,
    free: Vec<usize>,
    /// Oldest ghost entry (evicted from ghost first).
    front: usize,
    /// Newest ghost entry (pushed most recently).
    back: usize,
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

    fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
        while self.map.len() > self.cap {
            if self.pop_front().is_none() {
                break;
            }
        }
    }

    fn push(&mut self, page_id: u32) {
        if self.cap == 0 || self.map.contains_key(&page_id) {
            return;
        }
        while self.map.len() >= self.cap {
            if self.pop_front().is_none() {
                break;
            }
        }
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = GhostNode {
                page_id,
                prev: self.back,
                next: NONE,
            };
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(GhostNode {
                page_id,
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
        self.map.insert(page_id, idx);
    }

    fn remove(&mut self, page_id: u32) -> bool {
        let Some(idx) = self.map.remove(&page_id) else {
            return false;
        };
        self.unlink(idx);
        self.free.push(idx);
        true
    }

    fn pop_front(&mut self) -> Option<u32> {
        let idx = self.front;
        if idx == NONE {
            return None;
        }
        let page_id = self.nodes[idx].page_id;
        self.unlink(idx);
        self.map.remove(&page_id);
        self.free.push(idx);
        Some(page_id)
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
fn small_target(max_cached_pages: usize) -> usize {
    if max_cached_pages >= 2 {
        (max_cached_pages / 10).max(1)
    } else {
        0
    }
}

#[derive(Debug)]
pub struct PageCache {
    max_cached_pages: usize,
    mutation_seq: u64,
    map: FxHashMap<u32, usize>,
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
    /// Bounded ghost queue of page IDs evicted from `small`.
    ghost: GhostQueue,
}

impl PageCache {
    pub fn new(max_cached_pages: usize) -> Self {
        let max_cached_pages = max_cached_pages.max(1);
        let init_cap = max_cached_pages.min(1024);
        Self {
            max_cached_pages,
            mutation_seq: 0,
            map: FxHashMap::with_capacity_and_hasher(init_cap, Default::default()),
            nodes: Vec::with_capacity(init_cap),
            free: Vec::new(),
            small_front: NONE,
            small_back: NONE,
            small_len: 0,
            main_front: NONE,
            main_back: NONE,
            main_len: 0,
            ghost: GhostQueue::new(max_cached_pages),
        }
    }

    #[inline]
    fn clean_len(&self) -> usize {
        self.small_len + self.main_len
    }

    #[inline]
    fn next_mutation_seq(&mut self) -> u64 {
        self.mutation_seq += 1;
        self.mutation_seq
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
    pub fn max_cached_pages(&self) -> usize {
        self.max_cached_pages
    }

    #[inline]
    pub fn set_max_cached_pages(&mut self, max_cached_pages: usize) {
        self.max_cached_pages = max_cached_pages.max(1);
        self.ghost.set_cap(self.max_cached_pages);
    }

    #[inline]
    pub fn contains(&self, page_id: u32) -> bool {
        self.map.contains_key(&page_id)
    }

    /// Returns a reference to a cached page and saturating-increments its
    /// frequency counter if clean (single byte update, no relinking).
    pub fn get(&mut self, page_id: u32) -> Option<&Page> {
        let &idx = self.map.get(&page_id)?;
        let node = &mut self.nodes[idx];
        if node.queue != Queue::None {
            node.freq = node.freq.saturating_add(1).min(MAX_FREQ);
        }
        node.entry.as_ref().map(|e| &e.page)
    }

    /// Returns a reference without modifying S3-FIFO state.
    pub fn peek(&self, page_id: u32) -> Option<&CacheEntry> {
        let &idx = self.map.get(&page_id)?;
        self.nodes[idx].entry.as_ref()
    }

    /// Returns a mutable reference to a cached page, marking it dirty if not already.
    /// Records `oldest_wal_seq` on the clean -> dirty transition and bumps `mut_seq`.
    pub fn get_mut_dirty(&mut self, page_id: u32, wal_seq: u64) -> Option<&mut Page> {
        let mut_seq = self.next_mutation_seq();
        let &idx = self.map.get(&page_id)?;
        if self.nodes[idx].queue != Queue::None {
            self.unlink_clean(idx);
        }
        let entry = self.nodes[idx].entry.as_mut()?;
        if !entry.dirty {
            entry.dirty = true;
            entry.oldest_wal_seq = wal_seq;
        }
        entry.mut_seq = mut_seq;
        Some(&mut entry.page)
    }

    /// Updates a dirty page's CoW header/pointer metadata without bumping `mut_seq`,
    /// returning its current `mut_seq`.
    pub fn update_page_for_cow<F>(&mut self, page_id: u32, f: F) -> Option<u64>
    where
        F: FnOnce(&mut Page),
    {
        let &idx = self.map.get(&page_id)?;
        let entry = self.nodes[idx].entry.as_mut()?;
        f(&mut entry.page);
        Some(entry.mut_seq)
    }

    /// Inserts a clean page loaded from disk, evicting clean page(s) via S3-FIFO
    /// while total clean cached pages exceed `max_cached_pages`.
    pub fn insert_clean(&mut self, page: Page) {
        self.insert_clean_except(page, u32::MAX);
    }

    /// Inserts a clean page loaded from disk, evicting clean page(s) via S3-FIFO
    /// while total clean cached pages exceed `max_cached_pages`, never evicting
    /// `pinned_root` or any dirty page.
    pub fn insert_clean_except(&mut self, page: Page, pinned_root: u32) {
        let page_id = page.page_id;
        if let Some(&idx) = self.map.get(&page_id) {
            // Never overwrite a dirty page with a stale disk read.
            if let Some(existing) = self.nodes[idx].entry.as_mut() {
                if existing.dirty {
                    return;
                }
                existing.page = page;
                existing.oldest_wal_seq = 0;
                existing.mut_seq = 0;
            }
            if self.nodes[idx].queue != Queue::None {
                self.nodes[idx].freq = self.nodes[idx].freq.saturating_add(1).min(MAX_FREQ);
            } else {
                self.push_back_main(idx);
            }
            return;
        }
        let idx = self.alloc_node(
            page_id,
            CacheEntry {
                page,
                dirty: false,
                oldest_wal_seq: 0,
                mut_seq: 0,
            },
        );
        self.map.insert(page_id, idx);
        if self.ghost.remove(page_id) {
            self.push_back_main(idx);
        } else {
            self.push_back_small(idx);
        }
        self.evict_if_needed_except(pinned_root);
    }

    /// Inserts a newly allocated dirty page (does not evict dirty pages).
    pub fn insert_dirty(&mut self, page: Page, wal_seq: u64) {
        let page_id = page.page_id;
        let mut_seq = self.next_mutation_seq();
        let entry = CacheEntry {
            page,
            dirty: true,
            oldest_wal_seq: wal_seq,
            mut_seq,
        };
        if let Some(&idx) = self.map.get(&page_id) {
            if self.nodes[idx].queue != Queue::None {
                self.unlink_clean(idx);
            }
            self.nodes[idx].entry = Some(entry);
        } else {
            let idx = self.alloc_node(page_id, entry);
            self.map.insert(page_id, idx);
        }
        self.evict_if_needed();
    }

    /// Returns all currently dirty page IDs.
    pub fn dirty_page_ids(&self) -> Vec<u32> {
        self.map
            .iter()
            .filter_map(|(&id, &idx)| {
                self.nodes[idx]
                    .entry
                    .as_ref()
                    .and_then(|e| e.dirty.then_some(id))
            })
            .collect()
    }

    /// Re-keys a dirty page from `old_id` to `new_id` (used during CoW flush).
    pub fn rekey_page(&mut self, old_id: u32, new_id: u32) {
        if old_id == new_id {
            return;
        }
        if let Some(evicted_idx) = self.map.remove(&new_id) {
            self.free_node(evicted_idx);
        }
        if let Some(idx) = self.map.remove(&old_id) {
            self.nodes[idx].page_id = new_id;
            if let Some(entry) = self.nodes[idx].entry.as_mut() {
                entry.page.page_id = new_id;
            }
            self.map.insert(new_id, idx);
        }
    }

    /// Removes a page from the cache (used when reclaiming superseded CoW pages).
    pub fn remove(&mut self, page_id: u32) {
        if let Some(idx) = self.map.remove(&page_id) {
            self.free_node(idx);
        }
    }

    /// Marks a page clean and updates its `page_gen` after a CoW flush commits,
    /// only if it has not been mutated since `expected_mut_seq`.
    /// Flushed pages enter `main` so they do not immediately die in `small`.
    pub fn mark_clean_if_unmodified(
        &mut self,
        page_id: u32,
        page_gen: u64,
        expected_mut_seq: u64,
    ) {
        let Some(&idx) = self.map.get(&page_id) else {
            return;
        };
        let transitioned = if let Some(entry) = self.nodes[idx].entry.as_mut() {
            if entry.dirty && entry.mut_seq == expected_mut_seq {
                entry.dirty = false;
                entry.oldest_wal_seq = 0;
                entry.page.page_gen = page_gen;
                true
            } else {
                false
            }
        } else {
            false
        };
        if transitioned && self.nodes[idx].queue == Queue::None {
            self.push_back_main(idx);
        }
    }

    /// Evicts clean pages via S3-FIFO until the clean cache fits within `max_cached_pages`.
    /// Dirty pages are pinned until flushed and cannot starve clean lookup pages.
    pub fn evict_if_needed(&mut self) {
        self.evict_if_needed_except(u32::MAX);
    }

    /// Evicts clean pages via S3-FIFO until the clean cache fits within `max_cached_pages`,
    /// never evicting `pinned_root` or any dirty page.
    pub fn evict_if_needed_except(&mut self, pinned_root: u32) {
        let target_small = small_target(self.max_cached_pages);
        let mut skipped = 0usize;
        while self.clean_len() > self.max_cached_pages && skipped < self.clean_len() {
            let from_small = self.small_len > target_small || self.main_len == 0;
            if from_small {
                let Some(victim_idx) = self.pop_front_small() else {
                    break;
                };
                let victim_id = self.nodes[victim_idx].page_id;
                if victim_id == pinned_root {
                    self.push_back_main(victim_idx);
                    skipped += 1;
                    continue;
                }
                if self.nodes[victim_idx].freq > 0 {
                    self.nodes[victim_idx].freq = 0;
                    self.push_back_main(victim_idx);
                } else {
                    self.map.remove(&victim_id);
                    self.free_node(victim_idx);
                    self.ghost.push(victim_id);
                }
            } else {
                let Some(victim_idx) = self.pop_front_main() else {
                    break;
                };
                let victim_id = self.nodes[victim_idx].page_id;
                if victim_id == pinned_root {
                    self.push_back_main(victim_idx);
                    skipped += 1;
                    continue;
                }
                let freq = self.nodes[victim_idx].freq;
                if freq > 0 {
                    self.nodes[victim_idx].freq = freq - 1;
                    self.push_back_main(victim_idx);
                } else {
                    self.map.remove(&victim_id);
                    self.free_node(victim_idx);
                }
            }
        }
    }

    fn alloc_node(&mut self, page_id: u32, entry: CacheEntry) -> usize {
        if let Some(slot) = self.free.pop() {
            self.nodes[slot] = CacheNode {
                page_id,
                entry: Some(entry),
                prev: NONE,
                next: NONE,
                queue: Queue::None,
                freq: 0,
            };
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(CacheNode {
                page_id,
                entry: Some(entry),
                prev: NONE,
                next: NONE,
                queue: Queue::None,
                freq: 0,
            });
            slot
        }
    }

    fn free_node(&mut self, idx: usize) {
        if self.nodes[idx].queue != Queue::None {
            self.unlink_clean(idx);
        }
        self.nodes[idx].entry = None;
        self.nodes[idx].freq = 0;
        self.free.push(idx);
    }

    fn unlink_clean(&mut self, idx: usize) {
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
        self.unlink_clean(idx);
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
        self.unlink_clean(idx);
        Some(idx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::NodeKind;

    fn dummy_page(page_id: u32) -> Page {
        Page {
            page_id,
            page_gen: 1,
            kind: NodeKind::Leaf {
                entries: Vec::new(),
            },
        }
    }

    #[test]
    fn s3fifo_hot_pages_survive_cold_scan() {
        let cap = 32;
        let mut cache = PageCache::new(cap);

        // Insert 4 hot pages and hit each once (freq = 1).
        for id in 0..4u32 {
            cache.insert_clean(dummy_page(id));
            assert!(cache.get(id).is_some());
        }

        // Sequential scan of 10 * cap unique cold pages.
        for id in 100..(100 + (10 * cap) as u32) {
            cache.insert_clean(dummy_page(id));
        }

        assert!(cache.len() <= cap);
        for id in 0..4u32 {
            assert!(
                cache.contains(id),
                "hot page {id} must survive sequential cold scan"
            );
        }
    }

    #[test]
    fn s3fifo_ghost_readmission_promotes_to_main() {
        let cap = 20;
        let mut cache = PageCache::new(cap);

        // Insert candidate page 42 with no hits (freq = 0), then evict it from small.
        cache.insert_clean(dummy_page(42));
        for id in 100..(100 + cap as u32 + 2) {
            cache.insert_clean(dummy_page(id));
        }
        assert!(!cache.contains(42), "unhit page 42 should be evicted into ghost");

        // Re-admitting 42 hits the ghost queue and promotes it directly to main.
        cache.insert_clean(dummy_page(42));
        assert!(cache.contains(42));

        // A cold scan of 10 * cap unique pages must not evict promoted page 42.
        for id in 1000..(1000 + (10 * cap) as u32) {
            cache.insert_clean(dummy_page(id));
        }
        assert!(
            cache.contains(42),
            "ghost-readmitted page 42 must survive sequential cold scan"
        );
    }

    #[test]
    fn s3fifo_pinned_root_and_dirty_pages_never_evicted() {
        let cap = 4;
        let mut cache = PageCache::new(cap);

        let pinned_root = 7u32;
        cache.insert_clean_except(dummy_page(pinned_root), pinned_root);
        cache.insert_dirty(dummy_page(99), 1);

        for id in 200..260u32 {
            cache.insert_clean_except(dummy_page(id), pinned_root);
        }

        assert!(cache.contains(pinned_root));
        assert!(cache.peek(99).unwrap().dirty);
        assert_eq!(cache.dirty_page_ids(), vec![99]);
    }
}
