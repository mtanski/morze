//! Bounded LRU RAM page cache.
//!
//! Dirty pages are pinned until flushed and never evicted. Clean pages are
//! tracked in an O(1) intrusive slab doubly-linked list with zero `unsafe`.

use std::collections::HashMap;

use crate::page::Page;

const NONE: usize = usize::MAX;

#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub page: Page,
    pub dirty: bool,
    pub oldest_wal_seq: u64,
    pub mut_seq: u64,
}

#[derive(Debug)]
struct CacheNode {
    page_id: u32,
    entry: Option<CacheEntry>,
    prev: usize,
    next: usize,
    in_lru: bool,
}

#[derive(Debug)]
pub struct PageCache {
    max_cached_pages: usize,
    mutation_seq: u64,
    map: HashMap<u32, usize>,
    nodes: Vec<CacheNode>,
    free: Vec<usize>,
    /// Most recently used **clean** page index.
    head: usize,
    /// Least recently used **clean** page index.
    tail: usize,
    /// Number of **clean** pages currently linked in the LRU list.
    clean_len: usize,
}

impl PageCache {
    pub fn new(max_cached_pages: usize) -> Self {
        let max_cached_pages = max_cached_pages.max(1);
        let init_cap = max_cached_pages.min(1024);
        Self {
            max_cached_pages,
            mutation_seq: 0,
            map: HashMap::with_capacity(init_cap),
            nodes: Vec::with_capacity(init_cap),
            free: Vec::new(),
            head: NONE,
            tail: NONE,
            clean_len: 0,
        }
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
    }

    #[inline]
    pub fn contains(&self, page_id: u32) -> bool {
        self.map.contains_key(&page_id)
    }

    /// Returns a reference to a cached page and updates its LRU position if clean.
    pub fn get(&mut self, page_id: u32) -> Option<&Page> {
        let &idx = self.map.get(&page_id)?;
        if self.nodes[idx].in_lru {
            self.move_to_front(idx);
        }
        self.nodes[idx].entry.as_ref().map(|e| &e.page)
    }

    /// Returns a reference without modifying LRU state.
    pub fn peek(&self, page_id: u32) -> Option<&CacheEntry> {
        let &idx = self.map.get(&page_id)?;
        self.nodes[idx].entry.as_ref()
    }

    /// Returns a mutable reference to a cached page, marking it dirty if not already.
    /// Records `oldest_wal_seq` on the clean -> dirty transition and bumps `mut_seq`.
    pub fn get_mut_dirty(&mut self, page_id: u32, wal_seq: u64) -> Option<&mut Page> {
        let mut_seq = self.next_mutation_seq();
        let &idx = self.map.get(&page_id)?;
        if self.nodes[idx].in_lru {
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

    /// Inserts a clean page loaded from disk, evicting the oldest clean page(s)
    /// while total clean cached pages exceed `max_cached_pages`.
    pub fn insert_clean(&mut self, page: Page) {
        self.insert_clean_except(page, u32::MAX);
    }

    /// Inserts a clean page loaded from disk, evicting the oldest clean page(s)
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
            if self.nodes[idx].in_lru {
                self.move_to_front(idx);
            } else {
                self.push_front_clean(idx);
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
        self.push_front_clean(idx);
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
            if self.nodes[idx].in_lru {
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
            if self.nodes[idx].in_lru {
                self.move_to_front(idx);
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
        if transitioned && !self.nodes[idx].in_lru {
            self.push_front_clean(idx);
        }
    }

    /// Evicts oldest clean pages until the clean cache fits within `max_cached_pages`.
    /// Dirty pages are pinned until flushed and cannot starve clean lookup pages.
    pub fn evict_if_needed(&mut self) {
        self.evict_if_needed_except(u32::MAX);
    }

    /// Evicts oldest clean pages until the clean cache fits within `max_cached_pages`,
    /// never evicting `pinned_root` or any dirty page.
    pub fn evict_if_needed_except(&mut self, pinned_root: u32) {
        let mut skipped = 0usize;
        while self.clean_len > self.max_cached_pages && skipped < self.clean_len {
            let victim_idx = self.tail;
            if victim_idx == NONE {
                break;
            }
            let victim_id = self.nodes[victim_idx].page_id;
            if victim_id == pinned_root {
                self.move_to_front(victim_idx);
                skipped += 1;
                continue;
            }
            self.map.remove(&victim_id);
            self.free_node(victim_idx);
        }
    }

    fn alloc_node(&mut self, page_id: u32, entry: CacheEntry) -> usize {
        if let Some(slot) = self.free.pop() {
            self.nodes[slot] = CacheNode {
                page_id,
                entry: Some(entry),
                prev: NONE,
                next: NONE,
                in_lru: false,
            };
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(CacheNode {
                page_id,
                entry: Some(entry),
                prev: NONE,
                next: NONE,
                in_lru: false,
            });
            slot
        }
    }

    fn free_node(&mut self, idx: usize) {
        if self.nodes[idx].in_lru {
            self.unlink_clean(idx);
        }
        self.nodes[idx].entry = None;
        self.free.push(idx);
    }

    #[inline]
    fn move_to_front(&mut self, idx: usize) {
        if self.head == idx {
            return;
        }
        self.unlink_clean(idx);
        self.push_front_clean(idx);
    }

    fn unlink_clean(&mut self, idx: usize) {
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
        self.nodes[idx].in_lru = false;
        self.clean_len -= 1;
    }

    fn push_front_clean(&mut self, idx: usize) {
        self.nodes[idx].prev = NONE;
        self.nodes[idx].next = self.head;
        if self.head != NONE {
            self.nodes[self.head].prev = idx;
        } else {
            self.tail = idx;
        }
        self.head = idx;
        self.nodes[idx].in_lru = true;
        self.clean_len += 1;
    }
}
