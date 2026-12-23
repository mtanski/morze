//! Bounded LRU RAM page cache.
//!
//! Dirty pages are pinned until flushed and never evicted. Clean pages are
//! tracked in an LRU `BTreeSet` keyed by monotonic access tick so eviction is
//! O(log N) with zero `unsafe`.

use std::collections::{BTreeSet, HashMap};

use crate::page::Page;

#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub page: Page,
    pub dirty: bool,
    pub oldest_wal_seq: u64,
    pub mut_seq: u64,
    last_used: u64,
}

#[derive(Debug)]
pub struct PageCache {
    max_cached_pages: usize,
    clock: u64,
    mutation_seq: u64,
    entries: HashMap<u32, CacheEntry>,
    /// Ordered set of `(last_used, page_id)` for **clean** pages only.
    clean_lru: BTreeSet<(u64, u32)>,
}

impl PageCache {
    pub fn new(max_cached_pages: usize) -> Self {
        Self {
            max_cached_pages: max_cached_pages.max(1),
            clock: 0,
            mutation_seq: 0,
            entries: HashMap::new(),
            clean_lru: BTreeSet::new(),
        }
    }

    #[inline]
    fn next_mutation_seq(&mut self) -> u64 {
        self.mutation_seq += 1;
        self.mutation_seq
    }

    #[inline]
    fn next_tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub fn max_cached_pages(&self) -> usize {
        self.max_cached_pages
    }

    #[inline]
    pub fn contains(&self, page_id: u32) -> bool {
        self.entries.contains_key(&page_id)
    }

    /// Returns a reference to a cached page and updates its LRU position if clean.
    pub fn get(&mut self, page_id: u32) -> Option<&Page> {
        let tick = self.next_tick();
        let entry = self.entries.get_mut(&page_id)?;
        if !entry.dirty {
            self.clean_lru.remove(&(entry.last_used, page_id));
            entry.last_used = tick;
            self.clean_lru.insert((tick, page_id));
        } else {
            entry.last_used = tick;
        }
        Some(&entry.page)
    }

    /// Returns a reference without modifying LRU state.
    pub fn peek(&self, page_id: u32) -> Option<&CacheEntry> {
        self.entries.get(&page_id)
    }

    /// Returns a mutable reference to a cached page, marking it dirty if not already.
    /// Records `oldest_wal_seq` on the clean -> dirty transition and bumps `mut_seq`.
    pub fn get_mut_dirty(&mut self, page_id: u32, wal_seq: u64) -> Option<&mut Page> {
        let tick = self.next_tick();
        let mut_seq = self.next_mutation_seq();
        let entry = self.entries.get_mut(&page_id)?;
        if !entry.dirty {
            self.clean_lru.remove(&(entry.last_used, page_id));
            entry.dirty = true;
            entry.oldest_wal_seq = wal_seq;
        }
        entry.mut_seq = mut_seq;
        entry.last_used = tick;
        Some(&mut entry.page)
    }

    /// Updates a dirty page's CoW header/pointer metadata without bumping `mut_seq`,
    /// returning its current `mut_seq`.
    pub fn update_page_for_cow<F>(&mut self, page_id: u32, f: F) -> Option<u64>
    where
        F: FnOnce(&mut Page),
    {
        let entry = self.entries.get_mut(&page_id)?;
        f(&mut entry.page);
        Some(entry.mut_seq)
    }

    /// Inserts a clean page loaded from disk, evicting the oldest clean page(s)
    /// while total cached pages exceed `max_cached_pages`.
    pub fn insert_clean(&mut self, page: Page) {
        let page_id = page.page_id;
        if let Some(existing) = self.entries.get(&page_id) {
            // Never overwrite a dirty page with a stale disk read.
            if existing.dirty {
                return;
            }
            self.clean_lru.remove(&(existing.last_used, page_id));
        }
        let tick = self.next_tick();
        self.entries.insert(
            page_id,
            CacheEntry {
                page,
                dirty: false,
                oldest_wal_seq: 0,
                mut_seq: 0,
                last_used: tick,
            },
        );
        self.clean_lru.insert((tick, page_id));
        self.evict_if_needed();
    }

    /// Inserts a newly allocated dirty page (does not evict dirty pages).
    pub fn insert_dirty(&mut self, page: Page, wal_seq: u64) {
        let page_id = page.page_id;
        if let Some(existing) = self.entries.get(&page_id) {
            if !existing.dirty {
                self.clean_lru.remove(&(existing.last_used, page_id));
            }
        }
        let tick = self.next_tick();
        let mut_seq = self.next_mutation_seq();
        self.entries.insert(
            page_id,
            CacheEntry {
                page,
                dirty: true,
                oldest_wal_seq: wal_seq,
                mut_seq,
                last_used: tick,
            },
        );
        self.evict_if_needed();
    }

    /// Returns all currently dirty page IDs.
    pub fn dirty_page_ids(&self) -> Vec<u32> {
        self.entries
            .iter()
            .filter_map(|(&id, e)| e.dirty.then_some(id))
            .collect()
    }

    /// Re-keys a dirty page from `old_id` to `new_id` (used during CoW flush).
    pub fn rekey_page(&mut self, old_id: u32, new_id: u32) {
        if old_id == new_id {
            return;
        }
        if let Some(evicted) = self.entries.remove(&new_id) {
            if !evicted.dirty {
                self.clean_lru.remove(&(evicted.last_used, new_id));
            }
        }
        if let Some(mut entry) = self.entries.remove(&old_id) {
            if !entry.dirty {
                self.clean_lru.remove(&(entry.last_used, old_id));
            }
            entry.page.page_id = new_id;
            let tick = self.next_tick();
            entry.last_used = tick;
            if !entry.dirty {
                self.clean_lru.insert((tick, new_id));
            }
            self.entries.insert(new_id, entry);
        }
    }

    /// Removes a page from the cache (used when reclaiming superseded CoW pages).
    pub fn remove(&mut self, page_id: u32) {
        if let Some(entry) = self.entries.remove(&page_id) {
            if !entry.dirty {
                self.clean_lru.remove(&(entry.last_used, page_id));
            }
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
        let tick = self.next_tick();
        if let Some(entry) = self.entries.get_mut(&page_id) {
            if entry.dirty && entry.mut_seq == expected_mut_seq {
                entry.dirty = false;
                entry.oldest_wal_seq = 0;
                entry.page.page_gen = page_gen;
                entry.last_used = tick;
                self.clean_lru.insert((tick, page_id));
            }
        }
    }

    /// Evicts oldest clean pages until the clean cache fits within `max_cached_pages`.
    /// Dirty pages are pinned until flushed and cannot starve clean lookup pages.
    pub fn evict_if_needed(&mut self) {
        while self.clean_lru.len() > self.max_cached_pages {
            let Some((_, victim_id)) = self.clean_lru.pop_first() else {
                break;
            };
            self.entries.remove(&victim_id);
        }
    }
}
