//! Bounded scan-resistant S3-FIFO RAM page cache backed by `morze_cache::S3FifoCache`.
//!
//! Dirty pages are pinned until flushed and never evicted. Clean pages are
//! tracked in `S3FifoCache`'s O(1) intrusive slab queues with a bounded ghost
//! queue of evicted page IDs. All code is safe Rust (zero `unsafe`).

use morze_cache::S3FifoCache;

use crate::page::Page;

#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub page: Page,
    pub dirty: bool,
    pub oldest_wal_seq: u64,
    pub mut_seq: u64,
}

#[derive(Debug)]
pub struct PageCache {
    inner: S3FifoCache<u32, CacheEntry>,
    mutation_seq: u64,
}

impl PageCache {
    pub fn new(max_cached_pages: usize) -> Self {
        Self {
            inner: S3FifoCache::new(max_cached_pages),
            mutation_seq: 0,
        }
    }

    #[inline]
    fn next_mutation_seq(&mut self) -> u64 {
        self.mutation_seq += 1;
        self.mutation_seq
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    #[inline]
    pub fn max_cached_pages(&self) -> usize {
        self.inner.max_weight()
    }

    #[inline]
    pub fn set_max_cached_pages(&mut self, max_cached_pages: usize) {
        let cap = max_cached_pages.max(1);
        self.inner.set_max_weight(cap);
        self.inner.set_ghost_cap(cap);
    }

    #[inline]
    pub fn contains(&self, page_id: u32) -> bool {
        self.inner.contains(&page_id)
    }

    /// Returns a reference to a cached page and saturating-increments its
    /// frequency counter if clean (single byte update, no relinking).
    pub fn get(&mut self, page_id: u32) -> Option<&Page> {
        self.inner.get(&page_id).map(|e| &e.page)
    }

    /// Returns a reference without modifying S3-FIFO state.
    pub fn peek(&self, page_id: u32) -> Option<&CacheEntry> {
        self.inner.peek(&page_id)
    }

    /// Pins an existing clean page in place without marking it dirty, returning
    /// `true` if the page transitioned from evictable to pinned.
    pub fn pin_clean(&mut self, page_id: u32) -> bool {
        if self.inner.is_pinned(&page_id) {
            return false;
        }
        self.inner.pin(&page_id).is_some()
    }

    /// Moves a pinned clean page back into the evictable main queue.
    pub fn unpin_clean(&mut self, page_id: u32) {
        if self.inner.peek(&page_id).is_some_and(|e| !e.dirty) {
            self.inner.unpin_to_main(&page_id);
        }
    }

    /// Returns a mutable reference to a cached page, marking it dirty if not already.
    /// Records `oldest_wal_seq` on the clean -> dirty transition and bumps `mut_seq`.
    pub fn get_mut_dirty(&mut self, page_id: u32, wal_seq: u64) -> Option<&mut Page> {
        let mut_seq = self.next_mutation_seq();
        let entry = self.inner.pin(&page_id)?;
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
        let entry = self.inner.peek_mut(&page_id)?;
        f(&mut entry.page);
        Some(entry.mut_seq)
    }

    /// Restores a previously snapshotted [`CacheEntry`] in place without
    /// minting a new `mut_seq` and without evicting `pinned_root`.
    pub fn restore_entry(&mut self, entry: CacheEntry, pinned_root: u32) {
        let page_id = entry.page.page_id;
        let is_dirty = entry.dirty;
        if is_dirty {
            self.inner.insert_pinned(page_id, entry, 1);
        } else if self.inner.contains(&page_id) {
            let was_pinned = self.inner.is_pinned(&page_id);
            if let Some(slot) = self.inner.peek_mut(&page_id) {
                *slot = entry;
            }
            if was_pinned {
                self.inner.unpin_to_main(&page_id);
                self.evict_if_needed_except(pinned_root);
            }
        } else {
            self.inner.insert_pinned(page_id, entry, 1);
            self.inner.unpin_to_main(&page_id);
            self.evict_if_needed_except(pinned_root);
        }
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
        // Never overwrite a dirty page with a stale disk read.
        if self.inner.peek(&page_id).is_some_and(|e| e.dirty) {
            return;
        }
        let entry = CacheEntry {
            page,
            dirty: false,
            oldest_wal_seq: 0,
            mut_seq: 0,
        };
        self.inner
            .insert_evictable_except(page_id, entry, 1, |k, _| *k == pinned_root);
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
        self.inner.insert_pinned(page_id, entry, 1);
        self.evict_if_needed();
    }

    /// Returns all currently dirty page IDs.
    pub fn dirty_page_ids(&self) -> Vec<u32> {
        self.inner
            .iter()
            .filter_map(|(&id, e, _)| e.dirty.then_some(id))
            .collect()
    }

    /// Re-keys a dirty page from `old_id` to `new_id` (used during CoW flush).
    pub fn rekey_page(&mut self, old_id: u32, new_id: u32) {
        if old_id == new_id {
            return;
        }
        self.inner.rekey(&old_id, new_id);
        if let Some(entry) = self.inner.peek_mut(&new_id) {
            entry.page.page_id = new_id;
        }
    }

    /// Removes a page from the cache (used when reclaiming superseded CoW pages).
    pub fn remove(&mut self, page_id: u32) {
        let _ = self.inner.remove(&page_id);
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
        let transitioned = if let Some(entry) = self.inner.peek_mut(&page_id) {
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
        if transitioned {
            self.inner.unpin_to_main(&page_id);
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
        self.inner.evict_except(|k, _| *k == pinned_root);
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

        for id in 0..4u32 {
            cache.insert_clean(dummy_page(id));
            assert!(cache.get(id).is_some());
        }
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

        cache.insert_clean(dummy_page(42));
        for id in 100..(100 + cap as u32 + 2) {
            cache.insert_clean(dummy_page(id));
        }
        assert!(!cache.contains(42), "unhit page 42 should be evicted into ghost");

        cache.insert_clean(dummy_page(42));
        assert!(cache.contains(42));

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
