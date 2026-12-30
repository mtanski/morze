//! Pure-Rust, sans-IO CoW B+Tree + Delta WAL + Periodic Flush metadata engine.
//!
//! Designed to plug directly into `io_uring` (`diskio::BlockDevice`) with zero
//! blocking syscalls and zero `redb` dependency.
//!
//! # On-disk shard region layout `[0 .. region_len)`
//! - `0 .. 4096`: Manifest A (`MZMD`, CRC32)
//! - `4096 .. 8192`: Manifest B (`MZMD`, CRC32)
//! - `wal_offset .. wal_offset + wal_len`: 4 KiB-aligned `MDBW` delta WAL ring
//! - `pages_offset .. region_len`: 4 KiB `MZPG` CoW B+Tree page area

pub mod cache;
pub mod flush;
pub mod layout;
pub mod manifest;
pub mod page;
pub mod wal;

use std::io;

use rustc_hash::FxHashSet;

use cache::PageCache;
use layout::{BitSet, InflightCow, InflightWal, SplitUndo};
use manifest::ManifestSlot;
use page::{NodeKind, Page, MAX_KEY_LEN, MAX_LEAF_ENTRY_BYTES, PAGE_BODY_CAPACITY};
use wal::WalOp;

pub use layout::{
    CowFlush, GetResult, ShardLayout, WalFlush, WalFlushPrep, EMPTY_PAGE, FORMAT_VERSION, PAGE_SIZE,
};
pub use manifest::{MANIFEST_A_OFFSET, MANIFEST_B_OFFSET, MANIFEST_MAGIC};
pub use page::{PAGE_HEADER_LEN, PAGE_MAGIC};
pub use wal::{WAL_HEADER_LEN, WAL_MAGIC};

/// Sans-IO CoW B+Tree + Delta WAL + Periodic Flush metadata engine.
pub struct Mdb {
    pub(crate) layout: ShardLayout,
    pub(crate) cache: PageCache,

    // Manifest / durable state
    pub(crate) active_slot: ManifestSlot,
    pub(crate) manifest_gen: u64,
    pub(crate) committed_root_page: u32,
    pub(crate) wal_checkpoint_seq: u64,

    // Live in-memory tree state
    pub(crate) root_page: u32,

    // WAL state
    pub(crate) next_wal_seq: u64,
    pub(crate) last_flushed_wal_seq: u64,
    pub(crate) wal_write_off: u32,
    pub(crate) wal_checkpoint_off: u32,
    pub(crate) pending_wal_ops: Vec<WalOp>,
    pub(crate) inflight_wal: Option<InflightWal>,

    // Free-page tracking
    pub(crate) committed_pages: BitSet,
    pub(crate) uncommitted_pages: FxHashSet<u32>,
    pub(crate) uncommitted_bits: BitSet,
    pub(crate) pending_pages: FxHashSet<u32>,
    pub(crate) pending_bits: BitSet,
    pub(crate) deferred_reclaim: Vec<u32>,
    pub(crate) alloc_cursor: u32,

    // In-flight CoW flush, if any
    pub(crate) inflight_cow: Option<InflightCow>,
}

impl Mdb {
    /// Creates a fresh empty `Mdb` instance for an uninitialized shard region.
    pub fn new(layout: ShardLayout, max_cached_pages: usize) -> Self {
        let page_count = layout.page_count as usize;
        Self {
            layout,
            cache: PageCache::new(max_cached_pages),
            active_slot: ManifestSlot::B, // First flush writes Manifest A
            manifest_gen: 0,
            committed_root_page: EMPTY_PAGE,
            wal_checkpoint_seq: 0,
            root_page: EMPTY_PAGE,
            next_wal_seq: 1,
            last_flushed_wal_seq: 0,
            wal_write_off: 0,
            wal_checkpoint_off: 0,
            pending_wal_ops: Vec::new(),
            inflight_wal: None,
            committed_pages: BitSet::new(page_count),
            uncommitted_pages: FxHashSet::default(),
            uncommitted_bits: BitSet::new(page_count),
            pending_pages: FxHashSet::default(),
            pending_bits: BitSet::new(page_count),
            deferred_reclaim: Vec::new(),
            alloc_cursor: 0,
            inflight_cow: None,
        }
    }

    #[inline]
    pub(crate) fn insert_uncommitted(&mut self, pid: u32) {
        self.uncommitted_pages.insert(pid);
        self.uncommitted_bits.insert(pid);
    }

    #[inline]
    pub(crate) fn remove_uncommitted(&mut self, pid: u32) {
        self.uncommitted_pages.remove(&pid);
        self.uncommitted_bits.remove(pid);
    }

    #[inline]
    pub(crate) fn insert_pending(&mut self, pid: u32) {
        self.pending_pages.insert(pid);
        self.pending_bits.insert(pid);
    }

    #[inline]
    pub(crate) fn remove_pending(&mut self, pid: u32) {
        self.pending_pages.remove(&pid);
        self.pending_bits.remove(pid);
    }

    /// Returns the shard layout.
    pub fn layout(&self) -> ShardLayout {
        self.layout
    }

    /// Returns the current committed manifest generation.
    pub fn manifest_gen(&self) -> u64 {
        self.manifest_gen
    }

    /// Returns the current committed WAL checkpoint sequence number.
    pub fn wal_checkpoint_seq(&self) -> u64 {
        self.wal_checkpoint_seq
    }

    /// Returns the current live root page ID (`EMPTY_PAGE` if empty).
    pub fn root_page(&self) -> u32 {
        self.root_page
    }

    /// Returns the number of pages currently resident in the RAM cache.
    pub fn cached_pages(&self) -> usize {
        self.cache.len()
    }

    /// Returns the configured maximum number of clean pages kept in RAM.
    pub fn max_cached_pages(&self) -> usize {
        self.cache.max_cached_pages()
    }

    /// Updates the maximum number of clean pages kept in RAM and immediately
    /// evicts excess clean pages (never evicting dirty pages or `root_page`).
    pub fn set_max_cached_pages(&mut self, max_cached_pages: usize) {
        self.cache.set_max_cached_pages(max_cached_pages);
        self.cache.evict_if_needed_except(self.root_page);
    }

    /// Returns the number of committed on-disk pages tracked as allocated.
    pub fn committed_page_count(&self) -> usize {
        let mut count = 0usize;
        for &w in &self.committed_pages.words {
            count += w.count_ones() as usize;
        }
        count
    }

    /// Returns the number of free pages available in the shard region.
    pub fn free_page_count(&self) -> usize {
        (self.layout.page_count as usize).saturating_sub(self.committed_page_count())
    }

    /// Performs a sans-IO point lookup.
    pub fn get(&mut self, key: &[u8]) -> GetResult {
        if self.root_page == EMPTY_PAGE {
            return GetResult::Hit(None);
        }
        let mut cur_id = self.root_page;
        loop {
            let Some(page) = self.cache.get(cur_id) else {
                return GetResult::NeedPage {
                    page_id: cur_id,
                    dev_off: self.layout.page_dev_off(cur_id),
                };
            };
            match &page.kind {
                NodeKind::Leaf { entries } => {
                    let res = entries
                        .binary_search_by(|(k, _)| k.as_slice().cmp(key))
                        .ok()
                        .map(|idx| entries[idx].1.clone());
                    return GetResult::Hit(res);
                }
                NodeKind::Internal { children, keys } => {
                    let idx = keys.partition_point(|sep| sep.as_slice() <= key);
                    cur_id = children[idx];
                }
            }
        }
    }

    /// Feeds a 4 KiB page loaded from disk into the RAM cache.
    pub fn on_page_loaded(&mut self, page_id: u32, page_bytes: &[u8]) -> io::Result<()> {
        let page = Page::decode(page_id, page_bytes)?;
        self.cache.insert_clean_except(page, self.root_page);
        Ok(())
    }

    /// Inserts or overwrites a key/value pair in cached RAM pages and appends
    /// the delta to the pending WAL buffer.
    ///
    /// Returns `ErrorKind::WouldBlock` if a required page is not currently cached.
    pub fn put(&mut self, key: &[u8], val: &[u8]) -> io::Result<()> {
        if key.len() > MAX_KEY_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("key length {} exceeds MAX_KEY_LEN ({MAX_KEY_LEN})", key.len()),
            ));
        }
        let entry_bytes = 6 + key.len() + val.len();
        if entry_bytes > MAX_LEAF_ENTRY_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "entry size {entry_bytes} exceeds MAX_LEAF_ENTRY_BYTES ({MAX_LEAF_ENTRY_BYTES})"
                ),
            ));
        }
        self.apply_put_internal(key, val)?;
        self.pending_wal_ops
            .push(WalOp::Put(key.to_vec(), val.to_vec()));
        Ok(())
    }

    /// Deletes a key from cached RAM pages and appends the delta to the pending
    /// WAL buffer if the key existed.
    ///
    /// Returns `Ok(true)` if the key was present and removed, `Ok(false)` if absent.
    /// Returns `ErrorKind::WouldBlock` if a required page is not currently cached.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<bool> {
        let deleted = self.apply_delete_internal(key)?;
        if deleted {
            self.pending_wal_ops.push(WalOp::Delete(key.to_vec()));
        }
        Ok(deleted)
    }

    pub(crate) fn apply_put_internal(&mut self, key: &[u8], val: &[u8]) -> io::Result<()> {
        let wal_seq = self.next_wal_seq;
        if self.root_page == EMPTY_PAGE {
            let pid = self.alloc_uncommitted_page()?;
            let page = Page {
                page_id: pid,
                page_gen: self.manifest_gen + 1,
                kind: NodeKind::Leaf {
                    entries: vec![(key.to_vec(), val.to_vec())],
                },
            };
            self.cache.insert_dirty(page, wal_seq);
            self.insert_uncommitted(pid);
            self.root_page = pid;
            return Ok(());
        }

        let mut undo = Vec::new();
        let split_res = self.insert_into(self.root_page, key, val, wal_seq, &mut undo);
        let split = match split_res {
            Ok(s) => s,
            Err(e) => {
                self.rollback_splits(undo);
                return Err(e);
            }
        };
        if let Some((sep, right_id)) = split {
            let new_root = match self.alloc_uncommitted_page() {
                Ok(pid) => pid,
                Err(e) => {
                    self.rollback_splits(undo);
                    return Err(e);
                }
            };
            let old_root = self.root_page;
            let page = Page {
                page_id: new_root,
                page_gen: self.manifest_gen + 1,
                kind: NodeKind::Internal {
                    children: vec![old_root, right_id],
                    keys: vec![sep],
                },
            };
            self.cache.insert_dirty(page, wal_seq);
            self.insert_uncommitted(new_root);
            self.root_page = new_root;
        }
        Ok(())
    }

    fn rollback_splits(&mut self, mut undo: Vec<SplitUndo>) {
        while let Some(entry) = undo.pop() {
            match entry.prev {
                None => {
                    self.remove_uncommitted(entry.page_id);
                    self.cache.remove(entry.page_id);
                }
                Some(prev_entry) => {
                    self.cache.restore_entry(prev_entry, self.root_page);
                }
            }
        }
    }

    fn insert_into(
        &mut self,
        page_id: u32,
        key: &[u8],
        val: &[u8],
        wal_seq: u64,
        undo: &mut Vec<SplitUndo>,
    ) -> io::Result<Option<(Vec<u8>, u32)>> {
        // Peek first to decide whether this is a leaf or internal node and locate child.
        let (is_leaf, child_target) = match self.cache.peek(page_id) {
            Some(entry) => match &entry.page.kind {
                NodeKind::Leaf { .. } => (true, None),
                NodeKind::Internal { children, keys } => {
                    let idx = keys.partition_point(|sep| sep.as_slice() <= key);
                    (false, Some((idx, children[idx])))
                }
            },
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!("page {page_id} not cached"),
                ));
            }
        };

        if is_leaf {
            let needs_split = {
                let page = self.cache.peek(page_id).unwrap();
                let NodeKind::Leaf { entries } = &page.page.kind else {
                    unreachable!()
                };
                let delta = match entries.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
                    Ok(idx) => {
                        let old = entries[idx].0.len() + entries[idx].1.len();
                        let new = key.len() + val.len();
                        new as isize - old as isize
                    }
                    Err(_) => (key.len() + val.len() + 6) as isize,
                };
                let projected = (Page::leaf_body_bytes(entries) as isize + delta).max(0) as usize;
                projected > PAGE_BODY_CAPACITY && !entries.is_empty()
            };

            if !needs_split {
                let page = self.cache.get_mut_dirty(page_id, wal_seq).unwrap();
                let NodeKind::Leaf { entries } = &mut page.kind else {
                    unreachable!()
                };
                match entries.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
                    Ok(idx) => entries[idx].1 = val.to_vec(),
                    Err(idx) => entries.insert(idx, (key.to_vec(), val.to_vec())),
                }
                return Ok(None);
            }

            // Allocate the right sibling page (and verify a second page is available
            // when splitting the root) before mutating or splitting the live leaf so
            // StorageFull leaves the leaf completely intact.
            let right_id = self.alloc_uncommitted_page()?;
            if page_id == self.root_page {
                self.insert_uncommitted(right_id);
                let root_check = self.alloc_uncommitted_page();
                self.remove_uncommitted(right_id);
                root_check?;
            }
            if let Some(entry) = self.cache.peek(page_id) {
                undo.push(SplitUndo {
                    page_id,
                    prev: Some(entry.clone()),
                });
            }
            let (sep_key, right_entries) = {
                let page = self.cache.get_mut_dirty(page_id, wal_seq).unwrap();
                let NodeKind::Leaf { entries } = &mut page.kind else {
                    unreachable!()
                };
                match entries.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
                    Ok(idx) => entries[idx].1 = val.to_vec(),
                    Err(idx) => entries.insert(idx, (key.to_vec(), val.to_vec())),
                }
                let mid = find_leaf_split_index(entries);
                let right_entries = entries.split_off(mid);
                let sep_key = right_entries[0].0.clone();
                (sep_key, right_entries)
            };
            let right_page = Page {
                page_id: right_id,
                page_gen: self.manifest_gen + 1,
                kind: NodeKind::Leaf {
                    entries: right_entries,
                },
            };
            self.cache.insert_dirty(right_page, wal_seq);
            self.insert_uncommitted(right_id);
            undo.push(SplitUndo {
                page_id: right_id,
                prev: None,
            });
            return Ok(Some((sep_key, right_id)));
        }

        let (child_idx, child_id) = child_target.unwrap();
        let pinned_clean = self.cache.pin_clean(page_id);
        let split_res = self.insert_into(child_id, key, val, wal_seq, undo);
        let split = match split_res {
            Ok(s) => s,
            Err(e) => {
                if pinned_clean {
                    self.cache.unpin_clean(page_id);
                }
                return Err(e);
            }
        };

        let Some((sep, right_child_id)) = split else {
            // Always mark ancestors on the mutation path dirty so CoW flushes rewrite them.
            let _ = self.cache.get_mut_dirty(page_id, wal_seq).unwrap();
            return Ok(None);
        };

        let needs_split = {
            let page = self.cache.peek(page_id).unwrap();
            let NodeKind::Internal { keys, .. } = &page.page.kind else {
                unreachable!()
            };
            Page::internal_body_bytes(keys) + sep.len() + 6 > PAGE_BODY_CAPACITY
                && keys.len() + 1 >= 2
        };

        // Allocate the right sibling page (and verify a second page is available
        // when splitting the root) before mutating the live internal node so
        // StorageFull leaves it intact and never orphans the root's right half.
        let right_id = if needs_split {
            let alloc_res = (|| {
                let rid = self.alloc_uncommitted_page()?;
                if page_id == self.root_page {
                    self.insert_uncommitted(rid);
                    let root_check = self.alloc_uncommitted_page();
                    self.remove_uncommitted(rid);
                    root_check?;
                }
                Ok(rid)
            })();
            match alloc_res {
                Ok(rid) => Some(rid),
                Err(e) => {
                    if pinned_clean {
                        self.cache.unpin_clean(page_id);
                    }
                    return Err(e);
                }
            }
        } else {
            None
        };

        // Always mark ancestors on the mutation path dirty so CoW flushes rewrite them.
        if needs_split {
            if let Some(entry) = self.cache.peek(page_id) {
                undo.push(SplitUndo {
                    page_id,
                    prev: Some(entry.clone()),
                });
            }
        }
        let split_out = {
            let page = self.cache.get_mut_dirty(page_id, wal_seq).unwrap();
            let NodeKind::Internal { children, keys } = &mut page.kind else {
                unreachable!()
            };
            keys.insert(child_idx, sep);
            children.insert(child_idx + 1, right_child_id);
            right_id.map(|rid| {
                let mid = find_internal_split_index(keys);
                let promoted = keys.remove(mid);
                let right_keys = keys.split_off(mid);
                let right_children = children.split_off(mid + 1);
                (rid, promoted, right_keys, right_children)
            })
        };

        let Some((right_id, promoted, right_keys, right_children)) = split_out else {
            return Ok(None);
        };
        let right_page = Page {
            page_id: right_id,
            page_gen: self.manifest_gen + 1,
            kind: NodeKind::Internal {
                children: right_children,
                keys: right_keys,
            },
        };
        self.cache.insert_dirty(right_page, wal_seq);
        self.insert_uncommitted(right_id);
        undo.push(SplitUndo {
            page_id: right_id,
            prev: None,
        });

        Ok(Some((promoted, right_id)))
    }

    fn retire_page(&mut self, pid: u32) {
        if self.committed_pages.contains(pid) || self.pending_bits.contains(pid) {
            self.deferred_reclaim.push(pid);
        } else {
            self.remove_uncommitted(pid);
        }
        self.cache.remove(pid);
    }

    pub(crate) fn apply_delete_internal(&mut self, key: &[u8]) -> io::Result<bool> {
        if self.root_page == EMPTY_PAGE {
            return Ok(false);
        }
        let wal_seq = self.next_wal_seq;
        let (deleted, root_empty) = self.delete_from(self.root_page, key, wal_seq)?;
        if !deleted {
            return Ok(false);
        }
        if root_empty {
            let old_root = self.root_page;
            self.root_page = EMPTY_PAGE;
            self.retire_page(old_root);
        } else {
            loop {
                let sole_child = match self.cache.peek(self.root_page) {
                    Some(entry) => match &entry.page.kind {
                        NodeKind::Internal { children, .. } if children.len() == 1 => {
                            Some(children[0])
                        }
                        _ => None,
                    },
                    None => None,
                };
                let Some(child_id) = sole_child else {
                    break;
                };
                let old_root = self.root_page;
                self.root_page = child_id;
                self.retire_page(old_root);
            }
        }
        Ok(true)
    }

    fn delete_from(&mut self, page_id: u32, key: &[u8], wal_seq: u64) -> io::Result<(bool, bool)> {
        let (is_leaf, child_target) = match self.cache.peek(page_id) {
            Some(entry) => match &entry.page.kind {
                NodeKind::Leaf { .. } => (true, None),
                NodeKind::Internal { children, keys } => {
                    let idx = keys.partition_point(|sep| sep.as_slice() <= key);
                    (false, Some((idx, children[idx])))
                }
            },
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!("page {page_id} not cached"),
                ));
            }
        };

        if is_leaf {
            let entry = self.cache.peek(page_id).unwrap();
            let NodeKind::Leaf { entries } = &entry.page.kind else {
                unreachable!()
            };
            let Ok(idx) = entries.binary_search_by(|(k, _)| k.as_slice().cmp(key)) else {
                return Ok((false, false));
            };
            let page = self.cache.get_mut_dirty(page_id, wal_seq).unwrap();
            let NodeKind::Leaf { entries } = &mut page.kind else {
                unreachable!()
            };
            entries.remove(idx);
            let is_empty = entries.is_empty();
            return Ok((true, is_empty));
        }

        let (child_idx, child_id) = child_target.unwrap();
        let (deleted, child_empty) = self.delete_from(child_id, key, wal_seq)?;
        if !deleted {
            return Ok((false, false));
        }
        let now_empty = {
            let page = self.cache.get_mut_dirty(page_id, wal_seq).unwrap();
            if child_empty {
                let NodeKind::Internal { children, keys } = &mut page.kind else {
                    unreachable!()
                };
                children.remove(child_idx);
                if !keys.is_empty() {
                    if child_idx == 0 {
                        keys.remove(0);
                    } else {
                        keys.remove(child_idx - 1);
                    }
                }
                children.is_empty()
            } else {
                false
            }
        };
        if child_empty {
            self.retire_page(child_id);
        }
        Ok((true, now_empty))
    }

    fn next_free_page_from(
        &self,
        cursor: &mut u32,
        extra_used: Option<&BitSet>,
    ) -> io::Result<u32> {
        let count = self.layout.page_count;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "no free pages available in shard region",
            ));
        }
        let word_count = self.committed_pages.words.len();
        let start = (*cursor % count) as usize;
        let start_word = start / 64;
        let start_bit = start % 64;
        let last_word = word_count - 1;
        let tail_bits = (count as usize) % 64;
        let tail_mask = if tail_bits == 0 {
            !0u64
        } else {
            (1u64 << tail_bits) - 1
        };

        // Iterate `word_count` words from `start_word`, plus a wrap pass on
        // `start_word` when `start_bit > 0` to inspect bits `< start_bit`.
        let passes = if start_bit > 0 {
            word_count + 1
        } else {
            word_count
        };

        for step in 0..passes {
            let w = (start_word + step) % word_count;
            let extra_word = extra_used.map_or(0u64, |bs| bs.words[w]);
            let used = self.committed_pages.words[w]
                | self.pending_bits.words[w]
                | self.uncommitted_bits.words[w]
                | extra_word;
            let mut avail = !used;
            if step == 0 && start_bit > 0 {
                avail &= !0u64 << start_bit;
            } else if step == word_count {
                // Final wrap pass on `start_word` (only reached when `start_bit > 0`).
                avail &= (1u64 << start_bit) - 1;
            }
            if w == last_word {
                avail &= tail_mask;
            }
            while avail != 0 {
                let bit = avail.trailing_zeros() as usize;
                avail &= avail - 1;
                let pid = (w * 64 + bit) as u32;
                if !self.cache.contains(pid) {
                    *cursor = (pid + 1) % count;
                    return Ok(pid);
                }
            }
        }

        Err(io::Error::new(
            io::ErrorKind::StorageFull,
            if extra_used.is_some() {
                "no free pages available for CoW flush"
            } else {
                "no free pages available in shard region"
            },
        ))
    }

    fn alloc_uncommitted_page(&mut self) -> io::Result<u32> {
        let mut cursor = self.alloc_cursor;
        let pid = self.next_free_page_from(&mut cursor, None)?;
        self.alloc_cursor = cursor;
        Ok(pid)
    }

    pub(crate) fn find_free_cow_page(
        &self,
        cursor: &mut u32,
        extra_used: &BitSet,
    ) -> io::Result<u32> {
        self.next_free_page_from(cursor, Some(extra_used))
    }
}

fn find_internal_split_index(keys: &[Vec<u8>]) -> usize {
    let total: usize = keys.iter().map(|k| 6 + k.len()).sum();
    let half = total / 2;
    let mut acc = 0usize;
    for (i, k) in keys.iter().enumerate() {
        let entry_len = 6 + k.len();
        if acc + entry_len >= half {
            return if keys.len() >= 3 {
                i.clamp(1, keys.len() - 2)
            } else {
                i.clamp(0, keys.len() - 1)
            };
        }
        acc += entry_len;
    }
    keys.len() / 2
}

fn find_leaf_split_index(entries: &[(Vec<u8>, Vec<u8>)]) -> usize {
    let total: usize = entries.iter().map(|(k, v)| 6 + k.len() + v.len()).sum();
    let half = total / 2;
    let mut acc = 0usize;
    for (i, (k, v)) in entries.iter().enumerate() {
        let left_before_i = acc;
        acc += 6 + k.len() + v.len();
        if acc >= half {
            let split = if total - left_before_i > PAGE_BODY_CAPACITY {
                i + 1
            } else {
                i
            };
            return split.clamp(1, entries.len() - 1);
        }
    }
    entries.len() / 2
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tight_cache_multilevel_splits_pin_clean_ancestors() {
        let region_len = (512 * PAGE_SIZE) as u64;
        let wal_len = (8 * PAGE_SIZE) as u64;
        let layout = ShardLayout::from_region(region_len, wal_len).unwrap();
        let mut disk = vec![0u8; region_len as usize];
        let mut mdb = Mdb::new(layout, 4);

        let flush_cow = |mdb: &mut Mdb, disk: &mut [u8]| {
            if let Some(cow) = mdb.prepare_cow_flush().unwrap() {
                for (off, bytes) in &cow.page_writes {
                    let s = *off as usize;
                    disk[s..s + bytes.len()].copy_from_slice(bytes);
                }
                let (moff, mbytes) = &cow.manifest_write;
                let ms = *moff as usize;
                disk[ms..ms + mbytes.len()].copy_from_slice(mbytes);
                mdb.complete_cow_flush(cow.new_checkpoint_seq);
            }
        };

        let load_for_get = |mdb: &mut Mdb, disk: &[u8], key: &[u8]| loop {
            match mdb.get(key) {
                GetResult::Hit(val) => return val,
                GetResult::NeedPage { page_id, dev_off } => {
                    let s = dev_off as usize;
                    mdb.on_page_loaded(page_id, &disk[s..s + PAGE_SIZE]).unwrap();
                }
            }
        };

        // Populate enough wide-key entries to build a multi-level (height >= 3) B+tree.
        let make_key = |tag: &str| format!("{:0>240}-{tag}", "").into_bytes();
        let val = vec![b'x'; 1000];
        let total_keys = 80u32;
        for i in 0..total_keys {
            let key = make_key(&format!("k-{i:06}"));
            let _ = load_for_get(&mut mdb, &disk, &key);
            mdb.put(&key, &val).unwrap();
            // Periodically flush so ancestors transition back to clean before future splits.
            if i % 4 == 3 {
                flush_cow(&mut mdb, &mut disk);
            }
        }
        flush_cow(&mut mdb, &mut disk);

        // Verify the tree has at least 3 levels (root -> internal -> leaf).
        let root_id = mdb.root_page();
        let probe_key = make_key("k-000000");
        let _ = load_for_get(&mut mdb, &disk, &probe_key);
        let root_page = mdb.cache.peek(root_id).expect("root cached");
        let NodeKind::Internal { children, .. } = &root_page.page.kind else {
            panic!("expected multi-level internal root");
        };
        let first_child = children[0];
        let child_off = layout.page_dev_off(first_child) as usize;
        mdb.on_page_loaded(first_child, &disk[child_off..child_off + PAGE_SIZE])
            .unwrap();
        assert!(
            matches!(
                mdb.cache.peek(first_child).unwrap().page.kind,
                NodeKind::Internal { .. }
            ),
            "expected height >= 3 tree"
        );

        // With max_cached_pages=4 and all pages clean, split across clean ancestors.
        for i in 0..24u32 {
            let key = make_key(&format!("k-{:06}-s", i * 3));
            let _ = load_for_get(&mut mdb, &disk, &key);
            mdb.put(&key, &val).unwrap();
            flush_cow(&mut mdb, &mut disk);
        }

        // Verify every original and split-inserted key is readable.
        for i in 0..total_keys {
            let key = make_key(&format!("k-{i:06}"));
            assert_eq!(load_for_get(&mut mdb, &disk, &key), Some(val.clone()));
        }
        for i in 0..24u32 {
            let key = make_key(&format!("k-{:06}-s", i * 3));
            assert_eq!(load_for_get(&mut mdb, &disk, &key), Some(val.clone()));
        }
    }
}
