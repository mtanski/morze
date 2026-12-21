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
pub mod manifest;
pub mod page;
pub mod wal;

use std::io;

use rustc_hash::{FxHashMap, FxHashSet};

use cache::{CacheEntry, PageCache};
use manifest::{Manifest, ManifestSlot};
use page::{NodeKind, Page, MAX_KEY_LEN, MAX_LEAF_ENTRY_BYTES, PAGE_BODY_CAPACITY};
use wal::WalOp;

pub use manifest::{MANIFEST_A_OFFSET, MANIFEST_B_OFFSET, MANIFEST_MAGIC};
pub use page::{PAGE_HEADER_LEN, PAGE_MAGIC};
pub use wal::{WAL_HEADER_LEN, WAL_MAGIC};

/// Fixed page / manifest / WAL frame alignment size in bytes (4 KiB).
pub const PAGE_SIZE: usize = 4096;

/// On-disk format version.
pub const FORMAT_VERSION: u32 = 1;

/// Sentinel page ID indicating an empty tree or empty free list.
pub const EMPTY_PAGE: u32 = u32::MAX;

struct SplitUndo {
    page_id: u32,
    prev: Option<CacheEntry>,
}

/// Describes the byte geometry of a single shard region on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardLayout {
    pub region_len: u64,
    pub wal_offset: u64,
    pub wal_len: u64,
    pub pages_offset: u64,
    pub page_count: u32,
}

impl ShardLayout {
    /// Constructs a layout with Manifest A/B at `[0..8192)`, WAL ring immediately
    /// after, and the CoW B+Tree page area occupying the remainder of `region_len`.
    pub fn from_region(region_len: u64, wal_len: u64) -> io::Result<Self> {
        let ps = PAGE_SIZE as u64;
        if !region_len.is_multiple_of(ps) || !wal_len.is_multiple_of(ps) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "region_len and wal_len must be 4 KiB-aligned",
            ));
        }
        let wal_offset = 2 * ps;
        if wal_len < ps {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "wal_len must be at least 4 KiB",
            ));
        }
        let pages_offset = wal_offset
            .checked_add(wal_len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "wal range overflow"))?;
        if pages_offset + ps > region_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "region_len too small for manifests, WAL, and at least one page",
            ));
        }
        let page_count = ((region_len - pages_offset) / ps) as u32;
        Ok(Self {
            region_len,
            wal_offset,
            wal_len,
            pages_offset,
            page_count,
        })
    }

    /// Returns the shard-relative byte offset of `page_id`.
    #[inline]
    pub fn page_dev_off(&self, page_id: u32) -> u64 {
        self.pages_offset + (page_id as u64) * (PAGE_SIZE as u64)
    }
}

/// Result of a sans-IO point lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GetResult {
    /// Key lookup completed from cached pages.
    Hit(Option<Vec<u8>>),
    /// A B+Tree page must be read from disk before lookup can continue.
    NeedPage { page_id: u32, dev_off: u64 },
}

/// Descriptor for a single 4 KiB-aligned WAL write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFlush {
    pub dev_off: u64,
    pub data: Vec<u8>,
    pub seq: u64,
}

/// Outcome of [`Mdb::prepare_wal_flush_checked`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalFlushPrep {
    /// No pending WAL ops, or a WAL/CoW flush is already in flight.
    Empty,
    /// A WAL frame is ready to be written and synced.
    Ready(WalFlush),
    /// The WAL ring is full of un-checkpointed frames; run a CoW checkpoint first.
    Full,
}

/// Descriptor for a CoW checkpoint flush (pages first, then inactive A/B Manifest).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CowFlush {
    /// `(dev_off, page_bytes)` pairs for newly written CoW pages.
    /// These MUST be durable before writing `manifest_write`.
    pub page_writes: Vec<(u64, Vec<u8>)>,
    /// `(manifest_dev_off, manifest_bytes)` for the inactive A/B Manifest slot.
    pub manifest_write: (u64, Vec<u8>),
    /// WAL checkpoint sequence number encoded into the new Manifest.
    pub new_checkpoint_seq: u64,
}

#[derive(Debug)]
struct InflightCow {
    new_manifest_gen: u64,
    new_root_page: u32,
    new_checkpoint_seq: u64,
    new_checkpoint_wal_off: u32,
    new_slot: ManifestSlot,
    has_pending_wal: bool,
    captured_wal_ops: Vec<WalOp>,
    /// `(page_id, snapshot_mut_seq)` captured at `prepare_cow_flush` time.
    written_pages: Vec<(u32, u64)>,
    pending_pages: Vec<u32>,
    superseded_pages: Vec<u32>,
}

/// Simple dense bitset for tracking page ownership in 64-bit words.
#[derive(Debug, Clone)]
struct BitSet {
    words: Vec<u64>,
    len: usize,
}

impl BitSet {
    fn new(len: usize) -> Self {
        let words = len.div_ceil(64);
        Self {
            words: vec![0u64; words],
            len,
        }
    }

    #[inline]
    fn contains(&self, idx: u32) -> bool {
        let i = idx as usize;
        if i >= self.len {
            return false;
        }
        (self.words[i / 64] & (1u64 << (i % 64))) != 0
    }

    #[inline]
    fn insert(&mut self, idx: u32) {
        let i = idx as usize;
        if i < self.len {
            self.words[i / 64] |= 1u64 << (i % 64);
        }
    }

    #[inline]
    fn remove(&mut self, idx: u32) {
        let i = idx as usize;
        if i < self.len {
            self.words[i / 64] &= !(1u64 << (i % 64));
        }
    }

    fn first_unset(&self, start: usize) -> Option<u32> {
        if self.len == 0 {
            return None;
        }
        let word_count = self.words.len();
        let s = start % self.len;
        let start_word = s / 64;
        let start_bit = s % 64;
        let last_word = word_count - 1;
        let tail_bits = self.len % 64;
        let tail_mask = if tail_bits == 0 {
            !0u64
        } else {
            (1u64 << tail_bits) - 1
        };
        let passes = if start_bit > 0 {
            word_count + 1
        } else {
            word_count
        };
        for step in 0..passes {
            let w = (start_word + step) % word_count;
            let mut avail = !self.words[w];
            if step == 0 && start_bit > 0 {
                avail &= !0u64 << start_bit;
            } else if step == word_count {
                avail &= (1u64 << start_bit) - 1;
            }
            if w == last_word {
                avail &= tail_mask;
            }
            if avail != 0 {
                let bit = avail.trailing_zeros() as usize;
                return Some((w * 64 + bit) as u32);
            }
        }
        None
    }
}

struct InflightWal {
    seq: u64,
    new_write_off: u32,
    ops: Vec<WalOp>,
}

/// Sans-IO CoW B+Tree + Delta WAL + Periodic Flush metadata engine.
pub struct Mdb {
    layout: ShardLayout,
    cache: PageCache,

    // Manifest / durable state
    active_slot: ManifestSlot,
    manifest_gen: u64,
    committed_root_page: u32,
    wal_checkpoint_seq: u64,

    // Live in-memory tree state
    root_page: u32,

    // WAL state
    next_wal_seq: u64,
    last_flushed_wal_seq: u64,
    wal_write_off: u32,
    wal_checkpoint_off: u32,
    pending_wal_ops: Vec<WalOp>,
    inflight_wal: Option<InflightWal>,

    // Free-page tracking
    committed_pages: BitSet,
    uncommitted_pages: FxHashSet<u32>,
    uncommitted_bits: BitSet,
    pending_pages: FxHashSet<u32>,
    pending_bits: BitSet,
    deferred_reclaim: Vec<u32>,
    alloc_cursor: u32,

    // In-flight CoW flush, if any
    inflight_cow: Option<InflightCow>,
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
    fn insert_uncommitted(&mut self, pid: u32) {
        self.uncommitted_pages.insert(pid);
        self.uncommitted_bits.insert(pid);
    }

    #[inline]
    fn remove_uncommitted(&mut self, pid: u32) {
        self.uncommitted_pages.remove(&pid);
        self.uncommitted_bits.remove(pid);
    }

    #[inline]
    fn insert_pending(&mut self, pid: u32) {
        self.pending_pages.insert(pid);
        self.pending_bits.insert(pid);
    }

    #[inline]
    fn remove_pending(&mut self, pid: u32) {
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

    /// Recovers an `Mdb` instance from dual Manifests, WAL ring bytes, and a
    /// synchronous page-loader callback.
    ///
    /// Picks the valid A/B Manifest with the highest `manifest_gen`, verifies
    /// all committed tree pages reachable from its root, and replays every
    /// contiguous valid WAL frame with `seq > wal_checkpoint_seq` until EOF
    /// or the first torn/corrupted tail frame.
    pub fn recover(
        layout: ShardLayout,
        max_cached_pages: usize,
        manifest_a: &[u8],
        manifest_b: &[u8],
        wal_bytes: &[u8],
        read_page: impl Fn(u32) -> io::Result<Vec<u8>>,
    ) -> io::Result<Self> {
        let mut mdb = Self::new(layout, max_cached_pages);

        if let Some((manifest, slot)) = Manifest::pick_latest(manifest_a, manifest_b) {
            mdb.active_slot = slot;
            mdb.manifest_gen = manifest.manifest_gen;
            mdb.committed_root_page = manifest.root_page;
            mdb.root_page = manifest.root_page;
            mdb.wal_checkpoint_seq = manifest.wal_checkpoint_seq;
            mdb.last_flushed_wal_seq = manifest.wal_checkpoint_seq;
            mdb.next_wal_seq = manifest.wal_checkpoint_seq.saturating_add(1);
            mdb.wal_write_off = if (manifest.wal_tail_off as u64) < layout.wal_len
                && manifest.wal_tail_off.is_multiple_of(PAGE_SIZE as u32)
            {
                manifest.wal_tail_off
            } else {
                0
            };
            mdb.wal_checkpoint_off = mdb.wal_write_off;

            // Verify the committed tree and mark every live page in `committed_pages`.
            if manifest.root_page != EMPTY_PAGE {
                let mut stack = vec![manifest.root_page];
                while let Some(pid) = stack.pop() {
                    if pid >= layout.page_count {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("committed page {pid} out of bounds"),
                        ));
                    }
                    if mdb.committed_pages.contains(pid) {
                        continue;
                    }
                    let raw = read_page(pid)?;
                    let decoded = Page::decode(pid, &raw)?;
                    if let NodeKind::Internal { ref children, .. } = decoded.kind {
                        for &c in children {
                            stack.push(c);
                        }
                    }
                    mdb.committed_pages.insert(pid);
                    mdb.cache.insert_clean_except(decoded, mdb.root_page);
                }
            }
        }

        // Scan and replay WAL delta batches with `seq > wal_checkpoint_seq`.
        let wal_slice = if wal_bytes.len() as u64 > layout.wal_len {
            &wal_bytes[..layout.wal_len as usize]
        } else {
            wal_bytes
        };
        let (frames, last_seq, new_tail_off) =
            wal::scan_wal(wal_slice, mdb.wal_write_off as usize, mdb.wal_checkpoint_seq);

        for (_seq, ops) in frames {
            for op in ops {
                match op {
                    WalOp::Put(k, v) => {
                        mdb.ensure_path_loaded(&k, &read_page)?;
                        mdb.apply_put_internal(&k, &v)?;
                    }
                    WalOp::Delete(k) => {
                        mdb.ensure_path_loaded(&k, &read_page)?;
                        let _ = mdb.apply_delete_internal(&k)?;
                    }
                }
            }
        }

        if last_seq > mdb.last_flushed_wal_seq {
            mdb.last_flushed_wal_seq = last_seq;
            mdb.next_wal_seq = last_seq.saturating_add(1);
            mdb.wal_write_off = new_tail_off;
        }

        Ok(mdb)
    }

    fn ensure_path_loaded(
        &mut self,
        key: &[u8],
        read_page: &impl Fn(u32) -> io::Result<Vec<u8>>,
    ) -> io::Result<()> {
        loop {
            match self.get(key) {
                GetResult::Hit(_) => return Ok(()),
                GetResult::NeedPage { page_id, .. } => {
                    let raw = read_page(page_id)?;
                    self.on_page_loaded(page_id, &raw)?;
                }
            }
        }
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

    fn apply_put_internal(&mut self, key: &[u8], val: &[u8]) -> io::Result<()> {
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

    fn apply_delete_internal(&mut self, key: &[u8]) -> io::Result<bool> {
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

    /// Drains pending delta operations into a 4 KiB-aligned `MDBW` WAL write descriptor.
    ///
    /// Returns `None` if a WAL flush is already in flight, if there are no
    /// pending ops, if the encoded frame exceeds `layout.wal_len`, or if
    /// writing the frame would overwrite un-checkpointed WAL frames. In the
    /// refusal cases `pending_wal_ops` and sequence state are left untouched.
    ///
    /// Two-phase: callers MUST follow up with either [`Self::commit_wal_flush`]
    /// once the frame is durable on disk, or [`Self::abort_wal_flush`] on
    /// write/sync failure.
    pub fn prepare_wal_flush(&mut self) -> Option<WalFlush> {
        match self.prepare_wal_flush_checked() {
            WalFlushPrep::Ready(wf) => Some(wf),
            WalFlushPrep::Empty | WalFlushPrep::Full => None,
        }
    }

    /// Like [`Self::prepare_wal_flush`], but distinguishes an empty/in-flight
    /// queue from a full WAL ring that requires a CoW checkpoint first.
    pub fn prepare_wal_flush_checked(&mut self) -> WalFlushPrep {
        if self.inflight_wal.is_some()
            || self.inflight_cow.as_ref().is_some_and(|c| c.has_pending_wal)
            || self.pending_wal_ops.is_empty()
        {
            return WalFlushPrep::Empty;
        }
        let seq = self.next_wal_seq;
        let data = wal::encode_batch(seq, &self.pending_wal_ops);
        let frame_len = data.len() as u64;
        let wal_len = self.layout.wal_len;

        if frame_len > wal_len {
            return WalFlushPrep::Full;
        }

        let write_off = self.wal_write_off as u64;
        let ckpt_off = self.wal_checkpoint_off as u64;
        let has_live = self.last_flushed_wal_seq > self.wal_checkpoint_seq;

        let target_off = if !has_live {
            if write_off + frame_len <= wal_len {
                write_off
            } else {
                0
            }
        } else if write_off > ckpt_off {
            if write_off + frame_len <= wal_len {
                write_off
            } else if frame_len <= ckpt_off {
                0
            } else {
                return WalFlushPrep::Full;
            }
        } else if write_off < ckpt_off {
            if write_off + frame_len <= ckpt_off {
                write_off
            } else {
                return WalFlushPrep::Full;
            }
        } else {
            // Ring is completely full of un-checkpointed frames.
            return WalFlushPrep::Full;
        };

        let new_write_off = ((target_off + frame_len) % wal_len) as u32;
        let ops = std::mem::take(&mut self.pending_wal_ops);
        self.inflight_wal = Some(InflightWal {
            seq,
            new_write_off,
            ops,
        });

        let dev_off = self.layout.wal_offset + target_off;
        WalFlushPrep::Ready(WalFlush { dev_off, data, seq })
    }

    /// Commits an in-flight WAL flush after its frame is durable on disk.
    pub fn commit_wal_flush(&mut self, seq: u64) {
        let Some(inflight) = self.inflight_wal.take() else {
            return;
        };
        if inflight.seq != seq {
            debug_assert_eq!(inflight.seq, seq);
            self.inflight_wal = Some(inflight);
            return;
        }
        self.next_wal_seq = seq.saturating_add(1);
        self.last_flushed_wal_seq = seq;
        self.wal_write_off = inflight.new_write_off;
    }

    /// Aborts an in-flight WAL flush on write/sync failure.
    /// Restores the in-flight ops ahead of any newly appended `pending_wal_ops`
    /// and leaves sequence/offset state unchanged so the next flush retries
    /// with the exact same `seq` (zero sequence gap).
    pub fn abort_wal_flush(&mut self, seq: u64) {
        let Some(mut inflight) = self.inflight_wal.take() else {
            return;
        };
        if inflight.seq != seq {
            debug_assert_eq!(inflight.seq, seq);
            self.inflight_wal = Some(inflight);
            return;
        }
        inflight.ops.append(&mut self.pending_wal_ops);
        self.pending_wal_ops = inflight.ops;
    }

    /// Prepares a CoW checkpoint flush.
    ///
    /// Copies all dirty leaves and ancestors to fresh free 4 KiB pages without
    /// mutating any committed page in place, and encodes the inactive A/B Manifest.
    /// Validates all allocations and encodes all pages before mutating `Mdb` state.
    pub fn prepare_cow_flush(&mut self) -> io::Result<Option<CowFlush>> {
        if self.inflight_cow.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "a CoW flush is already in flight",
            ));
        }
        if self.inflight_wal.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "a WAL flush is already in flight",
            ));
        }

        let dirty_ids = self.cache.dirty_page_ids();
        if dirty_ids.is_empty() && self.root_page == self.committed_root_page {
            return Ok(None);
        }

        let new_manifest_gen = self.manifest_gen.saturating_add(1);
        let new_slot = self.active_slot.other();
        let has_pending_wal = !self.pending_wal_ops.is_empty();

        // Compute candidate checkpoint seq without mutating engine state yet.
        let new_checkpoint_seq = if has_pending_wal {
            self.next_wal_seq
        } else {
            self.last_flushed_wal_seq
        };
        let new_checkpoint_wal_off = self.wal_write_off;

        // Collect reachable dirty pages in post-order (children before parents).
        let dirty_set: FxHashSet<u32> = dirty_ids.into_iter().collect();
        let mut order = Vec::with_capacity(dirty_set.len());
        if self.root_page != EMPTY_PAGE {
            self.collect_dirty_postorder(self.root_page, &dirty_set, &mut order);
        }

        // Phase 1 (fallible, read-only on `self`): allocate all CoW page IDs.
        let mut alloc_cursor_next = self.alloc_cursor;
        let mut remap: FxHashMap<u32, u32> =
            FxHashMap::with_capacity_and_hasher(order.len(), Default::default());
        let mut pending_pages = Vec::with_capacity(order.len());
        let mut pending_set = BitSet::new(self.layout.page_count as usize);
        let mut superseded_pages = Vec::new();

        for &old_id in &order {
            let new_id = if self.committed_pages.contains(old_id) {
                let fresh = self.find_free_cow_page(&mut alloc_cursor_next, &pending_set)?;
                superseded_pages.push(old_id);
                fresh
            } else {
                old_id
            };
            remap.insert(old_id, new_id);
            pending_pages.push(new_id);
            pending_set.insert(new_id);
        }

        // Phase 2 (fallible, read-only on `self`): encode every page from a snapshot.
        let mut page_writes = Vec::with_capacity(order.len());
        for &old_id in &order {
            let new_id = remap[&old_id];
            let mut tmp_page = self.cache.peek(old_id).unwrap().page.clone();
            tmp_page.page_id = new_id;
            tmp_page.page_gen = new_manifest_gen;
            if let NodeKind::Internal { children, .. } = &mut tmp_page.kind {
                for c in children.iter_mut() {
                    if let Some(&mapped) = remap.get(c) {
                        *c = mapped;
                    }
                }
            }
            let bytes = tmp_page.encode()?;
            page_writes.push((self.layout.page_dev_off(new_id), bytes));
        }

        let new_root_page = if self.root_page == EMPTY_PAGE {
            EMPTY_PAGE
        } else {
            *remap.get(&self.root_page).unwrap_or(&self.root_page)
        };

        let manifest = Manifest {
            manifest_gen: new_manifest_gen,
            root_page: new_root_page,
            wal_checkpoint_seq: new_checkpoint_seq,
            wal_tail_off: new_checkpoint_wal_off,
            free_list_head: self.committed_pages.first_unset(0).unwrap_or(EMPTY_PAGE),
        };
        let manifest_write = (new_slot.offset(), manifest.encode());

        // Phase 3 (infallible): commit state changes to `self`.
        let captured_wal_ops = if has_pending_wal {
            std::mem::take(&mut self.pending_wal_ops)
        } else {
            Vec::new()
        };
        self.alloc_cursor = alloc_cursor_next;

        let mut written_pages = Vec::with_capacity(order.len());
        for &old_id in &order {
            let new_id = remap[&old_id];
            if new_id == old_id {
                self.remove_uncommitted(old_id);
            } else {
                self.cache.rekey_page(old_id, new_id);
            }
            self.insert_pending(new_id);
            let mut_seq = self
                .cache
                .update_page_for_cow(new_id, |page| {
                    page.page_id = new_id;
                    page.page_gen = new_manifest_gen;
                    if let NodeKind::Internal { children, .. } = &mut page.kind {
                        for c in children.iter_mut() {
                            if let Some(&mapped) = remap.get(c) {
                                *c = mapped;
                            }
                        }
                    }
                })
                .unwrap();
            written_pages.push((new_id, mut_seq));
        }

        if !self.deferred_reclaim.is_empty() {
            superseded_pages.append(&mut self.deferred_reclaim);
        }
        self.root_page = new_root_page;

        self.inflight_cow = Some(InflightCow {
            new_manifest_gen,
            new_root_page,
            new_checkpoint_seq,
            new_checkpoint_wal_off,
            new_slot,
            has_pending_wal,
            captured_wal_ops,
            written_pages,
            pending_pages,
            superseded_pages,
        });

        Ok(Some(CowFlush {
            page_writes,
            manifest_write,
            new_checkpoint_seq,
        }))
    }

    fn collect_dirty_postorder(
        &self,
        page_id: u32,
        dirty_set: &FxHashSet<u32>,
        out: &mut Vec<u32>,
    ) {
        if !dirty_set.contains(&page_id) {
            return;
        }
        if let Some(entry) = self.cache.peek(page_id) {
            if let NodeKind::Internal { children, .. } = &entry.page.kind {
                for &c in children {
                    self.collect_dirty_postorder(c, dirty_set, out);
                }
            }
            out.push(page_id);
        }
    }

    /// Completes an in-flight CoW flush after both `page_writes` and `manifest_write`
    /// are durable on disk. Reclaims superseded pages and advances `wal_checkpoint_seq`.
    /// Pages mutated after `prepare_cow_flush()` remain dirty.
    pub fn complete_cow_flush(&mut self, new_checkpoint_seq: u64) {
        let Some(cow) = self.inflight_cow.take() else {
            return;
        };
        debug_assert_eq!(cow.new_checkpoint_seq, new_checkpoint_seq);

        for pid in cow.pending_pages {
            self.remove_pending(pid);
            self.committed_pages.insert(pid);
        }
        for pid in cow.superseded_pages {
            self.committed_pages.remove(pid);
            self.cache.remove(pid);
        }
        for (pid, snapshot_mut_seq) in cow.written_pages {
            self.cache
                .mark_clean_if_unmodified(pid, cow.new_manifest_gen, snapshot_mut_seq);
        }

        if cow.has_pending_wal {
            self.next_wal_seq = cow.new_checkpoint_seq.saturating_add(1);
            self.last_flushed_wal_seq = cow.new_checkpoint_seq;
        }
        self.active_slot = cow.new_slot;
        self.manifest_gen = cow.new_manifest_gen;
        self.committed_root_page = cow.new_root_page;
        self.wal_checkpoint_seq = cow.new_checkpoint_seq;
        self.wal_checkpoint_off = cow.new_checkpoint_wal_off;
        self.cache.evict_if_needed_except(self.root_page);
    }

    /// Aborts an in-flight CoW flush on I/O error before the manifest is committed.
    /// Restores non-inflight state while keeping all live in-memory pages dirty and
    /// deferring reclamation of committed pages still referenced by the on-disk manifest.
    pub fn abort_cow_flush(&mut self) {
        let Some(mut cow) = self.inflight_cow.take() else {
            return;
        };

        if !cow.captured_wal_ops.is_empty() {
            cow.captured_wal_ops.append(&mut self.pending_wal_ops);
            self.pending_wal_ops = cow.captured_wal_ops;
        }

        for pid in cow.pending_pages {
            self.remove_pending(pid);
            if self.cache.contains(pid) {
                self.insert_uncommitted(pid);
            }
        }
        self.deferred_reclaim.extend(cow.superseded_pages);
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

    fn find_free_cow_page(&self, cursor: &mut u32, extra_used: &BitSet) -> io::Result<u32> {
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
