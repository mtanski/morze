//! Shard geometry, public result/flush descriptor types, and internal flush state.

use std::io;

use crate::cache::CacheEntry;
use crate::manifest::ManifestSlot;
use crate::wal::WalOp;

/// Fixed page / manifest / WAL frame alignment size in bytes (4 KiB).
pub const PAGE_SIZE: usize = 4096;

/// On-disk format version.
pub const FORMAT_VERSION: u32 = 1;

/// Sentinel page ID indicating an empty tree or empty free list.
pub const EMPTY_PAGE: u32 = u32::MAX;

pub(crate) struct SplitUndo {
    pub(crate) page_id: u32,
    pub(crate) prev: Option<CacheEntry>,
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

/// Outcome of [`crate::Mdb::prepare_wal_flush_checked`].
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
pub(crate) struct InflightCow {
    pub(crate) new_manifest_gen: u64,
    pub(crate) new_root_page: u32,
    pub(crate) new_checkpoint_seq: u64,
    pub(crate) new_checkpoint_wal_off: u32,
    pub(crate) new_slot: ManifestSlot,
    pub(crate) has_pending_wal: bool,
    pub(crate) captured_wal_ops: Vec<WalOp>,
    /// `(page_id, snapshot_mut_seq)` captured at `prepare_cow_flush` time.
    pub(crate) written_pages: Vec<(u32, u64)>,
    pub(crate) pending_pages: Vec<u32>,
    pub(crate) superseded_pages: Vec<u32>,
}

/// Simple dense bitset for tracking page ownership in 64-bit words.
#[derive(Debug, Clone)]
pub(crate) struct BitSet {
    pub(crate) words: Vec<u64>,
    len: usize,
}

impl BitSet {
    pub(crate) fn new(len: usize) -> Self {
        let words = len.div_ceil(64);
        Self {
            words: vec![0u64; words],
            len,
        }
    }

    #[inline]
    pub(crate) fn contains(&self, idx: u32) -> bool {
        let i = idx as usize;
        if i >= self.len {
            return false;
        }
        (self.words[i / 64] & (1u64 << (i % 64))) != 0
    }

    #[inline]
    pub(crate) fn insert(&mut self, idx: u32) {
        let i = idx as usize;
        if i < self.len {
            self.words[i / 64] |= 1u64 << (i % 64);
        }
    }

    #[inline]
    pub(crate) fn remove(&mut self, idx: u32) {
        let i = idx as usize;
        if i < self.len {
            self.words[i / 64] &= !(1u64 << (i % 64));
        }
    }

    pub(crate) fn first_unset(&self, start: usize) -> Option<u32> {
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

pub(crate) struct InflightWal {
    pub(crate) seq: u64,
    pub(crate) new_write_off: u32,
    pub(crate) ops: Vec<WalOp>,
}
