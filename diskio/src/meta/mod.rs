//! Persistent chunk and segment metadata store interface.
//!
//! `MetaStore` abstracts the atomic metadata index backed by `redb 5`
//! (`RedbMetaStore`). It stores:
//! - chunk records (`ChunkId -> ChunkMeta`),
//! - a secondary index per segment (`(seg, rel_offset, id) -> ()`) for
//!   bounded `scan_segment` pagination,
//! - per-segment metadata (`seg -> SegmentMeta`) including exact
//!   `live_bytes`/`live_count`,
//! - global store state (`max_seq`).

use std::io;

use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

pub mod backend;
pub mod redb_store;

#[cfg(test)]
mod torture;

pub use backend::{CrashMode, FaultInjectingBackend, RegionBackend};
pub use redb_store::RedbMetaStore;

/// 128-bit chunk identifier.
pub type ChunkId = [u8; 16];

/// Flag bit on [`ChunkMeta::flags`] marking a chunk that failed scrubbing.
pub const CHUNK_FLAG_SCRUB_BAD: u16 = 1 << 0;

/// Segment lifecycle state stored in [`SegmentMeta::state`].
pub const SEGMENT_STATE_FREE: u8 = 0;
pub const SEGMENT_STATE_OPEN: u8 = 1;
pub const SEGMENT_STATE_SEALED: u8 = 2;

/// Fixed-size (48-byte) metadata record for one chunk.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C)]
pub struct ChunkMeta {
    pub segment: u32,
    pub rel_offset: u32,
    pub len: u32,
    pub payload_crc: u32,
    pub seq: u64,
    pub gen: u64,
    pub sub_offset: u16,
    pub flags: u16,
    pub shard_idx: u8,
    pub encoding: u8,
    pub transform: u8,
    pub reserved: [u8; 9],
}

const _: () = assert!(core::mem::size_of::<ChunkMeta>() == 48);

/// Fixed-size (32-byte) metadata record for one segment.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C)]
pub struct SegmentMeta {
    pub state: u8,
    pub _pad: [u8; 3],
    pub gen: u32,
    pub live_bytes: u64,
    pub live_count: u64,
    pub tail: u32,
    pub scrub_cursor: u32,
}

const _: () = assert!(core::mem::size_of::<SegmentMeta>() == 32);

/// One atomic metadata mutation within a [`MetaStore::commit_batch`] call.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MetaOp {
    /// Insert or overwrite a chunk record, updating `SEG_ENTRIES`, segment
    /// `live_bytes`/`live_count`, and `max_seq`.
    Put { id: ChunkId, meta: ChunkMeta },
    /// Remove a chunk record if present, updating `SEG_ENTRIES` and segment
    /// `live_bytes`/`live_count`.
    Delete { id: ChunkId },
    /// Conditional compare-and-swap move (used by GC to avoid racing with a
    /// newer overwrite of the same chunk). Updates the chunk only if its
    /// current `(segment, seq)` matches `(expected_seg, expected_seq)`.
    MoveIfMatches {
        id: ChunkId,
        expected_seg: u32,
        expected_seq: u64,
        new_meta: ChunkMeta,
    },
    /// Set [`CHUNK_FLAG_SCRUB_BAD`] on a chunk record if it exists.
    SetScrubBad { id: ChunkId },
    /// Replace the [`SegmentMeta`] entry for `seg`.
    SetSegment { seg: u32, meta: SegmentMeta },
}

/// Durability policy for a [`MetaStore::commit_batch`] call.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CommitDurability {
    /// Durable before `commit_batch` returns (uses `redb::Durability::Immediate`).
    Immediate,
    /// Non-durable in-memory/page-cache commit (`redb::Durability::None`); becomes
    /// crash-durable once [`MetaStore::sync`] (or a subsequent `Immediate` commit)
    /// completes.
    Deferred,
}

/// Atomic persistent metadata store interface.
pub trait MetaStore: Send + Sync {
    /// Look up metadata for a single chunk.
    fn get(&self, id: &ChunkId) -> io::Result<Option<ChunkMeta>>;

    /// Return all live chunk IDs.
    fn list_ids(&self) -> io::Result<Vec<ChunkId>>;

    /// Scan live chunks in `seg` with `rel_offset >= from_rel_offset`,
    /// ordered by `(rel_offset, id)`, returning at most `limit` entries.
    fn scan_segment(
        &self,
        seg: u32,
        from_rel_offset: u32,
        limit: usize,
    ) -> io::Result<Vec<(ChunkId, ChunkMeta)>>;

    /// Scan live chunks in `seg` starting at `(from_rel_offset, from_id)` inclusive,
    /// ordered by `(rel_offset, id)`, returning at most `limit` entries.
    fn scan_segment_from(
        &self,
        seg: u32,
        from_rel_offset: u32,
        _from_id: ChunkId,
        limit: usize,
    ) -> io::Result<Vec<(ChunkId, ChunkMeta)>> {
        self.scan_segment(seg, from_rel_offset, limit)
    }

    /// Load all stored `(seg, SegmentMeta)` records ordered by `seg`.
    fn load_segments(&self) -> io::Result<Vec<(u32, SegmentMeta)>>;

    /// Apply `ops` atomically as a single transaction.
    fn commit_batch(&self, ops: &[MetaOp], durability: CommitDurability) -> io::Result<()>;

    /// Persist all prior `Deferred` commits so they survive a crash.
    fn sync(&self) -> io::Result<()>;

    /// Highest `seq` committed so far (0 when empty).
    fn max_seq(&self) -> io::Result<u64>;

    /// Total number of live chunks.
    fn chunk_count(&self) -> io::Result<u64>;
}
