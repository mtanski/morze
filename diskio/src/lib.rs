//! diskio: interacting with files and block devices on disk.
//!
//! The device abstraction sits below the sharded extent store
//! (`sharded_extent`): callers (snode handlers, business logic in
//! fibers) never touch raw IO. They open a `BlockDevice` from a
//! `DeviceConfig` and use high-level calls:
//!
//! - `write_all_sync(offset, data)` -- one aligned write + sync,
//!   for metadata (superblocks, log frames).
//! - `write_batch(&[BatchWrite])` -- many aligned writes + one
//!   sync, completions awaited: the group-commit flush primitive.
//! - `read_exact_at(out, offset)` -- aligned read, unaligned
//!   caller buffers welcome (handled inside).
//!
//! Backends:
//!
//! - `IoMode::Direct` (default): regular files and block devices
//!   through io_uring with `O_DIRECT` -- no page-cache copies, no
//!   buffered writeback path on the hot path. All device IO is
//!   positional and 4096-aligned at the submission boundary;
//!   unaligned caller data is padded inside the device layer.
//! - `IoMode::Passthrough`: synchronous NVMe `IORING_OP_URING_CMD`
//!   passthrough with partition-LBA guardrails (`read_exact_at`,
//!   `write_all_sync`, `sync`). Async `submit_*` passthrough remains
//!   `Unsupported` until `laneio` supports `Entry128`.
//!
//! `sharded_extent` (`LaneExtentStore`) is the on-disk object
//! store built on this: dual superblocks, shard metadata logs,
//! fixed-unit extents, and per-lane ownership.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// Fast non-cryptographic hasher (FxHash) for hot-path lane-local maps.
#[derive(Default)]
pub struct FxHasher {
    hash: u64,
}

impl FxHasher {
    const K: u64 = 0x517cc1b727220a95;

    #[inline]
    fn add_to_hash(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(Self::K);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let word = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
            self.add_to_hash(word);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let word = u32::from_ne_bytes(bytes[..4].try_into().unwrap()) as u64;
            self.add_to_hash(word);
            bytes = &bytes[4..];
        }
        if bytes.len() >= 2 {
            let word = u16::from_ne_bytes(bytes[..2].try_into().unwrap()) as u64;
            self.add_to_hash(word);
            bytes = &bytes[2..];
        }
        if let Some(&b) = bytes.first() {
            self.add_to_hash(b as u64);
        }
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.add_to_hash(i as u64);
    }

    #[inline]
    fn write_u16(&mut self, i: u16) {
        self.add_to_hash(i as u64);
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.add_to_hash(i as u64);
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.add_to_hash(i);
    }

    #[inline]
    fn write_u128(&mut self, i: u128) {
        self.add_to_hash(i as u64);
        self.add_to_hash((i >> 64) as u64);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.add_to_hash(i as u64);
    }
}

/// Lane-local `HashMap` using `FxHasher` (zero SipHash overhead).
pub type FxHashMap<K, V> = HashMap<K, V, BuildHasherDefault<FxHasher>>;

pub mod device;
pub mod extent_alloc;
pub mod sharded_extent;
pub mod unit_manager;
pub mod wal;

pub use device::{BatchWrite, BlockDevice, DeviceConfig, FlushPolicy, IoMode};
pub use sharded_extent::{
    default_shard_count, format_extent_store, fsck_extent_store, open_lanes, ChunkExtentMeta,
    ChunkId, ExtentCompletion, ExtentFormatConfig, ExtentFsckReport, ExtentSubmit,
    ExtentSuperblock, LaneExtentStore, EXTENT_META_OFFSET, EXTENT_SB_A_OFFSET,
    EXTENT_SB_B_OFFSET, EXTENT_SB_MAGIC, EXTENT_SB_VERSION,
};
pub use unit_manager::{
    DeviceClass, Discarder, LaneToMgr, LaneUnitCache, MgrToLane, OsDiscarder, UnitId,
    UnitManagerConfig, UnitManagerHandle,
};
