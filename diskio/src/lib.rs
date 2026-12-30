//! diskio: interacting with files and block devices on disk.
//!
//! The device abstraction sits below the sharded extent store
//! (`sharded_extent`): callers (snode handlers, business logic in
//! fibers) never touch raw IO. They open a `BlockDevice` from a
//! `DeviceConfig` and use high-level calls on cold/standalone paths:
//!
//! - `write_all_sync(offset, data)` -- one aligned write + sync,
//!   for metadata (superblocks, log frames).
//! - `write_batch(&[BatchWrite])` -- many aligned writes + one
//!   sync, completions awaited: the group-commit flush primitive.
//! - `read_exact_at(out, offset)` -- aligned read, unaligned
//!   caller buffers welcome (handled inside).
//!
//! Attached lane threads drive the device exclusively through the
//! non-blocking `submit_*` and `poll_completions*` methods on the
//! lane's shared `laneio::Ring`.
//!
//! `IoMode::Direct` is the backend: regular files and block devices
//! through `io_uring` with `O_DIRECT` -- no page-cache copies, no
//! buffered writeback path on the hot path. All device IO is
//! positional and 4096-aligned at the submission boundary;
//! unaligned caller data is padded inside the device layer.
//!
//! `sharded_extent` (`LaneExtentStore`) is the on-disk object
//! store built on this: dual superblocks, shard metadata logs,
//! fixed-unit extents, and per-lane ownership.

pub use rustc_hash::FxHashMap;

pub mod device;
pub mod extent_alloc;
pub mod sharded_extent;
pub mod unit_manager;

pub use device::{BatchWrite, BlockDevice, DeviceConfig, IoMode};
pub use morze_placement::{DeviceClass, FlushPolicy};
pub use sharded_extent::{
    chunk_pg, default_shard_count, format_extent_store, fsck_extent_store, open_lanes,
    ChunkExtentMeta, ChunkId, ExtentCompletion, ExtentFormatConfig, ExtentFsckReport, ExtentSubmit,
    ExtentSuperblock, LaneExtentStore, EXTENT_META_OFFSET, EXTENT_SB_A_OFFSET,
    EXTENT_SB_B_OFFSET, EXTENT_SB_MAGIC, EXTENT_SB_VERSION,
};
pub use unit_manager::{
    Discarder, LaneToMgr, LaneUnitCache, MgrToLane, OsDiscarder, UnitId, UnitManagerConfig,
    UnitManagerHandle,
};
