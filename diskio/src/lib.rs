//! diskio: interacting with files and block devices on disk.
//!
//! The device abstraction sits *below* the segment store (see
//! `store`): callers (snode handlers, business logic in fibers)
//! never touch raw IO. They open a `BlockDevice` from a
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
//! - `IoMode::Passthrough` (hypothetical/reserved): NVMe
//!   `io_uring`_cmd passthrough against the controller character
//!   device. The interface is defined so stores program against
//!   it today; submission currently returns `Unsupported` --
//!   landing it needs namespace-scoped guardrails (LBA bounds
//!   derived from the partition, never the whole controller)
//!   and hardware validation beyond loop devices.
//!
//! `SegmentStore` (the `store` module) is the on-disk object
//! store built on this: superblocks, metadata log, append-only
//! segments with commit blocks, scan recovery -- speaking only
//! `BlockDevice` calls for all IO, metadata included.

pub mod device;
pub mod meta;
pub mod sharded_extent;
pub mod store;
pub mod unit_manager;

pub use device::{BatchWrite, BlockDevice, DeviceConfig, FlushPolicy, IoMode};
pub use sharded_extent::{
    default_shard_count, format_extent_store, fsck_extent_store, open_lanes, ChunkExtentMeta,
    ChunkId, ExtentFormatConfig, ExtentFsckReport, ExtentSuperblock, LaneExtentStore,
    EXTENT_META_OFFSET, EXTENT_SB_A_OFFSET, EXTENT_SB_B_OFFSET, EXTENT_SB_MAGIC, EXTENT_SB_VERSION,
};
pub use store::{FsckReport, GcState, GcStepResult, ScrubReport, SegmentStore, StoreConfig};
pub use unit_manager::{
    DeviceClass, Discarder, LaneToMgr, LaneUnitCache, MgrToLane, OsDiscarder, UnitId,
    UnitManagerConfig, UnitManagerHandle,
};
