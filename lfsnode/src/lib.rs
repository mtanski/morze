//! Sans-IO low-level filesystem metadata engine (`lfsnode`).
//!
//! Provides durable WAL/checkpoint-backed metadata shards, LSM-backed
//! directory/inode/extent storage, hardlinks, reflinks, split/merge sharding,
//! and a fail-closed consistency checker (`fsck`).

pub mod cnode_coord;
pub mod fsck;
pub mod log_bridge;
pub mod lsm_shard;
pub mod lsm_store;
pub mod metrics;
pub mod model;
pub mod server;
pub mod shard;
pub mod shard_table;
pub mod snode_store;
pub mod traits;
pub mod wal;
pub mod wire;

pub use morze_lfs_proto::disk_codec;

pub use cnode_coord::CnodeCoordClient;
pub use fsck::{
    check_cluster, check_lsm_manifest, gc_orphan_chunks, FsckIssue, FsckReport, PendingGcEntry,
    PENDING_GC_PREFIX,
};
pub use lsm_shard::{
    apply_wal_op, request_shard_id, select_child_shard_for_least_loaded_lane, BatchOutcome,
    HeatTracker, HotCache, InFlightBatch, LsmShard, PendingMutation, ReplyTarget, SplitCandidate,
};
pub use metrics::{LaneMetrics, MetricsRegistry, RunningMetricsServer};
pub use server::{LfsConfig, LfsHandle, LfsServer, DEFAULT_MAX_CACHED_INODES, DEFAULT_WAL_CHECKPOINT_BYTES};
pub use lsm_store::{
    applied_lsn_key, cas_lsm_manifest, cas_lsm_wal_state, decode_dirent_key, decode_extent_key,
    decode_inode_key, decode_lsm_manifest, dirent_key, dirent_prefix, encode_lsm_manifest,
    extent_key, extent_prefix, format_protection_spec, inode_key, load_lsm_manifest,
    load_lsm_wal_state, lsm_manifest_key, lsm_wal_key, parse_protection_spec, CompactionOutcome,
    LsmMetadataStore, LsmStoreConfig, LsmWalRecord, KEY_PREFIX_DIRENT, KEY_PREFIX_EXTENT,
    KEY_PREFIX_INODE, KEY_PREFIX_META, SHARD_ID_LIMIT,
};
pub use model::{
    AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsError,
    FsProtectionSpec, Inode, InodeKind, InodeMeta, ResolvedDirSettings, WriteMode,
};
pub use shard::{slice_extents_for_reflink, validate_reflink_extents, ShardEngine, SubtreeSnapshot};
pub use shard_table::{
    abort_expired_merge, abort_merge, abort_split, acquire_shard_lease, begin_merge, begin_split,
    commit_merge, commit_split, init_fs_root, lease_key, load_shard_table,
    load_shard_table_checked, node_key, shard_key, update_shard_checkpoint, FsShardId,
    FsShardRecord, InodeId, MergeAbortOutcome, ShardState, DEFAULT_MERGE_TIMEOUT_MS,
};
pub use snode_store::SnodeShardStore;
pub use traits::{CoordClient, CoordError, ShardStore, StoreError};
pub use wal::{ShardCheckpoint, WalOp};
pub use wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, SubtreeSnapshotWire, ALL_LFS_FS_OPS,
    CODE_ALREADY_EXISTS, CODE_CONFLICT, CODE_FILE_SEALED, CODE_FS_ERR, CODE_INVALID_ARG,
    CODE_IS_A_DIR, CODE_NOT_A_DIR, CODE_NOT_EMPTY, CODE_NOT_FOUND, CODE_NOT_OWNER,
    CODE_VERSION_MISMATCH, MORZE_PROTOCOL_VERSION, OP_LFS_ABORT_MERGE, OP_LFS_CHECKPOINT,
    OP_LFS_COMMIT_ROLLING_APPEND, OP_LFS_COMMIT_TAIL_APPEND, OP_LFS_COMPLETE_MERGE,
    OP_LFS_CREATE, OP_LFS_CREATE_REFLINK, OP_LFS_GET_DIR_SETTINGS, OP_LFS_HARDLINK,
    OP_LFS_LOOKUP, OP_LFS_MARK_EXTENTS_SHARED, OP_LFS_MKDIR, OP_LFS_PREPARE_MERGE,
    OP_LFS_READDIR, OP_LFS_REFLINK, OP_LFS_RENAME, OP_LFS_REPLACE_EXTENTS, OP_LFS_RMDIR,
    OP_LFS_SEAL_FILE, OP_LFS_SET_DIR_SETTINGS, OP_LFS_SET_PERMS, OP_LFS_SPLIT_SUBTREE,
    OP_LFS_STAT, OP_LFS_STATUS, OP_LFS_UNLINK, READDIR_DEFAULT_LIMIT, READDIR_MAX_LIMIT,
};
