//! Sans-IO low-level filesystem metadata engine (`lfsnode`).
//!
//! See `docs/architecture/lfsnode.md` for architecture, non-POSIX semantics,
//! per-`lease_epoch` WAL rotation, split/merge sharding, and the 5-tier
//! validation harness.

pub mod cnode_coord;
pub mod disk_codec;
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

pub use cnode_coord::CnodeCoordClient;
pub use fsck::{check_cluster, check_lsm_manifest, FsckIssue, FsckReport};
pub use lsm_shard::{
    apply_wal_op, request_shard_id, select_child_shard_for_least_loaded_lane, HeatTracker,
    HotCache, LsmShard, SplitCandidate,
};
pub use metrics::{spawn_metrics_http, LaneMetrics, MetricsRegistry};
pub use lsm_store::{
    cas_lsm_manifest, decode_dirent_key, decode_inode_key, decode_lsm_manifest, dirent_key,
    dirent_prefix, encode_lsm_manifest, format_protection_spec, inode_key,
    legacy_lsm_manifest_key, legacy_lsm_wal_key, load_lsm_manifest, lsm_manifest_key,
    parse_protection_spec, CompactionOutcome, LsmMetadataStore, LsmStoreConfig, KEY_PREFIX_DIRENT,
    KEY_PREFIX_INODE,
};
pub use model::{
    AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsError,
    FsProtectionSpec, Inode, InodeKind, InodeMeta, ResolvedDirSettings, WriteMode,
};
pub use server::{LfsConfig, LfsHandle, LfsServer};
pub use shard::{ShardEngine, SubtreeSnapshot};
pub use shard_table::{
    abort_split, acquire_shard_lease, begin_merge, begin_split, commit_merge, commit_split,
    init_fs_root, lease_key, load_shard_table, node_key, shard_key,
    update_shard_checkpoint, FsShardId, FsShardRecord, InodeId, ShardState,
};
pub use snode_store::SnodeShardStore;
pub use traits::{CoordClient, CoordError, ShardStore, StoreError};
pub use wal::{ShardCheckpoint, WalOp};
pub use wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, ALL_LFS_FS_OPS, CODE_ALREADY_EXISTS,
    CODE_CONFLICT, CODE_FILE_SEALED, CODE_FS_ERR, CODE_INVALID_ARG, CODE_IS_A_DIR,
    CODE_NOT_A_DIR, CODE_NOT_EMPTY, CODE_NOT_FOUND, CODE_NOT_OWNER, CODE_VERSION_MISMATCH,
    MORZE_PROTOCOL_VERSION, OP_LFS_CHECKPOINT, OP_LFS_COMMIT_ROLLING_APPEND,
    OP_LFS_COMMIT_TAIL_APPEND, OP_LFS_COMPLETE_MERGE, OP_LFS_CREATE, OP_LFS_GET_DIR_SETTINGS,
    OP_LFS_LOOKUP, OP_LFS_MKDIR, OP_LFS_PREPARE_MERGE, OP_LFS_READDIR, OP_LFS_RENAME,
    OP_LFS_REPLACE_EXTENTS, OP_LFS_RMDIR, OP_LFS_SEAL_FILE, OP_LFS_SET_DIR_SETTINGS,
    OP_LFS_SET_PERMS, OP_LFS_SPLIT_SUBTREE, OP_LFS_STAT, OP_LFS_STATUS, OP_LFS_UNLINK,
};
