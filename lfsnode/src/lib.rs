//! Sans-IO low-level filesystem metadata engine (`lfsnode`).
//!
//! See `docs/design/lfsnode.md` for architecture, non-POSIX semantics,
//! per-`lease_epoch` WAL rotation, split/merge sharding, and the 5-tier
//! validation harness.

pub mod cnode_coord;
pub mod fsck;
pub mod log_bridge;
pub mod lsm_store;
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
pub use lsm_store::{
    cas_lsm_manifest, decode_dirent_key, decode_inode_key, decode_lsm_manifest, dirent_key,
    dirent_prefix, encode_lsm_manifest, format_protection_spec, inode_key,
    load_lsm_manifest_from_map, lsm_manifest_key, parse_protection_spec, CompactionOutcome,
    LsmMetadataStore, LsmStoreConfig, KEY_PREFIX_DIRENT, KEY_PREFIX_INODE,
};
pub use model::{
    CompressionMode, DirEntry, DirSettings, FileExtent, FsError, FsProtectionSpec, Inode,
    InodeKind, InodeMeta, ResolvedDirSettings, WriteMode,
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
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, CODE_FS_ERR, CODE_NOT_OWNER, OP_LFS_REQ,
    OP_LFS_STATUS,
};
