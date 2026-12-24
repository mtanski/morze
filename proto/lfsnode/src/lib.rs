//! Protocol, wire types, data model, and Cap'n Proto codecs for `lfsnode`.

#[cfg(bazel)]
pub use lfs_disk_capnp;
#[cfg(not(bazel))]
#[allow(dead_code, unused_parens, clippy::all)]
pub mod lfs_disk_capnp {
    include!(concat!(env!("OUT_DIR"), "/lfs_disk_capnp.rs"));
}

#[cfg(bazel)]
pub use lfs_rpc_capnp;
#[cfg(not(bazel))]
#[allow(dead_code, unused_parens, clippy::all)]
pub mod lfs_rpc_capnp {
    include!(concat!(env!("OUT_DIR"), "/lfs_rpc_capnp.rs"));
}

pub mod disk_codec;
pub mod model;
pub mod rpc_codec;
pub mod wire;

pub use model::{
    slice_extents_for_reflink, validate_extent_ranges, AppendCommitMode, CompressionMode,
    DirEntry, DirSettings, FileExtent, FsProtectionSpec, FsShardId, FsShardRecord, Inode, InodeId,
    InodeKind, InodeMeta, LogManifest, LsmWalState, PendingGcEntry, ResolvedDirSettings,
    SegmentMeta, ShardCheckpoint, ShardState, WalOp, WriteMode, PENDING_GC_PREFIX,
};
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
