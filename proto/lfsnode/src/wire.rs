//! Wire protocol constants and serialized RPC payloads for `lfsnode`.

use cnode::ChunkId;
use serde::{Deserialize, Serialize};

use crate::model::{
    DirEntry, DirSettings, FileExtent, FsShardId, Inode, InodeId, InodeMeta, ResolvedDirSettings,
};

/// Wire protocol version shared across morze services and clients.
pub const MORZE_PROTOCOL_VERSION: u32 = cnode::MORZE_PROTOCOL_VERSION;
/// Error code returned when a peer's protocol version does not match.
pub const CODE_VERSION_MISMATCH: u16 = cnode::CODE_VERSION_MISMATCH;

/// Dedicated `shinkansen` RPC opcodes for `lfsnode` (0x40..=0x58),
/// avoiding `snode` (0x01..=0x1E) and `cnode` (0x30..=0x39).
pub const OP_LFS_STATUS: u8 = 0x40;
pub const OP_LFS_LOOKUP: u8 = 0x41;
pub const OP_LFS_STAT: u8 = 0x42;
pub const OP_LFS_READDIR: u8 = 0x43;
pub const OP_LFS_MKDIR: u8 = 0x44;
pub const OP_LFS_CREATE: u8 = 0x45;
pub const OP_LFS_UNLINK: u8 = 0x46;
pub const OP_LFS_RMDIR: u8 = 0x47;
pub const OP_LFS_RENAME: u8 = 0x48;
pub const OP_LFS_SET_PERMS: u8 = 0x49;
pub const OP_LFS_SET_DIR_SETTINGS: u8 = 0x4A;
pub const OP_LFS_GET_DIR_SETTINGS: u8 = 0x4B;
pub const OP_LFS_COMMIT_ROLLING_APPEND: u8 = 0x4C;
pub const OP_LFS_COMMIT_TAIL_APPEND: u8 = 0x4D;
pub const OP_LFS_SEAL_FILE: u8 = 0x4E;
pub const OP_LFS_REPLACE_EXTENTS: u8 = 0x4F;
pub const OP_LFS_CHECKPOINT: u8 = 0x50;
pub const OP_LFS_SPLIT_SUBTREE: u8 = 0x51;
pub const OP_LFS_PREPARE_MERGE: u8 = 0x52;
pub const OP_LFS_COMPLETE_MERGE: u8 = 0x53;
pub const OP_LFS_ABORT_MERGE: u8 = 0x54;
pub const OP_LFS_HARDLINK: u8 = 0x55;
pub const OP_LFS_REFLINK: u8 = 0x56;
pub const OP_LFS_MARK_EXTENTS_SHARED: u8 = 0x57;
pub const OP_LFS_CREATE_REFLINK: u8 = 0x58;

/// All 24 filesystem operation opcodes registered on `LfsServer`.
pub const ALL_LFS_FS_OPS: &[(u8, &str)] = &[
    (OP_LFS_LOOKUP, "lfs_lookup"),
    (OP_LFS_STAT, "lfs_stat"),
    (OP_LFS_READDIR, "lfs_readdir"),
    (OP_LFS_MKDIR, "lfs_mkdir"),
    (OP_LFS_CREATE, "lfs_create"),
    (OP_LFS_UNLINK, "lfs_unlink"),
    (OP_LFS_RMDIR, "lfs_rmdir"),
    (OP_LFS_RENAME, "lfs_rename"),
    (OP_LFS_SET_PERMS, "lfs_set_perms"),
    (OP_LFS_SET_DIR_SETTINGS, "lfs_set_dir_settings"),
    (OP_LFS_GET_DIR_SETTINGS, "lfs_get_dir_settings"),
    (OP_LFS_COMMIT_ROLLING_APPEND, "lfs_commit_rolling_append"),
    (OP_LFS_COMMIT_TAIL_APPEND, "lfs_commit_tail_append"),
    (OP_LFS_SEAL_FILE, "lfs_seal_file"),
    (OP_LFS_REPLACE_EXTENTS, "lfs_replace_extents"),
    (OP_LFS_CHECKPOINT, "lfs_checkpoint"),
    (OP_LFS_SPLIT_SUBTREE, "lfs_split_subtree"),
    (OP_LFS_PREPARE_MERGE, "lfs_prepare_merge"),
    (OP_LFS_COMPLETE_MERGE, "lfs_complete_merge"),
    (OP_LFS_ABORT_MERGE, "lfs_abort_merge"),
    (OP_LFS_HARDLINK, "lfs_hardlink"),
    (OP_LFS_REFLINK, "lfs_reflink"),
    (OP_LFS_MARK_EXTENTS_SHARED, "lfs_mark_extents_shared"),
    (OP_LFS_CREATE_REFLINK, "lfs_create_reflink"),
];

/// Default and maximum number of entries returned per paginated `Readdir` RPC.
pub const READDIR_DEFAULT_LIMIT: u32 = 4096;
pub const READDIR_MAX_LIMIT: u32 = 4096;

/// Generic filesystem error reply code.
pub const CODE_FS_ERR: u16 = 0x0010;
/// Returned when the contacted `lfsnode` does not own the requested shard.
pub const CODE_NOT_OWNER: u16 = 0x0011;
/// Structured `lfsnode` error codes.
pub const CODE_NOT_FOUND: u16 = 0x0012;
pub const CODE_ALREADY_EXISTS: u16 = 0x0013;
pub const CODE_NOT_EMPTY: u16 = 0x0014;
pub const CODE_NOT_A_DIR: u16 = 0x0015;
pub const CODE_IS_A_DIR: u16 = 0x0016;
pub const CODE_FILE_SEALED: u16 = 0x0017;
pub const CODE_INVALID_ARG: u16 = 0x0018;
pub const CODE_CONFLICT: u16 = 0x0019;

fn default_protocol_version() -> u32 {
    MORZE_PROTOCOL_VERSION
}

/// Node registration payload stored in `cnode` KV at `fs/nodes/{node_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsNodeInfo {
    pub node_id: u64,
    pub addr: String,
    #[serde(default)]
    pub lane_addrs: Vec<String>,
}

/// Response payload for [`OP_LFS_STATUS`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsStatus {
    pub node_id: u64,
    pub addr: String,
    pub owned_shards: Vec<FsShardId>,
    #[serde(default = "default_protocol_version")]
    pub protocol_version: u32,
}

/// Serializable version of `SubtreeSnapshot` for `PrepareMerge` / `CompleteMerge` RPCs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubtreeSnapshotWire {
    pub child_shard: FsShardId,
    pub child_root_inode: InodeId,
    pub applied_lsn: u64,
    pub inodes: Vec<Inode>,
    pub dir_entries: Vec<((InodeId, String), DirEntry)>,
    pub chunks_to_gc: Vec<ChunkId>,
}

/// Request payload for `lfsnode` filesystem RPCs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsRequest {
    Lookup {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
    },
    Stat {
        shard_id: FsShardId,
        inode: InodeId,
    },
    Readdir {
        shard_id: FsShardId,
        dir: InodeId,
        #[serde(default)]
        cursor: String,
        #[serde(default)]
        limit: u32,
    },
    Mkdir {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        meta: InodeMeta,
        settings: Option<DirSettings>,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    Create {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        meta: InodeMeta,
        now_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    Unlink {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    Rmdir {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    Rename {
        shard_id: FsShardId,
        old_parent: InodeId,
        old_name: String,
        new_parent: InodeId,
        new_name: String,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    SetPerms {
        shard_id: FsShardId,
        inode: InodeId,
        uid: u32,
        gid: u32,
        mode: u32,
        mtime_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    SetDirSettings {
        shard_id: FsShardId,
        dir: InodeId,
        settings: DirSettings,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    GetDirSettings {
        shard_id: FsShardId,
        dir: InodeId,
    },
    CommitRollingAppend {
        shard_id: FsShardId,
        inode: InodeId,
        extent: FileExtent,
        mtime_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    CommitTailAppend {
        shard_id: FsShardId,
        inode: InodeId,
        new_size: u64,
        mtime_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    SealFile {
        shard_id: FsShardId,
        inode: InodeId,
        mtime_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    ReplaceExtents {
        shard_id: FsShardId,
        inode: InodeId,
        expected_extents_len: usize,
        new_extents: Vec<FileExtent>,
        now_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    Checkpoint {
        shard_id: FsShardId,
    },
    SplitSubtree {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        child_shard_id: FsShardId,
    },
    PrepareMerge {
        shard_id: FsShardId,
        parent_shard_id: FsShardId,
    },
    CompleteMerge {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        snapshot: SubtreeSnapshotWire,
    },
    AbortMerge {
        shard_id: FsShardId,
        parent_shard_id: FsShardId,
    },
    Hardlink {
        shard_id: FsShardId,
        src_inode: InodeId,
        dst_parent: InodeId,
        dst_name: String,
        now_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    Reflink {
        shard_id: FsShardId,
        src_inode: InodeId,
        dst_parent: InodeId,
        dst_name: String,
        src_offset: u64,
        len: Option<u64>,
        now_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    MarkExtentsShared {
        shard_id: FsShardId,
        inode: InodeId,
        now_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
    CreateReflink {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        meta: InodeMeta,
        extents: Vec<FileExtent>,
        now_ms: u64,
        #[serde(default)]
        client_id: u128,
        #[serde(default)]
        request_id: u64,
    },
}

/// Response payload for `lfsnode` filesystem RPCs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsResponse {
    Lookup(Option<DirEntry>),
    Stat(Inode),
    Readdir {
        entries: Vec<(String, DirEntry)>,
        #[serde(default)]
        has_more: bool,
        #[serde(default)]
        next_cursor: String,
    },
    Mkdir(InodeId),
    Create(InodeId),
    Unlink(Vec<ChunkId>),
    Rmdir,
    Rename(Vec<FileExtent>),
    SetPerms,
    SetDirSettings,
    GetDirSettings(ResolvedDirSettings),
    CommitRollingAppend,
    CommitTailAppend,
    SealFile,
    ReplaceExtents(Vec<FileExtent>),
    Checkpoint(ChunkId),
    SplitSubtree,
    PrepareMerge(SubtreeSnapshotWire),
    CompleteMerge,
    AbortMerge,
    Hardlink,
    Reflink(InodeId),
    MarkExtentsShared(Inode),
    CreateReflink(InodeId),
}

impl FsRequest {
    /// Dedicated `shinkansen` opcode for this request variant.
    pub fn op(&self) -> u8 {
        match self {
            FsRequest::Lookup { .. } => OP_LFS_LOOKUP,
            FsRequest::Stat { .. } => OP_LFS_STAT,
            FsRequest::Readdir { .. } => OP_LFS_READDIR,
            FsRequest::Mkdir { .. } => OP_LFS_MKDIR,
            FsRequest::Create { .. } => OP_LFS_CREATE,
            FsRequest::Unlink { .. } => OP_LFS_UNLINK,
            FsRequest::Rmdir { .. } => OP_LFS_RMDIR,
            FsRequest::Rename { .. } => OP_LFS_RENAME,
            FsRequest::SetPerms { .. } => OP_LFS_SET_PERMS,
            FsRequest::SetDirSettings { .. } => OP_LFS_SET_DIR_SETTINGS,
            FsRequest::GetDirSettings { .. } => OP_LFS_GET_DIR_SETTINGS,
            FsRequest::CommitRollingAppend { .. } => OP_LFS_COMMIT_ROLLING_APPEND,
            FsRequest::CommitTailAppend { .. } => OP_LFS_COMMIT_TAIL_APPEND,
            FsRequest::SealFile { .. } => OP_LFS_SEAL_FILE,
            FsRequest::ReplaceExtents { .. } => OP_LFS_REPLACE_EXTENTS,
            FsRequest::Checkpoint { .. } => OP_LFS_CHECKPOINT,
            FsRequest::SplitSubtree { .. } => OP_LFS_SPLIT_SUBTREE,
            FsRequest::PrepareMerge { .. } => OP_LFS_PREPARE_MERGE,
            FsRequest::CompleteMerge { .. } => OP_LFS_COMPLETE_MERGE,
            FsRequest::AbortMerge { .. } => OP_LFS_ABORT_MERGE,
            FsRequest::Hardlink { .. } => OP_LFS_HARDLINK,
            FsRequest::Reflink { .. } => OP_LFS_REFLINK,
            FsRequest::MarkExtentsShared { .. } => OP_LFS_MARK_EXTENTS_SHARED,
            FsRequest::CreateReflink { .. } => OP_LFS_CREATE_REFLINK,
        }
    }

    /// Client-assigned idempotency request ID (`0` means none).
    pub fn request_id(&self) -> u64 {
        match self {
            FsRequest::Mkdir { request_id, .. }
            | FsRequest::Create { request_id, .. }
            | FsRequest::Unlink { request_id, .. }
            | FsRequest::Rmdir { request_id, .. }
            | FsRequest::Rename { request_id, .. }
            | FsRequest::SetPerms { request_id, .. }
            | FsRequest::SetDirSettings { request_id, .. }
            | FsRequest::CommitRollingAppend { request_id, .. }
            | FsRequest::CommitTailAppend { request_id, .. }
            | FsRequest::SealFile { request_id, .. }
            | FsRequest::ReplaceExtents { request_id, .. }
            | FsRequest::Hardlink { request_id, .. }
            | FsRequest::Reflink { request_id, .. }
            | FsRequest::MarkExtentsShared { request_id, .. }
            | FsRequest::CreateReflink { request_id, .. } => *request_id,
            _ => 0,
        }
    }

    /// Client identifier scoping `request_id` (`0` means none).
    pub fn client_id(&self) -> u128 {
        match self {
            FsRequest::Mkdir { client_id, .. }
            | FsRequest::Create { client_id, .. }
            | FsRequest::Unlink { client_id, .. }
            | FsRequest::Rmdir { client_id, .. }
            | FsRequest::Rename { client_id, .. }
            | FsRequest::SetPerms { client_id, .. }
            | FsRequest::SetDirSettings { client_id, .. }
            | FsRequest::CommitRollingAppend { client_id, .. }
            | FsRequest::CommitTailAppend { client_id, .. }
            | FsRequest::SealFile { client_id, .. }
            | FsRequest::ReplaceExtents { client_id, .. }
            | FsRequest::Hardlink { client_id, .. }
            | FsRequest::Reflink { client_id, .. }
            | FsRequest::MarkExtentsShared { client_id, .. }
            | FsRequest::CreateReflink { client_id, .. } => *client_id,
            _ => 0,
        }
    }

    /// Set the client-scoped idempotency key on mutating ops.
    pub fn set_idempotency_key(&mut self, cid: u128, rid: u64) {
        match self {
            FsRequest::Mkdir {
                client_id,
                request_id,
                ..
            }
            | FsRequest::Create {
                client_id,
                request_id,
                ..
            }
            | FsRequest::Unlink {
                client_id,
                request_id,
                ..
            }
            | FsRequest::Rmdir {
                client_id,
                request_id,
                ..
            }
            | FsRequest::Rename {
                client_id,
                request_id,
                ..
            }
            | FsRequest::SetPerms {
                client_id,
                request_id,
                ..
            }
            | FsRequest::SetDirSettings {
                client_id,
                request_id,
                ..
            }
            | FsRequest::CommitRollingAppend {
                client_id,
                request_id,
                ..
            }
            | FsRequest::CommitTailAppend {
                client_id,
                request_id,
                ..
            }
            | FsRequest::SealFile {
                client_id,
                request_id,
                ..
            }
            | FsRequest::ReplaceExtents {
                client_id,
                request_id,
                ..
            }
            | FsRequest::Hardlink {
                client_id,
                request_id,
                ..
            }
            | FsRequest::Reflink {
                client_id,
                request_id,
                ..
            }
            | FsRequest::MarkExtentsShared {
                client_id,
                request_id,
                ..
            }
            | FsRequest::CreateReflink {
                client_id,
                request_id,
                ..
            } => {
                *client_id = cid;
                *request_id = rid;
            }
            _ => {}
        }
    }

    pub fn to_capnp(&self) -> Vec<u8> {
        crate::rpc_codec::encode_fs_request(self)
    }

    pub fn from_capnp(op: u8, bytes: &[u8]) -> Result<Self, String> {
        crate::rpc_codec::decode_fs_request(op, bytes).map_err(Into::into)
    }
}
