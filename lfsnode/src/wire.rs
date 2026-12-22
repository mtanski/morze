//! Wire protocol constants and JSON-serialized RPC payloads for `lfsnode`.

use cnode::ChunkId;
use serde::{Deserialize, Serialize};

use crate::model::{
    DirEntry, DirSettings, FileExtent, Inode, InodeMeta, ResolvedDirSettings,
};
use crate::shard::SubtreeSnapshot;
use crate::shard_table::{FsShardId, InodeId};

/// RPC tag for metadata requests sent to an `lfsnode`.
pub const OP_LFS_REQ: u8 = 0x30;
/// RPC tag for node status queries sent to an `lfsnode`.
pub const OP_LFS_STATUS: u8 = 0x31;

/// Generic filesystem error reply code.
pub const CODE_FS_ERR: u16 = 0x0010;
/// Returned when the contacted `lfsnode` does not own the requested shard.
pub const CODE_NOT_OWNER: u16 = 0x0011;

/// Node registration payload stored in `cnode` KV at `fs/nodes/{node_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsNodeInfo {
    pub node_id: u64,
    pub addr: String,
}

/// Response payload for [`OP_LFS_STATUS`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsStatus {
    pub node_id: u64,
    pub addr: String,
    pub owned_shards: Vec<FsShardId>,
}

/// Serializable version of [`SubtreeSnapshot`] for `CompleteMerge` RPCs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubtreeSnapshotWire {
    pub child_shard: FsShardId,
    pub child_root_inode: InodeId,
    pub inodes: Vec<Inode>,
    pub dir_entries: Vec<((InodeId, String), DirEntry)>,
    pub chunks_to_gc: Vec<ChunkId>,
}

impl From<SubtreeSnapshot> for SubtreeSnapshotWire {
    fn from(s: SubtreeSnapshot) -> Self {
        Self {
            child_shard: s.child_shard,
            child_root_inode: s.child_root_inode,
            inodes: s.inodes,
            dir_entries: s.dir_entries,
            chunks_to_gc: s.chunks_to_gc,
        }
    }
}

impl From<SubtreeSnapshotWire> for SubtreeSnapshot {
    fn from(s: SubtreeSnapshotWire) -> Self {
        Self {
            child_shard: s.child_shard,
            child_root_inode: s.child_root_inode,
            inodes: s.inodes,
            dir_entries: s.dir_entries,
            chunks_to_gc: s.chunks_to_gc,
        }
    }
}

/// Request payload for [`OP_LFS_REQ`].
#[derive(Clone, Debug, Serialize, Deserialize)]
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
    },
    Mkdir {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        meta: InodeMeta,
        settings: Option<DirSettings>,
    },
    Create {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        meta: InodeMeta,
        now_ms: u64,
    },
    Unlink {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
    },
    Rmdir {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
    },
    Rename {
        shard_id: FsShardId,
        old_parent: InodeId,
        old_name: String,
        new_parent: InodeId,
        new_name: String,
    },
    SetPerms {
        shard_id: FsShardId,
        inode: InodeId,
        uid: u32,
        gid: u32,
        mode: u32,
        mtime_ms: u64,
    },
    SetDirSettings {
        shard_id: FsShardId,
        dir: InodeId,
        settings: DirSettings,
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
    },
    CommitTailAppend {
        shard_id: FsShardId,
        inode: InodeId,
        new_size: u64,
        mtime_ms: u64,
    },
    SealFile {
        shard_id: FsShardId,
        inode: InodeId,
        mtime_ms: u64,
    },
    ReplaceExtents {
        shard_id: FsShardId,
        inode: InodeId,
        expected_extents_len: usize,
        new_extents: Vec<FileExtent>,
        now_ms: u64,
    },
    Checkpoint {
        shard_id: FsShardId,
    },
    SplitSubtree {
        shard_id: FsShardId,
        parent: InodeId,
        name: String,
        child_shard_id: FsShardId,
        child_inode_lo: InodeId,
        child_inode_hi: InodeId,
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
}

/// Response payload for [`OP_LFS_REQ`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum FsResponse {
    Lookup(Option<DirEntry>),
    Stat(Inode),
    Readdir(Vec<(String, DirEntry)>),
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
}
