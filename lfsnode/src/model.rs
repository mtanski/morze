//! Core non-POSIX `lfsnode` data model: inodes, directories, delegations,
//! field-inheritable `DirSettings`, and append-oriented file extent manifests.

use std::collections::BTreeMap;

use cnode::{ChunkId, MapError, PoolId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::shard_table::{FsShardId, InodeId};
use crate::traits::{CoordError, StoreError};

/// Kind of inode. `lfsnode` is intentionally non-POSIX (no symlinks or hard links).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InodeKind {
    Dir,
    File,
}

/// Write mode for append-oriented files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteMode {
    RollingAppend { target_chunk_bytes: u64 },
    TailAppend { max_chunk_bytes: u64 },
}

/// When an append handle commits length updates to `lfsnode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AppendCommitMode {
    PerFlush,
    OnSealOrRollover,
}

/// Optional compression mode for file chunks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompressionMode {
    None,
    Lz4,
    Zstd,
}

/// Per-file/directory protection specification supporting mixed tail/body encodings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsProtectionSpec {
    Replicate {
        n: u8,
        w: u8,
    },
    Ec {
        k: u8,
        m: u8,
        stripe_unit: u32,
    },
    Compose {
        tail: Box<FsProtectionSpec>,
        body: Box<FsProtectionSpec>,
    },
}

impl FsProtectionSpec {
    pub fn default_r3() -> Self {
        Self::Replicate { n: 3, w: 2 }
    }
}

/// Sparse, field-inheritable directory/file settings.
/// Unset (`None`) fields inherit from the nearest ancestor that sets them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirSettings {
    pub pool_id: Option<PoolId>,
    pub default_protection: Option<FsProtectionSpec>,
    pub default_write_mode: Option<WriteMode>,
    #[serde(default)]
    pub commit_mode: Option<AppendCommitMode>,
    pub compression: Option<CompressionMode>,
    pub split_threshold: Option<u64>,
    pub merge_threshold: Option<u64>,
}

/// Effective settings after walking ancestors from root down to an inode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedDirSettings {
    pub pool_id: Option<PoolId>,
    pub default_protection: FsProtectionSpec,
    pub default_write_mode: Option<WriteMode>,
    pub commit_mode: AppendCommitMode,
    pub compression: CompressionMode,
    pub split_threshold: Option<u64>,
    pub merge_threshold: Option<u64>,
}

impl Default for ResolvedDirSettings {
    fn default() -> Self {
        Self {
            pool_id: None,
            default_protection: FsProtectionSpec::default_r3(),
            default_write_mode: None,
            commit_mode: AppendCommitMode::PerFlush,
            compression: CompressionMode::None,
            split_threshold: None,
            merge_threshold: None,
        }
    }
}

impl ResolvedDirSettings {
    /// Overlay any `Some(...)` fields from `child` onto `self`.
    pub fn merge_over(&mut self, child: &DirSettings) {
        if let Some(pool_id) = child.pool_id {
            self.pool_id = Some(pool_id);
        }
        if let Some(ref prot) = child.default_protection {
            self.default_protection = prot.clone();
        }
        if let Some(mode) = child.default_write_mode {
            self.default_write_mode = Some(mode);
            if child.commit_mode.is_none() {
                self.commit_mode = match mode {
                    WriteMode::TailAppend { .. } => AppendCommitMode::OnSealOrRollover,
                    WriteMode::RollingAppend { .. } => AppendCommitMode::PerFlush,
                };
            }
        }
        if let Some(commit_mode) = child.commit_mode {
            self.commit_mode = commit_mode;
        }
        if let Some(comp) = child.compression {
            self.compression = comp;
        }
        if let Some(split) = child.split_threshold {
            self.split_threshold = Some(split);
        }
        if let Some(merge) = child.merge_threshold {
            self.merge_threshold = Some(merge);
        }
    }
}

/// One extent in a file's manifest. Committed extents are immutable; only an
/// unsealed tail extent may grow via in-place tail append.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileExtent {
    pub file_offset: u64,
    pub len: u64,
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub chunk_offset: u64,
    pub protection: FsProtectionSpec,
    pub sealed: bool,
}

/// Low-level inode metadata (no `nlink` or `atime_ms`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeMeta {
    pub uid: u32,
    pub gid: u32,
    pub mode: u16,
    pub size: u64,
    pub ctime_ms: u64,
    pub mtime_ms: u64,
    pub xattrs: BTreeMap<String, Vec<u8>>,
}

impl InodeMeta {
    pub fn new(uid: u32, gid: u32, mode: u16, now_ms: u64) -> Self {
        Self {
            uid,
            gid,
            mode,
            size: 0,
            ctime_ms: now_ms,
            mtime_ms: now_ms,
            xattrs: BTreeMap::new(),
        }
    }
}

/// Entry inside a directory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirEntry {
    Inode(InodeId),
    Delegation {
        child_shard: FsShardId,
        child_root_inode: InodeId,
    },
}

/// Inode record stored in a metadata shard.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inode {
    pub id: InodeId,
    pub parent: Option<InodeId>,
    pub kind: InodeKind,
    pub meta: InodeMeta,
    pub settings: Option<DirSettings>,
    pub extents: Vec<FileExtent>,
}

impl Inode {
    pub fn new_dir(
        id: InodeId,
        parent: Option<InodeId>,
        meta: InodeMeta,
        settings: Option<DirSettings>,
    ) -> Self {
        Self {
            id,
            parent,
            kind: InodeKind::Dir,
            meta,
            settings,
            extents: Vec::new(),
        }
    }

    pub fn new_file(
        id: InodeId,
        parent: InodeId,
        meta: InodeMeta,
        settings: Option<DirSettings>,
    ) -> Self {
        Self {
            id,
            parent: Some(parent),
            kind: InodeKind::File,
            meta,
            settings,
            extents: Vec::new(),
        }
    }
}

#[derive(Debug, Error)]
pub enum FsError {
    #[error("inode {0} not found")]
    InodeNotFound(InodeId),
    #[error("entry {name:?} not found in directory {parent}")]
    NotFound { parent: InodeId, name: String },
    #[error("entry {name:?} already exists in directory {parent}")]
    AlreadyExists { parent: InodeId, name: String },
    #[error("inode {0} is not a directory")]
    NotADir(InodeId),
    #[error("inode {0} is not a file")]
    NotAFile(InodeId),
    #[error("directory {0} is not empty")]
    DirNotEmpty(InodeId),
    #[error("entry {name:?} in directory {parent} is delegated to shard {child_shard}")]
    Delegated {
        parent: InodeId,
        name: String,
        child_shard: FsShardId,
        child_root_inode: InodeId,
    },
    #[error("inode range exhausted for shard {0}")]
    InodeRangeExhausted(FsShardId),
    #[error("invalid append offset: expected {expected}, got {got}")]
    InvalidAppendOffset { expected: u64, got: u64 },
    #[error("tail chunk is sealed or missing for file {0}")]
    TailSealed(InodeId),
    #[error("stale lease: {0}")]
    StaleLease(String),
    #[error("invalid state: {0}")]
    InvalidState(String),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("coord error: {0}")]
    Coord(#[from] CoordError),
    #[error("map error: {0}")]
    Map(#[from] MapError),
    #[error("corrupt metadata: {0}")]
    Corrupt(String),
}
