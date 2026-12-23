//! Core non-POSIX `lfsnode` data model, re-exported from `morze-lfs-proto`,
//! plus server/client-side `FsError`.

use cnode::MapError;
use thiserror::Error;

pub use morze_lfs_proto::model::*;

use crate::traits::{CoordError, StoreError};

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
    #[error("WAL record too large: {encoded_bytes} bytes exceeds max {max_bytes} bytes")]
    RecordTooLarge {
        encoded_bytes: usize,
        max_bytes: usize,
    },
    #[error("corrupt metadata: {0}")]
    Corrupt(String),
}

impl FsError {
    /// Map this error to a structured `lfsnode` wire status code.
    pub fn wire_code(&self) -> u16 {
        match self {
            FsError::InodeNotFound(_) | FsError::NotFound { .. } => crate::wire::CODE_NOT_FOUND,
            FsError::AlreadyExists { .. } => crate::wire::CODE_ALREADY_EXISTS,
            FsError::DirNotEmpty(_) => crate::wire::CODE_NOT_EMPTY,
            FsError::NotADir(_) => crate::wire::CODE_NOT_A_DIR,
            FsError::NotAFile(_) => crate::wire::CODE_IS_A_DIR,
            FsError::TailSealed(_) => crate::wire::CODE_FILE_SEALED,
            FsError::InvalidAppendOffset { .. }
            | FsError::InvalidState(_)
            | FsError::RecordTooLarge { .. } => crate::wire::CODE_INVALID_ARG,
            FsError::StaleLease(_) | FsError::Delegated { .. } => crate::wire::CODE_NOT_OWNER,
            FsError::InodeRangeExhausted(_)
            | FsError::Store(_)
            | FsError::Coord(_)
            | FsError::Map(_)
            | FsError::Corrupt(_) => crate::wire::CODE_FS_ERR,
        }
    }
}
