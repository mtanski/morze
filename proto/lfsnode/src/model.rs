//! Core `lfsnode` data model: inodes, directories, delegations,
//! field-inheritable `DirSettings`, append-oriented file extent manifests,
//! and durable WAL/checkpoint/shard metadata records.

use std::collections::BTreeMap;

use cnode::{ChunkId, NodeId, PoolId};
use serde::{Deserialize, Serialize};

pub type FsShardId = u64;
pub type InodeId = u64;

/// Kind of inode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InodeKind {
    Dir,
    File,
}

impl InodeKind {
    pub fn to_u32(self) -> u32 {
        match self {
            InodeKind::Dir => 0,
            InodeKind::File => 1,
        }
    }

    pub fn from_u32(v: u32) -> Result<Self, String> {
        match v {
            0 => Ok(InodeKind::Dir),
            1 => Ok(InodeKind::File),
            other => Err(format!("unknown InodeKind {other}")),
        }
    }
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

impl AppendCommitMode {
    pub fn to_u32(self) -> u32 {
        match self {
            AppendCommitMode::PerFlush => 0,
            AppendCommitMode::OnSealOrRollover => 1,
        }
    }

    pub fn from_u32(v: u32) -> Result<Self, String> {
        match v {
            0 => Ok(AppendCommitMode::PerFlush),
            1 => Ok(AppendCommitMode::OnSealOrRollover),
            other => Err(format!("unknown AppendCommitMode {other}")),
        }
    }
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
    UniformLrc {
        k: u8,
        l: u8,
        g: u8,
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
    #[serde(default)]
    pub shared: bool,
}

/// Low-level inode metadata (no `atime_ms`).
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

fn default_nlink() -> u32 {
    1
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
    #[serde(default = "default_nlink")]
    pub nlink: u32,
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
            nlink: 1,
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
            nlink: 1,
        }
    }
}

/// One logical mutation recorded in a shard's WAL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WalOp {
    Mkdir {
        parent: InodeId,
        name: String,
        inode: InodeId,
        meta: InodeMeta,
        settings: Option<DirSettings>,
    },
    Create {
        parent: InodeId,
        name: String,
        inode: InodeId,
        meta: InodeMeta,
        settings: Option<DirSettings>,
    },
    Unlink {
        parent: InodeId,
        name: String,
        inode: InodeId,
    },
    Rmdir {
        parent: InodeId,
        name: String,
        inode: InodeId,
    },
    Rename {
        src_parent: InodeId,
        src_name: String,
        dst_parent: InodeId,
        dst_name: String,
        inode: InodeId,
        now_ms: u64,
        #[serde(default)]
        replaced_inode: Option<InodeId>,
    },
    SetPerms {
        inode: InodeId,
        uid: u32,
        gid: u32,
        mode: u16,
        now_ms: u64,
    },
    SetDirSettings {
        inode: InodeId,
        settings: DirSettings,
        now_ms: u64,
    },
    CommitRollingAppend {
        inode: InodeId,
        extent: FileExtent,
        new_size: u64,
        now_ms: u64,
    },
    CommitTailAppend {
        inode: InodeId,
        new_tail_len: u64,
        new_size: u64,
        now_ms: u64,
    },
    SealFile {
        inode: InodeId,
        now_ms: u64,
    },
    ReplaceExtents {
        inode: InodeId,
        expected_extents_len: usize,
        new_extents: Vec<FileExtent>,
        now_ms: u64,
    },
    InstallDelegation {
        parent: InodeId,
        name: String,
        child_shard: FsShardId,
        child_root_inode: InodeId,
        removed_inodes: Vec<InodeId>,
    },
    RemoveDelegationAndImport {
        parent: InodeId,
        name: String,
        inodes: Vec<Inode>,
        dir_entries: Vec<((InodeId, String), DirEntry)>,
    },
    Hardlink {
        src_inode: InodeId,
        dst_parent: InodeId,
        dst_name: String,
        now_ms: u64,
    },
    Reflink {
        src_inode: InodeId,
        dst_parent: InodeId,
        dst_name: String,
        dst_inode: InodeId,
        src_offset: u64,
        len: Option<u64>,
        now_ms: u64,
    },
    MarkExtentsShared {
        inode: InodeId,
        now_ms: u64,
    },
    CreateReflink {
        parent: InodeId,
        name: String,
        inode: InodeId,
        meta: InodeMeta,
        extents: Vec<FileExtent>,
        now_ms: u64,
    },
}

/// Immutable shard checkpoint payload stored as a chunk on `snode`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardCheckpoint {
    pub shard_id: FsShardId,
    pub root_inode: InodeId,
    pub applied_lsn: u64,
    pub next_inode: InodeId,
    pub inode_hi: InodeId,
    pub inodes: BTreeMap<InodeId, Inode>,
    pub dir_entries: Vec<((InodeId, String), DirEntry)>,
}

/// Lifecycle state of an `lfsnode` metadata shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardState {
    Active,
    Splitting,
    Merging,
    Dissolved,
}

/// Coordinator KV record describing an `lfsnode` metadata shard.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsShardRecord {
    pub shard_id: FsShardId,
    pub root_inode: InodeId,
    pub parent_shard: Option<FsShardId>,
    pub leader_lfsnode: Option<NodeId>,
    pub lease_epoch: u64,
    pub lease_until_ms: u64,
    pub state: ShardState,
    pub meta_pool_id: PoolId,
    pub checkpoint_chunk: Option<ChunkId>,
    pub applied_lsn: u64,
    pub next_inode_lo: InodeId,
    pub next_inode_hi: InodeId,
    #[serde(default)]
    pub merge_deadline_ms: u64,
}

/// Metadata persisted in `cnode` KV identifying the active LSM WAL chunk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LsmWalState {
    pub chunk_id: ChunkId,
    pub seq: u64,
}

/// Segment descriptor inside a [`LogManifest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub seg_id: u64,
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub start_lsn: u64,
    pub end_lsn: Option<u64>,
    pub byte_len: u64,
    pub sealed: bool,
}

/// Log manifest describing segments belonging to a shard WAL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogManifest {
    pub log_name: String,
    pub epoch: u64,
    pub next_seg_id: u64,
    pub trimmed_lsn: u64,
    pub segments: Vec<SegmentMeta>,
}

/// Key prefix in `cnode` KV protecting chunks awaiting garbage collection.
pub const PENDING_GC_PREFIX: &str = "fs/pending_gc/";

/// A chunk reference recorded under `fs/pending_gc/*` in `cnode` KV.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingGcEntry {
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
}

/// Validate a single extent's `file_offset + len` and `chunk_offset + len` arithmetic.
pub fn validate_extent_ranges(ext: &FileExtent) -> Result<(u64, u64), String> {
    let file_end = ext.file_offset.checked_add(ext.len).ok_or_else(|| {
        format!(
            "extent file range overflow: {} + {}",
            ext.file_offset, ext.len
        )
    })?;
    let chunk_end = ext.chunk_offset.checked_add(ext.len).ok_or_else(|| {
        format!(
            "extent chunk range overflow: {} + {}",
            ext.chunk_offset, ext.len
        )
    })?;
    Ok((file_end, chunk_end))
}

/// Slice a sealed file's extents for `[src_offset, src_offset + len)` (or to EOF
/// when `len` is `None`). Returns `(cloned_extents, dst_size, touched_indices)`.
pub fn slice_extents_for_reflink(
    extents: &[FileExtent],
    file_size: u64,
    src_offset: u64,
    len: Option<u64>,
) -> Result<(Vec<FileExtent>, u64, Vec<usize>), String> {
    if extents.iter().any(|e| !e.sealed) {
        return Err("cannot reflink file with unsealed extent".into());
    }
    let slice_len = match len {
        Some(l) => {
            let end = src_offset
                .checked_add(l)
                .ok_or_else(|| format!("reflink range overflow: {src_offset} + {l}"))?;
            if end > file_size {
                return Err(format!(
                    "reflink range [{src_offset}, {end}) exceeds file size {file_size}"
                ));
            }
            l
        }
        None => {
            if src_offset > file_size {
                return Err(format!(
                    "reflink offset {src_offset} exceeds file size {file_size}"
                ));
            }
            file_size - src_offset
        }
    };
    let slice_end = src_offset
        .checked_add(slice_len)
        .ok_or_else(|| format!("reflink end overflow: {src_offset} + {slice_len}"))?;

    let mut out = Vec::new();
    let mut touched = Vec::new();
    for (idx, ext) in extents.iter().enumerate() {
        let (ext_end, _) = validate_extent_ranges(ext)?;
        let overlap_start = ext.file_offset.max(src_offset);
        let overlap_end = ext_end.min(slice_end);
        if overlap_start >= overlap_end {
            continue;
        }
        let delta = overlap_start - ext.file_offset;
        let overlap_len = overlap_end - overlap_start;
        let new_chunk_offset = ext.chunk_offset.checked_add(delta).ok_or_else(|| {
            format!(
                "reflink chunk_offset overflow: {} + {delta}",
                ext.chunk_offset
            )
        })?;
        let _ = new_chunk_offset.checked_add(overlap_len).ok_or_else(|| {
            format!("reflink chunk range overflow: {new_chunk_offset} + {overlap_len}")
        })?;
        let new_file_offset = overlap_start - src_offset;
        out.push(FileExtent {
            file_offset: new_file_offset,
            len: overlap_len,
            pool_id: ext.pool_id,
            chunk_id: ext.chunk_id,
            chunk_offset: new_chunk_offset,
            protection: ext.protection.clone(),
            sealed: true,
            shared: true,
        });
        touched.push(idx);
    }
    Ok((out, slice_len, touched))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sealed_extent(file_offset: u64, len: u64, chunk_id: ChunkId, chunk_offset: u64) -> FileExtent {
        FileExtent {
            file_offset,
            len,
            pool_id: 2,
            chunk_id,
            chunk_offset,
            protection: FsProtectionSpec::default_r3(),
            sealed: true,
            shared: false,
        }
    }

    #[test]
    fn slice_extents_multi_extent_and_boundaries() {
        let extents = vec![
            sealed_extent(0, 1000, 10, 100),
            sealed_extent(1000, 500, 11, 0),
            sealed_extent(1500, 1000, 12, 50),
        ];

        // Slice spanning tail of ext 0, all of ext 1, and head of ext 2.
        let (sliced, dst_size, touched) =
            slice_extents_for_reflink(&extents, 2500, 500, Some(1200)).unwrap();
        assert_eq!(dst_size, 1200);
        assert_eq!(touched, vec![0, 1, 2]);
        assert_eq!(sliced.len(), 3);
        assert_eq!(
            (sliced[0].file_offset, sliced[0].len, sliced[0].chunk_id, sliced[0].chunk_offset),
            (0, 500, 10, 600)
        );
        assert_eq!(
            (sliced[1].file_offset, sliced[1].len, sliced[1].chunk_id, sliced[1].chunk_offset),
            (500, 500, 11, 0)
        );
        assert_eq!(
            (sliced[2].file_offset, sliced[2].len, sliced[2].chunk_id, sliced[2].chunk_offset),
            (1000, 200, 12, 50)
        );
        assert!(sliced.iter().all(|e| e.sealed && e.shared));

        // Open-ended slice to EOF.
        let (eof_slice, eof_size, eof_touched) =
            slice_extents_for_reflink(&extents, 2500, 1500, None).unwrap();
        assert_eq!(eof_size, 1000);
        assert_eq!(eof_touched, vec![2]);
        assert_eq!(eof_slice.len(), 1);
        assert_eq!(
            (eof_slice[0].file_offset, eof_slice[0].len, eof_slice[0].chunk_id, eof_slice[0].chunk_offset),
            (0, 1000, 12, 50)
        );

        // Zero-length slice and EOF boundary slice.
        let (empty1, len1, touched1) =
            slice_extents_for_reflink(&extents, 2500, 1000, Some(0)).unwrap();
        assert!(empty1.is_empty() && len1 == 0 && touched1.is_empty());

        let (empty2, len2, touched2) =
            slice_extents_for_reflink(&extents, 2500, 2500, None).unwrap();
        assert!(empty2.is_empty() && len2 == 0 && touched2.is_empty());

        // Empty extents list.
        let (empty3, len3, touched3) = slice_extents_for_reflink(&[], 0, 0, None).unwrap();
        assert!(empty3.is_empty() && len3 == 0 && touched3.is_empty());
    }

    #[test]
    fn slice_extents_rejects_unsealed_oob_and_overflow() {
        let mut unsealed = sealed_extent(0, 100, 1, 0);
        unsealed.sealed = false;
        assert!(slice_extents_for_reflink(&[unsealed], 100, 0, None).is_err());

        let extents = vec![sealed_extent(0, 100, 1, 0)];
        assert!(slice_extents_for_reflink(&extents, 100, 50, Some(51)).is_err());
        assert!(slice_extents_for_reflink(&extents, 100, 101, None).is_err());
        assert!(slice_extents_for_reflink(&extents, 100, u64::MAX, Some(1)).is_err());

        let overflow_chunk = sealed_extent(0, 100, 1, u64::MAX - 10);
        assert!(slice_extents_for_reflink(&[overflow_chunk], 100, 0, Some(50)).is_err());
    }

    #[test]
    fn pending_gc_entry_json_round_trip_uses_native_integer_chunk_id() {
        assert_eq!(PENDING_GC_PREFIX, "fs/pending_gc/");

        let chunk_id: ChunkId = 0x0123_4567_89ab_cdef_u128;
        let entry = PendingGcEntry {
            pool_id: 7,
            chunk_id,
        };
        let encoded = serde_json::to_string(&entry).unwrap();
        let value: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(value["pool_id"], serde_json::json!(7));
        match &value["chunk_id"] {
            serde_json::Value::Number(n) => assert_eq!(n.as_u128(), Some(chunk_id)),
            other => panic!("expected JSON integer chunk_id, got {other:?}"),
        }

        let decoded: PendingGcEntry = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, entry);
    }
}
