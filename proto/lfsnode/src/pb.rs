//! Protobuf (`prost`) wire codecs for `lfsnode` per-op RPCs.
//!
//! Avoids a `protoc` / `build.rs` dependency by defining the message structs
//! directly with `#[derive(prost::Message)]`.

use std::collections::BTreeMap;

use cnode::ChunkId;
use prost::Message;

use crate::model::{
    AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsProtectionSpec, Inode,
    InodeKind, InodeMeta, ResolvedDirSettings, WriteMode,
};
use crate::wire::{
    FsRequest, FsResponse, LfsStatus, SubtreeSnapshotWire, MORZE_PROTOCOL_VERSION,
    OP_LFS_CHECKPOINT, OP_LFS_COMMIT_ROLLING_APPEND, OP_LFS_COMMIT_TAIL_APPEND,
    OP_LFS_COMPLETE_MERGE, OP_LFS_CREATE, OP_LFS_GET_DIR_SETTINGS, OP_LFS_LOOKUP, OP_LFS_MKDIR,
    OP_LFS_PREPARE_MERGE, OP_LFS_READDIR, OP_LFS_RENAME, OP_LFS_REPLACE_EXTENTS, OP_LFS_RMDIR,
    OP_LFS_SEAL_FILE, OP_LFS_SET_DIR_SETTINGS, OP_LFS_SET_PERMS, OP_LFS_SPLIT_SUBTREE,
    OP_LFS_STAT, OP_LFS_UNLINK,
};

fn chunk_to_bytes(c: ChunkId) -> Vec<u8> {
    c.to_le_bytes().to_vec()
}

fn chunk_from_bytes(b: &[u8]) -> Result<ChunkId, String> {
    let arr: [u8; 16] = b
        .try_into()
        .map_err(|_| format!("ChunkId must be 16 bytes, got {}", b.len()))?;
    Ok(u128::from_le_bytes(arr))
}

fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, String> {
    T::decode(bytes).map_err(|e| e.to_string())
}

// ---------------------------------------------------------------------------
// Nested model messages
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
struct XattrPb {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct InodeMetaPb {
    #[prost(uint32, tag = "1")]
    uid: u32,
    #[prost(uint32, tag = "2")]
    gid: u32,
    #[prost(uint32, tag = "3")]
    mode: u32,
    #[prost(uint64, tag = "4")]
    size: u64,
    #[prost(uint64, tag = "5")]
    ctime_ms: u64,
    #[prost(uint64, tag = "6")]
    mtime_ms: u64,
    #[prost(message, repeated, tag = "7")]
    xattrs: Vec<XattrPb>,
}

#[derive(Clone, PartialEq, Message)]
struct WriteModePb {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint64, tag = "2")]
    bytes: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ProtectionPb {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint32, tag = "2")]
    n_or_k: u32,
    #[prost(uint32, tag = "3")]
    w_or_m: u32,
    #[prost(uint32, tag = "4")]
    stripe_unit: u32,
    #[prost(bytes = "vec", tag = "5")]
    tail_pb: Vec<u8>,
    #[prost(bytes = "vec", tag = "6")]
    body_pb: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct DirSettingsPb {
    #[prost(uint32, optional, tag = "1")]
    pool_id: Option<u32>,
    #[prost(message, optional, tag = "2")]
    default_protection: Option<ProtectionPb>,
    #[prost(message, optional, tag = "3")]
    default_write_mode: Option<WriteModePb>,
    #[prost(uint32, optional, tag = "4")]
    commit_mode: Option<u32>,
    #[prost(uint32, optional, tag = "5")]
    compression: Option<u32>,
    #[prost(uint64, optional, tag = "6")]
    split_threshold: Option<u64>,
    #[prost(uint64, optional, tag = "7")]
    merge_threshold: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct ResolvedDirSettingsPb {
    #[prost(uint32, optional, tag = "1")]
    pool_id: Option<u32>,
    #[prost(message, optional, tag = "2")]
    default_protection: Option<ProtectionPb>,
    #[prost(message, optional, tag = "3")]
    default_write_mode: Option<WriteModePb>,
    #[prost(uint32, tag = "4")]
    commit_mode: u32,
    #[prost(uint32, tag = "5")]
    compression: u32,
    #[prost(uint64, optional, tag = "6")]
    split_threshold: Option<u64>,
    #[prost(uint64, optional, tag = "7")]
    merge_threshold: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct FileExtentPb {
    #[prost(uint64, tag = "1")]
    file_offset: u64,
    #[prost(uint64, tag = "2")]
    len: u64,
    #[prost(uint32, tag = "3")]
    pool_id: u32,
    #[prost(bytes = "vec", tag = "4")]
    chunk_id: Vec<u8>,
    #[prost(uint64, tag = "5")]
    chunk_offset: u64,
    #[prost(message, optional, tag = "6")]
    protection: Option<ProtectionPb>,
    #[prost(bool, tag = "7")]
    sealed: bool,
}

#[derive(Clone, PartialEq, Message)]
struct DirEntryPb {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint64, tag = "2")]
    inode_or_child_shard: u64,
    #[prost(uint64, tag = "3")]
    child_root_inode: u64,
}

#[derive(Clone, PartialEq, Message)]
struct InodePb {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(uint64, optional, tag = "2")]
    parent: Option<u64>,
    #[prost(uint32, tag = "3")]
    kind: u32,
    #[prost(message, optional, tag = "4")]
    meta: Option<InodeMetaPb>,
    #[prost(message, optional, tag = "5")]
    settings: Option<DirSettingsPb>,
    #[prost(message, repeated, tag = "6")]
    extents: Vec<FileExtentPb>,
}

#[derive(Clone, PartialEq, Message)]
struct NamedDirEntryPb {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, optional, tag = "2")]
    entry: Option<DirEntryPb>,
}

#[derive(Clone, PartialEq, Message)]
struct SubtreeDirEntryPb {
    #[prost(uint64, tag = "1")]
    parent: u64,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(message, optional, tag = "3")]
    entry: Option<DirEntryPb>,
}

#[derive(Clone, PartialEq, Message)]
struct SubtreeSnapshotPb {
    #[prost(uint64, tag = "1")]
    child_shard: u64,
    #[prost(uint64, tag = "2")]
    child_root_inode: u64,
    #[prost(message, repeated, tag = "3")]
    inodes: Vec<InodePb>,
    #[prost(message, repeated, tag = "4")]
    dir_entries: Vec<SubtreeDirEntryPb>,
    #[prost(bytes = "vec", repeated, tag = "5")]
    chunks_to_gc: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct LfsStatusPb {
    #[prost(uint64, tag = "1")]
    node_id: u64,
    #[prost(string, tag = "2")]
    addr: String,
    #[prost(uint64, repeated, tag = "3")]
    owned_shards: Vec<u64>,
    #[prost(uint32, tag = "4")]
    protocol_version: u32,
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

fn prot_to_pb(p: &FsProtectionSpec) -> ProtectionPb {
    match p {
        FsProtectionSpec::Replicate { n, w } => ProtectionPb {
            kind: 0,
            n_or_k: *n as u32,
            w_or_m: *w as u32,
            stripe_unit: 0,
            tail_pb: Vec::new(),
            body_pb: Vec::new(),
        },
        FsProtectionSpec::Ec { k, m, stripe_unit } => ProtectionPb {
            kind: 1,
            n_or_k: *k as u32,
            w_or_m: *m as u32,
            stripe_unit: *stripe_unit,
            tail_pb: Vec::new(),
            body_pb: Vec::new(),
        },
        FsProtectionSpec::Compose { tail, body } => ProtectionPb {
            kind: 2,
            n_or_k: 0,
            w_or_m: 0,
            stripe_unit: 0,
            tail_pb: prot_to_pb(tail).encode_to_vec(),
            body_pb: prot_to_pb(body).encode_to_vec(),
        },
    }
}

fn prot_from_pb(p: ProtectionPb) -> Result<FsProtectionSpec, String> {
    match p.kind {
        0 => Ok(FsProtectionSpec::Replicate {
            n: p.n_or_k as u8,
            w: p.w_or_m as u8,
        }),
        1 => Ok(FsProtectionSpec::Ec {
            k: p.n_or_k as u8,
            m: p.w_or_m as u8,
            stripe_unit: p.stripe_unit,
        }),
        2 => {
            let tail = prot_from_pb(decode(&p.tail_pb)?)?;
            let body = prot_from_pb(decode(&p.body_pb)?)?;
            Ok(FsProtectionSpec::Compose {
                tail: Box::new(tail),
                body: Box::new(body),
            })
        }
        other => Err(format!("unknown FsProtectionSpec kind {other}")),
    }
}

fn write_mode_to_pb(m: WriteMode) -> WriteModePb {
    match m {
        WriteMode::RollingAppend {
            target_chunk_bytes,
        } => WriteModePb {
            kind: 0,
            bytes: target_chunk_bytes,
        },
        WriteMode::TailAppend { max_chunk_bytes } => WriteModePb {
            kind: 1,
            bytes: max_chunk_bytes,
        },
    }
}

fn write_mode_from_pb(p: WriteModePb) -> Result<WriteMode, String> {
    match p.kind {
        0 => Ok(WriteMode::RollingAppend {
            target_chunk_bytes: p.bytes,
        }),
        1 => Ok(WriteMode::TailAppend {
            max_chunk_bytes: p.bytes,
        }),
        other => Err(format!("unknown WriteMode kind {other}")),
    }
}

fn commit_mode_to_u32(m: AppendCommitMode) -> u32 {
    m.to_u32()
}

fn commit_mode_from_u32(v: u32) -> Result<AppendCommitMode, String> {
    AppendCommitMode::from_u32(v)
}

fn compression_to_u32(c: CompressionMode) -> u32 {
    match c {
        CompressionMode::None => 0,
        CompressionMode::Lz4 => 1,
        CompressionMode::Zstd => 2,
    }
}

fn compression_from_u32(v: u32) -> Result<CompressionMode, String> {
    match v {
        0 => Ok(CompressionMode::None),
        1 => Ok(CompressionMode::Lz4),
        2 => Ok(CompressionMode::Zstd),
        other => Err(format!("unknown CompressionMode {other}")),
    }
}

fn meta_to_pb(m: &InodeMeta) -> InodeMetaPb {
    InodeMetaPb {
        uid: m.uid,
        gid: m.gid,
        mode: m.mode as u32,
        size: m.size,
        ctime_ms: m.ctime_ms,
        mtime_ms: m.mtime_ms,
        xattrs: m
            .xattrs
            .iter()
            .map(|(k, v)| XattrPb {
                key: k.clone(),
                value: v.clone(),
            })
            .collect(),
    }
}

fn meta_from_pb(p: InodeMetaPb) -> InodeMeta {
    let mut xattrs = BTreeMap::new();
    for x in p.xattrs {
        xattrs.insert(x.key, x.value);
    }
    InodeMeta {
        uid: p.uid,
        gid: p.gid,
        mode: p.mode as u16,
        size: p.size,
        ctime_ms: p.ctime_ms,
        mtime_ms: p.mtime_ms,
        xattrs,
    }
}

fn settings_to_pb(s: &DirSettings) -> DirSettingsPb {
    DirSettingsPb {
        pool_id: s.pool_id,
        default_protection: s.default_protection.as_ref().map(prot_to_pb),
        default_write_mode: s.default_write_mode.map(write_mode_to_pb),
        commit_mode: s.commit_mode.map(commit_mode_to_u32),
        compression: s.compression.map(compression_to_u32),
        split_threshold: s.split_threshold,
        merge_threshold: s.merge_threshold,
    }
}

fn settings_from_pb(p: DirSettingsPb) -> Result<DirSettings, String> {
    Ok(DirSettings {
        pool_id: p.pool_id,
        default_protection: p.default_protection.map(prot_from_pb).transpose()?,
        default_write_mode: p.default_write_mode.map(write_mode_from_pb).transpose()?,
        commit_mode: p.commit_mode.map(commit_mode_from_u32).transpose()?,
        compression: p.compression.map(compression_from_u32).transpose()?,
        split_threshold: p.split_threshold,
        merge_threshold: p.merge_threshold,
    })
}

fn resolved_to_pb(s: &ResolvedDirSettings) -> ResolvedDirSettingsPb {
    ResolvedDirSettingsPb {
        pool_id: s.pool_id,
        default_protection: Some(prot_to_pb(&s.default_protection)),
        default_write_mode: s.default_write_mode.map(write_mode_to_pb),
        commit_mode: commit_mode_to_u32(s.commit_mode),
        compression: compression_to_u32(s.compression),
        split_threshold: s.split_threshold,
        merge_threshold: s.merge_threshold,
    }
}

fn resolved_from_pb(p: ResolvedDirSettingsPb) -> Result<ResolvedDirSettings, String> {
    Ok(ResolvedDirSettings {
        pool_id: p.pool_id,
        default_protection: prot_from_pb(
            p.default_protection
                .ok_or_else(|| "ResolvedDirSettings missing default_protection".to_string())?,
        )?,
        default_write_mode: p.default_write_mode.map(write_mode_from_pb).transpose()?,
        commit_mode: commit_mode_from_u32(p.commit_mode)?,
        compression: compression_from_u32(p.compression)?,
        split_threshold: p.split_threshold,
        merge_threshold: p.merge_threshold,
    })
}

fn extent_to_pb(e: &FileExtent) -> FileExtentPb {
    FileExtentPb {
        file_offset: e.file_offset,
        len: e.len,
        pool_id: e.pool_id,
        chunk_id: chunk_to_bytes(e.chunk_id),
        chunk_offset: e.chunk_offset,
        protection: Some(prot_to_pb(&e.protection)),
        sealed: e.sealed,
    }
}

fn extent_from_pb(p: FileExtentPb) -> Result<FileExtent, String> {
    Ok(FileExtent {
        file_offset: p.file_offset,
        len: p.len,
        pool_id: p.pool_id,
        chunk_id: chunk_from_bytes(&p.chunk_id)?,
        chunk_offset: p.chunk_offset,
        protection: prot_from_pb(
            p.protection
                .ok_or_else(|| "FileExtent missing protection".to_string())?,
        )?,
        sealed: p.sealed,
    })
}

fn dir_entry_to_pb(e: &DirEntry) -> DirEntryPb {
    match e {
        DirEntry::Inode(id) => DirEntryPb {
            kind: 0,
            inode_or_child_shard: *id,
            child_root_inode: 0,
        },
        DirEntry::Delegation {
            child_shard,
            child_root_inode,
        } => DirEntryPb {
            kind: 1,
            inode_or_child_shard: *child_shard,
            child_root_inode: *child_root_inode,
        },
    }
}

fn dir_entry_from_pb(p: DirEntryPb) -> Result<DirEntry, String> {
    match p.kind {
        0 => Ok(DirEntry::Inode(p.inode_or_child_shard)),
        1 => Ok(DirEntry::Delegation {
            child_shard: p.inode_or_child_shard,
            child_root_inode: p.child_root_inode,
        }),
        other => Err(format!("unknown DirEntry kind {other}")),
    }
}

fn inode_to_pb(i: &Inode) -> InodePb {
    InodePb {
        id: i.id,
        parent: i.parent,
        kind: i.kind.to_u32(),
        meta: Some(meta_to_pb(&i.meta)),
        settings: i.settings.as_ref().map(settings_to_pb),
        extents: i.extents.iter().map(extent_to_pb).collect(),
    }
}

fn inode_from_pb(p: InodePb) -> Result<Inode, String> {
    let kind = InodeKind::from_u32(p.kind)?;
    let meta = meta_from_pb(p.meta.ok_or_else(|| "Inode missing meta".to_string())?);
    let settings = p.settings.map(settings_from_pb).transpose()?;
    let extents = p
        .extents
        .into_iter()
        .map(extent_from_pb)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Inode {
        id: p.id,
        parent: p.parent,
        kind,
        meta,
        settings,
        extents,
    })
}

fn snap_to_pb(s: &SubtreeSnapshotWire) -> SubtreeSnapshotPb {
    SubtreeSnapshotPb {
        child_shard: s.child_shard,
        child_root_inode: s.child_root_inode,
        inodes: s.inodes.iter().map(inode_to_pb).collect(),
        dir_entries: s
            .dir_entries
            .iter()
            .map(|((parent, name), entry)| SubtreeDirEntryPb {
                parent: *parent,
                name: name.clone(),
                entry: Some(dir_entry_to_pb(entry)),
            })
            .collect(),
        chunks_to_gc: s.chunks_to_gc.iter().copied().map(chunk_to_bytes).collect(),
    }
}

fn snap_from_pb(p: SubtreeSnapshotPb) -> Result<SubtreeSnapshotWire, String> {
    let inodes = p
        .inodes
        .into_iter()
        .map(inode_from_pb)
        .collect::<Result<Vec<_>, _>>()?;
    let mut dir_entries = Vec::with_capacity(p.dir_entries.len());
    for d in p.dir_entries {
        let entry = dir_entry_from_pb(
            d.entry
                .ok_or_else(|| "SubtreeDirEntry missing entry".to_string())?,
        )?;
        dir_entries.push(((d.parent, d.name), entry));
    }
    let chunks_to_gc = p
        .chunks_to_gc
        .iter()
        .map(|b| chunk_from_bytes(b))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(SubtreeSnapshotWire {
        child_shard: p.child_shard,
        child_root_inode: p.child_root_inode,
        inodes,
        dir_entries,
        chunks_to_gc,
    })
}

// ---------------------------------------------------------------------------
// Per-op request / response messages
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
struct LookupReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    parent: u64,
    #[prost(string, tag = "3")]
    name: String,
}

#[derive(Clone, PartialEq, Message)]
struct LookupRespPb {
    #[prost(message, optional, tag = "1")]
    entry: Option<DirEntryPb>,
}

#[derive(Clone, PartialEq, Message)]
struct StatReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    inode: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ReaddirReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    dir: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ReaddirRespPb {
    #[prost(message, repeated, tag = "1")]
    entries: Vec<NamedDirEntryPb>,
}

#[derive(Clone, PartialEq, Message)]
struct MkdirReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    parent: u64,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(message, optional, tag = "4")]
    meta: Option<InodeMetaPb>,
    #[prost(message, optional, tag = "5")]
    settings: Option<DirSettingsPb>,
}

#[derive(Clone, PartialEq, Message)]
struct CreateReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    parent: u64,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(message, optional, tag = "4")]
    meta: Option<InodeMetaPb>,
    #[prost(uint64, tag = "5")]
    now_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct InodeIdRespPb {
    #[prost(uint64, tag = "1")]
    inode: u64,
}

#[derive(Clone, PartialEq, Message)]
struct NameReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    parent: u64,
    #[prost(string, tag = "3")]
    name: String,
}

#[derive(Clone, PartialEq, Message)]
struct ChunkListRespPb {
    #[prost(bytes = "vec", repeated, tag = "1")]
    chunks: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct RenameReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    old_parent: u64,
    #[prost(string, tag = "3")]
    old_name: String,
    #[prost(uint64, tag = "4")]
    new_parent: u64,
    #[prost(string, tag = "5")]
    new_name: String,
}

#[derive(Clone, PartialEq, Message)]
struct ExtentListRespPb {
    #[prost(message, repeated, tag = "1")]
    extents: Vec<FileExtentPb>,
}

#[derive(Clone, PartialEq, Message)]
struct SetPermsReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    inode: u64,
    #[prost(uint32, tag = "3")]
    uid: u32,
    #[prost(uint32, tag = "4")]
    gid: u32,
    #[prost(uint32, tag = "5")]
    mode: u32,
    #[prost(uint64, tag = "6")]
    mtime_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct SetDirSettingsReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    dir: u64,
    #[prost(message, optional, tag = "3")]
    settings: Option<DirSettingsPb>,
}

#[derive(Clone, PartialEq, Message)]
struct GetDirSettingsReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    dir: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CommitRollingReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    inode: u64,
    #[prost(message, optional, tag = "3")]
    extent: Option<FileExtentPb>,
    #[prost(uint64, tag = "4")]
    mtime_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CommitTailReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    inode: u64,
    #[prost(uint64, tag = "3")]
    new_size: u64,
    #[prost(uint64, tag = "4")]
    mtime_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct SealFileReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    inode: u64,
    #[prost(uint64, tag = "3")]
    mtime_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ReplaceExtentsReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    inode: u64,
    #[prost(uint64, tag = "3")]
    expected_extents_len: u64,
    #[prost(message, repeated, tag = "4")]
    new_extents: Vec<FileExtentPb>,
    #[prost(uint64, tag = "5")]
    now_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CheckpointReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CheckpointRespPb {
    #[prost(bytes = "vec", tag = "1")]
    chunk_id: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct SplitSubtreeReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    parent: u64,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(uint64, tag = "4")]
    child_shard_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct PrepareMergeReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    parent_shard_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CompleteMergeReqPb {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    parent: u64,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(message, optional, tag = "4")]
    snapshot: Option<SubtreeSnapshotPb>,
}

// ---------------------------------------------------------------------------
// Public API on LfsStatus / FsRequest / FsResponse
// ---------------------------------------------------------------------------

impl LfsStatus {
    pub fn to_proto(&self) -> Vec<u8> {
        LfsStatusPb {
            node_id: self.node_id,
            addr: self.addr.clone(),
            owned_shards: self.owned_shards.clone(),
            protocol_version: self.protocol_version,
        }
        .encode_to_vec()
    }

    pub fn from_proto(bytes: &[u8]) -> Result<Self, String> {
        let p: LfsStatusPb = decode(bytes)?;
        Ok(Self {
            node_id: p.node_id,
            addr: p.addr,
            owned_shards: p.owned_shards,
            protocol_version: if p.protocol_version == 0 {
                MORZE_PROTOCOL_VERSION
            } else {
                p.protocol_version
            },
        })
    }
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
        }
    }

    pub fn to_proto(&self) -> Vec<u8> {
        match self {
            FsRequest::Lookup {
                shard_id,
                parent,
                name,
            } => LookupReqPb {
                shard_id: *shard_id,
                parent: *parent,
                name: name.clone(),
            }
            .encode_to_vec(),
            FsRequest::Stat { shard_id, inode } => StatReqPb {
                shard_id: *shard_id,
                inode: *inode,
            }
            .encode_to_vec(),
            FsRequest::Readdir { shard_id, dir } => ReaddirReqPb {
                shard_id: *shard_id,
                dir: *dir,
            }
            .encode_to_vec(),
            FsRequest::Mkdir {
                shard_id,
                parent,
                name,
                meta,
                settings,
            } => MkdirReqPb {
                shard_id: *shard_id,
                parent: *parent,
                name: name.clone(),
                meta: Some(meta_to_pb(meta)),
                settings: settings.as_ref().map(settings_to_pb),
            }
            .encode_to_vec(),
            FsRequest::Create {
                shard_id,
                parent,
                name,
                meta,
                now_ms,
            } => CreateReqPb {
                shard_id: *shard_id,
                parent: *parent,
                name: name.clone(),
                meta: Some(meta_to_pb(meta)),
                now_ms: *now_ms,
            }
            .encode_to_vec(),
            FsRequest::Unlink {
                shard_id,
                parent,
                name,
            }
            | FsRequest::Rmdir {
                shard_id,
                parent,
                name,
            } => NameReqPb {
                shard_id: *shard_id,
                parent: *parent,
                name: name.clone(),
            }
            .encode_to_vec(),
            FsRequest::Rename {
                shard_id,
                old_parent,
                old_name,
                new_parent,
                new_name,
            } => RenameReqPb {
                shard_id: *shard_id,
                old_parent: *old_parent,
                old_name: old_name.clone(),
                new_parent: *new_parent,
                new_name: new_name.clone(),
            }
            .encode_to_vec(),
            FsRequest::SetPerms {
                shard_id,
                inode,
                uid,
                gid,
                mode,
                mtime_ms,
            } => SetPermsReqPb {
                shard_id: *shard_id,
                inode: *inode,
                uid: *uid,
                gid: *gid,
                mode: *mode,
                mtime_ms: *mtime_ms,
            }
            .encode_to_vec(),
            FsRequest::SetDirSettings {
                shard_id,
                dir,
                settings,
            } => SetDirSettingsReqPb {
                shard_id: *shard_id,
                dir: *dir,
                settings: Some(settings_to_pb(settings)),
            }
            .encode_to_vec(),
            FsRequest::GetDirSettings { shard_id, dir } => GetDirSettingsReqPb {
                shard_id: *shard_id,
                dir: *dir,
            }
            .encode_to_vec(),
            FsRequest::CommitRollingAppend {
                shard_id,
                inode,
                extent,
                mtime_ms,
            } => CommitRollingReqPb {
                shard_id: *shard_id,
                inode: *inode,
                extent: Some(extent_to_pb(extent)),
                mtime_ms: *mtime_ms,
            }
            .encode_to_vec(),
            FsRequest::CommitTailAppend {
                shard_id,
                inode,
                new_size,
                mtime_ms,
            } => CommitTailReqPb {
                shard_id: *shard_id,
                inode: *inode,
                new_size: *new_size,
                mtime_ms: *mtime_ms,
            }
            .encode_to_vec(),
            FsRequest::SealFile {
                shard_id,
                inode,
                mtime_ms,
            } => SealFileReqPb {
                shard_id: *shard_id,
                inode: *inode,
                mtime_ms: *mtime_ms,
            }
            .encode_to_vec(),
            FsRequest::ReplaceExtents {
                shard_id,
                inode,
                expected_extents_len,
                new_extents,
                now_ms,
            } => ReplaceExtentsReqPb {
                shard_id: *shard_id,
                inode: *inode,
                expected_extents_len: *expected_extents_len as u64,
                new_extents: new_extents.iter().map(extent_to_pb).collect(),
                now_ms: *now_ms,
            }
            .encode_to_vec(),
            FsRequest::Checkpoint { shard_id } => CheckpointReqPb {
                shard_id: *shard_id,
            }
            .encode_to_vec(),
            FsRequest::SplitSubtree {
                shard_id,
                parent,
                name,
                child_shard_id,
            } => SplitSubtreeReqPb {
                shard_id: *shard_id,
                parent: *parent,
                name: name.clone(),
                child_shard_id: *child_shard_id,
            }
            .encode_to_vec(),
            FsRequest::PrepareMerge {
                shard_id,
                parent_shard_id,
            } => PrepareMergeReqPb {
                shard_id: *shard_id,
                parent_shard_id: *parent_shard_id,
            }
            .encode_to_vec(),
            FsRequest::CompleteMerge {
                shard_id,
                parent,
                name,
                snapshot,
            } => CompleteMergeReqPb {
                shard_id: *shard_id,
                parent: *parent,
                name: name.clone(),
                snapshot: Some(snap_to_pb(snapshot)),
            }
            .encode_to_vec(),
        }
    }

    pub fn from_proto(op: u8, bytes: &[u8]) -> Result<Self, String> {
        match op {
            OP_LFS_LOOKUP => {
                let p: LookupReqPb = decode(bytes)?;
                Ok(FsRequest::Lookup {
                    shard_id: p.shard_id,
                    parent: p.parent,
                    name: p.name,
                })
            }
            OP_LFS_STAT => {
                let p: StatReqPb = decode(bytes)?;
                Ok(FsRequest::Stat {
                    shard_id: p.shard_id,
                    inode: p.inode,
                })
            }
            OP_LFS_READDIR => {
                let p: ReaddirReqPb = decode(bytes)?;
                Ok(FsRequest::Readdir {
                    shard_id: p.shard_id,
                    dir: p.dir,
                })
            }
            OP_LFS_MKDIR => {
                let p: MkdirReqPb = decode(bytes)?;
                Ok(FsRequest::Mkdir {
                    shard_id: p.shard_id,
                    parent: p.parent,
                    name: p.name,
                    meta: meta_from_pb(p.meta.ok_or_else(|| "Mkdir missing meta".to_string())?),
                    settings: p.settings.map(settings_from_pb).transpose()?,
                })
            }
            OP_LFS_CREATE => {
                let p: CreateReqPb = decode(bytes)?;
                Ok(FsRequest::Create {
                    shard_id: p.shard_id,
                    parent: p.parent,
                    name: p.name,
                    meta: meta_from_pb(p.meta.ok_or_else(|| "Create missing meta".to_string())?),
                    now_ms: p.now_ms,
                })
            }
            OP_LFS_UNLINK => {
                let p: NameReqPb = decode(bytes)?;
                Ok(FsRequest::Unlink {
                    shard_id: p.shard_id,
                    parent: p.parent,
                    name: p.name,
                })
            }
            OP_LFS_RMDIR => {
                let p: NameReqPb = decode(bytes)?;
                Ok(FsRequest::Rmdir {
                    shard_id: p.shard_id,
                    parent: p.parent,
                    name: p.name,
                })
            }
            OP_LFS_RENAME => {
                let p: RenameReqPb = decode(bytes)?;
                Ok(FsRequest::Rename {
                    shard_id: p.shard_id,
                    old_parent: p.old_parent,
                    old_name: p.old_name,
                    new_parent: p.new_parent,
                    new_name: p.new_name,
                })
            }
            OP_LFS_SET_PERMS => {
                let p: SetPermsReqPb = decode(bytes)?;
                Ok(FsRequest::SetPerms {
                    shard_id: p.shard_id,
                    inode: p.inode,
                    uid: p.uid,
                    gid: p.gid,
                    mode: p.mode,
                    mtime_ms: p.mtime_ms,
                })
            }
            OP_LFS_SET_DIR_SETTINGS => {
                let p: SetDirSettingsReqPb = decode(bytes)?;
                Ok(FsRequest::SetDirSettings {
                    shard_id: p.shard_id,
                    dir: p.dir,
                    settings: settings_from_pb(
                        p.settings
                            .ok_or_else(|| "SetDirSettings missing settings".to_string())?,
                    )?,
                })
            }
            OP_LFS_GET_DIR_SETTINGS => {
                let p: GetDirSettingsReqPb = decode(bytes)?;
                Ok(FsRequest::GetDirSettings {
                    shard_id: p.shard_id,
                    dir: p.dir,
                })
            }
            OP_LFS_COMMIT_ROLLING_APPEND => {
                let p: CommitRollingReqPb = decode(bytes)?;
                Ok(FsRequest::CommitRollingAppend {
                    shard_id: p.shard_id,
                    inode: p.inode,
                    extent: extent_from_pb(
                        p.extent
                            .ok_or_else(|| "CommitRollingAppend missing extent".to_string())?,
                    )?,
                    mtime_ms: p.mtime_ms,
                })
            }
            OP_LFS_COMMIT_TAIL_APPEND => {
                let p: CommitTailReqPb = decode(bytes)?;
                Ok(FsRequest::CommitTailAppend {
                    shard_id: p.shard_id,
                    inode: p.inode,
                    new_size: p.new_size,
                    mtime_ms: p.mtime_ms,
                })
            }
            OP_LFS_SEAL_FILE => {
                let p: SealFileReqPb = decode(bytes)?;
                Ok(FsRequest::SealFile {
                    shard_id: p.shard_id,
                    inode: p.inode,
                    mtime_ms: p.mtime_ms,
                })
            }
            OP_LFS_REPLACE_EXTENTS => {
                let p: ReplaceExtentsReqPb = decode(bytes)?;
                let new_extents = p
                    .new_extents
                    .into_iter()
                    .map(extent_from_pb)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(FsRequest::ReplaceExtents {
                    shard_id: p.shard_id,
                    inode: p.inode,
                    expected_extents_len: p.expected_extents_len as usize,
                    new_extents,
                    now_ms: p.now_ms,
                })
            }
            OP_LFS_CHECKPOINT => {
                let p: CheckpointReqPb = decode(bytes)?;
                Ok(FsRequest::Checkpoint {
                    shard_id: p.shard_id,
                })
            }
            OP_LFS_SPLIT_SUBTREE => {
                let p: SplitSubtreeReqPb = decode(bytes)?;
                Ok(FsRequest::SplitSubtree {
                    shard_id: p.shard_id,
                    parent: p.parent,
                    name: p.name,
                    child_shard_id: p.child_shard_id,
                })
            }
            OP_LFS_PREPARE_MERGE => {
                let p: PrepareMergeReqPb = decode(bytes)?;
                Ok(FsRequest::PrepareMerge {
                    shard_id: p.shard_id,
                    parent_shard_id: p.parent_shard_id,
                })
            }
            OP_LFS_COMPLETE_MERGE => {
                let p: CompleteMergeReqPb = decode(bytes)?;
                Ok(FsRequest::CompleteMerge {
                    shard_id: p.shard_id,
                    parent: p.parent,
                    name: p.name,
                    snapshot: snap_from_pb(
                        p.snapshot
                            .ok_or_else(|| "CompleteMerge missing snapshot".to_string())?,
                    )?,
                })
            }
            other => Err(format!("unknown lfs opcode {other:#x}")),
        }
    }
}

impl FsResponse {
    pub fn to_proto(&self) -> Vec<u8> {
        match self {
            FsResponse::Lookup(entry) => LookupRespPb {
                entry: entry.as_ref().map(dir_entry_to_pb),
            }
            .encode_to_vec(),
            FsResponse::Stat(ino) => inode_to_pb(ino).encode_to_vec(),
            FsResponse::Readdir(entries) => ReaddirRespPb {
                entries: entries
                    .iter()
                    .map(|(n, e)| NamedDirEntryPb {
                        name: n.clone(),
                        entry: Some(dir_entry_to_pb(e)),
                    })
                    .collect(),
            }
            .encode_to_vec(),
            FsResponse::Mkdir(id) | FsResponse::Create(id) => {
                InodeIdRespPb { inode: *id }.encode_to_vec()
            }
            FsResponse::Unlink(chunks) => ChunkListRespPb {
                chunks: chunks.iter().copied().map(chunk_to_bytes).collect(),
            }
            .encode_to_vec(),
            FsResponse::Rename(extents) | FsResponse::ReplaceExtents(extents) => ExtentListRespPb {
                extents: extents.iter().map(extent_to_pb).collect(),
            }
            .encode_to_vec(),
            FsResponse::GetDirSettings(s) => resolved_to_pb(s).encode_to_vec(),
            FsResponse::Checkpoint(cid) => CheckpointRespPb {
                chunk_id: chunk_to_bytes(*cid),
            }
            .encode_to_vec(),
            FsResponse::PrepareMerge(s) => snap_to_pb(s).encode_to_vec(),
            FsResponse::Rmdir
            | FsResponse::SetPerms
            | FsResponse::SetDirSettings
            | FsResponse::CommitRollingAppend
            | FsResponse::CommitTailAppend
            | FsResponse::SealFile
            | FsResponse::SplitSubtree
            | FsResponse::CompleteMerge => Vec::new(),
        }
    }

    pub fn from_proto(op: u8, bytes: &[u8]) -> Result<Self, String> {
        match op {
            OP_LFS_LOOKUP => {
                let p: LookupRespPb = decode(bytes)?;
                Ok(FsResponse::Lookup(
                    p.entry.map(dir_entry_from_pb).transpose()?,
                ))
            }
            OP_LFS_STAT => Ok(FsResponse::Stat(inode_from_pb(decode(bytes)?)?)),
            OP_LFS_READDIR => {
                let p: ReaddirRespPb = decode(bytes)?;
                let mut out = Vec::with_capacity(p.entries.len());
                for item in p.entries {
                    let entry = dir_entry_from_pb(
                        item.entry
                            .ok_or_else(|| "NamedDirEntry missing entry".to_string())?,
                    )?;
                    out.push((item.name, entry));
                }
                Ok(FsResponse::Readdir(out))
            }
            OP_LFS_MKDIR => Ok(FsResponse::Mkdir(decode::<InodeIdRespPb>(bytes)?.inode)),
            OP_LFS_CREATE => Ok(FsResponse::Create(decode::<InodeIdRespPb>(bytes)?.inode)),
            OP_LFS_UNLINK => {
                let p: ChunkListRespPb = decode(bytes)?;
                let chunks = p
                    .chunks
                    .iter()
                    .map(|b| chunk_from_bytes(b))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(FsResponse::Unlink(chunks))
            }
            OP_LFS_RMDIR => Ok(FsResponse::Rmdir),
            OP_LFS_RENAME => {
                let p: ExtentListRespPb = decode(bytes)?;
                let extents = p
                    .extents
                    .into_iter()
                    .map(extent_from_pb)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(FsResponse::Rename(extents))
            }
            OP_LFS_SET_PERMS => Ok(FsResponse::SetPerms),
            OP_LFS_SET_DIR_SETTINGS => Ok(FsResponse::SetDirSettings),
            OP_LFS_GET_DIR_SETTINGS => Ok(FsResponse::GetDirSettings(resolved_from_pb(decode(
                bytes,
            )?)?)),
            OP_LFS_COMMIT_ROLLING_APPEND => Ok(FsResponse::CommitRollingAppend),
            OP_LFS_COMMIT_TAIL_APPEND => Ok(FsResponse::CommitTailAppend),
            OP_LFS_SEAL_FILE => Ok(FsResponse::SealFile),
            OP_LFS_REPLACE_EXTENTS => {
                let p: ExtentListRespPb = decode(bytes)?;
                let extents = p
                    .extents
                    .into_iter()
                    .map(extent_from_pb)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(FsResponse::ReplaceExtents(extents))
            }
            OP_LFS_CHECKPOINT => {
                let p: CheckpointRespPb = decode(bytes)?;
                Ok(FsResponse::Checkpoint(chunk_from_bytes(&p.chunk_id)?))
            }
            OP_LFS_SPLIT_SUBTREE => Ok(FsResponse::SplitSubtree),
            OP_LFS_PREPARE_MERGE => Ok(FsResponse::PrepareMerge(snap_from_pb(decode(bytes)?)?)),
            OP_LFS_COMPLETE_MERGE => Ok(FsResponse::CompleteMerge),
            other => Err(format!("unknown lfs opcode {other:#x}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta() -> InodeMeta {
        let mut m = InodeMeta::new(1000, 1000, 0o644, 42);
        m.size = 1234;
        m.xattrs.insert("user.tag".to_string(), b"val".to_vec());
        m
    }

    fn sample_extent() -> FileExtent {
        FileExtent {
            file_offset: 0,
            len: 4096,
            pool_id: 1,
            chunk_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
            chunk_offset: 16,
            protection: FsProtectionSpec::Compose {
                tail: Box::new(FsProtectionSpec::Replicate { n: 3, w: 2 }),
                body: Box::new(FsProtectionSpec::Ec {
                    k: 4,
                    m: 2,
                    stripe_unit: 65536,
                }),
            },
            sealed: true,
        }
    }

    #[test]
    fn status_proto_roundtrip() {
        let st = LfsStatus {
            node_id: 7,
            addr: "127.0.0.1:9999".to_string(),
            owned_shards: vec![0, 3, 9],
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        assert_eq!(LfsStatus::from_proto(&st.to_proto()).unwrap(), st);
    }

    #[test]
    fn check_protocol_version() {
        let st = LfsStatus {
            node_id: 1,
            addr: "127.0.0.1:9999".to_string(),
            owned_shards: vec![0],
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        let dec = LfsStatus::from_proto(&st.to_proto()).unwrap();
        assert_eq!(dec.protocol_version, MORZE_PROTOCOL_VERSION);

        // Old payload without tag 4 defaults to MORZE_PROTOCOL_VERSION.
        let legacy = LfsStatusPb {
            node_id: 2,
            addr: "127.0.0.1:9998".to_string(),
            owned_shards: vec![],
            protocol_version: 0,
        };
        let dec_legacy = LfsStatus::from_proto(&legacy.encode_to_vec()).unwrap();
        assert_eq!(dec_legacy.protocol_version, MORZE_PROTOCOL_VERSION);

        // Explicit non-default version is preserved verbatim.
        let future = LfsStatus {
            protocol_version: 42,
            ..st
        };
        let dec_future = LfsStatus::from_proto(&future.to_proto()).unwrap();
        assert_eq!(dec_future.protocol_version, 42);
    }

    #[test]
    fn request_and_response_proto_roundtrip() {
        let meta = sample_meta();
        let ext = sample_extent();
        let settings = DirSettings {
            pool_id: Some(2),
            default_protection: Some(ext.protection.clone()),
            default_write_mode: Some(WriteMode::TailAppend {
                max_chunk_bytes: 1 << 20,
            }),
            commit_mode: Some(AppendCommitMode::OnSealOrRollover),
            compression: Some(CompressionMode::Zstd),
            split_threshold: Some(10_000),
            merge_threshold: Some(100),
        };
        let reqs = vec![
            FsRequest::Lookup {
                shard_id: 1,
                parent: 2,
                name: "a".into(),
            },
            FsRequest::Stat {
                shard_id: 1,
                inode: 3,
            },
            FsRequest::Readdir {
                shard_id: 1,
                dir: 2,
            },
            FsRequest::Mkdir {
                shard_id: 1,
                parent: 2,
                name: "d".into(),
                meta: meta.clone(),
                settings: Some(settings.clone()),
            },
            FsRequest::Create {
                shard_id: 1,
                parent: 2,
                name: "f".into(),
                meta: meta.clone(),
                now_ms: 99,
            },
            FsRequest::Unlink {
                shard_id: 1,
                parent: 2,
                name: "f".into(),
            },
            FsRequest::Rmdir {
                shard_id: 1,
                parent: 2,
                name: "d".into(),
            },
            FsRequest::Rename {
                shard_id: 1,
                old_parent: 2,
                old_name: "a".into(),
                new_parent: 3,
                new_name: "b".into(),
            },
            FsRequest::SetPerms {
                shard_id: 1,
                inode: 5,
                uid: 1,
                gid: 2,
                mode: 0o755,
                mtime_ms: 77,
            },
            FsRequest::SetDirSettings {
                shard_id: 1,
                dir: 2,
                settings: settings.clone(),
            },
            FsRequest::GetDirSettings {
                shard_id: 1,
                dir: 2,
            },
            FsRequest::CommitRollingAppend {
                shard_id: 1,
                inode: 5,
                extent: ext.clone(),
                mtime_ms: 88,
            },
            FsRequest::CommitTailAppend {
                shard_id: 1,
                inode: 5,
                new_size: 8192,
                mtime_ms: 88,
            },
            FsRequest::SealFile {
                shard_id: 1,
                inode: 5,
                mtime_ms: 88,
            },
            FsRequest::ReplaceExtents {
                shard_id: 1,
                inode: 5,
                expected_extents_len: 1,
                new_extents: vec![ext.clone()],
                now_ms: 88,
            },
            FsRequest::Checkpoint { shard_id: 1 },
            FsRequest::SplitSubtree {
                shard_id: 1,
                parent: 2,
                name: "sub".into(),
                child_shard_id: 9,
            },
            FsRequest::PrepareMerge {
                shard_id: 9,
                parent_shard_id: 1,
            },
            FsRequest::CompleteMerge {
                shard_id: 1,
                parent: 2,
                name: "sub".into(),
                snapshot: SubtreeSnapshotWire {
                    child_shard: 9,
                    child_root_inode: 100,
                    inodes: vec![Inode::new_dir(100, None, meta.clone(), Some(settings))],
                    dir_entries: vec![((100, "x".into()), DirEntry::Inode(101))],
                    chunks_to_gc: vec![ext.chunk_id],
                },
            },
        ];
        for req in reqs {
            let op = req.op();
            let bytes = req.to_proto();
            let dec = FsRequest::from_proto(op, &bytes).unwrap();
            assert_eq!(dec.op(), op);
            assert_eq!(dec.to_proto(), bytes);
        }

        let resps = vec![
            (OP_LFS_LOOKUP, FsResponse::Lookup(Some(DirEntry::Inode(9)))),
            (
                OP_LFS_STAT,
                FsResponse::Stat(Inode::new_file(5, 2, meta, None)),
            ),
            (
                OP_LFS_READDIR,
                FsResponse::Readdir(vec![("f".into(), DirEntry::Inode(5))]),
            ),
            (OP_LFS_MKDIR, FsResponse::Mkdir(5)),
            (OP_LFS_CREATE, FsResponse::Create(6)),
            (OP_LFS_UNLINK, FsResponse::Unlink(vec![ext.chunk_id])),
            (OP_LFS_RMDIR, FsResponse::Rmdir),
            (OP_LFS_RENAME, FsResponse::Rename(vec![ext.clone()])),
            (OP_LFS_SET_PERMS, FsResponse::SetPerms),
            (OP_LFS_SET_DIR_SETTINGS, FsResponse::SetDirSettings),
            (
                OP_LFS_GET_DIR_SETTINGS,
                FsResponse::GetDirSettings(ResolvedDirSettings::default()),
            ),
            (
                OP_LFS_COMMIT_ROLLING_APPEND,
                FsResponse::CommitRollingAppend,
            ),
            (OP_LFS_COMMIT_TAIL_APPEND, FsResponse::CommitTailAppend),
            (OP_LFS_SEAL_FILE, FsResponse::SealFile),
            (
                OP_LFS_REPLACE_EXTENTS,
                FsResponse::ReplaceExtents(vec![ext.clone()]),
            ),
            (OP_LFS_CHECKPOINT, FsResponse::Checkpoint(ext.chunk_id)),
            (OP_LFS_SPLIT_SUBTREE, FsResponse::SplitSubtree),
            (
                OP_LFS_PREPARE_MERGE,
                FsResponse::PrepareMerge(SubtreeSnapshotWire {
                    child_shard: 9,
                    child_root_inode: 100,
                    inodes: Vec::new(),
                    dir_entries: Vec::new(),
                    chunks_to_gc: vec![ext.chunk_id],
                }),
            ),
            (OP_LFS_COMPLETE_MERGE, FsResponse::CompleteMerge),
        ];
        for (op, resp) in resps {
            let bytes = resp.to_proto();
            let dec = FsResponse::from_proto(op, &bytes).unwrap();
            assert_eq!(dec.to_proto(), bytes);
        }
    }
}
