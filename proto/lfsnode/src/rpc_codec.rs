//! Unpacked Cap'n Proto wire codecs for `lfsnode` per-op RPCs.
//!
//! Uses `capnp::serialize::write_message_to_words` and zero-copy
//! `capnp::serialize::read_message_from_flat_slice` for low-latency RPC framing.

use std::collections::BTreeMap;

use capnp::message::{Builder, HeapAllocator, ReaderOptions};
use capnp::serialize;
use cnode::ChunkId;

use crate::lfs_rpc_capnp as cp;
use crate::model::{
    AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsProtectionSpec,
    Inode, InodeKind, InodeMeta, ResolvedDirSettings, WriteMode,
};
use crate::wire::{
    FsRequest, FsResponse, LfsStatus, SubtreeSnapshotWire, MORZE_PROTOCOL_VERSION,
    OP_LFS_CHECKPOINT, OP_LFS_COMMIT_ROLLING_APPEND, OP_LFS_COMMIT_TAIL_APPEND,
    OP_LFS_COMPLETE_MERGE, OP_LFS_CREATE, OP_LFS_GET_DIR_SETTINGS, OP_LFS_LOOKUP, OP_LFS_MKDIR,
    OP_LFS_PREPARE_MERGE, OP_LFS_READDIR, OP_LFS_RENAME, OP_LFS_REPLACE_EXTENTS, OP_LFS_RMDIR,
    OP_LFS_SEAL_FILE, OP_LFS_SET_DIR_SETTINGS, OP_LFS_SET_PERMS, OP_LFS_SPLIT_SUBTREE,
    OP_LFS_STAT, OP_LFS_UNLINK,
};

pub const DEFAULT_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(256 * 1024),
    nesting_limit: 64,
};

const MAX_LIST_LEN: usize = 65_536;

fn checked_reserve<T>(vec: &mut Vec<T>, len: u32, field: &str) -> Result<(), String> {
    let n = len as usize;
    if n > MAX_LIST_LEN {
        return Err(format!("{field} length {n} exceeds max {MAX_LIST_LEN}"));
    }
    vec.reserve(n);
    Ok(())
}

fn encode_unpacked(msg: &Builder<HeapAllocator>) -> Vec<u8> {
    serialize::write_message_to_words(msg)
}

fn read_unpacked<'a>(
    mut bytes: &'a [u8],
) -> Result<capnp::message::Reader<capnp::serialize::BufferSegments<&'a [u8]>>, String> {
    serialize::read_message_from_flat_slice(&mut bytes, DEFAULT_READER_OPTIONS)
        .map_err(|e| format!("capnp decode: {e}"))
}

fn read_chunk_id(bytes: &[u8]) -> Result<ChunkId, String> {
    let arr: [u8; 16] = bytes
        .try_into()
        .map_err(|_| format!("ChunkId must be 16 bytes, got {}", bytes.len()))?;
    Ok(u128::from_le_bytes(arr))
}

fn write_protection(p: &FsProtectionSpec, b: cp::fs_protection_spec::Builder<'_>) {
    match p {
        FsProtectionSpec::Replicate { n, w } => {
            let mut r = b.init_replicate();
            r.set_n(*n);
            r.set_w(*w);
        }
        FsProtectionSpec::Ec { k, m, stripe_unit } => {
            let mut e = b.init_ec();
            e.set_k(*k);
            e.set_m(*m);
            e.set_stripe_unit(*stripe_unit);
        }
        FsProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => {
            let mut u = b.init_uniform_lrc();
            u.set_k(*k);
            u.set_l(*l);
            u.set_g(*g);
            u.set_stripe_unit(*stripe_unit);
        }
        FsProtectionSpec::Compose { tail, body } => {
            let mut c = b.init_compose();
            write_protection(tail, c.reborrow().init_tail());
            write_protection(body, c.reborrow().init_body());
        }
    }
}

fn read_protection(r: cp::fs_protection_spec::Reader<'_>) -> Result<FsProtectionSpec, String> {
    match r.which().map_err(|e| e.to_string())? {
        cp::fs_protection_spec::Replicate(rep) => {
            let rep = rep.map_err(|e| e.to_string())?;
            Ok(FsProtectionSpec::Replicate {
                n: rep.get_n(),
                w: rep.get_w(),
            })
        }
        cp::fs_protection_spec::Ec(ec) => {
            let ec = ec.map_err(|e| e.to_string())?;
            Ok(FsProtectionSpec::Ec {
                k: ec.get_k(),
                m: ec.get_m(),
                stripe_unit: ec.get_stripe_unit(),
            })
        }
        cp::fs_protection_spec::UniformLrc(u) => {
            let u = u.map_err(|e| e.to_string())?;
            Ok(FsProtectionSpec::UniformLrc {
                k: u.get_k(),
                l: u.get_l(),
                g: u.get_g(),
                stripe_unit: u.get_stripe_unit(),
            })
        }
        cp::fs_protection_spec::Compose(comp) => {
            let comp = comp.map_err(|e| e.to_string())?;
            Ok(FsProtectionSpec::Compose {
                tail: Box::new(read_protection(comp.get_tail().map_err(|e| e.to_string())?)?),
                body: Box::new(read_protection(comp.get_body().map_err(|e| e.to_string())?)?),
            })
        }
    }
}

fn write_mode_to_capnp(wm: WriteMode, mut b: cp::write_mode::Builder<'_>) {
    match wm {
        WriteMode::RollingAppend { target_chunk_bytes } => {
            b.set_rolling_append(target_chunk_bytes);
        }
        WriteMode::TailAppend { max_chunk_bytes } => {
            b.set_tail_append(max_chunk_bytes);
        }
    }
}

fn write_mode_from_capnp(r: cp::write_mode::Reader<'_>) -> Result<WriteMode, String> {
    match r.which().map_err(|e| e.to_string())? {
        cp::write_mode::RollingAppend(v) => Ok(WriteMode::RollingAppend {
            target_chunk_bytes: v,
        }),
        cp::write_mode::TailAppend(v) => Ok(WriteMode::TailAppend { max_chunk_bytes: v }),
    }
}

fn commit_mode_to_capnp(cm: AppendCommitMode) -> cp::AppendCommitMode {
    match cm {
        AppendCommitMode::PerFlush => cp::AppendCommitMode::PerFlush,
        AppendCommitMode::OnSealOrRollover => cp::AppendCommitMode::OnSealOrRollover,
    }
}

fn commit_mode_from_capnp(cm: cp::AppendCommitMode) -> AppendCommitMode {
    match cm {
        cp::AppendCommitMode::PerFlush => AppendCommitMode::PerFlush,
        cp::AppendCommitMode::OnSealOrRollover => AppendCommitMode::OnSealOrRollover,
    }
}

fn compression_to_capnp(c: CompressionMode) -> cp::CompressionMode {
    match c {
        CompressionMode::None => cp::CompressionMode::None,
        CompressionMode::Lz4 => cp::CompressionMode::Lz4,
        CompressionMode::Zstd => cp::CompressionMode::Zstd,
    }
}

fn compression_from_capnp(c: cp::CompressionMode) -> CompressionMode {
    match c {
        cp::CompressionMode::None => CompressionMode::None,
        cp::CompressionMode::Lz4 => CompressionMode::Lz4,
        cp::CompressionMode::Zstd => CompressionMode::Zstd,
    }
}

fn write_dir_settings(s: &DirSettings, mut b: cp::dir_settings::Builder<'_>) {
    if let Some(pool_id) = s.pool_id {
        b.set_has_pool_id(true);
        b.set_pool_id(pool_id);
    }
    if let Some(ref prot) = s.default_protection {
        write_protection(prot, b.reborrow().init_default_protection());
    }
    if let Some(wm) = s.default_write_mode {
        write_mode_to_capnp(wm, b.reborrow().init_default_write_mode());
    }
    if let Some(cm) = s.commit_mode {
        b.set_has_commit_mode(true);
        b.set_commit_mode(commit_mode_to_capnp(cm));
    }
    if let Some(comp) = s.compression {
        b.set_has_compression(true);
        b.set_compression(compression_to_capnp(comp));
    }
    if let Some(split) = s.split_threshold {
        b.set_has_split_threshold(true);
        b.set_split_threshold(split);
    }
    if let Some(merge) = s.merge_threshold {
        b.set_has_merge_threshold(true);
        b.set_merge_threshold(merge);
    }
}

fn read_dir_settings(r: cp::dir_settings::Reader<'_>) -> Result<DirSettings, String> {
    let pool_id = if r.get_has_pool_id() {
        Some(r.get_pool_id())
    } else {
        None
    };
    let default_protection = if r.has_default_protection() {
        Some(read_protection(
            r.get_default_protection().map_err(|e| e.to_string())?,
        )?)
    } else {
        None
    };
    let default_write_mode = if r.has_default_write_mode() {
        Some(write_mode_from_capnp(
            r.get_default_write_mode().map_err(|e| e.to_string())?,
        )?)
    } else {
        None
    };
    let commit_mode = if r.get_has_commit_mode() {
        Some(commit_mode_from_capnp(
            r.get_commit_mode().map_err(|e| e.to_string())?,
        ))
    } else {
        None
    };
    let compression = if r.get_has_compression() {
        Some(compression_from_capnp(
            r.get_compression().map_err(|e| e.to_string())?,
        ))
    } else {
        None
    };
    let split_threshold = if r.get_has_split_threshold() {
        Some(r.get_split_threshold())
    } else {
        None
    };
    let merge_threshold = if r.get_has_merge_threshold() {
        Some(r.get_merge_threshold())
    } else {
        None
    };
    Ok(DirSettings {
        pool_id,
        default_protection,
        default_write_mode,
        commit_mode,
        compression,
        split_threshold,
        merge_threshold,
    })
}

fn write_resolved_settings(s: &ResolvedDirSettings, mut b: cp::resolved_dir_settings::Builder<'_>) {
    if let Some(pool_id) = s.pool_id {
        b.set_has_pool_id(true);
        b.set_pool_id(pool_id);
    }
    write_protection(&s.default_protection, b.reborrow().init_default_protection());
    if let Some(wm) = s.default_write_mode {
        write_mode_to_capnp(wm, b.reborrow().init_default_write_mode());
    }
    b.set_commit_mode(commit_mode_to_capnp(s.commit_mode));
    b.set_compression(compression_to_capnp(s.compression));
    if let Some(split) = s.split_threshold {
        b.set_has_split_threshold(true);
        b.set_split_threshold(split);
    }
    if let Some(merge) = s.merge_threshold {
        b.set_has_merge_threshold(true);
        b.set_merge_threshold(merge);
    }
}

fn read_resolved_settings(
    r: cp::resolved_dir_settings::Reader<'_>,
) -> Result<ResolvedDirSettings, String> {
    let pool_id = if r.get_has_pool_id() {
        Some(r.get_pool_id())
    } else {
        None
    };
    if !r.has_default_protection() {
        return Err("ResolvedDirSettings missing default_protection".to_string());
    }
    let default_protection =
        read_protection(r.get_default_protection().map_err(|e| e.to_string())?)?;
    let default_write_mode = if r.has_default_write_mode() {
        Some(write_mode_from_capnp(
            r.get_default_write_mode().map_err(|e| e.to_string())?,
        )?)
    } else {
        None
    };
    let commit_mode = commit_mode_from_capnp(r.get_commit_mode().map_err(|e| e.to_string())?);
    let compression = compression_from_capnp(r.get_compression().map_err(|e| e.to_string())?);
    let split_threshold = if r.get_has_split_threshold() {
        Some(r.get_split_threshold())
    } else {
        None
    };
    let merge_threshold = if r.get_has_merge_threshold() {
        Some(r.get_merge_threshold())
    } else {
        None
    };
    Ok(ResolvedDirSettings {
        pool_id,
        default_protection,
        default_write_mode,
        commit_mode,
        compression,
        split_threshold,
        merge_threshold,
    })
}

fn write_inode_meta(m: &InodeMeta, mut b: cp::inode_meta::Builder<'_>) {
    b.set_uid(m.uid);
    b.set_gid(m.gid);
    b.set_mode(m.mode);
    b.set_size(m.size);
    b.set_ctime_ms(m.ctime_ms);
    b.set_mtime_ms(m.mtime_ms);
    if !m.xattrs.is_empty() {
        let mut xs = b.init_xattrs(m.xattrs.len() as u32);
        for (i, (k, v)) in m.xattrs.iter().enumerate() {
            let mut xb = xs.reborrow().get(i as u32);
            xb.set_key(k.as_str());
            xb.set_value(v.as_slice());
        }
    }
}

fn read_inode_meta(r: cp::inode_meta::Reader<'_>) -> Result<InodeMeta, String> {
    let mut xattrs = BTreeMap::new();
    if r.has_xattrs() {
        let xs = r.get_xattrs().map_err(|e| e.to_string())?;
        for xr in xs.iter() {
            let k = xr
                .get_key()
                .map_err(|e| e.to_string())?
                .to_str()
                .map_err(|e| e.to_string())?
                .to_owned();
            let v = xr.get_value().map_err(|e| e.to_string())?.to_vec();
            xattrs.insert(k, v);
        }
    }
    Ok(InodeMeta {
        uid: r.get_uid(),
        gid: r.get_gid(),
        mode: r.get_mode(),
        size: r.get_size(),
        ctime_ms: r.get_ctime_ms(),
        mtime_ms: r.get_mtime_ms(),
        xattrs,
    })
}

fn write_file_extent(e: &FileExtent, mut b: cp::file_extent::Builder<'_>) {
    b.set_file_offset(e.file_offset);
    b.set_len(e.len);
    b.set_pool_id(e.pool_id);
    b.set_chunk_id(&e.chunk_id.to_le_bytes());
    b.set_chunk_offset(e.chunk_offset);
    write_protection(&e.protection, b.reborrow().init_protection());
    b.set_sealed(e.sealed);
}

fn read_file_extent(r: cp::file_extent::Reader<'_>) -> Result<FileExtent, String> {
    if !r.has_protection() {
        return Err("FileExtent missing protection".to_string());
    }
    Ok(FileExtent {
        file_offset: r.get_file_offset(),
        len: r.get_len(),
        pool_id: r.get_pool_id(),
        chunk_id: read_chunk_id(r.get_chunk_id().map_err(|e| e.to_string())?)?,
        chunk_offset: r.get_chunk_offset(),
        protection: read_protection(r.get_protection().map_err(|e| e.to_string())?)?,
        sealed: r.get_sealed(),
    })
}

fn write_dir_entry(e: &DirEntry, mut b: cp::dir_entry::Builder<'_>) {
    match e {
        DirEntry::Inode(id) => b.set_inode(*id),
        DirEntry::Delegation {
            child_shard,
            child_root_inode,
        } => {
            let mut db = b.init_delegation();
            db.set_child_shard(*child_shard);
            db.set_child_root_inode(*child_root_inode);
        }
    }
}

fn read_dir_entry(r: cp::dir_entry::Reader<'_>) -> Result<DirEntry, String> {
    match r.which().map_err(|e| e.to_string())? {
        cp::dir_entry::Inode(id) => Ok(DirEntry::Inode(id)),
        cp::dir_entry::Delegation(d) => {
            let d = d.map_err(|e| e.to_string())?;
            Ok(DirEntry::Delegation {
                child_shard: d.get_child_shard(),
                child_root_inode: d.get_child_root_inode(),
            })
        }
    }
}

fn write_inode(inode: &Inode, mut b: cp::inode::Builder<'_>) {
    b.set_id(inode.id);
    if let Some(p) = inode.parent {
        b.set_has_parent(true);
        b.set_parent(p);
    }
    b.set_kind(match inode.kind {
        InodeKind::Dir => cp::InodeKind::Dir,
        InodeKind::File => cp::InodeKind::File,
    });
    write_inode_meta(&inode.meta, b.reborrow().init_meta());
    if let Some(ref settings) = inode.settings {
        write_dir_settings(settings, b.reborrow().init_settings());
    }
    if !inode.extents.is_empty() {
        let mut exts = b.init_extents(inode.extents.len() as u32);
        for (i, ext) in inode.extents.iter().enumerate() {
            write_file_extent(ext, exts.reborrow().get(i as u32));
        }
    }
}

fn read_inode(r: cp::inode::Reader<'_>) -> Result<Inode, String> {
    let parent = if r.get_has_parent() {
        Some(r.get_parent())
    } else {
        None
    };
    let kind = match r.get_kind().map_err(|e| e.to_string())? {
        cp::InodeKind::Dir => InodeKind::Dir,
        cp::InodeKind::File => InodeKind::File,
    };
    if !r.has_meta() {
        return Err("Inode missing meta".to_string());
    }
    let meta = read_inode_meta(r.get_meta().map_err(|e| e.to_string())?)?;
    let settings = if r.has_settings() {
        Some(read_dir_settings(
            r.get_settings().map_err(|e| e.to_string())?,
        )?)
    } else {
        None
    };
    let mut extents = Vec::new();
    if r.has_extents() {
        let er = r.get_extents().map_err(|e| e.to_string())?;
        checked_reserve(&mut extents, er.len(), "extents")?;
        for e in er.iter() {
            extents.push(read_file_extent(e)?);
        }
    }
    Ok(Inode {
        id: r.get_id(),
        parent,
        kind,
        meta,
        settings,
        extents,
    })
}

fn write_snapshot(s: &SubtreeSnapshotWire, mut b: cp::subtree_snapshot::Builder<'_>) {
    b.set_child_shard(s.child_shard);
    b.set_child_root_inode(s.child_root_inode);
    b.set_applied_lsn(s.applied_lsn);
    if !s.inodes.is_empty() {
        let mut inos = b.reborrow().init_inodes(s.inodes.len() as u32);
        for (i, ino) in s.inodes.iter().enumerate() {
            write_inode(ino, inos.reborrow().get(i as u32));
        }
    }
    if !s.dir_entries.is_empty() {
        let mut des = b.reborrow().init_dir_entries(s.dir_entries.len() as u32);
        for (i, ((parent, name), entry)) in s.dir_entries.iter().enumerate() {
            let mut db = des.reborrow().get(i as u32);
            db.set_parent(*parent);
            db.set_name(name.as_str());
            write_dir_entry(entry, db.init_entry());
        }
    }
    if !s.chunks_to_gc.is_empty() {
        let mut cs = b.reborrow().init_chunks_to_gc(s.chunks_to_gc.len() as u32);
        for (i, c) in s.chunks_to_gc.iter().enumerate() {
            cs.set(i as u32, &c.to_le_bytes());
        }
    }
}

fn read_snapshot(r: cp::subtree_snapshot::Reader<'_>) -> Result<SubtreeSnapshotWire, String> {
    let mut inodes = Vec::new();
    if r.has_inodes() {
        let ir = r.get_inodes().map_err(|e| e.to_string())?;
        checked_reserve(&mut inodes, ir.len(), "inodes")?;
        for i in ir.iter() {
            inodes.push(read_inode(i)?);
        }
    }
    let mut dir_entries = Vec::new();
    if r.has_dir_entries() {
        let dr = r.get_dir_entries().map_err(|e| e.to_string())?;
        checked_reserve(&mut dir_entries, dr.len(), "dir_entries")?;
        for d in dr.iter() {
            let parent = d.get_parent();
            let name = d
                .get_name()
                .map_err(|e| e.to_string())?
                .to_str()
                .map_err(|e| e.to_string())?
                .to_owned();
            if !d.has_entry() {
                return Err("SubtreeDirEntry missing entry".to_string());
            }
            let entry = read_dir_entry(d.get_entry().map_err(|e| e.to_string())?)?;
            dir_entries.push(((parent, name), entry));
        }
    }
    let mut chunks_to_gc = Vec::new();
    if r.has_chunks_to_gc() {
        let cr = r.get_chunks_to_gc().map_err(|e| e.to_string())?;
        checked_reserve(&mut chunks_to_gc, cr.len(), "chunks_to_gc")?;
        for c in cr.iter() {
            chunks_to_gc.push(read_chunk_id(c.map_err(|e| e.to_string())?)?);
        }
    }
    Ok(SubtreeSnapshotWire {
        child_shard: r.get_child_shard(),
        child_root_inode: r.get_child_root_inode(),
        applied_lsn: r.get_applied_lsn(),
        inodes,
        dir_entries,
        chunks_to_gc,
    })
}

fn read_text(res: capnp::Result<capnp::text::Reader<'_>>) -> Result<String, String> {
    res.map_err(|e| e.to_string())?
        .to_str()
        .map_err(|e| e.to_string())
        .map(str::to_owned)
}

// ---------------------------------------------------------------------------
// Public API on LfsStatus / FsRequest / FsResponse
// ---------------------------------------------------------------------------

impl LfsStatus {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut b = msg.init_root::<cp::lfs_status::Builder<'_>>();
        b.set_node_id(self.node_id);
        b.set_addr(self.addr.as_str());
        if !self.owned_shards.is_empty() {
            let mut shards = b.reborrow().init_owned_shards(self.owned_shards.len() as u32);
            for (i, s) in self.owned_shards.iter().enumerate() {
                shards.set(i as u32, *s);
            }
        }
        b.set_protocol_version(self.protocol_version);
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, String> {
        let reader = read_unpacked(bytes)?;
        let r = reader
            .get_root::<cp::lfs_status::Reader<'_>>()
            .map_err(|e| e.to_string())?;
        let mut owned_shards = Vec::new();
        if r.has_owned_shards() {
            let sr = r.get_owned_shards().map_err(|e| e.to_string())?;
            checked_reserve(&mut owned_shards, sr.len(), "owned_shards")?;
            for s in sr.iter() {
                owned_shards.push(s);
            }
        }
        let pv = r.get_protocol_version();
        Ok(Self {
            node_id: r.get_node_id(),
            addr: read_text(r.get_addr())?,
            owned_shards,
            protocol_version: if pv == 0 {
                MORZE_PROTOCOL_VERSION
            } else {
                pv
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

    /// Client-assigned idempotency request ID (`0` means none/legacy).
    pub fn request_id(&self) -> u64 {
        match self {
            FsRequest::Mkdir { request_id, .. }
            | FsRequest::Create { request_id, .. }
            | FsRequest::Unlink { request_id, .. }
            | FsRequest::Rmdir { request_id, .. }
            | FsRequest::Rename { request_id, .. }
            | FsRequest::CommitRollingAppend { request_id, .. }
            | FsRequest::CommitTailAppend { request_id, .. }
            | FsRequest::SealFile { request_id, .. }
            | FsRequest::ReplaceExtents { request_id, .. } => *request_id,
            _ => 0,
        }
    }

    /// Set the client-assigned idempotency request ID on mutating ops.
    /// No-op on read-only or admin/lifecycle variants.
    pub fn set_request_id(&mut self, id: u64) {
        match self {
            FsRequest::Mkdir { request_id, .. }
            | FsRequest::Create { request_id, .. }
            | FsRequest::Unlink { request_id, .. }
            | FsRequest::Rmdir { request_id, .. }
            | FsRequest::Rename { request_id, .. }
            | FsRequest::CommitRollingAppend { request_id, .. }
            | FsRequest::CommitTailAppend { request_id, .. }
            | FsRequest::SealFile { request_id, .. }
            | FsRequest::ReplaceExtents { request_id, .. } => *request_id = id,
            _ => {}
        }
    }

    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        match self {
            FsRequest::Lookup {
                shard_id,
                parent,
                name,
            } => {
                let mut b = msg.init_root::<cp::lookup_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_parent(*parent);
                b.set_name(name.as_str());
            }
            FsRequest::Stat { shard_id, inode } => {
                let mut b = msg.init_root::<cp::stat_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_inode(*inode);
            }
            FsRequest::Readdir {
                shard_id,
                dir,
                cursor,
                limit,
            } => {
                let mut b = msg.init_root::<cp::readdir_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_dir(*dir);
                if !cursor.is_empty() {
                    b.set_cursor(cursor.as_str());
                }
                b.set_limit(*limit);
            }
            FsRequest::Mkdir {
                shard_id,
                parent,
                name,
                meta,
                settings,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::mkdir_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_parent(*parent);
                b.set_name(name.as_str());
                write_inode_meta(meta, b.reborrow().init_meta());
                if let Some(ref s) = settings {
                    write_dir_settings(s, b.reborrow().init_settings());
                }
                b.set_request_id(*request_id);
            }
            FsRequest::Create {
                shard_id,
                parent,
                name,
                meta,
                now_ms,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::create_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_parent(*parent);
                b.set_name(name.as_str());
                write_inode_meta(meta, b.reborrow().init_meta());
                b.set_now_ms(*now_ms);
                b.set_request_id(*request_id);
            }
            FsRequest::Unlink {
                shard_id,
                parent,
                name,
                request_id,
            }
            | FsRequest::Rmdir {
                shard_id,
                parent,
                name,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::name_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_parent(*parent);
                b.set_name(name.as_str());
                b.set_request_id(*request_id);
            }
            FsRequest::Rename {
                shard_id,
                old_parent,
                old_name,
                new_parent,
                new_name,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::rename_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_old_parent(*old_parent);
                b.set_old_name(old_name.as_str());
                b.set_new_parent(*new_parent);
                b.set_new_name(new_name.as_str());
                b.set_request_id(*request_id);
            }
            FsRequest::SetPerms {
                shard_id,
                inode,
                uid,
                gid,
                mode,
                mtime_ms,
            } => {
                let mut b = msg.init_root::<cp::set_perms_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_inode(*inode);
                b.set_uid(*uid);
                b.set_gid(*gid);
                b.set_mode(*mode);
                b.set_mtime_ms(*mtime_ms);
            }
            FsRequest::SetDirSettings {
                shard_id,
                dir,
                settings,
            } => {
                let mut b = msg.init_root::<cp::set_dir_settings_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_dir(*dir);
                write_dir_settings(settings, b.init_settings());
            }
            FsRequest::GetDirSettings { shard_id, dir } => {
                let mut b = msg.init_root::<cp::get_dir_settings_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_dir(*dir);
            }
            FsRequest::CommitRollingAppend {
                shard_id,
                inode,
                extent,
                mtime_ms,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::commit_rolling_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_inode(*inode);
                write_file_extent(extent, b.reborrow().init_extent());
                b.set_mtime_ms(*mtime_ms);
                b.set_request_id(*request_id);
            }
            FsRequest::CommitTailAppend {
                shard_id,
                inode,
                new_size,
                mtime_ms,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::commit_tail_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_inode(*inode);
                b.set_new_size(*new_size);
                b.set_mtime_ms(*mtime_ms);
                b.set_request_id(*request_id);
            }
            FsRequest::SealFile {
                shard_id,
                inode,
                mtime_ms,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::seal_file_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_inode(*inode);
                b.set_mtime_ms(*mtime_ms);
                b.set_request_id(*request_id);
            }
            FsRequest::ReplaceExtents {
                shard_id,
                inode,
                expected_extents_len,
                new_extents,
                now_ms,
                request_id,
            } => {
                let mut b = msg.init_root::<cp::replace_extents_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_inode(*inode);
                b.set_expected_extents_len(*expected_extents_len as u64);
                if !new_extents.is_empty() {
                    let mut exts = b.reborrow().init_new_extents(new_extents.len() as u32);
                    for (i, ext) in new_extents.iter().enumerate() {
                        write_file_extent(ext, exts.reborrow().get(i as u32));
                    }
                }
                b.set_now_ms(*now_ms);
                b.set_request_id(*request_id);
            }
            FsRequest::Checkpoint { shard_id } => {
                let mut b = msg.init_root::<cp::checkpoint_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
            }
            FsRequest::SplitSubtree {
                shard_id,
                parent,
                name,
                child_shard_id,
            } => {
                let mut b = msg.init_root::<cp::split_subtree_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_parent(*parent);
                b.set_name(name.as_str());
                b.set_child_shard_id(*child_shard_id);
            }
            FsRequest::PrepareMerge {
                shard_id,
                parent_shard_id,
            } => {
                let mut b = msg.init_root::<cp::prepare_merge_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_parent_shard_id(*parent_shard_id);
            }
            FsRequest::CompleteMerge {
                shard_id,
                parent,
                name,
                snapshot,
            } => {
                let mut b = msg.init_root::<cp::complete_merge_req::Builder<'_>>();
                b.set_shard_id(*shard_id);
                b.set_parent(*parent);
                b.set_name(name.as_str());
                write_snapshot(snapshot, b.init_snapshot());
            }
        }
        encode_unpacked(&msg)
    }

    pub fn from_capnp(op: u8, bytes: &[u8]) -> Result<Self, String> {
        let reader = read_unpacked(bytes)?;
        match op {
            OP_LFS_LOOKUP => {
                let r = reader
                    .get_root::<cp::lookup_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::Lookup {
                    shard_id: r.get_shard_id(),
                    parent: r.get_parent(),
                    name: read_text(r.get_name())?,
                })
            }
            OP_LFS_STAT => {
                let r = reader
                    .get_root::<cp::stat_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::Stat {
                    shard_id: r.get_shard_id(),
                    inode: r.get_inode(),
                })
            }
            OP_LFS_READDIR => {
                let r = reader
                    .get_root::<cp::readdir_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                let cursor = if r.has_cursor() {
                    read_text(r.get_cursor())?
                } else {
                    String::new()
                };
                Ok(FsRequest::Readdir {
                    shard_id: r.get_shard_id(),
                    dir: r.get_dir(),
                    cursor,
                    limit: r.get_limit(),
                })
            }
            OP_LFS_MKDIR => {
                let r = reader
                    .get_root::<cp::mkdir_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                if !r.has_meta() {
                    return Err("Mkdir missing meta".to_string());
                }
                let settings = if r.has_settings() {
                    Some(read_dir_settings(
                        r.get_settings().map_err(|e| e.to_string())?,
                    )?)
                } else {
                    None
                };
                Ok(FsRequest::Mkdir {
                    shard_id: r.get_shard_id(),
                    parent: r.get_parent(),
                    name: read_text(r.get_name())?,
                    meta: read_inode_meta(r.get_meta().map_err(|e| e.to_string())?)?,
                    settings,
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_CREATE => {
                let r = reader
                    .get_root::<cp::create_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                if !r.has_meta() {
                    return Err("Create missing meta".to_string());
                }
                Ok(FsRequest::Create {
                    shard_id: r.get_shard_id(),
                    parent: r.get_parent(),
                    name: read_text(r.get_name())?,
                    meta: read_inode_meta(r.get_meta().map_err(|e| e.to_string())?)?,
                    now_ms: r.get_now_ms(),
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_UNLINK => {
                let r = reader
                    .get_root::<cp::name_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::Unlink {
                    shard_id: r.get_shard_id(),
                    parent: r.get_parent(),
                    name: read_text(r.get_name())?,
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_RMDIR => {
                let r = reader
                    .get_root::<cp::name_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::Rmdir {
                    shard_id: r.get_shard_id(),
                    parent: r.get_parent(),
                    name: read_text(r.get_name())?,
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_RENAME => {
                let r = reader
                    .get_root::<cp::rename_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::Rename {
                    shard_id: r.get_shard_id(),
                    old_parent: r.get_old_parent(),
                    old_name: read_text(r.get_old_name())?,
                    new_parent: r.get_new_parent(),
                    new_name: read_text(r.get_new_name())?,
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_SET_PERMS => {
                let r = reader
                    .get_root::<cp::set_perms_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::SetPerms {
                    shard_id: r.get_shard_id(),
                    inode: r.get_inode(),
                    uid: r.get_uid(),
                    gid: r.get_gid(),
                    mode: r.get_mode(),
                    mtime_ms: r.get_mtime_ms(),
                })
            }
            OP_LFS_SET_DIR_SETTINGS => {
                let r = reader
                    .get_root::<cp::set_dir_settings_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                if !r.has_settings() {
                    return Err("SetDirSettings missing settings".to_string());
                }
                Ok(FsRequest::SetDirSettings {
                    shard_id: r.get_shard_id(),
                    dir: r.get_dir(),
                    settings: read_dir_settings(r.get_settings().map_err(|e| e.to_string())?)?,
                })
            }
            OP_LFS_GET_DIR_SETTINGS => {
                let r = reader
                    .get_root::<cp::get_dir_settings_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::GetDirSettings {
                    shard_id: r.get_shard_id(),
                    dir: r.get_dir(),
                })
            }
            OP_LFS_COMMIT_ROLLING_APPEND => {
                let r = reader
                    .get_root::<cp::commit_rolling_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                if !r.has_extent() {
                    return Err("CommitRollingAppend missing extent".to_string());
                }
                Ok(FsRequest::CommitRollingAppend {
                    shard_id: r.get_shard_id(),
                    inode: r.get_inode(),
                    extent: read_file_extent(r.get_extent().map_err(|e| e.to_string())?)?,
                    mtime_ms: r.get_mtime_ms(),
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_COMMIT_TAIL_APPEND => {
                let r = reader
                    .get_root::<cp::commit_tail_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::CommitTailAppend {
                    shard_id: r.get_shard_id(),
                    inode: r.get_inode(),
                    new_size: r.get_new_size(),
                    mtime_ms: r.get_mtime_ms(),
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_SEAL_FILE => {
                let r = reader
                    .get_root::<cp::seal_file_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::SealFile {
                    shard_id: r.get_shard_id(),
                    inode: r.get_inode(),
                    mtime_ms: r.get_mtime_ms(),
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_REPLACE_EXTENTS => {
                let r = reader
                    .get_root::<cp::replace_extents_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                let mut new_extents = Vec::new();
                if r.has_new_extents() {
                    let er = r.get_new_extents().map_err(|e| e.to_string())?;
                    checked_reserve(&mut new_extents, er.len(), "new_extents")?;
                    for e in er.iter() {
                        new_extents.push(read_file_extent(e)?);
                    }
                }
                Ok(FsRequest::ReplaceExtents {
                    shard_id: r.get_shard_id(),
                    inode: r.get_inode(),
                    expected_extents_len: r.get_expected_extents_len() as usize,
                    new_extents,
                    now_ms: r.get_now_ms(),
                    request_id: r.get_request_id(),
                })
            }
            OP_LFS_CHECKPOINT => {
                let r = reader
                    .get_root::<cp::checkpoint_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::Checkpoint {
                    shard_id: r.get_shard_id(),
                })
            }
            OP_LFS_SPLIT_SUBTREE => {
                let r = reader
                    .get_root::<cp::split_subtree_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::SplitSubtree {
                    shard_id: r.get_shard_id(),
                    parent: r.get_parent(),
                    name: read_text(r.get_name())?,
                    child_shard_id: r.get_child_shard_id(),
                })
            }
            OP_LFS_PREPARE_MERGE => {
                let r = reader
                    .get_root::<cp::prepare_merge_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsRequest::PrepareMerge {
                    shard_id: r.get_shard_id(),
                    parent_shard_id: r.get_parent_shard_id(),
                })
            }
            OP_LFS_COMPLETE_MERGE => {
                let r = reader
                    .get_root::<cp::complete_merge_req::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                if !r.has_snapshot() {
                    return Err("CompleteMerge missing snapshot".to_string());
                }
                Ok(FsRequest::CompleteMerge {
                    shard_id: r.get_shard_id(),
                    parent: r.get_parent(),
                    name: read_text(r.get_name())?,
                    snapshot: read_snapshot(r.get_snapshot().map_err(|e| e.to_string())?)?,
                })
            }
            other => Err(format!("unknown lfs opcode {other:#x}")),
        }
    }
}

impl FsResponse {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        match self {
            FsResponse::Lookup(entry) => {
                let b = msg.init_root::<cp::lookup_resp::Builder<'_>>();
                if let Some(ref e) = entry {
                    write_dir_entry(e, b.init_entry());
                }
            }
            FsResponse::Stat(ino) => {
                write_inode(ino, msg.init_root());
            }
            FsResponse::Readdir {
                entries,
                has_more,
                next_cursor,
            } => {
                let mut b = msg.init_root::<cp::readdir_resp::Builder<'_>>();
                b.set_has_more(*has_more);
                if !next_cursor.is_empty() {
                    b.set_next_cursor(next_cursor.as_str());
                }
                if !entries.is_empty() {
                    let mut list = b.init_entries(entries.len() as u32);
                    for (i, (name, entry)) in entries.iter().enumerate() {
                        let mut item = list.reborrow().get(i as u32);
                        item.set_name(name.as_str());
                        write_dir_entry(entry, item.init_entry());
                    }
                }
            }
            FsResponse::Mkdir(id) | FsResponse::Create(id) => {
                let mut b = msg.init_root::<cp::inode_id_resp::Builder<'_>>();
                b.set_inode(*id);
            }
            FsResponse::Unlink(chunks) => {
                let b = msg.init_root::<cp::chunk_list_resp::Builder<'_>>();
                if !chunks.is_empty() {
                    let mut list = b.init_chunks(chunks.len() as u32);
                    for (i, c) in chunks.iter().enumerate() {
                        list.set(i as u32, &c.to_le_bytes());
                    }
                }
            }
            FsResponse::Rename(extents) | FsResponse::ReplaceExtents(extents) => {
                let b = msg.init_root::<cp::extent_list_resp::Builder<'_>>();
                if !extents.is_empty() {
                    let mut list = b.init_extents(extents.len() as u32);
                    for (i, e) in extents.iter().enumerate() {
                        write_file_extent(e, list.reborrow().get(i as u32));
                    }
                }
            }
            FsResponse::GetDirSettings(s) => {
                write_resolved_settings(s, msg.init_root());
            }
            FsResponse::Checkpoint(cid) => {
                let mut b = msg.init_root::<cp::checkpoint_resp::Builder<'_>>();
                b.set_chunk_id(&cid.to_le_bytes());
            }
            FsResponse::PrepareMerge(s) => {
                write_snapshot(s, msg.init_root());
            }
            FsResponse::Rmdir
            | FsResponse::SetPerms
            | FsResponse::SetDirSettings
            | FsResponse::CommitRollingAppend
            | FsResponse::CommitTailAppend
            | FsResponse::SealFile
            | FsResponse::SplitSubtree
            | FsResponse::CompleteMerge => return Vec::new(),
        }
        encode_unpacked(&msg)
    }

    pub fn from_capnp(op: u8, bytes: &[u8]) -> Result<Self, String> {
        match op {
            OP_LFS_RMDIR => return Ok(FsResponse::Rmdir),
            OP_LFS_SET_PERMS => return Ok(FsResponse::SetPerms),
            OP_LFS_SET_DIR_SETTINGS => return Ok(FsResponse::SetDirSettings),
            OP_LFS_COMMIT_ROLLING_APPEND => return Ok(FsResponse::CommitRollingAppend),
            OP_LFS_COMMIT_TAIL_APPEND => return Ok(FsResponse::CommitTailAppend),
            OP_LFS_SEAL_FILE => return Ok(FsResponse::SealFile),
            OP_LFS_SPLIT_SUBTREE => return Ok(FsResponse::SplitSubtree),
            OP_LFS_COMPLETE_MERGE => return Ok(FsResponse::CompleteMerge),
            _ => {}
        }
        let reader = read_unpacked(bytes)?;
        match op {
            OP_LFS_LOOKUP => {
                let r = reader
                    .get_root::<cp::lookup_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                let entry = if r.has_entry() {
                    Some(read_dir_entry(r.get_entry().map_err(|e| e.to_string())?)?)
                } else {
                    None
                };
                Ok(FsResponse::Lookup(entry))
            }
            OP_LFS_STAT => Ok(FsResponse::Stat(read_inode(
                reader.get_root().map_err(|e| e.to_string())?,
            )?)),
            OP_LFS_READDIR => {
                let r = reader
                    .get_root::<cp::readdir_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                let mut out = Vec::new();
                if r.has_entries() {
                    let lr = r.get_entries().map_err(|e| e.to_string())?;
                    checked_reserve(&mut out, lr.len(), "entries")?;
                    for item in lr.iter() {
                        let name = read_text(item.get_name())?;
                        if !item.has_entry() {
                            return Err("NamedDirEntry missing entry".to_string());
                        }
                        let entry =
                            read_dir_entry(item.get_entry().map_err(|e| e.to_string())?)?;
                        out.push((name, entry));
                    }
                }
                let has_more = r.get_has_more();
                let next_cursor = if r.has_next_cursor() {
                    read_text(r.get_next_cursor())?
                } else {
                    String::new()
                };
                Ok(FsResponse::Readdir {
                    entries: out,
                    has_more,
                    next_cursor,
                })
            }
            OP_LFS_MKDIR => {
                let r = reader
                    .get_root::<cp::inode_id_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsResponse::Mkdir(r.get_inode()))
            }
            OP_LFS_CREATE => {
                let r = reader
                    .get_root::<cp::inode_id_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsResponse::Create(r.get_inode()))
            }
            OP_LFS_UNLINK => {
                let r = reader
                    .get_root::<cp::chunk_list_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                let mut chunks = Vec::new();
                if r.has_chunks() {
                    let cr = r.get_chunks().map_err(|e| e.to_string())?;
                    checked_reserve(&mut chunks, cr.len(), "chunks")?;
                    for c in cr.iter() {
                        chunks.push(read_chunk_id(c.map_err(|e| e.to_string())?)?);
                    }
                }
                Ok(FsResponse::Unlink(chunks))
            }
            OP_LFS_RENAME => {
                let r = reader
                    .get_root::<cp::extent_list_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                let mut extents = Vec::new();
                if r.has_extents() {
                    let er = r.get_extents().map_err(|e| e.to_string())?;
                    checked_reserve(&mut extents, er.len(), "extents")?;
                    for e in er.iter() {
                        extents.push(read_file_extent(e)?);
                    }
                }
                Ok(FsResponse::Rename(extents))
            }
            OP_LFS_GET_DIR_SETTINGS => Ok(FsResponse::GetDirSettings(read_resolved_settings(
                reader.get_root().map_err(|e| e.to_string())?,
            )?)),
            OP_LFS_REPLACE_EXTENTS => {
                let r = reader
                    .get_root::<cp::extent_list_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                let mut extents = Vec::new();
                if r.has_extents() {
                    let er = r.get_extents().map_err(|e| e.to_string())?;
                    checked_reserve(&mut extents, er.len(), "extents")?;
                    for e in er.iter() {
                        extents.push(read_file_extent(e)?);
                    }
                }
                Ok(FsResponse::ReplaceExtents(extents))
            }
            OP_LFS_CHECKPOINT => {
                let r = reader
                    .get_root::<cp::checkpoint_resp::Reader<'_>>()
                    .map_err(|e| e.to_string())?;
                Ok(FsResponse::Checkpoint(read_chunk_id(
                    r.get_chunk_id().map_err(|e| e.to_string())?,
                )?))
            }
            OP_LFS_PREPARE_MERGE => Ok(FsResponse::PrepareMerge(read_snapshot(
                reader.get_root().map_err(|e| e.to_string())?,
            )?)),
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
    fn status_capnp_roundtrip() {
        let st = LfsStatus {
            node_id: 7,
            addr: "127.0.0.1:9999".to_string(),
            owned_shards: vec![0, 3, 9],
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        assert_eq!(LfsStatus::from_capnp(&st.to_capnp()).unwrap(), st);
    }

    #[test]
    fn check_protocol_version() {
        let st = LfsStatus {
            node_id: 1,
            addr: "127.0.0.1:9999".to_string(),
            owned_shards: vec![0],
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        let dec = LfsStatus::from_capnp(&st.to_capnp()).unwrap();
        assert_eq!(dec.protocol_version, MORZE_PROTOCOL_VERSION);

        // Old payload with protocol_version = 0 defaults to MORZE_PROTOCOL_VERSION.
        let mut msg = Builder::new_default();
        {
            let mut b = msg.init_root::<cp::lfs_status::Builder<'_>>();
            b.set_node_id(2);
            b.set_addr("127.0.0.1:9998");
            b.set_protocol_version(0);
        }
        let legacy_bytes = encode_unpacked(&msg);
        let dec_legacy = LfsStatus::from_capnp(&legacy_bytes).unwrap();
        assert_eq!(dec_legacy.protocol_version, MORZE_PROTOCOL_VERSION);

        // Explicit non-default version is preserved verbatim.
        let future = LfsStatus {
            protocol_version: 42,
            ..st
        };
        let dec_future = LfsStatus::from_capnp(&future.to_capnp()).unwrap();
        assert_eq!(dec_future.protocol_version, 42);
    }

    #[test]
    fn request_and_response_capnp_roundtrip() {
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
                cursor: "abc".into(),
                limit: 128,
            },
            FsRequest::Mkdir {
                shard_id: 1,
                parent: 2,
                name: "d".into(),
                meta: meta.clone(),
                settings: Some(settings.clone()),
                request_id: 101,
            },
            FsRequest::Create {
                shard_id: 1,
                parent: 2,
                name: "f".into(),
                meta: meta.clone(),
                now_ms: 99,
                request_id: 102,
            },
            FsRequest::Unlink {
                shard_id: 1,
                parent: 2,
                name: "f".into(),
                request_id: 103,
            },
            FsRequest::Rmdir {
                shard_id: 1,
                parent: 2,
                name: "d".into(),
                request_id: 104,
            },
            FsRequest::Rename {
                shard_id: 1,
                old_parent: 2,
                old_name: "a".into(),
                new_parent: 3,
                new_name: "b".into(),
                request_id: 105,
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
                request_id: 106,
            },
            FsRequest::CommitTailAppend {
                shard_id: 1,
                inode: 5,
                new_size: 8192,
                mtime_ms: 88,
                request_id: 107,
            },
            FsRequest::SealFile {
                shard_id: 1,
                inode: 5,
                mtime_ms: 88,
                request_id: 108,
            },
            FsRequest::ReplaceExtents {
                shard_id: 1,
                inode: 5,
                expected_extents_len: 1,
                new_extents: vec![ext.clone()],
                now_ms: 88,
                request_id: 109,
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
                    applied_lsn: 42,
                    inodes: vec![Inode::new_dir(100, None, meta.clone(), Some(settings))],
                    dir_entries: vec![((100, "x".into()), DirEntry::Inode(101))],
                    chunks_to_gc: vec![ext.chunk_id],
                },
            },
        ];
        for req in reqs {
            let op = req.op();
            let bytes = req.to_capnp();
            let dec = FsRequest::from_capnp(op, &bytes).unwrap();
            assert_eq!(dec.op(), op);
            assert_eq!(dec.to_capnp(), bytes);
        }

        let resps = vec![
            (OP_LFS_LOOKUP, FsResponse::Lookup(Some(DirEntry::Inode(9)))),
            (OP_LFS_LOOKUP, FsResponse::Lookup(None)),
            (
                OP_LFS_STAT,
                FsResponse::Stat(Inode::new_file(5, 2, meta, None)),
            ),
            (
                OP_LFS_READDIR,
                FsResponse::Readdir {
                    entries: vec![("f".into(), DirEntry::Inode(5))],
                    has_more: true,
                    next_cursor: "f".into(),
                },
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
                    applied_lsn: 42,
                    inodes: Vec::new(),
                    dir_entries: Vec::new(),
                    chunks_to_gc: vec![ext.chunk_id],
                }),
            ),
            (OP_LFS_COMPLETE_MERGE, FsResponse::CompleteMerge),
        ];
        for (op, resp) in resps {
            let bytes = resp.to_capnp();
            let dec = FsResponse::from_capnp(op, &bytes).unwrap();
            assert_eq!(dec.to_capnp(), bytes);
        }
    }

    #[test]
    fn readdir_pagination_defaults_and_multipage_roundtrip() {
        // Legacy request with no cursor/limit defaults to empty cursor and limit=0.
        let mut req_msg = Builder::new_default();
        {
            let mut b = req_msg.init_root::<cp::readdir_req::Builder<'_>>();
            b.set_shard_id(7);
            b.set_dir(42);
        }
        let dec_req = FsRequest::from_capnp(OP_LFS_READDIR, &encode_unpacked(&req_msg)).unwrap();
        match dec_req {
            FsRequest::Readdir {
                shard_id,
                dir,
                cursor,
                limit,
            } => {
                assert_eq!(shard_id, 7);
                assert_eq!(dir, 42);
                assert_eq!(cursor, "");
                assert_eq!(limit, 0);
            }
            other => panic!("unexpected req: {other:?}"),
        }

        // Legacy response with no hasMore/nextCursor defaults to false and empty.
        let mut resp_msg = Builder::new_default();
        {
            let b = resp_msg.init_root::<cp::readdir_resp::Builder<'_>>();
            let mut list = b.init_entries(1);
            let mut item = list.reborrow().get(0);
            item.set_name("alpha");
            write_dir_entry(&DirEntry::Inode(10), item.init_entry());
        }
        let dec_resp =
            FsResponse::from_capnp(OP_LFS_READDIR, &encode_unpacked(&resp_msg)).unwrap();
        match dec_resp {
            FsResponse::Readdir {
                entries,
                has_more,
                next_cursor,
            } => {
                assert_eq!(entries, vec![("alpha".to_string(), DirEntry::Inode(10))]);
                assert!(!has_more);
                assert_eq!(next_cursor, "");
            }
            other => panic!("unexpected resp: {other:?}"),
        }

        // Multi-page sequence roundtrip (>2 pages).
        let pages = vec![
            (vec![("a".into(), DirEntry::Inode(1)), ("b".into(), DirEntry::Inode(2))], true, "b"),
            (vec![("c".into(), DirEntry::Inode(3)), ("d".into(), DirEntry::Inode(4))], true, "d"),
            (vec![("e".into(), DirEntry::Inode(5))], false, ""),
        ];
        let mut cursor = String::new();
        for (entries, has_more, next_cursor) in pages {
            let req = FsRequest::Readdir {
                shard_id: 3,
                dir: 9,
                cursor: cursor.clone(),
                limit: 2,
            };
            let req_dec = FsRequest::from_capnp(OP_LFS_READDIR, &req.to_capnp()).unwrap();
            match req_dec {
                FsRequest::Readdir {
                    cursor: dc,
                    limit: dl,
                    ..
                } => {
                    assert_eq!(dc, cursor);
                    assert_eq!(dl, 2);
                }
                other => panic!("unexpected req: {other:?}"),
            }

            let resp = FsResponse::Readdir {
                entries: entries.clone(),
                has_more,
                next_cursor: next_cursor.to_string(),
            };
            let resp_dec = FsResponse::from_capnp(OP_LFS_READDIR, &resp.to_capnp()).unwrap();
            match resp_dec {
                FsResponse::Readdir {
                    entries: de,
                    has_more: dh,
                    next_cursor: dn,
                } => {
                    assert_eq!(de, entries);
                    assert_eq!(dh, has_more);
                    assert_eq!(dn, next_cursor);
                    cursor = dn;
                }
                other => panic!("unexpected resp: {other:?}"),
            }
        }
    }
}
