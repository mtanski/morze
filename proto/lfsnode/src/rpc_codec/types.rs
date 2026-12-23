//! Cap'n Proto builders and readers for shared `lfsnode` RPC value types.

use std::collections::BTreeMap;

use crate::lfs_rpc_capnp as cp;
use crate::model::{
    AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsProtectionSpec,
    Inode, InodeKind, InodeMeta, ResolvedDirSettings, WriteMode,
};
use crate::wire::SubtreeSnapshotWire;

use super::{
    check_bytes_len, check_list_len, decode_chunk_id, read_text_capped, RpcCodecError,
    MAX_NAME_BYTES, MAX_RPC_EXTENTS, MAX_RPC_XATTRS, MAX_SUBTREE_ITEMS, MAX_XATTR_VALUE_BYTES,
};

fn capnp_err(e: capnp::Error) -> RpcCodecError {
    RpcCodecError::Capnp(e.to_string())
}

pub(crate) fn write_protection(p: &FsProtectionSpec, b: cp::fs_protection_spec::Builder<'_>) {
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

pub(crate) fn read_protection(
    r: cp::fs_protection_spec::Reader<'_>,
) -> Result<FsProtectionSpec, RpcCodecError> {
    match r.which().map_err(|e| RpcCodecError::Capnp(e.to_string()))? {
        cp::fs_protection_spec::Replicate(rep) => {
            let rep = rep.map_err(capnp_err)?;
            Ok(FsProtectionSpec::Replicate {
                n: rep.get_n(),
                w: rep.get_w(),
            })
        }
        cp::fs_protection_spec::Ec(ec) => {
            let ec = ec.map_err(capnp_err)?;
            Ok(FsProtectionSpec::Ec {
                k: ec.get_k(),
                m: ec.get_m(),
                stripe_unit: ec.get_stripe_unit(),
            })
        }
        cp::fs_protection_spec::UniformLrc(u) => {
            let u = u.map_err(capnp_err)?;
            Ok(FsProtectionSpec::UniformLrc {
                k: u.get_k(),
                l: u.get_l(),
                g: u.get_g(),
                stripe_unit: u.get_stripe_unit(),
            })
        }
        cp::fs_protection_spec::Compose(comp) => {
            let comp = comp.map_err(capnp_err)?;
            Ok(FsProtectionSpec::Compose {
                tail: Box::new(read_protection(comp.get_tail().map_err(capnp_err)?)?),
                body: Box::new(read_protection(comp.get_body().map_err(capnp_err)?)?),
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

fn write_mode_from_capnp(r: cp::write_mode::Reader<'_>) -> Result<WriteMode, RpcCodecError> {
    match r.which().map_err(|e| RpcCodecError::Capnp(e.to_string()))? {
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

pub(crate) fn write_dir_settings(s: &DirSettings, mut b: cp::dir_settings::Builder<'_>) {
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

pub(crate) fn read_dir_settings(
    r: cp::dir_settings::Reader<'_>,
) -> Result<DirSettings, RpcCodecError> {
    Ok(DirSettings {
        pool_id: if r.get_has_pool_id() {
            Some(r.get_pool_id())
        } else {
            None
        },
        default_protection: if r.has_default_protection() {
            Some(read_protection(
                r.get_default_protection().map_err(capnp_err)?,
            )?)
        } else {
            None
        },
        default_write_mode: if r.has_default_write_mode() {
            Some(write_mode_from_capnp(
                r.get_default_write_mode().map_err(capnp_err)?,
            )?)
        } else {
            None
        },
        commit_mode: if r.get_has_commit_mode() {
            Some(commit_mode_from_capnp(
                r.get_commit_mode()
                    .map_err(|e| RpcCodecError::Capnp(e.to_string()))?,
            ))
        } else {
            None
        },
        compression: if r.get_has_compression() {
            Some(compression_from_capnp(
                r.get_compression()
                    .map_err(|e| RpcCodecError::Capnp(e.to_string()))?,
            ))
        } else {
            None
        },
        split_threshold: if r.get_has_split_threshold() {
            Some(r.get_split_threshold())
        } else {
            None
        },
        merge_threshold: if r.get_has_merge_threshold() {
            Some(r.get_merge_threshold())
        } else {
            None
        },
    })
}

pub(crate) fn write_resolved_settings(
    s: &ResolvedDirSettings,
    mut b: cp::resolved_dir_settings::Builder<'_>,
) {
    if let Some(pool_id) = s.pool_id {
        b.set_has_pool_id(true);
        b.set_pool_id(pool_id);
    }
    write_protection(
        &s.default_protection,
        b.reborrow().init_default_protection(),
    );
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

pub(crate) fn read_resolved_settings(
    r: cp::resolved_dir_settings::Reader<'_>,
) -> Result<ResolvedDirSettings, RpcCodecError> {
    let default_protection = if r.has_default_protection() {
        read_protection(r.get_default_protection().map_err(capnp_err)?)?
    } else {
        FsProtectionSpec::default_r3()
    };
    Ok(ResolvedDirSettings {
        pool_id: if r.get_has_pool_id() {
            Some(r.get_pool_id())
        } else {
            None
        },
        default_protection,
        default_write_mode: if r.has_default_write_mode() {
            Some(write_mode_from_capnp(
                r.get_default_write_mode().map_err(capnp_err)?,
            )?)
        } else {
            None
        },
        commit_mode: commit_mode_from_capnp(
            r.get_commit_mode()
                .map_err(|e| RpcCodecError::Capnp(e.to_string()))?,
        ),
        compression: compression_from_capnp(
            r.get_compression()
                .map_err(|e| RpcCodecError::Capnp(e.to_string()))?,
        ),
        split_threshold: if r.get_has_split_threshold() {
            Some(r.get_split_threshold())
        } else {
            None
        },
        merge_threshold: if r.get_has_merge_threshold() {
            Some(r.get_merge_threshold())
        } else {
            None
        },
    })
}

pub(crate) fn write_inode_meta(m: &InodeMeta, mut b: cp::inode_meta::Builder<'_>) {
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

pub(crate) fn read_inode_meta(r: cp::inode_meta::Reader<'_>) -> Result<InodeMeta, RpcCodecError> {
    let mut xattrs = BTreeMap::new();
    if r.has_xattrs() {
        let xs = r.get_xattrs().map_err(capnp_err)?;
        let _ = check_list_len(xs.len(), MAX_RPC_XATTRS, "xattrs")?;
        for xr in xs.iter() {
            let k = read_text_capped(xr.get_key(), MAX_NAME_BYTES, "xattr.key")?;
            let v_slice = xr.get_value().map_err(capnp_err)?;
            check_bytes_len(v_slice.len(), MAX_XATTR_VALUE_BYTES, "xattr.value")?;
            xattrs.insert(k, v_slice.to_vec());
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

pub(crate) fn write_file_extent(e: &FileExtent, mut b: cp::file_extent::Builder<'_>) {
    b.set_file_offset(e.file_offset);
    b.set_len(e.len);
    b.set_pool_id(e.pool_id);
    b.set_chunk_id(&e.chunk_id.to_le_bytes());
    b.set_chunk_offset(e.chunk_offset);
    write_protection(&e.protection, b.reborrow().init_protection());
    b.set_sealed(e.sealed);
    b.set_shared(e.shared);
}

pub(crate) fn read_file_extent(
    r: cp::file_extent::Reader<'_>,
) -> Result<FileExtent, RpcCodecError> {
    Ok(FileExtent {
        file_offset: r.get_file_offset(),
        len: r.get_len(),
        pool_id: r.get_pool_id(),
        chunk_id: decode_chunk_id(r.get_chunk_id().map_err(capnp_err)?)?,
        chunk_offset: r.get_chunk_offset(),
        protection: read_protection(r.get_protection().map_err(capnp_err)?)?,
        sealed: r.get_sealed(),
        shared: r.get_shared(),
    })
}

pub(crate) fn write_dir_entry(e: &DirEntry, mut b: cp::dir_entry::Builder<'_>) {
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

pub(crate) fn read_dir_entry(r: cp::dir_entry::Reader<'_>) -> Result<DirEntry, RpcCodecError> {
    match r.which().map_err(|e| RpcCodecError::Capnp(e.to_string()))? {
        cp::dir_entry::Inode(id) => Ok(DirEntry::Inode(id)),
        cp::dir_entry::Delegation(d) => {
            let d = d.map_err(capnp_err)?;
            Ok(DirEntry::Delegation {
                child_shard: d.get_child_shard(),
                child_root_inode: d.get_child_root_inode(),
            })
        }
    }
}

pub(crate) fn write_inode(inode: &Inode, mut b: cp::inode::Builder<'_>) {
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
        let mut exts = b.reborrow().init_extents(inode.extents.len() as u32);
        for (i, ext) in inode.extents.iter().enumerate() {
            write_file_extent(ext, exts.reborrow().get(i as u32));
        }
    }
    b.set_nlink(inode.nlink);
}

pub(crate) fn read_inode(r: cp::inode::Reader<'_>) -> Result<Inode, RpcCodecError> {
    let parent = if r.get_has_parent() {
        Some(r.get_parent())
    } else {
        None
    };
    let kind = match r
        .get_kind()
        .map_err(|e| RpcCodecError::Capnp(e.to_string()))?
    {
        cp::InodeKind::Dir => InodeKind::Dir,
        cp::InodeKind::File => InodeKind::File,
    };
    let meta = read_inode_meta(r.get_meta().map_err(capnp_err)?)?;
    let settings = if r.has_settings() {
        Some(read_dir_settings(r.get_settings().map_err(capnp_err)?)?)
    } else {
        None
    };
    let mut extents = Vec::new();
    if r.has_extents() {
        let er = r.get_extents().map_err(capnp_err)?;
        let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "extents")?;
        extents.reserve(n);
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
        nlink: r.get_nlink().max(1),
    })
}

pub(crate) fn write_snapshot(s: &SubtreeSnapshotWire, mut b: cp::subtree_snapshot::Builder<'_>) {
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

pub(crate) fn read_snapshot(
    r: cp::subtree_snapshot::Reader<'_>,
) -> Result<SubtreeSnapshotWire, RpcCodecError> {
    let mut inodes = Vec::new();
    if r.has_inodes() {
        let ir = r.get_inodes().map_err(capnp_err)?;
        let n = check_list_len(ir.len(), MAX_SUBTREE_ITEMS, "snapshot.inodes")?;
        inodes.reserve(n);
        for i in ir.iter() {
            inodes.push(read_inode(i)?);
        }
    }
    let mut dir_entries = Vec::new();
    if r.has_dir_entries() {
        let dr = r.get_dir_entries().map_err(capnp_err)?;
        let n = check_list_len(dr.len(), MAX_SUBTREE_ITEMS, "snapshot.dir_entries")?;
        dir_entries.reserve(n);
        for d in dr.iter() {
            let parent = d.get_parent();
            let name = read_text_capped(d.get_name(), MAX_NAME_BYTES, "snapshot.dir_entry.name")?;
            if !d.has_entry() {
                return Err(RpcCodecError::MissingField {
                    field: "SubtreeDirEntry.entry",
                });
            }
            let entry = read_dir_entry(d.get_entry().map_err(capnp_err)?)?;
            dir_entries.push(((parent, name), entry));
        }
    }
    let mut chunks_to_gc = Vec::new();
    if r.has_chunks_to_gc() {
        let cr = r.get_chunks_to_gc().map_err(capnp_err)?;
        let n = check_list_len(cr.len(), MAX_SUBTREE_ITEMS, "snapshot.chunks_to_gc")?;
        chunks_to_gc.reserve(n);
        for c in cr.iter() {
            chunks_to_gc.push(decode_chunk_id(c.map_err(capnp_err)?)?);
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
