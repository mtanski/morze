//! Dense (packed) Cap'n Proto codecs for `lfsnode` durable & coordinator KV types.
//!
//! All helpers use `capnp::serialize_packed` (zero-byte RLE packing) so on-disk
//! WAL entries, LSM SST values, checkpoints, and KV records stay compact while
//! remaining strictly append-only upgrade-safe.

use std::collections::BTreeMap;

use capnp::message::{Builder, HeapAllocator, ReaderOptions};
use capnp::serialize_packed;
use cnode::ChunkId;

use crate::lfs_disk_capnp as cp;
use crate::model::{
    AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsProtectionSpec,
    Inode, InodeKind, InodeMeta, WriteMode,
};
use crate::wire::LfsNodeInfo;

pub const DEFAULT_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(64 * 1024 * 1024),
    nesting_limit: 64,
};

pub fn encode_packed(msg: &Builder<HeapAllocator>) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    serialize_packed::write_message(&mut out, msg).map_err(|e| format!("capnp pack: {e}"))?;
    Ok(out)
}

pub fn read_packed(
    mut bytes: &[u8],
) -> Result<capnp::message::Reader<capnp::serialize::OwnedSegments>, String> {
    serialize_packed::read_message(&mut bytes, DEFAULT_READER_OPTIONS)
        .map_err(|e| format!("capnp unpack: {e}"))
}

pub fn read_chunk_id(bytes: &[u8]) -> Result<ChunkId, String> {
    if bytes.len() != 16 {
        return Err(format!("expected 16-byte ChunkId, got {}", bytes.len()));
    }
    let mut arr = [0u8; 16];
    arr.copy_from_slice(bytes);
    Ok(u128::from_le_bytes(arr))
}

pub fn write_protection(p: &FsProtectionSpec, b: cp::fs_protection_spec::Builder<'_>) {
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

pub fn read_protection(r: cp::fs_protection_spec::Reader<'_>) -> Result<FsProtectionSpec, String> {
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

pub fn write_dir_settings(s: &DirSettings, mut b: cp::dir_settings::Builder<'_>) {
    if let Some(pool_id) = s.pool_id {
        b.set_has_pool_id(true);
        b.set_pool_id(pool_id);
    }
    if let Some(ref prot) = s.default_protection {
        write_protection(prot, b.reborrow().init_default_protection());
    }
    if let Some(ref wm) = s.default_write_mode {
        let mut wmb = b.reborrow().init_default_write_mode();
        match wm {
            WriteMode::RollingAppend { target_chunk_bytes } => {
                wmb.set_rolling_append(*target_chunk_bytes);
            }
            WriteMode::TailAppend { max_chunk_bytes } => {
                wmb.set_tail_append(*max_chunk_bytes);
            }
        }
    }
    if let Some(cm) = s.commit_mode {
        b.set_has_commit_mode(true);
        b.set_commit_mode(match cm {
            AppendCommitMode::PerFlush => cp::AppendCommitMode::PerFlush,
            AppendCommitMode::OnSealOrRollover => cp::AppendCommitMode::OnSealOrRollover,
        });
    }
    if let Some(comp) = s.compression {
        b.set_has_compression(true);
        b.set_compression(match comp {
            CompressionMode::None => cp::CompressionMode::None,
            CompressionMode::Lz4 => cp::CompressionMode::Lz4,
            CompressionMode::Zstd => cp::CompressionMode::Zstd,
        });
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

pub fn read_dir_settings(r: cp::dir_settings::Reader<'_>) -> Result<DirSettings, String> {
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
        let wmr = r.get_default_write_mode().map_err(|e| e.to_string())?;
        Some(match wmr.which().map_err(|e| e.to_string())? {
            cp::write_mode::RollingAppend(v) => WriteMode::RollingAppend {
                target_chunk_bytes: v,
            },
            cp::write_mode::TailAppend(v) => WriteMode::TailAppend { max_chunk_bytes: v },
        })
    } else {
        None
    };
    let commit_mode = if r.get_has_commit_mode() {
        Some(match r.get_commit_mode().map_err(|e| e.to_string())? {
            cp::AppendCommitMode::PerFlush => AppendCommitMode::PerFlush,
            cp::AppendCommitMode::OnSealOrRollover => AppendCommitMode::OnSealOrRollover,
        })
    } else {
        None
    };
    let compression = if r.get_has_compression() {
        Some(match r.get_compression().map_err(|e| e.to_string())? {
            cp::CompressionMode::None => CompressionMode::None,
            cp::CompressionMode::Lz4 => CompressionMode::Lz4,
            cp::CompressionMode::Zstd => CompressionMode::Zstd,
        })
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

pub fn write_inode_meta(m: &InodeMeta, mut b: cp::inode_meta::Builder<'_>) {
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

pub fn read_inode_meta(r: cp::inode_meta::Reader<'_>) -> Result<InodeMeta, String> {
    let mut xattrs = BTreeMap::new();
    if r.has_xattrs() {
        let xs = r.get_xattrs().map_err(|e| e.to_string())?;
        for xr in xs.iter() {
            let k = xr.get_key().map_err(|e| e.to_string())?.to_str().map_err(|e| e.to_string())?.to_owned();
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

pub fn write_file_extent(e: &FileExtent, mut b: cp::file_extent::Builder<'_>) {
    b.set_file_offset(e.file_offset);
    b.set_len(e.len);
    b.set_pool_id(e.pool_id);
    b.set_chunk_id(&e.chunk_id.to_le_bytes());
    b.set_chunk_offset(e.chunk_offset);
    write_protection(&e.protection, b.reborrow().init_protection());
    b.set_sealed(e.sealed);
}

pub fn read_file_extent(r: cp::file_extent::Reader<'_>) -> Result<FileExtent, String> {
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

pub fn write_dir_entry(e: &DirEntry, mut b: cp::dir_entry::Builder<'_>) {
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

pub fn read_dir_entry(r: cp::dir_entry::Reader<'_>) -> Result<DirEntry, String> {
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

pub fn write_inode(inode: &Inode, mut b: cp::inode::Builder<'_>) {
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

pub fn read_inode(r: cp::inode::Reader<'_>) -> Result<Inode, String> {
    let parent = if r.get_has_parent() {
        Some(r.get_parent())
    } else {
        None
    };
    let kind = match r.get_kind().map_err(|e| e.to_string())? {
        cp::InodeKind::Dir => InodeKind::Dir,
        cp::InodeKind::File => InodeKind::File,
    };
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
        extents.reserve(er.len() as usize);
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

pub fn encode_inode_packed(inode: &Inode) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    write_inode(inode, msg.init_root());
    encode_packed(&msg)
}

pub fn decode_inode_packed(bytes: &[u8]) -> Result<Inode, String> {
    let reader = read_packed(bytes)?;
    read_inode(reader.get_root().map_err(|e| e.to_string())?)
}

pub fn encode_dir_entry_packed(entry: &DirEntry) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    write_dir_entry(entry, msg.init_root());
    encode_packed(&msg)
}

pub fn decode_dir_entry_packed(bytes: &[u8]) -> Result<DirEntry, String> {
    let reader = read_packed(bytes)?;
    read_dir_entry(reader.get_root().map_err(|e| e.to_string())?)
}

pub fn encode_node_info_packed(info: &LfsNodeInfo) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::lfs_node_info::Builder<'_>>();
    b.set_node_id(info.node_id);
    b.set_addr(info.addr.as_str());
    let mut la = b.init_lane_addrs(info.lane_addrs.len() as u32);
    for (i, addr) in info.lane_addrs.iter().enumerate() {
        la.set(i as u32, addr.as_str());
    }
    encode_packed(&msg)
}

pub fn decode_node_info_packed(bytes: &[u8]) -> Result<LfsNodeInfo, String> {
    let reader = read_packed(bytes)?;
    let r = reader
        .get_root::<cp::lfs_node_info::Reader<'_>>()
        .map_err(|e| e.to_string())?;
    let mut lane_addrs = Vec::new();
    if r.has_lane_addrs() {
        let lr = r.get_lane_addrs().map_err(|e| e.to_string())?;
        for s in lr.iter() {
            lane_addrs.push(s.map_err(|e| e.to_string())?.to_str().map_err(|e| e.to_string())?.to_owned());
        }
    }
    Ok(LfsNodeInfo {
        node_id: r.get_node_id(),
        addr: r.get_addr().map_err(|e| e.to_string())?.to_str().map_err(|e| e.to_string())?.to_owned(),
        lane_addrs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_inode_and_dirent_roundtrip() {
        let inode = Inode {
            id: 42,
            parent: Some(1),
            kind: InodeKind::File,
            meta: InodeMeta::new(1000, 1000, 0o644, 1_700_000_000_000),
            settings: None,
            extents: vec![FileExtent {
                file_offset: 0,
                len: 65536,
                pool_id: 2,
                chunk_id: u128::from_le_bytes([7u8; 16]),
                chunk_offset: 0,
                protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
                sealed: true,
            }],
        };
        let packed = encode_inode_packed(&inode).expect("pack inode");
        let decoded = decode_inode_packed(&packed).expect("unpack inode");
        assert_eq!(decoded, inode);

        let de = DirEntry::Inode(42);
        let de_packed = encode_dir_entry_packed(&de).expect("pack dirent");
        let de_decoded = decode_dir_entry_packed(&de_packed).expect("unpack dirent");
        assert_eq!(de_decoded, de);

        let info = LfsNodeInfo {
            node_id: 3,
            addr: "127.0.0.1:9000".into(),
            lane_addrs: vec!["127.0.0.1:9000".into(), "127.0.0.1:9001".into()],
        };
        let info_packed = encode_node_info_packed(&info).expect("pack node info");
        assert_eq!(decode_node_info_packed(&info_packed).unwrap(), info);
    }
}
