//! Dense (packed) Cap'n Proto codecs for `lfsnode` durable & coordinator KV types.
//!
//! All helpers use `capnp::serialize_packed` (zero-byte RLE packing) with explicit
//! pre-allocation limits on every list, text, and data field.

mod wal;

use std::collections::BTreeMap;

use capnp::message::{Builder, HeapAllocator, ReaderOptions};
use capnp::serialize_packed;
use cnode::ChunkId;

use crate::lfs_disk_capnp as cp;
use crate::model::{
    AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsProtectionSpec,
    Inode, InodeKind, InodeMeta, WriteMode,
};
use crate::rpc_codec::{
    MAX_NAME_BYTES, MAX_RPC_EXTENTS, MAX_RPC_XATTRS, MAX_XATTR_VALUE_BYTES,
};
use crate::wire::LfsNodeInfo;

pub use wal::{
    decode_checkpoint_packed, decode_log_manifest_packed, decode_lsm_wal_state_packed,
    decode_shard_record_packed, decode_wal_op_packed, encode_checkpoint_packed,
    encode_log_manifest_packed, encode_lsm_wal_state_packed, encode_shard_record_packed,
    encode_wal_op_packed,
};

/// Maximum number of per-lane addresses accepted when decoding `LfsNodeInfo`.
pub const MAX_LANE_ADDRS: usize = 256;

pub const DEFAULT_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(64 * 1024 * 1024),
    nesting_limit: 64,
};

pub(crate) fn check_list_len(len: u32, max: usize, field: &'static str) -> Result<usize, String> {
    let n = len as usize;
    if n > max {
        return Err(format!("{field} length {n} exceeds limit {max}"));
    }
    Ok(n)
}

pub(crate) fn check_bytes_len(len: usize, max: usize, field: &'static str) -> Result<(), String> {
    if len > max {
        return Err(format!("{field} length {len} exceeds limit {max}"));
    }
    Ok(())
}

pub(crate) fn read_text_capped(
    res: capnp::Result<capnp::text::Reader<'_>>,
    max: usize,
    field: &'static str,
) -> Result<String, String> {
    let s = res
        .map_err(|e| e.to_string())?
        .to_str()
        .map_err(|e| e.to_string())?;
    check_bytes_len(s.len(), max, field)?;
    Ok(s.to_owned())
}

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
    let arr: [u8; 16] = bytes
        .try_into()
        .map_err(|_| format!("expected 16-byte ChunkId, got {}", bytes.len()))?;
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
    if let Some(wm) = s.default_write_mode {
        let mut wmb = b.reborrow().init_default_write_mode();
        match wm {
            WriteMode::RollingAppend { target_chunk_bytes } => {
                wmb.set_rolling_append(target_chunk_bytes);
            }
            WriteMode::TailAppend { max_chunk_bytes } => {
                wmb.set_tail_append(max_chunk_bytes);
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
    Ok(DirSettings {
        pool_id: r.get_has_pool_id().then(|| r.get_pool_id()),
        default_protection: if r.has_default_protection() {
            Some(read_protection(
                r.get_default_protection().map_err(|e| e.to_string())?,
            )?)
        } else {
            None
        },
        default_write_mode,
        commit_mode: if r.get_has_commit_mode() {
            Some(match r.get_commit_mode().map_err(|e| e.to_string())? {
                cp::AppendCommitMode::PerFlush => AppendCommitMode::PerFlush,
                cp::AppendCommitMode::OnSealOrRollover => AppendCommitMode::OnSealOrRollover,
            })
        } else {
            None
        },
        compression: if r.get_has_compression() {
            Some(match r.get_compression().map_err(|e| e.to_string())? {
                cp::CompressionMode::None => CompressionMode::None,
                cp::CompressionMode::Lz4 => CompressionMode::Lz4,
                cp::CompressionMode::Zstd => CompressionMode::Zstd,
            })
        } else {
            None
        },
        split_threshold: r.get_has_split_threshold().then(|| r.get_split_threshold()),
        merge_threshold: r.get_has_merge_threshold().then(|| r.get_merge_threshold()),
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
        let _ = check_list_len(xs.len(), MAX_RPC_XATTRS, "disk.xattrs")?;
        for xr in xs.iter() {
            let k = read_text_capped(xr.get_key(), MAX_NAME_BYTES, "disk.xattr.key")?;
            let v = xr.get_value().map_err(|e| e.to_string())?;
            check_bytes_len(v.len(), MAX_XATTR_VALUE_BYTES, "disk.xattr.value")?;
            xattrs.insert(k, v.to_vec());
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
    b.set_shared(e.shared);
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
        shared: r.get_shared(),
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
        let mut exts = b.reborrow().init_extents(inode.extents.len() as u32);
        for (i, ext) in inode.extents.iter().enumerate() {
            write_file_extent(ext, exts.reborrow().get(i as u32));
        }
    }
    b.set_nlink(inode.nlink);
}

pub fn read_inode(r: cp::inode::Reader<'_>) -> Result<Inode, String> {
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
        let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "disk.inode.extents")?;
        extents.reserve(n);
        for e in er.iter() {
            extents.push(read_file_extent(e)?);
        }
    }
    Ok(Inode {
        id: r.get_id(),
        parent: r.get_has_parent().then(|| r.get_parent()),
        kind,
        meta,
        settings,
        extents,
        nlink: r.get_nlink().max(1),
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
        let n = check_list_len(lr.len(), MAX_LANE_ADDRS, "node_info.lane_addrs")?;
        lane_addrs.reserve(n);
        for s in lr.iter() {
            let addr = s
                .map_err(|e| e.to_string())?
                .to_str()
                .map_err(|e| e.to_string())?;
            check_bytes_len(addr.len(), MAX_NAME_BYTES, "node_info.lane_addr")?;
            lane_addrs.push(addr.to_owned());
        }
    }
    Ok(LfsNodeInfo {
        node_id: r.get_node_id(),
        addr: read_text_capped(r.get_addr(), MAX_NAME_BYTES, "node_info.addr")?,
        lane_addrs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        FsShardRecord, LogManifest, LsmWalState, SegmentMeta, ShardCheckpoint, ShardState, WalOp,
    };

    fn sample_extent(shared: bool) -> FileExtent {
        FileExtent {
            file_offset: 0,
            len: 65536,
            pool_id: 2,
            chunk_id: u128::from_le_bytes([7u8; 16]),
            chunk_offset: 0,
            protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
            sealed: true,
            shared,
        }
    }

    fn sample_inode(nlink: u32) -> Inode {
        Inode {
            id: 42,
            parent: Some(1),
            kind: InodeKind::File,
            meta: InodeMeta::new(1000, 1000, 0o644, 1_700_000_000_000),
            settings: None,
            extents: vec![sample_extent(true)],
            nlink,
        }
    }

    #[test]
    fn packed_records_roundtrip() {
        let inode = sample_inode(3);
        let packed = encode_inode_packed(&inode).expect("pack inode");
        assert_eq!(decode_inode_packed(&packed).unwrap(), inode);

        let mut zero_nlink = sample_inode(0);
        zero_nlink.nlink = 0;
        let zp = encode_inode_packed(&zero_nlink).unwrap();
        assert_eq!(decode_inode_packed(&zp).unwrap().nlink, 1);

        let de = DirEntry::Inode(42);
        let de_packed = encode_dir_entry_packed(&de).unwrap();
        assert_eq!(decode_dir_entry_packed(&de_packed).unwrap(), de);

        let info = LfsNodeInfo {
            node_id: 3,
            addr: "127.0.0.1:9000".into(),
            lane_addrs: vec!["127.0.0.1:9000".into(), "127.0.0.1:9001".into()],
        };
        let info_packed = encode_node_info_packed(&info).unwrap();
        assert_eq!(decode_node_info_packed(&info_packed).unwrap(), info);

        let mut inodes = BTreeMap::new();
        inodes.insert(42, inode.clone());
        let ckpt = ShardCheckpoint {
            shard_id: 1,
            root_inode: 1,
            applied_lsn: 123,
            next_inode: 100,
            inode_hi: 1000,
            inodes,
            dir_entries: vec![((1, "f".into()), DirEntry::Inode(42))],
        };
        let cp = encode_checkpoint_packed(&ckpt).unwrap();
        assert_eq!(decode_checkpoint_packed(&cp).unwrap(), ckpt);

        let rec = FsShardRecord {
            shard_id: 1,
            root_inode: 1,
            parent_shard: Some(0),
            leader_lfsnode: Some(2),
            lease_epoch: 5,
            lease_until_ms: 9999,
            state: ShardState::Active,
            meta_pool_id: 3,
            checkpoint_chunk: Some(0x1234),
            applied_lsn: 123,
            next_inode_lo: 100,
            next_inode_hi: 1000,
            merge_deadline_ms: 12_345,
        };
        let rp = encode_shard_record_packed(&rec).unwrap();
        assert_eq!(decode_shard_record_packed(&rp).unwrap(), rec);

        let lws = LsmWalState {
            chunk_id: 0xabcd,
            seq: 9,
        };
        let lp = encode_lsm_wal_state_packed(&lws).unwrap();
        assert_eq!(decode_lsm_wal_state_packed(&lp).unwrap(), lws);

        let manifest = LogManifest {
            log_name: "shard-1".into(),
            epoch: 4,
            next_seg_id: 2,
            trimmed_lsn: 10,
            segments: vec![SegmentMeta {
                seg_id: 1,
                pool_id: 3,
                chunk_id: 0x9999,
                start_lsn: 10,
                end_lsn: Some(20),
                byte_len: 4096,
                sealed: true,
            }],
        };
        let mp = encode_log_manifest_packed(&manifest).unwrap();
        assert_eq!(decode_log_manifest_packed(&mp).unwrap(), manifest);
    }

    #[test]
    fn wal_ops_roundtrip() {
        let meta = InodeMeta::new(1, 2, 0o644, 100);
        let ops = vec![
            WalOp::Hardlink {
                src_inode: 42,
                dst_parent: 1,
                dst_name: "hl".into(),
                now_ms: 10,
            },
            WalOp::Reflink {
                src_inode: 42,
                dst_parent: 1,
                dst_name: "rl".into(),
                dst_inode: 43,
                src_offset: 0,
                len: Some(4096),
                now_ms: 11,
            },
            WalOp::Reflink {
                src_inode: 42,
                dst_parent: 1,
                dst_name: "rl2".into(),
                dst_inode: 44,
                src_offset: 128,
                len: None,
                now_ms: 12,
            },
            WalOp::MarkExtentsShared {
                inode: 42,
                now_ms: 13,
            },
            WalOp::CreateReflink {
                parent: 1,
                name: "crl".into(),
                inode: 45,
                meta,
                extents: vec![sample_extent(true)],
                now_ms: 14,
            },
        ];
        for op in &ops {
            let bytes = encode_wal_op_packed(op).unwrap();
            assert_eq!(&decode_wal_op_packed(&bytes).unwrap(), op);
        }
    }

    #[test]
    fn node_info_rejects_oversized_lane_addrs() {
        let info = LfsNodeInfo {
            node_id: 7,
            addr: "127.0.0.1:9000".into(),
            lane_addrs: (0..=MAX_LANE_ADDRS)
                .map(|i| format!("127.0.0.1:{}", 10000 + i))
                .collect(),
        };
        let packed = encode_node_info_packed(&info).expect("pack oversized lane_addrs");
        let err = decode_node_info_packed(&packed).expect_err("oversized lane_addrs must fail");
        assert!(err.contains("node_info.lane_addrs"), "unexpected error: {err}");
    }

    #[test]
    fn deterministic_seeded_fuzz_disk_decoders() {
        let mut seed = 0xfeed_face_cafe_babeu64;
        let mut next_u64 = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut buf = Vec::with_capacity(128);
        for _ in 0..512 {
            buf.clear();
            let len = (next_u64() as usize) % 96;
            for _ in 0..len {
                buf.push((next_u64() & 0xff) as u8);
            }
            let _ = decode_inode_packed(&buf);
            let _ = decode_dir_entry_packed(&buf);
            let _ = decode_node_info_packed(&buf);
            let _ = decode_wal_op_packed(&buf);
            let _ = decode_checkpoint_packed(&buf);
            let _ = decode_shard_record_packed(&buf);
            let _ = decode_lsm_wal_state_packed(&buf);
            let _ = decode_log_manifest_packed(&buf);
        }
    }
}
