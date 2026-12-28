//! Dense (packed) Cap'n Proto codecs for `lfsnode`-local durable & KV records.
//!
//! All helpers use `capnp::serialize_packed` (zero-byte RLE packing) via
//! `morze_lfs_proto::disk_codec` and `morze_lfs_proto::lfs_disk_capnp`.

use std::collections::BTreeMap;

use capnp::message::Builder;
pub use morze_lfs_proto::disk_codec::{decode_node_info_packed, encode_node_info_packed};
use morze_lfs_proto::disk_codec::{
    encode_packed, read_chunk_id, read_dir_entry, read_dir_settings, read_file_extent, read_inode,
    read_inode_meta, read_packed, write_dir_entry, write_dir_settings, write_file_extent,
    write_inode, write_inode_meta,
};
use morze_lfs_proto::lfs_disk_capnp as cp;
use morze_log::{LogManifest, SegmentMeta};

use crate::lsm_store::LsmWalState;
use crate::model::{DirEntry, FsError, Inode};
use crate::shard_table::{FsShardRecord, InodeId, ShardState};
use crate::wal::{ShardCheckpoint, WalOp};

const MAX_WAL_PREALLOC: usize = 1_024;

fn corrupt(msg: impl Into<String>) -> FsError {
    FsError::Corrupt(msg.into())
}

fn write_dir_entry_kv(
    parent: InodeId,
    name: &str,
    entry: &DirEntry,
    mut b: cp::dir_entry_kv::Builder<'_>,
) {
    b.set_parent(parent);
    b.set_name(name);
    write_dir_entry(entry, b.init_entry());
}

fn read_dir_entry_kv(r: cp::dir_entry_kv::Reader<'_>) -> Result<((InodeId, String), DirEntry), FsError> {
    let parent = r.get_parent();
    let name = r
        .get_name()
        .map_err(|e| corrupt(e.to_string()))?
        .to_str()
        .map_err(|e| corrupt(e.to_string()))?
        .to_owned();
    let entry = read_dir_entry(r.get_entry().map_err(|e| corrupt(e.to_string()))?)
        .map_err(corrupt)?;
    Ok(((parent, name), entry))
}

fn write_wal_op(op: &WalOp, b: cp::wal_op::Builder<'_>) {
    match op {
        WalOp::Mkdir {
            parent,
            name,
            inode,
            meta,
            settings,
        } => {
            let mut c = b.init_mkdir();
            c.set_parent(*parent);
            c.set_name(name.as_str());
            c.set_inode(*inode);
            write_inode_meta(meta, c.reborrow().init_meta());
            if let Some(ref s) = settings {
                write_dir_settings(s, c.init_settings());
            }
        }
        WalOp::Create {
            parent,
            name,
            inode,
            meta,
            settings,
        } => {
            let mut c = b.init_create();
            c.set_parent(*parent);
            c.set_name(name.as_str());
            c.set_inode(*inode);
            write_inode_meta(meta, c.reborrow().init_meta());
            if let Some(ref s) = settings {
                write_dir_settings(s, c.init_settings());
            }
        }
        WalOp::Unlink {
            parent,
            name,
            inode,
        } => {
            let mut u = b.init_unlink();
            u.set_parent(*parent);
            u.set_name(name.as_str());
            u.set_inode(*inode);
        }
        WalOp::Rmdir {
            parent,
            name,
            inode,
        } => {
            let mut r = b.init_rmdir();
            r.set_parent(*parent);
            r.set_name(name.as_str());
            r.set_inode(*inode);
        }
        WalOp::Rename {
            src_parent,
            src_name,
            dst_parent,
            dst_name,
            inode,
            now_ms,
            replaced_inode,
        } => {
            let mut rn = b.init_rename();
            rn.set_src_parent(*src_parent);
            rn.set_src_name(src_name.as_str());
            rn.set_dst_parent(*dst_parent);
            rn.set_dst_name(dst_name.as_str());
            rn.set_inode(*inode);
            rn.set_now_ms(*now_ms);
            if let Some(rep) = replaced_inode {
                rn.set_has_replaced_inode(true);
                rn.set_replaced_inode(*rep);
            }
        }
        WalOp::SetPerms {
            inode,
            uid,
            gid,
            mode,
            now_ms,
        } => {
            let mut sp = b.init_set_perms();
            sp.set_inode(*inode);
            sp.set_uid(*uid);
            sp.set_gid(*gid);
            sp.set_mode(*mode);
            sp.set_now_ms(*now_ms);
        }
        WalOp::SetDirSettings {
            inode,
            settings,
            now_ms,
        } => {
            let mut sd = b.init_set_dir_settings();
            sd.set_inode(*inode);
            write_dir_settings(settings, sd.reborrow().init_settings());
            sd.set_now_ms(*now_ms);
        }
        WalOp::CommitRollingAppend {
            inode,
            extent,
            new_size,
            now_ms,
        } => {
            let mut ra = b.init_commit_rolling_append();
            ra.set_inode(*inode);
            write_file_extent(extent, ra.reborrow().init_extent());
            ra.set_new_size(*new_size);
            ra.set_now_ms(*now_ms);
        }
        WalOp::CommitTailAppend {
            inode,
            new_tail_len,
            new_size,
            now_ms,
        } => {
            let mut ta = b.init_commit_tail_append();
            ta.set_inode(*inode);
            ta.set_new_tail_len(*new_tail_len);
            ta.set_new_size(*new_size);
            ta.set_now_ms(*now_ms);
        }
        WalOp::SealFile { inode, now_ms } => {
            let mut sf = b.init_seal_file();
            sf.set_inode(*inode);
            sf.set_now_ms(*now_ms);
        }
        WalOp::ReplaceExtents {
            inode,
            expected_extents_len,
            new_extents,
            now_ms,
        } => {
            let mut re = b.init_replace_extents();
            re.set_inode(*inode);
            re.set_expected_extents_len(*expected_extents_len as u64);
            let mut exts = re.reborrow().init_new_extents(new_extents.len() as u32);
            for (i, ext) in new_extents.iter().enumerate() {
                write_file_extent(ext, exts.reborrow().get(i as u32));
            }
            re.set_now_ms(*now_ms);
        }
        WalOp::InstallDelegation {
            parent,
            name,
            child_shard,
            child_root_inode,
            removed_inodes,
        } => {
            let mut d = b.init_install_delegation();
            d.set_parent(*parent);
            d.set_name(name.as_str());
            d.set_child_shard(*child_shard);
            d.set_child_root_inode(*child_root_inode);
            let mut rem = d.init_removed_inodes(removed_inodes.len() as u32);
            for (i, id) in removed_inodes.iter().enumerate() {
                rem.set(i as u32, *id);
            }
        }
        WalOp::RemoveDelegationAndImport {
            parent,
            name,
            inodes,
            dir_entries,
        } => {
            let mut d = b.init_remove_delegation_and_import();
            d.set_parent(*parent);
            d.set_name(name.as_str());
            let mut ins = d.reborrow().init_inodes(inodes.len() as u32);
            for (i, inode) in inodes.iter().enumerate() {
                write_inode(inode, ins.reborrow().get(i as u32));
            }
            let mut des = d.init_dir_entries(dir_entries.len() as u32);
            for (i, ((p, n), entry)) in dir_entries.iter().enumerate() {
                write_dir_entry_kv(*p, n.as_str(), entry, des.reborrow().get(i as u32));
            }
        }
    }
}

fn read_create_op(
    r: cp::wal_op::create_op::Reader<'_>,
) -> Result<(InodeId, String, InodeId, crate::model::InodeMeta, Option<crate::model::DirSettings>), FsError> {
    let parent = r.get_parent();
    let name = r
        .get_name()
        .map_err(|e| corrupt(e.to_string()))?
        .to_str()
        .map_err(|e| corrupt(e.to_string()))?
        .to_owned();
    let inode = r.get_inode();
    let meta = read_inode_meta(r.get_meta().map_err(|e| corrupt(e.to_string()))?)
        .map_err(corrupt)?;
    let settings = if r.has_settings() {
        Some(
            read_dir_settings(r.get_settings().map_err(|e| corrupt(e.to_string()))?)
                .map_err(corrupt)?,
        )
    } else {
        None
    };
    Ok((parent, name, inode, meta, settings))
}

fn read_remove_op(
    r: cp::wal_op::remove_op::Reader<'_>,
) -> Result<(InodeId, String, InodeId), FsError> {
    let parent = r.get_parent();
    let name = r
        .get_name()
        .map_err(|e| corrupt(e.to_string()))?
        .to_str()
        .map_err(|e| corrupt(e.to_string()))?
        .to_owned();
    let inode = r.get_inode();
    Ok((parent, name, inode))
}

fn read_wal_op(r: cp::wal_op::Reader<'_>) -> Result<WalOp, FsError> {
    match r.which().map_err(|e| corrupt(e.to_string()))? {
        cp::wal_op::Mkdir(m) => {
            let (parent, name, inode, meta, settings) =
                read_create_op(m.map_err(|e| corrupt(e.to_string()))?)?;
            Ok(WalOp::Mkdir {
                parent,
                name,
                inode,
                meta,
                settings,
            })
        }
        cp::wal_op::Create(c) => {
            let (parent, name, inode, meta, settings) =
                read_create_op(c.map_err(|e| corrupt(e.to_string()))?)?;
            Ok(WalOp::Create {
                parent,
                name,
                inode,
                meta,
                settings,
            })
        }
        cp::wal_op::Unlink(u) => {
            let (parent, name, inode) = read_remove_op(u.map_err(|e| corrupt(e.to_string()))?)?;
            Ok(WalOp::Unlink {
                parent,
                name,
                inode,
            })
        }
        cp::wal_op::Rmdir(rm) => {
            let (parent, name, inode) = read_remove_op(rm.map_err(|e| corrupt(e.to_string()))?)?;
            Ok(WalOp::Rmdir {
                parent,
                name,
                inode,
            })
        }
        cp::wal_op::Rename(rn) => {
            let rn = rn.map_err(|e| corrupt(e.to_string()))?;
            let replaced_inode = if rn.get_has_replaced_inode() {
                Some(rn.get_replaced_inode())
            } else {
                None
            };
            Ok(WalOp::Rename {
                src_parent: rn.get_src_parent(),
                src_name: rn
                    .get_src_name()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_str()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_owned(),
                dst_parent: rn.get_dst_parent(),
                dst_name: rn
                    .get_dst_name()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_str()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_owned(),
                inode: rn.get_inode(),
                now_ms: rn.get_now_ms(),
                replaced_inode,
            })
        }
        cp::wal_op::SetPerms(sp) => {
            let sp = sp.map_err(|e| corrupt(e.to_string()))?;
            Ok(WalOp::SetPerms {
                inode: sp.get_inode(),
                uid: sp.get_uid(),
                gid: sp.get_gid(),
                mode: sp.get_mode(),
                now_ms: sp.get_now_ms(),
            })
        }
        cp::wal_op::SetDirSettings(sd) => {
            let sd = sd.map_err(|e| corrupt(e.to_string()))?;
            Ok(WalOp::SetDirSettings {
                inode: sd.get_inode(),
                settings: read_dir_settings(
                    sd.get_settings().map_err(|e| corrupt(e.to_string()))?,
                )
                .map_err(corrupt)?,
                now_ms: sd.get_now_ms(),
            })
        }
        cp::wal_op::CommitRollingAppend(ra) => {
            let ra = ra.map_err(|e| corrupt(e.to_string()))?;
            Ok(WalOp::CommitRollingAppend {
                inode: ra.get_inode(),
                extent: read_file_extent(ra.get_extent().map_err(|e| corrupt(e.to_string()))?)
                    .map_err(corrupt)?,
                new_size: ra.get_new_size(),
                now_ms: ra.get_now_ms(),
            })
        }
        cp::wal_op::CommitTailAppend(ta) => {
            let ta = ta.map_err(|e| corrupt(e.to_string()))?;
            Ok(WalOp::CommitTailAppend {
                inode: ta.get_inode(),
                new_tail_len: ta.get_new_tail_len(),
                new_size: ta.get_new_size(),
                now_ms: ta.get_now_ms(),
            })
        }
        cp::wal_op::SealFile(sf) => {
            let sf = sf.map_err(|e| corrupt(e.to_string()))?;
            Ok(WalOp::SealFile {
                inode: sf.get_inode(),
                now_ms: sf.get_now_ms(),
            })
        }
        cp::wal_op::ReplaceExtents(re) => {
            let re = re.map_err(|e| corrupt(e.to_string()))?;
            let er = re.get_new_extents().map_err(|e| corrupt(e.to_string()))?;
            let mut new_extents = Vec::with_capacity((er.len() as usize).min(MAX_WAL_PREALLOC));
            for ext in er.iter() {
                new_extents.push(read_file_extent(ext).map_err(corrupt)?);
            }
            Ok(WalOp::ReplaceExtents {
                inode: re.get_inode(),
                expected_extents_len: re.get_expected_extents_len() as usize,
                new_extents,
                now_ms: re.get_now_ms(),
            })
        }
        cp::wal_op::InstallDelegation(d) => {
            let d = d.map_err(|e| corrupt(e.to_string()))?;
            let rr = d.get_removed_inodes().map_err(|e| corrupt(e.to_string()))?;
            let mut removed_inodes = Vec::with_capacity((rr.len() as usize).min(MAX_WAL_PREALLOC));
            for i in 0..rr.len() {
                removed_inodes.push(rr.get(i));
            }
            Ok(WalOp::InstallDelegation {
                parent: d.get_parent(),
                name: d
                    .get_name()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_str()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_owned(),
                child_shard: d.get_child_shard(),
                child_root_inode: d.get_child_root_inode(),
                removed_inodes,
            })
        }
        cp::wal_op::RemoveDelegationAndImport(d) => {
            let d = d.map_err(|e| corrupt(e.to_string()))?;
            let ir = d.get_inodes().map_err(|e| corrupt(e.to_string()))?;
            let mut inodes = Vec::with_capacity((ir.len() as usize).min(MAX_WAL_PREALLOC));
            for inr in ir.iter() {
                inodes.push(read_inode(inr).map_err(corrupt)?);
            }
            let der = d.get_dir_entries().map_err(|e| corrupt(e.to_string()))?;
            let mut dir_entries = Vec::with_capacity((der.len() as usize).min(MAX_WAL_PREALLOC));
            for r_kv in der.iter() {
                dir_entries.push(read_dir_entry_kv(r_kv)?);
            }
            Ok(WalOp::RemoveDelegationAndImport {
                parent: d.get_parent(),
                name: d
                    .get_name()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_str()
                    .map_err(|e| corrupt(e.to_string()))?
                    .to_owned(),
                inodes,
                dir_entries,
            })
        }
    }
}

pub fn encode_wal_op_packed(op: &WalOp) -> Result<Vec<u8>, FsError> {
    let mut msg = Builder::new_default();
    write_wal_op(op, msg.init_root());
    encode_packed(&msg).map_err(corrupt)
}

pub fn decode_wal_op_packed(bytes: &[u8]) -> Result<WalOp, FsError> {
    let reader = read_packed(bytes).map_err(corrupt)?;
    read_wal_op(reader.get_root().map_err(|e| corrupt(e.to_string()))?)
}

pub fn encode_checkpoint_packed(ckpt: &ShardCheckpoint) -> Result<Vec<u8>, FsError> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::shard_checkpoint::Builder<'_>>();
    b.set_shard_id(ckpt.shard_id);
    b.set_root_inode(ckpt.root_inode);
    b.set_applied_lsn(ckpt.applied_lsn);
    b.set_next_inode(ckpt.next_inode);
    b.set_inode_hi(ckpt.inode_hi);
    if !ckpt.inodes.is_empty() {
        let mut ins = b.reborrow().init_inodes(ckpt.inodes.len() as u32);
        for (i, inode) in ckpt.inodes.values().enumerate() {
            write_inode(inode, ins.reborrow().get(i as u32));
        }
    }
    if !ckpt.dir_entries.is_empty() {
        let mut des = b.init_dir_entries(ckpt.dir_entries.len() as u32);
        for (i, ((parent, name), entry)) in ckpt.dir_entries.iter().enumerate() {
            write_dir_entry_kv(*parent, name.as_str(), entry, des.reborrow().get(i as u32));
        }
    }
    encode_packed(&msg).map_err(corrupt)
}

pub fn decode_checkpoint_packed(bytes: &[u8]) -> Result<ShardCheckpoint, FsError> {
    let reader = read_packed(bytes).map_err(corrupt)?;
    let r = reader
        .get_root::<cp::shard_checkpoint::Reader<'_>>()
        .map_err(|e| corrupt(e.to_string()))?;
    let mut inodes: BTreeMap<InodeId, Inode> = BTreeMap::new();
    if r.has_inodes() {
        let ir = r.get_inodes().map_err(|e| corrupt(e.to_string()))?;
        for inr in ir.iter() {
            let inode = read_inode(inr).map_err(corrupt)?;
            inodes.insert(inode.id, inode);
        }
    }
    let mut dir_entries = Vec::new();
    if r.has_dir_entries() {
        let der = r.get_dir_entries().map_err(|e| corrupt(e.to_string()))?;
        dir_entries.reserve(der.len() as usize);
        for kv in der.iter() {
            dir_entries.push(read_dir_entry_kv(kv)?);
        }
    }
    Ok(ShardCheckpoint {
        shard_id: r.get_shard_id(),
        root_inode: r.get_root_inode(),
        applied_lsn: r.get_applied_lsn(),
        next_inode: r.get_next_inode(),
        inode_hi: r.get_inode_hi(),
        inodes,
        dir_entries,
    })
}

pub fn encode_shard_record_packed(rec: &FsShardRecord) -> Result<Vec<u8>, FsError> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::fs_shard_record::Builder<'_>>();
    b.set_shard_id(rec.shard_id);
    b.set_root_inode(rec.root_inode);
    if let Some(p) = rec.parent_shard {
        b.set_has_parent_shard(true);
        b.set_parent_shard(p);
    }
    if let Some(l) = rec.leader_lfsnode {
        b.set_has_leader_lfsnode(true);
        b.set_leader_lfsnode(l);
    }
    b.set_lease_epoch(rec.lease_epoch);
    b.set_lease_until_ms(rec.lease_until_ms);
    b.set_state(match rec.state {
        ShardState::Active => cp::ShardState::Active,
        ShardState::Splitting => cp::ShardState::Splitting,
        ShardState::Merging => cp::ShardState::Merging,
        ShardState::Dissolved => cp::ShardState::Dissolved,
    });
    b.set_meta_pool_id(rec.meta_pool_id);
    if let Some(cid) = rec.checkpoint_chunk {
        b.set_has_checkpoint_chunk(true);
        b.set_checkpoint_chunk(&cid.to_le_bytes());
    }
    b.set_applied_lsn(rec.applied_lsn);
    b.set_next_inode_lo(rec.next_inode_lo);
    b.set_next_inode_hi(rec.next_inode_hi);
    encode_packed(&msg).map_err(corrupt)
}

pub fn decode_shard_record_packed(bytes: &[u8]) -> Result<FsShardRecord, FsError> {
    let reader = read_packed(bytes).map_err(corrupt)?;
    let r = reader
        .get_root::<cp::fs_shard_record::Reader<'_>>()
        .map_err(|e| corrupt(e.to_string()))?;
    let parent_shard = if r.get_has_parent_shard() {
        Some(r.get_parent_shard())
    } else {
        None
    };
    let leader_lfsnode = if r.get_has_leader_lfsnode() {
        Some(r.get_leader_lfsnode())
    } else {
        None
    };
    let state = match r.get_state().map_err(|e| corrupt(e.to_string()))? {
        cp::ShardState::Active => ShardState::Active,
        cp::ShardState::Splitting => ShardState::Splitting,
        cp::ShardState::Merging => ShardState::Merging,
        cp::ShardState::Dissolved => ShardState::Dissolved,
    };
    let checkpoint_chunk = if r.get_has_checkpoint_chunk() {
        Some(
            read_chunk_id(r.get_checkpoint_chunk().map_err(|e| corrupt(e.to_string()))?)
                .map_err(corrupt)?,
        )
    } else {
        None
    };
    Ok(FsShardRecord {
        shard_id: r.get_shard_id(),
        root_inode: r.get_root_inode(),
        parent_shard,
        leader_lfsnode,
        lease_epoch: r.get_lease_epoch(),
        lease_until_ms: r.get_lease_until_ms(),
        state,
        meta_pool_id: r.get_meta_pool_id(),
        checkpoint_chunk,
        applied_lsn: r.get_applied_lsn(),
        next_inode_lo: r.get_next_inode_lo(),
        next_inode_hi: r.get_next_inode_hi(),
    })
}

pub fn encode_lsm_wal_state_packed(state: &LsmWalState) -> Result<Vec<u8>, FsError> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::lsm_wal_state::Builder<'_>>();
    b.set_chunk_id(&state.chunk_id.to_le_bytes());
    b.set_seq(state.seq);
    encode_packed(&msg).map_err(corrupt)
}

pub fn decode_lsm_wal_state_packed(bytes: &[u8]) -> Result<LsmWalState, FsError> {
    let reader = read_packed(bytes).map_err(corrupt)?;
    let r = reader
        .get_root::<cp::lsm_wal_state::Reader<'_>>()
        .map_err(|e| corrupt(e.to_string()))?;
    let chunk_id = read_chunk_id(r.get_chunk_id().map_err(|e| corrupt(e.to_string()))?)
        .map_err(corrupt)?;
    Ok(LsmWalState {
        chunk_id,
        seq: r.get_seq(),
    })
}

pub fn encode_log_manifest_packed(manifest: &LogManifest) -> Result<Vec<u8>, FsError> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::log_manifest::Builder<'_>>();
    b.set_log_name(manifest.log_name.as_str());
    b.set_epoch(manifest.epoch);
    b.set_next_seg_id(manifest.next_seg_id);
    b.set_trimmed_lsn(manifest.trimmed_lsn);
    if !manifest.segments.is_empty() {
        let mut segs = b.init_segments(manifest.segments.len() as u32);
        for (i, s) in manifest.segments.iter().enumerate() {
            let mut sb = segs.reborrow().get(i as u32);
            sb.set_seg_id(s.seg_id);
            sb.set_pool_id(s.pool_id);
            sb.set_chunk_id(&s.chunk_id.to_le_bytes());
            sb.set_start_lsn(s.start_lsn);
            if let Some(end) = s.end_lsn {
                sb.set_has_end_lsn(true);
                sb.set_end_lsn(end);
            }
            sb.set_byte_len(s.byte_len);
            sb.set_sealed(s.sealed);
        }
    }
    encode_packed(&msg).map_err(corrupt)
}

pub fn decode_log_manifest_packed(bytes: &[u8]) -> Result<LogManifest, FsError> {
    let reader = read_packed(bytes).map_err(corrupt)?;
    let r = reader
        .get_root::<cp::log_manifest::Reader<'_>>()
        .map_err(|e| corrupt(e.to_string()))?;
    let log_name = r
        .get_log_name()
        .map_err(|e| corrupt(e.to_string()))?
        .to_str()
        .map_err(|e| corrupt(e.to_string()))?
        .to_owned();
    let mut segments = Vec::new();
    if r.has_segments() {
        let sr = r.get_segments().map_err(|e| corrupt(e.to_string()))?;
        segments.reserve(sr.len() as usize);
        for s in sr.iter() {
            let chunk_id = read_chunk_id(s.get_chunk_id().map_err(|e| corrupt(e.to_string()))?)
                .map_err(corrupt)?;
            let end_lsn = if s.get_has_end_lsn() {
                Some(s.get_end_lsn())
            } else {
                None
            };
            segments.push(SegmentMeta {
                seg_id: s.get_seg_id(),
                pool_id: s.get_pool_id(),
                chunk_id,
                start_lsn: s.get_start_lsn(),
                end_lsn,
                byte_len: s.get_byte_len(),
                sealed: s.get_sealed(),
            });
        }
    }
    Ok(LogManifest {
        log_name,
        epoch: r.get_epoch(),
        next_seg_id: r.get_next_seg_id(),
        trimmed_lsn: r.get_trimmed_lsn(),
        segments,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        AppendCommitMode, CompressionMode, DirSettings, FileExtent, FsProtectionSpec, InodeKind,
        InodeMeta, WriteMode,
    };
    use morze_lfs_proto::disk_codec::{encode_dir_entry_packed, encode_inode_packed};

    #[test]
    fn packed_capnp_roundtrip_and_compactness() {
        let meta = InodeMeta::new(1000, 1000, 0o644, 1_700_000_000_000);
        let settings = DirSettings {
            pool_id: Some(2),
            default_protection: Some(FsProtectionSpec::Replicate { n: 3, w: 2 }),
            default_write_mode: Some(WriteMode::RollingAppend {
                target_chunk_bytes: 64 * 1024 * 1024,
            }),
            commit_mode: Some(AppendCommitMode::PerFlush),
            compression: Some(CompressionMode::Lz4),
            split_threshold: Some(100_000),
            merge_threshold: Some(10_000),
        };
        let extent = FileExtent {
            file_offset: 0,
            len: 65536,
            pool_id: 2,
            chunk_id: u128::from_le_bytes([7u8; 16]),
            chunk_offset: 0,
            protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
            sealed: true,
        };
        let inode = Inode {
            id: 42,
            parent: Some(1),
            kind: InodeKind::File,
            meta: meta.clone(),
            settings: None,
            extents: vec![extent.clone()],
        };
        let dir_entry = DirEntry::Inode(42);

        let wal_ops = vec![
            WalOp::Mkdir {
                parent: 1,
                name: "sub".into(),
                inode: 2,
                meta: meta.clone(),
                settings: Some(settings.clone()),
            },
            WalOp::Create {
                parent: 2,
                name: "file.bin".into(),
                inode: 42,
                meta: meta.clone(),
                settings: None,
            },
            WalOp::Unlink {
                parent: 2,
                name: "file.bin".into(),
                inode: 42,
            },
            WalOp::Rmdir {
                parent: 1,
                name: "sub".into(),
                inode: 2,
            },
            WalOp::Rename {
                src_parent: 1,
                src_name: "a".into(),
                dst_parent: 2,
                dst_name: "b".into(),
                inode: 42,
                now_ms: 1_700_000_000_123,
                replaced_inode: Some(99),
            },
            WalOp::SetPerms {
                inode: 42,
                uid: 0,
                gid: 0,
                mode: 0o600,
                now_ms: 1_700_000_000_456,
            },
            WalOp::SetDirSettings {
                inode: 2,
                settings: settings.clone(),
                now_ms: 1_700_000_000_789,
            },
            WalOp::CommitRollingAppend {
                inode: 42,
                extent: extent.clone(),
                new_size: 65536,
                now_ms: 1_700_000_001_000,
            },
            WalOp::CommitTailAppend {
                inode: 42,
                new_tail_len: 4096,
                new_size: 69632,
                now_ms: 1_700_000_001_001,
            },
            WalOp::SealFile {
                inode: 42,
                now_ms: 1_700_000_001_002,
            },
            WalOp::ReplaceExtents {
                inode: 42,
                expected_extents_len: 1,
                new_extents: vec![extent.clone()],
                now_ms: 1_700_000_001_003,
            },
            WalOp::InstallDelegation {
                parent: 1,
                name: "deleg".into(),
                child_shard: 7,
                child_root_inode: 1000,
                removed_inodes: vec![5, 6, 7],
            },
            WalOp::RemoveDelegationAndImport {
                parent: 1,
                name: "deleg".into(),
                inodes: vec![inode.clone()],
                dir_entries: vec![((2, "file.bin".into()), dir_entry.clone())],
            },
        ];
        for op in &wal_ops {
            let encoded = encode_wal_op_packed(op).expect("encode wal op");
            let decoded = decode_wal_op_packed(&encoded).expect("decode wal op");
            assert_eq!(&decoded, op);
        }

        let mut inodes = BTreeMap::new();
        inodes.insert(inode.id, inode.clone());
        let ckpt = ShardCheckpoint {
            shard_id: 3,
            root_inode: 1,
            applied_lsn: 128,
            next_inode: 100,
            inode_hi: 1_000_000,
            inodes,
            dir_entries: vec![((1, "file.bin".into()), dir_entry.clone())],
        };
        let ckpt_packed = encode_checkpoint_packed(&ckpt).expect("encode ckpt");
        assert_eq!(decode_checkpoint_packed(&ckpt_packed).expect("decode ckpt"), ckpt);

        let rec = FsShardRecord {
            shard_id: 3,
            root_inode: 100,
            parent_shard: Some(0),
            leader_lfsnode: Some(2),
            lease_epoch: 9,
            lease_until_ms: 1_700_000_010_000,
            state: ShardState::Active,
            meta_pool_id: 1,
            checkpoint_chunk: Some(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10u128),
            applied_lsn: 128,
            next_inode_lo: 1000,
            next_inode_hi: 2000,
        };
        let rec_packed = encode_shard_record_packed(&rec).expect("encode shard record");
        assert_eq!(decode_shard_record_packed(&rec_packed).expect("decode shard record"), rec);

        let wal_state = LsmWalState {
            chunk_id: u128::from_le_bytes([9u8; 16]),
            seq: 17,
        };
        let ws_packed = encode_lsm_wal_state_packed(&wal_state).expect("encode wal state");
        assert_eq!(decode_lsm_wal_state_packed(&ws_packed).expect("decode wal state"), wal_state);

        let manifest = LogManifest {
            log_name: "fs-shard-3".into(),
            epoch: 5,
            next_seg_id: 4,
            trimmed_lsn: 10,
            segments: vec![
                SegmentMeta {
                    seg_id: 2,
                    pool_id: 1,
                    chunk_id: u128::from_le_bytes([2u8; 16]),
                    start_lsn: 10,
                    end_lsn: Some(50),
                    byte_len: 4096,
                    sealed: true,
                },
                SegmentMeta {
                    seg_id: 3,
                    pool_id: 1,
                    chunk_id: u128::from_le_bytes([3u8; 16]),
                    start_lsn: 51,
                    end_lsn: None,
                    byte_len: 1024,
                    sealed: false,
                },
            ],
        };
        let man_packed = encode_log_manifest_packed(&manifest).expect("encode manifest");
        assert_eq!(decode_log_manifest_packed(&man_packed).expect("decode manifest"), manifest);

        // Size comparison on representative records.
        let rep_wal = &wal_ops[1]; // Create
        let wal_cp = encode_wal_op_packed(rep_wal).unwrap().len();
        let wal_js = serde_json::to_vec(rep_wal).unwrap().len();
        let inode_cp = encode_inode_packed(&inode).unwrap().len();
        let inode_js = serde_json::to_vec(&inode).unwrap().len();
        let de_cp = encode_dir_entry_packed(&dir_entry).unwrap().len();
        let de_js = serde_json::to_vec(&dir_entry).unwrap().len();
        let ckpt_cp = ckpt_packed.len();
        let ckpt_js = serde_json::to_vec(&ckpt).unwrap().len();
        println!(
            "COMPACTNESS packed_capnp vs json: WalOp={}B vs {}B, Inode={}B vs {}B, DirEntry={}B vs {}B, ShardCheckpoint={}B vs {}B",
            wal_cp, wal_js, inode_cp, inode_js, de_cp, de_js, ckpt_cp, ckpt_js
        );
    }

    #[test]
    fn wal_list_larger_than_prealloc_cap_roundtrips() {
        let removed_inodes: Vec<InodeId> = (0..(MAX_WAL_PREALLOC as u64 + 17)).collect();
        let op = WalOp::InstallDelegation {
            parent: 1,
            name: "big".into(),
            child_shard: 2,
            child_root_inode: 100,
            removed_inodes: removed_inodes.clone(),
        };
        let encoded = encode_wal_op_packed(&op).expect("encode InstallDelegation");
        let decoded = decode_wal_op_packed(&encoded).expect("decode InstallDelegation");
        assert_eq!(decoded, op);
    }
}
