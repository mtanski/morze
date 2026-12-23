//! Packed Cap'n Proto codecs for `WalOp`, `ShardCheckpoint`, `FsShardRecord`,
//! `LsmWalState`, and `LogManifest`.

use std::collections::BTreeMap;

use capnp::message::Builder;

use crate::lfs_disk_capnp as cp;
use crate::model::{
    DirSettings, FsShardRecord, InodeMeta, LogManifest, LsmWalState, SegmentMeta, ShardCheckpoint,
    ShardState, WalOp,
};
use crate::rpc_codec::{MAX_CHECKPOINT_ITEMS, MAX_NAME_BYTES, MAX_RPC_EXTENTS, MAX_SUBTREE_ITEMS};

use super::{
    check_list_len, encode_packed, read_chunk_id, read_dir_entry, read_dir_settings,
    read_file_extent, read_inode, read_inode_meta, read_packed, read_text_capped, write_dir_entry,
    write_dir_settings, write_file_extent, write_inode, write_inode_meta,
};

fn write_create_op(
    parent: u64,
    name: &str,
    inode: u64,
    meta: &InodeMeta,
    settings: &Option<DirSettings>,
    mut b: cp::wal_op::create_op::Builder<'_>,
) {
    b.set_parent(parent);
    b.set_name(name);
    b.set_inode(inode);
    write_inode_meta(meta, b.reborrow().init_meta());
    if let Some(ref s) = settings {
        write_dir_settings(s, b.reborrow().init_settings());
    }
}

fn read_create_op(
    r: cp::wal_op::create_op::Reader<'_>,
) -> Result<(u64, String, u64, InodeMeta, Option<DirSettings>), String> {
    let settings = if r.has_settings() {
        Some(read_dir_settings(
            r.get_settings().map_err(|e| e.to_string())?,
        )?)
    } else {
        None
    };
    Ok((
        r.get_parent(),
        read_text_capped(r.get_name(), MAX_NAME_BYTES, "wal.create.name")?,
        r.get_inode(),
        read_inode_meta(r.get_meta().map_err(|e| e.to_string())?)?,
        settings,
    ))
}

fn read_remove_op(r: cp::wal_op::remove_op::Reader<'_>) -> Result<(u64, String, u64), String> {
    Ok((
        r.get_parent(),
        read_text_capped(r.get_name(), MAX_NAME_BYTES, "wal.remove.name")?,
        r.get_inode(),
    ))
}

pub fn encode_wal_op_packed(op: &WalOp) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    let b = msg.init_root::<cp::wal_op::Builder<'_>>();
    match op {
        WalOp::Mkdir {
            parent,
            name,
            inode,
            meta,
            settings,
        } => write_create_op(*parent, name, *inode, meta, settings, b.init_mkdir()),
        WalOp::Create {
            parent,
            name,
            inode,
            meta,
            settings,
        } => write_create_op(*parent, name, *inode, meta, settings, b.init_create()),
        WalOp::Unlink {
            parent,
            name,
            inode,
        } => {
            let mut ub = b.init_unlink();
            ub.set_parent(*parent);
            ub.set_name(name.as_str());
            ub.set_inode(*inode);
        }
        WalOp::Rmdir {
            parent,
            name,
            inode,
        } => {
            let mut rb = b.init_rmdir();
            rb.set_parent(*parent);
            rb.set_name(name.as_str());
            rb.set_inode(*inode);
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
            let mut cr = b.init_commit_rolling_append();
            cr.set_inode(*inode);
            write_file_extent(extent, cr.reborrow().init_extent());
            cr.set_new_size(*new_size);
            cr.set_now_ms(*now_ms);
        }
        WalOp::CommitTailAppend {
            inode,
            new_tail_len,
            new_size,
            now_ms,
        } => {
            let mut ct = b.init_commit_tail_append();
            ct.set_inode(*inode);
            ct.set_new_tail_len(*new_tail_len);
            ct.set_new_size(*new_size);
            ct.set_now_ms(*now_ms);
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
            if !new_extents.is_empty() {
                let mut exts = re.reborrow().init_new_extents(new_extents.len() as u32);
                for (i, e) in new_extents.iter().enumerate() {
                    write_file_extent(e, exts.reborrow().get(i as u32));
                }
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
            let mut id = b.init_install_delegation();
            id.set_parent(*parent);
            id.set_name(name.as_str());
            id.set_child_shard(*child_shard);
            id.set_child_root_inode(*child_root_inode);
            if !removed_inodes.is_empty() {
                let mut rem = id.init_removed_inodes(removed_inodes.len() as u32);
                for (i, ino) in removed_inodes.iter().enumerate() {
                    rem.set(i as u32, *ino);
                }
            }
        }
        WalOp::RemoveDelegationAndImport {
            parent,
            name,
            inodes,
            dir_entries,
        } => {
            let mut rd = b.init_remove_delegation_and_import();
            rd.set_parent(*parent);
            rd.set_name(name.as_str());
            if !inodes.is_empty() {
                let mut inos = rd.reborrow().init_inodes(inodes.len() as u32);
                for (i, ino) in inodes.iter().enumerate() {
                    write_inode(ino, inos.reborrow().get(i as u32));
                }
            }
            if !dir_entries.is_empty() {
                let mut des = rd.init_dir_entries(dir_entries.len() as u32);
                for (i, ((p, n), e)) in dir_entries.iter().enumerate() {
                    let mut db = des.reborrow().get(i as u32);
                    db.set_parent(*p);
                    db.set_name(n.as_str());
                    write_dir_entry(e, db.init_entry());
                }
            }
        }
        WalOp::Hardlink {
            src_inode,
            dst_parent,
            dst_name,
            now_ms,
        } => {
            let mut hl = b.init_hardlink();
            hl.set_src_inode(*src_inode);
            hl.set_dst_parent(*dst_parent);
            hl.set_dst_name(dst_name.as_str());
            hl.set_now_ms(*now_ms);
        }
        WalOp::Reflink {
            src_inode,
            dst_parent,
            dst_name,
            dst_inode,
            src_offset,
            len,
            now_ms,
        } => {
            let mut rl = b.init_reflink();
            rl.set_src_inode(*src_inode);
            rl.set_dst_parent(*dst_parent);
            rl.set_dst_name(dst_name.as_str());
            rl.set_dst_inode(*dst_inode);
            rl.set_src_offset(*src_offset);
            if let Some(l) = len {
                rl.set_has_len(true);
                rl.set_len(*l);
            }
            rl.set_now_ms(*now_ms);
        }
        WalOp::MarkExtentsShared { inode, now_ms } => {
            let mut ms = b.init_mark_extents_shared();
            ms.set_inode(*inode);
            ms.set_now_ms(*now_ms);
        }
        WalOp::CreateReflink {
            parent,
            name,
            inode,
            meta,
            extents,
            now_ms,
        } => {
            let mut cr = b.init_create_reflink();
            cr.set_parent(*parent);
            cr.set_name(name.as_str());
            cr.set_inode(*inode);
            write_inode_meta(meta, cr.reborrow().init_meta());
            if !extents.is_empty() {
                let mut exts = cr.reborrow().init_extents(extents.len() as u32);
                for (i, e) in extents.iter().enumerate() {
                    write_file_extent(e, exts.reborrow().get(i as u32));
                }
            }
            cr.set_now_ms(*now_ms);
        }
    }
    encode_packed(&msg)
}

pub fn decode_wal_op_packed(bytes: &[u8]) -> Result<WalOp, String> {
    let reader = read_packed(bytes)?;
    let r = reader
        .get_root::<cp::wal_op::Reader<'_>>()
        .map_err(|e| e.to_string())?;
    match r.which().map_err(|e| e.to_string())? {
        cp::wal_op::Mkdir(m) => {
            let (parent, name, inode, meta, settings) =
                read_create_op(m.map_err(|e| e.to_string())?)?;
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
                read_create_op(c.map_err(|e| e.to_string())?)?;
            Ok(WalOp::Create {
                parent,
                name,
                inode,
                meta,
                settings,
            })
        }
        cp::wal_op::Unlink(u) => {
            let (parent, name, inode) = read_remove_op(u.map_err(|e| e.to_string())?)?;
            Ok(WalOp::Unlink {
                parent,
                name,
                inode,
            })
        }
        cp::wal_op::Rmdir(rm) => {
            let (parent, name, inode) = read_remove_op(rm.map_err(|e| e.to_string())?)?;
            Ok(WalOp::Rmdir {
                parent,
                name,
                inode,
            })
        }
        cp::wal_op::Rename(rn) => {
            let rn = rn.map_err(|e| e.to_string())?;
            Ok(WalOp::Rename {
                src_parent: rn.get_src_parent(),
                src_name: read_text_capped(rn.get_src_name(), MAX_NAME_BYTES, "wal.rename.src")?,
                dst_parent: rn.get_dst_parent(),
                dst_name: read_text_capped(rn.get_dst_name(), MAX_NAME_BYTES, "wal.rename.dst")?,
                inode: rn.get_inode(),
                now_ms: rn.get_now_ms(),
                replaced_inode: rn.get_has_replaced_inode().then(|| rn.get_replaced_inode()),
            })
        }
        cp::wal_op::SetPerms(sp) => {
            let sp = sp.map_err(|e| e.to_string())?;
            Ok(WalOp::SetPerms {
                inode: sp.get_inode(),
                uid: sp.get_uid(),
                gid: sp.get_gid(),
                mode: sp.get_mode(),
                now_ms: sp.get_now_ms(),
            })
        }
        cp::wal_op::SetDirSettings(sd) => {
            let sd = sd.map_err(|e| e.to_string())?;
            Ok(WalOp::SetDirSettings {
                inode: sd.get_inode(),
                settings: read_dir_settings(sd.get_settings().map_err(|e| e.to_string())?)?,
                now_ms: sd.get_now_ms(),
            })
        }
        cp::wal_op::CommitRollingAppend(cr) => {
            let cr = cr.map_err(|e| e.to_string())?;
            Ok(WalOp::CommitRollingAppend {
                inode: cr.get_inode(),
                extent: read_file_extent(cr.get_extent().map_err(|e| e.to_string())?)?,
                new_size: cr.get_new_size(),
                now_ms: cr.get_now_ms(),
            })
        }
        cp::wal_op::CommitTailAppend(ct) => {
            let ct = ct.map_err(|e| e.to_string())?;
            Ok(WalOp::CommitTailAppend {
                inode: ct.get_inode(),
                new_tail_len: ct.get_new_tail_len(),
                new_size: ct.get_new_size(),
                now_ms: ct.get_now_ms(),
            })
        }
        cp::wal_op::SealFile(sf) => {
            let sf = sf.map_err(|e| e.to_string())?;
            Ok(WalOp::SealFile {
                inode: sf.get_inode(),
                now_ms: sf.get_now_ms(),
            })
        }
        cp::wal_op::ReplaceExtents(re) => {
            let re = re.map_err(|e| e.to_string())?;
            let mut new_extents = Vec::new();
            if re.has_new_extents() {
                let er = re.get_new_extents().map_err(|e| e.to_string())?;
                let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "wal.replace.extents")?;
                new_extents.reserve(n);
                for e in er.iter() {
                    new_extents.push(read_file_extent(e)?);
                }
            }
            Ok(WalOp::ReplaceExtents {
                inode: re.get_inode(),
                expected_extents_len: re.get_expected_extents_len() as usize,
                new_extents,
                now_ms: re.get_now_ms(),
            })
        }
        cp::wal_op::InstallDelegation(id) => {
            let id = id.map_err(|e| e.to_string())?;
            let mut removed_inodes = Vec::new();
            if id.has_removed_inodes() {
                let rr = id.get_removed_inodes().map_err(|e| e.to_string())?;
                let n = check_list_len(rr.len(), MAX_SUBTREE_ITEMS, "wal.delegation.removed")?;
                removed_inodes.reserve(n);
                for v in rr.iter() {
                    removed_inodes.push(v);
                }
            }
            Ok(WalOp::InstallDelegation {
                parent: id.get_parent(),
                name: read_text_capped(id.get_name(), MAX_NAME_BYTES, "wal.delegation.name")?,
                child_shard: id.get_child_shard(),
                child_root_inode: id.get_child_root_inode(),
                removed_inodes,
            })
        }
        cp::wal_op::RemoveDelegationAndImport(rd) => {
            let rd = rd.map_err(|e| e.to_string())?;
            let mut inodes = Vec::new();
            if rd.has_inodes() {
                let ir = rd.get_inodes().map_err(|e| e.to_string())?;
                let n = check_list_len(ir.len(), MAX_SUBTREE_ITEMS, "wal.import.inodes")?;
                inodes.reserve(n);
                for i in ir.iter() {
                    inodes.push(read_inode(i)?);
                }
            }
            let mut dir_entries = Vec::new();
            if rd.has_dir_entries() {
                let dr = rd.get_dir_entries().map_err(|e| e.to_string())?;
                let n = check_list_len(dr.len(), MAX_SUBTREE_ITEMS, "wal.import.dir_entries")?;
                dir_entries.reserve(n);
                for d in dr.iter() {
                    let entry = read_dir_entry(d.get_entry().map_err(|e| e.to_string())?)?;
                    dir_entries.push((
                        (
                            d.get_parent(),
                            read_text_capped(d.get_name(), MAX_NAME_BYTES, "wal.import.de.name")?,
                        ),
                        entry,
                    ));
                }
            }
            Ok(WalOp::RemoveDelegationAndImport {
                parent: rd.get_parent(),
                name: read_text_capped(rd.get_name(), MAX_NAME_BYTES, "wal.import.name")?,
                inodes,
                dir_entries,
            })
        }
        cp::wal_op::Hardlink(hl) => {
            let hl = hl.map_err(|e| e.to_string())?;
            Ok(WalOp::Hardlink {
                src_inode: hl.get_src_inode(),
                dst_parent: hl.get_dst_parent(),
                dst_name: read_text_capped(hl.get_dst_name(), MAX_NAME_BYTES, "wal.hardlink.dst")?,
                now_ms: hl.get_now_ms(),
            })
        }
        cp::wal_op::Reflink(rl) => {
            let rl = rl.map_err(|e| e.to_string())?;
            Ok(WalOp::Reflink {
                src_inode: rl.get_src_inode(),
                dst_parent: rl.get_dst_parent(),
                dst_name: read_text_capped(rl.get_dst_name(), MAX_NAME_BYTES, "wal.reflink.dst")?,
                dst_inode: rl.get_dst_inode(),
                src_offset: rl.get_src_offset(),
                len: rl.get_has_len().then(|| rl.get_len()),
                now_ms: rl.get_now_ms(),
            })
        }
        cp::wal_op::MarkExtentsShared(ms) => {
            let ms = ms.map_err(|e| e.to_string())?;
            Ok(WalOp::MarkExtentsShared {
                inode: ms.get_inode(),
                now_ms: ms.get_now_ms(),
            })
        }
        cp::wal_op::CreateReflink(cr) => {
            let cr = cr.map_err(|e| e.to_string())?;
            let mut extents = Vec::new();
            if cr.has_extents() {
                let er = cr.get_extents().map_err(|e| e.to_string())?;
                let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "wal.create_reflink.extents")?;
                extents.reserve(n);
                for e in er.iter() {
                    extents.push(read_file_extent(e)?);
                }
            }
            Ok(WalOp::CreateReflink {
                parent: cr.get_parent(),
                name: read_text_capped(cr.get_name(), MAX_NAME_BYTES, "wal.create_reflink.name")?,
                inode: cr.get_inode(),
                meta: read_inode_meta(cr.get_meta().map_err(|e| e.to_string())?)?,
                extents,
                now_ms: cr.get_now_ms(),
            })
        }
    }
}

pub fn encode_checkpoint_packed(ckpt: &ShardCheckpoint) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::shard_checkpoint::Builder<'_>>();
    b.set_shard_id(ckpt.shard_id);
    b.set_root_inode(ckpt.root_inode);
    b.set_applied_lsn(ckpt.applied_lsn);
    b.set_next_inode(ckpt.next_inode);
    b.set_inode_hi(ckpt.inode_hi);
    if !ckpt.inodes.is_empty() {
        let mut inos = b.reborrow().init_inodes(ckpt.inodes.len() as u32);
        for (i, ino) in ckpt.inodes.values().enumerate() {
            write_inode(ino, inos.reborrow().get(i as u32));
        }
    }
    if !ckpt.dir_entries.is_empty() {
        let mut des = b.init_dir_entries(ckpt.dir_entries.len() as u32);
        for (i, ((parent, name), entry)) in ckpt.dir_entries.iter().enumerate() {
            let mut db = des.reborrow().get(i as u32);
            db.set_parent(*parent);
            db.set_name(name.as_str());
            write_dir_entry(entry, db.init_entry());
        }
    }
    encode_packed(&msg)
}

pub fn decode_checkpoint_packed(bytes: &[u8]) -> Result<ShardCheckpoint, String> {
    let reader = read_packed(bytes)?;
    let r = reader
        .get_root::<cp::shard_checkpoint::Reader<'_>>()
        .map_err(|e| e.to_string())?;
    let mut inodes = BTreeMap::new();
    if r.has_inodes() {
        let ir = r.get_inodes().map_err(|e| e.to_string())?;
        let _ = check_list_len(ir.len(), MAX_CHECKPOINT_ITEMS, "checkpoint.inodes")?;
        for i in ir.iter() {
            let ino = read_inode(i)?;
            inodes.insert(ino.id, ino);
        }
    }
    let mut dir_entries = Vec::new();
    if r.has_dir_entries() {
        let dr = r.get_dir_entries().map_err(|e| e.to_string())?;
        let n = check_list_len(dr.len(), MAX_CHECKPOINT_ITEMS, "checkpoint.dir_entries")?;
        dir_entries.reserve(n);
        for d in dr.iter() {
            let entry = read_dir_entry(d.get_entry().map_err(|e| e.to_string())?)?;
            dir_entries.push((
                (
                    d.get_parent(),
                    read_text_capped(d.get_name(), MAX_NAME_BYTES, "checkpoint.de.name")?,
                ),
                entry,
            ));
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

pub fn encode_shard_record_packed(rec: &FsShardRecord) -> Result<Vec<u8>, String> {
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
    b.set_merge_deadline_ms(rec.merge_deadline_ms);
    encode_packed(&msg)
}

pub fn decode_shard_record_packed(bytes: &[u8]) -> Result<FsShardRecord, String> {
    let reader = read_packed(bytes)?;
    let r = reader
        .get_root::<cp::fs_shard_record::Reader<'_>>()
        .map_err(|e| e.to_string())?;
    Ok(FsShardRecord {
        shard_id: r.get_shard_id(),
        root_inode: r.get_root_inode(),
        parent_shard: r.get_has_parent_shard().then(|| r.get_parent_shard()),
        leader_lfsnode: r.get_has_leader_lfsnode().then(|| r.get_leader_lfsnode()),
        lease_epoch: r.get_lease_epoch(),
        lease_until_ms: r.get_lease_until_ms(),
        state: match r.get_state().map_err(|e| e.to_string())? {
            cp::ShardState::Active => ShardState::Active,
            cp::ShardState::Splitting => ShardState::Splitting,
            cp::ShardState::Merging => ShardState::Merging,
            cp::ShardState::Dissolved => ShardState::Dissolved,
        },
        meta_pool_id: r.get_meta_pool_id(),
        checkpoint_chunk: if r.get_has_checkpoint_chunk() {
            Some(read_chunk_id(
                r.get_checkpoint_chunk().map_err(|e| e.to_string())?,
            )?)
        } else {
            None
        },
        applied_lsn: r.get_applied_lsn(),
        next_inode_lo: r.get_next_inode_lo(),
        next_inode_hi: r.get_next_inode_hi(),
        merge_deadline_ms: r.get_merge_deadline_ms(),
    })
}

pub fn encode_lsm_wal_state_packed(state: &LsmWalState) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::lsm_wal_state::Builder<'_>>();
    b.set_chunk_id(&state.chunk_id.to_le_bytes());
    b.set_seq(state.seq);
    encode_packed(&msg)
}

pub fn decode_lsm_wal_state_packed(bytes: &[u8]) -> Result<LsmWalState, String> {
    let reader = read_packed(bytes)?;
    let r = reader
        .get_root::<cp::lsm_wal_state::Reader<'_>>()
        .map_err(|e| e.to_string())?;
    Ok(LsmWalState {
        chunk_id: read_chunk_id(r.get_chunk_id().map_err(|e| e.to_string())?)?,
        seq: r.get_seq(),
    })
}

pub fn encode_log_manifest_packed(manifest: &LogManifest) -> Result<Vec<u8>, String> {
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
    encode_packed(&msg)
}

pub fn decode_log_manifest_packed(bytes: &[u8]) -> Result<LogManifest, String> {
    let reader = read_packed(bytes)?;
    let r = reader
        .get_root::<cp::log_manifest::Reader<'_>>()
        .map_err(|e| e.to_string())?;
    let mut segments = Vec::new();
    if r.has_segments() {
        let sr = r.get_segments().map_err(|e| e.to_string())?;
        let n = check_list_len(sr.len(), MAX_SUBTREE_ITEMS, "log_manifest.segments")?;
        segments.reserve(n);
        for s in sr.iter() {
            segments.push(SegmentMeta {
                seg_id: s.get_seg_id(),
                pool_id: s.get_pool_id(),
                chunk_id: read_chunk_id(s.get_chunk_id().map_err(|e| e.to_string())?)?,
                start_lsn: s.get_start_lsn(),
                end_lsn: s.get_has_end_lsn().then(|| s.get_end_lsn()),
                byte_len: s.get_byte_len(),
                sealed: s.get_sealed(),
            });
        }
    }
    Ok(LogManifest {
        log_name: read_text_capped(r.get_log_name(), MAX_NAME_BYTES, "log_manifest.log_name")?,
        epoch: r.get_epoch(),
        next_seg_id: r.get_next_seg_id(),
        trimmed_lsn: r.get_trimmed_lsn(),
        segments,
    })
}
