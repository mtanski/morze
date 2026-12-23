//! Cap'n Proto encoders and decoders for `FsRequest`.

use capnp::message::Builder;

use crate::lfs_rpc_capnp as cp;
use crate::wire::{
    FsRequest, OP_LFS_ABORT_MERGE, OP_LFS_CHECKPOINT, OP_LFS_COMMIT_ROLLING_APPEND,
    OP_LFS_COMMIT_TAIL_APPEND, OP_LFS_COMPLETE_MERGE, OP_LFS_CREATE, OP_LFS_CREATE_REFLINK,
    OP_LFS_GET_DIR_SETTINGS, OP_LFS_HARDLINK, OP_LFS_LOOKUP, OP_LFS_MARK_EXTENTS_SHARED,
    OP_LFS_MKDIR, OP_LFS_PREPARE_MERGE, OP_LFS_READDIR, OP_LFS_REFLINK, OP_LFS_RENAME,
    OP_LFS_REPLACE_EXTENTS, OP_LFS_RMDIR, OP_LFS_SEAL_FILE, OP_LFS_SET_DIR_SETTINGS,
    OP_LFS_SET_PERMS, OP_LFS_SPLIT_SUBTREE, OP_LFS_STAT, OP_LFS_UNLINK,
};

use super::types::{
    read_dir_settings, read_file_extent, read_inode_meta, read_snapshot, write_dir_settings,
    write_file_extent, write_inode_meta, write_snapshot,
};
use super::{
    check_list_len, encode_unpacked, read_text_capped, read_unpacked, RpcCodecError,
    MAX_NAME_BYTES, MAX_RPC_EXTENTS,
};

fn capnp_err(e: capnp::Error) -> RpcCodecError {
    RpcCodecError::Capnp(e.to_string())
}

fn split_u128(id: u128) -> (u64, u64) {
    (id as u64, (id >> 64) as u64)
}

fn join_u128(lo: u64, hi: u64) -> u128 {
    (lo as u128) | ((hi as u128) << 64)
}

/// Encode an `FsRequest` as unpacked Cap'n Proto bytes.
pub fn encode_fs_request(req: &FsRequest) -> Vec<u8> {
    let mut msg = Builder::new_default();
    match req {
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
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::mkdir_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_parent(*parent);
            b.set_name(name.as_str());
            write_inode_meta(meta, b.reborrow().init_meta());
            if let Some(ref s) = settings {
                write_dir_settings(s, b.reborrow().init_settings());
            }
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::Create {
            shard_id,
            parent,
            name,
            meta,
            now_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::create_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_parent(*parent);
            b.set_name(name.as_str());
            write_inode_meta(meta, b.reborrow().init_meta());
            b.set_now_ms(*now_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::Unlink {
            shard_id,
            parent,
            name,
            client_id,
            request_id,
        }
        | FsRequest::Rmdir {
            shard_id,
            parent,
            name,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::name_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_parent(*parent);
            b.set_name(name.as_str());
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::Rename {
            shard_id,
            old_parent,
            old_name,
            new_parent,
            new_name,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::rename_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_old_parent(*old_parent);
            b.set_old_name(old_name.as_str());
            b.set_new_parent(*new_parent);
            b.set_new_name(new_name.as_str());
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::SetPerms {
            shard_id,
            inode,
            uid,
            gid,
            mode,
            mtime_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::set_perms_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_inode(*inode);
            b.set_uid(*uid);
            b.set_gid(*gid);
            b.set_mode(*mode);
            b.set_mtime_ms(*mtime_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::SetDirSettings {
            shard_id,
            dir,
            settings,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::set_dir_settings_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_dir(*dir);
            write_dir_settings(settings, b.reborrow().init_settings());
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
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
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::commit_rolling_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_inode(*inode);
            write_file_extent(extent, b.reborrow().init_extent());
            b.set_mtime_ms(*mtime_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::CommitTailAppend {
            shard_id,
            inode,
            new_size,
            mtime_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::commit_tail_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_inode(*inode);
            b.set_new_size(*new_size);
            b.set_mtime_ms(*mtime_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::SealFile {
            shard_id,
            inode,
            mtime_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::seal_file_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_inode(*inode);
            b.set_mtime_ms(*mtime_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::ReplaceExtents {
            shard_id,
            inode,
            expected_extents_len,
            new_extents,
            now_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::replace_extents_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_inode(*inode);
            b.set_expected_extents_len(*expected_extents_len as u64);
            if !new_extents.is_empty() {
                let mut exts = b.reborrow().init_new_extents(new_extents.len() as u32);
                for (i, e) in new_extents.iter().enumerate() {
                    write_file_extent(e, exts.reborrow().get(i as u32));
                }
            }
            b.set_now_ms(*now_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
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
            write_snapshot(snapshot, b.reborrow().init_snapshot());
        }
        FsRequest::AbortMerge {
            shard_id,
            parent_shard_id,
        } => {
            let mut b = msg.init_root::<cp::abort_merge_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_parent_shard_id(*parent_shard_id);
        }
        FsRequest::Hardlink {
            shard_id,
            src_inode,
            dst_parent,
            dst_name,
            now_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::hardlink_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_src_inode(*src_inode);
            b.set_dst_parent(*dst_parent);
            b.set_dst_name(dst_name.as_str());
            b.set_now_ms(*now_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::Reflink {
            shard_id,
            src_inode,
            dst_parent,
            dst_name,
            src_offset,
            len,
            now_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::reflink_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_src_inode(*src_inode);
            b.set_dst_parent(*dst_parent);
            b.set_dst_name(dst_name.as_str());
            b.set_src_offset(*src_offset);
            if let Some(l) = len {
                b.set_has_len(true);
                b.set_len(*l);
            }
            b.set_now_ms(*now_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::MarkExtentsShared {
            shard_id,
            inode,
            now_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::mark_extents_shared_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_inode(*inode);
            b.set_now_ms(*now_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
        FsRequest::CreateReflink {
            shard_id,
            parent,
            name,
            meta,
            extents,
            now_ms,
            client_id,
            request_id,
        } => {
            let (lo, hi) = split_u128(*client_id);
            let mut b = msg.init_root::<cp::create_reflink_req::Builder<'_>>();
            b.set_shard_id(*shard_id);
            b.set_parent(*parent);
            b.set_name(name.as_str());
            write_inode_meta(meta, b.reborrow().init_meta());
            if !extents.is_empty() {
                let mut exts = b.reborrow().init_extents(extents.len() as u32);
                for (i, e) in extents.iter().enumerate() {
                    write_file_extent(e, exts.reborrow().get(i as u32));
                }
            }
            b.set_now_ms(*now_ms);
            b.set_request_id(*request_id);
            b.set_client_id_lo(lo);
            b.set_client_id_hi(hi);
        }
    }
    encode_unpacked(&msg)
}

/// Decode an `FsRequest` from unpacked Cap'n Proto bytes for the given opcode.
pub fn decode_fs_request(op: u8, bytes: &[u8]) -> Result<FsRequest, RpcCodecError> {
    let reader = read_unpacked(bytes)?;
    match op {
        OP_LFS_LOOKUP => {
            let r = reader.get_root::<cp::lookup_req::Reader<'_>>().map_err(capnp_err)?;
            Ok(FsRequest::Lookup {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "lookup.name")?,
            })
        }
        OP_LFS_STAT => {
            let r = reader.get_root::<cp::stat_req::Reader<'_>>().map_err(capnp_err)?;
            Ok(FsRequest::Stat {
                shard_id: r.get_shard_id(),
                inode: r.get_inode(),
            })
        }
        OP_LFS_READDIR => {
            let r = reader.get_root::<cp::readdir_req::Reader<'_>>().map_err(capnp_err)?;
            let cursor = if r.has_cursor() {
                read_text_capped(r.get_cursor(), MAX_NAME_BYTES, "readdir.cursor")?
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
            let r = reader.get_root::<cp::mkdir_req::Reader<'_>>().map_err(capnp_err)?;
            let meta = read_inode_meta(r.get_meta().map_err(capnp_err)?)?;
            let settings = if r.has_settings() {
                Some(read_dir_settings(r.get_settings().map_err(capnp_err)?)?)
            } else {
                None
            };
            Ok(FsRequest::Mkdir {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "mkdir.name")?,
                meta,
                settings,
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_CREATE => {
            let r = reader.get_root::<cp::create_req::Reader<'_>>().map_err(capnp_err)?;
            Ok(FsRequest::Create {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "create.name")?,
                meta: read_inode_meta(r.get_meta().map_err(capnp_err)?)?,
                now_ms: r.get_now_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_UNLINK => {
            let r = reader.get_root::<cp::name_req::Reader<'_>>().map_err(capnp_err)?;
            Ok(FsRequest::Unlink {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "unlink.name")?,
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_RMDIR => {
            let r = reader.get_root::<cp::name_req::Reader<'_>>().map_err(capnp_err)?;
            Ok(FsRequest::Rmdir {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "rmdir.name")?,
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_RENAME => {
            let r = reader.get_root::<cp::rename_req::Reader<'_>>().map_err(capnp_err)?;
            Ok(FsRequest::Rename {
                shard_id: r.get_shard_id(),
                old_parent: r.get_old_parent(),
                old_name: read_text_capped(r.get_old_name(), MAX_NAME_BYTES, "rename.old_name")?,
                new_parent: r.get_new_parent(),
                new_name: read_text_capped(r.get_new_name(), MAX_NAME_BYTES, "rename.new_name")?,
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_SET_PERMS => {
            let r = reader.get_root::<cp::set_perms_req::Reader<'_>>().map_err(capnp_err)?;
            Ok(FsRequest::SetPerms {
                shard_id: r.get_shard_id(),
                inode: r.get_inode(),
                uid: r.get_uid(),
                gid: r.get_gid(),
                mode: r.get_mode(),
                mtime_ms: r.get_mtime_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_SET_DIR_SETTINGS => {
            let r = reader
                .get_root::<cp::set_dir_settings_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::SetDirSettings {
                shard_id: r.get_shard_id(),
                dir: r.get_dir(),
                settings: read_dir_settings(r.get_settings().map_err(capnp_err)?)?,
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_GET_DIR_SETTINGS => {
            let r = reader
                .get_root::<cp::get_dir_settings_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::GetDirSettings {
                shard_id: r.get_shard_id(),
                dir: r.get_dir(),
            })
        }
        OP_LFS_COMMIT_ROLLING_APPEND => {
            let r = reader
                .get_root::<cp::commit_rolling_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::CommitRollingAppend {
                shard_id: r.get_shard_id(),
                inode: r.get_inode(),
                extent: read_file_extent(r.get_extent().map_err(capnp_err)?)?,
                mtime_ms: r.get_mtime_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_COMMIT_TAIL_APPEND => {
            let r = reader
                .get_root::<cp::commit_tail_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::CommitTailAppend {
                shard_id: r.get_shard_id(),
                inode: r.get_inode(),
                new_size: r.get_new_size(),
                mtime_ms: r.get_mtime_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_SEAL_FILE => {
            let r = reader
                .get_root::<cp::seal_file_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::SealFile {
                shard_id: r.get_shard_id(),
                inode: r.get_inode(),
                mtime_ms: r.get_mtime_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_REPLACE_EXTENTS => {
            let r = reader
                .get_root::<cp::replace_extents_req::Reader<'_>>()
                .map_err(capnp_err)?;
            let mut new_extents = Vec::new();
            if r.has_new_extents() {
                let er = r.get_new_extents().map_err(capnp_err)?;
                let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "new_extents")?;
                new_extents.reserve(n);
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
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_CHECKPOINT => {
            let r = reader
                .get_root::<cp::checkpoint_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::Checkpoint {
                shard_id: r.get_shard_id(),
            })
        }
        OP_LFS_SPLIT_SUBTREE => {
            let r = reader
                .get_root::<cp::split_subtree_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::SplitSubtree {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "split_subtree.name")?,
                child_shard_id: r.get_child_shard_id(),
            })
        }
        OP_LFS_PREPARE_MERGE => {
            let r = reader
                .get_root::<cp::prepare_merge_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::PrepareMerge {
                shard_id: r.get_shard_id(),
                parent_shard_id: r.get_parent_shard_id(),
            })
        }
        OP_LFS_COMPLETE_MERGE => {
            let r = reader
                .get_root::<cp::complete_merge_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::CompleteMerge {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "complete_merge.name")?,
                snapshot: read_snapshot(r.get_snapshot().map_err(capnp_err)?)?,
            })
        }
        OP_LFS_ABORT_MERGE => {
            let r = reader
                .get_root::<cp::abort_merge_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::AbortMerge {
                shard_id: r.get_shard_id(),
                parent_shard_id: r.get_parent_shard_id(),
            })
        }
        OP_LFS_HARDLINK => {
            let r = reader
                .get_root::<cp::hardlink_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::Hardlink {
                shard_id: r.get_shard_id(),
                src_inode: r.get_src_inode(),
                dst_parent: r.get_dst_parent(),
                dst_name: read_text_capped(r.get_dst_name(), MAX_NAME_BYTES, "hardlink.dst_name")?,
                now_ms: r.get_now_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_REFLINK => {
            let r = reader
                .get_root::<cp::reflink_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::Reflink {
                shard_id: r.get_shard_id(),
                src_inode: r.get_src_inode(),
                dst_parent: r.get_dst_parent(),
                dst_name: read_text_capped(r.get_dst_name(), MAX_NAME_BYTES, "reflink.dst_name")?,
                src_offset: r.get_src_offset(),
                len: if r.get_has_len() {
                    Some(r.get_len())
                } else {
                    None
                },
                now_ms: r.get_now_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_MARK_EXTENTS_SHARED => {
            let r = reader
                .get_root::<cp::mark_extents_shared_req::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsRequest::MarkExtentsShared {
                shard_id: r.get_shard_id(),
                inode: r.get_inode(),
                now_ms: r.get_now_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        OP_LFS_CREATE_REFLINK => {
            let r = reader
                .get_root::<cp::create_reflink_req::Reader<'_>>()
                .map_err(capnp_err)?;
            let mut extents = Vec::new();
            if r.has_extents() {
                let er = r.get_extents().map_err(capnp_err)?;
                let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "create_reflink.extents")?;
                extents.reserve(n);
                for e in er.iter() {
                    extents.push(read_file_extent(e)?);
                }
            }
            Ok(FsRequest::CreateReflink {
                shard_id: r.get_shard_id(),
                parent: r.get_parent(),
                name: read_text_capped(r.get_name(), MAX_NAME_BYTES, "create_reflink.name")?,
                meta: read_inode_meta(r.get_meta().map_err(capnp_err)?)?,
                extents,
                now_ms: r.get_now_ms(),
                client_id: join_u128(r.get_client_id_lo(), r.get_client_id_hi()),
                request_id: r.get_request_id(),
            })
        }
        other => Err(RpcCodecError::UnknownOpcode(other)),
    }
}
