//! Cap'n Proto encoders and decoders for `FsResponse` and `LfsStatus`.

use capnp::message::Builder;

use crate::lfs_rpc_capnp as cp;
use crate::wire::{
    FsResponse, LfsStatus, MORZE_PROTOCOL_VERSION, OP_LFS_ABORT_MERGE, OP_LFS_CHECKPOINT,
    OP_LFS_COMMIT_ROLLING_APPEND, OP_LFS_COMMIT_TAIL_APPEND, OP_LFS_COMPLETE_MERGE,
    OP_LFS_CREATE, OP_LFS_CREATE_REFLINK, OP_LFS_GET_DIR_SETTINGS, OP_LFS_HARDLINK,
    OP_LFS_LOOKUP, OP_LFS_MARK_EXTENTS_SHARED, OP_LFS_MKDIR, OP_LFS_PREPARE_MERGE,
    OP_LFS_READDIR, OP_LFS_REFLINK, OP_LFS_RENAME, OP_LFS_REPLACE_EXTENTS, OP_LFS_RMDIR,
    OP_LFS_SEAL_FILE, OP_LFS_SET_DIR_SETTINGS, OP_LFS_SET_PERMS, OP_LFS_SPLIT_SUBTREE,
    OP_LFS_STAT, OP_LFS_UNLINK,
};

use super::types::{
    read_dir_entry, read_file_extent, read_inode, read_resolved_settings, read_snapshot,
    write_dir_entry, write_file_extent, write_inode, write_resolved_settings, write_snapshot,
};
use super::{
    check_list_len, decode_chunk_id, encode_unpacked, read_text_capped, read_unpacked,
    RpcCodecError, MAX_NAME_BYTES, MAX_OWNED_SHARDS, MAX_RPC_DIR_ENTRIES, MAX_RPC_EXTENTS,
};

fn capnp_err(e: capnp::Error) -> RpcCodecError {
    RpcCodecError::Capnp(e.to_string())
}

/// Encode an `LfsStatus` as unpacked Cap'n Proto bytes.
pub fn encode_lfs_status(status: &LfsStatus) -> Vec<u8> {
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<cp::lfs_status::Builder<'_>>();
    b.set_node_id(status.node_id);
    b.set_addr(status.addr.as_str());
    if !status.owned_shards.is_empty() {
        let mut shards = b
            .reborrow()
            .init_owned_shards(status.owned_shards.len() as u32);
        for (i, s) in status.owned_shards.iter().enumerate() {
            shards.set(i as u32, *s);
        }
    }
    b.set_protocol_version(status.protocol_version);
    encode_unpacked(&msg)
}

/// Decode an `LfsStatus` from unpacked Cap'n Proto bytes.
pub fn decode_lfs_status(bytes: &[u8]) -> Result<LfsStatus, RpcCodecError> {
    let reader = read_unpacked(bytes)?;
    let r = reader
        .get_root::<cp::lfs_status::Reader<'_>>()
        .map_err(capnp_err)?;
    let mut owned_shards = Vec::new();
    if r.has_owned_shards() {
        let sr = r.get_owned_shards().map_err(capnp_err)?;
        let n = check_list_len(sr.len(), MAX_OWNED_SHARDS, "owned_shards")?;
        owned_shards.reserve(n);
        for s in sr.iter() {
            owned_shards.push(s);
        }
    }
    let pv = r.get_protocol_version();
    Ok(LfsStatus {
        node_id: r.get_node_id(),
        addr: read_text_capped(r.get_addr(), MAX_NAME_BYTES, "status.addr")?,
        owned_shards,
        protocol_version: if pv == 0 {
            MORZE_PROTOCOL_VERSION
        } else {
            pv
        },
    })
}

/// Encode an `FsResponse` as unpacked Cap'n Proto bytes.
pub fn encode_fs_response(resp: &FsResponse) -> Vec<u8> {
    match resp {
        FsResponse::Rmdir
        | FsResponse::SetPerms
        | FsResponse::SetDirSettings
        | FsResponse::CommitRollingAppend
        | FsResponse::CommitTailAppend
        | FsResponse::SealFile
        | FsResponse::SplitSubtree
        | FsResponse::CompleteMerge
        | FsResponse::AbortMerge
        | FsResponse::Hardlink => return Vec::new(),
        _ => {}
    }

    let mut msg = Builder::new_default();
    match resp {
        FsResponse::Lookup(opt) => {
            if let Some(entry) = opt {
                let b = msg.init_root::<cp::lookup_resp::Builder<'_>>();
                write_dir_entry(entry, b.init_entry());
            } else {
                let _ = msg.init_root::<cp::lookup_resp::Builder<'_>>();
            }
        }
        FsResponse::Stat(inode) | FsResponse::MarkExtentsShared(inode) => {
            write_inode(inode, msg.init_root());
        }
        FsResponse::Readdir {
            entries,
            has_more,
            next_cursor,
        } => {
            let mut b = msg.init_root::<cp::readdir_resp::Builder<'_>>();
            if !entries.is_empty() {
                let mut lr = b.reborrow().init_entries(entries.len() as u32);
                for (i, (name, entry)) in entries.iter().enumerate() {
                    let mut item = lr.reborrow().get(i as u32);
                    item.set_name(name.as_str());
                    write_dir_entry(entry, item.init_entry());
                }
            }
            b.set_has_more(*has_more);
            if !next_cursor.is_empty() {
                b.set_next_cursor(next_cursor.as_str());
            }
        }
        FsResponse::Mkdir(id)
        | FsResponse::Create(id)
        | FsResponse::Reflink(id)
        | FsResponse::CreateReflink(id) => {
            let mut b = msg.init_root::<cp::inode_id_resp::Builder<'_>>();
            b.set_inode(*id);
        }
        FsResponse::Unlink(chunks) => {
            let b = msg.init_root::<cp::chunk_list_resp::Builder<'_>>();
            if !chunks.is_empty() {
                let mut cr = b.init_chunks(chunks.len() as u32);
                for (i, c) in chunks.iter().enumerate() {
                    cr.set(i as u32, &c.to_le_bytes());
                }
            }
        }
        FsResponse::Rename(extents) | FsResponse::ReplaceExtents(extents) => {
            let b = msg.init_root::<cp::extent_list_resp::Builder<'_>>();
            if !extents.is_empty() {
                let mut er = b.init_extents(extents.len() as u32);
                for (i, e) in extents.iter().enumerate() {
                    write_file_extent(e, er.reborrow().get(i as u32));
                }
            }
        }
        FsResponse::GetDirSettings(settings) => {
            write_resolved_settings(settings, msg.init_root());
        }
        FsResponse::Checkpoint(chunk_id) => {
            let mut b = msg.init_root::<cp::checkpoint_resp::Builder<'_>>();
            b.set_chunk_id(&chunk_id.to_le_bytes());
        }
        FsResponse::PrepareMerge(snapshot) => {
            write_snapshot(snapshot, msg.init_root());
        }
        _ => unreachable!(),
    }
    encode_unpacked(&msg)
}

/// Decode an `FsResponse` from unpacked Cap'n Proto bytes for the given opcode.
pub fn decode_fs_response(op: u8, bytes: &[u8]) -> Result<FsResponse, RpcCodecError> {
    match op {
        OP_LFS_RMDIR => return Ok(FsResponse::Rmdir),
        OP_LFS_SET_PERMS => return Ok(FsResponse::SetPerms),
        OP_LFS_SET_DIR_SETTINGS => return Ok(FsResponse::SetDirSettings),
        OP_LFS_COMMIT_ROLLING_APPEND => return Ok(FsResponse::CommitRollingAppend),
        OP_LFS_COMMIT_TAIL_APPEND => return Ok(FsResponse::CommitTailAppend),
        OP_LFS_SEAL_FILE => return Ok(FsResponse::SealFile),
        OP_LFS_SPLIT_SUBTREE => return Ok(FsResponse::SplitSubtree),
        OP_LFS_COMPLETE_MERGE => return Ok(FsResponse::CompleteMerge),
        OP_LFS_ABORT_MERGE => return Ok(FsResponse::AbortMerge),
        OP_LFS_HARDLINK => return Ok(FsResponse::Hardlink),
        _ => {}
    }

    let reader = read_unpacked(bytes)?;
    match op {
        OP_LFS_LOOKUP => {
            let r = reader
                .get_root::<cp::lookup_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            let entry = if r.has_entry() {
                Some(read_dir_entry(r.get_entry().map_err(capnp_err)?)?)
            } else {
                None
            };
            Ok(FsResponse::Lookup(entry))
        }
        OP_LFS_STAT => Ok(FsResponse::Stat(read_inode(
            reader.get_root().map_err(capnp_err)?,
        )?)),
        OP_LFS_MARK_EXTENTS_SHARED => Ok(FsResponse::MarkExtentsShared(read_inode(
            reader.get_root().map_err(capnp_err)?,
        )?)),
        OP_LFS_READDIR => {
            let r = reader
                .get_root::<cp::readdir_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            let mut out = Vec::new();
            if r.has_entries() {
                let lr = r.get_entries().map_err(capnp_err)?;
                let n = check_list_len(lr.len(), MAX_RPC_DIR_ENTRIES, "readdir.entries")?;
                out.reserve(n);
                for item in lr.iter() {
                    let name =
                        read_text_capped(item.get_name(), MAX_NAME_BYTES, "readdir.entry.name")?;
                    if !item.has_entry() {
                        return Err(RpcCodecError::MissingField {
                            field: "NamedDirEntry.entry",
                        });
                    }
                    let entry = read_dir_entry(item.get_entry().map_err(capnp_err)?)?;
                    out.push((name, entry));
                }
            }
            let has_more = r.get_has_more();
            let next_cursor = if r.has_next_cursor() {
                read_text_capped(r.get_next_cursor(), MAX_NAME_BYTES, "readdir.next_cursor")?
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
                .map_err(capnp_err)?;
            Ok(FsResponse::Mkdir(r.get_inode()))
        }
        OP_LFS_CREATE => {
            let r = reader
                .get_root::<cp::inode_id_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsResponse::Create(r.get_inode()))
        }
        OP_LFS_REFLINK => {
            let r = reader
                .get_root::<cp::inode_id_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsResponse::Reflink(r.get_inode()))
        }
        OP_LFS_CREATE_REFLINK => {
            let r = reader
                .get_root::<cp::inode_id_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsResponse::CreateReflink(r.get_inode()))
        }
        OP_LFS_UNLINK => {
            let r = reader
                .get_root::<cp::chunk_list_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            let mut chunks = Vec::new();
            if r.has_chunks() {
                let cr = r.get_chunks().map_err(capnp_err)?;
                let n = check_list_len(cr.len(), MAX_RPC_EXTENTS, "unlink.chunks")?;
                chunks.reserve(n);
                for c in cr.iter() {
                    chunks.push(decode_chunk_id(c.map_err(capnp_err)?)?);
                }
            }
            Ok(FsResponse::Unlink(chunks))
        }
        OP_LFS_RENAME => {
            let r = reader
                .get_root::<cp::extent_list_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            let mut extents = Vec::new();
            if r.has_extents() {
                let er = r.get_extents().map_err(capnp_err)?;
                let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "rename.extents")?;
                extents.reserve(n);
                for e in er.iter() {
                    extents.push(read_file_extent(e)?);
                }
            }
            Ok(FsResponse::Rename(extents))
        }
        OP_LFS_GET_DIR_SETTINGS => Ok(FsResponse::GetDirSettings(read_resolved_settings(
            reader.get_root().map_err(capnp_err)?,
        )?)),
        OP_LFS_REPLACE_EXTENTS => {
            let r = reader
                .get_root::<cp::extent_list_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            let mut extents = Vec::new();
            if r.has_extents() {
                let er = r.get_extents().map_err(capnp_err)?;
                let n = check_list_len(er.len(), MAX_RPC_EXTENTS, "replace_extents.extents")?;
                extents.reserve(n);
                for e in er.iter() {
                    extents.push(read_file_extent(e)?);
                }
            }
            Ok(FsResponse::ReplaceExtents(extents))
        }
        OP_LFS_CHECKPOINT => {
            let r = reader
                .get_root::<cp::checkpoint_resp::Reader<'_>>()
                .map_err(capnp_err)?;
            Ok(FsResponse::Checkpoint(decode_chunk_id(
                r.get_chunk_id().map_err(capnp_err)?,
            )?))
        }
        OP_LFS_PREPARE_MERGE => Ok(FsResponse::PrepareMerge(read_snapshot(
            reader.get_root().map_err(capnp_err)?,
        )?)),
        other => Err(RpcCodecError::UnknownOpcode(other)),
    }
}

impl LfsStatus {
    pub fn to_capnp(&self) -> Vec<u8> {
        encode_lfs_status(self)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, String> {
        decode_lfs_status(bytes).map_err(Into::into)
    }
}

impl FsResponse {
    pub fn to_capnp(&self) -> Vec<u8> {
        encode_fs_response(self)
    }

    pub fn from_capnp(op: u8, bytes: &[u8]) -> Result<Self, String> {
        decode_fs_response(op, bytes).map_err(Into::into)
    }
}
