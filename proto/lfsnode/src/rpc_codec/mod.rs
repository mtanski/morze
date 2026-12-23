//! Unpacked Cap'n Proto wire codecs for `lfsnode` per-op RPCs.
//!
//! Uses `capnp::serialize::write_message_to_words` and zero-copy
//! `capnp::serialize::read_message_from_flat_slice` for low-latency RPC framing.

mod requests;
mod responses;
mod types;

use capnp::message::{Builder, HeapAllocator, ReaderOptions};
use capnp::serialize;
use cnode::ChunkId;
use thiserror::Error;

pub use requests::{decode_fs_request, encode_fs_request};
pub use responses::{
    decode_fs_response, decode_lfs_status, encode_fs_response, encode_lfs_status,
};

pub const MAX_RPC_EXTENTS: usize = 65_536;
pub const MAX_RPC_XATTRS: usize = 1_024;
pub const MAX_RPC_DIR_ENTRIES: usize = 65_536;
pub const MAX_SUBTREE_ITEMS: usize = 262_144;
pub const MAX_OWNED_SHARDS: usize = 65_536;
pub const MAX_NAME_BYTES: usize = 4_096;
pub const MAX_XATTR_VALUE_BYTES: usize = 65_536;
pub const MAX_CHECKPOINT_ITEMS: usize = 1_048_576;

pub const DEFAULT_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(256 * 1024),
    nesting_limit: 64,
};

/// Returns the standard Cap'n Proto reader options for RPC decoding.
pub const fn reader_options() -> ReaderOptions {
    DEFAULT_READER_OPTIONS
}

/// Structured error returned by `lfsnode` RPC codec decoders.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum RpcCodecError {
    #[error("capnp decode error: {0}")]
    Capnp(String),
    #[error("list {field} length {len} exceeds limit {max}")]
    ListTooLarge {
        field: &'static str,
        len: usize,
        max: usize,
    },
    #[error("field {field} length {len} exceeds limit {max}")]
    BytesTooLarge {
        field: &'static str,
        len: usize,
        max: usize,
    },
    #[error("invalid chunk id length {len} (expected 16)")]
    InvalidChunkIdLen { len: usize },
    #[error("missing required field {field}")]
    MissingField { field: &'static str },
    #[error("unknown lfs opcode {0:#x}")]
    UnknownOpcode(u8),
}

impl From<RpcCodecError> for String {
    fn from(err: RpcCodecError) -> Self {
        err.to_string()
    }
}

pub(crate) fn check_list_len(
    len: u32,
    max: usize,
    field: &'static str,
) -> Result<usize, RpcCodecError> {
    let n = len as usize;
    if n > max {
        return Err(RpcCodecError::ListTooLarge { field, len: n, max });
    }
    Ok(n)
}

pub(crate) fn check_bytes_len(
    len: usize,
    max: usize,
    field: &'static str,
) -> Result<(), RpcCodecError> {
    if len > max {
        return Err(RpcCodecError::BytesTooLarge { field, len, max });
    }
    Ok(())
}

pub(crate) fn decode_chunk_id(bytes: &[u8]) -> Result<ChunkId, RpcCodecError> {
    let arr: [u8; 16] = bytes
        .try_into()
        .map_err(|_| RpcCodecError::InvalidChunkIdLen { len: bytes.len() })?;
    Ok(u128::from_le_bytes(arr))
}

pub(crate) fn read_text_capped(
    res: capnp::Result<capnp::text::Reader<'_>>,
    max: usize,
    field: &'static str,
) -> Result<String, RpcCodecError> {
    let s = res
        .map_err(|e| RpcCodecError::Capnp(e.to_string()))?
        .to_str()
        .map_err(|e| RpcCodecError::Capnp(e.to_string()))?;
    check_bytes_len(s.len(), max, field)?;
    Ok(s.to_owned())
}

pub(crate) fn encode_unpacked(msg: &Builder<HeapAllocator>) -> Vec<u8> {
    serialize::write_message_to_words(msg)
}

pub(crate) fn read_unpacked(
    mut bytes: &[u8],
) -> Result<capnp::message::Reader<capnp::serialize::BufferSegments<&[u8]>>, RpcCodecError> {
    serialize::read_message_from_flat_slice(&mut bytes, reader_options())
        .map_err(|e| RpcCodecError::Capnp(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        AppendCommitMode, CompressionMode, DirEntry, DirSettings, FileExtent, FsProtectionSpec,
        Inode, InodeMeta, ResolvedDirSettings, WriteMode,
    };
    use crate::wire::{
        FsRequest, FsResponse, LfsStatus, SubtreeSnapshotWire, ALL_LFS_FS_OPS,
        MORZE_PROTOCOL_VERSION, OP_LFS_ABORT_MERGE, OP_LFS_CREATE, OP_LFS_CREATE_REFLINK,
        OP_LFS_HARDLINK, OP_LFS_LOOKUP, OP_LFS_MARK_EXTENTS_SHARED, OP_LFS_REFLINK, OP_LFS_STAT,
    };

    fn sample_meta() -> InodeMeta {
        let mut m = InodeMeta::new(1000, 1000, 0o644, 42);
        m.size = 1234;
        m.xattrs.insert("user.tag".to_string(), b"val".to_vec());
        m
    }

    fn sample_settings() -> DirSettings {
        DirSettings {
            pool_id: Some(7),
            default_protection: Some(FsProtectionSpec::UniformLrc {
                k: 4,
                l: 2,
                g: 2,
                stripe_unit: 4096,
            }),
            default_write_mode: Some(WriteMode::TailAppend {
                max_chunk_bytes: 16 * 1024 * 1024,
            }),
            commit_mode: Some(AppendCommitMode::OnSealOrRollover),
            compression: Some(CompressionMode::Lz4),
            split_threshold: Some(1000),
            merge_threshold: Some(100),
        }
    }

    fn sample_extent(shared: bool) -> FileExtent {
        FileExtent {
            file_offset: 0,
            len: 4096,
            pool_id: 2,
            chunk_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
            chunk_offset: 128,
            protection: FsProtectionSpec::Compose {
                tail: Box::new(FsProtectionSpec::Replicate { n: 3, w: 2 }),
                body: Box::new(FsProtectionSpec::Ec {
                    k: 4,
                    m: 2,
                    stripe_unit: 64 * 1024,
                }),
            },
            sealed: true,
            shared,
        }
    }

    fn sample_inode(nlink: u32) -> Inode {
        let mut ino = Inode::new_file(99, 1, sample_meta(), Some(sample_settings()));
        ino.extents.push(sample_extent(true));
        ino.nlink = nlink;
        ino
    }

    fn sample_snapshot() -> SubtreeSnapshotWire {
        SubtreeSnapshotWire {
            child_shard: 5,
            child_root_inode: 50,
            applied_lsn: 777,
            inodes: vec![sample_inode(2)],
            dir_entries: vec![(
                (50, "a".to_string()),
                DirEntry::Delegation {
                    child_shard: 9,
                    child_root_inode: 90,
                },
            )],
            chunks_to_gc: vec![0xdead_beef],
        }
    }

    #[test]
    fn status_roundtrip() {
        let status = LfsStatus {
            node_id: 3,
            addr: "127.0.0.1:9100".to_string(),
            owned_shards: vec![1, 2, 42],
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        let bytes = encode_lfs_status(&status);
        assert_eq!(decode_lfs_status(&bytes).unwrap(), status);
    }

    #[test]
    fn all_fs_requests_roundtrip() {
        let cid = 0xaabb_ccdd_eeff_0011_2233_4455_6677_8899u128;
        let reqs = vec![
            FsRequest::Lookup {
                shard_id: 1,
                parent: 2,
                name: "hello".into(),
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
                name: "dir".into(),
                meta: sample_meta(),
                settings: Some(sample_settings()),
                client_id: cid,
                request_id: 1,
            },
            FsRequest::Create {
                shard_id: 1,
                parent: 2,
                name: "f".into(),
                meta: sample_meta(),
                now_ms: 99,
                client_id: cid,
                request_id: 2,
            },
            FsRequest::Unlink {
                shard_id: 1,
                parent: 2,
                name: "f".into(),
                client_id: cid,
                request_id: 3,
            },
            FsRequest::Rmdir {
                shard_id: 1,
                parent: 2,
                name: "dir".into(),
                client_id: cid,
                request_id: 4,
            },
            FsRequest::Rename {
                shard_id: 1,
                old_parent: 2,
                old_name: "a".into(),
                new_parent: 3,
                new_name: "b".into(),
                client_id: cid,
                request_id: 5,
            },
            FsRequest::SetPerms {
                shard_id: 1,
                inode: 9,
                uid: 10,
                gid: 20,
                mode: 0o755,
                mtime_ms: 123,
                client_id: cid,
                request_id: 6,
            },
            FsRequest::SetDirSettings {
                shard_id: 1,
                dir: 2,
                settings: sample_settings(),
                client_id: cid,
                request_id: 7,
            },
            FsRequest::GetDirSettings {
                shard_id: 1,
                dir: 2,
            },
            FsRequest::CommitRollingAppend {
                shard_id: 1,
                inode: 9,
                extent: sample_extent(false),
                mtime_ms: 124,
                client_id: cid,
                request_id: 8,
            },
            FsRequest::CommitTailAppend {
                shard_id: 1,
                inode: 9,
                new_size: 4096,
                mtime_ms: 125,
                client_id: cid,
                request_id: 9,
            },
            FsRequest::SealFile {
                shard_id: 1,
                inode: 9,
                mtime_ms: 126,
                client_id: cid,
                request_id: 10,
            },
            FsRequest::ReplaceExtents {
                shard_id: 1,
                inode: 9,
                expected_extents_len: 1,
                new_extents: vec![sample_extent(true)],
                now_ms: 127,
                client_id: cid,
                request_id: 11,
            },
            FsRequest::Checkpoint { shard_id: 1 },
            FsRequest::SplitSubtree {
                shard_id: 1,
                parent: 2,
                name: "sub".into(),
                child_shard_id: 4,
            },
            FsRequest::PrepareMerge {
                shard_id: 4,
                parent_shard_id: 1,
            },
            FsRequest::CompleteMerge {
                shard_id: 1,
                parent: 2,
                name: "sub".into(),
                snapshot: sample_snapshot(),
            },
            FsRequest::AbortMerge {
                shard_id: 4,
                parent_shard_id: 1,
            },
            FsRequest::Hardlink {
                shard_id: 1,
                src_inode: 9,
                dst_parent: 2,
                dst_name: "hl".into(),
                now_ms: 200,
                client_id: cid,
                request_id: 12,
            },
            FsRequest::Reflink {
                shard_id: 1,
                src_inode: 9,
                dst_parent: 2,
                dst_name: "rl".into(),
                src_offset: 64,
                len: Some(2048),
                now_ms: 201,
                client_id: cid,
                request_id: 13,
            },
            FsRequest::Reflink {
                shard_id: 1,
                src_inode: 9,
                dst_parent: 2,
                dst_name: "rl_full".into(),
                src_offset: 0,
                len: None,
                now_ms: 202,
                client_id: cid,
                request_id: 14,
            },
            FsRequest::MarkExtentsShared {
                shard_id: 1,
                inode: 9,
                now_ms: 203,
                client_id: cid,
                request_id: 15,
            },
            FsRequest::CreateReflink {
                shard_id: 1,
                parent: 2,
                name: "crl".into(),
                meta: sample_meta(),
                extents: vec![sample_extent(true)],
                now_ms: 204,
                client_id: cid,
                request_id: 16,
            },
        ];

        for req in &reqs {
            let op = req.op();
            let bytes = encode_fs_request(req);
            let decoded = decode_fs_request(op, &bytes).expect("decode req");
            assert_eq!(&decoded, req);
            assert_eq!(decoded.client_id(), req.client_id());
            assert_eq!(decoded.request_id(), req.request_id());
        }
    }

    #[test]
    fn all_fs_responses_roundtrip() {
        let resolved = ResolvedDirSettings {
            pool_id: Some(3),
            default_protection: FsProtectionSpec::default_r3(),
            default_write_mode: Some(WriteMode::RollingAppend {
                target_chunk_bytes: 8 * 1024 * 1024,
            }),
            commit_mode: AppendCommitMode::PerFlush,
            compression: CompressionMode::Zstd,
            split_threshold: Some(500),
            merge_threshold: Some(50),
        };
        let cases = vec![
            (OP_LFS_LOOKUP, FsResponse::Lookup(Some(DirEntry::Inode(7)))),
            (OP_LFS_LOOKUP, FsResponse::Lookup(None)),
            (OP_LFS_STAT, FsResponse::Stat(sample_inode(3))),
            (
                crate::wire::OP_LFS_READDIR,
                FsResponse::Readdir {
                    entries: vec![("x".into(), DirEntry::Inode(11))],
                    has_more: true,
                    next_cursor: "x".into(),
                },
            ),
            (crate::wire::OP_LFS_MKDIR, FsResponse::Mkdir(12)),
            (OP_LFS_CREATE, FsResponse::Create(13)),
            (
                crate::wire::OP_LFS_UNLINK,
                FsResponse::Unlink(vec![1, 2, 3]),
            ),
            (crate::wire::OP_LFS_RMDIR, FsResponse::Rmdir),
            (
                crate::wire::OP_LFS_RENAME,
                FsResponse::Rename(vec![sample_extent(false)]),
            ),
            (crate::wire::OP_LFS_SET_PERMS, FsResponse::SetPerms),
            (
                crate::wire::OP_LFS_SET_DIR_SETTINGS,
                FsResponse::SetDirSettings,
            ),
            (
                crate::wire::OP_LFS_GET_DIR_SETTINGS,
                FsResponse::GetDirSettings(resolved),
            ),
            (
                crate::wire::OP_LFS_COMMIT_ROLLING_APPEND,
                FsResponse::CommitRollingAppend,
            ),
            (
                crate::wire::OP_LFS_COMMIT_TAIL_APPEND,
                FsResponse::CommitTailAppend,
            ),
            (crate::wire::OP_LFS_SEAL_FILE, FsResponse::SealFile),
            (
                crate::wire::OP_LFS_REPLACE_EXTENTS,
                FsResponse::ReplaceExtents(vec![sample_extent(true)]),
            ),
            (crate::wire::OP_LFS_CHECKPOINT, FsResponse::Checkpoint(55)),
            (crate::wire::OP_LFS_SPLIT_SUBTREE, FsResponse::SplitSubtree),
            (
                crate::wire::OP_LFS_PREPARE_MERGE,
                FsResponse::PrepareMerge(sample_snapshot()),
            ),
            (
                crate::wire::OP_LFS_COMPLETE_MERGE,
                FsResponse::CompleteMerge,
            ),
            (OP_LFS_ABORT_MERGE, FsResponse::AbortMerge),
            (OP_LFS_HARDLINK, FsResponse::Hardlink),
            (OP_LFS_REFLINK, FsResponse::Reflink(91)),
            (
                OP_LFS_MARK_EXTENTS_SHARED,
                FsResponse::MarkExtentsShared(sample_inode(2)),
            ),
            (OP_LFS_CREATE_REFLINK, FsResponse::CreateReflink(92)),
        ];

        for (op, resp) in &cases {
            let bytes = encode_fs_response(resp);
            let decoded = decode_fs_response(*op, &bytes).expect("decode resp");
            assert_eq!(&decoded, resp);
        }
    }

    #[test]
    fn inode_nlink_zero_normalizes_to_one() {
        let mut ino = sample_inode(0);
        ino.nlink = 0;
        let bytes = encode_fs_response(&FsResponse::Stat(ino));
        let FsResponse::Stat(decoded) = decode_fs_response(OP_LFS_STAT, &bytes).unwrap() else {
            panic!("expected Stat");
        };
        assert_eq!(decoded.nlink, 1);
    }

    #[test]
    fn rejects_oversized_name_and_truncated_frames() {
        let req = FsRequest::Lookup {
            shard_id: 1,
            parent: 1,
            name: "a".repeat(MAX_NAME_BYTES + 1),
        };
        let bytes = encode_fs_request(&req);
        assert!(decode_fs_request(OP_LFS_LOOKUP, &bytes).is_err());
        assert!(decode_fs_request(OP_LFS_LOOKUP, &bytes[..4]).is_err());
        assert!(decode_fs_request(0xff, &bytes).is_err());
        assert!(decode_fs_response(0xff, &[]).is_err());
    }

    #[test]
    fn deterministic_seeded_fuzz_rpc_decoders() {
        let mut seed = 0x51a7_c0de_1234_5678u64;
        let mut next_u64 = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        let sample = encode_fs_request(&FsRequest::Create {
            shard_id: 1,
            parent: 2,
            name: "fuzz".into(),
            meta: sample_meta(),
            now_ms: 1,
            client_id: 2,
            request_id: 3,
        });

        let mut buf = Vec::with_capacity(256);
        for i in 0..1024 {
            buf.clear();
            if i % 2 == 0 {
                buf.extend_from_slice(&sample);
                let idx = (next_u64() as usize) % buf.len();
                buf[idx] ^= (next_u64() & 0xff) as u8;
            } else {
                let len = (next_u64() as usize) % 128;
                for _ in 0..len {
                    buf.push((next_u64() & 0xff) as u8);
                }
            }
            let (op, _) = ALL_LFS_FS_OPS[(next_u64() as usize) % ALL_LFS_FS_OPS.len()];
            let _ = decode_fs_request(op, &buf);
            let _ = decode_fs_response(op, &buf);
            let _ = decode_lfs_status(&buf);
        }
    }
}
