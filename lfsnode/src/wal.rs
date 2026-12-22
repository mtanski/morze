//! Framed CRC32-protected WAL and checkpoint codecs for `lfsnode`.
//!
//! Record format: `[magic: 4][len: u32 LE][crc32: u32 LE][json payload]`
//! On replay, a torn tail or CRC mismatch stops cleanly at the last valid record.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::model::{DirEntry, DirSettings, FileExtent, FsError, Inode, InodeMeta};
use crate::shard_table::{FsShardId, InodeId};

const WAL_MAGIC: [u8; 4] = *b"LFWL";
const CKPT_MAGIC: [u8; 4] = *b"LFCK";
const HEADER_LEN: usize = 12;

/// Pure-Rust IEEE CRC32 helper (avoids extra external crate dependencies).
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// One logical mutation recorded in a shard's WAL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WalOp {
    Mkdir {
        parent: InodeId,
        name: String,
        inode: InodeId,
        meta: InodeMeta,
        settings: Option<DirSettings>,
    },
    Create {
        parent: InodeId,
        name: String,
        inode: InodeId,
        meta: InodeMeta,
        settings: Option<DirSettings>,
    },
    Unlink {
        parent: InodeId,
        name: String,
        inode: InodeId,
    },
    Rmdir {
        parent: InodeId,
        name: String,
        inode: InodeId,
    },
    Rename {
        src_parent: InodeId,
        src_name: String,
        dst_parent: InodeId,
        dst_name: String,
        inode: InodeId,
        now_ms: u64,
        #[serde(default)]
        replaced_inode: Option<InodeId>,
    },
    SetPerms {
        inode: InodeId,
        uid: u32,
        gid: u32,
        mode: u16,
        now_ms: u64,
    },
    SetDirSettings {
        inode: InodeId,
        settings: DirSettings,
        now_ms: u64,
    },
    CommitRollingAppend {
        inode: InodeId,
        extent: FileExtent,
        new_size: u64,
        now_ms: u64,
    },
    CommitTailAppend {
        inode: InodeId,
        new_tail_len: u64,
        new_size: u64,
        now_ms: u64,
    },
    SealFile {
        inode: InodeId,
        now_ms: u64,
    },
    InstallDelegation {
        parent: InodeId,
        name: String,
        child_shard: FsShardId,
        child_root_inode: InodeId,
        removed_inodes: Vec<InodeId>,
    },
    RemoveDelegationAndImport {
        parent: InodeId,
        name: String,
        inodes: Vec<Inode>,
        dir_entries: Vec<((InodeId, String), DirEntry)>,
    },
}

/// Framed WAL entry tagged with `(lease_epoch, lsn)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalRecord {
    pub lease_epoch: u64,
    pub lsn: u64,
    pub op: WalOp,
}

impl WalRecord {
    pub fn encode(&self) -> Result<Vec<u8>, FsError> {
        let payload = serde_json::to_vec(self).map_err(|e| FsError::Corrupt(e.to_string()))?;
        let len = payload.len() as u32;
        let checksum = crc32(&payload);
        let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
        out.extend_from_slice(&WAL_MAGIC);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&checksum.to_le_bytes());
        out.extend_from_slice(&payload);
        Ok(out)
    }
}

/// Decode as many valid CRC-checked WAL records as possible from `buf`.
/// Returns `(records, valid_byte_len)`. Any torn tail or CRC mismatch stops cleanly.
pub fn decode_wal_stream(buf: &[u8]) -> (Vec<WalRecord>, usize) {
    let mut records = Vec::new();
    let mut pos = 0usize;
    while pos + HEADER_LEN <= buf.len() {
        if buf[pos..pos + 4] != WAL_MAGIC {
            break;
        }
        let len = u32::from_le_bytes([buf[pos + 4], buf[pos + 5], buf[pos + 6], buf[pos + 7]])
            as usize;
        let expected_crc =
            u32::from_le_bytes([buf[pos + 8], buf[pos + 9], buf[pos + 10], buf[pos + 11]]);
        let end = match pos.checked_add(HEADER_LEN).and_then(|p| p.checked_add(len)) {
            Some(e) if e <= buf.len() => e,
            _ => break,
        };
        let payload = &buf[pos + HEADER_LEN..end];
        if crc32(payload) != expected_crc {
            break;
        }
        let rec: WalRecord = match serde_json::from_slice(payload) {
            Ok(r) => r,
            Err(_) => break,
        };
        records.push(rec);
        pos = end;
    }
    (records, pos)
}

/// Immutable shard checkpoint stored as a chunk on `snode`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardCheckpoint {
    pub shard_id: FsShardId,
    pub root_inode: InodeId,
    pub applied_lsn: u64,
    pub next_inode: InodeId,
    pub inode_hi: InodeId,
    pub inodes: BTreeMap<InodeId, Inode>,
    pub dir_entries: Vec<((InodeId, String), DirEntry)>,
}

impl ShardCheckpoint {
    pub fn encode(&self) -> Result<Vec<u8>, FsError> {
        let payload = serde_json::to_vec(self).map_err(|e| FsError::Corrupt(e.to_string()))?;
        let len = payload.len() as u32;
        let checksum = crc32(&payload);
        let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
        out.extend_from_slice(&CKPT_MAGIC);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&checksum.to_le_bytes());
        out.extend_from_slice(&payload);
        Ok(out)
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FsError> {
        if buf.len() < HEADER_LEN {
            return Err(FsError::Corrupt("checkpoint shorter than header".into()));
        }
        if buf[0..4] != CKPT_MAGIC {
            return Err(FsError::Corrupt("bad checkpoint magic".into()));
        }
        let len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
        let expected_crc = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
        let end = HEADER_LEN + len;
        if end > buf.len() {
            return Err(FsError::Corrupt("truncated checkpoint payload".into()));
        }
        let payload = &buf[HEADER_LEN..end];
        if crc32(payload) != expected_crc {
            return Err(FsError::Corrupt("checkpoint crc mismatch".into()));
        }
        serde_json::from_slice(payload).map_err(|e| FsError::Corrupt(e.to_string()))
    }
}
