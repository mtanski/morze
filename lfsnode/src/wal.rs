//! WAL operation payloads (re-exported from `morze-lfs-proto`) and
//! CRC32-protected checkpoint encoding/decoding helpers for `lfsnode`.
//!
//! WAL framing, CRC32 verification, segment rotation, sealing, and tail
//! reconciliation are handled by `morze-log` (`blocks/log`).

pub use morze_lfs_proto::model::{ShardCheckpoint, WalOp};

use crate::model::FsError;

const CKPT_MAGIC: [u8; 4] = *b"LFCK";
const HEADER_LEN: usize = 12;

/// Encode a [`ShardCheckpoint`] into a framed, CRC32-protected byte buffer.
pub fn encode_checkpoint(ckpt: &ShardCheckpoint) -> Result<Vec<u8>, FsError> {
    let payload = morze_lfs_proto::disk_codec::encode_checkpoint_packed(ckpt)
        .map_err(FsError::Corrupt)?;
    let len = payload.len() as u32;
    let checksum = crc32fast::hash(&payload);
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(&CKPT_MAGIC);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Decode and CRC32-verify a framed [`ShardCheckpoint`] buffer.
pub fn decode_checkpoint(buf: &[u8]) -> Result<ShardCheckpoint, FsError> {
    if buf.len() < HEADER_LEN {
        return Err(FsError::Corrupt("checkpoint shorter than header".into()));
    }
    if buf[0..4] != CKPT_MAGIC {
        return Err(FsError::Corrupt("bad checkpoint magic".into()));
    }
    let len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    let expected_crc = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
    let end = HEADER_LEN
        .checked_add(len)
        .ok_or_else(|| FsError::Corrupt("checkpoint length overflow".into()))?;
    if end > buf.len() {
        return Err(FsError::Corrupt("truncated checkpoint payload".into()));
    }
    let payload = &buf[HEADER_LEN..end];
    if crc32fast::hash(payload) != expected_crc {
        return Err(FsError::Corrupt("checkpoint crc mismatch".into()));
    }
    morze_lfs_proto::disk_codec::decode_checkpoint_packed(payload).map_err(FsError::Corrupt)
}
