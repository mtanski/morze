//! `MDBC` commit-batch framing and recovery replay into `morze-lsm`.

use crc32fast::Hasher;
use morze_lsm::LsmEngine;
use thiserror::Error;

pub const MDBC_MAGIC: [u8; 4] = *b"MDBC";
pub const MDBC_VERSION: u16 = 1;

pub const FLAG_HAS_OUTBOX_ROWS: u16 = 1 << 0;
pub const FLAG_DDL_BARRIER: u16 = 1 << 1;

pub const MAX_OP_COUNT: u32 = 1_000_000;
pub const MAX_KEY_LEN: u32 = 64 * 1024;
pub const MAX_VAL_LEN: u32 = 16 * 1024 * 1024;

const OP_TAG_PUT: u8 = 1;
const OP_TAG_DELETE: u8 = 2;
const OP_TAG_DROP_CF: u8 = 3;

const HEADER_LEN: usize = 4 + 2 + 2 + 8 + 4; // 20 bytes
const CRC_LEN: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    Put {
        cf_id: u32,
        key: Vec<u8>,
        val: Vec<u8>,
    },
    Delete {
        cf_id: u32,
        key: Vec<u8>,
    },
    DropCf {
        cf_id: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalBatch {
    pub flags: u16,
    pub tx_seq: u64,
    pub ops: Vec<WalOp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplaySummary {
    pub frames_replayed: usize,
    pub frames_skipped_checkpoint: usize,
    pub ops_applied: usize,
    pub last_tx_seq: u64,
    pub truncated_tail_ignored: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WalError {
    #[error("frame truncated")]
    Truncated,
    #[error("invalid MDBC magic")]
    BadMagic,
    #[error("unsupported MDBC version {0}")]
    UnsupportedVersion(u16),
    #[error("op_count {0} exceeds maximum {MAX_OP_COUNT}")]
    TooManyOps(u32),
    #[error("invalid op tag {0}")]
    InvalidOpTag(u8),
    #[error("key length {0} exceeds maximum {MAX_KEY_LEN}")]
    KeyTooLarge(u32),
    #[error("value length {0} exceeds maximum {MAX_VAL_LEN}")]
    ValTooLarge(u32),
    #[error("CRC32 mismatch: expected 0x{expected:08x}, got 0x{actual:08x}")]
    CrcMismatch { expected: u32, actual: u32 },
    #[error("trailing bytes after frame CRC ({0} extra bytes)")]
    TrailingBytes(usize),
}

pub fn encode_batch(batch: &WalBatch) -> Result<Vec<u8>, WalError> {
    if batch.ops.len() > MAX_OP_COUNT as usize {
        return Err(WalError::TooManyOps(batch.ops.len() as u32));
    }
    let mut out = Vec::with_capacity(HEADER_LEN + batch.ops.len() * 16 + CRC_LEN);
    out.extend_from_slice(&MDBC_MAGIC);
    out.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    out.extend_from_slice(&batch.flags.to_le_bytes());
    out.extend_from_slice(&batch.tx_seq.to_le_bytes());
    out.extend_from_slice(&(batch.ops.len() as u32).to_le_bytes());

    for op in &batch.ops {
        match op {
            WalOp::Put { cf_id, key, val } => {
                if key.len() > MAX_KEY_LEN as usize {
                    return Err(WalError::KeyTooLarge(key.len() as u32));
                }
                if val.len() > MAX_VAL_LEN as usize {
                    return Err(WalError::ValTooLarge(val.len() as u32));
                }
                out.extend_from_slice(&cf_id.to_le_bytes());
                out.push(OP_TAG_PUT);
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
                out.extend_from_slice(&(val.len() as u32).to_le_bytes());
                out.extend_from_slice(val);
            }
            WalOp::Delete { cf_id, key } => {
                if key.len() > MAX_KEY_LEN as usize {
                    return Err(WalError::KeyTooLarge(key.len() as u32));
                }
                out.extend_from_slice(&cf_id.to_le_bytes());
                out.push(OP_TAG_DELETE);
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
            }
            WalOp::DropCf { cf_id } => {
                out.extend_from_slice(&cf_id.to_le_bytes());
                out.push(OP_TAG_DROP_CF);
            }
        }
    }

    let mut hasher = Hasher::new();
    hasher.update(&out);
    let crc = hasher.finalize();
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

#[inline]
fn read_u16_le(buf: &[u8], pos: &mut usize) -> Result<u16, WalError> {
    if *pos + 2 > buf.len() {
        return Err(WalError::Truncated);
    }
    let v = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]);
    *pos += 2;
    Ok(v)
}

#[inline]
fn read_u32_le(buf: &[u8], pos: &mut usize) -> Result<u32, WalError> {
    if *pos + 4 > buf.len() {
        return Err(WalError::Truncated);
    }
    let v = u32::from_le_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
    *pos += 4;
    Ok(v)
}

#[inline]
fn read_u64_le(buf: &[u8], pos: &mut usize) -> Result<u64, WalError> {
    if *pos + 8 > buf.len() {
        return Err(WalError::Truncated);
    }
    let v = u64::from_le_bytes([
        buf[*pos],
        buf[*pos + 1],
        buf[*pos + 2],
        buf[*pos + 3],
        buf[*pos + 4],
        buf[*pos + 5],
        buf[*pos + 6],
        buf[*pos + 7],
    ]);
    *pos += 8;
    Ok(v)
}

/// Validate magic, version, caps, lengths, and CRC32 before allocating any
/// `Vec` for the decoded operations.
pub fn decode_batch(frame: &[u8]) -> Result<WalBatch, WalError> {
    if frame.len() < HEADER_LEN + CRC_LEN {
        return Err(WalError::Truncated);
    }
    if frame[0..4] != MDBC_MAGIC {
        return Err(WalError::BadMagic);
    }

    let payload_end = frame.len() - CRC_LEN;
    let expected_crc = u32::from_le_bytes([
        frame[payload_end],
        frame[payload_end + 1],
        frame[payload_end + 2],
        frame[payload_end + 3],
    ]);
    let mut hasher = Hasher::new();
    hasher.update(&frame[..payload_end]);
    let actual_crc = hasher.finalize();
    if actual_crc != expected_crc {
        return Err(WalError::CrcMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }

    let payload = &frame[..payload_end];
    let mut pos = 4usize;
    let version = read_u16_le(payload, &mut pos)?;
    if version != MDBC_VERSION {
        return Err(WalError::UnsupportedVersion(version));
    }
    let flags = read_u16_le(payload, &mut pos)?;
    let tx_seq = read_u64_le(payload, &mut pos)?;
    let op_count = read_u32_le(payload, &mut pos)?;
    if op_count > MAX_OP_COUNT {
        return Err(WalError::TooManyOps(op_count));
    }

    // Pass 1: validate every op boundary without allocating.
    let ops_start = pos;
    for _ in 0..op_count {
        let _cf_id = read_u32_le(payload, &mut pos)?;
        if pos >= payload.len() {
            return Err(WalError::Truncated);
        }
        let tag = payload[pos];
        pos += 1;
        match tag {
            OP_TAG_PUT => {
                let key_len = read_u32_le(payload, &mut pos)?;
                if key_len > MAX_KEY_LEN {
                    return Err(WalError::KeyTooLarge(key_len));
                }
                if pos.checked_add(key_len as usize).is_none_or(|e| e > payload.len()) {
                    return Err(WalError::Truncated);
                }
                pos += key_len as usize;
                let val_len = read_u32_le(payload, &mut pos)?;
                if val_len > MAX_VAL_LEN {
                    return Err(WalError::ValTooLarge(val_len));
                }
                if pos.checked_add(val_len as usize).is_none_or(|e| e > payload.len()) {
                    return Err(WalError::Truncated);
                }
                pos += val_len as usize;
            }
            OP_TAG_DELETE => {
                let key_len = read_u32_le(payload, &mut pos)?;
                if key_len > MAX_KEY_LEN {
                    return Err(WalError::KeyTooLarge(key_len));
                }
                if pos.checked_add(key_len as usize).is_none_or(|e| e > payload.len()) {
                    return Err(WalError::Truncated);
                }
                pos += key_len as usize;
            }
            OP_TAG_DROP_CF => {}
            other => return Err(WalError::InvalidOpTag(other)),
        }
    }
    if pos != payload.len() {
        return Err(WalError::TrailingBytes(payload.len() - pos));
    }

    // Pass 2: materialize validated ops.
    pos = ops_start;
    let mut ops = Vec::with_capacity(op_count as usize);
    for _ in 0..op_count {
        let cf_id = read_u32_le(payload, &mut pos)?;
        let tag = payload[pos];
        pos += 1;
        match tag {
            OP_TAG_PUT => {
                let key_len = read_u32_le(payload, &mut pos)? as usize;
                let key = payload[pos..pos + key_len].to_vec();
                pos += key_len;
                let val_len = read_u32_le(payload, &mut pos)? as usize;
                let val = payload[pos..pos + val_len].to_vec();
                pos += val_len;
                ops.push(WalOp::Put { cf_id, key, val });
            }
            OP_TAG_DELETE => {
                let key_len = read_u32_le(payload, &mut pos)? as usize;
                let key = payload[pos..pos + key_len].to_vec();
                pos += key_len;
                ops.push(WalOp::Delete { cf_id, key });
            }
            OP_TAG_DROP_CF => {
                ops.push(WalOp::DropCf { cf_id });
            }
            _ => unreachable!("validated in pass 1"),
        }
    }

    Ok(WalBatch { flags, tx_seq, ops })
}

/// Replay `MDBC` frames into an [`LsmEngine`], skipping frames with
/// `tx_seq <= checkpoint_lsn`.
///
/// When `tolerate_corrupt_tail` is true, a single corrupt or truncated final
/// frame is ignored (modeling crash recovery of an incomplete tail write).
pub fn replay_frames_into_lsm(
    engine: &mut LsmEngine,
    frames: &[&[u8]],
    checkpoint_lsn: u64,
    tolerate_corrupt_tail: bool,
) -> Result<ReplaySummary, WalError> {
    let mut summary = ReplaySummary {
        frames_replayed: 0,
        frames_skipped_checkpoint: 0,
        ops_applied: 0,
        last_tx_seq: checkpoint_lsn,
        truncated_tail_ignored: false,
    };

    for (idx, frame) in frames.iter().enumerate() {
        let is_last = idx + 1 == frames.len();
        let batch = match decode_batch(frame) {
            Ok(batch) => batch,
            Err(_) if tolerate_corrupt_tail && is_last => {
                summary.truncated_tail_ignored = true;
                break;
            }
            Err(err) => return Err(err),
        };
        if batch.tx_seq <= checkpoint_lsn {
            summary.frames_skipped_checkpoint += 1;
            continue;
        }
        for op in batch.ops {
            match op {
                WalOp::Put { cf_id, key, val } => {
                    engine.put_cf(cf_id, key, val, batch.tx_seq);
                }
                WalOp::Delete { cf_id, key } => {
                    engine.delete_cf(cf_id, key, batch.tx_seq);
                }
                WalOp::DropCf { cf_id } => {
                    let _ = engine.drop_cf(cf_id);
                }
            }
            summary.ops_applied += 1;
        }
        summary.frames_replayed += 1;
        if batch.tx_seq > summary.last_tx_seq {
            summary.last_tx_seq = batch.tx_seq;
        }
    }

    Ok(summary)
}
