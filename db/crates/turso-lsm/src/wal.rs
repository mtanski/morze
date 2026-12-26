//! `MDBC` commit-batch framing (v2) and zero-copy recovery replay into `morze-lsm`.

use std::collections::BTreeMap;

use crc32fast::Hasher;
use morze_lsm::LsmEngine;
use thiserror::Error;

pub const MDBC_MAGIC: [u8; 4] = *b"MDBC";
pub const MDBC_VERSION: u16 = 2;

pub const FLAG_HAS_OUTBOX_ROWS: u16 = 1 << 0;
pub const FLAG_DDL_BARRIER: u16 = 1 << 1;

pub const RESP_EXEC: u8 = 0;
pub const RESP_EXEC_BATCH: u8 = 1;
pub const RESP_TX_COMMIT: u8 = 2;
pub const RESP_DDL: u8 = 3;

const RESP_KIND_SHIFT: u16 = 8;
const RESP_KIND_MASK: u16 = 0xFF00;

pub const MAX_OP_COUNT: u32 = 1_000_000;
pub const MAX_KEY_LEN: u32 = 64 * 1024;
pub const MAX_VAL_LEN: u32 = 16 * 1024 * 1024;

const OP_TAG_PUT: u8 = 1;
const OP_TAG_DELETE: u8 = 2;
const OP_TAG_DROP_CF: u8 = 3;

// magic(4) + version(2) + flags(2) + request_id(8) + tx_seq(8) + rows_affected(8) + op_count(4)
const HEADER_LEN: usize = 4 + 2 + 2 + 8 + 8 + 8 + 4; // 36 bytes
const CRC_LEN: usize = 4;

/// Owned WAL operation.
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

/// Zero-copy WAL operation borrowing slices directly from an `MDBC` frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalOpRef<'a> {
    Put {
        cf_id: u32,
        key: &'a [u8],
        val: &'a [u8],
    },
    Delete {
        cf_id: u32,
        key: &'a [u8],
    },
    DropCf {
        cf_id: u32,
    },
}

/// Owned `MDBC` v2 commit batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalBatch {
    pub flags: u16,
    pub response_kind: u8,
    pub request_id: u64,
    pub tx_seq: u64,
    pub rows_affected: u64,
    pub ops: Vec<WalOp>,
}

/// Zero-copy `MDBC` v2 commit batch borrowing key/value slices from the raw frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalBatchRef<'a> {
    pub flags: u16,
    pub response_kind: u8,
    pub request_id: u64,
    pub tx_seq: u64,
    pub rows_affected: u64,
    pub ops: Vec<WalOpRef<'a>>,
}

/// Durable idempotency metadata extracted from an `MDBC` v2 header during replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupeEntry {
    pub request_id: u64,
    pub tx_seq: u64,
    pub rows_affected: u64,
    pub response_kind: u8,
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
    #[error("invalid response_kind {0}")]
    InvalidResponseKind(u8),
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
    if batch.response_kind > RESP_DDL {
        return Err(WalError::InvalidResponseKind(batch.response_kind));
    }
    if batch.ops.len() > MAX_OP_COUNT as usize {
        return Err(WalError::TooManyOps(batch.ops.len() as u32));
    }
    let wire_flags = (batch.flags & !RESP_KIND_MASK) | ((batch.response_kind as u16) << RESP_KIND_SHIFT);
    let mut out = Vec::with_capacity(HEADER_LEN + batch.ops.len() * 16 + CRC_LEN);
    out.extend_from_slice(&MDBC_MAGIC);
    out.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    out.extend_from_slice(&wire_flags.to_le_bytes());
    out.extend_from_slice(&batch.request_id.to_le_bytes());
    out.extend_from_slice(&batch.tx_seq.to_le_bytes());
    out.extend_from_slice(&batch.rows_affected.to_le_bytes());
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

/// Validate magic, version, caps, lengths, and CRC32 before allocating, then
/// return a zero-copy [`WalBatchRef`] borrowing key/value slices from `frame`.
pub fn decode_batch_ref(frame: &[u8]) -> Result<WalBatchRef<'_>, WalError> {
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
    let raw_flags = read_u16_le(payload, &mut pos)?;
    let response_kind = ((raw_flags & RESP_KIND_MASK) >> RESP_KIND_SHIFT) as u8;
    if response_kind > RESP_DDL {
        return Err(WalError::InvalidResponseKind(response_kind));
    }
    let flags = raw_flags & !RESP_KIND_MASK;
    let request_id = read_u64_le(payload, &mut pos)?;
    let tx_seq = read_u64_le(payload, &mut pos)?;
    let rows_affected = read_u64_le(payload, &mut pos)?;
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
                if pos
                    .checked_add(key_len as usize)
                    .is_none_or(|e| e > payload.len())
                {
                    return Err(WalError::Truncated);
                }
                pos += key_len as usize;
                let val_len = read_u32_le(payload, &mut pos)?;
                if val_len > MAX_VAL_LEN {
                    return Err(WalError::ValTooLarge(val_len));
                }
                if pos
                    .checked_add(val_len as usize)
                    .is_none_or(|e| e > payload.len())
                {
                    return Err(WalError::Truncated);
                }
                pos += val_len as usize;
            }
            OP_TAG_DELETE => {
                let key_len = read_u32_le(payload, &mut pos)?;
                if key_len > MAX_KEY_LEN {
                    return Err(WalError::KeyTooLarge(key_len));
                }
                if pos
                    .checked_add(key_len as usize)
                    .is_none_or(|e| e > payload.len())
                {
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

    // Pass 2: materialize borrowed op views (no key/value byte copies).
    pos = ops_start;
    let mut ops = Vec::with_capacity(op_count as usize);
    for _ in 0..op_count {
        let cf_id = read_u32_le(payload, &mut pos)?;
        let tag = payload[pos];
        pos += 1;
        match tag {
            OP_TAG_PUT => {
                let key_len = read_u32_le(payload, &mut pos)? as usize;
                let key = &payload[pos..pos + key_len];
                pos += key_len;
                let val_len = read_u32_le(payload, &mut pos)? as usize;
                let val = &payload[pos..pos + val_len];
                pos += val_len;
                ops.push(WalOpRef::Put { cf_id, key, val });
            }
            OP_TAG_DELETE => {
                let key_len = read_u32_le(payload, &mut pos)? as usize;
                let key = &payload[pos..pos + key_len];
                pos += key_len;
                ops.push(WalOpRef::Delete { cf_id, key });
            }
            OP_TAG_DROP_CF => {
                ops.push(WalOpRef::DropCf { cf_id });
            }
            _ => unreachable!("validated in pass 1"),
        }
    }

    Ok(WalBatchRef {
        flags,
        response_kind,
        request_id,
        tx_seq,
        rows_affected,
        ops,
    })
}

/// Validate and decode an `MDBC` v2 frame into an owned [`WalBatch`].
pub fn decode_batch(frame: &[u8]) -> Result<WalBatch, WalError> {
    let borrowed = decode_batch_ref(frame)?;
    let ops = borrowed
        .ops
        .into_iter()
        .map(|op| match op {
            WalOpRef::Put { cf_id, key, val } => WalOp::Put {
                cf_id,
                key: key.to_vec(),
                val: val.to_vec(),
            },
            WalOpRef::Delete { cf_id, key } => WalOp::Delete {
                cf_id,
                key: key.to_vec(),
            },
            WalOpRef::DropCf { cf_id } => WalOp::DropCf { cf_id },
        })
        .collect();
    Ok(WalBatch {
        flags: borrowed.flags,
        response_kind: borrowed.response_kind,
        request_id: borrowed.request_id,
        tx_seq: borrowed.tx_seq,
        rows_affected: borrowed.rows_affected,
        ops,
    })
}

/// Replay `MDBC` v2 frames into an [`LsmEngine`], skipping frames with
/// `tx_seq <= checkpoint_lsn`, and collect [`DedupeEntry`] records for all
/// replayed frames whose `request_id != 0`.
///
/// Uses zero-copy [`decode_batch_ref`] so key/value bytes are only materialized
/// once directly into the memtable.
///
/// When `tolerate_corrupt_tail` is true, a single corrupt or truncated final
/// frame is ignored (modeling crash recovery of an incomplete tail write).
pub fn replay_frames_into_lsm_with_dedupe(
    engine: &mut LsmEngine,
    frames: &[&[u8]],
    checkpoint_lsn: u64,
    tolerate_corrupt_tail: bool,
) -> Result<(ReplaySummary, Vec<DedupeEntry>), WalError> {
    let (summary, dedupe, _cf_bytes) = replay_frames_into_lsm_with_dedupe_and_bytes(
        engine,
        frames,
        checkpoint_lsn,
        tolerate_corrupt_tail,
    )?;
    Ok((summary, dedupe))
}

/// Same as [`replay_frames_into_lsm_with_dedupe`], also returning replayed
/// byte counts per `cf_id` (excluding checkpoint-skipped frames).
pub fn replay_frames_into_lsm_with_dedupe_and_bytes(
    engine: &mut LsmEngine,
    frames: &[&[u8]],
    checkpoint_lsn: u64,
    tolerate_corrupt_tail: bool,
) -> Result<(ReplaySummary, Vec<DedupeEntry>, BTreeMap<u32, usize>), WalError> {
    let mut summary = ReplaySummary {
        frames_replayed: 0,
        frames_skipped_checkpoint: 0,
        ops_applied: 0,
        last_tx_seq: checkpoint_lsn,
        truncated_tail_ignored: false,
    };
    let mut dedupe = Vec::new();
    let mut cf_bytes: BTreeMap<u32, usize> = BTreeMap::new();

    for (idx, frame) in frames.iter().enumerate() {
        let is_last = idx + 1 == frames.len();
        let batch = match decode_batch_ref(frame) {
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
                WalOpRef::Put { cf_id, key, val } => {
                    let entry = cf_bytes.entry(cf_id).or_insert(0);
                    *entry = entry.saturating_add(key.len()).saturating_add(val.len());
                    engine.put_cf(cf_id, key.to_vec(), val.to_vec(), batch.tx_seq);
                }
                WalOpRef::Delete { cf_id, key } => {
                    let entry = cf_bytes.entry(cf_id).or_insert(0);
                    *entry = entry.saturating_add(key.len());
                    engine.delete_cf(cf_id, key.to_vec(), batch.tx_seq);
                }
                WalOpRef::DropCf { cf_id } => {
                    cf_bytes.remove(&cf_id);
                    let _ = engine.drop_cf(cf_id);
                }
            }
            summary.ops_applied += 1;
        }
        if batch.request_id != 0 {
            dedupe.push(DedupeEntry {
                request_id: batch.request_id,
                tx_seq: batch.tx_seq,
                rows_affected: batch.rows_affected,
                response_kind: batch.response_kind,
            });
        }
        summary.frames_replayed += 1;
        if batch.tx_seq > summary.last_tx_seq {
            summary.last_tx_seq = batch.tx_seq;
        }
    }

    Ok((summary, dedupe, cf_bytes))
}

/// Replay `MDBC` v2 frames into an [`LsmEngine`], skipping frames with
/// `tx_seq <= checkpoint_lsn`.
pub fn replay_frames_into_lsm(
    engine: &mut LsmEngine,
    frames: &[&[u8]],
    checkpoint_lsn: u64,
    tolerate_corrupt_tail: bool,
) -> Result<ReplaySummary, WalError> {
    let (summary, _dedupe) =
        replay_frames_into_lsm_with_dedupe(engine, frames, checkpoint_lsn, tolerate_corrupt_tail)?;
    Ok(summary)
}
