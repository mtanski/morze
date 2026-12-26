//! `MDBC` commit-batch framing (v2) and zero-copy recovery replay into `morze-lsm`.
//!
//! Frame header (44 bytes, little-endian):
//! - `magic`: `[u8; 4]` = `b"MDBC"`
//! - `version`: `u16` = `2`
//! - `wire_flags`: `u16` (low byte: user `FLAG_*` bits; high byte: `response_kind`
//!   in `0..=RESP_DDL`)
//! - `client_instance_id`: `u64`
//! - `request_id`: `u64`
//! - `tx_seq`: `u64`
//! - `rows_affected`: `u64`
//! - `op_count`: `u32`
//!
//! Followed by `op_count` encoded operations and a trailing little-endian CRC32
//! over all preceding bytes.

use std::collections::BTreeMap;

use crc32fast::Hasher;
use morze_lsm::LsmEngine;
use thiserror::Error;

pub const MDBC_MAGIC: [u8; 4] = *b"MDBC";
pub const MDBC_VERSION: u16 = 2;

/// Commit batch contains replicated outbox rows.
pub const FLAG_HAS_OUTBOX_ROWS: u16 = 1 << 0;
/// Commit batch acts as a DDL ordering barrier.
pub const FLAG_DDL_BARRIER: u16 = 1 << 1;

/// `response_kind` for a single `Exec` RPC commit (stored in high byte of `wire_flags`).
pub const RESP_EXEC: u8 = 0;
/// `response_kind` for an `ExecBatch` RPC commit.
pub const RESP_EXEC_BATCH: u8 = 1;
/// `response_kind` for a `TxCommit` RPC commit.
pub const RESP_TX_COMMIT: u8 = 2;
/// `response_kind` for a `Ddl` RPC commit.
pub const RESP_DDL: u8 = 3;

const RESP_KIND_SHIFT: u16 = 8;
const RESP_KIND_MASK: u16 = 0xFF00;

pub const MAX_OP_COUNT: u32 = 1_000_000;
pub const MAX_KEY_LEN: u32 = 64 * 1024;
pub const MAX_VAL_LEN: u32 = 16 * 1024 * 1024;
pub const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;

const OP_TAG_PUT: u8 = 1;
const OP_TAG_DELETE: u8 = 2;
const OP_TAG_DROP_CF: u8 = 3;
const OP_TAG_CLEAR_PREFIX: u8 = 4;

// magic(4) + version(2) + flags(2) + client_instance_id(8) + request_id(8) + tx_seq(8) + rows_affected(8) + op_count(4)
const HEADER_LEN: usize = 4 + 2 + 2 + 8 + 8 + 8 + 8 + 4;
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
    ClearPrefix {
        cf_id: u32,
        prefix: Vec<u8>,
    },
}

/// Zero-copy WAL operation borrowing slices directly from an `MDBC` frame or overlay.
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
    ClearPrefix {
        cf_id: u32,
        prefix: &'a [u8],
    },
}

/// Owned `MDBC` v2 commit batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalBatch {
    /// Low-byte user flags (`FLAG_*`).
    pub flags: u16,
    /// Response classification (`RESP_EXEC..=RESP_DDL`) encoded in the high byte of `wire_flags`.
    pub response_kind: u8,
    pub client_instance_id: u64,
    pub request_id: u64,
    pub tx_seq: u64,
    pub rows_affected: u64,
    pub ops: Vec<WalOp>,
}

/// Zero-copy `MDBC` v2 commit batch borrowing key/value slices from the raw frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalBatchRef<'a> {
    /// Low-byte user flags (`FLAG_*`).
    pub flags: u16,
    /// Response classification (`RESP_EXEC..=RESP_DDL`) decoded from the high byte of `wire_flags`.
    pub response_kind: u8,
    pub client_instance_id: u64,
    pub request_id: u64,
    pub tx_seq: u64,
    pub rows_affected: u64,
    pub ops: Vec<WalOpRef<'a>>,
}

/// Durable idempotency metadata extracted from an `MDBC` v2 header during replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupeEntry {
    pub client_instance_id: u64,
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
    #[error("batch size {0} exceeds maximum {MAX_BATCH_BYTES}")]
    BatchTooLarge(usize),
    #[error("failed to allocate {0} bytes for WAL frame")]
    AllocFailed(usize),
    #[error("CRC32 mismatch: expected 0x{expected:08x}, got 0x{actual:08x}")]
    CrcMismatch { expected: u32, actual: u32 },
    #[error("trailing bytes after frame CRC ({0} extra bytes)")]
    TrailingBytes(usize),
}

/// Encode borrowed WAL operations directly into an `MDBC` v2 frame without
/// cloning keys or values.
pub fn encode_batch_borrowed<'a>(
    flags: u16,
    response_kind: u8,
    client_instance_id: u64,
    request_id: u64,
    tx_seq: u64,
    rows_affected: u64,
    ops: &[WalOpRef<'a>],
) -> Result<Vec<u8>, WalError> {
    if response_kind > RESP_DDL {
        return Err(WalError::InvalidResponseKind(response_kind));
    }
    if ops.len() > MAX_OP_COUNT as usize {
        return Err(WalError::TooManyOps(ops.len() as u32));
    }
    let wire_flags = (flags & !RESP_KIND_MASK) | ((response_kind as u16) << RESP_KIND_SHIFT);
    let mut est = HEADER_LEN + CRC_LEN;
    for op in ops {
        let op_bytes = match *op {
            WalOpRef::Put { key, val, .. } => {
                if key.len() > MAX_KEY_LEN as usize {
                    return Err(WalError::KeyTooLarge(key.len() as u32));
                }
                if val.len() > MAX_VAL_LEN as usize {
                    return Err(WalError::ValTooLarge(val.len() as u32));
                }
                13usize
                    .checked_add(key.len())
                    .and_then(|n| n.checked_add(val.len()))
                    .ok_or(WalError::BatchTooLarge(usize::MAX))?
            }
            WalOpRef::Delete { key, .. } => {
                if key.len() > MAX_KEY_LEN as usize {
                    return Err(WalError::KeyTooLarge(key.len() as u32));
                }
                9usize
                    .checked_add(key.len())
                    .ok_or(WalError::BatchTooLarge(usize::MAX))?
            }
            WalOpRef::DropCf { .. } => 5,
            WalOpRef::ClearPrefix { prefix, .. } => {
                if prefix.len() > MAX_KEY_LEN as usize {
                    return Err(WalError::KeyTooLarge(prefix.len() as u32));
                }
                9usize
                    .checked_add(prefix.len())
                    .ok_or(WalError::BatchTooLarge(usize::MAX))?
            }
        };
        est = est
            .checked_add(op_bytes)
            .ok_or(WalError::BatchTooLarge(usize::MAX))?;
        if est > MAX_BATCH_BYTES {
            return Err(WalError::BatchTooLarge(est));
        }
    }
    let mut out = Vec::new();
    out.try_reserve_exact(est)
        .map_err(|_| WalError::AllocFailed(est))?;
    out.extend_from_slice(&MDBC_MAGIC);
    out.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    out.extend_from_slice(&wire_flags.to_le_bytes());
    out.extend_from_slice(&client_instance_id.to_le_bytes());
    out.extend_from_slice(&request_id.to_le_bytes());
    out.extend_from_slice(&tx_seq.to_le_bytes());
    out.extend_from_slice(&rows_affected.to_le_bytes());
    out.extend_from_slice(&(ops.len() as u32).to_le_bytes());

    for op in ops {
        match *op {
            WalOpRef::Put { cf_id, key, val } => {
                out.extend_from_slice(&cf_id.to_le_bytes());
                out.push(OP_TAG_PUT);
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
                out.extend_from_slice(&(val.len() as u32).to_le_bytes());
                out.extend_from_slice(val);
            }
            WalOpRef::Delete { cf_id, key } => {
                out.extend_from_slice(&cf_id.to_le_bytes());
                out.push(OP_TAG_DELETE);
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
            }
            WalOpRef::DropCf { cf_id } => {
                out.extend_from_slice(&cf_id.to_le_bytes());
                out.push(OP_TAG_DROP_CF);
            }
            WalOpRef::ClearPrefix { cf_id, prefix } => {
                out.extend_from_slice(&cf_id.to_le_bytes());
                out.push(OP_TAG_CLEAR_PREFIX);
                out.extend_from_slice(&(prefix.len() as u32).to_le_bytes());
                out.extend_from_slice(prefix);
            }
        }
    }

    let mut hasher = Hasher::new();
    hasher.update(&out);
    let crc = hasher.finalize();
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Encode an owned [`WalBatch`] into an `MDBC` v2 frame.
pub fn encode_batch(batch: &WalBatch) -> Result<Vec<u8>, WalError> {
    let mut refs = Vec::with_capacity(batch.ops.len());
    for op in &batch.ops {
        refs.push(match op {
            WalOp::Put { cf_id, key, val } => WalOpRef::Put {
                cf_id: *cf_id,
                key: key.as_slice(),
                val: val.as_slice(),
            },
            WalOp::Delete { cf_id, key } => WalOpRef::Delete {
                cf_id: *cf_id,
                key: key.as_slice(),
            },
            WalOp::DropCf { cf_id } => WalOpRef::DropCf { cf_id: *cf_id },
            WalOp::ClearPrefix { cf_id, prefix } => WalOpRef::ClearPrefix {
                cf_id: *cf_id,
                prefix: prefix.as_slice(),
            },
        });
    }
    encode_batch_borrowed(
        batch.flags,
        batch.response_kind,
        batch.client_instance_id,
        batch.request_id,
        batch.tx_seq,
        batch.rows_affected,
        &refs,
    )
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
    let client_instance_id = read_u64_le(payload, &mut pos)?;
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
                let klen = read_u32_le(payload, &mut pos)?;
                if klen > MAX_KEY_LEN {
                    return Err(WalError::KeyTooLarge(klen));
                }
                pos = pos.checked_add(klen as usize).ok_or(WalError::Truncated)?;
                if pos > payload.len() {
                    return Err(WalError::Truncated);
                }
                let vlen = read_u32_le(payload, &mut pos)?;
                if vlen > MAX_VAL_LEN {
                    return Err(WalError::ValTooLarge(vlen));
                }
                pos = pos.checked_add(vlen as usize).ok_or(WalError::Truncated)?;
                if pos > payload.len() {
                    return Err(WalError::Truncated);
                }
            }
            OP_TAG_DELETE | OP_TAG_CLEAR_PREFIX => {
                let klen = read_u32_le(payload, &mut pos)?;
                if klen > MAX_KEY_LEN {
                    return Err(WalError::KeyTooLarge(klen));
                }
                pos = pos.checked_add(klen as usize).ok_or(WalError::Truncated)?;
                if pos > payload.len() {
                    return Err(WalError::Truncated);
                }
            }
            OP_TAG_DROP_CF => {}
            other => return Err(WalError::InvalidOpTag(other)),
        }
    }
    if pos != payload.len() {
        return Err(WalError::TrailingBytes(payload.len() - pos));
    }

    // Pass 2: materialize borrowed slice descriptors after full validation.
    let mut ops = Vec::with_capacity(op_count as usize);
    pos = ops_start;
    for _ in 0..op_count {
        let cf_id = read_u32_le(payload, &mut pos)?;
        let tag = payload[pos];
        pos += 1;
        match tag {
            OP_TAG_PUT => {
                let klen = read_u32_le(payload, &mut pos)? as usize;
                let key = &payload[pos..pos + klen];
                pos += klen;
                let vlen = read_u32_le(payload, &mut pos)? as usize;
                let val = &payload[pos..pos + vlen];
                pos += vlen;
                ops.push(WalOpRef::Put { cf_id, key, val });
            }
            OP_TAG_DELETE => {
                let klen = read_u32_le(payload, &mut pos)? as usize;
                let key = &payload[pos..pos + klen];
                pos += klen;
                ops.push(WalOpRef::Delete { cf_id, key });
            }
            OP_TAG_CLEAR_PREFIX => {
                let plen = read_u32_le(payload, &mut pos)? as usize;
                let prefix = &payload[pos..pos + plen];
                pos += plen;
                ops.push(WalOpRef::ClearPrefix { cf_id, prefix });
            }
            OP_TAG_DROP_CF => ops.push(WalOpRef::DropCf { cf_id }),
            _ => unreachable!("validated in pass 1"),
        }
    }

    Ok(WalBatchRef {
        flags,
        response_kind,
        client_instance_id,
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
            WalOpRef::ClearPrefix { cf_id, prefix } => WalOp::ClearPrefix {
                cf_id,
                prefix: prefix.to_vec(),
            },
        })
        .collect();
    Ok(WalBatch {
        flags: borrowed.flags,
        response_kind: borrowed.response_kind,
        client_instance_id: borrowed.client_instance_id,
        request_id: borrowed.request_id,
        tx_seq: borrowed.tx_seq,
        rows_affected: borrowed.rows_affected,
        ops,
    })
}

/// Replay `MDBC` v2 frames into an [`LsmEngine`], skipping frames with
/// `tx_seq <= checkpoint_lsn`, and collect [`DedupeEntry`] records for all
/// replayed frames whose `request_id != 0`.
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
    let (summary, dedupe, cf_bytes, _cleared) = replay_frames_into_lsm_full(
        engine,
        frames,
        checkpoint_lsn,
        tolerate_corrupt_tail,
    )?;
    Ok((summary, dedupe, cf_bytes))
}

/// Replay `MDBC` v2 frames into `engine`, also returning any `ClearPrefix`
/// mask state (`cf_id -> prefix -> post_clear_live_keys`) for shared CFs.
pub fn replay_frames_into_lsm_full(
    engine: &mut LsmEngine,
    frames: &[&[u8]],
    checkpoint_lsn: u64,
    tolerate_corrupt_tail: bool,
) -> Result<
    (
        ReplaySummary,
        Vec<DedupeEntry>,
        BTreeMap<u32, usize>,
        BTreeMap<u32, BTreeMap<Vec<u8>, std::collections::BTreeSet<Vec<u8>>>>,
    ),
    WalError,
> {
    let mut cf_bytes = BTreeMap::new();
    let mut cleared = BTreeMap::new();
    let (summary, dedupe) = replay_frames_into_lsm_state(
        engine,
        frames,
        checkpoint_lsn,
        tolerate_corrupt_tail,
        &mut cf_bytes,
        &mut cleared,
    )?;
    Ok((summary, dedupe, cf_bytes, cleared))
}

/// Replay `MDBC` v2 frames incrementally into `engine`, mutating existing
/// per-CF memtable byte counters and `ClearPrefix` mask state in place so
/// `ClearPrefix` -> `Put`/`Delete` and `DropCf` stay coherent across calls.
pub fn replay_frames_into_lsm_state(
    engine: &mut LsmEngine,
    frames: &[&[u8]],
    checkpoint_lsn: u64,
    tolerate_corrupt_tail: bool,
    cf_bytes: &mut BTreeMap<u32, usize>,
    cleared: &mut BTreeMap<u32, BTreeMap<Vec<u8>, std::collections::BTreeSet<Vec<u8>>>>,
) -> Result<(ReplaySummary, Vec<DedupeEntry>), WalError> {
    let mut summary = ReplaySummary {
        frames_replayed: 0,
        frames_skipped_checkpoint: 0,
        ops_applied: 0,
        last_tx_seq: checkpoint_lsn,
        truncated_tail_ignored: false,
    };
    let mut dedupe = Vec::new();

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
                    if let Some(cf_cleared) = cleared.get_mut(&cf_id) {
                        for (prefix, live) in cf_cleared.iter_mut() {
                            if key.starts_with(prefix.as_slice()) {
                                live.insert(key.to_vec());
                            }
                        }
                    }
                    engine.put_cf(cf_id, key.to_vec(), val.to_vec(), batch.tx_seq);
                }
                WalOpRef::Delete { cf_id, key } => {
                    let entry = cf_bytes.entry(cf_id).or_insert(0);
                    *entry = entry.saturating_add(key.len());
                    if let Some(cf_cleared) = cleared.get_mut(&cf_id) {
                        for (prefix, live) in cf_cleared.iter_mut() {
                            if key.starts_with(prefix.as_slice()) {
                                live.remove(key);
                            }
                        }
                    }
                    engine.delete_cf(cf_id, key.to_vec(), batch.tx_seq);
                }
                WalOpRef::DropCf { cf_id } => {
                    cf_bytes.remove(&cf_id);
                    cleared.remove(&cf_id);
                    let _ = engine.drop_cf(cf_id);
                }
                WalOpRef::ClearPrefix { cf_id, prefix } => {
                    cleared
                        .entry(cf_id)
                        .or_default()
                        .insert(prefix.to_vec(), std::collections::BTreeSet::new());
                }
            }
            summary.ops_applied += 1;
        }
        if batch.request_id != 0 {
            dedupe.push(DedupeEntry {
                client_instance_id: batch.client_instance_id,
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

    Ok((summary, dedupe))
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
