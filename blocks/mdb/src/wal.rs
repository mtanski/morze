//! 4 KiB-aligned `MDBW` delta WAL framing and recovery decoding.

use crate::{FORMAT_VERSION, PAGE_SIZE};

/// Magic header for WAL frames.
pub const WAL_MAGIC: &[u8; 4] = b"MDBW";

/// Fixed WAL frame header size in bytes.
pub const WAL_HEADER_LEN: usize = 24;

const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;

/// A single delta mutation recorded in the WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// Returns `n` rounded up to a multiple of `PAGE_SIZE`.
#[inline]
pub const fn align_up_page(n: usize) -> usize {
    (n + PAGE_SIZE - 1) & !(PAGE_SIZE - 1)
}

/// Encodes a batch of delta operations into a 4 KiB-aligned `MDBW` frame.
///
/// Header (24 bytes, little-endian):
/// - `[0..4]`   magic `b"MDBW"`
/// - `[4..8]`   version (`u32`, = 1)
/// - `[8..16]`  `seq` (`u64`)
/// - `[16..20]` `payload_len` (`u32`)
/// - `[20..24]` `crc32` (`u32`, CRC32 over `[0..20]` + payload)
///
/// Payload:
/// - `op_count: u32`
/// - `op_count` ops:
///   - `Put`: `1u8`, `key_len: u16`, `key`, `val_len: u32`, `val`
///   - `Delete`: `2u8`, `key_len: u16`, `key`
pub fn encode_batch(seq: u64, ops: &[WalOp]) -> Vec<u8> {
    let mut payload_len = 4usize; // op_count
    for op in ops {
        match op {
            WalOp::Put(k, v) => payload_len += 1 + 2 + k.len() + 4 + v.len(),
            WalOp::Delete(k) => payload_len += 1 + 2 + k.len(),
        }
    }

    let total_len = align_up_page(WAL_HEADER_LEN + payload_len);
    let mut buf = vec![0u8; total_len];

    buf[0..4].copy_from_slice(WAL_MAGIC);
    buf[4..8].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    buf[8..16].copy_from_slice(&seq.to_le_bytes());
    buf[16..20].copy_from_slice(&(payload_len as u32).to_le_bytes());

    let mut pos = WAL_HEADER_LEN;
    buf[pos..pos + 4].copy_from_slice(&(ops.len() as u32).to_le_bytes());
    pos += 4;

    for op in ops {
        match op {
            WalOp::Put(k, v) => {
                buf[pos] = OP_PUT;
                pos += 1;
                buf[pos..pos + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
                pos += 2;
                buf[pos..pos + k.len()].copy_from_slice(k);
                pos += k.len();
                buf[pos..pos + 4].copy_from_slice(&(v.len() as u32).to_le_bytes());
                pos += 4;
                buf[pos..pos + v.len()].copy_from_slice(v);
                pos += v.len();
            }
            WalOp::Delete(k) => {
                buf[pos] = OP_DELETE;
                pos += 1;
                buf[pos..pos + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
                pos += 2;
                buf[pos..pos + k.len()].copy_from_slice(k);
                pos += k.len();
            }
        }
    }
    debug_assert_eq!(pos, WAL_HEADER_LEN + payload_len);

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&buf[0..20]);
    hasher.update(&buf[WAL_HEADER_LEN..total_len]);
    let crc = hasher.finalize();
    buf[20..24].copy_from_slice(&crc.to_le_bytes());

    buf
}

/// Decodes a single `MDBW` frame from the start of `buf`.
///
/// Returns `Some((seq, ops, aligned_frame_len))` if valid, or `None` if
/// truncated, corrupted, or not a valid frame.
pub fn decode_frame(buf: &[u8]) -> Option<(u64, Vec<WalOp>, usize)> {
    if buf.len() < WAL_HEADER_LEN {
        return None;
    }
    if &buf[0..4] != WAL_MAGIC {
        return None;
    }
    let version = u32::from_le_bytes(buf[4..8].try_into().ok()?);
    if version != FORMAT_VERSION {
        return None;
    }
    let seq = u64::from_le_bytes(buf[8..16].try_into().ok()?);
    let payload_len = u32::from_le_bytes(buf[16..20].try_into().ok()?) as usize;
    let stored_crc = u32::from_le_bytes(buf[20..24].try_into().ok()?);

    if payload_len < 4 {
        return None;
    }
    let payload_end = WAL_HEADER_LEN.checked_add(payload_len)?;
    let frame_len = align_up_page(payload_end);
    if buf.len() < frame_len {
        return None;
    }

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&buf[0..20]);
    hasher.update(&buf[WAL_HEADER_LEN..frame_len]);
    if hasher.finalize() != stored_crc {
        return None;
    }

    let payload = &buf[WAL_HEADER_LEN..payload_end];
    let op_count = u32::from_le_bytes(payload[0..4].try_into().ok()?) as usize;
    let mut pos = 4usize;
    let mut ops = Vec::with_capacity(op_count.min(1024));

    for _ in 0..op_count {
        if pos >= payload.len() {
            return None;
        }
        let tag = payload[pos];
        pos += 1;
        match tag {
            OP_PUT => {
                if pos + 2 > payload.len() {
                    return None;
                }
                let klen = u16::from_le_bytes(payload[pos..pos + 2].try_into().ok()?) as usize;
                pos += 2;
                if pos + klen + 4 > payload.len() {
                    return None;
                }
                let key = payload[pos..pos + klen].to_vec();
                pos += klen;
                let vlen = u32::from_le_bytes(payload[pos..pos + 4].try_into().ok()?) as usize;
                pos += 4;
                if pos + vlen > payload.len() {
                    return None;
                }
                let val = payload[pos..pos + vlen].to_vec();
                pos += vlen;
                ops.push(WalOp::Put(key, val));
            }
            OP_DELETE => {
                if pos + 2 > payload.len() {
                    return None;
                }
                let klen = u16::from_le_bytes(payload[pos..pos + 2].try_into().ok()?) as usize;
                pos += 2;
                if pos + klen > payload.len() {
                    return None;
                }
                let key = payload[pos..pos + klen].to_vec();
                pos += klen;
                ops.push(WalOp::Delete(key));
            }
            _ => return None,
        }
    }

    if pos != payload.len() {
        return None;
    }

    Some((seq, ops, frame_len))
}

/// Scans `wal_bytes` starting from `start_off` and returns all contiguous valid
/// frames with `seq > checkpoint_seq`, plus the resulting `(last_seq, tail_off)`.
///
/// Stops immediately on the first invalid/torn frame or non-monotonic `seq`.
/// Handles a single wrap around to offset `0` when reaching the end of the ring.
pub fn scan_wal(
    wal_bytes: &[u8],
    start_off: usize,
    checkpoint_seq: u64,
) -> (Vec<(u64, Vec<WalOp>)>, u64, u32) {
    let wal_len = wal_bytes.len();
    let mut last_seq = checkpoint_seq;
    let mut frames = Vec::new();

    if wal_len < PAGE_SIZE || !start_off.is_multiple_of(PAGE_SIZE) || start_off > wal_len {
        return (frames, last_seq, start_off.min(wal_len) as u32);
    }

    let mut pos = start_off;
    let mut wrapped = false;
    let mut skipped_ckpt_frame = false;

    loop {
        if pos >= wal_len {
            if wrapped {
                break;
            }
            wrapped = true;
            pos = 0;
        }

        let expected_seq = last_seq.saturating_add(1);
        match decode_frame(&wal_bytes[pos..]) {
            Some((seq, ops, frame_len)) if seq == expected_seq => {
                last_seq = seq;
                frames.push((seq, ops));
                pos += frame_len;
                if pos == wal_len && !wrapped {
                    wrapped = true;
                    pos = 0;
                }
            }
            Some((seq, _, frame_len))
                if !skipped_ckpt_frame
                    && frames.is_empty()
                    && seq == checkpoint_seq
                    && checkpoint_seq > 0 =>
            {
                // Belt-and-braces repair for an already-poisoned image whose
                // start_off still points at the checkpointed frame.
                skipped_ckpt_frame = true;
                pos += frame_len;
                if pos == wal_len && !wrapped {
                    wrapped = true;
                    pos = 0;
                }
            }
            _ => {
                // If we haven't wrapped yet, check whether the writer wrapped around to 0
                // because the next frame did not fit in the remaining tail bytes.
                // This handles both zeroed tails and reused rings with stale tail frames.
                if !wrapped && pos > 0 {
                    if let Some((seq, _, _)) = decode_frame(wal_bytes) {
                        if seq == expected_seq {
                            wrapped = true;
                            pos = 0;
                            continue;
                        }
                    }
                }
                // Torn tail, sequence gap, stale frame, or unwritten space: stop immediately.
                break;
            }
        }
    }

    (frames, last_seq, pos as u32)
}
