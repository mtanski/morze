//! Compact framed metadata WAL (`wal`) for non-blocking per-shard durability.
//!
//! Each WAL batch is 4 KiB-aligned and framed with:
//! - magic: `[u8; 4]` = `b"MZWL"`
//! - version: `u8` = `1`
//! - flags: `u8` = `0`
//! - record_count: `u16`
//! - seq: `u64` (strictly monotonic per shard)
//! - payload_len: `u32` (bytes after the 24-byte header)
//! - crc32: `u32` (CRC32C/fast of header[0..20] + payload)
//!
//! Records inside a batch:
//! - `Put` (tag 1): `pool_id: u32, chunk_id: u128, len: u64, sealed: u8, crc: u32,
//!   ext_count: u16, [offset_blocks: u64, len_blocks: u32] * ext_count`
//! - `Delete` (tag 2): `pool_id: u32, chunk_id: u128`
//! - `ZoneOwner` (tag 3): `unit_id: u32, owner_shard: u16, kind: u8, sealed: u8`
//!
//! On crash recovery, replay scans 4 KiB-aligned batches sequentially and
//! stops cleanly at the first bad magic, version, length, or CRC32 (torn tail).

use std::io;

use crate::device::ALIGN;
use crate::extent_alloc::{Extent, ExtentList, ZoneKind};

pub const WAL_MAGIC: [u8; 4] = *b"MZWL";
pub const WAL_VERSION: u8 = 1;
pub const WAL_HDR_LEN: usize = 24;

const TAG_PUT: u8 = 1;
const TAG_DELETE: u8 = 2;
const TAG_ZONE_OWNER: u8 = 3;

/// One metadata mutation recorded in a per-shard WAL batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WalRecord {
    Put {
        pool_id: u32,
        chunk_id: u128,
        len: u64,
        sealed: bool,
        crc: u32,
        extents: ExtentList,
    },
    Delete {
        pool_id: u32,
        chunk_id: u128,
    },
    ZoneOwner {
        unit_id: u32,
        owner_shard: u16,
        kind: ZoneKind,
        sealed: bool,
    },
}

impl WalRecord {
    pub fn try_encode_into(&self, out: &mut Vec<u8>) -> io::Result<()> {
        match self {
            Self::Put {
                pool_id,
                chunk_id,
                len,
                sealed,
                crc,
                extents,
            } => {
                let slice = extents.as_slice();
                if slice.len() > u16::MAX as usize {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("WAL Put extent count {} exceeds u16::MAX", slice.len()),
                    ));
                }
                let count = slice.len() as u16;
                out.push(TAG_PUT);
                out.extend_from_slice(&pool_id.to_le_bytes());
                out.extend_from_slice(&chunk_id.to_le_bytes());
                out.extend_from_slice(&len.to_le_bytes());
                out.push(*sealed as u8);
                out.extend_from_slice(&crc.to_le_bytes());
                out.extend_from_slice(&count.to_le_bytes());
                for ext in slice {
                    out.extend_from_slice(&ext.offset_blocks.to_le_bytes());
                    out.extend_from_slice(&ext.len_blocks.to_le_bytes());
                }
            }
            Self::Delete { pool_id, chunk_id } => {
                out.push(TAG_DELETE);
                out.extend_from_slice(&pool_id.to_le_bytes());
                out.extend_from_slice(&chunk_id.to_le_bytes());
            }
            Self::ZoneOwner {
                unit_id,
                owner_shard,
                kind,
                sealed,
            } => {
                out.push(TAG_ZONE_OWNER);
                out.extend_from_slice(&unit_id.to_le_bytes());
                out.extend_from_slice(&owner_shard.to_le_bytes());
                out.push(match kind {
                    ZoneKind::Packed => 0,
                    ZoneKind::FreeExtent => 1,
                });
                out.push(*sealed as u8);
            }
        }
        Ok(())
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        self.try_encode_into(out)
            .expect("WAL record exceeds encoding limits");
    }

    pub fn decode_from(buf: &[u8], pos: &mut usize) -> Option<Self> {
        let tag = *buf.get(*pos)?;
        *pos += 1;
        match tag {
            TAG_PUT => {
                let pool_id = read_u32(buf, pos)?;
                let chunk_id = read_u128(buf, pos)?;
                let len = read_u64(buf, pos)?;
                let sealed = *buf.get(*pos)? != 0;
                *pos += 1;
                let crc = read_u32(buf, pos)?;
                let count = read_u16(buf, pos)? as usize;
                let mut extents = ExtentList::Empty;
                for _ in 0..count {
                    let offset_blocks = read_u64(buf, pos)?;
                    let len_blocks = read_u32(buf, pos)?;
                    extents.push(Extent::new(offset_blocks, len_blocks));
                }
                Some(Self::Put {
                    pool_id,
                    chunk_id,
                    len,
                    sealed,
                    crc,
                    extents,
                })
            }
            TAG_DELETE => {
                let pool_id = read_u32(buf, pos)?;
                let chunk_id = read_u128(buf, pos)?;
                Some(Self::Delete { pool_id, chunk_id })
            }
            TAG_ZONE_OWNER => {
                let unit_id = read_u32(buf, pos)?;
                let owner_shard = read_u16(buf, pos)?;
                let kind_b = *buf.get(*pos)?;
                *pos += 1;
                let kind = match kind_b {
                    0 => ZoneKind::Packed,
                    1 => ZoneKind::FreeExtent,
                    _ => return None,
                };
                let sealed = *buf.get(*pos)? != 0;
                *pos += 1;
                Some(Self::ZoneOwner {
                    unit_id,
                    owner_shard,
                    kind,
                    sealed,
                })
            }
            _ => None,
        }
    }
}

#[inline]
fn read_u16(buf: &[u8], pos: &mut usize) -> Option<u16> {
    let s = buf.get(*pos..*pos + 2)?;
    *pos += 2;
    Some(u16::from_le_bytes([s[0], s[1]]))
}

#[inline]
fn read_u32(buf: &[u8], pos: &mut usize) -> Option<u32> {
    let s = buf.get(*pos..*pos + 4)?;
    *pos += 4;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_u64(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let s = buf.get(*pos..*pos + 8)?;
    *pos += 8;
    Some(u64::from_le_bytes(s.try_into().ok()?))
}

#[inline]
fn read_u128(buf: &[u8], pos: &mut usize) -> Option<u128> {
    let s = buf.get(*pos..*pos + 16)?;
    *pos += 16;
    Some(u128::from_le_bytes(s.try_into().ok()?))
}

/// Encode a batch of `WalRecord`s into a 4 KiB-aligned frame appended to `out`,
/// rejecting batches that exceed `u16::MAX` records, `u16::MAX` extents per record,
/// or `u32::MAX` payload bytes.
pub fn try_encode_wal_batch(seq: u64, records: &[WalRecord], out: &mut Vec<u8>) -> io::Result<usize> {
    if records.len() > u16::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("WAL batch record count {} exceeds u16::MAX", records.len()),
        ));
    }
    let start = out.len();
    out.resize(start + WAL_HDR_LEN, 0);
    for rec in records {
        if let Err(e) = rec.try_encode_into(out) {
            out.truncate(start);
            return Err(e);
        }
    }
    let payload_len_usize = out.len() - start - WAL_HDR_LEN;
    let payload_len = match u32::try_from(payload_len_usize) {
        Ok(n) => n,
        Err(_) => {
            out.truncate(start);
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("WAL batch payload length {payload_len_usize} exceeds u32::MAX"),
            ));
        }
    };
    let count = records.len() as u16;

    out[start..start + 4].copy_from_slice(&WAL_MAGIC);
    out[start + 4] = WAL_VERSION;
    out[start + 5] = 0;
    out[start + 6..start + 8].copy_from_slice(&count.to_le_bytes());
    out[start + 8..start + 16].copy_from_slice(&seq.to_le_bytes());
    out[start + 16..start + 20].copy_from_slice(&payload_len.to_le_bytes());

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&out[start..start + 20]);
    hasher.update(&out[start + WAL_HDR_LEN..start + WAL_HDR_LEN + payload_len as usize]);
    let crc = hasher.finalize();
    out[start + 20..start + 24].copy_from_slice(&crc.to_le_bytes());

    let raw_len = WAL_HDR_LEN + payload_len as usize;
    let aligned = raw_len.div_ceil(ALIGN as usize) * ALIGN as usize;
    out.resize(start + aligned, 0);
    Ok(aligned)
}

/// Encode a batch of `WalRecord`s into a 4 KiB-aligned frame appended to `out`.
pub fn encode_wal_batch(seq: u64, records: &[WalRecord], out: &mut Vec<u8>) -> usize {
    try_encode_wal_batch(seq, records, out).expect("WAL batch exceeds encoding limits")
}

/// Decode one 4 KiB-aligned WAL batch from `buf`.
/// Returns `Some((seq, records, aligned_len))` on a valid batch,
/// `None` at clean EOF or torn tail.
pub fn decode_wal_batch(buf: &[u8]) -> Option<(u64, Vec<WalRecord>, usize)> {
    if buf.len() < WAL_HDR_LEN {
        return None;
    }
    if buf[0..4] != WAL_MAGIC || buf[4] != WAL_VERSION || buf[5] != 0 {
        return None;
    }
    let count = u16::from_le_bytes([buf[6], buf[7]]) as usize;
    let seq = u64::from_le_bytes(buf[8..16].try_into().ok()?);
    let payload_len = u32::from_le_bytes(buf[16..20].try_into().ok()?) as usize;
    let expected_crc = u32::from_le_bytes(buf[20..24].try_into().ok()?);

    let raw_len = WAL_HDR_LEN.checked_add(payload_len)?;
    let aligned = raw_len.div_ceil(ALIGN as usize) * ALIGN as usize;
    if buf.len() < aligned {
        return None;
    }
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&buf[0..20]);
    hasher.update(&buf[WAL_HDR_LEN..raw_len]);
    if hasher.finalize() != expected_crc {
        return None;
    }

    let payload = &buf[WAL_HDR_LEN..raw_len];
    let mut pos = 0usize;
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        records.push(WalRecord::decode_from(payload, &mut pos)?);
    }
    if pos != payload.len() {
        return None;
    }
    Some((seq, records, aligned))
}

/// Replay all valid sequential batches strictly after `min_seq` from `buf`.
/// Stops cleanly at the first invalid/torn or non-increasing batch.
pub fn replay_wal_region(buf: &[u8], min_seq: u64) -> io::Result<(u64, Vec<WalRecord>, usize)> {
    let mut off = 0usize;
    let mut last_seq = min_seq;
    let mut out = Vec::new();
    while off < buf.len() {
        let Some((seq, recs, aligned)) = decode_wal_batch(&buf[off..]) else {
            break;
        };
        if seq <= last_seq {
            break;
        }
        last_seq = seq;
        out.extend(recs);
        off += aligned;
    }
    Ok((last_seq, out, off))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_round_trip_and_torn_tail() {
        let mut ext = ExtentList::Empty;
        ext.push(Extent::new(10, 16));
        let recs1 = vec![
            WalRecord::ZoneOwner {
                unit_id: 0,
                owner_shard: 2,
                kind: ZoneKind::Packed,
                sealed: false,
            },
            WalRecord::Put {
                pool_id: 1,
                chunk_id: 0xdead_beef,
                len: 65536,
                sealed: true,
                crc: 0x1234_5678,
                extents: ext,
            },
        ];
        let recs2 = vec![WalRecord::Delete {
            pool_id: 1,
            chunk_id: 0xdead_beef,
        }];

        let mut buf = Vec::new();
        let n1 = encode_wal_batch(1, &recs1, &mut buf);
        assert_eq!(n1 % ALIGN as usize, 0);
        let n2 = encode_wal_batch(2, &recs2, &mut buf);
        assert_eq!(buf.len(), n1 + n2);

        // Corrupt last byte of batch 2 to simulate torn write.
        let mut torn = buf.clone();
        torn[n1 + 25] ^= 0xff;

        let (last_seq, replayed, used) = replay_wal_region(&torn, 0).unwrap();
        assert_eq!(last_seq, 1);
        assert_eq!(used, n1);
        assert_eq!(replayed, recs1);

        // Full clean replay recovers both batches.
        let (last_seq, replayed, used) = replay_wal_region(&buf, 0).unwrap();
        assert_eq!(last_seq, 2);
        assert_eq!(used, n1 + n2);
        assert_eq!(replayed.len(), 3);
    }

    #[test]
    fn rejects_mdb_wal_magic_frame() {
        let mdb_frame = morze_mdb::wal::encode_batch(
            1,
            &[morze_mdb::wal::WalOp::Put(b"k".to_vec(), b"v".to_vec())],
        );
        assert_eq!(&mdb_frame[0..4], b"MDBW");
        assert!(decode_wal_batch(&mdb_frame).is_none());

        let mut diskio_buf = Vec::new();
        encode_wal_batch(
            1,
            &[WalRecord::Delete {
                pool_id: 1,
                chunk_id: 1,
            }],
            &mut diskio_buf,
        );
        assert_eq!(&diskio_buf[0..4], b"MZWL");
        assert!(morze_mdb::wal::decode_frame(&diskio_buf).is_none());
    }
}
