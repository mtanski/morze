//! CRC32-framed record codec for `morze-log`.
//!
//! Wire format per record (little-endian):
//! `[magic: b"MZLG" (4B)][len: u32][crc32: u32][epoch: u64][lsn: u64][payload: len B]`
//!
//! The IEEE CRC32 covers `[epoch][lsn][payload]`.

use capnp::message::{Builder, ReaderOptions};
use capnp::serialize_packed;
use cnode::ChunkId;

use crate::log_manifest_capnp as cp;
use crate::model::{LogError, LogManifest, SegmentMeta};

pub const MAGIC: [u8; 4] = *b"MZLG";
pub const HEADER_LEN: usize = 4 + 4 + 4 + 8 + 8;

pub const DEFAULT_MANIFEST_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(64 * 1024 * 1024),
    nesting_limit: 64,
};

const MAX_PREALLOC_SEGMENTS: usize = 1024;
const MAX_MANIFEST_SEGMENTS: usize = 1_048_576;

fn read_chunk_id(bytes: &[u8]) -> Result<ChunkId, String> {
    if bytes.len() != 16 {
        return Err(format!("expected 16-byte ChunkId, got {}", bytes.len()));
    }
    let mut arr = [0u8; 16];
    arr.copy_from_slice(bytes);
    Ok(u128::from_le_bytes(arr))
}

/// Encode a [`LogManifest`] using packed Cap'n Proto framing.
pub fn encode_manifest(manifest: &LogManifest) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    {
        let mut b = msg.init_root::<cp::log_manifest::Builder<'_>>();
        b.set_log_name(&manifest.log_name);
        b.set_epoch(manifest.epoch);
        b.set_next_seg_id(manifest.next_seg_id);
        b.set_trimmed_lsn(manifest.trimmed_lsn);
        let mut segs = b.init_segments(manifest.segments.len() as u32);
        for (i, seg) in manifest.segments.iter().enumerate() {
            let mut sb = segs.reborrow().get(i as u32);
            sb.set_seg_id(seg.seg_id);
            sb.set_pool_id(seg.pool_id);
            sb.set_chunk_id(&seg.chunk_id.to_le_bytes());
            sb.set_start_lsn(seg.start_lsn);
            if let Some(end_lsn) = seg.end_lsn {
                sb.set_has_end_lsn(true);
                sb.set_end_lsn(end_lsn);
            } else {
                sb.set_has_end_lsn(false);
            }
            sb.set_byte_len(seg.byte_len);
            sb.set_sealed(seg.sealed);
        }
    }
    let mut out = Vec::new();
    serialize_packed::write_message(&mut out, &msg).map_err(|e| format!("capnp pack: {e}"))?;
    Ok(out)
}

/// Decode a [`LogManifest`] from packed Cap'n Proto bytes.
pub fn decode_manifest(mut bytes: &[u8]) -> Result<LogManifest, String> {
    let reader = serialize_packed::read_message(&mut bytes, DEFAULT_MANIFEST_READER_OPTIONS)
        .map_err(|e| format!("capnp unpack: {e}"))?;
    let r = reader
        .get_root::<cp::log_manifest::Reader<'_>>()
        .map_err(|e| format!("log_manifest root: {e}"))?;
    let log_name = r
        .get_log_name()
        .map_err(|e| format!("log_name: {e}"))?
        .to_str()
        .map_err(|e| format!("log_name utf8: {e}"))?
        .to_owned();
    let seg_list = r.get_segments().map_err(|e| format!("segments: {e}"))?;
    let seg_count = seg_list.len() as usize;
    if seg_count > MAX_MANIFEST_SEGMENTS {
        return Err(format!(
            "manifest segments length {seg_count} exceeds cap {MAX_MANIFEST_SEGMENTS}"
        ));
    }
    let mut segments = Vec::with_capacity(seg_count.min(MAX_PREALLOC_SEGMENTS));
    for i in 0..seg_list.len() {
        let sr = seg_list.get(i);
        let chunk_id = read_chunk_id(sr.get_chunk_id().map_err(|e| format!("chunk_id: {e}"))?)?;
        let end_lsn = if sr.get_has_end_lsn() {
            Some(sr.get_end_lsn())
        } else {
            None
        };
        segments.push(SegmentMeta {
            seg_id: sr.get_seg_id(),
            pool_id: sr.get_pool_id(),
            chunk_id,
            start_lsn: sr.get_start_lsn(),
            end_lsn,
            byte_len: sr.get_byte_len(),
            sealed: sr.get_sealed(),
        });
    }
    Ok(LogManifest {
        log_name,
        epoch: r.get_epoch(),
        next_seg_id: r.get_next_seg_id(),
        trimmed_lsn: r.get_trimmed_lsn(),
        segments,
    })
}

/// Decoded log record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
    pub epoch: u64,
    pub lsn: u64,
    pub payload: Vec<u8>,
}

/// Compute IEEE 802.3 CRC32 over `data`.
#[inline]
pub fn crc32_ieee(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

/// Append a single framed record into `buf`, reusing caller-owned capacity.
pub fn encode_into(
    buf: &mut Vec<u8>,
    epoch: u64,
    lsn: u64,
    payload: &[u8],
) -> Result<(), LogError> {
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| LogError::Corrupt("log record payload exceeds u32::MAX".to_owned()))?;
    let epoch_bytes = epoch.to_le_bytes();
    let lsn_bytes = lsn.to_le_bytes();

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&epoch_bytes);
    hasher.update(&lsn_bytes);
    hasher.update(payload);
    let crc = hasher.finalize();

    buf.reserve(HEADER_LEN + payload.len());
    buf.extend_from_slice(&MAGIC);
    buf.extend_from_slice(&payload_len.to_le_bytes());
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(&epoch_bytes);
    buf.extend_from_slice(&lsn_bytes);
    buf.extend_from_slice(payload);
    Ok(())
}

/// Decode consecutive valid framed records from `bytes`.
///
/// Stops at the first truncated frame, invalid magic, or CRC mismatch and
/// returns `(records, valid_byte_len)`.
pub fn decode_stream(bytes: &[u8]) -> (Vec<LogRecord>, usize) {
    let mut records = Vec::new();
    let mut offset = 0usize;

    while bytes.len().saturating_sub(offset) >= HEADER_LEN {
        let header = &bytes[offset..offset + HEADER_LEN];
        if header[0..4] != MAGIC {
            break;
        }
        let len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
        let expected_crc = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
        let epoch = u64::from_le_bytes([
            header[12], header[13], header[14], header[15], header[16], header[17], header[18],
            header[19],
        ]);
        let lsn = u64::from_le_bytes([
            header[20], header[21], header[22], header[23], header[24], header[25], header[26],
            header[27],
        ]);

        let Some(frame_len) = HEADER_LEN.checked_add(len) else {
            break;
        };
        if bytes.len().saturating_sub(offset) < frame_len {
            break;
        }

        let crc_slice = &bytes[offset + 12..offset + frame_len];
        if crc32_ieee(crc_slice) != expected_crc {
            break;
        }

        let payload = bytes[offset + HEADER_LEN..offset + frame_len].to_vec();
        records.push(LogRecord {
            epoch,
            lsn,
            payload,
        });
        offset += frame_len;
    }

    (records, offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_crc_stop() {
        let mut buf = Vec::new();
        encode_into(&mut buf, 7, 10, b"hello").unwrap();
        encode_into(&mut buf, 7, 11, b"world!").unwrap();
        let full_len = buf.len();

        let (recs, valid) = decode_stream(&buf);
        assert_eq!(valid, full_len);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].lsn, 10);
        assert_eq!(recs[0].payload, b"hello");
        assert_eq!(recs[1].lsn, 11);
        assert_eq!(recs[1].payload, b"world!");

        // Truncate inside second frame -> keeps only first.
        let (recs, valid) = decode_stream(&buf[..full_len - 2]);
        assert_eq!(recs.len(), 1);
        assert_eq!(valid, HEADER_LEN + 5);

        // Corrupt a byte in second payload -> keeps only first.
        buf[full_len - 1] ^= 0x55;
        let (recs, valid) = decode_stream(&buf);
        assert_eq!(recs.len(), 1);
        assert_eq!(valid, HEADER_LEN + 5);
    }
}
