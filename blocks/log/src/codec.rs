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
    let mut segments = Vec::with_capacity((seg_list.len() as usize).min(MAX_PREALLOC_SEGMENTS));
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
pub fn encode_into(buf: &mut Vec<u8>, epoch: u64, lsn: u64, payload: &[u8]) -> Result<(), LogError> {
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

/// Decode all valid consecutive framed records from the prefix of `buf`.
///
/// Stops cleanly at the first bad magic, truncated/torn tail, or CRC mismatch,
/// returning `(records, valid_byte_len)`.
pub fn decode_stream(buf: &[u8]) -> (Vec<LogRecord>, usize) {
    let mut out = Vec::new();
    let mut off = 0usize;

    while let Some(header_end) = off.checked_add(HEADER_LEN) {
        if header_end > buf.len() {
            break;
        }
        if buf[off..off + 4] != MAGIC {
            break;
        }

        let payload_len = u32::from_le_bytes([buf[off + 4], buf[off + 5], buf[off + 6], buf[off + 7]]) as usize;
        let expected_crc = u32::from_le_bytes([buf[off + 8], buf[off + 9], buf[off + 10], buf[off + 11]]);

        let Some(rec_end) = header_end.checked_add(payload_len) else {
            break;
        };
        if rec_end > buf.len() {
            break;
        }

        let actual_crc = crc32_ieee(&buf[off + 12..rec_end]);
        if actual_crc != expected_crc {
            break;
        }

        let epoch = u64::from_le_bytes([
            buf[off + 12],
            buf[off + 13],
            buf[off + 14],
            buf[off + 15],
            buf[off + 16],
            buf[off + 17],
            buf[off + 18],
            buf[off + 19],
        ]);
        let lsn = u64::from_le_bytes([
            buf[off + 20],
            buf[off + 21],
            buf[off + 22],
            buf[off + 23],
            buf[off + 24],
            buf[off + 25],
            buf[off + 26],
            buf[off + 27],
        ]);
        let payload = buf[header_end..rec_end].to_vec();

        out.push(LogRecord {
            epoch,
            lsn,
            payload,
        });
        off = rec_end;
    }

    (out, off)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_known_vector() {
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32_ieee(b""), 0x0000_0000);
    }

    #[test]
    fn roundtrip_and_torn_tail() {
        let mut buf = Vec::new();
        encode_into(&mut buf, 7, 10, b"alpha").unwrap();
        let after_first = buf.len();
        encode_into(&mut buf, 7, 11, b"beta-payload").unwrap();

        let (recs, valid) = decode_stream(&buf);
        assert_eq!(valid, buf.len());
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].epoch, 7);
        assert_eq!(recs[0].lsn, 10);
        assert_eq!(recs[0].payload, b"alpha");
        assert_eq!(recs[1].lsn, 11);
        assert_eq!(recs[1].payload, b"beta-payload");

        // Torn tail drops only the second record.
        let (recs, valid) = decode_stream(&buf[..buf.len() - 3]);
        assert_eq!(valid, after_first);
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].lsn, 10);

        // Corrupt byte in second record stops cleanly after the first.
        let mut corrupt = buf.clone();
        corrupt[after_first + HEADER_LEN] ^= 0xFF;
        let (recs, valid) = decode_stream(&corrupt);
        assert_eq!(valid, after_first);
        assert_eq!(recs.len(), 1);
    }

    #[test]
    fn manifest_capnp_roundtrip() {
        let manifest = LogManifest {
            log_name: "wal-main".to_string(),
            epoch: 7,
            next_seg_id: 3,
            trimmed_lsn: 100,
            segments: vec![
                SegmentMeta {
                    seg_id: 1,
                    pool_id: 2,
                    chunk_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
                    start_lsn: 100,
                    end_lsn: Some(150),
                    byte_len: 8192,
                    sealed: true,
                },
                SegmentMeta {
                    seg_id: 2,
                    pool_id: 2,
                    chunk_id: 0xfedc_ba98_7654_3210_0123_4567_89ab_cdef,
                    start_lsn: 151,
                    end_lsn: None,
                    byte_len: 4096,
                    sealed: false,
                },
            ],
        };
        let bytes = encode_manifest(&manifest).unwrap();
        let decoded = decode_manifest(&bytes).unwrap();
        assert_eq!(decoded, manifest);
    }

    #[test]
    fn manifest_capnp_rejects_corrupt_bytes() {
        assert!(decode_manifest(&[]).is_err());
        assert!(decode_manifest(b"bad-manifest").is_err());
    }
}
