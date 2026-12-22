//! CRC32-framed record codec for `morze-log`.
//!
//! Wire format per record (little-endian):
//! `[magic: b"MZLG" (4B)][len: u32][crc32: u32][epoch: u64][lsn: u64][payload: len B]`
//!
//! The IEEE CRC32 covers `[epoch][lsn][payload]`.

pub const MAGIC: [u8; 4] = *b"MZLG";
pub const HEADER_LEN: usize = 4 + 4 + 4 + 8 + 8;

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
pub fn encode_into(buf: &mut Vec<u8>, epoch: u64, lsn: u64, payload: &[u8]) {
    let payload_len = u32::try_from(payload.len()).expect("log record payload exceeds u32::MAX");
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
        encode_into(&mut buf, 7, 10, b"alpha");
        let after_first = buf.len();
        encode_into(&mut buf, 7, 11, b"beta-payload");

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
}
