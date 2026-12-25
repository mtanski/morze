//! `MZEC` shard header framing and stripe encode/decode/repair helpers.
//!
//! Each framed shard begins with a 16-byte little-endian header:
//! `[magic: b"MZEC" (4B)][version: u8 = 1][shard_idx: u8][k: u8][m: u8][orig_len: u64 LE]`.

use crate::codec::{EcCodec, EcError};

/// Magic bytes identifying an `MZEC` framed shard.
pub const MZEC_MAGIC: [u8; 4] = *b"MZEC";

/// Current `MZEC` header version.
pub const MZEC_VERSION: u8 = 1;

/// Fixed byte length of the `MZEC` shard header.
pub const MZEC_HEADER_LEN: usize = 16;

/// Maximum permitted payload size in bytes for a single encoded EC shard.
pub const MAX_EC_SHARD_BYTES: usize = 64 * 1024 * 1024;

/// Parsed 16-byte `MZEC` shard header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardHeader {
    pub version: u8,
    pub shard_idx: u8,
    pub k: u8,
    pub m: u8,
    pub orig_len: u64,
}

impl ShardHeader {
    /// Serializes this header into its 16-byte on-wire/on-disk representation.
    pub fn to_bytes(&self) -> [u8; MZEC_HEADER_LEN] {
        let mut buf = [0u8; MZEC_HEADER_LEN];
        buf[0..4].copy_from_slice(&MZEC_MAGIC);
        buf[4] = self.version;
        buf[5] = self.shard_idx;
        buf[6] = self.k;
        buf[7] = self.m;
        buf[8..16].copy_from_slice(&self.orig_len.to_le_bytes());
        buf
    }

    /// Computes the payload byte length for a shard with this header.
    pub fn payload_len(&self) -> Result<usize, EcError> {
        if self.orig_len == 0 {
            return Ok(0);
        }
        let k = self.k as u64;
        let len = self.orig_len.div_ceil(k);
        usize::try_from(len).map_err(|_| EcError::BadHeader("orig_len overflow"))
    }
}

/// Parses and validates a 16-byte `MZEC` header from the front of `raw`.
pub fn parse_shard_header(raw: &[u8]) -> Result<ShardHeader, EcError> {
    if raw.len() < MZEC_HEADER_LEN {
        return Err(EcError::BadHeader("truncated header"));
    }
    if raw[0..4] != MZEC_MAGIC {
        return Err(EcError::BadHeader("invalid magic"));
    }
    let version = raw[4];
    if version != MZEC_VERSION {
        return Err(EcError::BadHeader("unsupported version"));
    }
    let shard_idx = raw[5];
    let k = raw[6];
    let m = raw[7];
    let total = k
        .checked_add(m)
        .ok_or(EcError::BadHeader("k + m overflows u8"))?;
    if k == 0 || m == 0 || shard_idx >= total {
        return Err(EcError::BadHeader("invalid shard geometry"));
    }
    let mut len_bytes = [0u8; 8];
    len_bytes.copy_from_slice(&raw[8..16]);
    let orig_len = u64::from_le_bytes(len_bytes);

    Ok(ShardHeader {
        version,
        shard_idx,
        k,
        m,
        orig_len,
    })
}

/// Encodes `data` into `k + m` framed `MZEC` shards.
pub fn encode_stripe(codec: &dyn EcCodec, data: &[u8]) -> Result<Vec<Vec<u8>>, EcError> {
    let k = codec.data_shards();
    let m = codec.parity_shards();
    let ku = u8::try_from(k).map_err(|_| EcError::BadHeader("k overflows u8"))?;
    let mu = u8::try_from(m).map_err(|_| EcError::BadHeader("m overflows u8"))?;
    let shard_len = if data.is_empty() {
        0
    } else {
        data.len().div_ceil(k)
    };
    if shard_len > MAX_EC_SHARD_BYTES {
        return Err(EcError::BadHeader("shard size exceeds MAX_EC_SHARD_BYTES"));
    }

    let mut data_bufs = Vec::with_capacity(k);
    for i in 0..k {
        let mut buf = vec![0u8; shard_len];
        let start = i * shard_len;
        if start < data.len() {
            let end = (start + shard_len).min(data.len());
            buf[..end - start].copy_from_slice(&data[start..end]);
        }
        data_bufs.push(buf);
    }

    let mut parity_bufs: Vec<Vec<u8>> = (0..m).map(|_| vec![0u8; shard_len]).collect();
    let data_refs: Vec<&[u8]> = data_bufs.iter().map(|v| v.as_slice()).collect();
    let mut parity_refs: Vec<&mut [u8]> = parity_bufs.iter_mut().map(|v| v.as_mut_slice()).collect();
    codec.encode(&data_refs, &mut parity_refs)?;

    let orig_len = data.len() as u64;
    let mut framed = Vec::with_capacity(k + m);
    for (idx, payload) in data_bufs.into_iter().chain(parity_bufs).enumerate() {
        let header = ShardHeader {
            version: MZEC_VERSION,
            shard_idx: idx as u8,
            k: ku,
            m: mu,
            orig_len,
        };
        let mut shard = Vec::with_capacity(MZEC_HEADER_LEN + payload.len());
        shard.extend_from_slice(&header.to_bytes());
        shard.extend_from_slice(&payload);
        framed.push(shard);
    }

    Ok(framed)
}

type ValidatedStripe = (u64, Vec<Option<Vec<u8>>>);

/// Validates headers across present framed shards and extracts raw payloads.
fn strip_and_validate_shards(
    codec: &dyn EcCodec,
    shards: &[Option<Vec<u8>>],
) -> Result<ValidatedStripe, EcError> {
    let k = codec.data_shards();
    let m = codec.parity_shards();
    let total = k + m;
    if shards.len() != total {
        return Err(EcError::ShardCountMismatch {
            expected: total,
            got: shards.len(),
        });
    }

    let mut orig_len: Option<u64> = None;
    let mut payloads = Vec::with_capacity(total);

    for (idx, slot) in shards.iter().enumerate() {
        match slot {
            None => payloads.push(None),
            Some(raw) => {
                let hdr = parse_shard_header(raw)?;
                if hdr.k as usize != k || hdr.m as usize != m {
                    return Err(EcError::HeaderMismatch {
                        expected: format!("RS({k},{m})"),
                        got: format!("RS({},{})", hdr.k, hdr.m),
                    });
                }
                if hdr.shard_idx as usize != idx {
                    return Err(EcError::HeaderMismatch {
                        expected: format!("shard_idx={idx}"),
                        got: format!("shard_idx={}", hdr.shard_idx),
                    });
                }
                match orig_len {
                    None => orig_len = Some(hdr.orig_len),
                    Some(prev) if prev != hdr.orig_len => {
                        return Err(EcError::HeaderMismatch {
                            expected: format!("orig_len={prev}"),
                            got: format!("orig_len={}", hdr.orig_len),
                        });
                    }
                    Some(_) => {}
                }
                let expected_payload = hdr.payload_len()?;
                let payload = &raw[MZEC_HEADER_LEN..];
                if payload.len() != expected_payload {
                    return Err(EcError::ShardLenMismatch {
                        expected: expected_payload,
                        got: payload.len(),
                    });
                }
                payloads.push(Some(payload.to_vec()));
            }
        }
    }

    let orig_len = orig_len.ok_or(EcError::TooFewShards {
        required: k,
        available: 0,
    })?;
    Ok((orig_len, payloads))
}

/// Decodes a stripe of framed `MZEC` shards back into the original byte slice.
pub fn decode_stripe(codec: &dyn EcCodec, shards: &[Option<Vec<u8>>]) -> Result<Vec<u8>, EcError> {
    let k = codec.data_shards();
    let m = codec.parity_shards();
    let total = k + m;
    if shards.len() != total {
        return Err(EcError::ShardCountMismatch {
            expected: total,
            got: shards.len(),
        });
    }

    // Fast path: when all k data shards are present, validate headers and copy
    // directly into the output buffer without per-shard payload Vec clones or
    // codec reconstruction.
    if shards[..k].iter().all(|s| s.is_some()) {
        let mut orig_len: Option<u64> = None;
        for (idx, slot) in shards[..k].iter().enumerate() {
            let raw = slot.as_ref().unwrap();
            let hdr = parse_shard_header(raw)?;
            if hdr.k as usize != k || hdr.m as usize != m {
                return Err(EcError::HeaderMismatch {
                    expected: format!("RS({k},{m})"),
                    got: format!("RS({},{})", hdr.k, hdr.m),
                });
            }
            if hdr.shard_idx as usize != idx {
                return Err(EcError::HeaderMismatch {
                    expected: format!("shard_idx={idx}"),
                    got: format!("shard_idx={}", hdr.shard_idx),
                });
            }
            match orig_len {
                None => orig_len = Some(hdr.orig_len),
                Some(prev) if prev != hdr.orig_len => {
                    return Err(EcError::HeaderMismatch {
                        expected: format!("orig_len={prev}"),
                        got: format!("orig_len={}", hdr.orig_len),
                    });
                }
                Some(_) => {}
            }
            let expected_payload = hdr.payload_len()?;
            let payload = &raw[MZEC_HEADER_LEN..];
            if payload.len() != expected_payload {
                return Err(EcError::ShardLenMismatch {
                    expected: expected_payload,
                    got: payload.len(),
                });
            }
        }
        let orig_len = orig_len.ok_or(EcError::TooFewShards {
            required: k,
            available: 0,
        })?;
        let out_len =
            usize::try_from(orig_len).map_err(|_| EcError::BadHeader("orig_len overflow"))?;
        let mut out = Vec::with_capacity(out_len);
        for slot in &shards[..k] {
            let payload = &slot.as_ref().unwrap()[MZEC_HEADER_LEN..];
            let remaining = out_len.saturating_sub(out.len());
            if remaining == 0 {
                break;
            }
            let take = payload.len().min(remaining);
            out.extend_from_slice(&payload[..take]);
        }
        return Ok(out);
    }

    let (orig_len, mut payloads) = strip_and_validate_shards(codec, shards)?;
    codec.reconstruct(&mut payloads)?;

    let out_len = usize::try_from(orig_len).map_err(|_| EcError::BadHeader("orig_len overflow"))?;
    let mut out = Vec::with_capacity(out_len);
    for payload in payloads.iter().take(k) {
        let bytes = payload.as_deref().unwrap();
        let remaining = out_len.saturating_sub(out.len());
        if remaining == 0 {
            break;
        }
        let take = bytes.len().min(remaining);
        out.extend_from_slice(&bytes[..take]);
    }
    Ok(out)
}

/// Reconstructs all missing shards in place (including their `MZEC` headers)
/// and returns the indices of the shards that were reconstructed.
pub fn reconstruct_missing_shards(
    codec: &dyn EcCodec,
    shards: &mut [Option<Vec<u8>>],
) -> Result<Vec<usize>, EcError> {
    let k = codec.data_shards();
    let m = codec.parity_shards();
    let missing: Vec<usize> = shards
        .iter()
        .enumerate()
        .filter_map(|(i, s)| if s.is_none() { Some(i) } else { None })
        .collect();

    let (orig_len, mut payloads) = strip_and_validate_shards(codec, shards)?;
    codec.reconstruct(&mut payloads)?;

    for &idx in &missing {
        let header = ShardHeader {
            version: MZEC_VERSION,
            shard_idx: idx as u8,
            k: k as u8,
            m: m as u8,
            orig_len,
        };
        let payload = payloads[idx].as_deref().unwrap();
        let mut framed = Vec::with_capacity(MZEC_HEADER_LEN + payload.len());
        framed.extend_from_slice(&header.to_bytes());
        framed.extend_from_slice(payload);
        shards[idx] = Some(framed);
    }

    Ok(missing)
}

/// Packs a sequence of framed `MZEC` shards into a single contiguous byte buffer.
pub fn pack_stripe(shards: &[Vec<u8>]) -> Vec<u8> {
    let total_len: usize = shards.iter().map(|s| s.len()).sum();
    let mut out = Vec::with_capacity(total_len);
    for shard in shards {
        out.extend_from_slice(shard);
    }
    out
}

/// Unpacks a contiguous buffer created by [`pack_stripe`] back into individual framed shards.
pub fn unpack_stripe(raw: &[u8]) -> Result<Vec<Vec<u8>>, EcError> {
    let mut shards = Vec::new();
    let mut offset = 0usize;
    while offset < raw.len() {
        let hdr = parse_shard_header(&raw[offset..])?;
        let shard_len = MZEC_HEADER_LEN + hdr.payload_len()?;
        let end = offset
            .checked_add(shard_len)
            .ok_or(EcError::BadHeader("packed shard length overflow"))?;
        if end > raw.len() {
            return Err(EcError::BadHeader("truncated packed shard"));
        }
        shards.push(raw[offset..end].to_vec());
        offset = end;
    }
    Ok(shards)
}
