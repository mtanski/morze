//! `MZEC` shard header framing and stripe encode/decode/repair helpers.
//!
//! Each framed shard begins with a 16-byte little-endian header:
//! `[magic: b"MZEC" (4B)][version: u8 = 1][shard_idx: u8][k: u8][m: u8][orig_len: u64 LE]`.

use crate::codec::{xor_parity, EcCodec, EcError};
use crate::ulrc::UniformCauchyLrcCodec;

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
        if self.k == 0 {
            return Err(EcError::BadHeader("k must be >= 1"));
        }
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

type BorrowedStripe<'a> = (u64, Vec<Option<&'a [u8]>>);

/// Validates headers across present framed shards and returns borrowed payload
/// slices without copying surviving shard bodies.
fn validate_and_borrow_shards<'a>(
    codec: &dyn EcCodec,
    shards: &'a [Option<Vec<u8>>],
) -> Result<BorrowedStripe<'a>, EcError> {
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
                        expected: format!("MZEC({k},{m})"),
                        got: format!("MZEC({},{})", hdr.k, hdr.m),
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
                payloads.push(Some(payload));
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
///
/// Surviving shards are borrowed directly without deep-copying; during degraded
/// decode, only missing shards allocate reconstruction buffers.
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
    // directly into the output buffer without codec reconstruction.
    if shards[..k].iter().all(|s| s.is_some()) {
        let mut orig_len: Option<u64> = None;
        for (idx, slot) in shards[..k].iter().enumerate() {
            let raw = slot.as_ref().unwrap();
            let hdr = parse_shard_header(raw)?;
            if hdr.k as usize != k || hdr.m as usize != m {
                return Err(EcError::HeaderMismatch {
                    expected: format!("MZEC({k},{m})"),
                    got: format!("MZEC({},{})", hdr.k, hdr.m),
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

    let (orig_len, borrowed) = validate_and_borrow_shards(codec, shards)?;
    let recovered = codec.reconstruct_missing(&borrowed)?;

    let out_len = usize::try_from(orig_len).map_err(|_| EcError::BadHeader("orig_len overflow"))?;
    let mut out = Vec::with_capacity(out_len);
    let mut rec_iter = recovered.iter().peekable();
    for (idx, slot) in borrowed.iter().enumerate().take(k) {
        let bytes = match slot {
            Some(payload) => *payload,
            None => {
                while rec_iter.peek().is_some_and(|(r_idx, _)| *r_idx < idx) {
                    rec_iter.next();
                }
                let &(r_idx, ref buf) = rec_iter.next().expect("missing data shard reconstructed");
                assert_eq!(r_idx, idx);
                buf.as_slice()
            }
        };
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
///
/// Surviving shards are borrowed directly without deep-copying.
pub fn reconstruct_missing_shards(
    codec: &dyn EcCodec,
    shards: &mut [Option<Vec<u8>>],
) -> Result<Vec<usize>, EcError> {
    let k = codec.data_shards();
    let m = codec.parity_shards();

    let (orig_len, recovered) = {
        let (orig_len, borrowed) = validate_and_borrow_shards(codec, shards)?;
        let recovered = codec.reconstruct_missing(&borrowed)?;
        (orig_len, recovered)
    };

    let mut missing = Vec::with_capacity(recovered.len());
    for (idx, payload) in recovered {
        let header = ShardHeader {
            version: MZEC_VERSION,
            shard_idx: idx as u8,
            k: k as u8,
            m: m as u8,
            orig_len,
        };
        let mut framed = Vec::with_capacity(MZEC_HEADER_LEN + payload.len());
        framed.extend_from_slice(&header.to_bytes());
        framed.extend_from_slice(&payload);
        shards[idx] = Some(framed);
        missing.push(idx);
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
        let shard_len = MZEC_HEADER_LEN
            .checked_add(hdr.payload_len()?)
            .ok_or(EcError::BadHeader("packed shard length overflow"))?;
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

/// Reconstruct a single missing framed `MZEC` shard of a [`UniformCauchyLrcCodec`]
/// stripe using ONLY its `r_loc` local-group sibling shards via pure XOR (`xor_parity`).
///
/// Works identically for missing data shards, global parity shards, and local parity shards
/// with zero reads from outside the target's local group.
pub fn reconstruct_ulrc_local_shard(
    codec: &UniformCauchyLrcCodec,
    target_shard: usize,
    helpers: &[(usize, &[u8])],
) -> Result<Vec<u8>, EcError> {
    let k = codec.data_shards();
    let m = codec.parity_shards();
    let total = k + m;
    if target_shard >= total {
        return Err(EcError::ShardCountMismatch {
            expected: total,
            got: target_shard + 1,
        });
    }
    let required = codec.local_helpers_for(target_shard);
    let mut orig_len: Option<u64> = None;
    let mut payload_len = 0usize;
    let mut payload_refs: Vec<&[u8]> = Vec::with_capacity(required.len());

    for &need_idx in &required {
        let Some(&(_, raw)) = helpers.iter().find(|&&(idx, _)| idx == need_idx) else {
            return Err(EcError::TooFewShards {
                required: required.len(),
                available: payload_refs.len(),
            });
        };
        let hdr = parse_shard_header(raw)?;
        if hdr.k as usize != k || hdr.m as usize != m {
            return Err(EcError::HeaderMismatch {
                expected: format!("ULRC({k},{m})"),
                got: format!("MZEC({},{})", hdr.k, hdr.m),
            });
        }
        if hdr.shard_idx as usize != need_idx {
            return Err(EcError::HeaderMismatch {
                expected: format!("shard_idx={need_idx}"),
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
        payload_len = expected_payload;
        payload_refs.push(payload);
    }

    let orig_len = orig_len.ok_or(EcError::TooFewShards {
        required: required.len(),
        available: 0,
    })?;
    let header = ShardHeader {
        version: MZEC_VERSION,
        shard_idx: target_shard as u8,
        k: k as u8,
        m: m as u8,
        orig_len,
    };
    let mut framed = vec![0u8; MZEC_HEADER_LEN + payload_len];
    framed[..MZEC_HEADER_LEN].copy_from_slice(&header.to_bytes());
    if payload_len > 0 {
        xor_parity(&payload_refs, &mut framed[MZEC_HEADER_LEN..]);
    }
    Ok(framed)
}

/// Zero-allocation pure-XOR reconstruction of one aligned byte strip from its
/// local-group sibling strips.
pub fn reconstruct_ulrc_local_strip(
    helper_strips: &[&[u8]],
    out_strip: &mut [u8],
) -> Result<(), EcError> {
    if helper_strips.is_empty() {
        return Err(EcError::TooFewShards {
            required: 1,
            available: 0,
        });
    }
    let expected = out_strip.len();
    for s in helper_strips {
        if s.len() != expected {
            return Err(EcError::ShardLenMismatch {
                expected,
                got: s.len(),
            });
        }
    }
    if expected > 0 {
        xor_parity(helper_strips, out_strip);
    }
    Ok(())
}

/// Compute the `(data_shard_idx, payload_offset, byte_len)` spans covering the
/// logical byte range `[offset, offset + len)` of a striped chunk with `orig_len`
/// bytes across `k` data shards.
pub fn stripe_range_shard_spans(
    orig_len: u64,
    k: usize,
    offset: u64,
    len: usize,
) -> Vec<(usize, usize, usize)> {
    if k == 0 || len == 0 || offset >= orig_len {
        return Vec::new();
    }
    let shard_len = orig_len.div_ceil(k as u64);
    if shard_len == 0 {
        return Vec::new();
    }
    let end = offset.saturating_add(len as u64).min(orig_len);
    let mut cur = offset;
    let mut spans = Vec::new();
    while cur < end {
        let shard_idx = (cur / shard_len) as usize;
        if shard_idx >= k {
            break;
        }
        let shard_start = cur % shard_len;
        let shard_avail = shard_len - shard_start;
        let take = (end - cur).min(shard_avail) as usize;
        spans.push((shard_idx, shard_start as usize, take));
        cur += take as u64;
    }
    spans
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unpack_stripe_rejects_payload_len_overflow() {
        let hdr = ShardHeader {
            version: MZEC_VERSION,
            shard_idx: 0,
            k: 4,
            m: 2,
            orig_len: u64::MAX,
        };
        let mut raw = hdr.to_bytes().to_vec();
        raw.extend_from_slice(&[0u8; 8]);
        let res = unpack_stripe(&raw);
        assert!(res.is_err(), "overflowing/truncated shard must fail cleanly");
    }
}
