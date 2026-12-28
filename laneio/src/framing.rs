//! Composable bounded length-prefixed framing helpers for network ingress/egress.

use std::io;

/// Default maximum length-prefixed frame payload size (16 MiB).
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Default scratch-buffer shrink threshold (1 MiB).
pub const DEFAULT_SCRATCH_SHRINK_THRESHOLD: usize = 1024 * 1024;

/// Length of the little-endian `u32` frame length prefix.
pub const FRAME_HEADER_LEN: usize = 4;

/// Validate `len <= max_bytes` and reserve exact capacity in `buf` without
/// panicking on OOM or oversized untrusted lengths.
#[inline]
pub fn try_reserve_frame(buf: &mut Vec<u8>, len: usize, max_bytes: usize) -> io::Result<()> {
    if len > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame length {len} exceeds limit {max_bytes}"),
        ));
    }
    buf.try_reserve_exact(len).map_err(|e| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!("failed to reserve {len} bytes for frame: {e}"),
        )
    })
}

/// Encode `payload` with a 4-byte little-endian length prefix into `dst`
/// after validating against `max_bytes` and reserving exact space.
pub fn encode_frame_into(dst: &mut Vec<u8>, payload: &[u8], max_bytes: usize) -> io::Result<()> {
    if payload.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame payload {} exceeds limit {max_bytes}", payload.len()),
        ));
    }
    if payload.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame payload exceeds u32 length prefix",
        ));
    }
    let total = FRAME_HEADER_LEN
        .checked_add(payload.len())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "frame length overflow"))?;
    dst.try_reserve_exact(total).map_err(|e| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!("failed to reserve {total} bytes for encoded frame: {e}"),
        )
    })?;
    dst.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    dst.extend_from_slice(payload);
    Ok(())
}

/// Decode one length-prefixed frame from the front of `src`.
///
/// Returns:
/// - `Ok(None)` when `src` does not yet hold the complete frame.
/// - `Ok(Some((payload, consumed_bytes)))` when a complete valid frame is present.
/// - `Err(InvalidData)` when the advertised length exceeds `max_bytes`.
#[inline]
pub fn decode_frame_from(src: &[u8], max_bytes: usize) -> io::Result<Option<(&[u8], usize)>> {
    if src.len() < FRAME_HEADER_LEN {
        return Ok(None);
    }
    let len = u32::from_le_bytes([src[0], src[1], src[2], src[3]]) as usize;
    if len > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("incoming frame length {len} exceeds limit {max_bytes}"),
        ));
    }
    let total = FRAME_HEADER_LEN
        .checked_add(len)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "frame length overflow"))?;
    if src.len() < total {
        return Ok(None);
    }
    Ok(Some((&src[FRAME_HEADER_LEN..total], total)))
}

/// Clear `buf` and shrink its retained allocation down to `threshold_bytes`
/// if a transient burst grew it past that threshold.
#[inline]
pub fn maybe_shrink_scratch(buf: &mut Vec<u8>, threshold_bytes: usize) {
    buf.clear();
    if buf.capacity() > threshold_bytes {
        buf.shrink_to(threshold_bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_round_trip() {
        let mut buf = Vec::new();
        encode_frame_into(&mut buf, b"hello morze", MAX_FRAME_BYTES).unwrap();
        let (payload, consumed) = decode_frame_from(&buf, MAX_FRAME_BYTES)
            .unwrap()
            .expect("complete frame");
        assert_eq!(payload, b"hello morze");
        assert_eq!(consumed, 4 + 11);
    }

    #[test]
    fn rejects_oversized_frame_without_allocating() {
        let mut dst = Vec::new();
        let err = try_reserve_frame(&mut dst, 65, 64).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(dst.capacity(), 0);

        let err = encode_frame_into(&mut dst, &[1u8; 65], 64).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(dst.len(), 0);

        let hdr = (1024u32).to_le_bytes();
        let err = decode_frame_from(&hdr, 512).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn partial_frame_returns_none() {
        assert!(decode_frame_from(&[1, 2], MAX_FRAME_BYTES)
            .unwrap()
            .is_none());
        let mut buf = Vec::new();
        encode_frame_into(&mut buf, b"abcdef", MAX_FRAME_BYTES).unwrap();
        buf.pop();
        assert!(decode_frame_from(&buf, MAX_FRAME_BYTES).unwrap().is_none());
    }

    #[test]
    fn maybe_shrink_scratch_reclaims_burst_capacity() {
        let mut buf = Vec::with_capacity(4096);
        buf.extend_from_slice(&[7u8; 2048]);
        maybe_shrink_scratch(&mut buf, 256);
        assert!(buf.is_empty());
        assert!(buf.capacity() < 4096);
    }
}
