//! Incremental length-prefixed framing for `morzedb` wire messages.
//!
//! Wire format: `[len: u32 LE][morzedb_proto Cap'n Proto bytes]`.
//! Zero I/O, zero locks. Frame length is validated against `1..=MAX_FRAME_BYTES`
//! before reserving any buffer capacity.

use morzedb_proto::{
    encode_request_envelope, ProtoError, RequestEnvelope, MAX_FRAME_BYTES,
};

use crate::error::MorzeDbError;

const FRAME_HEADER_LEN: usize = 4;
const DECODER_COMPACT_THRESHOLD: usize = 64 * 1024;
const DECODER_SHRINK_THRESHOLD: usize = 256 * 1024;
const DECODER_SHRINK_TO: usize = 16 * 1024;

/// Serialize `envelope` as `[len: u32 LE][capnp bytes]` into reusable `out`.
///
/// Clears `out` before writing. Returns [`MorzeDbError::Proto`] if encoding
/// fails or the payload exceeds `MAX_FRAME_BYTES`.
pub fn encode_frame_into(
    envelope: &RequestEnvelope,
    out: &mut Vec<u8>,
) -> Result<(), MorzeDbError> {
    let payload = encode_request_envelope(envelope)?;
    if payload.is_empty() || payload.len() > MAX_FRAME_BYTES {
        return Err(MorzeDbError::Proto(ProtoError::FrameTooLarge {
            len: payload.len(),
            max: MAX_FRAME_BYTES,
        }));
    }
    let len_u32 = u32::try_from(payload.len()).map_err(|_| {
        MorzeDbError::Proto(ProtoError::FrameTooLarge {
            len: payload.len(),
            max: MAX_FRAME_BYTES,
        })
    })?;
    out.clear();
    out.reserve(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(&len_u32.to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(())
}

/// Incremental sans-IO decoder for `[len: u32 LE][payload]` TCP streams.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buf: Vec<u8>,
    read_pos: usize,
    max_frame_bytes: usize,
}

impl FrameDecoder {
    /// Create a new decoder enforcing `MAX_FRAME_BYTES`.
    pub fn new() -> Self {
        Self::with_max_frame_bytes(MAX_FRAME_BYTES)
    }

    /// Create a new decoder enforcing an explicit maximum payload size.
    pub fn with_max_frame_bytes(max_frame_bytes: usize) -> Self {
        Self {
            buf: Vec::new(),
            read_pos: 0,
            max_frame_bytes: max_frame_bytes.min(MAX_FRAME_BYTES),
        }
    }

    /// Append newly received bytes from the stream.
    ///
    /// Returns an error if buffered unread bytes would exceed
    /// `2 * (max_frame_bytes + FRAME_HEADER_LEN)` (guards against unbounded
    /// memory growth from malformed peers).
    pub fn push(&mut self, bytes: &[u8]) -> Result<(), MorzeDbError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let max_buffered = self.max_frame_bytes.saturating_add(FRAME_HEADER_LEN).saturating_mul(2);
        let unread = self.unread_len();
        if unread.saturating_add(bytes.len()) > max_buffered {
            return Err(MorzeDbError::Proto(ProtoError::FrameTooLarge {
                len: unread.saturating_add(bytes.len()),
                max: max_buffered,
            }));
        }
        if self.read_pos >= DECODER_COMPACT_THRESHOLD {
            self.compact();
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    /// Attempt to extract the next complete frame payload.
    ///
    /// Validates the 4-byte length prefix (`1..=max_frame_bytes`) before
    /// allocating the returned `Vec<u8>`.
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, MorzeDbError> {
        let unread = self.unread_len();
        if unread < FRAME_HEADER_LEN {
            return Ok(None);
        }
        let header = &self.buf[self.read_pos..self.read_pos + FRAME_HEADER_LEN];
        let frame_len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
        if frame_len == 0 || frame_len > self.max_frame_bytes {
            return Err(MorzeDbError::Proto(ProtoError::FrameTooLarge {
                len: frame_len,
                max: self.max_frame_bytes,
            }));
        }
        let total = FRAME_HEADER_LEN.saturating_add(frame_len);
        if unread < total {
            return Ok(None);
        }
        let start = self.read_pos + FRAME_HEADER_LEN;
        let end = start + frame_len;
        let mut payload = Vec::new();
        payload.try_reserve_exact(frame_len).map_err(|_| {
            MorzeDbError::Proto(ProtoError::FrameTooLarge {
                len: frame_len,
                max: self.max_frame_bytes,
            })
        })?;
        payload.extend_from_slice(&self.buf[start..end]);
        self.read_pos = end;
        if self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
            if self.buf.capacity() > DECODER_SHRINK_THRESHOLD {
                self.buf.shrink_to(DECODER_SHRINK_TO);
            }
        }
        Ok(Some(payload))
    }

    /// Number of unread bytes currently buffered.
    pub fn unread_len(&self) -> usize {
        self.buf.len().saturating_sub(self.read_pos)
    }

    /// Drop all buffered bytes and reset the read cursor.
    pub fn clear(&mut self) {
        self.buf.clear();
        self.read_pos = 0;
    }

    fn compact(&mut self) {
        let unread = self.unread_len();
        if unread == 0 {
            self.buf.clear();
        } else {
            self.buf.copy_within(self.read_pos.., 0);
            self.buf.truncate(unread);
        }
        self.read_pos = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoder_handles_byte_by_byte_and_coalesced_frames() {
        let mut dec = FrameDecoder::new();
        let mut wire = Vec::new();
        wire.extend_from_slice(&(3u32).to_le_bytes());
        wire.extend_from_slice(b"abc");
        wire.extend_from_slice(&(5u32).to_le_bytes());
        wire.extend_from_slice(b"12345");

        // Feed 1 byte at a time.
        let mut frames = Vec::new();
        for b in &wire {
            dec.push(std::slice::from_ref(b)).expect("push");
            while let Some(f) = dec.next_frame().expect("next") {
                frames.push(f);
            }
        }
        assert_eq!(frames, vec![b"abc".to_vec(), b"12345".to_vec()]);
        assert_eq!(dec.unread_len(), 0);

        // Feed coalesced in one chunk.
        dec.push(&wire).expect("push coalesced");
        assert_eq!(dec.next_frame().expect("f1").as_deref(), Some(&b"abc"[..]));
        assert_eq!(dec.next_frame().expect("f2").as_deref(), Some(&b"12345"[..]));
        assert_eq!(dec.next_frame().expect("empty"), None);
    }

    #[test]
    fn decoder_rejects_zero_and_oversized_frames_before_alloc() {
        let mut dec = FrameDecoder::with_max_frame_bytes(64);
        dec.push(&0u32.to_le_bytes()).expect("push zero len");
        assert!(dec.next_frame().is_err());

        let mut dec2 = FrameDecoder::with_max_frame_bytes(64);
        dec2.push(&(65u32).to_le_bytes()).expect("push oversized len");
        assert!(dec2.next_frame().is_err());

        let mut dec3 = FrameDecoder::with_max_frame_bytes(64);
        let huge = u32::MAX.to_le_bytes();
        dec3.push(&huge).expect("push u32 max");
        assert!(dec3.next_frame().is_err());
    }
}
