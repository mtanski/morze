//! Wire format: the fixed 36-byte header followed by the frame body.
//!
//! The header is always rebuilt at send time so its CRC is fresh.
//! `length` in the header is the total datagram length (36 bytes of
//! header + frame body); receivers reject a datagram whose declared
//! length does not match the actual buffer size. Integers are
//! little-endian.

use super::header::{Header, HeaderSpec, HEADER_LEN};

/// A fully-formed datagram: the wire header plus the frame body.
/// Encode one datagram: the 36-byte header followed by the body.
/// `header` is built by the caller; this function fills in `length`,
/// recomputes the CRC and serializes.
pub fn encode_datagram(header: &Header, body: &[u8], out: &mut Vec<u8>) -> usize {
    let total = HEADER_LEN + body.len();
    let header = Header::new(HeaderSpec {
        length: total as u32,
        ..header_spec(header)
    });
    out.clear();
    out.reserve(total);
    out.extend_from_slice(&header.to_bytes());
    out.extend_from_slice(body);
    out.len()
}

/// Parse one datagram: validate the header and the body length, and
/// return it plus the body slice. Returns `None` on any malformed input.
pub fn decode_datagram(buf: &[u8]) -> Option<(Header, &[u8])> {
    if buf.len() < HEADER_LEN {
        return None;
    }
    let header = Header::from_bytes(&buf[..HEADER_LEN])?;
    // The declared length must match the actual buffer length.
    if header.length as usize != buf.len() {
        return None;
    }
    let body = &buf[HEADER_LEN..];
    Some((header, body))
}

/// Copy every field off a header into a spec (for re-serialization).
/// `length` is set by the caller afterwards.
fn header_spec(header: &Header) -> HeaderSpec {
    HeaderSpec {
        ver: header.ver,
        type_: header.type_,
        flags: header.flags,
        length: header.length, // will be overwritten
        class: header.class,
        hlen: header.hlen,
        session_id: header.session_id,
        packet_number: header.packet_number,
    }
}

/// Convenience: build a header for a datagram with a known packet
/// number and session id, and encode the body into one datagram.
pub fn build_datagram(
    type_: u8,
    session_id: u64,
    packet_number: u64,
    body: &[u8],
) -> Vec<u8> {
    let header = Header::new(HeaderSpec {
        ver: super::header::VER,
        type_,
        flags: 0,
        length: 0, // filled in by encode_datagram
        class: 0,
        hlen: 0,
        session_id,
        packet_number,
    });
    let mut out = Vec::with_capacity(HEADER_LEN + body.len());
    encode_datagram(&header, body, &mut out);
    out
}
