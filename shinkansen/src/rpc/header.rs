//! The 36-byte common header (docs/network/protocol.md section 2):
//! wire v2. Bytes 0..24 keep their v0 meaning; `packet_number` grew to
//! 64 bits (it never wraps inside a session's life) and the CRC moved
//! behind it. The version byte is 2: wire v2 is the one deliberate
//! break (there are no deployed older peers), and a receiver accepts
//! only its own version -- but a datagram whose magic and CRC check
//! out on another version is a peer speaking a protocol this build
//! can still fail politely (`Header::is_other_version`, REVIEW.md R1
//! step 2), not garbage.

use zerocopy::little_endian::{U16, U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

/// The magic is "SK\0\0" (Shinkansen; the wire version lives in the
/// `ver` byte, not the magic).
pub const MAGIC_BYTES: [u8; 4] = *b"SK\0\0";

/// Header field offsets (protocol.md section 2): the packet number at
/// 24..32 and the CRC at 32..36.
pub const PACKET_NUMBER_OFFSET: usize = 24;
pub const CRC_OFFSET: usize = 32;

pub const HEADER_LEN: usize = 36;

/// The wire version this build speaks. 2 since the frame-size
/// negotiation rode HELLO/HELLO_ACK (REVIEW.md R1 step 2): a v1 peer
/// is refused, not hung (decision D1's "the wire version goes to 2
/// so an old peer is refused, not hung").
pub const VER: u8 = 2;

/// Traffic classes (the header's `class` byte): the two classes the
/// engine keeps apart (protocol.md section 2; design.md, N18).
/// `lat` is requests, small replies and control (ACKs); `blk` is
/// streaming reply messages. A `DualBearer` routes by this byte, so
/// a bulk stream at line rate never sits in front of a small reply
/// in a socket buffer.
pub const CLASS_LAT: u8 = 0;
pub const CLASS_BLK: u8 = 1;

/// The inputs to a header, with the same field names as the header itself.
#[derive(Clone, Debug, Default)]
pub struct HeaderSpec {
    pub ver: u8,
    pub type_: u8,
    pub flags: u16,
    pub length: u32,
    pub class: u8,
    pub hlen: u8,
    pub session_id: u64,
    pub packet_number: u64,
}

/// On-wire representation of the 36-byte header (little-endian, unaligned).
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned, Clone, Copy)]
#[repr(C)]
struct WireHeader {
    magic: [u8; 4],
    ver: u8,
    type_: u8,
    flags: U16,
    length: U32,
    class: u8,
    hlen: u8,
    reserved: [u8; 2],
    session_id: U64,
    packet_number: U64,
    header_crc32c: U32,
}

const _: () = assert!(std::mem::size_of::<WireHeader>() == HEADER_LEN);

/// A 36-byte fixed-layout header. Integers are little-endian.
#[repr(C)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub magic: [u8; 4],
    pub ver: u8,
    pub type_: u8,
    pub flags: u16,
    pub length: u32,
    pub class: u8,
    pub hlen: u8,
    pub reserved: [u8; 2],
    pub session_id: u64,
    pub packet_number: u64,
    pub header_crc32c: u32,
}

impl Header {
    /// Build a header from a spec. The CRC is computed here.
    pub fn new(spec: HeaderSpec) -> Self {
        let mut h = Self {
            magic: MAGIC_BYTES,
            ver: spec.ver,
            type_: spec.type_,
            flags: spec.flags,
            length: spec.length,
            class: spec.class,
            hlen: spec.hlen,
            reserved: [0; 2],
            session_id: spec.session_id,
            packet_number: spec.packet_number,
            header_crc32c: 0,
        };
        h.header_crc32c = h.crc();
        h
    }

    /// CRC32C of the header with the CRC field zeroed.
    pub fn crc(&self) -> u32 {
        let mut bytes = self.to_bytes();
        bytes[CRC_OFFSET..HEADER_LEN].fill(0);
        crc32c(&bytes)
    }

    pub fn check(&self) -> bool {
        self.magic == MAGIC_BYTES
            && self.ver == VER
            && self.header_crc32c == self.crc()
    }

    /// Whether `bytes` is a header of another wire version: the magic
    /// and the CRC are valid but the version byte is not ours. That is
    /// a peer speaking a protocol this build understands the envelope
    /// of (so a handshake can fail it once, with a reason), as opposed
    /// to garbage -- which this returns false for, whatever it is.
    /// `from_bytes` keeps rejecting other versions; this only
    /// classifies them.
    pub fn is_other_version(bytes: &[u8]) -> bool {
        let Ok(wire) = WireHeader::ref_from_bytes(bytes) else {
            return false;
        };
        if wire.magic != MAGIC_BYTES || wire.ver == VER {
            return false;
        }
        let mut clean = *wire;
        clean.header_crc32c = U32::ZERO;
        wire.header_crc32c.get() == crc32c(clean.as_bytes())
    }

    /// Serialized little-endian view of the header.
    pub fn to_bytes(&self) -> [u8; HEADER_LEN] {
        let wire = WireHeader {
            magic: self.magic,
            ver: self.ver,
            type_: self.type_,
            flags: U16::new(self.flags),
            length: U32::new(self.length),
            class: self.class,
            hlen: self.hlen,
            reserved: self.reserved,
            session_id: U64::new(self.session_id),
            packet_number: U64::new(self.packet_number),
            header_crc32c: U32::new(self.header_crc32c),
        };
        let mut out = [0u8; HEADER_LEN];
        out.copy_from_slice(wire.as_bytes());
        out
    }

    /// Serialize the 36-byte header directly into `out` with `length`
    /// set to `total_len`, computing CRC32C once and stamping bytes
    /// `32..36` in place.
    pub fn encode_with_crc(&self, total_len: u32, out: &mut Vec<u8>) {
        let wire = WireHeader {
            magic: MAGIC_BYTES,
            ver: self.ver,
            type_: self.type_,
            flags: U16::new(self.flags),
            length: U32::new(total_len),
            class: self.class,
            hlen: self.hlen,
            reserved: [0; 2],
            session_id: U64::new(self.session_id),
            packet_number: U64::new(self.packet_number),
            header_crc32c: U32::ZERO,
        };
        let start = out.len();
        out.extend_from_slice(wire.as_bytes());
        let crc = crc32c(&out[start..start + HEADER_LEN]);
        out[start + CRC_OFFSET..start + HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
    }

    /// Parse a 36-byte buffer into a header.
    ///
    /// Returns None when the length is wrong, the magic is wrong or
    /// the version is not exactly the negotiated one (a v0 datagram is
    /// dropped as malformed; wire v2 is the one deliberate break).
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let wire = WireHeader::ref_from_bytes(bytes).ok()?;
        if wire.magic != MAGIC_BYTES || wire.ver != VER {
            return None;
        }
        let h = Self {
            magic: wire.magic,
            ver: wire.ver,
            type_: wire.type_,
            flags: wire.flags.get(),
            length: wire.length.get(),
            class: wire.class,
            hlen: wire.hlen,
            reserved: wire.reserved,
            session_id: wire.session_id.get(),
            packet_number: wire.packet_number.get(),
            header_crc32c: wire.header_crc32c.get(),
        };
        if h.header_crc32c != h.crc() {
            return None;
        }
        Some(h)
    }
}

/// CRC-32C (Castagnoli, reflected) over the 36-byte header with the
/// CRC field zeroed. Uses the SSE4.2 CRC32 instruction where the CPU
/// offers it (the header path runs per datagram, both directions);
/// the bit-at-a-time loop below is the portable fallback.
pub fn crc32c(bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        use std::sync::OnceLock;
        static SSE42: OnceLock<bool> = OnceLock::new();
        if *SSE42.get_or_init(|| std::is_x86_feature_detected!("sse4.2")) {
            // SAFETY: feature checked above; the instruction reads
            // only within `bytes`.
            return unsafe { crc32c_sse42(bytes) };
        }
    }
    crc32c_sw(bytes)
}

#[cfg(target_arch = "x86_64")]
unsafe fn crc32c_sse42(bytes: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};
    let mut crc: u64 = 0xFFFF_FFFF;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for ch in chunks {
        let v = u64::from_le_bytes(*ch);
        crc = _mm_crc32_u64(crc, v);
    }
    for &b in remainder {
        crc = _mm_crc32_u8(crc as u32, b) as u64;
    }
    !(crc as u32)
}

fn crc32c_sw(bytes: &[u8]) -> u32 {
    const POLY: u32 = 0x82F63B78; // reflected CRC-32C (Castagnoli)
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            if crc & 1 == 1 {
                crc = (crc >> 1) ^ POLY;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_matches_reference_value() {
        // The Castagnoli CRC of "123456789" is 0xE3069283.
        assert_eq!(crc32c(b"123456789"), 0xE3069283);
    }

    #[test]
    fn header_round_trip() {
        let h = Header::new(HeaderSpec {
            ver: VER,
            type_: 2,
            flags: 0,
            length: 128,
            class: 0,
            hlen: 0,
            session_id: 0xcafebabe,
            packet_number: 7,
        });
        let bytes = h.to_bytes();
        assert_eq!(bytes.len(), 36);
        let parsed = Header::from_bytes(&bytes).expect("parses");
        assert_eq!(parsed.ver, VER);
        assert_eq!(parsed.type_, 2);
        assert_eq!(parsed.packet_number, 7);
        assert_eq!(parsed.session_id, 0xcafebabe);
        assert_eq!(parsed.flags, 0);
        assert_eq!(parsed.hlen, 0);
    }

    /// The 64-bit packet number round-trips at the widths that matter:
    /// below the old 32-bit space, just above it, at 2^48, and past
    /// 2^63 (the serial-number comparison horizon).
    #[test]
    fn header_round_trips_wide_packet_numbers() {
        for n in [
            1u64,
            1u64 << 32,
            1u64 << 48,
            (1u64 << 63) + 1,
        ] {
            let h = Header::new(HeaderSpec {
                ver: VER,
                type_: 2,
                flags: 0,
                length: 0,
                class: 0,
                hlen: 0,
                session_id: 1,
                packet_number: n,
            });
            let parsed = Header::from_bytes(&h.to_bytes()).expect("parses");
            assert_eq!(parsed.packet_number, n, "packet number {n:#x}");
            // The number really sits at 24..32, little-endian.
            let bytes = h.to_bytes();
            assert_eq!(u64::from_le_bytes(bytes[24..32].try_into().unwrap()), n);
        }
    }

    /// The wire-v2 break: a 32-byte v0-shaped buffer is not a header
    /// any more (the receiver accepts only its own version).
    #[test]
    fn a_32_byte_v0_shaped_buffer_is_rejected() {
        // A syntactically complete v0 header: 32 bytes, ver 0.
        let mut v0 = [0u8; 32];
        v0[0..4].copy_from_slice(&MAGIC_BYTES);
        v0[4] = 0; // ver 0
        v0[5] = 2; // DATA
        let crc = crc32c(&v0);
        v0[28..32].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(v0.len(), 32);
        assert!(
            Header::from_bytes(&v0).is_none(),
            "a 32-byte v0 datagram header must be dropped"
        );
        // Even at the new length, ver 0 is not the negotiated version.
        let mut wrong_ver = [0u8; HEADER_LEN];
        wrong_ver[0..4].copy_from_slice(&MAGIC_BYTES);
        wrong_ver[4] = 0;
        wrong_ver[13] = 36;
        let crc = crc32c(&wrong_ver);
        wrong_ver[32..36].copy_from_slice(&crc.to_le_bytes());
        assert!(Header::from_bytes(&wrong_ver).is_none(), "ver 0 is dropped");
    }

    /// Wire version 2 (REVIEW.md R1 step 2): `is_other_version`
    /// classifies a v1-shaped header with a valid CRC as a peer on
    /// another version (which `from_bytes` still rejects), and says
    /// false for our own version and for garbage (wrong magic, bad
    /// CRC, wrong length).
    #[test]
    fn ver_is_2_and_is_other_version_tells_a_v1_peer_from_garbage() {
        assert_eq!(VER, 2);
        let v1 = Header::new(HeaderSpec {
            ver: 1,
            type_: 1, // HELLO_ACK's type; header.rs stays frame-type-agnostic
            flags: 0,
            length: 85,
            class: 0,
            hlen: 0,
            session_id: 7,
            packet_number: 3,
        });
        let bytes = v1.to_bytes();
        assert!(Header::is_other_version(&bytes), "valid v1 header: another version");
        assert!(Header::from_bytes(&bytes).is_none(), "and from_bytes still rejects it");

        let v2 = Header::new(HeaderSpec {
            ver: VER,
            type_: 2,
            flags: 0,
            length: 85,
            class: 0,
            hlen: 0,
            session_id: 7,
            packet_number: 3,
        });
        assert!(!Header::is_other_version(&v2.to_bytes()), "our own version is not other");

        // Same v1 header with one magic byte flipped: garbage now.
        let mut bad_magic = bytes;
        bad_magic[0] ^= 0xff;
        assert!(!Header::is_other_version(&bad_magic));
        // Same v1 header with the stored CRC broken: garbage.
        let mut bad_crc = bytes;
        bad_crc[35] ^= 0xff;
        assert!(!Header::is_other_version(&bad_crc));
        // Truncated: garbage.
        assert!(!Header::is_other_version(&bytes[..35]));
    }

    #[test]
    fn wrong_crc_is_rejected() {
        let h = Header::new(HeaderSpec {
            ver: VER,
            type_: 2,
            flags: 0,
            length: 128,
            class: 0,
            hlen: 0,
            session_id: 1,
            packet_number: 7,
        });
        let mut bytes = h.to_bytes();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        assert!(Header::from_bytes(&bytes).is_none());
    }
}
