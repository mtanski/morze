//! The 64-byte RPC request header (docs/network/design.md, N7).
//!
//! Every request begins with this header followed by the body, which
//! travels as the payload of one or more DATA frames. Integers are
//! little-endian. All fields are present on the wire even when unused;
//! that keeps a parser dumb and lets new fields land without a
//! version change.
//!
//! Layout (64 bytes):
//!   0   op           u8     Small=1, Streaming=2, Staged=3, app tags >= 0x80
//!   1   flags     u8      (bit 0: echo; bit 1: reply expected;
//!                         bit 2: IDEMPOTENT -- the server may re-run
//!                         this op when a replay window has evicted or
//!                         cannot serve it; duplicate arrivals re-run
//!                         instead of replaying, and the stored reply
//!                         is replaced. sequential-ids.md.)
//!   2   reserved   u16    must be zero
//!   4   tenant     u64    tenant id
//!   12  epoch      u64    epoch of the request
//!   20  request_id [16]   session(4) seq(4) reserved(8) -- sequential
//!                         ids; session is server-assigned at HELLO,
//!                         seq is the client's per-session counter
//!                         (../network/sequential-ids.md)
//!   36  deadline   u64    absolute deadline in ms (0 = none)
//!   44  length    u32     // payload length in bytes
//!   48  digest    [u8;16] // Replay resume point (protocol.md, section 6): for a retransmitted streaming request, a u64 LE in the first 8 bytes = how many units the client has delivered; zero on a first request and on small requests. Nothing else uses this field.
//!   64  total

use zerocopy::little_endian::{U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

pub const REQUEST_HEADER_LEN: usize = 64;

/// On-wire representation of the 64-byte RPC request header (little-endian, unaligned).
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned, Clone, Copy)]
#[repr(C)]
struct WireRequestHeader {
    op: u8,
    flags: u8,
    reserved: [u8; 2],
    tenant: U64,
    epoch: U64,
    /// Low 8 bytes carry session(4) + seq(4); trailing 8 bytes are reserved zero.
    request_id: U64,
    request_id_reserved: [u8; 8],
    deadline_ms: U64,
    length: U32,
    digest: [u8; 16],
}

const _: () = assert!(std::mem::size_of::<WireRequestHeader>() == REQUEST_HEADER_LEN);

/// The request header carried inside the first DATA payload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestHeader {
    pub op: u8,
    pub flags: u8,
    pub tenant: u64,
    pub epoch: u64,
    pub request_id: u64,
    pub deadline_ms: u64,
    pub length: u32,
    pub digest: [u8; 16],
}

impl RequestHeader {
    /// Flag bit 2: the op is idempotent -- duplicates re-run instead
    /// of replaying (../network/sequential-ids.md).
    pub const FLAG_IDEMPOTENT: u8 = 0x04;
    /// Flag bit 3: the client did not send an explicit pre-GRANT
    /// frame (small-framed request that may still receive a streamed
    /// reply). If the server streams the reply and has no early GRANT,
    /// it seeds an initial grant and the client registers stream
    /// receive state lazily on the first `CLASS_BLK` reply packet.
    pub const FLAG_IMPLICIT_GRANT: u8 = 0x08;
    /// `op` is the wire op tag (small=1, streaming=2, staged=3; ops
    /// registered above that range by the caller).
    pub fn new(op: u8, tenant: u64, epoch: u64, request_id: u64, deadline_ms: u64, length: u32, digest: [u8; 16]) -> Self {
        Self {
            op,
            flags: 0,
            tenant,
            epoch,
            request_id,
            deadline_ms,
            length,
            digest,
        }
    }

    /// The resume point of a replayed streaming request: how many
    /// units the client has delivered (protocol.md, section 6). A u64 little-endian in
    /// the first 8 bytes of the formerly unused 16-byte field; zero
    /// on a first request.
    pub fn resume_point(&self) -> u64 {
        let mut b = [0u8; 8];
        b.copy_from_slice(&self.digest[..8]);
        u64::from_le_bytes(b)
    }

    /// Write the resume point (the other 8 bytes stay zero).
    /// Mark the op idempotent: duplicates re-run instead of replaying
    /// (../network/sequential-ids.md). The caller sets it once at header build.
    pub fn set_idempotent(&mut self) {
        self.flags |= Self::FLAG_IDEMPOTENT;
    }

    /// Whether the header declares the op idempotent.
    pub fn idempotent(&self) -> bool {
        self.flags & Self::FLAG_IDEMPOTENT != 0
    }

    /// Mark the request as expecting an implicit initial grant if the
    /// server chooses to stream its reply.
    pub fn set_implicit_grant(&mut self) {
        self.flags |= Self::FLAG_IMPLICIT_GRANT;
    }

    /// Whether the header opts into an implicit initial grant.
    pub fn implicit_grant(&self) -> bool {
        self.flags & Self::FLAG_IMPLICIT_GRANT != 0
    }

    pub fn set_resume_point(&mut self, r: u64) {
        self.digest = [0u8; 16];
        self.digest[..8].copy_from_slice(&r.to_le_bytes());
    }

    pub fn encode(&self, out: &mut Vec<u8>) -> usize {
        let wire = WireRequestHeader {
            op: self.op,
            flags: self.flags,
            reserved: [0u8; 2],
            tenant: U64::new(self.tenant),
            epoch: U64::new(self.epoch),
            request_id: U64::new(self.request_id),
            request_id_reserved: [0u8; 8],
            deadline_ms: U64::new(self.deadline_ms),
            length: U32::new(self.length),
            digest: self.digest,
        };
        out.clear();
        out.extend_from_slice(wire.as_bytes());
        debug_assert_eq!(out.len(), REQUEST_HEADER_LEN);
        out.len()
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (wire, _) = WireRequestHeader::ref_from_prefix(bytes).ok()?;
        Some(Self {
            op: wire.op,
            flags: wire.flags,
            tenant: wire.tenant.get(),
            epoch: wire.epoch.get(),
            request_id: wire.request_id.get(),
            deadline_ms: wire.deadline_ms.get(),
            length: wire.length.get(),
            digest: wire.digest,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let mut payload = Vec::new();
        let h = RequestHeader {
            op: 1,
            flags: 0x02,
            tenant: 0xdeadbeef,
            epoch: 7,
            request_id: 0x0123_4567,
            deadline_ms: 5000,
            length: 123,
            digest: [42u8; 16],
        };
        let n = h.encode(&mut payload);
        assert_eq!(n, 64);
        let parsed = RequestHeader::decode(&payload).expect("parses");
        assert_eq!(parsed.op, 1);
        assert_eq!(parsed.flags, 0x02);
        assert_eq!(parsed.tenant, 0xdeadbeef);
        assert_eq!(parsed.epoch, 7);
        assert_eq!(parsed.request_id, 0x0123_4567);
        assert_eq!(parsed.deadline_ms, 5000);
        assert_eq!(parsed.length, 123);
        assert_eq!(parsed.digest, [42u8; 16]);
    }

    #[test]
    fn short_input_rejected() {
        assert!(RequestHeader::decode(&[0u8; 32]).is_none());
    }
}
