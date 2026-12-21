//! Operation kinds: small, streaming, staged. A stream is an RPC.

/// Operation kind paired with its wire dispatch tag (from `RequestHeader::op`)
/// so the framing kind and handler tag can never diverge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    /// One request, one frame, one reply. Metadata lookups, commits, heartbeats.
    Small(u8),
    /// One request, a credit-bound stream of reply messages. Chunk reads, listings, map deltas.
    Streaming(u8),
    /// Independent idempotent messages on separate streams.
    Staged(u8),
}

impl Op {
    /// The wire dispatch tag carried in `RequestHeader::op`.
    #[inline]
    pub fn tag(self) -> u8 {
        match self {
            Op::Small(t) | Op::Streaming(t) | Op::Staged(t) => t,
        }
    }

    #[inline]
    pub fn is_small(self) -> bool {
        matches!(self, Op::Small(_))
    }

    #[inline]
    pub fn is_streaming(self) -> bool {
        matches!(self, Op::Streaming(_))
    }
}
