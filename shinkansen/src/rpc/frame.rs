//! Frames: the typed message the header carries. The body is opaque to
//! this crate; this file defines the fixed part of every frame.

/// Maximum allowed length in bytes of the handshake authentication token
/// carried in `Frame::Hello`. Enforced before allocating on decode.
pub const MAX_HELLO_AUTH_TOKEN_BYTES: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    /// 36-byte fixed body + auth_token bytes: nonce(8) versions(2)
    /// features(8) max_message(4) frame_size(4) time(8)
    /// auth_token_len(2) auth_token(auth_token_len). Sent by a client
    /// session on first poll and retried every 100 ms until HELLO_ACK
    /// assigns a session (protocol.md, section 5). `frame_size` is the
    /// client's preferred frame size in bytes (its path-MTU-derived
    /// `frame_bytes()`; REVIEW.md R1 step 2, wire v2), not a raw
    /// bearer packet cap; the server negotiates the min of the two
    /// offers. Valid range 1024..=64512, else the HELLO is
    /// malformed. `auth_token` is verified once during the handshake
    /// when the server configures a token (zero per-op overhead).
    Hello {
        nonce: u64,
        versions: u16,
        features: u64,
        max_message: u32,
        frame_size: u32,
        time: u64,
        auth_token: Vec<u8>,
    },
    /// 53-byte body: session_id(8) version(1) features(8)
    /// initial_packet_number(8) time(8) reset_token(16)
    /// frame_size(4). Sent by a server session in answer to HELLO:
    /// idempotent per (peer, nonce) via the allocation cache.
    /// `frame_size` (REVIEW.md R1 step 2, wire v2) is the negotiated
    /// frame size in bytes -- the min of the client's HELLO offer and
    /// the server's own -- in 1024..=64512; the client refuses an ACK
    /// naming more than it asked.
    HelloAck {
        session_id: u64,
        version: u8,
        features: u64,
        initial_packet_number: u64,
        time: u64,
        reset_token: u128,
        /// The negotiated frame size in bytes (wire v2, REVIEW.md R1
        /// step 2): the min of the two peers' offers.
        frame_size: u32,
    },
    Data {
        stream_id: u32,
        message_seq: u32,
        offset: u32,
        size: u32,
        /// flag bits: 1 = FIRST, 2 = LAST, 4 = UNIT_END
        flags: u8,
    },
    Ack {
        credits: u32,
        /// The request id the ACK is scoped to (one streaming RPC).
        request_id: u64,
        /// The largest packet number the receiver has seen on the flow
        /// (64-bit since wire v2).
        largest: u64,
        /// The (gap, run) pairs naming acked packets, lowest first.
        ranges: Vec<(u8, u8)>,
    },
    /// A grant of units for one streaming RPC, from the client to the
    /// server, with piggybacked fragment reports and the client's
    /// released frontier. This is the client's only stream-control
    /// frame: the frontier advance that a separate CREDIT frame used
    /// to carry rides here (protocol.md, section 8.3).
    Grant {
        request_id: u64,
        /// The first unit the server may now send. Ignored when
        /// `n_units == 0` (a pure release; senders put
        /// `released_to + 1` here by convention).
        first_unit: u32,
        /// How many units, starting at `first_unit` (1..=1024), or 0
        /// for a pure release carrying only the frontier (the final
        /// release at stream completion).
        n_units: u16,
        /// 0 = UDP (a count; the engine places frames), 1 = RDMA.
        grant_kind: u8,
        /// Piggybacked reports: `reports[i]` is the bitmap of unit
        /// `rpt_first_unit + i`. Bit k SET means step k of the unit --
        /// 16 KiB (`REPAIR_STEP_BYTES`) -- is fully held: every byte
        /// of the step has arrived (REVIEW.md R1 step 4, decision D6;
        /// protocol.md, section 8.3). A held step frees the pieces
        /// fully inside it; a piece overlapping any clear step is
        /// re-sent whole.
        rpt_first_unit: u32,
        reports: Vec<(u32, u64)>,
        /// The highest unit the client application has delivered
        /// (0 = none yet). The server releases every unit at or
        /// below this frontier from its retention ring.
        released_to: u32,
    },
    /// The receiver's step reports for one streaming RPC: for each
    /// unit listed, bit k SET = step k of the unit -- 16 KiB
    /// (`REPAIR_STEP_BYTES`) -- is fully held (every byte of the step
    /// arrived); a bitmap that is not full IS the repair request
    /// (REVIEW.md R1 step 4, decision D6). Sent by the client to the
    /// server on the latency class.
    Report {
        request_id: u64,
        /// (unit_seq, bitmap) pairs; the bitmap is 64 bits on the
        /// wire: bit k names step k of the unit, 16 KiB
        /// (`REPAIR_STEP_BYTES`) -- REVIEW.md R1 step 4, decision D6
        /// (protocol.md, section 8.5).
        reports: Vec<(u32, u64)>,
    },
    /// The receiver's resend request for the latency class (RFC 9002
    /// section 7 + eRPC's receiver-driven recovery): the client has
    /// seen replies up to `have_packet` and expected next to hear
    /// `first_packet ..= last_packet`, which have been silent for
    /// longer than a resend interval. The server answers from its
    /// in-flight table (or its dedup table, for requests it already
    /// completed) without waiting for its own PTO: recovery time
    /// drops from RTO-bounded to RTT-bounded.
    Resend {
        /// The reply stream the gap is in (the client's request id).
        request_id: u64,
        /// The largest reply packet the client has already seen (0
        /// when it has heard nothing yet).
        have_packet: u64,
        /// The first packet number the client wants re-sent.
        first_packet: u64,
        /// The last packet number the client wants re-sent
        /// (inclusive, saturating window: at most 32 packets per
        /// RESEND, matching the report count cap).
        last_packet: u64,
    },
    /// The receiver's advertised outstanding limit for the latency
    /// class (design.md, N24, Homa's receiver-owned control): the
    /// limit changed to `max_outstanding_smalls`; the client parks
    /// `submit_small` against it. One u64 body. Changes are rare
    /// (the policy is stepped with hysteresis), so a frame per
    /// change is cheap.
    Limit {
        max_outstanding_smalls: u64,
    },
    /// Server -> client, streamed-request assembly coverage:
    /// bit `i` set means the assembly holds the full
    /// `REPAIR_STEP_BYTES` (16 KiB) step `i` of the request payload
    /// (REVIEW.md R1 step 4, decision D6: repair is in bytes, not
    /// frames).
    /// Sent in answer to a duplicate fragment (the client's
    /// repair probe): the client then re-sends only the
    /// uncovered units instead of the whole payload. 16-byte
    /// body: request_id(8) bitmap(8).
    AsmReport {
        request_id: u64,
        bitmap: u64,
    },
    Fin {
        stream_id: u32,
    },
    ResetStream {
        stream_id: u32,
    },
    Goodbye,
    StatelessReset,
    Ping { nonce: u64 },
    Pong { nonce: u64 },
}

/// The wire type of each frame.
pub const FRAME_TYPE_HELLO: u8 = 0;
pub const FRAME_TYPE_HELLO_ACK: u8 = 1;
pub const FRAME_TYPE_DATA: u8 = 2;
pub const FRAME_TYPE_ACK: u8 = 3;
pub const FRAME_TYPE_GRANT: u8 = 4;
// Type 5 was CREDIT; deleted when the release frontier folded into
// GRANT (protocol.md, section 8.3). Reserved, never reused.
pub const FRAME_TYPE_PING: u8 = 6;
pub const FRAME_TYPE_PONG: u8 = 7;
pub const FRAME_TYPE_FIN: u8 = 8;
pub const FRAME_TYPE_RESET_STREAM: u8 = 9;
pub const FRAME_TYPE_GOODBYE: u8 = 10;
pub const FRAME_TYPE_STATELESS_RESET: u8 = 11;
pub const FRAME_TYPE_REPORT: u8 = 12;
pub const FRAME_TYPE_RESEND: u8 = 13;
/// The receiver's advertised outstanding limit for the latency class
/// (design.md, N24): the limit changed; here is the new one. The
/// client obeys -- no congestion inference.
pub const FRAME_TYPE_LIMIT: u8 = 14;
/// Server -> client assembly coverage report (see `Frame::AsmReport`).
/// Type 5 is the retired CREDIT (never reused); 15 is the next free.
pub const FRAME_TYPE_ASM_REPORT: u8 = 15;

impl Frame {
    pub fn frame_type(&self) -> u8 {
        match self {
            Frame::Hello { .. } => FRAME_TYPE_HELLO,
            Frame::HelloAck { .. } => FRAME_TYPE_HELLO_ACK,
            Frame::Data { .. } => FRAME_TYPE_DATA,
            Frame::Ack { .. } => FRAME_TYPE_ACK,
            Frame::Grant { .. } => FRAME_TYPE_GRANT,
            Frame::Report { .. } => FRAME_TYPE_REPORT,
            Frame::Resend { .. } => FRAME_TYPE_RESEND,
            Frame::Limit { .. } => FRAME_TYPE_LIMIT,
            Frame::AsmReport { .. } => FRAME_TYPE_ASM_REPORT,
            Frame::Fin { .. } => FRAME_TYPE_FIN,
            Frame::ResetStream { .. } => FRAME_TYPE_RESET_STREAM,
            Frame::Goodbye => FRAME_TYPE_GOODBYE,
            Frame::StatelessReset => FRAME_TYPE_STATELESS_RESET,
            Frame::Ping { .. } => FRAME_TYPE_PING,
            Frame::Pong { .. } => FRAME_TYPE_PONG,
        }
    }
}
