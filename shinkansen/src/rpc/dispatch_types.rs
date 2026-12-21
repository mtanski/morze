//! Core RPC dispatch types: mutability, status codes, replies, events,
//! requests, handler traits, and closure wrappers.

use bytes::Bytes;

/// Whether a request may be safely re-executed if its reply is evicted
/// or lost before delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Mutability {
    /// Read-only / idempotent: the server may re-run the handler on
    /// duplicate or unretained retries and does not retain streamed
    /// reply payloads in the dedup byte budget.
    ReadOnlyIdempotent,
    /// Mutating / non-idempotent: execute at most once inside the
    /// request's deadline.
    Mutating,
}

impl Mutability {
    pub const fn is_idempotent(self) -> bool {
        matches!(self, Self::ReadOnlyIdempotent)
    }
}

/// Reply statuses used on the wire.
pub const STATUS_OK: u8 = 0;
pub const STATUS_ERROR: u8 = 1;
pub const STATUS_UNKNOWN_OP: u8 = 2;

/// Typed wire status codes carried in `Reply::Err` / `Reply::ChunkErr`
/// and the reply header's 16-bit code field.
#[repr(u16)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StatusCode {
    Ok = 0,
    Decode = 0x0FF0,
    Handler = 0x0FF1,
    Overloaded = 0x0FF2,
    ResourceExhausted = 0x0FF3,
    TooLarge = 0x0FF4,
    RepairUnavailable = 0x0FF5,
    Expired = 0x0FF6,
    IdAhead = 0x0FF7,
    NotFound = 0x0FF8,
    EmptyStream = 0x0FF9,
    UnknownOp = 0xFFFF,
}

impl StatusCode {
    pub const fn as_u16(self) -> u16 {
        self as u16
    }
}

impl TryFrom<u16> for StatusCode {
    type Error = u16;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Ok),
            0x0FF0 => Ok(Self::Decode),
            0x0FF1 => Ok(Self::Handler),
            0x0FF2 => Ok(Self::Overloaded),
            0x0FF3 => Ok(Self::ResourceExhausted),
            0x0FF4 => Ok(Self::TooLarge),
            0x0FF5 => Ok(Self::RepairUnavailable),
            0x0FF6 => Ok(Self::Expired),
            0x0FF7 => Ok(Self::IdAhead),
            0x0FF8 => Ok(Self::NotFound),
            0x0FF9 => Ok(Self::EmptyStream),
            0xFFFF => Ok(Self::UnknownOp),
            other => Err(other),
        }
    }
}

/// Code used for replies produced by the server itself (unknown op).
pub const CODE_UNKNOWN_OP: u16 = StatusCode::UnknownOp.as_u16();
/// Server over its per-peer cap: the request is refused, retry later
/// (design.md, N17; the typed layer's range, next to CODE_DECODE).
pub const CODE_RESOURCE_EXHAUSTED: u16 = StatusCode::ResourceExhausted.as_u16();
/// The peer's new-RPC token bucket is empty: retry later. Distinct
/// from RESOURCE_EXHAUSTED, which is a cap on held state.
pub const CODE_OVERLOADED: u16 = StatusCode::Overloaded.as_u16();
/// A streaming reply message's body is larger than the receiver's
/// unit bound: the stream is refused whole instead of being split
/// (protocol.md, section 8.2; the typed layer's range, next to CODE_DECODE).
pub const CODE_TOO_LARGE: u16 = StatusCode::TooLarge.as_u16();
/// The client reported a fragment of a unit the server has released (it released that unit, so by its own account it has it):
/// the stream ends with this error (protocol.md, section 8.5).
pub const CODE_REPAIR_UNAVAILABLE: u16 = StatusCode::RepairUnavailable.as_u16();
/// The request id is below the session's dedup window base AND its
/// deadline has passed: the request is dead -- a late re-send of a
/// dead request. Inside the deadline the answer is never this code
/// (the unretained contract: REPAIR_UNAVAILABLE for a non-idempotent
/// op, a replay or re-run for an idempotent one); after it, expired
/// stays. Re-submit under a fresh id; never a silent re-run
/// (sequential-ids.md).
pub const CODE_ID_EXPIRED: u16 = StatusCode::Expired.as_u16();
/// The request id is at or ahead of the window's far edge: the
/// server parks only ids inside [base, base + WINDOW), so this
/// arrival is refused explicitly rather than held (sequential-ids.md).
pub const CODE_ID_AHEAD: u16 = StatusCode::IdAhead.as_u16();
/// The requested chunk id is not stored (snode get miss). Clients
/// distinguish miss from corruption by this code, not by body bytes.
pub const CODE_NOT_FOUND: u16 = StatusCode::NotFound.as_u16();
/// A streaming handler returned zero messages or a pushed stream closed
/// before sending any message. Distinct from `CODE_UNKNOWN_OP` so clients
/// can tell an empty stream from an unrecognized op tag.
pub const CODE_EMPTY_STREAM: u16 = StatusCode::EmptyStream.as_u16();

/// The reply a handler can send back.
///
/// `Ok` returns the body; `Err` returns a code and a message body, both
/// of which reach the client on the wire. `Chunk` and `ChunkErr` are
/// the messages of a streaming reply (protocol.md, section 8.6): the
/// client delivers each as it arrives, in stream order; the LAST one
/// ends the RPC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Ok { body: Bytes },
    Err { code: u16, message: String },
    /// One streaming message. Never sent on a small RPC.
    Chunk { body: Bytes },
    /// Ends a streaming reply with an error mid-stream; always LAST.
    /// Messages delivered before it stand.
    ChunkErr { code: u16, message: String },
}

impl Reply {
    pub fn ok(body: Vec<u8>) -> Self {
        Reply::Ok { body: Bytes::from(body) }
    }

    /// Owned-body variant from an already-shared `Bytes` (zero-copy
    /// slicing of a larger reply into chunk messages).
    pub fn ok_bytes(body: Bytes) -> Self {
        Reply::Ok { body }
    }

    pub fn err(code: u16, message: &'static str) -> Self {
        Reply::Err {
            code,
            message: message.to_string(),
        }
    }

    /// The owned-message variant, for errors built at runtime
    /// (handler messages, decoded payload text).
    pub fn err_owned(code: u16, message: String) -> Self {
        Reply::Err { code, message }
    }

    pub fn chunk(body: Vec<u8>) -> Self {
        Reply::Chunk { body: Bytes::from(body) }
    }

    /// Shared-body variant (see `ok_bytes`).
    pub fn chunk_bytes(body: Bytes) -> Self {
        Reply::Chunk { body }
    }

    pub fn chunk_err(code: u16, message: &'static str) -> Self {
        Reply::ChunkErr {
            code,
            message: message.to_string(),
        }
    }

    /// The wire status byte for this reply kind.
    pub fn status(&self) -> u8 {
        match self {
            Reply::Ok { .. } | Reply::Chunk { .. } => STATUS_OK,
            Reply::Err { .. } | Reply::ChunkErr { .. } => STATUS_ERROR,
        }
    }

    /// The wire status code for this reply kind (0 on success).
    pub fn code(&self) -> u16 {
        match self {
            Reply::Ok { .. } | Reply::Chunk { .. } => 0,
            Reply::Err { code, .. } | Reply::ChunkErr { code, .. } => *code,
        }
    }

    /// The body carried in a reply (the message for `Err`, the
    /// caller's body for `Ok`).
    pub fn body(&self) -> Vec<u8> {
        match self {
            Reply::Ok { body } | Reply::Chunk { body } => body.to_vec(),
            Reply::Err { message, .. } | Reply::ChunkErr { message, .. } => {
                message.clone().into_bytes()
            }
        }
    }

    /// The body as a borrowed slice where the variant carries one
    /// (`Ok`/`Chunk`). Errors keep going through `body()` -- their
    /// message is not wire-shaped. Send paths use the borrowed form so
    /// a reply body is not copied once more before encoding
    /// (design.md, N20).
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Reply::Ok { body } | Reply::Chunk { body } => Some(&body[..]),
            _ => None,
        }
    }
}

/// The events a caller sees from a session poll.
///
/// Small RPCs complete with `Completed`. Streaming RPCs surface one
/// `StreamChunk` per delivered message (in stream order, as it
/// arrives, before the stream ends) and then one `StreamCompleted`
/// carrying how many messages were delivered. The chunks are not
/// repeated on completion: they were handed over by value as they
/// arrived, and a second copy of the whole stream per RPC was memory
/// the engine does not spend (design.md, N8). A streaming RPC
/// that hits its deadline yields `TimedOut` like a small one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A client request completed with a reply.
    Completed { request_id: u64, reply: Reply },
    /// One message of a streaming reply, delivered in stream order.
    StreamChunk {
        request_id: u64,
        message_seq: u32,
        reply: Reply,
    },
    /// A streaming RPC's LAST message was delivered. `delivered` is
    /// the number of messages the stream surfaced as `StreamChunk`
    /// events, including any final error message.
    StreamCompleted {
        request_id: u64,
        delivered: usize,
    },
    /// A client request whose deadline passed.
    TimedOut { request_id: u64 },
    /// A server request was handled (synchronous).
    Answered { request_id: u64, reply: Reply },
    /// The handshake failed and will not be retried. Emitted exactly
    /// once per dead handshake: a client parks its handshake in a
    /// terminal state (no further HELLO leaves), a server latches the
    /// report per peer. Later datagrams of the dead handshake are
    /// counted as malformed, never as new failures.
    HandshakeFailed { reason: HandshakeReason },
}

/// Why a handshake failed, terminally. One variant today; the point of
/// the enum is that `Event::HandshakeFailed` says WHY the handshake
/// died, so a caller can surface it (an old peer is a deployment error,
/// not a network fault).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandshakeReason {
    /// The peer answered (or offered) with a wire version this build
    /// does not speak: a v1 peer against wire v2 -- the frame-size
    /// negotiation version. The handshake can never complete; retrying
    /// would only loop.
    VersionMismatch,
}

/// The request context passed to a handler: the op, tenant, epoch,
/// request id, deadline and the body it must act on.
#[derive(Clone, Debug)]
pub struct Request<'a> {
    pub op: u8,
    pub flags: u8,
    pub tenant: u64,
    pub epoch: u64,
    pub request_id: u64,
    /// The source peer's key (the session's peer-key hash of the
    /// datagram source): lets a deferred handler tag its
    /// completion for `Session::complete_by_key` without naming
    /// the peer type. 0 in hand-built requests (tests, RpcServer).
    pub peer_key: u64,
    /// Absolute deadline in ms; 0 means no deadline.
    pub deadline_ms: u64,
    /// A slice of the request payload -- the caller owns the memory.
    pub payload: &'a [u8],
    /// Segmented payload (streamed reassembly, multi-fragment):
    /// the body as shared segments instead of one contiguous
    /// slice; `payload` is empty then. Only handlers opting in
    /// via `RpcHandler::wants_segments` receive this.
    pub segments: Option<&'a [bytes::Bytes]>,
}

/// What a handler decides: send a reply now, send a stream of reply
/// messages now (LAST on the final one), or complete later via
/// `Session::complete`.
#[derive(Debug)]
pub enum HandlerOutcome {
    Reply(Reply),
    /// A streaming reply: every message, in order. An empty stream is
    /// refused at the session boundary (a stream with no LAST never
    /// completes).
    Stream(Vec<Reply>),
    /// Incremental server push (protocol.md, section 8.7): the receiving end of a bounded
    /// channel the handler (or a thread it started) sends batches of
    /// messages on. The session drains it into the stream's outbox
    /// as the window allows; a full channel blocks the sender, which
    /// is the backpressure that reaches the producer. The LAST flag
    /// and the end of the stream are the next step.
    StreamPush(std::sync::mpsc::Receiver<Vec<Reply>>),
    Pending,
}

impl From<Reply> for HandlerOutcome {
    fn from(reply: Reply) -> Self {
        HandlerOutcome::Reply(reply)
    }
}

impl From<Vec<Reply>> for HandlerOutcome {
    fn from(replies: Vec<Reply>) -> Self {
        HandlerOutcome::Stream(replies)
    }
}

/// A handler for one op tag. The wire op is a `u8` (0x01 = small,
/// 0x02 = streaming, 0x03 = staged, 0x80+ = app tags).
///
/// The common shape is a closure returning a `Reply`, wrapped by
/// `rpc_op!`. A handler that completes deferred (needs I/O or awaits a
/// third party) implements this trait directly and returns
/// `HandlerOutcome::Pending`; the `Session` then sends the reply via
/// `Session::complete`.
pub trait RpcHandler {
    fn name(&self) -> &'static str;
    fn tag(&self) -> u8;
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome;
    /// Opt in to segmented payload delivery for multi-fragment
    /// streamed reassembly (`Request::segments`): the handler
    /// stages from segments instead of a joined contiguous copy.
    /// Default false (joined contiguous payload).
    fn wants_segments(&self) -> bool {
        false
    }
}

/// The closure wrapper the macro produces.
pub struct OpClosure<F> {
    pub tag: u8,
    pub name: &'static str,
    pub inner: F,
}

impl<F: FnMut(&Request<'_>) -> Reply + Send + 'static> RpcHandler for OpClosure<F> {
    fn name(&self) -> &'static str {
        self.name
    }
    fn tag(&self) -> u8 {
        self.tag
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Reply((self.inner)(req))
    }
}

/// The closure wrapper `streaming_op!` produces: the handler returns
/// every message of the reply stream at once; the session paces them
/// out under the flow window (protocol.md, section 8.6).
pub struct StreamClosure<F> {
    pub tag: u8,
    pub name: &'static str,
    pub inner: F,
}

impl<F: FnMut(&Request<'_>) -> Vec<Reply> + Send + 'static> RpcHandler for StreamClosure<F> {
    fn name(&self) -> &'static str {
        self.name
    }
    fn tag(&self) -> u8 {
        self.tag
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Stream((self.inner)(req))
    }
}
