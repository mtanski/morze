//! The RPC surface: headers, frames and ops.
//!
//! The wire format (docs/network/protocol.md, section 2): a 36-byte
//! common header followed by a frame of one type. Integers are
//! little-endian, as on every machine we run on.

pub mod header;
pub mod frame;
pub mod codec;
pub mod op;
pub mod wire;
pub mod request;
pub mod dispatch;
pub mod capnp;
pub mod typed;
pub mod service;

pub use header::{Header, HeaderSpec, HEADER_LEN, VER, MAGIC_BYTES};
pub use frame::{
    Frame, FRAME_TYPE_DATA, FRAME_TYPE_ACK, FRAME_TYPE_GRANT, FRAME_TYPE_FIN,
    FRAME_TYPE_RESET_STREAM, FRAME_TYPE_PING, FRAME_TYPE_PONG, FRAME_TYPE_GOODBYE,
    FRAME_TYPE_STATELESS_RESET, FRAME_TYPE_HELLO, FRAME_TYPE_HELLO_ACK, FRAME_TYPE_LIMIT,
};
pub use op::Op;
pub use request::{RequestHeader, REQUEST_HEADER_LEN};
pub use dispatch::{
    CODE_EMPTY_STREAM, CODE_UNKNOWN_OP, DedupTable, Event, HandshakeReason, HandlerOutcome,
    InFlight, InFlightTable, Mutability, Reply, Request, RpcHandler, StatusCode,
    STATUS_ERROR, STATUS_UNKNOWN_OP, STATUS_OK, StoredReply,
};

pub use wire::{build_datagram, decode_datagram, encode_datagram};
