//! `eventfd` wakeup doorbell, inbound `shinkansen` RPC handler queue, and
//! response framing helpers for `dbnode` lane reactors.

use std::sync::Arc;

pub use laneio::ArmedDoorbell;
use morzedb_proto::{MAX_FRAME_BYTES, OP_MORZEDB_RPC};
pub use reactor::WakeDoorbell;
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_TOO_LARGE};

/// Threshold above which a serialized `morzedb` response is emitted as a
/// `shinkansen` streaming reply (`Reply::chunk` units <= `STREAM_CHUNK_BYTES`).
pub const SINGLE_REPLY_MAX_BYTES: usize = 48 * 1024;

/// Maximum bytes per `Reply::chunk` unit (strictly below `shinkansen`'s 1 MiB unit cap).
pub const STREAM_CHUNK_BYTES: usize = 512 * 1024;

/// Inbound RPC frame delivered by `shinkansen::Session::poll_into`.
pub struct IncomingRpc {
    pub peer_key: u64,
    pub request_id: u64,
    pub payload: Vec<u8>,
}

/// Single-threaded request queue shared strictly between a lane's `RpcHandler`
/// and that same lane's drain loop.
pub type IncomingQueue = reactor::LaneQueue<IncomingRpc>;

/// `shinkansen` handler for [`OP_MORZEDB_RPC`].
///
/// Validates `MAX_FRAME_BYTES` before copying payloads into the lane queue.
pub struct MorzedbRpcHandler {
    pub queue: Arc<IncomingQueue>,
    pub max_queued: usize,
}

impl RpcHandler for MorzedbRpcHandler {
    fn tag(&self) -> u8 {
        OP_MORZEDB_RPC
    }

    fn name(&self) -> &'static str {
        "morzedb_rpc"
    }

    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        if self.max_queued > 0 && self.queue.len() >= self.max_queued {
            return HandlerOutcome::Reply(Reply::err(
                shinkansen::rpc::dispatch::CODE_OVERLOADED,
                "ingress queue full",
            ));
        }
        let total_len = match req.segments {
            Some(segs) => segs.iter().fold(0usize, |acc, s| acc.saturating_add(s.len())),
            None => req.payload.len(),
        };
        if total_len > MAX_FRAME_BYTES {
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_TOO_LARGE,
                format!("frame length {total_len} exceeds MAX_FRAME_BYTES ({MAX_FRAME_BYTES})"),
            ));
        }
        let payload = match req.segments {
            Some(segs) => {
                let mut buf = Vec::with_capacity(total_len);
                for seg in segs {
                    buf.extend_from_slice(seg);
                }
                buf
            }
            None => req.payload.to_vec(),
        };
        self.queue.push(IncomingRpc {
            peer_key: req.peer_key,
            request_id: req.request_id,
            payload,
        });
        HandlerOutcome::Pending
    }
}

/// Convert serialized `morzedb` response bytes into a `shinkansen` [`HandlerOutcome`].
///
/// Frames larger than [`SINGLE_REPLY_MAX_BYTES`] are sliced into
/// [`STREAM_CHUNK_BYTES`] units so up to 4 MiB responses flow cleanly across
/// `shinkansen` streaming.
pub fn bytes_to_handler_outcome(bytes: Vec<u8>) -> HandlerOutcome {
    if bytes.len() <= SINGLE_REPLY_MAX_BYTES {
        return HandlerOutcome::Reply(Reply::ok(bytes));
    }
    let mut chunks = Vec::with_capacity(bytes.len().div_ceil(STREAM_CHUNK_BYTES));
    let shared = bytes::Bytes::from(bytes);
    let mut off = 0usize;
    while off < shared.len() {
        let end = off.saturating_add(STREAM_CHUNK_BYTES).min(shared.len());
        chunks.push(Reply::chunk_bytes(shared.slice(off..end)));
        off = end;
    }
    HandlerOutcome::Stream(chunks)
}
