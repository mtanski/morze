//! The fiber path for the ops: one op rewritten as a fiber, the
//! proof of the reactor crate's stackful-fiber chunk.
//!
//! The point: business logic (disk ops) reads as straight-line code
//! with `?` on send -- build the reply frame, `api.send(peer, frame)?`
//! -- while the lane reactor still owns batching: the send suspends,
//! the bridge collects it into the round's batch, one syscall
//! takes the batch out.
//!
//! The wire format is the existing handler path's, byte for byte: the
//! reply encoders here are the same bytes `build_server`'s handlers
//! return inside `Reply::ok` (see the put/get encoders and
//! `snode/tests/fiber_ops.rs`, the equivalence gate).
//!
//! Put (op 0x10): reply body `b"ok"`.
//! Get (op 0x11): reply body is the payload itself; a miss is an
//! Err reply (`CODE_NOT_FOUND`) on the handler path. The fiber
//! send API has no error reply, so the demo encodes a miss as an
//! empty body (demo chunks are never empty).

use std::collections::HashMap;
use std::net::SocketAddr;

use shinkansen::reactor::{FiberApi, FiberStop};

use crate::LaneCell;

/// The put reply body, exactly what the 0x10 handler returns in
/// `Reply::ok`.
pub fn put_reply_frame() -> Vec<u8> {
    b"ok".to_vec()
}

/// The get reply body for a stored chunk: the payload itself,
/// exactly what the 0x11 handler returns in `Reply::ok`.
pub fn get_found_frame(payload: &[u8]) -> Vec<u8> {
    payload.to_vec()
}

/// The get reply body for a miss in the fiber demo: empty (the
/// handler path answers Err `CODE_NOT_FOUND`; see module docs).
pub fn get_miss_frame() -> Vec<u8> {
    Vec::new()
}

/// The put op (0x10) as a fiber: encode the put reply frame, hand
/// it to the lane's wire. The `?` is the lane-shutdown path: a
/// `FiberStop` propagates and the body returns early.
pub fn put_fiber(
    api: &FiberApi<'_>,
    peer: SocketAddr,
    _key: Vec<u8>,
    _value: Vec<u8>,
) -> Result<(), FiberStop> {
    // The handler stores then answers; the store itself is the
    // caller's (the fiber is the reply half -- see the test, which
    // stores through the same LaneCell first).
    let frame = put_reply_frame();
    api.send(peer, frame)?;
    Ok(())
}

/// The get op (0x11) as a fiber: look the chunk up in the lane's
/// store, encode the reply (found or miss exactly as the handler
/// path does), hand it to the lane's wire.
pub fn get_fiber(
    api: &FiberApi<'_>,
    peer: SocketAddr,
    key: Vec<u8>,
    store: &LaneCell<HashMap<Vec<u8>, Vec<u8>>>,
) -> Result<(), FiberStop> {
    let frame = match store.get().get(&key) {
        Some(payload) => get_found_frame(payload),
        None => get_miss_frame(),
    };
    api.send(peer, frame)?;
    Ok(())
}
