//! Shared transport helpers for Morze Shinkansen clients.

use std::io;
use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::{BatchIoUring, Bearer, MuxBearer};
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::config::Limits;
use shinkansen::rpc::dispatch::{Event, Reply};
pub use shinkansen::rpc::dispatch::CODE_NOT_FOUND;
use shinkansen::transport::Budget;
use thiserror::Error;

const STREAM_THRESHOLD: usize = 8192;
const POLL_SPIN_ITERS: usize = 2048;
const POLL_CLOCK_STRIDE: usize = 128;
const POLL_YIELD_ITERS: usize = 64;
const POLL_SLEEP_US: u64 = 50;

/// Coarse, transport-agnostic error classification shared by client crates and
/// language bindings.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    NotFound,
    AlreadyExists,
    Sealed,
    OffsetMismatch,
    Timeout,
    InvalidArg,
    Io,
    Internal,
}

/// Map a transport-level Shinkansen status code to an [`ErrorKind`], if known.
pub fn error_kind_from_status(code: u16) -> Option<ErrorKind> {
    if code == CODE_NOT_FOUND {
        Some(ErrorKind::NotFound)
    } else {
        None
    }
}

/// Adaptive spin/yield/sleep backoff state for Shinkansen polling loops.
#[derive(Clone, Copy, Debug, Default)]
pub struct PollBackoff {
    spin_iters: usize,
    yield_iters: usize,
}

impl PollBackoff {
    pub const fn new() -> Self {
        Self {
            spin_iters: 0,
            yield_iters: 0,
        }
    }

    /// Advance the backoff by one idle poll iteration. Returns `true` when the
    /// caller should refresh its cached clock (i.e. after yielding or sleeping).
    pub fn wait(&mut self) -> bool {
        if self.spin_iters < POLL_SPIN_ITERS {
            self.spin_iters += 1;
            std::hint::spin_loop();
            false
        } else if self.yield_iters < POLL_YIELD_ITERS {
            self.yield_iters += 1;
            std::thread::yield_now();
            true
        } else {
            std::thread::sleep(Duration::from_micros(POLL_SLEEP_US));
            true
        }
    }
}

/// Error returned by [`poll_call`] for a single Shinkansen RPC.
#[derive(Debug, Error)]
pub enum RpcCallError {
    #[error("rpc submit error: {0}")]
    Submit(String),
    #[error("rpc error (code={code:#x}): {message}")]
    Rpc { code: u16, message: String },
    #[error("request timed out after {0} ms")]
    Timeout(u64),
    #[error("handshake failed: {0}")]
    Handshake(String),
    #[error("unexpected reply variant: {0}")]
    UnexpectedReply(&'static str),
}

/// Choose an ephemeral local bind address matching the family and loopback
/// scope of `target`.
pub fn bind_addr_for(target: SocketAddr) -> SocketAddr {
    if target.ip().is_loopback() {
        if target.is_ipv6() {
            "[::1]:0".parse().expect("valid ipv6 loopback")
        } else {
            "127.0.0.1:0".parse().expect("valid ipv4 loopback")
        }
    } else if target.is_ipv6() {
        "[::]:0".parse().expect("valid ipv6 unspecified")
    } else {
        "0.0.0.0:0".parse().expect("valid ipv4 unspecified")
    }
}

/// Bind a [`BatchIoUring`] UDP bearer matching `target` and open a Shinkansen
/// client [`Session`], optionally pinning its target lane.
pub fn open_udp_session(
    target: SocketAddr,
    max_inflight: usize,
    mtu: usize,
    frame_size: usize,
    lane_id: Option<usize>,
) -> io::Result<Session<BatchIoUring>> {
    let bind_addr = bind_addr_for(target);
    let bearer = BatchIoUring::bind(bind_addr, frame_size)?;
    let mut session = Session::client(bearer, Budget::new(max_inflight, mtu), target);
    let mut limits = Limits::default();
    limits.max_outstanding_smalls = 256;
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    if let Some(lane) = lane_id {
        session.set_target_lane(lane);
    }
    Ok(session)
}

/// Bind a shared [`BatchIoUring`] UDP bearer wrapped in a [`MuxBearer`]
/// matching the family and loopback scope of `target`.
pub fn bind_mux_bearer(
    target: SocketAddr,
    frame_size: usize,
) -> io::Result<MuxBearer<BatchIoUring>> {
    let bind_addr = bind_addr_for(target);
    let bearer = BatchIoUring::bind(bind_addr, frame_size)?;
    Ok(MuxBearer::new(bearer))
}

/// Bind a shared [`BatchIoUring`] UDP bearer attached to a caller-owned
/// [`laneio::Ring`] and wrapped in a [`MuxBearer`].
pub fn bind_mux_bearer_on_ring(
    target: SocketAddr,
    frame_size: usize,
    ring: std::sync::Arc<laneio::Ring>,
) -> io::Result<MuxBearer<BatchIoUring>> {
    let bind_addr = bind_addr_for(target);
    let bearer = BatchIoUring::bind_on_ring(bind_addr, frame_size, ring)?;
    Ok(MuxBearer::new(bearer))
}

/// Open a Shinkansen client [`Session`] over a fresh slot of an existing
/// [`MuxBearer`], optionally pinning its target lane.
pub fn open_mux_session(
    mux: &MuxBearer<BatchIoUring>,
    target: SocketAddr,
    max_inflight: usize,
    mtu: usize,
    lane_id: Option<usize>,
) -> Session<MuxBearer<BatchIoUring>> {
    let mut session = Session::client(mux.slot(), Budget::new(max_inflight, mtu), target);
    let mut limits = Limits::default();
    limits.max_outstanding_smalls = 256;
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    if let Some(lane) = lane_id {
        session.set_target_lane(lane);
    }
    session
}

/// Submit a single Shinkansen RPC on `session` and poll until completion,
/// error, or timeout using a spin/yield/sleep backoff loop.
pub fn poll_call<B: Bearer>(
    session: &mut Session<B>,
    op: u8,
    tenant: u64,
    epoch: u64,
    payload: &[u8],
    timeout_ms: u64,
    idempotent: bool,
) -> Result<Vec<u8>, RpcCallError> {
    let is_stream = payload.len() > STREAM_THRESHOLD;
    let mut now = now_ms();
    let deadline_ms = now.saturating_add(timeout_ms);
    let mut req_id: Option<u64> = None;
    let mut stream_buf: Vec<u8> = Vec::new();
    let mut events_scratch: Vec<Event> = Vec::new();
    let mut backoff = PollBackoff::new();
    let mut clock_tick: usize = 0;

    loop {
        if clock_tick == 0 {
            now = now_ms();
        }
        clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);
        if req_id.is_none() {
            let res = if is_stream {
                session.submit_stream_idempotent(
                    op,
                    tenant,
                    epoch,
                    payload,
                    timeout_ms,
                    now,
                    idempotent,
                )
            } else {
                session.submit_small(op, tenant, epoch, payload, timeout_ms, now, idempotent)
            };
            match res {
                Ok(id) => req_id = Some(id),
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                    // Handshake or flow credit may still be settling; poll and retry.
                }
                Err(e) => {
                    return Err(RpcCallError::Submit(format!("{e:?}")));
                }
            }
        }
        session.poll_into(now, &mut events_scratch);
        for event in events_scratch.drain(..) {
            match event {
                Event::Completed { request_id, reply } if Some(request_id) == req_id => {
                    match reply {
                        Reply::Ok { body } => return Ok(body.to_vec()),
                        Reply::Err { code, message } => {
                            return Err(RpcCallError::Rpc { code, message });
                        }
                        Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                            return Err(RpcCallError::UnexpectedReply("chunk"));
                        }
                    }
                }
                Event::StreamChunk {
                    request_id, reply, ..
                } if Some(request_id) == req_id => match reply {
                    Reply::Ok { body } | Reply::Chunk { body } => {
                        stream_buf.extend_from_slice(&body);
                    }
                    Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                        return Err(RpcCallError::Rpc { code, message });
                    }
                },
                Event::StreamCompleted { request_id, .. } if Some(request_id) == req_id => {
                    return Ok(stream_buf);
                }
                Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                    return Err(RpcCallError::Timeout(timeout_ms));
                }
                Event::HandshakeFailed { reason } => {
                    return Err(RpcCallError::Handshake(format!("{reason:?}")));
                }
                _ => {}
            }
        }
        if now >= deadline_ms {
            return Err(RpcCallError::Timeout(timeout_ms));
        }
        if backoff.wait() {
            clock_tick = 0;
        }
    }
}

fn now_ms() -> u64 {
    static BASE: OnceLock<(u64, Instant)> = OnceLock::new();
    let (base_wall_ms, base_mono) = *BASE.get_or_init(|| {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        (wall, Instant::now())
    });
    base_wall_ms.saturating_add(base_mono.elapsed().as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_ms_is_monotonic() {
        let t1 = now_ms();
        std::thread::sleep(Duration::from_millis(2));
        let t2 = now_ms();
        assert!(t2 >= t1);
    }
}
