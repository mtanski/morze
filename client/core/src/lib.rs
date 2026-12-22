//! Shared transport helpers for Morze Shinkansen clients.

use std::io::{self, Read};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::{Bearer, MuxBearer};
#[cfg(feature = "iouring")]
pub type DefaultBlockingBearer = shinkansen::bearer::BatchIoUring;
#[cfg(not(feature = "iouring"))]
pub type DefaultBlockingBearer = shinkansen::bearer::StdUdpBearer;
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::config::Limits;
pub use shinkansen::rpc::dispatch::{CODE_NOT_FOUND, CODE_TOO_LARGE};
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;
use thiserror::Error;

const STREAM_THRESHOLD: usize = 8192;
/// Maximum total bytes buffered for a single streamed RPC reply in [`poll_call`].
pub const MAX_STREAM_REPLY_BYTES: usize = 32 * 1024 * 1024;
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

/// Bind a [`DefaultBlockingBearer`] UDP bearer matching `target` and open a Shinkansen
/// client [`Session`], optionally pinning its target lane.
pub fn open_udp_session(
    target: SocketAddr,
    max_inflight: usize,
    mtu: usize,
    frame_size: usize,
    lane_id: Option<usize>,
) -> io::Result<Session<DefaultBlockingBearer>> {
    let bind_addr = bind_addr_for(target);
    let bearer = DefaultBlockingBearer::bind(bind_addr, frame_size)?;
    let mut session = Session::client(bearer, Budget::new(max_inflight, mtu), target);
    let limits = Limits {
        max_outstanding_smalls: 256,
        ..Limits::default()
    };
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    if let Some(lane) = lane_id {
        session.set_target_lane(lane);
    }
    Ok(session)
}

/// Bind a shared [`DefaultBlockingBearer`] UDP bearer wrapped in a [`MuxBearer`]
/// matching the family and loopback scope of `target`.
pub fn bind_mux_bearer(
    target: SocketAddr,
    frame_size: usize,
) -> io::Result<MuxBearer<DefaultBlockingBearer>> {
    let bind_addr = bind_addr_for(target);
    let bearer = DefaultBlockingBearer::bind(bind_addr, frame_size)?;
    Ok(MuxBearer::new(bearer))
}

/// Bind a shared [`shinkansen::bearer::BatchIoUring`] UDP bearer attached to a caller-owned
/// [`laneio::Ring`] and wrapped in a [`MuxBearer`].
#[cfg(feature = "iouring")]
pub fn bind_mux_bearer_on_ring(
    target: SocketAddr,
    frame_size: usize,
    ring: std::sync::Arc<laneio::Ring>,
) -> io::Result<MuxBearer<shinkansen::bearer::BatchIoUring>> {
    let bind_addr = bind_addr_for(target);
    let bearer = shinkansen::bearer::BatchIoUring::bind_on_ring(bind_addr, frame_size, ring)?;
    Ok(MuxBearer::new(bearer))
}

/// Open a Shinkansen client [`Session`] over a fresh slot of an existing
/// [`MuxBearer`], optionally pinning its target lane.
pub fn open_mux_session(
    mux: &MuxBearer<DefaultBlockingBearer>,
    target: SocketAddr,
    max_inflight: usize,
    mtu: usize,
    lane_id: Option<usize>,
) -> Session<MuxBearer<DefaultBlockingBearer>> {
    let mut session = Session::client(mux.slot(), Budget::new(max_inflight, mtu), target);
    let limits = Limits {
        max_outstanding_smalls: 256,
        ..Limits::default()
    };
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    if let Some(lane) = lane_id {
        session.set_target_lane(lane);
    }
    session
}

fn append_stream_chunk(
    stream_buf: &mut Vec<u8>,
    body: &[u8],
    max_bytes: usize,
) -> Result<(), RpcCallError> {
    if stream_buf.len().saturating_add(body.len()) > max_bytes {
        return Err(RpcCallError::Rpc {
            code: CODE_TOO_LARGE,
            message: format!("stream reply exceeded MAX_STREAM_REPLY_BYTES ({max_bytes})"),
        });
    }
    stream_buf.extend_from_slice(body);
    Ok(())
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
                        append_stream_chunk(&mut stream_buf, &body, MAX_STREAM_REPLY_BYTES)?;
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

/// Process-monotonic clock in milliseconds (always `>= 1`).
///
/// Anchored once to Unix epoch milliseconds on first call and then driven
/// strictly by `std::time::Instant` so NTP or wall-clock adjustments cannot
/// stall or prematurely expire in-flight deadlines, while staying in the same
/// millisecond epoch domain as `cnode`'s Shinkansen server clock.
pub fn now_ms() -> u64 {
    static MONO_ORIGIN: OnceLock<(u64, Instant)> = OnceLock::new();
    let (base_wall_ms, origin) = *MONO_ORIGIN.get_or_init(|| (unix_now_ms().max(1), Instant::now()));
    base_wall_ms.saturating_add(origin.elapsed().as_millis() as u64)
}

/// Current Unix epoch time in milliseconds.
///
/// Use this strictly for wall-clock `lease_until_ms` arguments sent to `cnode`
/// (`register_node`, `heartbeat`, `acquire_lease`) and lease expiry checks.
pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

/// Mint a random non-zero 128-bit client identifier for exact-once proposal
/// deduplication and instance entropy. Reads from `/dev/urandom` with a
/// pid/timestamp/counter fallback.
pub fn mint_client_id() -> u128 {
    static FALLBACK_ID_COUNTER: AtomicU64 = AtomicU64::new(1);
    let mut buf = [0u8; 16];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        if f.read_exact(&mut buf).is_ok() {
            let id = u128::from_le_bytes(buf);
            if id != 0 {
                return id;
            }
        }
    }
    let pid = u128::from(std::process::id());
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = u128::from(FALLBACK_ID_COUNTER.fetch_add(1, Ordering::Relaxed));
    let mixed = nanos ^ pid.rotate_left(32) ^ seq.rotate_left(64);
    if mixed == 0 {
        1
    } else {
        mixed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_ms_is_strictly_positive_and_monotonic() {
        let t1 = now_ms();
        assert!(t1 >= 1);
        std::thread::sleep(Duration::from_millis(2));
        let t2 = now_ms();
        assert!(t2 >= t1);
    }

    #[test]
    fn unix_now_ms_returns_plausible_epoch() {
        // 2020-01-01T00:00:00Z in milliseconds.
        const MIN_PLAUSIBLE_EPOCH_MS: u64 = 1_577_836_800_000;
        let ts = unix_now_ms();
        assert!(ts >= MIN_PLAUSIBLE_EPOCH_MS, "unexpected unix_now_ms: {ts}");
    }

    #[test]
    fn mint_client_id_is_nonzero_and_distinct() {
        let a = mint_client_id();
        let b = mint_client_id();
        assert_ne!(a, 0);
        assert_ne!(b, 0);
        assert_ne!(a, b);
    }

    #[test]
    fn stream_reply_buffer_rejects_oversized_chunk_before_extend() {
        let mut buf = Vec::new();
        append_stream_chunk(&mut buf, b"abcd", 6).unwrap();
        assert_eq!(buf, b"abcd");

        let err = append_stream_chunk(&mut buf, b"efg", 6).unwrap_err();
        assert!(matches!(err, RpcCallError::Rpc { code, .. } if code == CODE_TOO_LARGE));
        assert_eq!(buf, b"abcd");

        append_stream_chunk(&mut buf, b"ef", 6).unwrap();
        assert_eq!(buf, b"abcdef");
    }
}
