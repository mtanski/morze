//! Shared non-blocking `lfsnode` RPC session, multiplexing, streaming
//! reassembly, and timeout/eviction core generic over
//! [`shinkansen::bearer::Bearer<Peer = SocketAddr>`].
//!
//! - [`LfsRpcCore<BatchIoUring>`] shares one `MuxBearer<BatchIoUring>` per
//!   address family (one ring and UDP socket across all `lfsnode` peers).
//! - [`LfsRpcCore<QueueBearer>`] runs pure sans-IO for Tokio and tests.

use std::collections::{HashMap, VecDeque};
#[cfg(feature = "iouring")]
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
#[cfg(not(feature = "iouring"))]
use std::net::SocketAddr;
#[cfg(feature = "iouring")]
use std::sync::Arc;

#[cfg(feature = "iouring")]
use laneio::Ring;
use morze_client_core::{now_ms, PollBackoff, MAX_STREAM_REPLY_BYTES};
#[cfg(feature = "iouring")]
use shinkansen::bearer::BatchIoUring;
#[cfg(feature = "tokio")]
use shinkansen::bearer::QueueBearer;
use shinkansen::bearer::{Bearer, MuxBearer};
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

use crate::async_helpers::{configure_lfs_session, STREAM_THRESHOLD};
use crate::{
    DefaultBlockingBearer, FsClientError, RingHandle, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, FRAME_SIZE,
};

/// Opaque handle returned by [`LfsRpcCore::submit`].
pub type LfsOpId = u64;

/// Terminal outcome delivered by [`LfsRpcCore::poll_into`].
#[derive(Debug)]
pub struct LfsCompletion {
    pub op_id: LfsOpId,
    pub result: Result<Vec<u8>, FsClientError>,
}

struct QueuedLfsOp {
    op_id: LfsOpId,
    addr: SocketAddr,
    op: u8,
    payload: Vec<u8>,
    deadline_ms: u64,
}

struct ActiveLfsOp {
    op_id: LfsOpId,
    deadline_ms: u64,
    stream_buf: Vec<u8>,
}

fn bind_default_mux(
    addr: SocketAddr,
    shared_ring: Option<&RingHandle>,
) -> Result<MuxBearer<DefaultBlockingBearer>, FsClientError> {
    #[cfg(feature = "iouring")]
    {
        let bind_addr = if addr.is_ipv6() {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
        } else {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        };
        let bearer = match shared_ring {
            Some(ring) => BatchIoUring::bind_on_ring(bind_addr, FRAME_SIZE, Arc::clone(ring))?,
            None => BatchIoUring::bind(bind_addr, FRAME_SIZE)?,
        };
        Ok(MuxBearer::new(bearer))
    }
    #[cfg(not(feature = "iouring"))]
    {
        let _ = shared_ring;
        Ok(morze_client_core::bind_mux_bearer(addr, FRAME_SIZE)?)
    }
}

fn make_session<B: Bearer<Peer = SocketAddr>>(
    mux: &MuxBearer<B>,
    target: SocketAddr,
    auth_token: Option<&[u8]>,
) -> Session<MuxBearer<B>> {
    let mut session = Session::client(
        mux.slot(),
        Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU),
        target,
    );
    configure_lfs_session(&mut session, auth_token);
    session
}

/// Shared non-blocking `lfsnode` RPC core generic over `B`.
pub struct LfsRpcCore<B: Bearer<Peer = SocketAddr>> {
    auth_token: Option<Vec<u8>>,
    timeout_ms: u64,
    shared_ring: Option<RingHandle>,
    bind_mux:
        Option<fn(SocketAddr, Option<&RingHandle>) -> Result<MuxBearer<B>, FsClientError>>,
    mux_v4: Option<MuxBearer<B>>,
    mux_v6: Option<MuxBearer<B>>,
    sessions: HashMap<SocketAddr, Session<MuxBearer<B>>>,
    queued: VecDeque<QueuedLfsOp>,
    pending: HashMap<(SocketAddr, u64), ActiveLfsOp>,
    ready: VecDeque<LfsCompletion>,
    next_op_id: LfsOpId,
    addrs_scratch: Vec<SocketAddr>,
    events_scratch: Vec<Event>,
    expired_addrs_scratch: Vec<SocketAddr>,
}

impl<B: Bearer<Peer = SocketAddr>> LfsRpcCore<B> {
    fn new_inner(
        auth_token: Option<Vec<u8>>,
        timeout_ms: u64,
        shared_ring: Option<RingHandle>,
        bind_mux: Option<
            fn(SocketAddr, Option<&RingHandle>) -> Result<MuxBearer<B>, FsClientError>,
        >,
        single_mux: Option<MuxBearer<B>>,
    ) -> Self {
        Self {
            auth_token,
            timeout_ms,
            shared_ring,
            bind_mux,
            mux_v4: single_mux,
            mux_v6: None,
            sessions: HashMap::new(),
            queued: VecDeque::new(),
            pending: HashMap::new(),
            ready: VecDeque::new(),
            next_op_id: 1,
            addrs_scratch: Vec::new(),
            events_scratch: Vec::new(),
            expired_addrs_scratch: Vec::new(),
        }
    }

    fn alloc_op_id(&mut self) -> LfsOpId {
        let id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1).max(1);
        id
    }

    /// Override the per-RPC timeout in milliseconds.
    pub fn set_timeout_ms(&mut self, timeout_ms: u64) {
        self.timeout_ms = timeout_ms;
    }

    /// Returns `true` if a live session exists for `addr`.
    #[cfg(test)]
    pub(crate) fn contains(&self, addr: SocketAddr) -> bool {
        self.sessions.contains_key(&addr)
    }

    /// Returns `true` if any operation is queued, in flight, or ready.
    #[cfg(feature = "tokio")]
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty() || !self.queued.is_empty() || !self.ready.is_empty()
    }

    /// Enqueue an `lfsnode` RPC and immediately attempt submission.
    pub fn submit(&mut self, addr: SocketAddr, op: u8, payload: Vec<u8>, ts_ms: u64) -> LfsOpId {
        let op_id = self.alloc_op_id();
        let item = QueuedLfsOp {
            op_id,
            addr,
            op,
            payload,
            deadline_ms: ts_ms.saturating_add(self.timeout_ms),
        };
        self.try_submit(item, ts_ms);
        op_id
    }

    /// Drive one non-blocking poll cycle across all sessions and drain
    /// terminal completions into `out`.
    pub fn poll_into(&mut self, ts_ms: u64, out: &mut Vec<LfsCompletion>) {
        self.drain_queued(ts_ms);
        self.poll_sessions(ts_ms);
        self.fail_expired(ts_ms);
        out.extend(self.ready.drain(..));
    }

    /// Evict the cached session for `addr`, failing any pending or queued ops
    /// with `err`.
    pub fn evict_session(&mut self, addr: SocketAddr, err: FsClientError) {
        self.sessions.remove(&addr);
        let ready = &mut self.ready;
        self.pending.retain(|&(a, _), active| {
            if a == addr {
                ready.push_back(LfsCompletion {
                    op_id: active.op_id,
                    result: Err(clone_evict_err(&err)),
                });
                false
            } else {
                true
            }
        });
        let mut i = 0;
        while i < self.queued.len() {
            if self.queued[i].addr == addr {
                if let Some(q) = self.queued.remove(i) {
                    self.ready.push_back(LfsCompletion {
                        op_id: q.op_id,
                        result: Err(clone_evict_err(&err)),
                    });
                }
            } else {
                i += 1;
            }
        }
    }

    fn ensure_session(&mut self, addr: SocketAddr) -> Result<(), FsClientError> {
        if self.sessions.contains_key(&addr) {
            return Ok(());
        }
        let session = if let Some(bind_fn) = self.bind_mux {
            let slot_ref = if addr.is_ipv6() {
                if self.mux_v6.is_none() {
                    self.mux_v6 = Some(bind_fn(addr, self.shared_ring.as_ref())?);
                }
                self.mux_v6.as_ref().expect("mux_v6 initialized")
            } else {
                if self.mux_v4.is_none() {
                    self.mux_v4 = Some(bind_fn(addr, self.shared_ring.as_ref())?);
                }
                self.mux_v4.as_ref().expect("mux_v4 initialized")
            };
            make_session(slot_ref, addr, self.auth_token.as_deref())
        } else {
            let mux = self
                .mux_v4
                .as_ref()
                .ok_or_else(|| FsClientError::Submit("lfs mux bearer missing".to_string()))?;
            make_session(mux, addr, self.auth_token.as_deref())
        };
        self.sessions.insert(addr, session);
        Ok(())
    }

    fn drain_queued(&mut self, ts_ms: u64) {
        let qlen = self.queued.len();
        for _ in 0..qlen {
            let Some(item) = self.queued.pop_front() else {
                break;
            };
            if ts_ms >= item.deadline_ms {
                let addr = item.addr;
                self.ready.push_back(LfsCompletion {
                    op_id: item.op_id,
                    result: Err(FsClientError::Timeout(self.timeout_ms)),
                });
                if self.sessions.get(&addr).is_some_and(|s| !s.established()) {
                    self.evict_session(addr, FsClientError::Timeout(self.timeout_ms));
                }
                continue;
            }
            self.try_submit(item, ts_ms);
        }
    }

    fn try_submit(&mut self, item: QueuedLfsOp, ts_ms: u64) {
        if let Err(err) = self.ensure_session(item.addr) {
            self.ready.push_back(LfsCompletion {
                op_id: item.op_id,
                result: Err(err),
            });
            return;
        }
        let session = self
            .sessions
            .get_mut(&item.addr)
            .expect("lfs session initialized");
        let res = if item.payload.len() > STREAM_THRESHOLD {
            session.submit_stream_idempotent(
                item.op,
                0,
                0,
                &item.payload,
                self.timeout_ms,
                ts_ms,
                false,
            )
        } else {
            session.submit_small(item.op, 0, 0, &item.payload, self.timeout_ms, ts_ms, false)
        };
        match res {
            Ok(req_id) => {
                self.pending.insert(
                    (item.addr, req_id),
                    ActiveLfsOp {
                        op_id: item.op_id,
                        deadline_ms: item.deadline_ms,
                        stream_buf: Vec::new(),
                    },
                );
            }
            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                self.queued.push_back(item);
            }
            Err(e) => {
                self.ready.push_back(LfsCompletion {
                    op_id: item.op_id,
                    result: Err(FsClientError::Submit(format!("{e:?}"))),
                });
            }
        }
    }

    fn poll_sessions(&mut self, ts_ms: u64) {
        self.addrs_scratch.clear();
        self.addrs_scratch.extend(self.sessions.keys().copied());

        let mut idx = 0usize;
        while idx < self.addrs_scratch.len() {
            let addr = self.addrs_scratch[idx];
            idx += 1;

            let mut events = std::mem::take(&mut self.events_scratch);
            events.clear();
            let mut evict_err: Option<FsClientError> = None;

            if let Some(session) = self.sessions.get_mut(&addr) {
                session.poll_into(ts_ms, &mut events);
            }
            for event in events.drain(..) {
                match event {
                    Event::Completed { request_id, reply } => {
                        if let Some(active) = self.pending.remove(&(addr, request_id)) {
                            let res = match reply {
                                Reply::Ok { body } => Ok(body.to_vec()),
                                Reply::Err { code, message } => {
                                    Err(FsClientError::Rpc { code, message })
                                }
                                Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                    Err(FsClientError::UnexpectedReply("chunk"))
                                }
                            };
                            self.ready.push_back(LfsCompletion {
                                op_id: active.op_id,
                                result: res,
                            });
                        }
                    }
                    Event::StreamChunk {
                        request_id, reply, ..
                    } => {
                        let key = (addr, request_id);
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                if let Some(active) = self.pending.get_mut(&key) {
                                    if active.stream_buf.len().saturating_add(body.len())
                                        > MAX_STREAM_REPLY_BYTES
                                    {
                                        if let Some(dropped) = self.pending.remove(&key) {
                                            self.ready.push_back(LfsCompletion {
                                                op_id: dropped.op_id,
                                                result: Err(FsClientError::Protocol(format!(
                                                    "streamed response exceeded MAX_STREAM_REPLY_BYTES ({MAX_STREAM_REPLY_BYTES})"
                                                ))),
                                            });
                                        }
                                    } else {
                                        active.stream_buf.extend_from_slice(&body);
                                    }
                                }
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                if let Some(active) = self.pending.remove(&key) {
                                    self.ready.push_back(LfsCompletion {
                                        op_id: active.op_id,
                                        result: Err(FsClientError::Rpc { code, message }),
                                    });
                                }
                            }
                        }
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        if let Some(active) = self.pending.remove(&(addr, request_id)) {
                            self.ready.push_back(LfsCompletion {
                                op_id: active.op_id,
                                result: Ok(active.stream_buf),
                            });
                        }
                    }
                    Event::TimedOut { request_id, .. } => {
                        if let Some(active) = self.pending.remove(&(addr, request_id)) {
                            self.ready.push_back(LfsCompletion {
                                op_id: active.op_id,
                                result: Err(FsClientError::Timeout(self.timeout_ms)),
                            });
                        }
                        evict_err = Some(FsClientError::Timeout(self.timeout_ms));
                    }
                    Event::HandshakeFailed { reason } => {
                        evict_err = Some(FsClientError::Handshake(format!("{reason:?}")));
                    }
                    _ => {}
                }
            }
            self.events_scratch = events;

            if let Some(err) = evict_err {
                self.evict_session(addr, err);
            }
        }
    }

    fn fail_expired(&mut self, ts_ms: u64) {
        self.expired_addrs_scratch.clear();
        for (&(addr, _), active) in &self.pending {
            if ts_ms >= active.deadline_ms && !self.expired_addrs_scratch.contains(&addr) {
                self.expired_addrs_scratch.push(addr);
            }
        }
        let mut idx = 0usize;
        while idx < self.expired_addrs_scratch.len() {
            let addr = self.expired_addrs_scratch[idx];
            idx += 1;
            self.evict_session(addr, FsClientError::Timeout(self.timeout_ms));
        }
    }
}

fn clone_evict_err(err: &FsClientError) -> FsClientError {
    match err {
        FsClientError::Timeout(ms) => FsClientError::Timeout(*ms),
        FsClientError::Handshake(msg) => FsClientError::Handshake(msg.clone()),
        other => FsClientError::Submit(other.to_string()),
    }
}

impl LfsRpcCore<DefaultBlockingBearer> {
    /// Construct a standalone core using the build's default blocking bearer
    /// (`BatchIoUring` with `feature = "iouring"`, `StdUdpBearer` otherwise).
    pub fn new_default(auth_token: Option<Vec<u8>>, timeout_ms: u64) -> Self {
        Self::new_inner(auth_token, timeout_ms, None, Some(bind_default_mux), None)
    }

    /// Synchronously submit and poll one RPC using adaptive [`PollBackoff`].
    pub fn call_blocking(
        &mut self,
        addr: SocketAddr,
        op: u8,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, FsClientError> {
        let now = now_ms();
        let target_op = self.submit(addr, op, payload, now);
        let deadline_ms = now.saturating_add(self.timeout_ms);
        let mut backoff = PollBackoff::new();
        let mut out = Vec::new();
        loop {
            let ts = now_ms();
            out.clear();
            self.poll_into(ts, &mut out);
            for comp in out.drain(..) {
                if comp.op_id == target_op {
                    return comp.result;
                }
            }
            if ts >= deadline_ms {
                self.evict_session(addr, FsClientError::Timeout(self.timeout_ms));
                return Err(FsClientError::Timeout(self.timeout_ms));
            }
            let _ = backoff.wait();
        }
    }
}

#[cfg(feature = "iouring")]
impl LfsRpcCore<BatchIoUring> {
    /// Construct a standalone `io_uring`-backed core owning one ring per address family.
    pub fn new_iouring(auth_token: Option<Vec<u8>>, timeout_ms: u64) -> Self {
        Self::new_default(auth_token, timeout_ms)
    }

    /// Construct an `io_uring`-backed core sharing a caller-owned `Arc<laneio::Ring>`.
    pub fn on_ring(ring: Arc<Ring>, auth_token: Option<Vec<u8>>, timeout_ms: u64) -> Self {
        Self::new_inner(
            auth_token,
            timeout_ms,
            Some(ring),
            Some(bind_default_mux),
            None,
        )
    }

    /// Wait on the shared [`laneio::Ring`] if attached via [`Self::on_ring`].
    pub fn wait_on_ring(&self, min_complete: u32, timeout_us: u64) -> std::io::Result<usize> {
        match &self.shared_ring {
            Some(ring) => ring.wait(min_complete, timeout_us),
            None => Ok(0),
        }
    }
}

#[cfg(feature = "tokio")]
impl LfsRpcCore<QueueBearer> {
    /// Construct a pure sans-IO core backed by a single shared [`QueueBearer`].
    pub fn new_sansio(
        auth_token: Option<Vec<u8>>,
        timeout_ms: u64,
        max_queue_len: usize,
    ) -> Self {
        let mux = MuxBearer::new(QueueBearer::new(FRAME_SIZE, max_queue_len));
        Self::new_inner(auth_token, timeout_ms, None, None, Some(mux))
    }

    /// Push one inbound UDP datagram received from a socket or test harness.
    pub fn push_rx(&mut self, peer: SocketAddr, data: Vec<u8>) -> bool {
        self.mux_v4
            .as_ref()
            .is_some_and(|m| m.with_inner(|q| q.push_rx(peer, data)))
    }

    /// Drain all queued outbound UDP datagrams into `out`.
    pub fn drain_tx(&mut self, out: &mut Vec<(SocketAddr, Vec<u8>)>) {
        if let Some(m) = &self.mux_v4 {
            m.with_inner(|q| q.drain_tx(out));
        }
    }
}
