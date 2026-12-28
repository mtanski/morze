//! Shared non-blocking `dbnode` peer session, `Hello` authentication,
//! streaming reassembly, and timeout/eviction state machine generic over
//! any [`shinkansen::bearer::Bearer<Peer = SocketAddr>`].
//!
//! - [`DbPeerCore<BatchIoUring>`] shares one `MuxBearer<BatchIoUring>` per
//!   address family (one ring and UDP socket across all `dbnode` peers).
//! - [`DbPeerCore<QueueBearer>`] runs pure sans-IO for Tokio and tests.

use std::collections::{HashMap, VecDeque};
#[cfg(feature = "iouring")]
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
#[cfg(not(feature = "iouring"))]
use std::net::SocketAddr;
#[cfg(feature = "iouring")]
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "iouring")]
use laneio::Ring;
use morze_client_core::{now_ms, PollBackoff};
use morzedb_proto::{
    decode_response, encode_request_envelope, ErrorCode, RequestEnvelope, RpcRequest, RpcResponse,
    MAX_FRAME_BYTES, OP_MORZEDB_RPC,
};
#[cfg(feature = "iouring")]
use shinkansen::bearer::BatchIoUring;
use shinkansen::bearer::{Bearer, MuxBearer, QueueBearer};
use shinkansen::client::{Session, SubmitError};
use shinkansen::config::Limits;
use shinkansen::rpc::dispatch::{Event, Mutability, Reply};
use shinkansen::transport::Budget;

use crate::config::duration_to_ms_u64;
use crate::error::DbClientError;
use crate::{DefaultBlockingBearer, RingHandle};

pub(crate) const CLIENT_FRAME_SIZE: usize = 65_507;
pub(crate) const CLIENT_MAX_INFLIGHT: usize = 32;
pub(crate) const CLIENT_DEFAULT_MTU: usize = 4096;

/// Opaque handle returned by [`DbPeerCore::submit`].
pub type DbPeerOpId = u64;

/// Terminal outcome delivered by [`DbPeerCore::poll_into`].
#[derive(Debug)]
pub struct DbPeerCompletion {
    pub op_id: DbPeerOpId,
    pub addr: SocketAddr,
    pub result: Result<RpcResponse, DbClientError>,
}

/// Choose the transport mutability hint for an outgoing [`RpcRequest`].
pub(crate) fn request_mutability(req: &RpcRequest) -> Mutability {
    match req {
        RpcRequest::Health
        | RpcRequest::Query { .. }
        | RpcRequest::SyncRoutes { .. }
        | RpcRequest::ScanRange { .. }
        | RpcRequest::SkipScanPrefixes { .. }
        | RpcRequest::QueryOutbox { .. } => Mutability::ReadOnlyIdempotent,
        RpcRequest::Hello { .. }
        | RpcRequest::Exec { .. }
        | RpcRequest::ExecBatch { .. }
        | RpcRequest::TxBegin { .. }
        | RpcRequest::TxStep { .. }
        | RpcRequest::TxCommit { .. }
        | RpcRequest::TxRollback { .. }
        | RpcRequest::Ddl { .. }
        | RpcRequest::Split { .. }
        | RpcRequest::Compact { .. }
        | RpcRequest::OutboxApply { .. }
        | RpcRequest::TempPin { .. }
        | RpcRequest::Drain { .. } => Mutability::Mutating,
    }
}

/// Encode a [`RpcRequest`] inside a versioned [`RequestEnvelope`] and verify size.
pub(crate) fn encode_rpc_payload(req: &RpcRequest) -> Result<Vec<u8>, DbClientError> {
    let envelope = RequestEnvelope::new(req.clone());
    let payload = encode_request_envelope(&envelope)?;
    if payload.len() > MAX_FRAME_BYTES {
        return Err(DbClientError::InvalidArgument(format!(
            "encoded request length {} exceeds MAX_FRAME_BYTES ({MAX_FRAME_BYTES})",
            payload.len()
        )));
    }
    Ok(payload)
}

fn make_session<B: Bearer<Peer = SocketAddr>>(
    mux: &MuxBearer<B>,
    target: SocketAddr,
    transport_auth_token: Option<&[u8]>,
) -> Session<MuxBearer<B>> {
    let mut session = Session::client(
        mux.slot(),
        Budget::new(CLIENT_MAX_INFLIGHT, CLIENT_DEFAULT_MTU),
        target,
    );
    let limits = Limits {
        max_outstanding_smalls: 256,
        ..Limits::default()
    };
    if limits.validate().is_ok() {
        session.set_limits(limits);
    }
    session.set_auth_token(transport_auth_token.map(|t| t.to_vec()));
    session
}

fn bind_default_mux(
    addr: SocketAddr,
    shared_ring: Option<&RingHandle>,
) -> Result<MuxBearer<DefaultBlockingBearer>, DbClientError> {
    #[cfg(feature = "iouring")]
    {
        let bind_addr = if addr.is_ipv6() {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
        } else {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        };
        let bearer = match shared_ring {
            Some(ring) => BatchIoUring::bind_on_ring(bind_addr, CLIENT_FRAME_SIZE, Arc::clone(ring)),
            None => BatchIoUring::bind(bind_addr, CLIENT_FRAME_SIZE),
        }
        .map_err(|e| DbClientError::Transport(format!("failed to bind UDP socket for {addr}: {e}")))?;
        Ok(MuxBearer::new(bearer))
    }
    #[cfg(not(feature = "iouring"))]
    {
        let _ = shared_ring;
        let bearer = morze_client_core::bind_mux_bearer(addr, CLIENT_FRAME_SIZE)
            .map_err(|e| DbClientError::Transport(format!("failed to bind UDP socket for {addr}: {e}")))?;
        Ok(bearer)
    }
}

enum PeerAuthState {
    Unauthenticated,
    Authenticating { req_id: u64, deadline_ms: u64 },
    Authenticated { expires_at_ms: u64 },
}

struct PeerEntry<B: Bearer<Peer = SocketAddr>> {
    session: Session<B>,
    auth_state: PeerAuthState,
}

impl<B: Bearer<Peer = SocketAddr>> PeerEntry<B> {
    fn new(session: Session<B>) -> Self {
        Self {
            session,
            auth_state: PeerAuthState::Unauthenticated,
        }
    }

    fn is_auth_valid(&self, ts_ms: u64) -> bool {
        match self.auth_state {
            PeerAuthState::Authenticated { expires_at_ms } => {
                expires_at_ms == 0 || ts_ms < expires_at_ms
            }
            _ => false,
        }
    }
}

struct QueuedOp {
    op_id: DbPeerOpId,
    addr: SocketAddr,
    payload: Vec<u8>,
    mutability: Mutability,
    require_auth: bool,
    auth_retried: bool,
    is_explicit_hello: bool,
    timeout: Duration,
    deadline_ms: u64,
}

struct ActiveOp {
    op_id: DbPeerOpId,
    payload: Vec<u8>,
    mutability: Mutability,
    require_auth: bool,
    auth_retried: bool,
    is_explicit_hello: bool,
    timeout: Duration,
    deadline_ms: u64,
    stream_buf: Vec<u8>,
}

/// Shared non-blocking `dbnode` peer core generic over `B`.
pub struct DbPeerCore<B: Bearer<Peer = SocketAddr>> {
    tenant_id: String,
    auth_token: Option<Vec<u8>>,
    transport_auth_token: Option<Vec<u8>>,
    request_timeout: Duration,
    shared_ring: Option<RingHandle>,
    bind_mux:
        Option<fn(SocketAddr, Option<&RingHandle>) -> Result<MuxBearer<B>, DbClientError>>,
    mux_v4: Option<MuxBearer<B>>,
    mux_v6: Option<MuxBearer<B>>,
    peers: HashMap<SocketAddr, PeerEntry<MuxBearer<B>>>,
    queued: VecDeque<QueuedOp>,
    pending: HashMap<(SocketAddr, u64), ActiveOp>,
    ready: VecDeque<DbPeerCompletion>,
    next_op_id: DbPeerOpId,
    peer_addrs_scratch: Vec<SocketAddr>,
    requeue_scratch: Vec<QueuedOp>,
    expired_scratch: Vec<(SocketAddr, u64)>,
    events_scratch: Vec<Event>,
}

impl<B: Bearer<Peer = SocketAddr>> DbPeerCore<B> {
    fn new_inner(
        tenant_id: String,
        auth_token: Option<Vec<u8>>,
        transport_auth_token: Option<Vec<u8>>,
        request_timeout: Duration,
        shared_ring: Option<RingHandle>,
        bind_mux: Option<
            fn(SocketAddr, Option<&RingHandle>) -> Result<MuxBearer<B>, DbClientError>,
        >,
        single_mux: Option<MuxBearer<B>>,
    ) -> Self {
        Self {
            tenant_id,
            auth_token,
            transport_auth_token,
            request_timeout,
            shared_ring,
            bind_mux,
            mux_v4: single_mux,
            mux_v6: None,
            peers: HashMap::new(),
            queued: VecDeque::new(),
            pending: HashMap::new(),
            ready: VecDeque::new(),
            next_op_id: 1,
            peer_addrs_scratch: Vec::new(),
            requeue_scratch: Vec::new(),
            expired_scratch: Vec::new(),
            events_scratch: Vec::new(),
        }
    }

    fn alloc_op_id(&mut self) -> DbPeerOpId {
        let id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1).max(1);
        id
    }

    /// Returns `true` if a live session exists for `addr`.
    pub fn contains(&self, addr: SocketAddr) -> bool {
        self.peers.contains_key(&addr)
    }

    /// Returns `true` if `addr` currently holds a valid authenticated session.
    pub fn is_authenticated(&self, addr: SocketAddr, ts_ms: u64) -> bool {
        self.peers.get(&addr).is_some_and(|p| p.is_auth_valid(ts_ms))
    }

    /// Returns `true` if any operation is queued, in flight, authenticating, or ready.
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
            || !self.queued.is_empty()
            || !self.ready.is_empty()
            || self
                .peers
                .values()
                .any(|p| matches!(p.auth_state, PeerAuthState::Authenticating { .. }))
    }

    /// Earliest deadline (Unix epoch ms) across queued, in-flight, and authenticating work.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        let mut min_dl: Option<u64> = None;
        let mut bump = |dl: u64| {
            min_dl = Some(match min_dl {
                Some(cur) => cur.min(dl),
                None => dl,
            });
        };
        for active in self.pending.values() {
            bump(active.deadline_ms);
        }
        for queued in &self.queued {
            bump(queued.deadline_ms);
        }
        for peer in self.peers.values() {
            if let PeerAuthState::Authenticating { deadline_ms, .. } = peer.auth_state {
                bump(deadline_ms);
            }
        }
        min_dl
    }

    /// Evict the cached session for `addr`.
    pub fn evict(&mut self, addr: SocketAddr) {
        self.peers.remove(&addr);
    }

    /// Enqueue an RPC request using the core's default `request_timeout`.
    pub fn submit(
        &mut self,
        addr: SocketAddr,
        request: &RpcRequest,
        require_auth: bool,
        ts_ms: u64,
    ) -> Result<DbPeerOpId, DbClientError> {
        self.submit_with_timeout(addr, request, require_auth, self.request_timeout, ts_ms)
    }

    /// Enqueue an RPC request with an explicit timeout override.
    pub fn submit_with_timeout(
        &mut self,
        addr: SocketAddr,
        request: &RpcRequest,
        require_auth: bool,
        timeout: Duration,
        ts_ms: u64,
    ) -> Result<DbPeerOpId, DbClientError> {
        let payload = encode_rpc_payload(request)?;
        let timeout_ms = duration_to_ms_u64(timeout).max(1);
        let op_id = self.alloc_op_id();
        let item = QueuedOp {
            op_id,
            addr,
            payload,
            mutability: request_mutability(request),
            require_auth,
            auth_retried: false,
            is_explicit_hello: matches!(request, RpcRequest::Hello { .. }),
            timeout,
            deadline_ms: ts_ms.saturating_add(timeout_ms),
        };
        self.try_submit_op(item, ts_ms);
        Ok(op_id)
    }

    /// Drive one non-blocking poll cycle across all peer sessions and drain
    /// terminal completions into `out`.
    pub fn poll_into(&mut self, ts_ms: u64, out: &mut Vec<DbPeerCompletion>) {
        self.drain_queued(ts_ms);
        let need_resubmit = self.poll_peers(ts_ms);
        if need_resubmit {
            self.drain_queued(ts_ms);
        }
        self.fail_expired(ts_ms);
        out.extend(self.ready.drain(..));
    }

    fn drain_queued(&mut self, ts_ms: u64) {
        let qlen = self.queued.len();
        for _ in 0..qlen {
            let Some(item) = self.queued.pop_front() else {
                break;
            };
            if ts_ms >= item.deadline_ms {
                self.ready.push_back(DbPeerCompletion {
                    op_id: item.op_id,
                    addr: item.addr,
                    result: Err(DbClientError::Timeout(item.timeout)),
                });
                continue;
            }
            self.try_submit_op(item, ts_ms);
        }
    }

    fn ensure_peer(&mut self, addr: SocketAddr) -> Result<(), DbClientError> {
        if self.peers.contains_key(&addr) {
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
            make_session(slot_ref, addr, self.transport_auth_token.as_deref())
        } else {
            let mux = self.mux_v4.as_ref().ok_or_else(|| {
                DbClientError::Transport("peer core mux bearer missing".to_string())
            })?;
            make_session(mux, addr, self.transport_auth_token.as_deref())
        };
        self.peers.insert(addr, PeerEntry::new(session));
        Ok(())
    }

    fn try_submit_op(&mut self, item: QueuedOp, ts_ms: u64) {
        if let Err(err) = self.ensure_peer(item.addr) {
            self.ready.push_back(DbPeerCompletion {
                op_id: item.op_id,
                addr: item.addr,
                result: Err(err),
            });
            return;
        }
        let need_hello = item.require_auth && self.auth_token.is_some();
        let Some(peer) = self.peers.get_mut(&item.addr) else {
            self.ready.push_back(DbPeerCompletion {
                op_id: item.op_id,
                addr: item.addr,
                result: Err(DbClientError::Transport("peer session vanished".to_string())),
            });
            return;
        };

        if need_hello && !peer.is_auth_valid(ts_ms) {
            match &peer.auth_state {
                PeerAuthState::Authenticating { .. } => {
                    self.queued.push_back(item);
                    return;
                }
                PeerAuthState::Unauthenticated | PeerAuthState::Authenticated { .. } => {
                    if !peer.session.established() {
                        self.queued.push_back(item);
                        return;
                    }
                    let hello = RpcRequest::Hello {
                        auth_token: self.auth_token.clone().unwrap_or_default(),
                        tenant_id: self.tenant_id.clone(),
                    };
                    let hello_rem_ms = item.deadline_ms.saturating_sub(ts_ms).max(1);
                    match encode_rpc_payload(&hello) {
                        Ok(payload) => match peer.session.submit(
                            OP_MORZEDB_RPC,
                            0,
                            0,
                            &payload,
                            Mutability::Mutating,
                            hello_rem_ms,
                            ts_ms,
                        ) {
                            Ok(req_id) => {
                                peer.auth_state = PeerAuthState::Authenticating {
                                    req_id,
                                    deadline_ms: ts_ms.saturating_add(hello_rem_ms),
                                };
                                self.queued.push_back(item);
                                return;
                            }
                            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                                self.queued.push_back(item);
                                return;
                            }
                            Err(e) => {
                                self.ready.push_back(DbPeerCompletion {
                                    op_id: item.op_id,
                                    addr: item.addr,
                                    result: Err(DbClientError::Transport(format!(
                                        "hello submit error: {e:?}"
                                    ))),
                                });
                                return;
                            }
                        },
                        Err(err) => {
                            self.ready.push_back(DbPeerCompletion {
                                op_id: item.op_id,
                                addr: item.addr,
                                result: Err(err),
                            });
                            return;
                        }
                    }
                }
            }
        }

        let rem_ms = item.deadline_ms.saturating_sub(ts_ms).max(1);
        match peer.session.submit(
            OP_MORZEDB_RPC,
            0,
            0,
            &item.payload,
            item.mutability,
            rem_ms,
            ts_ms,
        ) {
            Ok(req_id) => {
                self.pending.insert(
                    (item.addr, req_id),
                    ActiveOp {
                        op_id: item.op_id,
                        payload: item.payload,
                        mutability: item.mutability,
                        require_auth: item.require_auth,
                        auth_retried: item.auth_retried,
                        is_explicit_hello: item.is_explicit_hello,
                        timeout: item.timeout,
                        deadline_ms: item.deadline_ms,
                        stream_buf: Vec::new(),
                    },
                );
            }
            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                self.queued.push_back(item);
            }
            Err(e) => {
                self.ready.push_back(DbPeerCompletion {
                    op_id: item.op_id,
                    addr: item.addr,
                    result: Err(DbClientError::Transport(format!("rpc submit error: {e:?}"))),
                });
            }
        }
    }

    fn poll_peers(&mut self, ts_ms: u64) -> bool {
        let mut need_resubmit = false;
        self.peer_addrs_scratch.clear();
        self.peer_addrs_scratch.extend(self.peers.keys().copied());

        let mut idx = 0usize;
        while idx < self.peer_addrs_scratch.len() {
            let addr = self.peer_addrs_scratch[idx];
            idx += 1;

            let mut requeue = std::mem::take(&mut self.requeue_scratch);
            requeue.clear();
            let mut events = std::mem::take(&mut self.events_scratch);
            events.clear();
            let mut evict_err: Option<DbClientError> = None;
            let mut hello_fail_err: Option<DbClientError> = None;

            if let Some(peer) = self.peers.get_mut(&addr) {
                let was_established = peer.session.established();
                peer.session.poll_into(ts_ms, &mut events);
                if !was_established && peer.session.established() {
                    need_resubmit = true;
                }
                let auth_req_id = match peer.auth_state {
                    PeerAuthState::Authenticating { req_id, .. } => Some(req_id),
                    _ => None,
                };
                for ev in events.drain(..) {
                    match ev {
                        Event::Completed { request_id, reply }
                            if auth_req_id == Some(request_id) =>
                        {
                            match reply {
                                Reply::Ok { body } => match decode_response(&body) {
                                    Ok(RpcResponse::Hello {
                                        authenticated: true,
                                        expires_at_ms,
                                        ..
                                    }) => {
                                        peer.auth_state =
                                            PeerAuthState::Authenticated { expires_at_ms };
                                        need_resubmit = true;
                                    }
                                    Ok(RpcResponse::Hello {
                                        authenticated: false,
                                        ..
                                    }) => {
                                        peer.auth_state = PeerAuthState::Unauthenticated;
                                        hello_fail_err = Some(DbClientError::Unauthenticated(
                                            "server rejected Hello handshake".to_string(),
                                        ));
                                    }
                                    Ok(RpcResponse::Error(err)) => {
                                        peer.auth_state = PeerAuthState::Unauthenticated;
                                        hello_fail_err = Some(DbClientError::from_rpc_error(err));
                                    }
                                    Ok(other) => {
                                        peer.auth_state = PeerAuthState::Unauthenticated;
                                        hello_fail_err = Some(DbClientError::Protocol(format!(
                                            "unexpected Hello reply: {other:?}"
                                        )));
                                    }
                                    Err(e) => {
                                        peer.auth_state = PeerAuthState::Unauthenticated;
                                        hello_fail_err = Some(DbClientError::from(e));
                                    }
                                },
                                Reply::Err { code, message } => {
                                    peer.auth_state = PeerAuthState::Unauthenticated;
                                    evict_err = Some(DbClientError::Transport(format!(
                                        "Hello transport error {code}: {message}"
                                    )));
                                }
                                other => {
                                    peer.auth_state = PeerAuthState::Unauthenticated;
                                    evict_err = Some(DbClientError::Protocol(format!(
                                        "unexpected Hello transport reply: {other:?}"
                                    )));
                                }
                            }
                        }
                        Event::Completed { request_id, reply } => {
                            if let Some(active) = self.pending.remove(&(addr, request_id)) {
                                let res = match reply {
                                    Reply::Ok { body } => {
                                        decode_response(&body).map_err(DbClientError::from)
                                    }
                                    Reply::Err { code, message } => {
                                        Err(DbClientError::Transport(format!(
                                            "transport error {code}: {message}"
                                        )))
                                    }
                                    other => Err(DbClientError::Protocol(format!(
                                        "unexpected reply variant: {other:?}"
                                    ))),
                                };
                                match res {
                                    Ok(RpcResponse::Error(ref err))
                                        if err.code == ErrorCode::Unauthenticated
                                            && active.require_auth
                                            && self.auth_token.is_some()
                                            && !active.auth_retried =>
                                    {
                                        if matches!(
                                            peer.auth_state,
                                            PeerAuthState::Authenticated { .. }
                                        ) {
                                            peer.auth_state = PeerAuthState::Unauthenticated;
                                        }
                                        requeue.push(QueuedOp {
                                            op_id: active.op_id,
                                            addr,
                                            payload: active.payload,
                                            mutability: active.mutability,
                                            require_auth: active.require_auth,
                                            auth_retried: true,
                                            is_explicit_hello: active.is_explicit_hello,
                                            timeout: active.timeout,
                                            deadline_ms: active.deadline_ms,
                                        });
                                        need_resubmit = true;
                                    }
                                    Ok(RpcResponse::Hello {
                                        authenticated,
                                        capabilities,
                                        expires_at_ms,
                                    }) if active.is_explicit_hello => {
                                        peer.auth_state = if authenticated {
                                            PeerAuthState::Authenticated { expires_at_ms }
                                        } else {
                                            PeerAuthState::Unauthenticated
                                        };
                                        self.ready.push_back(DbPeerCompletion {
                                            op_id: active.op_id,
                                            addr,
                                            result: Ok(RpcResponse::Hello {
                                                authenticated,
                                                capabilities,
                                                expires_at_ms,
                                            }),
                                        });
                                    }
                                    other => {
                                        self.ready.push_back(DbPeerCompletion {
                                            op_id: active.op_id,
                                            addr,
                                            result: other,
                                        });
                                    }
                                }
                            }
                        }
                        Event::StreamChunk {
                            request_id, reply, ..
                        } => {
                            if let Some(active) = self.pending.get_mut(&(addr, request_id)) {
                                match reply {
                                    Reply::Chunk { body } | Reply::Ok { body } => {
                                        if active.stream_buf.len().saturating_add(body.len())
                                            > MAX_FRAME_BYTES
                                        {
                                            if let Some(dropped) =
                                                self.pending.remove(&(addr, request_id))
                                            {
                                                self.ready.push_back(DbPeerCompletion {
                                                    op_id: dropped.op_id,
                                                    addr,
                                                    result: Err(DbClientError::Protocol(format!(
                                                        "streamed response exceeded MAX_FRAME_BYTES ({MAX_FRAME_BYTES})"
                                                    ))),
                                                });
                                            }
                                        } else {
                                            active.stream_buf.extend_from_slice(&body);
                                        }
                                    }
                                    Reply::ChunkErr { code, message }
                                    | Reply::Err { code, message } => {
                                        if let Some(dropped) =
                                            self.pending.remove(&(addr, request_id))
                                        {
                                            self.ready.push_back(DbPeerCompletion {
                                                op_id: dropped.op_id,
                                                addr,
                                                result: Err(DbClientError::Transport(format!(
                                                    "stream error {code}: {message}"
                                                ))),
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        Event::StreamCompleted { request_id, .. } => {
                            if let Some(active) = self.pending.remove(&(addr, request_id)) {
                                let res = decode_response(&active.stream_buf)
                                    .map_err(DbClientError::from);
                                self.ready.push_back(DbPeerCompletion {
                                    op_id: active.op_id,
                                    addr,
                                    result: res,
                                });
                            }
                        }
                        Event::TimedOut { request_id } => {
                            if auth_req_id == Some(request_id) {
                                evict_err = Some(DbClientError::Timeout(self.request_timeout));
                            } else if let Some(active) = self.pending.remove(&(addr, request_id)) {
                                self.ready.push_back(DbPeerCompletion {
                                    op_id: active.op_id,
                                    addr,
                                    result: Err(DbClientError::Timeout(active.timeout)),
                                });
                            }
                        }
                        Event::HandshakeFailed { reason } => {
                            evict_err = Some(DbClientError::Transport(format!(
                                "shinkansen handshake failed: {reason:?}"
                            )));
                        }
                        _ => {}
                    }
                }
                if let PeerAuthState::Authenticating { deadline_ms, .. } = peer.auth_state {
                    if ts_ms >= deadline_ms {
                        evict_err = Some(DbClientError::Timeout(self.request_timeout));
                    }
                }
            }
            self.events_scratch = events;

            if let Some(err) = hello_fail_err {
                need_resubmit = true;
                let mut i = 0;
                while i < self.queued.len() {
                    if self.queued[i].addr == addr && self.queued[i].require_auth {
                        if let Some(q) = self.queued.remove(i) {
                            self.ready.push_back(DbPeerCompletion {
                                op_id: q.op_id,
                                addr,
                                result: Err(err.clone()),
                            });
                        }
                    } else {
                        i += 1;
                    }
                }
            }

            if let Some(err) = evict_err {
                self.peers.remove(&addr);
                let ready = &mut self.ready;
                self.pending.retain(|&(a, _), active| {
                    if a == addr {
                        ready.push_back(DbPeerCompletion {
                            op_id: active.op_id,
                            addr,
                            result: Err(err.clone()),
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
                            self.ready.push_back(DbPeerCompletion {
                                op_id: q.op_id,
                                addr,
                                result: Err(err.clone()),
                            });
                        }
                    } else {
                        i += 1;
                    }
                }
            }

            for item in requeue.drain(..) {
                self.queued.push_back(item);
            }
            self.requeue_scratch = requeue;
        }

        need_resubmit
    }

    fn fail_expired(&mut self, ts_ms: u64) {
        self.expired_scratch.clear();
        for (&key, active) in &self.pending {
            if ts_ms >= active.deadline_ms {
                self.expired_scratch.push(key);
            }
        }
        let mut idx = 0usize;
        while idx < self.expired_scratch.len() {
            let key = self.expired_scratch[idx];
            idx += 1;
            if let Some(active) = self.pending.remove(&key) {
                self.ready.push_back(DbPeerCompletion {
                    op_id: active.op_id,
                    addr: key.0,
                    result: Err(DbClientError::Timeout(active.timeout)),
                });
            }
        }
    }

    #[cfg(all(test, feature = "fiber"))]
    pub(crate) fn insert_session_for_test(
        &mut self,
        addr: SocketAddr,
        session: Session<MuxBearer<B>>,
    ) {
        self.peers.insert(addr, PeerEntry::new(session));
    }
}

impl DbPeerCore<DefaultBlockingBearer> {
    /// Construct a standalone core using the build's default blocking bearer
    /// (`BatchIoUring` with `feature = "iouring"`, `StdUdpBearer` otherwise).
    pub fn new_default(
        tenant_id: String,
        auth_token: Option<Vec<u8>>,
        transport_auth_token: Option<Vec<u8>>,
        request_timeout: Duration,
    ) -> Self {
        Self::new_inner(
            tenant_id,
            auth_token,
            transport_auth_token,
            request_timeout,
            None,
            Some(bind_default_mux),
            None,
        )
    }

    /// Synchronously submit and poll one RPC using adaptive [`PollBackoff`].
    pub fn call_blocking(
        &mut self,
        addr: SocketAddr,
        request: &RpcRequest,
        timeout: Duration,
        require_auth: bool,
    ) -> Result<RpcResponse, DbClientError> {
        let now = now_ms();
        let target_op = self.submit_with_timeout(addr, request, require_auth, timeout, now)?;
        let deadline_ms = now.saturating_add(duration_to_ms_u64(timeout).max(1));
        let mut backoff = PollBackoff::new();
        let mut out = Vec::new();
        loop {
            let ts = now_ms();
            out.clear();
            self.poll_into(ts, &mut out);
            for comp in out.drain(..) {
                if comp.op_id == target_op {
                    if let Err(ref err) = comp.result {
                        if err.is_session_drop() {
                            self.evict(addr);
                        }
                    }
                    return comp.result;
                }
            }
            if ts >= deadline_ms {
                self.evict(addr);
                return Err(DbClientError::Timeout(timeout));
            }
            let _ = backoff.wait();
        }
    }
}

#[cfg(feature = "iouring")]
impl DbPeerCore<BatchIoUring> {
    /// Construct a standalone `io_uring`-backed core owning one ring per address family.
    pub fn new_iouring(
        tenant_id: String,
        auth_token: Option<Vec<u8>>,
        transport_auth_token: Option<Vec<u8>>,
        request_timeout: Duration,
    ) -> Self {
        Self::new_default(tenant_id, auth_token, transport_auth_token, request_timeout)
    }

    /// Construct an `io_uring`-backed core sharing a caller-owned `Arc<laneio::Ring>`.
    pub fn on_ring(
        ring: Arc<Ring>,
        tenant_id: String,
        auth_token: Option<Vec<u8>>,
        transport_auth_token: Option<Vec<u8>>,
        request_timeout: Duration,
    ) -> Self {
        Self::new_inner(
            tenant_id,
            auth_token,
            transport_auth_token,
            request_timeout,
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

impl DbPeerCore<QueueBearer> {
    /// Construct a pure sans-IO core backed by a single shared [`QueueBearer`].
    pub fn new_sansio(
        tenant_id: String,
        auth_token: Option<Vec<u8>>,
        transport_auth_token: Option<Vec<u8>>,
        request_timeout: Duration,
        max_queue_len: usize,
    ) -> Self {
        let mux = MuxBearer::new(QueueBearer::new(CLIENT_FRAME_SIZE, max_queue_len));
        Self::new_inner(
            tenant_id,
            auth_token,
            transport_auth_token,
            request_timeout,
            None,
            None,
            Some(mux),
        )
    }

    /// Push one inbound UDP datagram received from a socket or test harness.
    pub fn push_rx(&mut self, peer: SocketAddr, data: Vec<u8>) -> bool {
        self.mux_v4
            .as_ref()
            .is_some_and(|m| m.with_inner(|q| q.push_rx(peer, data)))
    }

    /// Pop the oldest outbound UDP datagram produced by the core.
    pub fn pop_tx(&mut self) -> Option<(SocketAddr, Vec<u8>)> {
        self.mux_v4
            .as_ref()
            .and_then(|m| m.with_inner(QueueBearer::pop_tx))
    }

    /// Drain all queued outbound UDP datagrams into `out`.
    pub fn drain_tx(&mut self, out: &mut Vec<(SocketAddr, Vec<u8>)>) {
        if let Some(m) = &self.mux_v4 {
            m.with_inner(|q| q.drain_tx(out));
        }
    }
}
