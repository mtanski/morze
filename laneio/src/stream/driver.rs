//! Single-owner `io_uring` TCP stream driver ([`TcpStreamDriver`]).
//!
//! Centralizes token allocation, accept/connect/send/recv/close retries on
//! SQ-full and `-EINTR`, partial send loops, `ASYNC_CANCEL` retries, and safe
//! `Drop` draining/quarantine in one audited place.

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, IntoRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::stream::{
    ConnConfig, DrainReport, ListenerConfig, TcpConnId, TcpEvent, TcpListenerId, TcpOwnerTag,
    TcpStreamOp,
};
use crate::tcp::{SockAddrStorage, TcpCompletion, TcpSource, TCP_TOKEN_MASK};
use crate::Ring;

const DROP_CANCEL_DEADLINE: Duration = Duration::from_secs(1);
const DROP_CANCEL_MAX_ATTEMPTS: u32 = 1024;
const DROP_EMPTY_WAIT_LIMIT: u32 = 20;
const DROP_WAIT_TIMEOUT_US: u64 = 50_000;
const ACCEPT_EMFILE_BACKOFF: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenKind {
    Accept(TcpListenerId),
    Connect(TcpConnId),
    Send(TcpConnId),
    Recv(TcpConnId),
    RawOp(TcpConnId),
    Close(TcpConnId),
    CloseOrphanFd,
    Cancel,
}

struct ListenerSlot {
    fd: OwnedFd,
    cfg: ListenerConfig,
    accept_token: Option<u64>,
    accept_pending: bool,
    accept_cancel_queued: bool,
    accept_backoff_until: Option<Instant>,
    closing: bool,
}

struct ConnSlot {
    owner: TcpOwnerTag,
    /// Owned fd until moved into a `Close` SQE (or synchronously closed/quarantined).
    fd: Option<OwnedFd>,
    raw_fd: RawFd,
    recv_buf_len: usize,
    /// Heap-pinned address for `io_uring::opcode::Connect`.
    connect_addr: Option<Box<SockAddrStorage>>,
    /// Lazily allocated heap-pinned buffer for managed `arm_recv`.
    recv_buf: Option<Box<[u8]>>,
    /// Owned outbound buffer for managed `send_all`, kept unmoved until send finishes.
    send_buf: Vec<u8>,
    send_pos: usize,

    connect_token: Option<u64>,
    send_token: Option<u64>,
    recv_token: Option<u64>,
    raw_token: Option<u64>,
    close_token: Option<u64>,

    connect_pending: bool,
    send_pending: bool,
    recv_pending: bool,

    connect_cancel_queued: bool,
    send_cancel_queued: bool,
    recv_cancel_queued: bool,
    raw_cancel_queued: bool,

    closing: bool,
    closed_emitted: bool,
    close_err: Option<io::Error>,
}

impl ConnSlot {
    fn has_active_io(&self) -> bool {
        self.connect_token.is_some()
            || self.send_token.is_some()
            || self.recv_token.is_some()
            || self.raw_token.is_some()
    }

    fn clear_pending_on_close(&mut self) {
        self.connect_pending = false;
        self.send_pending = false;
        self.recv_pending = false;
    }
}

/// Single-owner, zero-lock `io_uring` TCP stream driver multiplexing listeners,
/// outbound connections, managed owned-buffer streams, and raw fiber streams
/// over one [`TcpSource`].
pub struct TcpStreamDriver {
    tcp: TcpSource,
    owns_ring: bool,
    listeners: HashMap<TcpListenerId, ListenerSlot>,
    conns: HashMap<TcpConnId, ConnSlot>,
    tokens: HashMap<u64, TokenKind>,
    pending_closes: Vec<RawFd>,
    next_listener_id: u64,
    next_conn_id: u64,
    next_token: u64,
    drained: bool,
    cqe_scratch: Vec<TcpCompletion>,
    listener_ids_scratch: Vec<TcpListenerId>,
    conn_ids_scratch: Vec<TcpConnId>,
}

impl TcpStreamDriver {
    /// Create a standalone `TcpStreamDriver` owning a new `io_uring` [`Ring`].
    pub fn new(sq_entries: u32, cq_entries: u32) -> io::Result<Self> {
        let ring = Arc::new(Ring::new(sq_entries, cq_entries)?);
        Ok(Self::from_source(TcpSource::new(ring), true))
    }

    /// Attach a `TcpStreamDriver` to a shared lane [`Ring`].
    ///
    /// The lane loop is responsible for calling `Ring::wait` and parking CQEs
    /// by domain; `poll_into` drains only parked `DOMAIN_TCP` completions.
    pub fn on_ring(ring: Arc<Ring>) -> Self {
        Self::from_source(TcpSource::new(ring), false)
    }

    /// Construct a `TcpStreamDriver` from an existing [`TcpSource`].
    ///
    /// Pass `owns_ring = true` only when this driver is the sole consumer of
    /// the ring's completion queue.
    pub fn from_source(tcp: TcpSource, owns_ring: bool) -> Self {
        Self {
            tcp,
            owns_ring,
            listeners: HashMap::new(),
            conns: HashMap::new(),
            tokens: HashMap::new(),
            pending_closes: Vec::new(),
            next_listener_id: 1,
            next_conn_id: 1,
            next_token: 1,
            drained: false,
            cqe_scratch: Vec::new(),
            listener_ids_scratch: Vec::new(),
            conn_ids_scratch: Vec::new(),
        }
    }

    /// Borrow the underlying [`Ring`].
    #[inline]
    pub fn ring(&self) -> &Arc<Ring> {
        self.tcp.ring()
    }

    /// Borrow the underlying [`TcpSource`].
    #[inline]
    pub fn tcp(&self) -> &TcpSource {
        &self.tcp
    }

    /// Number of currently tracked connections (including closing ones awaiting reap).
    #[inline]
    pub fn active_conns(&self) -> usize {
        self.conns.len()
    }

    /// Number of registered listeners.
    #[inline]
    pub fn listener_count(&self) -> usize {
        self.listeners.len()
    }

    /// Returns `true` if any connection, listener accept, or deferred close is active.
    #[inline]
    pub fn has_pending(&self) -> bool {
        !self.tokens.is_empty()
            || !self.pending_closes.is_empty()
            || self.conns.values().any(|c| {
                c.closing || c.connect_pending || c.send_pending || c.recv_pending
            })
            || self.listeners.values().any(|l| l.accept_pending)
    }

    /// Return the raw file descriptor for `conn`, if still owned and not closing.
    #[inline]
    pub fn conn_fd(&self, conn: TcpConnId) -> Option<RawFd> {
        self.conns.get(&conn).and_then(|c| {
            if c.closing {
                None
            } else {
                c.fd.as_ref().map(AsRawFd::as_raw_fd)
            }
        })
    }

    /// Zero-copy borrow of the bytes received by the most recent
    /// [`TcpEvent::Recv`] for `conn`.
    ///
    /// Returns `None` if a managed `recv` SQE is currently in flight (to prevent
    /// aliasing memory the kernel may write to). Valid until the caller invokes
    /// [`TcpStreamDriver::arm_recv`] or [`TcpStreamDriver::close`] for `conn`.
    #[inline]
    pub fn recv_slice(&self, conn: TcpConnId, len: usize) -> Option<&[u8]> {
        let slot = self.conns.get(&conn)?;
        if slot.recv_token.is_some() {
            return None;
        }
        let buf = slot.recv_buf.as_deref()?;
        Some(&buf[..len.min(buf.len())])
    }

    /// Bind an `SO_REUSEPORT` TCP listener on `addr` and register it.
    pub fn bind_reuseport(
        &mut self,
        addr: SocketAddr,
        backlog: i32,
        cfg: ListenerConfig,
    ) -> io::Result<TcpListenerId> {
        if self.drained {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "tcp stream driver is shut down",
            ));
        }
        let fd = TcpSource::bind_reuseport(addr, backlog)?;
        Ok(self.add_listener(fd, cfg))
    }

    /// Register an already-bound listening socket.
    ///
    /// Panics if called after [`TcpStreamDriver::shutdown_and_drain`].
    pub fn add_listener(&mut self, fd: OwnedFd, cfg: ListenerConfig) -> TcpListenerId {
        assert!(
            !self.drained,
            "TcpStreamDriver::add_listener called after shutdown_and_drain"
        );
        let id = TcpListenerId(self.next_listener_id);
        self.next_listener_id = self.next_listener_id.wrapping_add(1).max(1);
        self.listeners.insert(
            id,
            ListenerSlot {
                fd,
                cfg,
                accept_token: None,
                accept_pending: true,
                accept_cancel_queued: false,
                accept_backoff_until: None,
                closing: false,
            },
        );
        self.try_arm_listener(id);
        id
    }

    /// Ensure `accept4` is armed on every registered listener.
    pub fn arm_accepts(&mut self) {
        self.listener_ids_scratch.clear();
        for (&id, slot) in &self.listeners {
            if !slot.closing && slot.accept_token.is_none() {
                self.listener_ids_scratch.push(id);
            }
        }
        let mut i = 0;
        while i < self.listener_ids_scratch.len() {
            let id = self.listener_ids_scratch[i];
            i += 1;
            self.try_arm_listener(id);
        }
    }

    /// Stop accepting on `listener` and cancel any in-flight accept SQE.
    pub fn remove_listener(&mut self, listener: TcpListenerId) {
        let (accept_tok, already_queued) = {
            let Some(slot) = self.listeners.get_mut(&listener) else {
                return;
            };
            slot.closing = true;
            slot.accept_pending = false;
            (slot.accept_token, slot.accept_cancel_queued)
        };
        if let Some(target_tok) = accept_tok {
            if !already_queued {
                let ctok = self.alloc_token();
                if self.tcp.queue_cancel(target_tok, ctok) {
                    self.tokens.insert(ctok, TokenKind::Cancel);
                    if let Some(slot) = self.listeners.get_mut(&listener) {
                        slot.accept_cancel_queued = true;
                    }
                }
            }
            // Keep listener in map until accept CQE reaps (retried in retry_pending_ops if SQ full).
        } else if let Some(removed) = self.listeners.remove(&listener) {
            let raw = removed.fd.into_raw_fd();
            self.queue_orphan_close(raw);
        }
    }

    /// Initiate a non-blocking `io_uring` `connect` to `addr`.
    ///
    /// Emits [`TcpEvent::Connected`] or [`TcpEvent::ConnectFailed`].
    pub fn connect(&mut self, addr: SocketAddr, cfg: ConnConfig) -> io::Result<TcpConnId> {
        if self.drained {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "tcp stream driver is shut down",
            ));
        }
        let fd = TcpSource::socket_nonblocking_tcp(addr)?;
        let raw_fd = fd.as_raw_fd();
        let storage = Box::new(SockAddrStorage::from_socket_addr(addr));
        let conn_id = self.alloc_conn_id();
        self.conns.insert(
            conn_id,
            ConnSlot {
                owner: cfg.owner,
                fd: Some(fd),
                raw_fd,
                recv_buf_len: cfg.recv_buf_len,
                connect_addr: Some(storage),
                recv_buf: None,
                send_buf: Vec::new(),
                send_pos: 0,
                connect_token: None,
                send_token: None,
                recv_token: None,
                raw_token: None,
                close_token: None,
                connect_pending: true,
                send_pending: false,
                recv_pending: false,
                connect_cancel_queued: false,
                send_cancel_queued: false,
                recv_cancel_queued: false,
                raw_cancel_queued: false,
                closing: false,
                closed_emitted: false,
                close_err: None,
            },
        );
        self.try_queue_connect(conn_id);
        Ok(conn_id)
    }

    /// Attach an already-connected `OwnedFd` to this driver.
    ///
    /// Panics if called after [`TcpStreamDriver::shutdown_and_drain`].
    pub fn attach_fd(&mut self, fd: OwnedFd, cfg: ConnConfig) -> TcpConnId {
        assert!(
            !self.drained,
            "TcpStreamDriver::attach_fd called after shutdown_and_drain"
        );
        let raw_fd = fd.as_raw_fd();
        let conn_id = self.alloc_conn_id();
        self.conns.insert(
            conn_id,
            ConnSlot {
                owner: cfg.owner,
                fd: Some(fd),
                raw_fd,
                recv_buf_len: cfg.recv_buf_len,
                connect_addr: None,
                recv_buf: None,
                send_buf: Vec::new(),
                send_pos: 0,
                connect_token: None,
                send_token: None,
                recv_token: None,
                raw_token: None,
                close_token: None,
                connect_pending: false,
                send_pending: false,
                recv_pending: false,
                connect_cancel_queued: false,
                send_cancel_queued: false,
                recv_cancel_queued: false,
                raw_cancel_queued: false,
                closing: false,
                closed_emitted: false,
                close_err: None,
            },
        );
        conn_id
    }

    /// Returns `true` if `conn` is open, connected, and ready to accept a
    /// managed [`TcpStreamDriver::send_all`] call without returning `WouldBlock`.
    #[inline]
    pub fn can_send(&self, conn: TcpConnId) -> bool {
        self.conns.get(&conn).is_some_and(|s| {
            !s.closing
                && s.connect_token.is_none()
                && !s.connect_pending
                && s.send_token.is_none()
                && !s.send_pending
                && s.raw_token.is_none()
        })
    }

    /// Queue a managed `send_all` on `conn`.
    ///
    /// Handles partial sends, `-EINTR`, and SQ-full retries automatically,
    /// emitting [`TcpEvent::SendDone`] once all bytes are sent or
    /// [`TcpEvent::SendFailed`] on error. Passing an empty `Vec` is a no-op
    /// and does not emit `SendDone`.
    pub fn send_all(&mut self, conn: TcpConnId, bytes: Vec<u8>) -> io::Result<()> {
        if self.drained {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "tcp stream driver is shut down",
            ));
        }
        let Some(slot) = self.conns.get_mut(&conn) else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "unknown tcp connection",
            ));
        };
        if slot.closing {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "tcp connection is closing",
            ));
        }
        if slot.connect_token.is_some() || slot.connect_pending {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "tcp connection has not finished connecting",
            ));
        }
        if slot.send_token.is_some() || slot.send_pending || slot.raw_token.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "tcp connection already has a send in flight",
            ));
        }
        if bytes.is_empty() {
            return Ok(());
        }
        slot.send_buf = bytes;
        slot.send_pos = 0;
        slot.send_pending = true;
        self.try_queue_send(conn);
        Ok(())
    }

    /// Arm a managed `recv` on `conn`, lazily allocating its buffer on first use.
    ///
    /// Emits [`TcpEvent::Recv`] (read via [`TcpStreamDriver::recv_slice`]) or
    /// [`TcpEvent::Closed`].
    pub fn arm_recv(&mut self, conn: TcpConnId) -> io::Result<()> {
        if self.drained {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "tcp stream driver is shut down",
            ));
        }
        let Some(slot) = self.conns.get_mut(&conn) else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "unknown tcp connection",
            ));
        };
        if slot.closing {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "tcp connection is closing",
            ));
        }
        if slot.connect_token.is_some() || slot.connect_pending {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "tcp connection has not finished connecting",
            ));
        }
        if slot.raw_token.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot arm managed recv while raw fiber op is in flight",
            ));
        }
        if slot.recv_token.is_some() || slot.recv_pending {
            return Ok(());
        }
        if slot.recv_buf_len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "connection configured with recv_buf_len == 0",
            ));
        }
        if slot.recv_buf.is_none() {
            slot.recv_buf = Some(vec![0u8; slot.recv_buf_len].into_boxed_slice());
        }
        slot.recv_pending = true;
        self.try_queue_recv(conn);
        Ok(())
    }

    /// Submit a zero-copy raw fiber operation (`Recv`/`Send`/`Close`) on `conn`.
    ///
    /// On `TcpStreamOp::Recv` or `TcpStreamOp::Send`, returns `true` if queued.
    /// If the SQ is full, the driver is drained, or the connection is
    /// invalid/closing/busy/connecting, initiates `close` and returns `false`.
    /// On `TcpStreamOp::Close`, initiates `close` and returns `true`.
    ///
    /// # Safety
    ///
    /// - For `Recv { ptr, len }` and `Send { ptr, len }`, `ptr` must remain
    ///   valid, unmoved, and properly writable/readable (no aliasing `&mut`)
    ///   until the matching [`TcpEvent::RawOpDone`] arrives (or the connection
    ///   is quarantined via [`TcpStreamDriver::shutdown_and_drain`]).
    pub unsafe fn submit_raw_op(&mut self, conn: TcpConnId, op: TcpStreamOp) -> bool {
        if self.drained {
            return false;
        }
        match op {
            TcpStreamOp::Close => {
                self.close(conn);
                true
            }
            TcpStreamOp::Recv { ptr, len } => {
                let Some(slot) = self.conns.get_mut(&conn) else {
                    return false;
                };
                if slot.closing
                    || slot.connect_token.is_some()
                    || slot.connect_pending
                    || slot.raw_token.is_some()
                    || slot.recv_token.is_some()
                    || slot.recv_pending
                    || slot.send_token.is_some()
                    || slot.send_pending
                {
                    self.close(conn);
                    return false;
                }
                let fd = slot.raw_fd;
                let tok = self.alloc_token();
                let queued = unsafe { self.tcp.queue_recv(fd, ptr, len, tok) }
                    || (self.flush_sq_once()
                        && unsafe { self.tcp.queue_recv(fd, ptr, len, tok) });
                if queued {
                    self.tokens.insert(tok, TokenKind::RawOp(conn));
                    let slot = self.conns.get_mut(&conn).expect("conn exists");
                    slot.raw_token = Some(tok);
                    slot.raw_cancel_queued = false;
                    true
                } else {
                    self.close(conn);
                    false
                }
            }
            TcpStreamOp::Send { ptr, len } => {
                let Some(slot) = self.conns.get_mut(&conn) else {
                    return false;
                };
                if slot.closing
                    || slot.connect_token.is_some()
                    || slot.connect_pending
                    || slot.raw_token.is_some()
                    || slot.recv_token.is_some()
                    || slot.recv_pending
                    || slot.send_token.is_some()
                    || slot.send_pending
                {
                    self.close(conn);
                    return false;
                }
                let fd = slot.raw_fd;
                let tok = self.alloc_token();
                let queued = unsafe { self.tcp.queue_send(fd, ptr, len, tok) }
                    || (self.flush_sq_once()
                        && unsafe { self.tcp.queue_send(fd, ptr, len, tok) });
                if queued {
                    self.tokens.insert(tok, TokenKind::RawOp(conn));
                    let slot = self.conns.get_mut(&conn).expect("conn exists");
                    slot.raw_token = Some(tok);
                    slot.raw_cancel_queued = false;
                    true
                } else {
                    self.close(conn);
                    false
                }
            }
        }
    }

    /// Initiate asynchronous close on `conn`, canceling any in-flight SQEs and
    /// closing the descriptor once all in-flight operations have reaped.
    ///
    /// If `conn` has no in-flight SQEs, queues the `Close` SQE immediately
    /// (falling back to the next `poll_into` retry if the SQ is full).
    pub fn close(&mut self, conn: TcpConnId) {
        let queue_now = if let Some(slot) = self.conns.get_mut(&conn) {
            slot.closing = true;
            slot.clear_pending_on_close();
            !slot.has_active_io() && slot.close_token.is_none()
        } else {
            return;
        };
        if queue_now {
            let raw_opt = self
                .conns
                .get_mut(&conn)
                .and_then(|s| s.fd.take())
                .map(IntoRawFd::into_raw_fd);
            if let Some(raw) = raw_opt {
                let tok = self.alloc_token();
                if self.tcp.queue_close(raw, tok) {
                    self.tokens.insert(tok, TokenKind::Close(conn));
                    if let Some(slot) = self.conns.get_mut(&conn) {
                        slot.close_token = Some(tok);
                    }
                } else {
                    let restored = unsafe {
                        use std::os::fd::FromRawFd;
                        OwnedFd::from_raw_fd(raw)
                    };
                    if let Some(slot) = self.conns.get_mut(&conn) {
                        slot.fd = Some(restored);
                    }
                }
            }
        } else {
            self.queue_cancels_for(conn);
        }
    }

    /// Submit queued SQEs if any exist on the backing ring.
    #[inline]
    pub fn submit_if_queued(&self) -> io::Result<usize> {
        if self.tcp.ring().queued() {
            self.tcp.ring().submit()
        } else {
            Ok(0)
        }
    }

    /// Standalone convenience wait for callers that own the ring.
    pub fn wait_once(&mut self, timeout_us: u64) -> io::Result<()> {
        // `Ring::wait` submits queued SQEs in the same `io_uring_enter` syscall.
        let _ = self.tcp.ring().wait(1, timeout_us)?;
        Ok(())
    }

    /// Drive one non-blocking round:
    /// 1. Retry deferred closes, cancels, accepts, connects, sends, and recvs.
    /// 2. Drain `DOMAIN_TCP` completions (reaping raw CQEs when `owns_ring`).
    /// 3. Emit decoded [`TcpEvent`]s into `out`.
    /// 4. Reap closing connections whose in-flight SQEs have drained.
    ///
    /// Returns the number of raw TCP CQEs processed.
    pub fn poll_into(&mut self, out: &mut Vec<TcpEvent>) -> usize {
        self.retry_pending_ops();

        self.cqe_scratch.clear();
        if self.owns_ring {
            self.tcp.drain_all_for_drop(&mut self.cqe_scratch);
        } else {
            self.tcp.drain_completions(&mut self.cqe_scratch);
        }
        let processed = self.cqe_scratch.len();
        self.process_completions(out);

        self.reap_closing_conns(out);
        processed
    }

    /// Cancel all in-flight TCP SQEs, wait (bounded) for completions, close all
    /// safely reaped fds, and quarantine any buffers/fds whose SQEs did not reap.
    ///
    /// Idempotent. Callers holding stackful fibers must `std::mem::forget`
    /// every fiber listed in [`DrainReport::unclosed_raw_conns`].
    pub fn shutdown_and_drain(&mut self) -> DrainReport {
        if self.drained {
            return DrainReport::default();
        }
        self.drained = true;

        let mut pending_tokens: HashSet<u64> = HashSet::new();
        let mut cancel_tokens: HashSet<u64> = HashSet::new();
        let mut to_cancel: Vec<u64> = Vec::new();
        let mut close_fds: Vec<RawFd> = Vec::new();

        for slot in self.listeners.values_mut() {
            slot.closing = true;
            slot.accept_pending = false;
            if let Some(tok) = slot.accept_token {
                pending_tokens.insert(tok);
                if !slot.accept_cancel_queued {
                    to_cancel.push(tok);
                }
            }
        }
        for slot in self.conns.values_mut() {
            slot.closing = true;
            slot.clear_pending_on_close();
            if let Some(tok) = slot.connect_token {
                pending_tokens.insert(tok);
                if !slot.connect_cancel_queued {
                    to_cancel.push(tok);
                }
            }
            if let Some(tok) = slot.send_token {
                pending_tokens.insert(tok);
                if !slot.send_cancel_queued {
                    to_cancel.push(tok);
                }
            }
            if let Some(tok) = slot.recv_token {
                pending_tokens.insert(tok);
                if !slot.recv_cancel_queued {
                    to_cancel.push(tok);
                }
            }
            if let Some(tok) = slot.raw_token {
                pending_tokens.insert(tok);
                if !slot.raw_cancel_queued {
                    to_cancel.push(tok);
                }
            }
            if let Some(tok) = slot.close_token {
                pending_tokens.insert(tok);
            }
        }
        for (&tok, kind) in &self.tokens {
            if matches!(kind, TokenKind::CloseOrphanFd) {
                pending_tokens.insert(tok);
            } else if matches!(kind, TokenKind::Cancel) {
                cancel_tokens.insert(tok);
            }
        }
        close_fds.extend(self.pending_closes.drain(..));

        if !pending_tokens.is_empty() || !cancel_tokens.is_empty() {
            let ring = self.tcp.ring().clone();
            let _ = ring.submit();
            let deadline = Instant::now() + DROP_CANCEL_DEADLINE;

            for target_tok in to_cancel {
                if !pending_tokens.contains(&target_tok) {
                    continue;
                }
                let ctok = self.alloc_token();
                let mut attempts = 0u32;
                let mut queued = false;
                while attempts < DROP_CANCEL_MAX_ATTEMPTS
                    && Instant::now() < deadline
                    && pending_tokens.contains(&target_tok)
                {
                    if self.tcp.queue_cancel(target_tok, ctok) {
                        queued = true;
                        break;
                    }
                    attempts += 1;
                    let _ = ring.submit();
                    self.drain_drop_cqes(&mut pending_tokens, &mut cancel_tokens, &mut close_fds);
                }
                if queued {
                    self.tokens.insert(ctok, TokenKind::Cancel);
                    cancel_tokens.insert(ctok);
                }
            }

            let _ = ring.submit();
            let mut empty_waits = 0u32;
            while (!pending_tokens.is_empty() || !cancel_tokens.is_empty())
                && Instant::now() < deadline
            {
                let progressed =
                    self.drain_drop_cqes(&mut pending_tokens, &mut cancel_tokens, &mut close_fds);
                if pending_tokens.is_empty() && cancel_tokens.is_empty() {
                    break;
                }
                if !progressed {
                    match ring.wait(1, DROP_WAIT_TIMEOUT_US) {
                        Ok(0) => {
                            empty_waits += 1;
                            if empty_waits >= DROP_EMPTY_WAIT_LIMIT {
                                break;
                            }
                        }
                        Ok(_) => {
                            empty_waits = 0;
                        }
                        Err(_) => break,
                    }
                }
            }
        }

        let mut report = DrainReport::default();
        for (conn_id, mut conn) in self.conns.drain() {
            if conn.has_active_io() {
                // Quarantine buffers and fd referenced by unreaped kernel SQEs.
                if conn.raw_token.is_some() {
                    report.unclosed_raw_conns.push(conn_id);
                }
                if let Some(addr) = conn.connect_addr.take() {
                    std::mem::forget(addr);
                }
                if let Some(recv) = conn.recv_buf.take() {
                    std::mem::forget(recv);
                }
                std::mem::forget(conn.send_buf);
                if let Some(fd) = conn.fd.take() {
                    std::mem::forget(fd);
                }
            } else if conn.close_token.is_none() {
                if let Some(fd) = conn.fd.take() {
                    close_fds.push(fd.into_raw_fd());
                }
            }
        }
        for (_, listener) in self.listeners.drain() {
            if listener.accept_token.is_none() {
                close_fds.push(listener.fd.into_raw_fd());
            } else {
                // Unreaped accept references this listener fd; quarantine it.
                std::mem::forget(listener.fd);
            }
        }
        self.tokens.clear();

        for fd in close_fds {
            // SAFETY: `fd` is owned by this driver and has no unreaped SQE.
            unsafe {
                TcpSource::close_fd_sync(fd);
            }
        }
        report
    }

    fn drain_drop_cqes(
        &mut self,
        pending_tokens: &mut HashSet<u64>,
        cancel_tokens: &mut HashSet<u64>,
        close_fds: &mut Vec<RawFd>,
    ) -> bool {
        self.cqe_scratch.clear();
        self.tcp.drain_all_for_drop(&mut self.cqe_scratch);
        if self.cqe_scratch.is_empty() {
            return false;
        }
        for i in 0..self.cqe_scratch.len() {
            let cqe = self.cqe_scratch[i];
            if cancel_tokens.remove(&cqe.token) {
                self.tokens.remove(&cqe.token);
                continue;
            }
            if pending_tokens.remove(&cqe.token) {
                if let Some(kind) = self.tokens.remove(&cqe.token) {
                    match kind {
                        TokenKind::Accept(lid) => {
                            if let Some(l) = self.listeners.get_mut(&lid) {
                                l.accept_token = None;
                            }
                            if cqe.result >= 0 {
                                close_fds.push(cqe.result);
                            }
                        }
                        TokenKind::Connect(cid) => {
                            if let Some(c) = self.conns.get_mut(&cid) {
                                c.connect_token = None;
                            }
                        }
                        TokenKind::Send(cid) => {
                            if let Some(c) = self.conns.get_mut(&cid) {
                                c.send_token = None;
                            }
                        }
                        TokenKind::Recv(cid) => {
                            if let Some(c) = self.conns.get_mut(&cid) {
                                c.recv_token = None;
                            }
                        }
                        TokenKind::RawOp(cid) => {
                            if let Some(c) = self.conns.get_mut(&cid) {
                                c.raw_token = None;
                            }
                        }
                        TokenKind::Close(cid) => {
                            if let Some(c) = self.conns.get_mut(&cid) {
                                c.close_token = None;
                            }
                        }
                        TokenKind::CloseOrphanFd | TokenKind::Cancel => {}
                    }
                }
            }
        }
        true
    }

    fn process_completions(&mut self, out: &mut Vec<TcpEvent>) {
        let mut i = 0;
        while i < self.cqe_scratch.len() {
            let cqe = self.cqe_scratch[i];
            i += 1;
            let Some(kind) = self.tokens.remove(&cqe.token) else {
                continue;
            };
            match kind {
                TokenKind::Cancel | TokenKind::CloseOrphanFd => {}
                TokenKind::Accept(lid) => self.on_accept(lid, cqe.result, out),
                TokenKind::Connect(cid) => self.on_connect(cid, cqe.result, out),
                TokenKind::Send(cid) => self.on_send(cid, cqe.result, out),
                TokenKind::Recv(cid) => self.on_recv(cid, cqe.result, out),
                TokenKind::RawOp(cid) => self.on_raw_op(cid, cqe.result, out),
                TokenKind::Close(cid) => {
                    if let Some(mut slot) = self.conns.remove(&cid) {
                        slot.close_token = None;
                        if !slot.closed_emitted {
                            slot.closed_emitted = true;
                            out.push(TcpEvent::Closed {
                                owner: slot.owner,
                                conn: cid,
                                err: slot.close_err.take(),
                            });
                        }
                        self.clear_accept_backoff();
                    }
                }
            }
        }
    }

    fn on_accept(&mut self, lid: TcpListenerId, result: i32, out: &mut Vec<TcpEvent>) {
        let Some((cfg, closing)) = self.listeners.get_mut(&lid).map(|l| {
            l.accept_token = None;
            (l.cfg, l.closing)
        }) else {
            if result >= 0 {
                self.queue_orphan_close(result);
            }
            return;
        };

        if closing {
            if result >= 0 {
                self.queue_orphan_close(result);
            }
            if let Some(removed) = self.listeners.remove(&lid) {
                self.queue_orphan_close(removed.fd.into_raw_fd());
            }
            return;
        }

        if result >= 0 {
            let raw_fd = result;
            // Wrap immediately so any later path cannot leak the fd.
            let owned = unsafe {
                use std::os::fd::FromRawFd;
                OwnedFd::from_raw_fd(raw_fd)
            };
            if cfg.tcp_nodelay {
                set_tcp_nodelay(raw_fd);
            }
            let conn = self.attach_fd(
                owned,
                ConnConfig {
                    recv_buf_len: cfg.accepted_recv_buf_len,
                    owner: cfg.owner,
                },
            );
            out.push(TcpEvent::Accepted {
                owner: cfg.owner,
                listener: lid,
                conn,
            });
        } else if result != -libc::EINTR && result != -libc::EAGAIN {
            out.push(TcpEvent::AcceptError {
                owner: cfg.owner,
                listener: lid,
                errno: result.checked_neg().unwrap_or(libc::EIO),
            });
        }

        if result == -libc::EMFILE || result == -libc::ENFILE {
            if let Some(l) = self.listeners.get_mut(&lid) {
                l.accept_pending = true;
                l.accept_backoff_until = Some(Instant::now() + ACCEPT_EMFILE_BACKOFF);
            }
            return;
        }

        if let Some(l) = self.listeners.get_mut(&lid) {
            l.accept_pending = true;
            l.accept_backoff_until = None;
        }
        self.try_arm_listener(lid);
    }

    fn on_connect(&mut self, cid: TcpConnId, result: i32, out: &mut Vec<TcpEvent>) {
        let Some(slot) = self.conns.get_mut(&cid) else {
            return;
        };
        slot.connect_token = None;
        slot.connect_cancel_queued = false;
        if slot.closing {
            return;
        }
        if result == 0 {
            slot.connect_addr = None;
            out.push(TcpEvent::Connected {
                owner: slot.owner,
                conn: cid,
            });
        } else {
            let err = io::Error::from_raw_os_error(result.checked_neg().unwrap_or(libc::EIO));
            let owner = slot.owner;
            slot.closing = true;
            slot.clear_pending_on_close();
            slot.closed_emitted = true;
            self.queue_cancels_for(cid);
            out.push(TcpEvent::ConnectFailed {
                owner,
                conn: cid,
                err,
            });
        }
    }

    fn on_send(&mut self, cid: TcpConnId, result: i32, out: &mut Vec<TcpEvent>) {
        let Some(slot) = self.conns.get_mut(&cid) else {
            return;
        };
        slot.send_token = None;
        slot.send_cancel_queued = false;
        if slot.closing {
            return;
        }
        if result == -libc::EINTR {
            slot.send_pending = true;
            self.try_queue_send(cid);
            return;
        }
        if result > 0 {
            slot.send_pos = slot
                .send_pos
                .saturating_add(result as usize)
                .min(slot.send_buf.len());
            if slot.send_pos < slot.send_buf.len() {
                slot.send_pending = true;
                self.try_queue_send(cid);
            } else {
                slot.send_buf.clear();
                slot.send_pos = 0;
                out.push(TcpEvent::SendDone {
                    owner: slot.owner,
                    conn: cid,
                });
            }
        } else {
            let err = if result == 0 {
                io::Error::new(io::ErrorKind::WriteZero, "send returned 0 bytes")
            } else {
                io::Error::from_raw_os_error(result.checked_neg().unwrap_or(libc::EIO))
            };
            let owner = slot.owner;
            slot.send_buf.clear();
            slot.send_pos = 0;
            out.push(TcpEvent::SendFailed {
                owner,
                conn: cid,
                err,
            });
        }
    }

    fn on_recv(&mut self, cid: TcpConnId, result: i32, out: &mut Vec<TcpEvent>) {
        let Some(slot) = self.conns.get_mut(&cid) else {
            return;
        };
        slot.recv_token = None;
        slot.recv_cancel_queued = false;
        if slot.closing {
            return;
        }
        if result == -libc::EINTR {
            slot.recv_pending = true;
            self.try_queue_recv(cid);
            return;
        }
        if result > 0 {
            let max_len = slot.recv_buf.as_ref().map_or(0, |b| b.len());
            let len = (result as usize).min(max_len);
            out.push(TcpEvent::Recv {
                owner: slot.owner,
                conn: cid,
                len,
            });
        } else {
            let err = if result == 0 {
                None
            } else {
                Some(io::Error::from_raw_os_error(-result))
            };
            slot.closing = true;
            slot.clear_pending_on_close();
            slot.close_err = err;
            self.queue_cancels_for(cid);
        }
    }

    fn on_raw_op(&mut self, cid: TcpConnId, result: i32, out: &mut Vec<TcpEvent>) {
        let Some(slot) = self.conns.get_mut(&cid) else {
            return;
        };
        slot.raw_token = None;
        slot.raw_cancel_queued = false;
        if slot.closing {
            return;
        }
        out.push(TcpEvent::RawOpDone {
            owner: slot.owner,
            conn: cid,
            result,
        });
    }

    fn retry_pending_ops(&mut self) {
        // 1. Orphan fd closes.
        while !self.pending_closes.is_empty() {
            let fd = self.pending_closes[0];
            let tok = self.alloc_token();
            if self.tcp.queue_close(fd, tok) {
                self.tokens.insert(tok, TokenKind::CloseOrphanFd);
                self.pending_closes.swap_remove(0);
            } else {
                return;
            }
        }

        // 2. Listener accepts and pending cancels for closing listeners.
        self.listener_ids_scratch.clear();
        let mut now: Option<Instant> = None;
        for (&id, l) in &self.listeners {
            let needs_cancel = l.closing && l.accept_token.is_some() && !l.accept_cancel_queued;
            let ready_to_arm = if !l.closing && l.accept_pending && l.accept_token.is_none() {
                match l.accept_backoff_until {
                    None => true,
                    Some(until) => *now.get_or_insert_with(Instant::now) >= until,
                }
            } else {
                false
            };
            if needs_cancel || ready_to_arm {
                self.listener_ids_scratch.push(id);
            }
        }
        let mut i = 0;
        while i < self.listener_ids_scratch.len() {
            let id = self.listener_ids_scratch[i];
            i += 1;
            let state = self
                .listeners
                .get(&id)
                .map(|l| (l.closing, l.accept_token, l.accept_cancel_queued));
            match state {
                Some((true, Some(target), false)) => {
                    let ctok = self.alloc_token();
                    if self.tcp.queue_cancel(target, ctok) {
                        self.tokens.insert(ctok, TokenKind::Cancel);
                        if let Some(l) = self.listeners.get_mut(&id) {
                            l.accept_cancel_queued = true;
                        }
                    }
                }
                Some((false, _, _)) => self.try_arm_listener(id),
                _ => {}
            }
        }

        // 3. Connection cancels and pending SQEs.
        self.conn_ids_scratch.clear();
        for (&id, c) in &self.conns {
            let needs_cancel = c.closing
                && ((c.connect_token.is_some() && !c.connect_cancel_queued)
                    || (c.send_token.is_some() && !c.send_cancel_queued)
                    || (c.recv_token.is_some() && !c.recv_cancel_queued)
                    || (c.raw_token.is_some() && !c.raw_cancel_queued));
            if needs_cancel
                || (!c.closing && (c.connect_pending || c.send_pending || c.recv_pending))
            {
                self.conn_ids_scratch.push(id);
            }
        }
        let mut j = 0;
        while j < self.conn_ids_scratch.len() {
            let cid = self.conn_ids_scratch[j];
            j += 1;
            let flags = self.conns.get(&cid).map(|c| {
                (
                    c.closing,
                    c.connect_pending,
                    c.send_pending,
                    c.recv_pending,
                )
            });
            let Some((closing, conn_p, send_p, recv_p)) = flags else {
                continue;
            };
            if closing {
                self.queue_cancels_for(cid);
            } else {
                if conn_p {
                    self.try_queue_connect(cid);
                }
                if send_p {
                    self.try_queue_send(cid);
                }
                if recv_p {
                    self.try_queue_recv(cid);
                }
            }
        }
    }

    fn reap_closing_conns(&mut self, out: &mut Vec<TcpEvent>) {
        self.conn_ids_scratch.clear();
        for (&id, c) in &self.conns {
            if c.closing && c.close_token.is_none() && !c.has_active_io() {
                self.conn_ids_scratch.push(id);
            }
        }
        let mut i = 0;
        while i < self.conn_ids_scratch.len() {
            let cid = self.conn_ids_scratch[i];
            i += 1;
            let Some(slot) = self.conns.get_mut(&cid) else {
                continue;
            };
            if let Some(owned) = slot.fd.take() {
                let raw = owned.into_raw_fd();
                let tok = self.alloc_token();
                if self.tcp.queue_close(raw, tok) {
                    self.tokens.insert(tok, TokenKind::Close(cid));
                    if let Some(slot) = self.conns.get_mut(&cid) {
                        slot.close_token = Some(tok);
                    }
                } else {
                    // Put fd back and keep slot until SQ has room so `Closed`
                    // is never emitted before the close SQE is accepted.
                    let restored = unsafe {
                        use std::os::fd::FromRawFd;
                        OwnedFd::from_raw_fd(raw)
                    };
                    if let Some(slot) = self.conns.get_mut(&cid) {
                        slot.fd = Some(restored);
                    }
                    return;
                }
            } else if let Some(mut removed) = self.conns.remove(&cid) {
                if !removed.closed_emitted {
                    removed.closed_emitted = true;
                    out.push(TcpEvent::Closed {
                        owner: removed.owner,
                        conn: cid,
                        err: removed.close_err.take(),
                    });
                }
            }
        }
    }

    fn try_arm_listener(&mut self, lid: TcpListenerId) {
        let raw_fd = {
            let Some(slot) = self.listeners.get_mut(&lid) else {
                return;
            };
            if slot.closing || slot.accept_token.is_some() {
                return;
            }
            if let Some(until) = slot.accept_backoff_until {
                if Instant::now() < until {
                    slot.accept_pending = true;
                    return;
                }
                slot.accept_backoff_until = None;
            }
            slot.fd.as_raw_fd()
        };
        let tok = self.alloc_token();
        if self.tcp.queue_accept(raw_fd, tok) {
            self.tokens.insert(tok, TokenKind::Accept(lid));
            if let Some(slot) = self.listeners.get_mut(&lid) {
                slot.accept_token = Some(tok);
                slot.accept_pending = false;
            }
        } else if let Some(slot) = self.listeners.get_mut(&lid) {
            slot.accept_pending = true;
        }
    }

    #[inline]
    fn flush_sq_once(&self) -> bool {
        self.tcp.ring().queued() && self.tcp.ring().submit().is_ok()
    }

    fn clear_accept_backoff(&mut self) {
        for slot in self.listeners.values_mut() {
            if !slot.closing && slot.accept_backoff_until.is_some() {
                slot.accept_backoff_until = None;
            }
        }
    }

    fn try_queue_connect(&mut self, cid: TcpConnId) {
        let (raw_fd, ptr, len) = {
            let Some(slot) = self.conns.get_mut(&cid) else {
                return;
            };
            if slot.closing || slot.connect_token.is_some() {
                return;
            }
            let Some(addr) = slot.connect_addr.as_ref() else {
                slot.connect_pending = false;
                return;
            };
            (slot.raw_fd, addr.as_ptr(), addr.len())
        };
        let tok = self.alloc_token();
        // SAFETY: `slot.connect_addr` is heap-pinned inside `self.conns[cid]`
        // and `slot.fd` remains open until `connect_token` reaps.
        if unsafe { self.tcp.queue_connect(raw_fd, ptr, len, tok) } {
            self.tokens.insert(tok, TokenKind::Connect(cid));
            if let Some(slot) = self.conns.get_mut(&cid) {
                slot.connect_token = Some(tok);
                slot.connect_pending = false;
                slot.connect_cancel_queued = false;
            }
        } else if let Some(slot) = self.conns.get_mut(&cid) {
            slot.connect_pending = true;
        }
    }

    fn try_queue_send(&mut self, cid: TcpConnId) {
        let (raw_fd, ptr, len) = {
            let Some(slot) = self.conns.get_mut(&cid) else {
                return;
            };
            if slot.closing
                || slot.send_token.is_some()
                || slot.raw_token.is_some()
                || slot.connect_token.is_some()
                || slot.connect_pending
            {
                return;
            }
            let rem = slot.send_buf.len().saturating_sub(slot.send_pos);
            if rem == 0 {
                slot.send_pending = false;
                return;
            }
            let len = rem.min(u32::MAX as usize) as u32;
            // SAFETY: `slot.send_pos <= slot.send_buf.len()`.
            let ptr = unsafe { slot.send_buf.as_ptr().add(slot.send_pos) };
            (slot.raw_fd, ptr, len)
        };
        let tok = self.alloc_token();
        // SAFETY: `slot.send_buf` is not mutated, cleared, or dropped while
        // `slot.send_token` is `Some`.
        if unsafe { self.tcp.queue_send(raw_fd, ptr, len, tok) } {
            self.tokens.insert(tok, TokenKind::Send(cid));
            if let Some(slot) = self.conns.get_mut(&cid) {
                slot.send_token = Some(tok);
                slot.send_pending = false;
                slot.send_cancel_queued = false;
            }
        } else if let Some(slot) = self.conns.get_mut(&cid) {
            slot.send_pending = true;
        }
    }

    fn try_queue_recv(&mut self, cid: TcpConnId) {
        let (raw_fd, ptr, len) = {
            let Some(slot) = self.conns.get_mut(&cid) else {
                return;
            };
            if slot.closing
                || slot.recv_token.is_some()
                || slot.raw_token.is_some()
                || slot.connect_token.is_some()
                || slot.connect_pending
            {
                return;
            }
            let Some(buf) = slot.recv_buf.as_mut() else {
                slot.recv_pending = false;
                return;
            };
            let len = buf.len().min(u32::MAX as usize) as u32;
            (slot.raw_fd, buf.as_mut_ptr(), len)
        };
        let tok = self.alloc_token();
        // SAFETY: `slot.recv_buf` is heap-pinned and unaliased while
        // `slot.recv_token` is `Some`.
        if unsafe { self.tcp.queue_recv(raw_fd, ptr, len, tok) } {
            self.tokens.insert(tok, TokenKind::Recv(cid));
            if let Some(slot) = self.conns.get_mut(&cid) {
                slot.recv_token = Some(tok);
                slot.recv_pending = false;
                slot.recv_cancel_queued = false;
            }
        } else if let Some(slot) = self.conns.get_mut(&cid) {
            slot.recv_pending = true;
        }
    }

    fn queue_cancels_for(&mut self, cid: TcpConnId) {
        let targets = self.conns.get(&cid).map(|c| {
            (
                if !c.connect_cancel_queued {
                    c.connect_token
                } else {
                    None
                },
                if !c.send_cancel_queued {
                    c.send_token
                } else {
                    None
                },
                if !c.recv_cancel_queued {
                    c.recv_token
                } else {
                    None
                },
                if !c.raw_cancel_queued {
                    c.raw_token
                } else {
                    None
                },
            )
        });
        let Some((conn_t, send_t, recv_t, raw_t)) = targets else {
            return;
        };
        if let Some(target) = conn_t {
            let ctok = self.alloc_token();
            if self.tcp.queue_cancel(target, ctok) {
                self.tokens.insert(ctok, TokenKind::Cancel);
                if let Some(c) = self.conns.get_mut(&cid) {
                    c.connect_cancel_queued = true;
                }
            }
        }
        if let Some(target) = send_t {
            let ctok = self.alloc_token();
            if self.tcp.queue_cancel(target, ctok) {
                self.tokens.insert(ctok, TokenKind::Cancel);
                if let Some(c) = self.conns.get_mut(&cid) {
                    c.send_cancel_queued = true;
                }
            }
        }
        if let Some(target) = recv_t {
            let ctok = self.alloc_token();
            if self.tcp.queue_cancel(target, ctok) {
                self.tokens.insert(ctok, TokenKind::Cancel);
                if let Some(c) = self.conns.get_mut(&cid) {
                    c.recv_cancel_queued = true;
                }
            }
        }
        if let Some(target) = raw_t {
            let ctok = self.alloc_token();
            if self.tcp.queue_cancel(target, ctok) {
                self.tokens.insert(ctok, TokenKind::Cancel);
                if let Some(c) = self.conns.get_mut(&cid) {
                    c.raw_cancel_queued = true;
                }
            }
        }
    }

    fn queue_orphan_close(&mut self, fd: RawFd) {
        let tok = self.alloc_token();
        if self.tcp.queue_close(fd, tok) {
            self.tokens.insert(tok, TokenKind::CloseOrphanFd);
        } else {
            self.pending_closes.push(fd);
        }
    }

    fn alloc_conn_id(&mut self) -> TcpConnId {
        let id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.wrapping_add(1).max(1);
        TcpConnId(id)
    }

    fn alloc_token(&mut self) -> u64 {
        loop {
            let tok = self.next_token & TCP_TOKEN_MASK;
            self.next_token = self.next_token.wrapping_add(1) & TCP_TOKEN_MASK;
            if tok == 0 {
                continue;
            }
            if !self.tokens.contains_key(&tok) {
                return tok;
            }
        }
    }
}

impl Drop for TcpStreamDriver {
    fn drop(&mut self) {
        let _ = self.shutdown_and_drain();
    }
}

fn set_tcp_nodelay(fd: RawFd) {
    let one: libc::c_int = 1;
    // Best-effort low-latency socket option on accepted TCP stream.
    let _ = unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::FromRawFd;

    fn tcp_socketpair() -> (OwnedFd, OwnedFd) {
        let mut fds = [0 as libc::c_int; 2];
        let rc = unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                0,
                fds.as_mut_ptr(),
            )
        };
        assert_eq!(rc, 0, "socketpair failed: {}", io::Error::last_os_error());
        unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
    }

    #[test]
    fn submit_raw_op_flushes_sq_full_and_retries() {
        let mut driver = TcpStreamDriver::new(2, 16).expect("driver");
        let (a, _b) = tcp_socketpair();
        let conn = driver.attach_fd(
            a,
            ConnConfig {
                recv_buf_len: 1024,
                owner: TcpOwnerTag(1),
            },
        );

        // Fill the 2-entry SQ with NOPs so the next push hits SQ-full.
        let ring = driver.ring().clone();
        assert!(ring.push(io_uring::opcode::Nop::new().build().user_data(1)));
        assert!(ring.push(io_uring::opcode::Nop::new().build().user_data(2)));
        assert_eq!(ring.sq_len(), 2);

        let payload = Box::new(*b"hi");
        let ok = unsafe {
            driver.submit_raw_op(
                conn,
                TcpStreamOp::Send {
                    ptr: payload.as_ptr(),
                    len: payload.len() as u32,
                },
            )
        };
        assert!(ok, "submit_raw_op should flush SQ-full and retry instead of closing conn");
        assert!(
            driver.conns.get(&conn).is_some_and(|c| !c.closing),
            "connection must not be marked closing after SQ-full flush retry"
        );
        let _ = ring.submit();
        let mut events = Vec::new();
        for _ in 0..10 {
            let _ = driver.wait_once(10_000);
            driver.poll_into(&mut events);
            if events.iter().any(|e| matches!(e, TcpEvent::RawOpDone { conn: c, .. } if *c == conn))
            {
                break;
            }
        }
        assert!(
            events.iter().any(|e| matches!(
                e,
                TcpEvent::RawOpDone { conn: c, result: 2, .. } if *c == conn
            )),
            "expected RawOpDone(2), got {events:?}"
        );
    }

    #[test]
    fn accept_emfile_backs_off_until_conn_closes() {
        let mut driver = TcpStreamDriver::new(16, 64).expect("driver");
        let lid = driver
            .bind_reuseport(
                "127.0.0.1:0".parse().unwrap(),
                16,
                ListenerConfig {
                    accepted_recv_buf_len: 1024,
                    tcp_nodelay: true,
                    owner: TcpOwnerTag(1),
                },
            )
            .expect("bind");
        // Clear the armed accept token to simulate its CQE arriving with EMFILE.
        driver.listeners.get_mut(&lid).unwrap().accept_token = None;
        let mut events = Vec::new();
        driver.on_accept(lid, -libc::EMFILE, &mut events);

        assert!(
            events.iter().any(|e| matches!(
                e,
                TcpEvent::AcceptError { listener, errno, .. }
                    if *listener == lid && *errno == libc::EMFILE
            )),
            "expected AcceptError(EMFILE), got {events:?}"
        );
        let slot = driver.listeners.get(&lid).unwrap();
        assert!(slot.accept_pending);
        assert!(slot.accept_token.is_none(), "EMFILE must not immediately re-arm");
        assert!(slot.accept_backoff_until.is_some());

        // Polling while backed off must not spin/re-arm.
        driver.poll_into(&mut events);
        assert!(
            driver.listeners.get(&lid).unwrap().accept_token.is_none(),
            "listener must stay disarmed during EMFILE backoff"
        );

        // Clearing backoff (e.g. on connection close) allows immediate re-arm.
        driver.clear_accept_backoff();
        driver.retry_pending_ops();
        assert!(
            driver.listeners.get(&lid).unwrap().accept_token.is_some(),
            "listener should re-arm after backoff is cleared"
        );
    }
}
