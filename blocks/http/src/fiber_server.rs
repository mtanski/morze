//! Per-lane `io_uring` TCP + [`GenericFiber`] HTTP/1.1 server driver.
//!
//! Shares the exact same sans-IO parser/formatter core
//! ([`parse_request_head_from`], [`ContentLengthDecoder`], [`ChunkedDecoder`],
//! [`write_response`], [`write_response_head`]) as [`crate::server::HttpServer`],
//! while running one stackful coroutine per connection on a single lane thread
//! with zero mutexes or cross-thread atomics.

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::os::fd::{IntoRawFd, OwnedFd, RawFd};
use std::rc::Rc;

use laneio::tcp::{TcpCompletion, TcpSource};
use reactor::{GenericFiber, GenericFiberApi, GenericFiberStatus};

use crate::server::HttpResponseData;
use crate::{
    parse_request_head_from, write_100_continue, write_chunk, write_chunk_end, write_response,
    write_response_head, ChunkedDecoder, ContentLengthDecoder, HttpError, HttpRequestHead,
    MAX_HEADER_BYTES,
};

const READ_SCRATCH_SIZE: usize = 4096;
const CHUNK_WRITE_SIZE: usize = 16 * 1024;
const ACCEPT_TOKEN: u64 = 0;

/// Configuration for [`FiberHttpServer`].
#[derive(Debug, Clone, Copy)]
pub struct FiberHttpConfig {
    pub max_request_bytes: usize,
    pub max_conns: usize,
}

impl Default for FiberHttpConfig {
    fn default() -> Self {
        Self {
            max_request_bytes: 4096,
            max_conns: 128,
        }
    }
}

/// Operation yielded by a connection fiber to the lane [`TcpSource`] driver.
///
/// The raw pointers refer to stack buffers living inside the suspended fiber's
/// stack frame and remain valid and unmoved until the driver resumes the fiber
/// with the completion result (`i32` byte count or negative errno).
#[derive(Debug, Clone, Copy)]
pub enum HttpConnOp {
    Recv { ptr: *mut u8, len: u32 },
    Send { ptr: *const u8, len: u32 },
    Close,
}

/// Connection fiber handle wrapping [`GenericFiber`].
pub type HttpConnFiber = GenericFiber<HttpConnOp, i32, ()>;

/// Single-lane handler invoked synchronously on the lane thread for each
/// parsed HTTP/1.1 request.
pub type FiberHttpHandler = Rc<dyn Fn(&HttpRequestHead, &[u8]) -> HttpResponseData>;

/// Spawn a connection fiber driving the HTTP/1.1 keep-alive loop for one TCP
/// socket using the shared sans-IO parser/formatter core.
pub fn spawn_http_conn_fiber(cfg: FiberHttpConfig, handler: FiberHttpHandler) -> HttpConnFiber {
    GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, HttpConnOp, i32>| {
        run_http_conn(api, cfg.max_request_bytes, &handler);
    })
}

fn send_all(api: &mut GenericFiberApi<'_, HttpConnOp, i32>, mut data: &[u8]) -> bool {
    while !data.is_empty() {
        let len = data.len().min(u32::MAX as usize) as u32;
        let rc = api.yield_op(HttpConnOp::Send {
            ptr: data.as_ptr(),
            len,
        });
        if rc <= 0 {
            return false;
        }
        let sent = (rc as usize).min(data.len());
        data = &data[sent..];
    }
    true
}

fn send_error(
    api: &mut GenericFiberApi<'_, HttpConnOp, i32>,
    out: &mut Vec<u8>,
    status: u16,
    reason: &str,
    body: &[u8],
) {
    out.clear();
    if write_response(out, status, reason, "text/plain; charset=utf-8", body, false).is_ok() {
        let _ = send_all(api, out);
    }
}

fn recv_into(api: &mut GenericFiberApi<'_, HttpConnOp, i32>, buf: &mut [u8]) -> i32 {
    let len = buf.len().min(u32::MAX as usize) as u32;
    api.yield_op(HttpConnOp::Recv {
        ptr: buf.as_mut_ptr(),
        len,
    })
}

fn run_http_conn(
    api: &mut GenericFiberApi<'_, HttpConnOp, i32>,
    max_request_bytes: usize,
    handler: &FiberHttpHandler,
) {
    let mut read_buf = Vec::with_capacity(READ_SCRATCH_SIZE);
    let mut body_buf = Vec::new();
    let mut write_buf = Vec::with_capacity(512);
    let mut scratch = [0u8; READ_SCRATCH_SIZE];

    loop {
        // 1. Read and parse HTTP/1.x request head.
        let mut scan_from = 0usize;
        let (head, head_len) = loop {
            match parse_request_head_from(&read_buf, &mut scan_from) {
                Ok(Some(parsed)) => break parsed,
                Ok(None) => {
                    if read_buf.len() >= MAX_HEADER_BYTES {
                        send_error(api, &mut write_buf, 400, "Bad Request", b"header too large\n");
                        let _ = api.yield_op(HttpConnOp::Close);
                        return;
                    }
                    let max_read = (MAX_HEADER_BYTES - read_buf.len()).min(scratch.len());
                    let n = recv_into(api, &mut scratch[..max_read]);
                    if n > 0 {
                        read_buf.extend_from_slice(&scratch[..n as usize]);
                    } else if n == 0 {
                        if !read_buf.is_empty() {
                            send_error(
                                api,
                                &mut write_buf,
                                400,
                                "Bad Request",
                                b"truncated request\n",
                            );
                        }
                        let _ = api.yield_op(HttpConnOp::Close);
                        return;
                    } else {
                        let _ = api.yield_op(HttpConnOp::Close);
                        return;
                    }
                }
                Err(HttpError::HeaderTooLarge) => {
                    send_error(api, &mut write_buf, 400, "Bad Request", b"header too large\n");
                    let _ = api.yield_op(HttpConnOp::Close);
                    return;
                }
                Err(_) => {
                    send_error(
                        api,
                        &mut write_buf,
                        400,
                        "Bad Request",
                        b"malformed request\n",
                    );
                    let _ = api.yield_op(HttpConnOp::Close);
                    return;
                }
            }
        };

        read_buf.drain(..head_len);

        // 2. Validate Content-Length before allocating or sending 100 Continue.
        if let Some(cl) = head.content_length {
            if cl > max_request_bytes as u64 {
                send_error(
                    api,
                    &mut write_buf,
                    413,
                    "Payload Too Large",
                    b"request body too large\n",
                );
                let _ = api.yield_op(HttpConnOp::Close);
                return;
            }
        }

        if head.expect_100_continue && (head.content_length.unwrap_or(0) > 0 || head.chunked) {
            write_buf.clear();
            write_100_continue(&mut write_buf);
            if !send_all(api, &write_buf) {
                let _ = api.yield_op(HttpConnOp::Close);
                return;
            }
        }

        // 3. Read request body (bounded).
        body_buf.clear();
        if head.chunked {
            let mut dec = ChunkedDecoder::new(max_request_bytes);
            loop {
                match dec.decode(&read_buf, &mut body_buf) {
                    Ok(consumed) => {
                        if consumed > 0 {
                            read_buf.drain(..consumed);
                        }
                        if dec.is_done() {
                            break;
                        }
                    }
                    Err(HttpError::BodyTooLarge) => {
                        send_error(
                            api,
                            &mut write_buf,
                            413,
                            "Payload Too Large",
                            b"request body too large\n",
                        );
                        let _ = api.yield_op(HttpConnOp::Close);
                        return;
                    }
                    Err(_) => {
                        send_error(
                            api,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"malformed chunked body\n",
                        );
                        let _ = api.yield_op(HttpConnOp::Close);
                        return;
                    }
                }
                let n = recv_into(api, &mut scratch);
                if n > 0 {
                    read_buf.extend_from_slice(&scratch[..n as usize]);
                } else {
                    if n == 0 {
                        send_error(
                            api,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated chunked body\n",
                        );
                    }
                    let _ = api.yield_op(HttpConnOp::Close);
                    return;
                }
            }
        } else if let Some(cl) = head.content_length {
            let mut dec = ContentLengthDecoder::new(cl);
            body_buf.reserve((cl as usize).min(64 * 1024));
            loop {
                let consumed = dec.feed(&read_buf, &mut body_buf);
                if consumed > 0 {
                    read_buf.drain(..consumed);
                }
                if dec.is_done() {
                    break;
                }
                let to_read = (dec.remaining() as usize).min(scratch.len());
                let n = recv_into(api, &mut scratch[..to_read]);
                if n > 0 {
                    read_buf.extend_from_slice(&scratch[..n as usize]);
                } else {
                    if n == 0 {
                        send_error(
                            api,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated request body\n",
                        );
                    }
                    let _ = api.yield_op(HttpConnOp::Close);
                    return;
                }
            }
        }

        // 4. Invoke handler and format response using the shared sans-IO core.
        let resp = handler(&head, &body_buf);
        let is_head = head.method == "HEAD";
        let keep_alive = head.keep_alive && resp.status != 503;

        write_buf.clear();
        let has_ct = resp
            .headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
        let add_ct = !has_ct && !resp.content_type.is_empty();
        let total_hdrs = resp.headers.len() + usize::from(add_ct);

        let mut stack_hdrs: [(&str, &str); 16] = [("", ""); 16];
        let mut heap_hdrs: Vec<(&str, &str)>;
        let hdrs: &[(&str, &str)] = if total_hdrs <= stack_hdrs.len() {
            let mut idx = 0;
            if add_ct {
                stack_hdrs[idx] = ("Content-Type", resp.content_type.as_str());
                idx += 1;
            }
            for (k, v) in &resp.headers {
                stack_hdrs[idx] = (k.as_str(), v.as_str());
                idx += 1;
            }
            &stack_hdrs[..idx]
        } else {
            heap_hdrs = Vec::with_capacity(total_hdrs);
            if add_ct {
                heap_hdrs.push(("Content-Type", resp.content_type.as_str()));
            }
            for (k, v) in &resp.headers {
                heap_hdrs.push((k.as_str(), v.as_str()));
            }
            &heap_hdrs[..]
        };

        let use_chunked = resp.chunked
            && !is_head
            && !(resp.status == 206
                && hdrs.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-range")));
        let write_res = if use_chunked {
            write_response_head(
                &mut write_buf,
                resp.status,
                &resp.reason,
                hdrs,
                None,
                true,
                keep_alive,
            )
            .map(|()| {
                for chunk in resp.body.chunks(CHUNK_WRITE_SIZE) {
                    write_chunk(&mut write_buf, chunk);
                }
                write_chunk_end(&mut write_buf);
            })
        } else {
            write_response_head(
                &mut write_buf,
                resp.status,
                &resp.reason,
                hdrs,
                Some(resp.body.len() as u64),
                false,
                keep_alive,
            )
            .map(|()| {
                if !is_head {
                    write_buf.extend_from_slice(&resp.body);
                }
            })
        };
        if write_res.is_err() {
            send_error(
                api,
                &mut write_buf,
                500,
                "Internal Server Error",
                b"invalid response headers\n",
            );
            let _ = api.yield_op(HttpConnOp::Close);
            return;
        }

        if !send_all(api, &write_buf) || !keep_alive {
            let _ = api.yield_op(HttpConnOp::Close);
            return;
        }
    }
}

struct ConnSlot {
    fd: RawFd,
    fiber: HttpConnFiber,
    closing: bool,
    /// True if a `Close` SQE still needs to be queued (SQ was full earlier).
    close_pending: bool,
    /// True while a `Recv` or `Send` SQE referencing `fiber`'s stack is in flight.
    op_in_flight: bool,
}

/// Per-lane `io_uring` HTTP/1.1 server built on [`TcpSource`] and
/// [`GenericFiber`].
///
/// Owns its `SO_REUSEPORT` listener and all active connection fibers on a
/// single lane thread (no mutexes, no cross-thread atomics).
///
/// # Cancellation Safety
///
/// Connection fibers pass pointers to stack buffers living inside their
/// `GenericFiber` (`PooledStack`) frames to `io_uring` `Recv`/`Send` SQEs.
/// Dropping `FiberHttpServer` cancels all in-flight `DOMAIN_TCP` SQEs and
/// drains their completions before dropping any `ConnSlot` / `HttpConnFiber`
/// so an orphaned `Recv` SQE can never overwrite a recycled stack.
pub struct FiberHttpServer {
    listen_fd: OwnedFd,
    tcp: TcpSource,
    cfg: FiberHttpConfig,
    handler: FiberHttpHandler,
    conns: HashMap<u64, ConnSlot>,
    /// Rejected fds whose `Close` SQE could not be queued because SQ was full.
    pending_closes: Vec<RawFd>,
    next_token: u64,
    accept_armed: bool,
    completions: Vec<TcpCompletion>,
}

impl FiberHttpServer {
    /// Bind an `SO_REUSEPORT` listener on `addr` and attach it to `tcp`.
    pub fn bind(
        addr: SocketAddr,
        backlog: i32,
        tcp: TcpSource,
        cfg: FiberHttpConfig,
        handler: FiberHttpHandler,
    ) -> io::Result<Self> {
        let listen_fd = TcpSource::bind_reuseport(addr, backlog)?;
        Ok(Self {
            listen_fd,
            tcp,
            cfg,
            handler,
            conns: HashMap::new(),
            pending_closes: Vec::new(),
            next_token: 1,
            accept_armed: false,
            completions: Vec::new(),
        })
    }

    /// Wrap an already-bound listener fd.
    pub fn from_listener(
        listen_fd: OwnedFd,
        tcp: TcpSource,
        cfg: FiberHttpConfig,
        handler: FiberHttpHandler,
    ) -> Self {
        Self {
            listen_fd,
            tcp,
            cfg,
            handler,
            conns: HashMap::new(),
            pending_closes: Vec::new(),
            next_token: 1,
            accept_armed: false,
            completions: Vec::new(),
        }
    }

    /// Number of active connection fibers.
    #[inline]
    pub fn active_conns(&self) -> usize {
        self.conns.len()
    }

    /// Borrow the underlying [`TcpSource`].
    #[inline]
    pub fn tcp(&self) -> &TcpSource {
        &self.tcp
    }

    /// Arm the next `accept4` SQE if not already armed.
    pub fn arm_accept(&mut self) {
        if !self.accept_armed {
            use std::os::fd::AsRawFd;
            if self.tcp.queue_accept(self.listen_fd.as_raw_fd(), ACCEPT_TOKEN) {
                self.accept_armed = true;
            }
        }
    }

    fn retry_pending_closes(&mut self) {
        let i = 0;
        while i < self.pending_closes.len() {
            let fd = self.pending_closes[i];
            let token = self.alloc_token();
            if self.tcp.queue_close(fd, token) {
                self.pending_closes.swap_remove(i);
            } else {
                // SQ is still full; stop retrying until next poll.
                return;
            }
        }

        for (&token, slot) in &mut self.conns {
            if slot.close_pending {
                if self.tcp.queue_close(slot.fd, token) {
                    slot.close_pending = false;
                } else {
                    return;
                }
            }
        }
    }

    /// Drain completed TCP SQEs and advance connection fibers accordingly.
    pub fn poll(&mut self) {
        self.retry_pending_closes();
        self.arm_accept();
        self.completions.clear();
        self.tcp.drain_completions(&mut self.completions);

        for i in 0..self.completions.len() {
            let c = self.completions[i];
            if c.token == ACCEPT_TOKEN {
                self.accept_armed = false;
                if c.result >= 0 {
                    let fd = c.result;
                    if self.conns.len() >= self.cfg.max_conns {
                        let token = self.alloc_token();
                        if !self.tcp.queue_close(fd, token) {
                            self.pending_closes.push(fd);
                        }
                    } else {
                        let token = self.alloc_token();
                        let mut fiber = spawn_http_conn_fiber(self.cfg, Rc::clone(&self.handler));
                        let status = fiber.start();
                        let mut slot = ConnSlot {
                            fd,
                            fiber,
                            closing: false,
                            close_pending: false,
                            op_in_flight: false,
                        };
                        if self.dispatch_status(token, &mut slot, status) {
                            self.conns.insert(token, slot);
                        }
                    }
                }
                self.arm_accept();
            } else if let Some(mut slot) = self.conns.remove(&c.token) {
                if slot.closing {
                    continue;
                }
                slot.op_in_flight = false;
                let status = slot.fiber.resume(c.result);
                if self.dispatch_status(c.token, &mut slot, status) {
                    self.conns.insert(c.token, slot);
                }
            }
        }
    }

    /// Consume an `OwnedFd` into a connection fiber directly (useful for
    /// tests or pre-accepted sockets).
    pub fn attach_fd(&mut self, fd: OwnedFd) -> u64 {
        let token = self.alloc_token();
        let raw = fd.into_raw_fd();
        let mut fiber = spawn_http_conn_fiber(self.cfg, Rc::clone(&self.handler));
        let status = fiber.start();
        let mut slot = ConnSlot {
            fd: raw,
            fiber,
            closing: false,
            close_pending: false,
            op_in_flight: false,
        };
        if self.dispatch_status(token, &mut slot, status) {
            self.conns.insert(token, slot);
        }
        token
    }

    fn alloc_token(&mut self) -> u64 {
        let tok = self.next_token;
        self.next_token = self.next_token.wrapping_add(1).max(1);
        tok
    }

    /// Returns `true` if `slot` should remain tracked in `self.conns`.
    fn dispatch_status(
        &mut self,
        token: u64,
        slot: &mut ConnSlot,
        status: GenericFiberStatus<HttpConnOp, ()>,
    ) -> bool {
        match status {
            GenericFiberStatus::Waiting(HttpConnOp::Recv { ptr, len }) => {
                // SAFETY: `slot.fiber` remains boxed and suspended inside
                // `self.conns` until its completion arrives (or is canceled
                // and reaped in `Drop`).
                if unsafe { self.tcp.queue_recv(slot.fd, ptr, len, token) } {
                    slot.op_in_flight = true;
                    true
                } else {
                    slot.op_in_flight = false;
                    slot.closing = true;
                    slot.close_pending = !self.tcp.queue_close(slot.fd, token);
                    true
                }
            }
            GenericFiberStatus::Waiting(HttpConnOp::Send { ptr, len }) => {
                // SAFETY: `slot.fiber` remains boxed and suspended inside
                // `self.conns` until its completion arrives (or is canceled
                // and reaped in `Drop`).
                if unsafe { self.tcp.queue_send(slot.fd, ptr, len, token) } {
                    slot.op_in_flight = true;
                    true
                } else {
                    slot.op_in_flight = false;
                    slot.closing = true;
                    slot.close_pending = !self.tcp.queue_close(slot.fd, token);
                    true
                }
            }
            GenericFiberStatus::Waiting(HttpConnOp::Close) | GenericFiberStatus::Done(()) => {
                slot.op_in_flight = false;
                slot.closing = true;
                slot.close_pending = !self.tcp.queue_close(slot.fd, token);
                true
            }
        }
    }

    fn drain_tcp_for_drop(
        &mut self,
        pending_tokens: &mut HashSet<u64>,
        cancel_tokens: &mut HashSet<u64>,
        close_fds: &mut Vec<RawFd>,
    ) -> bool {
        self.completions.clear();
        self.tcp.drain_all_for_drop(&mut self.completions);
        if self.completions.is_empty() {
            return false;
        }
        for c in &self.completions {
            if cancel_tokens.remove(&c.token) {
                continue;
            }
            if pending_tokens.remove(&c.token) && c.token == ACCEPT_TOKEN && c.result >= 0 {
                close_fds.push(c.result);
            }
        }
        true
    }
}

impl Drop for FiberHttpServer {
    fn drop(&mut self) {
        let mut pending_tokens: HashSet<u64> = HashSet::new();
        let mut cancel_tokens: HashSet<u64> = HashSet::new();
        let mut close_fds: Vec<RawFd> = Vec::new();
        let mut to_cancel: Vec<u64> = Vec::new();

        if self.accept_armed {
            pending_tokens.insert(ACCEPT_TOKEN);
            to_cancel.push(ACCEPT_TOKEN);
        }
        for (&token, slot) in &self.conns {
            if slot.op_in_flight {
                pending_tokens.insert(token);
                to_cancel.push(token);
                close_fds.push(slot.fd);
            } else if slot.closing && !slot.close_pending {
                pending_tokens.insert(token);
            } else {
                close_fds.push(slot.fd);
            }
        }
        close_fds.extend(self.pending_closes.drain(..));

        if !pending_tokens.is_empty() {
            let ring = self.tcp.ring().clone();
            // Ensure queued SQEs are submitted before issuing AsyncCancel.
            let _ = ring.submit();

            for target_token in to_cancel {
                let ctok = self.alloc_token();
                while !self.tcp.queue_cancel(target_token, ctok) {
                    let _ = ring.submit();
                    self.drain_tcp_for_drop(
                        &mut pending_tokens,
                        &mut cancel_tokens,
                        &mut close_fds,
                    );
                }
                cancel_tokens.insert(ctok);
            }

            let _ = ring.submit();
            let mut empty_waits = 0u32;
            while !pending_tokens.is_empty() || !cancel_tokens.is_empty() {
                let progressed = self.drain_tcp_for_drop(
                    &mut pending_tokens,
                    &mut cancel_tokens,
                    &mut close_fds,
                );
                if pending_tokens.is_empty() && cancel_tokens.is_empty() {
                    break;
                }
                if !progressed {
                    match ring.wait(1, 50_000) {
                        Ok(0) => {
                            empty_waits += 1;
                            if empty_waits >= 20 {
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

        // Any remaining `pending_tokens` timed out before cancel completions arrived;
        // leak those fibers so their stacks are never returned to PooledStack
        // while an in-flight kernel SQE could still write into them.
        if !pending_tokens.is_empty() {
            for token in pending_tokens {
                if let Some(slot) = self.conns.remove(&token) {
                    std::mem::forget(slot.fiber);
                }
            }
        }

        // All reaped Recv/Send ops are done; close remaining fds and let
        // `self.conns` drop the remaining fibers.
        for fd in close_fds {
            // SAFETY: `fd` is owned by this server and no in-flight SQE
            // references it (either reaped above or never submitted).
            unsafe {
                TcpSource::close_fd_sync(fd);
            }
        }
        self.conns.clear();
        self.accept_armed = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use laneio::Ring;
    use std::io::Read;
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn drop_cancels_and_closes_open_connection_cleanly() {
        let ring = Arc::new(Ring::new(64, 128).expect("create io_uring"));
        let tcp = TcpSource::new(Arc::clone(&ring));
        let handler: FiberHttpHandler =
            Rc::new(|_req, _body| HttpResponseData::text(200, "OK", b"ok".to_vec()));

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind listener");
        let addr = listener.local_addr().expect("local addr");
        let mut client = TcpStream::connect(addr).expect("connect");
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("set timeout");
        let (server_stream, _) = listener.accept().expect("accept");
        let server_fd: OwnedFd = server_stream.into();

        let listen_owned: OwnedFd = listener.into();
        let mut srv =
            FiberHttpServer::from_listener(listen_owned, tcp, FiberHttpConfig::default(), handler);
        srv.arm_accept();
        srv.attach_fd(server_fd);
        assert_eq!(srv.active_conns(), 1);

        // Submit the accept and initial Recv SQEs so they are actively in flight.
        let _ = ring.submit();

        // Dropping the server must cancel in-flight ops, reap CQEs, and close fds
        // without panicking or leaving the peer hanging.
        drop(srv);

        // Peer must observe EOF promptly because the server closed its socket.
        let mut buf = [0u8; 16];
        let n = client.read(&mut buf).expect("peer read after server drop");
        assert_eq!(n, 0, "expected EOF after FiberHttpServer drop");
    }
}
