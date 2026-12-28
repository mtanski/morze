//! Per-lane `io_uring` TCP + [`GenericFiber`] HTTP/1.1 server driver.
//!
//! Built on [`laneio::stream::TcpStreamDriver`] and [`laneio::stream::FiberTcpStream`],
//! sharing the exact same sans-IO parser/formatter core
//! ([`parse_request_head_from`], [`ContentLengthDecoder`], [`ChunkedDecoder`],
//! [`write_response`], [`write_response_head`]) as [`crate::server::HttpServer`],
//! while running one stackful coroutine per connection on a single lane thread
//! with zero mutexes or cross-thread atomics.
//!
//! Callers can either:
//! - run [`FiberHttpServer`] standalone (`bind` / `from_listener`),
//! - share one [`TcpStreamDriver`] across multiple listeners and clients via
//!   [`FiberHttpServer::with_external_driver`] + [`FiberHttpServer::dispatch_events`], or
//! - embed [`serve_http_conn`] directly inside a custom multi-domain fiber whose
//!   handler suspends on database/storage ops without blocking the lane thread.

use std::io;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::rc::Rc;

use laneio::stream::{
    ConnConfig, DrainReport, FiberTcpStream, ListenerConfig, TcpEvent, TcpFiberTable,
    TcpListenerId, TcpOwnerTag, TcpStreamDriver, TcpStreamOp,
};
use laneio::tcp::TcpSource;
use reactor::{GenericFiber, GenericFiberApi};

use crate::server::HttpResponseData;
use crate::{
    parse_request_head_from, write_100_continue, write_chunk, write_chunk_end, write_response,
    write_response_head, ChunkedDecoder, ContentLengthDecoder, HttpError, HttpRequestHead,
    MAX_HEADER_BYTES,
};

const READ_SCRATCH_SIZE: usize = 4096;
const CHUNK_WRITE_SIZE: usize = 16 * 1024;
/// Default [`TcpOwnerTag`] used by standalone [`FiberHttpServer`] instances.
pub const HTTP_OWNER_TAG: TcpOwnerTag = TcpOwnerTag(0x4854_5450);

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

/// Operation yielded by an HTTP connection fiber.
///
/// Alias for [`laneio::stream::TcpStreamOp`] so callers and tests remain
/// source-compatible while sharing the single `laneio::stream` driver contract.
pub type HttpConnOp = TcpStreamOp;

/// Connection fiber handle wrapping [`GenericFiber`].
pub type HttpConnFiber = GenericFiber<HttpConnOp, i32, ()>;

/// Single-lane handler invoked synchronously on the lane thread for each
/// parsed HTTP/1.1 request.
pub type FiberHttpHandler = Rc<dyn Fn(&HttpRequestHead, &[u8]) -> HttpResponseData>;

/// Spawn a connection fiber driving the HTTP/1.1 keep-alive loop for one TCP
/// socket using the shared sans-IO parser/formatter core.
pub fn spawn_http_conn_fiber(cfg: FiberHttpConfig, handler: FiberHttpHandler) -> HttpConnFiber {
    GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, HttpConnOp, i32>| {
        serve_http_conn(
            api,
            cfg.max_request_bytes,
            std::convert::identity,
            std::convert::identity,
            |_api, head, body| handler(head, body),
        );
    })
}

fn send_error<Op, Res, WrapOp, UnwrapRes>(
    api: &mut GenericFiberApi<'_, Op, Res>,
    wrap_op: &mut WrapOp,
    unwrap_res: &mut UnwrapRes,
    out: &mut Vec<u8>,
    status: u16,
    reason: &str,
    body: &[u8],
) where
    WrapOp: FnMut(TcpStreamOp) -> Op,
    UnwrapRes: FnMut(Res) -> i32,
{
    out.clear();
    if write_response(out, status, reason, "text/plain; charset=utf-8", body, false).is_ok() {
        let mut stream = FiberTcpStream::new(api, wrap_op, unwrap_res);
        let _ = stream.write_all(out);
    }
}

fn read_chunk<Op, Res, WrapOp, UnwrapRes>(
    api: &mut GenericFiberApi<'_, Op, Res>,
    wrap_op: &mut WrapOp,
    unwrap_res: &mut UnwrapRes,
    buf: &mut [u8],
) -> io::Result<usize>
where
    WrapOp: FnMut(TcpStreamOp) -> Op,
    UnwrapRes: FnMut(Res) -> i32,
{
    let mut stream = FiberTcpStream::new(api, wrap_op, unwrap_res);
    stream.read(buf)
}

fn write_all_checked<Op, Res, WrapOp, UnwrapRes>(
    api: &mut GenericFiberApi<'_, Op, Res>,
    wrap_op: &mut WrapOp,
    unwrap_res: &mut UnwrapRes,
    data: &[u8],
) -> bool
where
    WrapOp: FnMut(TcpStreamOp) -> Op,
    UnwrapRes: FnMut(Res) -> i32,
{
    let mut stream = FiberTcpStream::new(api, wrap_op, unwrap_res);
    stream.write_all(data).is_ok()
}

fn close_stream<Op, Res, WrapOp, UnwrapRes>(
    api: &mut GenericFiberApi<'_, Op, Res>,
    wrap_op: &mut WrapOp,
    unwrap_res: &mut UnwrapRes,
) where
    WrapOp: FnMut(TcpStreamOp) -> Op,
    UnwrapRes: FnMut(Res) -> i32,
{
    let mut stream = FiberTcpStream::new(api, wrap_op, unwrap_res);
    stream.close();
}

/// Drive an HTTP/1.1 keep-alive connection loop on any [`GenericFiberApi`]
/// whose op/result types carry [`TcpStreamOp`] and raw `i32` completions.
///
/// Because `handler` receives `&mut GenericFiberApi<'_, Op, Res>`, it may
/// suspend the fiber on database, storage, or RPC operations without blocking
/// the lane thread.
pub fn serve_http_conn<Op, Res, WrapOp, UnwrapRes, H>(
    api: &mut GenericFiberApi<'_, Op, Res>,
    max_request_bytes: usize,
    mut wrap_op: WrapOp,
    mut unwrap_res: UnwrapRes,
    mut handler: H,
) where
    WrapOp: FnMut(TcpStreamOp) -> Op,
    UnwrapRes: FnMut(Res) -> i32,
    H: FnMut(&mut GenericFiberApi<'_, Op, Res>, &HttpRequestHead, &[u8]) -> HttpResponseData,
{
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
                        send_error(
                            api,
                            &mut wrap_op,
                            &mut unwrap_res,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"header too large\n",
                        );
                        close_stream(api, &mut wrap_op, &mut unwrap_res);
                        return;
                    }
                    let max_read = (MAX_HEADER_BYTES - read_buf.len()).min(scratch.len());
                    match read_chunk(api, &mut wrap_op, &mut unwrap_res, &mut scratch[..max_read]) {
                        Ok(n) if n > 0 => read_buf.extend_from_slice(&scratch[..n]),
                        Ok(_) => {
                            if !read_buf.is_empty() {
                                send_error(
                                    api,
                                    &mut wrap_op,
                                    &mut unwrap_res,
                                    &mut write_buf,
                                    400,
                                    "Bad Request",
                                    b"truncated request\n",
                                );
                            }
                            close_stream(api, &mut wrap_op, &mut unwrap_res);
                            return;
                        }
                        Err(_) => {
                            close_stream(api, &mut wrap_op, &mut unwrap_res);
                            return;
                        }
                    }
                }
                Err(HttpError::HeaderTooLarge) => {
                    send_error(
                        api,
                        &mut wrap_op,
                        &mut unwrap_res,
                        &mut write_buf,
                        400,
                        "Bad Request",
                        b"header too large\n",
                    );
                    close_stream(api, &mut wrap_op, &mut unwrap_res);
                    return;
                }
                Err(_) => {
                    send_error(
                        api,
                        &mut wrap_op,
                        &mut unwrap_res,
                        &mut write_buf,
                        400,
                        "Bad Request",
                        b"malformed request\n",
                    );
                    close_stream(api, &mut wrap_op, &mut unwrap_res);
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
                    &mut wrap_op,
                    &mut unwrap_res,
                    &mut write_buf,
                    413,
                    "Payload Too Large",
                    b"request body too large\n",
                );
                close_stream(api, &mut wrap_op, &mut unwrap_res);
                return;
            }
        }

        if head.expect_100_continue && (head.content_length.unwrap_or(0) > 0 || head.chunked) {
            write_buf.clear();
            write_100_continue(&mut write_buf);
            if !write_all_checked(api, &mut wrap_op, &mut unwrap_res, &write_buf) {
                close_stream(api, &mut wrap_op, &mut unwrap_res);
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
                            &mut wrap_op,
                            &mut unwrap_res,
                            &mut write_buf,
                            413,
                            "Payload Too Large",
                            b"request body too large\n",
                        );
                        close_stream(api, &mut wrap_op, &mut unwrap_res);
                        return;
                    }
                    Err(_) => {
                        send_error(
                            api,
                            &mut wrap_op,
                            &mut unwrap_res,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"malformed chunked body\n",
                        );
                        close_stream(api, &mut wrap_op, &mut unwrap_res);
                        return;
                    }
                }
                match read_chunk(api, &mut wrap_op, &mut unwrap_res, &mut scratch) {
                    Ok(n) if n > 0 => read_buf.extend_from_slice(&scratch[..n]),
                    Ok(_) => {
                        send_error(
                            api,
                            &mut wrap_op,
                            &mut unwrap_res,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated chunked body\n",
                        );
                        close_stream(api, &mut wrap_op, &mut unwrap_res);
                        return;
                    }
                    Err(_) => {
                        close_stream(api, &mut wrap_op, &mut unwrap_res);
                        return;
                    }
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
                match read_chunk(api, &mut wrap_op, &mut unwrap_res, &mut scratch[..to_read]) {
                    Ok(n) if n > 0 => read_buf.extend_from_slice(&scratch[..n]),
                    Ok(_) => {
                        send_error(
                            api,
                            &mut wrap_op,
                            &mut unwrap_res,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated request body\n",
                        );
                        close_stream(api, &mut wrap_op, &mut unwrap_res);
                        return;
                    }
                    Err(_) => {
                        close_stream(api, &mut wrap_op, &mut unwrap_res);
                        return;
                    }
                }
            }
        }

        // 4. Invoke handler (may suspend fiber on app ops) and format response.
        let resp = handler(api, &head, &body_buf);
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

        let no_body_status =
            (100..=199).contains(&resp.status) || resp.status == 204 || resp.status == 304;
        let use_chunked = resp.chunked
            && !is_head
            && !no_body_status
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
            let content_length = if no_body_status {
                None
            } else {
                Some(resp.body.len() as u64)
            };
            write_response_head(
                &mut write_buf,
                resp.status,
                &resp.reason,
                hdrs,
                content_length,
                false,
                keep_alive,
            )
            .map(|()| {
                if !is_head && !no_body_status {
                    write_buf.extend_from_slice(&resp.body);
                }
            })
        };
        if write_res.is_err() {
            send_error(
                api,
                &mut wrap_op,
                &mut unwrap_res,
                &mut write_buf,
                500,
                "Internal Server Error",
                b"invalid response headers\n",
            );
            close_stream(api, &mut wrap_op, &mut unwrap_res);
            return;
        }

        if !write_all_checked(api, &mut wrap_op, &mut unwrap_res, &write_buf) || !keep_alive {
            close_stream(api, &mut wrap_op, &mut unwrap_res);
            return;
        }
    }
}

/// Per-lane `io_uring` HTTP/1.1 server built on [`TcpStreamDriver`] and
/// [`GenericFiber`].
///
/// Can either own its [`TcpStreamDriver`] (`bind` / `from_listener`) or share
/// an externally owned [`TcpStreamDriver`] alongside other listeners and
/// clients (`with_external_driver` + `dispatch_events`).
///
/// # Cancellation Safety
///
/// Dropping a standalone `FiberHttpServer` calls
/// [`TcpStreamDriver::shutdown_and_drain`] and quarantines any fibers whose raw
/// SQEs did not finish canceling before the drain deadline. When using
/// [`FiberHttpServer::with_external_driver`], the caller must call
/// `driver.shutdown_and_drain()` and pass the resulting [`DrainReport`] to
/// [`FiberHttpServer::quarantine_unclosed`] before dropping the server.
pub struct FiberHttpServer {
    driver: Option<TcpStreamDriver>,
    listener_id: TcpListenerId,
    owner: TcpOwnerTag,
    cfg: FiberHttpConfig,
    handler: FiberHttpHandler,
    conns: TcpFiberTable<HttpConnOp, i32>,
    events: Vec<TcpEvent>,
}

fn dispatch_http_events(
    conns: &mut TcpFiberTable<HttpConnOp, i32>,
    driver: &mut TcpStreamDriver,
    owner: TcpOwnerTag,
    listener_id: TcpListenerId,
    cfg: FiberHttpConfig,
    handler: &FiberHttpHandler,
    events: &[TcpEvent],
) {
    for ev in events {
        if ev.owner() != owner {
            continue;
        }
        match *ev {
            TcpEvent::Accepted { listener, conn, .. } if listener == listener_id => {
                if conns.len() >= cfg.max_conns {
                    driver.close(conn);
                } else {
                    let fiber = spawn_http_conn_fiber(cfg, Rc::clone(handler));
                    let _ = conns.start(driver, conn, fiber, Ok);
                }
            }
            TcpEvent::RawOpDone { conn, result, .. } => {
                let _ = conns.resume_io(driver, conn, result, Ok);
            }
            TcpEvent::Closed { conn, .. } => {
                conns.on_closed(conn);
            }
            _ => {}
        }
    }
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
        Ok(Self::from_listener(listen_fd, tcp, cfg, handler))
    }

    /// Wrap an already-bound listener fd with a privately owned [`TcpStreamDriver`].
    pub fn from_listener(
        listen_fd: OwnedFd,
        tcp: TcpSource,
        cfg: FiberHttpConfig,
        handler: FiberHttpHandler,
    ) -> Self {
        let mut driver = TcpStreamDriver::from_source(tcp, false);
        let listener_id = driver.add_listener(
            listen_fd,
            ListenerConfig {
                tcp_nodelay: true,
                owner: HTTP_OWNER_TAG,
                ..ListenerConfig::default()
            },
        );
        Self {
            driver: Some(driver),
            listener_id,
            owner: HTTP_OWNER_TAG,
            cfg,
            handler,
            conns: TcpFiberTable::new(),
            events: Vec::new(),
        }
    }

    /// Attach a `FiberHttpServer` to a listener already registered on an
    /// externally owned [`TcpStreamDriver`] (shared with DB clients or other
    /// HTTP listeners on the same lane ring).
    pub fn with_external_driver(
        listener_id: TcpListenerId,
        owner: TcpOwnerTag,
        cfg: FiberHttpConfig,
        handler: FiberHttpHandler,
    ) -> Self {
        Self {
            driver: None,
            listener_id,
            owner,
            cfg,
            handler,
            conns: TcpFiberTable::new(),
            events: Vec::new(),
        }
    }

    /// Return the [`TcpOwnerTag`] used by this server.
    #[inline]
    pub fn owner_tag(&self) -> TcpOwnerTag {
        self.owner
    }

    /// Return the [`TcpListenerId`] served by this instance.
    #[inline]
    pub fn listener_id(&self) -> TcpListenerId {
        self.listener_id
    }

    /// Number of active connection fibers.
    #[inline]
    pub fn active_conns(&self) -> usize {
        self.conns.len()
    }

    /// Borrow the underlying [`TcpSource`] (standalone mode only).
    #[inline]
    pub fn tcp(&self) -> &TcpSource {
        self.driver
            .as_ref()
            .expect("FiberHttpServer::tcp called on external-driver instance")
            .tcp()
    }

    /// Borrow the privately owned [`TcpStreamDriver`], if present.
    #[inline]
    pub fn driver(&self) -> Option<&TcpStreamDriver> {
        self.driver.as_ref()
    }

    /// Arm the next `accept4` SQE if not already armed (standalone mode).
    pub fn arm_accept(&mut self) {
        if let Some(driver) = self.driver.as_mut() {
            driver.arm_accepts();
        }
    }

    /// Drain completed TCP SQEs and advance connection fibers (standalone mode).
    pub fn poll(&mut self) {
        let Some(driver) = self.driver.as_mut() else {
            return;
        };
        // Borrow disjoint fields directly (never `self.driver.take()`) so a
        // panic inside `handler` still allows `Drop` to drain and quarantine.
        self.events.clear();
        driver.poll_into(&mut self.events);
        dispatch_http_events(
            &mut self.conns,
            driver,
            self.owner,
            self.listener_id,
            self.cfg,
            &self.handler,
            &self.events,
        );
        self.events.clear();
    }

    /// Process a batch of [`TcpEvent`]s produced by a shared
    /// [`TcpStreamDriver`], ignoring events belonging to other owners or
    /// listeners.
    pub fn dispatch_events(&mut self, driver: &mut TcpStreamDriver, events: &[TcpEvent]) {
        dispatch_http_events(
            &mut self.conns,
            driver,
            self.owner,
            self.listener_id,
            self.cfg,
            &self.handler,
            events,
        );
    }

    /// Close all active connections on an externally owned [`TcpStreamDriver`].
    ///
    /// Call `driver.shutdown_and_drain()` followed by
    /// [`Self::quarantine_unclosed`] before dropping this server when using
    /// an external driver.
    pub fn close_all(&mut self, driver: &mut TcpStreamDriver) {
        self.conns.close_all(driver);
    }

    /// Leak fibers listed in [`DrainReport::unclosed_raw_conns`] so their stacks
    /// are never recycled while an unreaped kernel SQE could still touch them.
    pub fn quarantine_unclosed(&mut self, report: &DrainReport) {
        self.conns.quarantine_unclosed(report);
    }

    /// Consume an `OwnedFd` into a connection fiber directly (standalone mode).
    pub fn attach_fd(&mut self, fd: OwnedFd) -> u64 {
        let Some(driver) = self.driver.as_mut() else {
            panic!("FiberHttpServer::attach_fd called on external-driver instance");
        };
        let conn = driver.attach_fd(
            fd,
            ConnConfig {
                recv_buf_len: 0,
                owner: self.owner,
            },
        );
        let fiber = spawn_http_conn_fiber(self.cfg, Rc::clone(&self.handler));
        let _ = self.conns.start(driver, conn, fiber, Ok);
        conn.0
    }
}

impl Drop for FiberHttpServer {
    fn drop(&mut self) {
        if let Some(mut driver) = self.driver.take() {
            let report = driver.shutdown_and_drain();
            self.quarantine_unclosed(&report);
        }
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
