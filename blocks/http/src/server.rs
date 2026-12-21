//! Off-lane asynchronous HTTP/1.1 and HTTPS server backed by `tokio` and `rustls`.
//!
//! Runs on an [`OffLaneRuntime`] (either owned or shared via
//! [`HttpServerConfig::runtime`]) so exposed endpoints never block or share
//! state with data-plane reactor lanes.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use rustls::ServerConfig;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;

use crate::runtime::OffLaneRuntime;
use crate::{
    parse_request_head_from, write_100_continue, write_206_response, write_chunk, write_chunk_end,
    write_response, write_response_head, ChunkedDecoder, ContentLengthDecoder, HttpError,
    HttpRequestHead, MAX_HEADER_BYTES,
};

const CHUNK_WRITE_SIZE: usize = 16 * 1024;
const READ_SCRATCH_SIZE: usize = 4096;
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(10);

/// Configuration for the off-lane async HTTP/HTTPS server.
#[derive(Clone)]
pub struct HttpServerConfig {
    pub bind_addr: SocketAddr,
    pub max_request_bytes: usize,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
    pub max_conns: usize,
    pub accept_errors: Arc<AtomicU64>,
    /// Optional `rustls` server configuration enabling HTTPS (and mTLS if configured).
    pub tls_config: Option<Arc<ServerConfig>>,
    /// Optional shared off-lane `tokio` runtime handle. When `None`, [`HttpServer`]
    /// spawns its own dedicated [`OffLaneRuntime`] thread.
    pub runtime: Option<Handle>,
}

impl std::fmt::Debug for HttpServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("read_timeout", &self.read_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("max_conns", &self.max_conns)
            .field("accept_errors", &self.accept_errors.load(Ordering::Relaxed))
            .field("tls_enabled", &self.tls_config.is_some())
            .field("shared_runtime", &self.runtime.is_some())
            .finish()
    }
}

impl Default for HttpServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            max_request_bytes: 4096,
            read_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(5),
            max_conns: 64,
            accept_errors: Arc::new(AtomicU64::new(0)),
            tls_config: None,
            runtime: None,
        }
    }
}

/// Response returned by an [`HttpServer`] request handler.
#[derive(Debug, Clone)]
pub struct HttpResponseData {
    pub status: u16,
    pub reason: String,
    pub content_type: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub chunked: bool,
}

impl HttpResponseData {
    pub fn ok(content_type: impl Into<String>, body: Vec<u8>) -> Self {
        Self {
            status: 200,
            reason: "OK".to_string(),
            content_type: content_type.into(),
            headers: Vec::new(),
            body,
            chunked: false,
        }
    }

    pub fn text(status: u16, reason: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            reason: reason.into(),
            content_type: "text/plain; charset=utf-8".to_string(),
            headers: Vec::new(),
            body: body.into(),
            chunked: false,
        }
    }

    pub fn empty(status: u16, reason: impl Into<String>) -> Self {
        Self {
            status,
            reason: reason.into(),
            content_type: "text/plain; charset=utf-8".to_string(),
            headers: Vec::new(),
            body: Vec::new(),
            chunked: false,
        }
    }

    pub fn partial_content(
        content_type: impl Into<String>,
        start: u64,
        end_inclusive: u64,
        total_len: u64,
        body: Vec<u8>,
    ) -> Self {
        Self {
            status: 206,
            reason: "Partial Content".to_string(),
            content_type: content_type.into(),
            headers: vec![(
                "Content-Range".to_string(),
                format!("bytes {start}-{end_inclusive}/{total_len}"),
            )],
            body,
            chunked: false,
        }
    }
}

pub type HttpHandler =
    Arc<dyn Fn(&HttpRequestHead, &[u8]) -> HttpResponseData + Send + Sync + 'static>;

/// Off-lane async `tokio` HTTP/1.1 and HTTPS server.
pub struct HttpServer {
    local_addr: SocketAddr,
    runtime_handle: Handle,
    owned_runtime: Option<OffLaneRuntime>,
    shutdown_tx: watch::Sender<bool>,
    accept_done: Option<mpsc::Receiver<()>>,
    accept_errors: Arc<AtomicU64>,
}

impl HttpServer {
    /// Start the HTTP/HTTPS server on `cfg.bind_addr` using `handler` for each request.
    pub fn start(cfg: HttpServerConfig, handler: HttpHandler) -> io::Result<Self> {
        reactor::assert_not_in_reactor_lane("HttpServer::start");

        let std_listener = std::net::TcpListener::bind(cfg.bind_addr)?;
        std_listener.set_nonblocking(true)?;
        let local_addr = std_listener.local_addr()?;

        let (runtime_handle, owned_runtime) = match cfg.runtime.clone() {
            Some(handle) => (handle, None),
            None => {
                let rt = OffLaneRuntime::start("morze-http-tokio")?;
                (rt.handle().clone(), Some(rt))
            }
        };

        let listener = {
            let _guard = runtime_handle.enter();
            TcpListener::from_std(std_listener)?
        };

        let accept_errors = Arc::clone(&cfg.accept_errors);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);

        let accept_err_counter = Arc::clone(&accept_errors);
        let max_conns = cfg.max_conns.max(1);
        let max_request_bytes = cfg.max_request_bytes;
        let read_timeout = cfg.read_timeout;
        let write_timeout = cfg.write_timeout;
        let tls_acceptor = cfg.tls_config.map(TlsAcceptor::from);

        runtime_handle.spawn(async move {
            accept_loop(
                listener,
                max_conns,
                max_request_bytes,
                read_timeout,
                write_timeout,
                tls_acceptor,
                handler,
                shutdown_rx,
                accept_err_counter,
            )
            .await;
            let _ = done_tx.send(());
        });

        Ok(Self {
            local_addr,
            runtime_handle,
            owned_runtime,
            shutdown_tx,
            accept_done: Some(done_rx),
            accept_errors,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Return a handle to the off-lane `tokio` runtime hosting this server.
    pub fn runtime_handle(&self) -> &Handle {
        &self.runtime_handle
    }

    /// Return the total number of non-transient listener accept errors.
    pub fn accept_errors(&self) -> u64 {
        self.accept_errors.load(Ordering::Relaxed)
    }

    /// Return a cloned handle to the shared accept error counter.
    pub fn accept_errors_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.accept_errors)
    }

    /// Stop accepting new connections, drain/cancel in-flight tasks, and shut down
    /// the owned runtime thread if one was created by [`Self::start`].
    pub fn shutdown(&mut self) {
        if !std::thread::panicking() {
            reactor::assert_not_in_reactor_lane("HttpServer::shutdown");
        }
        let _ = self.shutdown_tx.send(true);
        if let Some(done_rx) = self.accept_done.take() {
            let _ = done_rx.recv();
        }
        if let Some(mut rt) = self.owned_runtime.take() {
            rt.shutdown();
        }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[allow(clippy::too_many_arguments)]
async fn accept_loop(
    listener: TcpListener,
    max_conns: usize,
    max_request_bytes: usize,
    read_timeout: Duration,
    write_timeout: Duration,
    tls_acceptor: Option<TlsAcceptor>,
    handler: HttpHandler,
    mut shutdown_rx: watch::Receiver<bool>,
    accept_errors: Arc<AtomicU64>,
) {
    let conn_sem = Arc::new(Semaphore::new(max_conns));
    let overload_sem = Arc::new(Semaphore::new(max_conns.clamp(4, 32)));
    let mut tasks = JoinSet::new();

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            Some(_) = tasks.join_next(), if !tasks.is_empty() => continue,
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _addr)) => {
                        let _ = stream.set_nodelay(true);
                        if let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() {
                            let conn_handler = Arc::clone(&handler);
                            let conn_shutdown = shutdown_rx.clone();
                            let conn_tls = tls_acceptor.clone();
                            tasks.spawn(async move {
                                let _permit = permit;
                                if let Some(acceptor) = conn_tls {
                                    let mut hs_shutdown = conn_shutdown.clone();
                                    let tls_stream = tokio::select! {
                                        biased;
                                        _ = hs_shutdown.changed() => return,
                                        res = tokio::time::timeout(read_timeout, acceptor.accept(stream)) => {
                                            match res {
                                                Ok(Ok(s)) => s,
                                                Ok(Err(_)) | Err(_) => return,
                                            }
                                        }
                                    };
                                    serve_async_stream(
                                        tls_stream,
                                        max_request_bytes,
                                        read_timeout,
                                        write_timeout,
                                        &conn_handler,
                                        conn_shutdown,
                                    )
                                    .await;
                                } else {
                                    serve_async_stream(
                                        stream,
                                        max_request_bytes,
                                        read_timeout,
                                        write_timeout,
                                        &conn_handler,
                                        conn_shutdown,
                                    )
                                    .await;
                                }
                            });
                        } else if let Ok(permit) = Arc::clone(&overload_sem).try_acquire_owned() {
                            let mut conn_shutdown = shutdown_rx.clone();
                            let conn_tls = tls_acceptor.clone();
                            tasks.spawn(async move {
                                let _permit = permit;
                                let mut out = Vec::with_capacity(128);
                                if write_response(
                                    &mut out,
                                    503,
                                    "Service Unavailable",
                                    "text/plain; charset=utf-8",
                                    b"too many connections\n",
                                    false,
                                )
                                .is_err()
                                {
                                    return;
                                }
                                let deadline = Instant::now() + write_timeout;
                                if let Some(acceptor) = conn_tls {
                                    let tls_stream = tokio::select! {
                                        biased;
                                        _ = conn_shutdown.changed() => return,
                                        res = tokio::time::timeout_at(deadline, acceptor.accept(stream)) => {
                                            match res {
                                                Ok(Ok(s)) => s,
                                                Ok(Err(_)) | Err(_) => return,
                                            }
                                        }
                                    };
                                    let mut s = tls_stream;
                                    let _ = write_all_with_shutdown(&mut s, &out, deadline, &mut conn_shutdown).await;
                                    let _ = tokio::time::timeout_at(deadline, s.shutdown()).await;
                                } else {
                                    let mut s = stream;
                                    let _ = write_all_with_shutdown(&mut s, &out, deadline, &mut conn_shutdown).await;
                                    let _ = tokio::time::timeout_at(deadline, s.shutdown()).await;
                                }
                            });
                        }
                    }
                    Err(_) => {
                        accept_errors.fetch_add(1, Ordering::Relaxed);
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        tokio::select! {
                            biased;
                            _ = shutdown_rx.changed() => break,
                            _ = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {}
                        }
                    }
                }
            }
        }
    }

    drop(listener);
    while tasks.join_next().await.is_some() {}
}

enum PollRead {
    Data(usize),
    Eof,
    TimedOut,
    Shutdown,
    Error,
}

async fn read_with_shutdown<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut [u8],
    deadline: Instant,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> PollRead {
    if *shutdown_rx.borrow() {
        return PollRead::Shutdown;
    }
    tokio::select! {
        biased;
        _ = shutdown_rx.changed() => PollRead::Shutdown,
        res = tokio::time::timeout_at(deadline, stream.read(buf)) => match res {
            Ok(Ok(0)) => PollRead::Eof,
            Ok(Ok(n)) => PollRead::Data(n),
            Ok(Err(_)) => PollRead::Error,
            Err(_) => PollRead::TimedOut,
        },
    }
}

async fn write_all_with_shutdown<S: AsyncWrite + Unpin>(
    stream: &mut S,
    buf: &[u8],
    deadline: Instant,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    if *shutdown_rx.borrow() {
        return false;
    }
    let write_res = tokio::select! {
        biased;
        _ = shutdown_rx.changed() => return false,
        res = tokio::time::timeout_at(deadline, stream.write_all(buf)) => res,
    };
    if !matches!(write_res, Ok(Ok(()))) {
        return false;
    }
    let flush_res = tokio::select! {
        biased;
        _ = shutdown_rx.changed() => return false,
        res = tokio::time::timeout_at(deadline, stream.flush()) => res,
    };
    matches!(flush_res, Ok(Ok(())))
}

async fn send_error<S: AsyncWrite + Unpin>(
    stream: &mut S,
    out: &mut Vec<u8>,
    status: u16,
    reason: &str,
    body: &[u8],
    write_timeout: Duration,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    out.clear();
    if write_response(out, status, reason, "text/plain; charset=utf-8", body, false).is_ok() {
        let _ = write_all_with_shutdown(stream, out, Instant::now() + write_timeout, shutdown_rx)
            .await;
    }
}

async fn serve_async_stream<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    max_request_bytes: usize,
    read_timeout: Duration,
    write_timeout: Duration,
    handler: &HttpHandler,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut read_buf = Vec::with_capacity(READ_SCRATCH_SIZE);
    let mut body_buf = Vec::new();
    let mut write_buf = Vec::with_capacity(512);
    let mut scratch = [0u8; READ_SCRATCH_SIZE];

    while !*shutdown_rx.borrow() {
        // 1. Read and parse request head.
        let mut scan_from = 0usize;
        let head_deadline = Instant::now() + read_timeout;
        let (head, head_len) = loop {
            match parse_request_head_from(&read_buf, &mut scan_from) {
                Ok(Some(parsed)) => break parsed,
                Ok(None) => {
                    if read_buf.len() >= MAX_HEADER_BYTES {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"header too large\n",
                            write_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                        return;
                    }
                    let max_read = (MAX_HEADER_BYTES - read_buf.len()).min(scratch.len());
                    match read_with_shutdown(
                        &mut stream,
                        &mut scratch[..max_read],
                        head_deadline,
                        &mut shutdown_rx,
                    )
                    .await
                    {
                        PollRead::Data(n) => read_buf.extend_from_slice(&scratch[..n]),
                        PollRead::Eof => {
                            if !read_buf.is_empty() {
                                send_error(
                                    &mut stream,
                                    &mut write_buf,
                                    400,
                                    "Bad Request",
                                    b"truncated request\n",
                                    write_timeout,
                                    &mut shutdown_rx,
                                )
                                .await;
                            }
                            return;
                        }
                        PollRead::TimedOut => {
                            if !read_buf.is_empty() {
                                send_error(
                                    &mut stream,
                                    &mut write_buf,
                                    408,
                                    "Request Timeout",
                                    b"request timeout\n",
                                    write_timeout,
                                    &mut shutdown_rx,
                                )
                                .await;
                            }
                            return;
                        }
                        PollRead::Shutdown | PollRead::Error => return,
                    }
                }
                Err(HttpError::HeaderTooLarge) => {
                    send_error(
                        &mut stream,
                        &mut write_buf,
                        400,
                        "Bad Request",
                        b"header too large\n",
                        write_timeout,
                        &mut shutdown_rx,
                    )
                    .await;
                    return;
                }
                Err(_) => {
                    send_error(
                        &mut stream,
                        &mut write_buf,
                        400,
                        "Bad Request",
                        b"malformed request\n",
                        write_timeout,
                        &mut shutdown_rx,
                    )
                    .await;
                    return;
                }
            }
        };

        read_buf.drain(..head_len);

        // 2. Validate Content-Length before allocating or sending 100 Continue.
        if let Some(cl) = head.content_length {
            if cl > max_request_bytes as u64 {
                send_error(
                    &mut stream,
                    &mut write_buf,
                    413,
                    "Payload Too Large",
                    b"request body too large\n",
                    write_timeout,
                    &mut shutdown_rx,
                )
                .await;
                return;
            }
        }

        if head.expect_100_continue && (head.content_length.unwrap_or(0) > 0 || head.chunked) {
            write_buf.clear();
            write_100_continue(&mut write_buf);
            if !write_all_with_shutdown(
                &mut stream,
                &write_buf,
                Instant::now() + write_timeout,
                &mut shutdown_rx,
            )
            .await
            {
                return;
            }
        }

        // 3. Read request body (bounded).
        body_buf.clear();
        if head.chunked {
            let mut dec = ChunkedDecoder::new(max_request_bytes);
            let body_deadline = Instant::now() + read_timeout;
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
                            &mut stream,
                            &mut write_buf,
                            413,
                            "Payload Too Large",
                            b"request body too large\n",
                            write_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                        return;
                    }
                    Err(_) => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"malformed chunked body\n",
                            write_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                        return;
                    }
                }
                match read_with_shutdown(&mut stream, &mut scratch, body_deadline, &mut shutdown_rx)
                    .await
                {
                    PollRead::Data(n) => read_buf.extend_from_slice(&scratch[..n]),
                    PollRead::Eof => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated chunked body\n",
                            write_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                        return;
                    }
                    PollRead::TimedOut => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            408,
                            "Request Timeout",
                            b"request body timeout\n",
                            write_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                        return;
                    }
                    PollRead::Shutdown | PollRead::Error => return,
                }
            }
        } else if let Some(cl) = head.content_length {
            let mut dec = ContentLengthDecoder::new(cl);
            body_buf.reserve((cl as usize).min(64 * 1024));
            let body_deadline = Instant::now() + read_timeout;
            loop {
                let consumed = dec.feed(&read_buf, &mut body_buf);
                if consumed > 0 {
                    read_buf.drain(..consumed);
                }
                if dec.is_done() {
                    break;
                }
                let to_read = (dec.remaining() as usize).min(scratch.len());
                match read_with_shutdown(
                    &mut stream,
                    &mut scratch[..to_read],
                    body_deadline,
                    &mut shutdown_rx,
                )
                .await
                {
                    PollRead::Data(n) => read_buf.extend_from_slice(&scratch[..n]),
                    PollRead::Eof => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated request body\n",
                            write_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                        return;
                    }
                    PollRead::TimedOut => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            408,
                            "Request Timeout",
                            b"request body timeout\n",
                            write_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                        return;
                    }
                    PollRead::Shutdown | PollRead::Error => return,
                }
            }
        }

        // 4. Dispatch handler and write response.
        let resp = handler(&head, &body_buf);
        let is_head = head.method == "HEAD";
        let keep_alive = head.keep_alive && resp.status != 503;

        write_buf.clear();
        let mut hdrs: Vec<(&str, &str)> = Vec::with_capacity(resp.headers.len() + 1);
        let has_ct = resp
            .headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
        if !has_ct && !resp.content_type.is_empty() {
            hdrs.push(("Content-Type", resp.content_type.as_str()));
        }
        for (k, v) in &resp.headers {
            hdrs.push((k.as_str(), v.as_str()));
        }

        let no_body_status =
            (100..=199).contains(&resp.status) || resp.status == 204 || resp.status == 304;
        let use_chunked = resp.chunked
            && !is_head
            && !no_body_status
            && !(resp.status == 206
                && hdrs
                    .iter()
                    .any(|(k, _)| k.eq_ignore_ascii_case("content-range")));
        let write_res = if use_chunked {
            write_response_head(
                &mut write_buf,
                resp.status,
                &resp.reason,
                &hdrs,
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
                &hdrs,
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
                &mut stream,
                &mut write_buf,
                500,
                "Internal Server Error",
                b"invalid handler response\n",
                write_timeout,
                &mut shutdown_rx,
            )
            .await;
            return;
        }

        let write_deadline = Instant::now() + write_timeout;
        if !write_all_with_shutdown(&mut stream, &write_buf, write_deadline, &mut shutdown_rx).await {
            return;
        }
        if !keep_alive {
            let _ = tokio::time::timeout_at(write_deadline, stream.shutdown()).await;
            return;
        }
    }
}

/// Format a `206 Partial Content` or `416 Range Not Satisfiable` response for `data`
/// against an optional `Range` header.
pub fn format_range_response(
    out: &mut Vec<u8>,
    content_type: &str,
    data: &[u8],
    range: Option<crate::ByteRange>,
    keep_alive: bool,
) -> Result<(), HttpError> {
    let total_len = data.len() as u64;
    match range {
        None => write_response_head(
            out,
            200,
            "OK",
            &[("Content-Type", content_type)],
            Some(total_len),
            false,
            keep_alive,
        )
        .map(|()| out.extend_from_slice(data)),
        Some(r) => match r.resolve(total_len) {
            Some((start, end)) => {
                let slice = &data[start as usize..=end as usize];
                write_206_response(out, content_type, start, end, total_len, slice, keep_alive)
            }
            None => {
                let cr = format!("bytes */{total_len}");
                write_response_head(
                    out,
                    416,
                    "Range Not Satisfiable",
                    &[
                        ("Content-Type", "text/plain; charset=utf-8"),
                        ("Content-Range", cr.as_str()),
                    ],
                    Some(0),
                    false,
                    keep_alive,
                )
            }
        },
    }
}
