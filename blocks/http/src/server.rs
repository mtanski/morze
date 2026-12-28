use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::{
    parse_request_head_from, write_100_continue, write_206_response, write_chunk, write_chunk_end,
    write_response, write_response_head, ChunkedDecoder, ContentLengthDecoder, HttpError,
    HttpRequestHead, MAX_HEADER_BYTES,
};

const CHUNK_WRITE_SIZE: usize = 16 * 1024;
const READ_SCRATCH_SIZE: usize = 4096;
const SHUTDOWN_POLL_TIMEOUT: Duration = Duration::from_millis(200);

/// Configuration for the isolated blocking HTTP/1.1 server.
#[derive(Clone)]
pub struct HttpServerConfig {
    pub bind_addr: SocketAddr,
    pub max_request_bytes: usize,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
    pub max_conns: usize,
    #[cfg(feature = "tls")]
    pub tls_config: Option<Arc<rustls::ServerConfig>>,
}

impl std::fmt::Debug for HttpServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut ds = f.debug_struct("HttpServerConfig");
        ds.field("bind_addr", &self.bind_addr)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("read_timeout", &self.read_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("max_conns", &self.max_conns);
        #[cfg(feature = "tls")]
        ds.field("tls_enabled", &self.tls_config.is_some());
        ds.finish()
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
            #[cfg(feature = "tls")]
            tls_config: None,
        }
    }
}

enum ConnStream {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Tls(Box<rustls::StreamOwned<rustls::ServerConnection, TcpStream>>),
}

impl Read for ConnStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Self::Tls(s) => s.read(buf),
        }
    }
}

impl Write for ConnStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Self::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            #[cfg(feature = "tls")]
            Self::Tls(s) => s.flush(),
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

/// Isolated blocking `std::net` HTTP/1.1 server running on its own accept thread.
pub struct HttpServer {
    local_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
}

impl HttpServer {
    /// Start the HTTP server on `cfg.bind_addr` using `handler` for each complete request.
    pub fn start(cfg: HttpServerConfig, handler: HttpHandler) -> io::Result<Self> {
        let listener = TcpListener::bind(cfg.bind_addr)?;
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let active_conns = Arc::new(AtomicUsize::new(0));

        let accept_shutdown = Arc::clone(&shutdown);
        let accept_thread = thread::Builder::new()
            .name("morze-http-accept".to_string())
            .spawn(move || {
                accept_loop(listener, cfg, handler, accept_shutdown, active_conns);
            })?;

        Ok(Self {
            local_addr,
            shutdown,
            accept_thread: Some(accept_thread),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Signal the server to stop accepting connections and join the accept thread.
    pub fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct ActiveConnGuard(Arc<AtomicUsize>);

impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn accept_loop(
    listener: TcpListener,
    cfg: HttpServerConfig,
    handler: HttpHandler,
    shutdown: Arc<AtomicBool>,
    active_conns: Arc<AtomicUsize>,
) {
    let mut workers: Vec<JoinHandle<()>> = Vec::new();
    while !shutdown.load(Ordering::Acquire) {
        workers.retain(|h| !h.is_finished());

        match listener.accept() {
            Ok((stream, _addr)) => {
                let cur = active_conns.fetch_add(1, Ordering::AcqRel);
                if cur >= cfg.max_conns {
                    active_conns.fetch_sub(1, Ordering::AcqRel);
                    // Avoid blocking the accept thread on a slow/stalled peer.
                    let _ = stream.set_nonblocking(true);
                    let _ = stream.set_nodelay(true);
                    let mut out = Vec::with_capacity(128);
                    let _ = write_response(
                        &mut out,
                        503,
                        "Service Unavailable",
                        "text/plain; charset=utf-8",
                        b"too many connections\n",
                        false,
                    );
                    let mut stream = stream;
                    let _ = stream.write(&out);
                    continue;
                }

                let _ = stream.set_nonblocking(false);
                let _ = stream.set_nodelay(true);
                let _ = stream.set_read_timeout(Some(cfg.read_timeout.min(SHUTDOWN_POLL_TIMEOUT)));
                let _ = stream.set_write_timeout(Some(cfg.write_timeout));

                let guard = ActiveConnGuard(Arc::clone(&active_conns));
                let conn_handler = Arc::clone(&handler);
                let conn_shutdown = Arc::clone(&shutdown);
                let max_req = cfg.max_request_bytes;
                let read_timeout = cfg.read_timeout;
                #[cfg(feature = "tls")]
                let tls_config = cfg.tls_config.clone();
                if let Ok(handle) = thread::Builder::new()
                    .name("morze-http-conn".to_string())
                    .spawn(move || {
                        let _guard = guard;
                        let conn = {
                            #[cfg(feature = "tls")]
                            {
                                if let Some(tcfg) = tls_config {
                                    let Ok(sc) = rustls::ServerConnection::new(tcfg) else {
                                        return;
                                    };
                                    ConnStream::Tls(Box::new(rustls::StreamOwned::new(sc, stream)))
                                } else {
                                    ConnStream::Plain(stream)
                                }
                            }
                            #[cfg(not(feature = "tls"))]
                            {
                                ConnStream::Plain(stream)
                            }
                        };
                        handle_connection(
                            conn,
                            max_req,
                            read_timeout,
                            &conn_handler,
                            &conn_shutdown,
                        );
                    })
                {
                    workers.push(handle);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(_) => {
                if shutdown.load(Ordering::Acquire) {
                    break;
                }
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    for handle in workers {
        let _ = handle.join();
    }
}

fn send_error(stream: &mut ConnStream, out: &mut Vec<u8>, status: u16, reason: &str, body: &[u8]) {
    out.clear();
    if write_response(out, status, reason, "text/plain; charset=utf-8", body, false).is_ok() {
        let _ = stream.write_all(out);
        let _ = stream.flush();
    }
}

enum PollRead {
    Data(usize),
    Eof,
    TimedOut,
    Shutdown,
    Error,
}

fn read_with_shutdown(
    stream: &mut ConnStream,
    buf: &mut [u8],
    deadline: Instant,
    shutdown: &AtomicBool,
) -> PollRead {
    loop {
        if shutdown.load(Ordering::Acquire) {
            return PollRead::Shutdown;
        }
        match stream.read(buf) {
            Ok(0) => return PollRead::Eof,
            Ok(n) => return PollRead::Data(n),
            Err(e)
                if e.kind() == io::ErrorKind::TimedOut
                    || e.kind() == io::ErrorKind::WouldBlock =>
            {
                if shutdown.load(Ordering::Acquire) {
                    return PollRead::Shutdown;
                }
                if Instant::now() >= deadline {
                    return PollRead::TimedOut;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return PollRead::Error,
        }
    }
}

fn handle_connection(
    mut stream: ConnStream,
    max_request_bytes: usize,
    read_timeout: Duration,
    handler: &HttpHandler,
    shutdown: &AtomicBool,
) {
    let mut read_buf = Vec::with_capacity(READ_SCRATCH_SIZE);
    let mut body_buf = Vec::new();
    let mut write_buf = Vec::with_capacity(512);
    let mut scratch = [0u8; READ_SCRATCH_SIZE];

    while !shutdown.load(Ordering::Acquire) {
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
                        );
                        return;
                    }
                    let max_read = (MAX_HEADER_BYTES - read_buf.len()).min(scratch.len());
                    match read_with_shutdown(
                        &mut stream,
                        &mut scratch[..max_read],
                        head_deadline,
                        shutdown,
                    ) {
                        PollRead::Data(n) => read_buf.extend_from_slice(&scratch[..n]),
                        PollRead::Eof => {
                            if !read_buf.is_empty() {
                                send_error(
                                    &mut stream,
                                    &mut write_buf,
                                    400,
                                    "Bad Request",
                                    b"truncated request\n",
                                );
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
                                );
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
                    );
                    return;
                }
                Err(_) => {
                    send_error(
                        &mut stream,
                        &mut write_buf,
                        400,
                        "Bad Request",
                        b"malformed request\n",
                    );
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
                );
                return;
            }
        }

        if head.expect_100_continue && (head.content_length.unwrap_or(0) > 0 || head.chunked) {
            write_buf.clear();
            write_100_continue(&mut write_buf);
            if stream.write_all(&write_buf).is_err() || stream.flush().is_err() {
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
                        );
                        return;
                    }
                    Err(_) => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"malformed chunked body\n",
                        );
                        return;
                    }
                }
                match read_with_shutdown(&mut stream, &mut scratch, body_deadline, shutdown) {
                    PollRead::Data(n) => read_buf.extend_from_slice(&scratch[..n]),
                    PollRead::Eof => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated chunked body\n",
                        );
                        return;
                    }
                    PollRead::TimedOut => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            408,
                            "Request Timeout",
                            b"request body timeout\n",
                        );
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
                    shutdown,
                ) {
                    PollRead::Data(n) => read_buf.extend_from_slice(&scratch[..n]),
                    PollRead::Eof => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            400,
                            "Bad Request",
                            b"truncated request body\n",
                        );
                        return;
                    }
                    PollRead::TimedOut => {
                        send_error(
                            &mut stream,
                            &mut write_buf,
                            408,
                            "Request Timeout",
                            b"request body timeout\n",
                        );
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
                && hdrs.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-range")));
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
                b"invalid response headers\n",
            );
            return;
        }

        if stream.write_all(&write_buf).is_err() || stream.flush().is_err() {
            return;
        }
        if !keep_alive {
            return;
        }
    }
}

/// Convenience helper for handlers serving byte-range slices.
pub fn format_range_response(
    out: &mut Vec<u8>,
    content_type: &str,
    data: &[u8],
    range: Option<crate::ByteRange>,
    keep_alive: bool,
) -> Result<(), HttpError> {
    if let Some(r) = range {
        if let Some((start, end)) = r.resolve(data.len() as u64) {
            let slice = &data[start as usize..=end as usize];
            return write_206_response(
                out,
                content_type,
                start,
                end,
                data.len() as u64,
                slice,
                keep_alive,
            );
        }
        return write_response(
            out,
            416,
            "Range Not Satisfiable",
            "text/plain; charset=utf-8",
            b"range not satisfiable\n",
            keep_alive,
        );
    }
    write_response(out, 200, "OK", content_type, data, keep_alive)
}
