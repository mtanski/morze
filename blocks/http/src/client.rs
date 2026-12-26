use std::collections::HashMap;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Mutex;
use std::time::Duration;

use crate::{
    parse_response_head_from, write_request_head, ChunkedDecoder, ContentLengthDecoder, Header,
    HttpError, MAX_HEADER_BYTES,
};

const READ_SCRATCH_SIZE: usize = 8192;
const MAX_INTERIM_RESPONSES: usize = 4;
const MAX_PREALLOC_BODY_BYTES: u64 = 64 * 1024;
const MAX_IDLE_HOSTS: usize = 64;

/// Configuration for the blocking keep-alive HTTP/1.1 client.
#[derive(Debug, Clone)]
pub struct HttpClientConfig {
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
    pub max_response_bytes: usize,
    pub max_idle_per_host: usize,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(5),
            max_response_bytes: 16 * 1024 * 1024,
            max_idle_per_host: 4,
        }
    }
}

/// Complete HTTP response returned by [`HttpClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub reason: String,
    pub headers: Vec<Header>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    /// Return the first header value matching `name` (ASCII case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value.as_str())
    }
}

/// Error returned by [`HttpClient`] operations.
#[derive(Debug)]
pub enum HttpClientError {
    InvalidUrl(String),
    Http(HttpError),
    Io(io::Error),
    ResponseTooLarge { size: u64, limit: usize },
    UnexpectedEof,
}

impl fmt::Display for HttpClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HttpClientError::InvalidUrl(u) => write!(f, "invalid url: {u}"),
            HttpClientError::Http(e) => write!(f, "{e}"),
            HttpClientError::Io(e) => write!(f, "io error: {e}"),
            HttpClientError::ResponseTooLarge { size, limit } => {
                write!(f, "response size {size} exceeds limit {limit}")
            }
            HttpClientError::UnexpectedEof => write!(f, "unexpected EOF reading http response"),
        }
    }
}

impl std::error::Error for HttpClientError {}

impl From<io::Error> for HttpClientError {
    fn from(e: io::Error) -> Self {
        HttpClientError::Io(e)
    }
}

impl From<HttpError> for HttpClientError {
    fn from(e: HttpError) -> Self {
        HttpClientError::Http(e)
    }
}

struct ParsedUrl<'a> {
    authority: &'a str,
    target: String,
}

fn parse_http_url(url: &str) -> Result<ParsedUrl<'_>, HttpClientError> {
    if url.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(HttpClientError::InvalidUrl(url.to_string()));
    }
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| HttpClientError::InvalidUrl(url.to_string()))?;
    // Strip any #fragment before splitting authority and target.
    let without_fragment = match rest.find('#') {
        Some(idx) => &rest[..idx],
        None => rest,
    };
    let (authority, target) = match without_fragment.find(['/', '?']) {
        Some(idx) => {
            let auth = &without_fragment[..idx];
            let tail = &without_fragment[idx..];
            let tgt = if tail.starts_with('?') {
                format!("/{tail}")
            } else {
                tail.to_string()
            };
            (auth, tgt)
        }
        None => (without_fragment, "/".to_string()),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(HttpClientError::InvalidUrl(url.to_string()));
    }
    Ok(ParsedUrl { authority, target })
}

fn is_idempotent_method(method: &str) -> bool {
    matches!(method, "GET" | "HEAD" | "OPTIONS")
}

fn resolve_authority(authority: &str) -> Result<Vec<SocketAddr>, HttpClientError> {
    let has_port = if let Some(after_bracket) = authority.strip_prefix('[') {
        after_bracket
            .split_once("]:")
            .map(|(_, p)| !p.is_empty())
            .unwrap_or(false)
    } else {
        authority.contains(':')
    };
    let host_port = if has_port {
        authority.to_string()
    } else {
        format!("{authority}:80")
    };
    let mut addrs: Vec<SocketAddr> = host_port.to_socket_addrs()?.collect();
    if addrs.is_empty() {
        return Err(HttpClientError::InvalidUrl(authority.to_string()));
    }
    // Prefer IPv6 addresses first and fall back to IPv4 on failure, preserving
    // DNS order within each address family.
    addrs.sort_by_key(|a| if a.is_ipv6() { 0u8 } else { 1u8 });
    Ok(addrs)
}

/// Attempt `TcpStream::connect_timeout` across `addrs` in order, returning the
/// first connected stream or the last error encountered.
pub fn connect_addrs(addrs: &[SocketAddr], connect_timeout: Duration) -> io::Result<TcpStream> {
    let mut last_err: Option<io::Error> = None;
    for addr in addrs {
        match TcpStream::connect_timeout(addr, connect_timeout) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "no socket addresses to connect")
    }))
}

fn is_retryable_stale_error(err: &HttpClientError) -> bool {
    match err {
        HttpClientError::UnexpectedEof => true,
        HttpClientError::Io(e) => matches!(
            e.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::UnexpectedEof
        ),
        _ => false,
    }
}

/// Blocking `std::net::TcpStream` HTTP/1.1 client with per-host keep-alive pooling.
pub struct HttpClient {
    config: HttpClientConfig,
    pool: Mutex<HashMap<String, Vec<TcpStream>>>,
}

impl HttpClient {
    pub fn new(config: HttpClientConfig) -> Self {
        Self {
            config,
            pool: Mutex::new(HashMap::new()),
        }
    }

    pub fn get(&self, url: &str) -> Result<HttpResponse, HttpClientError> {
        self.request("GET", url, &[], &[])
    }

    pub fn post(
        &self,
        url: &str,
        content_type: &str,
        body: &[u8],
    ) -> Result<HttpResponse, HttpClientError> {
        let headers = [("Content-Type", content_type)];
        self.request("POST", url, &headers, body)
    }

    pub fn request(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, HttpClientError> {
        let parsed = parse_http_url(url)?;
        let pool_key = parsed.authority.to_string();

        let mut req_buf = Vec::with_capacity(256 + body.len());
        let content_length = if body.is_empty() && (method == "GET" || method == "HEAD") {
            None
        } else {
            Some(body.len() as u64)
        };
        write_request_head(
            &mut req_buf,
            method,
            &parsed.target,
            parsed.authority,
            headers,
            content_length,
            false,
            true,
        )?;
        req_buf.extend_from_slice(body);

        // First attempt may reuse a pooled keep-alive connection; retry once on
        // stale EOF/reset only for idempotent methods.
        for attempt in 0..2 {
            let (mut stream, reused) = if attempt == 0 {
                match self.pop_idle(&pool_key) {
                    Some(s) => (s, true),
                    None => (self.connect(parsed.authority)?, false),
                }
            } else {
                (self.connect(parsed.authority)?, false)
            };

            match self.send_and_read(&mut stream, method, &req_buf) {
                Ok((resp, can_reuse)) => {
                    if can_reuse {
                        self.push_idle(pool_key, stream);
                    }
                    return Ok(resp);
                }
                Err(err)
                    if reused
                        && attempt == 0
                        && is_idempotent_method(method)
                        && is_retryable_stale_error(&err) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Err(HttpClientError::UnexpectedEof)
    }

    fn pop_idle(&self, key: &str) -> Option<TcpStream> {
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        let stream = guard.get_mut(key).and_then(Vec::pop);
        if guard.get(key).is_some_and(Vec::is_empty) {
            guard.remove(key);
        }
        stream
    }

    fn push_idle(&self, key: String, stream: TcpStream) {
        if self.config.max_idle_per_host == 0 {
            return;
        }
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.contains_key(&key) && guard.len() >= MAX_IDLE_HOSTS {
            return;
        }
        let list = guard.entry(key).or_default();
        if list.len() < self.config.max_idle_per_host {
            list.push(stream);
        }
    }

    fn connect(&self, authority: &str) -> Result<TcpStream, HttpClientError> {
        let addrs = resolve_authority(authority)?;
        let stream = connect_addrs(&addrs, self.config.connect_timeout)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(self.config.read_timeout))?;
        stream.set_write_timeout(Some(self.config.write_timeout))?;
        Ok(stream)
    }

    fn send_and_read(
        &self,
        stream: &mut TcpStream,
        method: &str,
        req_buf: &[u8],
    ) -> Result<(HttpResponse, bool), HttpClientError> {
        stream.write_all(req_buf)?;
        stream.flush()?;

        let mut read_buf = Vec::with_capacity(READ_SCRATCH_SIZE);
        let mut scratch = [0u8; READ_SCRATCH_SIZE];

        // Skip any 1xx interim responses (such as 100 Continue), bounded to prevent loops.
        let mut interim_count = 0usize;
        let head = loop {
            let mut scan_from = 0usize;
            let (h, head_len) = loop {
                match parse_response_head_from(&read_buf, &mut scan_from) {
                    Ok(Some(parsed)) => break parsed,
                    Ok(None) => {
                        if read_buf.len() >= MAX_HEADER_BYTES {
                            return Err(HttpClientError::Http(HttpError::HeaderTooLarge));
                        }
                        let max_read = (MAX_HEADER_BYTES - read_buf.len()).min(scratch.len());
                        match stream.read(&mut scratch[..max_read]) {
                            Ok(0) => return Err(HttpClientError::UnexpectedEof),
                            Ok(n) => read_buf.extend_from_slice(&scratch[..n]),
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(e) => return Err(HttpClientError::Io(e)),
                        }
                    }
                    Err(e) => return Err(HttpClientError::Http(e)),
                }
            };
            read_buf.drain(..head_len);
            if (100..200).contains(&h.status) && h.status != 101 {
                interim_count += 1;
                if interim_count > MAX_INTERIM_RESPONSES {
                    return Err(HttpClientError::Http(HttpError::Parse(
                        "too many 1xx interim responses".to_string(),
                    )));
                }
                continue;
            }
            break h;
        };

        let no_body = method == "HEAD" || head.status == 204 || head.status == 304;
        let mut body = Vec::new();
        let mut close_delimited = false;

        if !no_body {
            if let Some(cl) = head.content_length {
                if cl > self.config.max_response_bytes as u64 {
                    return Err(HttpClientError::ResponseTooLarge {
                        size: cl,
                        limit: self.config.max_response_bytes,
                    });
                }
                body.reserve(cl.min(MAX_PREALLOC_BODY_BYTES) as usize);
                let mut dec = ContentLengthDecoder::new(cl);
                loop {
                    let consumed = dec.feed(&read_buf, &mut body);
                    if consumed > 0 {
                        read_buf.drain(..consumed);
                    }
                    if dec.is_done() {
                        break;
                    }
                    let to_read = (dec.remaining() as usize).min(scratch.len());
                    match stream.read(&mut scratch[..to_read]) {
                        Ok(0) => return Err(HttpClientError::UnexpectedEof),
                        Ok(n) => read_buf.extend_from_slice(&scratch[..n]),
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(HttpClientError::Io(e)),
                    }
                }
            } else if head.chunked {
                let mut dec = ChunkedDecoder::new(self.config.max_response_bytes);
                loop {
                    match dec.decode(&read_buf, &mut body) {
                        Ok(consumed) => {
                            if consumed > 0 {
                                read_buf.drain(..consumed);
                            }
                            if dec.is_done() {
                                break;
                            }
                        }
                        Err(HttpError::BodyTooLarge) => {
                            return Err(HttpClientError::ResponseTooLarge {
                                size: self.config.max_response_bytes as u64 + 1,
                                limit: self.config.max_response_bytes,
                            });
                        }
                        Err(e) => return Err(HttpClientError::Http(e)),
                    }
                    match stream.read(&mut scratch) {
                        Ok(0) => return Err(HttpClientError::UnexpectedEof),
                        Ok(n) => read_buf.extend_from_slice(&scratch[..n]),
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(HttpClientError::Io(e)),
                    }
                }
            } else {
                close_delimited = true;
                if read_buf.len() > self.config.max_response_bytes {
                    return Err(HttpClientError::ResponseTooLarge {
                        size: read_buf.len() as u64,
                        limit: self.config.max_response_bytes,
                    });
                }
                body.extend_from_slice(&read_buf);
                read_buf.clear();
                loop {
                    match stream.read(&mut scratch) {
                        Ok(0) => break,
                        Ok(n) => {
                            let new_len = body.len() + n;
                            if new_len > self.config.max_response_bytes {
                                return Err(HttpClientError::ResponseTooLarge {
                                    size: new_len as u64,
                                    limit: self.config.max_response_bytes,
                                });
                            }
                            body.extend_from_slice(&scratch[..n]);
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(HttpClientError::Io(e)),
                    }
                }
            }
        }

        let can_reuse = head.keep_alive && !close_delimited && read_buf.is_empty();
        Ok((
            HttpResponse {
                status: head.status,
                reason: head.reason,
                headers: head.headers,
                body,
            },
            can_reuse,
        ))
    }
}
