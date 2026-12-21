pub mod runtime;
pub mod server;
pub mod tls;

pub use runtime::{OffLaneRuntime, OffLaneRuntimeConfig};

use std::fmt;
use std::io::Write as _;

/// Maximum allowed size of an HTTP header block (request line / status line + headers + CRLFCRLF).
pub const MAX_HEADER_BYTES: usize = 16 * 1024;

/// Maximum allowed number of headers in a single HTTP message.
pub const MAX_HEADERS: usize = 64;

/// Maximum allowed length of a chunk-size line (including optional extensions and CRLF).
pub const MAX_CHUNK_LINE_BYTES: usize = 128;

/// Errors produced by HTTP/1.1 parsing and body decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HttpError {
    HeaderTooLarge,
    TooManyHeaders,
    MalformedHeader,
    InvalidControlByte,
    ConflictingContentLength,
    InvalidContentLength,
    ContentLengthAndTransferEncoding,
    UnsupportedTransferEncoding,
    InvalidVersion,
    InvalidStatusCode,
    InvalidTarget,
    InvalidMethod,
    InvalidRange,
    InvalidChunkSize,
    MalformedChunk,
    BodyTooLarge,
    Parse(String),
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HttpError::HeaderTooLarge => {
                write!(f, "http header block exceeds {MAX_HEADER_BYTES} bytes")
            }
            HttpError::TooManyHeaders => write!(f, "http header count exceeds {MAX_HEADERS}"),
            HttpError::MalformedHeader => write!(f, "malformed http header"),
            HttpError::InvalidControlByte => write!(f, "invalid control byte in http message"),
            HttpError::ConflictingContentLength => write!(f, "conflicting Content-Length headers"),
            HttpError::InvalidContentLength => write!(f, "invalid Content-Length header"),
            HttpError::ContentLengthAndTransferEncoding => {
                write!(f, "both Content-Length and Transfer-Encoding present")
            }
            HttpError::UnsupportedTransferEncoding => write!(f, "unsupported Transfer-Encoding"),
            HttpError::InvalidVersion => write!(f, "unsupported HTTP version"),
            HttpError::InvalidStatusCode => write!(f, "invalid HTTP status code"),
            HttpError::InvalidTarget => write!(f, "invalid HTTP request target"),
            HttpError::InvalidMethod => write!(f, "invalid HTTP method"),
            HttpError::InvalidRange => write!(f, "invalid Range header"),
            HttpError::InvalidChunkSize => write!(f, "invalid chunk size"),
            HttpError::MalformedChunk => write!(f, "malformed chunked body"),
            HttpError::BodyTooLarge => write!(f, "http body exceeds configured limit"),
            HttpError::Parse(msg) => write!(f, "http parse error: {msg}"),
        }
    }
}

impl std::error::Error for HttpError {}

/// A single parsed HTTP header name/value pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub name: String,
    pub value: String,
}

/// Parsed HTTP byte range (`Range: bytes=start-end` or `Range: bytes=start-`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: Option<u64>,
}

impl ByteRange {
    /// Resolve this range against a resource of `total_len` bytes.
    /// Returns inclusive `(start, end)` if satisfiable, or `None` otherwise.
    pub fn resolve(&self, total_len: u64) -> Option<(u64, u64)> {
        if total_len == 0 || self.start >= total_len {
            return None;
        }
        let end = match self.end {
            Some(e) => e.min(total_len - 1),
            None => total_len - 1,
        };
        if self.start > end {
            None
        } else {
            Some((self.start, end))
        }
    }
}

/// Parsed HTTP/1.x request head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequestHead {
    pub method: String,
    pub target: String,
    pub path: String,
    pub query: String,
    /// Minor HTTP version: `0` for HTTP/1.0, `1` for HTTP/1.1.
    pub version: u8,
    pub headers: Vec<Header>,
    pub content_length: Option<u64>,
    pub chunked: bool,
    pub keep_alive: bool,
    pub expect_100_continue: bool,
    pub range: Option<ByteRange>,
}

impl HttpRequestHead {
    /// Return the first header value matching `name` (ASCII case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value.as_str())
    }
}

/// Parsed HTTP/1.x response head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponseHead {
    /// Minor HTTP version: `0` for HTTP/1.0, `1` for HTTP/1.1.
    pub version: u8,
    pub status: u16,
    pub reason: String,
    pub headers: Vec<Header>,
    pub content_length: Option<u64>,
    pub chunked: bool,
    pub keep_alive: bool,
}

impl HttpResponseHead {
    /// Return the first header value matching `name` (ASCII case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value.as_str())
    }
}

/// Find the end offset (exclusive) of the header block terminated by `\r\n\r\n`,
/// starting the scan at `start` (backing up by 3 bytes so boundary-straddling
/// terminators are never missed).
pub fn find_header_end_from(buf: &[u8], start: usize) -> Option<usize> {
    if buf.len() < 4 {
        return None;
    }
    let from = start.saturating_sub(3).min(buf.len() - 4);
    buf[from..]
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| from + pos + 4)
}

/// Find the end offset (exclusive) of the header block terminated by `\r\n\r\n`.
pub fn find_header_end(buf: &[u8]) -> Option<usize> {
    find_header_end_from(buf, 0)
}

fn is_tchar(b: u8) -> bool {
    matches!(
        b,
        b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.'
            | b'^' | b'_' | b'`' | b'|' | b'~'
            | b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z'
    )
}

fn is_valid_token(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(is_tchar)
}

fn validate_header_value(raw: &[u8]) -> Result<String, HttpError> {
    for &b in raw {
        if b == b'\r' || b == b'\n' || b == 0x7f || (b < 0x20 && b != b'\t') {
            return Err(HttpError::InvalidControlByte);
        }
    }
    let s = std::str::from_utf8(raw).map_err(|_| HttpError::MalformedHeader)?;
    Ok(s.trim_matches(|c| c == ' ' || c == '\t').to_string())
}

fn parse_content_length_value(raw: &str) -> Result<u64, HttpError> {
    let trimmed = raw.trim_matches(|c| c == ' ' || c == '\t');
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(HttpError::InvalidContentLength);
    }
    trimmed
        .parse::<u64>()
        .map_err(|_| HttpError::InvalidContentLength)
}

fn parse_range_header(raw: &str) -> Result<ByteRange, HttpError> {
    let trimmed = raw.trim_matches(|c| c == ' ' || c == '\t');
    let rest = trimmed
        .strip_prefix("bytes=")
        .ok_or(HttpError::InvalidRange)?;
    if rest.is_empty() || rest.contains(',') {
        return Err(HttpError::InvalidRange);
    }
    let (start_s, end_s) = rest.split_once('-').ok_or(HttpError::InvalidRange)?;
    if start_s.is_empty() || !start_s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(HttpError::InvalidRange);
    }
    let start = start_s.parse::<u64>().map_err(|_| HttpError::InvalidRange)?;
    let end = if end_s.is_empty() {
        None
    } else {
        if !end_s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(HttpError::InvalidRange);
        }
        let e = end_s.parse::<u64>().map_err(|_| HttpError::InvalidRange)?;
        if start > e {
            return Err(HttpError::InvalidRange);
        }
        Some(e)
    };
    Ok(ByteRange { start, end })
}

struct FramingInfo {
    headers: Vec<Header>,
    content_length: Option<u64>,
    chunked: bool,
    keep_alive: bool,
    expect_100_continue: bool,
    range: Option<ByteRange>,
}

fn process_headers(
    raw_headers: &[httparse::Header<'_>],
    version: u8,
    parse_range: bool,
) -> Result<FramingInfo, HttpError> {
    if raw_headers.len() > MAX_HEADERS {
        return Err(HttpError::TooManyHeaders);
    }
    let mut headers = Vec::with_capacity(raw_headers.len());
    let mut content_length: Option<u64> = None;
    let mut has_transfer_encoding = false;
    let mut chunked = false;
    let mut conn_close = false;
    let mut conn_keep_alive = false;
    let mut expect_100_continue = false;
    let mut range: Option<ByteRange> = None;

    for h in raw_headers {
        if !is_valid_token(h.name) {
            return Err(HttpError::MalformedHeader);
        }
        let value = validate_header_value(h.value)?;

        if h.name.eq_ignore_ascii_case("content-length") {
            for part in value.split(',') {
                let parsed = parse_content_length_value(part)?;
                if let Some(prev) = content_length {
                    if prev != parsed {
                        return Err(HttpError::ConflictingContentLength);
                    }
                } else {
                    content_length = Some(parsed);
                }
            }
        } else if h.name.eq_ignore_ascii_case("transfer-encoding") {
            if has_transfer_encoding {
                return Err(HttpError::UnsupportedTransferEncoding);
            }
            has_transfer_encoding = true;
            let mut count = 0usize;
            for part in value.split(',') {
                let tok = part.trim_matches(|c| c == ' ' || c == '\t');
                if tok.is_empty() {
                    return Err(HttpError::UnsupportedTransferEncoding);
                }
                count += 1;
                if !tok.eq_ignore_ascii_case("chunked") || count > 1 {
                    return Err(HttpError::UnsupportedTransferEncoding);
                }
                chunked = true;
            }
            if count == 0 {
                return Err(HttpError::UnsupportedTransferEncoding);
            }
        } else if h.name.eq_ignore_ascii_case("connection") {
            for part in value.split(',') {
                let tok = part.trim_matches(|c| c == ' ' || c == '\t');
                if tok.eq_ignore_ascii_case("close") {
                    conn_close = true;
                } else if tok.eq_ignore_ascii_case("keep-alive") {
                    conn_keep_alive = true;
                }
            }
        } else if h.name.eq_ignore_ascii_case("expect") {
            if value.eq_ignore_ascii_case("100-continue") {
                expect_100_continue = true;
            }
        } else if parse_range && h.name.eq_ignore_ascii_case("range") && range.is_none() {
            range = Some(parse_range_header(&value)?);
        }

        headers.push(Header {
            name: h.name.to_string(),
            value,
        });
    }

    if content_length.is_some() && has_transfer_encoding {
        return Err(HttpError::ContentLengthAndTransferEncoding);
    }

    let keep_alive = match version {
        1 => !conn_close,
        0 => conn_keep_alive && !conn_close,
        _ => return Err(HttpError::InvalidVersion),
    };

    // RFC 9110: Expect: 100-continue only applies to HTTP/1.1+.
    let expect_100_continue = version == 1 && expect_100_continue;

    Ok(FramingInfo {
        headers,
        content_length,
        chunked,
        keep_alive,
        expect_100_continue,
        range,
    })
}

/// Parse an HTTP/1.x request head from `buf`, updating `scan_from` to avoid
/// O(n^2) re-scanning of partial reads.
///
/// Returns `Ok(None)` if `buf` does not yet contain a complete header block.
/// On success, returns the parsed head and the exact byte offset where the body begins.
pub fn parse_request_head_from(
    buf: &[u8],
    scan_from: &mut usize,
) -> Result<Option<(HttpRequestHead, usize)>, HttpError> {
    if let Some(end) = find_header_end_from(buf, *scan_from) {
        if end > MAX_HEADER_BYTES {
            return Err(HttpError::HeaderTooLarge);
        }
    } else if buf.len() >= MAX_HEADER_BYTES {
        return Err(HttpError::HeaderTooLarge);
    } else {
        *scan_from = buf.len();
        return Ok(None);
    }

    let mut raw_headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut raw_headers);
    let head_len = match req.parse(buf) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => {
            if buf.len() >= MAX_HEADER_BYTES {
                return Err(HttpError::HeaderTooLarge);
            }
            return Ok(None);
        }
        Err(httparse::Error::TooManyHeaders) => return Err(HttpError::TooManyHeaders),
        Err(httparse::Error::Version) => return Err(HttpError::InvalidVersion),
        Err(e) => return Err(HttpError::Parse(e.to_string())),
    };

    if head_len > MAX_HEADER_BYTES {
        return Err(HttpError::HeaderTooLarge);
    }

    let method = req.method.ok_or(HttpError::InvalidMethod)?;
    if !is_valid_token(method) {
        return Err(HttpError::InvalidMethod);
    }

    let target = req.path.ok_or(HttpError::InvalidTarget)?;
    if target.is_empty() || target.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(HttpError::InvalidTarget);
    }

    let version = req.version.ok_or(HttpError::InvalidVersion)?;
    if version > 1 {
        return Err(HttpError::InvalidVersion);
    }

    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (target.to_string(), String::new()),
    };

    let framing = process_headers(req.headers, version, true)?;

    Ok(Some((
        HttpRequestHead {
            method: method.to_string(),
            target: target.to_string(),
            path,
            query,
            version,
            headers: framing.headers,
            content_length: framing.content_length,
            chunked: framing.chunked,
            keep_alive: framing.keep_alive,
            expect_100_continue: framing.expect_100_continue,
            range: framing.range,
        },
        head_len,
    )))
}

/// Parse an HTTP/1.x request head from `buf`.
///
/// Returns `Ok(None)` if `buf` does not yet contain a complete header block.
/// On success, returns the parsed head and the exact byte offset where the body begins.
pub fn parse_request_head(buf: &[u8]) -> Result<Option<(HttpRequestHead, usize)>, HttpError> {
    let mut scan_from = 0;
    parse_request_head_from(buf, &mut scan_from)
}

/// Parse an HTTP/1.x response head from `buf`, updating `scan_from` to avoid
/// O(n^2) re-scanning of partial reads.
///
/// Returns `Ok(None)` if `buf` does not yet contain a complete header block.
/// On success, returns the parsed head and the exact byte offset where the body begins.
pub fn parse_response_head_from(
    buf: &[u8],
    scan_from: &mut usize,
) -> Result<Option<(HttpResponseHead, usize)>, HttpError> {
    if let Some(end) = find_header_end_from(buf, *scan_from) {
        if end > MAX_HEADER_BYTES {
            return Err(HttpError::HeaderTooLarge);
        }
    } else if buf.len() >= MAX_HEADER_BYTES {
        return Err(HttpError::HeaderTooLarge);
    } else {
        *scan_from = buf.len();
        return Ok(None);
    }

    let mut raw_headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut res = httparse::Response::new(&mut raw_headers);
    let head_len = match res.parse(buf) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => {
            if buf.len() >= MAX_HEADER_BYTES {
                return Err(HttpError::HeaderTooLarge);
            }
            return Ok(None);
        }
        Err(httparse::Error::TooManyHeaders) => return Err(HttpError::TooManyHeaders),
        Err(httparse::Error::Version) => return Err(HttpError::InvalidVersion),
        Err(httparse::Error::Status) => return Err(HttpError::InvalidStatusCode),
        Err(e) => return Err(HttpError::Parse(e.to_string())),
    };

    if head_len > MAX_HEADER_BYTES {
        return Err(HttpError::HeaderTooLarge);
    }

    let version = res.version.ok_or(HttpError::InvalidVersion)?;
    if version > 1 {
        return Err(HttpError::InvalidVersion);
    }

    let status = res.code.ok_or(HttpError::InvalidStatusCode)?;
    if !(100..=599).contains(&status) {
        return Err(HttpError::InvalidStatusCode);
    }

    let reason_raw = res.reason.unwrap_or("");
    let reason = validate_header_value(reason_raw.as_bytes())?;

    let framing = process_headers(res.headers, version, false)?;

    Ok(Some((
        HttpResponseHead {
            version,
            status,
            reason,
            headers: framing.headers,
            content_length: framing.content_length,
            chunked: framing.chunked,
            keep_alive: framing.keep_alive,
        },
        head_len,
    )))
}

/// Parse an HTTP/1.x response head from `buf`.
///
/// Returns `Ok(None)` if `buf` does not yet contain a complete header block.
/// On success, returns the parsed head and the exact byte offset where the body begins.
pub fn parse_response_head(buf: &[u8]) -> Result<Option<(HttpResponseHead, usize)>, HttpError> {
    let mut scan_from = 0;
    parse_response_head_from(buf, &mut scan_from)
}

/// Streaming decoder for `Content-Length` framed HTTP bodies.
#[derive(Debug, Clone)]
pub struct ContentLengthDecoder {
    remaining: u64,
}

impl ContentLengthDecoder {
    pub fn new(total: u64) -> Self {
        Self { remaining: total }
    }

    pub fn remaining(&self) -> u64 {
        self.remaining
    }

    pub fn is_done(&self) -> bool {
        self.remaining == 0
    }

    /// Consume up to `self.remaining` bytes from `input` and append them to `out`.
    /// Returns the number of bytes consumed from `input`.
    pub fn feed(&mut self, input: &[u8], out: &mut Vec<u8>) -> usize {
        let take = (input.len() as u64).min(self.remaining) as usize;
        out.extend_from_slice(&input[..take]);
        self.remaining -= take as u64;
        take
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkState {
    SizeLine,
    Data { remaining: usize },
    DataCr,
    DataLf,
    TrailerStart,
    TrailerLine { count: usize },
    TrailerEndLf,
    Done,
}

/// Streaming decoder for `Transfer-Encoding: chunked` HTTP bodies.
#[derive(Debug, Clone)]
pub struct ChunkedDecoder {
    state: ChunkState,
    line_buf: Vec<u8>,
    max_body_bytes: usize,
    bytes_decoded: usize,
    trailer_bytes: usize,
}

impl ChunkedDecoder {
    pub fn new(max_body_bytes: usize) -> Self {
        Self {
            state: ChunkState::SizeLine,
            line_buf: Vec::new(),
            max_body_bytes,
            bytes_decoded: 0,
            trailer_bytes: 0,
        }
    }

    pub fn is_done(&self) -> bool {
        self.state == ChunkState::Done
    }

    pub fn bytes_decoded(&self) -> usize {
        self.bytes_decoded
    }

    /// Incrementally decode bytes from `input`, appending payload bytes to `out`.
    /// Returns the number of bytes consumed from `input`.
    pub fn decode(&mut self, input: &[u8], out: &mut Vec<u8>) -> Result<usize, HttpError> {
        let mut pos = 0usize;
        while pos < input.len() {
            match self.state {
                ChunkState::Done => break,
                ChunkState::Data { remaining } => {
                    let take = (input.len() - pos).min(remaining);
                    out.extend_from_slice(&input[pos..pos + take]);
                    pos += take;
                    self.bytes_decoded += take;
                    let left = remaining - take;
                    if left == 0 {
                        self.state = ChunkState::DataCr;
                    } else {
                        self.state = ChunkState::Data { remaining: left };
                    }
                }
                ChunkState::DataCr => {
                    if input[pos] != b'\r' {
                        return Err(HttpError::MalformedChunk);
                    }
                    pos += 1;
                    self.state = ChunkState::DataLf;
                }
                ChunkState::DataLf => {
                    if input[pos] != b'\n' {
                        return Err(HttpError::MalformedChunk);
                    }
                    pos += 1;
                    self.state = ChunkState::SizeLine;
                }
                ChunkState::SizeLine => {
                    let b = input[pos];
                    pos += 1;
                    self.line_buf.push(b);
                    if self.line_buf.len() > MAX_CHUNK_LINE_BYTES {
                        return Err(HttpError::InvalidChunkSize);
                    }
                    if b == b'\n' {
                        if self.line_buf.len() < 3
                            || self.line_buf[self.line_buf.len() - 2] != b'\r'
                        {
                            return Err(HttpError::MalformedChunk);
                        }
                        let line = &self.line_buf[..self.line_buf.len() - 2];
                        let size = parse_chunk_size_line(line)?;
                        self.line_buf.clear();
                        if size == 0 {
                            self.state = ChunkState::TrailerStart;
                        } else {
                            let new_total = self
                                .bytes_decoded
                                .checked_add(size)
                                .ok_or(HttpError::BodyTooLarge)?;
                            if new_total > self.max_body_bytes {
                                return Err(HttpError::BodyTooLarge);
                            }
                            self.state = ChunkState::Data { remaining: size };
                        }
                    } else if b == b'\r' {
                        // Must be followed immediately by '\n'
                    } else if b < 0x20 && b != b'\t' || b == 0x7f {
                        return Err(HttpError::InvalidControlByte);
                    }
                }
                ChunkState::TrailerStart => {
                    let b = input[pos];
                    pos += 1;
                    if b == b'\r' {
                        self.state = ChunkState::TrailerEndLf;
                    } else if b == b'\n' {
                        return Err(HttpError::MalformedChunk);
                    } else {
                        self.trailer_bytes += 1;
                        if self.trailer_bytes > MAX_HEADER_BYTES {
                            return Err(HttpError::HeaderTooLarge);
                        }
                        self.line_buf.push(b);
                        self.state = ChunkState::TrailerLine { count: 1 };
                    }
                }
                ChunkState::TrailerLine { count } => {
                    let b = input[pos];
                    pos += 1;
                    self.trailer_bytes += 1;
                    if self.trailer_bytes > MAX_HEADER_BYTES {
                        return Err(HttpError::HeaderTooLarge);
                    }
                    self.line_buf.push(b);
                    if b == b'\n' {
                        if self.line_buf.len() < 2
                            || self.line_buf[self.line_buf.len() - 2] != b'\r'
                        {
                            return Err(HttpError::MalformedChunk);
                        }
                        let line = &self.line_buf[..self.line_buf.len() - 2];
                        if line.is_empty() {
                            self.line_buf.clear();
                            self.state = ChunkState::Done;
                        } else {
                            if count > MAX_HEADERS {
                                return Err(HttpError::TooManyHeaders);
                            }
                            let (name, val) = std::str::from_utf8(line)
                                .map_err(|_| HttpError::MalformedChunk)?
                                .split_once(':')
                                .ok_or(HttpError::MalformedChunk)?;
                            if !is_valid_token(name) {
                                return Err(HttpError::MalformedHeader);
                            }
                            validate_header_value(val.as_bytes())?;
                            self.line_buf.clear();
                            self.state = ChunkState::TrailerLine { count: count + 1 };
                        }
                    } else if b != b'\r' && ((b < 0x20 && b != b'\t') || b == 0x7f) {
                        return Err(HttpError::InvalidControlByte);
                    }
                }
                ChunkState::TrailerEndLf => {
                    if input[pos] != b'\n' {
                        return Err(HttpError::MalformedChunk);
                    }
                    pos += 1;
                    self.state = ChunkState::Done;
                }
            }
        }
        Ok(pos)
    }
}

fn parse_chunk_size_line(line: &[u8]) -> Result<usize, HttpError> {
    let hex_part = match line.iter().position(|&b| b == b';') {
        Some(idx) => {
            // Reject control bytes in chunk extension.
            if line[idx + 1..]
                .iter()
                .any(|&b| b == b'\r' || b == b'\n' || b == 0x7f || (b < 0x20 && b != b'\t'))
            {
                return Err(HttpError::InvalidControlByte);
            }
            &line[..idx]
        }
        None => line,
    };
    if hex_part.is_empty() || !hex_part.iter().all(|b| b.is_ascii_hexdigit()) {
        return Err(HttpError::InvalidChunkSize);
    }
    let s = std::str::from_utf8(hex_part).map_err(|_| HttpError::InvalidChunkSize)?;
    usize::from_str_radix(s, 16).map_err(|_| HttpError::InvalidChunkSize)
}

/// Look up a query parameter value by exact key name.
pub fn query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        if k == key {
            return Some(v);
        }
    }
    None
}

fn validate_outbound_headers(
    headers: &[(&str, &str)],
    content_length: Option<u64>,
    chunked: bool,
) -> Result<bool, HttpError> {
    if chunked && content_length.is_some() {
        return Err(HttpError::ContentLengthAndTransferEncoding);
    }
    let mut seen_cl: Option<u64> = content_length;
    let mut seen_te = chunked;
    let mut has_host = false;

    for (name, value) in headers {
        if !is_valid_token(name) {
            return Err(HttpError::MalformedHeader);
        }
        validate_header_value(value.as_bytes())?;

        if name.eq_ignore_ascii_case("host") {
            has_host = true;
        } else if name.eq_ignore_ascii_case("content-length") {
            if seen_te {
                return Err(HttpError::ContentLengthAndTransferEncoding);
            }
            for part in value.split(',') {
                let parsed = parse_content_length_value(part)?;
                if let Some(prev) = seen_cl {
                    if prev != parsed {
                        return Err(HttpError::ConflictingContentLength);
                    }
                } else {
                    seen_cl = Some(parsed);
                }
            }
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if seen_cl.is_some() {
                return Err(HttpError::ContentLengthAndTransferEncoding);
            }
            if seen_te {
                return Err(HttpError::UnsupportedTransferEncoding);
            }
            seen_te = true;
            let mut count = 0usize;
            for part in value.split(',') {
                let tok = part.trim_matches(|c| c == ' ' || c == '\t');
                if tok.is_empty() || !tok.eq_ignore_ascii_case("chunked") || count >= 1 {
                    return Err(HttpError::UnsupportedTransferEncoding);
                }
                count += 1;
            }
            if count == 0 {
                return Err(HttpError::UnsupportedTransferEncoding);
            }
        }
    }
    Ok(has_host)
}

/// Append an HTTP/1.1 request head into `out`.
///
/// Validates method, target, host, reason, header names/values, and framing
/// headers before writing any bytes to `out`.
#[allow(clippy::too_many_arguments)]
pub fn write_request_head(
    out: &mut Vec<u8>,
    method: &str,
    target: &str,
    host: &str,
    headers: &[(&str, &str)],
    content_length: Option<u64>,
    chunked: bool,
    keep_alive: bool,
) -> Result<(), HttpError> {
    if !is_valid_token(method) {
        return Err(HttpError::InvalidMethod);
    }
    if target.is_empty() || target.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(HttpError::InvalidTarget);
    }
    let has_host = validate_outbound_headers(headers, content_length, chunked)?;
    if !has_host {
        validate_header_value(host.as_bytes())?;
    }

    let _ = write!(out, "{method} {target} HTTP/1.1\r\n");
    if !has_host {
        let _ = write!(out, "Host: {host}\r\n");
    }
    for (name, value) in headers {
        let _ = write!(out, "{name}: {value}\r\n");
    }
    let has_cl_header = headers
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("content-length"));
    let has_te_header = headers
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("transfer-encoding"));
    let has_conn_header = headers
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("connection"));
    if chunked && !has_te_header {
        out.extend_from_slice(b"Transfer-Encoding: chunked\r\n");
    } else if let Some(len) = content_length {
        if !has_cl_header {
            let _ = write!(out, "Content-Length: {len}\r\n");
        }
    }
    if !has_conn_header {
        if keep_alive {
            out.extend_from_slice(b"Connection: keep-alive\r\n");
        } else {
            out.extend_from_slice(b"Connection: close\r\n");
        }
    }
    out.extend_from_slice(b"\r\n");
    Ok(())
}

/// Append an HTTP/1.1 response head into `out`.
///
/// Validates status, reason, header names/values, and framing headers before
/// writing any bytes to `out`.
pub fn write_response_head(
    out: &mut Vec<u8>,
    status: u16,
    reason: &str,
    headers: &[(&str, &str)],
    content_length: Option<u64>,
    chunked: bool,
    keep_alive: bool,
) -> Result<(), HttpError> {
    if !(100..=599).contains(&status) {
        return Err(HttpError::InvalidStatusCode);
    }
    validate_header_value(reason.as_bytes())?;
    validate_outbound_headers(headers, content_length, chunked)?;

    // RFC 9110: 1xx, 204, and 304 responses must not carry Content-Length or Transfer-Encoding.
    let no_body_status = (100..=199).contains(&status) || status == 204 || status == 304;

    let _ = write!(out, "HTTP/1.1 {status} {reason}\r\n");
    for (name, value) in headers {
        if no_body_status
            && (name.eq_ignore_ascii_case("content-length")
                || name.eq_ignore_ascii_case("transfer-encoding"))
        {
            continue;
        }
        let _ = write!(out, "{name}: {value}\r\n");
    }
    if !no_body_status {
        let has_cl_header = headers
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case("content-length"));
        let has_te_header = headers
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case("transfer-encoding"));
        if chunked && !has_te_header {
            out.extend_from_slice(b"Transfer-Encoding: chunked\r\n");
        } else if let Some(len) = content_length {
            if !has_cl_header {
                let _ = write!(out, "Content-Length: {len}\r\n");
            }
        }
    }
    let has_conn_header = headers
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("connection"));
    if !has_conn_header {
        if keep_alive {
            out.extend_from_slice(b"Connection: keep-alive\r\n");
        } else {
            out.extend_from_slice(b"Connection: close\r\n");
        }
    }
    out.extend_from_slice(b"\r\n");
    Ok(())
}

/// Append a complete HTTP/1.1 response (head + body) into `out`.
pub fn write_response(
    out: &mut Vec<u8>,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
    keep_alive: bool,
) -> Result<(), HttpError> {
    let no_body_status = (100..=199).contains(&status) || status == 204 || status == 304;
    let headers = [("Content-Type", content_type)];
    write_response_head(
        out,
        status,
        reason,
        &headers,
        if no_body_status {
            None
        } else {
            Some(body.len() as u64)
        },
        false,
        keep_alive,
    )?;
    if !no_body_status {
        out.extend_from_slice(body);
    }
    Ok(())
}

/// Append a complete HTTP/1.1 `206 Partial Content` response into `out`.
pub fn write_206_response(
    out: &mut Vec<u8>,
    content_type: &str,
    range_start: u64,
    range_end_inclusive: u64,
    total_len: u64,
    body: &[u8],
    keep_alive: bool,
) -> Result<(), HttpError> {
    let content_range = format!("bytes {range_start}-{range_end_inclusive}/{total_len}");
    let headers = [
        ("Content-Type", content_type),
        ("Content-Range", content_range.as_str()),
    ];
    write_response_head(
        out,
        206,
        "Partial Content",
        &headers,
        Some(body.len() as u64),
        false,
        keep_alive,
    )?;
    out.extend_from_slice(body);
    Ok(())
}

/// Append a single HTTP/1.1 chunk into `out`. Does nothing if `data` is empty.
pub fn write_chunk(out: &mut Vec<u8>, data: &[u8]) {
    if data.is_empty() {
        return;
    }
    let _ = write!(out, "{:x}\r\n", data.len());
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

/// Append the terminating zero-length chunk into `out`.
pub fn write_chunk_end(out: &mut Vec<u8>) {
    out.extend_from_slice(b"0\r\n\r\n");
}

/// Append `HTTP/1.1 100 Continue\r\n\r\n` into `out`.
pub fn write_100_continue(out: &mut Vec<u8>) {
    out.extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_basic_get_and_query() {
        let raw = b"GET /health?verbose=1&mode=fast HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let (head, len) = parse_request_head(raw).unwrap().unwrap();
        assert_eq!(len, raw.len());
        assert_eq!(head.method, "GET");
        assert_eq!(head.path, "/health");
        assert_eq!(head.query, "verbose=1&mode=fast");
        assert_eq!(query_param(&head.query, "verbose"), Some("1"));
        assert_eq!(query_param(&head.query, "mode"), Some("fast"));
        assert_eq!(query_param(&head.query, "missing"), None);
        assert!(head.keep_alive);
        assert_eq!(head.content_length, None);
        assert!(!head.chunked);
    }

    #[test]
    fn parse_incomplete_returns_none() {
        let raw = b"GET / HTTP/1.1\r\nHost: example.com\r\n";
        assert_eq!(parse_request_head(raw).unwrap(), None);
        let rraw = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n";
        assert_eq!(parse_response_head(rraw).unwrap(), None);
    }

    #[test]
    fn reject_cl_and_te_smuggling() {
        let raw =
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n";
        assert_eq!(
            parse_request_head(raw),
            Err(HttpError::ContentLengthAndTransferEncoding)
        );
        let rraw =
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n";
        assert_eq!(
            parse_response_head(rraw),
            Err(HttpError::ContentLengthAndTransferEncoding)
        );
    }

    #[test]
    fn reject_conflicting_content_length() {
        let raw = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 10\r\n\r\n";
        assert_eq!(
            parse_request_head(raw),
            Err(HttpError::ConflictingContentLength)
        );
        let same = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\n";
        let (head, _) = parse_request_head(same).unwrap().unwrap();
        assert_eq!(head.content_length, Some(5));
    }

    #[test]
    fn reject_invalid_cl_and_te() {
        let bad_cl = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: +5\r\n\r\n";
        assert_eq!(
            parse_request_head(bad_cl),
            Err(HttpError::InvalidContentLength)
        );
        let bad_te = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n";
        assert_eq!(
            parse_request_head(bad_te),
            Err(HttpError::UnsupportedTransferEncoding)
        );
    }

    #[test]
    fn reject_oversized_and_too_many_headers() {
        let big = format!(
            "GET / HTTP/1.1\r\nHost: x\r\nX-Pad: {}\r\n\r\n",
            "a".repeat(MAX_HEADER_BYTES)
        );
        assert_eq!(
            parse_request_head(big.as_bytes()),
            Err(HttpError::HeaderTooLarge)
        );

        let mut many = String::from("GET / HTTP/1.1\r\n");
        for i in 0..=MAX_HEADERS {
            many.push_str(&format!("X-H{i}: v\r\n"));
        }
        many.push_str("\r\n");
        assert_eq!(
            parse_request_head(many.as_bytes()),
            Err(HttpError::TooManyHeaders)
        );
    }

    #[test]
    fn parse_range_and_expect() {
        let raw = b"GET /blob HTTP/1.1\r\nHost: x\r\nRange: bytes=10-19\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n";
        let (head, _) = parse_request_head(raw).unwrap().unwrap();
        assert_eq!(
            head.range,
            Some(ByteRange {
                start: 10,
                end: Some(19)
            })
        );
        assert_eq!(head.range.unwrap().resolve(100), Some((10, 19)));
        assert_eq!(head.range.unwrap().resolve(15), Some((10, 14)));
        assert_eq!(head.range.unwrap().resolve(10), None);
        assert!(head.expect_100_continue);
        assert!(!head.keep_alive);
    }

    #[test]
    fn chunked_decoder_streaming() {
        let stream = b"5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\n\r\n";
        let mut dec = ChunkedDecoder::new(64);
        let mut out = Vec::new();
        for b in stream.chunks(3) {
            dec.decode(b, &mut out).unwrap();
        }
        assert!(dec.is_done());
        assert_eq!(out, b"hello world");
    }

    #[test]
    fn no_body_status_omits_content_length_and_transfer_encoding() {
        for (status, reason) in [
            (103, "Early Hints"),
            (204, "No Content"),
            (304, "Not Modified"),
        ] {
            let mut out = Vec::new();
            write_response_head(
                &mut out,
                status,
                reason,
                &[("X-Test", "1"), ("Content-Length", "0")],
                Some(0),
                false,
                true,
            )
            .unwrap();
            let s = String::from_utf8(out).unwrap();
            assert!(!s.to_ascii_lowercase().contains("content-length:"), "{s}");
            assert!(!s.to_ascii_lowercase().contains("transfer-encoding:"), "{s}");

            let mut out_chunked = Vec::new();
            write_response_head(&mut out_chunked, status, reason, &[], None, true, true).unwrap();
            let sc = String::from_utf8(out_chunked).unwrap();
            assert!(
                !sc.to_ascii_lowercase().contains("transfer-encoding:"),
                "{sc}"
            );
        }
    }

    #[test]
    fn does_not_duplicate_connection_header() {
        let mut req = Vec::new();
        write_request_head(
            &mut req,
            "GET",
            "/",
            "example.com",
            &[("Connection", "close")],
            None,
            false,
            true,
        )
        .unwrap();
        let req_s = String::from_utf8(req).unwrap();
        assert_eq!(
            req_s.to_ascii_lowercase().matches("connection:").count(),
            1,
            "{req_s}"
        );

        let mut resp = Vec::new();
        write_response_head(
            &mut resp,
            200,
            "OK",
            &[("Connection", "close")],
            Some(0),
            false,
            true,
        )
        .unwrap();
        let resp_s = String::from_utf8(resp).unwrap();
        assert_eq!(
            resp_s.to_ascii_lowercase().matches("connection:").count(),
            1,
            "{resp_s}"
        );
    }
}
