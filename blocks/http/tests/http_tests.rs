use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::io::AsRawFd;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use morze_http::server::{HttpResponseData, HttpServer, HttpServerConfig};
use morze_http::{
    parse_request_head, parse_request_head_from, parse_response_head, parse_response_head_from,
    query_param, write_206_response, write_chunk, write_chunk_end, write_request_head,
    write_response, write_response_head, ByteRange, ChunkedDecoder, ContentLengthDecoder,
    HttpError, HttpResponseHead, MAX_HEADERS, MAX_HEADER_BYTES,
};

fn test_server_config() -> HttpServerConfig {
    HttpServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_request_bytes: 1024,
        read_timeout: Duration::from_secs(2),
        write_timeout: Duration::from_secs(2),
        max_conns: 16,
        accept_errors: Arc::new(AtomicU64::new(0)),
        ..HttpServerConfig::default()
    }
}

struct TestResponse {
    head: HttpResponseHead,
    body: Vec<u8>,
}

fn send_request(
    stream: &mut TcpStream,
    addr: SocketAddr,
    method: &str,
    target: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    keep_alive: bool,
) -> TestResponse {
    let mut req = Vec::new();
    let cl = if body.is_empty() && method != "POST" {
        None
    } else {
        Some(body.len() as u64)
    };
    write_request_head(
        &mut req,
        method,
        target,
        &addr.to_string(),
        headers,
        cl,
        false,
        keep_alive,
    )
    .unwrap();
    req.extend_from_slice(body);
    stream.write_all(&req).unwrap();
    stream.flush().unwrap();

    let mut buf = Vec::new();
    let mut scratch = [0u8; 4096];
    let mut scan_from = 0usize;
    let (head, head_len) = loop {
        if let Some(parsed) = parse_response_head_from(&buf, &mut scan_from).unwrap() {
            break parsed;
        }
        let n = stream.read(&mut scratch).unwrap();
        assert!(n > 0, "unexpected EOF waiting for response head");
        buf.extend_from_slice(&scratch[..n]);
    };

    let mut rest = buf.split_off(head_len);
    let mut resp_body = Vec::new();
    if method != "HEAD" {
        if head.chunked {
            let mut dec = ChunkedDecoder::new(1024 * 1024);
            loop {
                let consumed = dec.decode(&rest, &mut resp_body).unwrap();
                rest.drain(..consumed);
                if dec.is_done() {
                    break;
                }
                let n = stream.read(&mut scratch).unwrap();
                assert!(n > 0, "unexpected EOF in chunked body");
                rest.extend_from_slice(&scratch[..n]);
            }
        } else if let Some(cl) = head.content_length {
            let mut dec = ContentLengthDecoder::new(cl);
            loop {
                let consumed = dec.feed(&rest, &mut resp_body);
                rest.drain(..consumed);
                if dec.is_done() {
                    break;
                }
                let n = stream.read(&mut scratch).unwrap();
                assert!(n > 0, "unexpected EOF in content-length body");
                rest.extend_from_slice(&scratch[..n]);
            }
        }
    }

    TestResponse {
        head,
        body: resp_body,
    }
}

#[test]
fn round_trip_get_post_query_chunked_and_keep_alive() {
    let handler = Arc::new(|req: &morze_http::HttpRequestHead, body: &[u8]| {
        match req.path.as_str() {
            "/echo" => HttpResponseData::ok("application/octet-stream", body.to_vec()),
            "/query" => {
                let v = query_param(&req.query, "key").unwrap_or("none");
                HttpResponseData::text(200, "OK", v.as_bytes().to_vec())
            }
            "/chunked" => {
                let mut resp = HttpResponseData::ok("text/plain", b"hello chunked world".to_vec());
                resp.chunked = true;
                resp
            }
            "/range" => {
                let data = b"0123456789abcdef";
                if let Some(r) = req.range {
                    if let Some((s, e)) = r.resolve(data.len() as u64) {
                        return HttpResponseData::partial_content(
                            "application/octet-stream",
                            s,
                            e,
                            data.len() as u64,
                            data[s as usize..=e as usize].to_vec(),
                        );
                    }
                    return HttpResponseData::empty(416, "Range Not Satisfiable");
                }
                HttpResponseData::ok("application/octet-stream", data.to_vec())
            }
            _ => HttpResponseData::empty(404, "Not Found"),
        }
    });

    let mut srv = HttpServer::start(test_server_config(), handler).unwrap();
    let addr = srv.local_addr();
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    stream.set_write_timeout(Some(Duration::from_secs(2))).unwrap();

    // GET + query param
    let r = send_request(&mut stream, addr, "GET", "/query?a=1&key=morze", &[], &[], true);
    assert_eq!(r.head.status, 200);
    assert_eq!(r.body, b"morze");

    // POST echo (reuses keep-alive connection)
    let r = send_request(
        &mut stream,
        addr,
        "POST",
        "/echo",
        &[("Content-Type", "application/octet-stream")],
        b"payload-123",
        true,
    );
    assert_eq!(r.head.status, 200);
    assert_eq!(r.body, b"payload-123");

    // Chunked response
    let r = send_request(&mut stream, addr, "GET", "/chunked", &[], &[], true);
    assert_eq!(r.head.status, 200);
    assert_eq!(r.body, b"hello chunked world");

    // 206 Range request
    let r = send_request(
        &mut stream,
        addr,
        "GET",
        "/range",
        &[("Range", "bytes=4-9")],
        &[],
        true,
    );
    assert_eq!(r.head.status, 206);
    assert_eq!(r.head.header("Content-Range"), Some("bytes 4-9/16"));
    assert_eq!(r.body, b"456789");

    // HEAD returns empty body with Content-Length
    let r = send_request(&mut stream, addr, "HEAD", "/range", &[], &[], false);
    assert_eq!(r.head.status, 200);
    assert!(r.body.is_empty());
    assert_eq!(r.head.header("Content-Length"), Some("16"));

    assert_eq!(srv.accept_errors(), 0);
    srv.shutdown();
}

#[test]
fn server_rejects_oversized_request_with_413() {
    let handler = Arc::new(|_req: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::text(200, "OK", b"ok".to_vec())
    });
    let mut cfg = test_server_config();
    cfg.max_request_bytes = 64;
    let mut srv = HttpServer::start(cfg, handler).unwrap();
    let addr = srv.local_addr();

    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let big = vec![b'x'; 256];
    let r = send_request(
        &mut stream,
        addr,
        "POST",
        "/upload",
        &[("Content-Type", "application/octet-stream")],
        &big,
        false,
    );
    assert_eq!(r.head.status, 413);

    srv.shutdown();
}

#[test]
fn slow_reader_hits_write_timeout_and_shuts_down_promptly() {
    let big_body = vec![b'A'; 8 * 1024 * 1024];
    let handler = Arc::new(move |_req: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::ok("application/octet-stream", big_body.clone())
    });

    let mut cfg = test_server_config();
    cfg.write_timeout = Duration::from_millis(150);
    let mut srv = HttpServer::start(cfg, handler).unwrap();
    let addr = srv.local_addr();

    let mut client = TcpStream::connect(addr).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let rcvbuf: libc::c_int = 4096;
    let rc = unsafe {
        libc::setsockopt(
            client.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            (&rcvbuf as *const libc::c_int).cast::<libc::c_void>(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "setsockopt SO_RCVBUF failed");

    // Send request and intentionally stop reading so the server blocks on send.
    client
        .write_all(b"GET /huge HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    client.flush().unwrap();

    // Give the server time to hit the write deadline while the client stalls.
    let wait_start = Instant::now();
    thread::sleep(Duration::from_millis(350));

    let t0 = Instant::now();
    srv.shutdown();
    let shutdown_elapsed = t0.elapsed();
    assert!(
        shutdown_elapsed < Duration::from_secs(1),
        "shutdown took too long: {shutdown_elapsed:?} (total wait {:?})",
        wait_start.elapsed()
    );
    drop(client);
}

#[test]
fn start_inside_reactor_lane_panics() {
    let handle = thread::spawn(|| {
        reactor::enter_reactor_lane();
        let res = std::panic::catch_unwind(|| {
            let handler = Arc::new(|_req: &morze_http::HttpRequestHead, _body: &[u8]| {
                HttpResponseData::text(200, "OK", b"ok".to_vec())
            });
            let _ = HttpServer::start(test_server_config(), handler);
        });
        assert!(res.is_err(), "HttpServer::start must panic on a reactor lane thread");
    });
    handle.join().unwrap();
}

#[test]
fn accept_errors_counter_is_shared() {
    let shared = Arc::new(AtomicU64::new(0));
    let mut cfg = test_server_config();
    cfg.accept_errors = Arc::clone(&shared);
    let handler = Arc::new(|_req: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::text(200, "OK", b"ok".to_vec())
    });
    let mut srv = HttpServer::start(cfg, handler).unwrap();
    assert_eq!(srv.accept_errors(), 0);
    assert!(Arc::ptr_eq(&srv.accept_errors_counter(), &shared));
    shared.fetch_add(3, Ordering::Relaxed);
    assert_eq!(srv.accept_errors(), 3);
    srv.shutdown();
}

#[test]
fn raw_smuggling_and_crlf_rejected_by_server() {
    let handler = Arc::new(|_req: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::text(200, "OK", b"ok".to_vec())
    });
    let mut srv = HttpServer::start(test_server_config(), handler).unwrap();
    let addr = srv.local_addr();

    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let smuggle =
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
    stream.write_all(smuggle).unwrap();
    stream.flush().unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).unwrap();
    let (resp, _) = parse_response_head(&buf).unwrap().unwrap();
    assert_eq!(resp.status, 400);

    srv.shutdown();
}

#[test]
fn adversarial_parser_chunked_and_range_checks() {
    // CL + TE smuggling
    assert_eq!(
        parse_request_head(
            b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n"
        ),
        Err(HttpError::ContentLengthAndTransferEncoding)
    );

    // Duplicate conflicting Content-Length
    assert_eq!(
        parse_request_head(
            b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n"
        ),
        Err(HttpError::ConflictingContentLength)
    );

    // Oversized headers (> MAX_HEADER_BYTES)
    let big = format!(
        "GET / HTTP/1.1\r\nHost: a\r\nX-Big: {}\r\n\r\n",
        "A".repeat(MAX_HEADER_BYTES)
    );
    assert_eq!(
        parse_request_head(big.as_bytes()),
        Err(HttpError::HeaderTooLarge)
    );

    // > MAX_HEADERS headers
    let mut many = String::from("GET / HTTP/1.1\r\n");
    for i in 0..=MAX_HEADERS {
        many.push_str(&format!("X-H{i}: val\r\n"));
    }
    many.push_str("\r\n");
    assert_eq!(
        parse_request_head(many.as_bytes()),
        Err(HttpError::TooManyHeaders)
    );

    // CRLF injection attempt in header value
    assert!(parse_request_head(b"GET / HTTP/1.1\r\nX-Bad: a\rb\r\n\r\n").is_err());

    // Malformed chunk size
    let mut dec = ChunkedDecoder::new(1024);
    let mut out = Vec::new();
    assert!(dec.decode(b"xyz\r\nhello\r\n0\r\n\r\n", &mut out).is_err());

    // Missing CRLF after chunk payload
    let mut dec = ChunkedDecoder::new(1024);
    out.clear();
    assert!(dec.decode(b"3\r\nabcXX0\r\n\r\n", &mut out).is_err());

    // Truncated chunked body stays incomplete
    let mut dec = ChunkedDecoder::new(1024);
    out.clear();
    dec.decode(b"5\r\nhel", &mut out).unwrap();
    assert!(!dec.is_done());

    // ByteRange edge cases
    assert_eq!(ByteRange { start: 0, end: None }.resolve(0), None);
    assert_eq!(ByteRange { start: 5, end: None }.resolve(5), None);
    assert_eq!(ByteRange { start: 0, end: Some(0) }.resolve(1), Some((0, 0)));
    assert_eq!(
        ByteRange {
            start: 2,
            end: Some(100)
        }
        .resolve(5),
        Some((2, 4))
    );
    assert_eq!(
        ByteRange {
            start: 4,
            end: Some(2)
        }
        .resolve(10),
        None
    );
    assert_eq!(
        parse_request_head(b"GET /x HTTP/1.1\r\nHost: a\r\nRange: bytes=5-2\r\n\r\n"),
        Err(HttpError::InvalidRange)
    );
    assert_eq!(
        parse_request_head(b"GET /x HTTP/1.1\r\nHost: a\r\nRange: bytes=0-1,2-3\r\n\r\n"),
        Err(HttpError::InvalidRange)
    );
    assert_eq!(
        parse_request_head(b"GET /x HTTP/1.1\r\nHost: a\r\nRange: items=0-1\r\n\r\n"),
        Err(HttpError::InvalidRange)
    );

    // Formatter round-trip
    let mut buf = Vec::new();
    write_response(&mut buf, 200, "OK", "text/plain", b"hi", true).unwrap();
    let (res, off) = parse_response_head(&buf).unwrap().unwrap();
    assert_eq!(res.status, 200);
    assert_eq!(&buf[off..], b"hi");

    let mut chunk_buf = Vec::new();
    write_chunk(&mut chunk_buf, b"abc");
    write_chunk(&mut chunk_buf, b"");
    write_chunk_end(&mut chunk_buf);
    assert_eq!(chunk_buf, b"3\r\nabc\r\n0\r\n\r\n");
}

#[test]
fn outbound_crlf_and_framing_validation() {
    let mut out = Vec::new();
    assert_eq!(
        write_request_head(&mut out, "GET\r\n", "/", "host", &[], None, false, true),
        Err(HttpError::InvalidMethod)
    );
    assert_eq!(
        write_request_head(&mut out, "GET", "/bad\r\npath", "host", &[], None, false, true),
        Err(HttpError::InvalidTarget)
    );
    assert_eq!(
        write_request_head(&mut out, "GET", "/", "bad\r\nhost", &[], None, false, true),
        Err(HttpError::InvalidControlByte)
    );
    assert_eq!(
        write_request_head(
            &mut out,
            "GET",
            "/",
            "host",
            &[("X-Bad", "v\r\ninjected")],
            None,
            false,
            true
        ),
        Err(HttpError::InvalidControlByte)
    );
    assert_eq!(
        write_request_head(
            &mut out,
            "GET",
            "/",
            "host",
            &[("Bad Name", "val")],
            None,
            false,
            true
        ),
        Err(HttpError::MalformedHeader)
    );
    assert_eq!(
        write_request_head(
            &mut out,
            "POST",
            "/",
            "host",
            &[("Content-Length", "5")],
            Some(6),
            false,
            true
        ),
        Err(HttpError::ConflictingContentLength)
    );
    assert_eq!(
        write_request_head(
            &mut out,
            "POST",
            "/",
            "host",
            &[("Transfer-Encoding", "chunked")],
            Some(5),
            false,
            true
        ),
        Err(HttpError::ContentLengthAndTransferEncoding)
    );
    assert_eq!(
        write_request_head(
            &mut out,
            "POST",
            "/",
            "host",
            &[("Transfer-Encoding", "chunked")],
            None,
            true,
            true
        ),
        Err(HttpError::UnsupportedTransferEncoding)
    );
    assert!(out.is_empty(), "failed writes must not leave partial output");

    // Caller-supplied Host header (case-insensitive) suppresses auto-added Host.
    write_request_head(
        &mut out,
        "GET",
        "/",
        "ignored.host",
        &[("host", "custom.host")],
        None,
        false,
        false,
    )
    .unwrap();
    let req_str = std::str::from_utf8(&out).unwrap();
    assert_eq!(req_str.to_ascii_lowercase().matches("\r\nhost:").count(), 1);
    assert!(req_str.contains("host: custom.host\r\n"));

    out.clear();
    assert_eq!(
        write_response_head(&mut out, 200, "OK\r\nEvil", &[], None, false, false),
        Err(HttpError::InvalidControlByte)
    );
    assert_eq!(
        write_response_head(&mut out, 99, "Bad", &[], None, false, false),
        Err(HttpError::InvalidStatusCode)
    );
    assert_eq!(
        write_response(&mut out, 200, "OK", "text/plain\r\nX: 1", b"hi", false),
        Err(HttpError::InvalidControlByte)
    );
    assert_eq!(
        write_206_response(&mut out, "text/plain\n", 0, 1, 2, b"hi", false),
        Err(HttpError::InvalidControlByte)
    );
    assert!(out.is_empty());
}

#[test]
fn chunked_decoder_trailers_overflow_and_fuzz() {
    // Valid trailers
    let mut dec = ChunkedDecoder::new(64);
    let mut out = Vec::new();
    dec.decode(b"5\r\nhello\r\n0\r\nX-Check: ok\r\nX-Two: 2\r\n\r\n", &mut out)
        .unwrap();
    assert!(dec.is_done());
    assert_eq!(out, b"hello");

    // Malformed trailer (missing colon)
    let mut dec = ChunkedDecoder::new(64);
    out.clear();
    assert!(dec.decode(b"0\r\nNotAHeader\r\n\r\n", &mut out).is_err());

    // Too many trailer headers (> MAX_HEADERS)
    let mut many = String::from("0\r\n");
    for i in 0..=MAX_HEADERS {
        many.push_str(&format!("X-T{i}: v\r\n"));
    }
    many.push_str("\r\n");
    let mut dec = ChunkedDecoder::new(64);
    out.clear();
    assert_eq!(
        dec.decode(many.as_bytes(), &mut out),
        Err(HttpError::TooManyHeaders)
    );

    // Oversized trailer block (> MAX_HEADER_BYTES)
    let huge = format!("0\r\nX-Big: {}\r\n\r\n", "a".repeat(MAX_HEADER_BYTES));
    let mut dec = ChunkedDecoder::new(64);
    out.clear();
    assert_eq!(
        dec.decode(huge.as_bytes(), &mut out),
        Err(HttpError::HeaderTooLarge)
    );

    // Chunk size overflow
    let mut dec = ChunkedDecoder::new(64);
    out.clear();
    assert_eq!(
        dec.decode(b"ffffffffffffffffffffffff\r\n", &mut out),
        Err(HttpError::InvalidChunkSize)
    );

    // Deterministic fuzz on ChunkedDecoder
    let mut state: u64 = 0xd1b5_4a32_d192_ed03;
    let mut next_u64 = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut buf = Vec::with_capacity(128);
    for _ in 0..3_000 {
        buf.clear();
        let len = (next_u64() as usize) % 128;
        for _ in 0..len {
            let r = (next_u64() & 0xff) as u8;
            let b = match r % 12 {
                0 => b'\r',
                1 => b'\n',
                2 => b'0',
                3 => b'5',
                4 => b';',
                5 => b':',
                _ => r,
            };
            buf.push(b);
        }
        let mut d = ChunkedDecoder::new(256);
        let mut o = Vec::new();
        let _ = d.decode(&buf, &mut o);
    }
}

#[test]
fn incremental_header_scan_handles_byte_at_a_time() {
    let raw = b"GET /abc?k=v HTTP/1.1\r\nHost: localhost\r\nX-One: 1\r\n\r\n";
    let mut buf = Vec::new();
    let mut scan_from = 0usize;
    let mut parsed = None;
    for &b in raw {
        buf.push(b);
        if let Some(res) = parse_request_head_from(&buf, &mut scan_from).unwrap() {
            parsed = Some(res);
            break;
        }
    }
    let (head, len) = parsed.unwrap();
    assert_eq!(len, raw.len());
    assert_eq!(head.path, "/abc");
}

#[test]
fn server_max_conns_503_timeout_408_http10_no_100_and_fast_shutdown() {
    // 1. max_conns = 1 returns 503 for concurrent second connection.
    let handler = Arc::new(|_req: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::text(200, "OK", b"ok".to_vec())
    });
    let mut cfg = test_server_config();
    cfg.max_conns = 1;
    cfg.read_timeout = Duration::from_secs(2);
    let mut srv = HttpServer::start(cfg, handler.clone()).unwrap();
    let addr = srv.local_addr();

    let idle = TcpStream::connect(addr).unwrap();
    thread::sleep(Duration::from_millis(30));

    let mut second = TcpStream::connect(addr).unwrap();
    second.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut buf = Vec::new();
    second.read_to_end(&mut buf).unwrap();
    let (resp, _) = parse_response_head(&buf).unwrap().unwrap();
    assert_eq!(resp.status, 503);

    // Shutdown must return promptly even while `idle` stays open.
    let t0 = Instant::now();
    srv.shutdown();
    assert!(t0.elapsed() < Duration::from_secs(1));
    drop(idle);

    // 2. 408 Request Timeout on partial headers.
    let mut cfg = test_server_config();
    cfg.read_timeout = Duration::from_millis(150);
    let mut srv = HttpServer::start(cfg, handler.clone()).unwrap();
    let addr = srv.local_addr();
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.write_all(b"GET /partial HTTP/1.1\r\n").unwrap();
    s.flush().unwrap();
    buf.clear();
    s.read_to_end(&mut buf).unwrap();
    let (resp, _) = parse_response_head(&buf).unwrap().unwrap();
    assert_eq!(resp.status, 408);
    srv.shutdown();

    // 3. HTTP/1.0 client with Expect: 100-continue must NOT receive 100 Continue.
    let mut srv = HttpServer::start(test_server_config(), handler).unwrap();
    let addr = srv.local_addr();
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.write_all(b"POST /x HTTP/1.0\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\nhi")
        .unwrap();
    s.flush().unwrap();
    buf.clear();
    s.read_to_end(&mut buf).unwrap();
    let (resp, _) = parse_response_head(&buf).unwrap().unwrap();
    assert_eq!(resp.status, 200);
    assert!(!buf.starts_with(b"HTTP/1.1 100"));
    srv.shutdown();
}

#[test]
fn deterministic_seeded_fuzz_parsers() {
    let mut rng = fastrand::Rng::with_seed(0x9e37_79b9_7f4a_7c15);

    let mut buf = Vec::with_capacity(256);
    for _ in 0..5_000 {
        buf.clear();
        let len = rng.usize(0..256);
        for _ in 0..len {
            let r = rng.u8(..);
            let b = match r % 16 {
                0 => b'\r',
                1 => b'\n',
                2 => b':',
                3 => b' ',
                4 => b'?',
                5 => b'=',
                6 => b'/',
                _ => r,
            };
            buf.push(b);
        }
        // Must never panic on arbitrary bytes.
        let _ = parse_request_head(&buf);
        let _ = parse_response_head(&buf);
    }
}

#[test]
fn shared_offlane_runtime_hosts_http_server_and_async_tasks() {
    let mut rt = morze_http::OffLaneRuntime::start("test-offlane").unwrap();
    let on_lane = rt
        .handle()
        .block_on(async { reactor::in_reactor_lane() });
    assert!(!on_lane, "off-lane tokio runtime must not be a reactor lane");

    let handler = Arc::new(|head: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::text(200, "OK", format!("path={}", head.path))
    });
    let mut cfg = test_server_config();
    cfg.runtime = Some(rt.handle().clone());
    let mut srv = HttpServer::start(cfg, handler).unwrap();
    let addr = srv.local_addr();

    let bg_task = rt.spawn(async {
        tokio::time::sleep(Duration::from_millis(5)).await;
        42u64
    });

    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let resp = send_request(&mut stream, addr, "GET", "/shared", &[], &[], false);
    assert_eq!(resp.head.status, 200);
    assert_eq!(resp.body, b"path=/shared");
    assert_eq!(rt.handle().block_on(bg_task).unwrap(), 42);

    // Stopping the server must not shut down the shared OffLaneRuntime.
    srv.shutdown();
    let after = rt.handle().block_on(rt.spawn(async { 99u64 })).unwrap();
    assert_eq!(after, 99);
    rt.shutdown();
}
