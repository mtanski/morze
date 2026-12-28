use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use morze_http::client::{HttpClient, HttpClientConfig, HttpClientError};
use morze_http::server::{HttpResponseData, HttpServer, HttpServerConfig};
use morze_http::{
    parse_request_head, parse_request_head_from, parse_response_head, query_param, write_chunk,
    write_chunk_end, write_request_head, write_response, write_response_head, write_206_response,
    ChunkedDecoder, HttpError, MAX_HEADERS, MAX_HEADER_BYTES,
};

fn test_server_config() -> HttpServerConfig {
    HttpServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_request_bytes: 1024,
        read_timeout: Duration::from_secs(2),
        write_timeout: Duration::from_secs(2),
        max_conns: 16,
        ..HttpServerConfig::default()
    }
}

fn test_client(max_response_bytes: usize) -> HttpClient {
    HttpClient::new(HttpClientConfig {
        connect_timeout: Duration::from_secs(2),
        read_timeout: Duration::from_secs(2),
        write_timeout: Duration::from_secs(2),
        max_response_bytes,
        max_idle_per_host: 4,
    })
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
    let client = test_client(1024 * 1024);

    // GET + query param
    let r = client.get(&format!("http://{addr}/query?a=1&key=morze")).unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"morze");

    // POST echo (reuses keep-alive connection)
    let r = client
        .post(&format!("http://{addr}/echo"), "application/octet-stream", b"payload-123")
        .unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"payload-123");

    // Chunked response
    let r = client.get(&format!("http://{addr}/chunked")).unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"hello chunked world");

    // 206 Range request
    let r = client
        .request("GET", &format!("http://{addr}/range"), &[("Range", "bytes=4-9")], &[])
        .unwrap();
    assert_eq!(r.status, 206);
    assert_eq!(r.header("Content-Range"), Some("bytes 4-9/16"));
    assert_eq!(r.body, b"456789");

    // HEAD returns empty body with Content-Length
    let r = client
        .request("HEAD", &format!("http://{addr}/range"), &[], &[])
        .unwrap();
    assert_eq!(r.status, 200);
    assert!(r.body.is_empty());
    assert_eq!(r.header("Content-Length"), Some("16"));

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
    let client = test_client(4096);

    let big = vec![b'x'; 256];
    let r = client
        .post(&format!("http://{addr}/upload"), "application/octet-stream", &big)
        .unwrap();
    assert_eq!(r.status, 413);

    srv.shutdown();
}

#[test]
fn client_enforces_max_response_bytes() {
    let handler = Arc::new(|_req: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::ok("application/octet-stream", vec![b'z'; 1024])
    });
    let mut srv = HttpServer::start(test_server_config(), handler).unwrap();
    let addr = srv.local_addr();
    let client = test_client(128);

    let err = client.get(&format!("http://{addr}/big")).unwrap_err();
    assert!(matches!(err, HttpClientError::ResponseTooLarge { .. }));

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
    let smuggle = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
    stream.write_all(smuggle).unwrap();
    stream.flush().unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).unwrap();
    let (resp, _) = parse_response_head(&buf).unwrap().unwrap();
    assert_eq!(resp.status, 400);

    srv.shutdown();
}

#[test]
fn adversarial_parser_and_chunked_checks() {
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

    // Oversized headers (> 16 KiB)
    let big = format!(
        "GET / HTTP/1.1\r\nHost: a\r\nX-Big: {}\r\n\r\n",
        "A".repeat(MAX_HEADER_BYTES)
    );
    assert_eq!(parse_request_head(big.as_bytes()), Err(HttpError::HeaderTooLarge));

    // > 64 headers
    let mut many = String::from("GET / HTTP/1.1\r\n");
    for i in 0..=MAX_HEADERS {
        many.push_str(&format!("X-H{i}: val\r\n"));
    }
    many.push_str("\r\n");
    assert_eq!(parse_request_head(many.as_bytes()), Err(HttpError::TooManyHeaders));

    // CRLF injection attempt in header value
    assert!(parse_request_head(b"GET / HTTP/1.1\r\nX-Bad: a\rb\r\n\r\n").is_err());

    // Malformed chunk size
    let mut dec = ChunkedDecoder::new(1024);
    let mut out = Vec::new();
    assert!(dec.decode(b"xyz\r\nhello\r\n0\r\n\r\n", &mut out).is_err());

    // Truncated chunked body stays incomplete
    let mut dec = ChunkedDecoder::new(1024);
    out.clear();
    dec.decode(b"5\r\nhel", &mut out).unwrap();
    assert!(!dec.is_done());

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
fn client_stale_keepalive_retry_only_for_idempotent() {
    // Fake server accepts connections, replies 200 keep-alive on first request
    // per connection, then immediately closes before reading the second request.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_bg = Arc::clone(&accepts);
    let handle = thread::spawn(move || {
        for _ in 0..4 {
            let (mut s, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(_) => break,
            };
            accepts_bg.fetch_add(1, Ordering::Relaxed);
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut buf = [0u8; 1024];
            let _ = s.read(&mut buf);
            let _ = s.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
            );
            let _ = s.flush();
            // Drop closes the connection so next pooled reuse hits EOF.
        }
    });

    let client = test_client(4096);
    let url = format!("http://{addr}/item");

    // First GET opens conn #1 and leaves it in the pool.
    let r1 = client.get(&url).unwrap();
    assert_eq!(r1.body, b"ok");
    // Wait briefly for server to close conn #1.
    thread::sleep(Duration::from_millis(20));

    // Second GET hits stale conn #1 and MUST retry on conn #2.
    let r2 = client.get(&url).unwrap();
    assert_eq!(r2.body, b"ok");
    assert_eq!(accepts.load(Ordering::Relaxed), 2);
    thread::sleep(Duration::from_millis(20));

    // POST hits stale conn #2 and must NOT retry.
    let err = client.post(&url, "text/plain", b"data").unwrap_err();
    assert!(matches!(
        err,
        HttpClientError::UnexpectedEof | HttpClientError::Io(_)
    ));
    assert_eq!(accepts.load(Ordering::Relaxed), 2);

    // Connect remaining accepts or drop listener cleanly.
    drop(client);
    let _ = TcpStream::connect(addr);
    let _ = TcpStream::connect(addr);
    let _ = handle.join();
}

#[test]
fn client_interim_1xx_skipping_and_cap() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        // Conn 1: 2 interim 100 responses followed by 200 OK.
        let (mut s, _) = listener.accept().unwrap();
        let mut buf = [0u8; 512];
        let _ = s.read(&mut buf);
        s.write_all(
            b"HTTP/1.1 100 Continue\r\n\r\n\
              HTTP/1.1 103 Early Hints\r\nLink: </a.css>\r\n\r\n\
              HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndone",
        )
        .unwrap();
        let _ = s.flush();

        // Conn 2: 5 interim 100 responses (exceeds cap of 4).
        let (mut s2, _) = listener.accept().unwrap();
        let _ = s2.read(&mut buf);
        for _ in 0..5 {
            s2.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
        }
        s2.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .unwrap();
        let _ = s2.flush();
    });

    let client = test_client(4096);
    let r = client.get(&format!("http://{addr}/ok")).unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"done");

    let err = client.get(&format!("http://{addr}/loop")).unwrap_err();
    assert!(matches!(err, HttpClientError::Http(HttpError::Parse(_))));

    handle.join().unwrap();
}

#[test]
fn client_close_delimited_and_size_limits() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let mut buf = [0u8; 512];
        // 1: valid close-delimited body
        let (mut s1, _) = listener.accept().unwrap();
        let _ = s1.read(&mut buf);
        s1.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\nclose-body")
            .unwrap();
        drop(s1);

        // 2: oversized close-delimited body
        let (mut s2, _) = listener.accept().unwrap();
        let _ = s2.read(&mut buf);
        s2.write_all(b"HTTP/1.1 200 OK\r\n\r\n012345678901234567890123456789012")
            .unwrap();
        drop(s2);

        // 3: oversized chunked body
        let (mut s3, _) = listener.accept().unwrap();
        let _ = s3.read(&mut buf);
        s3.write_all(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n20\r\n01234567890123456789012345678901\r\n0\r\n\r\n",
        )
        .unwrap();
        drop(s3);
    });

    let client = test_client(16);
    let r = client.get(&format!("http://{addr}/c")).unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"close-body");

    let e1 = client.get(&format!("http://{addr}/big-close")).unwrap_err();
    assert!(matches!(e1, HttpClientError::ResponseTooLarge { .. }));

    let e2 = client.get(&format!("http://{addr}/big-chunk")).unwrap_err();
    assert!(matches!(e2, HttpClientError::ResponseTooLarge { .. }));

    handle.join().unwrap();
}

#[test]
fn client_url_validation() {
    let client = test_client(1024);
    assert!(matches!(
        client.get("http://user:pass@127.0.0.1:80/"),
        Err(HttpClientError::InvalidUrl(_))
    ));
    assert!(matches!(
        client.get("http://#frag"),
        Err(HttpClientError::InvalidUrl(_))
    ));

    let handler = Arc::new(|req: &morze_http::HttpRequestHead, _body: &[u8]| {
        HttpResponseData::text(200, "OK", req.target.as_bytes().to_vec())
    });
    let mut srv = HttpServer::start(test_server_config(), handler).unwrap();
    let addr = srv.local_addr();
    let r = client.get(&format!("http://{addr}?a=1#frag")).unwrap();
    assert_eq!(r.body, b"/?a=1");
    srv.shutdown();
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
    s.write_all(
        b"POST /x HTTP/1.0\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\nhi",
    )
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
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next_u64 = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    let mut buf = Vec::with_capacity(256);
    for _ in 0..5_000 {
        buf.clear();
        let len = (next_u64() as usize) % 256;
        for _ in 0..len {
            let r = (next_u64() & 0xff) as u8;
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
fn client_connect_addrs_falls_back_to_reachable_addr() {
    use morze_http::client::connect_addrs;
    use std::net::SocketAddr;

    // Bind an ephemeral listener, then grab a closed port to force fallback.
    let closed_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);

    let live_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let live_addr = live_listener.local_addr().unwrap();

    // First address refuses connection, second succeeds.
    let addrs = [closed_addr, live_addr];
    let stream = connect_addrs(&addrs, Duration::from_secs(1)).expect("should fall back to live");
    assert_eq!(stream.peer_addr().unwrap(), live_addr);
    let (_accepted, _) = live_listener.accept().unwrap();

    // Empty slice fails cleanly.
    let empty: [SocketAddr; 0] = [];
    assert!(connect_addrs(&empty, Duration::from_secs(1)).is_err());

    // All failing addresses return the last error.
    assert!(connect_addrs(&[closed_addr], Duration::from_secs(1)).is_err());
}

#[test]
fn fiber_server_http11_framing_roundtrip() {
    use morze_http::fiber_server::{spawn_http_conn_fiber, FiberHttpConfig, HttpConnOp};
    use reactor::GenericFiberStatus;
    use std::rc::Rc;

    fn drive_fiber(
        cfg: FiberHttpConfig,
        handler: morze_http::fiber_server::FiberHttpHandler,
        input: &[u8],
        chunk_size: usize,
    ) -> Vec<u8> {
        let mut fiber = spawn_http_conn_fiber(cfg, handler);
        let mut cursor = 0usize;
        let mut output = Vec::new();
        let mut status = fiber.start();
        let mut steps = 0usize;
        loop {
            steps += 1;
            assert!(steps < 10_000, "fiber did not terminate");
            match status {
                GenericFiberStatus::Waiting(HttpConnOp::Recv { ptr, len }) => {
                    let avail = input.len().saturating_sub(cursor);
                    let take = avail.min(len as usize).min(chunk_size);
                    if take > 0 {
                        // SAFETY: `fiber` is suspended with `ptr` valid for `len` bytes.
                        unsafe {
                            std::ptr::copy_nonoverlapping(
                                input[cursor..cursor + take].as_ptr(),
                                ptr,
                                take,
                            );
                        }
                        cursor += take;
                    }
                    status = fiber.resume(take as i32);
                }
                GenericFiberStatus::Waiting(HttpConnOp::Send { ptr, len }) => {
                    // SAFETY: `fiber` is suspended with `ptr` valid for `len` bytes.
                    let slice = unsafe { std::slice::from_raw_parts(ptr, len as usize) };
                    output.extend_from_slice(slice);
                    status = fiber.resume(len as i32);
                }
                GenericFiberStatus::Waiting(HttpConnOp::Close) | GenericFiberStatus::Done(()) => {
                    break;
                }
            }
        }
        output
    }

    let handler: morze_http::fiber_server::FiberHttpHandler =
        Rc::new(|req: &morze_http::HttpRequestHead, body: &[u8]| match req.path.as_str() {
            "/ping" => HttpResponseData::text(200, "OK", b"pong".to_vec()),
            "/echo" => HttpResponseData::ok("application/octet-stream", body.to_vec()),
            "/chunked-out" => {
                let mut r = HttpResponseData::ok("text/plain", b"streamed".to_vec());
                r.chunked = true;
                r
            }
            _ => HttpResponseData::empty(404, "Not Found"),
        });

    let cfg = FiberHttpConfig {
        max_request_bytes: 128,
        max_conns: 8,
    };

    // Keep-alive GET + POST Content-Length + chunked POST + HEAD + close.
    let wire = concat!(
        "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n",
        "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\nhello",
        "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n",
        "HEAD /ping HTTP/1.1\r\nHost: x\r\n\r\n",
        "GET /chunked-out HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );
    // Feed in tiny 5-byte chunks to exercise incremental parsing and streaming decoders.
    let out = drive_fiber(cfg, Rc::clone(&handler), wire.as_bytes(), 5);
    let out_str = std::str::from_utf8(&out).unwrap();
    assert!(out_str.contains("HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\npong"));
    assert!(out_str.contains("HTTP/1.1 100 Continue\r\n\r\n"));
    assert!(out_str.contains("Content-Length: 5\r\nConnection: keep-alive\r\n\r\nhello"));
    assert!(out_str.contains("Content-Length: 5\r\nConnection: keep-alive\r\n\r\nabcde"));
    assert!(out_str.contains("Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n8\r\nstreamed\r\n0\r\n\r\n"));

    // Malformed request -> 400.
    let bad = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n";
    let bad_out = drive_fiber(cfg, Rc::clone(&handler), bad, 64);
    assert!(bad_out.starts_with(b"HTTP/1.1 400 Bad Request"));

    // Oversized Content-Length -> 413.
    let big = b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 999\r\n\r\n";
    let big_out = drive_fiber(cfg, handler, big, 64);
    assert!(big_out.starts_with(b"HTTP/1.1 413 Payload Too Large"));
}
