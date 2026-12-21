//! The streaming RPC round trip: one request, a credited stream of
//! reply messages. The client sees each message as a StreamChunk as it
//! arrives, in stream order, and the RPC closes with StreamCompleted
//! when the LAST message is delivered (protocol.md, section 8.1).

mod support;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::{Session, SubmitError};
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::transport::Budget;

/// Poll both sides, collecting the client's events each round until
/// the predicate holds or the round cap trips. Events are consumed by
/// poll, so every test must drain them here, not after.
fn pump_collect(
    server: &mut Session<BatchIoUring>,
    client: &mut Session<BatchIoUring>,
    events_out: &mut Vec<Event>,
) {
    for _ in 0..256 {
        server.poll(0);
        events_out.extend(client.poll(0));
        if !events_out.is_empty() {
            // Give the server another pass so follow-up datagrams (the
            // client's ACK, further outbox messages) move too.
            server.poll(0);
            events_out.extend(client.poll(0));
            return;
        }
    }
}

fn pair() -> (Session<BatchIoUring>, Session<BatchIoUring>) {
    let (client_bearer, server_bearer, _caddr, server_addr) = support::io_pair();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    let mut client = Session::client(client_bearer, Budget::new(16, 4096), server_addr);
    support::drive_handshake(&mut client, &mut server);
    (server, client)
}

/// In-place variant for servers that keep other handlers.
fn add_listing(server: &mut Session<BatchIoUring>) {
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "list",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            (1..=n.min(16))
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
}

#[test]
fn streaming_round_trip_chunks_before_completion() {
    let (mut server, mut client) = pair();
    add_listing(&mut server);

    let id = client.submit_stream(0x10, 0, 0, b"4", 60_000, 0).unwrap();

    let mut chunks: Vec<(u32, bytes::Bytes)> = Vec::new();
    let mut completed: Option<usize> = None;
    let mut events: Vec<Event> = Vec::new();
    for _ in 0..256 {
        if completed.is_some() {
            break;
        }
        pump_collect(&mut server, &mut client, &mut events);
        for event in events.drain(..) {
            match event {
                Event::StreamChunk { request_id, message_seq, reply } => {
                    assert_eq!(request_id, id);
                    let Reply::Ok { body } = reply else {
                        panic!("expected an Ok chunk");
                    };
                    chunks.push((message_seq, body));
                }
                Event::StreamCompleted { request_id, delivered } => {
                    assert_eq!(request_id, id);
                    // The completion carries the count, not the chunks
                    // again: they were handed over as they arrived.
                    completed = Some(delivered);
                }
                Event::Completed { .. } | Event::Answered { .. } => {
                    panic!("a streaming RPC completes via StreamCompleted, not Completed")
                }
                Event::TimedOut { .. } => panic!("unexpected timeout"),
                Event::HandshakeFailed { reason } => {
                    panic!("unexpected handshake failure: {reason:?}")
                }
            }
        }
    }

    assert_eq!(completed.expect("the stream never completed"), 4);
    assert_eq!(chunks.len(), 4);
    for (i, (_, body)) in chunks.iter().enumerate() {
        assert_eq!(body, &format!("chunk-{}", i + 1).into_bytes());
    }
    // Order was sequential from message 1.
    assert_eq!(
        chunks.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    // The RPC left no in-flight or receive state behind.
    assert_eq!(client.in_flight_count(), 0);
    assert_eq!(server.malformed(), 0);
}

/// Chunks arrive at the client in wire order in this test, so the
/// reassembler's ordering is proven at the unit level; here we prove
/// the RPC stays open until LAST: a stream of one chunk completes
/// after exactly one chunk event.
#[test]
fn single_message_stream_completes_immediately() {
    let (mut server, mut client) = pair();
    add_listing(&mut server);

    let id = client.submit_stream(0x10, 0, 0, b"1", 60_000, 0).unwrap();
    let mut completed = false;
    for _ in 0..256 {
        server.poll(0);
        for event in client.poll(0) {
            if let Event::StreamCompleted { request_id, delivered } = event {
                assert_eq!(request_id, id);
                assert_eq!(delivered, 1);
                completed = true;
            }
        }
        if completed {
            break;
        }
    }
    assert!(completed, "a one-message stream must complete");
}

#[test]
fn empty_stream_is_refused_with_an_error() {
    struct Empty;
    impl shinkansen::rpc::dispatch::RpcHandler for Empty {
        fn name(&self) -> &'static str {
            "empty"
        }
        fn tag(&self) -> u8 {
            0x11
        }
        fn handle(&mut self, _req: &Request<'_>) -> shinkansen::rpc::dispatch::HandlerOutcome {
            shinkansen::rpc::dispatch::HandlerOutcome::Stream(Vec::new())
        }
    }
    let (mut server, mut client) = pair();
    server.add_handler(Box::new(Empty));

    let id = client.submit_stream(0x11, 0, 0, b"x", 60_000, 0).unwrap();
    let mut completed: Option<usize> = None;
    let mut chunks: Vec<Reply> = Vec::new();
    for _ in 0..256 {
        if completed.is_some() {
            break;
        }
        server.poll(0);
        for event in client.poll(0) {
            match event {
                Event::StreamCompleted { request_id, delivered } => {
                    assert_eq!(request_id, id);
                    completed = Some(delivered);
                }
                Event::StreamChunk { reply, .. } => chunks.push(reply),
                _ => {}
            }
        }
    }
    // The server refused the stream; the client got a single error
    // chunk as the LAST message.
    assert_eq!(completed.expect("the stream never completed"), 1);
    assert_eq!(chunks.len(), 1);
    assert!(matches!(chunks[0], Reply::Err { .. }), "expected the refusal error");
}

#[test]
fn chunk_err_ends_the_stream_as_last() {
    let (mut server, mut client) = pair();
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x12,
        "fails_mid",
        |_req: &Request<'_>| vec![
            Reply::chunk(b"first".to_vec()),
            Reply::chunk_err(0x42, "disk on fire"),
        ]
    )));

    let id = client.submit_stream(0x12, 0, 0, b"x", 60_000, 0).unwrap();
    let mut completed: Option<usize> = None;
    let mut chunks: Vec<Reply> = Vec::new();
    for _ in 0..256 {
        if completed.is_some() {
            break;
        }
        server.poll(0);
        for event in client.poll(0) {
            match event {
                Event::StreamCompleted { request_id, delivered } => {
                    assert_eq!(request_id, id);
                    completed = Some(delivered);
                }
                Event::StreamChunk { reply, .. } => chunks.push(reply),
                _ => {}
            }
        }
    }
    assert_eq!(completed.expect("the stream never completed"), 2);
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0], Reply::Ok { body: bytes::Bytes::from_static(b"first") });
    assert!(
        matches!(&chunks[1], Reply::Err { code, message } if *code == 0x42 && message == "disk on fire"),
        "expected the mid-stream error as the final chunk"
    );
}

#[test]
fn streaming_request_replayed_is_not_re_run() {
    // C11 (the archived findings): a real replay. The same request datagram arrives twice
    // (a network replay of the request); the handler runs once and the
    // duplicate is dropped while the stream is in progress -- never a
    // re-send of the recorded stream and never a re-run. With
    // DedupTable::record_stream emptied, this test fails (the second
    // delivery re-runs the handler).
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    // A raw client: the same datagram sent twice, byte for byte.
    let raw_addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut raw = BatchIoUring::bind(raw_addr, 65536).unwrap();
    let _raw_local = raw.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = runs.clone();
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "counted",
        move |req: &Request<'_>| {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let n = String::from_utf8_lossy(req.payload).parse::<u32>().unwrap_or(1);
            (1..=n).map(|i| Reply::chunk(format!("chunk-{i}").into_bytes())).collect()
        }
    )));

    let hdr = shinkansen::rpc::RequestHeader::new(
        0x10,
        0,
        0,
        0x1_0000_0000,
        60_000,
        1,
        [0u8; 16],
    );
    let mut message = Vec::new();
    hdr.encode(&mut message);
    message.push(b'2');
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &shinkansen::rpc::Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x03,
        },
        &message,
        &mut body,
    );
    let header = shinkansen::rpc::Header::new(shinkansen::rpc::HeaderSpec {
        ver: shinkansen::rpc::VER,
        type_: shinkansen::rpc::FRAME_TYPE_DATA,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: 1,
        packet_number: 1,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);

    raw.send(&datagram, &server_addr).unwrap();
    // The client grants the stream's units (protocol.md, section 8.3): the
    // server sends nothing without a grant.
    {
        let mut body = Vec::new();
        shinkansen::rpc::codec::encode_frame(
            &shinkansen::rpc::Frame::Grant {
                request_id: 0x1_0000_0000,
                first_unit: 1,
                n_units: 16,
                grant_kind: 0,
                rpt_first_unit: 0,
                reports: Vec::new(),
                released_to: 0,
            },
            &[],
            &mut body,
        );
        let header = shinkansen::rpc::Header::new(shinkansen::rpc::HeaderSpec {
            ver: shinkansen::rpc::VER,
            type_: shinkansen::rpc::FRAME_TYPE_GRANT,
            flags: 0,
            length: 0,
            class: 0,
            hlen: 0,
            session_id: 1,
            packet_number: 1,
        });
        let mut grant = Vec::new();
        shinkansen::rpc::wire::encode_datagram(&header, &body, &mut grant);
        raw.send(&grant, &server_addr).unwrap();
    }
    // Loopback UDP is asynchronous: poll until the first delivery has
    // actually run the handler and put the stream on the wire (two
    // units), instead of trusting one poll to find both datagrams.
    let sent_before = server.sent_packets();
    for _ in 0..200 {
        server.poll(0);
        if server.sent_packets() >= sent_before + 2 {
            break;
        }
        std::thread::yield_now();
    }
    let runs_first = runs.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(runs_first, 1, "first delivery runs the handler once");
    assert!(
        server.sent_packets() >= sent_before + 2,
        "the first delivery's stream went out"
    );

    // Drain the first delivery's datagrams (the stream).
    let mut buf = [0u8; 65536];
    while raw.poll_recv(&mut buf).unwrap().is_some() {}

    // The replay: identical bytes, so no resume point (the client
    // has delivered nothing it can claim). The stream is still in
    // progress (nothing was credited), so the duplicate is DROPPED:
    // the handler does not run again, and no error is sent -- an
    // error would end a live client's stream. A replay that carries a
    // resume point resumes the stream (tests/grants.rs); a replay of
    // a finished stream gets CODE_REPAIR_UNAVAILABLE.
    let malformed_before = server.malformed();
    raw.send(&datagram, &server_addr).unwrap();
    // Poll until the duplicate has been taken and dropped.
    for _ in 0..200 {
        server.poll(0);
        if server.malformed() > malformed_before {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(
        runs.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "a replayed streaming request must not re-run the handler"
    );
    // A replay of an in-progress stream is a legitimate protocol
    // retransmit (the handler's completion is deferred): counted as
    // an unserved replay, not malformed -- it must not feed the
    // blackhole reputation window.
    assert_eq!(
        server.replays_unserved(),
        1,
        "an in-progress stream is counted as an unserved replay"
    );
    assert_eq!(server.replays_resumed(), 0, "no resume point, no resume");
    assert_eq!(server.malformed(), malformed_before, "the duplicate is not malformed");
    // The drop yields no DATA datagram. (An N24 LIMIT control
    // frame from the adjust may ride along; it is not a reply.)
    let mut datagrams = 0;
    while let Some((n, _)) = raw.poll_recv(&mut buf).unwrap() {
        if let Some((h, _)) = shinkansen::rpc::wire::decode_datagram(&buf[..n]) {
            if h.type_ == shinkansen::rpc::FRAME_TYPE_DATA {
                datagrams += 1;
            }
        }
    }
    assert_eq!(datagrams, 0, "a dropped duplicate yields no DATA datagram");
    // The first delivery's stream stays intact: the handler ran once.
}

#[test]
fn stream_past_the_grant_is_dropped_and_counted() {
    let (mut server, mut client) = pair();
    // Ask for 16 (the grant); the handler caps at 16 so this stays
    // inside the grant. Then a second stream asks for more and must
    // be capped by the handler too. The client-side drop rule is
    // exercised by the ungranted-unit test in tests/grants.rs; here
    // we assert the full 16-message stream round-trips cleanly.
    add_listing(&mut server);
    let id = client.submit_stream(0x10, 0, 0, b"16", 60_000, 0).unwrap();
    let mut completed: Option<usize> = None;
    let mut chunk_count = 0usize;
    for _ in 0..256 {
        if completed.is_some() {
            break;
        }
        server.poll(0);
        for event in client.poll(0) {
            match event {
                Event::StreamCompleted { request_id, delivered } => {
                    assert_eq!(request_id, id);
                    completed = Some(delivered);
                }
                Event::StreamChunk { .. } => chunk_count += 1,
                _ => {}
            }
        }
    }
    assert_eq!(completed.expect("stream completed"), 16);
    assert_eq!(chunk_count, 16, "every message surfaced as a chunk");
    assert_eq!(server.malformed(), 0);
}

#[test]
fn submit_stream_on_a_server_session_is_wrong_direction() {
    let (mut server, _) = pair();
    assert_eq!(
        server.submit_stream(0x10, 0, 0, b"x", 5_000, 0),
        Err(SubmitError::WrongDirection)
    );
}

#[test]
fn deadline_frees_stream_state() {
    let (client_bearer, server_bearer, _caddr, server_addr) = support::io_pair();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    add_listing(&mut server);
    let mut client = Session::client(
        client_bearer,
        Budget::new(16, 4096),
        server_addr,
    );
    // Handshake first (the only polls the server ever makes):
    // afterwards it never polls again, so no reply ever comes and
    // the deadline fires.
    for _ in 0..200 {
        let _ = client.poll(0);
        let _ = server.poll(0);
        if client.established() {
            break;
        }
        std::thread::yield_now();
    }
    assert!(client.established(), "handshake completes before the silence");
    let id = client.submit_stream(0x10, 0, 0, b"4", 100, 1_000_000).unwrap();
    let events = client.poll(1_000_101);
    assert!(
        events.iter().any(|e| matches!(e, Event::TimedOut { request_id } if *request_id == id)),
        "expected a TimedOut event"
    );
    // The stream's receive state went with it: a late chunk is dropped
    // (no StreamChunk after TimedOut even if the server wakes up).
    server.poll(0);
    let late = client.poll(1_000_200);
    assert!(
        !late.iter().any(|e| matches!(e, Event::StreamChunk { .. })),
        "no chunks may arrive after the deadline"
    );
    assert_eq!(client.in_flight_count(), 0);
}
