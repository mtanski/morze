//! Regression tests: one test per regression case.
//! Each test fails
//! against the original behavior and passes against the fixed behavior,
//! so these pin the fixes. The full probes are archived in the same file
//! (Appendix A).

mod support;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::{Session, SubmitError};
use shinkansen::rpc::codec::{decode_body, encode_frame};
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::rpc::wire::{build_datagram, decode_datagram, encode_datagram};
use shinkansen::rpc::{Frame, Header, HeaderSpec, RequestHeader, FRAME_TYPE_DATA, FRAME_TYPE_GRANT, FRAME_TYPE_HELLO, FRAME_TYPE_HELLO_ACK, FRAME_TYPE_LIMIT};
use shinkansen::transport::{Budget, ExplicitSlot, Flow, Grant, Owner, Slots, Stream};

// ---- helpers ---------------------------------------------------------------

fn pair_with(
    client_budget: Budget,
    max_packet: usize,
) -> (Session<BatchIoUring>, Session<BatchIoUring>, std::net::SocketAddr) {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), max_packet).unwrap();
    let _client_addr = client_bearer.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    let mut client = Session::client(client_bearer, client_budget, server_addr);
    support::drive_handshake(&mut client, &mut server);
    (server, client, server_addr)
}

fn pair() -> (Session<BatchIoUring>, Session<BatchIoUring>, std::net::SocketAddr) {
    pair_with(Budget::new(8, 4096), 65536)
}

fn add_echo(server: &mut Session<BatchIoUring>) {
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
}

fn completed_id(events: &[Event], id: u64) -> bool {
    events
        .iter()
        .any(|e| matches!(e, Event::Completed { request_id, .. } if *request_id == id))
}

/// A request datagram exactly as Session::client builds it, for raw
/// sockets that stand in for a session.
fn raw_request(packet_number: u64, session_id: u64, request_id: u64, payload: &[u8]) -> Vec<u8> {
    let hdr = RequestHeader::new(0x01, 0, 0, request_id, 5_000, payload.len() as u32, [0u8; 16]);
    let mut message = Vec::new();
    hdr.encode(&mut message);
    message.extend_from_slice(payload);
    let mut body = Vec::new();
    encode_frame(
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
    build_datagram(FRAME_TYPE_DATA, session_id, packet_number, &body)
}

// ---- B1: each op is answered by its own handler ---------------------------

#[test]
fn b1_dispatch_ignores_op_tag() {
    let (mut server, mut client, _) = pair();
    add_echo(&mut server);
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x02,
        "upper",
        |req: &Request<'_>| {
            Reply::ok(String::from_utf8_lossy(req.payload).to_uppercase().into_bytes())
        }
    )));

    for op in [0x01u8, 0x02] {
        let id = client.submit_small(op, 0, 0, b"hello", 5_000, 0, false).unwrap();
        let _ = client.poll(0); // flush the submit (poll boundary)
        server.poll(0);
        let events = client.poll(0);
        let reply = events
            .iter()
            .find_map(|e| match e {
                Event::Completed { request_id, reply } if *request_id == id => Some(reply.clone()),
                _ => None,
            })
            .expect("completed");
        match reply {
            Reply::Ok { body } => {
                assert_eq!(
                    String::from_utf8_lossy(&body),
                    if op == 0x02 { "HELLO" } else { "hello" }
                );
            }
            _ => panic!("expected Ok"),
        }
    }
}

// ---- B2: one reply acks one packet, no double-count ------------------------

#[test]
fn b2_reply_acks_packet_once() {
    // The client window is 2: two requests go out, the third is refused.
    let (mut server, mut client, _) = pair_with(Budget::new(2, 4096), 65536);
    add_echo(&mut server);
    let _ = client.submit_small(0x01, 0, 0, b"r1", 60_000, 0, false).unwrap();
    let _ = client.submit_small(0x01, 0, 0, b"r2", 60_000, 0, false).unwrap();
    assert_eq!(client.submit_small(0x01, 0, 0, b"r3", 60_000, 0, false), Err(SubmitError::NoCredit));
    assert_eq!(client.flow_outstanding(), 2);
    // Two replies -> two credits returned, one each.
    for _ in 0..20 {
        server.poll(0);
        client.poll(0);
    }
    assert_eq!(client.flow_outstanding(), 0);
    // After both replies, the client may submit again.
    assert!(client.submit_small(0x01, 0, 0, b"r3", 60_000, 0, false).is_ok());
}

// ---- B3: replays return the stored reply without re-running ---------------

#[test]
fn b3_replay_returns_stored_reply() {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    // A raw client: the same datagram sent twice, byte for byte.
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let _raw_addr = raw.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = runs.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "counted",
        move |_req: &Request<'_>| {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Reply::ok(b"done".to_vec())
        }
    )));

    let datagram = raw_request(1, 1, 0x1_0000_0000, b"same");
    raw.send(&datagram, &server_addr).unwrap();
    server.poll(0);
    let runs_first = runs.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(runs_first, 1, "first delivery runs the handler once");

    // Replay the identical datagram: the stored reply goes back and the
    // handler must not run again.
    raw.send(&datagram, &server_addr).unwrap();
    server.poll(0);
    let runs_after = runs.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(runs_after, 1, "a replay must not re-run the handler");

    // The replay still produced a reply datagram (dedup replay path).
    // An N24 LIMIT frame may be interleaved (the receiver's advertised
    // limit changed when the queue was measured): it is control, not a
    // reply, and does not count.
    let mut buf = [0u8; 65536];
    let mut replies = 0;
    while let Some((n, _)) = raw.poll_recv(&mut buf).unwrap_or(None) {
        let (h, _) = decode_datagram(&buf[..n]).unwrap();
        if h.type_ == FRAME_TYPE_LIMIT {
            continue;
        }
        replies += 1;
    }
    assert_eq!(replies, 2, "each delivery (original + replay) gets one reply");
}

// ---- B4: failed submit preserves accounting -------------------------------

#[test]
fn b4_failed_submit_preserves_credit_and_in_flight() {
    // A small max_packet so the big payload is refused up front.
    let (_, mut client, _) = pair_with(Budget::new(8, 4096), 1500);
    let big = vec![0u8; 5000];
    let err = client.submit_small(0x01, 0, 0, &big, 5_000, 0, false).unwrap_err();
    assert_eq!(err, SubmitError::TooLarge);
    // No credit leaked: a small payload submits and stays in flight.
    assert!(client.submit_small(0x01, 0, 0, b"tiny", 5_000, 0, false).is_ok());
    assert_eq!(client.in_flight_count(), 1);
    assert_eq!(client.flow_outstanding(), 1);
}

// ---- B5: wire carries the session id and monotonic packet numbers ---------

#[test]
fn b5_client_datagrams_carry_session_id_and_monotonic_numbers() {
    // A raw receiver sits in front of the client, catching its datagrams.
    let mut receiver = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let raw_addr = receiver.local_addr();
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let client_addr = client_bearer.local_addr();
    let mut client = Session::client(client_bearer, Budget::new(8, 4096), raw_addr);
    // Drive the handshake by hand: the client's first poll sends
    // HELLO (header session 0); answer with a HELLO_ACK assigning
    // session 9, which the submits below then carry.
    let _ = client.poll(0);
    let mut buf0 = [0u8; 65536];
    let (n, _) = receiver.poll_recv(&mut buf0).unwrap().expect("the HELLO");
    let (h, _) = decode_datagram(&buf0[..n]).unwrap();
    assert_eq!(h.type_, FRAME_TYPE_HELLO, "first client datagram is its HELLO");
    assert_eq!(h.session_id, 0, "HELLO rides the unassigned session");
    let mut body = Vec::new();
    encode_frame(
        &Frame::HelloAck {
            session_id: 9,
            version: shinkansen::rpc::header::VER,
            features: 0,
            initial_packet_number: 1,
            time: 0,
            reset_token: 0,
            frame_size: 64512,
        },
        &[],
        &mut body,
    );
    let header = Header::new(HeaderSpec {
        ver: shinkansen::rpc::header::VER,
        type_: FRAME_TYPE_HELLO_ACK,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: 9,
        packet_number: 77,
    });
    let mut datagram = Vec::new();
    encode_datagram(&header, &body, &mut datagram);
    receiver.send(&datagram, &client_addr).unwrap();
    let _ = client.poll(0);
    assert_eq!(client.session_id(), 9, "HELLO_ACK assigned session 9");
    for _ in 0..3 {
        client.submit_small(0x01, 0, 0, b"hi", 60_000, 0, false).unwrap();
    }
    let _ = client.poll(0); // flush the submits (poll boundary)
    let mut buf = [0u8; 65536];
    let mut headers = Vec::new();
    while let Some((n, _)) = receiver.poll_recv(&mut buf).unwrap() {
        let (h, _) = decode_datagram(&buf[..n]).unwrap();
        headers.push(h);
    }
    assert_eq!(headers.len(), 3);
    let mut numbers = Vec::new();
    for h in &headers {
        assert_eq!(h.session_id, 9, "client datagrams must carry the session id");
        assert_eq!(h.type_, FRAME_TYPE_DATA);
        numbers.push(h.packet_number);
    }
    // The HELLO consumed packet number 1 (numbering-only control).
    assert_eq!(numbers, vec![2, 3, 4], "packet numbers must be monotonic");
}

#[test]
fn b5_server_replies_carry_session_id_and_monotonic_packets() {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    let mut client_raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let _client_raw_addr = client_raw.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    add_echo(&mut server);

    for pn in 1..=3u64 {
        // Sequential ids (session 1, seq 0..2): the window gate
        // parks anything ahead of the base.
        let datagram = raw_request(pn, 1, 0x1_0000_0000 + (pn - 1), b"hi");
        client_raw.send(&datagram, &server_addr).unwrap();
        server.poll(0);
    }
    let mut buf = [0u8; 65536];
    let mut numbers = Vec::new();
    while let Some((n, _src)) = client_raw.poll_recv(&mut buf).unwrap() {
        let (h, _) = decode_datagram(&buf[..n]).unwrap();
        // N24: LIMIT frames are control (the advertised outstanding
        // limit changed); the session/monotonic assertions are
        // about the reply datagrams. (The LIMIT's header session
        // is 0 here: this raw peer never HELLOed, so it has no
        // assigned session to stamp.)
        if h.type_ == FRAME_TYPE_LIMIT {
            continue;
        }
        assert_eq!(h.session_id, 1, "server replies must carry the session id");
        assert_eq!(h.type_, FRAME_TYPE_DATA);
        numbers.push(h.packet_number);
    }
    // The server answered all three requests; reply packets are
    // strictly monotonic. Packet numbers need not be consecutive:
    // N24 LIMIT control frames consume numbers between replies
    // (the adjust fires on the peer's second poll, so the first
    // LIMIT lands after the first reply).
    assert_eq!(numbers.len(), 3, "three replies: {numbers:?}");
    assert!(
        numbers.windows(2).all(|w| w[1] > w[0]),
        "server reply packet numbers must be monotonic: {numbers:?}"
    );
}

// ---- B7: absolute deadline on the wire ------------------------------------

#[test]
fn b7_deadline_is_absolute_on_the_wire() {
    let (_, mut client, _) = pair();
    let now_ms = 1_000_000u64;
    let _id = client.submit_small(0x01, 0, 0, b"x", 100, now_ms, false).unwrap();
    assert_eq!(client.flow_outstanding(), 1);
    // After the deadline passes, the entry expires and the credit returns.
    let events = client.poll(now_ms + 101);
    let timed_out = events.iter().any(|e| matches!(e, Event::TimedOut { .. }));
    assert!(timed_out);
    assert_eq!(client.flow_outstanding(), 0);
}

// ---- B8: malformed lengths rejected ---------------------------------------

#[test]
fn b8_malformed_length_is_rejected() {
    // A well-formed datagram decodes.
    let good = build_datagram(FRAME_TYPE_DATA, 1, 1, &[0xAA; 32]);
    assert!(decode_datagram(&good).is_some());

    // Rebuild the header with a length that lies about the datagram
    // size. The header CRC is valid; the only fault is the length.
    let (h, body) = decode_datagram(&good).unwrap();
    let lying = Header::new(HeaderSpec {
        length: good.len() as u32 + 1,
        ver: h.ver,
        type_: h.type_,
        flags: h.flags,
        class: h.class,
        hlen: h.hlen,
        session_id: h.session_id,
        packet_number: h.packet_number,
    });
    let mut bad = lying.to_bytes().to_vec();
    bad.extend_from_slice(body);
    assert!(decode_datagram(&bad).is_none());

    // A truncated datagram is rejected too.
    assert!(decode_datagram(&good[..good.len() - 1]).is_none());
}

// ---- B9: stream hides later messages behind an incomplete head ------------

#[test]
fn b9_stream_hides_later_messages_behind_head() {
    let mut s = Stream::new(1);
    s.start_message(1, 4);
    s.start_message(2, 2);
    s.add_frame(2, 0, vec![9, 9]);
    assert!(s.poll_completed().is_empty());
    s.add_frame(1, 0, vec![1, 2]);
    assert!(s.poll_completed().is_empty());
    s.add_frame(1, 2, vec![3, 4]);
    let done = s.poll_completed();
    assert_eq!(done.len(), 2);
    assert_eq!(done[0].seq, 1);
    assert_eq!(done[1].seq, 2);
}

// ---- B10: slots refuse empty grants and partial completion ----------------

#[test]
fn b10_slots_refuse_empty_grants_and_partial_completion() {
    let mut s = Slots::new();
    assert!(!s.grant(Grant::Count(0)));
    assert!(!s.grant(Grant::Slots(vec![])));
    assert!(s.is_receiver_owned());

    let mut s = Slots::new();
    s.grant(Grant::Slots(vec![
        ExplicitSlot { address: 1, rkey: 1, length: 4096, index: 0 },
        ExplicitSlot { address: 2, rkey: 1, length: 4096, index: 1 },
    ]));
    let owner = s.complete(Some(0));
    assert_eq!(owner, Owner::Sender(1));
    assert_eq!(s.explicit_slots(), 1);
    let owner = s.complete(Some(1));
    assert_eq!(owner, Owner::Receiver);
    assert_eq!(s.explicit_slots(), 0);
}

// ---- B11: needs_retransmit requires a threshold ack -----------------------

#[test]
fn b11_needs_retransmit_requires_threshold_ack() {
    let mut f = Flow::new(1, Budget::new(8, 128));
    let a = f.send(1).unwrap();
    let b = f.send(1).unwrap();
    let c = f.send(1).unwrap();
    let d = f.send(1).unwrap();
    assert!(!f.needs_retransmit());
    // Everything acked, nothing lost: still no retransmit signal.
    assert!(f.on_ack_packet(a));
    assert!(f.on_ack_packet(b));
    assert!(f.on_ack_packet(c));
    assert!(f.on_ack_packet(d));
    assert!(!f.needs_retransmit());
    assert_eq!(f.unacked(), 0);
}

// ---- B12: grant counts round-trip exactly ---------------------------------

#[test]
fn b12_grant_credits_round_trip() {
    let frame = shinkansen::rpc::Frame::Grant {
        request_id: 1,
        first_unit: 0,
        n_units: 1024,
        grant_kind: 0,
        rpt_first_unit: 0,
        reports: Vec::new(),
        released_to: 0,
    };
    let mut body = Vec::new();
    encode_frame(&frame, &[], &mut body);
    let (parsed, _) = decode_body(FRAME_TYPE_GRANT, &body).expect("parses");
    assert_eq!(parsed, frame);
}

// ---- D1: server answers the requesting client -----------------------------

#[test]
fn d1_server_answers_the_requesting_client() {
    let (mut server, _client, server_addr) = pair();
    add_echo(&mut server);

    // Client B is a second session to the same server; it must get
    // the reply, not the unused first client (demux receive routes
    // by source address).
    let client_b_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let mut client_b = Session::client(client_b_bearer, Budget::new(8, 4096), server_addr);
    support::drive_handshake(&mut client_b, &mut server);

    let id = client_b.submit_small(0x01, 0, 0, b"from B", 5_000, 0, false).unwrap();
    let _ = client_b.poll(0); // flush the submit (poll boundary)
    server.poll(0);

    let mut completed_b = false;
    for _ in 0..20 {
        let events = client_b.poll(0);
        if completed_id(&events, id) {
            completed_b = true;
            break;
        }
        std::thread::yield_now();
    }
    assert!(completed_b, "client B did not receive its reply");
    // The request parsed cleanly end to end.
    assert_eq!(server.malformed(), 0);
}

// ---- D2: deferred completion ----------------------------------------------

#[test]
fn d2_pending_request_completes_via_complete_call() {
    struct Deferred;
    impl RpcHandler for Deferred {
        fn name(&self) -> &'static str {
            "deferred"
        }
        fn tag(&self) -> u8 {
            0x03
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            HandlerOutcome::Pending
        }
    }

    let (client_bearer, server_bearer, client_addr, server_addr) = support::io_pair();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    let mut client = Session::client(client_bearer, Budget::new(8, 4096), server_addr);
    server.add_handler(Box::new(Deferred));
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_small(0x03, 0, 0, b"payload", 5_000, 0, false).unwrap();
    let _ = client.poll(0); // flush the submit (poll boundary)
    let _ = server.poll(0);
    assert_eq!(server.pending_count(), 1);

    // The pending key is the requesting peer (the client's address):
    // a different peer must not complete the entry (the archived finding on peer keying).
    let reply = Reply::ok(b"done".to_vec());
    let mut events = Vec::new();
    assert!(!server.complete(&server_addr, id, Reply::ok(b"no".to_vec()), 0, &mut events));
    assert_eq!(server.pending_count(), 1, "a different peer must not complete the request");
    assert!(server.complete(&client_addr, id, reply, 0, &mut events));
    assert_eq!(server.pending_count(), 0);

    let events = client.poll(0);
    assert!(completed_id(&events, id), "client did not complete the deferred reply");
}

// ---- B17: two clients, same first id: each gets its own reply --------------

#[test]
fn b17_two_clients_do_not_share_dedup_entries() {
    // Multi-peer server: the sim bearer (a ring lane serves one peer
    // only -- this test's whole point is two clients on one server).
    let net = support::sim::SimNet::shared();
    let mut server = Session::server(
        support::sim::SimBearer::new(&net, 20),
        Budget::new(64, 4096),
    );
    // The handler counts its runs and echoes the payload back: the
    // reply tells the clients apart and the count catches a replay
    // that skipped the handler.
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = runs.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "echo",
        move |req: &Request<'_>| {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Reply::ok(req.payload.to_vec())
        }
    )));

    let mk_client = |endpoint: u32| {
        Session::client(
            support::sim::SimBearer::new(&net, endpoint),
            Budget::new(8, 4096),
            20,
        )
    };
    // The two clients differ by SOURCE (peer_key, the dedup
    // discriminator) and by server-assigned session (see
    // sequential-ids.md): HELLO hands each its own session
    // number, so even the seq spaces cannot collide.
    let mut client_a = mk_client(30);
    let mut client_b = mk_client(31);

    // HELLO assigns each client a distinct session before any
    // submit mints (the server's counter is the allocator).
    for _ in 0..20 {
        server.poll(0);
        client_a.poll(0);
        client_b.poll(0);
        if client_a.established() && client_b.established() {
            break;
        }
    }
    assert_ne!(
        client_a.session_id(),
        client_b.session_id(),
        "distinct server-assigned sessions"
    );

    let id_a = client_a.submit_small(0x01, 0, 0, b"from A", 60_000, 0, false).unwrap();
    let id_b = client_b.submit_small(0x01, 0, 0, b"from B", 60_000, 0, false).unwrap();

    let mut ev_a = Vec::new();
    let mut ev_b = Vec::new();
    for _ in 0..20 {
        server.poll(0);
        ev_a.extend(client_a.poll(0));
        ev_b.extend(client_b.poll(0));
        if completed_id(&ev_a, id_a) && completed_id(&ev_b, id_b) {
            break;
        }
        std::thread::yield_now();
    }

    let reply_of = |events: &[Event], id: u64| -> Option<Vec<u8>> {
        events.iter().find_map(|e| match e {
            Event::Completed { request_id, reply: Reply::Ok { body } } if *request_id == id => {
                Some(body.to_vec())
            }
            _ => None,
        })
    };
    assert_eq!(
        reply_of(&ev_a, id_a).as_deref(),
        Some(b"from A".as_slice()),
        "client A must get its own reply"
    );
    assert_eq!(
        reply_of(&ev_b, id_b).as_deref(),
        Some(b"from B".as_slice()),
        "client B must get its own reply, not client A's stored reply"
    );
    assert_eq!(
        runs.load(std::sync::atomic::Ordering::Relaxed),
        2,
        "the handler must run once per client, not be skipped as a replay"
    );
}

// ---- D4: Session is Send --------------------------------------------------

#[test]
fn d4_session_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<Session<BatchIoUring>>();
}
