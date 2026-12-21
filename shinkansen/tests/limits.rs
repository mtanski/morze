//! The enforceable limits (design.md, N19): each cap in
//! docs/network/config.md gets a test that fails when the cap is
//! removed or moved. The forged-ACK and idle-expiry defenses live in
//! recovery_exchange.rs; the contested ceiling, the per-peer stream
//! and pending caps, the dedup bounds and the expiry knobs live here.

mod support;

use shinkansen::bearer::{Bearer, MuxBearer};
use shinkansen::client::session::{Session, SubmitError};
use shinkansen::config::Limits;
use shinkansen::rpc::dispatch::{CODE_RESOURCE_EXHAUSTED, Event, Reply, Request};
use shinkansen::rpc_op;
use shinkansen::transport::Budget;
use support::sim::{SharedNet, SimBearer, SimNet};

/// The server's sim endpoint id in every test (clients/raws take
/// fresh ids from `next_id`).
const SERVER_ID: u32 = 20;

static NEXT_ID: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1000);

fn next_id() -> u32 {
    NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

fn echo_server(net: &SharedNet, window: usize) -> (Session<SimBearer>, u32) {
    let bearer = SimBearer::new(net, SERVER_ID);
    let mut server = Session::server(bearer, Budget::new(window, 4096));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
    (server, SERVER_ID)
}

fn client_for(net: &SharedNet, addr: u32) -> Session<SimBearer> {
    let bearer = SimBearer::new(net, next_id());
    Session::client(bearer, Budget::new(64, 4096), addr)
}

/// A raw streaming request with the given payload, from `raw` to
/// `addr`: the client never acks, so the server's frames stay
/// outstanding.
fn send_streaming_request_on(
    raw: &mut SimBearer,
    addr: &u32,
    request_id: u64,
    payload: u32,
    packet_number: u64,
    op: u8,
) {
    let hdr = shinkansen::rpc::RequestHeader::new(
        op,
        0,
        0,
        request_id,
        0,
        8,
        [0u8; 16],
    );
    let mut message = Vec::new();
    hdr.encode(&mut message);
    message.extend_from_slice(format!("{payload}").as_bytes());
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
        packet_number,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
    raw.send(&datagram, addr).unwrap();
}

/// A GRANT datagram granting units `first_unit .. first_unit +
/// n_units` of `request_id`, from `raw` to `addr`: the raw client
/// grants the server's stream units (protocol.md, section 8.3). The server
/// sends nothing for a stream that has no grant.
fn send_grant_from(
    raw: &mut SimBearer,
    addr: &u32,
    request_id: u64,
    first_unit: u32,
    n_units: u16,
) {
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &shinkansen::rpc::Frame::Grant {
            request_id,
            first_unit,
            n_units,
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
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
    raw.send(&datagram, addr).unwrap();
}

/// A REPORT datagram from `raw` to `addr`: the raw client reports one
/// unit's step bitmap for `request_id` (protocol.md, section 8.5) -- a
/// set bit says the client fully holds that 16 KiB step of the unit
/// (REVIEW.md R1 step 4, decision D6).
fn send_report_from(
    raw: &mut SimBearer,
    addr: &u32,
    request_id: u64,
    unit: u32,
    bitmap: u32,
) {
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &shinkansen::rpc::Frame::Report {
            request_id,
            // The wire bitmap is 64 bits of steps (REVIEW.md R1 step
            // 4, decision D6): bit k = step k, 16 KiB, fully held.
            reports: vec![(unit, bitmap as u64)],
        },
        &[],
        &mut body,
    );
    let header = shinkansen::rpc::Header::new(shinkansen::rpc::HeaderSpec {
        ver: shinkansen::rpc::VER,
        type_: shinkansen::rpc::frame::FRAME_TYPE_REPORT,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: 1,
        packet_number: 1,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
    raw.send(&datagram, addr).unwrap();
}

/// A pure-release GRANT reporting units `first_unit .. first_unit +
/// n_units` of `request_id` delivered, from `raw` to `addr` (the raw
/// client releases the server's units; protocol.md, section 8.3). Copied from
/// tests/grants.rs.
fn send_release_from(
    raw: &mut SimBearer,
    addr: &u32,
    request_id: u64,
    first_unit: u32,
    n_units: u16,
) {
    let released_to = first_unit.saturating_add(n_units as u32).saturating_sub(1);
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &shinkansen::rpc::Frame::Grant {
            request_id,
            first_unit: released_to + 1,
            n_units: 0,
            grant_kind: 0,
            rpt_first_unit: 0,
            reports: Vec::new(),
            released_to,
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
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
    raw.send(&datagram, addr).unwrap();
}

/// The contested ceiling, now in bytes (design.md, N16):
/// a peer that holds frames while another peer also does may hold at
/// most `peer_ceiling_num x pool_bytes / peer_ceiling_den` bytes of
/// them -- a fraction of the POOL, not of the shared packet window
/// (which bulk does not use). The gate is checked per fragment, so
/// a unit that crosses the ceiling mid-unit still drains: a peer's
/// held bytes stop at or just above the ceiling, never a whole unit
/// past it. An UNCONTESTED peer is not capped at all.
#[test]
fn contested_ceiling_limits_one_peer_in_bytes() {
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 65536));
    // Pool 4 MiB, ceiling 1/4: 1 MiB of held frames per contested
    // peer. The bulk byte window is 4 MiB so it is not the limit
    // here. The floor is an explicit 512 KiB: the validate rule
    // refuses a pool below 8 floors, and 4 MiB / 8 = 512 KiB.
    server.set_limits(Limits {
        pool_bytes: 4 << 20,
        peer_ceiling_num: 1,
        peer_ceiling_den: 4,
        window_bytes_blk: 4 << 20,
        peer_floor_bytes: 512 << 10,
        ..Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "list",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            // Each message is a body of 2 x FRAME_BYTES_BLK bytes:
            // two fragments, and the fragment datagram is 64 584
            // bytes (36 + 17 + 19 + 65 512). Nine messages = 18
            // fragments = about 1.16 MiB.
            (1..=n.min(16))
                .map(|_| Reply::chunk(vec![b'.'; 2 * shinkansen::config::FRAME_BYTES_BLK]))
                .collect()
        }
    )));

    // Peer A: a stream of 9 messages, never released. Uncontested,
    // A drains its whole outbox: 18 fragments, 1 162 512 bytes.
    let mut a = SimBearer::new(&net, next_id());
    let a_addr = a.peer_id();
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, 9, 1, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    for _ in 0..20 {
        let _ = server.poll(0);
    }
    let a_bytes = server.peer_bulk_bytes(&a_addr);
    assert!(
        a_bytes >= 16 * 64576,
        "an uncontested peer sends all 18 fragments, got {a_bytes}"
    );
    assert!(
        a_bytes <= 18 * 64576,
        "an uncontested peer sends no more than its stream, got {a_bytes}"
    );

    // Peer B: also 9 messages. Now the ceiling (1 MiB) caps B while
    // A holds frames: B crosses 1 MiB mid-unit and stops at or just
    // above it, at most one unit's worth past. A stays put.
    let mut b = SimBearer::new(&net, next_id());
    let b_addr = b.peer_id();
    send_streaming_request_on(&mut b, &addr, 0x1_0000_0000, 9, 2, 0x10);
    send_grant_from(&mut b, &addr, 0x1_0000_0000, 1, 16);
    for _ in 0..20 {
        let _ = server.poll(0);
    }
    let b_bytes = server.peer_bulk_bytes(&b_addr);
    // B is gated per fragment: 16 fragments are just under the 1 MiB
    // ceiling, the 17th crosses it and the 18th is blocked. So B holds
    // exactly 17 fragments, strictly fewer than the 18 an ungated peer
    // sends (which is what A, alone at first, holds).
    assert_eq!(
        b_bytes,
        17 * 64576,
        "B stops one fragment past its 1 MiB ceiling"
    );
    assert!(
        b_bytes < a_bytes,
        "the contested peer holds fewer bytes than the uncontested one"
    );
    assert_eq!(
        server.peer_bulk_bytes(&a_addr),
        a_bytes,
        "A's held bytes stay put once B is capped"
    );
    assert_eq!(
        server.bulk_outstanding_bytes(),
        server.peer_bulk_bytes(&a_addr) + server.peer_bulk_bytes(&b_addr),
        "the held-byte counters sum to the bulk window"
    );
}

/// A peer alone is not capped (design.md, N16): the contested
/// ceiling bites only when a second peer also holds frames, so one
/// peer requesting the same stream uncontested drains all 18
/// fragments (about 1.16 MiB, well past the 1 MiB a contested peer
/// would stop at).
#[test]
fn a_peer_alone_is_not_capped() {
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 65536));
    server.set_limits(Limits {
        pool_bytes: 4 << 20,
        peer_ceiling_num: 1,
        peer_ceiling_den: 4,
        window_bytes_blk: 4 << 20,
        peer_floor_bytes: 512 << 10,
        ..Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "list",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            (1..=n.min(16))
                .map(|_| Reply::chunk(vec![b'.'; 2 * shinkansen::config::FRAME_BYTES_BLK]))
                .collect()
        }
    )));
    let mut a = SimBearer::new(&net, next_id());
    let a_addr = a.peer_id();
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, 9, 1, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    for _ in 0..20 {
        let _ = server.poll(0);
    }
    let a_bytes = server.peer_bulk_bytes(&a_addr);
    assert!(
        a_bytes >= 16 * 64576,
        "an uncontested peer is not capped at the 1 MiB ceiling, got {a_bytes}"
    );
}

/// A released frame returns the peer's held bytes (design.md, N16): a real
/// client re-grants as it delivers (each grant carries the frontier), and at completion
/// the final pure release (no per-frame ACK in bulk) names the rest -- so once the stream is
/// done and a few polls have run, the server holds nothing of the
/// client's. This exercises `release_piece_frame` lowering
/// `peer_bulk_bytes` (the single release path).
#[test]
fn a_released_frame_returns_the_peer_s_ceiling() {
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 65536));
    server.set_limits(Limits {
        pool_bytes: 4 << 20,
        peer_ceiling_num: 1,
        peer_ceiling_den: 4,
        window_bytes_blk: 4 << 20,
        peer_floor_bytes: 512 << 10,
        ..Limits::default()
    });
    // 40 one-fragment messages.
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "list",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    // The client's address must be taken before its session consumes
    // the bearer.
    let client_bearer = SimBearer::new(&net, next_id());
    let client_addr = client_bearer.peer_id();
    let mut client =
        Session::client(client_bearer, Budget::new(64, 4096), addr);
    support::drive_handshake(&mut client, &mut server);
    let id = client.submit_stream(0x10, 0, 0, b"40", 0, 0).unwrap();

    // A simple clock: a fixed start plus 20 ms per turn.
    let mut now_ms = 1000u64;
    let mut completed = false;
    for _ in 0..512 {
        let mut events = server.poll(now_ms);
        events.extend(client.poll(now_ms));
        for event in events {
            if let Event::StreamCompleted { request_id, .. } = event {
                assert_eq!(request_id, id);
                completed = true;
            }
        }
        now_ms += 20;
        if completed {
            break;
        }
    }
    assert!(completed, "the stream never completed");
    // A few extra polls so the final release lands and the pump drains.
    for _ in 0..4 {
        let _ = server.poll(now_ms);
        let _ = client.poll(now_ms);
        now_ms += 20;
    }
    assert_eq!(
        server.peer_bulk_bytes(&client_addr),
        0,
        "the peer's held bytes return when its frames are released"
    );
    assert_eq!(server.bulk_outstanding_bytes(), 0);
}

/// `peer_max_streams`: a client past the cap gets its next streaming
/// request refused with RESOURCE_EXHAUSTED (0x0FF3). Dispatch must
/// know the outcome is a stream before it can apply the cap, so the
/// handler runs -- but no outbox is created, no message is sent, and
/// the refusal is the only reply (the cap bounds the memory, which is
/// the point).
#[test]
fn peer_max_streams_refuses_with_resource_exhausted() {
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    server.set_limits(Limits {
        peer_max_streams: 2,
        ..Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "counted",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            (1..=n.min(16))
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));

    let mut client = client_for(&net, addr);
    support::drive_handshake(&mut client, &mut server);
    // Two streams the client does not complete: both outboxes stay.
    client.submit_stream(0x10, 0, 0, b"1", 60_000, 0).unwrap();
    client.submit_stream(0x10, 0, 0, b"1", 60_000, 0).unwrap();
    let refused = client.submit_stream(0x10, 0, 0, b"1", 60_000, 0).unwrap();
    let _ = client.poll(0); // flush the submits (poll boundary)
    let _ = server.poll(0);

    // The refusal surfaces on the client as the stream's single
    // message: a StreamChunk carrying the error (mid-stream errors
    // travel as labeled messages, protocol.md, section 8.6), then the
    // LAST closes the stream with StreamCompleted. No Ok chunk.
    let mut ok_chunks = 0;
    let mut refused_code = None;
    let mut completed = false;
    for _ in 0..64 {
        for e in client.poll(0) {
            match e {
                Event::StreamChunk {
                    request_id,
                    reply: Reply::Ok { .. },
                    ..
                } if request_id == refused => ok_chunks += 1,
                Event::StreamChunk {
                    request_id,
                    reply: Reply::Err { code, .. },
                    ..
                } if request_id == refused => refused_code = Some(code),
                Event::StreamCompleted { request_id, .. } if request_id == refused => {
                    completed = true
                }
                _ => {}
            }
        }
        if completed {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(ok_chunks, 0, "the refused stream sent no data messages");
    assert_eq!(refused_code, Some(CODE_RESOURCE_EXHAUSTED));
    assert!(completed, "the refusal terminates the stream");

    // A different peer is not refused: the cap is per peer.
    let mut other = client_for(&net, addr);
    support::drive_handshake(&mut other, &mut server);
    other.submit_stream(0x10, 0, 0, b"1", 60_000, 0).unwrap();
    let _ = other.poll(0); // flush the submit (poll boundary)
    let _ = server.poll(0);
    let mut other_chunks = 0;
    for _ in 0..64 {
        for e in other.poll(0) {
            if let Event::StreamChunk { .. } = e {
                other_chunks += 1;
            }
        }
        if other_chunks > 0 {
            break;
        }
        std::thread::yield_now();
    }
    assert!(other_chunks > 0, "the cap is per peer, not global");
}

/// `peer_max_pending`: deferred requests past the cap are refused,
/// not queued.
#[test]
fn peer_max_pending_refuses_with_resource_exhausted() {
    struct Deferred;
    impl shinkansen::rpc::dispatch::RpcHandler for Deferred {
        fn name(&self) -> &'static str {
            "deferred"
        }
        fn tag(&self) -> u8 {
            0x03
        }
        fn handle(&mut self, _req: &Request<'_>) -> shinkansen::rpc::dispatch::HandlerOutcome {
            shinkansen::rpc::dispatch::HandlerOutcome::Pending
        }
    }

    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    server.set_limits(Limits {
        peer_max_pending: 2,
        ..Limits::default()
    });
    server.add_handler(Box::new(Deferred));

    let mut client = client_for(&net, addr);
    support::drive_handshake(&mut client, &mut server);
    let ids: Vec<_> = [
        client.submit_small(0x03, 0, 0, b"1", 60_000, 0, false).unwrap(),
        client.submit_small(0x03, 0, 0, b"2", 60_000, 0, false).unwrap(),
        client.submit_small(0x03, 0, 0, b"3", 60_000, 0, false).unwrap(),
    ]
    .into_iter()
    .collect();
    let _ = client.poll(0); // flush the submits (poll boundary)
    let _ = server.poll(0);
    assert_eq!(server.pending_count(), 2, "the third pending is refused");

    // The refusal surfaces for the third id with the layer's code.
    loop {
        let refused_err = client.poll(0).into_iter().find_map(|e| match e {
            Event::Completed {
                request_id,
                reply: Reply::Err { code, .. },
            } if request_id == ids[2] => Some(code),
            _ => None,
        });
        if let Some(code) = refused_err {
            assert_eq!(code, CODE_RESOURCE_EXHAUSTED);
            break;
        }
        std::thread::yield_now();
    }
}

/// The dedup window (derived from `max_outstanding_smalls`,
/// sequential-ids.md): once the base passes a seq by more than the
/// window, its reply is pruned and a replay of the expired id is
/// refused with CODE_ID_EXPIRED -- the handler never re-runs.
#[test]
fn window_prune_expires_the_oldest_id_and_a_replay_is_refused() {
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    server.set_limits(Limits {
        max_outstanding_smalls: 2,
        ..Limits::default()
    });
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = runs.clone();
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "counted",
        move |req: &Request<'_>| {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Reply::ok(req.payload.to_vec())
        }
    )));

    // Seqs 0, 1, 2 in order; with window 2 the third advance prunes
    // seq 0's reply (base 3 keeps [1, 3) plus the new head).
    let mut client = client_for(&net, addr);
    support::drive_handshake(&mut client, &mut server);
    let first = client.submit_small(0x01, 0, 0, b"fixed", 60_000, 0, false).unwrap();
    let _ = client.poll(0); // flush the submit (poll boundary)
    let _ = server.poll(0);
    assert_eq!(runs.load(std::sync::atomic::Ordering::Relaxed), 1);

    let _other = client.submit_small(0x01, 0, 0, b"other", 60_000, 0, false).unwrap();
    let _ = client.poll(0);
    let _ = server.poll(0);
    assert_eq!(runs.load(std::sync::atomic::Ordering::Relaxed), 2);

    let _third = client.submit_small(0x01, 0, 0, b"third", 60_000, 0, false).unwrap();
    let _ = client.poll(0);
    let _ = server.poll(0);
    assert_eq!(runs.load(std::sync::atomic::Ordering::Relaxed), 3);

    // Replay seq 0 byte for byte, from the client's own socket (the
    // same peer): the id expired out of the window, so the server
    // refuses it explicitly instead of re-running the handler.
    let replay = shinkansen::rpc::RequestHeader::new(
        0x01,
        0,
        0,
        first,
        60_000,
        5,
        [0u8; 16],
    );
    let mut message = Vec::new();
    replay.encode(&mut message);
    message.extend_from_slice(b"fixed");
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
        packet_number: 7,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
    client.bearer_ref_mut().send(&datagram, &addr).unwrap();
    let _ = server.poll(0);
    assert_eq!(
        runs.load(std::sync::atomic::Ordering::Relaxed),
        3,
        "the expired id's replay is refused, never re-run"
    );
}

/// The outbox idle expiry is the `OUTBOX_IDLE_MS` constant (60 s): a
/// no-deadline stream lives through polls below it and expires past
/// it. The client is a raw bearer that sends the request and never
/// ACKs.
#[test]
fn outbox_idle_expiry_uses_the_constant() {
    use shinkansen::config::OUTBOX_IDLE_MS;
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(8, 4096));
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

    // Raw request: streaming op 0x10, payload "4", the first
    // sequential id (session 1, seq 0), no deadline (0).
    let mut raw = SimBearer::new(&net, next_id());
    let hdr = shinkansen::rpc::RequestHeader::new(
        0x10,
        0,
        0,
        0x1_0000_0000,
        0,
        1,
        [0u8; 16],
    );
    let mut message = Vec::new();
    hdr.encode(&mut message);
    message.push(b'4');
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
    raw.send(&datagram, &addr).unwrap();
    // The client grants the stream's units (protocol.md, section 8.3): the
    // server sends nothing without a grant.
    send_grant_from(&mut raw, &addr, 0x1_0000_0000, 1, 16);

    let _ = server.poll(0);
    assert_eq!(server.bulk_frames_outstanding(), 4);
    // Below the constant: still held (walking the clock in 10 s steps).
    let mut t = 10_000u64;
    while t <= OUTBOX_IDLE_MS {
        let _ = server.poll(t);
        assert_eq!(server.bulk_frames_outstanding(), 4, "{t} ms < OUTBOX_IDLE_MS");
        t += 10_000;
    }
    // Past the constant: released.
    let _ = server.poll(OUTBOX_IDLE_MS + 1);
    assert_eq!(server.bulk_frames_outstanding(), 0, "OUTBOX_IDLE_MS expired the outbox");
}

/// `set_limits` panics on a configuration `validate` refuses: fail
/// closed at startup.
#[test]
#[should_panic(expected = "invalid Limits")]
fn set_limits_panics_on_an_invalid_configuration() {
    let net = SimNet::shared();
    let (mut server, _addr) = echo_server(&net, 8);
    server.set_limits(Limits {
        peer_ceiling_den: 0,
        ..Limits::default()
    });
}

/// The typed client surfaces RESOURCE_EXHAUSTED as ClientError::Server
/// with the layer's code.
#[test]
fn typed_client_sees_resource_exhausted() {
    use shinkansen::rpc::dispatch::CODE_RESOURCE_EXHAUSTED;

    struct Deferred;
    impl shinkansen::rpc::dispatch::RpcHandler for Deferred {
        fn name(&self) -> &'static str {
            "deferred"
        }
        fn tag(&self) -> u8 {
            0x03
        }
        fn handle(&mut self, _req: &Request<'_>) -> shinkansen::rpc::dispatch::HandlerOutcome {
            shinkansen::rpc::dispatch::HandlerOutcome::Pending
        }
    }

    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    server.set_limits(Limits {
        peer_max_pending: 1,
        ..Limits::default()
    });
    server.add_handler(Box::new(Deferred));

    let mut client_session = client_for(&net, addr);
    support::drive_handshake(&mut client_session, &mut server);
    let _ = client_session.submit_small(0x03, 0, 0, b"1", 60_000, 0, false).unwrap();
    let refused = client_session
        .submit_small(0x03, 0, 0, b"2", 60_000, 0, false).unwrap();
    let _ = client_session.poll(0); // flush the submits (poll boundary)
    let _ = server.poll(0);

    loop {
        let hit = client_session.poll(0).into_iter().any(|e| match e {
            Event::Completed {
                request_id,
                reply: Reply::Err { code, .. },
            } => request_id == refused && code == CODE_RESOURCE_EXHAUSTED,
            _ => false,
        });
        if hit {
            break;
        }
        std::thread::yield_now();
    }
}

// ---- byte budget (design.md, N16 and config.md; model: bytes_within_budget,
// bytes_match_frames) ------------------------------------------------------

// bulk_outstanding_is_bounded_by_the_byte_window (tests/grants.rs) now
// pins the bulk byte window; this file's bulk-flow byte test was
// removed with the shared window's bulk charge.

/// A datagram that alone exceeds the byte window can never be sent:
/// `OverBudget`, distinct from the transient `NoCredit`, and nothing
/// is charged.
#[test]
fn a_datagram_larger_than_the_byte_window_is_over_budget() {
    let net = SimNet::shared();
    let addr = SERVER_ID;
    let mut server = Session::server(SimBearer::new(&net, SERVER_ID), Budget::new(64, 4096));
    let mut client = Session::client(
        SimBearer::new(&net, next_id()),
        Budget::new(8, 4096).with_max_bytes(1000),
        addr,
    );
    // Established first: pre-HELLO submits refuse Handshake
    // before the budget check this test pins.
    support::drive_handshake(&mut client, &mut server);
    let err = client
        .submit_small(0x01, 0, 0, &vec![0u8; 2000], 60_000, 0, false)
        .unwrap_err();
    assert_eq!(err, SubmitError::OverBudget);
    assert_eq!(client.flow_outstanding(), 0);
    assert_eq!(client.flow_bytes_outstanding(), 0);
    // One that fits is accepted and charged its real size.
    client.submit_small(0x01, 0, 0, b"x", 60_000, 0, false).unwrap();
    use shinkansen::rpc::header::HEADER_LEN;
    assert_eq!(client.flow_bytes_outstanding(), HEADER_LEN + 17 + 64 + 1);
}

/// The idle clock measures time since the last actual send or ACK, not
/// since the last poll. A server that polls steadily must still expire
/// a dead client's no-deadline outbox (a poll walk is not activity;
/// stamping it kept such outboxes alive forever).
#[test]
fn idle_expiry_counts_from_the_last_send_not_the_last_poll() {
    use shinkansen::config::OUTBOX_IDLE_MS;
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(8, 4096));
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
    let mut raw = SimBearer::new(&net, next_id());
    send_streaming_request_on(&mut raw, &addr, 0x1_0000_0000, 1, 1, 0x10);
    send_grant_from(&mut raw, &addr, 0x1_0000_0000, 1, 16);
    let _ = server.poll(0);
    assert_eq!(server.bulk_frames_outstanding(), 1);
    // Steady polling every 10 s: inside the idle window the outbox
    // stays; the polls themselves must not push the deadline.
    let mut t = 10_000u64;
    while t <= OUTBOX_IDLE_MS {
        let _ = server.poll(t);
        assert_eq!(server.bulk_frames_outstanding(), 1, "at {t} ms: inside the idle window");
        t += 10_000;
    }
    // OUTBOX_IDLE_MS after the send at t=0, although polled at
    // 10 000..60 000.
    let _ = server.poll(OUTBOX_IDLE_MS + 1);
    assert_eq!(
        server.bulk_frames_outstanding(),
        0,
        "expires OUTBOX_IDLE_MS after the last send under steady polling"
    );
}

// ---- fair pump (design.md, N18) -----------------------------------------

/// A bearer that records the request id of every datagram it sends, so
/// a test can assert the ORDER the server put messages on the wire.
struct RecordingTransport {
    inner: SimBearer,
    sent_ids: std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
}

impl Bearer for RecordingTransport {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        // datagram: header, 17-byte frame header, then the reply
        // header whose request id sits at 3..11 (session 4 + seq 4).
        const OFF: usize = shinkansen::rpc::header::HEADER_LEN + 17 + 3;
        if bytes.len() >= OFF + 8 {
            let b = &bytes[OFF..OFF + 8];
            self.sent_ids.lock().unwrap().push(u64::from_le_bytes(b.try_into().unwrap()));
        }
        self.inner.send(bytes, peer)
    }

    fn poll_recv(
        &mut self,
        buf: &mut [u8],
    ) -> std::io::Result<Option<(usize, u32)>> {
        self.inner.poll_recv(buf)
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }
}

/// Two streams of three messages each: the pump gives every outbox one
/// turn per pass, so the wire order interleaves (a1, b1, a2, b2, a3,
/// b3 or the mirror) instead of the first stream draining all of its
/// messages before the second sends its second. Three messages, not
/// two: each stream's FIRST message leaves while its request is
/// handled, before the pump runs, so a two-message stream cannot tell
/// a draining pump from a fair one.
#[test]
fn pump_interleaves_streams_fairly() {
    let net = SimNet::shared();
    let inner = SimBearer::new(&net, SERVER_ID);
    let addr = inner.peer_id();
    let sent_ids = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut server = Session::server(
        RecordingTransport {
            inner,
            sent_ids: sent_ids.clone(),
        },
        Budget::new(16, 4096),
    );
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
    let mut a = SimBearer::new(&net, next_id());
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, 3, 1, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    let mut b = SimBearer::new(&net, next_id());
    // Peer b runs its own session (2): the wire ids must differ or
    // the alternation assertion below cannot tell streams apart.
    send_streaming_request_on(&mut b, &addr, 0x2_0000_0000, 3, 2, 0x10);
    send_grant_from(&mut b, &addr, 0x2_0000_0000, 1, 16);
    let _ = server.poll(0);

    let ids = sent_ids.lock().unwrap().clone();
    assert_eq!(ids.len(), 6, "six stream datagrams left");
    // Every pair of neighbours belongs to different streams: strict
    // alternation over the whole wire order.
    for w in ids.windows(2) {
        assert_ne!(
            w[0], w[1],
            "consecutive datagrams from the same stream: the pump drained instead of interleaving ({ids:x?})"
        );
    }
    assert_eq!(ids[0], ids[2], "stream A's messages come in order");
    assert_eq!(ids[2], ids[4]);
    assert_eq!(ids[1], ids[3]);
    assert_eq!(ids[3], ids[5]);
}

// ---- admission (design.md, N17; model: refuse_request,
// refused_not_answered) -----------------------------------------------------

/// A raw small request on `op`, with the given payload.
fn send_small_request_on(
    raw: &mut SimBearer,
    addr: &u32,
    op: u8,
    request_id: u64,
    payload: &[u8],
    packet_number: u64,
) {
    let hdr = shinkansen::rpc::RequestHeader::new(
        op,
        0,
        0,
        request_id,
        60_000,
        payload.len() as u32,
        [0u8; 16],
    );
    let mut message = Vec::new();
    hdr.encode(&mut message);
    message.extend_from_slice(payload);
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
        packet_number,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
    raw.send(&datagram, addr).unwrap();
}

/// Decode every small reply waiting on `raw` into (request id, code).
fn reply_codes(raw: &mut SimBearer) -> Vec<(u64, u16)> {
    let mut out = Vec::new();
    let mut buf = [0u8; 65536];
    while let Some((len, _)) = raw.poll_recv(&mut buf).unwrap() {
        let (header, body) = shinkansen::rpc::wire::decode_datagram(&buf[..len]).expect("reply decodes");
        // N24: the interleaved LIMIT frame (the receiver's advertised
        // outstanding limit changed) is not a reply; skip it.
        if header.type_ != shinkansen::rpc::FRAME_TYPE_DATA {
            continue;
        }
        let (_, message) = shinkansen::rpc::codec::decode_body(shinkansen::rpc::FRAME_TYPE_DATA, body)
            .expect("reply frame decodes");
        let code = u16::from_le_bytes([message[1], message[2]]);
        let b = &message[3..11];
        out.push((u64::from_le_bytes(b.try_into().unwrap()), code));
    }
    out.sort();
    out
}

fn counting_echo_server(
    net: &SharedNet,
    window: usize,
    limits: Limits,
) -> (
    Session<SimBearer>,
    u32,
    std::sync::Arc<std::sync::atomic::AtomicU32>,
) {
    let bearer = SimBearer::new(net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(window, 4096));
    server.set_limits(limits);
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = runs.clone();
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "counted-echo",
        move |req: &Request<'_>| {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Reply::ok(req.payload.to_vec())
        }
    )));
    (server, addr, runs)
}

/// Receiver-driven admission: no static rate bucket. A burst past
/// the old bucket burst is served in full (the dedup window and
/// the client's advertised cap bound it), the advertised cap
/// bursts to the ceiling while the window pool is idle
/// (dynamic threshold, design.md N24), and a replay of an answered
/// request is served from the dedup table without re-running the
/// handler.
#[test]
fn dynamic_threshold_burst_then_replay_served_from_table() {
    use std::sync::atomic::Ordering::Relaxed;
    let net = SimNet::shared();
    let (mut server, addr, runs) = counting_echo_server(
        &net,
        64,
        Limits {
            max_outstanding_smalls: 1024,
            ..Limits::default()
        },
    );
    let a_id = next_id();
    let mut a = SimBearer::new(&net, a_id);
    // 64 requests in one poll at t=0: all served.
    for i in 0..64u64 {
        send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0000 + i, b"p", i + 1);
    }
    let _ = server.poll(0);
    assert_eq!(runs.load(Relaxed), 64, "every burst request runs the handler");
    let codes = reply_codes(&mut a);
    assert_eq!(codes.len(), 64, "every request got exactly one reply");
    assert!(
        codes.iter().all(|(_, c)| *c == 0),
        "no refusals under receiver pacing: {codes:?}"
    );

    // Dynamic threshold: the adjust at the burst's first poll saw
    // an idle pool and advertised occupied(0) + free(1024); it
    // stays pinned at the ceiling while this lone peer's
    // occupancy + free always sums to it. The probe's poll
    // re-adjusts to the same value (64 + 960).
    send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0040, b"p", 999);
    let _ = server.poll(1);
    assert_eq!(
        server.advertised_smalls_for(&a_id),
        1024,
        "lone active peer bursts to the ceiling"
    );

    // A replay of an answered request is served from the table and
    // never re-runs the handler.
    send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0000, b"p", 1000);
    let _ = server.poll(1000);
    assert_eq!(runs.load(Relaxed), 65, "replay does not re-run (64 burst + 1 probe)");
    let codes = reply_codes(&mut a);
    assert_eq!(codes, vec![(0x1_0000_0000, 0), (0x1_0000_0040, 0)]);
}

/// Dynamic-threshold fairness (design.md, N24): with the pool
/// contended, each peer's advertised cap is its own occupancy
/// plus the SAME free-pool headroom (occupied + max(allowance,
/// free)) -- the heavy peer keeps no advantage beyond what it
/// already holds, and the light peer is never starved below its
/// occupancy + allowance floor. Replay probes trigger each
/// peer's adjust without changing occupancy.
#[test]
fn advertised_caps_share_free_window_fairly() {
    let net = SimNet::shared();
    let (mut server, addr, runs) = counting_echo_server(
        &net,
        64,
        Limits {
            max_outstanding_smalls: 128,
            ..Limits::default()
        },
    );
    let a_id = next_id();
    let mut a = SimBearer::new(&net, a_id);
    let b_id = next_id();
    let mut b = SimBearer::new(&net, b_id);
    // A fills 48 window slots, B fills 16: pool 64 of 128 used.
    for i in 0..48u64 {
        send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0000 + i, b"p", i + 1);
    }
    for i in 0..16u64 {
        send_small_request_on(&mut b, &addr, 0x01, 0x1_0000_0000 + i, b"p", i + 1);
    }
    let _ = server.poll(0);
    // One adjust runs per poll, for the first datagram's peer:
    // replay probes (seq 0, already recorded) re-adjust without
    // recording anything new.
    send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0000, b"p", 999);
    let _ = server.poll(1);
    send_small_request_on(&mut b, &addr, 0x01, 0x1_0000_0000, b"p", 998);
    let _ = server.poll(2);
    assert_eq!(runs.load(std::sync::atomic::Ordering::Relaxed), 64, "probes were replays");

    let cap_a = server.advertised_smalls_for(&a_id);
    let cap_b = server.advertised_smalls_for(&b_id);
    // free = 128 - 64 = 64 at both adjusts.
    assert_eq!(cap_a, 48 + 64, "A: occupancy 48 + free pool 64");
    assert_eq!(cap_b, 16 + 64, "B: occupancy 16 + free pool 64");
    assert_eq!(cap_a - 48, cap_b - 16, "equal headroom over occupancy");
}

/// Send one raw HELLO from `raw` to the server at `addr`.
fn send_hello_on(raw: &mut SimBearer, addr: &u32, nonce: u64, versions: u16, packet_number: u64) {
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &shinkansen::rpc::Frame::Hello {
            nonce,
            versions,
            features: 0,
            max_message: 1 << 20,
            // The preferred frame size (wire v2): the loopback 63 KiB.
            frame_size: 64512,
            time: 0,
            auth_token: Vec::new(),
        },
        &[],
        &mut body,
    );
    let header = shinkansen::rpc::Header::new(shinkansen::rpc::HeaderSpec {
        ver: shinkansen::rpc::VER,
        type_: shinkansen::rpc::frame::FRAME_TYPE_HELLO,
        flags: 0,
        length: (shinkansen::rpc::header::HEADER_LEN + body.len()) as u32,
        class: 0,
        hlen: 0,
        session_id: 0,
        packet_number,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
    raw.send(&datagram, addr).unwrap();
}

/// Read one HELLO_ACK's assigned session from `raw` (bounded spin:
/// SimNet delivery lands synchronously on the server's poll).
/// Non-ACK control datagrams (LIMIT) are skipped.
fn hello_ack_session(raw: &mut SimBearer) -> Option<u64> {
    let mut buf = [0u8; 65536];
    for _ in 0..64 {
        match raw.poll_recv(&mut buf) {
            Ok(Some((n, _))) => {
                let (h, body) = shinkansen::rpc::wire::decode_datagram(&buf[..n])?;
                if h.type_ != shinkansen::rpc::frame::FRAME_TYPE_HELLO_ACK {
                    continue;
                }
                let (frame, _) = shinkansen::rpc::codec::decode_body(h.type_, body)?;
                return match frame {
                    shinkansen::rpc::Frame::HelloAck { session_id, .. } => Some(session_id),
                    _ => None,
                };
            }
            _ => std::thread::yield_now(),
        }
    }
    None
}

/// HELLO assignment (protocol.md, section 5): two clients against
/// one server session get distinct ids (1, 2, in allocation
/// order), the server records each peer's assignment, and the
/// same seq under different sessions completes independently.
#[test]
fn hello_assigns_distinct_sessions_to_two_clients() {
    let net = SimNet::shared();
    let (mut server, addr, _runs) = counting_echo_server(&net, 64, Limits::default());
    let a_id = next_id();
    let mut a = Session::client(SimBearer::new(&net, a_id), Budget::new(64, 4096), addr);
    let b_id = next_id();
    let mut b = Session::client(SimBearer::new(&net, b_id), Budget::new(64, 4096), addr);
    support::drive_handshake(&mut a, &mut server);
    support::drive_handshake(&mut b, &mut server);
    let s1 = a.session_id();
    let s2 = b.session_id();
    assert_ne!(s1, 0, "first HELLO allocates a non-zero session id");
    assert_ne!(s2, 0, "second HELLO allocates a non-zero session id");
    assert_ne!(s2, s1, "distinct clients get distinct session ids");
    assert_eq!(server.peer_session_id(&a_id), s1);
    assert_eq!(server.peer_session_id(&b_id), s2);

    let ra = a.submit_small(0x01, 0, 0, b"p", 60_000, 0, false).unwrap();
    let rb = b.submit_small(0x01, 0, 0, b"p", 60_000, 0, false).unwrap();
    assert_eq!(ra, (s1 as u64) << 32, "session s1, seq 0");
    assert_eq!(rb, (s2 as u64) << 32, "session s2, seq 0");
    for _ in 0..32 {
        let _ = server.poll(0);
        let _ = a.poll(0);
        let _ = b.poll(0);
    }
    assert_eq!(a.small_in_flight(), 0, "a's request completed under its own session");
    assert_eq!(b.small_in_flight(), 0, "b's request completed under its own session");
}

/// The handshake gate: submits before HELLO_ACK refuse with
/// `SubmitError::Handshake` and mint nothing (the first
/// post-establishment id is still seq 0).
#[test]
fn submits_before_hello_ack_refuse_handshake_and_mint_nothing() {
    let net = SimNet::shared();
    let (mut server, addr, _runs) = counting_echo_server(&net, 64, Limits::default());
    let mut client = client_for(&net, addr);
    assert_eq!(
        client.submit_small(0x01, 0, 0, b"p", 60_000, 0, false),
        Err(SubmitError::Handshake)
    );
    assert_eq!(
        client.submit_stream(0x01, 0, 0, b"p", 60_000, 0),
        Err(SubmitError::Handshake)
    );
    support::drive_handshake(&mut client, &mut server);
    let rid = client.submit_small(0x01, 0, 0, b"p", 60_000, 0, false).unwrap();
    assert_eq!(rid & 0xFFFF_FFFF, 0, "refused submits burn no sequence numbers");
}

/// The (peer, nonce) cache: a retransmitted HELLO (lost ACK)
/// replays the same assignment; a fresh nonce allocates the next
/// id. Allocation is idempotent, never double-spent.
#[test]
fn hello_retransmit_replays_the_same_assignment() {
    let net = SimNet::shared();
    let (mut server, addr, _runs) = counting_echo_server(&net, 64, Limits::default());
    let mut raw = SimBearer::new(&net, next_id());
    // Masks name the version bits offered: our wire version is 2.
    send_hello_on(&mut raw, &addr, 42, 0b100, 1);
    let _ = server.poll(0);
    let s1 = hello_ack_session(&mut raw).expect("first HELLO allocates a session");
    assert_ne!(s1, 0, "assigned session id is non-zero");
    send_hello_on(&mut raw, &addr, 42, 0b100, 2);
    let _ = server.poll(0);
    assert_eq!(hello_ack_session(&mut raw), Some(s1), "retransmit replays the assignment");
    send_hello_on(&mut raw, &addr, 43, 0b100, 3);
    let _ = server.poll(0);
    let s2 = hello_ack_session(&mut raw).expect("a fresh nonce allocates afresh");
    assert!(s2 != 0 && s2 != s1, "a fresh nonce allocates a distinct non-zero session");
}

/// Version mismatch is a hard reject: a HELLO whose mask lacks
/// our wire version gets no ACK, counts malformed, and allocates
/// nothing (the next good HELLO still receives session 1).
#[test]
fn hello_without_our_version_is_hard_rejected() {
    let net = SimNet::shared();
    let (mut server, addr, _runs) = counting_echo_server(&net, 64, Limits::default());
    let mut raw = SimBearer::new(&net, next_id());
    // Only version 0 offered (mask bit 0): not our wire version.
    send_hello_on(&mut raw, &addr, 7, 0b01, 1);
    let _ = server.poll(0);
    assert_eq!(hello_ack_session(&mut raw), None, "no ACK for an unsupported version");
    assert!(server.malformed() >= 1, "the reject counts as malformed");
    send_hello_on(&mut raw, &addr, 7, 0b100, 2);
    let _ = server.poll(0);
    let s1 = hello_ack_session(&mut raw).expect("good HELLO allocates a session");
    assert_ne!(s1, 0, "assigned session id is non-zero");
}

/// Client-side mux (Phase 2): two sub-sessions share ONE bearer
/// socket. HELLOs serialize through the mux gate (b's is held
/// until a's ACK drains, then retried on the +100 ms clock), each
/// sub-session gets its own server-assigned id, and replies demux
/// by header session back to the right sub-session.
#[test]
fn mux_slots_share_one_bearer_with_distinct_sessions() {
    use std::sync::atomic::Ordering::Relaxed;
    let net = SimNet::shared();
    let (mut server, addr, runs) = counting_echo_server(&net, 64, Limits::default());
    let endpoint = next_id();
    let root = MuxBearer::new(SimBearer::new(&net, endpoint));
    let b_slot = root.slot();
    let mut a = Session::client(root, Budget::new(64, 4096), addr);
    let mut b = Session::client(b_slot, Budget::new(64, 4096), addr);

    let mut t = 0u64;
    for _ in 0..100 {
        let _ = a.poll(t);
        let _ = b.poll(t);
        let _ = server.poll(t);
        t += 20;
        if a.established() && b.established() {
            break;
        }
    }
    assert!(a.established() && b.established(), "both sub-sessions establish over one socket");
    let s1 = a.session_id();
    let s2 = b.session_id();
    assert_ne!(s1, 0, "first HELLO through the mux gets a non-zero session id");
    assert_ne!(s2, 0, "second HELLO (after a's ACK) gets a non-zero session id");
    assert_ne!(s2, s1, "mux sub-sessions get distinct session ids");

    let ra = a.submit_small(0x01, 0, 0, b"from-a", 60_000, t, false).unwrap();
    let rb = b.submit_small(0x01, 0, 0, b"from-b", 60_000, t, false).unwrap();
    assert_eq!(ra, (s1 as u64) << 32, "sub-session s1, seq 0");
    assert_eq!(rb, (s2 as u64) << 32, "sub-session s2, seq 0");

    let (mut done_a, mut done_b) = (false, false);
    for _ in 0..32 {
        let _ = server.poll(t);
        for e in a.poll(t) {
            if matches!(e, Event::Completed { .. }) {
                done_a = true;
            }
        }
        for e in b.poll(t) {
            if matches!(e, Event::Completed { .. }) {
                done_b = true;
            }
        }
        t += 20;
    }
    assert!(done_a && done_b, "each sub-session completes its own request");
    assert_eq!(runs.load(Relaxed), 2, "handler ran once per sub-session");
    assert_eq!(a.small_in_flight(), 0);
    assert_eq!(b.small_in_flight(), 0);
}

/// A garbage flood gets the peer blackholed: its good datagrams are
/// dropped at the door, other peers are served, and the blackhole
/// lifts after the penalty. The thresholds are the constants
/// (`PEER_MALFORMED_MIN_PER_S` = 1000 in one window,
/// `PEER_BLACKHOLE_MS` = 1000), so the flood is 999 harmless
/// datagrams and the 1000th tips it.
#[test]
fn malformed_flood_blackholes_the_peer() {
    use shinkansen::config::{PEER_BLACKHOLE_MS, PEER_MALFORMED_MIN_PER_S};
    use std::sync::atomic::Ordering::Relaxed;
    let net = SimNet::shared();
    let (mut server, addr, runs) = counting_echo_server(&net, 64, Limits::default());
    let mut a = SimBearer::new(&net, next_id());
    let a_addr = a.peer_id();
    let mut b = SimBearer::new(&net, next_id());

    // One under the threshold in a single window: the peer is fine.
    // Drained in chunks of 64 so the OS socket buffer (a burst of
    // 1000 datagrams is about 212 KB) does not silently drop the
    // flood before the server polls; the polls share the t=0 window.
    let mut sent = 0u64;
    while sent < PEER_MALFORMED_MIN_PER_S - 1 {
        for _ in 0..64.min(PEER_MALFORMED_MIN_PER_S - 1 - sent) {
            a.send(&[0u8; 40], &addr).unwrap();
            sent += 1;
        }
        let _ = server.poll(0);
    }
    assert_eq!(
        server.received_packets(),
        (PEER_MALFORMED_MIN_PER_S - 1) as usize
    );
    assert!(!server.is_blackholed(&a_addr, 0));
    assert_eq!(server.dropped(), 0);

    // The threshold-th garbage datagram tips it: blackholed for the
    // base penalty.
    a.send(&[0u8; 40], &addr).unwrap();
    let _ = server.poll(0);
    assert!(server.is_blackholed(&a_addr, 0));
    assert!(server.is_blackholed(&a_addr, PEER_BLACKHOLE_MS - 1));

    // A's good request is dropped at the door: no handler run, no
    // reply. B's is served.
    send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0000, b"p", 1);
    send_small_request_on(&mut b, &addr, 0x01, 0x1_0000_0000, b"p", 1);
    let _ = server.poll(10);
    assert_eq!(server.dropped(), 1, "A's datagram was dropped");
    assert_eq!(runs.load(Relaxed), 1, "only B's request ran the handler");
    assert!(reply_codes(&mut a).is_empty(), "A gets no reply while blackholed");
    assert_eq!(reply_codes(&mut b), vec![(0x1_0000_0000, 0)]);

    // After the penalty A is admitted again.
    send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0000, b"p", 2);
    let _ = server.poll(PEER_BLACKHOLE_MS + 1);
    assert!(!server.is_blackholed(&a_addr, PEER_BLACKHOLE_MS + 1));
    assert_eq!(runs.load(Relaxed), 2);
    assert_eq!(reply_codes(&mut a), vec![(0x1_0000_0000, 0)]);
}

/// The peer table is bounded: when it is full of peers that cannot be
/// evicted (blackholed), a new peer's datagrams are dropped, not
/// tracked. An idle peer that holds nothing IS evicted to make room.
#[test]
fn the_peer_table_is_bounded() {
    use shinkansen::config::PEER_MALFORMED_MIN_PER_S;
    use std::sync::atomic::Ordering::Relaxed;
    let limits = Limits {
        max_tracked_peers: 2,
        ..Limits::default()
    };
    let net = SimNet::shared();
    let (mut server, addr, runs) = counting_echo_server(&net, 64, limits.clone());

    // Two peers get themselves blackholed (the garbage threshold in
    // one window): not evictable while the penalty runs. Like the
    // flood test, the 1000 datagrams go out in chunks with polls
    // between so the socket buffer does not drop them (all polls at
    // t=0: one window).
    let mut bad = Vec::new();
    for i in 0..2 {
        let mut p = SimBearer::new(&net, next_id());
        let mut sent = 0u64;
        while sent < PEER_MALFORMED_MIN_PER_S {
            for _ in 0..64.min(PEER_MALFORMED_MIN_PER_S - sent) {
                p.send(&[0u8; 40], &addr).unwrap();
                sent += 1;
            }
            let _ = server.poll(0);
        }
        let _ = i;
        bad.push(p);
    }
    let _ = server.poll(0);
    assert_eq!(server.tracked_peers(), 2);
    assert!(server.is_blackholed(&bad[0].peer_id(), 0));
    assert!(server.is_blackholed(&bad[1].peer_id(), 0));

    // A third, well-behaved peer: no room, nothing to evict: dropped.
    let mut c = SimBearer::new(&net, next_id());
    send_small_request_on(&mut c, &addr, 0x01, 0x1_0000_0000, b"p", 1);
    let _ = server.poll(1);
    assert_eq!(server.tracked_peers(), 2);
    assert_eq!(server.dropped(), 1, "the table is full of peers that hold a blackhole");
    assert_eq!(runs.load(Relaxed), 0);
    let _ = &bad;

    // A fresh server with two idle peers: the third evicts the least
    // recently active one and is served.
    let net = SimNet::shared();
    let (mut server, addr, runs) = counting_echo_server(&net, 64, limits);
    let mut idle = Vec::new();
    for _i in 0..2 {
        let mut p = SimBearer::new(&net, next_id());
        send_small_request_on(&mut p, &addr, 0x01, 0x1_0000_0000, b"p", 1);
        idle.push(p);
    }
    let _ = server.poll(0);
    assert_eq!(server.tracked_peers(), 2);
    // c was bound to the first phase's net; rebind on this server's.
    let mut c = SimBearer::new(&net, next_id());
    send_small_request_on(&mut c, &addr, 0x01, 0x1_0000_0000, b"p", 2);
    let _ = server.poll(1);
    assert_eq!(server.tracked_peers(), 2, "still bounded");
    assert_eq!(server.dropped(), 0, "an idle peer was evicted instead");
    assert_eq!(runs.load(Relaxed), 3);
}

// A bulk retransmit takes no flow credit: the in-place re-stamp
// has no window cost any more; this file's flow-credit version of that
// test was removed. The in-place swap itself stays pinned for small
// requests by the flow unit tests (src/transport/flow.rs).
// The `send_ack_from` helper and `re_acking_an_acked_packet_is_not_activity`
// were deleted with the server's ACK machinery: bulk sends no
// per-frame ACK, and a well-formed ACK arriving on a server is only
// counted in `ignored_acks` (see the underflow test below).

/// The idle rule applies only to outboxes that hold window credits.
/// One queued behind a full window has not sent yet: it must not be
/// expired by idleness, or its messages would never leave once the
/// window frees and its no-deadline client would wait forever.
#[test]
fn a_queued_outbox_is_not_expired_by_idleness() {
    use shinkansen::config::{FRAME_BYTES_BLK, OUTBOX_IDLE_MS};
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(1, 4096));
    // The bulk bound is the class's own byte window now. Its
    // configured floor is FRAME_BYTES_BLK + 72 (one full fragment's
    // wire size), so the fragments here are sized to fill it exactly
    // once: a body of FRAME_BYTES_BLK makes the wire datagram
    // 36 + 17 + 19 + FRAME_BYTES_BLK = FRAME_BYTES_BLK + 72 bytes,
    // so only one fragment is ever in flight.
    let frag = FRAME_BYTES_BLK + 72;
    server.set_limits(shinkansen::config::Limits {
        window_bytes_blk: frag,
        ..shinkansen::config::Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "list",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            (1..=n.min(16))
                .map(|i| {
                    let mut body = format!("chunk-{i}").into_bytes();
                    body.resize(FRAME_BYTES_BLK, b'.');
                    Reply::chunk(body)
                })
                .collect()
        }
    )));

    // A's stream of 2: only the first message fits the one-fragment
    // byte window; A never acks, so the window stays full.
    let mut a = SimBearer::new(&net, next_id());
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, 2, 1, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    let _ = server.poll(0);
    assert_eq!(server.sent_packets(), 1);
    assert_eq!(server.bulk_frames_outstanding(), 1);

    // B's stream of 1 queues behind the full window: nothing sends.
    let mut b = SimBearer::new(&net, next_id());
    send_streaming_request_on(&mut b, &addr, 0x1_0000_0000, 1, 2, 0x10);
    send_grant_from(&mut b, &addr, 0x1_0000_0000, 1, 16);
    let _ = server.poll(0);
    assert_eq!(server.sent_packets(), 1, "B is queued behind the full window");

    // Past the idle constant: A's half-sent outbox expires and
    // releases its frame; B's queued message must then leave, not be
    // expired by idleness -- B never sent, so it holds no frames.
    let _ = server.poll(OUTBOX_IDLE_MS + 1);
    assert_eq!(
        server.sent_packets(),
        2,
        "A's outbox expired and B's queued message left; B was not expired by idleness"
    );
    assert_eq!(server.bulk_frames_outstanding(), 1);
}

/// A stream refusal is not an error: a refused stream arrives on the
/// client as a one-message error stream, which completes normally.
/// No ACK is sent any more: bulk's only acknowledgement is the
/// unit-bitmap REPORT, and the client has nothing to report for a
/// stream it never received data for.
#[test]
fn a_stream_refusal_is_not_an_error() {
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    server.set_limits(Limits {
        peer_max_streams: 1,
        ..Limits::default()
    });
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

    // Two streams from one client: the second is refused with
    // RESOURCE_EXHAUSTED and arrives as a one-message error stream.
    let mut client = client_for(&net, addr);
    support::drive_handshake(&mut client, &mut server);
    client.submit_stream(0x10, 0, 0, b"1", 60_000, 0).unwrap();
    client.submit_stream(0x10, 0, 0, b"1", 60_000, 0).unwrap();

    let mut completed_second = false;
    let mut t = 1000u64;
    for _ in 0..64 {
        let _ = server.poll(t);
        for e in client.poll(t) {
            if let Event::StreamCompleted { .. } = e {
                completed_second = true;
            }
        }
        t += 20;
        if completed_second {
            break;
        }
        std::thread::yield_now();
    }
    assert!(completed_second, "the refused stream completed on the client");
    assert_eq!(server.errors(), 0);
}

/// An ACK that does not decode (`run = 0` in a range pair) is
/// malformed input, never a name: the server counts it in `malformed`,
/// releases nothing, and keeps
/// serving -- one datagram from any peer must not panic the engine.
/// (A well-formed ACK is merely ignored, so malformation is the codec's
/// judgment.)
#[test]
fn an_ill_formed_ack_is_malformed_and_harmless() {
    let net = SimNet::shared();
    let bearer = SimBearer::new(&net, SERVER_ID);
    let addr = SERVER_ID;
    let mut server = Session::server(bearer, Budget::new(8, 4096));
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
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    // A stream in flight: one raw client, never acking, two frames
    // outstanding.
    let mut a = SimBearer::new(&net, next_id());
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, 2, 1, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    let _ = server.poll(0);
    assert_eq!(server.bulk_frames_outstanding(), 2);

    // A second raw peer sends the ill-formed ACK: a range pair with
    // run 0 does not decode (the codec rejects it).
    let mut b = SimBearer::new(&net, next_id());
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &shinkansen::rpc::Frame::Ack {
            credits: 0,
            request_id: 0xDEAD_BEEF,
            largest: 9,
            ranges: vec![(1, 0)],
        },
        &[],
        &mut body,
    );
    let header = shinkansen::rpc::Header::new(shinkansen::rpc::HeaderSpec {
        ver: shinkansen::rpc::VER,
        type_: shinkansen::rpc::FRAME_TYPE_ACK,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: 1,
        packet_number: 1,
    });
    let mut forged = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &body, &mut forged);
    b.send(&forged, &addr).unwrap();

    let malformed_before = server.malformed();
    let _ = server.poll(1);
    assert_eq!(
        server.malformed(),
        malformed_before + 1,
        "the ill-formed ACK is counted as malformed (it feeds the garbage window)"
    );
    assert_eq!(
        server.bulk_frames_outstanding(),
        2,
        "the forged ACK released nothing"
    );
    assert_eq!(server.ignored_acks(), 0, "malformed beats ignored");

    // The server is alive: a fresh small request from A is answered
    // (the earlier stream's two chunks sit in A's queue too; the fresh
    // id's reply is the one that must be there).
    send_small_request_on(&mut a, &addr, 0x01, 0x1_0000_0001, b"p", 1);
    let _ = server.poll(2);
    let codes = reply_codes(&mut a);
    assert!(
        codes.contains(&(0x1_0000_0001, 0)),
        "the server did not die (replies seen: {codes:?})"
    );
}

// Deleted (`re_acking_an_acked_packet_is_not_activity`): it was a test
// of the removed ACK path for bulk; bulk's idle clock now runs
// from sends and retransmits only, pinned by the queued-outbox test.

// ---- a retransmit whose send fails must be retried -------------------------

#[derive(Default)]
struct FlakyState {
    attempts: std::sync::atomic::AtomicU32,
    fail: std::sync::Mutex<std::collections::HashSet<usize>>,
    stream_sends: std::sync::Mutex<Vec<u64>>,
}

struct FlakyTransport {
    inner: SimBearer,
    st: std::sync::Arc<FlakyState>,
}

impl Bearer for FlakyTransport {
    type Peer = u32;
    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        let n = self.st.attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed) as usize;
        if self.st.fail.lock().unwrap().contains(&n) {
            return Err(std::io::Error::other("injected send failure"));
        }
        // N24: skip LIMIT frames (offset 5 is the header type byte) --
        // they are not stream sends and would desync the send-count
        // pins below.
        if bytes.len() > 5 && bytes[5] == shinkansen::rpc::frame::FRAME_TYPE_LIMIT {
            return self.inner.send(bytes, peer);
        }
        const OFF: usize = shinkansen::rpc::header::HEADER_LEN + 17 + 3;
        if bytes.len() >= OFF + 16 {
            let mut b = [0u8; 16];
            b.copy_from_slice(&bytes[OFF..OFF + 16]);
            self.st.stream_sends.lock().unwrap().push(u64::from_le_bytes(b[..8].try_into().unwrap()));
        }
        self.inner.send(bytes, peer)
    }
    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        self.inner.poll_recv(buf)
    }
    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }
    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }
    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }
}

/// The repair leaves even when the kernel queue refuses it. Since the
/// TX outbox batches sends (chunk B2), a refused datagram is
/// indistinguishable from wire loss: the session counts no error, the
/// pooled frame is re-stamped optimistically, and a later REPORT
/// re-attempts the repair from the frame -- a refused retransmit send
/// is retried on a later poll and the repair is never lost.
#[test]
fn a_failed_retransmit_send_is_retried() {
    let net = SimNet::shared();
    let inner = SimBearer::new(&net, SERVER_ID);
    let addr = inner.peer_id();
    let st = std::sync::Arc::new(FlakyState::default());
    let mut server = Session::server(
        FlakyTransport { inner, st: st.clone() },
        Budget::new(2, 1).with_max_bytes(1572 + 82),
    );
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x20,
        "bulk",
        |_req: &Request<'_>| vec![Reply::chunk(vec![1u8; 1500]), Reply::chunk(vec![2u8; 10])]
    )));
    let mut raw = SimBearer::new(&net, next_id());
    send_streaming_request_on(&mut raw, &addr, 0x1_0000_0000, 2, 1, 0x20);
    send_grant_from(&mut raw, &addr, 0x1_0000_0000, 1, 16);
    let _ = server.poll(0);
    assert_eq!(st.stream_sends.lock().unwrap().len(), 2);
    // Report unit 1 with an empty bitmap: its big fragment is the one
    // to repair (the small unit 2 stays untouched).
    send_report_from(&mut raw, &addr, 0x1_0000_0000, 1, 0);
    // The repair is send attempt #3: make it fail once. (Attempt #2
    // is the N24 LIMIT frame the server emits this round; it is not
    // a stream send but it DOES consume an attempt ordinal.)
    st.fail.lock().unwrap().insert(3);
    let _ = server.poll(1);
    // The refusal is wire loss, not a session error (chunk B2): the
    // session stays silent about it and recovery owns the datagram.
    assert_eq!(server.errors(), 0, "a refused send is wire loss, not an error");
    assert_eq!(st.stream_sends.lock().unwrap().len(), 2);
    // No more failures: the queued tail (R1) flushes on this poll,
    // and the REPORT retries the repair on top -- four sends total.
    // The retrying report waits out the repeat-suppression window
    // (REVIEW.md R25): the refused repair was queued optimistically
    // (a refusal is wire loss), so an unchanged report INSIDE the
    // window is a suppressed repeat -- at t=52, one ms past the 50 ms
    // base window, the repair re-ask is honoured at once.
    st.fail.lock().unwrap().clear();
    send_report_from(&mut raw, &addr, 0x1_0000_0000, 1, 0);
    let _ = server.poll(52);
    let sends = st.stream_sends.lock().unwrap().clone();
    assert_eq!(
        sends.len(),
        4,
        "the queued refused tail flushes AND the repair is retried (sends: {sends:x?})"
    );
    assert_eq!(sends[2], 0x1_0000_0000);
    assert_eq!(sends[3], 0x1_0000_0000);
}

// ---- pool watermarks with hysteresis ----------------------------------------

/// A UDP bearer that drops the configured send ordinals (1-based),
/// copied from tests/recovery_exchange.rs. Defined at module level so
/// `watermark_server` can return a session over it.
struct LossyTransport {
    inner: SimBearer,
    drop_sends: Vec<usize>,
    sends: std::sync::Arc<std::sync::atomic::AtomicU32>,
}

impl LossyTransport {
    fn new(
        inner: SimBearer,
        drop_sends: Vec<usize>,
        sends: std::sync::Arc<std::sync::atomic::AtomicU32>,
    ) -> Self {
        Self {
            inner,
            drop_sends,
            sends,
        }
    }
}

impl Bearer for LossyTransport {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        use std::sync::atomic::Ordering;
        let n = self.sends.fetch_add(1, Ordering::SeqCst) + 1;
        if self.drop_sends.contains(&(n as usize)) {
            return Ok(bytes.len());
        }
        self.inner.send(bytes, peer)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        self.inner.poll_recv(buf)
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }
}

/// The watermark test server: pool 1 MiB (so the marks are 734 KiB /
/// 870 KiB / 983 KiB / 512 KiB), floor 8 KiB, bulk window 4 MiB (not
/// the limit here). Retention is charged in REAL bytes (R1 step 4f):
/// each one-fragment message the handler sends retains its real
/// datagram length -- 64 bytes of headers + a full frame body of
/// 64 512, i.e. 64 576 bytes per message.
fn watermark_server(net: &SharedNet) -> (
    Session<LossyTransport>,
    u32,
    std::sync::Arc<std::sync::atomic::AtomicU32>,
) {
    use std::sync::atomic::AtomicU32;
    use std::sync::Arc;

    let inner = SimBearer::new(net, SERVER_ID);
    let addr = inner.peer_id();
    let sends = Arc::new(AtomicU32::new(0));
    let lossy = LossyTransport::new(inner, vec![], Arc::clone(&sends));
    let mut server = Session::server(lossy, Budget::new(64, 4096));
    server.set_limits(Limits {
        pool_bytes: 1 << 20,
        peer_floor_bytes: 8192,
        window_bytes_blk: 4 << 20,
        ..Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "list",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            // Each message one full-frame body (64 512 bytes): one
            // fragment on the wire (datagram 64 + 64 512 = 64 576
            // bytes), charged to the pool at those real bytes -- so
            // 12 pieces hold 774 912 bytes, past the 8 192-byte
            // floor and past the 70 percent pause mark.
            (1..=n.min(64))
                .map(|_| Reply::chunk(vec![b'.'; 64512]))
                .collect()
        }
    )));
    (server, addr, sends)
}

/// Decode every small reply waiting on `raw` into (request id, code).
fn watermark_reply_codes(raw: &mut SimBearer) -> Vec<(u64, u16)> {
    let mut out = Vec::new();
    let mut buf = [0u8; 65536];
    while let Some((len, _)) = raw.poll_recv(&mut buf).unwrap() {
        let (header, body) = shinkansen::rpc::wire::decode_datagram(&buf[..len]).expect("reply decodes");
        // N24: the interleaved LIMIT frame (the receiver's advertised
        // outstanding limit changed) is not a reply; skip it.
        if header.type_ != shinkansen::rpc::FRAME_TYPE_DATA {
            continue;
        }
        let (_, message) = shinkansen::rpc::codec::decode_body(shinkansen::rpc::FRAME_TYPE_DATA, body)
            .expect("reply frame decodes");
        let code = u16::from_le_bytes([message[1], message[2]]);
        let b = &message[3..11];
        out.push((u64::from_le_bytes(b.try_into().unwrap()), code));
    }
    out
}

/// The pause level serves peers under their floor only (design.md, N16): peer A
/// fills the pool past the pause mark with a stream it never credits;
/// A's SECOND stream is refused (A holds well past its 8 KiB floor),
/// while peer B, holding nothing (under its floor), is still served.
#[test]
fn a_paused_pool_serves_only_peers_under_their_floor() {
    let net = SimNet::shared();
    let (mut server, addr, _sends) = watermark_server(&net);

    // Peer A: 12 messages, never released. 12 pieces = 774 912 bytes
    // = 74 percent of the pool: past the pause mark (70 percent).
    let mut a = SimBearer::new(&net, next_id());
    let a_addr = a.peer_id();
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, 12, 1, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    // Two polls: the first pumps the pool full (the watermark runs
    // before the pump), the second sees the fill.
    let _ = server.poll(0);
    let _ = server.poll(0);
    assert_eq!(server.watermark_level(), 1, "774 912 bytes = 74 percent: pause");
    assert!(server.watermark_latched(), "the latch sets with the level");
    // Held bytes: 12 fragment datagrams of 64 + 64 512 bytes (the
    // reply id shrank 16 -> 8 bytes). Well past the 8 192-byte floor.
    assert_eq!(server.peer_bulk_bytes(&a_addr), 12 * 64576);

    // A's second stream: refused at level 1 (A holds past its floor).
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0001, 1, 2, 0x10);
    let _ = server.poll(1);
    assert_eq!(
        server.watermark_refusals(),
        1,
        "the second stream from A is refused at the pause level"
    );
    let codes = watermark_reply_codes(&mut a);
    assert!(
        codes.contains(&(0x1_0000_0001, shinkansen::rpc::dispatch::CODE_OVERLOADED)),
        "the refusal carries OVERLOADED (replies seen: {codes:?})"
    );
    assert!(
        codes.iter().all(|&(id, code)| id == 0x1_0000_0000 || code == shinkansen::rpc::dispatch::CODE_OVERLOADED),
        "only A's stream fragments and the one refusal were sent (replies: {codes:?})"
    );

    // Peer B holds nothing (under its floor): served even at level 1.
    let mut b = SimBearer::new(&net, next_id());
    let b_addr = b.peer_id();
    send_streaming_request_on(&mut b, &addr, 0x1_0000_0000, 1, 1, 0x10);
    send_grant_from(&mut b, &addr, 0x1_0000_0000, 1, 16);
    let _ = server.poll(2);
    let _ = server.poll(2);
    assert_eq!(
        server.watermark_refusals(),
        1,
        "B is under its floor: admitted, not refused"
    );
    assert_eq!(
        server.peer_bulk_bytes(&b_addr),
        64576,
        "B received its fragment"
    );
    assert_eq!(server.watermark_level(), 1, "still 13 pieces = 80 percent");
    assert!(server.watermark_latched());
}

/// The shed level cancels bulk streams with an OVERLOADED final unit
/// (design.md, N16): a real client's 17-message stream funds 16 units (16
/// pieces = 1 033 216 bytes = 98.5 percent of the pool, past the shed
/// mark) and stalls
/// on the 17th; the server ends the stream with the error as the
/// next expected unit (17), frees its frames, and the client
/// completes the stream on that error message.
#[test]
fn a_shedding_pool_cancels_bulk_streams_with_an_error() {
    let net = SimNet::shared();
    let (mut server, addr, _sends) = watermark_server(&net);

    // The client's bearer drops every send after the request (send 1)
    // and the initial grant (send 2): its re-grants and
    // reports never reach the server, so the server's frames stay
    // held and the pool must cross the shed mark.
    let client_inner = SimBearer::new(&net, next_id());
    let client_sends = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let lossy_client_bearer = LossyTransport::new(
        client_inner,
        (4..=1000).collect(), // 1=HELLO, 2=request, 3=GRANT pass; reports drop
        std::sync::Arc::clone(&client_sends),
    );
    let mut client = Session::client(lossy_client_bearer, Budget::new(64, 4096), addr);
    support::drive_handshake(&mut client, &mut server);
    // A 32-unit grant so unit 17 (the shed's error unit, one past the
    // 16 sent units) is inside the client's grant: the default grant
    // is 16 units and a fragment of an ungranted unit is dropped.
    client.set_limits(Limits {
        grant_bytes_max: 32 << 20,
        ..Limits::default()
    });
    let id = client.submit_stream(0x10, 0, 0, b"17", 60_000, 0).unwrap();

    // Drive with plain polls at a frozen clock: the 50 ms repair
    // timer never fires, so the client cannot free the server's
    // frames with reports -- the pool must cross the shed mark.
    let mut err_code = None;
    let mut completed = false;
    for i in 0..256 {
        let _ = server.poll(i);
        for e in client.poll(i) {
            match e {
                Event::StreamChunk {
                    request_id,
                    reply: Reply::Err { code, .. },
                    ..
                } if request_id == id => {
                    err_code = Some(code);
                }
                Event::StreamCompleted { request_id, .. } if request_id == id => {
                    completed = true;
                }
                _ => {}
            }
        }
        if completed {
            break;
        }
    }
    assert_eq!(
        server.shed_streams(),
        1,
        "the shed level ended the outbox once"
    );
    assert_eq!(
        err_code,
        Some(shinkansen::rpc::dispatch::CODE_OVERLOADED),
        "the client saw the OVERLOADED error chunk"
    );
    assert!(completed, "the client completed the stream on the error");
    assert!(
        server.pool_in_use_bytes() < (1 << 20) / 2,
        "the shed freed the pool below the resume mark, got {}",
        server.pool_in_use_bytes()
    );
}

/// Hysteresis (design.md, N16): the level clears only below the resume mark. A
/// climbs to the pause level with a release; the watermark protocol
/// (protocol.md, section 8.8) drives that. A
/// climbs to the pause level with a second stream; releasing part of
/// its stream leaves the level latched at 1 (refusals continue);
/// releasing past the resume mark clears it, and a new stream is
/// admitted.
#[test]
fn the_level_clears_only_below_the_resume_mark() {
    let net = SimNet::shared();
    let (mut server, addr, _sends) = watermark_server(&net);

    let mut a = SimBearer::new(&net, next_id());
    let a_addr = a.peer_id();

    // Stream 1: 9 messages never released. 9 pieces = 581 184 bytes =
    // 55 percent: below pause. (Each message retains its real
    // datagram bytes, 64 576 -- R1 step 4f, not the 64 KiB slot
    // quantum.)
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, 9, 1, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    let _ = server.poll(0);
    let _ = server.poll(0);
    let nine_slots = server.pool_in_use_bytes();
    assert_eq!(nine_slots, 9 * 64576, "nine one-fragment messages, nine datagrams of real bytes");
    assert!(nine_slots * 100 < 70 * (1 << 20), "9 pieces stay below pause");
    assert_eq!(server.watermark_level(), 0);

    // Stream 2: 3 more messages. Total 12 pieces = 774 912 bytes =
    // 74 percent: level 1, and the latch sets.
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0001, 3, 2, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0001, 1, 16);
    let _ = server.poll(1);
    let _ = server.poll(1);
    assert_eq!(
        server.pool_in_use_bytes(),
        12 * 64576,
        "12 pieces outstanding"
    );
    assert_eq!(server.watermark_level(), 1);
    assert!(server.watermark_latched());

    // Release 2 units (pure-release GRANT units 1..=2 of stream 1): their 2
    // pieces go back. 10 pieces = 645 760 bytes = 62 percent:
    // between resume and pause, so the level stays latched at 1 and
    // a third stream from A is refused.
    send_release_from(&mut a, &addr, 0x1_0000_0000, 1, 2);
    let _ = server.poll(2);
    assert_eq!(
        server.pool_in_use_bytes(),
        10 * 64576,
        "two released units freed two pieces"
    );
    assert_eq!(server.watermark_level(), 1, "62 percent: still latched at pause");
    assert!(server.watermark_latched());
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0002, 1, 3, 0x10);
    let _ = server.poll(3);
    let _ = server.poll(3);
    assert_eq!(server.watermark_refusals(), 1, "the latched level refuses A");
    let codes = watermark_reply_codes(&mut a);
    assert!(
        codes.contains(&(0x1_0000_0002, shinkansen::rpc::dispatch::CODE_OVERLOADED)),
        "the refusal carries OVERLOADED (replies seen: {codes:?})"
    );

    // Release 3 units (pure-release GRANT units 1..=3 of stream 2): 7 pieces
    // = 452 032 bytes = 43 percent: below the resume mark (50), so
    // the level clears and a fourth stream is admitted.
    send_release_from(&mut a, &addr, 0x1_0000_0001, 1, 3);
    let _ = server.poll(4);
    assert_eq!(
        server.pool_in_use_bytes(),
        7 * 64576,
        "the three released units freed three pieces"
    );
    assert_eq!(server.watermark_level(), 0, "42 percent: below resume, cleared");
    assert!(!server.watermark_latched());
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0003, 1, 4, 0x10);
    send_grant_from(&mut a, &addr, 0x1_0000_0003, 1, 16);
    let _ = server.poll(5);
    let _ = server.poll(5);
    assert_eq!(
        server.watermark_refusals(),
        1,
        "the fourth stream is admitted, not refused"
    );
    assert_eq!(
        server.peer_bulk_bytes(&a_addr),
        8 * 64576,
        "A's new stream sent its fragment"
    );
}
