//! The explicit stream grant (protocol.md, section 8.3): the client grants
//! the stream's units with a GRANT frame when it submits, the server
//! sends only granted units (it waits for the grant if the request
//! arrived first), and the client drops a fragment of an ungranted
//! unit. Once half the outstanding grant is delivered the client
//! re-grants (each carrying the delivered frontier), so a stream is
//! unbounded in length and the client's
//! memory per stream is bounded by the grant.

mod support;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::Session;
use shinkansen::config::{FRAME_BYTES_BLK, GRANT_MIN_UNITS, Limits, UNIT_BYTES};
use shinkansen::rpc::codec::encode_frame;
use shinkansen::rpc::dispatch::{Event, Reply, Request, STATUS_OK};
use shinkansen::rpc::header::CLASS_BLK;
use shinkansen::rpc::{Frame, Header, HeaderSpec, VER};
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::Mutex;

/// A streaming server whose single op replies with `n` small
/// messages, `n` named by the request payload. Budget 2 x 65536 as
/// tests/units.rs. Bulk takes no flow credit: the
/// grant in flight bounds what the server sends.
fn count_server() -> (
    Session<BatchIoUring>,
    SocketAddr,
    std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>>,
) {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    (server, addr, slot)
}

/// A client bound to an ephemeral port; its address is taken before
/// the session is built. Fills the server's peer slot with its own
/// address (the one-peer reply target).
fn client_for(
    addr: SocketAddr,
    grant_bytes_max: usize,
    server_slot: &std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>>,
) -> (Session<BatchIoUring>, SocketAddr) {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let client_addr = bearer.local_addr();
    *server_slot.lock().unwrap() = Some(client_addr);
    let mut client = Session::client(bearer, Budget::new(64, 65536), addr);
    client.set_limits(Limits {
        grant_bytes_max,
        ..Limits::default()
    });
    (client, client_addr)
}

/// A raw streaming request for `n` messages, from `raw` to `addr`
/// (no client session: the test drives only the server), modeled on
/// tests/multi_frame.rs's builders.
fn send_streaming_request_on(
    raw: &mut BatchIoUring,
    addr: &SocketAddr,
    request_id: u64,
    payload: &[u8],
    packet_number: u64,
) {
    let hdr = shinkansen::rpc::RequestHeader::new(
        0x10,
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
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x03,
        },
        &message,
        &mut body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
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
/// n_units` of `request_id`, from `raw` to `addr`.
fn send_grant_from(
    raw: &mut BatchIoUring,
    addr: &SocketAddr,
    request_id: u64,
    first_unit: u32,
    n_units: u16,
) {
    let mut body = Vec::new();
    encode_frame(
        &Frame::Grant {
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
    let header = Header::new(HeaderSpec {
        ver: VER,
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

/// A pure-release GRANT reporting units `first_unit .. first_unit +
/// n_units` of `request_id` delivered, from `raw` to `addr` (the
/// frontier the deleted CREDIT frame used to carry).
fn send_release_from(
    raw: &mut BatchIoUring,
    addr: &SocketAddr,
    request_id: u64,
    first_unit: u32,
    n_units: u16,
) {
    let released_to = first_unit.saturating_add(n_units as u32).saturating_sub(1);
    let mut body = Vec::new();
    encode_frame(
        &Frame::Grant {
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
    let header = Header::new(HeaderSpec {
        ver: VER,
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

/// One reply fragment: the 19-byte reply header + `body`, at
/// `offset` in the unit's body, sent to the client from the raw
/// "server" socket (as in tests/multi_frame.rs).
#[allow(clippy::too_many_arguments)]
fn reply_fragment(
    raw: &mut BatchIoUring,
    client_addr: &SocketAddr,
    packet_number: u64,
    request_id: u64,
    unit: u32,
    offset: u32,
    flags: u8,
    body: &[u8],
) {
    let mut message = Vec::new();
    message.push(STATUS_OK);
    message.extend_from_slice(&0u16.to_le_bytes());
    message.extend_from_slice(&request_id.to_le_bytes());
    message.extend_from_slice(body);
    let mut frame_body = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: unit,
            offset,
            size: message.len() as u32,
            flags,
        },
        &message,
        &mut frame_body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: shinkansen::rpc::FRAME_TYPE_DATA,
        flags: 0,
        length: 0,
        class: CLASS_BLK,
        hlen: 0,
        session_id: 1,
        packet_number,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &frame_body, &mut datagram);
    raw.send(&datagram, client_addr).unwrap();
}

/// The server still stops at the grant frontier mid-flight: a
/// 6-message handler on a 4-unit grant sends 4 datagrams, and by the
/// time the 4th chunk is delivered the client has re-granted (6
/// units granted, 4 delivered) for units 5 and 6; nothing is
/// malformed.
#[test]
fn a_stream_is_bounded_by_the_initial_grant() {
    let (mut server, addr, server_slot) = count_server();
    let (mut client, client_addr) = client_for(addr, 4 << 20, &server_slot);
    support::drive_handshake(&mut client, &mut server); // 4 units
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"6", 60_000, 0).unwrap();

    let mut chunks: Vec<u32> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    for _ in 0..64 {
        // Half-rounds: with bulk unbound by the shared flow the
        // whole grant goes out in one server pass, so the re-grant
        // that follows delivery must not be picked up inside the same
        // check. The server sends only the 4 granted units here; 5
        // and 6 wait for the re-grant datagram.
        server.poll(0);
        events.extend(client.poll(0));
        for e in events.drain(..) {
            match e {
                Event::StreamChunk { request_id, message_seq, .. } if request_id == id => {
                    chunks.push(message_seq);
                }
                _ => {}
            }
        }
        if chunks.len() >= 4 {
            break;
        }
        server.poll(0);
        events.extend(client.poll(0));
        for e in events.drain(..) {
            match e {
                Event::StreamChunk { request_id, message_seq, .. } if request_id == id => {
                    chunks.push(message_seq);
                }
                _ => {}
            }
        }
        if chunks.len() >= 4 {
            break;
        }
    }
    assert_eq!(chunks, vec![1, 2, 3, 4], "four chunks in order");
    // Let the server see the re-grant datagram before reading its
    // outbox frontier.
    server.poll(0);
    assert_eq!(
        client.stream_grant(id),
        Some((6, 4)),
        "re-granted to 6 after half of the 4-unit grant delivered"
    );
    assert_eq!(
        server.outbox_grant(&client_addr, id),
        Some((6, 6)),
        "the re-grant unblocked units 5 and 6"
    );
    assert_eq!(client.malformed(), 0);
}

/// The server waits for the grant: a raw client sends ONLY a request
/// and the server sends 0; after a GRANT (3 units) the server sends
/// and the outbox's grant frontier is 3.
#[test]
fn the_server_waits_for_the_grant() {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(raw.local_addr());
    let raw_addr = raw.local_addr();

    send_streaming_request_on(&mut raw, &addr, 0x1_0000_0000, b"6", 1);
    let before = server.sent_packets();
    let _ = server.poll(0);
    assert_eq!(
        server.sent_packets() - before,
        0,
        "nothing is sent without a grant"
    );
    assert_eq!(
        server.outbox_grant(&raw_addr, 0x1_0000_0000),
        Some((0, 0)),
        "the outbox exists, granted nothing, sent nothing"
    );

    send_grant_from(&mut raw, &addr, 0x1_0000_0000, 1, 3);
    let _ = server.poll(0);
    assert!(
        server.sent_packets() - before > 0,
        "the grant unblocks the pump"
    );
    let (granted, sent_high) = server.outbox_grant(&raw_addr, 0x1_0000_0000).unwrap();
    assert_eq!(granted, 3);
    assert!(sent_high >= 1, "units went out after the grant");
}

/// A pure-release GRANT advances the released frontier: a raw client
/// sends a request and a grant (3 units); the server pumps once; the
/// client then releases units 1..=2 and the outbox's released
/// frontier is 2.
#[test]
fn a_pure_release_updates_the_released_frontier() {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(raw.local_addr());
    let raw_addr = raw.local_addr();

    send_streaming_request_on(&mut raw, &addr, 0x1_0000_0000, b"6", 1);
    let _ = server.poll(0);
    assert!(
        server.sent_packets() == 0,
        "nothing is sent without a grant"
    );

    send_grant_from(&mut raw, &addr, 0x1_0000_0000, 1, 3);
    let _ = server.poll(0);
    assert!(
        server.sent_packets() > 0,
        "the grant unblocks the pump"
    );
    assert_eq!(
        server.outbox_released(&raw_addr, 0x1_0000_0000),
        Some(0),
        "nothing is released before a release"
    );

    send_release_from(&mut raw, &addr, 0x1_0000_0000, 1, 2);
    let _ = server.poll(0);
    assert_eq!(
        server.outbox_released(&raw_addr, 0x1_0000_0000),
        Some(2),
        "units 1 and 2 are released"
    );
    assert_eq!(server.grants_received(), 2, "the window grant plus the pure release");
}

/// A lost first GRANT must not wedge the stream: the client's
/// repair timer re-sends the cumulative grant while the head unit
/// is unheard from the start, and the stream then completes.
#[test]
fn a_lost_first_grant_recovers_via_repair_regrant() {
    struct DropFirstGrant<B> {
        inner: B,
        dropped: bool,
    }
    impl<B: shinkansen::bearer::Bearer> shinkansen::bearer::Bearer
        for DropFirstGrant<B>
    {
        type Peer = B::Peer;

        fn send(
            &mut self,
            bytes: &[u8],
            peer: &Self::Peer,
        ) -> std::io::Result<usize> {
            if !self.dropped {
                if let Some((hdr, _)) =
                    shinkansen::rpc::wire::decode_datagram(bytes)
                {
                    if hdr.type_ == shinkansen::rpc::frame::FRAME_TYPE_GRANT {
                        self.dropped = true;
                        return Ok(bytes.len());
                    }
                }
            }
            self.inner.send(bytes, peer)
        }

        fn poll_recv(
            &mut self,
            buf: &mut [u8],
        ) -> std::io::Result<Option<(usize, Self::Peer)>> {
            self.inner.poll_recv(buf)
        }

        fn capabilities(&self) -> shinkansen::bearer::Capabilities {
            // Honest parity: no gather path, no owned receives are
            // forwarded here -- only `max_packet` passes through.
            shinkansen::bearer::Capabilities {
                max_packet: self.inner.capabilities().max_packet,
                ..shinkansen::bearer::Capabilities::default()
            }
        }

        fn sent_packets(&self) -> usize {
            self.inner.sent_packets()
        }

        fn received_packets(&self) -> usize {
            self.inner.received_packets()
        }
    }

    let (mut server, addr, server_slot) = count_server();
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let client_addr = bearer.local_addr();
    *server_slot.lock().unwrap() = Some(client_addr);
    let wrapped = DropFirstGrant {
        inner: bearer,
        dropped: false,
    };
    let mut client = Session::client(wrapped, Budget::new(64, 65536), addr);
    client.set_limits(Limits {
        grant_bytes_max: 4 << 20,
        ..Limits::default()
    });
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"3", 60_000, 1000).unwrap();

    let mut chunks: Vec<u32> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut t = 1000u64;
    for _ in 0..2000 {
        events.extend(client.poll(t));
        server.poll(t);
        events.extend(client.poll(t));
        server.poll(t);
        t += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk {
                    request_id,
                    message_seq,
                    ..
                } if request_id == id => chunks.push(message_seq),
                Event::StreamCompleted { delivered, .. } => {
                    completed.push(delivered)
                }
                _ => {}
            }
        }
        if !completed.is_empty() {
            break;
        }
    }
    assert_eq!(chunks, vec![1, 2, 3], "stream completes after repair re-grant");
    assert_eq!(completed, vec![3]);
}

/// A pure-release GRANT for a stream with no outbox is dropped, never
/// remembered as an early grant: storing it leaked one early-table
/// slot per completed stream until the 1024-entry table filled and
/// dropped real early grants, wedging later streams at grant 0
/// (found by the segment bench at ~4k chunks). 1500 releases for
/// distinct unknown ids must leave a following stream's grant intact.
#[test]
fn pure_releases_for_unknown_streams_do_not_poison_early_grants() {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(raw.local_addr());
    let raw_addr = raw.local_addr();

    for i in 0..1500u64 {
        send_release_from(&mut raw, &addr, 0x2_0000_0000 + i, 1, 1);
        if i % 50 == 49 {
            let _ = server.poll(0);
        }
    }
    let _ = server.poll(0);

    // The legit stream: grant FIRST, so it must pass through the
    // early-grant table (a full table would drop it).
    send_grant_from(&mut raw, &addr, 0x1_0000_0000, 1, 3);
    send_streaming_request_on(&mut raw, &addr, 0x1_0000_0000, b"3", 1);
    let _ = server.poll(0);
    let _ = server.poll(0);
    let (granted, sent_high) = server.outbox_grant(&raw_addr, 0x1_0000_0000).unwrap();
    assert_eq!(granted, 3, "the real grant landed");
    assert!(sent_high >= 1, "the pump sent after the grant");
}

/// The client drops a fragment of an ungranted unit: on a 4-unit
/// grant, a hand-sent fragment of unit 4 yields a chunk and unit 5 is
/// dropped (malformed +1, no chunk).
#[test]
fn an_ungranted_unit_is_dropped_by_the_client() {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let client_addr = bearer.local_addr();
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let mut client = Session::client(bearer, Budget::new(64, 4096), raw.local_addr());
    client.set_limits(Limits {
        grant_bytes_max: 4 << 20,
        ..Limits::default()
    });
    // Handshake by hand against the raw peer: HELLO out, HELLO_ACK
    // (session 1) back, so the submit mints under the session the
    // crafted fragments carry.
    let _ = client.poll(0);
    {
        let mut buf = [0u8; 65536];
        loop {
            if let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
                let (h, _) = shinkansen::rpc::wire::decode_datagram(&buf[..n]).unwrap();
                assert_eq!(h.type_, shinkansen::rpc::frame::FRAME_TYPE_HELLO);
                break;
            }
            std::thread::yield_now();
        }
        let mut frame_body = Vec::new();
        shinkansen::rpc::codec::encode_frame(
            &shinkansen::rpc::Frame::HelloAck {
                session_id: 1,
                version: shinkansen::rpc::header::VER,
                features: 0,
                initial_packet_number: 1,
                time: 0,
                reset_token: 0,
                frame_size: 64512,
            },
            &[],
            &mut frame_body,
        );
        let header = shinkansen::rpc::Header::new(shinkansen::rpc::HeaderSpec {
            ver: shinkansen::rpc::VER,
            type_: shinkansen::rpc::frame::FRAME_TYPE_HELLO_ACK,
            flags: 0,
            length: 0,
            class: 0,
            hlen: 0,
            session_id: 1,
            packet_number: 900,
        });
        let mut datagram = Vec::new();
        shinkansen::rpc::wire::encode_datagram(&header, &frame_body, &mut datagram);
        raw.send(&datagram, &client_addr).unwrap();
    }
    let _ = client.poll(0);
    assert!(client.established(), "hand-built HELLO_ACK establishes the client");
    let request_id = client.submit_stream(0x10, 0, 0, b"2", 60_000, 0).unwrap();
    let _ = client.poll(0); // flush the submit (poll boundary)

    // Units 1..=3 first, so unit 4 sits at the reassembler's head
    // (only the head delivers). Each is one self-contained fragment.
    let mut packet = 1;
    for unit in 1..=3u32 {
        reply_fragment(
            &mut raw,
            &client_addr,
            packet,
            request_id,
            unit,
            0,
            0x01 | 0x04,
            b"filler",
        );
        packet += 1;
    }
    // Unit 4, single fragment, self-contained (FIRST | UNIT_END).
    reply_fragment(
        &mut raw,
        &client_addr,
        packet,
        request_id,
        4,
        0,
        0x01 | 0x04,
        b"granted",
    );
    let mut chunks = Vec::new();
    for _ in 0..64 {
        for e in client.poll(0) {
            if let Event::StreamChunk { message_seq, .. } = e {
                chunks.push(message_seq);
            }
        }
        if chunks.len() >= 4 {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(chunks, vec![1, 2, 3, 4], "the granted units deliver in order");
    let malformed_before = client.malformed();

    // Unit 7 is past the granted frontier: delivering units 1..=3
    // re-granted the stream to 6 units (protocol.md, section 8.3), so 7 is
    // the first ungranted unit: dropped, counted, not delivered.
    reply_fragment(
        &mut raw,
        &client_addr,
        packet + 1,
        request_id,
        7,
        0,
        0x01 | 0x04,
        b"ungranted",
    );
    chunks.clear();
    for _ in 0..64 {
        for e in client.poll(0) {
            if let Event::StreamChunk { message_seq, .. } = e {
                chunks.push(message_seq);
            }
        }
        if !chunks.is_empty() || client.malformed() > malformed_before {
            break;
        }
        std::thread::yield_now();
    }
    assert!(
        chunks.is_empty(),
        "the ungranted unit delivers nothing"
    );
    assert_eq!(
        client.malformed(),
        malformed_before + 1,
        "the ungranted fragment is counted malformed"
    );
}

/// The default grant is sixteen units: 16 MiB of units at 1 MiB each,
/// floored at one.
#[test]
fn the_default_grant_is_sixteen_units() {
    assert_eq!(
        GRANT_MIN_UNITS.max(Limits::default().grant_bytes_max / UNIT_BYTES),
        16
    );
}

/// Re-granting (protocol.md, section 8.3): a 40-message stream completes on a
/// 4-unit grant. After every even delivery (2, 4, .. 38) the client
/// re-grants, each re-grant also carrying the delivered frontier, so
/// 21 grants go out in total (the initial one, 19 re-grants, and the
/// final pure release at completion). The
/// granted-but-undelivered window never exceeds 4 units.
#[test]
fn a_40_unit_stream_completes_on_a_4_unit_grant() {
    let (mut server, addr, server_slot) = count_server();
    let (mut client, _client_addr) = client_for(addr, 4 << 20, &server_slot); // 4 units
    support::drive_handshake(&mut client, &mut server);

    // Submit at the drive's start time (t=1000): submitting at t=0
    // makes the entry instantly repair-stale (re-grant on the
    // repair timer) before the first piece can arrive.
    let id = client.submit_stream(0x10, 0, 0, b"40", 60_000, 1000).unwrap();

    let mut chunks: Vec<(u64, u32, bytes::Bytes)> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut turns = 0usize;
    let mut t = 1000u64;
    while completed.is_empty() {
        assert!(
            turns < 2000,
            "the stream never completed within 2000 turns: \
             chunks={} grants={}",
            chunks.len(),
            client.grants_sent()
        );
        turns += 1;
        events.extend(client.poll(t));
        if let Some((granted, delivered)) = client.stream_grant(id) {
            assert!(
                granted.saturating_sub(delivered) <= 4,
                "granted-but-undelivered {granted} - {delivered} exceeds the 4-unit grant"
            );
        }
        server.poll(t);
        events.extend(client.poll(t));
        if let Some((granted, delivered)) = client.stream_grant(id) {
            assert!(
                granted.saturating_sub(delivered) <= 4,
                "granted-but-undelivered {granted} - {delivered} exceeds the 4-unit grant"
            );
        }
        server.poll(t);
        t += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk {
                    request_id,
                    message_seq,
                    reply,
                } if request_id == id => {
                    let body = match reply {
                        Reply::Chunk { body } => body,
                        Reply::Ok { body } => body,
                        Reply::Err { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                        Reply::ChunkErr { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                    };
                    chunks.push((request_id, message_seq, body));
                }
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
    }

    let bodies: Vec<&str> = chunks
        .iter()
        .map(|(_, _, b)| std::str::from_utf8(b).unwrap())
        .collect();
    let expected: Vec<String> = (1..=40).map(|i| format!("chunk-{i}")).collect();
    assert_eq!(
        bodies,
        expected,
        "all 40 chunks delivered in order with distinct bodies"
    );
    assert_eq!(completed, vec![40], "one StreamCompleted with 40 delivered");
    assert_eq!(client.malformed(), 0, "nothing ungranted arrived");
    assert_eq!(client.grants_sent(), 21, "initial grant + 19 re-grants + final pure release");
    assert_eq!(server.grants_received(), 21);
}

/// A completed stream's dedup entry holds no payload at all (REVIEW.md
/// R5): not the bodies, and not a per-unit digest either.
#[test]
fn a_dedup_entry_holds_no_payload_for_a_stream() {
    let (mut server, addr, server_slot) = count_server();
    let (mut client, _client_addr) = client_for(addr, 4 << 20, &server_slot); // 4 units
    support::drive_handshake(&mut client, &mut server);

    let _id = client.submit_stream(0x10, 0, 0, b"40", 60_000, 0).unwrap();

    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut turns = 0usize;
    let mut t = 1000u64;
    while completed.is_empty() {
        assert!(turns < 2000, "the stream never completed within 2000 turns");
        turns += 1;
        events.extend(client.poll(t));
        server.poll(t);
        events.extend(client.poll(t));
        server.poll(t);
        t += 20;
        for e in events.drain(..) {
            if let Event::StreamCompleted { delivered, .. } = e {
                completed.push(delivered);
            }
        }
    }

    assert_eq!(completed, vec![40], "one StreamCompleted with 40 delivered");
    assert_eq!(
        server.dedup_reply_bytes(),
        0,
        "a 40-unit stream holds no payload in the dedup table"
    );
}

/// A stream that fits inside the initial grant is never re-granted:
/// 3 messages on a 4-unit grant deliver with exactly one window
/// grant and only the final pure release at completion.
#[test]
fn a_stream_within_the_initial_grant_is_not_re_granted() {
    let (mut server, addr, server_slot) = count_server();
    let (mut client, _client_addr) = client_for(addr, 4 << 20, &server_slot); // 4 units
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"3", 60_000, 1000).unwrap();

    let mut chunks: Vec<u32> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut t = 1000u64;
    for _ in 0..2000 {
        events.extend(client.poll(t));
        server.poll(t);
        events.extend(client.poll(t));
        server.poll(t);
        t += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk { request_id, message_seq, .. } if request_id == id => {
                    chunks.push(message_seq);
                }
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
        if !completed.is_empty() {
            break;
        }
    }
    assert_eq!(chunks, vec![1, 2, 3], "three chunks in order");
    assert_eq!(completed, vec![3], "one StreamCompleted with 3 delivered");
    assert_eq!(client.grants_sent(), 2, "only the initial grant plus the final pure release");
}

/// The retention ring (protocol.md, section 8.6): the server keeps a unit's frames only
/// until the client releases that unit, and a sent fragment keeps no
/// second copy. Driving the same 40-unit stream as above, after every
/// server poll at most six bulk slots may be pooled (the four
/// granted-but-undelivered units plus two delivered-but-not-yet-
/// released ones) and the outbox's retained payload stays under eight
/// small bodies (only UNSENT pieces carry bytes). At completion the
/// pool is empty.
#[test]
fn the_server_frees_units_the_client_released() {
    let (mut server, addr, server_slot) = count_server();
    let (mut client, client_addr) = client_for(addr, 4 << 20, &server_slot);
    support::drive_handshake(&mut client, &mut server); // 4 units
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"40", 60_000, 0).unwrap();

    let mut peak_pool = 0usize;
    let mut peak_retained = 0usize;
    let mut chunks: Vec<(u64, u32, bytes::Bytes)> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut turns = 0usize;
    while completed.is_empty() {
        assert!(
            turns < 2000,
            "the stream never completed within 2000 turns: \
             chunks={} grants={}",
            chunks.len(),
            client.grants_sent()
        );
        turns += 1;
        events.extend(client.poll(0));
        server.poll(0);
        let pool = server.pool_in_use_bytes();
        peak_pool = peak_pool.max(pool);
        assert!(
            pool <= 6 * shinkansen::transport::pool::SLOT_BYTES_BLK,
            "pool in use {pool} exceeds six bulk slots after server poll {turns}"
        );
        let retained = server
            .retained_payload_bytes(&client_addr, id)
            .unwrap_or(0);
        peak_retained = peak_retained.max(retained);
        // While the outbox exists, only UNSENT pieces still carry a
        // payload (each body is under 64 bytes). The grant has not
        // reached the server yet, though, every unit is unsent and the
        // full eager build is held, so the tight tail bound applies
        // only once the release frontier has passed unit 32 (at most
        // eight units left unsent then).
        let released = server.outbox_released(&client_addr, id).unwrap_or(0);
        if released >= 32 {
            assert!(
                retained <= 8 * 64,
                "retained payload {retained} exceeds eight small bodies \
                 after server poll {turns} (released {released})"
            );
        }
        events.extend(client.poll(0));
        server.poll(0);
        let pool = server.pool_in_use_bytes();
        peak_pool = peak_pool.max(pool);
        assert!(
            pool <= 6 * shinkansen::transport::pool::SLOT_BYTES_BLK,
            "pool in use {pool} exceeds six bulk slots after server poll {turns}"
        );
        let retained = server
            .retained_payload_bytes(&client_addr, id)
            .unwrap_or(0);
        peak_retained = peak_retained.max(retained);
        let released = server.outbox_released(&client_addr, id).unwrap_or(0);
        if released >= 32 {
            assert!(
                retained <= 8 * 64,
                "retained payload {retained} exceeds eight small bodies \
                 after server poll {turns} (released {released})"
            );
        }
        for e in events.drain(..) {
            match e {
                Event::StreamChunk {
                    request_id,
                    message_seq,
                    reply,
                } if request_id == id => {
                    let body = match reply {
                        Reply::Chunk { body } => body,
                        Reply::Ok { body } => body,
                        Reply::Err { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                        Reply::ChunkErr { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                    };
                    chunks.push((request_id, message_seq, body));
                }
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
    }

    let bodies: Vec<&str> = chunks
        .iter()
        .map(|(_, _, b)| std::str::from_utf8(b).unwrap())
        .collect();
    let expected: Vec<String> = (1..=40).map(|i| format!("chunk-{i}")).collect();
    assert_eq!(
        bodies,
        expected,
        "all 40 chunks delivered in order with distinct bodies"
    );
    assert_eq!(completed, vec![40], "one StreamCompleted with 40 delivered");
    assert_eq!(
        server.pool_in_use_bytes(),
        0,
        "every released unit's frame left the pool"
    );
    assert_eq!(
        server.retained_payload_bytes(&client_addr, id),
        None,
        "the fully released outbox is gone"
    );
    // The observed peaks, pinned so a regression that retains more
    // fails here first: the pool peak is the retention of the pieces
    // in flight -- the 4-unit grant bounds what is ever sent-but-
    // unreleased, and retention is charged in REAL bytes now (R1
    // step 4f): four chunks of "chunk-1".."chunk-4" (7 body bytes
    // each) x 64 bytes of header = 284. (The old pin, four 64 KiB
    // slot quanta, counted the slot-quantum retention charge, not
    // real bytes.) The retained-payload peak below is the pre-grant
    // build (all 40 bodies, 1019 bytes here, each under 64); after
    // the grant lands the ring bounds the unsent tail to eight
    // bodies, checked in the loop above.
    assert_eq!(
        peak_pool, 284,
        "peak pool in use is four in-flight chunks at their real \
         datagram bytes (4 x (64 + 7))"
    );
    assert_eq!(
        peak_retained, 679,
        "peak retained payload: all 40 bodies are built eagerly \
         (1071 payload bytes) and the first poll sends the whole \
         4-unit grant (4 x 26 payload bytes sent, the flow cap was removed)"
    );
}

/// A retired unit needs no retransmit (protocol.md, section 8.6): under loss on the SERVER's
/// sends (a later fragment of the stream is dropped), the stream still
/// completes, the pool ends empty, and the client sees nothing
/// malformed. Retiring released units must not break recovery.
#[test]
fn a_retired_unit_needs_no_retransmit() {
    use shinkansen::bearer::Bearer;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// A UDP bearer that drops the configured send ordinals
    /// (1-based), copied from tests/recovery_exchange.rs.
    struct LossyTransport {
        inner: BatchIoUring,
        drop_sends: Vec<usize>,
        sends: Arc<AtomicU32>,
    }

    impl LossyTransport {
        fn new(inner: BatchIoUring, drop_sends: Vec<usize>, sends: Arc<AtomicU32>) -> Self {
            Self {
                inner,
                drop_sends,
                sends,
            }
        }
    }

    impl Bearer for LossyTransport {
        type Peer = SocketAddr;

        fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> std::io::Result<usize> {
            let n = self.sends.fetch_add(1, Ordering::SeqCst) + 1;
            if self.drop_sends.contains(&(n as usize)) {
                return Ok(bytes.len());
            }
            self.inner.send(bytes, peer)
        }

        fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, SocketAddr)>> {
            self.inner.poll_recv(buf)
        }

        fn capabilities(&self) -> shinkansen::bearer::Capabilities {
            // Honest parity: this wrapper forwards `send`/`poll_recv`
            // only -- no gather path, no owned receives -- so it must
            // not claim the inner ring bearer's GSO or zero-copy
            // capabilities. Only `max_packet` is forwarded verbatim.
            shinkansen::bearer::Capabilities {
                max_packet: self.inner.capabilities().max_packet,
                ..shinkansen::bearer::Capabilities::default()
            }
        }

        fn sent_packets(&self) -> usize {
            self.inner.sent_packets()
        }

        fn received_packets(&self) -> usize {
            self.inner.received_packets()
        }
    }

    let inner = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = inner.local_addr();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let sends = Arc::new(AtomicU32::new(0));
    let lossy = LossyTransport::new(inner, vec![9], Arc::clone(&sends));
    // Reports on the client's 50 ms timer are what free the server's
    // frames and drive the retransmit; the frozen-clock polls of v0
    // would never fire them, so the loop advances the clock.
    let mut server = Session::server(lossy, Budget::new(64, 4096));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let (mut client, client_addr) = client_for(addr, 4 << 20, &server_slot);
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"40", 60_000, 0).unwrap();

    let mut chunks: Vec<(u64, u32, bytes::Bytes)> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut turns = 0usize;
    let mut t = 1000u64;
    while completed.is_empty() {
        assert!(
            turns < 4000,
            "the stream never completed within 4000 turns under loss: \
             chunks={} grants={} acks={} grant_state={:?} \
             released={:?} pool={}",
            chunks.len(),
            client.grants_sent(),
            client.acks_sent(),
            server.outbox_grant(&client_addr, id),
            server.outbox_released(&client_addr, id),
            server.pool_in_use_bytes()
        );
        turns += 1;
        events.extend(client.poll(t));
        server.poll(t);
        events.extend(client.poll(t));
        server.poll(t);
        t += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk {
                    request_id,
                    message_seq,
                    reply,
                } if request_id == id => {
                    let body = match reply {
                        Reply::Chunk { body } => body,
                        Reply::Ok { body } => body,
                        Reply::Err { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                        Reply::ChunkErr { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                    };
                    chunks.push((request_id, message_seq, body));
                }
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
    }

    let bodies: Vec<&str> = chunks
        .iter()
        .map(|(_, _, b)| std::str::from_utf8(b).unwrap())
        .collect();
    let expected: Vec<String> = (1..=40).map(|i| format!("chunk-{i}")).collect();
    assert_eq!(
        bodies,
        expected,
        "all 40 chunks delivered exactly once, in order, despite the drop"
    );
    assert_eq!(completed, vec![40], "one StreamCompleted with 40 delivered");
    assert_eq!(client.malformed(), 0, "nothing malformed under loss");
    // The client's final release (and reports) are still in flight when
    // its completion event surfaces; let the server take them.
    for _ in 0..4 {
        let _ = server.poll(t);
    }
    // The lost fragment (packet 9) was retransmitted under a fresh
    // number; the client's reports name it SET once re-arrived. A
    // wrong bitmap on the wire would leave frames pooled until
    // expiry. Every frame must be released once the reports and the
    // final release land.
    assert_eq!(
        server.pool_in_use_bytes(),
        0,
        "every pooled frame is released once the reports and the final release are processed"
    );
    assert_eq!(
        server.outbox_grant(&client_addr, id),
        None,
        "the outbox is gone: fully released"
    );
}

// The client's ACK range builder is deleted code (bulk sends no ACK
// any more); the gap bug this test pinned is recorded in
// The gap is pinned by this test and the tests in recovery_exchange.rs.

/// Repair from bitmaps (protocol.md, section 8.5): the server's 3rd send
/// (unit 2's second fragment, the stream's LAST datagram) is dropped.
/// No later ACK ever arrives, so the packet-threshold loss detector
/// and the tail probe cannot fire; only the unit repair timer can.
/// After `UNIT_REPAIR_AFTER_MS` the client reports the incomplete
/// head unit's bitmap and the server re-sends exactly the missing
/// fragment (one, not the whole unit).
#[test]
fn a_lost_tail_fragment_is_repaired_from_the_bitmap() {
    use shinkansen::bearer::Bearer;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// A UDP bearer that drops the configured send ordinals
    /// (1-based), copied from a_retired_unit_needs_no_retransmit.
    struct LossyTransport {
        inner: BatchIoUring,
        drop_sends: Vec<usize>,
        sends: Arc<AtomicU32>,
    }

    impl LossyTransport {
        fn new(inner: BatchIoUring, drop_sends: Vec<usize>, sends: Arc<AtomicU32>) -> Self {
            Self {
                inner,
                drop_sends,
                sends,
            }
        }
    }

    impl Bearer for LossyTransport {
        type Peer = SocketAddr;

        fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> std::io::Result<usize> {
            let n = self.sends.fetch_add(1, Ordering::SeqCst) + 1;
            if self.drop_sends.contains(&(n as usize)) {
                return Ok(bytes.len());
            }
            self.inner.send(bytes, peer)
        }

        fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, SocketAddr)>> {
            self.inner.poll_recv(buf)
        }

        fn capabilities(&self) -> shinkansen::bearer::Capabilities {
            // Honest parity: this wrapper forwards `send`/`poll_recv`
            // only -- no gather path, no owned receives -- so it must
            // not claim the inner ring bearer's GSO or zero-copy
            // capabilities. Only `max_packet` is forwarded verbatim.
            shinkansen::bearer::Capabilities {
                max_packet: self.inner.capabilities().max_packet,
                ..shinkansen::bearer::Capabilities::default()
            }
        }

        fn sent_packets(&self) -> usize {
            self.inner.sent_packets()
        }

        fn received_packets(&self) -> usize {
            self.inner.received_packets()
        }
    }

    let inner = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = inner.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let sends = Arc::new(AtomicU32::new(0));
    // Server drops its 3rd send (unit 2's second fragment, the LAST
    // datagram). Client drops its 3rd send (its FIRST REPORT): the
    // client sends no per-frame ACK any more, so its 4th send
    // is now the final pure-release GRANT at completion -- dropping that would
    // strand the stream's last frames. Dropping the first report
    // instead keeps the same shape as before: the repair itself comes
    // only from the SECOND report (the unit timer fires again after
    // the loss), the packet threshold and the tail probe cannot fire
    // because no later packet ever names packet 3, and the bitmap
    // must narrow the repair to the one missing fragment.
    let lossy = LossyTransport::new(inner, vec![3], Arc::clone(&sends));
    let mut server = Session::server(lossy, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            match n {
                1 => vec![Reply::chunk(b"small".to_vec())],
                // TWO units: unit 1 is one fragment; unit 2 is
                // 63 KiB + 10 bytes, so two fragments, the second
                // being the stream's LAST datagram.
                _ => vec![
                    Reply::chunk(b"small".to_vec()),
                    Reply::chunk(vec![0xAB; FRAME_BYTES_BLK + 10]),
                ],
            }
        }
    )));
    let client_inner = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(client_inner.local_addr());
    let client_sends = Arc::new(AtomicU32::new(0));
    // Drop send 4 (1=HELLO, 2=request, 3=GRANT pass; the first
    // REPORT is the loss under test).
    let lossy_client = LossyTransport::new(client_inner, vec![4], Arc::clone(&client_sends));
    let mut client = Session::client(lossy_client, Budget::new(64, 65536), addr);
    client.set_limits(Limits {
        grant_bytes_max: 4 << 20,
        ..Limits::default()
    });
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"2", 60_000, 0).unwrap();

    let mut chunks: Vec<(u32, bytes::Bytes)> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut now_ms = 1000u64;
    for _turn in 0..400 {
        server.poll(now_ms);
        events.extend(client.poll(now_ms));
        server.poll(now_ms);
        events.extend(client.poll(now_ms));
        now_ms += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk {
                    request_id,
                    message_seq,
                    reply,
                } if request_id == id => {
                    let body = match reply {
                        Reply::Chunk { body } => body,
                        Reply::Ok { body } => body,
                        Reply::Err { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                        Reply::ChunkErr { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                    };
                    chunks.push((message_seq, body));
                }
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
        if !completed.is_empty() {
            break;
        }
    }
    assert!(
        !completed.is_empty(),
        "the stream never completed within 400 turns: \
         chunks={} reports={} repairs={} sends={}",
        chunks.len(),
        client.reports_sent(),
        server.repairs_sent(),
        sends.load(Ordering::SeqCst)
    );

    // Two chunks: unit 1 small, unit 2 the full 63 KiB + 10 body.
    assert_eq!(chunks.len(), 2, "two chunks delivered");
    assert_eq!(chunks[0].0, 1);
    assert_eq!(&chunks[0].1[..], b"small");
    assert_eq!(chunks[1].0, 2);
    assert_eq!(chunks[1].1.len(), FRAME_BYTES_BLK + 10);
    assert!(chunks[1].1.iter().all(|&b| b == 0xAB), "the repaired body is intact");
    assert_eq!(
        completed,
        vec![2],
        "one StreamCompleted with 2 delivered"
    );
    // The repair came from the unit timer, not the loss detector.
    assert!(
        client.reports_sent() >= 1,
        "the client reported the incomplete unit's bitmap"
    );
    assert_eq!(
        server.repairs_sent(),
        1,
        "exactly the missing fragment was re-sent, not the whole unit"
    );
    // The repair was reported; the final release lands; the pool empties.
    for _ in 0..4 {
        let _ = server.poll(now_ms);
    }
    assert_eq!(
        server.pool_in_use_bytes(),
        0,
        "every pooled frame is released after the stream completes"
    );
}

/// A report for a released unit ends the stream with an error
/// (protocol.md, section 8.5): the raw client releases units 1..=2 (claiming
/// both delivered) and then reports unit 2 with bitmap 0. The server
/// cannot repair a unit it released, so it answers with
/// exactly one datagram -- unit 2's single fragment carrying
/// CODE_REPAIR_UNAVAILABLE -- and frees the stream's frames. The
/// outbox stays alive because unit 3 is not released yet (it is not
/// granted either, so it never went out); a release of ALL units
/// would retire the outbox whole (outbox_done) and the report would
/// hit an unknown stream instead.
#[test]
fn a_report_for_a_released_unit_ends_the_stream_with_an_error() {
    use shinkansen::bearer::Bearer;
    use shinkansen::rpc::dispatch::{CODE_REPAIR_UNAVAILABLE, STATUS_ERROR};

    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    // The grant covers only units 1..=2: bulk takes no flow
    // credit, so the grant is what keeps unit 3 unsent when the
    // release arrives.
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(raw.local_addr());
    let raw_addr = raw.local_addr();

    let request_id = 0x1_0000_0000u64;
    send_streaming_request_on(&mut raw, &addr, request_id, b"3", 1);
    send_grant_from(&mut raw, &addr, request_id, 1, 2);
    let _ = server.poll(0);
    // Drain the two datagrams the pump sent.
    let mut buf = [0u8; 65536];
    while let Ok(Some(_)) = Bearer::poll_recv(&mut raw, &mut buf) {}

    // The client claims both granted units delivered, then reports
    // unit 2 with bitmap 0 (nothing arrived).
    send_release_from(&mut raw, &addr, request_id, 1, 2);
    let mut body = Vec::new();
    encode_frame(
        &Frame::Report {
            request_id,
            reports: vec![(2, 0u64)],
        },
        &[],
        &mut body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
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
    raw.send(&datagram, &addr).unwrap();

    let _ = server.poll(0);
    assert_eq!(server.repair_errors(), 1, "one stream ended with the repair error");

    // Exactly one DATA datagram left in response: decode it. (The
    // N24 adjust on this poll may add a LIMIT control datagram;
    // this test pins the stream's DATA replies only.)
    let mut replies = Vec::new();
    while let Ok(Some((n, _))) = Bearer::poll_recv(&mut raw, &mut buf) {
        replies.push(buf[..n].to_vec());
    }
    replies.retain(|d| {
        shinkansen::rpc::wire::decode_datagram(d)
            .map(|(h, _)| h.type_ == shinkansen::rpc::FRAME_TYPE_DATA)
            .unwrap_or(false)
    });
    assert_eq!(replies.len(), 1, "exactly one DATA datagram in response");
    let (header, body) = shinkansen::rpc::wire::decode_datagram(&replies[0]).expect("a datagram");
    assert_eq!(header.type_, shinkansen::rpc::FRAME_TYPE_DATA);
    let (frame, payload) =
        shinkansen::rpc::codec::decode_body(shinkansen::rpc::FRAME_TYPE_DATA, body)
            .expect("a DATA frame");
    let Frame::Data { message_seq, flags, .. } = frame else {
        panic!("expected a Data frame");
    };
    assert_eq!(message_seq, 2, "the error is the reported unit's fragment");
    assert_eq!(flags, 0x07, "FIRST | UNIT_END | LAST: a single-fragment unit");
    assert!(payload.len() >= 19, "the reply header is present");
    assert_eq!(payload[0], STATUS_ERROR);
    assert_eq!(
        u16::from_le_bytes([payload[1], payload[2]]),
        CODE_REPAIR_UNAVAILABLE
    );
    assert_eq!(
        u64::from_le_bytes(payload[3..11].try_into().unwrap()),
        request_id
    );
    assert_eq!(&payload[11..], b"unit no longer retained");

    // The outbox is gone and its pooled frames are back.
    assert_eq!(
        server.outbox_grant(&raw_addr, request_id),
        None,
        "the outbox is gone"
    );
    assert_eq!(server.pool_in_use_bytes(), 0, "the pool holds nothing");
}

/// The bulk byte window (protocol.md, section 8.6): the server's streaming
/// sends are bounded twice -- by the shared packet window and by the
/// bulk class's own byte window (`window_bytes_blk`), the bytes of
/// sent-but-not-released fragments across all streams. A window of
/// exactly two bulk datagrams carries at most two fragments
/// outstanding; the stream still completes because bitmaps and
/// GRANT frontiers release frames, and the account is empty when the pool is.
#[test]
fn bulk_outstanding_is_bounded_by_the_byte_window() {
    let frag = FRAME_BYTES_BLK + 72;
    let body_len = FRAME_BYTES_BLK + 10; // two fragments per unit
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(64, 65536));
    server.set_limits(Limits {
        window_bytes_blk: 2 * frag,
        ..Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        move |_req: &Request<'_>| {
            (1..=3)
                .map(|_| {
                    let body: Vec<u8> = (0..body_len)
                        .map(|i| (i % 251) as u8)
                        .collect();
                    Reply::chunk(body)
                })
                .collect()
        }
    )));

    let (mut client, _client_addr) = client_for(addr, Limits::default().grant_bytes_max, &server_slot);
    support::drive_handshake(&mut client, &mut server);
    let id = client
        .submit_stream(0x10, 0, 0, b"3", 60_000, 0)
        .unwrap();

    let mut chunks: Vec<(u32, bytes::Bytes)> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut t = 1000u64;
    for turn in 0..4000 {
        let _ = turn;
        server.poll(t);
        assert!(
            server.bulk_outstanding_bytes() <= 2 * frag,
            "bulk outstanding {} exceeds the 2-fragment window",
            server.bulk_outstanding_bytes()
        );
        events.extend(client.poll(t));
        server.poll(t);
        assert!(
            server.bulk_outstanding_bytes() <= 2 * frag,
            "bulk outstanding {} exceeds the 2-fragment window",
            server.bulk_outstanding_bytes()
        );
        t += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk { request_id, message_seq, reply } if request_id == id => {
                    let body = match reply {
                        Reply::Chunk { body } => body,
                        Reply::Ok { body } => body,
                        Reply::Err { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                        Reply::ChunkErr { code, message } => {
                            bytes::Bytes::from(format!("{code}/{message}").into_bytes())
                        }
                    };
                    chunks.push((message_seq, body));
                }
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
        if !completed.is_empty() {
            break;
        }
    }

    assert!(
        !completed.is_empty(),
        "the stream never completed within 4000 turns: chunks={} grants={} \
         bulk_outstanding={}",
        chunks.len(),
        client.grants_sent(),
        server.bulk_outstanding_bytes()
    );
    assert_eq!(chunks.len(), 3, "three units delivered");
    for (u, (message_seq, body)) in chunks.iter().enumerate() {
        assert_eq!(*message_seq, (u + 1) as u32, "units arrive in order");
        let expected: Vec<u8> = (0..body_len).map(|i| (i % 251) as u8).collect();
        assert_eq!(*body, expected, "unit {}'s body is intact", u + 1);
    }
    assert_eq!(completed, vec![3], "one StreamCompleted with 3 delivered");
    assert_eq!(client.malformed(), 0, "nothing malformed arrived");

    // A few more server polls so the final release lands: every frame
    // released, the account and the pool both empty.
    for _ in 0..8 {
        server.poll(t);
    }
    assert_eq!(
        server.bulk_outstanding_bytes(),
        0,
        "the bulk byte account is empty after release"
    );
    assert_eq!(server.pool_in_use_bytes(), 0, "the pool holds nothing");
}

/// A retransmitted streaming request that carries the client's
/// delivered count resumes the in-progress stream: the units the
/// client has are freed and the units above the point are re-sent.
#[test]
fn a_retransmitted_request_resumes_from_the_clients_point() {
    use shinkansen::bearer::Bearer;

    let (mut server, addr, server_slot) = count_server();

    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(raw.local_addr());
    let request_id = 0x1_0000_0000u64;
    send_streaming_request_on(&mut raw, &addr, request_id, b"4", 1);
    send_grant_from(&mut raw, &addr, request_id, 1, 4);
    let _ = server.poll(0);
    // Four datagrams went out; drain and ignore them.
    let mut buf = [0u8; 65536];
    while let Ok(Some(_)) = Bearer::poll_recv(&mut raw, &mut buf) {}

    send_release_from(&mut raw, &addr, request_id, 1, 2);
    let _ = server.poll(0);

    // The same request datagram, re-sent with the resume point at 2.
    // The file's helper hides the header, so the datagram is built
    // inline, exactly as the helper does.
    let mut hdr = shinkansen::rpc::RequestHeader::new(
        0x10,
        0,
        0,
        request_id,
        60_000,
        1,
        [0u8; 16],
    );
    hdr.set_resume_point(2);
    let mut message = Vec::new();
    hdr.encode(&mut message);
    message.extend_from_slice(b"4");
    let mut body = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x03,
        },
        &message,
        &mut body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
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

    let _ = server.poll(0);
    assert_eq!(server.replays_resumed(), 1, "the replay resumes the stream");

    let mut replies = Vec::new();
    while let Ok(Some((n, _))) = Bearer::poll_recv(&mut raw, &mut buf) {
        replies.push(buf[..n].to_vec());
    }
    // As above: ignore any N24 LIMIT control datagram from this
    // poll's adjust; pin the DATA replies.
    replies.retain(|d| {
        shinkansen::rpc::wire::decode_datagram(d)
            .map(|(h, _)| h.type_ == shinkansen::rpc::FRAME_TYPE_DATA)
            .unwrap_or(false)
    });
    assert_eq!(replies.len(), 2, "exactly two DATA datagrams in response");
    let mut seqs = Vec::new();
    for reply in &replies {
        let (header, body) = shinkansen::rpc::wire::decode_datagram(reply).expect("a datagram");
        assert_eq!(header.type_, shinkansen::rpc::FRAME_TYPE_DATA);
        let (frame, _payload) =
            shinkansen::rpc::codec::decode_body(shinkansen::rpc::FRAME_TYPE_DATA, body)
                .expect("a DATA frame");
        let Frame::Data { message_seq, .. } = frame else {
            panic!("expected a Data frame");
        };
        seqs.push(message_seq);
    }
    assert_eq!(seqs, vec![3, 4], "the still-held units are re-sent in order");
}

/// A retransmitted streaming request with no progress (resume point
/// zero) is dropped exactly as a duplicate replay always was.
#[test]
fn a_duplicate_request_with_no_progress_is_still_dropped() {
    use shinkansen::bearer::Bearer;

    let (mut server, addr, server_slot) = count_server();

    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(raw.local_addr());
    let request_id = 0x1_0000_0000u64;
    send_streaming_request_on(&mut raw, &addr, request_id, b"4", 1);
    send_grant_from(&mut raw, &addr, request_id, 1, 4);
    let _ = server.poll(0);
    let mut buf = [0u8; 65536];
    while let Ok(Some(_)) = Bearer::poll_recv(&mut raw, &mut buf) {}

    // A replay of a PENDING request is a legitimate protocol
    // retransmit (nothing to replay yet): counted as an unserved
    // replay, NOT as malformed -- it must not feed the blackhole
    // reputation window.
    let malformed_before = server.malformed();
    let unserved_before = server.replays_unserved();
    send_streaming_request_on(&mut raw, &addr, request_id, b"4", 1);
    let _ = server.poll(0);
    assert_eq!(server.replays_resumed(), 0, "no resume");
    assert_eq!(
        server.replays_unserved(),
        unserved_before + 1,
        "the drop counts an unserved replay"
    );
    assert_eq!(server.malformed(), malformed_before, "not malformed");

    let mut replies = Vec::new();
    while let Ok(Some((n, _))) = Bearer::poll_recv(&mut raw, &mut buf) {
        replies.push(buf[..n].to_vec());
    }
    // Any N24 LIMIT from the adjust is control chatter, not a
    // reply to the dropped duplicate.
    replies.retain(|d| {
        shinkansen::rpc::wire::decode_datagram(d)
            .map(|(h, _)| h.type_ == shinkansen::rpc::FRAME_TYPE_DATA)
            .unwrap_or(false)
    });
    assert!(replies.is_empty(), "no DATA datagram comes back");
}

/// Incremental server push (protocol.md, section 8.7): the handler hands the session a
/// bounded channel instead of a finished message list, and the session
/// drains whatever arrives into the outbox as the window allows. The
/// thread sends four batches of one small message each and then drops
/// the sender; the session holds one batch back, and when the channel
/// closes the held batch carries LAST, so the client completes.
#[test]
fn a_pushed_stream_completes_when_the_producer_finishes() {
    struct PushHandler;
    impl shinkansen::rpc::dispatch::RpcHandler for PushHandler {
        fn name(&self) -> &'static str {
            "push"
        }
        fn tag(&self) -> u8 {
            0x10
        }
        fn handle(&mut self, _req: &Request<'_>) -> shinkansen::rpc::dispatch::HandlerOutcome {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<Reply>>(1);
            std::thread::spawn(move || {
                for i in 1..=4 {
                    tx.send(vec![Reply::chunk(format!("push-{i}").into_bytes())])
                        .unwrap();
                }
                drop(tx);
            });
            shinkansen::rpc::dispatch::HandlerOutcome::StreamPush(rx)
        }
    }

    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(PushHandler));
    let (mut client, _client_addr) = client_for(addr, Limits::default().grant_bytes_max, &server_slot);
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"", 60_000, 0).unwrap();

    let mut chunks: Vec<bytes::Bytes> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut t = 1000u64;
    let mut turns = 0usize;
    while completed.is_empty() && turns < 400 {
        turns += 1;
        server.poll(t);
        events.extend(client.poll(t));
        server.poll(t);
        events.extend(client.poll(t));
        t += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk {
                    request_id, reply, ..
                } if request_id == id => {
                    let body = match reply {
                        Reply::Chunk { body } => body,
                        Reply::Ok { body } => body,
                        _ => panic!("expected a chunk"),
                    };
                    chunks.push(body);
                }
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
    }
    assert_eq!(chunks.len(), 4, "four chunks delivered in order");
    let bodies: Vec<&str> = chunks
        .iter()
        .map(|b| std::str::from_utf8(b).unwrap())
        .collect();
    assert_eq!(bodies, vec!["push-1", "push-2", "push-3", "push-4"]);
    assert_eq!(client.malformed(), 0);
    assert_eq!(
        completed,
        vec![4],
        "the stream completed once the producer finished, with all four units"
    );
}

/// A pushed stream whose producer closes its channel without ever
/// sending is refused the way a finished empty list is: the client
/// gets one error unit and completes, instead of waiting forever.
#[test]
fn a_pushed_stream_with_no_messages_is_refused_as_empty() {
    struct EmptyPush;
    impl shinkansen::rpc::dispatch::RpcHandler for EmptyPush {
        fn name(&self) -> &'static str {
            "push-empty"
        }
        fn tag(&self) -> u8 {
            0x10
        }
        fn handle(&mut self, _req: &Request<'_>) -> shinkansen::rpc::dispatch::HandlerOutcome {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<Reply>>(1);
            drop(tx);
            shinkansen::rpc::dispatch::HandlerOutcome::StreamPush(rx)
        }
    }

    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(EmptyPush));
    let (mut client, _client_addr) = client_for(addr, Limits::default().grant_bytes_max, &server_slot);
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"", 60_000, 0).unwrap();
    let mut chunks: Vec<Reply> = Vec::new();
    let mut completed: Vec<usize> = Vec::new();
    let mut t = 1000u64;
    let mut turns = 0usize;
    while completed.is_empty() && turns < 400 {
        turns += 1;
        server.poll(t);
        for e in client.poll(t) {
            match e {
                Event::StreamChunk {
                    request_id, reply, ..
                } if request_id == id => chunks.push(reply),
                Event::StreamCompleted { delivered, .. } => completed.push(delivered),
                _ => {}
            }
        }
        t += 20;
    }
    assert_eq!(chunks.len(), 1, "one error unit");
    assert!(
        matches!(&chunks[0], Reply::Err { code, .. } if *code == shinkansen::rpc::dispatch::CODE_EMPTY_STREAM),
        "the refusal is the empty-stream error, got {:?}",
        chunks[0]
    );
    assert_eq!(completed, vec![1]);
}

/// Backpressure reaches the producer (protocol.md, section 8.7): a pushed stream nobody
/// consumes stops draining once the unsent backlog reaches
/// `PUSH_BACKLOG_BYTES` of body bytes (R1 step 4f: a byte budget, not
/// the old 64-piece count), so the thread pushing into a channel of
/// bound one BLOCKS there instead of running ahead; and when the
/// stream expires, the receiver is dropped and the blocked producer
/// exits with an error instead of hanging forever.
#[test]
fn a_pushed_stream_blocks_its_producer_and_releases_it_on_expiry() {
    struct LongPush(std::sync::Arc<std::sync::atomic::AtomicBool>);
    impl shinkansen::rpc::dispatch::RpcHandler for LongPush {
        fn name(&self) -> &'static str {
            "push-long"
        }
        fn tag(&self) -> u8 {
            0x10
        }
        fn handle(&mut self, _req: &Request<'_>) -> shinkansen::rpc::dispatch::HandlerOutcome {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<Reply>>(1);
            let finished = std::sync::Arc::clone(&self.0);
            std::thread::spawn(move || {
                // 200 messages of 64 KiB each: 12.8 MB, far more than
                // the session's 4 MiB unsent budget. Each send blocks
                // once the channel (bound one) is full and the
                // session has stopped draining.
                for i in 0..200u32 {
                    let mut body = format!("long-{i}").into_bytes();
                    body.resize(64 * 1024, b'x');
                    if tx.send(vec![Reply::chunk(body)]).is_err() {
                        // The receiver was dropped: exit.
                        break;
                    }
                }
                finished.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            shinkansen::rpc::dispatch::HandlerOutcome::StreamPush(rx)
        }
    }

    let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(LongPush(std::sync::Arc::clone(&finished))));

    // A raw client that never reads, releases, or grants: the server
    // may send nothing (no grant), so every pushed piece stays unsent.
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(raw.local_addr());
    let raw_addr = raw.local_addr();
    send_streaming_request_on(&mut raw, &addr, 0x1_0000_0000, b"1", 1);
    // Enough polls to drain all 200 batches if there were no cap.
    for _ in 0..300 {
        let _ = server.poll(1000);
        std::thread::yield_now();
    }
    // The session drained up to its unsent cap and then stopped; the
    // producer is blocked on its full channel and has NOT finished.
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(
        !finished.load(std::sync::atomic::Ordering::Relaxed),
        "the producer must block while the session holds its cap unsent"
    );
    let retained = server.retained_payload_bytes(&raw_addr, 0x1_0000_0000).unwrap();
    // The byte budget (R1 step 4f) holds PUSH_BACKLOG_BYTES of body:
    // 64 batches of 64 KiB cross it, so the outbox holds 64 unsent
    // messages -- their bodies (4 MiB) plus 11 reply-header bytes per
    // fragment (2 fragments per 64 KiB message at the loopback frame)
    // and the one batch the hold-back adds.
    assert!(
        retained < shinkansen::config::PUSH_BACKLOG_BYTES + 3 * (64 * 1024 + 22),
        "the session holds at most its byte budget of unsent bodies, \
         got {retained} bytes"
    );

    // The stream's deadline (60 s from the request at a clock of
    // 1000) passes: the outbox expires, its receiver is dropped, and
    // the blocked producer's next send fails, so the thread exits.
    // Bounded wait, not a fixed poll count: the producer only
    // observes the drop when the scheduler runs it, and a fixed
    // 50-yield window flakes under load.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while !finished.load(std::sync::atomic::Ordering::Relaxed)
        && std::time::Instant::now() < deadline
    {
        let _ = server.poll(200_000);
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(
        finished.load(std::sync::atomic::Ordering::Relaxed),
        "the producer exits once the expired stream drops its receiver"
    );
}

/// A server whose single op replies with `n` one-MiB units, over a
/// bulk byte window of three fragments. One unit is 17 fragments, so
/// the stream can only advance if every report and re-grant frees the
/// frames it names.
fn wide_unit_server() -> (
    Session<BatchIoUring>,
    SocketAddr,
    std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>>,
) {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let slot: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(64, 65536));
    server.set_limits(Limits {
        window_bytes_blk: 192 * 1024,
        ..Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n).map(|_| Reply::chunk(vec![b'b'; 1024 * 1024])).collect()
        }
    )));
    (server, addr, slot)
}

/// Drive one stream until it completes: the server, then the client,
/// once per millisecond of the session clock (a dropped fragment is
/// repaired by the 50 ms report, so the clock must move). Returns the
/// units delivered, whether the stream completed, the most bulk bytes
/// the server held, and the watermark read after each re-grant:
/// (grants sent so far, `reported_to`, units delivered at that point).
fn drive_wide_stream(
    server: &mut Session<BatchIoUring>,
    client: &mut Session<BatchIoUring>,
    id: u64,
    turns: usize,
) -> (usize, bool, usize, Vec<(usize, u32, usize)>) {
    let mut now_ms = 1000u64;
    let mut chunks = 0usize;
    let mut completed = false;
    let mut max_out = 0usize;
    let mut watermarks = Vec::new();
    let mut grants_seen = client.grants_sent();
    for _ in 0..turns {
        now_ms += 1;
        let _ = server.poll(now_ms);
        for event in client.poll(now_ms) {
            match event {
                Event::StreamChunk { request_id, .. } if request_id == id => chunks += 1,
                Event::StreamCompleted { request_id, .. } if request_id == id => completed = true,
                Event::TimedOut { request_id } if request_id == id => {
                    panic!("streaming RPC {request_id} hit its deadline")
                }
                _ => {}
            }
        }
        max_out = max_out.max(server.bulk_outstanding_bytes());
        if client.grants_sent() != grants_seen {
            grants_seen = client.grants_sent();
            if let Some(watermark) = client.stream_reported_to(id) {
                watermarks.push((grants_seen, watermark, chunks));
            }
        }
        if completed {
            break;
        }
    }
    (chunks, completed, max_out, watermarks)
}

/// A long stream of units WIDER than the bulk byte window completes.
/// The window holds three fragments of a 17-fragment unit, so after
/// the first re-grant the only thing that frees the window is the
/// bitmap the re-grant piggybacks. The GRANT body names its
/// piggybacked bitmaps by a base unit and a count, so the base must be
/// the first reported unit: with a base of 0 the server read unit 9's
/// bitmap as unit 0's, never freed unit 9's last three frames, and the
/// pump stopped for good with 145 624 bytes held.
#[test]
fn a_stream_of_units_wider_than_the_window_completes() {
    let (mut server, addr, server_slot) = wide_unit_server();
    let (mut client, _client_addr) = client_for(addr, Limits::default().grant_bytes_max, &server_slot);
    support::drive_handshake(&mut client, &mut server);
    let id = client
        .submit_stream(0x10, 0, 0, b"64", 1_000_000, 1000)
        .unwrap();

    let (chunks, completed, max_out, _) =
        drive_wide_stream(&mut server, &mut client, id, 100_000);
    assert!(
        completed,
        "the stream stalled: {chunks} units delivered, bulk outstanding {} \
         (max {max_out}), grants sent {} received {}, \
         reports sent {} received {}",
        server.bulk_outstanding_bytes(),
        client.grants_sent(),
        server.grants_received(),
        client.reports_sent(),
        server.reports_received()
    );
    assert_eq!(chunks, 64, "every unit delivered");
    assert!(max_out <= 192 * 1024, "the byte window held: {max_out}");

    // A few more server polls so the final release lands.
    for t in 1..5u64 {
        server.poll(1000 + t);
    }
    assert_eq!(server.bulk_outstanding_bytes(), 0, "every frame released");
}

/// The report watermark advances: once a unit is complete or
/// delivered and named by a report or a re-grant, it is never named
/// again. A re-grant fires at every eighth delivery of a 16-unit
/// grant, and each leaves the stream open with the next unit
/// incomplete, so the watermark is readable right after it: at least
/// the unit the re-grant was fired on, never past a unit delivered.
/// A watermark that never moves re-reports every unit forever.
#[test]
fn the_report_watermark_advances_past_delivered_units() {
    let (mut server, addr, server_slot) = wide_unit_server();
    let (mut client, _client_addr) = client_for(addr, Limits::default().grant_bytes_max, &server_slot);
    support::drive_handshake(&mut client, &mut server);
    let id = client
        .submit_stream(0x10, 0, 0, b"64", 1_000_000, 1000)
        .unwrap();
    assert_eq!(
        client.stream_reported_to(id),
        Some(0),
        "nothing has been reported at submit"
    );

    let (chunks, completed, _, watermarks) =
        drive_wide_stream(&mut server, &mut client, id, 100_000);
    assert!(completed, "the stream stalled at {chunks} units");
    assert_eq!(chunks, 64, "every unit delivered");
    assert_eq!(
        client.grants_sent(),
        9,
        "a grant per re-grant (at units 8, 16, .. 56), plus the initial and final ones"
    );
    assert_eq!(
        watermarks.len(),
        7,
        "one re-grant per eight deliveries: {watermarks:?}"
    );
    for (i, (grants, watermark, chunks)) in watermarks.iter().enumerate() {
        assert_eq!(*grants, i + 2, "the submit's grant, then one per re-grant");
        let fired_on = 9 + 8 * i;
        assert!(
            *watermark as usize >= fired_on && (*watermark as usize) <= *chunks,
            "re-grant {i}: the watermark {watermark} did not pass unit {fired_on} \
             (units delivered by then: {chunks})"
        );
    }
    assert_eq!(
        client.stream_reported_to(id),
        None,
        "the receive state is freed once the stream completed"
    );
}
