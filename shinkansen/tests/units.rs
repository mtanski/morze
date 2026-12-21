//! The server's unit splitter (protocol.md, section 8.2): a handler's reply
//! message goes out as `FRAME_BYTES_BLK`-byte fragments, one datagram
//! each, the pump sending one fragment per turn per stream. A body
//! above `UNIT_BYTES` is refused whole as `TOO_LARGE`.

mod support;

use shinkansen::bearer::{BatchIoUring, Bearer};
use support::sim::SimBearer;
use shinkansen::client::session::Session;
use shinkansen::config::UNIT_BYTES;
use shinkansen::rpc::dispatch::{CODE_TOO_LARGE, Event, Reply, Request};
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

/// One streaming message whose body is `body[i] == (i % 251) as u8`
/// (an order error shows up as a mismatch), handed back by the
/// server's handler.
fn patterned_body(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// A streaming server whose single op replies with one message of
/// `body_len` patterned bytes. Bulk takes no flow credit,
/// so pacing comes from the class's own byte window: two
/// fragments of 64 KiB in flight, so at most two fragment datagrams
/// (each about 64 584 bytes) are outstanding per round trip. More
/// would overrun the machine's default UDP receive buffer, the
/// kernel would drop the tail, and with no loss timer the stream
/// would never finish. A wider window is only safe once the repair
/// path exists.
fn pattern_server() -> (
    Session<BatchIoUring>,
    SocketAddr,
    Arc<Mutex<Option<SocketAddr>>>,
) {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.set_limits(shinkansen::config::Limits {
        window_bytes_blk: 2 * (shinkansen::config::FRAME_BYTES_BLK + 72),
        ..shinkansen::config::Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            vec![Reply::chunk(patterned_body(n))]
        }
    )));
    (server, addr, slot)
}

/// Alternate server and client polls until the stream completes,
/// collecting the client's chunks (seq, reply) and completions. The
/// clock starts at 1000 and advances 20 ms per turn so the client's
/// 50 ms REPORT timer (UNIT_REPAIR_AFTER_MS) actually fires: recovery
/// and frame release come from reports, which only leave on the clock.
fn drive_until_completed(
    server: &mut Session<BatchIoUring>,
    client: &mut Session<BatchIoUring>,
) -> (Vec<(u32, Reply)>, usize) {
    let mut chunks = Vec::new();
    let mut completed = 0;
    let mut t = 1000u64;
    for _ in 0..10_000 {
        for e in client.poll(t) {
            match e {
                Event::StreamChunk { message_seq, reply, .. } => {
                    chunks.push((message_seq, reply));
                }
                Event::StreamCompleted { .. } => {
                    completed += 1;
                }
                _ => {}
            }
        }
        for e in server.poll(t) {
            let _ = e;
        }
        t += 20;
        if completed > 0 {
            break;
        }
        std::thread::yield_now();
    }
    (chunks, completed)
}

/// A 200 KiB reply body leaves as exactly 4 fragment datagrams
/// (63 KiB x 3 + an 11 264-byte tail) and arrives as one chunk with
/// the full body (protocol.md, section 8.2).
#[test]
fn a_200_kib_body_round_trips_as_four_fragments_and_one_chunk() {
    let (mut server, addr, server_slot) = pattern_server();
    let body_len = 200 * 1024;
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(client_bearer.local_addr());
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), addr);
    support::drive_handshake(&mut client, &mut server);
    client.submit_stream(0x10, 0, 0, &body_len.to_string().into_bytes(), 60_000, 0).unwrap();

    let before = server.sent_packets();
    let (chunks, completed) = drive_until_completed(&mut server, &mut client);
    // The repair bitmap counts 16 KiB steps (REVIEW.md R1 step 4,
    // decision D6). The 11 264-byte tail shares step 11 with fragment
    // 2, and while the tail is still unsent (the window holds it)
    // step 11 is clear in every report -- but a clear step with an
    // UNSENT piece is the server's own pause, not loss, so nothing is
    // re-sent for it: with no loss every fragment leaves exactly once.
    assert_eq!(server.sent_packets() - before, 4, "four fragment datagrams");
    assert_eq!(server.data_sent(), 4, "each of the four fragments left once as a first send");
    assert_eq!(server.repairs_sent(), 0, "no loss: no step is re-sent");
    assert_eq!(chunks.len(), 1, "one chunk for the one-message stream");
    let (seq, reply) = &chunks[0];
    assert_eq!(*seq, 1);
    match reply {
        Reply::Ok { body } => assert_eq!(*body, patterned_body(body_len), "the full body"),
        other => panic!("expected Ok chunk, got {other:?}"),
    }
    assert_eq!(completed, 1);
}

/// A 1 MiB reply body leaves as exactly 17 fragment datagrams (the
/// shape that sizes the unit at the loopback frame; 745 fragments at
/// the Ethernet one) and arrives whole.
#[test]
fn a_1_mib_body_round_trips_as_seventeen_fragments() {
    let (mut server, addr, server_slot) = pattern_server();
    let body_len = UNIT_BYTES;
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(client_bearer.local_addr());
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), addr);
    support::drive_handshake(&mut client, &mut server);
    client.submit_stream(0x10, 0, 0, &body_len.to_string().into_bytes(), 60_000, 0).unwrap();

    let before = server.sent_packets();
    let (chunks, completed) = drive_until_completed(&mut server, &mut client);
    // The repair bitmap counts 16 KiB steps (REVIEW.md R1 step 4,
    // decision D6). With a two-frame window the reports that free the
    // window catch the unit in flight many times; each report has the
    // step straddling the frontier clear, because its tail bytes are
    // not sent yet. A clear step with an UNSENT piece is the server's
    // own pause, not loss, so nothing is re-sent for it: with no loss
    // every fragment leaves exactly once.
    assert_eq!(server.sent_packets() - before, 17, "1 MiB is 17 fragments of 63 KiB");
    assert_eq!(server.data_sent(), 17, "1 MiB is 17 fragments of 63 KiB, each sent once");
    assert_eq!(server.repairs_sent(), 0, "no loss: no step is re-sent");
    assert_eq!(chunks.len(), 1);
    let (seq, reply) = &chunks[0];
    assert_eq!(*seq, 1);
    match reply {
        Reply::Ok { body } => assert_eq!(*body, patterned_body(body_len)),
        other => panic!("expected Ok chunk, got {other:?}"),
    }
    assert_eq!(completed, 1);
}

/// A body above `UNIT_BYTES` is refused whole: exactly one datagram
/// leaves, the client sees one TOO_LARGE error chunk and the stream
/// completes (protocol.md, section 8.2).
#[test]
fn a_unit_over_unit_bytes_is_refused_as_too_large() {
    let (mut server, addr, server_slot) = pattern_server();
    let body_len = UNIT_BYTES + 1;
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(client_bearer.local_addr());
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), addr);
    support::drive_handshake(&mut client, &mut server);
    // Submit at the drive's start time (t=1000): submitting at t=0
    // makes the entry instantly PTO-stale and the retransmit would
    // legitimately re-refuse before the first refusal lands.
    client.submit_stream(0x10, 0, 0, &body_len.to_string().into_bytes(), 60_000, 1000).unwrap();

    let before = server.sent_packets();
    let (chunks, completed) = drive_until_completed(&mut server, &mut client);
    assert_eq!(server.sent_packets() - before, 1, "only the refusal leaves");
    assert_eq!(chunks.len(), 1, "one chunk: the refusal");
    let (seq, reply) = &chunks[0];
    assert_eq!(*seq, 1);
    match reply {
        Reply::Err { code, .. } => assert_eq!(*code, CODE_TOO_LARGE),
        other => panic!("expected the TOO_LARGE refusal, got {other:?}"),
    }
    assert_eq!(completed, 1);
}

/// With a two-fragment bulk byte window a four-fragment unit still
/// completes: the first server turn sends exactly two fragments, the
/// client's reports free them, and two more follow -- four datagrams
/// in total, one chunk with the full body, one completion
/// (protocol.md, section 8.2).
#[test]
fn a_four_fragment_unit_completes_on_a_two_frame_window() {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.set_limits(shinkansen::config::Limits {
        window_bytes_blk: 2 * (shinkansen::config::FRAME_BYTES_BLK + 72),
        ..shinkansen::config::Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            vec![Reply::chunk(patterned_body(n))]
        }
    )));
    let body_len = 200 * 1024;
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(client_bearer.local_addr());
    let mut client = Session::client(client_bearer, Budget::new(2, 65536), addr);
    support::drive_handshake(&mut client, &mut server);
    client.submit_stream(0x10, 0, 0, &body_len.to_string().into_bytes(), 60_000, 0).unwrap();
    // Outside-poll submits leave at the next poll boundary.
    let _ = client.poll(0);

    let before = server.sent_packets();
    // One server turn: the window of two frames lets exactly two
    // fragment datagrams out, not the whole unit.
    std::thread::sleep(std::time::Duration::from_millis(50));
    let _ = server.poll(0);
    assert_eq!(server.sent_packets() - before, 2, "two fragments per turn");

    let (chunks, completed) = drive_until_completed(&mut server, &mut client);
    // The repair bitmap counts 16 KiB steps (REVIEW.md R1 step 4,
    // decision D6). The reports that free the window see the step the
    // unsent tail shares with fragment 3 clear; a clear step with an
    // UNSENT piece is the server's own pause, not loss, so nothing is
    // re-sent for it: with no loss every fragment leaves exactly once.
    assert_eq!(server.sent_packets() - before, 4, "all four fragments left, paced");
    assert_eq!(server.data_sent(), 4, "each of the four fragments left once as a first send");
    assert_eq!(server.repairs_sent(), 0, "no loss: no step is re-sent");
    assert_eq!(chunks.len(), 1);
    match &chunks[0].1 {
        Reply::Ok { body } => assert_eq!(*body, patterned_body(body_len)),
        other => panic!("expected Ok chunk, got {other:?}"),
    }
    assert_eq!(completed, 1);
}

// ---- fair pump at fragment granularity (design.md, N18) ----------------------

/// A bearer that records the request id of every datagram it sends, so
/// a test can assert the ORDER the server put fragments on the wire.
struct RecordingTransport {
    inner: SimBearer,
    sent_ids: std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
}

impl Bearer for RecordingTransport {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        // datagram: header, 17-byte frame header, then the reply
        // header whose request id sits at 3..19. The header length is
        // read from the crate so the offset cannot drift from the wire.
        const OFF: usize = shinkansen::rpc::header::HEADER_LEN + 17 + 3;
        if bytes.len() >= OFF + 16 {
            let mut b = [0u8; 16];
            b.copy_from_slice(&bytes[OFF..OFF + 16]);
            self.sent_ids.lock().unwrap().push(u64::from_le_bytes(b[..8].try_into().unwrap()));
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

/// A raw streaming request with the given payload, from `raw` to
/// `addr` (no client session: the test drives only the server).
fn send_streaming_request_on(
    raw: &mut SimBearer,
    addr: &u32,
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
/// n_units` of `request_id`, from `raw` to `addr` (the raw stand-in
/// for the client grants the server's units; protocol.md, section 8.3).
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

/// Two raw clients each request a 2-fragment body (127 KiB): the
/// recorded wire order alternates A, B, A, B -- streams interleave at
/// FRAGMENT granularity, so one stream cannot send unit 1 and unit 2
/// back to back (protocol.md, section 8.2).
#[test]
fn two_streams_interleave_fragment_by_fragment() {
    let net = support::sim::SimNet::shared();
    let addr: u32 = 20;
    let inner = SimBearer::new(&net, addr);
    let sent_ids = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut server = Session::server(
        RecordingTransport {
            inner,
            sent_ids: sent_ids.clone(),
        },
        Budget::new(64, 65536),
    );
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            vec![Reply::chunk(patterned_body(n))]
        }
    )));
    let mut a = SimBearer::new(&net, 30);
    send_streaming_request_on(&mut a, &addr, 0x1_0000_0000, b"127000", 1);
    send_grant_from(&mut a, &addr, 0x1_0000_0000, 1, 16);
    let mut b = SimBearer::new(&net, 31);
    send_streaming_request_on(&mut b, &addr, 0x2_0000_0000, b"127000", 2);
    send_grant_from(&mut b, &addr, 0x2_0000_0000, 1, 16);
    // One poll drains one turn of the pump per outbox: exactly one
    // fragment per stream.
    let _ = server.poll(0);

    let ids = sent_ids.lock().unwrap().clone();
    assert_eq!(ids.len(), 4, "two fragments per stream");
    assert_eq!(&ids[..2], &[0x1_0000_0000, 0x2_0000_0000], "A then B");
    assert_eq!(&ids[2..], &[0x1_0000_0000, 0x2_0000_0000], "A then B again, not A, A");
}
