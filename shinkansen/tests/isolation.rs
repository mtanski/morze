//! Class isolation on the wire (design.md, N18): a server on a
//! `DualBearer` sends streaming messages from its bulk socket and
//! everything else from its latency socket, so a bulk stream never
//! queues in front of a small reply in one socket buffer. Clients need
//! nothing: they send to the latency port and accept replies from
//! either, because a session keys replies by request id.

mod support;

use shinkansen::bearer::{BatchIoUring, DualBearer};
use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::rpc_op;
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

fn server(
    window: usize,
    _lat_slot: Arc<Mutex<Option<SocketAddr>>>,
    _blk_slot: Arc<Mutex<Option<SocketAddr>>>,
) -> (Session<DualBearer<BatchIoUring, BatchIoUring>>, SocketAddr, SocketAddr) {
    let lat = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let blk = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let lat_addr = lat.local_addr();
    let blk_addr = blk.local_addr();
    let mut server = Session::server(DualBearer::new(lat, blk), Budget::new(window, 4096));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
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
    assert_ne!(lat_addr, blk_addr, "two sockets, two ports");
    (server, lat_addr, blk_addr)
}

/// Read datagrams from `raw` until `n` arrived, with their source
/// addresses; gives up after a bounded number of polls.
fn receive_from(raw: &mut BatchIoUring, n: usize) -> Vec<SocketAddr> {
    let mut buf = [0u8; 65536];
    let mut sources = Vec::new();
    for _ in 0..200 {
        while let Some((len, src)) = raw.poll_recv(&mut buf).unwrap() {
            assert!(len > 0);
            // N24: LIMIT frames (type 14 at offset 5) are control,
            // not data arrivals -- the socket class check below would
            // see them on the wrong socket.
            if len > 5 && buf[5] == shinkansen::rpc::frame::FRAME_TYPE_LIMIT {
                continue;
            }
            sources.push(src);
        }
        if sources.len() >= n {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    sources
}

/// Build a request datagram by hand (a raw client, so its replies'
/// source addresses are visible).
fn request_datagram(op: u8, request_id: u64, payload: &[u8], packet_number: u64) -> Vec<u8> {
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
    datagram
}

/// A GRANT datagram granting units `first_unit .. first_unit +
/// n_units` of `request_id`, sent to `addr` (the raw client grants
/// the server's stream units; protocol.md, section 8.3 -- the server sends
/// nothing for a stream that has no grant).
fn grant_datagram(request_id: u64, first_unit: u32, n_units: u16) -> Vec<u8> {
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
    datagram
}

/// Small replies leave from the latency port; streaming messages from
/// the bulk port; both reach a client that only knows the latency
/// port.
#[test]
fn small_replies_and_stream_messages_leave_from_different_sockets() {
    let lat_slot = Arc::new(Mutex::new(None));
    let blk_slot = Arc::new(Mutex::new(None));
    let (mut server, lat_addr, _blk_addr) = server(16, lat_slot.clone(), blk_slot.clone());
    // One raw peer socket for both classes (RecvMulti carries no
    // source address, so socket-of-arrival from a single raw socket
    // cannot distinguish classes -- routing is proven instead by
    // the server bearers' own sent counters).
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let raw_addr = raw.local_addr();
    *lat_slot.lock().unwrap() = Some(raw_addr);
    *blk_slot.lock().unwrap() = Some(raw_addr);

    // A small RPC: the reply leaves from the latency socket. Ids are
    // (session 1, seq) sequential: seq 0 first, then seq 1.
    raw.send(&request_datagram(0x01, 0x1_0000_0000, b"ping", 1), &lat_addr)
        .unwrap();
    let _ = server.poll(0);
    let sources = receive_from(&mut raw, 1);
    assert_eq!(sources.len(), 1);
    assert_eq!(
        server.bearer_ref().lat().sent_packets(),
        1,
        "a small reply leaves on the latency socket (the first LIMIT \
         waits for the peer's second poll: the adjust runs before \
         door admission creates the peer's state)"
    );
    assert_eq!(server.bearer_ref().blk().sent_packets(), 0);

    // A stream of 3, sent to the latency port like any request: its
    // messages leave from the bulk socket. The grant rides the
    // latency path too.
    raw.send(&request_datagram(0x10, 0x1_0000_0001, b"3", 2), &lat_addr)
        .unwrap();
    raw.send(&grant_datagram(0x1_0000_0001, 1, 16), &lat_addr)
        .unwrap();
    let _ = server.poll(0);
    let sources = receive_from(&mut raw, 3);
    assert_eq!(sources.len(), 3, "three stream messages");
    assert_eq!(
        server.bearer_ref().blk().sent_packets(),
        3,
        "stream messages leave on the bulk socket"
    );
    assert_eq!(
        server.bearer_ref().lat().sent_packets(),
        2,
        "and the latency socket carried only the small reply (+ LIMIT)"
    );
}

/// A session client works unchanged against a dual-socket server: it
/// sends to the latency port and takes the stream from the bulk one,
/// because replies are keyed by request id, never by source address.
#[test]
fn a_session_client_needs_nothing() {
    let lat_slot = Arc::new(Mutex::new(None));
    let blk_slot = Arc::new(Mutex::new(None));
    let (mut server, lat_addr, _blk_addr) = server(16, lat_slot.clone(), blk_slot.clone());
    let client_bearer =
        BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let client_addr = client_bearer.local_addr();
    *lat_slot.lock().unwrap() = Some(client_addr);
    *blk_slot.lock().unwrap() = Some(client_addr);
    let mut client = Session::client(client_bearer, Budget::new(8, 4096), lat_addr);
    support::drive_handshake(&mut client, &mut server);

    let id = client.submit_stream(0x10, 0, 0, b"4", 60_000, 0).unwrap();
    let mut chunks = 0;
    let mut completed = None;
    for _ in 0..64 {
        let _ = server.poll(0);
        for e in client.poll(0) {
            match e {
                Event::StreamChunk { request_id, .. } if request_id == id => chunks += 1,
                Event::StreamCompleted {
                    request_id, delivered, ..
                } if request_id == id => completed = Some(delivered),
                _ => {}
            }
        }
        if completed.is_some() {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(chunks, 4);
    assert_eq!(completed, Some(4));
}
