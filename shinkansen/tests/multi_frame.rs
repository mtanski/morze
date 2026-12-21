//! Unit fragmentation (protocol.md, section 8.2): a streaming unit (one
//! reply message) arrives as several DATA frames, each carrying the
//! 19-byte reply header; the client reassembles by offset and
//! delivers once. Malformed fragments (past the unit bound, FIRST off
//! zero, LAST without UNIT_END) are counted, not delivered and not
//! acked.

mod support;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::Session;
use shinkansen::config::UNIT_BYTES;
use shinkansen::rpc::dispatch::{Event, Reply, STATUS_OK};
use shinkansen::rpc::header::CLASS_BLK;
use shinkansen::rpc::{Frame, Header, HeaderSpec, VER};
use shinkansen::transport::Budget;
use std::net::SocketAddr;

/// One DATA frame carrying a streaming reply fragment: the reply
/// header (status, code, request id) then `body`, at `offset` in the
/// unit's body, sent to the client from the raw "server" socket.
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
    shinkansen::rpc::codec::encode_frame(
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

/// Answer a client's HELLO on the raw socket with a HELLO_ACK
/// assigning `session_id` (the raw harness has no server session
/// to do it; packets are hand-built like `reply_fragment`).
fn answer_hello(raw: &mut BatchIoUring, to: &SocketAddr, session_id: u64) {
    let mut buf = [0u8; 65536];
    loop {
        if let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
            let (h, _) = shinkansen::rpc::wire::decode_datagram(&buf[..n]).unwrap();
            assert_eq!(h.type_, shinkansen::rpc::FRAME_TYPE_HELLO, "client opens with HELLO");
            break;
        }
        std::thread::yield_now();
    }
    let mut frame_body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &Frame::HelloAck {
            session_id,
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
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: shinkansen::rpc::FRAME_TYPE_HELLO_ACK,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id,
        packet_number: 900,
    });
    let mut datagram = Vec::new();
    shinkansen::rpc::wire::encode_datagram(&header, &frame_body, &mut datagram);
    raw.send(&datagram, to).unwrap();
}

/// A client bound to an ephemeral port with one submitted stream (so
/// the `receiving` state exists), plus the raw "server" socket that
/// answers it. The stream's minted request id comes back: the raw
/// fragments below are routed to the stream by that id.
fn streaming_client() -> (Session<BatchIoUring>, BatchIoUring, u64) {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let mut raw = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let raw_addr = raw.local_addr();
    let mut client = Session::client(bearer, Budget::new(64, 4096), raw_addr);
    // Handshake against the raw peer by hand: first poll sends
    // HELLO; answer HELLO_ACK(session 1) so the submit below mints
    // under the session the crafted fragments carry.
    let client_addr = client.bearer_ref().local_addr();
    let _ = client.poll(0);
    answer_hello(&mut raw, &client_addr, 1);
    let _ = client.poll(0);
    assert!(client.established(), "hand-built HELLO_ACK establishes the client");
    let request_id = client.submit_stream(0x10, 0, 0, b"2", 60_000, 0).unwrap();
    // Outside-poll submits leave at the next poll boundary; flush
    // now so the raw peer sees the request (tests read the source
    // address off it).
    let _ = client.poll(0);
    (client, raw, request_id)
}

/// Drain every pending event, returning (chunks as (seq, body),
/// completion count).
fn drain(client: &mut Session<BatchIoUring>) -> (Vec<(u32, bytes::Bytes)>, usize) {
    let mut chunks = Vec::new();
    let mut completed = 0;
    for _ in 0..64 {
        for e in client.poll(0) {
            match e {
                Event::StreamChunk {
                    message_seq,
                    reply: Reply::Ok { body },
                    ..
                } => chunks.push((message_seq, body)),
                Event::StreamCompleted { .. } => completed += 1,
                _ => {}
            }
        }
        if !chunks.is_empty() || completed > 0 {
            break;
        }
        std::thread::yield_now();
    }
    (chunks, completed)
}

const FIRST: u8 = 0x01;
const LAST: u8 = 0x02;
const UNIT_END: u8 = 0x04;

/// A two-fragment unit arriving reversed delivers once, joined in
/// offset order; the next unit closes the stream (protocol.md, section 8.4).
#[test]
fn a_two_fragment_unit_arriving_reversed_delivers_once() {
    let (mut client, mut raw, request_id) = streaming_client();
    let client_addr = {
        // local_addr was taken inside streaming_client; re-derive by
        // asking the client's bearer through a poll-free path: send
        // the fragments to the address the submit went out from. The
        // raw socket receives the client's request datagram on its
        // first poll, so read the source off it.
        let mut buf = [0u8; 65536];
        loop {
            if let Ok(Some((_, src))) = raw.poll_recv(&mut buf) {
                break src;
            }
            std::thread::yield_now();
        }
    };

    // Unit 1: FIRST at 0, UNIT_END at 2 -- sent in reverse order.
    reply_fragment(&mut raw, &client_addr, 1, request_id, 1, 2, UNIT_END, b"CD");
    let (chunks, completed) = drain(&mut client);
    assert!(chunks.is_empty(), "the tail fragment alone delivers nothing");
    assert_eq!(completed, 0);

    reply_fragment(&mut raw, &client_addr, 2, request_id, 1, 0, FIRST, b"AB");
    let (chunks, completed) = drain(&mut client);
    assert_eq!(
        chunks,
        vec![(1, bytes::Bytes::from_static(b"ABCD"))],
        "one chunk, joined in offset order"
    );
    assert_eq!(completed, 0, "no LAST yet: the stream stays open");

    // Unit 2: one fragment carrying FIRST | UNIT_END | LAST.
    reply_fragment(
        &mut raw,
        &client_addr,
        3,
        request_id,
        2,
        0,
        FIRST | UNIT_END | LAST,
        b"E",
    );
    let (chunks, completed) = drain(&mut client);
    assert_eq!(chunks, vec![(2, bytes::Bytes::from_static(b"E"))]);
    assert_eq!(completed, 1, "LAST delivered: the stream completes");
}

/// A three-fragment unit with the middle one missing delivers
/// nothing; it delivers exactly once when the middle fragment lands
/// (protocol.md, section 8.4).
#[test]
fn a_three_fragment_unit_delivers_only_when_the_middle_one_arrives() {
    let (mut client, mut raw, request_id) = streaming_client();
    let client_addr = {
        let mut buf = [0u8; 65536];
        loop {
            if let Ok(Some((_, src))) = raw.poll_recv(&mut buf) {
                break src;
            }
            std::thread::yield_now();
        }
    };

    reply_fragment(&mut raw, &client_addr, 1, request_id, 1, 0, FIRST, b"AB");
    let (chunks, _) = drain(&mut client);
    assert!(chunks.is_empty(), "the head alone delivers nothing");

    reply_fragment(&mut raw, &client_addr, 2, request_id, 1, 4, UNIT_END, b"EF");
    let (chunks, _) = drain(&mut client);
    assert!(chunks.is_empty(), "head + tail with a hole delivers nothing");

    reply_fragment(&mut raw, &client_addr, 3, request_id, 1, 2, 0, b"CD");
    let (chunks, completed) = drain(&mut client);
    assert_eq!(chunks, vec![(1, bytes::Bytes::from_static(b"ABCDEF"))], "delivered once, whole");
    assert_eq!(completed, 0, "the unit carried no LAST");
}

/// A fragment whose `offset + body` lands past UNIT_BYTES is
/// malformed: counted, not delivered, not acked (protocol.md, section 8.2).
#[test]
fn a_fragment_past_the_unit_bound_is_malformed() {
    let (mut client, mut raw, request_id) = streaming_client();
    let client_addr = {
        let mut buf = [0u8; 65536];
        loop {
            if let Ok(Some((_, src))) = raw.poll_recv(&mut buf) {
                break src;
            }
            std::thread::yield_now();
        }
    };

    reply_fragment(&mut raw, &client_addr, 1, request_id, 1, 0, FIRST, b"AB");
    let before = client.malformed();
    reply_fragment(
        &mut raw,
        &client_addr,
        2,
        request_id,
        1,
        UNIT_BYTES as u32,
        UNIT_END,
        b"X",
    );
    let (chunks, _) = drain(&mut client);
    assert_eq!(client.malformed(), before + 1, "the oversized fragment counts");
    assert!(chunks.is_empty(), "nothing is delivered from it");
}

/// FIRST with a non-zero offset is malformed (protocol.md, section 8.2).
#[test]
fn a_first_fragment_with_a_nonzero_offset_is_malformed() {
    let (mut client, mut raw, request_id) = streaming_client();
    let client_addr = {
        let mut buf = [0u8; 65536];
        loop {
            if let Ok(Some((_, src))) = raw.poll_recv(&mut buf) {
                break src;
            }
            std::thread::yield_now();
        }
    };

    reply_fragment(&mut raw, &client_addr, 1, request_id, 1, 0, FIRST, b"AB");
    let before = client.malformed();
    reply_fragment(&mut raw, &client_addr, 2, request_id, 2, 2, FIRST, b"X");
    let (chunks, _) = drain(&mut client);
    assert_eq!(client.malformed(), before + 1);
    assert!(chunks.is_empty());
}

/// LAST without UNIT_END is malformed (protocol.md, section 8.2): the stream's end must sit
/// on a unit's last fragment.
#[test]
fn a_last_fragment_without_unit_end_is_malformed() {
    let (mut client, mut raw, request_id) = streaming_client();
    let client_addr = {
        let mut buf = [0u8; 65536];
        loop {
            if let Ok(Some((_, src))) = raw.poll_recv(&mut buf) {
                break src;
            }
            std::thread::yield_now();
        }
    };

    reply_fragment(&mut raw, &client_addr, 1, request_id, 1, 0, FIRST, b"AB");
    let before = client.malformed();
    reply_fragment(&mut raw, &client_addr, 2, request_id, 2, 0, FIRST | LAST, b"X");
    let (chunks, completed) = drain(&mut client);
    assert_eq!(client.malformed(), before + 1);
    assert!(chunks.is_empty(), "the bad fragment is not delivered");
    assert_eq!(completed, 0, "and the stream does not finish on it");
}

/// The real server marks every message FIRST | UNIT_END (LAST on the
/// final one): three single-fragment units arrive as three chunks in
/// order (protocol.md, section 8.2).
#[test]
fn the_server_marks_every_message_with_unit_end() {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let _client_addr = client_bearer.local_addr();
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "list",
        |_req: &shinkansen::rpc::Request<'_>| {
            vec![
                Reply::chunk(b"one".to_vec()),
                Reply::chunk(b"two".to_vec()),
                Reply::chunk(b"three".to_vec()),
            ]
        }
    )));

    let mut client = Session::client(client_bearer, Budget::new(64, 4096), addr);
    support::drive_handshake(&mut client, &mut server);
    client.submit_stream(0x10, 0, 0, b"2", 60_000, 0).unwrap();

    let mut chunks = Vec::new();
    let mut completed = 0;
    for _ in 0..64 {
        let _ = server.poll(0);
        for e in client.poll(0) {
            match e {
                Event::StreamChunk {
                    message_seq,
                    reply: Reply::Ok { body },
                    ..
                } => chunks.push((message_seq, body)),
                Event::StreamCompleted { delivered, .. } => {
                    completed += 1;
                    assert_eq!(delivered, 3);
                }
                _ => {}
            }
        }
        if completed > 0 {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(
        chunks,
        vec![
            (1, bytes::Bytes::from_static(b"one")),
            (2, bytes::Bytes::from_static(b"two")),
            (3, bytes::Bytes::from_static(b"three")),
        ],
        "three units arrive in order, one chunk each"
    );
    assert_eq!(completed, 1);
}
