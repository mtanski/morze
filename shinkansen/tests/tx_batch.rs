//! The TX outbox (chunk B2): one `send_batch` per poll round. The
//! session queues every datagram a round produces and hands the round
//! to the bearer as ONE batch; outside `poll` the public submit paths
//! still hit the wire immediately; a batch the kernel refuses is wire
//! loss -- the recovery machinery owns it, not the session.
//!
//! `RecordingBearer` records each `send_batch` as one entry, so the
//! batch boundary and the production order are directly observable.
//! The bearer is shared with the test through an `Arc` (the session
//! owns one clone; the handle stays outside), and incoming datagrams
//! are injected through the shared inbox, so a whole exchange runs
//! without sockets and every round's batch is exact.

use shinkansen::bearer::Bearer;
use shinkansen::client::session::{Session, SubmitError};
use shinkansen::rpc::codec::encode_frame;
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::rpc::frame::{Frame, FRAME_TYPE_DATA};
use shinkansen::rpc::header::{Header, HeaderSpec, HEADER_LEN, VER};
use shinkansen::rpc::request::RequestHeader;
use shinkansen::rpc::wire::encode_datagram;
use shinkansen::rpc_op;
use shinkansen::Limits;
use shinkansen::streaming_op;
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

/// The observed state, shared between the session's bearer and the
/// test's handle.
type RecordedBatch = Vec<(SocketAddr, Vec<u8>)>;

#[derive(Default)]
struct Shared {
    /// One entry per `send_batch` call: the datagrams in the order
    /// the session queued them, each as (peer, owned bytes). The bool
    /// is whether the kernel ACCEPTED the batch (`Ok(len)`): a batch
    /// under `fail_all` reports `Ok(0)` and never crosses the wire.
    batches: Vec<(bool, RecordedBatch)>,
    /// Datagrams the test feeds for the session's next `poll_recv`,
    /// as (source, datagram).
    inbox: std::collections::VecDeque<(SocketAddr, Vec<u8>)>,
    /// When set, every batch reports `Ok(0)`: the kernel queue
    /// refused the whole batch, the exact shape a full socket buffer
    /// produces (a count, never an `Err`).
    fail_all: bool,
    /// When set, every batch reports `Err(InvalidInput)`: what the
    /// ring bearer returns for an oversize datagram -- a caller bug,
    /// neither a count nor backpressure. Recorded as a refused,
    /// EMPTY batch (nothing was offered the wire).
    err_all: bool,
    /// When set, `send_batch` accepts exactly this many datagrams
    /// (`Ok(partial_at)`) and the rest are refused: the mid-batch
    /// EAGAIN shape the R1 tail-requeue semantics are about. The
    /// accepted prefix is recorded; the refused tail is not.
    partial_at: Option<usize>,
}

struct RecordingBearer {
    shared: Arc<Mutex<Shared>>,
    max_packet: usize,
}

impl RecordingBearer {
    fn new(max_packet: usize) -> (Self, Arc<Mutex<Shared>>) {
        let shared = Arc::new(Mutex::new(Shared::default()));
        (
            Self {
                shared: Arc::clone(&shared),
                max_packet,
            },
            shared,
        )
    }
}

impl Bearer for RecordingBearer {
    type Peer = SocketAddr;

    fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> std::io::Result<usize> {
        // The session never calls `send` any more (chunk B2): every
        // path queues and flushes through `send_batch`. Record a
        // one-datagram batch so a regression here is visible, not
        // silent.
        let accepted = !self.shared.lock().unwrap().fail_all;
        self.shared
            .lock()
            .unwrap()
            .batches
            .push((accepted, vec![(*peer, bytes.to_vec())]));
        Ok(bytes.len())
    }

    fn send_batch(&mut self, batch: &[(SocketAddr, &[u8])]) -> std::io::Result<usize> {
        let mut shared = self.shared.lock().unwrap();
        if shared.err_all {
            shared.batches.push((false, Vec::new()));
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "datagram exceeds the UDP payload limit",
            ));
        }
        let accepted = !shared.fail_all;
        // The mid-batch shape: the kernel takes the prefix and stops.
        let taken = if accepted {
            shared.partial_at.unwrap_or(batch.len())
        } else {
            0
        };
        let recorded = batch
            .iter()
            .take(taken)
            .map(|(peer, bytes)| (*peer, bytes.to_vec()))
            .collect();
        shared.batches.push((taken > 0, recorded));
        Ok(taken)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, SocketAddr)>> {
        let mut shared = self.shared.lock().unwrap();
        match shared.inbox.pop_front() {
            Some((from, datagram)) => {
                if datagram.len() > buf.len() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "datagram does not fit the receive buffer",
                    ));
                }
                buf[..datagram.len()].copy_from_slice(&datagram);
                Ok(Some((datagram.len(), from)))
            }
            None => Ok(None),
        }
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        shinkansen::bearer::Capabilities {
            max_packet: self.max_packet,
            ..shinkansen::bearer::Capabilities::default()
        }
    }

    fn sent_packets(&self) -> usize {
        self.shared
            .lock()
            .unwrap()
            .batches
            .iter()
            .filter(|(accepted, _)| *accepted)
            .map(|(_, b)| b.len())
            .sum()
    }

    fn received_packets(&self) -> usize {
        0
    }
}

/// A small-RPC request datagram, hand-rolled: exactly what
/// `RequestHeader` + one FIRST|LAST DATA frame produce.
fn request_datagram(op: u8, request_id: u64, payload: &[u8], packet_number: u64) -> Vec<u8> {
    let hdr = RequestHeader::new(op, 0, 0, request_id, 60_000, payload.len() as u32, [0u8; 16]);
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
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: 1,
        packet_number,
    });
    let mut datagram = Vec::with_capacity(HEADER_LEN + body.len());
    encode_datagram(&header, &body, &mut datagram);
    datagram
}

/// The request id a reply names: the reply message starts after the
/// datagram header AND the 17-byte DATA frame header (stream_id 4,
/// message_seq 4, offset 4, length 4, flags 1); the reply header is
/// status 1, code 2, then the request id.
fn reply_request_id(datagram: &[u8]) -> u64 {
    const FRAME_HDR: usize = 17;
    // The reply id shrank to 8 bytes: session(4) seq(4) at offset 3.
    u64::from_le_bytes(
        datagram[HEADER_LEN + FRAME_HDR + 3..HEADER_LEN + FRAME_HDR + 11]
            .try_into()
            .unwrap(),
    )
}

/// One poll of each side, sharing a clock. Recorded batches are
/// shuttled into the peer's inbox before each poll (delivery in
/// production order, stamped with the true source address), so the
/// exchange runs over the recorded wire.
#[allow(clippy::type_complexity)]
fn round(
    server: (&mut Session<RecordingBearer>, &Arc<Mutex<Shared>>),
    client: (&mut Session<RecordingBearer>, &Arc<Mutex<Shared>>),
    server_addr: SocketAddr,
    client_addr: SocketAddr,
    now_ms: u64,
) -> Vec<Event> {
    let (session, server_shared) = server;
    let (client_session, client_shared) = client;
    {
        // Flush the client's between-poll submits into batches
        // first: outside-poll sends leave at the next poll boundary
        // (queue_send no longer flushes per submit).
        let _ = client_session.poll(now_ms);
        // The server's outgoing datagrams arrive at the client FROM
        // the server. A batch the kernel refused (accepted = false)
        // never crossed the wire: it is dropped, like wire loss.
        let drained: Vec<Vec<u8>> = server_shared
            .lock()
            .unwrap()
            .batches
            .drain(..)
            .filter(|(accepted, _)| *accepted)
            .flat_map(|(_, b)| b.into_iter().map(|(_, d)| d))
            .collect();
        let mut c = client_shared.lock().unwrap();
        for datagram in drained {
            c.inbox.push_back((server_addr, datagram));
        }
    }
    {
        // The client's outgoing datagrams arrive at the server FROM
        // the client. Refused batches are dropped the same way.
        let drained: Vec<Vec<u8>> = client_shared
            .lock()
            .unwrap()
            .batches
            .drain(..)
            .filter(|(accepted, _)| *accepted)
            .flat_map(|(_, b)| b.into_iter().map(|(_, d)| d))
            .collect();
        let mut s = server_shared.lock().unwrap();
        for datagram in drained {
            s.inbox.push_back((client_addr, datagram));
        }
    }
    session.poll(now_ms);
    client_session.poll(now_ms)
}

/// ONE poll round that produces several datagrams leaves as ONE
/// `send_batch`, holding the round's datagrams in production order,
/// and the outbox is empty after the poll (the next round starts
/// clean).
///
/// The round under the lens is the server's: TWO requests sit in its
/// inbox, one poll drains both and dispatches both, so the round
/// produces two reply datagrams -- and they must leave as one batch.
/// The exchange is then driven to completion over the batched wire,
/// and the client's own natural multi-datagram round (a streaming
/// delivery's CREDIT + re-GRANT pair) is asserted to leave as one
/// batch too.
#[test]
fn one_send_batch_per_poll_round() {
    let client_addr: SocketAddr = "127.0.0.1:65001".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65002".parse().unwrap();

    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(rpc_op!(
        0x11,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
    server.add_handler(Box::new(streaming_op!(
        0x10,
        "list",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));

    // Two requests arrive before the server's poll: both are
    // dispatched in that one poll, so the round's TX is 2 datagrams.
    {
        let mut s = server_shared.lock().unwrap();
        s.inbox
            .push_back((client_addr, request_datagram(0x11, 0xAB01, b"1", 1)));
        s.inbox
            .push_back((client_addr, request_datagram(0x11, 0xAB02, b"2", 2)));
    }

    // One server poll: drains BOTH requests and must flush ONE batch.
    server.poll(1000);
    let server_batches: Vec<Vec<(SocketAddr, Vec<u8>)>> = server_shared
        .lock()
        .unwrap()
        .batches
        .drain(..)
        .map(|(_, b)| b)
        .collect();
    assert_eq!(
        server_batches.len(),
        1,
        "one poll round = exactly one send_batch"
    );
    // The round produced the two reply datagrams PLUS possibly an
    // N24 LIMIT frame (the two arriving requests bumped the measured
    // queue fill over a policy step on this small-buffer test). The
    // replies are what the batching contract is about; separate them.
    let replies: Vec<&(SocketAddr, Vec<u8>)> = server_batches[0]
        .iter()
        .filter(|(_, d)| {
            d.len() > 5 && d[5] != shinkansen::rpc::frame::FRAME_TYPE_LIMIT
        })
        .collect();
    assert_eq!(
        replies.len(),
        2,
        "the round produced two reply datagrams (two requests dispatched)"
    );
    assert!(
        server_batches[0]
            .iter()
            .all(|(peer, _)| *peer == client_addr),
        "every datagram is addressed to the requesting peer"
    );
    // Production order: replies follow the requests' arrival order.
    assert_eq!(
        reply_request_id(&replies[0].1),
        0xAB01,
        "the first reply answers the first request"
    );
    assert_eq!(
        reply_request_id(&replies[1].1),
        0xAB02,
        "the second reply answers the second request"
    );

    // The outbox is empty after the poll: the next round starts
    // clean. A poll that sends nothing records NO batch.
    server.poll(1020);
    assert!(
        server_shared.lock().unwrap().batches.is_empty(),
        "an idle poll sends nothing and records no batch"
    );

    // The full exchange completes over the batched wire: a streaming
    // submit (request + grant flushed at submit time), the server's
    // fragments leaving as its rounds' batches, the client's
    // delivery round leaving as one batch, both sides finishing.
    // The stream is TEN chunks under the default 16-unit grant: the
    // NINTH delivery is mid-stream with 8 units outstanding -- exactly
    // grant_len / 2 -- so the re-grant rule fires (protocol.md,
    // section 8.3) and that client round leaves as ONE batch of
    // several datagrams (the piggyback CREDIT, the re-GRANT, and the
    // final CREDIT of the completing stream): the natural
    // multi-datagram client round under batching.
    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);
    // Handshake first via the round shuttle (HELLO/ACK cross;
    // nothing else is in flight yet).
    for _ in 0..10 {
        let _ = round((&mut server, &server_shared), (&mut client, &client_shared), server_addr, client_addr, 1000);
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the shuttle");
    let id = client.submit_stream(0x10, 0, 0, b"10", 60_000, 1000).unwrap();

    let mut client_pair_datagrams = 0usize;
    let mut completed = false;
    for t in 1..64u64 {
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
        // Count the client's largest single round (batch).
        for (_, b) in client_shared.lock().unwrap().batches.iter() {
            client_pair_datagrams = client_pair_datagrams.max(b.len());
        }
        for e in events {
            if let Event::StreamCompleted { request_id, delivered } = e {
                assert_eq!(request_id, id);
                assert_eq!(delivered, 10);
                completed = true;
            }
        }
        if completed {
            break;
        }
    }
    assert!(completed, "the stream completed through the batched exchange");
    assert!(
        client_pair_datagrams >= 2,
        "the client too produced a multi-datagram round, and it left as one batch"
    );
}

/// Sends queued OUTSIDE `poll` (the public submit paths) wait for
/// the next poll boundary: nothing leaves at submit time, and the
/// next poll carries them as ONE batch -- a streaming submit's
/// request and initial grant in a single `send_batch`, in production
/// order. (Before 2026-12-09 each outside-poll send flushed its own
/// batch at submit time: one syscall per datagram on the submit
/// path, measured as the dominant client cost on ring bearers.)
#[test]
fn submit_outside_poll_batches_to_next_poll() {
    let server_addr: SocketAddr = "127.0.0.1:65003".parse().unwrap();
    let (bearer, shared) = RecordingBearer::new(65536);
    let mut client = Session::client(bearer, Budget::new(64, 65536), server_addr);

    // Handshake by hand (no server session in this test): poll
    // queues the HELLO (flushed, recorded, undelivered -- the
    // recording bearer has no peer), then a crafted HELLO_ACK in
    // the inbox establishes the client on the next poll. Clear
    // the recorded HELLO batch so the assertions below measure
    // only the submit path they pin.
    let _ = client.poll(0);
    {
        let mut ack_body = Vec::new();
        encode_frame(
            &Frame::HelloAck {
                session_id: 1,
                version: shinkansen::rpc::header::VER,
                features: 0,
                initial_packet_number: 1,
                time: 0,
                reset_token: 0,
                frame_size: 64512,
            },
            &[],
            &mut ack_body,
        );
        let ack_header = Header::new(HeaderSpec {
            ver: VER,
            type_: shinkansen::rpc::frame::FRAME_TYPE_HELLO_ACK,
            flags: 0,
            length: (HEADER_LEN + ack_body.len()) as u32,
            class: 0,
            hlen: 0,
            session_id: 1,
            packet_number: 900,
        });
        let mut datagram = Vec::new();
        encode_datagram(&ack_header, &ack_body, &mut datagram);
        shared.lock().unwrap().inbox.push_back((server_addr, datagram));
    }
    let _ = client.poll(0);
    assert!(client.established(), "hand-built HELLO_ACK establishes the client");
    shared.lock().unwrap().batches.clear();

    assert!(
        shared.lock().unwrap().batches.is_empty(),
        "nothing has been sent before the submit"
    );
    client.submit_small(0x01, 0, 0, b"hi", 5_000, 0, false).unwrap();
    assert!(
        shared.lock().unwrap().batches.is_empty(),
        "the submit alone sends nothing: it waits for the poll boundary"
    );
    let _ = client.poll(0);
    let batches = shared.lock().unwrap().batches.clone();
    assert_eq!(
        batches.len(),
        1,
        "the next poll flushed it, as one batch"
    );
    assert_eq!(batches[0].1.len(), 1, "one datagram: the request");
    assert_eq!(batches[0].1[0].0, server_addr);

    // A streaming submit queues the request AND its initial grant;
    // both leave together in the next poll's single batch.
    shared.lock().unwrap().batches.clear();
    client.submit_stream(0x10, 0, 0, b"2", 5_000, 0).unwrap();
    assert!(
        shared.lock().unwrap().batches.is_empty(),
        "streaming submit also waits for the boundary"
    );
    let _ = client.poll(0);
    let batches = shared.lock().unwrap().batches.clone();
    assert_eq!(
        batches.len(),
        1,
        "one batch at the boundary: request and grant together"
    );
    assert_eq!(batches[0].1.len(), 2, "request then grant, production order");
}

/// A batch the kernel refuses (`Ok(0)` on every round) is wire loss:
/// nothing panics, the session stays consistent (no phantom errors,
/// the request keeps its in-flight entry), and a follow-up round with
/// the queue clear re-sends the silent request -- the timed resend
/// path -- and the exchange completes.
#[test]
fn send_batch_refusal_is_wire_loss() {
    let client_addr: SocketAddr = "127.0.0.1:65004".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65005".parse().unwrap();
    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);

    // Handshake with the wire UP first (the refusal premise starts
    // at the request below); the recorded HELLO batches clear so
    // the refused-attempt assertions measure only this exchange.
    for _ in 0..10 {
        let _ = round((&mut server, &server_shared), (&mut client, &client_shared), server_addr, client_addr, 1000);
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the up wire");
    client_shared.lock().unwrap().batches.clear();
    client_shared.lock().unwrap().fail_all = true;

    let id = client.submit_small(0x01, 0, 0, b"ping", 60_000, 0, false).unwrap();
    // The next poll flushes the submit; the kernel refused it whole.
    // Poll flushes at both boundaries, so one poll makes two
    // attempts at the refused datagram (start + end) -- both recorded,
    // both refused, the datagram stays queued either way.
    let _ = client.poll(0);
    let batches = client_shared.lock().unwrap().batches.clone();
    assert!(
        !batches.is_empty() && batches.iter().all(|(accepted, _)| !accepted),
        "every attempt was refused whole: {batches:?}"
    );

    // Rounds under the refusal: no panic, no session error -- the
    // refusal is a count, and recovery treats it as silence. The
    // session keeps the in-flight entry and re-sends on the clock
    // (the resend interval is 50 ms).
    for t in 0..10u64 {
        let _ = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
    }
    assert_eq!(client.errors(), 0, "a refused batch is not an error");
    assert!(
        client.sent_packets() > 1,
        "the request was re-sent while refused"
    );

    // The queue clears mid-exchange: the next re-send gets through,
    // the server answers, and the request completes.
    client_shared.lock().unwrap().fail_all = false;
    let mut completed = false;
    for t in 10..96u64 {
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
        for e in events {
            if let Event::Completed { request_id, reply } = e {
                assert_eq!(request_id, id);
                match reply {
                    Reply::Ok { body } => assert_eq!(&body[..], b"ping"),
                    other => panic!("expected Ok, got {other:?}"),
                }
                completed = true;
            }
        }
        if completed {
            break;
        }
    }
    assert!(completed, "the exchange completed once the queue reopened");
}

/// A clean exchange never reaches the `Err` arm of a session send:
/// `send_errors` stays 0 on both sides -- through the server's own
/// flush echoing a hand-rolled request, the handshake, and a
/// submitted request driven to completion. (The `Err` arm itself is
/// the tests below; the bearer-level contract -- `Err`, never
/// `Ok(0)`, for an oversize datagram -- is in `iouring_batch.rs`.)
#[test]
fn send_errors_is_zero_after_a_clean_exchange() {
    let client_addr: SocketAddr = "127.0.0.1:65006".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65007".parse().unwrap();
    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    // The server side: a peer's first request (seq 0, the head of a
    // new peer's id window: anything else parks or is refused)
    // arrives and its echo leaves through the server's own flush.
    server_shared
        .lock()
        .unwrap()
        .inbox
        .push_back((client_addr, request_datagram(0x01, 0, b"ping", 1)));
    server.poll(1000);
    let replies: Vec<Vec<u8>> = server_shared
        .lock()
        .unwrap()
        .batches
        .drain(..)
        .flat_map(|(_, b)| b.into_iter().map(|(_, d)| d))
        .filter(|d| d.len() > 5 && d[5] != shinkansen::rpc::frame::FRAME_TYPE_LIMIT)
        .collect();
    assert_eq!(replies.len(), 1, "one request in, one reply out");
    assert_eq!(reply_request_id(&replies[0]), 0);
    assert!(replies[0].ends_with(b"ping"), "and it is the echo, not a refusal");
    assert_eq!(server.send_errors(), 0, "the server's flush took the Ok path");
    assert_eq!(server.errors(), 0);

    // The client side: the handshake, then the same request submitted
    // for real and driven to completion over the shuttle.
    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);
    for _ in 0..10 {
        let _ = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000,
        );
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the shuttle");
    assert_eq!(client.send_errors(), 0, "the handshake's sends took the Ok path");
    let id = client
        .submit_small(0x01, 0, 0, b"ping", 60_000, 0, false)
        .unwrap();
    let mut completed = false;
    for t in 0..50u64 {
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
        for e in events {
            if let Event::Completed { request_id, reply } = e {
                assert_eq!(request_id, id);
                match reply {
                    Reply::Ok { body } => assert_eq!(&body[..], b"ping"),
                    other => panic!("expected Ok, got {other:?}"),
                }
                completed = true;
            }
        }
        if completed {
            break;
        }
    }
    assert!(completed, "the exchange completed");
    assert_eq!(client.send_errors(), 0, "a clean exchange has no send error");
    assert_eq!(client.errors(), 0);
    assert_eq!(server.send_errors(), 0);
    assert_eq!(server.errors(), 0);
}

/// The bearer's `Err` is counted (`send_errors`), is not a session
/// error, and keeps the datagram queued -- so the count climbing
/// with `tx_refused` names a datagram stuck in the outbox, and the
/// SAME request completes once the bearer accepts again. (The bearer
/// level contract -- `Err`, never `Ok(0)`, for an oversize datagram
/// -- is pinned in `iouring_batch.rs`.)
#[test]
fn bearer_send_error_is_counted_and_the_datagram_stays_queued() {
    let client_addr: SocketAddr = "127.0.0.1:65008".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65009".parse().unwrap();
    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);

    for _ in 0..10 {
        let _ = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000,
        );
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the up wire");
    assert_eq!(client.send_errors(), 0);
    client_shared.lock().unwrap().err_all = true;

    let id = client.submit_small(0x01, 0, 0, b"ping", 60_000, 0, false).unwrap();
    // The next poll flushes the submit at both of its boundaries; the
    // bearer refuses every attempt with an Err.
    let _ = client.poll(0);
    let after_poll = client.send_errors();
    assert!(after_poll >= 1, "the Err arm was taken and counted");
    assert_eq!(client.errors(), 0, "a bearer Err is not a session error");

    // Rounds under the Err: the datagram stays queued, every flush
    // of it counts again, and the refusal gauge climbs with it.
    for t in 0..10u64 {
        let _ = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
    }
    let stuck = client.send_errors();
    assert!(stuck > after_poll, "every later flush of the stuck datagram counts");
    assert!(client.tx_refused > 0, "the stuck datagram is re-queued as refused");
    assert_eq!(client.errors(), 0);

    // The bearer accepts again: the same request goes through and
    // completes, and the count stops where the errors stopped.
    client_shared.lock().unwrap().err_all = false;
    let mut completed = false;
    for t in 10..96u64 {
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
        for e in events {
            if let Event::Completed { request_id, reply } = e {
                assert_eq!(request_id, id);
                match reply {
                    Reply::Ok { body } => assert_eq!(&body[..], b"ping"),
                    other => panic!("expected Ok, got {other:?}"),
                }
                completed = true;
            }
        }
        if completed {
            break;
        }
    }
    assert!(completed, "the queued request completed once the bearer accepted");
    assert_eq!(client.send_errors(), stuck, "no Err, no count");
    assert_eq!(client.errors(), 0);
}

/// The immediate reply path (a deferred completion served by
/// `complete` OUTSIDE a poll) takes the same `Err` arm: counted, not
/// a session error, and -- as for a full TX ring -- the reply falls
/// back to the outbox and leaves at the next poll, exactly once.
#[test]
fn immediate_reply_send_error_is_counted_and_falls_back_to_the_outbox() {
    struct Deferred;
    impl RpcHandler for Deferred {
        fn name(&self) -> &'static str {
            "deferred-echo"
        }
        fn tag(&self) -> u8 {
            0x01
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            HandlerOutcome::Pending
        }
    }
    let client_addr: SocketAddr = "127.0.0.1:65010".parse().unwrap();
    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(Deferred));

    // A peer's first request (seq 0: the head of a new peer's id
    // window) arrives and its handler defers it.
    server_shared
        .lock()
        .unwrap()
        .inbox
        .push_back((client_addr, request_datagram(0x01, 0, b"ping", 1)));
    server.poll(1000);
    assert_eq!(server.pending_count(), 1);
    server_shared.lock().unwrap().batches.clear();

    // Completed outside a poll while the bearer refuses: the request
    // is served, the Err is counted, and it is not a session error.
    server_shared.lock().unwrap().err_all = true;
    let mut events = Vec::new();
    assert!(server.complete(
        &client_addr,
        0,
        Reply::ok(b"pong".to_vec()),
        1020,
        &mut events
    ));
    assert_eq!(server.pending_count(), 0);
    let errors = server.send_errors();
    assert!(errors >= 1, "the immediate send's Err arm was taken and counted");
    assert_eq!(server.errors(), 0, "a bearer Err is not a session error");

    // The bearer accepts again: the queued reply leaves at the next
    // poll, exactly once, and no further Err is counted.
    server_shared.lock().unwrap().err_all = false;
    server.poll(1040);
    let replies: Vec<Vec<u8>> = server_shared
        .lock()
        .unwrap()
        .batches
        .drain(..)
        .filter(|(accepted, _)| *accepted)
        .flat_map(|(_, b)| b.into_iter().map(|(_, d)| d))
        .filter(|d| d.len() > 5 && d[5] != shinkansen::rpc::frame::FRAME_TYPE_LIMIT)
        .collect();
    assert_eq!(replies.len(), 1, "the queued reply left, exactly once");
    assert_eq!(reply_request_id(&replies[0]), 0);
    assert_eq!(server.send_errors(), errors, "no Err, no count");
}

/// The server's stream pieces are gather datagrams, flushed in two
/// shapes -- a segmented run of equal-size pieces, and a single --
/// and both take the same `Err` arm. The request and its grant are
/// delivered in separate server polls so the pieces LEAD the outbox
/// when the bearer refuses: a datagram queued ahead of them is
/// refused first, and the flush's head-of-line break then keeps the
/// pieces from the bearer for as long as the refusal lasts (order is
/// preserved, by design). Refused: one Err per flush, the pieces stay
/// queued, and the stream completes whole once the bearer accepts.
#[test]
fn gather_pieces_send_error_is_counted_and_stay_queued() {
    use shinkansen::rpc::frame::{FRAME_TYPE_DATA, FRAME_TYPE_GRANT};

    fn exchange(chunk_lens: Vec<usize>) -> usize {
        let client_addr: SocketAddr = "127.0.0.1:65012".parse().unwrap();
        let server_addr: SocketAddr = "127.0.0.1:65013".parse().unwrap();
        let (server_bearer, server_shared) = RecordingBearer::new(65536);
        let mut server = Session::server(server_bearer, Budget::new(64, 65536));
        let pieces = chunk_lens.len();
        server.add_handler(Box::new(streaming_op!(
            0x10,
            "list",
            move |_: &Request<'_>| -> Vec<Reply> {
                chunk_lens.iter().map(|n| Reply::chunk(vec![b'x'; *n])).collect()
            }
        )));

        let (client_bearer, client_shared) = RecordingBearer::new(65536);
        let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);

        for _ in 0..10 {
            let _ = round(
                (&mut server, &server_shared),
                (&mut client, &client_shared),
                server_addr,
                client_addr,
                1000,
            );
            if client.established() {
                break;
            }
        }
        assert!(client.established(), "handshake completes over the shuttle");
        assert_eq!(server.send_errors(), 0);
        let id = client.submit_stream(0x10, 0, 0, b"10", 60_000, 1000).unwrap();

        // The submit's one batch: the request, then its initial grant.
        let _ = client.poll(1000);
        let batch: Vec<Vec<u8>> = client_shared
            .lock()
            .unwrap()
            .batches
            .drain(..)
            .filter(|(accepted, _)| *accepted)
            .flat_map(|(_, b)| b.into_iter().map(|(_, d)| d))
            .collect();
        let frame_type = |d: &Vec<u8>| if d.len() > 5 { d[5] } else { 0 };
        let request = batch
            .iter()
            .find(|d| frame_type(d) == FRAME_TYPE_DATA)
            .cloned()
            .expect("the request datagram");
        let grant = batch
            .iter()
            .find(|d| frame_type(d) == FRAME_TYPE_GRANT)
            .cloned()
            .expect("the initial grant datagram");

        // The request alone, bearer healthy: the stream waits at the
        // grant gate, so nothing is refused and no piece is built.
        server_shared
            .lock()
            .unwrap()
            .inbox
            .push_back((client_addr, request));
        server.poll(1000);
        assert_eq!(server.send_errors(), 0);
        assert_eq!(server.data_sent(), 0, "no piece leaves before the grant");

        // The bearer refuses from here: the grant's poll queues the
        // pieces at the head of the outbox and its flush meets the
        // Err -- once, since the refused run stays at the head.
        server_shared.lock().unwrap().err_all = true;
        server_shared
            .lock()
            .unwrap()
            .inbox
            .push_back((client_addr, grant));
        server.poll(1020);
        let refused = server.send_errors();
        assert!(refused >= 1, "the gather pieces' Err arm was taken and counted");
        assert_eq!(server.errors(), 0, "a bearer Err is not a session error");
        assert_eq!(server.data_sent(), pieces as u64, "every piece was built and queued");

        // The bearer accepts again: the queued pieces leave and the
        // stream completes whole -- nothing was lost to the Err.
        server_shared.lock().unwrap().err_all = false;
        let mut completed = false;
        for t in 1..120u64 {
            let events = round(
                (&mut server, &server_shared),
                (&mut client, &client_shared),
                server_addr,
                client_addr,
                1000 + 20 * t,
            );
            for e in events {
                if let Event::StreamCompleted {
                    request_id,
                    delivered,
                } = e
                {
                    assert_eq!(request_id, id);
                    assert_eq!(delivered, pieces);
                    completed = true;
                }
            }
            if completed {
                break;
            }
        }
        assert!(completed, "the stream completed once the bearer accepted");
        assert_eq!(server.send_errors(), refused, "no Err, no count");
        refused
    }

    // Equal sizes: one segmented run of all ten pieces.
    assert_eq!(exchange(vec![8; 10]), 1, "one flush, one Err");
    // All different: every piece is a single; the first is refused.
    assert_eq!(exchange((1..=10).collect()), 1, "one flush, one Err");
}

// ---- R3: receiver-driven resend ----------------------------------------------

use shinkansen::rpc::dispatch::{HandlerOutcome, RpcHandler};

/// An echo handler that counts invocations: the RESEND proof needs to
/// see that a replayed reply does NOT re-run the handler.
struct CountingEcho {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}
impl RpcHandler for CountingEcho {
    fn name(&self) -> &'static str {
        "counting-echo"
    }
    fn tag(&self) -> u8 {
        0x11
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Reply::ok(req.payload.to_vec()).into()
    }
}

/// The server's reply is refused at the kernel (fail_all server-side
/// BEFORE the request arrives): the handler ran once, the reply sits
/// in the server's outbox (R1's tail requeue), and the client sees
/// silence. The client's PTO fires; its retransmit AND its RESEND are
/// refused while the wire is down. When the wire reopens, the
/// server's queued reply flushes (or a RESEND replays from dedup --
/// both are dedup-served) and the client completes. The handler ran
/// EXACTLY once: every server-visible arrival is a duplicate request
/// or a RESEND, and both replay from the dedup table.
#[test]
fn lost_reply_is_replayed_by_resend_without_rerunning_the_handler() {
    let client_addr: SocketAddr = "127.0.0.1:65101".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65102".parse().unwrap();

    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    server.add_handler(Box::new(CountingEcho {
        calls: Arc::clone(&calls),
    }));

    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(
        client_bearer,
        Budget::new(64, 65536),
        server_addr,
    );

    // Handshake first, wire up: HELLO completes before the outage
    // (the scenario needs an established client; submits mint
    // nothing pre-assignment).
    for _ in 0..10 {
        let _ = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000,
        );
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the up wire");

    // The wire is down on the SERVER's send side from the request
    // on: the request still ARRIVES (poll_recv is unaffected), the
    // handler runs once, but the reply is refused into the outbox.
    server_shared.lock().unwrap().fail_all = true;

    let id = client
        .submit_small(0x11, 0, 0, b"ping", 60_000, 1000, false).unwrap();
    let events = round(
        (&mut server, &server_shared),
        (&mut client, &client_shared),
        server_addr,
        client_addr,
        1000,
    );
    assert!(events.is_empty(), "no reply crossed: {events:?}");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Loss rounds: the client's PTO (unseeded: 50 ms floor) fires;
    // every client datagram is refused client-side too.
    client_shared.lock().unwrap().fail_all = true;
    let mut now = 1000;
    for _ in 0..4 {
        now += 60;
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            now,
        );
        assert!(events.is_empty(), "nothing crosses a down wire: {events:?}");
    }
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a RESEND must replay from dedup, not re-run the handler"
    );

    // The wire reopens: the server's queued reply flushes, and any
    // client retransmit/RESEND is answered from dedup. One completion,
    // no second handler call.
    client_shared.lock().unwrap().fail_all = false;
    server_shared.lock().unwrap().fail_all = false;
    let mut completed = false;
    for _ in 0..6 {
        now += 60;
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            now,
        );
        for e in events {
            if let Event::Completed { request_id, reply } = e {
                assert_eq!(request_id, id);
                match reply {
                    Reply::Ok { body } => assert_eq!(&body[..], b"ping"),
                    other => panic!("expected Ok, got {other:?}"),
                }
                completed = true;
            }
        }
        if completed {
            break;
        }
    }
    assert!(completed, "the exchange completed after the wire reopened");
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the handler ran exactly once across the whole loss episode"
    );
}


// ---- R1 mid-batch semantics --------------------------------------------------

/// The kernel queue filled MID-batch (`Ok(partial_at)` with
/// 0 < partial_at < len): the accepted prefix is on the wire, the
/// refused tail STAYS in the session's outbox and leaves on the next
/// flush, in production order. No error is counted (backpressure is
/// not loss) and the exchange completes once the pressure clears.
#[test]
fn refused_midbatch_tail_stays_queued_and_flushes_next_round() {
    let client_addr: SocketAddr = "127.0.0.1:65006".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65007".parse().unwrap();
    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);

    // Handshake first via the round shuttle.
    for _ in 0..10 {
        let _ = round((&mut server, &server_shared), (&mut client, &client_shared), server_addr, client_addr, 1000);
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the shuttle");

    // Two requests submitted outside poll: each flushes its own
    // one-datagram batch immediately. Nothing is partial yet.
    let id_a = client
        .submit_small(0x01, 0, 0, b"aa", 60_000, 0, false).unwrap();
    let id_b = client
        .submit_small(0x01, 0, 0, b"bb", 60_000, 0, false).unwrap();

    // The pressure: the SERVER's reply batch (two requests served in
    // one round produce one batch of two replies) takes one datagram
    // and refuses the rest. partial_at on the SERVER's bearer accepts
    // the first reply and refuses the second; the refused tail stays
    // in the SERVER's outbox (R1), so reply B is not lost -- it
    // flushes when the pressure clears.
    server_shared.lock().unwrap().partial_at = Some(1);

    // Round 1: both requests reach the server (the submit flushes
    // crossed at round entry); both replies are produced in one
    // server batch. The round's shuttle happens BEFORE the polls, so
    // the replies reach the client's inbox only in round 2 -- and the
    // client's bearer refused their tail (partial_at), so the second
    // reply is parked in the client's outbox. events1 is empty: the
    // replies had not crossed yet.
    let events1 = round(
        (&mut server, &server_shared),
        (&mut client, &client_shared),
        server_addr,
        client_addr,
        1000,
    );
    assert!(
        events1.is_empty(),
        "the replies had not crossed in round 1: {events1:?}"
    );

    // Rounds 2+: each round's partial flush accepts exactly one
    // datagram, so completions arrive one per round (the refused tail
    // re-queues per R1). No round errors; both complete.
    let mut got = Vec::new();
    for t in 2..10u64 {
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
        for e in events {
            if let Event::Completed { request_id, .. } = e {
                got.push(request_id);
            }
        }
        if got.len() == 2 {
            break;
        }
    }
    got.sort();
    let mut expected = vec![id_a, id_b];
    expected.sort();
    assert_eq!(got, expected, "both complete, one per round under pressure");
    assert_eq!(client.errors(), 0, "a partial batch is not an error");
}

// ---- RESEND isolation ---------------------------------------------------------

/// The RESEND-only recovery proof. The server's reply batch is
/// ACCEPTED by the server's bearer but the test never shuttles it to
/// the client (wire loss, not backpressure: nothing sits in any
/// outbox tail). The client's retransmitted REQUEST is also swallowed
/// every round, so the dedup replay of the request cannot fire. The
/// one datagram that does cross is the client's RESEND frame: the
/// server's dedup replays the stored reply for it and the client
/// completes. The handler ran exactly once. This test FAILS if the
/// RESEND machinery (frame, handle_resend, peek_single) is deleted.
#[test]
fn resend_frame_alone_recovers_a_lost_reply() {
    let client_addr: SocketAddr = "127.0.0.1:65008".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65009".parse().unwrap();

    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    server.add_handler(Box::new(CountingEcho {
        calls: Arc::clone(&calls),
    }));

    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);

    // Handshake first via the round shuttle (no request crosses,
    // so the handler count below still starts at the ping).
    for _ in 0..10 {
        let _ = round((&mut server, &server_shared), (&mut client, &client_shared), server_addr, client_addr, 1000);
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the shuttle");

    // Round 1 delivers the request; the handler runs; the reply is
    // produced and ACCEPTED by the server's bearer -- but the test
    // never shuttles it (below), so it is lost on the wire.
    let id = client
        .submit_small(0x11, 0, 0, b"ping", 60_000, 1000, false).unwrap();
    let _ = round(
        (&mut server, &server_shared),
        (&mut client, &client_shared),
        server_addr,
        client_addr,
        1000,
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(client.in_flight_count(), 1, "the reply was lost");

    // From here the test does its own shuttle with a policy: the
    // client -> server direction only lets RESEND frames through;
    // everything else (request retransmits) is swallowed.
    let mut now = 1000;
    let mut resend_seen_at: Option<usize> = None;
    let mut completed = false;
    // The client's PTO fires at ~the 50 ms floor; each fire produces
    // a retransmit + a RESEND. Drive up to 10 rounds.
    for round_no in 0..10 {
        now += 60;
        // 1. Client -> server: only RESEND datagrams cross.
        {
            let mut s = client_shared.lock().unwrap();
            let drained: Vec<Vec<u8>> = s
                .batches
                .drain(..)
                .filter(|(accepted, _)| *accepted)
                .flat_map(|(_, b)| b.into_iter().map(|(_, d)| d))
                .collect();
            let mut srv = server_shared.lock().unwrap();
            for d in drained {
                // Header layout: type byte at offset 5.
                if d.len() > 5 && d[5] == shinkansen::rpc::frame::FRAME_TYPE_RESEND {
                    if resend_seen_at.is_none() {
                        resend_seen_at = Some(round_no);
                    }
                    srv.inbox.push_back((client_addr, d));
                }
            }
        }
        // 2. Server -> client: the dedup replay of the RESEND crosses.
        // During the loss window (no RESEND seen yet) the server's
        // datagrams are ALSO swallowed: the original reply must stay
        // lost so only the RESEND replay can deliver it. The guard
        // MUST drop before server.poll: the bearer locks the same
        // shared state, and poll under the guard self-deadlocks.
        let resend_known = resend_seen_at.is_some();
        {
            let mut s = server_shared.lock().unwrap();
            let drained: Vec<Vec<u8>> = s
                .batches
                .drain(..)
                .filter(|(accepted, _)| *accepted)
                .flat_map(|(_, b)| b.into_iter().map(|(_, d)| d))
                .filter(|_| resend_known)
                .collect();
            let mut c = client_shared.lock().unwrap();
            for d in drained {
                c.inbox.push_back((server_addr, d));
            }
        }
        let events = server.poll(now);
        let _ = events; // server-side events: none expected
        // 3. Client polls: the replayed reply completes the request.
        for e in client.poll(now) {
            if let Event::Completed { request_id, reply } = e {
                assert_eq!(request_id, id);
                match reply {
                    Reply::Ok { body } => assert_eq!(&body[..], b"ping"),
                    other => panic!("expected Ok, got {other:?}"),
                }
                completed = true;
            }
        }
        if completed {
            break;
        }
    }

    assert!(
        resend_seen_at.is_some(),
        "the client emitted a RESEND frame"
    );
    assert!(completed, "the reply arrived via the RESEND replay");
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the handler ran exactly once: the RESEND replay came from dedup"
    );
}

// ---- N24: the outstanding cap -------------------------------------------------

/// The client parks past the advertised cap: with
/// `max_outstanding_smalls = 2`, the third submit returns NoCredit
/// while the first two are un-replied, and completes only after a
/// reply frees a slot. Nothing crossed for the parked request (the
/// bearer saw exactly two batches), and no PTO cycle starts for it.
#[test]
fn outstanding_cap_parks_the_third_submit_until_a_reply_frees_a_slot() {
    let client_addr: SocketAddr = "127.0.0.1:65010".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65011".parse().unwrap();
    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);
    client.set_limits(Limits {
        max_outstanding_smalls: 2,
        ..Limits::default()
    });

    // Handshake first via the round shuttle (before the cap
    // counts below start; HELLO is not an outstanding small).
    for _ in 0..10 {
        let _ = round((&mut server, &server_shared), (&mut client, &client_shared), server_addr, client_addr, 1000);
        if client.established() {
            break;
        }
    }
    assert!(client.established(), "handshake completes over the shuttle");

    // Two in flight: at the cap.
    let id_a = client.submit_small(0x01, 0, 0, b"a", 60_000, 0, false).unwrap();
    let id_b = client.submit_small(0x01, 0, 0, b"b", 60_000, 0, false).unwrap();
    let batches_after_two = client_shared.lock().unwrap().batches.len();

    // The third parks: NoCredit, and NO datagram goes out for it.
    let err = client
        .submit_small(0x01, 0, 0, b"c", 60_000, 0, false).unwrap_err();
    assert!(matches!(err, SubmitError::NoCredit), "got {err:?}");
    assert_eq!(
        client_shared.lock().unwrap().batches.len(),
        batches_after_two,
        "the parked request sent nothing"
    );

    // Round 1: the requests cross; the replies are produced but reach
    // the client only at round 2's entry shuttle.
    let events1 = round(
        (&mut server, &server_shared),
        (&mut client, &client_shared),
        server_addr,
        client_addr,
        1000,
    );
    assert!(
        events1.is_empty(),
        "the replies had not crossed in round 1: {events1:?}"
    );
    assert_eq!(client.small_in_flight(), 2, "both slots are held");

    // Round 2: the replies cross at entry; the client's poll completes
    // both and frees both slots (2 -> 0).
    let events2 = round(
        (&mut server, &server_shared),
        (&mut client, &client_shared),
        server_addr,
        client_addr,
        1020,
    );
    let mut done12: Vec<u64> = events2
        .iter()
        .filter_map(|e| match e {
            Event::Completed { request_id, .. } => Some(*request_id),
            _ => None,
        })
        .collect();
    done12.sort();
    let mut expected_ab = vec![id_a, id_b];
    expected_ab.sort();
    assert_eq!(done12, expected_ab, "both replies complete");
    assert_eq!(client.small_in_flight(), 0, "both slots freed");

    // A submit now: the slots are free, it is admitted.
    let id_c = client
        .submit_small(0x01, 0, 0, b"c", 60_000, 1000, false)
        .expect("the freed slot admits the parked request");
    // The admitted submit leaves at the next poll boundary.
    let _ = client.poll(1000);
    assert!(
        !client_shared.lock().unwrap().batches.is_empty(),
        "the admitted request went out"
    );

    // Round 3 delivers c to the server; round 4 brings the reply.
    let mut got = Vec::new();
    for t in 3..8u64 {
        let events = round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        );
        for e in events {
            if let Event::Completed { request_id, .. } = e {
                assert_eq!(request_id, id_c);
                got.push(request_id);
            }
        }
        if !got.is_empty() {
            break;
        }
    }
    assert_eq!(got, vec![id_c], "c completed exactly once");
    assert_eq!(client.small_in_flight(), 0);
}

// ---- N24: the advertised limit ------------------------------------------------

/// The client obeys the server's LIMIT frame: with the advertised
/// limit at 1, the second submit parks (NoCredit, nothing on the
/// wire); after a reply frees its slot and the limit lifts to 2, the
/// parked request goes out.
#[test]
fn advertised_limit_parks_submits_until_relaxed() {
    let client_addr: SocketAddr = "127.0.0.1:65012".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:65013".parse().unwrap();
    let (server_bearer, server_shared) = RecordingBearer::new(65536);
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
    let (client_bearer, client_shared) = RecordingBearer::new(65536);
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);

    // Establish by hand first: a crafted HELLO_ACK in the inbox
    // (the poll below consumes it together with the LIMIT). A
    // pre-HELLO submit would refuse Handshake, not park NoCredit.
    {
        let mut ack_body = Vec::new();
        encode_frame(
            &Frame::HelloAck {
                session_id: 1,
                version: shinkansen::rpc::header::VER,
                features: 0,
                initial_packet_number: 1,
                time: 0,
                reset_token: 0,
                frame_size: 64512,
            },
            &[],
            &mut ack_body,
        );
        let ack_header = Header::new(HeaderSpec {
            ver: VER,
            type_: shinkansen::rpc::frame::FRAME_TYPE_HELLO_ACK,
            flags: 0,
            length: (HEADER_LEN + ack_body.len()) as u32,
            class: 0,
            hlen: 0,
            session_id: 1,
            packet_number: 900,
        });
        let mut datagram = Vec::new();
        encode_datagram(&ack_header, &ack_body, &mut datagram);
        client_shared
            .lock()
            .unwrap()
            .inbox
            .push_back((server_addr, datagram));
    }

    // The server advertises 1: the client may hold ONE un-replied
    // small request.
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &Frame::Limit {
            max_outstanding_smalls: 1,
        },
        &[],
        &mut body,
    );
    client_shared
        .lock()
        .unwrap()
        .inbox
        .push_back((server_addr, {
            let header = shinkansen::rpc::header::Header::new(shinkansen::rpc::header::HeaderSpec {
                ver: shinkansen::rpc::header::VER,
                type_: shinkansen::rpc::frame::FRAME_TYPE_LIMIT,
                flags: 0,
                // The header declares the TOTAL datagram length
                // (header + LIMIT body): decode_datagram validates it.
                length: (shinkansen::rpc::header::HEADER_LEN + body.len()) as u32,
                class: 0,
                hlen: 0,
                session_id: 1,
                packet_number: 1,
            });
            let mut datagram = Vec::new();
            shinkansen::rpc::wire::encode_datagram(&header, &body, &mut datagram);
            datagram
        }));

    // The client's poll consumes the LIMIT: advertised_smalls = 1.
    let _ = client.poll(1000);
    eprintln!("after limit poll: in_flight={} malformed={}", client.small_in_flight(), client.malformed());
    assert_eq!(client.small_in_flight(), 0);

    // First submit: admitted (1 of 1).
    let id_a = client
        .submit_small(0x01, 0, 0, b"a", 60_000, 1000, false).unwrap();
    // Second submit: parked at the advertised limit.
    let err = client
        .submit_small(0x01, 0, 0, b"b", 60_000, 1000, false).unwrap_err();
    assert!(matches!(err, SubmitError::NoCredit), "got {err:?}");

    // The reply for a completes; its slot frees; b was PARKED with
    // the caller (NoCredit = the caller's problem to retry), so this
    // loop re-submits b after a's completion and drives both to
    // their replies.
    let mut done = Vec::new();
    let mut b_resubmitted = false;
    let mut id_b2 = None;
    for t in 1..8u64 {
        // After a completed, the slot is free: re-submit b once.
        if !b_resubmitted && done.contains(&id_a) {
            match client.submit_small(0x01, 0, 0, b"b", 60_000, 1000 + 20 * t, false) {
                Ok(rid) => {
                    id_b2 = Some(rid);
                    b_resubmitted = true;
                }
                Err(SubmitError::NoCredit) => {} // still parked
                Err(e) => panic!("unexpected submit error: {e:?}"),
            }
        }
        for e in round(
            (&mut server, &server_shared),
            (&mut client, &client_shared),
            server_addr,
            client_addr,
            1000 + 20 * t,
        ) {
            if let Event::Completed { request_id, .. } = e {
                done.push(request_id);
            }
        }
        if done.len() == 2 {
            break;
        }
    }
    assert_eq!(done.len(), 2, "both requests completed: {done:?}");
    assert!(done.contains(&id_a), "a completed");
    if let Some(rid) = id_b2 {
        assert!(done.contains(&rid), "the re-submitted b completed");
    }
}
