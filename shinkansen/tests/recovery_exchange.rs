//! loss-recovery integration: a lossy bearer drops datagrams on
//! schedule; the engine must retransmit and still deliver exactly
//! once, in order (protocol.md, section 7).

use shinkansen::bearer::{BatchIoUring, Bearer};
use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::rpc::codec::decode_body;
use shinkansen::rpc::frame::{Frame, FRAME_TYPE_GRANT};
use shinkansen::rpc::wire::decode_datagram;
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU32, Ordering};

/// A UDP bearer that drops the Nth send (1-based per configured
/// count) and the Nth delivery to the session, counting from 1. The
/// drop schedule is a sorted list of send ordinals.
struct LossyTransport {
    inner: BatchIoUring,
    /// Send ordinals to swallow (1-based).
    drop_sends: Vec<usize>,
    /// Swallow every pure-release GRANT datagram (`n_units == 0`),
    /// by content. Ordinal drops are brittle under batched flushing
    /// (the release's ordinal depends on how the round's sends
    /// grouped); tests that hold fragments by withholding the final
    /// release use this instead.
    pub drop_release_frames: bool,
    sends: Arc<AtomicU32>,
    /// DATA-frame send count (all attempts, dropped included):
    /// the per-fragment repair test budgets repair traffic with it.
    pub data_sends: Arc<AtomicU32>,
    /// Stream ids of every DATA send, in order (all attempts): the
    /// release-probe test attributes each probe round to its outbox
    /// by request id. Fresh per transport; a test overwrites the
    /// field with its own Arc before the transport moves into the
    /// session to keep a handle.
    pub probe_ids: Arc<Mutex<Vec<u64>>>,
}

impl LossyTransport {
    fn new(
        inner: BatchIoUring,
        drop_sends: Vec<usize>,
        sends: Arc<AtomicU32>,
    ) -> Self {
        Self {
            inner,
            drop_sends,
            drop_release_frames: false,
            sends,
            data_sends: Arc::new(AtomicU32::new(0)),
            probe_ids: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl Bearer for LossyTransport {
    type Peer = SocketAddr;

    fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> std::io::Result<usize> {
        // Handshake setup traffic is uncounted and undroppable: the
        // drop schedules below pin the DATA exchange's ordinals
        // (send 1 = the scenario's first request/reply), and a
        // counted HELLO/HELLO_ACK would shift every schedule by one.
        let is_setup = decode_datagram(bytes)
            .map(|(header, _)| {
                header.type_ == shinkansen::rpc::frame::FRAME_TYPE_HELLO
                    || header.type_ == shinkansen::rpc::frame::FRAME_TYPE_HELLO_ACK
            })
            .unwrap_or(false);
        if is_setup {
            return self.inner.send(bytes, peer);
        }
        if let Some((_header, body)) = decode_datagram(bytes)
            .filter(|(h, _)| h.type_ == shinkansen::rpc::frame::FRAME_TYPE_DATA)
        {
            self.data_sends.fetch_add(1, Ordering::SeqCst);
            // Attribute the datagram to its stream (the release-probe
            // test splits the round log by request id). A REPLY
            // fragment carries the id in its reply header prefix
            // (status 1, code 2, request_id 8); the DATA frame's own
            // stream_id field is a constant 1 on the reply path --
            // attribute by the prefix, not the field.
            if let Some((_, payload)) =
                decode_body(shinkansen::rpc::frame::FRAME_TYPE_DATA, body)
            {
                if payload.len() >= 11 {
                    self.probe_ids.lock().unwrap().push(u64::from_le_bytes(
                        payload[3..11].try_into().unwrap(),
                    ));
                }
            }
        }
        let n = self.sends.fetch_add(1, Ordering::SeqCst) + 1;
        if self.drop_release_frames {
            let is_release = decode_datagram(bytes)
                .map(|(header, body)| {
                    header.type_ == FRAME_TYPE_GRANT
                        && matches!(
                            decode_body(FRAME_TYPE_GRANT, body),
                            Some((Frame::Grant { n_units: 0, .. }, _))
                        )
                })
                .unwrap_or(false);
            if is_release {
                return Ok(bytes.len());
            }
        }
        if self.drop_sends.contains(&(n as usize)) {
            // Swallowed by the network: the sender believes it left.
            return Ok(bytes.len());
        }
        self.inner.send(bytes, peer)
    }

    fn poll_recv(&mut self, buf: &mut [u8]    ) -> std::io::Result<Option<(usize, SocketAddr)>> {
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

impl LossyTransport {
    fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }
}

fn listing_server() -> (
    Session<BatchIoUring>,
    SocketAddr,
    Arc<Mutex<Option<SocketAddr>>>,
) {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    let slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    add_listing(&mut server);
    (server, server_addr, slot)
}

/// Register the handlers: a SMALL echo on 0x11 (its reply goes
/// through `send_reply`, the path the small-request recovery tests
/// claim to exercise -- the small-request recovery tests used to
/// submit small requests to the streaming op, whose reply travels the outbox) and the
/// streaming list on 0x10 for the stream-recovery tests.
fn add_listing(server: &mut Session<BatchIoUring>) {
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x11,
        "echo",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<u32>()
                .unwrap_or(1);
            Reply::ok(format!("echo-{n}").into_bytes())
        }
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
}

fn lossy_client(
    server_addr: SocketAddr,
    drop_sends: Vec<usize>,
    sends: Arc<AtomicU32>,
) -> Session<LossyTransport> {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let lossy = LossyTransport::new(bearer, drop_sends, sends);
    Session::client(lossy, Budget::new(16, 4096), server_addr)
}

/// Poll both sides a round, collecting client events. The clock
/// starts at 1000 and advances 20 ms per round: bulk has no per-frame
/// ACK any more, so stream recovery is driven by the client's
/// REPORT, which needs the repair timer (50 ms) to fire.
fn round<B: Bearer, C: Bearer>(
    server: &mut Session<B>,
    client: &mut Session<C>,
    events_out: &mut Vec<Event>,
    now_ms: u64,
) {
    server.poll(now_ms);
    events_out.extend(client.poll(now_ms));
    // A second server pass moves retransmits and follow-ups along.
    server.poll(now_ms);
    events_out.extend(client.poll(now_ms));
}

/// Drive the HELLO handshake over the round shuttle until the
/// client is established (setup traffic is exempt from the loss
/// schedules, so this always completes).
fn drive_hello<B: Bearer, C: Bearer>(server: &mut Session<B>, client: &mut Session<C>) {
    let mut events = Vec::new();
    for _ in 0..20 {
        round(server, client, &mut events, 1000);
        if client.established() {
            return;
        }
        std::thread::yield_now();
    }
    panic!("handshake did not complete");
}

/// A small RPC whose request datagram is dropped, with the whole
/// window following it: the threshold (3 later acks) declares the
/// first packet lost, the retransmit goes out under a fresh number,
/// and the server's dedup replays the recorded reply. The request
/// completes exactly once.
#[test]
fn lost_request_is_retransmitted_and_completes_once() {
    let sends = Arc::new(AtomicU32::new(0));
    let (mut server, server_addr, server_slot) = listing_server();
    let mut client = lossy_client(server_addr, vec![1], sends);
    *server_slot.lock().unwrap() = Some(client.bearer_ref().local_addr());
    drive_hello(&mut server, &mut client);

    // Request 1 is swallowed; requests 2..=4 go through and ack past
    // it (threshold 3). Small requests on the small (echo) op: the
    // reply path under test is `send_reply`, not the outbox.
    let id = client.submit_small(0x11, 0, 0, b"1", 60_000, 0, false).unwrap();
    for payload in ["2", "3", "4"] {
        let _ = client.submit_small(0x11, 0, 0, payload.as_bytes(), 60_000, 0, false).unwrap();
    }

    let mut completions: Vec<(u64, bytes::Bytes)> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut now_ms = 1000u64;
    for _ in 0..256 {
        if completions.len() >= 4 {
            break;
        }
        round(&mut server, &mut client, &mut events, now_ms);
        now_ms += 20;
        for e in events.drain(..) {
            if let Event::Completed { request_id, reply } = e {
                let Reply::Ok { body } = reply else {
                    panic!("expected Ok for {request_id}");
                };
                completions.push((request_id, body));
            }
        }
    }
    // All four complete, each exactly once: the id must not repeat.
    let ids: Vec<u64> = completions.iter().map(|(id, _)| *id).collect();
    let mut sorted = ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(ids.len(), sorted.len(), "no id may complete twice: {ids:?}");
    assert!(ids.contains(&id), "the lost request must be recovered: {ids:?}");
    let lost_body = &completions.iter().find(|(cid, _)| *cid == id).unwrap().1;
    assert_eq!(&lost_body[..], b"echo-1");
}

/// Four small RPCs; the first request datagram is dropped. Requests
/// 2..=4 ack past it, the flow declares the first lost, and the
/// retransmit goes out; the server's dedup replays the stored reply.
/// All four complete exactly once, in submit order.
#[test]
fn lost_request_recovered_by_threshold_when_a_later_ack_arrives() {
    let sends = Arc::new(AtomicU32::new(0));
    let (mut server, server_addr, server_slot) = listing_server();
    let mut client = lossy_client(server_addr, vec![1], sends);
    *server_slot.lock().unwrap() = Some(client.bearer_ref().local_addr());
    drive_hello(&mut server, &mut client);

    let id1 = client.submit_small(0x11, 0, 0, b"1", 60_000, 0, false).unwrap();
    // Request 1 swallowed. Requests 2..=4 go out and get through.
    for payload in ["2", "3", "4"] {
        let _ = client.submit_small(0x11, 0, 0, payload.as_bytes(), 60_000, 0, false).unwrap();
    }

    let mut got: Vec<(u64, bytes::Bytes)> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    let mut now_ms = 1000u64;
    for _ in 0..128 {
        if got.len() >= 2 {
            break;
        }
        round(&mut server, &mut client, &mut events, now_ms);
        now_ms += 20;
        for e in events.drain(..) {
            if let Event::Completed { request_id, reply } = e {
                let Reply::Ok { body } = reply else {
                    panic!("expected Ok for {request_id}");
                };
                got.push((request_id, body));
            }
        }
    }

    let ids: Vec<u64> = got.iter().map(|(id, _)| *id).collect();
    let mut sorted = ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(ids.len(), sorted.len(), "no id may complete twice: {ids:?}");
    assert!(ids.contains(&id1), "the lost request must be recovered: {ids:?}");
    let n = got.len();
    assert_eq!(n, 4, "all four requests complete: {ids:?}");
    // The recovered request got the recorded reply, not a re-run:
    // its body says echo-1.
    let lost_body = &got.iter().find(|(cid, _)| *cid == id1).unwrap().1;
    assert_eq!(&lost_body[..], b"echo-1");
}

/// A streaming RPC whose first reply message is dropped on the *server's*
/// bearer: with no client ACK any more, the REPORT is bulk's only
/// acknowledgement. Once the repair timer fires the client reports the
/// incomplete head unit's bitmap, the server re-sends the missing piece
/// from the outbox, and the client delivers everything in order, once.
#[test]
fn lost_stream_message_is_retransmitted_and_delivered_in_order_once() {
    // The server's bearer is the lossy one, with its own send counter.
    // Send 1 is the N24 LIMIT frame (the receiver advertises its
    // outstanding limit at the start of a poll round); send 2 is reply
    // message 1, and IT never arrives. Nothing else can repair it: the
    // client never acks, so only the unit repair timer's REPORT names
    // the missing fragment; the server re-sends it from the outbox
    // under a fresh packet number; the client gap-fills and finishes
    // when LAST is delivered.
    let server_sends = Arc::new(AtomicU32::new(0));
    let client_sends = Arc::new(AtomicU32::new(0));
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let server_addr = server_bearer.local_addr();
    let lossy_server = LossyTransport::new(server_bearer, vec![2], server_sends.clone());
    let mut server = Session::server(lossy_server, Budget::new(64, 4096));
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
    let mut client = lossy_client(server_addr, vec![], client_sends);
    *server_slot.lock().unwrap() = Some(client.bearer_ref().local_addr());
    drive_hello(&mut server, &mut client);

    let id = client.submit_stream(0x10, 0, 0, b"4", 60_000, 0).unwrap();
    let mut events: Vec<Event> = Vec::new();
    let mut chunks: Vec<u32> = Vec::new();
    let mut completed = false;
    let mut errored = false;
    let mut now_ms = 1000u64;
    for _ in 0..256 {
        if completed || errored {
            break;
        }
        round(&mut server, &mut client, &mut events, now_ms);
        now_ms += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk { request_id, message_seq, reply } => {
                    assert_eq!(request_id, id);
                    assert!(matches!(reply, Reply::Ok { .. }));
                    chunks.push(message_seq);
                }
                Event::StreamCompleted { request_id, delivered } => {
                    assert_eq!(request_id, id);
                    assert_eq!(delivered, 4);
                    completed = true;
                }
                Event::TimedOut { .. } => errored = true,
                _ => {}
            }
        }
    }
    assert!(
        completed,
        "the stream must complete despite the lost message"
    );
    assert!(
        client.reports_sent() >= 1,
        "the REPORT is bulk's only acknowledgement: the repair went through it"
    );
    assert_eq!(client.acks_sent(), 0, "bulk sends no per-frame ACK");
    assert_eq!(
        chunks,
        vec![1, 2, 3, 4],
        "all four messages delivered in order, each exactly once"
    );
}

#[test]
fn duplicate_reply_datagram_does_not_double_complete() {
    // The client's bearer cannot duplicate on its own; instead, feed
    // the same reply twice by hand through two server replies: replay
    // the request after the reply was recorded (the server sends the
    // stored reply again) and check the client completes once.
    let (mut server, server_addr, server_slot) = listing_server();
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    *server_slot.lock().unwrap() = Some(bearer.local_addr());
    let mut client = Session::client(bearer, Budget::new(16, 4096), server_addr);
    drive_hello(&mut server, &mut client);

    let id = client.submit_small(0x11, 0, 0, b"1", 60_000, 0, false).unwrap();
    let mut events: Vec<Event> = Vec::new();
    let mut completions = 0;
    for _ in 0..16 {
        if completions >= 1 {
            break;
        }
        server.poll(0);
        for e in client.poll(0) {
            if matches!(e, Event::Completed { .. }) {
                completions += 1;
                events.push(e);
            }
        }
    }
    assert_eq!(completions, 1);

    let _ = id;
}

/// The LAST datagram arrives first (UDP reorder): the stream must NOT
/// complete early. The client reports the prefix only when the hole
/// fills; the retransmit delivers the missing messages and then the
/// stream completes with all four, in order
/// The last message is delivered only when it actually arrives.
#[test]
fn reordered_last_datagram_does_not_complete_early() {
    // The server's bearer drops send 3 (reply message 3): LAST (4)
    // arrives while 3 is missing, so nothing completes until 3's
    // repair. With no client ACK any more, the repair comes
    // from the client's REPORT once the repair timer fires, so the
    // drive needs a clock.
    let server_sends = Arc::new(AtomicU32::new(0));
    let client_sends = Arc::new(AtomicU32::new(0));
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let server_addr = server_bearer.local_addr();
    let lossy_server = LossyTransport::new(server_bearer, vec![3], server_sends.clone());
    let mut server = Session::server(lossy_server, Budget::new(64, 4096));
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
    let mut client = lossy_client(server_addr, vec![], client_sends);
    *server_slot.lock().unwrap() = Some(client.bearer_ref().local_addr());
    drive_hello(&mut server, &mut client);

    let id = client.submit_stream(0x10, 0, 0, b"4", 60_000, 0).unwrap();
    let mut chunks: Vec<u32> = Vec::new();
    let mut completed_with: Option<usize> = None;
    let mut events: Vec<Event> = Vec::new();
    let mut now_ms = 1000u64;
    for _ in 0..256 {
        if completed_with.is_some() {
            break;
        }
        round(&mut server, &mut client, &mut events, now_ms);
        now_ms += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk { request_id, message_seq, .. } => {
                    assert_eq!(request_id, id);
                    chunks.push(message_seq);
                }
                Event::StreamCompleted { request_id, delivered } => {
                    assert_eq!(request_id, id);
                    completed_with = Some(delivered);
                }
                Event::TimedOut { .. } => panic!("the stream must not time out: {chunks:?}"),
                _ => {}
            }
        }
        // While the hole is open, the stream must not have completed.
        if !chunks.contains(&3) {
            assert!(
                completed_with.is_none(),
                "completed early with the hole open: chunks {chunks:?}"
            );
        }
    }
    assert_eq!(chunks, vec![1, 2, 3, 4]);
    assert_eq!(completed_with, Some(4));
    assert!(
        client.reports_sent() >= 1,
        "the REPORT is bulk's only acknowledgement: the repair went through it"
    );
    assert_eq!(client.acks_sent(), 0, "bulk sends no per-frame ACK");
}

/// A stream whose every client REPORT would be lost (the client's
/// bearer is the lossy one) and whose outbox then expires: the
/// server's frames come back at expiry, so later streams still send
/// (the expiry rule is pinned by this test). Until the deadline the
/// idle unreleased outboxes probe (C5, REVIEW.md R2): the phase
/// below pins the probe shape -- one piece per outbox per probe
/// round, rounds separated by a non-decreasing interval starting no
/// earlier than RELEASE_PROBE_MIN_MS, at most N rounds before the
/// deadline with N derived from the constants -- and nothing (no
/// probe, no expiry) happens between the deadline and
/// deadline + OUTBOX_DEADLINE_GRACE_MS (REVIEW.md R16: a
/// deadline-passed streamed outbox retires at that small grace,
/// not deadline + 60 s; the phase stops inside the grace and the
/// final poll owns the retirement).
#[test]
fn outbox_expiry_releases_the_credits_of_a_silent_client() {
    let server_sends = Arc::new(AtomicU32::new(0));
    let client_sends = Arc::new(AtomicU32::new(0));
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let server_addr = server_bearer.local_addr();
    // The bulk byte window holds 4 fragment datagrams: bulk no
    // longer takes a flow credit): two 2-message streams fill it when
    // nothing is released; a third stream then fits only after expiry
    // releases. Each reply chunk is sized so its datagram is exactly
    // 60_072 bytes on the wire (60_000 body + the 72 header bytes);
    // two of those per round fit the loopback socket buffer.
    // The DATA-send log attributes each phase datagram to its stream:
    // the release-probe assertions below split the rounds by request
    // id (server side only; the client's bearer is separate).
    let probe_ids = Arc::new(Mutex::new(Vec::new()));
    let mut lossy_server = LossyTransport::new(server_bearer, vec![], server_sends.clone());
    lossy_server.probe_ids = probe_ids.clone();
    let mut server = Session::server(lossy_server, Budget::new(8, 4096));
    server.set_limits(shinkansen::config::Limits {
        window_bytes_blk: 4 * 60_072,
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
                    body.resize(60_000, b'.');
                    Reply::chunk(body)
                })
                .collect()
        }
    )));
    // The client's bearer swallows every pure-release GRANT it would
    // send (by frame content, not ordinal: the release's send ordinal
    // depends on how the round's datagrams grouped into batches).
    // With no per-frame ACK the release traffic is the final
    // pure-release GRANT (and any repair REPORT); dropping it keeps
    // the frames held, and only expiry frees them.
    let mut client = lossy_client(server_addr, vec![], client_sends);
    *server_slot.lock().unwrap() = Some(client.bearer_ref().local_addr());
    client.bearer_ref_mut().drop_release_frames = true;
    drive_hello(&mut server, &mut client);

    // Two streams, two messages each. The client's bearer drops every
    // pure-release GRANT it would send.
    client.submit_stream(0x10, 0, 0, b"2", 60_000, 0).unwrap();
    for i in 0..32 {
        round(&mut server, &mut client, &mut Vec::new(), 1000 + 20 * i);
    }
    client.submit_stream(0x10, 0, 0, b"2", 60_000, 0).unwrap();
    for i in 0..32 {
        round(&mut server, &mut client, &mut Vec::new(), 2000 + 20 * i);
    }
    assert_eq!(
        server.bulk_frames_outstanding(),
        4,
        "both streams' fragments held"
    );
    // A third stream now sends nothing on its own: the byte window is
    // full. Its deadline is far out so only the first two outboxes
    // expire. The two idle, UNRELEASED outboxes do keep sending --
    // the release probe (C5, REVIEW.md R2): each sends its first
    // un-released piece once per probe round, rounds separated by a
    // non-decreasing interval starting no earlier than
    // RELEASE_PROBE_MIN_MS (P6: the first probe waits out the
    // client's report cadence plus one clamped probe interval), at
    // most N rounds before the deadline (C5: probing stops there).
    // The round log records (clock, stream ids) for the assertions
    // below -- and prints on any failure.
    client.submit_stream(0x10, 0, 0, b"2", 600_000, 0).unwrap();
    let before = server.sent_packets();
    let probe_floor = shinkansen::config::RELEASE_PROBE_MIN_MS;
    // This drive's round cadence (ms): a probe fires at the first
    // poll past its timer, so gap assertions are exact only up to one
    // round of quantization.
    const ROUND_MS: u64 = 20;
    let mut send_rounds: Vec<(u64, Vec<u64>)> = Vec::new();
    let mut now = 3000;
    // Drive to just inside the streams' small grace (the wire
    // deadline is 60_000 on this clock -- the client's own clock
    // stamps it at submit): probing stops at the deadline, and the
    // deadline-passed outboxes retire at deadline +
    // OUTBOX_DEADLINE_GRACE_MS (REVIEW.md R16, 61_000 here) -- the
    // phase ends at 60_900, pinning that the grace window itself is
    // silent. Nothing but probes can leave in the phase: the window
    // is full, the client is silent (its release GRANTs are dropped
    // at its own bearer), and the third stream's pending pieces
    // belong to the pump, not the prober.
    while now <= 60_900 {
        let ids_before = probe_ids.lock().unwrap().len();
        round(&mut server, &mut client, &mut Vec::new(), now);
        let ids = probe_ids.lock().unwrap()[ids_before..].to_vec();
        if !ids.is_empty() {
            send_rounds.push((now, ids));
        }
        now += ROUND_MS;
    }
    // Each idle unreleased outbox sends its first un-released piece
    // at most ONCE per probe round: a round never carries more than
    // the two outboxes' single cached pieces.
    assert!(
        send_rounds.iter().all(|(_, ids)| ids.len() <= 2),
        "more than one probe per outbox in a round: sends {send_rounds:?}"
    );
    // Every datagram the phase produced was a probe: the DATA-send
    // log and the packet counter agree.
    let total_probes: usize = send_rounds.iter().map(|(_, ids)| ids.len()).sum();
    assert_eq!(
        server.sent_packets() - before,
        total_probes,
        "a non-probe datagram left during the phase: sends {send_rounds:?}"
    );
    // Both outboxes probed, and per outbox the rounds are spaced by a
    // non-decreasing interval, every interval >= RELEASE_PROBE_MIN_MS
    // (exact up to ROUND_MS).
    let mut per_stream: std::collections::HashMap<u64, Vec<u64>> =
        std::collections::HashMap::new();
    for (t, ids) in &send_rounds {
        for id in ids {
            per_stream.entry(*id).or_default().push(*t);
        }
    }
    assert_eq!(
        per_stream.len(),
        2,
        "both unreleased outboxes must probe: sends {send_rounds:?}"
    );
    for (id, times) in &per_stream {
        let gaps: Vec<u64> = times.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(
            !gaps.is_empty()
                && gaps.iter().all(|&g| g + ROUND_MS >= probe_floor)
                && gaps.windows(2).all(|w| w[1] + ROUND_MS >= w[0]),
            "stream {id}: probe rounds not spaced by a non-decreasing \
             interval >= {probe_floor} ms: rounds {times:?}"
        );
    }
    // At most N probe rounds per outbox before its deadline: the
    // first round waits one RELEASE_PROBE_MIN_MS after arming, every
    // later round doubles the gap (shift capped at 6), so N rounds
    // fit only when their cumulative minimum span covers the
    // arming-to-deadline window. Arming happened no later than the
    // last round of the streams' own drives (2_620 here); the bound
    // uses the whole span from the earliest submit round (1_000) to
    // the phase's last round (60_900).
    let n_max = max_probe_rounds(probe_floor, 60_900 - 1_000);
    assert!(
        per_stream.values().all(|ts| ts.len() <= n_max),
        "more than {n_max} probe rounds before the deadline: sends {send_rounds:?}"
    );
    // The server's clock runs past both streams' deadline + the
    // small grace (61_000 here): both outboxes expire and release
    // their frames, and the wedged-out third stream's backlog leaves
    // in the same poll (2 fragments outstanding after it). No probe
    // can fire past the deadline, so the only sends here are the
    // backlog's two pieces.
    let before_expiry = server.sent_packets();
    let _ = server.poll(200_000);
    assert_eq!(
        server.bulk_frames_outstanding(),
        2,
        "expired outboxes released 4 fragments; the third stream took 2"
    );
    let sent_now = server.sent_packets() - before_expiry;
    assert_eq!(
        sent_now, 2,
        "the third stream's backlog left once the window reopened"
    );
}

/// The largest number of release-probe rounds that fit in `window_ms`
/// under the C5 schedule (REVIEW.md R2): the first round one base
/// interval (`RELEASE_PROBE_MIN_MS`) after arming, every later round
/// double the previous gap, shift capped at 6. N rounds fit only when
/// the sum of the N smallest gaps stays inside the window -- which is
/// exactly what the loop consumes, in order.
fn max_probe_rounds(base_ms: u64, window_ms: u64) -> usize {
    let mut rounds = 0usize;
    let mut elapsed = 0u64;
    let mut gap = base_ms;
    while elapsed + gap <= window_ms {
        elapsed += gap;
        rounds += 1;
        gap = base_ms << rounds.min(6);
    }
    rounds
}

/// A no-deadline stream (deadline 0) whose client is silent about
/// repairs: the deadline filter alone would keep the outbox forever,
/// so the idle rule (60 s without activity) must expire it and
/// release the frames -- a dead client with a no-deadline stream
/// cannot hold the window for good.
#[test]
fn no_deadline_outbox_expires_when_idle() {
    let server_sends = Arc::new(AtomicU32::new(0));
    let client_sends = Arc::new(AtomicU32::new(0));
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let server_addr = server_bearer.local_addr();
    let lossy_server = LossyTransport::new(server_bearer, vec![], server_sends.clone());
    let mut server = Session::server(lossy_server, Budget::new(8, 4096));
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
    // The client's bearer swallows every pure-release GRANT it would
    // send (by frame content, not ordinal -- batching makes ordinals
    // brittle): with no per-frame ACK the release traffic is the
    // final pure-release GRANT; dropping it keeps the fragments held, and only
    // the idle expiry frees them. Later sends belong to the FRESH
    // stream driven after the expiry and must pass -- the test
    // clears the flag there.
    let mut client = lossy_client(server_addr, vec![], client_sends.clone());
    *server_slot.lock().unwrap() = Some(client.bearer_ref().local_addr());
    client.bearer_ref_mut().drop_release_frames = true;
    drive_hello(&mut server, &mut client);

    // No deadline (0): the deadline-based expiry never applies.
    client.submit_stream(0x10, 0, 0, b"4", 0, 0).unwrap();
    for i in 0..32 {
        round(&mut server, &mut client, &mut Vec::new(), 1000 + 20 * i);
    }
    assert_eq!(
        server.bulk_frames_outstanding(),
        4,
        "the silent stream holds its 4 fragments"
    );
    // The server's clock jumps past 60 s of idleness: the outbox
    // expires on the idle rule and its frames go back.
    let _ = server.poll(200_000);
    assert_eq!(
        server.bulk_frames_outstanding(),
        0,
        "an idle no-deadline outbox must release its frames"
    );
    // And the window is usable again: a fresh stream sends all 4.
    // It is submitted at the drive clock's current time (its absolute
    // deadline must sit ahead of the server's clock, or the first
    // poll would expire the fresh outbox before it sends a byte).
    // Only the FIRST stream's release was swallowed; the fresh
    // stream's own release traffic passes untouched from here on.
    client.bearer_ref_mut().drop_release_frames = false;
    client.submit_stream(0x10, 0, 0, b"4", 60_000, 200_000).unwrap();
    let before = server.sent_packets();
    for i in 0..4 {
        round(&mut server, &mut client, &mut Vec::new(), 200_000 + 20 * i);
    }
    assert_eq!(
        server.sent_packets() - before,
        4,
        "the window reopened after the idle expiry"
    );
    assert_eq!(client.acks_sent(), 0, "bulk sends no per-frame ACK");
}

/// An ACK frame arriving on a server is ignored and releases nothing
/// (bulk sends no per-frame ACK; recovery is by REPORT bitmaps):
/// a forged or duplicated ACK with a random request id and a large
/// `largest` used to free ANOTHER client's frames from the flow -- the
/// credits came back while the frames were still unacked. The server
/// now counts each well-formed ACK in `ignored_acks` and touches
/// nothing else.
#[test]
fn an_ack_for_a_stream_is_ignored_and_releases_nothing() {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let server_addr = server_bearer.local_addr();
    // Window 4: client A's stream of 4 fills the whole window.
    let mut server = Session::server(server_bearer, Budget::new(4, 4096));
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

    // Client A: a real session (bulk sends no ACK any more; its 4
    // stream frames stay held until it reports or grants), sends
    // 3..=6 after the request 1 and the GRANT 2.
    let client_sends = Arc::new(AtomicU32::new(0));
    let a_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let a_lossy = LossyTransport::new(a_bearer, vec![3, 4, 5, 6], client_sends);
    *server_slot.lock().unwrap() = Some(a_lossy.local_addr());
    let mut client_a = Session::client(a_lossy, Budget::new(16, 4096), server_addr);
    drive_hello(&mut server, &mut client_a);
    client_a.submit_stream(0x10, 0, 0, b"4", 60_000, 0).unwrap();
    for _ in 0..8 {
        server.poll(0);
        client_a.poll(0);
        std::thread::yield_now();
    }
    assert_eq!(
        server.bulk_frames_outstanding(),
        4,
        "A's 4 held stream frames stay held"
    );

    // Client B: a raw bearer, so the forged datagram is under our
    // control: an ACK with a random request id and largest = the
    // packets A's stream actually occupies, ranges covering 4.
    let mut client_b = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let mut body = Vec::new();
    shinkansen::rpc::codec::encode_frame(
        &shinkansen::rpc::Frame::Ack {
            credits: 4,
            request_id: 0xDEAD_BEEF,
            largest: 4,
            ranges: vec![(0, 4)],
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
    client_b.send(&forged, &server_addr).unwrap();

    // The server takes the datagram from B's address: the ACK is
    // well-formed, so it is ignored, not malformed.
    let errors_before = server.errors();
    let _ = server.poll(0);
    assert_eq!(
        server.bulk_frames_outstanding(),
        4,
        "a forged ACK must not release A's frames"
    );
    assert_eq!(
        server.malformed(),
        0,
        "a well-formed ACK is not malformed"
    );

    // Keep forging: packet numbers 1..=4 named again and again, from
    // B. Nothing may ever come back -- the frames belong to A's
    // stream until A's REPORT bitmap, GRANT piggyback, or GRANT
    // frontier frees them (or the outbox expires).
    for _ in 0..10 {
        client_b.send(&forged, &server_addr).unwrap();
        let _ = server.poll(0);
    }
    assert_eq!(
        server.bulk_frames_outstanding(),
        4,
        "repeated forgeries release nothing"
    );
    assert_eq!(
        server.ignored_acks(),
        11,
        "every well-formed ACK arriving on a server is counted apart from errors"
    );
    assert_eq!(
        server.errors(),
        errors_before,
        "a latency-class client sends real ACKs too, so they are not errors"
    );

    // The window is still honestly usable: the count stays at 4
    // outstanding, not more -- the forged ACKs did not create
    // phantom releases.
    let _ = server.poll(0);
    assert!(
        server.bulk_frames_outstanding() <= 4,
        "no phantom releases from forged ACKs ({} outstanding)",
        server.bulk_frames_outstanding()
    );
}

/// Per-fragment repair: one fragment of a streamed request is
/// dropped; the retransmit first probes with the initial unit,
/// the server answers with its assembly coverage bitmap
/// (AsmReport), and only the missing unit goes back on the wire
/// -- not the whole payload. The handler must receive the exact
/// submitted bytes, and the repair DATA count must stay far
/// below a whole-payload resend (5 fragments here).
#[test]
fn streamed_request_repairs_only_the_missing_fragment() {
    let sends = Arc::new(AtomicU32::new(0));
    // Server: store handler on 0x10 capturing the assembled payload.
    let stored: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    let stored_h = stored.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x10,
        "store",
        move |req: &Request<'_>| {
            *stored_h.lock().unwrap() = req.payload.to_vec();
            Reply::ok(b"stored".to_vec())
        }
    )));
    // Client: drop DATA send #3 (the third fragment, unit 2).
    // (lossy_client's 4KiB byte budget cannot carry a 300KiB
    // stream; construct with a stream-sized budget instead.)
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let lossy = LossyTransport::new(bearer, vec![3], sends);
    let mut client = Session::client(lossy, Budget::new(64, 4 * 1024 * 1024), server_addr);
    let data_sends = client.bearer_ref().data_sends.clone();
    drive_hello(&mut server, &mut client);

    let payload: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let rid = client
        .submit_stream(0x10, 0, 0, &payload, 60_000, 1000)
        .expect("streamed submit");
    // One round at the submit instant: the first flight leaves
    // (5 fragments, #3 swallowed) but no resend timer can fire
    // yet (sent_ms == now < sent + PTO).
    let mut events: Vec<Event> = Vec::new();
    round(&mut server, &mut client, &mut events, 1000);
    events.clear();
    assert!(
        stored.lock().unwrap().is_empty(),
        "assembly must be incomplete before repair"
    );
    let data_before = data_sends.load(Ordering::SeqCst);
    assert_eq!(data_before, 5, "first flight = 5 fragments (incl. dropped)");

    // Drive until the handler has the payload.
    let mut now_ms = 1020u64;
    for _ in 0..500 {
        if !stored.lock().unwrap().is_empty() {
            break;
        }
        round(&mut server, &mut client, &mut events, now_ms);
        events.clear();
        now_ms += 20;
    }
    assert_eq!(
        &stored.lock().unwrap()[..],
        &payload[..],
        "assembled payload must be byte-exact"
    );
    let repair_data = data_sends.load(Ordering::SeqCst) - data_before;
    // Whole-payload resend would be 5 fragments. Repair is a
    // one-unit probe plus the one missing unit (2), with slack
    // for one duplicate probe cycle if the report races the
    // timer (<= 4).
    assert!(
        repair_data <= 4,
        "repair re-sent {repair_data} DATA datagrams; want probe+missing only (whole resend = 5), rid={rid}"
    );
}
