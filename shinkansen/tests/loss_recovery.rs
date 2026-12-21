//! Loss-recovery mechanisms under deterministic loss (protocol.md,
//! sections 7 and 8): the shared Lossy injector
//! (tests/support/lossy.rs) against real io_uring sessions with the
//! wall clock, one test per mechanism:
//!
//! T1 `request_fragment_loss_is_repaired_with_only_the_missing_fragment`
//!    -- a fragmented streamed request loses fragments on the
//!    SERVER's receive side; the ASM_REPORT bitmap repair must
//!    re-send only the uncovered fragments (the client's total
//!    datagrams stay far below a whole-payload re-send), the
//!    handler runs exactly once, and the assembled payload is
//!    byte-exact.
//! T2 `lost_first_grant_does_not_wedge_the_stream` -- the client's
//!    initial GRANT is dropped; the repair tick must re-send the
//!    cumulative grant while the head unit is unheard
//!    (check_incomplete_units), so the stream completes in well
//!    under the deadline instead of running to it.
//! T3 `dropped_limit_is_repeated_until_the_client_sees_it` -- the
//!    server's LIMIT frame is dropped on the CLIENT's receive side;
//!    the server repeats it every LIMIT_REPEAT_MS on later arrivals
//!    until the client's effective cap converges to the advertised
//!    value.
//! T4 `recovery_is_clean` -- the same request shapes under loss on
//!    BOTH wire directions; afterwards both rings must be exactly
//!    balanced (userspace_free == kernel_usable), zero slot
//!    rejections and zero failed sends: recovery must not corrupt
//!    buffer accounting.
//!
//! LOSS DIRECTIONS (each helper states its own): wrapping the
//! SERVER's bearer in Lossy with `every_rx` drops datagrams the
//! server would have received -- a CLIENT datagram lost on the
//! wire. Wrapping the CLIENT's bearer with `every_rx` drops
//! datagrams the client's socket yields -- a SERVER datagram lost
//! on the wire. `every_tx` on the client's bearer swallows
//! datagrams the client queues before they reach its socket -- a
//! CLIENT datagram lost on the wire.
//!
//! `WireObserver` makes "the dropped datagram was the LIMIT / the
//! GRANT" an asserted fact instead of a hope: it records the
//! frame-type byte (offset 5 of the datagram header, protocol.md
//! section 2) and the 1-based ordinal of EVERY datagram it yields
//! or is handed, dropped ones included. It must sit INNER to a
//! Lossy to see true RX ordinals (the Lossy polls it before
//! dropping) and OUTER to see true TX ordinals (it records before
//! the Lossy swallows). Lossy drops exactly the ordinals that are
//! multiples of its period, so "ordinal o was dropped" follows
//! from the observer's records plus arithmetic.

mod support;

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use shinkansen::bearer::{BatchIoUring, Bearer, OwnedRecv, RecycleQueue};
use shinkansen::client::session::Session;
use shinkansen::config::{FRAME_BYTES_BLK, LIMIT_REPEAT_MS, Limits};
use shinkansen::rpc::codec::encode_frame;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::rpc::frame::{FRAME_TYPE_DATA, FRAME_TYPE_GRANT, FRAME_TYPE_LIMIT};
use shinkansen::rpc::wire::encode_datagram;
use shinkansen::rpc::{Frame, Header, HeaderSpec, VER};
use shinkansen::transport::Budget;

use support::lossy::Lossy;

/// The client's advertised cap before any LIMIT arrives
/// (`advertised_smalls` starts at usize::MAX).
const LIMIT_SENTINEL: u64 = u64::MAX;

/// T3: the server's outstanding-smalls ceiling. Above occupier +
/// allowance (48 + 32) so the lone client's advertised cap sits
/// BELOW the ceiling -- that is the condition under which the
/// LIMIT repeat fires at all (`adjust_advertised_limit`: a cap at
/// the ceiling never repeats, because nothing changed and
/// `cap < ceiling` is false).
const T3_CEILING: usize = 128;

/// T3: dedup-window slots the occupier client fills before the
/// client under test connects, pinning its advertised cap at
/// ceiling - occupier = 80.
const T3_OCCUPIER_SLOTS: usize = 48;

/// T3: retry cadence for the handshake (matches the engine's
/// HELLO_RETRY_MS, which is pub(crate) and not importable here).
/// The first LIMIT is sent at the retry HELLO's arrival.
const T3_RETRY_MS: u64 = 100;

fn bind() -> BatchIoUring {
    BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap()
}

fn ms(start: &Instant) -> u64 {
    start.elapsed().as_millis() as u64
}

/// The frame-type byte: offset 5 of the datagram header (after the
/// 4-byte magic and the version byte).
fn frame_byte(bytes: &[u8]) -> u8 {
    if bytes.len() > 5 {
        bytes[5]
    } else {
        0
    }
}

/// The two-sided buffer accounting and the error counters, for
/// assertion messages.
fn ring_report<B: Bearer>(b: &B) -> String {
    let (ready, recycle, dropq, free, kernel) = b.ring_buffers();
    let (enobufs, rx_errno) = b.rx_errors();
    let (rearm, rearm_errno) = b.rearm_failures();
    let (tx_failed, tx_errno, tx_bytes, tx_segs) = b.tx_failed();
    let (double_returns, unposted, take_mismatch) = b.slot_rejections();
    format!(
        "ready={ready} recycle={recycle} dropq={dropq} userspace_free={free} kernel_usable={kernel} \
         rx_errors=({enobufs}, {rx_errno}) rearm_failures=({rearm}, {rearm_errno}) \
         tx_failed=({tx_failed}, {tx_errno}, {tx_bytes}, {tx_segs}) \
         slot_rejections=({double_returns}, {unposted}, {take_mismatch})"
    )
}

/// Drain the wrapper's zero-copy receive, releasing in the loop,
/// until `quiet` consecutive polls find nothing, so every handle is
/// back on its ring when the accounting is read.
fn settle_recycling<B: Bearer>(b: &mut B, quiet: Duration) {
    let mut quiet_since = Instant::now();
    while quiet_since.elapsed() < quiet {
        match b.poll_recv_owned().unwrap() {
            Some((h, _)) => {
                b.recycle_owned(h);
                quiet_since = Instant::now();
            }
            None => std::thread::sleep(Duration::from_micros(100)),
        }
    }
}

// ---------------------------------------------------------------------------
// WireObserver: the ordinals-and-frame-types recorder.
// ---------------------------------------------------------------------------

/// A pass-through bearer that records (rx?, 1-based ordinal, frame
/// type) for every datagram it yields (RX) or is handed (TX),
/// dropped ones included. Everything else forwards untouched.
struct WireObserver<B: Bearer> {
    inner: B,
    rx_seen: usize,
    tx_seen: usize,
    events: Mutex<Vec<(bool, usize, u8)>>,
}

impl<B: Bearer> WireObserver<B> {
    fn new(inner: B) -> Self {
        Self {
            inner,
            rx_seen: 0,
            tx_seen: 0,
            events: Mutex::new(Vec::new()),
        }
    }

    fn record(&mut self, rx: bool, frame: u8) {
        let ordinal = if rx {
            self.rx_seen += 1;
            self.rx_seen
        } else {
            self.tx_seen += 1;
            self.tx_seen
        };
        self.events.lock().unwrap().push((rx, ordinal, frame));
    }

    /// The recorded (rx?, ordinal, frame type) triples so far.
    fn observed(&self) -> Vec<(bool, usize, u8)> {
        self.events.lock().unwrap().clone()
    }

    /// The 1-based ordinal of the FIRST datagram of `frame` in the
    /// given direction, if any was observed at all.
    fn first_ordinal(&self, rx: bool, frame: u8) -> Option<usize> {
        self.observed()
            .into_iter()
            .find(|&(r, _, f)| r == rx && f == frame)
            .map(|(_, o, _)| o)
    }

    /// How many observed datagrams of `rx` sit at ordinals that are
    /// multiples of `every`: exactly what a Lossy(every) outside
    /// this observer drops.
    fn drop_count(&self, rx: bool, every: usize) -> usize {
        if every == 0 {
            return 0;
        }
        self.observed()
            .into_iter()
            .filter(|&(r, o, _)| r == rx && o % every == 0)
            .count()
    }

    fn inner(&self) -> &B {
        &self.inner
    }

    fn inner_mut(&mut self) -> &mut B {
        &mut self.inner
    }

    /// Datagrams handed over so far, dropped ones included.
    fn tx_count(&self) -> usize {
        self.tx_seen
    }
}

impl<B: Bearer> Bearer for WireObserver<B> {
    type Peer = B::Peer;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        self.record(false, frame_byte(bytes));
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        for (_, bytes) in batch {
            self.record(false, frame_byte(bytes));
        }
        self.inner.send_batch(batch)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> io::Result<usize> {
        self.record(false, frame_byte(header));
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        for (header, _) in items {
            self.record(false, frame_byte(header));
        }
        self.inner.send_gathers(peer, items)
    }

    fn submit_tx(&mut self) -> io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        let out = self.inner.poll_recv(buf)?;
        if let Some((n, _)) = &out {
            self.record(true, frame_byte(&buf[..*n]));
        }
        Ok(out)
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> io::Result<Option<(OwnedRecv, Self::Peer)>> {
        let out = self.inner.poll_recv_owned()?;
        if let Some((h, _)) = &out {
            self.record(true, frame_byte(h.as_slice()));
        }
        Ok(out)
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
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

    fn gso_stats(&self) -> (usize, usize, usize, usize) {
        self.inner.gso_stats()
    }

    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        self.inner.tx_failed()
    }

    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        self.inner.ring_buffers()
    }

    fn rx_errors(&self) -> (u64, i32) {
        self.inner.rx_errors()
    }

    fn rearm_failures(&self) -> (u64, i32) {
        self.inner.rearm_failures()
    }

    fn slot_rejections(&self) -> (u64, u64, u64) {
        self.inner.slot_rejections()
    }

    fn take_mismatch(&self) -> u64 {
        self.inner.take_mismatch()
    }

    fn recycle_lock_missed(&self) -> u64 {
        self.inner.recycle_lock_missed()
    }

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

// ---------------------------------------------------------------------------
// Handlers.
// ---------------------------------------------------------------------------

/// Reassembles a fragmented streamed request: runs ONCE per
/// assembled request, captures the payload for byte-exactness, and
/// answers with a small OK reply.
struct StoreHandler {
    calls: Arc<AtomicUsize>,
    got: Arc<Mutex<Vec<u8>>>,
    reply: &'static [u8],
}

impl RpcHandler for StoreHandler {
    fn name(&self) -> &'static str {
        "store"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        *self.got.lock().unwrap() = req.payload.to_vec();
        HandlerOutcome::Reply(Reply::ok(self.reply.to_vec()))
    }
}

/// A two-unit streamed reply, each unit's body exactly
/// FRAME_BYTES_BLK bytes (one fragment datagram per unit).
struct TwoUnitHandler {
    calls: Arc<AtomicUsize>,
}

impl RpcHandler for TwoUnitHandler {
    fn name(&self) -> &'static str {
        "two_units"
    }
    fn tag(&self) -> u8 {
        0x11
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let unit = vec![0xCDu8; FRAME_BYTES_BLK];
        HandlerOutcome::Stream(vec![Reply::ok(unit.clone()), Reply::ok(unit)])
    }
}

/// Small echo for T3's occupier client.
struct EchoHandler;

impl RpcHandler for EchoHandler {
    fn name(&self) -> &'static str {
        "echo"
    }
    fn tag(&self) -> u8 {
        0x12
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Reply(Reply::ok(b"e".to_vec()))
    }
}

// ---------------------------------------------------------------------------
// T1: per-fragment repair of a streamed request (server RX loss).
// ---------------------------------------------------------------------------

/// T1 pair: the SERVER's bearer is the Lossy one -- `every_rx`
/// drops datagrams the server would have received, i.e. CLIENT
/// datagrams lost on the wire (request fragments, the grant,
/// repair probes). `every_tx` is 0: server datagrams (the
/// ASM_REPORT, the reply) always arrive.
#[test]
fn request_fragment_loss_is_repaired_with_only_the_missing_fragment() {
    let server_inner = bind();
    let server_addr = server_inner.local_addr();
    let lossy_server = Lossy::new(server_inner, 3, 0);
    let mut server = Session::server(lossy_server, Budget::new(64, 4096));
    let calls = Arc::new(AtomicUsize::new(0));
    let got = Arc::new(Mutex::new(Vec::new()));
    server.add_handler(Box::new(StoreHandler {
        calls: calls.clone(),
        got: got.clone(),
        reply: b"done",
    }));

    let mut client = Session::client(
        WireObserver::new(bind()),
        Budget::new(64, 4 * 1024 * 1024),
        server_addr,
    );
    support::drive_handshake(&mut client, &mut server);

    // 5 fragments of FRAME_BYTES_BLK: the first flight drops
    // fragments 2 and 5 (server RX ordinals 3 and 6, after the
    // handshake's HELLO at ordinal 1).
    let payload = vec![0xA5u8; 5 * FRAME_BYTES_BLK];
    let fragments = payload.len().div_ceil(FRAME_BYTES_BLK);
    assert!(
        fragments >= 5,
        "T1 precondition: the request must be fragmented ({fragments} fragments)"
    );

    let start = Instant::now();
    let sent_before = client.bearer_ref().sent_packets();
    let rid = client
        .submit_stream(0x10, 0, 0, &payload, 10_000, ms(&start))
        .expect("submit_stream");

    let failure = |client: &Session<WireObserver<BatchIoUring>>, server: &Session<Lossy<BatchIoUring>>| {
        format!(
            "\nT1: fragments expected {fragments}, client sent_packets delta {}, \
             server received_packets {} (rx_seen {} rx_dropped {}), handler calls {}, \
             server.request_assemblies() {}, server sent_packets {}, client received_packets {}, \
             client malformed {}, client RX (ordinal, frame) {:?}, client TX (ordinal, frame) {:?}",
            client.bearer_ref().sent_packets() - sent_before,
            server.bearer_ref().received_packets(),
            server.bearer_ref().rx_seen(),
            server.bearer_ref().rx_dropped(),
            calls.load(Ordering::Relaxed),
            server.request_assemblies(),
            server.bearer_ref().sent_packets(),
            client.bearer_ref().received_packets(),
            client.malformed(),
            client.bearer_ref().observed().into_iter().filter(|r| r.0).map(|r| (r.1, r.2)).collect::<Vec<_>>(),
            client.bearer_ref().observed().into_iter().filter(|r| !r.0).map(|r| (r.1, r.2)).collect::<Vec<_>>(),
        )
    };

    let mut reply_body: Option<Vec<u8>> = None;
    let mut last_chunk: Option<Vec<u8>> = None;
    let mut error_chunk: Option<String> = None;
    let mut timed_out = false;
    while reply_body.is_none() && !timed_out {
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "T1: no completion within 3 s (error chunk {:?}){}",
            error_chunk,
            failure(&client, &server)
        );
        let now = ms(&start);
        let _ = server.poll(now);
        for ev in client.poll(now) {
            match ev {
                Event::Completed { request_id, reply } if request_id == rid => {
                    let Reply::Ok { body } = reply else {
                        panic!("T1: expected an Ok reply{}", failure(&client, &server));
                    };
                    reply_body = Some(body.to_vec());
                }
                // A streamed submit registers a receiving state, so
                // the handler's SMALL reply surfaces as a one-unit
                // stream: a StreamChunk carrying the body, then
                // StreamCompleted.
                Event::StreamChunk { request_id, reply, .. } if request_id == rid => {
                    match reply {
                        Reply::Ok { body } => last_chunk = Some(body.to_vec()),
                        Reply::Err { code, message } => {
                            error_chunk = Some(format!("{code}/{message}"))
                        }
                        _ => {}
                    }
                }
                Event::StreamCompleted { request_id, .. } if request_id == rid => {
                    reply_body = last_chunk.take();
                }
                Event::TimedOut { .. } => timed_out = true,
                _ => {}
            }
        }
        // A second server pass moves retransmits and follow-ups along.
        let _ = server.poll(ms(&start));
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !timed_out,
        "T1: the request timed out instead of completing{}",
        failure(&client, &server)
    );
    let body = reply_body.expect("completed");
    assert_eq!(
        &body[..],
        b"done",
        "T1: the completed reply must be the handler's{}",
        failure(&client, &server)
    );

    // The loss was live: the first flight lost fragments 2 and 5.
    assert!(
        server.bearer_ref().rx_dropped() >= 2,
        "T1: the loss injector must have swallowed the two first-flight fragments{}",
        failure(&client, &server)
    );
    // The repair went through the assembly exactly once.
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "T1: the handler must run exactly once{}",
        failure(&client, &server)
    );
    assert_eq!(
        &got.lock().unwrap()[..],
        &payload[..],
        "T1: the assembled payload must be byte-exact{}",
        failure(&client, &server)
    );
    // The repair cost bound: a whole-payload re-send would be
    // `fragments` DATA datagrams (plus probes); per-step repair
    // (REVIEW.md R1 step 4, decision D6: 16 KiB steps) re-sends only
    // the uncovered steps. The count is the client's DATA-frame
    // datagrams (the fragments themselves, first flight and repairs
    // alike) -- grants, reports, resends and releases are
    // repair/control traffic, not payload. The bound admits the
    // probe and the missing fragments, but not a second full flight.
    // Two honest additions. The step bounds cut through frames, so a
    // repaired frame can cost one more small datagram (its sliver):
    // the slack of 4 covers that for the two intended losses. And the
    // injector keeps dropping while the repair is in flight (a third
    // of the traffic in some runs): every dropped datagram beyond the
    // two intended ones may cost one re-send, so each is allowed one.
    let dropped = server.bearer_ref().rx_dropped();
    let extra_drops = usize::try_from(dropped.saturating_sub(2)).unwrap_or(usize::MAX);
    let bound = 2 * fragments + 4 + extra_drops;
    let sent_delta = client.bearer_ref().sent_packets() - sent_before;
    let data_sent = client
        .bearer_ref()
        .observed()
        .into_iter()
        .filter(|&(rx, _, f)| !rx && f == FRAME_TYPE_DATA)
        .count();
    assert!(
        data_sent < bound,
        "T1: repair must re-send only the missing steps, not the payload: \
         fragments expected {fragments} (bound {bound} for {dropped} dropped), client DATA datagrams sent {data_sent} \
         (total datagrams sent incl. control {sent_delta}){}",
        failure(&client, &server)
    );
    println!(
        "T1 ok: fragments={fragments} DATA datagrams sent={data_sent} (bound {}) \
         total_sent_delta={sent_delta} elapsed={:?} \
         server rx_seen={} rx_dropped={} handler_calls={} assemblies={}",
        2 * fragments + 4,
        start.elapsed(),
        server.bearer_ref().rx_seen(),
        server.bearer_ref().rx_dropped(),
        calls.load(Ordering::Relaxed),
        server.request_assemblies(),
    );
}

// ---------------------------------------------------------------------------
// T2: a lost first GRANT must not wedge the stream (client TX loss).
// ---------------------------------------------------------------------------

fn two_unit_server() -> (Session<BatchIoUring>, SocketAddr, Arc<AtomicUsize>) {
    let mut server = Session::server(bind(), Budget::new(64, 4096));
    let calls = Arc::new(AtomicUsize::new(0));
    server.add_handler(Box::new(TwoUnitHandler { calls: calls.clone() }));
    let addr = server.bearer_ref().local_addr();
    (server, addr, calls)
}

/// T2 client: the CLIENT's bearer is the Lossy one, wrapped in the
/// observer on the OUTSIDE so TX ordinals count what the session
/// queued before the Lossy swallows any of it. `every_tx` drops
/// CLIENT datagrams before they reach the client's socket (the
/// grant, reports, regrants, releases); `every_rx` is 0.
fn obs_lossy_client(
    server_addr: SocketAddr,
    every_tx: usize,
) -> Session<WireObserver<Lossy<BatchIoUring>>> {
    let lossy = Lossy::new(bind(), 0, every_tx);
    let obs = WireObserver::new(lossy);
    Session::client(obs, Budget::new(64, 4 * 1024 * 1024), server_addr)
}

#[test]
fn lost_first_grant_does_not_wedge_the_stream() {
    // The GRANT is the second datagram of submit_stream's flush:
    // submit_stream queues the request first, then send_grant. With
    // the handshake's HELLO as TX ordinal 1, the grant is TX
    // ordinal 3. every_tx = 3 drops exactly that ordinal; the next
    // drop (ordinal 6) is the post-completion release, after the
    // assertions' subject. The dry run below confirms the ordinal
    // on the wire instead of assuming it.

    // ---- dry run: no loss; find the grant's TX ordinal ----
    let (mut server, addr, _calls_dry) = two_unit_server();
    let mut client = obs_lossy_client(addr, 0);
    support::drive_handshake(&mut client, &mut server);
    let tx_after_handshake: usize = client
        .bearer_ref()
        .observed()
        .into_iter()
        .filter(|&(rx, _, _)| !rx)
        .map(|(_, o, _)| o)
        .max()
        .unwrap_or(0);
    assert_eq!(
        tx_after_handshake, 1,
        "T2 dry: the handshake must send exactly one datagram (the HELLO)"
    );

    let start = Instant::now();
    let rid = client
        .submit_stream(0x11, 0, 0, b"2", 30_000, ms(&start))
        .expect("submit_stream");
    let mut dry_completed = 0usize;
    while dry_completed == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "T2 dry: the stream never completed without loss"
        );
        let now = ms(&start);
        let _ = server.poll(now);
        for ev in client.poll(now) {
            if let Event::StreamCompleted { request_id, .. } = ev {
                assert_eq!(request_id, rid);
                dry_completed += 1;
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let grant_ord = client
        .bearer_ref()
        .first_ordinal(false, FRAME_TYPE_GRANT)
        .expect("T2 dry: the client must send a GRANT for the stream");
    let k = client.bearer_ref().tx_count() - tx_after_handshake;
    println!(
        "T2 dry: grant TX ordinal={grant_ord}, K={k} client datagrams from submit to completion"
    );

    // ---- loss run: drop exactly the grant's ordinal ----
    let every_tx = grant_ord;
    let (mut server, addr, calls) = two_unit_server();
    let mut client = obs_lossy_client(addr, every_tx);
    support::drive_handshake(&mut client, &mut server);

    let start = Instant::now();
    let rid = client
        .submit_stream(0x11, 0, 0, b"2", 30_000, ms(&start))
        .expect("submit_stream");

    let failure = |client: &Session<WireObserver<Lossy<BatchIoUring>>>,
                   server: &Session<BatchIoUring>,
                   elapsed: Duration| {
        format!(
            "\nT2: elapsed {elapsed:?}, client tx_dropped {}, server grants_received {}, \
             server.stream_outboxes_ungranted() {}, server.stream_outboxes() {}, \
             handler calls {}, client TX ordinals {:?}",
            client.bearer_ref().inner().tx_dropped(),
            server.grants_received(),
            server.stream_outboxes_ungranted(),
            server.stream_outboxes(),
            calls.load(Ordering::Relaxed),
            client
                .bearer_ref()
                .observed()
                .into_iter()
                .filter(|&(rx, _, _)| !rx)
                .map(|(_, o, f)| (o, f))
                .collect::<Vec<_>>(),
        )
    };

    let mut chunks: Vec<u32> = Vec::new();
    let mut bodies_ok = true;
    let mut delivered: Option<usize> = None;
    let mut ungranted_capture: Option<usize> = None;
    while delivered.is_none() {
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "T2: no StreamCompleted within 1 s -- the wedge case runs to the full deadline{}",
            failure(&client, &server, start.elapsed())
        );
        let now = ms(&start);
        let _ = server.poll(now);
        // The outbox exists the moment the request arrives; before
        // the repair re-grant lands (~50 ms), it must still be
        // UNGRANTED -- the direct fingerprint of the lost grant.
        if ungranted_capture.is_none() && server.stream_outboxes() > 0 {
            ungranted_capture = Some(server.stream_outboxes_ungranted());
        }
        for ev in client.poll(now) {
            match ev {
                Event::StreamChunk { request_id, message_seq, reply } if request_id == rid => {
                    if let Reply::Ok { body } = reply {
                        bodies_ok &= body.len() == FRAME_BYTES_BLK;
                    } else {
                        bodies_ok = false;
                    }
                    chunks.push(message_seq);
                }
                Event::StreamCompleted { request_id, delivered: d } if request_id == rid => {
                    delivered = Some(d);
                }
                Event::TimedOut { .. } => panic!(
                    "T2: the stream ran to its deadline: the lost first GRANT wedged it{}",
                    failure(&client, &server, start.elapsed())
                ),
                _ => {}
            }
        }
        // A second server pass moves retransmits and follow-ups along.
        let _ = server.poll(ms(&start));
        std::thread::sleep(Duration::from_millis(1));
    }
    let elapsed = start.elapsed();

    // The grant really was the dropped datagram.
    assert_eq!(
        ungranted_capture,
        Some(1),
        "T2: the server's stream outbox must sit UNGRANTED before the repair \
         re-grant lands -- that is the lost first GRANT{}",
        failure(&client, &server, elapsed)
    );
    let loss_grant_ord = client
        .bearer_ref()
        .first_ordinal(false, FRAME_TYPE_GRANT)
        .expect("T2: the client must have queued the grant");
    assert_eq!(
        loss_grant_ord, grant_ord,
        "T2: the grant's TX ordinal must match the dry run{}",
        failure(&client, &server, elapsed)
    );
    assert_eq!(
        loss_grant_ord % every_tx,
        0,
        "T2: the grant's ordinal must be a multiple of every_tx={every_tx} so the \
         Lossy dropped it and nothing earlier{}",
        failure(&client, &server, elapsed)
    );
    assert!(
        client.bearer_ref().inner().tx_dropped() >= 1,
        "T2: the loss injector must have swallowed the grant{}",
        failure(&client, &server, elapsed)
    );
    assert_eq!(
        client.bearer_ref().inner().tx_dropped() as usize,
        client.bearer_ref().drop_count(false, every_tx),
        "T2: Lossy must have dropped exactly the multiples of every_tx={every_tx}{}",
        failure(&client, &server, elapsed)
    );

    // The mechanism: the repair tick's re-grant unblocked the pump.
    assert!(
        server.grants_received() >= 1,
        "T2: the repair re-grant must reach the server{}",
        failure(&client, &server, elapsed)
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "T2: the handler must run exactly once{}",
        failure(&client, &server, elapsed)
    );
    assert!(
        bodies_ok,
        "T2: both units must deliver as FRAME_BYTES_BLK-byte bodies{}",
        failure(&client, &server, elapsed)
    );
    assert_eq!(
        chunks,
        vec![1, 2],
        "T2: both units must deliver in order{}",
        failure(&client, &server, elapsed)
    );
    assert_eq!(
        delivered,
        Some(2),
        "T2: one StreamCompleted with 2 delivered{}",
        failure(&client, &server, elapsed)
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "T2: the stream must complete in well under the deadline{}",
        failure(&client, &server, elapsed)
    );
    println!(
        "T2 ok: StreamCompleted after {elapsed:?} (every_tx={every_tx} dropped the grant at \
         TX ordinal {grant_ord}), chunks={chunks:?}, tx_dropped={}, grants_received={}",
        client.bearer_ref().inner().tx_dropped(),
        server.grants_received(),
    );
}

// ---------------------------------------------------------------------------
// T3: a dropped LIMIT is repeated until the client sees it (client RX loss).
// ---------------------------------------------------------------------------

/// One pure-release GRANT for an UNKNOWN stream, sent raw from the
/// client's socket (grants.rs's raw-release shape): the server's
/// per-arrival adjust runs for the client's peer -- which is where
/// the LIMIT repeat fires -- and the release is otherwise silent,
/// so it adds NO datagram to the client's receive stream. The
/// trickle of these keeps the repeats firing while leaving the
/// client's RX ordinals to the repeats alone (consecutive repeats
/// land on consecutive ordinals, and one of any two is delivered).
fn send_pure_release(
    raw: &mut BatchIoUring,
    addr: &SocketAddr,
    session_id: u32,
    request_id: u64,
    released_to: u32,
) {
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
        type_: shinkansen::rpc::frame::FRAME_TYPE_GRANT,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: session_id as u64,
        packet_number: 1,
    });
    let mut datagram = Vec::new();
    encode_datagram(&header, &body, &mut datagram);
    raw.send(&datagram, addr).unwrap();
}

struct T3Out {
    /// The client's advertised cap when the first request completed.
    advertised_at_r1_done: u64,
    /// The advertised cap at the end (the dry run's `want`).
    advertised_final: u64,
    /// Virtual ms when the client first held a cap (None: never).
    limit_seen_ms: Option<u64>,
    /// Virtual ms when the client first held a cap after the
    /// request completed (None: the repeats never landed).
    converged_ms: Option<u64>,
    /// The RX ordinal of the first LIMIT on the wire.
    first_limit_ordinal: Option<usize>,
    /// What the server last advertised to the client.
    want: u64,
    rx_dropped: u64,
    rx_seen: u64,
    session_received: usize,
    r1_chunks: usize,
    r1_completed: bool,
}

/// Build the T3 pair and drive it. `every_rx` is the client's Lossy
/// receive period (0 = no loss); `converge_cap_ms` bounds the
/// release trickle's virtual clock. LOSS DIRECTION: `every_rx` on
/// the CLIENT's bearer drops SERVER datagrams on the wire (the
/// LIMIT, reply fragments); `every_tx` is 0.
///
/// Drive shape: the handshake takes one clock-jump retry (t=0,
/// t=RETRY_MS) so the first LIMIT is sent at the retry HELLO's
/// arrival -- BEFORE the first request -- and is the second
/// datagram the client receives (HELLO_ACK first; the LIMIT is
/// queued at the arrival's adjust, ahead of that arrival's own
/// HELLO_ACK). Then one streamed two-unit request; then the silent
/// release trickle that keeps the repeats firing.
fn t3_drive(every_rx: usize, converge_cap_ms: u64) -> T3Out {
    // Server with a raised outstanding-smalls ceiling; the occupier
    // fills T3_OCCUPIER_SLOTS dedup slots so the client under test
    // is actually LIMITED (cap below the ceiling): that is the
    // condition under which the LIMIT repeat fires at all.
    let server_bearer = bind();
    let server_addr = server_bearer.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    server.set_limits(Limits {
        max_outstanding_smalls: T3_CEILING,
        ..Limits::default()
    });
    let calls = Arc::new(AtomicUsize::new(0));
    server.add_handler(Box::new(TwoUnitHandler { calls }));
    server.add_handler(Box::new(EchoHandler));

    let mut occupier = Session::client(bind(), Budget::new(64, 4096), server_addr);
    occupier.set_limits(Limits {
        max_outstanding_smalls: 64,
        ..Limits::default()
    });
    support::drive_handshake(&mut occupier, &mut server);
    // The flow's send window starts small and grows on the replies'
    // ACKs, so the burst goes out in batches: submit a few, let the
    // server reply, let the occupier process the replies (which
    // frees the flow credits), repeat. The dedup entries stay
    // occupied: they retire only after another window's worth of
    // seqs, and the occupier stops at 48.
    let mut occupied = 0usize;
    let mut rounds = 0usize;
    while occupied < T3_OCCUPIER_SLOTS {
        rounds += 1;
        assert!(
            rounds <= 100,
            "T3: could not fill {} dedup slots (filled {occupied})",
            T3_OCCUPIER_SLOTS
        );
        let mut batch = 0usize;
        while occupied + batch < T3_OCCUPIER_SLOTS && batch < 4 {
            match occupier.submit_small(0x12, 0, 0, b"p", 60_000, 0, false) {
                Ok(_) => batch += 1,
                Err(_) => break,
            }
        }
        assert!(batch > 0, "T3: the occupier could not submit any request");
        occupied += batch;
        occupier.poll(0);
        let _ = server.poll(0);
    }

    // The client under test: Lossy OUTSIDE the observer, so the
    // observer sees true RX ordinals (the Lossy polls it, then
    // drops).
    let lossy = Lossy::new(WireObserver::new(bind()), every_rx, 0);
    let client_addr = lossy.inner().inner().local_addr();
    let mut client = Session::client(lossy, Budget::new(64, 4 * 1024 * 1024), server_addr);

    // Handshake with one clock-jump retry: the retry HELLO's
    // arrival is the first arrival from a tracked peer, so the
    // first LIMIT goes out there (last_limit_ms = T3_RETRY_MS),
    // before the request. Real sleeps between the polls let the
    // datagrams land; the loop only continues if one was slow, and
    // in that case the cross-run ordinal assert below fires.
    let mut t = 0u64;
    let mut rounds = 0usize;
    while !client.established() {
        rounds += 1;
        assert!(
            rounds <= 10,
            "T3: the handshake did not complete within 10 retry rounds"
        );
        let _ = client.poll(t);
        std::thread::sleep(Duration::from_millis(2));
        let _ = server.poll(t);
        std::thread::sleep(Duration::from_millis(2));
        t = t.max(T3_RETRY_MS - 1) + 1;
    }

    // First request: a two-unit streamed reply.
    let t_submit = 2 * T3_RETRY_MS;
    let rid = client
        .submit_stream(0x11, 0, 0, b"2", 30_000, t_submit)
        .expect("submit_stream");
    let mut t = t_submit;
    let mut r1_chunks = 0usize;
    let mut r1_completed = false;
    let mut limit_seen_ms = None;
    while !r1_completed {
        assert!(
            t <= t_submit + 2000,
            "T3: the first request never completed (t={t}, every_rx={every_rx})"
        );
        let _ = server.poll(t);
        for ev in client.poll(t) {
            match ev {
                Event::StreamChunk { request_id, .. } if request_id == rid => {
                    r1_chunks += 1;
                }
                Event::StreamCompleted { request_id, .. } if request_id == rid => {
                    r1_completed = true;
                }
                _ => {}
            }
        }
        let _ = server.poll(t);
        if limit_seen_ms.is_none() && client.advertised_smalls() != LIMIT_SENTINEL {
            limit_seen_ms = Some(t);
        }
        t += 20;
        // Real time for the datagrams to land.
        std::thread::sleep(Duration::from_millis(2));
    }
    let advertised_at_r1_done = client.advertised_smalls();

    // The silent release trickle: repeats fire on arrivals after
    // last_limit_ms + LIMIT_REPEAT_MS; each release triggers one
    // adjust and adds no datagram to the client's RX stream, so the
    // repeats land on consecutive ordinals.
    let client_session_id = client.session_id();
    let mut converged_ms = None;
    let mut releases = 0u64;
    loop {
        t += 20;
        if (t - t_submit).is_multiple_of(100) {
            releases += 1;
            send_pure_release(
                client.bearer_ref_mut().inner_mut().inner_mut(),
                &server_addr,
                client_session_id,
                0x7FFF_0000_0000u64 + releases,
                1,
            );
        }
        let _ = server.poll(t);
        let _ = client.poll(t);
        if converged_ms.is_none() && client.advertised_smalls() != LIMIT_SENTINEL {
            converged_ms = Some(t);
        }
        if converged_ms.is_some() || t > converge_cap_ms {
            break;
        }
        // Real time for the datagrams to land.
        std::thread::sleep(Duration::from_millis(2));
    }

    let want = server.advertised_smalls_for(&client_addr);
    let first_limit_ordinal = client
        .bearer_ref()
        .inner()
        .first_ordinal(true, FRAME_TYPE_LIMIT);
    T3Out {
        advertised_at_r1_done,
        advertised_final: client.advertised_smalls(),
        limit_seen_ms,
        converged_ms,
        first_limit_ordinal,
        want,
        rx_dropped: client.bearer_ref().rx_dropped(),
        rx_seen: client.bearer_ref().rx_seen(),
        session_received: client.received_packets(),
        r1_chunks,
        r1_completed,
    }
}

#[test]
fn dropped_limit_is_repeated_until_the_client_sees_it() {
    // Dry run (no loss): record `want` -- the cap the server
    // advertises -- and the first LIMIT's RX ordinal on the wire.
    let dry = t3_drive(0, u64::MAX);
    let want = dry.want;
    assert!(
        dry.r1_completed && dry.r1_chunks == 2,
        "T3 dry: the first request must complete cleanly (chunks {}, completed {})",
        dry.r1_chunks,
        dry.r1_completed
    );
    let limit_ord = dry
        .first_limit_ordinal
        .expect("T3 dry: the server must send a LIMIT");
    assert!(
        want > 0 && want < T3_CEILING as u64,
        "T3 dry: the advertised cap must sit BELOW the ceiling {T3_CEILING} for the \
         repeat to be load-bearing: want={want}"
    );
    assert_ne!(
        dry.advertised_at_r1_done, LIMIT_SENTINEL,
        "T3 dry: the client must hold the advertised cap once the first request completes"
    );
    println!(
        "T3 dry: want={want} (ceiling {T3_CEILING}), first LIMIT RX ordinal={limit_ord}, \
         first seen at {} ms",
        dry.limit_seen_ms.unwrap_or(0),
    );

    // Loss run: the client drops every `limit_ord`-th received
    // datagram -- with limit_ord = 2 that is exactly the first
    // LIMIT (the second datagram the client receives, after the
    // HELLO_ACK). The next drop, ordinal 4, is a reply fragment --
    // repaired by the client's report, orthogonal to the LIMIT
    // mechanism. After the request completes the ONLY client-RX
    // datagrams are the LIMIT repeats themselves (the trickle's
    // releases are silent), so consecutive repeats land on
    // consecutive ordinals and one of any two is delivered: the
    // client must converge within two repeats.
    let every_rx = limit_ord;
    let anchor = dry.limit_seen_ms.unwrap_or(T3_RETRY_MS);
    let cap = anchor + 2 * LIMIT_REPEAT_MS + 200;
    let loss = t3_drive(every_rx, cap);

    assert!(
        loss.r1_completed && loss.r1_chunks == 2,
        "T3: the first request must still complete under the RX loss (chunks {}, \
         completed {}): rx_dropped {} rx_seen {} received {}",
        loss.r1_chunks,
        loss.r1_completed,
        loss.rx_dropped,
        loss.rx_seen,
        loss.session_received,
    );
    // The first LIMIT really was dropped, verified on the wire.
    assert_eq!(
        loss.first_limit_ordinal,
        Some(limit_ord),
        "T3: the first LIMIT's RX ordinal must match the dry run"
    );
    assert_eq!(
        limit_ord % every_rx,
        0,
        "T3: the LIMIT's ordinal {limit_ord} must be a multiple of every_rx={every_rx} \
         so the Lossy dropped it and nothing earlier"
    );
    assert_eq!(
        loss.rx_dropped as usize,
        (loss.rx_seen as usize) / every_rx,
        "T3: Lossy must drop exactly the ordinals that are multiples of every_rx={every_rx}"
    );
    assert!(
        loss.rx_dropped >= 1,
        "T3: the loss injector must have swallowed the LIMIT"
    );
    // The first LIMIT never reached the session: at the request's
    // completion the client still runs on the sentinel.
    assert_eq!(
        loss.advertised_at_r1_done, LIMIT_SENTINEL,
        "T3: the client must NOT hold a cap before the repeats arrive -- the first \
         LIMIT was to be dropped: advertised {} at request completion",
        loss.advertised_at_r1_done,
    );

    // The mechanism: the repeat lands within two repeat intervals.
    let converged = loss
        .converged_ms
        .expect("T3: the repeats never reached the client");
    assert!(
        converged <= cap,
        "T3: convergence took too long: want={want} got={} converged at {converged} ms, \
         cap {cap} ms (anchor {anchor} + 2 x LIMIT_REPEAT_MS + 200), \
         server.advertised_smalls_for={}, client rx_dropped {} received {}",
        loss.advertised_final,
        loss.want,
        loss.rx_dropped,
        loss.session_received,
    );
    assert_eq!(
        loss.advertised_final, want,
        "T3: the client's effective cap must converge to the advertised value: \
         want={want} got={} converged at {converged} ms, \
         server.advertised_smalls_for={}, client rx_dropped {} received {}",
        loss.advertised_final,
        loss.want,
        loss.rx_dropped,
        loss.session_received,
    );
    println!(
        "T3 ok: want={want} got={} converged at {converged} ms (anchor {anchor}, cap {cap}), \
         first LIMIT RX ordinal={limit_ord} dropped by every_rx={every_rx}, \
         rx_dropped={} rx_seen={}",
        loss.advertised_final,
        loss.rx_dropped,
        loss.rx_seen,
    );
}

// ---------------------------------------------------------------------------
// T4: recovery leaves the buffer accounting clean.
// ---------------------------------------------------------------------------

/// The buffer-accounting assertions for ONE side of a pair, read
/// through the INNER bearer: `slot_rejections` and the ring tuple
/// have defaults (zeros) that Lossy does not override, so the inner
/// BatchIoUring is the honest source. `send_errors` is the
/// session's own counter (0 for the client side of a pair).
fn assert_clean(side: &str, inner: &BatchIoUring, send_errors: usize) {
    assert_eq!(
        inner.slot_rejections(),
        (0, 0, 0),
        "T4: {side} slot rejections must be zero: {}",
        ring_report(inner)
    );
    assert_eq!(
        inner.tx_failed().0,
        0,
        "T4: {side} tx_failed must be zero: {}",
        ring_report(inner)
    );
    assert_eq!(
        send_errors, 0,
        "T4: {side} session send_errors must be zero: {}",
        ring_report(inner)
    );
    let (ready, recycle, dropq, free, kernel) = inner.ring_buffers();
    assert_eq!(
        free, kernel,
        "T4: {side} ring must balance userspace_free == kernel_usable \
         (ready={ready} recycle={recycle} dropq={dropq}): {}",
        ring_report(inner)
    );
}

/// LOSS DIRECTIONS: pair A's SERVER bearer is the Lossy one
/// (`every_rx` = 3) -- CLIENT datagrams lost on the wire, T1's
/// direction. Pair B's CLIENT bearer is the Lossy one
/// (`every_tx` = 3) -- CLIENT datagrams lost before they reach the
/// client's socket, T2's direction. Each pair replays its proven
/// shape to completion; afterwards both rings must be exactly
/// balanced: recovery must not corrupt buffer accounting.
#[test]
fn recovery_is_clean() {
    let start = Instant::now();

    // ---- pair A: T1's shape, fragmented request under server RX loss ----
    let server_inner_a = bind();
    let server_addr_a = server_inner_a.local_addr();
    let mut server_a = Session::server(Lossy::new(server_inner_a, 3, 0), Budget::new(64, 4096));
    let calls_a = Arc::new(AtomicUsize::new(0));
    let got_a = Arc::new(Mutex::new(Vec::new()));
    server_a.add_handler(Box::new(StoreHandler {
        calls: calls_a.clone(),
        got: got_a.clone(),
        reply: b"done",
    }));
    let mut client_a = Session::client(bind(), Budget::new(64, 4 * 1024 * 1024), server_addr_a);
    support::drive_handshake(&mut client_a, &mut server_a);

    let payload = vec![0x5Au8; 5 * FRAME_BYTES_BLK];
    let rid_a = client_a
        .submit_stream(0x10, 0, 0, &payload, 30_000, ms(&start))
        .expect("submit_stream");
    let mut a_body: Option<Vec<u8>> = None;
    let mut a_chunk: Option<Vec<u8>> = None;
    while a_body.is_none() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "T4: the fragmented request never completed under loss (handler calls {}, \
             server rx_dropped {}, assembled bytes {})",
            calls_a.load(Ordering::Relaxed),
            server_a.bearer_ref().rx_dropped(),
            got_a.lock().unwrap().len(),
        );
        let now = ms(&start);
        let _ = server_a.poll(now);
        for ev in client_a.poll(now) {
            match ev {
                Event::Completed { request_id, reply: Reply::Ok { body } } if request_id == rid_a => {
                    a_body = Some(body.to_vec());
                }
                Event::StreamChunk { request_id, reply: Reply::Ok { body }, .. } if request_id == rid_a => {
                    a_chunk = Some(body.to_vec());
                }
                Event::StreamCompleted { request_id, .. } if request_id == rid_a => {
                    a_body = a_chunk.take();
                }
                _ => {}
            }
        }
        let _ = server_a.poll(ms(&start));
        std::thread::sleep(Duration::from_millis(1));
    }
    // The recovery actually happened.
    assert_eq!(
        calls_a.load(Ordering::Relaxed),
        1,
        "T4: pair A's handler must run exactly once"
    );
    assert_eq!(
        &got_a.lock().unwrap()[..],
        &payload[..],
        "T4: pair A's assembled payload must be byte-exact"
    );
    assert_eq!(
        &a_body.expect("pair A completed")[..],
        b"done",
        "T4: pair A's reply must be the handler's"
    );
    assert!(
        server_a.bearer_ref().rx_dropped() >= 2,
        "T4: pair A's loss must be live (rx_dropped {})",
        server_a.bearer_ref().rx_dropped()
    );
    let server_a_calls = calls_a.load(Ordering::Relaxed);

    // ---- pair B: T2's shape, two-unit stream under client TX loss ----
    let (mut server_b, addr_b, calls_b) = two_unit_server();
    let mut client_b = obs_lossy_client(addr_b, 3);
    support::drive_handshake(&mut client_b, &mut server_b);
    let rid_b = client_b
        .submit_stream(0x11, 0, 0, b"2", 30_000, ms(&start))
        .expect("submit_stream");
    let mut chunks: Vec<u32> = Vec::new();
    let mut b_delivered = 0usize;
    while b_delivered == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "T4: the two-unit stream never completed under loss: chunks {chunks:?}"
        );
        let now = ms(&start);
        let _ = server_b.poll(now);
        for ev in client_b.poll(now) {
            match ev {
                Event::StreamChunk { request_id, message_seq, .. } if request_id == rid_b => {
                    chunks.push(message_seq);
                }
                Event::StreamCompleted { request_id, delivered } if request_id == rid_b => {
                    b_delivered = delivered;
                }
                _ => {}
            }
        }
        let _ = server_b.poll(ms(&start));
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        calls_b.load(Ordering::Relaxed),
        1,
        "T4: pair B's handler must run exactly once"
    );
    assert_eq!(chunks, vec![1, 2], "T4: pair B's units must deliver in order");
    assert_eq!(b_delivered, 2, "T4: one StreamCompleted with 2 delivered");
    assert!(
        client_b.bearer_ref().inner().tx_dropped() >= 1,
        "T4: pair B's loss must be live (tx_dropped {})",
        client_b.bearer_ref().inner().tx_dropped()
    );

    // Let the trailing releases and reports land, then settle all
    // four rings before reading the accounting.
    for _ in 0..8 {
        let _ = server_a.poll(ms(&start));
        let _ = client_a.poll(ms(&start));
        let _ = server_b.poll(ms(&start));
        let _ = client_b.poll(ms(&start));
        std::thread::sleep(Duration::from_millis(2));
    }
    settle_recycling(client_a.bearer_ref_mut(), Duration::from_millis(20));
    settle_recycling(server_a.bearer_ref_mut(), Duration::from_millis(20));
    settle_recycling(client_b.bearer_ref_mut(), Duration::from_millis(20));
    settle_recycling(server_b.bearer_ref_mut(), Duration::from_millis(20));

    assert_clean("pair A client", client_a.bearer_ref(), 0);
    assert_clean(
        "pair A server",
        server_a.bearer_ref().inner(),
        server_a.send_errors(),
    );
    assert_clean("pair B client", client_b.bearer_ref().inner().inner(), 0);
    assert_clean(
        "pair B server",
        server_b.bearer_ref(),
        server_b.send_errors(),
    );
    println!(
        "T4 ok: pair A store calls {server_a_calls}, payload {} bytes, server rx_dropped {}; \
         pair B stream calls {}, chunks {chunks:?}, client tx_dropped {}; \
         A client {} | A server {} | B client {} | B server {}",
        got_a.lock().unwrap().len(),
        server_a.bearer_ref().rx_dropped(),
        calls_b.load(Ordering::Relaxed),
        client_b.bearer_ref().inner().tx_dropped(),
        ring_report(client_a.bearer_ref()),
        ring_report(server_a.bearer_ref()),
        ring_report(client_b.bearer_ref().inner()),
        ring_report(server_b.bearer_ref()),
    );
}
