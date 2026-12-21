//! R2 reproduction (REVIEW.md): 1% packet loss wedges the client.
//!
//! The field signature (veth + netem on the client's egress, 2026-12-14/15):
//! a streamed put+get workload of 64 KiB chunks completes the first few
//! thousand chunks and then WEDGES -- 15-17 dropped datagrams suffice;
//! the rest of the run times out at the per-chunk cap while the server
//! stays healthy. The recent fixes (R1 step 4 frame negotiation + step
//! repair, the request-assembler `insert_segment` fix, the 2026-12-16
//! repair defects) may have changed it: this test re-measures in-process.
//!
//! Shape: each chunk is ONE `submit_stream` round trip carrying a
//! 64 KiB body (the put) whose handler answers with a 64 KiB reply
//! (the get) -- both directions fragmented (63 KiB + 1 KiB at
//! FRAME_BYTES_MAX). Loss is the shared `Lossy` injector at every
//! 100th datagram (1%) on the chosen egress(es): the client's TX
//! path, the server's TX path, or both. `WireObserver` sits OUTSIDE
//! each Lossy so the drop ordinals (multiples of the period) carry
//! their frame types: the ORDER of dropped frame types is the key
//! evidence.
//!
//! Drive: real io_uring bearers over loopback, the wall clock, a
//! 10 s per-chunk deadline (the bench's cap), a 60 s wall bound per
//! variant. Wedge = no completion (and no timeout) for 5 s while a
//! request is in flight or a submit was refused. On a wedge the test
//! fails, dumping both sides' counters -- that failure IS the
//! reproduction report.

mod support;

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use shinkansen::bearer::{BatchIoUring, Bearer, OwnedRecv, RecycleQueue};
use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;

use support::lossy::Lossy;

const CHUNK: usize = 65_536; // the 64 KiB chunk
const TOTAL_CHUNKS: usize = 4_096;
const PERIOD: usize = 100; // 1% of datagrams
const CHUNK_DEADLINE_MS: u64 = 10_000; // the bench's per-chunk cap
const WALL: Duration = Duration::from_secs(60);
const NO_PROGRESS: Duration = Duration::from_secs(5);

/// Answers the 64 KiB put with the 64 KiB get reply.
struct ChunkHandler {
    calls: Arc<AtomicUsize>,
    got: Arc<Mutex<Vec<u8>>>,
}

impl RpcHandler for ChunkHandler {
    fn name(&self) -> &'static str {
        "chunk"
    }
    fn tag(&self) -> u8 {
        0x20
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        *self.got.lock().unwrap() = req.payload.to_vec();
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; CHUNK]))
    }
}

fn frame_byte(bytes: &[u8]) -> u8 {
    if bytes.len() > 5 {
        bytes[5]
    } else {
        0
    }
}

/// Records (rx?, 1-based ordinal, frame type) for every datagram it
/// yields or is handed, dropped ones included. OUTER to a Lossy for
/// true TX ordinals (records before the swallow); INNER would give
/// true RX ordinals -- here it is always the outermost wrapper, so
/// RX ordinals count arrivals at the session.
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

    fn observed(&self) -> Vec<(bool, usize, u8)> {
        self.events.lock().unwrap().clone()
    }

    /// The frame types at the dropped TX ordinals (multiples of
    /// `every`), in order: the drop log.
    fn tx_drop_log(&self, every: usize) -> Vec<u8> {
        if every == 0 {
            return Vec::new();
        }
        self.observed()
            .into_iter()
            .filter_map(|(rx, o, f)| (!rx && o % every == 0).then_some(f))
            .collect()
    }

    fn tx_count(&self) -> usize {
        self.tx_seen
    }
}

impl<B: Bearer> Bearer for WireObserver<B> {
    type Peer = B::Peer;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        self.tx_seen += 1;
        self.events.lock().unwrap().push((false, self.tx_seen, frame_byte(bytes)));
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        for (_, bytes) in batch {
            self.tx_seen += 1;
            self.events.lock().unwrap().push((false, self.tx_seen, frame_byte(bytes)));
        }
        self.inner.send_batch(batch)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> io::Result<usize> {
        self.tx_seen += 1;
        self.events.lock().unwrap().push((false, self.tx_seen, frame_byte(header)));
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        for (header, _) in items {
            self.tx_seen += 1;
            self.events.lock().unwrap().push((false, self.tx_seen, frame_byte(header)));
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
            self.rx_seen += 1;
            self.events.lock().unwrap().push((true, self.rx_seen, frame_byte(&buf[..*n])));
        }
        Ok(out)
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> io::Result<Option<(OwnedRecv, Self::Peer)>> {
        let out = self.inner.poll_recv_owned()?;
        if let Some((h, _)) = &out {
            self.rx_seen += 1;
            self.events.lock().unwrap().push((true, self.rx_seen, frame_byte(h.as_slice())));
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

/// One client's bookkeeping.
struct Client {
    session: Session<WireObserver<Lossy<BatchIoUring>>>,
    in_flight: Vec<u64>,
    succeeded: usize,
    /// Streams that ended with an ERROR chunk: a failed stream is a
    /// completed chunk with a server error reply, never a wedge.
    failed: usize,
    /// Request ids whose stream delivered an ERROR chunk (C8): the
    /// StreamCompleted that ends such a stream counts FAILED.
    erred: Vec<u64>,
    timed_out: usize,
    submit_refused: usize,
    last_submit_err: Option<String>,
}

fn bind() -> BatchIoUring {
    BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap()
}

fn obs_lossy(every_rx: usize, every_tx: usize) -> WireObserver<Lossy<BatchIoUring>> {
    WireObserver::new(Lossy::new(bind(), every_rx, every_tx))
}

/// The shared driver. Returns (description, ok) -- on a wedge it
/// panics with the full counter dump.
fn run_wedge(
    name: &str,
    client_every_tx: usize,
    server_every_tx: usize,
    n_clients: usize,
    inflight: usize,
    total: usize,
) {
    let server_b = obs_lossy(0, server_every_tx);
    let server_addr: SocketAddr = server_b.inner.inner().local_addr();
    let mut server = Session::server(server_b, Budget::new(256, 1 << 20));
    let calls = Arc::new(AtomicUsize::new(0));
    let got = Arc::new(Mutex::new(Vec::new()));
    server.add_handler(Box::new(ChunkHandler {
        calls: calls.clone(),
        got: got.clone(),
    }));

    let credits = (inflight * 4).max(64);
    let mut clients: Vec<Client> = Vec::new();
    for _ in 0..n_clients {
        let mut session = Session::client(
            obs_lossy(0, client_every_tx),
            Budget::new(credits, 65_536),
            server_addr,
        );
        support::drive_handshake(&mut session, &mut server);
        clients.push(Client {
            session,
            in_flight: Vec::new(),
            succeeded: 0,
            failed: 0,
            erred: Vec::new(),
            timed_out: 0,
            submit_refused: 0,
            last_submit_err: None,
        });
    }

    let body = vec![0xA5u8; CHUNK];
    let start = Instant::now();
    // C8: the run is for exactly `total` chunks -- the top-up below
    // never submits more than that, so `done` cannot overshoot and
    // every submitted chunk counts exactly once (the old top-up
    // raced past the target: it filled the window to `inflight` on
    // every iteration however close `done` was to `total`, so the
    // 2x16 shape printed "4097 of 4096 chunks done" -- completions of
    // submissions the run never asked for -- and left a tail of
    // never-to-be-counted chunks in flight).
    let mut submitted: usize = 0;
    let mut done: usize = clients.iter().map(|c| c.succeeded + c.failed + c.timed_out).sum();
    let mut last_progress = Instant::now();
    let mut wedged = false;
    let mut stop_reason = String::new();

    'run: while done < total {
        let now_ms = start.elapsed().as_millis() as u64;
        let _ = server.poll(now_ms);
        for c in clients.iter_mut() {
            for ev in c.session.poll(now_ms) {
                match ev {
                    Event::Completed { request_id, reply } => {
                        if let Some(pos) = c.in_flight.iter().position(|&id| id == request_id) {
                            c.in_flight.remove(pos);
                            if matches!(reply, Reply::Ok { .. }) {
                                c.succeeded += 1;
                            } else {
                                c.timed_out += 1;
                            }
                        }
                    }
                    Event::StreamChunk { request_id, reply, .. } => {
                        if let Reply::Err { code, message } = reply {
                            // A server error reply (e.g. CODE_ID_EXPIRED
                            // on an expired assembly) ends the chunk as
                            // a FAILURE at StreamCompleted (C8): the
                            // error code is remembered for the dump and
                            // the completion counts failed, not
                            // succeeded.
                            c.erred.push(request_id);
                            c.last_submit_err =
                                Some(format!("stream err {code}/{message}"));
                        }
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        if let Some(pos) = c.in_flight.iter().position(|&id| id == request_id) {
                            c.in_flight.remove(pos);
                            if let Some(e) = c.erred.iter().position(|&id| id == request_id) {
                                c.erred.remove(e);
                                c.failed += 1;
                            } else {
                                c.succeeded += 1;
                            }
                        }
                    }
                    Event::TimedOut { request_id } => {
                        if let Some(pos) = c.in_flight.iter().position(|&id| id == request_id) {
                            c.in_flight.remove(pos);
                            c.timed_out += 1;
                        }
                    }
                    Event::Answered { .. } => {}
                    Event::HandshakeFailed { reason } => {
                        stop_reason = format!("handshake failed: {reason:?}");
                        break 'run;
                    }
                }
            }
        }
        // Move retransmits and follow-ups along (T1's second pass).
        let _ = server.poll(now_ms);

        let before = done;
        done = clients.iter().map(|c| c.succeeded + c.failed + c.timed_out).sum();
        // Top up: at most `total` submissions for the whole run (C8).
        for c in clients.iter_mut() {
            while c.in_flight.len() < inflight && submitted < total {
                match c
                    .session
                    .submit_stream(0x20, 0, 0, &body, CHUNK_DEADLINE_MS, now_ms)
                {
                    Ok(id) => {
                        submitted += 1;
                        c.in_flight.push(id);
                    }
                    Err(e) => {
                        c.submit_refused += 1;
                        c.last_submit_err = Some(format!("{e:?}"));
                        break;
                    }
                }
            }
        }
        if done != before {
            last_progress = Instant::now();
        }
        let any_in_flight = clients.iter().any(|c| !c.in_flight.is_empty());
        let any_refused = clients.iter().any(|c| c.submit_refused > 0);
        if start.elapsed() > WALL {
            stop_reason = "wall bound (60 s) hit".into();
            break 'run;
        }
        if done != before || !any_in_flight {
            last_progress = Instant::now();
        }
        if any_in_flight && last_progress.elapsed() > NO_PROGRESS {
            wedged = true;
            stop_reason = format!(
                "no completion for {:?} with requests in flight",
                last_progress.elapsed()
            );
            break 'run;
        }
        if !any_in_flight && any_refused && last_progress.elapsed() > NO_PROGRESS {
            wedged = true;
            stop_reason = format!(
                "nothing in flight, submits refused, no progress for {:?}",
                last_progress.elapsed()
            );
            break 'run;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let elapsed = start.elapsed();
    done = clients.iter().map(|c| c.succeeded + c.failed + c.timed_out).sum();

    // The counter dump: both sides, every requested gauge.
    let mut dump = format!(
        "\n== {name}: {} of {} chunks done (succeeded {}, failed {}, timed out {}) in {:?} -- {} ==\n",
        done,
        total,
        clients.iter().map(|c| c.succeeded).sum::<usize>(),
        clients.iter().map(|c| c.failed).sum::<usize>(),
        clients.iter().map(|c| c.timed_out).sum::<usize>(),
        elapsed,
        stop_reason,
    );
    for (i, c) in clients.iter().enumerate() {
        let b = c.session.bearer_ref();
        dump.push_str(&format!(
            "client[{i}]: in_flight={} small_in_flight={} events_emitted={} malformed={} errors={} \
             flow_outstanding={} flow_bytes_outstanding={} tx_refused={} send_errors={} \
             tx_seen={} tx_dropped={} rx_dropped={} tx_failed={:?} submit_refused={} last_err={} \
             in_flight_ids={:?}\n",
            c.session.in_flight_count(),
            c.session.small_in_flight(),
            c.session.events_emitted(),
            c.session.malformed(),
            c.session.errors(),
            c.session.flow_outstanding(),
            c.session.flow_bytes_outstanding(),
            c.session.tx_refused,
            c.session.send_errors,
            b.tx_count(),
            b.inner.tx_dropped(),
            b.inner.rx_dropped(),
            b.tx_failed(),
            c.submit_refused,
            c.last_submit_err.as_deref().unwrap_or("-"),
            c.in_flight,
        ));
    }
    let s = &server;
    let sb = s.bearer_ref();
    dump.push_str(&format!(
        "server: request_assemblies={} stream_outboxes={} stream_outboxes_ungranted={} \
         grants_recv={} grants_sent={} reports_recv={} reports_sent={} repairs_sent={} \
         repair_errors={} resends_sent={} replays_unserved={} dedup_len={} small_in_flight={} \
         advertised_smalls_min={} errors={} tx_refused={} send_errors={} tx_failed={:?} \
         tx_seen={} tx_dropped={} handler_calls={} bytes_ok={}\n",
        s.request_assemblies(),
        s.stream_outboxes(),
        s.stream_outboxes_ungranted(),
        s.grants_received(),
        s.grants_sent(),
        s.reports_received(),
        s.reports_sent(),
        s.repairs_sent(),
        s.repair_errors(),
        s.resends_sent(),
        s.replays_unserved(),
        s.dedup_len(),
        s.small_in_flight(),
        s.advertised_smalls_min(),
        s.errors(),
        s.tx_refused,
        s.send_errors,
        sb.tx_failed(),
        sb.tx_count(),
        sb.inner.tx_dropped(),
        calls.load(Ordering::Relaxed),
        {
            let got = got.lock().unwrap();
            got.len() == CHUNK && got.iter().all(|&b| b == 0xA5)
        },
    ));
    // The drop logs: frame types in drop order.
    for (i, c) in clients.iter().enumerate() {
        let log = c.session.bearer_ref().tx_drop_log(client_every_tx);
        dump.push_str(&format!("client[{i}] TX drop log (frame bytes): {log:?}\n"));
    }
    let slog = sb.tx_drop_log(server_every_tx);
    dump.push_str(&format!("server TX drop log (frame bytes): {slog:?}\n"));

    if wedged {
        panic!("R2 WEDGE REPRODUCED ({name}):{dump}");
    }
    println!("{dump}");
    // C8: exactly `total` chunks were submitted (the top-up is
    // capped), each counts exactly once, and a clean exit means every
    // one of them reached a terminal event.
    assert_eq!(
        done, total,
        "{name}: run ended early ({stop_reason}) with {done}/{total} chunks done{dump}"
    );
    assert_eq!(
        clients.iter().map(|c| c.timed_out).sum::<usize>(),
        0,
        "{name}: no chunk may time out when the run completes{dump}"
    );
}

/// 1 client, 1 in flight, 1% loss on the CLIENT's egress -- the field
/// wedge's exact shape (R2: ~4,000 chunks then every later chunk fails).
#[test]
fn r2_client_egress_loss_1x1() {
    run_wedge("client egress 1x1", PERIOD, 0, 1, 1, TOTAL_CHUNKS);
}

/// 1 client, 1 in flight, 1% loss on the SERVER's egress.
#[test]
fn r2_server_egress_loss_1x1() {
    run_wedge("server egress 1x1", 0, PERIOD, 1, 1, TOTAL_CHUNKS);
}

/// 1 client, 1 in flight, 1% loss on BOTH egresses.
#[test]
fn r2_both_egress_loss_1x1() {
    run_wedge("both egress 1x1", PERIOD, PERIOD, 1, 1, TOTAL_CHUNKS);
}

/// 2 clients x 16 in flight, 1% loss on the clients' egress -- the
/// bench shape.
#[test]
fn r2_client_egress_loss_2x16() {
    run_wedge("client egress 2x16", PERIOD, 0, 2, 16, TOTAL_CHUNKS);
}
