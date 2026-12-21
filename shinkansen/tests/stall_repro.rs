//! Stall reproduction: the lane goes deaf under concurrent fragmented
//! requests.
//!
//! Reproduces the segment-bench collapse (`snode-bench --backend
//! segment --lanes 1 --clients 4 --inflight 16` at 64 KiB) at the
//! session layer, with no store and no snode: several clients keep
//! fragmented (multi-frame) requests in flight against ONE server
//! session, and the test asserts the thing that fails in the bench --
//! the server keeps receiving and every request is answered.
//!
//! The failure signature this guards against, measured in the bench:
//! the server's kernel socket queue fills (Recv-Q megabytes) while the
//! bearer reaps zero completions with every buffer free. So on failure
//! the test prints the TWO-SIDED buffer accounting (userspace free list
//! vs the kernel's buffer-ring head) and the socket queue depth, which
//! is what distinguishes "ring starved" from "op not armed" from
//! "datagrams never sent".
//!
//! Drives real sessions on real io_uring bearers over loopback with
//! the wall clock, like the lane does.

mod support;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::Session;
use shinkansen::config::FRAME_BYTES_BLK;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// Answers every request with an OK reply of `reply_len` bytes.
/// `work_us` > 0 burns CPU between receives, standing in for the
/// store work a real handler does between two datagrams of the same
/// round. A reply past the single-datagram bound exercises the
/// oversize-reply promotion (the 64 KiB get reply shape).
struct Echo {
    work_us: u32,
    reply_len: usize,
    /// Handler invocations, shared with the test body.
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl RpcHandler for Echo {
    fn name(&self) -> &'static str {
        "echo"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.work_us > 0 {
            let until = Instant::now() + Duration::from_micros(self.work_us as u64);
            while Instant::now() < until {
                std::hint::spin_loop();
            }
        }
        let _ = req;
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; self.reply_len]))
    }
}

/// One client: a session, and the per-id accounting for every request
/// id it submitted.
struct Client {
    session: Session<BatchIoUring>,
    in_flight: Vec<u64>,
    /// Distinct request ids whose final reply was OK. Counted PER ID:
    /// the driver tops every client up to `inflight` outstanding
    /// requests and stops submitting only once at least `total` are
    /// answered, so it submits MORE than `total` requests (up to one
    /// outstanding batch more) and `answered` legitimately exceeds
    /// `total`. What must never happen is a second terminal event
    /// for one id.
    answered: HashSet<u64>,
    /// Distinct request ids answered with an error reply (the server
    /// dropped an incomplete assembly and reported it expired): a
    /// LOST request fragment. The slot is refilled with a FRESH id,
    /// so this counts recovery events -- the cost of having no
    /// per-fragment retransmit.
    errors: HashSet<u64>,
    /// Distinct ids whose deadline expired session-side.
    timed_out: HashSet<u64>,
    /// Request ids this client submitted, ever.
    submitted: usize,
    /// A terminal event for an id that already resolved (including a
    /// completion after its TimedOut): a SECOND event for one id.
    /// The session swallows those, so a nonzero count is a defect.
    duplicates: usize,
    /// A terminal event for an id this client never submitted: the
    /// session swallows those too, so a nonzero count is a routing
    /// defect.
    unknown: usize,
    /// The last refusal from submit, if any (why a client stopped
    /// topping up).
    last_submit_err: Option<String>,
}

impl Client {
    /// A request left the in-flight set with an OK or an error reply.
    /// An event for an id that is not in flight is either a SECOND
    /// terminal event for an id that already resolved (or already
    /// timed out) or an event for an id never submitted; neither is
    /// folded into the resolution sets -- they are counted separately
    /// and asserted zero.
    fn finish(&mut self, request_id: u64, ok: bool) {
        if let Some(pos) = self.in_flight.iter().position(|&id| id == request_id) {
            self.in_flight.remove(pos);
            if ok {
                self.answered.insert(request_id);
            } else {
                self.errors.insert(request_id);
            }
        } else if self.answered.contains(&request_id)
            || self.errors.contains(&request_id)
            || self.timed_out.contains(&request_id)
        {
            self.duplicates += 1;
        } else {
            self.unknown += 1;
        }
    }
}

/// Poll the server once, then every client once. Returns how many
/// datagrams the server received this round.
fn round(server: &mut Session<BatchIoUring>, clients: &mut [Client], now_ms: u64) -> usize {
    let before = server.bearer_ref().received_packets();
    let _ = server.poll(now_ms);
    for c in clients.iter_mut() {
        let mut stream_err: Option<u64> = None;
        for ev in c.session.poll(now_ms) {
            match ev {
                // A request is answered when its reply completes: a
                // small reply as `Completed`, a streamed reply as
                // `StreamChunk`s followed by `StreamCompleted`.
                Event::Completed { request_id, reply } => {
                    let ok = matches!(reply, Reply::Ok { .. });
                    c.finish(request_id, ok);
                }
                Event::StreamChunk { request_id, reply, .. } => {
                    if let Reply::Err { .. } = reply {
                        stream_err = Some(request_id);
                    }
                }
                Event::StreamCompleted { request_id, .. } => {
                    let ok = stream_err != Some(request_id);
                    c.finish(request_id, ok);
                    if !ok {
                        stream_err = None;
                    }
                }
                Event::Answered { .. } => {}
                Event::TimedOut { request_id } => {
                    if let Some(pos) = c.in_flight.iter().position(|&id| id == request_id) {
                        c.in_flight.remove(pos);
                        c.timed_out.insert(request_id);
                    } else if c.answered.contains(&request_id)
                        || c.errors.contains(&request_id)
                        || c.timed_out.contains(&request_id)
                    {
                        c.duplicates += 1;
                    } else {
                        c.unknown += 1;
                    }
                }
                Event::HandshakeFailed { reason } => {
                    panic!("unexpected handshake failure: {reason:?}");
                }
            }
        }
    }
    server.bearer_ref().received_packets() - before
}

/// Keep every client topped up to `inflight` fragmented requests.
fn refill(clients: &mut [Client], body: &[u8], inflight: usize, deadline_ms: u64, now_ms: u64) {
    for c in clients.iter_mut() {
        while c.in_flight.len() < inflight {
            match c.session.submit_stream(0x10, 0, 0, body, deadline_ms, now_ms) {
                Ok(id) => {
                    c.submitted += 1;
                    c.in_flight.push(id);
                }
                Err(e) => {
                    c.last_submit_err = Some(format!("{e:?}"));
                    break;
                }
            }
        }
    }
}

fn report_and_fail(
    server: &Session<BatchIoUring>,
    clients: &[Client],
    answered: usize,
    rounds: usize,
    in_flight: usize,
    handler_calls: usize,
) -> ! {
    let b = server.bearer_ref();
    let (rb_ready, rb_recycle, rb_dropq, rb_free, rb_kernel) = b.ring_buffers();
    let (rx_enobufs, rx_errno) = b.rx_errors();
    let (rearm_failed, rearm_errno) = b.rearm_failures();
    let (tx_failed, tx_errno, tx_total, tx_run) = b.tx_failed();
    // Which SIDE is rejected matters: the client's request or the
    // server's reply. Report every bearer.
    let client_tx: Vec<(u64, i32, usize, usize)> =
        clients.iter().map(|c| c.session.bearer_ref().tx_failed()).collect();
    let client_tx_sent: Vec<usize> =
        clients.iter().map(|c| c.session.bearer_ref().sent_packets()).collect();
    let client_rx: Vec<usize> =
        clients.iter().map(|c| c.session.bearer_ref().received_packets()).collect();
    let client_established: Vec<bool> = clients.iter().map(|c| c.session.established()).collect();
    let submit_errs: Vec<Option<&String>> =
        clients.iter().map(|c| c.last_submit_err.as_ref()).collect();
    let per_client: Vec<usize> = clients.iter().map(|c| c.in_flight.len()).collect();
    let timed_out: usize = clients.iter().map(|c| c.timed_out.len()).sum();
    panic!(
        "\nSTALL REPRODUCED after {rounds} rounds: answered={answered} timed_out={timed_out} in_flight={in_flight} (per client {per_client:?})\n\
         server bearer: received={} session_errors={} queue_bytes={}\n\
         rx buffers: ready={rb_ready} recycle={rb_recycle} dropq={rb_dropq} userspace_free={rb_free} kernel_usable={rb_kernel}\n\
         rx liveness: enobufs={rx_enobufs} rx_errno={rx_errno}\n\
         rearm: failed={rearm_failed} errno={rearm_errno}\n\
         tx: kernel_failed={tx_failed} errno={tx_errno} rejected_bytes={tx_total} rejected_segments={tx_run} session_refused={}\n\
         client tx (failed, errno, bytes, segs) per client: {client_tx:?} sent={client_tx_sent:?}\n\
         client rx={client_rx:?} established={client_established:?}\n\
         client submit refused: {submit_errs:?}\n\
         session: assemblies={} {:?} outboxes={} small_in_flight={} | handler_calls={handler_calls} server_sent={}",
        b.received_packets(),
        server.errors(),
        b.recv_queue_bytes(),
        server.tx_refused,
        server.request_assemblies(),
        server.request_assembly_states(),
        server.stream_outboxes(),
        server.small_in_flight(),
        server.sent_packets(),
    );
}

/// How a run with no terminal events in flight is told apart from a
/// wedged server. Both fire only while requests are still outstanding;
/// they differ in what they refuse to assume about the machine.
enum Watchdog {
    /// Wall-clock: no terminal event for 3x the assembly-expiry grace
    /// means wedged. Right when the loop owns the CPU; wrong under CPU
    /// starvation, which stretches the gaps between rounds without
    /// stretching the protocol's recovery windows -- a healthy lane
    /// then reads as a wedge.
    WallClock,
    /// Round count: this many consecutive rounds with no terminal
    /// event at all. Rounds, not elapsed time: a starved loop simply
    /// runs fewer rounds per second, so being slow cannot trip the
    /// count. A live lane earns a terminal event within about one
    /// assembly-expiry grace of a fragment loss (or at worst its
    /// request deadline), and a wedged server stays silent forever,
    /// burning rounds fast because there is nothing left to do.
    DryRounds(usize),
}

/// Consecutive silent rounds before `DryRounds` calls it a wedge. An
/// order of magnitude above the longest legal silence (a full grace
/// window at a hot round rate), so a healthy lane cannot reach it;
/// a wedged one reaches it in seconds.
const DRY_ROUNDS_CAP: usize = 1_000_000;

/// The bench shape, parametrised.
fn run(
    clients_n: usize,
    inflight: usize,
    body_len: usize,
    reply_len: usize,
    work_us: u32,
    total: usize,
    watchdog: Watchdog,
) {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(256, 1 << 20));
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    server.add_handler(Box::new(Echo {
        work_us,
        reply_len,
        calls: std::sync::Arc::clone(&calls),
    }));

    let mut clients: Vec<Client> = Vec::new();
    for _ in 0..clients_n {
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
        // The bench's client budget: 4x the in-flight depth in
        // datagram credits at a 64 KiB frame size (max_bytes is
        // their product). A 256 KiB window here held only three
        // 64 KiB fragmented requests and every client stalled on
        // NoCredit at exactly 3 in flight.
        let mut session = Session::client(
            bearer,
            Budget::new((inflight * 4).max(64), 65536),
            server_addr,
        );
        support::drive_handshake(&mut session, &mut server);
        clients.push(Client {
            session,
            in_flight: Vec::new(),
            answered: HashSet::new(),
            errors: HashSet::new(),
            timed_out: HashSet::new(),
            submitted: 0,
            duplicates: 0,
            unknown: 0,
            last_submit_err: None,
        });
    }

    let start = Instant::now();
    let mut now_ms = 0u64;
    refill(&mut clients, &vec![0xABu8; body_len], inflight, now_ms + 10_000, now_ms);

    let mut rounds = 0usize;
    let mut last_answer = Instant::now();
    let mut last_completed = 0usize;
    let mut dry_rounds = 0usize;
    let mut draining = false;
    let body = vec![0xABu8; body_len];
    // A lost request fragment is recovered only by expiry: the
    // server holds the assembly for ASSEMBLY_EXPIRY_GRACE_MS, then
    // admit-skips it and the client resubmits. So a loss legitimately
    // costs about that grace plus a round trip. The test allows for
    // it -- but no more than one such recovery at a time without a
    // completion: that is the line between "recovering" and "wedged".
    let stall_after = Duration::from_millis(shinkansen::config::ASSEMBLY_EXPIRY_GRACE_MS * 3);
    loop {
        rounds += 1;
        now_ms = start.elapsed().as_millis() as u64;
        let _served = round(&mut server, &mut clients, now_ms);
        // Stop topping up once enough requests are answered OK: what
        // is still outstanding is the over-submitted tail, and it is
        // drained (every id resolved), not refuelled.
        let answered: usize = clients.iter().map(|c| c.answered.len()).sum();
        if answered >= total {
            draining = true;
        }
        if !draining {
            refill(&mut clients, &body, inflight, now_ms + 10_000, now_ms);
        }

        let errors: usize = clients.iter().map(|c| c.errors.len()).sum();
        let timed_out: usize = clients.iter().map(|c| c.timed_out.len()).sum();
        // Progress is any terminal event (an OK, an error reply, a
        // timeout). A server that keeps receiving but never completes
        // anything is wedged too, so this does not depend on `served`.
        let resolved = answered + errors + timed_out;
        if resolved > last_completed {
            last_completed = resolved;
            last_answer = Instant::now();
            dry_rounds = 0;
        } else {
            dry_rounds += 1;
        }
        let in_flight_now: usize = clients.iter().map(|c| c.in_flight.len()).sum();
        if draining && in_flight_now == 0 {
            break;
        }
        let wedged = match &watchdog {
            Watchdog::WallClock => last_answer.elapsed() > stall_after,
            Watchdog::DryRounds(cap) => dry_rounds > *cap,
        };
        if in_flight_now > 0 && wedged {
            // No terminal event for longer than a lost fragment takes
            // to recover: the server is wedged, not recovering.
            report_and_fail(
                &server,
                &clients,
                answered,
                rounds,
                in_flight_now,
                calls.load(std::sync::atomic::Ordering::Relaxed),
            );
        }
    }
    let answered: usize = clients.iter().map(|c| c.answered.len()).sum();
    let errors: usize = clients.iter().map(|c| c.errors.len()).sum();
    let timed_out: usize = clients.iter().map(|c| c.timed_out.len()).sum();
    let duplicates: usize = clients.iter().map(|c| c.duplicates).sum();
    let unknown: usize = clients.iter().map(|c| c.unknown).sum();
    let submitted: usize = clients.iter().map(|c| c.submitted).sum();
    println!(
        "answered OK {answered} distinct ids ({total} asked, {submitted} submitted); {errors} request(s) lost a fragment and were resubmitted; {timed_out} timed out; {duplicates} duplicate replies; {unknown} replies for unknown ids; {:?} over {rounds} rounds",
        start.elapsed()
    );
    // Per-id accounting: every submitted id resolved exactly once
    // (the three sets are disjoint by construction), nothing timed
    // out, and no id produced a second terminal event. Exactly one
    // terminal event per id is what the protocol promises, and the
    // client session enforces it: the in-flight entry is the single
    // delivery ticket, consumed by the first reply; a datagram for an
    // id no longer in flight is swallowed inside the session
    // (client/session/client/reply.rs, small-reply path: a reply
    // whose id is NOT in flight frees the outstanding slot and is
    // swallowed; finish_stream returns without emitting when the
    // receive state is gone), and past a deadline the expiry path
    // frees the entry and late chunks are dropped "like any late
    // reply" (client/session/mod.rs). So a duplicate here would be a
    // real defect; it is asserted, not bounded.
    assert_eq!(
        submitted,
        answered + errors + timed_out,
        "every submitted request id resolved exactly once"
    );
    assert_eq!(timed_out, 0, "no request times out while the lane is alive");
    assert_eq!(
        duplicates, 0,
        "a request id must be answered at most once (the session swallows replies for ids no longer in flight)"
    );
    assert_eq!(unknown, 0, "no terminal event for an id never submitted");
    // Liveness: at least `total` DISTINCT requests are answered OK.
    // Not equality: the driver tops every client up to `inflight`
    // outstanding and stops submitting only once `total` are
    // answered, so at the crossing round a whole outstanding batch
    // (clients_n * inflight - 1, here 63) of extra requests is still
    // in flight and every one of them is answered too. That
    // overshoot -- completions arrive in batches under load -- is
    // why the old `assert_eq!(answered, total)` failed with
    // answered > total; it was over-submission, not double delivery.
    // `errors` is not asserted to zero: a burst can exhaust the
    // receive ring (ENOBUFS) and drop a fragment, which the protocol
    // recovers from by expiry plus resubmit (REVIEW.md R18). Its
    // count is the measured cost of having no per-fragment
    // retransmit for requests.
    assert!(
        answered >= total,
        "at least {total} distinct requests answered OK (got {answered})"
    );
}

#[test]
fn concurrent_fragmented_requests_do_not_stall_the_server() {
    // Fragmented requests, small replies: the streamed-put shape.
    run(4, 16, FRAME_BYTES_BLK + 1024, 16, 0, 1024, Watchdog::WallClock);
}

#[test]
fn concurrent_fragmented_requests_with_handler_work_do_not_stall() {
    // Same, with the handler doing 20 us of work between receives:
    // the store-shaped variant.
    run(4, 16, FRAME_BYTES_BLK + 1024, 16, 20, 512, Watchdog::WallClock);
}

#[test]
fn oversize_single_reply_is_delivered() {
    // THE BENCH FAILURE: a small request whose reply is a full
    // 64 KiB chunk (65536 bytes). 65536 + 72 bytes of headers is
    // over UDP's 65507-byte datagram limit, so as ONE datagram the
    // reply was refused by the kernel on every attempt (EMSGSIZE) and
    // each request stalled to its deadline. The reply must now go
    // out fragmented and be reassembled by the client as one unit.
    // The watchdog is a round count, not the wall clock: under CPU
    // load the wall-clock watchdog misreads a starved-but-healthy
    // loop as a wedge -- scheduling stretches the gaps between
    // rounds; the protocol's recovery windows do not stretch. The
    // test waits for the condition (every request resolved), never
    // for an elapsed time.
    run(4, 16, 64, 65_536, 0, 512, Watchdog::DryRounds(DRY_ROUNDS_CAP));
}
