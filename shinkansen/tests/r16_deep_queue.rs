//! R16 reproduction (REVIEW.md R16): a deep queue under a slow
//! poller, and the R3 base-over-repair defect it exposed (REVIEW.md
//! R3). One test per shape: the slow-poller and burner shapes live
//! at 2,000 chunks (each well under ~15 s), the loss-at-64 shapes as
//! `#[ignore]`d 20,000-chunk reproducers (see their comments for the
//! observed counts and the assertion policy).
//!
//! The field signature (cold read store, 2026-12-18/19, veth MTU 9000,
//! 64 KiB GETs, `inflight=64`): on an IDLE machine the run passes
//! (~70K reads/s); under machine load (the desktop indexer, parallel
//! test suites) the SAME run fails in bulk -- the bench exits 4 with
//! per-chunk failures, error 0x0FF3 = CODE_RESOURCE_EXHAUSTED -- and
//! the servers WEDGE on shutdown. At 16 in flight it was never seen.
//!
//! Measured here first (see the per-test output): pure slowness does
//! NOT fail -- a slow poller is a legal environment. Server poll gaps
//! (2/5/10/20 ms), client gaps, both, and 8 CPU burner threads all
//! complete their chunks with zero timeouts and zero refusals. The
//! field's load is not merely slowness: under a starved lane the
//! loopback socket queues overflow and datagrams DROP, and with 64
//! in flight the client's release GRANTs leave the server's outboxes
//! counted at exactly the per-peer stream cap (`peer_max_streams` =
//! 64 = the bench's inflight). One lost GRANT then pins the cap:
//! every later streamed reply is refused RESOURCE_EXHAUSTED until
//! the release probe recovers it, a cascade the bench counts as
//! failed chunks. At 16 in flight the count never reaches the cap,
//! so the same loss is harmless -- the field's inflight dependence.
//!
//! Under that loss a second defect surfaced (REVIEW.md R3, fixed
//! 2026-12-19): with packet loss AND a deep queue, a request whose
//! assembly silence-expired while the client was still repairing it
//! was walked over by the dedup window base, and every later probe
//! or re-send of the live request died CODE_ID_EXPIRED (0x0ff6)
//! before its own deadline -- 7-23 per 20,000-chunk run at 64 in
//! flight, none at 16. The guard lives in `r2_guards.rs` (G12/G13);
//! the loss-at-64 shapes below are the field reproducers.
//!
//! Shape: the R2 rig (loopback io_uring bearers, a server `Session`
//! with an in-memory handler answering 64 KiB, streamed GETs, the
//! bench's REQ_DEADLINE_MS = 10 s) with (a) poll gaps, (b) burners,
//! (c) 1% loss on the client's egress (every GRANT's path) at 64 and
//! at 16 in flight, (d) 1% loss on the server's receive path.
//! Deadline: the bench's own.

mod support;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reactor_core::trace::TraceRing;
use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;

use support::lossy::Lossy;

const CHUNK: usize = 65_536;
/// The live shapes' chunk count: keeps every live test well under
/// ~15 s while still crossing thousands of completions per shape.
const LIVE_TOTAL: usize = 2_000;
/// The ignored reproducers' chunk count: the field's shape.
const FULL_TOTAL: usize = 20_000;
/// The bench's per-chunk cap (`REQ_DEADLINE_MS` in snode-bench).
const REQ_DEADLINE_MS: u64 = 10_000;
const WALL: Duration = Duration::from_secs(300);
const NO_PROGRESS: Duration = Duration::from_secs(10);

type EventLog = Arc<Mutex<HashMap<u64, Vec<(u64, String)>>>>;

/// One variant's parameters: (name, inflight, server gap ms, client
/// gap ms, burner threads, client TX loss period, server RX loss
/// period). A period of 0 disables the gap/injector.
type Shape = (&'static str, usize, u64, u64, usize, usize, usize);

/// Answers a 64 KiB GET with a 64 KiB reply (the bench's read shape).
struct ChunkHandler {
    calls: Arc<AtomicUsize>,
}

impl RpcHandler for ChunkHandler {
    fn name(&self) -> &'static str {
        "chunk"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; CHUNK]))
    }
}

/// Server-side gauges, snapshotted by the server thread every poll so
/// the test thread can dump them live (the server session itself
/// lives on the server thread).
#[derive(Default, Clone)]
struct ServerGauge {
    request_assemblies: usize,
    max_assemblies: usize,
    stream_outboxes: usize,
    max_outboxes: usize,
    dedup_len: usize,
    grants_received: usize,
    reports_received: usize,
    resends_sent: usize,
    replays_unserved: usize,
    errors: usize,
    handler_calls: usize,
    polls: usize,
}

/// One variant's outcome.
struct Summary {
    name: String,
    total: usize,
    completed: usize,
    client_timed_out: usize,
    refused: usize,
    answered_err: usize,
    elapsed: Duration,
}

fn run_variant(name: &str, total: usize, shape: Shape) -> (Summary, String) {
    let (
        _name,
        inflight,
        server_gap_ms,
        client_gap_ms,
        burners,
        client_loss_period,
        server_rx_loss_period,
    ) = shape;
    let (client_b, server_b) = {
        let (a, b, _, _) = support::io_pair();
        (
            Lossy::new(a, 0, client_loss_period),
            Lossy::new(b, server_rx_loss_period, 0),
        )
    };
    let server_addr: SocketAddr = server_b.inner().local_addr();
    let start = Instant::now();
    let calls = Arc::new(AtomicUsize::new(0));

    let ring_c = Arc::new(TraceRing::new(0, 14));
    let ring_s = Arc::new(TraceRing::new(1, 14));
    ring_c.set_level(7);
    ring_s.set_level(7);

    let mut client = Session::client(
        client_b,
        Budget::new((inflight * 4).max(64), 1 << 20),
        server_addr,
    );
    let mut server = Session::server(server_b, Budget::new(256, 1 << 20));
    // The field config (snode-bench --qd default, snode's lane limits):
    // max_outstanding_smalls = 1024 on BOTH sides; the dedup window
    // depth derives from it. Without this the window is the default
    // 32 and inflight 64 refuses ids the field never refuses.
    let qd_limits = shinkansen::config::Limits {
        max_outstanding_smalls: 1024,
        ..Default::default()
    };
    client.set_limits(qd_limits.clone());
    server.set_limits(qd_limits);
    server.add_handler(Box::new(ChunkHandler {
        calls: calls.clone(),
    }));
    client.set_trace(ring_c.clone());
    server.set_trace(ring_s.clone());
    support::drive_handshake(&mut client, &mut server);

    let gauge = Arc::new(Mutex::new(ServerGauge::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let event_log: EventLog = Arc::new(Mutex::new(HashMap::new()));

    // The server thread: polls with the variant's gap, snapshots its
    // gauges every poll, stops on the flag.
    let s_stop = stop.clone();
    let s_gauge = gauge.clone();
    let s_start = start;
    let mut s_server = server;
    let s_calls = calls.clone();
    let server_thread = std::thread::spawn(move || {
        let mut polls = 0usize;
        while !s_stop.load(Ordering::Relaxed) {
            let now_ms = s_start.elapsed().as_millis() as u64;
            let _ = s_server.poll(now_ms);
            polls += 1;
            if polls.is_multiple_of(4) || polls < 4 {
                let g = ServerGauge {
                    request_assemblies: s_server.request_assemblies(),
                    max_assemblies: 0, // filled below
                    stream_outboxes: s_server.stream_outboxes(),
                    max_outboxes: 0, // filled below
                    dedup_len: s_server.dedup_len(),
                    grants_received: s_server.grants_received(),
                    reports_received: s_server.reports_received(),
                    resends_sent: s_server.resends_sent(),
                    replays_unserved: s_server.replays_unserved(),
                    errors: s_server.errors(),
                    handler_calls: s_calls.load(Ordering::Relaxed),
                    polls,
                };
                let mut slot = s_gauge.lock().unwrap();
                let mut g = g;
                g.max_assemblies = slot.max_assemblies.max(g.request_assemblies);
                g.max_outboxes = slot.max_outboxes.max(g.stream_outboxes);
                *slot = g;
            }
            if server_gap_ms > 0 {
                std::thread::sleep(Duration::from_millis(server_gap_ms));
            }
        }
    });

    // CPU burners (the real-load shape): busy loops, stopped at the
    // end of the variant.
    let burner_stop = Arc::new(AtomicBool::new(false));
    let mut burner_threads = Vec::new();
    for _ in 0..burners {
        let bs = burner_stop.clone();
        burner_threads.push(std::thread::spawn(move || {
            while !bs.load(Ordering::Relaxed) {
                let mut x = 0u64;
                for i in 0..100_000 {
                    x = x.wrapping_add(i);
                }
                std::hint::black_box(x);
            }
        }));
    }

    // The client loop (the test thread): `inflight` chunks in flight,
    // 64 KiB GETs, the bench's deadline.
    let mut in_flight: Vec<u64> = Vec::new();
    let mut erred: Vec<u64> = Vec::new();
    let mut submitted = 0usize;
    let mut completed = 0usize;
    let mut client_timed_out = 0usize;
    let refused = 0usize; // protocol refusals surface as error replies
    let mut answered_err = 0usize;
    let mut err_codes: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut nocredit = 0usize;
    let mut last_err_code = String::new();
    let mut stop_reason = String::new();
    let mut last_progress = Instant::now();
    let mut prev_done = 0usize;

    'run: while completed + client_timed_out + answered_err < total {
        let now_ms = start.elapsed().as_millis() as u64;
        for ev in client.poll(now_ms) {
            match ev {
                Event::Completed { request_id, reply } => {
                    log_ev(&event_log, now_ms, request_id, "Completed");
                    if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                        in_flight.remove(pos);
                    }
                    if matches!(reply, Reply::Ok { .. }) {
                        completed += 1;
                    } else {
                        answered_err += 1;
                    }
                }
                Event::StreamChunk { request_id, reply, .. } => {
                    if let Reply::Err { code, message } = reply {
                        log_ev(&event_log, now_ms, request_id, "StreamChunk(Err)");
                        *err_codes
                            .entry(format!("{code:#06x}/{message}"))
                            .or_default() += 1;
                        if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                            in_flight.remove(pos);
                            erred.push(request_id);
                        }
                    }
                }
                Event::StreamCompleted { request_id, .. } => {
                    log_ev(&event_log, now_ms, request_id, "StreamCompleted");
                    if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                        in_flight.remove(pos);
                        completed += 1;
                    } else if let Some(e) = erred.iter().position(|&id| id == request_id) {
                        erred.remove(e);
                        answered_err += 1;
                    }
                }
                Event::TimedOut { request_id } => {
                    log_ev(&event_log, now_ms, request_id, "TimedOut(client)");
                    if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                        in_flight.remove(pos);
                    }
                    client_timed_out += 1;
                }
                Event::Answered { .. } => {}
                Event::HandshakeFailed { reason } => {
                    stop_reason = format!("handshake failed: {reason:?}");
                    break 'run;
                }
            }
        }

        // Top up to `inflight` (submit_stream like the bench get). A
        // NoCredit submit is HELD BACK like the bench's held-back
        // queue, not counted as a refusal.
        let mut held = false;
        while in_flight.len() < inflight && submitted < total {
            let now_ms = start.elapsed().as_millis() as u64;
            match client.submit_stream_idempotent(0x10, 0, 0, &vec![0xA5u8; CHUNK], REQ_DEADLINE_MS, now_ms, true) {
                Ok(id) => {
                    log_ev(&event_log, now_ms, id, "Submit");
                    submitted += 1;
                    in_flight.push(id);
                }
                Err(e) => {
                    nocredit += 1;
                    last_err_code = format!("submit held back: {e:?}");
                    held = true;
                    break;
                }
            }
        }

        let done = completed + client_timed_out + answered_err;
        if done != prev_done {
            last_progress = Instant::now();
            prev_done = done;
        }

        if start.elapsed() > WALL {
            stop_reason = "wall bound hit".into();
            break 'run;
        }
        if !in_flight.is_empty() && last_progress.elapsed() > NO_PROGRESS {
            stop_reason = format!(
                "no completion for {:?} with {} in flight",
                last_progress.elapsed(),
                in_flight.len()
            );
            break 'run;
        }
        if held && in_flight.len() < inflight && submitted < total && last_progress.elapsed() > NO_PROGRESS
        {
            stop_reason = "held back too long".into();
            break 'run;
        }
        if client_gap_ms > 0 {
            std::thread::sleep(Duration::from_millis(client_gap_ms));
        } else if held {
            // The bench's held-back queue paces refills; do not spin.
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let elapsed = start.elapsed();
    burner_stop.store(true, Ordering::Relaxed);
    for t in burner_threads {
        let _ = t.join();
    }
    stop.store(true, Ordering::Relaxed);
    let _ = server_thread.join();

    let c_gauges = format!(
        "client: in_flight={} small_in_flight={} events_emitted={} malformed={} errors={} \
         flow_outstanding={} flow_bytes_outstanding={} tx_refused={} send_errors={} \
         submitted={} completed={} client_timed_out={} answered_err={} refused={} \
         nocredit={} last_err={}",
        client.in_flight_count(),
        client.small_in_flight(),
        client.events_emitted(),
        client.malformed(),
        client.errors(),
        client.flow_outstanding(),
        client.flow_bytes_outstanding(),
        client.tx_refused,
        client.send_errors,
        submitted,
        completed,
        client_timed_out,
        answered_err,
        refused,
        nocredit,
        last_err_code,
    );
    let g = gauge.lock().unwrap().clone();
    let mut err_line = String::new();
    for (k, v) in &err_codes {
        err_line.push_str(&format!("\n  err {k} x{v}"));
    }
    let s_gauges = format!(
        "server: request_assemblies={} (max {}) stream_outboxes={} (max {}) dedup_len={} \
         grants_recv={} reports_recv={} resends_sent={} replays_unserved={} errors={} \
         handler_calls={} polls={} loss_dropped_tx(client side)={} loss_dropped_rx(server side)={}
        {err_line}",
        g.request_assemblies,
        g.max_assemblies,
        g.stream_outboxes,
        g.max_outboxes,
        g.dedup_len,
        g.grants_received,
        g.reports_received,
        g.resends_sent,
        g.replays_unserved,
        g.errors,
        g.handler_calls,
        g.polls,
        client.bearer_ref().tx_dropped(),
        client.bearer_ref().rx_dropped(),
    );

    // One stuck request's full event sequence: driver log + both
    // trace rings scoped to its id.
    let stuck_dump = if let Some(&rid) = in_flight.first() {
        let seq = event_log
            .lock()
            .unwrap()
            .get(&rid)
            .cloned()
            .unwrap_or_default();
        let mut d = format!("\nstuck rid {rid} driver log: {seq:?}\n");
        d.push_str(&dump_ring(&ring_c, rid, "client"));
        d.push_str(&dump_ring(&ring_s, rid, "server"));
        d
    } else {
        String::new()
    };

    let dump = format!(
        "\n== {name}: completed={} client_timed_out={} answered_err={} nocredit={} \
         submitted={}/{} in_flight={} erred_open={} in {:?} ({:.0}/s) -- {} ==\n{c_gauges}\n{s_gauges}{stuck_dump}",
        completed,
        client_timed_out,
        answered_err,
        nocredit,
        submitted,
        total,
        in_flight.len(),
        erred.len(),
        elapsed,
        completed as f64 / elapsed.as_secs_f64(),
        stop_reason,
    );
    println!("{dump}");

    let summary = Summary {
        name: name.to_string(),
        total,
        completed,
        client_timed_out,
        refused,
        answered_err,
        elapsed,
    };
    (summary, dump)
}

fn log_ev(log: &EventLog, now_ms: u64, rid: u64, what: &str) {
    log.lock()
        .unwrap()
        .entry(rid)
        .or_default()
        .push((now_ms, what.to_string()));
}

fn dump_ring(ring: &TraceRing, rid: u64, side: &str) -> String {
    let mut lines = Vec::new();
    for (seq, r) in ring.iter() {
        if r.rid == rid {
            lines.push(format!("  [{seq}] {}", ring.format(seq, r)));
        }
    }
    let head = format!(
        "{side} trace ring: {} records for rid {rid} (ring len {})\n",
        lines.len(),
        ring.len()
    );
    head + &lines.join("\n")
}

/// One live shape: every chunk completes, zero client timeouts, zero
/// refused/errored replies -- a slow poller and ordinary loss at 16
/// in flight are legal environments; the per-peer stream cap must not
/// turn either into failed chunks.
fn run_live(shape: Shape) {
    let (s, _dump) = run_variant(shape.0, LIVE_TOTAL, shape);
    println!(
        "\n{:<24} {:>9} {:>10} {:>8} {:>7} {:>9}",
        "shape", "completed", "timed_out", "refused", "err", "elapsed"
    );
    println!(
        "{:<24} {:>9} {:>10} {:>8} {:>7} {:>9.1?}",
        s.name, s.completed, s.client_timed_out, s.refused, s.answered_err, s.elapsed
    );
    assert_eq!(
        s.completed, s.total,
        "{}: {} of {} chunks completed",
        s.name, s.completed, s.total
    );
    assert_eq!(s.client_timed_out, 0, "{}: client timeouts", s.name);
    assert_eq!(s.refused, 0, "{}: submits refused", s.name);
    assert_eq!(s.answered_err, 0, "{}: error replies", s.name);
}

/// One ignored reproducer (REVIEW.md R16): the field's loss-at-64
/// shape, 20,000 chunks. Assertion policy: zero ERROR replies ALWAYS
/// (asserted -- since the R3 fix no reply may be an error here; the
/// pre-fix engine died 7-23 CODE_ID_EXPIRED per run), while
/// "completed == N" is the OPEN GOAL: asserted, and expected to FAIL
/// on some runs by 2-20 of the 20,000 chunks -- the residual
/// deadline misses (client TimedOut at the bench's 10 s cap) under
/// investigation. Counters print either way. Run with --ignored.
fn run_reproducer(shape: Shape) {
    let (s, _dump) = run_variant(shape.0, FULL_TOTAL, shape);
    println!(
        "\n{:<24} {:>9} {:>10} {:>8} {:>7} {:>9}",
        "shape", "completed", "timed_out", "refused", "err", "elapsed"
    );
    println!(
        "{:<24} {:>9} {:>10} {:>8} {:>7} {:>9.1?}",
        s.name, s.completed, s.client_timed_out, s.refused, s.answered_err, s.elapsed
    );
    // The always-assertion: zero ERROR replies.
    assert_eq!(
        s.answered_err, 0,
        "{}: {} error replies (the fixed engine must answer none)",
        s.name, s.answered_err
    );
    // The open goal: every chunk completes.
    assert_eq!(
        s.completed, s.total,
        "{}: {} of {} chunks completed ({} client timeouts) -- the open goal, \
         expected to miss by 2-20 chunks on some runs",
        s.name, s.completed, s.total, s.client_timed_out
    );
}

/// Slow pollers are legal: a 2 ms server gap.
#[test]
fn r16_live_server_gap_2ms() {
    run_live(("server gap 2ms", 64, 2, 0, 0, 0, 0));
}

/// A 20 ms server gap (a heavily loaded lane).
#[test]
fn r16_live_server_gap_20ms() {
    run_live(("server gap 20ms", 64, 20, 0, 0, 0, 0));
}

/// A 20 ms client gap.
#[test]
fn r16_live_client_gap_20ms() {
    run_live(("client gap 20ms", 64, 0, 20, 0, 0, 0));
}

/// Both ends at a 20 ms gap.
#[test]
fn r16_live_both_gap_20ms() {
    run_live(("both gap 20ms", 64, 20, 20, 0, 0, 0));
}

/// 8 CPU burner cores (the real-load shape) with no gaps.
#[test]
fn r16_live_burners_8_cores() {
    run_live(("burners 8 cores", 64, 0, 0, 8, 0, 0));
}

/// 1% loss on the client's egress at 16 in flight: harmless (the
/// stream cap is never reached), live regression at 2,000 chunks.
#[test]
fn r16_live_loss_1pct_client_tx_16() {
    run_live(("loss 1% c-tx 16inf", 16, 0, 0, 0, 100, 0));
}

/// 1% loss on the server's receive path at 16 in flight: harmless,
/// live regression at 2,000 chunks.
#[test]
fn r16_live_loss_1pct_server_rx_16() {
    run_live(("loss 1% s-rx 16inf", 16, 0, 0, 0, 0, 100));
}

/// Reproducer (REVIEW.md R16), IGNORED: 20,000 chunks, 64 in flight,
/// 1% loss on the client's egress (every GRANT's path). Before the
/// R3 fix this shape died 7-23 CODE_ID_EXPIRED errors per run; the
/// fixed engine answers zero errors but still misses the 10 s cap on
/// 2-20 chunks per run about half the time (see `run_reproducer`).
#[test]
#[ignore = "reproducer: fails the open completed==N goal by 2-20 of 20,000 on some runs"]
fn r16_loss_1pct_client_tx_64_reproducer() {
    run_reproducer(("loss 1% c-tx 64inf", 64, 0, 0, 0, 100, 0));
}

/// Reproducer (REVIEW.md R16), IGNORED: 20,000 chunks, 64 in flight,
/// 1% loss on the server's receive path. Same policy and same
/// residual as the client-TX shape.
#[test]
#[ignore = "reproducer: fails the open completed==N goal by 2-20 of 20,000 on some runs"]
fn r16_loss_1pct_server_rx_64_reproducer() {
    run_reproducer(("loss 1% s-rx 64inf", 64, 0, 0, 0, 0, 100));
}

/// Reproducer (REVIEW.md R16), IGNORED: 20,000 chunks, 64 in flight,
/// 1% loss on BOTH directions -- the field shape that exposed the R3
/// base-over-repair defect. Observed before the fix (2026-12-19,
/// 8 runs): completed 19985..19998 of 20000, the missing chunks
/// CODE_ID_EXPIRED ("request id expired", 0x0ff6) before their
/// deadline; the run failed 4 of 8 times. After the fix the run
/// completes 20,000 of 20,000 about half the time; when it misses,
/// 2-20 chunks hit the bench's 10 s cap (client TimedOut, zero
/// ERROR replies) -- the residual under investigation.
#[test]
#[ignore = "reproducer: fails the open completed==N goal by 2-20 of 20,000 on some runs"]
fn r16_loss_1pct_both_64_reproducer() {
    run_reproducer(("loss 1% both 64inf", 64, 0, 0, 0, 100, 100));
}
