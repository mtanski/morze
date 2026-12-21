//! Reproducer for REVIEW.md R16: streamed 1 MiB PUT+GET operations
//! under concurrency (4 and 8 in flight per lane).
//!
//! Field signature (2026-12-11): serial 1 MiB is clean, 64 KiB is
//! clean, but 1 MiB put+get at 4+ in flight per lane hits deadline
//! failures and ~50 ops/s.
//!
//! Runs against loopback io_uring bearers with snode's lane limits
//! (`max_outstanding_smalls = 1024`) and no artificial loss.

mod support;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;

const CHUNK: usize = 1 << 20; // 1 MiB
const OP_PUT: u8 = 0x10;
const OP_GET: u8 = 0x11;
const REQ_DEADLINE_MS: u64 = 10_000;
const WALL: Duration = Duration::from_secs(30);
const NO_PROGRESS: Duration = Duration::from_secs(10);

struct PutHandler {
    calls: Arc<AtomicUsize>,
}

impl RpcHandler for PutHandler {
    fn name(&self) -> &'static str {
        "put"
    }
    fn tag(&self) -> u8 {
        OP_PUT
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let _ = req;
        HandlerOutcome::Reply(Reply::ok(b"ok".to_vec()))
    }
}

struct GetHandler {
    calls: Arc<AtomicUsize>,
}

impl RpcHandler for GetHandler {
    fn name(&self) -> &'static str {
        "get"
    }
    fn tag(&self) -> u8 {
        OP_GET
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; CHUNK]))
    }
}

struct Outcome {
    completed: usize,
    timed_out: usize,
    erred: usize,
    nocredit: usize,
    elapsed: Duration,
    stop_reason: String,
    in_flight_left: usize,
    server_assemblies: usize,
    server_outboxes: usize,
    server_grants_recv: usize,
    server_reports_recv: usize,
    server_resends_sent: usize,
    server_errors: usize,
    client_tx_refused: usize,
    client_send_errors: usize,
    client_errors: usize,
}

fn run_1mib(name: &str, inflight: usize, total_ops: usize, mtu: Option<u32>) -> Outcome {
    let (client_b, server_b, _, _) = support::io_pair();
    let server_addr: SocketAddr = server_b.local_addr();
    let start = Instant::now();
    let puts = Arc::new(AtomicUsize::new(0));
    let gets = Arc::new(AtomicUsize::new(0));

    let mut client = Session::client(client_b, Budget::new(256, 65536), server_addr);
    let mut server = Session::server(server_b, Budget::new(256, 65536));
    if let Some(m) = mtu {
        client.set_path_mtu(m);
        server.set_path_mtu(m);
    }
    let qd_limits = shinkansen::config::Limits {
        max_outstanding_smalls: 1024,
        ..Default::default()
    };
    client.set_limits(qd_limits.clone());
    server.set_limits(qd_limits);
    server.add_handler(Box::new(PutHandler {
        calls: puts.clone(),
    }));
    server.add_handler(Box::new(GetHandler {
        calls: gets.clone(),
    }));
    support::drive_handshake(&mut client, &mut server);

    let stop = Arc::new(AtomicBool::new(false));
    let stats = Arc::new(std::sync::Mutex::new((0usize, 0usize, 0usize, 0usize, 0usize, 0usize, 0usize, 0usize)));
    let s_stop = stop.clone();
    let s_stats = stats.clone();
    let s_start = start;
    let mut s_server = server;
    let server_thread = std::thread::spawn(move || {
        while !s_stop.load(Ordering::Relaxed) {
            let now_ms = s_start.elapsed().as_millis() as u64;
            let _ = s_server.poll(now_ms);
            *s_stats.lock().unwrap() = (
                s_server.request_assemblies(),
                s_server.stream_outboxes(),
                s_server.grants_received(),
                s_server.reports_received(),
                s_server.repairs_sent(),
                s_server.repair_errors(),
                s_server.tx_refused,
                s_server.errors(),
            );
        }
    });

    let put_payload = vec![0xA5u8; CHUNK];
    let get_payload = [0x11u8; 16];

    let mut in_flight: Vec<u64> = Vec::new();
    let mut erred_open: Vec<u64> = Vec::new();
    let mut submitted = 0usize;
    let mut completed = 0usize;
    let mut timed_out = 0usize;
    let mut erred = 0usize;
    let mut nocredit = 0usize;
    let mut stop_reason = String::new();
    let mut last_progress = Instant::now();
    let mut prev_done = 0usize;

    'run: while completed + timed_out + erred < total_ops {
        let now_ms = start.elapsed().as_millis() as u64;
        for ev in client.poll(now_ms) {
            match ev {
                Event::Completed { request_id, reply } => {
                    if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                        in_flight.remove(pos);
                    }
                    if matches!(reply, Reply::Ok { .. }) {
                        completed += 1;
                    } else {
                        erred += 1;
                        eprintln!("[{name}] Completed Err rid={request_id}: {reply:?}");
                    }
                }
                Event::StreamChunk {
                    request_id, reply, ..
                } => {
                    if let Reply::Err { code, message } = reply {
                        eprintln!(
                            "[{name}] StreamChunk Err rid={request_id}: {code:#06x} {message}"
                        );
                        if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                            in_flight.remove(pos);
                            erred_open.push(request_id);
                        }
                    }
                }
                Event::StreamCompleted { request_id, .. } => {
                    if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                        in_flight.remove(pos);
                        completed += 1;
                    } else if let Some(pos) = erred_open.iter().position(|&id| id == request_id) {
                        erred_open.remove(pos);
                        erred += 1;
                    }
                }
                Event::TimedOut { request_id } => {
                    eprintln!("[{name}] TimedOut rid={request_id} at {now_ms} ms");
                    if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                        in_flight.remove(pos);
                    }
                    timed_out += 1;
                }
                Event::Answered { .. } => {}
                Event::HandshakeFailed { reason } => {
                    stop_reason = format!("handshake failed: {reason:?}");
                    break 'run;
                }
            }
        }

        let mut held = false;
        while in_flight.len() < inflight && submitted < total_ops {
            let now_ms = start.elapsed().as_millis() as u64;
            let (op, body): (u8, &[u8]) = if submitted.is_multiple_of(2) {
                (OP_PUT, &put_payload)
            } else {
                (OP_GET, &get_payload)
            };
            match client.submit_stream(op, 0, 0, body, REQ_DEADLINE_MS, now_ms) {
                Ok(id) => {
                    submitted += 1;
                    in_flight.push(id);
                }
                Err(_) => {
                    nocredit += 1;
                    held = true;
                    break;
                }
            }
        }

        let done = completed + timed_out + erred;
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
        if held {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    let elapsed = start.elapsed();
    stop.store(true, Ordering::Relaxed);
    let _ = server_thread.join();
    let (sa, so, sg, sr, srs, sre, stxr, se) = *stats.lock().unwrap();

    let out = Outcome {
        completed,
        timed_out,
        erred,
        nocredit,
        elapsed,
        stop_reason,
        in_flight_left: in_flight.len(),
        server_assemblies: sa,
        server_outboxes: so,
        server_grants_recv: sg,
        server_reports_recv: sr,
        server_resends_sent: srs,
        server_errors: se,
        client_tx_refused: client.tx_refused,
        client_send_errors: client.send_errors,
        client_errors: client.errors(),
    };
    println!(
        "[{name}] completed={}/{total_ops} timed_out={} erred={} nocredit={} in_flight_left={} \
         in {:?} ({:.1} ops/s) stop='{}'\n  \
         server: asm={} outbox={} grants_recv={} reports_recv={} repairs_sent={} repair_errors={} tx_refused={} errors={}\n  \
         client: tx_refused={} send_errors={} errors={}",
        out.completed,
        out.timed_out,
        out.erred,
        out.nocredit,
        out.in_flight_left,
        out.elapsed,
        out.completed as f64 / out.elapsed.as_secs_f64(),
        out.stop_reason,
        out.server_assemblies,
        out.server_outboxes,
        out.server_grants_recv,
        out.server_reports_recv,
        out.server_resends_sent,
        sre,
        stxr,
        out.server_errors,
        out.client_tx_refused,
        out.client_send_errors,
        out.client_errors,
    );
    out
}

#[test]
fn r16_1mib_serial() {
    let o = run_1mib("1mib-serial", 1, 20, None);
    assert_eq!(o.completed, 20);
    assert_eq!(o.timed_out, 0);
    assert_eq!(o.erred, 0);
}

#[test]
fn r16_1mib_put_get_4_inflight() {
    let o = run_1mib("1mib-4inf", 4, 80, None);
    assert_eq!(o.completed, 80);
    assert_eq!(o.timed_out, 0);
    assert_eq!(o.erred, 0);
}

#[test]
fn r16_1mib_put_get_8_inflight() {
    let o = run_1mib("1mib-8inf", 8, 80, None);
    assert_eq!(o.completed, 80);
    assert_eq!(o.timed_out, 0);
    assert_eq!(o.erred, 0);
}

#[test]
fn r16_1mib_put_get_4_inflight_mtu9000() {
    let o = run_1mib("1mib-4inf-mtu9000", 4, 80, Some(9000));
    assert_eq!(o.completed, 80);
    assert_eq!(o.timed_out, 0);
    assert_eq!(o.erred, 0);
}

#[test]
fn r16_1mib_put_get_8_inflight_mtu9000() {
    let o = run_1mib("1mib-8inf-mtu9000", 8, 80, Some(9000));
    assert_eq!(o.completed, 80);
    assert_eq!(o.timed_out, 0);
    assert_eq!(o.erred, 0);
}

#[test]
fn r16_1mib_put_get_4_inflight_mtu1500() {
    let o = run_1mib("1mib-4inf-mtu1500", 4, 80, Some(1500));
    assert_eq!(o.completed, 80);
    assert_eq!(o.timed_out, 0);
    assert_eq!(o.erred, 0);
}

#[test]
fn r16_1mib_put_get_8_inflight_mtu1500() {
    let o = run_1mib("1mib-8inf-mtu1500", 8, 80, Some(1500));
    assert_eq!(o.completed, 80);
    assert_eq!(o.timed_out, 0);
    assert_eq!(o.erred, 0);
}
