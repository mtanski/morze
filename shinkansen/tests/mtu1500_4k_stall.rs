//! Regression test for UDP MTU 1500 4 KiB multi-fragment PUT+GET.
//!
//! At MTU 1500, `frame_bytes()` is ~1408 bytes, so a 4096-byte PUT/GET
//! must use the streamed path (whereas 1024 bytes fits in one frame).
//! Covers serial (inflight=1) and concurrent (inflight=4) PUT+GET.

mod support;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use shinkansen::client::session::{Session, SubmitError};
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;

const OP_PUT: u8 = 0x10;
const OP_GET: u8 = 0x11;
const REQ_DEADLINE_MS: u64 = 2_000;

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
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        HandlerOutcome::Reply(Reply::ok(b"ok".to_vec()))
    }
}

struct GetHandler {
    calls: Arc<AtomicUsize>,
    size: usize,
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
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; self.size]))
    }
}

fn run_case(name: &str, size: usize, mtu: u32, inflight: usize, total_ops: usize) {
    let (client_b, server_b, _, _) = support::io_pair();
    let server_addr: SocketAddr = server_b.local_addr();
    let start = Instant::now();
    let puts = Arc::new(AtomicUsize::new(0));
    let gets = Arc::new(AtomicUsize::new(0));

    let mut client = Session::client(client_b, Budget::new(256, 65536), server_addr);
    let mut server = Session::server(server_b, Budget::new(256, 65536));
    client.set_path_mtu(mtu);
    server.set_path_mtu(mtu);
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
        size,
    }));
    support::drive_handshake(&mut client, &mut server);

    let stop = Arc::new(AtomicBool::new(false));
    let s_stop = stop.clone();
    let s_start = start;
    let mut s_server = server;
    let server_thread = std::thread::spawn(move || {
        while !s_stop.load(Ordering::Relaxed) {
            let now_ms = s_start.elapsed().as_millis() as u64;
            let _ = s_server.poll(now_ms);
        }
        (
            s_server.request_assemblies(),
            s_server.stream_outboxes(),
            s_server.grants_received(),
            s_server.reports_received(),
            s_server.repairs_sent(),
            s_server.errors(),
        )
    });

    let put_payload = vec![0xA5u8; size + 16];
    let get_payload = [0x11u8; 16];
    let mut in_flight: Vec<u64> = Vec::new();
    let mut submitted = 0usize;
    let mut completed = 0usize;
    let mut timed_out = 0usize;
    let mut erred = 0usize;
    let deadline = Instant::now() + Duration::from_secs(5);

    while completed + timed_out + erred < total_ops && Instant::now() < deadline {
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
                        eprintln!("[{name}] StreamChunk Err rid={request_id}: {code:#06x} {message}");
                        if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                            in_flight.remove(pos);
                        }
                        erred += 1;
                    }
                }
                Event::StreamCompleted { request_id, .. } => {
                    if let Some(pos) = in_flight.iter().position(|&id| id == request_id) {
                        in_flight.remove(pos);
                        completed += 1;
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
                    panic!("[{name}] handshake failed: {reason:?}");
                }
            }
        }
        while in_flight.len() < inflight && submitted < total_ops {
            let now_ms = start.elapsed().as_millis() as u64;
            let res = if submitted.is_multiple_of(2) {
                match client.submit_small(OP_PUT, 0, 0, &put_payload, REQ_DEADLINE_MS, now_ms, true)
                {
                    Err(SubmitError::TooLarge) => {
                        client.submit_stream(OP_PUT, 0, 0, &put_payload, REQ_DEADLINE_MS, now_ms)
                    }
                    other => other,
                }
            } else if size >= client.frame_bytes() {
                client.submit_stream(OP_GET, 0, 0, &get_payload, REQ_DEADLINE_MS, now_ms)
            } else {
                client.submit_small(OP_GET, 0, 0, &get_payload, REQ_DEADLINE_MS, now_ms, true)
            };
            match res {
                Ok(rid) => {
                    in_flight.push(rid);
                    submitted += 1;
                }
                Err(_) => break,
            }
        }
    }

    stop.store(true, Ordering::Relaxed);
    let srv = server_thread.join().unwrap();
    println!(
        "[{name}] completed={completed}/{total_ops} timed_out={timed_out} erred={erred} \
         puts={} gets={} in_flight={} in {:?} srv={srv:?}",
        puts.load(Ordering::Relaxed),
        gets.load(Ordering::Relaxed),
        in_flight.len(),
        start.elapsed(),
    );
    assert_eq!(completed, total_ops, "{name}: incomplete");
    assert_eq!(timed_out, 0, "{name}: timed out");
    assert_eq!(erred, 0, "{name}: erred");
}

#[test]
fn mtu1500_4k_put_get_serial() {
    run_case("4k-mtu1500-serial", 4096, 1500, 1, 16);
}

#[test]
fn mtu1500_4k_put_get_inflight_4() {
    run_case("4k-mtu1500-4inf", 4096, 1500, 4, 32);
}

#[test]
fn mtu1500_1k_put_get_small() {
    run_case("1k-mtu1500-small", 1024, 1500, 1, 16);
}
