//! An RPC benchmark: N small RPCs round-tripped through two Sessions
//! (client and server) driven by the same loop the serving example
//! uses.
//!
//! Measures ops/sec and round-trip latency across many rounds,
//! including percentiles, through the full upper-layer path:
//! header, frame, session, dedup, dispatch, reply.
//!
//! Run: cargo run --release --example bench_rpc

use std::time::{Duration, Instant};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Reply, Event};
use shinkansen::rpc_op;
use shinkansen::transport::Budget;

const ROUNDS: u32 = 100;

/// Warm-up before timing: the loop polled the server once per round from cold
/// and timed cold rounds; the p50 said nothing about steady-state cost
/// (the allocator bill lives in it). WARMUP rounds run untimed first.
const WARMUP: u32 = 200;

/// One size sweep entry. The copy budget (design.md, N8) gates the
/// slice-handle rework on this benchmark: copies that do not matter
/// at 5 bytes show up at 4 KiB and 60 KiB.
const SIZES: &[(&str, usize)] = &[("5B", 5), ("4KiB", 4096), ("60KiB", 61_440)];

fn run_one_size(payload_len: usize) -> (f64, f64, f64, f64, f64) {
    let server_local: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let client_local: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();

    let max_packet = 65_535;
    let server_bearer = BatchIoUring::bind(server_local, max_packet).expect("server bind");
    let server_addr = server_bearer.local_addr();
    let client_bearer = BatchIoUring::bind(client_local, max_packet).expect("client bind");
    let _client_addr = client_bearer.local_addr();

    let mut server = Session::server(server_bearer, Budget::new(64, max_packet));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "bench",
        |req: &shinkansen::rpc::dispatch::Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    let mut client = Session::client(client_bearer, Budget::new(8, max_packet), server_addr);

    let payload = vec![b'b'; payload_len];

    let one_round = |client: &mut Session<BatchIoUring>,
                     server: &mut Session<BatchIoUring>,
                     payload: &[u8]|
     -> bool {
        let request_id = match client.submit_small(0x01, 0x0, 0x0, payload, 10_000, 0, true) {
            Ok(id) => id,
            Err(_) => return false,
        };

        // Server: poll until the reply has left (a deadline, not the
        // lifetime sent_packets counter, which stays above 0 once
        // traffic flows).
        for _ in 0..1000 {
            server.poll(0);
            let mut answered = false;
            for e in server.poll(0) {
                if let Event::Answered { request_id: rid, .. } = e {
                    if rid == request_id {
                        answered = true;
                    }
                }
            }
            if answered {
                break;
            }
        }

        // Client: poll until the reply arrives or we time out.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            for event in client.poll(0) {
                if let Event::Completed { request_id: id, reply: Reply::Ok { .. } } = event {
                    if id == request_id {
                        return true;
                    }
                }
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::yield_now();
        }
    };

    // Warm-up: prime the allocator and the paths.
    for _ in 0..WARMUP {
        assert!(one_round(&mut client, &mut server, &payload), "warm-up round failed");
    }

    let start = Instant::now();
    let mut rtts_us: Vec<u64> = Vec::with_capacity(ROUNDS as usize);

    for _ in 0..ROUNDS {
        let t0 = Instant::now();
        assert!(one_round(&mut client, &mut server, &payload), "round did not complete");
        rtts_us.push(t0.elapsed().as_micros() as u64);
    }

    let elapsed = start.elapsed();
    rtts_us.sort();
    let pct = |p: f64| -> u64 { rtts_us[(p * (rtts_us.len() - 1) as f64) as usize] };
    let avg = rtts_us.iter().sum::<u64>() / rtts_us.len() as u64;

    let ops_per_sec = ROUNDS as f64 / elapsed.as_secs_f64();
    (
        ops_per_sec,
        avg as f64,
        pct(0.50) as f64,
        pct(0.95) as f64,
        pct(0.99) as f64,
    )
}

fn main() {
    for (label, len) in SIZES {
        let (ops, avg, p50, p95, p99) = run_one_size(*len);
        println!(
            "RPC round-trip benchmark ({} payload): {} rounds: {:.0} ops/sec",
            label, ROUNDS, ops
        );
        println!(
            "  avg RTT {:.1} us  p50 {:.1} us  p95 {:.1} us  p99 {:.1} us",
            avg, p50, p95, p99
        );
    }
}

