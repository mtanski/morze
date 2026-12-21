//! The io_uring batch bearer bench: N lanes, each a thread with a
//! `BatchIoUring` (multishot receive into a provided buffer ring), a
//! `Reactor` and one echo server session, driven by
//! `shinkansen::reactor` (reactor::drive). One fresh client per lane,
//! on a `BatchIoUring` session, does N sequential echo RPC round
//! trips (op 0x01). The lane's peer slot is filled with the client's
//! address before each round trip (the one-peer shape: RecvMulti
//! returns no source address).
//!
//! Run:
//!   cargo run --release --example iouring_batch_bench -- --lanes 4 --chunks 256 --size 4096
//!
//! The lane's transport sees one client per lane and replies to it.

use std::env;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

use shinkansen::reactor::{drive, Reactor};

const USAGE: &str = "usage: iouring_batch_bench [--lanes <N>] [--chunks <N>] [--size <bytes>]
  --lanes <N>    number of lanes (default 4)
  --chunks <N>   number of RPC round trips per lane (default 256)
  --size <bytes> payload size per RPC (default 4096)
  --help         print this message and exit";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn parse_args(argv: &[String]) -> Result<(u32, u32, u32), String> {
    let mut lanes: u32 = 4;
    let mut chunks: u32 = 256;
    let mut size: u32 = 4096;
    let mut i = 1;
    while i < argv.len() {
        let arg = argv[i].as_str();
        match arg {
            "--help" | "-h" => {
                println!("{}", USAGE);
                std::process::exit(0);
            }
            "--lanes" => {
                i += 1;
                let v = argv.get(i).ok_or("--lanes needs a value")?;
                lanes = v.parse().map_err(|_| format!("bad --lanes: {}", v))?;
            }
            "--chunks" => {
                i += 1;
                let v = argv.get(i).ok_or("--chunks needs a value")?;
                chunks = v.parse().map_err(|_| format!("bad --chunks: {}", v))?;
            }
            "--size" => {
                i += 1;
                let v = argv.get(i).ok_or("--size needs a value")?;
                size = v.parse().map_err(|_| format!("bad --size: {}", v))?;
            }
            other => return Err(format!("unknown arg: {}", other)),
        }
        i += 1;
    }
    if lanes == 0 {
        return Err("--lanes must be >= 1".to_string());
    }
    if size == 0 {
        return Err("--size must be >= 1".to_string());
    }
    Ok((lanes, chunks, size))
}

fn echo_server(transport: BatchIoUring) -> Session<BatchIoUring> {
    let mut server = Session::server(transport, Budget::new(64, 65536));
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "echo",
        |req: &shinkansen::rpc::dispatch::Request<'_>| Reply::ok(req.payload.to_vec())
    )));
    server
}

fn round_trip(
    addr: SocketAddr,
    peer_slot: Arc<Mutex<Option<SocketAddr>>>,
    body: &[u8],
) -> Result<Reply, String> {
    let bearer =
        BatchIoUring::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap(), 65536)
            .map_err(|e| format!("client bind: {}", e))?;
    let client_addr = bearer.local_addr();
    let mut client = Session::client(bearer, Budget::new(64, 65536), addr);
    // One-peer shape: the server's reply target is the fresh client
    // socket, set out of band before each round trip.
    *peer_slot.lock().unwrap() = Some(client_addr);
    let now = now_ms();
    client
        .submit_small(0x01, 0, 0, body, 5_000, now, false)
        .map_err(|e| format!("submit: {:?}", e))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let now = now_ms();
        for ev in client.poll(now) {
            match ev {
                Event::Completed { reply, .. } => return Ok(reply),
                Event::TimedOut { .. } => return Err("timed out".to_string()),
                _ => {}
            }
        }
        if Instant::now() >= deadline {
            return Err("wall deadline exceeded".to_string());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn p50_of(sorted: &[f64]) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[sorted.len() / 2]
}

fn p99_of(sorted: &[f64]) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (sorted.len() * 99 / 100).min(sorted.len() - 1);
    sorted[idx]
}

#[derive(Default)]
struct PerLane {
    chunks: u32,
    successes: u32,
    failures: u32,
    latencies_ms: Vec<f64>,
}

fn main() {
    let argv: Vec<String> = env::args().collect();
    let (lane_count, chunks, size) = match parse_args(&argv) {
        Ok(args) => args,
        Err(msg) => {
            eprintln!("iouring_batch_bench: {}", msg);
            eprintln!("{}", USAGE);
            std::process::exit(2);
        }
    };

    let peer_slots: Vec<Arc<Mutex<Option<SocketAddr>>>> =
        (0..lane_count).map(|_| Arc::new(Mutex::new(None))).collect();
    let addr_slot: Arc<Mutex<Vec<(usize, SocketAddr)>>> = Arc::new(Mutex::new(Vec::new()));
    let slots_for_lanes = peer_slots.clone();
    let addr_slot_capture = addr_slot.clone();

    // One lane = one thread = one BatchIoUring + one echo server
    // driven through the reactor, the same shape as the snode lanes.
    let mut handles = Vec::new();
    for (i, _slot) in slots_for_lanes.iter().enumerate() {
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536)
            .unwrap_or_else(|e| panic!("lane {}: transport bind: {}", i, e));
        let local = bearer.local_addr();
        addr_slot_capture.lock().unwrap().push((i, local));
        let server = echo_server(bearer);
        let (events_tx, _rx) = std::sync::mpsc::channel::<Event>();
        handles.push(std::thread::spawn(move || {
            let mut reactor = Reactor::new();
            reactor.spawn(drive(server, events_tx));
            reactor.run();
        }));
    }

    // Wait for every lane to have published its bound address.
    let deadline = Instant::now() + Duration::from_secs(5);
    while addr_slot.lock().unwrap().len() < lane_count as usize {
        assert!(Instant::now() < deadline, "lanes did not bind in time");
        std::thread::sleep(Duration::from_millis(1));
    }
    let lanes: Vec<SocketAddr> = {
        let mut v = addr_slot.lock().unwrap().clone();
        v.sort_by_key(|(i, _)| *i);
        v.into_iter().map(|(_, a)| a).collect()
    };

    let mut per_lane: Vec<PerLane> = (0..lane_count).map(|_| PerLane::default()).collect();
    let mut total_latencies_ms: Vec<f64> = Vec::new();
    let mut total_successes: u32 = 0;
    let mut total_failures: u32 = 0;

    let payload: Vec<u8> = vec![0xABu8; size as usize];

    let wall_start = Instant::now();
    let mut failures: Vec<String> = Vec::new();

    // Every lane's client does `chunks` sequential echo round trips.
    let mut join = Vec::new();
    for i in 0..lane_count as usize {
        let addr = lanes[i];
        let slot = peer_slots[i].clone();
        let payload = payload.clone();
        join.push(std::thread::spawn(move || {
            let mut latencies = Vec::new();
            let mut oks = 0u32;
            let mut bads = 0u32;
            for _ in 0..chunks {
                let start = Instant::now();
                let out = round_trip(addr, slot.clone(), &payload);
                let ms = start.elapsed().as_secs_f64() * 1000.0;
                match out {
                    Ok(Reply::Ok { body }) if body.len() == size as usize
                        && body.iter().all(|&b| b == 0xAB) =>
                    {
                        oks += 1;
                        latencies.push(ms);
                    }
                    _ => {
                        bads += 1;
                    }
                }
            }
            (oks, bads, latencies)
        }));
    }
    for (i, h) in join.into_iter().enumerate() {
        let (oks, bads, latencies) = h.join().unwrap();
        per_lane[i].successes = oks;
        per_lane[i].failures = bads;
        per_lane[i].chunks = oks + bads;
        per_lane[i].latencies_ms = latencies;
        total_successes += oks;
        total_failures += bads;
        total_latencies_ms.extend(per_lane[i].latencies_ms.iter().copied());
        for _ in 0..bads {
            failures.push(format!("chunk on lane {}", i));
        }
    }

    let wall = wall_start.elapsed();
    let wall_s = wall.as_secs_f64();

    println!("lane chunks  p50(ms)  p99(ms)  ops/s");
    for (i, lane) in per_lane.iter().enumerate() {
        let mut lat = lane.latencies_ms.clone();
        lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let ops = lane.successes as f64 / wall_s;
        if lat.is_empty() {
            println!("{}   {}       -         -        -", i, lane.chunks);
            continue;
        }
        println!(
            "{}   {}   {:.2}      {:.2}      {:.1}",
            i,
            lane.chunks,
            p50_of(&lat),
            p99_of(&lat),
            ops
        );
    }
    let mut total_sorted = total_latencies_ms.clone();
    total_sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let total_ops = total_successes as f64 / wall_s;
    if total_sorted.is_empty() {
        println!("total   {}   -         -        -", total_successes);
    } else {
        println!(
            "total   {}   {:.2}      {:.2}      {:.1}",
            total_successes,
            p50_of(&total_sorted),
            p99_of(&total_sorted),
            total_ops
        );
    }

    let wall_ms = wall.as_secs_f64() * 1000.0;
    println!(
        "wall: {:.1} ms ({} chunks, {} succeeded, {} failed)",
        wall_ms, chunks, total_successes, total_failures
    );

    if !failures.is_empty() {
        std::process::exit(1);
    }
    std::process::exit(0);
}
