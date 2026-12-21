//! The io_uring thread-per-core harness: N lanes, each a thread with an
//! io_uring ring, a `Reactor` and a toy server session, driven by fresh
//! per-round-trip clients over plain UDP, hashed the same way the toy
//! snode routes chunks (FNV-1a over the 16 id bytes, lane = hash % N).
//!
//! Run:
//!   cargo run --release --example io_threads_bench -- --lanes 4 --chunks 512 --size 4096
//!
//! One client per round trip (the toy snode's shape); the lane's
//! transport sees one client per lane and replies to it (the toy's
//! one-peer shape: the harness sets the peer slot before each round
//! trip so the server's reply target is tracked out of band).

use std::env;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::{BatchIoUring, IoUringTransport};
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

use shinkansen::reactor::threads::spawn_lanes;

const USAGE: &str = "usage: io_threads_bench [--lanes <N>] [--chunks <N>] [--size <bytes>]
  --lanes <N>    number of lanes (default 4)
  --chunks <N>   number of chunks (default 512)
  --size <bytes> payload size per chunk (default 4096)
  --help         print this message and exit";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn parse_args(argv: &[String]) -> Result<(u32, u32, u32), String> {
    let mut lanes: u32 = 4;
    let mut chunks: u32 = 512;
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

fn id_for(i: u32) -> [u8; 16] {
    let mut id = [0x5Au8; 16];
    id[..8].copy_from_slice(&(i as u64).to_le_bytes());
    id
}

fn fnv1a(id: &[u8; 16]) -> u64 {
    let mut hash: u64 = 1469598103934665603;
    for &b in id {
        hash ^= b as u64;
        hash = hash.wrapping_mul(1099511628211);
    }
    hash
}

fn lane_for(id: &[u8; 16], lanes: u32) -> u32 {
    (fnv1a(id) as u32) % lanes
}

type Store = Arc<Mutex<Vec<([u8; 16], Vec<u8>)>>>;

fn toy_server(transport: IoUringTransport, store: Store) -> Session<IoUringTransport> {
    let mut server = Session::server(transport, Budget::new(64, 65536));

    let f1 = store.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x10,
        "put_chunk",
        move |req: &shinkansen::rpc::dispatch::Request<'_>| {
            let body = req.payload;
            if body.len() < 16 {
                return Reply::err(0x0004, "payload shorter than 16 bytes");
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&body[..16]);
            let data = &body[16..];
            let mut cells = f1.lock().unwrap();
            cells.retain(|(k, _)| k != &id);
            cells.push((id, data.to_vec()));
            Reply::ok(b"ok".to_vec())
        }
    )));

    let f2 = store.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x11,
        "get_chunk",
        move |req: &shinkansen::rpc::dispatch::Request<'_>| {
            let body = req.payload;
            if body.len() != 16 {
                return Reply::err(0x0004, "payload must be 16 bytes");
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(body);
            let cells = f2.lock().unwrap();
            if let Some((_, payload)) = cells.iter().find(|(k, _)| k == &id) {
                let mut out = Vec::with_capacity(1 + payload.len());
                out.push(0u8);
                out.extend_from_slice(payload);
                Reply::ok(out)
            } else {
                Reply::ok(vec![1u8])
            }
        }
    )));

    server
}

fn round_trip(
    port: u16,
    peer_slot: Arc<Mutex<Option<SocketAddr>>>,
    op: u8,
    body: &[u8],
) -> Result<Reply, String> {
    let addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap(), 65536)
        .map_err(|e| format!("client bind: {}", e))?;
    let client_addr = bearer.local_addr();
    *peer_slot.lock().unwrap() = Some(client_addr);
    let mut client = Session::client(bearer, Budget::new(64, 65536), addr);
    let now = now_ms();
    client
        .submit_small(op, 0, 0, body, 5_000, now, false)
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
            eprintln!("io_threads_bench: {}", msg);
            eprintln!("{}", USAGE);
            std::process::exit(2);
        }
    };

    let peer_slots: Vec<Arc<Mutex<Option<SocketAddr>>>> =
        (0..lane_count).map(|_| Arc::new(Mutex::new(None))).collect();
    let stores: Vec<Store> = (0..lane_count).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
    let _peer_slots_capture = peer_slots.clone();
    let port_slot: Arc<Mutex<Vec<(usize, SocketAddr)>>> = Arc::new(Mutex::new(Vec::new()));
    let port_slot_capture = port_slot.clone();

    let lanes = spawn_lanes(
        lane_count,
        move |i| {
            let transport = IoUringTransport::bind("127.0.0.1:0".parse().unwrap(), 65536)
                .expect("transport bind");
            let local = transport.local_addr();
            port_slot_capture.lock().unwrap().push((i, local));
            toy_server(transport, stores[i].clone())
        },
        port_slot,
    )
    .unwrap_or_else(|e| {
        eprintln!("io_threads_bench: spawn_lanes: {}", e);
        std::process::exit(1);
    });

    let mut per_lane: Vec<PerLane> = (0..lane_count).map(|_| PerLane::default()).collect();
    let mut total_latencies_ms: Vec<f64> = Vec::new();
    let mut total_successes: u32 = 0;
    let mut total_failures: u32 = 0;

    let wall_start = Instant::now();
    let mut failures: Vec<String> = Vec::new();

    for i in 0..chunks {
        let id = id_for(i);
        let lane = lane_for(&id, lane_count) as usize;
        let port = lanes.lanes[lane].port;

        let mut body = Vec::with_capacity(16 + size as usize);
        body.extend_from_slice(&id);
        body.extend_from_slice(&vec![0xABu8; size as usize]);

        let op_start = Instant::now();
        let put_reply = round_trip(port, peer_slots[lane].clone(), 0x10, &body);
        let get_reply = match put_reply {
            Ok(Reply::Ok { .. }) => round_trip(port, peer_slots[lane].clone(), 0x11, &id),
            _ => Err("put failed".to_string()),
        };
        let latency_ms = op_start.elapsed().as_secs_f64() * 1000.0;

        let ok = match get_reply {
            Ok(Reply::Ok { body: payload }) => {
                !payload.is_empty()
                    && payload[0] == 0u8
                    && payload[1..].len() == size as usize
                    && payload[1..].iter().all(|&b| b == 0xAB)
            }
            _ => false,
        };

        per_lane[lane].chunks += 1;
        if ok {
            per_lane[lane].successes += 1;
            per_lane[lane].latencies_ms.push(latency_ms);
            total_latencies_ms.push(latency_ms);
            total_successes += 1;
        } else {
            per_lane[lane].failures += 1;
            total_failures += 1;
            failures.push(format!("chunk {} (lane {}, port {})", i, lane, port));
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
        eprintln!("failures:");
        for f in &failures {
            eprintln!("  {}", f);
        }
        std::process::exit(1);
    }
    std::process::exit(0);
}
