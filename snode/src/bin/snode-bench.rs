//! snode-bench: throughput and latency load generator for snode over
//! reactor (io_uring) :: UDP :: shinkansen.
//!
//! Each client thread owns its own socket(s). Under `--mux`, each worker
//! thread binds its own `BatchIoUring` and constructs a single-lane
//! `MuxBearer<BatchIoUring>` inside the thread with one slot per target
//! server lane (no cross-thread `MuxBearer` sharing).

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[path = "bench/workers.rs"]
mod workers;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Instant;

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use shinkansen::bearer::{BatchIoUring, MuxBearer};
use shinkansen::client::Session;
use shinkansen::transport::Budget;
use shinkansen::Limits;

use workers::{
    client_worker, fiber_client_worker, id_for, stackless_client_worker, WorkerResult, RANGE_CHUNKS,
};

const AFTER_HELP: &str = "\
The store and its flush policy belong to the external `snode` processes
named by --server; no server lanes are spawned in-process.";

fn parse_mtu(s: &str) -> Result<u32, String> {
    let m: u32 = s.parse().map_err(|_| format!("bad --mtu: {s}"))?;
    if !(1280..=65536).contains(&m) {
        return Err(format!("--mtu {m} outside the valid range 1280..=65536"));
    }
    Ok(m)
}

#[derive(Debug, Parser)]
#[command(
    name = "snode-bench",
    about = "Throughput and latency load generator for snode over reactor (io_uring) :: UDP :: shinkansen",
    after_help = AFTER_HELP,
)]
struct Cli {
    /// Server lane addresses, comma-separated, one per lane, indexed in the order given
    #[arg(long)]
    server: String,

    /// Chunks to put+get in total
    #[arg(long, default_value_t = 1024)]
    chunks: u32,

    /// Payload size per chunk in bytes
    #[arg(long, default_value_t = 4096)]
    size: u32,

    /// Concurrent client threads (default: one per --server address)
    #[arg(long)]
    clients: Option<u32>,

    /// In-flight substreams per client
    #[arg(long, default_value_t = 1)]
    inflight: usize,

    /// Outstanding hard ceiling both sides
    #[arg(long, default_value_t = 1024)]
    qd: usize,

    /// Client local bind address
    #[arg(long, default_value = "127.0.0.1")]
    bind_ip: String,

    /// Path MTU override (1280..=65536)
    #[arg(long, value_parser = parse_mtu)]
    mtu: Option<u32>,

    /// Fiber-driven clients (one fiber per chunk) instead of the poll loop
    #[arg(long)]
    fiber: bool,

    /// Stackless PollTask clients (executor-driven) instead of the poll loop
    #[arg(long)]
    stackless: bool,

    /// Count a chunk at put ack (no get); poll/stackless only
    #[arg(long)]
    put_only: bool,

    /// Read a populated store (no puts); poll only
    #[arg(long)]
    get_only: bool,

    /// Byte-verify get payloads (off by default); poll/stackless only
    #[arg(long)]
    verify: bool,

    /// Fail chunks whose put/get latency exceeds n ms (0 = off; poll/stackless only)
    #[arg(long, default_value_t = 0)]
    chunk_timeout_ms: u64,

    /// Poll driver only: each worker uses one local socket (`MuxBearer`) with one slot per target server lane
    #[arg(long)]
    mux: bool,

    /// Number of reuseport lanes on the single server port (steers HELLO by session_id)
    #[arg(long, default_value_t = 1)]
    lanes: usize,

    /// Steer lanes across consecutive server ports P..P+K-1 (e.g. AF_XDP multi-lane)
    #[arg(long)]
    port_per_lane: bool,

    /// Extent-store shard count for lane steering when --lanes > 1
    #[arg(long, default_value_t = 16)]
    shards: usize,

    /// Issue 28-byte READ_RANGE ops across the first N populated 4 MiB chunks
    #[arg(long, default_value_t = 0)]
    range_read: u32,

    /// Optional shared session auth token for shinkansen Hello handshake
    #[arg(long, env = "MORZE_AUTH_TOKEN")]
    auth_token: Option<String>,
}

struct Args {
    server: String,
    chunks: u32,
    size: u32,
    clients: u32,
    inflight: usize,
    qd: usize,
    fiber: bool,
    put_only: bool,
    get_only: bool,
    verify: bool,
    chunk_timeout_ms: u64,
    stackless: bool,
    mux: bool,
    lanes: usize,
    port_per_lane: bool,
    shards: usize,
    range_read: u32,
    bind_ip: String,
    mtu: Option<u32>,
    auth_token: Option<Vec<u8>>,
}

fn resolve_cli(cli: Cli) -> Result<Args, String> {
    if cli.chunks == 0 || cli.size == 0 {
        return Err("--chunks and --size must be >= 1".to_string());
    }
    if cli.server.is_empty() {
        return Err("--server is required: comma-separated lane addresses".to_string());
    }
    if cli.server.split(',').any(|s| s.trim().is_empty()) {
        return Err("--server needs one addr per lane: addr[,addr...]".to_string());
    }
    let clients = cli.clients.unwrap_or_else(|| {
        cli.server
            .split(',')
            .filter(|s| !s.trim().is_empty())
            .count() as u32
    });
    if clients == 0 {
        return Err("--clients must be >= 1".to_string());
    }
    if cli.inflight == 0 {
        return Err("--inflight must be >= 1".to_string());
    }
    if cli.qd == 0 {
        return Err("--qd must be >= 1".to_string());
    }
    if cli.fiber && cli.put_only {
        return Err("--put-only is poll/stackless only".to_string());
    }
    if cli.get_only && (cli.fiber || cli.stackless || cli.mux) {
        return Err("--get-only is poll-driver only".to_string());
    }
    if cli.get_only && cli.put_only {
        return Err("--get-only and --put-only are mutually exclusive".to_string());
    }
    if cli.fiber && cli.verify {
        return Err("--verify is poll/stackless only".to_string());
    }
    if cli.fiber && cli.chunk_timeout_ms > 0 {
        return Err("--chunk-timeout-ms is poll/stackless only".to_string());
    }
    if cli.fiber && cli.stackless {
        return Err("--fiber and --stackless are mutually exclusive".to_string());
    }
    if cli.mux && (cli.stackless || cli.fiber) {
        return Err("--mux is poll-driver only".to_string());
    }
    let auth_token = cli
        .auth_token
        .filter(|t| !t.is_empty())
        .map(String::into_bytes);
    if let Some(ref t) = auth_token {
        if t.len() > shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES {
            return Err(format!(
                "--auth-token exceeds {} bytes",
                shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES
            ));
        }
    }
    Ok(Args {
        server: cli.server,
        chunks: cli.chunks,
        size: cli.size,
        clients,
        inflight: cli.inflight,
        qd: cli.qd,
        fiber: cli.fiber,
        put_only: cli.put_only,
        get_only: cli.get_only,
        verify: cli.verify,
        chunk_timeout_ms: cli.chunk_timeout_ms,
        stackless: cli.stackless,
        mux: cli.mux,
        lanes: cli.lanes.max(1),
        port_per_lane: cli.port_per_lane,
        shards: cli.shards.max(1),
        range_read: cli.range_read,
        bind_ip: cli.bind_ip,
        mtu: cli.mtu,
        auth_token,
    })
}

#[cfg(test)]
fn parse_args(argv: &[String]) -> Result<Args, String> {
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    resolve_cli(cli)
}

fn parse_servers(s: &str) -> Result<Vec<SocketAddr>, String> {
    let mut out = Vec::new();
    for part in s.split(',') {
        let p = part.trim();
        if p.is_empty() {
            return Err("--server contains empty address entry".to_string());
        }
        let addr: SocketAddr = p
            .parse()
            .map_err(|e| format!("bad server address {p:?}: {e}"))?;
        out.push(addr);
    }
    if out.is_empty() {
        return Err("--server is empty".to_string());
    }
    Ok(out)
}

fn expand_lane_ports(base: Vec<SocketAddr>, lanes: usize, port_per_lane: bool) -> Vec<SocketAddr> {
    if !port_per_lane || base.len() != 1 || lanes <= 1 {
        return base;
    }
    let first = base[0];
    (0..lanes)
        .map(|i| SocketAddr::new(first.ip(), first.port().saturating_add(i as u16)))
        .collect()
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn hist_from_ms(samples: &[f64]) -> Histogram<u64> {
    let mut h = match Histogram::<u64>::new_with_bounds(1, 600_000_000, 3) {
        Ok(h) => h,
        Err(_) => return Histogram::<u64>::new(3).unwrap_or_else(|_| unreachable!()),
    };
    for &ms in samples {
        let us = (ms * 1000.0).round() as u64;
        if us >= 1 {
            let _ = h.record(us.min(600_000_000));
        }
    }
    h
}

#[derive(Serialize)]
struct LatencyMs {
    p50: f64,
    p99: f64,
    p999: f64,
    max: f64,
}

impl LatencyMs {
    fn from_hist(h: &Histogram<u64>) -> Self {
        if h.is_empty() {
            return Self {
                p50: 0.0,
                p99: 0.0,
                p999: 0.0,
                max: 0.0,
            };
        }
        Self {
            p50: round3(h.value_at_quantile(0.50) as f64 / 1000.0),
            p99: round3(h.value_at_quantile(0.99) as f64 / 1000.0),
            p999: round3(h.value_at_quantile(0.999) as f64 / 1000.0),
            max: round3(h.max() as f64 / 1000.0),
        }
    }
}

#[derive(Serialize)]
struct ResultLine {
    mode: &'static str,
    chunks: u32,
    succeeded: u32,
    failed: u32,
    refusals: u32,
    ops_per_sec: f64,
    gb_per_sec: f64,
    read_ops_per_sec: f64,
    write_ops_per_sec: f64,
    read_gb_per_sec: f64,
    write_gb_per_sec: f64,
    put_ms: LatencyMs,
    get_ms: LatencyMs,
    e2e_ms: LatencyMs,
    wall_ms: f64,
    servers: usize,
    clients: u32,
    inflight: usize,
    size: u32,
    put_only: bool,
    get_only: bool,
}

fn result_json(
    args: &Args,
    total: &WorkerResult,
    wall_s: f64,
    total_ops: f64,
    payload_gbs: f64,
    servers: usize,
) -> String {
    let put_hist = hist_from_ms(&total.put_ms);
    let get_hist = hist_from_ms(&total.get_ms);
    let e2e_samples: Vec<f64> = total.latencies.iter().map(|&(_, ms)| ms).collect();
    let e2e_hist = hist_from_ms(&e2e_samples);
    let mode = if args.get_only {
        "read"
    } else if args.put_only {
        "write"
    } else {
        "rw"
    };
    let read_ops = if args.put_only { 0.0 } else { total_ops };
    let write_ops = if args.get_only { 0.0 } else { total_ops };
    let read_gbs = read_ops * args.size as f64 / 1e9;
    let write_gbs = write_ops * args.size as f64 / 1e9;
    let line = ResultLine {
        mode,
        chunks: args.chunks,
        succeeded: total.successes,
        failed: total.failures,
        refusals: total.refusals,
        ops_per_sec: round3(total_ops),
        gb_per_sec: round3(payload_gbs),
        read_ops_per_sec: round3(read_ops),
        write_ops_per_sec: round3(write_ops),
        read_gb_per_sec: round3(read_gbs),
        write_gb_per_sec: round3(write_gbs),
        put_ms: LatencyMs::from_hist(&put_hist),
        get_ms: LatencyMs::from_hist(&get_hist),
        e2e_ms: LatencyMs::from_hist(&e2e_hist),
        wall_ms: round3(wall_s * 1000.0),
        servers,
        clients: args.clients,
        inflight: args.inflight,
        size: args.size,
        put_only: args.put_only,
        get_only: args.get_only,
    };
    serde_json::to_string(&line).unwrap_or_else(|e| format!("{{\"error\":\"{e}\"}}"))
}

fn resolve_session_mtu(addr: SocketAddr, local_mtu: u32, mtu_override: Option<u32>) -> u32 {
    match mtu_override {
        Some(m) => m,
        None => shinkansen::bearer::path_mtu_to(addr).unwrap_or(local_mtu),
    }
}

fn owned_chunks_for_worker(args: &Args, w: usize) -> Vec<u32> {
    let lanes = args.lanes;
    let shards = args.shards;
    let workers_per_lane = (args.clients as usize).div_ceil(lanes);
    if lanes > 1 {
        let my_lane = w % lanes;
        let my_slot = w / lanes;
        (0..args.chunks)
            .filter(|&i| {
                let cid = u128::from_le_bytes(id_for(i));
                snode::cluster_caps::chunk_shard(cid, shards) % lanes == my_lane
                    && ((i as usize) / lanes) % workers_per_lane == my_slot
            })
            .collect()
    } else {
        (0..args.chunks)
            .filter(|i| i % args.clients == w as u32)
            .collect()
    }
}

fn main() {
    let cli = Cli::parse();
    let args = match resolve_cli(cli) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("snode-bench: {e}");
            std::process::exit(2);
        }
    };
    let bind_ip: std::net::IpAddr = match args.bind_ip.parse() {
        Ok(ip) => ip,
        Err(e) => {
            eprintln!("snode-bench: bad --bind-ip {:?}: {e}", args.bind_ip);
            std::process::exit(2);
        }
    };
    let bind_addr = SocketAddr::new(bind_ip, 0);
    let parsed_ports = match parse_servers(&args.server) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("snode-bench: {e}");
            std::process::exit(1);
        }
    };
    let ports = expand_lane_ports(parsed_ports, args.lanes, args.port_per_lane);
    eprintln!(
        "config: servers={} chunks={} size={} bearer=iouring_batch clients={} inflight={} qd={} client={}",
        ports.len(),
        args.chunks,
        args.size,
        args.clients,
        args.inflight,
        args.qd,
        if args.stackless {
            "stackless"
        } else if args.fiber {
            "fiber"
        } else if args.mux {
            "poll+mux"
        } else {
            "poll"
        }
    );

    let limits = Limits {
        max_outstanding_smalls: args.qd,
        ..Limits::default()
    };
    let worker_window_bytes = args.inflight.saturating_mul(args.size as usize);
    RANGE_CHUNKS.store(args.range_read, Ordering::Relaxed);

    let mut handles = Vec::new();
    let wall_start = if args.mux {
        // Under --mux, every worker thread binds its own BatchIoUring and builds
        // its own single-lane MuxBearer inside the worker thread so slots are
        // never shared across threads.
        let t0 = Instant::now();
        for w in 0..args.clients as usize {
            let owned = owned_chunks_for_worker(&args, w);
            let target_ports = ports.clone();
            let limits = limits.clone();
            let auth_token = args.auth_token.clone();
            let size = args.size as usize;
            let inflight = args.inflight;
            let qd = args.qd;
            let put_only = args.put_only;
            let get_only = args.get_only;
            let verify = args.verify;
            let chunk_timeout_ms = args.chunk_timeout_ms;
            let mtu_override = args.mtu;
            let lanes = args.lanes;
            let port_per_lane = args.port_per_lane;
            handles.push(std::thread::spawn(move || {
                let (bearer, local_mtu) = BatchIoUring::bind_for_path(
                    bind_addr,
                    limits.rx_buffers,
                    limits.tx_slots,
                    worker_window_bytes,
                )
                .unwrap_or_else(|e| {
                    eprintln!("snode-bench: worker {w} mux client bearer bind: {e}");
                    std::process::exit(1);
                });
                let mux_root = MuxBearer::new(bearer);
                let mut sessions = HashMap::with_capacity(target_ports.len());
                for (lane_idx, &addr) in target_ports.iter().enumerate() {
                    let slot = mux_root.slot();
                    let mut session =
                        Session::client(slot, Budget::new((qd * 4).max(64), 65536), addr);
                    if lanes > 1 && !port_per_lane {
                        session.set_target_lane(lane_idx % lanes);
                    }
                    session.set_limits(limits.clone());
                    session.set_clock_us(shinkansen::reactor::now_us);
                    session.set_path_mtu(resolve_session_mtu(addr, local_mtu, mtu_override));
                    session.set_auth_token(auth_token.clone());
                    sessions.insert(addr, session);
                }
                drop(mux_root);
                let num_lanes = target_ports.len();
                client_worker::<MuxBearer<BatchIoUring>>(
                    target_ports,
                    num_lanes,
                    owned,
                    size,
                    inflight,
                    put_only,
                    get_only,
                    verify,
                    chunk_timeout_ms,
                    sessions,
                )
            }));
        }
        t0
    } else {
        let mut per_worker: Vec<HashMap<SocketAddr, Session<BatchIoUring>>> = Vec::new();
        let mut lane_mtus: std::collections::BTreeMap<SocketAddr, u32> = Default::default();
        for w in 0..args.clients as usize {
            let mut map = HashMap::new();
            let addr = ports[w % ports.len()];
            let (bearer, local_mtu) = BatchIoUring::bind_for_path(
                bind_addr,
                limits.rx_buffers,
                limits.tx_slots,
                worker_window_bytes,
            )
            .unwrap_or_else(|e| {
                eprintln!("snode-bench: client bearer bind: {e}");
                std::process::exit(1);
            });
            let mut session =
                Session::client(bearer, Budget::new((args.qd * 4).max(64), 65536), addr);
            if args.lanes > 1 && !args.port_per_lane {
                session.set_target_lane(w % args.lanes);
            }
            session.set_limits(limits.clone());
            session.set_clock_us(shinkansen::reactor::now_us);
            session.set_path_mtu(
                *lane_mtus
                    .entry(addr)
                    .or_insert_with(|| resolve_session_mtu(addr, local_mtu, args.mtu)),
            );
            session.set_auth_token(args.auth_token.clone());
            map.insert(addr, session);
            per_worker.push(map);
        }
        let t0 = Instant::now();
        for (w, mut sessions) in per_worker.into_iter().enumerate() {
            let owned = owned_chunks_for_worker(&args, w);
            let lane_idx = w % ports.len();
            let addr = ports[lane_idx];
            if args.stackless {
                let Some(session) = sessions.remove(&addr) else {
                    eprintln!("snode-bench: missing own-lane session for {addr}");
                    std::process::exit(1);
                };
                handles.push(std::thread::spawn(move || {
                    stackless_client_worker(
                        session,
                        owned,
                        args.size as usize,
                        args.inflight,
                        args.put_only,
                        args.verify,
                        args.chunk_timeout_ms,
                    )
                }));
            } else if args.fiber {
                let Some(session) = sessions.remove(&addr) else {
                    eprintln!("snode-bench: missing own-lane session for {addr}");
                    std::process::exit(1);
                };
                handles.push(std::thread::spawn(move || {
                    fiber_client_worker(session, owned, args.size as usize, args.inflight, lane_idx)
                }));
            } else {
                let ports_for_worker = vec![addr];
                handles.push(std::thread::spawn(move || {
                    client_worker::<BatchIoUring>(
                        ports_for_worker,
                        1,
                        owned,
                        args.size as usize,
                        args.inflight,
                        args.put_only,
                        args.get_only,
                        args.verify,
                        args.chunk_timeout_ms,
                        sessions,
                    )
                }));
            }
        }
        t0
    };

    let mut total = WorkerResult::default();
    for h in handles {
        match h.join() {
            Ok(w) => {
                total.successes += w.successes;
                total.failures += w.failures;
                total.refusals += w.refusals;
                total.latencies.extend(w.latencies);
                total.put_ms.extend(w.put_ms);
                total.get_ms.extend(w.get_ms);
                total.failures_detail.extend(w.failures_detail);
            }
            Err(_) => {
                total.failures += 1;
                total.failures_detail.push("worker thread panicked".to_string());
            }
        }
    }

    let wall_s = wall_start.elapsed().as_secs_f64().max(1e-9);
    let total_ops = total.successes as f64 / wall_s;
    let payload_gbs = total_ops * args.size as f64 / 1e9;
    println!(
        "result {}",
        result_json(&args, &total, wall_s, total_ops, payload_gbs, ports.len())
    );

    if !total.failures_detail.is_empty() {
        eprintln!("failures:");
        for f in &total.failures_detail {
            eprintln!("  {f}");
        }
    }
    if total.failures > 0 {
        std::process::exit(4);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(flags: &[&str]) -> Vec<String> {
        let mut v = vec!["snode-bench".to_string()];
        v.extend(flags.iter().map(|s| s.to_string()));
        v
    }

    #[test]
    fn expand_lane_ports_expands_single_base_port() {
        let base: Vec<SocketAddr> = vec!["10.77.0.1:9400".parse().unwrap()];
        assert_eq!(expand_lane_ports(base.clone(), 4, false), base);
        let expanded = expand_lane_ports(base.clone(), 4, true);
        assert_eq!(
            expanded,
            vec![
                "10.77.0.1:9400".parse().unwrap(),
                "10.77.0.1:9401".parse().unwrap(),
                "10.77.0.1:9402".parse().unwrap(),
                "10.77.0.1:9403".parse().unwrap(),
            ]
        );
        let explicit = vec![
            "10.77.0.1:9500".parse().unwrap(),
            "10.77.0.1:9501".parse().unwrap(),
        ];
        assert_eq!(expand_lane_ports(explicit.clone(), 4, true), explicit);
    }

    #[test]
    fn parse_servers_keeps_order() {
        let got = parse_servers("127.0.0.1:21248,10.77.0.1:21249").unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0], "127.0.0.1:21248".parse::<SocketAddr>().unwrap());
        assert_eq!(got[1], "10.77.0.1:21249".parse::<SocketAddr>().unwrap());
    }

    #[test]
    fn parse_servers_rejects_bad_addresses() {
        assert!(parse_servers("nonsense").is_err());
        assert!(parse_servers("127.0.0.1:21248,").is_err());
        assert!(parse_servers("").is_err());
        assert!(parse_servers("10.77.0.1:99999").is_err());
    }

    #[test]
    fn clients_default_is_server_count() {
        let args =
            parse_args(&argv(&["--server", "10.0.0.1:1,10.0.0.2:2,10.0.0.3:3"])).unwrap();
        assert_eq!(args.clients, 3);
        let args = parse_args(&argv(&["--server", "10.0.0.1:1", "--clients", "2"])).unwrap();
        assert_eq!(args.clients, 2);
    }

    #[test]
    fn round3_rounds_to_three_decimals() {
        assert_eq!(round3(1000.0), 1000.0);
        assert_eq!(round3(10.0), 10.0);
        assert_eq!(round3(0.0), 0.0);
        assert_eq!(round3(120000.0), 120000.0);
        assert_eq!(round3(1.2345), 1.235);
        assert_eq!(round3(1.2300), 1.23);
        assert_eq!(round3(1.2000), 1.2);
        assert_eq!(round3(0.50), 0.5);
    }

    #[test]
    fn result_line_counts_failures_and_refusals() {
        let args = parse_args(&argv(&["--server", "127.0.0.1:1", "--put-only"])).unwrap();
        let total = WorkerResult {
            successes: 90,
            failures: 10,
            refusals: 7,
            latencies: vec![(0, 1.5), (1, 3.0)],
            put_ms: vec![0.0004],
            ..Default::default()
        };
        let line = result_json(&args, &total, 2.0, 45.0, 0.00009216, 3);
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["mode"], "write");
        assert_eq!(v["read_ops_per_sec"], 0.0);
        assert_eq!(v["write_ops_per_sec"], 45.0);
        assert_eq!(v["read_gb_per_sec"], 0.0);
        assert_eq!(v["failed"], 10);
        assert_eq!(v["refusals"], 7);
        assert_eq!(v["put_only"], true);
        assert_eq!(v["get_only"], false);
        assert_eq!(v["servers"], 3);
        assert_eq!(
            v["put_ms"],
            serde_json::json!({"p50": 0.0, "p99": 0.0, "p999": 0.0, "max": 0.0})
        );
        let e2e_max = v["e2e_ms"]["max"].as_f64().unwrap();
        assert!((e2e_max - 3.0).abs() < 0.01, "unexpected e2e max: {e2e_max}");
        assert!(v["e2e_ms"]["p50"].as_f64().unwrap() >= 1.5);
    }

    #[test]
    fn get_only_is_poll_driver_only() {
        let base = ["--server", "127.0.0.1:21248", "--get-only"];
        assert!(parse_args(&argv(&base)).is_ok());
        for extra in ["--fiber", "--stackless", "--mux", "--put-only"] {
            let mut a: Vec<&str> = base.to_vec();
            a.push(extra);
            assert!(
                parse_args(&argv(&a)).is_err(),
                "--get-only {extra} must be a usage error"
            );
        }
    }

    #[test]
    fn result_line_get_only_is_the_last_key() {
        let args = parse_args(&argv(&[
            "--server",
            "127.0.0.1:21248",
            "--get-only",
            "--clients",
            "1",
            "--chunks",
            "300000",
            "--size",
            "65536",
        ]))
        .unwrap();
        assert!(args.get_only);
        let total = WorkerResult {
            successes: 300000,
            get_ms: vec![0.4],
            ..Default::default()
        };
        let line = result_json(&args, &total, 4.2, 71000.0, 2.208, 1);
        assert!(
            line.ends_with("\"put_only\":false,\"get_only\":true}"),
            "get_only must be the last key: {line}"
        );
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["mode"], "read");
        assert_eq!(v["read_ops_per_sec"], 71000.0);
        assert_eq!(v["write_ops_per_sec"], 0.0);
        assert_eq!(v["write_gb_per_sec"], 0.0);
        assert_eq!(
            v["put_ms"],
            serde_json::json!({"p50": 0.0, "p99": 0.0, "p999": 0.0, "max": 0.0})
        );
        assert_eq!(v["failed"], 0);
    }
}
