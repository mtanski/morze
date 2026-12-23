//! snode-bench: throughput and latency of the snode ops over the
//! production stack -- reactor (io_uring) :: UDP :: shinkansen.
//! Client-only load generator: the snode servers run as separate
//! processes (addresses via --server); clients run Sessions over
//! BatchIoUring, with concurrent clients and pipelined in-flight
//! substreams.
//!
//! usage: snode-bench --server <addr>[,<addr>...] [--chunks <N>]
//!                    [--size <bytes>] [--clients <N>]
//!                    [--inflight <K>] [--help]
//!
//! Each client thread keeps one session per lane it talks to and holds
//! up to `--inflight` chunk operations in flight at any time: a chunk
//! submits its put, and the get is submitted as soon as the put
//! completes, all without waiting for the group. Chunk latency is
//! measured from the put submission to the verified get completion, so
//! it includes queuing behind the other in-flight substreams.

// Premium allocator: the hot paths churn 64KiB blocks across lane
// and client threads; glibc arenas retain/fragment badly there
// (multi-GiB RSS retention observed in bench profiles).
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{CommandFactory, Parser};
use hdrhistogram::Histogram;
use serde::Serialize;

use shinkansen::bearer::{BatchIoUring, Bearer, MuxBearer};
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::Limits;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::reactor::{Executor, PollTask, TaskStatus};
use shinkansen::transport::Budget;

use snode::lane_for;

const AFTER_HELP: &str = "\
The store and its flush policy are the server's business now: the
lanes this bench talks to are real `snode` processes started by
the orchestrator; no lanes are spawned in-process.

Known issue (pre-existing, engine-level, independent of reactor
pacing): with total in-flight (clients x inflight) around 100 or
more, burst drops can stall session windows until retransmit/
expiry recovery (~10 s episodes, a few chunks failing per episode
at 16K-chunk scale; far worse at 65K). Total in-flight <= 64
has been clean in every run. Peak observed: ~165k ops/s at 128
in-flight (clean runs); under the old 1 ms reactor tick the same
configs ran 18-28k ops/s.";

const WALL_DEADLINE: Duration = Duration::from_secs(120);
const REQ_DEADLINE_MS: u64 = 10_000;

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

    /// CLIENT local bind address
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

    /// Poll driver only: all workers share ONE client socket (MuxBearer slots)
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
}

struct Args {
    /// Raw --server value; parsed into SocketAddrs in main because a
    /// malformed address is a STARTUP error (exit 1), not a usage
    /// error (exit 2) like a missing or empty flag value.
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
    /// --mtu override: None = per-lane discovery
    /// (`path_mtu_to(lane)`, falling back to the local bind's
    /// discovered MTU); Some = every session offers this MTU's
    /// frame size.
    mtu: Option<u32>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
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
    // One peer per worker (RecvMulti carries no source address
    // here): worker w talks to server address w % servers.len().
    // When --clients is unset, one client per server address so
    // the default invocation works.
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
    })
}

#[cfg(test)]
fn parse_args(argv: &[String]) -> Result<Args, String> {
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    resolve_cli(cli)
}

fn id_for(i: u32) -> [u8; 16] {
    let target_shard = (i as usize) % 8;
    let mut id = [0x5Au8; 16];
    id[..8].copy_from_slice(&(i as u64).to_le_bytes());
    let mut nonce: u64 = 0;
    loop {
        id[8..16].copy_from_slice(&nonce.to_le_bytes());
        if snode::cluster_caps::chunk_shard(
            u128::from_le_bytes(id),
            snode::cluster_caps::DEFAULT_PG_COUNT,
            8,
        ) == target_shard
        {
            return id;
        }
        nonce += 1;
    }
}

#[derive(Default)]
struct WorkerResult {
    successes: u32,
    failures: u32,
    /// Chunks refused with 0x0ff2 (OVERLOADED): retried by the
    /// poll/stackless drivers, not failures -- reported separately
    /// in the result line.
    refusals: u32,
    /// End-to-end chunk latency (put submit -> verified get ack;
    /// put ack under --put-only), (lane, ms): drives the human
    /// lane/total lines.
    latencies: Vec<(usize, f64)>,
    /// Per-op latencies, successes only, like `latencies`: put =
    /// submit -> put ack, get = get submit -> completion. Empty
    /// get_ms under --put-only reports as zeros in the result line.
    put_ms: Vec<f64>,
    get_ms: Vec<f64>,
    failures_detail: Vec<String>,
}

#[derive(PartialEq)]
enum Phase {
    Put,
    Get,
}

struct Pending {
    chunk: u32,
    lane: usize,
    id: [u8; 16],
    put_rid: u64,
    get_rid: Option<u64>,
    phase: Phase,
    submit: Instant,
    /// Get submit instant (get_ms); set when the get goes out, so
    /// put queuing stays out of the get latency.
    get_submit: Instant,
    /// Accumulated streamed-get bytes (replies above the Reply
    /// threshold arrive as StreamChunk units, not one Completed).
    stream_buf: Vec<u8>,
    /// Put went out streamed (large payload): its ack arrives as
    /// StreamCompleted, not Completed.
    put_streamed: bool,
    /// Streamed-put re-submits so far (deadline recovery).
    put_retries: u32,
}

/// One client thread: its own sessions (one per lane it talks to), its
/// slice of the chunk range, and up to `inflight` chunk operations in
/// flight at any time. The pipeline refills as chunks complete: a put
/// that lands immediately submits its get, and a verified get frees a
/// slot for the next chunk.
#[allow(clippy::too_many_arguments)] // worker config + sessions map
fn client_worker<T: Bearer + 'static>(
    ports: Vec<T::Peer>,
    lanes: u32,
    owned: Vec<u32>,
    size: usize,
    inflight: usize,
    put_only: bool,
    get_only: bool,
    verify: bool,
    chunk_timeout_ms: u64,
    mut sessions: HashMap<T::Peer, Session<T>>,
) -> WorkerResult {
    // One core per thread (lanes spawned first took the first
    // cores): stable measurements, no migration noise.
    let _ = shinkansen::reactor::pin_next_thread();
    let mut result = WorkerResult::default();
    let mut pending: Vec<Pending> = Vec::new();
    let mut next = 0usize;
    // Submits bounced by the flow window (NoCredit), from the refill
    // loop or the put->get handoff: transient by contract, held here
    // and retried on later rounds (a client that counts window
    // backpressure as failure would be measuring its own refusal to
    // retry, not the transport).
    let mut held_back: Vec<HeldBack> = Vec::new();
    // Reused submit body: id prefix rewritten per submit, 0xAB
    // fill built once. Submit copies the payload out
    // synchronously, so the scratch never outlives the call;
    // held-back retries clone from it on the cold path only.
    let mut submit_body = vec![0xABu8; 16 + size];

    let start = Instant::now();

    let mut active: Vec<T::Peer> = Vec::new();
    // Reused events buffer for poll_into (capacity kept across
    // iterations; poll() would allocate a fresh Vec per round).
    let mut events_buf: Vec<Event> = Vec::new();

    // Cached clock: spin iterations outnumber datagrams ~1000:1, and
    // a SystemTime::now() per iteration cost ~20% of profiled CPU.
    // Refresh every 64 rounds; deadlines are second-scale.
    let mut cached_now = now_ms();
    let mut spin_rounds = 0u32;
    let mut idle_rounds: u32 = 0;
    while !(next >= owned.len() && pending.is_empty() && held_back.is_empty()) {
        spin_rounds += 1;
        if spin_rounds >= 64 {
            cached_now = now_ms();
            spin_rounds = 0;
        }
        // Per-chunk latency cap (--chunk-timeout-ms): a chunk
        // uncompleted past the cap fails fast and frees its
        // pipeline slot instead of occupying it to the wall
        // deadline. Its late reply, if any, finds no pending
        // entry and is dropped by the completion handlers.
        if chunk_timeout_ms > 0 {
            let cap = Duration::from_millis(chunk_timeout_ms);
            let mut i = 0;
            while i < pending.len() {
                if pending[i].submit.elapsed() > cap {
                    let p = pending.remove(i);
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): latency cap {}ms exceeded",
                        p.chunk, p.lane, chunk_timeout_ms
                    ));
                } else {
                    i += 1;
                }
            }
        }
        // Idle accounting for the nap below: snapshot the total
        // handled-datagram count before polling; a round that
        // handles nothing (and yields no events) is a pure spin --
        // nap instead of burning the core re-polling empty sockets
        // while replies are outstanding.
        let handled_before: u64 = sessions.values().map(|s| s.handled()).sum();
        let mut submitted_any = false;
        // Poll FIRST: replies that arrived since the last round free
        // outstanding-cap slots (N24) and flow credits. Retrying
        // held-back chunks before polling re-reads stale slot state,
        // takes NoCredit on every attempt, and spins the held vec --
        // measured as the sustained-load degradation. The active set
        // is a reused scratch (cleared + refilled per round): the
        // collect-per-iteration HashSet allocated on the hot loop.
        active.clear();
        active.extend(pending.iter().map(|p| ports[p.lane].clone()));
        // Unestablished sessions poll too: their HELLO only leaves
        // from inside poll, and a session with no pending chunks
        // yet (every submit refused Handshake) would otherwise
        // never be polled and never establish.
        active.extend(
            sessions
                .iter()
                .filter(|(_, s)| !s.established())
                .map(|(p, _)| p.clone()),
        );
        // Held-back lanes poll too: when every submit is refused
        // (NoCredit under a paced byte window) pending is empty
        // and established sessions would otherwise never be
        // polled again -- completions sit in the socket buffer,
        // the window never frees, and the retry loop spins
        // forever without making progress.
        active.extend(held_back.iter().map(|h| ports[h.1].clone()));
        for (lane, peer) in ports.iter().enumerate() {
            if !active.contains(peer) {
                continue;
            }
            let session = sessions.get_mut(peer).expect("lane session pre-created");
            session.poll_into(cached_now, &mut events_buf);
            for ev in events_buf.drain(..) {
                match ev {
                    Event::Completed { request_id, reply } => handle_completed(
                        &mut result,
                        &mut pending,
                        &mut held_back,
                        session,
                        lane,
                        size,
                        put_only,
                        verify,
                        request_id,
                        reply,
                    ),
                    Event::TimedOut { request_id } => {
                        if let Some(pos) = pending.iter().position(|p| {
                            p.lane == lane
                                && match p.phase {
                                    Phase::Put => p.put_rid == request_id,
                                    Phase::Get => p.get_rid == Some(request_id),
                                }
                        }) {
                            let p = pending.remove(pos);
                            if p.phase == Phase::Put && p.put_streamed && p.put_retries < 4 {
                                // Fragmented streamed puts retain no
                                // payload copy (protocol recovery =
                                // caller re-submit; puts are
                                // idempotent by chunk id): requeue
                                // instead of failing. Body is
                                // deterministic (id + 0xAB fill).
                                let mut body = submit_body.clone();
                                body[..16].copy_from_slice(&p.id);
                                held_back.push((p.chunk, p.lane, p.id, body, false, p.put_retries + 1));
                            } else {
                                result.failures += 1;
                                result
                                    .failures_detail
                                    .push(format!("chunk {} (lane {}): timed out", p.chunk, p.lane));
                            }
                        }
                    }
                    Event::StreamChunk { request_id, reply, .. } => {
                        on_stream_chunk(&mut result, &mut pending, &mut held_back, lane, size, request_id, reply);
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        on_stream_completed(&mut result, &mut pending, &mut held_back, session, lane, size, put_only, verify, request_id);
                    }
                    _ => {}
                }
            }
        }

        // Retry held-back chunks next (they are the oldest); the
        // poll above freed their slots, so the retry sees them.
        // Bounded attempts per iteration AND borrowed bodies: at
        // deep holds a full scan with a clone per attempt memcpy's
        // gigabytes per loop turn and starves the poll above
        // (measured: 32K held x 64KiB clones ~200ms/iteration,
        // collapsing every RTT in flight). Failing fast is cheap;
        // cloning before the flow gate is not.
        if pending.len() < inflight && !held_back.is_empty() {
            let mut i = 0;
            let mut attempts = 0;
            while i < held_back.len() && pending.len() < inflight && attempts < 256 {
                attempts += 1;
                let (chunk, lane, id, retry_get, retries) = {
                    let h = &held_back[i];
                    (h.0, h.1, h.2, h.4, h.5)
                };
                let peer = ports[lane].clone();
                let session = sessions.get_mut(&peer).expect("lane session pre-created");
                let payload: &[u8] = if retry_get { &id } else { &held_back[i].3 };
                // Retry-as-get goes through submit_get like the first
                // get submit (streamed above the Reply threshold, see
                // handle_completed).
                let (submitted, streamed) = if retry_get {
                    (submit_get(session, &id, size, now_ms()), false)
                } else {
                    submit_put(session, payload, now_ms())
                };
                match submitted {
                    Ok(rid) => {
                        let now = Instant::now();
                        pending.push(Pending {
                            chunk,
                            lane,
                            id,
                            // put_rid is dead in the Get phase (matching
                            // is phase-driven); kept defined for the
                            // struct, never consulted there.
                            put_rid: rid,
                            get_rid: if retry_get { Some(rid) } else { None },
                            phase: if retry_get { Phase::Get } else { Phase::Put },
                            submit: now,
                            get_submit: now,
                            stream_buf: Vec::new(), put_streamed: streamed, put_retries: retries,
                        });
                        held_back.remove(i);
                        submitted_any = true;
                    }
                    Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                        i += 1; // try the next held chunk
                    }
                    Err(e) => {
                        result.failures += 1;
                        result.failures_detail.push(format!(
                            "chunk {} (lane {}): submit {:?}",
                            chunk, lane, e
                        ));
                        held_back.remove(i);
                    }
                }
            }
        }
        // Refill the pipeline up to the in-flight cap.
        while pending.len() < inflight && next < owned.len() {
            let chunk = owned[next];
            next += 1;
            let id = id_for(chunk);
            let lane = lane_for(&id, lanes) as usize;
            let peer = ports[lane].clone();
            submit_body[..16].copy_from_slice(&id);
            let session = sessions.get_mut(&peer).expect("lane session pre-created");
            // --get-only: the chunk is ONE get of its id against a
            // store a prior put run populated (no put goes out, the
            // 0xAB body stays unsent). Same size rule as every get
            // (see submit_get): above the Reply threshold the reply
            // streams, so a small submit would wedge on grants.
            let (submitted, streamed) = if get_only {
                (submit_get(session, &id, size, now_ms()), false)
            } else {
                submit_put(session, &submit_body, now_ms())
            };
            match submitted {
                Ok(rid) => {
                    submitted_any = true;
                    let now = Instant::now();
                    pending.push(Pending {
                        chunk,
                        lane,
                        id,
                        // put_rid is dead in the Get phase (matching
                        // is phase-driven); kept defined, never read.
                        put_rid: rid,
                        get_rid: if get_only { Some(rid) } else { None },
                        phase: if get_only { Phase::Get } else { Phase::Put },
                        submit: now,
                        get_submit: now,
                        stream_buf: Vec::new(), put_streamed: streamed, put_retries: 0,
                    })
                }
                Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                    // The flow's window is momentarily full (Swift
                    // shrunk, or the burst filled it): transient by
                    // contract -- retried on a later round when acks
                    // return credit. NOT a chunk failure. It ends
                    // the refill: a held-back submit does not count
                    // against the in-flight cap, so continuing would
                    // walk the WHOLE chunk list and clone a payload
                    // per chunk (chunks x (16 + size) bytes of RAM
                    // up front: 84 GB for a 1.2M x 64 KiB run).
                    // Get-only holds back as a retry-as-get (the get
                    // is the whole chunk; no body to carry).
                    if get_only {
                        held_back.push((chunk, lane, id, Vec::new(), true, 0));
                    } else {
                        held_back.push((chunk, lane, id, submit_body.clone(), false, 0));
                    }
                    break;
                }
                // OverBudget is a misconfiguration (never sendable at
                // this size), not backpressure: permanent, so it lands
                // in the failure arm below and is never retried.
                Err(e) => {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): submit {:?}",
                        chunk, lane, e
                    ));
                }
            }
        }

        // Nap when nothing is outstanding, or after 64 consecutive
        // idle rounds with requests in flight (spin first so fast
        // replies are caught without a 50µs sleep penalty).
        let handled = sessions.values().map(|s| s.handled()).sum::<u64>();
        if pending.is_empty() {
            idle_rounds = 0;
            std::thread::sleep(Duration::from_micros(50));
        } else if handled > handled_before || submitted_any {
            idle_rounds = 0;
        } else {
            idle_rounds = idle_rounds.saturating_add(1);
            if idle_rounds < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
        if start.elapsed() >= WALL_DEADLINE {
            if !held_back.is_empty() {
                result.failures += held_back.len() as u32;
                result.failures_detail.push(format!(
                    "wall deadline exceeded with {} held back",
                    held_back.len()
                ));
                held_back.clear();
            }
            result.failures += pending.len() as u32;
            result
                .failures_detail
                .push(format!("wall deadline exceeded with {} pending", pending.len()));
            pending.clear();
            break;
        }
    }
    result
}

/// Fiber-driven worker: one fiber per chunk (put -> await ->
/// streamed get -> await), up to `inflight` fibers alive. The
/// contrast case for the poll-loop worker: identical wire
/// behavior and accounting, straight-line control flow -- the
/// fiber suspends inside `call`/`next_chunk` instead of the
/// worker hand-tracking pending/held-back phases.
fn fiber_client_worker(
    session: Session<BatchIoUring>,
    owned: Vec<u32>,
    size: usize,
    inflight: usize,
    lane_idx: usize,
) -> WorkerResult {
    let _ = shinkansen::reactor::pin_next_thread();
    use shinkansen::reactor::{Fiber, FiberRpcError, FiberTask, SessionBridge};

    // Fibers as executor tasks: the bridge is one task (session
    // poll + demux), each chunk fiber is a FiberTask spawned beside
    // it -- resumed individually per round via its result slot, fed
    // through the bridge's spawn handle. Same citizenship as the
    // stackless driver and closure tasks; no hand-driven loop.
    let bridge = SessionBridge::new(session, |a: std::net::SocketAddr| a);
    let shared = bridge.shared();
    let handle = bridge.spawn_handle();
    let stats = Arc::new(Mutex::new(WorkerResult::default()));
    let mut ex = Executor::new();
    ex.spawn(bridge);
    let mut next = 0usize;
    // Cached clock (see client_worker): refresh every 64 rounds.
    let mut cached_now = now_ms();
    let mut spin_rounds = 0u32;
    let mut idle_rounds: u32 = 0;
    while next < owned.len() || !handle.all_done() {
        let mut submitted_any = false;
        spin_rounds += 1;
        if spin_rounds >= 64 {
            cached_now = now_ms();
            spin_rounds = 0;
        }
        while handle.active() + handle.queued() < inflight && next < owned.len() {
            let chunk = owned[next];
            next += 1;
            submitted_any = true;
            let stats2 = stats.clone();
            handle.request(Fiber::new(move |api| {
                let t0 = Instant::now();
                let id = id_for(chunk);
                let mut body = Vec::with_capacity(16 + size);
                body.extend_from_slice(&id);
                body.resize(16 + size, 0xAB);
                let fail = |st: &Arc<Mutex<WorkerResult>>| {
                    st.lock().unwrap().failures += 1;
                };
                // 0x0ff2 OVERLOADED: a refusal, reported separately
                // from the plain failures in the result line.
                let refused = |st: &Arc<Mutex<WorkerResult>>| {
                    st.lock().unwrap().refusals += 1;
                };
                // Put latency: submit -> put ack (small reply or last
                // stream unit); get latency below starts after it, so
                // put queuing stays out of the get number.
                let put_t0 = Instant::now();
                // Large puts go streamed (datagram cap): the ack
                // arrives as stream units to drain.
                let mut was_refused = false;
                let put_ok = if size >= 32768 {
                    match api.call_stream(0x10, body, REQ_DEADLINE_MS) {
                        Ok(prid) => loop {
                            match api.next_chunk(prid) {
                                Ok(Some(_)) => continue,
                                Ok(None) => break true,
                                Err(FiberRpcError::Stop(s)) => return Err(s),
                                Err(FiberRpcError::Server { code: 0x0FF2, .. }) => {
                                    refused(&stats2);
                                    was_refused = true;
                                    break false;
                                }
                                Err(_) => break false,
                            }
                        },
                        Err(FiberRpcError::Stop(s)) => return Err(s),
                        Err(FiberRpcError::Server { code: 0x0FF2, .. }) => {
                            refused(&stats2);
                            was_refused = true;
                            false
                        }
                        Err(_) => false,
                    }
                } else {
                    match api.call(0x10, body, REQ_DEADLINE_MS) {
                        Ok(r) => {
                            if r.code == 0x0FF2 {
                                refused(&stats2);
                                was_refused = true;
                            }
                            r.status == 0
                        }
                        Err(FiberRpcError::Stop(s)) => return Err(s),
                        Err(_) => false,
                    }
                };
                if !put_ok {
                    if !was_refused {
                        fail(&stats2);
                    }
                    return Ok(());
                }
                let put_ms = put_t0.elapsed().as_secs_f64() * 1000.0;
                let get_t0 = Instant::now();
                let rid = match api.call_stream(0x11, id.to_vec(), REQ_DEADLINE_MS) {
                    Ok(rid) => rid,
                    Err(FiberRpcError::Stop(s)) => return Err(s),
                    Err(FiberRpcError::Server { code: 0x0FF2, .. }) => {
                        refused(&stats2);
                        return Ok(());
                    }
                    Err(_) => {
                        fail(&stats2);
                        return Ok(());
                    }
                };
                let mut got = 0usize;
                let mut bad = false;
                let mut get_refused = false;
                loop {
                    match api.next_chunk(rid) {
                        Ok(Some(bytes)) => {
                            for b in bytes.iter() {
                                if *b != 0xAB {
                                    bad = true;
                                }
                            }
                            got += bytes.len();
                        }
                        Ok(None) => break,
                        Err(FiberRpcError::Stop(s)) => return Err(s),
                        Err(FiberRpcError::Server { code: 0x0FF2, .. }) => {
                            refused(&stats2);
                            get_refused = true;
                            bad = true;
                            break;
                        }
                        Err(_) => {
                            bad = true;
                            break;
                        }
                    }
                }
                let mut st = stats2.lock().unwrap();
                if !bad && got == size {
                    st.successes += 1;
                    st.put_ms.push(put_ms);
                    st.get_ms.push(get_t0.elapsed().as_secs_f64() * 1000.0);
                    st.latencies
                        .push((lane_idx, t0.elapsed().as_secs_f64() * 1000.0));
                } else if !get_refused {
                    st.failures += 1;
                    st.failures_detail
                        .push(format!("chunk {chunk}: got {got} bytes, bad={bad}"));
                }
                Ok(())
            }));
        }
        for fiber in handle.take_queued() {
            ex.spawn(FiberTask::new(fiber, shared.clone()));
        }
        let poll = ex.poll(cached_now);
        if poll.any_ready || submitted_any {
            idle_rounds = 0;
        } else if handle.active() == 0 {
            idle_rounds = 0;
            std::thread::sleep(Duration::from_micros(50));
        } else {
            idle_rounds = idle_rounds.saturating_add(1);
            if idle_rounds < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
        if handle.active() == 0 && next < owned.len() {
            std::thread::yield_now();
        }
    }
    let result = std::mem::take(&mut *stats.lock().unwrap());
    result
}

/// Stackless bench client: one explicit-state `PollTask` owning the
/// session and the pending table, driven one executor round per poll.
/// Mirrors `client_worker`'s bookkeeping (poll session, process
/// completions, retry held-back, refill) in the stackless tier's
/// shape: no stacks, no channels, session poll and refill in the same
/// round. The difference under test vs the hand loop is purely the
/// driver structure; vs fibers, the absence of stack switching.
struct StacklessDriver {
    session: Session<BatchIoUring>,
    owned: Vec<u32>,
    next: usize,
    size: usize,
    inflight: usize,
    put_only: bool,
    verify: bool,
    chunk_timeout_ms: u64,
    /// Reused submit body (see client_worker): id rewritten per
    /// submit, fill built once.
    submit_body: Vec<u8>,
    pending: Vec<Pending>,
    held_back: Vec<HeldBack>,
    events_buf: Vec<Event>,
    result: WorkerResult,
    start: Instant,
    out: Arc<Mutex<WorkerResult>>,
    done: Arc<AtomicBool>,
}

impl PollTask for StacklessDriver {
    fn poll(&mut self, now: u64) -> TaskStatus {
        self.events_buf.clear();
        self.session.poll_into(now, &mut self.events_buf);
        for ev in self.events_buf.drain(..) {
            match ev {
                Event::Completed { request_id, reply } => handle_completed(
                    &mut self.result,
                    &mut self.pending,
                    &mut self.held_back,
                    &mut self.session,
                    0,
                    self.size,
                    self.put_only,
                    self.verify,
                    request_id,
                    reply,
                ),
                Event::TimedOut { request_id } => {
                    if let Some(pos) = self.pending.iter().position(|p| match p.phase {
                        Phase::Put => p.put_rid == request_id,
                        Phase::Get => p.get_rid == Some(request_id),
                    }) {
                        let p = self.pending.remove(pos);
                        if p.phase == Phase::Put && p.put_streamed && p.put_retries < 4 {
                            // Streamed-put deadline recovery (see
                            // client_worker): re-submit idempotently.
                            let mut body = self.submit_body.clone();
                            body[..16].copy_from_slice(&p.id);
                            self.held_back.push((p.chunk, p.lane, p.id, body, false, p.put_retries + 1));
                        } else {
                            self.result.failures += 1;
                            self.result
                                .failures_detail
                                .push(format!("chunk {} (lane {}): timed out", p.chunk, p.lane));
                        }
                    }
                }
                Event::StreamChunk { request_id, reply, .. } => {
                    on_stream_chunk(&mut self.result, &mut self.pending, &mut self.held_back, 0, self.size, request_id, reply);
                }
                Event::StreamCompleted { request_id, .. } => {
                    on_stream_completed(&mut self.result, &mut self.pending, &mut self.held_back, &mut self.session, 0, self.size, self.put_only, self.verify, request_id);
                }
                _ => {}
            }
        }
        if self.start.elapsed() >= WALL_DEADLINE {
            if !self.held_back.is_empty() {
                let held = self.held_back.len();
                self.result.failures += held as u32;
                self.result
                    .failures_detail
                    .push(format!("wall deadline exceeded with {} held back", held));
                self.held_back.clear();
            }
            if !self.pending.is_empty() {
                let pend = self.pending.len();
                self.result.failures += pend as u32;
                self.result
                    .failures_detail
                    .push(format!("wall deadline exceeded with {} pending", pend));
                self.pending.clear();
            }
            self.next = self.owned.len();
        }
        // Retry held-back chunks (oldest first), as in client_worker.
        // Borrowed bodies + bounded attempts (see client_worker):
        // cloning a 64KiB body per failed attempt starves the poll.
        if self.pending.len() < self.inflight && !self.held_back.is_empty() {
            let mut i = 0;
            let mut attempts = 0;
            while i < self.held_back.len()
                && self.pending.len() < self.inflight
                && attempts < 256
            {
                attempts += 1;
                let (chunk, lane, id, retry_get, retries) = {
                    let h = &self.held_back[i];
                    (h.0, h.1, h.2, h.4, h.5)
                };
                let payload: &[u8] = if retry_get { &id } else { &self.held_back[i].3 };
                // Retry-as-get goes through submit_get like the first
                // get submit (streamed above the Reply threshold, see
                // handle_completed).
                let (submitted, streamed) = if retry_get {
                    (submit_get(&mut self.session, &id, self.size, now_ms()), false)
                } else {
                    submit_put(&mut self.session, payload, now_ms())
                };
                match submitted {
                    Ok(rid) => {
                        let now = Instant::now();
                        self.pending.push(Pending {
                            chunk,
                            lane,
                            id,
                            put_rid: rid,
                            get_rid: if retry_get { Some(rid) } else { None },
                            phase: if retry_get { Phase::Get } else { Phase::Put },
                            submit: now,
                            get_submit: now,
                            stream_buf: Vec::new(), put_streamed: streamed, put_retries: retries,
                        });
                        self.held_back.remove(i);
                    }
                    Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                        i += 1;
                    }
                    Err(e) => {
                        self.result.failures += 1;
                        self.result
                            .failures_detail
                            .push(format!("chunk {} (lane {}): submit {:?}", chunk, lane, e));
                        self.held_back.remove(i);
                    }
                }
            }
        }
        // Per-chunk latency cap (see client_worker).
        if self.chunk_timeout_ms > 0 {
            let cap = Duration::from_millis(self.chunk_timeout_ms);
            let mut i = 0;
            while i < self.pending.len() {
                if self.pending[i].submit.elapsed() > cap {
                    let p = self.pending.remove(i);
                    self.result.failures += 1;
                    self.result.failures_detail.push(format!(
                        "chunk {} (lane {}): latency cap {}ms exceeded",
                        p.chunk, p.lane, self.chunk_timeout_ms
                    ));
                } else {
                    i += 1;
                }
            }
        }
        // Refill the pipeline up to the in-flight cap (own lane only).
        while self.pending.len() < self.inflight && self.next < self.owned.len() {
            let chunk = self.owned[self.next];
            self.next += 1;
            let id = id_for(chunk);
            let lane = lane_for(&id, 1) as usize;
            self.submit_body[..16].copy_from_slice(&id);
            let (submitted, streamed) = submit_put(&mut self.session, &self.submit_body, now);
            match submitted {
                Ok(rid) => {
                    let now = Instant::now();
                    self.pending.push(Pending {
                        chunk,
                        lane,
                        id,
                        put_rid: rid,
                        get_rid: None,
                        phase: Phase::Put,
                        submit: now,
                        get_submit: now,
                        stream_buf: Vec::new(), put_streamed: streamed, put_retries: 0,
                    })
                }
                Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                    // Transient by contract (see the poll driver);
                    // ends the refill so the chunk list is not walked
                    // with a payload clone per chunk.
                    self.held_back.push((chunk, lane, id, self.submit_body.clone(), false, 0));
                    break;
                }
                Err(e) => {
                    self.result.failures += 1;
                    self.result
                        .failures_detail
                        .push(format!("chunk {} (lane {}): submit {:?}", chunk, lane, e));
                }
            }
        }
        if self.next >= self.owned.len() && self.pending.is_empty() && self.held_back.is_empty() {
            *self.out.lock().unwrap() = std::mem::take(&mut self.result);
            self.done.store(true, Ordering::Relaxed);
            TaskStatus::Done
        } else {
            TaskStatus::Ready
        }
    }
}

/// Stackless worker thread: drive the driver task on a bare
/// `Executor` (one task, one poll per round) until it reports Done.
fn stackless_client_worker(
    session: Session<BatchIoUring>,
    owned: Vec<u32>,
    size: usize,
    inflight: usize,
    put_only: bool,
    verify: bool,
    chunk_timeout_ms: u64,
) -> WorkerResult {
    let _ = shinkansen::reactor::pin_next_thread();
    let done = Arc::new(AtomicBool::new(false));
    let out = Arc::new(Mutex::new(WorkerResult::default()));
    let driver = StacklessDriver {
        session,
        owned,
        next: 0,
        size,
        inflight,
        put_only,
        verify,
        chunk_timeout_ms,
        submit_body: vec![0xABu8; 16 + size],
        pending: Vec::new(),
        held_back: Vec::new(),
        events_buf: Vec::new(),
        result: WorkerResult::default(),
        start: Instant::now(),
        out: Arc::clone(&out),
        done: Arc::clone(&done),
    };
    let mut ex = Executor::new();
    ex.spawn(driver);
    // Cached clock (see client_worker): refresh every 64 rounds.
    let mut cached_now = now_ms();
    let mut spin_rounds = 0u32;
    let mut idle_rounds: u32 = 0;
    while !done.load(Ordering::Relaxed) {
        spin_rounds += 1;
        if spin_rounds >= 64 {
            cached_now = now_ms();
            spin_rounds = 0;
        }
        let poll = ex.poll(cached_now);
        if poll.any_ready {
            idle_rounds = 0;
        } else {
            idle_rounds = idle_rounds.saturating_add(1);
            if idle_rounds < 64 {
                std::hint::spin_loop();
            } else {
                // All stackless tasks parked on session waits: nap
                // instead of spinning the executor on empty sockets.
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }
    let result = std::mem::take(&mut *out.lock().unwrap());
    result
}

/// Chunk type held back on a NoCredit submit: (chunk, lane, id, body).
/// (chunk, lane, chunk id, request body, retry-as-get). A retry-as-get
/// entry re-submits op 0x11 with the id payload: the PUT already
/// completed (its reply was consumed), so re-putting would replay a
/// stored reply addressed to a dead rid -- swallowed, stranding the
/// entry. The GET, by contrast, is re-run under a fresh rid and reads
/// the stored chunk (sequential-ids.md).
type HeldBack = (u32, usize, [u8; 16], Vec<u8>, bool, u32);

/// Accumulate one streamed-get unit into its pending entry. A
/// terminal error unit finalizes the chunk as failed, mirroring
/// the small-reply Get Err arm in `handle_completed`.
fn on_stream_chunk(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    lane: usize,
    size: usize,
    request_id: u64,
    reply: Reply,
) {
    let Some(pos) = pending.iter().position(|p| {
        p.lane == lane
            && ((p.phase == Phase::Get && p.get_rid == Some(request_id))
                || (p.phase == Phase::Put && p.put_streamed && p.put_rid == request_id))
    }) else {
        return;
    };
    match reply {
        Reply::Chunk { body } | Reply::Ok { body } => {
            if pending[pos].phase == Phase::Get {
                pending[pos].stream_buf.extend_from_slice(&body);
            }
            // Put ack units carry nothing to accumulate.
        }
        Reply::Err { code, .. } | Reply::ChunkErr { code, .. } => {
            let p = pending.remove(pos);
            if code == 0x0FF2 {
                result.refusals += 1;
                // Recorded OVERLOADED refusal: retry fresh (get from
                // the id, put from the reconstructed body).
                if p.phase == Phase::Get {
                    held_back.push((p.chunk, p.lane, p.id, Vec::new(), true, 0));
                } else {
                    let mut body = p.id.to_vec();
                    body.extend(vec![0xAB; size]);
                    held_back.push((p.chunk, p.lane, p.id, body, false, 0));
                }
            } else {
                result.failures += 1;
                result.failures_detail.push(format!(
                    "chunk {} (lane {}): get failed, code 0x{:04x}",
                    p.chunk, p.lane, code
                ));
            }
        }
    }
}

/// Finalize a streamed get at StreamCompleted with the same
/// verification as the small-reply Completed path.
#[allow(clippy::too_many_arguments)] // worker state + lane context, one call site
/// Bench payload verification: body compared with one memcmp
/// against a thread-local pattern buffer (the byte-wise
/// `iter().all` this replaced cost ~17% of profiled bench CPU).
/// Bodies are raw payloads (no status prefix since the
/// CODE_NOT_FOUND change).
fn ab_body_matches(body: &[u8], size: usize) -> bool {
    thread_local! {
        static EXPECT_AB: std::cell::RefCell<Vec<u8>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }
    body.len() == size
        && EXPECT_AB.with(|e| {
            let mut e = e.borrow_mut();
            if e.len() < size {
                e.resize(size, 0xAB);
            }
            body == &e[..size]
        })
}

#[allow(clippy::too_many_arguments)] // bench-internal completion hook
fn on_stream_completed<T: Bearer + 'static>(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    session: &mut Session<T>,
    lane: usize,
    size: usize,
    put_only: bool,
    verify: bool,
    request_id: u64,
) {
    let Some(pos) = pending.iter().position(|p| {
        p.lane == lane
            && ((p.phase == Phase::Get && p.get_rid == Some(request_id))
                || (p.phase == Phase::Put && p.put_streamed && p.put_rid == request_id))
    }) else {
        return;
    };
    if pending[pos].phase == Phase::Put {
        advance_put_to_get(result, pending, held_back, session, pos, size, put_only);
        return;
    }
    let p = pending.remove(pos);
    let body = &p.stream_buf;
    let ok = !verify || ab_body_matches(body, size);
    if ok {
        result.successes += 1;
        result
            .get_ms
            .push(p.get_submit.elapsed().as_secs_f64() * 1000.0);
        result
            .latencies
            .push((p.lane, p.submit.elapsed().as_secs_f64() * 1000.0));
    } else {
        result.failures += 1;
        result.failures_detail.push(format!(
            "chunk {} (lane {}): payload mismatch",
            p.chunk, p.lane
        ));
    }
}

/// Submit a bench put: small when it fits one datagram, streamed
/// (fragmented, reassembled server-side) when it does not.
/// Returns (result, went_streamed). `TooLarge` from submit_small
/// is pre-mint, so the fallback burns no sequence number.
fn submit_put<T: Bearer>(
    session: &mut Session<T>,
    body: &[u8],
    now_ms: u64,
) -> (Result<u64, SubmitError>, bool) {
    match session.submit_small(0x10, 0, 0, body, REQ_DEADLINE_MS, now_ms, true) {
        Err(SubmitError::TooLarge) => (
            session.submit_stream_idempotent(0x10, 0, 0, body, REQ_DEADLINE_MS, now_ms, true),
            true,
        ),
        other => (other, false),
    }
}

/// Submit a bench get by id: streamed when the reply does not fit
/// one datagram -- above the Reply threshold the reply streams, and
/// the session only registers a receiving stream (grants,
/// StreamChunk delivery) for streamed submits -- a small submit
/// wedges waiting for grants that never come. Below it, the small
/// path is the fast one. One choke point for the get-submit size
/// rule: the put->get handoff, the retry-as-get paths and
/// --get-only all go through it.
static RANGE_CHUNKS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

fn submit_get<T: Bearer>(
    session: &mut Session<T>,
    id: &[u8; 16],
    size: usize,
    now_ms: u64,
) -> Result<u64, SubmitError> {
    let rc = RANGE_CHUNKS.load(std::sync::atomic::Ordering::Relaxed);
    let mut range_payload = [0u8; 28];
    let payload: &[u8] = if rc > 0 {
        let idx = u64::from_le_bytes(id[..8].try_into().unwrap());
        let shard = (idx as usize) % 8;
        let per_shard = (rc as usize / 8).max(1);
        let c = (((idx as usize / 8) % per_shard) * 8 + shard) as u32;
        let cid = id_for(c);
        let chunk_bytes = 4u64 * 1024 * 1024;
        let aligned_size = (size as u64).max(4096);
        let slots = (chunk_bytes / aligned_size).max(1);
        let mut h = idx.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        h ^= h >> 30;
        h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        h ^= h >> 27;
        let off = (h % slots) * aligned_size;
        range_payload[0..16].copy_from_slice(&cid);
        range_payload[16..24].copy_from_slice(&off.to_le_bytes());
        range_payload[24..28].copy_from_slice(&(size as u32).to_le_bytes());
        &range_payload
    } else {
        id
    };
    if size >= session.frame_bytes() {
        session.submit_stream_idempotent(0x11, 0, 0, payload, REQ_DEADLINE_MS, now_ms, true)
    } else {
        session.submit_small(0x11, 0, 0, payload, REQ_DEADLINE_MS, now_ms, true)
    }
}

/// Put landed (small Completed reply or streamed StreamCompleted):
/// finalize put-only mode, else submit the get immediately. Above
/// the Reply threshold (reply body size+1 > 32 KiB) the reply
/// streams, and the session only registers a receiving stream
/// (grants, StreamChunk delivery) for streamed submits -- a small
/// submit wedges waiting for grants that never come. Below it,
/// the small path is the fast one.
#[allow(clippy::too_many_arguments)]
fn advance_put_to_get<T: Bearer + 'static>(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    session: &mut Session<T>,
    pos: usize,
    size: usize,
    put_only: bool,
) {
    // Put ack landed here for both the small and the streamed put
    // (single choke point): put_ms = submit -> ack, successes only.
    result
        .put_ms
        .push(pending[pos].submit.elapsed().as_secs_f64() * 1000.0);
    if put_only {
        result.successes += 1;
        result.latencies.push((
            pending[pos].lane,
            pending[pos].submit.elapsed().as_secs_f64() * 1000.0,
        ));
        pending.remove(pos);
        return;
    }
    let id = pending[pos].id;
    let submitted = submit_get(session, &id, size, now_ms());
    match submitted {
        Ok(rid) => {
            pending[pos].get_rid = Some(rid);
            pending[pos].phase = Phase::Get;
            pending[pos].get_submit = Instant::now();
        }
        // The get hit the flow's window: transient by contract.
        // Requeue AS A GET (retry_get = true): the put already
        // completed and the chunk is stored; re-running the put
        // would replay its stored reply under a dead rid and leak
        // the slot. The get, re-run under a fresh rid, reads the
        // stored chunk and completes normally.
        Err(SubmitError::NoCredit | SubmitError::Handshake) => {
            let p = pending.remove(pos);
            let mut body = Vec::with_capacity(16);
            body.extend_from_slice(&p.id);
            held_back.push((p.chunk, p.lane, p.id, body, true, 0));
        }
        // OverBudget is a misconfiguration (never sendable at
        // this size): permanent, counted as a failure.
        Err(e) => {
            result.failures += 1;
            result.failures_detail.push(format!(
                "chunk {} (lane {}): get submit {:?}",
                pending[pos].chunk, pending[pos].lane, e
            ));
            pending.remove(pos);
        }
    }
}

#[allow(clippy::too_many_arguments)] // worker state + lane context, one call site
fn handle_completed<T: Bearer + 'static>(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    session: &mut Session<T>,
    lane: usize,
    size: usize,
    put_only: bool,
    verify: bool,
    request_id: u64,
    reply: Reply,
) {
    // Phase-driven matching, per lane: rids are only unique within
    // one session, and a retry-as-get entry carries the same rid in
    // both fields -- matching on rid alone strands it (neither the
    // put nor the get branch claims it) and lets one lane's reply
    // complete another lane's chunk.
    let Some(pos) = pending.iter().position(|p| {
        p.lane == lane
            && match p.phase {
                Phase::Put => p.put_rid == request_id,
                Phase::Get => p.get_rid == Some(request_id),
            }
    }) else {
        return;
    };
    if pending[pos].phase == Phase::Put {
        match reply {
            Reply::Ok { .. } => {
                advance_put_to_get(result, pending, held_back, session, pos, size, put_only);
            }
            Reply::Err { code, .. } => {
                // 0x0FF2 OVERLOADED is a recorded refusal (token
                // bucket): retry the put fresh via held_back, like
                // NoCredit -- terminal only for other codes.
                if code == 0x0FF2 {
                    result.refusals += 1;
                    let p = &pending[pos];
                    let mut body = p.id.to_vec();
                    body.extend(vec![0xAB; size]);
                    held_back.push((p.chunk, p.lane, p.id, body, false, 0));
                } else {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): put failed, code 0x{:04x}",
                        pending[pos].chunk, pending[pos].lane, code
                    ));
                }
                pending.remove(pos);
            }
            _ => {
                result.failures += 1;
                result.failures_detail.push(format!(
                    "chunk {} (lane {}): put reply not Ok",
                    pending[pos].chunk, pending[pos].lane
                ));
                pending.remove(pos);
            }
        }
        return;
    }
    if pending[pos].phase == Phase::Get {
        match reply {
            Reply::Ok { body } => {
                let ok = !verify || ab_body_matches(&body[..], size);
                if ok {
                    result.successes += 1;
                    result
                        .get_ms
                        .push(pending[pos].get_submit.elapsed().as_secs_f64() * 1000.0);
                    result.latencies.push((
                        pending[pos].lane,
                        pending[pos].submit.elapsed().as_secs_f64() * 1000.0,
                    ));
                } else {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): payload mismatch",
                        pending[pos].chunk, pending[pos].lane
                    ));
                }
            }
            Reply::Err { code, .. } => {
                if code == 0x0FF2 {
                    result.refusals += 1;
                    // Recorded OVERLOADED refusal: retry the get
                    // fresh via held_back (see the put arm).
                    let p = &pending[pos];
                    held_back.push((p.chunk, p.lane, p.id, Vec::new(), true, 0));
                } else {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): get failed, code 0x{:04x}",
                        pending[pos].chunk, pending[pos].lane, code
                    ));
                }
            }
            _ => {
                result.failures += 1;
                result.failures_detail.push(format!(
                    "chunk {} (lane {}): get reply not Ok",
                    pending[pos].chunk, pending[pos].lane
                ));
            }
        }
        pending.remove(pos);
    }
}

/// Round a float to at most 3 decimal places for JSON output.
fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

/// Build an HDR histogram (3 significant digits, recording integer
/// microseconds) from millisecond samples.
fn hist_from_ms(samples: &[f64]) -> Histogram<u64> {
    let mut hist = Histogram::<u64>::new(3).expect("valid histogram bounds");
    for &ms in samples {
        let us = (ms * 1000.0).round().max(0.0) as u64;
        let _ = hist.record(us);
    }
    hist
}

#[derive(Serialize)]
struct LatencyMs {
    p50: f64,
    p99: f64,
    p999: f64,
    max: f64,
}

impl LatencyMs {
    fn from_hist(hist: &Histogram<u64>) -> Self {
        if hist.is_empty() {
            return Self {
                p50: 0.0,
                p99: 0.0,
                p999: 0.0,
                max: 0.0,
            };
        }
        Self {
            p50: round3(hist.value_at_quantile(0.5) as f64 / 1000.0),
            p99: round3(hist.value_at_quantile(0.99) as f64 / 1000.0),
            p999: round3(hist.value_at_quantile(0.999) as f64 / 1000.0),
            max: round3(hist.max() as f64 / 1000.0),
        }
    }
}

/// Parse the --server address list: comma-separated SocketAddrs,
/// one per lane, list order = lane order. A malformed ADDRESS is a
/// startup error (exit 1, handled in main), not a usage error:
/// the flag was given, its value just does not resolve.
fn parse_servers(raw: &str) -> Result<Vec<SocketAddr>, String> {
    raw.split(',')
        .map(|a| {
            a.trim()
                .parse::<SocketAddr>()
                .map_err(|e| format!("bad --server address {a:?}: {e}"))
        })
        .collect()
}

fn expand_lane_ports(ports: Vec<SocketAddr>, lanes: usize, port_per_lane: bool) -> Vec<SocketAddr> {
    if port_per_lane && lanes > 1 && ports.len() == 1 {
        let base = ports[0];
        (0..lanes)
            .map(|i| SocketAddr::new(base.ip(), base.port().saturating_add(i as u16)))
            .collect()
    } else {
        ports
    }
}

fn main() {
    let cli = Cli::parse();
    let args = match resolve_cli(cli) {
        Ok(args) => args,
        Err(msg) => {
            eprintln!("snode-bench: {}", msg);
            eprintln!("{}", Cli::command().render_usage());
            std::process::exit(2);
        }
    };

    // The servers are external processes (the orchestrator starts
    // them and only then this bench): a bad --server address is a
    // startup error, exit 1.
    let ports = match parse_servers(&args.server) {
        Ok(ports) => expand_lane_ports(ports, args.lanes, args.port_per_lane),
        Err(msg) => {
            eprintln!("snode-bench: {}", msg);
            std::process::exit(1);
        }
    };
    // Client-local bind (bearers bind an ephemeral port on it);
    // parsed once here so a bad --bind-ip is a clean startup error
    // instead of a panic inside the bearer setup below.
    let bind_addr: SocketAddr = match format!("{}:0", args.bind_ip).parse() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("snode-bench: bad --bind-ip {}: {}", args.bind_ip, e);
            std::process::exit(1);
        }
    };

    println!(
        "config: servers={} chunks={} size={} bearer=iouring_batch clients={} inflight={} qd={} client={}",
        ports.len(),
        args.chunks,
        args.size,
        args.clients,
        args.inflight,
        args.qd,
        if args.stackless { "stackless" } else if args.fiber { "fiber" } else if args.mux { "poll+mux" } else { "poll" }
    );

    // Pre-create client sessions in the parent thread: binding a
    // bearer is setup, not steady state, so none of it may land inside
    // the measured window.
    let mut handles = Vec::new();
    let mut per_worker: Vec<HashMap<SocketAddr, Session<BatchIoUring>>> = Vec::new();
    let mut per_worker_mux: Vec<HashMap<SocketAddr, Session<MuxBearer<BatchIoUring>>>> = Vec::new();
    // --mux: ONE client socket for all workers; each worker gets
    // a mux slot (its own HELLO-assigned sub-session) to its lane.
    // Session limits (hoisted above bearer setup so sizing uses
    // them). The outstanding cap is the --qd hard max: clients
    // start at the 32 allowance and burst toward the ceiling
    // while the window pool is idle; the ceiling must sit ABOVE
    // every inflight the bench runs or NoCredit held-back churn
    // livelocks (clients pinned, lanes starved).
    let limits = Limits {
        max_outstanding_smalls: args.qd,
        ..Limits::default()
    };
    // The client ring covers the reply window (R16): the bytes this
    // side may hold unacknowledged as zero-copy ring views. With
    // --mux ONE bearer serves every worker, so its window is every
    // worker's; otherwise each worker's bearer carries its own
    // session's `inflight x size` reply bytes at most.
    let mux_window_bytes = (args.clients as usize)
        .saturating_mul(args.inflight)
        .saturating_mul(args.size as usize);
    let worker_window_bytes = args.inflight.saturating_mul(args.size as usize);
    // R1 step 4g: bind for the PATH -- the local bind discovers its
    // own MTU (loopback 65536, the holding interface's MTU), which
    // sizes the receive ring to hold a whole 1 MiB unit at the
    // negotiated frame and turns PMTUDISC on. The SESSION offers the
    // MTU of the lane it talks to (a worker's session targets one
    // lane): `path_mtu_to(lane)` -- a temporary connected socket's
    // route MTU -- falling back to the local bind's discovery when
    // the route cannot be queried; `--mtu` wins over both (decision
    // D1: on a storage fabric the MTU is configured, not guessed).
    // set_path_mtu is called BEFORE the session's first poll, so the
    // HELLO carries the derived frame size.
    let session_mtu = |addr: SocketAddr, local_mtu: u32| -> u32 {
        match args.mtu {
            Some(m) => m,
            None => shinkansen::bearer::path_mtu_to(addr).unwrap_or(local_mtu),
        }
    };
    let mut lane_mtus: std::collections::BTreeMap<SocketAddr, u32> = Default::default();
    let mux_root: Option<MuxBearer<BatchIoUring>> = if args.mux {
        let (bearer, local_mtu) = BatchIoUring::bind_for_path(
            bind_addr,
            limits.rx_buffers,
            limits.tx_slots,
            mux_window_bytes,
        )
        .unwrap_or_else(|e| {
            eprintln!("snode-bench: mux client bearer bind: {}", e);
            std::process::exit(1);
        });
        let mtus: Vec<u32> = ports
            .iter()
            .map(|p| *lane_mtus.entry(*p).or_insert_with(|| session_mtu(*p, local_mtu)))
            .collect();
        eprintln!(
            "snode-bench: mux path mtu {} (bind {})",
            mtus
                .iter()
                .min()
                .copied()
                .unwrap_or(local_mtu),
            bind_addr.ip(),
        );
        Some(MuxBearer::new(bearer))
    } else {
        None
    };
    RANGE_CHUNKS.store(args.range_read, std::sync::atomic::Ordering::Relaxed);
    for _w in 0..args.clients {
        let mut map = HashMap::new();
        if let Some(root) = &mux_root {
            let addr = ports[_w as usize % ports.len()];
            let mut session = Session::client(
                root.slot(),
                Budget::new((args.qd * 4).max(64), 65536),
                addr,
            );
            session.set_limits(limits.clone());
            session.set_clock_us(shinkansen::reactor::now_us);
            // The slot's offer follows ITS lane (this session talks
            // to exactly one); every lane's MTU was resolved above,
            // right after the mux bind.
            session.set_path_mtu(lane_mtus[&addr]);
            let mut mmap = HashMap::new();
            mmap.insert(addr, session);
            per_worker_mux.push(mmap);
            continue;
        }
        // One session per worker, to its own lane (the spawn code
        // below routes worker w to server w % ports.len()): binding
        // a bearer per (worker, lane) pair would allocate rings the
        // worker never polls.
        let addr = ports[_w as usize % ports.len()];
        let (bearer, local_mtu) = BatchIoUring::bind_for_path(
            bind_addr,
            limits.rx_buffers,
            limits.tx_slots,
            worker_window_bytes,
        )
        .unwrap_or_else(|e| {
            eprintln!("snode-bench: client bearer bind: {}", e);
            std::process::exit(1);
        });
        let mut session =
            Session::client(bearer, Budget::new((args.qd * 4).max(64), 65536), addr);
        if args.lanes > 1 && !args.port_per_lane {
            session.set_target_lane(_w as usize % args.lanes);
        }
        session.set_limits(limits.clone());
        session.set_clock_us(shinkansen::reactor::now_us);
        // This session's one peer is `addr`: its offer is cut from
        // that lane's path MTU (override > route discovery > the
        // local bind's discovery), set BEFORE the handshake.
        session.set_path_mtu(*lane_mtus.entry(addr).or_insert_with(|| session_mtu(addr, local_mtu)));
        map.insert(addr, session);
        per_worker.push(map);
    }
    let wall_start = Instant::now();
    if args.mux {
        // One socket, one slot (sub-session) per worker; the poll
        // worker is bearer-generic, only the session type differs.
        for (w, sessions) in per_worker_mux.into_iter().enumerate() {
            let owned: Vec<u32> =
                (0..args.chunks).filter(|i| i % args.clients == w as u32).collect();
            let ports_for_worker = vec![ports[w % ports.len()]];
            handles.push(std::thread::spawn(move || {
                client_worker::<MuxBearer<BatchIoUring>>(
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
    } else {
    for (w, mut sessions) in per_worker.into_iter().enumerate() {
        let shard_count = args.shards;
        let lanes = args.lanes;
        let workers_per_lane = (args.clients as usize).div_ceil(lanes);
        let owned: Vec<u32> = if lanes > 1 {
            let my_lane = w % lanes;
            let my_slot = w / lanes;
            (0..args.chunks)
                .filter(|&i| {
                    let cid = u128::from_le_bytes(id_for(i));
                    snode::cluster_caps::chunk_shard(
                        cid,
                        snode::cluster_caps::DEFAULT_PG_COUNT,
                        shard_count,
                    ) % lanes
                        == my_lane
                        && ((i as usize) / lanes) % workers_per_lane == my_slot
                })
                .collect()
        } else {
            (0..args.chunks).filter(|i| i % args.clients == w as u32).collect()
        };
        // This worker talks only to server address w % ports.len()
        // (demux receive: any number of clients may share a lane).
        // The chunk ids still go through the server-side lane_for
        // hash on arrival, but the worker passes `lanes = 1` to
        // lane_for, every id hashes to lane 0 of ITS ports vec,
        // which holds exactly that one address. The target server
        // receives everything (its own lane_for is irrelevant:
        // requests arrive ON it, so they are served by it).
        let ports_for_worker = vec![ports[w % ports.len()]];
        if args.stackless {
            let session = sessions
                .remove(&ports[w % ports.len()])
                .expect("own-lane session pre-created");
            handles.push(std::thread::spawn(move || {
                stackless_client_worker(session, owned, args.size as usize, args.inflight, args.put_only, args.verify, args.chunk_timeout_ms)
            }));
        } else if args.fiber {
            let lane_idx = w % ports.len();
            let session = sessions
                .remove(&ports[lane_idx])
                .expect("own-lane session pre-created");
            handles.push(std::thread::spawn(move || {
                fiber_client_worker(session, owned, args.size as usize, args.inflight, lane_idx)
            }));
        } else {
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

    }
    let mut total = WorkerResult::default();
    for h in handles {
        match h.join() {
            Ok(r) => {
                total.successes += r.successes;
                total.failures += r.failures;
                total.refusals += r.refusals;
                // Warmup trim: per-worker latencies are in
                // completion order, so the first samples carry
                // handshake/session-establishment and cold-cache
                // costs that are not steady-state latency. Drop
                // the first 16 (or the first quarter on short
                // runs, so tiny-smoke runs keep samples). The
                // per-op put/get samples share the same trim.
                let warmup = (r.latencies.len() / 4).min(16);
                total
                    .latencies
                    .extend(r.latencies.iter().skip(warmup).copied());
                total.put_ms.extend(r.put_ms.iter().skip(warmup).copied());
                total.get_ms.extend(r.get_ms.iter().skip(warmup).copied());
                total.failures_detail.extend(r.failures_detail);
            }
            Err(e) => {
                eprintln!("snode-bench: client worker panicked: {:?}", e);
                std::process::exit(1);
            }
        }
    }

    let wall_s = wall_start.elapsed().as_secs_f64();

    println!("lane  chunks  p50(ms)  p99(ms)  p99.9(ms)  max(ms)");
    let mut total_hist = Histogram::<u64>::new(3).expect("valid histogram bounds");
    for lane in 0..ports.len() {
        let mut hist = Histogram::<u64>::new(3).expect("valid histogram bounds");
        for &(_, ms) in total.latencies.iter().filter(|&&(l2, _)| l2 == lane) {
            let us = (ms * 1000.0).round().max(0.0) as u64;
            let _ = hist.record(us);
        }
        total_hist.add(&hist).expect("merge lane histogram");
        if hist.is_empty() {
            println!("{}      0         -        -        -         -", lane);
        } else {
            let l = LatencyMs::from_hist(&hist);
            println!(
                "{}      {:6}   {:.2}      {:.2}      {:.2}      {:.2}",
                lane, hist.len(), l.p50, l.p99, l.p999, l.max
            );
        }
    }
    let chunk_ops = total.successes as f64 / wall_s;
    let mode = if args.get_only {
        "read"
    } else if args.put_only {
        "write"
    } else {
        "rw"
    };
    let read_ops = if args.put_only { 0.0 } else { chunk_ops };
    let write_ops = if args.get_only { 0.0 } else { chunk_ops };
    let read_gbs = read_ops * args.size as f64 / 1e9;
    let write_gbs = write_ops * args.size as f64 / 1e9;
    let total_ops = chunk_ops;
    // Payload bandwidth: each chunk moves `size` bytes per op
    // (put + get, or ONE direction under --put-only/--get-only) --
    // the size-invariant metric for cross-shape comparison
    // alongside explicit read/write ops/s.
    let payload_gbs = read_gbs + write_gbs;
    let throughput_str = match mode {
        "read" => format!("read {:.1} ops/s | {:.2} GB/s", read_ops, read_gbs),
        "write" => format!("write {:.1} ops/s | {:.2} GB/s", write_ops, write_gbs),
        _ => format!(
            "rw read={:.1} write={:.1} ops/s ({:.1} chunks/s) | read={:.2} write={:.2} total={:.2} GB/s",
            read_ops, write_ops, chunk_ops, read_gbs, write_gbs, payload_gbs
        ),
    };
    if total_hist.is_empty() {
        println!(
            "total   {}   -         -        -        -        - | {}",
            total.successes, throughput_str
        );
    } else {
        let l = LatencyMs::from_hist(&total_hist);
        println!(
            "total   {:6}   {:.2}      {:.2}      {} p99.9={:.2} max={:.2}",
            total.successes, l.p50, l.p99, throughput_str, l.p999, l.max
        );
    }
    println!(
        "wall: {:.1} ms ({} chunks, {} succeeded, {} failed)",
        wall_s * 1000.0,
        args.chunks,
        total.successes,
        total.failures
    );

    // Machine-readable tail for the orchestrator: ONE line, JSON.
    println!(
        "result {}",
        result_json(
            &args,
            &total,
            wall_s,
            total_ops,
            payload_gbs,
            ports.len(),
        )
    );

    if !total.failures_detail.is_empty() {
        eprintln!("failures:");
        for f in &total.failures_detail {
            eprintln!("  {}", f);
        }
    }
    // Exit codes: 0 every chunk succeeded, 4 any chunk failed
    // (usage = 2 and startup = 1 exit earlier). The servers are
    // external processes now: nothing to stop or join here.
    if total.failures > 0 {
        std::process::exit(4);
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
    wall_ms: f64,
    servers: usize,
    clients: u32,
    inflight: usize,
    size: u32,
    put_only: bool,
    get_only: bool,
}

/// The final `result <json>` line: single-line object with the run
/// summary (chunk counts incl. 0x0ff2 refusals, explicit read/write
/// throughput, per-op put/get latencies, run shape echo). Latencies in ms.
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
        wall_ms: round3(wall_s * 1000.0),
        servers,
        clients: args.clients,
        inflight: args.inflight,
        size: args.size,
        put_only: args.put_only,
        get_only: args.get_only,
    };
    serde_json::to_string(&line).expect("serialize result line")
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
        // Multiple explicit server addresses are left untouched.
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
    fn removed_flags_are_usage_errors() {
        for flag in ["--lanes", "--backend", "--disk-flush", "--pipelined", "--sync"] {
            assert!(
                parse_args(&argv(&["--server", "127.0.0.1:1", flag])).is_err(),
                "{flag} must be rejected"
            );
        }
    }

    #[test]
    fn missing_server_is_a_usage_error() {
        assert!(parse_args(&argv(&[])).is_err());
        assert!(parse_args(&argv(&["--server", ""])).is_err());
        assert!(parse_args(&argv(&["--server", "127.0.0.1:1,"])).is_err());
    }

    #[test]
    fn bad_address_is_startup_not_usage() {
        // parse_args takes the raw value; main maps a parse_servers
        // failure to exit 1, keeping flag-shape errors at exit 2.
        let args = parse_args(&argv(&["--server", "nonsense"])).unwrap();
        assert!(parse_servers(&args.server).is_err());
    }

    #[test]
    fn result_line_matches_contract() {
        let args = parse_args(&argv(&[
            "--server",
            "127.0.0.1:21290",
            "--clients",
            "1",
            "--chunks",
            "2000",
            "--size",
            "4096",
            "--inflight",
            "16",
        ]))
        .unwrap();
        let total = WorkerResult {
            successes: 2000,
            put_ms: vec![1.0, 2.0, 3.0],
            ..Default::default()
        };
        // get_ms empty: the --put-only shape (and any run without
        // get samples) must report zeros, ints unquoted, floats
        // rounded to at most 3 decimals.
        let line = result_json(&args, &total, 1.2345, 1620.0, 0.013271_04, 1);
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["chunks"], 2000);
        assert_eq!(v["succeeded"], 2000);
        assert_eq!(v["failed"], 0);
        assert_eq!(v["refusals"], 0);
        assert_eq!(v["mode"], "rw");
        assert_eq!(v["ops_per_sec"], 1620.0);
        assert_eq!(v["gb_per_sec"], 0.013);
        assert_eq!(v["read_ops_per_sec"], 1620.0);
        assert_eq!(v["write_ops_per_sec"], 1620.0);
        assert_eq!(v["read_gb_per_sec"], round3(1620.0 * 4096.0 / 1e9));
        assert_eq!(v["write_gb_per_sec"], round3(1620.0 * 4096.0 / 1e9));
        // HDR histogram (3 sig figs) buckets within ~0.1% of the recorded value.
        assert!((v["put_ms"]["p50"].as_f64().unwrap() - 2.0).abs() < 0.005);
        assert!((v["put_ms"]["p99"].as_f64().unwrap() - 3.0).abs() < 0.005);
        assert!((v["put_ms"]["p999"].as_f64().unwrap() - 3.0).abs() < 0.005);
        assert!((v["put_ms"]["max"].as_f64().unwrap() - 3.0).abs() < 0.005);
        assert_eq!(v["get_ms"], serde_json::json!({"p50": 0.0, "p99": 0.0, "p999": 0.0, "max": 0.0}));
        assert_eq!(v["wall_ms"], 1234.5);
        assert_eq!(v["servers"], 1);
        assert_eq!(v["clients"], 1);
        assert_eq!(v["inflight"], 16);
        assert_eq!(v["size"], 4096);
        assert_eq!(v["put_only"], false);
        assert_eq!(v["get_only"], false);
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
        assert_eq!(v["put_ms"], serde_json::json!({"p50": 0.0, "p99": 0.0, "p999": 0.0, "max": 0.0}));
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
        // Get-only shape: no puts went out (put_ms zeros), one get
        // per chunk; get_only is the LAST key of the object and the
        // orchestrator's parser must see it there.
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
        assert_eq!(v["put_ms"], serde_json::json!({"p50": 0.0, "p99": 0.0, "p999": 0.0, "max": 0.0}));
        assert_eq!(v["failed"], 0);
    }
}
