//! snode binary: reactor (io_uring) :: UDP :: shinkansen.
//!
//!   snode [--port <port>] [--bind-ip <ip>]
//!         [--mem | --device <path> | --shared-hdd <paths>]
//!         [--lanes <N>] [--device-mode <direct|passthrough>]
//!         [--device-flush <delayed|fsync|none|durable>] [--durable-commit-ms <ms>]
//!         [--map-epoch <epoch>] --peer <addr> [--qd <N>] [--mtu <n>]
//!         [--no-verify-read-crc] [--help]
//!
//! Serves on BatchIoUring under the reactor. Ring lanes are
//! one-peer (RecvMulti carries no source address on this kernel),
//! so --peer names the single client this lane answers.
//!
//! Process shape: one lane per process. Stdout carries exactly two
//! machine-readable lines -- the ready line at startup and the
//! stats line at shutdown; every human diagnostic goes to stderr.
//! SIGINT/SIGTERM shut the lane down gracefully (stop, join,
//! flush + sync) and exit 0. `--trace` records operation
//! diagnostics in the lane event ring (see `reactor/src/trace.rs`):
//! SIGUSR1 dumps it to stderr on demand.

// Premium allocator (see snode-bench): lane threads churn large
// blocks; glibc arenas retain/fragment badly under that pattern.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::env;
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use clap::{ArgAction, CommandFactory, Parser, ValueEnum};
use diskio::device::IoCounters;
use diskio::{FlushPolicy, IoMode};
use morze_logging::{
    LaneLogger, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE,
};
use morze_metrics::{MetricsRegistry, MetricsServer, MetricsServerConfig};
use serde::Serialize;
use shinkansen::bearer::{
    raise_memlock, AfXdpBearer, BatchIoUring, Bearer, Capabilities, OwnedRecv, RecycleQueue,
    UmemConfig,
};
use shinkansen::reactor::trace::{Ev, TraceRing};
use snode::{
    BackendConfig, MemFs, NodeConfig, SNODE_COUNTER_DEFS, SNODE_GAUGE_DEFS, SNODE_GAUGE_LANES,
    SNODE_GAUGE_READY, SNODE_GAUGE_UPTIME_S,
};

const AFTER_HELP: &str = "\
--trace environment:
  SNODE_TRACE_POW2     ring capacity 2^N records (default 16 = 65,536 records = 2 MiB; valid 8..=24)
  SNODE_TRACE_RID      zoom: record only this chunk id -- its first 8 bytes as 16 hex chars, in id byte order
  SNODE_TRACE_DUMP     file for the graceful-shutdown dump (default: stderr)

other environment:
  SNODE_VERIFY_READ_CRC
                       1/true/on or 0/false/off (default on): the read-path payload CRC gate,
                       same as --verify-read-crc/--no-verify-read-crc; a flag on the command
                       line wins over it";

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum BearerKind {
    Udp,
    #[value(name = "afxdp")]
    AfXdp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum DeviceModeArg {
    Direct,
    Passthrough,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum DeviceFlushArg {
    Delayed,
    Fsync,
    None,
    Durable,
}

fn parse_bind_ip(s: &str) -> Result<String, String> {
    s.parse::<std::net::IpAddr>()
        .map(|_| s.to_string())
        .map_err(|_| format!("bad --bind-ip: {s}"))
}

fn parse_qd(s: &str) -> Result<usize, String> {
    let qd: usize = s.parse().map_err(|_| format!("bad --qd: {s}"))?;
    if qd == 0 {
        return Err("--qd must be >= 1".to_string());
    }
    Ok(qd)
}

fn parse_mtu(s: &str) -> Result<u32, String> {
    let m: u32 = s.parse().map_err(|_| format!("bad --mtu: {s}"))?;
    if !(1280..=65536).contains(&m) {
        return Err(format!("--mtu {m} outside the valid range 1280..=65536"));
    }
    Ok(m)
}

#[derive(Debug, Parser)]
#[command(
    name = "snode",
    about = "reactor (io_uring) :: UDP :: shinkansen storage node",
    after_help = AFTER_HELP,
)]
struct Cli {
    /// UDP port to bind (default 0: ephemeral)
    #[arg(long, default_value_t = 0)]
    port: u16,

    /// Local bind address
    #[arg(long, default_value = "127.0.0.1", value_parser = parse_bind_ip)]
    bind_ip: String,

    /// Packet bearer: udp (BatchIoUring, default) or afxdp (AF_XDP)
    #[arg(long, value_enum, default_value_t = BearerKind::Udp)]
    bearer: BearerKind,

    /// In-memory backend, no persistence (mutually exclusive with --device/--shared-hdd)
    #[arg(long)]
    mem: bool,

    /// Sharded fixed-unit extent store image or block device (multi-lane MZEX)
    #[arg(long = "device")]
    extent_device: Option<PathBuf>,

    /// Number of lanes per drive for --device (power of 2 dividing M)
    #[arg(long, default_value_t = 1)]
    lanes: usize,

    /// Per-lane UDP/AF_XDP RX buffer ring size (default 2048)
    #[arg(long, default_value_t = 2048)]
    rx_buffers: usize,

    /// Per-lane packed-write staging buffer size in KiB (default 2048 = 2 MiB)
    #[arg(long, default_value_t = 2048)]
    staging_buf_kb: usize,

    /// Installed ClusterMap epoch for --device / --shared-hdd write fencing
    #[arg(long, default_value_t = 0)]
    map_epoch: u64,

    /// Comma-separated M=1 HDD extent store paths multiplexed onto 1 shared lane
    #[arg(long)]
    shared_hdd: Option<String>,

    /// Device IO mode: direct (io_uring O_DIRECT, default) or passthrough (reserved)
    #[arg(long, value_enum, default_value_t = DeviceModeArg::Direct)]
    device_mode: DeviceModeArg,

    /// Sync policy for device writes
    #[arg(long, value_enum, default_value_t = DeviceFlushArg::Delayed)]
    device_flush: DeviceFlushArg,

    /// Group-commit timer in ms for --device-flush durable
    #[arg(long, default_value_t = 2)]
    durable_commit_ms: u64,

    /// Maximum sync window in ms for --device-flush delayed
    #[arg(long, default_value_t = 50)]
    delayed_sync_ms: u64,

    /// Record op diagnostics in the in-memory lane event ring (default off)
    #[arg(long)]
    trace: bool,

    /// Verify each record's payload CRC when READ (default on)
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "no_verify_read_crc")]
    verify_read_crc: bool,

    /// Skip the read-path payload CRC (header/id checks and WRITE checksum remain)
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "verify_read_crc")]
    no_verify_read_crc: bool,

    /// Expected client (optional; demux learns peers from datagrams)
    #[arg(long)]
    peer: Option<SocketAddr>,

    /// Outstanding hard ceiling (server advertises dynamic-threshold caps, 32 allowance bursting to qd)
    #[arg(long, default_value_t = 1024, value_parser = parse_qd)]
    qd: usize,

    /// Path MTU override (1280..=65536)
    #[arg(long, value_parser = parse_mtu)]
    mtu: Option<u32>,

    /// Optional cnode anchor JSON path to enable off-lane registration & epoch sync
    #[arg(long)]
    cnode_anchor: Option<PathBuf>,

    /// Node ID advertised to cnode when --cnode-anchor is set
    #[arg(long, default_value_t = 1)]
    node_id: u64,

    /// Rack failure-domain label advertised to cnode when --cnode-anchor is set
    #[arg(long, default_value = "rack-0")]
    rack: String,

    /// Optional RDMA device name to enable the lane RDMA data plane (requires --features rdma)
    #[arg(long)]
    rdma_dev: Option<String>,

    /// Optional RDMA GID index for RoCEv2/IB endpoint selection
    #[arg(long)]
    rdma_gid_index: Option<u8>,

    /// Optional HTTP bind address for Prometheus `/metrics`.
    #[arg(long)]
    metrics_bind: Option<SocketAddr>,

    /// Emit per-lane Prometheus series by default on `/metrics`.
    #[arg(long, default_value_t = false)]
    metrics_per_lane: bool,

    /// Structured log level: off, error, warn, info, debug, or trace.
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Optional log file path (defaults to stderr).
    #[arg(long)]
    log_file: Option<PathBuf>,

    /// Optional PEM certificate chain for HTTPS observability endpoint (requires --features http-tls).
    #[cfg(feature = "http-tls")]
    #[arg(long)]
    http_tls_cert: Option<PathBuf>,

    /// Optional PEM private key for HTTPS observability endpoint (requires --features http-tls).
    #[cfg(feature = "http-tls")]
    #[arg(long)]
    http_tls_key: Option<PathBuf>,
}

struct Observability {
    registry: Arc<MetricsRegistry>,
    metrics_server: Option<MetricsServer>,
    lifecycle_log: Option<LaneLogger>,
    lane_loggers: Vec<Option<LaneLogger>>,
    trace_rings: Vec<Arc<TraceRing>>,
    logger: Option<Arc<LoggerSystem>>,
    started: std::time::Instant,
    node_id: u64,
}

impl Observability {
    fn start(
        metrics_bind: Option<SocketAddr>,
        metrics_per_lane: bool,
        log_level: &str,
        log_file: Option<PathBuf>,
        num_lanes: usize,
        node_id: u64,
        trace_enabled: bool,
        #[cfg(feature = "http-tls")] http_tls_cert: Option<PathBuf>,
        #[cfg(feature = "http-tls")] http_tls_key: Option<PathBuf>,
    ) -> Result<Self, String> {
        let lane_count = num_lanes.max(1);
        let parsed_level = LogLevel::parse_level(log_level).ok_or_else(|| {
            format!("invalid --log-level {log_level:?}: expected off|error|warn|info|debug|trace")
        })?;
        let log_output = match log_file {
            Some(path) => LogOutput::File(path),
            None => LogOutput::Stderr,
        };
        // Allocate one logger per worker lane plus one lifecycle logger.
        let (logger_sys, mut all_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: lane_count + 1,
            level: parsed_level,
            output: log_output,
            ..LoggerConfig::default()
        })
        .map_err(|e| format!("failed to start logger: {e}"))?;
        let logger = Arc::new(logger_sys);
        let lifecycle_log = all_loggers.pop().expect("lifecycle logger present");
        let lane_loggers: Vec<Option<LaneLogger>> = all_loggers.into_iter().map(Some).collect();

        // Attach a TraceRing per worker lane whenever --trace OR --metrics-bind is set.
        // When --trace is off, leave level=0 so the hot path pays only one relaxed load
        // while cold-path stall episodes can still call `ring.rec(Ev::Stall, ...)` directly.
        let trace_rings: Vec<Arc<TraceRing>> = if trace_enabled {
            (0..lane_count).map(build_trace_ring).collect()
        } else if metrics_bind.is_some() {
            (0..lane_count)
                .map(|lane_id| Arc::new(TraceRing::new(lane_id as u8, 12)))
                .collect()
        } else {
            Vec::new()
        };

        let registry = Arc::new(MetricsRegistry::new(
            "snode",
            SNODE_COUNTER_DEFS,
            SNODE_GAUGE_DEFS,
            &[],
            lane_count,
        ));
        let metrics_server = if let Some(mbind) = metrics_bind {
            let log_for_dump = Arc::clone(&logger);
            let rings_for_dump = trace_rings.clone();
            let mut mcfg = MetricsServerConfig::new(mbind);
            mcfg.default_per_lane = metrics_per_lane;
            #[cfg(feature = "http-tls")]
            {
                mcfg.tls_cert = http_tls_cert;
                mcfg.tls_key = http_tls_key;
            }
            mcfg.log_control = Some(logger.control());
            mcfg.debug_logs_fn = Some(Arc::new(move |limit: usize, format: LogFormat| {
                log_for_dump.dump_flight_recorder(limit, format)
            }));
            mcfg.debug_trace_fn = Some(Arc::new(move |limit: usize| {
                snode::format_trace_rings(&rings_for_dump, limit)
            }));
            let srv = MetricsServer::start(Arc::clone(&registry), mcfg)
                .map_err(|e| format!("failed to start metrics server on {mbind}: {e}"))?;
            Some(srv)
        } else {
            None
        };

        Ok(Self {
            registry,
            metrics_server,
            lifecycle_log: Some(lifecycle_log),
            lane_loggers,
            trace_rings,
            logger: Some(logger),
            started: std::time::Instant::now(),
            node_id,
        })
    }

    fn lane_writer(&self, lane_id: usize) -> morze_metrics::LaneMetricsWriter {
        self.registry.lane_writer(lane_id)
    }

    fn take_lane_logger(&mut self, lane_id: usize) -> Option<LaneLogger> {
        self.lane_loggers.get_mut(lane_id).and_then(Option::take)
    }

    fn trace_ring(&self, lane_id: usize) -> Option<Arc<TraceRing>> {
        self.trace_rings.get(lane_id).cloned()
    }

    fn mark_ready(&mut self, lanes: usize, msg: &str) {
        self.registry.store_gauge(0, SNODE_GAUGE_READY, 1);
        self.registry
            .store_gauge(0, SNODE_GAUGE_LANES, lanes as u64);
        self.registry
            .store_gauge(0, SNODE_GAUGE_UPTIME_S, self.started.elapsed().as_secs());
        self.registry.set_ready(true);
        if let Some(log) = self.lifecycle_log.as_mut() {
            log.info(
                now_ms().saturating_mul(1000),
                TAG_LIFECYCLE,
                0,
                0,
                self.node_id as i64,
                0,
                msg,
            );
        }
    }

    fn update_uptime(&self) {
        self.registry
            .store_gauge(0, SNODE_GAUGE_UPTIME_S, self.started.elapsed().as_secs());
    }

    fn shutdown(&mut self, msg: &str) {
        self.registry.set_ready(false);
        self.registry.store_gauge(0, SNODE_GAUGE_READY, 0);
        self.registry
            .store_gauge(0, SNODE_GAUGE_UPTIME_S, self.started.elapsed().as_secs());
        if let Some(log) = self.lifecycle_log.as_mut() {
            log.info(
                now_ms().saturating_mul(1000),
                TAG_LIFECYCLE,
                0,
                0,
                self.node_id as i64,
                0,
                msg,
            );
        }
        self.lifecycle_log.take();
        self.lane_loggers.clear();
        if let Some(mut msrv) = self.metrics_server.take() {
            msrv.shutdown();
        }
        if let Some(logger) = self.logger.take() {
            if let Ok(mut sys) = Arc::try_unwrap(logger) {
                sys.shutdown();
            }
        }
    }
}

fn validate_lanes(lanes: usize) -> Result<(), String> {
    if !(1..=255).contains(&lanes) {
        return Err(format!("--lanes must be in 1..=255, got {lanes}"));
    }
    Ok(())
}

fn resolve_cli(cli: Cli) -> Result<(NodeConfig, Option<u32>, BearerKind), String> {
    validate_lanes(cli.lanes)?;
    if cli.mem && (cli.extent_device.is_some() || cli.shared_hdd.is_some()) {
        return Err("--mem cannot be combined with --device/--shared-hdd".to_string());
    }
    let verify_on_read = if cli.verify_read_crc {
        true
    } else if cli.no_verify_read_crc {
        false
    } else {
        match env::var("SNODE_VERIFY_READ_CRC") {
            Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "on" => true,
                "0" | "false" | "off" => false,
                _ => {
                    return Err(format!(
                        "bad SNODE_VERIFY_READ_CRC {v:?}: want 1/true/on or 0/false/off"
                    ))
                }
            },
            Err(_) => true,
        }
    };
    let _mode = match cli.device_mode {
        DeviceModeArg::Direct => IoMode::Direct,
        DeviceModeArg::Passthrough => IoMode::Passthrough,
    };
    let _flush_policy = match cli.device_flush {
        DeviceFlushArg::Delayed => FlushPolicy::Delayed {
            max_ms: cli.delayed_sync_ms,
        },
        DeviceFlushArg::Fsync => FlushPolicy::Fsync,
        DeviceFlushArg::None => FlushPolicy::None,
        DeviceFlushArg::Durable => FlushPolicy::Durable {
            commit_ms: cli.durable_commit_ms,
        },
    };
    let backend = BackendConfig::Mem;
    let cfg = NodeConfig {
        bind_ip: cli.bind_ip,
        port: cli.port,
        peer: cli.peer,
        qd: cli.qd,
        segment_size: 0,
        pipelined: true,
        trace: cli.trace,
        verify_on_read,
        backend,
    };
    Ok((cfg, cli.mtu, cli.bearer))
}

#[cfg(test)]
fn parse_args(argv: &[String]) -> Result<(NodeConfig, Option<u32>, BearerKind), String> {
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    resolve_cli(cli)
}

// -- Graceful shutdown (SIGINT/SIGTERM) --------------------------------
//
// The handlers do the minimum that is async-signal-safe: flip one
// atomic and return. The reactor polls that very flag every round
// (`Reactor::new_with_stop`), so the lane exits between rounds; the
// shutdown itself -- join, flush, sync -- runs on the main thread
// and never inside a handler over live I/O. A second signal while
// the flag is already set means shutdown is in flight (or wedged):
// `_exit(130)` straight from the handler, the one
// async-signal-safe exit.
//
// Registration goes through `signal(2)` (glibc gives BSD
// semantics: syscalls restart after the handler, so an in-flight
// io_uring_enter merely runs out its bounded wait), declared in
// the libc crate (already in the graph via shinkansen/reactor).

/// The lane's stop flag, published for the signal handlers. Set
/// before the handlers are installed, so `get` never returns `None`
/// once a handler can run -- the handler touches no locks and no
/// allocator (an atomic swap over a plain pointer read).
static LANE_STOP: OnceLock<Arc<AtomicBool>> = OnceLock::new();

extern "C" fn on_signal(_sig: i32) {
    if let Some(stop) = LANE_STOP.get() {
        // First signal: swap false -> true (Relaxed: the reactor
        // re-reads the flag every round, eventual visibility is
        // all the ordering that is needed). Second signal: the
        // previous value was already true -- leave now.
        if stop.swap(true, Ordering::Relaxed) {
            // SAFETY: `libc::_exit` is async-signal-safe (no locks,
            // no allocator, no atexit handlers); this is the
            // deliberate second-signal bail, exit 130.
            unsafe { libc::_exit(130) };
        }
    }
}

/// The lane's trace-dump flag, published for the SIGUSR1 handler:
/// same async-signal-safe discipline as LANE_STOP (the handler's
/// whole job is one atomic store -- no locks, no allocator, no
/// formatting). The lane swaps it off once per round and writes
/// the ring to stderr when it was set; with `--trace` off the
/// handler still exists (SIGUSR1's default disposition would kill
/// the process), the lane just finds nothing to dump.
static LANE_DUMP: OnceLock<Arc<AtomicBool>> = OnceLock::new();

extern "C" fn on_usr1(_sig: i32) {
    if let Some(dump) = LANE_DUMP.get() {
        dump.store(true, Ordering::Relaxed);
    }
}

/// Install the SIGINT/SIGTERM handlers. Runs before the ready line:
/// the orchestrator signals only after that line, but backend setup
/// itself can be slow and an early ^C must still reach the graceful
/// path. Registration failure is a startup failure (exit 1).
fn install_signal_handlers() {
    for sig in [libc::SIGINT, libc::SIGTERM] {
        // SIG_ERR is sighandler_t's -1 (usize::MAX here).
        // (fn item -> fn pointer -> sighandler_t: the integer
        // cast must go through the pointer form, or rustc's
        // `function_casts_as_integer` lint fires.)
        if unsafe {
            libc::signal(sig, on_signal as extern "C" fn(i32) as libc::sighandler_t)
        } == libc::SIG_ERR {
            eprintln!("snode: cannot install signal handler for signal {sig}");
            std::process::exit(1);
        }
    }
    // The on-demand trace dump (no-op without --trace, but the
    // default SIGUSR1 disposition is terminate).
    if unsafe {
        libc::signal(libc::SIGUSR1, on_usr1 as extern "C" fn(i32) as libc::sighandler_t)
    } == libc::SIG_ERR {
        eprintln!("snode: cannot install signal handler for SIGUSR1");
        std::process::exit(1);
    }
}

/// The machine-readable ready line: stdout's only line until the
/// shutdown stats line joins it; everything human goes to stderr.
/// `bind` is the actually bound address
/// (real port even for `--port 0`). `mtu` is the path MTU the offer
/// is cut from (R1 4g: discovered at the bind, or the `--mtu`
/// override when configured) -- the orchestrator records it and a
/// peer can see what the server sized for. `verify_read_crc` is
/// the read-path payload CRC gate (R13, default on): a store-side
/// knob, not negotiated, so the harness can see the effective
/// integrity posture of the run.
#[derive(Serialize)]
struct ReadyLine<'a> {
    bind: &'a str,
    backend: &'a str,
    flush: &'a str,
    mtu: u32,
    verify_read_crc: bool,
    pid: u32,
}

fn ready_line(
    bind: &str,
    backend: &str,
    flush: &str,
    mtu: u32,
    verify_read_crc: bool,
    pid: u32,
) -> String {
    let payload = ReadyLine {
        bind,
        backend,
        flush,
        mtu,
        verify_read_crc,
        pid,
    };
    format!("ready {}", serde_json::to_string(&payload).expect("serialize ready line"))
}

#[derive(Serialize)]
struct StatsLine<'a> {
    backend: &'a str,
    ring: &'a str,
    puts: u64,
    put_bytes: u64,
    gets: u64,
    get_bytes: u64,
    dev_writes: u64,
    dev_write_bytes: u64,
    dev_reads: u64,
    dev_read_bytes: u64,
    dev_syncs: u64,
    attached_refusals: u64,
    stalls: u64,
    uptime_ms: f64,
    lane_busy_us_per_op: f64,
    lane_idle_pct: f64,
    rounds_with_work: u64,
    rounds_idle: u64,
    rx_errors: u64,
    tx_failed: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    io_enters: Option<serde_json::Value>,
}

/// The machine-readable shutdown stats line: stdout's second and
/// last line, emitted after the shutdown flush + sync (on the
/// failure path too, best effort). Payload counters
/// (puts/put_bytes/gets/get_bytes) are the backend's existing
/// metrics -- zeros where the backend tracks none; the `dev_*`
/// numbers are the DEVICE-level deltas since the post-open
/// snapshot, so recovery/format I/O is excluded: the line reports
/// what the serving lifetime submitted to the device. `ring` names
/// the mode the backend actually served in ("lane" = its device
/// drove the lane's one shared ring; "owned" = its own ring or no
/// device); `attached_refusals` counts attached-mode errors the
/// store returned (must be 0; nonzero is a bug). `uptime_ms` spans
/// snapshot -> shutdown. The lane's busy/idle accounting
/// (REVIEW.md R8) rides along: `lane_busy_us_per_op` = the lane's
/// busy time per completed op (busy_ns/1000 over the backend's
/// puts+gets), `lane_idle_pct` = the idle share of the time the
/// lane spent inside poll, and the two round counters behind them.
#[allow(clippy::too_many_arguments)] // one flat record: the stats line's fields
fn stats_line(
    backend: &str,
    ring: &str,
    puts: u64,
    put_bytes: u64,
    gets: u64,
    get_bytes: u64,
    dev: IoCounters,
    attached_refusals: u64,
    stalls: u64,
    uptime_ms: f64,
    busy_ns: u64,
    idle_ns: u64,
    rounds_with_work: u64,
    rounds_idle: u64,
    rx_errors: u64,
    tx_failed: u64,
    io_enters: &str,
) -> String {
    let io_enters = if io_enters.is_empty() {
        None
    } else {
        serde_json::from_str::<serde_json::Value>(io_enters).ok()
    };
    let ops = gets + puts;
    let lane_busy_us_per_op = if ops > 0 {
        busy_ns as f64 / 1000.0 / ops as f64
    } else {
        0.0
    };
    let acc_total = busy_ns + idle_ns;
    let lane_idle_pct = if acc_total > 0 {
        100.0 * idle_ns as f64 / acc_total as f64
    } else {
        0.0
    };
    let payload = StatsLine {
        backend,
        ring,
        puts,
        put_bytes,
        gets,
        get_bytes,
        dev_writes: dev.dev_writes,
        dev_write_bytes: dev.dev_write_bytes,
        dev_reads: dev.dev_reads,
        dev_read_bytes: dev.dev_read_bytes,
        dev_syncs: dev.dev_syncs,
        attached_refusals,
        stalls,
        uptime_ms: (uptime_ms * 1000.0).round() / 1000.0,
        lane_busy_us_per_op: (lane_busy_us_per_op * 1000.0).round() / 1000.0,
        lane_idle_pct: (lane_idle_pct * 100.0).round() / 100.0,
        rounds_with_work,
        rounds_idle,
        rx_errors,
        tx_failed,
        io_enters,
    };
    format!("stats {}", serde_json::to_string(&payload).expect("serialize stats line"))
}

/// Compute and print the shutdown stats line (see `stats_line`),
/// flushed explicitly: stdout is block-buffered on a pipe. Runs on
/// both shutdown paths -- after a successful flush + sync, and best
/// effort before a failed-shutdown exit (the numbers are only
/// complete once every shutdown submission has landed, which the
/// flush + sync -- success or failure -- has already waited out).
fn shutdown_flush_and_sync(fs: &dyn snode::FsBackend) -> std::io::Result<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match fs.flush() {
            Ok(()) => return fs.sync_all(),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() >= deadline {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "shutdown flush timed out draining in-flight IOs after 5s",
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    }
}

/// `ring_mode` is captured by the caller BEFORE `detach_lane`
/// (detach clears the attached flag; the line reports how the
/// backend SERVED).
#[allow(clippy::too_many_arguments)] // one flat record: the stats line's fields
fn emit_stats_line(
    fs: &dyn snode::FsBackend,
    kind: &str,
    ring_mode: &str,
    at_start: IoCounters,
    started: std::time::Instant,
    stalls: u64,
    busy_ns: u64,
    idle_ns: u64,
    rounds_with_work: u64,
    rounds_idle: u64,
    rx_errors: u64,
    tx_failed: u64,
    io_enters: &str,
) {
    let now = fs.io_counters();
    let dev = IoCounters {
        dev_writes: now.dev_writes.saturating_sub(at_start.dev_writes),
        dev_write_bytes: now.dev_write_bytes.saturating_sub(at_start.dev_write_bytes),
        dev_reads: now.dev_reads.saturating_sub(at_start.dev_reads),
        dev_read_bytes: now.dev_read_bytes.saturating_sub(at_start.dev_read_bytes),
        dev_syncs: now.dev_syncs.saturating_sub(at_start.dev_syncs),
    };
    let (puts, put_bytes, gets, get_bytes) = fs.payload_counters();
    let refusals = fs.attached_refusals();
    let uptime_ms = started.elapsed().as_secs_f64() * 1000.0;
    println!(
        "{}",
        stats_line(kind, ring_mode, puts, put_bytes, gets, get_bytes, dev, refusals, stalls, uptime_ms, busy_ns, idle_ns, rounds_with_work, rounds_idle, rx_errors, tx_failed, io_enters)
    );
    let _ = std::io::stdout().flush();
}

/// A built backend: the shared store plus the names the stderr
/// diagnostic and the ready line carry.
struct Backend {
    fs: Arc<dyn snode::FsBackend>,
    /// Human one-liner for the stderr listening message.
    desc: String,
    /// Ready-line backend kind: mem | dir | device.
    kind: &'static str,
    /// Ready-line flush label: mem | delayed | fsync | none | sync.
    flush: &'static str,
}

fn build_backend(cfg: &NodeConfig) -> Backend {
    match &cfg.backend {
        BackendConfig::Mem => Backend {
            fs: Arc::new(MemFs::new()),
            desc: "mem".to_string(),
            kind: "mem",
            flush: "mem",
        },
        BackendConfig::Dir(_) | BackendConfig::Device(_) => {
            eprintln!("snode: legacy --dir/raw-device backends have been removed; use --device or --mem");
            std::process::exit(2);
        }
    }
}

// -- Operation tracing (--trace) ---------------------------------------

/// Build the `--trace` ring: capacity 2^SNODE_TRACE_POW2 records
/// (default 16 = 65,536 records = 2 MiB; valid 8..=24), level up to
/// `Ev::Op` so every class records (the ops need the lower classes
/// around them on the timeline), and -- when SNODE_TRACE_RID names
/// one -- a scope zoom on a single request id. Bad env values are
/// startup failures (exit 2): a silent default could hide the
/// zoom someone asked for.
fn build_trace_ring(lane_id: usize) -> Arc<TraceRing> {
    let pow2: u32 = match env::var("SNODE_TRACE_POW2") {
        Ok(v) => match v.trim().parse() {
            Ok(p) => p,
            Err(_) => {
                eprintln!("snode: bad SNODE_TRACE_POW2 {v:?}: not a number");
                std::process::exit(2);
            }
        },
        Err(_) => 16,
    };
    if !(8..=24).contains(&pow2) {
        eprintln!("snode: SNODE_TRACE_POW2 must be 8..=24, got {pow2}");
        std::process::exit(2);
    }
    let ring = Arc::new(TraceRing::new(lane_id as u8, pow2));
    ring.set_level(Ev::Op as u8);
    if let Ok(hex) = env::var("SNODE_TRACE_RID") {
        // The zoom names a chunk id: its first 8 bytes as 16 hex
        // chars, in id byte order (byte 0 first) -- NOT the
        // little-endian u64 numeric value reversed. Exact match.
        let h = hex.trim();
        if h.len() != 16 || !h.bytes().all(|c| c.is_ascii_hexdigit()) {
            eprintln!(
                "snode: bad SNODE_TRACE_RID {hex:?}: 16 hex chars (a chunk id's first 8 bytes, id byte order)"
            );
            std::process::exit(2);
        }
        let mut bytes = [0u8; 8];
        for (i, b) in bytes.iter_mut().enumerate() {
            *b = u8::from_str_radix(&h[i * 2..i * 2 + 2], 16).unwrap();
        }
        ring.set_scope(u64::MAX, u64::from_le_bytes(bytes));
    }
    ring
}

/// Write the ring to stderr, one `trace: `-prefixed line per
/// record, oldest first (`TraceRing::iter`/`format`; the only
/// formatting is at dump time). Cold path only: SIGUSR1 dumps,
/// the panic dump, the shutdown dump -- never the op path.
fn dump_trace_stderr(t: &TraceRing) {
    for (seq, r) in t.iter() {
        eprintln!("trace: {}", t.format(seq, r));
    }
}

/// The graceful-shutdown dump (--trace): SNODE_TRACE_DUMP names a
/// file; anything else (unset, unwritable) falls back to stderr.
fn dump_trace_on_shutdown(t: &TraceRing) {
    match env::var("SNODE_TRACE_DUMP") {
        Ok(path) => match std::fs::File::create(&path) {
            Ok(mut f) => {
                for (seq, r) in t.iter() {
                    let _ = writeln!(f, "trace: {}", t.format(seq, r));
                }
            }
            Err(e) => {
                eprintln!("snode: cannot write SNODE_TRACE_DUMP {path}: {e}");
                dump_trace_stderr(t);
            }
        },
        Err(_) => dump_trace_stderr(t),
    }
}

// -- Path MTU (--mtu, R1 step 4g) --------------------------------------

/// The `--mtu` override as a bearer: every method delegates to the
/// inner bearer untouched -- the ONLY difference is `path_mtu()`,
/// which returns the configured value instead of the discovered one.
/// The session reads it exactly once, at construction, to cut its
/// HELLO offer's frame size -- so wrapping before `spawn_lane` is
/// the whole override (explicit configuration wins over discovery,
/// decision D1: on a storage fabric the MTU is configured, not
/// guessed). The engine's private setters would do the same; the
/// wrapper keeps that engine surface untouched.
struct ConfiguredMtu<B> {
    inner: B,
    mtu: u32,
}

impl<B: Bearer> Bearer for ConfiguredMtu<B> {
    type Peer = B::Peer;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize> {
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> {
        self.inner.send_batch(batch)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> std::io::Result<usize> {
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        self.inner.send_gathers(peer, items)
    }

    fn submit_tx(&mut self) -> std::io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>> {
        self.inner.poll_recv(buf)
    }

    /// The one override (explicit configuration wins over discovery,
    /// decision D1): every capability field delegates to the inner
    /// bearer -- the GSO segment cap INCLUDED (REVIEW.md R5: a
    /// missing forward here was two full payload copies per reply --
    /// the wrapper's Bearer impl is what the session sees under
    /// `--mtu`) -- and only `path_mtu` returns the configured value.
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            path_mtu: self.mtu,
            ..self.inner.capabilities()
        }
    }

    fn poll_recv_owned(&mut self) -> std::io::Result<Option<(OwnedRecv, Self::Peer)>> {
        self.inner.poll_recv_owned()
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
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

    fn take_mismatch(&self) -> u64 {
        self.inner.take_mismatch()
    }

    fn slot_rejections(&self) -> (u64, u64, u64) {
        self.inner.slot_rejections()
    }

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        self.inner.shared_ring()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn reap_foreign(&mut self) -> std::io::Result<()> {
        self.inner.reap_foreign()
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

#[cfg(test)]
mod configured_mtu_parity {
    //! The wrapper parity the structure cannot see (REVIEW.md R5):
    //! `ConfiguredMtu` overrides exactly `path_mtu` and forwards every
    //! other capability field -- the GSO segment cap INCLUDED (a
    //! missing forward there was two full payload copies per reply
    //! under `--mtu`).

    use super::*;
    use shinkansen::bearer::Capabilities;

    /// A ring-bearer-shaped fake: unlike every default, so a
    /// forwarded struct is distinguishable from a rebuilt one.
    struct RingLike;

    impl Bearer for RingLike {
        type Peer = u32;

        fn capabilities(&self) -> Capabilities {
            Capabilities {
                max_packet: 4096,
                path_mtu: 9000,
                multi_iovec_gso_seg_max: Some(9000),
                zero_copy_recv: true,
            }
        }

        fn send(&mut self, bytes: &[u8], _peer: &u32) -> std::io::Result<usize> {
            Ok(bytes.len())
        }

        fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
            Ok(None)
        }

        fn sent_packets(&self) -> usize {
            0
        }

        fn received_packets(&self) -> usize {
            0
        }
    }

    #[test]
    fn configured_mtu_overrides_path_mtu_and_forwards_the_rest() {
        let w = ConfiguredMtu { inner: RingLike, mtu: 1500 };
        let c = w.capabilities();
        assert_eq!(c.path_mtu, 1500, "the configured MTU wins (decision D1)");
        assert_eq!(
            c.multi_iovec_gso_seg_max,
            Some(9000),
            "the GSO segment cap must reach the session THROUGH the wrapper"
        );
        assert!(c.zero_copy_recv);
        assert_eq!(c.max_packet, 4096);
    }
}

#[cfg(feature = "rdma")]
fn build_rdma_lane<T: Bearer>(
    dev_name: &str,
    bind_ip: std::net::IpAddr,
    gid_index: Option<u8>,
    bearer: &T,
) -> (
    Arc<snode::rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>,
    cnode::RdmaCaps,
) {
    let Some(ring) = bearer.shared_ring() else {
        eprintln!("snode: --rdma-dev requires a bearer with a shared io_uring ring");
        std::process::exit(1);
    };
    let Some(read_pool) = ring.ensure_read_buf_pool(64, snode::rdma_lane::DEFAULT_STAGING_SLOT_SIZE)
    else {
        eprintln!("snode: --rdma-dev failed to register lane FixedReadPool");
        std::process::exit(1);
    };
    let cfg = snode::rdma_lane::RdmaLaneConfig::default();
    let (_, read_pool_bytes) = read_pool.backing_region();
    let staging_bytes = cfg.staging_slot_size.saturating_mul(cfg.staging_slot_count);
    let required_memlock = (read_pool_bytes.saturating_add(staging_bytes)) as u64;
    if let Err(e) = raise_memlock(required_memlock) {
        eprintln!(
            "snode: --rdma-dev requires RLIMIT_MEMLOCK >= {required_memlock} bytes for lane MRs: {e}"
        );
        std::process::exit(1);
    }
    let lane = match snode::rdma_lane::open_verbs_lane(
        dev_name, 1, bind_ip, gid_index, read_pool, cfg,
    ) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("snode: failed to open RDMA device {dev_name:?}: {e}");
            std::process::exit(1);
        }
    };
    let caps = lane.rdma_caps(dev_name);
    (Arc::new(lane), caps)
}

/// Spawn one lane with `LaneConfig`.
#[allow(clippy::too_many_arguments)]
fn serve_lane<T: Bearer + Send + 'static>(
    bearer: T,
    fs: Arc<dyn snode::FsBackend>,
    local: SocketAddr,
    lane: usize,
    lane_count: usize,
    trace: Option<Arc<TraceRing>>,
    dump: Arc<AtomicBool>,
    limits: shinkansen::config::Limits,
    profile: bool,
    stop: Arc<AtomicBool>,
    initial_map_epoch: u64,
    shared_epoch: Option<Arc<std::sync::atomic::AtomicU64>>,
    metrics: Option<morze_metrics::LaneMetricsWriter>,
    logger: Option<LaneLogger>,
    #[cfg(feature = "rdma")] rdma_lane: Option<
        Arc<snode::rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>,
    >,
) -> std::io::Result<snode::Lane> {
    snode::spawn_lane(
        bearer,
        fs,
        snode::LaneConfig {
            local,
            lane,
            lane_count,
            trace,
            dump,
            limits,
            profile,
            stop,
            initial_map_epoch,
            shared_epoch,
            metrics,
            logger,
            #[cfg(feature = "rdma")]
            rdma_lane,
        },
    )
}

fn main() {
    // Shutdown plumbing first -- always before the ready line: the
    // stop flag the reactor will share, then the handlers that set
    // it (a signal during backend setup still reaches the graceful
    // path; the lane simply exits on its first round).
    let stop = Arc::new(AtomicBool::new(false));
    let _ = LANE_STOP.set(Arc::clone(&stop));
    let dump = Arc::new(AtomicBool::new(false));
    let _ = LANE_DUMP.set(Arc::clone(&dump));
    install_signal_handlers();

    let cli = Cli::parse();
    if let Err(e) = validate_lanes(cli.lanes) {
        eprintln!("snode: {e}");
        std::process::exit(2);
    }
    #[cfg(not(feature = "rdma"))]
    if cli.rdma_dev.is_some() {
        eprintln!("snode: --rdma-dev requires building with --features rdma");
        std::process::exit(2);
    }
    if cli.mem && (cli.extent_device.is_some() || cli.shared_hdd.is_some()) {
        eprintln!("snode: --mem cannot be combined with --device/--shared-hdd");
        eprintln!("{}", Cli::command().render_usage());
        std::process::exit(2);
    }
    if cli.extent_device.is_some() && cli.shared_hdd.is_some() {
        eprintln!("snode: --device cannot be combined with --shared-hdd");
        eprintln!("{}", Cli::command().render_usage());
        std::process::exit(2);
    }
    let obs_num_lanes = if cli.extent_device.is_some() || (cli.mem && cli.lanes > 1) {
        cli.lanes
    } else {
        1
    };
    let mut obs = match Observability::start(
        cli.metrics_bind,
        cli.metrics_per_lane,
        &cli.log_level,
        cli.log_file.clone(),
        obs_num_lanes,
        cli.node_id,
        cli.trace,
        #[cfg(feature = "http-tls")]
        cli.http_tls_cert.clone(),
        #[cfg(feature = "http-tls")]
        cli.http_tls_key.clone(),
    ) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("snode: {e}");
            std::process::exit(2);
        }
    };
    let flush_policy = match cli.device_flush {
        DeviceFlushArg::Delayed => FlushPolicy::Delayed {
            max_ms: cli.delayed_sync_ms,
        },
        DeviceFlushArg::Fsync => FlushPolicy::Fsync,
        DeviceFlushArg::None => FlushPolicy::None,
        DeviceFlushArg::Durable => FlushPolicy::Durable {
            commit_ms: cli.durable_commit_ms,
        },
    };
    if cli.extent_device.is_some() || cli.shared_hdd.is_some() {
        match flush_policy {
            FlushPolicy::None => {
                eprintln!(
                    "snode: WARNING: --device-flush none disables crash-durability barriers; acknowledged writes are NOT crash-durable"
                );
            }
            FlushPolicy::Delayed { max_ms } => {
                eprintln!(
                    "snode: WARNING: --device-flush delayed may lose up to {max_ms} ms of acknowledged writes on crash"
                );
            }
            FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {}
        }
    }

    if cli.extent_device.is_some() || (cli.mem && cli.lanes > 1) {
        let ip: std::net::IpAddr = match cli.bind_ip.parse() {
            Ok(ip) => ip,
            Err(e) => {
                eprintln!("snode: bad --bind-ip {:?}: {e}", cli.bind_ip);
                std::process::exit(2);
            }
        };
        let k = cli.lanes;
        if let Err(e) = shinkansen::bearer::reuseport_bpf::validate_lane_count(k) {
            eprintln!("snode: {e}");
            std::process::exit(2);
        }
        if cli.bearer == BearerKind::AfXdp && cli.port == 0 {
            eprintln!("snode: --bearer afxdp requires an explicit non-zero --port");
            std::process::exit(2);
        }
        let local = SocketAddr::new(ip, cli.port);
        let mtu = cli.mtu.unwrap_or(if cli.bearer == BearerKind::AfXdp {
            1500
        } else {
            9000
        });
        let max_packet = (mtu as usize + 256).clamp(1536, 65536);
        let rx_buffers = cli.rx_buffers.max(64);
        let tx_slots = 512usize;
        let limits = shinkansen::config::Limits {
            max_outstanding_smalls: cli.qd,
            ..Default::default()
        };

        type MultiLaneSetup<'a> = (
            &'a str,
            Option<diskio::UnitManagerHandle>,
            Vec<Arc<dyn snode::FsBackend>>,
            Option<(diskio::DeviceClass, u64, u16, u64)>,
            Option<Arc<snode::cluster_caps::SharedPoolPgTable>>,
        );
        let (backend_name, mgr_opt, fses, real_caps, shared_pool_pgs): MultiLaneSetup<'_> =
            if let Some(ref extent_path) = cli.extent_device {
                let report = match diskio::fsck_extent_store(extent_path) {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("snode: fsck failed on {extent_path:?}: {e}");
                        std::process::exit(1);
                    }
                };
                let sb = &report.superblock;
                let shard_count = sb.shard_count as usize;
                let dev_class = match sb.device_class {
                    0 => diskio::DeviceClass::Nvme,
                    1 => diskio::DeviceClass::Zns,
                    2 => diskio::DeviceClass::CmrHdd,
                    3 => diskio::DeviceClass::HmSmr,
                    other => {
                        eprintln!("snode: unknown device_class {other} in superblock");
                        std::process::exit(1);
                    }
                };
                let caps = (
                    dev_class,
                    sb.alloc_unit_bytes,
                    sb.shard_count,
                    sb.unit_count as u64 * sb.alloc_unit_bytes,
                );
                let (mgr, mut stores) = match diskio::open_lanes(extent_path, k) {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("snode: cannot open extent device {extent_path:?}: {e}");
                        std::process::exit(1);
                    }
                };
                for st in &mut stores {
                    st.set_flush_policy(flush_policy);
                    if let Err(e) = st.set_staging_buf_bytes(cli.staging_buf_kb.saturating_mul(1024))
                    {
                        eprintln!("snode: invalid --staging-buf-kb {}: {e}", cli.staging_buf_kb);
                        std::process::exit(1);
                    }
                }
                eprintln!(
                    "snode: extent device {} flush_policy={flush_policy:?}",
                    extent_path.display()
                );
                let shared_pool_pgs = Arc::new(snode::cluster_caps::SharedPoolPgTable::new());
                let fses = stores
                    .into_iter()
                    .map(|st| {
                        Arc::new(snode::extent_fs::ExtentFs::with_shared_pool_pgs(
                            st,
                            shard_count,
                            Some(Arc::clone(&shared_pool_pgs)),
                        )) as Arc<dyn snode::FsBackend>
                    })
                    .collect();
                ("extent", Some(mgr), fses, Some(caps), Some(shared_pool_pgs))
            } else {
                let fses = (0..k)
                    .map(|_| Arc::new(snode::MemFs::new()) as Arc<dyn snode::FsBackend>)
                    .collect();
                ("mem", None, fses, None, None)
            };

        let shared_epoch = Arc::new(std::sync::atomic::AtomicU64::new(cli.map_epoch));
        let shutdown_fses = fses.clone();
        #[cfg(feature = "rdma")]
        let mut rdma_caps: Option<cnode::RdmaCaps> = None;
        let (bound, lanes) = match cli.bearer {
            BearerKind::Udp => {
                let mut bearers = Vec::with_capacity(k);
                let b0 = match BatchIoUring::bind_with_sizing_reuseport(
                    local, max_packet, rx_buffers, tx_slots, k,
                ) {
                    Ok(b) => b,
                    Err(e) => {
                        eprintln!("snode: cannot bind reuseport lane 0 on {local}: {e}");
                        std::process::exit(1);
                    }
                };
                let bound = b0.local_addr();
                bearers.push(b0);
                for lane_id in 1..k {
                    match BatchIoUring::bind_with_sizing_reuseport(
                        bound, max_packet, rx_buffers, tx_slots, k,
                    ) {
                        Ok(b) => bearers.push(b),
                        Err(e) => {
                            eprintln!(
                                "snode: cannot bind reuseport lane {lane_id} on {bound}: {e}"
                            );
                            std::process::exit(1);
                        }
                    }
                }

                #[cfg(feature = "rdma")]
                if cli.rdma_dev.is_some() {
                    let rdma_cfg = snode::rdma_lane::RdmaLaneConfig::default();
                    let read_pool_bytes =
                        64usize.saturating_mul(snode::rdma_lane::DEFAULT_STAGING_SLOT_SIZE);
                    let staging_bytes = rdma_cfg
                        .staging_slot_size
                        .saturating_mul(rdma_cfg.staging_slot_count);
                    let required_memlock =
                        read_pool_bytes.saturating_add(staging_bytes).saturating_mul(k) as u64;
                    if let Err(e) = raise_memlock(required_memlock) {
                        eprintln!(
                            "snode: --rdma-dev requires RLIMIT_MEMLOCK >= {required_memlock} bytes for {k} lane MRs: {e}"
                        );
                        std::process::exit(1);
                    }
                }

                let mut lanes = Vec::with_capacity(k);
                for (lane_id, (bearer, fs)) in bearers.into_iter().zip(fses).enumerate()
                {
                    let bearer = ConfiguredMtu { inner: bearer, mtu };
                    #[cfg(feature = "rdma")]
                    let rdma_lane = cli.rdma_dev.as_deref().map(|dev| {
                        let (lane, caps) = build_rdma_lane(dev, ip, cli.rdma_gid_index, &bearer);
                        if rdma_caps.is_none() {
                            rdma_caps = Some(caps);
                        }
                        lane
                    });
                    let spawn_res = serve_lane(
                        bearer,
                        fs,
                        bound,
                        lane_id,
                        k,
                        obs.trace_ring(lane_id),
                        Arc::clone(&dump),
                        limits.clone(),
                        false,
                        Arc::clone(&stop),
                        cli.map_epoch,
                        Some(Arc::clone(&shared_epoch)),
                        Some(obs.lane_writer(lane_id)),
                        obs.take_lane_logger(lane_id),
                        #[cfg(feature = "rdma")]
                        rdma_lane,
                    );
                    match spawn_res {
                        Ok(l) => lanes.push(l),
                        Err(e) => {
                            eprintln!("snode: failed to spawn lane {lane_id}: {e}");
                            stop.store(true, Ordering::Relaxed);
                            std::process::exit(1);
                        }
                    }
                }
                (bound, lanes)
            }
            BearerKind::AfXdp => {
                let mut umem_cfg = UmemConfig::default();
                if mtu > 1500 {
                    umem_cfg.use_sg = true;
                }
                let fixed_read_bytes = if cli.extent_device.is_some() {
                    (diskio::device::ATTACHED_FIXED_READ_SLOTS
                        * diskio::device::DEFAULT_FIXED_READ_SLOT_SIZE)
                        .saturating_mul(k) as u64
                } else {
                    0
                };
                let required_memlock = (umem_cfg
                    .total_bytes()
                    .unwrap_or(0)
                    .saturating_mul(k) as u64)
                    .saturating_add(fixed_read_bytes)
                    .saturating_add(16 << 20);
                if let Err(e) = raise_memlock(required_memlock) {
                    eprintln!("snode: AF_XDP multi-lane memlock setup failed: {e}");
                    std::process::exit(1);
                }
                let bearers = match AfXdpBearer::bind_multilane(local, mtu, k) {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("snode: cannot bind AF_XDP multi-lane on {local}: {e}");
                        std::process::exit(1);
                    }
                };
                let bound = bearers[0].local_addr();
                #[cfg(feature = "rdma")]
                if cli.rdma_dev.is_some() {
                    let rdma_cfg = snode::rdma_lane::RdmaLaneConfig::default();
                    let read_pool_bytes =
                        64usize.saturating_mul(snode::rdma_lane::DEFAULT_STAGING_SLOT_SIZE);
                    let staging_bytes = rdma_cfg
                        .staging_slot_size
                        .saturating_mul(rdma_cfg.staging_slot_count);
                    let required_memlock =
                        read_pool_bytes.saturating_add(staging_bytes).saturating_mul(k) as u64;
                    if let Err(e) = raise_memlock(required_memlock) {
                        eprintln!(
                            "snode: --rdma-dev requires RLIMIT_MEMLOCK >= {required_memlock} bytes for {k} lane MRs: {e}"
                        );
                        std::process::exit(1);
                    }
                }

                let mut lanes = Vec::with_capacity(k);
                for (lane_id, (bearer, fs)) in bearers.into_iter().zip(fses).enumerate()
                {
                    let lane_local = bearer.local_addr();
                    let bearer = ConfiguredMtu { inner: bearer, mtu };
                    #[cfg(feature = "rdma")]
                    let rdma_lane = cli.rdma_dev.as_deref().map(|dev| {
                        let (lane, caps) =
                            build_rdma_lane(dev, ip, cli.rdma_gid_index, &bearer);
                        if rdma_caps.is_none() {
                            rdma_caps = Some(caps);
                        }
                        lane
                    });
                    let spawn_res = serve_lane(
                        bearer,
                        fs,
                        lane_local,
                        lane_id,
                        k,
                        obs.trace_ring(lane_id),
                        Arc::clone(&dump),
                        limits.clone(),
                        false,
                        Arc::clone(&stop),
                        cli.map_epoch,
                        Some(Arc::clone(&shared_epoch)),
                        Some(obs.lane_writer(lane_id)),
                        obs.take_lane_logger(lane_id),
                        #[cfg(feature = "rdma")]
                        rdma_lane,
                    );
                    match spawn_res {
                        Ok(l) => lanes.push(l),
                        Err(e) => {
                            eprintln!("snode: failed to spawn AF_XDP lane {lane_id}: {e}");
                            stop.store(true, Ordering::Relaxed);
                            std::process::exit(1);
                        }
                    }
                }
                (bound, lanes)
            }
        };

        let bearer_name = match cli.bearer {
            BearerKind::Udp => "udp",
            BearerKind::AfXdp => "afxdp",
        };
        obs.mark_ready(k, "snode multi-lane started");
        println!(
            "ready {{\"bind\":\"{bound}\",\"port\":{},\"bearer\":\"{bearer_name}\",\"backend\":\"{backend_name}\",\"lanes\":{k},\"mtu\":{mtu},\"pid\":{}}}",
            bound.port(),
            std::process::id()
        );
        let _ = std::io::stdout().flush();

        if let Some(anchor_path) = cli.cnode_anchor.clone() {
            let ctrl_stop = Arc::clone(&stop);
            let ctrl_bind_ip = cli.bind_ip.clone();
            let ctrl_port = bound.port();
            let ctrl_local_addr = bound;
            let ctrl_node_id = cli.node_id;
            let ctrl_rack = cli.rack.clone();
            let ctrl_initial_epoch = cli.map_epoch;
            #[cfg(not(feature = "rdma"))]
            let rdma_caps: Option<cnode::RdmaCaps> = None;
            let _ = std::thread::Builder::new()
                .name("snode-cnode-ctrl".to_string())
                .spawn(move || {
                    run_cnode_control_loop(
                        anchor_path,
                        ctrl_node_id,
                        ctrl_rack,
                        ctrl_bind_ip,
                        ctrl_port,
                        ctrl_local_addr,
                        k as u32,
                        ctrl_initial_epoch,
                        real_caps,
                        rdma_caps,
                        Some(shared_epoch),
                        shared_pool_pgs,
                        ctrl_stop,
                    );
                });
        }

        while !stop.load(Ordering::Relaxed) {
            obs.update_uptime();
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let mut failed = false;
        for (lane_id, l) in lanes.into_iter().enumerate() {
            if l.handle.join().is_err() {
                eprintln!("snode: lane {lane_id} thread panicked");
                failed = true;
            }
            if let Some(Err(e)) = l.outcome.lock().expect("lane outcome lock").take() {
                eprintln!("snode: lane {lane_id} shutdown failed: {e}");
                failed = true;
            }
        }
        for (lane_id, fs) in shutdown_fses.iter().enumerate() {
            let was_attached = fs.lane_attached();
            if let Err(e) = fs.detach_lane() {
                if was_attached {
                    eprintln!("snode: lane {lane_id} detach_lane failed: {e}");
                    failed = true;
                }
            }
            if let Err(e) = shutdown_flush_and_sync(fs.as_ref()) {
                eprintln!("snode: lane {lane_id} flush/sync_all failed: {e}");
                failed = true;
            }
        }
        drop(shutdown_fses);
        drop(mgr_opt);
        obs.shutdown("snode multi-lane stopped");
        if failed {
            std::process::exit(1);
        }
        return;
    }

    if let Some(ref hdd_list) = cli.shared_hdd {
        let ip: std::net::IpAddr = match cli.bind_ip.parse() {
            Ok(ip) => ip,
            Err(e) => {
                eprintln!("snode: bad --bind-ip {:?}: {e}", cli.bind_ip);
                std::process::exit(2);
            }
        };
        let bind = SocketAddr::new(ip, cli.port);
        let paths: Vec<PathBuf> = hdd_list
            .split(',')
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .collect();
        if paths.is_empty() {
            eprintln!("snode: --shared-hdd requires at least one path");
            std::process::exit(2);
        }
        let mut drives = Vec::with_capacity(paths.len());
        for p in &paths {
            let report = match diskio::fsck_extent_store(p) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("snode: fsck failed on HDD {p:?}: {e}");
                    std::process::exit(1);
                }
            };
            if report.superblock.shard_count != 1 {
                eprintln!("snode: HDD {p:?} must have shard_count=1");
                std::process::exit(1);
            }
            let (mgr, mut stores) = match diskio::open_lanes(p, 1) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("snode: cannot open HDD {p:?}: {e}");
                    std::process::exit(1);
                }
            };
            let mut st = stores.remove(0);
            st.set_flush_policy(flush_policy);
            if let Err(e) = st.set_staging_buf_bytes(cli.staging_buf_kb.saturating_mul(1024)) {
                eprintln!("snode: invalid --staging-buf-kb {}: {e}", cli.staging_buf_kb);
                std::process::exit(1);
            }
            eprintln!(
                "snode: shared hdd {} flush_policy={flush_policy:?}",
                p.display()
            );
            drives.push((mgr, st));
        }
        let fs = Arc::new(snode::extent_fs::SharedHddFs::new(drives)) as Arc<dyn snode::FsBackend>;
        let shutdown_fs = Arc::clone(&fs);
        let mtu = cli.mtu.unwrap_or(9000);
        let max_packet = (mtu as usize + 256).clamp(1536, 65536);
        let bearer = match BatchIoUring::bind_with_sizing_reuseport(bind, max_packet, 512, 512, 1) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("snode: cannot bind shared-hdd lane on {bind}: {e}");
                std::process::exit(1);
            }
        };
        let bound = bearer.local_addr();
        let bearer = ConfiguredMtu { inner: bearer, mtu };
        let limits = shinkansen::config::Limits {
            max_outstanding_smalls: cli.qd,
            ..Default::default()
        };
        let lane = match serve_lane(
            bearer,
            fs,
            bound,
            0,
            1,
            obs.trace_ring(0),
            Arc::clone(&dump),
            limits,
            false,
            Arc::clone(&stop),
            cli.map_epoch,
            None,
            Some(obs.lane_writer(0)),
            obs.take_lane_logger(0),
            #[cfg(feature = "rdma")]
            None,
        ) {
            Ok(l) => l,
            Err(e) => {
                eprintln!("snode: failed to spawn shared-hdd lane: {e}");
                std::process::exit(1);
            }
        };
        obs.mark_ready(1, "snode shared-hdd started");
        println!(
            "ready {{\"bind\":\"{bound}\",\"backend\":\"shared_hdd\",\"drives\":{},\"lanes\":1,\"map_epoch\":{},\"pid\":{}}}",
            paths.len(),
            cli.map_epoch,
            std::process::id()
        );
        let _ = std::io::stdout().flush();
        while !stop.load(Ordering::Relaxed) {
            obs.update_uptime();
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let mut failed = false;
        if lane.handle.join().is_err() {
            eprintln!("snode: shared-hdd lane thread panicked");
            failed = true;
        }
        if let Some(Err(e)) = lane.outcome.lock().expect("lane outcome lock").take() {
            eprintln!("snode: shared-hdd lane shutdown failed: {e}");
            failed = true;
        }
        if let Err(e) = shutdown_flush_and_sync(shutdown_fs.as_ref()) {
            eprintln!("snode: shared-hdd flush/sync_all failed: {e}");
            failed = true;
        }
        drop(shutdown_fs);
        obs.shutdown("snode shared-hdd stopped");
        if failed {
            std::process::exit(1);
        }
        return;
    }

    let cnode_anchor = cli.cnode_anchor.clone();
    let cnode_node_id = cli.node_id;
    let cnode_rack = cli.rack.clone();
    // Single-lane path serves exactly 1 lane regardless of --lanes.
    let cnode_lanes = 1u32;
    let cnode_initial_epoch = cli.map_epoch;
    #[cfg(feature = "rdma")]
    let rdma_dev = cli.rdma_dev.clone();
    #[cfg(feature = "rdma")]
    let rdma_gid_index = cli.rdma_gid_index;

    let cli_rx_buffers = cli.rx_buffers.max(64);
    let (cfg, mtu_override, bearer_kind) = match resolve_cli(cli) {
        Ok(parsed) => parsed,
        Err(msg) => {
            eprintln!("snode: {}", msg);
            eprintln!("{}", Cli::command().render_usage());
            std::process::exit(2);
        }
    };

    let backend = build_backend(&cfg);

    // --trace / --metrics-bind: one ring for the lane -- the session,
    // the bearer and the handlers all record on the same Arc, so one
    // dump reads one timeline. When only --metrics-bind is set, the
    // ring starts with level=0 so normal ops stay silent while cold
    // stall episodes still record directly.
    let trace = obs.trace_ring(0);

    // Serving-lifetime snapshot, taken right after open + recovery:
    // the shutdown stats line reports deltas from here (recovery /
    // format I/O excluded) over this instant -> shutdown.
    let counters_at_start = backend.fs.io_counters();
    let started = std::time::Instant::now();

    let local: SocketAddr = match cfg.bind_ip.parse::<std::net::IpAddr>() {
        Ok(ip) => SocketAddr::new(ip, cfg.port),
        Err(e) => {
            eprintln!("snode: bad --bind-ip {:?}: {e}", cfg.bind_ip);
            std::process::exit(2);
        }
    };

    let limits = shinkansen::config::Limits {
        max_outstanding_smalls: cfg.qd,
        ..Default::default()
    };
    // R1 step 4g: bind for the PATH -- discovery sizes the receive
    // ring for the negotiated frame (a whole 1 MiB unit fits the ring
    // at every MTU) and turns PMTUDISC on, so an oversized datagram
    // fails with EMSGSIZE instead of being IP-fragmented (decision
    // D1). Discovered: loopback 65536, a bound interface's own MTU,
    // `SNODE_MTU` or 1500 for an unspecified bind.
    let rx_floor = match mtu_override {
        // An override BELOW the discovered path wants a receive ring
        // that still holds a whole unit at the override's frame size
        // (discovery sized for the bigger frames, whose count is too
        // small at 1500): pass the unit's fragment count as the floor
        // -- bind_for_path takes the max and rounds to the ring's
        // power of two.
        Some(mtu) => {
            let frame = ((mtu as usize)
                .saturating_sub(28 + 64))
                .min(shinkansen::config::FRAME_BYTES_MAX);
            shinkansen::config::UNIT_BYTES.div_ceil(frame)
        }
        None => 0,
    };
    // The server's receive window (R16): what IT may hold as
    // zero-copy ring views -- its request assemblies. The stream
    // table's bound (`peer_max_streams x UNIT_BYTES`) capped by the
    // per-peer assembly byte cap; the smaller governs. The field
    // saw 0 server socket drops (a read path's requests are the
    // small direction), but a deep streamed-put queue holds views
    // exactly as a reply queue does, so the same rule sizes the
    // ring instead of the observed luck.
    let server_window_bytes = (limits
        .peer_max_streams
        .saturating_mul(shinkansen::config::UNIT_BYTES))
    .min(limits.assembly_bytes_per_peer);
    let profile = std::env::var_os("SNODE_PROFILE").is_some();
    let shared_epoch = Arc::new(std::sync::atomic::AtomicU64::new(cnode_initial_epoch));
    #[cfg(feature = "rdma")]
    let mut single_rdma_caps: Option<cnode::RdmaCaps> = None;
    #[cfg(not(feature = "rdma"))]
    let single_rdma_caps: Option<cnode::RdmaCaps> = None;
    let (lane, bound, path_mtu) = match bearer_kind {
        BearerKind::Udp => {
            let (mut bearer, discovered_mtu) = match BatchIoUring::bind_for_path(
                local,
                limits.rx_buffers.max(rx_floor).max(cli_rx_buffers),
                limits.tx_slots,
                server_window_bytes,
            ) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("snode: cannot bind {}: {}", local, e);
                    std::process::exit(1);
                }
            };
            // Explicit configuration wins over discovery (decision D1: on a
            // storage fabric the MTU is configured, not guessed); the offer
            // is cut from the effective value either way.
            let path_mtu = mtu_override.unwrap_or(discovered_mtu);
            if path_mtu < 1280 {
                // Unreachable through discovery (it returns only 1280..=65536)
                // but the guard stays: a server whose path cannot carry even
                // the IPv6 minimum has nothing to say.
                eprintln!(
                    "snode: path MTU {path_mtu} below the 1280 minimum; refusing to start"
                );
                std::process::exit(1);
            }
            let bound = bearer.local_addr();
            // The receive buffer count the bind chose (after the sizing above,
            // before the bearer moves into the session).
            let rx_buffers = bearer.rx_buffer_count();
            if let Some(t) = &trace {
                // The bearer's RX/TX/slot events share the ring with the
                // session's (set_trace again inside spawn_lane) and the
                // handlers' Op records.
                bearer.set_trace(t.clone());
            }

            // Human diagnostic -> stderr; stdout stays clean for the ready
            // line (the orchestrator parses stdout, scripts pipe stderr).
            eprintln!(
                "snode listening on port 0x{:x}; {} (iouring_batch, {}) path mtu {} rx-buffers {}{}",
                bound.port(),
                backend.desc,
                match cfg.peer {
                    Some(p) => format!("peer {p}"),
                    None => "peer learned from datagrams".to_string(),
                },
                path_mtu,
                rx_buffers,
                match mtu_override {
                    Some(m) => format!(" [--mtu {m} overrides discovered {discovered_mtu}]"),
                    None => " [discovered]".to_string(),
                },
            );

            // One lane per process: `spawn_lane` moves the session to its
            // own thread and runs the production lane loop there.
            #[cfg(feature = "rdma")]
            let rdma_lane = rdma_dev.as_deref().map(|dev| {
                let (lane, caps) = build_rdma_lane(dev, local.ip(), rdma_gid_index, &bearer);
                single_rdma_caps = Some(caps);
                lane
            });
            let lane = if mtu_override.is_none() || mtu_override == Some(discovered_mtu) {
                serve_lane(
                    bearer,
                    backend.fs.clone(),
                    bound,
                    0,
                    1,
                    trace.clone(),
                    Arc::clone(&dump),
                    limits.clone(),
                    profile,
                    Arc::clone(&stop),
                    cnode_initial_epoch,
                    Some(Arc::clone(&shared_epoch)),
                    Some(obs.lane_writer(0)),
                    obs.take_lane_logger(0),
                    #[cfg(feature = "rdma")]
                    rdma_lane,
                )
            } else {
                serve_lane(
                    ConfiguredMtu {
                        inner: bearer,
                        mtu: path_mtu,
                    },
                    backend.fs.clone(),
                    bound,
                    0,
                    1,
                    trace.clone(),
                    Arc::clone(&dump),
                    limits.clone(),
                    profile,
                    Arc::clone(&stop),
                    cnode_initial_epoch,
                    Some(Arc::clone(&shared_epoch)),
                    Some(obs.lane_writer(0)),
                    obs.take_lane_logger(0),
                    #[cfg(feature = "rdma")]
                    rdma_lane,
                )
            };
            (lane, bound, path_mtu)
        }
        BearerKind::AfXdp => {
            let path_mtu = mtu_override.unwrap_or(1500);
            if path_mtu < 1280 {
                eprintln!(
                    "snode: path MTU {path_mtu} below the 1280 minimum; refusing to start"
                );
                std::process::exit(1);
            }
            let mut umem_cfg = UmemConfig::default();
            if path_mtu > 1500 {
                umem_cfg.use_sg = true;
            }
            let required_memlock = umem_cfg.total_bytes().unwrap_or(0) as u64;
            if let Err(e) = raise_memlock(required_memlock) {
                eprintln!("snode: AF_XDP memlock setup failed: {e}");
                std::process::exit(1);
            }
            let bearer = match AfXdpBearer::bind(local, path_mtu) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("snode: cannot bind AF_XDP on {local}: {e}");
                    std::process::exit(1);
                }
            };
            let bound = bearer.local_addr();
            let rx_buffers = bearer.rx_buffer_count();
            eprintln!(
                "snode listening on port 0x{:x}; {} (afxdp, {:?}, {}) path mtu {} rx-buffers {}",
                bound.port(),
                backend.desc,
                bearer.bind_mode(),
                match cfg.peer {
                    Some(p) => format!("peer {p}"),
                    None => "peer learned from datagrams".to_string(),
                },
                path_mtu,
                rx_buffers,
            );
            #[cfg(feature = "rdma")]
            let rdma_lane = rdma_dev.as_deref().map(|dev| {
                let (lane, caps) = build_rdma_lane(dev, local.ip(), rdma_gid_index, &bearer);
                single_rdma_caps = Some(caps);
                lane
            });
            let lane = serve_lane(
                bearer,
                backend.fs.clone(),
                bound,
                0,
                1,
                trace.clone(),
                Arc::clone(&dump),
                limits.clone(),
                profile,
                Arc::clone(&stop),
                cnode_initial_epoch,
                Some(Arc::clone(&shared_epoch)),
                Some(obs.lane_writer(0)),
                obs.take_lane_logger(0),
                #[cfg(feature = "rdma")]
                rdma_lane,
            );
            (lane, bound, path_mtu)
        }
    };
    let lane = match lane {
        Ok(lane) => lane,
        Err(e) => {
            eprintln!("snode: cannot spawn lane: {e}");
            std::process::exit(1);
        }
    };

    // Ready line, flushed explicitly: stdout is block-buffered on a
    // pipe and the orchestrator must see this before it signals.
    obs.mark_ready(1, "snode started");
    println!(
        "{}",
        ready_line(
            &bound.to_string(),
            backend.kind,
            backend.flush,
            path_mtu,
            cfg.verify_on_read,
            std::process::id(),
        )
    );
    let _ = std::io::stdout().flush();

    if let Some(anchor_path) = cnode_anchor {
        let ctrl_stop = Arc::clone(&stop);
        let ctrl_bind_ip = cfg.bind_ip.clone();
        let ctrl_port = bound.port();
        let ctrl_local_addr = bound;
        let _ = std::thread::Builder::new()
            .name("snode-cnode-ctrl".to_string())
            .spawn(move || {
                run_cnode_control_loop(
                    anchor_path,
                    cnode_node_id,
                    cnode_rack,
                    ctrl_bind_ip,
                    ctrl_port,
                    ctrl_local_addr,
                    cnode_lanes,
                    cnode_initial_epoch,
                    None,
                    single_rdma_caps,
                    Some(shared_epoch),
                    None,
                    ctrl_stop,
                );
            });
    }

    if lane.handle.join().is_err() {
        // The lane panicked: a bug, not a signal. Dump the ring
        // first -- its tail is the evidence -- then fail the
        // process; durability of a panicked store is not promised.
        if cfg.trace {
            if let Some(t) = &trace {
                dump_trace_stderr(t);
            }
        }
        eprintln!("snode: lane thread panicked");
        std::process::exit(1);
    }

    // The lane ring's enter census (see `laneio::enters`), read off
    // the ring by the lane thread at quiesce (the source that names
    // the ring is gone by now; the device route is the fallback).
    // Empty for ring-less backends (mem, dir, no shared ring).
    let mut io_enters = lane.census.lock().expect("lane census lock").clone();
    if io_enters.is_empty() {
        io_enters = backend.fs.io_enters_json();
    }

    // --trace: the lane is joined, so the ring is frozen -- dump it
    // before the durability barrier (SNODE_TRACE_DUMP names the
    // file, default stderr). The shutdown sequence continues
    // unchanged from here.
    if cfg.trace {
        if let Some(t) = &trace {
            dump_trace_on_shutdown(t);
        }
    }

    // The lane's recorded outcome (the attach at startup or the
    // quiesce at shutdown failed): the durability story is broken,
    // so report and fail BEFORE touching the store again. Stats
    // best effort -- the device deltas are incomplete here, which
    // is exactly the point of reporting the failure.
    let stalls = lane
        .stalls
        .load(std::sync::atomic::Ordering::Relaxed);
    // The lane's busy/idle accounting (REVIEW.md R8), published by
    // the lane at quiesce; read after the join.
    let lane_busy_ns = lane.busy_ns.load(std::sync::atomic::Ordering::Relaxed);
    let lane_idle_ns = lane.idle_ns.load(std::sync::atomic::Ordering::Relaxed);
    let lane_rounds_work =
        lane.rounds_with_work.load(std::sync::atomic::Ordering::Relaxed);
    let lane_rounds_idle = lane.rounds_idle.load(std::sync::atomic::Ordering::Relaxed);
    let lane_rx_errors = lane.rx_errors.load(std::sync::atomic::Ordering::Relaxed);
    let lane_tx_failed = lane.tx_failed.load(std::sync::atomic::Ordering::Relaxed);
    if let Some(Err(e)) = lane.outcome.lock().expect("lane outcome lock").take() {
        emit_stats_line(
            &*backend.fs,
            backend.kind,
            if backend.fs.lane_attached() { "lane" } else { "owned" },
            counters_at_start,
            started,
            stalls,
            lane_busy_ns,
            lane_idle_ns,
            lane_rounds_work,
            lane_rounds_idle,
            lane_rx_errors,
            lane_tx_failed,
            &io_enters,
        );
        eprintln!("snode: lane shutdown failed: {e}");
        std::process::exit(1);
    }

    // The mode the backend SERVED in, captured BEFORE the detach
    // (detach clears the attached flag; the stats line reports the
    // run's ring, and this is the value its failure paths use too).
    let ring_mode = if backend.fs.lane_attached() { "lane" } else { "owned" };

    // Give the device its own ring back (the lane joined and
    // quiesced, so the store is idle): the blocking flush + sync
    // below run standalone again. A backend that was never
    // attached (mem/dir, or a bearer without a shared ring) has
    // nothing to detach -- its error is ignored; a real failure
    // after a successful quiesce is reported and fails the run.
    let was_attached = backend.fs.lane_attached();
    if let Err(e) = backend.fs.detach_lane() {
        if was_attached {
            emit_stats_line(&*backend.fs, backend.kind, ring_mode, counters_at_start, started, stalls, lane_busy_ns, lane_idle_ns, lane_rounds_work, lane_rounds_idle, lane_rx_errors, lane_tx_failed, &io_enters);
            eprintln!("snode: detach_lane failed: {e}");
            std::process::exit(1);
        }
    }

    // Durable before the goodbye: the group-commit flush point,
    // then the strongest sync the backend offers (MemFs: nothing).
    // The stats line (stdout's second line) follows the flush on
    // both paths -- its device numbers are only complete once every
    // shutdown submission has landed, which the flush + sync (on
    // either outcome) has already waited out.
    match shutdown_flush_and_sync(&*backend.fs) {
        Ok(()) => {
            emit_stats_line(&*backend.fs, backend.kind, ring_mode, counters_at_start, started, stalls, lane_busy_ns, lane_idle_ns, lane_rounds_work, lane_rounds_idle, lane_rx_errors, lane_tx_failed, &io_enters);
            drop(backend);
            obs.shutdown("snode stopped");
            eprintln!("stopped");
        }
        Err(e) => {
            // Best effort: report the run's numbers even though the
            // durability barrier failed.
            emit_stats_line(&*backend.fs, backend.kind, ring_mode, counters_at_start, started, stalls, lane_busy_ns, lane_idle_ns, lane_rounds_work, lane_rounds_idle, lane_rx_errors, lane_tx_failed, &io_enters);
            drop(backend);
            obs.shutdown("snode stopped with flush error");
            eprintln!("snode: shutdown flush/sync failed: {e}");
            std::process::exit(1);
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn run_cnode_control_loop(
    anchor_path: PathBuf,
    node_id: u64,
    rack: String,
    bind_ip: String,
    udp_port: u16,
    _local_addr: SocketAddr,
    lanes: u32,
    initial_epoch: u64,
    real_caps: Option<(diskio::DeviceClass, u64, u16, u64)>,
    rdma_caps: Option<cnode::RdmaCaps>,
    shared_epoch: Option<Arc<std::sync::atomic::AtomicU64>>,
    shared_pool_pgs: Option<Arc<snode::cluster_caps::SharedPoolPgTable>>,
    stop: Arc<AtomicBool>,
) {
    use cnode::map::{DeviceRecord, DeviceState, DriveCaps, FailureDomain};
    use cnode::wire::Anchor;
    use diskio::DeviceClass;
    use morze_cnode_client::CnodeClient;

    let anchor = match Anchor::load(&anchor_path) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("snode-cnode-ctrl: failed to load anchor {}: {e}", anchor_path.display());
            return;
        }
    };
    let mut backoff_ms: u64 = 100;
    let mut client = loop {
        match CnodeClient::from_anchor(&anchor) {
            Ok(c) => break c,
            Err(e) => {
                eprintln!(
                    "snode-cnode-ctrl: failed to connect to cnode: {e}; retrying in {backoff_ms}ms"
                );
                let mut waited = 0u64;
                while waited < backoff_ms {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let step = (backoff_ms - waited).min(100);
                    std::thread::sleep(std::time::Duration::from_millis(step));
                    waited += step;
                }
                backoff_ms = (backoff_ms.saturating_mul(2)).min(5_000);
            }
        }
    };

    let served_lanes = lanes.clamp(1, u8::MAX as u32);
    let (device_class, alloc_unit_bytes, shard_count, capacity_bytes) =
        real_caps.unwrap_or((
            DeviceClass::Nvme,
            16 * 1024 * 1024,
            served_lanes as u16,
            1024 * 1024 * 1024,
        ));
    let device = DeviceRecord {
        device_id: node_id.saturating_mul(1000).saturating_add(1),
        udp_port,
        caps: DriveCaps {
            device_class,
            alloc_unit_bytes,
            lanes: served_lanes as u8,
        },
        shard_count,
        capacity_bytes,
        used_bytes: 0,
        state: DeviceState::In,
        rdma: rdma_caps,
    };
    let failure_domain = FailureDomain(vec![
        ("rack".to_string(), rack),
        ("host".to_string(), node_id.to_string()),
    ]);
    let mut last_installed_epoch = initial_epoch;
    let mut pgs_synced_epoch: Option<u64> = None;
    let sync_pool_pgs = |client: &mut CnodeClient, ep: u64, synced: &mut Option<u64>| {
        if let Some(pool_pgs) = &shared_pool_pgs {
            if *synced != Some(ep) {
                match client.get_map(0) {
                    Ok(map) => {
                        pool_pgs.publish_cluster_map(&map);
                        *synced = Some(ep);
                    }
                    Err(e) => {
                        eprintln!("snode: cnode get_map(0) failed at epoch {ep}: {e}");
                    }
                }
            }
        }
    };
    let publish_epoch =
        |client: &mut CnodeClient, ep: u64, last: &mut u64, synced: &mut Option<u64>| {
            if ep > *last {
                sync_pool_pgs(client, ep, synced);
                if let Some(shared) = &shared_epoch {
                    shared.fetch_max(ep, Ordering::Release);
                }
                *last = ep;
            } else {
                sync_pool_pgs(client, *last, synced);
            }
        };
    let mut registered = false;
    if let Ok(ep) = client.register_node(
        node_id,
        bind_ip.clone(),
        failure_domain.clone(),
        vec![device.clone()],
        now_ms().saturating_add(10_000),
    ) {
        registered = true;
        publish_epoch(&mut client, ep, &mut last_installed_epoch, &mut pgs_synced_epoch);
    }

    while !stop.load(Ordering::Relaxed) {
        for _ in 0..20 {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let lease_until_ms = now_ms().saturating_add(10_000);
        if !registered {
            if let Ok(ep) = client.register_node(
                node_id,
                bind_ip.clone(),
                failure_domain.clone(),
                vec![device.clone()],
                lease_until_ms,
            ) {
                registered = true;
                publish_epoch(&mut client, ep, &mut last_installed_epoch, &mut pgs_synced_epoch);
            }
        } else {
            match client.heartbeat(node_id, lease_until_ms, Vec::new()) {
                Ok(ep) => {
                    publish_epoch(&mut client, ep, &mut last_installed_epoch, &mut pgs_synced_epoch);
                }
                Err(_) => {
                    registered = false;
                    if let Ok(ep) = client.register_node(
                        node_id,
                        bind_ip.clone(),
                        failure_domain.clone(),
                        vec![device.clone()],
                        lease_until_ms,
                    ) {
                        registered = true;
                        publish_epoch(&mut client, ep, &mut last_installed_epoch, &mut pgs_synced_epoch);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        std::iter::once("snode".to_string())
            .chain(list.iter().map(|s| s.to_string()))
            .collect()
    }

    #[test]
    fn ready_line_is_exact_json() {
        assert_eq!(
            ready_line("127.0.0.1:4242", "mem", "mem", 65536, true, 4321),
            "ready {\"bind\":\"127.0.0.1:4242\",\"backend\":\"mem\",\"flush\":\"mem\",\"mtu\":65536,\"verify_read_crc\":true,\"pid\":4321}"
        );
        // Device backend with no flush barrier, gate off: same shape,
        // numbers and booleans bare.
        assert_eq!(
            ready_line("10.0.0.1:0", "device", "none", 9000, false, 1),
            "ready {\"bind\":\"10.0.0.1:0\",\"backend\":\"device\",\"flush\":\"none\",\"mtu\":9000,\"verify_read_crc\":false,\"pid\":1}"
        );
    }

    #[test]
    fn verify_read_crc_flag_parses() {
        // Default on (REVIEW.md R13); both spellings parse; the
        // last flag on the command line wins.
        let (cfg, _, _) = parse_args(&args(&["--mem"])).unwrap();
        assert!(cfg.verify_on_read, "verify_read_crc must default on");
        let (cfg, _, _) = parse_args(&args(&["--mem", "--no-verify-read-crc"])).unwrap();
        assert!(!cfg.verify_on_read);
        let (cfg, _, _) = parse_args(&args(&["--no-verify-read-crc", "--verify-read-crc"])).unwrap();
        assert!(cfg.verify_on_read);
        let (cfg, _, _) = parse_args(&args(&["--verify-read-crc", "--no-verify-read-crc"])).unwrap();
        assert!(!cfg.verify_on_read);
    }

    #[test]
    fn stats_line_is_exact_json() {
        let dev = IoCounters {
            dev_writes: 4,
            dev_write_bytes: 20480,
            dev_reads: 3,
            dev_read_bytes: 12288,
            dev_syncs: 2,
        };
        let line = stats_line("device", "lane", 80, 1310720, 80, 1310720, dev, 0, 0, 1234.5, 1_600_000, 3_200_000, 400, 600, 3, 2, "");
        assert!(line.starts_with("stats {\"backend\":\"device\""), "{line}");
        let v: serde_json::Value = serde_json::from_str(line.strip_prefix("stats ").unwrap()).unwrap();
        assert_eq!(v["backend"], "device");
        assert_eq!(v["ring"], "lane");
        assert_eq!(v["puts"], 80);
        assert_eq!(v["put_bytes"], 1310720);
        assert_eq!(v["gets"], 80);
        assert_eq!(v["get_bytes"], 1310720);
        assert_eq!(v["dev_writes"], 4);
        assert_eq!(v["dev_write_bytes"], 20480);
        assert_eq!(v["dev_reads"], 3);
        assert_eq!(v["dev_read_bytes"], 12288);
        assert_eq!(v["dev_syncs"], 2);
        assert_eq!(v["attached_refusals"], 0);
        assert_eq!(v["stalls"], 0);
        assert_eq!(v["uptime_ms"], 1234.5);
        assert_eq!(v["lane_busy_us_per_op"], 10.0);
        assert_eq!(v["lane_idle_pct"], 66.67);
        assert_eq!(v["rounds_with_work"], 400);
        assert_eq!(v["rounds_idle"], 600);
        assert_eq!(v["rx_errors"], 3);
        assert_eq!(v["tx_failed"], 2);
        assert!(v.get("io_enters").is_none());

        // A backend with no tracked metrics: zeros, same shape, no missing keys.
        let line = stats_line("mem", "owned", 0, 0, 0, 0, IoCounters::default(), 0, 0, 0.0, 0, 0, 0, 0, 0, 0, "");
        assert!(line.starts_with("stats {\"backend\":\"mem\""), "{line}");
        let v: serde_json::Value = serde_json::from_str(line.strip_prefix("stats ").unwrap()).unwrap();
        assert_eq!(v["puts"], 0);
        assert_eq!(v["uptime_ms"], 0.0);
        assert_eq!(v["lane_busy_us_per_op"], 0.0);
        assert_eq!(v["lane_idle_pct"], 0.0);
        assert_eq!(v["rx_errors"], 0);
        assert_eq!(v["tx_failed"], 0);
        assert!(v.get("io_enters").is_none());

        // With an enter census the field rides the line as valid JSON.
        let line = stats_line("mem", "owned", 0, 0, 0, 0, IoCounters::default(), 0, 0, 0.0, 0, 0, 0, 0, 0, 0, "{\"sites\":{},\"cqes\":1}");
        let v: serde_json::Value = serde_json::from_str(line.strip_prefix("stats ").unwrap()).unwrap();
        assert_eq!(v["io_enters"], serde_json::json!({"sites": {}, "cqes": 1}));
    }

    #[test]
    fn mem_flag_selects_the_mem_backend() {
        let (cfg, mtu, bearer) = parse_args(&args(&["--mem"])).unwrap();
        assert!(matches!(cfg.backend, BackendConfig::Mem));
        // The other defaults stay untouched.
        assert_eq!(cfg.port, 0);
        assert_eq!(cfg.qd, 1024);
        assert!(cfg.pipelined);
        assert!(!cfg.trace, "--trace must default off");
        assert_eq!(mtu, None, "--mtu must default off (discover)");
        assert_eq!(bearer, BearerKind::Udp, "--bearer must default to udp");
    }

    #[test]
    fn bind_ip_flag_parses_and_validates() {
        let (cfg, _, _) = parse_args(&args(&["--mem", "--bind-ip", "127.0.0.1"])).unwrap();
        assert_eq!(cfg.bind_ip, "127.0.0.1");
        let (cfg, _, _) = parse_args(&args(&["--mem", "--bind-ip", "::1"])).unwrap();
        assert_eq!(cfg.bind_ip, "::1");
        for bad in ["not-an-ip", "999.0.0.1", "127.0.0.1:4242", ""] {
            let err = match parse_args(&args(&["--mem", "--bind-ip", bad])) {
                Err(e) => e,
                Ok(_) => panic!("--bind-ip {bad:?} must be rejected"),
            };
            assert!(err.contains("--bind-ip"), "{err}");
        }
    }

    #[test]
    fn mtu_flag_parses_and_range_checks() {
        let (_, mtu, _) = parse_args(&args(&["--mem", "--mtu", "9000"])).unwrap();
        assert_eq!(mtu, Some(9000));
        // The range is `Session::set_path_mtu`'s: 1280 (IPv6 minimum)
        // to the loopback MTU.
        for bad in ["1279", "65537", "0", "abc"] {
            let err = match parse_args(&args(&["--mem", "--mtu", bad])) {
                Err(e) => e,
                Ok(_) => panic!("--mtu {bad} must be rejected"),
            };
            assert!(err.contains("--mtu"), "{err}");
        }
    }

    #[test]
    fn trace_flag_parses() {
        let (cfg, _, _) = parse_args(&args(&["--mem", "--trace"])).unwrap();
        assert!(cfg.trace);
        let (cfg, _, _) = parse_args(&args(&["--trace", "--mem"])).unwrap();
        assert!(cfg.trace);
    }

    #[test]
    fn bearer_flag_parses_and_validates() {
        let (_, _, b) = parse_args(&args(&["--mem"])).unwrap();
        assert_eq!(b, BearerKind::Udp);
        let (_, _, b) = parse_args(&args(&["--mem", "--bearer", "udp"])).unwrap();
        assert_eq!(b, BearerKind::Udp);
        let (_, _, b) = parse_args(&args(&["--mem", "--bearer", "afxdp"])).unwrap();
        assert_eq!(b, BearerKind::AfXdp);
        let err = match parse_args(&args(&["--mem", "--bearer", "rdma"])) {
            Err(e) => e,
            Ok(_) => panic!("bad --bearer must be rejected"),
        };
        assert!(err.contains("--bearer"), "{err}");
        let err = match parse_args(&args(&["--mem", "--bearer"])) {
            Err(e) => e,
            Ok(_) => panic!("missing --bearer value must be rejected"),
        };
        assert!(err.contains("--bearer"), "{err}");
    }

    #[test]
    fn mem_rejects_extent_device_and_shared_hdd_in_any_order() {
        for argv in [
            args(&["--mem", "--device", "/tmp/x.img"]),
            args(&["--device", "/tmp/x.img", "--mem"]),
            args(&["--mem", "--shared-hdd", "/tmp/a.img"]),
            args(&["--shared-hdd", "/tmp/a.img", "--mem"]),
        ] {
            let err = match parse_args(&argv) {
                Err(e) => e,
                Ok(_) => panic!("must be rejected: {argv:?}"),
            };
            assert!(err.contains("cannot be combined"), "{err}");
        }
    }

    #[test]
    fn no_backend_flag_defaults_to_mem() {
        let (cfg, _, _) = parse_args(&args(&[])).unwrap();
        assert!(matches!(cfg.backend, BackendConfig::Mem));
    }

    #[test]
    fn legacy_flags_are_rejected() {
        for argv in [
            args(&["--dir", "/tmp/x"]),
            args(&["--extent-device", "/tmp/x.img"]),
            args(&["--segment-size", "1048576"]),
            args(&["--pipelined"]),
            args(&["--sync"]),
        ] {
            assert!(
                parse_args(&argv).is_err(),
                "legacy flag must be rejected: {argv:?}"
            );
        }
    }

    #[test]
    fn device_flush_durable_and_commit_ms_parse() {
        let cli = Cli::try_parse_from(args(&[
            "--device",
            "/tmp/x.img",
            "--device-flush",
            "durable",
        ]))
        .unwrap();
        assert_eq!(cli.device_flush, DeviceFlushArg::Durable);
        assert_eq!(cli.durable_commit_ms, 2);

        // Flag order independence: --durable-commit-ms before or after --device-flush durable.
        for argv in [
            args(&[
                "--device",
                "/tmp/x.img",
                "--device-flush",
                "durable",
                "--durable-commit-ms",
                "5",
            ]),
            args(&[
                "--device",
                "/tmp/x.img",
                "--durable-commit-ms",
                "5",
                "--device-flush",
                "durable",
            ]),
        ] {
            let cli = Cli::try_parse_from(argv).unwrap();
            assert_eq!(cli.device_flush, DeviceFlushArg::Durable);
            assert_eq!(cli.durable_commit_ms, 5);
        }

        let err = Cli::try_parse_from(args(&[
            "--device",
            "/tmp/x.img",
            "--device-flush",
            "durable",
            "--durable-commit-ms",
            "abc",
        ]))
        .unwrap_err()
        .to_string();
        assert!(err.contains("--durable-commit-ms"), "{err}");
    }
}
