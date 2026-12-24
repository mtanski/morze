//! snode daemon: reactor (io_uring) :: UDP/AF_XDP :: shinkansen.
//!
//! Unified single-lane and multi-lane startup (`--lanes K`, `K >= 1`).
//! Backends:
//!   --mem              in-memory store (MemFs)
//!   --dir <path>       directory-backed store (TestFs, requires --lanes 1)
//!   --device <path>    sharded fixed-unit MZEX extent store (ExtentFs, --lanes K)
//!
//! Stdout emits two machine-readable lines: `ready {...}` at startup (after
//! every lane has attached) and `stats {...}` at shutdown. Human diagnostics
//! go to stderr. SIGINT/SIGTERM trigger graceful shutdown; SIGUSR1 dumps the
//! trace ring to stderr when `--trace` is active.

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::env;
use std::io::Write as _;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use clap::{ArgAction, Parser, ValueEnum};
use diskio::device::IoCounters;
use diskio::FlushPolicy;
use morze_logging::{
    LaneLogger, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE,
};
use morze_metrics::{MetricsRegistry, MetricsServer, MetricsServerConfig, OffLaneRuntime};
use serde::Serialize;
use shinkansen::bearer::{
    raise_memlock, AfXdpBearer, BatchIoUring, Bearer, Capabilities, OwnedRecv, RecycleQueue,
    UmemConfig,
};
use shinkansen::reactor::trace::{Ev, TraceRing};
use snode::device_guard::lock_and_validate_extent_device;
use snode::{
    FsBackend, Lane, LaneConfig, MemFs, TestFs, SNODE_COUNTER_DEFS, SNODE_GAUGE_DEFS,
    SNODE_GAUGE_LANES, SNODE_GAUGE_READY, SNODE_GAUGE_UPTIME_S,
};

const AFTER_HELP: &str = "\
--trace environment:
  SNODE_TRACE_POW2     ring capacity 2^N records (default 16 = 65,536 records = 2 MiB; valid 8..=24)
  SNODE_TRACE_RID      zoom: record only this chunk id -- first 8 bytes as 16 hex chars, id byte order
  SNODE_TRACE_DUMP     file for the graceful-shutdown dump (default: stderr)

other environment:
  SNODE_VERIFY_READ_CRC
                       1/true/on or 0/false/off (default on): read-path payload CRC gate
  MORZE_AUTH_TOKEN     optional shared auth token for session Hello handshake and /debug/* endpoints";

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum BearerKind {
    Udp,
    #[value(name = "afxdp")]
    AfXdp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum DeviceFlushArg {
    Delayed,
    Fsync,
    None,
    Durable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum LogFormatArg {
    Text,
    Json,
}

fn parse_bind_ip(s: &str) -> Result<String, String> {
    s.parse::<IpAddr>()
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
    about = "reactor (io_uring) :: UDP/AF_XDP :: shinkansen storage node",
    after_help = AFTER_HELP,
)]
struct Cli {
    /// UDP port to bind (default 0: ephemeral)
    #[arg(long, default_value_t = 0)]
    port: u16,

    /// Local bind IP address
    #[arg(long, default_value = "127.0.0.1", value_parser = parse_bind_ip)]
    bind_ip: String,

    /// Packet bearer: udp (BatchIoUring, default) or afxdp (AF_XDP)
    #[arg(long, value_enum, default_value_t = BearerKind::Udp)]
    bearer: BearerKind,

    /// In-memory backend, no persistence
    #[arg(long)]
    mem: bool,

    /// Directory-backed chunk store (requires --lanes 1)
    #[arg(long)]
    dir: Option<PathBuf>,

    /// Sharded fixed-unit extent store image or block device (MZEX)
    #[arg(long = "device")]
    extent_device: Option<PathBuf>,

    /// Number of serving lanes (1, 2, 4, 8, or 16)
    #[arg(long, default_value_t = 1)]
    lanes: usize,

    /// Per-lane UDP/AF_XDP RX buffer ring size (defaults to 4096 at <=9000 MTU, 512 on 64 KiB loopback)
    #[arg(long)]
    rx_buffers: Option<usize>,

    /// Per-lane packed-write staging buffer size in KiB (default 2048 = 2 MiB)
    #[arg(long, default_value_t = 2048)]
    staging_buf_kb: usize,

    /// Installed ClusterMap epoch for write fencing (defaults to 0, or FENCE_UNINITIALIZED with --cnode-anchor)
    #[arg(long)]
    map_epoch: Option<u64>,

    /// Optional cnode anchor JSON path enabling off-lane registration & epoch sync
    #[arg(long)]
    cnode_anchor: Option<PathBuf>,

    /// Node ID advertised to cnode when --cnode-anchor is set
    #[arg(long, default_value_t = 1)]
    node_id: u64,

    /// Rack failure-domain label advertised to cnode when --cnode-anchor is set
    #[arg(long, default_value = "rack-0")]
    rack: String,

    /// Optional RDMA verbs device name (e.g. mlx5_0, rxe0) enabling the lane RDMA data plane
    #[arg(long)]
    rdma_dev: Option<String>,

    /// Optional RoCEv2/IB GID index (defaults to sysfs auto-discovery for --bind-ip)
    #[arg(long)]
    rdma_gid_index: Option<u8>,

    /// Optional RDMA port number (default 1, must be >= 1, requires --rdma-dev)
    #[arg(long)]
    rdma_port: Option<u8>,

    /// Optional netdev name to filter RoCEv2 GID auto-discovery (requires --rdma-dev)
    #[arg(long)]
    rdma_netdev: Option<String>,

    /// Sync policy for device writes
    #[arg(long, value_enum, default_value_t = DeviceFlushArg::Delayed)]
    device_flush: DeviceFlushArg,

    /// Group-commit timer in ms for --device-flush durable
    #[arg(long, default_value_t = 2)]
    durable_commit_ms: u64,

    /// Maximum sync window in ms for --device-flush delayed
    #[arg(long, default_value_t = 50)]
    delayed_sync_ms: u64,

    /// Record op diagnostics in the in-memory lane event ring
    #[arg(long)]
    trace: bool,

    /// Collect lane timing profile counters
    #[arg(long)]
    profile: bool,

    /// Verify each record's payload CRC on read (default on)
    #[arg(
        long = "verify-on-read",
        alias = "verify-read-crc",
        action = ArgAction::SetTrue,
        overrides_with = "no_verify_read_crc"
    )]
    verify_on_read: bool,

    /// Skip the read-path payload CRC check
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "verify_on_read")]
    no_verify_read_crc: bool,

    /// Optional expected peer address (for diagnostics)
    #[arg(long)]
    peer: Option<SocketAddr>,

    /// Outstanding small-RPC hard ceiling per session
    #[arg(long, default_value_t = 1024, value_parser = parse_qd)]
    qd: usize,

    /// Path MTU override (1280..=65536)
    #[arg(long, value_parser = parse_mtu)]
    mtu: Option<u32>,

    /// Optional shared auth token for session handshake and /debug/* HTTP endpoints
    #[arg(long, env = "MORZE_AUTH_TOKEN")]
    auth_token: Option<String>,

    /// Optional HTTP bind address for Prometheus `/metrics` and `/debug/*`
    #[arg(long = "metrics-bind", alias = "http-bind")]
    metrics_bind: Option<SocketAddr>,

    /// Emit per-lane Prometheus series by default on `/metrics`
    #[arg(long, default_value_t = false)]
    metrics_per_lane: bool,

    /// Optional PEM certificate chain enabling HTTPS on `--metrics-bind`
    #[arg(long)]
    http_tls_cert: Option<PathBuf>,

    /// Optional PEM private key enabling HTTPS on `--metrics-bind`
    #[arg(long)]
    http_tls_key: Option<PathBuf>,

    /// Optional PEM client CA bundle enabling mTLS on `--metrics-bind`
    #[arg(long)]
    http_tls_client_ca: Option<PathBuf>,

    /// Structured log level: off, error, warn, info, debug, or trace
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Structured log output format: text or json
    #[arg(long, value_enum, default_value_t = LogFormatArg::Text)]
    log_format: LogFormatArg,

    /// Optional log file path (defaults to stderr)
    #[arg(long)]
    log_file: Option<PathBuf>,
}

enum SelectedBackend {
    Mem,
    Dir(PathBuf),
    Extent(PathBuf),
}

struct ResolvedConfig {
    bind_ip: IpAddr,
    port: u16,
    bearer: BearerKind,
    backend: SelectedBackend,
    lanes: usize,
    rx_buffers: Option<usize>,
    staging_buf_kb: usize,
    map_epoch: u64,
    cnode_anchor: Option<morze_cnode_proto::wire::Anchor>,
    node_id: u64,
    rack: String,
    rdma_dev: Option<String>,
    rdma_gid_index: Option<u8>,
    rdma_port: u8,
    rdma_netdev: Option<String>,
    flush_policy: FlushPolicy,
    flush_label: &'static str,
    trace: bool,
    profile: bool,
    verify_on_read: bool,
    peer: Option<SocketAddr>,
    qd: usize,
    mtu: Option<u32>,
    auth_token: Option<String>,
    metrics_bind: Option<SocketAddr>,
    metrics_per_lane: bool,
    http_tls_cert: Option<PathBuf>,
    http_tls_key: Option<PathBuf>,
    http_tls_client_ca: Option<PathBuf>,
    log_level: String,
    log_format: LogFormat,
    log_file: Option<PathBuf>,
}

fn resolve_verify_on_read(verify_flag: bool, no_verify_flag: bool) -> Result<bool, String> {
    if verify_flag {
        return Ok(true);
    }
    if no_verify_flag {
        return Ok(false);
    }
    match env::var("SNODE_VERIFY_READ_CRC") {
        Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "on" => Ok(true),
            "0" | "false" | "off" => Ok(false),
            _ => Err(format!(
                "bad SNODE_VERIFY_READ_CRC {v:?}: want 1/true/on or 0/false/off"
            )),
        },
        Err(_) => Ok(true),
    }
}

fn resolve_cli(cli: Cli) -> Result<ResolvedConfig, String> {
    let bind_ip: IpAddr = cli
        .bind_ip
        .parse()
        .map_err(|e| format!("bad --bind-ip {:?}: {e}", cli.bind_ip))?;
    shinkansen::bearer::reuseport_bpf::validate_lane_count(cli.lanes)
        .map_err(|e| format!("invalid --lanes {}: {e}", cli.lanes))?;

    let backend_count = usize::from(cli.mem)
        + usize::from(cli.dir.is_some())
        + usize::from(cli.extent_device.is_some());
    if backend_count > 1 {
        return Err("--mem, --dir, and --device are mutually exclusive".to_string());
    }
    let backend = if let Some(path) = cli.extent_device {
        SelectedBackend::Extent(path)
    } else if let Some(dir) = cli.dir {
        if cli.lanes != 1 {
            return Err(format!("--dir requires --lanes 1, got {}", cli.lanes));
        }
        SelectedBackend::Dir(dir)
    } else {
        SelectedBackend::Mem
    };

    if cli.bearer == BearerKind::AfXdp && cli.port == 0 {
        return Err("--bearer afxdp requires an explicit non-zero --port".to_string());
    }

    let verify_on_read = resolve_verify_on_read(cli.verify_on_read, cli.no_verify_read_crc)?;
    let (flush_policy, flush_label) = match &backend {
        SelectedBackend::Mem => (FlushPolicy::None, "mem"),
        SelectedBackend::Dir(_) => (FlushPolicy::None, "dir-unsynced"),
        SelectedBackend::Extent(_) => match cli.device_flush {
            DeviceFlushArg::Delayed => (
                FlushPolicy::Delayed {
                    max_ms: cli.delayed_sync_ms,
                },
                "delayed",
            ),
            DeviceFlushArg::Fsync => (FlushPolicy::Fsync, "fsync"),
            DeviceFlushArg::None => (FlushPolicy::None, "none"),
            DeviceFlushArg::Durable => (
                FlushPolicy::Durable {
                    commit_ms: cli.durable_commit_ms,
                },
                "durable",
            ),
        },
    };

    let cnode_anchor = match cli.cnode_anchor {
        Some(ref path) => Some(
            morze_cnode_proto::wire::Anchor::load(path)
                .map_err(|e| format!("failed to load --cnode-anchor {}: {e}", path.display()))?,
        ),
        None => None,
    };
    let map_epoch = cli.map_epoch.unwrap_or_else(|| {
        if cnode_anchor.is_some() {
            snode::cluster_caps::FENCE_UNINITIALIZED
        } else {
            0
        }
    });
    let auth_token = cli
        .auth_token
        .filter(|t| !t.is_empty())
        .or_else(|| cnode_anchor.as_ref().and_then(|a| a.auth_token.clone()).filter(|t| !t.is_empty()));
    if let Some(ref tok) = auth_token {
        if tok.len() > shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES {
            return Err(format!(
                "--auth-token exceeds {} bytes",
                shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES
            ));
        }
    }

    let log_format = match cli.log_format {
        LogFormatArg::Text => LogFormat::Kv,
        LogFormatArg::Json => LogFormat::Json,
    };

    if cli.http_tls_cert.is_some() != cli.http_tls_key.is_some() {
        return Err("--http-tls-cert and --http-tls-key must both be provided".to_string());
    }
    if cli.http_tls_client_ca.is_some() && cli.http_tls_cert.is_none() {
        return Err("--http-tls-client-ca requires --http-tls-cert and --http-tls-key".to_string());
    }
    let rdma_port = snode::rdma_lane::validate_rdma_args(cli.rdma_dev.as_deref(), cli.rdma_port, cli.rdma_gid_index, cli.rdma_netdev.as_deref())?;

    Ok(ResolvedConfig {
        bind_ip,
        port: cli.port,
        bearer: cli.bearer,
        backend,
        lanes: cli.lanes,
        rx_buffers: cli.rx_buffers,
        staging_buf_kb: cli.staging_buf_kb,
        map_epoch,
        cnode_anchor,
        node_id: cli.node_id,
        rack: cli.rack,
        rdma_dev: cli.rdma_dev,
        rdma_gid_index: cli.rdma_gid_index,
        rdma_port,
        rdma_netdev: cli.rdma_netdev,
        flush_policy,
        flush_label,
        trace: cli.trace,
        profile: cli.profile,
        verify_on_read,
        peer: cli.peer,
        qd: cli.qd,
        mtu: cli.mtu,
        auth_token,
        metrics_bind: cli.metrics_bind,
        metrics_per_lane: cli.metrics_per_lane,
        http_tls_cert: cli.http_tls_cert,
        http_tls_key: cli.http_tls_key,
        http_tls_client_ca: cli.http_tls_client_ca,
        log_level: cli.log_level,
        log_format,
        log_file: cli.log_file,
    })
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn install_signal_handlers(stop: &Arc<AtomicBool>, dump: &Arc<AtomicBool>) {
    for sig in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        if let Err(e) = signal_hook::flag::register(sig, Arc::clone(stop)) {
            eprintln!("snode: cannot install signal handler for signal {sig}: {e}");
            std::process::exit(1);
        }
    }
    if let Err(e) = signal_hook::flag::register(signal_hook::consts::SIGUSR1, Arc::clone(dump)) {
        eprintln!("snode: cannot install signal handler for SIGUSR1: {e}");
        std::process::exit(1);
    }
}

struct Observability {
    registry: Arc<MetricsRegistry>,
    offlane: Option<OffLaneRuntime>,
    metrics_server: Option<MetricsServer>,
    lifecycle_log: Option<LaneLogger>,
    lane_loggers: Vec<Option<LaneLogger>>,
    trace_rings: Vec<Arc<TraceRing>>,
    logger: Option<Arc<LoggerSystem>>,
    started: std::time::Instant,
}

impl Observability {
    fn start(cfg: &ResolvedConfig) -> Result<Self, String> {
        let lane_count = cfg.lanes.max(1);
        let parsed_level = LogLevel::parse_level(&cfg.log_level).ok_or_else(|| {
            format!(
                "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
                cfg.log_level
            )
        })?;
        let log_output = match &cfg.log_file {
            Some(path) => LogOutput::File(path.clone()),
            None => LogOutput::Stderr,
        };
        let (logger_sys, mut all_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: lane_count + 1,
            level: parsed_level,
            format: cfg.log_format,
            output: log_output,
            ..LoggerConfig::default()
        })
        .map_err(|e| format!("failed to start logger: {e}"))?;
        let logger = Arc::new(logger_sys);
        let lifecycle_log = all_loggers.pop().expect("lifecycle logger present");
        let lane_loggers: Vec<Option<LaneLogger>> = all_loggers.into_iter().map(Some).collect();

        let trace_rings: Vec<Arc<TraceRing>> = if cfg.trace {
            (0..lane_count).map(build_trace_ring).collect()
        } else if cfg.metrics_bind.is_some() {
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
        let (offlane, metrics_server) = if let Some(mbind) = cfg.metrics_bind {
            let offlane = OffLaneRuntime::start("snode-offlane")
                .map_err(|e| format!("failed to start off-lane runtime: {e}"))?;
            let log_for_dump = Arc::clone(&logger);
            let rings_for_dump = trace_rings.clone();
            let mut mcfg = MetricsServerConfig::new(mbind);
            mcfg.default_per_lane = cfg.metrics_per_lane;
            mcfg.debug_auth_token = cfg.auth_token.clone();
            mcfg.log_control = Some(logger.control());
            mcfg.runtime = Some(offlane.handle().clone());
            if let (Some(cert), Some(key)) = (&cfg.http_tls_cert, &cfg.http_tls_key) {
                mcfg.set_tls_pem_files(cert, key, cfg.http_tls_client_ca.as_deref())
                    .map_err(|e| format!("failed to configure metrics server TLS: {e}"))?;
            }
            mcfg.debug_logs_fn = Some(Arc::new(move |limit: usize, format: LogFormat| {
                log_for_dump.dump_flight_recorder(limit, format)
            }));
            mcfg.debug_trace_fn = Some(Arc::new(move |limit: usize| {
                snode::format_trace_rings(&rings_for_dump, limit)
            }));
            let srv = MetricsServer::start(Arc::clone(&registry), mcfg)
                .map_err(|e| format!("failed to start metrics server on {mbind}: {e}"))?;
            (Some(offlane), Some(srv))
        } else {
            (None, None)
        };

        Ok(Self {
            registry,
            offlane,
            metrics_server,
            lifecycle_log: Some(lifecycle_log),
            lane_loggers,
            trace_rings,
            logger: Some(logger),
            started: std::time::Instant::now(),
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
            log.info(now_ms().saturating_mul(1000), TAG_LIFECYCLE, 0, 0, 0, 0, msg);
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
            log.info(now_ms().saturating_mul(1000), TAG_LIFECYCLE, 0, 0, 0, 0, msg);
        }
        self.lifecycle_log.take();
        self.lane_loggers.clear();
        if let Some(mut msrv) = self.metrics_server.take() {
            msrv.shutdown();
        }
        if let Some(mut offlane) = self.offlane.take() {
            offlane.shutdown();
        }
        if let Some(logger) = self.logger.take() {
            if let Ok(mut sys) = Arc::try_unwrap(logger) {
                sys.shutdown();
            }
        }
    }
}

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
        let h = hex.trim();
        if h.len() != 16 || !h.bytes().all(|c| c.is_ascii_hexdigit()) {
            eprintln!("snode: bad SNODE_TRACE_RID {hex:?}: want 16 hex chars");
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

fn dump_trace_stderr(t: &TraceRing) {
    for (seq, r) in t.iter() {
        eprintln!("trace: {}", t.format(seq, r));
    }
}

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

struct ConfiguredMtu<B> {
    inner: B,
    mtu: u32,
}

impl<B: Bearer> Bearer for ConfiguredMtu<B> {
    type Peer = B::Peer;
    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize> { self.inner.send(bytes, peer) }
    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> { self.inner.send_batch(batch) }
    fn send_gather(&mut self, peer: &Self::Peer, header: &[u8], body: bytes::Bytes) -> std::io::Result<usize> { self.inner.send_gather(peer, header, body) }
    fn send_gathers(&mut self, peer: &Self::Peer, items: &[(&[u8], bytes::Bytes)]) -> std::io::Result<usize> { self.inner.send_gathers(peer, items) }
    fn submit_tx(&mut self) -> std::io::Result<()> { self.inner.submit_tx() }
    fn deferred_submit(&mut self, on: bool) { self.inner.deferred_submit(on) }
    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>> { self.inner.poll_recv(buf) }
    fn capabilities(&self) -> Capabilities { Capabilities { path_mtu: self.mtu, ..self.inner.capabilities() } }
    fn poll_recv_owned(&mut self) -> std::io::Result<Option<(OwnedRecv, Self::Peer)>> { self.inner.poll_recv_owned() }
    fn recycle_owned(&mut self, h: OwnedRecv) { self.inner.recycle_owned(h) }
    fn frame_recycle_queue(&self) -> Option<RecycleQueue> { self.inner.frame_recycle_queue() }
    fn sent_packets(&self) -> usize { self.inner.sent_packets() }
    fn received_packets(&self) -> usize { self.inner.received_packets() }
    fn gso_stats(&self) -> (usize, usize, usize, usize) { self.inner.gso_stats() }
    fn tx_failed(&self) -> (u64, i32, usize, usize) { self.inner.tx_failed() }
    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) { self.inner.ring_buffers() }
    fn rx_errors(&self) -> (u64, i32) { self.inner.rx_errors() }
    fn rearm_failures(&self) -> (u64, i32) { self.inner.rearm_failures() }
    fn take_mismatch(&self) -> u64 { self.inner.take_mismatch() }
    fn slot_rejections(&self) -> (u64, u64, u64) { self.inner.slot_rejections() }
    fn recv_queue_bytes(&self) -> usize { self.inner.recv_queue_bytes() }
    fn recv_fill_permille(&self) -> u32 { self.inner.recv_fill_permille() }
    fn shared_ring(&self) -> Option<Arc<laneio::Ring>> { self.inner.shared_ring() }
    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> { self.inner.wait_for_completion(cap_us) }
    fn reap_foreign(&mut self) -> std::io::Result<()> { self.inner.reap_foreign() }
    fn metrics(&self) -> [u64; 6] { self.inner.metrics() }
}

#[derive(Serialize)]
struct ReadyLine<'a> {
    bind: &'a str,
    backend: &'a str,
    flush: &'a str,
    lanes: usize,
    mtu: u32,
    verify_read_crc: bool,
    map_epoch: u64,
    pid: u32,
}

#[derive(Serialize)]
struct StatsLine<'a> {
    backend: &'a str,
    ring: &'a str,
    lanes: usize,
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

fn shutdown_flush_and_sync(fs: &dyn FsBackend) -> std::io::Result<()> {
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

struct BackendSetup {
    name: &'static str,
    _dev_lock: Option<snode::device_guard::DeviceLock>,
    mgr: Option<diskio::UnitManagerHandle>,
    fses: Vec<Arc<dyn FsBackend>>,
    real_caps: Option<(diskio::DeviceClass, u64, u16, u64)>,
}

fn setup_backend(cfg: &ResolvedConfig) -> Result<BackendSetup, (i32, String)> {
    match &cfg.backend {
        SelectedBackend::Mem => {
            let fses = (0..cfg.lanes)
                .map(|_| Arc::new(MemFs::new()) as Arc<dyn FsBackend>)
                .collect();
            Ok(BackendSetup {
                name: "mem",
                _dev_lock: None,
                mgr: None,
                fses,
                real_caps: None,
            })
        }
        SelectedBackend::Dir(dir) => {
            let fs = TestFs::new(dir.clone())
                .map_err(|e| (1, format!("cannot open --dir {}: {e}", dir.display())))?;
            Ok(BackendSetup {
                name: "dir",
                _dev_lock: None,
                mgr: None,
                fses: vec![Arc::new(fs) as Arc<dyn FsBackend>],
                real_caps: None,
            })
        }
        SelectedBackend::Extent(extent_path) => {
            let dev_lock = lock_and_validate_extent_device(extent_path, true).map_err(|e| {
                (
                    1,
                    format!(
                        "cannot lock/validate extent device {}: {e}",
                        extent_path.display()
                    ),
                )
            })?;
            let report = diskio::fsck_extent_store(extent_path).map_err(|e| {
                (
                    1,
                    format!("fsck failed on {}: {e}", extent_path.display()),
                )
            })?;
            let sb = &report.superblock;
            let shard_count = sb.shard_count as usize;
            let real_caps = Some((
                snode::cnode_ctrl::device_class_from_u8(sb.device_class),
                sb.alloc_unit_bytes,
                sb.shard_count,
                sb.alloc_unit_bytes.saturating_mul(sb.unit_count as u64),
            ));
            let (mgr, mut stores) =
                diskio::open_lanes(extent_path, cfg.lanes).map_err(|e| {
                    (
                        1,
                        format!(
                            "cannot open extent device {}: {e}",
                            extent_path.display()
                        ),
                    )
                })?;
            let staging_bytes = cfg.staging_buf_kb.saturating_mul(1024);
            for st in &mut stores {
                st.set_flush_policy(cfg.flush_policy);
                st.set_verify_read_crc(cfg.verify_on_read);
                st.set_staging_buf_bytes(staging_bytes).map_err(|e| {
                    (
                        2,
                        format!("invalid --staging-buf-kb {}: {e}", cfg.staging_buf_kb),
                    )
                })?;
            }
            match cfg.flush_policy {
                FlushPolicy::None => eprintln!(
                    "snode: WARNING: --device-flush none disables crash-durability barriers"
                ),
                FlushPolicy::Delayed { max_ms } => eprintln!(
                    "snode: WARNING: --device-flush delayed may lose up to {max_ms} ms of acknowledged writes on crash"
                ),
                FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {}
            }
            eprintln!(
                "snode: extent device {} lanes={} flush_policy={:?} verify_read_crc={}",
                extent_path.display(),
                cfg.lanes,
                cfg.flush_policy,
                cfg.verify_on_read
            );
            let fses = stores
                .into_iter()
                .map(|st| {
                    let efs = snode::extent_fs::ExtentFs::new(st, shard_count);
                    efs.set_verify_read_crc(cfg.verify_on_read);
                    Arc::new(efs) as Arc<dyn FsBackend>
                })
                .collect();
            Ok(BackendSetup {
                name: "extent",
                _dev_lock: Some(dev_lock),
                mgr: Some(mgr),
                fses,
                real_caps,
            })
        }
    }
}

fn spawn_all_lanes(
    cfg: &ResolvedConfig,
    fses: Vec<Arc<dyn FsBackend>>,
    obs: &mut Observability,
    stop: &Arc<AtomicBool>,
    shared_epoch: &Arc<AtomicU64>,
) -> Result<(SocketAddr, u32, Vec<Lane>, Option<morze_cnode_proto::RdmaCaps>), String> {
    let k = cfg.lanes;
    let local = SocketAddr::new(cfg.bind_ip, cfg.port);
    let mtu = cfg.mtu.unwrap_or_else(|| match cfg.bearer {
        BearerKind::Udp => {
            if local.ip().is_loopback() {
                65536
            } else {
                shinkansen::bearer::path_mtu_to(local).unwrap_or(9000)
            }
        }
        BearerKind::AfXdp => 1500,
    });
    let limits = shinkansen::config::Limits {
        max_outstanding_smalls: cfg.qd,
        ..Default::default()
    };
    let server_window_bytes = limits
        .peer_max_streams
        .saturating_mul(shinkansen::config::UNIT_BYTES)
        .min(limits.assembly_bytes_per_peer);
    let requested_floor = if mtu <= 9000 { 4096 } else { limits.rx_buffers };
    let (auto_rx_buffers, slot_bytes) =
        BatchIoUring::rx_sizing_for_path(mtu, requested_floor, server_window_bytes);
    let rx_buffers = cfg.rx_buffers.unwrap_or(auto_rx_buffers).max(64);
    let tx_slots = 512usize;
    let rdma_memlock = if cfg.rdma_dev.is_some() {
        let rdma_cfg = snode::rdma_lane::RdmaLaneConfig::default();
        snode::rdma_lane::rdma_lane_memlock_bytes(
            snode::rdma_lane::attached_read_pool_mib(),
            &rdma_cfg,
        )
        .saturating_mul(k as u64)
    } else {
        0
    };
    let mut rdma_caps: Option<morze_cnode_proto::RdmaCaps> = None;

    let (bound, mtu, lanes) = match cfg.bearer {
        BearerKind::Udp => {
            let mut bearers = Vec::with_capacity(k);
            let b0 = if k == 1 {
                BatchIoUring::bind_with_sizing(local, slot_bytes, rx_buffers, tx_slots)
                    .map_err(|e| format!("cannot bind lane 0 on {local}: {e}"))?
            } else {
                BatchIoUring::bind_with_sizing_reuseport(
                    local,
                    slot_bytes,
                    rx_buffers,
                    tx_slots,
                    k,
                )
                .map_err(|e| format!("cannot bind reuseport lane 0 on {local}: {e}"))?
            };
            let bound = b0.local_addr();
            let _ = b0.enable_pmtudisc();
            bearers.push(b0);
            for lane_id in 1..k {
                let b = BatchIoUring::bind_with_sizing_reuseport(
                    bound,
                    slot_bytes,
                    rx_buffers,
                    tx_slots,
                    k,
                )
                .map_err(|e| format!("cannot bind reuseport lane {lane_id} on {bound}: {e}"))?;
                let _ = b.enable_pmtudisc();
                bearers.push(b);
            }
            if rdma_memlock > 0 {
                raise_memlock(rdma_memlock)
                    .map_err(|e| format!("--rdma-dev memlock setup failed: {e}"))?;
            }
            let mut lanes = Vec::with_capacity(k);
            for (lane_id, (bearer, fs)) in bearers.into_iter().zip(fses).enumerate() {
                let rdma_lane = match cfg.rdma_dev.as_deref() {
                    Some(dev) => {
                        let (l, c) = snode::rdma_lane::build_verbs_lane_for_bearer(dev, cfg.rdma_port, cfg.bind_ip, cfg.rdma_gid_index, cfg.rdma_netdev.as_deref(), &bearer)?;
                        rdma_caps.get_or_insert(c);
                        Some(l)
                    }
                    None => None,
                };
                let lane_cfg = LaneConfig {
                    local: bound,
                    lane: lane_id,
                    lane_count: k,
                    trace: obs.trace_ring(lane_id),
                    limits: limits.clone(),
                    profile: cfg.profile,
                    stop: Arc::clone(stop),
                    initial_map_epoch: cfg.map_epoch,
                    shared_epoch: Some(Arc::clone(shared_epoch)),
                    metrics: Some(obs.lane_writer(lane_id)),
                    logger: obs.take_lane_logger(lane_id),
                    auth_token: cfg.auth_token.as_ref().map(|t| t.as_bytes().to_vec()),
                    rdma_lane,
                };
                let lane = snode::spawn_lane(ConfiguredMtu { inner: bearer, mtu }, fs, lane_cfg)
                    .map_err(|e| format!("failed to spawn lane {lane_id}: {e}"))?;
                lanes.push(lane);
            }
            (bound, mtu, lanes)
        }
        BearerKind::AfXdp => {
            let mut umem_cfg = UmemConfig::default();
            if mtu > 1500 {
                umem_cfg.use_sg = true;
            }
            let fixed_read_bytes = if matches!(cfg.backend, SelectedBackend::Extent(_)) {
                (diskio::device::ATTACHED_FIXED_READ_SLOTS
                    * diskio::device::DEFAULT_FIXED_READ_SLOT_SIZE)
                    .saturating_mul(k) as u64
            } else {
                0
            };
            let required_memlock = (umem_cfg.total_bytes().unwrap_or(0).saturating_mul(k) as u64)
                .saturating_add(fixed_read_bytes)
                .saturating_add(rdma_memlock)
                .saturating_add(16 << 20);
            raise_memlock(required_memlock)
                .map_err(|e| format!("AF_XDP memlock setup failed: {e}"))?;
            let bearers = AfXdpBearer::bind_multilane(local, mtu, k)
                .map_err(|e| format!("cannot bind AF_XDP on {local}: {e}"))?;
            let bound = bearers[0].local_addr();
            let mut lanes = Vec::with_capacity(k);
            for (lane_id, (bearer, fs)) in bearers.into_iter().zip(fses).enumerate() {
                let bearer = ConfiguredMtu { inner: bearer, mtu };
                let rdma_lane = match cfg.rdma_dev.as_deref() {
                    Some(dev) => {
                        let (l, c) = snode::rdma_lane::build_verbs_lane_for_bearer(dev, cfg.rdma_port, cfg.bind_ip, cfg.rdma_gid_index, cfg.rdma_netdev.as_deref(), &bearer)?;
                        rdma_caps.get_or_insert(c);
                        Some(l)
                    }
                    None => None,
                };
                let lane = snode::spawn_lane(
                    bearer,
                    fs,
                    LaneConfig {
                        local: bound,
                        lane: lane_id,
                        lane_count: k,
                        trace: obs.trace_ring(lane_id),
                        limits: limits.clone(),
                        profile: cfg.profile,
                        stop: Arc::clone(stop),
                        initial_map_epoch: cfg.map_epoch,
                        shared_epoch: Some(Arc::clone(shared_epoch)),
                        metrics: Some(obs.lane_writer(lane_id)),
                        logger: obs.take_lane_logger(lane_id),
                        auth_token: cfg.auth_token.as_ref().map(|t| t.as_bytes().to_vec()),
                        rdma_lane,
                    },
                )
                .map_err(|e| format!("failed to spawn AF_XDP lane {lane_id}: {e}"))?;
                lanes.push(lane);
            }
            (bound, mtu, lanes)
        }
    };

    if let Some(peer) = cfg.peer {
        eprintln!("snode: expected peer {peer}");
    }
    Ok((bound, mtu, lanes, rdma_caps))
}

fn sum_io_counters(fses: &[Arc<dyn FsBackend>]) -> IoCounters {
    let mut total = IoCounters {
        dev_writes: 0,
        dev_write_bytes: 0,
        dev_reads: 0,
        dev_read_bytes: 0,
        dev_syncs: 0,
    };
    for fs in fses {
        let c = fs.io_counters();
        total.dev_writes = total.dev_writes.saturating_add(c.dev_writes);
        total.dev_write_bytes = total.dev_write_bytes.saturating_add(c.dev_write_bytes);
        total.dev_reads = total.dev_reads.saturating_add(c.dev_reads);
        total.dev_read_bytes = total.dev_read_bytes.saturating_add(c.dev_read_bytes);
        total.dev_syncs = total.dev_syncs.saturating_add(c.dev_syncs);
    }
    total
}

fn main() {
    let stop = Arc::new(AtomicBool::new(false));
    let dump = Arc::new(AtomicBool::new(false));
    install_signal_handlers(&stop, &dump);

    let cli = Cli::parse();
    let cfg = match resolve_cli(cli) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("snode: {e}");
            std::process::exit(2);
        }
    };

    let mut obs = match Observability::start(&cfg) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("snode: {e}");
            std::process::exit(2);
        }
    };

    let backend = match setup_backend(&cfg) {
        Ok(b) => b,
        Err((code, msg)) => {
            eprintln!("snode: {msg}");
            obs.shutdown("snode backend setup failed");
            std::process::exit(code);
        }
    };
    let _dev_lock = backend._dev_lock;
    let mgr_opt = backend.mgr;
    let shutdown_fses = backend.fses.clone();
    let counters_at_start = sum_io_counters(&shutdown_fses);
    let started = std::time::Instant::now();
    let shared_epoch = Arc::new(AtomicU64::new(cfg.map_epoch));

    let (bound, mtu, lanes, rdma_caps) = match spawn_all_lanes(
        &cfg,
        backend.fses,
        &mut obs,
        &stop,
        &shared_epoch,
    ) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("snode: {e}");
            stop.store(true, Ordering::Release);
            obs.shutdown("snode lane spawn failed");
            std::process::exit(1);
        }
    };

    // Wait for every spawned lane to finish attaching before advertising ready.
    let mut failed = false;
    for (lane_id, lane) in lanes.iter().enumerate() {
        if let Err(e) = lane.wait_until_attached() {
            eprintln!("snode: lane {lane_id} failed to attach: {e}");
            failed = true;
        }
    }
    if failed {
        stop.store(true, Ordering::Release);
        for (lane_id, lane) in lanes.into_iter().enumerate() {
            if lane.handle.join().is_err() {
                eprintln!("snode: lane {lane_id} thread panicked during startup abort");
            }
        }
        drop(shutdown_fses);
        drop(mgr_opt);
        obs.shutdown("snode startup attach failed");
        std::process::exit(1);
    }

    if cfg.map_epoch != snode::cluster_caps::FENCE_UNINITIALIZED {
        obs.mark_ready(cfg.lanes, "snode started");
    } else {
        obs.registry.store_gauge(0, SNODE_GAUGE_READY, 0);
        obs.registry.store_gauge(0, SNODE_GAUGE_LANES, cfg.lanes as u64);
        obs.registry.set_ready(false);
    }
    let cnode_ctrl_handle = cfg.cnode_anchor.clone().and_then(|anchor| {
        snode::cnode_ctrl::spawn_cnode_ctrl(snode::cnode_ctrl::CnodeCtrlConfig {
            anchor,
            node_id: cfg.node_id,
            rack: cfg.rack.clone(),
            bind_ip: cfg.bind_ip.to_string(),
            udp_port: bound.port(),
            lanes: cfg.lanes,
            real_caps: backend.real_caps,
            shared_epoch: Arc::clone(&shared_epoch),
            rdma_caps,
            registry: Arc::clone(&obs.registry),
            stop: Arc::clone(&stop),
        })
        .map_err(|e| eprintln!("snode: failed to spawn cnode control thread: {e}"))
        .ok()
    });
    let ready = ReadyLine {
        bind: &bound.to_string(),
        backend: backend.name,
        flush: cfg.flush_label,
        lanes: cfg.lanes,
        mtu,
        verify_read_crc: cfg.verify_on_read,
        map_epoch: cfg.map_epoch,
        pid: std::process::id(),
    };
    println!(
        "ready {}",
        serde_json::to_string(&ready).expect("serialize ready line")
    );
    let _ = std::io::stdout().flush();

    // Supervise lanes: exit non-zero if any lane exits unexpectedly while serving.
    let mut lane_died = false;
    while !stop.load(Ordering::Relaxed) {
        for (lane_id, lane) in lanes.iter().enumerate() {
            if lane.is_finished() && !stop.load(Ordering::Relaxed) {
                eprintln!(
                    "snode: lane {lane_id} exited unexpectedly while serving; initiating shutdown"
                );
                stop.store(true, Ordering::Release);
                lane_died = true;
                break;
            }
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        if dump.swap(false, Ordering::Relaxed) && cfg.trace {
            for lane_id in 0..cfg.lanes {
                if let Some(t) = obs.trace_ring(lane_id) {
                    dump_trace_stderr(&t);
                }
            }
        }
        obs.update_uptime();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    let mut total_stalls = 0u64;
    let mut total_busy_ns = 0u64;
    let mut total_idle_ns = 0u64;
    let mut total_rounds_work = 0u64;
    let mut total_rounds_idle = 0u64;
    let mut total_rx_errors = 0u64;
    let mut total_tx_failed = 0u64;
    let mut first_census = String::new();
    let mut exit_failed = lane_died;

    for (lane_id, lane) in lanes.into_iter().enumerate() {
        let census_lock = Arc::clone(&lane.census);
        let outcome_lock = Arc::clone(&lane.outcome);
        let stalls = lane.stalls.load(Ordering::Relaxed);
        let busy_ns = lane.busy_ns.load(Ordering::Relaxed);
        let idle_ns = lane.idle_ns.load(Ordering::Relaxed);
        let rounds_work = lane.rounds_with_work.load(Ordering::Relaxed);
        let rounds_idle = lane.rounds_idle.load(Ordering::Relaxed);
        let rx_errors = lane.rx_errors.load(Ordering::Relaxed);
        let tx_failed = lane.tx_failed.load(Ordering::Relaxed);
        if lane.handle.join().is_err() {
            eprintln!("snode: lane {lane_id} thread panicked");
            exit_failed = true;
        }
        if cfg.trace {
            if let Some(t) = obs.trace_ring(lane_id) {
                dump_trace_on_shutdown(&t);
            }
        }
        let c = census_lock.get().cloned().unwrap_or_default();
        if first_census.is_empty() && !c.is_empty() {
            first_census = c;
        }
        total_stalls = total_stalls.saturating_add(stalls);
        total_busy_ns = total_busy_ns.saturating_add(busy_ns);
        total_idle_ns = total_idle_ns.saturating_add(idle_ns);
        total_rounds_work = total_rounds_work.saturating_add(rounds_work);
        total_rounds_idle = total_rounds_idle.saturating_add(rounds_idle);
        total_rx_errors = total_rx_errors.saturating_add(rx_errors);
        total_tx_failed = total_tx_failed.saturating_add(tx_failed);
        if let Some(Err(e)) = outcome_lock.get() {
            eprintln!("snode: lane {lane_id} shutdown failed: {e}");
            exit_failed = true;
        }
    }

    let any_attached = shutdown_fses.iter().any(|fs| fs.lane_attached());
    let ring_mode = if any_attached { "lane" } else { "owned" };
    if first_census.is_empty() {
        if let Some(fs) = shutdown_fses.first() {
            first_census = fs.io_enters_json();
        }
    }

    for (lane_id, fs) in shutdown_fses.iter().enumerate() {
        let was_attached = fs.lane_attached();
        if let Err(e) = fs.detach_lane() {
            if was_attached {
                eprintln!("snode: lane {lane_id} detach_lane failed: {e}");
                exit_failed = true;
            }
        }
        if let Err(e) = shutdown_flush_and_sync(fs.as_ref()) {
            eprintln!("snode: lane {lane_id} flush/sync_all failed: {e}");
            exit_failed = true;
        }
    }

    let now_counters = sum_io_counters(&shutdown_fses);
    let mut puts = 0u64;
    let mut put_bytes = 0u64;
    let mut gets = 0u64;
    let mut get_bytes = 0u64;
    let mut attached_refusals = 0u64;
    for fs in &shutdown_fses {
        let (p, pb, g, gb) = fs.payload_counters();
        puts = puts.saturating_add(p);
        put_bytes = put_bytes.saturating_add(pb);
        gets = gets.saturating_add(g);
        get_bytes = get_bytes.saturating_add(gb);
        attached_refusals = attached_refusals.saturating_add(fs.attached_refusals());
    }
    let ops = gets + puts;
    let lane_busy_us_per_op = if ops > 0 {
        total_busy_ns as f64 / 1000.0 / ops as f64
    } else {
        0.0
    };
    let acc_total = total_busy_ns + total_idle_ns;
    let lane_idle_pct = if acc_total > 0 {
        100.0 * total_idle_ns as f64 / acc_total as f64
    } else {
        0.0
    };
    let io_enters = if first_census.is_empty() {
        None
    } else {
        serde_json::from_str::<serde_json::Value>(&first_census).ok()
    };
    let stats = StatsLine {
        backend: backend.name,
        ring: ring_mode,
        lanes: cfg.lanes,
        puts,
        put_bytes,
        gets,
        get_bytes,
        dev_writes: now_counters.dev_writes.saturating_sub(counters_at_start.dev_writes),
        dev_write_bytes: now_counters
            .dev_write_bytes
            .saturating_sub(counters_at_start.dev_write_bytes),
        dev_reads: now_counters.dev_reads.saturating_sub(counters_at_start.dev_reads),
        dev_read_bytes: now_counters
            .dev_read_bytes
            .saturating_sub(counters_at_start.dev_read_bytes),
        dev_syncs: now_counters.dev_syncs.saturating_sub(counters_at_start.dev_syncs),
        attached_refusals,
        stalls: total_stalls,
        uptime_ms: (started.elapsed().as_secs_f64() * 1000.0 * 1000.0).round() / 1000.0,
        lane_busy_us_per_op: (lane_busy_us_per_op * 1000.0).round() / 1000.0,
        lane_idle_pct: (lane_idle_pct * 100.0).round() / 100.0,
        rounds_with_work: total_rounds_work,
        rounds_idle: total_rounds_idle,
        rx_errors: total_rx_errors,
        tx_failed: total_tx_failed,
        io_enters,
    };
    println!(
        "stats {}",
        serde_json::to_string(&stats).expect("serialize stats line")
    );
    let _ = std::io::stdout().flush();

    drop(shutdown_fses);
    drop(mgr_opt);
    if let Some(h) = cnode_ctrl_handle {
        let _ = h.join();
    }
    if exit_failed {
        obs.shutdown("snode stopped with errors");
        std::process::exit(1);
    }
    obs.shutdown("snode stopped");
    eprintln!("stopped");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(flags: &[&str]) -> Vec<String> {
        let mut v = vec!["snode".to_string()];
        v.extend(flags.iter().map(|s| s.to_string()));
        v
    }

    fn parse(flags: &[&str]) -> Result<ResolvedConfig, String> {
        let cli = Cli::try_parse_from(args(flags)).map_err(|e| e.to_string())?;
        resolve_cli(cli)
    }

    #[test]
    fn removed_flags_are_rejected() {
        for flag in ["--shared-hdd", "--device-mode"] {
            assert!(parse(&["--mem", flag, "x"]).is_err(), "{flag} must be rejected");
        }
    }

    #[test]
    fn rdma_flags_parse_and_validate() {
        let cfg = parse(&["--mem", "--rdma-dev", "mlx5_0"]).unwrap();
        assert_eq!((cfg.rdma_dev.as_deref(), cfg.rdma_gid_index, cfg.rdma_port, cfg.rdma_netdev.as_deref()), (Some("mlx5_0"), None, 1, None));
        let cfg = parse(&["--mem", "--rdma-dev", "rxe0", "--rdma-gid-index", "3", "--rdma-port", "2", "--rdma-netdev", "eth0"]).unwrap();
        assert_eq!((cfg.rdma_dev.as_deref(), cfg.rdma_gid_index, cfg.rdma_port, cfg.rdma_netdev.as_deref()), (Some("rxe0"), Some(3), 2, Some("eth0")));
        for bad in [&["--mem", "--rdma-dev", ""][..], &["--mem", "--rdma-gid-index", "3"], &["--mem", "--rdma-dev", "rxe0", "--rdma-port", "0"], &["--mem", "--rdma-port", "2"], &["--mem", "--rdma-dev", "rxe0", "--rdma-netdev", ""]] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn backend_mutual_exclusion_and_dir_single_lane() {
        assert!(parse(&["--mem", "--device", "/tmp/a.img"]).is_err());
        assert!(parse(&["--mem", "--dir", "/tmp/d"]).is_err());
        assert!(parse(&["--dir", "/tmp/d", "--device", "/tmp/a.img"]).is_err());
        assert!(parse(&["--dir", "/tmp/d", "--lanes", "2"]).is_err());
        let cfg = parse(&["--dir", "/tmp/d", "--lanes", "1", "--device-flush", "durable"]).unwrap();
        assert!(matches!(cfg.backend, SelectedBackend::Dir(_)));
        assert_eq!(cfg.flush_label, "dir-unsynced");
        assert!(matches!(cfg.flush_policy, FlushPolicy::None));
    }

    #[test]
    fn verify_and_auth_flags_parse() {
        let cfg = parse(&["--mem", "--verify-on-read", "--auth-token", "secret"]).unwrap();
        assert!(cfg.verify_on_read);
        assert_eq!(cfg.auth_token.as_deref(), Some("secret"));

        let cfg = parse(&["--mem", "--verify-read-crc", "--http-bind", "127.0.0.1:0"]).unwrap();
        assert!(cfg.verify_on_read);
        assert!(cfg.metrics_bind.is_some());

        let cfg = parse(&["--mem", "--no-verify-read-crc"]).unwrap();
        assert!(!cfg.verify_on_read);
    }

    #[test]
    fn mtu_and_bearer_validation() {
        assert_eq!(parse(&["--mem", "--mtu", "9000"]).unwrap().mtu, Some(9000));
        assert!(parse(&["--mem", "--mtu", "1279"]).is_err());
        assert!(parse(&["--mem", "--bearer", "afxdp"]).is_err());
        let cfg = parse(&["--mem", "--bearer", "afxdp", "--port", "9400"]).unwrap();
        assert_eq!(cfg.bearer, BearerKind::AfXdp);
    }

    #[test]
    fn configured_mtu_preserves_other_capabilities() {
        struct Fake;
        impl Bearer for Fake {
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
        let wrapped = ConfiguredMtu {
            inner: Fake,
            mtu: 1500,
        };
        let caps = wrapped.capabilities();
        assert_eq!(caps.path_mtu, 1500);
        assert_eq!(caps.multi_iovec_gso_seg_max, Some(9000));
        assert!(caps.zero_copy_recv);
        assert_eq!(caps.max_packet, 4096);
    }

    #[test]
    fn standalone_extent_device_accepts_nonzero_pool_id() {
        let path = std::env::temp_dir().join(format!(
            "snode_standalone_pool_{}.img",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let fmt = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 16,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &fmt).expect("format");
        let cfg = parse(&["--device", path.to_str().unwrap(), "--lanes", "1"]).expect("parse");
        assert!(cfg.cnode_anchor.is_none());
        let backend = setup_backend(&cfg).expect("setup_backend");
        let fs = &backend.fses[0];
        let id = 42u128.to_le_bytes();
        let body = b"standalone-pool-payload";
        match fs.submit_pool_put(7, id, 0, body).expect("submit_pool_put") {
            snode::Submit::Done(Ok(())) => {}
            snode::Submit::Refused(code) => panic!("unexpectedly refused with code {code:#x}"),
            _other => panic!("unexpected submit outcome"),
        }
        match fs
            .submit_pool_get_range(7, id, 0, 1024)
            .expect("submit_pool_get_range")
        {
            snode::Submit::Done(Ok(Some(got))) => assert_eq!(&got[..], body),
            _other => panic!("unexpected get outcome"),
        }
        drop(backend);
        let _ = std::fs::remove_file(path);
    }
}
