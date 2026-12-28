//! `rnode` repair and rebalance worker binary.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use cnode::wire::{Anchor, AnchorPeer};
use cnode::{CnodeCommand, KvOp};
use morze_cnode_client::CnodeClient;
use morze_logging::{
    LaneLogger, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE,
};
use morze_metrics::{
    GaugeAgg, GaugeDef, MetricDef, MetricsRegistry, MetricsServer, MetricsServerConfig,
};
use morze_snode_client::SnodeClient;
use rnode::{
    gc_completed_jobs, scan_cluster_map_for_degraded_pgs, worker_key, CnodeRepairCoord,
    RepairCoord, RepairWorker, SnodeRepairStore,
};

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}

const COUNTER_DEFS: &[MetricDef] = &[
    MetricDef::new("ticks_total", "Total repair worker ticks executed."),
    MetricDef::new("jobs_completed_total", "Total repair jobs completed."),
    MetricDef::new("tick_errors_total", "Total repair worker tick errors."),
];
const GAUGE_DEFS: &[GaugeDef] = &[
    GaugeDef::new("ready", "Whether the rnode worker is ready (1 or 0).", GaugeAgg::Max),
    GaugeDef::new("uptime_s", "Worker uptime in seconds.", GaugeAgg::Max),
];
const CTR_TICKS: usize = 0;
const CTR_JOBS_COMPLETED: usize = 1;
const CTR_TICK_ERRORS: usize = 2;
const GAUGE_READY: usize = 0;
const GAUGE_UPTIME_S: usize = 1;

const MAX_BACKOFF_MS: u64 = 30_000;
const GC_INTERVAL_MS: u64 = 60_000;
const COMPLETED_JOB_MAX_AGE_MS: u64 = 300_000;

fn register_worker_heartbeat(
    coord: &mut CnodeRepairCoord,
    worker_id: u64,
    pool_id: u32,
    now: u64,
    lease_ttl_ms: u64,
    lifecycle_log: &mut LaneLogger,
) {
    let lease_key = format!("rnode/leases/worker/{worker_id}");
    if let Err(e) = coord.propose(CnodeCommand::AcquireLease {
        key: lease_key.clone(),
        owner: worker_id,
        lease_until_ms: now.saturating_add(lease_ttl_ms),
        now_ms: now,
    }) {
        lifecycle_log.warn(
            now.saturating_mul(1000),
            TAG_LIFECYCLE,
            0,
            0,
            worker_id as i64,
            pool_id as u64,
            &format!("failed to renew worker lease: {e}"),
        );
    }
    let value = format!(
        r#"{{"worker_id":{worker_id},"pool_id":{pool_id},"last_heartbeat_ms":{now}}}"#
    )
    .into_bytes();
    if let Err(e) = coord.propose(CnodeCommand::KvTxn {
        compares: vec![],
        ops: vec![KvOp::Put {
            key: worker_key(worker_id),
            value,
            lease_key: Some(lease_key),
        }],
    }) {
        lifecycle_log.warn(
            now.saturating_mul(1000),
            TAG_LIFECYCLE,
            0,
            0,
            worker_id as i64,
            pool_id as u64,
            &format!("failed to update worker heartbeat: {e}"),
        );
    }
}

#[derive(Parser, Debug)]
#[command(name = "rnode", about = "morze repair and rebalance worker")]
struct Cli {
    /// Unique worker node ID
    #[arg(long)]
    id: u64,

    /// Path to a cnode anchor JSON file
    #[arg(long, conflicts_with = "cnode_peers")]
    cnode_anchor: Option<PathBuf>,

    /// Comma-separated list of cnode peer addresses (host:port)
    #[arg(long, value_delimiter = ',')]
    cnode_peers: Vec<String>,

    /// Pool ID to repair
    #[arg(long, default_value_t = 1)]
    pool: u32,

    /// Poll interval in milliseconds
    #[arg(long, default_value_t = 1000)]
    poll_ms: u64,

    /// Job lease TTL in milliseconds
    #[arg(long, default_value_t = 30_000)]
    lease_ttl_ms: u64,

    /// Run a single repair tick and exit
    #[arg(long)]
    once: bool,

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
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn load_anchor(cli: &Cli) -> Result<Anchor, String> {
    if let Some(ref path) = cli.cnode_anchor {
        Anchor::load(path).map_err(|e| format!("failed to load anchor '{}': {e}", path.display()))
    } else if !cli.cnode_peers.is_empty() {
        let mut peers = Vec::with_capacity(cli.cnode_peers.len());
        for (idx, addr) in cli.cnode_peers.iter().enumerate() {
            let _: SocketAddr = addr
                .parse()
                .map_err(|e| format!("invalid peer address '{addr}': {e}"))?;
            peers.push(AnchorPeer {
                id: (idx + 1) as u64,
                addr: addr.clone(),
            });
        }
        Ok(Anchor {
            cluster_uuid: 0,
            peers,
            auth_token: None,
        })
    } else {
        Err("either --cnode-anchor <path> or --cnode-peers <addr,...> is required".to_string())
    }
}

fn run(cli: Cli) -> Result<(), String> {
    let parsed_level = LogLevel::parse_level(&cli.log_level).ok_or_else(|| {
        format!(
            "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
            cli.log_level
        )
    })?;
    let log_output = match cli.log_file.clone() {
        Some(path) => LogOutput::File(path),
        None => LogOutput::Stderr,
    };
    let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
        num_lanes: 1,
        level: parsed_level,
        output: log_output,
        ..LoggerConfig::default()
    })
    .map_err(|e| format!("failed to start logger: {e}"))?;
    let logger = Arc::new(logger_sys);
    let mut lifecycle_log = lane_loggers.pop().expect("lifecycle logger present");

    unsafe {
        libc::signal(
            libc::SIGTERM,
            handle_signal as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGINT,
            handle_signal as *const () as libc::sighandler_t,
        );
    }

    let registry = Arc::new(MetricsRegistry::new(
        "rnode",
        COUNTER_DEFS,
        GAUGE_DEFS,
        &[],
        1,
    ));
    let mut metrics_server = if let Some(mbind) = cli.metrics_bind {
        let log_for_dump = Arc::clone(&logger);
        let mut mcfg = MetricsServerConfig::new(mbind);
        mcfg.default_per_lane = cli.metrics_per_lane;
        mcfg.log_control = Some(logger.control());
        mcfg.debug_logs_fn = Some(Arc::new(move |limit: usize, format: LogFormat| {
            log_for_dump.dump_flight_recorder(limit, format)
        }));
        let srv = MetricsServer::start(Arc::clone(&registry), mcfg)
            .map_err(|e| format!("failed to start metrics server on {mbind}: {e}"))?;
        Some(srv)
    } else {
        None
    };

    let anchor = load_anchor(&cli)?;
    let cnode_client = CnodeClient::from_anchor(&anchor)
        .map_err(|e| format!("failed to connect to cnode: {e}"))?;
    let mut coord = CnodeRepairCoord::new(cnode_client)
        .map_err(|e| format!("failed to initialize repair coord: {e}"))?;

    let snode_client = SnodeClient::from_anchor(&anchor)
        .map_err(|e| format!("failed to initialize snode client: {e}"))?;
    let mut store = SnodeRepairStore::new(snode_client, cli.pool);
    let mut worker = RepairWorker::new(cli.id).with_pool(cli.pool).with_ec(true);
    let mut backoff_ms: u64 = 0;
    let mut last_gc_ms: u64 = 0;
    let started = Instant::now();
    let mut ticks_total: u64 = 0;
    let mut jobs_completed_total: u64 = 0;
    let mut tick_errors_total: u64 = 0;

    registry.store_gauge(0, GAUGE_READY, 1);
    registry.set_ready(true);
    lifecycle_log.info(
        now_ms().saturating_mul(1000),
        TAG_LIFECYCLE,
        0,
        0,
        cli.id as i64,
        0,
        "rnode started",
    );

    let mut loop_err: Option<String> = None;
    while !STOP.load(Ordering::Acquire) {
        let now = now_ms();
        ticks_total = ticks_total.wrapping_add(1);
        registry.store_counter(0, CTR_TICKS, ticks_total);
        registry.store_gauge(0, GAUGE_UPTIME_S, started.elapsed().as_secs());
        if let Err(e) = coord.refresh() {
            eprintln!("worker {}: failed to refresh cnode map: {e}", cli.id);
        }
        store.update_from_map(rnode::RepairCoord::get_map(&coord));
        match scan_cluster_map_for_degraded_pgs(&mut coord, now) {
            Ok(jobs) if !jobs.is_empty() => {
                println!(
                    "worker {}: enqueued/escalated {} degraded PG repair job(s)",
                    cli.id,
                    jobs.len()
                );
            }
            Ok(_) => {}
            Err(e) => {
                tick_errors_total = tick_errors_total.wrapping_add(1);
                registry.store_counter(0, CTR_TICK_ERRORS, tick_errors_total);
                eprintln!(
                    "worker {}: failed to scan cluster map for degraded PGs: {e}",
                    cli.id
                );
            }
        }
        register_worker_heartbeat(
            &mut coord,
            cli.id,
            cli.pool,
            now,
            cli.lease_ttl_ms,
            &mut lifecycle_log,
        );

        if now.saturating_sub(last_gc_ms) >= GC_INTERVAL_MS {
            last_gc_ms = now;
            match gc_completed_jobs(&mut coord, COMPLETED_JOB_MAX_AGE_MS, now) {
                Ok(0) => {}
                Ok(n) => println!(
                    "worker {}: garbage-collected {} completed repair jobs",
                    cli.id, n
                ),
                Err(e) => {
                    eprintln!("worker {}: failed to gc completed jobs: {e}", cli.id);
                }
            }
        }

        match worker.tick(now, cli.lease_ttl_ms, &mut coord, &mut store) {
            Ok(Some(job)) => {
                backoff_ms = 0;
                jobs_completed_total = jobs_completed_total.wrapping_add(1);
                registry.store_counter(0, CTR_JOBS_COMPLETED, jobs_completed_total);
                println!(
                    "worker {}: completed job {} (repaired_chunks={})",
                    cli.id, job.job_id, job.repaired_chunks
                );
            }
            Ok(None) => {
                backoff_ms = 0;
                if cli.once {
                    println!("worker {}: no pending repair jobs", cli.id);
                    break;
                }
            }
            Err(e) => {
                tick_errors_total = tick_errors_total.wrapping_add(1);
                registry.store_counter(0, CTR_TICK_ERRORS, tick_errors_total);
                backoff_ms = if backoff_ms == 0 {
                    cli.poll_ms
                } else {
                    backoff_ms.saturating_mul(2).min(MAX_BACKOFF_MS)
                };
                eprintln!(
                    "worker {}: repair tick error (backoff {}ms): {e}",
                    cli.id, backoff_ms
                );
                if cli.once {
                    loop_err = Some(e.to_string());
                    break;
                }
            }
        }

        if cli.once {
            break;
        }
        let sleep_ms = if backoff_ms > 0 {
            backoff_ms
        } else {
            cli.poll_ms
        };
        let deadline = Instant::now() + Duration::from_millis(sleep_ms);
        while !STOP.load(Ordering::Acquire) {
            let now_inst = Instant::now();
            if now_inst >= deadline {
                break;
            }
            std::thread::sleep((deadline - now_inst).min(Duration::from_millis(100)));
        }
    }

    registry.set_ready(false);
    registry.store_gauge(0, GAUGE_READY, 0);
    registry.store_gauge(0, GAUGE_UPTIME_S, started.elapsed().as_secs());
    lifecycle_log.info(
        now_ms().saturating_mul(1000),
        TAG_LIFECYCLE,
        0,
        0,
        cli.id as i64,
        0,
        "rnode stopped",
    );
    drop(lifecycle_log);
    if let Some(mut msrv) = metrics_server.take() {
        msrv.shutdown();
    }
    if let Ok(mut sys) = Arc::try_unwrap(logger) {
        sys.shutdown();
    }

    match loop_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
