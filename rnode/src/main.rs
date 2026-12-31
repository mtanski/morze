//! `rnode` repair and rebalance worker binary.

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use cnode::wire::{Anchor, AnchorPeer};
use cnode::{CnodeCommand, KvOp};
use morze_cli_args::{parse_peer_spec, ENV_AUTH_TOKEN, USAGE_EXIT_CODE};
use morze_cnode_client::CnodeClient;
use morze_logging::{
    LaneLogger, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE,
};
use morze_metrics::{
    GaugeAgg, GaugeDef, MetricDef, MetricsRegistry, MetricsServer, MetricsServerConfig,
};
use morze_snode_client::SnodeClient;
use rnode::{
    gc_completed_jobs, scan_cluster_map_for_degraded_pgs_with_limit, worker_key,
    CnodeRepairCoord, RepairCoord, RepairError, RepairWorker, SnodeRepairStore,
    DEFAULT_MAX_OUT_FRACTION,
};

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}

const COUNTER_DEFS: &[MetricDef] = &[
    MetricDef::new("ticks_total", "Total repair worker ticks executed."),
    MetricDef::new("jobs_completed_total", "Total repair jobs completed."),
    MetricDef::new("tick_errors_total", "Total repair worker tick errors."),
    MetricDef::new(
        "circuit_breaker_trips_total",
        "Total ticks where scanner auto-enqueue halted due to max_out_fraction.",
    ),
];
const GAUGE_DEFS: &[GaugeDef] = &[
    GaugeDef::new(
        "ready",
        "Whether the rnode worker is ready (1 or 0).",
        GaugeAgg::Max,
    ),
    GaugeDef::new("uptime_s", "Worker uptime in seconds.", GaugeAgg::Max),
];
const CTR_TICKS: usize = 0;
const CTR_JOBS_COMPLETED: usize = 1;
const CTR_TICK_ERRORS: usize = 2;
const CTR_CIRCUIT_BREAKER_TRIPS: usize = 3;
const GAUGE_READY: usize = 0;
const GAUGE_UPTIME_S: usize = 1;

const MAX_BACKOFF_MS: u64 = 30_000;
const GC_INTERVAL_MS: u64 = 60_000;
const COMPLETED_JOB_MAX_AGE_MS: u64 = 300_000;

#[derive(Debug)]
enum RunError {
    Usage(String),
    Runtime(String),
}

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
        ttl_ms: lease_ttl_ms,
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
        now_ms: 0,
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

    /// Comma-separated list of cnode peer addresses ([id=]addr,...)
    #[arg(long, value_delimiter = ',')]
    cnode_peers: Vec<String>,

    /// Optional shared cluster auth token (defaults to MORZE_AUTH_TOKEN env var)
    #[arg(long = "auth-token", env = ENV_AUTH_TOKEN)]
    auth_token: Option<String>,

    /// Pool ID to repair
    #[arg(long, default_value_t = 1)]
    pool: u32,

    /// Poll interval in milliseconds
    #[arg(long, default_value_t = 1000)]
    poll_ms: u64,

    /// Job lease TTL in milliseconds
    #[arg(long, default_value_t = 30_000)]
    lease_ttl_ms: u64,

    /// Circuit breaker: halt auto-enqueue if out/down device fraction exceeds this value
    #[arg(long, default_value_t = DEFAULT_MAX_OUT_FRACTION)]
    max_out_fraction: f64,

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

use morze_cnode_client::unix_now_ms as now_ms;

fn load_anchor(cli: &Cli) -> Result<Anchor, RunError> {
    let mut anchor = if let Some(ref path) = cli.cnode_anchor {
        Anchor::load(path)
            .map_err(|e| RunError::Usage(format!("failed to load anchor '{}': {e}", path.display())))?
    } else if !cli.cnode_peers.is_empty() {
        let mut peers = Vec::with_capacity(cli.cnode_peers.len());
        for (idx, raw) in cli.cnode_peers.iter().enumerate() {
            let parsed = parse_peer_spec(raw)
                .map_err(|e| RunError::Usage(format!("invalid --cnode-peers entry: {e}")))?;
            peers.push(AnchorPeer {
                id: parsed.id.unwrap_or((idx + 1) as u64),
                addr: parsed.addr.to_string(),
                raft_secret: None,
            });
        }
        Anchor {
            cluster_uuid: 0,
            peers,
            auth_token: None,
            raft_token: None,
        }
    } else {
        return Err(RunError::Usage(
            "either --cnode-anchor <path> or --cnode-peers <[id=]addr,...> is required"
                .to_string(),
        ));
    };

    if let Some(ref tok) = cli.auth_token {
        if !tok.is_empty() {
            anchor.auth_token = Some(tok.clone());
        }
    }
    Ok(anchor)
}

fn validate_cli(cli: &Cli) -> Result<(), RunError> {
    if !cli.max_out_fraction.is_finite()
        || cli.max_out_fraction <= 0.0
        || cli.max_out_fraction > 1.0
    {
        return Err(RunError::Usage(format!(
            "invalid --max-out-fraction {}: expected finite value in (0.0, 1.0]",
            cli.max_out_fraction
        )));
    }
    if LogLevel::parse_level(&cli.log_level).is_none() {
        return Err(RunError::Usage(format!(
            "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
            cli.log_level
        )));
    }
    Ok(())
}

fn run(cli: Cli) -> Result<(), RunError> {
    validate_cli(&cli)?;
    let parsed_level = LogLevel::parse_level(&cli.log_level).ok_or_else(|| {
        RunError::Usage(format!(
            "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
            cli.log_level
        ))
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
    .map_err(|e| RunError::Runtime(format!("failed to start logger: {e}")))?;
    let logger = Arc::new(logger_sys);
    let mut lifecycle_log = lane_loggers
        .pop()
        .ok_or_else(|| RunError::Runtime("logger started without lifecycle logger".to_string()))?;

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

    let anchor = load_anchor(&cli)?;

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
        mcfg.debug_auth_token = anchor.auth_token.clone().filter(|t| !t.is_empty());
        mcfg.log_control = Some(logger.control());
        mcfg.debug_logs_fn = Some(Arc::new(move |limit: usize, format: LogFormat| {
            log_for_dump.dump_flight_recorder(limit, format)
        }));
        let srv = MetricsServer::start(Arc::clone(&registry), mcfg)
            .map_err(|e| RunError::Runtime(format!("failed to start metrics server on {mbind}: {e}")))?;
        Some(srv)
    } else {
        None
    };

    let cnode_client = CnodeClient::from_anchor(&anchor)
        .map_err(|e| RunError::Runtime(format!("failed to connect to cnode: {e}")))?;
    let mut coord = CnodeRepairCoord::new(cnode_client)
        .map_err(|e| RunError::Runtime(format!("failed to initialize repair coord: {e}")))?;

    let snode_client = SnodeClient::from_anchor(&anchor)
        .map_err(|e| RunError::Runtime(format!("failed to initialize snode client: {e}")))?;
    let mut store = SnodeRepairStore::new(snode_client, cli.pool);
    let mut worker = RepairWorker::new(cli.id).with_pool(cli.pool).with_ec(true);
    let mut backoff_ms: u64 = 0;
    let mut last_gc_ms: u64 = 0;
    let started = Instant::now();
    let mut ticks_total: u64 = 0;
    let mut jobs_completed_total: u64 = 0;
    let mut tick_errors_total: u64 = 0;
    let mut circuit_breaker_trips_total: u64 = 0;

    let mut ready = false;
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
        lifecycle_log.flush_dropped();

        // Fail closed when map refresh fails: never scan or repair against a stale map.
        if let Err(e) = coord.refresh() {
            tick_errors_total = tick_errors_total.wrapping_add(1);
            registry.store_counter(0, CTR_TICK_ERRORS, tick_errors_total);
            backoff_ms = if backoff_ms == 0 {
                cli.poll_ms
            } else {
                backoff_ms.saturating_mul(2).min(MAX_BACKOFF_MS)
            };
            lifecycle_log.warn(
                now.saturating_mul(1000),
                TAG_LIFECYCLE,
                0,
                0,
                cli.id as i64,
                cli.pool as u64,
                &format!("cnode map refresh failed; skipping tick (fail-closed): {e}"),
            );
            if cli.once {
                loop_err = Some(e.to_string());
                break;
            }
            sleep_interruptible(backoff_ms);
            continue;
        }
        if let Err(e) = store.update_from_map(rnode::RepairCoord::get_map(&coord)) {
            tick_errors_total = tick_errors_total.wrapping_add(1);
            registry.store_counter(0, CTR_TICK_ERRORS, tick_errors_total);
            backoff_ms = if backoff_ms == 0 {
                cli.poll_ms
            } else {
                backoff_ms.saturating_mul(2).min(MAX_BACKOFF_MS)
            };
            lifecycle_log.warn(
                now.saturating_mul(1000),
                TAG_LIFECYCLE,
                0,
                0,
                cli.id as i64,
                cli.pool as u64,
                &format!("snode map refresh failed; skipping tick (fail-closed): {e}"),
            );
            if cli.once {
                loop_err = Some(e.to_string());
                break;
            }
            sleep_interruptible(backoff_ms);
            continue;
        }

        if !ready {
            ready = true;
            registry.store_gauge(0, GAUGE_READY, 1);
            registry.set_ready(true);
        }

        match scan_cluster_map_for_degraded_pgs_with_limit(&mut coord, now, cli.max_out_fraction) {
            Ok(jobs) if !jobs.is_empty() => {
                println!(
                    "worker {}: enqueued/escalated {} degraded PG repair job(s)",
                    cli.id,
                    jobs.len()
                );
            }
            Ok(_) => {}
            Err(RepairError::CircuitBreakerOpen {
                out_devices,
                total_devices,
                max_out_fraction,
            }) => {
                circuit_breaker_trips_total = circuit_breaker_trips_total.wrapping_add(1);
                registry.store_counter(0, CTR_CIRCUIT_BREAKER_TRIPS, circuit_breaker_trips_total);
                lifecycle_log.warn(
                    now.saturating_mul(1000),
                    TAG_LIFECYCLE,
                    0,
                    0,
                    cli.id as i64,
                    cli.pool as u64,
                    &format!(
                        "scanner circuit breaker tripped: {out_devices}/{total_devices} out/down > max_out_fraction {max_out_fraction:.3}; halting auto-enqueue for tick"
                    ),
                );
            }
            Err(e) => {
                tick_errors_total = tick_errors_total.wrapping_add(1);
                registry.store_counter(0, CTR_TICK_ERRORS, tick_errors_total);
                lifecycle_log.warn(
                    now.saturating_mul(1000),
                    TAG_LIFECYCLE,
                    0,
                    0,
                    cli.id as i64,
                    cli.pool as u64,
                    &format!("cluster map scan failed: {e}"),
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
                    lifecycle_log.warn(
                        now.saturating_mul(1000),
                        TAG_LIFECYCLE,
                        0,
                        0,
                        cli.id as i64,
                        cli.pool as u64,
                        &format!("failed to gc completed jobs: {e}"),
                    );
                }
            }
        }

        match worker.tick(now, cli.lease_ttl_ms, &mut coord, &mut store) {
            Ok(Some(job)) => {
                backoff_ms = 0;
                jobs_completed_total = jobs_completed_total.wrapping_add(1);
                registry.store_counter(0, CTR_JOBS_COMPLETED, jobs_completed_total);
                println!(
                    "worker {}: completed job {} (status={:?}, repaired_chunks={})",
                    cli.id, job.job_id, job.status, job.repaired_chunks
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
                lifecycle_log.warn(
                    now.saturating_mul(1000),
                    TAG_LIFECYCLE,
                    0,
                    0,
                    cli.id as i64,
                    cli.pool as u64,
                    &format!("repair tick error (backoff {backoff_ms}ms): {e}"),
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
        sleep_interruptible(sleep_ms);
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
    lifecycle_log.flush_dropped();
    drop(lifecycle_log);
    if let Some(mut msrv) = metrics_server.take() {
        msrv.shutdown();
    }
    if let Ok(mut sys) = Arc::try_unwrap(logger) {
        sys.shutdown();
    }

    match loop_err {
        Some(err) => Err(RunError::Runtime(err)),
        None => Ok(()),
    }
}

fn sleep_interruptible(sleep_ms: u64) {
    let deadline = Instant::now() + Duration::from_millis(sleep_ms);
    while !STOP.load(Ordering::Acquire) {
        let now_inst = Instant::now();
        if now_inst >= deadline {
            break;
        }
        std::thread::sleep((deadline - now_inst).min(Duration::from_millis(100)));
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(RunError::Usage(err)) => {
            eprintln!("usage error: {err}");
            ExitCode::from(USAGE_EXIT_CODE as u8)
        }
        Err(RunError::Runtime(err)) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_rejects_invalid_max_out_fraction() {
        let cli = Cli::parse_from(["rnode", "--id", "1", "--cnode-peers", "127.0.0.1:9000", "--max-out-fraction=1.5"]);
        assert!(matches!(validate_cli(&cli), Err(RunError::Usage(_))));
        let cli0 = Cli::parse_from(["rnode", "--id", "1", "--cnode-peers", "127.0.0.1:9000", "--max-out-fraction=0"]);
        assert!(matches!(validate_cli(&cli0), Err(RunError::Usage(_))));
    }

    #[test]
    fn cli_accepts_id_eq_addr_peers_and_eq_flags() {
        let cli = Cli::parse_from([
            "rnode",
            "--id=7",
            "--cnode-peers=1=127.0.0.1:9001,2=127.0.0.1:9002",
            "--max-out-fraction=0.25",
            "--auth-token=secret",
        ]);
        assert!(validate_cli(&cli).is_ok());
        let anchor = load_anchor(&cli).expect("load anchor");
        assert_eq!(anchor.peers.len(), 2);
        assert_eq!(anchor.peers[0].id, 1);
        assert_eq!(anchor.peers[1].id, 2);
        assert_eq!(anchor.auth_token.as_deref(), Some("secret"));
    }
}
