//! `cnode` control-plane CLI binary.
//!
//! Subcommands:
//! - `cnode init --peers 1=127.0.0.1:9201,... --out anchor.json`
//! - `cnode serve --id <u64> --anchor anchor.json --data <path.redb> --bind <ip:port>`

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};
use cnode::node::{CnodeConfig, CnodeServer};
use cnode::wire::{Anchor, AnchorPeer};
use morze_logging::{LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE};
use morze_metrics::{GaugeAgg, GaugeDef, MetricsRegistry, MetricsServer, MetricsServerConfig};

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}

const GAUGE_DEFS: &[GaugeDef] = &[
    GaugeDef::new("ready", "Whether the cnode server is ready (1 or 0).", GaugeAgg::Max),
    GaugeDef::new(
        "start_time_seconds",
        "Unix timestamp in seconds when the cnode server became ready.",
        GaugeAgg::Max,
    ),
];
const GAUGE_READY: usize = 0;
const GAUGE_START_TIME_S: usize = 1;

#[derive(Debug, Parser)]
#[command(name = "cnode", about = "morze cluster control plane node")]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Generate a cluster anchor JSON file.
    Init {
        /// Comma-separated list of `id=ip:port` peers.
        #[arg(long)]
        peers: String,
        /// Output path for the anchor JSON file.
        #[arg(long)]
        out: PathBuf,
    },
    /// Run a `cnode` consensus server.
    Serve {
        /// Raft node ID (must appear in anchor.json).
        #[arg(long)]
        id: u64,
        /// Path to the cluster anchor JSON file.
        #[arg(long)]
        anchor: PathBuf,
        /// Path to the `redb` Raft log file.
        #[arg(long)]
        data: PathBuf,
        /// Local UDP bind address (`ip:port`).
        #[arg(long)]
        bind: SocketAddr,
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
    },
}

fn parse_peers(spec: &str) -> Result<Vec<AnchorPeer>, String> {
    let mut peers = Vec::new();
    for entry in spec.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (id_str, addr_str) = entry
            .split_once('=')
            .ok_or_else(|| format!("invalid peer '{entry}': expected id=ip:port"))?;
        let id: u64 = id_str
            .trim()
            .parse()
            .map_err(|e| format!("invalid peer id '{id_str}': {e}"))?;
        let addr: SocketAddr = addr_str
            .trim()
            .parse()
            .map_err(|e| format!("invalid peer addr '{addr_str}': {e}"))?;
        peers.push(AnchorPeer {
            id,
            addr: addr.to_string(),
        });
    }
    if peers.is_empty() {
        return Err("at least one peer is required".to_string());
    }
    Ok(peers)
}

fn shutdown_observability(
    metrics_server: &mut Option<MetricsServer>,
    logger: Arc<LoggerSystem>,
) {
    if let Some(mut msrv) = metrics_server.take() {
        msrv.shutdown();
    }
    if let Ok(mut sys) = Arc::try_unwrap(logger) {
        sys.shutdown();
    }
}

#[allow(clippy::too_many_arguments)]
fn serve(
    id: u64,
    anchor_path: PathBuf,
    data: PathBuf,
    bind: SocketAddr,
    metrics_bind: Option<SocketAddr>,
    metrics_per_lane: bool,
    log_level: String,
    log_file: Option<PathBuf>,
) -> Result<(), String> {
    let parsed_level = LogLevel::parse_level(&log_level).ok_or_else(|| {
        format!(
            "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
            log_level
        )
    })?;
    let log_output = match log_file {
        Some(path) => LogOutput::File(path),
        None => LogOutput::Stderr,
    };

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

    let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
        num_lanes: 1,
        level: parsed_level,
        output: log_output,
        ..LoggerConfig::default()
    })
    .map_err(|e| format!("failed to start logger: {e}"))?;
    let logger = Arc::new(logger_sys);
    let mut lifecycle_log = lane_loggers.pop().expect("lifecycle logger present");

    let registry = Arc::new(MetricsRegistry::new("cnode", &[], GAUGE_DEFS, &[], 1));
    let mut metrics_server = if let Some(mbind) = metrics_bind {
        let log_for_dump = Arc::clone(&logger);
        let mut mcfg = MetricsServerConfig::new(mbind);
        mcfg.default_per_lane = metrics_per_lane;
        mcfg.log_control = Some(logger.control());
        mcfg.debug_logs_fn = Some(Arc::new(move |limit: usize, format: LogFormat| {
            log_for_dump.dump_flight_recorder(limit, format)
        }));
        match MetricsServer::start(Arc::clone(&registry), mcfg) {
            Ok(srv) => Some(srv),
            Err(e) => {
                drop(lifecycle_log);
                shutdown_observability(&mut None, logger);
                return Err(format!("failed to start metrics server on {mbind}: {e}"));
            }
        }
    } else {
        None
    };

    let anchor = match Anchor::load(&anchor_path) {
        Ok(a) => a,
        Err(e) => {
            drop(lifecycle_log);
            shutdown_observability(&mut metrics_server, logger);
            return Err(format!(
                "failed to load anchor {}: {e}",
                anchor_path.display()
            ));
        }
    };
    let cfg = CnodeConfig::new(id, anchor, data, bind);
    let mut srv = match CnodeServer::new(cfg) {
        Ok(s) => s,
        Err(e) => {
            drop(lifecycle_log);
            shutdown_observability(&mut metrics_server, logger);
            return Err(format!("failed to start cnode {id}: {e}"));
        }
    };
    let now_dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    registry.store_gauge(0, GAUGE_READY, 1);
    registry.store_gauge(0, GAUGE_START_TIME_S, now_dur.as_secs());
    registry.set_ready(true);
    lifecycle_log.info(
        now_dur.as_micros() as u64,
        TAG_LIFECYCLE,
        0,
        0,
        id as i64,
        0,
        "cnode started",
    );
    println!("cnode {id} serving on {}", srv.local_addr());

    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let stop_fwd = Arc::clone(&stop);
    let done_fwd = Arc::clone(&done);
    let sig_fwd = std::thread::Builder::new()
        .name("cnode-signal".to_string())
        .spawn(move || {
            while !done_fwd.load(Ordering::Acquire) {
                if STOP.load(Ordering::Acquire) {
                    stop_fwd.store(true, Ordering::Release);
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        });
    srv.run(stop);
    done.store(true, Ordering::Release);
    if let Ok(handle) = sig_fwd {
        let _ = handle.join();
    }

    registry.set_ready(false);
    registry.store_gauge(0, GAUGE_READY, 0);
    let end_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64;
    lifecycle_log.info(end_us, TAG_LIFECYCLE, 0, 0, id as i64, 0, "cnode stopped");
    drop(lifecycle_log);
    shutdown_observability(&mut metrics_server, logger);
    Ok(())
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.cmd {
        Command::Init { peers, out } => {
            let peers = match parse_peers(&peers) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("cnode init error: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let cluster_uuid = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let anchor = Anchor {
                cluster_uuid,
                peers,
                auth_token: None,
            };
            if let Err(e) = anchor.save(&out) {
                eprintln!("failed to save anchor to {}: {e}", out.display());
                return ExitCode::FAILURE;
            }
            println!(
                "initialized anchor {} (cluster_uuid={}, peers={})",
                out.display(),
                anchor.cluster_uuid,
                anchor.peers.len()
            );
            ExitCode::SUCCESS
        }
        Command::Serve {
            id,
            anchor,
            data,
            bind,
            metrics_bind,
            metrics_per_lane,
            log_level,
            log_file,
        } => match serve(
            id,
            anchor,
            data,
            bind,
            metrics_bind,
            metrics_per_lane,
            log_level,
            log_file,
        ) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("{e}");
                ExitCode::FAILURE
            }
        },
    }
}
