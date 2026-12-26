//! `cnode` control-plane CLI binary.
//!
//! Subcommands:
//! - `cnode init --peers 1=127.0.0.1:9201,... --out anchor.json`
//! - `cnode serve --id <u64> --anchor anchor.json --data <path.redb> --bind <ip:port>`

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};
use cnode::node::{CnodeConfig, CnodeServer};
use cnode::wire::{Anchor, AnchorPeer};
use morze_logging::{LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE};
use morze_metrics::{MetricDef, MetricsRegistry, MetricsServer, MetricsServerConfig};

const GAUGE_DEFS: &[MetricDef] = &[
    MetricDef::new("ready", "Whether the cnode server is ready (1 or 0)."),
    MetricDef::new(
        "start_time_seconds",
        "Unix timestamp in seconds when the cnode server became ready.",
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

fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Command::Init { peers, out } => {
            let peers = parse_peers(&peers).unwrap_or_else(|e| {
                eprintln!("cnode init error: {e}");
                std::process::exit(1);
            });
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
                std::process::exit(1);
            }
            println!(
                "initialized anchor {} (cluster_uuid={}, peers={})",
                out.display(),
                anchor.cluster_uuid,
                anchor.peers.len()
            );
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
        } => {
            let parsed_level = LogLevel::parse_level(&log_level).unwrap_or_else(|| {
                eprintln!(
                    "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
                    log_level
                );
                std::process::exit(2);
            });
            let log_output = match log_file {
                Some(path) => LogOutput::File(path),
                None => LogOutput::Stderr,
            };
            let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
                num_lanes: 1,
                level: parsed_level,
                output: log_output,
                ..LoggerConfig::default()
            })
            .unwrap_or_else(|e| {
                eprintln!("failed to start logger: {e}");
                std::process::exit(1);
            });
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
                let srv = MetricsServer::start(Arc::clone(&registry), mcfg).unwrap_or_else(|e| {
                    eprintln!("failed to start metrics server on {mbind}: {e}");
                    std::process::exit(1);
                });
                Some(srv)
            } else {
                None
            };

            let anchor = Anchor::load(&anchor).unwrap_or_else(|e| {
                eprintln!("failed to load anchor {}: {e}", anchor.display());
                std::process::exit(1);
            });
            let cfg = CnodeConfig::new(id, anchor, data, bind);
            let mut srv = CnodeServer::new(cfg).unwrap_or_else(|e| {
                eprintln!("failed to start cnode {id}: {e}");
                std::process::exit(1);
            });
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
            srv.run(stop);

            registry.set_ready(false);
            registry.store_gauge(0, GAUGE_READY, 0);
            let end_us = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros() as u64;
            lifecycle_log.info(end_us, TAG_LIFECYCLE, 0, 0, id as i64, 0, "cnode stopped");
            drop(lifecycle_log);
            if let Some(mut msrv) = metrics_server.take() {
                msrv.shutdown();
            }
            if let Ok(mut sys) = Arc::try_unwrap(logger) {
                sys.shutdown();
            }
        }
    }
}
