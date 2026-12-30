//! `lfsnode` metadata server binary.

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use cnode::wire::{Anchor, AnchorPeer};
use lfsnode::{LfsConfig, LfsServer};
use morze_cli_args::{parse_peer_list, ENV_AUTH_TOKEN, USAGE_EXIT_CODE};
use morze_logging::LogLevel;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

#[derive(Debug, Parser)]
#[command(name = "lfsnode", about = "Distributed filesystem metadata shard server")]
struct Cli {
    /// Unique node ID for this lfsnode instance.
    #[arg(long)]
    id: u64,

    /// UDP socket address to bind for lfsnode RPCs.
    #[arg(long)]
    bind: SocketAddr,

    /// Path to cnode cluster anchor JSON file.
    #[arg(long, conflicts_with = "cnode_peers")]
    cnode_anchor: Option<PathBuf>,

    /// Comma-separated list of cnode peer addresses (e.g. "1=127.0.0.1:7001,2=127.0.0.1:7002").
    #[arg(long, conflicts_with = "cnode_anchor")]
    cnode_peers: Option<String>,

    /// Shard lease TTL in milliseconds.
    #[arg(long, default_value_t = 10_000)]
    lease_ttl_ms: u64,

    /// Number of thread-per-core lane threads.
    #[arg(long, default_value_t = 1)]
    lanes: usize,

    /// Periodically track remote active shards as warm standbys.
    #[arg(long, default_value_t = false)]
    follow: bool,

    /// Automatically split hot subdirectories based on HeatTracker signals.
    #[arg(long, default_value_t = false)]
    auto_split: bool,

    /// Maximum number of clean inodes kept in RAM per shard when LSM is enabled (0 = unbounded).
    #[arg(long, default_value_t = lfsnode::server::DEFAULT_MAX_CACHED_INODES)]
    max_cached_inodes: usize,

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

fn resolve_max_cached_inodes(val: usize) -> Option<usize> {
    if val == 0 {
        None
    } else {
        Some(val)
    }
}

fn load_anchor(cli: &Cli) -> Result<Anchor, String> {
    if let Some(path) = &cli.cnode_anchor {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read anchor {}: {e}", path.display()))?;
        serde_json::from_str(&raw)
            .map_err(|e| format!("failed to parse anchor {}: {e}", path.display()))
    } else if let Some(peers_str) = &cli.cnode_peers {
        let specs = parse_peer_list(peers_str).map_err(|e| e.to_string())?;
        let peers: Vec<AnchorPeer> = specs
            .into_iter()
            .enumerate()
            .map(|(idx, spec)| AnchorPeer {
                id: spec.id.unwrap_or((idx + 1) as u64),
                addr: spec.addr.to_string(),
                raft_secret: None,
            })
            .collect();
        let auth_token = std::env::var(ENV_AUTH_TOKEN)
            .ok()
            .filter(|t| !t.is_empty());
        Ok(Anchor {
            cluster_uuid: 0,
            peers,
            auth_token,
            raft_token: None,
        })
    } else {
        Err("either --cnode-anchor or --cnode-peers is required".to_string())
    }
}

fn main() {
    let cli = Cli::parse();
    let anchor = match load_anchor(&cli) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(USAGE_EXIT_CODE);
        }
    };

    let log_level = match LogLevel::parse_level(&cli.log_level) {
        Some(lvl) => lvl,
        None => {
            eprintln!(
                "error: invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
                cli.log_level
            );
            std::process::exit(USAGE_EXIT_CODE);
        }
    };

    let config = LfsConfig {
        id: cli.id,
        anchor,
        bind: cli.bind,
        lease_ttl_ms: cli.lease_ttl_ms,
        lanes: cli.lanes.max(1),
        follow_shards: cli.follow,
        use_lsm: true,
        max_cached_inodes: resolve_max_cached_inodes(cli.max_cached_inodes),
        auto_split: cli.auto_split,
        wal_checkpoint_bytes: lfsnode::server::DEFAULT_WAL_CHECKPOINT_BYTES,
        merge_timeout_ms: lfsnode::DEFAULT_MERGE_TIMEOUT_MS,
        metrics_bind: cli.metrics_bind,
        metrics_per_lane: cli.metrics_per_lane,
        log_level,
        log_file: cli.log_file,
    };

    let stop = Arc::new(AtomicBool::new(false));
    if let Err(e) = flag::register(SIGTERM, Arc::clone(&stop))
        .and_then(|_| flag::register(SIGINT, Arc::clone(&stop)))
    {
        eprintln!("failed to register signal handlers: {e}");
        std::process::exit(1);
    }

    let mut handle = match LfsServer::spawn(config) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("failed to start lfsnode: {e}");
            std::process::exit(1);
        }
    };

    println!(
        "ready lfsnode {} addr={} lanes={}",
        cli.id,
        handle.addr(),
        handle.lane_addrs().len()
    );
    if let Some(maddr) = handle.metrics_addr() {
        eprintln!(
            "lfsnode {} metrics listening on http://{maddr}/metrics",
            cli.id
        );
    }

    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }
    handle.join();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_cached_inodes_flag_mapping() {
        let default_cli = Cli::try_parse_from([
            "lfsnode",
            "--id",
            "1",
            "--bind",
            "127.0.0.1:9000",
            "--cnode-peers",
            "1=127.0.0.1:7001",
        ])
        .expect("default cli parses");
        assert_eq!(default_cli.max_cached_inodes, 1_000_000);
        assert_eq!(
            resolve_max_cached_inodes(default_cli.max_cached_inodes),
            Some(1_000_000)
        );

        let unbounded_cli = Cli::try_parse_from([
            "lfsnode",
            "--id",
            "1",
            "--bind",
            "127.0.0.1:9000",
            "--cnode-peers",
            "1=127.0.0.1:7001",
            "--max-cached-inodes",
            "0",
        ])
        .expect("unbounded cli parses");
        assert_eq!(resolve_max_cached_inodes(unbounded_cli.max_cached_inodes), None);

        let custom_cli = Cli::try_parse_from([
            "lfsnode",
            "--id",
            "1",
            "--bind",
            "127.0.0.1:9000",
            "--cnode-peers",
            "1=127.0.0.1:7001",
            "--max-cached-inodes",
            "4096",
        ])
        .expect("custom cli parses");
        assert_eq!(
            resolve_max_cached_inodes(custom_cli.max_cached_inodes),
            Some(4096)
        );
    }
}
