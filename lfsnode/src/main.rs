//! `lfsnode` metadata server binary.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clap::Parser;
use cnode::wire::{Anchor, AnchorPeer};
use lfsnode::{LfsConfig, LfsServer};
use morze_logging::LogLevel;

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}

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

    /// Comma-separated list of cnode peer addresses (e.g. "127.0.0.1:7001,127.0.0.1:7002").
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

    /// Optional RDMA device name for snode data-plane operations (requires `--features rdma`).
    #[arg(long)]
    rdma_dev: Option<String>,
}

fn load_anchor(cli: &Cli) -> Result<Anchor, String> {
    if let Some(path) = &cli.cnode_anchor {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read anchor {}: {e}", path.display()))?;
        serde_json::from_str(&raw)
            .map_err(|e| format!("failed to parse anchor {}: {e}", path.display()))
    } else if let Some(peers_str) = &cli.cnode_peers {
        let peers: Vec<AnchorPeer> = peers_str
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .enumerate()
            .map(|(idx, addr)| AnchorPeer {
                id: (idx + 1) as u64,
                addr: addr.to_string(),
            })
            .collect();
        if peers.is_empty() {
            return Err("cnode-peers must contain at least one address".to_string());
        }
        Ok(Anchor {
            cluster_uuid: 0,
            peers,
            auth_token: None,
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
            std::process::exit(2);
        }
    };

    #[cfg(not(feature = "rdma"))]
    if cli.rdma_dev.is_some() {
        eprintln!("error: --rdma-dev requires building lfsnode with --features rdma");
        std::process::exit(2);
    }

    let log_level = match LogLevel::parse_level(&cli.log_level) {
        Some(lvl) => lvl,
        None => {
            eprintln!(
                "error: invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
                cli.log_level
            );
            std::process::exit(2);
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
        max_cached_inodes: None,
        auto_split: cli.auto_split,
        wal_checkpoint_bytes: lfsnode::server::DEFAULT_WAL_CHECKPOINT_BYTES,
        metrics_bind: cli.metrics_bind,
        metrics_per_lane: cli.metrics_per_lane,
        log_level,
        log_file: cli.log_file,
        #[cfg(feature = "rdma")]
        rdma_dev: cli.rdma_dev,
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

    let mut handle = match LfsServer::spawn(config) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("failed to start lfsnode: {e}");
            std::process::exit(1);
        }
    };

    eprintln!(
        "lfsnode {} listening on {} ({} lane(s): {:?})",
        cli.id,
        handle.addr(),
        handle.lane_addrs().len(),
        handle.lane_addrs()
    );
    if let Some(maddr) = handle.metrics_addr() {
        eprintln!("lfsnode {} metrics listening on http://{maddr}/metrics", cli.id);
    }

    while !STOP.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }
    handle.join();
}
