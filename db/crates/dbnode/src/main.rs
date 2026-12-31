//! `dbnode` distributed SQL shard server binary.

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
use morze_cli_args::{parse_peer_list, USAGE_EXIT_CODE};
use morzedb_dbnode::config::DbnodeConfig;
use morzedb_dbnode::server::DbnodeServer;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

const ENV_MORZEDB_AUTH_TOKEN: &str = "MORZEDB_AUTH_TOKEN";

#[derive(Debug, Parser)]
#[command(name = "dbnode", about = "Multi-lane LFS-backed morzedb SQL server")]
struct Cli {
    /// Path to optional TOML configuration file.
    #[arg(long)]
    config: Option<PathBuf>,

    /// Path to cnode cluster anchor JSON file.
    #[arg(long, conflicts_with = "cnode_peers")]
    cnode_anchor: Option<PathBuf>,

    /// Comma-separated list of cnode peers (e.g. "1=127.0.0.1:7001,2=127.0.0.1:7002").
    #[arg(long, conflicts_with = "cnode_anchor")]
    cnode_peers: Option<String>,

    /// UDP bind address for dbnode RPCs.
    #[arg(long)]
    bind: Option<SocketAddr>,

    /// Number of thread-per-core lane threads.
    #[arg(long)]
    lanes: Option<usize>,

    /// Unique node ID.
    #[arg(long)]
    node_id: Option<u64>,

    /// Tenant identifier.
    #[arg(long)]
    tenant: Option<String>,

    /// Authentication token (falls back to MORZEDB_AUTH_TOKEN).
    #[arg(long)]
    auth_token: Option<String>,

    /// Explicitly opt into unauthenticated mode (fail-closed by default).
    #[arg(long, default_value_t = false)]
    allow_unauthenticated: bool,

    /// Optional HTTP bind address for Prometheus `/metrics`.
    #[arg(long)]
    metrics_bind: Option<SocketAddr>,

    /// Structured log level: off, error, warn, info, debug, or trace.
    #[arg(long)]
    log_level: Option<String>,

    /// Optional structured log file path (defaults to stderr).
    #[arg(long)]
    log_file: Option<PathBuf>,
}

fn load_anchor(cli: &Cli, cfg: &DbnodeConfig) -> Result<Anchor, String> {
    if let Some(ref path) = cli.cnode_anchor {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read --cnode-anchor {}: {e}", path.display()))?;
        serde_json::from_str(&raw)
            .map_err(|e| format!("failed to parse --cnode-anchor {}: {e}", path.display()))
    } else if let Some(ref peers_str) = cli.cnode_peers {
        let specs = parse_peer_list(peers_str).map_err(|e| e.to_string())?;
        let peers = specs
            .into_iter()
            .enumerate()
            .map(|(idx, spec)| AnchorPeer {
                id: spec.id.unwrap_or((idx + 1) as u64),
                addr: spec.addr.to_string(),
                raft_secret: None,
            })
            .collect();
        Ok(Anchor {
            cluster_uuid: cfg.cluster_uuid,
            peers,
            auth_token: cfg.auth_token.clone(),
            raft_token: None,
        })
    } else if !cfg.cnode_peers.is_empty() {
        let peers = cfg
            .cnode_peers
            .iter()
            .enumerate()
            .map(|(idx, addr)| AnchorPeer {
                id: (idx + 1) as u64,
                addr: addr.to_string(),
                raft_secret: None,
            })
            .collect();
        Ok(Anchor {
            cluster_uuid: cfg.cluster_uuid,
            peers,
            auth_token: cfg.auth_token.clone(),
            raft_token: None,
        })
    } else {
        Err("must specify --cnode-anchor, --cnode-peers, or cnode_peers in --config".to_string())
    }
}

fn main() {
    let cli = Cli::parse();

    let mut cfg = match cli.config {
        Some(ref path) => match DbnodeConfig::from_toml_file(path) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(USAGE_EXIT_CODE);
            }
        },
        None => DbnodeConfig::default(),
    };

    if let Some(bind) = cli.bind {
        cfg.bind_addr = bind;
    }
    if let Some(lanes) = cli.lanes {
        cfg.lanes = lanes;
    }
    if let Some(node_id) = cli.node_id {
        cfg.node_id = node_id;
    }
    if let Some(ref tenant) = cli.tenant {
        cfg.tenant_id = tenant.clone();
    }
    if let Some(metrics_bind) = cli.metrics_bind {
        cfg.metrics_bind = Some(metrics_bind);
    }
    if let Some(ref level) = cli.log_level {
        cfg.log_level = level.clone();
    }
    if let Some(ref path) = cli.log_file {
        cfg.log_file = Some(path.clone());
    }

    if let Some(ref tok) = cli.auth_token {
        if tok.is_empty() {
            eprintln!("error: --auth-token must not be empty");
            std::process::exit(USAGE_EXIT_CODE);
        }
        cfg.auth_token = Some(tok.clone());
    } else if cfg.auth_token.is_none() {
        if let Ok(env_tok) = std::env::var(ENV_MORZEDB_AUTH_TOKEN) {
            if !env_tok.is_empty() {
                cfg.auth_token = Some(env_tok);
            }
        }
    }

    let anchor = match load_anchor(&cli, &cfg) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(USAGE_EXIT_CODE);
        }
    };

    let has_anchor_token = anchor
        .auth_token
        .as_deref()
        .is_some_and(|t| !t.is_empty());
    let has_auth =
        cfg.auth_token.is_some() || !cfg.auth_tenants.is_empty() || has_anchor_token;
    if !has_auth && !cli.allow_unauthenticated {
        eprintln!(
            "error: authentication required: supply --auth-token / {ENV_MORZEDB_AUTH_TOKEN}, \
             --cnode-anchor with auth_token, auth_tenants in TOML, or explicit --allow-unauthenticated"
        );
        std::process::exit(USAGE_EXIT_CODE);
    }

    if let Err(e) = cfg.validate() {
        eprintln!("error: invalid configuration: {e}");
        std::process::exit(USAGE_EXIT_CODE);
    }

    let stop = Arc::new(AtomicBool::new(false));
    if let Err(e) = flag::register(SIGTERM, Arc::clone(&stop))
        .and_then(|_| flag::register(SIGINT, Arc::clone(&stop)))
    {
        eprintln!("failed to register signal handlers: {e}");
        std::process::exit(1);
    }

    let mut server = match DbnodeServer::start_on_lfs(cfg, anchor, cli.allow_unauthenticated) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("failed to start dbnode: {e}");
            std::process::exit(1);
        }
    };

    println!(
        "ready dbnode {} addr={}",
        server.node_id(),
        server.bind_addr()
    );
    if let Some(maddr) = server.metrics_addr() {
        eprintln!("dbnode metrics listening on http://{maddr}/metrics");
    }

    while !stop.load(Ordering::Relaxed) {
        if !server.host_lease_status().is_valid(morzedb_dbnode::now_ms()) {
            eprintln!("dbnode: host lease lost; shutting down");
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    server.shutdown();
}
