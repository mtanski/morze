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
        } => {
            let anchor = Anchor::load(&anchor).unwrap_or_else(|e| {
                eprintln!("failed to load anchor {}: {e}", anchor.display());
                std::process::exit(1);
            });
            let cfg = CnodeConfig::new(id, anchor, data, bind);
            let mut srv = CnodeServer::new(cfg).unwrap_or_else(|e| {
                eprintln!("failed to start cnode {id}: {e}");
                std::process::exit(1);
            });
            println!("cnode {id} serving on {}", srv.local_addr());
            let stop = Arc::new(AtomicBool::new(false));
            srv.run(stop);
        }
    }
}
