//! CLI entrypoint for the `mdnode` metadata server binary.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use morzedb_mdnode::{InMemoryClusterStore, MdnodeConfig, MdnodeServer, RealClusterStore};

static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
extern "C" {
    fn signal(sig: i32, handler: extern "C" fn(i32)) -> usize;
}

#[cfg(unix)]
extern "C" fn handle_shutdown_signal(_sig: i32) {
    SHUTDOWN_REQUESTED.store(true, Ordering::Release);
}

#[cfg(unix)]
fn install_signal_handlers() {
    const SIGINT: i32 = 2;
    const SIGTERM: i32 = 15;
    unsafe {
        signal(SIGINT, handle_shutdown_signal);
        signal(SIGTERM, handle_shutdown_signal);
    }
}

#[cfg(not(unix))]
fn install_signal_handlers() {}

fn parse_args() -> Result<MdnodeConfig, String> {
    let mut cfg = MdnodeConfig::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut val = || {
            args.next()
                .ok_or_else(|| format!("missing value for flag '{flag}'"))
        };
        match flag.as_str() {
            "--id" => {
                cfg.node_id = val()?
                    .parse()
                    .map_err(|e| format!("invalid --id: {e}"))?;
            }
            "--bind" => {
                cfg.bind_addr = val()?
                    .parse::<SocketAddr>()
                    .map_err(|e| format!("invalid --bind: {e}"))?;
            }
            "--cnode-peers" => {
                let raw = val()?;
                let mut peers = Vec::new();
                for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    peers.push(
                        part.parse::<SocketAddr>()
                            .map_err(|e| format!("invalid peer '{part}': {e}"))?,
                    );
                }
                cfg.cnode_peers = peers;
            }
            "--data-dir" => {
                cfg.data_dir = PathBuf::from(val()?);
            }
            "--lanes" => {
                cfg.lanes = val()?
                    .parse()
                    .map_err(|e| format!("invalid --lanes: {e}"))?;
            }
            "--lease-ttl-ms" => {
                cfg.lease_ttl_ms = val()?
                    .parse()
                    .map_err(|e| format!("invalid --lease-ttl-ms: {e}"))?;
            }
            "--max-open-shards" => {
                cfg.max_open_shards = Some(
                    val()?
                        .parse()
                        .map_err(|e| format!("invalid --max-open-shards: {e}"))?,
                );
            }
            "--split-threshold-bytes" => {
                cfg.split_threshold_bytes = val()?
                    .parse()
                    .map_err(|e| format!("invalid --split-threshold-bytes: {e}"))?;
            }
            "-h" | "--help" => {
                println!(
                    "usage: mdnode [--id N] [--bind ADDR] [--cnode-peers A,B] [--data-dir PATH] \
                     [--lanes N] [--lease-ttl-ms MS] [--max-open-shards N] [--split-threshold-bytes N]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown flag '{other}'")),
        }
    }
    Ok(cfg)
}

fn main() {
    let cfg = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("mdnode: {e}");
            std::process::exit(2);
        }
    };

    let server = if cfg.cnode_peers.is_empty() {
        let store = Arc::new(InMemoryClusterStore::new());
        MdnodeServer::start_with_store(cfg, store)
    } else {
        match RealClusterStore::connect(cfg.cnode_peers.clone(), 1) {
            Ok(store) => MdnodeServer::start_with_store(cfg, Arc::new(store)),
            Err(e) => {
                eprintln!("mdnode: failed to connect cluster store: {e}");
                std::process::exit(1);
            }
        }
    };

    let mut server = match server {
        Ok(s) => s,
        Err(e) => {
            eprintln!("mdnode: failed to start: {e}");
            std::process::exit(1);
        }
    };

    install_signal_handlers();
    println!("mdnode listening on {}", server.local_addr());

    while !SHUTDOWN_REQUESTED.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(250));
        if !server.lease_status().is_valid() {
            break;
        }
    }
    server.shutdown();
}
