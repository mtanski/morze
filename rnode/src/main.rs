//! `rnode` repair and rebalance worker binary.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use cnode::wire::{Anchor, AnchorPeer};
use cnode::{CnodeCommand, KvOp};
use morze_cnode_client::CnodeClient;
use morze_snode_client::SnodeClient;
use rnode::{
    gc_completed_jobs, worker_key, CnodeRepairCoord, RepairCoord, RepairWorker, SnodeRepairStore,
};

const MAX_BACKOFF_MS: u64 = 30_000;
const GC_INTERVAL_MS: u64 = 60_000;
const COMPLETED_JOB_MAX_AGE_MS: u64 = 300_000;

fn register_worker_heartbeat(
    coord: &mut CnodeRepairCoord,
    worker_id: u64,
    pool_id: u32,
    now: u64,
    lease_ttl_ms: u64,
) {
    let lease_key = format!("rnode/leases/worker/{worker_id}");
    if let Err(e) = coord.propose(CnodeCommand::AcquireLease {
        key: lease_key.clone(),
        owner: worker_id,
        lease_until_ms: now.saturating_add(lease_ttl_ms),
        now_ms: now,
    }) {
        eprintln!("worker {worker_id}: failed to renew worker lease: {e}");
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
        eprintln!("worker {worker_id}: failed to update worker heartbeat: {e}");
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

    loop {
        let now = now_ms();
        if let Err(e) = coord.refresh() {
            eprintln!("worker {}: failed to refresh cnode map: {e}", cli.id);
        }
        store.update_from_map(rnode::RepairCoord::get_map(&coord));
        register_worker_heartbeat(&mut coord, cli.id, cli.pool, now, cli.lease_ttl_ms);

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
                    return Err(e.to_string());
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
        std::thread::sleep(Duration::from_millis(sleep_ms));
    }

    Ok(())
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
