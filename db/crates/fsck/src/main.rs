//! CLI entrypoint for `morzedb-fsck`.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use morze_cnode_proto::wire::AnchorPeer;
use morzedb_fsck::{audit_cluster, SnodeChunkInventory};
use morzedb_mdnode::{RealClusterStore, ShardZero, DEFAULT_TENANT_ID};

struct CliArgs {
    tenant_id: String,
    pool_id: u32,
    cluster_uuid: u128,
    cnode_peers: Vec<AnchorPeer>,
    gc_orphans: bool,
    seen_state: Option<PathBuf>,
    min_age_secs: u64,
    json: bool,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            tenant_id: DEFAULT_TENANT_ID.to_string(),
            pool_id: 1,
            cluster_uuid: 0,
            cnode_peers: Vec::new(),
            gc_orphans: false,
            seen_state: None,
            min_age_secs: 3600,
            json: false,
        }
    }
}

fn parse_cluster_uuid(raw: &str) -> Result<u128, String> {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u128::from_str_radix(hex, 16).map_err(|e| format!("invalid hex --cluster-uuid '{raw}': {e}"))
    } else {
        trimmed
            .parse::<u128>()
            .map_err(|e| format!("invalid --cluster-uuid '{raw}': {e}"))
    }
}

fn parse_peer(part: &str, fallback_id: u64) -> Result<AnchorPeer, String> {
    if let Some((id_str, addr_str)) = part.split_once('=') {
        let id = id_str
            .trim()
            .parse::<u64>()
            .map_err(|e| format!("invalid peer id in '{part}': {e}"))?;
        let addr = addr_str
            .trim()
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid peer addr in '{part}': {e}"))?;
        Ok(AnchorPeer {
            id,
            addr: addr.to_string(),
        })
    } else {
        let addr = part
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid peer '{part}': {e}"))?;
        Ok(AnchorPeer {
            id: fallback_id,
            addr: addr.to_string(),
        })
    }
}

fn parse_args() -> Result<CliArgs, String> {
    let mut cfg = CliArgs::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--tenant-id" => {
                cfg.tenant_id = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--tenant-id'".to_string())?;
            }
            "--pool-id" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--pool-id'".to_string())?;
                cfg.pool_id = raw
                    .parse::<u32>()
                    .map_err(|e| format!("invalid --pool-id: {e}"))?;
            }
            "--cluster-uuid" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--cluster-uuid'".to_string())?;
                cfg.cluster_uuid = parse_cluster_uuid(&raw)?;
            }
            "--cnode-peers" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--cnode-peers'".to_string())?;
                for (idx, part) in raw
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .enumerate()
                {
                    cfg.cnode_peers.push(parse_peer(part, (idx + 1) as u64)?);
                }
            }
            "--gc-orphans" => {
                cfg.gc_orphans = true;
            }
            "--seen-state" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--seen-state'".to_string())?;
                cfg.seen_state = Some(PathBuf::from(raw));
            }
            "--min-age-secs" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--min-age-secs'".to_string())?;
                cfg.min_age_secs = raw
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --min-age-secs: {e}"))?;
            }
            "--json" => {
                cfg.json = true;
            }
            "-h" | "--help" => {
                println!(
                    "usage: morzedb-fsck --cnode-peers [ID=]A,[ID=]B [--tenant-id T] [--pool-id P] [--cluster-uuid U] [--gc-orphans --seen-state PATH] [--min-age-secs N] [--json]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown flag '{other}'")),
        }
    }
    Ok(cfg)
}

fn main() -> ExitCode {
    let cfg = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("morzedb-fsck: {e}");
            return ExitCode::from(2);
        }
    };

    if cfg.cnode_peers.is_empty() {
        eprintln!("morzedb-fsck: --cnode-peers is required");
        return ExitCode::from(2);
    }

    if cfg.gc_orphans && cfg.seen_state.is_none() {
        eprintln!("morzedb-fsck: --seen-state is required when --gc-orphans is set");
        return ExitCode::from(2);
    }

    let store = match RealClusterStore::connect(
        cfg.tenant_id,
        cfg.pool_id,
        cfg.cluster_uuid,
        cfg.cnode_peers,
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("morzedb-fsck: failed to connect to cluster: {e}");
            return ExitCode::FAILURE;
        }
    };

    let shard_zero = match ShardZero::load_or_new(&store) {
        Ok(sz) => sz,
        Err(e) => {
            eprintln!("morzedb-fsck: failed to load shard 0: {e}");
            return ExitCode::FAILURE;
        }
    };

    let report = if cfg.gc_orphans {
        let seen_path = cfg.seen_state.expect("seen_state validated above");
        let inv = match SnodeChunkInventory::new(&store, seen_path) {
            Ok(inv) => inv,
            Err(e) => {
                eprintln!("morzedb-fsck: failed to load seen-state: {e}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(e) = inv.refresh() {
            eprintln!("morzedb-fsck: failed to list pool chunks: {e}");
            return ExitCode::FAILURE;
        }
        audit_cluster(&store, &shard_zero, &[], Some(&inv), true, cfg.min_age_secs)
    } else {
        audit_cluster(&store, &shard_zero, &[], None, false, cfg.min_age_secs)
    };

    if cfg.json {
        match serde_json::to_string_pretty(&report) {
            Ok(text) => println!("{text}"),
            Err(e) => {
                eprintln!("morzedb-fsck: failed to serialize report: {e}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        println!(
            "checked_shards={} checked_ssts={} reaped_orphans={} issues={}",
            report.checked_shards,
            report.checked_ssts,
            report.reaped_orphans,
            report.issues.len()
        );
        for issue in &report.issues {
            println!("  - {issue:?}");
        }
    }

    if report.is_clean() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
