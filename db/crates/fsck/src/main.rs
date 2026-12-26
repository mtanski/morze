//! CLI entrypoint for `morzedb-fsck`.

use std::net::SocketAddr;
use std::process::ExitCode;

use morzedb_fsck::audit_cluster;
use morzedb_mdnode::{RealClusterStore, ShardZero};

struct CliArgs {
    cnode_peers: Vec<SocketAddr>,
    gc_orphans: bool,
    min_age_secs: u64,
    json: bool,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            cnode_peers: Vec::new(),
            gc_orphans: false,
            min_age_secs: 3600,
            json: false,
        }
    }
}

fn parse_args() -> Result<CliArgs, String> {
    let mut cfg = CliArgs::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--cnode-peers" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--cnode-peers'".to_string())?;
                for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let addr = part
                        .parse::<SocketAddr>()
                        .map_err(|e| format!("invalid peer '{part}': {e}"))?;
                    cfg.cnode_peers.push(addr);
                }
            }
            "--gc-orphans" => {
                cfg.gc_orphans = true;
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
                    "usage: morzedb-fsck --cnode-peers A,B [--gc-orphans] [--min-age-secs N] [--json]"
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

    if cfg.gc_orphans {
        eprintln!(
            "morzedb-fsck: --gc-orphans is not supported without a ChunkInventory backend"
        );
        return ExitCode::from(2);
    }

    let store = match RealClusterStore::connect(cfg.cnode_peers, 1) {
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

    let report = audit_cluster(&store, &shard_zero, &[], None, cfg.gc_orphans, cfg.min_age_secs);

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
