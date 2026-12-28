//! `morzedb-cli` binary: interactive SQL shell, local embedded mode, and
//! DB-level metadata `fsck`.

use std::fs;
use std::io::{self, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use cnode::wire::{Anchor, AnchorPeer};
use morze_cli_args::{parse_peer_list, USAGE_EXIT_CODE};
use morzedb_cli::fsck::{gc_orphans_with_seen_state, OrphanSeenState};
use morzedb_cli::{
    check_db_metadata, run_cluster_repl, run_local_repl, ClusterSession, LocalDb, OutputFormat,
};
use morzedb_client::DbClientConfig;
use morzedb_dbnode::LfsFsBackend;

const ENV_MORZEDB_AUTH_TOKEN: &str = "MORZEDB_AUTH_TOKEN";

#[derive(Debug, Parser)]
#[command(name = "morzedb-cli", about = "Interactive SQL CLI and fsck for morzedb")]
struct Cli {
    /// Target dbnode UDP address (cluster mode).
    #[arg(long)]
    dbnode: Option<SocketAddr>,

    /// Path to cnode anchor JSON file.
    #[arg(long, conflicts_with = "cnode_peers")]
    cnode_anchor: Option<PathBuf>,

    /// Comma-separated cnode peers (e.g. "1=127.0.0.1:7001,2=127.0.0.1:7002").
    #[arg(long, conflicts_with = "cnode_anchor")]
    cnode_peers: Option<String>,

    /// Tenant identifier.
    #[arg(long, default_value = "default")]
    tenant: String,

    /// Authentication token (defaults to MORZEDB_AUTH_TOKEN env var).
    #[arg(long)]
    auth_token: Option<String>,

    /// Embedded local database directory (single-node offline mode).
    #[arg(long, conflicts_with_all = ["dbnode", "cnode_anchor", "cnode_peers"])]
    local: Option<PathBuf>,

    /// Execute a single SQL string and exit.
    #[arg(long)]
    exec: Option<String>,

    /// Execute SQL statements from a file and exit.
    #[arg(long)]
    file: Option<PathBuf>,

    /// Output format: table, json, or csv.
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,

    /// Active shard ID for cluster SQL operations.
    #[arg(long, default_value_t = 1)]
    shard_id: u64,

    /// Default table group name for DDL operations.
    #[arg(long, default_value = "default")]
    group: String,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Verify DB-level ShardZero, manifest, SST existence, and outbox metadata.
    Fsck {
        /// Path to cnode anchor JSON file.
        #[arg(long, conflicts_with = "cnode_peers")]
        cnode_anchor: Option<PathBuf>,

        /// Comma-separated cnode peers (e.g. "1=127.0.0.1:7001").
        #[arg(long, conflicts_with = "cnode_anchor")]
        cnode_peers: Option<String>,

        /// Tenant identifier.
        #[arg(long)]
        tenant: Option<String>,

        /// Authentication token (defaults to MORZEDB_AUTH_TOKEN env var).
        #[arg(long)]
        auth_token: Option<String>,

        /// Emit JSON report instead of human-readable text.
        #[arg(long, default_value_t = false)]
        json: bool,

        /// Scan for orphan manifest and SST files (dry-run unless --apply is set).
        #[arg(long, default_value_t = false)]
        gc_orphans: bool,

        /// Delete unpinned orphan files found by --gc-orphans.
        #[arg(long, default_value_t = false)]
        apply: bool,

        /// Path to persisted two-pass orphan GC seen-state JSON file.
        #[arg(long)]
        seen_state: Option<PathBuf>,

        /// Minimum age (ms) an orphan must remain unreferenced before --apply deletes it.
        #[arg(long, default_value_t = 30_000)]
        gc_grace_ms: u64,
    },
}

fn resolve_auth_token(cli_token: Option<String>) -> Option<String> {
    if let Some(tok) = cli_token {
        eprintln!(
            "warning: --auth-token exposes credentials in process arguments; \
             prefer {ENV_MORZEDB_AUTH_TOKEN} env var"
        );
        return Some(tok);
    }
    std::env::var(ENV_MORZEDB_AUTH_TOKEN)
        .ok()
        .filter(|s| !s.is_empty())
}

fn load_anchor(
    anchor_path: Option<&PathBuf>,
    peers_str: Option<&String>,
    auth_token: Option<&String>,
) -> Result<Anchor, String> {
    if let Some(path) = anchor_path {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read --cnode-anchor {}: {e}", path.display()))?;
        let mut anchor: Anchor = serde_json::from_str(&raw)
            .map_err(|e| format!("failed to parse --cnode-anchor {}: {e}", path.display()))?;
        if anchor.auth_token.is_none() {
            anchor.auth_token = auth_token.cloned();
        }
        Ok(anchor)
    } else if let Some(list) = peers_str {
        let specs = parse_peer_list(list).map_err(|e| e.to_string())?;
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
            cluster_uuid: 0,
            peers,
            auth_token: auth_token.cloned(),
            raft_token: None,
        })
    } else {
        Err("must specify --cnode-anchor or --cnode-peers".to_string())
    }
}

fn run() -> Result<i32, (i32, String)> {
    let cli = Cli::parse();

    if let Some(Commands::Fsck {
        cnode_anchor,
        cnode_peers,
        tenant,
        auth_token,
        json,
        gc_orphans: do_gc_orphans,
        apply,
        seen_state,
        gc_grace_ms,
    }) = cli.command
    {
        if apply && !do_gc_orphans {
            return Err((
                USAGE_EXIT_CODE,
                "--apply requires --gc-orphans".to_string(),
            ));
        }
        if apply && gc_grace_ms > 0 && seen_state.is_none() {
            return Err((
                USAGE_EXIT_CODE,
                "--apply with --gc-grace-ms > 0 requires --seen-state <path> \
                 (two-pass seen-state protects in-flight flushes; pass --gc-grace-ms 0 to override)"
                    .to_string(),
            ));
        }
        let token = resolve_auth_token(auth_token.or(cli.auth_token));
        if let Some(ref t) = token {
            if t.is_empty() {
                return Err((USAGE_EXIT_CODE, "--auth-token must not be empty".to_string()));
            }
        }
        let anchor_opt = cnode_anchor.as_ref().or(cli.cnode_anchor.as_ref());
        let peers_opt = cnode_peers.as_ref().or(cli.cnode_peers.as_ref());
        let anchor =
            load_anchor(anchor_opt, peers_opt, token.as_ref()).map_err(|e| (USAGE_EXIT_CODE, e))?;
        let backend = Arc::new(
            LfsFsBackend::from_anchor(anchor)
                .map_err(|e| (1, format!("failed to connect to cnode/lfs: {e}")))?,
        );
        let tenant_eff = tenant.unwrap_or(cli.tenant);
        let mut report =
            check_db_metadata(Arc::clone(&backend) as Arc<dyn morzedb_dbnode::DbFsBackend>, &tenant_eff)
                .map_err(|e| (1, e))?;
        if do_gc_orphans && report.is_ok() {
            let mut seen = match seen_state.as_deref() {
                Some(path) => OrphanSeenState::load_from_path(path).map_err(|e| (1, e))?,
                None => OrphanSeenState::default(),
            };
            let gc_report = gc_orphans_with_seen_state(
                &tenant_eff,
                backend.as_ref(),
                morzedb_dbnode::now_ms(),
                apply,
                &mut seen,
                gc_grace_ms,
            )
            .map_err(|e| (1, format!("orphan GC failed: {e}")))?;
            if let Some(path) = seen_state.as_deref() {
                seen.save_to_path(path).map_err(|e| (1, e))?;
            }
            report.orphan_gc = Some(gc_report);
        }
        if json {
            let text = serde_json::to_string_pretty(&report)
                .map_err(|e| (1, format!("failed to serialize fsck report: {e}")))?;
            println!("{text}");
        } else {
            print!("{}", report.format_human());
            if let Some(ref gc) = report.orphan_gc {
                print!("{}", gc.format_human());
            }
        }
        if !report.is_ok() {
            return Ok(1);
        }
        return Ok(0);
    }

    if cli.local.is_some() && cli.dbnode.is_some() {
        return Err((
            USAGE_EXIT_CODE,
            "--local and --dbnode are mutually exclusive".to_string(),
        ));
    }

    if let Some(ref local_dir) = cli.local {
        let mut db = LocalDb::open(local_dir).map_err(|e| (1, e.to_string()))?;
        if db.truncated_tail_ignored() {
            eprintln!("warning: ignored truncated or corrupt final WAL tail record on open");
        }
        if let Some(ref sql) = cli.exec {
            let out = db
                .execute_script(sql, cli.format)
                .map_err(|e| (1, e.to_string()))?;
            print!("{out}");
            return Ok(0);
        }
        if let Some(ref path) = cli.file {
            let sql = fs::read_to_string(path)
                .map_err(|e| (1, format!("failed to read '{}': {e}", path.display())))?;
            let out = db
                .execute_script(&sql, cli.format)
                .map_err(|e| (1, e.to_string()))?;
            print!("{out}");
            return Ok(0);
        }
        let stdin = io::stdin();
        let mut stdout = io::stdout();
        run_local_repl(&mut db, BufReader::new(stdin.lock()), &mut stdout, cli.format)
            .map_err(|e| (1, e.to_string()))?;
        return Ok(0);
    }

    let token = resolve_auth_token(cli.auth_token);
    if let Some(ref t) = token {
        if t.is_empty() {
            return Err((USAGE_EXIT_CODE, "--auth-token must not be empty".to_string()));
        }
    }

    let anchor_opt = if cli.cnode_anchor.is_some() || cli.cnode_peers.is_some() {
        Some(
            load_anchor(
                cli.cnode_anchor.as_ref(),
                cli.cnode_peers.as_ref(),
                token.as_ref(),
            )
            .map_err(|e| (USAGE_EXIT_CODE, e))?,
        )
    } else {
        None
    };

    if cli.dbnode.is_none() && anchor_opt.is_none() {
        return Err((
            USAGE_EXIT_CODE,
            "must specify --local <dir>, --dbnode <addr>, --cnode-anchor <path>, or --cnode-peers"
                .to_string(),
        ));
    }

    let mut cfg = DbClientConfig::default().with_tenant_id(cli.tenant);
    if let Some(addr) = cli.dbnode {
        cfg.seed_addrs.push(addr);
    }
    if let Some(anchor) = anchor_opt {
        if token.is_none() {
            if let Some(ref atok) = anchor.auth_token {
                let bytes = atok.as_bytes().to_vec();
                cfg = cfg
                    .with_auth_token(bytes.clone())
                    .with_transport_auth_token(bytes);
            }
        }
        cfg = cfg.with_cnode_anchor(anchor);
    }
    if let Some(tok) = token {
        let bytes = tok.into_bytes();
        cfg = cfg
            .with_auth_token(bytes.clone())
            .with_transport_auth_token(bytes);
    }

    let mut session = ClusterSession::connect(cfg, cli.shard_id, cli.group, cli.format)
        .map_err(|e| (1, e.to_string()))?;
    if let Some(ref sql) = cli.exec {
        let out = session.execute_script(sql).map_err(|e| (1, e.to_string()))?;
        print!("{out}");
        return Ok(0);
    }
    if let Some(ref path) = cli.file {
        let sql = fs::read_to_string(path)
            .map_err(|e| (1, format!("failed to read '{}': {e}", path.display())))?;
        let out = session
            .execute_script(&sql)
            .map_err(|e| (1, e.to_string()))?;
        print!("{out}");
        return Ok(0);
    }

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    run_cluster_repl(&mut session, BufReader::new(stdin.lock()), &mut stdout)
        .map_err(|e| (1, e.to_string()))?;
    Ok(0)
}

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err((code, msg)) => {
            eprintln!("error: {msg}");
            std::process::exit(code);
        }
    }
}
