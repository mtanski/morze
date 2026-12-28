//! `morzedb-bench` binary: end-to-end OLTP benchmark supporting external
//! clusters (`--dbnode`) and self-contained `--embedded-lfs` mode.

use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use morze_cli_args::USAGE_EXIT_CODE;
use morzedb_bench::{run_workload, BenchConfig, EmbeddedLfsCluster, Workload};

const ENV_MORZEDB_AUTH_TOKEN: &str = "MORZEDB_AUTH_TOKEN";

#[derive(Debug, Parser)]
#[command(name = "morzedb-bench", about = "End-to-end OLTP benchmark for morzedb")]
struct Cli {
    /// Target dbnode UDP address (external cluster mode).
    #[arg(long, conflicts_with = "embedded_lfs")]
    dbnode: Option<SocketAddr>,

    /// Spawn an in-process cnode + ExtentFs snode + lfsnode + dbnode on tmpfs.
    #[arg(long, default_value_t = false)]
    embedded_lfs: bool,

    /// Number of dbnode lanes in --embedded-lfs mode.
    #[arg(long, default_value_t = 2)]
    embedded_lanes: usize,

    /// Tenant identifier.
    #[arg(long, default_value = "default")]
    tenant: String,

    /// Authentication token (defaults to MORZEDB_AUTH_TOKEN env var).
    #[arg(long)]
    auth_token: Option<String>,

    /// Target shard ID.
    #[arg(long, default_value_t = 1)]
    shard_id: u64,

    /// Table group name used when creating bench_kv.
    #[arg(long, default_value = "bench")]
    group: String,

    /// OLTP workload pattern.
    #[arg(long, value_enum, default_value_t = Workload::Mixed)]
    workload: Workload,

    /// Number of rows to seed.
    #[arg(long, default_value_t = 100)]
    rows: usize,

    /// Total number of workload operations to execute.
    #[arg(long, default_value_t = 500)]
    ops: usize,

    /// Number of concurrent client threads.
    #[arg(long, default_value_t = 1)]
    threads: usize,

    /// Fraction of reads in mixed workload [0.0, 1.0].
    #[arg(long, default_value_t = 0.8)]
    read_ratio: f64,

    /// Value payload size in bytes.
    #[arg(long, default_value_t = 64)]
    value_bytes: usize,

    /// Per-RPC timeout in milliseconds.
    #[arg(long, default_value_t = 10_000)]
    timeout_ms: u64,

    /// Skip table creation and initial seeding.
    #[arg(long, default_value_t = false)]
    skip_seed: bool,

    /// Emit JSON report instead of human-readable output.
    #[arg(long, default_value_t = false)]
    json: bool,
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

fn run() -> Result<i32, (i32, String)> {
    let cli = Cli::parse();
    if !cli.embedded_lfs && cli.dbnode.is_none() {
        return Err((
            USAGE_EXIT_CODE,
            "must specify either --dbnode <addr> or --embedded-lfs".to_string(),
        ));
    }
    let token = resolve_auth_token(cli.auth_token);
    if let Some(ref t) = token {
        if t.is_empty() {
            return Err((USAGE_EXIT_CODE, "--auth-token must not be empty".to_string()));
        }
    }

    if cli.embedded_lfs && cli.embedded_lanes == 0 {
        return Err((
            USAGE_EXIT_CODE,
            "--embedded-lanes must be >= 1".to_string(),
        ));
    }

    let placeholder_addr = SocketAddr::from(([127, 0, 0, 1], 1));
    let pre_cfg = BenchConfig {
        dbnode_addr: cli.dbnode.unwrap_or(placeholder_addr),
        tenant_id: cli.tenant.clone(),
        auth_token: token.clone(),
        shard_id: cli.shard_id,
        group_name: cli.group.clone(),
        workload: cli.workload,
        rows: cli.rows,
        ops: cli.ops,
        threads: cli.threads,
        read_ratio: cli.read_ratio,
        value_bytes: cli.value_bytes,
        request_timeout: Duration::from_millis(cli.timeout_ms.max(1)),
        skip_seed: cli.skip_seed,
        embedded_lfs: cli.embedded_lfs,
    };
    pre_cfg.validate().map_err(|e| (USAGE_EXIT_CODE, e))?;

    let (embedded, dbnode_addr, effective_token) = if cli.embedded_lfs {
        let cluster =
            EmbeddedLfsCluster::spawn(&cli.tenant, &cli.group, token.as_deref(), cli.embedded_lanes)
                .map_err(|e| (1, format!("failed to start embedded LFS cluster: {e}")))?;
        let addr = cluster.dbnode_addr();
        let tok = cluster.auth_token().map(str::to_string);
        (Some(cluster), addr, tok)
    } else {
        let Some(addr) = cli.dbnode else {
            return Err((USAGE_EXIT_CODE, "missing --dbnode address".to_string()));
        };
        (None, addr, token)
    };

    let cfg = BenchConfig {
        dbnode_addr,
        auth_token: effective_token,
        ..pre_cfg
    };
    cfg.validate().map_err(|e| (USAGE_EXIT_CODE, e))?;

    let report = run_workload(&cfg).map_err(|e| (1, e))?;
    drop(embedded);

    if cli.json {
        let text = serde_json::to_string_pretty(&report)
            .map_err(|e| (1, format!("serialize JSON report: {e}")))?;
        println!("{text}");
    } else {
        print!("{}", report.format_human());
    }
    Ok(if report.errors == 0 { 0 } else { 1 })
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
