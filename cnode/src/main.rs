//! `cnode` control-plane CLI binary.
//!
//! Subcommands:
//! - `cnode init --peers 1=127.0.0.1:9201,... --out anchor.json`
//! - `cnode serve --id <u64> --anchor anchor.json --data <path.redb> --bind <ip:port>`

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};
use cnode::node::{CnodeConfig, CnodeServer, CNODE_COUNTER_DEFS, DEFAULT_DOWN_OUT_GRACE_MS};
use cnode::wire::{Anchor, AnchorPeer};
use morze_logging::{LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE};
use morze_metrics::{
    GaugeAgg, GaugeDef, MetricsRegistry, MetricsServer, MetricsServerConfig, OffLaneRuntime,
};

const GAUGE_DEFS: &[GaugeDef] = &[
    GaugeDef::new("ready", "Whether the cnode server is ready (1 or 0).", GaugeAgg::Max),
    GaugeDef::new(
        "start_time_seconds",
        "Unix timestamp in seconds when the cnode server became ready.",
        GaugeAgg::Max,
    ),
];
const GAUGE_READY: usize = 0;
const GAUGE_START_TIME_S: usize = 1;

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
        /// Optional path to write the generated token (or read an existing token when not generating).
        #[arg(long)]
        auth_token_file: Option<PathBuf>,
        /// Explicitly generate a random 32-byte hex-encoded cluster auth token (the default).
        #[arg(long, default_value_t = false, conflicts_with = "no_auth_token")]
        generate_auth_token: bool,
        /// Explicitly opt out of generating an auth token (for unauthenticated test anchors).
        #[arg(long, default_value_t = false, conflicts_with = "generate_auth_token")]
        no_auth_token: bool,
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
        /// Optional shared auth token overriding `anchor.auth_token`.
        #[arg(long, env = "MORZE_AUTH_TOKEN")]
        auth_token: Option<String>,
        /// Explicitly allow serving without any configured auth or Raft token (unsafe; tests/dev only).
        #[arg(long, default_value_t = false)]
        allow_unauthenticated: bool,
        /// Optional HTTP bind address for Prometheus `/metrics` and `/debug/*`.
        #[arg(long = "metrics-bind", alias = "http-bind")]
        metrics_bind: Option<SocketAddr>,
        /// Emit per-lane Prometheus series by default on `/metrics`.
        #[arg(long, default_value_t = false)]
        metrics_per_lane: bool,
        /// Optional PEM certificate chain enabling HTTPS on `--metrics-bind`.
        #[arg(long)]
        http_tls_cert: Option<PathBuf>,
        /// Optional PEM private key enabling HTTPS on `--metrics-bind`.
        #[arg(long)]
        http_tls_key: Option<PathBuf>,
        /// Optional PEM client CA bundle enabling mTLS on `--metrics-bind`.
        #[arg(long)]
        http_tls_client_ca: Option<PathBuf>,
        /// Structured log level: off, error, warn, info, debug, or trace.
        #[arg(long, default_value = "info")]
        log_level: String,
        /// Optional log file path (defaults to stderr).
        #[arg(long)]
        log_file: Option<PathBuf>,
        /// Grace window in ms before a `Down` node's `In` devices are marked `Out` (`0` disables).
        #[arg(long, default_value_t = DEFAULT_DOWN_OUT_GRACE_MS)]
        down_out_grace_ms: u64,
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
            raft_secret: None,
        });
    }
    if peers.is_empty() {
        return Err("at least one peer is required".to_string());
    }
    Ok(peers)
}

fn shutdown_observability(
    metrics_server: &mut Option<MetricsServer>,
    offlane: &mut Option<OffLaneRuntime>,
    logger: Arc<LoggerSystem>,
) {
    if let Some(mut msrv) = metrics_server.take() {
        msrv.shutdown();
    }
    if let Some(mut rt) = offlane.take() {
        rt.shutdown();
    }
    if let Ok(mut sys) = Arc::try_unwrap(logger) {
        sys.shutdown();
    }
}

struct ServeArgs {
    id: u64,
    anchor_path: PathBuf,
    data: PathBuf,
    bind: SocketAddr,
    auth_token_override: Option<String>,
    allow_unauthenticated: bool,
    metrics_bind: Option<SocketAddr>,
    metrics_per_lane: bool,
    http_tls_cert: Option<PathBuf>,
    http_tls_key: Option<PathBuf>,
    http_tls_client_ca: Option<PathBuf>,
    log_level: String,
    log_file: Option<PathBuf>,
    down_out_grace_ms: u64,
}

fn validate_serve_auth(
    auth_token: Option<&str>,
    anchor: &Anchor,
    allow_unauthenticated: bool,
) -> Result<(), String> {
    let has_client_auth = auth_token.is_some_and(|t| !t.is_empty());
    let has_raft_auth = anchor
        .raft_token
        .as_deref()
        .is_some_and(|t| !t.is_empty())
        || anchor
            .peers
            .iter()
            .any(|p| p.raft_secret.as_deref().is_some_and(|s| !s.is_empty()));
    if !has_client_auth && !has_raft_auth && !allow_unauthenticated {
        return Err(
            "refusing to start cnode serve without authentication: set auth_token/raft_token in anchor.json, pass --auth-token / MORZE_AUTH_TOKEN, or pass --allow-unauthenticated for local tests"
                .to_string(),
        );
    }
    Ok(())
}

fn serve(args: ServeArgs) -> Result<(), String> {
    let parsed_level = LogLevel::parse_level(&args.log_level).ok_or_else(|| {
        format!(
            "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
            args.log_level
        )
    })?;
    let log_output = match args.log_file {
        Some(path) => LogOutput::File(path),
        None => LogOutput::Stderr,
    };

    if args.http_tls_cert.is_some() != args.http_tls_key.is_some() {
        return Err("--http-tls-cert and --http-tls-key must be provided together".to_string());
    }
    if args.http_tls_client_ca.is_some() && args.http_tls_cert.is_none() {
        return Err("--http-tls-client-ca requires --http-tls-cert and --http-tls-key".to_string());
    }

    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stop))
        .map_err(|e| format!("failed to register SIGTERM handler: {e}"))?;
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stop))
        .map_err(|e| format!("failed to register SIGINT handler: {e}"))?;

    // Load Anchor before starting MetricsServer so debug_auth_token is wired immediately.
    let anchor = Anchor::load(&args.anchor_path).map_err(|e| {
        format!(
            "failed to load anchor {}: {e}",
            args.anchor_path.display()
        )
    })?;
    let auth_token = args
        .auth_token_override
        .filter(|t| !t.is_empty())
        .or_else(|| anchor.auth_token.clone().filter(|t| !t.is_empty()));
    validate_serve_auth(auth_token.as_deref(), &anchor, args.allow_unauthenticated)?;

    let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
        num_lanes: 2,
        level: parsed_level,
        output: log_output,
        ..LoggerConfig::default()
    })
    .map_err(|e| format!("failed to start logger: {e}"))?;
    let logger = Arc::new(logger_sys);
    let mut lifecycle_log = lane_loggers
        .pop()
        .ok_or_else(|| "logger started without lifecycle logger".to_string())?;
    let raft_log = lane_loggers
        .pop()
        .ok_or_else(|| "logger started without raft logger".to_string())?;

    let registry = Arc::new(MetricsRegistry::new(
        "cnode",
        CNODE_COUNTER_DEFS,
        GAUGE_DEFS,
        &[],
        1,
    ));
    let (mut offlane, mut metrics_server) = if let Some(mbind) = args.metrics_bind {
        let rt = match OffLaneRuntime::start("cnode-offlane") {
            Ok(rt) => rt,
            Err(e) => {
                drop(raft_log);
                drop(lifecycle_log);
                shutdown_observability(&mut None, &mut None, logger);
                return Err(format!("failed to start off-lane runtime: {e}"));
            }
        };
        let log_for_dump = Arc::clone(&logger);
        let mut mcfg = MetricsServerConfig::new(mbind);
        mcfg.default_per_lane = args.metrics_per_lane;
        mcfg.debug_auth_token = auth_token.clone();
        mcfg.log_control = Some(logger.control());
        mcfg.runtime = Some(rt.handle().clone());
        if let (Some(cert), Some(key)) = (&args.http_tls_cert, &args.http_tls_key) {
            if let Err(e) =
                mcfg.set_tls_pem_files(cert, key, args.http_tls_client_ca.as_deref())
            {
                drop(raft_log);
                drop(lifecycle_log);
                let mut rt_opt = Some(rt);
                shutdown_observability(&mut None, &mut rt_opt, logger);
                return Err(format!("failed to configure metrics server TLS: {e}"));
            }
        }
        mcfg.debug_logs_fn = Some(Arc::new(move |limit: usize, format: LogFormat| {
            log_for_dump.dump_flight_recorder(limit, format)
        }));
        match MetricsServer::start(Arc::clone(&registry), mcfg) {
            Ok(srv) => (Some(rt), Some(srv)),
            Err(e) => {
                drop(raft_log);
                drop(lifecycle_log);
                let mut rt_opt = Some(rt);
                shutdown_observability(&mut None, &mut rt_opt, logger);
                return Err(format!("failed to start metrics server on {mbind}: {e}"));
            }
        }
    } else {
        (None, None)
    };

    let mut cfg = CnodeConfig::new(args.id, anchor, args.data, args.bind);
    cfg.auth_token = auth_token;
    cfg.down_out_grace_ms = args.down_out_grace_ms;
    cfg.metrics = Some(Arc::clone(&registry));
    cfg.logger = Some(raft_log);
    let mut srv = match CnodeServer::new(cfg) {
        Ok(s) => s,
        Err(e) => {
            drop(lifecycle_log);
            shutdown_observability(&mut metrics_server, &mut offlane, logger);
            return Err(format!("failed to start cnode {}: {e}", args.id));
        }
    };
    let now_dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    registry.store_gauge(0, GAUGE_READY, 1);
    registry.store_gauge(0, GAUGE_START_TIME_S, now_dur.as_secs());
    registry.set_ready(true);
    lifecycle_log.info(
        now_dur.as_micros() as u64,
        TAG_LIFECYCLE,
        0,
        0,
        args.id as i64,
        0,
        "cnode started",
    );
    println!("cnode {} serving on {}", args.id, srv.local_addr());

    let run_res = srv.run(stop);

    registry.set_ready(false);
    registry.store_gauge(0, GAUGE_READY, 0);
    let end_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64;
    lifecycle_log.info(
        end_us,
        TAG_LIFECYCLE,
        0,
        0,
        args.id as i64,
        0,
        "cnode stopped",
    );
    drop(lifecycle_log);
    drop(srv);
    shutdown_observability(&mut metrics_server, &mut offlane, logger);
    run_res.map_err(|e| format!("cnode {} exited with fatal error: {e}", args.id))
}

fn generate_auth_token() -> Result<String, String> {
    use std::io::Read;
    let mut bytes = [0u8; 32];
    let mut urandom = std::fs::File::open("/dev/urandom")
        .map_err(|e| format!("failed to open /dev/urandom: {e}"))?;
    urandom
        .read_exact(&mut bytes)
        .map_err(|e| format!("failed to read random bytes from /dev/urandom: {e}"))?;
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    Ok(out)
}

fn write_auth_token_file(path: &Path, token: &str) -> Result<(), String> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts
        .open(path)
        .map_err(|e| format!("failed to open auth token file {}: {e}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("failed to chmod auth token file {}: {e}", path.display()))?;
    }
    file.write_all(token.as_bytes())
        .map_err(|e| format!("failed to write auth token file {}: {e}", path.display()))?;
    file.sync_all()
        .map_err(|e| format!("failed to sync auth token file {}: {e}", path.display()))?;
    Ok(())
}

fn resolve_init_auth_token(
    auth_token_file: Option<&Path>,
    generate_flag: bool,
    no_auth_token: bool,
) -> Result<Option<String>, String> {
    if no_auth_token {
        return Ok(None);
    }
    if generate_flag || auth_token_file.is_none() {
        let token = generate_auth_token()?;
        if let Some(path) = auth_token_file {
            write_auth_token_file(path, &token)?;
        }
        return Ok(Some(token));
    }
    if let Some(path) = auth_token_file {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read auth token file {}: {e}", path.display()))?;
        let token = raw.trim().to_string();
        if token.is_empty() {
            return Err(format!("auth token file {} is empty", path.display()));
        }
        return Ok(Some(token));
    }
    Ok(None)
}

fn resolve_init_tokens(
    auth_token_file: Option<&Path>,
    generate_flag: bool,
    no_auth_token: bool,
) -> Result<(Option<String>, Option<String>), String> {
    if no_auth_token {
        return Ok((None, None));
    }
    let auth_token = resolve_init_auth_token(auth_token_file, generate_flag, false)?;
    let raft_token = Some(generate_auth_token()?);
    Ok((auth_token, raft_token))
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.cmd {
        Command::Init {
            peers,
            out,
            auth_token_file,
            generate_auth_token,
            no_auth_token,
        } => {
            let peers = match parse_peers(&peers) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("cnode init error: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let (auth_token, raft_token) = match resolve_init_tokens(
                auth_token_file.as_deref(),
                generate_auth_token,
                no_auth_token,
            ) {
                Ok(toks) => toks,
                Err(e) => {
                    eprintln!("cnode init error: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let cluster_uuid = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let has_auth_token = auth_token.is_some();
            let has_raft_token = raft_token.is_some();
            let anchor = Anchor {
                cluster_uuid,
                peers,
                auth_token,
                raft_token,
            };
            if let Err(e) = anchor.save(&out) {
                eprintln!("failed to save anchor to {}: {e}", out.display());
                return ExitCode::FAILURE;
            }
            println!(
                "initialized anchor {} (cluster_uuid={}, peers={}, auth_token={}, raft_token={})",
                out.display(),
                anchor.cluster_uuid,
                anchor.peers.len(),
                if has_auth_token { "configured" } else { "none" },
                if has_raft_token { "configured" } else { "none" }
            );
            ExitCode::SUCCESS
        }
        Command::Serve {
            id,
            anchor,
            data,
            bind,
            auth_token,
            allow_unauthenticated,
            metrics_bind,
            metrics_per_lane,
            http_tls_cert,
            http_tls_key,
            http_tls_client_ca,
            log_level,
            log_file,
            down_out_grace_ms,
        } => match serve(ServeArgs {
            id,
            anchor_path: anchor,
            data,
            bind,
            auth_token_override: auth_token,
            allow_unauthenticated,
            metrics_bind,
            metrics_per_lane,
            http_tls_cert,
            http_tls_key,
            http_tls_client_ca,
            log_level,
            log_file,
            down_out_grace_ms,
        }) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("{e}");
                ExitCode::FAILURE
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn generate_auth_token_is_64_hex_and_unique() {
        let a = generate_auth_token().expect("generate token a");
        let b = generate_auth_token().expect("generate token b");
        assert_eq!(a.len(), 64);
        assert_eq!(b.len(), 64);
        assert!(a.bytes().all(|c| c.is_ascii_hexdigit()));
        assert!(b.bytes().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }

    #[test]
    fn init_generates_auth_token_by_default_and_respects_no_auth_token() {
        let (default_tok, default_raft_tok) =
            resolve_init_tokens(None, false, false).expect("default init");
        let default_tok = default_tok.expect("default must generate auth token");
        let default_raft_tok = default_raft_tok.expect("default must generate raft token");
        assert_eq!(default_tok.len(), 64);
        assert_eq!(default_raft_tok.len(), 64);
        assert!(default_tok.bytes().all(|c| c.is_ascii_hexdigit()));
        assert!(default_raft_tok.bytes().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(default_tok, default_raft_tok);

        let (opt_out, opt_out_raft) =
            resolve_init_tokens(None, false, true).expect("no-auth-token init");
        assert!(opt_out.is_none());
        assert!(opt_out_raft.is_none());
    }

    #[test]
    fn cli_parses_init_auth_token_flags() {
        let cli = Cli::try_parse_from([
            "cnode",
            "init",
            "--peers",
            "1=127.0.0.1:9201",
            "--out",
            "/tmp/anchor.json",
            "--auth-token-file",
            "/tmp/token",
            "--generate-auth-token",
        ])
        .expect("parse cnode init");
        match cli.cmd {
            Command::Init {
                auth_token_file,
                generate_auth_token,
                no_auth_token,
                ..
            } => {
                assert_eq!(auth_token_file, Some(PathBuf::from("/tmp/token")));
                assert!(generate_auth_token);
                assert!(!no_auth_token);
            }
            other => panic!("expected Init, got {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "cnode",
            "init",
            "--peers",
            "1=127.0.0.1:9201",
            "--out",
            "/tmp/anchor.json",
            "--no-auth-token",
        ])
        .expect("parse cnode init --no-auth-token");
        match cli.cmd {
            Command::Init { no_auth_token, .. } => assert!(no_auth_token),
            other => panic!("expected Init, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn write_auth_token_file_sets_0600_and_loads_back() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().expect("create temp dir");
        let path = dir.path().join("auth.token");
        let tok = resolve_init_auth_token(Some(&path), true, false)
            .expect("generate and write")
            .expect("token present");
        let mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        let loaded = resolve_init_auth_token(Some(&path), false, false)
            .expect("load token")
            .expect("token present");
        assert_eq!(loaded, tok);
    }

    fn test_anchor(
        auth_token: Option<&str>,
        raft_token: Option<&str>,
        peer_secret: Option<&str>,
    ) -> Anchor {
        Anchor {
            cluster_uuid: 1,
            peers: vec![AnchorPeer {
                id: 1,
                addr: "127.0.0.1:9201".to_string(),
                raft_secret: peer_secret.map(str::to_string),
            }],
            auth_token: auth_token.map(str::to_string),
            raft_token: raft_token.map(str::to_string),
        }
    }

    #[test]
    fn cli_parses_serve_allow_unauthenticated_flag() {
        let cli = Cli::try_parse_from([
            "cnode",
            "serve",
            "--id",
            "1",
            "--anchor",
            "/tmp/anchor.json",
            "--data",
            "/tmp/cnode.redb",
            "--bind",
            "127.0.0.1:9201",
            "--allow-unauthenticated",
        ])
        .expect("parse cnode serve --allow-unauthenticated");
        match cli.cmd {
            Command::Serve {
                allow_unauthenticated,
                ..
            } => assert!(allow_unauthenticated),
            other => panic!("expected Serve, got {other:?}"),
        }
    }

    #[test]
    fn validate_serve_auth_fails_closed_without_tokens_or_opt_out() {
        let empty = test_anchor(None, None, None);
        assert!(validate_serve_auth(None, &empty, false).is_err());
        assert!(validate_serve_auth(Some(""), &empty, false).is_err());
        assert!(validate_serve_auth(None, &empty, true).is_ok());

        assert!(validate_serve_auth(Some("client-tok"), &empty, false).is_ok());
        assert!(validate_serve_auth(None, &test_anchor(None, Some("raft-tok"), None), false).is_ok());
        assert!(
            validate_serve_auth(None, &test_anchor(None, None, Some("peer-secret")), false).is_ok()
        );
    }
}
