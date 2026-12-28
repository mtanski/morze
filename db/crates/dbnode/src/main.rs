//! CLI entrypoint for the `dbnode` metadata server binary.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use morze_auth::{AclRule, Action, PolicyAclAuthorizer, Principal, StaticTokenAuth};
use morze_cnode_proto::wire::{Anchor, AnchorPeer};
use morzedb_dbnode::server::ServerRuntimeOptions;
use morzedb_dbnode::{
    DbnodeConfig, DbnodeServer, InMemoryClusterStore, LaneAuth, RealClusterStore,
};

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

struct CliOptions {
    cfg: DbnodeConfig,
    cnode_anchor: Option<PathBuf>,
    auth_token: Option<String>,
    runtime_opts: ServerRuntimeOptions,
}

fn build_lane_auth(tenant_id: &str, auth_token: Option<&str>) -> Result<LaneAuth, String> {
    let Some(token) = auth_token.filter(|t| !t.is_empty()) else {
        return Ok(LaneAuth::default());
    };
    let mut authn = StaticTokenAuth::new();
    authn
        .try_add_token(
            token.as_bytes().to_vec(),
            Principal {
                subject_id: "cluster-token".to_string(),
                tenant_id: tenant_id.to_string(),
                roles: vec!["admin".to_string()],
                expires_at_ms: None,
            },
        )
        .map_err(|e| format!("invalid --auth-token: {e}"))?;
    let mut authz = PolicyAclAuthorizer::new();
    authz.add_rule(AclRule::new(
        "admin",
        vec![Action::Read, Action::Write, Action::Ddl, Action::Admin],
    ));
    Ok(LaneAuth {
        authenticator: Arc::new(authn),
        authorizer: Arc::new(authz),
    })
}

fn load_anchor(path: &Path) -> Result<Anchor, String> {
    Anchor::load(path)
        .map_err(|e| format!("failed to load --cnode-anchor '{}': {e}", path.display()))
}

fn parse_cluster_uuid(raw: &str) -> Result<u128, String> {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed.strip_prefix("0x") {
        u128::from_str_radix(hex, 16)
            .map_err(|e| format!("invalid hex --cluster-uuid '{raw}': {e}"))
    } else {
        trimmed
            .parse::<u128>()
            .map_err(|e| format!("invalid --cluster-uuid '{raw}': {e}"))
    }
}

fn parse_args() -> Result<CliOptions, String> {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();

    // Pre-scan for --config so subsequent CLI flags override TOML values.
    let mut cfg = DbnodeConfig::default();
    let mut i = 0usize;
    while i < raw_args.len() {
        if raw_args[i] == "--config" {
            let path = raw_args
                .get(i + 1)
                .ok_or_else(|| "missing value for flag '--config'".to_string())?;
            cfg = DbnodeConfig::from_toml(Path::new(path))?;
            i += 2;
            continue;
        }
        i += 1;
    }

    let mut cnode_anchor: Option<PathBuf> = None;
    let mut auth_token: Option<String> = None;
    let mut idle_poll_time_us: Option<u64> = None;
    let mut poll_mode: Option<String> = None;
    #[cfg(feature = "http-tls")]
    let mut http_tls_cert: Option<PathBuf> = None;
    #[cfg(feature = "http-tls")]
    let mut http_tls_key: Option<PathBuf> = None;
    let mut args = raw_args.into_iter();
    while let Some(flag) = args.next() {
        let mut val = || {
            args.next()
                .ok_or_else(|| format!("missing value for flag '{flag}'"))
        };
        match flag.as_str() {
            "--config" => {
                let _ = val()?;
            }
            "--id" => {
                cfg.node_id = val()?
                    .parse()
                    .map_err(|e| format!("invalid --id: {e}"))?;
            }
            "--tenant-id" => {
                cfg.tenant_id = val()?;
            }
            "--pool-id" => {
                cfg.pool_id = val()?
                    .parse()
                    .map_err(|e| format!("invalid --pool-id: {e}"))?;
            }
            "--cluster-uuid" => {
                cfg.cluster_uuid = parse_cluster_uuid(&val()?)?;
            }
            "--bind" => {
                cfg.bind_addr = val()?
                    .parse::<SocketAddr>()
                    .map_err(|e| format!("invalid --bind: {e}"))?;
            }
            "--cnode-anchor" => {
                cnode_anchor = Some(PathBuf::from(val()?));
            }
            "--auth-token" => {
                auth_token = Some(val()?);
            }
            other_flag if other_flag.starts_with("--auth-token=") => {
                auth_token = Some(other_flag["--auth-token=".len()..].to_string());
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
            "--failover-poll-ms" => {
                cfg.failover_poll_ms = val()?
                    .parse()
                    .map_err(|e| format!("invalid --failover-poll-ms: {e}"))?;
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
            "--metrics-bind" => {
                cfg.metrics_bind = Some(
                    val()?
                        .parse::<SocketAddr>()
                        .map_err(|e| format!("invalid --metrics-bind: {e}"))?,
                );
            }
            "--metrics-per-lane" => {
                cfg.metrics_per_lane = true;
            }
            "--log-level" => {
                cfg.log_level = val()?;
            }
            "--log-file" => {
                cfg.log_file = Some(PathBuf::from(val()?));
            }
            "--slow-query-ms" => {
                cfg.slow_query_ms = val()?
                    .parse()
                    .map_err(|e| format!("invalid --slow-query-ms: {e}"))?;
            }
            "--nvme-cache-path" => {
                cfg.nvme_cache_path = Some(PathBuf::from(val()?));
            }
            "--nvme-cache-max-bytes" => {
                cfg.nvme_cache_max_bytes = val()?
                    .parse()
                    .map_err(|e| format!("invalid --nvme-cache-max-bytes: {e}"))?;
            }
            "--idle-poll-time-us" => {
                idle_poll_time_us = Some(
                    val()?
                        .parse()
                        .map_err(|e| format!("invalid --idle-poll-time-us: {e}"))?,
                );
            }
            "--poll-mode" => {
                let mode = val()?.to_ascii_lowercase();
                match mode.as_str() {
                    "eventfd" | "adaptive" | "busy" => poll_mode = Some(mode),
                    other => {
                        return Err(format!(
                            "invalid --poll-mode '{other}': expected eventfd, adaptive, or busy"
                        ));
                    }
                }
            }
            #[cfg(feature = "http-tls")]
            "--http-tls-cert" => {
                http_tls_cert = Some(PathBuf::from(val()?));
            }
            #[cfg(feature = "http-tls")]
            "--http-tls-key" => {
                http_tls_key = Some(PathBuf::from(val()?));
            }
            "-h" | "--help" => {
                #[cfg(feature = "http-tls")]
                println!(
                    "usage: dbnode [--config PATH] [--id N] [--tenant-id ID] [--pool-id N] \
                     [--cluster-uuid U128] [--bind ADDR] [--cnode-anchor PATH] [--cnode-peers A,B] \
                     [--data-dir PATH] [--lanes N] [--lease-ttl-ms MS] [--failover-poll-ms MS] [--max-open-shards N] \
                     [--split-threshold-bytes N] [--metrics-bind ADDR] [--metrics-per-lane] \
                     [--log-level LEVEL] [--log-file PATH] [--slow-query-ms MS] \
                     [--nvme-cache-path DIR] [--nvme-cache-max-bytes N] \
                     [--idle-poll-time-us US] [--poll-mode MODE] \
                     [--http-tls-cert PATH] [--http-tls-key PATH]"
                );
                #[cfg(not(feature = "http-tls"))]
                println!(
                    "usage: dbnode [--config PATH] [--id N] [--tenant-id ID] [--pool-id N] \
                     [--cluster-uuid U128] [--bind ADDR] [--cnode-anchor PATH] [--cnode-peers A,B] \
                     [--data-dir PATH] [--lanes N] [--lease-ttl-ms MS] [--failover-poll-ms MS] [--max-open-shards N] \
                     [--split-threshold-bytes N] [--metrics-bind ADDR] [--metrics-per-lane] \
                     [--log-level LEVEL] [--log-file PATH] [--slow-query-ms MS] \
                     [--nvme-cache-path DIR] [--nvme-cache-max-bytes N] \
                     [--idle-poll-time-us US] [--poll-mode MODE]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown flag '{other}'")),
        }
    }

    cfg.validate()?;
    let resolved_idle_poll_us = match (idle_poll_time_us, poll_mode.as_deref()) {
        (Some(us), _) => us,
        (None, Some("eventfd")) | (None, None) => 0,
        (None, Some("adaptive")) => 50,
        (None, Some("busy")) => 500,
        (None, Some(_)) => 0,
    };
    #[cfg(feature = "http-tls")]
    if http_tls_cert.is_some() ^ http_tls_key.is_some() {
        return Err("both --http-tls-cert and --http-tls-key must be provided together".to_string());
    }
    if auth_token.is_none() {
        if let Ok(tok) = std::env::var("MORZEDB_AUTH_TOKEN") {
            if !tok.is_empty() {
                auth_token = Some(tok);
            }
        }
    }
    let runtime_opts = ServerRuntimeOptions {
        idle_poll_time_us: resolved_idle_poll_us,
        auth_token: auth_token.clone().map(String::into_bytes),
        #[cfg(feature = "http-tls")]
        http_tls_cert,
        #[cfg(feature = "http-tls")]
        http_tls_key,
    };
    Ok(CliOptions {
        cfg,
        cnode_anchor,
        auth_token,
        runtime_opts,
    })
}

fn main() {
    let opts = match parse_args() {
        Ok(o) => o,
        Err(e) => {
            eprintln!("dbnode: {e}");
            std::process::exit(2);
        }
    };
    let mut cfg = opts.cfg;
    let runtime_opts = opts.runtime_opts;
    let auth_token = opts.auth_token;
    let lane_auth = match build_lane_auth(&cfg.tenant_id, auth_token.as_deref()) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("dbnode: {e}");
            std::process::exit(2);
        }
    };

    let server = if let Some(anchor_path) = opts.cnode_anchor {
        match load_anchor(&anchor_path) {
            Ok(anchor) => {
                if cfg.cluster_uuid == 0 {
                    cfg.cluster_uuid = anchor.cluster_uuid;
                }
                let tenant_id = cfg.tenant_id.clone();
                let pool_id = cfg.pool_id;
                let cluster_uuid = cfg.cluster_uuid;
                let effective_auth = auth_token.clone().or(anchor.auth_token);
                match RealClusterStore::connect_with_auth(
                    tenant_id,
                    pool_id,
                    cluster_uuid,
                    anchor.peers,
                    effective_auth,
                ) {
                    Ok(store) => DbnodeServer::start_with_store_and_options(
                        cfg,
                        Arc::new(store),
                        lane_auth,
                        runtime_opts,
                    ),
                    Err(e) => {
                        eprintln!("dbnode: failed to connect cluster store: {e}");
                        std::process::exit(1);
                    }
                }
            }
            Err(e) => {
                eprintln!("dbnode: {e}");
                std::process::exit(1);
            }
        }
    } else if cfg.cnode_peers.is_empty() {
        eprintln!(
            "WARNING: dbnode starting in standalone IN-MEMORY mode (no --cnode-anchor or --cnode-peers); metadata is NOT durable and will be lost on exit!"
        );
        let store = Arc::new(InMemoryClusterStore::new());
        DbnodeServer::start_with_store_and_options(cfg, store, lane_auth, runtime_opts)
    } else {
        let peers: Vec<AnchorPeer> = cfg
            .cnode_peers
            .iter()
            .enumerate()
            .map(|(idx, addr)| AnchorPeer {
                id: (idx as u64) + 1,
                addr: addr.to_string(),
            })
            .collect();
        let tenant_id = cfg.tenant_id.clone();
        let pool_id = cfg.pool_id;
        let cluster_uuid = cfg.cluster_uuid;
        match RealClusterStore::connect_with_auth(
            tenant_id,
            pool_id,
            cluster_uuid,
            peers,
            auth_token,
        ) {
            Ok(store) => DbnodeServer::start_with_store_and_options(
                cfg,
                Arc::new(store),
                lane_auth,
                runtime_opts,
            ),
            Err(e) => {
                eprintln!("dbnode: failed to connect cluster store: {e}");
                std::process::exit(1);
            }
        }
    };

    let mut server = match server {
        Ok(s) => s,
        Err(e) => {
            eprintln!("dbnode: failed to start: {e}");
            std::process::exit(1);
        }
    };

    install_signal_handlers();
    println!("dbnode listening on {}", server.local_addr());

    while !SHUTDOWN_REQUESTED.load(Ordering::Acquire) && !server.is_draining() {
        thread::sleep(Duration::from_millis(250));
        if !server.lease_status().is_valid() {
            break;
        }
    }
    server.shutdown();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_lane_auth_rejects_oversized_token() {
        let oversized = "x".repeat(morze_auth::MAX_STATIC_TOKEN_LEN + 1);
        let err = build_lane_auth("tenant-a", Some(&oversized))
            .err()
            .expect("oversized token must be rejected");
        assert!(err.contains("invalid --auth-token"), "unexpected error: {err}");
    }

    #[test]
    fn build_lane_auth_accepts_valid_token() {
        assert!(build_lane_auth("tenant-a", Some("secret-token")).is_ok());
        assert!(build_lane_auth("tenant-a", None).is_ok());
    }
}
