//! CLI flag definitions and resolution for the `snode` daemon.

use std::env;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use clap::{ArgAction, Parser, ValueEnum};
use diskio::FlushPolicy;
use morze_logging::LogFormat;

pub(crate) const AFTER_HELP: &str = "\
--trace environment:
  SNODE_TRACE_POW2     ring capacity 2^N records (default 16 = 65,536 records = 2 MiB; valid 8..=24)
  SNODE_TRACE_RID      zoom: record only this chunk id -- first 8 bytes as 16 hex chars, id byte order
  SNODE_TRACE_DUMP     file for the graceful-shutdown dump (default: stderr)

other environment:
  SNODE_VERIFY_READ_CRC
                       1/true/on or 0/false/off (default on): read-path payload CRC gate
  MORZE_AUTH_TOKEN     optional shared auth token for session Hello handshake and /debug/* endpoints";

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum BearerKind {
    Udp,
    #[value(name = "afxdp")]
    AfXdp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum DeviceFlushArg {
    Delayed,
    Fsync,
    None,
    Durable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum LogFormatArg {
    Text,
    Json,
}

fn parse_bind_ip(s: &str) -> Result<String, String> {
    s.parse::<IpAddr>()
        .map(|_| s.to_string())
        .map_err(|_| format!("bad --bind-ip: {s}"))
}

fn parse_qd(s: &str) -> Result<usize, String> {
    let qd: usize = s.parse().map_err(|_| format!("bad --qd: {s}"))?;
    if qd == 0 {
        return Err("--qd must be >= 1".to_string());
    }
    Ok(qd)
}

fn parse_mtu(s: &str) -> Result<u32, String> {
    let m: u32 = s.parse().map_err(|_| format!("bad --mtu: {s}"))?;
    if !(1280..=65536).contains(&m) {
        return Err(format!("--mtu {m} outside the valid range 1280..=65536"));
    }
    Ok(m)
}

#[derive(Debug, Parser)]
#[command(
    name = "snode",
    about = "reactor (io_uring) :: UDP/AF_XDP :: shinkansen storage node",
    after_help = AFTER_HELP,
)]
pub(crate) struct Cli {
    /// UDP port to bind (default 0: ephemeral)
    #[arg(long, default_value_t = 0)]
    port: u16,

    /// Local bind IP address
    #[arg(long, default_value = "127.0.0.1", value_parser = parse_bind_ip)]
    bind_ip: String,

    /// Packet bearer: udp (BatchIoUring, default) or afxdp (AF_XDP)
    #[arg(long, value_enum, default_value_t = BearerKind::Udp)]
    bearer: BearerKind,

    /// In-memory backend, no persistence
    #[arg(long)]
    mem: bool,

    /// Directory-backed chunk store (requires --lanes 1)
    #[arg(long)]
    dir: Option<PathBuf>,

    /// Sharded fixed-unit extent store image or block device (MZEX)
    #[arg(long = "device")]
    extent_device: Option<PathBuf>,

    /// Number of serving lanes (1, 2, 4, 8, or 16)
    #[arg(long, default_value_t = 1)]
    lanes: usize,

    /// Per-lane UDP/AF_XDP RX buffer ring size (defaults to 4096 at <=9000 MTU, 512 on 64 KiB loopback)
    #[arg(long)]
    rx_buffers: Option<usize>,

    /// Per-lane packed-write staging buffer size in KiB (default 2048 = 2 MiB)
    #[arg(long, default_value_t = 2048)]
    staging_buf_kb: usize,

    /// Installed ClusterMap epoch for write fencing (defaults to 0, or FENCE_UNINITIALIZED with --cnode-anchor)
    #[arg(long)]
    map_epoch: Option<u64>,

    /// Optional cnode anchor JSON path enabling off-lane registration & epoch sync
    #[arg(long)]
    cnode_anchor: Option<PathBuf>,

    /// Node ID advertised to cnode when --cnode-anchor is set
    #[arg(long, default_value_t = 1)]
    node_id: u64,

    /// Rack failure-domain label advertised to cnode when --cnode-anchor is set
    #[arg(long, default_value = "rack-0")]
    rack: String,

    /// Optional RDMA verbs device name (e.g. mlx5_0, rxe0) enabling the lane RDMA data plane
    #[arg(long)]
    rdma_dev: Option<String>,

    /// Optional RoCEv2/IB GID index (defaults to sysfs auto-discovery for --bind-ip)
    #[arg(long)]
    rdma_gid_index: Option<u8>,

    /// Optional RDMA port number (default 1, must be >= 1, requires --rdma-dev)
    #[arg(long)]
    rdma_port: Option<u8>,

    /// Optional netdev name to filter RoCEv2 GID auto-discovery (requires --rdma-dev)
    #[arg(long)]
    rdma_netdev: Option<String>,

    /// Sync policy for device writes
    #[arg(long, value_enum, default_value_t = DeviceFlushArg::Delayed)]
    device_flush: DeviceFlushArg,

    /// Group-commit timer in ms for --device-flush durable
    #[arg(long, default_value_t = 2)]
    durable_commit_ms: u64,

    /// Maximum sync window in ms for --device-flush delayed
    #[arg(long, default_value_t = 50)]
    delayed_sync_ms: u64,

    /// Record op diagnostics in the in-memory lane event ring
    #[arg(long)]
    trace: bool,

    /// Collect lane timing profile counters
    #[arg(long)]
    profile: bool,

    /// Verify each record's payload CRC on read (default on)
    #[arg(
        long = "verify-on-read",
        alias = "verify-read-crc",
        action = ArgAction::SetTrue,
        overrides_with = "no_verify_read_crc"
    )]
    verify_on_read: bool,

    /// Skip the read-path payload CRC check
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "verify_on_read")]
    no_verify_read_crc: bool,

    /// Optional expected peer address (for diagnostics)
    #[arg(long)]
    peer: Option<SocketAddr>,

    /// Outstanding small-RPC hard ceiling per session
    #[arg(long, default_value_t = 1024, value_parser = parse_qd)]
    qd: usize,

    /// Path MTU override (1280..=65536)
    #[arg(long, value_parser = parse_mtu)]
    mtu: Option<u32>,

    /// Optional shared auth token for session handshake and /debug/* HTTP endpoints
    #[arg(long, env = "MORZE_AUTH_TOKEN")]
    auth_token: Option<String>,

    /// Optional HTTP bind address for Prometheus `/metrics` and `/debug/*`
    #[arg(long = "metrics-bind", alias = "http-bind")]
    metrics_bind: Option<SocketAddr>,

    /// Emit per-lane Prometheus series by default on `/metrics`
    #[arg(long, default_value_t = false)]
    metrics_per_lane: bool,

    /// Optional PEM certificate chain enabling HTTPS on `--metrics-bind`
    #[arg(long)]
    http_tls_cert: Option<PathBuf>,

    /// Optional PEM private key enabling HTTPS on `--metrics-bind`
    #[arg(long)]
    http_tls_key: Option<PathBuf>,

    /// Optional PEM client CA bundle enabling mTLS on `--metrics-bind`
    #[arg(long)]
    http_tls_client_ca: Option<PathBuf>,

    /// Structured log level: off, error, warn, info, debug, or trace
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Structured log output format: text or json
    #[arg(long, value_enum, default_value_t = LogFormatArg::Text)]
    log_format: LogFormatArg,

    /// Optional log file path (defaults to stderr)
    #[arg(long)]
    log_file: Option<PathBuf>,
}

pub(crate) enum SelectedBackend {
    Mem,
    Dir(PathBuf),
    Extent(PathBuf),
}

pub(crate) struct ResolvedConfig {
    pub(crate) bind_ip: IpAddr,
    pub(crate) port: u16,
    pub(crate) bearer: BearerKind,
    pub(crate) backend: SelectedBackend,
    pub(crate) lanes: usize,
    pub(crate) rx_buffers: Option<usize>,
    pub(crate) staging_buf_kb: usize,
    pub(crate) map_epoch: u64,
    pub(crate) cnode_anchor: Option<morze_cnode_proto::wire::Anchor>,
    pub(crate) node_id: u64,
    pub(crate) rack: String,
    pub(crate) rdma_dev: Option<String>,
    pub(crate) rdma_gid_index: Option<u8>,
    pub(crate) rdma_port: u8,
    pub(crate) rdma_netdev: Option<String>,
    pub(crate) flush_policy: FlushPolicy,
    pub(crate) flush_label: &'static str,
    pub(crate) trace: bool,
    pub(crate) profile: bool,
    pub(crate) verify_on_read: bool,
    pub(crate) peer: Option<SocketAddr>,
    pub(crate) qd: usize,
    pub(crate) mtu: Option<u32>,
    pub(crate) auth_token: Option<String>,
    pub(crate) metrics_bind: Option<SocketAddr>,
    pub(crate) metrics_per_lane: bool,
    pub(crate) http_tls_cert: Option<PathBuf>,
    pub(crate) http_tls_key: Option<PathBuf>,
    pub(crate) http_tls_client_ca: Option<PathBuf>,
    pub(crate) log_level: String,
    pub(crate) log_format: LogFormat,
    pub(crate) log_file: Option<PathBuf>,
}

fn resolve_verify_on_read(verify_flag: bool, no_verify_flag: bool) -> Result<bool, String> {
    if verify_flag {
        return Ok(true);
    }
    if no_verify_flag {
        return Ok(false);
    }
    match env::var("SNODE_VERIFY_READ_CRC") {
        Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "on" => Ok(true),
            "0" | "false" | "off" => Ok(false),
            _ => Err(format!(
                "bad SNODE_VERIFY_READ_CRC {v:?}: want 1/true/on or 0/false/off"
            )),
        },
        Err(_) => Ok(true),
    }
}

pub(crate) fn resolve_cli(cli: Cli) -> Result<ResolvedConfig, String> {
    let bind_ip: IpAddr = cli
        .bind_ip
        .parse()
        .map_err(|e| format!("bad --bind-ip {:?}: {e}", cli.bind_ip))?;
    shinkansen::bearer::reuseport_bpf::validate_lane_count(cli.lanes)
        .map_err(|e| format!("invalid --lanes {}: {e}", cli.lanes))?;

    let backend_count = usize::from(cli.mem)
        + usize::from(cli.dir.is_some())
        + usize::from(cli.extent_device.is_some());
    if backend_count > 1 {
        return Err("--mem, --dir, and --device are mutually exclusive".to_string());
    }
    let backend = if let Some(path) = cli.extent_device {
        SelectedBackend::Extent(path)
    } else if let Some(dir) = cli.dir {
        if cli.lanes != 1 {
            return Err(format!("--dir requires --lanes 1, got {}", cli.lanes));
        }
        SelectedBackend::Dir(dir)
    } else {
        SelectedBackend::Mem
    };

    if cli.bearer == BearerKind::AfXdp && cli.port == 0 {
        return Err("--bearer afxdp requires an explicit non-zero --port".to_string());
    }

    let verify_on_read = resolve_verify_on_read(cli.verify_on_read, cli.no_verify_read_crc)?;
    let (flush_policy, flush_label) = match &backend {
        SelectedBackend::Mem => (FlushPolicy::None, "mem"),
        SelectedBackend::Dir(_) => (FlushPolicy::None, "dir-unsynced"),
        SelectedBackend::Extent(_) => match cli.device_flush {
            DeviceFlushArg::Delayed => (
                FlushPolicy::Delayed {
                    max_ms: cli.delayed_sync_ms,
                },
                "delayed",
            ),
            DeviceFlushArg::Fsync => (FlushPolicy::Fsync, "fsync"),
            DeviceFlushArg::None => (FlushPolicy::None, "none"),
            DeviceFlushArg::Durable => (
                FlushPolicy::Durable {
                    commit_ms: cli.durable_commit_ms,
                },
                "durable",
            ),
        },
    };

    let cnode_anchor = match cli.cnode_anchor {
        Some(ref path) => Some(
            morze_cnode_proto::wire::Anchor::load(path)
                .map_err(|e| format!("failed to load --cnode-anchor {}: {e}", path.display()))?,
        ),
        None => None,
    };
    let map_epoch = cli.map_epoch.unwrap_or_else(|| {
        if cnode_anchor.is_some() {
            snode::cluster_caps::FENCE_UNINITIALIZED
        } else {
            0
        }
    });
    let auth_token = cli.auth_token.filter(|t| !t.is_empty()).or_else(|| {
        cnode_anchor
            .as_ref()
            .and_then(|a| a.auth_token.clone())
            .filter(|t| !t.is_empty())
    });
    if let Some(ref tok) = auth_token {
        if tok.len() > shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES {
            return Err(format!(
                "--auth-token exceeds {} bytes",
                shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES
            ));
        }
    }

    let log_format = match cli.log_format {
        LogFormatArg::Text => LogFormat::Kv,
        LogFormatArg::Json => LogFormat::Json,
    };

    if cli.http_tls_cert.is_some() != cli.http_tls_key.is_some() {
        return Err("--http-tls-cert and --http-tls-key must both be provided".to_string());
    }
    if cli.http_tls_client_ca.is_some() && cli.http_tls_cert.is_none() {
        return Err(
            "--http-tls-client-ca requires --http-tls-cert and --http-tls-key".to_string(),
        );
    }
    let rdma_port = snode::rdma_lane::validate_rdma_args(
        cli.rdma_dev.as_deref(),
        cli.rdma_port,
        cli.rdma_gid_index,
        cli.rdma_netdev.as_deref(),
    )?;

    Ok(ResolvedConfig {
        bind_ip,
        port: cli.port,
        bearer: cli.bearer,
        backend,
        lanes: cli.lanes,
        rx_buffers: cli.rx_buffers,
        staging_buf_kb: cli.staging_buf_kb,
        map_epoch,
        cnode_anchor,
        node_id: cli.node_id,
        rack: cli.rack,
        rdma_dev: cli.rdma_dev,
        rdma_gid_index: cli.rdma_gid_index,
        rdma_port,
        rdma_netdev: cli.rdma_netdev,
        flush_policy,
        flush_label,
        trace: cli.trace,
        profile: cli.profile,
        verify_on_read,
        peer: cli.peer,
        qd: cli.qd,
        mtu: cli.mtu,
        auth_token,
        metrics_bind: cli.metrics_bind,
        metrics_per_lane: cli.metrics_per_lane,
        http_tls_cert: cli.http_tls_cert,
        http_tls_key: cli.http_tls_key,
        http_tls_client_ca: cli.http_tls_client_ca,
        log_level: cli.log_level,
        log_format,
        log_file: cli.log_file,
    })
}
