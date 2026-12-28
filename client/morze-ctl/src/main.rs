mod tui;
mod viz;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use cnode::wire::Anchor;
use cnode::{
    assess_pool_feasibility, place_chunk, DeviceState, DomainConstraint, FeasibilitySeverity,
    NodeState, PoolPolicy, ProtectionSpec,
};
use diskio::FlushPolicy;
use lfsnode::model::{CompressionMode, DirEntry, DirSettings, FsProtectionSpec, WriteMode};
use morze_cnode_client::CnodeClient;
use morze_ec::{calculate, format_nines, CalcReport, CalcScheme, FaultLayer, TopologyParams};
use morze_fs_client::FsClient;
use rnode::{
    enqueue_or_escalate_job, list_jobs_by_priority, scan_cluster_map_for_degraded_pgs,
    CnodeRepairCoord, RepairTarget,
};

#[derive(Parser)]
#[command(name = "morze-ctl", about = "Cluster control-plane CLI and TUI for morze")]
struct Cli {
    /// Path to a cnode anchor JSON file
    #[arg(long = "cnode-anchor", alias = "anchor", global = true, conflicts_with = "peers")]
    anchor: Option<PathBuf>,

    /// Comma-separated list of cnode peer addresses ([id=]host:port)
    #[arg(long = "cnode-peers", alias = "peers", global = true, value_delimiter = ',')]
    peers: Vec<String>,

    /// Optional cluster authentication token (or MORZE_AUTH_TOKEN env var)
    #[arg(long = "auth-token", env = "MORZE_AUTH_TOKEN", global = true)]
    auth_token: Option<String>,

    /// Emit JSON output
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show cnode cluster status (Raft leader, term, map_epoch, counts)
    Status,
    /// List nodes in the cluster map
    Nodes,
    /// List devices across all nodes in the cluster map
    Devices,
    /// List pools in the cluster map
    Pools,
    /// Pool management commands
    Pool {
        #[command(subcommand)]
        action: PoolAction,
    },
    /// Preview deterministic HRW placement for a chunk
    Place {
        /// Pool ID
        #[arg(long)]
        pool: u32,
        /// Chunk ID (u128)
        #[arg(long)]
        chunk: u128,
        /// Replication spec N/W (e.g. 3/2)
        #[arg(long, conflicts_with_all = ["ec", "ulrc"])]
        rep: Option<String>,
        /// Erasure coding spec K+M (e.g. 8+2)
        #[arg(long, conflicts_with = "ulrc")]
        ec: Option<String>,
        /// Uniform LRC spec K:L:G[:STRIPE_UNIT] (e.g. 24:3:3 or ulrc:24:3:3:4096)
        #[arg(long)]
        ulrc: Option<String>,
    },
    /// Node management commands
    Node {
        #[command(subcommand)]
        action: NodeAction,
    },
    /// Device management commands
    Device {
        #[command(subcommand)]
        action: DeviceAction,
    },
    /// List chunks in a pool from live snode devices
    Chunks {
        /// Pool ID
        #[arg(long)]
        pool: u32,
        /// Optional node ID filter
        #[arg(long)]
        node: Option<u64>,
        /// Maximum chunks to list per device
        #[arg(long, default_value_t = 64)]
        limit: u32,
    },
    /// Distributed filesystem commands
    Fs {
        #[command(subcommand)]
        action: FsAction,
    },
    /// Repair queue and scan commands
    Repair {
        #[command(subcommand)]
        action: RepairAction,
    },
    /// Offline EC/LRC/replication overhead and durability calculator
    Ec {
        #[command(subcommand)]
        action: EcAction,
    },
    /// Visualize a live or synthetic overlapping failure-domain topology
    Topo(SyntheticTopoArgs),
    /// Simulate chunk placement across a live or synthetic overlapping topology
    PlaceSim(PlaceSimArgs),
    /// Interactive cluster status TUI
    Top,
}

#[derive(Args, Clone, Debug)]
struct SyntheticTopoArgs {
    /// Number of racks in a synthetic topology
    #[arg(long, default_value_t = 12)]
    racks: u32,
    /// Nodes per rack in a synthetic topology
    #[arg(long, default_value_t = 2)]
    nodes_per_rack: u32,
    /// Drives per node in a synthetic topology
    #[arg(long, default_value_t = 2)]
    drives_per_node: u32,
    /// Overlapping power domains (PDU/UPS buses)
    #[arg(long, default_value_t = 4)]
    power_domains: u32,
    /// Overlapping cooling domains (CRAH/liquid loops)
    #[arg(long, default_value_t = 4)]
    cooling_domains: u32,
    /// Overlapping firmware/batch cohorts
    #[arg(long, default_value_t = 4)]
    fw_cohorts: u32,
    /// Comma-separated drive sizes in TB for heterogeneous neo-cloud modeling
    #[arg(long, value_delimiter = ',', default_value = "15.36,30.72,61.44")]
    drive_sizes_tb: Vec<f64>,
    /// Maximum racks to expand in the ASCII tree (0 = all)
    #[arg(long, default_value_t = 8)]
    max_racks_shown: usize,
}

#[derive(Args, Clone, Debug)]
struct PlaceSimArgs {
    #[command(flatten)]
    topo: SyntheticTopoArgs,
    /// Erasure/replication scheme (e.g. rep:3:2, rs:8:3, lrc:32:4:4, tb:165:145:14)
    #[arg(long, default_value = "rs:8:3")]
    scheme: String,
    /// Number of chunks to allocate and simulate via ChunkIdAllocator::alloc_range
    #[arg(long, default_value_t = 4096)]
    samples: u64,
    /// Placement group count (power of two)
    #[arg(long, default_value_t = 1024)]
    pg_count: u64,
    /// Repeatable overlapping domain constraint (e.g. rack:1, power:2, fw:2)
    #[arg(long = "domain-constraint")]
    domain_constraints: Vec<String>,
    /// Optional local-group anti-affinity dimensions (comma-separated, e.g. rack,power)
    #[arg(long, value_delimiter = ',')]
    anti_affinity_dims: Vec<String>,
}

#[derive(Subcommand)]
enum EcAction {
    /// Compute overhead, amplification, and durability metrics for a single scheme
    Calc {
        /// Scheme spec (e.g. rep:3:2, 3/2, rs:5:2, 5+2, lrc:32:2:2, 32+2+2)
        spec: String,
        #[command(flatten)]
        topo: TopoArgs,
    },
    /// Compare multiple protection schemes side-by-side
    Compare {
        /// Comma-separated list of scheme specs
        #[arg(
            value_delimiter = ',',
            default_value = "rep:3:2,rs:5:2,rs:8:2,rs:10:3,lrc:12:2:2,lrc:32:2:2"
        )]
        specs: Vec<String>,
        #[command(flatten)]
        topo: TopoArgs,
    },
    /// Search Pareto-optimal RS / UniformLRC shapes meeting a durability target
    Search(SearchArgs),
}

#[derive(Args, Clone, Debug)]
struct SearchArgs {
    /// Drive size in TB
    #[arg(long, default_value_t = 16.0)]
    drive_size_tb: f64,
    /// Drive rebuild bandwidth in MB/s
    #[arg(long, default_value_t = 200.0)]
    rebuild_bw_mbps: f64,
    /// Minimum permanent durability in nines
    #[arg(long, default_value_t = 11.0)]
    min_dur_nines: f64,
    /// Number of failure domains (racks/hosts)
    #[arg(long, default_value_t = 40)]
    domains: u32,
    /// Annualized drive failure rate (AFR)
    #[arg(long, default_value_t = 0.02)]
    drive_afr: f64,
    /// Annualized failure-domain outage rate
    #[arg(long, default_value_t = 0.005)]
    domain_afr: f64,
    /// Failure-domain MTTR in hours
    #[arg(long, default_value_t = 2.0)]
    domain_mttr_hours: f64,
    /// Placement group count for cluster-level annual loss probability
    #[arg(long, default_value_t = 1024)]
    pg_count: u64,
    /// Per-shard unavailability/loss rate for read amplification modeling
    #[arg(long, default_value_t = 0.01)]
    loss_rate: f64,
}

#[derive(Args, Clone, Debug)]
struct TopoArgs {
    /// Number of failure domains (e.g. racks/hosts)
    #[arg(long, default_value_t = 40)]
    domains: u32,
    /// Drives per failure domain
    #[arg(long, default_value_t = 12)]
    drives_per_domain: u32,
    /// Drive size in TB
    #[arg(long, default_value_t = 16.0)]
    drive_size_tb: f64,
    /// Annualized drive failure rate (AFR)
    #[arg(long, default_value_t = 0.02)]
    drive_afr: f64,
    /// Annualized failure-domain outage rate
    #[arg(long, default_value_t = 0.005)]
    domain_afr: f64,
    /// Failure-domain MTTR in hours
    #[arg(long, default_value_t = 2.0)]
    domain_mttr_hours: f64,
    /// Drive rebuild bandwidth in MB/s
    #[arg(long, default_value_t = 200.0)]
    rebuild_bw_mbps: f64,
    /// Optional override for drive MTTR in hours
    #[arg(long)]
    mttr_hours: Option<f64>,
    /// Chunk size in bytes for MZEC header overhead calculation
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    chunk_bytes: u64,
    /// Per-shard unavailability/loss rate for read amplification modeling
    #[arg(long, default_value_t = 0.01)]
    loss_rate: f64,
    /// Placement group count for cluster-level annual loss probability
    #[arg(long, default_value_t = 1024)]
    pg_count: u64,
    /// Repeatable fault layer spec: name:domains:afr:mttr_h[:max_per_domain|perm|trans][:perm|trans]
    #[arg(long = "layer")]
    layers: Vec<String>,
}

impl TopoArgs {
    fn to_params(&self) -> Result<TopologyParams, String> {
        let mut layers = Vec::with_capacity(self.layers.len());
        for spec in &self.layers {
            layers.push(FaultLayer::parse(spec)?);
        }
        Ok(TopologyParams {
            domains: self.domains,
            drives_per_domain: self.drives_per_domain,
            drive_size_tb: self.drive_size_tb,
            drive_afr: self.drive_afr,
            domain_afr: self.domain_afr,
            domain_mttr_hours: self.domain_mttr_hours,
            rebuild_bw_mbps: self.rebuild_bw_mbps,
            mttr_hours_override: self.mttr_hours,
            chunk_bytes: self.chunk_bytes,
            loss_rate: self.loss_rate,
            pg_count: self.pg_count,
            layers,
        })
    }
}

#[derive(Subcommand)]
enum RepairAction {
    /// List repair jobs sorted by priority
    Queue,
    /// Scan cluster map for degraded PGs and enqueue repair jobs
    Scan,
    /// Report a corrupt/missing chunk on a specific device
    ReportCorrupt {
        /// Pool ID
        #[arg(long)]
        pool: u32,
        /// Chunk ID (u128)
        #[arg(long)]
        chunk: u128,
        /// Damaged device ID
        #[arg(long)]
        device: u64,
        /// Surviving shard count (optional; defaults to total_shards - 1)
        #[arg(long)]
        surviving: Option<u8>,
    },
}

#[derive(Subcommand)]
enum FsAction {
    /// Initialize the root filesystem shard
    Init {
        /// Metadata pool ID
        #[arg(long)]
        meta_pool: u32,
    },
    /// List directory entries
    Ls {
        /// Absolute directory path
        path: String,
    },
    /// Show inode metadata and extents
    Stat {
        /// Absolute path
        path: String,
    },
    /// Create a directory
    Mkdir {
        /// Absolute directory path
        path: String,
    },
    /// Create a file and write data to it
    Put {
        /// Absolute file path
        path: String,
        /// Local file to upload
        #[arg(long, conflicts_with = "data")]
        file: Option<PathBuf>,
        /// Inline UTF-8 data to write
        #[arg(long)]
        data: Option<String>,
    },
    /// Read a file's contents to stdout
    Cat {
        /// Absolute file path
        path: String,
    },
    /// Remove a file
    Rm {
        /// Absolute file path
        path: String,
    },
    /// Remove an empty directory
    Rmdir {
        /// Absolute directory path
        path: String,
    },
    /// Get or set directory settings
    Settings {
        /// Absolute path
        path: String,
        /// Pool ID override
        #[arg(long)]
        pool: Option<u32>,
        /// Replication spec N/W (e.g. 3/2)
        #[arg(long)]
        rep: Option<String>,
        /// Write mode: rolling or tail
        #[arg(long)]
        write_mode: Option<String>,
        /// Compression mode: none, lz4, or zstd
        #[arg(long)]
        compression: Option<String>,
    },
    /// List filesystem shards
    Shards,
    /// List registered lfsnode servers
    Nodes,
    /// Re-encode a sealed file in-place under a target protection spec
    Reencode {
        /// Absolute file path
        path: String,
        /// Target protection spec (e.g. rep:3:2, ec:5:2:4096, or ulrc:24:3:3[:4096])
        #[arg(long)]
        protection: String,
    },
    /// Run cluster-wide filesystem consistency check and optional two-pass leaked-chunk GC
    #[command(alias = "check")]
    Fsck {
        /// Reclaim leaked chunks confirmed by a second fsck pass
        #[arg(long)]
        gc: bool,
        /// Grace period in milliseconds before the second fsck confirmation pass
        #[arg(long, default_value_t = 5000)]
        gc_grace_ms: u64,
        /// Report leaked chunks that would be considered for GC without deleting them
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum PoolAction {
    /// Create a new storage pool
    Create {
        /// Pool ID
        #[arg(long)]
        id: u32,
        /// Pool name
        #[arg(long)]
        name: String,
        /// Placement group count (power of two)
        #[arg(long, default_value_t = 1024)]
        pg_count: u64,
        /// Failure domain level (e.g. rack, host, region)
        #[arg(long, default_value = "rack")]
        domain: String,
        /// Replication spec N/W (e.g. 3/2)
        #[arg(long, conflicts_with_all = ["ec", "ulrc"])]
        rep: Option<String>,
        /// Erasure coding spec K+M (e.g. 8+2)
        #[arg(long, conflicts_with = "ulrc")]
        ec: Option<String>,
        /// Uniform LRC spec K:L:G[:STRIPE_UNIT] (e.g. 24:3:3 or ulrc:24:3:3:4096)
        #[arg(long)]
        ulrc: Option<String>,
        /// Default protection spec (e.g. rep:3:2, ec:5:2:4096, or ulrc:24:3:3[:4096])
        #[arg(long, conflicts_with_all = ["rep", "ec", "ulrc"])]
        default_protection: Option<String>,
        /// Comma-separated allowed protection specs (e.g. rep:3:2,ec:5:2:4096,ulrc:24:3:3)
        #[arg(long, value_delimiter = ',')]
        allowed: Vec<String>,
        /// Repeatable domain constraint (e.g. power:2, net:2, rack:1)
        #[arg(long = "domain-constraint")]
        domain_constraints: Vec<String>,
        /// Allow creating a pool even if the cluster currently lacks enough domains/drives to place it (e.g. bootstrap)
        #[arg(long)]
        force: bool,
        /// Treat rebuildability and spike warnings as hard errors
        #[arg(long)]
        strict: bool,
    },
    /// Check whether a pool policy is placeable and rebuildable on the current cluster
    Check {
        /// Failure domain level (e.g. rack, host, region)
        #[arg(long, default_value = "rack")]
        domain: String,
        /// Replication spec N/W (e.g. 3/2)
        #[arg(long, conflicts_with_all = ["ec", "ulrc"])]
        rep: Option<String>,
        /// Erasure coding spec K+M (e.g. 8+2)
        #[arg(long, conflicts_with = "ulrc")]
        ec: Option<String>,
        /// Uniform LRC spec K:L:G[:STRIPE_UNIT] (e.g. 24:3:3 or ulrc:24:3:3:4096)
        #[arg(long)]
        ulrc: Option<String>,
        /// Default protection spec (e.g. rep:3:2, ec:5:2:4096, or ulrc:24:3:3[:4096])
        #[arg(long, conflicts_with_all = ["rep", "ec", "ulrc"])]
        default_protection: Option<String>,
        /// Comma-separated allowed protection specs (e.g. rep:3:2,ec:5:2:4096,ulrc:24:3:3)
        #[arg(long, value_delimiter = ',')]
        allowed: Vec<String>,
        /// Repeatable domain constraint (e.g. power:2, net:2, rack:1)
        #[arg(long = "domain-constraint")]
        domain_constraints: Vec<String>,
    },
}

#[derive(Subcommand)]
enum NodeAction {
    /// Set a node's administrative state
    SetState {
        /// Node ID
        #[arg(long)]
        id: u64,
        /// Target state: up, draining, or down
        #[arg(long)]
        state: String,
    },
}

#[derive(Subcommand)]
enum DeviceAction {
    /// Set a device's administrative state
    SetState {
        /// Node ID
        #[arg(long)]
        node: u64,
        /// Device ID
        #[arg(long)]
        device: u64,
        /// Target state: in, out, or degraded
        #[arg(long)]
        state: String,
    },
}

fn parse_rep(s: &str) -> Result<ProtectionSpec, String> {
    let (n_str, w_str) = s
        .split_once('/')
        .ok_or_else(|| format!("invalid --rep '{s}': expected N/W (e.g. 3/2)"))?;
    let n: u8 = n_str
        .parse()
        .map_err(|_| format!("invalid replication factor '{n_str}' in --rep '{s}'"))?;
    let w: u8 = w_str
        .parse()
        .map_err(|_| format!("invalid write quorum '{w_str}' in --rep '{s}'"))?;
    let spec = ProtectionSpec::Replicate { n, w };
    spec.validate().map_err(|e| e.to_string())?;
    Ok(spec)
}

fn parse_ec(s: &str) -> Result<ProtectionSpec, String> {
    let (k_str, m_str) = s
        .split_once('+')
        .ok_or_else(|| format!("invalid --ec '{s}': expected K+M (e.g. 8+2)"))?;
    let k: u8 = k_str
        .parse()
        .map_err(|_| format!("invalid data shards '{k_str}' in --ec '{s}'"))?;
    let m: u8 = m_str
        .parse()
        .map_err(|_| format!("invalid parity shards '{m_str}' in --ec '{s}'"))?;
    let spec = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    spec.validate().map_err(|e| e.to_string())?;
    Ok(spec)
}

fn parse_ulrc(s: &str) -> Result<ProtectionSpec, String> {
    let trimmed = s.trim();
    let rest = trimmed.strip_prefix("ulrc:").unwrap_or(trimmed);
    let parts: Vec<&str> = rest.split(':').collect();
    let (k_str, l_str, g_str, su_str) = match parts.as_slice() {
        [k, l, g] => (*k, *l, *g, None),
        [k, l, g, su] => (*k, *l, *g, Some(*su)),
        _ => {
            return Err(format!(
                "invalid protection spec '{s}': expected ulrc:<k>:<l>:<g> or ulrc:<k>:<l>:<g>:<stripe_unit>"
            ));
        }
    };
    let k: u8 = k_str
        .parse()
        .map_err(|_| format!("invalid data shards '{k_str}' in '{s}'"))?;
    let l: u8 = l_str
        .parse()
        .map_err(|_| format!("invalid local groups '{l_str}' in '{s}'"))?;
    let g: u8 = g_str
        .parse()
        .map_err(|_| format!("invalid global parities '{g_str}' in '{s}'"))?;
    let stripe_unit: u32 = match su_str {
        Some(su) => su
            .parse()
            .map_err(|_| format!("invalid stripe_unit '{su}' in '{s}'"))?,
        None => 4096,
    };
    let spec = ProtectionSpec::UniformLrc {
        k,
        l,
        g,
        stripe_unit,
    };
    spec.validate().map_err(|e| e.to_string())?;
    Ok(spec)
}

fn parse_protection_spec(s: &str) -> Result<ProtectionSpec, String> {
    let s = s.trim();
    if let Some(rest) = s.strip_prefix("rep:") {
        let mut parts = rest.split(':');
        let n_str = parts
            .next()
            .ok_or_else(|| format!("invalid protection spec '{s}': expected rep:<n>:<w>"))?;
        let w_str = parts
            .next()
            .ok_or_else(|| format!("invalid protection spec '{s}': expected rep:<n>:<w>"))?;
        if parts.next().is_some() {
            return Err(format!(
                "invalid protection spec '{s}': expected rep:<n>:<w>"
            ));
        }
        let n: u8 = n_str
            .parse()
            .map_err(|_| format!("invalid replication factor '{n_str}' in '{s}'"))?;
        let w: u8 = w_str
            .parse()
            .map_err(|_| format!("invalid write quorum '{w_str}' in '{s}'"))?;
        let spec = ProtectionSpec::Replicate { n, w };
        spec.validate().map_err(|e| e.to_string())?;
        Ok(spec)
    } else if let Some(rest) = s.strip_prefix("ec:") {
        let mut parts = rest.split(':');
        let k_str = parts.next().ok_or_else(|| {
            format!("invalid protection spec '{s}': expected ec:<k>:<m>:<stripe_unit>")
        })?;
        let m_str = parts.next().ok_or_else(|| {
            format!("invalid protection spec '{s}': expected ec:<k>:<m>:<stripe_unit>")
        })?;
        let su_str = parts.next().ok_or_else(|| {
            format!("invalid protection spec '{s}': expected ec:<k>:<m>:<stripe_unit>")
        })?;
        if parts.next().is_some() {
            return Err(format!(
                "invalid protection spec '{s}': expected ec:<k>:<m>:<stripe_unit>"
            ));
        }
        let k: u8 = k_str
            .parse()
            .map_err(|_| format!("invalid data shards '{k_str}' in '{s}'"))?;
        let m: u8 = m_str
            .parse()
            .map_err(|_| format!("invalid parity shards '{m_str}' in '{s}'"))?;
        let stripe_unit: u32 = su_str
            .parse()
            .map_err(|_| format!("invalid stripe_unit '{su_str}' in '{s}'"))?;
        let spec = ProtectionSpec::Ec { k, m, stripe_unit };
        spec.validate().map_err(|e| e.to_string())?;
        Ok(spec)
    } else if s.starts_with("ulrc:") {
        parse_ulrc(s)
    } else if s.contains('+') {
        parse_ec(s)
    } else {
        parse_rep(s)
    }
}

fn parse_protection(
    rep: &Option<String>,
    ec: &Option<String>,
    ulrc: &Option<String>,
) -> Result<Option<ProtectionSpec>, String> {
    if let Some(ref r) = rep {
        Ok(Some(parse_rep(r)?))
    } else if let Some(ref e) = ec {
        Ok(Some(parse_ec(e)?))
    } else if let Some(ref u) = ulrc {
        Ok(Some(parse_ulrc(u)?))
    } else {
        Ok(None)
    }
}

fn parse_node_state(s: &str) -> Result<NodeState, String> {
    match s.to_ascii_lowercase().as_str() {
        "up" => Ok(NodeState::Up),
        "draining" => Ok(NodeState::Draining),
        "down" => Ok(NodeState::Down),
        _ => Err(format!("invalid node state '{s}': expected up, draining, or down")),
    }
}

fn parse_device_state(s: &str) -> Result<DeviceState, String> {
    match s.to_ascii_lowercase().as_str() {
        "in" => Ok(DeviceState::In),
        "out" => Ok(DeviceState::Out),
        "degraded" => Ok(DeviceState::Degraded),
        _ => Err(format!("invalid device state '{s}': expected in, out, or degraded")),
    }
}

fn format_protection(spec: &ProtectionSpec) -> String {
    match *spec {
        ProtectionSpec::Replicate { n, w } => format!("rep {n}/{w}"),
        ProtectionSpec::Ec { k, m, stripe_unit } => format!("ec {k}+{m} ({stripe_unit}B)"),
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => format!("ulrc:{k}:{l}:{g}:{stripe_unit}"),
    }
}

fn parse_endpoint(addr: &str, port: u16) -> Result<std::net::SocketAddr, String> {
    if let Ok(ip) = addr.parse::<std::net::IpAddr>() {
        return Ok(std::net::SocketAddr::new(ip, port));
    }
    if let Ok(mut sock) = addr.parse::<std::net::SocketAddr>() {
        sock.set_port(port);
        return Ok(sock);
    }
    Err(format!("invalid endpoint '{addr}' (port {port})"))
}

fn format_endpoint(addr: &str, port: u16) -> String {
    parse_endpoint(addr, port)
        .map(|s| s.to_string())
        .unwrap_or_else(|_| {
            if addr.contains(':') && !addr.starts_with('[') {
                format!("[{addr}]:{port}")
            } else {
                format!("{addr}:{port}")
            }
        })
}

fn parse_peer_arg(raw: &str) -> Result<std::net::SocketAddr, String> {
    let addr_str = match raw.split_once('=') {
        Some((_id, rest)) => rest,
        None => raw,
    };
    addr_str
        .parse()
        .map_err(|e| format!("invalid peer '{raw}': {e}"))
}

fn connect(cli: &Cli) -> Result<CnodeClient, String> {
    if let Some(ref anchor_path) = cli.anchor {
        let mut anchor =
            Anchor::load(anchor_path).map_err(|e| format!("failed to load anchor: {e}"))?;
        if let Some(ref token) = cli.auth_token {
            anchor.auth_token = Some(token.clone());
        }
        CnodeClient::from_anchor(&anchor).map_err(|e| format!("failed to connect from anchor: {e}"))
    } else if !cli.peers.is_empty() {
        if cli.auth_token.is_some() {
            return Err(
                "--auth-token is only supported with --cnode-anchor (use an anchor file to configure auth tokens)"
                    .to_string(),
            );
        }
        let addrs: Vec<std::net::SocketAddr> = cli
            .peers
            .iter()
            .map(|s| parse_peer_arg(s))
            .collect::<Result<_, _>>()?;
        CnodeClient::from_peers(addrs)
            .map_err(|e| format!("failed to connect to peers: {e}"))
    } else {
        Err("either --cnode-anchor <path> or --cnode-peers <[id=]addr,...> must be provided".to_string())
    }
}

fn run(cli: Cli) -> Result<(), String> {
    if let Command::Ec { ref action } = cli.command {
        return run_ec(action, cli.json);
    }
    if let Command::Topo(ref args) = cli.command {
        let map = if cli.anchor.is_some() || !cli.peers.is_empty() {
            let mut client = connect(&cli)?;
            Some(client.get_map(0).map_err(|e| format!("get_map failed: {e}"))?)
        } else {
            None
        };
        return viz::run_topo_viz(map.as_ref(), args, cli.json);
    }
    if let Command::PlaceSim(ref args) = cli.command {
        let map = if cli.anchor.is_some() || !cli.peers.is_empty() {
            let mut client = connect(&cli)?;
            Some(client.get_map(0).map_err(|e| format!("get_map failed: {e}"))?)
        } else {
            None
        };
        return viz::run_place_sim(map.as_ref(), args, cli.json);
    }

    let mut client = connect(&cli)?;

    match &cli.command {
        Command::Status => {
            let status = client.status().map_err(|e| format!("status failed: {e}"))?;
            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
                );
            } else {
                println!("leader:    {}", status.leader_id);
                println!("term:      {}", status.term);
                println!("map_epoch: {}", status.map_epoch);
                println!("nodes:     {}", status.nodes);
                println!("pools:     {}", status.pools);
            }
        }
        Command::Nodes => {
            let map = client.get_map(0).map_err(|e| format!("get_map failed: {e}"))?;
            if cli.json {
                let nodes: Vec<_> = map.nodes.values().collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&nodes).map_err(|e| e.to_string())?
                );
            } else {
                println!("{:<10} {:<24} {:<10} {:<8} {}", "NODE_ID", "ADDR", "STATE", "DEVICES", "FAILURE_DOMAIN");
                for node in map.nodes.values() {
                    let domain = node
                        .failure_domain
                        .0
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(",");
                    println!(
                        "{:<10} {:<24} {:<10} {:<8} {}",
                        node.node_id,
                        node.addr,
                        format!("{:?}", node.state),
                        node.devices.len(),
                        domain
                    );
                }
            }
        }
        Command::Devices => {
            let map = client.get_map(0).map_err(|e| format!("get_map failed: {e}"))?;
            if cli.json {
                let devices: Vec<_> = map
                    .nodes
                    .values()
                    .flat_map(|n| n.devices.values().map(move |d| (n.node_id, d)))
                    .map(|(node_id, d)| {
                        serde_json::json!({
                            "node_id": node_id,
                            "device": d,
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&devices).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "{:<8} {:<10} {:<8} {:<10} {:<7} {:<6} {:<14} {:<14} {}",
                    "NODE", "DEVICE", "PORT", "CLASS", "SHARDS", "LANES", "USED", "CAPACITY", "STATE"
                );
                for node in map.nodes.values() {
                    for dev in node.devices.values() {
                        println!(
                            "{:<8} {:<10} {:<8} {:<10} {:<7} {:<6} {:<14} {:<14} {:?}",
                            node.node_id,
                            dev.device_id,
                            dev.udp_port,
                            format!("{:?}", dev.caps.device_class),
                            dev.shard_count,
                            dev.caps.lanes,
                            dev.used_bytes,
                            dev.capacity_bytes,
                            dev.state
                        );
                    }
                }
            }
        }
        Command::Pools => {
            let map = client.get_map(0).map_err(|e| format!("get_map failed: {e}"))?;
            if cli.json {
                let pools: Vec<_> = map.pools.values().collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&pools).map_err(|e| e.to_string())?
                );
            } else {
                println!("{:<8} {:<20} {:<10} {:<12} {}", "POOL_ID", "NAME", "PG_COUNT", "DOMAIN", "PROTECTION");
                for pool in map.pools.values() {
                    println!(
                        "{:<8} {:<20} {:<10} {:<12} {}",
                        pool.pool_id,
                        pool.name,
                        pool.pg_count,
                        pool.policy.failure_domain_level,
                        format_protection(&pool.policy.default_protection)
                    );
                }
            }
        }
        Command::Pool { action } => match action {
            PoolAction::Create {
                id,
                name,
                pg_count,
                domain,
                rep,
                ec,
                ulrc,
                default_protection,
                allowed,
                domain_constraints,
                force,
                strict,
            } => {
                let protection = if let Some(ref dp) = default_protection {
                    parse_protection_spec(dp)?
                } else {
                    parse_protection(rep, ec, ulrc)?
                        .unwrap_or(ProtectionSpec::Replicate { n: 3, w: 2 })
                };
                let mut allowed_protections = Vec::new();
                for spec_str in allowed {
                    let s = spec_str.trim();
                    if s.is_empty() {
                        continue;
                    }
                    let p = parse_protection_spec(s)?;
                    if !allowed_protections.contains(&p) {
                        allowed_protections.push(p);
                    }
                }
                if !allowed_protections.contains(&protection) {
                    allowed_protections.insert(0, protection);
                }
                let mut parsed_constraints = Vec::with_capacity(domain_constraints.len());
                for c_str in domain_constraints {
                    let c = DomainConstraint::parse(c_str).map_err(|e| {
                        format!("invalid --domain-constraint '{c_str}': {e}")
                    })?;
                    parsed_constraints.push(c);
                }
                let policy = PoolPolicy {
                    device_class: None,
                    failure_domain_level: domain.clone(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: protection,
                    allowed_protections,
                    max_bytes: None,
                    domain_constraints: parsed_constraints,
                    is_meta: false,
                };
                let map = client
                    .get_map(0)
                    .map_err(|e| format!("get_map failed before pool validation: {e}"))?;
                let report = assess_pool_feasibility(&map, &policy);
                let mut errors: Vec<String> = Vec::new();
                let mut warnings: Vec<String> = Vec::new();
                for check in &report.checks {
                    match check.severity {
                        FeasibilitySeverity::Error => errors.extend(check.messages.iter().cloned()),
                        FeasibilitySeverity::Warning => {
                            warnings.extend(check.messages.iter().cloned())
                        }
                        FeasibilitySeverity::Ok => {}
                    }
                }
                if report.eligible_drives == 0 && !errors.is_empty() {
                    if *strict && !*force {
                        return Err(format!(
                            "refusing to create pool {id} ({name}) under --strict: cluster currently has 0 registered drives (bootstrap mode); {}",
                            errors.join("; "),
                        ));
                    }
                    warnings.push(
                        "cluster currently has 0 registered drives (bootstrap mode); verify topology with 'morze-ctl pool check' once snodes register".to_string(),
                    );
                } else if !errors.is_empty() && !*force {
                    return Err(format!(
                        "refusing to create pool {id} ({name}): {}\nrecommended for current cluster ({} slots): {}\n(pass --force to override)",
                        errors.join("; "),
                        report.placeable_slots,
                        report.recommended_graduation,
                    ));
                }
                if !warnings.is_empty() && *strict {
                    return Err(format!(
                        "refusing to create pool {id} ({name}) under --strict: {}\nrecommended for current cluster ({} slots): {}",
                        warnings.join("; "),
                        report.placeable_slots,
                        report.recommended_graduation,
                    ));
                }
                for w in &warnings {
                    eprintln!("warning: {w}");
                }
                if !warnings.is_empty() && !cli.json {
                    eprintln!(
                        "hint: recommended for current cluster ({} slots): {}",
                        report.placeable_slots, report.recommended_graduation
                    );
                }
                let epoch = client
                    .create_pool(*id, name.clone(), policy, *pg_count)
                    .map_err(|e| format!("create_pool failed: {e}"))?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "pool_id": id,
                            "name": name,
                            "pg_count": pg_count,
                            "map_epoch": epoch,
                            "placeable_slots": report.placeable_slots,
                            "survivable_after_one_domain_loss": report.survivable_after_one_domain_loss,
                            "warnings": warnings,
                            "recommended_graduation": report.recommended_graduation,
                        })
                    );
                } else {
                    println!("created pool {id} ({name}) at map_epoch {epoch}");
                }
            }
            PoolAction::Check {
                domain,
                rep,
                ec,
                ulrc,
                default_protection,
                allowed,
                domain_constraints,
            } => {
                let protection = if let Some(ref dp) = default_protection {
                    parse_protection_spec(dp)?
                } else {
                    parse_protection(rep, ec, ulrc)?
                        .unwrap_or(ProtectionSpec::Replicate { n: 3, w: 2 })
                };
                let mut allowed_protections = Vec::new();
                for spec_str in allowed {
                    let s = spec_str.trim();
                    if s.is_empty() {
                        continue;
                    }
                    let p = parse_protection_spec(s)?;
                    if !allowed_protections.contains(&p) {
                        allowed_protections.push(p);
                    }
                }
                if !allowed_protections.contains(&protection) {
                    allowed_protections.insert(0, protection);
                }
                let mut parsed_constraints = Vec::with_capacity(domain_constraints.len());
                for c_str in domain_constraints {
                    let c = DomainConstraint::parse(c_str).map_err(|e| {
                        format!("invalid --domain-constraint '{c_str}': {e}")
                    })?;
                    parsed_constraints.push(c);
                }
                let policy = PoolPolicy {
                    device_class: None,
                    failure_domain_level: domain.clone(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: protection,
                    allowed_protections,
                    max_bytes: None,
                    domain_constraints: parsed_constraints,
                    is_meta: false,
                };
                let map = client
                    .get_map(0)
                    .map_err(|e| format!("get_map failed: {e}"))?;
                let report = assess_pool_feasibility(&map, &policy);
                if cli.json {
                    let checks_json: Vec<_> = report
                        .checks
                        .iter()
                        .map(|c| {
                            serde_json::json!({
                                "severity": format!("{:?}", c.severity).to_lowercase(),
                                "total_shards": c.total_shards,
                                "parity_shards": c.parity_shards,
                                "min_slots_to_place": c.min_slots_to_place,
                                "min_slots_to_rebuild_one": c.min_slots_to_rebuild_one,
                                "min_slots_to_rebuild_full": c.min_slots_to_rebuild_full,
                                "messages": c.messages,
                            })
                        })
                        .collect();
                    println!(
                        "{}",
                        serde_json::json!({
                            "severity": format!("{:?}", report.severity()).to_lowercase(),
                            "eligible_drives": report.eligible_drives,
                            "distinct_primary_domains": report.distinct_primary_domains,
                            "placeable_slots": report.placeable_slots,
                            "survivable_after_one_domain_loss": report.survivable_after_one_domain_loss,
                            "recommended_graduation": report.recommended_graduation,
                            "checks": checks_json,
                        })
                    );
                } else {
                    println!(
                        "Cluster topology: {} eligible drives, {} '{}' domains, {} placeable slots ({} after 1 domain loss)",
                        report.eligible_drives,
                        report.distinct_primary_domains,
                        domain,
                        report.placeable_slots,
                        report.survivable_after_one_domain_loss,
                    );
                    for c in &report.checks {
                        println!(
                            "  [{:?}] shards={} (parity={}) | min place={} | rebuild-1={} | rebuild-full={}",
                            c.severity,
                            c.total_shards,
                            c.parity_shards,
                            c.min_slots_to_place,
                            c.min_slots_to_rebuild_one,
                            c.min_slots_to_rebuild_full,
                        );
                        for m in &c.messages {
                            println!("    - {m}");
                        }
                    }
                    println!("Recommended: {}", report.recommended_graduation);
                }
                if report.has_errors() {
                    return Err("pool policy is not placeable on the current cluster".to_string());
                }
            }
        },
        Command::Place {
            pool,
            chunk,
            rep,
            ec,
            ulrc,
        } => {
            let map = client.get_map(0).map_err(|e| format!("get_map failed: {e}"))?;
            let protection = match parse_protection(rep, ec, ulrc)? {
                Some(p) => p,
                None => map
                    .pools
                    .get(pool)
                    .ok_or_else(|| format!("pool {pool} not found"))?
                    .policy
                    .default_protection,
            };
            let targets = place_chunk(&map, *pool, *chunk, &protection)
                .map_err(|e| format!("placement failed: {e}"))?;
            if cli.json {
                let out: Vec<_> = targets
                    .iter()
                    .enumerate()
                    .map(|(idx, t)| {
                        serde_json::json!({
                            "index": idx,
                            "node_id": t.node_id,
                            "device_id": t.device_id,
                            "addr": t.addr,
                            "udp_port": t.udp_port,
                            "shard": t.shard,
                            "lane": t.lane,
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "{:<4} {:<8} {:<10} {:<24} {:<6} {}",
                    "IDX", "NODE", "DEVICE", "ENDPOINT", "SHARD", "LANE"
                );
                for (idx, t) in targets.iter().enumerate() {
                    println!(
                        "{:<4} {:<8} {:<10} {:<24} {:<6} {}",
                        idx,
                        t.node_id,
                        t.device_id,
                        format_endpoint(&t.addr, t.udp_port),
                        t.shard,
                        t.lane
                    );
                }
            }
        }
        Command::Node { action } => match action {
            NodeAction::SetState { id, state } => {
                let st = parse_node_state(state)?;
                let epoch = client
                    .set_node_state(*id, st)
                    .map_err(|e| format!("set_node_state failed: {e}"))?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "node_id": id,
                            "state": st,
                            "map_epoch": epoch,
                        })
                    );
                } else {
                    println!("node {id} set to {st:?} at map_epoch {epoch}");
                }
            }
        },
        Command::Device { action } => match action {
            DeviceAction::SetState {
                node,
                device,
                state,
            } => {
                let st = parse_device_state(state)?;
                let epoch = client
                    .set_device_state(*node, *device, st)
                    .map_err(|e| format!("set_device_state failed: {e}"))?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "node_id": node,
                            "device_id": device,
                            "state": st,
                            "map_epoch": epoch,
                        })
                    );
                } else {
                    println!("device {device} on node {node} set to {st:?} at map_epoch {epoch}");
                }
            }
        },
        Command::Chunks { pool, node, limit } => {
            let map = client
                .get_map(0)
                .map_err(|e| format!("get_map failed: {e}"))?;
            let mut snode_client = if let Some(ref anchor_path) = cli.anchor {
                let anchor = Anchor::load(anchor_path)
                    .map_err(|e| format!("failed to load anchor: {e}"))?;
                morze_snode_client::SnodeClient::from_anchor(&anchor)
                    .map_err(|e| format!("failed to init snode client: {e}"))?
            } else {
                return Err("--cnode-anchor <path> is required for `chunks`".to_string());
            };
            let mut rows = Vec::new();
            for n in map.nodes.values() {
                if n.state != NodeState::Up {
                    continue;
                }
                if let Some(filter_node) = node {
                    if n.node_id != *filter_node {
                        continue;
                    }
                }
                for d in n.devices.values() {
                    if d.state != DeviceState::In {
                        continue;
                    }
                    let addr = parse_endpoint(&n.addr, d.udp_port)
                        .map_err(|e| format!("invalid device addr: {e}"))?;
                    match snode_client.list_pool_chunks(addr, *pool, 0, *limit) {
                        Ok(ids) => {
                            rows.push(serde_json::json!({
                                "node_id": n.node_id,
                                "device_id": d.device_id,
                                "addr": addr.to_string(),
                                "chunks": ids.iter().map(|id| id.to_string()).collect::<Vec<_>>(),
                            }));
                        }
                        Err(e) => {
                            rows.push(serde_json::json!({
                                "node_id": n.node_id,
                                "device_id": d.device_id,
                                "addr": addr.to_string(),
                                "error": e.to_string(),
                            }));
                        }
                    }
                }
            }
            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&rows).map_err(|e| e.to_string())?
                );
            } else {
                for r in &rows {
                    println!("{r}");
                }
            }
        }
        Command::Fs { action } => {
            let anchor_path = cli
                .anchor
                .as_ref()
                .ok_or_else(|| "--cnode-anchor <path> is required for `fs` commands".to_string())?;
            let anchor =
                Anchor::load(anchor_path).map_err(|e| format!("failed to load anchor: {e}"))?;
            let mut fs_client = FsClient::from_anchor(&anchor)
                .map_err(|e| format!("failed to init fs client: {e}"))?;
            run_fs(action, &mut fs_client, cli.json)?;
        }
        Command::Repair { action } => {
            let mut coord = CnodeRepairCoord::new(client)
                .map_err(|e| format!("failed to init repair coord: {e}"))?;
            run_repair(action, &mut coord, cli.json)?;
            return Ok(());
        }
        Command::Ec { .. } | Command::Topo(_) | Command::PlaceSim(_) => {
            unreachable!("handled before unconditional connect")
        }
        Command::Top => {
            tui::run(&mut client)?;
        }
    }

    Ok(())
}

fn parse_fs_rep(s: &str) -> Result<FsProtectionSpec, String> {
    let spec = parse_rep(s)?;
    match spec {
        ProtectionSpec::Replicate { n, w } => Ok(FsProtectionSpec::Replicate { n, w }),
        ProtectionSpec::Ec { k, m, stripe_unit } => Ok(FsProtectionSpec::Ec { k, m, stripe_unit }),
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => Ok(FsProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        }),
    }
}

fn parse_write_mode(s: &str) -> Result<WriteMode, String> {
    match s.to_ascii_lowercase().as_str() {
        "rolling" => Ok(WriteMode::RollingAppend {
            target_chunk_bytes: 64 * 1024 * 1024,
        }),
        "tail" => Ok(WriteMode::TailAppend {
            max_chunk_bytes: 64 * 1024 * 1024,
        }),
        _ => Err(format!(
            "invalid --write-mode '{s}': expected rolling or tail"
        )),
    }
}

fn parse_compression(s: &str) -> Result<CompressionMode, String> {
    match s.to_ascii_lowercase().as_str() {
        "none" => Ok(CompressionMode::None),
        "lz4" => Ok(CompressionMode::Lz4),
        "zstd" => Ok(CompressionMode::Zstd),
        _ => Err(format!(
            "invalid --compression '{s}': expected none, lz4, or zstd"
        )),
    }
}

fn run_fs(action: &FsAction, fs_client: &mut FsClient, json: bool) -> Result<(), String> {
    match action {
        FsAction::Init { meta_pool } => {
            fs_client
                .init_root(*meta_pool)
                .map_err(|e| format!("fs init failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "initialized": true,
                        "meta_pool": meta_pool,
                    })
                );
            } else {
                println!("initialized filesystem root shard on pool {meta_pool}");
            }
        }
        FsAction::Ls { path } => {
            let entries = fs_client
                .readdir(path)
                .map_err(|e| format!("fs ls failed: {e}"))?;
            if json {
                let out: Vec<_> = entries
                    .iter()
                    .map(|(name, entry)| match entry {
                        DirEntry::Inode(id) => serde_json::json!({
                            "name": name,
                            "type": "inode",
                            "inode": id,
                        }),
                        DirEntry::Delegation {
                            child_shard,
                            child_root_inode,
                        } => serde_json::json!({
                            "name": name,
                            "type": "delegation",
                            "child_shard": child_shard,
                            "child_root_inode": child_root_inode,
                        }),
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            } else {
                for (name, entry) in entries {
                    match entry {
                        DirEntry::Inode(id) => println!("{name}\t(inode {id})"),
                        DirEntry::Delegation {
                            child_shard,
                            child_root_inode,
                        } => {
                            println!("{name}\t(delegation shard={child_shard} root={child_root_inode})")
                        }
                    }
                }
            }
        }
        FsAction::Stat { path } => {
            let ino = fs_client
                .stat(path)
                .map_err(|e| format!("fs stat failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&ino).map_err(|e| e.to_string())?
                );
            } else {
                println!("inode:   {}", ino.id);
                println!("kind:    {:?}", ino.kind);
                println!("parent:  {:?}", ino.parent);
                println!("mode:    {:o}", ino.meta.mode);
                println!("uid:     {}", ino.meta.uid);
                println!("gid:     {}", ino.meta.gid);
                println!("size:    {}", ino.meta.size);
                println!("extents: {}", ino.extents.len());
            }
        }
        FsAction::Mkdir { path } => {
            let id = fs_client
                .mkdir(path, None)
                .map_err(|e| format!("fs mkdir failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "path": path,
                        "inode": id,
                    })
                );
            } else {
                println!("created directory {path} (inode {id})");
            }
        }
        FsAction::Put { path, file, data } => {
            let bytes = if let Some(ref f) = file {
                std::fs::read(f).map_err(|e| format!("failed to read '{}': {e}", f.display()))?
            } else if let Some(ref d) = data {
                d.as_bytes().to_vec()
            } else {
                return Err("either --file <path> or --data <string> must be provided".to_string());
            };
            let inode = fs_client
                .create(path, None)
                .map_err(|e| format!("fs put create failed: {e}"))?;
            let size = fs_client
                .write_append(path, &bytes)
                .map_err(|e| format!("fs put write failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "path": path,
                        "inode": inode,
                        "size": size,
                    })
                );
            } else {
                println!("wrote {size} bytes to {path} (inode {inode})");
            }
        }
        FsAction::Cat { path } => {
            let bytes = fs_client
                .read_file(path)
                .map_err(|e| format!("fs cat failed: {e}"))?;
            if json {
                let text = String::from_utf8_lossy(&bytes);
                println!(
                    "{}",
                    serde_json::json!({
                        "path": path,
                        "size": bytes.len(),
                        "data": text,
                    })
                );
            } else {
                use std::io::Write;
                let mut stdout = std::io::stdout().lock();
                stdout
                    .write_all(&bytes)
                    .map_err(|e| format!("stdout write failed: {e}"))?;
                stdout
                    .flush()
                    .map_err(|e| format!("stdout flush failed: {e}"))?;
            }
        }
        FsAction::Rm { path } => {
            let deleted_chunks = fs_client
                .unlink_and_gc(path)
                .map_err(|e| format!("fs rm failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "path": path,
                        "deleted_chunks": deleted_chunks,
                    })
                );
            } else {
                println!("removed {path} ({deleted_chunks} chunks deleted)");
            }
        }
        FsAction::Rmdir { path } => {
            fs_client
                .rmdir(path)
                .map_err(|e| format!("fs rmdir failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "path": path,
                        "removed": true,
                    })
                );
            } else {
                println!("removed directory {path}");
            }
        }
        FsAction::Settings {
            path,
            pool,
            rep,
            write_mode,
            compression,
        } => {
            let has_override =
                pool.is_some() || rep.is_some() || write_mode.is_some() || compression.is_some();
            if has_override {
                let settings = DirSettings {
                    pool_id: *pool,
                    default_protection: match rep {
                        Some(r) => Some(parse_fs_rep(r)?),
                        None => None,
                    },
                    default_write_mode: match write_mode {
                        Some(m) => Some(parse_write_mode(m)?),
                        None => None,
                    },
                    commit_mode: None,
                    compression: match compression {
                        Some(c) => Some(parse_compression(c)?),
                        None => None,
                    },
                    split_threshold: None,
                    merge_threshold: None,
                };
                fs_client
                    .set_dir_settings(path, settings.clone())
                    .map_err(|e| format!("fs set_dir_settings failed: {e}"))?;
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&settings).map_err(|e| e.to_string())?
                    );
                } else {
                    println!("updated settings for {path}");
                }
            } else {
                let resolved = fs_client
                    .get_dir_settings(path)
                    .map_err(|e| format!("fs get_dir_settings failed: {e}"))?;
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&resolved).map_err(|e| e.to_string())?
                    );
                } else {
                    println!("pool_id:            {:?}", resolved.pool_id);
                    println!("default_protection: {:?}", resolved.default_protection);
                    println!("default_write_mode: {:?}", resolved.default_write_mode);
                    println!("compression:        {:?}", resolved.compression);
                    println!("split_threshold:    {:?}", resolved.split_threshold);
                    println!("merge_threshold:    {:?}", resolved.merge_threshold);
                }
            }
        }
        FsAction::Shards => {
            let shards = fs_client
                .list_shards()
                .map_err(|e| format!("fs shards failed: {e}"))?;
            let nodes = fs_client.discover_nodes().unwrap_or_default();
            let node_map: std::collections::BTreeMap<u64, &lfsnode::wire::LfsNodeInfo> =
                nodes.iter().map(|n| (n.node_id, n)).collect();
            let mut shard_counts: std::collections::BTreeMap<u64, usize> =
                std::collections::BTreeMap::new();
            let shard_rows: Vec<(serde_json::Value, Option<usize>, String)> = shards
                .iter()
                .map(|s| {
                    let (lane, lane_addr) = match s.leader_lfsnode.and_then(|id| node_map.get(&id)) {
                        Some(info) => {
                            *shard_counts.entry(info.node_id).or_default() += 1;
                            let n = info.lane_addrs.len().max(1);
                            let l = s.shard_id as usize % n;
                            let addr = info
                                .lane_addrs
                                .get(l)
                                .cloned()
                                .unwrap_or_else(|| info.addr.clone());
                            (Some(l), addr)
                        }
                        None => (None, "-".to_string()),
                    };
                    let mut val = serde_json::to_value(s).unwrap_or(serde_json::Value::Null);
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("lane".to_string(), serde_json::json!(lane));
                        obj.insert("lane_addr".to_string(), serde_json::json!(lane_addr));
                    }
                    (val, lane, lane_addr)
                })
                .collect();
            if json {
                let payload = serde_json::json!({
                    "shards": shard_rows.into_iter().map(|(v, _, _)| v).collect::<Vec<_>>(),
                    "nodes": nodes.iter().map(|n| serde_json::json!({
                        "node_id": n.node_id,
                        "addr": n.addr,
                        "lanes": n.lane_addrs.len().max(1),
                        "lane_addrs": n.lane_addrs,
                        "shards": shard_counts.get(&n.node_id).copied().unwrap_or(0),
                    })).collect::<Vec<_>>(),
                });
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "{:<8} {:<10} {:<10} {:<10} {:<12} {:<8} {:<6} {}",
                    "SHARD", "PARENT", "ROOT_INO", "META_POOL", "STATE", "LEADER", "LANE", "LANE_ADDR"
                );
                for (s, (_, lane, lane_addr)) in shards.iter().zip(shard_rows.iter()) {
                    println!(
                        "{:<8} {:<10} {:<10} {:<10} {:<12} {:<8} {:<6} {}",
                        s.shard_id,
                        s.parent_shard
                            .map(|p| p.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        s.root_inode,
                        s.meta_pool_id,
                        format!("{:?}", s.state),
                        s.leader_lfsnode
                            .map(|id| id.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        lane.map(|l| l.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        lane_addr
                    );
                }
                if !nodes.is_empty() {
                    println!();
                    println!(
                        "{:<8} {:<8} {:<8} {}",
                        "NODE", "LANES", "SHARDS", "ADDR"
                    );
                    for n in &nodes {
                        println!(
                            "{:<8} {:<8} {:<8} {}",
                            n.node_id,
                            n.lane_addrs.len().max(1),
                            shard_counts.get(&n.node_id).copied().unwrap_or(0),
                            n.addr
                        );
                    }
                }
            }
        }
        FsAction::Nodes => {
            let nodes = fs_client
                .discover_nodes()
                .map_err(|e| format!("fs nodes failed: {e}"))?;
            let shards = fs_client.list_shards().unwrap_or_default();
            let mut shard_counts: std::collections::BTreeMap<u64, usize> =
                std::collections::BTreeMap::new();
            for s in &shards {
                if let Some(id) = s.leader_lfsnode {
                    *shard_counts.entry(id).or_default() += 1;
                }
            }
            let mut rows = Vec::with_capacity(nodes.len());
            for n in &nodes {
                let status = n
                    .addr
                    .parse::<std::net::SocketAddr>()
                    .ok()
                    .and_then(|addr| fs_client.node_status(addr).ok());
                let proto_ver = status.as_ref().map(|st| st.protocol_version);
                let shard_count = status
                    .as_ref()
                    .map(|st| st.owned_shards.len())
                    .unwrap_or_else(|| shard_counts.get(&n.node_id).copied().unwrap_or(0));
                rows.push((n, proto_ver, shard_count));
            }
            if json {
                let payload: Vec<_> = rows
                    .iter()
                    .map(|(n, proto_ver, shard_count)| {
                        serde_json::json!({
                            "node_id": n.node_id,
                            "lanes": n.lane_addrs.len().max(1),
                            "proto_ver": proto_ver,
                            "shards": shard_count,
                            "addr": n.addr,
                            "lane_addrs": n.lane_addrs,
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "{:<8} {:<8} {:<10} {:<8} {:<24} {}",
                    "NODE", "LANES", "PROTO_VER", "SHARDS", "ADDR", "LANE_ADDRS"
                );
                for (n, proto_ver, shard_count) in &rows {
                    let pv = proto_ver
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    let lanes = if n.lane_addrs.is_empty() {
                        "-".to_string()
                    } else {
                        n.lane_addrs.join(",")
                    };
                    println!(
                        "{:<8} {:<8} {:<10} {:<8} {:<24} {}",
                        n.node_id,
                        n.lane_addrs.len().max(1),
                        pv,
                        shard_count,
                        n.addr,
                        lanes
                    );
                }
            }
        }
        FsAction::Reencode { path, protection } => {
            let spec = parse_protection_spec(protection)?;
            fs_client
                .reencode_file(path, spec)
                .map_err(|e| format!("fs reencode failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "path": path,
                        "protection": format_protection(&spec),
                    })
                );
            } else {
                println!("reencoded {path} to {}", format_protection(&spec));
            }
        }
        FsAction::Fsck {
            gc,
            gc_grace_ms,
            dry_run,
        } => {
            let report = fs_client
                .fsck()
                .map_err(|e| format!("fs fsck failed: {e}"))?;
            let leaked_count = report
                .issues
                .iter()
                .filter(|issue| {
                    matches!(
                        issue,
                        lfsnode::fsck::FsckIssue::LeakedMetaChunk { .. }
                            | lfsnode::fsck::FsckIssue::LeakedDataChunk { .. }
                    )
                })
                .count();
            let reclaimed = if *gc && !*dry_run {
                fs_client
                    .gc_leaked_chunks(&report, std::time::Duration::from_millis(*gc_grace_ms))
                    .map_err(|e| format!("fs fsck gc failed: {e}"))?
            } else {
                0
            };
            let clean = report.is_clean();
            if json {
                let issues: Vec<String> = report.issues.iter().map(|i| format!("{i:?}")).collect();
                let mut payload = serde_json::json!({
                    "clean": clean,
                    "shards_checked": report.shards_checked,
                    "inodes_checked": report.inodes_checked,
                    "issues": issues,
                    "reclaimed_chunks": reclaimed,
                    "dry_run": *dry_run,
                });
                if *dry_run && *gc {
                    payload["would_reclaim_chunks"] = serde_json::json!(leaked_count);
                }
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "fsck: {} (shards_checked={}, inodes_checked={}, issues={})",
                    if clean { "CLEAN" } else { "ISSUES FOUND" },
                    report.shards_checked,
                    report.inodes_checked,
                    report.issues.len()
                );
                for issue in &report.issues {
                    println!("  - {issue:?}");
                }
                if *gc && *dry_run {
                    println!("dry-run: would consider {leaked_count} leaked chunk(s) for gc");
                } else if *gc {
                    println!("reclaimed {reclaimed} leaked chunk(s)");
                }
            }
            if !clean {
                return Err(format!("fs fsck found {} issue(s)", report.issues.len()));
            }
        }
    }
    Ok(())
}

fn run_repair(
    action: &RepairAction,
    coord: &mut CnodeRepairCoord,
    json: bool,
) -> Result<(), String> {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    match action {
        RepairAction::Queue => {
            let jobs = list_jobs_by_priority(coord)
                .map_err(|e| format!("repair queue failed: {e}"))?;
            if json {
                let out: Vec<_> = jobs
                    .iter()
                    .map(|(job, prio)| {
                        serde_json::json!({
                            "job": job,
                            "priority": prio.map(|p| format!("{p:?}")),
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            } else if jobs.is_empty() {
                println!("repair queue is empty");
            } else {
                println!(
                    "{:<28} {:<14} {:<10} {:<10} {}",
                    "JOB_ID", "STATUS", "SURVIVING", "REPAIRED", "PRIORITY"
                );
                for (job, prio) in jobs {
                    let prio_str = prio
                        .map(|p| format!("{:?}", p.urgency()))
                        .unwrap_or_else(|| "UNRECOVERABLE".to_string());
                    println!(
                        "{:<28} {:<14} {:<10} {:<10} {}",
                        job.job_id,
                        format!("{:?}", job.status),
                        job.surviving_shards,
                        job.repaired_chunks,
                        prio_str
                    );
                }
            }
        }
        RepairAction::Scan => {
            let jobs = scan_cluster_map_for_degraded_pgs(coord, now_ms)
                .map_err(|e| format!("repair scan failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&jobs).map_err(|e| e.to_string())?
                );
            } else {
                println!("enqueued/updated {} degraded PG repair job(s)", jobs.len());
                for job in jobs {
                    println!(
                        "  {} status={:?} surviving={}",
                        job.job_id, job.status, job.surviving_shards
                    );
                }
            }
        }
        RepairAction::ReportCorrupt {
            pool,
            chunk,
            device,
            surviving,
        } => {
            let map = rnode::RepairCoord::get_map(coord);
            let pool_rec = map
                .pools
                .get(pool)
                .ok_or_else(|| format!("pool {pool} not found"))?;
            let protection = pool_rec.policy.default_protection;
            let pg_id = cnode::placement::chunk_pg(*chunk, pool_rec.pg_count);
            let is_meta_pool = pool_rec.policy.is_meta;
            let total = protection.total_shards() as u8;
            let surviving_shards = surviving.unwrap_or_else(|| total.saturating_sub(1));
            let target = RepairTarget::Chunk {
                pool_id: *pool,
                chunk_id: *chunk,
                pg_id,
                bad_devices: vec![*device],
                protection,
            };
            let job_id = format!("chunk-{pool}-{chunk}");
            let job = enqueue_or_escalate_job(
                coord,
                job_id,
                target,
                surviving_shards,
                0,
                is_meta_pool,
                now_ms,
            )
            .map_err(|e| format!("report-corrupt failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&job).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "enqueued {} (status={:?}, surviving={}, device={})",
                    job.job_id, job.status, job.surviving_shards, device
                );
            }
        }
    }
    Ok(())
}

fn run_ec(action: &EcAction, json: bool) -> Result<(), String> {
    match action {
        EcAction::Calc { spec, topo } => {
            let scheme = CalcScheme::parse(spec)?;
            let params = topo.to_params()?;
            let report = calculate(scheme, &params)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
                );
            } else {
                print_ec_report(&report, &params);
            }
        }
        EcAction::Compare { specs, topo } => {
            let params = topo.to_params()?;
            let mut reports = Vec::with_capacity(specs.len());
            for spec in specs {
                let s = spec.trim();
                if s.is_empty() {
                    continue;
                }
                let scheme = CalcScheme::parse(s)?;
                reports.push(calculate(scheme, &params)?);
            }
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&reports).map_err(|e| e.to_string())?
                );
            } else {
                print_ec_compare(&reports, &params);
            }
        }
        EcAction::Search(args) => {
            let params = TopologyParams {
                domains: args.domains,
                drives_per_domain: 12,
                drive_size_tb: args.drive_size_tb,
                drive_afr: args.drive_afr,
                domain_afr: args.domain_afr,
                domain_mttr_hours: args.domain_mttr_hours,
                rebuild_bw_mbps: args.rebuild_bw_mbps,
                mttr_hours_override: None,
                chunk_bytes: 4 * 1024 * 1024,
                loss_rate: args.loss_rate,
                pg_count: args.pg_count,
                layers: Vec::new(),
            };
            let frontier = ec_search(&params, args.min_dur_nines);
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&frontier).map_err(|e| e.to_string())?
                );
            } else {
                print_ec_search(&frontier, &params, args.min_dur_nines);
            }
        }
    }
    Ok(())
}

fn ec_search(topo: &TopologyParams, min_dur_nines: f64) -> Vec<CalcReport> {
    let mut candidates = Vec::new();
    // Candidate RS(k, m) shapes
    for &k in &[4u8, 6, 8, 10, 12, 16, 20, 24] {
        for m in 1u8..=4 {
            let scheme = CalcScheme::Rs { k, m };
            if scheme.total_shards() > topo.domains {
                continue;
            }
            if let Ok(r) = calculate(scheme, topo) {
                if r.permanent_durability_nines >= min_dur_nines {
                    candidates.push(r);
                }
            }
        }
    }
    // Candidate UniformLrc(k, l, g) shapes
    for &k in &[8u8, 12, 16, 20, 24, 32] {
        for &l in &[2u8, 3, 4] {
            for &g in &[2u8, 3, 4] {
                let scheme = CalcScheme::UniformLrc { k, l, g };
                if scheme.total_shards() > topo.domains {
                    continue;
                }
                if let Ok(r) = calculate(scheme, topo) {
                    if r.permanent_durability_nines >= min_dur_nines {
                        candidates.push(r);
                    }
                }
            }
        }
    }

    // Pareto filter minimizing (effective_storage_overhead, single_shard_repair_amp).
    let mut frontier = Vec::new();
    for (i, a) in candidates.iter().enumerate() {
        let dominated = candidates.iter().enumerate().any(|(j, b)| {
            if i == j {
                return false;
            }
            let le_ovhd = b.effective_storage_overhead <= a.effective_storage_overhead;
            let le_rep = b.single_shard_repair_amp <= a.single_shard_repair_amp;
            let strict = b.effective_storage_overhead < a.effective_storage_overhead
                || b.single_shard_repair_amp < a.single_shard_repair_amp;
            le_ovhd && le_rep && strict
        });
        if !dominated {
            frontier.push(a.clone());
        }
    }
    frontier.sort_by(|a, b| {
        a.effective_storage_overhead
            .total_cmp(&b.effective_storage_overhead)
            .then_with(|| a.single_shard_repair_amp.total_cmp(&b.single_shard_repair_amp))
            .then_with(|| a.scheme_label.cmp(&b.scheme_label))
    });
    frontier
}

fn print_ec_search(reports: &[CalcReport], topo: &TopologyParams, min_dur_nines: f64) {
    println!(
        "ec search: drive={:.1}TB, rebuild={:.0}MB/s, domains={}, min_dur_nines={:.2}",
        topo.drive_size_tb, topo.rebuild_bw_mbps, topo.domains, min_dur_nines
    );
    if reports.is_empty() {
        println!("no candidate RS or UniformLRC shape met the durability target");
        return;
    }
    println!(
        "{:<14} {:>4} {:>7} {:>7} {:>7} {:>8} {:>8}",
        "SCHEME", "N", "MIN/MAX", "OVHD", "REPAIR", "DUR_9S", "AVAIL_9S"
    );
    for r in reports {
        let tol = if r.min_fault_tolerance == r.max_fault_tolerance {
            format!("{}", r.min_fault_tolerance)
        } else {
            format!("{}/{}", r.min_fault_tolerance, r.max_fault_tolerance)
        };
        println!(
            "{:<14} {:>4} {:>7} {:>7.3} {:>7.1} {:>8} {:>8}",
            r.scheme_label,
            r.total_shards,
            tol,
            r.effective_storage_overhead,
            r.single_shard_repair_amp,
            format_nines(r.permanent_durability_nines),
            format_nines(r.availability_nines)
        );
    }
}

fn print_ec_report(r: &CalcReport, topo: &TopologyParams) {
    println!("scheme:                    {}", r.scheme_label);
    println!("shards:                    {} total ({} data)", r.total_shards, r.data_shards);
    println!(
        "fault tolerance:           min={} max={} shard(s)",
        r.min_fault_tolerance, r.max_fault_tolerance
    );
    println!("storage overhead:          {:.4}x (effective: {:.4}x)", r.storage_overhead, r.effective_storage_overhead);
    println!("usable ratio:              {:.2}%", r.usable_ratio * 100.0);
    println!("raw TB per PB usable:      {:.1} TB", r.raw_tb_per_pb_usable);
    println!("write bw overhead:         {:.4}x", r.write_bw_overhead);
    println!("write IOPS fanout:         {}", r.write_iops_fanout);
    println!("healthy read amp:          {:.2}x", r.healthy_read_amp);
    println!("degraded point read amp:   {:.2}x", r.degraded_point_read_amp);
    println!(
        "expected point read amp:   {:.4}x (loss_rate={:.4})",
        r.expected_point_read_amp, topo.loss_rate
    );
    println!("expected stripe read amp:  {:.4}x", r.expected_stripe_read_amp);
    println!("degraded stripe prob:      {:.6e}", r.degraded_stripe_prob);
    println!("read failure prob:         {:.6e}", r.read_failure_prob);
    println!("single-shard repair amp:   {:.2}x", r.single_shard_repair_amp);
    println!(
        "domains:                   {} (max {} shard/domain, eff dom tol={})",
        topo.domains, r.max_shards_per_domain, r.effective_domain_tolerance
    );
    println!("drive MTTR:                {:.2} hours", r.drive_mttr_hours);
    println!("MTTDL (drive, stripe):     {:.3e} years", r.mttdl_years);
    println!("annual stripe loss prob:   {:.3e}", r.annual_stripe_loss_prob);
    println!(
        "annual cluster loss prob:  {:.3e} (pg_count={})",
        r.annual_cluster_loss_prob, topo.pg_count
    );
    println!(
        "drive durability (nines):  {}",
        format_nines(r.drive_durability_nines)
    );
    println!("annual domain loss prob:   {:.3e}", r.annual_domain_loss_prob);
    println!(
        "domain durability (nines): {}",
        format_nines(r.domain_durability_nines)
    );
    println!("bottleneck layer:          {}", r.bottleneck_layer);
    if !r.layer_reports.is_empty() {
        println!("fault layers:");
        println!(
            "  {:<12} {:>7} {:>7} {:>7} {:>11} {:>8}",
            "LAYER", "DOMAINS", "MAX/DOM", "EFF_TOL", "LOSS_PROB", "NINES"
        );
        for lr in &r.layer_reports {
            let marker = if lr.is_bottleneck { " [BOTTLENECK]" } else { "" };
            println!(
                "  {:<12} {:>7} {:>7} {:>7} {:>11.3e} {:>8}{marker}",
                lr.name,
                lr.domains,
                lr.max_shards_per_domain,
                lr.effective_tolerance,
                lr.annual_loss_prob,
                format_nines(lr.durability_nines)
            );
        }
    }
    for w in &r.warnings {
        println!("warning: {w}");
    }
    if std::io::IsTerminal::is_terminal(&std::io::stdout()) {
        println!();
        println!("Notes:");
        println!("  storage overhead   Raw N/K; effective includes the 16-byte MZEC shard header.");
        println!("  read amp           Expected multiplier at loss_rate; degraded uses k (RS) or ceil(k/l) (LRC).");
        println!("  repair amp         Shards read to reconstruct one missing shard (1x rep, k RS, ceil(k/l) LRC).");
        println!("  drive durability   Annualized nines (-log10 P_loss) from a Markov drive failure/rebuild model.");
        println!("  domain durability  Annualized nines for correlated failure-domain outages.");
    }
}

fn print_ec_compare(reports: &[CalcReport], topo: &TopologyParams) {
    println!(
        "topology: domains={}, drive={:.1}TB, afr={:.3}, dom_afr={:.4}, dom_mttr={:.1}h, rebuild={:.0}MB/s, loss={:.4}, pgs={}",
        topo.domains,
        topo.drive_size_tb,
        topo.drive_afr,
        topo.domain_afr,
        topo.domain_mttr_hours,
        topo.rebuild_bw_mbps,
        topo.loss_rate,
        topo.pg_count
    );
    let show_bottleneck = reports.iter().any(|r| !r.layer_reports.is_empty());
    if show_bottleneck {
        println!(
            "{:<13} {:>4} {:>7} {:>6} {:>6} {:>5} {:>7} {:>7} {:>6} {:>7} {:>7} {:>8} {:>8} {:<10}",
            "SCHEME",
            "N",
            "MIN/MAX",
            "OVHD",
            "WR_BW",
            "WR_IO",
            "AVG_RD",
            "STRP_RD",
            "REPAIR",
            "DOM_TOL",
            "DUR_9S",
            "AVAIL_9S",
            "FAIL_P",
            "BOTTLENECK"
        );
    } else {
        println!(
            "{:<13} {:>4} {:>7} {:>6} {:>6} {:>5} {:>7} {:>7} {:>6} {:>7} {:>7} {:>8} {:>8}",
            "SCHEME",
            "N",
            "MIN/MAX",
            "OVHD",
            "WR_BW",
            "WR_IO",
            "AVG_RD",
            "STRP_RD",
            "REPAIR",
            "DOM_TOL",
            "DUR_9S",
            "AVAIL_9S",
            "FAIL_P"
        );
    }
    for r in reports {
        let tol = if r.min_fault_tolerance == r.max_fault_tolerance {
            format!("{}", r.min_fault_tolerance)
        } else {
            format!("{}/{}", r.min_fault_tolerance, r.max_fault_tolerance)
        };
        if show_bottleneck {
            println!(
                "{:<13} {:>4} {:>7} {:>6.3} {:>6.2} {:>5} {:>7.3} {:>7.3} {:>6.1} {:>7} {:>7} {:>8} {:>8.2e} {:<10}",
                r.scheme_label,
                r.total_shards,
                tol,
                r.effective_storage_overhead,
                r.write_bw_overhead,
                r.write_iops_fanout,
                r.expected_point_read_amp,
                r.expected_stripe_read_amp,
                r.single_shard_repair_amp,
                r.effective_domain_tolerance,
                format_nines(r.permanent_durability_nines),
                format_nines(r.availability_nines),
                r.read_failure_prob,
                r.bottleneck_layer
            );
        } else {
            println!(
                "{:<13} {:>4} {:>7} {:>6.3} {:>6.2} {:>5} {:>7.3} {:>7.3} {:>6.1} {:>7} {:>7} {:>8} {:>8.2e}",
                r.scheme_label,
                r.total_shards,
                tol,
                r.effective_storage_overhead,
                r.write_bw_overhead,
                r.write_iops_fanout,
                r.expected_point_read_amp,
                r.expected_stripe_read_amp,
                r.single_shard_repair_amp,
                r.effective_domain_tolerance,
                format_nines(r.permanent_durability_nines),
                format_nines(r.availability_nines),
                r.read_failure_prob
            );
        }
    }
    for r in reports {
        for w in &r.warnings {
            println!("warning [{}]: {w}", r.scheme_label);
        }
    }
    if std::io::IsTerminal::is_terminal(&std::io::stdout()) {
        println!();
        println!("Columns:");
        println!("  N        Total shards per stripe (data + local parity + global parity)");
        println!("  MIN/MAX  Guaranteed / maximum simultaneous shard erasures survived");
        println!("  OVHD     Effective storage overhead (includes 16-byte MZEC shard header)");
        println!("  WR_BW    Write bandwidth overhead (total_shards / data_shards)");
        println!("  WR_IO    Write IOPS fan-out (shards written per stripe write)");
        println!("  AVG_RD   Average point-read amplification at the given loss_rate");
        println!("  STRP_RD  Average full-stripe read amplification at the given loss_rate");
        println!("  REPAIR   Shards read to rebuild one missing shard (1x rep, k RS, ceil(k/l) LRC, r_loc TB)");
        println!("  DOM_TOL  Effective failure-domain outages tolerated simultaneously");
        println!("  DUR_9S   Permanent durability in nines across drives and permanent layers");
        println!("  AVAIL_9S Steady-state read availability in nines across all layers");
        println!("  FAIL_P   Probability a stripe is unreadable at the given loss_rate");
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            if err.starts_with("either --cnode-anchor")
                || err.starts_with("invalid ")
                || err.starts_with("--auth-token is only supported")
            {
                ExitCode::from(2)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_format_ulrc_specs() {
        let p1 = parse_protection_spec("ulrc:24:3:3").expect("parse ulrc:24:3:3");
        assert_eq!(
            p1,
            ProtectionSpec::UniformLrc {
                k: 24,
                l: 3,
                g: 3,
                stripe_unit: 4096,
            }
        );
        assert_eq!(format_protection(&p1), "ulrc:24:3:3:4096");

        let p2 = parse_protection_spec("ulrc:16:2:3:65536").expect("parse ulrc:16:2:3:65536");
        assert_eq!(
            p2,
            ProtectionSpec::UniformLrc {
                k: 16,
                l: 2,
                g: 3,
                stripe_unit: 65536,
            }
        );
        assert_eq!(format_protection(&p2), "ulrc:16:2:3:65536");
        assert_eq!(parse_protection_spec(&format_protection(&p2)).unwrap(), p2);

        // --ulrc flag accepts both bare and prefixed forms
        assert_eq!(parse_ulrc("24:3:3").unwrap(), p1);
        assert_eq!(parse_ulrc("16:2:3:65536").unwrap(), p2);

        // Invalid ULRC specs are rejected
        assert!(parse_protection_spec("ulrc:16:1:3").is_err());
        assert!(parse_protection_spec("ulrc:16:2:0").is_err());
        assert!(parse_protection_spec("ulrc:16:2:3:3000").is_err());
        assert!(parse_protection_spec("ulrc:16:2").is_err());
    }

    #[test]
    fn ec_search_returns_sorted_pareto_frontier() {
        let topo = TopologyParams {
            domains: 40,
            drive_size_tb: 16.0,
            rebuild_bw_mbps: 200.0,
            ..TopologyParams::default()
        };
        let min_nines = 9.0;
        let frontier = ec_search(&topo, min_nines);
        assert!(!frontier.is_empty(), "expected Pareto-optimal candidates");
        for w in frontier.windows(2) {
            assert!(
                w[0].effective_storage_overhead <= w[1].effective_storage_overhead,
                "frontier must be ordered by overhead: {} > {}",
                w[0].effective_storage_overhead,
                w[1].effective_storage_overhead
            );
            assert!(
                w[0].single_shard_repair_amp >= w[1].single_shard_repair_amp,
                "Pareto frontier must trade lower overhead against higher/equal repair amp"
            );
        }
        for r in &frontier {
            assert!(r.permanent_durability_nines >= min_nines);
            assert!(r.total_shards <= topo.domains);
        }
    }

    #[test]
    fn cli_parses_cnode_anchor_alias_and_unified_fsck() {
        let cli1 = Cli::try_parse_from([
            "morze-ctl",
            "--cnode-anchor",
            "/tmp/a.json",
            "fs",
            "fsck",
            "--gc",
            "--gc-grace-ms",
            "250",
            "--dry-run",
        ])
        .expect("parse fs fsck");
        assert_eq!(cli1.anchor, Some(PathBuf::from("/tmp/a.json")));
        match cli1.command {
            Command::Fs {
                action:
                    FsAction::Fsck {
                        gc,
                        gc_grace_ms,
                        dry_run,
                    },
            } => {
                assert!(gc);
                assert_eq!(gc_grace_ms, 250);
                assert!(dry_run);
            }
            _ => panic!("expected Fs::Fsck"),
        }

        let cli2 = Cli::try_parse_from([
            "morze-ctl",
            "--anchor",
            "/tmp/b.json",
            "fs",
            "check",
            "--gc",
        ])
        .expect("parse fs check alias");
        assert_eq!(cli2.anchor, Some(PathBuf::from("/tmp/b.json")));
        match cli2.command {
            Command::Fs {
                action:
                    FsAction::Fsck {
                        gc,
                        gc_grace_ms,
                        dry_run,
                    },
            } => {
                assert!(gc);
                assert_eq!(gc_grace_ms, 5000);
                assert!(!dry_run);
            }
            _ => panic!("expected Fs::Fsck via check alias"),
        }
    }

    #[test]
    fn endpoint_helpers_handle_ipv4_and_ipv6() {
        assert_eq!(
            parse_endpoint("127.0.0.1", 9001).unwrap(),
            "127.0.0.1:9001".parse().unwrap()
        );
        assert_eq!(format_endpoint("127.0.0.1", 9001), "127.0.0.1:9001");
        assert_eq!(
            parse_endpoint("::1", 9002).unwrap(),
            "[::1]:9002".parse().unwrap()
        );
        assert_eq!(format_endpoint("::1", 9002), "[::1]:9002");
        assert_eq!(
            parse_endpoint("[::1]:8000", 9003).unwrap(),
            "[::1]:9003".parse().unwrap()
        );
        assert_eq!(format_endpoint("2001:db8::1", 443), "[2001:db8::1]:443");
        assert!(parse_endpoint("not-an-ip", 9000).is_err());
    }

    #[test]
    fn cli_parses_cnode_peers_id_addr_and_auth_token() {
        let cli = Cli::try_parse_from([
            "morze-ctl",
            "--cnode-peers=1=127.0.0.1:7001,2=[::1]:7002",
            "--auth-token=secret-tok",
            "status",
        ])
        .expect("parse cnode-peers and auth-token");
        assert_eq!(
            cli.peers,
            vec!["1=127.0.0.1:7001".to_string(), "2=[::1]:7002".to_string()]
        );
        assert_eq!(cli.auth_token.as_deref(), Some("secret-tok"));
        assert_eq!(
            parse_peer_arg(&cli.peers[0]).unwrap(),
            "127.0.0.1:7001".parse().unwrap()
        );
        assert_eq!(
            parse_peer_arg(&cli.peers[1]).unwrap(),
            "[::1]:7002".parse().unwrap()
        );
    }
}
