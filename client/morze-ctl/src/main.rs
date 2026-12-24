mod cluster;
mod ec;
mod format;
mod kv_lease;
mod repair;
mod tui;
mod viz;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use cnode::wire::{Anchor, AnchorPeer};
use morze_cnode_client::CnodeClient;
use rnode::CnodeRepairCoord;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CliError {
    Usage(String),
    Runtime(String),
}

impl CliError {
    pub(crate) fn usage(msg: impl Into<String>) -> Self {
        Self::Usage(msg.into())
    }

    pub(crate) fn runtime(msg: impl Into<String>) -> Self {
        Self::Runtime(msg.into())
    }

    #[cfg(test)]
    pub(crate) fn message(&self) -> &str {
        match self {
            Self::Usage(m) | Self::Runtime(m) => m,
        }
    }

    pub(crate) fn exit_code(&self) -> ExitCode {
        match self {
            Self::Usage(_) => ExitCode::from(2),
            Self::Runtime(_) => ExitCode::FAILURE,
        }
    }
}

impl From<String> for CliError {
    fn from(msg: String) -> Self {
        if msg.starts_with("either --cnode-anchor") || msg.starts_with("invalid ") {
            Self::Usage(msg)
        } else {
            Self::Runtime(msg)
        }
    }
}

#[derive(Parser)]
#[command(name = "morze-ctl", about = "Cluster control-plane CLI and TUI for morze")]
struct Cli {
    /// Path to a cnode anchor JSON file
    #[arg(
        long = "cnode-anchor",
        visible_alias = "anchor",
        global = true,
        conflicts_with = "peers"
    )]
    anchor: Option<PathBuf>,

    /// Comma-separated list of cnode peer addresses ([id=]host:port)
    #[arg(
        long = "cnode-peers",
        visible_alias = "peers",
        global = true,
        value_delimiter = ','
    )]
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
    /// Show the full cluster map
    Map,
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
        /// Replication spec (e.g. rep:3:2 or 3/2)
        #[arg(long)]
        rep: Option<String>,
    },
    /// Replicated KV store commands
    Kv {
        #[command(subcommand)]
        action: KvAction,
    },
    /// Distributed lease commands
    Lease {
        #[command(subcommand)]
        action: LeaseAction,
    },
    /// Raft membership configuration change commands
    ConfChange {
        #[command(subcommand)]
        action: ConfChangeAction,
    },
    /// Repair queue, scan, and corrupt-chunk reporting commands
    Repair {
        #[command(subcommand)]
        action: repair::RepairAction,
    },
    /// Offline EC/LRC/ULRC/replication overhead and durability calculator
    Ec {
        #[command(subcommand)]
        action: ec::EcAction,
    },
    /// ASCII failure-domain and PG placement visualizer
    Viz(VizArgs),
    /// Interactive live cluster dashboard TUI
    Tui,
}

#[derive(Subcommand)]
enum NodeAction {
    /// List nodes in the cluster map
    List,
    /// Update a node's state (up, draining, down)
    SetState {
        /// Node ID
        id: u64,
        /// Target state (up, draining, down)
        state: String,
    },
}

#[derive(Subcommand)]
enum DeviceAction {
    /// Update a device's state (in, out, degraded)
    SetState {
        /// Node ID
        node: u64,
        /// Device ID
        device: u64,
        /// Target state (in, out, degraded)
        state: String,
    },
}

#[derive(Subcommand)]
enum PoolAction {
    /// Create a new pool
    Create {
        /// Pool ID
        #[arg(long)]
        id: u32,
        /// Pool name
        #[arg(long)]
        name: String,
        /// Power-of-two PG count
        #[arg(long, default_value_t = 64)]
        pg_count: u64,
        /// Failure domain level (e.g. rack, host)
        #[arg(long, default_value = "rack")]
        domain: String,
        /// Replication spec (e.g. rep:3:2 or 3/2)
        #[arg(long)]
        rep: Option<String>,
        /// Additional allowed protection specs (comma-separated or repeated)
        #[arg(long, value_delimiter = ',')]
        allowed: Vec<String>,
        /// Domain anti-affinity constraints (e.g. rack:1,power:3)
        #[arg(long = "domain-constraint", value_delimiter = ',')]
        domain_constraints: Vec<String>,
        /// Mark pool as a metadata pool
        #[arg(long)]
        is_meta: bool,
    },
    /// List pools in the cluster map
    List,
    /// Set an explicit acting-set override for a PG
    OverridePg {
        /// Pool ID
        #[arg(long)]
        pool: u32,
        /// PG ID
        #[arg(long)]
        pg: u64,
        /// Ordered device IDs (comma-separated or repeated)
        #[arg(long, value_delimiter = ',')]
        devices: Vec<u64>,
    },
    /// Clear an acting-set override for a PG
    ClearOverride {
        /// Pool ID
        #[arg(long)]
        pool: u32,
        /// PG ID
        #[arg(long)]
        pg: u64,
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
}

#[derive(Subcommand)]
enum KvAction {
    /// Get a key from the replicated KV store
    Get {
        /// Key name
        key: String,
    },
    /// Put a key into the replicated KV store
    Put {
        /// Key name
        key: String,
        /// Value string (mutually exclusive with --file)
        value: Option<String>,
        /// Read value bytes from a file
        #[arg(long)]
        file: Option<PathBuf>,
        /// Optional lease key to attach
        #[arg(long)]
        lease_key: Option<String>,
    },
    /// Delete a key from the replicated KV store
    Delete {
        /// Key name
        key: String,
    },
    /// List keys matching an optional prefix
    List {
        /// Key prefix
        #[arg(long, default_value = "")]
        prefix: String,
    },
}

#[derive(Subcommand)]
enum LeaseAction {
    /// Get a lease record by key
    Get {
        /// Lease key
        key: String,
    },
    /// Acquire or renew a lease
    Acquire {
        /// Lease key
        key: String,
        /// Owner node ID
        #[arg(long)]
        owner: u64,
        /// Lease TTL in milliseconds
        #[arg(long, default_value_t = 30_000)]
        ttl_ms: u64,
    },
    /// Release an existing lease
    Release {
        /// Lease key
        key: String,
        /// Owner node ID
        #[arg(long)]
        owner: u64,
        /// Current lease epoch
        #[arg(long)]
        lease_epoch: u64,
    },
    /// List leases matching an optional prefix
    List {
        /// Key prefix
        #[arg(long, default_value = "")]
        prefix: String,
    },
}

#[derive(Subcommand)]
enum ConfChangeAction {
    /// Add a voting cnode peer
    AddVoter {
        /// Peer node ID
        #[arg(long)]
        id: u64,
        /// Peer socket address (host:port)
        #[arg(long)]
        addr: String,
    },
    /// Remove a voting cnode peer
    RemoveVoter {
        /// Peer node ID
        #[arg(long)]
        id: u64,
    },
}

#[derive(Args, Clone, Debug)]
struct VizArgs {
    /// Number of racks in synthetic mode
    #[arg(long, default_value_t = 6)]
    racks: u32,
    /// Nodes per rack in synthetic mode
    #[arg(long, default_value_t = 2)]
    nodes_per_rack: u32,
    /// Drives per node in synthetic mode
    #[arg(long, default_value_t = 2)]
    drives_per_node: u32,
    /// Drive sizes in TB (comma-separated) in synthetic mode
    #[arg(long, value_delimiter = ',', default_value = "15.36,30.72,61.44")]
    drive_sizes_tb: Vec<f64>,
    /// Maximum racks to show in the ASCII tree (0 = all)
    #[arg(long, default_value_t = 8)]
    max_racks_shown: usize,
    /// Replication spec to simulate (e.g. rep:3:2 or 3/2)
    #[arg(long, default_value = "rep:3:2")]
    rep: String,
    /// Number of sample chunks to place
    #[arg(long, default_value_t = 256)]
    samples: usize,
    /// Number of placement groups
    #[arg(long, default_value_t = 64)]
    pg_count: u64,
    /// Domain constraints (e.g. rack:1)
    #[arg(long = "domain-constraint", value_delimiter = ',')]
    domain_constraints: Vec<String>,
}

fn connect(cli: &Cli) -> Result<(CnodeClient, Anchor), String> {
    if let Some(ref anchor_path) = cli.anchor {
        let mut anchor =
            Anchor::load(anchor_path).map_err(|e| format!("failed to load anchor: {e}"))?;
        if let Some(ref token) = cli.auth_token {
            anchor.auth_token = Some(token.clone());
        }
        let client = CnodeClient::from_anchor(&anchor)
            .map_err(|e| format!("failed to connect from anchor: {e}"))?;
        Ok((client, anchor))
    } else if !cli.peers.is_empty() {
        let addrs: Vec<std::net::SocketAddr> = cli
            .peers
            .iter()
            .map(|s| format::parse_peer_arg(s))
            .collect::<Result<_, _>>()?;
        let peers = addrs
            .iter()
            .enumerate()
            .map(|(idx, addr)| AnchorPeer {
                id: (idx + 1) as u64,
                addr: addr.to_string(),
                raft_secret: None,
            })
            .collect();
        let anchor = Anchor {
            cluster_uuid: 0,
            peers,
            auth_token: cli.auth_token.clone(),
            raft_token: None,
        };
        let client = CnodeClient::from_peers(addrs)
            .map_err(|e| format!("failed to connect to peers: {e}"))?
            .with_auth_token(cli.auth_token.clone());
        Ok((client, anchor))
    } else {
        Err(
            "either --cnode-anchor <path> or --cnode-peers <[id=]addr,...> must be provided"
                .to_string(),
        )
    }
}

fn run(cli: Cli) -> Result<(), CliError> {
    if let Command::Ec { ref action } = cli.command {
        return ec::run_ec(action, cli.json);
    }

    if let Command::Viz(ref args) = cli.command {
        let map = if cli.anchor.is_some() || !cli.peers.is_empty() {
            let (mut client, _) = connect(&cli)?;
            Some(
                client
                    .get_map(0)
                    .map_err(|e| CliError::runtime(format!("get_map failed: {e}")))?,
            )
        } else {
            None
        };
        return viz::run_viz(map.as_ref(), args, cli.json).map_err(CliError::from);
    }

    let (mut client, anchor) = connect(&cli)?;
    match &cli.command {
        Command::Status => cluster::handle_status(&mut client, cli.json).map_err(CliError::from),
        Command::Map => cluster::handle_map(&mut client, cli.json).map_err(CliError::from),
        Command::Node { action } => {
            cluster::handle_node(&mut client, action, cli.json).map_err(CliError::from)
        }
        Command::Device { action } => {
            cluster::handle_device(&mut client, action, cli.json).map_err(CliError::from)
        }
        Command::Pool { action } => {
            cluster::handle_pool(&mut client, &anchor, action, cli.json).map_err(CliError::from)
        }
        Command::Place { pool, chunk, rep } => {
            cluster::handle_place(&mut client, *pool, *chunk, rep.as_deref(), cli.json)
                .map_err(CliError::from)
        }
        Command::Kv { action } => kv_lease::handle_kv(&mut client, action, cli.json),
        Command::Lease { action } => kv_lease::handle_lease(&mut client, action, cli.json),
        Command::ConfChange { action } => {
            cluster::handle_conf_change(&mut client, action, cli.json).map_err(CliError::from)
        }
        Command::Repair { action } => {
            let mut coord = CnodeRepairCoord::new(client)
                .map_err(|e| CliError::runtime(format!("failed to init repair coord: {e}")))?;
            repair::run_repair(action, &mut coord, cli.json)
        }
        Command::Ec { .. } => unreachable!("handled before connect"),
        Command::Viz(_) => unreachable!("handled before connect"),
        Command::Tui => tui::run(&mut client).map_err(CliError::from),
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            match &e {
                CliError::Usage(msg) | CliError::Runtime(msg) => eprintln!("error: {msg}"),
            }
            e.exit_code()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cnode::ProtectionSpec;

    #[test]
    fn parse_and_format_protection_replicate() {
        let p = format::parse_protection("rep:3:2").unwrap();
        assert_eq!(p, ProtectionSpec::Replicate { n: 3, w: 2 });
        assert_eq!(format::format_protection(&p), "rep 3/2");
        assert_eq!(
            format::parse_protection("3/2").unwrap(),
            ProtectionSpec::Replicate { n: 3, w: 2 }
        );
        assert!(format::parse_protection("ec:8:2:4096").is_err());
        assert!(format::parse_protection("8+2").is_err());
        assert!(format::parse_protection("ulrc:24:3:3").is_err());
        assert!(format::parse_protection("invalid").is_err());
    }

    #[test]
    fn endpoint_helpers_handle_ipv4_and_ipv6() {
        assert_eq!(
            format::parse_endpoint("127.0.0.1", 9001).unwrap(),
            "127.0.0.1:9001".parse().unwrap()
        );
        assert_eq!(format::format_endpoint("127.0.0.1", 9001), "127.0.0.1:9001");
        assert_eq!(
            format::parse_endpoint("::1", 9002).unwrap(),
            "[::1]:9002".parse().unwrap()
        );
        assert_eq!(format::format_endpoint("::1", 9002), "[::1]:9002");
        assert_eq!(
            format::parse_endpoint("[::1]:8000", 9003).unwrap(),
            "[::1]:9003".parse().unwrap()
        );
        assert!(format::parse_endpoint("not-an-ip", 9000).is_err());
    }

    #[test]
    fn cli_parses_anchor_alias_peers_and_auth_token() {
        let cli1 = Cli::try_parse_from([
            "morze-ctl",
            "--anchor",
            "/tmp/a.json",
            "--auth-token=secret-tok",
            "status",
        ])
        .expect("parse --anchor");
        assert_eq!(cli1.anchor, Some(PathBuf::from("/tmp/a.json")));
        assert_eq!(cli1.auth_token.as_deref(), Some("secret-tok"));

        let cli2 = Cli::try_parse_from([
            "morze-ctl",
            "--cnode-peers=1=127.0.0.1:7001,2=[::1]:7002",
            "--json",
            "pool",
            "list",
        ])
        .expect("parse --cnode-peers");
        assert_eq!(
            cli2.peers,
            vec!["1=127.0.0.1:7001".to_string(), "2=[::1]:7002".to_string()]
        );
        assert!(cli2.json);
        assert_eq!(
            format::parse_peer_arg(&cli2.peers[0]).unwrap(),
            "127.0.0.1:7001".parse().unwrap()
        );
        assert_eq!(
            format::parse_peer_arg(&cli2.peers[1]).unwrap(),
            "[::1]:7002".parse().unwrap()
        );
    }

    #[test]
    fn cli_parses_kv_lease_and_conf_change() {
        let kv = Cli::try_parse_from([
            "morze-ctl",
            "--cnode-anchor",
            "/tmp/a.json",
            "kv",
            "put",
            "my/key",
            "hello",
        ])
        .expect("parse kv put");
        assert!(matches!(
            kv.command,
            Command::Kv {
                action: KvAction::Put { .. }
            }
        ));

        let lease = Cli::try_parse_from([
            "morze-ctl",
            "--cnode-anchor",
            "/tmp/a.json",
            "lease",
            "acquire",
            "lock/a",
            "--owner",
            "7",
            "--ttl-ms",
            "5000",
        ])
        .expect("parse lease acquire");
        assert!(matches!(
            lease.command,
            Command::Lease {
                action: LeaseAction::Acquire {
                    owner: 7,
                    ttl_ms: 5000,
                    ..
                }
            }
        ));

        let cc = Cli::try_parse_from([
            "morze-ctl",
            "--cnode-anchor",
            "/tmp/a.json",
            "conf-change",
            "add-voter",
            "--id",
            "4",
            "--addr",
            "127.0.0.1:7004",
        ])
        .expect("parse conf-change add-voter");
        assert!(matches!(
            cc.command,
            Command::ConfChange {
                action: ConfChangeAction::AddVoter { id: 4, .. }
            }
        ));
    }
}
