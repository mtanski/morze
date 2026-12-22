mod tui;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cnode::wire::Anchor;
use cnode::{place_chunk, DeviceState, NodeState, PoolPolicy, ProtectionSpec};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;

#[derive(Parser)]
#[command(name = "morze-ctl", about = "Cluster control-plane CLI and TUI for morze")]
struct Cli {
    /// Path to a cnode anchor JSON file
    #[arg(long, global = true, conflicts_with = "peers")]
    anchor: Option<PathBuf>,

    /// Comma-separated list of cnode peer addresses (host:port)
    #[arg(long, global = true, value_delimiter = ',')]
    peers: Vec<String>,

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
        #[arg(long, conflicts_with = "ec")]
        rep: Option<String>,
        /// Erasure coding spec K+M (e.g. 8+2)
        #[arg(long)]
        ec: Option<String>,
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
    /// Interactive cluster status TUI
    Top,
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
        #[arg(long, default_value_t = 256)]
        pg_count: u64,
        /// Failure domain level (e.g. rack, host, region)
        #[arg(long, default_value = "rack")]
        domain: String,
        /// Replication spec N/W (e.g. 3/2)
        #[arg(long, conflicts_with = "ec")]
        rep: Option<String>,
        /// Erasure coding spec K+M (e.g. 8+2)
        #[arg(long)]
        ec: Option<String>,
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

fn parse_protection(rep: &Option<String>, ec: &Option<String>) -> Result<Option<ProtectionSpec>, String> {
    if let Some(ref r) = rep {
        Ok(Some(parse_rep(r)?))
    } else if let Some(ref e) = ec {
        Ok(Some(parse_ec(e)?))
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
    }
}

fn connect(cli: &Cli) -> Result<CnodeClient, String> {
    if let Some(ref anchor_path) = cli.anchor {
        let anchor = Anchor::load(anchor_path).map_err(|e| format!("failed to load anchor: {e}"))?;
        CnodeClient::from_anchor(&anchor).map_err(|e| format!("failed to connect from anchor: {e}"))
    } else if !cli.peers.is_empty() {
        let addrs: Vec<std::net::SocketAddr> = cli
            .peers
            .iter()
            .map(|s| s.parse().map_err(|e| format!("invalid peer '{s}': {e}")))
            .collect::<Result<_, _>>()?;
        CnodeClient::from_peers(addrs)
            .map_err(|e| format!("failed to connect to peers: {e}"))
    } else {
        Err("either --anchor <path> or --peers <addr,...> must be provided".to_string())
    }
}

fn run(cli: Cli) -> Result<(), String> {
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
            } => {
                let protection = parse_protection(rep, ec)?
                    .unwrap_or(ProtectionSpec::Replicate { n: 3, w: 2 });
                let policy = PoolPolicy {
                    device_class: None,
                    failure_domain_level: domain.clone(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: protection,
                    allowed_protections: vec![protection],
                    max_bytes: None,
                };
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
                        })
                    );
                } else {
                    println!("created pool {id} ({name}) at map_epoch {epoch}");
                }
            }
        },
        Command::Place {
            pool,
            chunk,
            rep,
            ec,
        } => {
            let map = client.get_map(0).map_err(|e| format!("get_map failed: {e}"))?;
            let protection = match parse_protection(rep, ec)? {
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
                        format!("{}:{}", t.addr, t.udp_port),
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
                return Err("--anchor <path> is required for `chunks`".to_string());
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
                    let addr: std::net::SocketAddr = format!("{}:{}", n.addr, d.udp_port)
                        .parse()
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
        Command::Top => {
            tui::run(&mut client)?;
        }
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
