//! Multi-client `shinkansen` RPC benchmark for `lfsnode`.
//!
//! Supports `--embedded` (spawns local `cnode` + 3 RAM `snode`s + `LfsServer`)
//! or `--cnode-anchor <path>` against an already-running cluster.

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use cnode::map::PoolPolicy;
use cnode::wire::{Anchor, AnchorPeer};
use lfsnode::cnode_coord::CnodeCoordClient;
use lfsnode::model::InodeMeta;
use lfsnode::server::{LfsConfig, LfsHandle, LfsServer};
use lfsnode::shard_table::{init_fs_root, FsShardId, InodeId};
use lfsnode::wire::{FsRequest, FsResponse, LfsNodeInfo, CODE_NOT_OWNER};
use morze_cnode_client::CnodeClient;
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

const FRAME_SIZE: usize = 65_507;
const DEFAULT_MAX_INFLIGHT: usize = 64;
const DEFAULT_MTU: usize = 4096;
const ROOT_INODE: InodeId = 1;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Workload {
    Stat,
    Create,
    Mixed,
    Skew,
}

impl std::fmt::Display for Workload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Workload::Stat => write!(f, "stat"),
            Workload::Create => write!(f, "create"),
            Workload::Mixed => write!(f, "mixed"),
            Workload::Skew => write!(f, "skew"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum SnodeBackend {
    Extent,
    Mem,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum SnodeFlush {
    Delayed,
    Durable,
    Fsync,
    None,
}

impl SnodeFlush {
    fn as_flag(self) -> &'static str {
        match self {
            SnodeFlush::Delayed => "delayed",
            SnodeFlush::Durable => "durable",
            SnodeFlush::Fsync => "fsync",
            SnodeFlush::None => "none",
        }
    }
}

#[derive(Debug, Parser)]
#[command(name = "lfsnode-bench", about = "Multi-client RPC benchmark for lfsnode")]
struct Cli {
    /// Benchmark workload.
    #[arg(long, value_enum, default_value_t = Workload::Stat)]
    workload: Workload,

    /// Number of concurrent client threads (each with its own shinkansen session).
    #[arg(long, default_value_t = 4)]
    clients: usize,

    /// Total number of RPC operations to execute across all clients.
    #[arg(long, default_value_t = 1000)]
    ops: usize,

    /// Number of snode and lfsnode lanes (passed to embedded snodes and LfsConfig).
    #[arg(long, default_value_t = 1)]
    lanes: usize,

    /// Number of shards to distribute across lfsnodes and lanes.
    #[arg(long, default_value_t = 1)]
    shards: usize,

    /// Number of embedded lfsnode instances to spawn (used with --embedded).
    #[arg(long, default_value_t = 1)]
    lfs_nodes: usize,

    /// Spawn an embedded local cluster (1 cnode + 3 snodes + K lfsnodes).
    #[arg(long, conflicts_with = "cnode_anchor")]
    embedded: bool,

    /// Storage backend for embedded snodes (default: extent).
    #[arg(long, value_enum, default_value_t = SnodeBackend::Extent)]
    snode_backend: SnodeBackend,

    /// Flush policy for embedded extent snodes.
    #[arg(long, value_enum, default_value_t = SnodeFlush::Delayed)]
    snode_flush: SnodeFlush,

    /// Metadata shard count for each embedded extent snode image (clamped >= --lanes).
    #[arg(long, default_value_t = 4)]
    snode_shards: usize,

    /// Optional directory for embedded cnode/snode store files (defaults to temp dir).
    #[arg(long)]
    snode_dir: Option<PathBuf>,

    /// Path to cnode cluster anchor JSON file.
    #[arg(long, conflicts_with = "embedded")]
    cnode_anchor: Option<PathBuf>,

    /// Per-RPC timeout in milliseconds.
    #[arg(long, default_value_t = 5000)]
    timeout_ms: u64,

    /// Metadata pool ID used when initializing the root shard in embedded mode.
    #[arg(long, default_value_t = 1)]
    pool_id: u32,

    /// Target filesystem shard ID.
    #[arg(long, default_value_t = 0)]
    shard_id: FsShardId,

    /// Create pool `--pool-id` (if missing) and initialize root shard 0 before benchmarking.
    #[arg(long, default_value_t = false)]
    init_root: bool,
}

struct ChildGuard {
    children: Vec<Child>,
    cleanup_dir: Option<PathBuf>,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for mut child in self.children.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(dir) = self.cleanup_dir.take() {
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

struct EmbeddedCluster {
    anchor: Anchor,
    _lfs: Vec<LfsHandle>,
    _procs: ChildGuard,
}

struct ShardTarget {
    shard_id: FsShardId,
    root_inode: InodeId,
    addr: SocketAddr,
    seed_inodes: Arc<Vec<InodeId>>,
}

struct BenchClient {
    addr: SocketAddr,
    session: Session<BatchIoUring>,
    timeout_ms: u64,
    auth_token: Option<Vec<u8>>,
}

#[derive(Debug)]
enum RpcError {
    NotOwner,
    Timeout,
    Failed(String),
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RpcError::NotOwner => f.write_str("not owner"),
            RpcError::Timeout => f.write_str("timeout"),
            RpcError::Failed(msg) => f.write_str(msg),
        }
    }
}

impl BenchClient {
    fn open(
        addr: SocketAddr,
        timeout_ms: u64,
        auth_token: Option<&[u8]>,
    ) -> std::io::Result<Self> {
        let bind_addr: SocketAddr = if addr.ip().is_loopback() {
            if addr.is_ipv6() {
                SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, 0))
            } else {
                SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0))
            }
        } else if addr.is_ipv6() {
            SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, 0))
        } else {
            SocketAddr::from((std::net::Ipv4Addr::UNSPECIFIED, 0))
        };
        let bearer = BatchIoUring::bind(bind_addr, FRAME_SIZE)?;
        let mut session = Session::client(
            bearer,
            Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU),
            addr,
        );
        let auth_vec = auth_token.map(|t| t.to_vec());
        session.set_auth_token(auth_vec.clone());
        Ok(Self {
            addr,
            session,
            timeout_ms,
            auth_token: auth_vec,
        })
    }

    fn reconnect(&mut self) -> Result<(), RpcError> {
        let reopened = Self::open(self.addr, self.timeout_ms, self.auth_token.as_deref())
            .map_err(|e| RpcError::Failed(format!("reconnect: {e}")))?;
        self.session = reopened.session;
        Ok(())
    }

    fn call(&mut self, req: &FsRequest) -> Result<FsResponse, RpcError> {
        let op = req.op();
        let payload = req.to_capnp();
        let start_ms = now_ms();
        let deadline_ms = start_ms.saturating_add(self.timeout_ms);
        let mut req_id: Option<u64> = None;
        let mut spins: u32 = 0;

        loop {
            let now = now_ms();
            if req_id.is_none() {
                match self
                    .session
                    .submit_small(op, 0, 0, &payload, self.timeout_ms, now, false)
                {
                    Ok(id) => req_id = Some(id),
                    Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {}
                    Err(e) => return Err(RpcError::Failed(format!("submit_small: {e:?}"))),
                }
            }
            for event in self.session.poll(now) {
                match event {
                    Event::Completed { request_id, reply } if Some(request_id) == req_id => {
                        return match reply {
                            Reply::Ok { body } => FsResponse::from_capnp(op, &body)
                                .map_err(|e| RpcError::Failed(format!("decode: {e}"))),
                            Reply::Err { code, message } => {
                                if code == CODE_NOT_OWNER {
                                    Err(RpcError::NotOwner)
                                } else {
                                    Err(RpcError::Failed(format!("rpc {code:#x}: {message}")))
                                }
                            }
                            Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                Err(RpcError::Failed("unexpected chunk reply".to_string()))
                            }
                        };
                    }
                    Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                        let _ = self.reconnect();
                        return Err(RpcError::Timeout);
                    }
                    Event::HandshakeFailed { reason, .. } => {
                        let _ = self.reconnect();
                        return Err(RpcError::Failed(format!("handshake failed: {reason:?}")));
                    }
                    _ => {}
                }
            }
            if now >= deadline_ms {
                let _ = self.reconnect();
                return Err(RpcError::Timeout);
            }
            spins = spins.saturating_add(1);
            if spins > 256 {
                thread::yield_now();
            }
        }
    }
}

#[derive(Default)]
struct ClientStats {
    latencies_us: Vec<u64>,
    ok: u64,
    failed: u64,
    not_owner: u64,
    timeouts: u64,
}

use reactor::unix_now_ms as now_ms;

fn free_udp_port() -> Result<u16, String> {
    let sock = UdpSocket::bind("127.0.0.1:0")
        .map_err(|e| format!("bind ephemeral UDP port: {e}"))?;
    sock.local_addr()
        .map(|a| a.port())
        .map_err(|e| format!("ephemeral socket local_addr: {e}"))
}

fn locate_binary(name: &str) -> Result<PathBuf, String> {
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let candidate = dir.join(name);
            if candidate.exists() {
                return Ok(candidate);
            }
        }
    }
    let fallback = PathBuf::from("target").join("release").join(name);
    if fallback.exists() {
        return Ok(fallback);
    }
    Err(format!(
        "could not locate `{name}` binary (build release binaries first)"
    ))
}

fn load_anchor(path: &Path) -> Result<Anchor, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read anchor {}: {e}", path.display()))?;
    serde_json::from_str(&raw)
        .map_err(|e| format!("failed to parse anchor {}: {e}", path.display()))
}

fn discover_lfsnodes(anchor: &Anchor) -> Result<Vec<LfsNodeInfo>, String> {
    let mut cnode = CnodeClient::from_anchor(anchor).map_err(|e| format!("cnode client: {e}"))?;
    let entries = cnode
        .kv_list("fs/nodes/")
        .map_err(|e| format!("kv_list fs/nodes/: {e}"))?;
    let mut nodes = Vec::new();
    for entry in entries.values() {
        if let Ok(info) = morze_lfs_proto::disk_codec::decode_node_info_packed(&entry.value) {
            nodes.push(info);
        }
    }
    nodes.sort_by_key(|n| n.node_id);
    Ok(nodes)
}

fn node_lane_addr(node: &LfsNodeInfo, lane_idx: usize) -> Result<SocketAddr, String> {
    let raw = if !node.lane_addrs.is_empty() {
        &node.lane_addrs[lane_idx % node.lane_addrs.len()]
    } else {
        &node.addr
    };
    raw.parse::<SocketAddr>()
        .map_err(|e| format!("invalid lfsnode addr {raw}: {e}"))
}

fn start_embedded(
    lanes: usize,
    lfs_nodes: usize,
    pool_id: u32,
    snode_backend: SnodeBackend,
    snode_flush: SnodeFlush,
    snode_shards: usize,
    snode_dir: Option<&Path>,
) -> Result<EmbeddedCluster, String> {
    let cnode_bin = locate_binary("cnode")?;
    let snode_bin = locate_binary("snode")?;
    let snode_fsck_bin = if snode_backend == SnodeBackend::Extent {
        Some(locate_binary("snode-fsck")?)
    } else {
        None
    };

    let base_dir = snode_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(std::env::temp_dir);
    let tmp_dir = base_dir.join(format!(
        "morze_lfsnode_bench_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).map_err(|e| format!("create tmp dir: {e}"))?;

    let mut procs = ChildGuard {
        children: Vec::new(),
        cleanup_dir: Some(tmp_dir.clone()),
    };

    let cnode_port = free_udp_port()?;
    let cnode_addr_str = format!("127.0.0.1:{cnode_port}");
    let anchor = Anchor {
        cluster_uuid: 0xB3EC_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: cnode_addr_str.clone(),
            raft_secret: None,
        }],
        auth_token: Some("lfsnode-bench-local-token".to_string()),
        raft_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    let anchor_json =
        serde_json::to_string_pretty(&anchor).map_err(|e| format!("serialize anchor: {e}"))?;
    std::fs::write(&anchor_path, anchor_json).map_err(|e| format!("write anchor: {e}"))?;

    let cnode_child = Command::new(&cnode_bin)
        .args([
            "serve",
            "--id",
            "1",
            "--anchor",
            anchor_path.to_str().ok_or("non-utf8 anchor path")?,
            "--data",
            tmp_dir
                .join("cnode-1.redb")
                .to_str()
                .ok_or("non-utf8 redb path")?,
            "--bind",
            &cnode_addr_str,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("spawn cnode: {e}"))?;
    procs.children.push(cnode_child);

    let mut cnode_client =
        CnodeClient::from_anchor(&anchor).map_err(|e| format!("cnode client: {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        if Instant::now() >= deadline {
            return Err("embedded cnode failed to elect leader within 10s".to_string());
        }
        thread::sleep(Duration::from_millis(50));
    }

    let extent_shards = snode_shards.max(lanes);
    for i in 1..=3u64 {
        let port = free_udp_port()?;
        let mut cmd = Command::new(&snode_bin);
        cmd.args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--lanes",
            &lanes.to_string(),
            "--cnode-anchor",
            anchor_path.to_str().ok_or("non-utf8 anchor path")?,
            "--node-id",
            &i.to_string(),
            "--rack",
            &format!("rack-{i}"),
        ]);
        match snode_backend {
            SnodeBackend::Mem => {
                cmd.arg("--mem");
            }
            SnodeBackend::Extent => {
                let img = tmp_dir.join(format!("snode-{i}.mzex"));
                let img_str = img.to_str().ok_or("non-utf8 mzex path")?;
                let fsck_bin = snode_fsck_bin
                    .as_ref()
                    .ok_or("snode-fsck binary not located")?;
                let status = Command::new(fsck_bin)
                    .args([
                        "format-extent",
                        img_str,
                        "--class",
                        "nvme",
                        "--shards",
                        &extent_shards.to_string(),
                        "--unit-mib",
                        "1",
                        "--units",
                        "256",
                        "--meta-mib",
                        "4",
                    ])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .map_err(|e| format!("spawn snode-fsck {i}: {e}"))?;
                if !status.success() {
                    return Err(format!("snode-fsck format-extent failed for snode {i}"));
                }
                cmd.args([
                    "--device",
                    img_str,
                    "--device-flush",
                    snode_flush.as_flag(),
                ]);
                if snode_flush == SnodeFlush::Durable {
                    cmd.args(["--durable-commit-ms", "2"]);
                }
            }
        }
        let child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("spawn snode {i}: {e}"))?;
        procs.children.push(child);
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut cached_map = None;
    loop {
        if cnode_client.sync_map(&mut cached_map).is_ok() {
            if cached_map.as_ref().is_some_and(|m| m.nodes.len() == 3) {
                break;
            }
        }
        if Instant::now() >= deadline {
            return Err("not all 3 embedded snodes registered within 15s".to_string());
        }
        thread::sleep(Duration::from_millis(100));
    }

    let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": { "Replicate": { "n": 3, "w": 2 } },
        "allowed_protections": [{ "Replicate": { "n": 3, "w": 2 } }],
        "max_bytes": null,
        "domain_constraints": []
    }))
    .map_err(|e| format!("build PoolPolicy: {e}"))?;
    cnode_client
        .create_pool(pool_id, "bench-pool".to_string(), policy, 64)
        .map_err(|e| format!("create_pool {pool_id}: {e}"))?;

    let mut lfs_handles = Vec::with_capacity(lfs_nodes);
    for idx in 0..lfs_nodes {
        let lfs_addr = SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, free_udp_port()?));
        let node_id = (idx + 1) as u64;
        let lfs =
            LfsServer::spawn(LfsConfig::new(node_id, anchor.clone(), lfs_addr).with_lanes(lanes))
                .map_err(|e| format!("spawn LfsServer {node_id}: {e}"))?;
        lfs_handles.push(lfs);
    }

    let coord =
        CnodeCoordClient::from_anchor(&anchor).map_err(|e| format!("CnodeCoordClient: {e}"))?;
    init_fs_root(&coord, pool_id, ROOT_INODE).map_err(|e| format!("init_fs_root: {e}"))?;

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = discover_lfsnodes(&anchor) {
            if nodes.len() >= lfs_nodes {
                break;
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "not all {lfs_nodes} embedded lfsnodes registered within 10s"
            ));
        }
        thread::sleep(Duration::from_millis(50));
    }

    Ok(EmbeddedCluster {
        anchor,
        _lfs: lfs_handles,
        _procs: procs,
    })
}

fn default_file_meta(now: u64) -> InodeMeta {
    InodeMeta {
        uid: 0,
        gid: 0,
        mode: 0o644,
        size: 0,
        ctime_ms: now,
        mtime_ms: now,
        xattrs: Default::default(),
    }
}

fn seed_inodes(
    addr: SocketAddr,
    shard_id: FsShardId,
    parent: InodeId,
    count: usize,
    timeout_ms: u64,
    auth_token: Option<&[u8]>,
) -> Result<Vec<InodeId>, String> {
    let mut client = BenchClient::open(addr, timeout_ms, auth_token)
        .map_err(|e| format!("open seed client: {e}"))?;
    let mut inodes = Vec::with_capacity(count);
    let now = now_ms();
    for i in 0..count {
        let name = format!("seed_{shard_id}_{now}_{i}");
        let req = FsRequest::Create {
            shard_id,
            parent,
            name,
            meta: default_file_meta(now),
            now_ms: now,
            request_id: 0,
            client_id: 0,
        };
        match client.call(&req) {
            Ok(FsResponse::Create(ino)) => inodes.push(ino),
            Ok(_) => return Err("unexpected response during seed create".to_string()),
            Err(_) => return Err(format!("failed to create seed inode {i} on shard {shard_id}")),
        }
    }
    Ok(inodes)
}

fn prepare_shards(
    nodes: &[LfsNodeInfo],
    shards: usize,
    base_shard_id: FsShardId,
    timeout_ms: u64,
    auth_token: Option<&[u8]>,
) -> Result<Vec<(FsShardId, InodeId, SocketAddr)>, String> {
    let mut targets = Vec::with_capacity(shards);
    if shards == 1 {
        let owner_idx = (base_shard_id as usize) % nodes.len();
        let addr = node_lane_addr(&nodes[owner_idx], base_shard_id as usize)?;
        let mut client = BenchClient::open(addr, timeout_ms, auth_token)
            .map_err(|e| format!("open warm client: {e}"))?;
        let _ = client
            .call(&FsRequest::Stat {
                shard_id: base_shard_id,
                inode: ROOT_INODE,
            })
            .map_err(|_| format!("failed to warm shard {base_shard_id}"))?;
        targets.push((base_shard_id, ROOT_INODE, addr));
        return Ok(targets);
    }

    let root_addr = node_lane_addr(&nodes[0], 0)?;
    let mut root_client = BenchClient::open(root_addr, timeout_ms, auth_token)
        .map_err(|e| format!("open root client: {e}"))?;
    let mut shard_roots = Vec::with_capacity(shards);
    shard_roots.push((0u64, ROOT_INODE));
    for child_shard_id in 1..(shards as u64) {
        let name = format!("bench_shard_{child_shard_id}");
        let sub_id = match root_client.call(&FsRequest::Mkdir {
            shard_id: 0,
            parent: ROOT_INODE,
            name: name.clone(),
            meta: InodeMeta {
                uid: 0,
                gid: 0,
                mode: 0o755,
                size: 0,
                ctime_ms: now_ms(),
                mtime_ms: now_ms(),
                xattrs: Default::default(),
            },
            settings: None,
            request_id: 0,
            client_id: 0,
        }) {
            Ok(FsResponse::Mkdir(id)) => id,
            other => {
                return Err(format!(
                    "failed to mkdir root for shard {child_shard_id}: {other:?}"
                ))
            }
        };
        match root_client.call(&FsRequest::SplitSubtree {
            shard_id: 0,
            parent: ROOT_INODE,
            name,
            child_shard_id,
        }) {
            Ok(FsResponse::SplitSubtree) => {}
            other => {
                return Err(format!(
                    "failed to split shard {child_shard_id}: {other:?}"
                ))
            }
        }
        shard_roots.push((child_shard_id, sub_id));
    }

    for (shard_id, root_inode) in shard_roots {
        let owner_idx = (shard_id as usize) % nodes.len();
        let addr = node_lane_addr(&nodes[owner_idx], shard_id as usize)?;
        let mut client = BenchClient::open(addr, timeout_ms, auth_token)
            .map_err(|e| format!("open warm client: {e}"))?;
        match client.call(&FsRequest::Stat {
            shard_id,
            inode: root_inode,
        }) {
            Ok(FsResponse::Stat(_)) => {}
            _ => return Err(format!("failed to warm shard {shard_id} on {addr}")),
        }
        targets.push((shard_id, root_inode, addr));
    }
    Ok(targets)
}

fn percentile_us(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((pct / 100.0) * ((sorted.len() - 1) as f64)).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn run() -> Result<(), String> {
    let cli = Cli::parse();
    if cli.clients == 0 {
        return Err("--clients must be >= 1".to_string());
    }
    if cli.ops == 0 {
        return Err("--ops must be >= 1".to_string());
    }
    if cli.lanes == 0 {
        return Err("--lanes must be >= 1".to_string());
    }
    if cli.shards == 0 {
        return Err("--shards must be >= 1".to_string());
    }
    if cli.lfs_nodes == 0 {
        return Err("--lfs-nodes must be >= 1".to_string());
    }

    let embedded_guard = if cli.embedded {
        Some(start_embedded(
            cli.lanes,
            cli.lfs_nodes,
            cli.pool_id,
            cli.snode_backend,
            cli.snode_flush,
            cli.snode_shards,
            cli.snode_dir.as_deref(),
        )?)
    } else {
        None
    };

    let anchor = if let Some(emb) = &embedded_guard {
        emb.anchor.clone()
    } else if let Some(path) = &cli.cnode_anchor {
        load_anchor(path)?
    } else {
        return Err("either --embedded or --cnode-anchor is required".to_string());
    };

    if !cli.embedded && cli.init_root {
        let mut cnode_client =
            CnodeClient::from_anchor(&anchor).map_err(|e| format!("cnode client: {e}"))?;
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut cached_map = None;
        loop {
            if cnode_client.sync_map(&mut cached_map).is_ok() {
                if let Some(map) = cached_map.as_ref() {
                    if map.nodes.len() >= 3 {
                        if !map.pools.contains_key(&cli.pool_id) {
                            let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
                                "device_class": null,
                                "failure_domain_level": "rack",
                                "flush_policy": "Fsync",
                                "default_protection": { "Replicate": { "n": 3, "w": 2 } },
                                "allowed_protections": [{ "Replicate": { "n": 3, "w": 2 } }],
                                "max_bytes": null,
                                "domain_constraints": []
                            }))
                            .map_err(|e| format!("build PoolPolicy: {e}"))?;
                            cnode_client
                                .create_pool(cli.pool_id, "bench-pool".to_string(), policy, 64)
                                .map_err(|e| format!("create_pool {}: {e}", cli.pool_id))?;
                        }
                        break;
                    }
                }
            }
            if Instant::now() >= deadline {
                return Err("timed out waiting for 3 snodes to register".to_string());
            }
            thread::sleep(Duration::from_millis(100));
        }
        let coord =
            CnodeCoordClient::from_anchor(&anchor).map_err(|e| format!("CnodeCoordClient: {e}"))?;
        let shards = lfsnode::shard_table::load_shard_table(&coord);
        if !shards.contains_key(&0) {
            init_fs_root(&coord, cli.pool_id, ROOT_INODE)
                .map_err(|e| format!("init_fs_root: {e}"))?;
        }
    }

    let nodes = discover_lfsnodes(&anchor)?;
    if nodes.is_empty() {
        return Err("no lfsnode instances registered in cnode KV".to_string());
    }

    let auth_token: Option<Vec<u8>> = anchor
        .auth_token
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|s| s.as_bytes().to_vec());
    let prepared = prepare_shards(
        &nodes,
        cli.shards,
        cli.shard_id,
        cli.timeout_ms,
        auth_token.as_deref(),
    )?;
    let seed_count = match cli.workload {
        Workload::Create => 0,
        Workload::Skew => 1,
        Workload::Stat | Workload::Mixed => (cli.clients / cli.shards).clamp(8, 64),
    };
    let mut shard_targets = Vec::with_capacity(prepared.len());
    for (shard_id, root_inode, addr) in prepared {
        let seeds = if seed_count > 0 {
            Arc::new(seed_inodes(
                addr,
                shard_id,
                root_inode,
                seed_count,
                cli.timeout_ms,
                auth_token.as_deref(),
            )?)
        } else {
            Arc::new(Vec::new())
        };
        shard_targets.push(ShardTarget {
            shard_id,
            root_inode,
            addr,
            seed_inodes: seeds,
        });
    }

    let base_ops = cli.ops / cli.clients;
    let rem = cli.ops % cli.clients;
    let barrier = Arc::new(Barrier::new(cli.clients + 1));
    let workload = cli.workload;
    let timeout_ms = cli.timeout_ms;
    let run_tag = now_ms();

    let mut handles = Vec::with_capacity(cli.clients);
    for cid in 0..cli.clients {
        let client_ops = base_ops + usize::from(cid < rem);
        let st = &shard_targets[cid % shard_targets.len()];
        let target = st.addr;
        let shard_id = st.shard_id;
        let parent_inode = st.root_inode;
        let barrier = Arc::clone(&barrier);
        let seed_inodes = Arc::clone(&st.seed_inodes);
        let client_auth = auth_token.clone();

        handles.push(thread::spawn(move || -> Result<ClientStats, String> {
            let mut client = BenchClient::open(target, timeout_ms, client_auth.as_deref())
                .map_err(|e| format!("open client: {e}"))?;
            let mut stats = ClientStats {
                latencies_us: Vec::with_capacity(client_ops),
                ..Default::default()
            };

            let _ = client.call(&FsRequest::Stat {
                shard_id,
                inode: seed_inodes.first().copied().unwrap_or(ROOT_INODE),
            });
            barrier.wait();
            for i in 0..client_ops {
                let req = match workload {
                    Workload::Stat => {
                        let ino = seed_inodes[(cid + i) % seed_inodes.len()];
                        FsRequest::Stat {
                            shard_id,
                            inode: ino,
                        }
                    }
                    Workload::Create => {
                        let now = now_ms();
                        FsRequest::Create {
                            shard_id,
                            parent: parent_inode,
                            name: format!("b_{run_tag}_{cid}_{i}"),
                            meta: default_file_meta(now),
                            now_ms: now,
                            request_id: 0,
                            client_id: 0,
                        }
                    }
                    Workload::Mixed => {
                        if (i % 10) < 7 {
                            let ino = seed_inodes[(cid + i) % seed_inodes.len()];
                            FsRequest::Stat {
                                shard_id,
                                inode: ino,
                            }
                        } else {
                            let now = now_ms();
                            FsRequest::Create {
                                shard_id,
                                parent: parent_inode,
                                name: format!("m_{run_tag}_{cid}_{i}"),
                                meta: default_file_meta(now),
                                now_ms: now,
                                request_id: 0,
                                client_id: 0,
                            }
                        }
                    }
                    Workload::Skew => {
                        if (i % 10) < 8 {
                            FsRequest::Stat {
                                shard_id,
                                inode: seed_inodes[0],
                            }
                        } else {
                            let now = now_ms();
                            FsRequest::Create {
                                shard_id,
                                parent: parent_inode,
                                name: format!("s_{run_tag}_{cid}_{i}"),
                                meta: default_file_meta(now),
                                now_ms: now,
                                request_id: 0,
                                client_id: 0,
                            }
                        }
                    }
                };

                let t0 = Instant::now();
                match client.call(&req) {
                    Ok(_) => {
                        stats.ok += 1;
                        stats.latencies_us.push(t0.elapsed().as_micros() as u64);
                    }
                    Err(RpcError::NotOwner) => stats.not_owner += 1,
                    Err(RpcError::Timeout) => stats.timeouts += 1,
                    Err(RpcError::Failed(_)) => stats.failed += 1,
                }
            }
            Ok(stats)
        }));
    }

    barrier.wait();
    let start = Instant::now();
    let mut all_lat = Vec::with_capacity(cli.ops);
    let mut total_ok = 0u64;
    let mut total_failed = 0u64;
    let mut total_not_owner = 0u64;
    let mut total_timeouts = 0u64;

    for h in handles {
        let s = h.join().map_err(|_| "client thread panicked".to_string())??;
        total_ok += s.ok;
        total_failed += s.failed;
        total_not_owner += s.not_owner;
        total_timeouts += s.timeouts;
        all_lat.extend_from_slice(&s.latencies_us);
    }
    let elapsed = start.elapsed();
    let elapsed_s = elapsed.as_secs_f64().max(1e-9);
    let ops_per_s = (total_ok as f64) / elapsed_s;

    all_lat.sort_unstable();
    let p50 = percentile_us(&all_lat, 50.0);
    let p99 = percentile_us(&all_lat, 99.0);
    let p999 = percentile_us(&all_lat, 99.9);

    println!(
        "workload={} clients={} lfs_nodes={} lanes={} shards={} ops={} ok={} elapsed_ms={:.2} ops_per_s={:.1} p50_us={} p99_us={} p999_us={} failed={} not_owner={} timeouts={}",
        cli.workload,
        cli.clients,
        nodes.len(),
        cli.lanes,
        cli.shards,
        cli.ops,
        total_ok,
        elapsed.as_secs_f64() * 1000.0,
        ops_per_s,
        p50,
        p99,
        p999,
        total_failed,
        total_not_owner,
        total_timeouts,
    );

    drop(embedded_guard);
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("lfsnode-bench error: {e}");
        std::process::exit(1);
    }
}
