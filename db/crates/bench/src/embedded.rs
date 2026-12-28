//! Real in-process `cnode` + `ExtentFs` `snode` + `lfsnode` + multi-lane
//! `DbnodeServer` cluster on tmpfs for honest `--embedded-lfs` benchmarks.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{
    format_extent_store, open_lanes, DeviceClass, ExtentFormatConfig, FlushPolicy,
    UnitManagerHandle,
};
use lfsnode_server::server::{LfsConfig, LfsHandle, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;
use morze_metrics::MetricsRegistry;
use morzedb_dbnode::{now_ms, DbnodeConfig, DbnodeServer};
use shinkansen::bearer::BatchIoUring;
use snode::cluster_caps::FENCE_UNINITIALIZED;
use snode::cnode_ctrl::{spawn_cnode_ctrl, CnodeCtrlConfig};
use snode::extent_fs::ExtentFs;
use snode::{spawn_lane, Lane, LaneConfig, SNODE_COUNTER_DEFS, SNODE_GAUGE_DEFS};

static NEXT_EMBED_SEQ: AtomicU64 = AtomicU64::new(1);

fn free_udp_port() -> Result<u16, String> {
    let sock =
        UdpSocket::bind("127.0.0.1:0").map_err(|e| format!("bind ephemeral UDP port: {e}"))?;
    sock.local_addr()
        .map(|a| a.port())
        .map_err(|e| format!("read ephemeral UDP port: {e}"))
}

fn format_image(path: &Path) -> Result<(), String> {
    format_extent_store(
        path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(4),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 256,
            shard_meta_len: 512 * 1024,
        },
    )
    .map(|_| ())
    .map_err(|e| format!("format extent store '{}': {e}", path.display()))
}

struct EmbeddedSnode {
    stop: Arc<AtomicBool>,
    ctrl: Option<JoinHandle<()>>,
    lanes: Vec<Lane>,
    _mgr: UnitManagerHandle,
}

impl EmbeddedSnode {
    fn spawn(
        node_id: u64,
        anchor: Anchor,
        img_path: &Path,
        rack: String,
    ) -> Result<Self, String> {
        format_image(img_path)?;
        let (mgr, mut stores) = open_lanes(img_path, 1)
            .map_err(|e| format!("open extent lanes '{}': {e}", img_path.display()))?;
        let Some(mut store) = stores.pop() else {
            return Err("open_lanes returned zero stores".to_string());
        };
        store.set_flush_policy(FlushPolicy::Fsync);
        store.set_verify_read_crc(true);

        let fs = Arc::new(ExtentFs::new(store, 4));
        fs.set_verify_read_crc(true);

        let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()?)
            .parse()
            .map_err(|e| format!("invalid snode bind addr: {e}"))?;
        let limits = shinkansen::config::Limits::default();
        let server_window_bytes = limits
            .peer_max_streams
            .saturating_mul(shinkansen::config::UNIT_BYTES)
            .min(limits.assembly_bytes_per_peer);
        let (rx_buffers, slot_bytes) =
            BatchIoUring::rx_sizing_for_path(65536, 256, server_window_bytes);
        let bearer = BatchIoUring::bind_with_sizing(bind, slot_bytes, rx_buffers.max(64), 256)
            .map_err(|e| format!("bind snode UDP bearer: {e}"))?;
        let bound = bearer.local_addr();

        let stop = Arc::new(AtomicBool::new(false));
        let shared_epoch = Arc::new(AtomicU64::new(FENCE_UNINITIALIZED));
        let registry = Arc::new(MetricsRegistry::new(
            "snode",
            SNODE_COUNTER_DEFS,
            SNODE_GAUGE_DEFS,
            &[],
            1,
        ));
        let lane = spawn_lane(
            bearer,
            fs,
            LaneConfig {
                local: bound,
                lane: 0,
                lane_count: 1,
                trace: None,
                limits,
                profile: false,
                stop: Arc::clone(&stop),
                initial_map_epoch: FENCE_UNINITIALIZED,
                shared_epoch: Some(Arc::clone(&shared_epoch)),
                metrics: None,
                logger: None,
                auth_token: anchor.auth_token.as_deref().map(|s| s.as_bytes().to_vec()),
                rdma_lane: None,
            },
        )
        .map_err(|e| format!("spawn snode lane: {e}"))?;

        let ctrl = spawn_cnode_ctrl(CnodeCtrlConfig {
            anchor,
            node_id,
            rack,
            bind_ip: "127.0.0.1".to_string(),
            udp_port: bound.port(),
            lanes: 1,
            real_caps: Some((DeviceClass::Nvme, 64 * 1024, 4, 64 * 1024 * 256)),
            shared_epoch,
            rdma_caps: None,
            registry,
            stop: Arc::clone(&stop),
        })
        .map_err(|e| format!("spawn snode cnode ctrl: {e}"))?;

        Ok(Self {
            stop,
            ctrl: Some(ctrl),
            lanes: vec![lane],
            _mgr: mgr,
        })
    }

    fn signal_stop(&self) {
        self.stop.store(true, Ordering::Release);
    }

    fn shutdown(&mut self) -> Result<(), String> {
        self.signal_stop();
        let mut first_err: Option<String> = None;
        if let Some(h) = self.ctrl.take() {
            if h.join().is_err() {
                first_err.get_or_insert_with(|| "embedded snode ctrl thread panicked".to_string());
            }
        }
        for lane in self.lanes.drain(..) {
            if lane.handle.join().is_err() {
                first_err.get_or_insert_with(|| "embedded snode lane thread panicked".to_string());
            }
        }
        match first_err {
            Some(msg) => Err(msg),
            None => Ok(()),
        }
    }
}

impl Drop for EmbeddedSnode {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

struct TmpDirGuard {
    path: PathBuf,
    armed: bool,
}

impl TmpDirGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TmpDirGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

/// Self-contained full-stack cluster (`cnode` + 3 `ExtentFs` `snode`s +
/// `lfsnode` + `DbnodeServer`) running on tmpfs.
pub struct EmbeddedLfsCluster {
    tmp_dir: PathBuf,
    anchor: Anchor,
    dbnode_addr: SocketAddr,
    cnode: Option<CnodeHandle>,
    snodes: Vec<EmbeddedSnode>,
    lfs: Option<LfsHandle>,
    dbnode: Option<DbnodeServer>,
}

impl EmbeddedLfsCluster {
    /// Spawn a full in-process stack backed by tmpfs (`/dev/shm` when available).
    pub fn spawn(
        tenant_id: &str,
        group_name: &str,
        auth_token: Option<&str>,
        lanes: usize,
    ) -> Result<Self, String> {
        let seq = NEXT_EMBED_SEQ.fetch_add(1, Ordering::Relaxed);
        let base_dir = if Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        let tmp_dir = base_dir.join(format!(
            "morzedb_bench_{}_{}_{}",
            std::process::id(),
            seq,
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir)
            .map_err(|e| format!("create tmp dir '{}': {e}", tmp_dir.display()))?;
        let mut tmp_guard = TmpDirGuard::new(tmp_dir.clone());

        let cnode_port = free_udp_port()?;
        let effective_tok = auth_token.unwrap_or("morzedb-bench-embedded-token");
        let anchor = Anchor {
            cluster_uuid: 0xBE4C_0000_0000_0000_u128 | (seq as u128),
            peers: vec![AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{cnode_port}"),
                raft_secret: None,
            }],
            auth_token: Some(effective_tok.to_string()),
            raft_token: None,
        };

        let cnode_addr: SocketAddr = anchor.peers[0]
            .addr
            .parse()
            .map_err(|e| format!("invalid cnode addr: {e}"))?;
        let cnode = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            cnode_addr,
        ))
        .map_err(|e| format!("spawn cnode: {e}"))?;

        let mut cnode_client =
            CnodeClient::from_anchor(&anchor).map_err(|e| format!("connect cnode: {e}"))?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = cnode_client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            if Instant::now() >= deadline {
                return Err("embedded cnode leader election timed out".to_string());
            }
            std::thread::sleep(Duration::from_millis(50));
        }

        let mut snodes = Vec::with_capacity(3);
        for i in 1..=3u64 {
            let img = tmp_dir.join(format!("snode-{i}.mzex"));
            snodes.push(EmbeddedSnode::spawn(
                i,
                anchor.clone(),
                &img,
                format!("rack-{i}"),
            )?);
        }

        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == 3 {
                    break;
                }
            }
            if Instant::now() >= deadline {
                return Err("embedded snodes failed to register".to_string());
            }
            std::thread::sleep(Duration::from_millis(100));
        }

        let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
        let policy = PoolPolicy {
            device_class: None,
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::Fsync,
            default_protection: rep32,
            allowed_protections: vec![rep32],
            max_bytes: None,
            domain_constraints: Vec::new(),
            is_meta: false,
        };
        cnode_client
            .create_pool(1, "bench-pool".to_string(), policy, 64)
            .map_err(|e| format!("create pool 1: {e}"))?;

        let lfs_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()?)
            .parse()
            .map_err(|e| format!("invalid lfs addr: {e}"))?;
        let mut lfs_cfg = LfsConfig::new(1, anchor.clone(), lfs_addr);
        lfs_cfg.lease_ttl_ms = 10_000;
        let lfs = LfsServer::spawn(lfs_cfg).map_err(|e| format!("spawn lfsnode: {e}"))?;

        let mut fs = FsClient::from_anchor(&anchor).map_err(|e| format!("create fs client: {e}"))?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(nodes) = fs.discover_nodes() {
                if !nodes.is_empty() {
                    break;
                }
            }
            if Instant::now() >= deadline {
                return Err("embedded lfsnode failed to register".to_string());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        fs.init_root(1).map_err(|e| format!("init LFS root: {e}"))?;

        let mut db_cfg = DbnodeConfig::for_test();
        db_cfg.node_id = 1;
        db_cfg.tenant_id = tenant_id.to_string();
        db_cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        db_cfg.lanes = lanes.max(1);
        db_cfg.lease_ttl_ms = 10_000;
        db_cfg.auth_token = Some(effective_tok.to_string());
        db_cfg.lsm.num_levels = 4;
        db_cfg.lsm.block_size = 4096;
        db_cfg.lsm.l0_compaction_trigger = 4;
        db_cfg.lsm.target_sst_bytes = 256 * 1024;
        db_cfg.lsm.max_cached_bytes = 16 * 1024 * 1024;
        db_cfg.lsm.max_meta_cache_bytes = 4 * 1024 * 1024;

        let dbnode = DbnodeServer::start_on_lfs(db_cfg, anchor.clone(), false)
            .map_err(|e| format!("start embedded dbnode: {e}"))?;
        let dbnode_addr = dbnode.bind_addr();

        let grp = dbnode
            .register_table_group(group_name, "range", "", now_ms())
            .map_err(|e| format!("register group '{group_name}': {e}"))?;
        dbnode
            .create_shard(
                1,
                grp.group_id,
                Vec::new(),
                Vec::new(),
                1,
                dbnode_addr.to_string(),
                0,
                1,
            )
            .map_err(|e| format!("create shard 1: {e}"))?;
        dbnode
            .save_shard0_durable()
            .map_err(|e| format!("persist shard0 snapshot: {e}"))?;

        tmp_guard.disarm();
        Ok(Self {
            tmp_dir,
            anchor,
            dbnode_addr,
            cnode: Some(cnode),
            snodes,
            lfs: Some(lfs),
            dbnode: Some(dbnode),
        })
    }

    pub fn dbnode_addr(&self) -> SocketAddr {
        self.dbnode_addr
    }

    pub fn anchor(&self) -> &Anchor {
        &self.anchor
    }

    pub fn auth_token(&self) -> Option<&str> {
        self.anchor.auth_token.as_deref()
    }

    pub fn shutdown(&mut self) {
        if let Some(mut db) = self.dbnode.take() {
            db.shutdown();
        }
        if let Some(mut lfs) = self.lfs.take() {
            lfs.join();
        }
        // Signal all snodes to stop first so they quiesce in parallel.
        for s in &self.snodes {
            s.signal_stop();
        }
        for s in &mut self.snodes {
            if let Err(err) = s.shutdown() {
                eprintln!("morzedb-bench warning: {err}");
            }
        }
        if let Some(mut cnode) = self.cnode.take() {
            cnode.stop();
            let _ = cnode.join();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

impl Drop for EmbeddedLfsCluster {
    fn drop(&mut self) {
        self.shutdown();
    }
}
