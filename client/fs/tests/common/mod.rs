//! Shared real `ExtentFs` (`snode --device`) test cluster helpers for `morze-fs-client`.

#![allow(dead_code)]

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use lfsnode_server::server::{LfsConfig, LfsHandle, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;

static NEXT_CLUSTER_ID: AtomicU64 = AtomicU64::new(1);

pub struct OptChildGuard(pub Vec<Option<Child>>);

impl OptChildGuard {
    pub fn kill_index(&mut self, idx: usize) {
        if let Some(mut child) = self.0.get_mut(idx).and_then(Option::take) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for OptChildGuard {
    fn drop(&mut self) {
        for slot in &mut self.0 {
            if let Some(mut child) = slot.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

pub fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().unwrap().port()
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn bin_path(name: &str) -> PathBuf {
    let key = format!("MORZE_{}_BIN", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&key) {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let release = repo_root.join("target").join("release").join(name);
    if release.exists() {
        return release;
    }
    repo_root.join("target").join("debug").join(name)
}

pub fn format_image(path: &Path) {
    format_extent_store(
        path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(4),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 128,
            shard_meta_len: 512 * 1024,
        },
    )
    .expect("format MZEX extent image");
}

pub fn spawn_extent_snode(
    snode_bin: &Path,
    img_path: &Path,
    anchor_path: &Path,
    node_id: u64,
    port: u16,
) -> Child {
    Command::new(snode_bin)
        .args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--lanes",
            "1",
            "--device",
            img_path.to_str().unwrap(),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--node-id",
            &node_id.to_string(),
            "--rack",
            &format!("rack-{node_id}"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn snode --device")
}

pub struct TestCluster {
    pub tmp_dir: PathBuf,
    pub anchor: Anchor,
    pub cnode_handle: Option<CnodeHandle>,
    pub cnode_client: CnodeClient,
    pub snodes: OptChildGuard,
    pub lfs_nodes: Vec<Option<LfsHandle>>,
    pub fs: FsClient,
}

impl TestCluster {
    pub fn spawn(
        tag: &str,
        num_snodes: usize,
        num_lfs: usize,
        lease_ttl_ms: u64,
        allowed_protections: Vec<ProtectionSpec>,
    ) -> Self {
        let snode_bin = bin_path("snode");
        assert!(
            snode_bin.exists(),
            "build snode binary first: {}",
            snode_bin.display()
        );
        let seq = NEXT_CLUSTER_ID.fetch_add(1, Ordering::Relaxed);
        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_fs_{tag}_{}_{}_{}",
            std::process::id(),
            seq,
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let cnode_port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid: 0xF5E2_0000_0000_0000_u128 | (seq as u128),
            peers: vec![AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{cnode_port}"),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        };
        let anchor_path = tmp_dir.join("anchor.json");
        anchor.save(&anchor_path).expect("save anchor.json");

        let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
        let cnode_handle = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            cnode_addr,
        ))
        .expect("spawn CnodeServer");

        let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = cnode_client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "cnode failed to elect leader");
            std::thread::sleep(Duration::from_millis(50));
        }

        let mut snodes = OptChildGuard(Vec::with_capacity(num_snodes));
        for i in 1..=(num_snodes as u64) {
            let img_path = tmp_dir.join(format!("snode-{i}.mzex"));
            format_image(&img_path);
            let port = free_udp_port();
            let child = spawn_extent_snode(&snode_bin, &img_path, &anchor_path, i, port);
            snodes.0.push(Some(child));
        }

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == num_snodes {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "not all {num_snodes} extent snodes registered"
            );
            std::thread::sleep(Duration::from_millis(100));
        }

        let default_protection = allowed_protections[0];
        let policy = PoolPolicy {
            device_class: None,
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::Fsync,
            default_protection,
            allowed_protections,
            max_bytes: None,
            domain_constraints: Vec::new(),
            is_meta: false,
        };
        cnode_client
            .create_pool(1, "fs-pool".to_string(), policy, 64)
            .expect("create pool 1");

        let mut lfs_nodes = Vec::with_capacity(num_lfs);
        for id in 1..=(num_lfs as u64) {
            let addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
            let mut cfg = LfsConfig::new(id, anchor.clone(), addr);
            cfg.lease_ttl_ms = lease_ttl_ms;
            let handle = LfsServer::spawn(cfg).expect("spawn lfsnode");
            lfs_nodes.push(Some(handle));
        }

        let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(nodes) = fs.discover_nodes() {
                if nodes.len() == num_lfs {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "not all {num_lfs} lfsnodes registered"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        Self {
            tmp_dir,
            anchor,
            cnode_handle: Some(cnode_handle),
            cnode_client,
            snodes,
            lfs_nodes,
            fs,
        }
    }

    pub fn stop_lfs(&mut self, idx: usize) {
        if let Some(mut handle) = self.lfs_nodes.get_mut(idx).and_then(Option::take) {
            handle.join();
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for slot in &mut self.lfs_nodes {
            if let Some(mut handle) = slot.take() {
                handle.join();
            }
        }
        if let Some(mut cnode) = self.cnode_handle.take() {
            cnode.stop();
            let _ = cnode.join();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}
