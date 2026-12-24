//! End-to-end repair tests against real `ExtentFs` (`snode --device`) processes.

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::placement::chunk_pg;
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use morze_cnode_client::CnodeClient;
use morze_snode_client::SnodeClient;
use rnode::{
    enqueue_or_escalate_job, CnodeRepairCoord, RepairCoord, RepairStatus, RepairTarget,
    RepairWorker, SnodeRepairStore,
};

struct OptChildGuard(Vec<Option<Child>>);

impl Drop for OptChildGuard {
    fn drop(&mut self) {
        for child in self.0.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().unwrap().port()
}

fn bin_path(name: &str) -> PathBuf {
    let key = format!("MORZE_{}_BIN", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&key) {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap();
    let release = repo_root.join("target").join("release").join(name);
    if release.exists() {
        return release;
    }
    repo_root.join("target").join("debug").join(name)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn format_image(path: &Path) {
    format_extent_store(
        path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(4),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 64,
            shard_meta_len: 512 * 1024,
        },
    )
    .expect("format MZEX image");
}

fn spawn_extent_snode(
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

struct TestCluster {
    tmp_dir: PathBuf,
    anchor: Anchor,
    anchor_path: PathBuf,
    cnode_handle: Option<cnode_server::node::CnodeHandle>,
    snodes: OptChildGuard,
    ports: Vec<u16>,
    imgs: Vec<PathBuf>,
    snode_bin: PathBuf,
}

impl TestCluster {
    fn start(name: &str, uuid: u128, node_count: usize) -> Self {
        let snode_bin = bin_path("snode");
        assert!(
            snode_bin.exists(),
            "build snode binary first: {}",
            snode_bin.display()
        );
        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_rnode_{name}_{}_{}",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        let cnode_port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid: uuid,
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

        let mut ports = Vec::with_capacity(node_count);
        let mut imgs = Vec::with_capacity(node_count);
        let mut children = Vec::with_capacity(node_count);
        for i in 1..=node_count {
            let port = free_udp_port();
            let img = tmp_dir.join(format!("snode-{i}.mzex"));
            format_image(&img);
            let child = spawn_extent_snode(&snode_bin, &img, &anchor_path, i as u64, port);
            ports.push(port);
            imgs.push(img);
            children.push(Some(child));
        }

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == node_count {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "not all {node_count} ExtentFs snodes registered"
            );
            std::thread::sleep(Duration::from_millis(100));
        }

        Self {
            tmp_dir,
            anchor,
            anchor_path,
            cnode_handle: Some(cnode_handle),
            snodes: OptChildGuard(children),
            ports,
            imgs,
            snode_bin,
        }
    }

    fn wipe_and_restart_snode(&mut self, node_id: u64, pool_id: u32, snode_client: &mut SnodeClient) {
        let slot = (node_id - 1) as usize;
        if let Some(mut child) = self.snodes.0[slot].take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let port = self.ports[slot];
        let bind_deadline = Instant::now() + Duration::from_secs(5);
        while UdpSocket::bind(("127.0.0.1", port)).is_err() {
            assert!(
                Instant::now() < bind_deadline,
                "port {port} for node {node_id} was not released"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        format_image(&self.imgs[slot]);
        self.snodes.0[slot] = Some(spawn_extent_snode(
            &self.snode_bin,
            &self.imgs[slot],
            &self.anchor_path,
            node_id,
            port,
        ));
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(chunks) = snode_client.list_pool_chunks(addr, pool_id, 0, 100) {
                if chunks.is_empty() {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "wiped ExtentFs snode {node_id} did not come back ready"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for child in self.snodes.0.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.snodes.0.clear();
        if let Some(mut h) = self.cnode_handle.take() {
            h.stop();
            let _ = h.join();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

#[test]
fn e2e_extent_versioned_replicate_repair() {
    let cluster = TestCluster::start("rep", 0xAA11_0001_0002_0003, 3);
    let mut cnode_client = CnodeClient::from_anchor(&cluster.anchor).expect("cnode client");
    let pool_id = 1u32;
    let pg_count = 64u64;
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
        .create_pool(pool_id, "rep-pool".to_string(), policy, pg_count)
        .expect("create pool");

    let mut snode_client = SnodeClient::from_anchor(&cluster.anchor)
        .expect("snode client")
        .with_timeout_ms(2_000);
    snode_client.refresh_map().expect("refresh map");

    let chunk_id: u128 = 0x1234_5678_9ABC_DEF0;
    let payload = b"versioned replicated payload on real ExtentFs!";
    assert!(snode_client.put_replicated(pool_id, chunk_id, payload, &rep32).unwrap() >= 2);

    let map = cnode_client.get_map(0).unwrap();
    let mut found = None;
    for node in map.nodes.values() {
        for dev in node.devices.values() {
            let addr: SocketAddr = format!("{}:{}", node.addr, dev.udp_port).parse().unwrap();
            if let Ok((ver, raw)) = snode_client.get_versioned_from_device(addr, pool_id, chunk_id) {
                found = Some((dev.device_id, addr, ver, raw));
                break;
            }
        }
        if found.is_some() {
            break;
        }
    }
    let (bad_dev, bad_addr, orig_ver, orig_raw) = found.expect("replica written");
    snode_client
        .delete_from_device(bad_addr, pool_id, chunk_id)
        .expect("delete replica");
    assert!(snode_client.get_versioned_from_device(bad_addr, pool_id, chunk_id).is_err());

    let mut coord = CnodeRepairCoord::from_anchor(&cluster.anchor).expect("repair coord");
    let mut store = SnodeRepairStore::from_anchor(&cluster.anchor, pool_id).expect("repair store");
    store.update_from_map(coord.get_map()).expect("update store map");

    let target = RepairTarget::Chunk {
        pool_id,
        chunk_id,
        pg_id: chunk_pg(chunk_id, pg_count),
        bad_devices: vec![bad_dev],
        protection: rep32,
    };
    enqueue_or_escalate_job(&mut coord, "chunk-rep".into(), target, 2, 3333, false, now_ms())
        .expect("enqueue");

    let mut worker = RepairWorker::new(99).with_pool(pool_id);
    let done = worker
        .tick(now_ms(), 30_000, &mut coord, &mut store)
        .expect("tick")
        .expect("job completed");
    assert_eq!(done.status, RepairStatus::Completed);
    assert_eq!(done.repaired_chunks, 1);

    let (restored_ver, restored_raw) = snode_client
        .get_versioned_from_device(bad_addr, pool_id, chunk_id)
        .expect("restored replica");
    assert_eq!(restored_ver, orig_ver);
    assert_eq!(restored_raw, orig_raw);
}

#[test]
fn e2e_extent_mixed_encoding_pool_repairs_rep_ec_and_ulrc() {
    let mut cluster = TestCluster::start("mixed", 0xEC52_0001_0002_0003, 6);
    let mut cnode_client = CnodeClient::from_anchor(&cluster.anchor).expect("cnode client");
    let pool_id = 1u32;
    let pg_count = 64u64;
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32, ec42, ulrc321],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(pool_id, "mixed-pool".to_string(), policy, pg_count)
        .expect("create mixed pool");

    let mut snode_client = SnodeClient::from_anchor(&cluster.anchor)
        .expect("snode client")
        .with_timeout_ms(2_000);
    snode_client.refresh_map().expect("refresh map");

    // Pick 3 chunk IDs in the same PG so OP_POOL_LIST_PG encoding filtering is exercised.
    let rep_cid: u128 = 0x1000;
    let target_pg = chunk_pg(rep_cid, pg_count);
    let ec_cid = (rep_cid + 1..).find(|&c| chunk_pg(c, pg_count) == target_pg).unwrap();
    let ulrc_cid = (ec_cid + 1..).find(|&c| chunk_pg(c, pg_count) == target_pg).unwrap();

    let rep_payload = b"mixed-pool replicate payload!".to_vec();
    let ec_payload: Vec<u8> = (0..11_111usize).map(|i| ((i * 37 + 13) & 0xFF) as u8).collect();
    let ulrc_payload: Vec<u8> = (0..9_999usize).map(|i| ((i * 29 + 5) & 0xFF) as u8).collect();

    assert!(snode_client.put_replicated(pool_id, rep_cid, &rep_payload, &rep32).unwrap() >= 2);
    assert_eq!(snode_client.put_ec(pool_id, ec_cid, &ec_payload, 4, 2, 4096).unwrap(), 6);
    assert_eq!(snode_client.put_ulrc(pool_id, ulrc_cid, &ulrc_payload, 3, 2, 1, 4096).unwrap(), 6);

    // Wipe and restart 1 ExtentFs snode holding a shard of all 3 chunks.
    let map = cnode_client.get_map(0).unwrap();
    let victim = map
        .nodes
        .values()
        .find_map(|n| {
            n.devices.values().find_map(|d| {
                let addr: SocketAddr = format!("{}:{}", n.addr, d.udp_port).parse().unwrap();
                if snode_client.get_from_device(addr, pool_id, rep_cid).is_ok() {
                    Some((n.node_id, d.device_id, addr))
                } else {
                    None
                }
            })
        })
        .expect("victim node holding rep chunk");

    cluster.wipe_and_restart_snode(victim.0, pool_id, &mut snode_client);
    assert!(snode_client.get_from_device(victim.2, pool_id, rep_cid).is_err());
    assert!(snode_client.get_from_device(victim.2, pool_id, ec_cid).is_err());
    assert!(snode_client.get_from_device(victim.2, pool_id, ulrc_cid).is_err());

    let mut coord = CnodeRepairCoord::from_anchor(&cluster.anchor).expect("repair coord");
    let mut store = SnodeRepairStore::from_anchor(&cluster.anchor, pool_id).expect("repair store");
    store.update_from_map(coord.get_map()).expect("update store map");

    enqueue_or_escalate_job(
        &mut coord,
        "pg-mixed-rep".into(),
        RepairTarget::Pg {
            pool_id,
            pg_id: target_pg,
            failed_devices: vec![victim.1],
            protection: rep32,
        },
        2,
        3333,
        false,
        now_ms(),
    )
    .unwrap();
    enqueue_or_escalate_job(
        &mut coord,
        "pg-mixed-ec".into(),
        RepairTarget::Pg {
            pool_id,
            pg_id: target_pg,
            failed_devices: vec![victim.1],
            protection: ec42,
        },
        5,
        1666,
        false,
        now_ms() + 1,
    )
    .unwrap();
    enqueue_or_escalate_job(
        &mut coord,
        "pg-mixed-ulrc".into(),
        RepairTarget::Pg {
            pool_id,
            pg_id: target_pg,
            failed_devices: vec![victim.1],
            protection: ulrc321,
        },
        5,
        1666,
        false,
        now_ms() + 2,
    )
    .unwrap();

    let mut worker = RepairWorker::new(1).with_pool(pool_id).with_ec(true);
    for _ in 0..3 {
        let done = worker
            .tick(now_ms(), 30_000, &mut coord, &mut store)
            .expect("worker tick")
            .expect("job completed");
        assert_eq!(done.status, RepairStatus::Completed);
        assert_eq!(done.repaired_chunks, 1);
    }

    // All three chunks must now exist back on the wiped/restarted ExtentFs snode.
    assert!(snode_client.get_from_device(victim.2, pool_id, rep_cid).is_ok());
    assert!(snode_client.get_from_device(victim.2, pool_id, ec_cid).is_ok());
    assert!(snode_client.get_from_device(victim.2, pool_id, ulrc_cid).is_ok());

    // Kill a different snode and verify exact end-to-end reads across all 3 encodings.
    let other_slot = ((victim.0 % 6) + 1) as usize - 1;
    if let Some(mut child) = cluster.snodes.0[other_slot].take() {
        let _ = child.kill();
        let _ = child.wait();
    }
    assert_eq!(snode_client.get_replicated(pool_id, rep_cid, &rep32).unwrap(), rep_payload);
    assert_eq!(snode_client.get_ec(pool_id, ec_cid, 4, 2, 4096).unwrap(), ec_payload);
    assert_eq!(
        snode_client.get_ulrc(pool_id, ulrc_cid, 3, 2, 1, 4096).unwrap(),
        ulrc_payload
    );
}

#[test]
fn e2e_rnode_binary_daemon_scanner_circuit_breaker_and_usage_exit() {
    let rnode_bin = bin_path("rnode");
    assert!(
        rnode_bin.exists(),
        "build rnode binary first: {}",
        rnode_bin.display()
    );

    // Invalid --max-out-fraction returns usage exit code 2.
    let bad_status = Command::new(&rnode_bin)
        .args(["--id=1", "--cnode-peers=127.0.0.1:9000", "--max-out-fraction=0"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("spawn rnode with invalid flag");
    assert_eq!(bad_status.code(), Some(2));

    let cluster = TestCluster::start("daemon", 0xDA30_0001_0002_0003, 3);
    let mut cnode_client = CnodeClient::from_anchor(&cluster.anchor).expect("cnode client");
    let pool_id = 1u32;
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
        .create_pool(pool_id, "daemon-pool".to_string(), policy, 16)
        .expect("create pool");

    // Mark 1 of 3 devices Out (33.3%).
    let map = cnode_client.get_map(0).unwrap();
    let out_node = map.nodes.values().next().unwrap();
    let out_node_id = out_node.node_id;
    let out_dev = out_node.devices.values().next().unwrap().device_id;
    cnode_client
        .set_device_state(out_node_id, out_dev, cnode::DeviceState::Out)
        .expect("mark device Out");

    // 1. Default --max-out-fraction=0.15 trips circuit breaker: 0 jobs enqueued.
    let status_cb = Command::new(&rnode_bin)
        .args([
            "--id=42",
            "--cnode-anchor",
            cluster.anchor_path.to_str().unwrap(),
            "--pool=1",
            "--max-out-fraction=0.15",
            "--once",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("spawn rnode once (circuit breaker)");
    assert!(status_cb.success());
    assert!(cnode_client.kv_list(rnode::JOB_KEY_PREFIX).unwrap().is_empty());

    // 2. Raising --max-out-fraction=0.5 lets daemon scanner enqueue & process degraded PGs.
    let status_ok = Command::new(&rnode_bin)
        .args([
            "--id=42",
            "--cnode-anchor",
            cluster.anchor_path.to_str().unwrap(),
            "--pool=1",
            "--max-out-fraction=0.5",
            "--once",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("spawn rnode once (enabled)");
    assert!(status_ok.success());
    assert!(!cnode_client.kv_list(rnode::JOB_KEY_PREFIX).unwrap().is_empty());
}
