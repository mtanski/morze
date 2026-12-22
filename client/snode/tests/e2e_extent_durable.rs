//! End-to-end 3-cnode + 3-snode (--device) durable persistence test.
//!
//! Formats 3 temporary MZEX extent-store images, spawns 3 CnodeServers and 3
//! real `snode --device` processes, verifies real MZEX `DriveCaps`
//! (`alloc_unit_bytes`, `shard_count`, `capacity_bytes`) in `ClusterMap`,
//! writes/reads replicated chunks in pool 1, restarts ALL 3 `snode` processes
//! on the same MZEX images, and verifies every chunk survives restart durably.

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use morze_cnode_client::CnodeClient;
use morze_snode_client::{SnodeClient, SnodeClientError, CODE_SEALED};
use tempfile::TempDir;

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for mut child in self.0.drain(..) {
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
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let (primary, fallback) = if cfg!(debug_assertions) {
        (
            repo_root.join("target").join("debug").join(name),
            repo_root.join("target").join("release").join(name),
        )
    } else {
        (
            repo_root.join("target").join("release").join(name),
            repo_root.join("target").join("debug").join(name),
        )
    };
    if primary.exists() {
        return primary;
    }
    fallback
}

fn spawn_extent_snode(
    snode_bin: &Path,
    img_path: &Path,
    port: u16,
    anchor_path: &Path,
    node_id: u64,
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
            "--device-flush",
            "durable",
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

#[test]
fn e2e_3x3_extent_device_durable_across_full_snode_restart() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = TempDir::new().expect("create tempdir");

    // 1. Format 3 MZEX extent-store images (64 KiB units x 64 = 4 MiB data, M = 4 shards).
    let alloc_unit_bytes = 64 * 1024u64;
    let unit_count = 64u32;
    let shard_count = 4u16;
    let mut img_paths = Vec::new();
    for i in 1..=3u64 {
        let p = tmp_dir.path().join(format!("snode-{i}.mzex"));
        format_extent_store(
            &p,
            &ExtentFormatConfig {
                device_class: DeviceClass::Nvme,
                shard_count: Some(shard_count),
                alloc_unit_bytes,
                unit_count,
                shard_meta_len: 512 * 1024,
            },
        )
        .expect("format MZEX image");
        img_paths.push(p);
    }

    // 2. Spawn 3 real CnodeServers.
    let cnode_ports = [free_udp_port(), free_udp_port(), free_udp_port()];
    let anchor = Anchor {
        cluster_uuid: 0x1122_3344_5566_7788,
        peers: vec![
            AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{}", cnode_ports[0]),
                raft_secret: None,
            },
            AnchorPeer {
                id: 2,
                addr: format!("127.0.0.1:{}", cnode_ports[1]),
                raft_secret: None,
            },
            AnchorPeer {
                id: 3,
                addr: format!("127.0.0.1:{}", cnode_ports[2]),
                raft_secret: None,
            },
        ],
        auth_token: None,
        raft_token: None,
    };
    let anchor_path = tmp_dir.path().join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let mut cnodes: Vec<CnodeHandle> = Vec::new();
    for peer in &anchor.peers {
        let bind_addr: SocketAddr = peer.addr.parse().unwrap();
        let db_path = tmp_dir.path().join(format!("cnode-{}.redb", peer.id));
        let h = CnodeServer::spawn(CnodeConfig::new(peer.id, anchor.clone(), db_path, bind_addr))
            .expect("spawn CnodeServer");
        cnodes.push(h);
    }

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

    // 3. Spawn 3 real `snode --device` processes.
    let snode_ports = [free_udp_port(), free_udp_port(), free_udp_port()];
    let mut snodes = ChildGuard(Vec::new());
    for i in 0..3usize {
        snodes.0.push(spawn_extent_snode(
            &snode_bin,
            &img_paths[i],
            snode_ports[i],
            &anchor_path,
            (i + 1) as u64,
        ));
    }

    // Wait for all 3 snodes to register with their real MZEX DriveCaps.
    let deadline = Instant::now() + Duration::from_secs(15);
    let map = loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break map;
            }
        }
        assert!(Instant::now() < deadline, "not all 3 extent snodes registered");
        std::thread::sleep(Duration::from_millis(100));
    };

    for node in map.nodes.values() {
        let dev = node.devices.values().next().expect("device registered");
        assert_eq!(dev.caps.device_class, DeviceClass::Nvme);
        assert_eq!(dev.caps.alloc_unit_bytes, alloc_unit_bytes);
        assert_eq!(dev.shard_count, shard_count);
        assert_eq!(dev.capacity_bytes, unit_count as u64 * alloc_unit_bytes);
    }

    // 4. Create pool 1 (Replicate 3/2) and write durable chunks.
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: Some(DeviceClass::Nvme),
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "nvme-durable".to_string(), policy, 64)
        .expect("create pool 1");

    let mut snode_client = SnodeClient::from_anchor(&anchor).expect("snode client");
    snode_client.refresh_map().expect("refresh map");

    let payload_a = vec![0xABu8; 8192];
    let payload_b = vec![0xCDu8; 16384];
    assert!(
        snode_client
            .put_replicated(1, 1001, &payload_a, &rep32)
            .expect("put chunk 1001")
            >= 2
    );
    assert!(
        snode_client
            .put_replicated(1, 2002, &payload_b, &rep32)
            .expect("put chunk 2002")
            >= 2
    );

    assert_eq!(
        snode_client.get_replicated(1, 1001, &rep32).expect("get 1001"),
        payload_a
    );

    // Multi-block append + seal on durable ExtentFs.
    let append_chunk_id = 3003u128;
    let ab1 = vec![0x31u8; 4096];
    let ab2 = vec![0x32u8; 4096];
    let ab3 = vec![0x33u8; 2048];
    let l1 = snode_client
        .append_replicated(1, append_chunk_id, 0, &ab1, &rep32)
        .expect("append chunk 3003 block 1");
    assert_eq!(l1, ab1.len() as u64);
    let l2 = snode_client
        .append_replicated(1, append_chunk_id, l1, &ab2, &rep32)
        .expect("append chunk 3003 block 2");
    assert_eq!(l2, (ab1.len() + ab2.len()) as u64);
    let l3 = snode_client
        .append_replicated(1, append_chunk_id, l2, &ab3, &rep32)
        .expect("append chunk 3003 block 3");
    let append_total = (ab1.len() + ab2.len() + ab3.len()) as u64;
    assert_eq!(l3, append_total);

    let mut append_expected = Vec::with_capacity(append_total as usize);
    append_expected.extend_from_slice(&ab1);
    append_expected.extend_from_slice(&ab2);
    append_expected.extend_from_slice(&ab3);

    let sealed_len = snode_client
        .seal_replicated(1, append_chunk_id, &rep32)
        .expect("seal chunk 3003");
    assert_eq!(sealed_len, append_total);

    // 5. Kill ALL 3 snodes and restart them on the exact same MZEX images.
    drop(snodes);
    std::thread::sleep(Duration::from_millis(200));

    let mut snodes_restarted = ChildGuard(Vec::new());
    for i in 0..3usize {
        snodes_restarted.0.push(spawn_extent_snode(
            &snode_bin,
            &img_paths[i],
            snode_ports[i],
            &anchor_path,
            (i + 1) as u64,
        ));
    }
    std::thread::sleep(Duration::from_millis(600));

    let mut snode_client2 = SnodeClient::from_anchor(&anchor).expect("snode client after restart");
    assert_eq!(
        snode_client2
            .get_replicated(1, 1001, &rep32)
            .expect("get 1001 after restart"),
        payload_a
    );
    assert_eq!(
        snode_client2
            .get_replicated(1, 2002, &rep32)
            .expect("get 2002 after restart"),
        payload_b
    );
    assert_eq!(
        snode_client2
            .get_replicated(1, append_chunk_id, &rep32)
            .expect("get 3003 after restart"),
        append_expected
    );
    match snode_client2.append_replicated(1, append_chunk_id, append_total, b"after-restart", &rep32)
    {
        Err(SnodeClientError::Rpc { code, .. }) => {
            assert_eq!(code, CODE_SEALED);
        }
        other => panic!("expected CODE_SEALED after restart, got {other:?}"),
    }

    drop(snodes_restarted);
    for mut h in cnodes {
        h.stop();
        h.join();
    }
}
