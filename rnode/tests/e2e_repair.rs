//! End-to-end repair test:
//! 1 `CnodeServer` + 3 RAM-backed `snode` processes + `RepairWorker`.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode_server::node::{CnodeConfig, CnodeServer};
use cnode::placement::chunk_pg;
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_snode_client::SnodeClient;
use rnode::{
    enqueue_or_escalate_job, CnodeRepairCoord, RepairCoord, RepairStatus, RepairTarget,
    RepairWorker, SnodeRepairStore,
};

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
    if name == "morze-ctl" {
        if let Ok(p) = std::env::var("MORZE_CTL_BIN") {
            if !p.is_empty() {
                return PathBuf::from(p);
            }
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap();
    repo_root.join("target").join("release").join(name)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[test]
fn e2e_repair_restores_deleted_chunk_on_snode() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!("morze_rnode_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xAA11_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let mut cnode_handle = CnodeServer::spawn(CnodeConfig::new(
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

    // 2. Spawn 3 RAM-backed snode processes across 3 racks.
    let mut snodes = ChildGuard(Vec::new());
    for i in 1..=3u64 {
        let port = free_udp_port();
        let child = Command::new(&snode_bin)
            .args([
                "--bind-ip",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--lanes",
                "1",
                "--mem",
                "--cnode-anchor",
                anchor_path.to_str().unwrap(),
                "--node-id",
                &i.to_string(),
                "--rack",
                &format!("rack-{i}"),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn snode");
        snodes.0.push(child);
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 3 snodes registered");
        std::thread::sleep(Duration::from_millis(100));
    }

    // 3. Create pool 1 (Replicate 3/2, rack domain).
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
        .create_pool(pool_id, "repair-pool".to_string(), policy, pg_count)
        .expect("create pool 1");

    // 4. Write a replicated chunk via SnodeClient::put_replicated.
    let mut snode_client = SnodeClient::from_anchor(&anchor).expect("snode client");
    snode_client.refresh_map().expect("refresh map");

    let chunk_id: u128 = 0x1234_5678_9ABC_DEF0;
    let payload = b"healthy replicated chunk payload for rnode e2e repair!";
    let acked = snode_client
        .put_replicated(pool_id, chunk_id, payload, &rep32)
        .expect("put_replicated");
    assert!(acked >= 2);

    // Pick a device that has the chunk (healthy copy) and capture its exact raw bytes,
    // then delete the chunk from that device so we know for certain it's missing there.
    let map = cnode_client.get_map(0).expect("get map");
    let mut target_dev = None;
    let mut healthy_raw = None;
    for node in map.nodes.values() {
        for dev in node.devices.values() {
            let addr: SocketAddr = format!("{}:{}", node.addr, dev.udp_port).parse().unwrap();
            if let Ok(raw) = snode_client.get_from_device(addr, pool_id, chunk_id) {
                target_dev = Some((dev.device_id, addr));
                healthy_raw = Some(raw);
                break;
            }
        }
        if target_dev.is_some() {
            break;
        }
    }
    let (bad_device_id, bad_addr) = target_dev.expect("at least one replica written");
    let expected_raw = healthy_raw.expect("healthy raw bytes");

    snode_client
        .delete_from_device(bad_addr, pool_id, chunk_id)
        .expect("delete_from_device");
    assert!(
        snode_client
            .get_from_device(bad_addr, pool_id, chunk_id)
            .is_err(),
        "chunk should be deleted on damaged device before repair"
    );

    // 5. Enqueue a RepairTarget::Chunk job in cnode KV and run RepairWorker::tick.
    let mut coord = CnodeRepairCoord::from_anchor(&anchor).expect("repair coord");
    let mut store = SnodeRepairStore::from_anchor(&anchor, pool_id).expect("repair store");
    store.update_from_map(coord.get_map());

    let pg_id = chunk_pg(chunk_id, pg_count);
    let target = RepairTarget::Chunk {
        pool_id,
        chunk_id,
        pg_id,
        bad_devices: vec![bad_device_id],
        protection: rep32,
    };
    enqueue_or_escalate_job(
        &mut coord,
        format!("chunk-{pool_id}-{chunk_id}"),
        target,
        2,
        3333,
        false,
        now_ms(),
    )
    .expect("enqueue repair job");

    let mut worker = RepairWorker::new(99);
    let completed = worker
        .tick(now_ms(), 30_000, &mut coord, &mut store)
        .expect("worker tick")
        .expect("job should be claimed and completed");

    assert_eq!(completed.status, RepairStatus::Completed);
    assert_eq!(completed.repaired_chunks, 1);

    // 6. Verify the damaged snode now has the exact healthy chunk restored.
    let restored = snode_client
        .get_from_device(bad_addr, pool_id, chunk_id)
        .expect("chunk should be restored on damaged device");
    assert_eq!(restored, expected_raw);

    drop(snodes);
    cnode_handle.stop();
    let _ = cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

fn spawn_snode(
    snode_bin: &PathBuf,
    anchor_path: &PathBuf,
    node_id: u64,
    port: u16,
    rack: &str,
) -> Child {
    Command::new(snode_bin)
        .args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--lanes",
            "1",
            "--mem",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--node-id",
            &node_id.to_string(),
            "--rack",
            rack,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn snode")
}

#[test]
fn e2e_rnode_repairs_ec_5_2_after_two_snode_failures() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir =
        std::env::temp_dir().join(format!("morze_rnode_ec52_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xEC52_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let mut cnode_handle = CnodeServer::spawn(CnodeConfig::new(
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

    // 2. Spawn 7 RAM-backed snode processes across 7 racks.
    let mut ports = Vec::with_capacity(7);
    let mut snodes: Vec<Option<Child>> = Vec::with_capacity(7);
    for i in 1..=7u64 {
        let port = free_udp_port();
        ports.push(port);
        snodes.push(Some(spawn_snode(
            &snode_bin,
            &anchor_path,
            i,
            port,
            &format!("rack-{i}"),
        )));
    }

    // Ensure children are always killed on panic.
    struct OptChildGuard(Vec<Option<Child>>);
    impl Drop for OptChildGuard {
        fn drop(&mut self) {
            for child in self.0.iter_mut().flatten() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
    let mut snodes = OptChildGuard(snodes);

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 7 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 7 snodes registered");
        std::thread::sleep(Duration::from_millis(100));
    }

    // 3. Create pool 1 with EC(5,2), stripe_unit = 4096, rack domain.
    let pool_id = 1u32;
    let pg_count = 64u64;
    let ec52 = ProtectionSpec::Ec {
        k: 5,
        m: 2,
        stripe_unit: 4096,
    };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: ec52,
        allowed_protections: vec![ec52],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(pool_id, "ec52-repair-pool".to_string(), policy, pg_count)
        .expect("create pool 1");

    // 4. Write a chunk via SnodeClient::put_ec.
    let mut snode_client = SnodeClient::from_anchor(&anchor)
        .expect("snode client")
        .with_timeout_ms(1_500);
    snode_client.refresh_map().expect("refresh map");

    let chunk_id: u128 = 0xEC52_1234_5678_9ABC;
    let payload: Vec<u8> = (0..12_345usize).map(|i| ((i * 37 + 13) & 0xFF) as u8).collect();
    let acked = snode_client
        .put_ec(pool_id, chunk_id, &payload, 5, 2, 4096)
        .expect("put_ec");
    assert_eq!(acked, 7, "all 7 EC(5,2) shards should be written");

    // Record (node_id, device_id, addr, raw_shard_bytes) for all 7 nodes.
    let map = cnode_client.get_map(0).expect("get map");
    let mut placements: Vec<(u64, u64, SocketAddr, Vec<u8>)> = Vec::new();
    for (&node_id, node) in &map.nodes {
        for dev in node.devices.values() {
            let addr: SocketAddr = format!("{}:{}", node.addr, dev.udp_port).parse().unwrap();
            let raw = snode_client
                .get_from_device(addr, pool_id, chunk_id)
                .expect("every snode should hold one EC(5,2) shard");
            placements.push((node_id, dev.device_id, addr, raw));
        }
    }
    placements.sort_by_key(|p| p.0);
    assert_eq!(placements.len(), 7);

    // 5. Wipe/restart 2 snodes on the same ports (fresh empty --mem processes).
    let restarted = [0usize, 1usize];
    for &idx in &restarted {
        let node_id = placements[idx].0;
        let node_slot = (node_id - 1) as usize;
        if let Some(mut child) = snodes.0[node_slot].take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
    // Wait briefly for the kernel to release io_uring-backed UDP sockets after SIGKILL.
    for &idx in &restarted {
        let node_id = placements[idx].0;
        let node_slot = (node_id - 1) as usize;
        let port = ports[node_slot];
        let bind_deadline = Instant::now() + Duration::from_secs(5);
        while UdpSocket::bind(("127.0.0.1", port)).is_err() {
            assert!(
                Instant::now() < bind_deadline,
                "port {port} for node {node_id} was not released after SIGKILL"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        snodes.0[node_slot] = Some(spawn_snode(
            &snode_bin,
            &anchor_path,
            node_id,
            port,
            &format!("rack-{node_id}"),
        ));
    }

    // Wait for restarted snodes to come up and confirm their shards are gone.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last_err = String::new();
    loop {
        let mut ready = 0;
        for &idx in &restarted {
            let addr = placements[idx].2;
            match snode_client.list_device_chunks(addr, pool_id, 0, 100) {
                Ok(chunks) if chunks.is_empty() => ready += 1,
                Ok(chunks) => {
                    last_err = format!("node {} ({addr}) has {} chunks", placements[idx].0, chunks.len());
                    break;
                }
                Err(e) => {
                    last_err = format!("node {} ({addr}) error: {e}", placements[idx].0);
                    break;
                }
            }
        }
        if ready == restarted.len() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "restarted snodes did not come back up: {last_err}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    for &idx in &restarted {
        let addr = placements[idx].2;
        assert!(
            snode_client.get_from_device(addr, pool_id, chunk_id).is_err(),
            "restarted snode {} should be empty before repair",
            placements[idx].0
        );
    }

    // 6. Enqueue the repair job and run RepairWorker::new(1).with_pool(1).with_ec(true).
    let mut coord = CnodeRepairCoord::from_anchor(&anchor).expect("repair coord");
    let mut store = SnodeRepairStore::from_anchor(&anchor, pool_id).expect("repair store");
    store.update_from_map(coord.get_map());

    let pg_id = chunk_pg(chunk_id, pg_count);
    let bad_devices: Vec<u64> = restarted.iter().map(|&idx| placements[idx].1).collect();
    let target = RepairTarget::Chunk {
        pool_id,
        chunk_id,
        pg_id,
        bad_devices,
        protection: ec52,
    };
    enqueue_or_escalate_job(
        &mut coord,
        format!("ec-chunk-{pool_id}-{chunk_id}"),
        target,
        5,
        2857,
        false,
        now_ms(),
    )
    .expect("enqueue ec repair job");

    let mut worker = RepairWorker::new(1).with_pool(1).with_ec(true);
    let completed = worker
        .tick(now_ms(), 30_000, &mut coord, &mut store)
        .expect("ec worker tick")
        .expect("ec job should be claimed and completed");

    assert_eq!(completed.status, RepairStatus::Completed);
    assert_eq!(completed.repaired_chunks, 2);

    // 7. Verify reconstructed shards landed back on the 2 restarted snodes.
    for &idx in &restarted {
        let (_node_id, _dev_id, addr, ref expected_raw) = placements[idx];
        let restored = snode_client
            .get_from_device(addr, pool_id, chunk_id)
            .expect("reconstructed shard should be restored on restarted snode");
        assert_eq!(&restored, expected_raw);
    }

    // 8. Kill 2 *different* snodes and verify SnodeClient::get_ec reconstructs exact payload.
    let killed = [2usize, 3usize];
    for &idx in &killed {
        let node_slot = (placements[idx].0 - 1) as usize;
        if let Some(mut child) = snodes.0[node_slot].take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    let reconstructed = snode_client
        .get_ec(pool_id, chunk_id, 5, 2, 4096)
        .expect("get_ec should reconstruct payload with 2 different snodes dead");
    assert_eq!(reconstructed, payload);

    drop(snodes);
    cnode_handle.stop();
    let _ = cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
