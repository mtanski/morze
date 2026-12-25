//! End-to-end 1-cnode + 7-snode RS(5,2) erasure coding test.
//!
//! Spawns 1 real `CnodeServer` and 7 real `snode` binaries (`--mem`),
//! creates a pool with `ProtectionSpec::Ec { k: 5, m: 2, stripe_unit: 4096 }`,
//! verifies `put_ec`, kills 2 `snode`s and verifies `get_ec` reconstructs the
//! exact payload, restarts the 2 wiped `snode`s, runs client-side `repair_ec`,
//! then kills 2 different `snode`s and verifies `get_ec` still succeeds.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode_server::node::{CnodeHandle, CnodeServer};
use cnode::placement::place_chunk;
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_snode_client::SnodeClient;

struct ChildGuard(Vec<(u64, u16, Child)>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for (_, _, mut child) in self.0.drain(..) {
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
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    repo_root.join("target").join("release").join(name)
}

fn spawn_snode(snode_bin: &PathBuf, anchor_path: &std::path::Path, node_id: u64, port: u16) -> Child {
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
            &format!("rack-{node_id}"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn snode")
}

#[test]
fn e2e_1x7_ec_5_2_put_failover_and_repair() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!("morze_e2e_ec_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Spawn 1 real CnodeServer on loopback.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xEC05_0200_CAFE_BABE,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let db_path = tmp_dir.join("cnode-1.redb");
    let mut cnode: CnodeHandle = CnodeServer::spawn(cnode_server::node::CnodeConfig::new(
        1,
        anchor.clone(),
        db_path,
        bind_addr,
    ))
    .expect("spawn CnodeServer");

    // Wait for single-node leader election.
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

    // 2. Spawn 7 real snode processes (--mem) across 7 racks.
    let mut snodes = ChildGuard(Vec::new());
    for node_id in 1..=7u64 {
        let port = free_udp_port();
        let child = spawn_snode(&snode_bin, &anchor_path, node_id, port);
        snodes.0.push((node_id, port, child));
    }

    // Wait until all 7 snodes have registered with cnode.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 7 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 7 snodes registered");
        std::thread::sleep(Duration::from_millis(100));
    }

    // 3. Create pool 1 with RS(5,2), stripe_unit = 4096.
    let k = 5u8;
    let m = 2u8;
    let stripe_unit = 4096u32;
    let ec52 = ProtectionSpec::Ec { k, m, stripe_unit };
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
        .create_pool(1, "ec-pool".to_string(), policy, 64)
        .expect("create ec pool 1");

    // 4. Write an unaligned payload spanning >5 shards via put_ec.
    let mut snode_client = SnodeClient::from_anchor(&anchor)
        .expect("snode client")
        .with_timeout_ms(1_500);
    snode_client.refresh_map().expect("refresh map");

    let chunk_id: u128 = 0xEC42;
    let payload: Vec<u8> = (0..21_003u32).map(|i| (i.wrapping_mul(31) & 0xFF) as u8).collect();
    let acks = snode_client
        .put_ec(1, chunk_id, &payload, k, m, stripe_unit)
        .expect("put_ec");
    assert_eq!(acks, 7, "all 7 healthy EC targets should ack");

    // Verify full healthy read and range read.
    let got = snode_client
        .get_ec(1, chunk_id, k, m, stripe_unit)
        .expect("get_ec healthy");
    assert_eq!(got, payload);

    let range = snode_client
        .get_range_ec(1, chunk_id, 500, 1234, k, m, stripe_unit)
        .expect("get_range_ec");
    assert_eq!(range, &payload[500..1734]);

    // Check deterministic placement so we kill two known data-shard holders first,
    // then a different pair after repair.
    let targets = place_chunk(snode_client.map(), 1, chunk_id, &ec52).expect("place_chunk");
    assert_eq!(targets.len(), 7);
    let kill_first_nodes = [targets[0].node_id, targets[2].node_id];
    let kill_second_nodes = [targets[1].node_id, targets[4].node_id];

    // 5. Kill 2 snodes (targets 0 and 2) and verify get_ec reconstructs exact payload.
    let mut killed_ports: Vec<(u64, u16)> = Vec::new();
    for nid in kill_first_nodes {
        let pos = snodes
            .0
            .iter()
            .position(|(id, _, _)| *id == nid)
            .expect("node running");
        let (id, port, mut child) = snodes.0.swap_remove(pos);
        let _ = child.kill();
        let _ = child.wait();
        killed_ports.push((id, port));
    }

    let got_degraded = snode_client
        .get_ec(1, chunk_id, k, m, stripe_unit)
        .expect("get_ec with 2 snodes down");
    assert_eq!(got_degraded, payload);

    // 6. Restart the 2 wiped snodes (--mem starts empty) on the same node_id & port.
    for (id, port) in killed_ports {
        let child = spawn_snode(&snode_bin, &anchor_path, id, port);
        snodes.0.push((id, port, child));
    }
    // Wait until the restarted snodes are reachable and re-registered.
    let wait_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(repaired) = snode_client.repair_ec(1, chunk_id, k, m, stripe_unit) {
            if repaired == 2 {
                break;
            }
            if repaired == 0 && Instant::now() >= wait_deadline {
                panic!("restarted snodes did not need repair?");
            }
        }
        assert!(
            Instant::now() < wait_deadline,
            "repair_ec did not repair 2 wiped shards in time"
        );
        std::thread::sleep(Duration::from_millis(150));
    }

    // 7. Kill 2 DIFFERENT snodes (targets 1 and 4) and verify get_ec still reconstructs!
    // This proves the 2 repaired shards on the wiped+restarted nodes are valid.
    for nid in kill_second_nodes {
        let pos = snodes
            .0
            .iter()
            .position(|(id, _, _)| *id == nid)
            .expect("node running");
        let (_, _, mut child) = snodes.0.swap_remove(pos);
        let _ = child.kill();
        let _ = child.wait();
    }

    let got_after_repair = snode_client
        .get_ec(1, chunk_id, k, m, stripe_unit)
        .expect("get_ec after killing 2 different snodes post-repair");
    assert_eq!(got_after_repair, payload);

    // Clean up via delete_ec (5 surviving targets == k).
    let deleted = snode_client
        .delete_ec(1, chunk_id, k, m, stripe_unit)
        .expect("delete_ec");
    assert_eq!(deleted, 5);

    drop(snodes);
    cnode.stop();
    cnode.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn e2e_ulrc_put_degraded_local_xor_range_and_repair() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );
    let tmp_dir = std::env::temp_dir().join(format!(
        "morze-e2e-ulrc-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

    // 1. Start a single-node cnode.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x0123_4567_89ab_cdef_u128,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let db_path = tmp_dir.join("cnode-1.redb");
    let mut cnode: CnodeHandle = CnodeServer::spawn(cnode_server::node::CnodeConfig::new(
        1,
        anchor.clone(),
        db_path,
        bind_addr,
    ))
    .expect("spawn cnode");

    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "cnode did not elect leader");
        std::thread::sleep(Duration::from_millis(50));
    }

    // 2. Spawn 10 independent snode daemons for ULRC(6, 2, 2) -> N = 10 shards.
    let mut snodes = ChildGuard(Vec::new());
    for i in 1u64..=10 {
        let port = free_udp_port();
        let child = spawn_snode(&snode_bin, &anchor_path, i, port);
        snodes.0.push((i, port, child));
    }

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 10 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 10 snodes registered");
        std::thread::sleep(Duration::from_millis(100));
    }

    // 3. Create pool 1 with ULRC(k=6, l=2, g=2), stripe_unit = 4096 (t_min = g + 1 = 3).
    let ulrc622 = ProtectionSpec::UniformLrc {
        k: 6,
        l: 2,
        g: 2,
        stripe_unit: 4096,
    };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: ulrc622,
        allowed_protections: vec![ulrc622],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "ulrc-pool".to_string(), policy, 64)
        .expect("create ulrc pool 1");

    // 4. Write an unaligned payload spanning 6 data shards via put_protected.
    let mut snode_client = SnodeClient::from_anchor(&anchor)
        .expect("snode client")
        .with_timeout_ms(1_500);
    snode_client.refresh_map().expect("refresh map");

    let chunk_id: u128 = 0x0102_0304_0506_0708_u128;
    let payload: Vec<u8> = (0..65_539u32)
        .map(|i| (i.wrapping_mul(37).wrapping_add(11) & 0xFF) as u8)
        .collect();
    let acks = snode_client
        .put_protected(1, chunk_id, &payload, &ulrc622)
        .expect("put_protected ulrc");
    assert_eq!(acks, 10, "all 10 healthy ULRC targets should ack");

    // Healthy full GET and byte-range GET.
    assert_eq!(
        snode_client
            .get_protected(1, chunk_id, &ulrc622)
            .expect("get_protected healthy"),
        payload
    );
    assert_eq!(
        snode_client
            .get_range_protected(1, chunk_id, 12_345, 7_777, &ulrc622)
            .expect("get_range_protected healthy"),
        &payload[12_345..12_345 + 7_777]
    );

    let targets = place_chunk(snode_client.map(), 1, chunk_id, &ulrc622).expect("place_chunk");
    assert_eq!(targets.len(), 10);

    // 5. Kill 1 data shard (target 0) -> single-shard pure-XOR local recovery for GET and GET_RANGE.
    let mut killed_ports: Vec<(u64, u16)> = Vec::new();
    let kill_node = |nid: u64, snodes: &mut ChildGuard, killed: &mut Vec<(u64, u16)>| {
        let pos = snodes
            .0
            .iter()
            .position(|(id, _, _)| *id == nid)
            .expect("node running");
        let (id, port, mut child) = snodes.0.swap_remove(pos);
        let _ = child.kill();
        let _ = child.wait();
        killed.push((id, port));
    };

    kill_node(targets[0].node_id, &mut snodes, &mut killed_ports);
    assert_eq!(
        snode_client
            .get_protected(1, chunk_id, &ulrc622)
            .expect("get_protected with 1 data shard down (local XOR)"),
        payload
    );
    assert_eq!(
        snode_client
            .get_range_protected(1, chunk_id, 100, 15_000, &ulrc622)
            .expect("get_range_protected with 1 data shard down (local XOR range)"),
        &payload[100..15_100]
    );

    // 6. Kill 2 more shards (targets 1 and 2, same local group as 0 -> 3 total erasures == t_min = g + 1).
    // Verify global Cauchy RS fallback reconstructs exact payload and range.
    kill_node(targets[1].node_id, &mut snodes, &mut killed_ports);
    kill_node(targets[2].node_id, &mut snodes, &mut killed_ports);
    assert_eq!(
        snode_client
            .get_protected(1, chunk_id, &ulrc622)
            .expect("get_protected with 3 shards down (global Cauchy RS)"),
        payload
    );
    assert_eq!(
        snode_client
            .get_range_protected(1, chunk_id, 2_000, 20_000, &ulrc622)
            .expect("get_range_protected with 3 shards down (global fallback)"),
        &payload[2_000..22_000]
    );

    // 7. Restart the 3 wiped snodes and repair via repair_protected.
    for (id, port) in killed_ports.drain(..) {
        let child = spawn_snode(&snode_bin, &anchor_path, id, port);
        snodes.0.push((id, port, child));
    }
    let wait_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(repaired) = snode_client.repair_protected(1, chunk_id, &ulrc622) {
            if repaired == 3 {
                break;
            }
        }
        assert!(
            Instant::now() < wait_deadline,
            "repair_protected did not repair 3 wiped ULRC shards in time"
        );
        std::thread::sleep(Duration::from_millis(150));
    }

    // 8. Kill 3 DIFFERENT shards (targets 3, 4, 5) to prove the 3 repaired shards are valid.
    for &idx in &[3usize, 4, 5] {
        kill_node(targets[idx].node_id, &mut snodes, &mut killed_ports);
    }
    assert_eq!(
        snode_client
            .get_protected(1, chunk_id, &ulrc622)
            .expect("get_protected after killing 3 different shards post-repair"),
        payload
    );

    let deleted = snode_client
        .delete_protected(1, chunk_id, &ulrc622)
        .expect("delete_protected ulrc");
    assert_eq!(deleted, 7);

    drop(snodes);
    cnode.stop();
    cnode.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
