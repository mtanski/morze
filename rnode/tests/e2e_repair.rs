//! End-to-end repair test:
//! 1 `CnodeServer` + 3 RAM-backed `snode` processes + `RepairWorker`.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::node::{CnodeConfig, CnodeServer};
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
