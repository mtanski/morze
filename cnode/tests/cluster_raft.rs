use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{
    ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain, PoolPolicy,
    ProtectionSpec,
};
use cnode::node::{CnodeConfig, CnodeHandle, CnodeServer};
use cnode::wire::{
    Anchor, AnchorPeer, CnodeStatus, OP_GET_MAP, OP_PROPOSE, OP_STATUS,
};
use diskio::{DeviceClass, FlushPolicy};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

fn pick_free_udp_addr() -> SocketAddr {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral udp port");
    let addr = sock.local_addr().expect("local_addr");
    drop(sock);
    addr
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn rpc_call(target: SocketAddr, op: u8, payload: &[u8], timeout: Duration) -> Result<Vec<u8>, (u16, String)> {
    let local: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let bearer = BatchIoUring::bind(local, 4096).expect("bind client bearer");
    let mut client = Session::client(bearer, Budget::new(8, 4096), target);
    let deadline = Instant::now() + timeout;
    let mut req_id: Option<u64> = None;
    while Instant::now() < deadline {
        let now_ms = unix_now_ms();
        if req_id.is_none() {
            match client.submit_small(
                op,
                0,
                0,
                payload,
                timeout.as_millis() as u64,
                now_ms,
                false,
            ) {
                Ok(id) => req_id = Some(id),
                Err(_) => {
                    // Handshake still in flight; poll and retry.
                }
            }
        }
        for ev in client.poll(now_ms) {
            match ev {
                Event::Completed {
                    request_id, reply, ..
                } if Some(request_id) == req_id => match reply {
                    Reply::Ok { body } => return Ok(body.to_vec()),
                    Reply::Err { code, message } => return Err((code, message)),
                    _ => return Err((0xFFFF, "unexpected streaming reply".to_string())),
                },
                Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                    return Err((0xFFFE, "timeout".to_string()));
                }
                Event::HandshakeFailed { reason } => {
                    return Err((0xFFFD, format!("handshake failed: {reason:?}")));
                }
                _ => {}
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Err((0xFFFE, "timeout".to_string()))
}

fn wait_for_leader(nodes: &[(u64, SocketAddr)], timeout: Duration) -> (u64, SocketAddr) {
    let deadline = Instant::now() + timeout;
    let mut last_statuses = Vec::new();
    while Instant::now() < deadline {
        last_statuses.clear();
        for &(id, addr) in nodes {
            let res = rpc_call(addr, OP_STATUS, &[], Duration::from_millis(500));
            match res {
                Ok(body) => {
                    if let Ok(st) = serde_json::from_slice::<CnodeStatus>(&body) {
                        if st.role == "leader" {
                            return (id, addr);
                        }
                        last_statuses.push(format!("node {id}: {st:?}"));
                    } else {
                        last_statuses.push(format!("node {id}: bad json"));
                    }
                }
                Err(e) => {
                    last_statuses.push(format!("node {id}: err {e:?}"));
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("no leader elected within {timeout:?}; last={last_statuses:?}");
}

fn temp_data_path(name: &str) -> PathBuf {
    let mut p = std::env::temp_dir();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    p.push(format!("morze-cnode-test-{name}-{nanos}.redb"));
    p
}

#[test]
fn three_node_raft_cluster_elects_proposes_and_fails_over() {
    let addrs: Vec<(u64, SocketAddr)> = (1..=3).map(|id| (id, pick_free_udp_addr())).collect();
    let anchor = Anchor {
        cluster_uuid: 0x1234_5678_9abc_def0,
        peers: addrs
            .iter()
            .map(|&(id, addr)| AnchorPeer {
                id,
                addr: addr.to_string(),
            })
            .collect(),
    };

    let mut handles: Vec<(u64, SocketAddr, PathBuf, CnodeHandle)> = Vec::new();
    for &(id, addr) in &addrs {
        let data_path = temp_data_path(&format!("node-{id}"));
        let cfg = CnodeConfig::new(id, anchor.clone(), data_path.clone(), addr);
        let handle = CnodeServer::spawn(cfg).expect("spawn cnode");
        handles.push((id, handle.addr(), data_path, handle));
    }

    // 1. Wait for initial leader election.
    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _, _)| (*id, *a)).collect();
    let (leader_id, leader_addr) = wait_for_leader(&node_list, Duration::from_secs(10));

    // 2. Propose CreatePool.
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: Some(DeviceClass::Nvme),
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Durable { commit_ms: 1 },
        default_protection: prot,
        allowed_protections: vec![prot],
        max_bytes: None,
    };
    let create_pool = CnodeCommand::CreatePool {
        pool_id: 1,
        name: "default".to_string(),
        policy,
        pg_count: 16,
    };
    let payload = serde_json::to_vec(&create_pool).unwrap();
    let res = rpc_call(leader_addr, OP_PROPOSE, &payload, Duration::from_secs(5));
    assert!(res.is_ok(), "CreatePool failed: {res:?}");

    // 3. Propose RegisterNode.
    let now_ms = unix_now_ms();
    let reg_node = CnodeCommand::RegisterNode {
        node_id: 101,
        addr: "127.0.0.1:9101".to_string(),
        failure_domain: FailureDomain(vec![
            ("zone".to_string(), "zone-1".to_string()),
            ("rack".to_string(), "rack-a".to_string()),
        ]),
        devices: vec![DeviceRecord {
            device_id: 1,
            udp_port: 9101,
            caps: DriveCaps {
                device_class: DeviceClass::Nvme,
                alloc_unit_bytes: 1 << 20,
                lanes: 1,
            },
            shard_count: 1,
            capacity_bytes: 1_000_000_000,
            used_bytes: 0,
            state: DeviceState::In,
        }],
        lease_until_ms: now_ms + 60_000,
    };
    let payload = serde_json::to_vec(&reg_node).unwrap();
    let res = rpc_call(leader_addr, OP_PROPOSE, &payload, Duration::from_secs(5));
    assert!(res.is_ok(), "RegisterNode failed: {res:?}");

    // 4. Verify OP_GET_MAP on leader contains pool + node.
    let map_bytes = rpc_call(leader_addr, OP_GET_MAP, &[], Duration::from_secs(5))
        .expect("OP_GET_MAP on leader");
    let map: ClusterMap = serde_json::from_slice(&map_bytes).expect("decode ClusterMap");
    assert!(map.pools.contains_key(&1), "pool 1 missing from map");
    assert!(map.nodes.contains_key(&101), "node 101 missing from map");

    // 5. Kill the leader.
    let pos = handles
        .iter()
        .position(|(id, _, _, _)| *id == leader_id)
        .expect("leader in handles");
    let (_, _, dead_data, mut dead_handle) = handles.remove(pos);
    dead_handle.join();
    let _ = std::fs::remove_file(dead_data);

    // 6. Wait for a new leader among the remaining 2 nodes.
    let remaining: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _, _)| (*id, *a)).collect();
    let (new_leader_id, new_leader_addr) = wait_for_leader(&remaining, Duration::from_secs(10));
    assert_ne!(new_leader_id, leader_id, "must elect a different leader");

    // 7. Verify state survived failover on the new leader.
    let map_bytes = rpc_call(new_leader_addr, OP_GET_MAP, &[], Duration::from_secs(5))
        .expect("OP_GET_MAP on new leader");
    let map: ClusterMap = serde_json::from_slice(&map_bytes).expect("decode ClusterMap");
    assert!(
        map.pools.contains_key(&1),
        "pool 1 lost after leader failover"
    );
    assert!(
        map.nodes.contains_key(&101),
        "node 101 lost after leader failover"
    );

    // Clean up remaining nodes and temp files.
    for (_, _, data_path, mut h) in handles {
        h.join();
        let _ = std::fs::remove_file(data_path);
    }
}
