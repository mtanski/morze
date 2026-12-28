use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::kv::{KvCompare, KvOp};
use cnode::map::{
    ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain, PoolPolicy,
    ProtectionSpec,
};
use cnode::node::{CnodeConfig, CnodeHandle, CnodeServer};
use cnode::capnp_codec::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, LeaseGetReq, LeaseGetResp,
};
use cnode::wire::{
    Anchor, AnchorPeer, CODE_INVALID_REQ, CODE_NOT_LEADER, CnodeStatus, ConfChangeReq,
    OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_LEASE_GET, OP_PROPOSE, OP_STATUS,
};

fn get_map(addr: SocketAddr) -> ClusterMap {
    let mut offset: u32 = 0;
    let mut expected_epoch: u64 = 0;
    let mut buf = Vec::new();
    loop {
        let req = GetMapReq {
            since_epoch: 0,
            chunk_offset: offset,
            max_chunk_bytes: 0,
            expected_epoch,
        };
        let body = rpc_call(addr, OP_GET_MAP, &req.to_capnp(), Duration::from_secs(5))
            .expect("OP_GET_MAP");
        let resp = GetMapResp::from_capnp(&body).expect("decode GetMapResp");
        match resp.body {
            GetMapBody::Chunk {
                offset: got_off,
                total_bytes,
                has_more,
                data,
            } => {
                if expected_epoch == 0 {
                    expected_epoch = resp.map_epoch;
                } else if resp.map_epoch != expected_epoch || got_off != offset {
                    // Epoch advanced mid-fetch; restart cleanly from chunk 0.
                    offset = 0;
                    expected_epoch = 0;
                    buf.clear();
                    continue;
                }
                buf.extend_from_slice(&data);
                offset = got_off + data.len() as u32;
                if !has_more {
                    assert_eq!(buf.len(), total_bytes as usize, "incomplete GetMapResp chunks");
                    return ClusterMap::from_capnp(&buf).expect("decode ClusterMap");
                }
            }
            other => panic!("expected GetMapResp::Chunk for since_epoch=0, got {other:?}"),
        }
    }
}

fn kv_get(addr: SocketAddr, key: &str) -> Option<cnode::kv::KvEntry> {
    let payload = KvGetReq {
        key: key.to_string(),
    }
    .to_capnp();
    let bytes = rpc_call(addr, OP_KV_GET, &payload, Duration::from_secs(5)).expect("OP_KV_GET");
    KvGetResp::from_capnp(&bytes)
        .expect("decode KvGetResp")
        .entry
        .map(|(_, e)| e)
}

fn lease_get(addr: SocketAddr, key: &str) -> Option<cnode::kv::LeaseRecord> {
    let payload = LeaseGetReq {
        key: key.to_string(),
    }
    .to_capnp();
    let bytes =
        rpc_call(addr, OP_LEASE_GET, &payload, Duration::from_secs(5)).expect("OP_LEASE_GET");
    LeaseGetResp::from_capnp(&bytes)
        .expect("decode LeaseGetResp")
        .record
}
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
    let frame_size = 65_507;
    let bearer = BatchIoUring::bind(local, frame_size).expect("bind client bearer");
    let mut client = Session::client(bearer, Budget::new(8, frame_size), target);
    let deadline = Instant::now() + timeout;
    let mut req_id: Option<u64> = None;
    let mut stream_buf: Vec<u8> = Vec::new();
    while Instant::now() < deadline {
        let now_ms = unix_now_ms();
        if req_id.is_none() {
            let res = if payload.len() > 8192 {
                client.submit_stream_idempotent(
                    op,
                    0,
                    0,
                    payload,
                    timeout.as_millis() as u64,
                    now_ms,
                    false,
                )
            } else {
                client.submit_small(
                    op,
                    0,
                    0,
                    payload,
                    timeout.as_millis() as u64,
                    now_ms,
                    false,
                )
            };
            match res {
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
                Event::StreamChunk {
                    request_id, reply, ..
                } if Some(request_id) == req_id => match reply {
                    Reply::Ok { body } | Reply::Chunk { body } => {
                        stream_buf.extend_from_slice(&body);
                    }
                    Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                        return Err((code, message));
                    }
                },
                Event::StreamCompleted { request_id, .. } if Some(request_id) == req_id => {
                    return Ok(stream_buf);
                }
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
                    if let Ok(st) = CnodeStatus::from_capnp(&body) {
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
        auth_token: None,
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
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    let create_pool = CnodeCommand::CreatePool {
        pool_id: 1,
        name: "default".to_string(),
        policy,
        pg_count: 16,
    };
    let payload = create_pool.to_capnp();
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
            rdma: None,
        }],
        lease_until_ms: now_ms + 60_000,
    };
    let payload = reg_node.to_capnp();
    let res = rpc_call(leader_addr, OP_PROPOSE, &payload, Duration::from_secs(5));
    assert!(res.is_ok(), "RegisterNode failed: {res:?}");

    // 4. Verify OP_GET_MAP on leader contains pool + node.
    let map = get_map(leader_addr);
    assert!(map.pools.contains_key(&1), "pool 1 missing from map");
    assert!(map.nodes.contains_key(&101), "node 101 missing from map");

    // Empty-payload OP_GET_MAP is rejected with CODE_INVALID_REQ.
    let err = rpc_call(leader_addr, OP_GET_MAP, &[], Duration::from_secs(5))
        .expect_err("empty-payload OP_GET_MAP must fail");
    assert_eq!(
        err.0, CODE_INVALID_REQ,
        "expected CODE_INVALID_REQ for empty OP_GET_MAP, got {err:?}"
    );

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
    let map = get_map(new_leader_addr);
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

#[test]
fn three_node_cluster_replicates_large_register_node_and_conf_change() {
    let addrs: Vec<(u64, SocketAddr)> = (1..=3).map(|id| (id, pick_free_udp_addr())).collect();
    let anchor = Anchor {
        cluster_uuid: 0xdead_beef_cafe_babe,
        peers: addrs
            .iter()
            .map(|&(id, addr)| AnchorPeer {
                id,
                addr: addr.to_string(),
            })
            .collect(),
        auth_token: None,
    };

    let mut handles: Vec<(u64, SocketAddr, PathBuf, CnodeHandle)> = Vec::new();
    for &(id, addr) in &addrs {
        let data_path = temp_data_path(&format!("large-node-{id}"));
        let cfg = CnodeConfig::new(id, anchor.clone(), data_path.clone(), addr);
        let handle = CnodeServer::spawn(cfg).expect("spawn cnode");
        handles.push((id, handle.addr(), data_path, handle));
    }

    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _, _)| (*id, *a)).collect();
    let (_leader_id, leader_addr) = wait_for_leader(&node_list, Duration::from_secs(10));

    // Build a RegisterNode command > 8 KiB by attaching many DeviceRecords.
    let devices: Vec<DeviceRecord> = (1..=400)
        .map(|i| DeviceRecord {
            device_id: i,
            udp_port: 10000 + i as u16,
            caps: DriveCaps {
                device_class: DeviceClass::Nvme,
                alloc_unit_bytes: 1 << 20,
                lanes: 1,
            },
            shard_count: 16,
            capacity_bytes: 1_000_000_000,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        })
        .collect();
    let reg_node = CnodeCommand::RegisterNode {
        node_id: 202,
        addr: "127.0.0.1:9202".to_string(),
        failure_domain: FailureDomain(vec![("rack".to_string(), "rack-large".to_string())]),
        devices,
        lease_until_ms: unix_now_ms() + 60_000,
    };
    let payload = reg_node.to_capnp();
    assert!(
        payload.len() > 8192,
        "expected RegisterNode payload > 8192 bytes, got {}",
        payload.len()
    );

    let res = rpc_call(leader_addr, OP_PROPOSE, &payload, Duration::from_secs(10));
    assert!(res.is_ok(), "large RegisterNode failed: {res:?}");

    // Verify OP_GET_MAP on leader has node 202 with all 400 devices, while
    // followers reject read RPCs with CODE_NOT_LEADER and still replicate map_epoch.
    let map = get_map(leader_addr);
    let n = map.nodes.get(&202).expect("node 202 missing on leader");
    assert_eq!(n.devices.len(), 400);
    let expected_epoch = map.map_epoch;

    let deadline = Instant::now() + Duration::from_secs(10);
    for &(_, addr) in &node_list {
        if addr == leader_addr {
            continue;
        }
        let err = rpc_call(
            addr,
            OP_GET_MAP,
            &GetMapReq::default().to_capnp(),
            Duration::from_secs(5),
        )
        .expect_err("follower OP_GET_MAP must return CODE_NOT_LEADER");
        assert_eq!(err.0, CODE_NOT_LEADER, "unexpected follower error: {err:?}");
        assert_eq!(err.1, leader_addr.to_string());

        loop {
            let body = rpc_call(addr, OP_STATUS, &[], Duration::from_secs(2)).expect("OP_STATUS");
            let st = CnodeStatus::from_capnp(&body).expect("decode CnodeStatus");
            if st.map_epoch >= expected_epoch {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node 202 did not replicate to {addr} (epoch {} < {expected_epoch})",
                st.map_epoch
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    // Test OP_CONF_CHANGE: add voter 4, then remove voter 4.
    let add_req = ConfChangeReq::AddVoter {
        id: 4,
        addr: "127.0.0.1:9994".to_string(),
    };
    let add_payload = add_req.to_capnp();
    let res = rpc_call(leader_addr, OP_CONF_CHANGE, &add_payload, Duration::from_secs(5));
    assert!(res.is_ok(), "OP_CONF_CHANGE AddVoter failed: {res:?}");

    let rm_req = ConfChangeReq::RemoveVoter { id: 4 };
    let rm_payload = rm_req.to_capnp();
    let res = rpc_call(leader_addr, OP_CONF_CHANGE, &rm_payload, Duration::from_secs(5));
    assert!(res.is_ok(), "OP_CONF_CHANGE RemoveVoter failed: {res:?}");

    for (_, _, data_path, mut h) in handles {
        h.join();
        let _ = std::fs::remove_file(data_path);
    }
}

#[test]
fn three_node_raft_kv_lease_and_txn_failover() {
    let addrs: Vec<(u64, SocketAddr)> = (1..=3).map(|id| (id, pick_free_udp_addr())).collect();
    let anchor = Anchor {
        cluster_uuid: 0x0102_0304_0506_0708,
        peers: addrs
            .iter()
            .map(|&(id, addr)| AnchorPeer {
                id,
                addr: addr.to_string(),
            })
            .collect(),
        auth_token: None,
    };

    let mut handles: Vec<(u64, SocketAddr, PathBuf, CnodeHandle)> = Vec::new();
    for &(id, addr) in &addrs {
        let data_path = temp_data_path(&format!("kv-failover-{id}"));
        let cfg = CnodeConfig::new(id, anchor.clone(), data_path.clone(), addr);
        let handle = CnodeServer::spawn(cfg).expect("spawn cnode");
        handles.push((id, handle.addr(), data_path, handle));
    }

    // 1. Wait for initial leader election.
    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _, _)| (*id, *a)).collect();
    let (leader_id, leader_addr) = wait_for_leader(&node_list, Duration::from_secs(10));

    // 2. Acquire a lease for owner 101.
    let now_ms = unix_now_ms();
    let lease_until_ms = now_ms + 5_000;
    let acq = CnodeCommand::AcquireLease {
        key: "lock/alpha".to_string(),
        owner: 101,
        lease_until_ms,
        now_ms,
    };
    let res = rpc_call(
        leader_addr,
        OP_PROPOSE,
        &acq.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_ok(), "AcquireLease failed: {res:?}");

    // Another owner cannot steal the active lease.
    let steal = CnodeCommand::AcquireLease {
        key: "lock/alpha".to_string(),
        owner: 102,
        lease_until_ms: lease_until_ms + 5_000,
        now_ms: now_ms + 100,
    };
    let res = rpc_call(
        leader_addr,
        OP_PROPOSE,
        &steal.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_err(), "active lease should reject steal: {res:?}");

    // 3. Execute multi-key KvTxn with NotExists and LeaseEpochEq.
    let txn1 = CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::NotExists("k1".to_string()),
            KvCompare::NotExists("k2".to_string()),
            KvCompare::LeaseEpochEq {
                lease_key: "lock/alpha".to_string(),
                epoch: 1,
            },
        ],
        ops: vec![
            KvOp::Put {
                key: "k1".to_string(),
                value: b"v1".to_vec(),
                lease_key: Some("lock/alpha".to_string()),
            },
            KvOp::Put {
                key: "k2".to_string(),
                value: b"v2".to_vec(),
                lease_key: Some("lock/alpha".to_string()),
            },
        ],
    };
    let res = rpc_call(
        leader_addr,
        OP_PROPOSE,
        &txn1.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_ok(), "initial multi-key KvTxn failed: {res:?}");

    // Update k1 guarded by VersionEq and LeaseEpochEq.
    let txn2 = CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::VersionEq {
                key: "k1".to_string(),
                version: 1,
            },
            KvCompare::LeaseEpochEq {
                lease_key: "lock/alpha".to_string(),
                epoch: 1,
            },
        ],
        ops: vec![KvOp::Put {
            key: "k1".to_string(),
            value: b"v1-updated".to_vec(),
            lease_key: Some("lock/alpha".to_string()),
        }],
    };
    let res = rpc_call(
        leader_addr,
        OP_PROPOSE,
        &txn2.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_ok(), "VersionEq KvTxn failed: {res:?}");

    // Verify zombie LeaseEpochEq rejection (stale/wrong epoch 0).
    let zombie_txn = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: "lock/alpha".to_string(),
            epoch: 0,
        }],
        ops: vec![KvOp::Put {
            key: "k1".to_string(),
            value: b"zombie".to_vec(),
            lease_key: Some("lock/alpha".to_string()),
        }],
    };
    let res = rpc_call(
        leader_addr,
        OP_PROPOSE,
        &zombie_txn.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_err(), "zombie LeaseEpochEq must be rejected");

    // 4. Kill the Raft leader and wait for a new leader among the remaining 2 nodes.
    let pos = handles
        .iter()
        .position(|(id, _, _, _)| *id == leader_id)
        .expect("leader in handles");
    let (_, _, dead_data, mut dead_handle) = handles.remove(pos);
    dead_handle.join();
    let _ = std::fs::remove_file(dead_data);

    let remaining: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _, _)| (*id, *a)).collect();
    let (new_leader_id, new_leader_addr) = wait_for_leader(&remaining, Duration::from_secs(10));
    assert_ne!(new_leader_id, leader_id, "must elect a different leader");

    // 5. Verify all KV entries and monotonic lease_epoch survived failover.
    let k1 = kv_get(new_leader_addr, "k1").expect("k1 missing");
    assert_eq!(k1.value.as_slice(), b"v1-updated".as_slice());
    assert_eq!(k1.version, 2);
    let k2 = kv_get(new_leader_addr, "k2").expect("k2 missing");
    assert_eq!(k2.value.as_slice(), b"v2".as_slice());
    assert_eq!(k2.version, 1);
    let lease = lease_get(new_leader_addr, "lock/alpha").expect("lease missing after failover");
    assert_eq!(lease.owner, Some(101));
    assert_eq!(lease.lease_epoch, 1);

    // 6. External ExpireLeases must be rejected as internal-only.
    let expire = CnodeCommand::ExpireLeases {
        now_ms: lease_until_ms,
    };
    let res = rpc_call(
        new_leader_addr,
        OP_PROPOSE,
        &expire.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(
        matches!(res, Err((17, _))),
        "external ExpireLeases must be rejected, got {res:?}"
    );

    // Wait for lease to expire naturally via the leader's timer, or take over after expiry.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(l) = lease_get(new_leader_addr, "lock/alpha") {
            if l.owner.is_none() {
                assert_eq!(l.lease_epoch, 1, "lease_epoch must stay monotonic on expiry");
                break;
            }
        }
        assert!(Instant::now() < deadline, "lease did not expire naturally");
        std::thread::sleep(Duration::from_millis(50));
    }

    // 7. Take over the lease on the new leader as owner 102.
    let takeover = CnodeCommand::AcquireLease {
        key: "lock/alpha".to_string(),
        owner: 102,
        lease_until_ms: lease_until_ms + 10_000,
        now_ms: lease_until_ms,
    };
    let res = rpc_call(
        new_leader_addr,
        OP_PROPOSE,
        &takeover.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_ok(), "lease takeover failed: {res:?}");

    let lease = lease_get(new_leader_addr, "lock/alpha").expect("lease missing after takeover");
    assert_eq!(lease.owner, Some(102));
    assert_eq!(lease.lease_epoch, 2, "lease_epoch must increment on takeover");

    // 8. Verify old epoch 1 is still fenced via KvTxn LeaseEpochEq.
    let fenced_txn = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: "lock/alpha".to_string(),
            epoch: 1,
        }],
        ops: vec![KvOp::Put {
            key: "k1".to_string(),
            value: b"stale-owner-101".to_vec(),
            lease_key: Some("lock/alpha".to_string()),
        }],
    };
    let res = rpc_call(
        new_leader_addr,
        OP_PROPOSE,
        &fenced_txn.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_err(), "old epoch 1 must be fenced after takeover");

    // New epoch 2 succeeds.
    let fresh_txn = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: "lock/alpha".to_string(),
            epoch: 2,
        }],
        ops: vec![KvOp::Put {
            key: "k1".to_string(),
            value: b"owner-102".to_vec(),
            lease_key: Some("lock/alpha".to_string()),
        }],
    };
    let res = rpc_call(
        new_leader_addr,
        OP_PROPOSE,
        &fresh_txn.to_capnp(),
        Duration::from_secs(5),
    );
    assert!(res.is_ok(), "new epoch 2 KvTxn failed: {res:?}");

    let k1 = kv_get(new_leader_addr, "k1").expect("k1 missing after fresh txn");
    assert_eq!(k1.value.as_slice(), b"owner-102".as_slice());
    assert_eq!(k1.version, 3);

    for (_, _, data_path, mut h) in handles {
        h.join();
        let _ = std::fs::remove_file(data_path);
    }
}
