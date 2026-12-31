use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::capnp_codec::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, LeaseGetReq, LeaseGetResp,
};
use cnode::kv::{KvCompare, KvOp};
use cnode::map::{
    ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain, PoolPolicy,
    ProtectionSpec,
};
use cnode::node::{CnodeConfig, CnodeHandle, CnodeServer};
use cnode::state::ProposeEnvelope;
use cnode::wire::{
    Anchor, AnchorPeer, CnodeStatus, ConfChangeReq, CODE_INVALID_REQ, CODE_NOT_LEADER,
    OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_LEASE_GET, OP_PROPOSE, OP_RAFT_STEP, OP_STATUS,
};
use morze_placement::{DeviceClass, FlushPolicy};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;
use tempfile::TempDir;

const ERR_TIMEOUT: u16 = 0xFFFE;
const ERR_HANDSHAKE_FAILED: u16 = 0xFFFD;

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

fn rpc_call_auth(
    target: SocketAddr,
    auth_token: Option<&str>,
    op: u8,
    payload: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>, (u16, String)> {
    let local: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let frame_size = 65_507;
    let bearer = BatchIoUring::bind(local, frame_size).expect("bind client bearer");
    let mut client = Session::client(bearer, Budget::new(8, frame_size), target);
    client.set_auth_token(auth_token.map(|t| t.as_bytes().to_vec()));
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
            if let Ok(id) = res {
                req_id = Some(id);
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
                    return Err((ERR_TIMEOUT, "timeout".to_string()));
                }
                Event::HandshakeFailed { reason } => {
                    return Err((ERR_HANDSHAKE_FAILED, format!("handshake failed: {reason:?}")));
                }
                _ => {}
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Err((ERR_TIMEOUT, "timeout".to_string()))
}

fn rpc_call(
    target: SocketAddr,
    op: u8,
    payload: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>, (u16, String)> {
    rpc_call_auth(target, None, op, payload, timeout)
}

fn propose_cmd(
    target: SocketAddr,
    auth_token: Option<&str>,
    client_id: u128,
    proposal_seq: u64,
    command: CnodeCommand,
    timeout: Duration,
) -> Result<u64, (u16, String)> {
    let env = ProposeEnvelope {
        client_id,
        proposal_seq,
        command,
    };
    let bytes = rpc_call_auth(target, auth_token, OP_PROPOSE, &env.to_capnp(), timeout)?;
    let arr: [u8; 8] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| (0xFFFC, format!("expected 8-byte epoch, got {} bytes", bytes.len())))?;
    Ok(u64::from_le_bytes(arr))
}

fn get_map_auth(addr: SocketAddr, auth_token: Option<&str>) -> ClusterMap {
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
        let body = rpc_call_auth(
            addr,
            auth_token,
            OP_GET_MAP,
            &req.to_capnp(),
            Duration::from_secs(5),
        )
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

fn get_map(addr: SocketAddr) -> ClusterMap {
    get_map_auth(addr, None)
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

fn wait_for_leader_auth(
    nodes: &[(u64, SocketAddr)],
    auth_token: Option<&str>,
    timeout: Duration,
) -> (u64, SocketAddr) {
    let deadline = Instant::now() + timeout;
    let mut last_statuses = Vec::new();
    while Instant::now() < deadline {
        last_statuses.clear();
        for &(id, addr) in nodes {
            match rpc_call_auth(addr, auth_token, OP_STATUS, &[], Duration::from_millis(500)) {
                Ok(body) => {
                    if let Ok(st) = CnodeStatus::from_capnp(&body) {
                        if st.role == "leader" {
                            return (id, addr);
                        }
                        last_statuses.push(format!("node {id}: {st:?}"));
                    } else {
                        last_statuses.push(format!("node {id}: bad status payload"));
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

fn spawn_cluster(
    cluster_uuid: u128,
    auth_token: Option<&str>,
) -> (TempDir, Vec<(u64, SocketAddr, CnodeHandle)>) {
    let dir = TempDir::new().expect("create cluster temp dir");
    let addrs: Vec<(u64, SocketAddr)> = (1..=3).map(|id| (id, pick_free_udp_addr())).collect();
    let anchor = Anchor {
        cluster_uuid,
        peers: addrs
            .iter()
            .map(|&(id, addr)| AnchorPeer {
                id,
                addr: addr.to_string(),
                raft_secret: None,
            })
            .collect(),
        auth_token: auth_token.map(str::to_string),
        raft_token: None,
    };
    let mut handles = Vec::new();
    for &(id, addr) in &addrs {
        let data_path = dir.path().join(format!("node-{id}.redb"));
        let cfg = CnodeConfig::new(id, anchor.clone(), data_path, addr);
        let handle = CnodeServer::spawn(cfg).expect("spawn cnode");
        handles.push((id, handle.addr(), handle));
    }
    (dir, handles)
}

fn test_pool_policy() -> PoolPolicy {
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    PoolPolicy {
        device_class: Some(DeviceClass::Nvme),
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Durable { commit_ms: 1 },
        default_protection: prot,
        allowed_protections: vec![prot],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    }
}

#[test]
fn three_node_raft_cluster_elects_proposes_and_fails_over() {
    let (_dir, mut handles) = spawn_cluster(0x1234_5678_9abc_def0, None);
    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (leader_id, leader_addr) =
        wait_for_leader_auth(&node_list, None, Duration::from_secs(10));

    let create_pool = CnodeCommand::CreatePool {
        pool_id: 1,
        name: "default".to_string(),
        policy: test_pool_policy(),
        pg_count: 16,
    };
    let res = propose_cmd(leader_addr, None, 10, 1, create_pool, Duration::from_secs(5));
    assert!(res.is_ok(), "CreatePool failed: {res:?}");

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
    let res = propose_cmd(leader_addr, None, 10, 2, reg_node, Duration::from_secs(5));
    assert!(res.is_ok(), "RegisterNode failed: {res:?}");

    let map = get_map(leader_addr);
    assert!(map.pools.contains_key(&1), "pool 1 missing from map");
    assert!(map.nodes.contains_key(&101), "node 101 missing from map");

    let err = rpc_call(leader_addr, OP_GET_MAP, &[], Duration::from_secs(5))
        .expect_err("empty-payload OP_GET_MAP must fail");
    assert_eq!(err.0, CODE_INVALID_REQ);

    let pos = handles
        .iter()
        .position(|(id, _, _)| *id == leader_id)
        .expect("leader in handles");
    let (_, _, mut dead_handle) = handles.remove(pos);
    dead_handle.join();

    let remaining: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (new_leader_id, new_leader_addr) =
        wait_for_leader_auth(&remaining, None, Duration::from_secs(10));
    assert_ne!(new_leader_id, leader_id);

    let map = get_map(new_leader_addr);
    assert!(map.pools.contains_key(&1));
    assert!(map.nodes.contains_key(&101));

    for (_, _, mut h) in handles {
        h.join();
    }
}

#[test]
fn three_node_cluster_replicates_large_register_node_and_conf_change() {
    let (_dir, handles) = spawn_cluster(0xdead_beef_cafe_babe, None);
    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (_leader_id, leader_addr) =
        wait_for_leader_auth(&node_list, None, Duration::from_secs(10));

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
    let env = ProposeEnvelope {
        client_id: 20,
        proposal_seq: 1,
        command: CnodeCommand::RegisterNode {
            node_id: 202,
            addr: "127.0.0.1:9202".to_string(),
            failure_domain: FailureDomain(vec![("rack".to_string(), "rack-large".to_string())]),
            devices,
            lease_until_ms: unix_now_ms() + 60_000,
        },
    };
    let payload = env.to_capnp();
    assert!(payload.len() > 8192);

    let res = rpc_call(leader_addr, OP_PROPOSE, &payload, Duration::from_secs(10));
    assert!(res.is_ok(), "large RegisterNode failed: {res:?}");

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
        assert_eq!(err.0, CODE_NOT_LEADER);
        assert_eq!(err.1, leader_addr.to_string());

        loop {
            let body = rpc_call(addr, OP_STATUS, &[], Duration::from_secs(2)).expect("OP_STATUS");
            let st = CnodeStatus::from_capnp(&body).expect("decode CnodeStatus");
            if st.map_epoch >= expected_epoch {
                break;
            }
            assert!(Instant::now() < deadline, "node 202 did not replicate to {addr}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    let add_req = ConfChangeReq::AddVoter {
        id: 4,
        addr: "127.0.0.1:9994".to_string(),
    };
    assert!(rpc_call(
        leader_addr,
        OP_CONF_CHANGE,
        &add_req.to_capnp(),
        Duration::from_secs(5)
    )
    .is_ok());

    let rm_req = ConfChangeReq::RemoveVoter { id: 4 };
    assert!(rpc_call(
        leader_addr,
        OP_CONF_CHANGE,
        &rm_req.to_capnp(),
        Duration::from_secs(5)
    )
    .is_ok());

    for (_, _, mut h) in handles {
        h.join();
    }
}

#[test]
fn three_node_raft_kv_lease_and_txn_failover() {
    let (_dir, mut handles) = spawn_cluster(0x0102_0304_0506_0708, None);
    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (leader_id, leader_addr) =
        wait_for_leader_auth(&node_list, None, Duration::from_secs(10));

    let now_ms = unix_now_ms();
    let lease_until_ms = now_ms + 5_000;
    let acq = CnodeCommand::AcquireLease {
        key: "lock/alpha".to_string(),
        owner: 101,
        lease_until_ms,
        now_ms,
        ttl_ms: 0,
    };
    assert!(propose_cmd(leader_addr, None, 30, 1, acq, Duration::from_secs(5)).is_ok());

    let steal = CnodeCommand::AcquireLease {
        key: "lock/alpha".to_string(),
        owner: 102,
        lease_until_ms: lease_until_ms + 5_000,
        now_ms: now_ms + 100,
        ttl_ms: 0,
    };
    assert!(propose_cmd(leader_addr, None, 31, 1, steal, Duration::from_secs(5)).is_err());

    let txn1 = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: "lock/alpha".to_string(),
            epoch: 1,
        }],
        ops: vec![
            KvOp::Put {
                key: "k1".to_string(),
                value: b"v1".to_vec(),
                lease_key: Some("lock/alpha".to_string()),
            },
            KvOp::Put {
                key: "k2".to_string(),
                value: b"v2".to_vec(),
                lease_key: None,
            },
        ],
        now_ms: 0,
    };
    assert!(propose_cmd(leader_addr, None, 30, 2, txn1, Duration::from_secs(5)).is_ok());

    let txn2 = CnodeCommand::KvTxn {
        compares: vec![KvCompare::VersionEq {
            key: "k1".to_string(),
            version: 1,
        }],
        ops: vec![KvOp::Put {
            key: "k1".to_string(),
            value: b"v1-updated".to_vec(),
            lease_key: Some("lock/alpha".to_string()),
        }],
        now_ms: 0,
    };
    assert!(propose_cmd(leader_addr, None, 30, 3, txn2, Duration::from_secs(5)).is_ok());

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
        now_ms: 0,
    };
    assert!(propose_cmd(leader_addr, None, 30, 4, zombie_txn, Duration::from_secs(5)).is_err());

    let pos = handles
        .iter()
        .position(|(id, _, _)| *id == leader_id)
        .expect("leader in handles");
    let (_, _, mut dead_handle) = handles.remove(pos);
    dead_handle.join();

    let remaining: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (new_leader_id, new_leader_addr) =
        wait_for_leader_auth(&remaining, None, Duration::from_secs(10));
    assert_ne!(new_leader_id, leader_id);

    let k1 = kv_get(new_leader_addr, "k1").expect("k1 missing");
    assert_eq!(k1.value.as_slice(), b"v1-updated".as_slice());
    assert_eq!(k1.version, 3);
    let k2 = kv_get(new_leader_addr, "k2").expect("k2 missing");
    assert_eq!(k2.value.as_slice(), b"v2".as_slice());
    assert_eq!(k2.version, 2);
    let lease = lease_get(new_leader_addr, "lock/alpha").expect("lease missing after failover");
    assert_eq!(lease.owner, Some(101));
    assert_eq!(lease.lease_epoch, 1);

    let expire = CnodeCommand::ExpireLeases {
        now_ms: lease_until_ms,
        down_out_grace_ms: 0,
    };
    let res = propose_cmd(new_leader_addr, None, 30, 5, expire, Duration::from_secs(5));
    assert!(matches!(res, Err((CODE_INVALID_REQ, _))));

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if lease_get(new_leader_addr, "lock/alpha").is_none() {
            break;
        }
        assert!(Instant::now() < deadline, "lease did not expire naturally");
        std::thread::sleep(Duration::from_millis(50));
    }

    let takeover = CnodeCommand::AcquireLease {
        key: "lock/alpha".to_string(),
        owner: 102,
        lease_until_ms: lease_until_ms + 10_000,
        now_ms: lease_until_ms,
        ttl_ms: 0,
    };
    assert!(propose_cmd(new_leader_addr, None, 31, 2, takeover, Duration::from_secs(5)).is_ok());
    let lease = lease_get(new_leader_addr, "lock/alpha").expect("lease missing after takeover");
    assert_eq!(lease.owner, Some(102));
    assert_eq!(lease.lease_epoch, 2);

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
        now_ms: 0,
    };
    assert!(propose_cmd(new_leader_addr, None, 30, 6, fenced_txn, Duration::from_secs(5)).is_err());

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
        now_ms: 0,
    };
    assert!(propose_cmd(new_leader_addr, None, 31, 3, fresh_txn, Duration::from_secs(5)).is_ok());
    let k1 = kv_get(new_leader_addr, "k1").expect("k1 missing after fresh txn");
    assert_eq!(k1.value.as_slice(), b"owner-102".as_slice());
    assert_eq!(k1.version, 4);

    for (_, _, mut h) in handles {
        h.join();
    }
}

#[test]
fn three_node_authenticated_cluster_rejects_unauth_and_wrong_token() {
    let token = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let wrong_token = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
    let (_dir, handles) = spawn_cluster(0xaaaa_bbbb_cccc_dddd, Some(token));
    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (_leader_id, leader_addr) =
        wait_for_leader_auth(&node_list, Some(token), Duration::from_secs(10));

    let propose_payload = ProposeEnvelope {
        client_id: 99,
        proposal_seq: 1,
        command: CnodeCommand::CreatePool {
            pool_id: 7,
            name: "auth-pool".to_string(),
            policy: test_pool_policy(),
            pg_count: 16,
        },
    }
    .to_capnp();
    let conf_payload = ConfChangeReq::AddVoter {
        id: 9,
        addr: "127.0.0.1:9999".to_string(),
    }
    .to_capnp();
    let get_map_payload = GetMapReq::default().to_capnp();

    for (label, tok) in [("unauth", None), ("wrong_token", Some(wrong_token))] {
        for (op_name, op, payload) in [
            ("OP_PROPOSE", OP_PROPOSE, propose_payload.as_slice()),
            ("OP_CONF_CHANGE", OP_CONF_CHANGE, conf_payload.as_slice()),
            ("OP_GET_MAP", OP_GET_MAP, get_map_payload.as_slice()),
            ("OP_RAFT_STEP", OP_RAFT_STEP, &[]),
        ] {
            let err = rpc_call_auth(leader_addr, tok, op, payload, Duration::from_millis(600))
                .expect_err(&format!("{label} must fail {op_name}"));
            assert!(
                matches!(err.0, ERR_TIMEOUT | ERR_HANDSHAKE_FAILED),
                "expected Frame::Hello rejection for {label} on {op_name}, got {err:?}"
            );
        }
    }

    // Matching token succeeds on OP_PROPOSE and OP_GET_MAP.
    let epoch = propose_cmd(
        leader_addr,
        Some(token),
        99,
        1,
        CnodeCommand::CreatePool {
            pool_id: 7,
            name: "auth-pool".to_string(),
            policy: test_pool_policy(),
            pg_count: 16,
        },
        Duration::from_secs(5),
    )
    .expect("authenticated OP_PROPOSE must succeed");
    assert!(epoch >= 1);

    let map = get_map_auth(leader_addr, Some(token));
    assert!(map.pools.contains_key(&7));

    for (_, _, mut h) in handles {
        h.join();
    }
}

#[test]
fn duplicate_propose_envelope_replays_original_epoch_across_failover() {
    let (_dir, mut handles) = spawn_cluster(0x5555_6666_7777_8888, None);
    let node_list: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (leader_id, leader_addr) =
        wait_for_leader_auth(&node_list, None, Duration::from_secs(10));

    let create_pool = CnodeCommand::CreatePool {
        pool_id: 42,
        name: "idem-pool".to_string(),
        policy: test_pool_policy(),
        pg_count: 16,
    };
    let pool_epoch = propose_cmd(
        leader_addr,
        None,
        500,
        1,
        create_pool.clone(),
        Duration::from_secs(5),
    )
    .expect("initial CreatePool");

    // Replaying the same (client_id, proposal_seq) returns the original epoch (no PoolExists).
    let replay_pool_epoch = propose_cmd(
        leader_addr,
        None,
        500,
        1,
        create_pool.clone(),
        Duration::from_secs(5),
    )
    .expect("replay CreatePool on same leader");
    assert_eq!(replay_pool_epoch, pool_epoch);

    let kv_txn = CnodeCommand::KvTxn {
        compares: vec![],
        ops: vec![KvOp::Put {
            key: "idem/k".to_string(),
            value: b"once".to_vec(),
            lease_key: None,
        }],
        now_ms: 0,
    };
    let kv_epoch = propose_cmd(
        leader_addr,
        None,
        500,
        2,
        kv_txn.clone(),
        Duration::from_secs(5),
    )
    .expect("initial KvTxn");
    let replay_kv_epoch = propose_cmd(
        leader_addr,
        None,
        500,
        2,
        kv_txn.clone(),
        Duration::from_secs(5),
    )
    .expect("replay KvTxn on same leader");
    assert_eq!(replay_kv_epoch, kv_epoch);
    assert_eq!(kv_get(leader_addr, "idem/k").expect("idem/k").version, 1);

    // Kill leader and replay both proposals against the new leader.
    let pos = handles
        .iter()
        .position(|(id, _, _)| *id == leader_id)
        .expect("leader in handles");
    let (_, _, mut dead_handle) = handles.remove(pos);
    dead_handle.join();

    let remaining: Vec<(u64, SocketAddr)> = handles.iter().map(|(id, a, _)| (*id, *a)).collect();
    let (new_leader_id, new_leader_addr) =
        wait_for_leader_auth(&remaining, None, Duration::from_secs(10));
    assert_ne!(new_leader_id, leader_id);

    let post_failover_pool_epoch = propose_cmd(
        new_leader_addr,
        None,
        500,
        1,
        create_pool,
        Duration::from_secs(5),
    )
    .expect("replay CreatePool after failover");
    assert_eq!(post_failover_pool_epoch, pool_epoch);

    let post_failover_kv_epoch = propose_cmd(
        new_leader_addr,
        None,
        500,
        2,
        kv_txn,
        Duration::from_secs(5),
    )
    .expect("replay KvTxn after failover");
    assert_eq!(post_failover_kv_epoch, kv_epoch);
    assert_eq!(
        kv_get(new_leader_addr, "idem/k").expect("idem/k").version,
        1,
        "KvTxn must not execute twice after failover replay"
    );

    for (_, _, mut h) in handles {
        h.join();
    }
}
