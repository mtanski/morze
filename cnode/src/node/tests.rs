use std::collections::BTreeMap;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::AtomicBool;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use morze_placement::DeviceClass;
use prost::Message as ProstMessage;
use raft::eraftpb::{ConfState, Message as RaftMessage, MessageType, Snapshot};
use ring::hmac;
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};
use shinkansen::transport::Budget;
use tempfile::TempDir;

use super::rpc::{paginate_kv, paginate_leases, prefix_range, IncomingReq, QueueHandler};
use super::snap::{
    encode_raft_snap_chunks, RaftSnapReassembler, MAX_SNAPSHOT_PACKED_BYTES,
    RAFT_SNAP_CHUNK_BYTES, RAFT_SNAP_CHUNK_HEADER_LEN, RAFT_SNAP_MAX_BYTES, RAFT_SNAP_MAX_CHUNKS,
    RAFT_SNAP_STALE_MS,
};
use super::{
    sign_raft_frame, CnodeConfig, CnodeCounters, CnodeServer, MAX_MAP_CHUNK_BYTES,
    RAFT_HMAC_TAG_LEN, RAFT_STEP_DIRECT_MAX_BYTES,
};
use crate::capnp_codec::{GetMapBody, GetMapReq, GetMapResp, KvListReq, LeaseListReq};
use crate::kv::{KvCompare, KvEntry, KvOp, LeaseRecord};
use crate::map::{
    ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain, PoolPolicy,
    ProtectionSpec,
};
use crate::raft_store::RedbRaftStorage;
use crate::state::ProposeEnvelope;
use crate::wire::{
    Anchor, AnchorPeer, CnodeStatus, OP_PROPOSE, OP_RAFT_SNAP_CHUNK, OP_RAFT_STEP, OP_STATUS,
};

const MAX_LIST_PAGE_BYTES: usize = 512 * 1024;

#[test]
fn prefix_range_matches_only_prefix_subset() {
    let mut map = BTreeMap::new();
    for (k, v) in [
        ("a/1", 1),
        ("a/2", 2),
        ("rnode/jobs", 10),
        ("rnode/jobs/1", 11),
        ("rnode/jobs/2", 12),
        ("rnode/leases/1", 20),
        ("z/last", 99),
    ] {
        map.insert(k.to_string(), v);
    }

    let got: Vec<(&str, i32)> = prefix_range(&map, "rnode/jobs/")
        .map(|(k, &v)| (k.as_str(), v))
        .collect();
    assert_eq!(got, vec![("rnode/jobs/1", 11), ("rnode/jobs/2", 12)]);

    let exact_and_children: Vec<(&str, i32)> = prefix_range(&map, "rnode/jobs")
        .map(|(k, &v)| (k.as_str(), v))
        .collect();
    assert_eq!(
        exact_and_children,
        vec![
            ("rnode/jobs", 10),
            ("rnode/jobs/1", 11),
            ("rnode/jobs/2", 12)
        ]
    );

    assert!(prefix_range(&map, "rnode/missing/").next().is_none());
    assert_eq!(prefix_range(&map, "").count(), map.len());
}

#[test]
fn corrupt_snapshot_fails_startup_with_invalid_data() {
    let dir = TempDir::new().unwrap();
    let data_path = dir.path().join("raft.redb");

    {
        let mut storage = RedbRaftStorage::open(&data_path).expect("open raft store");
        let mut snap = Snapshot::default();
        let meta = snap.mut_metadata();
        meta.index = 5;
        meta.term = 1;
        meta.conf_state = Some(ConfState {
            voters: vec![1],
            ..Default::default()
        });
        snap.data = b"not-a-valid-capnp-snapshot".to_vec();
        storage
            .persist_ready(None, &[], Some(&snap))
            .expect("persist corrupt snapshot");
    }

    let cfg = CnodeConfig::new(
        1,
        Anchor {
            cluster_uuid: 42,
            peers: vec![AnchorPeer {
                id: 1,
                addr: "127.0.0.1:0".to_string(),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        },
        data_path,
        "127.0.0.1:0".parse().unwrap(),
    );

    match CnodeServer::new(cfg) {
        Ok(_) => panic!("expected Err(InvalidData) on corrupt snapshot"),
        Err(err) => assert_eq!(err.kind(), io::ErrorKind::InvalidData),
    }
}

#[test]
fn get_map_epoch_cache_delta_and_large_chunked_sync() {
    let dir = TempDir::new().unwrap();
    let cfg = CnodeConfig::new(
        1,
        Anchor {
            cluster_uuid: 777,
            peers: vec![AnchorPeer {
                id: 1,
                addr: "127.0.0.1:0".to_string(),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        },
        dir.path().join("raft.redb"),
        "127.0.0.1:0".parse().unwrap(),
    );
    let mut srv = CnodeServer::new(cfg).expect("create CnodeServer");

    let apply_cmd = |srv: &mut CnodeServer, cmd: CnodeCommand| {
        let (_, d) = srv.state.apply_with_delta(cmd).expect("apply cmd");
        if let Some(delta) = d {
            srv.cached_map_valid = false;
            srv.record_map_delta(delta);
        }
    };

    let mk_dev = |id: u64| DeviceRecord {
        device_id: id,
        udp_port: 9000 + (id as u16 % 1000),
        caps: DriveCaps {
            device_class: DeviceClass::Nvme,
            alloc_unit_bytes: 4 * 1024 * 1024,
            lanes: 4,
        },
        shard_count: 8,
        capacity_bytes: 1024 * 1024 * 1024,
        used_bytes: 0,
        state: DeviceState::In,
        rdma: None,
    };

    apply_cmd(
        &mut srv,
        CnodeCommand::RegisterNode {
            node_id: 1,
            addr: "10.0.0.1:8000".to_string(),
            failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
            devices: vec![mk_dev(10)],
            lease_until_ms: 5000,
        },
    );
    let epoch1_map = srv.state.map.clone();

    apply_cmd(
        &mut srv,
        CnodeCommand::RegisterNode {
            node_id: 2,
            addr: "10.0.0.2:8000".to_string(),
            failure_domain: FailureDomain(vec![("rack".to_string(), "r2".to_string())]),
            devices: vec![mk_dev(20)],
            lease_until_ms: 5000,
        },
    );
    apply_cmd(
        &mut srv,
        CnodeCommand::SetDeviceState {
            node_id: 2,
            device_id: 20,
            state: DeviceState::Out,
        },
    );
    assert_eq!(srv.state.map.map_epoch, 3);

    let resp = GetMapResp::from_capnp(&srv.build_get_map_resp_bytes(&GetMapReq {
        since_epoch: 3,
        ..Default::default()
    }))
    .unwrap();
    assert_eq!(resp.body, GetMapBody::Unchanged);

    let resp = GetMapResp::from_capnp(&srv.build_get_map_resp_bytes(&GetMapReq {
        since_epoch: 1,
        ..Default::default()
    }))
    .unwrap();
    let mut patched = epoch1_map;
    match resp.body {
        GetMapBody::Deltas(deltas) => {
            assert_eq!(deltas.len(), 2);
            for d in &deltas {
                patched.apply_delta(d).unwrap();
            }
        }
        other => panic!("expected Deltas, got {other:?}"),
    }
    assert_eq!(patched, srv.state.map);

    let mut big_nodes = 0u64;
    let mut dev_id = 1000u64;
    for rack in 0..200u64 {
        let mut devs = Vec::with_capacity(100);
        for _ in 0..100 {
            devs.push(mk_dev(dev_id));
            dev_id += 1;
        }
        big_nodes += 1;
        let _ = srv.state.apply(CnodeCommand::RegisterNode {
            node_id: 100 + big_nodes,
            addr: format!("10.1.{rack}.1:8000"),
            failure_domain: FailureDomain(vec![("rack".to_string(), format!("r{rack}"))]),
            devices: devs,
            lease_until_ms: 99_999,
        });
    }
    srv.cached_map_valid = false;
    let expected_epoch = srv.state.map.map_epoch;
    let raw_len = srv.cached_map_bytes().len();
    assert!(raw_len > 1024 * 1024);

    let mut assembled = Vec::with_capacity(raw_len);
    let mut offset = 0u32;
    let mut chunks_seen = 0usize;
    loop {
        let resp_bytes = srv.build_get_map_resp_bytes(&GetMapReq {
            since_epoch: 0,
            chunk_offset: offset,
            max_chunk_bytes: 0,
            expected_epoch: if offset == 0 { 0 } else { expected_epoch },
        });
        let resp = GetMapResp::from_capnp(&resp_bytes).unwrap();
        match resp.body {
            GetMapBody::Chunk {
                offset: got_off,
                total_bytes,
                has_more,
                data,
            } => {
                assert_eq!(got_off, offset);
                assert_eq!(total_bytes as usize, raw_len);
                assert!(data.len() <= MAX_MAP_CHUNK_BYTES);
                offset += data.len() as u32;
                assembled.extend_from_slice(&data);
                chunks_seen += 1;
                if !has_more {
                    break;
                }
            }
            other => panic!("expected Chunk, got {other:?}"),
        }
    }
    assert!(chunks_seen >= 2);
    let decoded = ClusterMap::from_capnp(&assembled).expect("decode reassembled ClusterMap");
    assert_eq!(decoded.map_epoch, expected_epoch);
    assert_eq!(decoded.nodes.len(), srv.state.map.nodes.len());

    let reset_resp = GetMapResp::from_capnp(&srv.build_get_map_resp_bytes(&GetMapReq {
        since_epoch: 0,
        chunk_offset: 512 * 1024,
        max_chunk_bytes: 0,
        expected_epoch: expected_epoch - 1,
    }))
    .unwrap();
    match reset_resp.body {
        GetMapBody::Chunk { offset, .. } => assert_eq!(offset, 0),
        other => panic!("expected reset Chunk at offset 0, got {other:?}"),
    }
}

#[test]
fn paginate_kv_and_leases_respect_limit_and_byte_budget() {
    let mut kv = BTreeMap::new();
    for i in 0..10 {
        kv.insert(
            format!("job/{i:02}"),
            KvEntry {
                value: vec![i as u8; 8],
                version: i + 1,
                lease_key: None,
            },
        );
    }
    kv.insert(
        "other/1".to_string(),
        KvEntry {
            value: vec![99],
            version: 1,
            lease_key: None,
        },
    );

    let mut collected = Vec::new();
    let mut cursor = String::new();
    let mut pages = 0;
    loop {
        let resp = paginate_kv(
            &kv,
            &KvListReq {
                prefix: "job/".to_string(),
                cursor: cursor.clone(),
                limit: 3,
            },
        );
        pages += 1;
        collected.extend(resp.entries);
        if !resp.has_more {
            assert!(resp.next_cursor.is_empty());
            break;
        }
        cursor = resp.next_cursor;
    }
    assert_eq!(pages, 4);
    assert_eq!(collected.len(), 10);

    let mut big_kv = BTreeMap::new();
    for i in 0..20 {
        big_kv.insert(
            format!("blob/{i:02}"),
            KvEntry {
                value: vec![i as u8; 100 * 1024],
                version: 1,
                lease_key: None,
            },
        );
    }
    let mut blob_count = 0;
    let mut cursor = String::new();
    let mut big_pages = 0;
    loop {
        let resp = paginate_kv(
            &big_kv,
            &KvListReq {
                prefix: "blob/".to_string(),
                cursor: cursor.clone(),
                limit: 0,
            },
        );
        assert!(resp.to_capnp().len() <= MAX_LIST_PAGE_BYTES);
        big_pages += 1;
        blob_count += resp.entries.len();
        if !resp.has_more {
            break;
        }
        cursor = resp.next_cursor;
    }
    assert_eq!(blob_count, 20);
    assert!(big_pages >= 4);

    let mut leases = BTreeMap::new();
    for i in 0..7 {
        let key = format!("lease/{i:02}");
        leases.insert(
            key.clone(),
            LeaseRecord {
                key,
                owner: Some(i),
                lease_epoch: 1,
                lease_until_ms: 99_999,
            },
        );
    }
    let mut got_leases = Vec::new();
    let mut cursor = String::new();
    let mut lease_pages = 0;
    loop {
        let resp = paginate_leases(
            &leases,
            &LeaseListReq {
                prefix: "lease/".to_string(),
                cursor: cursor.clone(),
                limit: 3,
            },
            1_000,
        );
        lease_pages += 1;
        got_leases.extend(resp.records);
        if !resp.has_more {
            break;
        }
        cursor = resp.next_cursor;
    }
    assert_eq!(lease_pages, 3);
    assert_eq!(got_leases.len(), 7);
}

#[test]
fn raft_snapshot_chunking_and_reassembly_roundtrip() {
    let mut msg = RaftMessage::default();
    msg.set_msg_type(MessageType::MsgSnapshot);
    msg.from = 1;
    msg.to = 2;
    msg.term = 5;
    let mut snap = Snapshot::default();
    snap.mut_metadata().index = 1234;
    snap.mut_metadata().term = 5;
    snap.data = vec![0xABu8; 1600 * 1024];
    msg.set_snapshot(snap);

    let encoded = msg.encode_to_vec();
    let chunks = encode_raft_snap_chunks(1, 77, &encoded);
    assert!(chunks.len() >= 4);

    let mut reassembler = RaftSnapReassembler::new();
    let mut out = None;
    for chunk in chunks.iter().rev() {
        if let Some(res) = reassembler.ingest(10, chunk, 1000, |id| id == 1) {
            out = Some(res);
        }
    }
    let (from_id, assembled) = out.expect("reassembled snapshot");
    assert_eq!(from_id, 1);
    assert_eq!(assembled, encoded);

    let partial = encode_raft_snap_chunks(1, 78, &encoded);
    assert!(reassembler.ingest(10, &partial[0], 2000, |id| id == 1).is_none());
    reassembler.evict_stale(2000 + RAFT_SNAP_STALE_MS + 1);
    assert!(reassembler.ingest(10, &partial[1], 2000 + RAFT_SNAP_STALE_MS + 2, |id| id == 1).is_none());
}

#[test]
fn raft_snap_reassembler_rejects_unknown_and_oversized() {
    let make_frame = |from_id: u64, tid: u64, total_chunks: u32, total_bytes: u32| {
        let mut f = vec![0u8; RAFT_SNAP_CHUNK_HEADER_LEN + 1];
        f[0..8].copy_from_slice(&from_id.to_le_bytes());
        f[8..16].copy_from_slice(&tid.to_le_bytes());
        f[16..20].copy_from_slice(&0u32.to_le_bytes());
        f[20..24].copy_from_slice(&total_chunks.to_le_bytes());
        f[24..28].copy_from_slice(&total_bytes.to_le_bytes());
        f[28..32].copy_from_slice(&1u32.to_le_bytes());
        f
    };

    let mut reassembler = RaftSnapReassembler::new();
    let legit_total = (RAFT_SNAP_CHUNK_BYTES + 4) as u32;
    let mut legit = vec![0u8; RAFT_SNAP_CHUNK_HEADER_LEN + RAFT_SNAP_CHUNK_BYTES];
    legit[0..8].copy_from_slice(&1u64.to_le_bytes());
    legit[8..16].copy_from_slice(&100u64.to_le_bytes());
    legit[16..20].copy_from_slice(&0u32.to_le_bytes());
    legit[20..24].copy_from_slice(&2u32.to_le_bytes());
    legit[24..28].copy_from_slice(&legit_total.to_le_bytes());
    legit[28..32].copy_from_slice(&(RAFT_SNAP_CHUNK_BYTES as u32).to_le_bytes());
    assert!(reassembler.ingest(10, &legit, 1000, |id| id == 1).is_none());

    assert!(reassembler.ingest(10, &make_frame(99, 200, 1, 16), 1001, |id| id == 1).is_none());
    assert!(reassembler.ingest(10, &make_frame(1, 201, 1, 0), 1002, |id| id == 1).is_none());
    assert!(reassembler
        .ingest(10, &make_frame(1, 202, 1, (RAFT_SNAP_MAX_BYTES + 1) as u32), 1003, |id| id == 1)
        .is_none());
    assert!(reassembler
        .ingest(10, &make_frame(1, 203, RAFT_SNAP_MAX_CHUNKS + 1, 16), 1004, |id| id == 1)
        .is_none());
}

#[test]
fn max_snapshot_packed_bytes_guard_matches_reader_limit() {
    assert_eq!(MAX_SNAPSHOT_PACKED_BYTES, 32 * 1024 * 1024);
    assert_eq!(RAFT_SNAP_MAX_BYTES, MAX_SNAPSHOT_PACKED_BYTES + 1024 * 1024);
    assert_eq!(
        morze_cnode_proto::capnp_codec::PACKED_READER_OPTIONS.traversal_limit_in_words,
        Some(4 * 1024 * 1024)
    );
}

#[test]
fn queue_handler_counts_inbound_drops_when_channel_full() {
    let counters = Arc::new(CnodeCounters::new(None));
    let (tx, _rx) = mpsc::sync_channel::<IncomingReq>(4096);
    let mut handler = QueueHandler {
        op: OP_STATUS,
        name: "status",
        tx,
        counters: Arc::clone(&counters),
    };
    let req = Request {
        peer_key: 1,
        request_id: 1,
        op: OP_STATUS,
        flags: 0,
        tenant: 0,
        epoch: 0,
        deadline_ms: 0,
        payload: &[],
        segments: None,
    };
    let mut pending = 0usize;
    let mut busy = 0usize;
    for _ in 0..4200 {
        match handler.handle(&req) {
            HandlerOutcome::Pending => pending += 1,
            HandlerOutcome::Reply(reply) => {
                assert_eq!(reply.code(), CODE_OVERLOADED);
                busy += 1;
            }
            _ => panic!("unexpected handler outcome"),
        }
    }
    assert_eq!(pending, 4096);
    assert_eq!(busy, 104);
    assert_eq!(counters.raft_inbound_queue_drops_total(), 104);
}

#[test]
fn queue_handler_raft_ops_return_overloaded_and_count_drops() {
    for op in [OP_RAFT_STEP, OP_RAFT_SNAP_CHUNK] {
        let counters = Arc::new(CnodeCounters::new(None));
        let (tx, _rx) = mpsc::sync_channel::<IncomingReq>(1);
        let mut handler = QueueHandler {
            op,
            name: "raft",
            tx,
            counters: Arc::clone(&counters),
        };
        let req = Request {
            peer_key: 42,
            request_id: 1,
            op,
            flags: 0,
            tenant: 0,
            epoch: 0,
            deadline_ms: 0,
            payload: &[],
            segments: None,
        };
        assert!(matches!(handler.handle(&req), HandlerOutcome::Reply(r) if r.code() == 0));
        match handler.handle(&req) {
            HandlerOutcome::Reply(reply) => assert_eq!(reply.code(), CODE_OVERLOADED),
            _ => panic!("expected CODE_OVERLOADED when channel full for op {op:#x}"),
        }
        assert_eq!(counters.raft_inbound_queue_drops_total(), 1);
    }
}

#[test]
fn unknown_peer_and_malformed_raft_step_increment_counters() {
    let dir = TempDir::new().unwrap();
    let cfg = CnodeConfig::new(
        1,
        Anchor {
            cluster_uuid: 99,
            peers: vec![
                AnchorPeer {
                    id: 1,
                    addr: "127.0.0.1:0".to_string(),
                    raft_secret: None,
                },
                AnchorPeer {
                    id: 2,
                    addr: "127.0.0.1:9992".to_string(),
                    raft_secret: None,
                },
            ],
            auth_token: None,
            raft_token: None,
        },
        dir.path().join("raft.redb"),
        "127.0.0.1:0".parse().unwrap(),
    );
    let mut srv = CnodeServer::new(cfg).expect("create CnodeServer");
    let counters = srv.counters();

    // Malformed OP_RAFT_STEP bytes with a valid known-peer 8-byte sender header.
    let (tx, rx) = mpsc::sync_channel(8);
    srv.incoming_rx = rx;
    let mut bad = Vec::from(2u64.to_le_bytes());
    bad.extend_from_slice(&[0xFF, 0xFF, 0xFF]);
    tx.send(IncomingReq::RaftStep {
        peer_key: 0,
        payload: bad,
    })
    .unwrap();

    // Unknown peer id.
    let mut unknown = RaftMessage::default();
    unknown.set_msg_type(MessageType::MsgHeartbeat);
    unknown.from = 999;
    unknown.to = 1;
    let unknown_bytes = unknown.encode_to_vec();
    let mut unknown_frame = Vec::with_capacity(8 + unknown_bytes.len());
    unknown_frame.extend_from_slice(&999u64.to_le_bytes());
    unknown_frame.extend_from_slice(&unknown_bytes);
    tx.send(IncomingReq::RaftStep {
        peer_key: 0,
        payload: unknown_frame,
    })
    .unwrap();

    // Spoofed self peer id.
    let mut spoof_self = RaftMessage::default();
    spoof_self.set_msg_type(MessageType::MsgHeartbeat);
    spoof_self.from = 1;
    spoof_self.to = 1;
    let spoof_bytes = spoof_self.encode_to_vec();
    let mut spoof_frame = Vec::with_capacity(8 + spoof_bytes.len());
    spoof_frame.extend_from_slice(&1u64.to_le_bytes());
    spoof_frame.extend_from_slice(&spoof_bytes);
    tx.send(IncomingReq::RaftStep {
        peer_key: 0,
        payload: spoof_frame,
    })
    .unwrap();

    assert!(srv.handle_incoming(1000));
    assert_eq!(counters.raft_step_decode_errors_total(), 1);
    assert_eq!(counters.raft_unknown_peer_drops_total(), 2);
}

#[test]
fn fatal_storage_error_causes_run_to_return_err() {
    let dir = TempDir::new().unwrap();
    let cfg = CnodeConfig::new(
        1,
        Anchor {
            cluster_uuid: 123,
            peers: vec![AnchorPeer {
                id: 1,
                addr: "127.0.0.1:0".to_string(),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        },
        dir.path().join("raft.redb"),
        "127.0.0.1:0".parse().unwrap(),
    );
    let mut srv = CnodeServer::new(cfg).expect("create CnodeServer");
    srv.set_fatal(1000, "simulated redb write failure".to_string());
    let stop = Arc::new(AtomicBool::new(false));
    let err = srv
        .run(stop)
        .expect_err("CnodeServer::run must return Err on fatal storage error");
    assert!(
        err.to_string().contains("simulated redb write failure"),
        "unexpected err: {err}"
    );
}

#[test]
fn acquire_lease_clamps_client_now_ms_and_rejects_steal() {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind cnode port");
    let addr = sock.local_addr().unwrap();
    drop(sock);
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let anchor = Anchor {
        cluster_uuid: 55,
        peers: vec![AnchorPeer {
            id: 1,
            addr: addr.to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut server = CnodeServer::spawn(CnodeConfig::new(
        1,
        anchor,
        dir.path().join("cnode-1.redb"),
        addr,
    ))
    .expect("spawn CnodeServer");

    let rpc_call = |op: u8, payload: &[u8]| -> Result<Vec<u8>, String> {
        let local: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let bearer = BatchIoUring::bind(local, 65_507).map_err(|e| e.to_string())?;
        let mut client = Session::client(bearer, Budget::new(8, 65_507), addr);
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut req_id: Option<u64> = None;
        while Instant::now() < deadline {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            if req_id.is_none() {
                if let Ok(id) = client.submit_small(op, 0, 0, payload, 5_000, now_ms, false) {
                    req_id = Some(id);
                }
            }
            for ev in client.poll(now_ms) {
                match ev {
                    Event::Completed {
                        request_id, reply, ..
                    } if Some(request_id) == req_id => match reply {
                        Reply::Ok { body } => return Ok(body.to_vec()),
                        Reply::Err { code, message } => {
                            return Err(format!("rpc err code={code}: {message}"))
                        }
                        _ => return Err("unexpected reply".to_string()),
                    },
                    Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                        return Err("rpc timeout".to_string());
                    }
                    Event::HandshakeFailed { reason } => {
                        return Err(format!("handshake failed: {reason:?}"));
                    }
                    _ => {}
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Err("rpc timeout".to_string())
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let acq = ProposeEnvelope {
            client_id: 1,
            proposal_seq: 1,
            command: CnodeCommand::AcquireLease {
                key: "lock/adv".to_string(),
                owner: 101,
                lease_until_ms: now.saturating_add(5_000),
                now_ms: now,
                ttl_ms: 0,
            },
        };
        match rpc_call(OP_PROPOSE, &acq.to_capnp()) {
            Ok(_) => break,
            Err(e) => {
                assert!(Instant::now() < deadline, "initial AcquireLease failed: {e}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }

    let steal = ProposeEnvelope {
        client_id: 2,
        proposal_seq: 1,
        command: CnodeCommand::AcquireLease {
            key: "lock/adv".to_string(),
            owner: 202,
            lease_until_ms: u64::MAX,
            now_ms: u64::MAX,
            ttl_ms: 0,
        },
    };
    let _ = rpc_call(OP_PROPOSE, &steal.to_capnp())
        .expect_err("AcquireLease with now_ms=u64::MAX must not steal active lease");

    // RenewLease with spoofed client now_ms=u64::MAX still succeeds because leader stamps now_ms.
    let renew = ProposeEnvelope {
        client_id: 1,
        proposal_seq: 2,
        command: CnodeCommand::RenewLease {
            key: "lock/adv".to_string(),
            owner: 101,
            expected_epoch: 1,
            lease_until_ms: now.saturating_add(10_000),
            now_ms: u64::MAX,
            ttl_ms: 0,
        },
    };
    rpc_call(OP_PROPOSE, &renew.to_capnp())
        .expect("RenewLease with spoofed now_ms=u64::MAX must use leader now_ms");

    // RenewLease with empty key is rejected.
    let bad_renew = ProposeEnvelope {
        client_id: 1,
        proposal_seq: 3,
        command: CnodeCommand::RenewLease {
            key: String::new(),
            owner: 101,
            expected_epoch: 1,
            lease_until_ms: now.saturating_add(10_000),
            now_ms: now,
            ttl_ms: 0,
        },
    };
    let _ = rpc_call(OP_PROPOSE, &bad_renew.to_capnp())
        .expect_err("RenewLease with empty key must be rejected");

    // KvTxn with spoofed now_ms=u64::MAX still succeeds because leader stamps now_ms.
    let txn_ok = ProposeEnvelope {
        client_id: 1,
        proposal_seq: 4,
        command: CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: "lock/adv".to_string(),
                epoch: 1,
            }],
            ops: vec![KvOp::Put {
                key: "k/adv".to_string(),
                value: b"stamped".to_vec(),
                lease_key: Some("lock/adv".to_string()),
            }],
            now_ms: u64::MAX,
        },
    };
    rpc_call(OP_PROPOSE, &txn_ok.to_capnp())
        .expect("KvTxn with spoofed now_ms=u64::MAX must use leader now_ms");

    // Acquire a short-lived lease and wait for natural expiry to verify authoritative server-side
    // expiry on LeaseGet and LeaseList, plus RenewLease/KvTxn rejection with spoofed now_ms=0.
    let short_until = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64)
        .saturating_add(200);
    let short_acq = ProposeEnvelope {
        client_id: 3,
        proposal_seq: 1,
        command: CnodeCommand::AcquireLease {
            key: "lock/short".to_string(),
            owner: 303,
            lease_until_ms: short_until,
            now_ms: 0,
            ttl_ms: 0,
        },
    };
    rpc_call(OP_PROPOSE, &short_acq.to_capnp()).expect("short AcquireLease");
    std::thread::sleep(Duration::from_millis(300));

    let lg_bytes = rpc_call(
        crate::wire::OP_LEASE_GET,
        &crate::capnp_codec::LeaseGetReq {
            key: "lock/short".to_string(),
        }
        .to_capnp(),
    )
    .expect("LeaseGet");
    let lg_resp = crate::capnp_codec::LeaseGetResp::from_capnp(&lg_bytes).expect("decode LeaseGetResp");
    if let Some(rec) = lg_resp.record {
        assert_eq!(rec.owner, None, "expired LeaseGet must clear owner");
        assert_eq!(rec.lease_epoch, 2);
        assert_eq!(rec.lease_until_ms, short_until);
    }

    let ll_bytes = rpc_call(
        crate::wire::OP_LEASE_LIST,
        &LeaseListReq {
            prefix: "lock/short".to_string(),
            cursor: String::new(),
            limit: 10,
        }
        .to_capnp(),
    )
    .expect("LeaseList");
    let ll_resp = crate::capnp_codec::LeaseListResp::from_capnp(&ll_bytes).expect("decode LeaseListResp");
    for rec in ll_resp.records {
        assert_eq!(rec.owner, None, "expired LeaseList must clear owner");
        assert_eq!(rec.lease_epoch, 2);
        assert_eq!(rec.lease_until_ms, short_until);
    }

    // Spoofed now_ms=0 on RenewLease and KvTxn must NOT resurrect the expired lease.
    let expired_renew = ProposeEnvelope {
        client_id: 3,
        proposal_seq: 2,
        command: CnodeCommand::RenewLease {
            key: "lock/short".to_string(),
            owner: 303,
            expected_epoch: 2,
            lease_until_ms: short_until.saturating_add(5_000),
            now_ms: 0,
            ttl_ms: 0,
        },
    };
    let _ = rpc_call(OP_PROPOSE, &expired_renew.to_capnp())
        .expect_err("expired RenewLease with spoofed now_ms=0 must fail");

    let expired_txn = ProposeEnvelope {
        client_id: 3,
        proposal_seq: 3,
        command: CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: "lock/short".to_string(),
                epoch: 2,
            }],
            ops: vec![KvOp::Put {
                key: "k/short".to_string(),
                value: b"zombie".to_vec(),
                lease_key: Some("lock/short".to_string()),
            }],
            now_ms: 0,
        },
    };
    let _ = rpc_call(OP_PROPOSE, &expired_txn.to_capnp())
        .expect_err("expired KvTxn with spoofed now_ms=0 must fail");

    // Relative ttl_ms on AcquireLease and RenewLease with zero client clock fields.
    let before_rel = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let rel_acq = ProposeEnvelope {
        client_id: 4,
        proposal_seq: 1,
        command: CnodeCommand::AcquireLease {
            key: "lock/rel".to_string(),
            owner: 404,
            lease_until_ms: 0,
            now_ms: 0,
            ttl_ms: 5_000,
        },
    };
    rpc_call(OP_PROPOSE, &rel_acq.to_capnp())
        .expect("AcquireLease with ttl_ms > 0, lease_until_ms=0, now_ms=0 must succeed");
    let rel_get = rpc_call(
        crate::wire::OP_LEASE_GET,
        &crate::capnp_codec::LeaseGetReq {
            key: "lock/rel".to_string(),
        }
        .to_capnp(),
    )
    .expect("LeaseGet lock/rel after acquire");
    let rel_rec = crate::capnp_codec::LeaseGetResp::from_capnp(&rel_get)
        .expect("decode LeaseGetResp")
        .record
        .expect("lock/rel record present");
    assert_eq!(rel_rec.owner, Some(404));
    assert!(
        rel_rec.lease_until_ms > before_rel,
        "AcquireLease with ttl_ms must set lease_until_ms ({}) > cnode now_ms ({})",
        rel_rec.lease_until_ms,
        before_rel
    );

    let rel_renew = ProposeEnvelope {
        client_id: 4,
        proposal_seq: 2,
        command: CnodeCommand::RenewLease {
            key: "lock/rel".to_string(),
            owner: 404,
            expected_epoch: rel_rec.lease_epoch,
            lease_until_ms: 0,
            now_ms: 0,
            ttl_ms: 15_000,
        },
    };
    rpc_call(OP_PROPOSE, &rel_renew.to_capnp())
        .expect("RenewLease with ttl_ms > 0, lease_until_ms=0, now_ms=0 must succeed");
    let rel_get2 = rpc_call(
        crate::wire::OP_LEASE_GET,
        &crate::capnp_codec::LeaseGetReq {
            key: "lock/rel".to_string(),
        }
        .to_capnp(),
    )
    .expect("LeaseGet lock/rel after renew");
    let rel_rec2 = crate::capnp_codec::LeaseGetResp::from_capnp(&rel_get2)
        .expect("decode LeaseGetResp")
        .record
        .expect("lock/rel record present after renew");
    assert_eq!(rel_rec2.owner, Some(404));
    assert_eq!(rel_rec2.lease_epoch, rel_rec.lease_epoch);
    assert!(
        rel_rec2.lease_until_ms > rel_rec.lease_until_ms,
        "RenewLease with longer ttl_ms must extend lease_until_ms ({}) > {}",
        rel_rec2.lease_until_ms,
        rel_rec.lease_until_ms
    );

    server.join();
}

#[test]
fn kv_compare_lease_epoch_eq_rejects_unowned_lease() {
    let mut map = ClusterMap::new(1);
    let txn = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: "lock/never-acquired".to_string(),
            epoch: 1,
        }],
        ops: vec![KvOp::Put {
            key: "k1".to_string(),
            value: b"v1".to_vec(),
            lease_key: None,
        }],
        now_ms: 0,
    };
    assert!(map.apply(txn).is_err());
}

fn free_udp_addr() -> SocketAddr {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral udp port");
    let addr = sock.local_addr().expect("local_addr");
    drop(sock);
    addr
}

fn rpc_send_once(
    target: SocketAddr,
    auth_token: Option<&str>,
    op: u8,
    payload: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    let local: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let bearer = BatchIoUring::bind(local, 65_507).map_err(|e| e.to_string())?;
    let mut client = Session::client(bearer, Budget::new(8, 65_507), target);
    client.set_auth_token(auth_token.map(|t| t.as_bytes().to_vec()));
    let deadline = Instant::now() + timeout;
    let mut req_id: Option<u64> = None;
    while Instant::now() < deadline {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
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
                    Reply::Err { code, message } => {
                        return Err(format!("rpc err code={code}: {message}"))
                    }
                    _ => return Err("unexpected reply".to_string()),
                },
                Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                    return Err("rpc timeout".to_string());
                }
                Event::HandshakeFailed { reason } => {
                    return Err(format!("handshake failed: {reason:?}"));
                }
                _ => {}
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Err("rpc timeout".to_string())
}

#[test]
fn raft_step_and_snap_chunk_reject_auth_token_only_client() {
    let auth_tok = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let raft_tok = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let auth_key = hmac::Key::new(hmac::HMAC_SHA256, auth_tok.as_bytes());
    let raft_key = hmac::Key::new(hmac::HMAC_SHA256, raft_tok.as_bytes());

    let dir = TempDir::new().unwrap();
    let cfg = CnodeConfig::new(
        1,
        Anchor {
            cluster_uuid: 0x1010,
            peers: vec![
                AnchorPeer {
                    id: 1,
                    addr: "127.0.0.1:0".to_string(),
                    raft_secret: None,
                },
                AnchorPeer {
                    id: 2,
                    addr: "127.0.0.1:9992".to_string(),
                    raft_secret: None,
                },
            ],
            auth_token: Some(auth_tok.to_string()),
            raft_token: Some(raft_tok.to_string()),
        },
        dir.path().join("raft.redb"),
        "127.0.0.1:0".parse().unwrap(),
    );
    let mut srv = CnodeServer::new(cfg).expect("create CnodeServer");
    let counters = srv.counters();
    let (tx, rx) = mpsc::sync_channel(16);
    srv.incoming_rx = rx;

    let mut hb = RaftMessage::default();
    hb.set_msg_type(MessageType::MsgHeartbeat);
    hb.from = 2;
    hb.to = 1;
    hb.term = 1;
    let hb_body = hb.encode_to_vec();

    // Forged OP_RAFT_STEP signed with client auth_token instead of raft_token.
    let mut hb_frame = Vec::with_capacity(8 + hb_body.len());
    hb_frame.extend_from_slice(&2u64.to_le_bytes());
    hb_frame.extend_from_slice(&hb_body);
    tx.send(IncomingReq::RaftStep {
        peer_key: 10,
        payload: sign_raft_frame(&auth_key, 2, OP_RAFT_STEP, &hb_frame),
    })
    .unwrap();
    // Unsigned OP_RAFT_STEP.
    tx.send(IncomingReq::RaftStep {
        peer_key: 10,
        payload: hb_frame.clone(),
    })
    .unwrap();
    // Truncated HMAC tag (< 32 bytes).
    tx.send(IncomingReq::RaftStep {
        peer_key: 10,
        payload: vec![0u8; RAFT_HMAC_TAG_LEN - 1],
    })
    .unwrap();
    // Cross-op replay: signed for OP_RAFT_SNAP_CHUNK instead of OP_RAFT_STEP.
    tx.send(IncomingReq::RaftStep {
        peer_key: 10,
        payload: sign_raft_frame(&raft_key, 2, OP_RAFT_SNAP_CHUNK, &hb_frame),
    })
    .unwrap();

    let mut snap_msg = RaftMessage::default();
    snap_msg.set_msg_type(MessageType::MsgSnapshot);
    snap_msg.from = 2;
    snap_msg.to = 1;
    snap_msg.term = 1;
    snap_msg.mut_snapshot().mut_metadata().index = 1;
    snap_msg.mut_snapshot().mut_metadata().term = 1;
    snap_msg.mut_snapshot().data = vec![0xCDu8; RAFT_SNAP_CHUNK_BYTES + 64];
    let snap_chunks = encode_raft_snap_chunks(2, 42, &snap_msg.encode_to_vec());
    assert!(snap_chunks.len() >= 2);

    // Forged OP_RAFT_SNAP_CHUNK signed with client auth_token must not enter snap_reassembler.
    tx.send(IncomingReq::RaftSnapChunk {
        peer_key: 10,
        payload: sign_raft_frame(&auth_key, 2, OP_RAFT_SNAP_CHUNK, &snap_chunks[0]),
    })
    .unwrap();
    // Unsigned OP_RAFT_SNAP_CHUNK must not enter snap_reassembler.
    tx.send(IncomingReq::RaftSnapChunk {
        peer_key: 10,
        payload: snap_chunks[0].clone(),
    })
    .unwrap();

    assert!(srv.handle_incoming(1_000));
    assert_eq!(counters.raft_unknown_peer_drops_total(), 6);
    assert_eq!(srv.snap_reassembler.inflight_len(), 0);

    // Properly signed OP_RAFT_SNAP_CHUNK chunk passes auth and enters snap_reassembler.
    tx.send(IncomingReq::RaftSnapChunk {
        peer_key: 10,
        payload: sign_raft_frame(&raft_key, 2, OP_RAFT_SNAP_CHUNK, &snap_chunks[0]),
    })
    .unwrap();
    assert!(srv.handle_incoming(1_001));
    assert_eq!(counters.raft_unknown_peer_drops_total(), 6);
    assert_eq!(srv.snap_reassembler.inflight_len(), 1);
}

#[test]
fn per_peer_raft_secrets_prevent_impersonation() {
    let s1 = "1111111111111111111111111111111111111111111111111111111111111111";
    let s2 = "2222222222222222222222222222222222222222222222222222222222222222";
    let s3 = "3333333333333333333333333333333333333333333333333333333333333333";
    let key2 = hmac::Key::new(hmac::HMAC_SHA256, s2.as_bytes());

    let dir = TempDir::new().unwrap();
    let cfg = CnodeConfig::new(
        1,
        Anchor {
            cluster_uuid: 0x2020,
            peers: vec![
                AnchorPeer {
                    id: 1,
                    addr: "127.0.0.1:0".to_string(),
                    raft_secret: Some(s1.to_string()),
                },
                AnchorPeer {
                    id: 2,
                    addr: "127.0.0.1:9992".to_string(),
                    raft_secret: Some(s2.to_string()),
                },
                AnchorPeer {
                    id: 3,
                    addr: "127.0.0.1:9993".to_string(),
                    raft_secret: Some(s3.to_string()),
                },
            ],
            auth_token: None,
            raft_token: None,
        },
        dir.path().join("raft.redb"),
        "127.0.0.1:0".parse().unwrap(),
    );
    let mut srv = CnodeServer::new(cfg).expect("create CnodeServer");
    let counters = srv.counters();
    let (tx, rx) = mpsc::sync_channel(16);
    srv.incoming_rx = rx;

    // Peer 2 tries to impersonate peer 3 on OP_RAFT_STEP using peer 2's secret.
    let mut forged = RaftMessage::default();
    forged.set_msg_type(MessageType::MsgHeartbeat);
    forged.from = 3;
    forged.to = 1;
    forged.term = 1;
    let forged_bytes = forged.encode_to_vec();
    let mut forged_body = Vec::with_capacity(8 + forged_bytes.len());
    forged_body.extend_from_slice(&3u64.to_le_bytes());
    forged_body.extend_from_slice(&forged_bytes);
    tx.send(IncomingReq::RaftStep {
        peer_key: 20,
        payload: sign_raft_frame(&key2, 3, OP_RAFT_STEP, &forged_body),
    })
    .unwrap();

    // Peer 2 tries to impersonate peer 3 on OP_RAFT_SNAP_CHUNK using peer 2's secret.
    let chunks = encode_raft_snap_chunks(3, 99, &vec![0xEFu8; RAFT_SNAP_CHUNK_BYTES + 16]);
    tx.send(IncomingReq::RaftSnapChunk {
        peer_key: 20,
        payload: sign_raft_frame(&key2, 3, OP_RAFT_SNAP_CHUNK, &chunks[0]),
    })
    .unwrap();

    assert!(srv.handle_incoming(1_000));
    assert_eq!(counters.raft_unknown_peer_drops_total(), 2);
    assert_eq!(srv.snap_reassembler.inflight_len(), 0);

    // Peer 2 sending a legitimate OP_RAFT_STEP claiming from=2 signed with s2 is accepted.
    let mut legit = RaftMessage::default();
    legit.set_msg_type(MessageType::MsgHeartbeat);
    legit.from = 2;
    legit.to = 1;
    legit.term = 1;
    let legit_bytes = legit.encode_to_vec();
    let mut legit_body = Vec::with_capacity(8 + legit_bytes.len());
    legit_body.extend_from_slice(&2u64.to_le_bytes());
    legit_body.extend_from_slice(&legit_bytes);
    tx.send(IncomingReq::RaftStep {
        peer_key: 20,
        payload: sign_raft_frame(&key2, 2, OP_RAFT_STEP, &legit_body),
    })
    .unwrap();

    assert!(srv.handle_incoming(1_001));
    assert_eq!(counters.raft_unknown_peer_drops_total(), 2);
    assert_eq!(counters.raft_step_decode_errors_total(), 0);
}

#[test]
fn three_node_cluster_with_raft_token_and_per_peer_secrets_elects_replicates_and_handles_snap_chunks()
{
    let auth_tok = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let raft_tok = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let secrets = [
        "1111111111111111111111111111111111111111111111111111111111111111",
        "2222222222222222222222222222222222222222222222222222222222222222",
        "3333333333333333333333333333333333333333333333333333333333333333",
    ];
    let dir = TempDir::new().unwrap();
    let addrs: Vec<(u64, SocketAddr)> = (1..=3).map(|id| (id, free_udp_addr())).collect();
    let anchor = Anchor {
        cluster_uuid: 0x3030,
        peers: addrs
            .iter()
            .zip(secrets.iter())
            .map(|(&(id, addr), &secret)| AnchorPeer {
                id,
                addr: addr.to_string(),
                raft_secret: Some(secret.to_string()),
            })
            .collect(),
        auth_token: Some(auth_tok.to_string()),
        raft_token: Some(raft_tok.to_string()),
    };

    let mut handles = Vec::new();
    for &(id, addr) in &addrs {
        let cfg = CnodeConfig::new(id, anchor.clone(), dir.path().join(format!("cnode-{id}.redb")), addr);
        let handle = CnodeServer::spawn(cfg).expect("spawn authenticated cnode");
        handles.push((id, handle.addr(), handle));
    }

    // Wait for leader election.
    let deadline = Instant::now() + Duration::from_secs(10);
    let (leader_id, leader_addr) = loop {
        let mut found = None;
        for &(id, addr, _) in &handles {
            if let Ok(body) =
                rpc_send_once(addr, Some(auth_tok), OP_STATUS, &[], Duration::from_millis(500))
            {
                if let Ok(st) = CnodeStatus::from_capnp(&body) {
                    if st.role == "leader" {
                        found = Some((id, addr));
                        break;
                    }
                }
            }
        }
        if let Some(l) = found {
            break l;
        }
        assert!(Instant::now() < deadline, "leader not elected with per-peer secrets");
        std::thread::sleep(Duration::from_millis(50));
    };

    // Propose a command via client auth_token and wait for replication on all nodes.
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let env = ProposeEnvelope {
        client_id: 77,
        proposal_seq: 1,
        command: CnodeCommand::CreatePool {
            pool_id: 9,
            name: "secret-pool".to_string(),
            policy: PoolPolicy {
                device_class: Some(DeviceClass::Nvme),
                failure_domain_level: "rack".to_string(),
                flush_policy: morze_placement::FlushPolicy::Durable { commit_ms: 1 },
                default_protection: prot,
                allowed_protections: vec![prot],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 8,
        },
    };
    rpc_send_once(
        leader_addr,
        Some(auth_tok),
        OP_PROPOSE,
        &env.to_capnp(),
        Duration::from_secs(5),
    )
    .expect("OP_PROPOSE must succeed with auth_token");

    for &(_, addr, _) in &handles {
        let repl_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(body) =
                rpc_send_once(addr, Some(auth_tok), OP_STATUS, &[], Duration::from_millis(500))
            {
                if let Ok(st) = CnodeStatus::from_capnp(&body) {
                    if st.map_epoch >= 1 {
                        break;
                    }
                }
            }
            assert!(Instant::now() < repl_deadline, "command did not replicate to {addr}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    // Pick a follower ID and send signed chunked snapshot chunks to the leader over real UDP.
    let follower_id = handles
        .iter()
        .map(|(id, _, _)| *id)
        .find(|&id| id != leader_id)
        .expect("follower id");
    let follower_key = hmac::Key::new(hmac::HMAC_SHA256, secrets[(follower_id - 1) as usize].as_bytes());
    let leader_counters = handles
        .iter()
        .find(|(id, _, _)| *id == leader_id)
        .expect("leader handle")
        .2
        .counters();
    assert_eq!(leader_counters.raft_unknown_peer_drops_total(), 0);

    // Build a valid oversized snapshot message (stale index=1 so it won't overwrite newer state).
    let mut snap_msg = RaftMessage::default();
    snap_msg.set_msg_type(MessageType::MsgSnapshot);
    snap_msg.from = follower_id;
    snap_msg.to = leader_id;
    snap_msg.term = 0;
    snap_msg.mut_snapshot().mut_metadata().index = 1;
    snap_msg.mut_snapshot().mut_metadata().term = 1;
    snap_msg.mut_snapshot().data = vec![0x42u8; RAFT_STEP_DIRECT_MAX_BYTES + 128];
    let chunks = encode_raft_snap_chunks(follower_id, 500, &snap_msg.encode_to_vec());
    assert!(chunks.len() >= 2);
    // Reuse a single client session so all chunks share the same `peer_key` during reassembly.
    let snap_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65_507).expect("bind snap bearer");
    let mut snap_client = Session::client(snap_bearer, Budget::new(32, 65_507), leader_addr);
    snap_client.set_auth_token(Some(auth_tok.as_bytes().to_vec()));
    for chunk in &chunks {
        let frame = sign_raft_frame(&follower_key, follower_id, OP_RAFT_SNAP_CHUNK, chunk);
        let chunk_deadline = Instant::now() + Duration::from_secs(5);
        let mut req_id: Option<u64> = None;
        loop {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            if req_id.is_none() {
                if let Ok(id) = snap_client.submit_stream_idempotent(
                    OP_RAFT_SNAP_CHUNK,
                    0,
                    0,
                    &frame,
                    5_000,
                    now_ms,
                    false,
                ) {
                    req_id = Some(id);
                }
            }
            let mut done = false;
            for ev in snap_client.poll(now_ms) {
                match ev {
                    Event::Completed {
                        request_id, reply, ..
                    } if Some(request_id) == req_id => match reply {
                        Reply::Ok { .. } => done = true,
                        other => panic!("unexpected OP_RAFT_SNAP_CHUNK reply: {other:?}"),
                    },
                    Event::StreamChunk {
                        request_id, reply, ..
                    } if Some(request_id) == req_id => match reply {
                        Reply::Ok { .. } | Reply::Chunk { .. } => {}
                        other => panic!("unexpected OP_RAFT_SNAP_CHUNK chunk reply: {other:?}"),
                    },
                    Event::StreamCompleted { request_id, .. } if Some(request_id) == req_id => {
                        done = true;
                    }
                    Event::HandshakeFailed { reason } => {
                        panic!("snap client handshake failed: {reason:?}");
                    }
                    _ => {}
                }
            }
            if done {
                break;
            }
            assert!(Instant::now() < chunk_deadline, "OP_RAFT_SNAP_CHUNK timed out");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    // Wait briefly for the leader loop to process all chunks, then verify zero drops/decode errors.
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(leader_counters.raft_unknown_peer_drops_total(), 0);
    assert_eq!(leader_counters.raft_step_decode_errors_total(), 0);

    // A client holding only auth_token cannot inject a forged OP_RAFT_STEP.
    let auth_key = hmac::Key::new(hmac::HMAC_SHA256, auth_tok.as_bytes());
    let mut forged = RaftMessage::default();
    forged.set_msg_type(MessageType::MsgHeartbeat);
    forged.from = follower_id;
    forged.to = leader_id;
    forged.term = 1;
    let forged_bytes = forged.encode_to_vec();
    let mut forged_body = Vec::with_capacity(8 + forged_bytes.len());
    forged_body.extend_from_slice(&follower_id.to_le_bytes());
    forged_body.extend_from_slice(&forged_bytes);
    let forged_frame = sign_raft_frame(&auth_key, follower_id, OP_RAFT_STEP, &forged_body);
    rpc_send_once(
        leader_addr,
        Some(auth_tok),
        OP_RAFT_STEP,
        &forged_frame,
        Duration::from_secs(5),
    )
    .expect("transport ack");

    let drop_deadline = Instant::now() + Duration::from_secs(2);
    while leader_counters.raft_unknown_peer_drops_total() < 1 {
        assert!(
            Instant::now() < drop_deadline,
            "forged OP_RAFT_STEP must increment raft_unknown_peer_drops"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    for (_, _, mut h) in handles {
        h.join();
    }
}

#[test]
fn flap_damping_grace_window_marks_devices_out_only_after_expiry() {
    let dir = TempDir::new().unwrap();
    let anchor = Anchor {
        cluster_uuid: 0xF1AF_0001,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:0".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut cfg = CnodeConfig::new(
        1,
        anchor,
        dir.path().join("cnode.redb"),
        "127.0.0.1:0".parse().unwrap(),
    );
    cfg.down_out_grace_ms = 250;
    let mut srv = CnodeServer::new(cfg).expect("create CnodeServer");
    let now_ms = super::unix_now_ms();
    let dev = DeviceRecord {
        device_id: 10,
        udp_port: 9010,
        caps: DriveCaps {
            device_class: DeviceClass::Nvme,
            alloc_unit_bytes: 4096,
            lanes: 1,
        },
        shard_count: 1,
        capacity_bytes: 1_000_000,
        used_bytes: 0,
        state: DeviceState::In,
        rdma: None,
    };

    // Node 1 goes Down before grace expires and recovers via heartbeat -> device stays In.
    srv.state
        .apply(CnodeCommand::RegisterNode {
            node_id: 1,
            addr: "127.0.0.1:9001".to_string(),
            failure_domain: FailureDomain::default(),
            devices: vec![dev.clone()],
            lease_until_ms: now_ms + 100,
        })
        .unwrap();
    srv.state
        .apply(CnodeCommand::ExpireLeases {
            now_ms: now_ms + 100,
            down_out_grace_ms: srv.down_out_grace_ms,
        })
        .unwrap();
    assert_eq!(srv.state.map.nodes[&1].state, crate::map::NodeState::Down);
    assert_eq!(srv.state.map.nodes[&1].down_since_ms, Some(now_ms + 100));
    assert_eq!(srv.state.map.nodes[&1].devices[&10].state, DeviceState::In);

    srv.state
        .apply(CnodeCommand::Heartbeat {
            node_id: 1,
            lease_until_ms: now_ms + 10_000,
            device_used: Vec::new(),
        })
        .unwrap();
    assert_eq!(srv.state.map.nodes[&1].state, crate::map::NodeState::Up);
    assert_eq!(srv.state.map.nodes[&1].down_since_ms, None);
    assert_eq!(srv.state.map.nodes[&1].devices[&10].state, DeviceState::In);

    // Node 2 stays Down past down_out_grace_ms -> device transitions In -> Out.
    srv.state
        .apply(CnodeCommand::RegisterNode {
            node_id: 2,
            addr: "127.0.0.1:9002".to_string(),
            failure_domain: FailureDomain::default(),
            devices: vec![DeviceRecord {
                device_id: 20,
                ..dev
            }],
            lease_until_ms: now_ms + 100,
        })
        .unwrap();
    srv.state
        .apply(CnodeCommand::ExpireLeases {
            now_ms: now_ms + 100,
            down_out_grace_ms: srv.down_out_grace_ms,
        })
        .unwrap();
    assert_eq!(srv.state.map.nodes[&2].devices[&20].state, DeviceState::In);
    srv.state
        .apply(CnodeCommand::ExpireLeases {
            now_ms: now_ms + 100 + srv.down_out_grace_ms,
            down_out_grace_ms: srv.down_out_grace_ms,
        })
        .unwrap();
    assert_eq!(srv.state.map.nodes[&2].devices[&20].state, DeviceState::Out);
}
