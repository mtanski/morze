use std::net::SocketAddr;

use bytes::Bytes;
use cnode::map::{ChunkId, ClusterMap, PoolId, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use morze_client_core::now_ms;

use crate::async_client::{AsyncSnodeClient, AsyncSnodeOutcome, OpKind, OpState, MAX_PEERS};
use crate::wire::{
    decode_list_pg_response, decode_list_response, decode_u64_reply, decode_versioned_reply,
    decode_versioned_reply_bytes, encode_append_payload, encode_get_range_payload,
    encode_list_pg_payload, encode_retag_payload, encode_versioned_put_ver_payload,
    select_highest_version, select_highest_version_bytes, write_append_payload,
    write_get_range_payload, write_versioned_put_ver_payload, VERSION_HEADER_WIRE_LEN,
};
use crate::{
    anchor_auth_token, ensure_replicate, full_replica_count, initial_write_seq,
    next_pool_list_cursor, read_quorum, write_quorum, SnodeClient, SnodeClientError,
    CODE_OFFSET_MISMATCH, CODE_SEALED, CODE_STALE_EPOCH,
};

#[test]
fn versioned_wire_reply_roundtrip_and_mzvr_preserved() {
    let raw = b"MZVR0123456789abcdef-user-payload";
    let mut wire = Vec::with_capacity(VERSION_HEADER_WIRE_LEN + raw.len());
    wire.extend_from_slice(&42u64.to_le_bytes());
    wire.extend_from_slice(&7u32.to_le_bytes());
    wire.extend_from_slice(raw);

    let (ver, body) = decode_versioned_reply(&wire).expect("decode slice");
    assert_eq!(ver, (42, 7));
    assert_eq!(body, raw);

    let (ver_b, body_b) =
        decode_versioned_reply_bytes(Bytes::from(wire)).expect("decode bytes");
    assert_eq!(ver_b, (42, 7));
    assert_eq!(&body_b[..], raw);

    // Shorter than 12 bytes must fail rather than falling back to in-band parsing.
    assert!(matches!(
        decode_versioned_reply(&[0u8; 11]),
        Err(SnodeClientError::MalformedResponse(_))
    ));
    assert!(matches!(
        decode_versioned_reply_bytes(Bytes::from_static(&[0u8; 4])),
        Err(SnodeClientError::MalformedResponse(_))
    ));
}

#[test]
fn select_highest_version_picks_max_epoch_seq_then_len() {
    let reads = vec![
        ((1, 10), b"old-epoch".to_vec()),
        ((2, 1), b"newer-epoch-low-seq".to_vec()),
        ((2, 5), b"newest".to_vec()),
        ((0, 0), b"unversioned-much-longer".to_vec()),
    ];
    let best = select_highest_version(reads).expect("non-empty");
    assert_eq!(best.0, (2, 5));
    assert_eq!(best.1, b"newest");

    let mut reads_b = vec![
        ((3, 9), Bytes::from_static(b"short")),
        ((3, 9), Bytes::from_static(b"much-longer")),
    ];
    let best_b = select_highest_version_bytes(&mut reads_b).expect("non-empty");
    assert_eq!(best_b.0, (3, 9));
    assert_eq!(&best_b.1[..], b"much-longer");
}

#[test]
fn encode_put_ver_payload_layout() {
    let pool_id: PoolId = 3;
    let chunk_id: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
    let epoch = 99u64;
    let seq = 17u32;
    let enc = 2u8;
    let raw = b"hello-raw";

    let encoded = encode_versioned_put_ver_payload(pool_id, chunk_id, epoch, seq, enc, raw);
    assert_eq!(encoded.len(), 33 + raw.len());
    assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), pool_id);
    assert_eq!(
        ChunkId::from_le_bytes(encoded[4..20].try_into().unwrap()),
        chunk_id
    );
    assert_eq!(
        u64::from_le_bytes(encoded[20..28].try_into().unwrap()),
        epoch
    );
    assert_eq!(u32::from_le_bytes(encoded[28..32].try_into().unwrap()), seq);
    assert_eq!(encoded[32], enc);
    assert_eq!(&encoded[33..], raw);
}

#[test]
fn encode_append_and_get_range_payload_layout() {
    let pool_id: PoolId = 7;
    let chunk_id: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
    let offset: u64 = 4096;
    let data = b"MZVR-raw-append";

    let encoded = encode_append_payload(pool_id, chunk_id, offset, data);
    assert_eq!(encoded.len(), 28 + data.len());
    assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), pool_id);
    assert_eq!(
        ChunkId::from_le_bytes(encoded[4..20].try_into().unwrap()),
        chunk_id
    );
    assert_eq!(
        u64::from_le_bytes(encoded[20..28].try_into().unwrap()),
        offset
    );
    assert_eq!(&encoded[28..], data);

    let len: u32 = 1024;
    let range = encode_get_range_payload(pool_id, chunk_id, offset, len);
    assert_eq!(range.len(), 32);
    assert_eq!(u32::from_le_bytes(range[0..4].try_into().unwrap()), pool_id);
    assert_eq!(
        ChunkId::from_le_bytes(range[4..20].try_into().unwrap()),
        chunk_id
    );
    assert_eq!(u64::from_le_bytes(range[20..28].try_into().unwrap()), offset);
    assert_eq!(u32::from_le_bytes(range[28..32].try_into().unwrap()), len);
}

#[test]
fn scratch_payload_writers_match_wire_layout() {
    let pool_id: PoolId = 9;
    let chunk_id: ChunkId = 0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00;
    let mut buf = Vec::new();

    write_append_payload(&mut buf, pool_id, chunk_id, 4096, b"hello");
    assert_eq!(buf, encode_append_payload(pool_id, chunk_id, 4096, b"hello"));

    let cap = buf.capacity();
    write_get_range_payload(&mut buf, pool_id, chunk_id, 512, 1024);
    assert_eq!(buf, encode_get_range_payload(pool_id, chunk_id, 512, 1024));
    assert!(buf.capacity() >= cap);

    write_versioned_put_ver_payload(&mut buf, pool_id, chunk_id, 7, 3, 2, b"xyz");
    assert_eq!(
        buf,
        encode_versioned_put_ver_payload(pool_id, chunk_id, 7, 3, 2, b"xyz")
    );
}

#[test]
fn encode_decode_list_pg_and_retag_payloads() {
    let cid: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
    let req = encode_list_pg_payload(3, 5, 16, Some(2), cid, 128);
    assert_eq!(req.len(), 41);
    assert_eq!(u32::from_le_bytes(req[0..4].try_into().unwrap()), 3);
    assert_eq!(u64::from_le_bytes(req[4..12].try_into().unwrap()), 5);
    assert_eq!(u64::from_le_bytes(req[12..20].try_into().unwrap()), 16);
    assert_eq!(req[20], 2);
    assert_eq!(ChunkId::from_le_bytes(req[21..37].try_into().unwrap()), cid);
    assert_eq!(u32::from_le_bytes(req[37..41].try_into().unwrap()), 128);

    let req_any = encode_list_pg_payload(3, 5, 16, None, 0, 10);
    assert_eq!(req_any[20], crate::ENCODING_ID_ANY);

    let retag = encode_retag_payload(7, cid, 4);
    assert_eq!(retag.len(), 21);
    assert_eq!(u32::from_le_bytes(retag[0..4].try_into().unwrap()), 7);
    assert_eq!(ChunkId::from_le_bytes(retag[4..20].try_into().unwrap()), cid);
    assert_eq!(retag[20], 4);

    let mut resp = Vec::new();
    resp.extend_from_slice(&2u32.to_le_bytes());
    resp.extend_from_slice(&10u128.to_le_bytes());
    resp.push(1);
    resp.extend_from_slice(&256u128.to_le_bytes());
    resp.push(2);
    assert_eq!(decode_list_pg_response(&resp).unwrap(), vec![(10, 1), (256, 2)]);
    assert!(decode_list_pg_response(&[0u8; 3]).is_err());
    assert!(decode_list_pg_response(&resp[..resp.len() - 1]).is_err());
    let mut extra = resp.clone();
    extra.push(0);
    assert!(decode_list_pg_response(&extra).is_err());
}

#[test]
fn decode_u64_reply_and_list_response_validate_length() {
    assert_eq!(
        decode_u64_reply(&123456789u64.to_le_bytes()).unwrap(),
        123456789
    );
    assert!(matches!(
        decode_u64_reply(&[0u8; 7]),
        Err(SnodeClientError::MalformedResponse(_))
    ));
    assert!(matches!(
        decode_list_response(&[0u8; 3]),
        Err(SnodeClientError::MalformedResponse(_))
    ));
    let mut list_buf = Vec::new();
    list_buf.extend_from_slice(&1u32.to_le_bytes());
    let id: ChunkId = 0xDEAD_BEEF_CAFE_BABE_0102_0304_0506_0708;
    list_buf.extend_from_slice(&id.to_le_bytes());
    assert_eq!(decode_list_response(&list_buf).unwrap(), vec![id]);
}

#[test]
fn op_state_preserves_priority_rpc_errors() {
    let mut op = OpState {
        kind: OpKind::Append,
        op_code: crate::OP_POOL_APPEND,
        chunk_id: 1,
        epoch: 1,
        need: 2,
        full_n: 3,
        target_count: 3,
        deadline_ms: 1000,
        shared_payload: Vec::new(),
        slots: Vec::new(),
        acked: 0,
        remaining: 0,
        max_len: 0,
        degraded: false,
        last_error: String::new(),
        last_status_code: None,
        priority_rpc_error: None,
        not_found_error: None,
        saw_stale: false,
        versioned_reads: Vec::new(),
        stripe: None,
    };
    assert!(!op.degraded);
    op.record_rpc_error(CODE_STALE_EPOCH, "stale".to_string());
    assert!(op.saw_stale);
    assert!(op.degraded);
    assert!(op.priority_rpc_error.is_none());

    op.record_rpc_error(CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string());
    assert_eq!(
        op.priority_rpc_error,
        Some((CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string()))
    );

    op.record_rpc_error(0x0002, "not found".to_string());
    assert_eq!(
        op.priority_rpc_error,
        Some((CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string()))
    );

    op.record_rpc_error(CODE_SEALED, "chunk sealed".to_string());
    assert_eq!(
        op.priority_rpc_error,
        Some((CODE_SEALED, "chunk sealed".to_string()))
    );

    op.record_rpc_error(CODE_OFFSET_MISMATCH, "lagging replica".to_string());
    assert_eq!(
        op.priority_rpc_error,
        Some((CODE_SEALED, "chunk sealed".to_string()))
    );

    let mut slot = None;
    crate::update_priority_rpc_error(&mut slot, CODE_OFFSET_MISMATCH, "offset");
    assert_eq!(slot, Some((CODE_OFFSET_MISMATCH, "offset".to_string())));
    crate::update_priority_rpc_error(&mut slot, CODE_SEALED, "sealed");
    assert_eq!(slot, Some((CODE_SEALED, "sealed".to_string())));
    crate::update_priority_rpc_error(&mut slot, CODE_OFFSET_MISMATCH, "lagging");
    assert_eq!(slot, Some((CODE_SEALED, "sealed".to_string())));
}

#[test]
fn initial_write_seq_and_epoch_are_nonzero_and_distinct() {
    let seq1 = initial_write_seq();
    let seq2 = initial_write_seq();
    assert_ne!(seq1, 0);
    assert_ne!(seq2, 0);
    assert_ne!(seq1, seq2);

    let ep1 = crate::initial_write_epoch();
    let ep2 = crate::initial_write_epoch();
    assert_ne!(ep1, 0);
    assert_ne!(ep2, 0);
    assert_ne!(ep1, ep2);
}

#[test]
fn read_quorum_and_next_cursor() {
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    assert_eq!(read_quorum(&rep32), 2);
    assert_eq!(write_quorum(&rep32), 2);
    assert_eq!(full_replica_count(&rep32), 3);

    assert_eq!(next_pool_list_cursor(0, 5).unwrap(), Some(6));
    assert_eq!(next_pool_list_cursor(0, ChunkId::MAX).unwrap(), None);
}

#[test]
fn unsupported_protection_rejected_in_sync_and_async() {
    let ec = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc = ProtectionSpec::UniformLrc {
        k: 4,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    assert!(matches!(
        ensure_replicate(&ec),
        Err(SnodeClientError::UnsupportedProtection(_))
    ));
    assert!(matches!(
        ensure_replicate(&ulrc),
        Err(SnodeClientError::UnsupportedProtection(_))
    ));

    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: Some("tok".to_string()),
        raft_token: None,
    };
    assert_eq!(anchor_auth_token(&anchor), Some(b"tok".to_vec()));

    let mut sync = SnodeClient::from_map(&anchor, ClusterMap::new(1)).expect("sync from_map");
    assert!(matches!(
        sync.get_range_replicated(1, 1, 0, 0, &ulrc),
        Err(SnodeClientError::UnsupportedProtection(_))
    ));

    let mut async_c = AsyncSnodeClient::from_map(ClusterMap::new(1));
    assert!(matches!(
        async_c.submit_put_protected(1, 1, b"x", &ec, 100),
        Err(SnodeClientError::Placement(
            cnode::placement::PlacementError::UnknownPool(1)
        ))
    ));
    assert!(matches!(
        async_c.submit_get_range_replicated(1, 1, 0, 16, &ulrc, 100),
        Err(SnodeClientError::UnsupportedProtection(_))
    ));
    assert!(matches!(
        async_c.submit_get_range_replicated(1, 2, 0, 0, &ec, 100),
        Err(SnodeClientError::UnsupportedProtection(_))
    ));
}

#[test]
fn in_flight_tracks_zero_len_get_range_until_polled() {
    let mut client = AsyncSnodeClient::from_map(ClusterMap::new(1));
    assert_eq!(client.in_flight(), 0);
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let op_id = client
        .submit_get_range_replicated(1, 42, 0, 0, &prot, 100)
        .expect("zero-len get_range succeeds immediately");
    assert_eq!(client.in_flight(), 1);
    let mut out = Vec::new();
    client.poll_into(100, &mut out);
    assert_eq!(client.in_flight(), 0);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op_id);
    match &out[0].outcome {
        AsyncSnodeOutcome::GetOk { data } => assert!(data.is_empty()),
        other => panic!("expected empty GetOk, got {other:?}"),
    }
}

#[test]
fn async_client_max_peers_returns_too_many_peers_when_all_busy() {
    let mut client = AsyncSnodeClient::from_map_sansio(ClusterMap::new(1), 16);
    for i in 0..MAX_PEERS {
        let port = 10_000u16 + i as u16;
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let key = (addr, 0);
        client.ensure_peer(key).expect("insert peer under limit");
        client
            .peers
            .get_mut(&key)
            .expect("peer present")
            .pending
            .push_back((i as u64 + 1, 0));
    }
    assert_eq!(client.peer_session_count(), MAX_PEERS);

    let overflow_addr: SocketAddr = "127.0.0.1:20000".parse().unwrap();
    match client.ensure_peer((overflow_addr, 0)) {
        Err(SnodeClientError::TooManyPeers(cap)) => assert_eq!(cap, MAX_PEERS),
        other => panic!("expected TooManyPeers({MAX_PEERS}), got {other:?}"),
    }
    assert_eq!(client.peer_session_count(), MAX_PEERS);

    // Freeing one peer allows a new peer to replace it cleanly.
    let freed_addr: SocketAddr = "127.0.0.1:10000".parse().unwrap();
    client
        .peers
        .get_mut(&(freed_addr, 0))
        .expect("peer 0 present")
        .pending
        .clear();
    client
        .ensure_peer((overflow_addr, 0))
        .expect("evicting idle peer succeeds");
    assert_eq!(client.peer_session_count(), MAX_PEERS);
    assert!(!client.peers.contains_key(&(freed_addr, 0)));
    assert!(client.peers.contains_key(&(overflow_addr, 0)));
}

#[test]
fn list_pool_chunks_merges_multiple_lanes_in_u128_order_across_256_carry() {
    use cnode::map::{DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState};
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use shinkansen::transport::Budget;
    use std::collections::BTreeSet;
    use std::net::UdpSocket;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;

    struct StaticListHandler {
        ids: BTreeSet<ChunkId>,
    }

    impl RpcHandler for StaticListHandler {
        fn name(&self) -> &'static str {
            "pool_list"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_LIST
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            let cursor = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
            let limit = u32::from_le_bytes(req.payload[20..24].try_into().unwrap()) as usize;
            let page: Vec<ChunkId> = self.ids.range(cursor..=ChunkId::MAX).take(limit).copied().collect();
            let mut out = Vec::with_capacity(4 + page.len() * 16);
            out.extend_from_slice(&(page.len() as u32).to_le_bytes());
            for id in page {
                out.extend_from_slice(&id.to_le_bytes());
            }
            Reply::ok(out).into()
        }
    }

    let lane0_sock = UdpSocket::bind("127.0.0.1:0").expect("bind lane 0");
    let base_addr = lane0_sock.local_addr().expect("lane 0 addr");
    let lane1_addr = SocketAddr::new(base_addr.ip(), base_addr.port() + 1);
    let lane1_sock = match UdpSocket::bind(lane1_addr) {
        Ok(s) => s,
        Err(_) => {
            // Rare port collision fallback: skip test only if port+1 is occupied.
            drop(lane0_sock);
            return;
        }
    };
    drop(lane0_sock);
    drop(lane1_sock);

    let lane0_ids: BTreeSet<ChunkId> = [254, 256, 511, 513].into_iter().collect();
    let lane1_ids: BTreeSet<ChunkId> = [255, 257, 512, 514].into_iter().collect();

    let stop = Arc::new(AtomicBool::new(false));
    let mut joins = Vec::new();
    for (addr, ids) in [(base_addr, lane0_ids.clone()), (lane1_addr, lane1_ids.clone())] {
        let stop_t = Arc::clone(&stop);
        let (tx, rx) = std::sync::mpsc::channel();
        joins.push(thread::spawn(move || {
            let bearer = BatchIoUring::bind(addr, 65_507).expect("bind bearer");
            let mut sess = Session::server(bearer, Budget::new(64, 4096));
            sess.add_handler(Box::new(StaticListHandler { ids }));
            let _ = tx.send(());
            while !stop_t.load(Ordering::Relaxed) {
                let _ = sess.poll(now_ms());
                thread::yield_now();
            }
        }));
        rx.recv().expect("server started");
    }

    let mut map = ClusterMap::new(1);
    let mut node = NodeRecord {
        node_id: 1,
        addr: "127.0.0.1".to_string(),
        failure_domain: FailureDomain(vec![]),
        devices: std::collections::BTreeMap::new(),
        state: NodeState::Up,
        lease_until_ms: u64::MAX,
        down_since_ms: None,
    };
    node.devices.insert(
        1,
        DeviceRecord {
            device_id: 1,
            udp_port: base_addr.port(),
            caps: DriveCaps {
                device_class: diskio::DeviceClass::Nvme,
                alloc_unit_bytes: 1024 * 1024,
                lanes: 2,
            },
            shard_count: 4,
            capacity_bytes: 1024 * 1024 * 1024,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        },
    );
    map.nodes.insert(1, node);

    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut client = SnodeClient::from_map(&anchor, map)
        .expect("client")
        .with_port_per_lane(true)
        .with_timeout_ms(2_000);
    assert_eq!(client.inner.lanes_for_addr(base_addr), 2);

    let mut all = Vec::new();
    let mut cursor = 0u128;
    loop {
        let page = client
            .list_pool_chunks(base_addr, 1, cursor, 3)
            .expect("list page");
        if page.is_empty() {
            break;
        }
        let last = *page.last().unwrap();
        all.extend(page);
        if all.len() >= 8 {
            break;
        }
        cursor = last + 1;
    }
    stop.store(true, Ordering::Relaxed);
    for j in joins {
        j.join().expect("join server");
    }
    assert_eq!(all, vec![254, 255, 256, 257, 511, 512, 513, 514]);
}

#[test]
fn list_pg_chunks_from_device_clamps_limit_above_1024_without_gap() {
    use cnode::map::{DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState};
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use shinkansen::transport::Budget;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;

    struct StaticListPgHandler {
        entries: Vec<(ChunkId, u8)>,
    }

    impl RpcHandler for StaticListPgHandler {
        fn name(&self) -> &'static str {
            "pool_list_pg"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_LIST_PG
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            assert_eq!(req.payload.len(), 41);
            let cursor = ChunkId::from_le_bytes(req.payload[21..37].try_into().unwrap());
            let limit = u32::from_le_bytes(req.payload[37..41].try_into().unwrap()) as usize;
            let page: Vec<(ChunkId, u8)> = self
                .entries
                .iter()
                .copied()
                .filter(|&(id, _)| id > cursor)
                .take(limit.min(1024))
                .collect();
            let mut out = Vec::with_capacity(4 + page.len() * 17);
            out.extend_from_slice(&(page.len() as u32).to_le_bytes());
            for (id, enc) in page {
                out.extend_from_slice(&id.to_le_bytes());
                out.push(enc);
            }
            Reply::ok(out).into()
        }
    }

    let base_port = {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let p = s.local_addr().unwrap().port();
        if p == u16::MAX { p - 1 } else { p }
    };
    let base_addr: SocketAddr = format!("127.0.0.1:{base_port}").parse().unwrap();
    let lane1_addr: SocketAddr = format!("127.0.0.1:{}", base_port + 1).parse().unwrap();

    // 1024 entries on lane 0 (1, 3, 5, ...) and 1024 on lane 1 (2, 4, 6, ...).
    let lane0: Vec<(ChunkId, u8)> = (0..1024u128).map(|i| (1 + i * 2, 0)).collect();
    let lane1: Vec<(ChunkId, u8)> = (0..1024u128).map(|i| (2 + i * 2, 1)).collect();

    let stop = Arc::new(AtomicBool::new(false));
    let mut joins = Vec::new();
    for (addr, entries) in [(base_addr, lane0), (lane1_addr, lane1)] {
        let stop_t = Arc::clone(&stop);
        let (tx, rx) = std::sync::mpsc::channel();
        joins.push(thread::spawn(move || {
            let bearer = BatchIoUring::bind(addr, 65_507).expect("bind bearer");
            let mut sess = Session::server(bearer, Budget::new(64, 4096));
            sess.add_handler(Box::new(StaticListPgHandler { entries }));
            let _ = tx.send(());
            while !stop_t.load(Ordering::Relaxed) {
                let _ = sess.poll(now_ms());
                thread::yield_now();
            }
        }));
        rx.recv().expect("server started");
    }

    let mut map = ClusterMap::new(1);
    let mut node = NodeRecord {
        node_id: 1,
        addr: "127.0.0.1".to_string(),
        failure_domain: FailureDomain(vec![]),
        devices: std::collections::BTreeMap::new(),
        state: NodeState::Up,
        lease_until_ms: u64::MAX,
        down_since_ms: None,
    };
    node.devices.insert(
        1,
        DeviceRecord {
            device_id: 1,
            udp_port: base_port,
            caps: DriveCaps {
                device_class: diskio::DeviceClass::Nvme,
                alloc_unit_bytes: 1024 * 1024,
                lanes: 2,
            },
            shard_count: 4,
            capacity_bytes: 1024 * 1024 * 1024,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        },
    );
    map.nodes.insert(1, node);

    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut client = SnodeClient::from_map(&anchor, map)
        .expect("client")
        .with_port_per_lane(true)
        .with_timeout_ms(2_000);

    // Asking for limit=1500 must clamp to 1024 (contiguous 1..=1024) so the next
    // page starting at cursor=1024 produces 1025..=2048 with zero skipped IDs.
    let page1 = client
        .list_pg_chunks_from_device(base_addr, 1, 0, 4, None, 0, 1500)
        .expect("page1");
    assert_eq!(page1.len(), 1024);
    assert_eq!(page1.first().unwrap().0, 1);
    assert_eq!(page1.last().unwrap().0, 1024);

    let page2 = client
        .list_pg_chunks_from_device(base_addr, 1, 0, 4, None, 1024, 1500)
        .expect("page2");
    assert_eq!(page2.len(), 1024);
    assert_eq!(page2.first().unwrap().0, 1025);
    assert_eq!(page2.last().unwrap().0, 2048);

    stop.store(true, Ordering::Relaxed);
    for j in joins {
        let _ = j.join();
    }
}

#[test]
fn get_versioned_from_device_decodes_header_and_rejects_short_reply() {
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use shinkansen::transport::Budget;
    use std::net::UdpSocket;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;

    struct StaticGetVerHandler;

    impl RpcHandler for StaticGetVerHandler {
        fn name(&self) -> &'static str {
            "pool_get_ver"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_GET_VER
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            let chunk_id = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
            if chunk_id == 1 {
                let mut out = Vec::with_capacity(VERSION_HEADER_WIRE_LEN + 5);
                out.extend_from_slice(&77u64.to_le_bytes());
                out.extend_from_slice(&19u32.to_le_bytes());
                out.extend_from_slice(b"hello");
                Reply::ok(out).into()
            } else {
                Reply::ok(vec![0u8; 8]).into()
            }
        }
    }

    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind");
    let addr = sock.local_addr().expect("addr");
    drop(sock);

    let stop = Arc::new(AtomicBool::new(false));
    let stop_t = Arc::clone(&stop);
    let (tx, rx) = std::sync::mpsc::channel();
    let join = thread::spawn(move || {
        let bearer = BatchIoUring::bind(addr, 65_507).expect("bind bearer");
        let mut sess = Session::server(bearer, Budget::new(64, 4096));
        sess.add_handler(Box::new(StaticGetVerHandler));
        let _ = tx.send(());
        while !stop_t.load(Ordering::Relaxed) {
            let _ = sess.poll(now_ms());
            thread::yield_now();
        }
    });
    rx.recv().expect("started");

    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut client = SnodeClient::from_map(&anchor, ClusterMap::new(1))
        .expect("client")
        .with_timeout_ms(2_000);

    let (ver, body) = client
        .get_versioned_from_device(addr, 1, 1)
        .expect("get_versioned_from_device ok");
    assert_eq!(ver, (77, 19));
    assert_eq!(body, b"hello");

    assert!(matches!(
        client.get_versioned_from_device(addr, 1, 2),
        Err(SnodeClientError::MalformedResponse(_))
    ));

    stop.store(true, Ordering::Relaxed);
    join.join().expect("join server");
}

fn single_node_sansio_map(port: u16, prot: ProtectionSpec) -> ClusterMap {
    use cnode::map::{
        DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
        PoolPolicy,
    };
    let mut map = ClusterMap::new(1);
    let mut node = NodeRecord {
        node_id: 1,
        addr: "127.0.0.1".to_string(),
        failure_domain: FailureDomain(vec![]),
        devices: std::collections::BTreeMap::new(),
        state: NodeState::Up,
        lease_until_ms: u64::MAX,
        down_since_ms: None,
    };
    node.devices.insert(
        1,
        DeviceRecord {
            device_id: 1,
            udp_port: port,
            caps: DriveCaps {
                device_class: diskio::DeviceClass::Nvme,
                alloc_unit_bytes: 1024 * 1024,
                lanes: 1,
            },
            shard_count: 1,
            capacity_bytes: 1024 * 1024 * 1024,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        },
    );
    map.nodes.insert(1, node);
    map.pools.insert(
        1,
        Pool {
            pool_id: 1,
            name: "test".to_string(),
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "node".to_string(),
                flush_policy: diskio::FlushPolicy::Fsync,
                default_protection: prot,
                allowed_protections: vec![prot],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 16,
        },
    );
    map
}

#[test]
fn async_client_overloaded_retries_nonblocking_and_succeeds() {
    use crate::async_client::{
        overloaded_backoff_ms, AsyncSnodeCompletion, MAX_OVERLOADED_RETRIES,
    };
    use shinkansen::bearer::QueueBearer;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};
    use shinkansen::transport::Budget;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    struct OverloadedPutHandler {
        attempts: Arc<Mutex<HashMap<ChunkId, usize>>>,
        overload_first: HashMap<ChunkId, usize>,
    }

    impl RpcHandler for OverloadedPutHandler {
        fn name(&self) -> &'static str {
            "pool_put_ver"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_PUT_VER
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            let chunk_id = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
            let mut attempts = self.attempts.lock().expect("attempts lock");
            let count = attempts.entry(chunk_id).or_insert(0);
            *count += 1;
            let limit = self.overload_first.get(&chunk_id).copied().unwrap_or(0);
            if *count <= limit {
                Reply::err(CODE_OVERLOADED, "busy").into()
            } else {
                Reply::ok(Vec::new()).into()
            }
        }
    }

    assert_eq!(
        (0..MAX_OVERLOADED_RETRIES)
            .map(overloaded_backoff_ms)
            .collect::<Vec<_>>(),
        vec![1, 2, 4, 8, 16, 16, 16, 16]
    );

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let server_addr: SocketAddr = "127.0.0.1:19001".parse().unwrap();
    let client_addr: SocketAddr = "127.0.0.1:19999".parse().unwrap();
    let mut client =
        AsyncSnodeClient::from_map_sansio(single_node_sansio_map(19001, prot), 64)
            .with_timeout_ms(500);

    let attempts = Arc::new(Mutex::new(HashMap::new()));
    let mut overload_first = HashMap::new();
    overload_first.insert(1u128, 3usize);
    overload_first.insert(2u128, 0usize);

    let mut server = Session::server(QueueBearer::new(4096, 64), Budget::new(32, 1500));
    server.add_handler(Box::new(OverloadedPutHandler {
        attempts: Arc::clone(&attempts),
        overload_first,
    }));

    let pump = |client: &mut AsyncSnodeClient<QueueBearer>,
                server: &mut Session<QueueBearer>,
                now: u64,
                out: &mut Vec<AsyncSnodeCompletion>| {
        let mut pkts = Vec::new();
        for _ in 0..4 {
            client.poll_into(now, out);
            pkts.clear();
            client.drain_tx(&mut pkts);
            let mut moved = !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                server.bearer_ref_mut().push_rx(client_addr, data);
            }
            let _ = server.poll(now);
            server.bearer_ref_mut().drain_tx(&mut pkts);
            moved |= !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                client.push_rx(server_addr, data);
            }
            client.poll_into(now, out);
            if !moved {
                break;
            }
        }
    };

    let mut out = Vec::new();
    let op1 = client
        .submit_put_protected(1, 1, b"retry-me", &prot, 100)
        .expect("submit op1");
    // At t=100 handshake completes, attempt #1 runs and gets CODE_OVERLOADED -> retry_at=101.
    pump(&mut client, &mut server, 100, &mut out);
    assert!(out.is_empty(), "op1 must still be retrying");
    assert_eq!(attempts.lock().expect("lock").get(&1).copied(), Some(1));
    assert_eq!(client.next_deadline_ms(), Some(101));

    // At t=101 attempt #2 runs and gets CODE_OVERLOADED -> retry_at=103.
    pump(&mut client, &mut server, 101, &mut out);
    assert!(out.is_empty());
    assert_eq!(attempts.lock().expect("lock").get(&1).copied(), Some(2));
    assert_eq!(client.next_deadline_ms(), Some(103));

    // Polling before retry_at=103 must NOT re-send attempt #3.
    pump(&mut client, &mut server, 102, &mut out);
    assert_eq!(attempts.lock().expect("lock").get(&1).copied(), Some(2));

    // At t=103 attempt #3 runs and gets CODE_OVERLOADED -> retry_at=107.
    pump(&mut client, &mut server, 103, &mut out);
    assert!(out.is_empty());
    assert_eq!(attempts.lock().expect("lock").get(&1).copied(), Some(3));
    assert_eq!(client.next_deadline_ms(), Some(107));

    // A fresh op2 submitted at t=104 must NOT be head-of-line blocked by op1's backoff.
    let op2 = client
        .submit_put_protected(1, 2, b"no-hol", &prot, 104)
        .expect("submit op2");
    pump(&mut client, &mut server, 104, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op2);
    assert!(matches!(
        out[0].outcome,
        AsyncSnodeOutcome::PutOk {
            acked: 1,
            degraded: false
        }
    ));
    assert_eq!(attempts.lock().expect("lock").get(&1).copied(), Some(3));
    out.clear();

    // At t=107 attempt #4 succeeds without marking degraded.
    pump(&mut client, &mut server, 107, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op1);
    assert!(matches!(
        out[0].outcome,
        AsyncSnodeOutcome::PutOk {
            acked: 1,
            degraded: false
        }
    ));
    assert_eq!(attempts.lock().expect("lock").get(&1).copied(), Some(4));
    assert_eq!(client.in_flight(), 0);
}

#[test]
fn async_client_overloaded_exhaustion_fails_with_code_overloaded() {
    use crate::async_client::{AsyncSnodeCompletion, MAX_OVERLOADED_RETRIES};
    use shinkansen::bearer::QueueBearer;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};
    use shinkansen::transport::Budget;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct AlwaysOverloaded {
        attempts: Arc<AtomicUsize>,
    }

    impl RpcHandler for AlwaysOverloaded {
        fn name(&self) -> &'static str {
            "pool_put_ver"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_PUT_VER
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            Reply::err(CODE_OVERLOADED, "saturated").into()
        }
    }

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let server_addr: SocketAddr = "127.0.0.1:19002".parse().unwrap();
    let client_addr: SocketAddr = "127.0.0.1:19998".parse().unwrap();
    let mut client =
        AsyncSnodeClient::from_map_sansio(single_node_sansio_map(19002, prot), 64)
            .with_timeout_ms(500);

    let attempts = Arc::new(AtomicUsize::new(0));
    let mut server = Session::server(QueueBearer::new(4096, 64), Budget::new(32, 1500));
    server.add_handler(Box::new(AlwaysOverloaded {
        attempts: Arc::clone(&attempts),
    }));

    let op_id = client
        .submit_put_protected(1, 7, b"always-busy", &prot, 1_000)
        .expect("submit op");

    let mut out: Vec<AsyncSnodeCompletion> = Vec::new();
    let mut pkts = Vec::new();
    for now in 1_000u64..1_200 {
        for _ in 0..4 {
            client.poll_into(now, &mut out);
            pkts.clear();
            client.drain_tx(&mut pkts);
            let mut moved = !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                server.bearer_ref_mut().push_rx(client_addr, data);
            }
            let _ = server.poll(now);
            server.bearer_ref_mut().drain_tx(&mut pkts);
            moved |= !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                client.push_rx(server_addr, data);
            }
            client.poll_into(now, &mut out);
            if !moved || !out.is_empty() {
                break;
            }
        }
        if !out.is_empty() {
            break;
        }
    }

    assert_eq!(
        attempts.load(Ordering::Relaxed),
        usize::from(MAX_OVERLOADED_RETRIES) + 1
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op_id);
    match &out[0].outcome {
        AsyncSnodeOutcome::Error(SnodeClientError::QuorumNotReached {
            acked,
            need,
            last_error,
            last_status_code,
        }) => {
            assert_eq!(*acked, 0);
            assert_eq!(*need, 1);
            assert_eq!(*last_status_code, Some(CODE_OVERLOADED));
            assert!(
                last_error.contains("saturated"),
                "unexpected last_error: {last_error}"
            );
        }
        other => panic!("expected QuorumNotReached(CODE_OVERLOADED), got {other:?}"),
    }
    assert_eq!(client.in_flight(), 0);
}

fn multi_node_sansio_map(ports: &[u16], prot: ProtectionSpec) -> ClusterMap {
    use cnode::map::{
        DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
        PoolPolicy,
    };
    let mut map = ClusterMap::new(1);
    for (idx, &port) in ports.iter().enumerate() {
        let id = (idx + 1) as u64;
        let mut node = NodeRecord {
            node_id: id,
            addr: "127.0.0.1".to_string(),
            failure_domain: FailureDomain(vec![]),
            devices: std::collections::BTreeMap::new(),
            state: NodeState::Up,
            lease_until_ms: u64::MAX,
            down_since_ms: None,
        };
        node.devices.insert(
            id,
            DeviceRecord {
                device_id: id,
                udp_port: port,
                caps: DriveCaps {
                    device_class: diskio::DeviceClass::Nvme,
                    alloc_unit_bytes: 1024 * 1024,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1024 * 1024 * 1024,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: None,
            },
        );
        map.nodes.insert(id, node);
    }
    map.pools.insert(
        1,
        Pool {
            pool_id: 1,
            name: "test".to_string(),
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "node".to_string(),
                flush_policy: diskio::FlushPolicy::Fsync,
                default_protection: prot,
                allowed_protections: vec![prot],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 16,
        },
    );
    map
}

#[test]
fn async_client_put_quorum_prunes_pending_overloaded_slot() {
    use crate::async_client::AsyncSnodeCompletion;
    use shinkansen::bearer::QueueBearer;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};
    use shinkansen::transport::Budget;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct QuorumPutHandler {
        attempts: Arc<AtomicUsize>,
        overload: bool,
    }

    impl RpcHandler for QuorumPutHandler {
        fn name(&self) -> &'static str {
            "pool_put_ver"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_PUT_VER
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            if self.overload {
                Reply::err(CODE_OVERLOADED, "busy").into()
            } else {
                Reply::ok(Vec::new()).into()
            }
        }
    }

    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ports = [19101u16, 19102, 19103];
    let client_addr: SocketAddr = "127.0.0.1:19991".parse().unwrap();
    let mut client =
        AsyncSnodeClient::from_map_sansio(multi_node_sansio_map(&ports, prot), 128)
            .with_timeout_ms(500);

    let mut servers: HashMap<SocketAddr, (Session<QueueBearer>, Arc<AtomicUsize>)> = HashMap::new();
    for (idx, &port) in ports.iter().enumerate() {
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut sess = Session::server(QueueBearer::new(4096, 64), Budget::new(32, 1500));
        sess.add_handler(Box::new(QuorumPutHandler {
            attempts: Arc::clone(&attempts),
            overload: idx == 0,
        }));
        servers.insert(addr, (sess, attempts));
    }
    let overloaded_addr: SocketAddr = "127.0.0.1:19101".parse().unwrap();
    let overloaded_attempts = Arc::clone(&servers[&overloaded_addr].1);

    let mut out: Vec<AsyncSnodeCompletion> = Vec::new();
    let op_id = client
        .submit_put_protected(1, 11, b"quorum-put", &prot, 200)
        .expect("submit put");

    // Step 1: deliver client handshake + request to all servers, but hold back
    // ok-server replies until replica 0's CODE_OVERLOADED is processed first.
    let mut pkts = Vec::new();
    let mut held_ok_replies = Vec::new();
    for _ in 0..4 {
        client.poll_into(200, &mut out);
        pkts.clear();
        client.drain_tx(&mut pkts);
        for (dst, data) in pkts.drain(..) {
            if let Some((sess, _)) = servers.get_mut(&dst) {
                sess.bearer_ref_mut().push_rx(client_addr, data);
            }
        }
        for (&src, (sess, attempts)) in &mut servers {
            let _ = sess.poll(200);
            pkts.clear();
            sess.bearer_ref_mut().drain_tx(&mut pkts);
            let hold = src != overloaded_addr && attempts.load(Ordering::Relaxed) > 0;
            for (_, data) in pkts.drain(..) {
                if hold {
                    held_ok_replies.push((src, data));
                } else {
                    client.push_rx(src, data);
                }
            }
        }
    }
    assert!(out.is_empty(), "ok replies still held back");
    assert_eq!(overloaded_attempts.load(Ordering::Relaxed), 1);
    assert!(
        client
            .peers
            .values()
            .any(|p| p.pending.iter().any(|&(id, _)| id == op_id)),
        "expected overloaded slot to be parked in peer.pending"
    );

    // Step 2: deliver held ok replies from replicas 1 & 2; w=2 finishes early.
    for (src, data) in held_ok_replies.drain(..) {
        client.push_rx(src, data);
    }
    client.poll_into(200, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op_id);
    assert!(matches!(
        out[0].outcome,
        AsyncSnodeOutcome::PutOk {
            acked: 2,
            degraded: true
        }
    ));
    assert_eq!(client.in_flight(), 0);
    assert!(
        client
            .peers
            .values()
            .all(|p| p.pending.iter().all(|&(id, _)| id != op_id)),
        "stale pending entry must be pruned immediately on quorum completion"
    );

    // Step 3: advancing past retry_at_ms must NOT send a stale retry to replica 0.
    client.poll_into(250, &mut out);
    pkts.clear();
    client.drain_tx(&mut pkts);
    for (dst, data) in pkts.drain(..) {
        if let Some((sess, _)) = servers.get_mut(&dst) {
            sess.bearer_ref_mut().push_rx(client_addr, data);
        }
    }
    for (sess, _) in servers.values_mut() {
        let _ = sess.poll(250);
    }
    assert_eq!(overloaded_attempts.load(Ordering::Relaxed), 1);
}

#[test]
fn async_client_timeout_during_overloaded_backoff_clamps_deadline_and_prunes() {
    use crate::async_client::AsyncSnodeCompletion;
    use shinkansen::bearer::QueueBearer;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};
    use shinkansen::transport::Budget;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct AlwaysBusy(Arc<AtomicUsize>);
    impl RpcHandler for AlwaysBusy {
        fn name(&self) -> &'static str {
            "pool_put_ver"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_PUT_VER
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            self.0.fetch_add(1, Ordering::Relaxed);
            Reply::err(CODE_OVERLOADED, "busy").into()
        }
    }

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let server_addr: SocketAddr = "127.0.0.1:19110".parse().unwrap();
    let client_addr: SocketAddr = "127.0.0.1:19992".parse().unwrap();
    let mut client =
        AsyncSnodeClient::from_map_sansio(single_node_sansio_map(19110, prot), 64)
            .with_timeout_ms(2);

    let attempts = Arc::new(AtomicUsize::new(0));
    let mut server = Session::server(QueueBearer::new(4096, 64), Budget::new(32, 1500));
    server.add_handler(Box::new(AlwaysBusy(Arc::clone(&attempts))));

    let pump = |client: &mut AsyncSnodeClient<QueueBearer>,
                server: &mut Session<QueueBearer>,
                now: u64,
                out: &mut Vec<AsyncSnodeCompletion>| {
        let mut pkts = Vec::new();
        for _ in 0..4 {
            client.poll_into(now, out);
            pkts.clear();
            client.drain_tx(&mut pkts);
            let mut moved = !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                server.bearer_ref_mut().push_rx(client_addr, data);
            }
            let _ = server.poll(now);
            server.bearer_ref_mut().drain_tx(&mut pkts);
            moved |= !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                client.push_rx(server_addr, data);
            }
            client.poll_into(now, out);
            if !moved {
                break;
            }
        }
    };

    let mut out = Vec::new();
    let op_id = client
        .submit_put_protected(1, 12, b"short-timeout", &prot, 100)
        .expect("submit");
    // Attempt 1 at t=100 -> retry_at=101 (< deadline 102).
    pump(&mut client, &mut server, 100, &mut out);
    assert!(out.is_empty());
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    assert_eq!(client.next_deadline_ms(), Some(101));

    // Attempt 2 at t=101 -> retry_at=103 (> deadline 102); next_deadline_ms clamps to 102.
    pump(&mut client, &mut server, 101, &mut out);
    assert!(out.is_empty());
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(client.next_deadline_ms(), Some(102));

    // Timeout fires at t=102; peer.pending must have no stale entry.
    client.poll_into(102, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op_id);
    assert!(matches!(
        out[0].outcome,
        AsyncSnodeOutcome::Error(SnodeClientError::QuorumNotReached {
            acked: 0,
            need: 1,
            last_status_code: Some(CODE_OVERLOADED),
            ..
        })
    ));
    assert_eq!(client.in_flight(), 0);
    assert!(
        client.peers.values().all(|p| p.pending.is_empty()),
        "timeout must prune pending retry entries"
    );
}

#[test]
fn async_client_get_overloaded_retry_and_exhaustion() {
    use crate::async_client::{AsyncSnodeCompletion, MAX_OVERLOADED_RETRIES};
    use shinkansen::bearer::QueueBearer;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};
    use shinkansen::transport::Budget;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    struct OverloadedGetHandler {
        attempts: Arc<Mutex<HashMap<ChunkId, usize>>>,
        overload_first: HashMap<ChunkId, usize>,
    }

    impl RpcHandler for OverloadedGetHandler {
        fn name(&self) -> &'static str {
            "pool_get_ver"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_GET_VER
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            let chunk_id = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
            let mut map = self.attempts.lock().expect("lock");
            let count = map.entry(chunk_id).or_insert(0);
            *count += 1;
            let limit = self.overload_first.get(&chunk_id).copied().unwrap_or(0);
            if *count <= limit {
                Reply::err(CODE_OVERLOADED, "read-busy").into()
            } else {
                let mut body = Vec::with_capacity(VERSION_HEADER_WIRE_LEN + 7);
                body.extend_from_slice(&5u64.to_le_bytes());
                body.extend_from_slice(&1u32.to_le_bytes());
                body.extend_from_slice(b"get-ok!");
                Reply::ok(body).into()
            }
        }
    }

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let server_addr: SocketAddr = "127.0.0.1:19120".parse().unwrap();
    let client_addr: SocketAddr = "127.0.0.1:19993".parse().unwrap();
    let mut client =
        AsyncSnodeClient::from_map_sansio(single_node_sansio_map(19120, prot), 64)
            .with_timeout_ms(500);

    let attempts = Arc::new(Mutex::new(HashMap::new()));
    let mut overload_first = HashMap::new();
    overload_first.insert(1u128, 2usize);
    overload_first.insert(2u128, usize::MAX);

    let mut server = Session::server(QueueBearer::new(4096, 64), Budget::new(32, 1500));
    server.add_handler(Box::new(OverloadedGetHandler {
        attempts: Arc::clone(&attempts),
        overload_first,
    }));

    let run_until_done = |client: &mut AsyncSnodeClient<QueueBearer>,
                          server: &mut Session<QueueBearer>,
                          start: u64|
     -> AsyncSnodeCompletion {
        let mut out = Vec::new();
        let mut pkts = Vec::new();
        for now in start..(start + 200) {
            for _ in 0..4 {
                client.poll_into(now, &mut out);
                pkts.clear();
                client.drain_tx(&mut pkts);
                let mut moved = !pkts.is_empty();
                for (_, data) in pkts.drain(..) {
                    server.bearer_ref_mut().push_rx(client_addr, data);
                }
                let _ = server.poll(now);
                server.bearer_ref_mut().drain_tx(&mut pkts);
                moved |= !pkts.is_empty();
                for (_, data) in pkts.drain(..) {
                    client.push_rx(server_addr, data);
                }
                client.poll_into(now, &mut out);
                if !moved || !out.is_empty() {
                    break;
                }
            }
            if !out.is_empty() {
                return out.remove(0);
            }
        }
        panic!("op did not finish within virtual window");
    };

    let op_ok = client
        .submit_get_protected(1, 1, &prot, 500)
        .expect("submit get ok");
    let c1 = run_until_done(&mut client, &mut server, 500);
    assert_eq!(c1.op_id, op_ok);
    match c1.outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, b"get-ok!"),
        other => panic!("expected GetOk, got {other:?}"),
    }
    assert_eq!(attempts.lock().expect("lock").get(&1).copied(), Some(3));

    let op_fail = client
        .submit_get_protected(1, 2, &prot, 600)
        .expect("submit get fail");
    let c2 = run_until_done(&mut client, &mut server, 600);
    assert_eq!(c2.op_id, op_fail);
    match c2.outcome {
        AsyncSnodeOutcome::Error(SnodeClientError::AllReplicasFailed {
            chunk_id,
            last_error,
            last_status_code,
        }) => {
            assert_eq!(chunk_id, 2);
            assert_eq!(last_status_code, Some(CODE_OVERLOADED));
            assert!(last_error.contains("read-busy"), "last_error={last_error}");
        }
        other => panic!("expected AllReplicasFailed(CODE_OVERLOADED), got {other:?}"),
    }
    assert_eq!(
        attempts.lock().expect("lock").get(&2).copied(),
        Some(usize::from(MAX_OVERLOADED_RETRIES) + 1)
    );
}

#[test]
fn schedule_overloaded_retry_saturates_at_u64_max_and_skips_past_deadline() {
    use crate::async_client::{OpKind, OpSlot, OpState, SlotState};
    use shinkansen::rpc::dispatch::CODE_OVERLOADED;

    let mut op = OpState {
        kind: OpKind::Put,
        op_code: crate::OP_POOL_PUT_VER,
        chunk_id: 9,
        epoch: 1,
        need: 1,
        full_n: 1,
        target_count: 1,
        deadline_ms: u64::MAX,
        shared_payload: Vec::new(),
        slots: vec![OpSlot {
            state: SlotState::InFlight(1),
            stream_buf: b"stale".to_vec(),
            overloaded_retries: 0,
            retry_at_ms: 0,
            payload: None,
            shard_idx: 0,
        }],
        acked: 0,
        remaining: 1,
        max_len: 0,
        degraded: false,
        last_error: String::new(),
        last_status_code: None,
        priority_rpc_error: None,
        not_found_error: None,
        saw_stale: false,
        versioned_reads: Vec::new(),
        stripe: None,
    };

    assert!(op.schedule_overloaded_retry(0, u64::MAX - 1, CODE_OVERLOADED, "edge"));
    assert_eq!(op.slots[0].retry_at_ms, u64::MAX);
    assert_eq!(op.slots[0].state, SlotState::Pending);
    assert!(op.slots[0].stream_buf.is_empty());
    assert_eq!(op.last_status_code, Some(CODE_OVERLOADED));
    assert_eq!(op.last_error, "rpc error (code=0xff2): edge");

    // Once now_ms >= deadline_ms, retry is skipped immediately.
    assert!(!op.schedule_overloaded_retry(0, u64::MAX, CODE_OVERLOADED, "past"));
}

#[test]
fn async_client_stream_chunk_err_overloaded_clears_stream_buf() {
    use crate::async_client::AsyncSnodeCompletion;
    use shinkansen::bearer::QueueBearer;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED};
    use shinkansen::transport::Budget;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct PartialThenOkStream(Arc<AtomicUsize>);
    impl RpcHandler for PartialThenOkStream {
        fn name(&self) -> &'static str {
            "pool_get_ver"
        }
        fn tag(&self) -> u8 {
            crate::OP_POOL_GET_VER
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            let n = self.0.fetch_add(1, Ordering::Relaxed);
            if n == 0 {
                HandlerOutcome::Stream(vec![
                    Reply::Chunk {
                        body: Bytes::from_static(b"partial-stale-bytes"),
                    },
                    Reply::ChunkErr {
                        code: CODE_OVERLOADED,
                        message: "stream-busy".to_string(),
                    },
                ])
            } else {
                let mut body = Vec::with_capacity(VERSION_HEADER_WIRE_LEN + 5);
                body.extend_from_slice(&9u64.to_le_bytes());
                body.extend_from_slice(&2u32.to_le_bytes());
                body.extend_from_slice(b"clean");
                HandlerOutcome::Stream(vec![Reply::Chunk {
                    body: Bytes::from(body),
                }])
            }
        }
    }

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let server_addr: SocketAddr = "127.0.0.1:19130".parse().unwrap();
    let client_addr: SocketAddr = "127.0.0.1:19994".parse().unwrap();
    let mut client =
        AsyncSnodeClient::from_map_sansio(single_node_sansio_map(19130, prot), 64)
            .with_timeout_ms(500);

    let attempts = Arc::new(AtomicUsize::new(0));
    let mut server = Session::server(QueueBearer::new(4096, 64), Budget::new(32, 1500));
    server.add_handler(Box::new(PartialThenOkStream(Arc::clone(&attempts))));

    let op_id = client
        .submit_get_protected(1, 33, &prot, 900)
        .expect("submit get");

    let mut out: Vec<AsyncSnodeCompletion> = Vec::new();
    let mut pkts = Vec::new();
    for now in 900u64..950 {
        for _ in 0..4 {
            client.poll_into(now, &mut out);
            pkts.clear();
            client.drain_tx(&mut pkts);
            let mut moved = !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                server.bearer_ref_mut().push_rx(client_addr, data);
            }
            let _ = server.poll(now);
            server.bearer_ref_mut().drain_tx(&mut pkts);
            moved |= !pkts.is_empty();
            for (_, data) in pkts.drain(..) {
                client.push_rx(server_addr, data);
            }
            client.poll_into(now, &mut out);
            if !moved || !out.is_empty() {
                break;
            }
        }
        if !out.is_empty() {
            break;
        }
    }

    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op_id);
    match &out[0].outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, b"clean"),
        other => panic!("expected clean GetOk, got {other:?}"),
    }
}

#[test]
fn append_replicated_does_not_resend_to_already_acked_replica_on_overload_retry() {
    use cnode::map::{
        DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
        PoolPolicy,
    };
    use diskio::{DeviceClass, FlushPolicy};
    use morze_client_core::now_ms;
    use shinkansen::bearer::iouring_batch::BatchIoUring;
    use shinkansen::client::session::Session;
    use shinkansen::transport::Budget;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use std::collections::BTreeMap;
    use std::net::UdpSocket;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    struct AppendMock {
        tag: u8,
        calls: Arc<AtomicUsize>,
        overload_calls: usize,
        offset_mismatch_on_repeat: bool,
        mark_acked: Option<Arc<AtomicBool>>,
        wait_for_acked: Option<Arc<AtomicBool>>,
    }
    impl RpcHandler for AppendMock {
        fn name(&self) -> &'static str {
            "mock_append"
        }
        fn tag(&self) -> u8 {
            self.tag
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            let n = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
            let body_len = (req.payload.len().saturating_sub(28)) as u64;
            if n <= self.overload_calls {
                return Reply::err(
                    shinkansen::rpc::dispatch::CODE_OVERLOADED,
                    "pool_append refused: overloaded",
                )
                .into();
            }
            if self.offset_mismatch_on_repeat && n > 1 {
                return Reply::err(crate::CODE_OFFSET_MISMATCH, "offset mismatch").into();
            }
            if let Some(ref flag) = self.wait_for_acked {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
                while !flag.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
                    std::thread::yield_now();
                }
            }
            if let Some(ref flag) = self.mark_acked {
                flag.store(true, Ordering::Release);
            }
            Reply::ok(body_len.to_le_bytes().to_vec()).into()
        }
    }

    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut map = ClusterMap::new(1);
    let mut servers = Vec::new();
    let mut calls = Vec::new();
    let stop = Arc::new(AtomicBool::new(false));
    let replica1_acked = Arc::new(AtomicBool::new(false));

    for nid in 1u64..=3 {
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = sock.local_addr().unwrap();
        drop(sock);
        let c = Arc::new(AtomicUsize::new(0));
        calls.push(Arc::clone(&c));
        let stop_t = Arc::clone(&stop);
        let mark_acked = (nid == 1).then(|| Arc::clone(&replica1_acked));
        let wait_for_acked = (nid == 2).then(|| Arc::clone(&replica1_acked));
        let (tx, rx) = std::sync::mpsc::channel();
        let h = std::thread::spawn(move || {
            let bearer = BatchIoUring::bind(addr, 65_507).expect("bind bearer");
            let mut srv = Session::server(bearer, Budget::new(32, 1500));
            srv.add_handler(Box::new(AppendMock {
                tag: crate::OP_POOL_APPEND,
                calls: c,
                overload_calls: match nid {
                    1 => 0,
                    2 => 1,
                    _ => usize::MAX,
                },
                offset_mismatch_on_repeat: nid == 1,
                mark_acked,
                wait_for_acked,
            }));
            let _ = tx.send(());
            while !stop_t.load(Ordering::Relaxed) {
                let _ = srv.poll(now_ms());
                std::thread::yield_now();
            }
        });
        rx.recv().expect("server started");
        servers.push(h);

        let mut devices = BTreeMap::new();
        devices.insert(
            nid,
            DeviceRecord {
                device_id: nid,
                udp_port: addr.port(),
                caps: DriveCaps {
                    device_class: DeviceClass::Nvme,
                    alloc_unit_bytes: 64 * 1024,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1_000_000,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: None,
            },
        );
        map.nodes.insert(
            nid,
            NodeRecord {
                node_id: nid,
                addr: "127.0.0.1".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), format!("r{nid}"))]),
                state: NodeState::Up,
                lease_until_ms: 100_000,
                down_since_ms: None,
                devices,
            },
        );
    }

    map.pools.insert(
        1,
        Pool {
            pool_id: 1,
            name: "rep".to_string(),
            policy: PoolPolicy {
                device_class: Some(DeviceClass::Nvme),
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::None,
                default_protection: prot,
                allowed_protections: vec![prot],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 64,
        },
    );
    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut client = SnodeClient::from_map(&anchor, map).expect("client");
    let (new_len, degraded) = client
        .append_replicated_checked(1, 777, 0, b"hello-append-retry", &prot)
        .expect("append must succeed without resending to already-acked replica");
    assert_eq!(new_len, b"hello-append-retry".len() as u64);
    assert!(degraded);
    assert_eq!(
        calls[0].load(Ordering::Relaxed),
        1,
        "replica 1 must be called only once"
    );
    assert_eq!(
        calls[1].load(Ordering::Relaxed),
        2,
        "overloaded replica 2 must be retried once"
    );

    stop.store(true, Ordering::Relaxed);
    for h in servers {
        let _ = h.join();
    }
}

#[test]
fn get_replicated_isolates_malformed_replica_reply() {
    use cnode::map::{
        DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
        PoolPolicy,
    };
    use diskio::{DeviceClass, FlushPolicy};
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use shinkansen::transport::Budget;
    use std::collections::BTreeMap;
    use std::net::UdpSocket;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct GetMock {
        tag: u8,
        reply: Vec<u8>,
        delay_ms: u64,
    }
    impl RpcHandler for GetMock {
        fn name(&self) -> &'static str {
            "mock_get_ver"
        }
        fn tag(&self) -> u8 {
            self.tag
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            if self.delay_ms > 0 {
                std::thread::sleep(std::time::Duration::from_millis(self.delay_ms));
            }
            Reply::ok(self.reply.clone()).into()
        }
    }

    fn versioned_body(epoch: u64, seq: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(VERSION_HEADER_WIRE_LEN + payload.len());
        out.extend_from_slice(&epoch.to_le_bytes());
        out.extend_from_slice(&seq.to_le_bytes());
        out.extend_from_slice(payload);
        out
    }

    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut map = ClusterMap::new(1);
    let mut servers = Vec::new();
    let stop = Arc::new(AtomicBool::new(false));

    // Replica 1 replies immediately with malformed garbage (< 12 bytes).
    // Replica 2 replies with an older valid version.
    // Replica 3 replies slightly later with the newest valid version.
    let replies = [
        (b"bad".to_vec(), 0u64),
        (versioned_body(1, 1, b"stale-data"), 0u64),
        (versioned_body(2, 5, b"fresh-data"), 20u64),
    ];

    for (idx, (reply, delay_ms)) in replies.into_iter().enumerate() {
        let nid = (idx + 1) as u64;
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = sock.local_addr().unwrap();
        drop(sock);
        let stop_t = Arc::clone(&stop);
        let (tx, rx) = std::sync::mpsc::channel();
        let h = std::thread::spawn(move || {
            let bearer = BatchIoUring::bind(addr, 65_507).expect("bind bearer");
            let mut srv = Session::server(bearer, Budget::new(32, 1500));
            srv.add_handler(Box::new(GetMock {
                tag: crate::OP_POOL_GET_VER,
                reply,
                delay_ms,
            }));
            let _ = tx.send(());
            while !stop_t.load(Ordering::Relaxed) {
                let _ = srv.poll(now_ms());
                std::thread::yield_now();
            }
        });
        rx.recv().expect("server started");
        servers.push(h);

        let mut devices = BTreeMap::new();
        devices.insert(
            nid,
            DeviceRecord {
                device_id: nid,
                udp_port: addr.port(),
                caps: DriveCaps {
                    device_class: DeviceClass::Nvme,
                    alloc_unit_bytes: 64 * 1024,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1_000_000,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: None,
            },
        );
        map.nodes.insert(
            nid,
            NodeRecord {
                node_id: nid,
                addr: "127.0.0.1".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), format!("r{nid}"))]),
                state: NodeState::Up,
                lease_until_ms: 100_000,
                down_since_ms: None,
                devices,
            },
        );
    }

    map.pools.insert(
        1,
        Pool {
            pool_id: 1,
            name: "rep".to_string(),
            policy: PoolPolicy {
                device_class: Some(DeviceClass::Nvme),
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::None,
                default_protection: prot,
                allowed_protections: vec![prot],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 64,
        },
    );
    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut client = SnodeClient::from_map(&anchor, map).expect("client");
    let got = client
        .get_replicated(1, 555, &prot)
        .expect("read quorum must survive one malformed replica reply");
    assert_eq!(got, b"fresh-data");

    stop.store(true, Ordering::Relaxed);
    for h in servers {
        let _ = h.join();
    }
}

#[test]
fn call_fanout_per_target_sends_distinct_payloads_concurrently() {
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use shinkansen::transport::Budget;
    use std::net::UdpSocket;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};

    struct EchoBarrier {
        tag: u8,
        barrier: Arc<Barrier>,
        prefix: u8,
    }
    impl RpcHandler for EchoBarrier {
        fn name(&self) -> &'static str {
            "echo_barrier"
        }
        fn tag(&self) -> u8 {
            self.tag
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            // Synchronization proves requests arrived concurrently rather than sequentially.
            self.barrier.wait();
            let mut out = Vec::with_capacity(1 + req.payload.len());
            out.push(self.prefix);
            out.extend_from_slice(req.payload);
            Reply::ok(out).into()
        }
    }

    let op = 0x7Eu8;
    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(3));
    let mut servers = Vec::new();
    let mut requests = Vec::new();

    for i in 0..3u8 {
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = sock.local_addr().unwrap();
        drop(sock);
        let stop_t = Arc::clone(&stop);
        let barrier_t = Arc::clone(&barrier);
        let (tx, rx) = std::sync::mpsc::channel();
        let h = std::thread::spawn(move || {
            let bearer = BatchIoUring::bind(addr, 65_507).expect("bind bearer");
            let mut srv = Session::server(bearer, Budget::new(32, 1500));
            srv.add_handler(Box::new(EchoBarrier {
                tag: op,
                barrier: barrier_t,
                prefix: i,
            }));
            let _ = tx.send(());
            while !stop_t.load(Ordering::Relaxed) {
                let _ = srv.poll(now_ms());
                std::thread::yield_now();
            }
        });
        rx.recv().expect("server started");
        servers.push(h);
        requests.push(((addr, 0u8), format!("target-{i}").into_bytes()));
    }

    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut client = SnodeClient::from_map(&anchor, ClusterMap::new(1))
        .expect("client")
        .with_timeout_ms(2_000);

    let ts = now_ms();
    let op_ids: Vec<_> = requests
        .iter()
        .map(|&(addr, ref payload)| {
            client
                .inner
                .submit_direct_op_at(addr, op, 1, payload.clone(), ts)
                .expect("submit direct op")
        })
        .collect();
    let outcomes = client.run_many(&op_ids);
    assert_eq!(outcomes.len(), 3);
    for (i, outcome) in outcomes.into_iter().enumerate() {
        let data = match outcome {
            AsyncSnodeOutcome::GetOk { data } => data,
            other => panic!("unexpected outcome for target {i}: {other:?}"),
        };
        let expected = [vec![i as u8], format!("target-{i}").into_bytes()].concat();
        assert_eq!(data, expected);
    }

    // Ensure Drop/disconnect_rdma is a safe no-op when RDMA is not enabled.
    client.disconnect_rdma();
    drop(client);

    stop.store(true, Ordering::Relaxed);
    for h in servers {
        let _ = h.join();
    }
}

#[test]
fn disconnect_rdma_sends_best_effort_disconnect_and_evicts_qps() {
    use morze_rdma::wire::{RdmaEndpointInfo, RdmaTransport, OP_RDMA_DISCONNECT};
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use shinkansen::transport::Budget;
    use std::net::UdpSocket;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::Arc;

    struct DisconnectSpy {
        seen_qp_id: Arc<AtomicU32>,
    }
    impl RpcHandler for DisconnectSpy {
        fn name(&self) -> &'static str {
            "disconnect_spy"
        }
        fn tag(&self) -> u8 {
            OP_RDMA_DISCONNECT
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            if req.payload.len() == 4 {
                let qp_id = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
                self.seen_qp_id.store(qp_id, Ordering::Release);
            }
            Reply::ok(b"ok".to_vec()).into()
        }
    }

    let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = sock.local_addr().unwrap();
    drop(sock);
    let stop = Arc::new(AtomicBool::new(false));
    let seen_qp_id = Arc::new(AtomicU32::new(0));
    let stop_t = Arc::clone(&stop);
    let seen_t = Arc::clone(&seen_qp_id);
    let (tx, rx) = std::sync::mpsc::channel();
    let h = std::thread::spawn(move || {
        let bearer = BatchIoUring::bind(addr, 65_507).expect("bind bearer");
        let mut srv = Session::server(bearer, Budget::new(16, 1500));
        srv.add_handler(Box::new(DisconnectSpy { seen_qp_id: seen_t }));
        let _ = tx.send(());
        while !stop_t.load(Ordering::Relaxed) {
            let _ = srv.poll(now_ms());
            std::thread::yield_now();
        }
    });
    rx.recv().expect("server started");

    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:9".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut client = SnodeClient::from_map(&anchor, ClusterMap::new(1)).expect("client");
    let connected_key = (addr, 0u8);
    let unconnected_key = ("127.0.0.1:1".parse().unwrap(), 0u8);
    client
        .inner
        .ensure_peer(connected_key)
        .expect("ensure peer");
    let mut state = crate::RdmaClientState::new_unopened(crate::RdmaClientConfig::new("mock0"));
    let ep = RdmaEndpointInfo {
        qpn: 77,
        psn: 0,
        gid: [0u8; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    state.insert_qp(connected_key, 4242, ep);
    state.insert_qp(unconnected_key, 9999, ep);
    client.inner.rdma_state = Some(state);

    client.disconnect_rdma();
    assert_eq!(seen_qp_id.load(Ordering::Acquire), 4242);
    assert_eq!(client.rdma_state().unwrap().qp_count(), 0);
    // Unconnected target must not have had a session opened just for disconnect.
    assert!(!client.inner.peers.contains_key(&unconnected_key));

    stop.store(true, Ordering::Relaxed);
    let _ = h.join();
}
