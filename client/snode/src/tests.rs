use super::*;

#[test]
fn versioned_encode_decode_roundtrip() {
    let encoded = encode_versioned_data(42, 7, b"hello");
    assert_eq!(encoded.len(), VERSION_HEADER_LEN + 5);
    assert_eq!(&encoded[..4], VERSION_MAGIC);
    let (ver, data) = decode_versioned_data(&encoded);
    assert_eq!(ver, (42, 7));
    assert_eq!(data, b"hello");
}

#[test]
fn decode_unversioned_falls_back_to_zero() {
    let raw = b"legacy unversioned payload";
    let (ver, data) = decode_versioned_data(raw);
    assert_eq!(ver, (0, 0));
    assert_eq!(data, raw);
}

#[test]
fn select_highest_version_picks_max_epoch_then_seq() {
    let reads = vec![
        ((1, 10), b"old-epoch".to_vec()),
        ((2, 1), b"newer-epoch-low-seq".to_vec()),
        ((2, 5), b"newest".to_vec()),
        ((0, 0), b"unversioned".to_vec()),
    ];
    let best = select_highest_version(reads).expect("non-empty");
    assert_eq!(best.0, (2, 5));
    assert_eq!(best.1, b"newest");
}

#[test]
fn select_highest_version_equal_version_prefers_longest() {
    let reads = vec![
        ((0, 0), vec![0xAA; 100]),
        ((0, 0), vec![0xBB; 150]),
        ((0, 0), vec![0xCC; 120]),
    ];
    let best = select_highest_version(reads).expect("non-empty");
    assert_eq!(best.0, (0, 0));
    assert_eq!(best.1.len(), 150);
    assert_eq!(best.1[0], 0xBB);

    let same_nonzero = vec![
        ((3, 9), b"short".to_vec()),
        ((3, 9), b"much-longer".to_vec()),
    ];
    let best = select_highest_version(same_nonzero).expect("non-empty");
    assert_eq!(best.0, (3, 9));
    assert_eq!(best.1, b"much-longer");
}

#[test]
fn encode_append_payload_layout() {
    let pool_id: PoolId = 7;
    let chunk_id: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
    let offset: u64 = 4096;
    let data = b"append-bytes";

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
}

#[test]
fn encode_get_range_payload_layout() {
    let pool_id: PoolId = 7;
    let chunk_id: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
    let offset: u64 = 4096;
    let len: u32 = 1024;

    let encoded = encode_get_range_payload(pool_id, chunk_id, offset, len);
    assert_eq!(encoded.len(), 32);
    assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), pool_id);
    assert_eq!(
        ChunkId::from_le_bytes(encoded[4..20].try_into().unwrap()),
        chunk_id
    );
    assert_eq!(
        u64::from_le_bytes(encoded[20..28].try_into().unwrap()),
        offset
    );
    assert_eq!(u32::from_le_bytes(encoded[28..32].try_into().unwrap()), len);
}

#[test]
fn decode_u64_reply_validates_length() {
    assert_eq!(
        decode_u64_reply(&123456789u64.to_le_bytes()).unwrap(),
        123456789
    );
    assert!(matches!(
        decode_u64_reply(&[0u8; 7]),
        Err(SnodeClientError::MalformedResponse(_))
    ));
    assert!(matches!(
        decode_u64_reply(&[0u8; 9]),
        Err(SnodeClientError::MalformedResponse(_))
    ));
    assert!(matches!(
        decode_u64_reply(&[]),
        Err(SnodeClientError::MalformedResponse(_))
    ));
}

#[test]
fn fanout_result_preserves_priority_rpc_errors() {
    let mut r = FanoutResult::default();
    assert!(!r.degraded);
    r.record_rpc_error(CODE_STALE_EPOCH, "stale".to_string());
    assert!(r.stale);
    assert!(r.degraded);
    assert!(r.priority_rpc_error.is_none());

    r.record_rpc_error(CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string());
    assert_eq!(
        r.priority_rpc_error,
        Some((CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string()))
    );

    r.record_rpc_error(0x0002, "not found".to_string());
    assert_eq!(
        r.priority_rpc_error,
        Some((CODE_OFFSET_MISMATCH, "expected 100 got 64".to_string()))
    );

    r.record_rpc_error(CODE_SEALED, "chunk sealed".to_string());
    assert_eq!(
        r.priority_rpc_error,
        Some((CODE_SEALED, "chunk sealed".to_string()))
    );
}

#[test]
fn scratch_payload_writers_match_wire_layout() {
    let pool_id: PoolId = 9;
    let chunk_id: ChunkId = 0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00;
    let mut buf = Vec::new();

    write_append_payload(&mut buf, pool_id, chunk_id, 4096, b"hello");
    assert_eq!(
        buf,
        encode_append_payload(pool_id, chunk_id, 4096, b"hello")
    );

    let cap = buf.capacity();
    write_get_range_payload(&mut buf, pool_id, chunk_id, 512, 1024);
    assert_eq!(buf, encode_get_range_payload(pool_id, chunk_id, 512, 1024));
    assert!(buf.capacity() >= cap);

    write_versioned_put_payload(&mut buf, pool_id, chunk_id, 7, 3, b"xyz");
    let expected_ver = encode_versioned_data(7, 3, b"xyz");
    assert_eq!(buf, encode_put_payload(pool_id, chunk_id, &expected_ver));
}

#[test]
fn initial_write_seq_is_nonzero_and_time_seeded() {
    let before = (now_ms() & 0xFFFF_FFFF) as u32;
    let seq = initial_write_seq();
    let after = (now_ms() & 0xFFFF_FFFF) as u32;
    assert_ne!(seq, 0);
    if before <= after {
        assert!(
            seq >= before && seq <= after,
            "seq={seq} not in [{before}, {after}]"
        );
    } else {
        assert!(seq >= before || seq <= after);
    }
}

#[test]
fn read_quorum_overlaps_write_quorum() {
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    assert_eq!(read_quorum(&rep32), 2);
    assert_eq!(full_replica_count(&rep32), 3);
    let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
    assert_eq!(read_quorum(&rep33), 1);
    let rep31 = ProtectionSpec::Replicate { n: 3, w: 1 };
    assert_eq!(read_quorum(&rep31), 3);
    let ec42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 65536,
    };
    assert_eq!(full_replica_count(&ec42), 6);
    let ulrc = ProtectionSpec::UniformLrc {
        k: 16,
        l: 2,
        g: 3,
        stripe_unit: 4096,
    };
    assert_eq!(full_replica_count(&ulrc), 21);
    assert_eq!(write_quorum(&ulrc), 16);
    assert_eq!(read_quorum(&ulrc), 16);
    assert_eq!(
        ProtectionKey::from(ulrc),
        ProtectionKey::UniformLrc {
            k: 16,
            l: 2,
            g: 3,
            stripe_unit: 4096,
        }
    );
}

#[test]
fn chunk_lane_for_matches_chunk_shard_modulo_lanes() {
    let pg_count = 1024;
    let shard_count = 8;
    let lanes = 4u8;
    for id in 0u128..64 {
        let expected = (chunk_shard(id, pg_count, shard_count) % lanes as usize) as u8;
        assert_eq!(chunk_lane_for(id, pg_count, shard_count, lanes), expected);
        assert_eq!(chunk_lane_for(id, pg_count, shard_count, 1), 0);
        assert_eq!(chunk_lane_for(id, pg_count, shard_count, 0), 0);
    }
}

#[test]
fn route_session_addr_single_port_vs_port_per_lane() {
    let base: SocketAddr = "10.77.0.1:9400".parse().unwrap();
    for lane in 0u8..4 {
        assert_eq!(route_session_addr(base, lane, false), base);
    }
    for lane in 0u8..4 {
        assert_eq!(
            route_session_addr(base, lane, true),
            SocketAddr::new(base.ip(), 9400 + lane as u16)
        );
    }
}

#[test]
fn merge_list_chunks_sorts_dedups_and_truncates() {
    let mut chunks = vec![9, 3, 5, 3, 1, 7, 5, 2, 8];
    merge_list_chunks(&mut chunks, 4);
    assert_eq!(chunks, vec![1, 2, 3, 5]);
}

#[test]
fn pg_keyed_placement_cache_reuses_entries_across_1000_chunks() {
    use cnode::map::{
        DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
        PoolPolicy,
    };
    use diskio::{DeviceClass, FlushPolicy};
    use std::collections::BTreeMap;

    let pg_count = 64u64;
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut map = ClusterMap::new(1);
    for i in 1u64..=4 {
        let mut devices = BTreeMap::new();
        devices.insert(
            i,
            DeviceRecord {
                device_id: i,
                udp_port: 9000 + i as u16,
                caps: DriveCaps {
                    device_class: DeviceClass::Nvme,
                    alloc_unit_bytes: 4 * 1024 * 1024,
                    lanes: 4,
                },
                shard_count: 64,
                capacity_bytes: 1_000_000_000,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: None,
            },
        );
        map.nodes.insert(
            i,
            NodeRecord {
                node_id: i,
                addr: format!("127.0.0.{i}"),
                failure_domain: FailureDomain(vec![("host".to_string(), format!("host-{i}"))]),
                state: NodeState::Up,
                lease_until_ms: 60_000,
                devices,
            },
        );
    }
    map.pools.insert(
        1,
        Pool {
            pool_id: 1,
            name: "default".to_string(),
            pg_count,
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "host".to_string(),
                flush_policy: FlushPolicy::Fsync,
                default_protection: prot,
                allowed_protections: vec![prot],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
        },
    );

    let mut client = AsyncSnodeClient::from_map(map);
    let mut first_idx_by_pg: HashMap<PgId, usize> = HashMap::new();
    for chunk_id in 0u128..1_000 {
        let pg_id = chunk_pg(chunk_id, pg_count);
        let idx = client.resolve_cached_targets(1, chunk_id, &prot, 2).unwrap();
        let first = *first_idx_by_pg.entry(pg_id).or_insert(idx);
        assert_eq!(idx, first, "chunk {chunk_id} (pg {pg_id}) missed cache");
    }
    assert_eq!(first_idx_by_pg.len(), pg_count as usize);
    assert_eq!(client.placement_cache.len(), pg_count as usize);
    assert_eq!(client.placement_cache_index.len(), pg_count as usize);
}

#[test]
fn shared_mux_bearer_reuses_one_socket_across_many_peers() {
    let mut mux_bearers: HashMap<SocketAddr, MuxBearer<BatchIoUring>> = HashMap::new();
    let mut sessions = HashMap::new();
    for i in 0u16..64 {
        let addr: SocketAddr = format!("127.0.0.1:{}", 12000 + i).parse().unwrap();
        let lane = (i % 4) as u8;
        let session = open_shared_session(&mut mux_bearers, addr, lane, false)
            .expect("open shared mux session");
        sessions.insert((addr, lane), session);
    }
    assert_eq!(sessions.len(), 64);
    assert_eq!(
        mux_bearers.len(),
        1,
        "all 64 loopback peers must share a single BatchIoUring socket"
    );
}

#[test]
fn placement_cache_clock_preserves_hot_pgs_across_cold_sweep() {
    use cnode::map::{
        DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
        PoolPolicy,
    };
    use diskio::{DeviceClass, FlushPolicy};
    use std::collections::{BTreeMap, HashSet};

    let pg_count = 1u64 << 20;
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut map = ClusterMap::new(1);
    for i in 1u64..=4 {
        let mut devices = BTreeMap::new();
        devices.insert(
            i,
            DeviceRecord {
                device_id: i,
                udp_port: 9000 + i as u16,
                caps: DriveCaps {
                    device_class: DeviceClass::Nvme,
                    alloc_unit_bytes: 4 * 1024 * 1024,
                    lanes: 4,
                },
                shard_count: 64,
                capacity_bytes: 1_000_000_000,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: None,
            },
        );
        map.nodes.insert(
            i,
            NodeRecord {
                node_id: i,
                addr: format!("127.0.0.{i}"),
                failure_domain: FailureDomain(vec![("host".to_string(), format!("host-{i}"))]),
                state: NodeState::Up,
                lease_until_ms: 60_000,
                devices,
            },
        );
    }
    map.pools.insert(
        1,
        Pool {
            pool_id: 1,
            name: "default".to_string(),
            pg_count,
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "host".to_string(),
                flush_policy: FlushPolicy::Fsync,
                default_protection: prot,
                allowed_protections: vec![prot],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
        },
    );

    let mut client = AsyncSnodeClient::from_map(map);
    let mut seen_pgs = HashSet::new();
    let mut hot_chunks: Vec<(ChunkId, PgId)> = Vec::new();
    let mut next_chunk = 1u128;

    while hot_chunks.len() < 4 {
        let pg = chunk_pg(next_chunk, pg_count);
        if seen_pgs.insert(pg) {
            client.resolve_cached_targets(1, next_chunk, &prot, 2).unwrap();
            hot_chunks.push((next_chunk, pg));
        }
        next_chunk += 1;
    }
    let hot_slots: Vec<usize> = hot_chunks
        .iter()
        .map(|&(chunk, _)| client.resolve_cached_targets(1, chunk, &prot, 2).unwrap())
        .collect();

    while client.placement_cache.len() < PLACEMENT_CACHE_CAP {
        let pg = chunk_pg(next_chunk, pg_count);
        if seen_pgs.insert(pg) {
            client.resolve_cached_targets(1, next_chunk, &prot, 2).unwrap();
        }
        next_chunk += 1;
    }

    let total_cold = 2 * PLACEMENT_CACHE_CAP;
    let refresh_stride = PLACEMENT_CACHE_CAP / 2;
    let mut swept = 0usize;
    let mut first_cold_pg = None;
    while swept < total_cold {
        let pg = chunk_pg(next_chunk, pg_count);
        next_chunk += 1;
        if !seen_pgs.insert(pg) {
            continue;
        }
        if first_cold_pg.is_none() {
            first_cold_pg = Some(pg);
        }
        client
            .resolve_cached_targets(1, next_chunk - 1, &prot, 2)
            .unwrap();
        swept += 1;
        if swept % refresh_stride == 0 {
            for &(chunk, _) in &hot_chunks {
                client.resolve_cached_targets(1, chunk, &prot, 2).unwrap();
            }
        }
    }

    for (&(chunk, pg), &expected_slot) in hot_chunks.iter().zip(hot_slots.iter()) {
        let key = PlacementCacheKey {
            pool_id: 1,
            pg_id: pg,
            protection: prot.into(),
        };
        assert_eq!(
            client.placement_cache_index.get(&key).copied(),
            Some(expected_slot),
            "hot pg {pg} (chunk {chunk}) must survive 2 * cap cold sweep"
        );
    }

    let cold_key = PlacementCacheKey {
        pool_id: 1,
        pg_id: first_cold_pg.unwrap(),
        protection: prot.into(),
    };
    assert!(!client.placement_cache_index.contains_key(&cold_key));
}

#[test]
fn session_clock_eviction_preserves_referenced_and_protected_sessions() {
    let keys: Vec<SessionKey> = (0u16..4)
        .map(|i| (format!("127.0.0.1:{}", 13000 + i).parse().unwrap(), 0))
        .collect();

    let mut sessions: HashMap<SessionKey, u32> = HashMap::new();
    let mut ring: Vec<(SessionKey, bool)> = Vec::new();
    let mut ring_index: HashMap<SessionKey, usize> = HashMap::new();
    let mut hand = 0usize;

    for (i, &k) in keys.iter().enumerate() {
        sessions.insert(k, i as u32);
        ring_index.insert(k, ring.len());
        ring.push((k, false));
    }

    let hot_pos = ring_index[&keys[1]];
    ring[hot_pos].1 = true;
    let evicted =
        clock_evict_session(&mut sessions, &mut ring, &mut ring_index, &mut hand, &[keys[0]]);
    assert_eq!(evicted, Some(keys[2]));
    assert!(sessions.contains_key(&keys[0]));
    assert!(sessions.contains_key(&keys[1]));
    let hot_pos_after = ring_index[&keys[1]];
    assert!(
        !ring[hot_pos_after].1,
        "second-chance pass must clear referenced bit on skipped session"
    );
    assert!(sessions.contains_key(&keys[3]));
    assert_eq!(ring.len(), 3);
    assert_eq!(ring_index.len(), 3);

    let evicted2 = clock_evict_session(&mut sessions, &mut ring, &mut ring_index, &mut hand, &[]);
    assert_eq!(evicted2, Some(keys[3]));
    assert_eq!(ring.len(), 2);
    assert_eq!(ring_index.len(), 2);

    let evicted3 = clock_evict_session(
        &mut sessions,
        &mut ring,
        &mut ring_index,
        &mut hand,
        &[keys[0], keys[1]],
    );
    assert_eq!(evicted3, None);
    assert_eq!(sessions.len(), 2);
}

#[test]
fn get_replicated_returns_quorum_not_reached_when_under_r_quorum() {
    use cnode::map::{FailureDomain, NodeRecord, NodeState, Pool, PoolPolicy};
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use shinkansen::transport::Budget;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use std::time::Duration;

    struct OkGetHandler {
        ok_sent: Arc<AtomicBool>,
    }
    impl RpcHandler for OkGetHandler {
        fn tag(&self) -> u8 {
            OP_POOL_GET
        }
        fn name(&self) -> &'static str {
            "ok_get"
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            self.ok_sent.store(true, Ordering::Release);
            let body = encode_versioned_data(1, 1, b"ok");
            HandlerOutcome::Reply(Reply::ok(body))
        }
    }

    struct ErrGetHandler {
        ok_sent: Arc<AtomicBool>,
    }
    impl RpcHandler for ErrGetHandler {
        fn tag(&self) -> u8 {
            OP_POOL_GET
        }
        fn name(&self) -> &'static str {
            "err_get"
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            let deadline = std::time::Instant::now() + Duration::from_millis(200);
            while !self.ok_sent.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            HandlerOutcome::Reply(Reply::err(1, "boom"))
        }
    }

    struct UnchangedMapHandler;
    impl RpcHandler for UnchangedMapHandler {
        fn tag(&self) -> u8 {
            cnode::wire::OP_GET_MAP
        }
        fn name(&self) -> &'static str {
            "get_map"
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            let body = cnode::capnp_codec::GetMapResp {
                map_epoch: 1,
                body: cnode::capnp_codec::GetMapBody::Unchanged,
            }
            .to_capnp();
            HandlerOutcome::Reply(Reply::ok(body))
        }
    }

    fn spawn_stub(
        ok: bool,
        ok_sent: Arc<AtomicBool>,
    ) -> (SocketAddr, Arc<AtomicBool>, std::thread::JoinHandle<()>) {
        let local: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let frame_size = 65_507;
        let bearer = BatchIoUring::bind(local, frame_size).unwrap();
        let addr = bearer.local_addr();
        let mut srv = Session::server(bearer, Budget::new(8, frame_size));
        srv.add_handler(Box::new(UnchangedMapHandler));
        if ok {
            srv.add_handler(Box::new(OkGetHandler { ok_sent }));
        } else {
            srv.add_handler(Box::new(ErrGetHandler { ok_sent }));
        }
        let stop = Arc::new(AtomicBool::new(false));
        let stop_c = stop.clone();
        let h = std::thread::spawn(move || {
            let mut events = Vec::new();
            while !stop_c.load(Ordering::Relaxed) {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;
                events.clear();
                srv.poll_into(now_ms, &mut events);
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        (addr, stop, h)
    }

    let ok_sent = Arc::new(AtomicBool::new(false));
    let (a1, s1, h1) = spawn_stub(true, ok_sent.clone());
    let (a2, s2, h2) = spawn_stub(false, ok_sent.clone());
    let (a3, s3, h3) = spawn_stub(false, ok_sent);

    let mut map = ClusterMap::new(1);
    map.map_epoch = 1;
    for (id, addr) in [(1u64, a1), (2u64, a2), (3u64, a3)] {
        let mut devices = std::collections::BTreeMap::new();
        devices.insert(
            id,
            cnode::map::DeviceRecord {
                device_id: id,
                udp_port: addr.port(),
                caps: cnode::map::DriveCaps {
                    device_class: diskio::DeviceClass::Nvme,
                    alloc_unit_bytes: 4 * 1024 * 1024,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1_000_000_000,
                used_bytes: 0,
                state: cnode::map::DeviceState::In,
                rdma: None,
            },
        );
        map.nodes.insert(
            id,
            NodeRecord {
                node_id: id,
                addr: addr.to_string(),
                failure_domain: FailureDomain::default(),
                state: NodeState::Up,
                lease_until_ms: u64::MAX,
                devices,
            },
        );
    }
    map.pools.insert(
        1,
        Pool {
            pool_id: 1,
            name: "p1".to_string(),
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: String::new(),
                flush_policy: diskio::FlushPolicy::None,
                default_protection: ProtectionSpec::Replicate { n: 3, w: 2 },
                allowed_protections: vec![ProtectionSpec::Replicate { n: 3, w: 2 }],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 1,
        },
    );

    let anchor = cnode::wire::Anchor {
        cluster_uuid: 1,
        peers: vec![cnode::wire::AnchorPeer {
            id: 1,
            addr: a1.to_string(),
        }],
        auth_token: None,
    };
    let mut client = SnodeClient::from_map_for_test(&anchor, map).with_timeout_ms(2000);
    let err = client
        .get_replicated(1, 1, &ProtectionSpec::Replicate { n: 3, w: 2 })
        .expect_err("1/2 replies must fail with QuorumNotReached");
    assert!(
        matches!(
            err,
            SnodeClientError::QuorumNotReached { acked: 1, need: 2, .. }
        ),
        "expected QuorumNotReached {{ acked: 1, need: 2 }}, got {err:?}"
    );

    for (s, h) in [(s1, h1), (s2, h2), (s3, h3)] {
        s.store(true, Ordering::Relaxed);
        let _ = h.join();
    }
}

#[test]
fn list_all_pool_chunks_fails_closed_on_down_node() {
    let mut map = ClusterMap::new(1);
    map.map_epoch = 1;
    let pool_id = 7;
    map.pools.insert(
        pool_id,
        cnode::map::Pool {
            pool_id,
            name: "p".into(),
            policy: cnode::map::PoolPolicy {
                device_class: Some(diskio::DeviceClass::Nvme),
                failure_domain_level: String::new(),
                flush_policy: diskio::FlushPolicy::None,
                default_protection: ProtectionSpec::Replicate { n: 1, w: 1 },
                allowed_protections: vec![ProtectionSpec::Replicate { n: 1, w: 1 }],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 1,
        },
    );
    let mut devices = std::collections::BTreeMap::new();
    devices.insert(
        10,
        cnode::map::DeviceRecord {
            device_id: 10,
            udp_port: 19001,
            caps: cnode::map::DriveCaps {
                device_class: diskio::DeviceClass::Nvme,
                alloc_unit_bytes: 4 * 1024 * 1024,
                lanes: 1,
            },
            shard_count: 1,
            capacity_bytes: 1 << 30,
            used_bytes: 0,
            state: cnode::map::DeviceState::In,
            rdma: None,
        },
    );
    map.nodes.insert(
        1,
        cnode::map::NodeRecord {
            node_id: 1,
            addr: "127.0.0.1".into(),
            failure_domain: cnode::map::FailureDomain::default(),
            state: cnode::map::NodeState::Down,
            lease_until_ms: 0,
            devices,
        },
    );

    let anchor = cnode::wire::Anchor {
        cluster_uuid: 1,
        peers: vec![cnode::wire::AnchorPeer {
            id: 1,
            addr: "127.0.0.1:19999".into(),
        }],
        auth_token: None,
    };
    let mut client = SnodeClient::from_map_for_test(&anchor, map);
    let err = client
        .list_all_pool_chunks(pool_id)
        .expect_err("Down node with non-Out matching device must fail closed");
    assert!(
        matches!(err, SnodeClientError::AllReplicasFailed { .. }),
        "expected AllReplicasFailed, got {err:?}"
    );
}

#[test]
fn pool_list_cursor_advances_across_256_carry_and_rejects_non_monotonic() {
    assert_eq!(next_pool_list_cursor(0, 255).unwrap(), Some(256));
    assert_eq!(next_pool_list_cursor(255, 255).unwrap(), Some(256));
    assert_eq!(next_pool_list_cursor(256, 256).unwrap(), Some(257));
    assert_eq!(next_pool_list_cursor(256, ChunkId::MAX).unwrap(), None);
    assert!(matches!(
        next_pool_list_cursor(256, 255),
        Err(SnodeClientError::MalformedResponse(
            "non-monotonic OP_POOL_LIST page"
        ))
    ));
    assert!(matches!(
        next_pool_list_cursor(10, 0),
        Err(SnodeClientError::MalformedResponse(
            "non-monotonic OP_POOL_LIST page"
        ))
    ));
}

#[test]
fn get_range_phase2_prefers_phase1_winning_versioned_replica() {
    let stale: SessionKey = ("127.0.0.1:10001".parse().unwrap(), 0);
    let fresh: SessionKey = ("127.0.0.1:10002".parse().unwrap(), 0);

    let stale_probe = b"unversioned-long-probe-data".to_vec();
    let fresh_probe = encode_versioned_data(2, 7, b"new");
    let (hdr_len, winners) =
        select_range_probe_winners(&[(stale, stale_probe), (fresh, fresh_probe)])
            .expect("winners");
    assert_eq!(hdr_len, VERSION_HEADER_LEN);
    assert_eq!(winners, vec![fresh]);

    let picked = select_phase2_range_body(
        vec![
            (stale, b"stale-longer-body".to_vec()),
            (fresh, b"short".to_vec()),
        ],
        &winners,
    )
    .expect("picked");
    assert_eq!(picked, b"short");

    let fallback = select_phase2_range_body(
        vec![
            (stale, b"stale-longer-body".to_vec()),
            (("127.0.0.1:10003".parse().unwrap(), 0), b"tiny".to_vec()),
        ],
        &winners,
    )
    .expect("fallback");
    assert_eq!(fallback, b"stale-longer-body");
}
