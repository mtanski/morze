//! Integration tests for Phase C-B:
//! - Per-lane `SO_REUSEPORT` `TcpSource` + `CrossLaneMesh` steering + multi-lane `Drain`
//! - Non-blocking cooperative `BgOffload` for concurrent `TempPin` + `Exec`/`Query`
//! - Live background `BgJob::Compact` advancing `manifest_gen`
//! - Live background `BgJob::AutoSplit` splitting shard 1 automatically
//! - Adversarial malformed frame lengths and unsupported protocol versions

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use morze_lsm::{LsmEngine, LsmGet, LsmManifest};
use morzedb_dbnode::cluster::{ClusterMetaStore, InMemoryClusterStore};
use morzedb_dbnode::config::DbnodeConfig;
use morzedb_dbnode::server::DbnodeServer;
use morzedb_proto::{
    decode_response, encode_request_envelope, ErrorCode, OutboxEntry, RequestEnvelope, RpcRequest,
    RpcResponse, MAX_FRAME_BYTES, PROTOCOL_VERSION,
};

fn test_cfg(lanes: usize) -> DbnodeConfig {
    let mut cfg = DbnodeConfig::default();
    cfg.node_id = 1;
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = lanes;
    cfg.lease_ttl_ms = 5_000;
    cfg.manifest_gc_grace_ms = 1_000;
    cfg.reply_timeout_ms = 5_000;
    cfg
}

fn send_raw_frame(stream: &mut TcpStream, len_u32: u32, payload: &[u8]) {
    stream.write_all(&len_u32.to_le_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(payload).unwrap();
    }
    stream.flush().unwrap();
}

fn recv_rpc_response(stream: &mut TcpStream) -> RpcResponse {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let len = u32::from_le_bytes(len_buf) as usize;
    assert!(len > 0 && len <= MAX_FRAME_BYTES, "bad resp len {len}");
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).unwrap();
    decode_response(&buf).unwrap()
}

fn rpc_roundtrip(addr: SocketAddr, req: RpcRequest) -> RpcResponse {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let env = RequestEnvelope::new(req);
    let payload = encode_request_envelope(&env).unwrap();
    send_raw_frame(&mut stream, payload.len() as u32, &payload);
    recv_rpc_response(&mut stream)
}

#[test]
fn reuseport_four_lanes_steering_and_drain() {
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(4)).unwrap();
    let addr = server.local_addr();

    // Ensure shards 1..=8 exist on shard_zero with owner_lane matching shard_id % 4.
    let epoch = server.lease_status().epoch();
    for sid in 1u64..=8 {
        server
            .shard_zero()
            .ensure_shard(sid, 1, 1, &addr.to_string(), epoch);
        server.shard_zero().set_owner_lane(sid, (sid % 4) as u16);
    }

    // Issue DDL/Exec/Query across all 8 shards using fresh TCP connections so
    // SO_REUSEPORT distributes connections across lanes and CrossLaneMesh steers.
    for sid in 1u64..=8 {
        let exec_resp = rpc_roundtrip(
            addr,
            RpcRequest::Exec {
                request_id: sid * 10 + 1,
                shard_id: sid,
                route_epoch: 0,
                sql: "CREATE TABLE IF NOT EXISTS kv (k INTEGER PRIMARY KEY, v TEXT)".to_string(),
                params: Vec::new(),
            },
        );
        assert!(
            matches!(exec_resp, RpcResponse::Exec { .. }),
            "shard {sid} create failed: {exec_resp:?}"
        );

        let ins_resp = rpc_roundtrip(
            addr,
            RpcRequest::Exec {
                request_id: sid * 10 + 2,
                shard_id: sid,
                route_epoch: 0,
                sql: format!("INSERT INTO kv (k, v) VALUES ({sid}, 'val-{sid}')"),
                params: Vec::new(),
            },
        );
        assert!(
            matches!(ins_resp, RpcResponse::Exec { .. }),
            "shard {sid} insert failed: {ins_resp:?}"
        );

        let q_resp = rpc_roundtrip(
            addr,
            RpcRequest::Query {
                shard_id: sid,
                route_epoch: 0,
                sql: format!("SELECT v FROM kv WHERE k = {sid}"),
                params: Vec::new(),
                cursor: Vec::new(),
                limit: 10,
            },
        );
        match q_resp {
            RpcResponse::Query { rows, .. } => {
                assert_eq!(rows.len(), 1, "shard {sid} expected 1 row");
            }
            other => panic!("shard {sid} query failed: {other:?}"),
        }
    }

    // Drain must aggregate across all 4 lanes via CrossLaneMesh.
    let drain_resp = rpc_roundtrip(addr, RpcRequest::Drain { timeout_ms: 2_000 });
    match drain_resp {
        RpcResponse::Drain { drained_shards, ok } => {
            assert!(ok, "expected Drain ok=true");
            assert!(
                drained_shards >= 8,
                "expected >= 8 drained shards across 4 lanes, got {drained_shards}"
            );
        }
        other => panic!("unexpected drain resp: {other:?}"),
    }
    assert!(server.is_draining());

    // Subsequent writes while draining must be rejected with Overloaded.
    let rejected = rpc_roundtrip(
        addr,
        RpcRequest::Exec {
            request_id: 9999,
            shard_id: 1,
            route_epoch: 0,
            sql: "INSERT INTO kv (k, v) VALUES (999, 'nope')".to_string(),
            params: Vec::new(),
        },
    );
    match rejected {
        RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::Overloaded),
        other => panic!("expected Overloaded error while draining, got {other:?}"),
    }

    server.shutdown();
}

#[test]
fn concurrent_temp_pin_and_queries_nonblocking() {
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(2)).unwrap();
    let addr = server.local_addr();

    let init = rpc_roundtrip(
        addr,
        RpcRequest::Exec {
            request_id: 1,
            shard_id: 1,
            route_epoch: 0,
            sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
            params: Vec::new(),
        },
    );
    assert!(matches!(init, RpcResponse::Exec { .. }), "init: {init:?}");

    let mut handles = Vec::new();
    for t in 0..4u64 {
        handles.push(thread::spawn(move || {
            for i in 0..10u64 {
                let pin_resp = rpc_roundtrip(
                    addr,
                    RpcRequest::TempPin {
                        request_id: t * 100 + i + 5000,
                        target_hash: format!("pin-{t}-{i}").into_bytes(),
                        ttl_ms: 5_000,
                    },
                );
                match pin_resp {
                    RpcResponse::TempPin { expires_at_ms } => {
                        assert!(expires_at_ms > 0);
                    }
                    other => panic!("TempPin failed: {other:?}"),
                }

                let id = t * 100 + i + 1;
                let ins = rpc_roundtrip(
                    addr,
                    RpcRequest::Exec {
                        request_id: id + 1000,
                        shard_id: 1,
                        route_epoch: 0,
                        sql: format!("INSERT INTO items (id, val) VALUES ({id}, 'x-{id}')"),
                        params: Vec::new(),
                    },
                );
                assert!(matches!(ins, RpcResponse::Exec { .. }), "ins: {ins:?}");

                let q = rpc_roundtrip(
                    addr,
                    RpcRequest::Query {
                        shard_id: 1,
                        route_epoch: 0,
                        sql: format!("SELECT val FROM items WHERE id = {id}"),
                        params: Vec::new(),
                        cursor: Vec::new(),
                        limit: 4,
                    },
                );
                match q {
                    RpcResponse::Query { rows, .. } => assert_eq!(rows.len(), 1),
                    other => panic!("query failed: {other:?}"),
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(server.bg_jobs_processed() >= 40);
    server.shutdown();
}

#[test]
fn bg_compaction_executes_and_advances_manifest_gen() {
    let store = InMemoryClusterStore::new();
    let mut cfg = test_cfg(2);
    cfg.lsm.l0_compaction_trigger = 2;
    cfg.split_threshold_bytes = 64 * 1024 * 1024;
    let mut server = DbnodeServer::start_with_store(cfg.clone(), Arc::new(store.clone())).unwrap();
    let addr = server.local_addr();

    // Seed shard 1 with a real persisted LsmManifest containing 3 L0 SSTs in CF 0
    // so the background compaction worker can merge them and advance manifest_gen.
    let mut lsm_cfg = cfg.lsm.clone();
    lsm_cfg.l0_compaction_trigger = 2;
    let mut lsm = LsmEngine::new(lsm_cfg.clone());
    let mut next_cid: u128 = 0x5500_0000_0000_0001;
    for i in 0..3u32 {
        lsm.put_cf(
            0,
            format!("key-{i:03}").into_bytes(),
            format!("val-{i:03}-padding-0123456789abcdef").into_bytes(),
            (i + 1) as u64,
        );
        lsm.freeze_memtable_cf(0);
        let (meta, bytes) = lsm
            .build_l0_sst_cf(0, next_cid as u64, (next_cid >> 64) as u64)
            .expect("build l0 sst");
        next_cid += 1;
        store.put_chunk(meta.chunk_id_128(), bytes).unwrap();
        lsm.commit_flush_cf(0, meta, (i + 1) as u64);
    }
    let manifest_cid = next_cid;
    store
        .put_chunk(manifest_cid, lsm.manifest().encode())
        .unwrap();

    let epoch = server.lease_status().epoch();
    let rec = server
        .shard_zero()
        .ensure_shard(1, 1, 1, &addr.to_string(), epoch);
    let _ = server
        .shard_zero()
        .update_shard_manifest_fenced(
            1,
            1,
            rec.host_lease_epoch,
            rec.manifest_gen,
            manifest_cid,
            1024,
        )
        .unwrap();
    let gen_before = server.shard_zero().get_shard(1).unwrap().manifest_gen;

    // Trigger Compact RPC which pushes BgJob::Compact to dbnode-bg.
    let resp = rpc_roundtrip(
        addr,
        RpcRequest::Compact {
            shard_id: 1,
            cf_id: Some(0),
            force_rewrite_clamped: false,
            major: false,
        },
    );
    assert!(
        matches!(resp, RpcResponse::Compact { .. }),
        "compact failed: {resp:?}"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut advanced = false;
    while Instant::now() < deadline {
        if let Some(r) = server.shard_zero().get_shard(1) {
            if r.manifest_gen > gen_before && server.bg_jobs_processed() > 0 {
                advanced = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        advanced,
        "expected bg compaction to advance manifest_gen beyond {gen_before} (bg_jobs={})",
        server.bg_jobs_processed()
    );

    // Verify all seeded keys remain readable from the newly compacted manifest.
    let new_rec = server.shard_zero().get_shard(1).unwrap();
    let new_manifest_bytes = store
        .get_chunk(new_rec.manifest_chunk_id)
        .unwrap()
        .expect("compacted manifest present");
    let new_manifest = LsmManifest::decode(&new_manifest_bytes).expect("decode compacted manifest");
    let mut reader = LsmEngine::open(lsm_cfg, new_manifest);
    for i in 0..3u32 {
        let key = format!("key-{i:03}").into_bytes();
        let expected_val = format!("val-{i:03}-padding-0123456789abcdef").into_bytes();
        let mut found = None;
        for _step in 0..64 {
            match reader.get_cf(0, &key) {
                LsmGet::Hit(v) => {
                    found = v;
                    break;
                }
                LsmGet::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store
                        .get_chunk(chunk_id)
                        .unwrap()
                        .expect("sst chunk exists for meta");
                    let start = offset as usize;
                    let end = start + len as usize;
                    reader.on_meta_loaded(sst_id, &bytes[start..end]).unwrap();
                }
                LsmGet::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store
                        .get_chunk(chunk_id)
                        .unwrap()
                        .expect("sst chunk exists for block");
                    let start = offset as usize;
                    let end = start + len as usize;
                    reader
                        .on_block_loaded(sst_id, offset, &bytes[start..end])
                        .unwrap();
                }
            }
        }
        assert_eq!(
            found.as_deref(),
            Some(expected_val.as_slice()),
            "key-{i:03} unreadable after bg compaction"
        );
    }
    server.shutdown();
}

#[test]
fn update_shard_manifest_fenced_rejects_stale_gen_and_preserves_ssts() {
    let store = InMemoryClusterStore::new();
    let cfg = test_cfg(1);
    let mut server = DbnodeServer::start_with_store(cfg.clone(), Arc::new(store.clone())).unwrap();
    let addr = server.local_addr();

    let mut lsm = LsmEngine::new(cfg.lsm.clone());
    let sst_cid: u128 = 0x7700_0000_0000_0001;
    lsm.put_cf(0, b"keep-me".to_vec(), b"alive".to_vec(), 1);
    lsm.freeze_memtable_cf(0);
    let (meta, bytes) = lsm
        .build_l0_sst_cf(0, sst_cid as u64, (sst_cid >> 64) as u64)
        .expect("build l0 sst");
    store.put_chunk(meta.chunk_id_128(), bytes).unwrap();
    lsm.commit_flush_cf(0, meta, 1);

    let live_manifest_cid: u128 = 0x7700_0000_0000_0010;
    let stale_manifest_cid: u128 = 0x7700_0000_0000_0011;
    store
        .put_chunk(live_manifest_cid, lsm.manifest().encode())
        .unwrap();
    store
        .put_chunk(stale_manifest_cid, lsm.manifest().encode())
        .unwrap();

    let epoch = server.lease_status().epoch();
    let rec = server
        .shard_zero()
        .ensure_shard(1, 1, 1, &addr.to_string(), epoch);
    assert!(server
        .shard_zero()
        .update_shard_manifest_fenced(
            1,
            1,
            rec.host_lease_epoch,
            rec.manifest_gen,
            live_manifest_cid,
            512,
        )
        .unwrap());

    // Attempting to update with stale manifest_gen must return Ok(false) and leave
    // the live manifest pointer and SST chunk intact.
    let updated = server
        .shard_zero()
        .update_shard_manifest_fenced(
            1,
            1,
            rec.host_lease_epoch,
            rec.manifest_gen,
            stale_manifest_cid,
            256,
        )
        .unwrap();
    assert!(!updated, "stale manifest_gen must be rejected");
    let cur = server.shard_zero().get_shard(1).unwrap();
    assert_eq!(cur.manifest_chunk_id, live_manifest_cid);
    assert!(
        store.get_chunk(sst_cid).unwrap().is_some(),
        "live SST chunk must never be deleted on fenced rejection"
    );
    server.shutdown();
}

#[test]
fn outbox_apply_and_query_roundtrip() {
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(2)).unwrap();
    let addr = server.local_addr();

    let epoch = server.lease_status().epoch();
    for sid in [1u64, 2u64] {
        server
            .shard_zero()
            .ensure_shard(sid, 1, 1, &addr.to_string(), epoch);
        server.shard_zero().set_owner_lane(sid, (sid % 2) as u16);
    }

    let apply = rpc_roundtrip(
        addr,
        RpcRequest::OutboxApply {
            target_shard_id: 2,
            source_shard_id: 1,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"ref-key-1".to_vec(),
                delta: 3,
            }],
        },
    );
    assert!(
        matches!(
            apply,
            RpcResponse::OutboxApply {
                applied_count: 1,
                last_seq: 1
            }
        ),
        "unexpected outbox apply resp: {apply:?}"
    );

    let qo = rpc_roundtrip(
        addr,
        RpcRequest::QueryOutbox {
            shard_id: 2,
            limit: 10,
        },
    );
    match qo {
        RpcResponse::QueryOutbox { watermarks, .. } => {
            assert!(
                watermarks
                    .iter()
                    .any(|w| w.source_shard_id == 1 && w.applied_seq == 1),
                "expected watermark (1, 1), got {watermarks:?}"
            );
        }
        other => panic!("unexpected QueryOutbox resp: {other:?}"),
    }
    server.shutdown();
}

#[test]
fn bg_auto_split_splits_shard_automatically() {
    let mut cfg = test_cfg(2);
    // Tiny thresholds so writes flush quickly and trigger BgJob::AutoSplit.
    cfg.memtable_budget_bytes = 2048;
    cfg.split_threshold_bytes = 256;
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).unwrap();
    let addr = server.local_addr();

    let create = rpc_roundtrip(
        addr,
        RpcRequest::Exec {
            request_id: 1,
            shard_id: 1,
            route_epoch: 0,
            sql: "CREATE TABLE big (k INTEGER PRIMARY KEY, payload TEXT)".to_string(),
            params: Vec::new(),
        },
    );
    assert!(matches!(create, RpcResponse::Exec { .. }));

    let big_val = "X".repeat(256);
    for i in 0..32u64 {
        let resp = rpc_roundtrip(
            addr,
            RpcRequest::Exec {
                request_id: i + 10,
                shard_id: 1,
                route_epoch: 0,
                sql: format!("INSERT INTO big (k, payload) VALUES ({i}, '{big_val}')"),
                params: Vec::new(),
            },
        );
        match resp {
            RpcResponse::Exec { .. } => {}
            RpcResponse::Error(e) if e.code == ErrorCode::StaleEpoch => break,
            other => panic!("ins {i}: {other:?}"),
        }
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut split_done = false;
    while Instant::now() < deadline {
        let parent_split = server
            .shard_zero()
            .get_shard(1)
            .is_some_and(|r| r.state == "split");
        let active_children = server
            .shard_zero()
            .all_shard_ids()
            .into_iter()
            .filter_map(|sid| server.shard_zero().get_shard(sid))
            .filter(|r| r.state != "split" && r.shard_id != 0)
            .count();
        if parent_split && active_children >= 2 {
            split_done = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        split_done,
        "expected shard 1 to auto-split into >= 2 active children (bg_jobs={})",
        server.bg_jobs_processed()
    );
    server.shutdown();
}

#[test]
fn malformed_frames_and_bad_protocol_version_handled_cleanly() {
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(2)).unwrap();
    let addr = server.local_addr();

    // 1. Frame length == 0
    {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        send_raw_frame(&mut s, 0, &[]);
        match recv_rpc_response(&mut s) {
            RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::InvalidArgument),
            other => panic!("expected InvalidArgument for len=0, got {other:?}"),
        }
    }

    // 2. Frame length == MAX_FRAME_BYTES + 1 (must reject without allocating payload)
    {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        send_raw_frame(&mut s, (MAX_FRAME_BYTES + 1) as u32, &[]);
        match recv_rpc_response(&mut s) {
            RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::InvalidArgument),
            other => panic!("expected InvalidArgument for oversized len, got {other:?}"),
        }
    }

    // 3. Unsupported protocol_version
    {
        let mut env = RequestEnvelope::new(RpcRequest::Health);
        env.protocol_version = PROTOCOL_VERSION + 99;
        let payload = encode_request_envelope(&env).unwrap();
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        send_raw_frame(&mut s, payload.len() as u32, &payload);
        match recv_rpc_response(&mut s) {
            RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::InvalidArgument),
            other => panic!("expected InvalidArgument for bad version, got {other:?}"),
        }
    }

    // 4. Server must remain completely healthy after malformed frames.
    match rpc_roundtrip(addr, RpcRequest::Health) {
        RpcResponse::Health { status, .. } => assert_eq!(status, "ok"),
        other => panic!("expected healthy response after malformed frames, got {other:?}"),
    }

    server.shutdown();
}
