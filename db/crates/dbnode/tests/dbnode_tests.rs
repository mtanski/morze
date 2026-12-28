//! Integration tests for `morzedb-dbnode` over real TCP sockets.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use morzedb_dbnode::cluster::InMemoryClusterStore;
use morzedb_dbnode::config::DbnodeConfig;
use morzedb_dbnode::meta::ShardZero;
use morzedb_dbnode::server::DbnodeServer;
use morzedb_proto::{
    decode_response, encode_request, ErrorCode, OutboxEntry, RpcRequest, RpcResponse, SavepointOp,
    SqlValue, MAX_FRAME_BYTES,
};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

fn temp_data_dir(label: &str) -> std::path::PathBuf {
    let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb-dbnode-test-{}-{}-{id}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp data dir");
    dir
}

fn send_rpc(stream: &mut TcpStream, req: &RpcRequest) -> RpcResponse {
    let encoded = encode_request(req).expect("encode request");
    let len = (encoded.len() as u32).to_le_bytes();
    stream.write_all(&len).expect("write len");
    stream.write_all(&encoded).expect("write payload");
    stream.flush().expect("flush");

    let mut resp_len_buf = [0u8; 4];
    stream.read_exact(&mut resp_len_buf).expect("read resp len");
    let resp_len = u32::from_le_bytes(resp_len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    stream.read_exact(&mut resp_buf).expect("read resp payload");
    decode_response(&resp_buf).expect("decode response")
}

fn connect(addr: std::net::SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).expect("tcp connect");
    stream.set_nodelay(true).expect("nodelay");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("read timeout");
    stream
}

fn base_config(label: &str) -> DbnodeConfig {
    DbnodeConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        cnode_peers: Vec::new(),
        data_dir: temp_data_dir(label),
        lanes: 2,
        lease_ttl_ms: 3_000,
        ingress_channel_cap: 128,
        block_cache_bytes: 4 * 1024 * 1024,
        memtable_budget_bytes: 4 * 1024 * 1024,
        max_open_shards: None,
        split_threshold_bytes: 64 * 1024 * 1024,
        tombstone_compaction_ratio: 0.25,
        clamped_waste_threshold: 0.50,
        ..DbnodeConfig::default()
    }
}

#[test]
fn round_trip_all_15_rpcs() {
    let cfg = base_config("all15");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    // 1. Health
    match send_rpc(&mut conn, &RpcRequest::Health) {
        RpcResponse::Health {
            node_id, status, ..
        } => {
            assert_eq!(node_id, 1);
            assert_eq!(status, "ok");
        }
        other => panic!("unexpected Health resp: {other:?}"),
    }

    // 2. SyncRoutes
    let initial_epoch = match send_rpc(
        &mut conn,
        &RpcRequest::SyncRoutes {
            since_route_epoch: 0,
            limit: 100,
        },
    ) {
        RpcResponse::SyncRoutes {
            routes,
            latest_route_epoch,
            has_more,
            table_groups: _,
        } => {
            assert!(!routes.is_empty());
            assert!(!has_more);
            latest_route_epoch
        }
        other => panic!("unexpected SyncRoutes resp: {other:?}"),
    };
    assert!(initial_epoch >= 1);

    // 3. Ddl
    match send_rpc(
        &mut conn,
        &RpcRequest::Ddl {
            group_name: "orders".to_string(),
            ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)"
                .to_string(),
            request_id: 10,
        },
    ) {
        RpcResponse::Ddl { schema_version } => assert!(schema_version >= 1),
        other => panic!("unexpected Ddl resp: {other:?}"),
    }

    // 4. Exec
    match send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: initial_epoch,
            request_id: 11,
            sql: "INSERT INTO items (id, name, qty) VALUES (?, ?, ?)".to_string(),
            params: vec![
                SqlValue::Int(1),
                SqlValue::Text("alpha".to_string()),
                SqlValue::Int(10),
            ],
        },
    ) {
        RpcResponse::Exec { rows_affected, .. } => assert_eq!(rows_affected, 1),
        other => panic!("unexpected Exec resp: {other:?}"),
    }

    // 5. Query
    match send_rpc(
        &mut conn,
        &RpcRequest::Query {
            shard_id: 1,
            route_epoch: initial_epoch,
            sql: "SELECT id, name, qty FROM items ORDER BY id".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query {
            columns,
            rows,
            has_more,
            ..
        } => {
            assert_eq!(columns, vec!["id", "name", "qty"]);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values[0], SqlValue::Int(1));
            assert_eq!(rows[0].values[1], SqlValue::Text("alpha".to_string()));
            assert!(!has_more);
        }
        other => panic!("unexpected Query resp: {other:?}"),
    }

    // 6-8. TxBegin / TxStep (with savepoint) / TxCommit
    let tx_id = match send_rpc(
        &mut conn,
        &RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: initial_epoch,
            ttl_ms: 5_000,
        },
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("unexpected TxBegin resp: {other:?}"),
    };
    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "INSERT INTO items (id, name, qty) VALUES (2, 'beta', 20)".to_string(),
            params: vec![],
            savepoint_op: SavepointOp::Begin("sp1".to_string()),
        },
    ) {
        RpcResponse::TxStep { rows_affected, .. } => assert_eq!(rows_affected, 1),
        other => panic!("unexpected TxStep resp: {other:?}"),
    }
    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: String::new(),
            params: vec![],
            savepoint_op: SavepointOp::Release("sp1".to_string()),
        },
    ) {
        RpcResponse::TxStep { .. } => {}
        other => panic!("unexpected TxStep release resp: {other:?}"),
    }
    match send_rpc(
        &mut conn,
        &RpcRequest::TxCommit {
            shard_id: 1,
            tx_id,
            request_id: 12,
        },
    ) {
        RpcResponse::TxCommit { committed_seq } => assert!(committed_seq >= 1),
        other => panic!("unexpected TxCommit resp: {other:?}"),
    }

    // 9. TxRollback
    let rb_tx = match send_rpc(
        &mut conn,
        &RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: initial_epoch,
            ttl_ms: 5_000,
        },
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("unexpected TxBegin resp: {other:?}"),
    };
    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id: rb_tx,
            sql: "INSERT INTO items (id, name, qty) VALUES (3, 'rolled_back', 30)".to_string(),
            params: vec![],
            savepoint_op: SavepointOp::None,
        },
    ) {
        RpcResponse::TxStep { .. } => {}
        other => panic!("unexpected TxStep resp: {other:?}"),
    }
    assert_eq!(
        send_rpc(
            &mut conn,
            &RpcRequest::TxRollback {
                shard_id: 1,
                tx_id: rb_tx,
            },
        ),
        RpcResponse::TxRollback
    );
    match send_rpc(
        &mut conn,
        &RpcRequest::Query {
            shard_id: 1,
            route_epoch: initial_epoch,
            sql: "SELECT COUNT(*) FROM items".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query { rows, .. } => assert_eq!(rows[0].values[0], SqlValue::Int(2)),
        other => panic!("unexpected Query resp: {other:?}"),
    }

    // 10. OutboxApply (exact-once watermark dedup)
    let outbox_entries = vec![
        OutboxEntry {
            outbox_seq: 1,
            op_kind: "inc".to_string(),
            target_hash: b"aa01".to_vec(),
            delta: 5,
        },
        OutboxEntry {
            outbox_seq: 2,
            op_kind: "inc".to_string(),
            target_hash: b"aa02".to_vec(),
            delta: 7,
        },
        OutboxEntry {
            outbox_seq: 3,
            op_kind: "inc".to_string(),
            target_hash: b"bb01".to_vec(),
            delta: 9,
        },
    ];
    match send_rpc(
        &mut conn,
        &RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 99,
            entries: outbox_entries.clone(),
        },
    ) {
        RpcResponse::OutboxApply {
            applied_count,
            last_seq,
        } => {
            assert_eq!(applied_count, 3);
            assert_eq!(last_seq, 3);
        }
        other => panic!("unexpected OutboxApply resp: {other:?}"),
    }
    // Replay same batch -> 0 applied!
    match send_rpc(
        &mut conn,
        &RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 99,
            entries: outbox_entries,
        },
    ) {
        RpcResponse::OutboxApply {
            applied_count,
            last_seq,
        } => {
            assert_eq!(applied_count, 0);
            assert_eq!(last_seq, 3);
        }
        other => panic!("unexpected OutboxApply replay resp: {other:?}"),
    }

    // 11. ScanRange
    match send_rpc(
        &mut conn,
        &RpcRequest::ScanRange {
            shard_id: 1,
            route_epoch: initial_epoch,
            cf_id: 0,
            low_key: b"aa".to_vec(),
            high_key: b"bb".to_vec(),
            limit: 10,
        },
    ) {
        RpcResponse::ScanRange { pairs, has_more } => {
            assert_eq!(pairs.len(), 2);
            assert_eq!(pairs[0].key, b"aa01");
            assert_eq!(pairs[1].key, b"aa02");
            assert!(!has_more);
        }
        other => panic!("unexpected ScanRange resp: {other:?}"),
    }

    // 12. SkipScanPrefixes
    match send_rpc(
        &mut conn,
        &RpcRequest::SkipScanPrefixes {
            shard_id: 1,
            route_epoch: initial_epoch,
            cf_id: 0,
            prefix_len: 2,
            start_key: b"a".to_vec(),
            limit: 10,
        },
    ) {
        RpcResponse::SkipScanPrefixes { prefixes, has_more } => {
            assert_eq!(prefixes, vec![b"aa".to_vec(), b"bb".to_vec()]);
            assert!(!has_more);
        }
        other => panic!("unexpected SkipScanPrefixes resp: {other:?}"),
    }

    // 13. TempPin
    match send_rpc(
        &mut conn,
        &RpcRequest::TempPin {
            target_hash: b"deadbeef".to_vec(),
            ttl_ms: 5_000,
            request_id: 13,
        },
    ) {
        RpcResponse::TempPin { expires_at_ms } => assert!(expires_at_ms > 0),
        other => panic!("unexpected TempPin resp: {other:?}"),
    }

    // 14. Compact
    match send_rpc(
        &mut conn,
        &RpcRequest::Compact {
            shard_id: 1,
            cf_id: Some(0),
            force_rewrite_clamped: true,
            major: false,
        },
    ) {
        RpcResponse::Compact {
            files_compacted, ..
        } => assert!(files_compacted >= 1),
        other => panic!("unexpected Compact resp: {other:?}"),
    }

    // 15. Split
    match send_rpc(
        &mut conn,
        &RpcRequest::Split {
            shard_id: 1,
            split_key: b"bb".to_vec(),
            request_id: 14,
        },
    ) {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            route_epoch,
        } => {
            assert_ne!(left_shard_id, right_shard_id);
            assert!(route_epoch > initial_epoch);
        }
        other => panic!("unexpected Split resp: {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn oversized_frame_rejected_without_oom() {
    let cfg = base_config("oversized");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    let bad_len = ((MAX_FRAME_BYTES + 1024) as u32).to_le_bytes();
    conn.write_all(&bad_len).expect("write bad len");
    conn.flush().expect("flush");

    let mut resp_len_buf = [0u8; 4];
    conn.read_exact(&mut resp_len_buf).expect("read resp len");
    let resp_len = u32::from_le_bytes(resp_len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    conn.read_exact(&mut resp_buf).expect("read resp");
    match decode_response(&resp_buf).expect("decode err") {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::InvalidArgument),
        other => panic!("expected InvalidArgument, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn burst_overload_returns_overloaded() {
    let mut cfg = base_config("overload");
    cfg.lanes = 1;
    cfg.ingress_channel_cap = 1;
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let addr = server.local_addr();

    // Flood a single lane with concurrent heavy requests across many connections.
    let overloaded_hits = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    for t in 0..24u64 {
        let hits = Arc::clone(&overloaded_hits);
        handles.push(thread::spawn(move || {
            let mut conn = connect(addr);
            for i in 0..20u64 {
                let req = RpcRequest::Exec {
                    shard_id: 1,
                    route_epoch: 0,
                    request_id: t * 1000 + i + 1,
                    sql: "CREATE TABLE IF NOT EXISTS ov (k INTEGER)".to_string(),
                    params: vec![],
                };
                if let RpcResponse::Error(err) = send_rpc(&mut conn, &req) {
                    if err.code == ErrorCode::Overloaded {
                        hits.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().expect("join burst thread");
    }
    assert!(
        overloaded_hits.load(Ordering::Relaxed) >= 1,
        "expected at least one Overloaded response under saturation"
    );

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn zombie_writer_fencing_lease_lost_and_stale_epoch() {
    let cfg = base_config("fencing");
    let data_dir = cfg.data_dir.clone();
    let (mut server, store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    // Ensure shard 1 exists and get its route epoch.
    let latest_epoch = match send_rpc(
        &mut conn,
        &RpcRequest::SyncRoutes {
            since_route_epoch: 0,
            limit: 10,
        },
    ) {
        RpcResponse::SyncRoutes {
            latest_route_epoch, ..
        } => latest_route_epoch,
        other => panic!("unexpected SyncRoutes: {other:?}"),
    };

    // Bump shard 1 route epoch via claim_shard.
    let old_epoch = latest_epoch;
    let cur_lease_epoch = server.lease_status().epoch();
    server
        .shard_zero()
        .claim_shard(
            1,
            cur_lease_epoch,
            1,
            &server.local_addr().to_string(),
            cur_lease_epoch + 1,
        )
        .expect("claim shard");

    // Old epoch must be rejected with StaleEpoch.
    match send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: old_epoch,
            request_id: 1,
            sql: "CREATE TABLE t (id INT)".to_string(),
            params: vec![],
        },
    ) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::StaleEpoch),
        other => panic!("expected StaleEpoch, got {other:?}"),
    }

    // Invalidate lease -> must be rejected with LeaseLost.
    store.set_lease_renew_fault(true);
    server.lease_status().invalidate();
    match send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 2,
            sql: "CREATE TABLE t (id INT)".to_string(),
            params: vec![],
        },
    ) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::LeaseLost),
        other => panic!("expected LeaseLost, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn clock_eviction_tiny_max_open_shards_preserves_all_rows() {
    let mut cfg = base_config("evict");
    cfg.lanes = 1;
    cfg.max_open_shards = Some(2);
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    // Register and write 10 distinct shards through a 2-slot CLOCK cache.
    let addr = server.local_addr().to_string();
    for sid in 1..=10u64 {
        server.shard_zero().ensure_shard(sid, 1, 1, &addr, 1);
        match send_rpc(
            &mut conn,
            &RpcRequest::Exec {
                shard_id: sid,
                route_epoch: 0,
                request_id: sid * 10 + 1,
                sql: "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)".to_string(),
                params: vec![],
            },
        ) {
            RpcResponse::Exec { .. } => {}
            other => panic!("create table failed for shard {sid}: {other:?}"),
        }
        match send_rpc(
            &mut conn,
            &RpcRequest::Exec {
                shard_id: sid,
                route_epoch: 0,
                request_id: sid * 10 + 2,
                sql: "INSERT INTO kv (k, v) VALUES (?, ?)".to_string(),
                params: vec![SqlValue::Int(sid as i64), SqlValue::Text(format!("val-{sid}"))],
            },
        ) {
            RpcResponse::Exec { .. } => {}
            other => panic!("insert failed for shard {sid}: {other:?}"),
        }
    }

    // Reopen and verify every single row across all 10 shards.
    for sid in 1..=10u64 {
        match send_rpc(
            &mut conn,
            &RpcRequest::Query {
                shard_id: sid,
                route_epoch: 0,
                sql: "SELECT k, v FROM kv".to_string(),
                params: vec![],
                limit: 10,
                cursor: vec![],
            },
        ) {
            RpcResponse::Query { rows, .. } => {
                assert_eq!(rows.len(), 1, "shard {sid} lost its row after eviction");
                assert_eq!(rows[0].values[0], SqlValue::Int(sid as i64));
                assert_eq!(rows[0].values[1], SqlValue::Text(format!("val-{sid}")));
            }
            other => panic!("query failed for shard {sid}: {other:?}"),
        }
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn idempotent_request_id_dedupe_executes_once() {
    let cfg = base_config("dedupe");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    let _ = send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE log (msg TEXT)".to_string(),
            params: vec![],
        },
    );

    let dup = RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 42,
        sql: "INSERT INTO log (msg) VALUES ('once')".to_string(),
        params: vec![],
    };
    let r1 = send_rpc(&mut conn, &dup);
    let r2 = send_rpc(&mut conn, &dup);
    assert_eq!(r1, r2);

    match send_rpc(
        &mut conn,
        &RpcRequest::Query {
            shard_id: 1,
            route_epoch: 0,
            sql: "SELECT COUNT(*) FROM log".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query { rows, .. } => assert_eq!(rows[0].values[0], SqlValue::Int(1)),
        other => panic!("unexpected Query: {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn tx_ttl_expiration_returns_tx_expired() {
    let cfg = base_config("txexp");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    let tx_id = match send_rpc(
        &mut conn,
        &RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: 0,
            ttl_ms: 40,
        },
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("unexpected TxBegin: {other:?}"),
    };

    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(120) {
        thread::sleep(Duration::from_millis(10));
    }

    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "SELECT 1".to_string(),
            params: vec![],
            savepoint_op: SavepointOp::None,
        },
    ) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::TxExpired),
        other => panic!("expected TxExpired, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn live_split_rejects_stale_parent_and_routes_children() {
    let cfg = base_config("split");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    // Seed parent shard 1 with SQL + KV rows across split boundary "m".
    let _ = send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
            params: vec![],
        },
    );
    let _ = send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 2,
            sql: "INSERT INTO items (id, val) VALUES (1, 'left')".to_string(),
            params: vec![],
        },
    );
    let _ = send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 3,
            sql: "INSERT INTO items (id, val) VALUES (2, 'right')".to_string(),
            params: vec![],
        },
    );
    let _ = send_rpc(
        &mut conn,
        &RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 7,
            entries: vec![
                OutboxEntry {
                    outbox_seq: 1,
                    op_kind: "put".to_string(),
                    target_hash: b"a1".to_vec(),
                    delta: 1,
                },
                OutboxEntry {
                    outbox_seq: 2,
                    op_kind: "put".to_string(),
                    target_hash: b"z9".to_vec(),
                    delta: 2,
                },
            ],
        },
    );

    let (left_id, right_id, split_epoch) = match send_rpc(
        &mut conn,
        &RpcRequest::Split {
            shard_id: 1,
            split_key: b"m".to_vec(),
            request_id: 100,
        },
    ) {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            route_epoch,
        } => (left_shard_id, right_shard_id, route_epoch),
        other => panic!("unexpected Split: {other:?}"),
    };

    // Parent shard must now reject writes with StaleEpoch.
    match send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 101,
            sql: "INSERT INTO items (id, val) VALUES (3, 'stale')".to_string(),
            params: vec![],
        },
    ) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::StaleEpoch),
        other => panic!("expected StaleEpoch on split parent, got {other:?}"),
    }

    // SyncRoutes must include both children.
    match send_rpc(
        &mut conn,
        &RpcRequest::SyncRoutes {
            since_route_epoch: split_epoch - 1,
            limit: 100,
        },
    ) {
        RpcResponse::SyncRoutes { routes, .. } => {
            assert!(routes.iter().any(|r| r.shard_id == left_id && r.state == "active"));
            assert!(routes.iter().any(|r| r.shard_id == right_id && r.state == "active"));
        }
        other => panic!("unexpected SyncRoutes: {other:?}"),
    }

    // Both SQL rows intact on children.
    match send_rpc(
        &mut conn,
        &RpcRequest::Query {
            shard_id: left_id,
            route_epoch: split_epoch,
            sql: "SELECT COUNT(*) FROM items".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query { rows, .. } => assert_eq!(rows[0].values[0], SqlValue::Int(2)),
        other => panic!("unexpected left child query: {other:?}"),
    }
    match send_rpc(
        &mut conn,
        &RpcRequest::ScanRange {
            shard_id: left_id,
            route_epoch: split_epoch,
            cf_id: 0,
            low_key: vec![],
            high_key: vec![],
            limit: 10,
        },
    ) {
        RpcResponse::ScanRange { pairs, .. } => {
            assert!(
                pairs.iter().any(|p| p.key == b"a1"),
                "expected a1 in left child, got {:?}",
                pairs.iter().map(|p| &p.key).collect::<Vec<_>>()
            );
            assert!(
                pairs.iter().all(|p| p.key.as_slice() < b"m".as_slice()),
                "left child must only contain keys < b\"m\""
            );
        }
        other => panic!("unexpected left scan: {other:?}"),
    }
    match send_rpc(
        &mut conn,
        &RpcRequest::ScanRange {
            shard_id: right_id,
            route_epoch: split_epoch,
            cf_id: 0,
            low_key: vec![],
            high_key: vec![],
            limit: 10,
        },
    ) {
        RpcResponse::ScanRange { pairs, .. } => {
            assert_eq!(pairs.len(), 1);
            assert_eq!(pairs[0].key, b"z9");
        }
        other => panic!("unexpected right scan: {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn clean_shutdown_flush_and_reopen() {
    let store = Arc::new(InMemoryClusterStore::new());
    let data_dir = temp_data_dir("reopen");

    let mut cfg = base_config("reopen");
    cfg.data_dir = data_dir.clone();
    let (mut server1, _) = DbnodeServer::start_with_store(cfg.clone(), store.clone())
        .map(|s| (s, ()))
        .expect("start server1");
    let mut conn1 = connect(server1.local_addr());

    let _ = send_rpc(
        &mut conn1,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE persist (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
            params: vec![],
        },
    );
    let _ = send_rpc(
        &mut conn1,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 2,
            sql: "INSERT INTO persist (id, name) VALUES (7, 'durable')".to_string(),
            params: vec![],
        },
    );
    drop(conn1);
    server1.shutdown();

    let mut server2 =
        DbnodeServer::start_with_store(cfg, store).expect("restart server2");
    let mut conn2 = connect(server2.local_addr());
    match send_rpc(
        &mut conn2,
        &RpcRequest::Query {
            shard_id: 1,
            route_epoch: 0,
            sql: "SELECT id, name FROM persist".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values[0], SqlValue::Int(7));
            assert_eq!(rows[0].values[1], SqlValue::Text("durable".to_string()));
        }
        other => panic!("unexpected Query after reopen: {other:?}"),
    }

    server2.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn shard_zero_cas_and_shared_sst_refs() {
    let s0 = ShardZero::new();
    s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
    assert!(s0.claim_shard(1, 99, 2, "127.0.0.1:9401", 2).is_err());
    let claimed = s0
        .claim_shard(1, 1, 2, "127.0.0.1:9401", 2)
        .expect("claim ok");
    assert_eq!(claimed.owner_node_id, 2);
    assert_eq!(claimed.host_lease_epoch, 2);

    assert_eq!(s0.update_shared_ref(0xABC, 2), 2);
    assert_eq!(s0.update_shared_ref(0xABC, -1), 1);
    assert_eq!(s0.update_shared_ref(0xABC, -1), 0);
    assert_eq!(s0.shared_ref_count(0xABC), 0);

    let lm = s0.log_manifest_store();
    lm.put(1, 0x1234, 5);
    assert_eq!(lm.get(1).expect("manifest exists").chunk_id, 0x1234);
}

#[test]
fn render_sql_params_and_savepoint_validation() {
    use morzedb_dbnode::lane::{render_sql_with_params, validate_savepoint_name};

    // Positional ?1/?2, escaped quotes, double-quoted ident, line and block comments, NaN/inf.
    let sql = "SELECT \"col?1\", '?2''?' -- ?1\n /* ?2 */ FROM t WHERE a = ?2 AND b = ?1 AND c = ? AND d = ?4";
    let rendered = render_sql_with_params(
        sql,
        &[
            SqlValue::Text("o'brien".to_string()),
            SqlValue::Int(42),
            SqlValue::Real(f64::NAN),
            SqlValue::Real(f64::INFINITY),
        ],
    );
    assert_eq!(
        rendered,
        "SELECT \"col?1\", '?2''?' -- ?1\n /* ?2 */ FROM t WHERE a = 42 AND b = 'o''brien' AND c = NULL AND d = NULL"
    );

    // Savepoint name validation rejects SQL injection and bad names.
    assert!(validate_savepoint_name("sp_1").is_ok());
    assert!(validate_savepoint_name("_a9").is_ok());
    assert!(validate_savepoint_name("").is_err());
    assert!(validate_savepoint_name("1sp").is_err());
    assert!(validate_savepoint_name("sp; DROP TABLE users;--").is_err());
    assert!(validate_savepoint_name("sp name").is_err());
    assert!(validate_savepoint_name(&"a".repeat(65)).is_err());

    let cfg = base_config("sp_inject");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    let tx_id = match send_rpc(
        &mut conn,
        &RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("unexpected TxBegin: {other:?}"),
    };
    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: String::new(),
            params: vec![],
            savepoint_op: SavepointOp::Begin("sp1; DROP TABLE t".to_string()),
        },
    ) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::InvalidArgument),
        other => panic!("expected InvalidArgument for bad savepoint name, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn tx_savepoint_rollback_does_not_resurrect_after_reopen() {
    let store = Arc::new(InMemoryClusterStore::new());
    let data_dir = temp_data_dir("sp_rollback");
    let mut cfg = base_config("sp_rollback");
    cfg.data_dir = data_dir.clone();
    cfg.lanes = 1;
    cfg.max_open_shards = Some(1);

    let mut server1 = DbnodeServer::start_with_store(cfg.clone(), store.clone()).expect("server1");
    let mut conn = connect(server1.local_addr());

    let _ = send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
            params: vec![],
        },
    );

    let tx_id = match send_rpc(
        &mut conn,
        &RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("unexpected TxBegin: {other:?}"),
    };

    // Row 1 is committed.
    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "INSERT INTO items (id, name) VALUES (1, 'kept')".to_string(),
            params: vec![],
            savepoint_op: SavepointOp::None,
        },
    ) {
        RpcResponse::TxStep { .. } => {}
        other => panic!("unexpected step 1: {other:?}"),
    }

    // Begin savepoint, insert row 2, then rollback to savepoint.
    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "INSERT INTO items (id, name) VALUES (2, 'discarded')".to_string(),
            params: vec![],
            savepoint_op: SavepointOp::Begin("sp1".to_string()),
        },
    ) {
        RpcResponse::TxStep { .. } => {}
        other => panic!("unexpected step 2: {other:?}"),
    }
    match send_rpc(
        &mut conn,
        &RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: String::new(),
            params: vec![],
            savepoint_op: SavepointOp::RollbackTo("sp1".to_string()),
        },
    ) {
        RpcResponse::TxStep { .. } => {}
        other => panic!("unexpected rollback to sp1: {other:?}"),
    }
    match send_rpc(
        &mut conn,
        &RpcRequest::TxCommit {
            shard_id: 1,
            tx_id,
            request_id: 2,
        },
    ) {
        RpcResponse::TxCommit { .. } => {}
        other => panic!("unexpected commit: {other:?}"),
    }

    // Force eviction by touching another shard, then reopen and verify only row 1 exists.
    let _ = send_rpc(
        &mut conn,
        &RpcRequest::Exec {
            shard_id: 2,
            route_epoch: 0,
            request_id: 3,
            sql: "CREATE TABLE other (k INT)".to_string(),
            params: vec![],
        },
    );
    drop(conn);
    server1.shutdown();

    let mut server2 = DbnodeServer::start_with_store(cfg, store).expect("server2");
    let mut conn2 = connect(server2.local_addr());
    match send_rpc(
        &mut conn2,
        &RpcRequest::Query {
            shard_id: 1,
            route_epoch: 0,
            sql: "SELECT id, name FROM items ORDER BY id".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1, "rolled-back row resurrected after reopen");
            assert_eq!(rows[0].values[0], SqlValue::Int(1));
            assert_eq!(rows[0].values[1], SqlValue::Text("kept".to_string()));
        }
        other => panic!("unexpected Query after reopen: {other:?}"),
    }

    server2.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn split_rejects_active_tx_on_parent() {
    let cfg = base_config("split_locked");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    let tx_id = match send_rpc(
        &mut conn,
        &RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("unexpected TxBegin: {other:?}"),
    };

    match send_rpc(
        &mut conn,
        &RpcRequest::Split {
            shard_id: 1,
            split_key: b"m".to_vec(),
            request_id: 50,
        },
    ) {
        RpcResponse::Error(err) => {
            assert!(
                err.code == ErrorCode::ShardSplitting || err.code == ErrorCode::Overloaded,
                "unexpected error code: {:?}",
                err.code
            );
        }
        other => panic!("expected split rejection while tx active, got {other:?}"),
    }

    assert_eq!(
        send_rpc(&mut conn, &RpcRequest::TxRollback { shard_id: 1, tx_id }),
        RpcResponse::TxRollback
    );

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn outbox_apply_accumulates_deltas_and_rejects_out_of_order() {
    let cfg = base_config("outbox_delta");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    // Out-of-order batch must be rejected.
    match send_rpc(
        &mut conn,
        &RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 7,
            entries: vec![
                OutboxEntry {
                    outbox_seq: 5,
                    op_kind: "inc".to_string(),
                    target_hash: b"k1".to_vec(),
                    delta: 1,
                },
                OutboxEntry {
                    outbox_seq: 2,
                    op_kind: "inc".to_string(),
                    target_hash: b"k1".to_vec(),
                    delta: 1,
                },
            ],
        },
    ) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::InvalidArgument),
        other => panic!("expected InvalidArgument for out-of-order outbox, got {other:?}"),
    }

    // Apply +5 then -2 -> refcount must be 3.
    match send_rpc(
        &mut conn,
        &RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 7,
            entries: vec![
                OutboxEntry {
                    outbox_seq: 1,
                    op_kind: "inc".to_string(),
                    target_hash: b"k1".to_vec(),
                    delta: 5,
                },
                OutboxEntry {
                    outbox_seq: 2,
                    op_kind: "dec".to_string(),
                    target_hash: b"k1".to_vec(),
                    delta: -2,
                },
            ],
        },
    ) {
        RpcResponse::OutboxApply {
            applied_count,
            last_seq,
        } => {
            assert_eq!(applied_count, 2);
            assert_eq!(last_seq, 2);
        }
        other => panic!("unexpected OutboxApply: {other:?}"),
    }

    // Replay +5 (seq 1) -> must be skipped, leaving refcount 3.
    match send_rpc(
        &mut conn,
        &RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 7,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"k1".to_vec(),
                delta: 5,
            }],
        },
    ) {
        RpcResponse::OutboxApply {
            applied_count,
            last_seq,
        } => {
            assert_eq!(applied_count, 0);
            assert_eq!(last_seq, 2);
        }
        other => panic!("unexpected OutboxApply replay: {other:?}"),
    }

    match send_rpc(
        &mut conn,
        &RpcRequest::ScanRange {
            shard_id: 1,
            route_epoch: 0,
            cf_id: 0,
            low_key: b"k1".to_vec(),
            high_key: b"k2".to_vec(),
            limit: 10,
        },
    ) {
        RpcResponse::ScanRange { pairs, .. } => {
            assert_eq!(pairs.len(), 1);
            let val = i64::from_le_bytes(pairs[0].val[..8].try_into().unwrap());
            assert_eq!(val, 3);
        }
        other => panic!("unexpected ScanRange: {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn shard_zero_auto_creates_sys_table_groups_and_reflects_ddl() {
    let cfg = base_config("sys_groups");
    let data_dir = cfg.data_dir.clone();
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let mut conn = connect(server.local_addr());

    // Initially empty but table exists on shard 0 without manual CREATE TABLE.
    match send_rpc(
        &mut conn,
        &RpcRequest::Query {
            shard_id: 0,
            route_epoch: 0,
            sql: "SELECT * FROM sys_table_groups".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query { rows, .. } => assert!(rows.is_empty()),
        other => panic!("expected empty sys_table_groups query, got {other:?}"),
    }

    let ddl = "CREATE TABLE widgets (id INTEGER PRIMARY KEY, label TEXT)".to_string();
    match send_rpc(
        &mut conn,
        &RpcRequest::Ddl {
            group_name: "Widgets".to_string(),
            ddl_sql: ddl.clone(),
            request_id: 99,
        },
    ) {
        RpcResponse::Ddl { schema_version } => assert_eq!(schema_version, 1),
        other => panic!("unexpected Ddl: {other:?}"),
    }

    match send_rpc(
        &mut conn,
        &RpcRequest::Query {
            shard_id: 0,
            route_epoch: 0,
            sql: "SELECT ddl_sql FROM sys_table_groups WHERE group_name = ?1".to_string(),
            params: vec![SqlValue::Text("widgets".to_string())],
            limit: 1,
            cursor: vec![],
        },
    ) {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values[0], SqlValue::Text(ddl));
        }
        other => panic!("expected ddl_sql row in sys_table_groups, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
