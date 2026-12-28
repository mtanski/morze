//! Live end-to-end failover, burst overload backpressure, dead-anchor error
//! handling, and tiny `max_open_shards` eviction torture tests.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use morzedb_client::{params, ClientConfig, MorzeDb, MorzeDbError, Row, RpcTransport, TcpTransport};
use morzedb_dbnode::{InMemoryClusterStore, DbnodeConfig, DbnodeServer};
use morzedb_proto::{RpcRequest, RpcResponse};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_data_dir(label: &str) -> std::path::PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb-client-failover-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp data dir");
    dir
}

fn node_config(node_id: u64, data_dir: std::path::PathBuf) -> DbnodeConfig {
    DbnodeConfig {
        node_id,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        cnode_peers: Vec::new(),
        data_dir,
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
fn failover_node1_to_node2_shared_cluster_store() {
    let shared_store = Arc::new(InMemoryClusterStore::new());
    let shared_data_dir = temp_data_dir("failover");

    let mut server1 =
        DbnodeServer::start_with_store(node_config(1, shared_data_dir.clone()), shared_store.clone())
            .expect("start node 1");
    let addr1 = server1.local_addr().to_string();

    let db1 = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![addr1.clone()],
        request_timeout: Duration::from_secs(5),
        max_retries: 5,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
        ..ClientConfig::default()
    })
    .expect("connect node 1");
    db1.register_group("orders", 1);

    db1.exec_ddl("CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT)")
        .expect("create orders on node 1");
    db1.partition("orders", b"k1")
        .exec(
            "INSERT INTO orders (id, note) VALUES (?, ?)",
            params![1_i64, "before-failover"],
        )
        .expect("insert on node 1");

    let old_route = db1.explain_route("orders", b"k1").expect("route before failover");
    assert_eq!(old_route.owner_node_id, 1);

    // Flush and shut down node 1 cleanly.
    server1.shutdown();

    // Start node 2 against the same shared cluster store & data dir.
    let mut server2 =
        DbnodeServer::start_with_store(node_config(2, shared_data_dir.clone()), shared_store)
            .expect("start node 2");
    let addr2 = server2.local_addr().to_string();

    let current_lease_epoch = server2
        .shard_zero()
        .get_shard(1)
        .expect("shard 1 metadata present")
        .host_lease_epoch;
    let lease_epoch2 = server2.lease_status().epoch().max(current_lease_epoch + 1);
    let claimed = server2
        .shard_zero()
        .claim_shard(1, current_lease_epoch, 2, &addr2, lease_epoch2)
        .expect("node 2 claims shard 1");
    assert_eq!(claimed.owner_node_id, 2);
    assert!(claimed.route_epoch > old_route.route_epoch);

    let db2 = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![addr2.clone()],
        request_timeout: Duration::from_secs(5),
        max_retries: 5,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
        ..ClientConfig::default()
    })
    .expect("connect node 2");
    db2.register_group("orders", 1);

    let new_route = db2.explain_route("orders", b"k1").expect("route after failover");
    assert_eq!(new_route.owner_node_id, 2);
    assert_eq!(new_route.owner_addr, addr2);
    assert!(new_route.route_epoch > old_route.route_epoch);

    let row: Row = db2
        .partition("orders", b"k1")
        .query_one("SELECT id, note FROM orders WHERE id = ?", params![1_i64])
        .expect("query committed row on node 2");
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    assert_eq!(row.get::<String>(1).unwrap(), "before-failover");

    server2.shutdown();
    let _ = std::fs::remove_dir_all(&shared_data_dir);
}

#[test]
fn burst_overload_surfaces_overloaded_error() {
    let data_dir = temp_data_dir("overload");
    let mut cfg = node_config(1, data_dir.clone());
    cfg.lanes = 1;
    cfg.ingress_channel_cap = 2;
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let addr = server.local_addr().to_string();

    let overloaded_hits = Arc::new(AtomicU64::new(0));
    let mut clients = Vec::with_capacity(24);
    for _ in 0..24u64 {
        match MorzeDb::connect(ClientConfig {
            anchor_addrs: vec![addr.clone()],
            request_timeout: Duration::from_secs(5),
            max_retries: 0,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
            ..ClientConfig::default()
        }) {
            Ok(db) => {
                db.register_group("orders", 1);
                clients.push(db);
            }
            Err(MorzeDbError::Overloaded(_)) => {
                overloaded_hits.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => panic!("unexpected connect error during pre-warm: {e:?}"),
        }
    }

    let barrier = Arc::new(Barrier::new(clients.len()));
    let mut handles = Vec::with_capacity(clients.len());
    for (t, db) in clients.into_iter().enumerate() {
        let hits = Arc::clone(&overloaded_hits);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let p = db.partition("orders", b"k");
            b.wait();
            for i in 0..20u64 {
                let err = p.exec(
                    "CREATE TABLE IF NOT EXISTS ov (id INTEGER PRIMARY KEY)",
                    params![],
                );
                if matches!(err, Err(MorzeDbError::Overloaded(_))) {
                    hits.fetch_add(1, Ordering::Relaxed);
                }
                let _ = (t as u64) * 100 + i;
            }
        }));
    }
    for h in handles {
        h.join().expect("join burst thread");
    }

    assert!(
        overloaded_hits.load(Ordering::Relaxed) >= 1,
        "expected at least one MorzeDbError::Overloaded under burst saturation"
    );

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn dead_anchor_returns_clean_error_without_hang() {
    // Bind and immediately drop a listener to obtain an unused localhost port.
    let dead_addr = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        let addr = listener.local_addr().expect("local_addr");
        drop(listener);
        addr.to_string()
    };

    let err = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![dead_addr],
        request_timeout: Duration::from_millis(500),
        max_retries: 1,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(10),
        ..ClientConfig::default()
    });
    assert!(
        matches!(err, Err(MorzeDbError::Io(_)) | Err(MorzeDbError::Timeout(_))),
        "expected clean Io or Timeout error for dead anchor, got {}",
        match err {
            Ok(_) => "Ok".to_string(),
            Err(e) => format!("{e:?}"),
        }
    );
}

#[test]
fn tiny_max_open_shards_multi_shard_torture() {
    let data_dir = temp_data_dir("max_open_shards");
    let mut cfg = node_config(1, data_dir.clone());
    cfg.lanes = 1;
    cfg.max_open_shards = Some(2);
    let (mut server, _store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let addr = server.local_addr().to_string();

    let transport = TcpTransport::new();
    for sid in 1..=8u64 {
        let create_resp = transport
            .call(
                &addr,
                &RpcRequest::Exec {
                    shard_id: sid,
                    route_epoch: 0,
                    request_id: sid * 10 + 1,
                    sql: "CREATE TABLE kv_range (k INTEGER PRIMARY KEY, v TEXT)".to_string(),
                    params: vec![],
                },
                Duration::from_secs(5),
            )
            .expect("create table on shard");
        assert!(
            matches!(create_resp, RpcResponse::Exec { .. }),
            "create table on shard {sid} failed: {create_resp:?}"
        );
        let ins_resp = transport
            .call(
                &addr,
                &RpcRequest::Exec {
                    shard_id: sid,
                    route_epoch: 0,
                    request_id: sid * 10 + 2,
                    sql: "INSERT INTO kv_range (k, v) VALUES (?, ?)".to_string(),
                    params: params![sid as i64, format!("val-{sid}")],
                },
                Duration::from_secs(5),
            )
            .expect("insert on shard");
        assert!(
            matches!(ins_resp, RpcResponse::Exec { .. }),
            "insert on shard {sid} failed: {ins_resp:?}"
        );
    }

    for sid in 1..=8u64 {
        match transport
            .call(
                &addr,
                &RpcRequest::Query {
                    shard_id: sid,
                    route_epoch: 0,
                    sql: "SELECT k, v FROM kv_range".to_string(),
                    params: vec![],
                    limit: 10,
                    cursor: vec![],
                },
                Duration::from_secs(5),
            )
            .expect("query shard after eviction")
        {
            RpcResponse::Query { rows, .. } => {
                assert_eq!(rows.len(), 1, "shard {sid} lost its row");
                assert_eq!(rows[0].values[0], morzedb_proto::SqlValue::Int(sid as i64));
                assert_eq!(
                    rows[0].values[1],
                    morzedb_proto::SqlValue::Text(format!("val-{sid}"))
                );
            }
            other => panic!("unexpected query response for shard {sid}: {other:?}"),
        }
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
