//! Live integration tests for `AsyncMorzeDb` (Tokio adapter) against a real
//! in-process `dbnode`.

#![cfg(feature = "tokio")]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use morzedb_client::{AsyncMorzeDb, ClientConfig};
use morzedb_dbnode::{DbnodeConfig, DbnodeServer};
use morzedb_proto::SqlValue;

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn start_server(label: &str) -> (DbnodeServer, std::path::PathBuf) {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let data_dir = std::env::temp_dir().join(format!(
        "morzedb-tokio-client-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).expect("create temp data dir");
    let cfg = DbnodeConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        cnode_peers: Vec::new(),
        data_dir: data_dir.clone(),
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
    };
    let (server, _store) = DbnodeServer::start_in_memory(cfg).expect("start dbnode server");
    (server, data_dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_client_crud_tx_kv_and_fanout_live() {
    let (mut server, data_dir) = start_server("crud");
    let addr = server.local_addr().to_string();

    let db = AsyncMorzeDb::connect(ClientConfig {
        anchor_addrs: vec![addr.clone()],
        request_timeout: Duration::from_secs(5),
        max_retries: 4,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
        ..ClientConfig::default()
    })
    .await
    .expect("connect async client");

    let health = db.health(&addr).await.expect("health");
    assert_eq!(health.node_id, 1);
    assert_eq!(health.status, "ok");

    let _ver = db
        .exec_ddl(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT)",
            "orders",
        )
        .await
        .expect("exec ddl");

    let part = db.partition("orders", b"p1");
    let affected = part
        .exec(
            "INSERT INTO orders (id, item) VALUES (?1, ?2)",
            vec![SqlValue::Int(1), SqlValue::Text("gpu".to_string())],
        )
        .await
        .expect("insert");
    assert_eq!(affected, 1);

    let rows = part
        .query("SELECT id, item FROM orders WHERE id = ?1", vec![SqlValue::Int(1)])
        .await
        .expect("select");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get_by_name::<String>("item").expect("item"), "gpu");

    // Interactive transaction commit + rollback.
    let mut tx = part.begin_tx().await.expect("begin tx");
    tx.exec(
        "INSERT INTO orders (id, item) VALUES (?1, ?2)",
        vec![SqlValue::Int(2), SqlValue::Text("nvme".to_string())],
    )
    .await
    .expect("tx insert");
    let _seq = tx.commit().await.expect("commit");

    let mut tx2 = part.begin_tx().await.expect("begin tx2");
    tx2.exec(
        "INSERT INTO orders (id, item) VALUES (?1, ?2)",
        vec![SqlValue::Int(3), SqlValue::Text("aborted".to_string())],
    )
    .await
    .expect("tx2 insert");
    tx2.rollback().await.expect("rollback");

    let all = part
        .query("SELECT id FROM orders ORDER BY id", vec![])
        .await
        .expect("select all");
    assert_eq!(all.len(), 2);

    // Concurrent fan_out_partitions using Tokio tasks.
    let results = db
        .fan_out_partitions("orders", vec![b"p1".to_vec(), b"p2".to_vec()], |p| async move {
            let r = p.query("SELECT id FROM orders", vec![]).await?;
            Ok(r.len())
        })
        .await;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].as_ref().copied().unwrap(), 2);
    assert_eq!(results[1].as_ref().copied().unwrap(), 2);

    drop(db);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
