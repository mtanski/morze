//! Live end-to-end transaction tests: batched tx, interactive tx, savepoints,
//! rollback-on-drop, TTL expiration, and idempotent request_id deduplication.

use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use morzedb_client::{params, ClientConfig, MorzeDb, MorzeDbError, Row, RpcTransport, TcpTransport};
use morzedb_mdnode::{MdnodeConfig, MdnodeServer};
use morzedb_proto::{RpcRequest, RpcResponse};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_data_dir(label: &str) -> std::path::PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb-client-tx-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp data dir");
    dir
}

fn start_server(label: &str) -> (MdnodeServer, std::path::PathBuf) {
    let data_dir = temp_data_dir(label);
    let cfg = MdnodeConfig {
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
        ..MdnodeConfig::default()
    };
    let (server, _store) = MdnodeServer::start_in_memory(cfg).expect("start mdnode server");
    (server, data_dir)
}

fn connect_client(addr: std::net::SocketAddr) -> MorzeDb {
    let db = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![addr.to_string()],
        request_timeout: Duration::from_secs(5),
        max_retries: 5,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
        ..ClientConfig::default()
    })
    .expect("connect morzedb client");
    db.register_group("orders", 1);
    db
}

fn count_orders(db: &MorzeDb) -> i64 {
    db.partition("orders", b"order-1")
        .query_one::<Row>("SELECT COUNT(*) FROM orders", params![])
        .expect("count orders")
        .get(0)
        .expect("get count")
}

#[test]
fn batched_tx_commit_and_error_rollback() {
    let (mut server, data_dir) = start_server("batched");
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT, amount INTEGER)")
        .expect("create orders");

    let p = db.partition("orders", b"order-1");

    // Atomic commit of multiple inserts.
    let tag = p
        .tx(|tx| {
            tx.exec(
                "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
                params![1_i64, "first", 100_i64],
            );
            tx.exec(
                "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
                params![2_i64, "second", 200_i64],
            );
            Ok("committed")
        })
        .expect("batched tx commit");
    assert_eq!(tag, "committed");
    assert_eq!(count_orders(&db), 2);

    // Server-side SQL error mid-batch must roll back all earlier statements in the batch.
    let err = p.tx(|tx| {
        tx.exec(
            "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
            params![3_i64, "should-rollback", 300_i64],
        );
        // Duplicate primary key triggers SqlError on step 2.
        tx.exec(
            "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
            params![1_i64, "dup-pk", 999_i64],
        );
        Ok(())
    });
    assert!(
        matches!(err, Err(MorzeDbError::SqlError { .. })),
        "expected SqlError, got {err:?}"
    );
    assert_eq!(count_orders(&db), 2);

    let missing = p.query_opt::<Row>("SELECT id FROM orders WHERE id = ?", params![3_i64]);
    assert!(missing.expect("query_opt").is_none());

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn interactive_tx_savepoint_rollback_release_and_commit() {
    let (mut server, data_dir) = start_server("savepoints");
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT, amount INTEGER)")
        .expect("create orders");

    let p = db.partition("orders", b"order-1");
    let mut tx = p.begin_tx(Duration::from_secs(5)).expect("begin_tx");

    tx.exec(
        "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
        params![10_i64, "outer", 50_i64],
    )
    .expect("insert outer");

    // Savepoint that is explicitly rolled back.
    let sp1 = tx.savepoint("sp_abort").expect("begin sp_abort");
    drop(sp1); // Drop rolls back to savepoint automatically.

    // Explicit savepoint rollback via method.
    let sp2 = tx.savepoint("sp_explicit_rb").expect("begin sp_explicit_rb");
    sp2.rollback().expect("rollback sp_explicit_rb");

    // Savepoint that is explicitly released.
    let sp3 = tx.savepoint("sp_keep").expect("begin sp_keep");
    sp3.release().expect("release sp_keep");

    tx.exec(
        "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
        params![11_i64, "after_release", 75_i64],
    )
    .expect("insert after release");

    let rows = tx
        .query("SELECT id FROM orders ORDER BY id", params![])
        .expect("query inside tx");
    assert_eq!(rows.len(), 2);

    let seq = tx.commit().expect("commit interactive tx");
    assert!(seq >= 1);

    let ids: Vec<i64> = p
        .query("SELECT id FROM orders ORDER BY id", params![])
        .expect("query committed")
        .into_iter()
        .map(|r| r.get::<i64>(0).expect("id"))
        .collect();
    assert_eq!(ids, vec![10, 11]);

    // Explicit rollback on interactive tx.
    let mut tx_rb = p.begin_tx(Duration::from_secs(5)).expect("begin tx_rb");
    tx_rb
        .exec(
            "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
            params![12_i64, "explicit_rb", 1_i64],
        )
        .expect("insert tx_rb");
    tx_rb.rollback().expect("explicit rollback");
    assert_eq!(count_orders(&db), 2);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn interactive_tx_rollback_on_drop() {
    let (mut server, data_dir) = start_server("drop");
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT, amount INTEGER)")
        .expect("create orders");

    let p = db.partition("orders", b"order-1");
    {
        let mut tx = p.begin_tx(Duration::from_secs(5)).expect("begin_tx");
        tx.exec(
            "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
            params![99_i64, "uncommitted", 123_i64],
        )
        .expect("insert uncommitted");
        // Drop without commit or rollback.
    }

    assert_eq!(count_orders(&db), 0);
    let absent = p
        .query_opt::<Row>("SELECT id FROM orders WHERE id = ?", params![99_i64])
        .expect("query absent");
    assert!(absent.is_none());

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn interactive_tx_ttl_expiration_returns_tx_expired() {
    let (mut server, data_dir) = start_server("ttl");
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT, amount INTEGER)")
        .expect("create orders");

    let p = db.partition("orders", b"order-1");
    let mut tx = p.begin_tx(Duration::from_millis(50)).expect("begin short tx");

    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(140) {
        thread::sleep(Duration::from_millis(10));
    }

    let err = tx
        .exec(
            "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)",
            params![1_i64, "too_late", 1_i64],
        )
        .expect_err("expected TxExpired");
    assert!(
        matches!(err, MorzeDbError::TxExpired(_)),
        "expected TxExpired, got {err:?}"
    );

    // Drop sends best-effort rollback which is ignored for expired tx.
    drop(tx);
    assert_eq!(count_orders(&db), 0);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn idempotent_duplicate_request_id_executes_once() {
    let (mut server, data_dir) = start_server("dedupe");
    let addr = server.local_addr().to_string();
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT, amount INTEGER)")
        .expect("create orders");

    let route = db.explain_route("orders", b"order-1").expect("explain route");
    let transport = TcpTransport::new();
    let dup_req = RpcRequest::Exec {
        shard_id: route.shard_id,
        route_epoch: route.route_epoch,
        request_id: 777,
        sql: "INSERT INTO orders (id, label, amount) VALUES (?, ?, ?)".to_string(),
        params: params![42_i64, "once", 100_i64],
    };

    let r1 = transport
        .call(&addr, &dup_req, Duration::from_secs(5))
        .expect("first exec");
    let r2 = transport
        .call(&addr, &dup_req, Duration::from_secs(5))
        .expect("duplicate exec");

    match (&r1, &r2) {
        (
            RpcResponse::Exec {
                rows_affected: a1, ..
            },
            RpcResponse::Exec {
                rows_affected: a2, ..
            },
        ) => {
            assert_eq!(*a1, 1);
            assert_eq!(*a2, 1);
        }
        other => panic!("unexpected exec responses: {other:?}"),
    }
    assert_eq!(r1, r2);
    assert_eq!(count_orders(&db), 1);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn tx_rmw_reads_updates_returns_value_and_rolls_back_on_error() {
    let (mut server, data_dir) = start_server("tx_rmw");
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)")
        .expect("create accounts");

    let p = db.partition("orders", b"acct-1");
    p.exec(
        "INSERT INTO accounts (id, balance) VALUES (?, ?)",
        params![1_i64, 100_i64],
    )
    .expect("seed account");

    // Successful RMW: read balance, debit 35, return new balance.
    let new_balance = p
        .tx_rmw(|tx| {
            let row = tx.query_one::<Row>(
                "SELECT balance FROM accounts WHERE id = ?",
                params![1_i64],
            )?;
            let bal: i64 = row.get(0)?;
            let updated = bal - 35;
            tx.exec(
                "UPDATE accounts SET balance = ? WHERE id = ?",
                params![updated, 1_i64],
            )?;
            Ok(updated)
        })
        .expect("tx_rmw commit");
    assert_eq!(new_balance, 65);

    let persisted: i64 = p
        .query_one::<Row>(
            "SELECT balance FROM accounts WHERE id = ?",
            params![1_i64],
        )
        .expect("read persisted balance")
        .get(0)
        .expect("get balance");
    assert_eq!(persisted, 65);

    // User error after a write must roll back cleanly without leaving partial writes.
    let err = p.tx_rmw::<_, ()>(|tx| {
        tx.exec(
            "UPDATE accounts SET balance = ? WHERE id = ?",
            params![0_i64, 1_i64],
        )?;
        let row = tx.query_one::<Row>(
            "SELECT balance FROM accounts WHERE id = ?",
            params![1_i64],
        )?;
        let bal: i64 = row.get(0)?;
        assert_eq!(bal, 0);
        Err(MorzeDbError::InvalidArgument("insufficient funds".to_string()))
    });
    assert!(
        matches!(err, Err(MorzeDbError::InvalidArgument(_))),
        "expected InvalidArgument, got {err:?}"
    );

    // Verify rollback preserved balance = 65.
    let after_rb: i64 = p
        .query_one::<Row>(
            "SELECT balance FROM accounts WHERE id = ?",
            params![1_i64],
        )
        .expect("read balance after rollback")
        .get(0)
        .expect("get balance");
    assert_eq!(after_rb, 65);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
