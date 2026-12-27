//! Multi-lane `DbnodeServer` integration tests over loopback `shinkansen` UDP
//! (`OP_MORZEDB_RPC`), plus failover takeover and `dbnode` CLI validation tests.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use morzedb_dbnode::config::TenantAuthConfig;
use morzedb_dbnode::{
    now_ms, DbFsBackend, DbnodeConfig, DbnodeRpcClient, DbnodeServer, InMemoryFsBackend,
    OutboxBatchItem,
};
use morzedb_proto::{ErrorCode, RpcRequest, RpcResponse, SavepointOp, SqlValue};
use morzedb_turso_lsm::memcmp::{encode_key, KeyCol};

const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const TENANT: &str = "tenant-srv";
const ADMIN_TOKEN: &str = "admin-secret-token";
const READER_TOKEN: &str = "reader-secret-token";

fn base_cfg(node_id: u64, lanes: usize) -> DbnodeConfig {
    let mut cfg = DbnodeConfig::for_test();
    cfg.node_id = node_id;
    cfg.tenant_id = TENANT.to_string();
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = lanes;
    cfg.lease_ttl_ms = 2_000;
    cfg.auth_token = Some(ADMIN_TOKEN.to_string());
    cfg.auth_tenants = vec![TenantAuthConfig {
        tenant_id: TENANT.to_string(),
        token: READER_TOKEN.to_string(),
        capabilities: 0x01, // reader only
    }];
    cfg
}

fn dbnode_bin() -> PathBuf {
    if let Ok(p) = std::env::var("MORZE_DBNODE_BIN") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = manifest
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let release = root.join("target").join("release").join("dbnode");
    if release.exists() {
        return release;
    }
    root.join("target").join("debug").join("dbnode")
}

fn int_val(v: &SqlValue) -> i64 {
    match v {
        SqlValue::Int(i) => *i,
        other => panic!("expected SqlValue::Int, got {other:?}"),
    }
}

fn text_val(v: &SqlValue) -> &str {
    match v {
        SqlValue::Text(s) => s.as_str(),
        other => panic!("expected SqlValue::Text, got {other:?}"),
    }
}

fn setup_group_and_shards(srv: &DbnodeServer, group_name: &str, shard_lanes: &[(u64, u16)]) -> u64 {
    let grp = srv
        .register_table_group(group_name, "range", "", now_ms())
        .expect("register group");
    for &(sid, lane) in shard_lanes {
        srv.create_shard(
            sid,
            grp.group_id,
            Vec::new(),
            Vec::new(),
            srv.node_id(),
            srv.bind_addr().to_string(),
            lane,
            1,
        )
        .expect("create shard");
    }
    grp.group_id
}

#[test]
fn multilane_auth_capabilities_and_unauthenticated_rejected() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv =
        DbnodeServer::start_with_backend(base_cfg(1, 3), backend, None).expect("start server");
    setup_group_and_shards(&srv, "grp", &[(1, 1)]);

    // 1. Unauthenticated client is rejected on Exec/Query/Ddl/Drain, allowed on Health.
    let mut unauth = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect unauth");
    assert!(matches!(
        unauth.call(RpcRequest::Health, RPC_TIMEOUT).unwrap(),
        RpcResponse::Health { node_id: 1, .. }
    ));
    let err = unauth
        .call(
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT 1".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(matches!(
        err,
        RpcResponse::Error(ref e) if e.code == ErrorCode::Unauthenticated
    ));

    // 2. Read-only client can Query/SyncRoutes, but is denied on Exec/Ddl/Drain.
    let mut reader = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect reader");
    assert!(matches!(
        reader
            .hello(READER_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
            .unwrap(),
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));
    assert!(matches!(
        reader
            .call(
                RpcRequest::SyncRoutes {
                    since_route_epoch: 0,
                    after_shard_id: 0,
                    limit: 10,
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::SyncRoutes { .. }
    ));
    let denied_exec = reader
        .call(
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 1,
                sql: "INSERT INTO t VALUES (1)".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(matches!(
        denied_exec,
        RpcResponse::Error(ref e) if e.code == ErrorCode::PermissionDenied
    ));
    let denied_ddl = reader
        .call(
            RpcRequest::Ddl {
                group_name: "grp".to_string(),
                ddl_sql: "CREATE TABLE t (id INT)".to_string(),
                client_instance_id: 1,
                request_id: 2,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(matches!(
        denied_ddl,
        RpcResponse::Error(ref e) if e.code == ErrorCode::PermissionDenied
    ));
    let denied_drain = reader
        .call(RpcRequest::Drain { timeout_ms: 1000 }, RPC_TIMEOUT)
        .unwrap();
    assert!(matches!(
        denied_drain,
        RpcResponse::Error(ref e) if e.code == ErrorCode::PermissionDenied
    ));

    // 3. Admin succeeds.
    let mut admin = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect admin");
    assert!(matches!(
        admin
            .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
            .unwrap(),
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));
    assert!(matches!(
        admin
            .call(
                RpcRequest::Ddl {
                    group_name: "grp".to_string(),
                    ddl_sql: "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
                    client_instance_id: 9,
                    request_id: 1,
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::Ddl { .. }
    ));

    srv.shutdown();
}

#[test]
fn multilane_ddl_rollback_steering_tx_split_and_drain() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv =
        DbnodeServer::start_with_backend(base_cfg(1, 3), backend.clone(), None).expect("start server");
    // Spread 3 shards across all 3 lanes (0, 1, 2).
    setup_group_and_shards(&srv, "orders", &[(10, 0), (11, 1), (12, 2)]);

    let mut admin = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect admin");
    admin
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .unwrap();

    // Multi-lane DDL propagates to all 3 lanes.
    let ddl_resp = admin
        .call(
            RpcRequest::Ddl {
                group_name: "orders".to_string(),
                ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)".to_string(),
                client_instance_id: 1,
                request_id: 1,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(matches!(ddl_resp, RpcResponse::Ddl { .. }));

    // Partial-failure DDL rollback: lock shard 11 (lane 1), then run DDL -- shards 10 & 12 must roll back!
    let tx_lock = match admin
        .call(
            RpcRequest::TxBegin {
                shard_id: 11,
                route_epoch: 0,
                ttl_ms: 10_000,
            },
            RPC_TIMEOUT,
        )
        .unwrap()
    {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    let bad_ddl = admin
        .call(
            RpcRequest::Ddl {
                group_name: "orders".to_string(),
                ddl_sql: "CREATE TABLE should_abort (id INTEGER PRIMARY KEY)".to_string(),
                client_instance_id: 1,
                request_id: 2,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(matches!(
        bad_ddl,
        RpcResponse::Error(ref e) if e.code == ErrorCode::Overloaded
    ));
    let _ = admin
        .call(
            RpcRequest::TxRollback {
                shard_id: 11,
                tx_id: tx_lock,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    // Verify `should_abort` was NOT created on shard 10 or shard 12.
    for sid in [10u64, 11, 12] {
        let q = admin
            .call(
                RpcRequest::Query {
                    shard_id: sid,
                    route_epoch: 0,
                    sql: "SELECT * FROM should_abort".to_string(),
                    params: Vec::new(),
                    limit: 10,
                    cursor: Vec::new(),
                },
                RPC_TIMEOUT,
            )
            .unwrap();
        assert!(matches!(q, RpcResponse::Error(_)), "table leaked onto shard {sid}: {q:?}");
    }

    // Cross-lane Exec + Query + interactive Tx with savepoint across shards on lanes 0, 1, 2.
    for sid in [10u64, 11, 12] {
        let r = admin
            .call(
                RpcRequest::Exec {
                    shard_id: sid,
                    route_epoch: 0,
                    client_instance_id: 2,
                    request_id: sid,
                    sql: "INSERT INTO items VALUES (?, ?)".to_string(),
                    params: vec![SqlValue::Int(sid as i64), SqlValue::Text(format!("s{sid}"))],
                },
                RPC_TIMEOUT,
            )
            .unwrap();
        assert!(matches!(r, RpcResponse::Exec { rows_affected: 1, .. }));
    }

    let tx_id = match admin
        .call(
            RpcRequest::TxBegin {
                shard_id: 10,
                route_epoch: 0,
                ttl_ms: 10_000,
            },
            RPC_TIMEOUT,
        )
        .unwrap()
    {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    assert!(matches!(
        admin
            .call(
                RpcRequest::TxStep {
                    shard_id: 10,
                    tx_id,
                    sql: "INSERT INTO items VALUES (1, 'keep')".to_string(),
                    params: Vec::new(),
                    savepoint_op: SavepointOp::Begin("sp1".to_string()),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxStep {
            rows_affected: 1,
            ..
        }
    ));
    assert!(matches!(
        admin
            .call(
                RpcRequest::TxStep {
                    shard_id: 10,
                    tx_id,
                    sql: "INSERT INTO items VALUES (2, 'discard')".to_string(),
                    params: Vec::new(),
                    savepoint_op: SavepointOp::Begin("sp2".to_string()),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxStep {
            rows_affected: 1,
            ..
        }
    ));
    assert!(matches!(
        admin
            .call(
                RpcRequest::TxStep {
                    shard_id: 10,
                    tx_id,
                    sql: String::new(),
                    params: Vec::new(),
                    savepoint_op: SavepointOp::RollbackTo("sp2".to_string()),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxStep { .. }
    ));
    assert!(matches!(
        admin
            .call(
                RpcRequest::TxCommit {
                    shard_id: 10,
                    tx_id,
                    client_instance_id: 3,
                    request_id: 1,
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxCommit { .. }
    ));

    // Verify rows on shard 10.
    let q = admin
        .call(
            RpcRequest::Query {
                shard_id: 10,
                route_epoch: 0,
                sql: "SELECT id, label FROM items ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    match q {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 2);
            assert_eq!(int_val(&rows[0].values[0]), 1);
            assert_eq!(text_val(&rows[0].values[1]), "keep");
            assert_eq!(int_val(&rows[1].values[0]), 10);
        }
        other => panic!("expected Query rows, got {other:?}"),
    }

    // Split shard 10 and verify parent eviction + reopening both children.
    let split_key = encode_key(&[KeyCol::Int(5)], &[]);
    let (left_id, right_id) = match admin
        .call(
            RpcRequest::Split {
                shard_id: 10,
                split_key,
                client_instance_id: 4,
                request_id: 1,
            },
            RPC_TIMEOUT,
        )
        .unwrap()
    {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            ..
        } => (left_shard_id, right_shard_id),
        other => panic!("expected Split, got {other:?}"),
    };
    let parent_err = admin
        .call(
            RpcRequest::Query {
                shard_id: 10,
                route_epoch: 0,
                sql: "SELECT id FROM items".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(matches!(
        parent_err,
        RpcResponse::Error(ref e) if e.code == ErrorCode::ShardSplitting
    ));
    for (child_id, want) in [(left_id, vec![1i64]), (right_id, vec![10i64])] {
        let cq = admin
            .call(
                RpcRequest::Query {
                    shard_id: child_id,
                    route_epoch: 0,
                    sql: "SELECT id FROM items ORDER BY id ASC".to_string(),
                    params: Vec::new(),
                    limit: 10,
                    cursor: Vec::new(),
                },
                RPC_TIMEOUT,
            )
            .unwrap();
        let got: Vec<i64> = match cq {
            RpcResponse::Query { rows, .. } => {
                rows.into_iter().map(|r| int_val(&r.values[0])).collect()
            }
            other => panic!("child {child_id} failed: {other:?}"),
        };
        assert_eq!(got, want, "split child {child_id} returned wrong rows");
    }

    // Drain across all 3 lanes flushes all open shards.
    let drain = admin
        .call(RpcRequest::Drain { timeout_ms: 5_000 }, RPC_TIMEOUT)
        .unwrap();
    match drain {
        RpcResponse::Drain { drained_shards, ok } => {
            assert!(ok);
            assert!(drained_shards >= 3, "expected >=3 drained shards, got {drained_shards}");
        }
        other => panic!("expected Drain, got {other:?}"),
    }

    srv.shutdown();
}

#[test]
fn outbox_drainer_delivery_idempotency_and_lock_refusal() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv =
        DbnodeServer::start_with_backend(base_cfg(1, 3), backend, None).expect("start server");
    setup_group_and_shards(&srv, "ob", &[(1, 0), (2, 2)]);

    let mut admin = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect admin");
    admin
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .unwrap();

    // Lock target shard 2 with an interactive transaction so OutboxDrainer must NOT drop entries.
    let tx_id = match admin
        .call(
            RpcRequest::TxBegin {
                shard_id: 2,
                route_epoch: 0,
                ttl_ms: 10_000,
            },
            RPC_TIMEOUT,
        )
        .unwrap()
    {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };

    assert!(srv.enqueue_outbox(
        1,
        2,
        OutboxBatchItem {
            outbox_seq: 1,
            op_kind: "inc".to_string(),
            target_hash: b"k1".to_vec(),
            delta: 42,
        },
    ));
    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(
        srv.bg_stats()
            .outbox_pending
            .load(std::sync::atomic::Ordering::Relaxed),
        1,
        "locked target shard must retain outbox entry"
    );

    // Release lock -> outbox delivers and deletes source row.
    admin
        .call(
            RpcRequest::TxRollback {
                shard_id: 2,
                tx_id,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if srv
            .bg_stats()
            .outbox_pending
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            break;
        }
        assert!(Instant::now() < deadline, "outbox failed to drain after unlock");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Re-enqueue duplicate seq=1 -> idempotently accepted and drained.
    assert!(srv.enqueue_outbox(
        1,
        2,
        OutboxBatchItem {
            outbox_seq: 1,
            op_kind: "inc".to_string(),
            target_hash: b"k1".to_vec(),
            delta: 42,
        },
    ));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if srv
            .bg_stats()
            .outbox_pending
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            break;
        }
        assert!(Instant::now() < deadline, "duplicate outbox entry failed to drain");
        std::thread::sleep(Duration::from_millis(20));
    }

    let qo = admin
        .call(
            RpcRequest::QueryOutbox {
                shard_id: 2,
                limit: 10,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    match qo {
        RpcResponse::QueryOutbox { watermarks, .. } => {
            assert_eq!(watermarks.len(), 1);
            assert_eq!(watermarks[0].source_shard_id, 1);
            assert_eq!(watermarks[0].applied_seq, 1);
        }
        other => panic!("expected QueryOutbox, got {other:?}"),
    }

    srv.shutdown();
}

#[test]
fn failover_dead_lease_takeover_between_two_servers() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut cfg1 = base_cfg(1, 2);
    cfg1.lease_ttl_ms = 200;
    cfg1.failover_poll_ms = 50;
    let mut srv1 =
        DbnodeServer::start_with_backend(cfg1, backend.clone(), None).expect("start srv1");
    setup_group_and_shards(&srv1, "fo", &[(5, 1)]);

    let mut c1 = DbnodeRpcClient::connect(srv1.bind_addr(), None).expect("connect c1");
    c1.hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .unwrap();
    assert!(matches!(
        c1.call(
            RpcRequest::Ddl {
                group_name: "fo".to_string(),
                ddl_sql: "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)".to_string(),
                client_instance_id: 1,
                request_id: 1,
            },
            RPC_TIMEOUT
        )
        .unwrap(),
        RpcResponse::Ddl { .. }
    ));
    assert!(matches!(
        c1.call(
            RpcRequest::Exec {
                shard_id: 5,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 2,
                sql: "INSERT INTO kv VALUES (7, 'survived')".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT
        )
        .unwrap(),
        RpcResponse::Exec { rows_affected: 1, .. }
    ));
    // Flush & persist ShardZero so srv2 reloads the exact committed catalog + shard data.
    assert!(matches!(
        c1.call(RpcRequest::Drain { timeout_ms: 5_000 }, RPC_TIMEOUT)
            .unwrap(),
        RpcResponse::Drain { ok: true, .. }
    ));
    let (_ptr, _sup) = srv1.save_shard0_durable().expect("save shard0");
    srv1.shutdown();
    backend.expire_lease_for_test(
        &morzedb_dbnode::paths::host_lease_key(TENANT, 1),
        now_ms().saturating_add(10_000),
    );

    let mut cfg2 = base_cfg(2, 2);
    cfg2.lease_ttl_ms = 200;
    cfg2.failover_poll_ms = 50;
    let mut srv2 =
        DbnodeServer::start_with_backend(cfg2, backend.clone(), None).expect("start srv2");

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if srv2
            .route_snapshot()
            .get_shard(5)
            .is_some_and(|r| r.owner_node_id == 2)
        {
            break;
        }
        assert!(Instant::now() < deadline, "srv2 failed to take over dead shard 5");
        std::thread::sleep(Duration::from_millis(25));
    }

    let mut c2 = DbnodeRpcClient::connect(srv2.bind_addr(), None).expect("connect c2");
    c2.hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .unwrap();
    let q = c2
        .call(
            RpcRequest::Query {
                shard_id: 5,
                route_epoch: 0,
                sql: "SELECT v FROM kv WHERE k = 7".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    match q {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(text_val(&rows[0].values[0]), "survived");
        }
        other => panic!("expected Query after failover, got {other:?}"),
    }

    srv2.shutdown();
}

#[test]
fn dbnode_cli_fail_closed_auth_and_flag_validation() {
    let bin = dbnode_bin();
    assert!(bin.exists(), "build dbnode binary first: {}", bin.display());

    // Missing auth fails closed with exit code 2.
    let out = Command::new(&bin)
        .args([
            "--cnode-peers=127.0.0.1:7001",
            "--bind=127.0.0.1:0",
            "--node-id=1",
        ])
        .env_remove("MORZEDB_AUTH_TOKEN")
        .output()
        .expect("run dbnode");
    assert_eq!(out.status.code(), Some(2), "stderr: {}", String::from_utf8_lossy(&out.stderr));

    // Unknown flag exits with code 2.
    let out2 = Command::new(&bin)
        .arg("--not-a-valid-flag")
        .output()
        .expect("run dbnode invalid flag");
    assert_eq!(out2.status.code(), Some(2));

    // Missing cnode target exits with code 2.
    let out3 = Command::new(&bin)
        .args(["--auth-token=tok", "--bind=127.0.0.1:0"])
        .output()
        .expect("run dbnode missing target");
    assert_eq!(out3.status.code(), Some(2));
}

#[test]
fn ddl_on_empty_group_rejected_without_dedupe_poisoning() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv =
        DbnodeServer::start_with_backend(base_cfg(1, 2), backend, None).expect("start server");
    let mut admin = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect admin");
    admin
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .unwrap();

    // Calling DDL for a group with zero shards must return InvalidArgument.
    let err1 = admin
        .call(
            RpcRequest::Ddl {
                group_name: "empty_grp".to_string(),
                ddl_sql: "CREATE TABLE t (id INTEGER PRIMARY KEY)".to_string(),
                client_instance_id: 77,
                request_id: 100,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(
        matches!(err1, RpcResponse::Error(ref e) if e.code == ErrorCode::InvalidArgument),
        "expected InvalidArgument for 0-shard group DDL, got {err1:?}"
    );

    // Retry with the same (client_instance_id, request_id) after creating a shard:
    // must NOT replay a cached success or failure from ddl_dedupe.
    setup_group_and_shards(&srv, "empty_grp", &[(30, 1)]);
    let ok = admin
        .call(
            RpcRequest::Ddl {
                group_name: "empty_grp".to_string(),
                ddl_sql: "CREATE TABLE t (id INTEGER PRIMARY KEY)".to_string(),
                client_instance_id: 77,
                request_id: 100,
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(
        matches!(ok, RpcResponse::Ddl { .. }),
        "expected DDL retry to succeed after shard creation, got {ok:?}"
    );

    srv.shutdown();
}

#[test]
fn split_marks_parent_splitting_while_offlane_split_in_flight() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv =
        DbnodeServer::start_with_backend(base_cfg(1, 2), backend.clone(), None).expect("start server");
    setup_group_and_shards(&srv, "sp", &[(20, 0)]);

    let mut admin = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect admin");
    admin
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .unwrap();
    assert!(matches!(
        admin
            .call(
                RpcRequest::Ddl {
                    group_name: "sp".to_string(),
                    ddl_sql: "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
                    client_instance_id: 1,
                    request_id: 1,
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::Ddl { .. }
    ));
    assert!(matches!(
        admin
            .call(
                RpcRequest::Exec {
                    shard_id: 20,
                    route_epoch: 0,
                    client_instance_id: 1,
                    request_id: 2,
                    sql: "INSERT INTO kv VALUES (1, 'a')".to_string(),
                    params: Vec::new(),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::Exec { rows_affected: 1, .. }
    ));

    // Pause bg_worker inside the split manifest write so parent.splitting stays true.
    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let entered_hook = Arc::clone(&entered);
    let release_hook = Arc::clone(&release);
    backend.set_put_hook(Some(Arc::new(move |path: &str| {
        if path.contains("/manifests/") && !entered_hook.swap(true, Ordering::AcqRel) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !release_hook.load(Ordering::Acquire) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    })));

    let addr = srv.bind_addr();
    let split_key = encode_key(&[KeyCol::Int(5)], &[]);
    let splitter = std::thread::spawn(move || {
        let mut c = DbnodeRpcClient::connect(addr, None).expect("connect splitter");
        c.hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
            .unwrap();
        c.call(
            RpcRequest::Split {
                shard_id: 20,
                split_key,
                client_instance_id: 2,
                request_id: 1,
            },
            RPC_TIMEOUT,
        )
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    while !entered.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "split never entered manifest put_hook");
        std::thread::sleep(Duration::from_millis(2));
    }

    // While split is paused mid-flight, writes to parent MUST be rejected with ShardSplitting.
    let rejected = admin
        .call(
            RpcRequest::Exec {
                shard_id: 20,
                route_epoch: 0,
                client_instance_id: 3,
                request_id: 99,
                sql: "INSERT INTO kv VALUES (2, 'blocked')".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert!(
        matches!(rejected, RpcResponse::Error(ref e) if e.code == ErrorCode::ShardSplitting),
        "expected ShardSplitting while split in flight, got {rejected:?}"
    );

    release.store(true, Ordering::Release);
    backend.set_put_hook(None);
    let split_res = splitter.join().expect("join splitter").expect("split call");
    assert!(matches!(split_res, RpcResponse::Split { .. }), "split failed: {split_res:?}");

    srv.shutdown();
}

#[test]
fn failed_wal_evicts_poisoned_shard_without_leaking_dedupe_or_lock() {
    use morze_auth::{Action, ConnectionAuthMiddleware, PolicyAclAuthorizer, Principal, StaticTokenAuth};
    use morzedb_dbnode::lane::{BgJob, LaneAuth, LaneState, BG_RING_CAP};
    use morzedb_dbnode::{LeaseStatus, LfsShardStorage, ShardZero};
    use reactor::{wake_channel, LaneCell, WakeDoorbell};

    let now = now_ms();
    let cfg = base_cfg(1, 1);
    let backend = Arc::new(InMemoryFsBackend::new());
    let storage = Arc::new(LaneCell::new(LfsShardStorage::new(
        TENANT,
        backend.clone(),
        cfg.lsm.clone(),
        cfg.max_wal_seg_bytes,
        cfg.max_wal_seg_extents,
    )));
    let mut s0 = ShardZero::new(TENANT);
    let grp = s0.register_table_group("g", "range", "", now).unwrap();
    s0.create_shard(1, grp.group_id, Vec::new(), Vec::new(), 1, "127.0.0.1:0".into(), 0, 1)
        .unwrap();
    let shard0 = Arc::new(LaneCell::new(s0));
    let lease = Arc::new(LeaseStatus::new(1, now + 60_000, true));
    let db = Arc::new(WakeDoorbell::new().expect("doorbell"));
    let (bg_tx, _bg_rx) = wake_channel::<BgJob>(BG_RING_CAP, 0, db);

    let mut authn = StaticTokenAuth::new();
    authn
        .try_add_token(
            b"short-lived".to_vec(),
            Principal {
                tenant_id: TENANT.to_string(),
                subject_id: "s1".to_string(),
                roles: vec!["admin".to_string()],
                expires_at_ms: Some(now + 500),
            },
        )
        .unwrap();
    let mw = ConnectionAuthMiddleware::new(Arc::new(authn), Arc::new(PolicyAclAuthorizer::new()));
    let auth = LaneAuth::from_middleware(mw, TENANT);

    let mut lane = LaneState::new(0, 1, cfg, auth, storage, shard0, backend, lease, bg_tx, now);
    let hello = lane.dispatch_rpc_immediate(
        7,
        RpcRequest::Hello {
            auth_token: b"short-lived".to_vec(),
            tenant_id: TENANT.to_string(),
        },
        0,
        now,
    );
    assert!(matches!(hello, RpcResponse::Hello { authenticated: true, .. }));
    // Verify authorize_peer_with_expiry returns the session expiry for forwarding clamps.
    assert_eq!(
        lane.auth.authorize_peer_with_expiry(7, Action::Write, now),
        Ok(Some(now + 500))
    );

    assert!(matches!(
        lane.dispatch_rpc_immediate(
            7,
            RpcRequest::Ddl {
                group_name: "g".to_string(),
                ddl_sql: "CREATE TABLE t (id INTEGER PRIMARY KEY)".to_string(),
                client_instance_id: 1,
                request_id: 1,
            },
            0,
            now
        ),
        RpcResponse::Ddl { .. }
    ));
    let tx_id = match lane.dispatch_rpc_immediate(
        7,
        RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        now,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    assert_eq!(lane.txs.len(), 1);
    assert!(lane.shards.contains(1));

    lane.evict_poisoned_shard(1, now);
    assert!(!lane.shards.contains(1), "poisoned shard must be evicted");
    assert_eq!(lane.txs.len(), 0, "txs on evicted poisoned shard must be dropped");
    assert!(matches!(
        lane.dispatch_rpc_immediate(
            7,
            RpcRequest::TxStep {
                shard_id: 1,
                tx_id,
                sql: "SELECT 1".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            now
        ),
        RpcResponse::Error(ref e) if e.code == ErrorCode::TxExpired
    ));
}

#[test]
#[ignore]
fn live_syscall_seed() {
    use cnode::map::{PoolPolicy, ProtectionSpec};
    use cnode::wire::Anchor;
    use diskio::FlushPolicy;
    use morze_cnode_client::CnodeClient;
    use morze_fs_client::FsClient;
    use morzedb_dbnode::{LfsFsBackend, ShardZero};

    let anchor_path: PathBuf = std::env::var("MORZEDB_PROBE_ANCHOR")
        .expect("MORZEDB_PROBE_ANCHOR")
        .into();
    let db_addr = std::env::var("MORZEDB_PROBE_ADDR").expect("MORZEDB_PROBE_ADDR");
    let tenant = std::env::var("MORZEDB_PROBE_TENANT").expect("MORZEDB_PROBE_TENANT");
    let anchor = Anchor::load(&anchor_path).expect("load anchor");

    let mut cnode = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(map) = cnode.get_map(0) {
            if map.nodes.len() >= 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "snodes failed to register");
        std::thread::sleep(Duration::from_millis(50));
    }
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    let _ = cnode.create_pool(1, "db-pool".to_string(), policy, 64);

    let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
    fs.init_root(1).expect("init_root");

    let backend = LfsFsBackend::from_anchor(anchor).expect("lfs backend");
    let mut s0 = ShardZero::new(tenant);
    let grp = s0
        .register_table_group("probe", "range", "", now_ms())
        .expect("register group");
    s0.create_shard(1, grp.group_id, Vec::new(), Vec::new(), 1, db_addr.clone(), 0, 1)
        .expect("create shard 1");
    let grp2 = s0
        .register_table_group("probe_cold", "range", "", now_ms())
        .expect("register cold group");
    s0.create_shard(2, grp2.group_id, Vec::new(), Vec::new(), 1, db_addr, 1, 1)
        .expect("create shard 2");
    let (_ptr, _sup) = s0
        .save_snapshot_durable(&backend, None)
        .expect("save shard0");
}

#[test]
#[ignore]
fn live_syscall_probe() {
    let addr: SocketAddr = std::env::var("MORZEDB_PROBE_ADDR")
        .expect("MORZEDB_PROBE_ADDR")
        .parse()
        .expect("parse MORZEDB_PROBE_ADDR");
    let token = std::env::var("MORZEDB_PROBE_TOKEN").expect("MORZEDB_PROBE_TOKEN");
    let tenant = std::env::var("MORZEDB_PROBE_TENANT").expect("MORZEDB_PROBE_TENANT");

    let mut client =
        DbnodeRpcClient::connect(addr, Some(token.as_bytes().to_vec())).expect("connect probe");
    let hello = client
        .hello(token.as_bytes().to_vec(), tenant, Duration::from_secs(5))
        .expect("hello probe");
    assert!(matches!(
        hello,
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));
    let mut rpc_count = 1u64;

    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "probe".to_string(),
                    ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
                    client_instance_id: 1,
                    request_id: 1,
                },
                Duration::from_secs(10),
            )
            .expect("ddl probe"),
        RpcResponse::Ddl { .. }
    ));
    rpc_count += 1;

    for i in 1..=20i64 {
        assert!(matches!(
            client
                .call(
                    RpcRequest::Exec {
                        shard_id: 1,
                        route_epoch: 0,
                        client_instance_id: 1,
                        request_id: 1 + i as u64,
                        sql: "INSERT INTO items VALUES (?, ?)".to_string(),
                        params: vec![SqlValue::Int(i), SqlValue::Text(format!("val-{i}"))],
                    },
                    Duration::from_secs(10),
                )
                .expect("exec probe"),
            RpcResponse::Exec { rows_affected: 1, .. }
        ));
        rpc_count += 1;
    }

    assert!(matches!(
        client
            .call(
                RpcRequest::Drain { timeout_ms: 10_000 },
                Duration::from_secs(10),
            )
            .expect("drain probe"),
        RpcResponse::Drain { ok: true, .. }
    ));
    rpc_count += 1;

    let q = client
        .call(
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT id, v FROM items ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 50,
                cursor: Vec::new(),
            },
            Duration::from_secs(10),
        )
        .expect("query probe");
    assert!(matches!(q, RpcResponse::Query { ref rows, .. } if rows.len() == 20));
    rpc_count += 1;

    let sr_scan = client
        .call(
            RpcRequest::ScanRange {
                shard_id: 1,
                route_epoch: 0,
                cf_id: 1,
                low_key: Vec::new(),
                high_key: Vec::new(),
                limit: 50,
            },
            Duration::from_secs(10),
        )
        .expect("scan_range probe");
    assert!(matches!(sr_scan, RpcResponse::ScanRange { ref pairs, .. } if !pairs.is_empty()));
    rpc_count += 1;

    let skip_scan = client
        .call(
            RpcRequest::SkipScanPrefixes {
                shard_id: 1,
                route_epoch: 0,
                cf_id: 1,
                prefix_len: 2,
                start_key: Vec::new(),
                limit: 50,
            },
            Duration::from_secs(10),
        )
        .expect("skip_scan probe");
    assert!(matches!(
        skip_scan,
        RpcResponse::SkipScanPrefixes { ref prefixes, .. } if !prefixes.is_empty()
    ));
    rpc_count += 1;

    // Exercise cold shard open on shard 2 (lane 1), flush, Query, ScanRange, and SkipScanPrefixes.
    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "probe_cold".to_string(),
                    ddl_sql: "CREATE TABLE cold_items (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
                    client_instance_id: 2,
                    request_id: 1,
                },
                Duration::from_secs(10),
            )
            .expect("cold shard ddl probe"),
        RpcResponse::Ddl { .. }
    ));
    rpc_count += 1;

    for i in 1..=5i64 {
        assert!(matches!(
            client
                .call(
                    RpcRequest::Exec {
                        shard_id: 2,
                        route_epoch: 0,
                        client_instance_id: 2,
                        request_id: 1 + i as u64,
                        sql: "INSERT INTO cold_items VALUES (?, ?)".to_string(),
                        params: vec![SqlValue::Int(i), SqlValue::Text(format!("cold-{i}"))],
                    },
                    Duration::from_secs(10),
                )
                .expect("cold shard exec probe"),
            RpcResponse::Exec { rows_affected: 1, .. }
        ));
        rpc_count += 1;
    }

    assert!(matches!(
        client
            .call(
                RpcRequest::Drain { timeout_ms: 10_000 },
                Duration::from_secs(10),
            )
            .expect("cold drain probe"),
        RpcResponse::Drain { ok: true, .. }
    ));
    rpc_count += 1;

    let q2 = client
        .call(
            RpcRequest::Query {
                shard_id: 2,
                route_epoch: 0,
                sql: "SELECT id, v FROM cold_items ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 50,
                cursor: Vec::new(),
            },
            Duration::from_secs(10),
        )
        .expect("cold query probe");
    assert!(matches!(q2, RpcResponse::Query { ref rows, .. } if rows.len() == 5));
    rpc_count += 1;

    let sr_scan2 = client
        .call(
            RpcRequest::ScanRange {
                shard_id: 2,
                route_epoch: 0,
                cf_id: 1,
                low_key: Vec::new(),
                high_key: Vec::new(),
                limit: 50,
            },
            Duration::from_secs(10),
        )
        .expect("cold scan_range probe");
    assert!(matches!(sr_scan2, RpcResponse::ScanRange { ref pairs, .. } if !pairs.is_empty()));
    rpc_count += 1;

    let skip_scan2 = client
        .call(
            RpcRequest::SkipScanPrefixes {
                shard_id: 2,
                route_epoch: 0,
                cf_id: 1,
                prefix_len: 2,
                start_key: Vec::new(),
                limit: 50,
            },
            Duration::from_secs(10),
        )
        .expect("cold skip_scan probe");
    assert!(matches!(
        skip_scan2,
        RpcResponse::SkipScanPrefixes { ref prefixes, .. } if !prefixes.is_empty()
    ));
    rpc_count += 1;

    for _ in 0..50 {
        let h = client
            .call(RpcRequest::Health, Duration::from_secs(5))
            .expect("health probe");
        assert!(matches!(h, RpcResponse::Health { .. }));
        let sr = client
            .call(
                RpcRequest::SyncRoutes {
                    since_route_epoch: 0,
                    after_shard_id: 0,
                    limit: 10,
                },
                Duration::from_secs(5),
            )
            .expect("sync routes probe");
        assert!(matches!(sr, RpcResponse::SyncRoutes { .. }));
        rpc_count += 2;
    }
    println!("probe_rpcs={rpc_count}");
}

#[test]
fn auto_memtable_flush_advances_manifest_and_trims_wal() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut cfg = base_cfg(1, 2);
    cfg.memtable_flush_bytes = 4 * 1024;
    cfg.max_wal_seg_extents = 4;
    let srv = DbnodeServer::start_with_backend(cfg, backend.clone(), None).expect("start server");
    setup_group_and_shards(&srv, "grp_auto", &[(1, 0)]);

    let mut client = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect");
    client
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .expect("hello");

    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "grp_auto".to_string(),
                    ddl_sql: "CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
                    client_instance_id: 1,
                    request_id: 1,
                },
                RPC_TIMEOUT,
            )
            .expect("ddl"),
        RpcResponse::Ddl { .. }
    ));

    let payload = "x".repeat(512);
    for i in 1..=20i64 {
        assert!(matches!(
            client
                .call(
                    RpcRequest::Exec {
                        shard_id: 1,
                        route_epoch: 0,
                        client_instance_id: 1,
                        request_id: 1 + i as u64,
                        sql: "INSERT INTO kv VALUES (?, ?)".to_string(),
                        params: vec![SqlValue::Int(i), SqlValue::Text(payload.clone())],
                    },
                    RPC_TIMEOUT,
                )
                .expect("exec"),
            RpcResponse::Exec { rows_affected: 1, .. }
        ));
    }

    let wal_dir = morzedb_dbnode::shard_wal_dir(TENANT, 1);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut flushed = false;
    while Instant::now() < deadline {
        let gen = srv
            .route_snapshot()
            .get_shard(1)
            .map(|r| r.manifest_gen)
            .unwrap_or(0);
        let wal_segs = backend.readdir_names(&wal_dir).unwrap_or_default();
        if gen >= 1 && !wal_segs.iter().any(|n| n == "0000000000000001.wal") {
            flushed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let final_gen = srv
        .route_snapshot()
        .get_shard(1)
        .map(|r| r.manifest_gen)
        .unwrap_or(0);
    let final_wal = backend.readdir_names(&wal_dir).unwrap_or_default();
    assert!(
        flushed,
        "expected automatic memtable flush to advance manifest_gen >= 1 and trim old WAL segment 1: manifest_gen={final_gen}, wal={final_wal:?}"
    );
}

#[test]
fn ddl_create_table_group_rolls_back_on_empty_group_error() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let cfg = base_cfg(1, 2);
    let mut srv = DbnodeServer::start_with_backend(cfg, backend.clone(), None).expect("start server");

    let mut client = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect");
    client
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .expect("hello");

    let resp = client
        .call(
            RpcRequest::Ddl {
                group_name: "durable_grp".to_string(),
                ddl_sql: "CREATE TABLE GROUP durable_grp SHARD BY RANGE".to_string(),
                client_instance_id: 9,
                request_id: 1,
            },
            RPC_TIMEOUT,
        )
        .expect("ddl create table group");
    // No shards yet in durable_grp, so coordinator returns error and rolls back the group.
    assert!(
        matches!(resp, RpcResponse::Error(ref e) if e.code == ErrorCode::InvalidArgument),
        "expected empty-group rollback error, got {resp:?}"
    );
    assert!(
        !srv.route_snapshot()
            .table_groups_info()
            .iter()
            .any(|g| g.group_name == "durable_grp"),
        "failed DDL must roll back newly registered table group"
    );

    srv.shutdown();
}

#[test]
fn seal_file_rejects_subsequent_append_and_health_reports_lease_loss() {
    use morzedb_dbnode::{host_lease_key, DbStorageError};

    let backend = Arc::new(InMemoryFsBackend::new());
    let path = format!("/{TENANT}/seal_test.wal");
    backend.mkdir_p(&format!("/{TENANT}")).expect("mkdir_p");
    backend.put_file(&path, b"first").expect("put_file");
    backend.append_file(&path, b"-second").expect("append before seal");
    backend.seal_file(&path).expect("seal_file");
    let err = backend.append_file(&path, b"-third").unwrap_err();
    assert!(
        matches!(err, DbStorageError::LeaseLost(_)),
        "expected LeaseLost on append after seal_file, got {err:?}"
    );

    let mut srv =
        DbnodeServer::start_with_backend(base_cfg(1, 2), backend.clone(), None).expect("start");
    let mut client = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect");
    client
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .expect("hello");

    let health_ok = client
        .call(RpcRequest::Health, RPC_TIMEOUT)
        .expect("health ok");
    assert!(
        matches!(health_ok, RpcResponse::Health { ref status, .. } if status == "ok"),
        "expected healthy status 'ok', got {health_ok:?}"
    );

    let hkey = host_lease_key(TENANT, srv.node_id());
    backend.expire_lease_for_test(&hkey, u64::MAX);
    srv.host_lease_status().mark_lost();

    let health_lost = client
        .call(RpcRequest::Health, RPC_TIMEOUT)
        .expect("health after lease loss");
    assert!(
        matches!(health_lost, RpcResponse::Health { ref status, .. } if status == "lease_lost"),
        "expected 'lease_lost' status, got {health_lost:?}"
    );

    srv.shutdown();
}

#[test]
fn auto_compaction_triggers_after_flushes_exceed_l0_trigger() {
    use morze_lsm::LsmManifest;
    use morzedb_dbnode::{shard_manifest_path, shard_manifest_ptr_key, ShardManifestFile, ShardManifestPtr};

    let backend = Arc::new(InMemoryFsBackend::new());
    let mut cfg = base_cfg(1, 2);
    cfg.memtable_flush_bytes = 1;
    cfg.lsm.l0_compaction_trigger = 2;
    cfg.lsm.num_levels = 4;
    cfg.lsm.target_sst_bytes = 4 * 1024;
    let mut srv =
        DbnodeServer::start_with_backend(cfg, backend.clone(), None).expect("start server");
    setup_group_and_shards(&srv, "grp_compact", &[(1, 0)]);

    let mut client = DbnodeRpcClient::connect(srv.bind_addr(), None).expect("connect");
    client
        .hello(ADMIN_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .expect("hello");

    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "grp_compact".to_string(),
                    ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
                    client_instance_id: 1,
                    request_id: 1,
                },
                RPC_TIMEOUT,
            )
            .expect("ddl"),
        RpcResponse::Ddl { .. }
    ));

    let ptr_key = shard_manifest_ptr_key(TENANT, 1);
    let mut req_id = 2u64;
    let mut next_id = 1i64;
    let mut max_seen_gen = 0u64;
    let mut compacted = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if max_seen_gen < 3 {
            let mut sql = String::from("INSERT INTO items VALUES ");
            for j in 0..8i64 {
                if j > 0 {
                    sql.push_str(", ");
                }
                let id = next_id + j;
                sql.push_str(&format!("({id}, 'v-{id}')"));
            }
            next_id += 8;
            let resp = client
                .call(
                    RpcRequest::Exec {
                        shard_id: 1,
                        route_epoch: 0,
                        client_instance_id: 1,
                        request_id: req_id,
                        sql,
                        params: Vec::new(),
                    },
                    RPC_TIMEOUT,
                )
                .expect("exec batch");
            req_id += 1;
            assert!(matches!(resp, RpcResponse::Exec { rows_affected: 8, .. }));
        }

        if let Some(ptr_bytes) = backend.kv_get(&ptr_key).expect("kv_get ptr") {
            let ptr = ShardManifestPtr::decode(&ptr_bytes).expect("decode ptr");
            max_seen_gen = max_seen_gen.max(ptr.manifest_gen);
            if max_seen_gen >= 3 {
                let mpath = shard_manifest_path(TENANT, 1, ptr.manifest_gen);
                let raw = backend.read_file(&mpath).expect("read manifest");
                let file = ShardManifestFile::decode(&raw).expect("decode manifest file");
                let lsm = LsmManifest::decode(&file.lsm_manifest_bytes).expect("decode lsm manifest");
                let l0_len = lsm.levels.first().map(|v| v.len()).unwrap_or(0);
                let l1_plus_len: usize = lsm.levels.iter().skip(1).map(|v| v.len()).sum();
                if l1_plus_len > 0 || l0_len < 3 {
                    compacted = true;
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    assert!(
        compacted,
        "expected auto-compaction after >=3 flushes (max_seen_gen={max_seen_gen}) without manual Compact RPC"
    );
    srv.shutdown();
}
