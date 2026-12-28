//! Live end-to-end tests for `MorzeDbClient`, `FiberDbReactor`, and
//! `TokioDbClient` against a 3-lane auth-enabled `DbnodeServer`.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use laneio::Ring;
use morze_client_core::now_ms;
use morzedb_client::{
    BatchStmt, DbClientConfig, DbClientError, FiberDbReactor, MorzeDbClient, SqlValue,
    TokioDbClient,
};
use morzedb_dbnode::config::TenantAuthConfig;
use morzedb_dbnode::{DbnodeConfig, DbnodeServer, InMemoryFsBackend};

const TENANT: &str = "tenant-e2e";
const ADMIN_TOKEN: &str = "e2e-admin-secret";
const READER_TOKEN: &str = "e2e-reader-secret";
const WRONG_TOKEN: &str = "wrong-secret-token";
const TIMEOUT: Duration = Duration::from_secs(10);

fn server_cfg() -> DbnodeConfig {
    let mut cfg = DbnodeConfig::for_test();
    cfg.node_id = 1;
    cfg.tenant_id = TENANT.to_string();
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = 3;
    cfg.lease_ttl_ms = 5_000;
    cfg.auth_token = Some(ADMIN_TOKEN.to_string());
    cfg.auth_tenants = vec![TenantAuthConfig {
        tenant_id: TENANT.to_string(),
        token: READER_TOKEN.to_string(),
        capabilities: 0x01, // reader only
    }];
    cfg
}

fn client_cfg(addr: SocketAddr, token: &str) -> DbClientConfig {
    DbClientConfig::new(vec![addr])
        .with_tenant_id(TENANT)
        .with_auth_token(token.as_bytes().to_vec())
        .with_request_timeout(TIMEOUT)
        .with_tx_ttl(Duration::from_secs(15))
        .with_retry_base_backoff(Duration::from_millis(10))
        .with_retry_max_backoff(Duration::from_millis(100))
        .with_max_retries(3)
        .with_route_sync_limit(2)
}

fn setup_group_and_shards_ranged(
    srv: &DbnodeServer,
    group_name: &str,
    shards: &[(u64, u16, Vec<u8>, Vec<u8>)],
) -> u64 {
    let grp = srv
        .register_table_group(group_name, "range", "", morzedb_dbnode::now_ms())
        .expect("register table group");
    for (sid, lane, low, high) in shards {
        srv.create_shard(
            *sid,
            grp.group_id,
            low.clone(),
            high.clone(),
            srv.node_id(),
            srv.bind_addr().to_string(),
            *lane,
            1,
        )
        .expect("create shard");
    }
    grp.group_id
}

fn setup_group_and_shards(srv: &DbnodeServer, group_name: &str, shard_lanes: &[(u64, u16)]) -> u64 {
    let ranged: Vec<(u64, u16, Vec<u8>, Vec<u8>)> = shard_lanes
        .iter()
        .map(|&(sid, lane)| (sid, lane, Vec::new(), Vec::new()))
        .collect();
    setup_group_and_shards_ranged(srv, group_name, &ranged)
}

/// Exact memcomparable encoding for positive `i64` matching `morzedb_turso_lsm::memcmp`.
fn encode_pos_int_key(v: i64) -> Vec<u8> {
    assert!(v > 0);
    let mag = v as u64;
    let lz = mag.leading_zeros();
    let mant = mag << lz;
    let exp = 63 - lz as i32;
    let biased = (exp + 2048) as u16;
    let mut out = Vec::with_capacity(12);
    out.push(0x01); // TAG_NUM
    out.push(0x03); // NUM_POS_FINITE
    out.extend_from_slice(&biased.to_be_bytes());
    out.extend_from_slice(&mant.to_be_bytes());
    out
}

fn run_fiber<R: 'static>(reactor: &mut FiberDbReactor<R>) -> R {
    let deadline = std::time::Instant::now() + TIMEOUT;
    loop {
        reactor.drive_once(now_ms());
        let done = reactor.take_finished();
        if let Some(res) = done.into_iter().next() {
            return res;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "fiber reactor timed out"
        );
        let _ = reactor.wait_on_ring(0, 500);
    }
}

#[test]
fn blocking_client_auth_crud_tx_idempotency_split_and_drain() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv = DbnodeServer::start_with_backend(server_cfg(), backend, None)
        .expect("start 3-lane server");
    let addr = srv.bind_addr();
    let grp_id = setup_group_and_shards_ranged(
        &srv,
        "orders",
        &[
            (10, 0, Vec::new(), encode_pos_int_key(100)),
            (11, 1, encode_pos_int_key(100), encode_pos_int_key(200)),
            (12, 2, encode_pos_int_key(200), Vec::new()),
        ],
    );

    // 1. Health works; wrong token is rejected with Unauthenticated.
    let mut bad = MorzeDbClient::connect(client_cfg(addr, WRONG_TOKEN)).expect("connect bad");
    let health = bad.health(addr).expect("health");
    assert_eq!(health.node_id, 1);
    assert_eq!(health.status, "ok");
    let bad_err = bad
        .refresh_routes()
        .expect_err("wrong token must be rejected");
    assert!(
        matches!(bad_err, DbClientError::Unauthenticated(_)),
        "expected Unauthenticated, got {bad_err:?}"
    );

    // 2. Read-only role can refresh routes and query, but cannot exec or ddl.
    let mut reader = MorzeDbClient::connect(client_cfg(addr, READER_TOKEN)).expect("connect reader");
    reader.refresh_routes().expect("reader refresh_routes");
    assert_eq!(reader.route_table().len(), 3);
    let denied_exec = reader
        .exec(10, "INSERT INTO items VALUES (1, 'no')", Vec::new())
        .expect_err("reader exec must fail");
    assert!(matches!(denied_exec, DbClientError::PermissionDenied(_)));
    let denied_ddl = reader
        .ddl("orders", "CREATE TABLE blocked (id INTEGER PRIMARY KEY)")
        .expect_err("reader ddl must fail");
    assert!(matches!(denied_ddl, DbClientError::PermissionDenied(_)));

    // 3. Admin DDL + Exec + ExecBatch + paginated Query.
    let mut admin = MorzeDbClient::connect(client_cfg(addr, ADMIN_TOKEN)).expect("connect admin");
    admin.refresh_routes().expect("admin refresh_routes");
    assert_eq!(admin.route_table().group_routes(grp_id).len(), 3);

    admin
        .ddl(
            "orders",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
        )
        .expect("create items table");

    // Two distinct clients both starting at request_id = 1 must NOT collide.
    let mut admin2 = MorzeDbClient::connect(client_cfg(addr, ADMIN_TOKEN)).expect("connect admin2");
    assert_ne!(admin.client_instance_id(), admin2.client_instance_id());
    admin2.refresh_routes().expect("admin2 refresh_routes");

    let e1 = admin
        .exec(
            10,
            "INSERT INTO items VALUES (?, ?)",
            vec![SqlValue::Int(1), SqlValue::Text("from_c1".to_string())],
        )
        .expect("exec c1");
    assert_eq!(e1.rows_affected, 1);

    let e2 = admin2
        .exec(
            10,
            "INSERT INTO items VALUES (?, ?)",
            vec![SqlValue::Int(2), SqlValue::Text("from_c2".to_string())],
        )
        .expect("exec c2");
    assert_eq!(e2.rows_affected, 1);

    // ExecBatch inserts rows 3, 4, 8 on shard 10.
    let batch = admin
        .exec_batch(
            10,
            vec![
                BatchStmt {
                    sql: "INSERT INTO items VALUES (?, ?)".to_string(),
                    params: vec![SqlValue::Int(3), SqlValue::Text("b3".to_string())],
                },
                BatchStmt {
                    sql: "INSERT INTO items VALUES (?, ?)".to_string(),
                    params: vec![SqlValue::Int(4), SqlValue::Text("b4".to_string())],
                },
                BatchStmt {
                    sql: "INSERT INTO items VALUES (?, ?)".to_string(),
                    params: vec![SqlValue::Int(8), SqlValue::Text("b8".to_string())],
                },
            ],
        )
        .expect("exec_batch");
    assert_eq!(batch.results.len(), 3);

    // Paginated query checking has_more + cursor + Arc<[String]> sharing.
    let p1 = admin
        .query(
            10,
            "SELECT id, label FROM items ORDER BY id ASC",
            Vec::new(),
            2,
            &[],
        )
        .expect("page 1");
    assert!(p1.has_more);
    assert!(!p1.next_cursor.is_empty());
    assert_eq!(p1.rows.len(), 2);
    assert!(Arc::ptr_eq(p1.rows[0].columns(), p1.rows[1].columns()));
    assert_eq!(p1.rows[0].get_i64(0), Some(1));
    assert_eq!(p1.rows[0].get_str(1), Some("from_c1"));
    assert_eq!(p1.rows[1].get_i64(0), Some(2));
    assert_eq!(p1.rows[1].get_str(1), Some("from_c2"));

    let p2 = admin
        .query(
            10,
            "SELECT id, label FROM items ORDER BY id ASC",
            Vec::new(),
            2,
            &p1.next_cursor,
        )
        .expect("page 2");
    assert!(p2.has_more);
    assert_eq!(p2.rows.len(), 2);
    assert_eq!(p2.rows[0].get_i64(0), Some(3));
    assert_eq!(p2.rows[1].get_i64(0), Some(4));

    let all = admin
        .query_all(
            10,
            "SELECT id, label FROM items ORDER BY id ASC",
            Vec::new(),
            2,
        )
        .expect("query_all");
    assert!(!all.has_more);
    assert_eq!(all.rows.len(), 5);

    // 4. Interactive TxHandle savepoints + commit.
    let mut tx = admin.begin_tx(10).expect("begin_tx");
    tx.savepoint("sp_keep").expect("savepoint sp_keep");
    tx.step(
        "INSERT INTO items VALUES (10, 'kept')",
        Vec::new(),
    )
    .expect("insert kept");
    tx.savepoint("sp_drop").expect("savepoint sp_drop");
    tx.step(
        "INSERT INTO items VALUES (11, 'dropped')",
        Vec::new(),
    )
    .expect("insert dropped");
    tx.rollback_to("sp_drop").expect("rollback_to sp_drop");
    tx.release_savepoint("sp_keep").expect("release_savepoint");
    let _seq = tx.commit().expect("commit tx");

    // 5. Active TxHandle Drop issues best-effort rollback and releases shard lock.
    {
        let mut abandoned = admin.begin_tx(10).expect("begin abandoned tx");
        abandoned
            .step("INSERT INTO items VALUES (99, 'ghost')", Vec::new())
            .expect("insert ghost");
        // Drop without commit/rollback!
    }
    // Verify lock is released immediately and row 99 does NOT exist.
    let after_drop = admin
        .exec(
            10,
            "INSERT INTO items VALUES (12, 'after_drop')",
            Vec::new(),
        )
        .expect("exec after abandoned tx drop must succeed");
    assert_eq!(after_drop.rows_affected, 1);
    let ghost = admin
        .query_all(10, "SELECT id FROM items WHERE id = 99", Vec::new(), 10)
        .expect("check ghost absent");
    assert!(ghost.rows.is_empty());

    // 6. Split via admin while admin2 holds a stale route cache for shard 10.
    let split_key = encode_pos_int_key(5);
    let split = admin
        .split_shard(10, split_key.clone())
        .expect("split shard 10");
    assert_ne!(split.left_shard_id, 10);
    assert_ne!(split.right_shard_id, 10);

    // admin2 still thinks shard 10 is active -> calling query(10) gets ShardSplitting
    // and refreshes admin2's route table automatically to reflect parent=split + children.
    let split_err = admin2
        .query(10, "SELECT id FROM items", Vec::new(), 10, &[])
        .expect_err("stale parent shard 10 must return ShardSplitting");
    assert!(
        matches!(split_err, DbClientError::ShardSplitting { .. }),
        "expected ShardSplitting, got {split_err:?}"
    );
    assert_eq!(
        admin2
            .route_table()
            .route_for_shard(10)
            .map(|r| r.state.as_str()),
        Some("split")
    );
    let left_route = admin2
        .route_table()
        .route_for_key(grp_id, &encode_pos_int_key(2))
        .expect("left route after refresh");
    let right_route = admin2
        .route_table()
        .route_for_key(grp_id, &encode_pos_int_key(10))
        .expect("right route after refresh");
    assert_eq!(left_route.shard_id, split.left_shard_id);
    assert_eq!(right_route.shard_id, split.right_shard_id);

    let left_rows = admin2
        .query_all(split.left_shard_id, "SELECT id FROM items", Vec::new(), 10)
        .expect("query left child");
    let right_rows = admin2
        .query_all(split.right_shard_id, "SELECT id FROM items", Vec::new(), 10)
        .expect("query right child");
    assert_eq!(left_rows.rows.len() + right_rows.rows.len(), 7);

    // 7. Drain across all 3 lanes.
    let drain = admin.drain(addr, Duration::from_secs(5)).expect("drain");
    assert!(drain.ok);
    assert!(drain.drained_shards >= 2);

    srv.shutdown();
}

#[test]
fn fiber_client_on_shared_ring_auth_crud_and_role_rejection() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv = DbnodeServer::start_with_backend(server_cfg(), backend, None)
        .expect("start 3-lane server");
    let addr = srv.bind_addr();
    setup_group_and_shards(&srv, "fiber_grp", &[(20, 0), (21, 2)]);

    let ring = Arc::new(Ring::new(128, 256).expect("create shared laneio Ring"));

    // Wrong token rejected inside fiber reactor.
    let mut bad_reactor = FiberDbReactor::new(client_cfg(addr, WRONG_TOKEN), Arc::clone(&ring))
        .expect("bad fiber reactor");
    bad_reactor.spawn(|c| c.refresh_routes(), now_ms());
    let bad_res = run_fiber(&mut bad_reactor);
    assert!(matches!(bad_res, Err(DbClientError::Unauthenticated(_))));

    // Read-only fiber rejected on DDL.
    let mut ro_reactor = FiberDbReactor::new(client_cfg(addr, READER_TOKEN), Arc::clone(&ring))
        .expect("ro fiber reactor");
    ro_reactor.spawn(
        |c| {
            c.refresh_routes()?;
            c.ddl("fiber_grp", "CREATE TABLE t (id INTEGER PRIMARY KEY)")
        },
        now_ms(),
    );
    let ro_res = run_fiber(&mut ro_reactor);
    assert!(matches!(ro_res, Err(DbClientError::PermissionDenied(_))));

    // Admin fiber performs Hello once, DDL, Exec, Query, Drain.
    let mut reactor = FiberDbReactor::new(client_cfg(addr, ADMIN_TOKEN), Arc::clone(&ring))
        .expect("admin fiber reactor");
    reactor.spawn(
        move |c| {
            c.refresh_routes()?;
            c.ddl(
                "fiber_grp",
                "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)",
            )?;
            let ins = c.exec(
                20,
                "INSERT INTO kv VALUES (?, ?)",
                vec![SqlValue::Int(42), SqlValue::Text("fiber-ok".to_string())],
            )?;
            assert_eq!(ins.rows_affected, 1);
            let q = c.query(20, "SELECT k, v FROM kv", Vec::new(), 10, &[])?;
            assert_eq!(q.rows.len(), 1);
            assert_eq!(q.rows[0].get_i64(0), Some(42));
            assert_eq!(q.rows[0].get_str(1), Some("fiber-ok"));
            let drain = c.drain(addr, Duration::from_secs(5))?;
            assert!(drain.ok);
            Ok::<(), DbClientError>(())
        },
        now_ms(),
    );
    run_fiber(&mut reactor).expect("admin fiber succeeded");

    srv.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_client_auth_crud_role_rejection_and_clean_drop() {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv = DbnodeServer::start_with_backend(server_cfg(), backend, None)
        .expect("start 3-lane server");
    let addr = srv.bind_addr();
    setup_group_and_shards(&srv, "tok_grp", &[(30, 1)]);

    // Wrong token rejected.
    let bad = TokioDbClient::connect(client_cfg(addr, WRONG_TOKEN)).expect("tokio bad");
    let bad_err = bad.refresh_routes().await.expect_err("wrong token");
    assert!(matches!(bad_err, DbClientError::Unauthenticated(_)));
    drop(bad);

    // Read-only role rejected on write.
    let ro = TokioDbClient::connect(client_cfg(addr, READER_TOKEN)).expect("tokio ro");
    ro.refresh_routes().await.expect("ro refresh");
    let ro_err = ro
        .exec(30, "INSERT INTO t VALUES (1)", Vec::new())
        .await
        .expect_err("ro exec");
    assert!(matches!(ro_err, DbClientError::PermissionDenied(_)));
    drop(ro);

    // Admin client round-trip (including clone sharing actor thread).
    let admin = TokioDbClient::connect(client_cfg(addr, ADMIN_TOKEN)).expect("tokio admin");
    let admin_clone = admin.clone();
    admin.refresh_routes().await.expect("admin refresh");
    admin
        .ddl("tok_grp", "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
        .await
        .expect("tokio ddl");
    let e = admin_clone
        .exec(
            30,
            "INSERT INTO items VALUES (?, ?)",
            vec![SqlValue::Int(7), SqlValue::Text("async-val".to_string())],
        )
        .await
        .expect("tokio exec");
    assert_eq!(e.rows_affected, 1);

    let res = admin
        .query_all(30, "SELECT id, name FROM items", Vec::new(), 10)
        .await
        .expect("tokio query_all");
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0].get_i64(0), Some(7));
    assert_eq!(res.rows[0].get_str(1), Some("async-val"));

    let drain = admin.drain(addr, Duration::from_secs(5)).await.expect("tokio drain");
    assert!(drain.ok);

    drop(admin_clone);
    drop(admin);
    srv.shutdown();
}
