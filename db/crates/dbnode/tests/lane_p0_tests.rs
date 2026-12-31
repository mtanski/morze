//! Lane engine, session auth, SQL classification, dedupe, split, reload,
//! outbox isolation, pagination, and multi-lane DDL tests on `InMemoryFsBackend`.

use std::sync::Arc;

use morze_auth::{ConnectionAuthMiddleware, PolicyAclAuthorizer, Principal, StaticTokenAuth};
use morze_lsm::LsmManifest;
use morzedb_dbnode::lane::{BgJob, LaneAuth, LaneState, PendingReloadManifest, BG_RING_CAP};
use morzedb_dbnode::{
    DbFsBackend, DbnodeConfig, InMemoryFsBackend, LeaseStatus, LfsShardStorage, ShardZero,
};
use morzedb_proto::{
    BatchStmt, ErrorCode, OutboxEntry, RpcRequest, RpcResponse, SavepointOp, SqlValue,
};
use morzedb_sql::Catalog;
use morzedb_turso_lsm::memcmp::{encode_key, KeyCol};
use reactor::{wake_channel, LaneCell, WakeDoorbell, WakeReceiver};

const NOW: u64 = 1_700_000_000_000;
const PEER: u64 = 101;
const PEER2: u64 = 102;
const TENANT: &str = "tenant-a";
const SHARD_1: u64 = 1;
const SHARD_2: u64 = 2;

struct Harness {
    lane: LaneState,
    _bg_rx: WakeReceiver<BgJob>,
    shard0: Arc<LaneCell<ShardZero>>,
    storage: Arc<LaneCell<LfsShardStorage>>,
    backend: Arc<InMemoryFsBackend>,
}

fn make_harness_with_cfg(cfg: DbnodeConfig, auth: LaneAuth) -> Harness {
    let backend = Arc::new(InMemoryFsBackend::new());
    let storage = Arc::new(LaneCell::new(LfsShardStorage::new(
        cfg.tenant_id.clone(),
        backend.clone(),
        cfg.lsm.clone(),
        cfg.max_wal_seg_bytes,
        cfg.max_wal_seg_extents,
    )));
    let shard0 = Arc::new(LaneCell::new(ShardZero::new(cfg.tenant_id.clone())));
    let lease = Arc::new(LeaseStatus::new(1, NOW + 60_000, true));
    let db = Arc::new(WakeDoorbell::new().expect("doorbell"));
    let (bg_tx, bg_rx) = wake_channel(BG_RING_CAP, 0, db);
    let lane = LaneState::new(
        0,
        cfg.lanes,
        cfg,
        auth,
        storage.clone(),
        shard0.clone(),
        backend.clone(),
        lease,
        bg_tx,
        NOW,
    );
    Harness {
        lane,
        _bg_rx: bg_rx,
        shard0,
        storage,
        backend,
    }
}

fn make_harness(cfg_fn: impl FnOnce(&mut DbnodeConfig)) -> Harness {
    let mut cfg = DbnodeConfig::for_test();
    cfg.tenant_id = TENANT.to_string();
    cfg.node_id = 1;
    cfg.lanes = 1;
    cfg.auth_token = Some("secret-admin-token".to_string());
    cfg_fn(&mut cfg);
    let auth = LaneAuth::from_config(&cfg).expect("from_config");
    let mut h = make_harness_with_cfg(cfg, auth);
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Hello {
            auth_token: b"secret-admin-token".to_vec(),
            tenant_id: TENANT.to_string(),
        },
        0,
        NOW,
    );
    assert!(matches!(resp, RpcResponse::Hello { authenticated: true, .. }));
    h
}

fn valid_split_key(v: i64) -> Vec<u8> {
    encode_key(&[KeyCol::Int(v)], &[])
}

fn setup_shard_and_table(h: &mut Harness, shard_id: u64, strategy: &str, ddl: &str) {
    setup_shard_and_table_in_group(h, "grp", shard_id, strategy, ddl);
}

fn setup_shard_and_table_in_group(
    h: &mut Harness,
    group_name: &str,
    shard_id: u64,
    strategy: &str,
    ddl: &str,
) {
    let grp = h
        .shard0
        .with_mut(|s| s.register_table_group(group_name, strategy, ddl, NOW))
        .expect("register group");
    h.shard0
        .with_mut(|s| {
            s.create_shard(
                shard_id,
                grp.group_id,
                Vec::new(),
                Vec::new(),
                h.lane.node_id,
                h.lane.cfg.bind_addr.to_string(),
                0,
                1,
            )
        })
        .expect("create shard");
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: group_name.to_string(),
            ddl_sql: ddl.to_string(),
            client_instance_id: 99,
            request_id: 0,
        },
        0,
        NOW,
    );
    assert!(
        matches!(resp, RpcResponse::Ddl { .. }),
        "setup DDL failed: {resp:?}"
    );
}

fn exec_sql(h: &mut Harness, shard_id: u64, cid: u64, rid: u64, sql: &str) -> RpcResponse {
    h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Exec {
            shard_id,
            route_epoch: 0,
            client_instance_id: cid,
            request_id: rid,
            sql: sql.to_string(),
            params: Vec::new(),
        },
        0,
        NOW,
    )
}

fn query_sql(h: &mut Harness, shard_id: u64, sql: &str, limit: u32, cursor: Vec<u8>) -> RpcResponse {
    h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id,
            route_epoch: 0,
            sql: sql.to_string(),
            params: Vec::new(),
            limit,
            cursor,
        },
        0,
        NOW,
    )
}

fn err_code(resp: &RpcResponse) -> Option<ErrorCode> {
    match resp {
        RpcResponse::Error(e) => Some(e.code),
        _ => None,
    }
}

#[test]
fn dedupe_isolates_distinct_client_instances_across_all_mutating_rpcs() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)",
    );

    // Exec: same request_id=1 from client 1 and client 2 both execute.
    let r1 = exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO kv VALUES (1, 'c1')");
    let r2 = exec_sql(&mut h, SHARD_1, 2, 1, "INSERT INTO kv VALUES (2, 'c2')");
    assert!(matches!(r1, RpcResponse::Exec { rows_affected: 1, .. }));
    assert!(matches!(r2, RpcResponse::Exec { rows_affected: 1, .. }));
    // Replaying client 1's request_id=1 hits dedupe instead of PK conflict.
    let r1_dup = exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO kv VALUES (1, 'c1')");
    assert!(matches!(r1_dup, RpcResponse::Exec { rows_affected: 1, .. }));

    // ExecBatch: same request_id=1 from two distinct clients both execute.
    let b1 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::ExecBatch {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 10,
            request_id: 1,
            statements: vec![BatchStmt {
                sql: "INSERT INTO kv VALUES (10, 'b1')".to_string(),
                params: Vec::new(),
            }],
        },
        0,
        NOW,
    );
    let b2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::ExecBatch {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 20,
            request_id: 1,
            statements: vec![BatchStmt {
                sql: "INSERT INTO kv VALUES (20, 'b2')".to_string(),
                params: Vec::new(),
            }],
        },
        0,
        NOW,
    );
    let (seq1, seq2) = match (b1, b2) {
        (RpcResponse::ExecBatch { tx_seq: s1, .. }, RpcResponse::ExecBatch { tx_seq: s2, .. }) => {
            (s1, s2)
        }
        other => panic!("unexpected ExecBatch responses: {other:?}"),
    };
    assert_ne!(seq1, seq2);

    // TxCommit: same request_id=1 from two distinct clients both commit.
    let t1 = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id: t1,
                sql: "INSERT INTO kv VALUES (30, 't1')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        ),
        RpcResponse::TxStep { .. }
    ));
    let c1 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxCommit {
            shard_id: SHARD_1,
            tx_id: t1,
            client_instance_id: 30,
            request_id: 1,
        },
        0,
        NOW,
    );

    let t2 = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id: t2,
                sql: "INSERT INTO kv VALUES (40, 't2')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        ),
        RpcResponse::TxStep { .. }
    ));
    let c2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxCommit {
            shard_id: SHARD_1,
            tx_id: t2,
            client_instance_id: 40,
            request_id: 1,
        },
        0,
        NOW,
    );
    match (c1, c2) {
        (
            RpcResponse::TxCommit { committed_seq: s1 },
            RpcResponse::TxCommit { committed_seq: s2 },
        ) => assert_ne!(s1, s2),
        other => panic!("unexpected TxCommit responses: {other:?}"),
    }

    // Ddl: same request_id=1 from two distinct clients both execute.
    let d1 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE extra1 (id INTEGER PRIMARY KEY)".to_string(),
            client_instance_id: 50,
            request_id: 1,
        },
        0,
        NOW,
    );
    let d2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE extra2 (id INTEGER PRIMARY KEY)".to_string(),
            client_instance_id: 60,
            request_id: 1,
        },
        0,
        NOW,
    );
    assert!(matches!(d1, RpcResponse::Ddl { .. }));
    assert!(matches!(d2, RpcResponse::Ddl { .. }));

    // Split: same request_id=1 from two distinct clients on two shards both execute.
    setup_shard_and_table_in_group(
        &mut h,
        "grp2",
        SHARD_2,
        "range",
        "CREATE TABLE kv2 (id INTEGER PRIMARY KEY, v TEXT)",
    );
    let _ = exec_sql(&mut h, SHARD_2, 0, 0, "INSERT INTO kv2 VALUES (1, 'a')");
    let sp1 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_1,
            split_key: valid_split_key(16),
            client_instance_id: 70,
            request_id: 1,
        },
        0,
        NOW,
    );
    let sp2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_2,
            split_key: valid_split_key(16),
            client_instance_id: 80,
            request_id: 1,
        },
        0,
        NOW,
    );
    match (sp1, sp2) {
        (
            RpcResponse::Split { left_shard_id: l1, .. },
            RpcResponse::Split { left_shard_id: l2, .. },
        ) => assert_ne!(l1, l2),
        other => panic!("unexpected Split responses: {other:?}"),
    }
}

#[test]
fn tx_commit_dedupe_survives_shard_eviction_and_reopen() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE items (id INT PRIMARY KEY, val TEXT)",
    );
    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id,
                sql: "INSERT INTO items VALUES (1, 'durable')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        ),
        RpcResponse::TxStep { .. }
    ));
    let committed_seq = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxCommit {
            shard_id: SHARD_1,
            tx_id,
            client_instance_id: 777,
            request_id: 42,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxCommit { committed_seq } => committed_seq,
        other => panic!("TxCommit failed: {other:?}"),
    };

    // Simulate shard eviction from memory.
    assert!(h.lane.shards.remove(SHARD_1).is_some());
    assert!(!h.lane.shards.contains(SHARD_1));

    // Retrying TxCommit MUST reopen the shard, rehydrate WAL dedupe, and return cached response.
    let retry = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxCommit {
            shard_id: SHARD_1,
            tx_id,
            client_instance_id: 777,
            request_id: 42,
        },
        0,
        NOW,
    );
    assert_eq!(retry, RpcResponse::TxCommit { committed_seq });
}

#[test]
fn query_rejects_mutations_ctes_returning_tx_control_multistmt_and_locked_shard() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO t VALUES (1, 'ok')"),
        RpcResponse::Exec { .. }
    ));

    let forbidden = [
        "INSERT INTO t VALUES (2, 'bad')",
        "UPDATE t SET v = 'bad' WHERE id = 1",
        "DELETE FROM t WHERE id = 1",
        "CREATE TABLE bad (x INT)",
        "DROP TABLE t",
        "WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x",
        "INSERT INTO t VALUES (3, 'r') RETURNING *",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SELECT 1; DROP TABLE t",
        "ATTACH DATABASE ':memory:' AS aux",
        "EXPLAIN INSERT INTO t VALUES (4, 'x')",
    ];
    for sql in forbidden {
        let resp = query_sql(&mut h, SHARD_1, sql, 10, Vec::new());
        assert_eq!(
            err_code(&resp),
            Some(ErrorCode::InvalidArgument),
            "Query should reject `{sql}`, got {resp:?}"
        );
    }

    // String literal containing keyword 'INSERT' is still allowed.
    let ok = query_sql(&mut h, SHARD_1, "SELECT 'INSERT' FROM t", 10, Vec::new());
    assert!(matches!(ok, RpcResponse::Query { .. }), "got {ok:?}");

    // Active shard lock rejects Query to prevent dirty reads.
    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    let locked = query_sql(&mut h, SHARD_1, "SELECT * FROM t", 10, Vec::new());
    assert_eq!(err_code(&locked), Some(ErrorCode::Overloaded));
    let _ = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxRollback {
            shard_id: SHARD_1,
            tx_id,
        },
        0,
        NOW,
    );
}

#[test]
fn outbox_apply_refuses_while_shard_locked_by_active_tx() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE acct (id INT PRIMARY KEY, bal INT)",
    );
    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id,
                sql: "INSERT INTO acct VALUES (1, 999)".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        ),
        RpcResponse::TxStep { .. }
    ));

    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 2,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"k1".to_vec(),
                delta: 10,
            }],
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&resp), Some(ErrorCode::Overloaded));

    // Roll back the interactive tx; staged row must NOT have been committed.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxRollback {
                shard_id: SHARD_1,
                tx_id,
            },
            0,
            NOW,
        ),
        RpcResponse::TxRollback
    ));
    let q = query_sql(&mut h, SHARD_1, "SELECT * FROM acct", 10, Vec::new());
    match q {
        RpcResponse::Query { rows, .. } => assert!(rows.is_empty(), "staged row leaked: {rows:?}"),
        other => panic!("unexpected query response: {other:?}"),
    }

    // Now unlocked, OutboxApply succeeds and deduplicates on replay.
    let ok = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 2,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"k1".to_vec(),
                delta: 10,
            }],
        },
        0,
        NOW,
    );
    assert_eq!(
        ok,
        RpcResponse::OutboxApply {
            applied_count: 1,
            last_seq: 1
        }
    );
    let dup = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 2,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"k1".to_vec(),
                delta: 10,
            }],
        },
        0,
        NOW,
    );
    assert_eq!(
        dup,
        RpcResponse::OutboxApply {
            applied_count: 0,
            last_seq: 1
        }
    );
}

fn make_reload(num_levels: usize, gen: u64) -> PendingReloadManifest {
    let mut lm = LsmManifest::new(num_levels);
    lm.manifest_gen = gen;
    PendingReloadManifest {
        manifest_gen: gen,
        flushed_wal_seg: 1,
        flushed_tx_seq: 0,
        lsm_manifest: lm,
        catalog_bytes: Vec::new(),
        dropped_cfs_snapshot: std::collections::BTreeSet::new(),
        uncommitted_ssts_snapshot: std::collections::BTreeSet::new(),
    }
}

#[test]
fn pending_reload_blocks_flush_and_applies_on_commit_rollback_and_reap() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE r (id INT PRIMARY KEY)",
    );

    // Case 1: TxCommit applies pending reload.
    let tx1 = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    let applied_now = h
        .lane
        .set_pending_reload(SHARD_1, make_reload(h.lane.cfg.lsm.num_levels, 10), NOW)
        .expect("set_pending_reload");
    assert!(!applied_now, "must defer while lock is held");
    assert!(
        h.lane.flush_shard_sync(SHARD_1, NOW).is_err(),
        "flush must refuse while pending_reload is Some"
    );
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxCommit {
                shard_id: SHARD_1,
                tx_id: tx1,
                client_instance_id: 1,
                request_id: 1,
            },
            0,
            NOW,
        ),
        RpcResponse::TxCommit { .. }
    ));
    let s = h.lane.shards.get(SHARD_1).expect("shard open");
    assert!(s.pending_reload.is_none());
    assert_eq!(s.manifest_ptr.map(|p| p.manifest_gen), Some(10));

    // Case 2: TxRollback applies pending reload.
    let tx2 = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    assert!(!h
        .lane
        .set_pending_reload(SHARD_1, make_reload(h.lane.cfg.lsm.num_levels, 11), NOW)
        .expect("set_pending_reload"));
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxRollback {
                shard_id: SHARD_1,
                tx_id: tx2,
            },
            0,
            NOW,
        ),
        RpcResponse::TxRollback
    ));
    let s = h.lane.shards.get(SHARD_1).expect("shard open");
    assert!(s.pending_reload.is_none());
    assert_eq!(s.manifest_ptr.map(|p| p.manifest_gen), Some(11));

    // Case 3: expired-tx reaper applies pending reload.
    let _tx3 = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 500,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    assert!(!h
        .lane
        .set_pending_reload(SHARD_1, make_reload(h.lane.cfg.lsm.num_levels, 12), NOW)
        .expect("set_pending_reload"));
    let reaped = h.lane.reap_expired_txs(NOW + 1_000);
    assert_eq!(reaped, 1);
    let s = h.lane.shards.get(SHARD_1).expect("shard open");
    assert!(s.pending_reload.is_none());
    assert_eq!(s.manifest_ptr.map(|p| p.manifest_gen), Some(12));
}

#[test]
fn failed_ddl_exec_restores_catalog_dropped_cfs_ssts_ddl_log_and_overlay() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE a (id INT PRIMARY KEY, v TEXT)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO a VALUES (1, 'keep')"),
        RpcResponse::Exec { .. }
    ));

    let (orig_ddl_len, orig_next_seq, orig_dropped, orig_ssts, orig_has_a) = {
        let s = h.lane.shards.get_mut(SHARD_1).expect("open");
        s.uncommitted_ssts.push(0xDEAD_BEEF);
        (
            s.ddl_log.len(),
            s.next_ddl_seq,
            s.uncommitted_dropped_cfs.clone(),
            s.uncommitted_ssts.clone(),
            s.catalog.find_table("a").is_some(),
        )
    };
    assert!(orig_has_a);

    let failed = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "DROP TABLE a; DROP TABLE missing".to_string(),
            client_instance_id: 2,
            request_id: 2,
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&failed), Some(ErrorCode::SqlError));

    let s = h.lane.shards.get(SHARD_1).expect("open");
    assert!(s.catalog.find_table("a").is_some(), "catalog must be restored");
    assert_eq!(s.ddl_log.len(), orig_ddl_len);
    assert_eq!(s.next_ddl_seq, orig_next_seq);
    assert_eq!(s.uncommitted_dropped_cfs, orig_dropped);
    assert_eq!(s.uncommitted_ssts, orig_ssts);
    assert!(s.db.engine.drain_overlay_is_empty().expect("overlay empty"));
}

#[test]
fn split_evicts_parent_and_max_open_shards_opens_both_children() {
    let mut h = make_harness(|cfg| {
        cfg.max_open_shards = Some(2);
    });
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE s (id INTEGER PRIMARY KEY, v TEXT)",
    );
    assert!(matches!(
        exec_sql(
            &mut h,
            SHARD_1,
            1,
            1,
            "INSERT INTO s VALUES (1, 'left'); INSERT INTO s VALUES (100, 'right')"
        ),
        RpcResponse::Exec { .. }
    ));

    let (left, right) = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_1,
            split_key: valid_split_key(50),
            client_instance_id: 1,
            request_id: 2,
        },
        0,
        NOW,
    ) {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            ..
        } => (left_shard_id, right_shard_id),
        other => panic!("Split failed: {other:?}"),
    };
    assert!(!h.lane.shards.contains(SHARD_1), "parent must be evicted immediately");

    assert!(h.lane.ensure_shard_open(left, NOW).is_ok());
    assert!(h.lane.ensure_shard_open(right, NOW).is_ok());
    assert_eq!(h.lane.shards.len(), 2);

    for (child_id, want) in [
        (left, vec![(1i64, "left".to_string())]),
        (right, vec![(100i64, "right".to_string())]),
    ] {
        let q = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Query {
                shard_id: child_id,
                route_epoch: 0,
                sql: "SELECT id, v FROM s ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
            0,
            NOW,
        );
        let got: Vec<(i64, String)> = match q {
            RpcResponse::Query { rows, .. } => rows
                .into_iter()
                .map(|r| match (&r.values[0], &r.values[1]) {
                    (SqlValue::Int(id), SqlValue::Text(v)) => (*id, v.clone()),
                    other => panic!("unexpected row {other:?}"),
                })
                .collect(),
            other => panic!("expected Query on child {child_id}, got {other:?}"),
        };
        assert_eq!(got, want, "split child {child_id} returned wrong rows");
    }

    // CLOCK eviction must skip any shard whose state is "split".
    if let Some(s) = h.lane.shards.get_mut(left) {
        s.state = "split".to_string();
        s.clock_ref = false;
    }
    if let Some(s) = h.lane.shards.get_mut(right) {
        s.dirty = false;
        s.clock_ref = false;
    }
    assert_eq!(h.lane.shards.pick_victim(NOW), Some(right));
}

#[test]
fn session_auth_fails_closed_enforces_roles_expiry_and_tenant() {
    // LaneAuth::from_config fails when unset.
    let unset_cfg = DbnodeConfig::for_test();
    assert!(LaneAuth::from_config(&unset_cfg).is_err());

    let mut authn = StaticTokenAuth::new();
    authn.add_token(
        b"ro-tok".to_vec(),
        Principal {
            tenant_id: TENANT.to_string(),
            subject_id: "reader".to_string(),
            roles: vec!["reader".to_string()],
            expires_at_ms: Some(NOW + 100),
        },
    );
    authn.add_token(
        b"other-tenant-tok".to_vec(),
        Principal {
            tenant_id: "tenant-b".to_string(),
            subject_id: "other".to_string(),
            roles: vec!["admin".to_string()],
            expires_at_ms: None,
        },
    );
    let mw = ConnectionAuthMiddleware::new(Arc::new(authn), Arc::new(PolicyAclAuthorizer::new()));
    let mut cfg = DbnodeConfig::for_test();
    cfg.tenant_id = TENANT.to_string();
    let mut h = make_harness_with_cfg(cfg, LaneAuth::from_middleware(mw, TENANT));

    // Health allowed without auth.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(PEER, RpcRequest::Health, 0, NOW),
        RpcResponse::Health { .. }
    ));

    // Unauthenticated peer rejected on non-Health RPCs.
    let unauth = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::SyncRoutes {
            since_route_epoch: 0,
            after_shard_id: 0,
            limit: 10,
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&unauth), Some(ErrorCode::Unauthenticated));

    // Wrong tenant rejected on Hello.
    let wrong_tenant = h.lane.dispatch_rpc_immediate(
        PEER2,
        RpcRequest::Hello {
            auth_token: b"other-tenant-tok".to_vec(),
            tenant_id: TENANT.to_string(),
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&wrong_tenant), Some(ErrorCode::PermissionDenied));

    // Read-only Hello succeeds.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Hello {
                auth_token: b"ro-tok".to_vec(),
                tenant_id: TENANT.to_string(),
            },
            0,
            NOW,
        ),
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));
    // Read allowed.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::SyncRoutes {
                since_route_epoch: 0,
                after_shard_id: 0,
                limit: 10,
            },
            0,
            NOW,
        ),
        RpcResponse::SyncRoutes { .. }
    ));
    // Write/Ddl/Admin denied.
    let wr = exec_sql(&mut h, SHARD_1, 1, 1, "SELECT 1");
    assert_eq!(err_code(&wr), Some(ErrorCode::PermissionDenied));
    let ddl = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "g".to_string(),
            ddl_sql: "CREATE TABLE x (id INT)".to_string(),
            client_instance_id: 1,
            request_id: 1,
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&ddl), Some(ErrorCode::PermissionDenied));
    let admin = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Drain { timeout_ms: 100 },
        0,
        NOW,
    );
    assert_eq!(err_code(&admin), Some(ErrorCode::PermissionDenied));

    // Expired session rejected.
    let expired = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::SyncRoutes {
            since_route_epoch: 0,
            after_shard_id: 0,
            limit: 10,
        },
        0,
        NOW + 200,
    );
    assert_eq!(err_code(&expired), Some(ErrorCode::Unauthenticated));
}

#[test]
fn tx_control_sql_rejected_across_all_sql_handlers() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE tc (id INT PRIMARY KEY)",
    );
    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };

    for sql in ["BEGIN", "COMMIT", "ROLLBACK"] {
        let step = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id,
                sql: sql.to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        );
        assert_eq!(err_code(&step), Some(ErrorCode::InvalidArgument));
    }
    let _ = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxRollback {
            shard_id: SHARD_1,
            tx_id,
        },
        0,
        NOW,
    );

    for sql in ["BEGIN", "COMMIT", "ROLLBACK"] {
        assert_eq!(
            err_code(&exec_sql(&mut h, SHARD_1, 1, 0, sql)),
            Some(ErrorCode::InvalidArgument)
        );
        assert_eq!(
            err_code(&query_sql(&mut h, SHARD_1, sql, 10, Vec::new())),
            Some(ErrorCode::InvalidArgument)
        );
        let batch = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::ExecBatch {
                shard_id: SHARD_1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 0,
                statements: vec![BatchStmt {
                    sql: sql.to_string(),
                    params: Vec::new(),
                }],
            },
            0,
            NOW,
        );
        assert_eq!(err_code(&batch), Some(ErrorCode::InvalidArgument));
    }
}

#[test]
fn unknown_shard_rejected_without_auto_creating_record() {
    let mut h = make_harness(|_| {});
    let unknown = 9999;
    assert_eq!(
        err_code(&query_sql(&mut h, unknown, "SELECT 1", 10, Vec::new())),
        Some(ErrorCode::InvalidArgument)
    );
    assert_eq!(
        err_code(&exec_sql(&mut h, unknown, 1, 1, "INSERT INTO x VALUES (1)")),
        Some(ErrorCode::InvalidArgument)
    );
    assert!(h.shard0.with(|s| s.get_shard(unknown)).is_none());
    assert!(!h.lane.shards.contains(unknown));
}

#[test]
fn cfg_lsm_knobs_propagate_to_opened_shard_engines() {
    let mut h = make_harness(|cfg| {
        cfg.lsm.num_levels = 7;
        cfg.lsm.l0_compaction_trigger = 9;
        cfg.lsm.l0_backpressure_threshold = 18;
    });
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE k (id INT PRIMARY KEY)",
    );
    let s = h.lane.shards.get(SHARD_1).expect("open");
    let (levels, trigger) = s
        .db
        .engine
        .with_lsm(|l| (l.config().num_levels, l.config().l0_compaction_trigger))
        .expect("with_lsm");
    assert_eq!(levels, 7);
    assert_eq!(trigger, 9);
}

#[test]
fn bounded_query_pagination_and_incremental_memtable_bytes() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE p (id INT PRIMARY KEY, payload TEXT)",
    );
    for i in 1..=7 {
        let sql = format!("INSERT INTO p VALUES ({i}, 'val-{i}-payload')");
        assert!(matches!(
            exec_sql(&mut h, SHARD_1, 1, i as u64, &sql),
            RpcResponse::Exec { .. }
        ));
    }
    assert!(h.lane.shards.total_memtable_bytes() > 0);
    let measured = h
        .lane
        .shards
        .get(SHARD_1)
        .expect("open")
        .measure_memtable_bytes();
    assert_eq!(h.lane.shards.total_memtable_bytes(), measured);

    // Page 1: 3 rows + cursor.
    let (rows1, cursor1, more1) =
        match query_sql(&mut h, SHARD_1, "SELECT id FROM p ORDER BY id", 3, Vec::new()) {
            RpcResponse::Query {
                rows,
                next_cursor,
                has_more,
                ..
            } => (rows, next_cursor, has_more),
            other => panic!("unexpected Query: {other:?}"),
        };
    assert_eq!(rows1.len(), 3);
    assert!(more1);
    assert!(!cursor1.is_empty());

    // Page 2: next 3 rows.
    let (rows2, cursor2, more2) =
        match query_sql(&mut h, SHARD_1, "SELECT id FROM p ORDER BY id", 3, cursor1) {
            RpcResponse::Query {
                rows,
                next_cursor,
                has_more,
                ..
            } => (rows, next_cursor, has_more),
            other => panic!("unexpected Query: {other:?}"),
        };
    assert_eq!(rows2.len(), 3);
    assert!(more2);

    // Page 3: final 1 row.
    let (rows3, cursor3, more3) =
        match query_sql(&mut h, SHARD_1, "SELECT id FROM p ORDER BY id", 3, cursor2) {
            RpcResponse::Query {
                rows,
                next_cursor,
                has_more,
                ..
            } => (rows, next_cursor, has_more),
            other => panic!("unexpected Query: {other:?}"),
        };
    assert_eq!(rows3.len(), 1);
    assert!(!more3);
    assert!(cursor3.is_empty());
    assert_eq!(rows3[0].values[0], SqlValue::Int(7));

    // Malformed cursor rejected.
    assert_eq!(
        err_code(&query_sql(
            &mut h,
            SHARD_1,
            "SELECT id FROM p",
            3,
            b"bad".to_vec()
        )),
        Some(ErrorCode::InvalidArgument)
    );
}

#[test]
fn sync_routes_returns_lossless_pagination_across_same_epoch_split_shards() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE sr (id INTEGER PRIMARY KEY)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO sr VALUES (1)"),
        RpcResponse::Exec { .. }
    ));
    let split_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_1,
            split_key: valid_split_key(16),
            client_instance_id: 1,
            request_id: 2,
        },
        0,
        NOW,
    );
    assert!(
        matches!(split_resp, RpcResponse::Split { .. }),
        "Split failed: {split_resp:?}"
    );

    let mut seen_ids = Vec::new();
    let mut since_ep = 0u64;
    let mut after_sid = 0u64;
    loop {
        match h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::SyncRoutes {
                since_route_epoch: since_ep,
                after_shard_id: after_sid,
                limit: 1,
            },
            0,
            NOW,
        ) {
            RpcResponse::SyncRoutes {
                routes,
                next_route_epoch,
                next_after_shard_id,
                has_more,
                ..
            } => {
                for r in routes {
                    seen_ids.push(r.shard_id);
                }
                if !has_more {
                    break;
                }
                since_ep = next_route_epoch;
                after_sid = next_after_shard_id;
            }
            other => panic!("unexpected SyncRoutes: {other:?}"),
        }
    }
    assert_eq!(seen_ids.len(), 3, "expected parent + 2 children: {seen_ids:?}");
    seen_ids.sort_unstable();
    seen_ids.dedup();
    assert_eq!(seen_ids.len(), 3);
}

#[test]
fn multilane_ddl_prepare_and_abort_rolls_back_cleanly() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE m1 (id INT PRIMARY KEY)",
    );
    let _ = h.lane.prepare_ddl(
        10,
        99,
        "grp",
        "CREATE TABLE m2 (id INT PRIMARY KEY)",
        NOW,
    )
    .expect("prepare_ddl");
    assert!(h
        .lane
        .shards
        .get(SHARD_1)
        .expect("open")
        .catalog
        .find_table("m2")
        .is_some());

    h.lane.abort_ddl(10, 99, NOW);
    let s = h.lane.shards.get(SHARD_1).expect("open");
    assert!(s.catalog.find_table("m2").is_none(), "abort_ddl must restore catalog");
    assert!(s.db.engine.drain_overlay_is_empty().expect("overlay empty"));
    let _ = (Catalog::new, h.storage.with(|s| s.tenant_id().to_string()), h.backend.as_ref());
}

#[test]
fn expired_lock_reaped_before_query_outbox_and_tx_begin_no_steal() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE exp_t (id INT PRIMARY KEY, v TEXT)",
    );
    let tx1 = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 100,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id: tx1,
                sql: "INSERT INTO exp_t VALUES (1, 'uncommitted')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        ),
        RpcResponse::TxStep { .. }
    ));

    // Direct ShardLock::try_acquire refuses to steal an un-reaped expired lock.
    let s = h.lane.shards.get_mut(SHARD_1).expect("open");
    assert!(s.lock.is_expired(NOW + 200));
    assert_eq!(s.lock.try_acquire(999, NOW + 5_000, NOW + 200), Err(tx1));

    // Query at NOW + 200 reaps expired tx1 first, rolls back staged row, and sees empty table.
    let q = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 0,
            sql: "SELECT * FROM exp_t".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW + 200,
    );
    match q {
        RpcResponse::Query { rows, .. } => {
            assert!(rows.is_empty(), "expired tx row leaked: {rows:?}");
        }
        other => panic!("expected empty Query after reap, got {other:?}"),
    }

    // Start another expiring tx and verify OutboxApply reaps it cleanly without committing it.
    let tx2 = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 100,
        },
        0,
        NOW + 200,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin tx2 failed: {other:?}"),
    };
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id: tx2,
                sql: "INSERT INTO exp_t VALUES (2, 'uncommitted2')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW + 200,
        ),
        RpcResponse::TxStep { .. }
    ));
    let ob = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 9,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"ob1".to_vec(),
                delta: 1,
            }],
        },
        0,
        NOW + 400,
    );
    assert_eq!(
        ob,
        RpcResponse::OutboxApply {
            applied_count: 1,
            last_seq: 1
        }
    );
    let q2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 0,
            sql: "SELECT * FROM exp_t".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW + 400,
    );
    match q2 {
        RpcResponse::Query { rows, .. } => {
            assert!(rows.is_empty(), "expired tx2 row committed by outbox: {rows:?}");
        }
        other => panic!("unexpected Query: {other:?}"),
    }
}

#[test]
fn skip_scan_returns_distinct_prefixes_across_pages() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE ss (id INT PRIMARY KEY)",
    );
    let cf_id = 7u32;
    {
        let s = h.lane.shards.get_mut(SHARD_1).expect("open");
        s.db.engine
            .with_lsm_mut(|lsm| {
                for (k, v) in [
                    (b"aa_1".to_vec(), b"1".to_vec()),
                    (b"aa_2".to_vec(), b"2".to_vec()),
                    (b"bb_1".to_vec(), b"3".to_vec()),
                    (b"cc_1".to_vec(), b"4".to_vec()),
                    (b"cc_2".to_vec(), b"5".to_vec()),
                    (b"dd_1".to_vec(), b"6".to_vec()),
                ] {
                    lsm.put_cf(cf_id, k, v, 1);
                }
            })
            .expect("put_cf");
    }

    let r1 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::SkipScanPrefixes {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id,
            prefix_len: 2,
            start_key: Vec::new(),
            limit: 3,
        },
        0,
        NOW,
    );
    match r1 {
        RpcResponse::SkipScanPrefixes { prefixes, has_more } => {
            assert_eq!(prefixes, vec![b"aa".to_vec(), b"bb".to_vec(), b"cc".to_vec()]);
            assert!(has_more);
        }
        other => panic!("unexpected SkipScanPrefixes: {other:?}"),
    }

    let r2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::SkipScanPrefixes {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id,
            prefix_len: 2,
            start_key: b"cd".to_vec(),
            limit: 10,
        },
        0,
        NOW,
    );
    match r2 {
        RpcResponse::SkipScanPrefixes { prefixes, has_more } => {
            assert_eq!(prefixes, vec![b"dd".to_vec()]);
            assert!(!has_more);
        }
        other => panic!("unexpected SkipScanPrefixes page 2: {other:?}"),
    }
}

#[test]
fn outbox_apply_watermark_dedupes_beyond_ring_cap_and_persists_across_reopen() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE ob_t (id INT PRIMARY KEY)",
    );
    let total = (morzedb_dbnode::lane::MAX_OUTBOX_APPLIED as u64) + 50;
    let batch1: Vec<OutboxEntry> = (1..=total)
        .map(|seq| OutboxEntry {
            outbox_seq: seq,
            op_kind: "inc".to_string(),
            target_hash: format!("k{seq}").into_bytes(),
            delta: 1,
        })
        .collect();
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 5,
            entries: batch1,
        },
        0,
        NOW,
    );
    assert_eq!(
        resp,
        RpcResponse::OutboxApply {
            applied_count: total,
            last_seq: total
        }
    );

    // Replaying seq=1 (evicted from bounded set) MUST still be skipped via watermark.
    let dup = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 5,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"k1".to_vec(),
                delta: 1,
            }],
        },
        0,
        NOW,
    );
    assert_eq!(
        dup,
        RpcResponse::OutboxApply {
            applied_count: 0,
            last_seq: total
        }
    );

    // Evict and reopen shard; durable watermark MUST survive.
    assert!(h.lane.shards.remove(SHARD_1).is_some());
    let dup_after_reopen = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 5,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"k1".to_vec(),
                delta: 1,
            }],
        },
        0,
        NOW,
    );
    assert_eq!(
        dup_after_reopen,
        RpcResponse::OutboxApply {
            applied_count: 0,
            last_seq: total
        }
    );
}

#[test]
fn prepare_ddl_locks_shard_blocks_interleaved_ops_and_commit_ddl_cleans_up_on_expiry() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE dl1 (id INT PRIMARY KEY)",
    );
    let _ = h
        .lane
        .prepare_ddl(55, 1, "grp", "CREATE TABLE dl2 (id INT PRIMARY KEY)", NOW)
        .expect("prepare_ddl");

    // Interleaved Exec, OutboxApply, Query, and Split are all blocked while prepared DDL holds lock.
    assert_eq!(
        err_code(&exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO dl1 VALUES (1)")),
        Some(ErrorCode::Overloaded)
    );
    assert_eq!(
        err_code(&query_sql(&mut h, SHARD_1, "SELECT * FROM dl1", 10, Vec::new())),
        Some(ErrorCode::Overloaded)
    );
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::OutboxApply {
                target_shard_id: SHARD_1,
                source_shard_id: 2,
                entries: vec![OutboxEntry {
                    outbox_seq: 1,
                    op_kind: "inc".to_string(),
                    target_hash: b"x".to_vec(),
                    delta: 1,
                }],
            },
            0,
            NOW,
        )),
        Some(ErrorCode::Overloaded)
    );
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Split {
                shard_id: SHARD_1,
                split_key: valid_split_key(10),
                client_instance_id: 9,
                request_id: 9,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::Overloaded)
    );

    // Committing after DDL TTL expires rolls back, unlocks, and returns TxExpired.
    let expired_at = NOW + morzedb_dbnode::lane::DEFAULT_DDL_LOCK_TTL_MS + 1;
    let err = h
        .lane
        .commit_ddl(55, 1, expired_at)
        .expect_err("expired commit_ddl must fail");
    assert_eq!(err.code, ErrorCode::TxExpired);
    let s = h.lane.shards.get(SHARD_1).expect("open");
    assert!(s.lock.owner().is_none(), "DDL lock must be released on failure");
    assert!(s.catalog.find_table("dl2").is_none(), "catalog must be restored");
}

#[test]
fn tx_step_rejects_ddl_statements() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE td (id INT PRIMARY KEY)",
    );
    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxStep {
            shard_id: SHARD_1,
            tx_id,
            sql: "CREATE TABLE illegal (id INT)".to_string(),
            params: Vec::new(),
            savepoint_op: SavepointOp::None,
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&resp), Some(ErrorCode::InvalidArgument));
}

#[test]
fn lane_auth_order_bounded_under_churn_and_refresh_updates_fifo() {
    let mut authn = StaticTokenAuth::new();
    authn.add_token(
        b"tok".to_vec(),
        Principal {
            tenant_id: TENANT.to_string(),
            subject_id: "u".to_string(),
            roles: vec!["reader".to_string()],
            expires_at_ms: Some(NOW + 1_000),
        },
    );
    let mw = ConnectionAuthMiddleware::new(Arc::new(authn), Arc::new(PolicyAclAuthorizer::new()));
    let mut auth = LaneAuth::from_middleware(mw, TENANT);

    for i in 0..10_000u64 {
        auth.authenticate_peer(i, b"tok", TENANT, NOW).expect("auth");
        auth.remove_peer(i);
    }
    assert!(
        auth.order_len() <= morzedb_dbnode::lane::MAX_PEER_SESSIONS * 2 + 1,
        "order queue grew unbounded: {}",
        auth.order_len()
    );

    auth.authenticate_peer(1, b"tok", TENANT, NOW).expect("auth 1");
    let before = auth.order_len();
    auth.authenticate_peer(1, b"tok", TENANT, NOW).expect("refresh 1");
    assert!(auth.order_len() >= before);
    let exp = auth
        .authorize_peer_with_expiry(1, morze_auth::Action::Read, NOW)
        .expect("authorize_peer_with_expiry");
    assert_eq!(exp, Some(NOW + 1_000));
}

#[test]
fn forged_huge_query_cursor_rejected() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE cur_t (id INT PRIMARY KEY)",
    );
    let forged = morzedb_dbnode::lane::sql_helpers::encode_query_cursor(u64::MAX);
    assert_eq!(
        err_code(&query_sql(&mut h, SHARD_1, "SELECT * FROM cur_t", 10, forged)),
        Some(ErrorCode::InvalidArgument)
    );
}

#[test]
fn dedupe_ring_rejects_mismatched_rpc_variant() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE dm (id INT PRIMARY KEY)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 42, 7, "INSERT INTO dm VALUES (1)"),
        RpcResponse::Exec { .. }
    ));
    let mismatch_batch = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::ExecBatch {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 42,
            request_id: 7,
            statements: vec![BatchStmt {
                sql: "INSERT INTO dm VALUES (2)".to_string(),
                params: Vec::new(),
            }],
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&mismatch_batch), Some(ErrorCode::InvalidArgument));

    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    let mismatch_commit = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxCommit {
            shard_id: SHARD_1,
            tx_id,
            client_instance_id: 42,
            request_id: 7,
        },
        0,
        NOW,
    );
    assert_eq!(err_code(&mismatch_commit), Some(ErrorCode::InvalidArgument));
}

#[test]
fn roles_from_capability_mask_rejects_zero_and_unknown_bits() {
    assert!(morzedb_dbnode::lane::roles_from_capability_mask(0).is_err());
    assert!(morzedb_dbnode::lane::roles_from_capability_mask(0x01).is_ok());
    assert!(morzedb_dbnode::lane::roles_from_capability_mask(0x0f).is_ok());
    assert!(morzedb_dbnode::lane::roles_from_capability_mask(0x10).is_err());
    assert!(morzedb_dbnode::lane::roles_from_capability_mask(u32::MAX).is_err());
}

#[test]
fn build_flush_batch_uses_frozen_max_lsn_and_preserves_newer_dropped_cfs() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE fb (id INT PRIMARY KEY, v TEXT)",
    );
    // Write tx_seq=1 and freeze CF 1 explicitly so an older frozen memtable sits at front.
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO fb VALUES (1, 'old')"),
        RpcResponse::Exec { .. }
    ));
    let older_lsn = {
        let s = h.lane.shards.get_mut(SHARD_1).expect("open");
        s.db.engine
            .with_lsm_mut_no_bump(|lsm| {
                lsm.freeze_memtable_cf(1);
                lsm.oldest_frozen_lsn_cf(1)
            })
            .expect("freeze")
            .expect("older frozen lsn")
    };
    // Write a newer row into active memtable (higher tx_seq) and mark CF 99 dropped.
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 2, "INSERT INTO fb VALUES (2, 'new')"),
        RpcResponse::Exec { .. }
    ));
    let next_before_flush = h.lane.shards.get(SHARD_1).expect("open").next_tx_seq;
    assert!(next_before_flush.saturating_sub(1) > older_lsn);
    h.lane
        .shards
        .get_mut(SHARD_1)
        .expect("open")
        .mark_uncommitted_dropped_cf(99);

    let batch = h
        .lane
        .build_flush_batch_in_memory(SHARD_1, NOW)
        .expect("build_flush_batch_in_memory")
        .expect("batch");
    assert_eq!(batch.flushed_tx_seq, older_lsn);
    assert!(h.lane.shards.get(SHARD_1).expect("open").flush_in_flight);

    // Record a NEW drop (CF 100) while the flush is in flight.
    h.lane
        .shards
        .get_mut(SHARD_1)
        .expect("open")
        .mark_uncommitted_dropped_cf(100);
    let ptr = morzedb_dbnode::ShardManifestPtr {
        manifest_gen: 1,
        flushed_wal_seg: batch.flushed_wal_seg,
        flushed_tx_seq: batch.flushed_tx_seq,
    };
    let ssts: Vec<_> = batch
        .ssts
        .iter()
        .map(|(cf, m, _)| (*cf, m.clone()))
        .collect();
    h.lane.apply_completed_flush(
        SHARD_1,
        ptr,
        &ssts,
        &[],
        0,
        &batch.cleared_prefixes,
        &batch.dropped_cfs_snapshot,
        &batch.uncommitted_ssts_snapshot,
    );
    let s = h.lane.shards.get(SHARD_1).expect("open");
    assert!(!s.flush_in_flight);
    assert!(
        !s.uncommitted_dropped_cfs.contains(&99),
        "snapshotted drop 99 should be cleared"
    );
    assert!(
        s.uncommitted_dropped_cfs.contains(&100),
        "newer drop 100 must be preserved"
    );
}

#[test]
fn drop_table_clear_prefix_survives_flush_wal_trim_and_reopen() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 2, "INSERT INTO t1 VALUES (1, 'old')"),
        RpcResponse::Exec { .. }
    ));
    // Flush t1's row into an immutable L0 SST.
    let rep1 = h
        .lane
        .flush_shard_sync(SHARD_1, NOW)
        .expect("flush 1")
        .expect("report 1");
    assert!(rep1.pointer.manifest_gen >= 1);

    // Drop t1 (emits ClearPrefix on shared CF 0), flush again, and trim WAL.
    let drop_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "DROP TABLE t1".to_string(),
            client_instance_id: 1,
            request_id: 3,
        },
        0,
        NOW,
    );
    assert!(
        matches!(drop_resp, RpcResponse::Ddl { .. }),
        "DROP TABLE failed: {drop_resp:?}"
    );
    let rep2 = h
        .lane
        .flush_shard_sync(SHARD_1, NOW)
        .expect("flush 2")
        .expect("report 2");
    assert!(rep2.pointer.manifest_gen > rep1.pointer.manifest_gen);
    assert!(
        !h.lane
            .shards
            .get(SHARD_1)
            .expect("open")
            .db
            .engine
            .has_cleared_prefixes()
            .expect("has_cleared_prefixes"),
        "cleared_prefixes must be pruned after flush commits"
    );
    // Delete all WAL segments to prove tombstones live durably in SSTs.
    if let Ok(segs) = h.storage.with(|s| s.wal_list_segments(SHARD_1)) {
        for seg in segs {
            let _ = h.backend.unlink_and_gc(&seg.path);
        }
    }

    // Evict and reopen shard from storage with zero WAL replay.
    h.lane.shards.remove(SHARD_1);
    let create_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE t2 (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
            client_instance_id: 1,
            request_id: 4,
        },
        0,
        NOW,
    );
    assert!(
        matches!(create_resp, RpcResponse::Ddl { .. }),
        "CREATE TABLE t2 failed: {create_resp:?}"
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 5, "INSERT INTO t2 VALUES (9, 'new')"),
        RpcResponse::Exec { .. }
    ));
    match query_sql(&mut h, SHARD_1, "SELECT id, name FROM t2 ORDER BY id", 10, Vec::new()) {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1, "dropped t1 row must not resurrect in t2");
            assert_eq!(rows[0].values[0], SqlValue::Int(9));
        }
        other => panic!("expected Query response, got {other:?}"),
    }
}

#[test]
fn build_flush_batch_defers_clear_prefix_with_multiple_frozen_memtables() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE mf (id INT PRIMARY KEY, v TEXT)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO mf VALUES (1, 'm0')"),
        RpcResponse::Exec { .. }
    ));
    // Freeze M0.
    h.lane
        .shards
        .get_mut(SHARD_1)
        .expect("open")
        .db
        .engine
        .with_lsm_mut_no_bump(|lsm| lsm.freeze_memtable_cf(1))
        .expect("freeze m0");
    // Write M1 (active) and then DROP TABLE mf (emits ClearPrefix on CF 1).
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 2, "INSERT INTO mf VALUES (2, 'm1')"),
        RpcResponse::Exec { .. }
    ));
    let drop_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "DROP TABLE mf".to_string(),
            client_instance_id: 1,
            request_id: 3,
        },
        0,
        NOW,
    );
    assert!(matches!(drop_resp, RpcResponse::Ddl { .. }));

    // Flush batch only builds M0, so CF 1 must NOT be included in batch.cleared_prefixes.
    let batch = h
        .lane
        .build_flush_batch_in_memory(SHARD_1, NOW)
        .expect("build")
        .expect("batch");
    assert!(
        !batch.cleared_prefixes.entries.contains_key(&1),
        "CF 1 clear_prefix must be deferred while a second frozen memtable remains"
    );
    let ptr = morzedb_dbnode::ShardManifestPtr {
        manifest_gen: 1,
        flushed_wal_seg: batch.flushed_wal_seg,
        flushed_tx_seq: batch.flushed_tx_seq,
    };
    let ssts: Vec<_> = batch
        .ssts
        .iter()
        .map(|(cf, m, _)| (*cf, m.clone()))
        .collect();
    h.lane.apply_completed_flush(
        SHARD_1,
        ptr,
        &ssts,
        &[],
        0,
        &batch.cleared_prefixes,
        &batch.dropped_cfs_snapshot,
        &batch.uncommitted_ssts_snapshot,
    );
    assert!(
        h.lane
            .shards
            .get(SHARD_1)
            .expect("open")
            .db
            .engine
            .has_cleared_prefixes()
            .expect("has_cleared_prefixes"),
        "clear_prefix must remain active until M1 is also flushed"
    );
}

#[test]
fn build_flush_batch_sst_seq_exceeds_manifest_sst_seq_even_when_next_sst_id_lags() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE sq (id INT PRIMARY KEY, v TEXT)",
    );
    // Simulate a live SST with sst_id=1 and sst_seq=5 in unused CF 99 while
    // next_sst_id=2 (as happens when flush_memtable_and_commit burns sequence
    // slots on empty CFs). Leave CF 0 untouched so sqlite_schema stays readable.
    let shard = h.lane.shards.get_mut(SHARD_1).expect("open");
    shard
        .db
        .engine
        .with_lsm_mut_no_bump(|lsm| {
            lsm.put_cf(99, b"seed".to_vec(), b"val".to_vec(), 1);
            lsm.freeze_memtable_cf(99);
            let fid = morzedb_dbnode::SstFileId::new(0, SHARD_1, 5).expect("fid");
            let (meta, _bytes) = lsm
                .build_l0_sst_cf(99, fid.chunk_lo(), fid.chunk_hi())
                .expect("sst");
            lsm.commit_flush_cf(99, meta, 1);
        })
        .expect("seed sst");
    let ins = exec_sql(&mut h, SHARD_1, 1, 10, "INSERT INTO sq VALUES (1, 'x')");
    assert!(matches!(ins, RpcResponse::Exec { .. }), "INSERT failed: {ins:?}");
    let batch = h
        .lane
        .build_flush_batch_in_memory(SHARD_1, NOW)
        .expect("build")
        .expect("batch");
    assert!(!batch.ssts.is_empty());
    for (_cf, meta, _bytes) in &batch.ssts {
        let fid = morzedb_dbnode::SstFileId::from_u128(meta.chunk_id_128());
        assert!(
            fid.sst_seq > 5,
            "new sst_seq {} must exceed existing live manifest sst_seq 5",
            fid.sst_seq
        );
    }
}

#[test]
fn apply_completed_flush_installs_tombstone_on_reclear_and_skips_on_cf_drop() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE rt (id INT PRIMARY KEY, v TEXT)",
    );
    let make_tomb_meta = |sst_id: u64, seq: u64| -> morze_lsm::SstMeta {
        let fid = morzedb_dbnode::SstFileId::new(0, SHARD_1, seq).expect("fid");
        morze_lsm::SstMeta {
            sst_id,
            chunk_id: fid.chunk_lo(),
            chunk_id_hi: fid.chunk_hi(),
            level: 0,
            size_bytes: 64,
            min_key: b"a".to_vec(),
            max_key: b"b".to_vec(),
            num_entries: 1,
            footer_off: 0,
            index_off: 0,
            index_len: 0,
            bloom_off: 0,
            bloom_len: 0,
            clamp_low: None,
            clamp_high: None,
            shared: false,
            tombstone_count: 1,
            pool_id: 0,
        }
    };

    // Part 1: benign concurrent re-clear on CF 0 (no DropCf) must still install
    // the tombstone SST and advance next_sst_id while keeping the newer clear_gen.
    let ins_resp = exec_sql(&mut h, SHARD_1, 1, 2, "INSERT INTO rt VALUES (1, 'a')");
    assert!(matches!(ins_resp, RpcResponse::Exec { .. }), "INSERT failed: {ins_resp:?}");
    let drop_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "DROP TABLE rt".to_string(),
            client_instance_id: 1,
            request_id: 3,
        },
        0,
        NOW,
    );
    assert!(matches!(drop_resp, RpcResponse::Ddl { .. }), "DROP failed: {drop_resp:?}");
    let snap_cf0 = h
        .lane
        .shards
        .get(SHARD_1)
        .expect("open")
        .db
        .engine
        .snapshot_cleared_prefixes()
        .expect("snap");
    assert!(!snap_cf0.is_empty());

    // Simulate a second ClearPrefix on CF 0 while flush is in flight.
    {
        use turso_core::RowStorageEngine;
        let s = h.lane.shards.get(SHARD_1).expect("open");
        s.db.engine
            .clear_table(2)
            .or_else(|_| {
                s.db.engine
                    .register_binding(
                        2,
                        morzedb_turso_lsm::TableBinding::default_for_root_page(2, false, true)
                            .expect("binding"),
                    );
                s.db.engine.clear_table(2)
            })
            .expect("clear 2");
        morze_core_commit(&s.db.engine);
    }
    let tomb_cf0 = make_tomb_meta(10, 12);
    let ptr1 = morzedb_dbnode::ShardManifestPtr {
        manifest_gen: 1,
        flushed_wal_seg: 1,
        flushed_tx_seq: 1,
    };
    let empty_u32 = std::collections::BTreeSet::new();
    let empty_u128 = std::collections::BTreeSet::new();
    h.lane.apply_completed_flush(
        SHARD_1,
        ptr1,
        &[],
        &[(0, tomb_cf0)],
        64,
        &snap_cf0,
        &empty_u32,
        &empty_u128,
    );
    {
        let s = h.lane.shards.get(SHARD_1).expect("open");
        let lm = LsmManifest::decode(&s.db.engine.manifest_bytes().expect("mb")).expect("dec");
        assert!(lm.find_sst(10).is_some(), "tombstone SST 10 must be installed on reclear");
        assert!(lm.next_sst_id >= 13, "next_sst_id {} must advance past seq 12", lm.next_sst_id);
        assert!(
            s.db.engine.has_cleared_prefixes().expect("has_cleared"),
            "newer clear_gen on CF 0 must be retained"
        );
    }

    // Part 2: DropCf on non-0 CF (followed by re-insert) while flush is in flight
    // must skip inserting the stale pre-drop tombstone SST while still advancing next_sst_id.
    let cf_id = 7u32;
    let snap_cf7 = {
        let s = h.lane.shards.get(SHARD_1).expect("open");
        s.db.engine.register_binding(
            70,
            morzedb_turso_lsm::TableBinding {
                cf_id,
                key_prefix: Vec::new(),
                table_id: 70,
                is_index: false,
                has_rowid: true,
                key_specs: Vec::new(),
                col_types: Vec::new(),
                key_layout: morzedb_turso_lsm::KeyLayout::Prefixed,
            },
        );
        s.db.engine
            .stage_system_put(cf_id, b"\x00\x46a".to_vec(), b"v".to_vec())
            .expect("put");
        morze_core_commit(&s.db.engine);
        morzedb_turso_lsm::ClearedPrefixesSnapshot {
            entries: std::iter::once((
                cf_id,
                std::iter::once((
                    b"\x00\x46".to_vec(),
                    (1u64, std::collections::BTreeSet::new()),
                ))
                .collect(),
            ))
            .collect(),
            cf_drop_gens: std::iter::once((cf_id, 0u64)).collect(),
        }
    };
    {
        let s = h.lane.shards.get(SHARD_1).expect("open");
        s.db.engine.drop_cf_in_overlay(cf_id).expect("drop cf");
        morze_core_commit(&s.db.engine);
        // Re-insert into CF 7 so pending_cf_drops no longer contains cf_id.
        s.db.engine
            .stage_system_put(cf_id, b"\x00\x46new".to_vec(), b"v2".to_vec())
            .expect("re-put");
        morze_core_commit(&s.db.engine);
    }
    let tomb_cf7 = make_tomb_meta(20, 25);
    let ptr2 = morzedb_dbnode::ShardManifestPtr {
        manifest_gen: 2,
        flushed_wal_seg: 1,
        flushed_tx_seq: 2,
    };
    h.lane.apply_completed_flush(
        SHARD_1,
        ptr2,
        &[],
        &[(cf_id, tomb_cf7)],
        64,
        &snap_cf7,
        &empty_u32,
        &empty_u128,
    );
    {
        let s = h.lane.shards.get(SHARD_1).expect("open");
        let lm = LsmManifest::decode(&s.db.engine.manifest_bytes().expect("mb")).expect("dec");
        assert!(
            lm.find_sst(20).is_none(),
            "stale pre-drop tombstone SST 20 must be skipped after DropCf + recreate"
        );
        assert!(
            lm.next_sst_id >= 26,
            "next_sst_id {} must still advance past skipped tombstone seq 25",
            lm.next_sst_id
        );
    }
}

fn morze_core_commit(engine: &morzedb_turso_lsm::LaneRowEngine) {
    use turso_core::RowStorageEngine;
    engine.commit().expect("commit");
}

#[test]
fn reopen_preserves_table_rows_across_alphabetical_schema_restore_and_rejects_unregistered_root() {
    use turso_core::RowStorageEngine;

    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "hash",
        "CREATE TABLE z_tbl (id INTEGER PRIMARY KEY, val TEXT)",
    );
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE a_tbl (id INTEGER PRIMARY KEY, val TEXT) IN TABLE GROUP grp"
                .to_string(),
            client_instance_id: 1,
            request_id: 10,
        },
        0,
        NOW,
    );
    assert!(matches!(resp, RpcResponse::Ddl { .. }), "create a_tbl: {resp:?}");

    for (id, tbl, val) in [(11, "z_tbl", "from-z"), (12, "a_tbl", "from-a")] {
        let resp = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Exec {
                shard_id: SHARD_1,
                route_epoch: 2,
                request_id: id,
                client_instance_id: 1,
                sql: format!("INSERT INTO {tbl} (id, val) VALUES (1, '{val}')"),
                params: Vec::new(),
            },
            0,
            NOW,
        );
        assert!(matches!(resp, RpcResponse::Exec { .. }), "insert {tbl}: {resp:?}");
    }

    // Flush shard 1 durably and reopen on a fresh lane where restore_sqlite_schema
    // recreates tables alphabetically (`a_tbl` then `z_tbl`), swapping rootpages.
    let _ = h.lane.flush_shard_sync(SHARD_1, NOW).expect("flush shard 1");
    let shard0 = h.shard0.clone();
    let storage = h.storage.clone();
    let backend = h.backend.clone();
    let mut cfg = DbnodeConfig::for_test();
    cfg.tenant_id = TENANT.to_string();
    cfg.node_id = 1;
    cfg.lanes = 1;
    cfg.auth_token = Some("secret-admin-token".to_string());
    let auth = LaneAuth::from_config(&cfg).expect("from_config");
    let lease = Arc::new(LeaseStatus::new(1, NOW + 60_000, true));
    let db = Arc::new(WakeDoorbell::new().expect("doorbell"));
    let (bg_tx, _bg_rx) = wake_channel(BG_RING_CAP, 0, db);
    let mut lane2 = LaneState::new(
        0,
        1,
        cfg,
        auth,
        storage,
        shard0,
        backend,
        lease,
        bg_tx,
        NOW,
    );
    let hello = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Hello {
            auth_token: b"secret-admin-token".to_vec(),
            tenant_id: TENANT.to_string(),
        },
        0,
        NOW,
    );
    assert!(matches!(hello, RpcResponse::Hello { authenticated: true, .. }));

    let qz = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT val FROM z_tbl WHERE id = 1".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    let qa = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT val FROM a_tbl WHERE id = 1".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match qz {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values, vec![SqlValue::Text("from-z".to_string())]);
        }
        other => panic!("expected z_tbl row, got {other:?}"),
    }
    match qa {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values, vec![SqlValue::Text("from-a".to_string())]);
        }
        other => panic!("expected a_tbl row, got {other:?}"),
    }

    // Opening a cursor on an unregistered rootpage must fail closed.
    let s = lane2.shards.get(SHARD_1).expect("shard 1 open");
    assert!(
        s.db.engine.open_cursor(999, false, false, 1, true).is_err(),
        "unregistered root_page must fail closed"
    );
}

fn read_all_wal_batches(h: &Harness, shard_id: u64) -> Vec<morzedb_turso_lsm::WalBatch> {
    let mut out = Vec::new();
    for seg in h.storage.with(|s| s.wal_list_segments(shard_id)).expect("list wal") {
        let raw = h.backend.read_file(&seg.path).expect("read wal");
        let mut off = 0usize;
        while off + 4 <= raw.len() {
            let len =
                u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]]) as usize;
            let start = off + 4;
            let end = start + len;
            out.push(morzedb_turso_lsm::decode_batch(&raw[start..end]).expect("decode wal"));
            off = end;
        }
    }
    out
}

fn reopen_lane(h: &Harness) -> LaneState {
    let mut cfg = DbnodeConfig::for_test();
    cfg.tenant_id = TENANT.to_string();
    cfg.node_id = 1;
    cfg.lanes = 1;
    cfg.auth_token = Some("secret-admin-token".to_string());
    let auth = LaneAuth::from_config(&cfg).expect("from_config");
    let lease = Arc::new(LeaseStatus::new(1, NOW + 60_000, true));
    let db = Arc::new(WakeDoorbell::new().expect("doorbell"));
    let (bg_tx, _bg_rx) = wake_channel(BG_RING_CAP, 0, db);
    let mut lane2 = LaneState::new(
        0,
        1,
        cfg,
        auth,
        h.storage.clone(),
        h.shard0.clone(),
        h.backend.clone(),
        lease,
        bg_tx,
        NOW,
    );
    let hello = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Hello {
            auth_token: b"secret-admin-token".to_vec(),
            tenant_id: TENANT.to_string(),
        },
        0,
        NOW,
    );
    assert!(matches!(hello, RpcResponse::Hello { authenticated: true, .. }));
    lane2
}

#[test]
fn truncate_table_exclusive_cf_emits_drop_cf_and_persists_across_flush_and_reopen() {
    use morzedb_turso_lsm::WalOp;

    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "hash",
        "CREATE TABLE t_base (id INTEGER PRIMARY KEY, val TEXT)",
    );
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE t_excl (id INTEGER PRIMARY KEY, val TEXT) IN TABLE GROUP grp"
                .to_string(),
            client_instance_id: 1,
            request_id: 1,
        },
        0,
        NOW,
    );
    assert!(matches!(resp, RpcResponse::Ddl { .. }), "create t_excl: {resp:?}");

    let excl_cf = h
        .lane
        .shards
        .get(SHARD_1)
        .expect("shard open")
        .catalog
        .find_table("t_excl")
        .expect("t_excl meta")
        .1
        .cf_id;
    assert_ne!(excl_cf, 0, "second non-interleaved table should use exclusive CF > 0");

    for id in 1i64..=5 {
        let resp = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Exec {
                shard_id: SHARD_1,
                route_epoch: 2,
                request_id: 10 + id as u64,
                client_instance_id: 1,
                sql: format!("INSERT INTO t_excl (id, val) VALUES ({id}, 'v{id}')"),
                params: Vec::new(),
            },
            0,
            NOW,
        );
        assert!(matches!(resp, RpcResponse::Exec { .. }), "insert: {resp:?}");
    }
    let _ = h.lane.flush_shard_sync(SHARD_1, NOW).expect("initial flush");
    let before_batches = read_all_wal_batches(&h, SHARD_1).len();

    let trunc = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "TRUNCATE TABLE t_excl".to_string(),
            client_instance_id: 1,
            request_id: 30,
        },
        0,
        NOW,
    );
    assert!(
        matches!(trunc, RpcResponse::Ddl { .. }),
        "expected O(1) TRUNCATE Ddl, got {trunc:?}"
    );
    let after_batches = read_all_wal_batches(&h, SHARD_1);
    let new_ops: Vec<_> = after_batches[before_batches..]
        .iter()
        .flat_map(|b| b.ops.iter())
        .collect();
    assert!(
        new_ops.contains(&&WalOp::DropCf { cf_id: excl_cf }),
        "expected DropCf({excl_cf}) in WAL, got {new_ops:?}"
    );
    assert!(
        !new_ops.iter().any(|op| matches!(op, WalOp::Delete { .. })),
        "TRUNCATE must not emit per-row Delete tombstones, got {new_ops:?}"
    );

    // Flush manifest with the dropped CF (even with zero dirty memtable SSTs) and reopen.
    let _ = h.lane.flush_shard_sync(SHARD_1, NOW).expect("post-truncate flush");
    let mut lane2 = reopen_lane(&h);
    let q = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT id, val FROM t_excl ORDER BY id".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match q {
        RpcResponse::Query { rows, .. } => assert!(rows.is_empty(), "expected empty table, got {rows:?}"),
        other => panic!("expected Query, got {other:?}"),
    }

    // Re-insert after TRUNCATE and also verify Ddl RPC supports TRUNCATE TABLE.
    let ins2 = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 2,
            request_id: 40,
            client_instance_id: 1,
            sql: "INSERT INTO t_excl (id, val) VALUES (99, 'after')".to_string(),
            params: Vec::new(),
        },
        0,
        NOW,
    );
    assert!(matches!(ins2, RpcResponse::Exec { .. }), "re-insert: {ins2:?}");
    let ddl_trunc = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "TRUNCATE TABLE t_excl".to_string(),
            client_instance_id: 1,
            request_id: 41,
        },
        0,
        NOW,
    );
    assert!(matches!(ddl_trunc, RpcResponse::Ddl { .. }), "ddl truncate: {ddl_trunc:?}");
    let q2 = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT id FROM t_excl".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match q2 {
        RpcResponse::Query { rows, .. } => assert!(rows.is_empty(), "expected empty after DDL truncate"),
        other => panic!("expected Query, got {other:?}"),
    }
}

#[test]
fn truncate_table_with_secondary_index_clears_index_and_uses_clear_prefix() {
    use morzedb_turso_lsm::WalOp;

    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "hash",
        "CREATE TABLE t_idx (id INTEGER PRIMARY KEY, val TEXT)",
    );
    let idx = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE INDEX idx_t_val ON t_idx (val)".to_string(),
            client_instance_id: 1,
            request_id: 1,
        },
        0,
        NOW,
    );
    assert!(matches!(idx, RpcResponse::Ddl { .. }), "create index: {idx:?}");

    for id in 1i64..=4 {
        let resp = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Exec {
                shard_id: SHARD_1,
                route_epoch: 2,
                request_id: 10 + id as u64,
                client_instance_id: 1,
                sql: format!("INSERT INTO t_idx (id, val) VALUES ({id}, 'k{id}')"),
                params: Vec::new(),
            },
            0,
            NOW,
        );
        assert!(matches!(resp, RpcResponse::Exec { .. }), "insert: {resp:?}");
    }
    let before_batches = read_all_wal_batches(&h, SHARD_1).len();

    let trunc = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "TRUNCATE TABLE t_idx".to_string(),
            client_instance_id: 1,
            request_id: 20,
        },
        0,
        NOW,
    );
    assert!(matches!(trunc, RpcResponse::Ddl { .. }), "trunc: {trunc:?}");

    let after_batches = read_all_wal_batches(&h, SHARD_1);
    let new_ops: Vec<_> = after_batches[before_batches..]
        .iter()
        .flat_map(|b| b.ops.iter())
        .collect();
    let clear_count = new_ops
        .iter()
        .filter(|op| matches!(op, WalOp::ClearPrefix { cf_id: 1, .. }))
        .count();
    assert_eq!(clear_count, 2, "expected ClearPrefix for table and index, got {new_ops:?}");
    assert!(
        !new_ops.iter().any(|op| matches!(op, WalOp::Delete { .. })),
        "TRUNCATE with index must not emit per-row Delete tombstones, got {new_ops:?}"
    );

    let _ = h.lane.flush_shard_sync(SHARD_1, NOW).expect("flush");
    let mut lane2 = reopen_lane(&h);
    let q_idx = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT id FROM t_idx WHERE val = 'k2'".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match q_idx {
        RpcResponse::Query { rows, .. } => assert!(rows.is_empty(), "index must be cleared: {rows:?}"),
        other => panic!("expected Query, got {other:?}"),
    }
}

#[test]
fn truncate_table_in_failing_exec_batch_rolls_back_cleanly() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "hash",
        "CREATE TABLE t_rb (id INTEGER PRIMARY KEY, val TEXT)",
    );
    let ins = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 2,
            request_id: 1,
            client_instance_id: 1,
            sql: "INSERT INTO t_rb (id, val) VALUES (1, 'keep-me')".to_string(),
            params: Vec::new(),
        },
        0,
        NOW,
    );
    assert!(matches!(ins, RpcResponse::Exec { .. }));

    let batch = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::ExecBatch {
            shard_id: SHARD_1,
            route_epoch: 2,
            request_id: 2,
            client_instance_id: 1,
            statements: vec![
                BatchStmt {
                    sql: "DELETE FROM t_rb WHERE id = 1".to_string(),
                    params: Vec::new(),
                },
                BatchStmt {
                    sql: "INSERT INTO nonexistent_table (id) VALUES (1)".to_string(),
                    params: Vec::new(),
                },
            ],
        },
        0,
        NOW,
    );
    assert!(matches!(batch, RpcResponse::Error(_)), "expected batch failure, got {batch:?}");

    let q = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT id, val FROM t_rb".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match q {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].values,
                vec![SqlValue::Int(1), SqlValue::Text("keep-me".to_string())]
            );
        }
        other => panic!("expected original row intact, got {other:?}"),
    }
}

#[test]
fn host_lease_loss_rejects_mutating_rpcs_and_evicts_open_shards() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "hash",
        "CREATE TABLE fenced (id INTEGER PRIMARY KEY, v TEXT)",
    );
    let ins = exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO fenced VALUES (1, 'ok')");
    assert!(matches!(ins, RpcResponse::Exec { .. }), "setup insert: {ins:?}");
    assert!(h.lane.shards.contains(SHARD_1));

    // Advance past lease expiration so `is_valid` latches lease loss permanently.
    let expired_now = NOW + 60_000;
    let mutating_reqs = vec![
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 10,
            sql: "INSERT INTO fenced VALUES (2, 'bad')".to_string(),
            params: Vec::new(),
        },
        RpcRequest::ExecBatch {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 11,
            statements: vec![BatchStmt {
                sql: "INSERT INTO fenced VALUES (3, 'bad')".to_string(),
                params: Vec::new(),
            }],
        },
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        RpcRequest::TxStep {
            shard_id: SHARD_1,
            tx_id: 1,
            sql: "INSERT INTO fenced VALUES (4, 'bad')".to_string(),
            params: Vec::new(),
            savepoint_op: SavepointOp::None,
        },
        RpcRequest::TxCommit {
            shard_id: SHARD_1,
            tx_id: 1,
            client_instance_id: 1,
            request_id: 12,
        },
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE fenced2 (id INTEGER PRIMARY KEY)".to_string(),
            client_instance_id: 1,
            request_id: 13,
        },
        RpcRequest::OutboxApply {
            target_shard_id: SHARD_1,
            source_shard_id: 99,
            entries: Vec::new(),
        },
    ];
    for req in mutating_reqs {
        let resp = h.lane.dispatch_rpc_immediate(PEER, req, 0, expired_now);
        assert_eq!(
            err_code(&resp),
            Some(ErrorCode::LeaseLost),
            "expected LeaseLost after expiry, got {resp:?}"
        );
        assert!(h.lane.host_lease.was_lost());
        assert!(
            h.lane.shards.is_empty(),
            "open shards must be evicted after host lease loss"
        );
    }

    // Even if a caller passes an earlier timestamp after loss latched, lease remains lost.
    let retry = exec_sql(&mut h, SHARD_1, 1, 20, "INSERT INTO fenced VALUES (5, 'bad')");
    assert_eq!(err_code(&retry), Some(ErrorCode::LeaseLost));
}

#[test]
fn dml_admission_gate_rejects_ddl_in_exec_exec_batch_and_tx_step() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "hash",
        "CREATE TABLE adm (id INTEGER PRIMARY KEY, val TEXT)",
    );

    let rejected = [
        "CREATE TABLE GROUP g2 STRATEGY HASH",
        "CREATE TABLE illegal (id INTEGER PRIMARY KEY)",
        "CREATE INDEX idx_illegal ON adm (val)",
        "DROP TABLE adm",
        "TRUNCATE TABLE adm",
        "BEGIN",
        "ATTACH DATABASE ':memory:' AS aux",
    ];
    for (idx, sql) in rejected.iter().enumerate() {
        let rid = 100 + idx as u64;
        let exec_resp = exec_sql(&mut h, SHARD_1, 1, rid, sql);
        assert_eq!(
            err_code(&exec_resp),
            Some(ErrorCode::InvalidArgument),
            "Exec must reject `{sql}`, got {exec_resp:?}"
        );
        let batch_resp = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::ExecBatch {
                shard_id: SHARD_1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 200 + idx as u64,
                statements: vec![BatchStmt {
                    sql: (*sql).to_string(),
                    params: Vec::new(),
                }],
            },
            0,
            NOW,
        );
        assert_eq!(
            err_code(&batch_resp),
            Some(ErrorCode::InvalidArgument),
            "ExecBatch must reject `{sql}`, got {batch_resp:?}"
        );
    }

    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("TxBegin failed: {other:?}"),
    };
    for sql in rejected {
        let step_resp = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id,
                sql: sql.to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        );
        assert_eq!(
            err_code(&step_resp),
            Some(ErrorCode::InvalidArgument),
            "TxStep must reject `{sql}`, got {step_resp:?}"
        );
    }
    let _ = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxRollback {
            shard_id: SHARD_1,
            tx_id,
        },
        0,
        NOW,
    );

    // Valid single and multi-statement DML still succeed via Exec.
    let ok = exec_sql(
        &mut h,
        SHARD_1,
        1,
        300,
        "INSERT INTO adm VALUES (1, 'a'); INSERT INTO adm VALUES (2, 'b')",
    );
    assert!(matches!(ok, RpcResponse::Exec { rows_affected: 2, .. }), "got {ok:?}");
}

#[test]
fn effective_lane_wraps_owner_lane_modulo_lane_count() {
    let rec = morzedb_dbnode::ShardRecord {
        shard_id: 1,
        group_id: 1,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:1".to_string(),
        owner_lane: 5,
        host_lease_epoch: 1,
        manifest_gen: 0,
        route_epoch: 1,
        size_bytes: 0,
        state: "active".to_string(),
    };
    assert_eq!(rec.effective_lane(4), 1);
    assert_eq!(rec.effective_lane(2), 1);
    assert_eq!(rec.effective_lane(8), 5);
    assert_eq!(rec.effective_lane(0), 0);
}

#[test]
fn interleaved_tables_explicit_and_auto_indexes_disjoint_in_single_cf() {
    use std::collections::BTreeSet;

    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE parents (tenant_id INT, code TEXT UNIQUE, tag TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP grp",
    );
    let r_child = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE children (tenant_id INT, seq INT, code TEXT UNIQUE, tag TEXT, PRIMARY KEY ((tenant_id), seq)) IN TABLE GROUP grp INTERLEAVE IN PARENT parents".to_string(),
            client_instance_id: 1,
            request_id: 10,
        },
        0,
        NOW,
    );
    assert!(matches!(r_child, RpcResponse::Ddl { .. }), "child ddl: {r_child:?}");

    let r_idx1 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE INDEX idx_parents_tag ON parents (tag)".to_string(),
            client_instance_id: 1,
            request_id: 11,
        },
        0,
        NOW,
    );
    assert!(matches!(r_idx1, RpcResponse::Ddl { .. }), "idx1 ddl: {r_idx1:?}");

    let r_idx2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE INDEX idx_children_tag ON children (tag)".to_string(),
            client_instance_id: 1,
            request_id: 12,
        },
        0,
        NOW,
    );
    assert!(matches!(r_idx2, RpcResponse::Ddl { .. }), "idx2 ddl: {r_idx2:?}");

    // Verify all tables, explicit indexes, and auto-indexes share one CF with pairwise distinct IDs.
    {
        let shard = h.lane.shards.get(SHARD_1).expect("shard open");
        let p = shard.catalog.find_table("parents").expect("parents").1;
        let c = shard.catalog.find_table("children").expect("children").1;
        assert_eq!(p.cf_id, c.cf_id, "interleaved tables must share a CF");
        assert!(!p.auto_indexes.is_empty(), "parents UNIQUE auto-index must be persisted");
        assert!(!c.auto_indexes.is_empty(), "children UNIQUE auto-index must be persisted");
        let mut all_ids = BTreeSet::new();
        let mut count = 0usize;
        for id in [p.table_id, c.table_id]
            .into_iter()
            .chain(p.local_indexes.iter().map(|i| i.index_id))
            .chain(c.local_indexes.iter().map(|i| i.index_id))
            .chain(p.auto_indexes.values().copied())
            .chain(c.auto_indexes.values().copied())
        {
            assert!(
                (morzedb_sql::MIN_INLINED_TABLE_ID..=morzedb_sql::MAX_TABLE_ID).contains(&id),
                "object id 0x{id:04x} outside safe CF namespace"
            );
            assert!(all_ids.insert(id), "duplicate object id 0x{id:04x} in CF");
            count += 1;
        }
        assert_eq!(count, 8, "2 tables + 2 explicit indexes + 4 auto-indexes (PK + UNIQUE each)");
    }

    // Insert identical `code` and `tag` values into both tables to detect any index key collision.
    let e1 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 2,
            client_instance_id: 1,
            request_id: 20,
            sql: "INSERT INTO parents (tenant_id, code, tag) VALUES (1, 'shared-code', 'shared-tag')".to_string(),
            params: Vec::new(),
        },
        0,
        NOW,
    );
    assert!(matches!(e1, RpcResponse::Exec { rows_affected: 1, .. }), "{e1:?}");
    let e2 = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 2,
            client_instance_id: 1,
            request_id: 21,
            sql: "INSERT INTO children (tenant_id, seq, code, tag) VALUES (1, 99, 'shared-code', 'shared-tag')".to_string(),
            params: Vec::new(),
        },
        0,
        NOW,
    );
    assert!(matches!(e2, RpcResponse::Exec { rows_affected: 1, .. }), "{e2:?}");

    let _ = h.lane.flush_shard_sync(SHARD_1, NOW).expect("flush shard 1");
    let mut lane2 = reopen_lane(&h);

    let qp_auto = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT tenant_id FROM parents WHERE code = 'shared-code'".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match qp_auto {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values, vec![SqlValue::Int(1)]);
        }
        other => panic!("expected parent auto-index row, got {other:?}"),
    }

    let qc_auto = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT seq FROM children WHERE code = 'shared-code'".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match qc_auto {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values, vec![SqlValue::Int(99)]);
        }
        other => panic!("expected child auto-index row, got {other:?}"),
    }

    let qp_idx = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT tenant_id FROM parents INDEXED BY idx_parents_tag WHERE tag = 'shared-tag'".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match qp_idx {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values, vec![SqlValue::Int(1)]);
        }
        other => panic!("expected parent explicit index row, got {other:?}"),
    }

    let qc_idx = lane2.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 2,
            sql: "SELECT seq FROM children INDEXED BY idx_children_tag WHERE tag = 'shared-tag'".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match qc_idx {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values, vec![SqlValue::Int(99)]);
        }
        other => panic!("expected child explicit index row, got {other:?}"),
    }
}

#[test]
fn prepare_ddl_idempotency_and_remote_shard_fail_closed() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE t1 (id INTEGER PRIMARY KEY)",
    );

    let sql = "CREATE TABLE t2 (id INTEGER PRIMARY KEY) IN TABLE GROUP grp";
    let v1 = h
        .lane
        .prepare_ddl(7, 50, "grp", sql, NOW)
        .expect("first prepare_ddl");
    // Repeat with identical SQL returns cached version without overwriting or leaking locks.
    let v2 = h
        .lane
        .prepare_ddl(7, 50, "grp", sql, NOW)
        .expect("idempotent prepare_ddl");
    assert_eq!(v1, v2);
    // Repeat with mismatched SQL returns InvalidArgument without disturbing the prepared tx.
    let err = h
        .lane
        .prepare_ddl(
            7,
            50,
            "grp",
            "CREATE TABLE t3 (id INTEGER PRIMARY KEY) IN TABLE GROUP grp",
            NOW,
        )
        .expect_err("mismatched SQL must fail");
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(h.lane.prepared_ddls.contains_key(&(7, 50)));

    let committed = h.lane.commit_ddl(7, 50, NOW).expect("commit prepared ddl");
    assert_eq!(committed, v1);
    h.lane.record_ddl_dedupe(7, 50, committed);
    // After commit + dedupe record, prepare_ddl returns cached schema_version.
    assert_eq!(h.lane.prepare_ddl(7, 50, "grp", sql, NOW).unwrap(), committed);

    // Adding an active shard owned by a remote node must fail closed.
    let gid = h.shard0.with(|s| s.get_shard(SHARD_1)).unwrap().group_id;
    h.shard0
        .with_mut(|s| {
            s.create_shard(
                99,
                gid,
                Vec::new(),
                Vec::new(),
                2,
                "127.0.0.1:9999".to_string(),
                0,
                1,
            )
        })
        .expect("create remote shard");
    let remote_err = h
        .lane
        .prepare_ddl(
            7,
            51,
            "grp",
            "CREATE TABLE t4 (id INTEGER PRIMARY KEY) IN TABLE GROUP grp",
            NOW,
        )
        .expect_err("remote shard must fail closed");
    assert_eq!(remote_err.code, ErrorCode::NotOwner);
}

#[test]
fn prepare_ddl_retry_convergence_skips_applied_ddl() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE t1 (id INTEGER PRIMARY KEY)",
    );

    // First DDL commits on the shard and records its DDL log entry.
    let create_sql = "CREATE TABLE t2 (id INTEGER PRIMARY KEY) IN TABLE GROUP grp";
    let v1 = h
        .lane
        .prepare_ddl(10, 1, "grp", create_sql, NOW)
        .expect("first prepare");
    h.lane.commit_ddl(10, 1, NOW).expect("first commit");

    // Simulate a retry with a fresh request_id (e.g., after a half-applied multi-lane DDL):
    // prepare_ddl must treat the already-applied CREATE TABLE as an idempotent no-op.
    let v2 = h
        .lane
        .prepare_ddl(10, 2, "grp", create_sql, NOW)
        .expect("retry prepare must succeed idempotently");
    assert_eq!(v2, v1);
    h.lane.commit_ddl(10, 2, NOW).expect("retry commit");

    // Same for a raw SQL index DDL statement recorded in ddl_log.
    let idx_sql = "CREATE INDEX idx_t2_id ON t2 (id)";
    let _ = h
        .lane
        .prepare_ddl(10, 3, "grp", idx_sql, NOW)
        .expect("index prepare");
    h.lane.commit_ddl(10, 3, NOW).expect("index commit");
    let _ = h
        .lane
        .prepare_ddl(10, 4, "grp", idx_sql, NOW)
        .expect("index retry prepare must succeed idempotently");
    h.lane.commit_ddl(10, 4, NOW).expect("index retry commit");
}

#[test]
fn split_rejects_secondary_index_and_interleaved_tables() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE idx_parent (id INTEGER PRIMARY KEY, val TEXT)",
    );
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Ddl {
                group_name: "grp".to_string(),
                ddl_sql: "CREATE INDEX idx_parent_val ON idx_parent (val)".to_string(),
                client_instance_id: 1,
                request_id: 1,
            },
            0,
            NOW,
        ),
        RpcResponse::Ddl { .. }
    ));
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_1,
            split_key: valid_split_key(10),
            client_instance_id: 1,
            request_id: 2,
        },
        0,
        NOW,
    );
    match resp {
        RpcResponse::Error(e) => {
            assert_eq!(e.code, ErrorCode::InvalidArgument);
            assert!(
                e.message.contains("secondary or auto indexes"),
                "unexpected error message: {}",
                e.message
            );
        }
        other => panic!("expected InvalidArgument for secondary index split, got {other:?}"),
    }

    let mut h2 = make_harness(|_| {});
    setup_shard_and_table(
        &mut h2,
        SHARD_2,
        "range",
        "CREATE TABLE il_parent (id INTEGER, PRIMARY KEY ((id))) IN TABLE GROUP grp",
    );
    assert!(matches!(
        h2.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Ddl {
                group_name: "grp".to_string(),
                ddl_sql: "CREATE TABLE il_child (id INTEGER, cid INTEGER, PRIMARY KEY ((id), cid)) \
                          IN TABLE GROUP grp INTERLEAVE IN PARENT il_parent"
                    .to_string(),
                client_instance_id: 2,
                request_id: 1,
            },
            0,
            NOW,
        ),
        RpcResponse::Ddl { .. }
    ));
    let resp2 = h2.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_2,
            split_key: valid_split_key(10),
            client_instance_id: 2,
            request_id: 2,
        },
        0,
        NOW,
    );
    match resp2 {
        RpcResponse::Error(e) => {
            assert_eq!(e.code, ErrorCode::InvalidArgument);
            assert!(
                e.message.contains("secondary or auto indexes"),
                "unexpected error message: {}",
                e.message
            );
        }
        other => panic!(
            "expected InvalidArgument for interleaved rowid table with implicit auto index, got {other:?}"
        ),
    }

    let mut h3 = make_harness(|_| {});
    setup_shard_and_table(
        &mut h3,
        SHARD_1,
        "range",
        "CREATE TABLE auto_idx (id INT PRIMARY KEY, val TEXT)",
    );
    let resp3 = h3.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_1,
            split_key: valid_split_key(10),
            client_instance_id: 3,
            request_id: 1,
        },
        0,
        NOW,
    );
    match resp3 {
        RpcResponse::Error(e) => {
            assert_eq!(e.code, ErrorCode::InvalidArgument);
            assert!(
                e.message.contains("secondary or auto indexes"),
                "unexpected error message: {}",
                e.message
            );
        }
        other => panic!("expected InvalidArgument for auto-index split, got {other:?}"),
    }
}

#[test]
fn split_interleaved_without_rowid_routes_parent_and_children_per_shard() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE il_parent (id INTEGER, name TEXT, PRIMARY KEY ((id))) WITHOUT ROWID",
    );
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Ddl {
                group_name: "grp".to_string(),
                ddl_sql: "CREATE TABLE il_child (id INTEGER, cid INTEGER, note TEXT, \
                          PRIMARY KEY ((id), cid)) WITHOUT ROWID INTERLEAVE IN PARENT il_parent"
                    .to_string(),
                client_instance_id: 1,
                request_id: 1,
            },
            0,
            NOW,
        ),
        RpcResponse::Ddl { .. }
    ));

    let stmts = [
        "INSERT INTO il_parent (id, name) VALUES (1, 'p1')",
        "INSERT INTO il_child (id, cid, note) VALUES (1, 10, 'c1_10')",
        "INSERT INTO il_child (id, cid, note) VALUES (1, 20, 'c1_20')",
        "INSERT INTO il_parent (id, name) VALUES (2, 'p2')",
        "INSERT INTO il_child (id, cid, note) VALUES (2, 5, 'c2_5')",
        "INSERT INTO il_child (id, cid, note) VALUES (2, 9, 'c2_9')",
    ];
    for (i, sql) in stmts.iter().enumerate() {
        let r = exec_sql(&mut h, SHARD_1, 1, 10 + i as u64, sql);
        assert!(matches!(r, RpcResponse::Exec { .. }), "failed '{sql}': {r:?}");
    }

    let split_key = valid_split_key(2);
    let (left_id, right_id) = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_1,
            split_key,
            client_instance_id: 1,
            request_id: 100,
        },
        0,
        NOW,
    ) {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            ..
        } => (left_shard_id, right_shard_id),
        other => panic!("expected interleaved Split to succeed, got {other:?}"),
    };

    let query_i64_pairs = |h: &mut Harness, shard_id: u64, sql: &str| -> Vec<Vec<i64>> {
        match h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Query {
                shard_id,
                route_epoch: 0,
                sql: sql.to_string(),
                params: Vec::new(),
                cursor: Vec::new(),
                limit: 100,
            },
            0,
            NOW,
        ) {
            RpcResponse::Query { rows, .. } => rows
                .into_iter()
                .map(|r| {
                    r.values
                        .into_iter()
                        .map(|v| match v {
                            morzedb_proto::SqlValue::Int(i) => i,
                            other => panic!("expected Int, got {other:?}"),
                        })
                        .collect()
                })
                .collect(),
            other => panic!("expected Query rows for shard {shard_id}, got {other:?}"),
        }
    };

    assert_eq!(
        query_i64_pairs(&mut h, left_id, "SELECT id FROM il_parent ORDER BY id"),
        vec![vec![1]]
    );
    assert_eq!(
        query_i64_pairs(
            &mut h,
            left_id,
            "SELECT id, cid FROM il_child ORDER BY id, cid"
        ),
        vec![vec![1, 10], vec![1, 20]]
    );
    assert_eq!(
        query_i64_pairs(&mut h, right_id, "SELECT id FROM il_parent ORDER BY id"),
        vec![vec![2]]
    );
    assert_eq!(
        query_i64_pairs(
            &mut h,
            right_id,
            "SELECT id, cid FROM il_child ORDER BY id, cid"
        ),
        vec![vec![2, 5], vec![2, 9]]
    );

    // Reopen a fresh lane and verify both child shards serve the exact same rows.
    let mut lane2 = reopen_lane(&h);
    let query_on_lane = |lane: &mut LaneState, shard_id: u64, sql: &str| -> Vec<Vec<i64>> {
        match lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Query {
                shard_id,
                route_epoch: 0,
                sql: sql.to_string(),
                params: Vec::new(),
                cursor: Vec::new(),
                limit: 100,
            },
            0,
            NOW,
        ) {
            RpcResponse::Query { rows, .. } => rows
                .into_iter()
                .map(|r| {
                    r.values
                        .into_iter()
                        .map(|v| match v {
                            morzedb_proto::SqlValue::Int(i) => i,
                            other => panic!("expected Int, got {other:?}"),
                        })
                        .collect()
                })
                .collect(),
            other => panic!("expected Query rows for shard {shard_id}, got {other:?}"),
        }
    };
    assert_eq!(
        query_on_lane(&mut lane2, left_id, "SELECT id FROM il_parent ORDER BY id"),
        vec![vec![1]]
    );
    assert_eq!(
        query_on_lane(
            &mut lane2,
            left_id,
            "SELECT id, cid FROM il_child ORDER BY id, cid"
        ),
        vec![vec![1, 10], vec![1, 20]]
    );
    assert_eq!(
        query_on_lane(&mut lane2, right_id, "SELECT id FROM il_parent ORDER BY id"),
        vec![vec![2]]
    );
    assert_eq!(
        query_on_lane(
            &mut lane2,
            right_id,
            "SELECT id, cid FROM il_child ORDER BY id, cid"
        ),
        vec![vec![2, 5], vec![2, 9]]
    );
}

#[test]
fn split_rejects_hash_sharded_table_with_tables() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "hash",
        "CREATE TABLE h_items (id INTEGER, val TEXT, PRIMARY KEY ((id))) WITHOUT ROWID",
    );
    let r = exec_sql(
        &mut h,
        SHARD_1,
        1,
        1,
        "INSERT INTO h_items (id, val) VALUES (1, 'a')",
    );
    assert!(matches!(r, RpcResponse::Exec { .. }), "insert failed: {r:?}");

    let split_key = vec![0x80, 0, 0, 0, 0, 0, 0, 0];
    let resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Split {
            shard_id: SHARD_1,
            split_key,
            client_instance_id: 1,
            request_id: 2,
        },
        0,
        NOW,
    );
    assert_eq!(
        err_code(&resp),
        Some(ErrorCode::InvalidArgument),
        "expected hash Split with tables to fail closed, got {resp:?}"
    );
}

#[test]
fn interleave_rejects_attaching_child_to_non_empty_non_inlined_parent() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE p_nonempty (id INTEGER, PRIMARY KEY ((id))) WITHOUT ROWID",
    );
    let r = exec_sql(
        &mut h,
        SHARD_1,
        1,
        1,
        "INSERT INTO p_nonempty (id) VALUES (1)",
    );
    assert!(matches!(r, RpcResponse::Exec { .. }), "insert failed: {r:?}");

    let ddl_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Ddl {
            group_name: "grp".to_string(),
            ddl_sql: "CREATE TABLE c_bad (id INTEGER, cid INTEGER, PRIMARY KEY ((id), cid)) \
                      WITHOUT ROWID INTERLEAVE IN PARENT p_nonempty"
                .to_string(),
            client_instance_id: 1,
            request_id: 2,
        },
        0,
        NOW,
    );
    match ddl_resp {
        RpcResponse::Error(e) => {
            assert!(
                e.message.contains("non-empty parent"),
                "unexpected error message: {}",
                e.message
            );
        }
        other => panic!("expected error attaching child to non-empty parent, got {other:?}"),
    }
}

#[test]
fn read_rpcs_fenced_on_host_lease_loss_while_exempt_rpcs_allowed() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE t (id INT PRIMARY KEY, val TEXT)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO t (id, val) VALUES (1, 'a')"),
        RpcResponse::Exec { .. }
    ));

    // Expire / lose the host lease.
    h.lane.host_lease.mark_lost();

    for req in [
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 0,
            sql: "SELECT id FROM t".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        RpcRequest::ScanRange {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id: 0,
            low_key: Vec::new(),
            high_key: Vec::new(),
            limit: 10,
        },
        RpcRequest::SkipScanPrefixes {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id: 0,
            prefix_len: 1,
            start_key: Vec::new(),
            limit: 10,
        },
        RpcRequest::QueryOutbox {
            shard_id: SHARD_1,
            limit: 10,
        },
    ] {
        let resp = h.lane.dispatch_rpc_immediate(PEER, req, 0, NOW);
        assert_eq!(err_code(&resp), Some(ErrorCode::LeaseLost));
    }

    // Exempt RPCs remain callable even after lease loss.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(PEER, RpcRequest::Health, 0, NOW),
        RpcResponse::Health { .. }
    ));
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::SyncRoutes {
                since_route_epoch: 0,
                after_shard_id: 0,
                limit: 10,
            },
            0,
            NOW,
        ),
        RpcResponse::SyncRoutes { .. }
    ));
    assert!(matches!(
        h.lane
            .dispatch_rpc_immediate(PEER, RpcRequest::Drain { timeout_ms: 0 }, 0, NOW),
        RpcResponse::Drain { .. }
    ));
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxRollback {
                shard_id: SHARD_1,
                tx_id: 999_999,
            },
            0,
            NOW,
        ),
        RpcResponse::TxRollback
    ));
}

#[test]
fn expired_tx_is_reaped_before_scan_range_and_skip_scan_and_active_tx_blocks_reads() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE items (id INT PRIMARY KEY, val TEXT)",
    );
    assert!(matches!(
        exec_sql(
            &mut h,
            SHARD_1,
            1,
            1,
            "INSERT INTO items (id, val) VALUES (1, 'committed')"
        ),
        RpcResponse::Exec { .. }
    ));

    let (tx_id, expires_at_ms) = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 500,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin {
            tx_id,
            expires_at_ms,
        } => (tx_id, expires_at_ms),
        other => panic!("expected TxBegin, got {other:?}"),
    };
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id,
                sql: "INSERT INTO items (id, val) VALUES (2, 'uncommitted')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        ),
        RpcResponse::TxStep { .. }
    ));

    // While TX is active (before expiry), ScanRange and SkipScanPrefixes reject with Overloaded.
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::ScanRange {
                shard_id: SHARD_1,
                route_epoch: 0,
                cf_id: 0,
                low_key: Vec::new(),
                high_key: Vec::new(),
                limit: 10,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::Overloaded)
    );
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::SkipScanPrefixes {
                shard_id: SHARD_1,
                route_epoch: 0,
                cf_id: 0,
                prefix_len: 1,
                start_key: Vec::new(),
                limit: 10,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::Overloaded)
    );

    // Advance past TX expiry: ScanRange, SkipScanPrefixes, and Query reap the expired TX
    // and never expose the uncommitted row.
    h.lane.host_lease = Arc::new(LeaseStatus::new(1, expires_at_ms + 60_000, true));
    let after = expires_at_ms + 1;
    let scan_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::ScanRange {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id: 0,
            low_key: Vec::new(),
            high_key: Vec::new(),
            limit: 10,
        },
        0,
        after,
    );
    assert!(matches!(scan_resp, RpcResponse::ScanRange { .. }));

    let skip_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::SkipScanPrefixes {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id: 0,
            prefix_len: 1,
            start_key: Vec::new(),
            limit: 10,
        },
        0,
        after,
    );
    assert!(matches!(skip_resp, RpcResponse::SkipScanPrefixes { .. }));

    let q_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 0,
            sql: "SELECT id, val FROM items ORDER BY id".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        after,
    );
    match q_resp {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1, "uncommitted expired TX row must not be visible");
            assert_eq!(rows[0].values[0], SqlValue::Int(1));
        }
        other => panic!("expected Query, got {other:?}"),
    }
}

#[test]
fn tx_id_is_random_and_bound_to_peer_and_shard() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE tx_t (id INT PRIMARY KEY, val TEXT)",
    );
    // Authenticate a second peer.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER2,
            RpcRequest::Hello {
                auth_token: b"secret-admin-token".to_vec(),
                tenant_id: TENANT.to_string(),
            },
            0,
            NOW,
        ),
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));

    // Verify TX IDs are non-zero and unpredictable (not sequential 1, 2, 3).
    let mut ids = Vec::new();
    for _ in 0..4 {
        let id = h.lane.txs.alloc_tx_id();
        assert_ne!(id, 0);
        ids.push(id);
    }
    assert_ne!(ids, vec![1, 2, 3, 4]);

    let tx_id = match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 5_000,
        },
        0,
        NOW,
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };

    // Cross-peer hijack attempts on Step, Commit, Rollback return PermissionDenied
    // WITHOUT removing or rolling back PEER's TX.
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER2,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id,
                sql: "INSERT INTO tx_t (id, val) VALUES (1, 'evil')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::PermissionDenied)
    );
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER2,
            RpcRequest::TxCommit {
                shard_id: SHARD_1,
                tx_id,
                client_instance_id: 2,
                request_id: 1,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::PermissionDenied)
    );
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER2,
            RpcRequest::TxRollback {
                shard_id: SHARD_1,
                tx_id,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::PermissionDenied)
    );

    // Wrong shard_id on Step, Commit, Rollback returns InvalidArgument
    // WITHOUT removing or rolling back the TX.
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_2,
                tx_id,
                sql: "INSERT INTO tx_t (id, val) VALUES (1, 'wrong')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::InvalidArgument)
    );
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxCommit {
                shard_id: SHARD_2,
                tx_id,
                client_instance_id: 1,
                request_id: 2,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::InvalidArgument)
    );
    assert_eq!(
        err_code(&h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxRollback {
                shard_id: SHARD_2,
                tx_id,
            },
            0,
            NOW,
        )),
        Some(ErrorCode::InvalidArgument)
    );

    // Rolling back an unknown tx_id returns TxRollback idempotently without
    // touching the active lock owned by tx_id.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxRollback {
                shard_id: SHARD_1,
                tx_id: tx_id.wrapping_add(1),
            },
            0,
            NOW,
        ),
        RpcResponse::TxRollback
    ));

    // Legitimate owner can still step and commit on SHARD_1.
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxStep {
                shard_id: SHARD_1,
                tx_id,
                sql: "INSERT INTO tx_t (id, val) VALUES (1, 'ok')".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            0,
            NOW,
        ),
        RpcResponse::TxStep {
            rows_affected: 1,
            ..
        }
    ));
    assert!(matches!(
        h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::TxCommit {
                shard_id: SHARD_1,
                tx_id,
                client_instance_id: 1,
                request_id: 3,
            },
            0,
            NOW,
        ),
        RpcResponse::TxCommit { .. }
    ));
}

#[test]
fn auth_tenants_enforces_single_tenant_and_rejects_zero_capabilities() {
    use morzedb_dbnode::config::TenantAuthConfig;

    let mut bad_cfg = DbnodeConfig::for_test();
    bad_cfg.tenant_id = "tenant-a".to_string();
    bad_cfg.auth_token = None;
    bad_cfg.auth_tenants = vec![TenantAuthConfig {
        tenant_id: "tenant-a".to_string(),
        token: "tok-zero".to_string(),
        capabilities: 0,
    }];
    assert!(
        LaneAuth::from_config(&bad_cfg).is_err(),
        "capabilities == 0 must fail closed"
    );

    let mut mismatch_cfg = DbnodeConfig::for_test();
    mismatch_cfg.tenant_id = "tenant-a".to_string();
    mismatch_cfg.auth_token = None;
    mismatch_cfg.auth_tenants = vec![TenantAuthConfig {
        tenant_id: "tenant-b".to_string(),
        token: "tok-b".to_string(),
        capabilities: 0x03,
    }];
    assert!(
        mismatch_cfg.validate().is_err(),
        "mismatched auth_tenants entry must fail config validation"
    );
    assert!(
        LaneAuth::from_config(&mismatch_cfg).is_err(),
        "mismatched auth_tenants entry must fail LaneAuth::from_config"
    );

    let mut cfg = DbnodeConfig::for_test();
    cfg.tenant_id = "tenant-a".to_string();
    cfg.auth_token = None;
    cfg.auth_tenants = vec![TenantAuthConfig {
        tenant_id: "tenant-a".to_string(),
        token: "tok-a".to_string(),
        capabilities: 0x01,
    }];
    assert!(cfg.validate().is_ok());
    let mut auth = LaneAuth::from_config(&cfg).expect("single-tenant config");
    assert!(auth
        .authenticate_peer(1, b"tok-a", "tenant-a", NOW)
        .is_ok());
    assert!(auth
        .authenticate_peer(2, b"tok-a", "tenant-other", NOW)
        .is_err());
    assert!(auth
        .authorize_peer(1, morze_auth::Action::Read, NOW)
        .is_ok());
    assert!(auth
        .authorize_peer(1, morze_auth::Action::Write, NOW)
        .is_err());
}

#[test]
fn pending_evict_rejects_new_ops_and_completes_when_idle() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE ev_t (id INT PRIMARY KEY, val TEXT)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO ev_t (id, val) VALUES (1, 'v')"),
        RpcResponse::Exec { .. }
    ));

    {
        let shard = h.lane.shards.get_mut(SHARD_1).expect("open shard");
        shard.flush_in_flight = true;
        shard.pending_evict = true;
    }

    for req in [
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 0,
            sql: "SELECT id FROM ev_t".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 2,
            sql: "INSERT INTO ev_t (id, val) VALUES (2, 'x')".to_string(),
            params: Vec::new(),
        },
        RpcRequest::ExecBatch {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 3,
            statements: vec![BatchStmt {
                sql: "INSERT INTO ev_t (id, val) VALUES (3, 'y')".to_string(),
                params: Vec::new(),
            }],
        },
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 1000,
        },
        RpcRequest::ScanRange {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id: 0,
            low_key: Vec::new(),
            high_key: Vec::new(),
            limit: 10,
        },
        RpcRequest::SkipScanPrefixes {
            shard_id: SHARD_1,
            route_epoch: 0,
            cf_id: 0,
            prefix_len: 1,
            start_key: Vec::new(),
            limit: 10,
        },
    ] {
        assert_eq!(
            err_code(&h.lane.dispatch_rpc_immediate(PEER, req, 0, NOW)),
            Some(ErrorCode::NotOwner)
        );
    }

    // Still busy, so eviction does not complete yet.
    assert!(!h.lane.maybe_complete_pending_evict(SHARD_1, NOW));
    assert!(h.lane.shards.contains(SHARD_1));

    // Once flush clears, pending eviction completes and removes the shard.
    h.lane.abort_flush_in_flight(SHARD_1);
    assert!(!h.lane.shards.contains(SHARD_1));
}

#[test]
fn memtable_budget_rejects_writes_and_allows_queries() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE mb_t (id INT PRIMARY KEY, val TEXT)",
    );
    assert!(matches!(
        exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO mb_t (id, val) VALUES (1, 'hello')"),
        RpcResponse::Exec { .. }
    ));
    assert!(h.lane.shards.total_memtable_bytes() > 0);
    assert!(!h.lane.is_memtable_backpressured());

    h.lane.cfg.memtable_budget_bytes = 1;
    assert!(h.lane.is_memtable_backpressured());

    for req in [
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 2,
            sql: "INSERT INTO mb_t (id, val) VALUES (2, 'blocked')".to_string(),
            params: Vec::new(),
        },
        RpcRequest::ExecBatch {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 3,
            statements: vec![BatchStmt {
                sql: "INSERT INTO mb_t (id, val) VALUES (3, 'blocked')".to_string(),
                params: Vec::new(),
            }],
        },
        RpcRequest::TxBegin {
            shard_id: SHARD_1,
            route_epoch: 0,
            ttl_ms: 1000,
        },
    ] {
        assert_eq!(
            err_code(&h.lane.dispatch_rpc_immediate(PEER, req, 0, NOW)),
            Some(ErrorCode::Overloaded)
        );
    }

    let q_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 0,
            sql: "SELECT id, val FROM mb_t".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    );
    match q_resp {
        RpcResponse::Query { rows, .. } => assert_eq!(rows.len(), 1),
        other => panic!("expected Query to succeed under memtable backpressure, got {other:?}"),
    }
}

#[test]
fn rollback_shard_or_evict_keeps_healthy_and_evicts_failed_rollback() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE rb_t (id INT PRIMARY KEY, val TEXT)",
    );

    // Clean rollback keeps the shard open and discards uncommitted work.
    {
        let shard = h.lane.shards.get_mut(SHARD_1).expect("open shard");
        shard.db.execute("BEGIN").expect("begin");
        shard
            .db
            .execute("INSERT INTO rb_t (id, val) VALUES (1, 'tmp')")
            .expect("insert");
    }
    assert!(h.lane.rollback_shard_or_evict(SHARD_1, NOW, true, true));
    assert!(h.lane.shards.contains(SHARD_1));
    match h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Query {
            shard_id: SHARD_1,
            route_epoch: 0,
            sql: "SELECT id FROM rb_t".to_string(),
            params: Vec::new(),
            limit: 10,
            cursor: Vec::new(),
        },
        0,
        NOW,
    ) {
        RpcResponse::Query { rows, .. } => assert!(rows.is_empty()),
        other => panic!("expected empty Query after clean rollback, got {other:?}"),
    }

    // Failed rollback / schema reparse (forced via closing the SQLite connection) evicts the shard.
    {
        let shard = h.lane.shards.get_mut(SHARD_1).expect("open shard");
        shard.db.conn.close().expect("close conn");
    }
    assert!(!h.lane.rollback_shard_or_evict(SHARD_1, NOW, true, true));
    assert!(!h.lane.shards.contains(SHARD_1));
}

#[test]
fn decode_query_cursor_rejects_deep_offset_with_keyset_hint() {
    use morzedb_dbnode::lane::sql_helpers::{
        decode_query_cursor, encode_query_cursor, MAX_QUERY_CURSOR_OFFSET,
    };

    assert_eq!(MAX_QUERY_CURSOR_OFFSET, 10_000);
    let ok_cursor = encode_query_cursor(MAX_QUERY_CURSOR_OFFSET);
    assert_eq!(decode_query_cursor(&ok_cursor), Ok(MAX_QUERY_CURSOR_OFFSET));

    let too_deep = encode_query_cursor(MAX_QUERY_CURSOR_OFFSET + 1);
    let err = decode_query_cursor(&too_deep).expect_err("deep cursor must be rejected");
    assert!(
        err.contains("keyset pagination") && err.contains("WHERE pk > ?"),
        "expected keyset pagination hint in error, got: {err}"
    );
}

#[test]
fn query_result_byte_cap_truncates_page_and_rejects_oversized_single_row() {
    use morzedb_dbnode::lane::sql_helpers::MAX_QUERY_RESULT_BYTES;

    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB)",
    );

    // Insert 3 rows of 2 MiB each: first page can fit at most 2 rows under 4 MiB.
    let two_mib = vec![b'a'; 2 * 1024 * 1024];
    for id in 1..=3 {
        let resp = h.lane.dispatch_rpc_immediate(
            PEER,
            RpcRequest::Exec {
                shard_id: SHARD_1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: id,
                sql: "INSERT INTO blobs (id, payload) VALUES (?, ?)".to_string(),
                params: vec![SqlValue::Int(id as i64), SqlValue::Blob(two_mib.clone())],
            },
            0,
            NOW,
        );
        assert!(matches!(resp, RpcResponse::Exec { rows_affected: 1, .. }));
    }

    let first = query_sql(
        &mut h,
        SHARD_1,
        "SELECT id, payload FROM blobs ORDER BY id",
        10,
        Vec::new(),
    );
    let next_cursor = match first {
        RpcResponse::Query {
            rows,
            has_more,
            next_cursor,
            ..
        } => {
            assert_eq!(rows.len(), 1, "expected byte cap to stop before 2nd 2 MiB row (+8B id)");
            assert!(has_more, "expected has_more=true when truncated by byte cap");
            assert!(!next_cursor.is_empty());
            next_cursor
        }
        other => panic!("unexpected first query response: {other:?}"),
    };

    let second = query_sql(
        &mut h,
        SHARD_1,
        "SELECT id, payload FROM blobs ORDER BY id",
        10,
        next_cursor,
    );
    match second {
        RpcResponse::Query {
            rows, has_more, ..
        } => {
            assert_eq!(rows.len(), 1);
            assert!(has_more);
        }
        other => panic!("unexpected second query response: {other:?}"),
    }

    // Insert a single row larger than MAX_QUERY_RESULT_BYTES; Query must reject it.
    let oversized = vec![b'z'; MAX_QUERY_RESULT_BYTES + 1];
    let ins = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Exec {
            shard_id: SHARD_1,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 100,
            sql: "INSERT INTO blobs (id, payload) VALUES (?, ?)".to_string(),
            params: vec![SqlValue::Int(99), SqlValue::Blob(oversized)],
        },
        0,
        NOW,
    );
    assert!(matches!(ins, RpcResponse::Exec { rows_affected: 1, .. }));

    let too_big = query_sql(
        &mut h,
        SHARD_1,
        "SELECT id, payload FROM blobs WHERE id = 99",
        10,
        Vec::new(),
    );
    match too_big {
        RpcResponse::Error(err) => {
            assert_eq!(err.code, ErrorCode::SqlError);
            assert!(
                err.message.contains("max_query_result_bytes"),
                "unexpected error message: {}",
                err.message
            );
        }
        other => panic!("expected error for oversized single row, got {other:?}"),
    }
}

#[test]
fn classify_sql_ast_edge_cases() {
    use morzedb_dbnode::lane::sql_helpers::{classify_sql, SqlKind};

    // Comments + CTEs.
    assert_eq!(
        classify_sql("/* leading */ -- line\nWITH cte(x) AS (SELECT 1) SELECT x FROM cte"),
        Ok(SqlKind::ReadOnly)
    );
    assert!(classify_sql("WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x").is_err());

    // EXPLAIN SELECT vs EXPLAIN INSERT.
    assert_eq!(classify_sql("EXPLAIN SELECT 1"), Ok(SqlKind::ReadOnly));
    assert_eq!(
        classify_sql("EXPLAIN QUERY PLAN SELECT 1"),
        Ok(SqlKind::ReadOnly)
    );
    assert_eq!(
        classify_sql("EXPLAIN INSERT INTO t VALUES (1)"),
        Ok(SqlKind::Forbidden)
    );
    assert_eq!(
        classify_sql("EXPLAIN QUERY PLAN DELETE FROM t"),
        Ok(SqlKind::Forbidden)
    );

    // ATTACH / DETACH / PRAGMA writes vs read-only schema PRAGMA.
    assert_eq!(
        classify_sql("ATTACH DATABASE ':memory:' AS aux"),
        Ok(SqlKind::Forbidden)
    );
    assert_eq!(classify_sql("DETACH DATABASE aux"), Ok(SqlKind::Forbidden));
    assert_eq!(
        classify_sql("PRAGMA journal_mode = WAL"),
        Ok(SqlKind::Forbidden)
    );
    assert_eq!(classify_sql("PRAGMA table_info(t)"), Ok(SqlKind::ReadOnly));

    // Forbidden function call nested in CTE / subquery / expression.
    assert_eq!(
        classify_sql("WITH c AS (SELECT load_extension('evil')) SELECT * FROM c"),
        Ok(SqlKind::Forbidden)
    );
    assert_eq!(
        classify_sql("SELECT * FROM (SELECT load_extension('evil'))"),
        Ok(SqlKind::Forbidden)
    );

    // String literals containing semicolons are single statements; real multi-stmt is MultiStmt.
    assert_eq!(
        classify_sql("SELECT 'a; DROP TABLE t; b'"),
        Ok(SqlKind::ReadOnly)
    );
    assert_eq!(
        classify_sql("SELECT 'a;b'; SELECT 'c;d'"),
        Ok(SqlKind::MultiStmt)
    );
    assert_eq!(
        classify_sql("SELECT 1; -- trailing\nDROP TABLE t"),
        Ok(SqlKind::MultiStmt)
    );
    assert!(classify_sql("   -- only comment\n").is_err());
    assert!(classify_sql("NOT VALID SQL !!!").is_err());
}

#[test]
fn strict_typing_enforced_on_rowid_and_without_rowid_tables() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INT, r REAL, s TEXT, b BLOB); \
         CREATE TABLE tw (id INT PRIMARY KEY, n INT, s TEXT) WITHOUT ROWID",
    );

    // Mismatched types fail with SqlError and do not persist partial writes.
    let bad_int = exec_sql(&mut h, SHARD_1, 1, 1, "INSERT INTO t(id, n) VALUES (1, 'not-an-int')");
    assert_eq!(err_code(&bad_int), Some(ErrorCode::SqlError), "got {bad_int:?}");

    // BLOB into TEXT fails (note: SQLite's TEXT column affinity coerces bare INT
    // literals to TEXT in the VDBE before CursorTrait::insert is called).
    let bad_text = exec_sql(&mut h, SHARD_1, 1, 2, "INSERT INTO t(id, s) VALUES (2, X'0102')");
    assert_eq!(err_code(&bad_text), Some(ErrorCode::SqlError), "got {bad_text:?}");

    let bad_blob = exec_sql(&mut h, SHARD_1, 1, 3, "INSERT INTO t(id, b) VALUES (3, 'not-a-blob')");
    assert_eq!(err_code(&bad_blob), Some(ErrorCode::SqlError), "got {bad_blob:?}");

    // NULL is allowed and INT into REAL is allowed.
    let ok_null_and_real = exec_sql(
        &mut h,
        SHARD_1,
        1,
        4,
        "INSERT INTO t(id, n, r, s, b) VALUES (10, NULL, 7, 'ok', X'0102')",
    );
    assert!(
        matches!(ok_null_and_real, RpcResponse::Exec { rows_affected: 1, .. }),
        "expected ok insert, got {ok_null_and_real:?}"
    );

    // Verify rejected rows were rolled back cleanly.
    let q = query_sql(&mut h, SHARD_1, "SELECT id FROM t ORDER BY id", 10, Vec::new());
    match q {
        RpcResponse::Query { rows, .. } => assert_eq!(rows.len(), 1, "expected only id=10: {rows:?}"),
        other => panic!("expected Query response, got {other:?}"),
    }

    // WITHOUT ROWID tables enforce strict types too.
    let bad_wr = exec_sql(&mut h, SHARD_1, 1, 5, "INSERT INTO tw(id, n, s) VALUES (1, 'bad', 'ok')");
    assert_eq!(err_code(&bad_wr), Some(ErrorCode::SqlError), "got {bad_wr:?}");

    let ok_wr = exec_sql(&mut h, SHARD_1, 1, 6, "INSERT INTO tw(id, n, s) VALUES (1, 42, 'ok')");
    assert!(
        matches!(ok_wr, RpcResponse::Exec { rows_affected: 1, .. }),
        "expected ok WITHOUT ROWID insert, got {ok_wr:?}"
    );
}

#[test]
fn interleaved_tables_flush_and_compact_to_columnar_pax_ssts() {
    let mut h = make_harness(|_| {});
    setup_shard_and_table(
        &mut h,
        SHARD_1,
        "range",
        "CREATE TABLE objects (id INT PRIMARY KEY, score REAL, name TEXT, tag BLOB) WITHOUT ROWID; \
         CREATE TABLE object_chunks (id INT, seq INT, data BLOB, PRIMARY KEY (id, seq)) WITHOUT ROWID INTERLEAVE IN PARENT objects",
    );

    let cf_id = {
        let s = h.lane.shards.get(SHARD_1).expect("shard open");
        let (_, obj_meta) = s.catalog.find_table("objects").expect("objects meta");
        let (_, chunk_meta) = s
            .catalog
            .find_table("object_chunks")
            .expect("object_chunks meta");
        assert_eq!(
            obj_meta.cf_id, chunk_meta.cf_id,
            "interleaved parent and child must share cf_id"
        );
        obj_meta.cf_id
    };

    assert!(matches!(
        exec_sql(
            &mut h,
            SHARD_1,
            1,
            1,
            "INSERT INTO objects VALUES (1, 3.25, 'alpha', X'0102'); \
             INSERT INTO object_chunks VALUES (1, 0, X'AABB'); \
             INSERT INTO objects VALUES (2, 42, NULL, NULL); \
             INSERT INTO object_chunks VALUES (2, 1, NULL);"
        ),
        RpcResponse::Exec { .. }
    ));

    // Flush to SST and inspect the actual flushed SST bytes for ColumnarPax.
    let flush_report = h
        .lane
        .flush_shard_sync(SHARD_1, NOW)
        .expect("flush shard")
        .expect("flush produced report");
    assert!(
        flush_report.ssts_flushed >= 1,
        "expected flush to produce SSTs, got {flush_report:?}"
    );

    let sst_meta_from_flush = {
        let s = h.lane.shards.get(SHARD_1).expect("shard open");
        s.db.engine
            .with_lsm(|lsm| {
                lsm.manifest()
                    .extra_cfs
                    .get(&cf_id)
                    .and_then(|levels| levels.iter().flat_map(|lv| lv.iter()).next().cloned())
            })
            .expect("with_lsm")
            .expect("flushed SST for interleaved CF")
    };
    let sst_fid = morzedb_dbnode::paths::SstFileId::from_u128(sst_meta_from_flush.chunk_id_128());
    let sst_path = morzedb_dbnode::paths::shard_sst_path(&h.lane.cfg.tenant_id, SHARD_1, sst_fid);
    let sst_bytes = h.backend.read_file(&sst_path).expect("read flushed SST");
    let flush_idx = morze_lsm::sstable::SstIndex::decode(
        &sst_bytes[sst_meta_from_flush.index_off as usize
            ..(sst_meta_from_flush.index_off as usize + sst_meta_from_flush.index_len as usize)],
    )
    .expect("decode flushed index");
    let flush_ie = &flush_idx.entries()[0];
    let block_bytes =
        &sst_bytes[flush_ie.offset as usize..(flush_ie.offset as usize + flush_ie.len as usize)];
    let block = morze_lsm::sstable::SstBlock::decode(block_bytes).expect("decode flushed block");
    assert_eq!(
        block.block_kind(),
        morze_lsm::sstable::BlockKind::ColumnarPax,
        "flushed interleaved SST data block must be ColumnarPax"
    );

    // Run major compaction and verify the compacted SST is ALSO ColumnarPax.
    let compact_resp = h.lane.dispatch_rpc_immediate(
        PEER,
        RpcRequest::Compact {
            shard_id: SHARD_1,
            cf_id: Some(cf_id),
            major: true,
            force_rewrite_clamped: false,
        },
        0,
        NOW,
    );
    assert!(
        matches!(compact_resp, RpcResponse::Compact { files_compacted, .. } if files_compacted >= 1),
        "expected compaction to rewrite SSTs, got {compact_resp:?}"
    );

    let compacted_meta = {
        let s = h.lane.shards.get(SHARD_1).expect("shard open");
        s.db.engine
            .with_lsm(|lsm| {
                lsm.manifest()
                    .extra_cfs
                    .get(&cf_id)
                    .and_then(|levels| levels.iter().flat_map(|lv| lv.iter()).next().cloned())
            })
            .expect("with_lsm")
            .expect("compacted SST for interleaved CF")
    };
    let cmp_fid = morzedb_dbnode::paths::SstFileId::from_u128(compacted_meta.chunk_id_128());
    let cmp_path = morzedb_dbnode::paths::shard_sst_path(&h.lane.cfg.tenant_id, SHARD_1, cmp_fid);
    let cmp_bytes = h.backend.read_file(&cmp_path).expect("read compacted SST");
    let cmp_idx = morze_lsm::sstable::SstIndex::decode(
        &cmp_bytes[compacted_meta.index_off as usize
            ..(compacted_meta.index_off as usize + compacted_meta.index_len as usize)],
    )
    .expect("decode compacted index");
    let cmp_ie = &cmp_idx.entries()[0];
    let cmp_block_bytes =
        &cmp_bytes[cmp_ie.offset as usize..(cmp_ie.offset as usize + cmp_ie.len as usize)];
    let cmp_block =
        morze_lsm::sstable::SstBlock::decode(cmp_block_bytes).expect("decode compacted block");
    assert_eq!(
        cmp_block.block_kind(),
        morze_lsm::sstable::BlockKind::ColumnarPax,
        "compacted interleaved SST data block must stay ColumnarPax"
    );

    // Evict and reopen the shard on a fresh lane; verify all rows read back identically.
    assert!(h.lane.shards.remove(SHARD_1).is_some());
    h.lane.ensure_shard_open(SHARD_1, NOW).expect("reopen shard");

    let q_obj = query_sql(
        &mut h,
        SHARD_1,
        "SELECT id, score, name, tag FROM objects ORDER BY id",
        10,
        Vec::new(),
    );
    match q_obj {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 2, "expected 2 parent rows: {rows:?}");
            assert_eq!(
                rows[0].values,
                vec![
                    SqlValue::Int(1),
                    SqlValue::Real(3.25),
                    SqlValue::Text("alpha".to_string()),
                    SqlValue::Blob(vec![0x01, 0x02]),
                ]
            );
            assert_eq!(
                rows[1].values,
                vec![
                    SqlValue::Int(2),
                    SqlValue::Real(42.0),
                    SqlValue::Null,
                    SqlValue::Null,
                ]
            );
        }
        other => panic!("expected Query response for objects, got {other:?}"),
    }

    let q_chunks = query_sql(
        &mut h,
        SHARD_1,
        "SELECT id, seq, data FROM object_chunks ORDER BY id, seq",
        10,
        Vec::new(),
    );
    match q_chunks {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 2, "expected 2 child rows: {rows:?}");
            assert_eq!(
                rows[0].values,
                vec![
                    SqlValue::Int(1),
                    SqlValue::Int(0),
                    SqlValue::Blob(vec![0xAA, 0xBB]),
                ]
            );
            assert_eq!(
                rows[1].values,
                vec![SqlValue::Int(2), SqlValue::Int(1), SqlValue::Null]
            );
        }
        other => panic!("expected Query response for object_chunks, got {other:?}"),
    }
}
