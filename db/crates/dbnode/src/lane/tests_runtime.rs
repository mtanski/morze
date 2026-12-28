//! Unit tests for lane runtime caching, memtable budget, locking, control msgs,
//! prepared statement caching, and DDL catalog validation.

use std::sync::Arc;

use morze_lsm::{LsmManifest, SstMeta};
use morze_metrics::MetricsRegistry;
use morzedb_proto::{OutboxEntry, RpcRequest, RpcResponse, SqlValue};
use morzedb_turso_lsm::store::drive_cursor_op;
use morzedb_turso_lsm::LaneDbHandle;
use turso_core::RowStorageEngine;

use crate::cluster::{now_ms, ClusterMetaStore, InMemoryClusterStore, LeaseStatus};
use crate::config::DbnodeConfig;
use crate::meta::ShardZero;

use super::handlers_sql::{exec_sql_on_shard_bound, execute_bound_cached};
use super::shard::{PreparedStmtCache, PREPARED_STMT_CACHE_CAP};
use super::sql_helpers::is_likely_ddl;
use super::{
    BgJob, ClusterChunkStore, LaneAuth, LaneControl, LaneState, LaneStepOutcome, BG_RING_CAP,
    METRIC_COUNTERS, METRIC_GAUGES, METRIC_HISTOGRAMS,
};

fn make_lane_with_cfg(
    mut cfg: DbnodeConfig,
    store: Arc<dyn ClusterMetaStore>,
) -> (LaneState, ShardZero, rtrb::Consumer<BgJob>) {
    cfg.lanes = 1;
    cfg.node_id = 1;
    let epoch = store
        .acquire_or_renew_shard0_lease(1, &cfg.bind_addr.to_string(), 60_000, now_ms())
        .expect("acquire shard0 lease");
    let sz = ShardZero::new().with_node_id(1);
    sz.set_leader_lease(epoch);
    sz.ensure_shard(1, 1, 1, &cfg.bind_addr.to_string(), epoch);
    let lease = Arc::new(LeaseStatus::new(epoch, u64::MAX / 2, true));
    let (bg_tx, bg_rx) = rtrb::RingBuffer::new(BG_RING_CAP);
    let (_log_sys, mut loggers) = morze_logging::LoggerSystem::start(morze_logging::LoggerConfig {
        num_lanes: 1,
        output: morze_logging::LogOutput::None,
        ..morze_logging::LoggerConfig::default()
    })
    .expect("start logger");
    let registry = Arc::new(MetricsRegistry::new(
        "dbnode",
        METRIC_COUNTERS,
        METRIC_GAUGES,
        METRIC_HISTOGRAMS,
        1,
    ));
    let metrics = registry.lane_writer(0);
    let lane = LaneState::new(
        0,
        &cfg,
        store,
        sz.clone(),
        lease,
        bg_tx,
        LaneAuth::default(),
        loggers.remove(0),
        metrics,
    );
    (lane, sz, bg_rx)
}

#[test]
fn lane_block_cache_shared_across_shards_and_evicts() {
    let store = Arc::new(InMemoryClusterStore::new());
    let mut cfg = DbnodeConfig::default();
    // Byte limit large enough to hold individual SST blocks (~4KB) while
    // forcing eviction once blocks from multiple SSTs across two shards load.
    let bc_limit = 16 * 1024;
    cfg.block_cache_bytes = bc_limit;
    let (lane, _sz, _bg_rx) = make_lane_with_cfg(cfg, store.clone());

    // Populate two shards with multiple small SST flushes each so every block
    // fits in the cache individually but the total exceeds `bc_limit`.
    let chunk_store = ClusterChunkStore {
        store: store.clone(),
    };
    for sid in [1u64, 2u64] {
        let st = unsafe { lane.get_mut() };
        st.shard_zero.ensure_shard(sid, 1, 1, &st.owner_addr, 1);
        for batch in 0..4u32 {
            let shard = st.ensure_shard_open(sid, 1).unwrap();
            shard
                .db
                .engine
                .with_lsm_mut(|lsm| {
                    for i in 0..15u32 {
                        let k = format!("s{sid}-b{batch}-k-{i:04}").into_bytes();
                        let v = vec![b'x'; 200];
                        lsm.put_cf(0, k, v, 1);
                    }
                })
                .unwrap();
            st.flush_shard(sid).unwrap();
        }
    }

    // First read on shard 1 populates the shared LaneBlockCache (misses > 0).
    {
        let st = unsafe { lane.get_mut() };
        let shard1 = st.ensure_shard_open(1, 1).unwrap();
        let _ = shard1
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                drive_cursor_op(lsm, 0, &chunk_store, |c| c.seek_ge(b"s1-b0-k-0000"))
            })
            .unwrap()
            .unwrap();
    }
    let (_h0, misses_after_s1, _e0, bytes_after_s1) = lane.block_cache_stats();
    assert!(misses_after_s1 > 0, "expected misses on first shard 1 read");
    assert!(bytes_after_s1 <= bc_limit, "cache must respect byte limit");

    // Second identical read on shard 1 must hit the cache.
    {
        let st = unsafe { lane.get_mut() };
        let shard1 = st.ensure_shard_open(1, 1).unwrap();
        let _ = shard1
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                drive_cursor_op(lsm, 0, &chunk_store, |c| c.seek_ge(b"s1-b0-k-0000"))
            })
            .unwrap()
            .unwrap();
    }
    let (hits_after_s1_repeat, _m1, _e1, _b1) = lane.block_cache_stats();
    assert!(
        hits_after_s1_repeat > 0,
        "expected cache hit on repeated shard 1 read"
    );

    // Reading blocks across all flushes of shard 2 shares the same cache and
    // drives evictions once total cached bytes exceed `bc_limit`.
    {
        let st = unsafe { lane.get_mut() };
        let shard2 = st.ensure_shard_open(2, 1).unwrap();
        for batch in 0..4u32 {
            let probe = format!("s2-b{batch}-k-0000").into_bytes();
            let _ = shard2
                .db
                .engine
                .with_lsm_mut_no_bump(|lsm| {
                    drive_cursor_op(lsm, 0, &chunk_store, |c| c.seek_ge(&probe))
                })
                .unwrap()
                .unwrap();
        }
    }
    let (_h2, misses_after_s2, evictions_after_s2, bytes_after_s2) = lane.block_cache_stats();
    assert!(
        misses_after_s2 > misses_after_s1,
        "shard 2 shares the same cache stats"
    );
    assert!(
        bytes_after_s2 <= bc_limit,
        "shared cache must remain within byte budget"
    );
    assert!(
        evictions_after_s2 > 0,
        "expected evictions after loading blocks from both shards beyond {bc_limit}B budget"
    );
}

#[test]
fn enforce_memtable_budget_flushes_largest_dirty_unlocked_shard() {
    let store = Arc::new(InMemoryClusterStore::new());
    let mut cfg = DbnodeConfig::default();
    // Low budget so enforce_memtable_budget triggers easily.
    cfg.memtable_budget_bytes = 1024;
    let (lane, _sz, mut bg_rx) = make_lane_with_cfg(cfg, store);

    // Create shard 1 (small dirty unlocked), shard 2 (largest dirty LOCKED),
    // shard 3 (medium-large dirty unlocked).
    {
        let st = unsafe { lane.get_mut() };
        for sid in [1u64, 2u64, 3u64] {
            st.shard_zero.ensure_shard(sid, 1, 1, &st.owner_addr, 1);
            let s = st.ensure_shard_open(sid, 1).unwrap();
            s.dirty = true;
        }
        // Seed byte counts directly via engine overlay/commit.
        let s1 = st.open_shards.shards.get_mut(&1).unwrap();
        s1.db
            .engine
            .stage_system_put(0, b"a".to_vec(), vec![1u8; 200])
            .unwrap();
        s1.db.engine.commit().unwrap();

        let s2 = st.open_shards.shards.get_mut(&2).unwrap();
        s2.db
            .engine
            .stage_system_put(0, b"b".to_vec(), vec![2u8; 5000])
            .unwrap();
        s2.db.engine.commit().unwrap();
        s2.lock.locked = true; // Must be skipped!

        let s3 = st.open_shards.shards.get_mut(&3).unwrap();
        s3.db
            .engine
            .stage_system_put(0, b"c".to_vec(), vec![3u8; 2000])
            .unwrap();
        s3.db.engine.commit().unwrap();
    }

    let flushed = lane.enforce_memtable_budget().expect("enforce budget");
    assert_eq!(
        flushed,
        Some(3),
        "must flush largest dirty UNLOCKED shard (3), skipping locked shard (2)"
    );
    {
        let st = unsafe { lane.get_mut() };
        assert!(!st.open_shards.shards.get(&3).unwrap().dirty);
        assert!(st.open_shards.shards.get(&2).unwrap().dirty);
        assert!(st.open_shards.shards.get(&1).unwrap().dirty);
    }

    let mut saw_flushed = false;
    let mut saw_compact = false;
    while let Ok(job) = bg_rx.pop() {
        match job {
            BgJob::ShardFlushed { shard_id: 3, .. } => saw_flushed = true,
            BgJob::Compact { shard_id: 3, .. } => saw_compact = true,
            _ => {}
        }
    }
    assert!(saw_flushed, "expected BgJob::ShardFlushed for shard 3");
    assert!(saw_compact, "expected BgJob::Compact hint for shard 3");
}

#[test]
fn shard_lock_wait_queue_fifo_and_removal() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _sz, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);
    {
        let st = unsafe { lane.get_mut() };
        st.shard_zero.ensure_shard(1, 1, 1, &st.owner_addr, 1);
        let _ = st.ensure_shard_open(1, 1).unwrap();
    }

    assert!(lane.try_acquire_shard_lock(1, 10));
    assert!(!lane.try_acquire_shard_lock(1, 20));
    assert!(!lane.try_acquire_shard_lock(1, 30));
    assert!(!lane.try_acquire_shard_lock(1, 40));
    // Duplicate waiter is ignored.
    assert!(!lane.try_acquire_shard_lock(1, 20));

    // Remove middle waiter (expired deadline).
    lane.remove_lock_waiter(1, 30);

    assert_eq!(lane.release_shard_lock_and_next_waiter(1), Some(20));
    assert_eq!(lane.pop_next_lock_waiter(1), Some(40));
    assert_eq!(lane.pop_next_lock_waiter(1), None);
}

#[test]
fn apply_lane_control_reload_split_and_outbox() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, sz, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store.clone());

    // Seed shard 1 with keys spanning 'a'..'z' and flush.
    {
        let st = unsafe { lane.get_mut() };
        st.shard_zero.ensure_shard(1, 1, 1, &st.owner_addr, 1);
        let shard = st.ensure_shard_open(1, 1).unwrap();
        shard
            .db
            .engine
            .with_lsm_mut(|lsm| {
                lsm.put_cf(0, b"a".to_vec(), b"1".to_vec(), 1);
                lsm.put_cf(0, b"z".to_vec(), b"2".to_vec(), 1);
            })
            .unwrap();
        st.flush_shard(1).unwrap();
    }

    // ReloadManifest on unlocked shard succeeds and preserves shared block cache.
    let rec = sz.get_shard(1).unwrap();
    lane.apply_lane_control(LaneControl::ReloadManifest {
        shard_id: 1,
        manifest_chunk_id: rec.manifest_chunk_id,
        manifest_gen: rec.manifest_gen,
    })
    .expect("reload manifest");

    // ReloadManifest on locked shard defers safely until lock release.
    assert!(lane.try_acquire_shard_lock(1, 1));
    lane.apply_lane_control(LaneControl::ReloadManifest {
        shard_id: 1,
        manifest_chunk_id: rec.manifest_chunk_id,
        manifest_gen: rec.manifest_gen,
    })
    .expect("reload manifest while locked should defer safely");
    assert!(
        unsafe { lane.get_mut() }
            .open_shards
            .shards
            .get(&1)
            .unwrap()
            .pending_reload
            .is_some(),
        "expected deferred reload to be queued while locked"
    );
    assert_eq!(lane.release_shard_lock_and_next_waiter(1), None);
    assert!(
        unsafe { lane.get_mut() }
            .open_shards
            .shards
            .get(&1)
            .unwrap()
            .pending_reload
            .is_none(),
        "expected deferred reload to apply on lock release"
    );

    // ApplyOutboxLocal applies refcount delta on shard 1.
    lane.apply_lane_control(LaneControl::ApplyOutboxLocal {
        target_shard_id: 1,
        source_shard_id: 9,
        entries: vec![OutboxEntry {
            outbox_seq: 1,
            op_kind: "inc".to_string(),
            target_hash: b"ref-hash".to_vec(),
            delta: 1,
        }],
    })
    .expect("apply outbox local");

    // AutoSplit splits shard 1 at key "m".
    lane.apply_lane_control(LaneControl::AutoSplit {
        shard_id: 1,
        split_key: b"m".to_vec(),
    })
    .expect("auto split");
    assert_eq!(sz.get_shard(1).unwrap().state, "split");
}

#[test]
fn handle_request_with_bg_offload_returns_offload_for_temp_pin() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _sz, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    // TempPin must return OffloadBg immediately without blocking.
    let step = lane.handle_request_with_bg_offload(
        RpcRequest::TempPin {
            target_hash: b"chunk-abc".to_vec(),
            ttl_ms: 5_000,
            request_id: 42,
        },
        0,
        &[],
    );
    match step {
        LaneStepOutcome::OffloadBg(BgJob::TempPin {
            target_hash,
            ttl_ms,
            reply,
            ..
        }) => {
            assert_eq!(target_hash, b"chunk-abc");
            assert_eq!(ttl_ms, 5_000);
            assert!(reply.is_none());
        }
        other => panic!("expected OffloadBg(TempPin), got {other:?}"),
    }

    // Health returns Done immediately.
    let health = lane.handle_request_with_bg_offload(RpcRequest::Health, 0, &[]);
    assert!(matches!(
        health,
        LaneStepOutcome::Done(RpcResponse::Health { .. })
    ));
}

#[test]
fn prepared_stmt_cache_reuses_and_rebinds_params() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _sz, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    let insert_sql = "INSERT INTO items (id, val) VALUES (?, ?)".to_string();
    for (i, val) in [(1i64, "alpha"), (2, "beta"), (3, "gamma")] {
        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: insert_sql.clone(),
            params: vec![SqlValue::Int(i), SqlValue::Text(val.to_string())],
            route_epoch: 0,
            request_id: (10 + i) as u64,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));
    }

    let select_sql = "SELECT val FROM items WHERE id = ?".to_string();
    for (i, expected) in [(1i64, "alpha"), (3, "gamma"), (2, "beta"), (1, "alpha")] {
        let r = lane.handle_request(RpcRequest::Query {
            shard_id: 1,
            sql: select_sql.clone(),
            params: vec![SqlValue::Int(i)],
            route_epoch: 0,
            cursor: Vec::new(),
            limit: 10,
        });
        match r {
            RpcResponse::Query { rows, .. } => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].values, vec![SqlValue::Text(expected.to_string())]);
            }
            other => panic!("expected Query response, got {other:?}"),
        }
    }

    let st = unsafe { lane.get_mut() };
    let shard = st.open_shards.shards.get(&1).expect("shard 1 open");
    assert!(
        shard.stmt_cache.hits() >= 5,
        "expected >=5 cache hits (2 inserts + 3 selects), got {}",
        shard.stmt_cache.hits()
    );
    assert!(
        shard.stmt_cache.misses() >= 2,
        "expected >=2 cache misses (1 insert + 1 select), got {}",
        shard.stmt_cache.misses()
    );
}

#[test]
fn prepared_stmt_cache_invalidates_on_ddl() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _sz, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let _ = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    let _ = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "INSERT INTO t (id, name) VALUES (?, ?)".to_string(),
        params: vec![SqlValue::Int(1), SqlValue::Text("a".to_string())],
        route_epoch: 0,
        request_id: 2,
    });
    let _ = lane.handle_request(RpcRequest::Query {
        shard_id: 1,
        sql: "SELECT name FROM t WHERE id = ?".to_string(),
        params: vec![SqlValue::Int(1)],
        route_epoch: 0,
        cursor: Vec::new(),
        limit: 10,
    });
    {
        let st = unsafe { lane.get_mut() };
        assert!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len() >= 1);
    }

    // DDL: ALTER TABLE must invalidate the cache.
    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "ALTER TABLE t ADD COLUMN extra INTEGER".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 3,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));
    {
        let st = unsafe { lane.get_mut() };
        assert_eq!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len(), 0);
    }

    // Re-populate cache, then DROP TABLE must also invalidate.
    let _ = lane.handle_request(RpcRequest::Query {
        shard_id: 1,
        sql: "SELECT name FROM t WHERE id = ?".to_string(),
        params: vec![SqlValue::Int(1)],
        route_epoch: 0,
        cursor: Vec::new(),
        limit: 10,
    });
    {
        let st = unsafe { lane.get_mut() };
        assert_eq!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len(), 1);
    }
    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "DROP TABLE t".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 4,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));
    {
        let st = unsafe { lane.get_mut() };
        assert_eq!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len(), 0);
    }
    // Subsequent SELECT against dropped table must fail cleanly.
    let r = lane.handle_request(RpcRequest::Query {
        shard_id: 1,
        sql: "SELECT name FROM t WHERE id = ?".to_string(),
        params: vec![SqlValue::Int(1)],
        route_epoch: 0,
        cursor: Vec::new(),
        limit: 10,
    });
    assert!(matches!(r, RpcResponse::Error(_)));
}

#[test]
fn prepared_stmt_cache_evicts_lru_at_cap() {
    // SAFETY: test runs strictly on this single thread.
    let db = unsafe { LaneDbHandle::open_in_memory() }.expect("open in-memory db");
    let mut cache = PreparedStmtCache::new(PREPARED_STMT_CACHE_CAP);

    for i in 0..(PREPARED_STMT_CACHE_CAP + 20) {
        let sql = format!("SELECT {i}");
        execute_bound_cached(&db, &mut cache, &sql, &[], None).expect("exec select");
        assert!(
            cache.len() <= PREPARED_STMT_CACHE_CAP,
            "cache exceeded cap: {} > {}",
            cache.len(),
            PREPARED_STMT_CACHE_CAP
        );
    }
    assert_eq!(cache.len(), PREPARED_STMT_CACHE_CAP);
    // Oldest entries (0..20) must have been evicted.
    assert!(cache.take("SELECT 0").is_none());
    // Most recent entry must still be present.
    assert!(cache
        .take(&format!("SELECT {}", PREPARED_STMT_CACHE_CAP + 19))
        .is_some());
}

#[test]
fn prepared_stmt_cache_evicts_failing_entry() {
    // SAFETY: test runs strictly on this single thread.
    let db = unsafe { LaneDbHandle::open_in_memory() }.expect("open in-memory db");
    db.execute("CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create table");
    let mut cache = PreparedStmtCache::new(PREPARED_STMT_CACHE_CAP);

    let sql = "INSERT INTO u (id, name) VALUES (?, ?)";
    execute_bound_cached(
        &db,
        &mut cache,
        sql,
        &[SqlValue::Int(1), SqlValue::Text("ok".to_string())],
        None,
    )
    .expect("first insert");
    assert_eq!(cache.len(), 1);

    // Duplicate PK causes constraint error; cached entry must NOT be kept.
    let err = execute_bound_cached(
        &db,
        &mut cache,
        sql,
        &[SqlValue::Int(1), SqlValue::Text("dup".to_string())],
        None,
    );
    assert!(err.is_err());
    assert_eq!(cache.len(), 0);

    // A valid insert afterwards succeeds cleanly (re-prepares fresh stmt).
    execute_bound_cached(
        &db,
        &mut cache,
        sql,
        &[SqlValue::Int(2), SqlValue::Text("second".to_string())],
        None,
    )
    .expect("second insert");
    assert_eq!(cache.len(), 1);
}

#[test]
fn is_likely_ddl_strips_leading_comments() {
    assert!(is_likely_ddl("-- comment\nALTER TABLE t ADD COLUMN c INT"));
    assert!(is_likely_ddl("/* c */ DROP TABLE t"));
    assert!(is_likely_ddl("/* unterminated comment"));
    assert!(is_likely_ddl("/* c1 */ -- c2\nCREATE TABLE t (id INT)"));
    assert!(is_likely_ddl(
        "  \n\t-- leading\n  /* block */ PRAGMA wal_checkpoint"
    ));
    assert!(!is_likely_ddl("/* c */ SELECT 1"));
    assert!(!is_likely_ddl("-- comment\nSELECT * FROM t"));
    assert!(!is_likely_ddl("-- comment only with no newline"));
}

#[test]
fn catch_up_group_ddls_invalidates_stmt_cache() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "INSERT INTO t (id, name) VALUES (?, ?)".to_string(),
        params: vec![SqlValue::Int(1), SqlValue::Text("a".to_string())],
        route_epoch: 0,
        request_id: 2,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));
    {
        let st = unsafe { lane.get_mut() };
        assert!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len() >= 1);
    }

    // Simulate a cross-shard DDL appended to the same table group's DDL history.
    let group_id = s0.get_shard(1).expect("shard 1").group_id;
    let _ = s0.register_table_group(
        &format!("grp-{group_id}"),
        "",
        "ALTER TABLE t ADD COLUMN extra TEXT",
    );
    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get_mut(&1).unwrap();
        shard.group_id = s0.ddl_history().last().expect("ddl history entry").group_id;
        shard
            .catch_up_group_ddls(&s0, None)
            .expect("catch_up_group_ddls");
        assert_eq!(
            shard.stmt_cache.len(),
            0,
            "stmt_cache must be invalidated when catch_up_group_ddls replays DDL"
        );
    }
}

#[test]
fn drop_table_cf_survives_reload_manifest_and_flush_rebase() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store.clone());

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t_cf (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    // Capture a manifest that contains a live SST for a colocated CF (cf_id = 77).
    let cf_id = 77u32;
    let pre_drop_cid = 0x1001u128;
    let mut pre_drop_manifest = LsmManifest::new(4);
    pre_drop_manifest.cf_levels_mut(cf_id, 1)[0].push(SstMeta {
        sst_id: 1,
        chunk_id: pre_drop_cid as u64,
        chunk_id_hi: (pre_drop_cid >> 64) as u64,
        level: 0,
        min_key: b"a".to_vec(),
        max_key: b"z".to_vec(),
        size_bytes: 128,
        num_entries: 1,
        footer_off: 64,
        index_off: 0,
        index_len: 32,
        bloom_off: 32,
        bloom_len: 32,
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: 0,
        pool_id: 0,
    });
    let pre_drop_bytes = pre_drop_manifest.encode();
    let pre_drop_manifest_cid = 0x2001u128;
    store
        .put_chunk(pre_drop_manifest_cid, pre_drop_bytes)
        .expect("put pre-drop manifest");

    {
        let st = unsafe { lane.get_mut() };
        // First publish pre-drop manifest at gen 1 into ShardZero so CAS rebase sees it.
        let rec = st.shard_zero.get_shard(1).expect("shard 1");
        assert!(st
            .shard_zero
            .update_shard_manifest_fenced(
                1,
                st.node_id,
                rec.host_lease_epoch,
                rec.manifest_gen,
                pre_drop_manifest_cid,
                128,
            )
            .expect("publish pre-drop manifest"));

        let shard = st.open_shards.shards.get_mut(&1).expect("shard 1 open");
        shard.uncommitted_dropped_cfs.insert(cf_id);
        shard.uncommitted_ssts.push((
            cf_id,
            SstMeta {
                sst_id: 2,
                chunk_id: 0x1002,
                chunk_id_hi: 0,
                level: 0,
                min_key: b"a".to_vec(),
                max_key: b"z".to_vec(),
                size_bytes: 64,
                num_entries: 1,
                footer_off: 32,
                index_off: 0,
                index_len: 16,
                bloom_off: 16,
                bloom_len: 16,
                clamp_low: None,
                clamp_high: None,
                shared: false,
                tombstone_count: 0,
                pool_id: 0,
            },
        ));

        // 1) apply_reload_manifest with the pre-drop manifest must drop cf_id.
        st.apply_reload_manifest(1, pre_drop_manifest_cid, rec.manifest_gen + 1)
            .expect("apply_reload_manifest");
        let shard = st.open_shards.shards.get(&1).expect("shard 1 open");
        let has_cf = shard
            .db
            .engine
            .with_lsm(|l| l.manifest().cf_levels(cf_id).is_some())
            .unwrap();
        assert!(
            !has_cf,
            "apply_reload_manifest must not resurrect dropped CF"
        );

        // 2) Simulate a concurrent writer bumping ShardZero manifest_gen so
        // flush_shard_with_bytes enters its CAS rebase loop with pre_drop_manifest.
        let pre_drop_cid_2 = 0x2002u128;
        store
            .put_chunk(pre_drop_cid_2, pre_drop_manifest.encode())
            .expect("put pre-drop manifest 2");
        let rec2 = st.shard_zero.get_shard(1).expect("shard 1");
        assert!(st
            .shard_zero
            .update_shard_manifest_fenced(
                1,
                st.node_id,
                rec2.host_lease_epoch,
                rec2.manifest_gen,
                pre_drop_cid_2,
                128,
            )
            .expect("publish pre-drop manifest 2"));
        st.flush_shard_with_bytes(1).expect("flush shard 1");
        let rec_after = s0.get_shard(1).expect("shard 1 after flush");
        let flushed_bytes = store
            .get_chunk(rec_after.manifest_chunk_id)
            .expect("get flushed manifest")
            .expect("manifest exists");
        let flushed_manifest = LsmManifest::decode(&flushed_bytes).expect("decode manifest");
        assert!(
            flushed_manifest.cf_levels(cf_id).is_none(),
            "flushed manifest must not contain dropped CF"
        );
        let shard = st.open_shards.shards.get(&1).expect("shard 1 open");
        assert!(
            shard.uncommitted_dropped_cfs.is_empty(),
            "uncommitted_dropped_cfs must be cleared after flush commits"
        );
    }
}

#[test]
fn exec_sql_on_shard_bound_uses_comment_aware_ddl_detection() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t_ddl (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
        let base_ddl_len = shard.ddl_log.len();

        exec_sql_on_shard_bound(
            shard,
            "-- leading comment\nALTER TABLE t_ddl ADD COLUMN extra TEXT",
            &[],
            false,
            st.max_vm_steps,
        )
        .expect("commented ALTER TABLE");
        assert_eq!(
            shard.ddl_log.len(),
            base_ddl_len + 1,
            "commented ALTER TABLE must stage DDL entry"
        );

        exec_sql_on_shard_bound(
            shard,
            "CREATE\tINDEX idx_t_ddl_name ON t_ddl (name)",
            &[],
            false,
            st.max_vm_steps,
        )
        .expect("tab-separated CREATE INDEX");
        assert_eq!(
            shard.ddl_log.len(),
            base_ddl_len + 2,
            "CREATE\\tINDEX must stage DDL entry"
        );
    }
}

#[test]
fn failing_ddl_leaves_catalog_unchanged() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t_keep (id INTEGER PRIMARY KEY)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
        assert!(shard.catalog.find_table("t_keep").is_some());

        // Duplicate CREATE TABLE fails in SQLite; catalog must still have t_keep only.
        let err = exec_sql_on_shard_bound(
            shard,
            "CREATE TABLE t_keep (id INTEGER PRIMARY KEY)",
            &[],
            true,
            st.max_vm_steps,
        );
        assert!(err.is_err(), "duplicate CREATE TABLE should fail");
        assert!(shard.catalog.find_table("t_keep").is_some());
        assert!(shard.catalog.find_table("t_bad").is_none());

        // Failing DROP TABLE (without IF EXISTS) on missing table leaves catalog intact.
        let err = exec_sql_on_shard_bound(
            shard,
            "DROP TABLE t_does_not_exist",
            &[],
            true,
            st.max_vm_steps,
        );
        assert!(err.is_err(), "DROP TABLE on missing table should fail");
        assert!(shard.catalog.find_table("t_keep").is_some());
    }
}

#[test]
fn handle_ddl_rolls_back_shard_zero_on_locked_shard() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t_lock (id INTEGER PRIMARY KEY)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    let group_id = s0.get_shard(1).expect("shard 1").group_id;
    let group_name = s0
        .table_groups()
        .into_iter()
        .find(|g| g.group_id == group_id)
        .map(|g| g.group_name)
        .unwrap_or_else(|| {
            let g = s0.register_table_group("grp_lock", "", "");
            let st = unsafe { lane.get_mut() };
            st.open_shards.shards.get_mut(&1).expect("shard 1").group_id = g.group_id;
            g.group_name
        });
    let before_history_len = s0.ddl_history().len();
    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
        assert!(shard.lock.try_acquire(), "lock shard 1");
    }

    let r = lane.handle_request(RpcRequest::Ddl {
        group_name,
        ddl_sql: "ALTER TABLE t_lock ADD COLUMN nope INT".to_string(),
        request_id: 2,
    });
    assert!(matches!(r, RpcResponse::Error { .. }));
    assert_eq!(
        s0.ddl_history().len(),
        before_history_len,
        "handle_ddl must roll back shard_zero DDL history when shard is locked"
    );

    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
        shard.lock.release();
    }
}

#[test]
fn drop_parent_with_interleaved_child_fails_cleanly() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE parents (tenant_id INT, id INT, PRIMARY KEY (tenant_id, id))"
            .to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
        exec_sql_on_shard_bound(
            shard,
            "CREATE TABLE children (tenant_id INT, id INT, child_id INT, PRIMARY KEY (tenant_id, id, child_id)) INTERLEAVE IN PARENT parents",
            &[],
            true,
            st.max_vm_steps,
        )
        .expect("create children");
        let parent_cf = shard
            .catalog
            .find_table("parents")
            .expect("parents in catalog")
            .1
            .cf_id;
        shard.uncommitted_ssts.push((
            parent_cf,
            SstMeta {
                sst_id: 999,
                chunk_id: 0x999,
                chunk_id_hi: 0,
                level: 0,
                min_key: b"a".to_vec(),
                max_key: b"z".to_vec(),
                size_bytes: 64,
                num_entries: 1,
                footer_off: 32,
                index_off: 0,
                index_len: 16,
                bloom_off: 16,
                bloom_len: 16,
                clamp_low: None,
                clamp_high: None,
                shared: false,
                tombstone_count: 0,
                pool_id: 0,
            },
        ));
        let prev_dropped = shard.uncommitted_dropped_cfs.clone();
        let prev_sst_ids: Vec<(u32, u64)> = shard
            .uncommitted_ssts
            .iter()
            .map(|(cid, m)| (*cid, m.sst_id))
            .collect();

        let err = exec_sql_on_shard_bound(
            shard,
            "DROP TABLE parents",
            &[],
            true,
            st.max_vm_steps,
        )
        .expect_err("dropping parent with interleaved child must fail");
        assert!(err.contains("interleaved"), "unexpected error: {err}");
        assert!(
            shard.catalog.find_table("parents").is_some(),
            "parents must remain in catalog"
        );
        assert!(
            shard.catalog.find_table("children").is_some(),
            "children must remain in catalog"
        );
        assert_eq!(shard.uncommitted_dropped_cfs, prev_dropped);
        let after_sst_ids: Vec<(u32, u64)> = shard
            .uncommitted_ssts
            .iter()
            .map(|(cid, m)| (*cid, m.sst_id))
            .collect();
        assert_eq!(after_sst_ids, prev_sst_ids);

        let (_cols, rows) = shard
            .db
            .query_rows_with_columns(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='parents'",
            )
            .expect("query sqlite_master");
        assert_eq!(rows.len(), 1, "parents table must remain in SQLite");
    }
}

#[test]
fn create_table_validates_catalog_before_sqlite() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t_seed (id INT PRIMARY KEY)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
        let err = exec_sql_on_shard_bound(
            shard,
            "CREATE TABLE orphan_child (id INT PRIMARY KEY) INTERLEAVE IN PARENT missing_parent",
            &[],
            true,
            st.max_vm_steps,
        )
        .expect_err("CREATE TABLE with missing interleave parent must fail");
        assert!(err.contains("missing_parent"), "unexpected error: {err}");
        assert!(
            shard.catalog.find_table("orphan_child").is_none(),
            "orphan_child must not be in catalog"
        );
        let (_cols, rows) = shard
            .db
            .query_rows_with_columns(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='orphan_child'",
            )
            .expect("query sqlite_master");
        assert!(
            rows.is_empty(),
            "orphan_child must not be created in SQLite when catalog validation fails"
        );
    }
}

#[test]
fn handle_query_rejects_mutating_and_allows_reads() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, _s0, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t_q (id INT PRIMARY KEY, v TEXT)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));
    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "INSERT INTO t_q VALUES (1, 'ok')".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 2,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    let rejected = [
        "INSERT INTO t_q VALUES (2, 'bad')",
        "UPDATE t_q SET v = 'bad' WHERE id = 1",
        "DELETE FROM t_q WHERE id = 1",
        "CREATE TABLE t_bad (id INT)",
        "ALTER TABLE t_q ADD COLUMN x INT",
        "DROP TABLE t_q",
        "REPLACE INTO t_q VALUES (1, 'bad')",
        "VACUUM",
        "ATTACH DATABASE ':memory:' AS a",
        "DETACH DATABASE a",
        "REINDEX",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT sp1",
        "RELEASE sp1",
        "-- leading comment\nINSERT INTO t_q VALUES (3, 'bad')",
        "/* block comment */ UPDATE t_q SET v = 'bad'",
        "SELECT * FROM t_q; DELETE FROM t_q",
        "WITH cte AS (SELECT 2 AS id, 'bad' AS v) INSERT INTO t_q SELECT id, v FROM cte RETURNING id",
        "WITH /* c */ x AS (SELECT 1) DELETE FROM t_q WHERE id = 1",
        "PRAGMA journal_mode = WAL",
        "PRAGMA main.user_version = 7",
        "PRAGMA user_version(7)",
        "PRAGMA optimize",
        "SELECT [a'b]; DELETE FROM t_q; -- '",
        "SELECT `a'b`; DELETE FROM t_q; -- '",
    ];
    for sql in rejected {
        let resp = lane.handle_request(RpcRequest::Query {
            shard_id: 1,
            sql: sql.to_string(),
            params: Vec::new(),
            route_epoch: 0,
            limit: 100,
            cursor: Vec::new(),
        });
        match resp {
            RpcResponse::Error(err) => {
                assert_eq!(
                    err.code,
                    morzedb_proto::ErrorCode::SqlError,
                    "expected SqlError for `{sql}`, got {:?}: {}",
                    err.code,
                    err.message
                );
                assert!(
                    err.message
                        .contains("mutating statements are not allowed in Query; use Exec"),
                    "unexpected error message for `{sql}`: {}",
                    err.message
                );
            }
            other => panic!("expected Query to reject `{sql}`, got {other:?}"),
        }
    }

    // Valid read-only queries must still succeed, including literals/identifiers
    // containing mutating keywords.
    let allowed = [
        "SELECT id, v FROM t_q WHERE id = 1",
        "WITH cte AS (SELECT id, v FROM t_q) SELECT id, v FROM cte",
        "SELECT 'insert' AS \"delete\", v FROM t_q WHERE v = 'ok'",
        "/* comment */ SELECT id FROM t_q",
        "PRAGMA table_info(t_q)",
    ];
    for sql in allowed {
        let resp = lane.handle_request(RpcRequest::Query {
            shard_id: 1,
            sql: sql.to_string(),
            params: Vec::new(),
            route_epoch: 0,
            limit: 100,
            cursor: Vec::new(),
        });
        assert!(
            matches!(resp, RpcResponse::Query { .. }),
            "expected Query to allow `{sql}`, got {resp:?}"
        );
    }
}

#[test]
fn pending_reload_applied_after_exec_and_exec_batch_and_blocks_flush() {
    let store = Arc::new(InMemoryClusterStore::new());
    let (lane, sz, _bg_rx) = make_lane_with_cfg(DbnodeConfig::default(), store);

    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "CREATE TABLE t_rel (id INT PRIMARY KEY)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 1,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));

    {
        let st = unsafe { lane.get_mut() };
        st.flush_shard(1).expect("initial flush");
    }
    let rec = sz.get_shard(1).expect("shard 1 record");

    // 1. Flush refuses while pending_reload is present.
    {
        let st = unsafe { lane.get_mut() };
        st.open_shards.shards.get_mut(&1).unwrap().pending_reload =
            Some((rec.manifest_chunk_id, rec.manifest_gen));
        let err = st
            .flush_shard(1)
            .expect_err("flush_shard must refuse when pending_reload is set");
        assert!(
            err.contains("pending manifest reload"),
            "unexpected flush error: {err}"
        );
    }

    // 2. handle_exec applies pending_reload immediately after releasing lock.
    let r = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        sql: "INSERT INTO t_rel VALUES (1)".to_string(),
        params: Vec::new(),
        route_epoch: 0,
        request_id: 2,
    });
    assert!(matches!(r, RpcResponse::Exec { .. }));
    assert!(
        unsafe { lane.get_mut() }
            .open_shards
            .shards
            .get(&1)
            .unwrap()
            .pending_reload
            .is_none(),
        "pending_reload must be applied after handle_exec releases lock"
    );

    // 3. handle_exec_batch applies pending_reload immediately after releasing lock.
    {
        let st = unsafe { lane.get_mut() };
        st.open_shards.shards.get_mut(&1).unwrap().pending_reload =
            Some((rec.manifest_chunk_id, rec.manifest_gen));
    }
    let r = lane.handle_request(RpcRequest::ExecBatch {
        shard_id: 1,
        route_epoch: 0,
        request_id: 3,
        statements: vec![morzedb_proto::BatchStmt {
            sql: "INSERT INTO t_rel VALUES (2)".to_string(),
            params: Vec::new(),
        }],
    });
    assert!(matches!(r, RpcResponse::ExecBatch { .. }));
    assert!(
        unsafe { lane.get_mut() }
            .open_shards
            .shards
            .get(&1)
            .unwrap()
            .pending_reload
            .is_none(),
        "pending_reload must be applied after handle_exec_batch releases lock"
    );
}
