use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest};
use morzedb_turso_lsm::{
    decode_batch, encode_batch, materialize_cleared_prefixes_into_lsm, InMemoryChunkStore,
    InMemoryWalSink, KeyLayout, LaneRowEngine, MorzeDbLocal, MorzeRowEngine, OverlayEntry,
    SstChunkStore, TableBinding, TxnOverlay, WalBatch, WalOp, WalSink, RESP_EXEC,
};
use turso_core::types::{IOResult, ImmutableRecord, SeekKey, SeekOp, SeekResult};
use turso_core::{BTreeKey, RowStorageEngine, SavepointAction, Value};

fn done<T>(res: IOResult<T>) -> T {
    match res {
        IOResult::Done(v) => v,
        IOResult::IO(_) => panic!("expected synchronous IOResult::Done"),
    }
}

fn new_engine_with_root(root_page: i64) -> MorzeRowEngine {
    let engine = MorzeRowEngine::in_memory();
    engine.register_binding(
        root_page,
        TableBinding::default_for_root_page(root_page, false, true).unwrap(),
    );
    engine
}

#[derive(Default)]
struct FailOnceWalSink {
    fail: AtomicBool,
    frames: Mutex<Vec<Vec<u8>>>,
}

impl WalSink for FailOnceWalSink {
    fn append(&self, frame: &[u8]) -> Result<(), String> {
        if self.fail.swap(false, Ordering::SeqCst) {
            return Err("injected WAL append failure".to_string());
        }
        self.frames.lock().unwrap().push(frame.to_vec());
        Ok(())
    }
}

fn int_val(v: &Value) -> i64 {
    match v {
        Value::Numeric(turso_core::Numeric::Integer(i)) => *i,
        other => panic!("expected int, got {other:?}"),
    }
}

fn text_val(v: &Value) -> &str {
    match v {
        Value::Text(t) => t.as_str(),
        other => panic!("expected text, got {other:?}"),
    }
}

#[test]
fn unregistered_root_page_fails_closed() {
    let engine = MorzeRowEngine::in_memory();
    let err = match engine.open_cursor(42, false, true, 1, true) {
        Ok(_) => panic!("unregistered root_page must fail closed"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("unregistered root_page 42"),
        "unexpected error: {err}"
    );

    // SAFETY: Strictly single-threaded test.
    let lane = unsafe { LaneRowEngine::in_memory() };
    let lane_err = match lane.open_cursor(99, false, true, 1, true) {
        Ok(_) => panic!("unregistered root_page must fail closed on LaneRowEngine"),
        Err(e) => e,
    };
    assert!(
        lane_err.to_string().contains("unregistered root_page 99"),
        "unexpected error: {lane_err}"
    );
}

#[test]
fn clear_table_uses_drop_cf_for_exclusive_cf_and_clear_prefix_for_shared_cf() {
    // Exclusive non-zero CF -> single WalOp::DropCf, zero per-row tombstones.
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store, wal.clone());
    engine.register_binding(
        10,
        TableBinding {
            cf_id: 5,
            key_prefix: Vec::new(),
            table_id: 1,
            is_index: false,
            has_rowid: true,
            key_specs: Vec::new(),
            col_types: Vec::new(),
            key_layout: KeyLayout::Prefixed,
        },
    );
    let mut cur = engine.open_cursor(10, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(1)], 1).unwrap();
    for i in 1i64..=100 {
        done(cur.insert(&BTreeKey::TableRowId((i, Some(&rec)))).unwrap());
    }
    engine.commit().unwrap();
    assert_eq!(done(cur.count().unwrap()), 100);

    engine.clear_table(10).unwrap();
    engine.commit().unwrap();
    assert_eq!(done(cur.count().unwrap()), 0);

    let frames = wal.snapshot_frames();
    let clear_batch = decode_batch(frames.last().unwrap()).unwrap();
    assert_eq!(clear_batch.ops, vec![WalOp::DropCf { cf_id: 5 }]);

    // Shared CF 0 -> single WalOp::ClearPrefix, preserving sibling table rows.
    engine.register_binding(
        2,
        TableBinding {
            cf_id: 0,
            key_prefix: Vec::new(),
            table_id: 2,
            is_index: false,
            has_rowid: true,
            key_specs: Vec::new(),
            col_types: Vec::new(),
            key_layout: KeyLayout::Prefixed,
        },
    );
    engine.register_binding(
        3,
        TableBinding {
            cf_id: 0,
            key_prefix: Vec::new(),
            table_id: 3,
            is_index: false,
            has_rowid: true,
            key_specs: Vec::new(),
            col_types: Vec::new(),
            key_layout: KeyLayout::Prefixed,
        },
    );
    let mut c2 = engine.open_cursor(2, false, true, 1, true).unwrap();
    let mut c3 = engine.open_cursor(3, false, true, 1, true).unwrap();
    for i in 1i64..=50 {
        done(c2.insert(&BTreeKey::TableRowId((i, Some(&rec)))).unwrap());
        done(c3.insert(&BTreeKey::TableRowId((i, Some(&rec)))).unwrap());
    }
    engine.commit().unwrap();

    engine.clear_table(2).unwrap();
    engine.commit().unwrap();
    assert_eq!(done(c2.count().unwrap()), 0);
    assert_eq!(done(c3.count().unwrap()), 50);

    let frames = wal.snapshot_frames();
    let shared_batch = decode_batch(frames.last().unwrap()).unwrap();
    assert_eq!(
        shared_batch.ops,
        vec![WalOp::ClearPrefix {
            cf_id: 0,
            prefix: 2u16.to_be_bytes().to_vec(),
        }]
    );

    // Re-inserting into cleared table in shared CF must be visible.
    done(c2.insert(&BTreeKey::TableRowId((99, Some(&rec)))).unwrap());
    engine.commit().unwrap();
    assert_eq!(done(c2.count().unwrap()), 1);
    assert!(matches!(
        done(
            c2.seek(SeekKey::TableRowId(99), SeekOp::GE { eq_only: true })
                .unwrap()
        ),
        SeekResult::Found
    ));
}

#[test]
fn overlay_enforces_max_tx_bytes_cap() {
    let mut ov = TxnOverlay::with_max_tx_bytes(32);
    ov.try_put(0, b"k1".to_vec(), vec![0u8; 16]).unwrap();
    assert_eq!(ov.approx_bytes(), 18);
    let err = ov.try_put(0, b"k2".to_vec(), vec![0u8; 20]).unwrap_err();
    assert!(err.to_string().contains("byte limit exceeded"));
    assert_eq!(ov.approx_bytes(), 18);
    assert!(ov.get(0, b"k2").is_none());

    // Overwriting k1 with smaller value fits.
    ov.try_put(0, b"k1".to_vec(), vec![1u8; 8]).unwrap();
    assert_eq!(ov.approx_bytes(), 10);

    // Engine-level cap propagates through cursor insert.
    let engine = new_engine_with_root(2);
    engine.set_max_tx_bytes(24);
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let big = ImmutableRecord::from_values(&[Value::Blob(vec![0xaa; 64])], 1).unwrap();
    let res = cur.insert(&BTreeKey::TableRowId((1, Some(&big))));
    assert!(res.is_err());
    assert_eq!(done(cur.count().unwrap()), 0);
}

#[test]
fn nested_savepoints_release_inner_rollback_outer_and_missing_error() {
    let engine = new_engine_with_root(2);
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(10)], 1).unwrap();

    engine
        .savepoint(SavepointAction::Begin("outer".to_string()))
        .unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());

    engine
        .savepoint(SavepointAction::Begin("inner".to_string()))
        .unwrap();
    done(cur.insert(&BTreeKey::TableRowId((2, Some(&rec)))).unwrap());
    engine
        .savepoint(SavepointAction::Release("inner".to_string()))
        .unwrap();

    engine
        .savepoint(SavepointAction::RollbackTo("outer".to_string()))
        .unwrap();
    assert_eq!(done(cur.count().unwrap()), 0);

    assert!(engine
        .savepoint(SavepointAction::Release("missing".to_string()))
        .is_err());
    assert!(engine
        .savepoint(SavepointAction::RollbackTo("missing".to_string()))
        .is_err());
}

#[test]
fn wal_append_failure_is_non_destructive_and_retryable() {
    let store = Arc::new(InMemoryChunkStore::new());
    let sink = Arc::new(FailOnceWalSink::default());
    sink.fail.store(true, Ordering::SeqCst);

    let engine = MorzeRowEngine::new(LsmConfig::default(), store, sink.clone());
    engine.register_binding(2, TableBinding::default_for_root_page(2, false, true).unwrap());
    engine.set_pending_flags(0x04);
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(42)], 1).unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());

    assert!(engine.commit().is_err());
    assert!(sink.frames.lock().unwrap().is_empty());
    assert_eq!(done(cur.count().unwrap()), 1);

    engine.commit().unwrap();
    assert_eq!(sink.frames.lock().unwrap().len(), 1);
    assert_eq!(done(cur.count().unwrap()), 1);

    sink.fail.store(true, Ordering::SeqCst);
    done(cur.insert(&BTreeKey::TableRowId((2, Some(&rec)))).unwrap());
    assert!(engine.commit().is_err());
    engine.rollback().unwrap();
    assert_eq!(done(cur.count().unwrap()), 1);
}

#[test]
fn aborted_statement_inside_explicit_txn_keeps_earlier_writes() {
    let db = MorzeDbLocal::open_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL);")
        .unwrap();

    db.execute("BEGIN;").unwrap();
    db.execute("INSERT INTO items VALUES (1, 'a');").unwrap();
    let err = db.execute("INSERT INTO items VALUES (2, 'b'), (3, 'a');");
    assert!(err.is_err(), "expected UNIQUE constraint failure");
    db.execute("COMMIT;").unwrap();

    let rows = db
        .query_rows("SELECT id, code FROM items ORDER BY id ASC;")
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(int_val(&rows[0][0]), 1);
    assert_eq!(text_val(&rows[0][1]), "a");
}

#[test]
fn drop_cf_and_clear_prefix_inside_savepoint_rollback_restores_state() {
    let mut ov = TxnOverlay::new();
    ov.put(7, b"k".to_vec(), b"v".to_vec());
    ov.begin_savepoint("sp".to_string());
    ov.drop_cf(7);
    assert!(ov.is_cf_dropped(7));
    assert!(ov.get(7, b"k").is_none());
    assert!(ov.rollback_to_savepoint("sp"));
    assert!(!ov.is_cf_dropped(7));
    assert_eq!(ov.get(7, b"k"), Some(&OverlayEntry::Put(b"v".to_vec())));

    ov.clear_prefix(7, b"k".to_vec());
    assert!(ov.is_key_prefix_cleared(7, b"k"));
    assert!(ov.get(7, b"k").is_none());
    assert!(ov.rollback_to_savepoint("sp"));
    assert!(!ov.is_key_prefix_cleared(7, b"k"));
    assert_eq!(ov.get(7, b"k"), Some(&OverlayEntry::Put(b"v".to_vec())));
}

#[test]
fn order_by_desc_on_secondary_index() {
    let db = MorzeDbLocal::open_in_memory().unwrap();
    db.execute("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL);")
        .unwrap();
    db.execute("CREATE INDEX idx_scores_score ON scores(score);")
        .unwrap();
    db.execute("INSERT INTO scores VALUES (1, 10), (2, 50), (3, 30), (4, 20), (5, 40);")
        .unwrap();
    let rows = db
        .query_rows("SELECT id, score FROM scores ORDER BY score DESC;")
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| int_val(&r[1])).collect::<Vec<_>>(),
        vec![50, 40, 30, 20, 10]
    );
}

#[test]
fn set_root_page_refreshes_binding_prefix_and_invalid_leaves_cursor_unchanged() {
    let engine = new_engine_with_root(2);
    engine.register_binding(3, TableBinding::default_for_root_page(3, false, true).unwrap());
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(777)], 1).unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());
    engine.commit().unwrap();

    cur.set_root_page(-1);
    assert_eq!(cur.root_page(), 2);
    assert_eq!(done(cur.rowid().unwrap()), Some(1));
    assert!(cur.has_record());

    cur.set_root_page(u16::MAX as i64 + 1);
    assert_eq!(cur.root_page(), 2);
    assert_eq!(done(cur.rowid().unwrap()), Some(1));

    cur.set_root_page(3);
    assert_eq!(cur.root_page(), 3);
    assert_eq!(done(cur.count().unwrap()), 0);
}

#[test]
fn user_savepoint_named_stmt_does_not_collide_with_internal_stmt_savepoint() {
    let db = MorzeDbLocal::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL);")
        .unwrap();
    db.execute("BEGIN;").unwrap();
    db.execute("SAVEPOINT __stmt__;").unwrap();
    db.execute("INSERT INTO t VALUES (1, 'a');").unwrap();
    let err = db.execute("INSERT INTO t VALUES (2, 'b'), (3, 'a');");
    assert!(err.is_err());
    db.execute("RELEASE SAVEPOINT __stmt__;").unwrap();
    db.execute("COMMIT;").unwrap();

    let rows = db.query_rows("SELECT id, code FROM t ORDER BY id ASC;").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(int_val(&rows[0][0]), 1);
    assert_eq!(text_val(&rows[0][1]), "a");
}

#[test]
fn cross_cursor_mutation_epoch_invalidates_prefetch() {
    let engine = new_engine_with_root(2);
    let mut c_a = engine.open_cursor(2, false, true, 1, true).unwrap();
    let mut c_b = engine.open_cursor(2, false, true, 1, true).unwrap();

    for i in 1i64..=10 {
        let rec = ImmutableRecord::from_values(&[Value::from_i64(i)], 1).unwrap();
        done(c_a.insert(&BTreeKey::TableRowId((i, Some(&rec)))).unwrap());
    }
    engine.commit().unwrap();

    done(c_a.rewind().unwrap());
    assert_eq!(done(c_a.rowid().unwrap()), Some(1));

    engine
        .savepoint(SavepointAction::Begin("sp1".to_string()))
        .unwrap();
    let res = done(
        c_b.seek(SeekKey::TableRowId(2), SeekOp::GE { eq_only: true })
            .unwrap(),
    );
    assert!(matches!(res, SeekResult::Found));
    done(c_b.delete().unwrap());

    done(c_a.next().unwrap());
    assert_eq!(done(c_a.rowid().unwrap()), Some(3));

    engine
        .savepoint(SavepointAction::RollbackTo("sp1".to_string()))
        .unwrap();
    done(
        c_a.seek(SeekKey::TableRowId(1), SeekOp::GE { eq_only: true })
            .unwrap(),
    );
    done(c_a.next().unwrap());
    assert_eq!(done(c_a.rowid().unwrap()), Some(2));
}

#[test]
fn stale_pending_rows_affected_cleared_on_noop_commit() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store, wal.clone());
    engine.register_binding(2, TableBinding::default_for_root_page(2, false, true).unwrap());

    engine.set_pending_commit_meta(7, 0, 99);
    engine.commit().unwrap();
    assert!(wal.snapshot_frames().is_empty());

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(1)], 1).unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());
    engine.commit().unwrap();

    let frames = wal.snapshot_frames();
    assert_eq!(frames.len(), 1);
    let batch = decode_batch(&frames[0]).unwrap();
    assert_eq!(batch.client_instance_id, 0);
    assert_eq!(batch.rows_affected, 0);
}

#[test]
#[should_panic(expected = "re-entrant")]
fn lane_row_engine_panics_on_reentrant_access() {
    struct ReentrantWalSink {
        engine: Mutex<Option<Arc<LaneRowEngine>>>,
    }

    impl WalSink for ReentrantWalSink {
        fn append(&self, _frame: &[u8]) -> Result<(), String> {
            if let Some(engine) = self.engine.lock().unwrap().clone() {
                let _ = engine.manifest_bytes();
            }
            Ok(())
        }
    }

    let sink = Arc::new(ReentrantWalSink {
        engine: Mutex::new(None),
    });
    // SAFETY: Strictly single-threaded test.
    let engine = Arc::new(unsafe {
        LaneRowEngine::new(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            sink.clone(),
        )
    });
    engine.register_binding(2, TableBinding::default_for_root_page(2, false, true).unwrap());
    *sink.engine.lock().unwrap() = Some(engine.clone());

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(1)], 1).unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());
    let _ = engine.commit();
}

#[test]
fn clear_prefix_materializes_tombstones_and_preserves_live_and_concurrent_clear() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    // SAFETY: Strictly single-threaded test.
    let engine = unsafe { LaneRowEngine::new(LsmConfig::default(), store.clone(), wal.clone()) };
    let binding = TableBinding::default_for_root_page(2, false, true).unwrap();
    engine.register_binding(2, binding.clone());
    let prefix = binding.full_prefix();

    // Seed keys 1, 2, 3 and flush them into L0 SST 1.
    let k1 = [prefix.as_slice(), b"a"].concat();
    let k2 = [prefix.as_slice(), b"b"].concat();
    let k3 = [prefix.as_slice(), b"c"].concat();
    engine
        .with_lsm_mut(|lsm| {
            lsm.put_cf(0, k1.clone(), b"v1".to_vec(), 1);
            lsm.put_cf(0, k2.clone(), b"v2".to_vec(), 1);
            lsm.put_cf(0, k3.clone(), b"v3".to_vec(), 1);
            lsm.freeze_memtable_cf(0);
            let (meta, bytes) = lsm.build_l0_sst_cf(0, 100, 0).expect("build sst");
            store.put_chunk(meta.chunk_id_128(), bytes).expect("put");
            lsm.commit_flush_cf(0, meta, 1);
        })
        .unwrap();

    // Clear table 2, re-insert k2, and commit.
    engine.clear_table(2).unwrap();
    engine.stage_system_put(0, k2.clone(), b"v2-new".to_vec()).unwrap();
    engine.commit().unwrap();
    assert!(engine.has_cleared_prefixes().unwrap());

    let snap1 = engine.snapshot_cleared_prefixes().unwrap();
    let gen1 = snap1.entries[&0][&prefix].0;
    assert!(gen1 > 0);
    assert!(snap1.entries[&0][&prefix].1.contains(&k2));

    // Materialize tombstones off-engine against the flushed manifest + store.
    let base_manifest = LsmManifest::decode(&engine.manifest_bytes().unwrap()).unwrap();
    let mut tmp_lsm = LsmEngine::open(LsmConfig::default(), base_manifest);
    let touched = materialize_cleared_prefixes_into_lsm(&mut tmp_lsm, store.as_ref(), &snap1, 2)
        .expect("materialize tombstones");
    assert_eq!(touched, vec![0]);
    tmp_lsm.freeze_memtable_cf(0);
    let (tmeta, tbytes) = tmp_lsm.build_l0_sst_cf(0, 101, 0).expect("tomb sst");
    store.put_chunk(tmeta.chunk_id_128(), tbytes).expect("put tomb");
    let new_manifest = tmp_lsm.commit_flush_cf(0, tmeta, 2);

    // Concurrent newer ClearPrefix arrives while flush is in flight.
    engine.clear_table(2).unwrap();
    engine.commit().unwrap();
    let snap2 = engine.snapshot_cleared_prefixes().unwrap();
    let gen2 = snap2.entries[&0][&prefix].0;
    assert!(gen2 > gen1);

    // Pruning snap1 must preserve snap2's newer generation.
    engine.prune_flushed_cleared_prefixes(&snap1).unwrap();
    assert!(engine.has_cleared_prefixes().unwrap());
    assert_eq!(
        engine.snapshot_cleared_prefixes().unwrap().entries[&0][&prefix].0,
        gen2
    );

    // Pruning snap2 removes the mask completely.
    engine.prune_flushed_cleared_prefixes(&snap2).unwrap();
    assert!(!engine.has_cleared_prefixes().unwrap());

    // Reopening from the committed manifest WITHOUT WAL sees only live k2, never k1/k3.
    let mut reopened = LsmEngine::open(LsmConfig::default(), new_manifest);
    assert_eq!(
        morzedb_turso_lsm::drive_get_cf(&mut reopened, 0, &k1, store.as_ref()).unwrap(),
        None
    );
    assert_eq!(
        morzedb_turso_lsm::drive_get_cf(&mut reopened, 0, &k3, store.as_ref()).unwrap(),
        None
    );
    assert_eq!(
        morzedb_turso_lsm::drive_get_cf(&mut reopened, 0, &k2, store.as_ref()).unwrap(),
        Some(b"v2".to_vec()),
        "live key k2 must not be tombstoned"
    );
}

#[test]
fn clear_prefix_replayed_wal_bumps_generation() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    // SAFETY: Strictly single-threaded test.
    let engine = unsafe { LaneRowEngine::new(LsmConfig::default(), store, wal) };
    let prefix = b"\x00\x02".to_vec();

    let f1 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 1,
        request_id: 1,
        tx_seq: 1,
        rows_affected: 0,
        ops: vec![WalOp::ClearPrefix {
            cf_id: 0,
            prefix: prefix.clone(),
        }],
    })
    .unwrap();
    let f2 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 1,
        request_id: 2,
        tx_seq: 2,
        rows_affected: 1,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"\x00\x02live".to_vec(),
            val: b"ok".to_vec(),
        }],
    })
    .unwrap();
    engine.replay_wal(&[&f1, &f2], 0, false).unwrap();
    let snap1 = engine.snapshot_cleared_prefixes().unwrap();
    let g1 = snap1.entries[&0][&prefix].0;
    assert!(g1 > 0);
    assert!(snap1.entries[&0][&prefix].1.contains(b"\x00\x02live".as_slice()));

    let f3 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 1,
        request_id: 3,
        tx_seq: 3,
        rows_affected: 0,
        ops: vec![WalOp::ClearPrefix {
            cf_id: 0,
            prefix: prefix.clone(),
        }],
    })
    .unwrap();
    engine.replay_wal(&[&f3], 0, false).unwrap();
    let snap2 = engine.snapshot_cleared_prefixes().unwrap();
    let g2 = snap2.entries[&0][&prefix].0;
    assert!(g2 > g1, "replayed ClearPrefix must bump generation");
    assert!(snap2.entries[&0][&prefix].1.is_empty());
}
