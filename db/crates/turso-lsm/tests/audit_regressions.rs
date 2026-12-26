use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use morze_lsm::LsmConfig;
use morzedb_turso_lsm::{
    InMemoryChunkStore, InMemoryWalSink, LaneRowEngine, MorzeDbLocal, MorzeRowEngine,
    OverlayEntry, TableBinding, TxnOverlay, WalSink,
};
use turso_core::types::{IOResult, ImmutableRecord};
use turso_core::{BTreeKey, RowStorageEngine, SavepointAction, Value};

fn done<T>(res: IOResult<T>) -> T {
    match res {
        IOResult::Done(v) => v,
        IOResult::IO(_) => panic!("expected synchronous IOResult::Done"),
    }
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
fn nested_savepoints_release_inner_rollback_outer_and_missing_error() {
    let engine = MorzeRowEngine::in_memory();
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(10)], 1).unwrap();

    engine
        .savepoint(SavepointAction::Begin("outer".to_string()))
        .unwrap();
    done(
        cur.insert(&BTreeKey::TableRowId((1, Some(&rec))))
            .unwrap(),
    );

    engine
        .savepoint(SavepointAction::Begin("inner".to_string()))
        .unwrap();
    done(
        cur.insert(&BTreeKey::TableRowId((2, Some(&rec))))
            .unwrap(),
    );
    engine
        .savepoint(SavepointAction::Release("inner".to_string()))
        .unwrap();

    // Rolling back outer must undo both row 1 and the released inner row 2.
    engine
        .savepoint(SavepointAction::RollbackTo("outer".to_string()))
        .unwrap();
    assert_eq!(done(cur.count().unwrap()), 0);

    // Missing savepoint names must return errors.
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

    let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), sink.clone());
    engine.set_pending_flags(0x04);
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(42)], 1).unwrap();
    done(
        cur.insert(&BTreeKey::TableRowId((1, Some(&rec))))
            .unwrap(),
    );

    // First commit fails during WAL append.
    assert!(engine.commit().is_err());
    assert!(sink.frames.lock().unwrap().is_empty());

    // Overlay must still contain row 1 so retry succeeds, and LSM is untouched.
    assert_eq!(done(cur.count().unwrap()), 1);

    // Retry commits both the preserved overlay and pending flags.
    engine.commit().unwrap();
    assert_eq!(sink.frames.lock().unwrap().len(), 1);
    assert_eq!(done(cur.count().unwrap()), 1);

    // Clear via rollback when a subsequent failure occurs.
    sink.fail.store(true, Ordering::SeqCst);
    done(
        cur.insert(&BTreeKey::TableRowId((2, Some(&rec))))
            .unwrap(),
    );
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
    // Multi-row insert where the second row violates UNIQUE on `code`.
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
fn drop_cf_inside_savepoint_rollback_restores_dropped_and_entries() {
    let mut ov = TxnOverlay::new();
    ov.put(5, b"k1".to_vec(), b"v1".to_vec());
    ov.begin_savepoint("sp".to_string());
    ov.drop_cf(5);
    assert!(ov.is_cf_dropped(5));
    assert!(ov.get(5, b"k1").is_none());

    assert!(ov.rollback_to_savepoint("sp"));
    assert!(!ov.is_cf_dropped(5));
    assert_eq!(ov.get(5, b"k1"), Some(&OverlayEntry::Put(b"v1".to_vec())));
}

#[test]
fn order_by_desc_on_secondary_index() {
    let db = MorzeDbLocal::open_in_memory().unwrap();
    db.execute("CREATE TABLE scores (id INTEGER PRIMARY KEY, player TEXT NOT NULL, pts INTEGER NOT NULL);")
        .unwrap();
    db.execute("CREATE INDEX idx_scores_pts ON scores(pts);")
        .unwrap();
    db.execute(
        "INSERT INTO scores VALUES (1, 'a', 30), (2, 'b', 10), (3, 'c', 50), (4, 'd', 20);",
    )
    .unwrap();

    let desc = db
        .query_rows("SELECT pts, player FROM scores ORDER BY pts DESC;")
        .unwrap();
    assert_eq!(
        desc.iter().map(|r| int_val(&r[0])).collect::<Vec<_>>(),
        vec![50, 30, 20, 10]
    );
    assert_eq!(
        desc.iter().map(|r| text_val(&r[1])).collect::<Vec<_>>(),
        vec!["c", "a", "d", "b"]
    );
}

#[test]
fn table_binding_and_clear_table_reject_invalid_inputs() {
    assert!(TableBinding::default_for_root_page(-1, false, true).is_err());
    assert!(TableBinding::default_for_root_page(u16::MAX as i64 + 1, false, true).is_err());
    assert!(TableBinding::default_for_root_page(2, false, true).is_ok());

    let engine = MorzeRowEngine::in_memory();
    assert!(engine.clear_table(99).is_err());
}

#[test]
fn concurrent_commit_and_insert_never_loses_writes() {
    let engine = Arc::new(MorzeRowEngine::in_memory());
    let total = 200i64;

    let writer_engine = engine.clone();
    let writer = std::thread::spawn(move || {
        let mut cur = writer_engine.open_cursor(2, false, true, 1, true).unwrap();
        for i in 1..=total {
            let rec = ImmutableRecord::from_values(&[Value::from_i64(i * 10)], 1).unwrap();
            done(
                cur.insert(&BTreeKey::TableRowId((i, Some(&rec))))
                    .unwrap(),
            );
            if i % 5 == 0 {
                std::thread::yield_now();
            }
        }
    });

    let committer_engine = engine.clone();
    let committer = std::thread::spawn(move || {
        for _ in 0..total {
            committer_engine.commit().unwrap();
            std::thread::yield_now();
        }
    });

    writer.join().unwrap();
    committer.join().unwrap();
    engine.commit().unwrap();

    let mut cur = engine.open_cursor(2, false, false, 1, true).unwrap();
    assert_eq!(done(cur.count().unwrap()), total as usize);
}

#[test]
fn set_root_page_refreshes_binding_prefix_and_clears_current() {
    let engine = MorzeRowEngine::in_memory();
    let mut c2 = engine.open_cursor(2, false, true, 1, true).unwrap();
    let mut c3 = engine.open_cursor(3, false, true, 1, true).unwrap();

    let r2 = ImmutableRecord::from_values(&[Value::from_i64(200)], 1).unwrap();
    let r3 = ImmutableRecord::from_values(&[Value::from_i64(300)], 1).unwrap();
    done(c2.insert(&BTreeKey::TableRowId((1, Some(&r2)))).unwrap());
    done(c3.insert(&BTreeKey::TableRowId((1, Some(&r3)))).unwrap());
    engine.commit().unwrap();

    assert_eq!(done(c2.rowid().unwrap()), Some(1));
    assert!(c2.has_record());

    // Switching root page must clear current position and switch prefix.
    c2.set_root_page(3);
    assert_eq!(c2.root_page(), 3);
    assert_eq!(done(c2.rowid().unwrap()), None);
    assert!(!c2.has_record());

    done(c2.rewind().unwrap());
    let rec = done(c2.record().unwrap()).expect("row on root_page 3");
    let vals = rec.get_values().unwrap();
    assert!(matches!(
        vals.first(),
        Some(turso_core::ValueRef::Numeric(turso_core::Numeric::Integer(300)))
    ));
}

#[test]
fn user_savepoint_named_stmt_does_not_collide_with_internal_stmt_savepoint() {
    let db = MorzeDbLocal::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL);")
        .unwrap();

    db.execute("BEGIN;").unwrap();
    db.execute("SAVEPOINT __stmt__;").unwrap();
    db.execute("INSERT INTO t VALUES (1, 'a');").unwrap();
    // Aborted statement uses internal BeginStmt/RollbackStmt/ReleaseStmt.
    assert!(db.execute("INSERT INTO t VALUES (2, 'b'), (3, 'a');").is_err());
    // User savepoint `__stmt__` must still exist and be releasable.
    db.execute("RELEASE SAVEPOINT __stmt__;").unwrap();
    db.execute("COMMIT;").unwrap();

    let rows = db.query_rows("SELECT id, code FROM t ORDER BY id ASC;").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(int_val(&rows[0][0]), 1);
    assert_eq!(text_val(&rows[0][1]), "a");
}

#[test]
fn set_root_page_invalid_leaves_cursor_unchanged() {
    let engine = MorzeRowEngine::in_memory();
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(777)], 1).unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());
    engine.commit().unwrap();

    // Invalid root page (negative and > u16::MAX) must fail without desyncing cursor state.
    cur.set_root_page(-1);
    assert_eq!(cur.root_page(), 2);
    assert_eq!(done(cur.rowid().unwrap()), Some(1));
    assert!(cur.has_record());

    cur.set_root_page(u16::MAX as i64 + 1);
    assert_eq!(cur.root_page(), 2);
    assert_eq!(done(cur.rowid().unwrap()), Some(1));
    assert!(cur.has_record());
}

#[test]
fn cross_cursor_mutation_epoch_invalidates_prefetch() {
    let engine = MorzeRowEngine::in_memory();
    let mut c_a = engine.open_cursor(2, false, true, 1, true).unwrap();
    let mut c_b = engine.open_cursor(2, false, true, 1, true).unwrap();

    for i in 1i64..=10 {
        let rec = ImmutableRecord::from_values(&[Value::from_i64(i)], 1).unwrap();
        done(c_a.insert(&BTreeKey::TableRowId((i, Some(&rec)))).unwrap());
    }
    engine.commit().unwrap();

    // Cursor A rewinds and prefetches rows 1..=10.
    done(c_a.rewind().unwrap());
    assert_eq!(done(c_a.rowid().unwrap()), Some(1));

    // Cursor B deletes row 2 via a savepoint; Cursor A must see the deletion.
    engine
        .savepoint(SavepointAction::Begin("sp1".to_string()))
        .unwrap();
    let res = done(
        c_b.seek(
            turso_core::types::SeekKey::TableRowId(2),
            turso_core::types::SeekOp::GE { eq_only: true },
        )
        .unwrap(),
    );
    assert!(matches!(res, turso_core::types::SeekResult::Found));
    done(c_b.delete().unwrap());

    done(c_a.next().unwrap());
    assert_eq!(done(c_a.rowid().unwrap()), Some(3));

    // Rolling back sp1 restores row 2; after Cursor A re-positions at 1 and
    // steps forward, it must see row 2 again.
    engine
        .savepoint(SavepointAction::RollbackTo("sp1".to_string()))
        .unwrap();
    done(
        c_a.seek(
            turso_core::types::SeekKey::TableRowId(1),
            turso_core::types::SeekOp::GE { eq_only: true },
        )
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

    // Set stale pending_rows_affected with empty overlay, zero flags, zero request_id.
    engine.set_pending_commit_meta(0, 99);
    engine.commit().unwrap();
    assert!(wal.snapshot_frames().is_empty());

    // Next real commit must record rows_affected == 0, not the stale 99.
    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(1)], 1).unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());
    engine.commit().unwrap();

    let frames = wal.snapshot_frames();
    assert_eq!(frames.len(), 1);
    let batch = morzedb_turso_lsm::decode_batch(&frames[0]).unwrap();
    assert_eq!(batch.rows_affected, 0);
}

#[test]
#[should_panic(expected = "LaneRowEngine re-entrant access on same lane")]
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
    // SAFETY: This test keeps `engine` and `cur` strictly on this thread.
    let engine = Arc::new(unsafe {
        LaneRowEngine::new(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            sink.clone(),
        )
    });
    *sink.engine.lock().unwrap() = Some(engine.clone());

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(1)], 1).unwrap();
    done(cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap());
    let _ = engine.commit();
}
