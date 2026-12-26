use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use morze_lsm::LsmConfig;
use morzedb_turso_lsm::{
    InMemoryChunkStore, MorzeDbLocal, MorzeRowEngine, OverlayEntry, TableBinding, TxnOverlay,
    WalSink,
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
    cur.insert(&BTreeKey::TableRowId((1, Some(&rec))))
        .unwrap();

    engine
        .savepoint(SavepointAction::Begin("inner".to_string()))
        .unwrap();
    cur.insert(&BTreeKey::TableRowId((2, Some(&rec))))
        .unwrap();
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
    cur.insert(&BTreeKey::TableRowId((1, Some(&rec))))
        .unwrap();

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
    cur.insert(&BTreeKey::TableRowId((2, Some(&rec))))
        .unwrap();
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
