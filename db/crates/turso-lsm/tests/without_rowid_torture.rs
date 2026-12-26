use morzedb_turso_lsm::MorzeDbLocal;
use turso_core::{DatabaseOpts, Value};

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
fn without_rowid_insert_range_desc_savepoint_and_wal_replay() {
    let opts = DatabaseOpts::default().with_without_rowid(true);
    let db = MorzeDbLocal::open_in_memory_with_opts(opts).expect("open with without_rowid");

    db.execute(
        "CREATE TABLE kv (tenant TEXT NOT NULL, id INTEGER NOT NULL, val TEXT NOT NULL, PRIMARY KEY (tenant, id)) WITHOUT ROWID;",
    )
    .expect("create without rowid table");

    // Bulk INSERT across two tenants.
    for id in 1..=60 {
        let tenant = if id % 2 == 0 { "a" } else { "b" };
        db.execute(&format!(
            "INSERT INTO kv VALUES ('{tenant}', {id}, 'v{id}');"
        ))
        .expect("insert");
    }

    // Point lookup.
    let pt = db
        .query_rows("SELECT val FROM kv WHERE tenant = 'a' AND id = 10;")
        .expect("point lookup");
    assert_eq!(pt.len(), 1);
    assert_eq!(text_val(&pt[0][0]), "v10");

    // Range scan.
    let range = db
        .query_rows("SELECT id FROM kv WHERE tenant = 'a' AND id BETWEEN 10 AND 20 ORDER BY id ASC;")
        .expect("range scan");
    assert_eq!(
        range.iter().map(|r| int_val(&r[0])).collect::<Vec<_>>(),
        vec![10, 12, 14, 16, 18, 20]
    );

    // ORDER BY DESC.
    let desc = db
        .query_rows("SELECT tenant, id FROM kv WHERE tenant = 'a' AND id <= 10 ORDER BY tenant DESC, id DESC;")
        .expect("order desc");
    assert_eq!(
        desc.iter().map(|r| int_val(&r[1])).collect::<Vec<_>>(),
        vec![10, 8, 6, 4, 2]
    );

    // Turso 0.8.4 currently rejects UPDATE, DELETE, and UPSERT on WITHOUT ROWID.
    assert!(db
        .execute("UPDATE kv SET val = 'x' WHERE tenant = 'a' AND id = 10;")
        .is_err());
    assert!(db
        .execute("DELETE FROM kv WHERE tenant = 'b' AND id <= 11;")
        .is_err());
    assert!(db
        .execute(
            "INSERT INTO kv VALUES ('a', 10, 'y') ON CONFLICT(tenant, id) DO UPDATE SET val = excluded.val;",
        )
        .is_err());

    // Savepoint rollback & commit.
    db.execute("BEGIN;").expect("begin");
    db.execute("INSERT INTO kv VALUES ('c', 1, 'keep');")
        .expect("insert keep");
    db.execute("SAVEPOINT s1;").expect("savepoint s1");
    db.execute("INSERT INTO kv VALUES ('c', 2, 'discard');")
        .expect("insert discard");
    db.execute("ROLLBACK TO s1;").expect("rollback to s1");
    db.execute("RELEASE s1;").expect("release s1");
    db.execute("COMMIT;").expect("commit");

    let tenant_c = db
        .query_rows("SELECT id, val FROM kv WHERE tenant = 'c' ORDER BY id ASC;")
        .expect("select c");
    assert_eq!(tenant_c.len(), 1);
    assert_eq!(int_val(&tenant_c[0][0]), 1);
    assert_eq!(text_val(&tenant_c[0][1]), "keep");

    // WAL crash-replay into a fresh WITHOUT ROWID database.
    let frames = db.wal_sink.snapshot_frames();
    assert!(!frames.is_empty());
    let frame_refs: Vec<&[u8]> = frames.iter().map(|f| f.as_slice()).collect();

    let reopened = MorzeDbLocal::open_in_memory_with_opts(opts).expect("open reopened");
    reopened
        .execute(
            "CREATE TABLE kv (tenant TEXT NOT NULL, id INTEGER NOT NULL, val TEXT NOT NULL, PRIMARY KEY (tenant, id)) WITHOUT ROWID;",
        )
        .expect("recreate schema");
    let (summary, _dedupe) = reopened
        .engine
        .replay_wal_with_dedupe(&frame_refs, 0, true)
        .expect("replay WAL");
    assert!(summary.ops_applied > 0);

    let re_c = reopened
        .query_rows("SELECT id, val FROM kv WHERE tenant = 'c' ORDER BY id ASC;")
        .expect("reopened c");
    assert_eq!(re_c.len(), 1);
    assert_eq!(int_val(&re_c[0][0]), 1);
    assert_eq!(text_val(&re_c[0][1]), "keep");

    let re_range = reopened
        .query_rows("SELECT id FROM kv WHERE tenant = 'a' AND id BETWEEN 10 AND 20 ORDER BY id ASC;")
        .expect("reopened range");
    assert_eq!(
        re_range.iter().map(|r| int_val(&r[0])).collect::<Vec<_>>(),
        vec![10, 12, 14, 16, 18, 20]
    );
}

#[test]
fn composite_pk_update_delete_upsert_desc_savepoint_and_wal_replay() {
    let db = MorzeDbLocal::open_in_memory().expect("open db");
    db.execute(
        "CREATE TABLE kv (tenant TEXT NOT NULL, id INTEGER NOT NULL, val TEXT NOT NULL, PRIMARY KEY (tenant, id));",
    )
    .expect("create composite pk table");

    for id in 1..=60 {
        let tenant = if id % 2 == 0 { "a" } else { "b" };
        db.execute(&format!(
            "INSERT INTO kv VALUES ('{tenant}', {id}, 'v{id}');"
        ))
        .expect("insert");
    }

    db.execute("UPDATE kv SET val = 'updated_10' WHERE tenant = 'a' AND id = 10;")
        .expect("update");
    db.execute(
        "INSERT INTO kv VALUES ('a', 10, 'upserted_10') ON CONFLICT(tenant, id) DO UPDATE SET val = excluded.val;",
    )
    .expect("upsert existing");
    db.execute(
        "INSERT INTO kv VALUES ('a', 100, 'upserted_100') ON CONFLICT(tenant, id) DO UPDATE SET val = excluded.val;",
    )
    .expect("upsert new");
    db.execute("DELETE FROM kv WHERE tenant = 'b' AND id <= 11;")
        .expect("delete");

    let ups = db
        .query_rows("SELECT id, val FROM kv WHERE tenant = 'a' AND id IN (10, 100) ORDER BY id DESC;")
        .expect("select upserts desc");
    assert_eq!(ups.len(), 2);
    assert_eq!(int_val(&ups[0][0]), 100);
    assert_eq!(text_val(&ups[0][1]), "upserted_100");
    assert_eq!(int_val(&ups[1][0]), 10);
    assert_eq!(text_val(&ups[1][1]), "upserted_10");

    let remaining_b = db
        .query_rows("SELECT id FROM kv WHERE tenant = 'b' AND id <= 11;")
        .expect("verify delete");
    assert!(remaining_b.is_empty());

    // WAL crash-replay into fresh DB.
    let frames = db.wal_sink.snapshot_frames();
    let frame_refs: Vec<&[u8]> = frames.iter().map(|f| f.as_slice()).collect();
    let reopened = MorzeDbLocal::open_in_memory().expect("open reopened");
    reopened
        .execute(
            "CREATE TABLE kv (tenant TEXT NOT NULL, id INTEGER NOT NULL, val TEXT NOT NULL, PRIMARY KEY (tenant, id));",
        )
        .expect("recreate schema");
    let (summary, _dedupe) = reopened
        .engine
        .replay_wal_with_dedupe(&frame_refs, 0, true)
        .expect("replay");
    assert!(summary.ops_applied > 0);
    let re_ups = reopened
        .query_rows("SELECT id, val FROM kv WHERE tenant = 'a' AND id IN (10, 100) ORDER BY id ASC;")
        .expect("reopened upserts");
    assert_eq!(re_ups.len(), 2);
    assert_eq!(text_val(&re_ups[0][1]), "upserted_10");
    assert_eq!(text_val(&re_ups[1][1]), "upserted_100");
}

#[test]
fn cooperative_vm_step_budget_interrupts_runaway_query() {
    let db = MorzeDbLocal::open_in_memory().expect("open db");
    db.execute("CREATE TABLE nums (id INTEGER PRIMARY KEY);")
        .expect("create nums");
    db.execute("BEGIN;").expect("begin");
    for i in 1..=200 {
        db.execute(&format!("INSERT INTO nums VALUES ({i});"))
            .expect("insert");
    }
    db.execute("COMMIT;").expect("commit");

    // Set a tiny step budget and verify a cross join interrupts cooperatively.
    db.set_max_vm_steps(Some(50));
    let err = db.query_rows("SELECT a.id FROM nums a, nums b;");
    assert!(err.is_err(), "expected step budget interrupt");

    // Clearing the step budget allows normal queries to run again.
    db.set_max_vm_steps(None);
    let rows = db.query_rows("SELECT COUNT(*) FROM nums;").expect("count");
    assert_eq!(int_val(&rows[0][0]), 200);
}
