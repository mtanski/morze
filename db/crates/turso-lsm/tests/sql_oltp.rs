use morzedb_turso_lsm::MorzeDbLocal;
use turso_core::Value;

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
fn sql_crud_join_order_upsert_index_savepoint_and_reopen() {
    let db = MorzeDbLocal::open_in_memory().expect("open local db");

    db.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score INTEGER NOT NULL);",
    )
    .expect("create users");
    db.execute("CREATE INDEX idx_users_score ON users(score);")
        .expect("create index");
    db.execute("CREATE TABLE orders (oid INTEGER PRIMARY KEY, uid INTEGER NOT NULL, item TEXT NOT NULL);")
        .expect("create orders");

    // Basic INSERTs.
    db.execute(
        "INSERT INTO users VALUES (1, 'alice', 50), (2, 'bob', 20), (3, 'carol', 80);",
    )
    .expect("insert users");
    db.execute("INSERT INTO orders VALUES (10, 1, 'book'), (11, 1, 'pen'), (12, 3, 'mug');")
        .expect("insert orders");

    // ORDER BY ASC / DESC.
    let asc = db
        .query_rows("SELECT id, name, score FROM users ORDER BY score ASC;")
        .expect("order asc");
    assert_eq!(asc.len(), 3);
    assert_eq!(text_val(&asc[0][1]), "bob");
    assert_eq!(text_val(&asc[1][1]), "alice");
    assert_eq!(text_val(&asc[2][1]), "carol");

    let desc = db
        .query_rows("SELECT id, name FROM users ORDER BY id DESC;")
        .expect("order desc");
    assert_eq!(
        desc.iter().map(|r| int_val(&r[0])).collect::<Vec<_>>(),
        vec![3, 2, 1]
    );

    // Secondary index lookup.
    let idx_row = db
        .query_rows("SELECT name FROM users WHERE score = 50;")
        .expect("index lookup");
    assert_eq!(idx_row.len(), 1);
    assert_eq!(text_val(&idx_row[0][0]), "alice");

    // JOIN.
    let joined = db
        .query_rows(
            "SELECT u.name, o.item FROM users u JOIN orders o ON u.id = o.uid ORDER BY o.oid ASC;",
        )
        .expect("join");
    assert_eq!(joined.len(), 3);
    assert_eq!(text_val(&joined[0][0]), "alice");
    assert_eq!(text_val(&joined[0][1]), "book");
    assert_eq!(text_val(&joined[2][0]), "carol");
    assert_eq!(text_val(&joined[2][1]), "mug");

    // UPDATE & UPSERT (ON CONFLICT).
    db.execute("UPDATE users SET score = 95 WHERE id = 2;")
        .expect("update");
    db.execute(
        "INSERT INTO users VALUES (2, 'bobby', 99) ON CONFLICT(id) DO UPDATE SET name = excluded.name, score = excluded.score;",
    )
    .expect("upsert");
    let up = db
        .query_rows("SELECT name, score FROM users WHERE id = 2;")
        .expect("select upserted");
    assert_eq!(text_val(&up[0][0]), "bobby");
    assert_eq!(int_val(&up[0][1]), 99);

    // Transaction: BEGIN / SAVEPOINT / ROLLBACK TO / COMMIT.
    db.execute("BEGIN;").expect("begin");
    db.execute("INSERT INTO users VALUES (4, 'dave', 10);")
        .expect("insert dave");
    db.execute("SAVEPOINT sp1;").expect("savepoint");
    db.execute("INSERT INTO users VALUES (5, 'eve', 1);")
        .expect("insert eve");
    db.execute("UPDATE users SET score = 0 WHERE id = 4;")
        .expect("update dave");
    db.execute("ROLLBACK TO sp1;").expect("rollback to sp1");
    db.execute("RELEASE sp1;").expect("release sp1");
    db.execute("COMMIT;").expect("commit");

    let after_sp = db
        .query_rows("SELECT id, score FROM users WHERE id >= 4 ORDER BY id ASC;")
        .expect("after savepoint");
    assert_eq!(after_sp.len(), 1);
    assert_eq!(int_val(&after_sp[0][0]), 4);
    assert_eq!(int_val(&after_sp[0][1]), 10);

    // Explicit ROLLBACK.
    db.execute("BEGIN;").expect("begin rollback");
    db.execute("DELETE FROM users WHERE id = 1;")
        .expect("delete alice in txn");
    db.execute("ROLLBACK;").expect("rollback");
    let alice = db
        .query_rows("SELECT name FROM users WHERE id = 1;")
        .expect("alice still exists");
    assert_eq!(alice.len(), 1);

    // Reopen from WAL replay into a fresh MorzeDbLocal.
    let frames = db.wal_sink.snapshot_frames();
    assert!(!frames.is_empty(), "expected WAL frames to be recorded");
    let frame_refs: Vec<&[u8]> = frames.iter().map(|f| f.as_slice()).collect();

    let reopened = MorzeDbLocal::open_in_memory().expect("open reopened");
    reopened
        .execute(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score INTEGER NOT NULL);",
        )
        .expect("recreate users schema");
    reopened
        .execute("CREATE INDEX idx_users_score ON users(score);")
        .expect("recreate index schema");
    reopened
        .execute("CREATE TABLE orders (oid INTEGER PRIMARY KEY, uid INTEGER NOT NULL, item TEXT NOT NULL);")
        .expect("recreate orders schema");
    let summary = reopened
        .engine
        .replay_wal(&frame_refs, 0, true)
        .expect("replay WAL");
    assert!(summary.ops_applied > 0);

    let re_users = reopened
        .query_rows("SELECT id, name, score FROM users ORDER BY id ASC;")
        .expect("reopened users");
    assert_eq!(re_users.len(), 4);
    assert_eq!(text_val(&re_users[0][1]), "alice");
    assert_eq!(text_val(&re_users[1][1]), "bobby");
    assert_eq!(text_val(&re_users[2][1]), "carol");
    assert_eq!(text_val(&re_users[3][1]), "dave");

    // DELETE all & DROP TABLE.
    reopened.execute("DELETE FROM orders;").expect("delete all");
    assert!(reopened
        .query_rows("SELECT * FROM orders;")
        .expect("empty orders")
        .is_empty());
    reopened.execute("DROP TABLE orders;").expect("drop table");
}
