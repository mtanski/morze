//! Tests for SQL splitting/classification, local embedded WAL/checkpoint
//! recovery, output formatting, example TOML config, and CLI exit codes.

use std::fs::{self, OpenOptions};
use std::io::{BufReader, Cursor, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use morzedb_cli::{
    classify_sql, format_exec_result, format_query_result, run_local_repl, split_sql_statements,
    LocalDb, LocalExecOutput, OutputFormat, SqlRoute, StatementBuffer,
};
use morzedb_dbnode::{now_ms, DbnodeConfig, DEFAULT_FAILOVER_POLL_MS};
use morzedb_proto::SqlValue;

static NEXT_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_db_dir(tag: &str) -> PathBuf {
    let seq = NEXT_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb_cli_local_{tag}_{}_{}_{}",
        std::process::id(),
        seq,
        now_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn cli_bin_path() -> PathBuf {
    if let Ok(p) = std::env::var("MORZE_MORZEDB_CLI_BIN") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .expect("crates")
        .parent()
        .expect("db")
        .parent()
        .expect("repo");
    let release = repo_root.join("target").join("release").join("morzedb-cli");
    if release.exists() {
        return release;
    }
    repo_root.join("target").join("debug").join("morzedb-cli")
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates")
        .parent()
        .expect("db")
        .parent()
        .expect("repo")
        .to_path_buf()
}

fn find_first_wal(dir: &Path) -> PathBuf {
    let wal_dir = dir.join("wal");
    let mut files: Vec<PathBuf> = fs::read_dir(&wal_dir)
        .expect("read wal dir")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("wal"))
        .collect();
    files.sort();
    files.into_iter().next().expect("expected at least one WAL segment")
}

#[test]
fn split_statements_preserves_trigger_bodies_and_multiline_buffer() {
    let sql = "\
        -- header comment\n\
        CREATE TABLE log (msg TEXT);\n\
        CREATE TRIGGER tr_ins AFTER INSERT ON items BEGIN\n\
            INSERT INTO log VALUES (CASE WHEN NEW.id > 0 THEN 'pos' ELSE 'neg' END);\n\
            INSERT INTO log VALUES ('ok');\n\
        END;\n\
        SELECT * FROM log;";
    let stmts = split_sql_statements(sql).expect("split_sql_statements");
    assert_eq!(stmts.len(), 3, "got: {stmts:?}");
    assert!(stmts[0].starts_with("CREATE TABLE log"));
    assert!(stmts[1].starts_with("CREATE TRIGGER tr_ins"));
    assert!(stmts[1].ends_with("END"));
    assert_eq!(stmts[2], "SELECT * FROM log");

    let mut buf = StatementBuffer::new();
    assert!(buf
        .push_line("CREATE TRIGGER tr_a AFTER INSERT ON t BEGIN")
        .expect("line 1")
        .is_empty());
    assert!(buf
        .push_line("  INSERT INTO log VALUES ('x');")
        .expect("line 2")
        .is_empty());
    assert!(buf
        .push_line("  INSERT INTO log VALUES ('y');")
        .expect("line 3")
        .is_empty());
    let done = buf.push_line("END;").expect("line 4");
    assert_eq!(done.len(), 1);
    assert!(done[0].contains("INSERT INTO log VALUES ('x');"));
    assert!(done[0].ends_with("END"));
}

#[test]
fn classify_sql_routes_strictly() {
    // Strictly read-only queries -> Query.
    assert_eq!(classify_sql("SELECT 1").unwrap(), SqlRoute::Query);
    assert_eq!(
        classify_sql("/* lead */ -- line\nSELECT id FROM t WHERE id = 1").unwrap(),
        SqlRoute::Query
    );
    assert_eq!(classify_sql("VALUES (1, 'a')").unwrap(), SqlRoute::Query);
    assert_eq!(
        classify_sql("WITH cte AS (SELECT 1 AS x) SELECT x FROM cte").unwrap(),
        SqlRoute::Query
    );
    assert_eq!(
        classify_sql("EXPLAIN QUERY PLAN SELECT * FROM t").unwrap(),
        SqlRoute::Query
    );

    // Mutating CTEs and RETURNING clauses -> NEVER Query (MUST be Exec!).
    for mutating in [
        "WITH cte AS (INSERT INTO t VALUES (1) RETURNING id) SELECT * FROM cte",
        "WITH cte AS (UPDATE t SET v = 2 RETURNING id) SELECT * FROM cte",
        "WITH cte AS (DELETE FROM t WHERE id = 1 RETURNING id) SELECT * FROM cte",
        "WITH cte AS (REPLACE INTO t VALUES (1, 'z') RETURNING id) SELECT * FROM cte",
        "INSERT INTO t VALUES (1, 'a') RETURNING id",
        "UPDATE t SET v = 'b' WHERE id = 1 RETURNING id, v",
        "DELETE FROM t WHERE id = 1 RETURNING id",
        "SELECT * FROM t RETURNING id",
        "INSERT INTO t VALUES (1, 'a')",
        "UPDATE t SET v = 'b'",
        "DELETE FROM t",
        "EXPLAIN INSERT INTO t VALUES (1)",
    ] {
        assert_eq!(
            classify_sql(mutating).unwrap(),
            SqlRoute::Exec,
            "expected Exec for: {mutating}"
        );
    }

    // DDL, TxControl, Forbidden.
    assert_eq!(
        classify_sql("CREATE TABLE t (id INT)").unwrap(),
        SqlRoute::Ddl
    );
    assert_eq!(classify_sql("DROP TABLE t").unwrap(), SqlRoute::Ddl);
    assert_eq!(classify_sql("TRUNCATE TABLE t").unwrap(), SqlRoute::Ddl);
    assert_eq!(classify_sql("BEGIN").unwrap(), SqlRoute::TxControl);
    assert_eq!(classify_sql("COMMIT").unwrap(), SqlRoute::TxControl);
    assert_eq!(classify_sql("ROLLBACK").unwrap(), SqlRoute::TxControl);
    assert_eq!(
        classify_sql("ATTACH DATABASE 'x.db' AS x").unwrap(),
        SqlRoute::Forbidden
    );
    assert_eq!(
        classify_sql("SELECT load_extension('foo')").unwrap(),
        SqlRoute::Forbidden
    );
}

#[test]
fn local_crud_formats_and_repl() {
    let dir = temp_db_dir("crud");
    let mut db = LocalDb::open(&dir).expect("open local db");
    db.execute_script(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); \
         INSERT INTO items VALUES (1, 'alpha'), (2, 'beta, \"quoted\"');",
        OutputFormat::Table,
    )
    .expect("seed");

    let table_out = db
        .execute_script("SELECT id, name FROM items ORDER BY id;", OutputFormat::Table)
        .expect("table");
    assert!(table_out.contains("id"));
    assert!(table_out.contains("alpha"));
    assert!(table_out.contains("(2 row(s))"));

    let json_out = db
        .execute_script("SELECT id, name FROM items ORDER BY id;", OutputFormat::Json)
        .expect("json");
    let parsed: serde_json::Value = serde_json::from_str(&json_out).expect("parse json");
    assert_eq!(parsed.as_array().unwrap().len(), 2);
    assert_eq!(parsed[0]["name"], "alpha");

    let csv_out = db
        .execute_script("SELECT id, name FROM items ORDER BY id;", OutputFormat::Csv)
        .expect("csv");
    assert!(csv_out.contains("id,name\n"));
    assert!(csv_out.contains("2,\"beta, \"\"quoted\"\"\"\n"));

    let input = ".format json\nSELECT id FROM items ORDER BY id;\n.tables\n.checkpoint\n.quit\n";
    let mut output = Vec::new();
    run_local_repl(&mut db, BufReader::new(Cursor::new(input)), &mut output, OutputFormat::Table)
        .expect("repl");
    let text = String::from_utf8(output).expect("utf8");
    assert!(text.contains("format set to json"));
    assert!(text.contains("\"items\""));
    assert!(text.contains("checkpoint ok"));

    let exec_csv = format_exec_result(3, 7, OutputFormat::Csv).expect("exec csv");
    assert_eq!(exec_csv, "rows_affected,last_insert_rowid\n3,7\n");
    let q_json = format_query_result(
        &["k".to_string()],
        &[vec![SqlValue::Blob(vec![0xde, 0xad])]],
        OutputFormat::Json,
    )
    .expect("blob json");
    assert!(q_json.contains("0xdead"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn local_torn_wal_tail_tolerated_mid_log_fails_closed() {
    // 1. Truncated/corrupt tail on final WAL segment is tolerated cleanly.
    let dir = temp_db_dir("torn_tail");
    {
        let mut db = LocalDb::open(&dir).expect("open");
        db.execute_script(
            "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT); \
             INSERT INTO kv VALUES (1, 'one'); \
             INSERT INTO kv VALUES (2, 'two');",
            OutputFormat::Table,
        )
        .expect("writes");
    }
    let wal_path = find_first_wal(&dir);
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .expect("open wal append");
        // Append a truncated header/payload simulating a torn write.
        f.write_all(&[10, 0, 0, 0, b'M', b'D', b'B']).expect("write tail");
    }
    {
        let mut db = LocalDb::open(&dir).expect("reopen with torn tail");
        assert!(db.truncated_tail_ignored(), "expected torn tail warning flag");
        match db.execute_statement("SELECT k, v FROM kv ORDER BY k").expect("query") {
            LocalExecOutput::Rows { rows, .. } => assert_eq!(rows.len(), 2),
            other => panic!("expected rows, got {other:?}"),
        }
    }
    let _ = fs::remove_dir_all(&dir);

    // 2. Corrupt frame in the MIDDLE of a WAL segment MUST fail closed.
    let dir2 = temp_db_dir("mid_corrupt");
    {
        let mut db = LocalDb::open(&dir2).expect("open2");
        db.execute_script(
            "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT); \
             INSERT INTO kv VALUES (1, 'first'); \
             INSERT INTO kv VALUES (2, 'second'); \
             INSERT INTO kv VALUES (3, 'third');",
            OutputFormat::Table,
        )
        .expect("writes2");
    }
    let wal_path2 = find_first_wal(&dir2);
    let mut raw = fs::read(&wal_path2).expect("read wal2");
    // Flip a byte inside the first frame (not the final frame).
    assert!(raw.len() > 20, "wal unexpectedly small: {}", raw.len());
    raw[12] ^= 0xFF;
    fs::write(&wal_path2, &raw).expect("corrupt wal2");
    assert!(
        LocalDb::open(&dir2).is_err(),
        "mid-log WAL corruption MUST fail closed"
    );
    let _ = fs::remove_dir_all(&dir2);
}

#[test]
fn local_checkpoint_flushes_ssts_and_truncates_wal() {
    let dir = temp_db_dir("checkpoint");
    {
        let mut db = LocalDb::open(&dir).expect("open");
        db.execute_script(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT); \
             INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');",
            OutputFormat::Table,
        )
        .expect("seed");
        let wal_before: Vec<_> = fs::read_dir(dir.join("wal"))
            .unwrap()
            .filter_map(|e| e.ok())
            .collect();
        assert!(!wal_before.is_empty(), "expected WAL segment before checkpoint");

        let rep = db.checkpoint().expect("checkpoint");
        assert_eq!(rep.manifest_gen, 1);
        assert!(rep.ssts_written >= 1, "expected at least 1 flushed SST");
        assert!(
            rep.wal_segments_removed >= 1,
            "expected obsolete WAL segment removal"
        );
        let wal_after: Vec<_> = fs::read_dir(dir.join("wal"))
            .unwrap()
            .filter_map(|e| e.ok())
            .collect();
        assert!(
            wal_after.is_empty(),
            "expected WAL truncated after checkpoint, got {wal_after:?}"
        );
    }

    // Reopen from SSTs + manifest only (empty WAL dir) and verify data + post-checkpoint writes.
    {
        let mut db = LocalDb::open(&dir).expect("reopen from SST");
        assert!(!db.truncated_tail_ignored());
        match db
            .execute_statement("SELECT id, val FROM t ORDER BY id")
            .expect("query after checkpoint")
        {
            LocalExecOutput::Rows { rows, .. } => {
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0][1], SqlValue::Text("a".to_string()));
                assert_eq!(rows[2][1], SqlValue::Text("c".to_string()));
            }
            other => panic!("expected rows, got {other:?}"),
        }
        db.execute_statement("INSERT INTO t VALUES (4, 'd')")
            .expect("post-checkpoint insert");
        let rep2 = db.checkpoint().expect("second checkpoint");
        assert_eq!(rep2.manifest_gen, 2);
    }
    {
        let mut db = LocalDb::open(&dir).expect("reopen gen 2");
        match db
            .execute_statement("SELECT COUNT(*) FROM t")
            .expect("count")
        {
            LocalExecOutput::Rows { rows, .. } => {
                assert_eq!(rows[0][0], SqlValue::Int(4));
            }
            other => panic!("expected rows, got {other:?}"),
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn example_dbnode_toml_parses_cleanly_with_default_failover_poll() {
    let path = std::env::var("MORZE_DBNODE_EXAMPLE_TOML")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| repo_root().join("docs").join("db").join("dbnode.example.toml"));
    let cfg = DbnodeConfig::from_toml_file(&path).expect("parse dbnode.example.toml");
    assert_eq!(cfg.failover_poll_ms, DEFAULT_FAILOVER_POLL_MS);
    assert_eq!(DEFAULT_FAILOVER_POLL_MS, 1_000);
    assert!(cfg.lanes >= 1);
}

#[test]
fn classify_pragma_and_multi_stmt_and_comment_buffer() {
    // Parenthesized mutating pragma MUST NOT route to Query.
    assert_eq!(
        classify_sql("PRAGMA user_version(42)").unwrap(),
        SqlRoute::Exec
    );
    assert_eq!(
        classify_sql("PRAGMA user_version = 42").unwrap(),
        SqlRoute::Exec
    );
    assert_eq!(
        classify_sql("PRAGMA user_version").unwrap(),
        SqlRoute::Query
    );
    assert_eq!(
        classify_sql("PRAGMA table_info(items)").unwrap(),
        SqlRoute::Query
    );

    // Internal semicolon before trailing semicolon MUST be Forbidden.
    assert_eq!(
        classify_sql("SELECT 1; COMMIT").unwrap(),
        SqlRoute::Forbidden
    );
    assert_eq!(
        classify_sql("SELECT 1; DROP TABLE t;").unwrap(),
        SqlRoute::Forbidden
    );

    // Comment-only StatementBuffer counts as empty.
    let mut buf = StatementBuffer::new();
    let _ = buf.push_line("-- just a comment").expect("comment line");
    assert!(buf.is_empty());
}

#[test]
fn local_schema_gen_guard_drop_all_tables_and_zero_wal_tail() {
    let dir = temp_db_dir("schema_guard");
    {
        let mut db = LocalDb::open(&dir).expect("open");
        db.execute_script(
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT); \
             INSERT INTO t1 VALUES (1, 'one');",
            OutputFormat::Table,
        )
        .expect("create + insert");
        let rep = db.checkpoint().expect("checkpoint 1");
        assert_eq!(rep.manifest_gen, 1);

        // Drop all tables and checkpoint; reopen must NOT resurrect t1.
        db.execute_statement("DROP TABLE t1").expect("drop t1");
        let rep2 = db.checkpoint().expect("checkpoint 2");
        assert_eq!(rep2.manifest_gen, 2);

        // Plant a stale schema.json from manifest_gen 0 (older than gen 2).
        let stale = serde_json::json!({
            "manifest_gen": 0,
            "stmts": ["CREATE TABLE stale_ghost (id INTEGER PRIMARY KEY)"]
        });
        fs::write(dir.join("schema.json"), serde_json::to_vec(&stale).unwrap())
            .expect("write stale schema.json");
    }
    {
        let mut db = LocalDb::open(&dir).expect("reopen");
        assert!(
            db.execute_statement("SELECT * FROM t1").is_err(),
            "dropped table must not reappear after checkpoint + reopen"
        );
        assert!(
            db.execute_statement("SELECT * FROM stale_ghost").is_err(),
            "stale schema.json with manifest_gen < current must be ignored"
        );
        db.execute_script(
            "CREATE TABLE t2 (id INTEGER PRIMARY KEY); INSERT INTO t2 VALUES (9);",
            OutputFormat::Table,
        )
        .expect("post-drop table");
    }

    // Append a zero-filled 4-byte tail header at the end of the highest WAL segment.
    let wal_path = find_first_wal(&dir);
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .expect("open wal append");
        f.write_all(&[0, 0, 0, 0]).expect("write zero tail");
    }
    {
        let mut db = LocalDb::open(&dir).expect("reopen with zero WAL tail");
        assert!(
            db.truncated_tail_ignored(),
            "zero-filled 4-byte tail header at EOF must be tolerated"
        );
        match db
            .execute_statement("SELECT id FROM t2")
            .expect("query t2")
        {
            LocalExecOutput::Rows { rows, .. } => assert_eq!(rows.len(), 1),
            other => panic!("expected rows, got {other:?}"),
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cli_exits_2_on_bad_flags_and_missing_args() {
    let bin = cli_bin_path();
    if !bin.exists() {
        panic!("morzedb-cli binary not found at {}", bin.display());
    }

    let cases: &[&[&str]] = &[
        &[],
        &["--unknown-flag"],
        &["--local=/tmp/x", "--dbnode=127.0.0.1:9400"],
        &["--local=/tmp/x", "--cnode-anchor=/tmp/a.json"],
        &["--local=/tmp/x", "--cnode-peers=1=127.0.0.1:7001"],
        &["--dbnode=127.0.0.1:9400", "--auth-token="],
        &["fsck"],
        &["--format=bogus", "--local=/tmp/x"],
    ];
    for args in cases {
        let output = Command::new(&bin).args(*args).output().expect("spawn cli");
        assert_eq!(
            output.status.code(),
            Some(2),
            "expected exit code 2 for args {args:?}, got {:?} stderr={}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
