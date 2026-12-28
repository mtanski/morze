use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

const BIN: &str = env!("CARGO_BIN_EXE_morzedb-cli");

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "morzedb-cli-test-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(BIN).args(args).output().expect("spawn cli")
}

fn run_cli_stdin(args: &[&str], input: &str) -> Output {
    let mut child = Command::new(BIN)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn cli");
    child
        .stdin
        .as_mut()
        .expect("stdin")
        .write_all(input.as_bytes())
        .expect("write stdin");
    child.wait_with_output().expect("wait cli")
}

#[test]
fn command_mode_table_json_csv_and_escaping() {
    let dir = TempDir::new("modes");
    let local = dir.path.to_str().unwrap();

    let setup = "\
        CREATE TABLE GROUP kv_range SHARD BY RANGE; \
        CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP kv_range; \
        INSERT INTO tenants VALUES (1, 'acme, \"inc\"'); \
        INSERT INTO tenants VALUES (2, 'beta'); \
        SELECT tenant_id, name FROM tenants ORDER BY tenant_id;";

    let out_tbl = run_cli(&["--local", local, "--mode", "table", "-c", setup]);
    assert!(
        out_tbl.status.success(),
        "table failed: {}",
        String::from_utf8_lossy(&out_tbl.stderr)
    );
    let tbl_stdout = String::from_utf8_lossy(&out_tbl.stdout);
    assert!(tbl_stdout.contains("| tenant_id |"), "got:\n{tbl_stdout}");
    assert!(tbl_stdout.contains("acme, \"inc\""), "got:\n{tbl_stdout}");
    assert!(tbl_stdout.contains("(2 rows)"), "got:\n{tbl_stdout}");

    let out_json = run_cli(&[
        "--local",
        local,
        "--mode",
        "json",
        "-c",
        "SELECT tenant_id, name FROM tenants ORDER BY tenant_id;",
    ]);
    assert!(
        out_json.status.success(),
        "json failed: {}",
        String::from_utf8_lossy(&out_json.stderr)
    );
    let json_stdout = String::from_utf8_lossy(&out_json.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(json_stdout.trim()).expect("valid json output");
    let arr = parsed.as_array().expect("json array");
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["tenant_id"], 1);
    assert_eq!(arr[0]["name"], "acme, \"inc\"");
    assert_eq!(arr[1]["tenant_id"], 2);
    assert_eq!(arr[1]["name"], "beta");

    let out_csv = run_cli(&[
        "--local",
        local,
        "--mode",
        "csv",
        "-c",
        "SELECT tenant_id, name FROM tenants ORDER BY tenant_id;",
    ]);
    assert!(
        out_csv.status.success(),
        "csv failed: {}",
        String::from_utf8_lossy(&out_csv.stderr)
    );
    let csv_stdout = String::from_utf8_lossy(&out_csv.stdout);
    assert!(
        csv_stdout.contains("tenant_id,name\n1,\"acme, \"\"inc\"\"\"\n2,beta"),
        "got:\n{csv_stdout}"
    );
}

#[test]
fn script_file_with_begin_savepoint_rollback_to_commit() {
    let dir = TempDir::new("script");
    let local = dir.path.to_str().unwrap();
    let script_path = dir.path.join("txn.sql");

    let script = "\
        CREATE TABLE GROUP config_group SHARD BY NONE;
        CREATE TABLE orders (tenant_id INT, order_id INT, note TEXT, PRIMARY KEY ((tenant_id), order_id)) IN TABLE GROUP config_group;
        BEGIN;
        INSERT INTO orders VALUES (1, 10, 'kept');
        SAVEPOINT s1;
        INSERT INTO orders VALUES (1, 20, 'rolled_back');
        ROLLBACK TO s1;
        INSERT INTO orders VALUES (1, 30, 'after_sp');
        COMMIT;
        SELECT order_id, note FROM orders ORDER BY order_id;
    ";
    fs::write(&script_path, script).expect("write script");

    let out = run_cli(&[
        "--local",
        local,
        "--mode",
        "json",
        "-f",
        script_path.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "script failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let json_start = stdout.find('[').expect("json array start");
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout[json_start..]).expect("parse json");
    let arr = parsed.as_array().expect("array");
    assert_eq!(arr.len(), 2, "savepoint rollback should discard row 20");
    assert_eq!(arr[0]["order_id"], 10);
    assert_eq!(arr[1]["order_id"], 30);

    // Reopen in a second invocation to confirm rolled-back row was NOT persisted.
    let reopen = run_cli(&[
        "--local",
        local,
        "--mode",
        "json",
        "-c",
        "SELECT order_id FROM orders ORDER BY order_id;",
    ]);
    assert!(reopen.status.success());
    let parsed2: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&reopen.stdout).trim()).expect("json");
    let arr2 = parsed2.as_array().expect("array");
    assert_eq!(arr2.len(), 2);
    assert_eq!(arr2[0]["order_id"], 10);
    assert_eq!(arr2[1]["order_id"], 30);
}

#[test]
fn repl_slash_commands_via_stdin_pipe() {
    let dir = TempDir::new("slash");
    let local = dir.path.to_str().unwrap();

    let session = "\
CREATE TABLE GROUP kv_range SHARD BY RANGE;
CREATE TABLE tenants (
    tenant_id INT,
    name TEXT,
    PRIMARY KEY ((tenant_id))
) IN TABLE GROUP kv_range;
CREATE TABLE orders (
    tenant_id INT,
    order_id INT,
    amount INT,
    PRIMARY KEY ((tenant_id), order_id)
) IN TABLE GROUP kv_range INTERLEAVE IN PARENT tenants;
\\timing on
\\groups
\\tables
\\schema kv_range
\\shards kv_range
\\explain route kv_range 100
\\split 1 500
\\shards kv_range
\\compact 1 --rewrite-clamped
\\q
";
    let out = run_cli_stdin(&["--local", local], session);
    assert!(
        out.status.success(),
        "repl failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.trim().is_empty(), "unexpected stderr: {stderr}");

    assert!(stdout.contains("timing: on"), "got:\n{stdout}");
    assert!(stdout.contains("kv_range"), "got:\n{stdout}");
    assert!(stdout.contains("inlined"), "got:\n{stdout}");
    assert!(stdout.contains("CREATE TABLE GROUP kv_range SHARD BY RANGE;"), "got:\n{stdout}");
    assert!(stdout.contains("routing_key_hex"), "got:\n{stdout}");
    assert!(stdout.contains("split shard 1"), "got:\n{stdout}");
    assert!(stdout.contains("compacted shard 1"), "got:\n{stdout}");
    assert!(stdout.contains("Time:"), "got:\n{stdout}");
}

#[test]
fn persistence_across_invocations() {
    let dir = TempDir::new("persist");
    let local = dir.path.to_str().unwrap();

    let inv1 = run_cli(&[
        "--local",
        local,
        "-c",
        "CREATE TABLE GROUP kv_range SHARD BY RANGE; \
         CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP kv_range; \
         INSERT INTO tenants VALUES (42, 'persisted-tenant');",
    ]);
    assert!(
        inv1.status.success(),
        "inv1 failed: {}",
        String::from_utf8_lossy(&inv1.stderr)
    );

    let inv2 = run_cli(&[
        "--local",
        local,
        "--mode",
        "json",
        "-c",
        "SELECT tenant_id, name FROM tenants WHERE tenant_id = 42;",
    ]);
    assert!(
        inv2.status.success(),
        "inv2 failed: {}",
        String::from_utf8_lossy(&inv2.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&inv2.stdout).trim()).expect("valid json");
    let arr = parsed.as_array().expect("array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["tenant_id"], 42);
    assert_eq!(arr[0]["name"], "persisted-tenant");
}

#[test]
fn negative_cases_exit_nonzero() {
    let dir = TempDir::new("negative");
    let local = dir.path.to_str().unwrap();

    let bad_sql = run_cli(&["--local", local, "-c", "SELEC * FORM tenants;"]);
    assert!(!bad_sql.status.success());
    assert!(!String::from_utf8_lossy(&bad_sql.stderr).trim().is_empty());

    let missing_file = run_cli(&["--local", local, "-f", "/nonexistent/morzedb-missing.sql"]);
    assert!(!missing_file.status.success());
    assert!(String::from_utf8_lossy(&missing_file.stderr).contains("failed to read SQL file"));

    let bad_flag = run_cli(&["--does-not-exist"]);
    assert!(!bad_flag.status.success());
    assert!(String::from_utf8_lossy(&bad_flag.stderr).contains("unknown flag"));

    let anchor = run_cli(&["--anchor", "127.0.0.1:7000"]);
    assert!(!anchor.status.success());
    assert!(String::from_utf8_lossy(&anchor.stderr).contains("failed to connect"));
}

#[test]
fn block_comments_and_leading_comments_before_txn_keywords() {
    let dir = TempDir::new("comments");
    let local = dir.path.to_str().unwrap();

    let script = "\
        /* leading comment; with; semicolons; */
        CREATE TABLE GROUP g SHARD BY RANGE;
        CREATE TABLE items (id INT, v TEXT, PRIMARY KEY ((id))) IN TABLE GROUP g;
        /* txn start */ BEGIN;
        INSERT INTO items VALUES (1, 'kept');
        /* comment */ INSERT INTO items VALUES (2, 'kept2');
        /* done */ COMMIT;
        /* rolled back */ BEGIN;
        INSERT INTO items VALUES (3, 'discarded');
        -- cancel it
        ROLLBACK;
        SELECT id, v FROM items ORDER BY id;
    ";
    let out = run_cli_stdin(&["--local", local, "--mode", "json"], script);
    assert!(
        out.status.success(),
        "comments script failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let json_start = stdout.find('[').expect("json array start");
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout[json_start..]).expect("parse json");
    let arr = parsed.as_array().expect("array");
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["id"], 1);
    assert_eq!(arr[1]["id"], 2);
}

#[test]
fn savepoint_outside_begin_persists_on_release_and_discards_on_rollback() {
    let dir = TempDir::new("sp_outside_begin");
    let local = dir.path.to_str().unwrap();

    let script = "\
        CREATE TABLE GROUP g SHARD BY RANGE;
        CREATE TABLE items (id INT, v TEXT, PRIMARY KEY ((id))) IN TABLE GROUP g;
        SAVEPOINT outer_sp;
        INSERT INTO items VALUES (1, 'committed');
        SAVEPOINT inner_sp;
        INSERT INTO items VALUES (2, 'reverted');
        ROLLBACK TO inner_sp;
        RELEASE outer_sp;
    ";
    let out = run_cli(&["--local", local, "-c", script]);
    assert!(
        out.status.success(),
        "savepoint script failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let reopen = run_cli(&[
        "--local",
        local,
        "--mode",
        "json",
        "-c",
        "SELECT id, v FROM items ORDER BY id;",
    ]);
    assert!(reopen.status.success());
    let parsed: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&reopen.stdout).trim()).expect("json");
    let arr = parsed.as_array().expect("array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], 1);
    assert_eq!(arr[0]["v"], "committed");
}

#[test]
fn piped_stdin_exits_nonzero_on_error() {
    let dir = TempDir::new("piped_err");
    let local = dir.path.to_str().unwrap();

    let out = run_cli_stdin(&["--local", local], "SELEC * FORM missing;\n");
    assert!(!out.status.success(), "piped stdin should exit non-zero on error");
    assert!(!String::from_utf8_lossy(&out.stderr).trim().is_empty());
}

#[test]
fn ddl_inside_begin_is_rejected() {
    let dir = TempDir::new("ddl_in_txn");
    let local = dir.path.to_str().unwrap();

    let out = run_cli(&[
        "--local",
        local,
        "-c",
        "BEGIN; CREATE TABLE t (id INT PRIMARY KEY);",
    ]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("DDL statements are not allowed inside an explicit transaction"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn expanded_mode_include_file_compact_major_and_quoted_args() {
    let dir = TempDir::new("phase5a");
    let local = dir.path.to_str().unwrap();
    let sql_file = dir.path.join("init.sql");
    fs::write(
        &sql_file,
        "CREATE TABLE GROUP kv_range SHARD BY RANGE;\n\
         CREATE TABLE items (id INT, note TEXT, PRIMARY KEY ((id))) IN TABLE GROUP kv_range;\n\
         INSERT INTO items VALUES (1, 'hello world');\n\
         INSERT INTO items VALUES (2, NULL);\n",
    )
    .expect("write init.sql");

    let session = format!(
        "\\i '{}'\n\\x\nSELECT id, note FROM items ORDER BY id;\n\\x\n\\mode json\nSELECT id, note FROM items ORDER BY id;\n\\compact 1 --major --rewrite-clamped\n\\explain route kv_range 'key with spaces'\n\\q\n",
        sql_file.display()
    );
    let out = run_cli_stdin(&[&format!("--local={local}"), "--timeout-ms=5000", "--auth-token=tok"], &session);
    assert!(
        out.status.success(),
        "phase5a session failed: stdout=\n{}\nstderr=\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("Expanded display is on."), "got:\n{stdout}");
    assert!(stdout.contains("-[ RECORD 1 ]-"), "got:\n{stdout}");
    assert!(stdout.contains("Expanded display is off."), "got:\n{stdout}");
    assert!(stdout.contains("major=true"), "got:\n{stdout}");
    assert!(stdout.contains("key with spaces"), "got:\n{stdout}");

    let json_start = stdout.find("[\n").expect("json array start");
    let json_end = stdout[json_start..]
        .find("\n]")
        .map(|i| json_start + i + 2)
        .expect("json array end");
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout[json_start..json_end]).expect("parse json");
    assert_eq!(parsed[0]["id"], 1);
    assert_eq!(parsed[0]["note"], "hello world");
    assert_eq!(parsed[1]["id"], 2);
    assert!(parsed[1]["note"].is_null(), "expected JSON null, got {:?}", parsed[1]["note"]);
}

#[test]
fn local_json_preserves_text_null_and_numeric_strings() {
    let dir = TempDir::new("json_text_strings");
    let local = dir.path.to_str().unwrap();
    let out = run_cli(&[
        "--local",
        local,
        "--mode",
        "json",
        "-c",
        "CREATE TABLE GROUP g SHARD BY RANGE; \
         CREATE TABLE t (id INT, s TEXT, PRIMARY KEY ((id))) IN TABLE GROUP g; \
         INSERT INTO t VALUES (1, 'NULL'); \
         INSERT INTO t VALUES (2, '123'); \
         INSERT INTO t VALUES (3, NULL); \
         SELECT id, s FROM t ORDER BY id;",
    ]);
    assert!(
        out.status.success(),
        "failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let json_start = stdout.find("[\n").expect("json array start");
    let json_end = stdout[json_start..]
        .find("\n]")
        .map(|i| json_start + i + 2)
        .expect("json array end");
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout[json_start..json_end]).expect("parse json");
    assert_eq!(parsed[0]["s"], serde_json::Value::String("NULL".to_string()));
    assert_eq!(parsed[1]["s"], serde_json::Value::String("123".to_string()));
    assert!(parsed[2]["s"].is_null(), "expected SQL NULL -> JSON null");
}

#[test]
fn include_file_dispatches_slash_commands_and_caps_recursion() {
    let dir = TempDir::new("include_recursion");
    let local = dir.path.to_str().unwrap();
    let loop_file = dir.path.join("loop.sql");
    fs::write(&loop_file, format!("\\i '{}'\n", loop_file.display())).expect("write loop.sql");

    let session = format!("\\i '{}'\n\\q\n", loop_file.display());
    let out = run_cli_stdin(&["--local", local], &session);
    assert!(
        !out.status.success(),
        "expected recursive \\i to fail, stdout={}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("include nesting depth exceeded"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn compact_rejects_duplicate_cf_flag() {
    let dir = TempDir::new("dup_cf");
    let local = dir.path.to_str().unwrap();
    let session = "\
CREATE TABLE GROUP g SHARD BY RANGE;
CREATE TABLE t (id INT, PRIMARY KEY ((id))) IN TABLE GROUP g;
\\compact 1 --cf 1 --cf=2
\\q
";
    let out = run_cli_stdin(&["--local", local], session);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("duplicate --cf"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn cli_config_debug_redacts_auth_token_and_split_slash_args_backslashes() {
    let cfg = morzedb_cli::CliConfig {
        auth_token: Some("cli-secret-token".to_string()),
        ..Default::default()
    };
    let rendered = format!("{cfg:?}");
    assert!(rendered.contains("<redacted>"), "got: {rendered}");
    assert!(!rendered.contains("cli-secret-token"), "leaked secret: {rendered}");

    let args = morzedb_cli::repl::split_slash_args(r"\i C:\dir\file.sql foo\ bar 'a\b'").unwrap();
    assert_eq!(args, vec![r"\i", r"C:\dir\file.sql", "foo bar", r"a\b"]);
}

#[test]
fn timeout_ms_zero_is_rejected() {
    let out = run_cli(&["--timeout-ms=0", "-c", "SELECT 1;"]);
    assert!(!out.status.success(), "expected --timeout-ms=0 to fail");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("must be greater than 0"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn local_stats_and_metrics_commands_print_tablet_stats() {
    let dir = TempDir::new("stats");
    let local = dir.path.to_str().unwrap();

    let session = "\
CREATE TABLE GROUP kv_range SHARD BY RANGE;
CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP kv_range;
\\stats
\\metrics
\\q
";
    let out = run_cli_stdin(&["--local", local], session);
    assert!(
        out.status.success(),
        "stats failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("metric"), "got:\n{stdout}");
    assert!(stdout.contains("local"), "got:\n{stdout}");
    assert!(stdout.contains("groups"), "got:\n{stdout}");
    assert!(stdout.contains("shards"), "got:\n{stdout}");
    assert!(stdout.contains("sst_count"), "got:\n{stdout}");
}

#[test]
fn json_flag_alias_and_local_mode_messages() {
    let cfg = morzedb_cli::repl::parse_args(["--json"]).unwrap();
    assert_eq!(cfg.mode, morzedb_cli::backend::OutputMode::Json);

    let err = morzedb_cli::repl::parse_args(["--json=true"]).unwrap_err();
    assert!(err.contains("does not accept a value"), "got: {err}");

    let dir = TempDir::new("json_alias");
    let local = dir.path.to_str().unwrap();

    let out = run_cli(&["--local", local, "--json", "-c", "SELECT 1 AS n;"]);
    assert!(
        out.status.success(),
        "--json failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).expect("valid json");
    assert_eq!(parsed[0]["n"], 1);

    let out_msgs = run_cli_stdin(&["--local", local], "\\health\n\\outbox\n\\scan g a b\n\\q\n");
    let stdout = String::from_utf8_lossy(&out_msgs.stdout);
    let stderr = String::from_utf8_lossy(&out_msgs.stderr);
    assert!(
        stdout.contains("not applicable in --local mode"),
        "expected not applicable message, got stdout:\n{stdout}"
    );
    assert!(
        stderr.contains("--cnode-anchor"),
        "expected --cnode-anchor hint, got stderr:\n{stderr}"
    );
}
