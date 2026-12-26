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
    assert_eq!(arr[0]["tenant_id"], "1");
    assert_eq!(arr[0]["name"], "acme, \"inc\"");
    assert_eq!(arr[1]["tenant_id"], "2");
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
    assert_eq!(arr[0]["order_id"], "10");
    assert_eq!(arr[1]["order_id"], "30");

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
    assert_eq!(arr2[0]["order_id"], "10");
    assert_eq!(arr2[1]["order_id"], "30");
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
    assert_eq!(arr[0]["tenant_id"], "42");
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
    assert_eq!(arr[0]["id"], "1");
    assert_eq!(arr[1]["id"], "2");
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
    assert_eq!(arr[0]["id"], "1");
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
