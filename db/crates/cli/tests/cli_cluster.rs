use std::fs;
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use morzedb_dbnode::{DbnodeConfig, DbnodeServer};

const BIN: &str = env!("CARGO_BIN_EXE_morzedb-cli");

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "morzedb-cli-cluster-{label}-{}-{id}",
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

fn start_test_server(label: &str) -> (DbnodeServer, TempDir) {
    let dir = TempDir::new(label);
    let cfg = DbnodeConfig {
        node_id: 1,
        bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        data_dir: dir.path.clone(),
        lanes: 1,
        ..DbnodeConfig::default()
    };
    let (server, _store) = DbnodeServer::start_in_memory(cfg).expect("start dbnode server");
    (server, dir)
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
fn cluster_command_mode_table_json_csv() {
    let (mut server, _dir) = start_test_server("modes");
    let addr = server.local_addr().to_string();

    let setup = "\
        CREATE TABLE GROUP kv_range SHARD BY RANGE; \
        CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP kv_range; \
        INSERT INTO tenants VALUES (1, 'acme, \"inc\"'); \
        INSERT INTO tenants VALUES (2, 'beta'); \
        SELECT tenant_id, name FROM tenants ORDER BY tenant_id;";

    let out_tbl = run_cli(&["--anchor", &addr, "--mode", "table", "-c", setup]);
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
        "--anchor",
        &addr,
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
        "--anchor",
        &addr,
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

    server.shutdown();
}

#[test]
fn cluster_script_file_with_begin_savepoint_rollback_to_commit() {
    let (mut server, dir) = start_test_server("script");
    let addr = server.local_addr().to_string();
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
        "--anchor",
        &addr,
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

    // Verify in a separate CLI invocation that the committed state persists on the server.
    let check = run_cli(&[
        "--anchor",
        &addr,
        "--mode",
        "json",
        "-c",
        "SELECT order_id FROM orders ORDER BY order_id;",
    ]);
    assert!(
        check.status.success(),
        "check failed: {}",
        String::from_utf8_lossy(&check.stderr)
    );
    let parsed2: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&check.stdout).trim()).expect("json");
    let arr2 = parsed2.as_array().expect("array");
    assert_eq!(arr2.len(), 2);
    assert_eq!(arr2[0]["order_id"], 10);
    assert_eq!(arr2[1]["order_id"], 30);

    server.shutdown();
}

#[test]
fn cluster_repl_slash_commands_via_stdin_pipe() {
    let (mut server, _dir) = start_test_server("slash");
    let addr = server.local_addr().to_string();

    let session = "\
\\health
\\shards
\\groups
\\outbox
\\outbox 1
\\use 1 0
\\scan 1 - + 10
\\fsck
\\compact 1 --major --rewrite-clamped
\\split 1 500
\\shards
\\q
";
    let out = run_cli_stdin(&["--anchor", &addr], session);
    assert!(
        out.status.success(),
        "repl failed: stdout=\n{}\nstderr=\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.trim().is_empty(), "unexpected stderr: {stderr}");

    assert!(stdout.contains("| node_id |"), "missing health:\n{stdout}");
    assert!(stdout.contains("| shard_id |"), "missing shards:\n{stdout}");
    assert!(stdout.contains("| group_id |"), "missing groups:\n{stdout}");
    assert!(
        stdout.contains("max_outbox_seq") && stdout.contains("watermarks"),
        "missing live outbox:\n{stdout}"
    );
    assert!(
        !stdout.contains("(untracked)"),
        "outbox should be live, not untracked:\n{stdout}"
    );
    assert!(stdout.contains("active route:"), "missing \\use:\n{stdout}");
    assert!(stdout.contains("| shard_bounds |"), "missing fsck:\n{stdout}");
    assert!(stdout.contains("split shard 1"), "missing split:\n{stdout}");
    assert!(
        stdout.contains("compacted shard 1 (major=true"),
        "missing compact --major:\n{stdout}"
    );

    server.shutdown();
}

#[test]
fn cluster_unreachable_anchor_exits_nonzero() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let dead_addr = listener.local_addr().expect("local addr").to_string();
    drop(listener);

    let out = run_cli(&["--anchor", &dead_addr, "-c", "SELECT 1;"]);
    assert!(
        !out.status.success(),
        "expected non-zero exit for unreachable anchor"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("failed to connect") || stderr.contains("error"),
        "expected clear stderr error, got: {stderr}"
    );
}

#[test]
fn cluster_use_and_shard_blocked_during_active_tx() {
    let (mut server, _dir) = start_test_server("tx_switch_blocked");
    let addr = server.local_addr().to_string();

    let session = "\
BEGIN;
\\use 1 0
\\shard 1
ROLLBACK;
\\use 1 0
\\q
";
    let out = run_cli_stdin(&["--anchor", &addr], session);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("cannot switch active route with \\use while a transaction is active"),
        "missing \\use block error in stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("cannot switch active shard with \\shard while a transaction is active"),
        "missing \\shard block error in stderr:\n{stderr}"
    );
    assert!(
        stdout.contains("active route:"),
        "expected \\use to succeed after ROLLBACK:\n{stdout}"
    );

    server.shutdown();
}

#[test]
fn cluster_stats_scan_cf_and_outbox_commands() {
    let (mut server, _dir) = start_test_server("stats_scan_cf");
    let addr = server.local_addr().to_string();

    let session = "\
\\stats
\\metrics
\\scan 1 - + 10 --cf 0
\\scan 1 - + --cf=0 5
\\skipscan 1 2 - 10 --cf 0
\\outbox 1
\\q
";
    let out = run_cli_stdin(&["--anchor", &addr], session);
    assert!(
        out.status.success(),
        "cluster stats/scan --cf failed: stdout=\n{}\nstderr=\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("open_shards"), "missing \\stats open_shards:\n{stdout}");
    assert!(stdout.contains("route_epoch"), "missing \\stats route_epoch:\n{stdout}");
    assert!(stdout.contains("overloaded"), "missing \\stats overloaded:\n{stdout}");
    assert!(stdout.contains("watermarks"), "missing \\outbox watermarks:\n{stdout}");

    server.shutdown();
}

#[test]
fn cli_cnode_anchor_help_and_validation() {
    let help = run_cli(&["--help"]);
    assert!(help.status.success());
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    assert!(help_stdout.contains("--cnode-anchor"));
    assert!(help_stdout.contains("--tenant-id"));

    // Empty peer list -> exit code 2
    let empty = run_cli(&["--cnode-anchor", ""]);
    assert_eq!(empty.status.code(), Some(2));

    // Malformed peer syntax -> exit code 2
    let bad = run_cli(&["--cnode-anchor", "not-a-socket-addr"]);
    assert_eq!(bad.status.code(), Some(2));

    // Duplicate explicit peer ID -> exit code 2
    let dup = run_cli(&["--cnode-anchor", "1=127.0.0.1:7000,1=127.0.0.1:7001"]);
    assert_eq!(dup.status.code(), Some(2));

    // Both --anchor and --cnode-anchor -> exit code 2
    let both = run_cli(&[
        "--anchor",
        "127.0.0.1:9400",
        "--cnode-anchor",
        "127.0.0.1:7000",
    ]);
    assert_eq!(both.status.code(), Some(2));

    // --tenant-id without --cnode-anchor -> exit code 2
    let orphan_tenant = run_cli(&["--tenant-id", "acme"]);
    assert_eq!(orphan_tenant.status.code(), Some(2));

    // Invalid tenant-id characters -> exit code 2
    let bad_tenant = run_cli(&["--cnode-anchor", "127.0.0.1:7000", "--tenant-id", "a/b"]);
    assert_eq!(bad_tenant.status.code(), Some(2));

    // Overlong tenant-id (> 128 bytes) -> exit code 2
    let long_tenant = "a".repeat(129);
    let too_long = run_cli(&[
        "--cnode-anchor",
        "127.0.0.1:7000",
        "--tenant-id",
        &long_tenant,
    ]);
    assert_eq!(too_long.status.code(), Some(2));
}
