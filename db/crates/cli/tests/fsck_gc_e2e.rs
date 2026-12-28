//! Multi-process end-to-end test verifying `morzedb-cli fsck --gc-orphans`
//! against real `cnode`, `snode` (`--mem`), `lfsnode`, and `dbnode` subprocesses,
//! including persisted `temp_pins.bin` survival across `dbnode` restart.

use std::fs::{self, File};
use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;
use morzedb_cli::fsck::{check_db_metadata, gc_orphans};
use morzedb_dbnode::{now_ms, temp_pins_path, DbFsBackend, DbnodeRpcClient, LfsFsBackend};
use morzedb_proto::{RpcRequest, RpcResponse, SqlValue};

const TENANT: &str = "default";
const AUTH_TOKEN: &str = "fsck-gc-e2e-token";
const RPC_TIMEOUT: Duration = Duration::from_secs(15);

struct ChildGuard(Vec<(String, Child)>);

impl ChildGuard {
    fn push(&mut self, name: impl Into<String>, child: Child) {
        self.0.push((name.into(), child));
    }

    fn stop_named(&mut self, name: &str) {
        if let Some(pos) = self.0.iter().position(|(n, _)| n == name) {
            let (_, mut child) = self.0.remove(pos);
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for (_, mut child) in self.0.drain(..).rev() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn require_bin(env_var: &str) -> PathBuf {
    let val = std::env::var(env_var).unwrap_or_else(|_| panic!("missing env var {env_var}"));
    assert!(!val.is_empty(), "env var {env_var} is empty");
    let path = PathBuf::from(val);
    assert!(
        path.exists(),
        "{env_var} binary does not exist: {}",
        path.display()
    );
    path
}

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral UDP port");
    sock.local_addr().unwrap().port()
}

fn wait_for_log_line(
    log_path: &Path,
    needle: &str,
    child: &mut Child,
    timeout: Duration,
    label: &str,
) {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(content) = fs::read_to_string(log_path) {
            if content.contains(needle) {
                return;
            }
        }
        if let Some(status) = child.try_wait().expect("try_wait child") {
            let content = fs::read_to_string(log_path).unwrap_or_default();
            panic!("{label} exited early with {status} before '{needle}'; log:\n{content}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for '{needle}' from {label}; log:\n{}",
            fs::read_to_string(log_path).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn spawn_dbnode(
    dbnode_bin: &Path,
    config_path: &Path,
    anchor_path: &Path,
    stdout_log: &Path,
    stderr_log: &Path,
) -> Child {
    let stdout = File::create(stdout_log).expect("create dbnode stdout log");
    let stderr = File::create(stderr_log).expect("create dbnode stderr log");
    Command::new(dbnode_bin)
        .args([
            "--config",
            config_path.to_str().unwrap(),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
        ])
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .expect("spawn dbnode")
}

fn connect_dbnode_with_retry(addr: SocketAddr, timeout: Duration) -> DbnodeRpcClient {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(mut client) = DbnodeRpcClient::connect(addr, Some(AUTH_TOKEN.as_bytes().to_vec()))
        {
            if let Ok(RpcResponse::Hello {
                authenticated: true,
                ..
            }) = client.hello(AUTH_TOKEN.as_bytes().to_vec(), TENANT, Duration::from_secs(5))
            {
                return client;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out connecting/authenticating to dbnode at {addr}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn int_val(v: &SqlValue) -> i64 {
    match v {
        SqlValue::Int(i) => *i,
        other => panic!("expected SqlValue::Int, got {other:?}"),
    }
}

fn text_val(v: &SqlValue) -> &str {
    match v {
        SqlValue::Text(s) => s.as_str(),
        other => panic!("expected SqlValue::Text, got {other:?}"),
    }
}

#[test]
fn multiprocess_fsck_gc_orphans_with_seen_state_and_temp_pins() {
    let cnode_bin = require_bin("MORZE_CNODE_BIN");
    let snode_bin = require_bin("MORZE_SNODE_BIN");
    let lfsnode_bin = require_bin("MORZE_LFSNODE_BIN");
    let dbnode_bin = require_bin("MORZE_DBNODE_BIN");
    let cli_bin = require_bin("MORZE_MORZEDB_CLI_BIN");

    let tmp_dir = std::env::temp_dir().join(format!(
        "morzedb_fsck_gc_e2e_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir).expect("create temp dir");
    let _tmp_guard = TempDirGuard(tmp_dir.clone());
    let mut children = ChildGuard(Vec::new());

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xF5C0_0000_0000_0001_u128 ^ (std::process::id() as u128),
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: Some(AUTH_TOKEN.to_string()),
        raft_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    // 1. Spawn cnode subprocess.
    let cnode_log = tmp_dir.join("cnode-1.log");
    let cnode_child = Command::new(&cnode_bin)
        .args([
            "serve",
            "--id",
            "1",
            "--anchor",
            anchor_path.to_str().unwrap(),
            "--bind",
            &format!("127.0.0.1:{cnode_port}"),
            "--data",
            tmp_dir.join("cnode-1.redb").to_str().unwrap(),
        ])
        .stdout(Stdio::from(File::create(&cnode_log).expect("cnode log")))
        .stderr(Stdio::from(
            File::create(tmp_dir.join("cnode-1.err")).expect("cnode err"),
        ))
        .spawn()
        .expect("spawn cnode");
    children.push("cnode-1", cnode_child);

    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "cnode leader timeout");
        std::thread::sleep(Duration::from_millis(50));
    }

    // 2. Spawn 3 --mem snode subprocesses.
    for i in 1..=3u64 {
        let port = free_udp_port();
        let child = Command::new(&snode_bin)
            .args([
                "--mem",
                "--bearer",
                "udp",
                "--lanes",
                "1",
                "--mtu",
                "4096",
                "--bind-ip",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--cnode-anchor",
                anchor_path.to_str().unwrap(),
                "--node-id",
                &i.to_string(),
                "--rack",
                &format!("rack-{i}"),
            ])
            .stdout(Stdio::from(
                File::create(tmp_dir.join(format!("snode-{i}.log"))).expect("snode log"),
            ))
            .stderr(Stdio::from(
                File::create(tmp_dir.join(format!("snode-{i}.err"))).expect("snode err"),
            ))
            .spawn()
            .expect("spawn snode");
        children.push(format!("snode-{i}"), child);
    }

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "snodes failed to register");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Create pool 1 before lfsnode root initialization.
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "db-pool".to_string(), policy, 64)
        .expect("create pool 1");

    // 3. Spawn lfsnode subprocess.
    let lfs_port = free_udp_port();
    let lfs_log = tmp_dir.join("lfsnode-1.log");
    let mut lfs_child = Command::new(&lfsnode_bin)
        .args([
            "--id",
            "1",
            "--bind",
            &format!("127.0.0.1:{lfs_port}"),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--lanes",
            "1",
        ])
        .stdout(Stdio::from(File::create(&lfs_log).expect("lfsnode log")))
        .stderr(Stdio::from(
            File::create(tmp_dir.join("lfsnode-1.err")).expect("lfsnode err"),
        ))
        .spawn()
        .expect("spawn lfsnode");
    wait_for_log_line(
        &lfs_log,
        "ready lfsnode ",
        &mut lfs_child,
        Duration::from_secs(20),
        "lfsnode-1",
    );
    children.push("lfsnode-1", lfs_child);

    let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = fs.discover_nodes() {
            if !nodes.is_empty() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "lfsnode failed to register");
        std::thread::sleep(Duration::from_millis(50));
    }
    fs.init_root(1).expect("init_root");

    // 4. Spawn dbnode-1 subprocess with bootstrap_default_shard = true.
    let db_port = free_udp_port();
    let db_addr: SocketAddr = format!("127.0.0.1:{db_port}").parse().unwrap();
    let db_cfg_path = tmp_dir.join("dbnode-1.toml");
    let db_cfg = format!(
        r#"node_id = 1
tenant_id = "{TENANT}"
bind_addr = "{db_addr}"
lanes = 1
lease_ttl_ms = 10000
bootstrap_default_shard = true
auth_token = "{AUTH_TOKEN}"
failover_poll_ms = 0

[lsm]
num_levels = 4
block_size = 512
l0_compaction_trigger = 2
level_size_base_bytes = 65536
target_sst_bytes = 8192
max_cached_bytes = 1048576
max_meta_cache_bytes = 1048576
"#
    );
    fs::write(&db_cfg_path, db_cfg).expect("write dbnode-1.toml");

    let db_log_1 = tmp_dir.join("dbnode-1-run1.log");
    let db_err_1 = tmp_dir.join("dbnode-1-run1.err");
    let mut db_child = spawn_dbnode(&dbnode_bin, &db_cfg_path, &anchor_path, &db_log_1, &db_err_1);
    wait_for_log_line(
        &db_log_1,
        "ready dbnode 1 ",
        &mut db_child,
        Duration::from_secs(20),
        "dbnode-1 (run 1)",
    );
    children.push("dbnode-1", db_child);

    // 5. Connect, create table, insert rows, compact so real SST + manifest exist on LFS.
    let mut client = connect_dbnode_with_retry(db_addr, Duration::from_secs(15));
    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "default".to_string(),
                    ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL)"
                        .to_string(),
                    client_instance_id: 1,
                    request_id: 1,
                },
                RPC_TIMEOUT,
            )
            .expect("DDL items"),
        RpcResponse::Ddl { .. }
    ));
    assert!(matches!(
        client
            .call(
                RpcRequest::Exec {
                    shard_id: 1,
                    route_epoch: 0,
                    client_instance_id: 1,
                    request_id: 2,
                    sql: "INSERT INTO items VALUES (1, 'one'), (2, 'two')".to_string(),
                    params: Vec::new(),
                },
                RPC_TIMEOUT,
            )
            .expect("INSERT items"),
        RpcResponse::Exec {
            rows_affected: 2,
            ..
        }
    ));
    assert!(matches!(
        client
            .call(
                RpcRequest::Compact {
                    shard_id: 1,
                    cf_id: None,
                    force_rewrite_clamped: false,
                    major: false,
                },
                RPC_TIMEOUT,
            )
            .expect("Compact shard 1"),
        RpcResponse::Compact { .. }
    ));

    // 6. Upload two synthetic orphan SST files on LFS.
    let backend = std::sync::Arc::new(
        LfsFsBackend::from_anchor(anchor.clone()).expect("LfsFsBackend::from_anchor"),
    );
    let pinned_orphan = "/morzedb/default/shards/0000000000000001/sst/00000000000000010000000000009998.sst";
    let unpinned_orphan = "/morzedb/default/shards/0000000000000001/sst/00000000000000010000000000009999.sst";
    backend
        .mkdir_p("/morzedb/default/shards/0000000000000001/sst")
        .expect("mkdir_p sst dir");
    backend
        .put_file(pinned_orphan, b"synthetic-pinned-orphan")
        .expect("put pinned orphan");
    backend
        .put_file(unpinned_orphan, b"synthetic-unpinned-orphan")
        .expect("put unpinned orphan");

    // 7. Pin pinned_orphan via RPC and wait for temp_pins.bin to persist on LFS.
    assert!(matches!(
        client
            .call(
                RpcRequest::TempPin {
                    target_hash: pinned_orphan.as_bytes().to_vec(),
                    ttl_ms: 120_000,
                    client_instance_id: 1,
                    request_id: 100,
                },
                RPC_TIMEOUT,
            )
            .expect("TempPin"),
        RpcResponse::TempPin { .. }
    ));

    let pins_path = temp_pins_path(TENANT);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if backend.read_file(&pins_path).is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for persisted temp_pins.bin at {pins_path}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    // 8. Stop and restart dbnode-1 to verify temp_pins.bin survives restart.
    drop(client);
    children.stop_named("dbnode-1");

    let db_log_2 = tmp_dir.join("dbnode-1-run2.log");
    let db_err_2 = tmp_dir.join("dbnode-1-run2.err");
    let mut db_child_2 =
        spawn_dbnode(&dbnode_bin, &db_cfg_path, &anchor_path, &db_log_2, &db_err_2);
    wait_for_log_line(
        &db_log_2,
        "ready dbnode 1 ",
        &mut db_child_2,
        Duration::from_secs(20),
        "dbnode-1 (run 2)",
    );
    children.push("dbnode-1", db_child_2);

    // 9. Run check_db_metadata and assert healthy report.
    let fsck_backend = std::sync::Arc::new(
        LfsFsBackend::from_anchor(anchor.clone()).expect("fresh LfsFsBackend"),
    );
    let report = check_db_metadata(fsck_backend.clone() as std::sync::Arc<dyn DbFsBackend>, TENANT)
        .expect("check_db_metadata");
    assert!(
        report.is_ok(),
        "expected healthy fsck report, got:\n{}",
        report.format_human()
    );

    // 10. Library dry-run gc_orphans.
    let dry = gc_orphans(TENANT, backend.as_ref(), now_ms(), false).expect("gc_orphans dry-run");
    assert!(
        dry.pinned_skipped.iter().any(|p| p == pinned_orphan),
        "expected pinned_orphan in pinned_skipped: {:?}",
        dry.pinned_skipped
    );
    assert!(
        dry.orphan_files.iter().any(|p| p == unpinned_orphan),
        "expected unpinned_orphan in orphan_files: {:?}",
        dry.orphan_files
    );
    assert!(
        dry.deleted_files.is_empty(),
        "dry-run must not delete files: {:?}",
        dry.deleted_files
    );
    assert!(backend.read_file(pinned_orphan).is_ok());
    assert!(backend.read_file(unpinned_orphan).is_ok());

    // 11. Invoke real morzedb-cli binary with fsck --gc-orphans --json (dry-run).
    let cli_out = Command::new(&cli_bin)
        .args([
            "fsck",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--tenant",
            TENANT,
            "--gc-orphans",
            "--json",
        ])
        .output()
        .expect("run morzedb-cli fsck --gc-orphans --json");
    assert!(
        cli_out.status.success(),
        "morzedb-cli failed ({}): stderr:\n{}",
        cli_out.status,
        String::from_utf8_lossy(&cli_out.stderr)
    );
    let stdout_str = String::from_utf8(cli_out.stdout).expect("utf8 stdout");
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout_str).expect("CLI output must be a single valid JSON object");
    let gc_json = &parsed["orphan_gc"];
    let orphan_arr = gc_json["orphan_files"]
        .as_array()
        .expect("orphan_files array");
    let pinned_arr = gc_json["pinned_skipped"]
        .as_array()
        .expect("pinned_skipped array");
    assert!(
        orphan_arr.iter().any(|v| v.as_str() == Some(unpinned_orphan)),
        "CLI JSON missing unpinned_orphan in orphan_files: {parsed}"
    );
    assert!(
        pinned_arr.iter().any(|v| v.as_str() == Some(pinned_orphan)),
        "CLI JSON missing pinned_orphan in pinned_skipped: {parsed}"
    );

    // 12. Real two-pass morzedb-cli apply with --seen-state and --gc-grace-ms 200.
    let seen_state_path = tmp_dir.join("orphan-seen.json");
    let pass1_out = Command::new(&cli_bin)
        .args([
            "fsck",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--tenant",
            TENANT,
            "--gc-orphans",
            "--apply",
            "--seen-state",
            seen_state_path.to_str().unwrap(),
            "--gc-grace-ms",
            "200",
            "--json",
        ])
        .output()
        .expect("run morzedb-cli pass 1");
    assert!(
        pass1_out.status.success(),
        "morzedb-cli pass 1 failed ({}): stderr:\n{}",
        pass1_out.status,
        String::from_utf8_lossy(&pass1_out.stderr)
    );
    let pass1_str = String::from_utf8(pass1_out.stdout).expect("utf8 pass1 stdout");
    let pass1_json: serde_json::Value =
        serde_json::from_str(&pass1_str).expect("pass 1 single valid JSON object");
    assert!(
        pass1_json["orphan_gc"]["grace_skipped"]
            .as_array()
            .expect("grace_skipped array")
            .iter()
            .any(|v| v.as_str() == Some(unpinned_orphan)),
        "expected unpinned_orphan in grace_skipped on pass 1: {pass1_json}"
    );
    assert!(
        pass1_json["orphan_gc"]["deleted_files"]
            .as_array()
            .expect("deleted_files array")
            .is_empty(),
        "pass 1 must not delete files inside grace window: {pass1_json}"
    );
    assert!(backend.read_file(pinned_orphan).is_ok());
    assert!(backend.read_file(unpinned_orphan).is_ok());

    std::thread::sleep(Duration::from_millis(250));

    let pass2_out = Command::new(&cli_bin)
        .args([
            "fsck",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--tenant",
            TENANT,
            "--gc-orphans",
            "--apply",
            "--seen-state",
            seen_state_path.to_str().unwrap(),
            "--gc-grace-ms",
            "200",
            "--json",
        ])
        .output()
        .expect("run morzedb-cli pass 2");
    assert!(
        pass2_out.status.success(),
        "morzedb-cli pass 2 failed ({}): stderr:\n{}",
        pass2_out.status,
        String::from_utf8_lossy(&pass2_out.stderr)
    );
    let pass2_str = String::from_utf8(pass2_out.stdout).expect("utf8 pass2 stdout");
    let pass2_json: serde_json::Value =
        serde_json::from_str(&pass2_str).expect("pass 2 single valid JSON object");
    assert!(
        pass2_json["orphan_gc"]["deleted_files"]
            .as_array()
            .expect("deleted_files array")
            .iter()
            .any(|v| v.as_str() == Some(unpinned_orphan)),
        "expected unpinned_orphan deleted on pass 2: {pass2_json}"
    );
    assert!(
        pass2_json["orphan_gc"]["pinned_skipped"]
            .as_array()
            .expect("pinned_skipped array")
            .iter()
            .any(|v| v.as_str() == Some(pinned_orphan)),
        "expected pinned_orphan skipped on pass 2: {pass2_json}"
    );
    assert!(backend.read_file(pinned_orphan).is_ok());
    assert!(backend.read_file(unpinned_orphan).is_err());

    // 13. Verify data survives on restarted dbnode-1.
    let mut client2 = connect_dbnode_with_retry(db_addr, Duration::from_secs(15));
    let rows = match client2
        .call(
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT id, val FROM items ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 100,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("SELECT items")
    {
        RpcResponse::Query { rows, .. } => rows,
        other => panic!("expected RpcResponse::Query, got {other:?}"),
    };
    let parsed: Vec<(i64, String)> = rows
        .iter()
        .map(|r| (int_val(&r.values[0]), text_val(&r.values[1]).to_string()))
        .collect();
    assert_eq!(
        parsed,
        vec![(1, "one".to_string()), (2, "two".to_string())]
    );
}
