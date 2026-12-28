//! Real multi-process cluster E2E & `SIGKILL` failover test.
//!
//! Spawns real `morze` binaries (`cnode` and `snode`) and two real `morzedb`
//! `mdnode` binaries connected via `--cnode-anchor` and TOML `--config`,
//! exercises HTTP endpoints (`/healthz`, `/readyz`, `/metrics`), drives real
//! `morzedb-client` SQL/DDL/batch/compact traffic against `mdnode-1`, then
//! `SIGKILL`s `mdnode-1` and verifies autonomous lease-expiry failover to
//! `mdnode-2` with committed SQL rows intact.

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use morze_cnode_client::CnodeClient;
use morze_cnode_proto::map::{PoolPolicy, ProtectionSpec};
use morze_cnode_proto::wire::{Anchor, AnchorPeer};
use morze_snode_client::SnodeClient;
use morzedb_client::{ClientConfig, MorzeDb, SqlValue};
use morzedb_mdnode::chunk_id::temp_pins_chunk_id;
use morzedb_mdnode::{ClusterMetaStore, RealClusterStore, TempPinTable};

const MORZE_CNODE_BIN: &str = "/home/mtanski/projects/morze/target/debug/cnode";
const MORZE_SNODE_BIN: &str = "/home/mtanski/projects/morze/target/debug/snode";
const MORZEDB_MDNODE_BIN: &str = "/home/mtanski/projects/morzedb/target/debug/mdnode";
const MORZEDB_FSCK_BIN: &str = "/home/mtanski/projects/morzedb/target/debug/morzedb-fsck";

struct ChildEntry {
    name: &'static str,
    child: Child,
}

/// RAII guard that unconditionally kills and reaps every spawned child process
/// and removes the unique temporary directory on drop (including on panic).
struct ChildGuard {
    children: Vec<ChildEntry>,
    tmp_dir: PathBuf,
}

impl ChildGuard {
    fn new(tmp_dir: PathBuf) -> Self {
        Self {
            children: Vec::new(),
            tmp_dir,
        }
    }

    fn push(&mut self, name: &'static str, child: Child) {
        self.children.push(ChildEntry { name, child });
    }

    /// `SIGKILL` and reap the named child process, returning its `ExitStatus`.
    fn kill_and_wait(&mut self, name: &str) -> std::process::ExitStatus {
        let idx = self
            .children
            .iter()
            .position(|c| c.name == name)
            .unwrap_or_else(|| panic!("child '{name}' not found in ChildGuard"));
        let mut entry = self.children.remove(idx);
        let _ = entry.child.kill();
        entry
            .child
            .wait()
            .unwrap_or_else(|e| panic!("wait failed for '{name}': {e}"))
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for mut entry in self.children.drain(..).rev() {
            let _ = entry.child.kill();
            let _ = entry.child.wait();
        }
        let _ = fs::remove_dir_all(&self.tmp_dir);
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral UDP port");
    sock.local_addr().expect("UDP local_addr").port()
}

fn free_tcp_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral TCP port");
    listener.local_addr().expect("TCP local_addr").port()
}

fn http_get(addr: SocketAddr, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    stream.flush().map_err(|e| format!("flush: {e}"))?;
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response: {raw:?}"))?;
    let status_line = head.lines().next().unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("missing status code in '{status_line}'"))?
        .parse::<u16>()
        .map_err(|e| format!("invalid status code in '{status_line}': {e}"))?;
    Ok((code, body.to_string()))
}

fn wait_http_200(addr: SocketAddr, path: &str, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    let mut last_err = String::new();
    while Instant::now() < deadline {
        match http_get(addr, path) {
            Ok((200, body)) => return body,
            Ok((code, body)) => {
                last_err = format!("HTTP {code}: {body}");
            }
            Err(e) => {
                last_err = e;
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for HTTP 200 on http://{addr}{path}: {last_err}");
}

fn read_tail(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|_| "<missing>".to_string())
}

fn write_mdnode_toml(
    path: &Path,
    node_id: u64,
    tenant_id: &str,
    pool_id: u32,
    cluster_uuid: u128,
    bind_addr: SocketAddr,
    metrics_bind: SocketAddr,
    data_dir: &Path,
    lease_ttl_ms: u64,
    failover_poll_ms: u64,
) {
    let toml = format!(
        r#"node_id = {node_id}
tenant_id = "{tenant_id}"
pool_id = {pool_id}
cluster_uuid = "{cluster_uuid}"
bind_addr = "{bind_addr}"
data_dir = "{}"
lanes = 1
lease_ttl_ms = {lease_ttl_ms}
metrics_bind = "{metrics_bind}"
log_level = "debug"
failover_poll_ms = {failover_poll_ms}
"#,
        data_dir.display()
    );
    fs::write(path, toml).expect("write mdnode TOML config");
}

#[test]
fn multiprocess_cluster_e2e_and_sigkill_failover() {
    let cnode_bin = PathBuf::from(MORZE_CNODE_BIN);
    let snode_bin = PathBuf::from(MORZE_SNODE_BIN);
    let mdnode_bin = PathBuf::from(MORZEDB_MDNODE_BIN);
    assert!(
        cnode_bin.exists(),
        "missing cnode binary at {}",
        cnode_bin.display()
    );
    assert!(
        snode_bin.exists(),
        "missing snode binary at {}",
        snode_bin.display()
    );
    assert!(
        mdnode_bin.exists(),
        "missing mdnode binary at {}",
        mdnode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "morzedb_mp_e2e_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir).expect("create tmp_dir");

    let mut guard = ChildGuard::new(tmp_dir.clone());

    let cluster_uuid: u128 = 0x1A2B_3C4D_5E6F_7701;
    let tenant_id = "e2e";
    let pool_id: u32 = 1;
    let lease_ttl_ms: u64 = 1_500;
    let failover_poll_ms: u64 = 100;

    // 1. Write anchor.json for a single-node cnode Raft cluster.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    // 2. Spawn real cnode serve.
    let cnode_log_path = tmp_dir.join("cnode.stderr.log");
    let cnode_err = fs::File::create(&cnode_log_path).expect("create cnode log");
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
        .stdout(Stdio::null())
        .stderr(Stdio::from(cnode_err))
        .spawn()
        .expect("spawn cnode");
    guard.push("cnode", cnode_child);

    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let cnode_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        if Instant::now() >= cnode_deadline {
            panic!(
                "cnode failed to elect leader; stderr:\n{}",
                read_tail(&cnode_log_path)
            );
        }
        thread::sleep(Duration::from_millis(50));
    }

    // 3. Spawn real snode (--mem) and wait for registration.
    let snode_port = free_udp_port();
    let snode_log_path = tmp_dir.join("snode.stderr.log");
    let snode_err = fs::File::create(&snode_log_path).expect("create snode log");
    let snode_child = Command::new(&snode_bin)
        .args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &snode_port.to_string(),
            "--lanes",
            "1",
            "--mem",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--node-id",
            "1",
            "--rack",
            "rack-1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(snode_err))
        .spawn()
        .expect("spawn snode");
    guard.push("snode", snode_child);

    let snode_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if !map.nodes.is_empty() {
                break;
            }
        }
        if Instant::now() >= snode_deadline {
            panic!(
                "snode failed to register; stderr:\n{}",
                read_tail(&snode_log_path)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }

    // 4. Create pool 1 with Replicate { n: 1, w: 1 }.
    let rep11 = ProtectionSpec::Replicate { n: 1, w: 1 };
    let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": rep11,
        "allowed_protections": [rep11],
        "max_bytes": null,
        "domain_constraints": [],
        "is_meta": true
    }))
    .expect("construct PoolPolicy");
    cnode_client
        .create_pool(pool_id, "mdnode-e2e".to_string(), policy, 64)
        .expect("create pool 1");

    // 5. Spawn real mdnode-1 (so it initializes root_meta_shard and claims shard 0/1).
    let md1_bind: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
    let md1_metrics: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
    let md1_dir = tmp_dir.join("mdnode-1");
    let md1_cfg_path = tmp_dir.join("mdnode-1.toml");
    let md1_err_path = tmp_dir.join("mdnode-1.stderr.log");
    write_mdnode_toml(
        &md1_cfg_path,
        1,
        tenant_id,
        pool_id,
        cluster_uuid,
        md1_bind,
        md1_metrics,
        &md1_dir,
        lease_ttl_ms,
        failover_poll_ms,
    );
    let md1_err = fs::File::create(&md1_err_path).expect("create mdnode-1 log");
    let md1_child = Command::new(&mdnode_bin)
        .args([
            "--config",
            md1_cfg_path.to_str().unwrap(),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--tenant-id",
            tenant_id,
            "--pool-id",
            &pool_id.to_string(),
            "--cluster-uuid",
            &cluster_uuid.to_string(),
            "--metrics-bind",
            &md1_metrics.to_string(),
            "--log-level",
            "debug",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(md1_err))
        .spawn()
        .expect("spawn mdnode-1");
    guard.push("mdnode-1", md1_child);

    // 6. Verify mdnode-1 HTTP /healthz, /readyz, /metrics.
    wait_http_200(md1_metrics, "/healthz", Duration::from_secs(10));
    wait_http_200(md1_metrics, "/readyz", Duration::from_secs(10));
    let metrics_before = wait_http_200(md1_metrics, "/metrics", Duration::from_secs(10));
    assert!(
        metrics_before.contains("mdnode_requests_total"),
        "expected mdnode_requests_total in /metrics, got:\n{metrics_before}"
    );

    // 7. Spawn real mdnode-2 connected to the same cnode/snode cluster.
    let md2_bind: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
    let md2_metrics: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
    let md2_dir = tmp_dir.join("mdnode-2");
    let md2_cfg_path = tmp_dir.join("mdnode-2.toml");
    let md2_err_path = tmp_dir.join("mdnode-2.stderr.log");
    write_mdnode_toml(
        &md2_cfg_path,
        2,
        tenant_id,
        pool_id,
        cluster_uuid,
        md2_bind,
        md2_metrics,
        &md2_dir,
        lease_ttl_ms,
        failover_poll_ms,
    );
    let md2_err = fs::File::create(&md2_err_path).expect("create mdnode-2 log");
    let md2_child = Command::new(&mdnode_bin)
        .args([
            "--config",
            md2_cfg_path.to_str().unwrap(),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--tenant-id",
            tenant_id,
            "--pool-id",
            &pool_id.to_string(),
            "--cluster-uuid",
            &cluster_uuid.to_string(),
            "--metrics-bind",
            &md2_metrics.to_string(),
            "--log-level",
            "debug",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(md2_err))
        .spawn()
        .expect("spawn mdnode-2");
    guard.push("mdnode-2", md2_child);

    wait_http_200(md2_metrics, "/healthz", Duration::from_secs(10));
    wait_http_200(md2_metrics, "/readyz", Duration::from_secs(10));
    let md2_metrics_body = wait_http_200(md2_metrics, "/metrics", Duration::from_secs(10));
    assert!(
        md2_metrics_body.contains("mdnode_requests_total"),
        "expected mdnode_requests_total in mdnode-2 /metrics, got:\n{md2_metrics_body}"
    );

    // 8. Drive real morzedb-client traffic against mdnode-1.
    let db1 = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![md1_bind.to_string()],
        request_timeout: Duration::from_secs(10),
        max_retries: 5,
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(250),
        auth_token: None,
    })
    .unwrap_or_else(|e| {
        panic!(
            "MorzeDb::connect(mdnode-1) failed: {e}\nmd1 stderr:\n{}",
            read_tail(&md1_err_path)
        )
    });

    db1.register_group("users", 1);
    db1.exec_ddl("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .expect("exec_ddl CREATE TABLE users");

    let part1 = db1.partition("users", b"k1");
    let inserted = part1
        .exec(
            "INSERT INTO users (id, name) VALUES (?1, ?2)",
            vec![SqlValue::Int(1), SqlValue::Text("alice".to_string())],
        )
        .expect("INSERT alice");
    assert_eq!(inserted, 1);

    let batch_res = part1
        .exec_batch(
            vec![
                (
                    "INSERT INTO users (id, name) VALUES (?1, ?2)".to_string(),
                    vec![SqlValue::Int(2), SqlValue::Text("bob".to_string())],
                ),
                (
                    "INSERT INTO users (id, name) VALUES (?1, ?2)".to_string(),
                    vec![SqlValue::Int(3), SqlValue::Text("carol".to_string())],
                ),
            ],
            1001,
        )
        .expect("exec_batch insert bob & carol");
    assert_eq!(batch_res.results.len(), 2);

    let rows = part1
        .query("SELECT id, name FROM users ORDER BY id", Vec::new())
        .expect("query users on mdnode-1");
    assert_eq!(rows.len(), 3, "expected 3 rows on mdnode-1, got {rows:?}");
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 1);
    assert_eq!(rows[0].get::<String>(1).unwrap(), "alice");
    assert_eq!(rows[1].get::<i64>(0).unwrap(), 2);
    assert_eq!(rows[1].get::<String>(1).unwrap(), "bob");
    assert_eq!(rows[2].get::<i64>(0).unwrap(), 3);
    assert_eq!(rows[2].get::<String>(1).unwrap(), "carol");

    let _compact = db1
        .compact_shard_with_options(1, None, false, false)
        .expect("compact_shard_with_options(1, None, false, false)");

    // Give mdnode-1's background thread a moment to persist the updated ShardZero snapshot.
    thread::sleep(Duration::from_millis(150));

    // Confirm /metrics reflects handled requests on mdnode-1.
    let metrics_after = wait_http_200(md1_metrics, "/metrics", Duration::from_secs(5));
    let req_total: u64 = metrics_after
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            if line.starts_with('#') {
                return None;
            }
            let rest = line.strip_prefix("mdnode_requests_total")?;
            if !(rest.starts_with(' ') || rest.starts_with('\t') || rest.starts_with('{')) {
                return None;
            }
            rest.split_whitespace().last()?.parse::<u64>().ok()
        })
        .sum();
    assert!(
        req_total > 0,
        "expected mdnode_requests_total > 0 after traffic, got {req_total}\n{metrics_after}"
    );

    // Verify no split-brain before SIGKILL: mdnode-2 must agree mdnode-1 owns shard 1.
    let db2 = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![md2_bind.to_string()],
        request_timeout: Duration::from_secs(10),
        max_retries: 5,
        initial_backoff: Duration::from_millis(25),
        max_backoff: Duration::from_millis(300),
        auth_token: None,
    })
    .unwrap_or_else(|e| {
        panic!(
            "MorzeDb::connect(mdnode-2) failed: {e}\nmd2 stderr:\n{}",
            read_tail(&md2_err_path)
        )
    });
    let pre_failover_shards = db2.list_shards(None).expect("list_shards on mdnode-2");
    let pre_s1 = pre_failover_shards
        .iter()
        .find(|s| s.shard_id == 1)
        .expect("shard 1 present on mdnode-2 before failover");
    assert_eq!(
        pre_s1.owner_addr,
        md1_bind.to_string(),
        "split-brain: mdnode-2 thinks {} owns shard 1 before SIGKILL",
        pre_s1.owner_addr
    );

    // 9. SIGKILL mdnode-1 and verify exit.
    let kill_status = guard.kill_and_wait("mdnode-1");
    assert!(!kill_status.success(), "SIGKILL should not exit cleanly");

    // 10. Wait for mdnode-1's lease to expire and mdnode-2's autonomous watchdog to take over shard 1.

    let failover_deadline = Instant::now() + Duration::from_secs(15);
    let md2_addr_str = md2_bind.to_string();
    loop {
        if let Ok(shards) = db2.list_shards(None) {
            if let Some(s1) = shards.iter().find(|s| s.shard_id == 1) {
                if s1.owner_addr == md2_addr_str {
                    break;
                }
            }
        }
        if Instant::now() >= failover_deadline {
            panic!(
                "mdnode-2 did not take over shard 1 within timeout\nmd1 stderr:\n{}\nmd2 stderr:\n{}",
                read_tail(&md1_err_path),
                read_tail(&md2_err_path)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }

    // 11. Verify committed SQL rows survive on mdnode-2 after SIGKILL failover.
    db2.register_group("users", 1);
    let part2 = db2.partition("users", b"k1");
    let rows_after = part2
        .query("SELECT id, name FROM users ORDER BY id", Vec::new())
        .unwrap_or_else(|e| {
            panic!(
                "query users on mdnode-2 after failover failed: {e}\nmd2 stderr:\n{}",
                read_tail(&md2_err_path)
            )
        });
    assert_eq!(
        rows_after.len(),
        3,
        "expected 3 surviving rows on mdnode-2, got {rows_after:?}"
    );
    assert_eq!(rows_after[0].get::<i64>(0).unwrap(), 1);
    assert_eq!(rows_after[0].get::<String>(1).unwrap(), "alice");
    assert_eq!(rows_after[1].get::<i64>(0).unwrap(), 2);
    assert_eq!(rows_after[1].get::<String>(1).unwrap(), "bob");
    assert_eq!(rows_after[2].get::<i64>(0).unwrap(), 3);
    assert_eq!(rows_after[2].get::<String>(1).unwrap(), "carol");
}

#[test]
fn multiprocess_fsck_gc_orphans_with_seen_state_and_temp_pins() {
    let cnode_bin = PathBuf::from(MORZE_CNODE_BIN);
    let snode_bin = PathBuf::from(MORZE_SNODE_BIN);
    let mdnode_bin = PathBuf::from(MORZEDB_MDNODE_BIN);
    let fsck_bin = PathBuf::from(MORZEDB_FSCK_BIN);
    assert!(
        cnode_bin.exists(),
        "missing cnode binary at {}",
        cnode_bin.display()
    );
    assert!(
        snode_bin.exists(),
        "missing snode binary at {}",
        snode_bin.display()
    );
    assert!(
        mdnode_bin.exists(),
        "missing mdnode binary at {}",
        mdnode_bin.display()
    );
    assert!(
        fsck_bin.exists(),
        "missing morzedb-fsck binary at {}",
        fsck_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "morzedb_fsck_e2e_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir).expect("create tmp_dir");

    let mut guard = ChildGuard::new(tmp_dir.clone());

    let cluster_uuid: u128 = 0x1A2B_3C4D_5E6F_7702;
    let tenant_id = "fsck-e2e";
    let pool_id: u32 = 1;
    let node_id: u64 = 1;
    let lease_ttl_ms: u64 = 5_000;
    let failover_poll_ms: u64 = 250;

    // 1. Write anchor.json and spawn real cnode.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_log_path = tmp_dir.join("cnode.stderr.log");
    let cnode_err = fs::File::create(&cnode_log_path).expect("create cnode log");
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
        .stdout(Stdio::null())
        .stderr(Stdio::from(cnode_err))
        .spawn()
        .expect("spawn cnode");
    guard.push("cnode", cnode_child);

    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let cnode_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        if Instant::now() >= cnode_deadline {
            panic!(
                "cnode failed to elect leader; stderr:\n{}",
                read_tail(&cnode_log_path)
            );
        }
        thread::sleep(Duration::from_millis(50));
    }

    // 2. Spawn real snode (--mem) and wait for registration.
    let snode_port = free_udp_port();
    let snode_log_path = tmp_dir.join("snode.stderr.log");
    let snode_err = fs::File::create(&snode_log_path).expect("create snode log");
    let snode_child = Command::new(&snode_bin)
        .args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &snode_port.to_string(),
            "--lanes",
            "1",
            "--mem",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--node-id",
            "1",
            "--rack",
            "rack-1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(snode_err))
        .spawn()
        .expect("spawn snode");
    guard.push("snode", snode_child);

    let snode_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if !map.nodes.is_empty() {
                break;
            }
        }
        if Instant::now() >= snode_deadline {
            panic!(
                "snode failed to register; stderr:\n{}",
                read_tail(&snode_log_path)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }

    // 3. Create pool 1 with Replicate { n: 1, w: 1 }.
    let rep11 = ProtectionSpec::Replicate { n: 1, w: 1 };
    let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": rep11,
        "allowed_protections": [rep11],
        "max_bytes": null,
        "domain_constraints": [],
        "is_meta": true
    }))
    .expect("construct PoolPolicy");
    cnode_client
        .create_pool(pool_id, "mdnode-fsck-e2e".to_string(), policy, 64)
        .expect("create pool 1");

    // 4. Spawn real mdnode and wait for /healthz + /readyz.
    let md_bind: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
    let md_metrics: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
    let md_dir = tmp_dir.join("mdnode-1");
    let md_cfg_path = tmp_dir.join("mdnode-1.toml");
    let md_err_path = tmp_dir.join("mdnode-1.stderr.log");
    write_mdnode_toml(
        &md_cfg_path,
        node_id,
        tenant_id,
        pool_id,
        cluster_uuid,
        md_bind,
        md_metrics,
        &md_dir,
        lease_ttl_ms,
        failover_poll_ms,
    );
    let md_err = fs::File::create(&md_err_path).expect("create mdnode-1 log");
    let md_child = Command::new(&mdnode_bin)
        .args([
            "--config",
            md_cfg_path.to_str().unwrap(),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--tenant-id",
            tenant_id,
            "--pool-id",
            &pool_id.to_string(),
            "--cluster-uuid",
            &cluster_uuid.to_string(),
            "--metrics-bind",
            &md_metrics.to_string(),
            "--log-level",
            "debug",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(md_err))
        .spawn()
        .expect("spawn mdnode-1");
    guard.push("mdnode-1", md_child);

    wait_http_200(md_metrics, "/healthz", Duration::from_secs(10));
    wait_http_200(md_metrics, "/readyz", Duration::from_secs(10));

    // 5. Create a table, insert/commit rows, and compact so real SST/manifest/WAL chunks exist.
    let db = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![md_bind.to_string()],
        request_timeout: Duration::from_secs(10),
        max_retries: 5,
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(250),
        auth_token: None,
    })
    .unwrap_or_else(|e| {
        panic!(
            "MorzeDb::connect(mdnode-1) failed: {e}\nmd stderr:\n{}",
            read_tail(&md_err_path)
        )
    });

    db.register_group("items", 1);
    db.exec_ddl("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .expect("exec_ddl CREATE TABLE items");
    let part = db.partition("items", b"k1");
    part.exec_batch(
        vec![
            (
                "INSERT INTO items (id, val) VALUES (?1, ?2)".to_string(),
                vec![SqlValue::Int(1), SqlValue::Text("alpha".to_string())],
            ),
            (
                "INSERT INTO items (id, val) VALUES (?1, ?2)".to_string(),
                vec![SqlValue::Int(2), SqlValue::Text("beta".to_string())],
            ),
            (
                "INSERT INTO items (id, val) VALUES (?1, ?2)".to_string(),
                vec![SqlValue::Int(3), SqlValue::Text("gamma".to_string())],
            ),
        ],
        2001,
    )
    .expect("exec_batch insert items");
    let _compact = db
        .compact_shard_with_options(1, None, false, false)
        .expect("compact_shard_with_options(1, None, false, false)");

    thread::sleep(Duration::from_millis(150));

    // 6. Verify morzedb-fsck --gc-orphans WITHOUT --seen-state fails with exit code 2.
    let cnode_peer_arg = format!("1=127.0.0.1:{cnode_port}");
    let missing_seen_out = Command::new(&fsck_bin)
        .args([
            "--cnode-peers",
            &cnode_peer_arg,
            "--tenant-id",
            tenant_id,
            "--pool-id",
            &pool_id.to_string(),
            "--cluster-uuid",
            &cluster_uuid.to_string(),
            "--gc-orphans",
        ])
        .output()
        .expect("run morzedb-fsck without --seen-state");
    assert_eq!(
        missing_seen_out.status.code(),
        Some(2),
        "expected exit code 2 without --seen-state, got {:?}\nstderr: {}",
        missing_seen_out.status.code(),
        String::from_utf8_lossy(&missing_seen_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&missing_seen_out.stderr).contains("--seen-state"),
        "expected stderr to mention --seen-state, got: {}",
        String::from_utf8_lossy(&missing_seen_out.stderr)
    );

    // 7. Write an unpinned orphan chunk and a TempPinTable-pinned orphan chunk directly via SnodeClient.
    let store = RealClusterStore::connect(
        tenant_id.to_string(),
        pool_id,
        cluster_uuid,
        anchor.peers.clone(),
    )
    .expect("RealClusterStore::connect");
    let mut snode_client = SnodeClient::from_anchor(&anchor).expect("SnodeClient::from_anchor");
    snode_client.refresh_map().expect("refresh snode map");

    let live_chunks_before = store
        .list_all_pool_chunks()
        .expect("list_all_pool_chunks before orphans");
    assert!(
        !live_chunks_before.is_empty(),
        "expected real SST/manifest/WAL chunks in snode after commit + compact"
    );

    let unpinned_orphan_id: u128 = 0xDEAD_BEEF_0000_0000_0000_0000_0000_0001;
    let pinned_orphan_id: u128 = 0xDEAD_BEEF_0000_0000_0000_0000_0000_0002;
    snode_client
        .put_protected(
            pool_id,
            unpinned_orphan_id,
            b"unpinned-orphan-payload",
            &rep11,
        )
        .expect("put unpinned orphan chunk");
    snode_client
        .put_protected(pool_id, pinned_orphan_id, b"pinned-orphan-payload", &rep11)
        .expect("put pinned orphan chunk");

    let mut pin_table = TempPinTable::new();
    pin_table
        .pin(pinned_orphan_id.to_le_bytes().to_vec(), 60_000, now_ms())
        .expect("pin orphan chunk in TempPinTable");
    let pin_bytes = pin_table
        .try_serialize()
        .expect("serialize TempPinTable");
    let pins_cid = temp_pins_chunk_id(tenant_id, node_id);
    snode_client
        .put_protected(pool_id, pins_cid, &pin_bytes, &rep11)
        .expect("persist TempPinTable chunk");

    let chunks_with_orphans = store
        .list_all_pool_chunks()
        .expect("list_all_pool_chunks after adding orphans");
    assert!(chunks_with_orphans.contains(&unpinned_orphan_id));
    assert!(chunks_with_orphans.contains(&pinned_orphan_id));

    let seen_state_path = tmp_dir.join("fsck-seen-state.json");

    // 8. First scan: records first_seen (age=0) in seen-state and deletes nothing.
    // Note: morzedb-fsck CLI uses --min-age-secs (integer seconds).
    let scan1_out = Command::new(&fsck_bin)
        .args([
            "--cnode-peers",
            &cnode_peer_arg,
            "--tenant-id",
            tenant_id,
            "--pool-id",
            &pool_id.to_string(),
            "--cluster-uuid",
            &cluster_uuid.to_string(),
            "--node-id",
            &node_id.to_string(),
            "--gc-orphans",
            "--seen-state",
            seen_state_path.to_str().unwrap(),
            "--min-age-secs",
            "3600",
            "--json",
        ])
        .output()
        .expect("run morzedb-fsck first scan");
    let scan1_json: serde_json::Value = serde_json::from_slice(&scan1_out.stdout)
        .unwrap_or_else(|e| {
            panic!(
                "invalid JSON from scan1: {e}\nstdout: {}\nstderr: {}",
                String::from_utf8_lossy(&scan1_out.stdout),
                String::from_utf8_lossy(&scan1_out.stderr)
            )
        });
    assert_eq!(
        scan1_json["reaped_orphans"].as_u64(),
        Some(0),
        "first scan must record age=0 and delete nothing, got: {scan1_json}"
    );
    assert!(
        seen_state_path.exists(),
        "expected seen-state file to be created at {}",
        seen_state_path.display()
    );
    let after_scan1 = store
        .list_all_pool_chunks()
        .expect("list_all_pool_chunks after scan1");
    assert!(
        after_scan1.contains(&unpinned_orphan_id),
        "unpinned orphan must survive first scan"
    );
    assert!(
        after_scan1.contains(&pinned_orphan_id),
        "pinned orphan must survive first scan"
    );

    // 9. Sleep past 1s so Unix second advances, then run second scan with
    // --min-age-secs 1 --assume-outbox-caught-up.
    thread::sleep(Duration::from_millis(1_500));

    let scan2_out = Command::new(&fsck_bin)
        .args([
            "--cnode-peers",
            &cnode_peer_arg,
            "--tenant-id",
            tenant_id,
            "--pool-id",
            &pool_id.to_string(),
            "--cluster-uuid",
            &cluster_uuid.to_string(),
            "--node-id",
            &node_id.to_string(),
            "--gc-orphans",
            "--seen-state",
            seen_state_path.to_str().unwrap(),
            "--min-age-secs",
            "1",
            "--assume-outbox-caught-up",
            "--json",
        ])
        .output()
        .expect("run morzedb-fsck second scan");
    let scan2_json: serde_json::Value = serde_json::from_slice(&scan2_out.stdout)
        .unwrap_or_else(|e| {
            panic!(
                "invalid JSON from scan2: {e}\nstdout: {}\nstderr: {}",
                String::from_utf8_lossy(&scan2_out.stdout),
                String::from_utf8_lossy(&scan2_out.stderr)
            )
        });
    assert!(
        scan2_json["reaped_orphans"].as_u64().unwrap_or(0) >= 1,
        "expected second scan to reap at least the unpinned orphan, got: {scan2_json}"
    );

    let after_scan2 = store
        .list_all_pool_chunks()
        .expect("list_all_pool_chunks after scan2");
    assert!(
        !after_scan2.contains(&unpinned_orphan_id),
        "unpinned orphan must be deleted from snode after second scan"
    );
    assert!(
        after_scan2.contains(&pinned_orphan_id),
        "TempPinTable-pinned orphan must be preserved in snode after second scan"
    );
    assert!(
        after_scan2.contains(&pins_cid),
        "persisted TempPinTable chunk must never be reaped as an orphan"
    );
    assert_eq!(
        store
            .get_chunk(pinned_orphan_id)
            .expect("get_chunk pinned orphan")
            .as_deref(),
        Some(b"pinned-orphan-payload".as_slice()),
        "pinned orphan payload must remain intact"
    );
    assert_eq!(
        scan2_json["checked_shards"].as_u64(),
        Some(1),
        "expected checked_shards=1 in scan2, got: {scan2_json}"
    );
    assert!(
        scan2_json["checked_ssts"].as_u64().unwrap_or(0) >= 1,
        "expected checked_ssts >= 1 in scan2, got: {scan2_json}"
    );
    let issues = scan2_json["issues"]
        .as_array()
        .expect("scan2 issues must be an array");
    for issue in issues {
        assert!(
            issue.get("OrphanChunk").is_some(),
            "unexpected non-orphan fsck issue after GC: {issue}"
        );
    }
    for live_cid in &live_chunks_before {
        if (*live_cid >> 124) == 0x2 {
            assert!(
                after_scan2.contains(live_cid),
                "live SST chunk {live_cid:#x} must be preserved after orphan GC"
            );
        }
    }

    // 10. Queries against mdnode still return exact rows.
    let rows = part
        .query("SELECT id, val FROM items ORDER BY id", Vec::new())
        .expect("query items after fsck GC");
    assert_eq!(rows.len(), 3, "expected 3 rows after GC, got {rows:?}");
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 1);
    assert_eq!(rows[0].get::<String>(1).unwrap(), "alpha");
    assert_eq!(rows[1].get::<i64>(0).unwrap(), 2);
    assert_eq!(rows[1].get::<String>(1).unwrap(), "beta");
    assert_eq!(rows[2].get::<i64>(0).unwrap(), 3);
    assert_eq!(rows[2].get::<String>(1).unwrap(), "gamma");
}
