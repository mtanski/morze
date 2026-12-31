//! Full multi-process cluster end-to-end test: spawns real `cnode serve`,
//! 3x `snode --mem`, `lfsnode`, `dbnode-1`, and `dbnode-2` binaries, verifies
//! automatic default-shard bootstrap, DDL, DML, compaction, cold-SST DML
//! (UPDATE/DELETE/INSERT + interactive TX), unflushed DDL+WAL survival across
//! `SIGKILL`, and autonomous failover takeover on `dbnode-2`.

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;
use morzedb_dbnode::{now_ms, DbnodeRpcClient};
use morzedb_proto::{BatchStmt, RpcRequest, RpcResponse, SavepointOp, SqlValue};

const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const TENANT: &str = "default";
const AUTH_TOKEN: &str = "mp-cluster-token";

struct ChildGuard {
    children: Vec<(String, Child)>,
    tmp_dir: PathBuf,
}

impl ChildGuard {
    fn new(tmp_dir: PathBuf) -> Self {
        Self {
            children: Vec::new(),
            tmp_dir,
        }
    }

    fn push(&mut self, name: impl Into<String>, child: Child) {
        self.children.push((name.into(), child));
    }

    fn kill_and_wait(&mut self, name: &str) {
        let Some(pos) = self.children.iter().position(|(n, _)| n == name) else {
            panic!("child '{name}' not found in ChildGuard");
        };
        let (_, mut child) = self.children.remove(pos);
        let _ = child.kill();
        let _ = child.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for (_, child) in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().unwrap().port()
}

fn require_env_bin(env_key: &str) -> PathBuf {
    let val = std::env::var(env_key).unwrap_or_else(|_| {
        panic!("missing required environment variable {env_key}");
    });
    assert!(
        !val.is_empty(),
        "environment variable {env_key} must not be empty"
    );
    let path = PathBuf::from(val);
    assert!(
        path.exists(),
        "{env_key} binary does not exist: {}",
        path.display()
    );
    path
}

fn wait_for_ready_line(child: &mut Child, name: &str, needle: &str, timeout: Duration) {
    let stdout = child
        .stdout
        .take()
        .unwrap_or_else(|| panic!("{name} stdout was not piped"));
    let (tx, rx) = mpsc::channel::<String>();
    let needle_owned = needle.to_string();
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines().map_while(Result::ok) {
            if line.contains(&needle_owned) {
                let _ = tx.send(line);
                break;
            }
        }
    });

    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(line) = rx.recv_timeout(Duration::from_millis(50)) {
            assert!(
                line.contains(needle),
                "{name} ready line mismatch: {line}"
            );
            return;
        }
        if let Some(status) = child.try_wait().expect("try_wait child") {
            panic!("{name} exited before ready ({needle}): status={status}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {name} ready line containing '{needle}'"
        );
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

fn write_dbnode_toml(path: &PathBuf, bind_addr: SocketAddr) {
    let toml = format!(
        r#"bind_addr = "{bind_addr}"
lanes = 2
lease_ttl_ms = 1500
failover_poll_ms = 100
bootstrap_default_shard = true
auth_token = "{AUTH_TOKEN}"
"#
    );
    std::fs::write(path, toml).expect("write dbnode config toml");
}

#[test]
fn multiprocess_cluster_e2e_and_sigkill_failover() {
    let cnode_bin = require_env_bin("MORZE_CNODE_BIN");
    let snode_bin = require_env_bin("MORZE_SNODE_BIN");
    let lfsnode_bin = require_env_bin("MORZE_LFSNODE_BIN");
    let dbnode_bin = require_env_bin("MORZE_DBNODE_BIN");

    let tmp_dir = std::env::temp_dir().join(format!(
        "morzedb_mp_e2e_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");
    let mut guard = ChildGuard::new(tmp_dir.clone());

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xDBEE_0000_0000_0001_u128 ^ (std::process::id() as u128),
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

    // 1. Spawn cnode serve.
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
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn cnode");
    guard.push("cnode", cnode_child);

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

    // 2. Spawn 3 --mem snodes.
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
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn snode");
        guard.push(format!("snode-{i}"), child);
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

    // 3. Spawn lfsnode.
    let lfs_port = free_udp_port();
    let mut lfs_child = Command::new(&lfsnode_bin)
        .args([
            "--id",
            "1",
            "--bind",
            &format!("127.0.0.1:{lfs_port}"),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--lanes",
            "2",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn lfsnode");
    wait_for_ready_line(&mut lfs_child, "lfsnode", "ready lfsnode ", Duration::from_secs(15));
    guard.push("lfsnode", lfs_child);

    let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
    let deadline = Instant::now() + Duration::from_secs(15);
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

    // 4. Spawn dbnode-1 and dbnode-2.
    let db1_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let db1_cfg = tmp_dir.join("dbnode-1.toml");
    write_dbnode_toml(&db1_cfg, db1_addr);
    let mut db1_child = Command::new(&dbnode_bin)
        .args([
            "--node-id",
            "1",
            "--tenant",
            TENANT,
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--config",
            db1_cfg.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn dbnode-1");
    wait_for_ready_line(&mut db1_child, "dbnode-1", "ready dbnode 1 ", Duration::from_secs(20));
    guard.push("dbnode-1", db1_child);

    let db2_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let db2_cfg = tmp_dir.join("dbnode-2.toml");
    write_dbnode_toml(&db2_cfg, db2_addr);
    let mut db2_child = Command::new(&dbnode_bin)
        .args([
            "--node-id",
            "2",
            "--tenant",
            TENANT,
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--config",
            db2_cfg.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn dbnode-2");
    wait_for_ready_line(&mut db2_child, "dbnode-2", "ready dbnode 2 ", Duration::from_secs(20));
    guard.push("dbnode-2", db2_child);

    // 5. Connect to dbnode-1 and verify automatic bootstrap of Shard 1 owned by node 1.
    let mut c1 = DbnodeRpcClient::connect(db1_addr, Some(AUTH_TOKEN.as_bytes().to_vec()))
        .expect("connect dbnode-1");
    assert!(matches!(
        c1.hello(AUTH_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
            .expect("hello dbnode-1"),
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));

    let routes = c1
        .call(
            RpcRequest::SyncRoutes {
                since_route_epoch: 0,
                after_shard_id: 0,
                limit: 32,
            },
            RPC_TIMEOUT,
        )
        .expect("sync routes dbnode-1");
    match routes {
        RpcResponse::SyncRoutes { routes: shards, .. } => {
            let s1 = shards
                .iter()
                .find(|s| s.shard_id == 1)
                .expect("shard 1 should be auto-bootstrapped");
            assert_eq!(s1.owner_node_id, 1, "shard 1 should be owned by node 1");
        }
        other => panic!("expected SyncRoutes, got {other:?}"),
    }

    // 6. DDL users + INSERT (1, 'alice'), (2, 'bob'), (3, 'carol') via Exec and ExecBatch.
    assert!(matches!(
        c1.call(
            RpcRequest::Ddl {
                group_name: "default".to_string(),
                ddl_sql: "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
                    .to_string(),
                client_instance_id: 1,
                request_id: 1,
            },
            RPC_TIMEOUT,
        )
        .expect("ddl users"),
        RpcResponse::Ddl { .. }
    ));
    assert!(matches!(
        c1.call(
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 2,
                sql: "INSERT INTO users VALUES (1, 'alice')".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("insert alice"),
        RpcResponse::Exec { rows_affected: 1, .. }
    ));
    assert!(matches!(
        c1.call(
            RpcRequest::ExecBatch {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 3,
                statements: vec![
                    BatchStmt {
                        sql: "INSERT INTO users VALUES (2, 'bob')".to_string(),
                        params: Vec::new(),
                    },
                    BatchStmt {
                        sql: "INSERT INTO users VALUES (3, 'carol')".to_string(),
                        params: Vec::new(),
                    },
                ],
            },
            RPC_TIMEOUT,
        )
        .expect("exec batch"),
        RpcResponse::ExecBatch { .. }
    ));

    // 7. Compact so cold SSTs exist on LFS.
    assert!(matches!(
        c1.call(
            RpcRequest::Compact {
                shard_id: 1,
                cf_id: None,
                force_rewrite_clamped: false,
                major: false,
            },
            RPC_TIMEOUT,
        )
        .expect("compact"),
        RpcResponse::Compact { .. }
    ));

    // 8. Cold-SST DML on dbnode-1.
    assert!(matches!(
        c1.call(
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 4,
                sql: "UPDATE users SET name = 'alice-v2' WHERE id = 1".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("update alice"),
        RpcResponse::Exec { rows_affected: 1, .. }
    ));
    assert!(matches!(
        c1.call(
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 5,
                sql: "DELETE FROM users WHERE id = 2".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("delete bob"),
        RpcResponse::Exec { rows_affected: 1, .. }
    ));
    assert!(matches!(
        c1.call(
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 6,
                sql: "INSERT INTO users VALUES (4, 'dave')".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("insert dave"),
        RpcResponse::Exec { rows_affected: 1, .. }
    ));

    // Interactive TX: UPDATE carol -> SELECT carol-v2 -> COMMIT.
    let tx_id = match c1
        .call(
            RpcRequest::TxBegin {
                shard_id: 1,
                route_epoch: 0,
                ttl_ms: 15_000,
            },
            RPC_TIMEOUT,
        )
        .expect("tx begin")
    {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    assert!(matches!(
        c1.call(
            RpcRequest::TxStep {
                shard_id: 1,
                tx_id,
                sql: "UPDATE users SET name = 'carol-v2' WHERE id = 3".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            RPC_TIMEOUT,
        )
        .expect("tx update carol"),
        RpcResponse::TxStep { rows_affected: 1, .. }
    ));
    match c1
        .call(
            RpcRequest::TxStep {
                shard_id: 1,
                tx_id,
                sql: "SELECT name FROM users WHERE id = 3".to_string(),
                params: Vec::new(),
                savepoint_op: SavepointOp::None,
            },
            RPC_TIMEOUT,
        )
        .expect("tx select carol")
    {
        RpcResponse::TxStep { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(text_val(&rows[0].values[0]), "carol-v2");
        }
        other => panic!("expected TxStep SELECT, got {other:?}"),
    }
    assert!(matches!(
        c1.call(
            RpcRequest::TxCommit {
                shard_id: 1,
                tx_id,
                client_instance_id: 1,
                request_id: 7,
            },
            RPC_TIMEOUT,
        )
        .expect("tx commit"),
        RpcResponse::TxCommit { .. }
    ));

    // 9. Second DDL (orders) + unflushed INSERTs without flush/compact/drain.
    assert!(matches!(
        c1.call(
            RpcRequest::Ddl {
                group_name: "default".to_string(),
                ddl_sql: "CREATE TABLE orders (id INTEGER PRIMARY KEY, total INT)".to_string(),
                client_instance_id: 1,
                request_id: 8,
            },
            RPC_TIMEOUT,
        )
        .expect("ddl orders"),
        RpcResponse::Ddl { .. }
    ));
    assert!(matches!(
        c1.call(
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 1,
                request_id: 9,
                sql: "INSERT INTO orders VALUES (10, 500), (20, 900)".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("insert orders"),
        RpcResponse::Exec { rows_affected: 2, .. }
    ));

    // 10. Connect to dbnode-2 and confirm no split-brain (Shard 1 still owned by node 1).
    let mut c2 = DbnodeRpcClient::connect(db2_addr, Some(AUTH_TOKEN.as_bytes().to_vec()))
        .expect("connect dbnode-2");
    assert!(matches!(
        c2.hello(AUTH_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
            .expect("hello dbnode-2"),
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));
    match c2
        .call(
            RpcRequest::SyncRoutes {
                since_route_epoch: 0,
                after_shard_id: 0,
                limit: 32,
            },
            RPC_TIMEOUT,
        )
        .expect("sync routes dbnode-2 before kill")
    {
        RpcResponse::SyncRoutes { routes: shards, .. } => {
            let s1 = shards
                .iter()
                .find(|s| s.shard_id == 1)
                .expect("shard 1 visible on dbnode-2");
            assert_eq!(s1.owner_node_id, 1, "no split-brain: node 1 must own shard 1");
        }
        other => panic!("expected SyncRoutes on dbnode-2, got {other:?}"),
    }

    // 11. SIGKILL dbnode-1 and poll dbnode-2 until Shard 1 owner_node_id == 2.
    guard.kill_and_wait("dbnode-1");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(RpcResponse::SyncRoutes { routes: shards, .. }) = c2.call(
            RpcRequest::SyncRoutes {
                since_route_epoch: 0,
                after_shard_id: 0,
                limit: 32,
            },
            RPC_TIMEOUT,
        ) {
            if shards
                .iter()
                .any(|s| s.shard_id == 1 && s.owner_node_id == 2)
            {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "dbnode-2 failed to take over shard 1 within 15s after SIGKILL dbnode-1"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    // 12. Verify users and unflushed orders survived SIGKILL on dbnode-2.
    let users_q = c2
        .call(
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT id, name FROM users ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 50,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("query users on dbnode-2");
    let got_users: Vec<(i64, String)> = match users_q {
        RpcResponse::Query { rows, .. } => rows
            .into_iter()
            .map(|r| (int_val(&r.values[0]), text_val(&r.values[1]).to_string()))
            .collect(),
        other => panic!("expected Query users, got {other:?}"),
    };
    assert_eq!(
        got_users,
        vec![
            (1, "alice-v2".to_string()),
            (3, "carol-v2".to_string()),
            (4, "dave".to_string()),
        ]
    );

    let orders_q = c2
        .call(
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT id, total FROM orders ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 50,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("query orders on dbnode-2");
    let got_orders: Vec<(i64, i64)> = match orders_q {
        RpcResponse::Query { rows, .. } => rows
            .into_iter()
            .map(|r| (int_val(&r.values[0]), int_val(&r.values[1])))
            .collect(),
        other => panic!("expected Query orders, got {other:?}"),
    };
    assert_eq!(got_orders, vec![(10, 500), (20, 900)]);

    // 13. Insert (30, 1200) on dbnode-2 and query it back.
    assert!(matches!(
        c2.call(
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                client_instance_id: 2,
                request_id: 1,
                sql: "INSERT INTO orders VALUES (30, 1200)".to_string(),
                params: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("insert order 30 on dbnode-2"),
        RpcResponse::Exec { rows_affected: 1, .. }
    ));

    let orders_q2 = c2
        .call(
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT id, total FROM orders ORDER BY id ASC".to_string(),
                params: Vec::new(),
                limit: 50,
                cursor: Vec::new(),
            },
            RPC_TIMEOUT,
        )
        .expect("query orders after insert on dbnode-2");
    let got_orders2: Vec<(i64, i64)> = match orders_q2 {
        RpcResponse::Query { rows, .. } => rows
            .into_iter()
            .map(|r| (int_val(&r.values[0]), int_val(&r.values[1])))
            .collect(),
        other => panic!("expected Query orders after insert, got {other:?}"),
    };
    assert_eq!(got_orders2, vec![(10, 500), (20, 900), (30, 1200)]);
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

fn blob_val(v: &SqlValue) -> &[u8] {
    match v {
        SqlValue::Blob(b) => b.as_slice(),
        other => panic!("expected SqlValue::Blob, got {other:?}"),
    }
}

fn hex_lit(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2 + 3);
    s.push_str("X'");
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s.push('\'');
    s
}

#[test]
fn openxet_interleaved_split_compaction_restart_and_fsck() {
    use morzedb_turso_lsm::memcmp::{encode_key, KeyCol};

    let cnode_bin = require_env_bin("MORZE_CNODE_BIN");
    let snode_bin = require_env_bin("MORZE_SNODE_BIN");
    let lfsnode_bin = require_env_bin("MORZE_LFSNODE_BIN");
    let dbnode_bin = require_env_bin("MORZE_DBNODE_BIN");
    let cli_bin = require_env_bin("MORZE_MORZEDB_CLI_BIN");

    let tmp_dir = std::env::temp_dir().join(format!(
        "morzedb_openxet_e2e_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");
    let mut guard = ChildGuard::new(tmp_dir.clone());

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x09E7_0000_0000_0001_u128 ^ (std::process::id() as u128),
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

    // 1. Spawn cnode serve.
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
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn cnode");
    guard.push("cnode", cnode_child);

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

    // 2. Spawn 3 --mem snodes and create pool 1.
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
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn snode");
        guard.push(format!("snode-{i}"), child);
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

    // 3. Spawn lfsnode and init root.
    let lfs_port = free_udp_port();
    let mut lfs_child = Command::new(&lfsnode_bin)
        .args([
            "--id",
            "1",
            "--bind",
            &format!("127.0.0.1:{lfs_port}"),
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--lanes",
            "2",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn lfsnode");
    wait_for_ready_line(
        &mut lfs_child,
        "lfsnode",
        "ready lfsnode ",
        Duration::from_secs(15),
    );
    guard.push("lfsnode", lfs_child);

    let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
    let deadline = Instant::now() + Duration::from_secs(15);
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

    // 4. Spawn dbnode-1 with auto-bootstrapped range-sharded `default` group (shard 1).
    let db1_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let db1_cfg = tmp_dir.join("dbnode-1.toml");
    let toml = format!(
        r#"bind_addr = "{db1_addr}"
lanes = 2
lease_ttl_ms = 5000
failover_poll_ms = 0
bootstrap_default_shard = true
auth_token = "{AUTH_TOKEN}"

[lsm]
num_levels = 4
block_size = 1024
l0_compaction_trigger = 2
level_size_base_bytes = 65536
target_sst_bytes = 8192
max_cached_bytes = 1048576
max_meta_cache_bytes = 1048576
"#
    );
    std::fs::write(&db1_cfg, toml).expect("write dbnode-1.toml");

    let mut db1_child = Command::new(&dbnode_bin)
        .args([
            "--node-id",
            "1",
            "--tenant",
            TENANT,
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--config",
            db1_cfg.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn dbnode-1");
    wait_for_ready_line(
        &mut db1_child,
        "dbnode-1",
        "ready dbnode 1 ",
        Duration::from_secs(20),
    );
    guard.push("dbnode-1", db1_child);

    let mut client = connect_dbnode_with_retry(db1_addr, Duration::from_secs(15));

    // 5. Create OpenXet-style interleaved schema in the range-sharded `default` group.
    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "default".to_string(),
                    ddl_sql: "CREATE TABLE objects (bucket_id TEXT, object_id TEXT, size_bytes BIGINT, content_hash BLOB, PRIMARY KEY ((bucket_id, object_id))) WITHOUT ROWID".to_string(),
                    client_instance_id: 1,
                    request_id: 1,
                },
                RPC_TIMEOUT,
            )
            .expect("ddl objects"),
        RpcResponse::Ddl { .. }
    ));
    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "default".to_string(),
                    ddl_sql: "CREATE TABLE object_chunks (bucket_id TEXT, object_id TEXT, chunk_idx BIGINT, xorb_hash BLOB, byte_offset BIGINT, byte_len BIGINT, PRIMARY KEY ((bucket_id, object_id), chunk_idx)) WITHOUT ROWID INTERLEAVE IN PARENT objects".to_string(),
                    client_instance_id: 1,
                    request_id: 2,
                },
                RPC_TIMEOUT,
            )
            .expect("ddl object_chunks"),
        RpcResponse::Ddl { .. }
    ));

    // Helper to build parent + child inserts deterministically.
    let mut next_req = 10u64;
    let insert_object = |cli: &mut DbnodeRpcClient,
                         shard_id: u64,
                         bucket: &str,
                         obj: &str,
                         seed: u8,
                         chunks: &[(i64, i64, i64)],
                         req_id: &mut u64| {
        let total_size: i64 = chunks.iter().map(|(_, _, l)| *l).sum();
        let content_hash = vec![seed; 32];
        let sql = format!(
            "INSERT INTO objects VALUES ('{bucket}', '{obj}', {total_size}, {})",
            hex_lit(&content_hash)
        );
        let r = *req_id;
        *req_id += 1;
        assert!(matches!(
            cli.call(
                RpcRequest::Exec {
                    shard_id,
                    route_epoch: 0,
                    client_instance_id: 1,
                    request_id: r,
                    sql,
                    params: Vec::new(),
                },
                RPC_TIMEOUT,
            )
            .expect("insert object"),
            RpcResponse::Exec { rows_affected: 1, .. }
        ));
        for &(cidx, off, len) in chunks {
            let xorb_hash: Vec<u8> = (0..32u8).map(|i| seed.wrapping_add(cidx as u8).wrapping_add(i)).collect();
            let csql = format!(
                "INSERT INTO object_chunks VALUES ('{bucket}', '{obj}', {cidx}, {}, {off}, {len})",
                hex_lit(&xorb_hash)
            );
            let cr = *req_id;
            *req_id += 1;
            assert!(matches!(
                cli.call(
                    RpcRequest::Exec {
                        shard_id,
                        route_epoch: 0,
                        client_instance_id: 1,
                        request_id: cr,
                        sql: csql,
                        params: Vec::new(),
                    },
                    RPC_TIMEOUT,
                )
                .expect("insert object_chunk"),
                RpcResponse::Exec { rows_affected: 1, .. }
            ));
        }
        (
            (bucket.to_string(), obj.to_string(), total_size, content_hash),
            chunks
                .iter()
                .map(|&(cidx, off, len)| {
                    let xorb_hash: Vec<u8> = (0..32u8)
                        .map(|i| seed.wrapping_add(cidx as u8).wrapping_add(i))
                        .collect();
                    (bucket.to_string(), obj.to_string(), cidx, xorb_hash, off, len)
                })
                .collect::<Vec<_>>(),
        )
    };

    let mut left_objects = Vec::new();
    let mut left_chunks = Vec::new();
    let mut right_objects = Vec::new();
    let mut right_chunks = Vec::new();

    // 6. Insert initial objects + chunks across bucket-a and bucket-b on shard 1.
    for (bucket, obj, seed, chunks, is_right) in [
        ("bucket-a", "obj-1", 0x11u8, &[(0, 0, 1024), (1, 1024, 2048), (2, 3072, 512)][..], false),
        ("bucket-a", "obj-2", 0x22u8, &[(0, 0, 4096), (1, 4096, 1024)][..], false),
        ("bucket-b", "obj-1", 0x33u8, &[(0, 0, 512), (1, 512, 1536), (2, 2048, 2048)][..], true),
        ("bucket-b", "obj-2", 0x44u8, &[(0, 0, 8192), (1, 8192, 4096)][..], true),
    ] {
        let (o, cs) = insert_object(&mut client, 1, bucket, obj, seed, chunks, &mut next_req);
        if is_right {
            right_objects.push(o);
            right_chunks.extend(cs);
        } else {
            left_objects.push(o);
            left_chunks.extend(cs);
        }
    }

    // 7. Compact shard 1 to flush memtable into MZST v3 ColumnarPax SSTs.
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
            .expect("compact shard 1"),
        RpcResponse::Compact { .. }
    ));

    // 8. Execute parent-boundary Split on (bucket-b, obj-1).
    let split_key = encode_key(&[KeyCol::Text("bucket-b"), KeyCol::Text("obj-1")], &[]);
    let (left_shard_id, right_shard_id) = match client
        .call(
            RpcRequest::Split {
                shard_id: 1,
                split_key,
                client_instance_id: 1,
                request_id: next_req,
            },
            RPC_TIMEOUT,
        )
        .expect("split shard 1")
    {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            ..
        } => (left_shard_id, right_shard_id),
        other => panic!("expected Split response, got {other:?}"),
    };
    next_req += 1;

    // 9. Write additional parent + child rows to BOTH left and right child shards.
    let (lo3, lc3) = insert_object(
        &mut client,
        left_shard_id,
        "bucket-a",
        "obj-3",
        0x55u8,
        &[(0, 0, 2048), (1, 2048, 2048)],
        &mut next_req,
    );
    left_objects.push(lo3);
    left_chunks.extend(lc3);

    let (ro3, rc3) = insert_object(
        &mut client,
        right_shard_id,
        "bucket-b",
        "obj-3",
        0x66u8,
        &[(0, 0, 1024), (1, 1024, 3072), (2, 4096, 1024)],
        &mut next_req,
    );
    right_objects.push(ro3);
    right_chunks.extend(rc3);

    // 10. Compact both child shards.
    for sid in [left_shard_id, right_shard_id] {
        assert!(matches!(
            client
                .call(
                    RpcRequest::Compact {
                        shard_id: sid,
                        cf_id: None,
                        force_rewrite_clamped: false,
                        major: true,
                    },
                    RPC_TIMEOUT,
                )
                .expect("compact child shard"),
            RpcResponse::Compact { .. }
        ));
    }

    // 11. Cold-restart dbnode-1 from cnode + lfsnode.
    drop(client);
    guard.kill_and_wait("dbnode-1");

    let mut db1_child_2 = Command::new(&dbnode_bin)
        .args([
            "--node-id",
            "1",
            "--tenant",
            TENANT,
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--config",
            db1_cfg.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("respawn dbnode-1");
    wait_for_ready_line(
        &mut db1_child_2,
        "dbnode-1",
        "ready dbnode 1 ",
        Duration::from_secs(20),
    );
    guard.push("dbnode-1", db1_child_2);

    let mut client2 = connect_dbnode_with_retry(db1_addr, Duration::from_secs(15));

    // 12. Verify EVERY parent row and EVERY child chunk row on exact expected shard.
    left_objects.sort();
    right_objects.sort();
    left_chunks.sort();
    right_chunks.sort();

    for (sid, exp_objs, exp_chunks, label) in [
        (left_shard_id, &left_objects, &left_chunks, "left"),
        (right_shard_id, &right_objects, &right_chunks, "right"),
    ] {
        let got_objs: Vec<(String, String, i64, Vec<u8>)> = match client2
            .call(
                RpcRequest::Query {
                    shard_id: sid,
                    route_epoch: 0,
                    sql: "SELECT bucket_id, object_id, size_bytes, content_hash FROM objects ORDER BY bucket_id ASC, object_id ASC".to_string(),
                    params: Vec::new(),
                    limit: 100,
                    cursor: Vec::new(),
                },
                RPC_TIMEOUT,
            )
            .expect("query objects")
        {
            RpcResponse::Query { rows, .. } => rows
                .into_iter()
                .map(|r| {
                    (
                        text_val(&r.values[0]).to_string(),
                        text_val(&r.values[1]).to_string(),
                        int_val(&r.values[2]),
                        blob_val(&r.values[3]).to_vec(),
                    )
                })
                .collect(),
            other => panic!("expected Query objects on {label}, got {other:?}"),
        };
        assert_eq!(&got_objs, exp_objs, "objects mismatch on {label} shard {sid}");

        let got_chunks: Vec<(String, String, i64, Vec<u8>, i64, i64)> = match client2
            .call(
                RpcRequest::Query {
                    shard_id: sid,
                    route_epoch: 0,
                    sql: "SELECT bucket_id, object_id, chunk_idx, xorb_hash, byte_offset, byte_len FROM object_chunks ORDER BY bucket_id ASC, object_id ASC, chunk_idx ASC".to_string(),
                    params: Vec::new(),
                    limit: 100,
                    cursor: Vec::new(),
                },
                RPC_TIMEOUT,
            )
            .expect("query object_chunks")
        {
            RpcResponse::Query { rows, .. } => rows
                .into_iter()
                .map(|r| {
                    (
                        text_val(&r.values[0]).to_string(),
                        text_val(&r.values[1]).to_string(),
                        int_val(&r.values[2]),
                        blob_val(&r.values[3]).to_vec(),
                        int_val(&r.values[4]),
                        int_val(&r.values[5]),
                    )
                })
                .collect(),
            other => panic!("expected Query object_chunks on {label}, got {other:?}"),
        };
        assert_eq!(
            &got_chunks, exp_chunks,
            "object_chunks mismatch on {label} shard {sid}"
        );
    }

    // 13. Run morzedb-cli fsck and assert healthy metadata.
    let cli_out = Command::new(&cli_bin)
        .args([
            "fsck",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--tenant",
            TENANT,
        ])
        .output()
        .expect("run morzedb-cli fsck");
    assert!(
        cli_out.status.success(),
        "morzedb-cli fsck failed ({}):\nstdout:\n{}\nstderr:\n{}",
        cli_out.status,
        String::from_utf8_lossy(&cli_out.stdout),
        String::from_utf8_lossy(&cli_out.stderr)
    );
}
