//! Full-stack end-to-end test: real in-process `cnode` + real `ExtentFs` `snode`
//! + real `lfsnode` + real multi-lane `DbnodeServer` (`start_on_lfs` with
//! `LfsFsBackend` and `LaneLfsBridge`).

use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use lfsnode_server::server::{LfsConfig, LfsHandle, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;
use morzedb_dbnode::{
    now_ms, shard_wal_dir, DbnodeConfig, DbnodeRpcClient, DbnodeServer,
};
use morzedb_proto::{RpcRequest, RpcResponse, SavepointOp, SqlValue};
use morzedb_turso_lsm::memcmp::{encode_key, KeyCol};

static NEXT_CLUSTER_ID: AtomicU64 = AtomicU64::new(1);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const TENANT: &str = "e2e-tenant";
const AUTH_TOKEN: &str = "e2e-cluster-token";

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().unwrap().port()
}

fn bin_path(name: &str) -> PathBuf {
    let key = format!("MORZE_{}_BIN", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&key) {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let release = repo_root.join("target").join("release").join(name);
    if release.exists() {
        return release;
    }
    repo_root.join("target").join("debug").join(name)
}

fn format_image(path: &Path) {
    format_extent_store(
        path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(4),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 128,
            shard_meta_len: 512 * 1024,
        },
    )
    .expect("format MZEX image");
}

struct TestCluster {
    tmp_dir: PathBuf,
    anchor: Anchor,
    cnode_handle: Option<CnodeHandle>,
    _snodes: ChildGuard,
    lfs_handle: Option<LfsHandle>,
}

impl TestCluster {
    fn spawn(tag: &str) -> Self {
        let snode_bin = bin_path("snode");
        assert!(
            snode_bin.exists(),
            "build snode binary first: {}",
            snode_bin.display()
        );
        let seq = NEXT_CLUSTER_ID.fetch_add(1, Ordering::Relaxed);
        let tmp_dir = std::env::temp_dir().join(format!(
            "morzedb_srv_lfs_{tag}_{}_{}_{}",
            std::process::id(),
            seq,
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let cnode_port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid: 0xDB05_0000_0000_0000_u128 | (seq as u128),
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

        let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
        let cnode_handle = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            cnode_addr,
        ))
        .expect("spawn cnode");

        let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = cnode_client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "cnode leader timeout");
            std::thread::sleep(Duration::from_millis(50));
        }

        let mut children = Vec::new();
        for i in 1..=3u64 {
            let img_path = tmp_dir.join(format!("snode-{i}.mzex"));
            format_image(&img_path);
            let port = free_udp_port();
            let child = Command::new(&snode_bin)
                .args([
                    "--bind-ip",
                    "127.0.0.1",
                    "--port",
                    &port.to_string(),
                    "--lanes",
                    "1",
                    "--device",
                    img_path.to_str().unwrap(),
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
            children.push(child);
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

        let lfs_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
        let mut lfs_cfg = LfsConfig::new(1, anchor.clone(), lfs_addr);
        lfs_cfg.lease_ttl_ms = 10_000;
        let lfs_handle = LfsServer::spawn(lfs_cfg).expect("spawn lfsnode");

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

        Self {
            tmp_dir,
            anchor,
            cnode_handle: Some(cnode_handle),
            _snodes: ChildGuard(children),
            lfs_handle: Some(lfs_handle),
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        if let Some(mut handle) = self.lfs_handle.take() {
            handle.join();
        }
        if let Some(mut cnode) = self.cnode_handle.take() {
            cnode.stop();
            let _ = cnode.join();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn dbnode_cfg(node_id: u64) -> DbnodeConfig {
    let mut cfg = DbnodeConfig::for_test();
    cfg.node_id = node_id;
    cfg.tenant_id = TENANT.to_string();
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = 2;
    cfg.lease_ttl_ms = 10_000;
    cfg.lsm.num_levels = 4;
    cfg.lsm.block_size = 512;
    cfg.lsm.l0_compaction_trigger = 2;
    cfg.lsm.level_size_base_bytes = 64 * 1024;
    cfg.lsm.target_sst_bytes = 8 * 1024;
    cfg.lsm.max_cached_bytes = 1024 * 1024;
    cfg.lsm.max_meta_cache_bytes = 1024 * 1024;
    cfg
}

fn int_val(v: &SqlValue) -> i64 {
    match v {
        SqlValue::Int(i) => *i,
        other => panic!("expected int, got {other:?}"),
    }
}

fn text_val(v: &SqlValue) -> &str {
    match v {
        SqlValue::Text(s) => s.as_str(),
        other => panic!("expected text, got {other:?}"),
    }
}

#[test]
fn e2e_dbnode_server_on_real_lfs() {
    let cluster = TestCluster::spawn("full");
    let mut srv =
        DbnodeServer::start_on_lfs(dbnode_cfg(1), cluster.anchor.clone(), false)
            .expect("start dbnode on lfs");

    let grp = srv
        .register_table_group("accounts", "range", "", now_ms())
        .expect("register group");
    srv.create_shard(
        1,
        grp.group_id,
        Vec::new(),
        Vec::new(),
        1,
        srv.bind_addr().to_string(),
        0,
        1,
    )
    .expect("create shard 1");
    let (_ptr, _sup) = srv.save_shard0_durable().expect("persist shard0");

    let mut client =
        DbnodeRpcClient::connect(srv.bind_addr(), Some(AUTH_TOKEN.as_bytes().to_vec()))
            .expect("connect dbnode");
    assert!(matches!(
        client
            .hello(AUTH_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
            .unwrap(),
        RpcResponse::Hello {
            authenticated: true,
            ..
        }
    ));

    // DDL -> Exec (non-blocking WAL via LaneLfsBridge).
    assert!(matches!(
        client
            .call(
                RpcRequest::Ddl {
                    group_name: "accounts".to_string(),
                    ddl_sql: "CREATE TABLE acct (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
                        .to_string(),
                    client_instance_id: 1,
                    request_id: 1,
                },
                RPC_TIMEOUT
            )
            .unwrap(),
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
                    sql: "INSERT INTO acct VALUES (1, 'alice'), (2, 'bob'), (10, 'carol')"
                        .to_string(),
                    params: Vec::new(),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::Exec { rows_affected: 3, .. }
    ));

    // Interactive TxBegin / TxStep / savepoint / TxCommit.
    let tx_id = match client
        .call(
            RpcRequest::TxBegin {
                shard_id: 1,
                route_epoch: 0,
                ttl_ms: 15_000,
            },
            RPC_TIMEOUT,
        )
        .unwrap()
    {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    assert!(matches!(
        client
            .call(
                RpcRequest::TxStep {
                    shard_id: 1,
                    tx_id,
                    sql: "INSERT INTO acct VALUES (20, 'dave')".to_string(),
                    params: Vec::new(),
                    savepoint_op: SavepointOp::Begin("s1".to_string()),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxStep {
            rows_affected: 1,
            ..
        }
    ));
    assert!(matches!(
        client
            .call(
                RpcRequest::TxStep {
                    shard_id: 1,
                    tx_id,
                    sql: "INSERT INTO acct VALUES (99, 'drop_me')".to_string(),
                    params: Vec::new(),
                    savepoint_op: SavepointOp::Begin("s2".to_string()),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxStep {
            rows_affected: 1,
            ..
        }
    ));
    assert!(matches!(
        client
            .call(
                RpcRequest::TxStep {
                    shard_id: 1,
                    tx_id,
                    sql: String::new(),
                    params: Vec::new(),
                    savepoint_op: SavepointOp::RollbackTo("s2".to_string()),
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxStep { .. }
    ));
    assert!(matches!(
        client
            .call(
                RpcRequest::TxCommit {
                    shard_id: 1,
                    tx_id,
                    client_instance_id: 1,
                    request_id: 3,
                },
                RPC_TIMEOUT
            )
            .unwrap(),
        RpcResponse::TxCommit { .. }
    ));

    // Flush via Drain and check WAL directory via LFS readdir.
    let wal_dir = shard_wal_dir(TENANT, 1);
    let wal_before = srv.readdir_names(&wal_dir).expect("readdir wal before");
    assert!(!wal_before.is_empty(), "expected WAL segment before flush");
    assert!(matches!(
        client
            .call(RpcRequest::Drain { timeout_ms: 10_000 }, RPC_TIMEOUT)
            .unwrap(),
        RpcResponse::Drain { ok: true, .. }
    ));
    let wal_after = srv.readdir_names(&wal_dir).expect("readdir wal after");
    assert!(
        wal_after.len() <= wal_before.len(),
        "expected WAL trim to keep <= previous segments: before={wal_before:?}, after={wal_after:?}"
    );

    // Zero-copy reflink Split on real LFS using a validated memcmp split key.
    let split_key = encode_key(&[KeyCol::Int(5)], &[]);
    let (left_id, right_id) = match client
        .call(
            RpcRequest::Split {
                shard_id: 1,
                split_key,
                client_instance_id: 1,
                request_id: 4,
            },
            RPC_TIMEOUT,
        )
        .unwrap()
    {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            ..
        } => (left_shard_id, right_shard_id),
        other => panic!("expected Split, got {other:?}"),
    };

    // Restart DbnodeServer completely from real LFS + cnode.
    srv.shutdown();
    let mut srv2 =
        DbnodeServer::start_on_lfs(dbnode_cfg(2), cluster.anchor.clone(), false)
            .expect("restart dbnode on lfs");
    // Reassign children to restarted node 2.
    for child_id in [left_id, right_id] {
        srv2.reassign_shard_owner(
            child_id,
            2,
            srv2.bind_addr().to_string(),
            (child_id as usize % 2) as u16,
            1,
        )
        .expect("reassign child");
    }
    let (_ptr, _sup) = srv2.save_shard0_durable().expect("persist shard0");

    let mut client2 =
        DbnodeRpcClient::connect(srv2.bind_addr(), Some(AUTH_TOKEN.as_bytes().to_vec()))
            .expect("connect restarted dbnode");
    client2
        .hello(AUTH_TOKEN.as_bytes().to_vec(), TENANT, RPC_TIMEOUT)
        .unwrap();

    // Cold Query drives non-blocking SST reads via LaneLfsBridge across both children!
    let expected = [
        (left_id, vec![(1, "alice".to_string()), (2, "bob".to_string())]),
        (right_id, vec![(10, "carol".to_string()), (20, "dave".to_string())]),
    ];
    for (child_id, want) in expected {
        let q = client2
            .call(
                RpcRequest::Query {
                    shard_id: child_id,
                    route_epoch: 0,
                    sql: "SELECT id, name FROM acct ORDER BY id ASC".to_string(),
                    params: Vec::new(),
                    limit: 20,
                    cursor: Vec::new(),
                },
                RPC_TIMEOUT,
            )
            .unwrap();
        let got: Vec<(i64, String)> = match q {
            RpcResponse::Query { rows, .. } => rows
                .into_iter()
                .map(|r| (int_val(&r.values[0]), text_val(&r.values[1]).to_string()))
                .collect(),
            other => panic!("expected Query on child {child_id}, got {other:?}"),
        };
        assert_eq!(got, want, "split child {child_id} returned wrong rows");
    }

    srv2.shutdown();
}
