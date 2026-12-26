//! Multi-node cluster end-to-end tests and deterministic seeded fault simulator
//! for `morzedb-mdnode`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morzedb_fsck::audit_cluster;
use morzedb_mdnode::cluster::{now_ms, ClusterMetaStore, InMemoryClusterStore};
use morzedb_mdnode::config::MdnodeConfig;
use morzedb_mdnode::meta::ShardZero;
use morzedb_mdnode::outbox::TempPinTable;
use morzedb_mdnode::server::MdnodeServer;
use morzedb_proto::{
    decode_response, encode_request_envelope, BatchStmt, ErrorCode, RequestEnvelope, RpcRequest,
    RpcResponse, SavepointOp, SqlValue, PROTOCOL_VERSION,
};

fn unique_temp_dir(prefix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("{prefix}_{}_{nanos}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn node_cfg(node_id: u64, data_dir: PathBuf) -> MdnodeConfig {
    let mut cfg = MdnodeConfig::default();
    cfg.node_id = node_id;
    cfg.bind_addr = "127.0.0.1:0".parse().unwrap();
    cfg.data_dir = data_dir;
    cfg.lanes = 2;
    cfg.tenant_id = "tenant-a".to_string();
    cfg.lease_ttl_ms = 5_000;
    cfg.metrics_bind = Some("127.0.0.1:0".parse().unwrap());
    cfg.log_level = "debug".to_string();
    cfg
}

fn send_rpc(addr: SocketAddr, req: RpcRequest) -> RpcResponse {
    let mut stream = TcpStream::connect(addr).expect("connect to mdnode");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set read timeout");
    let env = RequestEnvelope {
        protocol_version: PROTOCOL_VERSION,
        deadline_ms: 0,
        auth_token: Vec::new(),
        request: req,
    };
    let payload = encode_request_envelope(&env).expect("encode envelope");
    let len = payload.len() as u32;
    stream.write_all(&len.to_le_bytes()).expect("write len");
    stream.write_all(&payload).expect("write payload");
    stream.flush().expect("flush");

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).expect("read resp len");
    let resp_len = u32::from_le_bytes(len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    stream.read_exact(&mut resp_buf).expect("read resp payload");
    decode_response(&resp_buf).expect("decode response")
}

fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set http timeout");
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).expect("write http req");
    stream.flush().expect("flush http req");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read http resp");
    let status_code = raw
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status_code, body)
}

fn assert_shard_bounds_contiguous(s0: &ShardZero) {
    let mut by_group: BTreeMap<u64, Vec<(Vec<u8>, Vec<u8>, u64)>> = BTreeMap::new();
    for sid in s0.all_shard_ids() {
        if let Some(rec) = s0.get_shard(sid) {
            if rec.state != "split" {
                by_group
                    .entry(rec.group_id)
                    .or_default()
                    .push((rec.low_key, rec.high_key, rec.shard_id));
            }
        }
    }
    for (group_id, mut ranges) in by_group {
        ranges.sort_by(|a, b| a.0.cmp(&b.0));
        if ranges.is_empty() {
            continue;
        }
        assert!(
            ranges[0].0.is_empty(),
            "group {group_id} first shard {} must have empty low_key, got {:?}",
            ranges[0].2,
            ranges[0].0
        );
        for pair in ranges.windows(2) {
            let (ref _prev_low, ref prev_high, prev_id) = pair[0];
            let (ref next_low, ref _next_high, next_id) = pair[1];
            assert!(
                !prev_high.is_empty(),
                "group {group_id} non-last shard {prev_id} has empty high_key"
            );
            assert_eq!(
                prev_high, next_low,
                "group {group_id} gap or overlap between shard {prev_id} and shard {next_id}"
            );
        }
        let last = ranges.last().unwrap();
        assert!(
            last.1.is_empty(),
            "group {group_id} last shard {} must have empty high_key, got {:?}",
            last.2,
            last.1
        );
    }
}

fn query_kv_map(addr: SocketAddr, shard_id: u64, route_epoch: u64) -> BTreeMap<i64, i64> {
    let resp = send_rpc(
        addr,
        RpcRequest::Query {
            shard_id,
            route_epoch,
            sql: "SELECT k, v FROM kv ORDER BY k".to_string(),
            params: vec![],
            limit: 1000,
            cursor: vec![],
        },
    );
    match resp {
        RpcResponse::Query { rows, .. } => {
            let mut map = BTreeMap::new();
            for row in rows {
                let k = match row.values[0] {
                    SqlValue::Int(i) => i,
                    ref other => panic!("expected int key, got {other:?}"),
                };
                let v = match row.values[1] {
                    SqlValue::Int(i) => i,
                    ref other => panic!("expected int val, got {other:?}"),
                };
                map.insert(k, v);
            }
            map
        }
        other => panic!("expected Query ok, got {other:?}"),
    }
}

struct Xorshift64(u64);

impl Xorshift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_range(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }
}

#[test]
fn two_mdnode_failover_seal_dedupe_snapshot_and_fsck() {
    let dir1 = unique_temp_dir("morzedb_e2e_n1");
    let dir2 = unique_temp_dir("morzedb_e2e_n2");
    let store = Arc::new(InMemoryClusterStore::new());

    let mut n1 = MdnodeServer::start_with_store(node_cfg(1, dir1.clone()), store.clone())
        .expect("start mdnode-1");
    let addr1 = n1.local_addr();
    let m1 = n1.metrics_addr().expect("mdnode-1 metrics addr");

    // Verify observability endpoints on mdnode-1.
    let (hz_code, hz_body) = http_get(m1, "/healthz");
    assert_eq!(hz_code, 200);
    assert!(hz_body.contains("ok"), "unexpected /healthz body: {hz_body}");

    let (rz_code, rz_body) = http_get(m1, "/readyz");
    assert_eq!(rz_code, 200);
    assert!(rz_body.contains("ready"), "unexpected /readyz body: {rz_body}");

    // DDL: create tables for SQL rows and dedupe counter.
    let ddl = send_rpc(
        addr1,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
            params: vec![],
        },
    );
    assert!(matches!(ddl, RpcResponse::Exec { .. }), "ddl: {ddl:?}");

    let ddl_ctr = send_rpc(
        addr1,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 2,
            sql: "CREATE TABLE ctr (id INTEGER PRIMARY KEY, n INTEGER)".to_string(),
            params: vec![],
        },
    );
    assert!(matches!(ddl_ctr, RpcResponse::Exec { .. }), "ddl_ctr: {ddl_ctr:?}");

    // Basic SQL INSERT.
    let ins1 = send_rpc(
        addr1,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 3,
            sql: "INSERT INTO items (id, val) VALUES (1, 'alpha')".to_string(),
            params: vec![],
        },
    );
    assert!(matches!(ins1, RpcResponse::Exec { .. }), "ins1: {ins1:?}");

    let ins_ctr = send_rpc(
        addr1,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 4,
            sql: "INSERT INTO ctr (id, n) VALUES (1, 0)".to_string(),
            params: vec![],
        },
    );
    assert!(matches!(ins_ctr, RpcResponse::Exec { .. }), "ins_ctr: {ins_ctr:?}");

    // ExecBatch with request_id = 42 (must be deduped after failover).
    let batch_req = RpcRequest::ExecBatch {
        shard_id: 1,
        route_epoch: 0,
        request_id: 42,
        statements: vec![
            BatchStmt {
                sql: "INSERT INTO items (id, val) VALUES (2, 'beta')".to_string(),
                params: vec![],
            },
            BatchStmt {
                sql: "UPDATE ctr SET n = n + 1 WHERE id = 1".to_string(),
                params: vec![],
            },
        ],
    };
    let batch_resp = send_rpc(addr1, batch_req.clone());
    assert!(
        matches!(batch_resp, RpcResponse::ExecBatch { .. }),
        "batch: {batch_resp:?}"
    );

    // InteractiveTx with Savepoint + RollbackTo + Commit.
    let tx_id = match send_rpc(
        addr1,
        RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: 0,
            ttl_ms: 10_000,
        },
    ) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    let s1 = send_rpc(
        addr1,
        RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "INSERT INTO items (id, val) VALUES (10, 'committed')".to_string(),
            params: vec![],
            savepoint_op: SavepointOp::None,
        },
    );
    assert!(matches!(s1, RpcResponse::TxStep { .. }), "s1: {s1:?}");
    let s2 = send_rpc(
        addr1,
        RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "INSERT INTO items (id, val) VALUES (11, 'rolled_back')".to_string(),
            params: vec![],
            savepoint_op: SavepointOp::Begin("sp1".to_string()),
        },
    );
    assert!(matches!(s2, RpcResponse::TxStep { .. }), "s2: {s2:?}");
    let s3 = send_rpc(
        addr1,
        RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: String::new(),
            params: vec![],
            savepoint_op: SavepointOp::RollbackTo("sp1".to_string()),
        },
    );
    assert!(matches!(s3, RpcResponse::TxStep { .. }), "s3: {s3:?}");
    let c1 = send_rpc(
        addr1,
        RpcRequest::TxCommit {
            shard_id: 1,
            tx_id,
            request_id: 43,
        },
    );
    assert!(matches!(c1, RpcResponse::TxCommit { .. }), "c1: {c1:?}");

    // Minor compaction flushes memtable + persists manifest/SST chunks to store.
    let cmp = send_rpc(
        addr1,
        RpcRequest::Compact {
            shard_id: 1,
            cf_id: Some(0),
            force_rewrite_clamped: false,
            major: false,
        },
    );
    assert!(matches!(cmp, RpcResponse::Compact { .. }), "compact: {cmp:?}");

    // Check /metrics returns HTTP 200 with Prometheus counters.
    let (m_code, m_body) = http_get(m1, "/metrics");
    assert_eq!(m_code, 200);
    assert!(
        m_body.contains("mdnode_requests_total"),
        "missing mdnode_requests_total in /metrics"
    );

    // Record shard 1 route_epoch and active chunk IDs before failover.
    let pre_rec = n1.shard_zero().get_shard(1).expect("shard 1 record");
    let pre_route_epoch = pre_rec.route_epoch;
    let pre_manifest_cid = pre_rec.manifest_chunk_id;
    let pre_log_manifest_cid = pre_rec.log_manifest_chunk_id;
    n1.shard_zero()
        .save_snapshot(store.as_ref())
        .expect("save shard zero snapshot");

    // Start mdnode-2 sharing the same ClusterMetaStore.
    let mut n2 = MdnodeServer::start_with_store(node_cfg(2, dir2.clone()), store.clone())
        .expect("start mdnode-2");
    let addr2 = n2.local_addr();

    // Expire mdnode-1's lease and reconcile dead leases on mdnode-2.
    store.expire_lease_now(1);
    let claimed = n2.reconcile_dead_leases().expect("reconcile_dead_leases");
    assert!(
        claimed.iter().any(|r| r.shard_id == 1 && r.owner_node_id == 2),
        "expected mdnode-2 to claim shard 1, got {claimed:?}"
    );
    let post_rec = n2.shard_zero().get_shard(1).expect("post shard 1 record");
    assert_eq!(post_rec.owner_node_id, 2);
    assert!(
        post_rec.route_epoch > pre_route_epoch,
        "route_epoch must bump on failover: pre={pre_route_epoch}, post={}",
        post_rec.route_epoch
    );

    // Verify mdnode-1's chunks were sealed and reject zombie writes.
    for &cid in &[pre_manifest_cid, pre_log_manifest_cid] {
        if cid != 0 {
            assert!(
                store.is_chunk_sealed(cid),
                "chunk {cid:#x} should be sealed after failover"
            );
            assert!(
                store.put_chunk(cid, b"zombie-write".to_vec()).is_err(),
                "zombie write to sealed chunk {cid:#x} must fail"
            );
        }
    }

    // Resend request_id = 42 on mdnode-2; DedupeRing rehydration must execute it ONCE.
    // Note: MDBC v2 WalBatch does not currently tag ExecBatch separately, so rehydrated
    // entries may return RpcResponse::Exec with the cached rows_affected count.
    let dup = send_rpc(addr2, batch_req);
    assert!(
        matches!(
            dup,
            RpcResponse::ExecBatch { .. } | RpcResponse::Exec { rows_affected: 2, .. }
        ),
        "deduped retry on mdnode-2: {dup:?}"
    );

    let ctr_q = send_rpc(
        addr2,
        RpcRequest::Query {
            shard_id: 1,
            route_epoch: post_rec.route_epoch,
            sql: "SELECT n FROM ctr WHERE id = 1".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    );
    match ctr_q {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].values[0],
                SqlValue::Int(1),
                "request_id=42 should execute once, not twice"
            );
        }
        other => panic!("expected ctr query ok, got {other:?}"),
    }

    // Verify all committed SQL rows survived failover and rolled-back row 11 did not.
    let items_q = send_rpc(
        addr2,
        RpcRequest::Query {
            shard_id: 1,
            route_epoch: post_rec.route_epoch,
            sql: "SELECT id, val FROM items ORDER BY id".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    );
    match items_q {
        RpcResponse::Query { rows, .. } => {
            let ids: Vec<i64> = rows
                .iter()
                .map(|r| match r.values[0] {
                    SqlValue::Int(i) => i,
                    ref other => panic!("expected int id, got {other:?}"),
                })
                .collect();
            assert_eq!(ids, vec![1, 2, 10]);
        }
        other => panic!("expected items query ok, got {other:?}"),
    }

    // Exercise live SPLIT AT on mdnode-2 and verify contiguous shard bounds.
    let split = send_rpc(
        addr2,
        RpcRequest::Split {
            shard_id: 1,
            split_key: b"m".to_vec(),
            request_id: 50,
        },
    );
    match split {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            route_epoch,
        } => {
            assert_ne!(left_shard_id, right_shard_id);
            assert!(route_epoch > post_rec.route_epoch);
        }
        other => panic!("expected Split ok, got {other:?}"),
    }
    assert_shard_bounds_contiguous(n2.shard_zero());

    // Persist snapshot and run morzedb_fsck::audit_cluster.
    n2.shard_zero()
        .save_snapshot(store.as_ref())
        .expect("save shard zero snapshot before fsck");
    let report = audit_cluster(store.as_ref(), n2.shard_zero(), &[], None, false, 0);
    assert!(
        report.is_clean(),
        "expected clean fsck report, got issues: {:?}",
        report.issues
    );

    n1.shutdown();
    n2.shutdown();
    let _ = std::fs::remove_dir_all(&dir1);
    let _ = std::fs::remove_dir_all(&dir2);
}

#[test]
fn deterministic_seeded_cluster_fault_simulator() {
    let seeds = [0xDEAD_BEEF_CAFE_BABEu64, 0x1234_5678_9ABC_DEF0u64];

    for seed in seeds {
        let mut rng = Xorshift64(seed);
        let dir1 = unique_temp_dir("morzedb_sim_n1");
        let dir2 = unique_temp_dir("morzedb_sim_n2");
        let store = Arc::new(InMemoryClusterStore::new());

        let mut n1 = MdnodeServer::start_with_store(node_cfg(1, dir1.clone()), store.clone())
            .expect("start sim n1");
        let mut active_node = 1u64;
        let mut active_route_epoch = 0u64;
        let mut next_req_id = 1u64;

        let init = send_rpc(
            n1.local_addr(),
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: active_route_epoch,
                request_id: next_req_id,
                sql: "CREATE TABLE kv (k INTEGER PRIMARY KEY, v INTEGER)".to_string(),
                params: vec![],
            },
        );
        next_req_id += 1;
        assert!(matches!(init, RpcResponse::Exec { .. }), "init: {init:?}");

        n1.shard_zero()
            .save_snapshot(store.as_ref())
            .expect("save init snapshot");
        let mut n2 = MdnodeServer::start_with_store(node_cfg(2, dir2.clone()), store.clone())
            .expect("start sim n2");

        let mut oracle: BTreeMap<i64, i64> = BTreeMap::new();
        let mut pin_table = TempPinTable::new();
        let mut pin_counts: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        let mut sealed_seen: BTreeSet<u128> = BTreeSet::new();

        for step in 0..160u64 {
            let addr = if active_node == 1 {
                n1.local_addr()
            } else {
                n2.local_addr()
            };
            let op = rng.next_range(10);

            match op {
                0..=3 => {
                    // Single Exec INSERT/UPDATE/DELETE synced with oracle.
                    let k = (rng.next_range(32) + 1) as i64;
                    let v = (rng.next_range(10_000)) as i64;
                    let sql = if oracle.contains_key(&k) && rng.next_range(4) == 0 {
                        oracle.remove(&k);
                        "DELETE FROM kv WHERE k = ?".to_string()
                    } else if oracle.contains_key(&k) {
                        oracle.insert(k, v);
                        "UPDATE kv SET v = ?2 WHERE k = ?1".to_string()
                    } else {
                        oracle.insert(k, v);
                        "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string()
                    };
                    let params = if sql.starts_with("DELETE") {
                        vec![SqlValue::Int(k)]
                    } else {
                        vec![SqlValue::Int(k), SqlValue::Int(v)]
                    };
                    let resp = send_rpc(
                        addr,
                        RpcRequest::Exec {
                            shard_id: 1,
                            route_epoch: active_route_epoch,
                            request_id: next_req_id,
                            sql,
                            params,
                        },
                    );
                    next_req_id += 1;
                    assert!(
                        matches!(resp, RpcResponse::Exec { .. }),
                        "seed={seed:#x} step={step} exec failed: {resp:?}"
                    );
                }
                4..=5 => {
                    // Atomic ExecBatch write synced with oracle.
                    let k1 = (rng.next_range(32) + 1) as i64;
                    let k2 = (rng.next_range(32) + 1) as i64;
                    let v1 = (rng.next_range(10_000)) as i64;
                    let v2 = (rng.next_range(10_000)) as i64;
                    let stmt = |k: i64, v: i64, map: &mut BTreeMap<i64, i64>| {
                        if map.contains_key(&k) {
                            map.insert(k, v);
                            BatchStmt {
                                sql: "UPDATE kv SET v = ?2 WHERE k = ?1".to_string(),
                                params: vec![SqlValue::Int(k), SqlValue::Int(v)],
                            }
                        } else {
                            map.insert(k, v);
                            BatchStmt {
                                sql: "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
                                params: vec![SqlValue::Int(k), SqlValue::Int(v)],
                            }
                        }
                    };
                    let s1 = stmt(k1, v1, &mut oracle);
                    let s2 = stmt(k2, v2, &mut oracle);
                    let resp = send_rpc(
                        addr,
                        RpcRequest::ExecBatch {
                            shard_id: 1,
                            route_epoch: active_route_epoch,
                            request_id: next_req_id,
                            statements: vec![s1, s2],
                        },
                    );
                    next_req_id += 1;
                    assert!(
                        matches!(resp, RpcResponse::ExecBatch { .. }),
                        "seed={seed:#x} step={step} batch failed: {resp:?}"
                    );
                }
                6 => {
                    // TempPin + unpin refcount invariant check.
                    let hash = format!("h-{}", rng.next_range(8)).into_bytes();
                    let t = now_ms();
                    if rng.next_range(2) == 0 {
                        pin_table.pin(hash.clone(), 60_000, t).expect("pin");
                        *pin_counts.entry(hash.clone()).or_insert(0) += 1;
                        assert!(pin_table.is_pinned(&hash, t));
                    } else if let Some(cnt) = pin_counts.get_mut(&hash) {
                        if *cnt > 0 {
                            *cnt -= 1;
                            let _ = pin_table.unpin(&hash);
                            if *cnt == 0 {
                                assert!(!pin_table.is_pinned(&hash, t));
                            } else {
                                assert!(
                                    pin_table.is_pinned(&hash, t),
                                    "concurrent pin dropped early for {hash:?} (remaining={cnt})"
                                );
                            }
                        }
                    }
                }
                7 => {
                    // Minor or major compaction.
                    let major = rng.next_range(2) == 0;
                    let resp = send_rpc(
                        addr,
                        RpcRequest::Compact {
                            shard_id: 1,
                            cf_id: Some(0),
                            force_rewrite_clamped: false,
                            major,
                        },
                    );
                    assert!(
                        matches!(resp, RpcResponse::Compact { .. }),
                        "seed={seed:#x} step={step} compact failed: {resp:?}"
                    );
                }
                8 => {
                    // Lease expiry -> reconcile_dead_leases failover -> zombie write rejection.
                    let (old_srv, new_srv, new_dir, old_id, new_id) = if active_node == 1 {
                        (&n1, &mut n2, dir2.clone(), 1u64, 2u64)
                    } else {
                        (&n2, &mut n1, dir1.clone(), 2u64, 1u64)
                    };
                    let _ = send_rpc(
                        old_srv.local_addr(),
                        RpcRequest::Compact {
                            shard_id: 1,
                            cf_id: Some(0),
                            force_rewrite_clamped: false,
                            major: false,
                        },
                    );
                    // Shut down the stale peer BEFORE saving old_srv's ShardZero snapshot,
                    // otherwise the stale peer's shutdown snapshot would overwrite old_srv's.
                    let pre = old_srv.shard_zero().get_shard(1).expect("shard 1 pre");
                    new_srv.shutdown();
                    old_srv
                        .shard_zero()
                        .save_snapshot(store.as_ref())
                        .expect("save snapshot before failover");

                    // Expire old owner's lease and let new owner load latest ShardZero & claim.
                    store.expire_lease_now(old_id);
                    *new_srv = MdnodeServer::start_with_store(
                        node_cfg(new_id, new_dir),
                        store.clone(),
                    )
                    .expect("restart failover peer");
                    let _claimed = new_srv
                        .reconcile_dead_leases()
                        .expect("sim reconcile_dead_leases");
                    // Refresh route epoch from new owner's ShardZero record.
                    if let Some(rec) = new_srv.shard_zero().get_shard(1) {
                        active_route_epoch = rec.route_epoch;
                    }
                    for &cid in &[pre.manifest_chunk_id, pre.log_manifest_chunk_id] {
                        if cid != 0 && store.is_chunk_sealed(cid) {
                            sealed_seen.insert(cid);
                            assert!(
                                store.put_chunk(cid, b"zombie".to_vec()).is_err(),
                                "seed={seed:#x} step={step} zombie write succeeded on {cid:#x}"
                            );
                        }
                    }
                    active_node = new_id;
                }
                _ => {
                    // Periodic Drain + clean shutdown + reopen of the active node.
                    let (srv, dir) = if active_node == 1 {
                        (&mut n1, dir1.clone())
                    } else {
                        (&mut n2, dir2.clone())
                    };
                    let drain = send_rpc(srv.local_addr(), RpcRequest::Drain { timeout_ms: 2_000 });
                    assert!(matches!(drain, RpcResponse::Drain { ok: true, .. }));
                    srv.shutdown();

                    let reopened =
                        MdnodeServer::start_with_store(node_cfg(active_node, dir), store.clone())
                            .expect("reopen active node");
                    *srv = reopened;
                    let actual = query_kv_map(srv.local_addr(), 1, active_route_epoch);
                    assert_eq!(
                        actual, oracle,
                        "seed={seed:#x} step={step} oracle mismatch after reopen"
                    );
                }
            }
        }

        let final_srv = if active_node == 1 { &n1 } else { &n2 };
        let final_map = query_kv_map(final_srv.local_addr(), 1, active_route_epoch);
        assert_eq!(
            final_map, oracle,
            "seed={seed:#x} final oracle mismatch"
        );
        assert_shard_bounds_contiguous(final_srv.shard_zero());

        n1.shutdown();
        n2.shutdown();
        let _ = std::fs::remove_dir_all(&dir1);
        let _ = std::fs::remove_dir_all(&dir2);
    }
}

#[test]
fn drain_and_clean_handoff_preserves_all_committed_writes() {
    let dir1 = unique_temp_dir("morzedb_handoff_n1");
    let dir2 = unique_temp_dir("morzedb_handoff_n2");
    let store = Arc::new(InMemoryClusterStore::new());

    let mut n1 = MdnodeServer::start_with_store(node_cfg(1, dir1.clone()), store.clone())
        .expect("start mdnode-1");
    let addr1 = n1.local_addr();
    let m1 = n1.metrics_addr().expect("metrics addr");

    let ddl = send_rpc(
        addr1,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE kv (k INTEGER PRIMARY KEY, v INTEGER)".to_string(),
            params: vec![],
        },
    );
    assert!(matches!(ddl, RpcResponse::Exec { .. }));

    let mut expected = BTreeMap::new();
    for i in 1..=20i64 {
        let v = i * 10;
        expected.insert(i, v);
        let resp = send_rpc(
            addr1,
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                request_id: 1 + i as u64,
                sql: "INSERT INTO kv (k, v) VALUES (?, ?)".to_string(),
                params: vec![SqlValue::Int(i), SqlValue::Int(v)],
            },
        );
        assert!(matches!(resp, RpcResponse::Exec { .. }), "insert {i}: {resp:?}");
    }

    let (ready_before, _) = http_get(m1, "/readyz");
    assert_eq!(ready_before, 200);

    let drain = send_rpc(addr1, RpcRequest::Drain { timeout_ms: 5_000 });
    assert!(
        matches!(drain, RpcResponse::Drain { ok: true, .. }),
        "drain: {drain:?}"
    );

    let (ready_after, _) = http_get(m1, "/readyz");
    assert_eq!(ready_after, 503);

    let rejected = send_rpc(
        addr1,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 999,
            sql: "INSERT INTO kv (k, v) VALUES (999, 999)".to_string(),
            params: vec![],
        },
    );
    assert!(
        matches!(
            rejected,
            RpcResponse::Error(ref e) if e.code == ErrorCode::Overloaded
        ),
        "expected Overloaded during drain, got {rejected:?}"
    );

    n1.shutdown();

    let mut n2 = MdnodeServer::start_with_store(node_cfg(2, dir2.clone()), store.clone())
        .expect("start mdnode-2");
    let _ = n2.reconcile_dead_leases().expect("reconcile on n2");
    let route_epoch = n2
        .shard_zero()
        .get_shard(1)
        .map(|r| r.route_epoch)
        .unwrap_or(0);
    let actual = query_kv_map(n2.local_addr(), 1, route_epoch);
    assert_eq!(actual, expected, "all 20 committed rows must survive handoff");

    n2.shutdown();
    let _ = std::fs::remove_dir_all(&dir1);
    let _ = std::fs::remove_dir_all(&dir2);
}
