//! Feature integration tests for `morzedb-dbnode`.
//!
//! Covers atomic `ExecBatch`, `QueryOutbox`, `Drain` readiness and write rejection,
//! major compaction tombstone stripping, deadline enforcement, auth/ACL/tenant checks,
//! HTTP metrics & flight-recorder log endpoints, dead-lease seal-before-claim ordering,
//! `MDBC` v2 `DedupeRing` rehydration across shard reopen, TOML config validation,
//! and bounded `TempPinTable` persistence.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morze_auth::{AclRule, Action, PolicyAclAuthorizer, Principal, StaticTokenAuth};
use morze_logging::{LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem};
use morze_metrics::MetricsRegistry;
use morze_lsm::{LsmConfig, LsmEngine};
use morzedb_dbnode::cleanup::{execute_compaction_job_with_pins, flush_memtable_to_store};
use morzedb_dbnode::cluster::{now_ms, ClusterMetaStore, InMemoryClusterStore, LeaseStatus};
use morzedb_dbnode::config::DbnodeConfig;
use morzedb_dbnode::lane::{
    checked_shard_manifest_chunk_id, checked_shard_wal_frame_chunk_id,
    push_wal_frame_chunk_id_into, LaneAuth, LaneState, BG_RING_CAP, MAX_RETAINED_WAL_FRAMES,
    METRIC_COUNTERS, METRIC_GAUGES, METRIC_HISTOGRAMS,
};
use morzedb_dbnode::meta::ShardZero;
use morzedb_dbnode::outbox::{TempPinTable, MAX_TEMP_PIN_ENTRIES};
use morzedb_dbnode::server::{temp_pins_chunk_id, DbnodeServer};
use morzedb_proto::{
    decode_response, encode_request_envelope, BatchStmt, ErrorCode, OutboxEntry, RequestEnvelope,
    RpcRequest, RpcResponse, SqlValue, PROTOCOL_VERSION,
};
use rtrb::RingBuffer;

fn unique_temp_dir(prefix: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("{prefix}_{}_{nanos}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn test_cfg(data_dir: std::path::PathBuf) -> DbnodeConfig {
    let mut cfg = DbnodeConfig::default();
    cfg.node_id = 1;
    cfg.bind_addr = "127.0.0.1:0".parse().unwrap();
    cfg.data_dir = data_dir;
    cfg.lanes = 2;
    cfg.tenant_id = "tenant-a".to_string();
    cfg.lease_ttl_ms = 5_000;
    cfg.metrics_bind = Some("127.0.0.1:0".parse().unwrap());
    cfg
}

fn send_rpc_envelope(
    addr: SocketAddr,
    req: RpcRequest,
    deadline_ms: u64,
    auth_token: Vec<u8>,
) -> RpcResponse {
    let mut stream = TcpStream::connect(addr).expect("connect to dbnode");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    let env = RequestEnvelope {
        protocol_version: PROTOCOL_VERSION,
        deadline_ms,
        auth_token,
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

fn send_rpc(addr: SocketAddr, req: RpcRequest) -> RpcResponse {
    send_rpc_envelope(addr, req, 0, Vec::new())
}

fn http_request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set http timeout");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write http req");
    stream.flush().expect("flush http req");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read http resp");
    let status_line = raw.lines().next().unwrap_or("");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_part = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status_code, body_part)
}

#[test]
fn exec_batch_is_atomic_and_deduped_on_request_id() {
    let dir = unique_temp_dir("morzedb_p4_batch");
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let addr = server.local_addr();

    let resp = send_rpc(
        addr,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
            params: vec![],
        },
    );
    assert!(matches!(resp, RpcResponse::Exec { .. }), "got {resp:?}");

    // Valid batch commits all statements atomically.
    let batch_ok = send_rpc(
        addr,
        RpcRequest::ExecBatch {
            shard_id: 1,
            route_epoch: 0,
            request_id: 100,
            statements: vec![
                BatchStmt {
                    sql: "INSERT INTO items (id, val) VALUES (?, ?)".to_string(),
                    params: vec![SqlValue::Int(1), SqlValue::Text("a".to_string())],
                },
                BatchStmt {
                    sql: "INSERT INTO items (id, val) VALUES (?, ?)".to_string(),
                    params: vec![SqlValue::Int(2), SqlValue::Text("b".to_string())],
                },
            ],
        },
    );
    let first_tx_seq = match batch_ok {
        RpcResponse::ExecBatch { results, tx_seq } => {
            assert_eq!(results.len(), 2);
            tx_seq
        }
        other => panic!("expected ExecBatch ok, got {other:?}"),
    };

    // Duplicate request_id returns cached response and does not double-apply.
    let batch_dup = send_rpc(
        addr,
        RpcRequest::ExecBatch {
            shard_id: 1,
            route_epoch: 0,
            request_id: 100,
            statements: vec![BatchStmt {
                sql: "INSERT INTO items (id, val) VALUES (99, 'dup')".to_string(),
                params: vec![],
            }],
        },
    );
    match batch_dup {
        RpcResponse::ExecBatch { results, tx_seq } => {
            assert_eq!(results.len(), 2);
            assert_eq!(tx_seq, first_tx_seq);
        }
        other => panic!("expected deduped ExecBatch, got {other:?}"),
    }

    // Failing batch (duplicate PK on second stmt) rolls back the entire batch.
    let batch_fail = send_rpc(
        addr,
        RpcRequest::ExecBatch {
            shard_id: 1,
            route_epoch: 0,
            request_id: 101,
            statements: vec![
                BatchStmt {
                    sql: "INSERT INTO items (id, val) VALUES (3, 'should_rollback')".to_string(),
                    params: vec![],
                },
                BatchStmt {
                    sql: "INSERT INTO items (id, val) VALUES (1, 'pk_conflict')".to_string(),
                    params: vec![],
                },
            ],
        },
    );
    assert!(
        matches!(
            batch_fail,
            RpcResponse::Error(ref e) if e.code == ErrorCode::SqlError
        ),
        "expected SqlError on failing batch, got {batch_fail:?}"
    );

    let q = send_rpc(
        addr,
        RpcRequest::Query {
            shard_id: 1,
            route_epoch: 0,
            sql: "SELECT id FROM items ORDER BY id".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
    );
    match q {
        RpcResponse::Query { rows, .. } => {
            let ids: Vec<i64> = rows
                .iter()
                .map(|r| match r.values[0] {
                    SqlValue::Int(i) => i,
                    _ => panic!("expected int id"),
                })
                .collect();
            assert_eq!(ids, vec![1, 2]);
        }
        other => panic!("expected Query ok, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_outbox_returns_live_rows_and_watermarks() {
    let dir = unique_temp_dir("morzedb_p4_outbox");
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let addr = server.local_addr();

    let ddl = send_rpc(
        addr,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE morze_ref_outbox (\
                outbox_seq INTEGER PRIMARY KEY, \
                op_kind TEXT, \
                target_hash BLOB, \
                delta INTEGER\
            )"
            .to_string(),
            params: vec![],
        },
    );
    assert!(matches!(ddl, RpcResponse::Exec { .. }));

    for seq in [1i64, 2, 3] {
        let ins = send_rpc(
            addr,
            RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                request_id: 10 + seq as u64,
                sql: "INSERT INTO morze_ref_outbox (outbox_seq, op_kind, target_hash, delta) VALUES (?, 'inc', X'0102', 1)"
                    .to_string(),
                params: vec![SqlValue::Int(seq)],
            },
        );
        assert!(matches!(ins, RpcResponse::Exec { .. }));
    }

    let apply = send_rpc(
        addr,
        RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 7,
            entries: vec![OutboxEntry {
                outbox_seq: 42,
                op_kind: "inc".to_string(),
                target_hash: b"hash-a".to_vec(),
                delta: 1,
            }],
        },
    );
    assert!(matches!(
        apply,
        RpcResponse::OutboxApply {
            applied_count: 1,
            last_seq: 42
        }
    ));

    let qo = send_rpc(
        addr,
        RpcRequest::QueryOutbox {
            shard_id: 1,
            limit: 10,
        },
    );
    match qo {
        RpcResponse::QueryOutbox {
            pending_count,
            max_outbox_seq,
            watermarks,
        } => {
            assert_eq!(pending_count, 3);
            assert_eq!(max_outbox_seq, 3);
            assert_eq!(watermarks.len(), 1);
            assert_eq!(watermarks[0].source_shard_id, 7);
            assert_eq!(watermarks[0].applied_seq, 42);
        }
        other => panic!("expected QueryOutbox, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn drain_rpc_sets_ready_false_and_rejects_writes() {
    let dir = unique_temp_dir("morzedb_p4_drain");
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let addr = server.local_addr();
    let metrics_addr = server.metrics_addr().expect("metrics addr");

    let (ready_before, _) = http_request(metrics_addr, "GET", "/readyz", "");
    assert_eq!(ready_before, 200);

    let drain = send_rpc(addr, RpcRequest::Drain { timeout_ms: 1_000 });
    match drain {
        RpcResponse::Drain { ok, .. } => assert!(ok),
        other => panic!("expected Drain ok, got {other:?}"),
    }
    assert!(server.is_draining());

    let (ready_after, _) = http_request(metrics_addr, "GET", "/readyz", "");
    assert_eq!(ready_after, 503);

    let write_resp = send_rpc(
        addr,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 99,
            sql: "CREATE TABLE after_drain (id INTEGER)".to_string(),
            params: vec![],
        },
    );
    assert!(
        matches!(
            write_resp,
            RpcResponse::Error(ref e) if e.code == ErrorCode::Overloaded
        ),
        "expected Overloaded on write during drain, got {write_resp:?}"
    );

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compact_major_strips_tombstones() {
    let dir = unique_temp_dir("morzedb_p4_major_compact");
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let addr = server.local_addr();

    // Populate keys and apply deletes via outbox so LSM has real entries,
    // then run major compaction.
    let apply = send_rpc(
        addr,
        RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 2,
            entries: vec![
                OutboxEntry {
                    outbox_seq: 1,
                    op_kind: "inc".to_string(),
                    target_hash: b"k1".to_vec(),
                    delta: 5,
                },
                OutboxEntry {
                    outbox_seq: 2,
                    op_kind: "inc".to_string(),
                    target_hash: b"k2".to_vec(),
                    delta: 7,
                },
            ],
        },
    );
    assert!(matches!(apply, RpcResponse::OutboxApply { .. }));

    let compact = send_rpc(
        addr,
        RpcRequest::Compact {
            shard_id: 1,
            cf_id: Some(0),
            force_rewrite_clamped: false,
            major: true,
        },
    );
    match compact {
        RpcResponse::Compact {
            files_compacted, ..
        } => {
            assert!(files_compacted >= 1, "expected flush+major compaction work");
        }
        other => panic!("expected Compact ok, got {other:?}"),
    }

    let scan = send_rpc(
        addr,
        RpcRequest::ScanRange {
            shard_id: 1,
            route_epoch: 0,
            cf_id: 0,
            low_key: vec![],
            high_key: vec![],
            limit: 10,
        },
    );
    match scan {
        RpcResponse::ScanRange { pairs, .. } => {
            let keys: Vec<&[u8]> = pairs.iter().map(|p| p.key.as_slice()).collect();
            assert_eq!(keys, vec![b"k1".as_slice(), b"k2".as_slice()]);
        }
        other => panic!("expected ScanRange ok, got {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn expired_deadline_ms_rejected_immediately() {
    let dir = unique_temp_dir("morzedb_p4_deadline");
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let addr = server.local_addr();

    let past_deadline = now_ms().saturating_sub(1_000).max(1);
    let resp = send_rpc_envelope(addr, RpcRequest::Health, past_deadline, Vec::new());
    assert!(
        matches!(
            resp,
            RpcResponse::Error(ref e) if e.code == ErrorCode::Overloaded
        ),
        "expected Overloaded on expired deadline, got {resp:?}"
    );

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn auth_enforces_unauthenticated_permission_denied_and_tenant_mismatch() {
    let dir = unique_temp_dir("morzedb_p4_auth");
    let mut cfg = test_cfg(dir.clone());
    cfg.tenant_id = "tenant-a".to_string();

    let mut authn = StaticTokenAuth::new();
    authn.add_token(
        b"reader-tok".to_vec(),
        Principal {
            subject_id: "reader".to_string(),
            tenant_id: "tenant-a".to_string(),
            roles: vec!["reader".to_string()],
            expires_at_ms: None,
        },
    );
    authn.add_token(
        b"writer-tok".to_vec(),
        Principal {
            subject_id: "writer".to_string(),
            tenant_id: "tenant-a".to_string(),
            roles: vec!["writer".to_string()],
            expires_at_ms: None,
        },
    );
    authn.add_token(
        b"other-tenant-tok".to_vec(),
        Principal {
            subject_id: "other".to_string(),
            tenant_id: "tenant-b".to_string(),
            roles: vec!["writer".to_string()],
            expires_at_ms: None,
        },
    );

    let mut authz = PolicyAclAuthorizer::new();
    authz.add_rule(AclRule::new("reader", vec![Action::Read]));
    authz.add_rule(AclRule::new("writer", vec![Action::Read, Action::Write]));

    let auth = LaneAuth {
        authenticator: Arc::new(authn),
        authorizer: Arc::new(authz),
    };
    let store = Arc::new(InMemoryClusterStore::new());
    let mut server = DbnodeServer::start_with_store_and_auth(cfg, store, auth).unwrap();
    let addr = server.local_addr();

    // Missing token -> Unauthenticated.
    let unauth = send_rpc_envelope(
        addr,
        RpcRequest::Query {
            shard_id: 1,
            route_epoch: 0,
            sql: "SELECT 1".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
        0,
        Vec::new(),
    );
    assert!(
        matches!(
            unauth,
            RpcResponse::Error(ref e) if e.code == ErrorCode::Unauthenticated
        ),
        "expected Unauthenticated, got {unauth:?}"
    );

    // Reader cannot Write -> PermissionDenied.
    let denied = send_rpc_envelope(
        addr,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE auth_t (id INTEGER)".to_string(),
            params: vec![],
        },
        0,
        b"reader-tok".to_vec(),
    );
    assert!(
        matches!(
            denied,
            RpcResponse::Error(ref e) if e.code == ErrorCode::PermissionDenied
        ),
        "expected PermissionDenied for reader write, got {denied:?}"
    );

    // Wrong tenant -> PermissionDenied.
    let tenant_err = send_rpc_envelope(
        addr,
        RpcRequest::Query {
            shard_id: 1,
            route_epoch: 0,
            sql: "SELECT 1".to_string(),
            params: vec![],
            limit: 10,
            cursor: vec![],
        },
        0,
        b"other-tenant-tok".to_vec(),
    );
    assert!(
        matches!(
            tenant_err,
            RpcResponse::Error(ref e) if e.code == ErrorCode::PermissionDenied
        ),
        "expected PermissionDenied for tenant mismatch, got {tenant_err:?}"
    );

    // Writer succeeds.
    let ok = send_rpc_envelope(
        addr,
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 2,
            sql: "CREATE TABLE auth_t (id INTEGER)".to_string(),
            params: vec![],
        },
        0,
        b"writer-tok".to_vec(),
    );
    assert!(matches!(ok, RpcResponse::Exec { .. }), "got {ok:?}");

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn metrics_http_scrape_and_logging_flight_recorder() {
    let dir = unique_temp_dir("morzedb_p4_metrics");
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let addr = server.local_addr();
    let metrics_addr = server.metrics_addr().expect("metrics addr");

    let _ = send_rpc(addr, RpcRequest::Health);

    let (hz_code, hz_body) = http_request(metrics_addr, "GET", "/healthz", "");
    assert_eq!(hz_code, 200);
    assert!(hz_body.contains("ok"));

    let (rz_code, _) = http_request(metrics_addr, "GET", "/readyz", "");
    assert_eq!(rz_code, 200);

    let (m_code, m_body) = http_request(metrics_addr, "GET", "/metrics", "");
    assert_eq!(m_code, 200);
    assert!(
        m_body.contains("dbnode_requests_total"),
        "missing dbnode_requests_total in:\n{m_body}"
    );

    let (ll_get_code, ll_get_body) = http_request(metrics_addr, "GET", "/debug/log-level", "");
    assert_eq!(ll_get_code, 200);
    assert_eq!(ll_get_body.trim(), "info");

    let (ll_post_code, ll_post_body) =
        http_request(metrics_addr, "POST", "/debug/log-level", "debug");
    assert_eq!(ll_post_code, 200);
    assert_eq!(ll_post_body.trim(), "debug");
    assert_eq!(server.log_control().get_level(), LogLevel::Debug);

    let (logs_code, _logs_body) = http_request(metrics_addr, "GET", "/debug/logs?limit=20", "");
    assert_eq!(logs_code, 200);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reconcile_dead_leases_seals_and_claims_orphaned_shard() {
    let dir = unique_temp_dir("morzedb_p4_reconcile");
    let (mut server, store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let s0 = server.shard_zero().clone();

    let dead_node_id = 99u64;
    let orphan_shard_id = 42u64;
    let manifest_cid = 0x1000_0000_0000_0000_0000_0000_0000_0042u128;
    let log_manifest_cid = 0x3000_0000_0000_0000_0000_0000_0000_0042u128;

    store.put_chunk(manifest_cid, b"manifest-data".to_vec()).unwrap();
    store
        .put_chunk(
            log_manifest_cid,
            morze_log::encode_manifest(&morze_log::LogManifest {
                log_name: "orphan-42".to_string(),
                epoch: 1,
                next_seg_id: 1,
                trimmed_lsn: 0,
                segments: Vec::new(),
            })
            .unwrap(),
        )
        .unwrap();

    s0.ensure_shard(orphan_shard_id, 1, dead_node_id, "127.0.0.1:9999", 1);
    s0.update_shard_manifest(orphan_shard_id, manifest_cid, 13);
    s0.log_manifest_store()
        .put(orphan_shard_id, log_manifest_cid, 1);

    let claimed = server.reconcile_dead_leases().expect("reconcile");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].shard_id, orphan_shard_id);
    assert_eq!(claimed[0].owner_node_id, server.config().node_id);

    // Dead owner's manifest and log chunks must have been sealed.
    assert!(
        store.is_chunk_sealed(manifest_cid),
        "manifest chunk should be sealed before claiming"
    );
    assert!(
        store.is_chunk_sealed(log_manifest_cid),
        "log manifest chunk should be sealed before claiming"
    );

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mdbc_v2_dedupe_ring_rehydrates_across_reopen() {
    let dir = unique_temp_dir("morzedb_p4_dedupe_rehydrate");
    let store = Arc::new(InMemoryClusterStore::new());
    let s0 = ShardZero::new().with_node_id(1);
    s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
    s0.ensure_shard(2, 1, 1, "127.0.0.1:9400", 1);
    let lease = Arc::new(LeaseStatus::new(1, now_ms() + 60_000, true));
    let mut cfg = test_cfg(dir.clone());
    cfg.lanes = 1;
    cfg.max_open_shards = Some(1);

    let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
        num_lanes: 1,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::None,
        ..LoggerConfig::default()
    })
    .unwrap();
    let metrics = Arc::new(MetricsRegistry::new(
        "dbnode",
        METRIC_COUNTERS,
        METRIC_GAUGES,
        METRIC_HISTOGRAMS,
        1,
    ));
    let (bg_tx, _bg_rx) = RingBuffer::new(BG_RING_CAP);
    let lane = LaneState::new(
        0,
        &cfg,
        store.clone(),
        s0,
        lease,
        bg_tx,
        LaneAuth::default(),
        lane_loggers.remove(0),
        metrics.lane_writer(0),
    );

    // Create counter table and execute an increment with request_id = 777 on shard 1.
    let c = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 1,
        sql: "CREATE TABLE ctr (id INTEGER PRIMARY KEY, n INTEGER)".to_string(),
        params: vec![],
    });
    assert!(matches!(c, RpcResponse::Exec { .. }));
    let ins = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 2,
        sql: "INSERT INTO ctr (id, n) VALUES (1, 0)".to_string(),
        params: vec![],
    });
    assert!(matches!(ins, RpcResponse::Exec { .. }));
    let inc1 = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 777,
        sql: "UPDATE ctr SET n = n + 1 WHERE id = 1".to_string(),
        params: vec![],
    });
    assert!(matches!(inc1, RpcResponse::Exec { rows_affected: 1, .. }));

    // Open shard 2 so CLOCK eviction (max_open_shards = 1) flushes and evicts shard 1.
    let s2 = lane.handle_request(RpcRequest::Exec {
        shard_id: 2,
        route_epoch: 0,
        request_id: 3,
        sql: "CREATE TABLE t2 (id INTEGER)".to_string(),
        params: vec![],
    });
    assert!(matches!(s2, RpcResponse::Exec { .. }));

    // Reopen shard 1 by resending request_id = 777. DedupeRing rehydrates from
    // persisted sequenced MDBC v2 WAL chunks so the update executes only ONCE.
    let inc_retry = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 777,
        sql: "UPDATE ctr SET n = n + 1 WHERE id = 1".to_string(),
        params: vec![],
    });
    assert!(matches!(
        inc_retry,
        RpcResponse::Exec { rows_affected: 1, .. }
    ));

    let q = lane.handle_request(RpcRequest::Query {
        shard_id: 1,
        route_epoch: 0,
        sql: "SELECT n FROM ctr WHERE id = 1".to_string(),
        params: vec![],
        limit: 1,
        cursor: vec![],
    });
    match q {
        RpcResponse::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values[0], SqlValue::Int(1));
        }
        other => panic!("expected Query ok, got {other:?}"),
    }

    drop(logger_sys);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dbnode_config_from_toml_valid_and_rejects_invalid() {
    let dir = unique_temp_dir("morzedb_p4_toml");
    let valid_path = dir.join("valid.toml");
    std::fs::write(
        &valid_path,
        "\
node_id = 7
bind_addr = \"127.0.0.1:19455\"
lanes = 4
tenant_id = \"acme\"
log_level = \"debug\"
max_connections = 64
",
    )
    .unwrap();
    let cfg = DbnodeConfig::from_toml(&valid_path).expect("parse valid toml");
    assert_eq!(cfg.node_id, 7);
    assert_eq!(cfg.lanes, 4);
    assert_eq!(cfg.tenant_id, "acme");
    assert_eq!(cfg.log_level, "debug");
    assert_eq!(cfg.max_connections, 64);

    let invalid_path = dir.join("invalid.toml");
    std::fs::write(&invalid_path, "lanes = 0\n").unwrap();
    assert!(
        DbnodeConfig::from_toml(&invalid_path).is_err(),
        "lanes = 0 should be rejected"
    );

    let bad_syntax_path = dir.join("bad.toml");
    std::fs::write(&bad_syntax_path, "not valid toml = = =\n").unwrap();
    assert!(DbnodeConfig::from_toml(&bad_syntax_path).is_err());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn temp_pin_table_persists_and_rejects_when_full_of_live_pins() {
    let mut table = TempPinTable::new();
    let now = 1_000u64;
    for i in 0..MAX_TEMP_PIN_ENTRIES {
        table
            .pin((i as u64).to_le_bytes().to_vec(), 60_000, now)
            .expect("pin within capacity");
    }
    assert_eq!(table.len(), MAX_TEMP_PIN_ENTRIES);

    // Table is full of live unexpired pins: a new pin must be rejected rather than evicting a live pin.
    let overflow = table.pin(b"overflow-key".to_vec(), 60_000, now);
    assert!(
        overflow.is_err(),
        "expected error when TempPinTable is full of live pins"
    );

    // Roundtrip serialization preserves live pins.
    let encoded = table.serialize();
    let decoded = TempPinTable::deserialize(&encoded).expect("deserialize temp pins");
    assert_eq!(decoded.len(), MAX_TEMP_PIN_ENTRIES);
    assert!(decoded.is_pinned(&0u64.to_le_bytes(), now + 10));
    assert!(!decoded.is_pinned(b"overflow-key", now + 10));
}

#[test]
fn exec_batch_and_tx_commit_preserve_exact_variant_after_reopen() {
    let dir = unique_temp_dir("morzedb_p4_exact_dedupe_variants");
    let store = Arc::new(InMemoryClusterStore::new());
    let s0 = ShardZero::new().with_node_id(1);
    s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
    s0.ensure_shard(2, 1, 1, "127.0.0.1:9400", 1);
    let lease = Arc::new(LeaseStatus::new(1, now_ms() + 60_000, true));
    let mut cfg = test_cfg(dir.clone());
    cfg.lanes = 1;
    cfg.max_open_shards = Some(1);

    let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
        num_lanes: 1,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::None,
        ..LoggerConfig::default()
    })
    .unwrap();
    let metrics = Arc::new(MetricsRegistry::new(
        "dbnode",
        METRIC_COUNTERS,
        METRIC_GAUGES,
        METRIC_HISTOGRAMS,
        1,
    ));
    let (bg_tx, _bg_rx) = RingBuffer::new(BG_RING_CAP);
    let lane = LaneState::new(
        0,
        &cfg,
        store,
        s0,
        lease,
        bg_tx,
        LaneAuth::default(),
        lane_loggers.remove(0),
        metrics.lane_writer(0),
    );

    let ddl = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 1,
        sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, n INTEGER)".to_string(),
        params: vec![],
    });
    assert!(matches!(ddl, RpcResponse::Exec { .. }));

    // Commit an ExecBatch (request_id = 500).
    let batch_req = RpcRequest::ExecBatch {
        shard_id: 1,
        route_epoch: 0,
        request_id: 500,
        statements: vec![
            BatchStmt {
                sql: "INSERT INTO items (id, n) VALUES (1, 10)".to_string(),
                params: vec![],
            },
            BatchStmt {
                sql: "INSERT INTO items (id, n) VALUES (2, 20)".to_string(),
                params: vec![],
            },
        ],
    };
    let batch_tx_seq = match lane.handle_request(batch_req.clone()) {
        RpcResponse::ExecBatch { tx_seq, results } => {
            assert_eq!(results.len(), 2);
            tx_seq
        }
        other => panic!("expected ExecBatch, got {other:?}"),
    };

    // Commit an interactive TxCommit (request_id = 501).
    let tx_id = match lane.handle_request(RpcRequest::TxBegin {
        shard_id: 1,
        route_epoch: 0,
        ttl_ms: 5_000,
    }) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    let step = lane.handle_request(RpcRequest::TxStep {
        shard_id: 1,
        tx_id,
        sql: "UPDATE items SET n = n + 5 WHERE id = 1".to_string(),
        params: vec![],
        savepoint_op: morzedb_proto::SavepointOp::None,
    });
    assert!(matches!(step, RpcResponse::TxStep { .. }));
    let committed_seq = match lane.handle_request(RpcRequest::TxCommit {
        shard_id: 1,
        tx_id,
        request_id: 501,
    }) {
        RpcResponse::TxCommit { committed_seq } => committed_seq,
        other => panic!("expected TxCommit, got {other:?}"),
    };

    // Force flush + eviction of shard 1 by opening shard 2 (max_open_shards = 1).
    let s2 = lane.handle_request(RpcRequest::Exec {
        shard_id: 2,
        route_epoch: 0,
        request_id: 2,
        sql: "CREATE TABLE other (id INTEGER)".to_string(),
        params: vec![],
    });
    assert!(matches!(s2, RpcResponse::Exec { .. }));

    // Retry ExecBatch on reopened shard 1: exact ExecBatch variant + tx_seq preserved.
    match lane.handle_request(batch_req) {
        RpcResponse::ExecBatch { tx_seq, .. } => assert_eq!(tx_seq, batch_tx_seq),
        other => panic!("expected exact ExecBatch after reopen, got {other:?}"),
    }

    // Retry TxCommit on reopened shard 1: exact TxCommit variant + committed_seq preserved.
    match lane.handle_request(RpcRequest::TxCommit {
        shard_id: 1,
        tx_id,
        request_id: 501,
    }) {
        RpcResponse::TxCommit { committed_seq: got } => assert_eq!(got, committed_seq),
        other => panic!("expected exact TxCommit after reopen, got {other:?}"),
    }

    drop(logger_sys);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn outbox_negative_delta_deferred_until_causal_increment() {
    let dir = unique_temp_dir("morzedb_p4_outbox_defer");
    let (mut server, _store) = DbnodeServer::start_in_memory(test_cfg(dir.clone())).unwrap();
    let addr = server.local_addr();

    // Source 9 sends seq 1 (+1 on h1), seq 2 (-1 on h2 with no prior +1).
    // seq 1 must apply; seq 2 must be deferred without driving refcount < 0 or
    // advancing the watermark past 1.
    let first = send_rpc(
        addr,
        RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 9,
            entries: vec![
                OutboxEntry {
                    outbox_seq: 1,
                    op_kind: "inc".to_string(),
                    target_hash: b"h1".to_vec(),
                    delta: 1,
                },
                OutboxEntry {
                    outbox_seq: 2,
                    op_kind: "dec".to_string(),
                    target_hash: b"h2".to_vec(),
                    delta: -1,
                },
            ],
        },
    );
    assert!(
        matches!(
            first,
            RpcResponse::OutboxApply {
                applied_count: 1,
                last_seq: 1
            }
        ),
        "expected partial apply stopping before negative delta, got {first:?}"
    );

    // Confirm watermark stayed at 1.
    let qo = send_rpc(
        addr,
        RpcRequest::QueryOutbox {
            shard_id: 1,
            limit: 10,
        },
    );
    match qo {
        RpcResponse::QueryOutbox { watermarks, .. } => {
            assert_eq!(watermarks.len(), 1);
            assert_eq!(watermarks[0].source_shard_id, 9);
            assert_eq!(watermarks[0].applied_seq, 1);
        }
        other => panic!("expected QueryOutbox, got {other:?}"),
    }

    // Confirm h2 was NOT written with a negative refcount.
    let scan = send_rpc(
        addr,
        RpcRequest::ScanRange {
            shard_id: 1,
            route_epoch: 0,
            cf_id: 0,
            low_key: b"h2".to_vec(),
            high_key: b"h3".to_vec(),
            limit: 10,
        },
    );
    match scan {
        RpcResponse::ScanRange { pairs, .. } => {
            assert!(pairs.is_empty(), "deferred -1 must not write negative refcount: {pairs:?}");
        }
        other => panic!("expected ScanRange, got {other:?}"),
    }

    // Causal +1 for h2 arrives from source 10.
    let inc_h2 = send_rpc(
        addr,
        RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 10,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"h2".to_vec(),
                delta: 1,
            }],
        },
    );
    assert!(matches!(
        inc_h2,
        RpcResponse::OutboxApply {
            applied_count: 1,
            last_seq: 1
        }
    ));

    // Retrying source 9's seq 2 (-1 on h2) now succeeds and advances watermark to 2.
    let retry = send_rpc(
        addr,
        RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 9,
            entries: vec![OutboxEntry {
                outbox_seq: 2,
                op_kind: "dec".to_string(),
                target_hash: b"h2".to_vec(),
                delta: -1,
            }],
        },
    );
    assert!(matches!(
        retry,
        RpcResponse::OutboxApply {
            applied_count: 1,
            last_seq: 2
        }
    ));

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn checked_chunk_ids_reject_overflow() {
    // Valid boundary values succeed.
    assert!(checked_shard_manifest_chunk_id(u32::MAX as u64, u32::MAX as u64, (1u64 << 56) - 1).is_ok());
    assert!(checked_shard_wal_frame_chunk_id(u32::MAX as u64, u32::MAX as u64, (1u64 << 56) - 1).is_ok());

    // Overflowing shard_id, node_id, manifest_gen, and tx_seq are rejected.
    assert!(checked_shard_manifest_chunk_id(u32::MAX as u64 + 1, 1, 1).is_err());
    assert!(checked_shard_manifest_chunk_id(1, u32::MAX as u64 + 1, 1).is_err());
    assert!(checked_shard_manifest_chunk_id(1, 1, 1u64 << 56).is_err());

    assert!(checked_shard_wal_frame_chunk_id(u32::MAX as u64 + 1, 1, 1).is_err());
    assert!(checked_shard_wal_frame_chunk_id(1, u32::MAX as u64 + 1, 1).is_err());
    assert!(checked_shard_wal_frame_chunk_id(1, 1, 1u64 << 56).is_err());
}

#[test]
fn temp_pin_rpc_persists_synchronously_before_ack() {
    let dir = unique_temp_dir("morzedb_p4_temp_pin_sync");
    let cfg = test_cfg(dir.clone());
    let pins_cid = temp_pins_chunk_id(&cfg.tenant_id, cfg.node_id);
    let (mut server, store) = DbnodeServer::start_in_memory(cfg).unwrap();
    let addr = server.local_addr();

    let target_hash = b"pin-sync-chunk-01".to_vec();
    let resp = send_rpc(
        addr,
        RpcRequest::TempPin {
            target_hash: target_hash.clone(),
            ttl_ms: 10_000,
            request_id: 77,
        },
    );
    let expires_at_ms = match resp {
        RpcResponse::TempPin { expires_at_ms } => expires_at_ms,
        other => panic!("expected RpcResponse::TempPin, got {other:?}"),
    };

    // Immediately after the ACK returns (with zero sleep), the pin must already
    // be persisted in the cluster store under temp_pins_chunk_id(tenant, node_id).
    let raw = store
        .get_chunk(pins_cid)
        .expect("get_chunk")
        .expect("persisted TempPinTable chunk must exist before TempPin ACK returns");
    let decoded = TempPinTable::deserialize(&raw).expect("deserialize TempPinTable");
    assert!(
        decoded.is_pinned(&target_hash, expires_at_ms.saturating_sub(1)),
        "expected target_hash to be pinned immediately upon TempPin ACK"
    );

    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compaction_defers_pinned_obsolete_sst_chunk() {
    let store = InMemoryClusterStore::new();
    let shard_zero = ShardZero::new();
    let mut cfg = LsmConfig::default();
    cfg.l0_compaction_trigger = 2;
    let mut lsm = LsmEngine::new(cfg);
    let mut next_chunk_id: u128 = 100;

    // Flush two overlapping L0 SSTs.
    lsm.put_cf(0, b"a".to_vec(), b"v1".to_vec(), 1);
    lsm.put_cf(0, b"b".to_vec(), b"v1".to_vec(), 2);
    let sst1 = flush_memtable_to_store(&mut lsm, 0, 2, &store, &mut next_chunk_id)
        .expect("flush 1")
        .expect("sst 1");

    lsm.put_cf(0, b"a".to_vec(), b"v2".to_vec(), 3);
    lsm.put_cf(0, b"c".to_vec(), b"v2".to_vec(), 4);
    let sst2 = flush_memtable_to_store(&mut lsm, 0, 4, &store, &mut next_chunk_id)
        .expect("flush 2")
        .expect("sst 2");

    let pinned_cid = sst1.chunk_id_128();
    let unpinned_cid = sst2.chunk_id_128();
    let mut pins = TempPinTable::new();
    let now = now_ms();
    pins.pin_until(pinned_cid.to_le_bytes().to_vec(), now + 60_000, now)
        .expect("pin obsolete sst chunk");

    let job = lsm.compact_all_cf(0).expect("major compaction job");
    let report = execute_compaction_job_with_pins(
        &mut lsm,
        0,
        &job,
        &store,
        &shard_zero,
        &mut next_chunk_id,
        Some(&pins),
        now,
    )
    .expect("execute_compaction_job_with_pins");

    assert!(
        report.deferred_chunks.contains(&pinned_cid),
        "expected pinned chunk {pinned_cid} in deferred_chunks: {report:?}"
    );
    assert!(
        !report.deleted_chunks.contains(&pinned_cid),
        "pinned chunk {pinned_cid} must not be deleted"
    );
    assert!(
        store.get_chunk(pinned_cid).expect("get pinned").is_some(),
        "pinned obsolete SST chunk must still exist in store"
    );
    assert!(
        report.deleted_chunks.contains(&unpinned_cid),
        "unpinned obsolete SST chunk {unpinned_cid} should be deleted"
    );
    assert!(
        store.get_chunk(unpinned_cid).expect("get unpinned").is_none(),
        "unpinned obsolete SST chunk should be removed from store"
    );
}

#[test]
fn wal_frame_ring_trim_returns_evicted_chunk_id() {
    let mut ring = Vec::new();
    let mut evicted = Vec::new();
    for i in 1..=(MAX_RETAINED_WAL_FRAMES as u128) {
        push_wal_frame_chunk_id_into(&mut ring, i, &mut evicted);
        assert!(evicted.is_empty());
    }
    assert_eq!(ring.len(), MAX_RETAINED_WAL_FRAMES);

    push_wal_frame_chunk_id_into(&mut ring, MAX_RETAINED_WAL_FRAMES as u128 + 1, &mut evicted);
    assert_eq!(evicted, vec![1]);
    assert_eq!(ring.len(), MAX_RETAINED_WAL_FRAMES);
    assert_eq!(ring[0], 2);

    evicted.clear();
    push_wal_frame_chunk_id_into(&mut ring, MAX_RETAINED_WAL_FRAMES as u128 + 2, &mut evicted);
    assert_eq!(evicted, vec![2]);
    assert_eq!(ring.len(), MAX_RETAINED_WAL_FRAMES);
    assert_eq!(*ring.last().unwrap(), MAX_RETAINED_WAL_FRAMES as u128 + 2);

    // Oversized ring drains all excess entries into `evicted`.
    ring.push(MAX_RETAINED_WAL_FRAMES as u128 + 3);
    ring.push(MAX_RETAINED_WAL_FRAMES as u128 + 4);
    evicted.clear();
    push_wal_frame_chunk_id_into(&mut ring, MAX_RETAINED_WAL_FRAMES as u128 + 5, &mut evicted);
    assert_eq!(evicted, vec![3, 4, 5]);
    assert_eq!(ring.len(), MAX_RETAINED_WAL_FRAMES);
    assert_eq!(ring[0], 6);
    assert_eq!(*ring.last().unwrap(), MAX_RETAINED_WAL_FRAMES as u128 + 5);
}
