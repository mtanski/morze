use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use morzedb_client::{
    params, ClientConfig, MorzeDb, MorzeDbError, RpcTransport, ShardRouteInfo, TcpTransport,
};
use morzedb_proto::{
    decode_request_envelope, encode_response, BatchStmtResult, ErrorCode, KvPair, OutboxWatermark,
    RpcErrorPayload, RpcRequest, RpcResponse, SavepointOp, TableGroupInfo, MAX_FRAME_BYTES,
};

fn route(
    shard_id: u64,
    group_id: u64,
    low: &[u8],
    high: &[u8],
    node: u64,
    addr: &str,
    epoch: u64,
) -> ShardRouteInfo {
    ShardRouteInfo {
        shard_id,
        group_id,
        low_key: low.to_vec(),
        high_key: high.to_vec(),
        owner_node_id: node,
        owner_addr: addr.to_string(),
        host_lease_epoch: epoch,
        route_epoch: epoch,
        size_bytes: 0,
        state: "ACTIVE".to_string(),
        owner_lane: 0,
    }
}

fn rpc_err(code: ErrorCode, msg: &str, epoch: u64, owner_node: u64, owner_addr: &str) -> RpcResponse {
    RpcResponse::Error(RpcErrorPayload {
        code,
        message: msg.to_string(),
        latest_route_epoch: epoch,
        owner_node_id: owner_node,
        owner_addr: owner_addr.to_string(),
    })
}

fn test_config(anchors: Vec<&str>) -> ClientConfig {
    ClientConfig {
        anchor_addrs: anchors.into_iter().map(String::from).collect(),
        request_timeout: Duration::from_secs(2),
        max_retries: 5,
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
        auth_token: None,
    }
}

#[derive(Clone, Default)]
struct MockCluster {
    routes: Arc<Mutex<Vec<ShardRouteInfo>>>,
    latest_epoch: Arc<Mutex<u64>>,
    calls: Arc<Mutex<Vec<(String, RpcRequest)>>>,
    exec_failures: Arc<Mutex<Vec<RpcResponse>>>,
    tx_commit_failures: Arc<Mutex<Vec<RpcResponse>>>,
    scan_data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
    split_on_scan_after: Arc<Mutex<Option<(usize, Vec<ShardRouteInfo>, u64)>>>,
    scan_count: Arc<Mutex<usize>>,
    next_tx_id: Arc<Mutex<u64>>,
    fail_anchor: Arc<Mutex<Option<String>>>,
}

impl MockCluster {
    fn new(initial: Vec<ShardRouteInfo>, epoch: u64) -> Self {
        Self {
            routes: Arc::new(Mutex::new(initial)),
            latest_epoch: Arc::new(Mutex::new(epoch)),
            next_tx_id: Arc::new(Mutex::new(10)),
            ..Default::default()
        }
    }

    fn set_routes(&self, routes: Vec<ShardRouteInfo>, epoch: u64) {
        *self.routes.lock().unwrap() = routes;
        *self.latest_epoch.lock().unwrap() = epoch;
    }

    fn recorded_calls(&self) -> Vec<(String, RpcRequest)> {
        self.calls.lock().unwrap().clone()
    }
}

impl RpcTransport for MockCluster {
    fn call(
        &self,
        addr: &str,
        req: &RpcRequest,
        _timeout: Duration,
    ) -> Result<RpcResponse, MorzeDbError> {
        self.calls.lock().unwrap().push((addr.to_string(), req.clone()));

        if let Some(ref bad) = *self.fail_anchor.lock().unwrap() {
            if addr == bad {
                return Err(MorzeDbError::Io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "down",
                )));
            }
        }

        match req {
            RpcRequest::SyncRoutes {
                since_route_epoch,
                limit,
            } => {
                let all = self.routes.lock().unwrap().clone();
                let latest = *self.latest_epoch.lock().unwrap();
                let filtered: Vec<_> = all
                    .into_iter()
                    .filter(|r| r.route_epoch > *since_route_epoch)
                    .collect();
                let cap = (*limit as usize).max(1);
                let has_more = filtered.len() > cap;
                let page: Vec<_> = filtered.into_iter().take(cap).collect();
                Ok(RpcResponse::SyncRoutes {
                    routes: page,
                    latest_route_epoch: latest,
                    has_more,
                    table_groups: Vec::new(),
                })
            }
            RpcRequest::Exec { .. } => {
                if let Some(err_resp) = {
                    let mut q = self.exec_failures.lock().unwrap();
                    if q.is_empty() {
                        None
                    } else {
                        Some(q.remove(0))
                    }
                } {
                    return Ok(err_resp);
                }
                Ok(RpcResponse::Exec {
                    rows_affected: 1,
                    last_insert_rowid: 7,
                })
            }
            RpcRequest::ExecBatch { statements, .. } => {
                if let Some(err_resp) = {
                    let mut q = self.tx_commit_failures.lock().unwrap();
                    if q.is_empty() {
                        None
                    } else {
                        Some(q.remove(0))
                    }
                } {
                    return Ok(err_resp);
                }
                Ok(RpcResponse::ExecBatch {
                    results: statements
                        .iter()
                        .map(|_| BatchStmtResult {
                            rows_affected: 1,
                            last_insert_rowid: 0,
                        })
                        .collect(),
                    tx_seq: 55,
                })
            }
            RpcRequest::TxBegin { .. } => {
                let mut id = self.next_tx_id.lock().unwrap();
                let tx_id = *id;
                *id += 1;
                Ok(RpcResponse::TxBegin {
                    tx_id,
                    expires_at_ms: 99999,
                })
            }
            RpcRequest::TxStep { savepoint_op, .. } => match savepoint_op {
                SavepointOp::None
                | SavepointOp::Begin(_)
                | SavepointOp::Release(_)
                | SavepointOp::RollbackTo(_) => Ok(RpcResponse::TxStep {
                    rows_affected: 1,
                    columns: Vec::new(),
                    rows: Vec::new(),
                }),
            },
            RpcRequest::TxCommit { .. } => {
                if let Some(err_resp) = {
                    let mut q = self.tx_commit_failures.lock().unwrap();
                    if q.is_empty() {
                        None
                    } else {
                        Some(q.remove(0))
                    }
                } {
                    return Ok(err_resp);
                }
                Ok(RpcResponse::TxCommit { committed_seq: 55 })
            }
            RpcRequest::TxRollback { .. } => Ok(RpcResponse::TxRollback),
            RpcRequest::ScanRange {
                shard_id,
                route_epoch,
                low_key,
                high_key,
                limit,
                ..
            } => {
                let current_routes = self.routes.lock().unwrap().clone();
                let Some(active) = current_routes.iter().find(|r| r.shard_id == *shard_id) else {
                    let latest = *self.latest_epoch.lock().unwrap();
                    return Ok(rpc_err(ErrorCode::StaleEpoch, "shard replaced", latest, 0, ""));
                };
                if active.route_epoch != *route_epoch || active.owner_addr != addr {
                    let latest = *self.latest_epoch.lock().unwrap();
                    return Ok(rpc_err(
                        ErrorCode::StaleEpoch,
                        "epoch mismatch",
                        latest,
                        active.owner_node_id,
                        &active.owner_addr,
                    ));
                }

                let mut count = self.scan_count.lock().unwrap();
                *count += 1;
                let trigger = {
                    let mut s = self.split_on_scan_after.lock().unwrap();
                    if s.as_ref().is_some_and(|(at, _, _)| *count == *at) {
                        s.take()
                    } else {
                        None
                    }
                };
                if let Some((_, new_routes, new_epoch)) = trigger {
                    self.set_routes(new_routes, new_epoch);
                    return Ok(rpc_err(
                        ErrorCode::ShardSplitting,
                        "splitting mid-scan",
                        new_epoch,
                        0,
                        "",
                    ));
                }

                let data = self.scan_data.lock().unwrap();
                let effective_high = match (high_key.is_empty(), active.high_key.is_empty()) {
                    (true, true) => Vec::new(),
                    (true, false) => active.high_key.clone(),
                    (false, true) => high_key.clone(),
                    (false, false) => high_key.min(&active.high_key).to_vec(),
                };
                let matches: Vec<KvPair> = data
                    .range(low_key.clone()..)
                    .take_while(|(k, _)| effective_high.is_empty() || **k < effective_high)
                    .map(|(k, v)| KvPair {
                        key: k.clone(),
                        val: v.clone(),
                    })
                    .collect();
                let lim = (*limit as usize).max(1);
                let has_more = matches.len() > lim;
                let pairs: Vec<KvPair> = matches.into_iter().take(lim).collect();
                Ok(RpcResponse::ScanRange { pairs, has_more })
            }
            RpcRequest::SkipScanPrefixes {
                shard_id,
                prefix_len,
                start_key,
                limit,
                ..
            } => {
                let current_routes = self.routes.lock().unwrap().clone();
                let Some(active) = current_routes.iter().find(|r| r.shard_id == *shard_id) else {
                    let latest = *self.latest_epoch.lock().unwrap();
                    return Ok(rpc_err(ErrorCode::StaleEpoch, "shard replaced", latest, 0, ""));
                };
                let data = self.scan_data.lock().unwrap();
                let plen = *prefix_len as usize;
                let mut seen = Vec::new();
                for (k, _) in data.range(start_key.clone()..) {
                    if !active.high_key.is_empty() && *k >= active.high_key {
                        break;
                    }
                    if k.len() >= plen {
                        let p = k[..plen].to_vec();
                        if seen.last() != Some(&p) {
                            seen.push(p);
                        }
                    }
                }
                let lim = (*limit as usize).max(1);
                let has_more = seen.len() > lim;
                let prefixes: Vec<_> = seen.into_iter().take(lim).collect();
                Ok(RpcResponse::SkipScanPrefixes { prefixes, has_more })
            }
            RpcRequest::Health => Ok(RpcResponse::Health {
                node_id: 1,
                shard_count: self.routes.lock().unwrap().len() as u32,
                uptime_ms: 1234,
                status: "OK".to_string(),
            }),
            other => Err(MorzeDbError::Cluster(format!(
                "unhandled mock request: {other:?}"
            ))),
        }
    }
}

#[test]
fn router_delta_sync_failover_and_range_lookup() {
    let cluster = MockCluster::new(
        vec![
            route(1, 7, b"", b"m", 1, "n1:9000", 1),
            route(2, 7, b"m", b"", 2, "n2:9000", 2),
        ],
        2,
    );
    *cluster.fail_anchor.lock().unwrap() = Some("bad:9000".to_string());

    let db = MorzeDb::with_transport(
        test_config(vec!["bad:9000", "n1:9000"]),
        Arc::new(cluster.clone()),
    )
    .unwrap();
    db.register_group("orders", 7);

    assert_eq!(db.router().latest_route_epoch(), 2);
    assert_eq!(db.router().resolve_key("orders", b"alpha").unwrap().shard_id, 1);
    assert_eq!(db.router().resolve_key("orders", b"zebra").unwrap().shard_id, 2);
    assert_eq!(db.router().resolve_shard(2).unwrap().owner_addr, "n2:9000");

    let range = db.router().shards_for_range("orders", b"b", b"t");
    assert_eq!(range.iter().map(|r| r.shard_id).collect::<Vec<_>>(), vec![1, 2]);

    // Delta sync picks up only newer routes (epoch > 2).
    cluster.set_routes(
        vec![
            route(1, 7, b"", b"g", 1, "n1:9000", 3),
            route(3, 7, b"g", b"m", 3, "n3:9000", 3),
            route(2, 7, b"m", b"", 2, "n2:9000", 2),
        ],
        3,
    );
    let epoch = db.router().refresh().unwrap();
    assert_eq!(epoch, 3);
    assert_eq!(db.router().resolve_key("orders", b"apple").unwrap().shard_id, 1);
    assert_eq!(db.router().resolve_key("orders", b"hello").unwrap().shard_id, 3);
    assert_eq!(db.router().resolve_key("orders", b"zebra").unwrap().shard_id, 2);
}

#[test]
fn retry_refreshes_route_and_preserves_request_id() {
    let cluster = MockCluster::new(vec![route(1, 1, b"", b"", 1, "n1:9000", 1)], 1);
    *cluster.exec_failures.lock().unwrap() = vec![
        rpc_err(ErrorCode::StaleEpoch, "stale", 2, 2, "n2:9000"),
        rpc_err(ErrorCode::NotOwner, "moved", 2, 2, "n2:9000"),
        rpc_err(ErrorCode::ShardSplitting, "split", 2, 2, "n2:9000"),
    ];

    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(cluster.clone()))
        .unwrap();
    db.register_group("users", 1);

    let affected = db
        .partition("users", b"k1")
        .exec("INSERT INTO users VALUES (?1)", params![1_i64])
        .unwrap();
    assert_eq!(affected, 1);

    let exec_calls: Vec<(u64, u64)> = cluster
        .recorded_calls()
        .into_iter()
        .filter_map(|(_, req)| match req {
            RpcRequest::Exec {
                request_id,
                route_epoch,
                ..
            } => Some((request_id, route_epoch)),
            _ => None,
        })
        .collect();
    assert_eq!(exec_calls.len(), 4);
    let first_id = exec_calls[0].0;
    assert_ne!(first_id, 0);
    assert!(exec_calls.iter().all(|(id, _)| *id == first_id));
}

#[test]
fn overloaded_surfaces_without_retry() {
    let cluster = MockCluster::new(vec![route(1, 1, b"", b"", 1, "n1:9000", 1)], 1);
    *cluster.exec_failures.lock().unwrap() =
        vec![rpc_err(ErrorCode::Overloaded, "busy", 0, 0, "")];

    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(cluster.clone()))
        .unwrap();
    db.register_group("users", 1);

    let err = db
        .partition("users", b"k1")
        .exec("INSERT INTO users VALUES (1)", params![])
        .unwrap_err();
    assert!(matches!(err, MorzeDbError::Overloaded(_)));

    let exec_count = cluster
        .recorded_calls()
        .iter()
        .filter(|(_, r)| matches!(r, RpcRequest::Exec { .. }))
        .count();
    assert_eq!(exec_count, 1);
}

#[test]
fn tx_batch_retries_with_stable_commit_request_id() {
    let cluster = MockCluster::new(vec![route(1, 1, b"", b"", 1, "n1:9000", 1)], 1);
    *cluster.tx_commit_failures.lock().unwrap() =
        vec![rpc_err(ErrorCode::LeaseLost, "lease lost", 2, 1, "n1:9000")];

    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(cluster.clone()))
        .unwrap();
    db.register_group("acct", 1);

    let out = db
        .partition("acct", b"a1")
        .tx(|batch| {
            batch.exec("UPDATE acct SET bal = bal - 10 WHERE id = ?1", params![1_i64]);
            batch.exec("UPDATE acct SET bal = bal + 10 WHERE id = ?1", params![2_i64]);
            Ok("ok")
        })
        .unwrap();
    assert_eq!(out, "ok");

    let commit_ids: Vec<u64> = cluster
        .recorded_calls()
        .into_iter()
        .filter_map(|(_, req)| match req {
            RpcRequest::ExecBatch { request_id, .. }
            | RpcRequest::TxCommit { request_id, .. } => Some(request_id),
            _ => None,
        })
        .collect();
    assert_eq!(commit_ids.len(), 2);
    assert_eq!(commit_ids[0], commit_ids[1]);
}

#[test]
fn interactive_tx_rollback_on_drop_and_savepoint_drop() {
    let cluster = MockCluster::new(vec![route(1, 1, b"", b"", 1, "n1:9000", 1)], 1);
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(cluster.clone()))
        .unwrap();
    db.register_group("items", 1);

    // Scope 1: drop without commit/rollback -> must emit TxRollback.
    {
        let mut tx = db
            .partition("items", b"k1")
            .begin_tx(Duration::from_secs(5))
            .unwrap();
        tx.exec("INSERT INTO items VALUES (1)", params![]).unwrap();
        let sp = tx.savepoint("s1").unwrap();
        drop(sp); // should emit RollbackTo("s1")
        // drop tx without commit
    }

    let calls = cluster.recorded_calls();
    let has_sp_rollback = calls.iter().any(|(_, r)| {
        matches!(
            r,
            RpcRequest::TxStep {
                savepoint_op: SavepointOp::RollbackTo(name),
                ..
            } if name == "s1"
        )
    });
    assert!(has_sp_rollback, "expected savepoint rollback on drop");

    let rollbacks = calls
        .iter()
        .filter(|(_, r)| matches!(r, RpcRequest::TxRollback { .. }))
        .count();
    assert_eq!(rollbacks, 1, "expected automatic TxRollback on drop");

    // Scope 2: explicit commit -> must NOT emit extra TxRollback on drop.
    {
        let mut tx = db
            .partition("items", b"k1")
            .begin_tx(Duration::from_secs(5))
            .unwrap();
        let sp = tx.savepoint("s2").unwrap();
        sp.release().unwrap();
        let seq = tx.commit().unwrap();
        assert_eq!(seq, 55);
    }

    let rollbacks_after = cluster
        .recorded_calls()
        .iter()
        .filter(|(_, r)| matches!(r, RpcRequest::TxRollback { .. }))
        .count();
    assert_eq!(rollbacks_after, 1);
}

#[test]
fn mid_scan_shard_split_stitches_with_zero_dups_or_gaps() {
    let cluster = MockCluster::new(vec![route(1, 5, b"", b"", 1, "n1:9000", 1)], 1);
    {
        let mut data = cluster.scan_data.lock().unwrap();
        for i in 0..10u8 {
            let k = format!("k{i:02}").into_bytes();
            let v = format!("v{i:02}").into_bytes();
            data.insert(k, v);
        }
    }
    // Split shard 1 at "k05" during the 2nd ScanRange RPC.
    *cluster.split_on_scan_after.lock().unwrap() = Some((
        2,
        vec![
            route(1, 5, b"", b"k05", 1, "n1:9000", 2),
            route(2, 5, b"k05", b"", 2, "n2:9000", 2),
        ],
        2,
    ));

    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(cluster.clone()))
        .unwrap();
    db.register_group("kv", 5);

    let pairs: Vec<KvPair> = db
        .scan_range("kv", 0, b"k00", b"", 3)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    let keys: Vec<String> = pairs
        .into_iter()
        .map(|p| String::from_utf8(p.key).unwrap())
        .collect();
    let expected: Vec<String> = (0..10).map(|i| format!("k{i:02}")).collect();
    assert_eq!(keys, expected);
}

#[test]
fn skip_scan_iter_stitches_across_shards() {
    let cluster = MockCluster::new(
        vec![
            route(1, 9, b"", b"b:", 1, "n1:9000", 1),
            route(2, 9, b"b:", b"", 2, "n2:9000", 1),
        ],
        1,
    );
    {
        let mut data = cluster.scan_data.lock().unwrap();
        for k in ["a:1", "a:2", "b:1", "b:2", "c:1"] {
            data.insert(k.as_bytes().to_vec(), b"x".to_vec());
        }
    }

    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(cluster)).unwrap();
    db.register_group("idx", 9);

    let prefixes: Vec<String> = db
        .skip_scan_prefixes("idx", 0, 2, b"", 10)
        .map(|r| String::from_utf8(r.unwrap()).unwrap())
        .collect();
    assert_eq!(prefixes, vec!["a:", "b:", "c:"]);
}

#[test]
fn tcp_transport_roundtrip_and_oversized_frame_rejected() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).unwrap();
        let req_len = u32::from_le_bytes(len_buf) as usize;
        let mut req_buf = vec![0u8; req_len];
        stream.read_exact(&mut req_buf).unwrap();
        let env = decode_request_envelope(&req_buf).unwrap();
        assert_eq!(env.protocol_version, morzedb_proto::PROTOCOL_VERSION);
        assert!(matches!(env.request, RpcRequest::Health));

        let resp_bytes = encode_response(&RpcResponse::Health {
            node_id: 42,
            shard_count: 3,
            uptime_ms: 99,
            status: "OK".to_string(),
        })
        .unwrap();
        stream
            .write_all(&(resp_bytes.len() as u32).to_le_bytes())
            .unwrap();
        stream.write_all(&resp_bytes).unwrap();
        stream.flush().unwrap();

        // Second request on same pooled connection: send oversized frame length header.
        stream.read_exact(&mut len_buf).unwrap();
        let req_len2 = u32::from_le_bytes(len_buf) as usize;
        let mut req_buf2 = vec![0u8; req_len2];
        stream.read_exact(&mut req_buf2).unwrap();
        let bogus_len = (MAX_FRAME_BYTES as u32).saturating_add(1);
        stream.write_all(&bogus_len.to_le_bytes()).unwrap();
        stream.flush().unwrap();
    });

    let transport = TcpTransport::new();
    let resp = transport
        .call(&addr, &RpcRequest::Health, Duration::from_secs(2))
        .unwrap();
    assert!(matches!(
        resp,
        RpcResponse::Health {
            node_id: 42,
            shard_count: 3,
            ..
        }
    ));

    let err = transport
        .call(&addr, &RpcRequest::Health, Duration::from_secs(2))
        .unwrap_err();
    assert!(matches!(
        err,
        MorzeDbError::Proto(morzedb_proto::ProtoError::FrameTooLarge { .. })
    ));

    server.join().unwrap();
}

#[test]
fn multi_page_sync_routes_fetches_all_pages_and_evicts_overlapping() {
    struct PagedRouterTransport {
        calls: Mutex<Vec<u64>>,
    }
    impl RpcTransport for PagedRouterTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes {
                    since_route_epoch, ..
                } => {
                    self.calls.lock().unwrap().push(*since_route_epoch);
                    if *since_route_epoch == 0 {
                        Ok(RpcResponse::SyncRoutes {
                            routes: vec![route(1, 1, b"", b"m", 1, "n1:9000", 2)],
                            latest_route_epoch: 5,
                            has_more: true,
                            table_groups: Vec::new(),
                        })
                    } else if *since_route_epoch == 2 {
                        Ok(RpcResponse::SyncRoutes {
                            routes: vec![route(2, 1, b"m", b"", 2, "n2:9000", 5)],
                            latest_route_epoch: 5,
                            has_more: false,
                            table_groups: Vec::new(),
                        })
                    } else {
                        Ok(RpcResponse::SyncRoutes {
                            routes: Vec::new(),
                            latest_route_epoch: 5,
                            has_more: false,
                            table_groups: Vec::new(),
                        })
                    }
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(PagedRouterTransport {
        calls: Mutex::new(Vec::new()),
    });
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), transport.clone()).unwrap();
    db.register_group("g", 1);

    assert_eq!(*transport.calls.lock().unwrap(), vec![0, 2]);
    assert_eq!(db.router().latest_route_epoch(), 5);
    assert_eq!(db.router().resolve_key("g", b"a").unwrap().shard_id, 1);
    assert_eq!(db.router().resolve_key("g", b"z").unwrap().shard_id, 2);

    // Higher-epoch overlapping route with a different low_key must evict shard 1 and 2.
    db.router()
        .apply_routes(&[route(9, 1, b"f", b"t", 3, "n3:9000", 6)], 6);
    assert!(db.router().resolve_shard(1).is_none());
    assert!(db.router().resolve_shard(2).is_none());
    assert_eq!(db.router().resolve_key("g", b"k").unwrap().shard_id, 9);
}

#[test]
fn skip_scan_multi_page_single_shard_advances_without_skipping() {
    struct PagedSkipScan {
        start_keys: Mutex<Vec<Vec<u8>>>,
    }
    impl RpcTransport for PagedSkipScan {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(1, 9, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: Vec::new(),
                }),
                RpcRequest::SkipScanPrefixes { start_key, .. } => {
                    self.start_keys.lock().unwrap().push(start_key.clone());
                    let all: &[(&[u8], &[u8])] = &[
                        (b"a:1", b"a:"),
                        (b"a:2", b"a:"),
                        (b"b:1", b"b:"),
                        (b"c:1", b"c:"),
                    ];
                    let found = all
                        .iter()
                        .find(|(k, _)| *k >= start_key.as_slice())
                        .map(|(_, p)| p.to_vec());
                    match found {
                        Some(p) => Ok(RpcResponse::SkipScanPrefixes {
                            has_more: p != b"c:",
                            prefixes: vec![p],
                        }),
                        None => Ok(RpcResponse::SkipScanPrefixes {
                            prefixes: Vec::new(),
                            has_more: false,
                        }),
                    }
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(PagedSkipScan {
        start_keys: Mutex::new(Vec::new()),
    });
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), transport.clone()).unwrap();
    db.register_group("idx", 9);

    let prefixes: Vec<String> = db
        .skip_scan_prefixes("idx", 0, 2, b"", 10)
        .map(|r| String::from_utf8(r.unwrap()).unwrap())
        .collect();
    assert_eq!(prefixes, vec!["a:", "b:", "c:"]);
    assert_eq!(
        *transport.start_keys.lock().unwrap(),
        vec![b"".to_vec(), b"a;".to_vec(), b"b;".to_vec()]
    );
}

#[test]
fn range_scan_duplicate_only_page_continues_same_shard() {
    struct DupPageScan {
        step: Mutex<usize>,
    }
    impl RpcTransport for DupPageScan {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(1, 1, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: Vec::new(),
                }),
                RpcRequest::ScanRange { .. } => {
                    let mut step = self.step.lock().unwrap();
                    let cur = *step;
                    *step += 1;
                    match cur {
                        0 => Ok(RpcResponse::ScanRange {
                            pairs: vec![KvPair {
                                key: b"k1".to_vec(),
                                val: b"v1".to_vec(),
                            }],
                            has_more: true,
                        }),
                        1 => Ok(RpcResponse::ScanRange {
                            pairs: vec![KvPair {
                                key: b"k1".to_vec(),
                                val: b"v1".to_vec(),
                            }],
                            has_more: true,
                        }),
                        _ => Ok(RpcResponse::ScanRange {
                            pairs: vec![KvPair {
                                key: b"k2".to_vec(),
                                val: b"v2".to_vec(),
                            }],
                            has_more: false,
                        }),
                    }
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(DupPageScan {
        step: Mutex::new(0),
    });
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), transport).unwrap();
    db.register_group("kv", 1);

    let keys: Vec<Vec<u8>> = db
        .scan_range("kv", 0, b"", b"", 1)
        .map(|r| r.unwrap().key)
        .collect();
    assert_eq!(keys, vec![b"k1".to_vec(), b"k2".to_vec()]);
}

#[test]
fn list_and_describe_table_groups_retry_stale_epoch_and_paginate() {
    use morzedb_proto::{SqlRow, SqlValue};

    struct Shard0AdminTransport {
        epoch: Mutex<u64>,
        list_calls: Mutex<Vec<(u64, Vec<u8>)>>,
        desc_calls: Mutex<Vec<u64>>,
    }
    impl RpcTransport for Shard0AdminTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => {
                    let e = *self.epoch.lock().unwrap();
                    Ok(RpcResponse::SyncRoutes {
                        routes: vec![route(0, 0, b"", b"", 1, "n1:9000", e)],
                        latest_route_epoch: e,
                        has_more: false,
                        table_groups: Vec::new(),
                    })
                }
                RpcRequest::Query {
                    shard_id: 0,
                    route_epoch,
                    sql,
                    cursor,
                    ..
                } => {
                    let mut e = self.epoch.lock().unwrap();
                    if sql.contains("WHERE group_name") {
                        self.desc_calls.lock().unwrap().push(*route_epoch);
                        if *route_epoch < *e {
                            return Ok(rpc_err(ErrorCode::StaleEpoch, "stale", *e, 1, "n1:9000"));
                        }
                        if self.desc_calls.lock().unwrap().len() == 1 {
                            *e = 3;
                            return Ok(rpc_err(ErrorCode::StaleEpoch, "stale", *e, 1, "n1:9000"));
                        }
                        Ok(RpcResponse::Query {
                            columns: vec!["ddl_sql".to_string()],
                            rows: vec![SqlRow {
                                values: vec![SqlValue::Text(
                                    "CREATE TABLE GROUP g1".to_string(),
                                )],
                            }],
                            next_cursor: Vec::new(),
                            has_more: false,
                        })
                    } else {
                        self.list_calls
                            .lock()
                            .unwrap()
                            .push((*route_epoch, cursor.clone()));
                        if cursor.is_empty() {
                            if self.list_calls.lock().unwrap().len() == 1 {
                                *e = 2;
                                return Ok(rpc_err(
                                    ErrorCode::StaleEpoch,
                                    "stale",
                                    *e,
                                    1,
                                    "n1:9000",
                                ));
                            }
                            Ok(RpcResponse::Query {
                                columns: vec!["group_name".to_string()],
                                rows: vec![SqlRow {
                                    values: vec![SqlValue::Text("g1".to_string())],
                                }],
                                next_cursor: b"c1".to_vec(),
                                has_more: true,
                            })
                        } else {
                            Ok(RpcResponse::Query {
                                columns: vec!["group_name".to_string()],
                                rows: vec![SqlRow {
                                    values: vec![SqlValue::Text("g2".to_string())],
                                }],
                                next_cursor: Vec::new(),
                                has_more: false,
                            })
                        }
                    }
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(Shard0AdminTransport {
        epoch: Mutex::new(1),
        list_calls: Mutex::new(Vec::new()),
        desc_calls: Mutex::new(Vec::new()),
    });
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), transport.clone()).unwrap();

    let groups = db.list_table_groups().unwrap();
    let names: Vec<String> = groups
        .iter()
        .map(|r| r.get_by_name::<String>("group_name").unwrap())
        .collect();
    assert_eq!(names, vec!["g1", "g2"]);
    assert_eq!(
        *transport.list_calls.lock().unwrap(),
        vec![(1, vec![]), (2, vec![]), (2, b"c1".to_vec())]
    );

    let ddl = db.describe_table_group("g1").unwrap();
    assert_eq!(ddl.as_deref(), Some("CREATE TABLE GROUP g1"));
    assert_eq!(*transport.desc_calls.lock().unwrap(), vec![2, 3]);
}

#[test]
fn from_sql_u64_and_special_values() {
    use morzedb_client::{FromSql, SqlValue};

    assert_eq!(u64::from_sql("c", &SqlValue::Int(0)).unwrap(), 0);
    assert_eq!(u64::from_sql("c", &SqlValue::Int(42)).unwrap(), 42);
    assert_eq!(
        u64::from_sql("c", &SqlValue::Int(i64::MAX)).unwrap(),
        i64::MAX as u64
    );
    let neg_err = u64::from_sql("c", &SqlValue::Int(-1)).unwrap_err();
    assert!(matches!(neg_err, MorzeDbError::TypeMismatch { .. }));

    let nan_val = f64::from_sql("f", &SqlValue::Real(f64::NAN)).unwrap();
    assert!(nan_val.is_nan());
    let inf_val = f64::from_sql("f", &SqlValue::Real(f64::INFINITY)).unwrap();
    assert!(inf_val.is_infinite() && inf_val.is_sign_positive());
    let empty_blob = Vec::<u8>::from_sql("b", &SqlValue::Blob(Vec::new())).unwrap();
    assert!(empty_blob.is_empty());
}

#[test]
fn tcp_transport_empty_response_frame_returns_clean_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).unwrap();
        let req_len = u32::from_le_bytes(len_buf) as usize;
        let mut req_buf = vec![0u8; req_len];
        stream.read_exact(&mut req_buf).unwrap();
        stream.write_all(&0u32.to_le_bytes()).unwrap();
        stream.flush().unwrap();
    });

    let transport = TcpTransport::new();
    let err = transport
        .call(&addr, &RpcRequest::Health, Duration::from_secs(2))
        .unwrap_err();
    match err {
        MorzeDbError::Cluster(msg) => assert!(msg.contains("empty response frame"), "{msg}"),
        other => panic!("expected Cluster(empty response frame), got {other:?}"),
    }

    server.join().unwrap();
}

#[test]
fn multi_page_sync_does_not_advance_epoch_on_partial_failure() {
    struct PartialFailSync {
        fail_second_page: Mutex<bool>,
        calls: Mutex<Vec<u64>>,
    }

    impl RpcTransport for PartialFailSync {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes {
                    since_route_epoch, ..
                } => {
                    self.calls.lock().unwrap().push(*since_route_epoch);
                    if *since_route_epoch == 0 {
                        Ok(RpcResponse::SyncRoutes {
                            routes: vec![route(1, 1, b"", b"m", 1, "n1:9000", 2)],
                            latest_route_epoch: 5,
                            has_more: true,
                            table_groups: Vec::new(),
                        })
                    } else if *self.fail_second_page.lock().unwrap() {
                        Err(MorzeDbError::Timeout("page 2 timed out".to_string()))
                    } else {
                        Ok(RpcResponse::SyncRoutes {
                            routes: vec![
                                route(2, 1, b"m", b"t", 2, "n2:9000", 2),
                                route(3, 1, b"t", b"", 3, "n3:9000", 5),
                            ],
                            latest_route_epoch: 5,
                            has_more: false,
                            table_groups: Vec::new(),
                        })
                    }
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(PartialFailSync {
        fail_second_page: Mutex::new(true),
        calls: Mutex::new(Vec::new()),
    });
    let router = morzedb_client::ShardRouter::new(
        vec!["n1:9000".to_string()],
        transport.clone(),
        Duration::from_secs(2),
    );
    router.register_group("g", 1);

    // First refresh fails on page 2 -> latest_route_epoch must stay 0!
    assert!(router.refresh().is_err());
    assert_eq!(router.latest_route_epoch(), 0);

    // Second refresh succeeds and completes the full sync -> advances to 5.
    *transport.fail_second_page.lock().unwrap() = false;
    let epoch = router.refresh().unwrap();
    assert_eq!(epoch, 5);
    assert_eq!(router.latest_route_epoch(), 5);
    assert_eq!(router.resolve_key("g", b"a").unwrap().shard_id, 1);
    assert_eq!(router.resolve_key("g", b"p").unwrap().shard_id, 2);
    assert_eq!(router.resolve_key("g", b"z").unwrap().shard_id, 3);
}

#[test]
fn table_groups_auto_discovery_without_register_group() {
    struct AutoGroupTransport;
    impl RpcTransport for AutoGroupTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(10, 42, b"", b"", 1, "n1:9000", 3)],
                    latest_route_epoch: 3,
                    has_more: false,
                    table_groups: vec![TableGroupInfo {
                        group_id: 42,
                        group_name: "Orders".to_string(),
                        shard_strategy: "RANGE".to_string(),
                        schema_version: 7,
                        ddl_sql: "CREATE TABLE GROUP orders SHARD BY RANGE".to_string(),
                    }],
                }),
                RpcRequest::Exec { shard_id, .. } => {
                    assert_eq!(*shard_id, 10);
                    Ok(RpcResponse::Exec {
                        rows_affected: 1,
                        last_insert_rowid: 1,
                    })
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let db =
        MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(AutoGroupTransport)).unwrap();
    // No manual register_group call.
    assert_eq!(db.router().resolve_group_id("Orders"), Some(42));
    assert_eq!(db.router().resolve_group_id("orders"), Some(42));
    let info = db.router().table_group_info("orders").unwrap();
    assert_eq!(info.shard_strategy, "RANGE");
    assert_eq!(info.schema_version, 7);
    let affected = db.partition("orders", b"k1").exec("INSERT 1", vec![]).unwrap();
    assert_eq!(affected, 1);
}

#[test]
fn exec_batch_and_pure_write_tx_use_single_rpc_with_dedupe() {
    struct BatchTransport {
        seen_req_ids: Mutex<Vec<u64>>,
        saw_tx_begin: Mutex<bool>,
    }
    impl RpcTransport for BatchTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(1, 1, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: vec![TableGroupInfo {
                        group_id: 1,
                        group_name: "g".to_string(),
                        shard_strategy: "RANGE".to_string(),
                        schema_version: 1,
                        ddl_sql: String::new(),
                    }],
                }),
                RpcRequest::ExecBatch {
                    request_id,
                    statements,
                    ..
                } => {
                    self.seen_req_ids.lock().unwrap().push(*request_id);
                    Ok(RpcResponse::ExecBatch {
                        results: statements
                            .iter()
                            .enumerate()
                            .map(|(i, _)| BatchStmtResult {
                                rows_affected: 1,
                                last_insert_rowid: (i as i64) + 1,
                            })
                            .collect(),
                        tx_seq: 99,
                    })
                }
            RpcRequest::TxBegin { .. } => {
                    *self.saw_tx_begin.lock().unwrap() = true;
                    Err(MorzeDbError::Cluster("unexpected TxBegin".to_string()))
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(BatchTransport {
        seen_req_ids: Mutex::new(Vec::new()),
        saw_tx_begin: Mutex::new(false),
    });
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), transport.clone()).unwrap();

    let res = db
        .partition("g", b"k1")
        .exec_batch(
            vec![
                ("INSERT A".to_string(), vec![]),
                ("INSERT B".to_string(), vec![]),
            ],
            777,
        )
        .unwrap();
    assert_eq!(res.tx_seq, 99);
    assert_eq!(res.results.len(), 2);

    // Pure-write tx must also take the 1-RTT ExecBatch path.
    db.partition("g", b"k1")
        .tx(|b| {
            b.exec("INSERT C", vec![]);
            b.exec("INSERT D", vec![]);
            Ok(())
        })
        .unwrap();
    assert!(!*transport.saw_tx_begin.lock().unwrap());
    let ids = transport.seen_req_ids.lock().unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], 777);
}

#[test]
fn query_outbox_drain_node_and_compact_major() {
    struct AdminTransport {
        saw_major: Mutex<Option<bool>>,
    }
    impl RpcTransport for AdminTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(5, 1, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: Vec::new(),
                }),
                RpcRequest::QueryOutbox { shard_id, limit } => {
                    assert_eq!(*shard_id, 5);
                    assert_eq!(*limit, 16);
                    Ok(RpcResponse::QueryOutbox {
                        pending_count: 3,
                        max_outbox_seq: 42,
                        watermarks: vec![OutboxWatermark {
                            source_shard_id: 2,
                            applied_seq: 40,
                        }],
                    })
                }
                RpcRequest::Drain { timeout_ms } => {
                    assert_eq!(*timeout_ms, 5000);
                    Ok(RpcResponse::Drain {
                        drained_shards: 2,
                        ok: true,
                    })
                }
                RpcRequest::Compact {
                    shard_id,
                    cf_id,
                    force_rewrite_clamped,
                    major,
                } => {
                    assert_eq!(*shard_id, 5);
                    assert_eq!(*cf_id, Some(3));
                    assert!(*force_rewrite_clamped);
                    *self.saw_major.lock().unwrap() = Some(*major);
                    Ok(RpcResponse::Compact {
                        files_compacted: 4,
                        bytes_rewritten: 1024,
                    })
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(AdminTransport {
        saw_major: Mutex::new(None),
    });
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), transport.clone()).unwrap();

    let ob = db.query_outbox(5, 16).unwrap();
    assert_eq!(ob.pending_count, 3);
    assert_eq!(ob.max_outbox_seq, 42);
    assert_eq!(ob.watermarks.len(), 1);

    let dr = db.drain_node("n1:9000", 5000).unwrap();
    assert_eq!(dr.drained_shards, 2);
    assert!(dr.ok);

    let cr = db.compact_shard_with_options(5, Some(3), true, true).unwrap();
    assert_eq!(cr.files_compacted, 4);
    assert_eq!(cr.bytes_rewritten, 1024);
    assert_eq!(*transport.saw_major.lock().unwrap(), Some(true));
}

#[test]
fn fan_out_partitions_runs_concurrently_across_owner_hosts() {
    use morzedb_proto::{SqlRow, SqlValue};
    use std::sync::Barrier;

    struct BarrierTransport {
        barrier: Barrier,
    }
    impl RpcTransport for BarrierTransport {
        fn call(
            &self,
            addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![
                        route(1, 1, b"", b"m", 1, "n1:9000", 1),
                        route(2, 1, b"m", b"", 2, "n2:9000", 1),
                    ],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: vec![TableGroupInfo {
                        group_id: 1,
                        group_name: "g".to_string(),
                        shard_strategy: "RANGE".to_string(),
                        schema_version: 1,
                        ddl_sql: String::new(),
                    }],
                }),
                RpcRequest::Query { .. } => {
                    // Would deadlock if fan_out_partitions were sequential.
                    self.barrier.wait();
                    Ok(RpcResponse::Query {
                        columns: vec!["addr".to_string()],
                        rows: vec![SqlRow {
                            values: vec![SqlValue::Text(addr.to_string())],
                        }],
                        next_cursor: Vec::new(),
                        has_more: false,
                    })
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(BarrierTransport {
        barrier: Barrier::new(2),
    });
    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), transport).unwrap();
    let res = db
        .fan_out_partitions("g", &[b"a", b"z"], "SELECT 1", vec![])
        .unwrap();
    assert_eq!(res.len(), 2);
    assert_eq!(res[0].as_ref().unwrap()[0].get::<String>(0).unwrap(), "n1:9000");
    assert_eq!(res[1].as_ref().unwrap()[0].get::<String>(0).unwrap(), "n2:9000");
}

#[test]
fn router_apply_table_groups_removes_previous_name_on_rename() {
    struct NoopTransport;
    impl RpcTransport for NoopTransport {
        fn call(
            &self,
            _addr: &str,
            _req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            Err(MorzeDbError::Cluster("unused".to_string()))
        }
    }

    let router = morzedb_client::ShardRouter::new(vec![], Arc::new(NoopTransport), Duration::from_secs(1));
    router.apply_table_groups(&[TableGroupInfo {
        group_id: 7,
        group_name: "Users".to_string(),
        shard_strategy: "RANGE".to_string(),
        schema_version: 1,
        ddl_sql: String::new(),
    }]);
    assert_eq!(router.resolve_group_id("Users"), Some(7));
    assert_eq!(router.resolve_group_id("users"), Some(7));

    // Rename with newer schema_version removes old name and lowercased alias.
    router.apply_table_groups(&[TableGroupInfo {
        group_id: 7,
        group_name: "Accounts".to_string(),
        shard_strategy: "RANGE".to_string(),
        schema_version: 2,
        ddl_sql: String::new(),
    }]);
    assert_eq!(router.resolve_group_id("Users"), None);
    assert_eq!(router.resolve_group_id("users"), None);
    assert_eq!(router.resolve_group_id("Accounts"), Some(7));
    assert_eq!(router.resolve_group_id("accounts"), Some(7));

    // Stale schema_version must not restore the old name.
    router.apply_table_groups(&[TableGroupInfo {
        group_id: 7,
        group_name: "Users".to_string(),
        shard_strategy: "RANGE".to_string(),
        schema_version: 1,
        ddl_sql: String::new(),
    }]);
    assert_eq!(router.resolve_group_id("Users"), None);
    assert_eq!(router.resolve_group_id("Accounts"), Some(7));
}

#[test]
fn exec_batch_rejects_zero_request_id() {
    struct NoopTransport;
    impl RpcTransport for NoopTransport {
        fn call(
            &self,
            _addr: &str,
            _req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            Err(MorzeDbError::Cluster("should not be called".to_string()))
        }
    }
    let db = MorzeDb::with_transport(test_config(vec![]), Arc::new(NoopTransport)).unwrap();
    let err = db
        .partition("g", b"k")
        .exec_batch(vec![("INSERT 1".to_string(), vec![])], 0)
        .unwrap_err();
    assert!(matches!(err, MorzeDbError::InvalidArgument(_)));
}

#[test]
fn partition_handle_exposes_cached_owner_lane_and_updates_on_refresh() {
    let mut r1 = route(1, 7, b"", b"", 1, "n1:9000", 1);
    r1.owner_lane = 5;
    let cluster = MockCluster::new(vec![r1], 1);

    let db = MorzeDb::with_transport(test_config(vec!["n1:9000"]), Arc::new(cluster.clone()))
        .unwrap();
    db.register_group("orders", 7);

    assert_eq!(db.partition("orders", b"k1").owner_lane(), Some(5));
    assert_eq!(db.explain_route("orders", b"k1").unwrap().owner_lane, 5);
    assert_eq!(db.partition("missing_group", b"k1").owner_lane(), None);

    let mut r2 = route(1, 7, b"", b"", 2, "n2:9000", 2);
    r2.owner_lane = 11;
    cluster.set_routes(vec![r2], 2);
    db.router().refresh().unwrap();

    assert_eq!(db.partition("orders", b"k1").owner_lane(), Some(11));
    assert_eq!(db.explain_route("orders", b"k1").unwrap().owner_lane, 11);
}

#[test]
fn tx_step_failure_uses_capped_fast_rollback_timeout() {
    struct TimeoutRecordingTransport {
        rollbacks: Mutex<Vec<Duration>>,
    }
    impl RpcTransport for TimeoutRecordingTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(1, 1, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: Vec::new(),
                }),
                RpcRequest::TxBegin { .. } => Ok(RpcResponse::TxBegin {
                    tx_id: 9,
                    expires_at_ms: 99_999,
                }),
                RpcRequest::TxStep { .. } => Ok(rpc_err(
                    ErrorCode::SqlError,
                    "boom",
                    1,
                    1,
                    "n1:9000",
                )),
                RpcRequest::TxRollback { .. } => {
                    self.rollbacks.lock().unwrap().push(timeout);
                    Ok(RpcResponse::TxRollback)
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    // With 30s request_timeout, rollback timeout must be capped at 2s.
    let t_long = Arc::new(TimeoutRecordingTransport {
        rollbacks: Mutex::new(Vec::new()),
    });
    let mut cfg = test_config(vec!["n1:9000"]);
    cfg.request_timeout = Duration::from_secs(30);
    let db = MorzeDb::with_transport(cfg, t_long.clone()).unwrap();
    db.register_group("g", 1);

    let err = db
        .partition("g", b"k")
        .tx(|b| {
            b.query("SELECT 1", vec![]);
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(err, MorzeDbError::SqlError { .. }));
    assert_eq!(*t_long.rollbacks.lock().unwrap(), vec![Duration::from_secs(2)]);

    // With 500ms request_timeout, rollback timeout must not exceed 500ms.
    let t_short = Arc::new(TimeoutRecordingTransport {
        rollbacks: Mutex::new(Vec::new()),
    });
    let mut cfg_short = test_config(vec!["n1:9000"]);
    cfg_short.request_timeout = Duration::from_millis(500);
    let db_short = MorzeDb::with_transport(cfg_short, t_short.clone()).unwrap();
    db_short.register_group("g", 1);

    let _ = db_short.partition("g", b"k").tx(|b| {
        b.query("SELECT 1", vec![]);
        Ok(())
    });
    assert_eq!(
        *t_short.rollbacks.lock().unwrap(),
        vec![Duration::from_millis(500)]
    );
}

#[test]
fn interactive_tx_drop_uses_capped_fast_rollback_timeout() {
    struct DropTimeoutTransport {
        rollbacks: Mutex<Vec<Duration>>,
    }
    impl RpcTransport for DropTimeoutTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(1, 1, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: Vec::new(),
                }),
                RpcRequest::TxBegin { .. } => Ok(RpcResponse::TxBegin {
                    tx_id: 42,
                    expires_at_ms: 99_999,
                }),
                RpcRequest::TxRollback { .. } => {
                    self.rollbacks.lock().unwrap().push(timeout);
                    Ok(RpcResponse::TxRollback)
                }
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(DropTimeoutTransport {
        rollbacks: Mutex::new(Vec::new()),
    });
    let mut cfg = test_config(vec!["n1:9000"]);
    cfg.request_timeout = Duration::from_secs(30);
    let db = MorzeDb::with_transport(cfg, transport.clone()).unwrap();
    db.register_group("g", 1);

    {
        let _tx = db.partition("g", b"k").begin_tx(Duration::from_secs(5)).unwrap();
    }
    assert_eq!(
        *transport.rollbacks.lock().unwrap(),
        vec![Duration::from_secs(2)]
    );
}

#[test]
fn tx_rmw_does_not_retry_ambiguous_commit_errors() {
    struct CommitFailTransport {
        commit_mode: Mutex<u8>,
        commit_calls: AtomicUsize,
    }
    impl RpcTransport for CommitFailTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(1, 1, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: Vec::new(),
                }),
                RpcRequest::TxBegin { .. } => Ok(RpcResponse::TxBegin {
                    tx_id: 1,
                    expires_at_ms: 99_999,
                }),
                RpcRequest::TxCommit { .. } => {
                    self.commit_calls.fetch_add(1, Ordering::Relaxed);
                    match *self.commit_mode.lock().unwrap() {
                        0 => Err(MorzeDbError::Timeout("commit timed out".to_string())),
                        _ => Err(MorzeDbError::Io(std::io::Error::new(
                            std::io::ErrorKind::ConnectionReset,
                            "reset after commit",
                        ))),
                    }
                }
                RpcRequest::TxRollback { .. } => Ok(RpcResponse::TxRollback),
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(CommitFailTransport {
        commit_mode: Mutex::new(0),
        commit_calls: AtomicUsize::new(0),
    });
    let mut cfg = test_config(vec!["n1:9000"]);
    cfg.max_retries = 3;
    let db = MorzeDb::with_transport(cfg, transport.clone()).unwrap();
    db.register_group("g", 1);

    // Timeout on commit must surface immediately without re-running the closure.
    let closure_runs = AtomicUsize::new(0);
    let err = db
        .partition("g", b"k")
        .tx_rmw(|_tx| {
            closure_runs.fetch_add(1, Ordering::Relaxed);
            Ok(7)
        })
        .unwrap_err();
    assert!(matches!(err, MorzeDbError::Timeout(_)));
    assert_eq!(closure_runs.load(Ordering::Relaxed), 1);
    assert_eq!(transport.commit_calls.load(Ordering::Relaxed), 1);

    // Transient I/O error on commit is also ambiguous and must not retry.
    *transport.commit_mode.lock().unwrap() = 1;
    transport.commit_calls.store(0, Ordering::Relaxed);
    let closure_runs_io = AtomicUsize::new(0);
    let err = db
        .partition("g", b"k")
        .tx_rmw(|_tx| {
            closure_runs_io.fetch_add(1, Ordering::Relaxed);
            Ok(7)
        })
        .unwrap_err();
    assert!(matches!(err, MorzeDbError::Io(_)));
    assert_eq!(closure_runs_io.load(Ordering::Relaxed), 1);
    assert_eq!(transport.commit_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn tx_rmw_retries_explicit_pre_commit_rejections() {
    struct RejectThenOkTransport {
        commits: AtomicUsize,
    }
    impl RpcTransport for RejectThenOkTransport {
        fn call(
            &self,
            _addr: &str,
            req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            match req {
                RpcRequest::SyncRoutes { .. } => Ok(RpcResponse::SyncRoutes {
                    routes: vec![route(1, 1, b"", b"", 1, "n1:9000", 1)],
                    latest_route_epoch: 1,
                    has_more: false,
                    table_groups: Vec::new(),
                }),
                RpcRequest::TxBegin { .. } => Ok(RpcResponse::TxBegin {
                    tx_id: 1,
                    expires_at_ms: 99_999,
                }),
                RpcRequest::TxCommit { .. } => match self.commits.fetch_add(1, Ordering::Relaxed) {
                    0 => Ok(rpc_err(ErrorCode::StaleEpoch, "stale", 2, 1, "n1:9000")),
                    1 => Ok(rpc_err(ErrorCode::Overloaded, "busy", 2, 1, "n1:9000")),
                    _ => Ok(RpcResponse::TxCommit { committed_seq: 99 }),
                },
                RpcRequest::TxRollback { .. } => Ok(RpcResponse::TxRollback),
                other => Err(MorzeDbError::Cluster(format!("unexpected: {other:?}"))),
            }
        }
    }

    let transport = Arc::new(RejectThenOkTransport {
        commits: AtomicUsize::new(0),
    });
    let mut cfg = test_config(vec!["n1:9000"]);
    cfg.max_retries = 3;
    let db = MorzeDb::with_transport(cfg, transport.clone()).unwrap();
    db.register_group("g", 1);

    let runs = AtomicUsize::new(0);
    let out = db
        .partition("g", b"k")
        .tx_rmw(|_tx| {
            let n = runs.fetch_add(1, Ordering::Relaxed);
            Ok(n)
        })
        .unwrap();
    assert_eq!(out, 2);
    assert_eq!(runs.load(Ordering::Relaxed), 3);
    assert_eq!(transport.commits.load(Ordering::Relaxed), 3);
}
