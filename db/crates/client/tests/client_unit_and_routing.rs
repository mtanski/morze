//! Unit and routing tests for `morzedb-client`.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cnode::wire::{Anchor, AnchorPeer};
use laneio::Ring;
use morze_client_core::now_ms;
use morzedb_client::{
    collect_query_pages, DbClientConfig, DbClientError, FiberDbReactor, MorzeDbClient,
    QueryResult, RetryAction, RetryPolicy, RouteTable, Row, ShardRouteInfo, SqlValue,
    SyncRoutesPage, TableGroupInfo,
};
use morzedb_dbnode::{DbnodeConfig, DbnodeServer, InMemoryFsBackend};
use morzedb_proto::{
    decode_request_envelope, encode_response, ErrorCode, RpcErrorPayload, RpcRequest, RpcResponse,
    OP_MORZEDB_RPC,
};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;

fn make_route(shard_id: u64, group_id: u64, low: &[u8], high: &[u8], epoch: u64, state: &str) -> ShardRouteInfo {
    ShardRouteInfo {
        shard_id,
        group_id,
        low_key: low.to_vec(),
        high_key: high.to_vec(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9401".to_string(),
        host_lease_epoch: 1,
        route_epoch: epoch,
        size_bytes: 0,
        state: state.to_string(),
        owner_lane: (shard_id % 3) as u16,
    }
}

fn make_group(group_id: u64, name: &str) -> TableGroupInfo {
    TableGroupInfo {
        group_id,
        group_name: name.to_string(),
        shard_strategy: "range".to_string(),
        schema_version: 1,
        ddl_sql: String::new(),
    }
}

#[test]
fn lossless_same_epoch_split_pagination_limit_1_and_2() {
    let all_shards = vec![
        make_route(1, 10, b"", b"d", 7, "active"),
        make_route(2, 10, b"d", b"h", 7, "active"),
        make_route(3, 10, b"h", b"p", 7, "active"),
        make_route(4, 10, b"p", b"", 7, "active"),
    ];

    for limit in [1usize, 2usize] {
        let mut table = RouteTable::new();
        let mut offset = 0usize;
        let mut pages = 0usize;
        loop {
            let end = (offset + limit).min(all_shards.len());
            let slice = all_shards[offset..end].to_vec();
            let last = slice.last().expect("non-empty page");
            let has_more = end < all_shards.len();
            let page = SyncRoutesPage {
                next_route_epoch: last.route_epoch,
                next_after_shard_id: last.shard_id,
                latest_route_epoch: 7,
                has_more,
                table_groups: vec![make_group(10, "Orders")],
                routes: slice,
            };
            let more = table.apply_sync_page(page).expect("apply sync page");
            pages += 1;
            offset = end;
            if !more {
                break;
            }
        }
        assert_eq!(pages, 4 / limit);
        assert_eq!(table.len(), 4);
        assert_eq!(table.cursor(), (7, 4));
        assert_eq!(table.latest_route_epoch(), 7);
        assert_eq!(table.group_by_name("orders").map(|g| g.group_id), Some(10));
        assert_eq!(table.route_for_key(10, b"a").map(|r| r.shard_id), Some(1));
        assert_eq!(table.route_for_key(10, b"e").map(|r| r.shard_id), Some(2));
        assert_eq!(table.route_for_key(10, b"k").map(|r| r.shard_id), Some(3));
        assert_eq!(table.route_for_key(10, b"z").map(|r| r.shard_id), Some(4));
        assert_eq!(table.group_routes(10).len(), 4);
    }
}

#[test]
fn non_monotonic_sync_routes_cursor_is_rejected() {
    let mut table = RouteTable::new();
    let first = SyncRoutesPage {
        routes: vec![make_route(2, 1, b"", b"", 5, "active")],
        latest_route_epoch: 5,
        next_route_epoch: 5,
        next_after_shard_id: 2,
        has_more: true,
        table_groups: Vec::new(),
    };
    assert!(table.apply_sync_page(first).expect("first page"));
    assert_eq!(table.cursor(), (5, 2));

    // Same cursor with has_more=true must fail.
    let stalled = SyncRoutesPage {
        routes: vec![make_route(3, 1, b"", b"", 5, "active")],
        latest_route_epoch: 5,
        next_route_epoch: 5,
        next_after_shard_id: 2,
        has_more: true,
        table_groups: Vec::new(),
    };
    let err = table.apply_sync_page(stalled).expect_err("stalled cursor");
    assert!(matches!(err, DbClientError::RouteSync(_)));
    assert_eq!(table.cursor(), (5, 2));

    // Regressed cursor with has_more=true must fail.
    let regressed = SyncRoutesPage {
        routes: vec![make_route(1, 1, b"", b"", 4, "active")],
        latest_route_epoch: 5,
        next_route_epoch: 4,
        next_after_shard_id: 99,
        has_more: true,
        table_groups: Vec::new(),
    };
    let err2 = table.apply_sync_page(regressed).expect_err("regressed cursor");
    assert!(matches!(err2, DbClientError::RouteSync(_)));
    assert_eq!(table.cursor(), (5, 2));

    // Regressed cursor with routes and has_more=false must also fail.
    let regressed_final = SyncRoutesPage {
        routes: vec![make_route(3, 1, b"", b"", 5, "active")],
        latest_route_epoch: 5,
        next_route_epoch: 5,
        next_after_shard_id: 1,
        has_more: false,
        table_groups: Vec::new(),
    };
    let err3 = table
        .apply_sync_page(regressed_final)
        .expect_err("regressed final cursor");
    assert!(matches!(err3, DbClientError::RouteSync(_)));
    assert_eq!(table.cursor(), (5, 2));
}

#[test]
fn refresh_routes_propagates_unreachable_peer_error() {
    let dead = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .expect("bind dead udp socket");
    let dead_addr = dead.local_addr().expect("dead local addr");

    let cfg = DbClientConfig::new(vec![dead_addr])
        .with_tenant_id("tenant_a")
        .with_request_timeout(Duration::from_millis(120))
        .with_max_retries(1);
    let mut client = MorzeDbClient::connect(cfg).expect("connect config");
    let err = client
        .refresh_routes()
        .expect_err("unreachable peer must fail refresh_routes visibly");
    assert!(
        matches!(err, DbClientError::Timeout(_) | DbClientError::Transport(_)),
        "unexpected error: {err:?}"
    );
}

#[test]
fn rows_share_arc_column_slice_and_typed_getters_work() {
    let cols: Arc<[String]> = Arc::from(vec!["id".to_string(), "score".to_string(), "name".to_string(), "raw".to_string()]);
    let r1 = Row::new(
        Arc::clone(&cols),
        vec![
            SqlValue::Int(1),
            SqlValue::Real(3.5),
            SqlValue::Text("alice".to_string()),
            SqlValue::Blob(vec![0xDE, 0xAD]),
        ],
    );
    let r2 = Row::new(
        Arc::clone(&cols),
        vec![
            SqlValue::Int(2),
            SqlValue::Null,
            SqlValue::Text("bob".to_string()),
            SqlValue::Blob(vec![0xBE, 0xEF]),
        ],
    );

    assert!(Arc::ptr_eq(r1.columns(), r2.columns()));
    assert_eq!(r1.len(), 4);
    assert!(!r1.is_empty());
    assert_eq!(r1.get_i64(0), Some(1));
    assert_eq!(r1.get_f64(1), Some(3.5));
    assert_eq!(r1.get_str(2), Some("alice"));
    assert_eq!(r1.get_bytes(3), Some(&[0xDE, 0xAD][..]));
    assert_eq!(r1.by_name("NAME"), Some(&SqlValue::Text("alice".to_string())));
    assert!(r2.is_null(1));
    assert_eq!(r2.get_f64(1), None);
}

#[test]
fn unique_non_zero_client_instance_ids() {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9400);
    let c1 = MorzeDbClient::connect(DbClientConfig::new(vec![addr])).expect("client 1");
    let c2 = MorzeDbClient::connect(DbClientConfig::new(vec![addr])).expect("client 2");
    assert_ne!(c1.client_instance_id(), 0);
    assert_ne!(c2.client_instance_id(), 0);
    assert_ne!(c1.client_instance_id(), c2.client_instance_id());
}

#[test]
fn retry_policy_retries_only_routing_and_overload_errors() {
    let policy = RetryPolicy {
        base_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(35),
        max_retries: 3,
    };

    let mk = |code: ErrorCode| {
        DbClientError::from_rpc_error(RpcErrorPayload {
            code,
            message: "msg".to_string(),
            latest_route_epoch: 2,
            owner_node_id: 1,
            owner_addr: "127.0.0.1:9400".to_string(),
        })
    };

    assert_eq!(
        policy.decide(&mk(ErrorCode::StaleEpoch), 0),
        RetryAction::RefreshAndRetry(Duration::ZERO)
    );
    assert_eq!(
        policy.decide(&mk(ErrorCode::NotOwner), 1),
        RetryAction::RefreshAndRetry(Duration::ZERO)
    );
    assert_eq!(
        policy.decide(&mk(ErrorCode::ShardSplitting), 0),
        RetryAction::RefreshAndRetry(Duration::from_millis(10))
    );
    assert_eq!(
        policy.decide(&mk(ErrorCode::Overloaded), 0),
        RetryAction::BackoffAndRetry(Duration::from_millis(10))
    );
    assert_eq!(
        policy.decide(&mk(ErrorCode::Overloaded), 1),
        RetryAction::BackoffAndRetry(Duration::from_millis(20))
    );
    // Capped at max_backoff = 35ms.
    assert_eq!(
        policy.decide(&mk(ErrorCode::Overloaded), 2),
        RetryAction::BackoffAndRetry(Duration::from_millis(35))
    );
    // Exhausted retries stop retrying.
    assert_eq!(
        policy.decide(&mk(ErrorCode::Overloaded), 3),
        RetryAction::NoRetry
    );

    // Non-retryable errors must fail immediately.
    for code in [
        ErrorCode::Unauthenticated,
        ErrorCode::PermissionDenied,
        ErrorCode::SqlError,
        ErrorCode::InvalidArgument,
        ErrorCode::TxExpired,
        ErrorCode::DataCorruption,
        ErrorCode::LeaseLost,
        ErrorCode::IoError,
    ] {
        assert_eq!(
            policy.decide(&mk(code), 0),
            RetryAction::NoRetry,
            "code {code:?} must not be retried"
        );
    }
}

#[test]
fn duration_config_validation_rejects_bad_inputs() {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9400);

    // Zero request_timeout.
    assert!(matches!(
        DbClientConfig::new(vec![addr])
            .with_request_timeout(Duration::ZERO)
            .validate(),
        Err(DbClientError::InvalidArgument(_))
    ));

    // Zero tx_ttl.
    assert!(matches!(
        DbClientConfig::new(vec![addr])
            .with_tx_ttl(Duration::ZERO)
            .validate(),
        Err(DbClientError::InvalidArgument(_))
    ));

    // Invalid tenant_id.
    for bad in ["", "bad/tenant", "has space", "a!b"] {
        assert!(matches!(
            DbClientConfig::new(vec![addr])
                .with_tenant_id(bad)
                .validate(),
            Err(DbClientError::InvalidArgument(_))
        ));
    }

    // max_backoff < base_backoff.
    assert!(matches!(
        DbClientConfig::new(vec![addr])
            .with_retry_base_backoff(Duration::from_millis(50))
            .with_retry_max_backoff(Duration::from_millis(10))
            .validate(),
        Err(DbClientError::InvalidArgument(_))
    ));

    // Neither seed_addrs nor cnode_anchor.
    assert!(matches!(
        DbClientConfig::default().validate(),
        Err(DbClientError::InvalidArgument(_))
    ));

    // cnode_anchor without seed_addrs must be rejected loudly at validate time.
    let anchor = Anchor {
        cluster_uuid: 1,
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:7001".to_string(),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    assert!(matches!(
        DbClientConfig::default()
            .with_cnode_anchor(anchor)
            .validate(),
        Err(DbClientError::InvalidArgument(_))
    ));

    // Zero route_sync_limit.
    assert!(matches!(
        DbClientConfig::new(vec![addr])
            .with_route_sync_limit(0)
            .validate(),
        Err(DbClientError::InvalidArgument(_))
    ));

    // Valid config passes.
    assert!(DbClientConfig::new(vec![addr])
        .with_tenant_id("tenant-ok_1")
        .validate()
        .is_ok());
}

#[test]
fn query_all_rejects_cursor_cycles_and_shares_arc_columns() {
    let mut step = 0usize;
    let err = collect_query_pages(|cur| {
        step += 1;
        let next = match (step, cur) {
            (1, b"") => b"cur_a".to_vec(),
            (2, b"cur_a") => b"cur_b".to_vec(),
            (3, b"cur_b") => b"cur_a".to_vec(), // cycle back to cur_a!
            other => panic!("unexpected cursor step: {other:?}"),
        };
        let cols: Arc<[String]> = Arc::from(vec!["id".to_string()]);
        Ok(QueryResult {
            columns: Arc::clone(&cols),
            rows: vec![Row::new(cols, vec![SqlValue::Int(step as i64)])],
            next_cursor: next,
            has_more: true,
        })
    })
    .expect_err("cyclic cursor must fail");
    assert!(matches!(err, DbClientError::Protocol(_)));

    // Multi-page queries with distinct page column Arcs must share the first Arc across all rows.
    let mut page_idx = 0usize;
    let combined = collect_query_pages(|_cur| {
        page_idx += 1;
        let cols: Arc<[String]> = Arc::from(vec!["id".to_string()]);
        if page_idx == 1 {
            Ok(QueryResult {
                columns: Arc::clone(&cols),
                rows: vec![Row::new(cols, vec![SqlValue::Int(1)])],
                next_cursor: b"p2".to_vec(),
                has_more: true,
            })
        } else {
            Ok(QueryResult {
                columns: Arc::clone(&cols),
                rows: vec![Row::new(cols, vec![SqlValue::Int(2)])],
                next_cursor: Vec::new(),
                has_more: false,
            })
        }
    })
    .expect("two-page query");
    assert_eq!(combined.rows.len(), 2);
    assert!(Arc::ptr_eq(&combined.columns, combined.rows[0].columns()));
    assert!(Arc::ptr_eq(
        combined.rows[0].columns(),
        combined.rows[1].columns()
    ));
}

#[test]
fn route_table_rejects_stalled_nonempty_page_and_cleans_renamed_group_alias() {
    let mut table = RouteTable::new();
    let p1 = SyncRoutesPage {
        routes: vec![make_route(1, 10, b"", b"", 5, "active")],
        latest_route_epoch: 5,
        next_route_epoch: 5,
        next_after_shard_id: 1,
        has_more: false,
        table_groups: vec![make_group(10, "Orders")],
    };
    assert!(!table.apply_sync_page(p1).expect("initial page"));
    assert_eq!(table.group_by_name("orders").map(|g| g.group_id), Some(10));

    // Stalled cursor with non-empty routes and has_more=false must be rejected.
    let stalled = SyncRoutesPage {
        routes: vec![make_route(2, 10, b"", b"", 5, "active")],
        latest_route_epoch: 5,
        next_route_epoch: 5,
        next_after_shard_id: 1,
        has_more: false,
        table_groups: Vec::new(),
    };
    let err = table
        .apply_sync_page(stalled)
        .expect_err("stalled non-empty page must fail");
    assert!(matches!(err, DbClientError::RouteSync(_)));

    // Empty page with unchanged cursor and has_more=false is valid (already up to date).
    let empty_ok = SyncRoutesPage {
        routes: Vec::new(),
        latest_route_epoch: 5,
        next_route_epoch: 5,
        next_after_shard_id: 1,
        has_more: false,
        table_groups: Vec::new(),
    };
    assert!(!table.apply_sync_page(empty_ok).expect("empty up-to-date page"));

    // Renaming group 10 removes the stale "orders" alias and registers "ordersv2".
    let rename = SyncRoutesPage {
        routes: vec![make_route(2, 10, b"m", b"", 6, "active")],
        latest_route_epoch: 6,
        next_route_epoch: 6,
        next_after_shard_id: 2,
        has_more: false,
        table_groups: vec![make_group(10, "OrdersV2")],
    };
    assert!(!table.apply_sync_page(rename).expect("rename page"));
    assert!(table.group_by_name("orders").is_none());
    assert_eq!(table.group_by_name("ordersv2").map(|g| g.group_id), Some(10));
}

#[test]
fn ddl_and_temp_pin_fail_over_across_dead_and_live_seeds() {
    let dead = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .expect("bind dead udp socket");
    let dead_addr = dead.local_addr().expect("dead local addr");

    let mut srv_cfg = DbnodeConfig::for_test();
    srv_cfg.node_id = 1;
    srv_cfg.tenant_id = "tenant-fo".to_string();
    srv_cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    srv_cfg.lanes = 1;
    srv_cfg.lease_ttl_ms = 5_000;
    srv_cfg.auth_token = Some("fo-secret".to_string());

    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv =
        DbnodeServer::start_with_backend(srv_cfg, backend, None).expect("start live server");
    let grp = srv
        .register_table_group("fo_grp", "range", "", morzedb_dbnode::now_ms())
        .expect("register group");
    srv.create_shard(
        1,
        grp.group_id,
        Vec::new(),
        Vec::new(),
        srv.node_id(),
        srv.bind_addr().to_string(),
        0,
        1,
    )
    .expect("create shard");

    let cfg = DbClientConfig::new(vec![dead_addr, srv.bind_addr()])
        .with_tenant_id("tenant-fo")
        .with_auth_token(b"fo-secret".to_vec())
        .with_request_timeout(Duration::from_millis(250))
        .with_max_retries(1);
    let mut client = MorzeDbClient::connect(cfg).expect("connect failover client");

    let ver = client
        .ddl("fo_grp", "CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .expect("ddl failover to live seed");
    assert!(ver >= 1);

    let exp = client
        .temp_pin(b"pin-hash-1".to_vec(), Duration::from_secs(5))
        .expect("temp_pin failover to live seed");
    assert!(exp > 0);

    srv.shutdown();
}

struct ScriptedHelloHandler {
    hello_calls: Arc<AtomicUsize>,
}

impl RpcHandler for ScriptedHelloHandler {
    fn tag(&self) -> u8 {
        OP_MORZEDB_RPC
    }

    fn name(&self) -> &'static str {
        "scripted_hello"
    }

    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let env = decode_request_envelope(req.payload).expect("decode envelope");
        let resp = match env.request {
            RpcRequest::Hello { .. } => {
                let n = self.hello_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::PermissionDenied,
                        message: "denied once".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    })
                } else if n == 1 {
                    RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::Overloaded,
                        message: "busy once".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    })
                } else {
                    RpcResponse::Hello {
                        authenticated: true,
                        capabilities: 0x0f,
                        expires_at_ms: 0,
                    }
                }
            }
            RpcRequest::SyncRoutes { .. } => RpcResponse::SyncRoutes {
                routes: Vec::new(),
                latest_route_epoch: 1,
                next_route_epoch: 0,
                next_after_shard_id: 0,
                has_more: false,
                table_groups: Vec::new(),
            },
            other => RpcResponse::Error(RpcErrorPayload {
                code: ErrorCode::InvalidArgument,
                message: format!("unexpected request: {other:?}"),
                latest_route_epoch: 1,
                owner_node_id: 1,
                owner_addr: String::new(),
            }),
        };
        let bytes = encode_response(&resp).expect("encode response");
        HandlerOutcome::Reply(Reply::ok(bytes))
    }
}

fn drive_fiber<R: 'static>(reactor: &mut FiberDbReactor<R>, timeout: Duration) -> R {
    let deadline = Instant::now() + timeout;
    loop {
        reactor.drive_once(now_ms());
        if let Some(res) = reactor.take_finished().into_iter().next() {
            return res;
        }
        assert!(Instant::now() < deadline, "fiber reactor timed out");
        let _ = reactor.wait_on_ring(0, 500);
    }
}

#[test]
fn fiber_reactor_preserves_hello_error_and_recovers_after_transient_failure() {
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let bearer = BatchIoUring::bind(bind, 65_507).expect("bind mock server");
    let srv_addr = bearer.local_addr();
    let hello_calls = Arc::new(AtomicUsize::new(0));
    let mut server = Session::server(bearer, Budget::new(16, 4096));
    server.add_handler(Box::new(ScriptedHelloHandler {
        hello_calls: Arc::clone(&hello_calls),
    }));

    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let handle = std::thread::spawn(move || {
        let mut events = Vec::new();
        while !stop_bg.load(Ordering::Acquire) {
            events.clear();
            server.poll_into(now_ms(), &mut events);
            std::thread::sleep(Duration::from_micros(200));
        }
    });

    let ring = Arc::new(Ring::new(64, 128).expect("create ring"));
    let cfg = DbClientConfig::new(vec![srv_addr])
        .with_tenant_id("tenant-f")
        .with_auth_token(b"tok".to_vec())
        .with_request_timeout(Duration::from_secs(3));
    let mut reactor = FiberDbReactor::new(cfg, ring).expect("create fiber reactor");

    // 1st Hello returns PermissionDenied -- must be preserved (not turned into Unauthenticated).
    reactor.spawn(|c| c.refresh_routes(), now_ms());
    let r1 = drive_fiber(&mut reactor, Duration::from_secs(3));
    assert!(
        matches!(r1, Err(DbClientError::PermissionDenied(_))),
        "expected PermissionDenied, got {r1:?}"
    );

    // 2nd Hello returns Overloaded -- must be preserved and must not wedge the peer.
    reactor.spawn(|c| c.refresh_routes(), now_ms());
    let r2 = drive_fiber(&mut reactor, Duration::from_secs(3));
    assert!(
        matches!(r2, Err(DbClientError::Overloaded(_))),
        "expected Overloaded, got {r2:?}"
    );

    // 3rd Hello succeeds -- same peer recovers cleanly!
    reactor.spawn(|c| c.refresh_routes(), now_ms());
    let r3 = drive_fiber(&mut reactor, Duration::from_secs(3));
    assert!(r3.is_ok(), "expected recovery on 3rd Hello, got {r3:?}");
    assert_eq!(hello_calls.load(Ordering::SeqCst), 3);

    stop.store(true, Ordering::Release);
    let _ = handle.join();
}

struct ScriptedTxCommitHandler {
    commit_calls: Arc<AtomicUsize>,
    rollback_calls: Arc<AtomicUsize>,
    first_client_instance_id: Arc<std::sync::atomic::AtomicU64>,
    first_request_id: Arc<std::sync::atomic::AtomicU64>,
    all_keys_matched: Arc<AtomicBool>,
    mode: Arc<AtomicUsize>,
}

impl RpcHandler for ScriptedTxCommitHandler {
    fn tag(&self) -> u8 {
        OP_MORZEDB_RPC
    }

    fn name(&self) -> &'static str {
        "scripted_tx_commit"
    }

    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let env = decode_request_envelope(req.payload).expect("decode envelope");
        let resp = match env.request {
            RpcRequest::Hello { .. } => RpcResponse::Hello {
                authenticated: true,
                capabilities: 0x0f,
                expires_at_ms: 0,
            },
            RpcRequest::TxBegin { .. } => RpcResponse::TxBegin {
                tx_id: 77,
                expires_at_ms: now_ms() + 10_000,
            },
            RpcRequest::TxRollback { .. } => {
                self.rollback_calls.fetch_add(1, Ordering::SeqCst);
                RpcResponse::TxRollback
            }
            RpcRequest::TxCommit {
                client_instance_id,
                request_id,
                ..
            } => {
                let n = self.commit_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    self.first_client_instance_id
                        .store(client_instance_id, Ordering::SeqCst);
                    self.first_request_id.store(request_id, Ordering::SeqCst);
                } else {
                    let prev_cid = self.first_client_instance_id.load(Ordering::SeqCst);
                    let prev_rid = self.first_request_id.load(Ordering::SeqCst);
                    if prev_cid != client_instance_id || prev_rid != request_id {
                        self.all_keys_matched.store(false, Ordering::SeqCst);
                    }
                }
                match self.mode.load(Ordering::SeqCst) {
                    // Transient sequence: Overloaded -> IoError -> Pending (Timeout) -> deduped Ok
                    0 => match n {
                        0 => RpcResponse::Error(RpcErrorPayload {
                            code: ErrorCode::Overloaded,
                            message: "busy".to_string(),
                            latest_route_epoch: 1,
                            owner_node_id: 1,
                            owner_addr: String::new(),
                        }),
                        1 => RpcResponse::Error(RpcErrorPayload {
                            code: ErrorCode::IoError,
                            message: "transient io".to_string(),
                            latest_route_epoch: 1,
                            owner_node_id: 1,
                            owner_addr: String::new(),
                        }),
                        2 => return HandlerOutcome::Pending,
                        _ => RpcResponse::TxCommit { committed_seq: 42 },
                    },
                    1 => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::TxExpired,
                        message: "expired".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    }),
                    2 => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::SqlError,
                        message: "constraint violation".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    }),
                    3 => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::PermissionDenied,
                        message: "denied".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    }),
                    4 => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::Unauthenticated,
                        message: "unauth".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    }),
                    5 => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::InvalidArgument,
                        message: "bad arg".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    }),
                    6 => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::NotOwner,
                        message: "not owner".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    }),
                    _ => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::LeaseLost,
                        message: "lease lost".to_string(),
                        latest_route_epoch: 1,
                        owner_node_id: 1,
                        owner_addr: String::new(),
                    }),
                }
            }
            other => RpcResponse::Error(RpcErrorPayload {
                code: ErrorCode::InvalidArgument,
                message: format!("unexpected request: {other:?}"),
                latest_route_epoch: 1,
                owner_node_id: 1,
                owner_addr: String::new(),
            }),
        };
        let bytes = encode_response(&resp).expect("encode response");
        HandlerOutcome::Reply(Reply::ok(bytes))
    }
}

fn spawn_tx_commit_mock(
    mode: usize,
) -> (
    SocketAddr,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<std::sync::atomic::AtomicU64>,
    Arc<std::sync::atomic::AtomicU64>,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
    std::thread::JoinHandle<()>,
) {
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let bearer = BatchIoUring::bind(bind, 65_507).expect("bind mock tx server");
    let srv_addr = bearer.local_addr();
    let commit_calls = Arc::new(AtomicUsize::new(0));
    let rollback_calls = Arc::new(AtomicUsize::new(0));
    let first_cid = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let first_rid = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let all_matched = Arc::new(AtomicBool::new(true));
    let mut server = Session::server(bearer, Budget::new(16, 4096));
    server.add_handler(Box::new(ScriptedTxCommitHandler {
        commit_calls: Arc::clone(&commit_calls),
        rollback_calls: Arc::clone(&rollback_calls),
        first_client_instance_id: Arc::clone(&first_cid),
        first_request_id: Arc::clone(&first_rid),
        all_keys_matched: Arc::clone(&all_matched),
        mode: Arc::new(AtomicUsize::new(mode)),
    }));

    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let handle = std::thread::spawn(move || {
        let mut events = Vec::new();
        while !stop_bg.load(Ordering::Acquire) {
            events.clear();
            server.poll_into(now_ms(), &mut events);
            std::thread::sleep(Duration::from_micros(200));
        }
    });
    (
        srv_addr,
        commit_calls,
        rollback_calls,
        first_cid,
        first_rid,
        all_matched,
        stop,
        handle,
    )
}

#[test]
fn tx_commit_retries_transient_errors_with_identical_idempotency_key() {
    let (srv_addr, commit_calls, rollback_calls, first_cid, first_rid, all_matched, stop, handle) =
        spawn_tx_commit_mock(0);

    let cfg = DbClientConfig::new(vec![srv_addr])
        .with_tenant_id("tenant-tx")
        .with_auth_token(b"tok".to_vec())
        .with_request_timeout(Duration::from_millis(120))
        .with_retry_base_backoff(Duration::from_millis(5))
        .with_retry_max_backoff(Duration::from_millis(20))
        .with_max_retries(4);
    let mut client = MorzeDbClient::connect(cfg).expect("connect client");

    let tx = client.begin_tx(1).expect("begin tx");
    let seq = tx.commit().expect("commit must succeed after transient retries");

    assert_eq!(seq, 42);
    assert_eq!(commit_calls.load(Ordering::SeqCst), 4);
    assert_eq!(rollback_calls.load(Ordering::SeqCst), 0);
    assert_eq!(client.retry_count(), 3);
    assert_ne!(first_cid.load(Ordering::SeqCst), 0);
    assert_ne!(first_rid.load(Ordering::SeqCst), 0);
    assert!(
        all_matched.load(Ordering::SeqCst),
        "all TxCommit retry attempts must reuse identical (client_instance_id, request_id)"
    );

    stop.store(true, Ordering::Release);
    let _ = handle.join();
}

#[test]
fn tx_commit_does_not_retry_terminal_errors() {
    let cases = [
        (1usize, "TxExpired", true),
        (2usize, "SqlError", true),
        (3usize, "PermissionDenied", false),
        (4usize, "Unauthenticated", false),
        (5usize, "InvalidArgument", false),
        (6usize, "NotOwner", false),
        (7usize, "LeaseLost", false),
    ];

    for (mode, label, expect_no_drop_rollback) in cases {
        let (srv_addr, commit_calls, rollback_calls, _, _, _, stop, handle) =
            spawn_tx_commit_mock(mode);
        let cfg = DbClientConfig::new(vec![srv_addr])
            .with_tenant_id("tenant-tx")
            .with_auth_token(b"tok".to_vec())
            .with_request_timeout(Duration::from_millis(250))
            .with_retry_base_backoff(Duration::from_millis(5))
            .with_retry_max_backoff(Duration::from_millis(20))
            .with_max_retries(3);
        let mut client = MorzeDbClient::connect(cfg).expect("connect client");
        let tx = client.begin_tx(1).expect("begin tx");
        let err = tx.commit().expect_err(&format!("{label} must fail"));

        match mode {
            1 => assert!(matches!(err, DbClientError::TxExpired(_)), "got {err:?}"),
            2 => assert!(matches!(err, DbClientError::SqlError(_)), "got {err:?}"),
            3 => assert!(
                matches!(err, DbClientError::PermissionDenied(_)),
                "got {err:?}"
            ),
            4 => assert!(
                matches!(err, DbClientError::Unauthenticated(_)),
                "got {err:?}"
            ),
            5 => assert!(
                matches!(err, DbClientError::InvalidArgument(_)),
                "got {err:?}"
            ),
            6 => assert!(matches!(err, DbClientError::NotOwner { .. }), "got {err:?}"),
            _ => assert!(matches!(err, DbClientError::LeaseLost(_)), "got {err:?}"),
        }

        // `peer_core` performs one re-Hello + resend on `Unauthenticated`;
        // `TxHandle::commit` itself must never retry any terminal error.
        let expected_calls = if mode == 4 { 2 } else { 1 };
        assert_eq!(
            commit_calls.load(Ordering::SeqCst),
            expected_calls,
            "{label} unexpected commit call count"
        );
        assert_eq!(client.retry_count(), 0, "{label} must record zero retries");
        if expect_no_drop_rollback {
            assert_eq!(
                rollback_calls.load(Ordering::SeqCst),
                0,
                "{label} must deactivate handle without drop rollback"
            );
        }

        stop.store(true, Ordering::Release);
        let _ = handle.join();
    }
}

#[test]
fn tx_handle_drop_sends_authenticated_rollback_and_releases_shard_lock() {
    let mut srv_cfg = DbnodeConfig::for_test();
    srv_cfg.node_id = 1;
    srv_cfg.tenant_id = "tenant-drop-rb".to_string();
    srv_cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    srv_cfg.lanes = 1;
    srv_cfg.lease_ttl_ms = 5_000;
    srv_cfg.auth_token = Some("drop-secret".to_string());

    let backend = Arc::new(InMemoryFsBackend::new());
    let mut srv =
        DbnodeServer::start_with_backend(srv_cfg, backend, None).expect("start auth server");
    let grp = srv
        .register_table_group("rb_grp", "range", "", morzedb_dbnode::now_ms())
        .expect("register group");
    srv.create_shard(
        1,
        grp.group_id,
        Vec::new(),
        Vec::new(),
        srv.node_id(),
        srv.bind_addr().to_string(),
        0,
        1,
    )
    .expect("create shard");

    let cfg = DbClientConfig::new(vec![srv.bind_addr()])
        .with_tenant_id("tenant-drop-rb")
        .with_auth_token(b"drop-secret".to_vec())
        .with_request_timeout(Duration::from_secs(2))
        .with_tx_ttl(Duration::from_secs(30))
        .with_max_retries(0);
    let mut client = MorzeDbClient::connect(cfg).expect("connect auth client");

    client
        .ddl("rb_grp", "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
        .expect("create table");

    {
        let mut tx1 = client.begin_tx(1).expect("begin tx1");
        tx1.step(
            "INSERT INTO items (id, val) VALUES (?, ?)",
            vec![SqlValue::Int(1), SqlValue::Text("rolled-back".to_string())],
        )
        .expect("step tx1");
        // Intentionally drop tx1 without commit/rollback.
    }

    // With authenticated Drop rollback, the shard lock must be released immediately
    // (with max_retries = 0, a stale lock would fail with Overloaded/conflict).
    let mut tx2 = client
        .begin_tx(1)
        .expect("begin tx2 immediately after tx1 drop");
    tx2.step(
        "INSERT INTO items (id, val) VALUES (?, ?)",
        vec![SqlValue::Int(2), SqlValue::Text("committed".to_string())],
    )
    .expect("step tx2");
    tx2.commit().expect("commit tx2");

    let rows = client
        .query(1, "SELECT id, val FROM items ORDER BY id", Vec::new(), 10, &[])
        .expect("query items");
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.rows[0].get_i64(0), Some(2));
    assert_eq!(rows.rows[0].get_str(1), Some("committed"));

    srv.shutdown();
}
