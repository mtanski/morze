//! Live integration tests for `DbReactorClient` and `DbFiberReactor`
//! running directly on a `laneio::Ring` against a real in-process `dbnode`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morzedb_client::sansio::{DbCompletion, DbCoreConfig, DbOp};
use morzedb_client::{db_direct, db_routed, db_sync_routes, DbFiberReactor, DbReactorClient};
use morzedb_dbnode::{DbnodeConfig, DbnodeServer};
use morzedb_proto::{RpcRequest, RpcResponse, SqlValue};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

fn start_server(label: &str) -> (DbnodeServer, std::path::PathBuf) {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let data_dir = std::env::temp_dir().join(format!(
        "morzedb-reactor-client-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&dir_ref(&data_dir));
    std::fs::create_dir_all(&data_dir).expect("create temp data dir");
    let cfg = DbnodeConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        cnode_peers: Vec::new(),
        data_dir: data_dir.clone(),
        lanes: 2,
        lease_ttl_ms: 3_000,
        ingress_channel_cap: 128,
        block_cache_bytes: 4 * 1024 * 1024,
        memtable_budget_bytes: 4 * 1024 * 1024,
        max_open_shards: None,
        split_threshold_bytes: 64 * 1024 * 1024,
        tombstone_compaction_ratio: 0.25,
        clamped_waste_threshold: 0.50,
        ..DbnodeConfig::default()
    };
    let (server, _store) = DbnodeServer::start_in_memory(cfg).expect("start dbnode server");
    (server, data_dir)
}

fn dir_ref(p: &std::path::Path) -> &std::path::Path {
    p
}

#[test]
fn reactor_client_health_and_sync_routes_live() {
    let (mut server, data_dir) = start_server("health");
    let addr = server.local_addr().to_string();

    let cfg = DbCoreConfig {
        anchor_addrs: vec![addr.clone()],
        request_timeout: Duration::from_secs(5),
        max_retries: 3,
        ..DbCoreConfig::default()
    };
    let mut client = DbReactorClient::new(cfg).expect("create reactor client");
    let h_id = client.submit(
        DbOp::Direct {
            addr,
            owner_lane: 0,
            req: RpcRequest::Health,
        },
        now_ms(),
    );
    let s_id = client.submit(DbOp::SyncRoutes, now_ms());

    let mut completions: Vec<DbCompletion> = Vec::new();
    let mut saw_health = false;
    let mut saw_sync = false;
    let start = now_ms();
    while !(saw_health && saw_sync) && now_ms().saturating_sub(start) < 5_000 {
        client.drive_once(now_ms());
        client.poll_completions_into(&mut completions);
        for c in completions.drain(..) {
            if c.op_id == h_id {
                match c.result {
                    Ok(RpcResponse::Health { node_id, status, .. }) => {
                        assert_eq!(node_id, 1);
                        assert_eq!(status, "ok");
                        saw_health = true;
                    }
                    other => panic!("unexpected health result: {other:?}"),
                }
            } else if c.op_id == s_id {
                match c.result {
                    Ok(RpcResponse::SyncRoutes { .. }) => saw_sync = true,
                    other => panic!("unexpected sync result: {other:?}"),
                }
            }
        }
        if !(saw_health && saw_sync) {
            let _ = client.wait_once(2_000);
        }
    }
    assert!(saw_health && saw_sync, "did not receive both completions");

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn fiber_reactor_concurrent_fibers_kv_and_sql_live() {
    let (mut server, data_dir) = start_server("fibers");
    let addr = server.local_addr().to_string();

    let cfg = DbCoreConfig {
        anchor_addrs: vec![addr.clone()],
        request_timeout: Duration::from_secs(5),
        max_retries: 4,
        ..DbCoreConfig::default()
    };
    let mut reactor = DbFiberReactor::new(cfg).expect("create fiber reactor");

    let sql_ok = Arc::new(AtomicBool::new(false));
    let kv_ok = Arc::new(AtomicBool::new(false));

    let sql_ok_c = Arc::clone(&sql_ok);
    let addr_c = addr.clone();
    reactor.spawn(move |api| {
        let sync = db_sync_routes(api).expect("sync routes");
        assert!(matches!(sync, RpcResponse::SyncRoutes { .. }));

        let created = db_direct(
            api,
            &addr_c,
            0,
            RpcRequest::Ddl {
                group_name: "items".to_string(),
                ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
                request_id: 1,
            },
        )
        .expect("create table group");
        assert!(matches!(created, RpcResponse::Ddl { .. }));

        let _ = db_sync_routes(api).expect("sync after create");

        let ins = db_routed(
            api,
            "items",
            vec![1],
            RpcRequest::Exec {
                shard_id: 0,
                route_epoch: 0,
                request_id: 2,
                sql: "INSERT INTO items (id, name) VALUES (?1, ?2)".to_string(),
                params: vec![SqlValue::Int(7), SqlValue::Text("fiber".to_string())],
            },
        )
        .expect("insert");
        assert!(matches!(ins, RpcResponse::Exec { rows_affected: 1, .. }));

        let q = db_routed(
            api,
            "items",
            vec![1],
            RpcRequest::Query {
                shard_id: 0,
                route_epoch: 0,
                sql: "SELECT name FROM items WHERE id = ?1".to_string(),
                params: vec![SqlValue::Int(7)],
                limit: 10,
                cursor: Vec::new(),
            },
        )
        .expect("select");
        match q {
            RpcResponse::Query { rows, .. } => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].values[0], SqlValue::Text("fiber".to_string()));
            }
            other => panic!("unexpected query response: {other:?}"),
        }
        sql_ok_c.store(true, Ordering::Release);
    });

    let kv_ok_c = Arc::clone(&kv_ok);
    reactor.spawn(move |api| {
        let h = db_direct(api, &addr, 0, RpcRequest::Health).expect("health");
        assert!(matches!(h, RpcResponse::Health { node_id: 1, .. }));
        kv_ok_c.store(true, Ordering::Release);
    });

    let start = now_ms();
    while reactor.has_live_fibers() && now_ms().saturating_sub(start) < 10_000 {
        reactor.step(now_ms());
        if reactor.has_live_fibers() {
            let _ = reactor.client_mut().wait_once(2_000);
        }
    }
    assert!(!reactor.has_live_fibers(), "fibers did not finish in time");
    assert!(sql_ok.load(Ordering::Acquire));
    assert!(kv_ok.load(Ordering::Acquire));

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn db_client_and_echo_listener_share_one_tcp_stream_driver() {
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    use laneio::stream::{
        FiberTcpStream, ListenerConfig, TcpConnId, TcpEvent, TcpOwnerTag, TcpStreamDriver,
        TcpStreamOp,
    };
    use reactor::{GenericFiber, GenericFiberStatus};

    const ECHO_OWNER: TcpOwnerTag = TcpOwnerTag(0xECE0);
    const DB_OWNER: TcpOwnerTag = TcpOwnerTag(0xDB01);

    let (mut server, data_dir) = start_server("shared-driver");
    let db_addr = server.local_addr().to_string();

    let echo_listener = TcpListener::bind("127.0.0.1:0").expect("bind echo");
    let echo_addr = echo_listener.local_addr().expect("echo addr");

    let mut driver = TcpStreamDriver::new(64, 128).expect("shared driver");
    let _lid = driver.add_listener(
        echo_listener.into(),
        ListenerConfig {
            tcp_nodelay: true,
            owner: ECHO_OWNER,
            ..ListenerConfig::default()
        },
    );

    let cfg = DbCoreConfig {
        anchor_addrs: vec![db_addr.clone()],
        request_timeout: Duration::from_secs(5),
        max_retries: 2,
        ..DbCoreConfig::default()
    };
    let mut db = DbReactorClient::with_external_driver(cfg, DB_OWNER);
    let h_id = db.submit(
        DbOp::Direct {
            addr: db_addr,
            owner_lane: 0,
            req: RpcRequest::Health,
        },
        now_ms(),
    );

    let echo_thread = std::thread::spawn(move || {
        let mut s = TcpStream::connect(echo_addr).expect("connect echo");
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(b"ping-shared").expect("write echo");
        let mut buf = [0u8; 11];
        s.read_exact(&mut buf).expect("read echo");
        assert_eq!(&buf, b"ping-shared");
    });

    let mut echo_fibers: HashMap<TcpConnId, GenericFiber<TcpStreamOp, i32, ()>> = HashMap::new();
    let mut events = Vec::new();
    let mut completions = Vec::new();
    let mut db_done = false;
    let mut echo_done = false;
    let start = now_ms();

    while !(db_done && echo_done) && now_ms().saturating_sub(start) < 5_000 {
        events.clear();
        driver.poll_into(&mut events);
        db.dispatch_events_and_actions(&mut driver, &events, now_ms());
        for ev in &events {
            if ev.owner() != ECHO_OWNER {
                continue;
            }
            match *ev {
                TcpEvent::Accepted { conn, .. } => {
                    let mut f = GenericFiber::spawn(|api| {
                        let mut stream = FiberTcpStream::direct(api);
                        let mut buf = [0u8; 11];
                        stream.read_exact(&mut buf).expect("echo read");
                        stream.write_all(&buf).expect("echo write");
                        stream.close();
                    });
                    if let GenericFiberStatus::Waiting(op) = f.start() {
                        assert!(unsafe { driver.submit_raw_op(conn, op) });
                        echo_fibers.insert(conn, f);
                    }
                }
                TcpEvent::RawOpDone { conn, result, .. } => {
                    if let Some(mut f) = echo_fibers.remove(&conn) {
                        match f.resume(result) {
                            GenericFiberStatus::Waiting(op) => {
                                if unsafe { driver.submit_raw_op(conn, op) } {
                                    echo_fibers.insert(conn, f);
                                }
                            }
                            GenericFiberStatus::Done(()) => driver.close(conn),
                        }
                    }
                }
                TcpEvent::Closed { conn, .. } => {
                    echo_fibers.remove(&conn);
                    echo_done = true;
                }
                _ => {}
            }
        }
        completions.clear();
        db.poll_completions_into(&mut completions);
        for c in completions.drain(..) {
            if c.op_id == h_id {
                assert!(matches!(c.result, Ok(RpcResponse::Health { node_id: 1, .. })));
                db_done = true;
            }
        }
        if !(db_done && echo_done) {
            let _ = driver.wait_once(2_000);
        }
    }

    assert!(db_done, "db health did not complete on shared driver");
    echo_thread.join().expect("echo thread");
    assert!(echo_done, "echo fiber did not close cleanly");
    db.close_all(&mut driver);
    let report = driver.shutdown_and_drain();
    assert!(report.unclosed_raw_conns.is_empty());

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
