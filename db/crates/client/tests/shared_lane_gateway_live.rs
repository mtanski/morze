//! Live integration test composing `laneio::Ring`, `TcpStreamDriver`,
//! `TcpFiberTable`, `morze_http::fiber_server::{serve_http_conn, FiberHttpServer}`,
//! and `morzedb_client::{DbReactorClient, FiberDbHandle}` on a single lane thread.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use laneio::stream::{
    FiberStep, ListenerConfig, TcpConnId, TcpEvent, TcpFiberTable, TcpOwnerTag, TcpStreamDriver,
    TcpStreamOp,
};
use laneio::Ring;
use morze_http::fiber_server::{serve_http_conn, FiberHttpConfig, FiberHttpServer};
use morze_http::server::HttpResponseData;
use morzedb_client::sansio::{DbCompletion, DbCoreConfig, DbOp, DbOpId};
use morzedb_client::{DbFiberOutcome, DbReactorClient, FiberDbHandle, MorzeDbError};
use morzedb_dbnode::{DbnodeConfig, DbnodeServer};
use morzedb_proto::{RpcRequest, RpcResponse, SqlValue};
use reactor::{GenericFiber, GenericFiberApi};

const OWNER_GATEWAY: TcpOwnerTag = TcpOwnerTag(0x4757_1001);
const OWNER_ADMIN: TcpOwnerTag = TcpOwnerTag(0x4144_1001);
const OWNER_DB: TcpOwnerTag = TcpOwnerTag(0x4442_1001);
const MAX_BODY_BYTES: usize = 64 * 1024;
const TABLE_GROUP: &str = "kv_items";

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

enum GwOp {
    Tcp(TcpStreamOp),
    Db(DbOp),
}

enum GwRes {
    Io(i32),
    Db(DbFiberOutcome),
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

#[allow(clippy::result_large_err)]
fn split_op(op: GwOp) -> Result<TcpStreamOp, GwOp> {
    match op {
        GwOp::Tcp(t) => Ok(t),
        other => Err(other),
    }
}

fn unwrap_io(res: GwRes) -> i32 {
    match res {
        GwRes::Io(n) => n,
        _ => -libc::EIO,
    }
}

fn unwrap_db(res: GwRes) -> DbFiberOutcome {
    match res {
        GwRes::Db(out) => out,
        _ => Err(MorzeDbError::Cluster("expected db outcome".to_string())),
    }
}

fn start_dbnode(label: &str) -> (DbnodeServer, TempDirGuard) {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let data_dir = std::env::temp_dir().join(format!(
        "morzedb-shared-gw-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let cfg = DbnodeConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        cnode_peers: Vec::new(),
        data_dir: data_dir.clone(),
        lanes: 1,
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
    let (server, _store) = DbnodeServer::start_in_memory(cfg).expect("start dbnode");
    (server, TempDirGuard(data_dir))
}

fn handle_kv_request(
    api: &mut GenericFiberApi<'_, GwOp, GwRes>,
    method: &str,
    path: &str,
    body: &[u8],
) -> HttpResponseData {
    let Some(key) = path.strip_prefix("/kv/").filter(|k| !k.is_empty()) else {
        return HttpResponseData::text(404, "Not Found", b"unknown route\n".to_vec());
    };
    let pk = key.as_bytes().to_vec();
    let mut db = FiberDbHandle::new(api, GwOp::Db, unwrap_db);

    match method {
        "PUT" => {
            let val = String::from_utf8_lossy(body).into_owned();
            match db.exec(
                TABLE_GROUP,
                pk,
                "INSERT OR REPLACE INTO kv_items (k, v) VALUES (?1, ?2)",
                vec![SqlValue::Text(key.to_string()), SqlValue::Text(val)],
            ) {
                Ok(_) => HttpResponseData::text(200, "OK", b"stored\n".to_vec()),
                Err(err) => HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()),
            }
        }
        "GET" => match db.query(
            TABLE_GROUP,
            pk,
            "SELECT v FROM kv_items WHERE k = ?1",
            vec![SqlValue::Text(key.to_string())],
            1,
        ) {
            Ok(rows) => {
                let Some(row) = rows.first() else {
                    return HttpResponseData::text(404, "Not Found", b"missing\n".to_vec());
                };
                match row.values.first() {
                    Some(SqlValue::Text(v)) => {
                        HttpResponseData::ok("application/octet-stream", v.as_bytes().to_vec())
                    }
                    other => HttpResponseData::text(
                        500,
                        "Internal Server Error",
                        format!("unexpected value: {other:?}").into_bytes(),
                    ),
                }
            }
            Err(err) => HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()),
        },
        "DELETE" => match db.exec(
            TABLE_GROUP,
            pk,
            "DELETE FROM kv_items WHERE k = ?1",
            vec![SqlValue::Text(key.to_string())],
        ) {
            Ok(_) => HttpResponseData::text(200, "OK", b"deleted\n".to_vec()),
            Err(err) => HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()),
        },
        _ => HttpResponseData::text(405, "Method Not Allowed", b"unsupported\n".to_vec()),
    }
}

fn record_step(
    conn: TcpConnId,
    step: FiberStep<GwOp>,
    ts: u64,
    db: &mut DbReactorClient,
    db_waiters: &mut HashMap<DbOpId, TcpConnId>,
    pending_ops: &mut HashMap<TcpConnId, DbOpId>,
) {
    match step {
        FiberStep::WaitingTcp | FiberStep::Closed => {}
        FiberStep::WaitingExternal(GwOp::Db(op)) => {
            let id = db.submit(op, ts);
            assert!(db_waiters.insert(id, conn).is_none(), "duplicate DbOpId {id}");
            pending_ops.insert(conn, id);
        }
        FiberStep::WaitingExternal(GwOp::Tcp(_)) => unreachable!("split_op handles TcpStreamOp"),
    }
}

fn read_retry_eintr(stream: &mut TcpStream, buf: &mut [u8], ctx: &str) -> usize {
    loop {
        match stream.read(buf) {
            Ok(n) => return n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => panic!("{ctx}: {e}"),
        }
    }
}

fn http_exchange(
    stream: &mut TcpStream,
    method: &str,
    path: &str,
    body: &[u8],
    keep_alive: bool,
) -> (u16, Vec<u8>) {
    let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: {conn_hdr}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write request head");
    if !body.is_empty() {
        stream.write_all(body).expect("write request body");
    }

    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = read_retry_eintr(stream, &mut buf, "read response head");
        assert!(n > 0, "unexpected EOF reading HTTP response");
        raw.extend_from_slice(&buf[..n]);
    };
    let head = std::str::from_utf8(&raw[..head_end]).expect("utf8 headers");
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .expect("parse status");
    let mut content_len = None;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_len = Some(v.trim().parse::<usize>().expect("parse content-length"));
            }
        }
    }
    let content_len = content_len.expect("missing content-length header");
    while raw.len() < head_end + content_len {
        let n = read_retry_eintr(stream, &mut buf, "read response body");
        assert!(n > 0, "unexpected EOF reading HTTP body");
        raw.extend_from_slice(&buf[..n]);
    }
    (status, raw[head_end..head_end + content_len].to_vec())
}

fn http_one_shot(addr: SocketAddr, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    http_exchange(&mut stream, method, path, body, false)
}

#[test]
fn shared_lane_http_gateway_and_admin_with_dbnode_live() {
    let (mut dbnode, _data_dir) = start_dbnode("http-admin-db");
    let db_addr = dbnode.local_addr().to_string();

    let gw_listener = TcpListener::bind("127.0.0.1:0").expect("bind gateway");
    let gw_addr = gw_listener.local_addr().expect("gateway addr");
    let admin_listener = TcpListener::bind("127.0.0.1:0").expect("bind admin");
    let admin_addr = admin_listener.local_addr().expect("admin addr");

    let ready = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let ready_c = Arc::clone(&ready);
    let stop_c = Arc::clone(&stop);

    let lane = thread::spawn(move || {
        let ring = Arc::new(Ring::new(256, 1024).expect("create ring"));
        let mut driver = TcpStreamDriver::on_ring(Arc::clone(&ring));
        let mut db = DbReactorClient::with_external_driver(
            DbCoreConfig {
                anchor_addrs: vec![db_addr.clone()],
                request_timeout: Duration::from_secs(5),
                max_retries: 4,
                ..DbCoreConfig::default()
            },
            OWNER_DB,
        );

        let _gw_lid = driver.add_listener(
            gw_listener.into(),
            ListenerConfig {
                tcp_nodelay: true,
                owner: OWNER_GATEWAY,
                ..ListenerConfig::default()
            },
        );
        let admin_lid = driver.add_listener(
            admin_listener.into(),
            ListenerConfig {
                tcp_nodelay: true,
                owner: OWNER_ADMIN,
                ..ListenerConfig::default()
            },
        );
        let mut admin = FiberHttpServer::with_external_driver(
            admin_lid,
            OWNER_ADMIN,
            FiberHttpConfig::default(),
            Rc::new(|req, _body| {
                if req.path == "/admin/status" {
                    HttpResponseData::text(200, "OK", b"healthy\n".to_vec())
                } else {
                    HttpResponseData::text(404, "Not Found", b"not found\n".to_vec())
                }
            }),
        );

        let ddl_id = db.submit(
            DbOp::Direct {
                addr: db_addr,
                owner_lane: 0,
                req: RpcRequest::Ddl {
                    group_name: TABLE_GROUP.to_string(),
                    ddl_sql: "CREATE TABLE kv_items (k TEXT PRIMARY KEY, v TEXT)".to_string(),
                    request_id: 0,
                },
            },
            now_ms(),
        );
        let mut sync_id: Option<DbOpId> = None;

        let mut gw_fibers: TcpFiberTable<GwOp, GwRes> = TcpFiberTable::new();
        let mut db_waiters: HashMap<DbOpId, TcpConnId> = HashMap::new();
        let mut pending_ops: HashMap<TcpConnId, DbOpId> = HashMap::new();
        let mut tcp_events = Vec::new();
        let mut db_done = Vec::<DbCompletion>::new();

        while !stop_c.load(Ordering::Acquire) {
            let ts = now_ms();
            let _ = ring.reap_and_park();
            tcp_events.clear();
            driver.poll_into(&mut tcp_events);
            admin.dispatch_events(&mut driver, &tcp_events);
            db.dispatch_events_and_actions(&mut driver, &tcp_events, ts);

            for ev in &tcp_events {
                if ev.owner() != OWNER_GATEWAY {
                    continue;
                }
                match *ev {
                    TcpEvent::Accepted { conn, .. } => {
                        let fiber = GenericFiber::spawn(|api| {
                            serve_http_conn(
                                api,
                                MAX_BODY_BYTES,
                                GwOp::Tcp,
                                unwrap_io,
                                |api, head, body| {
                                    handle_kv_request(api, &head.method, &head.path, body)
                                },
                            );
                        });
                        let step = gw_fibers.start(&mut driver, conn, fiber, split_op);
                        record_step(conn, step, ts, &mut db, &mut db_waiters, &mut pending_ops);
                    }
                    TcpEvent::RawOpDone { conn, result, .. } => {
                        let step =
                            gw_fibers.resume_io(&mut driver, conn, GwRes::Io(result), split_op);
                        record_step(conn, step, ts, &mut db, &mut db_waiters, &mut pending_ops);
                    }
                    TcpEvent::Closed { conn, .. } => {
                        gw_fibers.on_closed(conn);
                        if let Some(op_id) = pending_ops.remove(&conn) {
                            db_waiters.remove(&op_id);
                        }
                    }
                    _ => {}
                }
            }

            db_done.clear();
            db.poll_completions_into(&mut db_done);
            for c in db_done.drain(..) {
                if c.op_id == ddl_id {
                    assert!(
                        matches!(c.result, Ok(RpcResponse::Ddl { .. })),
                        "ddl failed: {:?}",
                        c.result
                    );
                    sync_id = Some(db.submit(DbOp::SyncRoutes, ts));
                } else if sync_id == Some(c.op_id) {
                    assert!(
                        matches!(c.result, Ok(RpcResponse::SyncRoutes { .. })),
                        "sync failed: {:?}",
                        c.result
                    );
                    ready_c.store(true, Ordering::Release);
                } else if let Some(conn) = db_waiters.remove(&c.op_id) {
                    pending_ops.remove(&conn);
                    let step = gw_fibers.resume_external(
                        &mut driver,
                        conn,
                        GwRes::Db(c.result),
                        split_op,
                    );
                    record_step(conn, step, ts, &mut db, &mut db_waiters, &mut pending_ops);
                }
            }

            db.flush_actions(&mut driver, ts);
            ring.wait_if_idle(1, 2_000).expect("ring wait");
        }

        admin.close_all(&mut driver);
        db.close_all(&mut driver);
        gw_fibers.close_all(&mut driver);
        let report = driver.shutdown_and_drain();
        admin.quarantine_unclosed(&report);
        gw_fibers.quarantine_unclosed(&report);
        assert!(
            report.unclosed_raw_conns.is_empty(),
            "expected clean drain, got unclosed conns: {:?}",
            report.unclosed_raw_conns
        );
    });

    let deadline = now_ms() + 10_000;
    while !ready.load(Ordering::Acquire) {
        assert!(!lane.is_finished(), "gateway lane exited during bootstrap");
        assert!(now_ms() < deadline, "gateway bootstrap timed out");
        thread::sleep(Duration::from_millis(10));
    }

    // Admin listener on the same TcpStreamDriver responds cleanly.
    let (status, body) = http_one_shot(admin_addr, "GET", "/admin/status", &[]);
    assert_eq!(status, 200);
    assert_eq!(body, b"healthy\n");
    let (status, _) = http_one_shot(admin_addr, "GET", "/admin/unknown", &[]);
    assert_eq!(status, 404);

    // Keep-alive PUT -> GET -> DELETE -> GET(404) on one TCP connection.
    let mut ka = TcpStream::connect(gw_addr).expect("connect keep-alive");
    ka.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let (st, _) = http_exchange(&mut ka, "PUT", "/kv/alpha", b"hello-shared-lane", true);
    assert_eq!(st, 200);
    let (st, got) = http_exchange(&mut ka, "GET", "/kv/alpha", &[], true);
    assert_eq!(st, 200);
    assert_eq!(got, b"hello-shared-lane");
    let (st, _) = http_exchange(&mut ka, "DELETE", "/kv/alpha", &[], true);
    assert_eq!(st, 200);
    let (st, _) = http_exchange(&mut ka, "GET", "/kv/alpha", &[], false);
    assert_eq!(st, 404);

    // Concurrent client requests multiplexed onto the single lane thread.
    let workers: Vec<_> = (0..6)
        .map(|i| {
            thread::spawn(move || {
                let path = format!("/kv/key-{i}");
                let payload = format!("value-{i}");
                let (st, _) = http_one_shot(gw_addr, "PUT", &path, payload.as_bytes());
                assert_eq!(st, 200);
                let (st, got) = http_one_shot(gw_addr, "GET", &path, &[]);
                assert_eq!(st, 200);
                assert_eq!(got, payload.as_bytes());
                let (st, _) = http_one_shot(admin_addr, "GET", "/admin/status", &[]);
                assert_eq!(st, 200);
            })
        })
        .collect();
    for w in workers {
        w.join().expect("client worker panicked");
    }

    stop.store(true, Ordering::Release);
    lane.join().expect("gateway lane panicked");
    dbnode.shutdown();
}
