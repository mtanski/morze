//! Full end-to-end single-lane HTTP Object+Metadata Gateway integration test.
//!
//! Shares ONE `Arc<laneio::Ring>` (`DOMAIN_TCP` + `DOMAIN_NETWORK`) and ONE
//! `laneio::stream::TcpStreamDriver` across:
//! - `laneio::stream::TcpFiberTable` (zero `unsafe` in this test)
//! - `morze_http::fiber_server::serve_http_conn` (`PUT`/`GET`/`DELETE /objects/<key>`)
//! - `morze_http::fiber_server::FiberHttpServer::with_external_driver` (`GET /admin/health`)
//! - `morzedb_client::DbReactorClient::with_external_driver` + `FiberDbHandle` (live `dbnode`)
//! - `morze_snode_client::AsyncSnodeClient::from_map_on_ring` + `FiberSnodeHandle` (live `snode --mem`)

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::FlushPolicy;
use laneio::stream::{
    FiberStep, ListenerConfig, TcpConnId, TcpEvent, TcpFiberTable, TcpOwnerTag, TcpStreamDriver,
    TcpStreamOp,
};
use laneio::Ring;
use morze_cnode_client::CnodeClient;
use morze_cnode_proto::{Anchor, AnchorPeer, PoolPolicy, ProtectionSpec};
use morze_http::fiber_server::{serve_http_conn, FiberHttpConfig, FiberHttpServer};
use morze_http::server::HttpResponseData;
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, FiberSnodeHandle,
    SnodeClientError, SnodeFiberOp,
};
use morzedb_client::sansio::{DbCompletion, DbCoreConfig, DbOp, DbOpId};
use morzedb_client::{DbFiberOutcome, DbReactorClient, FiberDbHandle, MorzeDbError};
use morzedb_dbnode::{DbnodeConfig, DbnodeServer};
use morzedb_proto::{RpcRequest, RpcResponse, SqlValue};
use reactor::{GenericFiber, GenericFiberApi};

const OWNER_GATEWAY: TcpOwnerTag = TcpOwnerTag(0x4757_2001);
const OWNER_ADMIN: TcpOwnerTag = TcpOwnerTag(0x4144_2001);
const OWNER_DB: TcpOwnerTag = TcpOwnerTag(0x4442_2001);
const MAX_OBJECT_BYTES: usize = 256 * 1024;
const OBJECT_TABLE_GROUP: &str = "objects";

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for mut child in self.0.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

enum GwOp {
    Tcp(TcpStreamOp),
    Db(DbOp),
    Snode(SnodeFiberOp),
}

enum GwRes {
    Io(i32),
    Db(DbFiberOutcome),
    Snode(AsyncSnodeOutcome),
}

enum PendingOp {
    Db(DbOpId),
    Snode(AsyncSnodeOpId),
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

fn fnv1a_128(key: &str) -> u128 {
    let mut h: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    for &b in key.as_bytes() {
        h ^= u128::from(b);
        h = h.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    h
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

fn unwrap_snode(res: GwRes) -> AsyncSnodeOutcome {
    match res {
        GwRes::Snode(out) => out,
        _ => AsyncSnodeOutcome::Error(SnodeClientError::UnexpectedReply("expected snode outcome")),
    }
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .expect("bind ephemeral udp port")
        .local_addr()
        .unwrap()
        .port()
}

fn snode_bin_path() -> PathBuf {
    if let Ok(p) = std::env::var("MORZE_SNODE_BIN") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("target")
        .join("release")
        .join("snode")
}

fn setup_storage_cluster(
    tag: &str,
) -> (TempDirGuard, CnodeHandle, morze_cnode_proto::ClusterMap, ChildGuard, ProtectionSpec) {
    let snode_bin = snode_bin_path();
    assert!(
        snode_bin.exists(),
        "snode binary missing at {} (set MORZE_SNODE_BIN or build release snode)",
        snode_bin.display()
    );
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_dir = std::env::temp_dir().join(format!(
        "morze_full_gw_{tag}_{}_{seq}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x6A7E_0001_CAFE_BABE,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let cnode = CnodeServer::spawn(CnodeConfig::new(
        1,
        anchor.clone(),
        tmp_dir.join("cnode-1.redb"),
        bind_addr,
    ))
    .expect("spawn CnodeServer");

    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "cnode failed to elect leader");
        thread::sleep(Duration::from_millis(20));
    }

    let mut snodes = ChildGuard(Vec::new());
    for i in 1..=3u64 {
        let port = free_udp_port();
        let mut cmd = Command::new(&snode_bin);
        cmd.args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--lanes",
            "1",
            "--mem",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--node-id",
            &i.to_string(),
            "--rack",
            &format!("rack-{i}"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
        snodes.0.push(cmd.spawn().expect("spawn snode"));
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "snodes failed to register");
        thread::sleep(Duration::from_millis(50));
    }

    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: prot,
        allowed_protections: vec![prot],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "gw-pool".to_string(), policy, 8)
        .expect("create pool");
    let map = cnode_client.get_map(0).expect("get map");
    (TempDirGuard(tmp_dir), cnode, map, snodes, prot)
}

fn start_dbnode(dir: &std::path::Path) -> DbnodeServer {
    let db_dir = dir.join("dbnode");
    std::fs::create_dir_all(&db_dir).expect("create db dir");
    let cfg = DbnodeConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        cnode_peers: Vec::new(),
        data_dir: db_dir,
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
    server
}

fn lookup_chunk_id(
    api: &mut GenericFiberApi<'_, GwOp, GwRes>,
    key: &str,
) -> Result<Option<u128>, HttpResponseData> {
    let mut db = FiberDbHandle::new(api, GwOp::Db, unwrap_db);
    let rows = db
        .query(
            OBJECT_TABLE_GROUP,
            key.as_bytes().to_vec(),
            "SELECT chunk_id FROM objects WHERE k = ?1",
            vec![SqlValue::Text(key.to_string())],
            1,
        )
        .map_err(|err| HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()))?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    match row.values.first() {
        Some(SqlValue::Text(hex)) => u128::from_str_radix(hex, 16)
            .map(Some)
            .map_err(|_| HttpResponseData::text(500, "Internal Server Error", b"corrupt chunk_id\n".to_vec())),
        _ => Err(HttpResponseData::text(
            500,
            "Internal Server Error",
            b"missing chunk_id column\n".to_vec(),
        )),
    }
}

fn handle_object_request(
    api: &mut GenericFiberApi<'_, GwOp, GwRes>,
    method: &str,
    path: &str,
    body: &[u8],
    pool_id: u32,
    prot: ProtectionSpec,
) -> HttpResponseData {
    let Some(key) = path.strip_prefix("/objects/").filter(|k| !k.is_empty()) else {
        return HttpResponseData::text(404, "Not Found", b"unknown route\n".to_vec());
    };
    let pk = key.as_bytes().to_vec();

    match method {
        "PUT" => {
            let chunk_id = fnv1a_128(key);
            let mut snode = FiberSnodeHandle::new(api, GwOp::Snode, unwrap_snode);
            if let Err(err) = snode.put(pool_id, chunk_id, body.to_vec(), prot) {
                return HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes());
            }
            let mut db = FiberDbHandle::new(api, GwOp::Db, unwrap_db);
            match db.exec(
                OBJECT_TABLE_GROUP,
                pk,
                "INSERT OR REPLACE INTO objects (k, chunk_id, size_bytes) VALUES (?1, ?2, ?3)",
                vec![
                    SqlValue::Text(key.to_string()),
                    SqlValue::Text(format!("{chunk_id:032x}")),
                    SqlValue::Int(body.len() as i64),
                ],
            ) {
                Ok(_) => HttpResponseData::text(200, "OK", b"stored\n".to_vec()),
                Err(err) => HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()),
            }
        }
        "GET" => {
            let stored_chunk = match lookup_chunk_id(api, key) {
                Ok(Some(id)) => id,
                Ok(None) => return HttpResponseData::text(404, "Not Found", b"missing\n".to_vec()),
                Err(resp) => return resp,
            };
            let mut snode = FiberSnodeHandle::new(api, GwOp::Snode, unwrap_snode);
            match snode.get(pool_id, stored_chunk, prot) {
                Ok(bytes) => HttpResponseData::ok("application/octet-stream", bytes),
                Err(err) => HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()),
            }
        }
        "DELETE" => {
            let stored_chunk = match lookup_chunk_id(api, key) {
                Ok(Some(id)) => id,
                Ok(None) => return HttpResponseData::text(404, "Not Found", b"missing\n".to_vec()),
                Err(resp) => return resp,
            };
            let mut db = FiberDbHandle::new(api, GwOp::Db, unwrap_db);
            if let Err(err) = db.exec(
                OBJECT_TABLE_GROUP,
                pk,
                "DELETE FROM objects WHERE k = ?1",
                vec![SqlValue::Text(key.to_string())],
            ) {
                return HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes());
            }
            let mut snode = FiberSnodeHandle::new(api, GwOp::Snode, unwrap_snode);
            match snode.delete(pool_id, stored_chunk, prot) {
                Ok(_) => HttpResponseData::text(200, "OK", b"deleted\n".to_vec()),
                Err(err) => HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()),
            }
        }
        _ => HttpResponseData::text(405, "Method Not Allowed", b"unsupported\n".to_vec()),
    }
}

fn clear_pending(
    conn: TcpConnId,
    pending_ops: &mut HashMap<TcpConnId, PendingOp>,
    db_waiters: &mut HashMap<DbOpId, TcpConnId>,
    snode_waiters: &mut HashMap<AsyncSnodeOpId, TcpConnId>,
) {
    if let Some(op) = pending_ops.remove(&conn) {
        match op {
            PendingOp::Db(id) => {
                db_waiters.remove(&id);
            }
            PendingOp::Snode(id) => {
                snode_waiters.remove(&id);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn record_step(
    conn: TcpConnId,
    mut step: FiberStep<GwOp>,
    ts: u64,
    driver: &mut TcpStreamDriver,
    gw_fibers: &mut TcpFiberTable<GwOp, GwRes>,
    db: &mut DbReactorClient,
    snode: &mut AsyncSnodeClient,
    db_waiters: &mut HashMap<DbOpId, TcpConnId>,
    snode_waiters: &mut HashMap<AsyncSnodeOpId, TcpConnId>,
    pending_ops: &mut HashMap<TcpConnId, PendingOp>,
) -> bool {
    loop {
        match step {
            FiberStep::WaitingTcp | FiberStep::Closed => return false,
            FiberStep::WaitingExternal(GwOp::Db(op)) => {
                let id = db.submit(op, ts);
                assert!(db_waiters.insert(id, conn).is_none(), "duplicate DbOpId {id}");
                pending_ops.insert(conn, PendingOp::Db(id));
                return false;
            }
            FiberStep::WaitingExternal(GwOp::Snode(op)) => match op.submit_to(snode, ts) {
                Ok(id) => {
                    assert!(
                        snode_waiters.insert(id, conn).is_none(),
                        "duplicate AsyncSnodeOpId {id}"
                    );
                    pending_ops.insert(conn, PendingOp::Snode(id));
                    return true;
                }
                Err(err) => {
                    step = gw_fibers.resume_external(
                        driver,
                        conn,
                        GwRes::Snode(AsyncSnodeOutcome::Error(err)),
                        split_op,
                    );
                }
            },
            FiberStep::WaitingExternal(GwOp::Tcp(_)) => unreachable!("split_op handles TcpStreamOp"),
        }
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
fn shared_lane_full_http_db_snode_gateway_live() {
    let (tmp_dir, cnode, map, snodes, prot) = setup_storage_cluster("full");
    let mut dbnode = start_dbnode(&tmp_dir.0);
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
        // ONE shared io_uring Ring (DOMAIN_TCP + DOMAIN_NETWORK) and ONE TcpStreamDriver.
        let ring = Arc::new(Ring::new(256, 1024).expect("create ring"));
        let mut driver = TcpStreamDriver::on_ring(Arc::clone(&ring));
        let mut snode = Some(AsyncSnodeClient::from_map_on_ring(map, Arc::clone(&ring)));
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
                if req.path == "/admin/health" {
                    HttpResponseData::text(200, "OK", b"ok\n".to_vec())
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
                    group_name: OBJECT_TABLE_GROUP.to_string(),
                    ddl_sql: "CREATE TABLE objects (k TEXT PRIMARY KEY, chunk_id TEXT, size_bytes INTEGER)".to_string(),
                    request_id: 0,
                },
            },
            now_ms(),
        );
        let mut sync_id: Option<DbOpId> = None;

        let mut gw_fibers: TcpFiberTable<GwOp, GwRes> = TcpFiberTable::new();
        let mut db_waiters: HashMap<DbOpId, TcpConnId> = HashMap::new();
        let mut snode_waiters: HashMap<AsyncSnodeOpId, TcpConnId> = HashMap::new();
        let mut pending_ops: HashMap<TcpConnId, PendingOp> = HashMap::new();
        let mut tcp_events = Vec::new();
        let mut db_done = Vec::<DbCompletion>::new();
        let mut snode_done = Vec::<AsyncSnodeCompletion>::new();

        while !stop_c.load(Ordering::Acquire) {
            let ts = now_ms();
            let mut snode_dirty = false;
            let _ = ring.reap_and_park();
            tcp_events.clear();
            driver.poll_into(&mut tcp_events);
            admin.dispatch_events(&mut driver, &tcp_events);
            db.dispatch_events_and_actions(&mut driver, &tcp_events, ts);

            let snode_ref = snode.as_mut().expect("snode live");
            for ev in &tcp_events {
                if ev.owner() != OWNER_GATEWAY {
                    continue;
                }
                match *ev {
                    TcpEvent::Accepted { conn, .. } => {
                        let fiber = GenericFiber::spawn(move |api| {
                            serve_http_conn(
                                api,
                                MAX_OBJECT_BYTES,
                                GwOp::Tcp,
                                unwrap_io,
                                |api, head, body| {
                                    handle_object_request(
                                        api,
                                        &head.method,
                                        &head.path,
                                        body,
                                        1,
                                        prot,
                                    )
                                },
                            );
                        });
                        let step = gw_fibers.start(&mut driver, conn, fiber, split_op);
                        snode_dirty |= record_step(
                            conn,
                            step,
                            ts,
                            &mut driver,
                            &mut gw_fibers,
                            &mut db,
                            snode_ref,
                            &mut db_waiters,
                            &mut snode_waiters,
                            &mut pending_ops,
                        );
                    }
                    TcpEvent::RawOpDone { conn, result, .. } => {
                        let step =
                            gw_fibers.resume_io(&mut driver, conn, GwRes::Io(result), split_op);
                        snode_dirty |= record_step(
                            conn,
                            step,
                            ts,
                            &mut driver,
                            &mut gw_fibers,
                            &mut db,
                            snode_ref,
                            &mut db_waiters,
                            &mut snode_waiters,
                            &mut pending_ops,
                        );
                    }
                    TcpEvent::Closed { conn, .. } => {
                        gw_fibers.on_closed(conn);
                        clear_pending(conn, &mut pending_ops, &mut db_waiters, &mut snode_waiters);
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
                    snode_dirty |= record_step(
                        conn,
                        step,
                        ts,
                        &mut driver,
                        &mut gw_fibers,
                        &mut db,
                        snode_ref,
                        &mut db_waiters,
                        &mut snode_waiters,
                        &mut pending_ops,
                    );
                }
            }

            snode_ref.poll_into(ts, &mut snode_done);
            for c in snode_done.drain(..) {
                if let Some(conn) = snode_waiters.remove(&c.op_id) {
                    pending_ops.remove(&conn);
                    let step = gw_fibers.resume_external(
                        &mut driver,
                        conn,
                        GwRes::Snode(c.outcome),
                        split_op,
                    );
                    snode_dirty |= record_step(
                        conn,
                        step,
                        ts,
                        &mut driver,
                        &mut gw_fibers,
                        &mut db,
                        snode_ref,
                        &mut db_waiters,
                        &mut snode_waiters,
                        &mut pending_ops,
                    );
                }
            }

            db.flush_actions(&mut driver, ts);
            if snode_dirty {
                snode_ref.poll_into(ts, &mut snode_done);
            }
            if snode_done.is_empty() {
                ring.wait_if_idle(1, 2_000).expect("ring wait");
            } else {
                ring.submit().expect("ring submit");
            }
        }

        // Drop `snode` (canceling its DOMAIN_NETWORK SQEs) before draining TCP.
        drop(snode.take());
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
        assert!(!lane.is_finished(), "full gateway lane exited during bootstrap");
        assert!(now_ms() < deadline, "full gateway bootstrap timed out");
        thread::sleep(Duration::from_millis(10));
    }

    // Admin health check on the shared TcpStreamDriver.
    let (st, body) = http_one_shot(admin_addr, "GET", "/admin/health", &[]);
    assert_eq!(st, 200);
    assert_eq!(body, b"ok\n");

    // Full object lifecycle over keep-alive with a 16 KiB payload (exercises streaming).
    let payload: Vec<u8> = (0..16_384).map(|i| (i % 251) as u8).collect();
    let mut ka = TcpStream::connect(gw_addr).expect("connect keep-alive");
    ka.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let (st, _) = http_exchange(&mut ka, "PUT", "/objects/model-weights", &payload, true);
    assert_eq!(st, 200);
    let (st, got) = http_exchange(&mut ka, "GET", "/objects/model-weights", &[], true);
    assert_eq!(st, 200);
    assert_eq!(got, payload);
    let (st, _) = http_exchange(&mut ka, "DELETE", "/objects/model-weights", &[], true);
    assert_eq!(st, 200);
    let (st, _) = http_exchange(&mut ka, "GET", "/objects/model-weights", &[], false);
    assert_eq!(st, 404);

    // Concurrent object PUT + GET interleaved with admin health checks.
    let workers: Vec<_> = (0..4)
        .map(|i| {
            thread::spawn(move || {
                let path = format!("/objects/blob-{i}");
                let data = format!("object-payload-{i}").into_bytes();
                let (st, _) = http_one_shot(gw_addr, "PUT", &path, &data);
                assert_eq!(st, 200);
                let (st, got) = http_one_shot(gw_addr, "GET", &path, &[]);
                assert_eq!(st, 200);
                assert_eq!(got, data);
                let (st, _) = http_one_shot(admin_addr, "GET", "/admin/health", &[]);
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
    drop(snodes);
    cnode.stop();
}
