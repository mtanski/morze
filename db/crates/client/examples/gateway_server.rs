//! Single-lane, zero-lock, zero-Tokio, zero-`unsafe` HTTP Object + Metadata
//! Gateway example.
//!
//! Expects table group `objects` to exist beforehand:
//!   CREATE TABLE objects (k TEXT PRIMARY KEY, chunk_id TEXT, size_bytes INTEGER)
//!
//! Demonstrates composing all Morze reactor building blocks on ONE shared
//! `Arc<laneio::Ring>` and ONE shared `laneio::stream::TcpStreamDriver`:
//!
//! 1. `laneio::Ring::reap_and_park()` + `wait_if_idle()` harvest `DOMAIN_TCP`
//!    and `DOMAIN_NETWORK` completions (preserving `cqe.flags()`) in one loop.
//! 2. `laneio::stream::TcpFiberTable` drives multi-domain connection fibers
//!    with automatic in-flight quarantine on unwind/drop.
//! 3. `morze_http::fiber_server::serve_http_conn` serves `PUT`/`GET`/`DELETE`
//!    `/objects/<key>`, suspending across `FiberSnodeHandle` and `FiberDbHandle`.
//! 4. `morze_http::fiber_server::FiberHttpServer::with_external_driver` serves
//!    `GET /admin/health` on a second listener sharing the same driver.
//! 5. `morzedb_client::DbReactorClient::with_external_driver` executes outbound
//!    `dbnode` TCP RPCs over the same driver.
//!
//! Usage:
//!   gateway_server --listen 127.0.0.1:8080 --admin 127.0.0.1:8081 \
//!     --db-addr 127.0.0.1:7001 --cnode-anchor /path/to/anchor.json --pool-id 1

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use laneio::stream::{
    FiberStep, ListenerConfig, TcpConnId, TcpEvent, TcpFiberTable, TcpOwnerTag, TcpStreamDriver,
    TcpStreamOp,
};
use laneio::Ring;
use morze_cnode_proto::{Anchor, ProtectionSpec};
use morze_http::fiber_server::{serve_http_conn, FiberHttpConfig, FiberHttpServer};
use morze_http::server::HttpResponseData;
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, FiberSnodeHandle,
    SnodeFiberOp,
};
use morzedb_client::sansio::{DbCompletion, DbCoreConfig, DbOp, DbOpId};
use morzedb_client::{DbFiberOutcome, DbReactorClient, FiberDbHandle, MorzeDbError};
use morzedb_proto::SqlValue;
use reactor::{GenericFiber, GenericFiberApi};

const OWNER_GATEWAY: TcpOwnerTag = TcpOwnerTag(0x4757_0001);
const OWNER_ADMIN: TcpOwnerTag = TcpOwnerTag(0x4144_4D4E);
const OWNER_DB: TcpOwnerTag = TcpOwnerTag(0x4442_0001);
const MAX_OBJECT_BYTES: usize = 1024 * 1024;
const MAX_GATEWAY_CONNS: usize = 256;
const OBJECT_TABLE_GROUP: &str = "objects";

enum GatewayOp {
    Tcp(TcpStreamOp),
    Db(DbOp),
    Snode(SnodeFiberOp),
}

enum GatewayRes {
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
fn split_op(op: GatewayOp) -> Result<TcpStreamOp, GatewayOp> {
    match op {
        GatewayOp::Tcp(t) => Ok(t),
        other => Err(other),
    }
}

fn unwrap_io(res: GatewayRes) -> i32 {
    match res {
        GatewayRes::Io(n) => n,
        _ => -libc::EIO,
    }
}

fn unwrap_db(res: GatewayRes) -> DbFiberOutcome {
    match res {
        GatewayRes::Db(out) => out,
        _ => Err(MorzeDbError::Cluster(
            "unexpected fiber result for db op".to_string(),
        )),
    }
}

fn unwrap_snode(res: GatewayRes) -> AsyncSnodeOutcome {
    match res {
        GatewayRes::Snode(out) => out,
        _ => AsyncSnodeOutcome::Error(morze_snode_client::SnodeClientError::UnexpectedReply(
            "expected snode outcome",
        )),
    }
}

fn lookup_chunk_id(
    api: &mut GenericFiberApi<'_, GatewayOp, GatewayRes>,
    key: &str,
) -> Result<Option<u128>, HttpResponseData> {
    let mut db = FiberDbHandle::new(api, GatewayOp::Db, unwrap_db);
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
    api: &mut GenericFiberApi<'_, GatewayOp, GatewayRes>,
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
            let mut snode = FiberSnodeHandle::new(api, GatewayOp::Snode, unwrap_snode);
            if let Err(err) = snode.put(pool_id, chunk_id, body.to_vec(), prot) {
                return HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes());
            }
            let mut db = FiberDbHandle::new(api, GatewayOp::Db, unwrap_db);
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
            let mut snode = FiberSnodeHandle::new(api, GatewayOp::Snode, unwrap_snode);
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
            let mut db = FiberDbHandle::new(api, GatewayOp::Db, unwrap_db);
            if let Err(err) = db.exec(
                OBJECT_TABLE_GROUP,
                pk,
                "DELETE FROM objects WHERE k = ?1",
                vec![SqlValue::Text(key.to_string())],
            ) {
                return HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes());
            }
            let mut snode = FiberSnodeHandle::new(api, GatewayOp::Snode, unwrap_snode);
            match snode.delete(pool_id, stored_chunk, prot) {
                Ok(_) => HttpResponseData::text(200, "OK", b"deleted\n".to_vec()),
                Err(err) => HttpResponseData::text(502, "Bad Gateway", err.to_string().into_bytes()),
            }
        }
        _ => HttpResponseData::text(405, "Method Not Allowed", b"unsupported method\n".to_vec()),
    }
}

struct Args {
    listen: SocketAddr,
    admin: SocketAddr,
    db_addr: String,
    anchor_path: String,
    pool_id: u32,
}

fn parse_args() -> Result<Args, String> {
    let mut listen = None;
    let mut admin = None;
    let mut db_addr = None;
    let mut anchor_path = None;
    let mut pool_id = 1u32;

    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let (flag, inline_val) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v.to_string())),
            None => (arg.as_str(), None),
        };
        let mut next_val = |name: &str| -> Result<String, String> {
            match inline_val.clone() {
                Some(v) => Ok(v),
                None => it.next().ok_or_else(|| format!("missing value for {name}")),
            }
        };
        match flag {
            "--help" | "-h" => return Err(String::new()),
            "--listen" => {
                let raw = next_val("--listen")?;
                listen = Some(raw.parse().map_err(|e| format!("invalid --listen '{raw}': {e}"))?);
            }
            "--admin" => {
                let raw = next_val("--admin")?;
                admin = Some(raw.parse().map_err(|e| format!("invalid --admin '{raw}': {e}"))?);
            }
            "--db-addr" => db_addr = Some(next_val("--db-addr")?),
            "--cnode-anchor" => anchor_path = Some(next_val("--cnode-anchor")?),
            "--pool-id" => {
                let raw = next_val("--pool-id")?;
                pool_id = raw.parse().map_err(|e| format!("invalid --pool-id '{raw}': {e}"))?;
            }
            other => return Err(format!("unknown flag: {other}")),
        }
    }
    Ok(Args {
        listen: listen.ok_or_else(|| "missing --listen".to_string())?,
        admin: admin.ok_or_else(|| "missing --admin".to_string())?,
        db_addr: db_addr.ok_or_else(|| "missing --db-addr".to_string())?,
        anchor_path: anchor_path.ok_or_else(|| "missing --cnode-anchor".to_string())?,
        pool_id,
    })
}

#[allow(clippy::too_many_arguments)]
fn record_step(
    conn: TcpConnId,
    mut step: FiberStep<GatewayOp>,
    ts: u64,
    driver: &mut TcpStreamDriver,
    gw_fibers: &mut TcpFiberTable<GatewayOp, GatewayRes>,
    db: &mut DbReactorClient,
    snode: &mut AsyncSnodeClient,
    db_waiters: &mut HashMap<DbOpId, TcpConnId>,
    snode_waiters: &mut HashMap<AsyncSnodeOpId, TcpConnId>,
    pending_ops: &mut HashMap<TcpConnId, PendingOp>,
) -> bool {
    loop {
        match step {
            FiberStep::WaitingTcp | FiberStep::Closed => return false,
            FiberStep::WaitingExternal(GatewayOp::Db(op)) => {
                let id = db.submit(op, ts);
                assert!(db_waiters.insert(id, conn).is_none(), "duplicate DbOpId {id}");
                pending_ops.insert(conn, PendingOp::Db(id));
                return false;
            }
            FiberStep::WaitingExternal(GatewayOp::Snode(op)) => match op.submit_to(snode, ts) {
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
                        GatewayRes::Snode(AsyncSnodeOutcome::Error(err)),
                        split_op,
                    );
                }
            },
            FiberStep::WaitingExternal(GatewayOp::Tcp(_)) => {
                unreachable!("split_op handles TcpStreamOp")
            }
        }
    }
}

fn clear_pending_op(
    conn: TcpConnId,
    pending_ops: &mut HashMap<TcpConnId, PendingOp>,
    db_waiters: &mut HashMap<DbOpId, TcpConnId>,
    snode_waiters: &mut HashMap<AsyncSnodeOpId, TcpConnId>,
) {
    if let Some(pending) = pending_ops.remove(&conn) {
        match pending {
            PendingOp::Db(id) => {
                db_waiters.remove(&id);
            }
            PendingOp::Snode(id) => {
                snode_waiters.remove(&id);
            }
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = match parse_args() {
        Ok(args) => args,
        Err(msg) => {
            if !msg.is_empty() {
                eprintln!("{msg}");
            }
            eprintln!(
                "Usage: gateway_server --listen <ip:port> --admin <ip:port> --db-addr <ip:port> --cnode-anchor <path> [--pool-id N]"
            );
            std::process::exit(2);
        }
    };

    let anchor = Anchor::load(std::path::Path::new(&args.anchor_path))?;
    let mut cnode = morze_cnode_client::CnodeClient::from_anchor(&anchor)?;
    let map = cnode.get_map(0)?;
    let prot = map
        .pools
        .get(&args.pool_id)
        .ok_or_else(|| format!("pool {} not found in cluster map", args.pool_id))?
        .policy
        .default_protection;

    // ONE shared io_uring Ring + ONE shared TcpStreamDriver for the entire lane.
    let ring = Arc::new(Ring::new(256, 1024)?);
    let mut driver = TcpStreamDriver::on_ring(Arc::clone(&ring));
    let mut snode = AsyncSnodeClient::from_map_on_ring(map, Arc::clone(&ring));
    let mut db = DbReactorClient::with_external_driver(
        DbCoreConfig {
            anchor_addrs: vec![args.db_addr],
            request_timeout: Duration::from_secs(5),
            ..DbCoreConfig::default()
        },
        OWNER_DB,
    );

    let gw_listener = TcpListener::bind(args.listen)?;
    let _gw_lid = driver.add_listener(
        gw_listener.into(),
        ListenerConfig {
            tcp_nodelay: true,
            owner: OWNER_GATEWAY,
            ..ListenerConfig::default()
        },
    );

    let admin_listener = TcpListener::bind(args.admin)?;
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

    let mut gw_fibers: TcpFiberTable<GatewayOp, GatewayRes> = TcpFiberTable::new();
    let mut db_waiters: HashMap<DbOpId, TcpConnId> = HashMap::new();
    let mut snode_waiters: HashMap<AsyncSnodeOpId, TcpConnId> = HashMap::new();
    let mut pending_ops: HashMap<TcpConnId, PendingOp> = HashMap::new();
    let mut tcp_events: Vec<TcpEvent> = Vec::new();
    let mut db_done: Vec<DbCompletion> = Vec::new();
    let mut snode_done: Vec<AsyncSnodeCompletion> = Vec::new();

    println!(
        "gateway listening on {} (admin {}), pool_id={}",
        args.listen, args.admin, args.pool_id
    );

    loop {
        let ts = now_ms();
        let mut snode_dirty = false;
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
                    if gw_fibers.len() >= MAX_GATEWAY_CONNS {
                        driver.close(conn);
                        continue;
                    }
                    let pool_id = args.pool_id;
                    let fiber = GenericFiber::spawn(move |api| {
                        serve_http_conn(
                            api,
                            MAX_OBJECT_BYTES,
                            GatewayOp::Tcp,
                            unwrap_io,
                            |api, head, body| {
                                handle_object_request(
                                    api,
                                    &head.method,
                                    &head.path,
                                    body,
                                    pool_id,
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
                        &mut snode,
                        &mut db_waiters,
                        &mut snode_waiters,
                        &mut pending_ops,
                    );
                }
                TcpEvent::RawOpDone { conn, result, .. } => {
                    let step = gw_fibers.resume_io(&mut driver, conn, GatewayRes::Io(result), split_op);
                    snode_dirty |= record_step(
                        conn,
                        step,
                        ts,
                        &mut driver,
                        &mut gw_fibers,
                        &mut db,
                        &mut snode,
                        &mut db_waiters,
                        &mut snode_waiters,
                        &mut pending_ops,
                    );
                }
                TcpEvent::Closed { conn, .. } => {
                    gw_fibers.on_closed(conn);
                    clear_pending_op(conn, &mut pending_ops, &mut db_waiters, &mut snode_waiters);
                }
                _ => {}
            }
        }

        db_done.clear();
        db.poll_completions_into(&mut db_done);
        for c in db_done.drain(..) {
            if let Some(conn) = db_waiters.remove(&c.op_id) {
                pending_ops.remove(&conn);
                let step =
                    gw_fibers.resume_external(&mut driver, conn, GatewayRes::Db(c.result), split_op);
                snode_dirty |= record_step(
                    conn,
                    step,
                    ts,
                    &mut driver,
                    &mut gw_fibers,
                    &mut db,
                    &mut snode,
                    &mut db_waiters,
                    &mut snode_waiters,
                    &mut pending_ops,
                );
            }
        }

        snode.poll_into(ts, &mut snode_done);
        for c in snode_done.drain(..) {
            if let Some(conn) = snode_waiters.remove(&c.op_id) {
                pending_ops.remove(&conn);
                let step = gw_fibers.resume_external(
                    &mut driver,
                    conn,
                    GatewayRes::Snode(c.outcome),
                    split_op,
                );
                snode_dirty |= record_step(
                    conn,
                    step,
                    ts,
                    &mut driver,
                    &mut gw_fibers,
                    &mut db,
                    &mut snode,
                    &mut db_waiters,
                    &mut snode_waiters,
                    &mut pending_ops,
                );
            }
        }

        db.flush_actions(&mut driver, ts);
        if snode_dirty {
            snode.poll_into(ts, &mut snode_done);
        }
        if snode_done.is_empty() {
            ring.wait_if_idle(1, 2_000)?;
        } else {
            ring.submit()?;
        }
    }
}
