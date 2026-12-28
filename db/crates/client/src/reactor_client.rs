//! Morze reactor adapter for `morzedb-client` built on [`laneio::stream::TcpStreamDriver`]
//! and `reactor::GenericFiber`.
//!
//! Zero `unsafe`, zero `Mutex`/`RwLock` on the hot path, zero Tokio dependency,
//! and zero per-recv `Vec` allocation (reads directly from `TcpStreamDriver::recv_slice`).

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use laneio::stream::{ConnConfig, TcpConnId, TcpEvent, TcpOwnerTag, TcpStreamDriver};
use laneio::Ring;
use morzedb_proto::{RpcRequest, RpcResponse, SqlRow, SqlValue};
use reactor::fiber::{GenericFiber, GenericFiberApi, GenericFiberStatus};

use crate::error::MorzeDbError;
use crate::sansio::{
    ClientAction, ClientEvent, DbClientCore, DbCompletion, DbCoreConfig, DbOp, DbOpId,
};

const DEFAULT_RING_SQ: u32 = 256;
const DEFAULT_RING_CQ: u32 = 512;
const RECV_BUF_LEN: usize = 64 * 1024;
/// Default [`TcpOwnerTag`] used when driving `DbReactorClient` on a shared
/// [`TcpStreamDriver`].
pub const DB_CLIENT_OWNER_TAG: TcpOwnerTag = TcpOwnerTag(0x4D44_4243);

/// Non-blocking `io_uring` driver over [`DbClientCore`] backed by
/// [`TcpStreamDriver`].
///
/// Can either own a standalone [`TcpStreamDriver`] (`new`), attach to a lane
/// [`Ring`] (`on_ring`), or share an existing [`TcpStreamDriver`] alongside
/// other subsystems (HTTP servers, RPC servers, etc.) via
/// [`DbReactorClient::dispatch_events_and_actions`].
pub struct DbReactorClient {
    core: DbClientCore,
    driver: Option<TcpStreamDriver>,
    owner: TcpOwnerTag,
    core_to_tcp: HashMap<u64, TcpConnId>,
    tcp_to_core: HashMap<TcpConnId, u64>,
    /// Sends waiting for the prior `SendDone` CQE on a reused idle connection
    /// (prevents spurious `WouldBlock` when `Recv` completes before `Send` CQE).
    deferred_sends: HashMap<TcpConnId, Vec<u8>>,
    actions_scratch: Vec<ClientAction>,
    events_scratch: Vec<TcpEvent>,
}

impl DbReactorClient {
    /// Create a standalone `DbReactorClient` with its own `io_uring` ring.
    pub fn new(config: DbCoreConfig) -> io::Result<Self> {
        let driver = TcpStreamDriver::new(DEFAULT_RING_SQ, DEFAULT_RING_CQ)?;
        Ok(Self {
            core: DbClientCore::new(config),
            driver: Some(driver),
            owner: DB_CLIENT_OWNER_TAG,
            core_to_tcp: HashMap::new(),
            tcp_to_core: HashMap::new(),
            deferred_sends: HashMap::new(),
            actions_scratch: Vec::new(),
            events_scratch: Vec::new(),
        })
    }

    /// Attach a `DbReactorClient` to an existing lane [`Ring`].
    ///
    /// The caller's lane loop is responsible for calling `Ring::wait` and
    /// parking `DOMAIN_TCP` CQEs for this ring.
    pub fn on_ring(ring: Arc<Ring>, config: DbCoreConfig) -> Self {
        Self {
            core: DbClientCore::new(config),
            driver: Some(TcpStreamDriver::on_ring(ring)),
            owner: DB_CLIENT_OWNER_TAG,
            core_to_tcp: HashMap::new(),
            tcp_to_core: HashMap::new(),
            deferred_sends: HashMap::new(),
            actions_scratch: Vec::new(),
            events_scratch: Vec::new(),
        }
    }

    /// Create a `DbReactorClient` that borrows an externally owned
    /// [`TcpStreamDriver`] (shared with HTTP/RPC listeners on the same lane
    /// ring) tagged with `owner`.
    pub fn with_external_driver(config: DbCoreConfig, owner: TcpOwnerTag) -> Self {
        Self {
            core: DbClientCore::new(config),
            driver: None,
            owner,
            core_to_tcp: HashMap::new(),
            tcp_to_core: HashMap::new(),
            deferred_sends: HashMap::new(),
            actions_scratch: Vec::new(),
            events_scratch: Vec::new(),
        }
    }

    /// Close all connections registered with an externally owned
    /// [`TcpStreamDriver`] and clear internal connection maps.
    pub fn close_all(&mut self, driver: &mut TcpStreamDriver) {
        self.deferred_sends.clear();
        for (_, tcp_id) in self.core_to_tcp.drain() {
            driver.close(tcp_id);
        }
        self.tcp_to_core.clear();
    }

    /// Return the [`TcpOwnerTag`] stamped on this client's connections.
    #[inline]
    pub fn owner_tag(&self) -> TcpOwnerTag {
        self.owner
    }

    /// Borrow the underlying [`DbClientCore`].
    pub fn core(&self) -> &DbClientCore {
        &self.core
    }

    /// Mutably borrow the underlying [`DbClientCore`].
    pub fn core_mut(&mut self) -> &mut DbClientCore {
        &mut self.core
    }

    /// Borrow the owned [`Ring`], if this client owns a [`TcpStreamDriver`].
    pub fn ring(&self) -> Option<&Arc<Ring>> {
        self.driver.as_ref().map(TcpStreamDriver::ring)
    }

    /// Borrow the owned [`TcpStreamDriver`], if present.
    pub fn driver(&self) -> Option<&TcpStreamDriver> {
        self.driver.as_ref()
    }

    /// Mutably borrow the owned [`TcpStreamDriver`], if present.
    pub fn driver_mut(&mut self) -> Option<&mut TcpStreamDriver> {
        self.driver.as_mut()
    }

    /// Submit a database RPC operation.
    pub fn submit(&mut self, op: DbOp, now_ms: u64) -> DbOpId {
        self.core.submit(op, now_ms)
    }

    /// Earliest deadline (`now_ms`) needed for retry backoff or request timeout.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.core.next_deadline_ms()
    }

    /// Returns `true` if any operation or connection I/O is still pending.
    pub fn has_pending(&self) -> bool {
        self.core.has_pending()
            || self
                .driver
                .as_ref()
                .is_some_and(TcpStreamDriver::has_pending)
    }

    /// Drain terminal completions into `out` without allocating.
    pub fn poll_completions_into(&mut self, out: &mut Vec<DbCompletion>) {
        self.core.poll_completions(out);
    }

    /// Run one non-blocking reactor step using the internally owned
    /// [`TcpStreamDriver`].
    ///
    /// Returns the number of TCP CQEs processed.
    pub fn drive_once(&mut self, now_ms: u64) -> usize {
        let Some(mut driver) = self.driver.take() else {
            return 0;
        };
        let processed = self.drive_with_driver(&mut driver, now_ms);
        self.driver = Some(driver);
        processed
    }

    /// Run one non-blocking step as the sole consumer of `driver`.
    ///
    /// For shared drivers serving multiple owners, poll `driver.poll_into(&mut events)`
    /// once per round and pass `&events` to [`Self::dispatch_events_and_actions`]
    /// for each owner instead of calling this method.
    pub fn drive_with_driver(&mut self, driver: &mut TcpStreamDriver, now_ms: u64) -> usize {
        let mut events = std::mem::take(&mut self.events_scratch);
        events.clear();
        let processed = driver.poll_into(&mut events);
        self.dispatch_events_and_actions(driver, &events, now_ms);
        events.clear();
        self.events_scratch = events;
        let _ = driver.submit_if_queued();
        processed
    }

    /// Feed a batch of [`TcpEvent`]s (filtering to [`Self::owner_tag`]) and
    /// flush all resulting [`ClientAction`]s onto `driver`.
    pub fn dispatch_events_and_actions(
        &mut self,
        driver: &mut TcpStreamDriver,
        events: &[TcpEvent],
        now_ms: u64,
    ) {
        for ev in events {
            if ev.owner() != self.owner {
                continue;
            }
            self.handle_tcp_event(driver, ev, now_ms);
        }

        self.flush_actions(driver, now_ms);
    }

    /// Flush all pending [`ClientAction`]s produced by [`Self::submit`] or
    /// prior event handling onto `driver`.
    ///
    /// Useful in shared-driver lane loops that submit DB ops from fibers after
    /// calling [`Self::dispatch_events_and_actions`] and want SQEs queued
    /// before blocking on `Ring::wait`.
    pub fn flush_actions(&mut self, driver: &mut TcpStreamDriver, now_ms: u64) {
        let mut actions = std::mem::take(&mut self.actions_scratch);
        actions.clear();
        self.core.poll_actions(now_ms, &mut actions);
        for action in actions.drain(..) {
            self.apply_action(driver, action, now_ms);
        }
        self.actions_scratch = actions;
    }

    /// Block briefly waiting for completions on the owned ring (up to
    /// `timeout_us`). For standalone callers outside a shared lane loop.
    pub fn wait_once(&mut self, timeout_us: u64) -> io::Result<()> {
        match self.driver.as_mut() {
            Some(driver) => driver.wait_once(timeout_us),
            None => Ok(()),
        }
    }

    fn handle_tcp_event(
        &mut self,
        driver: &mut TcpStreamDriver,
        ev: &TcpEvent,
        now_ms: u64,
    ) {
        match ev {
            TcpEvent::Connected { conn, .. } => {
                let Some(&core_id) = self.tcp_to_core.get(conn) else {
                    return;
                };
                self.core
                    .handle_event(ClientEvent::Connected { conn_id: core_id }, now_ms);
                if self.core.is_conn_open(core_id) {
                    if let Err(err) = driver.arm_recv(*conn) {
                        self.remove_conn_mapping(core_id, *conn);
                        driver.close(*conn);
                        self.core.handle_event(
                            ClientEvent::Closed {
                                conn_id: core_id,
                                reason: err.to_string(),
                            },
                            now_ms,
                        );
                    }
                }
            }
            TcpEvent::ConnectFailed { conn, err, .. } => {
                let Some(core_id) = self.tcp_to_core.remove(conn) else {
                    return;
                };
                self.core_to_tcp.remove(&core_id);
                self.deferred_sends.remove(conn);
                self.core.handle_event(
                    ClientEvent::ConnectFailed {
                        conn_id: core_id,
                        reason: err.to_string(),
                    },
                    now_ms,
                );
            }
            TcpEvent::SendDone { conn, .. } => {
                if let Some(bytes) = self.deferred_sends.remove(conn) {
                    if let Some(&core_id) = self.tcp_to_core.get(conn) {
                        if !self.core.is_conn_open(core_id) {
                            return;
                        }
                        if let Err(err) = driver.send_all(*conn, bytes) {
                            self.remove_conn_mapping(core_id, *conn);
                            driver.close(*conn);
                            self.core.handle_event(
                                ClientEvent::SendFailed {
                                    conn_id: core_id,
                                    reason: err.to_string(),
                                },
                                now_ms,
                            );
                        }
                    }
                }
            }
            TcpEvent::Accepted { .. }
            | TcpEvent::AcceptError { .. }
            | TcpEvent::RawOpDone { .. } => {}
            TcpEvent::SendFailed { conn, err, .. } => {
                let Some(core_id) = self.tcp_to_core.remove(conn) else {
                    return;
                };
                self.core_to_tcp.remove(&core_id);
                self.deferred_sends.remove(conn);
                driver.close(*conn);
                self.core.handle_event(
                    ClientEvent::SendFailed {
                        conn_id: core_id,
                        reason: err.to_string(),
                    },
                    now_ms,
                );
            }
            TcpEvent::Recv { conn, len, .. } => {
                let Some(&core_id) = self.tcp_to_core.get(conn) else {
                    return;
                };
                if let Some(slice) = driver.recv_slice(*conn, *len) {
                    self.core.handle_recv_slice(core_id, slice, now_ms);
                }
                if self.core.is_conn_open(core_id) && self.tcp_to_core.contains_key(conn) {
                    if let Err(err) = driver.arm_recv(*conn) {
                        self.remove_conn_mapping(core_id, *conn);
                        driver.close(*conn);
                        self.core.handle_event(
                            ClientEvent::Closed {
                                conn_id: core_id,
                                reason: err.to_string(),
                            },
                            now_ms,
                        );
                    }
                }
            }
            TcpEvent::Closed { conn, err, .. } => {
                let Some(core_id) = self.tcp_to_core.remove(conn) else {
                    return;
                };
                self.core_to_tcp.remove(&core_id);
                self.deferred_sends.remove(conn);
                let reason = err
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "peer closed connection".to_string());
                self.core.handle_event(
                    ClientEvent::Closed {
                        conn_id: core_id,
                        reason,
                    },
                    now_ms,
                );
            }
        }
    }

    fn apply_action(
        &mut self,
        driver: &mut TcpStreamDriver,
        action: ClientAction,
        now_ms: u64,
    ) {
        match action {
            ClientAction::Connect { conn_id, addr, .. } => {
                let parsed = match parse_socket_addr(&addr) {
                    Ok(sa) => sa,
                    Err(err) => {
                        self.core.handle_event(
                            ClientEvent::ConnectFailed {
                                conn_id,
                                reason: err.to_string(),
                            },
                            now_ms,
                        );
                        return;
                    }
                };
                match driver.connect(
                    parsed,
                    ConnConfig {
                        recv_buf_len: RECV_BUF_LEN,
                        owner: self.owner,
                    },
                ) {
                    Ok(tcp_id) => {
                        self.core_to_tcp.insert(conn_id, tcp_id);
                        self.tcp_to_core.insert(tcp_id, conn_id);
                    }
                    Err(err) => {
                        self.core.handle_event(
                            ClientEvent::ConnectFailed {
                                conn_id,
                                reason: err.to_string(),
                            },
                            now_ms,
                        );
                    }
                }
            }
            ClientAction::Send { conn_id, bytes } => {
                let Some(&tcp_id) = self.core_to_tcp.get(&conn_id) else {
                    self.core.handle_event(
                        ClientEvent::SendFailed {
                            conn_id,
                            reason: "connection not found".to_string(),
                        },
                        now_ms,
                    );
                    return;
                };
                if !driver.can_send(tcp_id) && driver.conn_fd(tcp_id).is_some() {
                    // A reused connection received its reply before its prior
                    // Send CQE returned; flush on the upcoming SendDone.
                    if self.deferred_sends.insert(tcp_id, bytes).is_some() {
                        self.remove_conn_mapping(conn_id, tcp_id);
                        driver.close(tcp_id);
                        self.core.handle_event(
                            ClientEvent::SendFailed {
                                conn_id,
                                reason: "connection already has a deferred send".to_string(),
                            },
                            now_ms,
                        );
                    }
                    return;
                }
                if let Err(err) = driver.send_all(tcp_id, bytes) {
                    self.remove_conn_mapping(conn_id, tcp_id);
                    driver.close(tcp_id);
                    self.core.handle_event(
                        ClientEvent::SendFailed {
                            conn_id,
                            reason: err.to_string(),
                        },
                        now_ms,
                    );
                }
            }
            ClientAction::Close { conn_id } => {
                if let Some(tcp_id) = self.core_to_tcp.remove(&conn_id) {
                    self.tcp_to_core.remove(&tcp_id);
                    self.deferred_sends.remove(&tcp_id);
                    driver.close(tcp_id);
                }
            }
        }
    }

    fn remove_conn_mapping(&mut self, core_id: u64, tcp_id: TcpConnId) {
        self.core_to_tcp.remove(&core_id);
        self.tcp_to_core.remove(&tcp_id);
        self.deferred_sends.remove(&tcp_id);
    }
}

fn parse_socket_addr(addr: &str) -> io::Result<SocketAddr> {
    addr.parse::<SocketAddr>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "non-literal address '{addr}' rejected on reactor lane thread; resolve at startup"
            ),
        )
    })
}

/// Operation yielded by a stackful fiber running on [`DbFiberReactor`].
#[derive(Debug, Clone)]
pub enum DbFiberOp {
    Rpc(DbOp),
}

/// Result delivered back to a fiber running on [`DbFiberReactor`].
pub type DbFiberOutcome = Result<RpcResponse, MorzeDbError>;

/// Composable fiber handle for issuing `morzedb` RPCs from any
/// [`GenericFiberApi`] whose op/result types embed [`DbOp`] and
/// [`DbFiberOutcome`].
///
/// Mirrors `laneio::stream::FiberTcpStream`: use [`Self::direct`] for
/// [`DbFiberReactor`] fibers, or [`Self::new`] inside multi-domain fibers
/// (such as an HTTP gateway fiber issuing TCP, DB, and `snode` ops).
pub struct FiberDbHandle<'a, 'y, Op, Res, Wrap, Unwrap> {
    api: &'a mut GenericFiberApi<'y, Op, Res>,
    wrap: Wrap,
    unwrap: Unwrap,
}

impl<'a, 'y>
    FiberDbHandle<
        'a,
        'y,
        DbFiberOp,
        DbFiberOutcome,
        fn(DbOp) -> DbFiberOp,
        fn(DbFiberOutcome) -> DbFiberOutcome,
    >
{
    /// Construct a handle for fibers driven directly by [`DbFiberReactor`].
    #[inline]
    pub fn direct(api: &'a mut GenericFiberApi<'y, DbFiberOp, DbFiberOutcome>) -> Self {
        Self {
            api,
            wrap: DbFiberOp::Rpc,
            unwrap: std::convert::identity,
        }
    }
}

impl<'a, 'y, Op, Res, Wrap, Unwrap> FiberDbHandle<'a, 'y, Op, Res, Wrap, Unwrap>
where
    Wrap: FnMut(DbOp) -> Op,
    Unwrap: FnMut(Res) -> DbFiberOutcome,
{
    /// Construct a handle adapting [`DbOp`] / [`DbFiberOutcome`] into outer
    /// multi-domain fiber op/result enums.
    #[inline]
    pub fn new(api: &'a mut GenericFiberApi<'y, Op, Res>, wrap: Wrap, unwrap: Unwrap) -> Self {
        Self { api, wrap, unwrap }
    }

    /// Suspend the current fiber to execute an arbitrary [`DbOp`].
    pub fn rpc(&mut self, op: DbOp) -> DbFiberOutcome {
        let wrapped = (self.wrap)(op);
        let res = self.api.yield_op(wrapped);
        (self.unwrap)(res)
    }

    /// Suspend the current fiber to send a direct RPC to `(addr, owner_lane)`.
    pub fn direct_rpc(
        &mut self,
        addr: impl Into<String>,
        owner_lane: u16,
        req: RpcRequest,
    ) -> DbFiberOutcome {
        self.rpc(DbOp::Direct {
            addr: addr.into(),
            owner_lane,
            req,
        })
    }

    /// Suspend the current fiber to send a routed RPC to `(group, partition_key)`.
    pub fn routed(
        &mut self,
        group: impl Into<String>,
        partition_key: Vec<u8>,
        req: RpcRequest,
    ) -> DbFiberOutcome {
        self.rpc(DbOp::Routed {
            group: group.into(),
            partition_key,
            req,
        })
    }

    /// Suspend the current fiber to execute a `SyncRoutes` refresh.
    pub fn sync_routes(&mut self) -> DbFiberOutcome {
        self.rpc(DbOp::SyncRoutes)
    }

    /// Suspend the current fiber to execute a routed DML statement, letting
    /// [`crate::sansio::DbClientCore`] assign a unique non-zero `request_id`.
    /// Returns `rows_affected` on success.
    pub fn exec(
        &mut self,
        group: impl Into<String>,
        partition_key: Vec<u8>,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
    ) -> Result<u64, MorzeDbError> {
        match self.routed(
            group,
            partition_key,
            RpcRequest::Exec {
                shard_id: 0,
                route_epoch: 0,
                request_id: 0,
                sql: sql.into(),
                params,
            },
        )? {
            RpcResponse::Exec { rows_affected, .. } => Ok(rows_affected),
            other => Err(MorzeDbError::Cluster(format!(
                "expected Exec response, got {other:?}"
            ))),
        }
    }

    /// Suspend the current fiber to execute a routed SQL query and return its
    /// rows.
    pub fn query(
        &mut self,
        group: impl Into<String>,
        partition_key: Vec<u8>,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
        limit: u32,
    ) -> Result<Vec<SqlRow>, MorzeDbError> {
        match self.routed(
            group,
            partition_key,
            RpcRequest::Query {
                shard_id: 0,
                route_epoch: 0,
                sql: sql.into(),
                params,
                limit,
                cursor: Vec::new(),
            },
        )? {
            RpcResponse::Query { rows, .. } => Ok(rows),
            other => Err(MorzeDbError::Cluster(format!(
                "expected Query response, got {other:?}"
            ))),
        }
    }
}

/// Suspend the current fiber to execute an arbitrary [`DbOp`].
pub fn db_rpc(api: &mut GenericFiberApi<'_, DbFiberOp, DbFiberOutcome>, op: DbOp) -> DbFiberOutcome {
    FiberDbHandle::direct(api).rpc(op)
}

/// Suspend the current fiber to send a direct RPC to `(addr, owner_lane)`.
pub fn db_direct(
    api: &mut GenericFiberApi<'_, DbFiberOp, DbFiberOutcome>,
    addr: impl Into<String>,
    owner_lane: u16,
    req: RpcRequest,
) -> DbFiberOutcome {
    FiberDbHandle::direct(api).direct_rpc(addr, owner_lane, req)
}

/// Suspend the current fiber to send a routed RPC to `(group, partition_key)`.
pub fn db_routed(
    api: &mut GenericFiberApi<'_, DbFiberOp, DbFiberOutcome>,
    group: impl Into<String>,
    partition_key: Vec<u8>,
    req: RpcRequest,
) -> DbFiberOutcome {
    FiberDbHandle::direct(api).routed(group, partition_key, req)
}

/// Suspend the current fiber to execute a `SyncRoutes` refresh.
pub fn db_sync_routes(api: &mut GenericFiberApi<'_, DbFiberOp, DbFiberOutcome>) -> DbFiberOutcome {
    FiberDbHandle::direct(api).sync_routes()
}

struct ActiveFiber {
    fiber: GenericFiber<DbFiberOp, DbFiberOutcome, ()>,
    started: bool,
    waiting_op: Option<DbOpId>,
}

/// Stackful fiber reactor over [`DbReactorClient`], mirroring `SnodeFiberReactor`.
///
/// Finished fibers are removed immediately so long-running reactors do not
/// accumulate completed fiber state.
pub struct DbFiberReactor {
    client: DbReactorClient,
    next_fiber_id: u64,
    fibers: HashMap<u64, ActiveFiber>,
    op_to_fiber: HashMap<DbOpId, u64>,
    start_scratch: Vec<u64>,
    completions: Vec<DbCompletion>,
}

impl DbFiberReactor {
    /// Create a standalone `DbFiberReactor` with its own `io_uring` ring.
    pub fn new(config: DbCoreConfig) -> io::Result<Self> {
        Ok(Self {
            client: DbReactorClient::new(config)?,
            next_fiber_id: 1,
            fibers: HashMap::new(),
            op_to_fiber: HashMap::new(),
            start_scratch: Vec::new(),
            completions: Vec::new(),
        })
    }

    /// Attach a `DbFiberReactor` to an existing lane [`Ring`].
    pub fn on_ring(ring: Arc<Ring>, config: DbCoreConfig) -> Self {
        Self {
            client: DbReactorClient::on_ring(ring, config),
            next_fiber_id: 1,
            fibers: HashMap::new(),
            op_to_fiber: HashMap::new(),
            start_scratch: Vec::new(),
            completions: Vec::new(),
        }
    }

    /// Borrow the underlying [`DbReactorClient`].
    pub fn client(&self) -> &DbReactorClient {
        &self.client
    }

    /// Mutably borrow the underlying [`DbReactorClient`].
    pub fn client_mut(&mut self) -> &mut DbReactorClient {
        &mut self.client
    }

    /// Spawn a new fiber that will be driven on subsequent [`DbFiberReactor::step`] calls.
    pub fn spawn<F>(&mut self, body: F)
    where
        F: FnOnce(&mut GenericFiberApi<'_, DbFiberOp, DbFiberOutcome>) + 'static,
    {
        let id = self.next_fiber_id;
        self.next_fiber_id = self.next_fiber_id.wrapping_add(1).max(1);
        let fiber = GenericFiber::spawn(body);
        self.fibers.insert(
            id,
            ActiveFiber {
                fiber,
                started: false,
                waiting_op: None,
            },
        );
    }

    /// Returns `true` if any fiber has not yet finished.
    pub fn has_live_fibers(&self) -> bool {
        !self.fibers.is_empty()
    }

    /// Advance all runnable fibers, drive the underlying `io_uring` client
    /// once, and resume fibers whose RPCs completed.
    pub fn step(&mut self, now_ms: u64) -> usize {
        self.start_scratch.clear();
        for (&id, slot) in &self.fibers {
            if !slot.started {
                self.start_scratch.push(id);
            }
        }
        let mut s = 0;
        while s < self.start_scratch.len() {
            let fid = self.start_scratch[s];
            s += 1;
            let status = if let Some(slot) = self.fibers.get_mut(&fid) {
                slot.started = true;
                slot.fiber.start()
            } else {
                continue;
            };
            match status {
                GenericFiberStatus::Waiting(DbFiberOp::Rpc(op)) => {
                    let op_id = self.client.submit(op, now_ms);
                    if let Some(slot) = self.fibers.get_mut(&fid) {
                        slot.waiting_op = Some(op_id);
                    }
                    self.op_to_fiber.insert(op_id, fid);
                }
                GenericFiberStatus::Done(()) => {
                    self.fibers.remove(&fid);
                }
            }
        }

        let processed = self.client.drive_once(now_ms);
        self.completions.clear();
        self.client.poll_completions_into(&mut self.completions);

        let mut i = 0;
        while i < self.completions.len() {
            let done = std::mem::replace(
                &mut self.completions[i],
                DbCompletion {
                    op_id: 0,
                    result: Err(MorzeDbError::Cluster(String::new())),
                },
            );
            i += 1;
            if let Some(fid) = self.op_to_fiber.remove(&done.op_id) {
                let status = if let Some(slot) = self.fibers.get_mut(&fid) {
                    slot.waiting_op = None;
                    slot.fiber.resume(done.result)
                } else {
                    continue;
                };
                match status {
                    GenericFiberStatus::Waiting(DbFiberOp::Rpc(op)) => {
                        let next_op = self.client.submit(op, now_ms);
                        if let Some(slot) = self.fibers.get_mut(&fid) {
                            slot.waiting_op = Some(next_op);
                        }
                        self.op_to_fiber.insert(next_op, fid);
                    }
                    GenericFiberStatus::Done(()) => {
                        self.fibers.remove(&fid);
                    }
                }
            }
        }
        processed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_socket_addr_rejects_non_literal_hostnames() {
        let ok = parse_socket_addr("127.0.0.1:7001").expect("literal ipv4");
        assert_eq!(ok.port(), 7001);

        let ok6 = parse_socket_addr("[::1]:7002").expect("literal ipv6");
        assert_eq!(ok6.port(), 7002);

        let err = parse_socket_addr("localhost:7001").expect_err("hostname must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
}
