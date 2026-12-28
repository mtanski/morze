//! Pure sans-IO `morzedb` client state machine (`DbClientCore`).
//!
//! Single-owner, zero sockets, zero threads, zero `Mutex`/`RwLock`, zero
//! `SystemTime::now()` calls (the caller passes `now_ms: u64` everywhere).
//!
//! Because `dbnode`'s connection fiber processes one request-response per TCP
//! connection sequentially, `DbClientCore` tracks at most one active request
//! per `conn_id`, pools clean idle connections per `(addr, owner_lane)`, and
//! opens additional connections up to bounded pool limits for concurrent
//! in-flight operations.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use morzedb_proto::{
    decode_response, RequestEnvelope, RpcRequest, RpcResponse, MAX_ROUTES_PER_PAGE,
    PROTOCOL_VERSION,
};

use crate::error::MorzeDbError;
use crate::sansio::frame::{encode_frame_into, FrameDecoder};
use crate::sansio::router::RouteTable;

/// Opaque identifier returned by [`DbClientCore::submit`].
pub type DbOpId = u64;

/// Configuration for [`DbClientCore`].
#[derive(Clone)]
pub struct DbCoreConfig {
    pub anchor_addrs: Vec<String>,
    pub request_timeout: Duration,
    pub max_retries: usize,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub auth_token: Option<Vec<u8>>,
    pub max_idle_per_addr: usize,
    pub max_idle_per_host: usize,
    pub max_inflight_ops: usize,
}

impl std::fmt::Debug for DbCoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbCoreConfig")
            .field("anchor_addrs", &self.anchor_addrs)
            .field("request_timeout", &self.request_timeout)
            .field("max_retries", &self.max_retries)
            .field("initial_backoff", &self.initial_backoff)
            .field("max_backoff", &self.max_backoff)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("max_idle_per_addr", &self.max_idle_per_addr)
            .field("max_idle_per_host", &self.max_idle_per_host)
            .field("max_inflight_ops", &self.max_inflight_ops)
            .finish()
    }
}

impl From<&crate::client::ClientConfig> for DbCoreConfig {
    fn from(cfg: &crate::client::ClientConfig) -> Self {
        Self {
            anchor_addrs: cfg.anchor_addrs.clone(),
            request_timeout: cfg.request_timeout,
            max_retries: cfg.max_retries,
            initial_backoff: cfg.initial_backoff,
            max_backoff: cfg.max_backoff,
            auth_token: cfg.auth_token.clone(),
            ..Self::default()
        }
    }
}

impl Default for DbCoreConfig {
    fn default() -> Self {
        Self {
            anchor_addrs: Vec::new(),
            request_timeout: Duration::from_secs(5),
            max_retries: 4,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(500),
            auth_token: None,
            max_idle_per_addr: 8,
            max_idle_per_host: 32,
            max_inflight_ops: 4096,
        }
    }
}

/// Operation submitted to [`DbClientCore`].
#[derive(Debug, Clone)]
pub enum DbOp {
    /// Send a request directly to `(addr, owner_lane)` with retries on
    /// transient errors.
    Direct {
        addr: String,
        owner_lane: u16,
        req: RpcRequest,
    },
    /// Route a request to the owner of `(group, partition_key)`, automatically
    /// refreshing routes on misses or stale-epoch/not-owner redirects.
    Routed {
        group: String,
        partition_key: Vec<u8>,
        req: RpcRequest,
    },
    /// Route a request to a known `shard_id`, refreshing routes on misses or
    /// redirects.
    Shard { shard_id: u64, req: RpcRequest },
    /// Perform a full delta `SyncRoutes` against the configured anchor nodes.
    SyncRoutes,
}

/// Side-effect requested by [`DbClientCore::poll_actions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientAction {
    Connect {
        conn_id: u64,
        addr: String,
        owner_lane: u16,
    },
    Send {
        conn_id: u64,
        bytes: Vec<u8>,
    },
    Close {
        conn_id: u64,
    },
}

/// Transport event fed back into [`DbClientCore::handle_event`].
#[derive(Debug, Clone)]
pub enum ClientEvent {
    Connected { conn_id: u64 },
    ConnectFailed { conn_id: u64, reason: String },
    Recv { conn_id: u64, bytes: Vec<u8> },
    SendFailed { conn_id: u64, reason: String },
    Closed { conn_id: u64, reason: String },
}

/// Terminal completion produced by [`DbClientCore::poll_completions`].
#[derive(Debug)]
pub struct DbCompletion {
    pub op_id: DbOpId,
    pub result: Result<RpcResponse, MorzeDbError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnPhase {
    Connecting,
    Idle,
    Sending,
}

struct ConnState {
    addr: String,
    owner_lane: u16,
    phase: ConnPhase,
    active_op: Option<DbOpId>,
    decoder: FrameDecoder,
    pending_send: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
enum OpStage {
    WaitingRoute,
    WaitingRetry { ready_at_ms: u64 },
    WaitingConn { conn_id: u64, deadline_ms: u64 },
    InFlight { conn_id: u64, deadline_ms: u64 },
}

struct OpState {
    op_id: DbOpId,
    op: DbOp,
    attempt: usize,
    stage: OpStage,
    /// For `SyncRoutes` ops: pagination cursor and anchor index.
    sync_since: u64,
    sync_anchor_idx: usize,
    sync_anchors_tried: usize,
    /// True if this op was synthesized internally to satisfy a route miss or
    /// stale route error.
    is_internal_sync: bool,
    /// True once a `WaitingRoute` op has already waited for a completed
    /// `SyncRoutes` cycle, preventing infinite sync livelock if a route stays
    /// missing.
    synced_once: bool,
}

/// Pure sans-IO state machine managing routing, connection pooling, retries,
/// backoff timers, and framing for `morzedb` clients.
pub struct DbClientCore {
    config: DbCoreConfig,
    routes: RouteTable,
    next_op_id: u64,
    next_conn_id: u64,
    next_request_id: u64,
    next_anchor_idx: usize,
    ops: BTreeMap<DbOpId, OpState>,
    conns: HashMap<u64, ConnState>,
    idle_pool: HashMap<(String, u16), VecDeque<u64>>,
    pending_actions: VecDeque<ClientAction>,
    completions: VecDeque<DbCompletion>,
    /// True while an internal `SyncRoutes` op is already running.
    internal_sync_op: Option<DbOpId>,
    /// Reusable frame encoding scratch buffer.
    encode_buf: Vec<u8>,
    /// Reusable timer scratch buffers to avoid per-tick allocation.
    retry_ready_scratch: Vec<DbOpId>,
    timed_out_scratch: Vec<(DbOpId, u64)>,
}

impl DbClientCore {
    /// Create a new sans-IO client core.
    pub fn new(config: DbCoreConfig) -> Self {
        Self {
            config,
            routes: RouteTable::new(),
            next_op_id: 1,
            next_conn_id: 1,
            next_request_id: crate::initial_request_id_seed(),
            next_anchor_idx: 0,
            ops: BTreeMap::new(),
            conns: HashMap::new(),
            idle_pool: HashMap::new(),
            pending_actions: VecDeque::new(),
            completions: VecDeque::new(),
            internal_sync_op: None,
            encode_buf: Vec::new(),
            retry_ready_scratch: Vec::new(),
            timed_out_scratch: Vec::new(),
        }
    }

    /// Borrow the cached [`RouteTable`].
    pub fn route_table(&self) -> &RouteTable {
        &self.routes
    }

    /// Mutably borrow the cached [`RouteTable`] (e.g., to pre-register group IDs).
    pub fn route_table_mut(&mut self) -> &mut RouteTable {
        &mut self.routes
    }

    /// Number of user-submitted operations not yet completed.
    pub fn in_flight_count(&self) -> usize {
        self.ops.values().filter(|o| !o.is_internal_sync).count()
    }

    /// Returns `true` if there are any pending ops, actions, or completions.
    pub fn has_pending(&self) -> bool {
        !self.ops.is_empty() || !self.pending_actions.is_empty() || !self.completions.is_empty()
    }

    /// Return the earliest `now_ms` deadline for retry backoff or request timeout.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        let mut earliest: Option<u64> = None;
        for op in self.ops.values() {
            let d = match op.stage {
                OpStage::WaitingRetry { ready_at_ms } => Some(ready_at_ms),
                OpStage::WaitingConn { deadline_ms, .. }
                | OpStage::InFlight { deadline_ms, .. } => Some(deadline_ms),
                OpStage::WaitingRoute => None,
            };
            if let Some(ts) = d {
                earliest = Some(earliest.map_or(ts, |cur| cur.min(ts)));
            }
        }
        earliest
    }

    /// Submit a new operation. Always returns a [`DbOpId`]; if the in-flight
    /// cap is exceeded, a terminal [`MorzeDbError::Overloaded`] completion is
    /// immediately queued for that `op_id`.
    pub fn submit(&mut self, mut op: DbOp, now_ms: u64) -> DbOpId {
        let op_id = self.alloc_op_id();
        if self.in_flight_count() >= self.config.max_inflight_ops {
            self.completions.push_back(DbCompletion {
                op_id,
                result: Err(MorzeDbError::Overloaded(format!(
                    "client in-flight limit {} reached",
                    self.config.max_inflight_ops
                ))),
            });
            return op_id;
        }
        self.assign_request_id_if_zero(&mut op);
        let state = OpState {
            op_id,
            op,
            attempt: 0,
            stage: OpStage::WaitingRoute,
            sync_since: self.routes.latest_route_epoch(),
            sync_anchor_idx: self.next_anchor(),
            sync_anchors_tried: 0,
            is_internal_sync: false,
            synced_once: false,
        };
        self.ops.insert(op_id, state);
        self.schedule_op(op_id, now_ms);
        op_id
    }

    /// Advance timers (timeouts and retry backoffs) and drain all pending
    /// [`ClientAction`]s into `out`.
    pub fn poll_actions(&mut self, now_ms: u64, out: &mut Vec<ClientAction>) {
        self.check_timers(now_ms);
        out.extend(self.pending_actions.drain(..));
    }

    /// Drain all terminal completions into `out`.
    pub fn poll_completions(&mut self, out: &mut Vec<DbCompletion>) {
        out.extend(self.completions.drain(..));
    }

    /// Feed a transport event from the reactor or async runtime.
    pub fn handle_event(&mut self, event: ClientEvent, now_ms: u64) {
        match event {
            ClientEvent::Connected { conn_id } => self.on_connected(conn_id, now_ms),
            ClientEvent::ConnectFailed { conn_id, reason } => {
                self.on_conn_error(conn_id, MorzeDbError::Io(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, reason)), now_ms);
            }
            ClientEvent::SendFailed { conn_id, reason } => {
                self.on_conn_error(conn_id, MorzeDbError::Io(std::io::Error::new(std::io::ErrorKind::BrokenPipe, reason)), now_ms);
            }
            ClientEvent::Closed { conn_id, reason } => {
                self.on_conn_closed(conn_id, reason, now_ms);
            }
            ClientEvent::Recv { conn_id, bytes } => self.on_recv(conn_id, &bytes, now_ms),
        }
    }

    /// Returns `true` if `conn_id` is still tracked as open in the core state machine.
    #[inline]
    pub fn is_conn_open(&self, conn_id: u64) -> bool {
        self.conns.contains_key(&conn_id)
    }

    /// Feed a zero-copy borrowed receive slice for `conn_id` without wrapping
    /// it in a `Vec<u8>`.
    pub fn handle_recv_slice(&mut self, conn_id: u64, bytes: &[u8], now_ms: u64) {
        self.on_recv(conn_id, bytes, now_ms);
    }

    fn alloc_op_id(&mut self) -> DbOpId {
        let id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1).max(1);
        id
    }

    fn alloc_conn_id(&mut self) -> u64 {
        let id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.wrapping_add(1).max(1);
        id
    }

    fn alloc_request_id(&mut self) -> u64 {
        let id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1).max(1);
        id
    }

    fn assign_request_id_if_zero(&mut self, op: &mut DbOp) {
        let req = match op {
            DbOp::Direct { req, .. } | DbOp::Routed { req, .. } | DbOp::Shard { req, .. } => req,
            DbOp::SyncRoutes => return,
        };
        if let RpcRequest::Exec { request_id, .. }
        | RpcRequest::Ddl { request_id, .. }
        | RpcRequest::ExecBatch { request_id, .. }
        | RpcRequest::TxCommit { request_id, .. }
        | RpcRequest::Split { request_id, .. }
        | RpcRequest::TempPin { request_id, .. } = req
        {
            if *request_id == 0 {
                *request_id = self.alloc_request_id();
            }
        }
    }

    fn next_anchor(&mut self) -> usize {
        if self.config.anchor_addrs.is_empty() {
            return 0;
        }
        let idx = self.next_anchor_idx % self.config.anchor_addrs.len();
        self.next_anchor_idx = self.next_anchor_idx.wrapping_add(1);
        idx
    }

    fn timeout_ms(&self) -> u64 {
        self.config.request_timeout.as_millis().min(u64::MAX as u128) as u64
    }

    fn backoff_ms(&self, attempt: usize) -> u64 {
        let base = self.config.initial_backoff.as_millis().min(u64::MAX as u128) as u64;
        let max_b = self.config.max_backoff.as_millis().min(u64::MAX as u128) as u64;
        let shift = (attempt.saturating_sub(1)).min(31) as u32;
        let mult = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        base.saturating_mul(mult).min(max_b)
    }

    fn check_timers(&mut self, now_ms: u64) {
        let mut retry_ready = std::mem::take(&mut self.retry_ready_scratch);
        let mut timed_out = std::mem::take(&mut self.timed_out_scratch);
        retry_ready.clear();
        timed_out.clear();
        for op in self.ops.values() {
            match op.stage {
                OpStage::WaitingRetry { ready_at_ms } if now_ms >= ready_at_ms => {
                    retry_ready.push(op.op_id);
                }
                OpStage::WaitingConn {
                    conn_id,
                    deadline_ms,
                }
                | OpStage::InFlight {
                    conn_id,
                    deadline_ms,
                } if now_ms >= deadline_ms => {
                    timed_out.push((op.op_id, conn_id));
                }
                _ => {}
            }
        }
        for op_id in retry_ready.drain(..) {
            if let Some(op) = self.ops.get_mut(&op_id) {
                op.stage = OpStage::WaitingRoute;
            }
            self.schedule_op(op_id, now_ms);
        }
        for (op_id, conn_id) in timed_out.drain(..) {
            self.close_conn(conn_id);
            let err = MorzeDbError::Timeout(format!(
                "request timed out after {:?}",
                self.config.request_timeout
            ));
            self.handle_op_error(op_id, err, now_ms);
        }
        self.retry_ready_scratch = retry_ready;
        self.timed_out_scratch = timed_out;
    }

    fn ensure_internal_sync(&mut self, now_ms: u64) {
        if self.internal_sync_op.is_some() {
            return;
        }
        if self.config.anchor_addrs.is_empty() {
            return;
        }
        let op_id = self.alloc_op_id();
        let state = OpState {
            op_id,
            op: DbOp::SyncRoutes,
            attempt: 0,
            stage: OpStage::WaitingRoute,
            sync_since: self.routes.latest_route_epoch(),
            sync_anchor_idx: self.next_anchor(),
            sync_anchors_tried: 0,
            is_internal_sync: true,
            synced_once: false,
        };
        self.internal_sync_op = Some(op_id);
        self.ops.insert(op_id, state);
        self.schedule_op(op_id, now_ms);
    }

    fn schedule_op(&mut self, op_id: DbOpId, now_ms: u64) {
        let Some(op_snapshot) = self
            .ops
            .get(&op_id)
            .map(|o| (o.op.clone(), o.sync_since, o.sync_anchor_idx, o.synced_once))
        else {
            return;
        };
        let (op_kind, sync_since, sync_anchor_idx, synced_once) = op_snapshot;

        let target: Option<(String, u16, RpcRequest)> = match op_kind {
            DbOp::Direct {
                addr,
                owner_lane,
                req,
            } => Some((addr, owner_lane, req)),
            DbOp::Routed {
                group,
                partition_key,
                mut req,
            } => match self.routes.resolve_key(&group, &partition_key) {
                Some(route) => {
                    stamp_route(&mut req, route.shard_id, route.route_epoch);
                    Some((route.owner_addr, route.owner_lane, req))
                }
                None => {
                    if self.config.anchor_addrs.is_empty() || synced_once {
                        self.finish_op(
                            op_id,
                            Err(MorzeDbError::NoRoute {
                                group,
                                key: partition_key,
                            }),
                        );
                        return;
                    }
                    self.ensure_internal_sync(now_ms);
                    None
                }
            },
            DbOp::Shard { shard_id, mut req } => match self.routes.resolve_shard(shard_id) {
                Some(route) => {
                    stamp_route(&mut req, route.shard_id, route.route_epoch);
                    Some((route.owner_addr, route.owner_lane, req))
                }
                None => {
                    if self.config.anchor_addrs.is_empty() || synced_once {
                        self.finish_op(
                            op_id,
                            Err(MorzeDbError::Cluster(format!(
                                "no cached route for shard {shard_id}"
                            ))),
                        );
                        return;
                    }
                    self.ensure_internal_sync(now_ms);
                    None
                }
            },
            DbOp::SyncRoutes => {
                if self.config.anchor_addrs.is_empty() {
                    self.finish_sync_op(
                        op_id,
                        Err(MorzeDbError::Cluster(
                            "no anchor addresses configured".to_string(),
                        )),
                        now_ms,
                    );
                    return;
                }
                let addr = self.config.anchor_addrs[sync_anchor_idx % self.config.anchor_addrs.len()].clone();
                let req = RpcRequest::SyncRoutes {
                    since_route_epoch: sync_since,
                    limit: MAX_ROUTES_PER_PAGE as u32,
                };
                Some((addr, 0, req))
            }
        };

        let Some((addr, owner_lane, req)) = target else {
            return;
        };

        let is_sync = matches!(req, RpcRequest::SyncRoutes { .. });
        let envelope = RequestEnvelope {
            protocol_version: PROTOCOL_VERSION,
            auth_token: self.config.auth_token.clone().unwrap_or_default(),
            deadline_ms: now_ms.saturating_add(self.timeout_ms()),
            request: req,
        };
        if let Err(err) = encode_frame_into(&envelope, &mut self.encode_buf) {
            if is_sync {
                self.finish_sync_op(op_id, Err(err), now_ms);
            } else {
                self.finish_op(op_id, Err(err));
            }
            return;
        }
        let frame_bytes = self.encode_buf.clone();

        if let Some(conn_id) = self.take_idle_conn(&addr, owner_lane) {
            self.dispatch_on_conn(op_id, conn_id, frame_bytes, now_ms);
        } else {
            let conn_id = self.alloc_conn_id();
            self.conns.insert(
                conn_id,
                ConnState {
                    addr: addr.clone(),
                    owner_lane,
                    phase: ConnPhase::Connecting,
                    active_op: Some(op_id),
                    decoder: FrameDecoder::new(),
                    pending_send: Some(frame_bytes),
                },
            );
            let connect_deadline = now_ms.saturating_add(self.timeout_ms());
            if let Some(op) = self.ops.get_mut(&op_id) {
                op.stage = OpStage::WaitingConn {
                    conn_id,
                    deadline_ms: connect_deadline,
                };
            }
            self.pending_actions.push_back(ClientAction::Connect {
                conn_id,
                addr,
                owner_lane,
            });
        }
    }

    fn dispatch_on_conn(&mut self, op_id: DbOpId, conn_id: u64, frame_bytes: Vec<u8>, now_ms: u64) {
        let deadline_ms = now_ms.saturating_add(self.timeout_ms());
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            conn.phase = ConnPhase::Sending;
            conn.active_op = Some(op_id);
            conn.decoder.clear();
            conn.pending_send = None;
        }
        if let Some(op) = self.ops.get_mut(&op_id) {
            op.stage = OpStage::InFlight {
                conn_id,
                deadline_ms,
            };
        }
        self.pending_actions.push_back(ClientAction::Send {
            conn_id,
            bytes: frame_bytes,
        });
    }

    fn on_connected(&mut self, conn_id: u64, now_ms: u64) {
        let Some((active_op, pending_send)) = self.conns.get_mut(&conn_id).map(|c| {
            c.phase = ConnPhase::Idle;
            (c.active_op, c.pending_send.take())
        }) else {
            return;
        };
        if let (Some(op_id), Some(bytes)) = (active_op, pending_send) {
            if self.ops.contains_key(&op_id) {
                self.dispatch_on_conn(op_id, conn_id, bytes, now_ms);
            } else {
                self.return_idle_conn(conn_id);
            }
        } else {
            self.return_idle_conn(conn_id);
        }
    }

    fn on_recv(&mut self, conn_id: u64, bytes: &[u8], now_ms: u64) {
        let Some(conn) = self.conns.get_mut(&conn_id) else {
            return;
        };
        if conn.active_op.is_none() {
            // Unexpected unsolicited bytes on an idle connection: drop it.
            self.close_conn(conn_id);
            return;
        }
        if let Err(err) = conn.decoder.push(bytes) {
            self.on_conn_error(conn_id, err, now_ms);
            return;
        }
        let frame = match conn.decoder.next_frame() {
            Ok(Some(f)) => f,
            Ok(None) => return,
            Err(err) => {
                self.on_conn_error(conn_id, err, now_ms);
                return;
            }
        };
        let Some(op_id) = conn.active_op.take() else {
            self.close_conn(conn_id);
            return;
        };
        let has_trailing = conn.decoder.unread_len() > 0;
        let resp = match decode_response(&frame) {
            Ok(r) => r,
            Err(err) => {
                // Corrupt/malformed server frame: close the connection rather
                // than returning it to the idle pool.
                self.close_conn(conn_id);
                self.handle_op_error(op_id, MorzeDbError::Proto(err), now_ms);
                return;
            }
        };
        // Reject trailing unexpected bytes on sequential request-response sockets.
        if has_trailing {
            self.close_conn(conn_id);
        } else {
            self.return_idle_conn(conn_id);
        }
        self.handle_op_response(op_id, resp, now_ms);
    }

    fn on_conn_error(&mut self, conn_id: u64, err: MorzeDbError, now_ms: u64) {
        let active_op = self.remove_conn_and_emit_close(conn_id);
        if let Some(op_id) = active_op {
            self.handle_op_error(op_id, err, now_ms);
        }
    }

    fn on_conn_closed(&mut self, conn_id: u64, reason: String, now_ms: u64) {
        let active_op = self.conns.remove(&conn_id).and_then(|c| c.active_op);
        self.remove_from_idle_pool(conn_id);
        if let Some(op_id) = active_op {
            let err = MorzeDbError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                reason,
            ));
            self.handle_op_error(op_id, err, now_ms);
        }
    }

    fn handle_op_response(&mut self, op_id: DbOpId, resp: RpcResponse, now_ms: u64) {
        let Some(is_sync) = self.ops.get(&op_id).map(|o| matches!(o.op, DbOp::SyncRoutes)) else {
            return;
        };

        if let RpcResponse::Error(payload) = resp {
            let err = MorzeDbError::from_rpc_error(payload);
            self.handle_op_error(op_id, err, now_ms);
            return;
        }

        if is_sync {
            if let RpcResponse::SyncRoutes {
                routes,
                latest_route_epoch,
                has_more,
                table_groups,
            } = resp
            {
                let prev_since = self.ops.get(&op_id).map_or(0, |o| o.sync_since);
                let page_max = routes
                    .iter()
                    .map(|r| r.route_epoch)
                    .max()
                    .unwrap_or(prev_since);
                if !has_more {
                    self.routes.apply_table_groups(&table_groups);
                    self.routes
                        .apply_routes_inner(&routes, latest_route_epoch, true);
                    let final_epoch = self.routes.latest_route_epoch();
                    self.finish_sync_op(
                        op_id,
                        Ok(RpcResponse::SyncRoutes {
                            routes,
                            latest_route_epoch: final_epoch,
                            has_more: false,
                            table_groups,
                        }),
                        now_ms,
                    );
                    return;
                }
                if routes.is_empty() || page_max <= prev_since {
                    self.finish_sync_op(
                        op_id,
                        Err(MorzeDbError::Cluster(
                            "paginated sync_routes stalled without progress".to_string(),
                        )),
                        now_ms,
                    );
                    return;
                }
                self.routes.apply_table_groups(&table_groups);
                self.routes.apply_routes_inner(&routes, 0, false);
                if let Some(op) = self.ops.get_mut(&op_id) {
                    op.sync_since = page_max;
                    op.stage = OpStage::WaitingRoute;
                }
                self.schedule_op(op_id, now_ms);
                return;
            }
            self.finish_sync_op(
                op_id,
                Err(MorzeDbError::Cluster(
                    "unexpected response to SyncRoutes".to_string(),
                )),
                now_ms,
            );
            return;
        }

        self.finish_op(op_id, Ok(resp));
    }

    fn handle_op_error(&mut self, op_id: DbOpId, err: MorzeDbError, now_ms: u64) {
        let Some((is_sync, attempt, anchors_tried, sync_anchor_idx, op_kind)) =
            self.ops.get(&op_id).map(|o| {
                (
                    matches!(o.op, DbOp::SyncRoutes),
                    o.attempt,
                    o.sync_anchors_tried,
                    o.sync_anchor_idx,
                    o.op.clone(),
                )
            })
        else {
            return;
        };

        if is_sync {
            let anchor_count = self.config.anchor_addrs.len();
            if anchor_count > 1 && anchors_tried + 1 < anchor_count && err.is_retryable() {
                if let Some(op) = self.ops.get_mut(&op_id) {
                    op.sync_anchor_idx = (sync_anchor_idx + 1) % anchor_count;
                    op.sync_anchors_tried += 1;
                    op.stage = OpStage::WaitingRoute;
                }
                self.schedule_op(op_id, now_ms);
                return;
            }
            self.finish_sync_op(op_id, Err(err), now_ms);
            return;
        }

        if is_non_idempotent_op(&op_kind) || !err.is_retryable() || attempt >= self.config.max_retries {
            self.finish_op(op_id, Err(err));
            return;
        }

        let next_attempt = attempt + 1;
        let is_direct = matches!(op_kind, DbOp::Direct { .. });
        let needs_refresh = !is_direct && err.needs_route_refresh();
        if needs_refresh {
            if let DbOp::Shard { shard_id, .. } = &op_kind {
                self.routes.invalidate_shard(*shard_id);
            }
            if !self.config.anchor_addrs.is_empty() {
                self.ensure_internal_sync(now_ms);
            }
        }

        let delay = self.backoff_ms(next_attempt);
        let ready_at_ms = now_ms.saturating_add(delay);
        if let Some(op) = self.ops.get_mut(&op_id) {
            op.attempt = next_attempt;
            op.synced_once = false;
            op.stage = OpStage::WaitingRetry { ready_at_ms };
        }
    }

    fn finish_sync_op(
        &mut self,
        sync_op_id: DbOpId,
        result: Result<RpcResponse, MorzeDbError>,
        now_ms: u64,
    ) {
        let Some(op) = self.ops.remove(&sync_op_id) else {
            return;
        };
        if self.internal_sync_op == Some(sync_op_id) {
            self.internal_sync_op = None;
        }
        if !op.is_internal_sync {
            self.completions.push_back(DbCompletion {
                op_id: sync_op_id,
                result: result.as_ref().map(|r| r.clone()).map_err(clone_err_summary),
            });
        }

        // Wake all ops waiting on route resolution.
        let waiting: Vec<DbOpId> = self
            .ops
            .values()
            .filter(|o| !o.is_internal_sync && matches!(o.stage, OpStage::WaitingRoute))
            .map(|o| o.op_id)
            .collect();

        if result.is_ok() {
            for id in waiting {
                if let Some(op) = self.ops.get_mut(&id) {
                    op.synced_once = true;
                }
                self.schedule_op(id, now_ms);
            }
        } else {
            let err_msg = result
                .err()
                .map(|e| e.to_string())
                .unwrap_or_else(|| "route sync failed".to_string());
            for id in waiting {
                let fail_err = match self.ops.get(&id).map(|o| &o.op) {
                    Some(DbOp::Routed {
                        group,
                        partition_key,
                        ..
                    }) => MorzeDbError::NoRoute {
                        group: group.clone(),
                        key: partition_key.clone(),
                    },
                    _ => MorzeDbError::Cluster(err_msg.clone()),
                };
                self.finish_op(id, Err(fail_err));
            }
        }
    }

    fn finish_op(&mut self, op_id: DbOpId, result: Result<RpcResponse, MorzeDbError>) {
        if let Some(op) = self.ops.remove(&op_id) {
            if self.internal_sync_op == Some(op_id) {
                self.internal_sync_op = None;
            }
            if !op.is_internal_sync {
                self.completions.push_back(DbCompletion { op_id, result });
            }
        }
    }

    fn take_idle_conn(&mut self, addr: &str, owner_lane: u16) -> Option<u64> {
        let key = (addr.to_string(), owner_lane);
        while let Some(conn_id) = self.idle_pool.get_mut(&key).and_then(VecDeque::pop_front) {
            if self
                .conns
                .get(&conn_id)
                .is_some_and(|c| c.phase == ConnPhase::Idle)
            {
                if self.idle_pool.get(&key).is_some_and(VecDeque::is_empty) {
                    self.idle_pool.remove(&key);
                }
                return Some(conn_id);
            }
        }
        self.idle_pool.remove(&key);
        None
    }

    fn return_idle_conn(&mut self, conn_id: u64) {
        if self.config.max_idle_per_addr == 0 || self.config.max_idle_per_host == 0 {
            self.close_conn(conn_id);
            return;
        }
        let Some((addr, owner_lane)) = self.conns.get_mut(&conn_id).map(|c| {
            c.phase = ConnPhase::Idle;
            c.active_op = None;
            (c.addr.clone(), c.owner_lane)
        }) else {
            return;
        };
        let key = (addr.clone(), owner_lane);
        if self
            .idle_pool
            .get(&key)
            .is_some_and(|q| q.len() >= self.config.max_idle_per_addr)
        {
            self.close_conn(conn_id);
            return;
        }
        let host_idle: usize = self
            .idle_pool
            .iter()
            .filter(|((a, _), _)| a == &addr)
            .map(|(_, q)| q.len())
            .sum();
        if host_idle >= self.config.max_idle_per_host {
            let victim = self
                .idle_pool
                .iter()
                .find(|((a, l), q)| a == &addr && *l != owner_lane && !q.is_empty())
                .map(|(k, _)| k.clone());
            if let Some(vk) = victim {
                let old_conn = if let Some(vq) = self.idle_pool.get_mut(&vk) {
                    let c = vq.pop_front();
                    if vq.is_empty() {
                        self.idle_pool.remove(&vk);
                    }
                    c
                } else {
                    None
                };
                if let Some(old_conn) = old_conn {
                    self.close_conn(old_conn);
                }
            } else {
                self.close_conn(conn_id);
                return;
            }
        }
        self.idle_pool.entry(key).or_default().push_back(conn_id);
    }

    fn close_conn(&mut self, conn_id: u64) {
        let _ = self.remove_conn_and_emit_close(conn_id);
    }

    fn remove_conn_and_emit_close(&mut self, conn_id: u64) -> Option<DbOpId> {
        self.remove_from_idle_pool(conn_id);
        let removed = self.conns.remove(&conn_id)?;
        self.pending_actions
            .push_back(ClientAction::Close { conn_id });
        removed.active_op
    }

    fn remove_from_idle_pool(&mut self, conn_id: u64) {
        let mut empty_keys = Vec::new();
        for (k, q) in &mut self.idle_pool {
            q.retain(|&id| id != conn_id);
            if q.is_empty() {
                empty_keys.push(k.clone());
            }
        }
        for k in empty_keys {
            self.idle_pool.remove(&k);
        }
    }
}

fn is_non_idempotent_op(op: &DbOp) -> bool {
    let req = match op {
        DbOp::Direct { req, .. } | DbOp::Routed { req, .. } | DbOp::Shard { req, .. } => req,
        DbOp::SyncRoutes => return false,
    };
    matches!(
        req,
        RpcRequest::TxBegin { .. }
            | RpcRequest::TxStep { .. }
            | RpcRequest::Drain { .. }
            | RpcRequest::Compact { .. }
    )
}

fn stamp_route(req: &mut RpcRequest, shard_id: u64, route_epoch: u64) {
    match req {
        RpcRequest::Exec {
            shard_id: s,
            route_epoch: e,
            ..
        }
        | RpcRequest::Query {
            shard_id: s,
            route_epoch: e,
            ..
        }
        | RpcRequest::TxBegin {
            shard_id: s,
            route_epoch: e,
            ..
        }
        | RpcRequest::ScanRange {
            shard_id: s,
            route_epoch: e,
            ..
        }
        | RpcRequest::SkipScanPrefixes {
            shard_id: s,
            route_epoch: e,
            ..
        }
        | RpcRequest::ExecBatch {
            shard_id: s,
            route_epoch: e,
            ..
        } => {
            *s = shard_id;
            *e = route_epoch;
        }
        RpcRequest::TxStep { shard_id: s, .. }
        | RpcRequest::TxCommit { shard_id: s, .. }
        | RpcRequest::TxRollback { shard_id: s, .. }
        | RpcRequest::Split { shard_id: s, .. }
        | RpcRequest::Compact { shard_id: s, .. }
        | RpcRequest::QueryOutbox { shard_id: s, .. } => {
            *s = shard_id;
        }
        _ => {}
    }
}

fn clone_err_summary(err: &MorzeDbError) -> MorzeDbError {
    match err {
        MorzeDbError::Timeout(m) => MorzeDbError::Timeout(m.clone()),
        MorzeDbError::Overloaded(m) => MorzeDbError::Overloaded(m.clone()),
        MorzeDbError::Cluster(m) => MorzeDbError::Cluster(m.clone()),
        MorzeDbError::StaleEpoch {
            latest_route_epoch,
            owner_addr,
        } => MorzeDbError::StaleEpoch {
            latest_route_epoch: *latest_route_epoch,
            owner_addr: owner_addr.clone(),
        },
        MorzeDbError::NotOwner {
            owner_node_id,
            owner_addr,
        } => MorzeDbError::NotOwner {
            owner_node_id: *owner_node_id,
            owner_addr: owner_addr.clone(),
        },
        other => MorzeDbError::Cluster(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use morzedb_proto::{encode_response, ErrorCode, RpcErrorPayload, ShardRouteInfo, TableGroupInfo};

    fn frame_resp(resp: &RpcResponse) -> Vec<u8> {
        let body = encode_response(resp).expect("encode resp");
        let mut out = Vec::with_capacity(4 + body.len());
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    fn health_resp(node_id: u64) -> RpcResponse {
        RpcResponse::Health {
            node_id,
            shard_count: 1,
            uptime_ms: 42,
            status: "ok".to_string(),
        }
    }

    fn test_route(addr: &str, epoch: u64) -> ShardRouteInfo {
        ShardRouteInfo {
            shard_id: 1,
            group_id: 10,
            low_key: vec![],
            high_key: vec![],
            owner_node_id: 1,
            owner_addr: addr.to_string(),
            host_lease_epoch: 1,
            route_epoch: epoch,
            size_bytes: 0,
            state: "active".to_string(),
            owner_lane: 0,
        }
    }

    #[test]
    fn route_miss_triggers_sync_then_completes_routed_op() {
        let cfg = DbCoreConfig {
            anchor_addrs: vec!["127.0.0.1:7001".to_string()],
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let op_id = core.submit(
            DbOp::Routed {
                group: "users".to_string(),
                partition_key: b"k1".to_vec(),
                req: RpcRequest::Health,
            },
            100,
        );

        let mut actions = Vec::new();
        core.poll_actions(100, &mut actions);
        assert_eq!(actions.len(), 1);
        let sync_conn = match &actions[0] {
            ClientAction::Connect { conn_id, addr, .. } => {
                assert_eq!(addr, "127.0.0.1:7001");
                *conn_id
            }
            other => panic!("expected Connect for SyncRoutes, got {other:?}"),
        };

        core.handle_event(ClientEvent::Connected { conn_id: sync_conn }, 101);
        actions.clear();
        core.poll_actions(101, &mut actions);
        assert!(matches!(actions[0], ClientAction::Send { conn_id, .. } if conn_id == sync_conn));

        let sync_reply = RpcResponse::SyncRoutes {
            routes: vec![test_route("127.0.0.1:7002", 5)],
            latest_route_epoch: 5,
            has_more: false,
            table_groups: vec![TableGroupInfo {
                group_id: 10,
                group_name: "users".to_string(),
                shard_strategy: "range".to_string(),
                schema_version: 1,
                ddl_sql: "CREATE TABLE users (id INT PRIMARY KEY)".to_string(),
            }],
        };
        core.handle_event(
            ClientEvent::Recv {
                conn_id: sync_conn,
                bytes: frame_resp(&sync_reply),
            },
            102,
        );

        actions.clear();
        core.poll_actions(102, &mut actions);
        let data_conn = match &actions[0] {
            ClientAction::Connect { conn_id, addr, .. } => {
                assert_eq!(addr, "127.0.0.1:7002");
                *conn_id
            }
            other => panic!("expected Connect to shard owner, got {other:?}"),
        };
        core.handle_event(ClientEvent::Connected { conn_id: data_conn }, 103);
        actions.clear();
        core.poll_actions(103, &mut actions);
        assert!(matches!(actions[0], ClientAction::Send { conn_id, .. } if conn_id == data_conn));

        core.handle_event(
            ClientEvent::Recv {
                conn_id: data_conn,
                bytes: frame_resp(&health_resp(99)),
            },
            104,
        );

        let mut done = Vec::new();
        core.poll_completions(&mut done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, op_id);
        match &done[0].result {
            Ok(RpcResponse::Health { node_id, .. }) => assert_eq!(*node_id, 99),
            other => panic!("unexpected completion: {other:?}"),
        }
    }

    #[test]
    fn overloaded_retries_with_exponential_backoff_and_succeeds() {
        let cfg = DbCoreConfig {
            anchor_addrs: vec![],
            max_retries: 3,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(100),
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let op_id = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8000".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            0,
        );

        let mut actions = Vec::new();
        core.poll_actions(0, &mut actions);
        let conn = match actions[0] {
            ClientAction::Connect { conn_id, .. } => conn_id,
            _ => panic!("expected Connect"),
        };
        core.handle_event(ClientEvent::Connected { conn_id: conn }, 0);
        actions.clear();
        core.poll_actions(0, &mut actions);

        // First attempt returns Overloaded.
        let overloaded = RpcResponse::Error(RpcErrorPayload {
            code: ErrorCode::Overloaded,
            message: "busy".to_string(),
            latest_route_epoch: 0,
            owner_node_id: 1,
            owner_addr: "127.0.0.1:8000".to_string(),
        });
        core.handle_event(
            ClientEvent::Recv {
                conn_id: conn,
                bytes: frame_resp(&overloaded),
            },
            5,
        );
        assert_eq!(core.next_deadline_ms(), Some(15));

        // Before deadline: no action.
        actions.clear();
        core.poll_actions(14, &mut actions);
        assert!(actions.is_empty());

        // At deadline: reuses pooled idle connection and sends again.
        core.poll_actions(15, &mut actions);
        assert!(matches!(actions[0], ClientAction::Send { conn_id, .. } if conn_id == conn));

        core.handle_event(
            ClientEvent::Recv {
                conn_id: conn,
                bytes: frame_resp(&health_resp(7)),
            },
            20,
        );
        let mut done = Vec::new();
        core.poll_completions(&mut done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, op_id);
        assert!(matches!(done[0].result, Ok(RpcResponse::Health { node_id: 7, .. })));
    }

    #[test]
    fn timeout_and_skewed_clock_u64_max_are_safe() {
        let cfg = DbCoreConfig {
            request_timeout: Duration::from_millis(50),
            max_retries: 0,
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let op_id = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8001".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            u64::MAX - 5,
        );
        let mut actions = Vec::new();
        core.poll_actions(u64::MAX - 5, &mut actions);
        let conn = match actions[0] {
            ClientAction::Connect { conn_id, .. } => conn_id,
            _ => panic!("expected Connect"),
        };
        core.handle_event(ClientEvent::Connected { conn_id: conn }, u64::MAX - 5);
        assert_eq!(core.next_deadline_ms(), Some(u64::MAX));
        actions.clear();
        core.poll_actions(u64::MAX - 5, &mut actions);
        assert!(matches!(actions[0], ClientAction::Send { conn_id, .. } if conn_id == conn));

        actions.clear();
        core.poll_actions(u64::MAX, &mut actions);
        assert!(matches!(actions[0], ClientAction::Close { conn_id } if conn_id == conn));

        let mut done = Vec::new();
        core.poll_completions(&mut done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, op_id);
        assert!(matches!(done[0].result, Err(MorzeDbError::Timeout(_))));
    }

    #[test]
    fn burst_overload_rejects_beyond_max_inflight() {
        let cfg = DbCoreConfig {
            max_inflight_ops: 2,
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let _ = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8002".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            0,
        );
        let _ = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8002".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            0,
        );
        let id3 = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8002".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            0,
        );
        let mut done = Vec::new();
        core.poll_completions(&mut done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, id3);
        assert!(matches!(done[0].result, Err(MorzeDbError::Overloaded(_))));
    }

    #[test]
    fn sync_without_requested_route_completes_with_no_route() {
        let cfg = DbCoreConfig {
            anchor_addrs: vec!["127.0.0.1:7001".to_string()],
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let op_id = core.submit(
            DbOp::Routed {
                group: "missing_group".to_string(),
                partition_key: b"k".to_vec(),
                req: RpcRequest::Health,
            },
            0,
        );
        let mut actions = Vec::new();
        core.poll_actions(0, &mut actions);
        let conn = match actions[0] {
            ClientAction::Connect { conn_id, .. } => conn_id,
            _ => panic!("expected Connect"),
        };
        core.handle_event(ClientEvent::Connected { conn_id: conn }, 1);
        actions.clear();
        core.poll_actions(1, &mut actions);

        let empty_sync = RpcResponse::SyncRoutes {
            routes: vec![],
            latest_route_epoch: 1,
            has_more: false,
            table_groups: vec![],
        };
        core.handle_event(
            ClientEvent::Recv {
                conn_id: conn,
                bytes: frame_resp(&empty_sync),
            },
            2,
        );
        let mut done = Vec::new();
        core.poll_completions(&mut done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, op_id);
        assert!(matches!(done[0].result, Err(MorzeDbError::NoRoute { .. })));
    }

    #[test]
    fn waiting_conn_timeout_and_duplicate_failure_no_double_close() {
        let cfg = DbCoreConfig {
            request_timeout: Duration::from_millis(20),
            max_retries: 0,
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let op_id = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8010".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            10,
        );
        let mut actions = Vec::new();
        core.poll_actions(10, &mut actions);
        let conn = match actions[0] {
            ClientAction::Connect { conn_id, .. } => conn_id,
            _ => panic!("expected Connect"),
        };
        assert_eq!(core.next_deadline_ms(), Some(30));

        actions.clear();
        core.poll_actions(30, &mut actions);
        assert_eq!(actions.len(), 1);
        assert!(matches!(actions[0], ClientAction::Close { conn_id } if conn_id == conn));

        // Duplicate late ConnectFailed must NOT emit a second Close.
        core.handle_event(
            ClientEvent::ConnectFailed {
                conn_id: conn,
                reason: "late".to_string(),
            },
            31,
        );
        actions.clear();
        core.poll_actions(31, &mut actions);
        assert!(actions.is_empty());

        let mut done = Vec::new();
        core.poll_completions(&mut done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, op_id);
        assert!(matches!(done[0].result, Err(MorzeDbError::Timeout(_))));
    }

    #[test]
    fn malformed_response_closes_conn_instead_of_pooling() {
        let cfg = DbCoreConfig {
            max_retries: 0,
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let op_id = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8011".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            0,
        );
        let mut actions = Vec::new();
        core.poll_actions(0, &mut actions);
        let conn = match actions[0] {
            ClientAction::Connect { conn_id, .. } => conn_id,
            _ => panic!("expected Connect"),
        };
        core.handle_event(ClientEvent::Connected { conn_id: conn }, 1);
        actions.clear();
        core.poll_actions(1, &mut actions);

        let mut corrupt = Vec::new();
        corrupt.extend_from_slice(&(4u32).to_le_bytes());
        corrupt.extend_from_slice(&[0xff, 0xff, 0xff, 0xff]);
        core.handle_event(
            ClientEvent::Recv {
                conn_id: conn,
                bytes: corrupt,
            },
            2,
        );
        actions.clear();
        core.poll_actions(2, &mut actions);
        assert!(matches!(actions[0], ClientAction::Close { conn_id } if conn_id == conn));

        let mut done = Vec::new();
        core.poll_completions(&mut done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].op_id, op_id);
        assert!(matches!(done[0].result, Err(MorzeDbError::Proto(_))));
    }

    #[test]
    fn submit_assigns_distinct_nonzero_request_ids_when_zero() {
        let cfg = DbCoreConfig {
            anchor_addrs: vec!["127.0.0.1:8011".to_string()],
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);

        let id1 = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8011".to_string(),
                owner_lane: 0,
                req: RpcRequest::Exec {
                    shard_id: 0,
                    route_epoch: 0,
                    request_id: 0,
                    sql: "INSERT INTO t VALUES (1)".to_string(),
                    params: Vec::new(),
                },
            },
            0,
        );
        let id2 = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8011".to_string(),
                owner_lane: 0,
                req: RpcRequest::Exec {
                    shard_id: 0,
                    route_epoch: 0,
                    request_id: 0,
                    sql: "INSERT INTO t VALUES (2)".to_string(),
                    params: Vec::new(),
                },
            },
            0,
        );

        let rid = |op_id| match &core.ops.get(&op_id).expect("op exists").op {
            DbOp::Direct {
                req: RpcRequest::Exec { request_id, .. },
                ..
            } => *request_id,
            other => panic!("unexpected op: {other:?}"),
        };
        let r1 = rid(id1);
        let r2 = rid(id2);
        assert_ne!(r1, 0);
        assert_ne!(r2, 0);
        assert_ne!(r1, r2);
    }

    #[test]
    fn request_id_seed_is_nonzero_and_advances() {
        let c1 = DbClientCore::new(DbCoreConfig::default());
        let c2 = DbClientCore::new(DbCoreConfig::default());
        assert_ne!(c1.next_request_id, 0);
        assert_ne!(c2.next_request_id, 0);
        assert_ne!(c1.next_request_id, c2.next_request_id);
    }

    #[test]
    fn non_idempotent_ops_are_not_retried_on_overloaded() {
        let cases = [
            RpcRequest::TxBegin {
                shard_id: 1,
                route_epoch: 1,
                ttl_ms: 1000,
            },
            RpcRequest::TxStep {
                shard_id: 1,
                tx_id: 1,
                sql: "INSERT INTO t VALUES (1)".to_string(),
                params: Vec::new(),
                savepoint_op: morzedb_proto::SavepointOp::None,
            },
            RpcRequest::Drain { timeout_ms: 1000 },
            RpcRequest::Compact {
                shard_id: 1,
                cf_id: None,
                force_rewrite_clamped: false,
                major: false,
            },
        ];

        for req in cases {
            let cfg = DbCoreConfig {
                max_retries: 3,
                initial_backoff: Duration::from_millis(10),
                ..DbCoreConfig::default()
            };
            let mut core = DbClientCore::new(cfg);
            let op_id = core.submit(
                DbOp::Direct {
                    addr: "127.0.0.1:8020".to_string(),
                    owner_lane: 0,
                    req,
                },
                0,
            );
            let mut actions = Vec::new();
            core.poll_actions(0, &mut actions);
            let conn = match actions[0] {
                ClientAction::Connect { conn_id, .. } => conn_id,
                _ => panic!("expected Connect"),
            };
            core.handle_event(ClientEvent::Connected { conn_id: conn }, 1);
            actions.clear();
            core.poll_actions(1, &mut actions);

            let overloaded = RpcResponse::Error(RpcErrorPayload {
                code: ErrorCode::Overloaded,
                message: "busy".to_string(),
                latest_route_epoch: 0,
                owner_node_id: 1,
                owner_addr: "127.0.0.1:8020".to_string(),
            });
            core.handle_event(
                ClientEvent::Recv {
                    conn_id: conn,
                    bytes: frame_resp(&overloaded),
                },
                2,
            );

            let mut done = Vec::new();
            core.poll_completions(&mut done);
            assert_eq!(done.len(), 1, "non-idempotent op must fail immediately without retry");
            assert_eq!(done[0].op_id, op_id);
            assert!(matches!(done[0].result, Err(MorzeDbError::Overloaded(_))));
        }
    }

    #[test]
    fn check_timers_reuses_scratch_buffers() {
        let cfg = DbCoreConfig {
            request_timeout: Duration::from_millis(10),
            max_retries: 0,
            ..DbCoreConfig::default()
        };
        let mut core = DbClientCore::new(cfg);
        let _ = core.submit(
            DbOp::Direct {
                addr: "127.0.0.1:8030".to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            },
            0,
        );
        let mut actions = Vec::new();
        core.poll_actions(0, &mut actions);
        actions.clear();
        core.poll_actions(10, &mut actions);
        assert!(core.timed_out_scratch.capacity() >= 1);
        assert!(core.timed_out_scratch.is_empty());
    }
}
