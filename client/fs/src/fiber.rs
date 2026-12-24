//! Single-threaded stackful fiber scheduler for the `morze` distributed filesystem.
//!
//! [`FiberFsReactor`] drives `cnode`, `snode`, and `lfsnode` Shinkansen sessions
//! cooperatively on one thread (optionally sharing a caller-owned [`laneio::Ring`])
//! with zero cross-thread locks and zero blocking sleeps.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use cnode::map::{ClusterMap, PoolId, ProtectionSpec};
use cnode::wire::Anchor;
use laneio::Ring;
use morze_client_core::bind_addr_for;
use morze_cnode_client::{
    CnodeClient, CnodeClientCore, CnodeCompletion, CnodeOp, CnodeOpId, CnodeOutcome,
};
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, SnodeFiberOp,
};
use reactor::fiber::{GenericFiber, GenericFiberApi, GenericFiberStatus};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

use crate::async_helpers::{
    anchor_auth_bytes, configure_lfs_session, parse_anchor_addrs, EvictReason, FsSharedRouting,
    STREAM_THRESHOLD,
};
pub use crate::fiber_client::FiberFsClient;
use crate::{FsClientError, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, DEFAULT_TIMEOUT_MS, FRAME_SIZE};

/// Operation yielded by a fiber running inside [`FiberFsReactor`].
#[derive(Debug, Clone)]
pub enum FsFiberOp {
    Cnode(CnodeOp),
    Snode(SnodeFiberOp),
    Lfs {
        addr: SocketAddr,
        op: u8,
        payload: Vec<u8>,
    },
    RefreshSnodeMap {
        map: ClusterMap,
    },
    HasPoolEncoding {
        pool_id: PoolId,
        prot: ProtectionSpec,
    },
}

/// Terminal outcome resumed back into a fiber running inside [`FiberFsReactor`].
#[derive(Debug)]
pub enum FsFiberOutcome {
    Cnode(CnodeOutcome),
    Snode(AsyncSnodeOutcome),
    Lfs(Result<Vec<u8>, FsClientError>),
    MapUpdated,
    PoolEncoding(bool),
}

struct QueuedLfsOp {
    fiber_id: u64,
    addr: SocketAddr,
    op: u8,
    payload: Vec<u8>,
    deadline_ms: u64,
}

struct ActiveLfsOp {
    fiber_id: u64,
    deadline_ms: u64,
    stream_buf: Vec<u8>,
}

fn open_lfs_session(
    target: SocketAddr,
    shared_ring: Option<&Arc<Ring>>,
    auth_token: Option<&[u8]>,
) -> Result<Session<BatchIoUring>, FsClientError> {
    let bind_addr = bind_addr_for(target);
    let bearer = match shared_ring {
        Some(ring) => BatchIoUring::bind_on_ring(bind_addr, FRAME_SIZE, Arc::clone(ring))?,
        None => BatchIoUring::bind(bind_addr, FRAME_SIZE)?,
    };
    let mut session = Session::client(bearer, Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU), target);
    configure_lfs_session(&mut session, auth_token);
    Ok(session)
}

/// Non-blocking single-threaded cooperative scheduler driving [`FiberFsClient`]
/// fibers across `cnode`, `snode` (Replicate, EC, and Uniform LRC), and `lfsnode`.
pub struct FiberFsReactor<R: 'static = ()> {
    auth_token: Option<Vec<u8>>,
    timeout_ms: u64,
    shared_ring: Option<Arc<Ring>>,
    cnode: CnodeClientCore<BatchIoUring>,
    snode: AsyncSnodeClient<BatchIoUring>,
    lfs_sessions: BTreeMap<SocketAddr, Session<BatchIoUring>>,
    lfs_queued: VecDeque<QueuedLfsOp>,
    lfs_pending: HashMap<(SocketAddr, u64), ActiveLfsOp>,
    routing: Rc<RefCell<FsSharedRouting>>,
    next_fiber_id: u64,
    waiting: HashMap<u64, GenericFiber<FsFiberOp, FsFiberOutcome, R>>,
    cnode_to_fiber: HashMap<CnodeOpId, u64>,
    snode_to_fiber: HashMap<AsyncSnodeOpId, u64>,
    finished: Vec<R>,
    cnode_done: Vec<CnodeCompletion>,
    snode_done: Vec<AsyncSnodeCompletion>,
    lfs_events: Vec<Event>,
    lfs_addrs: Vec<SocketAddr>,
    lfs_fail_keys: Vec<(SocketAddr, u64)>,
    lfs_completed: Vec<(u64, Result<Vec<u8>, FsClientError>)>,
    lfs_evict_fids: Vec<u64>,
}

impl<R: 'static> FiberFsReactor<R> {
    /// Construct a standalone reactor from an [`Anchor`], fetching the initial
    /// [`ClusterMap`] once during initialization.
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, FsClientError> {
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let map = cnode.get_map(0)?;
        Self::from_anchor_with_map(anchor, map)
    }

    /// Construct a standalone reactor without blocking by supplying an
    /// already-fetched [`ClusterMap`].
    pub fn from_anchor_with_map(anchor: &Anchor, map: ClusterMap) -> Result<Self, FsClientError> {
        let peers = parse_anchor_addrs(anchor)?;
        let auth_token = anchor_auth_bytes(anchor);
        let cnode = CnodeClientCore::new_iouring(peers)?
            .with_auth_token(anchor.auth_token.clone())
            .with_timeout_ms(DEFAULT_TIMEOUT_MS);
        let snode = AsyncSnodeClient::from_map(map)
            .with_auth_token(anchor.auth_token.clone())
            .with_timeout_ms(DEFAULT_TIMEOUT_MS);
        Ok(Self::from_parts(auth_token, None, cnode, snode))
    }

    /// Construct a reactor sharing a caller-owned [`laneio::Ring`] across
    /// `cnode`, `snode`, and `lfsnode` sessions with zero blocking setup I/O.
    pub fn on_ring(
        anchor: &Anchor,
        map: ClusterMap,
        ring: Arc<Ring>,
    ) -> Result<Self, FsClientError> {
        let peers = parse_anchor_addrs(anchor)?;
        let auth_token = anchor_auth_bytes(anchor);
        let cnode = CnodeClientCore::on_ring(Arc::clone(&ring), peers)?
            .with_auth_token(anchor.auth_token.clone())
            .with_timeout_ms(DEFAULT_TIMEOUT_MS);
        let snode = AsyncSnodeClient::from_map_on_ring(map, Arc::clone(&ring))
            .with_auth_token(anchor.auth_token.clone())
            .with_timeout_ms(DEFAULT_TIMEOUT_MS);
        Ok(Self::from_parts(auth_token, Some(ring), cnode, snode))
    }

    fn from_parts(
        auth_token: Option<Vec<u8>>,
        shared_ring: Option<Arc<Ring>>,
        cnode: CnodeClientCore<BatchIoUring>,
        snode: AsyncSnodeClient<BatchIoUring>,
    ) -> Self {
        Self {
            auth_token,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            shared_ring,
            cnode,
            snode,
            lfs_sessions: BTreeMap::new(),
            lfs_queued: VecDeque::new(),
            lfs_pending: HashMap::new(),
            routing: Rc::new(RefCell::new(FsSharedRouting::new())),
            next_fiber_id: 1,
            waiting: HashMap::new(),
            cnode_to_fiber: HashMap::new(),
            snode_to_fiber: HashMap::new(),
            finished: Vec::new(),
            cnode_done: Vec::new(),
            snode_done: Vec::new(),
            lfs_events: Vec::new(),
            lfs_addrs: Vec::new(),
            lfs_fail_keys: Vec::new(),
            lfs_completed: Vec::new(),
            lfs_evict_fids: Vec::new(),
        }
    }

    /// Override the per-RPC timeout in milliseconds for `cnode`, `snode`, and `lfsnode`.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self.cnode = self.cnode.with_timeout_ms(timeout_ms);
        self.snode = self.snode.with_timeout_ms(timeout_ms);
        self
    }

    /// Number of fibers currently waiting on in-flight operations.
    pub fn pending_count(&self) -> usize {
        self.waiting.len()
    }

    /// Spawn a fiber running straight-line filesystem logic over [`FiberFsClient`].
    pub fn spawn<F>(&mut self, body: F, ts_ms: u64)
    where
        F: FnOnce(&mut FiberFsClient<'_, '_>) -> R + 'static,
    {
        let routing = Rc::clone(&self.routing);
        let mut fiber = GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, FsFiberOp, FsFiberOutcome>| {
            let mut client = FiberFsClient::new(api, routing);
            body(&mut client)
        });
        let fid = self.next_fiber_id;
        self.next_fiber_id = self.next_fiber_id.wrapping_add(1).max(1);
        let status = fiber.start();
        self.advance_fiber(fid, fiber, status, ts_ms);
    }

    /// Drive one non-blocking poll cycle across `cnode`, `snode`, and `lfsnode`.
    pub fn drive_once(&mut self, ts_ms: u64) -> usize {
        let before = self.finished.len();

        self.cnode_done.clear();
        let mut cnode_done = std::mem::take(&mut self.cnode_done);
        self.cnode.poll_into(ts_ms, &mut cnode_done);
        for CnodeCompletion { op_id, outcome } in cnode_done.drain(..) {
            if let Some(fid) = self.cnode_to_fiber.remove(&op_id) {
                self.resume_fiber(fid, FsFiberOutcome::Cnode(outcome), ts_ms);
            }
        }
        self.cnode_done = cnode_done;

        self.snode_done.clear();
        let mut snode_done = std::mem::take(&mut self.snode_done);
        self.snode.poll_into(ts_ms, &mut snode_done);
        for AsyncSnodeCompletion { op_id, outcome } in snode_done.drain(..) {
            if let Some(fid) = self.snode_to_fiber.remove(&op_id) {
                self.resume_fiber(fid, FsFiberOutcome::Snode(outcome), ts_ms);
            }
        }
        self.snode_done = snode_done;

        let queued_count = self.lfs_queued.len();
        for _ in 0..queued_count {
            let Some(item) = self.lfs_queued.pop_front() else {
                break;
            };
            if ts_ms >= item.deadline_ms {
                self.resume_fiber(
                    item.fiber_id,
                    FsFiberOutcome::Lfs(Err(FsClientError::Timeout(self.timeout_ms))),
                    ts_ms,
                );
                continue;
            }
            self.try_submit_lfs(item, ts_ms);
        }

        self.poll_lfs_sessions(ts_ms);
        self.fail_expired_lfs(ts_ms);
        self.finished.len() - before
    }

    fn poll_lfs_sessions(&mut self, ts_ms: u64) {
        self.lfs_addrs.clear();
        self.lfs_addrs.extend(self.lfs_sessions.keys().copied());
        let mut idx = 0;
        while idx < self.lfs_addrs.len() {
            let addr = self.lfs_addrs[idx];
            idx += 1;
            let mut evict_reason: Option<EvictReason> = None;
            let mut completed = std::mem::take(&mut self.lfs_completed);
            completed.clear();
            self.lfs_events.clear();
            if let Some(session) = self.lfs_sessions.get_mut(&addr) {
                session.poll_into(ts_ms, &mut self.lfs_events);
            }
            for event in self.lfs_events.drain(..) {
                match event {
                    Event::Completed { request_id, reply } => {
                        if let Some(active) = self.lfs_pending.remove(&(addr, request_id)) {
                            let res = match reply {
                                Reply::Ok { body } => Ok(body.to_vec()),
                                Reply::Err { code, message } => {
                                    Err(FsClientError::Rpc { code, message })
                                }
                                Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                    Err(FsClientError::UnexpectedReply("chunk"))
                                }
                            };
                            completed.push((active.fiber_id, res));
                        }
                    }
                    Event::StreamChunk {
                        request_id, reply, ..
                    } => {
                        let key = (addr, request_id);
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                if let Some(active) = self.lfs_pending.get_mut(&key) {
                                    active.stream_buf.extend_from_slice(&body);
                                }
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                if let Some(active) = self.lfs_pending.remove(&key) {
                                    completed.push((
                                        active.fiber_id,
                                        Err(FsClientError::Rpc { code, message }),
                                    ));
                                }
                            }
                        }
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        if let Some(active) = self.lfs_pending.remove(&(addr, request_id)) {
                            completed.push((active.fiber_id, Ok(active.stream_buf)));
                        }
                    }
                    Event::TimedOut { request_id, .. } => {
                        if let Some(active) = self.lfs_pending.remove(&(addr, request_id)) {
                            completed.push((
                                active.fiber_id,
                                Err(FsClientError::Timeout(self.timeout_ms)),
                            ));
                            evict_reason = Some(EvictReason::Timeout(self.timeout_ms));
                        }
                    }
                    Event::HandshakeFailed { reason } => {
                        evict_reason = Some(EvictReason::Handshake(format!("{reason:?}")));
                    }
                    _ => {}
                }
            }
            if let Some(reason) = evict_reason {
                self.evict_lfs_session(addr, reason, ts_ms);
            }
            for (fid, res) in completed.drain(..) {
                self.resume_fiber(fid, FsFiberOutcome::Lfs(res), ts_ms);
            }
            self.lfs_completed = completed;
        }
    }

    fn fail_expired_lfs(&mut self, ts_ms: u64) {
        self.lfs_fail_keys.clear();
        for (&key, active) in &self.lfs_pending {
            if ts_ms >= active.deadline_ms {
                self.lfs_fail_keys.push(key);
            }
        }
        let mut fi = 0;
        while fi < self.lfs_fail_keys.len() {
            let key = self.lfs_fail_keys[fi];
            fi += 1;
            if let Some(active) = self.lfs_pending.remove(&key) {
                self.evict_lfs_session(
                    key.0,
                    EvictReason::Timeout(self.timeout_ms),
                    ts_ms,
                );
                self.resume_fiber(
                    active.fiber_id,
                    FsFiberOutcome::Lfs(Err(FsClientError::Timeout(self.timeout_ms))),
                    ts_ms,
                );
            }
        }
    }

    fn evict_lfs_session(&mut self, addr: SocketAddr, reason: EvictReason, ts_ms: u64) {
        self.lfs_sessions.remove(&addr);
        let mut pending_fids = std::mem::take(&mut self.lfs_evict_fids);
        pending_fids.clear();
        self.lfs_pending.retain(|&(a, _), active| {
            if a == addr {
                pending_fids.push(active.fiber_id);
                false
            } else {
                true
            }
        });
        for fid in pending_fids.drain(..) {
            self.resume_fiber(fid, FsFiberOutcome::Lfs(Err(reason.to_error())), ts_ms);
        }
        self.lfs_evict_fids = pending_fids;
    }

    /// Append finished fiber return values into `out`.
    pub fn drain_finished(&mut self, out: &mut Vec<R>) {
        out.append(&mut self.finished);
    }

    /// Take all finished fiber return values since the last call.
    pub fn take_finished(&mut self) -> Vec<R> {
        std::mem::take(&mut self.finished)
    }

    /// Wait on the shared [`laneio::Ring`] if attached via [`Self::on_ring`].
    pub fn wait_on_ring(&self, min_complete: u32, timeout_us: u64) -> std::io::Result<usize> {
        match &self.shared_ring {
            Some(ring) => ring.wait(min_complete, timeout_us),
            None => Ok(0),
        }
    }

    fn resume_fiber(&mut self, fid: u64, outcome: FsFiberOutcome, ts_ms: u64) {
        let Some(mut fiber) = self.waiting.remove(&fid) else {
            return;
        };
        let status = fiber.resume(outcome);
        self.advance_fiber(fid, fiber, status, ts_ms);
    }

    fn advance_fiber(
        &mut self,
        fid: u64,
        mut fiber: GenericFiber<FsFiberOp, FsFiberOutcome, R>,
        mut status: GenericFiberStatus<FsFiberOp, R>,
        ts_ms: u64,
    ) {
        loop {
            match status {
                GenericFiberStatus::Done(val) => {
                    self.finished.push(val);
                    return;
                }
                GenericFiberStatus::Waiting(op) => match op {
                    FsFiberOp::Cnode(cnode_op) => {
                        let op_id = self.cnode.submit(cnode_op, ts_ms);
                        self.waiting.insert(fid, fiber);
                        self.cnode_to_fiber.insert(op_id, fid);
                        return;
                    }
                    FsFiberOp::Snode(snode_op) => match snode_op.submit_to(&mut self.snode, ts_ms) {
                        Ok(op_id) => {
                            self.waiting.insert(fid, fiber);
                            self.snode_to_fiber.insert(op_id, fid);
                            return;
                        }
                        Err(err) => {
                            status =
                                fiber.resume(FsFiberOutcome::Snode(AsyncSnodeOutcome::Error(err)));
                        }
                    },
                    FsFiberOp::RefreshSnodeMap { map } => {
                        self.snode.update_map(map);
                        status = fiber.resume(FsFiberOutcome::MapUpdated);
                    }
                    FsFiberOp::HasPoolEncoding { pool_id, prot } => {
                        let has = self
                            .snode
                            .map()
                            .pools
                            .get(&pool_id)
                            .and_then(|p| p.encoding_id_for(&prot))
                            .is_some();
                        status = fiber.resume(FsFiberOutcome::PoolEncoding(has));
                    }
                    FsFiberOp::Lfs { addr, op, payload } => {
                        let item = QueuedLfsOp {
                            fiber_id: fid,
                            addr,
                            op,
                            payload,
                            deadline_ms: ts_ms.saturating_add(self.timeout_ms),
                        };
                        self.waiting.insert(fid, fiber);
                        self.try_submit_lfs(item, ts_ms);
                        return;
                    }
                },
            }
        }
    }

    fn try_submit_lfs(&mut self, item: QueuedLfsOp, ts_ms: u64) {
        if let std::collections::btree_map::Entry::Vacant(e) = self.lfs_sessions.entry(item.addr) {
            match open_lfs_session(
                item.addr,
                self.shared_ring.as_ref(),
                self.auth_token.as_deref(),
            ) {
                Ok(session) => {
                    e.insert(session);
                }
                Err(err) => {
                    self.resume_fiber(item.fiber_id, FsFiberOutcome::Lfs(Err(err)), ts_ms);
                    return;
                }
            }
        }
        let session = self
            .lfs_sessions
            .get_mut(&item.addr)
            .expect("lfs session inserted");
        let res = if item.payload.len() > STREAM_THRESHOLD {
            session.submit_stream_idempotent(
                item.op,
                0,
                0,
                &item.payload,
                self.timeout_ms,
                ts_ms,
                false,
            )
        } else {
            session.submit_small(item.op, 0, 0, &item.payload, self.timeout_ms, ts_ms, false)
        };
        match res {
            Ok(req_id) => {
                self.lfs_pending.insert(
                    (item.addr, req_id),
                    ActiveLfsOp {
                        fiber_id: item.fiber_id,
                        deadline_ms: item.deadline_ms,
                        stream_buf: Vec::new(),
                    },
                );
            }
            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                self.lfs_queued.push_back(item);
            }
            Err(e) => {
                self.resume_fiber(
                    item.fiber_id,
                    FsFiberOutcome::Lfs(Err(FsClientError::Submit(format!("{e:?}")))),
                    ts_ms,
                );
            }
        }
    }
}
