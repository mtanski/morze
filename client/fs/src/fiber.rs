//! Single-threaded stackful fiber scheduler for the `morze` distributed filesystem.
//!
//! [`FiberFsReactor`] drives `cnode`, `snode`, and `lfsnode` Shinkansen sessions
//! cooperatively on one thread (optionally sharing a caller-owned [`laneio::Ring`])
//! with zero cross-thread locks and zero blocking sleeps.

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use cnode::map::{ClusterMap, PoolId, ProtectionSpec};
use cnode::wire::Anchor;
use laneio::Ring;
use morze_cnode_client::{
    CnodeClient, CnodeClientCore, CnodeCompletion, CnodeOp, CnodeOpId, CnodeOutcome,
};
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, SnodeFiberOp,
};
use reactor::fiber::{GenericFiber, GenericFiberApi, GenericFiberStatus};
use shinkansen::bearer::BatchIoUring;

use crate::async_helpers::{anchor_auth_bytes, parse_anchor_addrs, FsSharedRouting};
pub use crate::fiber_client::FiberFsClient;
use crate::lfs_core::{LfsCompletion, LfsOpId, LfsRpcCore};
use crate::{FsClientError, DEFAULT_TIMEOUT_MS};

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

/// Non-blocking single-threaded cooperative scheduler driving [`FiberFsClient`]
/// fibers across `cnode`, `snode` (Replicate, EC, and Uniform LRC), and `lfsnode`.
pub struct FiberFsReactor<R: 'static = ()> {
    cnode: CnodeClientCore<BatchIoUring>,
    snode: AsyncSnodeClient<BatchIoUring>,
    lfs: LfsRpcCore<BatchIoUring>,
    routing: Rc<RefCell<FsSharedRouting>>,
    next_fiber_id: u64,
    waiting: HashMap<u64, GenericFiber<FsFiberOp, FsFiberOutcome, R>>,
    cnode_to_fiber: HashMap<CnodeOpId, u64>,
    snode_to_fiber: HashMap<AsyncSnodeOpId, u64>,
    lfs_to_fiber: HashMap<LfsOpId, u64>,
    finished: Vec<R>,
    cnode_done: Vec<CnodeCompletion>,
    snode_done: Vec<AsyncSnodeCompletion>,
    lfs_done: Vec<LfsCompletion>,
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
        let lfs = LfsRpcCore::new_iouring(auth_token, DEFAULT_TIMEOUT_MS);
        Ok(Self::from_parts(cnode, snode, lfs))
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
        let lfs = LfsRpcCore::on_ring(ring, auth_token, DEFAULT_TIMEOUT_MS);
        Ok(Self::from_parts(cnode, snode, lfs))
    }

    fn from_parts(
        cnode: CnodeClientCore<BatchIoUring>,
        snode: AsyncSnodeClient<BatchIoUring>,
        lfs: LfsRpcCore<BatchIoUring>,
    ) -> Self {
        Self {
            cnode,
            snode,
            lfs,
            routing: Rc::new(RefCell::new(FsSharedRouting::new())),
            next_fiber_id: 1,
            waiting: HashMap::new(),
            cnode_to_fiber: HashMap::new(),
            snode_to_fiber: HashMap::new(),
            lfs_to_fiber: HashMap::new(),
            finished: Vec::new(),
            cnode_done: Vec::new(),
            snode_done: Vec::new(),
            lfs_done: Vec::new(),
        }
    }

    /// Override the per-RPC timeout in milliseconds for `cnode`, `snode`, and `lfsnode`.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.cnode = self.cnode.with_timeout_ms(timeout_ms);
        self.snode = self.snode.with_timeout_ms(timeout_ms);
        self.lfs.set_timeout_ms(timeout_ms);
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
        let mut fiber =
            GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, FsFiberOp, FsFiberOutcome>| {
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

        self.lfs_done.clear();
        let mut lfs_done = std::mem::take(&mut self.lfs_done);
        self.lfs.poll_into(ts_ms, &mut lfs_done);
        for LfsCompletion { op_id, result, .. } in lfs_done.drain(..) {
            if let Some(fid) = self.lfs_to_fiber.remove(&op_id) {
                self.resume_fiber(fid, FsFiberOutcome::Lfs(result), ts_ms);
            }
        }
        self.lfs_done = lfs_done;

        self.finished.len() - before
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
        self.lfs.wait_on_ring(min_complete, timeout_us)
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
                        let op_id = self.lfs.submit(addr, op, payload, ts_ms);
                        self.waiting.insert(fid, fiber);
                        self.lfs_to_fiber.insert(op_id, fid);
                        return;
                    }
                },
            }
        }
    }
}
