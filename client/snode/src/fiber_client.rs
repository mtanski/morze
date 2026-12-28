//! Stackful fiber adapter over [`AsyncSnodeClient`], built on
//! [`reactor::GenericFiber`].
//!
//! Runs straight-line business logic on a single thread with zero `Mutex` /
//! `RwLock` overhead and zero per-round `Vec` allocation. When constructed via
//! [`SnodeFiberReactor::on_ring`], the underlying [`AsyncSnodeClient`] attaches
//! its mux bearer(s) directly to the caller's shared [`laneio::Ring`].

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use cnode::map::{ChunkId, ClusterMap, PoolId, ProtectionSpec};
use reactor::fiber::{GenericFiber, GenericFiberApi, GenericFiberStatus};

use crate::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, SnodeClientError,
};

/// Yielded operation for a fiber driven by [`SnodeFiberReactor`].
#[derive(Debug, Clone)]
pub enum SnodeFiberOp {
    GetRange {
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: ProtectionSpec,
    },
    Put {
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: Vec<u8>,
        prot: ProtectionSpec,
    },
    Append {
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: Vec<u8>,
        prot: ProtectionSpec,
    },
    Seal {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    },
    Get {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    },
    Delete {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    },
}

/// Suspend the current fiber to execute a replicated byte-range GET.
pub fn snode_get_range(
    api: &mut GenericFiberApi<'_, SnodeFiberOp, AsyncSnodeOutcome>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    len: u32,
    prot: ProtectionSpec,
) -> Result<Vec<u8>, SnodeClientError> {
    FiberSnodeHandle::direct(api).get_range(pool_id, chunk_id, offset, len, prot)
}

/// Suspend the current fiber to execute a protected PUT.
/// Returns `(acked, degraded)` on success.
pub fn snode_put(
    api: &mut GenericFiberApi<'_, SnodeFiberOp, AsyncSnodeOutcome>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    data: Vec<u8>,
    prot: ProtectionSpec,
) -> Result<(usize, bool), SnodeClientError> {
    FiberSnodeHandle::direct(api).put(pool_id, chunk_id, data, prot)
}

/// Suspend the current fiber to execute a replicated APPEND.
/// Returns `(new_len, degraded)` on success.
pub fn snode_append(
    api: &mut GenericFiberApi<'_, SnodeFiberOp, AsyncSnodeOutcome>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    data: Vec<u8>,
    prot: ProtectionSpec,
) -> Result<(u64, bool), SnodeClientError> {
    FiberSnodeHandle::direct(api).append(pool_id, chunk_id, offset, data, prot)
}

/// Suspend the current fiber to execute a replicated SEAL.
/// Returns `final_len` on success.
pub fn snode_seal(
    api: &mut GenericFiberApi<'_, SnodeFiberOp, AsyncSnodeOutcome>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    prot: ProtectionSpec,
) -> Result<u64, SnodeClientError> {
    FiberSnodeHandle::direct(api).seal(pool_id, chunk_id, prot)
}

/// Suspend the current fiber to execute a protected GET.
pub fn snode_get(
    api: &mut GenericFiberApi<'_, SnodeFiberOp, AsyncSnodeOutcome>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    prot: ProtectionSpec,
) -> Result<Vec<u8>, SnodeClientError> {
    FiberSnodeHandle::direct(api).get(pool_id, chunk_id, prot)
}

/// Suspend the current fiber to execute a protected DELETE.
/// Returns `acked` on success.
pub fn snode_delete(
    api: &mut GenericFiberApi<'_, SnodeFiberOp, AsyncSnodeOutcome>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    prot: ProtectionSpec,
) -> Result<usize, SnodeClientError> {
    FiberSnodeHandle::direct(api).delete(pool_id, chunk_id, prot)
}

impl SnodeFiberOp {
    /// Submit this operation onto an [`AsyncSnodeClient`], returning the
    /// opaque [`AsyncSnodeOpId`] to match against future completions.
    pub fn submit_to<B: shinkansen::bearer::Bearer<Peer = std::net::SocketAddr>>(
        self,
        client: &mut AsyncSnodeClient<B>,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        match self {
            SnodeFiberOp::GetRange {
                pool_id,
                chunk_id,
                offset,
                len,
                prot,
            } => client.submit_get_range_replicated(pool_id, chunk_id, offset, len, &prot, now_ms),
            SnodeFiberOp::Put {
                pool_id,
                chunk_id,
                data,
                prot,
            } => client.submit_put_protected(pool_id, chunk_id, &data, &prot, now_ms),
            SnodeFiberOp::Append {
                pool_id,
                chunk_id,
                offset,
                data,
                prot,
            } => client.submit_append_replicated(pool_id, chunk_id, offset, &data, &prot, now_ms),
            SnodeFiberOp::Seal {
                pool_id,
                chunk_id,
                prot,
            } => client.submit_seal_replicated(pool_id, chunk_id, &prot, now_ms),
            SnodeFiberOp::Get {
                pool_id,
                chunk_id,
                prot,
            } => client.submit_get_protected(pool_id, chunk_id, &prot, now_ms),
            SnodeFiberOp::Delete {
                pool_id,
                chunk_id,
                prot,
            } => client.submit_delete_protected(pool_id, chunk_id, &prot, now_ms),
        }
    }
}

/// Composable fiber handle for issuing `snode` storage RPCs from any
/// [`GenericFiberApi`] whose op/result types embed [`SnodeFiberOp`] and
/// [`AsyncSnodeOutcome`].
pub struct FiberSnodeHandle<'a, 'y, Op, Res, Wrap, Unwrap> {
    api: &'a mut GenericFiberApi<'y, Op, Res>,
    wrap: Wrap,
    unwrap: Unwrap,
}

impl<'a, 'y>
    FiberSnodeHandle<
        'a,
        'y,
        SnodeFiberOp,
        AsyncSnodeOutcome,
        fn(SnodeFiberOp) -> SnodeFiberOp,
        fn(AsyncSnodeOutcome) -> AsyncSnodeOutcome,
    >
{
    /// Construct a handle for fibers driven directly by [`SnodeFiberReactor`].
    #[inline]
    pub fn direct(api: &'a mut GenericFiberApi<'y, SnodeFiberOp, AsyncSnodeOutcome>) -> Self {
        Self {
            api,
            wrap: std::convert::identity,
            unwrap: std::convert::identity,
        }
    }
}

impl<'a, 'y, Op, Res, Wrap, Unwrap> FiberSnodeHandle<'a, 'y, Op, Res, Wrap, Unwrap>
where
    Wrap: FnMut(SnodeFiberOp) -> Op,
    Unwrap: FnMut(Res) -> AsyncSnodeOutcome,
{
    /// Construct a handle adapting [`SnodeFiberOp`] / [`AsyncSnodeOutcome`]
    /// into outer multi-domain fiber op/result enums.
    #[inline]
    pub fn new(api: &'a mut GenericFiberApi<'y, Op, Res>, wrap: Wrap, unwrap: Unwrap) -> Self {
        Self { api, wrap, unwrap }
    }

    fn call(&mut self, op: SnodeFiberOp) -> AsyncSnodeOutcome {
        let wrapped = (self.wrap)(op);
        let res = self.api.yield_op(wrapped);
        (self.unwrap)(res)
    }

    /// Execute a replicated byte-range GET.
    pub fn get_range(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        match self.call(SnodeFiberOp::GetRange {
            pool_id,
            chunk_id,
            offset,
            len,
            prot,
        }) {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }

    /// Execute a protected PUT. Returns `(acked, degraded)`.
    pub fn put(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: Vec<u8>,
        prot: ProtectionSpec,
    ) -> Result<(usize, bool), SnodeClientError> {
        match self.call(SnodeFiberOp::Put {
            pool_id,
            chunk_id,
            data,
            prot,
        }) {
            AsyncSnodeOutcome::PutOk { acked, degraded } => Ok((acked, degraded)),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected PutOk")),
        }
    }

    /// Execute a replicated APPEND. Returns `(new_len, degraded)`.
    pub fn append(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: Vec<u8>,
        prot: ProtectionSpec,
    ) -> Result<(u64, bool), SnodeClientError> {
        match self.call(SnodeFiberOp::Append {
            pool_id,
            chunk_id,
            offset,
            data,
            prot,
        }) {
            AsyncSnodeOutcome::AppendOk { new_len, degraded } => Ok((new_len, degraded)),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected AppendOk")),
        }
    }

    /// Execute a replicated SEAL. Returns `final_len`.
    pub fn seal(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        match self.call(SnodeFiberOp::Seal {
            pool_id,
            chunk_id,
            prot,
        }) {
            AsyncSnodeOutcome::SealOk { final_len } => Ok(final_len),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected SealOk")),
        }
    }

    /// Execute a protected GET.
    pub fn get(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        match self.call(SnodeFiberOp::Get {
            pool_id,
            chunk_id,
            prot,
        }) {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }

    /// Execute a protected DELETE. Returns `acked`.
    pub fn delete(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match self.call(SnodeFiberOp::Delete {
            pool_id,
            chunk_id,
            prot,
        }) {
            AsyncSnodeOutcome::DeleteOk { acked } => Ok(acked),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected DeleteOk")),
        }
    }
}

/// Single-threaded cooperative scheduler driving [`GenericFiber`] instances
/// over an [`AsyncSnodeClient`].
pub struct SnodeFiberReactor<R: 'static> {
    client: AsyncSnodeClient,
    waiting: HashMap<AsyncSnodeOpId, GenericFiber<SnodeFiberOp, AsyncSnodeOutcome, R>>,
    finished: Vec<R>,
    completions_scratch: Vec<AsyncSnodeCompletion>,
}

impl<R: 'static> SnodeFiberReactor<R> {
    /// Wrap an existing [`AsyncSnodeClient`].
    pub fn new(client: AsyncSnodeClient) -> Self {
        Self {
            client,
            waiting: HashMap::new(),
            finished: Vec::new(),
            completions_scratch: Vec::new(),
        }
    }

    /// Construct a reactor backed by an [`AsyncSnodeClient`] sharing the
    /// caller-owned [`laneio::Ring`].
    pub fn on_ring(map: ClusterMap, ring: Arc<laneio::Ring>) -> Self {
        Self::new(AsyncSnodeClient::from_map_on_ring(map, ring))
    }

    /// Borrow the underlying [`AsyncSnodeClient`].
    pub fn client(&self) -> &AsyncSnodeClient {
        &self.client
    }

    /// Mutably borrow the underlying [`AsyncSnodeClient`].
    pub fn client_mut(&mut self) -> &mut AsyncSnodeClient {
        &mut self.client
    }

    /// Number of fibers currently parked waiting on an in-flight `snode` op.
    pub fn pending_count(&self) -> usize {
        self.waiting.len()
    }

    /// Spawn a new fiber body and run it until its first yield or completion.
    pub fn spawn<F>(&mut self, body: F, now_ms: u64)
    where
        F: FnOnce(&mut GenericFiberApi<'_, SnodeFiberOp, AsyncSnodeOutcome>) -> R + 'static,
    {
        self.submit(GenericFiber::spawn(body), now_ms);
    }

    /// Start a freshly created [`GenericFiber`] and run it until its first
    /// yield or completion.
    pub fn submit(
        &mut self,
        mut fiber: GenericFiber<SnodeFiberOp, AsyncSnodeOutcome, R>,
        now_ms: u64,
    ) {
        let status = fiber.start();
        self.advance_fiber(fiber, status, now_ms);
    }

    /// Poll [`AsyncSnodeClient`] once, resume every fiber whose op completed,
    /// and return how many fibers finished during this round.
    pub fn drive_once(&mut self, now_ms: u64) -> usize {
        let before = self.finished.len();
        self.completions_scratch.clear();
        let mut completions = std::mem::take(&mut self.completions_scratch);
        self.client.poll_into(now_ms, &mut completions);
        for completion in completions.drain(..) {
            if let Some(mut fiber) = self.waiting.remove(&completion.op_id) {
                let status = fiber.resume(completion.outcome);
                self.advance_fiber(fiber, status, now_ms);
            }
        }
        self.completions_scratch = completions;
        self.finished.len() - before
    }

    /// Append finished fiber return values into `out`, draining the internal
    /// finished buffer.
    pub fn drain_finished(&mut self, out: &mut Vec<R>) {
        out.append(&mut self.finished);
    }

    /// Take all finished fiber return values accumulated since the last drain.
    pub fn take_finished(&mut self) -> Vec<R> {
        std::mem::take(&mut self.finished)
    }

    /// Wait on the shared [`laneio::Ring`] (if attached via
    /// [`SnodeFiberReactor::on_ring`]). Returns `Ok(0)` when no shared ring
    /// is attached.
    pub fn wait_on_ring(&self, min_complete: u32, timeout_us: u64) -> io::Result<usize> {
        match self.client.shared_ring() {
            Some(ring) => ring.wait(min_complete, timeout_us),
            None => Ok(0),
        }
    }

    fn advance_fiber(
        &mut self,
        mut fiber: GenericFiber<SnodeFiberOp, AsyncSnodeOutcome, R>,
        mut status: GenericFiberStatus<SnodeFiberOp, R>,
        now_ms: u64,
    ) {
        loop {
            match status {
                GenericFiberStatus::Done(val) => {
                    self.finished.push(val);
                    return;
                }
                GenericFiberStatus::Waiting(op) => match self.submit_op(op, now_ms) {
                    Ok(op_id) => {
                        let prev = self.waiting.insert(op_id, fiber);
                        assert!(prev.is_none(), "duplicate AsyncSnodeOpId {op_id}");
                        return;
                    }
                    Err(err) => {
                        status = fiber.resume(AsyncSnodeOutcome::Error(err));
                    }
                },
            }
        }
    }

    fn submit_op(&mut self, op: SnodeFiberOp, now_ms: u64) -> Result<AsyncSnodeOpId, SnodeClientError> {
        op.submit_to(&mut self.client, now_ms)
    }
}
