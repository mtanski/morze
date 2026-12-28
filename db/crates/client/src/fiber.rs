//! Non-blocking single-threaded stackful fiber client for `morzedb`.
//!
//! [`FiberDbReactor`] shares a caller-owned `Arc<laneio::Ring>` via
//! [`DbPeerCore<BatchIoUring>`] and drives straight-line [`FiberDbClient`]
//! coroutines using `reactor::fiber::GenericFiber` with zero `Mutex`/`RwLock`
//! and zero blocking sleeps.
//!
//! All `ts_ms` parameters passed to [`FiberDbReactor::spawn`] and
//! [`FiberDbReactor::drive_once`] are Unix-epoch milliseconds matching
//! `morze_client_core::now_ms()` and `dbnode`'s server clock.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use laneio::Ring;
use morzedb_proto::{RpcRequest, RpcResponse};
use reactor::fiber::{GenericFiber, GenericFiberApi, GenericFiberStatus};
use shinkansen::bearer::BatchIoUring;

use crate::config::{mint_client_instance_id, DbClientConfig, RetryPolicy};
use crate::error::DbClientError;
pub use crate::fiber_client::FiberDbClient;
use crate::peer_core::{DbPeerCompletion, DbPeerCore, DbPeerOpId};
use crate::router::RouteTable;

/// Operation yielded by a fiber running inside [`FiberDbReactor`].
#[derive(Debug, Clone)]
pub enum DbFiberOp {
    Call {
        addr: SocketAddr,
        request: RpcRequest,
        require_auth: bool,
    },
}

/// Terminal outcome resumed back into a fiber running inside [`FiberDbReactor`].
#[derive(Debug)]
pub enum DbFiberOutcome {
    Response(Result<RpcResponse, DbClientError>),
}

pub(crate) struct FiberSharedState {
    pub(crate) client_instance_id: u64,
    next_request_id: Cell<u64>,
    pub(crate) seed_addrs: Vec<SocketAddr>,
    pub(crate) route_sync_limit: u32,
    pub(crate) retry_policy: RetryPolicy,
    pub(crate) router: RefCell<RouteTable>,
}

impl FiberSharedState {
    fn new(config: &DbClientConfig) -> Self {
        Self {
            client_instance_id: mint_client_instance_id(),
            next_request_id: Cell::new(1),
            seed_addrs: config.seed_addrs.clone(),
            route_sync_limit: config.route_sync_limit,
            retry_policy: config.retry_policy(),
            router: RefCell::new(RouteTable::new()),
        }
    }

    pub(crate) fn alloc_request_id(&self) -> u64 {
        let mut id = self.next_request_id.get();
        if id == 0 {
            id = 1;
        }
        let next = id.wrapping_add(1);
        self.next_request_id.set(if next == 0 { 1 } else { next });
        id
    }
}

/// Non-blocking single-threaded cooperative scheduler for `morzedb` RPC fibers.
pub struct FiberDbReactor<R: 'static = ()> {
    core: DbPeerCore<BatchIoUring>,
    shared: Rc<FiberSharedState>,
    op_to_fiber: HashMap<DbPeerOpId, u64>,
    waiting: HashMap<u64, GenericFiber<DbFiberOp, DbFiberOutcome, R>>,
    ready: VecDeque<(u64, DbFiberOutcome)>,
    next_fiber_id: u64,
    finished: Vec<R>,
    completions_scratch: Vec<DbPeerCompletion>,
}

impl<R: 'static> FiberDbReactor<R> {
    /// Construct a reactor sharing a caller-owned `Arc<laneio::Ring>`.
    pub fn new(config: DbClientConfig, ring: Arc<Ring>) -> Result<Self, DbClientError> {
        config.validate()?;
        let core = DbPeerCore::on_ring(
            ring,
            config.tenant_id.clone(),
            config.auth_token.clone(),
            config.transport_auth_token.clone(),
            config.request_timeout,
        );
        Ok(Self::from_parts(config, core))
    }

    /// Construct a standalone reactor owning its own `BatchIoUring` rings.
    pub fn standalone(config: DbClientConfig) -> Result<Self, DbClientError> {
        config.validate()?;
        let core = DbPeerCore::new_iouring(
            config.tenant_id.clone(),
            config.auth_token.clone(),
            config.transport_auth_token.clone(),
            config.request_timeout,
        );
        Ok(Self::from_parts(config, core))
    }

    fn from_parts(config: DbClientConfig, core: DbPeerCore<BatchIoUring>) -> Self {
        Self {
            core,
            shared: Rc::new(FiberSharedState::new(&config)),
            op_to_fiber: HashMap::new(),
            waiting: HashMap::new(),
            ready: VecDeque::new(),
            next_fiber_id: 1,
            finished: Vec::new(),
            completions_scratch: Vec::new(),
        }
    }

    /// Client instance ID shared by fibers running in this reactor.
    pub fn client_instance_id(&self) -> u64 {
        self.shared.client_instance_id
    }

    /// Number of fibers waiting on in-flight operations.
    pub fn pending_count(&self) -> usize {
        self.waiting.len()
    }

    /// Access the cached [`RouteTable`] snapshot.
    pub fn with_route_table<T>(&self, f: impl FnOnce(&RouteTable) -> T) -> T {
        f(&self.shared.router.borrow())
    }

    /// Spawn a cooperative fiber executing straight-line `morzedb` calls.
    pub fn spawn<F>(&mut self, body: F, ts_ms: u64)
    where
        F: FnOnce(&mut FiberDbClient<'_, '_>) -> R + 'static,
    {
        let shared = Rc::clone(&self.shared);
        let mut fiber = GenericFiber::spawn(
            move |api: &mut GenericFiberApi<'_, DbFiberOp, DbFiberOutcome>| {
                let mut client = FiberDbClient::new(api, shared);
                body(&mut client)
            },
        );
        let fid = self.next_fiber_id;
        self.next_fiber_id = self.next_fiber_id.wrapping_add(1).max(1);
        let status = fiber.start();
        self.advance_fiber(fid, fiber, status, ts_ms);
    }

    /// Drive one non-blocking poll cycle across all peer sessions and queued ops.
    pub fn drive_once(&mut self, ts_ms: u64) -> usize {
        let before = self.finished.len();
        self.completions_scratch.clear();
        self.core.poll_into(ts_ms, &mut self.completions_scratch);
        for comp in self.completions_scratch.drain(..) {
            if let Some(fid) = self.op_to_fiber.remove(&comp.op_id) {
                self.ready
                    .push_back((fid, DbFiberOutcome::Response(comp.result)));
            }
        }
        self.drain_ready(ts_ms);
        self.finished.len() - before
    }

    /// Wait on the shared [`laneio::Ring`] if attached via [`Self::new`].
    pub fn wait_on_ring(&self, min_complete: u32, timeout_us: u64) -> std::io::Result<usize> {
        self.core.wait_on_ring(min_complete, timeout_us)
    }

    /// Append finished fiber return values into `out`.
    pub fn drain_finished(&mut self, out: &mut Vec<R>) {
        out.append(&mut self.finished);
    }

    /// Take all finished fiber return values since the last call.
    pub fn take_finished(&mut self) -> Vec<R> {
        std::mem::take(&mut self.finished)
    }

    fn advance_fiber(
        &mut self,
        fid: u64,
        mut fiber: GenericFiber<DbFiberOp, DbFiberOutcome, R>,
        mut status: GenericFiberStatus<DbFiberOp, R>,
        ts_ms: u64,
    ) {
        const MAX_SYNC_RESUMES_PER_STEP: usize = 16_384;
        let mut sync_resumes = 0usize;
        loop {
            match status {
                GenericFiberStatus::Done(val) => {
                    self.finished.push(val);
                    return;
                }
                GenericFiberStatus::Waiting(DbFiberOp::Call {
                    addr,
                    request,
                    require_auth,
                }) => match self.core.submit(addr, &request, require_auth, ts_ms) {
                    Ok(op_id) => {
                        self.op_to_fiber.insert(op_id, fid);
                        self.waiting.insert(fid, fiber);
                        return;
                    }
                    Err(err) => {
                        sync_resumes += 1;
                        if sync_resumes >= MAX_SYNC_RESUMES_PER_STEP {
                            self.waiting.insert(fid, fiber);
                            self.ready
                                .push_back((fid, DbFiberOutcome::Response(Err(err))));
                            return;
                        }
                        status = fiber.resume(DbFiberOutcome::Response(Err(err)));
                    }
                },
            }
        }
    }

    fn drain_ready(&mut self, ts_ms: u64) {
        let count = self.ready.len();
        for _ in 0..count {
            let Some((fid, outcome)) = self.ready.pop_front() else {
                break;
            };
            let Some(mut fiber) = self.waiting.remove(&fid) else {
                continue;
            };
            let status = fiber.resume(outcome);
            self.advance_fiber(fid, fiber, status, ts_ms);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shinkansen::bearer::MuxBearer;
    use shinkansen::client::Session;
    use shinkansen::transport::Budget;

    #[test]
    fn fiber_trampoline_handles_10000_consecutive_sync_submit_failures_without_stack_overflow() {
        const ITERS: usize = 10_000;
        let addr: SocketAddr = "127.0.0.1:1".parse().expect("addr");
        let cfg = DbClientConfig::new(vec![addr]);

        let handle = std::thread::Builder::new()
            .name("fiber-trampoline-test".to_string())
            .stack_size(512 * 1024)
            .spawn(move || {
                let mut reactor: FiberDbReactor<usize> =
                    FiberDbReactor::standalone(cfg).expect("reactor");
                // Insert a server-direction session so `peer.session.submit` fails
                // synchronously with `SubmitError::WrongDirection` on every call.
                let bearer =
                    BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 128).expect("bind");
                let mux = MuxBearer::new(bearer);
                let session = Session::server(mux, Budget::new(1, 128));
                reactor.core.insert_session_for_test(addr, session);

                reactor.spawn(
                    move |client| {
                        let mut failures = 0usize;
                        for _ in 0..ITERS {
                            match client.call(addr, RpcRequest::Health, false) {
                                Err(_) => failures += 1,
                                Ok(_) => panic!("unexpected ok response"),
                            }
                        }
                        failures
                    },
                    1,
                );
                for _ in 0..=ITERS {
                    if reactor.pending_count() == 0 {
                        break;
                    }
                    reactor.drive_once(1);
                }
                assert_eq!(reactor.pending_count(), 0);
                reactor.take_finished()
            })
            .expect("spawn test thread");
        let finished = handle.join().expect("test thread must not overflow stack");
        assert_eq!(finished, vec![ITERS]);
    }

    #[test]
    fn fiber_yields_when_synchronous_failures_exceed_step_budget() {
        let addr: SocketAddr = "127.0.0.1:1".parse().expect("addr");
        let cfg = DbClientConfig::new(vec![addr]);
        let mut reactor: FiberDbReactor<()> = FiberDbReactor::standalone(cfg).expect("reactor");

        let attempts = Rc::new(Cell::new(0usize));
        let attempts_fiber = Rc::clone(&attempts);
        reactor.spawn(
            move |client| {
                // Exceeds `MAX_TEXT_FIELD_BYTES` so `core.submit` fails synchronously
                // inside `encode_rpc_payload` on every call.
                let bad_req = RpcRequest::Hello {
                    auth_token: Vec::new(),
                    tenant_id: "x".repeat(morzedb_proto::MAX_TEXT_FIELD_BYTES + 1),
                };
                loop {
                    attempts_fiber.set(attempts_fiber.get() + 1);
                    let _ = client.call(addr, bad_req.clone(), false);
                }
            },
            1,
        );
        assert_eq!(reactor.pending_count(), 1);
        assert_eq!(attempts.get(), 16_384);
        assert!(reactor.take_finished().is_empty());

        let finished_now = reactor.drive_once(1);
        assert_eq!(finished_now, 0);
        assert_eq!(reactor.pending_count(), 1);
        assert_eq!(attempts.get(), 32_768);
    }
}
