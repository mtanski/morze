//! Stackful fibers for the lane reactor: business logic that reads as
//! straight-line code, built on `corosensei`.
//!
//! The lane reactor stays the scheduler. A fiber is business logic (a
//! disk op, an op handler) that yields small [`FiberOp`]s to the
//! reactor when it needs the wire or a timer; the reactor performs
//! them -- with its own batching -- and resumes the fiber with the
//! [`FiberResult`]. To the body this looks like a blocking call; to
//! the reactor it is one more suspend, and sends from every fiber on
//! the lane still leave in one batch (see the session bridge's
//! collected-send flush in shinkansen's reactor module).
//!
//! Panics inside a fiber unwind through `corosensei` (its
//! unwind-on-drop contract): a panicking body surfaces as a panic in
//! `poll`/`resume_with` on the lane thread, like any task panic. There
//! is no error status. Coroutines are thread-bound (they own a stack):
//! a [`Fiber`] is `!Send`, so a fiber set belongs to exactly one lane
//! thread. Dropping a suspended fiber unwinds it safely -- lanes just
//! drop finished and waiting fibers on shutdown; no custom `Drop`
//! needed.
//!
//! Stacks are POOLED per thread (`PooledStack` below): corosensei's
//! default stack mmaps + munmaps on every spawn/drop -- measured as
//! the dominant fiber cost at churn rates (a client driver spawning
//! one fiber per request paid two syscalls per chunk). Pool blocks
//! are reused across fibers on the same lane thread; the pool is
//! capped and excess blocks unmap on return.

use corosensei::stack::{Stack, StackPointer};
use corosensei::{Coroutine, CoroutineResult, Yielder};
use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};

/// Usable size of one pooled fiber stack (excluding the guard page),
/// matching corosensei's default.
const POOLED_STACK_SIZE: usize = 1024 * 1024;
/// Max pooled blocks kept per thread; excess returns munmap.
const STACK_POOL_MAX: usize = 64;

fn page_size() -> usize {
    static PAGE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *PAGE.get_or_init(|| {
        let p = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        assert!(p.is_power_of_two() && p > 0);
        p
    })
}

/// A corosensei stack backed by a thread-local pool of mmap blocks:
/// taken on spawn, returned on drop (or unmapped past the cap).
/// SAFETY (Stack trait): the mapping has a PROT_NONE guard page at
/// the low end and the usable region is RW; base is page-aligned
/// top, limit is just above the guard.
struct PooledStack {
    ptr: *mut u8,
    mmap_len: usize,
}

struct StackPool(Vec<(*mut u8, usize)>);

impl Drop for StackPool {
    fn drop(&mut self) {
        for (ptr, len) in self.0.drain(..) {
            // SAFETY: pooled blocks are exclusively ours.
            unsafe { libc::munmap(ptr.cast(), len) };
        }
    }
}

thread_local! {
    static STACK_POOL: RefCell<StackPool> = const { RefCell::new(StackPool(Vec::new())) };
}

impl PooledStack {
    fn take() -> Self {
        let pooled = STACK_POOL.with(|pool| pool.borrow_mut().0.pop());
        if let Some((ptr, mmap_len)) = pooled {
            return Self { ptr, mmap_len };
        }
        let page = page_size();
        let mmap_len = (POOLED_STACK_SIZE + page + page - 1) & !(page - 1);
        let ptr = unsafe {
            let p = libc::mmap(
                std::ptr::null_mut(),
                mmap_len,
                libc::PROT_NONE,
                libc::MAP_ANONYMOUS | libc::MAP_PRIVATE,
                -1,
                0,
            );
            assert_ne!(p, libc::MAP_FAILED, "pool stack mmap failed");
            let rc = libc::mprotect(
                p.add(page).cast(),
                mmap_len - page,
                libc::PROT_READ | libc::PROT_WRITE,
            );
            assert_eq!(rc, 0, "pool stack mprotect failed");
            p.cast::<u8>()
        };
        Self { ptr, mmap_len }
    }
}

impl Drop for PooledStack {
    fn drop(&mut self) {
        let munmap = STACK_POOL
            .try_with(|pool| {
                let mut pool = pool.borrow_mut();
                if pool.0.len() < STACK_POOL_MAX {
                    pool.0.push((self.ptr, self.mmap_len));
                    false
                } else {
                    true
                }
            })
            .unwrap_or(true);
        if munmap {
            // SAFETY: exclusively ours, coroutine already gone.
            unsafe { libc::munmap(self.ptr.cast(), self.mmap_len) };
        }
    }
}

// SAFETY: see PooledStack doc -- guard page + RW usable region,
// base/limit page-aligned per the trait contract.
unsafe impl Stack for PooledStack {
    fn base(&self) -> StackPointer {
        StackPointer::new((self.ptr as usize + self.mmap_len) & !(STACK_ALIGNMENT - 1))
            .expect("stack base nonzero")
    }

    fn limit(&self) -> StackPointer {
        StackPointer::new(self.ptr as usize + page_size()).expect("stack limit nonzero")
    }
}

use corosensei::stack::STACK_ALIGNMENT;

/// What a fiber asks its lane reactor to do when it suspends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FiberOp {
    /// Hand this datagram to the wire (the reactor batches it with
    /// everything else the lane sends this round).
    Send {
        to: std::net::SocketAddr,
        data: Vec<u8>,
    },
    /// Wake me no sooner than `deadline_ms` (monotonic milliseconds
    /// since the reactor's epoch, matching the executor's `now` parameter).
    Timer {
        deadline_ms: u64,
    },
    /// Submit one RPC through the lane's session and park until its
    /// reply lands (or `deadline_ms`, a RELATIVE timeout, passes).
    /// The session driver owns submit/credit handling: a call that
    /// cannot submit yet (window full) stays parked and is retried
    /// by the driver each round.
    Call {
        tag: u8,
        payload: Vec<u8>,
        deadline_ms: u64,
    },
    /// Submit one streamed RPC (`submit_stream` semantics: the
    /// request may fragment, replies arrive as chunks). Resumed
    /// first with [`FiberResult::Submitted`] carrying the request
    /// id; chunks then arrive via [`FiberOp::StreamNext`].
    CallStream {
        tag: u8,
        payload: Vec<u8>,
        deadline_ms: u64,
    },
    /// Take the next chunk of a streamed call's reply: resumes with
    /// [`FiberResult::Chunk`], [`FiberResult::StreamEnd`], a terminal
    /// error `Reply`, or `TimedOut`.
    StreamNext {
        request_id: u64,
    },
}

/// One RPC reply as the fiber sees it: the wire status/code/body,
/// already demultiplexed from the session's event stream. Server
/// errors are DATA (`status != 0`), not Rust errors -- business
/// logic branches on them like any other reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcReply {
    /// 0 = Ok, 1 = Error, 2 = UnknownOp (wire status byte).
    pub status: u8,
    pub code: u16,
    pub body: bytes::Bytes,
}

/// What the reactor hands back when the op completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FiberResult {
    /// Bytes accepted by the kernel/bearer.
    Sent(usize),
    /// The timer deadline passed.
    TimedOut,
    /// The lane is shutting down; finish fast.
    Stopped,
    /// An RPC call completed with this reply.
    Reply(RpcReply),
    /// A streamed RPC call was submitted; carries its request id.
    Submitted(u64),
    /// One chunk of a streamed reply.
    Chunk(bytes::Bytes),
    /// The streamed reply finished (all chunks delivered).
    StreamEnd,
}

/// The lane is shutting down: business logic should return early. The
/// `?` on `send`/`sleep_until` propagates it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FiberStop;

/// An RPC call failed before a reply existed: timed out, or the
/// server answered with an error status (carried in `Server`).
/// Server DATA errors (status != 0 on a completed reply) come back
/// as `Ok(RpcReply)` from `call` -- business logic branches on
/// status there; `Server` is only for streamed terminal errors
/// surfacing through `next_chunk`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FiberRpcError {
    Stop(FiberStop),
    TimedOut,
    Server { status: u8, code: u16, body: bytes::Bytes },
}

impl From<FiberStop> for FiberRpcError {
    fn from(stop: FiberStop) -> Self {
        FiberRpcError::Stop(stop)
    }
}

/// The handle a fiber body uses to suspend: one method per op. Each
/// call parks the fiber until the reactor resumes it with the op's
/// result; `Stopped` comes back as [`FiberStop`].
pub struct FiberApi<'a> {
    yielder: &'a Yielder<FiberResult, FiberOp>,
}

impl<'a> FiberApi<'a> {
    fn suspend_map(&self, op: FiberOp) -> Result<FiberResult, FiberStop> {
        assert!(
            !crate::cell::has_active_lane_cell_borrow(),
            "cannot yield fiber while a LaneCell borrow is active"
        );
        match self.yielder.suspend(op) {
            FiberResult::Stopped => Err(FiberStop),
            r => Ok(r),
        }
    }

    /// Hand one datagram to the lane's wire. Suspends; returns the
    /// byte count the reactor reported (bytes accepted by the
    /// kernel/bearer) or [`FiberStop`] when the lane is shutting down.
    pub fn send(&self, to: std::net::SocketAddr, data: Vec<u8>) -> Result<usize, FiberStop> {
        match self.suspend_map(FiberOp::Send { to, data }) {
            Ok(FiberResult::Sent(n)) => Ok(n),
            // The only non-Stop result a Send op gets back is Sent.
            Ok(_) => unreachable!("a Send op is resumed with Sent or Stopped"),
            Err(stop) => Err(stop),
        }
    }

    /// Sleep until `deadline_ms` (millis since UNIX_EPOCH). Suspends;
    /// returns when the deadline passed, or [`FiberStop`] when the
    /// lane is shutting down first.
    pub fn sleep_until(&self, deadline_ms: u64) -> Result<(), FiberStop> {
        match self.suspend_map(FiberOp::Timer { deadline_ms }) {
            Ok(FiberResult::TimedOut) => Ok(()),
            // The only non-Stop result a Timer op gets back is TimedOut.
            Ok(_) => unreachable!("a Timer op is resumed with TimedOut or Stopped"),
            Err(stop) => Err(stop),
        }
    }

    /// One RPC through the lane's session: submit and suspend until
    /// the reply lands. `deadline_ms` is a relative timeout. A
    /// server error STATUS is data (`Ok(reply)` with status != 0);
    /// `Err` is only stop/timeout.
    pub fn call(
        &self,
        tag: u8,
        payload: Vec<u8>,
        deadline_ms: u64,
    ) -> Result<RpcReply, FiberRpcError> {
        match self.suspend_map(FiberOp::Call {
            tag,
            payload,
            deadline_ms,
        })? {
            FiberResult::Reply(reply) => Ok(reply),
            FiberResult::TimedOut => Err(FiberRpcError::TimedOut),
            other => unreachable!("a Call op is resumed with Reply/TimedOut, got {other:?}"),
        }
    }

    /// Submit a streamed RPC and return its request id (the submit
    /// suspends only until the session accepts it). Chunks arrive
    /// via [`Self::next_chunk`].
    pub fn call_stream(
        &self,
        tag: u8,
        payload: Vec<u8>,
        deadline_ms: u64,
    ) -> Result<u64, FiberRpcError> {
        match self.suspend_map(FiberOp::CallStream {
            tag,
            payload,
            deadline_ms,
        })? {
            FiberResult::Submitted(request_id) => Ok(request_id),
            FiberResult::TimedOut => Err(FiberRpcError::TimedOut),
            FiberResult::Reply(reply) => Err(FiberRpcError::Server {
                status: reply.status,
                code: reply.code,
                body: reply.body,
            }),
            other => unreachable!("a CallStream op is resumed with Submitted/TimedOut/Reply, got {other:?}"),
        }
    }

    /// The next chunk of a streamed reply: `Ok(Some(body))` per unit,
    /// `Ok(None)` at stream end, `Err(Server)` on a terminal error
    /// unit, `Err(TimedOut)` past the call's deadline.
    pub fn next_chunk(&self, request_id: u64) -> Result<Option<bytes::Bytes>, FiberRpcError> {
        match self.suspend_map(FiberOp::StreamNext { request_id })? {
            FiberResult::Chunk(body) => Ok(Some(body)),
            FiberResult::StreamEnd => Ok(None),
            FiberResult::TimedOut => Err(FiberRpcError::TimedOut),
            FiberResult::Reply(reply) => Err(FiberRpcError::Server {
                status: reply.status,
                code: reply.code,
                body: reply.body,
            }),
            other => unreachable!("a StreamNext op is resumed with Chunk/StreamEnd/Reply/TimedOut, got {other:?}"),
        }
    }
}

/// What a fiber tells the scheduler after one poll or resume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FiberStatus {
    /// The fiber parked on this op; the reactor owns it now.
    Waiting(FiberOp),
    /// The fiber's body returned; the fiber is done.
    Done,
}

/// What a fiber body returns. Advisory only: completion is what
/// matters, the Result is the `?` path for [`FiberStop`].
pub type FiberBody = Result<(), FiberStop>;

enum FiberState {
    Fresh,
    Waiting(FiberOp),
    Finished,
}

/// One stackful fiber: a body plus its coroutine, owned by one lane.
pub struct Fiber {
    co: Coroutine<FiberResult, FiberOp, (), PooledStack>,
    state: FiberState,
}

impl Fiber {
    /// Spawn a fiber. The body gets a [`FiberApi`] and reads as
    /// straight-line code:
    ///
    /// ```ignore
    /// Fiber::new(|fiber| {
    ///     let n = fiber.send(peer, data)?;
    ///     fiber.sleep_until(deadline_ms)?;
    ///     Ok(())
    /// })
    /// ```
    pub fn new<F>(body: F) -> Self
    where
        F: FnOnce(&FiberApi<'_>) -> FiberBody + 'static,
    {
        Self {
            co: Coroutine::with_stack(PooledStack::take(), move |yielder: &Yielder<FiberResult, FiberOp>, _resume: FiberResult| {
                let api = FiberApi { yielder };
                // The body's Result is advisory (FiberStop
                // propagation); completion is what matters.
                let _ = body(&api);
            }),
            state: FiberState::Fresh,
        }
    }

    /// Map one coroutine transition onto a scheduler status.
    fn map(r: CoroutineResult<FiberOp, ()>) -> FiberStatus {
        match r {
            CoroutineResult::Yield(op) => FiberStatus::Waiting(op),
            CoroutineResult::Return(()) => FiberStatus::Done,
        }
    }

    /// Poll the fiber at `now` (millis since UNIX_EPOCH). A fresh
    /// fiber runs to its first yield; a fiber waiting on a due timer
    /// is resumed with [`FiberResult::TimedOut`]; a fiber waiting on a
    /// Send is left alone (the driving task decides when the send is
    /// performed).
    ///
    /// Callers that only need to inspect a parked fiber should prefer
    /// [`Self::peek_waiting`] / [`Self::is_waiting`] to avoid cloning
    /// [`FiberOp`] payloads (such as `Vec<u8>` buffers).
    pub fn poll(&mut self, now: u64) -> FiberStatus {
        match std::mem::replace(&mut self.state, FiberState::Finished) {
            FiberState::Fresh => {
                // The resume value on the FIRST poll is unspecified
                // and ignored by the closure: the body has not
                // suspended yet, so there is no result to feed it.
                // Bodies must not match on it.
                let status = Self::map(self.co.resume(FiberResult::Stopped));
                self.state = match &status {
                    FiberStatus::Waiting(op) => FiberState::Waiting(op.clone()),
                    FiberStatus::Done => FiberState::Finished,
                };
                status
            }
            FiberState::Waiting(FiberOp::Timer { deadline_ms }) => {
                if now >= deadline_ms {
                    let status = Self::map(self.co.resume(FiberResult::TimedOut));
                    self.state = match &status {
                        FiberStatus::Waiting(op) => FiberState::Waiting(op.clone()),
                        FiberStatus::Done => FiberState::Finished,
                    };
                    status
                } else {
                    // Not due: leave the fiber parked on its timer.
                    self.state = FiberState::Waiting(FiberOp::Timer { deadline_ms });
                    FiberStatus::Waiting(FiberOp::Timer { deadline_ms })
                }
            }
            // The reactor decides when a Send goes out; polling does
            // not resume it.
            waiting @ FiberState::Waiting(_) => {
                self.state = waiting;
                match &self.state {
                    FiberState::Waiting(op) => FiberStatus::Waiting(op.clone()),
                    _ => unreachable!("the matched arm is a Waiting"),
                }
            }
            FiberState::Finished => FiberStatus::Done,
        }
    }

    /// The reactor performed the fiber's op (e.g. it sent the batch);
    /// feed the outcome in.
    pub fn resume_with(&mut self, result: FiberResult) -> FiberStatus {
        match std::mem::replace(&mut self.state, FiberState::Finished) {
            FiberState::Waiting(_) => {
                let status = Self::map(self.co.resume(result));
                self.state = match &status {
                    FiberStatus::Waiting(op) => FiberState::Waiting(op.clone()),
                    FiberStatus::Done => FiberState::Finished,
                };
                status
            }
            fresh_or_done => {
                // A resume without a pending op is a scheduler bug;
                // the fiber keeps whatever state it had.
                self.state = fresh_or_done;
                match &self.state {
                    FiberState::Waiting(op) => FiberStatus::Waiting(op.clone()),
                    FiberState::Finished => FiberStatus::Done,
                    FiberState::Fresh => FiberStatus::Done,
                }
            }
        }
    }

    /// The op this fiber is parked on, if any.
    pub fn pending_op(&self) -> Option<&FiberOp> {
        match &self.state {
            FiberState::Waiting(op) => Some(op),
            _ => None,
        }
    }

    /// Borrow the op a parked fiber is waiting on without cloning it.
    #[inline]
    pub fn peek_waiting(&self) -> Option<&FiberOp> {
        self.pending_op()
    }

    /// Whether the fiber is currently parked waiting on an op.
    #[inline]
    pub fn is_waiting(&self) -> bool {
        matches!(self.state, FiberState::Waiting(_))
    }

    /// Whether the body has returned.
    pub fn is_done(&self) -> bool {
        matches!(self.state, FiberState::Finished)
    }
}

/// Scheduler-facing transition returned by [`GenericFiber::start`]
/// and [`GenericFiber::resume`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenericFiberStatus<Op, R> {
    /// The fiber yielded `Op` and is suspended until resumed.
    Waiting(Op),
    /// The fiber body returned `R`; the fiber is finished.
    Done(R),
}

/// Handle passed to a [`GenericFiber`] body to suspend on an
/// arbitrary protocol-specific operation `Op` and receive `Res`.
pub struct GenericFiberApi<'a, Op, Res> {
    yielder: &'a Yielder<Option<Res>, Op>,
}

impl<'a, Op, Res> GenericFiberApi<'a, Op, Res> {
    /// Suspend the current fiber with `op` and return the `Res`
    /// provided by the lane scheduler on the next `resume`.
    #[inline]
    pub fn yield_op(&mut self, op: Op) -> Res {
        assert!(
            !crate::cell::has_active_lane_cell_borrow(),
            "cannot yield fiber while a LaneCell borrow is active"
        );
        self.yielder
            .suspend(op)
            .expect("GenericFiber resumed with None after start")
    }
}

enum GenericFiberState {
    Fresh,
    Waiting,
    Finished,
}

/// Reusable stackful fiber parameterized over protocol operation
/// (`Op`), completion result (`Res`), and return value (`R`).
///
/// Shares the thread-local [`PooledStack`] pool with [`Fiber`] so
/// pooled 1 MiB stacks are reused across all fibers on the lane
/// thread with zero extra `mmap`/`munmap` overhead.
pub struct GenericFiber<Op, Res, R> {
    co: Coroutine<Option<Res>, Op, R, PooledStack>,
    state: GenericFiberState,
}

impl<Op: 'static, Res: 'static, R: 'static> GenericFiber<Op, Res, R> {
    /// Spawn a new generic fiber backed by a pooled 1 MiB stack.
    pub fn spawn<F>(body: F) -> Self
    where
        F: FnOnce(&mut GenericFiberApi<'_, Op, Res>) -> R + 'static,
    {
        Self {
            co: Coroutine::with_stack(
                PooledStack::take(),
                move |yielder: &Yielder<Option<Res>, Op>, _initial: Option<Res>| {
                    let mut api = GenericFiberApi { yielder };
                    body(&mut api)
                },
            ),
            state: GenericFiberState::Fresh,
        }
    }

    fn map(r: CoroutineResult<Op, R>) -> GenericFiberStatus<Op, R> {
        match r {
            CoroutineResult::Yield(op) => GenericFiberStatus::Waiting(op),
            CoroutineResult::Return(val) => GenericFiberStatus::Done(val),
        }
    }

    /// Run a freshly spawned fiber until its first yield or return.
    ///
    /// Panics if called on a fiber that has already been started.
    pub fn start(&mut self) -> GenericFiberStatus<Op, R> {
        assert!(
            matches!(self.state, GenericFiberState::Fresh),
            "GenericFiber::start called on a non-fresh fiber"
        );
        self.state = GenericFiberState::Finished;
        let status = Self::map(self.co.resume(None));
        if matches!(status, GenericFiberStatus::Waiting(_)) {
            self.state = GenericFiberState::Waiting;
        }
        status
    }

    /// Resume a suspended fiber with `res` until its next yield or
    /// return.
    ///
    /// Panics if the fiber is not currently waiting.
    pub fn resume(&mut self, res: Res) -> GenericFiberStatus<Op, R> {
        assert!(
            matches!(self.state, GenericFiberState::Waiting),
            "GenericFiber::resume called on a fiber that is not waiting"
        );
        self.state = GenericFiberState::Finished;
        let status = Self::map(self.co.resume(Some(res)));
        if matches!(status, GenericFiberStatus::Waiting(_)) {
            self.state = GenericFiberState::Waiting;
        }
        status
    }

    /// Whether the fiber body has returned.
    #[inline]
    pub fn is_done(&self) -> bool {
        matches!(self.state, GenericFiberState::Finished)
    }
}

/// Single-thread cooperative FIFO wait queue of fiber IDs with
/// duplicate suppression. Zero `Mutex`/atomic overhead; designed for
/// lane-local cooperative locks (such as `ShardLock`).
#[derive(Debug, Default)]
pub struct WaitQueue {
    queue: VecDeque<u64>,
    queued: HashSet<u64>,
}

impl WaitQueue {
    /// Create an empty wait queue.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueue `fiber_id` at the back of the FIFO queue if not
    /// already present. Returns `true` if inserted, `false` if it
    /// was already queued.
    pub fn push(&mut self, fiber_id: u64) -> bool {
        if self.queued.insert(fiber_id) {
            self.queue.push_back(fiber_id);
            true
        } else {
            false
        }
    }

    /// Dequeue the oldest waiting fiber ID.
    pub fn pop_front(&mut self) -> Option<u64> {
        let id = self.queue.pop_front()?;
        self.queued.remove(&id);
        Some(id)
    }

    /// Remove `fiber_id` if present (e.g., on cancellation/timeout).
    /// Returns `true` if removed.
    pub fn remove(&mut self, fiber_id: u64) -> bool {
        if !self.queued.remove(&fiber_id) {
            return false;
        }
        self.queue.retain(|&id| id != fiber_id);
        true
    }

    /// Whether `fiber_id` is currently waiting in the queue.
    #[inline]
    pub fn contains(&self, fiber_id: u64) -> bool {
        self.queued.contains(&fiber_id)
    }

    /// Number of waiting fibers.
    #[inline]
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Whether the queue has no waiting fibers.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Drain all waiting fiber IDs in FIFO order into `out`.
    pub fn drain_all(&mut self, out: &mut Vec<u64>) {
        out.extend(self.queue.drain(..));
        self.queued.clear();
    }

    /// Remove all waiting fiber IDs.
    pub fn clear(&mut self) {
        self.queue.clear();
        self.queued.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    fn peer() -> SocketAddr {
        "127.0.0.1:9000".parse().unwrap()
    }

    #[test]
    fn fiber_yields_send_and_finishes() {
        let mut f = Fiber::new(|fiber| {
            let n = fiber.send(peer(), vec![1, 2, 3, 4, 5])?;
            assert_eq!(n, 5);
            Ok(())
        });
        assert!(f.pending_op().is_none());
        let status = f.poll(0);
        assert_eq!(
            status,
            FiberStatus::Waiting(FiberOp::Send {
                to: peer(),
                data: vec![1, 2, 3, 4, 5]
            })
        );
        assert_eq!(
            f.pending_op(),
            Some(&FiberOp::Send {
                to: peer(),
                data: vec![1, 2, 3, 4, 5]
            })
        );
        assert_eq!(f.resume_with(FiberResult::Sent(5)), FiberStatus::Done);
        assert!(f.is_done());
        assert!(f.pending_op().is_none());
        // A done fiber stays done.
        assert_eq!(f.poll(0), FiberStatus::Done);
    }

    #[test]
    fn fiber_timer_only_resumes_at_deadline() {
        let ran = std::rc::Rc::new(std::cell::Cell::new(0u32));
        let ran_in = ran.clone();
        let mut f = Fiber::new(move |fiber| {
            // One extra side effect AFTER the timer would prove a
            // resume happened; the counter below guards the suspend
            // itself.
            fiber.sleep_until(100)?;
            ran_in.set(ran_in.get() + 1);
            Ok(())
        });
        let status = f.poll(0);
        assert_eq!(status, FiberStatus::Waiting(FiberOp::Timer { deadline_ms: 100 }));
        // Long before the deadline: no resume, the body has not moved.
        assert_eq!(
            f.poll(99),
            FiberStatus::Waiting(FiberOp::Timer { deadline_ms: 100 })
        );
        assert_eq!(ran.get(), 0);
        // At the deadline the fiber is resumed and finishes.
        assert_eq!(f.poll(100), FiberStatus::Done);
        assert_eq!(ran.get(), 1);
    }

    #[test]
    fn fiber_stopped_short_circuits() {
        let sent_twice = std::rc::Rc::new(std::cell::Cell::new(false));
        let sent_in = sent_twice.clone();
        let mut f = Fiber::new(move |fiber| {
            fiber.send(peer(), vec![1])?;
            // Only reached when the first send came back non-Stop.
            let r2 = fiber.send(peer(), vec![2]);
            sent_in.set(r2.is_ok());
            Ok(())
        });
        let status = f.poll(0);
        assert!(matches!(status, FiberStatus::Waiting(FiberOp::Send { .. })));
        // The lane is shutting down: the body must return early
        // instead of issuing a second send.
        assert_eq!(f.resume_with(FiberResult::Stopped), FiberStatus::Done);
        assert!(!sent_twice.get(), "no second yield after Stop");
    }

    #[test]
    fn fresh_fiber_runs_to_first_yield_on_first_poll() {
        let mut f = Fiber::new(|fiber| {
            fiber.send(peer(), vec![9])?;
            Ok(())
        });
        // Fresh: no pending op before the first poll.
        assert!(f.pending_op().is_none());
        let status = f.poll(7);
        assert!(matches!(status, FiberStatus::Waiting(FiberOp::Send { .. })));
        assert_eq!(f.resume_with(FiberResult::Sent(1)), FiberStatus::Done);
    }

    #[test]
    fn drop_while_waiting_is_safe() {
        let mut fibers: Vec<Fiber> = Vec::new();
        for i in 0..10u8 {
            let mut f = Fiber::new(move |fiber| {
                fiber.send(peer(), vec![i])?;
                fiber.sleep_until(1_000)?;
                Ok(())
            });
            // Mid-wait: one send in, parked on it.
            let _ = f.poll(0);
            fibers.push(f);
        }
        assert_eq!(fibers.len(), 10);
        assert!(fibers.iter().all(|f| f.pending_op().is_some()));
        // Drop them all mid-wait: corosensei unwinds each suspended
        // fiber safely; nothing panics.
        drop(fibers);
    }

    #[test]
    fn generic_fiber_multi_yield_and_return() {
        #[derive(Debug, PartialEq, Eq)]
        enum Op {
            Add(u32),
            Double,
        }

        let mut f = GenericFiber::spawn(|api: &mut GenericFiberApi<'_, Op, u32>| {
            let a = api.yield_op(Op::Add(10));
            let b = api.yield_op(Op::Double);
            a + b
        });
        assert!(!f.is_done());
        assert_eq!(f.start(), GenericFiberStatus::Waiting(Op::Add(10)));
        assert!(!f.is_done());
        assert_eq!(f.resume(15), GenericFiberStatus::Waiting(Op::Double));
        assert!(!f.is_done());
        assert_eq!(f.resume(30), GenericFiberStatus::Done(45));
        assert!(f.is_done());
    }

    #[test]
    fn generic_fiber_drop_while_suspended_unwinds() {
        let dropped = std::rc::Rc::new(std::cell::Cell::new(0u32));
        struct DropGuard(std::rc::Rc<std::cell::Cell<u32>>);
        impl Drop for DropGuard {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }

        let mut fibers = Vec::new();
        for _ in 0..8 {
            let guard = DropGuard(dropped.clone());
            let mut f = GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, u32, u32>| {
                let _g = guard;
                let _ = api.yield_op(1);
                let _ = api.yield_op(2);
                0u32
            });
            assert_eq!(f.start(), GenericFiberStatus::Waiting(1));
            fibers.push(f);
        }
        assert_eq!(dropped.get(), 0);
        drop(fibers);
        assert_eq!(dropped.get(), 8, "all suspended fibers must unwind");
    }

    #[test]
    fn generic_fiber_reuses_pooled_stack() {
        // Ensure a fresh stack pool entry on this thread stays bounded
        // across many sequential GenericFiber spawns.
        let mut last_ptr = None;
        let mut reused = 0usize;
        for i in 0..16u32 {
            let mut f = GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, usize, ()>| {
                let local = i;
                let addr = (&local as *const u32) as usize;
                api.yield_op(addr);
                addr
            });
            let GenericFiberStatus::Waiting(addr) = f.start() else {
                panic!("expected Waiting");
            };
            let GenericFiberStatus::Done(addr2) = f.resume(()) else {
                panic!("expected Done");
            };
            assert_eq!(addr, addr2);
            if last_ptr == Some(addr) {
                reused += 1;
            }
            last_ptr = Some(addr);
        }
        assert!(
            reused >= 1,
            "sequential generic fibers should reuse the pooled stack"
        );
    }

    #[test]
    fn wait_queue_fifo_dedupe_and_remove() {
        let mut q = WaitQueue::new();
        assert!(q.is_empty());
        assert_eq!(q.len(), 0);
        assert!(q.push(10));
        assert!(q.push(20));
        assert!(!q.push(10), "duplicate push must return false");
        assert!(q.push(30));
        assert_eq!(q.len(), 3);
        assert!(q.contains(20));
        assert!(!q.contains(99));

        assert!(q.remove(20));
        assert!(!q.remove(20));
        assert_eq!(q.len(), 2);
        assert_eq!(q.pop_front(), Some(10));
        assert_eq!(q.pop_front(), Some(30));
        assert_eq!(q.pop_front(), None);
        assert!(q.is_empty());

        q.push(1);
        q.push(2);
        q.push(3);
        let mut drained = Vec::new();
        q.drain_all(&mut drained);
        let drained_expected = vec![1, 2, 3];
        assert_eq!(drained, drained_expected);
        assert!(q.is_empty());
    }

    #[test]
    fn generic_fiber_panic_marks_done_and_rejects_resume() {
        let mut f = GenericFiber::spawn(|api: &mut GenericFiberApi<'_, u32, u32>| {
            let _ = api.yield_op(1);
            panic!("intentional fiber panic");
        });
        assert_eq!(f.start(), GenericFiberStatus::Waiting(1));
        assert!(!f.is_done());

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = f.resume(2);
        }));
        assert!(panicked.is_err(), "panic inside fiber must unwind to caller");
        assert!(f.is_done(), "panicked fiber must be marked done");

        let resume_after = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = f.resume(3);
        }));
        assert!(
            resume_after.is_err(),
            "resuming a panicked/done fiber must panic"
        );
    }

    #[test]
    fn fiber_peek_waiting_avoids_payload_clone() {
        let mut f = Fiber::new(|fiber| {
            let _ = fiber.send(peer(), vec![42u8; 64])?;
            Ok(())
        });
        assert!(!f.is_waiting());
        assert!(f.peek_waiting().is_none());

        let _ = f.poll(0);
        assert!(f.is_waiting());
        match f.peek_waiting() {
            Some(FiberOp::Send { data, .. }) => assert_eq!(data.len(), 64),
            other => panic!("expected waiting Send op, got {other:?}"),
        }

        assert_eq!(f.resume_with(FiberResult::Sent(64)), FiberStatus::Done);
        assert!(!f.is_waiting());
        assert!(f.peek_waiting().is_none());
    }

    #[test]
    fn generic_fiber_yield_panics_while_lane_cell_borrowed() {
        let mut f = GenericFiber::spawn(|api: &mut GenericFiberApi<'_, u32, u32>| {
            let cell = crate::cell::LaneCell::new(7u32);
            let _guard = cell.borrow();
            let _ = api.yield_op(1);
        });
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = f.start();
        }));
        assert!(
            panicked.is_err(),
            "yielding with an active LaneCell borrow must panic"
        );
        assert!(
            !crate::cell::has_active_lane_cell_borrow(),
            "guard drop during unwind must clear borrow depth"
        );
    }

    #[test]
    fn generic_fiber_yield_panics_while_lane_cell_mut_borrowed() {
        let mut f = GenericFiber::spawn(|api: &mut GenericFiberApi<'_, u32, u32>| {
            let cell = crate::cell::LaneCell::new(7u32);
            let _guard = cell.borrow_mut();
            let _ = api.yield_op(1);
        });
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = f.start();
        }));
        assert!(
            panicked.is_err(),
            "yielding with an active LaneCell mutable borrow must panic"
        );
        assert!(
            !crate::cell::has_active_lane_cell_borrow(),
            "guard drop during unwind must clear borrow depth"
        );
    }
}
