//! SessionBridge + FiberTask: fibers as ordinary executor tasks.
//!
//! The unified shape: a lane executor polls three kinds of citizens
//! interchangeably -- closures (blanket `PollTask` impl), stackless
//! state machines, and fibers. A fiber becomes a task via
//! `FiberTask`, a thin adapter whose poll resumes the fiber when its
//! result slot is filled and parks it (registering interest with the
//! bridge) otherwise. The bridge -- one per session -- is itself a
//! task: it drains the submit chain fibers emitted, polls the
//! session, demuxes completions into per-fiber result slots, retries
//! credit-blocked submits, and flushes collected sends as one batch.
//! No channels and no separate driver loop: on a single lane thread
//! the shared state is an `Rc<RefCell>` whose borrows never span a
//! fiber resume.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use reactor_core::{Fiber, FiberOp, FiberResult, PollTask, RpcReply, TaskStatus};

use crate::bearer::Bearer;
use crate::client::session::Session;
use crate::config::{FxHashMap, FxHashSet};
use crate::rpc::dispatch::{Event, Reply};

/// Shared bridge state: the demux tables and queues both the bridge
/// task and every `FiberTask` touch each round.
pub struct BridgeShared {
    /// rid -> slot parked on its Call.
    pub(crate) waiting_call: FxHashMap<u64, usize>,
    /// rid -> owning fiber slot for every accepted CallStream.
    pub(crate) stream_owner: FxHashMap<u64, usize>,
    /// rid -> slot parked on StreamNext.
    pub(crate) waiting_stream: FxHashMap<u64, usize>,
    /// Buffered streamed chunks for rids whose fiber is not waiting.
    pub(crate) stream_chunks: FxHashMap<u64, VecDeque<bytes::Bytes>>,
    /// Terminal error replies for streams (delivered once, then gone).
    pub(crate) stream_err: FxHashMap<u64, RpcReply>,
    /// Streams whose final chunk was delivered (StreamEnd pending).
    pub(crate) stream_done: FxHashSet<u64>,
    /// Call/CallStream ops awaiting flow credit: (slot, op, deadline).
    pub(crate) pending: Vec<(usize, FiberOp, u64)>,
    /// Fresh Call/CallStream ops emitted by fiber tasks this round.
    pub(crate) submit_queue: VecDeque<(usize, FiberOp)>,
    /// Send-op datagrams collected this round (flushed as one batch).
    pub(crate) outgoing: Vec<(SocketAddr, Vec<u8>)>,
    /// slot -> resume value waiting for its fiber task (indexed by
    /// slot; peeking must stay cheaper than hashing).
    pub(crate) results: Vec<Option<FiberResult>>,
    /// Slot ids returned by finished fibers, reused on admit so the
    /// results vec stays bounded by max concurrent fibers.
    pub(crate) free_slots: Vec<usize>,
    /// Fibers requested through a spawn handle, not yet admitted.
    pub(crate) inbox: VecDeque<Fiber>,
    /// Admitted fibers not yet finished.
    pub(crate) live: usize,
    /// Next fiber slot id (monotonic; slots are map keys, not arrays).
    pub(crate) next_slot: usize,
}

impl BridgeShared {
    /// Take this round's collected Send datagrams (standalone
    /// FiberTask lanes drain them here; SessionBridge flushes
    /// them itself in `poll_round`).
    pub fn drain_outgoing(&mut self) -> Vec<(SocketAddr, Vec<u8>)> {
        std::mem::take(&mut self.outgoing)
    }

    /// Queue a resume result for `slot` (its FiberTask picks it up
    /// on its next poll). Stale slots (already finished) are
    /// ignored by the task side.
    pub fn deliver(&mut self, slot: usize, r: FiberResult) {
        if slot < self.results.len() {
            self.results[slot] = Some(r);
        }
    }

    /// Release a fiber slot and clean up any pending call or stream state
    /// owned by it (including abandoned streams that never polled `StreamNext`).
    pub(crate) fn release_slot(&mut self, slot: usize) {
        self.live -= 1;
        self.free_slots.push(slot);
        self.waiting_call.retain(|_, &mut owner| owner != slot);
        let owned_rids: Vec<u64> = self
            .stream_owner
            .iter()
            .filter_map(|(&rid, &owner)| (owner == slot).then_some(rid))
            .collect();
        for rid in owned_rids {
            self.stream_owner.remove(&rid);
            self.waiting_stream.remove(&rid);
            self.stream_chunks.remove(&rid);
            self.stream_done.remove(&rid);
            self.stream_err.remove(&rid);
        }
        let waiting_rids: Vec<u64> = self
            .waiting_stream
            .iter()
            .filter_map(|(&rid, &owner)| (owner == slot).then_some(rid))
            .collect();
        for rid in waiting_rids {
            self.waiting_stream.remove(&rid);
            self.stream_chunks.remove(&rid);
            self.stream_done.remove(&rid);
            self.stream_err.remove(&rid);
        }
    }

    pub fn new() -> Self {
        Self {
            waiting_call: FxHashMap::default(),
            stream_owner: FxHashMap::default(),
            waiting_stream: FxHashMap::default(),
            stream_chunks: FxHashMap::default(),
            stream_err: FxHashMap::default(),
            stream_done: FxHashSet::default(),
            pending: Vec::new(),
            submit_queue: VecDeque::new(),
            outgoing: Vec::new(),
            results: Vec::new(),
            free_slots: Vec::new(),
            inbox: VecDeque::new(),
            live: 0,
            next_slot: 0,
        }
    }
}

impl Default for BridgeShared {
    fn default() -> Self {
        Self::new()
    }
}

/// The shared-state handle passed between bridge and fiber tasks.
pub type SharedBridge = Rc<RefCell<BridgeShared>>;

/// A fresh shared bridge state (standalone FiberTasks that only
/// Send/Timer, driven without a SessionBridge).
pub fn new_shared_bridge() -> SharedBridge {
    Rc::new(RefCell::new(BridgeShared::new()))
}

/// Map one wire reply onto the fiber-visible shape: Ok/Chunk are
/// status 0 with the body; Err/ChunkErr are status 1 with the
/// message as body.
fn map_reply(reply: Reply) -> RpcReply {
    match reply {
        Reply::Ok { body } | Reply::Chunk { body } => RpcReply {
            status: 0,
            code: 0,
            body,
        },
        Reply::Err { code, message } | Reply::ChunkErr { code, message } => RpcReply {
            status: 1,
            code,
            body: bytes::Bytes::from(message.into_bytes()),
        },
    }
}

/// Outcome of one submit attempt from the bridge.
enum Submit {
    Accepted(u64),
    Retry,
    Refused(RpcReply),
}

/// Submit-failure reply for a terminal refusal: TooLarge keeps its
/// wire code; everything else is the generic server-error code.
fn refused_reply(e: &crate::client::session::SubmitError) -> RpcReply {
    use crate::client::session::SubmitError;
    let code = match e {
        SubmitError::TooLarge => 0x0FF4,
        _ => 0xFFFF,
    };
    RpcReply {
        status: 1,
        code,
        body: bytes::Bytes::from(format!("submit refused: {e:?}").into_bytes()),
    }
}

/// Handle for spawning fibers into a bridge/a client from outside
/// their poll -- in particular after the bridge is boxed as an
/// executor task, where `&mut self` spawn is unreachable. Requested
/// fibers queue in the shared inbox; the driver admits them as tasks
/// (`take_queued` -> `FiberTask::new`) at its own pace.
#[derive(Clone)]
pub struct FiberSpawnHandle {
    shared: SharedBridge,
}

impl FiberSpawnHandle {
    pub(crate) fn new(shared: SharedBridge) -> Self {
        Self { shared }
    }

    /// Queue a built fiber for admission.
    pub fn request(&self, fiber: Fiber) {
        self.shared.borrow_mut().inbox.push_back(fiber);
    }

    /// Drain queued fibers (admit each as a `FiberTask`).
    pub fn take_queued(&self) -> Vec<Fiber> {
        self.shared.borrow_mut().inbox.drain(..).collect()
    }

    /// Admitted fibers not yet finished.
    pub fn active(&self) -> usize {
        self.shared.borrow().live
    }

    /// Fibers queued but not yet admitted.
    pub fn queued(&self) -> usize {
        self.shared.borrow().inbox.len()
    }

    /// No queued or live fibers: every requested fiber has finished.
    pub fn all_done(&self) -> bool {
        self.active() == 0 && self.queued() == 0
    }
}

/// One fiber as an executor task: resumes the fiber when its result
/// slot fills, parks it (registering with the bridge) otherwise.
/// Instantly-resolvable ops (Send, buffered stream chunks) loop
/// inside the poll, bounded like the legacy driver's step cap;
/// Call/CallStream/StreamNext enqueue/park and return.
pub struct FiberTask {
    fiber: Option<Fiber>,
    slot: usize,
    shared: SharedBridge,
    /// Parked on a session op (submit queued/in flight, or StreamNext
    /// registered): a bare poll only echoes the op and must not
    /// re-handle it -- the result slot owns the resume.
    parked: bool,
    /// Timer-park deadline (executor wake_at): while parked on a
    /// Timer the executor skips this task until the deadline
    /// instead of polling it every round to echo the op.
    wake_deadline: Option<u64>,
}

impl FiberTask {
    /// Admit a fiber to the bridge (allocates its slot).
    pub fn new(fiber: Fiber, shared: SharedBridge) -> Self {
        let slot = {
            let mut s = shared.borrow_mut();
            s.live += 1;
            match s.free_slots.pop() {
                Some(id) => id,
                None => {
                    let id = s.next_slot;
                    s.next_slot += 1;
                    s.results.push(None);
                    id
                }
            }
        };
        Self {
            fiber: Some(fiber),
            slot,
            shared,
            parked: false,
            wake_deadline: None,
        }
    }

    /// Whether the fiber body has returned.
    pub fn is_done(&self) -> bool {
        self.fiber.is_none()
    }

    /// This fiber's bridge slot id.
    pub fn slot(&self) -> usize {
        self.slot
    }
}

impl PollTask for FiberTask {
    fn poll(&mut self, now: u64) -> TaskStatus {
        let Some(fiber) = self.fiber.as_mut() else {
            return TaskStatus::Done;
        };
        let result = self.shared.borrow_mut().results[self.slot].take();
        if result.is_some() {
            self.parked = false;
            self.wake_deadline = None;
        }
        if result.is_none() && self.parked {
            return TaskStatus::Quiet;
        }
        let mut progressed = result.is_some();
        let _ = match result {
            Some(r) => fiber.resume_with_step(r),
            None => fiber.poll_step(now),
        };
        // Cap instantaneous steps per poll, mirroring the legacy
        // driver's bound: a fiber resuming itself in a tight
        // business loop must not starve the round.
        for _step in 0..1024 {
            match fiber.pending_op() {
                None => {
                    if fiber.is_done() {
                        self.fiber = None;
                        self.shared.borrow_mut().release_slot(self.slot);
                        return TaskStatus::Done;
                    }
                    return if progressed {
                        TaskStatus::Ready
                    } else {
                        TaskStatus::Quiet
                    };
                }
                Some(FiberOp::Timer { deadline_ms }) => {
                    self.wake_deadline = Some(*deadline_ms);
                    return if progressed {
                        TaskStatus::Ready
                    } else {
                        TaskStatus::Quiet
                    };
                }
                Some(FiberOp::Send { .. }) => {
                    let Some(FiberOp::Send { to, data }) = fiber.take_waiting() else {
                        unreachable!("pending_op reported Send");
                    };
                    let n = data.len();
                    self.shared.borrow_mut().outgoing.push((to, data));
                    let _ = fiber.resume_with_step(FiberResult::Sent(n));
                    progressed = true;
                }
                Some(FiberOp::Call { .. } | FiberOp::CallStream { .. }) => {
                    if self.parked {
                        return if progressed {
                            TaskStatus::Ready
                        } else {
                            TaskStatus::Quiet
                        };
                    }
                    let Some(op) = fiber.take_waiting() else {
                        unreachable!("pending_op reported Call/CallStream");
                    };
                    self.shared.borrow_mut().submit_queue.push_back((self.slot, op));
                    self.parked = true;
                    return TaskStatus::Ready;
                }
                Some(FiberOp::StreamNext { request_id }) => {
                    let request_id = *request_id;
                    enum Act {
                        Resume(FiberResult),
                        Park,
                    }
                    let act = {
                        let mut s = self.shared.borrow_mut();
                        let mut act = Act::Park;
                        if let Some(q) = s.stream_chunks.get_mut(&request_id) {
                            if let Some(chunk) = q.pop_front() {
                                act = Act::Resume(FiberResult::Chunk(chunk));
                            }
                        }
                        if matches!(act, Act::Park) {
                            if let Some(err) = s.stream_err.remove(&request_id) {
                                s.stream_owner.remove(&request_id);
                                s.stream_chunks.remove(&request_id);
                                s.stream_done.remove(&request_id);
                                act = Act::Resume(FiberResult::Reply(err));
                            } else if s.stream_done.remove(&request_id) {
                                s.stream_owner.remove(&request_id);
                                s.stream_chunks.remove(&request_id);
                                act = Act::Resume(FiberResult::StreamEnd);
                            } else {
                                match s.waiting_stream.entry(request_id) {
                                    std::collections::hash_map::Entry::Vacant(e) => {
                                        e.insert(self.slot);
                                    }
                                    std::collections::hash_map::Entry::Occupied(e) => {
                                        if *e.get() != self.slot {
                                            act = Act::Resume(FiberResult::Reply(RpcReply {
                                                status: 1,
                                                code: 0x0FF3,
                                                body: bytes::Bytes::from_static(
                                                    b"duplicate stream waiter",
                                                ),
                                            }));
                                        }
                                    }
                                }
                            }
                        }
                        act
                    };
                    match act {
                        Act::Resume(r) => {
                            self.parked = false;
                            let _ = fiber.resume_with_step(r);
                            progressed = true;
                        }
                        Act::Park => {
                            self.parked = true;
                            return if progressed {
                                TaskStatus::Ready
                            } else {
                                TaskStatus::Quiet
                            };
                        }
                    }
                }
            }
        }
        if progressed {
            TaskStatus::Ready
        } else {
            TaskStatus::Quiet
        }
    }

    fn wake_at(&self) -> Option<u64> {
        self.wake_deadline
    }
}

impl Drop for FiberTask {
    fn drop(&mut self) {
        if self.fiber.take().is_some() {
            self.shared.borrow_mut().release_slot(self.slot);
        }
    }
}

/// The session side of the bridge: owns the session, drains the
/// submit chain, polls the session, demuxes completions into fiber
/// result slots, retries credit-blocked submits, and flushes
/// collected sends as one batch. One per session; spawn it as a task
/// ahead of the fiber tasks it serves.
pub struct SessionBridge<B: Bearer, F>
where
    F: Fn(SocketAddr) -> B::Peer,
{
    session: Session<B>,
    to_peer: F,
    shared: SharedBridge,
    events_buf: Vec<Event>,
    queued_scratch: Vec<(usize, FiberOp)>,
    still_scratch: Vec<(usize, FiberOp, u64)>,
    /// Spin-then-block deadline (see the `PollTask` impl).
    spin_until: Option<Instant>,
}

impl<B: Bearer, F> SessionBridge<B, F>
where
    F: Fn(SocketAddr) -> B::Peer,
{
    pub fn new(session: Session<B>, to_peer: F) -> Self {
        Self {
            session,
            to_peer,
            shared: Rc::new(RefCell::new(BridgeShared::new())),
            events_buf: Vec::new(),
            queued_scratch: Vec::new(),
            still_scratch: Vec::new(),
            spin_until: None,
        }
    }

    /// The shared state fiber tasks (and spawn handles) join with.
    pub fn shared(&self) -> SharedBridge {
        Rc::clone(&self.shared)
    }

    /// A handle for spawning fibers into this bridge from outside.
    pub fn spawn_handle(&self) -> FiberSpawnHandle {
        FiberSpawnHandle::new(Rc::clone(&self.shared))
    }

    /// The wrapped session (diagnostics: counters, limits).
    pub fn session_ref(&self) -> &Session<B> {
        &self.session
    }

    fn deliver(&self, slot: usize, result: FiberResult) {
        self.shared.borrow_mut().results[slot] = Some(result);
    }

    fn try_call(
        &mut self,
        tag: u8,
        payload: &[u8],
        deadline_ms: u64,
        now: u64,
    ) -> Submit {
        use crate::client::session::SubmitError;
        match self
            .session
            .submit_small(tag, 0, 0, payload, deadline_ms, now, false)
        {
            Ok(rid) => Submit::Accepted(rid),
            Err(SubmitError::NoCredit | SubmitError::Handshake) => Submit::Retry,
            Err(e) => Submit::Refused(refused_reply(&e)),
        }
    }

    fn try_call_stream(
        &mut self,
        tag: u8,
        payload: &[u8],
        deadline_ms: u64,
        now: u64,
    ) -> Submit {
        use crate::client::session::SubmitError;
        match self
            .session
            .submit_stream(tag, 0, 0, payload, deadline_ms, now)
        {
            Ok(rid) => Submit::Accepted(rid),
            Err(SubmitError::NoCredit | SubmitError::Handshake) => Submit::Retry,
            Err(e) => Submit::Refused(refused_reply(&e)),
        }
    }

    /// Attempt one submit for `slot`. Returns false only on `Retry`
    /// (no credit): the caller re-queues the op with its own
    /// deadline bookkeeping.
    fn attempt_submit(&mut self, slot: usize, op: &FiberOp, now: u64) -> bool {
        match op {
            FiberOp::Call {
                tag,
                payload,
                deadline_ms,
            } => match self.try_call(*tag, payload, *deadline_ms, now) {
                Submit::Accepted(rid) => {
                    self.shared.borrow_mut().waiting_call.insert(rid, slot);
                    true
                }
                Submit::Retry => false,
                Submit::Refused(reply) => {
                    self.deliver(slot, FiberResult::Reply(reply));
                    true
                }
            },
            FiberOp::CallStream {
                tag,
                payload,
                deadline_ms,
            } => match self.try_call_stream(*tag, payload, *deadline_ms, now) {
                Submit::Accepted(rid) => {
                    let mut s = self.shared.borrow_mut();
                    s.stream_owner.insert(rid, slot);
                    s.stream_chunks.entry(rid).or_default();
                    drop(s);
                    self.deliver(slot, FiberResult::Submitted(rid));
                    true
                }
                Submit::Retry => false,
                Submit::Refused(reply) => {
                    self.deliver(slot, FiberResult::Reply(reply));
                    true
                }
            },
            _ => unreachable!("submit queue only holds Call/CallStream ops"),
        }
    }

    /// Route one session event into result slots / stream buffers.
    /// Returns whether anything progressed.
    fn route_event(&mut self, ev: Event) -> bool {
        match ev {
            Event::Completed { request_id, reply } => {
                let slot = self.shared.borrow_mut().waiting_call.remove(&request_id);
                match slot {
                    Some(slot) => {
                        self.deliver(slot, FiberResult::Reply(map_reply(reply)));
                        true
                    }
                    // A small final reply to a streamed call: deliver
                    // as chunk(s) through the stream registries.
                    None => self.stream_deliver(request_id, reply, true),
                }
            }
            Event::StreamChunk { request_id, reply, .. } => {
                self.stream_deliver(request_id, reply, false)
            }
            Event::StreamCompleted { request_id, .. } => {
                enum Act {
                    End(usize),
                    None,
                }
                let act = {
                    let mut s = self.shared.borrow_mut();
                    if !s.stream_owner.contains_key(&request_id) {
                        return false;
                    }
                    s.stream_done.insert(request_id);
                    match s.waiting_stream.remove(&request_id) {
                        Some(slot) => {
                            let buffered = s
                                .stream_chunks
                                .get(&request_id)
                                .map_or(0, VecDeque::len);
                            if buffered == 0 {
                                s.stream_owner.remove(&request_id);
                                s.stream_done.remove(&request_id);
                                s.stream_chunks.remove(&request_id);
                                Act::End(slot)
                            } else {
                                // Buffered chunks drain first: the
                                // fiber stays registered and consumes
                                // them via StreamNext checks.
                                s.waiting_stream.insert(request_id, slot);
                                Act::None
                            }
                        }
                        None => Act::None,
                    }
                };
                if let Act::End(slot) = act {
                    self.deliver(slot, FiberResult::StreamEnd);
                }
                true
            }
            Event::TimedOut { request_id } => {
                let slot = {
                    let mut s = self.shared.borrow_mut();
                    s.stream_owner.remove(&request_id);
                    s.stream_chunks.remove(&request_id);
                    s.stream_done.remove(&request_id);
                    s.stream_err.remove(&request_id);
                    s.waiting_call
                        .remove(&request_id)
                        .or_else(|| s.waiting_stream.remove(&request_id))
                };
                match slot {
                    Some(slot) => {
                        self.deliver(slot, FiberResult::TimedOut);
                        true
                    }
                    None => false,
                }
            }
            _ => false,
        }
    }

    /// Deliver one streamed reply unit (or a small final reply):
    /// straight to a waiting fiber's slot, else buffered in order.
    /// Replies for abandoned/unknown streams (not in `stream_owner`)
    /// are discarded immediately so no orphan entries accumulate.
    fn stream_deliver(&mut self, request_id: u64, reply: Reply, terminal: bool) -> bool {
        if !self.shared.borrow().stream_owner.contains_key(&request_id) {
            return false;
        }
        match reply {
            Reply::Ok { body } | Reply::Chunk { body } => {
                let slot = self.shared.borrow_mut().waiting_stream.remove(&request_id);
                match slot {
                    Some(slot) => {
                        self.deliver(slot, FiberResult::Chunk(body));
                        if terminal {
                            self.shared.borrow_mut().stream_done.insert(request_id);
                        }
                        true
                    }
                    None => {
                        let mut s = self.shared.borrow_mut();
                        s.stream_chunks
                            .entry(request_id)
                            .or_default()
                            .push_back(body);
                        if terminal {
                            s.stream_done.insert(request_id);
                        }
                        true
                    }
                }
            }
            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                let mapped = RpcReply {
                    status: 1,
                    code,
                    body: bytes::Bytes::from(message.into_bytes()),
                };
                let slot = {
                    let mut s = self.shared.borrow_mut();
                    let waiter = s.waiting_stream.remove(&request_id);
                    if waiter.is_some() {
                        s.stream_owner.remove(&request_id);
                    }
                    waiter
                };
                match slot {
                    Some(slot) => {
                        self.deliver(slot, FiberResult::Reply(mapped));
                        true
                    }
                    None => {
                        self.shared.borrow_mut().stream_err.insert(request_id, mapped);
                        true
                    }
                }
            }
        }
    }

    /// One bridge round: drain the submit chain, poll the session
    /// and demux its events, retry credit-blocked submits, flush
    /// collected sends as one batch. Returns whether anything
    /// progressed (the Ready rule for the task poll).
    pub fn poll_round(&mut self, now: u64) -> bool {
        let mut progressed = false;
        // Fresh submits emitted by fiber tasks since the last round.
        let mut queued = std::mem::take(&mut self.queued_scratch);
        queued.clear();
        {
            let mut s = self.shared.borrow_mut();
            queued.extend(s.submit_queue.drain(..));
        }
        for (slot, op) in queued.drain(..) {
            if self.attempt_submit(slot, &op, now) {
                progressed = true;
            } else {
                let deadline_ms = match &op {
                    FiberOp::Call { deadline_ms, .. }
                    | FiberOp::CallStream { deadline_ms, .. } => *deadline_ms,
                    _ => unreachable!("submit queue only holds Call/CallStream ops"),
                };
                self.shared
                    .borrow_mut()
                    .pending
                    .push((slot, op, crate::config::absolute_deadline_ms(now, deadline_ms)));
                progressed = true;
            }
        }
        self.queued_scratch = queued;
        // Session round: completions demux into result slots.
        self.events_buf.clear();
        self.session.poll_into(now, &mut self.events_buf);
        let mut events = std::mem::take(&mut self.events_buf);
        for ev in events.drain(..) {
            progressed = self.route_event(ev) || progressed;
        }
        self.events_buf = events;
        // Credit-blocked submits retry against the freed window;
        // expired ones resume their fiber with TimedOut.
        let mut pending = std::mem::take(&mut self.shared.borrow_mut().pending);
        let mut still = std::mem::take(&mut self.still_scratch);
        still.clear();
        for (slot, op, deadline_abs) in pending.drain(..) {
            if deadline_abs != 0 && now >= deadline_abs {
                self.deliver(slot, FiberResult::TimedOut);
                progressed = true;
                continue;
            }
            match &op {
                FiberOp::Call { .. } | FiberOp::CallStream { .. } => {}
                _ => unreachable!("pending only holds Call/CallStream ops"),
            }
            if self.attempt_submit(slot, &op, now) {
                progressed = true;
            } else {
                still.push((slot, op, deadline_abs));
            }
        }
        std::mem::swap(&mut pending, &mut still);
        self.shared.borrow_mut().pending = pending;
        still.clear();
        self.still_scratch = still;
        // Collected sends leave as one batch.
        let mut outgoing = std::mem::take(&mut self.shared.borrow_mut().outgoing);
        if !outgoing.is_empty() {
            let batch: Vec<(B::Peer, &[u8])> = outgoing
                .iter()
                .map(|(to, data)| ((self.to_peer)(*to), data.as_slice()))
                .collect();
            let result = self.session.bearer_ref_mut().send_batch(&batch);
            drop(batch);
            match result {
                Ok(sent) => {
                    if sent < outgoing.len() {
                        outgoing.drain(..sent);
                        self.shared.borrow_mut().outgoing = outgoing;
                    }
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::Interrupted =>
                {
                    // Transient backpressure: retain outgoing for retry.
                    self.shared.borrow_mut().outgoing = outgoing;
                }
                Err(_) => {
                    // Permanent error on head datagram: drop it so one bad
                    // send cannot permanently wedge the tail.
                    outgoing.remove(0);
                    if !outgoing.is_empty() {
                        self.shared.borrow_mut().outgoing = outgoing;
                    }
                }
            }
            progressed = true;
        }
        progressed
    }
}

impl<B: Bearer, F> PollTask for SessionBridge<B, F>
where
    F: Fn(SocketAddr) -> B::Peer,
{
    fn poll(&mut self, now: u64) -> TaskStatus {
        // Spin-then-block (the lane idle rule): progress resets the
        // spin budget; an unproductive round spins briefly, then
        // blocks on the ring. Blocking is safe here -- with queues
        // drained and nothing progressed, fiber tasks cannot
        // progress either (their submits queue here; their resumes
        // come from results delivered here), so the block only
        // delays timer checks by at most the cap. Always Ready: the
        // bridge owns the wakeup policy, so the reactor must not
        // nap on its account. Parameters measured on WSL2 (put+get
        // bench, spin 10us-1ms sweep): 100us/200us sat on the
        // frontier -- shorter spins over-block (enter-wake latency
        // per completion burst), longer spins burn a core polling
        // the session between bursts.
        if self.poll_round(now) || self.session.bearer_ref().recv_queue_bytes() > 0 {
            self.spin_until = None;
            return TaskStatus::Ready;
        }
        let now_i = Instant::now();
        match self.spin_until {
            None => {
                self.spin_until = Some(now_i + Duration::from_micros(100));
            }
            Some(until) if now_i < until => {}
            Some(_) => {
                self.spin_until = None;
                let _ = self.session.bearer_ref_mut().wait_for_completion(200);
            }
        }
        TaskStatus::Ready
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use std::sync::{Arc, Mutex};

    use crate::bearer::Capabilities;
    use crate::transport::Budget;

    #[derive(Clone)]
    struct ScriptedBearer {
        state: Arc<Mutex<ScriptedState>>,
    }

    struct ScriptedState {
        responses: VecDeque<io::Result<usize>>,
        sent: Vec<Vec<u8>>,
    }

    impl ScriptedBearer {
        fn new(responses: Vec<io::Result<usize>>) -> Self {
            Self {
                state: Arc::new(Mutex::new(ScriptedState {
                    responses: responses.into(),
                    sent: Vec::new(),
                })),
            }
        }
    }

    impl Bearer for ScriptedBearer {
        type Peer = u32;

        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }

        fn send(&mut self, bytes: &[u8], _peer: &u32) -> io::Result<usize> {
            self.state.lock().unwrap().sent.push(bytes.to_vec());
            Ok(bytes.len())
        }

        fn send_batch(&mut self, batch: &[(u32, &[u8])]) -> io::Result<usize> {
            let mut s = self.state.lock().unwrap();
            if batch.iter().any(|(_, bytes)| bytes.starts_with(b"msg:")) {
                let resp = s.responses.pop_front().unwrap_or(Ok(batch.len()));
                match resp {
                    Ok(n) => {
                        let take = n.min(batch.len());
                        for (_, bytes) in &batch[..take] {
                            s.sent.push(bytes.to_vec());
                        }
                        Ok(take)
                    }
                    Err(e) => Err(e),
                }
            } else {
                Ok(batch.len())
            }
        }

        fn poll_recv(&mut self, _buf: &mut [u8]) -> io::Result<Option<(usize, u32)>> {
            Ok(None)
        }

        fn sent_packets(&self) -> usize {
            self.state.lock().unwrap().sent.len()
        }

        fn received_packets(&self) -> usize {
            0
        }
    }

    #[test]
    fn outgoing_partial_acceptance_and_permanent_error_unwedge() {
        let bearer = ScriptedBearer::new(vec![
            Ok(1),
            Err(io::Error::new(io::ErrorKind::WouldBlock, "full")),
            Err(io::Error::new(io::ErrorKind::Interrupted, "eintr")),
            Err(io::Error::new(io::ErrorKind::InvalidInput, "bad datagram")),
            Ok(1),
        ]);
        let state = Arc::clone(&bearer.state);
        let session = Session::client(bearer, Budget::new(16, 4096), 1u32);
        let mut bridge = SessionBridge::new(session, |_| 1u32);
        let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();

        bridge.shared.borrow_mut().outgoing = vec![
            (addr, b"msg:first".to_vec()),
            (addr, b"msg:bad".to_vec()),
            (addr, b"msg:tail".to_vec()),
        ];

        // Round 1: Ok(1) accepts "msg:first" and retains ["msg:bad", "msg:tail"].
        assert!(bridge.poll_round(0));
        assert_eq!(bridge.shared.borrow().outgoing.len(), 2);
        assert_eq!(bridge.shared.borrow().outgoing[0].1, b"msg:bad");

        // Round 2: WouldBlock retains ["msg:bad", "msg:tail"].
        assert!(bridge.poll_round(1));
        assert_eq!(bridge.shared.borrow().outgoing.len(), 2);

        // Round 3: Interrupted retains ["msg:bad", "msg:tail"].
        assert!(bridge.poll_round(2));
        assert_eq!(bridge.shared.borrow().outgoing.len(), 2);

        // Round 4: permanent InvalidInput drops head "msg:bad", keeping "msg:tail".
        assert!(bridge.poll_round(3));
        assert_eq!(bridge.shared.borrow().outgoing.len(), 1);
        assert_eq!(bridge.shared.borrow().outgoing[0].1, b"msg:tail");

        // Round 5: "msg:tail" sends and outgoing drains completely.
        assert!(bridge.poll_round(4));
        assert!(bridge.shared.borrow().outgoing.is_empty());

        let sent = state.lock().unwrap().sent.clone();
        assert_eq!(sent, vec![b"msg:first".to_vec(), b"msg:tail".to_vec()]);
    }

    #[test]
    fn abandoned_stream_cleaned_up_on_done_and_drop() {
        let bearer = ScriptedBearer::new(Vec::new());
        let session = Session::client(bearer, Budget::new(16, 4096), 1u32);
        let mut bridge = SessionBridge::new(session, |_| 1u32);
        let shared = bridge.shared();

        // Spawn a fiber that submits a stream and returns immediately
        // without ever calling next_chunk.
        let mut task = FiberTask::new(
            Fiber::new(|api| {
                let _rid = api.call_stream(0x02, b"go".to_vec(), 5_000);
                Ok(())
            }),
            Rc::clone(&shared),
        );
        let slot = task.slot();
        // First poll enqueues CallStream and parks the fiber.
        let _ = task.poll(0);
        let rid = 777u64;
        {
            let mut s = shared.borrow_mut();
            s.submit_queue.clear();
            s.stream_owner.insert(rid, slot);
            s.stream_chunks.entry(rid).or_default();
        }
        bridge.deliver(slot, FiberResult::Submitted(rid));

        // Fiber resumes with Submitted(rid) and returns Done immediately.
        assert!(matches!(task.poll(1), TaskStatus::Done));
        {
            let s = shared.borrow();
            assert!(s.stream_owner.is_empty());
            assert!(s.waiting_stream.is_empty());
            assert!(s.stream_chunks.is_empty());
            assert!(s.stream_done.is_empty());
            assert!(s.stream_err.is_empty());
        }

        // Late events for the abandoned stream are discarded without
        // inserting orphan entries.
        assert!(!bridge.route_event(Event::StreamChunk {
            request_id: rid,
            message_seq: 0,
            reply: Reply::chunk(b"late".to_vec()),
        }));
        assert!(!bridge.route_event(Event::StreamCompleted {
            request_id: rid,
            delivered: 1,
        }));
        {
            let s = shared.borrow();
            assert!(s.stream_owner.is_empty());
            assert!(s.waiting_stream.is_empty());
            assert!(s.stream_chunks.is_empty());
            assert!(s.stream_done.is_empty());
            assert!(s.stream_err.is_empty());
        }

        // Dropping a live FiberTask also cleans up any owned stream.
        let task2 = FiberTask::new(
            Fiber::new(|_api| Ok(())),
            Rc::clone(&shared),
        );
        let slot2 = task2.slot();
        let rid2 = 888u64;
        {
            let mut s = shared.borrow_mut();
            s.stream_owner.insert(rid2, slot2);
            s.stream_chunks.entry(rid2).or_default();
            s.stream_done.insert(rid2);
        }
        drop(task2);
        let s = shared.borrow();
        assert_eq!(s.live, 0);
        assert!(s.stream_owner.is_empty());
        assert!(s.stream_chunks.is_empty());
        assert!(s.stream_done.is_empty());
        assert!(s.stream_err.is_empty());
    }
}
