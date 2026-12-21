//! The reactor-driven session: one task per session.
//!
//! A session is driven through the reactor: one task, one session,
//! re-polled every round. `SessionTask` is the stackless tier's
//! exemplar (docs/reactor/coroutines.md): an explicit state machine
//! implementing `PollTask` directly -- zero allocation (the events
//! buffer is reused across rounds), no stacks, deterministic
//! polling. Business logic that wants straight-line code runs as
//! stackful fibers beside it (`FiberTask` over a `SessionBridge`
//! in `session_bridge.rs`);
//! the session itself never becomes a coroutine.
//!
//! `drive` wraps the session in the task the reactor polls. The
//! events the poll emits are delivered in order to the caller's
//! channel. Sessions are never "finished" -- the caller removes the
//! session by dropping its handle (or dropping the executor).
//!
//! Idle rule: `Quiet` only when the round produced no events AND
//! the bearer reports no receive work outstanding.
//! `recv_queue_bytes()` counts arrived-but-unserved datagrams AND
//! -- on ring bearers with provided buffers -- buffers the kernel
//! has claimed whose CQEs have not landed. Napping with those in
//! flight lets the provided buffer ring run dry (the kernel drops
//! datagrams it cannot buffer) and stalls the lane: the session
//! sees no events, declares itself idle again, and only the
//! request deadlines break the loop. A nonzero fill means the
//! next poll has work; report `Ready`.

use crate::bearer::Bearer;
use crate::client::Session;
use crate::rpc::dispatch::Event;
use reactor_core::{PollTask, TaskStatus};

/// One session as a reactor task: polls the session, forwards its
/// events to a channel in order, reports Ready/Quiet by the idle
/// rule above.
pub struct SessionTask<B: Bearer> {
    session: Session<B>,
    events: std::sync::mpsc::Sender<Event>,
    events_buf: Vec<Event>,
}

impl<B: Bearer> SessionTask<B> {
    pub fn new(
        session: Session<B>,
        events: std::sync::mpsc::Sender<Event>,
    ) -> Self {
        Self {
            session,
            events,
            events_buf: Vec::new(),
        }
    }

    /// The wrapped session (diagnostics, counters).
    pub fn session_ref(&self) -> &Session<B> {
        &self.session
    }
}

impl<B: Bearer> PollTask for SessionTask<B> {
    fn poll(&mut self, now: u64) -> TaskStatus {
        self.events_buf.clear();
        self.session.poll_into(now, &mut self.events_buf);
        let mut worked = false;
        for ev in self.events_buf.drain(..) {
            let _ = self.events.send(ev);
            worked = true;
        }
        if worked || self.session.bearer_ref().recv_queue_bytes() > 0 {
            TaskStatus::Ready
        } else {
            TaskStatus::Quiet
        }
    }
}

/// Wrap a session in the task the reactor polls.
pub fn drive<B: Bearer + 'static>(
    session: Session<B>,
    events: std::sync::mpsc::Sender<Event>,
) -> SessionTask<B> {
    SessionTask::new(session, events)
}
