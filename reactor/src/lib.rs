//! The reactor: one thread per core.
//!
//! The runtime that drives the lanes: a task executor, SPSC rings
//! for cross-thread handoff, and the self-owned `run()` loop that
//! parks tasks instead of spinning. Pure scheduling -- no transport,
//! no protocol. The consumers (the shinkansen engine) build sessions,
//! bearers and op handling on top.
//!
//! - `executor`: the run queue of tasks (wake deadlines on the tasks).
//! - `buf`: the per-lane buffer arena.
//! - `fiber`: stackful fibers that yield ops to the lane reactor.
//! - `engine`: one iteration of the loop (poll), caller-driven.
//! - `runtime`: the self-owned `Reactor::run()` loop.

#![deny(unused_must_use)]

pub mod buf;
pub mod cell;
pub mod engine;
pub mod executor;
pub mod fiber;
pub mod runtime;
pub mod trace;

pub use buf::{Buf, BufArena};
pub use cell::{has_active_lane_cell_borrow, LaneCell, LaneRef, LaneRefMut};
pub use engine::Engine;
pub use executor::{Executor, ExecutorPoll, PollTask, TaskStatus};
pub use fiber::{
    Fiber, FiberApi, FiberBody, FiberOp, FiberResult, FiberRpcError, FiberStatus, FiberStop,
    GenericFiber, GenericFiberApi, GenericFiberStatus, RpcReply, WaitQueue,
};
pub use runtime::{now_us, pin_current_thread, pin_next_thread, AdaptiveSpinner, Reactor};
pub use trace::{Ev, Rec, TraceRing};