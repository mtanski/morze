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
pub mod channel;
pub mod doorbell;
pub mod engine;
pub mod executor;
pub mod fiber;
pub mod runtime;
pub mod trace;

pub use buf::{Buf, BufArena};
pub use cell::{LaneCell, LaneQueue};
pub use channel::{
    lane_broadcast, lane_mesh, wake_channel, BroadcastReceiver, BroadcastSender, LaneMeshHandle,
    WakeReceiver, WakeSender,
};
pub use doorbell::WakeDoorbell;
pub use engine::Engine;
pub use executor::{Executor, ExecutorPoll, PollTask, TaskStatus};
pub use fiber::{
    Fiber, FiberApi, FiberBody, FiberOp, FiberResult, FiberRpcError, FiberStop, GenericFiber,
    GenericFiberApi, GenericFiberStatus, RpcReply, WaitQueue,
};
pub use runtime::{now_us, pin_current_thread, pin_next_thread, AdaptiveSpinner, Reactor};
pub use trace::{Ev, Rec, TraceRing};

thread_local! {
    static IN_REACTOR_LANE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Mark the current thread as a reactor lane thread.
#[inline]
pub fn enter_reactor_lane() {
    IN_REACTOR_LANE.with(|flag| flag.set(true));
}

/// Return true if the current thread is marked as a reactor lane thread.
#[inline]
pub fn in_reactor_lane() -> bool {
    IN_REACTOR_LANE.with(|flag| flag.get())
}

/// Panic (in debug and release builds) if `op` is invoked on a reactor lane thread.
#[inline]
pub fn assert_not_in_reactor_lane(op: &'static str) {
    assert!(
        !in_reactor_lane(),
        "blocking operation '{op}' called on a reactor lane thread"
    );
}

#[cfg(test)]
mod lane_guard_tests {
    use super::*;

    #[test]
    fn reactor_lane_trap_fires_after_enter() {
        let h = std::thread::spawn(|| {
            assert!(!in_reactor_lane());
            assert_not_in_reactor_lane("cold_init");
            enter_reactor_lane();
            assert!(in_reactor_lane());
            let res = std::panic::catch_unwind(|| {
                assert_not_in_reactor_lane("pread64");
            });
            assert!(res.is_err());
        });
        h.join().unwrap();
    }
}