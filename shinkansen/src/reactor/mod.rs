//! The reactor: one thread per core.
//!
//! The scheduling machinery (engine, executor, SPSC rings, the
//! self-owned run loop) lives in the `reactor` crate and is
//! re-exported here so consumers keep one path: `shinkansen::reactor`.
//! This module adds the shinkansen-specific pieces on top: `drive`,
//! which turns a `Session` into a reactor task, and `spawn_lanes`,
//! which runs one session per thread over the io_uring bearer.

pub use reactor_core::{
    now_us, pin_current_thread, pin_next_thread, Engine, Executor, ExecutorPoll, Fiber, FiberApi,
    FiberBody, FiberOp, FiberResult, FiberRpcError, FiberStatus, FiberStop, PollTask, Reactor,
    RpcReply, SpscRing, TaskStatus, trace,
};
// The lane event ring, its classes and its record type (the
// `trace!` macro travels with the `trace` re-export above): the
// server's handlers record op diagnostics through the same
// `shinkansen::reactor` path as every other reactor item.
pub use reactor_core::trace::{Ev, Rec, TraceRing};

pub mod session_bridge;
pub mod session_task;
pub mod threads;

pub use session_bridge::{
    new_shared_bridge, BridgeShared, FiberSpawnHandle, FiberTask, SessionBridge, SharedBridge,
};
pub use session_task::{SessionTask, drive};
pub use threads::{Lane, Threads, spawn_lanes};