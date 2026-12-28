//! Reusable single-owner `io_uring` TCP stream abstraction over [`crate::TcpSource`].
//!
//! One [`TcpStreamDriver`] per lane [`crate::Ring`] owns the lane's `DOMAIN_TCP`
//! completion stream, allowing multiple subsystems (HTTP servers, database RPC
//! servers, outbound clients) to coexist on the same ring with distinct
//! [`TcpOwnerTag`]s and zero token collisions.
//!
//! Supports two modes on the same driver:
//! 1. **Managed owned-buffer streams** (`connect` / `attach_fd`, `send_all`,
//!    `arm_recv`, zero-copy `recv_slice`) for sans-IO protocols and clients.
//! 2. **Zero-copy stackful fiber streams** (`submit_raw_op` + [`FiberTcpStream`])
//!    for `reactor::GenericFiber` servers and clients.

pub mod driver;
pub mod fiber;

use std::io;

pub use driver::TcpStreamDriver;
pub use fiber::{FiberStep, FiberTcpStream, TcpFiberTable};

/// Opaque identifier for a listening socket registered with [`TcpStreamDriver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TcpListenerId(pub u64);

/// Opaque identifier for a TCP connection managed by [`TcpStreamDriver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TcpConnId(pub u64);

/// Subsystem tag stamped on every [`TcpEvent`] so multiple callers can share
/// one [`TcpStreamDriver`] on the same lane ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, PartialOrd, Ord)]
pub struct TcpOwnerTag(pub u32);

/// Configuration for a listening socket registered with [`TcpStreamDriver`].
#[derive(Debug, Clone, Copy)]
pub struct ListenerConfig {
    /// Set `TCP_NODELAY = 1` on accepted sockets (best-effort).
    pub tcp_nodelay: bool,
    /// Owner tag attached to `Accepted` / `AcceptError` events and inherited
    /// by accepted connections.
    pub owner: TcpOwnerTag,
    /// Managed receive buffer size inherited by accepted connections.
    /// Leave `0` for raw fiber connections that only use `submit_raw_op`.
    pub accepted_recv_buf_len: usize,
}

impl Default for ListenerConfig {
    fn default() -> Self {
        Self {
            tcp_nodelay: true,
            owner: TcpOwnerTag(0),
            accepted_recv_buf_len: 0,
        }
    }
}

/// Configuration for a TCP connection managed by [`TcpStreamDriver`].
#[derive(Debug, Clone, Copy)]
pub struct ConnConfig {
    /// Buffer size allocated lazily on first [`TcpStreamDriver::arm_recv`] call.
    /// Zero for raw fiber connections that only use `submit_raw_op`.
    pub recv_buf_len: usize,
    /// Owner tag stamped on events emitted for this connection.
    pub owner: TcpOwnerTag,
}

impl Default for ConnConfig {
    fn default() -> Self {
        Self {
            recv_buf_len: 64 * 1024,
            owner: TcpOwnerTag(0),
        }
    }
}

/// Zero-copy stream operation yielded by stackful fibers to a [`TcpStreamDriver`].
///
/// The raw pointers refer to buffers living inside the suspended fiber's stack
/// frame (or heap) and must remain valid and unmoved until the driver delivers
/// the matching [`TcpEvent::RawOpDone`] (or completes `shutdown_and_drain`).
#[derive(Debug, Clone, Copy)]
pub enum TcpStreamOp {
    Recv { ptr: *mut u8, len: u32 },
    Send { ptr: *const u8, len: u32 },
    Close,
}

/// Event emitted by [`TcpStreamDriver::poll_into`].
#[derive(Debug)]
pub enum TcpEvent {
    Accepted {
        owner: TcpOwnerTag,
        listener: TcpListenerId,
        conn: TcpConnId,
    },
    AcceptError {
        owner: TcpOwnerTag,
        listener: TcpListenerId,
        errno: i32,
    },
    Connected {
        owner: TcpOwnerTag,
        conn: TcpConnId,
    },
    ConnectFailed {
        owner: TcpOwnerTag,
        conn: TcpConnId,
        err: io::Error,
    },
    /// Managed receive completed. Borrow the bytes zero-copy via
    /// [`TcpStreamDriver::recv_slice`] before calling [`TcpStreamDriver::arm_recv`].
    Recv {
        owner: TcpOwnerTag,
        conn: TcpConnId,
        len: usize,
    },
    SendDone {
        owner: TcpOwnerTag,
        conn: TcpConnId,
    },
    SendFailed {
        owner: TcpOwnerTag,
        conn: TcpConnId,
        err: io::Error,
    },
    /// Raw fiber `Recv`/`Send` SQE completed with `result` (bytes or negative errno).
    RawOpDone {
        owner: TcpOwnerTag,
        conn: TcpConnId,
        result: i32,
    },
    /// Connection closed (peer EOF, socket error, or local `close`).
    Closed {
        owner: TcpOwnerTag,
        conn: TcpConnId,
        err: Option<io::Error>,
    },
}

impl TcpEvent {
    /// Return the [`TcpOwnerTag`] associated with this event.
    #[inline]
    pub fn owner(&self) -> TcpOwnerTag {
        match *self {
            TcpEvent::Accepted { owner, .. }
            | TcpEvent::AcceptError { owner, .. }
            | TcpEvent::Connected { owner, .. }
            | TcpEvent::ConnectFailed { owner, .. }
            | TcpEvent::Recv { owner, .. }
            | TcpEvent::SendDone { owner, .. }
            | TcpEvent::SendFailed { owner, .. }
            | TcpEvent::RawOpDone { owner, .. }
            | TcpEvent::Closed { owner, .. } => owner,
        }
    }
}

/// Summary returned by [`TcpStreamDriver::shutdown_and_drain`].
#[derive(Debug, Default)]
pub struct DrainReport {
    /// Raw fiber connections whose in-flight SQEs did not finish canceling
    /// before the drain deadline. Callers must `std::mem::forget` those fibers
    /// so their stacks are never recycled while a kernel SQE may still touch them.
    pub unclosed_raw_conns: Vec<TcpConnId>,
}
