//! Safe `TcpStream` adapter for `reactor::GenericFiber` coroutines.
//!
//! Eliminates hand-rolled `recv_exact` / `send_all` / `EINTR` retry loops in
//! fiber servers and clients (HTTP, `dbnode`, S3, NVMe-oF, etc.).

use std::collections::HashMap;
use std::io;

use reactor::fiber::{GenericFiber, GenericFiberApi, GenericFiberStatus};

use crate::stream::{DrainReport, TcpConnId, TcpStreamDriver, TcpStreamOp};

/// Safe stream handle borrowing a fiber's [`GenericFiberApi`] to perform
/// zero-copy `io_uring` TCP I/O with zero `unsafe` in calling code.
pub struct FiberTcpStream<'a, 'y, Op, Res, Wrap, Unwrap> {
    api: &'a mut GenericFiberApi<'y, Op, Res>,
    wrap: Wrap,
    unwrap: Unwrap,
}

impl<'a, 'y>
    FiberTcpStream<
        'a,
        'y,
        TcpStreamOp,
        i32,
        fn(TcpStreamOp) -> TcpStreamOp,
        fn(i32) -> i32,
    >
{
    /// Construct a `FiberTcpStream` for fibers that yield [`TcpStreamOp`] directly
    /// and resume with raw `i32` completion results.
    #[inline]
    pub fn direct(api: &'a mut GenericFiberApi<'y, TcpStreamOp, i32>) -> Self {
        Self {
            api,
            wrap: std::convert::identity,
            unwrap: std::convert::identity,
        }
    }
}

impl<'a, 'y, Op, Res, Wrap, Unwrap> FiberTcpStream<'a, 'y, Op, Res, Wrap, Unwrap>
where
    Wrap: FnMut(TcpStreamOp) -> Op,
    Unwrap: FnMut(Res) -> i32,
{
    /// Construct a `FiberTcpStream` for fibers whose op/result enums wrap
    /// [`TcpStreamOp`] and raw `i32` results alongside other fiber operations
    /// (for example, database RPCs or cross-lane steals).
    #[inline]
    pub fn new(api: &'a mut GenericFiberApi<'y, Op, Res>, wrap: Wrap, unwrap: Unwrap) -> Self {
        Self { api, wrap, unwrap }
    }

    /// Read up to `buf.len()` bytes into `buf`, retrying `-EINTR`.
    ///
    /// Returns `Ok(0)` on peer EOF.
    pub fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let len = buf.len().min(u32::MAX as usize) as u32;
        loop {
            let op = (self.wrap)(TcpStreamOp::Recv {
                ptr: buf.as_mut_ptr(),
                len,
            });
            let rc = (self.unwrap)(self.api.yield_op(op));
            if rc == -libc::EINTR {
                continue;
            }
            if rc < 0 {
                let errno = rc.checked_neg().unwrap_or(libc::EIO);
                return Err(io::Error::from_raw_os_error(errno));
            }
            return Ok((rc as usize).min(len as usize));
        }
    }

    /// Fill `buf` completely, looping across partial reads and `-EINTR`.
    ///
    /// Returns `ErrorKind::UnexpectedEof` if the peer closes before `buf` is filled.
    pub fn read_exact(&mut self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read(buf)? {
                0 => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "failed to fill whole buffer",
                    ));
                }
                n => {
                    buf = &mut buf[n..];
                }
            }
        }
        Ok(())
    }

    /// Write up to `buf.len()` bytes from `buf`, retrying `-EINTR`.
    pub fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let len = buf.len().min(u32::MAX as usize) as u32;
        loop {
            let op = (self.wrap)(TcpStreamOp::Send {
                ptr: buf.as_ptr(),
                len,
            });
            let rc = (self.unwrap)(self.api.yield_op(op));
            if rc == -libc::EINTR {
                continue;
            }
            if rc < 0 {
                let errno = rc.checked_neg().unwrap_or(libc::EIO);
                return Err(io::Error::from_raw_os_error(errno));
            }
            return Ok((rc as usize).min(len as usize));
        }
    }

    /// Write all bytes in `buf`, looping across partial writes and `-EINTR`.
    ///
    /// Returns `ErrorKind::WriteZero` if the underlying send completes with `0`.
    pub fn write_all(&mut self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write(buf)? {
                0 => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write whole buffer",
                    ));
                }
                n => {
                    buf = &buf[n..];
                }
            }
        }
        Ok(())
    }

    /// Request graceful socket close from the owning [`crate::stream::TcpStreamDriver`].
    ///
    /// Note: the driver does not resume the fiber after `TcpStreamOp::Close`;
    /// it cancels any pending SQEs, closes the descriptor, and drops the fiber
    /// when `TcpEvent::Closed` arrives.
    pub fn close(&mut self) {
        let op = (self.wrap)(TcpStreamOp::Close);
        let _ = self.api.yield_op(op);
    }
}

/// Outcome returned by [`TcpFiberTable`] after advancing a connection fiber.
#[derive(Debug, PartialEq, Eq)]
pub enum FiberStep<Op> {
    /// A raw TCP SQE was submitted and the fiber is parked awaiting [`crate::stream::TcpEvent::RawOpDone`].
    WaitingTcp,
    /// The fiber yielded a non-TCP operation (e.g., DB or storage RPC) and is parked until resumed via [`TcpFiberTable::resume_external`].
    WaitingExternal(Op),
    /// The fiber exited, requested close, or could not submit its TCP op; the driver connection is being closed.
    Closed,
}

struct FiberSlot<Op, Res> {
    fiber: GenericFiber<Op, Res, ()>,
    in_flight_raw_tcp: bool,
}

/// Safe, zero-`unsafe` owner table for stackful fibers driving raw TCP ops on
/// a [`TcpStreamDriver`].
///
/// Tracks whether each fiber currently has an in-flight kernel raw TCP SQE.
/// Dropping the table while any fiber still has an unreaped SQE automatically
/// quarantines (`mem::forget`s) that fiber so panics, early returns, or missed
/// [`Self::quarantine_unclosed`] calls can never cause stack use-after-free.
pub struct TcpFiberTable<Op, Res> {
    fibers: HashMap<TcpConnId, FiberSlot<Op, Res>>,
}

impl<Op: 'static, Res: 'static> Default for TcpFiberTable<Op, Res> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Op: 'static, Res: 'static> TcpFiberTable<Op, Res> {
    /// Create an empty fiber table.
    pub fn new() -> Self {
        Self {
            fibers: HashMap::new(),
        }
    }

    /// Number of fibers currently tracked (waiting on TCP or external ops).
    #[inline]
    pub fn len(&self) -> usize {
        self.fibers.len()
    }

    /// Returns `true` when no fibers are currently tracked.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.fibers.is_empty()
    }

    /// Returns `true` if `conn` currently has a tracked fiber.
    #[inline]
    pub fn contains(&self, conn: TcpConnId) -> bool {
        self.fibers.contains_key(&conn)
    }

    /// Start a newly spawned fiber for `conn` and dispatch its first yielded op.
    pub fn start<F>(
        &mut self,
        driver: &mut TcpStreamDriver,
        conn: TcpConnId,
        mut fiber: GenericFiber<Op, Res, ()>,
        split_op: F,
    ) -> FiberStep<Op>
    where
        F: FnOnce(Op) -> Result<TcpStreamOp, Op>,
    {
        assert!(
            !self.fibers.contains_key(&conn),
            "TcpFiberTable::start called for already-tracked {conn:?}"
        );
        let status = fiber.start();
        self.advance(driver, conn, fiber, status, split_op)
    }

    /// Resume the fiber parked on `conn` after [`crate::stream::TcpEvent::RawOpDone`].
    ///
    /// Returns [`FiberStep::Closed`] if `conn` is no longer present.
    pub fn resume_io<F>(
        &mut self,
        driver: &mut TcpStreamDriver,
        conn: TcpConnId,
        res: Res,
        split_op: F,
    ) -> FiberStep<Op>
    where
        F: FnOnce(Op) -> Result<TcpStreamOp, Op>,
    {
        let Some(mut slot) = self.fibers.remove(&conn) else {
            return FiberStep::Closed;
        };
        assert!(
            slot.in_flight_raw_tcp,
            "resume_io called for fiber on {conn:?} without an in-flight raw TCP op"
        );
        slot.in_flight_raw_tcp = false;
        let status = slot.fiber.resume(res);
        self.advance(driver, conn, slot.fiber, status, split_op)
    }

    /// Resume the fiber parked on `conn` after an external operation completes.
    ///
    /// Returns [`FiberStep::Closed`] if `conn` closed while the external op was
    /// in flight.
    pub fn resume_external<F>(
        &mut self,
        driver: &mut TcpStreamDriver,
        conn: TcpConnId,
        res: Res,
        split_op: F,
    ) -> FiberStep<Op>
    where
        F: FnOnce(Op) -> Result<TcpStreamOp, Op>,
    {
        let Some(slot) = self.fibers.remove(&conn) else {
            return FiberStep::Closed;
        };
        assert!(
            !slot.in_flight_raw_tcp,
            "resume_external called for fiber on {conn:?} while a raw TCP op is in flight"
        );
        let mut fiber = slot.fiber;
        let status = fiber.resume(res);
        self.advance(driver, conn, fiber, status, split_op)
    }

    /// Handle [`crate::stream::TcpEvent::Closed`] for `conn`, dropping any
    /// parked fiber cleanly. Returns `true` if a fiber was removed.
    pub fn on_closed(&mut self, conn: TcpConnId) -> bool {
        self.fibers.remove(&conn).is_some()
    }

    /// Request close for every connection currently tracked in this table.
    pub fn close_all(&self, driver: &mut TcpStreamDriver) {
        for &conn in self.fibers.keys() {
            driver.close(conn);
        }
    }

    /// Quarantine (`mem::forget`) any fibers listed in
    /// [`DrainReport::unclosed_raw_conns`] and drop the remaining drained
    /// fibers cleanly.
    pub fn quarantine_unclosed(&mut self, report: &DrainReport) {
        for &conn in &report.unclosed_raw_conns {
            if let Some(slot) = self.fibers.remove(&conn) {
                std::mem::forget(slot.fiber);
            }
        }
        for (_, mut slot) in self.fibers.drain() {
            slot.in_flight_raw_tcp = false;
            drop(slot.fiber);
        }
    }

    fn advance<F>(
        &mut self,
        driver: &mut TcpStreamDriver,
        conn: TcpConnId,
        fiber: GenericFiber<Op, Res, ()>,
        status: GenericFiberStatus<Op, ()>,
        split_op: F,
    ) -> FiberStep<Op>
    where
        F: FnOnce(Op) -> Result<TcpStreamOp, Op>,
    {
        match status {
            GenericFiberStatus::Done(()) => {
                driver.close(conn);
                FiberStep::Closed
            }
            GenericFiberStatus::Waiting(op) => match split_op(op) {
                Ok(tcp_op @ (TcpStreamOp::Recv { .. } | TcpStreamOp::Send { .. })) => {
                    // SAFETY: `fiber` remains boxed inside `self.fibers` with
                    // `in_flight_raw_tcp = true` until `resume_io`, `on_closed`,
                    // `quarantine_unclosed`, or `Drop` handles it.
                    if unsafe { driver.submit_raw_op(conn, tcp_op) } {
                        let prev = self.fibers.insert(
                            conn,
                            FiberSlot {
                                fiber,
                                in_flight_raw_tcp: true,
                            },
                        );
                        assert!(prev.is_none(), "duplicate TcpFiberTable entry for {conn:?}");
                        FiberStep::WaitingTcp
                    } else {
                        driver.close(conn);
                        FiberStep::Closed
                    }
                }
                Ok(TcpStreamOp::Close) => {
                    driver.close(conn);
                    FiberStep::Closed
                }
                Err(external_op) => {
                    let prev = self.fibers.insert(
                        conn,
                        FiberSlot {
                            fiber,
                            in_flight_raw_tcp: false,
                        },
                    );
                    assert!(prev.is_none(), "duplicate TcpFiberTable entry for {conn:?}");
                    FiberStep::WaitingExternal(external_op)
                }
            },
        }
    }
}

impl<Op, Res> Drop for TcpFiberTable<Op, Res> {
    fn drop(&mut self) {
        for (_, slot) in self.fibers.drain() {
            if slot.in_flight_raw_tcp {
                std::mem::forget(slot.fiber);
            }
        }
    }
}
