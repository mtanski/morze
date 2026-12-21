//! `eventfd` wakeup doorbells paired with a Dekker `sleeping` flag and an
//! `io_uring` `PollAdd` arming/cancel guard.

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{fence, AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use io_uring::{opcode, types};

use crate::{enters, Ring};

/// `eventfd` wakeup doorbell paired with a Dekker `sleeping` flag.
///
/// Senders push into a lock-free queue, issue `fence(Ordering::SeqCst)`, and
/// call [`WakeDoorbell::wake_if_sleeping`] so the `eventfd` write occurs only
/// when the target lane is parked inside `io_uring_enter`.
pub struct WakeDoorbell {
    fd: OwnedFd,
    sleeping: AtomicBool,
}

impl WakeDoorbell {
    pub fn new() -> io::Result<Self> {
        // SAFETY: `eventfd` with valid flags has no memory-safety preconditions.
        let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw` is a newly created fd exclusively owned by `self`.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        Ok(Self {
            fd,
            sleeping: AtomicBool::new(false),
        })
    }

    #[inline]
    pub fn fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }

    #[inline]
    pub fn set_sleeping(&self, sleeping: bool) {
        self.sleeping.store(sleeping, Ordering::SeqCst);
        if sleeping {
            fence(Ordering::SeqCst);
        }
    }

    /// Wake the owning lane if it has published `sleeping == true`.
    #[inline]
    pub fn wake_if_sleeping(&self) {
        fence(Ordering::SeqCst);
        if self.sleeping.load(Ordering::Acquire) {
            self.write_one();
        }
    }

    /// Drain any pending wakeup counter from the non-blocking `eventfd`.
    #[inline]
    pub fn drain(&self) {
        let mut val: u64 = 0;
        // SAFETY: `self.fd` is an open non-blocking eventfd owned by `self`.
        unsafe {
            let _ = libc::read(
                self.fd.as_raw_fd(),
                (&mut val as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            );
        }
    }

    #[inline]
    fn write_one(&self) {
        let val: u64 = 1;
        // SAFETY: `self.fd` is an open valid eventfd owned by `self`.
        unsafe {
            let _ = libc::write(
                self.fd.as_raw_fd(),
                (&val as *const u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            );
        }
    }
}

/// Manages a single bufferless `PollAdd` on a [`WakeDoorbell`] for a lane's
/// [`Ring`], canceling and draining the pending poll cleanly on drop.
pub struct ArmedDoorbell {
    ring: Arc<Ring>,
    doorbell: Arc<WakeDoorbell>,
    user_data: u64,
    cancel_user_data: u64,
    armed: bool,
    cqe_scratch: Vec<(u64, i32)>,
}

impl ArmedDoorbell {
    pub fn new(
        doorbell: Arc<WakeDoorbell>,
        ring: Arc<Ring>,
        user_data: u64,
        cancel_user_data: u64,
    ) -> Self {
        Self {
            ring,
            doorbell,
            user_data,
            cancel_user_data,
            armed: false,
            cqe_scratch: Vec::new(),
        }
    }

    #[inline]
    pub fn doorbell(&self) -> &Arc<WakeDoorbell> {
        &self.doorbell
    }

    #[inline]
    pub fn is_armed(&self) -> bool {
        self.armed
    }

    /// Arm a bufferless `PollAdd` on the doorbell fd if one is not already active.
    pub fn ensure_armed(&mut self) {
        if self.armed {
            return;
        }
        let sqe = opcode::PollAdd::new(types::Fd(self.doorbell.fd()), libc::POLLIN as u32)
            .build()
            .user_data(self.user_data);
        // SAFETY: `PollAdd` references no userspace buffers, and `self` holds
        // both `Arc<WakeDoorbell>` and `Arc<Ring>` until `Drop` cancels and
        // drains the poll SQE.
        if unsafe { self.ring.push(sqe) } {
            self.armed = true;
        }
    }

    /// Consume any unrouted completion matching this doorbell's `user_data`.
    /// Returns `true` if the doorbell fired (and drains the eventfd counter).
    pub fn drain_cqes(&mut self) -> bool {
        self.cqe_scratch.clear();
        let wake_ud = self.user_data;
        self.ring
            .take_unrouted_matching(|ud| ud == wake_ud, &mut self.cqe_scratch);
        let woke = !self.cqe_scratch.is_empty();
        if woke {
            self.armed = false;
            self.doorbell.drain();
        }
        woke
    }
}

impl Drop for ArmedDoorbell {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _ = self.ring.submit_at(enters::SHUTDOWN_SUBMIT);
        let cancel_pushed = self
            .ring
            .push_async_cancel_ud(self.user_data, self.cancel_user_data);
        if cancel_pushed {
            let _ = self.ring.submit_at(enters::SHUTDOWN_SUBMIT);
        }
        let deadline = Instant::now() + Duration::from_millis(50);
        let mut wake_done = false;
        let mut cancel_done = !cancel_pushed;
        while !(wake_done && cancel_done) {
            self.ring.reap_and_park();
            self.cqe_scratch.clear();
            let wake_ud = self.user_data;
            let cancel_ud = self.cancel_user_data;
            self.ring.take_unrouted_matching(
                |ud| ud == wake_ud || ud == cancel_ud,
                &mut self.cqe_scratch,
            );
            for &(ud, _res) in &self.cqe_scratch {
                if ud == wake_ud {
                    wake_done = true;
                    self.armed = false;
                } else if ud == cancel_ud {
                    cancel_done = true;
                }
            }
            if wake_done && cancel_done {
                break;
            }
            if Instant::now() >= deadline {
                break;
            }
            let _ = self.ring.wait(1, 5_000);
        }
        self.doorbell.drain();
    }
}

/// Manages a single bufferless `PollAdd` on a borrowed [`RawFd`] for a lane's
/// [`Ring`], canceling and draining the pending poll cleanly on drop.
///
/// Unlike [`ArmedDoorbell`], this guard does not own or read from `fd`; the
/// caller must keep `fd` open until the guard is dropped.
pub struct ArmedFd {
    ring: Arc<Ring>,
    fd: RawFd,
    user_data: u64,
    cancel_user_data: u64,
    armed: bool,
    cqe_scratch: Vec<(u64, i32)>,
}

impl ArmedFd {
    pub fn new(fd: RawFd, ring: Arc<Ring>, user_data: u64, cancel_user_data: u64) -> Self {
        Self {
            ring,
            fd,
            user_data,
            cancel_user_data,
            armed: false,
            cqe_scratch: Vec::new(),
        }
    }

    #[inline]
    pub fn fd(&self) -> RawFd {
        self.fd
    }

    #[inline]
    pub fn is_armed(&self) -> bool {
        self.armed
    }

    /// Arm a bufferless `PollAdd` on `self.fd` if one is not already active.
    pub fn ensure_armed(&mut self) {
        if self.armed {
            return;
        }
        let sqe = opcode::PollAdd::new(types::Fd(self.fd), libc::POLLIN as u32)
            .build()
            .user_data(self.user_data);
        // SAFETY: `PollAdd` references no userspace buffers, and `self` holds
        // `Arc<Ring>` until `Drop` cancels and drains the poll SQE. The caller
        // keeps `self.fd` open until `self` is dropped.
        if unsafe { self.ring.push(sqe) } {
            self.armed = true;
        }
    }

    /// Consume any unrouted completion matching this guard's `user_data`.
    /// Returns `true` if the polled fd became ready.
    pub fn drain_cqes(&mut self) -> bool {
        self.cqe_scratch.clear();
        let wake_ud = self.user_data;
        self.ring
            .take_unrouted_matching(|ud| ud == wake_ud, &mut self.cqe_scratch);
        let woke = !self.cqe_scratch.is_empty();
        if woke {
            self.armed = false;
        }
        woke
    }
}

impl Drop for ArmedFd {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _ = self.ring.submit_at(enters::SHUTDOWN_SUBMIT);
        let cancel_pushed = self
            .ring
            .push_async_cancel_ud(self.user_data, self.cancel_user_data);
        if cancel_pushed {
            let _ = self.ring.submit_at(enters::SHUTDOWN_SUBMIT);
        }
        let deadline = Instant::now() + Duration::from_millis(50);
        let mut wake_done = false;
        let mut cancel_done = !cancel_pushed;
        while !(wake_done && cancel_done) {
            self.ring.reap_and_park();
            self.cqe_scratch.clear();
            let wake_ud = self.user_data;
            let cancel_ud = self.cancel_user_data;
            self.ring.take_unrouted_matching(
                |ud| ud == wake_ud || ud == cancel_ud,
                &mut self.cqe_scratch,
            );
            for &(ud, _res) in &self.cqe_scratch {
                if ud == wake_ud {
                    wake_done = true;
                    self.armed = false;
                } else if ud == cancel_ud {
                    cancel_done = true;
                }
            }
            if wake_done && cancel_done {
                break;
            }
            if Instant::now() >= deadline {
                break;
            }
            let _ = self.ring.wait(1, 5_000);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wake_doorbell_respects_sleeping_flag_and_drains() {
        let db = WakeDoorbell::new().expect("eventfd");

        // Sleeping false: wake_if_sleeping must not write to the eventfd.
        db.set_sleeping(false);
        db.wake_if_sleeping();
        let mut val: u64 = 0;
        let rc = unsafe {
            libc::read(
                db.fd(),
                (&mut val as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
        assert_eq!(rc, -1);
        assert_eq!(io::Error::last_os_error().kind(), io::ErrorKind::WouldBlock);

        // Sleeping true: wake_if_sleeping writes 1, drain clears it.
        db.set_sleeping(true);
        db.wake_if_sleeping();
        let mut got: u64 = 0;
        let rc = unsafe {
            libc::read(
                db.fd(),
                (&mut got as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
        assert_eq!(rc as usize, std::mem::size_of::<u64>());
        assert_eq!(got, 1);

        // Wake again and confirm drain() clears the counter.
        db.wake_if_sleeping();
        db.drain();
        let rc = unsafe {
            libc::read(
                db.fd(),
                (&mut val as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
        assert_eq!(rc, -1);
        assert_eq!(io::Error::last_os_error().kind(), io::ErrorKind::WouldBlock);
    }

    #[test]
    fn armed_doorbell_arm_wake_and_drain_cqes() {
        const WAKE_UD: u64 = 0xFFFF_0000_0000_0001;
        const CANCEL_UD: u64 = 0xFFFF_0000_0000_0011;

        let db = Arc::new(WakeDoorbell::new().expect("eventfd"));
        let ring = Arc::new(Ring::new(16, 32).expect("ring"));
        let mut armed = ArmedDoorbell::new(Arc::clone(&db), Arc::clone(&ring), WAKE_UD, CANCEL_UD);

        assert!(!armed.is_armed());
        armed.ensure_armed();
        assert!(armed.is_armed());
        // Calling ensure_armed twice is a no-op.
        armed.ensure_armed();
        assert_eq!(ring.sq_len(), 1);
        ring.submit().expect("submit");

        db.set_sleeping(true);
        db.wake_if_sleeping();
        let _ = ring.wait(1, 50_000);
        ring.reap_and_park();
        assert!(armed.drain_cqes());
        assert!(!armed.is_armed());
        db.set_sleeping(false);

        // Subsequent drain without a new wakeup returns false.
        assert!(!armed.drain_cqes());
    }

    #[test]
    fn armed_doorbell_drop_while_armed_cancels_cleanly() {
        const WAKE_UD: u64 = 0xFFFF_0000_0000_0002;
        const CANCEL_UD: u64 = 0xFFFF_0000_0000_0012;

        let db = Arc::new(WakeDoorbell::new().expect("eventfd"));
        let ring = Arc::new(Ring::new(16, 32).expect("ring"));
        let start = Instant::now();
        {
            let mut armed =
                ArmedDoorbell::new(Arc::clone(&db), Arc::clone(&ring), WAKE_UD, CANCEL_UD);
            armed.ensure_armed();
            assert!(armed.is_armed());
            ring.submit().expect("submit");
        }
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "drop while armed took too long: {:?}",
            start.elapsed()
        );
        // The ring and doorbell remain usable after the guard drops.
        let nop_ud = 0x1234u64;
        assert!(ring.push_nop(nop_ud));
        ring.submit().expect("submit nop");
        let _ = ring.wait(1, 50_000);
        ring.reap_and_park();
        let mut out = Vec::new();
        ring.take_unrouted(&mut out);
        assert!(out.iter().any(|&(ud, res)| ud == nop_ud && res == 0));
    }

    #[test]
    fn armed_doorbell_drain_and_drop_preserve_foreign_unrouted_cqes() {
        const WAKE_UD: u64 = 0xFFFF_0000_0000_0003;
        const CANCEL_UD: u64 = 0xFFFF_0000_0000_0013;
        const FOREIGN_UD: u64 = 0x0000_DEAD_BEEF_0042;

        let db = Arc::new(WakeDoorbell::new().expect("eventfd"));
        let ring = Arc::new(Ring::new(16, 32).expect("ring"));
        ring.park(FOREIGN_UD, 77);

        {
            let mut armed =
                ArmedDoorbell::new(Arc::clone(&db), Arc::clone(&ring), WAKE_UD, CANCEL_UD);
            armed.ensure_armed();
            ring.submit().expect("submit");

            db.set_sleeping(true);
            db.wake_if_sleeping();
            let _ = ring.wait(1, 50_000);
            ring.reap_and_park();
            assert!(armed.drain_cqes());
            db.set_sleeping(false);

            // Re-arm so Drop executes the cancel + selective drain loop.
            armed.ensure_armed();
            ring.submit().expect("submit re-arm");
        }

        let mut remaining = Vec::new();
        ring.take_unrouted(&mut remaining);
        assert_eq!(remaining, vec![(FOREIGN_UD, 77)]);
    }

    #[test]
    fn armed_fd_arm_wake_and_drain_cqes() {
        const WAKE_UD: u64 = 0xFFFF_0000_0000_0101;
        const CANCEL_UD: u64 = 0xFFFF_0000_0000_0111;

        let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        assert!(raw >= 0, "eventfd failed: {}", io::Error::last_os_error());
        // SAFETY: `raw` is a newly created fd exclusively owned by `event_fd`.
        let event_fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let ring = Arc::new(Ring::new(16, 32).expect("ring"));
        let mut armed = ArmedFd::new(event_fd.as_raw_fd(), Arc::clone(&ring), WAKE_UD, CANCEL_UD);

        assert_eq!(armed.fd(), event_fd.as_raw_fd());
        assert!(!armed.is_armed());
        armed.ensure_armed();
        assert!(armed.is_armed());
        // Calling ensure_armed twice is a no-op.
        armed.ensure_armed();
        assert_eq!(ring.sq_len(), 1);
        ring.submit().expect("submit");

        let val: u64 = 1;
        let rc = unsafe {
            libc::write(
                event_fd.as_raw_fd(),
                (&val as *const u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
        assert_eq!(rc as usize, std::mem::size_of::<u64>());

        let _ = ring.wait(1, 50_000);
        ring.reap_and_park();
        assert!(armed.drain_cqes());
        assert!(!armed.is_armed());

        // Subsequent drain without a new wakeup returns false.
        assert!(!armed.drain_cqes());
    }

    #[test]
    fn armed_fd_drop_while_armed_cancels_cleanly() {
        const WAKE_UD: u64 = 0xFFFF_0000_0000_0102;
        const CANCEL_UD: u64 = 0xFFFF_0000_0000_0112;

        let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        assert!(raw >= 0, "eventfd failed: {}", io::Error::last_os_error());
        // SAFETY: `raw` is a newly created fd exclusively owned by `event_fd`.
        let event_fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let ring = Arc::new(Ring::new(16, 32).expect("ring"));
        let start = Instant::now();
        {
            let mut armed =
                ArmedFd::new(event_fd.as_raw_fd(), Arc::clone(&ring), WAKE_UD, CANCEL_UD);
            armed.ensure_armed();
            assert!(armed.is_armed());
            ring.submit().expect("submit");
        }
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "drop while armed took too long: {:?}",
            start.elapsed()
        );
        // The ring remains usable after the guard drops.
        let nop_ud = 0x5678u64;
        assert!(ring.push_nop(nop_ud));
        ring.submit().expect("submit nop");
        let _ = ring.wait(1, 50_000);
        ring.reap_and_park();
        let mut out = Vec::new();
        ring.take_unrouted(&mut out);
        assert!(out.iter().any(|&(ud, res)| ud == nop_ud && res == 0));
    }
}
