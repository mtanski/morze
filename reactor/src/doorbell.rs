//! `eventfd` wakeup doorbell paired with a Dekker `sleeping` flag.

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{fence, AtomicBool, Ordering};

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
}
