//! Per-lane `eventfd` wakeup doorbell with Dekker sleeping barrier and
//! waking `rtrb` producer wrapper.

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use io_uring::{opcode, types};

use crate::domains::{tag, DOMAIN_WAKE};

/// Per-lane non-blocking `eventfd` paired with a Dekker `sleeping` flag.
///
/// Protocol (Dekker ordering):
/// - Consumer (lane thread):
///   1. Drain pending queues.
///   2. Call [`LaneWaker::enter_sleep`] (`sleeping.store(true, SeqCst)`).
///   3. Re-check pending queues; if any became non-empty, call
///      [`LaneWaker::exit_sleep`] and process them without blocking.
///   4. Otherwise block in `io_uring::wait` (with a `PollAdd` armed on
///      [`LaneWaker::raw_fd`]).
///   5. On wakeup, call [`LaneWaker::exit_sleep`] and [`LaneWaker::drain`].
/// - Producer (sibling lane or background worker):
///   1. Push item into the lock-free `rtrb` queue (Release ordering).
///   2. Call [`LaneWaker::wake`] (checks `sleeping.load(SeqCst)` and only
///      issues the `eventfd` write syscall when the consumer is sleeping).
pub struct LaneWaker {
    efd: OwnedFd,
    sleeping: AtomicBool,
}

impl LaneWaker {
    /// Allocate a new non-blocking, close-on-exec `eventfd` doorbell.
    pub fn new() -> io::Result<Self> {
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `eventfd` returned a fresh, valid, owned fd.
        let efd = unsafe { OwnedFd::from_raw_fd(fd) };
        Ok(Self {
            efd,
            sleeping: AtomicBool::new(false),
        })
    }

    /// Raw file descriptor of the underlying `eventfd`.
    #[inline]
    pub fn raw_fd(&self) -> RawFd {
        self.efd.as_raw_fd()
    }

    /// Whether the lane has published that it is entering sleep.
    #[inline]
    pub fn is_sleeping(&self) -> bool {
        self.sleeping.load(Ordering::SeqCst)
    }

    /// Mark the lane as entering sleep (SeqCst half of the Dekker barrier).
    ///
    /// Callers MUST re-check all incoming lock-free queues after this call
    /// before actually blocking.
    #[inline]
    pub fn enter_sleep(&self) {
        self.sleeping.store(true, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
    }

    /// Mark the lane as awake.
    #[inline]
    pub fn exit_sleep(&self) {
        self.sleeping.store(false, Ordering::SeqCst);
    }

    /// Wake the owning lane if it is currently marked sleeping.
    ///
    /// Writes `1u64` to the `eventfd` only when `sleeping.load(SeqCst)` is
    /// `true`, avoiding a syscall on active/busy lanes.
    #[inline]
    pub fn wake(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.sleeping.load(Ordering::SeqCst) {
            let val: u64 = 1;
            let ptr = (&val as *const u64).cast::<libc::c_void>();
            // Non-blocking write; EAGAIN means the counter is already saturated
            // (a wakeup is guaranteed pending).
            let _ = unsafe { libc::write(self.efd.as_raw_fd(), ptr, std::mem::size_of::<u64>()) };
        }
    }

    /// Unconditionally signal the `eventfd` (even if `sleeping` is `false`).
    ///
    /// Useful for tests or shutdown paths where a consumer may be about to
    /// block on `poll`/`io_uring::wait` without having flipped `sleeping`.
    #[inline]
    pub fn wake_unconditional(&self) {
        let val: u64 = 1;
        let ptr = (&val as *const u64).cast::<libc::c_void>();
        let _ = unsafe { libc::write(self.efd.as_raw_fd(), ptr, std::mem::size_of::<u64>()) };
    }

    /// Drain all accumulated wakeups from the `eventfd`.
    ///
    /// Returns the accumulated counter value, or `0` if empty (`EAGAIN`).
    #[inline]
    pub fn drain(&self) -> u64 {
        let mut val: u64 = 0;
        let ptr = (&mut val as *mut u64).cast::<libc::c_void>();
        let n = unsafe { libc::read(self.efd.as_raw_fd(), ptr, std::mem::size_of::<u64>()) };
        if n == std::mem::size_of::<u64>() as isize {
            val
        } else {
            0
        }
    }

    /// Build a one-shot `DOMAIN_WAKE`-tagged `POLLIN` SQE to wake an
    /// `io_uring::wait`. Callers must re-arm this SQE after each wakeup.
    #[inline]
    pub fn poll_add_sqe(&self, token_id: u64) -> io_uring::squeue::Entry {
        const TOKEN_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;
        opcode::PollAdd::new(types::Fd(self.efd.as_raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(tag(DOMAIN_WAKE) | (token_id & TOKEN_MASK))
    }
}

/// Push `value` into an `rtrb::Producer`, spinning up to `max_spins` times
/// while the ring is full before returning `Err(PushError::Full(value))`.
#[inline]
pub fn rtrb_push_with_retry<T>(
    producer: &mut rtrb::Producer<T>,
    mut value: T,
    max_spins: usize,
) -> Result<(), rtrb::PushError<T>> {
    let mut attempt = 0usize;
    loop {
        match producer.push(value) {
            Ok(()) => return Ok(()),
            Err(rtrb::PushError::Full(v)) => {
                if attempt >= max_spins {
                    return Err(rtrb::PushError::Full(v));
                }
                value = v;
                attempt += 1;
                std::hint::spin_loop();
            }
        }
    }
}

/// Lock-free `rtrb::Producer<T>` paired with an `Arc<LaneWaker>` so pushes
/// automatically ring the consumer's doorbell when the consumer is sleeping.
pub struct WakingProducer<T> {
    producer: rtrb::Producer<T>,
    waker: Arc<LaneWaker>,
}

impl<T> WakingProducer<T> {
    /// Pair `producer` with `waker`.
    #[inline]
    pub fn new(producer: rtrb::Producer<T>, waker: Arc<LaneWaker>) -> Self {
        Self { producer, waker }
    }

    /// Push `value` and wake the consumer if it is sleeping.
    #[inline]
    pub fn push(&mut self, value: T) -> Result<(), rtrb::PushError<T>> {
        self.producer.push(value)?;
        self.waker.wake();
        Ok(())
    }

    /// Push `value` with bounded retry spins, waking the consumer on success.
    #[inline]
    pub fn push_retry(&mut self, value: T, max_spins: usize) -> Result<(), rtrb::PushError<T>> {
        rtrb_push_with_retry(&mut self.producer, value, max_spins)?;
        self.waker.wake();
        Ok(())
    }

    /// Access the associated [`LaneWaker`].
    #[inline]
    pub fn waker(&self) -> &Arc<LaneWaker> {
        &self.waker
    }

    /// Returns `true` if the ring is full.
    #[inline]
    pub fn is_full(&self) -> bool {
        self.producer.is_full()
    }

    /// Number of free slots remaining in the ring.
    #[inline]
    pub fn slots(&self) -> usize {
        self.producer.slots()
    }

    /// Returns `true` if the consumer has been dropped.
    #[inline]
    pub fn is_abandoned(&self) -> bool {
        self.producer.is_abandoned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtrb::RingBuffer;
    use std::time::Duration;

    #[test]
    fn wake_only_writes_when_sleeping() {
        let waker = LaneWaker::new().expect("eventfd");
        assert!(!waker.is_sleeping());
        waker.wake();
        assert_eq!(waker.drain(), 0, "wake while awake must not write eventfd");

        waker.enter_sleep();
        assert!(waker.is_sleeping());
        waker.wake();
        assert_eq!(waker.drain(), 1, "wake while sleeping must write 1");
        assert_eq!(waker.drain(), 0, "drain clears eventfd counter");

        waker.exit_sleep();
        assert!(!waker.is_sleeping());
        waker.wake();
        assert_eq!(waker.drain(), 0);
    }

    #[test]
    fn waking_producer_pushes_and_wakes_sleeping_consumer() {
        let waker = Arc::new(LaneWaker::new().expect("eventfd"));
        let (tx, mut rx) = RingBuffer::new(4);
        let mut wp = WakingProducer::new(tx, Arc::clone(&waker));

        // Consumer awake: no eventfd write.
        wp.push(1u32).expect("push 1");
        assert_eq!(waker.drain(), 0);
        assert_eq!(rx.pop().unwrap(), 1);

        // Consumer enters sleep, then re-checks queue (empty).
        waker.enter_sleep();
        assert!(rx.is_empty());

        // Producer pushes and wakes consumer.
        wp.push(2u32).expect("push 2");
        assert!(waker.drain() >= 1);
        waker.exit_sleep();
        assert_eq!(rx.pop().unwrap(), 2);
    }

    #[test]
    fn waking_producer_wakes_io_uring_poll_add() {
        let ring = crate::Ring::new(8, 8).expect("ring");
        let waker = Arc::new(LaneWaker::new().expect("eventfd"));
        let (tx, mut rx) = RingBuffer::new(4);
        let mut wp = WakingProducer::new(tx, Arc::clone(&waker));

        let sqe = waker.poll_add_sqe(42);
        assert!(ring.push_for(DOMAIN_WAKE, sqe));
        assert_eq!(ring.submit().unwrap(), 1);

        let waker_bg = Arc::clone(&waker);
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            // Wait until consumer entered sleep (or push unconditionally).
            for _ in 0..1000 {
                if waker_bg.is_sleeping() {
                    break;
                }
                std::thread::yield_now();
            }
            wp.push(99u64).expect("push 99");
        });

        waker.enter_sleep();
        if rx.is_empty() {
            let _ = ring.wait(1, 2_000_000).expect("wait");
        }
        waker.exit_sleep();
        let _ = waker.drain();

        handle.join().unwrap();
        assert_eq!(rx.pop().unwrap(), 99);
    }

    #[test]
    fn rtrb_push_with_retry_returns_full_after_spins() {
        let (mut tx, mut rx) = RingBuffer::new(1);
        assert!(rtrb_push_with_retry(&mut tx, 10u32, 4).is_ok());
        let err = rtrb_push_with_retry(&mut tx, 20u32, 4).unwrap_err();
        assert_eq!(err, rtrb::PushError::Full(20));
        assert_eq!(rx.pop().unwrap(), 10);
        assert!(rtrb_push_with_retry(&mut tx, 20u32, 4).is_ok());
        assert_eq!(rx.pop().unwrap(), 20);
    }
}
