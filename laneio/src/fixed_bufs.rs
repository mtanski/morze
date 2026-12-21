//! Registered fixed read-buffer pool for `io_uring` `opcode::ReadFixed`.
//!
//! One contiguous page-aligned allocation is sliced into `slots` fixed-size
//! buffers (each `slot_size` bytes, a multiple of 4 KiB) and registered with
//! an `io_uring` instance via `register_buffers`. The kernel pins the pages
//! once at registration time instead of pinning/unpinning DMA pages on every
//! `O_DIRECT` read.
//!
//! ## Lifetime & drop safety
//!
//! - The pool is always owned behind an `Arc<FixedReadPool>`.
//! - Both `laneio::RingState` and `diskio::DevState` declare `read_pool`
//!   *after* `ring: IoUring`, so Rust drops the `io_uring` fd (unregistering
//!   the buffers in the kernel) *before* releasing the pool's `Arc`.
//! - Every `FixedBufLease` handed out (including those wrapped in
//!   `bytes::Bytes::from_owner`) holds its own `Arc<FixedReadPool>`, so the
//!   backing allocation stays live and unmoved until both the ring *and* all
//!   outstanding leases have dropped.
//! - Dropping a `FixedBufLease` on any thread (lane thread or cross-thread)
//!   returns its slot index to the pool's `Mutex<Vec<u16>>` freelist.

use std::alloc::{self, Layout};
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};

/// Default number of registered fixed read-buffer slots per lane (128).
pub const DEFAULT_FIXED_READ_SLOTS: usize = 128;

/// Default size of each registered fixed read-buffer slot (64 KiB).
/// Total default pool size: `128 * 64 KiB = 8 MiB` per lane.
pub const DEFAULT_FIXED_READ_SLOT_SIZE: usize = 64 * 1024;

/// Required alignment for `O_DIRECT` buffers (4 KiB).
const PAGE_ALIGN: usize = 4096;

/// Pool of fixed, 4 KiB-aligned buffers registered with an `io_uring` ring.
pub struct FixedReadPool {
    ptr: *mut u8,
    layout: Layout,
    slots: usize,
    slot_size: usize,
    free: Mutex<Vec<u16>>,
}

// SAFETY: The backing allocation is never moved or reallocated after
// construction. Each slot index is handed out to at most one `FixedBufLease`
// at a time (exclusive ownership via the freelist), and freed only when all
// `Arc<FixedReadPool>` references drop.
unsafe impl Send for FixedReadPool {}
unsafe impl Sync for FixedReadPool {}

impl FixedReadPool {
    /// Allocate a contiguous 4 KiB-aligned pool of `slots * slot_size` bytes
    /// and register every slot with `ring` via `register_buffers`.
    ///
    /// Returns `Err` (typically `ENOMEM` when locked/pinned memory limits are
    /// exceeded, or an unsupported errno on older kernels) without leaking
    /// memory; callers should gracefully fall back to `opcode::Read`.
    pub fn register(
        ring: &io_uring::IoUring,
        slots: usize,
        slot_size: usize,
    ) -> io::Result<Arc<Self>> {
        if slots == 0 || slots > u16::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fixed read pool slot count out of range",
            ));
        }
        if slot_size == 0 || slot_size % PAGE_ALIGN != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fixed read pool slot size must be a non-zero multiple of 4096",
            ));
        }
        let total = slots.checked_mul(slot_size).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "fixed read pool size overflow")
        })?;
        let layout = Layout::from_size_align(total, PAGE_ALIGN).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid fixed read pool layout")
        })?;

        // SAFETY: `total > 0` and `PAGE_ALIGN` is a power of two. Contents are
        // uninitialized until filled by `O_DIRECT` reads; `register_buffers`
        // pins the pages once at registration time.
        let ptr = unsafe { alloc::alloc(layout) };
        if ptr.is_null() {
            return Err(io::Error::from_raw_os_error(libc::ENOMEM));
        }

        let mut free = Vec::with_capacity(slots);
        // Push in reverse so slot 0 is handed out first.
        for i in (0..slots).rev() {
            free.push(i as u16);
        }

        let pool = Arc::new(Self {
            ptr,
            layout,
            slots,
            slot_size,
            free: Mutex::new(free),
        });

        let mut iovecs = Vec::with_capacity(slots);
        for i in 0..slots {
            // SAFETY: `i * slot_size + slot_size <= total`, within the single allocation.
            let base = unsafe { pool.ptr.add(i * slot_size) };
            iovecs.push(libc::iovec {
                iov_base: base as *mut libc::c_void,
                iov_len: slot_size,
            });
        }

        // SAFETY: Every iovec points into `pool`'s stable heap allocation for
        // `slot_size` bytes. Callers guarantee `pool` outlives `ring` (struct
        // drop order drops `ring` before `pool`).
        unsafe { ring.submitter().register_buffers(&iovecs) }?;

        Ok(pool)
    }

    /// Number of slots in this pool.
    #[inline]
    pub fn slots(&self) -> usize {
        self.slots
    }

    /// Byte capacity of each slot.
    #[inline]
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    /// Number of currently free slots.
    pub fn free_slots(&self) -> usize {
        self.free
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Attempt to lease one slot for a read of `len` bytes.
    /// Returns `None` if `len > slot_size` or no slot is currently free.
    pub fn try_acquire(self: &Arc<Self>, len: usize) -> Option<FixedBufLease> {
        if len > self.slot_size {
            return None;
        }
        let slot = self
            .free
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop()?;
        Some(FixedBufLease {
            pool: Arc::clone(self),
            slot,
            len,
        })
    }

    #[inline]
    fn slot_ptr(&self, slot: u16) -> *mut u8 {
        debug_assert!((slot as usize) < self.slots);
        // SAFETY: `slot < self.slots` and `slot * slot_size < total`.
        unsafe { self.ptr.add((slot as usize) * self.slot_size) }
    }

    fn release(&self, slot: u16) {
        debug_assert!((slot as usize) < self.slots);
        let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
        debug_assert!(
            free.len() < self.slots,
            "fixed read buffer pool double-release on slot {slot}"
        );
        free.push(slot);
    }
}

impl Drop for FixedReadPool {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated with `alloc::alloc(self.layout)` and
        // is only dropped once both the `io_uring` instance and every
        // `FixedBufLease` have been dropped.
        unsafe { alloc::dealloc(self.ptr, self.layout) };
    }
}

/// Exclusive lease on one slot inside a [`FixedReadPool`].
///
/// Safe to send and drop on any thread: dropping returns the slot to the
/// pool's freelist, and the internal `Arc<FixedReadPool>` guarantees the
/// underlying memory remains valid even if the ring has already been dropped.
pub struct FixedBufLease {
    pool: Arc<FixedReadPool>,
    slot: u16,
    len: usize,
}

// SAFETY: A slot index is leased exclusively to one `FixedBufLease` at a time.
unsafe impl Send for FixedBufLease {}
unsafe impl Sync for FixedBufLease {}

impl FixedBufLease {
    /// The registered `io_uring` buffer index (`buf_index`).
    #[inline]
    pub fn slot(&self) -> u16 {
        self.slot
    }

    /// Logical length requested for this lease (always `<= capacity()`).
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the lease length is zero.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Full byte capacity of the underlying pool slot.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.pool.slot_size
    }

    /// Raw pointer to the start of the leased slot.
    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.pool.slot_ptr(self.slot) as *const u8
    }

    /// Raw mutable pointer to the start of the leased slot.
    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.pool.slot_ptr(self.slot)
    }

    /// Shared slice over `[0..len]`.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: Exclusive lease over this slot; `len <= slot_size`.
        unsafe { std::slice::from_raw_parts(self.as_ptr(), self.len) }
    }

    /// Mutable slice over `[0..len]`.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: Exclusive lease over this slot; `len <= slot_size`.
        unsafe { std::slice::from_raw_parts_mut(self.as_mut_ptr(), self.len) }
    }
}

impl Deref for FixedBufLease {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl DerefMut for FixedBufLease {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

impl Drop for FixedBufLease {
    fn drop(&mut self) {
        self.pool.release(self.slot);
    }
}
