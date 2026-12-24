//! Registered fixed read-buffer pool for `io_uring` `opcode::ReadFixed`.
//!
//! Supports both:
//! - Single-class pools ([`FixedReadPool::register`]): `slots` registered
//!   iovecs of `slot_size` bytes each.
//! - Two-class tiered pools ([`FixedReadPool::register_tiered`]): one
//!   contiguous 4 KiB-aligned allocation registered as `<= 1024` iovecs of
//!   `64 KiB` each (`UIO_MAXIOV`). The first `small_4k_iovs` iovecs are
//!   sub-sliced into `4 KiB` slots (`16` per iovec), and the remaining
//!   `large_64k_iovs` iovecs are leased as whole `64 KiB` slots.
//!
//! The kernel pins the pages once at registration time instead of
//! pinning/unpinning DMA pages on every `O_DIRECT` read.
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
//!   returns its slot index to the corresponding lock-free atomic bitmap.

use std::alloc::{self, Layout};
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Default number of registered fixed read-buffer slots per lane (128).
pub const DEFAULT_FIXED_READ_SLOTS: usize = 128;

/// Default size of each registered fixed read-buffer slot (64 KiB).
/// Total default pool size: `128 * 64 KiB = 8 MiB` per lane.
pub const DEFAULT_FIXED_READ_SLOT_SIZE: usize = 64 * 1024;

/// Required alignment for `O_DIRECT` buffers (4 KiB).
const PAGE_ALIGN: usize = 4096;

/// Linux `UIO_MAXIOV` limit on registered `io_uring` buffer iovecs.
const UIO_MAXIOV: usize = 1024;

/// Sub-slice size for the small class in tiered pools (4 KiB).
const TIERED_SMALL_SIZE: usize = 4096;

/// Registered iovec and large-class slot size in tiered pools (64 KiB).
const TIERED_LARGE_SIZE: usize = 64 * 1024;

/// Number of `4 KiB` sub-slots per `64 KiB` iovec in tiered pools.
const TIERED_SUBS_PER_IOV: usize = TIERED_LARGE_SIZE / TIERED_SMALL_SIZE;

/// Pool of fixed, 4 KiB-aligned buffers registered with an `io_uring` ring.
pub struct FixedReadPool {
    ptr: *mut u8,
    layout: Layout,
    /// Size of each registered iovec (and each large-class slot).
    iov_size: usize,
    /// Number of leading iovecs subdivided into `small_slot_size` sub-slots.
    small_iovs: usize,
    /// Byte size of each small-class sub-slot (`0` for single-class pools).
    small_slot_size: usize,
    /// Number of small-class sub-slots per registered iovec (`16` when tiered).
    subs_per_iov: usize,
    /// Total number of small-class sub-slots (`small_iovs * 16` when tiered, `0` single-class).
    small_slots: usize,
    /// Total number of large-class slots (`large_64k_iovs` when tiered, `slots` single-class).
    large_slots: usize,
    /// Lock-free bitmap of small-class slot availability (`1` = free, `0` = leased).
    small_bits: Box<[AtomicU64]>,
    /// Lock-free bitmap of large-class slot availability (`1` = free, `0` = leased).
    large_bits: Box<[AtomicU64]>,
}

/// Build the initial free bitmap for `slots` slots (`1` = free, unused tail
/// bits = `0`).
fn init_free_bits(slots: usize) -> Box<[AtomicU64]> {
    let words = slots.div_ceil(64);
    let rem = slots % 64;
    let mut free_bits = Vec::with_capacity(words);
    for w in 0..words {
        let init = if w + 1 == words && rem != 0 {
            (1u64 << rem) - 1
        } else {
            u64::MAX
        };
        free_bits.push(AtomicU64::new(init));
    }
    free_bits.into_boxed_slice()
}

fn count_free_bits(bits: &[AtomicU64]) -> usize {
    bits.iter()
        .map(|w| w.load(Ordering::Relaxed).count_ones() as usize)
        .sum()
}

// SAFETY: The backing allocation is never moved or reallocated after
// construction. Each slot index is handed out to at most one `FixedBufLease`
// at a time (exclusive ownership via the freelist), and freed only when all
// `Arc<FixedReadPool>` references drop.
unsafe impl Send for FixedReadPool {}
unsafe impl Sync for FixedReadPool {}

impl FixedReadPool {
    fn alloc_and_register(
        ring: &io_uring::IoUring,
        pool: Arc<Self>,
        total_iovs: usize,
        iov_size: usize,
    ) -> io::Result<Arc<Self>> {
        let mut iovecs = Vec::with_capacity(total_iovs);
        for i in 0..total_iovs {
            // SAFETY: `i * iov_size + iov_size <= layout.size()`, within the single allocation.
            let base = unsafe { pool.ptr.add(i * iov_size) };
            iovecs.push(libc::iovec {
                iov_base: base as *mut libc::c_void,
                iov_len: iov_size,
            });
        }

        // SAFETY: Every iovec points into `pool`'s stable heap allocation for
        // `iov_size` bytes. Callers guarantee `pool` outlives `ring` (struct
        // drop order drops `ring` before `pool`).
        unsafe { ring.submitter().register_buffers(&iovecs) }?;

        Ok(pool)
    }

    /// Allocate a contiguous 4 KiB-aligned pool of `slots * slot_size` bytes
    /// without registering it with an `io_uring` ring (useful for unit tests
    /// and non-`io_uring` paths that only need the backing slab and bitmap).
    pub fn new_unregistered(slots: usize, slot_size: usize) -> io::Result<Arc<Self>> {
        if slots == 0 || slots > u16::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fixed read pool slot count out of range",
            ));
        }
        if slot_size == 0 || !slot_size.is_multiple_of(PAGE_ALIGN) {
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

        // SAFETY: `total > 0` and `PAGE_ALIGN` is a power of two. Zeroed so
        // no uninitialized memory is ever exposed before `O_DIRECT` fills it.
        let ptr = unsafe { alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            return Err(io::Error::from_raw_os_error(libc::ENOMEM));
        }

        Ok(Arc::new(Self {
            ptr,
            layout,
            iov_size: slot_size,
            small_iovs: 0,
            small_slot_size: 0,
            subs_per_iov: 1,
            small_slots: 0,
            large_slots: slots,
            small_bits: init_free_bits(0),
            large_bits: init_free_bits(slots),
        }))
    }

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
        let pool = Self::new_unregistered(slots, slot_size)?;
        Self::alloc_and_register(ring, pool, slots, slot_size)
    }

    /// Allocate a contiguous 4 KiB-aligned two-class pool registered as
    /// `small_4k_iovs + large_64k_iovs` iovecs of `64 KiB` each (`<= 1024`).
    ///
    /// The first `small_4k_iovs` iovecs are subdivided into
    /// `small_4k_iovs * 16` lock-free `4 KiB` sub-slots; the remaining
    /// `large_64k_iovs` iovecs serve as whole `64 KiB` slots.
    pub fn register_tiered(
        ring: &io_uring::IoUring,
        small_4k_iovs: usize,
        large_64k_iovs: usize,
    ) -> io::Result<Arc<Self>> {
        if large_64k_iovs == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "tiered fixed read pool requires large_64k_iovs > 0",
            ));
        }
        let total_iovs = small_4k_iovs
            .checked_add(large_64k_iovs)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "tiered iovec count overflow")
            })?;
        if total_iovs > UIO_MAXIOV {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "tiered fixed read pool exceeds UIO_MAXIOV (1024)",
            ));
        }
        let total = total_iovs.checked_mul(TIERED_LARGE_SIZE).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "fixed read pool size overflow")
        })?;
        let layout = Layout::from_size_align(total, PAGE_ALIGN).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid fixed read pool layout")
        })?;

        // SAFETY: `total > 0` and `PAGE_ALIGN` is a power of two. Zeroed so
        // no uninitialized memory is ever exposed before `O_DIRECT` fills it.
        let ptr = unsafe { alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            return Err(io::Error::from_raw_os_error(libc::ENOMEM));
        }

        let small_slots = small_4k_iovs * TIERED_SUBS_PER_IOV;
        let pool = Arc::new(Self {
            ptr,
            layout,
            iov_size: TIERED_LARGE_SIZE,
            small_iovs: small_4k_iovs,
            small_slot_size: TIERED_SMALL_SIZE,
            subs_per_iov: TIERED_SUBS_PER_IOV,
            small_slots,
            large_slots: large_64k_iovs,
            small_bits: init_free_bits(small_slots),
            large_bits: init_free_bits(large_64k_iovs),
        });

        Self::alloc_and_register(ring, pool, total_iovs, TIERED_LARGE_SIZE)
    }

    /// Total number of slots across all classes in this pool.
    #[inline]
    pub fn slots(&self) -> usize {
        self.small_slots + self.large_slots
    }

    /// Number of small (`4 KiB`) sub-slots in this pool (`0` for single-class).
    #[inline]
    pub fn small_slots(&self) -> usize {
        self.small_slots
    }

    /// Number of large (`64 KiB`, or `slot_size` for single-class) slots.
    #[inline]
    pub fn large_slots(&self) -> usize {
        self.large_slots
    }

    /// Byte capacity of each registered iovec (and large-class slot).
    #[inline]
    pub fn slot_size(&self) -> usize {
        self.iov_size
    }

    /// Read-only `(base_ptr, byte_len)` span of the contiguous backing slab.
    ///
    /// Useful for registering the same arena once with RDMA (`ibv_reg_mr`) at
    /// lane startup without duplicating buffers.
    #[inline]
    pub fn backing_region(&self) -> (*const u8, usize) {
        (self.ptr as *const u8, self.layout.size())
    }

    /// Number of currently free small-class sub-slots.
    pub fn small_free_slots(&self) -> usize {
        count_free_bits(&self.small_bits)
    }

    /// Number of currently free large-class slots.
    pub fn large_free_slots(&self) -> usize {
        count_free_bits(&self.large_bits)
    }

    /// Number of currently free slots across all classes.
    pub fn free_slots(&self) -> usize {
        self.small_free_slots() + self.large_free_slots()
    }

    fn acquire_bit(bits: &[AtomicU64], limit: usize) -> Option<usize> {
        for (w_idx, word) in bits.iter().enumerate() {
            let mut cur = word.load(Ordering::Relaxed);
            while cur != 0 {
                let bit = cur.trailing_zeros();
                let mask = 1u64 << bit;
                match word.compare_exchange_weak(
                    cur,
                    cur & !mask,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let slot = w_idx * 64 + bit as usize;
                        debug_assert!(slot < limit);
                        return Some(slot);
                    }
                    Err(actual) => cur = actual,
                }
            }
        }
        None
    }

    /// Attempt to lease one slot for a read of `len` bytes.
    ///
    /// On tiered pools, reads `<= 4096` bytes try the small (`4 KiB`) class
    /// first and fall back to the large (`64 KiB`) class if exhausted.
    /// Returns `None` if `len > slot_size` or no suitable slot is free.
    pub fn try_acquire(self: &Arc<Self>, len: usize) -> Option<FixedBufLease> {
        if len <= self.small_slot_size && self.small_slots > 0 {
            if let Some(s) = Self::acquire_bit(&self.small_bits, self.small_slots) {
                let iov_index = (s / self.subs_per_iov) as u16;
                let offset = (s % self.subs_per_iov) * self.small_slot_size;
                return Some(FixedBufLease {
                    pool: Arc::clone(self),
                    iov_index,
                    offset,
                    slot_id: s,
                    is_small: true,
                    len,
                });
            }
        }
        if len <= self.iov_size {
            if let Some(l) = Self::acquire_bit(&self.large_bits, self.large_slots) {
                let iov_index = (self.small_iovs + l) as u16;
                return Some(FixedBufLease {
                    pool: Arc::clone(self),
                    iov_index,
                    offset: 0,
                    slot_id: l,
                    is_small: false,
                    len,
                });
            }
        }
        None
    }

    #[inline]
    fn buf_ptr(&self, iov_index: u16, offset: usize) -> *mut u8 {
        let byte_off = (iov_index as usize) * self.iov_size + offset;
        debug_assert!(byte_off < self.layout.size());
        // SAFETY: `iov_index` and `offset` are always within the single allocation.
        unsafe { self.ptr.add(byte_off) }
    }

    fn release(&self, slot_id: usize, is_small: bool) {
        let (bits, limit) = if is_small {
            (&self.small_bits, self.small_slots)
        } else {
            (&self.large_bits, self.large_slots)
        };
        debug_assert!(slot_id < limit);
        let w_idx = slot_id / 64;
        let mask = 1u64 << (slot_id % 64);
        let prev = bits[w_idx].fetch_or(mask, Ordering::Release);
        assert_eq!(
            prev & mask,
            0,
            "fixed read buffer pool double-release on slot {slot_id} (is_small={is_small})"
        );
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

/// Exclusive lease on one slot (or `4 KiB` sub-slot) inside a [`FixedReadPool`].
///
/// Safe to send and drop on any thread: dropping returns the slot to the
/// pool's freelist, and the internal `Arc<FixedReadPool>` guarantees the
/// underlying memory remains valid even if the ring has already been dropped.
pub struct FixedBufLease {
    pool: Arc<FixedReadPool>,
    iov_index: u16,
    offset: usize,
    slot_id: usize,
    is_small: bool,
    len: usize,
}

// SAFETY: A slot index is leased exclusively to one `FixedBufLease` at a time.
unsafe impl Send for FixedBufLease {}
unsafe impl Sync for FixedBufLease {}

impl FixedBufLease {
    /// The registered `io_uring` buffer index (`buf_index`).
    #[inline]
    pub fn slot(&self) -> u16 {
        self.iov_index
    }

    /// Byte offset inside the registered iovec (`0` for large/single-class slots).
    #[inline]
    pub fn iov_offset(&self) -> usize {
        self.offset
    }

    /// Whether this lease came from the small (`4 KiB`) sub-slot class.
    #[inline]
    pub fn is_small(&self) -> bool {
        self.is_small
    }

    /// Number of currently free slots in this lease's pool class.
    #[inline]
    pub fn pool_free_slots_for_class(&self) -> usize {
        if self.is_small {
            self.pool.small_free_slots()
        } else {
            self.pool.large_free_slots()
        }
    }

    /// Total number of slots in this lease's pool class.
    #[inline]
    pub fn pool_class_slots(&self) -> usize {
        if self.is_small {
            self.pool.small_slots
        } else {
            self.pool.large_slots
        }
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

    /// Full byte capacity of the underlying leased slot/sub-slot.
    #[inline]
    pub fn capacity(&self) -> usize {
        if self.is_small {
            self.pool.small_slot_size
        } else {
            self.pool.iov_size
        }
    }

    /// Raw pointer to the start of the leased slot/sub-slot.
    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.pool.buf_ptr(self.iov_index, self.offset) as *const u8
    }

    /// Raw mutable pointer to the start of the leased slot/sub-slot.
    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.pool.buf_ptr(self.iov_index, self.offset)
    }

    /// Shared slice over `[0..len]`.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: Exclusive lease over this slot; `len <= capacity()`.
        unsafe { std::slice::from_raw_parts(self.as_ptr(), self.len) }
    }

    /// Mutable slice over `[0..len]`.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: Exclusive lease over this slot; `len <= capacity()`.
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
        self.pool.release(self.slot_id, self.is_small);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn alloc_unregistered(slots: usize, slot_size: usize) -> Arc<FixedReadPool> {
        let total = slots.checked_mul(slot_size).unwrap();
        let layout = Layout::from_size_align(total, PAGE_ALIGN).unwrap();
        let ptr = unsafe { alloc::alloc(layout) };
        assert!(!ptr.is_null());
        Arc::new(FixedReadPool {
            ptr,
            layout,
            iov_size: slot_size,
            small_iovs: 0,
            small_slot_size: 0,
            subs_per_iov: 1,
            small_slots: 0,
            large_slots: slots,
            small_bits: init_free_bits(0),
            large_bits: init_free_bits(slots),
        })
    }

    fn alloc_unregistered_tiered(small_4k_iovs: usize, large_64k_iovs: usize) -> Arc<FixedReadPool> {
        let total_iovs = small_4k_iovs + large_64k_iovs;
        let total = total_iovs.checked_mul(TIERED_LARGE_SIZE).unwrap();
        let layout = Layout::from_size_align(total, PAGE_ALIGN).unwrap();
        let ptr = unsafe { alloc::alloc(layout) };
        assert!(!ptr.is_null());
        let small_slots = small_4k_iovs * TIERED_SUBS_PER_IOV;
        Arc::new(FixedReadPool {
            ptr,
            layout,
            iov_size: TIERED_LARGE_SIZE,
            small_iovs: small_4k_iovs,
            small_slot_size: TIERED_SMALL_SIZE,
            subs_per_iov: TIERED_SUBS_PER_IOV,
            small_slots,
            large_slots: large_64k_iovs,
            small_bits: init_free_bits(small_slots),
            large_bits: init_free_bits(large_64k_iovs),
        })
    }

    #[test]
    fn init_free_bits_masks_tail_word_including_u16_max() {
        for slots in [1usize, 63, 64, 65, 128, 512, u16::MAX as usize] {
            let bits = init_free_bits(slots);
            assert_eq!(bits.len(), slots.div_ceil(64));
            let ones: usize = bits
                .iter()
                .map(|w| w.load(Ordering::Relaxed).count_ones() as usize)
                .sum();
            assert_eq!(ones, slots, "slots={slots}");
            let rem = slots % 64;
            if rem != 0 {
                let tail = bits.last().unwrap().load(Ordering::Relaxed);
                assert_eq!(
                    tail >> rem,
                    0,
                    "unused tail bits must stay 0 for slots={slots}"
                );
            }
        }
    }

    #[test]
    fn bitmap_acquire_exhaust_and_cross_thread_release() {
        let slots = 130usize; // spans 3 words with 2 active bits in the tail word
        let pool = alloc_unregistered(slots, PAGE_ALIGN);
        assert_eq!(pool.free_slots(), slots);
        let mut leases = Vec::with_capacity(slots);
        let mut seen = vec![false; slots];
        for i in 0..slots {
            let mut lease = pool.try_acquire(PAGE_ALIGN).expect("slot free");
            let idx = lease.slot() as usize;
            assert!(!seen[idx], "duplicate slot {idx}");
            seen[idx] = true;
            assert_eq!(idx, i, "expected lowest free slot first");
            assert!(!lease.is_small());
            assert_eq!(lease.pool_class_slots(), slots);
            lease[0] = idx as u8;
            leases.push(lease);
        }
        assert_eq!(pool.free_slots(), 0);
        assert!(pool.try_acquire(PAGE_ALIGN).is_none());

        // Split releases across 4 threads to exercise concurrent fetch_or + Acquire/Release.
        let mut handles = Vec::new();
        for chunk_idx in 0..4 {
            let mut part = Vec::new();
            let take = if chunk_idx == 3 {
                leases.len()
            } else {
                leases.len() / (4 - chunk_idx)
            };
            for _ in 0..take {
                part.push(leases.pop().unwrap());
            }
            handles.push(std::thread::spawn(move || {
                for l in part {
                    assert_eq!(l[0], l.slot() as u8);
                    drop(l);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(pool.free_slots(), slots);
        assert!(pool.try_acquire(PAGE_ALIGN + 1).is_none());
    }

    #[test]
    fn tiered_subslice_offsets_fallback_and_cross_thread_release() {
        let small_iovs = 2usize; // 32 * 4 KiB sub-slots across iovecs 0..2
        let large_iovs = 3usize; // 3 * 64 KiB slots at iovecs 2..5
        let pool = alloc_unregistered_tiered(small_iovs, large_iovs);
        assert_eq!(pool.small_slots(), 32);
        assert_eq!(pool.large_slots(), 3);
        assert_eq!(pool.slots(), 35);
        assert_eq!(pool.small_free_slots(), 32);
        assert_eq!(pool.large_free_slots(), 3);
        assert_eq!(pool.free_slots(), 35);
        assert_eq!(pool.slot_size(), TIERED_LARGE_SIZE);

        // Exhaust all 32 small sub-slots and verify iov_index + offset + pointer math.
        let mut small_leases = Vec::with_capacity(32);
        for s in 0..32usize {
            let mut lease = pool.try_acquire(4096).expect("small slot free");
            assert!(lease.is_small());
            assert_eq!(lease.slot(), (s / 16) as u16);
            assert_eq!(lease.iov_offset(), (s % 16) * 4096);
            assert_eq!(lease.capacity(), 4096);
            assert_eq!(lease.pool_class_slots(), 32);
            let expected_ptr = unsafe { pool.ptr.add(s * 4096) };
            assert_eq!(lease.as_ptr(), expected_ptr as *const u8);
            lease.as_mut_slice().fill(s as u8);
            small_leases.push(lease);
        }
        assert_eq!(pool.small_free_slots(), 0);
        assert_eq!(pool.large_free_slots(), 3);

        // With small class exhausted, a 4 KiB request falls back to the large class.
        let mut fallback = pool.try_acquire(4096).expect("falls back to large slot");
        assert!(!fallback.is_small());
        assert_eq!(fallback.slot(), small_iovs as u16);
        assert_eq!(fallback.iov_offset(), 0);
        assert_eq!(fallback.capacity(), TIERED_LARGE_SIZE);
        assert_eq!(fallback.pool_class_slots(), 3);
        assert_eq!(fallback.pool_free_slots_for_class(), 2);
        let expected_large_ptr = unsafe { pool.ptr.add(small_iovs * TIERED_LARGE_SIZE) };
        assert_eq!(fallback.as_ptr(), expected_large_ptr as *const u8);
        fallback.as_mut_slice().fill(0xFE);

        // Remaining 2 large slots serve 64 KiB requests; oversized requests return None.
        let l1 = pool.try_acquire(TIERED_LARGE_SIZE).expect("large slot 1");
        assert_eq!(l1.slot(), (small_iovs + 1) as u16);
        let l2 = pool.try_acquire(TIERED_LARGE_SIZE).expect("large slot 2");
        assert_eq!(l2.slot(), (small_iovs + 2) as u16);
        assert_eq!(pool.free_slots(), 0);
        assert!(pool.try_acquire(4096).is_none());
        assert!(pool.try_acquire(TIERED_LARGE_SIZE).is_none());
        assert!(pool.try_acquire(TIERED_LARGE_SIZE + 1).is_none());

        // Cross-thread drop returns every sub-slot and large slot intact without overlap.
        let h_small = std::thread::spawn(move || {
            for (s, l) in small_leases.into_iter().enumerate() {
                assert!(l.as_slice().iter().all(|&b| b == s as u8));
                drop(l);
            }
        });
        let h_large = std::thread::spawn(move || {
            assert!(fallback.as_slice().iter().all(|&b| b == 0xFE));
            drop(fallback);
            drop(l1);
            drop(l2);
        });
        h_small.join().unwrap();
        h_large.join().unwrap();

        assert_eq!(pool.small_free_slots(), 32);
        assert_eq!(pool.large_free_slots(), 3);
        assert_eq!(pool.free_slots(), 35);
    }

    #[test]
    fn register_tiered_validates_bounds() {
        let ring = io_uring::IoUring::new(8).unwrap();
        assert!(FixedReadPool::register_tiered(&ring, 0, 0).is_err());
        assert!(FixedReadPool::register_tiered(&ring, 1, 0).is_err());
        assert!(FixedReadPool::register_tiered(&ring, 256, 769).is_err());
    }

    #[test]
    fn backing_region_covers_all_leases() {
        // Single-class pool
        let pool = alloc_unregistered(8, PAGE_ALIGN);
        let (base, len) = pool.backing_region();
        let base_addr = base as usize;
        let end_addr = base_addr.checked_add(len).unwrap();
        assert_eq!(len, 8 * PAGE_ALIGN);
        let mut leases = Vec::new();
        while let Some(lease) = pool.try_acquire(PAGE_ALIGN) {
            let start = lease.as_ptr() as usize;
            let stop = start.checked_add(lease.len()).unwrap();
            assert!(start >= base_addr && stop <= end_addr);
            leases.push(lease);
        }
        assert_eq!(leases.len(), 8);
        drop(leases);

        // Tiered pool (small + large classes)
        let tiered = alloc_unregistered_tiered(2, 3);
        let (t_base, t_len) = tiered.backing_region();
        let t_base_addr = t_base as usize;
        let t_end_addr = t_base_addr.checked_add(t_len).unwrap();
        assert_eq!(t_len, 5 * TIERED_LARGE_SIZE);
        let mut t_leases = Vec::new();
        while let Some(lease) = tiered.try_acquire(4096) {
            let start = lease.as_ptr() as usize;
            let stop = start.checked_add(lease.len()).unwrap();
            assert!(start >= t_base_addr && stop <= t_end_addr);
            t_leases.push(lease);
        }
        assert_eq!(t_leases.len(), tiered.slots());
    }
}
