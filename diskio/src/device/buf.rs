//! 4 KiB-aligned staging buffers, lane-local recycle pools, and zero-copy
//! `bytes::Buf` owners for `O_DIRECT` device I/O.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use super::ALIGN;

/// Bounded lane-local freelist of `AlignedBuf`s so fallback `opcode::Read`
/// paths reuse already-faulted 4 KiB-aligned pages instead of calling
/// `alloc`/`dealloc` (and triggering kernel page faults) on every read.
///
/// Safety: shared-nothing lane-owned state; `acquire` and `recycle` must
/// run on the owning lane thread.
pub struct AlignedBufPool {
    /// Lazily bound to the first thread that calls `acquire`, so a pool
    /// created on a spawning thread and moved to a lane thread recycles
    /// normally without permitting cross-thread access to `free`.
    owner: std::sync::OnceLock<std::thread::ThreadId>,
    slot_size: usize,
    max_cached: usize,
    free: std::cell::UnsafeCell<Vec<AlignedBuf>>,
}

// SAFETY: one pool instance is owned per lane thread and only accessed there.
// `OnceLock` safely arbitrates one-time lazy owner binding; `acquire` asserts
// `owner` and `recycle` checks `owner` before touching `free`, so cross-thread
// drops deallocate directly without accessing the `UnsafeCell`.
unsafe impl Sync for AlignedBufPool {}

impl AlignedBufPool {
    pub fn new(slot_size: usize, max_cached: usize) -> Arc<Self> {
        Arc::new(Self {
            owner: std::sync::OnceLock::new(),
            slot_size,
            max_cached,
            free: std::cell::UnsafeCell::new(Vec::with_capacity(max_cached.min(64))),
        })
    }

    pub fn acquire(self: &Arc<Self>, len: usize) -> AlignedBuf {
        let cur = std::thread::current().id();
        let owner = *self.owner.get_or_init(|| cur);
        assert_eq!(
            owner, cur,
            "AlignedBufPool::acquire called from non-owning thread"
        );
        if len == self.slot_size {
            // SAFETY: lane-local freelist; verified current thread owns `self`.
            let free = unsafe { &mut *self.free.get() };
            if let Some(mut buf) = free.pop() {
                buf.pool = Some(Arc::clone(self));
                return buf;
            }
        }
        // Zero on cold-miss so `&mut [u8]` over a pooled `AlignedBuf` is never
        // uninitialized UB; warm hits reuse already-zeroed/written pages.
        let mut buf = AlignedBuf::zeroed(len);
        if len == self.slot_size {
            buf.pool = Some(Arc::clone(self));
        }
        buf
    }

    fn recycle(&self, mut buf: AlignedBuf) {
        buf.pool = None;
        if buf.layout.size() != self.slot_size
            || self.owner.get().copied() != Some(std::thread::current().id())
        {
            return;
        }
        // SAFETY: verified current thread is `self.owner`.
        let free = unsafe { &mut *self.free.get() };
        if free.len() < self.max_cached {
            free.push(buf);
        }
    }
}

/// 4096-aligned heap buffer for direct IO staging.
pub struct AlignedBuf {
    ptr: *mut u8,
    layout: std::alloc::Layout,
    pool: Option<Arc<AlignedBufPool>>,
}

impl AlignedBuf {
    pub fn zeroed(len: usize) -> Self {
        let layout =
            std::alloc::Layout::from_size_align(len.max(1), ALIGN as usize).expect("aligned layout");
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        assert!(!ptr.is_null(), "aligned allocation failed");
        Self {
            ptr,
            layout,
            pool: None,
        }
    }

    /// Uninitialized allocation for device-read targets: the
    /// kernel fills every byte before the completion is handed
    /// out (and completion length-checks first), so the memset
    /// pass of `zeroed` is pure waste on the read path.
    ///
    /// # Safety
    /// The caller must initialize every byte that is subsequently read
    /// (for example, via a successful `O_DIRECT` read covering that range).
    pub unsafe fn uninit(len: usize) -> Self {
        let layout =
            std::alloc::Layout::from_size_align(len.max(1), ALIGN as usize).expect("aligned layout");
        // SAFETY: allocation only; contents are written by the
        // device before any read (see above).
        let ptr = unsafe { std::alloc::alloc(layout) };
        assert!(!ptr.is_null(), "aligned allocation failed");
        Self {
            ptr,
            layout,
            pool: None,
        }
    }

    /// Detach this buffer from any lane-local `AlignedBufPool` so that
    /// dropping it on another thread frees it directly instead of touching
    /// the pool's `UnsafeCell<Vec>`.
    pub fn detach_pool(&mut self) {
        self.pool = None;
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }

    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.layout.size()) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }
}

impl Deref for AlignedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl DerefMut for AlignedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            let recycled = Self {
                ptr: self.ptr,
                layout: self.layout,
                pool: None,
            };
            // Mark self as empty before passing ownership to pool.
            self.ptr = std::ptr::null_mut();
            pool.recycle(recycled);
            return;
        }
        if !self.ptr.is_null() {
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }
}

// SAFETY: the buffer is only borrowed for the duration of one
// synchronous submission wait (callers hold it until completion);
// moving it between threads transfers that exclusive borrow.
unsafe impl Send for AlignedBuf {}
unsafe impl Sync for AlignedBuf {}

/// Zero-copy `bytes::Buf` view over an `Arc<AlignedBuf>` range:
/// get payloads share the staging/device buffer (the Arc keeps it
/// alive; readers only read). Used via `Bytes::from_owner`.
pub struct AlignedOwner {
    buf: Arc<AlignedBuf>,
    range: std::ops::Range<usize>,
}

impl AlignedOwner {
    pub fn new(buf: Arc<AlignedBuf>, range: std::ops::Range<usize>) -> Self {
        Self { buf, range }
    }
}

impl AsRef<[u8]> for AlignedOwner {
    fn as_ref(&self) -> &[u8] {
        &self.buf.as_slice()[self.range.clone()]
    }
}

impl bytes::Buf for AlignedOwner {
    fn remaining(&self) -> usize {
        self.range.end - self.range.start
    }

    fn chunk(&self) -> &[u8] {
        &self.buf.as_slice()[self.range.clone()]
    }

    fn advance(&mut self, cnt: usize) {
        assert!(
            cnt <= self.remaining(),
            "AlignedOwner::advance out of bounds: {cnt} > {}",
            self.remaining()
        );
        self.range.start += cnt;
    }
}

/// Zero-copy `bytes::Buf` view over a `laneio::FixedBufLease` range:
/// used via `Bytes::from_owner`. Dropping the last `Bytes` clone (on
/// the lane thread or any other thread) drops the lease and returns
/// the slot to the registered `FixedReadPool`.
pub struct FixedBufOwner {
    lease: laneio::FixedBufLease,
    range: std::ops::Range<usize>,
}

impl FixedBufOwner {
    pub fn new(lease: laneio::FixedBufLease, range: std::ops::Range<usize>) -> Self {
        Self { lease, range }
    }
}

impl AsRef<[u8]> for FixedBufOwner {
    fn as_ref(&self) -> &[u8] {
        &self.lease.as_slice()[self.range.clone()]
    }
}

impl bytes::Buf for FixedBufOwner {
    fn remaining(&self) -> usize {
        self.range.end - self.range.start
    }

    fn chunk(&self) -> &[u8] {
        &self.lease.as_slice()[self.range.clone()]
    }

    fn advance(&mut self, cnt: usize) {
        assert!(
            cnt <= self.remaining(),
            "FixedBufOwner::advance out of bounds: {cnt} > {}",
            self.remaining()
        );
        self.range.start += cnt;
    }
}

pub(crate) fn align_up(v: u64, align: u64) -> u64 {
    v.div_ceil(align) * align
}
