//! Pre-registered reusable host memory region slab (`MrPool`) and leased `MrSlot`.

use std::alloc::{alloc_zeroed, dealloc, Layout};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::wire::RdmaDesc;
use crate::{MrHandle, MrInfo, RdmaBackend, RdmaError};

static NEXT_MR_POOL_ID: AtomicU64 = AtomicU64::new(1);
static MR_POOL_LEAKS: AtomicU64 = AtomicU64::new(0);

/// Total number of `MrPool` instances dropped without calling `deregister()`.
pub fn mr_pool_leak_count() -> u64 {
    MR_POOL_LEAKS.load(Ordering::Relaxed)
}

/// A leased fixed-size slot from `MrPool`.
#[derive(Debug, PartialEq, Eq)]
pub struct MrSlot {
    pub(crate) pool_id: u64,
    pub(crate) index: usize,
    pub(crate) offset: usize,
    len: usize,
    pub info: MrInfo,
}

impl MrSlot {
    /// Return the owning `MrPool` identifier.
    pub fn pool_id(&self) -> u64 {
        self.pool_id
    }

    /// Return the slot index inside its owning `MrPool`.
    pub fn index(&self) -> usize {
        self.index
    }

    /// Return the byte offset of this slot inside the slab.
    pub fn offset(&self) -> usize {
        self.offset
    }

    /// Return the length of this slot in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Return whether this slot has zero length.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Return the MR metadata for this slot.
    pub fn info(&self) -> &MrInfo {
        &self.info
    }

    /// Return a remote descriptor covering the first `len` bytes of this slot.
    pub fn remote_desc(&self, len: u32, qp_id: u32) -> Result<RdmaDesc, RdmaError> {
        if len as usize > self.len {
            return Err(RdmaError::InvalidArgument(format!(
                "requested len {len} exceeds slot size {}",
                self.len
            )));
        }
        Ok(RdmaDesc {
            remote_addr: self.info.addr,
            rkey: self.info.rkey,
            len,
            qp_id,
        })
    }
}

/// Pre-registered reusable host buffer slab with zero-alloc `lease` and `release`.
///
/// The backing memory is allocated once with 4096-byte page alignment and registered
/// as a single `MrHandle`. Callers must deregister `pool.mr()` via `pool.deregister(backend)`
/// before dropping the pool; dropping an underegistered pool leaks the pinned backing
/// pages (to prevent HCA DMA use-after-free), increments [`mr_pool_leak_count`], and
/// panics in both debug and release builds unless the thread is already unwinding.
pub struct MrPool {
    pool_id: u64,
    base: NonNull<u8>,
    layout: Layout,
    slot_size: usize,
    slot_count: usize,
    mr: MrHandle,
    free_list: Vec<usize>,
    leased: Vec<bool>,
    deregistered: bool,
}

// SAFETY: `MrPool` uniquely owns its page-aligned heap allocation and does not
// share interior pointers across threads.
unsafe impl Send for MrPool {}

impl MrPool {
    /// Allocate and register a slab of `slot_count` slots, each `slot_size` bytes.
    pub fn new<B: RdmaBackend>(
        backend: &mut B,
        slot_size: usize,
        slot_count: usize,
        access: u32,
    ) -> Result<Self, RdmaError> {
        if slot_size == 0 || slot_count == 0 {
            return Err(RdmaError::InvalidArgument(
                "slot_size and slot_count must be non-zero".into(),
            ));
        }
        let total = slot_size
            .checked_mul(slot_count)
            .ok_or_else(|| RdmaError::InvalidArgument("pool size overflow".into()))?;
        let layout = Layout::from_size_align(total, 4096)
            .map_err(|e| RdmaError::InvalidArgument(format!("invalid layout: {e}")))?;
        // SAFETY: `total > 0` and alignment is a power of two (4096).
        let ptr = unsafe { alloc_zeroed(layout) };
        let base = NonNull::new(ptr)
            .ok_or_else(|| RdmaError::NotAvailable("host slab allocation failed".into()))?;

        // SAFETY: `base` points to `total` valid bytes kept alive by `Self`.
        let mr = match unsafe { backend.reg_mr(base.as_ptr(), total, access) } {
            Ok(mr) => mr,
            Err(err) => {
                unsafe { dealloc(base.as_ptr(), layout) };
                return Err(err);
            }
        };

        let mut free_list = Vec::with_capacity(slot_count);
        for i in (0..slot_count).rev() {
            free_list.push(i);
        }

        Ok(Self {
            pool_id: NEXT_MR_POOL_ID.fetch_add(1, Ordering::Relaxed),
            base,
            layout,
            slot_size,
            slot_count,
            mr,
            free_list,
            leased: vec![false; slot_count],
            deregistered: false,
        })
    }

    /// Return the underlying registered MR handle.
    pub fn mr(&self) -> MrHandle {
        self.mr
    }

    /// Size of each slot in bytes.
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    /// Total number of slots in the slab.
    pub fn slot_count(&self) -> usize {
        self.slot_count
    }

    /// Number of currently free slots.
    pub fn available(&self) -> usize {
        self.free_list.len()
    }

    /// Lease a free slot without allocating.
    pub fn lease(&mut self) -> Result<MrSlot, RdmaError> {
        if self.deregistered {
            return Err(RdmaError::InvalidArgument(
                "MrPool is already deregistered".into(),
            ));
        }
        let index = self.free_list.pop().ok_or(RdmaError::PoolExhausted)?;
        self.leased[index] = true;
        let offset = index * self.slot_size;
        let info = MrInfo {
            addr: self.mr.info.addr + offset as u64,
            len: self.slot_size,
            lkey: self.mr.info.lkey,
            rkey: self.mr.info.rkey,
        };
        Ok(MrSlot {
            pool_id: self.pool_id,
            index,
            offset,
            len: self.slot_size,
            info,
        })
    }

    /// Return a previously leased slot to the free list without allocating.
    pub fn release(&mut self, slot: MrSlot) -> Result<(), RdmaError> {
        if slot.pool_id != self.pool_id {
            return Err(RdmaError::InvalidArgument(format!(
                "MrSlot pool_id {} does not match MrPool pool_id {}",
                slot.pool_id, self.pool_id
            )));
        }
        if slot.index >= self.slot_count {
            return Err(RdmaError::InvalidArgument(format!(
                "slot index {} out of range {}",
                slot.index, self.slot_count
            )));
        }
        if !self.leased[slot.index] {
            return Err(RdmaError::InvalidArgument(
                "double release of MrPool slot".into(),
            ));
        }
        if self.free_list.len() >= self.slot_count {
            return Err(RdmaError::InvalidArgument("MR pool free list full".into()));
        }
        self.leased[slot.index] = false;
        self.free_list.push(slot.index);
        Ok(())
    }

    /// Lease `n` free slots into `out` atomically.
    ///
    /// If fewer than `n` slots are available, any partially leased slots are
    /// rolled back to the free list and `Err(RdmaError::PoolExhausted)` is returned
    /// without modifying `out` or leaking slots.
    pub fn lease_n(&mut self, n: usize, out: &mut Vec<MrSlot>) -> Result<(), RdmaError> {
        if n == 0 {
            return Ok(());
        }
        if self.free_list.len() < n {
            return Err(RdmaError::PoolExhausted);
        }
        let start_len = out.len();
        out.reserve(n);
        for _ in 0..n {
            match self.lease() {
                Ok(slot) => out.push(slot),
                Err(err) => {
                    for slot in out.drain(start_len..) {
                        let _ = self.release(slot);
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    /// Return all slots in `slots` back to the free list.
    ///
    /// Validates every slot before mutating pool state so an invalid slot in
    /// the batch fails cleanly without partially releasing the batch.
    pub fn release_n(&mut self, slots: &mut Vec<MrSlot>) -> Result<(), RdmaError> {
        if slots.is_empty() {
            return Ok(());
        }
        let mut marked = 0usize;
        for slot in slots.iter() {
            let err = if slot.pool_id != self.pool_id {
                Some(RdmaError::InvalidArgument(format!(
                    "MrSlot pool_id {} does not match MrPool pool_id {}",
                    slot.pool_id, self.pool_id
                )))
            } else if slot.index >= self.slot_count {
                Some(RdmaError::InvalidArgument(format!(
                    "slot index {} out of range {}",
                    slot.index, self.slot_count
                )))
            } else if !self.leased[slot.index] {
                Some(RdmaError::InvalidArgument(
                    "double or duplicate release of MrPool slot".into(),
                ))
            } else {
                None
            };
            if let Some(err) = err {
                for prev in &slots[..marked] {
                    self.leased[prev.index] = true;
                }
                return Err(err);
            }
            self.leased[slot.index] = false;
            marked += 1;
        }
        if self
            .free_list
            .len()
            .checked_add(slots.len())
            .is_none_or(|total| total > self.slot_count)
        {
            for prev in &slots[..marked] {
                self.leased[prev.index] = true;
            }
            return Err(RdmaError::InvalidArgument("MR pool free list full".into()));
        }
        for slot in slots.drain(..) {
            self.free_list.push(slot.index);
        }
        Ok(())
    }

    /// Borrow a slot's backing memory as a shared slice.
    pub fn slot_slice(&self, slot: &MrSlot) -> &[u8] {
        assert!(!self.deregistered, "MrPool is already deregistered");
        assert_eq!(slot.pool_id, self.pool_id, "MrSlot pool_id mismatch");
        assert!(
            slot.index < self.slot_count && self.leased[slot.index],
            "MrSlot index {} is not currently leased",
            slot.index
        );
        assert!(
            slot.offset
                .checked_add(slot.len)
                .is_some_and(|end| end <= self.layout.size()),
            "MrSlot range out of bounds"
        );
        // SAFETY: slot offset and len are bounded by the allocated slab.
        unsafe { std::slice::from_raw_parts(self.base.as_ptr().add(slot.offset), slot.len) }
    }

    /// Borrow a slot's backing memory as a mutable slice.
    pub fn slot_slice_mut(&mut self, slot: &MrSlot) -> &mut [u8] {
        assert!(!self.deregistered, "MrPool is already deregistered");
        assert_eq!(slot.pool_id, self.pool_id, "MrSlot pool_id mismatch");
        assert!(
            slot.index < self.slot_count && self.leased[slot.index],
            "MrSlot index {} is not currently leased",
            slot.index
        );
        assert!(
            slot.offset
                .checked_add(slot.len)
                .is_some_and(|end| end <= self.layout.size()),
            "MrSlot range out of bounds"
        );
        // SAFETY: slot offset and len are bounded by the allocated slab and `&mut self`
        // guarantees unique access.
        unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr().add(slot.offset), slot.len) }
    }

    /// Explicitly deregister the backing MR before dropping the slab.
    pub fn deregister<B: RdmaBackend>(&mut self, backend: &mut B) -> Result<(), RdmaError> {
        if !self.deregistered {
            backend.dereg_mr(self.mr)?;
            self.deregistered = true;
        }
        Ok(())
    }
}

impl Drop for MrPool {
    fn drop(&mut self) {
        if !self.deregistered {
            MR_POOL_LEAKS.fetch_add(1, Ordering::Relaxed);
            // Leak the pinned backing pages rather than freeing memory the HCA
            // may still DMA into, and fail loudly in release and debug builds
            // unless we are already unwinding.
            if !std::thread::panicking() {
                assert!(
                    self.deregistered,
                    "MrPool dropped without calling deregister()"
                );
            }
            return;
        }
        // SAFETY: allocated with `alloc_zeroed(self.layout)` and MR has been deregistered.
        unsafe { dealloc(self.base.as_ptr(), self.layout) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockRdmaBackend;
    use crate::DEFAULT_MR_ACCESS;

    #[test]
    fn mr_pool_lease_n_and_release_n_exact_capacity() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 4, DEFAULT_MR_ACCESS).unwrap();
        let mut slots = Vec::new();

        pool.lease_n(0, &mut slots).unwrap();
        assert!(slots.is_empty());
        assert_eq!(pool.available(), 4);

        pool.lease_n(4, &mut slots).unwrap();
        assert_eq!(slots.len(), 4);
        assert_eq!(pool.available(), 0);
        let mut seen = [false; 4];
        for s in &slots {
            assert!(!seen[s.index]);
            seen[s.index] = true;
            assert_eq!(s.offset, s.index * 4096);
        }

        pool.release_n(&mut slots).unwrap();
        assert!(slots.is_empty());
        assert_eq!(pool.available(), 4);

        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_lease_n_rollback_on_exhaustion() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 3, DEFAULT_MR_ACCESS).unwrap();
        let mut slots = Vec::new();

        pool.lease_n(2, &mut slots).unwrap();
        assert_eq!(slots.len(), 2);
        assert_eq!(pool.available(), 1);

        let err = pool.lease_n(2, &mut slots).unwrap_err();
        assert!(matches!(err, RdmaError::PoolExhausted));
        assert_eq!(slots.len(), 2);
        assert_eq!(pool.available(), 1);

        pool.lease_n(1, &mut slots).unwrap();
        assert_eq!(slots.len(), 3);
        assert_eq!(pool.available(), 0);

        pool.release_n(&mut slots).unwrap();
        assert_eq!(pool.available(), 3);

        let err = pool.lease_n(4, &mut slots).unwrap_err();
        assert!(matches!(err, RdmaError::PoolExhausted));
        assert!(slots.is_empty());
        assert_eq!(pool.available(), 3);

        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_release_n_rejects_foreign_pool_atomically() {
        let mut backend = MockRdmaBackend::new();
        let mut pool_a = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
        let mut pool_b = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
        let mut slots = Vec::new();
        pool_a.lease_n(1, &mut slots).unwrap();
        slots.push(pool_b.lease().unwrap());

        let err = pool_a.release_n(&mut slots).unwrap_err();
        assert!(matches!(err, RdmaError::InvalidArgument(_)));
        assert_eq!(slots.len(), 2);
        assert_eq!(pool_a.available(), 1);
        assert_eq!(pool_b.available(), 0);

        let foreign = slots.pop().unwrap();
        pool_b.release(foreign).unwrap();
        pool_a.release_n(&mut slots).unwrap();
        assert_eq!(pool_a.available(), 2);
        assert_eq!(pool_b.available(), 1);

        pool_a.deregister(&mut backend).unwrap();
        pool_b.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_release_n_rejects_duplicate_index_atomically() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
        let s0 = pool.lease().unwrap();
        let dup = MrSlot {
            pool_id: s0.pool_id,
            index: s0.index,
            offset: s0.offset,
            len: s0.len,
            info: s0.info,
        };
        let mut batch = vec![s0, dup];

        let err = pool.release_n(&mut batch).unwrap_err();
        assert!(matches!(err, RdmaError::InvalidArgument(_)));
        assert_eq!(batch.len(), 2);
        assert_eq!(pool.available(), 1);
        assert!(pool.leased[batch[0].index]);

        batch.pop();
        pool.release_n(&mut batch).unwrap();
        assert_eq!(pool.available(), 2);

        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_slot_slice_panics_when_deregistered() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
        let slot = pool.lease().unwrap();
        pool.deregister(&mut backend).unwrap();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.slot_slice(&slot);
        }));
        assert!(res.is_err(), "expected panic on deregistered pool");
    }

    #[test]
    fn mr_pool_slot_slice_mut_panics_when_unleased() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
        let slot = pool.lease().unwrap();
        let forged = MrSlot {
            pool_id: slot.pool_id,
            index: slot.index,
            offset: slot.offset,
            len: slot.len,
            info: slot.info,
        };
        pool.release(slot).unwrap();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.slot_slice_mut(&forged);
        }));
        assert!(res.is_err(), "expected panic on unleased slot");
        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_drop_without_deregister_panics_and_counts_leak() {
        let before = mr_pool_leak_count();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut backend = MockRdmaBackend::new();
            let _pool = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
            // Intentionally drop `_pool` without calling `deregister()`.
        }));
        let err = res.expect_err("expected release-safe panic on leaked MrPool");
        let msg = err
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| err.downcast_ref::<String>().map(|s| s.as_str()))
            .unwrap_or("");
        assert!(
            msg.contains("MrPool dropped without calling deregister()"),
            "unexpected panic: {msg}"
        );
        assert!(
            mr_pool_leak_count() > before,
            "expected leak counter to increment (before={before}, after={})",
            mr_pool_leak_count()
        );
    }

    #[test]
    fn mr_pool_slot_slice_out_of_bounds_panics() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
        let mut slot = pool.lease().unwrap();
        slot.len = 8192;
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.slot_slice(&slot);
        }));
        let err = res.expect_err("expected MrSlot range out of bounds panic");
        let msg = err
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| err.downcast_ref::<String>().map(|s| s.as_str()))
            .unwrap_or("");
        assert!(
            msg.contains("MrSlot range out of bounds"),
            "unexpected panic: {msg}"
        );
        slot.len = 4096;
        pool.release(slot).unwrap();
        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_lease_after_deregister_fails() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
        pool.deregister(&mut backend).unwrap();
        assert!(matches!(pool.lease(), Err(RdmaError::InvalidArgument(_))));
    }
}
