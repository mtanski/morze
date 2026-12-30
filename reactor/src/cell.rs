//! Single-lane interior mutability primitives with release-mode re-entrancy checks.

use std::cell::{Cell, UnsafeCell};

struct InUseGuard<'a>(&'a Cell<bool>);

impl Drop for InUseGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// Lane-owned interior mutability cell with zero locks and zero atomics.
///
/// Mirrors the single-lane ownership discipline of `laneio::Ring`: one thread
/// owns and accesses the cell, re-entrancy is rejected with a release-mode
/// `assert!`, and an RAII drop guard resets `in_use` even if the closure panics.
pub struct LaneCell<T> {
    value: UnsafeCell<T>,
    in_use: Cell<bool>,
    #[cfg(debug_assertions)]
    owner: Cell<Option<std::thread::ThreadId>>,
}

// SAFETY: A `LaneCell<T>` is designed to be held behind `Arc` / shared state
// during lane spawn and accessed exclusively by its single owning lane thread.
// `with`/`with_mut` guard against re-entrancy with a release-mode `assert!`,
// and debug builds additionally verify single-thread affinity via `owner`.
unsafe impl<T: Send> Sync for LaneCell<T> {}

impl<T> LaneCell<T> {
    #[inline]
    pub const fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(value),
            in_use: Cell::new(false),
            #[cfg(debug_assertions)]
            owner: Cell::new(None),
        }
    }

    #[inline]
    fn enter(&self) -> InUseGuard<'_> {
        #[cfg(debug_assertions)]
        {
            let tid = std::thread::current().id();
            match self.owner.get() {
                None => self.owner.set(Some(tid)),
                Some(owner) => assert_eq!(
                    owner, tid,
                    "LaneCell accessed from wrong thread (owner={owner:?}, current={tid:?})"
                ),
            }
        }
        assert!(
            !self.in_use.get(),
            "re-entrant access to LaneCell while borrow is active"
        );
        self.in_use.set(true);
        InUseGuard(&self.in_use)
    }

    /// Borrow the inner value for the duration of `f`.
    #[inline]
    pub fn with<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        let _guard = self.enter();
        // SAFETY: `enter()` verified no active borrow exists and `InUseGuard`
        // keeps `in_use` set until `f` returns or unwinds.
        let r = unsafe { &*self.value.get() };
        f(r)
    }

    /// Mutably borrow the inner value for the duration of `f`.
    #[inline]
    pub fn with_mut<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
        let _guard = self.enter();
        // SAFETY: `enter()` verified no active borrow exists and `InUseGuard`
        // keeps `in_use` set until `f` returns or unwinds.
        let r = unsafe { &mut *self.value.get() };
        f(r)
    }
}

/// Lane-local FIFO queue backed by [`LaneCell<Vec<T>>`].
pub struct LaneQueue<T> {
    inner: LaneCell<Vec<T>>,
}

impl<T> LaneQueue<T> {
    #[inline]
    pub const fn new() -> Self {
        Self {
            inner: LaneCell::new(Vec::new()),
        }
    }

    #[inline]
    pub fn push(&self, item: T) {
        self.inner.with_mut(|q| q.push(item));
    }

    #[inline]
    pub fn drain_into(&self, out: &mut Vec<T>) -> usize {
        self.inner.with_mut(|q| {
            let n = q.len();
            if n > 0 {
                out.append(q);
            }
            n
        })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.with(Vec::is_empty)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.with(Vec::len)
    }
}

impl<T> Default for LaneQueue<T> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lane_cell_rejects_reentrancy_and_resets_after_panic() {
        let cell = LaneCell::new(10u32);

        // Re-entrant with_mut panics in both debug and release builds.
        let reentrant = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cell.with_mut(|v| {
                *v += 1;
                cell.with(|inner| *inner);
            });
        }));
        assert!(reentrant.is_err());

        // Drop guard reset in_use so subsequent access succeeds and sees mutation.
        assert_eq!(cell.with(|v| *v), 11);

        // Panic inside closure also resets in_use.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cell.with_mut(|v| {
                *v = 42;
                panic!("boom");
            });
        }));
        assert!(panicked.is_err());
        assert_eq!(cell.with(|v| *v), 42);
    }

    #[test]
    fn lane_queue_push_drain_len_and_is_empty() {
        let q: LaneQueue<u32> = LaneQueue::default();
        assert!(q.is_empty());
        assert_eq!(q.len(), 0);

        q.push(1);
        q.push(2);
        q.push(3);
        assert!(!q.is_empty());
        assert_eq!(q.len(), 3);

        let mut out = vec![0];
        assert_eq!(q.drain_into(&mut out), 3);
        assert_eq!(out, vec![0, 1, 2, 3]);
        assert!(q.is_empty());
        assert_eq!(q.len(), 0);
        assert_eq!(q.drain_into(&mut out), 0);
    }
}
