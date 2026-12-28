//! Runtime-checked single-lane interior mutability with yield-guard tracking.
//!
//! [`LaneCell`] provides zero-atomic, zero-lock interior mutability for
//! lane-owned state, mirroring `RefCell` semantics with a thread-local
//! active-borrow depth counter checked unconditionally by fiber yield
//! points (`FiberApi` / `GenericFiberApi::yield_op`). Holding a
//! [`LaneRef`] or [`LaneRefMut`] across a cooperative fiber yield panics
//! even in release builds so aliasing bugs cannot survive past the yield.

use std::cell::{Cell, UnsafeCell};
use std::ops::{Deref, DerefMut};

thread_local! {
    static LANE_CELL_BORROW_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Returns `true` if the current thread holds any active [`LaneCell`] borrow.
#[inline]
pub fn has_active_lane_cell_borrow() -> bool {
    LANE_CELL_BORROW_DEPTH.with(|d| d.get() != 0)
}

#[inline]
fn inc_borrow_depth() {
    LANE_CELL_BORROW_DEPTH.with(|d| {
        let cur = d.get();
        let next = cur
            .checked_add(1)
            .expect("LaneCell borrow depth counter overflow");
        d.set(next);
    });
}

#[inline]
fn dec_borrow_depth() {
    LANE_CELL_BORROW_DEPTH.with(|d| {
        let cur = d.get();
        assert!(cur > 0, "LaneCell borrow depth counter underflow");
        d.set(cur - 1);
    });
}

/// Single-lane runtime-checked cell wrapping `UnsafeCell<T>` with a
/// non-atomic `Cell<isize>` borrow flag.
///
/// Borrow state encoding:
/// - `0`: unborrowed
/// - `> 0`: number of active shared [`LaneRef`] borrows
/// - `-1`: one active exclusive [`LaneRefMut`] borrow
///
/// Intentionally `!Sync` and `!Send` when `T` is; lane-owned state stays
/// on its single owning lane thread.
pub struct LaneCell<T> {
    value: UnsafeCell<T>,
    borrow: Cell<isize>,
}

impl<T> LaneCell<T> {
    /// Create a new unborrowed `LaneCell`.
    #[inline]
    pub const fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(value),
            borrow: Cell::new(0),
        }
    }

    /// Immutably borrow the contained value.
    ///
    /// Panics if the value is currently mutably borrowed.
    #[inline]
    pub fn borrow(&self) -> LaneRef<'_, T> {
        let state = self.borrow.get();
        assert!(state >= 0, "LaneCell already mutably borrowed");
        let next = state
            .checked_add(1)
            .expect("LaneCell shared borrow count overflow");
        self.borrow.set(next);
        inc_borrow_depth();
        // SAFETY: `state >= 0` guarantees no mutable borrow exists, and the
        // borrow count stays > 0 until the returned `LaneRef` is dropped.
        LaneRef {
            value: unsafe { &*self.value.get() },
            borrow: &self.borrow,
        }
    }

    /// Mutably borrow the contained value.
    ///
    /// Panics if the value is currently borrowed (shared or mutable).
    #[inline]
    pub fn borrow_mut(&self) -> LaneRefMut<'_, T> {
        let state = self.borrow.get();
        assert!(state == 0, "LaneCell already borrowed (state={state})");
        self.borrow.set(-1);
        inc_borrow_depth();
        // SAFETY: `state == 0` guarantees exclusive access, and `borrow`
        // remains `-1` until the returned `LaneRefMut` is dropped.
        LaneRefMut {
            value: unsafe { &mut *self.value.get() },
            borrow: &self.borrow,
        }
    }

    /// Returns `true` if any shared or mutable borrow is currently active.
    #[inline]
    pub fn is_borrowed(&self) -> bool {
        self.borrow.get() != 0
    }

    /// Returns `true` if an exclusive mutable borrow is currently active.
    #[inline]
    pub fn is_mut_borrowed(&self) -> bool {
        self.borrow.get() < 0
    }

    /// Returns a mutable reference to the underlying value when holding
    /// `&mut self` (no runtime check needed).
    #[inline]
    pub fn get_mut(&mut self) -> &mut T {
        self.value.get_mut()
    }

    /// Consume the cell and return the inner value.
    #[inline]
    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }
}

impl<T: Default> Default for LaneCell<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

/// Shared RAII borrow guard for [`LaneCell`].
pub struct LaneRef<'a, T> {
    value: &'a T,
    borrow: &'a Cell<isize>,
}

impl<T> Deref for LaneRef<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        self.value
    }
}

impl<T> Drop for LaneRef<'_, T> {
    #[inline]
    fn drop(&mut self) {
        let state = self.borrow.get();
        assert!(state > 0, "LaneRef drop saw invalid borrow state {state}");
        self.borrow.set(state - 1);
        dec_borrow_depth();
    }
}

/// Exclusive mutable RAII borrow guard for [`LaneCell`].
pub struct LaneRefMut<'a, T> {
    value: &'a mut T,
    borrow: &'a Cell<isize>,
}

impl<T> Deref for LaneRefMut<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        self.value
    }
}

impl<T> DerefMut for LaneRefMut<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        self.value
    }
}

impl<T> Drop for LaneRefMut<'_, T> {
    #[inline]
    fn drop(&mut self) {
        let state = self.borrow.get();
        assert!(
            state == -1,
            "LaneRefMut drop saw invalid borrow state {state}"
        );
        self.borrow.set(0);
        dec_borrow_depth();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lane_cell_borrow_and_borrow_mut_track_depth() {
        let cell = LaneCell::new(10u32);
        assert!(!cell.is_borrowed());
        assert!(!has_active_lane_cell_borrow());

        {
            let r1 = cell.borrow();
            let r2 = cell.borrow();
            assert_eq!(*r1, 10);
            assert_eq!(*r2, 10);
            assert!(cell.is_borrowed());
            assert!(!cell.is_mut_borrowed());
            assert!(has_active_lane_cell_borrow());
        }
        assert!(!cell.is_borrowed());
        assert!(!has_active_lane_cell_borrow());

        {
            let mut m = cell.borrow_mut();
            *m += 5;
            assert!(cell.is_borrowed());
            assert!(cell.is_mut_borrowed());
            assert!(has_active_lane_cell_borrow());
        }
        assert!(!cell.is_borrowed());
        assert!(!has_active_lane_cell_borrow());
        assert_eq!(*cell.borrow(), 15);
    }

    #[test]
    #[should_panic(expected = "LaneCell already mutably borrowed")]
    fn lane_cell_rejects_shared_during_mut() {
        let cell = LaneCell::new(1u32);
        let _m = cell.borrow_mut();
        let _r = cell.borrow();
    }

    #[test]
    #[should_panic(expected = "LaneCell already borrowed")]
    fn lane_cell_rejects_mut_during_shared() {
        let cell = LaneCell::new(1u32);
        let _r = cell.borrow();
        let _m = cell.borrow_mut();
    }
}
