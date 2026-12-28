//! Thread-local guard marking lane reactor threads.
//!
//! Blocking I/O helpers (synchronous RPC clients, blocking file fallbacks,
//! `to_socket_addrs`, etc.) call [`assert_not_on_lane_thread`] so any
//! accidental blocking call on a lane reactor thread fails loudly in both
//! debug and release builds, including inside unit tests without `strace`.

use std::cell::Cell;

thread_local! {
    static IN_LANE_REACTOR: Cell<bool> = const { Cell::new(false) };
}

/// RAII guard marking the current thread as a lane reactor thread until dropped.
#[must_use = "keep the guard alive for the duration of the lane reactor loop"]
pub struct LaneThreadGuard {
    prev: bool,
}

impl Drop for LaneThreadGuard {
    fn drop(&mut self) {
        IN_LANE_REACTOR.with(|flag| flag.set(self.prev));
    }
}

/// Enter lane reactor context on the current thread.
///
/// Nested calls save and restore the previous state on drop.
pub fn enter_lane_thread() -> LaneThreadGuard {
    let prev = IN_LANE_REACTOR.with(|flag| flag.replace(true));
    LaneThreadGuard { prev }
}

/// Returns `true` if the current thread is inside [`enter_lane_thread`].
#[inline]
pub fn is_on_lane_thread() -> bool {
    IN_LANE_REACTOR.with(|flag| flag.get())
}

/// Panics (in both debug and release builds) if called on a lane reactor thread.
#[inline]
pub fn assert_not_on_lane_thread(op: &'static str) {
    assert!(
        !is_on_lane_thread(),
        "blocking operation `{op}` called on a lane reactor thread"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_toggles_and_nests_cleanly() {
        assert!(!is_on_lane_thread());
        assert_not_on_lane_thread("outside_op");

        {
            let _outer = enter_lane_thread();
            assert!(is_on_lane_thread());
            {
                let _inner = enter_lane_thread();
                assert!(is_on_lane_thread());
            }
            assert!(is_on_lane_thread());
        }

        assert!(!is_on_lane_thread());
    }

    #[test]
    #[should_panic(expected = "blocking operation `sync_rpc` called on a lane reactor thread")]
    fn assert_panics_inside_lane_thread() {
        let _guard = enter_lane_thread();
        assert_not_on_lane_thread("sync_rpc");
    }
}
