//! Self-owned reactor runtime: one thread, `run()` loop, caller-owned shutdown.
//!
//! The loop is adaptive, not fixed-tick: while any task reports
//! [`TaskStatus::Ready`] it re-polls immediately (a lane thread owns
//! its core), a parked task's wake deadline is slept out to the
//! microsecond, and only when every task is idle does it nap for
//! [`IDLE_SLEEP_US`] instead of the old 1 ms floor. Wake deadlines
//! live on the tasks themselves (`PollTask::wake_at`); there is no
//! separate timer registry to keep in sync with them.
//!
//! Fibers are ordinary executor tasks via the bridge/fiber-task
//! adapters in the shinkansen reactor module -- this runtime knows
//! tasks, not fibers.

use super::executor::{Executor, ExecutorPoll};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

/// Pin the calling thread to `cpu` (best-effort): false on any
/// failure (cgroup restrictions, invalid cpu) -- pinning is a
/// performance preference, never a correctness requirement, so
/// callers log-and-continue.
pub fn pin_current_thread(cpu: usize) -> bool {
    // cpu_set_t holds 1024 bits; libc's CPU_SET panics past that.
    // Out-of-range (or simply offline) cpus fail here or in the
    // syscall -- either way, gracefully.
    if cpu >= 1024 {
        return false;
    }
    // SAFETY: cpu_set_t is plain data; sched_setaffinity reads it
    // synchronously during the call.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0
    }
}

static PIN_CPUS: OnceLock<Vec<usize>> = OnceLock::new();
static PIN_NEXT: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(target_os = "linux", test))]
fn resolve_allowed_cpus(mut allowed: Vec<usize>, online: isize) -> Vec<usize> {
    let unrestricted = online > 1
        && allowed.len() == online as usize
        && allowed.first().copied() == Some(0);
    if unrestricted {
        allowed.remove(0);
    }
    allowed
}

fn pin_cpu_set() -> &'static [usize] {
    PIN_CPUS.get_or_init(|| {
        if let Ok(list) = std::env::var("SNODE_PIN_CPUS") {
            let cpus: Vec<usize> = list
                .split(',')
                .filter_map(|s| s.trim().parse().ok())
                .collect();
            if !cpus.is_empty() {
                return cpus;
            }
        }
        #[cfg(target_os = "linux")]
        {
            // SAFETY: `cpu_set_t` is plain zero-initialized data populated by the kernel.
            unsafe {
                let mut set: libc::cpu_set_t = std::mem::zeroed();
                if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set)
                    == 0
                {
                    let mut allowed = Vec::new();
                    for cpu in 0..libc::CPU_SETSIZE as usize {
                        if libc::CPU_ISSET(cpu, &set) {
                            allowed.push(cpu);
                        }
                    }
                    if !allowed.is_empty() {
                        let online = libc::sysconf(libc::_SC_NPROCESSORS_ONLN) as isize;
                        return resolve_allowed_cpus(allowed, online);
                    }
                }
            }
        }
        let n = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        // Core 0 stays for the OS/kernel; lane threads take 1..n.
        if n > 1 {
            (1..n).collect()
        } else {
            vec![0]
        }
    })
}

/// Pin the calling thread to the next core in the pin set
/// (round-robin across spawns, so lanes spawned first take the
/// first cores, workers the following ones). The set comes from
/// `SNODE_PIN_CPUS` (comma list) or defaults to every core but 0.
/// `SNODE_PIN=0` disables. True when the thread is now pinned.
pub fn pin_next_thread() -> bool {
    if std::env::var_os("SNODE_PIN").is_some_and(|v| v == "0") {
        return false;
    }
    let cpus = pin_cpu_set();
    if cpus.is_empty() {
        return false;
    }
    let i = PIN_NEXT.fetch_add(1, Ordering::Relaxed);
    pin_current_thread(cpus[i % cpus.len()])
}

/// How long the run loop naps when every task is idle and no wake
/// deadline is pending: an idle lane wakes the next event an order
/// of magnitude sooner than the old 1 ms floor, without burning a
/// core.
const IDLE_SLEEP_US: u64 = 50;

/// Pure transport-agnostic adaptive busy-poll controller.
///
/// Defaults to `idle_poll_time_us = 0` so idle CPU usage is 0% unless
/// callers explicitly opt into a short busy-poll window before parking.
#[derive(Debug, Clone)]
pub struct AdaptiveSpinner {
    idle_poll_time_us: u64,
    idle_since: Option<std::time::Instant>,
}

impl Default for AdaptiveSpinner {
    fn default() -> Self {
        Self::new(0)
    }
}

impl AdaptiveSpinner {
    /// Create a spinner that busy-polls for up to `idle_poll_time_us`
    /// microseconds after the last round that performed work.
    #[inline]
    pub const fn new(idle_poll_time_us: u64) -> Self {
        Self {
            idle_poll_time_us,
            idle_since: None,
        }
    }

    /// Configured busy-poll window in microseconds.
    #[inline]
    pub const fn idle_poll_time_us(&self) -> u64 {
        self.idle_poll_time_us
    }

    /// Clear any active idle timestamp so the next idle round starts a
    /// fresh spin window.
    #[inline]
    pub fn reset(&mut self) {
        self.idle_since = None;
    }

    /// Decide whether the loop should spin instead of parking.
    ///
    /// - When `idle_poll_time_us == 0`, always returns `false`.
    /// - When `did_work` is `true`, resets the idle window and returns `true`.
    /// - When `did_work` is `false`, returns `true` while elapsed idle time
    ///   is strictly less than `idle_poll_time_us`, then `false`.
    #[inline]
    pub fn should_spin(&mut self, did_work: bool) -> bool {
        if self.idle_poll_time_us == 0 {
            self.idle_since = None;
            return false;
        }
        if did_work {
            self.idle_since = None;
            return true;
        }
        let now = std::time::Instant::now();
        let start = *self.idle_since.get_or_insert(now);
        now.duration_since(start).as_micros() < self.idle_poll_time_us as u128
    }
}

fn epoch() -> std::time::Instant {
    static EPOCH: OnceLock<std::time::Instant> = OnceLock::new();
    *EPOCH.get_or_init(std::time::Instant::now)
}

fn now_ms() -> u64 {
    epoch().elapsed().as_millis() as u64
}

/// Microsecond clock for sub-millisecond consumers (the RTT
/// estimator): same monotonic epoch as `now_ms`, so millisecond
/// deadlines and microsecond stamps stay comparable within a session.
pub fn now_us() -> u64 {
    epoch().elapsed().as_micros() as u64
}

/// Maximum sleep interval (microseconds) even when the nearest timer
/// deadline is far in the future, so `stop` is observed promptly.
const MAX_SLEEP_US: u64 = 50_000;

/// How long the next round sleeps, in microseconds.
///
/// A task reporting [`TaskStatus::Ready`] means work happened this
/// round and more may be queued: the loop re-polls immediately. A
/// parked task's wake deadline is slept to (0 = re-poll now), capped
/// at [`MAX_SLEEP_US`] so `stop` is checked promptly. Only when
/// everything is idle does the loop nap for [`IDLE_SLEEP_US`].
fn sleep_for(
    poll: &ExecutorPoll,
    next_wake: Option<u64>,
    has_untimed_parked: bool,
    now: u64,
) -> u64 {
    if poll.any_ready {
        return 0;
    }
    match next_wake {
        Some(d) => {
            let us = d.saturating_sub(now).saturating_mul(1000);
            if has_untimed_parked {
                us.min(IDLE_SLEEP_US)
            } else {
                us.min(MAX_SLEEP_US)
            }
        }
        None => IDLE_SLEEP_US,
    }
}

pub struct Reactor {
    exec: Executor,
    stop: Arc<AtomicBool>,
}

impl Default for Reactor {
    fn default() -> Self {
        Self::new()
    }
}

impl Reactor {
    /// Create a reactor with no tasks.
    pub fn new() -> Self {
        Self {
            exec: Executor::new(),
            stop: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Create a reactor sharing an externally owned stop flag, so
    /// another thread (the lane owner) can signal shutdown without
    /// touching the reactor. Prefer [`Reactor::stop_handle`] clones
    /// when the reactor is built on the signaling thread.
    pub fn new_with_stop(stop: Arc<AtomicBool>) -> Self {
        Self {
            exec: Executor::new(),
            stop,
        }
    }

    /// A clone of this reactor's stop flag: store `true` from any
    /// thread to make [`Reactor::run`] return after the current round.
    pub fn stop_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop)
    }

    /// Signal the loop to exit; the loop returns when `stop` is set.
    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// Add a task; returns the executor's task id.
    pub fn spawn<F>(&mut self, task: F) -> usize
    where
        F: crate::executor::PollTask + 'static,
    {
        self.exec.spawn(task)
    }

    /// Run the reactor loop until `stop()` is set.
    pub fn run(&mut self) {
        loop {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            let now = now_ms();
            let poll = self.exec.poll(now);
            let sleep_us = sleep_for(
                &poll,
                self.exec.next_wake(),
                self.exec.has_untimed_parked(),
                now,
            );
            if sleep_us > 0 {
                std::thread::sleep(std::time::Duration::from_micros(sleep_us));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::TaskStatus;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    #[test]
    fn task_returning_ready_is_polled_at_least_once() {
        let mut r = Reactor::new();
        let counter = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let c = counter.clone();
        r.spawn(move |_now| {
            c.fetch_add(1, Ordering::Relaxed);
            TaskStatus::Ready
        });
        let polled = r.exec.poll(0);
        assert_eq!(polled.polled, 1);
        assert!(polled.any_ready);
        assert!(counter.load(Ordering::Relaxed) >= 1);
    }

    #[test]
    fn done_returning_task_that_is_never_polled_leaves_no_trace() {
        let mut r = Reactor::new();
        let counter = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let c = counter.clone();
        r.spawn(move |_now| {
            c.fetch_add(1, Ordering::Relaxed);
            TaskStatus::Done
        });
        r.stop();
        r.run();
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn run_after_stop_returns_without_polling() {
        let mut r = Reactor::new();
        let counter = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let c = counter.clone();
        r.spawn(move |_now| {
            c.fetch_add(1, Ordering::Relaxed);
            TaskStatus::Ready
        });
        r.stop();
        r.run();
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn stop_flag_path_terminates_in_under_a_second() {
        let mut r = Reactor::new();
        r.spawn(move |_now| TaskStatus::Done);
        r.stop();
        let start = std::time::Instant::now();
        r.run();
        assert!(start.elapsed().as_millis() < 1000);
    }

    #[test]
    fn stop_flag_from_another_thread_terminates_run() {
        // The lane pattern: the reactor is built and run on its own
        // thread sharing an externally owned flag; the owner thread
        // signals stop and joins. Must terminate promptly (one
        // idle-sleep round at most), never hang.
        let flag = Arc::new(AtomicBool::new(false));
        let flag_in = Arc::clone(&flag);
        let handle = std::thread::spawn(move || {
            Reactor::new_with_stop(flag_in).run();
        });
        flag.store(true, Ordering::Relaxed);
        let start = std::time::Instant::now();
        handle.join().expect("reactor thread joins after stop flag");
        assert!(start.elapsed().as_millis() < 1000);
    }

    #[test]
    fn pinning_to_an_invalid_cpu_fails_gracefully() {
        // Best-effort contract: an out-of-range cpu reports false
        // (kernel EINVAL), never panics or aborts.
        assert!(!pin_current_thread(usize::MAX / 2));
    }

    #[test]
    fn sleep_is_zero_while_a_task_is_ready() {
        let ready = ExecutorPoll {
            polled: 1,
            any_ready: true,
        };
        let now = 1000;
        // A due or distant wake does not stop the spin while work
        // is happening: the next round re-polls immediately.
        assert_eq!(sleep_for(&ready, Some(now + 100), false, now), 0);
        assert_eq!(sleep_for(&ready, None, false, now), 0);
    }

    #[test]
    fn sleep_follows_the_wake_and_naps_when_idle() {
        let quiet = ExecutorPoll {
            polled: 1,
            any_ready: false,
        };
        let now = 1000;
        // A wake 5 ms out is slept to the microsecond.
        assert_eq!(sleep_for(&quiet, Some(now + 5), false, now), 5000);
        // A distant wake is capped at MAX_SLEEP_US so stop is observed promptly.
        assert_eq!(
            sleep_for(&quiet, Some(now + 10_000), false, now),
            MAX_SLEEP_US
        );
        // Untimed parked task caps sleep at IDLE_SLEEP_US.
        assert_eq!(sleep_for(&quiet, Some(now + 5), true, now), IDLE_SLEEP_US);
        // A due wake re-polls now.
        assert_eq!(sleep_for(&quiet, Some(now), false, now), 0);
        // Everything idle: the brief nap, not the old 1 ms floor.
        assert_eq!(sleep_for(&quiet, None, false, now), IDLE_SLEEP_US);
    }

    #[test]
    fn adaptive_spinner_default_never_spins() {
        let mut sp = AdaptiveSpinner::default();
        assert_eq!(sp.idle_poll_time_us(), 0);
        assert!(!sp.should_spin(true));
        assert!(!sp.should_spin(false));
    }

    #[test]
    fn adaptive_spinner_spins_until_window_expires_and_resets_on_work() {
        let mut sp = AdaptiveSpinner::new(2_000);
        assert!(sp.should_spin(true));
        assert!(sp.should_spin(false));
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(!sp.should_spin(false));

        // Work resets the idle window.
        assert!(sp.should_spin(true));
        assert!(sp.should_spin(false));

        // Explicit reset restarts the idle window.
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(!sp.should_spin(false));
        sp.reset();
        assert!(sp.should_spin(false));
    }

    #[test]
    fn resolve_allowed_cpus_preserves_restricted_taskset_and_skips_cpu0_when_unrestricted() {
        assert_eq!(
            resolve_allowed_cpus(vec![0, 1, 2, 3], 4),
            vec![1, 2, 3]
        );
        assert_eq!(
            resolve_allowed_cpus(vec![4, 5, 6, 7, 12, 13, 14, 15], 16),
            vec![4, 5, 6, 7, 12, 13, 14, 15]
        );
        assert_eq!(resolve_allowed_cpus(vec![0], 1), vec![0]);
    }
}
