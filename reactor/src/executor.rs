//! A minimal single-threaded executor: a run queue of tasks.
//!
//! A task reports a [`TaskStatus`] every round it is polled: whether it
//! is done, whether it did work and expects more soon, or whether it is
//! idle. The self-owned run loop uses that signal to sleep adaptively:
//! a lane thread owns its core, so it re-polls immediately while any
//! task reports [`TaskStatus::Ready`], and naps briefly only when every
//! task is idle. The executor is the loop behind both the lane reactors
//! and the engine; it is deliberately not a general async runtime.

/// What a task tells its executor after a poll round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    /// The task is done; the executor drops it.
    Done,
    /// The task did work this round and expects more soon: the run
    /// loop does not sleep while any task reports this.
    Ready,
    /// The task wants to be polled again but had nothing to do this
    /// round: the run loop may sleep briefly between rounds.
    Quiet,
}

/// The result of one executor round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutorPoll {
    /// How many tasks were polled.
    pub polled: usize,
    /// Whether any task reported [`TaskStatus::Ready`].
    pub any_ready: bool,
}

/// A stackless lane task: the sensitive tier. Protocol state
/// machines (session drivers, future protocol cores) implement this
/// directly as explicit state -- zero allocation, no stacks, fully
/// deterministic polling. Business logic that wants straight-line
/// code uses stackful fibers instead (see `fiber` module); both
/// tiers schedule on the same executor with the same `TaskStatus`.
///
/// Closures `FnMut(u64) -> TaskStatus` qualify via the blanket impl
/// below, so existing spawn sites are unchanged.
pub trait PollTask {
    fn poll(&mut self, now: u64) -> TaskStatus;

    /// Earliest time (ms, caller clock) at which this task wants
    /// to be polled again after reporting [`TaskStatus::Quiet`].
    /// `None` (the default) means "poll me every round" -- the
    /// task is waiting on an event the executor cannot see (a
    /// session completion, a datagram), so it must peek each
    /// round. `Some(t)` parks the task until `t`: the executor
    /// skips it until then (timer-parked fibers; the one case
    /// where skipping is both safe and profitable -- the task
    /// would otherwise echo its parked op every round).
    fn wake_at(&self) -> Option<u64> {
        None
    }
}

impl<F: FnMut(u64) -> TaskStatus + 'static> PollTask for F {
    fn poll(&mut self, now: u64) -> TaskStatus {
        self(now)
    }
}

// The executor is thread-local by design (one per lane thread,
// tasks never migrate), so tasks need not be `Send` -- stackful
// fibers carry raw stack pointers and are precisely the !Send
// citizens this makes room for. Thread boundaries (`thread::spawn`
// moves) re-check `Send` where a task actually crosses threads.
pub struct Executor {
    slots: Vec<Slot>,
}

struct Slot {
    task: Option<Box<dyn PollTask>>,
    /// Parked-until deadline for Quiet tasks that named one
    /// (`PollTask::wake_at`); `None` = poll every round.
    wake_at: Option<u64>,
    parked: bool,
}

impl Executor {
    pub fn new() -> Self {
        Self { slots: Vec::new() }
    }

    /// Add a task; the id is its slot index (reused after Done).
    pub fn spawn<F>(&mut self, task: F) -> usize
    where
        F: PollTask + 'static,
    {
        let boxed: Box<dyn PollTask> = Box::new(task);
        match self.slots.iter().position(|s| s.task.is_none()) {
            Some(idx) => {
                let slot = &mut self.slots[idx];
                slot.task = Some(boxed);
                slot.wake_at = None;
                slot.parked = false;
                idx
            }
            None => {
                self.slots.push(Slot {
                    task: Some(boxed),
                    wake_at: None,
                    parked: false,
                });
                self.slots.len() - 1
            }
        }
    }

    /// Run every runnable task once. Parked tasks whose wake
    /// deadline is still in the future are skipped (not counted
    /// in `polled`); tasks that are not done stay in their slot.
    pub fn poll(&mut self, now: u64) -> ExecutorPoll {
        let mut out = ExecutorPoll {
            polled: 0,
            any_ready: false,
        };
        for slot in self.slots.iter_mut() {
            if slot.task.is_none() {
                continue;
            }
            if slot.parked {
                match slot.wake_at {
                    Some(t) if now < t => continue,
                    _ => {}
                }
            }
            let task = slot.task.as_mut().expect("checked above");
            let status = task.poll(now);
            out.polled += 1;
            match status {
                TaskStatus::Done => {
                    slot.task = None;
                    slot.parked = false;
                    slot.wake_at = None;
                }
                TaskStatus::Ready => {
                    out.any_ready = true;
                    slot.parked = false;
                    slot.wake_at = None;
                }
                TaskStatus::Quiet => {
                    slot.parked = true;
                    slot.wake_at = task.wake_at();
                }
            }
        }
        out
    }

    /// Earliest future wake deadline among parked tasks (the run
    /// loop's sleep target when nothing is ready).
    pub fn next_wake(&self) -> Option<u64> {
        self.slots
            .iter()
            .filter(|s| s.task.is_some() && s.parked)
            .filter_map(|s| s.wake_at)
            .min()
    }

    /// True if any parked task has no timed wake deadline (`wake_at == None`),
    /// meaning the run loop must cap its sleep at `IDLE_SLEEP_US` so it keeps
    /// polling that task and checks `stop`.
    pub fn has_untimed_parked(&self) -> bool {
        self.slots
            .iter()
            .any(|s| s.task.is_some() && s.parked && s.wake_at.is_none())
    }

    pub fn len(&self) -> usize {
        self.slots.iter().filter(|s| s.task.is_some()).count()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.iter().all(|s| s.task.is_none())
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn poll_runs_task_once_and_drops_it() {
        let mut ex = Executor::new();
        let counter = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let c = counter.clone();
        ex.spawn(move |_now| {
            c.fetch_add(1, Ordering::Relaxed);
            TaskStatus::Done
        });
        assert_eq!(ex.poll(0).polled, 1);
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        assert_eq!(ex.len(), 0);
    }

    #[test]
    fn ready_tasks_are_requeued() {
        let mut ex = Executor::new();
        let counter = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let c = counter.clone();
        ex.spawn(move |_now| {
            let v = c.fetch_add(1, Ordering::Relaxed);
            if v < 2 {
                TaskStatus::Ready
            } else {
                TaskStatus::Done
            }
        });
        for _ in 0..4 {
            ex.poll(0);
        }
        assert_eq!(counter.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn quiet_task_with_wake_at_is_skipped_until_due() {
        struct Sleeper {
            wake: Option<u64>,
            polls: std::sync::Arc<std::sync::atomic::AtomicU32>,
        }
        impl PollTask for Sleeper {
            fn poll(&mut self, now: u64) -> TaskStatus {
                self.polls.fetch_add(1, Ordering::Relaxed);
                if now >= 100 {
                    TaskStatus::Done
                } else {
                    self.wake = Some(100);
                    TaskStatus::Quiet
                }
            }
            fn wake_at(&self) -> Option<u64> {
                self.wake
            }
        }
        let polls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let mut ex = Executor::new();
        ex.spawn(Sleeper {
            wake: None,
            polls: polls.clone(),
        });
        ex.poll(0);
        ex.poll(50);
        ex.poll(99);
        assert_eq!(polls.load(Ordering::Relaxed), 1, "skipped while parked");
        assert_eq!(ex.next_wake(), Some(100));
        ex.poll(100);
        assert_eq!(polls.load(Ordering::Relaxed), 2, "polled again at the deadline");
        assert!(ex.is_empty());
    }

    #[test]
    fn poll_reports_any_ready() {
        let mut ex = Executor::new();
        ex.spawn(|_now| TaskStatus::Quiet);
        let out = ex.poll(0);
        assert!(!out.any_ready);
        assert_eq!(out.polled, 1);
        ex.spawn(|_now| TaskStatus::Ready);
        let out = ex.poll(0);
        assert!(out.any_ready);
        assert_eq!(out.polled, 2);
    }
}