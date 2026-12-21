//! The loop: poll, drain, run, submit, reap. One thread per core;
//! `now` is supplied by the caller (the host drives the time
//! source, matching the design docs). Task wake deadlines are the
//! executor's (`PollTask::wake_at`); there is no separate timer
//! registry to keep in sync.

use super::executor::Executor;

pub struct Engine {
    pub exec: Executor,
    stop: bool,
}

pub struct PollOutcome {
    pub tasks_polled: usize,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    pub fn new() -> Self {
        Self {
            exec: Executor::new(),
            stop: false,
        }
    }

    pub fn stop(&mut self) {
        self.stop = true;
    }

    /// One iteration of the loop. `now` is the wall-clock time (ms) the
    /// caller supplies; the engine never reads a clock itself.
    pub fn poll(&mut self, now: u64) -> PollOutcome {
        if self.stop {
            return PollOutcome { tasks_polled: 0 };
        }
        let round = self.exec.poll(now);
        PollOutcome {
            tasks_polled: round.polled,
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.stop
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::TaskStatus;

    #[test]
    fn poll_returns_outcome() {
        let mut engine = Engine::new();
        let id = engine.exec.spawn(|_now| TaskStatus::Done);
        let out = engine.poll(0);
        assert_eq!(out.tasks_polled, 1);
        assert!(!engine.is_stopped());
        let _ = id;
    }

    #[test]
    fn stop_halts_poll() {
        let mut engine = Engine::new();
        let id = engine.exec.spawn(|_now| TaskStatus::Done);
        engine.stop();
        let out = engine.poll(0);
        assert_eq!(out.tasks_polled, 0);
        assert!(engine.is_stopped());
        let _ = id;
    }
}
