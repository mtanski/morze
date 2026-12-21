//! Lock-free bearer metrics: plain atomic counters, incremented on
//! the hot path (one relaxed add each, no locks, no allocation), read
//! by the lane's profile print. The point is ANSWERS, not dashboards:
//! every counter exists because a run behaved strangely without it.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct BearerMetrics {
    /// `poll_recv` calls that returned a datagram.
    pub recv_served: AtomicU64,
    /// `poll_recv` calls that returned `Ok(None)` (the queue was
    /// empty): the idle-poll count. served / (served + empty) is the
    /// hit rate.
    pub recv_empty: AtomicU64,
    /// How many datagrams were waiting in `ready` when a drain round
    /// STARTED (sampled once per `poll_inner`, at the first
    /// `poll_recv`): the queue-depth signal. Sustained nonzero depth
    /// means arrivals outpace the drain loop.
    pub depth_at_round_start: AtomicU64,
    /// Datagrams the kernel claimed (buf_ring tail advanced) but
    /// whose CQEs had not been reaped yet, sampled at round start:
    /// the in-kernel backlog.
    pub claimed_at_round_start: AtomicU64,
    /// Completions reaped per `reap` call.
    pub cqes_reaped: AtomicU64,
    /// `reap` calls.
    pub reap_calls: AtomicU64,
}

impl BearerMetrics {
    pub fn snapshot(&self) -> [u64; 6] {
        [
            self.recv_served.load(Ordering::Relaxed),
            self.recv_empty.load(Ordering::Relaxed),
            self.depth_at_round_start.load(Ordering::Relaxed),
            self.claimed_at_round_start.load(Ordering::Relaxed),
            self.cqes_reaped.load(Ordering::Relaxed),
            self.reap_calls.load(Ordering::Relaxed),
        ]
    }
}
