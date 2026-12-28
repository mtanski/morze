//! Read-only accessors, ring buffer accounting, and batched counter
//! flushing for [`BatchIoUring`].

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::BatchIoUring;

impl BatchIoUring {
    /// Buffer group ID registered for this bearer's provided-buffer ring.
    pub fn bgid(&self) -> u16 {
        self.bgid
    }

    /// Failed multishot re-arm attempts and the last failure's errno.
    pub fn rearm_failures(&self) -> (u64, i32) {
        (self.rearm_failed, self.rearm_errno)
    }

    /// Attach the lane's diagnostic trace ring.
    pub fn set_trace(&mut self, t: Arc<reactor_core::trace::TraceRing>) {
        self.trace = Some(t);
    }

    /// The attached trace ring, if any.
    pub fn trace_ring(&self) -> Option<&Arc<reactor_core::trace::TraceRing>> {
        self.trace.as_ref()
    }

    /// Drop-recycle drains that skipped recycling.
    pub fn recycle_lock_missed(&self) -> u64 {
        self.recycle_lock_missed
    }

    /// Completions that named an id the free list did not hold while
    /// the slot table said Posted.
    pub fn take_mismatch(&self) -> u64 {
        self.take_mismatch
    }

    /// `reap` kicks the kernel refused.
    pub fn reap_kick_failed(&self) -> u64 {
        self.reap_kick_failed
    }

    /// Drop-queue length reads that reported 0 because the lock was
    /// not taken.
    pub fn dropq_len_missed(&self) -> u64 {
        self.dropq_len_missed.get()
    }

    /// `ring_buffers` head reads that failed and reported a
    /// kernel-usable count of 0.
    pub fn ring_head_read_failed(&self) -> u64 {
        self.ring_head_read_failed.get()
    }

    /// RX completions that found no buffer (ENOBUFS) and last RX errno.
    pub fn rx_errors(&self) -> (u64, i32) {
        (self.rx_enobufs, self.rx_errno)
    }

    /// TX completions the kernel refused, last errno, and (total bytes, segments).
    pub fn tx_failed(&self) -> (u64, i32, usize, usize) {
        (
            self.tx_failed,
            self.tx_failed_errno,
            self.tx_failed_total,
            self.tx_failed_run,
        )
    }

    /// The lane's shared ring this bearer runs on.
    pub fn shared_ring(&self) -> Arc<laneio::Ring> {
        Arc::clone(&self.ring)
    }

    /// The SQ and CQ entry counts the ring was built with.
    pub fn ring_sizes(&self) -> (u32, u32) {
        (self.sq_entries, self.cq_entries)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket
            .local_addr()
            .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)))
    }

    pub fn max_packet(&self) -> usize {
        self.max_packet
    }

    /// The receive-buffer count the bearer built with.
    pub fn rx_buffer_count(&self) -> usize {
        self.rx_buffers
    }

    pub fn sent_packets(&self) -> usize {
        self.sent
    }

    pub fn received_packets(&self) -> usize {
        self.received
    }

    /// Publish batched counter deltas to the shared atomics.
    pub(super) fn flush_counters(&mut self) {
        if self.cnt_served != 0 {
            self.counters
                .recv_served
                .fetch_add(self.cnt_served, Ordering::Relaxed);
            self.cnt_served = 0;
        }
        if self.cnt_empty != 0 {
            self.counters
                .recv_empty
                .fetch_add(self.cnt_empty, Ordering::Relaxed);
            self.cnt_empty = 0;
        }
        if self.cnt_reaps != 0 {
            self.counters
                .reap_calls
                .fetch_add(self.cnt_reaps, Ordering::Relaxed);
            self.cnt_reaps = 0;
        }
    }

    /// Receive-buffer accounting, both sides.
    pub fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        let dq = match self.drop_queue.lock() {
            Ok(q) => q.len(),
            Err(_) => {
                self.dropq_len_missed.set(self.dropq_len_missed.get() + 1);
                0
            }
        };
        let head = match self
            .ring
            .with(|io| io.submitter().register_buf_ring_head(self.bgid))
        {
            Ok(head) => head as u16,
            Err(_) => {
                self.ring_head_read_failed
                    .set(self.ring_head_read_failed.get() + 1);
                self.tail
            }
        };
        let kernel_avail = self.tail.wrapping_sub(head) as usize;
        (
            self.ready.len(),
            self.recycle.len(),
            dq,
            self.slots.posted(),
            kernel_avail,
        )
    }

    /// The receive fill in BYTES.
    pub fn recv_queue_bytes(&self) -> usize {
        let ready: usize = self.ready.iter().map(|(_, _, len, _)| *len).sum();
        self.counters
            .depth_at_round_start
            .store(self.ready.len() as u64, Ordering::Relaxed);
        ready + self.occupancy_buffers() * self.buf_len
    }

    /// Buffers currently unavailable to the kernel.
    pub(super) fn occupancy_buffers(&self) -> usize {
        self.ready.len()
            + self.recycle.len()
            + match self.drop_queue.try_lock() {
                Ok(q) => q.len(),
                Err(_) => {
                    self.dropq_len_missed.set(self.dropq_len_missed.get() + 1);
                    0
                }
            }
    }

    /// Ring occupancy in permille of `rx_buffers`.
    pub fn recv_fill_permille(&self) -> u32 {
        let occ = self.occupancy_buffers();
        self.counters
            .claimed_at_round_start
            .store(occ as u64, Ordering::Relaxed);
        ((occ * 1000) / self.rx_buffers).min(1000) as u32
    }
}
