//! A flow: one reliable packet channel between two engines.
//! It tracks packet credits, send/ACK state, and the loss thresholds.
//! It does not know sockets, streams or slots -- those are callers.

use super::Budget;

// Test-only counter of the key comparisons `find` makes: one counter
// per test thread, so tests running in parallel never mix their
// counts into one measurement (see `hot_paths_do_not_scan`).
#[cfg(test)]
thread_local! {
    static CMP: std::sync::atomic::AtomicU64 = const { std::sync::atomic::AtomicU64::new(0) };
}

/// Serial-number comparison for 64-bit packet numbers (RFC 1982
/// style): `a` is strictly before `b` when the wrapping distance from
/// `a` to `b` is in (0, 2^63), i.e. `b` lies ahead of `a` within half
/// the number space. Identical to plain `a < b` while both sit in one
/// 2^63 window, which is the whole session's life.
pub(crate) fn before(a: u64, b: u64) -> bool {
    let d = b.wrapping_sub(a);
    d != 0 && d < 1u64 << 63
}

/// `a >= b` in serial-number space (a is b, or ahead of it).
pub(crate) fn at_or_after(a: u64, b: u64) -> bool {
    a == b || before(b, a)
}

#[derive(Clone, Debug)]
pub struct Flow {
    pub id: u64,
    budget: Budget,
    /// The next packet number to put on the wire. 64-bit (wire v2):
    /// the number never wraps inside a session's life.
    next_packet: u64,
    /// Packet numbers sent and outstanding, each with the
    /// bytes it holds in the window (its datagram length). Kept
    /// sorted ascending in serial-number order:
    /// a send and a swap both append the largest number so far at
    /// the tail, so every name lookup is a binary search, never a
    /// scan. The window is bounded in frames AND in bytes; the byte
    /// account always equals the frames it counts (model invariant
    /// bytes_match_frames).
    unacked: Vec<(u64, usize)>,
    /// Running count of the entries above (constant-time `unacked`).
    unacked_count: usize,
    /// Running byte sum of the entries above (constant-time
    /// `unacked_bytes` and `can_send`).
    bytes_in_flight: usize,
    /// The highest packet number acknowledged so far.
    max_acked: u64,
    /// The packet threshold is 3 (RFC 9002).
    pub packet_threshold: u32,
    /// The time threshold is 9/8 of the round trip by default.
    pub time_threshold_ms: u64,
    /// The Swift window: a delay-based ceiling on
    /// the frames in flight, under the budget's window and cap. The
    /// caller feeds it the RTT estimator's view once per ack
    /// (`swift_measure`); the window scales proportional to
    /// target/measured -- growing back toward the ceiling while the
    /// measured srtt stays under the target, shrinking when it
    /// exceeds it. `u64::MAX` = inactive (no measurement yet): the
    /// budget's own bounds apply alone.
    swift_window: usize,
    /// The Swift window in BYTES: the packet window alone does not
    /// bound a burst of large datagrams (4096 streamed puts x 64KiB
    /// is 256MiB into a ~4MiB receiver buffer -- kernel drops, and
    /// fragmented streamed requests have no retransmit recovery).
    /// Scaled by the same delay signal as the packet window;
    /// `usize::MAX` = inactive (budget bytes alone apply).
    swift_window_bytes: usize,
    /// Swift's target RTT: min_rtt + offset (us). 0 = unset; the
    /// window stays at the ceiling until a target exists.
    swift_target_us: u64,
    /// The Swift offset above min_rtt that marks queuing (us).
    swift_offset_us: u64,
}

impl Flow {
    pub fn new(id: u64, budget: Budget) -> Self {
        Self {
            id,
            budget,
            next_packet: 1,
            unacked: Vec::new(),
            unacked_count: 0,
            bytes_in_flight: 0,
            max_acked: 0,
            packet_threshold: 3,
            time_threshold_ms: 0, // caller sets it from measurements
            swift_window: usize::MAX,
            swift_window_bytes: usize::MAX,
            swift_target_us: 0,
            swift_offset_us: Self::SWIFT_OFFSET_US_DEFAULT,
        }
    }

    /// Arm the Swift delay-based window: target =
    /// min_rtt + offset. Until a target exists (no min_rtt yet) the
    /// window stays inactive.
    ///
    /// Slow start: the window opens at [`Self::SWIFT_INITIAL`]
    /// packets, not the ceiling -- an unbounded first burst (every
    /// queued submit at once) overruns the peer's socket buffer
    /// before any RTT sample exists to pace it, and dropped
    /// fragments of streamed requests have no retransmit recovery
    /// (only the caller's deadline re-submit). Growth is the
    /// existing +1-per-ack ramp; shrink stays proportional.
    pub fn swift_enable(&mut self, offset_us: u64) {
        self.swift_offset_us = offset_us;
        self.swift_target_us = 0;
        if self.swift_window == usize::MAX {
            self.swift_window = Self::SWIFT_INITIAL;
        }
        if self.swift_window_bytes == usize::MAX {
            self.swift_window_bytes = Self::SWIFT_INITIAL_BYTES;
        }
    }

    /// One Swift measurement per ack: the estimator's current view
    /// updates min_rtt, target and the window. The window scales
    /// proportional to target/measured against the ceiling (the
    /// budget's frame window) --
    /// never below the floor (2: a window of 1 cannot recover from a
    /// lost probe, since recovery needs an ack and there is nothing
    /// in flight to ack), never above the ceiling. A sample below
    /// target still grows: growth is additive (one frame per ack),
    /// shrink is multiplicative (Swift's asymmetric rule).
    pub fn swift_measure(&mut self, min_rtt_us: u64, srtt_us: u64) {
        if min_rtt_us == 0 || srtt_us == 0 {
            return;
        }
        self.swift_target_us = min_rtt_us.saturating_add(self.swift_offset_us);
        let ceiling = self.budget.max_unacked_frames;
        let ceiling_bytes = self.budget.max_bytes as u64;
        let avg_bytes = (self.budget.max_bytes / self.budget.max_unacked_frames.max(1)) as u64;
        if srtt_us <= self.swift_target_us {
            // Under target: healthy. Grow by one packet (and one
            // average datagram of bytes), up to the ceilings. The
            // pre-enable MAX sentinel jumps straight to the ceiling
            // (legacy flows that measured before slow-start existed).
            if self.swift_window == usize::MAX {
                self.swift_window = ceiling;
                self.swift_window_bytes = ceiling_bytes as usize;
            } else {
                self.swift_window = ceiling.min(self.swift_window.saturating_add(1));
                self.swift_window_bytes = (ceiling_bytes as usize).min(
                    (self.swift_window_bytes as u64).saturating_add(avg_bytes) as usize,
                );
            }
        } else {
            // Over target: queuing. Shrink proportional to
            // target/measured, floored at the probe floor (packets)
            // and two average datagrams (bytes).
            let scaled = ((ceiling as u64)
                .saturating_mul(self.swift_target_us)
                .saturating_div(srtt_us))
            .max(Self::SWIFT_FLOOR) as usize;
            self.swift_window = if self.swift_window == usize::MAX {
                scaled
            } else {
                self.swift_window
                    .min(scaled)
                    .max(Self::SWIFT_FLOOR as usize)
            };
            let floor_bytes = (2 * avg_bytes).max(1) as usize;
            let scaled_bytes = ((ceiling_bytes
                .saturating_mul(self.swift_target_us)
                .saturating_div(srtt_us)) as usize)
                .max(floor_bytes);
            self.swift_window_bytes = if self.swift_window_bytes == usize::MAX {
                scaled_bytes
            } else {
                self.swift_window_bytes.min(scaled_bytes).max(floor_bytes)
            };
        }
    }

    /// A PTO fired on this flow: the probe (the retransmit/RESEND
    /// that is about to leave) needs window headroom, and the delay
    /// signal is stale during a stall. Grow the window by one even
    /// without an ack -- Swift's re-probe -- so a shrunk window
    /// cannot deadlock against a silent wire.
    pub fn swift_probe(&mut self) {
        if self.swift_window == usize::MAX {
            return;
        }
        let ceiling = self.budget.max_unacked_frames;
        self.swift_window = ceiling.min(self.swift_window.saturating_add(1));
        let avg_bytes = self.budget.max_bytes / self.budget.max_unacked_frames.max(1);
        self.swift_window_bytes = self
            .budget
            .max_bytes
            .min(self.swift_window_bytes.saturating_add(avg_bytes));
    }

    /// The Swift window in force: usize::MAX (inactive) collapses to
    /// the ceiling.
    fn swift_ceiling(&self) -> usize {
        if self.swift_window == usize::MAX {
            self.budget.max_unacked_frames
        } else {
            self.swift_window
        }
    }

    /// Swift's default queue offset (us): how far above min_rtt a
    /// flow may sit before it counts as queuing.
    pub const SWIFT_OFFSET_US_DEFAULT: u64 = 1_000;
    /// Swift's window floor: below 2 a single lost probe cannot
    /// recover (recovery needs an ack; nothing is in flight to ack).
    pub const SWIFT_FLOOR: u64 = 2;
    /// Slow-start initial window (packets): bounds the opening
    /// burst to a receiver-buffer-safe flight until RTT samples
    /// exist; the +1-per-ack ramp reaches the ceiling in a few
    /// thousand acks (tens of ms at load).
    pub const SWIFT_INITIAL: usize = 32;
    /// Slow-start initial BYTE window: half the hard cap, so even
    /// a burst of maximum-size datagrams at slow-start fits the
    /// peer's socket buffer before the first RTT sample exists
    /// to pace by delay.
    pub const SWIFT_INITIAL_BYTES: usize = 4 * 1024 * 1024;
    /// Hard cap on the Swift byte window (and its scaling ceiling):
    /// one typical kernel receive buffer (~4MiB, the sysctl
    /// rmem_max our bearers request). Bounds in-flight bytes so
    /// steady-state window growth cannot re-create the burst
    /// slow-start set out to prevent -- at loopback RTTs the
    /// delay-scaled window equilibrates ABOVE the receiver
    /// buffer, and the overflow drops are exactly what fragmented
    /// streamed requests cannot recover from. 16MiB admits 16x
    /// 1 MiB concurrent RPCs in flight.
    pub const SWIFT_BYTES_CAP: usize = 16 * 1024 * 1024;

    /// The Swift windows in force: (packet ceiling, byte ceiling)
    /// after all caps -- the effective can_send bounds.
    pub fn swift_windows(&self) -> (usize, usize) {
        (self.swift_ceiling(), self.swift_bytes_ceiling())
    }

    /// The byte ceiling in force: the budget's byte cap, further
    /// limited by the Swift byte window when armed and by a hard
    /// cap sized to typical receiver socket buffers -- delay
    /// scaling alone equilibrates ABOVE a small receiver buffer
    /// (the BDP at loopback RTTs exceeds it), and bursts past the
    /// buffer drop silently where fragmented streamed requests
    /// have no retransmit recovery.
    fn swift_bytes_ceiling(&self) -> usize {
        let armed = if self.swift_window_bytes == usize::MAX {
            self.budget.max_bytes
        } else {
            self.budget.max_bytes.min(self.swift_window_bytes)
        };
        armed.min(Self::SWIFT_BYTES_CAP)
    }

    /// May one more DATA packet of `bytes` bytes (its whole datagram)
    /// leave the engine on this flow? Bounded in frames, in bytes
    /// (design.md, N16 and config.md), and by the Swift delay windows
    /// (packets and bytes) when active: the windows pace sends
    /// inside the flow and never error the caller. All reads are
    /// constant time: the counts are running counters.
    pub fn can_send(&self, bytes: usize) -> bool {
        self.unacked_count < self.budget.max_unacked_frames.min(self.swift_ceiling())
            && self.bytes_in_flight + bytes <= self.swift_bytes_ceiling()
    }

    /// Record one DATA packet of `bytes` bytes sent. Returns the
    /// packet number it used, or `None` when the flow is at its
    /// window in frames or in bytes.
    pub fn send(&mut self, bytes: usize) -> Option<u64> {
        if !self.can_send(bytes) {
            return None;
        }
        let pkt = self.next_packet;
        self.next_packet = self.next_packet.wrapping_add(1);
        // The fresh number is the largest so far; this O(1) tail check
        // is the cheap sorted-window assertion.
        debug_assert!(
            self.unacked.last().is_none_or(|&(p, _)| before(p, pkt)),
            "the window must stay sorted: the new number belongs at the tail"
        );
        self.unacked.push((pkt, bytes));
        self.unacked_count += 1;
        self.bytes_in_flight += bytes;
        Some(pkt)
    }

    /// Locate `packet_number` in the sorted window: `Ok(index)` when
    /// it is outstanding, `Err(insertion point)` when not. Every name
    /// lookup (release, ack, contains, swap) goes through here, so
    /// the hot path is a binary search -- a few compares -- never a
    /// scan. The order is serial-number order (`before`), which
    /// plain `<` cannot give across a wrap. Under `#[cfg(test)]` each
    /// key comparison increments the per-thread counter `CMP`.
    fn find(&self, packet_number: u64) -> Result<usize, usize> {
        self.unacked.binary_search_by(|&(p, _)| {
            #[cfg(test)]
            CMP.with(|c| c.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
            if p == packet_number {
                std::cmp::Ordering::Equal
            } else if before(p, packet_number) {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        })
    }

    /// The next packet number to put on the wire, without consuming
    /// a credit. Used for pure control frames (pure ACKs) and for
    /// numbering-only flows (e.g. server replies).
    pub fn next_packet(&mut self) -> u64 {
        let pkt = self.next_packet;
        self.next_packet = self.next_packet.wrapping_add(1);
        pkt
    }

    /// Undo a `send()` whose packet never left (send failure rollback):
    /// frees its slot and bytes without waiting for an ACK.
    /// The window is sorted, so the entry is found by binary search.
    pub fn undo_send(&mut self, packet_number: u64) {
        if let Ok(i) = self.find(packet_number) {
            self.remove_at(i);
        }
    }

    /// Retire an outstanding packet whose exchange is being abandoned
    /// (cancelled or expired) or replaced by a retransmit under a fresh
    /// packet number. No-op if the packet was already acknowledged.
    pub fn retire_send(&mut self, packet_number: u64) {
        if let Ok(i) = self.find(packet_number) {
            self.remove_at(i);
        }
    }

    /// Replace one outstanding packet's number with a fresh one, for a
    /// retransmit. The move is a tail move: the old entry leaves
    /// the sorted window and the same byte count re-enters under the
    /// fresh number at the tail (the fresh number is the largest so
    /// far), so the window stays sorted and the charge is unchanged.
    /// A retransmit replaces a lost packet, it does not add to the
    /// window, so no window check is needed and a full window cannot
    /// block the repair. Returns the new number, or `None` when `old`
    /// is not outstanding.
    pub fn swap_packet_number(&mut self, old: u64) -> Option<u64> {
        let i = self.find(old).ok()?;
        let (_, bytes) = self.unacked.remove(i);
        self.unacked_count -= 1;
        self.bytes_in_flight -= bytes;
        let new = self.next_packet;
        self.next_packet = self.next_packet.wrapping_add(1);
        // The fresh number is the largest so far; this O(1) tail check
        // is the cheap sorted-window assertion.
        debug_assert!(
            self.unacked.last().is_none_or(|&(p, _)| before(p, new)),
            "the window must stay sorted: the swapped number belongs at the tail"
        );
        self.unacked.push((new, bytes));
        self.unacked_count += 1;
        self.bytes_in_flight += bytes;
        Some(new)
    }

    /// Take one outstanding packet out of the window by index. Name
    /// lookups go through `find` (a binary search); this is the one
    /// place an entry leaves, and it settles the running counters.
    fn remove_at(&mut self, i: usize) -> u64 {
        let (pkt, bytes) = self.unacked.remove(i);
        self.unacked_count -= 1;
        self.bytes_in_flight -= bytes;
        pkt
    }

    /// Record that `packet_number` was acknowledged. Returns `true` if
    /// it was outstanding; its bytes return with it. The window is
    /// sorted, so the entry is found by binary search.
    pub fn on_ack_packet(&mut self, packet_number: u64) -> bool {
        match self.find(packet_number) {
            Ok(i) => {
                let pkt = self.remove_at(i);
                if self.max_acked == 0 || before(self.max_acked, pkt) {
                    self.max_acked = pkt;
                }
                true
            }
            Err(_) => false,
        }
    }

    /// The number of DATA packets in flight (the running count).
    pub fn unacked(&self) -> usize {
        self.unacked_count
    }

    /// The bytes held by the frames in flight: the flow's byte window
    /// in use. Always the sum of the datagram lengths of the
    /// outstanding frames; a running counter, so constant time.
    pub fn unacked_bytes(&self) -> usize {
        self.bytes_in_flight
    }

    /// Whether one specific packet number is still in flight (a
    /// binary search on the sorted window).
    pub fn unacked_contains(&self, packet_number: u64) -> bool {
        self.find(packet_number).is_ok()
    }

    /// The packet numbers in flight, ascending always: a send
    /// and a swap both append the largest number so far at the tail.
    pub fn unacked_numbers(&self) -> Vec<u64> {
        self.unacked.iter().map(|&(p, _)| p).collect()
    }

    /// The highest acknowledged packet number (0 = none).
    pub fn max_acked(&self) -> u64 {
        self.max_acked
    }

    /// RFC 9002: packet n is declared lost once an acknowledgement for
    /// packet n + packet_threshold or later has arrived. The comparison
    /// is serial-number arithmetic, so a flow that wraps (which a
    /// 64-bit number only does after 2^64 packets) still orders right.
    /// Constant time: the window is sorted, so if ANY outstanding
    /// number sits at or beyond the threshold below `max_acked`, the
    /// oldest one (`unacked[0]`) does too -- testing that one entry
    /// is enough.
    pub fn needs_retransmit(&self) -> bool {
        self.max_acked > 0
            && self.unacked.first().is_some_and(|&(m, _)| {
                at_or_after(self.max_acked, m.wrapping_add(self.packet_threshold as u64))
            })
    }

    /// The packet numbers declared lost by the packet threshold: sent,
    /// unacked, and at least `packet_threshold` below `max_acked`
    /// (protocol.md, section 7). Each one must be
    /// retransmitted under a fresh packet number; `retire_send` the old
    /// number when the retransmit takes a new one. Allocates only
    /// when something is actually lost: nothing lost, no vector.
    pub fn lost_packets(&self) -> Vec<u64> {
        if !self.needs_retransmit() {
            return Vec::new();
        }
        self.unacked
            .iter()
            .map(|&(m, _)| m)
            .filter(|&m| {
                self.max_acked > 0
                    && at_or_after(self.max_acked, m.wrapping_add(self.packet_threshold as u64))
            })
            .collect()
    }

    pub fn next_packet_value(&self) -> u64 {
        self.next_packet
    }

    /// Test-only: start the flow's numbering at `next`, so a test can
    /// exercise the wrap (the 64-bit space is never reached in a
    /// session's life).
    #[cfg(test)]
    fn set_next_packet(&mut self, next: u64) {
        self.next_packet = next;
    }

    pub fn budget(&self) -> &Budget {
        &self.budget
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    // --- the comparison counter and counting allocator harness   ---

    /// Comparisons `find` has made on this thread so far (reading it
    /// as a delta around a measured section keeps parallel tests from
    /// mixing counts).
    fn comparisons() -> u64 {
        CMP.with(|c| c.load(std::sync::atomic::Ordering::Relaxed))
    }

    thread_local! {
        /// Set while a test measures allocations on this thread.
        static ALLOC_ARMED: Cell<bool> = const { Cell::new(false) };
        /// Allocations made while armed (this thread only).
        static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// A pass-through allocator that counts allocations made while the
    /// calling thread is armed (see `measure_allocations`). No other
    /// `#[global_allocator]` exists in the library test target, so
    /// this one applies to it.
    struct CountingAllocator;

    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            if ALLOC_ARMED.with(Cell::get) {
                ALLOC_COUNT.with(|c| c.set(c.get() + 1));
            }
            System.alloc(layout)
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            System.dealloc(ptr, layout)
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            if ALLOC_ARMED.with(Cell::get) {
                ALLOC_COUNT.with(|c| c.set(c.get() + 1));
            }
            System.realloc(ptr, layout, new_size)
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            if ALLOC_ARMED.with(Cell::get) {
                ALLOC_COUNT.with(|c| c.set(c.get() + 1));
            }
            System.alloc_zeroed(layout)
        }
    }

    #[global_allocator]
    static COUNTING_ALLOCATOR: CountingAllocator = CountingAllocator;

    /// Arm allocation counting, run `f`, return how many allocations
    /// it made on this thread.
    fn measure_allocations(f: impl FnOnce()) -> usize {
        ALLOC_ARMED.with(|a| a.set(true));
        ALLOC_COUNT.with(|c| c.set(0));
        f();
        let made = ALLOC_COUNT.with(Cell::get);
        ALLOC_ARMED.with(|a| a.set(false));
        made
    }

    #[test]
    fn send_respects_credit_budget() {
        let mut flow = Flow::new(1, Budget::new(2, 128));
        assert!(flow.send(1).is_some());
        assert!(flow.send(1).is_some());
        assert!(flow.send(1).is_none());
    }

    #[test]
    fn acks_free_budget() {
        let mut flow = Flow::new(1, Budget::new(3, 128));
        let a = flow.send(1).unwrap();
        let b = flow.send(1).unwrap();
        flow.send(1);
        assert!(flow.on_ack_packet(a));
        assert!(flow.on_ack_packet(b));
        assert_eq!(flow.unacked(), 1);
        assert!(flow.can_send(1));
    }

    #[test]
    fn failed_send_is_rolled_back() {
        let mut flow = Flow::new(1, Budget::new(1, 128));
        let a = flow.send(1).unwrap();
        flow.undo_send(a);
        assert!(flow.can_send(1));
    }

    #[test]
    fn on_ack_returns_true_only_for_outstanding_packets() {
        let mut flow = Flow::new(1, Budget::new(8, 128));
        let a = flow.send(1).unwrap();
        assert!(flow.on_ack_packet(a));
        assert!(!flow.on_ack_packet(a));
        assert!(!flow.on_ack_packet(9999));
    }

    #[test]
    fn needs_retransmit_only_after_threshold_acked() {
        let mut flow = Flow::new(1, Budget::new(8, 128));
        let a = flow.send(1).unwrap();
        flow.send(1);
        flow.send(1);
        flow.send(1);
        // A = packet 1. No acks yet: no loss signal.
        assert!(!flow.needs_retransmit());
        // Ack packet 1 + 3 more (all of them); nothing lost.
        flow.on_ack_packet(1);
        flow.on_ack_packet(2);
        flow.on_ack_packet(3);
        flow.on_ack_packet(4);
        assert!(!flow.needs_retransmit());
        let _a2 = flow.send(1).unwrap(); // packet 5
        flow.send(1);                    // packet 6
        flow.send(1);                    // packet 7
        flow.send(1);                    // packet 8
        // Ack packet 8: now A (5) is lost.
        flow.on_ack_packet(8);
        assert!(flow.needs_retransmit());
        let _ = a;
    }

    #[test]
    fn numbering_only_send_does_not_consume_window() {
        let mut flow = Flow::new(1, Budget::new(0, 128));
        // Budget is zero: send() is refused, but next_packet()
        // still numbers packets without consuming anything.
        assert!(flow.send(1).is_none());
        assert_eq!(flow.next_packet(), 1);
        assert_eq!(flow.unacked(), 0);
    }

    // Deleted with the ACK-range API (`on_ack_ranges`,
    // `on_ack_packet_names`, `expand_ack_ranges`): bulk recovers from
    // REPORT bitmaps (protocol.md, section 8.5); the latency class acks
    // single packets via `on_ack_packet`.

    // --- byte budget (design.md, N16 and config.md; model: bytes_within_budget,
    // bytes_match_frames) ---

    /// The byte bound bites before the frame bound for large frames:
    /// 4 frames allowed, 10 bytes allowed, 6-byte frames -> 1 fits.
    #[test]
    fn bytes_bind_before_frames_for_large_frames() {
        let mut flow = Flow::new(1, Budget::new(4, 1).with_max_bytes(10));
        assert!(flow.send(6).is_some(), "one 6-byte frame fits in 10 bytes");
        assert!(
            flow.send(6).is_none(),
            "a second 6-byte frame is refused by bytes, not frames (1 of 4 used)"
        );
        assert_eq!(flow.unacked(), 1);
        assert_eq!(flow.unacked_bytes(), 6);
        // A small frame still fits in the remaining 4 bytes.
        assert!(flow.send(4).is_some());
        assert_eq!(flow.unacked_bytes(), 10);
        assert!(flow.send(1).is_none(), "the window is full in bytes");
    }

    /// Bytes return with the frame that held them, by name, and the
    /// account always equals the frames in flight.
    #[test]
    fn bytes_return_with_their_frame() {
        let mut flow = Flow::new(1, Budget::new(8, 1).with_max_bytes(20));
        let a = flow.send(7).unwrap();
        let b = flow.send(5).unwrap();
        let _c = flow.send(3).unwrap();
        assert_eq!(flow.unacked_bytes(), 15);
        // Ack out of order: the middle frame's bytes come back.
        assert!(flow.on_ack_packet(b));
        assert_eq!(flow.unacked_bytes(), 10, "5 bytes returned with frame b");
        assert!(!flow.on_ack_packet(b), "a second ack of b covers nothing");
        assert_eq!(flow.unacked_bytes(), 10);
        assert!(flow.on_ack_packet(a));
        assert_eq!(flow.unacked_bytes(), 3);
        // Retire (a cancellation or an expiry) returns bytes too.
        flow.retire_send(flow.unacked_numbers()[0]);
        assert_eq!(flow.unacked_bytes(), 0);
        assert_eq!(flow.unacked(), 0);
    }

    /// A frame larger than the whole byte window can never be sent:
    /// refused, and nothing is charged.
    #[test]
    fn a_frame_larger_than_the_window_is_refused_and_uncharged() {
        let mut flow = Flow::new(1, Budget::new(8, 1).with_max_bytes(100));
        assert!(flow.send(101).is_none());
        assert_eq!(flow.unacked(), 0);
        assert_eq!(flow.unacked_bytes(), 0);
        assert_eq!(flow.next_packet_value(), 1, "no packet number consumed");
        // Exactly the window still fits.
        assert!(flow.send(100).is_some());
    }

    /// Budget::new keeps the frame-count meaning: the byte window is
    /// frames x frame size, so same-size frames never hit it first.
    #[test]
    fn budget_new_derives_bytes_from_frames() {
        let b = Budget::new(8, 4096);
        assert_eq!(b.max_bytes, 8 * 4096);
        assert_eq!(b.total_bytes(), 8 * 4096);
        let mut flow = Flow::new(1, b);
        for _ in 0..8 {
            assert!(flow.send(4096).is_some());
        }
        assert!(flow.send(4096).is_none());
        assert_eq!(flow.unacked_bytes(), 8 * 4096);
    }

    /// A swap keeps the frame and its bytes charged under the fresh
    /// number: the window is untouched, so a full window cannot block
    /// a retransmit. The swap is a tail move: the fresh number
    /// re-enters at the tail, so the order shown is ascending.
    #[test]
    fn swap_replaces_the_number_without_touching_the_window() {
        let mut flow = Flow::new(1, Budget::new(2, 1).with_max_bytes(10));
        let a = flow.send(6).unwrap();
        let b = flow.send(4).unwrap();
        assert_eq!(flow.swap_packet_number(a), Some(3));
        assert_eq!(flow.unacked(), 2);
        assert_eq!(flow.unacked_bytes(), 10);
        // Sorted ascending always (a tail move): b, then the fresh 3.
        assert_eq!(flow.unacked_numbers(), vec![b, 3]);
        assert_eq!(flow.swap_packet_number(99), None);
        assert!(flow.send(1).is_none());
        assert!(flow.on_ack_packet(3));
        assert_eq!(flow.unacked_bytes(), 4);
    }

    // --- wrap safety (protocol.md, section 2; serial-number arithmetic) ---

    /// The wrap: numbers 2^64-2, 2^64-1, 0, 1 are sent (the flow
    /// started at 2^64-2). Nothing panics or underflows, and the
    /// semantics below 2^32 are unchanged. RFC 9002: packet n is lost
    /// once an ack for n + threshold (3) or later arrived, so:
    /// - acking 1 declares exactly 2^64-2 lost (its n+3 wraps to 1);
    ///   2^64-1 (needs an ack of 2 or later) and 0 (needs 3 or later)
    ///   sit within the threshold of max_acked = 1 and are not lost;
    /// - acking the last-sent number wraps past 0 and declares the
    ///   rest lost across the seam.
    #[test]
    fn loss_declared_across_the_wrap() {
        let mut flow = Flow::new(1, Budget::new(4, 1).with_max_bytes(400));
        flow.set_next_packet(u64::MAX - 1);
        let a = flow.send(1).unwrap(); // 2^64-2
        let b = flow.send(1).unwrap(); // 2^64-1
        let c = flow.send(1).unwrap(); // 0
        let d = flow.send(1).unwrap(); // 1
        assert_eq!(a, u64::MAX - 1);
        assert_eq!(b, u64::MAX);
        assert_eq!(c, 0);
        assert_eq!(d, 1);

        // Ack the last-sent number (the tail probe's shape): its
        // arrival is the threshold-crossing ack for everything below.
        assert!(flow.on_ack_packet(d));
        assert_eq!(flow.max_acked(), 1);
        let lost = flow.lost_packets();
        assert_eq!(lost, vec![u64::MAX - 1], "lost across the wrap: {lost:?}");
        assert!(flow.needs_retransmit());

        // Ack 0 and 2^64-1 as well (the retransmit under a fresh
        // number would free 2^64-2 in the engine; here `retire_send` stands
        // in for that swap). Only 2^64-1's ack can arrive in the wire's
        // order, so ack 0 first.
        assert!(flow.on_ack_packet(c));
        assert!(flow.on_ack_packet(b));
        flow.retire_send(a);
        assert_eq!(flow.unacked(), 0);
        assert!(flow.lost_packets().is_empty());
    }

    /// Plain integer comparison lies once the numbers straddle 2^63.
    /// With max_acked = 1 and m = 2^63 - 1: m + threshold (3) is
    /// 2^63 + 2, numerically far ABOVE 1, so a plain `>=` in
    /// `needs_retransmit` calls m NOT lost -- but in serial space the
    /// acked 1 IS at or after m + 3 (the wrap distance from 2^63 + 2
    /// back to 1 is under 2^63), so the threshold-crossing ack has
    /// arrived and m IS lost. The correct (serial) code declares it;
    /// the mutant misses it.
    #[test]
    fn serial_comparison_rejects_numerically_later_but_serially_earlier() {
        let mut flow = Flow::new(1, Budget::new(4, 1).with_max_bytes(400));
        // Two packets: the acked one at 1, then (jumping the numbering
        // forward) m = 2^63 - 1, whose m + threshold = 2^63 + 2 is
        // numerically far above max_acked and serially behind it.
        let acked = flow.send(1).unwrap();
        assert_eq!(acked, 1);
        flow.set_next_packet((1u64 << 63) - 1);
        let m = flow.send(1).unwrap();
        assert_eq!(m, (1u64 << 63) - 1);
        assert!(flow.on_ack_packet(acked));
        assert_eq!(flow.max_acked(), 1);
        assert!(
            flow.needs_retransmit(),
            "2^63-1 IS lost: the acked 1 is at or after its threshold point (2^63+2) in serial space"
        );
        assert_eq!(flow.lost_packets(), vec![(1u64 << 63) - 1]);
        // And the max_acked update is serial too: acking m (numerically
        // far above 1, serially ahead of it) moves max_acked forward,
        // not backward.
        assert!(flow.on_ack_packet(m));
        assert_eq!(flow.max_acked(), (1u64 << 63) - 1);
    }

    // Deleted (`threshold_declares_the_pre_wrap_tail_lost`,
    // `ack_ranges_walk_down_across_zero_without_underflow`): they were
    // unit tests of the removed `on_ack_ranges`; the replacement is
    // `on_ack_packet` plus the REPORT-bitmap recovery tests, and the
    // serial-space seam is pinned by the 2^63-1 and wrap tests above.

    /// A swap at the wrap: the fresh number is 0 (wrapping), the
    /// window accounting is untouched. The swap is a tail move:
    /// the fresh number re-enters at the serial-space tail.
    #[test]
    fn swap_packet_number_at_the_wrap() {
        let mut flow = Flow::new(1, Budget::new(2, 1).with_max_bytes(10));
        flow.set_next_packet(u64::MAX);
        let a = flow.send(6).unwrap(); // 2^64-1
        let b = flow.send(4).unwrap(); // 0
        // Retransmit 2^64-1: the fresh number wraps to 1.
        assert_eq!(flow.swap_packet_number(a), Some(1));
        assert_eq!(flow.unacked(), 2);
        // Sorted ascending in serial space (a tail move): the old 0
        // sits serially before the fresh 1 across the seam.
        assert_eq!(flow.unacked_numbers(), vec![b, 1]);
        // The ack of the fresh number releases its bytes by name.
        assert!(flow.on_ack_packet(1));
        assert_eq!(flow.unacked_bytes(), 4);
    }

    // --- bookkeeping off the hot path --------------------------

    /// The sorted window makes every name lookup a binary search: with
    /// 4096 outstanding entries, acking all of them in an odd order
    /// (every other one first, then the rest) costs under 13 compares
    /// per ack (12 is log2(4096)); a linear scan would cost about
    /// n * n / 2. The counter is a delta on this test's thread, so
    /// tests running in parallel never mix measurements. The lower
    /// bound below is the point: a mutant that bypasses `find` and
    /// scans would report far FEWER compares through `find`, not more.
    #[test]
    fn hot_paths_do_not_scan() {
        let mut flow = Flow::new(1, Budget::new(4096, 1).with_max_bytes(4096));
        let mut sent = Vec::with_capacity(4096);
        for _ in 0..4096 {
            sent.push(flow.send(1).unwrap());
        }
        assert_eq!(flow.unacked(), 4096);
        // The setup's own lookups (all sends, no acks yet) are free:
        // sends do not call `find`. Start measuring from zero here.
        assert_eq!(comparisons(), 0, "sends must not scan");

        // Ack in an odd order: every other one first, then the rest.
        let every_other: Vec<u64> = sent.iter().step_by(2).copied().collect();
        let the_rest: Vec<u64> = sent.iter().skip(1).step_by(2).copied().collect();
        let before = comparisons();
        for &n in &every_other {
            assert!(flow.on_ack_packet(n));
        }
        for &n in &the_rest {
            assert!(flow.on_ack_packet(n));
        }
        let per_ack = (comparisons() - before) / 4096;
        assert_eq!(flow.unacked(), 0);
        assert!(
            (comparisons() - before) < 4096 * 13,
            "4096 acks took {} comparisons; a binary search needs < 13 per ack, a scan about 2048",
            comparisons() - before
        );
        assert!(
            per_ack >= 8,
            "only {} compares per ack: the searches are suspiciously cheap for 4096 entries",
            per_ack
        );
    }

    /// The running counters never drift from the vector: after a mix
    /// of sends, acks, releases and swaps, `unacked()` and
    /// `unacked_bytes()` equal what the outstanding entries say.
    #[test]
    fn counters_match_the_entries() {
        let mut flow = Flow::new(1, Budget::new(64, 1).with_max_bytes(10_000));
        let mut outstanding: Vec<(u64, usize)> = Vec::new();
        let mut next = 0u64;
        for step in 0..200 {
            match step % 5 {
                // Send a frame of a varying size.
                0 | 1 => {
                    let bytes = 1 + (step % 7) * 3;
                    if let Some(p) = flow.send(bytes) {
                        outstanding.push((p, bytes));
                        next += 1;
                    }
                    assert_eq!(flow.next_packet_value() - 1, next);
                }
                // Ack the oldest outstanding entry by name.
                2 if !outstanding.is_empty() => {
                    let (p, b) = outstanding.remove(0);
                    assert!(flow.on_ack_packet(p), "ack of {} must land", p);
                    let _ = b;
                }
                // Undo the newest outstanding entry.
                3 if !outstanding.is_empty() => {
                    let (p, b) = outstanding.pop().unwrap();
                    flow.undo_send(p);
                    assert!(!flow.unacked_contains(p), "{} must be gone", p);
                    let _ = b;
                }
                // Swap the oldest outstanding entry to a fresh number.
                4 if !outstanding.is_empty() => {
                    let (p, b) = outstanding.remove(0);
                    let new = flow.swap_packet_number(p).unwrap();
                    outstanding.push((new, b));
                }
                _ => {}
            }
            assert_eq!(flow.unacked(), outstanding.len(), "drift at step {}", step);
            let expected_bytes: usize = outstanding.iter().map(|&(_, b)| b).sum();
            assert_eq!(
                flow.unacked_bytes(),
                expected_bytes,
                "byte drift at step {}",
                step
            );
        }
    }

    /// The hot path performs ZERO allocations: on a flow with 1024
    /// outstanding entries, `on_ack_packet`, `retire_send`, `can_send` and
    /// `needs_retransmit` must allocate nothing (zero-alloc gate). The count
    /// is taken on this thread only.
    #[test]
    fn hot_path_allocates_nothing() {
        let mut flow = Flow::new(1, Budget::new(1024, 1).with_max_bytes(1024 * 64));
        for _ in 0..1024 {
            flow.send(64);
        }
        assert_eq!(flow.unacked(), 1024);
        // Warm the name first (its removal does allocate) and take a
        // victim number that IS outstanding for the ack/release.
        let victim = flow.unacked_numbers()[512];
        let missing = flow.next_packet_value() + 1_000_000;
        // The number release will drop (reading it allocates, so it
        // happens outside the measured section).
        let oldest = flow.unacked_numbers()[0];

        let made = measure_allocations(|| {
            assert!(flow.on_ack_packet(victim));
        });
        assert_eq!(made, 0, "on_ack_packet allocated");
        let made = measure_allocations(|| {
            flow.retire_send(oldest);
        });
        assert_eq!(made, 0, "retire_send allocated");
        let made = measure_allocations(|| {
            assert!(flow.can_send(64));
        });
        assert_eq!(made, 0, "can_send allocated");
        let made = measure_allocations(|| {
            flow.needs_retransmit();
        });
        assert_eq!(made, 0, "needs_retransmit allocated");
        // And a miss costs nothing either.
        let made = measure_allocations(|| {
            assert!(!flow.on_ack_packet(missing));
            assert!(!flow.unacked_contains(missing));
        });
        assert_eq!(made, 0, "a missed lookup allocated");
    }

    /// After a swap the window is still sorted (the tail move)
    /// and the swapped entry keeps its byte charge.
    #[test]
    fn swap_moves_the_entry_to_the_tail() {
        let mut flow = Flow::new(1, Budget::new(4, 1).with_max_bytes(100));
        let a = flow.send(6).unwrap();
        let _ = flow.send(4).unwrap();
        let c = flow.send(7).unwrap();
        let new = flow.swap_packet_number(a).unwrap();
        assert_eq!(new, 4, "the fresh number is the next one up");
        let numbers = flow.unacked_numbers();
        let mut sorted = numbers.clone();
        sorted.sort();
        assert_eq!(numbers, sorted, "the window must stay sorted after a swap");
        assert_eq!(*numbers.last().unwrap(), new, "the swapped entry sits at the tail");
        assert_eq!(flow.unacked(), 3);
        assert_eq!(flow.unacked_bytes(), 17, "the swapped entry keeps its 6 bytes");
        // The moved bytes are charged to the fresh number, not the old.
        assert!(flow.unacked_contains(new));
        assert!(!flow.unacked_contains(a));
        assert!(flow.on_ack_packet(new));
        assert_eq!(flow.unacked_bytes(), 11);
        let _ = c;
    }
}

#[cfg(test)]
mod swift_tests {
    use super::*;

    #[test]
    fn slow_start_bounds_the_opening_burst() {
        let mut f = Flow::new(1, Budget::new(64, 128));
        // Inactive (never enabled): the budget's own bounds.
        assert!(f.can_send(1));
        f.swift_enable(1_000);
        // Armed but no measurement yet (min_rtt still 0): the
        // slow-start window binds at SWIFT_INITIAL, not the
        // ceiling -- the opening burst is paced until RTT samples
        // exist to grow it.
        f.swift_measure(0, 0);
        for _ in 0..Flow::SWIFT_INITIAL {
            assert!(f.send(1).is_some(), "slow-start window admits its first flight");
        }
        assert!(f.send(1).is_none(), "the slow-start window binds before any measurement");
    }

    #[test]
    fn byte_window_binds_large_datagrams() {
        // Budget: 4096 frames of 64KiB (256MiB bytes) -- the packet
        // window alone would admit a 256MiB burst of streamed puts.
        let mut f = Flow::new(1, Budget::new(4096, 65536));
        f.swift_enable(1_000);
        assert_eq!(f.swift_window_bytes, Flow::SWIFT_INITIAL_BYTES);
        // Isolate the byte window: raise the packet window as a
        // long-running flow's measures would have.
        f.swift_window = 4096;
        // Slow-start byte window binds long before the packet ceiling:
        // SWIFT_INITIAL_BYTES / 64KiB fills it exactly.
        for _ in 0..(Flow::SWIFT_INITIAL_BYTES / 65536) {
            assert!(f.send(65536).is_some(), "within the byte window");
        }
        assert!(f.send(65536).is_none(), "the byte window binds");
    }

    #[test]
    fn under_target_grows_to_ceiling_over_target_shrinks() {
        let mut f = Flow::new(1, Budget::new(16, 128));
        f.swift_enable(1_000);
        // min_rtt 10_000, offset 1_000: target 11_000. srtt 10_000 <= target: healthy.
        f.swift_measure(10_000, 10_000);
        // Shrink first so growth is visible: over target.
        f.swift_measure(10_000, 30_000);
        f.swift_measure(10_000, 30_000);
        let shrunk = f.swift_ceiling();
        assert!(shrunk < 16, "over target must shrink, got {shrunk}");
        // Back under target: grows one per ack, toward the ceiling.
        f.swift_measure(10_000, 10_000);
        assert_eq!(f.swift_ceiling(), (shrunk + 1).min(16));
    }

    #[test]
    fn shrink_is_proportional_and_floors_at_two() {
        let mut f = Flow::new(1, Budget::new(64, 128));
        f.swift_enable(1_000);
        // target = 10_000+1_000 = 11_000; measured 110_000: ceiling*11/110 = 64*11/110 = 6.
        f.swift_measure(10_000, 110_000);
        assert_eq!(f.swift_ceiling(), 6);
        // Extreme queueing: target/measured rounds to 0, floors at 2.
        f.swift_measure(10_000, 10_000_000);
        assert_eq!(f.swift_ceiling(), 2);
        // The window binds: two frames in flight allowed.
        assert!(f.send(1).is_some());
        assert!(f.send(1).is_some());
        assert!(f.send(1).is_none(), "the Swift window of 2 binds");
        // A PTO probe grows the window even without an ack: a shrunk
        // window must not deadlock against a silent wire.
        f.swift_probe();
        assert_eq!(f.swift_ceiling(), 3);
    }

    #[test]
    fn zero_samples_are_ignored() {
        let mut f = Flow::new(1, Budget::new(8, 128));
        f.swift_enable(1_000);
        f.swift_measure(0, 5_000);
        f.swift_measure(5_000, 0);
        // Still inactive: the budget's bounds alone apply.
        for _ in 0..8 {
            assert!(f.send(1).is_some());
        }
    }

    #[test]
    fn undo_and_retire_do_not_raise_max_acked() {
        let mut f = Flow::new(1, Budget::new(8, 128));
        let p1 = f.send(1).unwrap();
        let p2 = f.send(1).unwrap();
        let p3 = f.send(1).unwrap();
        assert_eq!(f.max_acked(), 0);
        f.undo_send(p3);
        assert_eq!(f.max_acked(), 0, "undo_send must not advance max_acked (R36)");
        f.retire_send(p2);
        assert_eq!(f.max_acked(), 0, "retire_send must not advance max_acked (R36)");
        assert!(f.on_ack_packet(p1));
        assert_eq!(f.max_acked(), p1);
    }
}
