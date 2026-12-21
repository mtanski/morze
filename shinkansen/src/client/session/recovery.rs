//! The client's loss machinery: the packet-threshold retransmit, the
//! PTO-driven resend of stalled small requests (plus the RESEND frame
//! asking the server for the reply), RTT sampling with Karn's rule,
//! and the server's RESEND replay. All methods on `Session`.

use super::{Session, REPAIR_STEP_BYTES};
use crate::config::ASM_BITMAP_FRESH_MS;
use crate::bearer::Bearer;
use crate::rpc::{
    codec::encode_frame,
    frame::{Frame, FRAME_TYPE_RESEND},
    header::{Header, HeaderSpec, HEADER_LEN, VER},
    wire::encode_datagram,
    Op,
};

/// The per-request snapshot both retransmit paths work from: the
/// fields `retransmit_entry` needs to rebuild the datagram.
pub(crate) struct RetransmitRequest {
    request_id: u64,
    op: Op,
    flags: u8,
    tenant: u64,
    epoch: u64,
    payload: bytes::Bytes,
    deadline_ms: u64,
}

impl RetransmitRequest {
    /// Snapshot one in-flight entry for `retransmit_entry` (the
    /// fields it needs to rebuild the datagram, cloned out). Lives
    /// here so the snapshot's fields stay private to this module:
    /// the assembly-report path (REVIEW.md R2 C3) builds its exact
    /// re-send in `handle_asm_report` without reaching into them,
    /// exactly as the two timer paths above do.
    pub(crate) fn of_entry(e: &crate::rpc::dispatch::InFlight) -> Self {
        RetransmitRequest {
            request_id: e.request_id,
            op: e.op,
            flags: e.flags,
            tenant: e.tenant,
            epoch: e.epoch,
            payload: e.payload.clone(),
            deadline_ms: e.deadline_ms,
        }
    }
}

impl<B: Bearer> Session<B> {
    /// Client-side: retransmit every in-flight request whose packet the
    /// flow declared lost. A fresh packet number goes on the wire (the
    /// receiver's flow never sees a repeat), the old one is released,
    /// and the in-flight entry is re-stamped so a later ACK of the old
    /// number is a no-op but the entry still completes on the reply
    /// path (protocol.md, section 7). A retransmit does not clone the
    /// payload a second time, and a retransmit that cannot leave (the
    /// entry's packet is no longer unacked) leaves the rest of the
    /// round for a later poll.
    pub(crate) fn retransmit_requests(&mut self, now_ms: u64) {
        let destination = match &self.destination {
            Some(d) => d.clone(),
            None => return,
        };
        let lost = self.flow.lost_packets();
        let time_threshold = self.flow.time_threshold_ms;
        let max_acked = self.flow.max_acked();
        let mut entries = std::mem::take(&mut self.retransmit_scratch);
        entries.clear();
        entries.extend(
            self.in_flight
                .all()
                .iter()
                // Streamed requests retain their payload (bounded by
                // the flow window) and re-fragment on retransmit; the
                // server assembly dedups by offset, so a whole-request
                // resend fills any fragment gap. A settled entry (all-
                // covered request bitmap) still retransmits on a loss
                // declaration: the empty-repair-set no-op below turns it
                // into a counted no-op if the server really holds it all
                // -- skipping it here would strand a request whose
                // bitmap is stale or whose REPLY is owed.
                .filter(|e| {
                    lost.contains(&e.packet_number)
                        || (time_threshold > 0
                            && max_acked > 0
                            && crate::transport::flow::before(e.packet_number, max_acked)
                            && now_ms.saturating_sub(e.sent_ms) >= time_threshold)
                })
                .map(|e| RetransmitRequest::of_entry(e)),
        );
        for request in &entries {
            // The retransmit replaces the lost frame in the window:
            // same charge, fresh number (no second copy is taken, so a
            // full window cannot block the repair). Sends are accounted
            // optimistically -- a queued datagram is swapped and
            // counted, whether or not the kernel takes the batch; a
            // refusal is wire loss and the flow self-heals. The loop
            // breaks only when the entry is no longer retransmittable
            // (`retransmit_entry` returned false: gone or already
            // re-sent).
            if !self.retransmit_entry(request, &destination, now_ms) {
                break;
            }
        }
        entries.clear();
        self.retransmit_scratch = entries;
    }

    /// Client-side: time-based resend for small RPCs and for
    /// streamed requests with retained payloads (protocol.md,
    /// section 7). The packet threshold declares loss only once the
    /// ACK frontier has moved past the hole, so a burst of drops that
    /// stalls the frontier -- a full receive buffer at the server, for
    /// example -- is invisible to it. A small request that has gone
    /// silent past its PTO (RFC 9002: srtt + 4*rttvar + ack delay,
    /// doubling on consecutive fires, the old fixed 50 ms until the
    /// first ack seeds the estimator) is re-sent anyway, under a
    /// fresh packet number: the server's dedup table replays the
    /// stored reply for duplicates, and a late duplicate reply is
    /// dropped at the client. Entries past their deadline are left to
    /// expire.
    pub(crate) fn resend_stalled_small(&mut self, now_ms: u64) {
        // At most one scan per millisecond (see last_stall_scan_ms):
        // the predicate cannot change inside one ms. With a wired
        // us clock the guard and the silence test run in us
        // instead (deadlines stay ms).
        let now_us = self.clock_us.map(|f| f());
        if let Some(u) = now_us {
            if u == self.last_stall_scan_us {
                return;
            }
            self.last_stall_scan_us = u;
        } else {
            if now_ms == self.last_stall_scan_ms {
                return;
            }
            self.last_stall_scan_ms = now_ms;
        }
        let interval_ms = self.rtt.pto_ms();
        let interval_us = self.rtt.pto_us();
        let stalled = match now_us {
            Some(u) => self.in_flight.any_stalled_us(u, interval_us, now_ms),
            None => self.in_flight.any_stalled(now_ms, interval_ms),
        };
        if !stalled {
            return;
        }
        let mut entries = std::mem::take(&mut self.retransmit_scratch);
        entries.clear();
        entries.extend(
            self.in_flight
                .all()
                .iter()
                .filter(|e| {
                    // No settled skip (C6, REVIEW.md R2): an all-covered
                    // request bitmap says nothing about the reply -- the
                    // re-send below derives an empty repair set for a
                    // truly settled entry (a counted no-op), but a RESEND
                    // asking for the reply still leaves.
                    // Streamed requests whose reply has already started arriving
                    // are owned by report/grant repair, not the small-RPC PTO.
                    (e.op.is_small()
                        || (e.op.is_streaming()
                            && !e.payload.is_empty()
                            && !self.receiving.get(&e.request_id).is_some_and(|r| {
                                r.delivered_to > 0 || !r.units.is_empty() || r.last_arrival_ms > 0
                            })))
                        && match now_us {
                            Some(u) => u >= e.sent_us.saturating_add(interval_us),
                            None => now_ms >= e.sent_ms + interval_ms,
                        }
                        && (e.deadline_ms == 0 || now_ms < e.deadline_ms)
                })
                .map(|e| RetransmitRequest::of_entry(e)),
        );
        if entries.is_empty() {
            self.retransmit_scratch = entries;
            return;
        }
        // A PTO fired with nothing acked: double the backoff (reset
        // by the next ack, see sample_rtt_and_ack) and probe the
        // Swift window. The outstanding cap is NOT touched here: the
        // receiver owns that limit (it measures its own queue; we do
        // not infer congestion from loss -- Homa's rule, design.md
        // N24). The retransmit about to leave is the re-probe.
        self.rtt.on_pto_fire();
        self.flow.swift_probe();
        let Some(destination) = self.destination.clone() else {
            entries.clear();
            self.retransmit_scratch = entries;
            return;
        };
        for request in &entries {
            // Each entry is independent: a failed send is retried on a
            // later poll, and the others still go out now.
            let _ = self.retransmit_entry(request, &destination, now_ms);
            // Reply-chase backoff (REVIEW.md R2, REVIEW.md R25): a
            // chased entry whose request the server already holds
            // fully derives an empty repair set -- `retransmit_entry`
            // counts a no-op and deliberately leaves the send clock
            // alone -- so `any_stalled` stayed true on every later
            // poll and the PTO fired at the poll rate: the doubling
            // shift saturated at once and the interval never governed
            // the chase (the G6 failure: ~55 probe datagrams in 30 s,
            // one per bitmap-staleness window). Re-stamp the send
            // clock here so every chase waits out the interval --
            // doubled per fire without progress (`on_pto_fire`
            // above), capped at PTO_MAX_US -- instead of racing the
            // poll loop; the repair deadline still ends it. An entry
            // whose repair actually re-sent fragments was stamped
            // inside `retransmit_entry` with the same stamp (the
            // rewrite below is a no-op), and a gone entry is skipped
            // by `set_sent_ms` itself.
            self.in_flight
                .set_sent_ms(request.request_id, now_ms, self.stamp_us(now_ms));
        }
        // Receiver-driven resend (RFC 9002 section 7 + eRPC): ask the
        // server for the reply by request id. The server's dedup table
        // replays the stored reply without re-running the handler, so
        // recovery is RTT-bounded instead of waiting out this client's
        // own retransmit-PTO cycle.
        self.resends_sent += 1;
        for request in &entries {
            self.send_resend_one(request.request_id, &destination);
        }
        entries.clear();
        self.retransmit_scratch = entries;
    }

    fn send_resend_one(&mut self, id: u64, destination: &B::Peer) {
        self.send_frame.clear();
        self.send_frame.reserve(40);
        encode_frame(
            &Frame::Resend {
                request_id: id,
                have_packet: 0,
                first_packet: 0,
                last_packet: 0,
            },
            &[],
            &mut self.send_frame,
        );
        let packet_number = self.flow.next_packet();
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_RESEND,
            flags: 0,
            length: 0,
            class: 0,
            hlen: 0,
            session_id: self.id as u64,
            packet_number,
        });
        self.send_datagram.clear();
        self.send_datagram.reserve(HEADER_LEN + self.send_frame.len());
        encode_datagram(&header, &self.send_frame, &mut self.send_datagram);
        self.queue_scratch(destination);
        self.sent += 1;
    }

    /// Ack one in-flight packet and sample the RTT from it (RFC 9002
    /// section 5, Karn's rule, REVIEW.md R2): ONLY a never-retransmitted
    /// exchange feeds the estimate. A request that was re-sent or probed
    /// since its first send acks through here (the flow is told, the
    /// entry leaves, the PTO backoff resets) but yields no sample: its
    /// completion span measures the recovery, not the path, and under
    /// the R2 loss wedge every such sample ratcheted srtt -- and with it
    /// the PTO interval -- until no probe landed inside the peer's
    /// assembly-silence window.
    pub(crate) fn sample_rtt_and_ack(&mut self, request_id: u64, packet: u64, now_ms: u64) {
        let sampled = self
            .in_flight
            .get(request_id)
            .map(|e| (e.original_sent_ms, e.original_sent_us, e.retransmitted))
            .unwrap_or((0, 0, false));
        let (original, retransmitted) = ((sampled.0, sampled.1), sampled.2);
        self.flow.on_ack_packet(packet);
        self.in_flight.remove(request_id);
        // us sample with a wired us clock, else the ms elapsed
        // scaled -- both feed the us estimator identically.
        let sample_us = if let Some(clock) = self.clock_us {
            (original.1 > 0 && clock() > original.1).then(|| clock() - original.1)
        } else {
            (original.0 > 0 && now_ms >= original.0).then(|| (now_ms - original.0) * 1000)
        };
        if let Some(sample_us) = sample_us {
            // Karn's rule (REVIEW.md R2): the ack of a retransmitted
            // exchange updates nothing -- not the estimator, not the
            // Swift window that reads it.
            if !retransmitted {
                self.rtt.update(sample_us);
                self.flow.time_threshold_ms = self.rtt.loss_delay_ms();
                // The same ack feeds the Swift window: the
                // delay-based window -- min_rtt + srtt drive the target,
                // the window scales under the budget's ceiling.
                self.flow
                    .swift_measure(self.rtt.min_rtt_us(), self.rtt.srtt_us());
            }
        }
        self.rtt.on_ack();
    }

    /// Byte ranges of a streamed payload to (re)send on repair:
    /// with a fresh assembly report, the maximal runs of
    /// uncovered REPAIR_STEP_BYTES steps; without one, a one-step
    /// probe from the payload start (the server answers a
    /// duplicate FIRST fragment with its coverage bitmap, so
    /// the next retry is exact). Probes are budgeted (at most
    /// two per entry, then whole-payload resend): a lost report
    /// must not wedge recovery into probe-only cycles. A bitmap
    /// older than 500 ms is stale (its assembly may have expired
    /// and been recreated headerless) and drops back to probing.
    /// Bytes past the 64 steps (the unit's worth) have no bitmap
    /// bit and are always re-sent.
    pub(in crate::client::session) fn asm_repair_ranges(
        &mut self,
        request_id: u64,
        len: usize,
        now_ms: u64,
    ) -> Vec<(u32, u32)> {
        const UNIT: u32 = REPAIR_STEP_BYTES as u32;
        let total_units = (len as u32).div_ceil(UNIT);
        let (bitmap, probes) = match self.in_flight.get(request_id) {
            Some(e) => (e.asm_bitmap, e.asm_probes),
            None => (None, 0),
        };
        if let Some(bitmap) = bitmap {
            let fresh = self
                .in_flight
                .get(request_id)
                .is_some_and(|e| now_ms.saturating_sub(e.asm_bitmap_ms) <= ASM_BITMAP_FRESH_MS);
            if fresh {
                let covered = |i: u32| i < 64 && bitmap & (1u64 << i) != 0;
                let mut ranges: Vec<(u32, u32)> = Vec::new();
                let mut i = 0u32;
                while i < total_units {
                    if covered(i) {
                        i += 1;
                        continue;
                    }
                    let start = i * UNIT;
                    while i < total_units && !covered(i) {
                        i += 1;
                    }
                    ranges.push((start, (i * UNIT).min(len as u32)));
                }
                return ranges;
            }
        }
        if probes < 2 {
            if let Some(e) = self.in_flight.get_mut(request_id) {
                e.asm_probes += 1;
            }
            return vec![(0, (len as u32).min(UNIT))];
        }
        vec![(0, len as u32)]
    }

    /// Re-send one in-flight request under a fresh packet number. The
    /// datagram is queued through the TX outbox: if the kernel
    /// refused the batch, the request stays silent -- the resend
    /// timer declares it lost again and the send is retried on a
    /// later poll. Returns false when the entry is no longer
    /// retransmittable.
    pub(crate) fn retransmit_entry(
        &mut self,
        request: &RetransmitRequest,
        destination: &B::Peer,
        now_ms: u64,
    ) -> bool {
        let request_id = request.request_id;
        let Some(old) = self.in_flight.packet_number(request_id) else {
            return false;
        };
        if !self.flow.unacked_contains(old) {
            return false;
        }
        let new_packet = self.flow.next_packet_value();
        // Fragmented streamed request: per-step repair. With
        // an assembly report, only the uncovered
        // REPAIR_STEP_BYTES steps re-send; without one, a one-step
        // probe goes first (the server answers the resulting
        // duplicate fragment with its coverage bitmap, so the
        // next retry is exact). The charged first packet swaps
        // to a fresh number (same total charge); continuations
        // are numbering-only, exactly as at submit.
        if request.op.is_streaming()
            && (!self
                .link
                .fits_one_frame(request.payload.len() + crate::rpc::request::REQUEST_HEADER_LEN)
                || super::request_datagram_len(request.payload.len()) > self.bearer.max_packet())
        {
            // Derive the repair set BEFORE any packet-number swap: an
            // empty set is not progress (C6, REVIEW.md R2). With a
            // fresh, fully-covering bitmap the server holds the whole
            // request -- nothing is re-sent, no packet number is
            // swapped, the send clock is not re-stamped and no backoff
            // resets; the client waits for the reply under its normal
            // deadline and the PTO fallback keeps asking for the reply
            // (its RESEND names the id; the re-send part is this
            // no-op). Counting the no-ops keeps the wedge visible in
            // the stats.
            let ranges = self.asm_repair_ranges(request_id, request.payload.len(), now_ms);
            if ranges.is_empty() {
                self.reports_empty += 1;
                return true;
            }
            let Some(new_first) = self.flow.swap_packet_number(old) else {
                return false;
            };
            let _ = self.send_fragment_ranges(
                request.op.tag(),
                request.tenant,
                request.epoch,
                request_id,
                request.deadline_ms,
                &request.payload,
                &ranges,
                destination,
                new_first,
                request.flags & crate::rpc::RequestHeader::FLAG_IDEMPOTENT != 0,
            );
            self.in_flight.set_packet_number(request_id, new_first);
            self.in_flight
                .set_sent_ms(request_id, now_ms, self.stamp_us(now_ms));
            // Karn's rule (REVIEW.md R2): this exchange was
            // retransmitted -- its eventual ack never samples the RTT.
            if let Some(e) = self.in_flight.get_mut(request_id) {
                e.retransmitted = true;
            }
            return true;
        }
        let resume_point = if request.op.is_streaming() {
            self.receiving.get(&request_id).map(|r| r.delivered_to).unwrap_or(0) as u64
        } else {
            0
        };
        let datagram = self.build_request_datagram(
            request.op.tag(),
            request.tenant,
            request.epoch,
            request_id,
            request.deadline_ms,
            request.payload.len(),
            &request.payload,
            new_packet,
            resume_point,
            request.flags,
        );
        // Optimistic accounting: the packet number is
        // swapped even though the datagram is merely queued -- the
        // bearer no longer reports per-send failure. A retransmit the
        // kernel refused never leaves the queue: the flow declares it
        // lost again and it goes out once more under a fresh number,
        // so the flow self-heals; the optimism costs nothing.
        self.queue_send(datagram, destination);
        let swapped = self.flow.swap_packet_number(old);
        debug_assert_eq!(swapped, Some(new_packet));
        self.in_flight.set_packet_number(request_id, new_packet);
        self.in_flight
            .set_sent_ms(request_id, now_ms, self.stamp_us(now_ms));
        // Karn's rule (REVIEW.md R2): this exchange was
        // retransmitted -- its eventual ack never samples the RTT.
        if let Some(e) = self.in_flight.get_mut(request_id) {
            e.retransmitted = true;
        }
        self.sent += 1;
        true
    }

}
