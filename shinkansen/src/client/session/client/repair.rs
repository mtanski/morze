use crate::client::session::stream_types::StreamReceive;
use crate::client::session::{Session, UNIT_REPAIR_AFTER_MS};
use crate::bearer::Bearer;
use crate::rpc::frame::{Frame, FRAME_TYPE_ASM_REPORT, FRAME_TYPE_GRANT, FRAME_TYPE_REPORT};

impl<B: Bearer> Session<B> {
    /// Send one GRANT datagram (protocol.md, section 8.3): the server may
    /// send units `first_unit .. first_unit + n_units` of the
    /// stream (`n_units == 0` is a pure release: no new units, only
    /// the frontier). One datagram, numbering-only (no credit charge), on
    /// the latency class. It piggybacks the bitmaps of every unit
    /// heard of since the last report (protocol.md, section 8.5): bit k
    /// SET means step k (16 KiB, `REPAIR_STEP_BYTES`) of the unit is
    /// fully held by the client (decision D6), so a re-grant doubles as
    /// the acknowledgement of everything that arrived -- the server
    /// frees every piece fully inside a held step. `released_to`
    /// is the highest unit delivered to the application; the server
    /// releases every unit at or below it -- the frontier the
    /// deleted CREDIT frame used to carry separately.
    pub(in crate::client::session) fn send_grant(
        &mut self,
        request_id: u64,
        first_unit: u32,
        n_units: u16,
        released_to: u32,
    ) {
        let Some(destination) = self.destination.clone() else {
            return;
        };
        let frame_bytes = self.link.frame_bytes();
        let reports = match self.receiving.get_mut(&request_id) {
            Some(recv) => recv.unreported_bitmaps(frame_bytes),
            None => Vec::new(),
        };
        // The wire carries the piggyback as a contiguous run of bitmaps
        // named by its first unit (the GRANT body has a base and a
        // count, no per-entry unit number), and `unreported_bitmaps`
        // walks from the watermark up without a gap, so the first
        // entry's unit is the base. With a base of 0 the server read
        // every bitmap as unit 0, 1, 2 ... and never freed the frames
        // it named, so a stream of units wider than the byte window
        // stalled on its first re-grant.
        let rpt_first_unit = reports.first().map_or(0, |(unit, _)| *unit);
        self.send_control(
            &Frame::Grant {
                request_id,
                first_unit,
                n_units,
                grant_kind: 0,
                rpt_first_unit,
                reports,
                released_to,
            },
            FRAME_TYPE_GRANT,
            &destination,
        );
        self.sent += 1;
        self.grants_sent += 1;
    }

    /// The unit repair timer (protocol.md, section 8.5): when the stream's
    /// head unit has not completed `UNIT_REPAIR_AFTER_MS` after its
    /// first fragment, send a REPORT with its bitmap plus, up to 32
    /// entries, every later unit that is known-incomplete (its end
    /// fragment arrived, so the total is known, and some step of it is
    /// not fully held). The head unit needs no end fragment to
    /// fire: it is the stream's head-of-line block, nothing can
    /// deliver past it, and a dropped UNIT_END fragment would
    /// otherwise wedge the stream forever -- its bitmap alone names
    /// the held steps, and the server re-sends only the sent pieces
    /// overlapping a clear step. A report whose missing-step bitmap
    /// is UNCHANGED since the last one backs off exponentially (first
    /// repeat after the base interval, then doubling, capped by the
    /// PTO ceiling; REVIEW.md R25); a changed bitmap goes at the base
    /// cadence, and a proven gap at once (C5).
    pub(in crate::client::session) fn check_incomplete_units(
        &mut self,
        request_id: u64,
        recv: &mut StreamReceive,
        now_ms: u64,
    ) {
        // C5 (REVIEW.md R2): a unit whose END marker proved a gap is
        // reported AT ONCE -- `report_soon` bypasses every cadence
        // gate below, because the narrow step repair must beat the
        // server's whole-piece release probe (armed after
        // `RELEASE_PROBE_MIN_MS` of idle). Consumed here: one urgent
        // report per proven gap; the cadence resumes with the send.
        let soon = recv.report_soon;
        recv.report_soon = false;
        // REVIEW.md R25: the between-reports gate is the backoff
        // ladder, not a fixed interval -- consecutive reports with an
        // unchanged missing-step bitmap slow from the base cadence to
        // the PTO cap.
        if let Some(reported) = recv.reported_at_ms {
            if !soon
                && now_ms
                    < reported + crate::config::repair_report_interval_ms(recv.report_backoff_shift)
            {
                return;
            }
        }
        // The head unit: the next one to deliver.
        let u = recv.delivered_to + 1;
        let Some(&head) = recv.units.get(&u) else {
            // Nothing heard about the head unit at all: if the
            // stream has been silent for the repair interval, report
            // the head unit with an empty bitmap. A report for a unit
            // the server has not sent yet is harmless: the server
            // re-sends only SENT clear-bit pieces. The report also
            // carries every unit heard of since the last report, so
            // the frames of DELIVERED units are freed too (a one-slot
            // pool must be able to stream single-fragment units).
            if soon || now_ms >= recv.last_progress_ms + UNIT_REPAIR_AFTER_MS {
                let granted_total = recv.granted_units;
                let delivered_to = recv.delivered_to;
                let mut reports: Vec<(u32, u64)> =
                    recv.unreported_bitmaps(self.link.frame_bytes());
                let unreported_was_empty = reports.is_empty();
                if reports.len() >= 32 {
                    reports.pop();
                }
                reports.push((u, 0));
                recv.note_report_sent(&reports);
                self.send_report(request_id, reports);
                recv.reported_at_ms = Some(now_ms);
                // An initial or mid-stream GRANT may have been lost: with
                // nothing heard for the head unit while granted units
                // remain undelivered, no REPORT can unblock the server
                // (reports only name sent pieces). Re-send the active
                // grant range (idempotent server-side: grant_to and
                // release_to take the max) on non-urgent repair ticks
                // when no unreported units arrived.
                if !soon && unreported_was_empty && granted_total > delivered_to {
                    let mut first = delivered_to + 1;
                    let mut remaining = granted_total - delivered_to;
                    while remaining > 0 {
                        let n = remaining.min(1024) as u16;
                        self.send_grant(request_id, first, n, delivered_to);
                        first += n as u32;
                        remaining -= n as u32;
                    }
                }
            }
            return;
        };
        // Known-complete (the end fragment arrived and every fragment
        // of it did too): delivery is on its way, nothing to report --
        // unless an END marker elsewhere proved a gap (C5: the gap's
        // own bitmap is the repair request, wherever it sits).
        let frame_bytes = self.link.frame_bytes();
        if head.is_complete(frame_bytes) && !soon {
            return;
        }
        if !soon && now_ms < head.first_seen_ms + UNIT_REPAIR_AFTER_MS {
            return;
        }
        // REVIEW.md R25: the arrival-quiet gate. While fragments of
        // the stream still arrive, a CLEAR step in the head unit's
        // bitmap is indistinguishable from bytes still in flight --
        // a report then asks for pieces the client is about to
        // receive anyway (the G15 shape: a slow client mid-drain
        // reported 27 of 64 steps clear, 26 of them undelivered
        // tail, and the server re-sent 316 pieces for one lost
        // fragment). Only once the arrivals have been quiet for the
        // repair interval is a CLEAR step proven loss. The head is
        // in the map here, so at least one fragment of the stream
        // arrived: `last_arrival_ms` is live. A proven gap (C5)
        // still reports at once: its END marker names the unit's
        // whole extent, and every byte sent before the END arrives
        // before it (in-order wire), so its clear steps are real
        // loss, not a tail.
        if !soon && now_ms < recv.last_arrival_ms.saturating_add(UNIT_REPAIR_AFTER_MS) {
            return;
        }
        // Head unit incomplete and aged: report every unit heard of
        // since the last report (the head stays above the watermark
        // while incomplete, so it is always named again), at most 32
        // entries (the REPORT frame's count bound). A SET bit (step k
        // fully held) frees the server's frames for the pieces inside
        // it; a CLEAR bit asks for every piece overlapping the step
        // (a step straddling two frames re-sends both whole -- the
        // accepted D6 amplification).
        let reports = recv.unreported_bitmaps(frame_bytes);
        recv.note_report_sent(&reports);
        self.send_report(request_id, reports);
        recv.reported_at_ms = Some(now_ms);
    }

    /// Send one REPORT datagram (protocol.md, section 8.5): for each (unit,
    /// bitmap) pair, bit k SET = step k (16 KiB, `REPAIR_STEP_BYTES`)
    /// of that unit is fully held by the client (decision D6). A
    /// bitmap that is not full IS the repair request. One datagram,
    /// numbering-only like the grant, on the latency class.
    pub(in crate::client::session) fn send_report(&mut self, request_id: u64, reports: Vec<(u32, u64)>) {
        let Some(destination) = self.destination.clone() else {
            return;
        };
        self.send_control(
            &Frame::Report {
                request_id,
                reports,
            },
            FRAME_TYPE_REPORT,
            &destination,
        );
        self.sent += 1;
        self.reports_sent += 1;
    }

    /// The highest unit whose bitmap the client has reported: the
    /// watermark every later report starts above. Units at or below it
    /// are complete or delivered and were named exactly once. None for
    /// a stream that is not open.
    pub fn stream_reported_to(&self, request_id: u64) -> Option<u32> {
        self.receiving.get(&request_id).map(|r| r.reported_to)
    }

    /// The grant state of one open streaming RPC: (the highest unit
    /// the server may send, the highest unit delivered so far). The
    /// client drops a fragment of an ungranted unit.
    pub fn stream_grant(&self, request_id: u64) -> Option<(u32, u32)> {
        let recv = self.receiving.get(&request_id)?;
        Some((recv.granted_units, recv.delivered_to))
    }
}

impl<B: Bearer> Session<B> {
    /// Server-side: answer a duplicate fragment (a repair probe)
    /// with the assembly's current coverage bitmap.
    pub(in crate::client::session) fn send_asm_report(&mut self, source: &B::Peer, request_id: u64, bitmap: u64) {
        self.send_control_as(
            &Frame::AsmReport { request_id, bitmap },
            FRAME_TYPE_ASM_REPORT,
            source,
            request_id >> 32,
        );
    }
}
