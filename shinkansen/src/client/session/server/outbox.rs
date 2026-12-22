use crate::client::session::{Session, TxDatagram};
use crate::client::session::link::LinkParams;
use crate::client::session::stream_types::{outbox_done, CachedPiece, PieceRef, StreamOutbox};
use crate::client::session::wire::{REPLY_HEADER_LEN, re_stamp_packet, reply_datagram_len, reply_fields};
use crate::bearer::Bearer;
use crate::config::{
    PUSH_BACKLOG_BYTES, RELEASE_PROBE_MIN_MS, WATERMARK_PAUSE_PERCENT, WATERMARK_RESUME_PERCENT,
    WATERMARK_SHED_PERCENT, WATERMARK_SHRINK_PERCENT,
};
use crate::rpc::codec::decode_body;
use crate::rpc::dispatch::{Reply, STATUS_ERROR, STATUS_OK};
use crate::rpc::frame::{
    Frame, FRAME_TYPE_DATA, FRAME_TYPE_GRANT, FRAME_TYPE_REPORT, FRAME_TYPE_RESEND,
};
use crate::rpc::header::{Header, HeaderSpec, CLASS_BLK, HEADER_LEN, VER};
use crate::transport::pool::{HEADROOM, SlotClass};
use reactor_core::trace;
use reactor_core::trace::Ev;

/// The most grant-less datagrams a server may hold in its
/// `early_grants` table (grants that arrived before their request).
/// A raw constant: policy, not hardware.
pub(in crate::client::session) const EARLY_GRANTS_MAX: usize = 1024;

/// Fragment index range for one unit in a sent-order index sorted
/// by unit: bitmap walks (GRANT piggyback, REPORT) touch only the
/// named unit's fragments instead of scanning every sent piece.
pub(in crate::client::session) fn unit_range(index: &[(u32, u32, u32)], unit: u32) -> std::ops::Range<usize> {
    let start = index.partition_point(|(u, _, _)| *u < unit);
    let end = index.partition_point(|(u, _, _)| *u <= unit);
    start..end
}

/// Whether every repair step the piece `[off, off+len)` overlaps is
/// SET in the step bitmap (protocol.md, section 8.5; decision D6,
/// REVIEW.md R1 step 4 (d)): the client holds every byte of every
/// step the piece covers, so the piece will never need re-sending and
/// its pooled frame is freed. The steps follow from the piece's own
/// byte extent (`LinkParams::steps_of`), never from a frame stride.
pub(in crate::client::session) fn piece_held(bitmap: u64, off: u32, len: u32, link: LinkParams) -> bool {
    link.steps_of(off as usize, len as usize)
        .all(|k| bitmap & (1u64 << k) != 0)
}

/// Whether every piece of `unit` that overlaps step `k` has been
/// SENT (has its cached entry; `cached` is the sent prefix). A clear
/// step with an unsent piece is the server's own doing -- the window
/// or the pool stopped the unit mid-step -- not loss the client is
/// reporting: nothing is re-sent for it. Without this rule a report
/// or a GRANT piggyback that caught a unit in flight re-sent the
/// piece before the frontier, which the client already held (at
/// loopback, where a frame spans four steps, nearly every fragment
/// was duplicated under a two-frame window; REVIEW.md R1 step 4).
fn step_fully_sent<P>(
    k: u8,
    range: std::ops::Range<usize>,
    outbox: &StreamOutbox<P>,
    link: LinkParams,
) -> bool {
    for i in range {
        let (_, off, len) = outbox.index[i];
        if !link.steps_of(off as usize, len as usize).contains(&k) {
            continue;
        }
        if !outbox.cached.get(i).is_some_and(|c| c.is_some()) {
            return false;
        }
    }
    true
}

/// Whether the piece at index position `i` overlaps a CLEAR step that
/// is entirely sent: bytes the client lacks and the server has no
/// further first send pending for. Such a piece is re-sent whole --
/// a step straddling two sent frames re-sends both (the D6
/// amplification, under loss).
pub(in crate::client::session) fn piece_needs_repair<P>(
    bitmap: u64,
    i: usize,
    range: std::ops::Range<usize>,
    outbox: &StreamOutbox<P>,
    link: LinkParams,
) -> bool {
    let (_, off, len) = outbox.index[i];
    link.steps_of(off as usize, len as usize).any(|k| {
        bitmap & (1u64 << k) == 0 && step_fully_sent(k, range.clone(), outbox, link)
    })
}

/// Whether some piece of `unit` overlaps a CLEAR step in the step
/// bitmap at all: bytes the client says it lacks, sent or not. Used
/// for a unit at or below the released frontier, where every piece
/// was necessarily sent (the client released it), so a clear step is
/// a loss the released frames can no longer repair.
#[allow(dead_code)]
pub(in crate::client::session) fn unit_has_clear_step<P>(
    bitmap: u64,
    unit: u32,
    outbox: &StreamOutbox<P>,
    link: LinkParams,
) -> bool {
    unit_range(&outbox.index, unit).any(|i| {
        let (_, off, len) = outbox.index[i];
        !piece_held(bitmap, off, len, link)
    })
}

impl<B: Bearer> Session<B> {
    /// Recompute the pool watermark level from the pool's fill
    /// (design.md, N16): the level rises at once to what the fill demands
    /// (`WATERMARK_PAUSE_PERCENT` and up), and falls only when the
    /// fill drops below `WATERMARK_RESUME_PERCENT` (hysteresis). The
    /// latch is set when the level first rises above 0 and clears
    /// only with the level; the watermark protocol is (protocol.md, section 8.8).
    pub(in crate::client::session) fn update_watermark(&mut self) {
        let used = self.pool_in_use_bytes() as u128;
        let total = self.limits.pool_bytes.max(1) as u128;
        let pct = used * 100 / total;
        let shed = WATERMARK_SHED_PERCENT as u128;
        let shrink = WATERMARK_SHRINK_PERCENT as u128;
        let pause = WATERMARK_PAUSE_PERCENT as u128;
        let resume = WATERMARK_RESUME_PERCENT as u128;
        if pct >= shed {
            self.watermark_level = 3;
        } else if pct >= shrink {
            self.watermark_level = self.watermark_level.max(2);
        } else if pct >= pause {
            self.watermark_level = self.watermark_level.max(1);
        } else if pct < resume {
            self.watermark_level = 0;
        }
        // The latch tracks the level: set while it is above 0,
        // cleared with it.
        self.watermark_latched = self.watermark_level > 0;
    }

    /// Release one outbox slot's pooled frame and return its charged
    /// bytes to the bulk byte window (protocol.md, section 8.6) and to its
    /// peer's held-byte counter (design.md, N16). The single release path for
    /// sent fragments: every site that frees a frame from
    /// `outbox.cached` goes through here, so `bulk_outstanding_bytes`
    /// and `peer_bulk_bytes` always track the live frames.
    pub(in crate::client::session) fn release_piece_frame(&mut self, outbox: &mut StreamOutbox<B::Peer>, i: usize) {
        // `cached` covers only the sent prefix; a REPORT bitmap
        // can name pieces never sent (pool-starved first sends).
        // Nothing was charged for those: no-op, never panic.
        if outbox.cached.get_mut(i).is_some_and(|c| c.take().is_some()) {
            // The piece's charged bytes (R1 step 4f): the REAL datagram
            // length (header + body, what `sent_lens` records and the
            // send charged) -- not one 64 KiB slot quantum.
            let len = outbox.sent_lens.get(i).copied().unwrap_or(0);
            let mut cleared_queued = false;
            if !self.tx_outbox.is_empty() {
                for (p, entry) in &mut self.tx_outbox {
                    if *p == outbox.source {
                        if let TxDatagram::Gather {
                            retains,
                            request_id,
                            piece_idx,
                            ..
                        } = entry
                        {
                            if *retains && *request_id == outbox.request_id && *piece_idx == i {
                                *retains = false;
                                cleared_queued = true;
                                break;
                            }
                        }
                    }
                }
            }
            if cleared_queued {
                self.queued_gather_bytes = self.queued_gather_bytes.saturating_sub(len);
            } else {
                self.retained_gather_bytes = self.retained_gather_bytes.saturating_sub(len);
            }
            self.bulk_outstanding_bytes = self.bulk_outstanding_bytes.saturating_sub(len);
            // The peer's share follows its frames back (design.md, N16). The outbox
            // knows its source.
            let entry = self.peer_bulk_bytes.entry(outbox.source.clone()).or_insert(0);
            *entry = entry.saturating_sub(len);
            if *entry == 0 {
                self.peer_bulk_bytes.remove(&outbox.source);
            }
        }
    }

    pub(in crate::client::session) fn handle_grant(&mut self, body: &[u8], source: B::Peer, now_ms: u64) {
        let Some((frame, _)) = decode_body(FRAME_TYPE_GRANT, body) else {
            self.malformed += 1;
            return;
        };
        let (request_id, first_unit, n_units, reports, released_to) = match frame {
            Frame::Grant { request_id, first_unit, n_units, reports, released_to, .. } => {
                (request_id, first_unit, n_units, reports, released_to)
            }
            _ => return,
        };
        self.grants_received += 1;
        // A pure release (n_units == 0) grants nothing new; its
        // first_unit carries no window.
        let granted = if n_units > 0 {
            first_unit.saturating_add(n_units as u32).saturating_sub(1)
        } else {
            0
        };
        if let Some(t) = &self.trace {
            trace!(t, Ev::Grant, request_id, granted as u64, released_to as u64);
        }
        let key = (source, request_id);
        if self.outbox.contains_key(&key) {
            // The outbox leaves the map for the duration so its frames
            // can be released (the same dance as `handle_report`).
            let mut frontier_advanced = false;
            if let Some(mut outbox) = self.outbox.remove(&key) {
                if n_units > 0 {
                    outbox.grant_to(granted);
                }
                // Piggybacked bitmaps (protocol.md, section 8.5): bit k SET
                // means step k (16 KiB, `REPAIR_STEP_BYTES`) of the unit
                // is fully held by the client (decision D6, REVIEW.md
                // R1 step 4 (d)), so every piece fully inside the step
                // is freed here exactly as in a REPORT; a piece
                // overlapping any clear step stays for the repair
                // path. The steps are denominated in 16 KiB of the
                // unit -- frame-size independent on the wire; the
                // piece cut follows the peer's negotiated frame size.
                let link = self.link_for(&key.0);
                for (unit, bitmap) in &reports {
                    for i in unit_range(&outbox.index, *unit) {
                        let (_, off, len) = outbox.index[i];
                        if piece_held(*bitmap, off, len, link) {
                            self.release_piece_frame(&mut outbox, i);
                        }
                    }
                }
                // The released frontier rides the GRANT (what the
                // deleted CREDIT frame used to carry): units at or
                // below it leave the retention ring below.
                frontier_advanced = released_to > outbox.released_units();
                outbox.release_to(released_to);
                self.outbox.insert(key.clone(), outbox);
            }
            if frontier_advanced {
                self.retire_released_units(&key);
            }
        } else if n_units > 0 && self.early_grants.len() < EARLY_GRANTS_MAX {
            // Only a window grant is remembered early. A pure
            // release for a stream with no outbox is dropped (the
            // deleted CREDIT's unknown-stream rule): storing it
            // would leak one slot per completed stream until the
            // table filled and dropped real early grants.
            let existing = self.early_grants.entry(key).or_insert((0, 0, now_ms));
            if n_units > 0 {
                existing.0 = existing.0.max(granted);
            }
            existing.1 = existing.1.max(released_to);
            existing.2 = now_ms;
        }
    }

    /// Server-side: the client's REPORT names, per unit, the STEP bitmap
    /// of the bytes it HAS (protocol.md, section 8.5; decision D6,
    /// REVIEW.md R1 step 4 (d)): bit k SET = step k (16 KiB) fully
    /// held. Every already-sent piece of a named unit overlapping a
    /// clear step is re-sent in place from its pooled frame, whole (a
    /// step straddling two frames re-sends both). A piece not sent
    /// stays queued: the pump will send it. A report for a released
    /// unit (at or below the released frontier) that lacks any step
    /// one of its pieces covers cannot be repaired: the stream ends
    /// with CODE_REPAIR_UNAVAILABLE as that unit's single fragment
    /// and the outbox is freed.
    /// Malformed: a body that does not decode. A report for an unknown
    /// stream is ignored.
    pub(in crate::client::session) fn handle_report(&mut self, body: &[u8], source: B::Peer, now_ms: u64) {
        let Some((frame, _)) = decode_body(FRAME_TYPE_REPORT, body) else {
            self.malformed += 1;
            return;
        };
        let (request_id, reports) = match frame {
            Frame::Report { request_id, reports } => (request_id, reports),
            _ => return,
        };
        self.reports_received += 1;
        let key = (source, request_id);
        if !self.outbox.contains_key(&key) {
            return;
        }
        // The outbox leaves the map for the duration so the send can
        // borrow the pool and the flow (the same dance as
        // `retire_released_units`).
        let Some(mut outbox) = self.outbox.remove(&key) else {
            return;
        };
        // The report's step bits are denominated in 16 KiB steps of
        // the unit (decision D6) -- the same meaning at every frame
        // size; the pieces are cut at the peer's negotiated frame size.
        let link = self.link_for(&key.0);
        // Pass 1: the terminal check and the held-step releases; the
        // units whose clear, entirely-sent steps ask for a re-send are
        // collected for the repeat-suppression decision (REVIEW.md R25).
        let mut reask_units: Vec<u32> = Vec::new();
        for (unit, bitmap) in &reports {
            // A unit at or below the released frontier is retired (its frames left with the client's release): a clear step
            // in it is unrepairable, so the stream ends with
            // the error as that unit's single fragment. The unit is at
            // or below the client's delivered head, so the client
            // treats its LAST as the truncation signal and completes
            // the stream there (see the below-head LAST handling in
            // `handle_reply_path`) -- the error must not depend on a
            // later unit that no longer exists.
            if *unit <= outbox.released_units {
                // R16: treat stale REPORT naming units at or below the
                // released frontier as a benign no-op instead of
                // aborting the stream.
                continue;
            }
            // A held step means the client has every byte of the
            // pieces fully inside it: they will never need re-sending,
            // so their pooled frames are freed right here
            // (protocol.md, section 8.5). The helper is idempotent, and only
            // pieces overlapping a clear step reach the re-send loop below.
            for i in unit_range(&outbox.index, *unit) {
                let (_, off, len) = outbox.index[i];
                if piece_held(*bitmap, off, len, link) {
                    self.release_piece_frame(&mut outbox, i);
                }
            }
            let range = unit_range(&outbox.index, *unit);
            if range
                .clone()
                .any(|i| piece_needs_repair(*bitmap, i, range.clone(), &outbox, link))
            {
                reask_units.push(*unit);
            }
        }
        // REVIEW.md R25: a report that re-asks ONLY units whose pieces
        // were re-sent within the suppression window re-sends nothing
        // -- the window doubles per repeat, bounded by the PTO cap, so
        // a client hammering unchanged reports cannot make the server
        // re-send a step that is already in flight. A re-ask naming a
        // unit not recently re-sent is honoured at once; a report that
        // re-asks nothing means the repair landed and the dedup state
        // resets, so a later new loss starts from the base window.
        let window = crate::config::repair_report_interval_ms(outbox.repair_shift);
        let repeat = !reask_units.is_empty()
            && outbox.repair_last_ms > 0
            && reask_units
                .iter()
                .all(|u| outbox.repair_last_units.contains(u));
        if repeat && now_ms.saturating_sub(outbox.repair_last_ms) < window {
            outbox.repair_shift = outbox
                .repair_shift
                .saturating_add(1)
                .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT);
        } else if reask_units.is_empty() {
            outbox.repair_last_ms = 0;
            outbox.repair_last_units.clear();
            outbox.repair_shift = 0;
        } else {
            // Pass 2: the re-sends themselves, exactly as before -- a
            // piece overlapping a CLEAR, ENTIRELY SENT step goes whole
            // from its cached frame.
            let mut resent_any = false;
            for (unit, bitmap) in &reports {
                let range = unit_range(&outbox.index, *unit);
                for i in range.clone() {
                    if piece_needs_repair(*bitmap, i, range.clone(), &outbox, link)
                        && self.resend_piece(&mut outbox, i, now_ms)
                    {
                        self.repairs_sent += 1;
                        resent_any = true;
                    }
                }
            }
            if resent_any {
                outbox.repair_last_ms = now_ms;
                outbox.repair_last_units = reask_units;
                outbox.repair_shift = if repeat {
                    outbox
                        .repair_shift
                        .saturating_add(1)
                        .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT)
                } else {
                    0
                };
            }
        }
        self.outbox.insert(key, outbox);
    }

    /// Server-side: answer the client's RESEND (receiver-driven
    /// resend, RFC 9002 section 7 + eRPC). The client has held a
    /// small request in flight past its resend interval and asks for
    /// the reply by request id; the dedup table replays the stored
    /// reply without re-running the handler. Unknown or streamed ids
    /// are ignored (the client's own PTO owns them: re-running a
    /// handler here could double-apply a non-idempotent op, and a
    /// stream's resume is the REPORT/resume-point machinery, not
    /// this path).
    pub(in crate::client::session) fn handle_resend(&mut self, body: &[u8], source: B::Peer, now_ms: u64) {
        let Some((frame, _)) = decode_body(FRAME_TYPE_RESEND, body) else {
            self.malformed += 1;
            return;
        };
        let (request_id, _have, _first, _last) = match frame {
            Frame::Resend { request_id, have_packet, first_packet, last_packet } => {
                (request_id, have_packet, first_packet, last_packet)
            }
            _ => return,
        };
        let pk = self.peer_key_cached(&source);
        let reply = match self.dedup.peek_single(pk, request_id) {
            Some(r) => r.clone(),
            None => return,
        };
        let (status, code, body) = match reply {
            Reply::Ok { body } => (STATUS_OK, 0u16, body),
            Reply::Err { code, message } => {
                (STATUS_ERROR, code, bytes::Bytes::from(message.into_bytes()))
            }
            Reply::Chunk { .. } | Reply::ChunkErr { .. } => return,
        };
        // A stored reply too large for one datagram must not go out
        // through send_reply here: it would be ONE oversize datagram
        // the bearer refuses (InvalidInput) -- and the refused
        // datagram stays at the head of the TX outbox, wedging the
        // flush so nothing behind it (the stream's stranded repairs)
        // ever leaves. A streamed id is ignored, as the contract
        // above says: the client's REPORT/resume machinery owns a
        // stream's recovery.
        if self.reply_needs_stream(&source, body.len()) {
            return;
        }
        self.send_reply(&source, request_id, status, code, &body);
        let _ = now_ms;
    }

    /// C5 (REVIEW.md R2): release probe for a lost final GRANT. A reply
    /// outbox whose every piece was sent (nothing left to send) but
    /// whose released frontier is still below its last unit is waiting
    /// for the client's pure-release GRANT, and nothing re-solicits
    /// that grant: the outbox parks until its deadline (the R2 wedge
    /// grew `stream_outboxes` to the per-peer cap this way). After the
    /// greater of the PTO interval and a small floor, with exponential
    /// backoff, re-send the FIRST piece of the first un-released unit
    /// from its cached frame -- a duplicate of delivered data the
    /// client answers with the release GRANT it would have sent (the
    /// finished-stream rule in `handle_reply_path`). Probing stops at
    /// the request's deadline; the deadline + `OUTBOX_DEADLINE_GRACE_MS`
    /// expiry owns the outbox after that (REVIEW.md R16: a streamed
    /// reply is never replayed, so a timed-out client's outbox is
    /// pure garbage and retires at the small grace, not 60 s).
    /// No-deadline and still-producing
    /// (push) outboxes never probe: the idle rule and the producer own
    /// them (a probe's `touch` would keep an idle outbox alive
    /// forever).
    pub(in crate::client::session) fn maybe_release_probe(
        &mut self,
        _key: &(B::Peer, u64),
        outbox: &mut StreamOutbox<B::Peer>,
        now_ms: u64,
    ) -> bool {
        if outbox.deadline_ms == 0 || now_ms > outbox.deadline_ms {
            return false;
        }
        if !outbox.push_done || outbox.push_rx.is_some() || outbox.held.is_some() {
            return false;
        }
        if outbox.next_to_send != outbox.index.len() {
            return false; // pieces are still pending: the pump owns them
        }
        let last_unit = outbox.index.last().map(|(u, _, _)| *u).unwrap_or(0);
        if outbox.released_units() >= last_unit {
            return false; // the release arrived; retirement handles the rest
        }
        let base = self.rtt.pto_ms().max(RELEASE_PROBE_MIN_MS);
        if outbox.next_probe_ms == 0 {
            // First sight: arm the timer, fire on a later poll.
            outbox.next_probe_ms = now_ms.saturating_add(base);
            return false;
        }
        if now_ms < outbox.next_probe_ms {
            return false;
        }
        // The probe answers SILENCE. A piece retransmit (its own or a
        // report-driven one) touches the outbox's idle clock: while
        // recovery is still in flight the client's missing GRANT is
        // explained -- the stream is unfinished and the final release
        // has not been sent yet -- so the probe's duplicate would be
        // dead weight (its re-answer would race the normal release
        // grant). Fire only once the outbox has been idle for a full
        // probe interval: every piece delivered, nothing arriving --
        // the lost-final-GRANT signature.
        if now_ms.saturating_sub(outbox.last_activity()) < base {
            return false;
        }
        // The first un-released unit's first piece: a cached frame is
        // the re-send source; a piece whose frame was already released
        // (its steps were reported held) cannot go out -- arm the next
        // round and leave the duplicate to a still-cached piece of a
        // later round.
        let unit = outbox.released_units() + 1;
        let mut sent_probe = false;
        for i in unit_range(&outbox.index, unit) {
            if outbox.cached[i].is_some() {
                if self.resend_piece(outbox, i, now_ms) {
                    self.release_probes += 1;
                    sent_probe = true;
                }
                break;
            }
        }
        let shift = outbox.probe_shift.min(6);
        outbox.next_probe_ms = now_ms.saturating_add(base << shift);
        outbox.probe_shift = outbox.probe_shift.saturating_add(1);
        sent_probe
    }

    /// Re-send one already-sent piece in place: its pooled frame is
    /// re-stamped with a fresh packet number and queued. Returns false
    /// when the piece has left the outbox's frame list (its frame was
    /// released). A batch the kernel refused leaves the piece exactly
    /// as it was, so a later REPORT retries the repair.
    /// Used by the REPORT repair (protocol.md, section 8.5).
    pub(in crate::client::session) fn resend_piece(&mut self, outbox: &mut StreamOutbox<B::Peer>, i: usize, now_ms: u64) -> bool {
        let Some(cached) = outbox.cached[i].as_ref() else {
            return false; // the frame was released; nothing to retransmit
        };
        let new_packet = self.flow.next_packet_value();
        // Rebuild the gather datagram: cached header bytes
        // re-stamped with the fresh packet number into a pool
        // slot, body re-gathered from the cached shared Bytes --
        // byte-identical wire content to the slot-resend this
        // replaces, with no body copy.
        let header_len = cached.header_len as usize;
        let mut header = cached.header;
        re_stamp_packet(&mut header[..header_len], new_packet);
        let Some(handle) = self.pool().acquire(SlotClass::Header) else {
            return false;
        };
        let body = cached.body.clone();
        let source = outbox.source.clone();
        let pool = self.pool.as_mut().expect("the pool was just used");
        let slot = pool.get_mut(handle).expect("a fresh handle is live");
        slot[HEADROOM..HEADROOM + header_len].copy_from_slice(&header[..header_len]);
        // Optimistic accounting: queued, counted as sent.
        // A refused datagram is indistinguishable from wire loss and
        // the report timer re-reports it (the old Err branch, which
        // only bumped `errors` and returned false, is dead).
        self.queue_gather(handle, header_len, body, false, outbox.request_id, i, &source);
        outbox.sent_packets[i] = new_packet;
        outbox.touch(now_ms);
        self.sent += 1;
        true
    }

    /// The retention ring (protocol.md, section 8.6): the frames of every unit at or below
    /// the client's released frontier leave the pool -- the client has
    /// the whole unit, so a fragment below the frontier needs no
    /// retransmit. A repair
    /// for a unit below the released frontier is therefore a stream
    /// error by construction (CODE_REPAIR_UNAVAILABLE, protocol.md, section 8.5). Runs when a GRANT's
    /// `released_to` raised `released_units`. An outbox whose every unit is released and
    /// whose every frame is released is done and leaves the map.
    pub(in crate::client::session) fn retire_released_units(&mut self, key: &(B::Peer, u64)) {
        // The outbox leaves the map for the duration so `self.pool`
        // can be borrowed inside the loop.
        if let Some(mut outbox) = self.outbox.remove(key) {
            // The release goes through the bulk byte-window
            // accounting helper (protocol.md, section 8.6); the peer's held-byte
            // counter follows there too (design.md, N16). No flow credit
            // returns -- bulk holds no packet credits. Only the
            // released prefix is walked (index is unit-sorted).
            let released_end =
                outbox.index.partition_point(|(u, _, _)| *u <= outbox.released_units());
            for i in 0..released_end {
                self.release_piece_frame(&mut outbox, i);
            }
            if outbox_done(&outbox) {
                // Done: the outbox in hand is the last owner -- it
                // leaves the map for good without re-insertion, and
                // this is where its parallel `sent_lens` goes back to
                // the session's scratch (protocol.md, section 8.6).
                self.release_outbox_frames(&mut outbox);
            } else {
                self.outbox.insert(key.clone(), outbox);
            }
        }
    }

    /// A replayed streaming request that carries a resume point (the
    /// units the client has delivered) resumes the in-progress stream
    /// instead of being dropped: the frames of the units the client
    /// has are freed exactly as a frontier release frees them, then every
    /// still-held unit above the point is re-sent.
    pub(in crate::client::session) fn resume_stream(&mut self, key: &(B::Peer, u64), r: u32, now_ms: u64) {
        // The outbox leaves the map for the duration so the pool can
        // be borrowed inside the loop (the same remove/insert dance as
        // `retire_released_units`).
        let mut outbox = self.outbox.remove(key).expect("an in-progress outbox");
        outbox.release_to(r);
        self.outbox.insert(key.clone(), outbox);
        self.retire_released_units(key);
        // The outbox may have been dropped as done when every frame
        // was freed; only then is there nothing to re-send.
        if let Some(mut outbox) = self.outbox.remove(key) {
            let start = outbox.index.partition_point(|(u, _, _)| *u <= r);
            for i in start..outbox.next_to_send {
                if outbox.cached[i].is_some() {
                    self.resend_piece(&mut outbox, i, now_ms);
                }
            }
            self.outbox.insert(key.clone(), outbox);
        }
        self.replays_resumed += 1;
    }

    /// Drain pushed batches into the outbox (incremental server push,
    /// protocol.md, section 8.7). Each batch becomes pieces continuing the
    /// unit numbering. The session HOLDS THE NEWEST BATCH BACK: only
    /// when the next batch arrives is the held one known not to be the
    /// last, and when the producer's channel closes the held batch
    /// carries the LAST flag, so the client's stream completes. Stops
    /// draining once the UNSENT backlog (held batch included) reaches
    /// `PUSH_BACKLOG_BYTES` of body bytes (R1 step 4f: a byte budget,
    /// not a piece count -- 64 pieces were 4 MiB at the loopback frame
    /// but 90 KiB at MTU 1500), so a producer whose stream is not
    /// consumed blocks on its full channel: that block is the
    /// backpressure that reaches the producer. A producer that closes
    /// its channel without ever sending leaves an empty outbox
    /// (handled with the empty-stream refusal in a later step).
    pub(in crate::client::session) fn drain_push(&mut self, key: &(B::Peer, u64), outbox: &mut StreamOutbox<B::Peer>) {
        // The receiver is taken out for the loop (restored on every
        // non-terminal exit) so promotions can mutate the outbox
        // freely while draining.
        let Some(rx) = outbox.push_rx.take() else {
            return;
        };
        loop {
            // The unsent backlog in BODY bytes (R1 step 4f): the
            // fragments not yet sent (their lens partition their
            // messages' bodies) plus the held batch's bodies, counted
            // whole -- none of it is indexed, so none of it is sent.
            let unsent_bytes: usize = outbox.index[outbox.next_to_send..]
                .iter()
                .map(|(_, _, len)| *len as usize)
                .sum::<usize>()
                + outbox
                    .held
                    .as_ref()
                    .map_or(0, |h| {
                        h.iter()
                            .map(|m| reply_fields(m).2.as_ref().len())
                            .sum::<usize>()
                    });
            if unsent_bytes >= PUSH_BACKLOG_BYTES {
                outbox.push_rx = Some(rx);
                return;
            }
            match rx.try_recv() {
                Ok(batch) => {
                    if batch.is_empty() {
                        continue;
                    }
                    if let Some(previous) = outbox.held.take() {
                        outbox.append_messages(previous);
                    }
                    outbox.held = Some(batch);
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    outbox.push_rx = Some(rx);
                    return;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    // The producer is finished: the held batch is the
                    // last one (its final fragment carries LAST,
                    // computed at pump time from push_done).
                    outbox.push_rx = None;
                    let held = outbox.held.take();
                    if held.is_none() && outbox.messages.is_empty() {
                        // Nothing was ever pushed: refuse it the way a
                        // finished empty list is, as the stream's one
                        // unit, so the client completes.
                        self.send_unit_empty(&outbox.source, key.1);
                    } else if let Some(held) = held {
                        outbox.append_messages(held);
                    }
                    outbox.push_done = true;
                    return;
                }
            }
        }
    }

    /// One turn of the pump: send up to one GSO-sized burst
    /// (`PUMP_QUANTUM_WIRE_BYTES`, `UDP_PAYLOAD_MAX`) of fragments of
    /// the outbox's current unit if the grant covers them, the bulk
    /// byte window holds them (protocol.md, section 8.6), the peer's
    /// contested ceiling allows and the frame pool funds slots for
    /// them. Returns whether at least one fragment left.
    ///
    /// Byte-quantum turns preserve stream fairness (design.md, N18)
    /// while letting `flush_outbox` / `send_gathers` pack each turn
    /// into one `UDP_SEGMENT` `sendmsg` instead of shattering GSO
    /// runs across peers:
    /// - At MTU 9000, a 1 MiB unit sends 7 fragments (~62.7 KiB) per
    ///   turn and interleaves with other streams.
    /// - At MTU 65536, two ~64.5 KiB fragments exceed the quantum, so
    ///   a turn still sends 1 fragment.
    /// - Multi-unit small streams stop at the unit boundary
    ///   (`piece.unit != start_unit`), so streams still alternate
    ///   unit-for-unit.
    pub(in crate::client::session) fn pump_outbox(
        &mut self,
        key: &(B::Peer, u64),
        outbox: &mut StreamOutbox<B::Peer>,
        now_ms: u64,
    ) -> bool {
        const PUMP_QUANTUM_WIRE_BYTES: usize = 131_072; // 128 KiB: 1-unit 64 KiB reply (66,048 B wire) finishes in Pass 1
        let request_id = key.1;
        let peer = key.0.clone();
        self.drain_push(key, outbox);
        let granted = outbox.granted_units();
        let Some(first_piece) = outbox.next_sendable(granted) else {
            // Nothing sendable: if every piece was already sent and the
            // released frontier still trails the last unit, the outbox
            // is waiting for the client's release GRANT -- a datagram
            // nothing retransmits on its own (C5, REVIEW.md R2).
            // Probe for it.
            self.maybe_release_probe(key, outbox, now_ms);
            return false;
        };
        // The ceiling in bytes: this peer's held bytes, and whether a
        // DIFFERENT peer currently holds any (the contested rule).
        let mut mine = self.peer_bulk_bytes.get(&peer).copied().unwrap_or(0);
        let others_hold = self
            .peer_bulk_bytes
            .iter()
            .any(|(p, n)| *p != peer && *n > 0);
        let ceiling_bytes =
            self.limits.peer_ceiling_num * self.limits.pool_bytes / self.limits.peer_ceiling_den;
        let start_unit = first_piece.unit;
        let mut turn_wire_bytes = 0usize;
        let mut sent_any = false;
        let mut next_piece = Some(first_piece);
        while let Some(piece) = next_piece {
            let datagram_len = reply_datagram_len(piece.body.len());
            if sent_any
                && (piece.unit != start_unit
                    || turn_wire_bytes + datagram_len > PUMP_QUANTUM_WIRE_BYTES)
            {
                break;
            }
            if others_hold && mine >= ceiling_bytes {
                break;
            }
            // The bulk class's own byte window (protocol.md, section 8.6):
            // bulk takes no shared-packet-window credit at all; the bytes
            // of sent-but-not-released fragments across all streams
            // stay under `window_bytes_blk`. A full window is no progress:
            // report bitmaps and GRANT frontiers release frames and reopen it.
            if self.bulk_outstanding_bytes + datagram_len > self.limits.window_bytes_blk {
                break;
            }
            let (sent, packet, handle) =
                self.send_stream_piece(&outbox.source, request_id, outbox.next_to_send, &piece);
            if !sent {
                break;
            }
            // The number the send itself took (the fresh packet number,
            // not inferred from next_packet_value - 1).
            // The sent piece keeps no second copy: its cached header +
            // shared body Bytes in `cached` are the retransmit source.
            // (The retention charge lands at flush-accept time, when
            // the header slot releases -- see flush_outbox.)
            outbox.record_sent(packet, handle, datagram_len, now_ms, piece.body.len());
            self.bulk_outstanding_bytes += datagram_len;
            mine += datagram_len;
            turn_wire_bytes += datagram_len;
            sent_any = true;
            next_piece = outbox.next_sendable(granted);
            if next_piece.is_none() && outbox.next_probe_ms == 0 {
                // Arm the release probe timer right away so subsequent
                // polls skip this outbox via `OutboxSlab::needs_pump`
                // until `next_probe_ms` fires.
                self.maybe_release_probe(key, outbox, now_ms);
            }
        }
        if sent_any {
            self.peer_bulk_bytes.insert(peer, mine);
        }
        sent_any
    }

    /// Build and send one streaming fragment. Bulk is bounded by its
    /// own byte window, the frame pool and the grant (protocol.md, section 8.6): a fragment takes only a packet number, no packet credit.
    /// Returns
    /// whether it left, plus the packet number and the pooled frame
    /// handle the outbox caches for retransmit (design.md, N16): the encoded
    /// datagram is written into a slot at offset `HEADROOM` and sent
    /// from there, so the steady-state sends stay allocation-free
    /// AND copy-free -- no fresh `Vec` per piece any more. A pool
    /// with no free slot returns `(false, 0, None)` without touching
    /// the flow: the caller treats it as no progress, and report
    /// bitmaps and GRANT frontiers release slots so the pump resumes. The
    /// reply header and this fragment's body slice are stamped
    /// into the slot here (the one copy), and the datagram leaves
    /// by handle reference -- no clone out of the slot.
    pub(in crate::client::session) fn send_stream_piece(
        &mut self,
        source: &B::Peer,
        request_id: u64,
        piece_idx: usize,
        piece: &PieceRef,
    ) -> (bool, u64, Option<CachedPiece>) {
        // Retention gate (the pooled-frame era's backpressure,
        // now accounting-only): this piece's REAL retained bytes
        // (the datagram's header + body, R1 step 4f -- not one 64 KiB
        // slot quantum) must fit the pool alongside the physical
        // slots in use, or this send waits here instead of spending
        // retention the watermark would shed.
        let header_len = HEADER_LEN + 17 + REPLY_HEADER_LEN;
        let datagram_len = header_len + piece.body.len();
        if self.pool_in_use_bytes() + self.queued_gather_bytes + datagram_len
            > self.limits.pool_bytes
        {
            return (false, 0, None);
        }
        // The slot comes FIRST: an exhausted pool is "no progress",
        // not a failed send, so the flow is left untouched. A gather
        // piece keeps only its header in the pool slot (R26).
        let Some(handle) = self.pool().acquire(SlotClass::Header) else {
            return (false, 0, None);
        };
        let packet_number = self.flow.next_packet();

        // Unit k's fragment i: message_seq is the unit number, offset
        // counts body bytes after the reply header, size is this
        // payload's length; the flags carry FIRST / UNIT_END / LAST
        // (protocol.md, section 8.2). Streaming messages are the
        // bulk class: a `DualBearer` puts them on their own socket,
        // so they never queue in front of a small reply (design.md,
        // N18).
        //
        // Gather send: only the headers (datagram + frame + reply,
        // HEADER_LEN + 17 + REPLY_HEADER_LEN bytes) are stamped
        // into the pool slot; the body travels as an iovec over
        // the piece's shared `Bytes` -- no body copy anywhere on
        // this path. The header bytes are also cached (in
        // CachedPiece) so a retransmit re-stamps the packet number
        // into a fresh header and re-gathers the same body.
        let total = datagram_len;
        let pool = self.pool.as_mut().expect("the pool was just used");
        debug_assert!(
            pool.payload_capacity(SlotClass::Header) >= header_len,
            "a header slot must hold a gather header"
        );
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_DATA,
            flags: 0,
            length: total as u32,
            class: CLASS_BLK,
            hlen: 0,
            session_id: request_id >> 32,
            packet_number,
        });
        let slot = pool.get_mut(handle).expect("a fresh handle is live");
        let buf = &mut slot[HEADROOM..HEADROOM + header_len];
        buf[..HEADER_LEN].copy_from_slice(&header.to_bytes());
        buf[HEADER_LEN..HEADER_LEN + 4].copy_from_slice(&1u32.to_le_bytes());
        buf[HEADER_LEN + 4..HEADER_LEN + 8]
            .copy_from_slice(&piece.unit.to_le_bytes());
        buf[HEADER_LEN + 8..HEADER_LEN + 12]
            .copy_from_slice(&piece.offset.to_le_bytes());
        buf[HEADER_LEN + 12..HEADER_LEN + 16]
            .copy_from_slice(&((REPLY_HEADER_LEN + piece.body.len()) as u32).to_le_bytes());
        buf[HEADER_LEN + 16] = piece.flags;
        let reply_at = HEADER_LEN + 17;
        buf[reply_at] = piece.status;
        buf[reply_at + 1..reply_at + 3].copy_from_slice(&piece.code.to_le_bytes());
        buf[reply_at + 3..reply_at + 11].copy_from_slice(&request_id.to_le_bytes());
        let mut cached_header = [0u8; 64];
        cached_header[..header_len].copy_from_slice(buf);
        self.frames_built += 1;
        // Optimistic accounting: the datagram is queued gather-style
        // (header slot + body iovec); a refusal is wire loss, and
        // recovery re-sends from the cached piece exactly as before.
        self.queue_gather(handle, header_len, piece.body.clone(), true, request_id, piece_idx, source);
        self.sent += 1;
        self.data_sent += 1;
        (
            true,
            packet_number,
            Some(CachedPiece {
                header: cached_header,
                header_len: header_len as u8,
                body: piece.body.clone(),
            }),
        )
    }

    /// Release every pooled frame an outbox still holds (design.md, N16): the
    /// handles go back to the pool and the entries become `None`.
    /// Used on the outbox's expiry drain and on its removal once
    /// done (all units released; a frame can linger if the client's
    /// bitmaps and frontier raced a poll).
    pub(in crate::client::session) fn release_outbox_frames(&mut self, outbox: &mut StreamOutbox<B::Peer>) {
        for i in 0..outbox.cached.len() {
            self.release_piece_frame(outbox, i);
        }
        // The bulk byte-window accounting's parallel vec goes back to
        // the session's scratch (protocol.md, section 8.6), like the per-unit fragment map:
        // the steady state allocates nothing.
        let mut sent_lens = std::mem::take(&mut outbox.sent_lens);
        sent_lens.clear();
        self.sent_lens_scratch = sent_lens;
    }
}
