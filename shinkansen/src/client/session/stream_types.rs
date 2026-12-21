//! The streaming RPC's data structures: one fragment (`Piece`), the
//! server's per-request outbox (`StreamOutbox`), and the client's
//! per-request receive state (`StreamReceive`, one `UnitFrag` per
//! unit with fragments). The session's methods over them live in the
//! session impl blocks; this file holds only the state.

use crate::config::REPAIR_STEP_BYTES;
use crate::rpc::Reply;
use crate::transport::Stream;

/// One fragment of an outbox stream, resolved at pump time from
/// the cursor over `messages` (no pre-assembled payload copy: the
/// sender stamps headers + this body slice into the pooled slot
/// in the one copy that remains).
pub(crate) struct PieceRef {
    pub(crate) unit: u32,
    pub(crate) offset: u32,
    pub(crate) flags: u8,
    pub(crate) status: u8,
    pub(crate) code: u16,
    /// This fragment's body bytes (shared slice of the message
    /// body; gather TX sends it by iovec, no slot copy).
    pub(crate) body: bytes::Bytes,
}

/// One sent fragment retained for retransmit (protocol.md,
/// section 8.6): the datagram header bytes (re-stamped with a
/// fresh packet number per resend) plus the body as shared
/// `Bytes`. No pool slot is held for the body.
#[derive(Debug)]
pub(crate) struct CachedPiece {
    pub(crate) header: [u8; 64],
    pub(crate) header_len: u8,
    pub(crate) body: bytes::Bytes,
}

/// How many fragments `body_len` bytes split into at the session's
/// frame size `frame_bytes` (an empty body is one empty fragment).
pub(crate) fn frag_count(body_len: usize, frame_bytes: usize) -> usize {
    body_len.div_ceil(frame_bytes).max(1)
}

/// The server-side outbox of one streaming RPC (protocol.md,
/// section 8.6): every fragment waits here until it is sent
/// (grant- and byte-window-gated) and then until its pooled frame is
/// released (a REPORT/GRANT bitmap or the GRANT frontier), so loss is
/// recoverable by retransmit from this buffer.
#[derive(Debug)]
pub(crate) struct StreamOutbox<P> {
    pub(crate) source: P,
    /// Owning request id (R32: lets `release_piece_frame` match
    /// queued-but-unflushed gathers exactly).
    pub(crate) request_id: u64,
    /// Absolute wire deadline of the request (0 = none). An outbox
    /// with none expires on idleness instead: 60 s after its last
    /// activity -- a dead client with a no-deadline stream must not hold the window forever.
    pub(crate) deadline_ms: u64,
    /// The `poll` now_ms the outbox was created at, and the last time
    /// a send or retransmit touched it (the idle clock for the
    /// no-deadline expiry above).
    pub(crate) last_activity_ms: u64,
    /// Every reply message, in order. Fragments are resolved from
    /// the cursor (`next_msg`/`next_off`) over these bodies at send
    /// time -- no pre-assembled piece copies (the pooled slot is
    /// the only copy, and doubles as the retransmit source).
    pub(crate) messages: Vec<Reply>,
    /// (unit, offset, len) per fragment ever appended, parallel to the
    /// sent prefix (`sent_packets`/`cached`/`sent_lens`): the
    /// repair indexing surface (fragment i of a unit covers the
    /// body bytes `[offset, offset+len)`; its repair steps follow
    /// from those bytes via `LinkParams::steps_of`, never from a
    /// frame stride).
    pub(crate) index: Vec<(u32, u32, u32)>,
    /// The session's frame size at outbox creation: fragment
    /// strides are denominated in it for the outbox's whole life (R33).
    pub(crate) frame_bytes: usize,
    /// Unit number of `messages[0]`; appended messages continue it.
    pub(crate) first_unit: u32,
    /// Unit number the next appended message will take.
    pub(crate) next_unit: u32,
    /// Send cursor: message index and body offset of the next
    /// fragment to send.
    pub(crate) next_msg: usize,
    pub(crate) next_off: usize,
    /// Fragments sent so far (indexes `sent_packets`/`cached`/
    /// `sent_lens` and the sent prefix of `index`).
    pub(crate) next_to_send: usize,
    /// The packet number each sent fragment went out under (parallel to
    /// the sent prefix of `pieces`).
    pub(crate) sent_packets: Vec<u64>,
    /// The encoded datagram of each sent fragment, parallel to
    /// `sent_packets`, held as a pooled frame handle (design.md, N16): the slot
    /// keeps the datagram at offset `HEADROOM` and a retransmit
    /// re-stamps it in place instead of copying (protocol.md, section 7). `None` after the frame was released
    /// back to the pool (a REPORT/GRANT bitmap, the GRANT release
    /// outbox's expiry drain).
    pub(crate) cached: Vec<Option<CachedPiece>>,
    /// The charged datagram length of each sent fragment, parallel to
    /// `sent_packets` and `cached` (protocol.md, section 8.6): the bulk
    /// byte-window accounting returns these with the fragment's frame.
    pub(crate) sent_lens: Vec<usize>,
    /// Whether piece `i`'s initial retaining gather entry is currently
    /// queued in `Session::tx_outbox` (parallel to `cached`). Cleared
    /// on flush drain or release so `release_piece_frame` skips scanning
    /// `tx_outbox` when the piece is not queued.
    pub(crate) queued_in_tx: Vec<bool>,
    /// Running body-byte sum of `index[next_to_send..]` (updated on
    /// append and `record_sent`) so `drain_push` checks the backlog
    /// budget in O(1).
    pub(crate) unsent_bytes: usize,
    /// Running body-byte sum of `held` so `drain_push` stays O(1).
    pub(crate) held_bytes: usize,
    /// The highest unit the client has granted (the units
    /// 1..=granted_units may be sent). 0 = nothing may be sent yet:
    /// the outbox waits for the client's GRANT frame (protocol.md,
    /// section 8.3). Seeded from an early grant that arrived before the
    /// request.
    pub(crate) granted_units: u32,
    /// The highest unit the application has released (the client's
    /// GRANT frontier). 0 = nothing released. Read by `outbox_done` (an
    /// outbox whose every unit is released is done); it does not gate
    /// sends here.
    pub(crate) released_units: u32,
    /// The receiving end of a bounded channel whose producer sends
    /// batches of messages (incremental server push). `None` for a
    /// finished stream: its whole list was built at creation.
    pub(crate) push_rx: Option<std::sync::mpsc::Receiver<Vec<Reply>>>,
    /// The newest pushed batch, held back one batch so the session
    /// can learn which batch is the last (its final fragment then
    /// carries LAST, computed at pump time).
    pub(crate) held: Option<Vec<Reply>>,
    /// The producer's channel closed; no more pieces will arrive.
    pub(crate) push_done: bool,
    /// The release probe clock (C5, REVIEW.md R2): the next now_ms at
    /// which a fully-sent, un-released outbox re-sends the first
    /// un-released unit's first piece to solicit the lost release
    /// GRANT. 0 = not armed yet.
    pub(crate) next_probe_ms: u64,
    /// The probe's exponential backoff shift.
    pub(crate) probe_shift: u32,
    /// The last honoured repair re-send (REVIEW.md R25): the instant,
    /// the units whose pieces were re-sent, and the suppression-window
    /// shift. A report that re-asks ONLY these units within the
    /// suppression window re-sends nothing (the window doubles per
    /// repeat, bounded by the PTO cap); a re-ask naming a unit not
    /// recently re-sent is honoured at once. 0/empty = no repair
    /// honoured yet.
    pub(crate) repair_last_ms: u64,
    pub(crate) repair_last_units: Vec<u32>,
    pub(crate) repair_shift: u32,
}

/// Whether an outbox is done: every sent piece's pooled frame is
/// released AND every unit has been released (the highest unit among
/// the pieces is at or below the released frontier). A done outbox
/// leaves the map; it also leaves on expiry (no per-frame ACK exists
/// for a bulk stream: a REPORT is the acknowledgement).
pub(crate) fn outbox_done<P>(outbox: &StreamOutbox<P>) -> bool {
    let highest_unit = outbox.index.last().map(|(u, _, _)| *u).unwrap_or(0);
    outbox.cached.iter().all(Option::is_none)
        && outbox.released_units >= highest_unit
}

// Slab storage for server outboxes, keyed by (peer, request id):
// a `slotmap` generational map (the safe form of pointers/
// references: typed keys that can never alias a reused slot)
// plus a key->slot-key index for control-path lookups
// (GRANT/REPORT/retire/resume). The pump walks slot keys
// directly: no per-poll key collection, cloning, hashing or
// sort, and no hash remove/insert per pump visit (the entry is
// taken out by key and put back by key).
slotmap::new_key_type! {
    pub(crate) struct OutboxKey;
}

type OutboxEntry<P> = ((P, u64), StreamOutbox<P>);

/// See the block comment above.
pub(crate) struct OutboxSlab<P> {
    map: slotmap::SlotMap<OutboxKey, Option<OutboxEntry<P>>>,
    index: crate::config::FxHashMap<(P, u64), OutboxKey>,
    /// Live outbox count per peer (maintained at insert/remove;
    /// admission caps read it O(1) instead of scanning all keys).
    counts: crate::config::FxHashMap<P, usize>,
}

impl<P> Default for OutboxSlab<P> {
    fn default() -> Self {
        Self {
            map: slotmap::SlotMap::with_key(),
            index: crate::config::FxHashMap::default(),
            counts: crate::config::FxHashMap::default(),
        }
    }
}

impl<P: Clone + Eq + std::hash::Hash> OutboxSlab<P> {
    pub(crate) fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// Live streamed-reply outboxes (every peer): the lane profile's
    /// stream-state counter.
    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    pub(crate) fn contains_key(&self, key: &(P, u64)) -> bool {
        self.index.contains_key(key)
    }

    pub(crate) fn get(&self, key: &(P, u64)) -> Option<&StreamOutbox<P>> {
        let slot = *self.index.get(key)?;
        self.map.get(slot)?.as_ref().map(|(_, o)| o)
    }

    pub(crate) fn get_mut(&mut self, key: &(P, u64)) -> Option<&mut StreamOutbox<P>> {
        let slot = *self.index.get(key)?;
        self.map.get_mut(slot)?.as_mut().map(|(_, o)| o)
    }

    /// Insert (or replace) the outbox for `key`; returns its slot key.
    pub(crate) fn insert(&mut self, key: (P, u64), outbox: StreamOutbox<P>) -> OutboxKey {
        let replaced = self.index.remove(&key);
        if let Some(old) = replaced {
            self.map.remove(old);
        } else {
            *self.counts.entry(key.0.clone()).or_default() += 1;
        }
        let slot = self.map.insert(Some((key.clone(), outbox)));
        self.index.insert(key, slot);
        slot
    }

    pub(crate) fn remove(&mut self, key: &(P, u64)) -> Option<StreamOutbox<P>> {
        let slot = self.index.remove(key)?;
        self.dec_count(&key.0);
        self.map.remove(slot).flatten().map(|(_, o)| o)
    }

    /// Live outboxes for one peer (admission caps; O(1)).
    pub(crate) fn peer_count(&self, peer: &P) -> usize {
        self.counts.get(peer).copied().unwrap_or(0)
    }

    /// Active outboxes for one peer (still sending, waiting for an
    /// initial grant, or still producing pushed batches -- excludes
    /// fully-sent outboxes awaiting only their final release GRANT).
    pub(crate) fn peer_active_count(&self, peer: &P) -> usize {
        self.map
            .values()
            .filter_map(|e| e.as_ref())
            .filter(|((p, _), o)| {
                p == peer
                    && !(o.push_done
                        && o.push_rx.is_none()
                        && o.held.is_none()
                        && o.next_to_send == o.index.len())
            })
            .count()
    }

    fn dec_count(&mut self, peer: &P) {
        if let Some(c) = self.counts.get_mut(peer) {
            *c -= 1;
            if *c == 0 {
                self.counts.remove(peer);
            }
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&(P, u64), &StreamOutbox<P>)> {
        self.map.values().filter_map(|e| e.as_ref()).map(|(k, o)| (k, o))
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &StreamOutbox<P>> {
        self.map.values().filter_map(|e| e.as_ref()).map(|(_, o)| o)
    }

    pub(crate) fn keys_cloned(&self) -> Vec<(P, u64)> {
        self.map
            .values()
            .filter_map(|e| e.as_ref())
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// O(1) skip-check for the fair pump: returns `false` for
    /// fully-sent release-waiting outboxes whose probe timer has not
    /// fired yet, so `poll_inner` skips them without taking the slot
    /// or touching `PeerState` / `HashMap`.
    pub(crate) fn needs_pump(&self, slot: OutboxKey, now_ms: u64) -> bool {
        let Some(Some((_, o))) = self.map.get(slot) else {
            return false;
        };
        if !o.push_done
            || o.push_rx.is_some()
            || o.held.is_some()
            || o.next_to_send < o.index.len()
        {
            return true;
        }
        if super::outbox_done(o) {
            return true;
        }
        o.next_probe_ms == 0 || now_ms >= o.next_probe_ms
    }

    /// Borrow an outbox out of `slot` in place, leaving the slot
    /// occupied with `None` so `slot` and `self.index` remain valid.
    pub(crate) fn take_slot(
        &mut self,
        slot: OutboxKey,
    ) -> Option<((P, u64), StreamOutbox<P>)> {
        self.map.get_mut(slot)?.take()
    }

    /// Put a taken outbox back into the exact same `slot` without
    /// touching `self.index` or allocating a new slot key.
    pub(crate) fn restore_slot(
        &mut self,
        slot: OutboxKey,
        key: (P, u64),
        outbox: StreamOutbox<P>,
    ) {
        if let Some(entry) = self.map.get_mut(slot) {
            *entry = Some((key, outbox));
        }
    }

    /// Remove a slot whose outbox was previously taken via `take_slot`.
    pub(crate) fn remove_taken(&mut self, slot: OutboxKey, key: &(P, u64)) {
        self.map.remove(slot);
        if self.index.remove(key).is_some() {
            self.dec_count(&key.0);
        }
    }

    /// Rebuild `visit` with the live slot keys in slot order.
    pub(crate) fn visit_list(&mut self, visit: &mut Vec<OutboxKey>) {
        visit.clear();
        visit.extend(self.map.iter().filter_map(|(k, v)| v.as_ref().map(|_| k)));
    }
}

/// Per-unit fragment state on the client (protocol.md, section 8.5): one
/// arrival bit per FRAGMENT of the unit (bit i in `arrived` = fragment
/// i, the fragment at body offset `i * frame_bytes`, arrived), the
/// clock of the first fragment's arrival, and the unit's total byte
/// length once its UNIT_END fragment has arrived (its offset + body
/// length fixes the total). The step bitmap the client reports is
/// DERIVED from these bits at report time (`step_bitmap`), so the
/// wire bitmap counts 16 KiB steps whatever the frame size (decision
/// D6, REVIEW.md R1 step 4 (d)).
///
/// 1024 arrival bits = 16 x u64: a full 1 MiB unit at the wire's
/// smallest valid frame (1024 bytes: 1024 fragments) just fits, so
/// every frame size the handshake can negotiate is covered. (The
/// 745 fragments of the Ethernet frame, 1408, have room to spare.)
#[derive(Clone, Copy, Debug)]
pub(crate) struct UnitFrag {
    pub(crate) arrived: [u64; 16],
    pub(crate) first_seen_ms: u64,
    pub(crate) total_len: Option<usize>,
}

impl UnitFrag {
    /// The unit's STEP bitmap (protocol.md, section 8.5; REVIEW.md R1
    /// step 4, decision D6): bit k is SET iff step k of the unit --
    /// `REPAIR_STEP_BYTES` (16 KiB) -- is fully held, i.e. every
    /// fragment of the step has arrived. Step k's fragments are the
    /// indexes `k * STEP / F .. ((k+1) * STEP - 1) / F` inclusive (a
    /// frame overlaps one step or straddles two, whatever F), clamped
    /// to the unit's fragment count -- the unit's total length over
    /// the frame size `F` (the stride the server cut the unit at),
    /// fixed by the unit's UNIT_END fragment. A step with no
    /// fragments (at or past the unit's length) is SET: nothing of it
    /// to hold. Before UNIT_END arrives the count is unknown: a step
    /// is SET only when its whole index extent has arrived, so a step
    /// past the arrived data stays CLEAR -- the conservative direction
    /// (a needless re-send, never a lost one).
    pub(crate) fn step_bitmap(&self, frame_bytes: usize) -> u64 {
        const STEP: usize = REPAIR_STEP_BYTES;
        let mut bitmap = 0u64;
        for k in 0..64u64 {
            let lo = k as usize * STEP / frame_bytes;
            let hi = ((k as usize + 1) * STEP - 1) / frame_bytes + 1;
            if let Some(total) = self.total_len {
                let frag_count = total.div_ceil(frame_bytes);
                if lo >= frag_count {
                    // At or past the unit's length: no fragment of it exists.
                    bitmap |= 1 << k;
                    continue;
                }
                // Fragments past the unit's length do not exist: the
                // step's extent ends at the last fragment it has.
                let hi = hi.min(frag_count);
                if (lo..hi).all(|i| self.arrived[i / 64] & (1 << (i % 64)) != 0) {
                    bitmap |= 1 << k;
                }
            } else if (lo..hi).all(|i| self.arrived[i / 64] & (1 << (i % 64)) != 0) {
                // No UNIT_END yet, the fragment count is unknown: a
                // step is SET only when its whole index extent
                // arrived, so steps past the arrived data stay CLEAR
                // (a needless re-send, never a lost one).
                bitmap |= 1 << k;
            }
        }
        bitmap
    }

    /// Whether the unit is complete: its UNIT_END fragment arrived
    /// (fixing the total length) and every fragment of it has
    /// arrived (protocol.md, section 8.5).
    pub(crate) fn is_complete(&self, frame_bytes: usize) -> bool {
        self.total_len.is_some_and(|total| {
            let n = total.div_ceil(frame_bytes);
            (0..n).all(|i| self.arrived[i / 64] & (1 << (i % 64)) != 0)
        })
    }
}

/// The client-side state of one open streaming RPC: the reassembler
/// that holds out-of-order frames and delivers messages in stream
/// order. Delivered chunks are NOT kept here: they were handed to
/// the caller as `StreamChunk` events as they arrived, and the final
/// `StreamCompleted` carries only their count (design.md, N8).
#[derive(Debug)]
pub(crate) struct StreamReceive {
    pub(crate) stream: Stream,
    /// Highest message seq delivered (= the count delivered: seqs
    /// are contiguous from 1).
    pub(crate) delivered_to: u32,
    /// The (status, code) each message seq carries: one message is one
    /// frame, so the label of the message travels with its seq. With
    /// retransmission a gap-fill surfaces messages from earlier
    /// datagrams; their labels come from here, never from the current
    /// datagram (protocol.md, section 8.4).
    pub(crate) labels: std::collections::VecDeque<(u8, u16)>,
    /// Sequence number corresponding to `labels[0]`.
    pub(crate) labels_base: u32,
    /// Highest unit pruned from `units` (<= `min(delivered_to, reported_to)`).
    pub(crate) pruned_to: u32,
    /// The message seq carrying LAST, recorded when its datagram
    /// arrives. The stream finishes when this seq is *delivered*, not
    /// when the datagram lands.
    pub(crate) last_seq: Option<u32>,
    /// The highest unit the client has granted the server (the units
    /// 1..=granted_units may arrive). A fragment of a unit above it
    /// is dropped and counted malformed (protocol.md, section 8.3).
    pub(crate) granted_units: u32,
    /// The size of every grant for this stream.
    pub(crate) grant_len: u32,
    /// Per-unit fragment state (protocol.md, section 8.5): arrived bits,
    /// first-seen clock, and the fragment count from UNIT_END. One
    /// entry per unit with at least one arrived fragment.
    pub(crate) units: crate::config::FxHashMap<u32, UnitFrag>,
    /// When this stream last sent a REPORT, so a report repeats no
    /// sooner than the repair interval (protocol.md, section 8.5).
    pub(crate) reported_at_ms: Option<u64>,
    /// The highest unit whose CURRENT bitmap has been reported: every
    /// unit at or below it is complete (or delivered) and was named
    /// in a report or a grant. A report always carries the bitmaps of
    /// the units above it, so the server frees a fragment's frame as
    /// soon as the client has it, whether or not the unit is complete
    /// and whether or not a release frontier has gone out (no per-frame ACK in bulk).
    pub(crate) reported_to: u32,
    /// The clock of the last progress on this stream (the submit, or
    /// the latest delivery). The head-unit silence report: if
    /// the client has heard NOTHING about the head unit for
    /// `UNIT_REPAIR_AFTER_MS`, it reports the head unit with an empty
    /// bitmap.
    pub(crate) last_progress_ms: u64,
    /// The instant of the stream's most recent fragment arrival
    /// (REVIEW.md R25). A repair report is only sent once the
    /// arrivals have been quiet for the repair interval: while
    /// fragments still come, a CLEAR step is indistinguishable from
    /// bytes still in flight, and reporting them re-sends datagrams
    /// the client is about to receive anyway. 0 = nothing arrived yet.
    pub(crate) last_arrival_ms: u64,
    /// A unit's END marker arrived and PROVED the unit incomplete
    /// (its total is known but some fragment never came): report at
    /// once on the next poll, without waiting out the repair cadence
    /// (C5, REVIEW.md R2). The narrow step repair must beat the
    /// server's whole-piece release probe -- the probe re-sends the
    /// first un-released piece WHOLE after `RELEASE_PROBE_MIN_MS` of
    /// idle, well inside the 50 ms cadence this flag bypasses.
    pub(crate) report_soon: bool,
    /// The (unit, bitmap) list the last REPORT named (REVIEW.md R25):
    /// the backoff compares each report against it. Empty until the
    /// first report of the stream.
    pub(crate) last_report_list: Vec<(u32, u64)>,
    /// Consecutive reports whose list was UNCHANGED (REVIEW.md R25):
    /// the interval to the next report doubles per one of these, from
    /// the base cadence to the PTO cap. Reset whenever a report's list
    /// differs (new loss, progress, the first report).
    pub(crate) report_backoff_shift: u32,
}

impl StreamReceive {
    /// A fresh receive state over the session's recycled per-unit
    /// fragment map (protocol.md, section 8.5): the map comes back on
    /// completion, so the repair state never allocates after the
    /// first stream.
    pub(crate) fn new(units: crate::config::FxHashMap<u32, UnitFrag>) -> Self {
        Self {
            stream: Stream::new(1),
            delivered_to: 0,
            labels: std::collections::VecDeque::new(),
            labels_base: 1,
            pruned_to: 0,
            last_seq: None,
            granted_units: 0,
            grant_len: 0,
            units,
            reported_at_ms: None,
            reported_to: 0,
            // Overwritten by the submit time in `submit_stream`.
            last_progress_ms: 0,
            last_arrival_ms: 0,
            report_soon: false,
            last_report_list: Vec::new(),
            report_backoff_shift: 0,
        }
    }

    /// The bitmaps of every unit heard of since the last report, in
    /// order, at most 32 (the REPORT frame's count bound): starting
    /// just above the watermark and stopping at the first unit nothing
    /// was heard of. The watermark then advances over the units that
    /// are complete (every fragment arrived) or already delivered, so
    /// each of them is named exactly once; incomplete
    /// units stay above it and are named again by every report until
    /// they are complete. A unit that was delivered before any report
    /// went out is still named by the next one: its frames must be
    /// freed by the bitmap, not only by the frontier. The bitmaps are
    /// STEP bitmaps -- bit k = step k (16 KiB, `REPAIR_STEP_BYTES`)
    /// fully held -- derived from the per-fragment arrival bits at
    /// `frame_bytes`, the negotiated frame size the server cut the
    /// unit's fragments at (decision D6, REVIEW.md R1 step 4 (d)).
    pub(crate) fn unreported_bitmaps(&mut self, frame_bytes: usize) -> Vec<(u32, u64)> {
        let mut reports = Vec::with_capacity(32);
        let mut v = self.reported_to + 1;
        while reports.len() < 32 {
            let Some(state) = self.units.get(&v) else {
                break;
            };
            let complete = state.is_complete(frame_bytes);
            let done = complete || v <= self.delivered_to;
            reports.push((v, state.step_bitmap(frame_bytes)));
            if done {
                self.reported_to = v;
            }
            v += 1;
        }
        self.prune_delivered();
        reports
    }

    /// Prune delivered labels and units that are both delivered and reported,
    /// keeping per-stream memory bounded by the active window instead of
    /// retaining every unit until stream completion.
    pub(crate) fn prune_delivered(&mut self) {
        while self.labels_base <= self.delivered_to {
            if self.labels.pop_front().is_none() {
                self.labels_base = self.delivered_to + 1;
                break;
            }
            self.labels_base += 1;
        }
        let target = self.delivered_to.min(self.reported_to);
        if target > self.pruned_to {
            for u in (self.pruned_to + 1)..=target {
                self.units.remove(&u);
            }
            self.pruned_to = target;
        }
    }

    pub(crate) fn label(&self, seq: u32) -> (u8, u16) {
        if seq < self.labels_base {
            return (0, 0);
        }
        let idx = (seq - self.labels_base) as usize;
        self.labels.get(idx).copied().unwrap_or((0, 0))
    }

    /// A REPORT just left carrying these (unit, bitmap) pairs (REVIEW.md
    /// R25): a list IDENTICAL to the previous report's is a repeat --
    /// the same missing steps asked for again, nothing changed -- and
    /// the interval to the next report doubles (capped). A different
    /// list (the first report, more steps missing, or progress) reports
    /// at the base cadence again: the report-at-once rule stays (C3,
    /// REVIEW.md R2).
    pub(crate) fn note_report_sent(&mut self, reports: &[(u32, u64)]) {
        if self.last_report_list == reports {
            self.report_backoff_shift = self
                .report_backoff_shift
                .saturating_add(1)
                .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT);
        } else {
            self.report_backoff_shift = 0;
            self.last_report_list.clear();
            self.last_report_list.extend_from_slice(reports);
        }
    }

    pub(crate) fn set_label(&mut self, seq: u32, status: u8, code: u16) {
        if seq < self.labels_base {
            return;
        }
        let idx = (seq - self.labels_base) as usize;
        if idx >= self.labels.len() {
            self.labels.resize(idx + 1, (0, 0));
        }
        self.labels[idx] = (status, code);
    }
}


impl<P: Clone> StreamOutbox<P> {
    /// A finished stream's outbox, ready to pump: messages in
    /// hand, index built, cursor at the first fragment. `frame_bytes`
    /// is the session's frame size at outbox creation: the fragment
    /// strides (the index offsets, the send cursor) are denominated
    /// in it for the outbox's whole life.
    pub(crate) fn new_finite(
        source: P,
        deadline_ms: u64,
        last_activity_ms: u64,
        messages: Vec<Reply>,
        granted_units: u32,
        sent_lens: Vec<usize>,
        frame_bytes: usize,
    ) -> Self {
        let mut outbox = Self {
            source,
            request_id: 0,
            deadline_ms,
            last_activity_ms,
            messages: Vec::new(),
            index: Vec::new(),
            frame_bytes,
            first_unit: 1,
            next_unit: 1,
            next_msg: 0,
            next_off: 0,
            next_to_send: 0,
            sent_packets: Vec::new(),
            cached: Vec::new(),
            sent_lens,
            queued_in_tx: Vec::new(),
            unsent_bytes: 0,
            held_bytes: 0,
            granted_units,
            released_units: 0,
            push_rx: None,
            held: None,
            push_done: true,
            next_probe_ms: 0,
            probe_shift: 0,
            repair_last_ms: 0,
            repair_last_units: Vec::new(),
            repair_shift: 0,
        };
        outbox.append_messages(messages);
        outbox
    }

    /// Append messages (continuing the unit numbering) and index
    /// their fragments at `self.frame_bytes` strides. Bodies are MOVED
    /// in, never copied.
    pub(crate) fn append_messages(&mut self, batch: Vec<Reply>) {
        let frame_bytes = self.frame_bytes;
        for reply in batch {
            let body_len = super::reply_fields(&reply).2.as_ref().len();
            let unit = self.next_unit;
            self.next_unit += 1;
            let n = frag_count(body_len, frame_bytes);
            for i in 0..n {
                let off = i * frame_bytes;
                let len = frame_bytes.min(body_len - off);
                self.index.push((unit, off as u32, len as u32));
                self.unsent_bytes += len;
            }
            self.messages.push(reply);
        }
    }

    /// The next fragment to send, if the grant frontier admits it:
    /// `None` when everything sendable is sent or the next
    /// fragment's unit is above the granted frontier
    /// (protocol.md, section 8.3) -- the outbox waits for the
    /// GRANT frame and a later task re-grants as units are consumed.
    pub(crate) fn next_sendable(&self, granted_units: u32) -> Option<PieceRef> {
        let frame_bytes = self.frame_bytes;
        let reply = self.messages.get(self.next_msg)?;
        let unit = self.first_unit + self.next_msg as u32;
        if unit > granted_units {
            return None;
        }
        let (status, code) = (reply.status(), reply.code());
        let full_len = match reply {
            Reply::Ok { body } | Reply::Chunk { body } => body.len(),
            Reply::Err { message, .. } | Reply::ChunkErr { message, .. } => message.len(),
        };
        let end = (self.next_off + frame_bytes).min(full_len);
        let is_last_frag = end >= full_len;
        let mut flags = 0u8;
        if self.next_off == 0 {
            flags |= super::FRAME_FLAG_FIRST;
        }
        if is_last_frag {
            flags |= super::FRAME_FLAG_UNIT_END;
            if self.push_done
                && self.held.is_none()
                && self.next_msg + 1 == self.messages.len()
            {
                flags |= super::FRAME_FLAG_LAST;
            }
        }
        let body = match reply {
            Reply::Ok { body } | Reply::Chunk { body } => {
                body.slice(self.next_off..end)
            }
            Reply::Err { message, .. } | Reply::ChunkErr { message, .. } => {
                bytes::Bytes::copy_from_slice(&message.as_bytes()[self.next_off..end])
            }
        };
        Some(PieceRef {
            unit,
            offset: self.next_off as u32,
            flags,
            status,
            code,
            body,
        })
    }

    /// The highest unit granted so far.
    pub(crate) fn granted_units(&self) -> u32 {
        self.granted_units
    }

    /// Raise the grant frontier to `units` (never lower: an early
    /// GRANT may arrive before its request's outbox, and a re-grant
    /// repeats the frontier).
    pub(crate) fn grant_to(&mut self, units: u32) {
        self.granted_units = self.granted_units.max(units);
    }

    /// Record one sent fragment: the packet number it left under, the
    /// pooled frame handle that is now the retransmit source (the
    /// message bodies keep no second copy -- the sent bytes live in
    /// the slot), and the datagram length for the byte window.
    /// Advances the send cursor past `frag_len` body bytes and stamps
    /// the idle clock.
    pub(crate) fn record_sent(
        &mut self,
        packet: u64,
        handle: Option<CachedPiece>,
        datagram_len: usize,
        now_ms: u64,
        frag_len: usize,
    ) {
        self.sent_packets.push(packet);
        self.queued_in_tx.push(handle.is_some());
        self.cached.push(handle);
        self.sent_lens.push(datagram_len);
        self.unsent_bytes = self.unsent_bytes.saturating_sub(frag_len);
        let body_len = super::reply_fields(&self.messages[self.next_msg])
            .2
            .as_ref()
            .len();
        self.next_off += frag_len;
        if self.next_off >= body_len {
            self.next_msg += 1;
            self.next_off = 0;
        }
        self.next_to_send += 1;
        self.last_activity_ms = now_ms;
    }

    /// Touch the idle clock (a retransmit is activity too).
    pub(crate) fn touch(&mut self, now_ms: u64) {
        self.last_activity_ms = now_ms;
    }

    /// The idle clock's reading (deadline-0 expiry measures from it).
    pub(crate) fn last_activity(&self) -> u64 {
        self.last_activity_ms
    }

    /// The frontier of units the application has released.
    pub(crate) fn released_units(&self) -> u32 {
        self.released_units
    }

    /// Raise the release frontier (the client's GRANT frontier or the resume point of a
    /// replayed request).
    pub(crate) fn release_to(&mut self, units: u32) {
        self.released_units = self.released_units.max(units);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::UNIT_BYTES;

    /// A unit of `total_len` bytes whose fragments `arrived` (absolute
    /// fragment indexes) have arrived.
    fn unit(total_len: Option<usize>, arrived: &[usize]) -> UnitFrag {
        let mut st = UnitFrag {
            arrived: [0; 16],
            first_seen_ms: 0,
            total_len,
        };
        for i in arrived {
            st.arrived[i / 64] |= 1 << (i % 64);
        }
        st
    }

    /// Full derivation at the Ethernet frame (F = 1408): a 1 MiB
    /// unit is 745 fragments (744 full + a 1024-byte tail); step k's
    /// fragments are k*16384/1408 ..= ((k+1)*16384 - 1)/1408, so 11
    /// frames fill a step and the 12th straddles into the next. All
    /// 745 arrived -> all 64 steps held -> u64::MAX (the steps past
    /// the unit's length have no fragments and are SET).
    #[test]
    fn step_bitmap_counts_steps_not_frames_at_the_ethernet_frame() {
        let f = 1408;
        let n = UNIT_BYTES.div_ceil(f);
        assert_eq!(n, 745);
        let all: Vec<usize> = (0..n).collect();
        let st = unit(Some(UNIT_BYTES), &all);
        assert_eq!(st.step_bitmap(f), u64::MAX);
        assert!(st.is_complete(f));

        // One fragment short (fragment 0): exactly step 0 is clear.
        // Every other step's fragments all arrived (or do not exist).
        let missing_first: Vec<usize> = (1..n).collect();
        let st = unit(Some(UNIT_BYTES), &missing_first);
        assert_eq!(st.step_bitmap(f), u64::MAX ^ 1);
        assert!(!st.is_complete(f));

        // The straddle: step 0 spans fragments 0..=11; fragment 11
        // missing keeps step 0 CLEAR while fragment 0's arrival alone
        // would not set it.
        let straddle: Vec<usize> = (0..=10).collect();
        let st = unit(Some(UNIT_BYTES), &straddle);
        assert_eq!(st.step_bitmap(f) & 1, 0, "step 0 straddles: fragment 11 missing");
        let straddle: Vec<usize> = (0..=11).collect();
        let st = unit(Some(UNIT_BYTES), &straddle);
        assert_eq!(st.step_bitmap(f) & 1, 1, "fragments 0..=11 hold step 0");

        // A tail fragment missing clears exactly the last step: 745
        // fragments, last missing -- the 64th step holds fragments
        // 733..=744 (16 384-byte step over 1408-byte frames).
        let missing_tail: Vec<usize> = (0..n - 1).collect();
        let st = unit(Some(UNIT_BYTES), &missing_tail);
        assert_eq!(st.step_bitmap(f), u64::MAX ^ (1 << 63));
    }

    /// A short unit at the Ethernet frame: the steps at or past the
    /// unit's length have no fragments and are SET, so a complete
    /// small unit reports a FULL bitmap whatever its size.
    #[test]
    fn a_step_past_the_unit_length_is_set() {
        let f = 1408;
        let st = unit(Some(100), &[0]);
        assert_eq!(st.step_bitmap(f), u64::MAX);
        assert!(st.is_complete(f));
        // Empty unit: no fragments at all, every step SET.
        let st = unit(Some(0), &[]);
        assert_eq!(st.step_bitmap(f), u64::MAX);
        assert!(st.is_complete(f));
        // The one-fragment unit with the fragment missing: step 0
        // CLEAR, the rest SET.
        let st = unit(Some(100), &[]);
        assert_eq!(st.step_bitmap(f), u64::MAX ^ 1);
    }

    /// Before UNIT_END arrives the fragment count is unknown: a step
    /// is SET only when its WHOLE index extent arrived, so steps past
    /// the arrived data stay CLEAR (a needless re-send, never a lost
    /// one), and the unit is never complete.
    #[test]
    fn an_unknown_length_reports_only_fully_arrived_step_extents() {
        let f = 1408;
        // Fragments 0..=11 hold step 0's whole extent even without a
        // known total.
        let st = unit(None, &(0..=11).collect::<Vec<_>>());
        assert_eq!(st.step_bitmap(f), 1);
        assert!(!st.is_complete(f));
        // Fewer fragments: nothing is provably held.
        let st = unit(None, &[0, 1, 2]);
        assert_eq!(st.step_bitmap(f), 0);
    }

    /// At the loopback frame (F = 64 512) ONE frame spans FOUR steps:
    /// step k's fragment range is k*16384/64512 ..= ((k+1)*16384-1)/64512,
    /// so steps 0..=2 each check fragment 0 alone and step 3 checks
    /// fragments 0 and 1. Arriving fragment 0 sets steps 0..=2 but
    /// NOT step 3, whose bytes run into fragment 1.
    #[test]
    fn one_loopback_frame_spans_four_steps() {
        let f = 64512;
        let n = UNIT_BYTES.div_ceil(f);
        assert_eq!(n, 17);
        let st = unit(Some(UNIT_BYTES), &[0]);
        assert_eq!(st.step_bitmap(f), 0b111);
        let st = unit(Some(UNIT_BYTES), &[0, 1]);
        // Fragment 1 (bytes 64 512..129 024) wholly covers steps 4..=6
        // too, so bits 0..=6 hold; step 7 runs into fragment 2.
        assert_eq!(st.step_bitmap(f), 0x7F);
        let all: Vec<usize> = (0..n).collect();
        let st = unit(Some(UNIT_BYTES), &all);
        assert_eq!(st.step_bitmap(f), u64::MAX);
    }

    /// At the jumbo frame (F = 8908, 118 fragments per unit) a step
    /// spans two frames and a frame can straddle: step 0 needs
    /// fragments 0 and 1.
    #[test]
    fn a_jumbo_step_spans_two_frames() {
        let f = 8908;
        let n = UNIT_BYTES.div_ceil(f);
        assert_eq!(n, 118);
        let st = unit(Some(UNIT_BYTES), &[0]);
        assert_eq!(st.step_bitmap(f) & 1, 0);
        let st = unit(Some(UNIT_BYTES), &[0, 1]);
        assert_eq!(st.step_bitmap(f) & 1, 1);
    }

    #[test]
    fn stream_receive_prunes_delivered_labels_and_reported_units() {
        let f = 1408;
        let mut recv = StreamReceive::new(Default::default());
        for seq in 1..=10u32 {
            recv.set_label(seq, seq as u8, seq as u16 * 10);
            recv.units.insert(seq, unit(Some(100), &[0]));
        }
        assert_eq!(recv.labels.len(), 10);
        assert_eq!(recv.units.len(), 10);

        // Deliver 1..=6 without reporting yet: labels shrink, units wait for report.
        recv.delivered_to = 6;
        recv.prune_delivered();
        assert_eq!(recv.labels_base, 7);
        assert_eq!(recv.labels.len(), 4);
        assert_eq!(recv.label(7), (7, 70));
        assert_eq!(recv.label(10), (10, 100));
        assert_eq!(recv.units.len(), 10, "unreported units retained until reported");

        // Reporting advances reported_to and prunes delivered+reported units.
        let reports = recv.unreported_bitmaps(f);
        assert_eq!(reports.len(), 10);
        assert_eq!(recv.reported_to, 10);
        assert_eq!(recv.pruned_to, 6);
        assert_eq!(recv.units.len(), 4, "delivered+reported units pruned");
        assert!(!recv.units.contains_key(&6));
        assert!(recv.units.contains_key(&7));
        assert!(recv.units.contains_key(&10));
    }
}
