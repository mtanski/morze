use crate::client::session::Session;
use crate::bearer::Bearer;
use crate::config::REPAIR_STEP_BYTES;
use crate::rpc::dispatch::{Event, Reply, CODE_ID_EXPIRED};
use crate::rpc::request::{RequestHeader, REQUEST_HEADER_LEN};

/// A fragmented streamed request being reassembled server-side:
/// the carrier is the bulk-class DATA stream (message_seq 1, body
/// offsets), the first fragment bore the request header, and the
/// completed assembly feeds the normal gate/process path with a
/// synthesized payload. `covered` is the contiguous body prefix
/// length; out-of-order fragments wait in `segs` by offset --
/// including fragments that arrive BEFORE the first (headerless
/// placeholder assemblies, filled in when the header fragment
/// lands). Segments hold owned `bytes::Bytes` copied out of the
/// received datagrams so incomplete assemblies never pin bearer
/// RX/UMEM ring buffers. Single-fragment requests bypass assembly
/// entirely and stay zero-copy. Bounded per assembly by the unit
/// cap and swept by deadline.
pub(in crate::client::session) struct RequestAssembly {
    header_wire: Option<Vec<u8>>,
    pub(in crate::client::session) header: Option<RequestHeader>,
    pub(in crate::client::session) total: Option<usize>,
    pub(in crate::client::session) first_seen_ms: u64,
    /// Poll-clock ms of the most recent fragment arrival: the
    /// headed expiry runs on inactivity as well as the deadline
    /// (see the sweep in poll_inner).
    pub(in crate::client::session) last_seen_ms: u64,
    /// Contiguous covered prefix length (body bytes from offset 0).
    pub(in crate::client::session) covered: usize,
    /// Pending (offset > covered) segment count.
    pending: usize,
    /// Total buffered segment bytes across `segs` (R8).
    pub(in crate::client::session) seg_bytes: usize,
    pub(in crate::client::session) segs: std::collections::BTreeMap<u32, bytes::Bytes>,
    /// The last ASM_REPORT this assembly answered with (REVIEW.md
    /// R25): the bitmap, its instant, and the suppression-window
    /// shift. A duplicate fragment whose coverage is UNCHANGED since
    /// the last answer is answered only after a doubling interval
    /// (capped by the PTO ceiling); a changed coverage answers at
    /// once. 0/None = nothing answered yet.
    last_asm_bitmap: Option<u64>,
    last_asm_ms: u64,
    asm_shift: u32,
}

/// Build an owned-bytes segment for one multi-fragment request
/// datagram and return any zero-copy RX handle so the caller can
/// recycle its ring/UMEM slot immediately.
///
/// Incomplete multi-fragment assemblies must never pin fixed-size
/// bearer RX/UMEM buffers: under concurrency (e.g. 64 x 64 KiB PUTs
/// at MTU 1500 = 3,136 fragments > 2,048 AF_XDP RX slots, or > 256
/// io_uring provided buffers) pinning starves the fill ring and
/// deadlocks reception (mirror of the client-side R16 fix in
/// `client/reply.rs`). Single-fragment requests bypass assembly
/// entirely and stay zero-copy.
fn assembly_seg(
    owned: Option<crate::bearer::OwnedRecv>,
    payload_len: usize,
    skip: usize,
    copied: Option<bytes::Bytes>,
) -> (bytes::Bytes, Option<crate::bearer::OwnedRecv>) {
    match owned {
        Some(h) => {
            let dlen = h.as_slice().len();
            let start = dlen - payload_len + skip;
            let end = start + (payload_len - skip);
            debug_assert!(end <= dlen);
            let copied = bytes::Bytes::copy_from_slice(&h.as_slice()[start..end]);
            (copied, Some(h))
        }
        None => (
            copied.expect("copying-bearer payload built by caller"),
            None,
        ),
    }
}

impl RequestAssembly {
    pub(in crate::client::session) fn new(first_seen_ms: u64) -> Self {
        Self {
            header_wire: None,
            header: None,
            total: None,
            first_seen_ms,
            last_seen_ms: first_seen_ms,
            covered: 0,
            pending: 0,
            seg_bytes: 0,
            segs: Default::default(),
            last_asm_bitmap: None,
            last_asm_ms: 0,
            asm_shift: 0,
        }
    }

    /// Insert one body segment at `offset`, advancing the
    /// contiguous prefix through any buffered successors. The
    /// segment is TRIMMED against the bytes already held (the
    /// covered prefix and the buffered segments): a repair re-sends
    /// whole REPAIR_STEP_BYTES steps whose bounds cut through
    /// retained fragments, so a fragment can arrive partly duplicate
    /// (REVIEW.md R1 step 4; before the trim, the sliver that filled
    /// the gap was dropped as a duplicate and the request could
    /// never complete). Returns the segment (what remains of it
    /// after trimming) ONLY when none of it was new -- a duplicate;
    /// `None` when any part was inserted.
    pub(in crate::client::session) fn insert_segment(
        &mut self,
        offset: u32,
        seg: bytes::Bytes,
    ) -> Option<bytes::Bytes> {
        if seg.is_empty() {
            return Some(seg);
        }
        // `[start, end)` is what the segment still adds; `seg` always
        // spans exactly that range.
        let mut start = offset as usize;
        let mut end = start + seg.len();
        let mut seg = seg;
        // 1. The part below the covered prefix is already held.
        if start < self.covered {
            if end <= self.covered {
                return Some(seg);
            }
            seg = seg.slice(self.covered - start..end - start);
            start = self.covered;
        }
        // 2. The buffered predecessor may reach into this segment.
        if let Some((&key, prev)) = self.segs.range(..start as u32).next_back() {
            let prev_end = key as usize + prev.len();
            if prev_end > start {
                if prev_end >= end {
                    return Some(seg);
                }
                seg = seg.slice(prev_end - start..end - start);
                start = prev_end;
            }
        }
        // 3. The buffered successor may start inside this segment.
        if let Some((&key, _)) = self.segs.range(start as u32..).next() {
            if (key as usize) < end {
                end = key as usize;
                seg = seg.slice(0..end - start);
            }
        }
        if start == self.covered {
            let added = seg.len();
            self.covered += added;
            self.seg_bytes += added;
            self.segs.insert(start as u32, seg);
            while let Some(s) = self.segs.get(&(self.covered as u32)) {
                if s.is_empty() {
                    break;
                }
                self.covered += s.len();
                self.pending -= 1;
            }
            None
        } else if start < end {
            // Vacant by construction: a buffered segment at exactly
            // `start` would have ended the segment there (step 3).
            self.seg_bytes += seg.len();
            self.segs.insert(start as u32, seg);
            self.pending += 1;
            None
        } else {
            Some(seg)
        }
    }

    pub(in crate::client::session) fn complete(&self) -> bool {
        self.header.is_some()
            && self.total.is_some_and(|total| self.covered >= total)
    }

    /// Coverage bitmap for per-step repair (AsmReport): bit i
    /// set iff the full REPAIR_STEP_BYTES step i is held. Segments
    /// are offset-ordered (BTreeMap); merged intervals are walked
    /// once and each interval contributes its fully-contained
    /// steps. The 64 steps cover the whole 1 MiB unit exactly; only
    /// bytes past the unit (a request is the unit plus its header)
    /// have no bit and are never reported covered (the client
    /// re-sends them; correctness unaffected).
    pub(in crate::client::session) fn coverage_bitmap(&self) -> u64 {
        const UNIT: u64 = REPAIR_STEP_BYTES as u64;
        fn units_in(start: u64, end: u64) -> u64 {
            if end <= start {
                return 0;
            }
            let first = start.div_ceil(UNIT);
            let past_last = (end / UNIT).min(64);
            let mut bitmap = 0u64;
            let mut i = first;
            while i < past_last {
                bitmap |= 1u64 << i;
                i += 1;
            }
            bitmap
        }
        let mut bitmap = 0u64;
        let mut cur: Option<(u64, u64)> = None;
        for (off, seg) in &self.segs {
            let s = *off as u64;
            let e = s + seg.len() as u64;
            match cur {
                Some((cs, ce)) if s <= ce => cur = Some((cs, ce.max(e))),
                Some((cs, ce)) => {
                    bitmap |= units_in(cs, ce);
                    cur = Some((s, e));
                }
                None => cur = Some((s, e)),
            }
        }
        if let Some((cs, ce)) = cur {
            bitmap |= units_in(cs, ce);
        }
        bitmap
    }

    /// REVIEW.md R25 (request side): whether a duplicate fragment's
    /// coverage answer may leave now. An UNCHANGED bitmap -- the same
    /// coverage the last answer carried -- is held back until a
    /// doubling interval from the last answer has passed (capped by
    /// the PTO ceiling): answering every duplicate feeds the client's
    /// re-send loop under depth. A CHANGED coverage (new fragments
    /// arrived) answers at once, so the client's narrow step repair
    /// keeps its C3 promptness (REVIEW.md R2). The probe's liveness
    /// refresh has already run: an answer held back here still counts
    /// as the probe being heard.
    pub(in crate::client::session) fn asm_answer_due(&mut self, bitmap: u64, now_ms: u64) -> bool {
        let window = crate::config::repair_report_interval_ms(self.asm_shift);
        let repeat = self.last_asm_bitmap == Some(bitmap);
        if repeat && now_ms.saturating_sub(self.last_asm_ms) < window {
            self.asm_shift = self
                .asm_shift
                .saturating_add(1)
                .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT);
            return false;
        }
        self.last_asm_ms = now_ms;
        self.last_asm_bitmap = Some(bitmap);
        self.asm_shift = if repeat {
            self.asm_shift
                .saturating_add(1)
                .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT)
        } else {
            0
        };
        true
    }
}

impl<B: Bearer> Session<B> {
    /// First fragment of a fragmented streamed request (FIRST
    /// without LAST): open an assembly keyed by (peer, request id).
    /// The request header rides this fragment; its `length` is the
    /// total payload size the assembly must reach -- past the unit
    /// bound the request is refused whole (CODE_TOO_LARGE).
    #[allow(clippy::too_many_arguments)] // extracted header values + handle
    pub(in crate::client::session) fn assembly_first(
        &mut self,
        header: RequestHeader,
        header_wire: [u8; REQUEST_HEADER_LEN],
        total: usize,
        payload_len: usize,
        source: &B::Peer,
        now_ms: u64,
        events: &mut Vec<Event>,
        owned: Option<crate::bearer::OwnedRecv>,
        copied: Option<bytes::Bytes>,
    ) -> Option<crate::bearer::OwnedRecv> {
        let request_id = header.request_id;
        let key = (source.clone(), request_id);
        // Fill in (or create) the assembly: continuations may have
        // beaten this fragment here (reordering), their segments
        // already buffered by offset.
        // C9 (r2 wedge, REVIEW.md R2): a headerless assembly reports
        // its header step missing. When a first fragment only FILLS
        // IN a headerless placeholder -- continuations beat it here,
        // so the first fragment was lost and this is a probe or
        // re-send -- the assembly answers the coverage bitmap at
        // once, whether or not the dedup table knows the id, with
        // step 0 (offset 0) explicitly NOT held: the client re-sends
        // its FIRST fragment, the only datagram that carries the
        // request header, without which no continuation-only repair
        // can ever complete. A fresh in-order first fragment is no
        // repair and answers nothing (a probe whose fresh assembly
        // rides a known id -- an expired assembly's slot -- still
        // gets the plain bitmap, C2); a request the fill-in completes
        // executes below; a headed assembly's duplicate probe still
        // reports its true coverage, all-set once the request is
        // fully held.
        let placeholder = self.assembling.contains_key(&key);
        if !placeholder {
            self.enforce_assembly_cap(source, now_ms, events);
        }
        // The dedup discriminator, read before the assembly entry
        // borrows the map (peer_key_cached mutates its cache).
        let pk = self.peer_key_cached(source);
        let known_id = self.dedup.seen(pk, request_id);
        let mut inserted = false;
        let mut added = 0usize;
        let (complete, oversize, dup_bitmap, owned_back) = {
            let a = self.assembling.entry(key.clone()).or_insert_with(|| {
                inserted = true;
                RequestAssembly::new(now_ms)
            });
            if inserted {
                let st = self.peers.entry(key.0.clone()).or_default();
                st.assembling += 1;
                st.assembly_rids.insert(key.1);
            }
            if a.header.is_some() {
                // Duplicate first fragment: a repair probe (or a
                // retransmit of work already held). Keep the
                // original header, but answer with coverage so
                // the client re-sends only missing units. C10
                // (REVIEW.md R2): the probe is liveness -- it
                // refreshes the assembly's silence timer too, not
                // only a fresh fragment does.
                a.last_seen_ms = now_ms;
                (false, false, Some(a.coverage_bitmap()), owned)
            } else {
                let body_len = payload_len.saturating_sub(REQUEST_HEADER_LEN);
                if body_len > total {
                    (false, true, None, owned)
                } else {
                    a.header_wire = Some(header_wire.to_vec());
                    a.total = Some(total);
                    a.header = Some(header);
                    let (seg, owned_back) =
                        assembly_seg(owned, payload_len, REQUEST_HEADER_LEN, copied);
                    let before = a.seg_bytes;
                    let _ = a.insert_segment(0, seg);
                    added = a.seg_bytes.saturating_sub(before);
                    if added > 0 {
                        let st = self.peers.entry(key.0.clone()).or_default();
                        st.assembly_bytes = st.assembly_bytes.saturating_add(added);
                    }
                    a.last_seen_ms = now_ms;
                    let bitmap = if a.complete() {
                        None
                    } else if placeholder {
                        Some(a.coverage_bitmap() & !1)
                    } else {
                        known_id.then(|| a.coverage_bitmap())
                    };
                    (
                        a.complete(),
                        a.seg_bytes > total || a.pending > 4096,
                        bitmap,
                        owned_back,
                    )
                }
            }
        };
        if let Some(bitmap) = dup_bitmap {
            // REVIEW.md R25 (request side): the assembly owns the
            // answer's backoff state. It is alive here -- the duplicate
            // probe just found it, and nothing between the match above
            // and this point removes an assembly.
            let send = self
                .assembling
                .get_mut(&key)
                .is_some_and(|a| a.asm_answer_due(bitmap, now_ms));
            if send {
                self.send_asm_report(source, request_id, bitmap);
            }
            return owned_back;
        }
        if oversize {
            self.assembling_remove(&key);
            self.malformed += 1;
            return owned_back;
        }
        if complete {
            self.assembly_complete(source.clone(), request_id, now_ms, events);
        } else if added > 0 || inserted {
            self.enforce_assembly_cap(source, now_ms, events);
        }
        owned_back
    }

    /// Continuation fragment: payload is [request id u64][chunk];
    /// `offset` is the chunk's body offset. In-order chunks append
    /// straight to the contiguous prefix; out-of-order ones wait in
    /// the offset map. Completion feeds the normal gate/process
    /// path with the synthesized payload.
    #[allow(clippy::too_many_arguments)] // extracted header values + handle
    pub(in crate::client::session) fn assembly_continuation(
        &mut self,
        offset: u32,
        rid: u64,
        payload_len: usize,
        source: &B::Peer,
        now_ms: u64,
        events: &mut Vec<Event>,
        owned: Option<crate::bearer::OwnedRecv>,
        copied: Option<bytes::Bytes>,
    ) -> Option<crate::bearer::OwnedRecv> {
        let key = (source.clone(), rid);
        // Create a headerless placeholder if the first fragment has
        // not landed yet (reordering): its segments wait by offset
        // until the header fragment fills the assembly in. The
        // pending-segment count is capped so a flood of tiny
        // fragments cannot grow the map without bound.
        // The assembly's interim bound (before the header names the
        // total): one unit's bytes at this peer's negotiated frame
        // size. Computed before the assembly entry borrows the map.
        let interim_unit_limit = self.link_for(source).unit_bytes();
        let seg_len = payload_len.saturating_sub(8);
        let limit = self
            .assembling
            .get(&key)
            .and_then(|a| a.total)
            .unwrap_or(interim_unit_limit);
        if (offset as usize).saturating_add(seg_len) > limit {
            self.assembling_remove(&key);
            self.malformed += 1;
            return owned;
        }
        let mut inserted = false;
        let (complete, oversize, added, owned_back) = {
            let a = self.assembling.entry(key.clone()).or_insert_with(|| {
                inserted = true;
                RequestAssembly::new(now_ms)
            });
            if inserted {
                let st = self.peers.entry(key.0.clone()).or_default();
                st.assembling += 1;
                st.assembly_rids.insert(key.1);
            }
            let (seg, owned_back) = assembly_seg(owned, payload_len, 8, copied);
            let before = a.seg_bytes;
            let _ = a.insert_segment(offset, seg);
            let added = a.seg_bytes.saturating_sub(before);
            if added > 0 {
                let st = self.peers.entry(key.0.clone()).or_default();
                st.assembly_bytes = st.assembly_bytes.saturating_add(added);
            }
            a.last_seen_ms = now_ms;
            // The assembly's interim bound (before the header names
            // the total): one unit's bytes at this peer's negotiated
            // frame size.
            let limit = a.total.unwrap_or(interim_unit_limit);
            (
                a.complete(),
                a.seg_bytes > limit || a.pending > 4096,
                added,
                owned_back,
            )
        };
        if oversize {
            self.assembling_remove(&key);
            self.malformed += 1;
            return owned_back;
        }
        // NOTE: no coverage report for duplicate CONTINUATIONS.
        // Reports ride only duplicate FIRST fragments (the repair
        // probe): answering every duplicate fragments under
        // spurious-retransmit load (PTO < saturated latency)
        // multiplies traffic -- probe + report per duplicate --
        // into a self-sustaining loss livelock. A bitmap-guided
        // resend that duplicates a held fragment is dropped
        // silently here; the assembly still completes from the
        // fragments it holds.
        if complete {
            self.assembly_complete(source.clone(), rid, now_ms, events);
        } else if added > 0 {
            self.enforce_assembly_cap(source, now_ms, events);
        }
        owned_back
    }

    /// Expire one assembly now: free its buffers and admit-skip
    /// its seq (the expiry error is recorded and parked
    /// successors drain past the gap). Shared by the poll-round
    /// sweep and the per-peer assembly-byte admission cap.
    pub(in crate::client::session) fn expire_assembly(
        &mut self,
        key: &(B::Peer, u64),
        now_ms: u64,
        events: &mut Vec<Event>,
    ) {
        // The fatal 4086 is recorded only when the request's own
        // absolute deadline has passed -- the same rule the RPC
        // in-flight table applies (dispatch.rs `InFlightTable`,
        // regression b7_deadline_is_absolute_on_the_wire: deadline
        // 0 never expires). The r2 wedge case: the assembly expires
        // on the 1 s silence clock while its client is still
        // repairing it (PTO probe in flight, the request's deadline
        // far ahead); recording the fatal there answered every
        // later probe/RESEND of that id with a failure no live
        // request deserved. A headerless placeholder (first
        // fragment lost) carries no deadline on record and never
        // records a fatal either.
        let header_deadline = self
            .assembling
            .get(key)
            .and_then(|a| a.header.as_ref())
            .map(|h| h.deadline_ms)
            .unwrap_or(0);
        let deadline_passed = header_deadline != 0 && now_ms >= header_deadline;
        self.assembling_remove(key);
        let peer = self.peer_key_cached(&key.0);
        let rid = key.1;
        if deadline_passed {
            if !matches!(
                self.dedup.window_decide(peer, rid, 0, now_ms),
                crate::rpc::dispatch::WindowGate::TooFar
            ) {
                self.dedup.admit(peer, rid);
                self.dedup.record_or_replay(
                    peer,
                    rid,
                    Reply::err(
                        CODE_ID_EXPIRED,
                        "request expired before assembly completed",
                    ),
                    header_deadline,
                );
                self.window_advance(peer, (rid >> 32) as u32, now_ms, events);
            }
        } else {
            // Still repairing (r2 + R16): admit the seq so the dedup
            // table holds (peer, id) -- a probe's fresh assembly
            // answers the coverage bitmap (see `assembly_first`) --
            // and MARK it repairing: the window base parks at it
            // until the repair lands or the give-up bound passes.
            // (R16: the old plain `admit` let the next completion's
            // window_advance walk the base OVER the live request;
            // every later probe/re-send of it then died TooOld
            // -- CODE_ID_EXPIRED -- before the request's own
            // deadline.) The base moves when the re-send completes
            // (the record fns clear the mark, gate_and_process's
            // window_advance drains parked successors) or when the
            // session's expiry sweep converts the expired repair to
            // the fatal (`take_expired_repairing`) -- nothing parks
            // forever.
            self.dedup.mark_repairing(peer, rid, header_deadline, now_ms);
        }
    }

    /// Per-peer assembly byte cap (`Limits::assembly_bytes_per_peer`):
    /// while the peer's held assembly bytes exceed the cap, expire
    /// its oldest assembly. Called only at new-assembly admission,
    /// so the scan cost is per assembly, not per fragment.
    /// 0 = unlimited.
    pub(in crate::client::session) fn enforce_assembly_cap(
        &mut self,
        source: &B::Peer,
        now_ms: u64,
        events: &mut Vec<Event>,
    ) {
        let cap = self.limits.assembly_bytes_per_peer;
        if cap == 0 {
            return;
        }
        loop {
            let oldest = {
                let Some(st) = self.peers.get(source) else {
                    return;
                };
                if st.assembly_bytes <= cap {
                    return;
                }
                let mut oldest: Option<(u64, u64)> = None;
                for &rid in &st.assembly_rids {
                    if let Some(a) = self.assembling.get(&(source.clone(), rid)) {
                        if oldest.is_none_or(|(_, t)| a.first_seen_ms < t) {
                            oldest = Some((rid, a.first_seen_ms));
                        }
                    }
                }
                oldest
            };
            match oldest {
                Some((rid, _)) => self.expire_assembly(&(source.clone(), rid), now_ms, events),
                None => return,
            }
        }
    }

    /// Remove an assembly entry, maintaining `PeerState::assembling`
    /// and clearing `evict_empty_at_ms`.
    pub(in crate::client::session) fn assembling_remove(
        &mut self,
        key: &(B::Peer, u64),
    ) -> Option<RequestAssembly> {
        let a = self.assembling.remove(key)?;
        self.evict_empty_at_ms = None;
        if let Some(st) = self.peers.get_mut(&key.0) {
            st.assembling = st.assembling.saturating_sub(1);
            st.assembly_bytes = st.assembly_bytes.saturating_sub(a.seg_bytes);
            st.assembly_rids.remove(&key.1);
        }
        Some(a)
    }

    /// Remove a completed assembly and run it through the gate.
    /// Multi-segment completions either hand the segment `Bytes`
    /// directly to `wants_segments` handlers or join them in offset
    /// order.
    pub(in crate::client::session) fn assembly_complete(
        &mut self,
        source: B::Peer,
        request_id: u64,
        now_ms: u64,
        events: &mut Vec<Event>,
    ) {
        let Some(mut a) = self.assembling_remove(&(source.clone(), request_id)) else {
            return;
        };
        let (Some(header_wire), Some(header)) = (a.header_wire.take(), a.header.take()) else {
            return; // completed without a header cannot happen (complete() requires it)
        };
        // Segmented delivery: a wants_segments handler stages from
        // the segment Bytes directly (no join copy; staging copies
        // segment bytes once, as it would the joined payload).
        if a.segs.len() > 1
            && self.handlers[header.op as usize]
                .as_ref()
                .map(|h| h.wants_segments())
                .unwrap_or(false)
        {
            let seg_bytes: Vec<bytes::Bytes> = std::mem::take(&mut a.segs).into_values().collect();
            self.gate_and_process(&[], &header, source, now_ms, events, Some(&seg_bytes));
            return;
        }
        let declared = a.total.unwrap_or(a.covered);
        let mut payload = Vec::with_capacity(header_wire.len() + declared);
        payload.extend_from_slice(&header_wire);
        let mut remaining = declared;
        for seg in a.segs.values() {
            if remaining == 0 {
                break;
            }
            let take = seg.len().min(remaining);
            payload.extend_from_slice(&seg[..take]);
            remaining -= take;
        }
        self.gate_and_process(&payload, &header, source, now_ms, events, None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r28_insert_segment_ignores_empty_segment() {
        let mut a = RequestAssembly::new(0);
        assert!(a.insert_segment(0, bytes::Bytes::new()).is_some());
        assert_eq!(a.covered, 0);
        assert_eq!(a.pending, 0);
        assert!(a.segs.is_empty());
    }
}
