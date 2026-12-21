//! The server's request path: admission at the door (per-peer
//! tracking, the blackhole), then
//! `handle_datagram`'s frame-type dispatch. All methods on `Session`.

use super::{Direction, MAX_EVICTED_PEERS, Session, peer_key};
use super::recovery::RetransmitRequest;
use crate::bearer::Bearer;
use super::{LIMIT_REPEAT_MS, PEER_BLACKHOLE_MS, PEER_MALFORMED_MIN_PER_S, PEER_MALFORMED_PCT};
use crate::rpc::{codec::decode_body, header::{Header, HEADER_LEN}, wire::decode_datagram, Event};
use crate::rpc::frame::{Frame, FRAME_TYPE_ACK, FRAME_TYPE_ASM_REPORT, FRAME_TYPE_DATA, FRAME_TYPE_GOODBYE, FRAME_TYPE_GRANT, FRAME_TYPE_HELLO, FRAME_TYPE_HELLO_ACK, FRAME_TYPE_LIMIT, FRAME_TYPE_REPORT, FRAME_TYPE_RESEND};
#[cfg(feature = "fiber")]
use reactor_core::trace;
#[cfg(feature = "fiber")]
use reactor_core::trace::Ev;

impl<B: Bearer> Session<B> {
    /// Admit a datagram from `source`, evicting an idle unreferenced peer
    /// via amortized O(1) CLOCK (second-chance) if `max_tracked_peers` is
    /// reached so the table stays bounded.
    pub(crate) fn admit_datagram(&mut self, source: &B::Peer, now_ms: u64) -> bool {
        if !self.peers.contains_key(source) && self.peers.len() >= self.limits.max_tracked_peers
        {
            if self.evict_empty_at_ms == Some(now_ms) {
                self.dropped += 1;
                return false;
            }
            if self.peer_ring.len() != self.peers.len() {
                self.peer_ring.clear();
                self.peer_ring.extend(self.peers.keys().cloned());
                self.peer_clock_hand = 0;
            }
            // CLOCK (second-chance) sweep: find an idle peer (no frames, no
            // pending, no outbox, no assembling, no blackhole) with
            // `referenced == false`. Idle peers with `referenced == true`
            // get one second chance (bit cleared). At most 2 passes.
            let len = self.peer_ring.len();
            let mut evicted_idx: Option<usize> = None;
            for _ in 0..len.saturating_mul(2) {
                if self.peer_clock_hand >= len {
                    self.peer_clock_hand = 0;
                }
                let idx = self.peer_clock_hand;
                let p = &self.peer_ring[idx];
                let evict = match self.peers.get_mut(p) {
                    None => true,
                    Some(st) => {
                        let idle = now_ms >= st.blackhole_until_ms
                            && st.bulk_bytes == 0
                            && st.pending == 0
                            && self.outbox.peer_count(p) == 0
                            && st.assembling == 0
                            && st.parked_count == 0;
                        if !idle {
                            false
                        } else if st.referenced {
                            st.referenced = false;
                            false
                        } else {
                            true
                        }
                    }
                };
                if evict {
                    evicted_idx = Some(idx);
                    break;
                }
                self.peer_clock_hand += 1;
                if self.peer_clock_hand >= len {
                    self.peer_clock_hand = 0;
                }
            }
            match evicted_idx {
                Some(idx) => {
                    let p = self.peer_ring.swap_remove(idx);
                    let removed = self.peers.remove(&p).is_some();
                    if self.peer_clock_hand >= self.peer_ring.len() {
                        self.peer_clock_hand = 0;
                    }
                    if removed {
                        self.record_evicted_peer(peer_key(&p));
                    }
                }
                None => {
                    self.evict_empty_at_ms = Some(now_ms);
                    self.dropped += 1;
                    return false;
                }
            }
        }
        let mut inserted = false;
        let st = self.peers.entry(source.clone()).or_insert_with(|| {
            inserted = true;
            PeerState {
                window_start_ms: now_ms,
                referenced: true,
                ..PeerState::default()
            }
        });
        if inserted {
            self.peer_ring.push(source.clone());
        }
        st.last_seen_ms = now_ms;
        st.referenced = true;
        if now_ms < st.blackhole_until_ms {
            self.dropped += 1;
            return false;
        }
        true
    }

    /// Account one handled datagram from `source` after the fact:
    /// the window's counts, and the blackhole when the peer's garbage
    /// crosses a threshold.
    pub(crate) fn note_datagram(&mut self, source: &B::Peer, now_ms: u64, malformed: bool) {
        let Some(st) = self.peers.get_mut(source) else {
            return;
        };
        if now_ms.saturating_sub(st.window_start_ms) >= PEER_WINDOW_MS {
            // A clean window earns the base penalty back.
            if st.malformed_in_window == 0 {
                st.penalty_ms = PEER_BLACKHOLE_MS;
            }
            st.window_start_ms = now_ms;
            st.received_in_window = 0;
            st.malformed_in_window = 0;
        }
        st.received_in_window += 1;
        if malformed {
            st.malformed_in_window += 1;
        }
        let over_count = st.malformed_in_window >= PEER_MALFORMED_MIN_PER_S;
        let over_pct = st.received_in_window >= PEER_PCT_MIN_SAMPLE
            && st.malformed_in_window * 100 > st.received_in_window * PEER_MALFORMED_PCT;
        if over_count || over_pct {
            if st.penalty_ms == 0 {
                st.penalty_ms = PEER_BLACKHOLE_MS;
            }
            st.blackhole_until_ms = now_ms.saturating_add(st.penalty_ms);
            st.penalty_ms = (st.penalty_ms * 2).min(BLACKHOLE_MAX_MS);
            // The window that triggered is closed.
            st.window_start_ms = now_ms;
            st.received_in_window = 0;
            st.malformed_in_window = 0;
        }
    }

    /// Whether `peer` is blackholed at `now_ms` (server side).
    pub fn is_blackholed(&self, peer: &B::Peer, now_ms: u64) -> bool {
        self.peers
            .get(peer)
            .is_some_and(|st| now_ms < st.blackhole_until_ms)
    }

    /// Datagrams dropped at the door: blackholed peers, or a full
    /// peer table (server side).
    pub fn dropped(&self) -> usize {
        self.dropped
    }

    /// How many peers the server tracks state for.
    pub fn tracked_peers(&self) -> usize {
        self.peers.len()
    }

    /// Record an evicted or disconnected peer key, bounded by
    /// `MAX_EVICTED_PEERS` so an undrained session cannot grow unboundedly.
    #[inline]
    pub(crate) fn record_evicted_peer(&mut self, key: u64) {
        if self.evicted_peers.len() >= MAX_EVICTED_PEERS {
            return;
        }
        self.evicted_peers.push(key);
    }

    /// Drain peer keys evicted from the peer table (via CLOCK admission)
    /// or disconnected via `Frame::Goodbye` into `out`.
    ///
    /// Clears `out` before appending; zero-alloc when empty.
    pub fn drain_evicted_peers_into(&mut self, out: &mut Vec<u64>) {
        out.clear();
        if !self.evicted_peers.is_empty() {
            out.extend(self.evicted_peers.drain(..));
        }
    }

    /// Server-side `Frame::Goodbye` handler: remove an idle peer entry
    /// (or reset session state if work is still in flight) and queue its
    /// `peer_key` for caller-side resource eviction.
    pub(super) fn handle_goodbye(&mut self, body: &[u8], source: B::Peer, now_ms: u64) {
        if decode_body(FRAME_TYPE_GOODBYE, body).is_none() {
            self.malformed += 1;
            return;
        }
        let Some(st) = self.peers.get(&source) else {
            return;
        };
        if now_ms < st.blackhole_until_ms {
            return;
        }
        let idle = st.bulk_bytes == 0
            && st.pending == 0
            && self.outbox.peer_count(&source) == 0
            && st.assembling == 0
            && st.parked_count == 0;
        if idle {
            self.peers.remove(&source);
            if let Some(pos) = self.peer_ring.iter().position(|p| p == &source) {
                self.peer_ring.swap_remove(pos);
                if self.peer_clock_hand >= self.peer_ring.len() {
                    self.peer_clock_hand = 0;
                }
            }
            self.evict_empty_at_ms = None;
            self.record_evicted_peer(peer_key(&source));
        } else if let Some(st) = self.peers.get_mut(&source) {
            st.session = 0;
            st.frame_bytes = 0;
            st.referenced = false;
            self.record_evicted_peer(peer_key(&source));
        }
    }



    pub(crate) fn handle_datagram(
        &mut self,
        plain: &[u8],
        source: B::Peer,
        now_ms: u64,
        events: &mut Vec<Event>,
        owned: Option<crate::bearer::OwnedRecv>,
    ) -> Option<crate::bearer::OwnedRecv> {
        let datagram: &[u8] = owned.as_ref().map(|o| o.as_slice()).unwrap_or(plain);
        let Some((header, body)) = decode_datagram(datagram) else {
            // Magic + CRC valid but another wire version (a v1 peer
            // against wire v2, REVIEW.md R1 step 2) on a handshake
            // frame for this direction: fail the handshake terminally
            // and exactly once (`note_version_mismatch`). Everything
            // else stays malformed.
            let handshake_frame = datagram.len() > 5
                && match self.direction {
                    Direction::Client => datagram[5] == FRAME_TYPE_HELLO_ACK,
                    Direction::Server => datagram[5] == FRAME_TYPE_HELLO,
                };
            if handshake_frame
                && datagram.len() >= HEADER_LEN
                && Header::is_other_version(&datagram[..HEADER_LEN])
            {
                self.note_version_mismatch(&source, events);
            } else {
                self.malformed += 1;
            }
            return owned;
        };
        // No header-session gate: the session id on the wire is
        // routing information, not admission. Requests scope by
        // the request id's (session, seq) under the sender's peer
        // key; replies scope by full request id; HELLO/HELLO_ACK
        // carry the assignment in their bodies. (The old
        // fixed-id equality check died with constructor-assigned
        // ids: a server Session now serves every sub-session,
        // and a fresh client's only pre-assignment frame is
        // HELLO itself, header session 0.)
        if header.type_ == FRAME_TYPE_ACK {
            // Bulk sends no per-frame ACK any more (protocol.md, section 8.5): the frame
            // is decoded only to validate it. Malformed is counted;
            // a well-formed ACK (latency-class traffic) is ignored.
            if decode_body(FRAME_TYPE_ACK, body).is_none() {
                self.malformed += 1;
            } else {
                self.ignored_acks += 1;
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_HELLO {
            // Server-side: the client opens (or re-offers) its
            // handshake; allocate-or-replay the session id.
            if self.direction == Direction::Server {
                self.handle_hello(body, source, now_ms);
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_HELLO_ACK {
            // Client-side: the server assigned our session id.
            // (Header session here is the assigned id itself --
            // the body is authoritative; see handle_hello_ack.)
            if self.direction == Direction::Client
                && self
                    .destination
                    .as_ref()
                    .is_none_or(|dest| dest == &source)
            {
                self.handle_hello_ack(body, now_ms);
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_GRANT {
            // Server-side: the client grants stream units.
            if self.direction == Direction::Server {
                self.handle_grant(body, source, now_ms);
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_REPORT {
            // Server-side: the client reports an incomplete unit's
            // fragment bitmap (protocol.md, section 8.5).
            if self.direction == Direction::Server {
                self.handle_report(body, source, now_ms);
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_LIMIT {
            // Client-side: the server advertised its outstanding
            // limit (design.md, N24, receiver-owned). Obey; no
            // congestion inference.
            if self.direction == Direction::Client
                && self
                    .destination
                    .as_ref()
                    .is_none_or(|dest| dest == &source)
            {
                self.handle_limit(body);
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_ASM_REPORT {
            // Server -> client: assembly coverage for a fragmented
            // streamed request (per-fragment repair, section 7.4).
            if self.direction == Direction::Client
                && self
                    .destination
                    .as_ref()
                    .is_none_or(|dest| dest == &source)
            {
                self.handle_asm_report(body, now_ms);
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_RESEND {
            // Server-side: the client declares a reply silent past a
            // resend interval and asks for it by request id (RFC 9002
            // section 7 + eRPC's receiver-driven recovery). The
            // dedup table replays the stored reply; no handler runs.
            if self.direction == Direction::Server {
                self.handle_resend(body, source, now_ms);
            }
            return owned;
        }
        if header.type_ == FRAME_TYPE_GOODBYE {
            if self.direction == Direction::Server {
                self.handle_goodbye(body, source, now_ms);
            }
            return owned;
        }
        if header.type_ != FRAME_TYPE_DATA {
            return owned;
        }
        match self.direction {
            Direction::Client => {
                if self.destination.as_ref().is_some_and(|dest| {
                    if header.class == crate::rpc::header::CLASS_BLK {
                        !B::same_peer_host(dest, &source)
                    } else {
                        dest != &source
                    }
                }) {
                    return owned;
                }
                self.handle_reply_path(plain, header.packet_number, now_ms, events, owned)
            }
            Direction::Server => self.handle_request_path(plain, source, now_ms, events, owned),
        }
    }

}

/// The garbage window (ms) and the sample the percentage rule needs.
pub(crate) const PEER_WINDOW_MS: u64 = 1000;
pub(crate) const PEER_PCT_MIN_SAMPLE: u64 = 10_000;

/// The largest blackhole penalty (it doubles per repeat).
pub(crate) const BLACKHOLE_MAX_MS: u64 = 60_000;

/// Per-peer admission and reputation state on a server
/// (design.md, N17).
#[derive(Clone, Debug, Default)]
pub(crate) struct PeerState {
    /// Last datagram arrival (eviction LRU).
    last_seen_ms: u64,
    /// Second-chance reference bit for amortized O(1) CLOCK eviction.
    referenced: bool,
    /// A one-second window of the peer's datagrams.
    window_start_ms: u64,
    received_in_window: u64,
    malformed_in_window: u64,
    /// Datagrams from this peer are dropped until this time; the
    /// penalty doubles per repeat and resets after a clean window.
    blackhole_until_ms: u64,
    penalty_ms: u64,
    /// The outstanding cap last advertised to this peer (server
    /// side, design.md N24): 0 = nothing sent yet. Recomputed per
    /// poll by `adjust_advertised_limit`; a LIMIT goes out when
    /// the value changes and repeats at `LIMIT_REPEAT_MS` while
    /// the cap is below the ceiling (a lost LIMIT must not leave
    /// the client on a stale higher cap).
    pub(super) advertised: usize,
    /// Last LIMIT send time (ms) for the repeat cadence above.
    last_limit_ms: u64,
    /// Live assembly count for this peer (maintained at insert/remove;
    /// full-table eviction checks it O(1)).
    pub(in crate::client::session) assembling: usize,
    /// Total buffered assembly segment bytes for this peer (cap check
    /// returns O(1) when within budget).
    pub(in crate::client::session) assembly_bytes: usize,
    /// Active assembly request IDs for this peer (cap eviction scans
    /// only this peer's entries).
    pub(in crate::client::session) assembly_rids: crate::config::FxHashSet<u64>,
    /// Live parked out-of-order request count and buffered bytes for
    /// this peer (admission checks read these O(1)).
    pub(in crate::client::session) parked_count: usize,
    pub(in crate::client::session) parked_bytes: usize,
    /// Live pending deferred-request count for this peer (maintained at
    /// insert/take; admission cap reads it O(1)).
    pub(in crate::client::session) pending: usize,
    /// Held bulk frame bytes for this peer (the contested ceiling's
    /// counter, maintained wherever `bulk_outstanding_bytes` changes).
    pub(in crate::client::session) bulk_bytes: usize,
    /// The session id this peer was assigned at HELLO (0 = none
    /// yet; raw peers that never HELLO keep 0 and their LIMITs
    /// ride header session 0). Stamped on LIMIT frames so a
    /// mux bearer can route them to the sub-session.
    pub(super) session: u32,
    /// The frame size (bytes) this peer's HELLO negotiated (REVIEW.md
    /// R1): the min of its HELLO offer and this server's own frame
    /// size. 0 = nothing negotiated yet (use the session default).
    /// Per peer because the structures are per peer (`peers` is keyed
    /// by peer address, every reply send names its source) and two
    /// clients may sit behind different MTUs; the server chunks each
    /// peer's replies at that peer's frame size.
    pub(super) frame_bytes: usize,
    /// Whether this peer's version mismatch (a v1 HELLO, wire v2
    /// being the break) was already reported as one
    /// `Event::HandshakeFailed { VersionMismatch }`. Latched per
    /// peer: the handshake can never complete, so the failure is
    /// reported once and later v1 HELLOs from the same peer count as
    /// malformed, not as new failures (REVIEW.md R1 step 2).
    pub(super) version_mismatch_reported: bool,
}

impl<B: Bearer> Session<B> {
/// The N24 advertised-limit policy (design.md, N24):
    /// dynamic-threshold sharing of the dedup window pool,
    /// recomputed for this peer from live occupancy:
    ///
    ///   cap(peer) = occupied(peer)
    ///             + max(allowance, ceiling - occupied_total)
    ///
    /// clamped to the ceiling. Fair under contention (every peer
    /// keeps its occupancy plus the allowance floor), burstable
    /// when idle (a lone active peer sees the whole free pool).
    /// No per-peer balance state: occupancy is read straight from
    /// the dedup table, so there is nothing to drift. Sent only
    /// on change.
    pub(super) fn adjust_advertised_limit(&mut self, peer: &B::Peer, now_ms: u64) {
        let ceiling = self.limits.max_outstanding_smalls;
        let peer_key = self.peer_key_cached(peer);
        let occupied_peer = self.dedup.occupied_for(peer_key);
        let free = ceiling.saturating_sub(self.dedup.occupied());
        let base_cap = (occupied_peer + self.allowance().max(free))
            .min(ceiling)
            .max(1);
        let cap = self.apply_storage_pressure(base_cap, 1);
        // get_mut, never entry: this runs BEFORE the door's
        // admission bound (admit_datagram), so creating state
        // here would track peers past max_tracked_peers. An
        // untracked peer is admitted by the door below and gets
        // its first LIMIT on the next poll's adjust.
        let due = match self.peers.get_mut(peer) {
            Some(st) => {
                let changed = st.advertised != cap;
                st.advertised = cap;
                let due = changed
                    || (cap < ceiling
                        && now_ms >= st.last_limit_ms.saturating_add(LIMIT_REPEAT_MS));
                if due {
                    st.last_limit_ms = now_ms;
                }
                due
            }
            None => return,
        };
        if due {
            self.send_limit(peer, cap as u64);
        }
    }

    /// Ship one LIMIT frame (the advertised outstanding limit, N24),
    /// header-scoped to the peer's assigned session (0 for a peer
    /// that never HELLOed) so a demuxing client can route it.
    pub(super) fn send_limit(&mut self, destination: &B::Peer, max_outstanding_smalls: u64) {
        let session_id = self
            .peers
            .get(destination)
            .map(|st| st.session as u64)
            .unwrap_or(0);
        self.send_control_as(
            &Frame::Limit {
                max_outstanding_smalls,
            },
            FRAME_TYPE_LIMIT,
            destination,
            session_id,
        );
    }

    /// Client-side: assembly coverage report for a fragmented
    /// streamed request (per-step repair): remember which
    /// REPAIR_STEP_BYTES steps the server assembly already holds;
    /// the retransmit path re-sends only the rest.
    ///
    /// The report is also progress evidence, so it acts at once
    /// (REVIEW.md R2 C3): the missing steps are derived from the
    /// bitmap here and re-sent immediately through
    /// `retransmit_entry` -- the same derivation the PTO path
    /// (`resend_stalled_small`) uses -- instead of waiting for the
    /// next PTO fire to act on it. A report proves the server is
    /// alive and the request is progressing, so the PTO backoff
    /// resets with it (`rtt.on_ack()`: it clears the doubling
    /// shift only -- no RTT sample is taken, so the estimator is
    /// not polluted). The PTO path stays as the fallback for a
    /// report that never arrives.
    pub(super) fn handle_asm_report(&mut self, body: &[u8], now_ms: u64) {
        let Some((frame, _)) = decode_body(FRAME_TYPE_ASM_REPORT, body) else {
            self.malformed += 1;
            return;
        };
        if let Frame::AsmReport { request_id, bitmap } = frame {
            let mut snapshot: Option<RetransmitRequest> = None;
            let mut settled = false;
            let mut progressed = false;
            // REVIEW.md R25 (request side): an UNCHANGED bitmap -- the
            // same coverage as the entry's previous report -- re-sends
            // only after a doubling interval from the last report-driven
            // re-send, capped by the PTO ceiling; a CHANGED bitmap (the
            // first report, or newly missing steps -- the assembly may
            // have been recreated headerless) re-sends at once: C3's
            // rule stays (REVIEW.md R2).
            let mut changed = false;
            let mut suppressed = false;
            if let Some(entry) = self.in_flight.get_mut(request_id) {
                // C10 (REVIEW.md R2): real progress is a report with
                // more held steps than the previous report for this
                // entry; the first report counts (the entry had
                // none). The backoff reset below fires only then --
                // an unchanged report must not keep the probe loop
                // at base rate.
                progressed = entry
                    .asm_prev_bitmap
                    .is_none_or(|prev| bitmap.count_ones() > prev.count_ones());
                changed = entry.asm_prev_bitmap.is_none_or(|prev| bitmap != prev);
                entry.asm_prev_bitmap = Some(bitmap);
                entry.asm_bitmap = Some(bitmap);
                entry.asm_bitmap_ms = now_ms;
                entry.asm_probes = 0;
                settled = entry.repair_settled(now_ms);
                // A settled entry (fresh, fully covering bitmap) sends
                // nothing anyway -- its repair set is empty (C6) -- so
                // the suppression below applies only to an unchanged
                // report that still asks for bytes.
                if changed || settled {
                    entry.asm_repeat_shift = 0;
                } else {
                    let shift = entry
                        .asm_repeat_shift
                        .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT);
                    let interval = (self.rtt.pto_ms() << shift)
                        .min(crate::transport::rtt::PTO_MAX_US / 1000);
                    suppressed = entry.asm_repeat_ms > 0
                        && now_ms.saturating_sub(entry.asm_repeat_ms) < interval;
                    // REVIEW.md R25: the ladder grows on EVERY repeated
                    // re-ask of the same coverage, honoured or not --
                    // a repeat inside the window is a suppression AND
                    // a rung, so a hammering reporter's interval doubles
                    // whether or not the report drew a re-send.
                    if suppressed {
                        entry.asm_repeat_shift = entry
                            .asm_repeat_shift
                            .saturating_add(1)
                            .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT);
                    }
                }
                if !suppressed {
                    snapshot = Some(RetransmitRequest::of_entry(entry));
                }
            }
            if let Some(request) = snapshot {
                if let Some(destination) = self.destination.clone() {
                    // An entry whose packet is no longer unacked
                    // (already re-sent, or acked between the report's
                    // send and its arrival) returns false: nothing to
                    // do, the repair is under way or done.
                    // C6 (REVIEW.md R2): an empty repair set is not
                    // progress. A fresh all-set bitmap means the server
                    // holds the whole request: the retransmit below
                    // derives an empty set and acts not at all -- so
                    // the PTO backoff must NOT reset here either (the
                    // old reset made the no-op look like progress and
                    // the probe loop never backed off).
                    let _ = self.retransmit_entry(&request, &destination, now_ms);
                    // REVIEW.md R25: this report was acted on (a no-op
                    // repair set counts too -- there was nothing to
                    // re-send), so an unchanged report's next repeat
                    // waits out the doubled interval from here. A
                    // changed report restarts the ladder at the base
                    // PTO interval.
                    if let Some(entry) = self.in_flight.get_mut(request_id) {
                        entry.asm_repeat_ms = now_ms;
                        if !changed {
                            entry.asm_repeat_shift = entry
                                .asm_repeat_shift
                                .saturating_add(1)
                                .min(crate::config::REPAIR_BACKOFF_MAX_SHIFT);
                        }
                    }
                    if !settled && progressed {
                        // Progress evidence (C10): the next stall, if
                        // any, waits out the base interval, not a
                        // doubled one. An unchanged report is not
                        // progress; an all-covered one never counts
                        // at all (C6).
                        self.rtt.on_ack();
                    }
                }
            }
        }
    }

    pub(super) fn handle_limit(&mut self, body: &[u8]) {
        let Some((frame, _)) = decode_body(FRAME_TYPE_LIMIT, body) else {
            self.malformed += 1;
            return;
        };
        let Frame::Limit { max_outstanding_smalls } = frame else {
            return;
        };
        self.advertised_smalls = (max_outstanding_smalls as usize).max(1);
        #[cfg(feature = "fiber")]
        if let Some(t) = &self.trace {
            trace!(t, Ev::Limit, 0, max_outstanding_smalls, 0);
        }
    }
}
