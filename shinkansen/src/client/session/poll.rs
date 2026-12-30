//! The session poll loop: draining the bearer, expiring idle/dead
//! server state, updating pool watermarks, running the fair pump, and
//! driving client recovery timers.

use super::stream_types::outbox_done;
use super::wire::reply_fields;
use super::{Direction, Session};
use crate::bearer::{Bearer, OwnedRecv};
use crate::config::{
    ASSEMBLY_EXPIRY_GRACE_MS, OUTBOX_DEADLINE_GRACE_MS, OUTBOX_GRACE_MS, OUTBOX_IDLE_MS,
};
use crate::rpc::dispatch::{CODE_ID_EXPIRED, Event, Reply, STATUS_ERROR};

impl<B: Bearer> Session<B> {
    /// Poll the bearer and the in-flight table. Returns the events
    /// produced: completions, timeouts and (server) handled requests.
    pub fn poll(&mut self, now_ms: u64) -> Vec<Event> {
        let mut events = Vec::new();
        self.poll_into(now_ms, &mut events);
        events
    }

    /// Arm the bearer's receive on the owning thread, once, at the
    /// lane hand-off (`Bearer::arm_receive_on_owner`): the arm's
    /// io_uring submit must come from the thread that will serve
    /// the completions, and it must precede the first round this
    /// session polls -- an idle round can otherwise block on the
    /// ring while the socket has no receive armed.
    pub fn arm_receive_on_owner(&mut self) -> std::io::Result<()> {
        self.bearer.arm_receive_on_owner()
    }

    /// Flush queued TX outbox datagrams to the bearer without polling RX.
    ///
    /// Used during graceful shutdown so already-queued replies reach the wire
    /// without draining or processing new incoming requests.
    pub fn flush_tx(&mut self) -> usize {
        self.bearer.deferred_submit(true);
        let pumped = self.flush_outbox();
        self.tx_flushed = pumped as u64;
        self.bearer.deferred_submit(false);
        let _ = self.bearer.submit_tx();
        pumped
    }

    /// Poll one round, appending produced events to the caller's
    /// reused buffer (capacity kept across rounds). Hot drivers
    /// (bench workers, reactor lanes, the typed client) poll at
    /// tens of thousands of rounds per second; a fresh Vec per
    /// round was allocation churn on exactly that path. `poll` is
    /// this with a fresh buffer.
    pub fn poll_into(&mut self, now_ms: u64, events: &mut Vec<Event>) {
        let before = events.len();
        self.in_poll = true;
        // One deferred window for the whole round: every flush's
        // SQEs (owned batches and gathers alike) leave under the
        // flush's closing submit_tx instead of one submit per
        // send_batch call inside the flush loop.
        self.bearer.deferred_submit(true);
        self.rounds += 1;
        // Flush at BOTH boundaries: datagrams queued between polls
        // (outside-poll submits) leave at the start of this round
        // instead of waiting for its end (one phase less of
        // submit-to-wire latency at shallow depth), and the round's
        // own sends leave at the end as before. Empty flushes are
        // free, so the common case pays one emptiness check.
        // The round's pump count (REVIEW.md R8): datagrams the
        // bearer accepted from both boundary flushes. The lane's
        // busy accounting reads it -- a round that only pumped
        // replies (no event, no disk ticket) did send work.
        let mut pumped = self.flush_outbox();
        self.poll_inner(now_ms, events);
        pumped += self.flush_outbox();
        self.tx_flushed = pumped as u64;
        self.bearer.deferred_submit(false);
        let _ = self.bearer.submit_tx();
        self.in_poll = false;
        self.events_emitted += (events.len() - before) as u64;
    }

    /// The body of one poll round. Every send path inside it queues
    /// into `tx_outbox`; the wrapper flushes it as one batch on the
    /// single way out (no early returns: the loop drains the bearer,
    /// then the server pump and the client timers run, and `events`
    /// is returned at the end).
    fn poll_inner(&mut self, now_ms: u64, events: &mut Vec<Event>) {
        // Client handshake pump (protocol.md, section 5): queue a
        // due HELLO before draining, so a first poll both asks
        // and listens within the round.
        self.drive_hello(now_ms);
        let mut buf = std::mem::take(&mut self.recv_buf);
        let server = self.direction == Direction::Server;
        // The grant adjust runs when the round's first arrival
        // names a peer to advertise to; with no arrivals there is
        // nobody to tell (the next arrival triggers it).
        let mut adjust_pending = server;
        loop {
            // Zero-copy bearers hand over ring-owned buffers read in
            // place (released at the end of the iteration via
            // `recycle_owned`); copying bearers fill the reused
            // recv_buf. `payload` borrows only this iteration's
            // datagram either way.
            let mut owned: Option<OwnedRecv> = None;
            let (n, source) = if self.bearer.zero_copy_recv() {
                match self.bearer.poll_recv_owned() {
                    Ok(Some((o, source))) => {
                        let n = o.as_slice().len();
                        owned = Some(o);
                        (n, source)
                    }
                    Ok(None) => break,
                    Err(_) => {
                        self.errors += 1;
                        break;
                    }
                }
            } else {
                match self.bearer.poll_recv(&mut buf) {
                    Ok(Some((n, source))) => (n, source),
                    Ok(None) => break,
                    Err(_) => {
                        self.errors += 1;
                        break;
                    }
                }
            };
            self.received += 1;
            if adjust_pending {
                adjust_pending = false;
                self.adjust_advertised_limit(&source, now_ms);
            }
            // Server-side admission at the door (design.md,
            // N17): a blackholed peer's datagrams are dropped,
            // and every datagram is counted in the peer's
            // one-second window so garbage gets the peer
            // blackholed. Clients have one peer (their server)
            // and no reputation to track.
            if server && !self.admit_datagram(&source, now_ms) {
                if let Some(o) = owned.take() {
                    self.bearer.recycle_owned(o);
                }
                continue;
            }
            let malformed_before = self.malformed;
            self.handled += 1;
            // Zero-copy path: the datagram slice is derived from
            // the owned handle inside handle_datagram (and the
            // handle moves through it for assembly segments);
            // copying path: the reused recv buffer.
            let plain: &[u8] = if owned.is_some() { &[] } else { &buf[..n] };
            owned = self.handle_datagram(plain, source.clone(), now_ms, events, owned);
            if server {
                self.note_datagram(&source, now_ms, self.malformed > malformed_before);
            }
            // Return the ring slot for republication on the
            // bearer's next reap (zero-copy path only; `owned` is
            // None on the copying path).
            if let Some(o) = owned.take() {
                self.bearer.recycle_owned(o);
            }
        }
        self.recv_buf = buf;
        let t0 = self.stage_timing.then(std::time::Instant::now);
        let t1 = t0;
        let mut t2 = t0;

        if self.direction == Direction::Server {
            // Nothing for either class's timers to do (no outboxes,
            // no assemblies, no open streams, nothing in flight): skip
            // the expiry walk, the watermark update and the fair-pump
            // scaffolding entirely. A client with an open stream or
            // an in-flight request still runs its timers below. A
            // PARKED successor (waiting behind a window gap) or a
            // repair under way are state too: their expiry and
            // conversion live in the section below, so neither may
            // take this early return (REVIEW.md R16: a parked
            // successor behind an abandoned repair never drained).
            if self.outbox.is_empty()
                && self.assembling.is_empty()
                && self.receiving.is_empty()
                && self.in_flight.is_empty()
                && self.parked.is_empty()
                && !self.dedup.has_repairing()
                // (R3) Retained dedup entries are state the sweep
                // tends: the deadline prune empties them so a server
                // idling past its clients' deadlines returns to the
                // cheap early return below.
                && self.dedup.is_empty()
            {
                if let Some(t1) = t1 {
                    self.stage_ns[1] += t1.elapsed().as_nanos() as u64;
                }
                let _ = t2;
                return;
            }
            // Drain outboxes whose transfer is over or dead: a
            // request deadline that has PASSED retires the outbox at
            // deadline + the small grace (REVIEW.md R16: a streamed
            // reply is never replayed, so a timed-out client's
            // outbox serves nothing -- it only holds window frames
            // and the peer's stream slot, and holding those 60 s
            // turned a 10 s stall into a 60 s refusal outage); a
            // deadline still ahead is untouched; deadline 0 (the
            // idle rule) stays on the long clock. The pooled frames
            // they hold are released back to the pool, so a dead or
            // silent client cannot
            // drain the byte window for good; the
            // idle rule covers no-deadline streams, which the deadline
            // filter alone would keep forever. Then send whatever the
            // window now holds (a new RPC's backlog, or pacing after a
            // window that was full). Keys are
            // (peer, request id); the work order sorts by id then peer
            // so the round is deterministic.
            // The expiry walks below (outboxes, assemblies, parked,
            // deferred-pending) run at most once per clock tick:
            // lane rounds outpace deadline movement by orders of
            // magnitude (graces are seconds), so a round that cannot
            // expire anything must not walk every tracked entry.
            // The watermark check and the fair pump below still run
            // every round.
            if self.expiry_sweep_ms != now_ms {
                self.expiry_sweep_ms = now_ms;
                self.expiry_sweeps = self.expiry_sweeps.wrapping_add(1);
                let idle_ms = OUTBOX_IDLE_MS;
                // Reusable scratch: the common round expires nothing and
                // must allocate nothing for the scan.
                let mut expired = std::mem::take(&mut self.expired_scratch);
                expired.clear();
                expired.extend(
                    self.outbox
                        .iter()
                        .filter(|(_, o)| match o.deadline_ms {
                            // The idle rule is for outboxes that hold window
                            // credits. One that has not sent yet holds none (its
                            // memory is bounded by peer_max_streams), so it is
                            // never expired by idleness: a stream queued behind a
                            // full window must still go out when the window frees.
                            0 => {
                                o.next_to_send > 0
                                    && now_ms > o.last_activity().saturating_add(idle_ms)
                            }
                            // A deadline that has passed retires at the small
                            // grace (the skew bound, config.rs); while it is
                            // ahead the outbox is a live reply, not garbage.
                            d => now_ms > d.saturating_add(OUTBOX_DEADLINE_GRACE_MS),
                        })
                        .map(|(key, _)| key.clone()),
                );
                for key in &expired {
                    if let Some(mut outbox) = self.outbox.remove(key) {
                        // The frames the outbox still held leave the
                        // peer's held-byte counter with them (design.md, N16); there
                        // is no flow credit.
                        // The pooled frames the outbox holds go back to the
                        // pool (design.md, N16): a dead client's stream must not pin
                        // slots any more than it pins credits.
                        self.release_outbox_frames(&mut outbox);
                    }
                }
                self.expired_scratch = expired;
                // Fragmented-request assemblies expire with their
                // request deadline (+ grace), like outboxes: a client
                // that never completes its fragments loses only its own
                // assemblies.
                if !self.assembling.is_empty() {
                    let mut expired_asm = std::mem::take(&mut self.expired_scratch);
                    expired_asm.clear();
                    for (key, a) in &mut self.assembling {
                        let alive = match &a.header {
                            // Deadline + short grace, or 1s without a
                            // fragment: the assembly's seq is admitted
                            // as failed on expiry (below), so the window
                            // base passes the gap instead of wedging
                            // every parked successor behind it forever.
                            Some(h) => {
                                (h.deadline_ms == 0
                                    || now_ms
                                        <= h.deadline_ms
                                            .saturating_add(ASSEMBLY_EXPIRY_GRACE_MS))
                                    && now_ms
                                        <= a.last_seen_ms
                                            .saturating_add(ASSEMBLY_EXPIRY_GRACE_MS)
                            }
                            // Headerless placeholder (first fragment
                            // lost or reordered behind continuations):
                            // same short grace -- reordering resolves
                            // in milliseconds, and a lost first fragment
                            // must admit-skip on the same clock. C10
                            // (REVIEW.md R2): a probe or re-send is
                            // liveness -- every arriving fragment stamps
                            // `last_seen_ms`, so a placeholder still
                            // receiving repair fragments outlives its
                            // first-seen clock: expiry means the client
                            // stopped trying, not that one repair round
                            // exceeded the grace.
                            None => {
                                now_ms <= a.last_seen_ms.saturating_add(ASSEMBLY_EXPIRY_GRACE_MS)
                            }
                        };
                        if !alive {
                            expired_asm.push(key.clone());
                        }
                    }
                    for key in expired_asm.drain(..) {
                        self.expire_assembly(&key, now_ms, events);
                    }
                    self.expired_scratch = expired_asm;
                }
                // (R16, REVIEW.md R16) Repairing seqs whose give-up
                // instant passed: the client has stopped probing (its own
                // deadline fired, or the no-deadline age bound passed), so
                // the fatal is recorded and the window drains past them --
                // parked successors execute, nothing stays parked forever.
                for (peer, session, seq) in self.dedup.take_expired_repairing(now_ms) {
                    let rid = ((session as u64) << 32) | seq as u64;
                    // (R3) Deadline 0: the give-up bound has consumed the
                    // request's own deadline; the fatal stays until the
                    // budgets or a sweep drop it.
                    self.dedup.record_or_replay(
                        peer,
                        rid,
                        Reply::err(
                            CODE_ID_EXPIRED,
                            "request expired before assembly completed",
                        ),
                        0,
                    );
                    self.window_advance(peer, session, now_ms, events);
                }
                // (REVIEW.md R3) The dedup deadline prune: retained
                // below-base entries whose bound (request deadline + the
                // skew grace) has passed leave here, oldest first. An
                // idling server empties its table this way and returns
                // under the early return above; a busy one also prunes
                // lazily at insert (the record fns call
                // `enforce_budgets`, and the gate re-derives expiry from
                // the request's own deadline, so a late sweep cannot
                // resurrect an answer).
                self.dedup.prune_expired(now_ms);
                if !self.early_grants.is_empty() {
                    self.early_grants
                        .retain(|_, (_, _, ts)| now_ms.saturating_sub(*ts) <= OUTBOX_IDLE_MS);
                }
                // Parked-request expiry: a successor parked behind a
                // gap whose request was lost ENTIRELY (no assembly
                // exists to expire) wedges the window forever --
                // streamed fragments are never retransmitted. When a
                // parked entry passes its deadline (+grace) or ages
                // past the outbox grace, admit-skip the whole gap
                // range base..=seq (true gaps get the expiry error
                // recorded; parked successors in the range just admit
                // and drain normally through window_advance).
                if !self.parked.is_empty() {
                    let mut expired_parked: Vec<(u64, u32, u32)> = Vec::new();
                    for (key, p) in &self.parked {
                        let by_deadline = p.header.deadline_ms != 0
                            && now_ms
                                > p.header
                                    .deadline_ms
                                    .saturating_add(ASSEMBLY_EXPIRY_GRACE_MS);
                        let by_age =
                            now_ms > p.parked_ms.saturating_add(OUTBOX_GRACE_MS);
                        if by_deadline || by_age {
                            expired_parked.push(*key);
                        }
                    }
                    for (peer, session, seq) in expired_parked {
                        self.parked_remove(&(peer, session, seq));
                        let base = self.dedup.window_base(peer, session);
                        let mut s = base;
                        // (R16, REVIEW.md R16) The walk STOPS at a
                        // repairing seq: the base must not pass (or
                        // fatal-record) a request the client is still
                        // repairing -- its probes and re-sends must keep
                        // executing live. The expired successor re-parks
                        // on its next arrival (a fresh ParkedRequest, a
                        // fresh age bound) and drains when the repair
                        // lands or converts at its give-up bound.
                        while s <= seq && !self.dedup.repairing_at(peer, session, s) {
                            let rid = ((session as u64) << 32) | s as u64;
                            self.dedup.admit(peer, rid);
                            if !self.parked.contains_key(&(peer, session, s)) {
                                // (R3) A true gap: no deadline on record
                                // (the parked entry carried its own; the
                                // gap never arrived). Budget-bound.
                                self.dedup.record_or_replay(
                                    peer,
                                    rid,
                                    Reply::err(
                                        CODE_ID_EXPIRED,
                                        "request expired before assembly completed",
                                    ),
                                    0,
                                );
                            }
                            s += 1;
                        }
                        self.window_advance(peer, session, now_ms, events);
                    }
                }
                // Deferred-pending expiry: entries past their deadline
                // (or, deadline-less, past the outbox grace age) are
                // failed with CODE_ID_EXPIRED and recorded, so a handler
                // that never completes cannot pin its (peer, request)
                // slot -- and the peer's pending cap -- forever.
                if !self.pending.is_empty() {
                    let mut expired_pending: Vec<(u64, u64)> = Vec::new();
                    for (key, e) in &self.pending {
                        let dead = if e.deadline_ms != 0 {
                            now_ms > e.deadline_ms
                        } else {
                            now_ms > e.submitted_ms.saturating_add(OUTBOX_GRACE_MS)
                        };
                        if dead {
                            expired_pending.push(*key);
                        }
                    }
                    for key in expired_pending {
                        if let Some(entry) = self.pending_take(&key) {
                            // (R3) The entry's own deadline is the fatal's
                            // retention bound.
                            let reply = self.dedup.record_or_replay(
                                key.0,
                                key.1,
                                Reply::err(
                                    CODE_ID_EXPIRED,
                                    "request expired pending completion",
                                ),
                                entry.deadline_ms,
                            );
                            let (_, _, body) = reply_fields(&reply);
                            self.send_reply(
                                &entry.source,
                                key.1,
                                STATUS_ERROR,
                                CODE_ID_EXPIRED,
                                body.as_ref(),
                            );
                        }
                    }
                }
            } // one expiry sweep per tick at most
            // Pool watermarks (design.md, N16): once per poll, after the expiry
            // drain and before the pump. The watermark protocol (protocol.md, section 8.8) applies here: at the shed level every
            // outbox is ended with an OVERLOADED final unit and its
            // frames are freed; the pump below then runs on whatever
            // survives.
            self.update_watermark();
            if self.watermark_level >= 3 {
                let keys: Vec<(B::Peer, u64)> = self.outbox.keys_cloned();
                for key in keys {
                    if let Some(mut outbox) = self.outbox.remove(&key) {
                        // The error travels as one NEW single-fragment
                        // unit ending the stream, so the client must
                        // grant-admit it: `handle_reply_path` drops
                        // any unit above the client's grant frontier
                        // as malformed, and the client would hang to
                        // deadline. The server's frontier never
                        // exceeds the client's (both grow only from
                        // GRANT frames the client sent), so
                        // min(max_sent + 1, granted) is always
                        // admitted. When the clamp puts the unit at or
                        // below the client's delivered head, the LAST
                        // fragment is the truncation signal and the
                        // client ends the stream there (see the
                        // below-head LAST handling in
                        // `handle_reply_path`). Either way the client
                        // LEARNS the stream errored; a unit past
                        // unsent pieces would stall behind a gap no
                        // repair can fill (the outbox is gone).
                        let max_sent = outbox.index[..outbox.next_to_send]
                            .iter()
                            .map(|(u, _, _)| *u)
                            .max()
                            .unwrap_or(0);
                        let unit = max_sent.saturating_add(1).min(outbox.granted_units().max(1));
                        self.send_unit_overloaded(&outbox.source, key.1, unit);
                        self.release_outbox_frames(&mut outbox);
                        self.shed_streams += 1;
                    }
                }
            }
            // Fair pump (design.md, N18): every outbox gets one
            // turn per pass -- at most one message -- and the passes
            // repeat until a full pass sends nothing. Streams therefore
            // interleave instead of the first key draining the window,
            // and the starting outbox rotates each poll so no stream
            // is always first. The idle clock is NOT stamped here: the
            // idle rule measures time since the last actual send or
            // retransmit (a poll walk is not activity -- stamping it
            // would let a dead client's outbox live forever under
            // steady polling).
            // Slab walk: build the live slot list once per poll and
            // rotate by the cursor. In-place `take_slot` /
            // `restore_slot` keeps every `OutboxKey` stable across
            // passes with zero `HashMap::insert` churn, and
            // `needs_pump` skips release-waiting outboxes in O(1).
            let mut visit = std::mem::take(&mut self.pump_scratch);
            self.outbox.visit_list(&mut visit);
            if !visit.is_empty() {
                let start = self.pump_cursor % visit.len();
                visit.rotate_left(start);
                self.pump_cursor = self.pump_cursor.wrapping_add(1);
            }
            loop {
                let mut progressed = false;
                for &slot in &visit {
                    if !self.outbox.needs_pump(slot, now_ms) {
                        continue;
                    }
                    let Some((key, mut outbox)) = self.outbox.take_slot(slot) else {
                        continue;
                    };
                    if self.pump_outbox(&key, &mut outbox, now_ms) {
                        progressed = true;
                    }
                    if outbox.push_done && outbox_done(&outbox) {
                        // Done here (frames released via bitmaps
                        // or frontier since the last retire):
                        // remove now instead of lingering in the
                        // slab until expiry, holding a pump slot
                        // every poll. (Push streams excluded:
                        // mid-stream they can momentarily satisfy
                        // outbox_done between producer pushes.)
                        self.release_outbox_frames(&mut outbox);
                        self.outbox.remove_taken(slot, &key);
                    } else {
                        self.outbox.restore_slot(slot, key, outbox);
                    }
                }
                if !progressed {
                    break;
                }
            }
            self.pump_scratch = visit;
        }
        t2 = self.stage_timing.then(std::time::Instant::now);
        if let (Some(t2v), Some(t1v)) = (t2, t1) {
            self.stage_ns[1] += (t2v - t1v).as_nanos() as u64;
        }

        if self.direction == Direction::Client {
            if self.flow.needs_retransmit() {
                self.retransmit_requests(now_ms);
            }
            // Time-based resend for small RPCs: the packet threshold
            // declares loss only once the ACK frontier has moved past
            // the hole, so a burst of drops that stalls the frontier
            // (a full receive buffer at the server, for example) is
            // invisible to it. A small request silent past its PTO
            // is re-sent anyway: duplicates are safe (the server's
            // dedup table replays the stored reply, and a late
            // duplicate reply is dropped at the client).
            self.resend_stalled_small(now_ms);
        }
        // Unit repair timer (protocol.md, section 8.5): every open stream
        // reports its incomplete head unit (and any known-incomplete
        // later units) once the interval has passed. The map is taken
        // out for the duration (a pointer swap, no allocation: the
        // steady-state poll must stay allocation-free) so the send can
        // borrow the session.
        if self.direction == Direction::Client && !self.receiving.is_empty() {
            let mut receiving = std::mem::take(&mut self.receiving);
            for (request_id, recv) in receiving.iter_mut() {
                self.check_incomplete_units(*request_id, recv, now_ms);
            }
            self.receiving = receiving;
        }
        for entry in self.in_flight.expired(now_ms) {
            // The request is over; release its credit so the window
            // opens. A streaming RPC's receive state is freed with it:
            // late chunks are dropped like any late reply. The
            // per-unit fragment map (protocol.md, section 8.5) goes back to the session's
            // scratch (only one stream can own it: it is taken on
            // submit and returned here or on completion).
            self.flow.retire_send(entry.packet_number);
            if entry.op.is_small() {
                // The slot frees on expiry as on completion: a parked
                // submit must not wait on a request that will never
                // complete (design.md, N24).
                self.small_in_flight = self.small_in_flight.saturating_sub(1);
            }
            if let Some(mut recv) = self.receiving.remove(&entry.request_id) {
                let mut units = std::mem::take(&mut recv.units);
                units.clear();
                self.units_scratch = units;
            }
            events.push(Event::TimedOut { request_id: entry.request_id });
        }
        if let Some(t2) = t2 {
            self.stage_ns[2] += t2.elapsed().as_nanos() as u64;
        }
    }
}
