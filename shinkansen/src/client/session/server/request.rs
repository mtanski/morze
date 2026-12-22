use crate::client::session::Session;
use crate::client::session::stream_types::StreamOutbox;
use crate::client::session::wire::{FRAME_FLAG_FIRST, FRAME_FLAG_LAST, reply_fields};
use crate::bearer::Bearer;
use crate::rpc::codec::decode_body;
use crate::rpc::dispatch::{
    CODE_EMPTY_STREAM, CODE_ID_AHEAD, CODE_ID_EXPIRED, CODE_OVERLOADED, CODE_REPAIR_UNAVAILABLE,
    CODE_RESOURCE_EXHAUSTED, CODE_TOO_LARGE, CODE_UNKNOWN_OP, Event, HandlerOutcome,
    Reply, Request, STATUS_ERROR, STATUS_UNKNOWN_OP, StoredReply, WindowGate,
};
use crate::rpc::frame::{Frame, FRAME_TYPE_DATA};
use crate::rpc::request::{RequestHeader, REQUEST_HEADER_LEN};
use crate::rpc::wire::decode_datagram;
use reactor_core::trace;
use reactor_core::trace::Ev;

/// Maximum distance ahead of a request's admission time allowed for a
/// wire `deadline_ms` (R51). Prevents `u64::MAX` from pinning reply
/// outboxes or dedup entries forever.
const MAX_REQUEST_DEADLINE_MS: u64 = 300_000;

/// Maximum number of parked out-of-order requests held per peer (R2).
const MAX_PARKED_PER_PEER: usize = 1024;
/// Maximum buffered bytes of parked out-of-order requests per peer (R2).
const MAX_PARKED_BYTES_PER_PEER: usize = 16 * 1024 * 1024;

fn clamp_request_deadline(header: &mut RequestHeader, now_ms: u64) {
    if header.deadline_ms != 0 {
        let max_abs = now_ms.saturating_add(MAX_REQUEST_DEADLINE_MS);
        if header.deadline_ms > max_abs {
            header.deadline_ms = max_abs;
        }
    }
}

/// A deferred handler completion.
#[derive(Clone, Debug)]
pub(in crate::client::session) struct PendingEntry<P> {
    pub(in crate::client::session) source: P,
    /// Original request deadline (stamped on a deferred stream's
    /// outbox exactly as the synchronous Stream arm stamps it).
    pub(in crate::client::session) deadline_ms: u64,
    /// When the entry was queued (age-expiry clock for
    /// deadline-less requests).
    pub(in crate::client::session) submitted_ms: u64,
    /// Whether the original request carried the IDEMPOTENT flag.
    pub(in crate::client::session) idempotent: bool,
    /// Whether the original request opted into an implicit initial
    /// grant if the server streams its reply.
    pub(in crate::client::session) implicit_grant: bool,
}

/// A request parked behind the dedup window gap (sequential-ids.md):
/// arrived ahead of the base, held unprocessed until the seqs below
/// it fill the contiguous prefix. Keyed in `Session::parked` by
/// (peer, session, seq); `payload` is the full frame payload
/// (header + body), owned because the datagram buffer is recycled
/// every poll round -- `process_request_path` slices the header off
/// it again on drain.
pub(in crate::client::session) struct ParkedRequest<P> {
    source: P,
    pub(in crate::client::session) header: RequestHeader,
    payload: Vec<u8>,
    /// Segmented body when the assembly completed multi-fragment
    /// for a `wants_segments` handler (payload then empty).
    segments: Option<Vec<bytes::Bytes>>,
    /// When this entry parked (expiry sweep clock).
    pub(in crate::client::session) parked_ms: u64,
}

impl<B: Bearer> Session<B> {
    /// Serve a deferred handler completion through the dedup window:
    /// the pending entry is consumed, the reply is recorded (a first
    /// completion stores it, a racing duplicate replays it) and sent
    /// to the request's source, and the window base advances over
    /// the finish, draining any parked successors. Returns whether
    /// the request was known -- false for an unknown (peer, id): the
    /// caller's completion races a deadline or a cancel, and the
    /// answer is dropped. `now_ms`/`events` are the caller's poll
    /// context, forwarded to whatever the drain processes.
    pub fn complete(
        &mut self,
        peer: &B::Peer,
        request_id: u64,
        reply: Reply,
        now_ms: u64,
        events: &mut Vec<Event>,
    ) -> bool {
        let pk = self.peer_key_cached(peer);
        self.complete_by_key(pk, request_id, HandlerOutcome::Reply(reply), now_ms, events)
    }

    /// Insert a pending entry, charging the per-peer count.
    pub(in crate::client::session) fn pending_insert(&mut self, key: (u64, u64), entry: PendingEntry<B::Peer>) {
        if self.pending.insert(key, entry).is_none() {
            *self.pending_per_peer.entry(key.0).or_default() += 1;
        }
    }

    /// Take a pending entry, discharging the per-peer count.
    pub(in crate::client::session) fn pending_take(
        &mut self,
        key: &(u64, u64),
    ) -> Option<PendingEntry<B::Peer>> {
        let entry = self.pending.remove(key)?;
        self.evict_empty_at_ms = None;
        if let Some(c) = self.pending_per_peer.get_mut(&key.0) {
            *c -= 1;
            if *c == 0 {
                self.pending_per_peer.remove(&key.0);
            }
        }
        Some(entry)
    }

    /// `complete` by peer key (the `Request::peer_key` a deferred
    /// handler saw): completions produced off the lane thread
    /// tag only the key and request id, never the peer address.
    /// Same contract as `complete`, plus the outcome may be a
    /// Stream (large deferred replies fragment exactly as the
    /// synchronous Stream arm sends them -- a single oversize
    /// datagram would be refused by the bearer).
    pub fn complete_by_key(
        &mut self,
        peer_key: u64,
        request_id: u64,
        outcome: HandlerOutcome,
        now_ms: u64,
        events: &mut Vec<Event>,
    ) -> bool {
        let Some(entry) = self.pending_take(&(peer_key, request_id)) else {
            return false;
        };
        let pk = peer_key;
        let source = entry.source;
        match outcome {
            HandlerOutcome::Reply(reply) => {
                // Too large for one datagram: send it as a
                // one-message stream. The outbox fragments it at
                // the peer's frame size exactly as a multi-message
                // stream is fragmented, so the client reassembles one
                // unit either way; through `send_reply` it would be
                // one oversize datagram the kernel refuses.
                if self.reply_needs_stream(&source, reply_fields(&reply).2.as_ref().len()) {
                    self.complete_stream(
                        pk,
                        request_id,
                        &source,
                        entry.deadline_ms,
                        vec![reply],
                        now_ms,
                        entry.idempotent,
                        entry.implicit_grant,
                    );
                } else {
                    // By value: the table keeps the copy it needs and
                    // hands back the one to send (first delivery: the
                    // same value, no second clone; replay: the stored
                    // one) -- design.md, N20.
                    let reply = self.dedup.record_or_replay(pk, request_id, reply, entry.deadline_ms);
                    let (status, code, body) = reply_fields(&reply);
                    self.send_reply(&source, request_id, status, code, body.as_ref());
                }
            }
            HandlerOutcome::Stream(messages) => {
                self.complete_stream(
                    pk,
                    request_id,
                    &source,
                    entry.deadline_ms,
                    messages,
                    now_ms,
                    entry.idempotent,
                    entry.implicit_grant,
                );
            }
            HandlerOutcome::StreamPush(_) | HandlerOutcome::Pending => {
                // Builder contract violation (a deferred completion
                // is terminal): refuse like the empty-stream case.
                let reply = Reply::err(CODE_UNKNOWN_OP, "invalid deferred outcome");
                let reply = self.dedup.record_or_replay(pk, request_id, reply, entry.deadline_ms);
                let (_, _, body) = reply_fields(&reply);
                self.send_reply(&source, request_id, STATUS_ERROR, CODE_UNKNOWN_OP, body.as_ref());
            }
        }
        let session_id = (request_id >> 32) as u32;
        self.window_advance(pk, session_id, now_ms, events);
        true
    }

    /// Whether `source` has hit its stream admission cap.
    ///
    /// Actively transferring streams (still sending, waiting for an
    /// initial grant, or still producing pushed batches) are capped
    /// strictly at `peer_max_streams`. When `total >= peer_max_streams`
    /// and `peer_max_streams > 4`, bounded headroom is granted for
    /// already-sent outboxes awaiting only their final release GRANT
    /// so a lost GRANT at full queue depth does not cascade into
    /// transient `too many streams` refusals.
    pub(in crate::client::session) fn peer_stream_cap_reached(&self, source: &B::Peer) -> bool {
        let total = self.outbox.peer_count(source);
        if total < self.limits.peer_max_streams {
            return false;
        }
        let headroom = if self.limits.peer_max_streams <= 4 {
            0
        } else {
            (self.limits.peer_max_streams / 2).max(16)
        };
        if headroom == 0 || total >= self.limits.peer_max_streams + headroom {
            return true;
        }
        self.outbox.peer_active_count(source) >= self.limits.peer_max_streams
    }

    /// Take any early GRANT for `outbox_key`; if none arrived and the
    /// request opted into an implicit grant (small-framed request that
    /// may receive a streamed reply without pre-sending a GRANT), seed
    /// the same initial grant window a streamed submit would have sent.
    pub(in crate::client::session) fn initial_grant_for(
        &mut self,
        outbox_key: &(B::Peer, u64),
        source: &B::Peer,
        implicit_grant: bool,
    ) -> (u32, u32) {
        if let Some((granted, released_to, _)) = self.early_grants.remove(outbox_key) {
            (granted, released_to)
        } else if implicit_grant {
            (
                self.link_for(source)
                    .initial_grant_units(self.limits.grant_bytes_max) as u32,
                0,
            )
        } else {
            (0, 0)
        }
    }

    /// The Stream half of `complete_by_key`: mirrors the
    /// synchronous Stream arm's admission (stream cap, unit bound,
    /// pool watermarks), dedup recording, and outbox creation.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::client::session) fn complete_stream(
        &mut self,
        peer: u64,
        request_id: u64,
        source: &B::Peer,
        deadline_ms: u64,
        messages: Vec<Reply>,
        now_ms: u64,
        idempotent: bool,
        implicit_grant: bool,
    ) {
        let outbox_key = (source.clone(), request_id);
        if idempotent && self.outbox.contains_key(&outbox_key) {
            // An active outbox stream already exists for this idempotent
            // request; keep it instead of double-counting it against
            // `peer_max_streams` or clobbering in-flight progress.
            return;
        }
        let refuse = |this: &mut Self, reply: Reply, status: u8, code: u16, transient: bool| {
            let reply = if idempotent {
                if transient {
                    // Never cache transient refusals for idempotent retries
                    // and never call `record_or_replay` against an existing
                    // `StoredReply::Streamed` marker.
                    reply
                } else {
                    this.dedup.record_idempotent(peer, request_id, reply, deadline_ms)
                }
            } else {
                this.dedup.record_or_replay(peer, request_id, reply, deadline_ms)
            };
            let (_, _, body) = reply_fields(&reply);
            this.send_reply(source, request_id, status, code, body.as_ref());
        };
        if messages.is_empty() {
            refuse(
                self,
                Reply::err(CODE_EMPTY_STREAM, "empty stream"),
                STATUS_ERROR,
                CODE_EMPTY_STREAM,
                false,
            );
            return;
        }
        if self.peer_stream_cap_reached(source) {
            refuse(
                self,
                Reply::err(CODE_RESOURCE_EXHAUSTED, "too many streams"),
                STATUS_ERROR,
                CODE_RESOURCE_EXHAUSTED,
                true,
            );
            return;
        }
        // A body above the unit (`UNIT_BYTES`) is refused whole: the
        // client's reassembler enforces the same bound (protocol.md,
        // section 8.2). The unit is 1 MiB at every MTU (REVIEW.md R1
        // step 4, decision D6).
        if messages
            .iter()
            .any(|m| reply_fields(m).2.as_ref().len() > self.link_for(source).unit_bytes())
        {
            refuse(
                self,
                Reply::err(CODE_TOO_LARGE, "unit too large"),
                STATUS_ERROR,
                CODE_TOO_LARGE,
                false,
            );
            return;
        }
        self.update_watermark();
        let admitted = match self.watermark_level {
            0 => true,
            1 => self.peer_bulk_bytes(source) < self.limits.peer_floor_bytes,
            _ => false,
        };
        if !admitted {
            self.watermark_refusals += 1;
            refuse(
                self,
                Reply::err(CODE_OVERLOADED, "pool pressure"),
                STATUS_ERROR,
                CODE_OVERLOADED,
                true,
            );
            return;
        }
        self.dedup.record_stream(peer, request_id, deadline_ms);
        let (granted_units, released) =
            self.initial_grant_for(&outbox_key, source, implicit_grant);
        let mut sent_lens = std::mem::take(&mut self.sent_lens_scratch);
        sent_lens.clear();
        let mut outbox = StreamOutbox::new_finite(
            source.clone(),
            deadline_ms,
            now_ms,
            messages,
            granted_units,
            sent_lens,
            self.link_for(source).frame_bytes(),
        );
        outbox.request_id = request_id;
        outbox.release_to(released);
        self.pump_outbox(&outbox_key, &mut outbox, now_ms);
        self.outbox.insert(outbox_key.clone(), outbox);
        if released > 0 {
            self.retire_released_units(&outbox_key);
        }
    }

    /// Server-side: decode, dedup, dispatch, send reply.
    /// Advance (peer, session)'s dedup base over finished seqs,
    /// processing parked successors in order as each gap fills
    /// (sequential-ids.md; the smalls model's head rule). A head seq
    /// that was refused or went deferred records no finish, so the
    /// base stalls here until it lands -- parked successors are
    /// never processed out of order.
    pub(in crate::client::session) fn window_advance(
        &mut self,
        peer: u64,
        session: u32,
        now_ms: u64,
        events: &mut Vec<Event>,
    ) {
        loop {
            if self.dedup.advance_window(peer, session) == 0 {
                break;
            }
            let base = self.dedup.window_base(peer, session);
            if let Some(parked) = self.parked.remove(&(peer, session, base)) {
                let ParkedRequest { source, header, payload, segments, .. } = parked;
                self.process_request_path(
                    &payload,
                    &header,
                    source,
                    now_ms,
                    events,
                    segments.as_deref(),
                );
            }
        }
    }

    pub(in crate::client::session) fn handle_request_path(
        &mut self,
        plain: &[u8],
        source: B::Peer,
        now_ms: u64,
        events: &mut Vec<Event>,
        owned: Option<crate::bearer::OwnedRecv>,
    ) -> Option<crate::bearer::OwnedRecv> {
        let datagram: &[u8] = owned.as_ref().map(|o| o.as_slice()).unwrap_or(plain);
        let Some((_, body)) = decode_datagram(datagram) else {
            self.malformed += 1;
            return owned;
        };
        let Some((frame, payload)) = decode_body(FRAME_TYPE_DATA, body) else {
            self.malformed += 1;
            return owned;
        };
        // Fragmented streamed request? FIRST-without-LAST opens an
        // assembly; a fragment with FIRST clear continues one by
        // request-id prefix. Ordinary requests (FIRST|LAST) fall
        // through untouched. Fragmented branches extract plain
        // values (header, lengths, copied bytes) and move the
        // owned handle into the assembly -- segment ranges are
        // length-derived, so no payload borrow survives the move.
        if let Frame::Data { flags, offset, .. } = &frame {
            let flags = *flags;
            if flags & FRAME_FLAG_FIRST != 0 && flags & FRAME_FLAG_LAST == 0 {
                if *offset != 0 || payload.len() <= REQUEST_HEADER_LEN {
                    self.malformed += 1;
                    return owned;
                }
                let Some(mut header) = RequestHeader::decode(&payload[..REQUEST_HEADER_LEN]) else {
                    self.malformed += 1;
                    return owned;
                };
                clamp_request_deadline(&mut header, now_ms);
                let total = header.length as usize;
                // The fragmented request must fit one unit (plus the
                // request header) at this peer's negotiated frame
                // size -- the same bound the client's submit enforced.
                if total > self.link_for(&source).max_request_body() {
                    let reply = Reply::err(CODE_TOO_LARGE, "request exceeds unit bound");
                    let (_, _, msg) = reply_fields(&reply);
                    self.send_reply(
                        &source,
                        header.request_id,
                        STATUS_ERROR,
                        CODE_TOO_LARGE,
                        msg.as_ref(),
                    );
                    return owned;
                }
                let mut header_wire = [0u8; REQUEST_HEADER_LEN];
                header_wire.copy_from_slice(&payload[..REQUEST_HEADER_LEN]);
                let copied = if owned.is_none() {
                    Some(bytes::Bytes::copy_from_slice(&payload[REQUEST_HEADER_LEN..]))
                } else {
                    None
                };
                let plen = payload.len();
                return self.assembly_first(
                    header, header_wire, total, plen, &source, now_ms, events, owned, copied,
                );
            }
            if flags & FRAME_FLAG_FIRST == 0 {
                if payload.len() <= 8 {
                    self.malformed += 1;
                    return owned;
                }
                let rid = u64::from_le_bytes(payload[..8].try_into().unwrap());
                let copied = if owned.is_none() {
                    Some(bytes::Bytes::copy_from_slice(&payload[8..]))
                } else {
                    None
                };
                let plen = payload.len();
                return self.assembly_continuation(
                    *offset, rid, plen, &source, now_ms, events, owned, copied,
                );
            }
        }
        if payload.len() < REQUEST_HEADER_LEN {
            self.malformed += 1;
            return owned;
        }
        let Some(mut req_header) = RequestHeader::decode(&payload[..REQUEST_HEADER_LEN]) else {
            self.malformed += 1;
            return owned;
        };
        clamp_request_deadline(&mut req_header, now_ms);
        self.gate_and_process(payload, &req_header, source, now_ms, events, None);
        owned
    }

    /// Window gate + process for one complete request (directly
    /// arrived or freshly reassembled): the gate decides
    /// expiry/park/process by request id; processing owns replay,
    /// admission, handler and recording.
    pub(in crate::client::session) fn gate_and_process(
        &mut self,
        payload: &[u8],
        req_header: &RequestHeader,
        source: B::Peer,
        now_ms: u64,
        events: &mut Vec<Event>,
        segments: Option<&[bytes::Bytes]>,
    ) {
        let request_id = req_header.request_id;
        // (peer, id) keys everywhere server-side: dedup discriminator,
        // pending entry, outbox entry.
        let peer = self.peer_key_cached(&source);
        let (session_id, seq) = ((request_id >> 32) as u32, request_id as u32);
        // Window gate (sequential-ids.md): an in-flight request is a
        // retransmit of work already accepted -- the pending/outbox
        // paths below own it, the gate does not. Everything else is
        // decided by the window: below the base the request's own
        // deadline decides (REVIEW.md R3, D-a) -- inside it the id is
        // never expired (Unretained: the id ran earlier, its reply is
        // no longer held), past it the request is dead and TooOld
        // stays; ahead of the window it is refused now, ahead of the
        // head inside the window it parks until the gap fills.
        let in_progress = self.pending.contains_key(&(peer, request_id))
            || self.outbox.contains_key(&(source.clone(), request_id));
        if !in_progress {
            match self
                .dedup
                .window_decide(peer, request_id, req_header.deadline_ms, now_ms)
            {
                WindowGate::TooOld => {
                    if let Some(t) = &self.trace {
                        trace!(t, Ev::Win, request_id, seq as u64, 2);
                    }
                    let reply = Reply::err(CODE_ID_EXPIRED, "request id expired");
                    let (_, _, msg) = reply_fields(&reply);
                    self.send_reply(
                        &source,
                        request_id,
                        STATUS_ERROR,
                        CODE_ID_EXPIRED,
                        msg.as_ref(),
                    );
                    return;
                }
                WindowGate::Unretained => {
                    // (REVIEW.md R3, D-b) Below the base, inside the
                    // request's own deadline, no stored reply: the id
                    // was executed earlier (the base only advances
                    // over admitted seqs) but its reply is no longer
                    // retained -- the deadline bound or a per-peer
                    // budget let it go. Never CODE_ID_EXPIRED and
                    // never a silent re-run: an IDEMPOTENT op re-runs
                    // like any duplicate with nothing held (fall
                    // through, D-b), a non-idempotent op is refused
                    // with REPAIR_UNAVAILABLE and the caller
                    // re-submits under a fresh id. Not recorded: the
                    // refusal states the retention, not an answer the
                    // table should replay (the seq is below the base
                    // already).
                    if !req_header.idempotent() {
                        if let Some(t) = &self.trace {
                            trace!(t, Ev::Win, request_id, seq as u64, 4);
                        }
                        self.replays_unserved += 1;
                        let reply = Reply::err(
                            CODE_REPAIR_UNAVAILABLE,
                            "executed earlier; its reply is no longer held",
                        );
                        let (_, _, msg) = reply_fields(&reply);
                        self.send_reply(
                            &source,
                            request_id,
                            STATUS_ERROR,
                            CODE_REPAIR_UNAVAILABLE,
                            msg.as_ref(),
                        );
                        return;
                    }
                }
                WindowGate::TooFar => {
                    if let Some(t) = &self.trace {
                        trace!(t, Ev::Win, request_id, seq as u64, 3);
                    }
                    let reply = Reply::err(CODE_ID_AHEAD, "request id ahead of window");
                    let (_, _, msg) = reply_fields(&reply);
                    self.send_reply(
                        &source,
                        request_id,
                        STATUS_ERROR,
                        CODE_ID_AHEAD,
                        msg.as_ref(),
                    );
                    return;
                }
                WindowGate::Park => {
                    if let Some(t) = &self.trace {
                        trace!(t, Ev::Win, request_id, seq as u64, 1);
                    }
                    let key = (peer, session_id, seq);
                    if !self.parked.contains_key(&key) {
                        let incoming_bytes = payload.len()
                            + segments
                                .map(|s| s.iter().map(|b| b.len()).sum::<usize>())
                                .unwrap_or(0);
                        let (mut peer_entries, mut peer_bytes) = (0usize, 0usize);
                        for ((p, _, _), parked) in &self.parked {
                            if *p == peer {
                                peer_entries += 1;
                                peer_bytes += parked.payload.len()
                                    + parked
                                        .segments
                                        .as_ref()
                                        .map(|s| s.iter().map(|b| b.len()).sum::<usize>())
                                        .unwrap_or(0);
                            }
                        }
                        if peer_entries >= MAX_PARKED_PER_PEER
                            || peer_bytes.saturating_add(incoming_bytes) > MAX_PARKED_BYTES_PER_PEER
                        {
                            let reply = Reply::err(
                                CODE_RESOURCE_EXHAUSTED,
                                "too many parked requests",
                            );
                            let (_, _, msg) = reply_fields(&reply);
                            self.send_reply(
                                &source,
                                request_id,
                                STATUS_ERROR,
                                CODE_RESOURCE_EXHAUSTED,
                                msg.as_ref(),
                            );
                            return;
                        }
                        self.parked.insert(
                            key,
                            ParkedRequest {
                                source: source.clone(),
                                header: req_header.clone(),
                                payload: payload.to_vec(),
                                segments: segments.map(|s| s.to_vec()),
                                parked_ms: now_ms,
                            },
                        );
                    }
                    return;
                }
                WindowGate::Process => {}
            }
        }
        if let Some(t) = &self.trace {
            trace!(t, Ev::Win, request_id, seq as u64, 0);
        }
        self.process_request_path(payload, req_header, source, now_ms, events, segments);
        self.window_advance(peer, session_id, now_ms, events);
    }

    /// Process one request that passed the window gate (or was
    /// parked and drained by `window_advance`): replay check,
    /// admission, handler, outcome recording. `payload` is the full
    /// frame payload (header + body).
    pub(in crate::client::session) fn process_request_path(
        &mut self,
        payload: &[u8],
        req_header: &RequestHeader,
        source: B::Peer,
        now_ms: u64,
        events: &mut Vec<Event>,
        segments: Option<&[bytes::Bytes]>,
    ) {
        let request_id = req_header.request_id;
        let peer = self.peer_key_cached(&source);
        let outbox_key = (source.clone(), request_id);
        // Admitted at the gate: the window base advances over this
        // seq whatever the outcome (reply, refusal, pending, live
        // stream), so parked successors drain in order without
        // waiting for a deferred answer (sequential-ids.md).
        if !self.dedup.admit(peer, request_id) {
            let reply = Reply::err(CODE_RESOURCE_EXHAUSTED, "too many sessions");
            let (_, _, body) = reply_fields(&reply);
            self.send_reply(
                &source,
                request_id,
                STATUS_ERROR,
                CODE_RESOURCE_EXHAUSTED,
                body.as_ref(),
            );
            return;
        }

        // Replay path: a single reply goes back unchanged; a completed
        // stream is NOT re-run nor re-sent in toto -- the entry holds
        // no payload (REVIEW.md R5), so it cannot replay the messages
        // itself; the duplicate is answered with the un-retained
        // refusal. The client can tell the replay is a refusal, and
        // the resume path (re-send only the units the client lacks,
        // from retained frames) is the second half of the resume item
        // (protocol.md, section 6). An in-progress stream replays
        // through the pending/outbox drop below (an in-progress
        // stream's retained frames are the replay source).
        let in_progress =
            self.pending.contains_key(&(peer, request_id)) || self.outbox.contains_key(&outbox_key);
        // Stored replies are replayed for BOTH idempotency classes
        // (REVIEW.md R3, D-d): the contract is "non-idempotent
        // requests execute at most once inside their deadline;
        // idempotent ones at most once while their reply is held".
        // A held Single replays -- for a genuinely idempotent op the
        // result is identical, so re-running only burns the lane
        // (the field's 723 extra gets). The exceptions are the ones
        // with nothing replayable: a Streamed marker (payload-less,
        // REVIEW.md R5) re-runs for an idempotent op -- re-running is
        // the only way to answer it -- and is refused un-retained for
        // a non-idempotent one. The old re-run-always rule for
        // idempotent duplicates (sequential-ids.md's tombstone) was
        // tolerated, not required: protocol.md section 6 already
        // stated "a replayed request is answered from the window
        // without the handler re-running", and the table has stored
        // full idempotent replies since record_idempotent replaced
        // the tombstone.
        let idempotent = req_header.idempotent();
        let implicit_grant = req_header.implicit_grant();
        if !in_progress {
            if let Some(stored) = self.dedup.stored(peer, request_id) {
                match stored {
                    StoredReply::Single(reply) => {
                        // Too large for one datagram: the replay goes
                        // out as a fresh one-message stream (the same
                        // routing a fresh Reply gets), never through
                        // send_reply -- one oversize datagram would be
                        // refused by the bearer and wedge the TX
                        // outbox head (the stranded repairs).
                        if self.reply_needs_stream(&source, reply_fields(&reply).2.as_ref().len()) {
                            let deadline = req_header.deadline_ms;
                            self.complete_stream(
                                peer,
                                request_id,
                                &source,
                                deadline,
                                vec![reply],
                                now_ms,
                                idempotent,
                                implicit_grant,
                            );
                        } else {
                            let (status, code, reply_body) = reply_fields(&reply);
                            self.send_reply(&source, request_id, status, code, reply_body.as_ref());
                        }
                        return;
                    }
                    StoredReply::Streamed if !idempotent => {
                        self.replays_unserved += 1;
                        let reply = Reply::err(CODE_REPAIR_UNAVAILABLE, "stream no longer retained");
                        let (_, _, body) = reply_fields(&reply);
                        self.send_reply(
                            &source,
                            request_id,
                            STATUS_ERROR,
                            CODE_REPAIR_UNAVAILABLE,
                            body.as_ref(),
                        );
                        return;
                    }
                    // An idempotent op's Streamed marker: nothing to
                    // replay, re-run below (record_idempotent then
                    // replaces the marker with the fresh reply).
                    StoredReply::Streamed => {}
                }
            }
        }
        if in_progress {
            let resume_point = req_header.resume_point();
            if self.outbox.contains_key(&outbox_key) {
                if resume_point > 0 {
                    self.resume_stream(&outbox_key, resume_point as u32, now_ms);
                    return;
                }
                if idempotent {
                    // The active outbox stream is already serving this
                    // idempotent request; keep it instead of re-running
                    // the handler or double-counting it against
                    // `peer_max_streams`.
                    self.replays_unserved += 1;
                    return;
                }
            }
            // A replay of an in-flight (pending) request: the exact
            // same `(peer, request_id)` is already executing, so
            // drop the duplicate regardless of `idempotent` instead
            // of double-executing the handler (e.g. duplicate NVMe
            // reads under a PTO retransmit). A legitimate retransmit
            // is not malformed input and must not feed the blackhole
            // reputation window.
            self.replays_unserved += 1;
            return;
        }

        // Admission pacing lives client-side (design.md, N24): the
        // peer advertises a dynamic-threshold cap and parks past
        // it, so nothing extra is charged here -- the window gate
        // above is the server-side authority. Replays have already
        // returned from the table; they hold their slot regardless.

        let request = Request {
            op: req_header.op,
            flags: req_header.flags,
            tenant: req_header.tenant,
            epoch: req_header.epoch,
            request_id,
            peer_key: peer,
            deadline_ms: req_header.deadline_ms,
            payload: if segments.is_some() {
                &[]
            } else {
                &payload[REQUEST_HEADER_LEN..]
            },
            segments,
        };

        let handler = self.handlers.get_mut(&req_header.op);
        if handler.is_none() {
            // Unknown op: an explicit error reply, not a silent drop.
            let reply = Reply::err(CODE_UNKNOWN_OP, "unknown op");
            let reply = self.dedup.record_or_replay(
                peer,
                request_id,
                reply,
                req_header.deadline_ms,
            );
            let (_, _, body) = reply_fields(&reply);
            self.send_reply(&source, request_id, STATUS_UNKNOWN_OP, CODE_UNKNOWN_OP, body.as_ref());
            return;
        }

        let t_handler = self.stage_timing.then(std::time::Instant::now);
        let outcome = handler.unwrap().handle(&request);
        if let Some(t) = t_handler {
            self.stage_ns[3] += t.elapsed().as_nanos() as u64;
        }

        let t_dedup = self.stage_timing.then(std::time::Instant::now);
        match outcome {
            HandlerOutcome::Reply(reply) => {
                let needs_stream =
                    self.reply_needs_stream(&source, reply_fields(&reply).2.as_ref().len());
                // An idempotent reply that must stream is NOT stored in
                // the dedup byte budget: `complete_stream` records only
                // the payload-less `StoredReply::Streamed` marker, and a
                // duplicate re-executes cleanly instead of exhausting
                // `DEDUP_BYTES_PER_PEER` or returning `0x0ff5`.
                let reply = if req_header.idempotent() && needs_stream {
                    if let Some(t) = t_dedup {
                        self.stage_ns[4] += t.elapsed().as_nanos() as u64;
                    }
                    reply
                } else if req_header.idempotent() {
                    let r = self.dedup.record_idempotent(
                        peer,
                        request_id,
                        reply,
                        req_header.deadline_ms,
                    );
                    if let Some(t) = t_dedup {
                        self.stage_ns[4] += t.elapsed().as_nanos() as u64;
                    }
                    r
                } else {
                    let r = self.dedup.record_or_replay(
                        peer,
                        request_id,
                        reply,
                        req_header.deadline_ms,
                    );
                    if let Some(t) = t_dedup {
                        self.stage_ns[4] += t.elapsed().as_nanos() as u64;
                    }
                    r
                };
                let t_reply = self.stage_timing.then(std::time::Instant::now);
                if needs_stream {
                    // Too large for one datagram: a one-message
                    // stream (see the Reply arm of complete_by_key).
                    // Non-idempotent replies keep the dedup record above;
                    // idempotent replies hold only the Streamed marker.
                    let deadline = req_header.deadline_ms;
                    self.complete_stream(
                        peer,
                        request_id,
                        &source,
                        deadline,
                        vec![reply.clone()],
                        now_ms,
                        idempotent,
                        implicit_grant,
                    );
                } else {
                    let (status, code, body) = reply_fields(&reply);
                    self.send_reply(&source, request_id, status, code, body.as_ref());
                }
                if let Some(t) = t_reply {
                    self.stage_ns[5] += t.elapsed().as_nanos() as u64;
                }
                events.push(Event::Answered { request_id, reply });
            }
            HandlerOutcome::Stream(messages) => {
                // A stream with no messages never carries a LAST; refuse
                // it rather than leave the client hanging.
                if messages.is_empty() {
                    let reply = Reply::err(CODE_EMPTY_STREAM, "empty stream");
                    let reply = self.dedup.record_or_replay(
                        peer,
                        request_id,
                        reply,
                        req_header.deadline_ms,
                    );
                    let (_, _, body) = reply_fields(&reply);
                    self.send_reply(&source, request_id, STATUS_ERROR, CODE_EMPTY_STREAM, body.as_ref());
                    return;
                }
        // The peer's stream cap: an outbox for a peer already at
        // `peer_max_streams` concurrent streams is refused with an
        // explicit error reply, not queued (design.md, N17; the
        // cap bounds the per-peer memory the outbox holds).
        if self.peer_stream_cap_reached(&source) {
            let reply = Reply::err(CODE_RESOURCE_EXHAUSTED, "too many streams");
            let reply = if req_header.idempotent() {
                reply
            } else {
                self.dedup.record_or_replay(peer, request_id, reply, req_header.deadline_ms)
            };
            let (_, _, body) = reply_fields(&reply);
            self.send_reply(
                &source,
                request_id,
                STATUS_ERROR,
                CODE_RESOURCE_EXHAUSTED,
                body.as_ref(),
            );
            return;
        }
        // Record the stream's id as executed before sending: no
        // payload is kept (REVIEW.md R5); a finished stream's duplicate
        // is answered with CODE_REPAIR_UNAVAILABLE, an in-progress one
        // resumes from the outbox (protocol.md, section 6).
        // A body above the unit bound is refused whole, before
                // any outbox exists (protocol.md, section 8.2): the client's
                // reassembler counts a fragment past the unit bound as
                // malformed, so a body that could never reassemble must
                // not go out. Recorded like the empty-stream refusal,
                // so the replay gets the same answer; it replaces the
                // record_stream below. The unit is `UNIT_BYTES` at
                // every MTU (REVIEW.md R1 step 4, decision D6).
                if messages
                    .iter()
                    .any(|m| reply_fields(m).2.as_ref().len() > self.link_for(&source).unit_bytes())
                {
                    let reply = Reply::err(CODE_TOO_LARGE, "unit too large");
                    let reply = self.dedup.record_or_replay(
                        peer,
                        request_id,
                        reply,
                        req_header.deadline_ms,
                    );
                    let (_, _, body) = reply_fields(&reply);
                    self.send_reply(&source, request_id, STATUS_ERROR, CODE_TOO_LARGE, body.as_ref());
                    return;
                }
                // Pool watermarks (design.md, N16): admission is re-checked at the
                // moment a new stream would be created. The watermark protocol
                // (protocol.md, section 8.8) applies here. Level 1 keeps
                // serving peers that hold less than their floor
                // (`peer_floor_bytes`); level 2 or 3 admits nothing
                // new. The refusal is recorded like every other
                // answer (sequential-ids.md): the base advances over
                // it and a re-send replays it.
                self.update_watermark();
                let admitted = match self.watermark_level {
                    0 => true,
                    1 => self.peer_bulk_bytes(&source) < self.limits.peer_floor_bytes,
                    _ => false,
                };
                if !admitted {
                    self.watermark_refusals += 1;
                    let reply = Reply::err(CODE_OVERLOADED, "pool pressure");
                    let reply = if req_header.idempotent() {
                        reply
                    } else {
                        self.dedup.record_or_replay(peer, request_id, reply, req_header.deadline_ms)
                    };
                    let (_, _, body) = reply_fields(&reply);
                    self.send_reply(&source, request_id, STATUS_ERROR, CODE_OVERLOADED, body.as_ref());
                    return;
                }
                self.dedup.record_stream(peer, request_id, req_header.deadline_ms);
                // An early grant (the GRANT arrived before the
                // request) seeds the outbox's frontier; without one
                // nothing may be sent until the client's grant lands.
                let (granted_units, released) =
                    self.initial_grant_for(&outbox_key, &source, implicit_grant);
                // The bulk byte-window accounting's parallel vec (protocol.md,
                // section 8.6) is the session's recycled one, like the per-unit fragment map: no steady-state allocation.
                let mut sent_lens = std::mem::take(&mut self.sent_lens_scratch);
                sent_lens.clear();
                let peer_frame = self.link_for(&source).frame_bytes();
                let mut outbox = StreamOutbox::new_finite(
                    source,
                    req_header.deadline_ms,
                    now_ms,
                    messages,
                    granted_units,
                    sent_lens,
                    peer_frame,
                );
                outbox.request_id = request_id;
                outbox.release_to(released);
                self.pump_outbox(&outbox_key, &mut outbox, now_ms);
                self.outbox.insert(outbox_key.clone(), outbox);
                if released > 0 {
                    self.retire_released_units(&outbox_key);
                }
            }
            HandlerOutcome::StreamPush(rx) => {
                // A pushed stream has no message list yet: an empty
                // one is not refused here (no LAST to carry), so the
                // empty-stream check of the Stream arm does not apply.
                // Every cap check that comes BEFORE the outbox is created
                // replicates the Stream arm exactly, refusing the same way;
                // the TOO_LARGE check runs over the zero messages it has
                // (never triggers); the dedup table is record-nothing.
                if self.peer_stream_cap_reached(&source) {
                    let reply = Reply::err(CODE_RESOURCE_EXHAUSTED, "too many streams");
                    let reply = if req_header.idempotent() {
                        self.dedup.record_idempotent(peer, request_id, reply, req_header.deadline_ms)
                    } else {
                        self.dedup.record_or_replay(peer, request_id, reply, req_header.deadline_ms)
                    };
                    let (_, _, body) = reply_fields(&reply);
                    self.send_reply(
                        &source,
                        request_id,
                        STATUS_ERROR,
                        CODE_RESOURCE_EXHAUSTED,
                        body.as_ref(),
                    );
                    return;
                }
                let messages: &[Reply] = &[];
                if messages
                    .iter()
                    .any(|m| reply_fields(m).2.as_ref().len() > self.link_for(&source).unit_bytes())
                {
                    let reply = Reply::err(CODE_TOO_LARGE, "unit too large");
                    let reply = self.dedup.record_or_replay(
                        peer,
                        request_id,
                        reply,
                        req_header.deadline_ms,
                    );
                    let (_, _, body) = reply_fields(&reply);
                    self.send_reply(&source, request_id, STATUS_ERROR, CODE_TOO_LARGE, body.as_ref());
                    return;
                }
                self.update_watermark();
                let admitted = match self.watermark_level {
                    0 => true,
                    1 => self.peer_bulk_bytes(&source) < self.limits.peer_floor_bytes,
                    _ => false,
                };
                if !admitted {
                    self.watermark_refusals += 1;
                    let reply = Reply::err(CODE_OVERLOADED, "pool pressure");
                    let reply = if req_header.idempotent() {
                        reply
                    } else {
                        self.dedup.record_or_replay(peer, request_id, reply, req_header.deadline_ms)
                    };
                    let (_, _, body) = reply_fields(&reply);
                    self.send_reply(&source, request_id, STATUS_ERROR, CODE_OVERLOADED, body.as_ref());
                    return;
                }
                // No dedup record yet: there are no messages.
                let (granted_units, released) =
                    self.initial_grant_for(&outbox_key, &source, implicit_grant);
                let mut sent_lens = std::mem::take(&mut self.sent_lens_scratch);
                sent_lens.clear();
                let peer_frame = self.link_for(&source).frame_bytes();
                let mut outbox = StreamOutbox::new_finite(
                    source,
                    req_header.deadline_ms,
                    now_ms,
                    Vec::new(),
                    granted_units,
                    sent_lens,
                    peer_frame,
                );
                outbox.request_id = request_id;
                outbox.push_rx = Some(rx);
                outbox.push_done = false;
                outbox.release_to(released);
                self.pump_outbox(&outbox_key, &mut outbox, now_ms);
                self.outbox.insert(outbox_key.clone(), outbox);
                if released > 0 {
                    self.retire_released_units(&outbox_key);
                }
            }
            HandlerOutcome::Pending => {
                // The peer's pending cap: a deferred request past the
                // cap is refused, not queued (the table is per-peer
                // memory an idle client can otherwise pin).
                let peer_pending = self
                    .pending_per_peer
                    .get(&peer)
                    .copied()
                    .unwrap_or(0);
                if peer_pending >= self.limits.peer_max_pending {
                    let reply = Reply::err(CODE_RESOURCE_EXHAUSTED, "too many pending requests");
                    let reply = if req_header.idempotent() {
                        reply
                    } else {
                        self.dedup.record_or_replay(peer, request_id, reply, req_header.deadline_ms)
                    };
                    let (_, _, body) = reply_fields(&reply);
                    self.send_reply(
                        &source,
                        request_id,
                        STATUS_ERROR,
                        CODE_RESOURCE_EXHAUSTED,
                        body.as_ref(),
                    );
                    return;
                }
                self.pending_insert(
                    (peer, request_id),
                    PendingEntry {
                        source,
                        deadline_ms: req_header.deadline_ms,
                        submitted_ms: now_ms,
                        idempotent,
                        implicit_grant,
                    },
                );
            }
        }
    }
}
