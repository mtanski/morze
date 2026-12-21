use super::{Direction, HandshakeState, Limits, Session, REPLY_HEADER_LEN, frag_count, reply_fields};
use crate::bearer::Bearer;
use crate::rpc::dispatch::Reply;

impl<B: Bearer> Session<B> {
    /// Set the enforceable limits (design.md, N19). Call
    /// before the first traffic; `validate()` must pass (the call
    /// panics on a bad config: fail closed at startup, not under
    /// load).
    /// Wire a microsecond clock for sub-millisecond RTT sampling
    /// and resend timing (see `transport::rtt`): with one, RTT
    /// samples and the stall timer run in us; without, they run
    /// on the millisecond poll stamps scaled x1000. The reactor
    /// lane and the bench wire `reactor::now_us`.
    pub fn set_clock_us(&mut self, clock: fn() -> u64) {
        self.clock_us = Some(clock);
    }

    /// Attach the lane's diagnostic trace ring (see
    /// `reactor_core::trace`): the same Arc the bearer below holds
    /// (`bearer.set_trace`), so one dump reads one timeline.
    #[cfg(feature = "fiber")]
    pub fn set_trace(&mut self, t: std::sync::Arc<reactor_core::trace::TraceRing>) {
        self.trace = Some(t);
    }

    /// The pool's bytes in use (design.md, N16): 0 while the pool does not exist
    /// yet or holds no frames.
    pub fn pool_in_use_bytes(&self) -> usize {
        self.pool
            .as_ref()
            .map(|p| p.in_use_bytes())
            .unwrap_or(0)
            + self.retained_gather_bytes
    }

    /// The pool watermark level (design.md, N16): 0 none, 1 pause, 2 shrink,
    /// 3 shed.
    pub fn watermark_level(&self) -> u8 {
        self.watermark_level
    }

    /// Whether the watermark has crossed above 0 since it last
    /// cleared (design.md, N16).
    pub fn watermark_latched(&self) -> bool {
        self.watermark_latched
    }

    /// New streaming requests refused by the watermark admission rules.
    /// The watermark design (design.md, N16), enforced by the
    /// watermark protocol (protocol.md, section 8.8).
    pub fn watermark_refusals(&self) -> usize {
        self.watermark_refusals
    }

    /// Bulk streams ended by the shed level with an OVERLOADED final
    /// unit (design.md, N16).
    pub fn shed_streams(&self) -> usize {
        self.shed_streams
    }

    /// Number of `Frame::Hello` handshakes rejected by the server due to a
    /// missing or mismatched `auth_token`.
    pub fn hello_auth_rejected(&self) -> u64 {
        self.hello_auth_rejected
    }

    /// Replays the dedup table could not serve: a finished stream
    /// whose bodies are gone, or a replay of a pending request whose
    /// reply does not exist yet (both answered with no stored data;
    /// protocol.md, section 6).
    pub fn replays_unserved(&self) -> usize {
        self.replays_unserved
    }

    /// Replays of an in-progress stream resumed from the client's
    /// delivered count (protocol.md, section 6).
    pub fn replays_resumed(&self) -> usize {
        self.replays_resumed
    }

    /// The body bytes held across the dedup table: body bytes of the
    /// `Single` entries plus 16 bytes per unit for the stream entries.
    pub fn dedup_reply_bytes(&self) -> usize {
        self.dedup.held_bytes()
    }

    /// The bulk class's outstanding bytes (protocol.md, section 8.6): the sum
    /// of the charged datagram lengths of every sent-but-not-released
    /// streaming fragment across all streams. Bounded by
    /// `limits.window_bytes_blk`.
    pub fn bulk_outstanding_bytes(&self) -> usize {
        self.bulk_outstanding_bytes
    }

    /// The bytes of HELD frames one peer's outboxes carry (design.md, N16): the
    /// contested ceiling's counter, maintained exactly where
    /// `bulk_outstanding_bytes` is. 0 for an unknown peer.
    pub fn peer_bulk_bytes(&self, peer: &B::Peer) -> usize {
        self.peers.get(peer).map_or(0, |st| st.bulk_bytes)
    }

    /// The bulk class's outstanding frames (protocol.md, section 8.6): the
    /// number of pooled frames still held across all outboxes, i.e.
    /// every sent-but-not-released streaming fragment.
    pub fn bulk_frames_outstanding(&self) -> usize {
        self.outbox
            .values()
            .map(|o| o.cached.iter().flatten().count())
            .sum()
    }

    /// The effective limits.
    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    pub fn direction(&self) -> Direction {
        self.direction
    }

    /// The configured destination (client only).
    pub fn destination(&self) -> Option<&B::Peer> {
        self.destination.as_ref()
    }

    /// The number of requests waiting for a deferred completion.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Whether the session's TX outbox still holds unsent datagrams
    /// awaiting a future flush (e.g. beyond `flush_outbox`'s per-round
    /// batch cap). Callers must not enter a blocking wait while true.
    pub fn has_tx_backlog(&self) -> bool {
        !self.tx_outbox.is_empty()
    }

    /// The session's un-replied small requests (design.md, N24):
    /// the count the outstanding cap parks against.
    pub fn small_in_flight(&self) -> usize {
        self.small_in_flight
    }

    /// Cumulative nanoseconds per poll stage: [0] bearer drain +
    /// dispatch, [1] server pump/expiry, [2] client timers + expiry,
    /// [3] reserved (the flush is one syscall and the outbox is the
    /// bearer's). Read-reset by the caller's profiling loop.
    pub fn stage_ns_drain(&mut self) -> [u64; 6] {
        let out = self.stage_ns;
        self.stage_ns = [0; 6];
        out
    }

    /// Enable the stage_ns sampling (off by default: the clock reads
    /// cost several Instant::now per poll/request even when nobody
    /// reads the counters). Profiling drivers turn it on.
    pub fn set_stage_timing(&mut self, on: bool) {
        self.stage_timing = on;
    }

    /// The number of requests in the in-flight table.
    pub fn in_flight_count(&self) -> usize {
        self.in_flight.len()
    }

    /// How many DATA packets are outstanding in the flow window.
    pub fn flow_outstanding(&self) -> usize {
        self.flow.unacked()
    }

    /// The effective Swift windows (packets, bytes) pacing sends.
    pub fn flow_swift_windows(&self) -> (usize, usize) {
        self.flow.swift_windows()
    }

    /// The bytes held by the frames in flight: the flow's byte window
    /// in use (design.md, N16 and config.md).
    pub fn flow_bytes_outstanding(&self) -> usize {
        self.flow.unacked_bytes()
    }

    /// Datagrams dropped at the protocol boundary.
    pub fn malformed(&self) -> usize {
        self.malformed
    }

    /// Bearer send failures.
    pub fn errors(&self) -> usize {
        self.errors
    }

    /// Well-formed ACK frames this server ignored: bulk sends no
    /// per-frame ACK any more (protocol.md, section 8.5), so any ACK arriving on a server
    /// is decoded for validity and dropped. Counted apart from
    /// `errors`: a latency-class client sends real ACKs too.
    pub fn ignored_acks(&self) -> usize {
        self.ignored_acks
    }

    /// Cumulative sent datagram count.
    pub fn sent_packets(&self) -> usize {
        self.sent
    }

    /// Bearer send calls that returned `Err` (see `send_errors`).
    pub fn send_errors(&self) -> usize {
        self.send_errors
    }

    /// The outstanding limit this CLIENT session operates under:
    /// what the server last advertised (design.md, N24). Server
    /// sessions advertise per peer instead -- use
    /// `advertised_smalls_for(peer)` there. Observed over time this
    /// is the grow/shrink curve; a constant value across a sustained
    /// run means the signal is dead.
    pub fn advertised_smalls(&self) -> u64 {
        self.advertised_smalls as u64
    }

    /// The cap this SERVER session last advertised to `peer`
    /// (0 = nothing sent yet). Per-peer by design (N24 dynamic
    /// threshold): peers under contention see different caps.
    pub fn advertised_smalls_for(&self, peer: &B::Peer) -> u64 {
        self.peers.get(peer).map(|st| st.advertised as u64).unwrap_or(0)
    }

    /// The session id this client has been assigned (0 until
    /// HELLO_ACK lands; always 0 on a server session -- per-peer
    /// ids live in `advertised_smalls_for`'s sibling state,
    /// `PeerState::session`, readable via `peer_session_id`).
    pub fn session_id(&self) -> u32 {
        self.id
    }

    /// Whether this client's handshake has completed (a server
    /// session always reports true: it gates nothing).
    pub fn established(&self) -> bool {
        self.direction == Direction::Server
            || self.handshake == HandshakeState::Established
    }

    /// The session id assigned to `peer` at HELLO (server side;
    /// 0 = this peer never HELLOed or is unknown).
    pub fn peer_session_id(&self, peer: &B::Peer) -> u32 {
        self.peers.get(peer).map(|st| st.session).unwrap_or(0)
    }

    /// The tightest cap advertised to any peer (0 = none yet):
    /// the single-number N24 signal for lane profiling prints.
    pub fn advertised_smalls_min(&self) -> u64 {
        self.peers
            .values()
            .filter(|st| st.advertised > 0)
            .map(|st| st.advertised as u64)
            .min()
            .unwrap_or(0)
    }

    /// PTO retransmit batches sent so far (see the counter doc).
    pub fn resends_sent(&self) -> usize {
        self.resends_sent
    }

    /// Datagrams currently held for dedup/replay: the replay store's
    /// live size on a server session.
    pub fn dedup_len(&self) -> usize {
        self.dedup.len()
    }

    /// Cumulative received datagram count.
    pub fn received_packets(&self) -> usize {
        self.received
    }

    /// Cumulative `poll` rounds (the lane's task polls once per round).
    pub fn rounds(&self) -> u64 {
        self.rounds
    }

    /// Cumulative `handle_datagram` invocations (datagrams that got
    /// past the drain loop's receive and were actually decoded).
    pub fn handled(&self) -> u64 {
        self.handled
    }

    /// Datagrams the bearer accepted from the last poll's boundary
    /// flushes (the round's pump; see the `tx_flushed` field). The
    /// lane's busy accounting reads this once per round.
    pub fn tx_flushed(&self) -> u64 {
        self.tx_flushed
    }

    /// Cumulative events emitted (replies, completions, grants...):
    /// the per-round events/rounds ratio is the lane's work density.
    pub fn events_emitted(&self) -> u64 {
        self.events_emitted
    }

    /// The bearer, for diagnostics (`gso_stats` is a `Bearer` trait
    /// method; ring bearers report their GSO runs through it).
    pub fn bearer_ref(&self) -> &B {
        &self.bearer
    }

    /// Mutable bearer access for idle-path waits (the lane's
    /// `wait_for_completion` needs `&mut`): the session is not being
    /// polled when this runs.
    pub fn bearer_ref_mut(&mut self) -> &mut B {
        &mut self.bearer
    }

    /// The lane ring's io_uring-enter counter snapshot (the
    /// bearer's shared ring; `None` for ring-less bearers). Test
    /// and shutdown-path reads only -- never on the per-operation
    /// path (see `laneio::enters`).
    #[cfg(feature = "iouring")]
    pub fn io_enters(&self) -> Option<laneio::enters::Snapshot> {
        self.bearer.shared_ring().map(|ring| ring.enters_snapshot())
    }


    /// Cumulative GRANT datagram count (sent by the client, received
    /// by the server).
    pub fn grants_sent(&self) -> usize {
        self.grants_sent
    }

    pub fn grants_received(&self) -> usize {
        self.grants_received
    }

    /// Live streamed-reply outboxes (server side): a stream wedged
    /// on a lost grant stays counted here until its deadline.
    pub fn stream_outboxes(&self) -> usize {
        self.outbox.len()
    }

    /// Live fragmented-request assemblies (server side). Segments
    /// are copied to owned `Bytes` on receipt so assemblies never
    /// pin bearer receive buffers.
    pub fn request_assemblies(&self) -> usize {
        self.assembling.len()
    }

    /// Server-side diagnostic: what each live request assembly still
    /// waits on -- (covered prefix bytes, total body bytes if known,
    /// the offsets of the segments it holds). An assembly stuck
    /// short of its total with no further arrivals is a request
    /// fragment that was lost and never retransmitted; because ids
    /// are sequential, every later request from that client parks
    /// behind it.
    pub fn request_assembly_states(&self) -> Vec<(usize, Option<usize>, Vec<u32>)> {
        self.assembling
            .values()
            .map(|a| {
                (
                    a.covered,
                    a.total,
                    a.segs.keys().copied().collect::<Vec<_>>(),
                )
            })
            .collect()
    }

    /// Streamed replies whose outbox exists but has never been
    /// granted a unit (the first GRANT is outstanding or lost).
    /// Server-side diagnostic: walks the outboxes, so the lane
    /// profile samples it, never the hot path.
    pub fn stream_outboxes_ungranted(&self) -> usize {
        self.outbox.values().filter(|o| o.granted_units() == 0).count()
    }

    /// Cumulative REPORT datagram count (sent by the client, received
    /// by the server).
    pub fn reports_sent(&self) -> usize {
        self.reports_sent
    }

    pub fn reports_received(&self) -> usize {
        self.reports_received
    }

    /// Cumulative fragments re-sent because a client REPORT named
    /// their bit clear (protocol.md, section 8.5).
    pub fn repairs_sent(&self) -> usize {
        self.repairs_sent
    }

    /// Cumulative release probes sent for parked fully-sent reply
    /// outboxes whose final GRANT was lost (C5, REVIEW.md R2).
    pub fn release_probes(&self) -> usize {
        self.release_probes
    }

    /// The current PTO interval in microseconds (REVIEW.md R2): the
    /// clamp invariant -- the recovery guard G11 reads it to confirm a
    /// stall-and-recover leaves the probe timer at or under
    /// `transport::rtt::PTO_MAX_US`.
    pub fn pto_us(&self) -> u64 {
        self.rtt.pto_us()
    }

    /// The smoothed RTT in microseconds, 0 before the first sample
    /// (REVIEW.md R2): the recovery guard G11 reads it to confirm a
    /// recovered request did not raise the estimate (Karn's rule).
    pub fn srtt_us(&self) -> u64 {
        self.rtt.srtt_us()
    }

    /// Cumulative assembly reports whose derived repair set was empty
    /// (C6, REVIEW.md R2): counted, never acted on.
    pub fn reports_empty(&self) -> usize {
        self.reports_empty
    }

    /// Cumulative streams ended with CODE_REPAIR_UNAVAILABLE because
    /// a REPORT named a fragment of a unit at or below the released
    /// frontier (protocol.md, section 8.5).
    pub fn repair_errors(&self) -> usize {
        self.repair_errors
    }

    /// Cumulative streaming DATA frames encoded (design.md, N20).
    pub fn frames_built(&self) -> u64 {
        self.frames_built
    }

    /// Cumulative piece datagrams copied into the outbox cache (design.md, N20).
    /// Kept for the zero-copy gate: it must stay at zero once the
    /// cache is pooled (design.md, N16).
    pub fn datagram_clones(&self) -> u64 {
        self.datagram_clones
    }

    /// Cumulative stream ACK datagrams sent (design.md, N20).
    pub fn acks_sent(&self) -> u64 {
        self.acks_sent
    }

    /// Cumulative streaming piece datagrams sent (design.md, N20).
    pub fn data_sent(&self) -> u64 {
        self.data_sent
    }

    /// The grant state of one streaming outbox: (the highest unit the
    /// client has granted, the highest unit sent so far -- 0 if
    /// none). Unknown stream: `None`.
    pub fn outbox_grant(&self, peer: &B::Peer, request_id: u64) -> Option<(u32, u32)> {
        let outbox = self.outbox.get(&(peer.clone(), request_id))?;
        let sent_high = if outbox.next_to_send == 0 {
            0
        } else {
            outbox.index[outbox.next_to_send - 1].0
        };
        Some((outbox.granted_units, sent_high))
    }

    /// The highest unit the client has reported delivered (the GRANT
    /// for one streaming outbox. Unknown stream: `None`.
    pub fn outbox_released(&self, peer: &B::Peer, request_id: u64) -> Option<u32> {
        let outbox = self.outbox.get(&(peer.clone(), request_id))?;
        Some(outbox.released_units)
    }

    /// The bytes still held by the outbox for unsent fragments
    /// (protocol.md, section 8.6): unsent message bodies from the
    /// send cursor onward (plus any held push batch), counted as
    /// they would go out (reply header per fragment, at the peer's
    /// negotiated frame size -- the stride the outbox was built
    /// with). Sent fragments keep no second copy (their bytes live
    /// in pooled slots). Unknown stream: `None`.
    pub fn retained_payload_bytes(&self, peer: &B::Peer, request_id: u64) -> Option<usize> {
        let outbox = self.outbox.get(&(peer.clone(), request_id))?;
        let link = self.link_for(peer);
        let unsent_bytes = |msgs: &[Reply], skip_first: usize| -> usize {
            msgs.iter()
                .enumerate()
                .map(|(i, m)| {
                    let len = reply_fields(m).2.as_ref().len();
                    let remaining = if i == 0 { len.saturating_sub(skip_first) } else { len };
                    frag_count(remaining, link.frame_bytes()) * REPLY_HEADER_LEN + remaining
                })
                .sum()
        };
        let mut held_bytes = unsent_bytes(&outbox.messages[outbox.next_msg.min(outbox.messages.len())..], outbox.next_off);
        if let Some(held) = &outbox.held {
            held_bytes += unsent_bytes(held, 0);
        }
        Some(held_bytes)
    }
}
