use crate::client::session::stream_types::StreamReceive;
use crate::client::session::wire::{FRAME_FLAG_FIRST, FRAME_FLAG_LAST, FRAME_FLAG_UNIT_END, request_datagram_len};
use crate::client::session::{Direction, HandshakeState, Session, SubmitError};
use crate::bearer::Bearer;
use crate::rpc::{
    codec::encode_frame,
    dispatch::{InFlight, Mutability},
    frame::{Frame, FRAME_TYPE_DATA},
    header::{Header, HeaderSpec, CLASS_BLK, HEADER_LEN, VER},
    request::{RequestHeader, REQUEST_HEADER_LEN},
    wire::encode_datagram,
    Op,
};

impl InFlight {
    #[allow(clippy::too_many_arguments)]
    fn new(
        request_id: u64,
        packet_number: u64,
        op: Op,
        deadline_ms: u64,
        payload: bytes::Bytes,
        flags: u8,
        tenant: u64,
        epoch: u64,
        now_ms: u64,
        stamp_us: u64,
    ) -> Self {
        Self {
            request_id,
            packet_number,
            op,
            deadline_ms,
            payload,
            message_seq: 1,
            flags,
            tenant,
            epoch,
            sent_ms: now_ms,
            original_sent_ms: now_ms,
            sent_us: stamp_us,
            original_sent_us: stamp_us,
            retransmitted: false,
            asm_bitmap: None,
            asm_prev_bitmap: None,
            asm_probes: 0,
            asm_bitmap_ms: 0,
            asm_repeat_ms: 0,
            asm_repeat_shift: 0,
        }
    }
}

impl<B: Bearer> Session<B> {
    /// Abandon one in-flight request: the in-flight entry and its flow
    /// credit go, a streaming RPC's receive state goes with them. A
    /// reply that arrives later is dropped like any late reply
    /// (protocol.md, section 7: "on deadline: TimedOut; the request is
    /// abandoned"). Returns false when the id is not in flight.
    /// This is what a caller gives up when its own clock says the
    /// deadline passed while the session's clock has not run.
    pub fn cancel(&mut self, request_id: u64) -> bool {
        let Some(entry) = self.in_flight.remove(request_id) else {
            return false;
        };
        self.flow.retire_send(entry.packet_number);
        if entry.op.is_small() {
            self.small_in_flight = self.small_in_flight.saturating_sub(1);
        }
        if let Some(mut recv) = self.receiving.remove(&request_id) {
            let mut units = std::mem::take(&mut recv.units);
            units.clear();
            self.units_scratch = units;
        }
        true
    }

    /// Mint the next sequential request id (sequential-ids.md):
    /// session id in the high 32 bits, per-session counter in the low
    /// 32. No randomness: the server assigned the session at HELLO, so
    /// cross-client collisions are impossible; the wrap path is
    /// re-HELLO (4 billion requests per session).
    pub(in crate::client::session) fn mint_request_id(&mut self) -> u64 {
        // Sequential per-session id (sequential-ids.md): session in
        // the high 32 bits, seq counter in the low 32. The window on
        // the server dedups by seq; the wrap path re-HELLOs.
        let seq = self.seq_counter;
        self.seq_counter = self.seq_counter.wrapping_add(1);
        let id = ((self.id as u64) << 32) | seq as u64;
        if seq == u32::MAX {
            // That was the last seq of this session: the next
            // submit must re-HELLO for a fresh session number
            // (seq restarts at 0, which the wrap above already
            // produced). In-flight requests under the old id are
            // unaffected -- replies match by full request id.
            self.handshake = HandshakeState::Unassigned;
            self.next_hello_ms = 0;
        }
        id
    }

    /// Build one request datagram: the 64-byte RPC header and the
    /// payload in one DATA frame under `packet_number`. Shared by the
    /// submit paths and the retransmit path (protocol.md, section 7). The build buffers are the session's scratch, reused
    /// across sends; the returned datagram is a fresh copy of the
    /// finished bytes (design.md, N20: the steady-state build is allocation-free;
    /// the send copy is what leaves the session).
    #[allow(clippy::too_many_arguments)]
    pub(in crate::client::session) fn build_request_datagram(
        &mut self,
        op: u8,
        tenant: u64,
        epoch: u64,
        request_id: u64,
        absolute_deadline: u64,
        payload_len: usize,
        payload: &[u8],
        packet_number: u64,
        resume_point: u64,
        flags: u8,
    ) -> Vec<u8> {
        let message = &mut self.send_message;
        message.clear();
        message.reserve(REQUEST_HEADER_LEN + payload.len());
        let mut hdr = RequestHeader::new(
            op,
            tenant,
            epoch,
            request_id,
            absolute_deadline,
            payload_len as u32,
            [0u8; 16],
        );
        hdr.flags |= flags;
        hdr.set_resume_point(resume_point);
        let hdr_start = message.len();
        hdr.encode(message);
        let hdr_len = message.len() - hdr_start;
        debug_assert_eq!(hdr_len, REQUEST_HEADER_LEN);
        message.extend_from_slice(payload);

        let body = &mut self.send_frame;
        body.clear();
        body.reserve(17 + message.len());
        encode_frame(
            &Frame::Data {
                stream_id: 1,
                message_seq: 1,
                offset: 0,
                size: message.len() as u32,
                flags: FRAME_FLAG_FIRST | FRAME_FLAG_LAST,
            },
            message,
            body,
        );
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_DATA,
            flags: 0,
            length: 0,
            class: 0,
            hlen: 0,
            session_id: self.id as u64,
            packet_number,
        });
        let datagram = &mut self.send_datagram;
        datagram.clear();
        datagram.reserve(HEADER_LEN + body.len());
        encode_datagram(&header, body, datagram);
        // Hand the scratch to the caller by swapping in a pooled
        // buffer: zero-copy (the scratch keeps the pooled alloc
        // for the next build, which clears before writing).
        let mut out = self.take_tx();
        std::mem::swap(&mut out, &mut self.send_datagram);
        out
    }

    /// Unified request submit: automatically selects single-frame
    /// (small) or fragmented (streamed) request framing based on
    /// `payload.len()` vs the negotiated frame size and bearer limit.
    ///
    /// Reply framing is decoupled from request framing: a small
    /// request carries `FLAG_IMPLICIT_GRANT`, so if the server responds
    /// with a streamed reply (e.g. a body larger than one frame or a
    /// streaming handler), the server seeds an initial grant window
    /// and the client registers `StreamReceive` lazily on the first
    /// `CLASS_BLK` reply packet instead of stalling.
    #[allow(clippy::too_many_arguments)]
    pub fn submit(
        &mut self,
        op: u8,
        tenant: u64,
        epoch: u64,
        payload: &[u8],
        mutability: Mutability,
        deadline_ms: u64,
        now_ms: u64,
    ) -> Result<u64, SubmitError> {
        let idempotent = mutability.is_idempotent();
        let datagram_len = request_datagram_len(payload.len());
        if self.link.fits_one_frame(payload.len() + REQUEST_HEADER_LEN)
            && datagram_len <= self.bearer.max_packet()
        {
            self.submit_small(op, tenant, epoch, payload, deadline_ms, now_ms, idempotent)
        } else {
            self.submit_stream_idempotent(
                op,
                tenant,
                epoch,
                payload,
                deadline_ms,
                now_ms,
                idempotent,
            )
        }
    }

    /// Submit a small request. Returns the request id on success.
    ///
    /// `deadline_ms` is a relative duration; `0` means "no deadline".
    /// The wire carries the absolute deadline (`now_ms + deadline_ms`).
    #[allow(clippy::too_many_arguments)]
    pub fn submit_small(
        &mut self,
        op: u8,
        tenant: u64,
        epoch: u64,
        payload: &[u8],
        deadline_ms: u64,
        now_ms: u64,
        idempotent: bool,
    ) -> Result<u64, SubmitError> {
        if self.direction != Direction::Client {
            return Err(SubmitError::WrongDirection);
        }
        let destination = self.destination.clone().ok_or(SubmitError::NoDestination)?;
        // Handshake gate (protocol.md, section 5): no session id,
        // no minting -- a refused submit burns nothing, and poll
        // is already driving the HELLO exchange.
        if self.handshake != HandshakeState::Established {
            return Err(SubmitError::Handshake);
        }

        // Absolute deadline on the wire; 0 means "none".
        let absolute_deadline = crate::config::absolute_deadline_ms(now_ms, deadline_ms);

        let datagram_len = request_datagram_len(payload.len());
        // One datagram, one frame: the request header and the payload
        // ride the DATA frame body, whose cap is the session's frame
        // size (REVIEW.md R1: a frame never exceeds the path MTU --
        // at a negotiated 9k-MTU session a larger small request is
        // refused, not IP-fragmented). The bearer bound stays: a
        // datagram the bearer's buffers cannot hold is refused too.
        if !self.link.fits_one_frame(payload.len() + REQUEST_HEADER_LEN)
            || datagram_len > self.bearer.max_packet()
        {
            return Err(SubmitError::TooLarge);
        }

        // The outstanding cap (design.md, N24): the server will hold
        // at most `max_outstanding_smalls` un-replied small requests
        // of this session; past it the request PARKS here instead of
        // going on the wire into a receive buffer that may overflow.
        // `NoCredit` is transient by contract -- every completed small
        // reply frees its slot, and the caller re-submits on a later
        // round (the bench client's held-back model). Nothing is
        // dropped, so no PTO recovery cycle starts.
        // The effective cap: the receiver's advertised limit (it
        // knows its own queue; we do not guess) under the configured
        // ceiling.
        let cap = self
            .advertised_smalls
            .min(self.limits.max_outstanding_smalls);
        if self.small_in_flight >= cap {
            return Err(SubmitError::NoCredit);
        }

        let packet_number = self.flow_send(datagram_len)?;
        let request_id = self.mint_request_id();

        let flags = RequestHeader::FLAG_IMPLICIT_GRANT
            | if idempotent {
                RequestHeader::FLAG_IDEMPOTENT
            } else {
                0
            };
        let datagram = self.build_request_datagram(
            op,
            tenant,
            epoch,
            request_id,
            absolute_deadline,
            payload.len(),
            payload,
            packet_number,
            0,
            flags,
        );

        let stamp_us = self.stamp_us(now_ms);
        self.in_flight.insert(InFlight::new(
            request_id,
            packet_number,
            Op::Small(op),
            absolute_deadline,
            bytes::Bytes::copy_from_slice(payload),
            flags,
            tenant,
            epoch,
            now_ms,
            stamp_us,
        ));

        self.small_in_flight += 1;
        // Optimistic accounting: the datagram is queued,
        // not yet confirmed by the bearer. A refused datagram is
        // indistinguishable from wire loss -- recovery re-sends it,
        // the dedup replays, and the request completes exactly once.
        // There is no send error any more, so the old rollback
        // (in-flight entry, flow credit) is dead code.
        self.queue_send(datagram, &destination);
        self.sent += 1;
        Ok(request_id)
    }

    /// Submit a streaming request: one request, a credited stream of
    /// reply messages (protocol.md, section 8.1). The reply messages
    /// surface as `Event::StreamChunk` as each arrives, in stream
    /// order; `Event::StreamCompleted` fires when the LAST one is
    /// delivered. The request datagram itself is identical to a small
    /// request; the op tag distinguishes it.
    pub fn submit_stream(
        &mut self,
        op: u8,
        tenant: u64,
        epoch: u64,
        payload: &[u8],
        deadline_ms: u64,
        now_ms: u64,
    ) -> Result<u64, SubmitError> {
        self.submit_stream_idempotent(op, tenant, epoch, payload, deadline_ms, now_ms, false)
    }

    /// Like [`Self::submit_stream`], with an explicit `idempotent`
    /// flag on the request header. An idempotent streamed request
    /// whose reply is streamed is NOT cached in the server's dedup
    /// byte budget; a duplicate/re-send re-executes cleanly instead
    /// of returning `CODE_REPAIR_UNAVAILABLE` (0x0ff5).
    #[allow(clippy::too_many_arguments)]
    pub fn submit_stream_idempotent(
        &mut self,
        op: u8,
        tenant: u64,
        epoch: u64,
        payload: &[u8],
        deadline_ms: u64,
        now_ms: u64,
        idempotent: bool,
    ) -> Result<u64, SubmitError> {
        if self.direction != Direction::Client {
            return Err(SubmitError::WrongDirection);
        }
        let destination = self.destination.clone().ok_or(SubmitError::NoDestination)?;
        // Handshake gate (protocol.md, section 5), as in
        // submit_small: refuse before any mint or flow charge.
        if self.handshake != HandshakeState::Established {
            return Err(SubmitError::Handshake);
        }

        let absolute_deadline = if deadline_ms == 0 {
            0
        } else {
            now_ms.saturating_add(deadline_ms)
        };

        let datagram_len = request_datagram_len(payload.len());
        // One datagram when it fits ONE FRAME at the session's frame
        // size (REVIEW.md R1: a frame never exceeds the path MTU; the
        // fragmented path cuts at the same bound) and the bearer's
        // buffers (the common streamed call: small request, streamed
        // reply); fragmented bulk-class datagrams the server
        // reassembles when it does not (send_request_fragments). Both
        // paths register the same in-flight and receive state below
        // and retain the payload for fragment retransmit (loss/PTO
        // resend re-fragments it; the retained copy is bounded by the
        // flow window). The request id is minted only AFTER the flow
        // charge succeeds, in both paths: a NoCredit refusal must not
        // burn a sequence number (the server window would strand
        // every later seq behind the burned gap).
        let (request_id, packet_number, stored_payload) =
            if self.link.fits_one_frame(payload.len() + REQUEST_HEADER_LEN)
                && datagram_len <= self.bearer.max_packet()
            {
                // The request travels the latency class: it takes a flow
                // credit like any small RPC (protocol.md, section 7).
                let packet_number = self.flow_send(datagram_len)?;
                let request_id = self.mint_request_id();
                let datagram = self.build_request_datagram(
                    op,
                    tenant,
                    epoch,
                    request_id,
                    absolute_deadline,
                    payload.len(),
                    payload,
                    packet_number,
                    0,
                    if idempotent {
                        RequestHeader::FLAG_IDEMPOTENT
                    } else {
                        0
                    },
                );
                self.queue_send(datagram, &destination);
                self.sent += 1;
                (request_id, packet_number, bytes::Bytes::copy_from_slice(payload))
            } else {
                // Fragmented bound: one unit of payload plus the
                // request-header slack (a unit-sized block plus its id
                // prefix must fit -- the unit bound governs reply
                // bodies; the request message gets the same bound
                // plus one header). The unit is `UNIT_BYTES` at every
                // MTU (REVIEW.md R1 step 4, decision D6).
                if payload.len() > self.link.max_request_body() {
                    return Err(SubmitError::TooLarge);
                }
                if self.link.request_fragment_size(self.bearer.max_packet()).is_none() {
                    return Err(SubmitError::TooLarge);
                }
                let first_packet = self.flow_send(datagram_len)?;
                let request_id = self.mint_request_id();
                let first = self.send_request_fragments(
                    op,
                    tenant,
                    epoch,
                    request_id,
                    absolute_deadline,
                    payload,
                    &destination,
                    first_packet,
                    idempotent,
                )?;
                (request_id, first, bytes::Bytes::copy_from_slice(payload))
            };

        let stamp_us = self.stamp_us(now_ms);
        self.in_flight.insert(InFlight::new(
            request_id,
            packet_number,
            Op::Streaming(op),
            absolute_deadline,
            stored_payload,
            if idempotent {
                RequestHeader::FLAG_IDEMPOTENT
            } else {
                0
            },
            tenant,
            epoch,
            now_ms,
            stamp_us,
        ));

        // The explicit grant for the reply stream lands with the
        // receive state (protocol.md, section 8.3). The per-unit fragment map
        // (protocol.md, section 8.5) is the session's recycled one: it comes back when the
        // stream completes.
        let units = std::mem::take(&mut self.units_scratch);
        self.receiving.insert(request_id, StreamReceive::new(units));

        // The explicit grant of the stream's initial units
        // (protocol.md, section 8.3): whole units, at least one. The
        // server sends only granted units, so the grant must
        // be on the wire before its outbox can pump. The unit is
        // `UNIT_BYTES` at every MTU (decision D6), so the same byte
        // budget names the same number of units whatever the path.
        let base_granted = self.link.initial_grant_units(self.limits.grant_bytes_max) as usize;
        let granted = self.apply_storage_pressure(base_granted, 1) as u16;
        self.send_grant(request_id, 1, granted, 0);
        let recv = self.receiving.get_mut(&request_id).unwrap();
        recv.granted_units = granted as u32;
        recv.grant_len = granted as u32;
        recv.last_progress_ms = now_ms;
        Ok(request_id)
    }

    /// Fragmented streamed request: split `payload` across
    /// bulk-class DATA datagrams the server reassembles into one
    /// unit (message_seq 1, body offsets). The first fragment
    /// carries the request header; continuations carry the request
    /// id as an 8-byte prefix so the server can route them to the
    /// assembly (frame headers carry no request id). Fragments
    /// encode straight from the caller's slice into pooled
    /// datagram buffers -- zero-copy on the send side, no payload
    /// retained. Returns the first fragment's charged packet
    /// number (the in-flight entry's release key).
    #[allow(clippy::too_many_arguments)] // submit parameters, forwarded
    pub(in crate::client::session) fn send_request_fragments(
        &mut self,
        op: u8,
        tenant: u64,
        epoch: u64,
        request_id: u64,
        absolute_deadline: u64,
        payload: &[u8],
        destination: &B::Peer,
        first_packet: u64,
        idempotent: bool,
    ) -> Result<u64, SubmitError> {
        let ranges = [(0u32, payload.len() as u32)];
        self.send_fragment_ranges(
            op,
            tenant,
            epoch,
            request_id,
            absolute_deadline,
            payload,
            &ranges,
            destination,
            first_packet,
            idempotent,
        )
    }

    /// Fragmented send over explicit payload ranges (the
    /// whole-payload send is the single range [0, len)): the
    /// retransmit path uses this for per-fragment repair -- only
    /// the assembly's uncovered units go back on the wire.
    /// Header/flag/packet rules are exactly the whole-send ones,
    /// applied per range: FRAME_FLAG_FIRST rides the offset-0
    /// fragment, UNIT_END|LAST the fragment ending the payload,
    /// and the charged first packet rides offset 0 when present.
    #[allow(clippy::too_many_arguments)] // submit parameters + ranges, forwarded
    pub(in crate::client::session) fn send_fragment_ranges(
        &mut self,
        op: u8,
        tenant: u64,
        epoch: u64,
        request_id: u64,
        absolute_deadline: u64,
        payload: &[u8],
        ranges: &[(u32, u32)],
        destination: &B::Peer,
        first_packet: u64,
        idempotent: bool,
    ) -> Result<u64, SubmitError> {
        // Fragment size: the largest payload one bulk fragment
        // datagram can carry. Assembly is by offset on the receiver,
        // so any size is legal; fewer, larger datagrams is strictly
        // less per-packet machinery. Three bounds, the tightest wins:
        // - the bearer's datagram buffer, less the first fragment's
        //   full header set (36 + 17 + the 64-byte request header);
        //   later fragments carry an 8-byte prefix and fit inside it;
        // - the frame size (REVIEW.md R1: the loopback 63 KiB cap
        //   until the handshake negotiates otherwise);
        // - the PATH MTU, less the IP/UDP headers (28) and that same
        //   header set: one fragment datagram must fit the path whole
        //   (decision D1 -- no IP fragmentation). At the loopback MTU
        //   this third bound is slack and the cut stays the byte-
        //   exact 63 KiB; at MTU 9000 it binds (8855, first datagram
        //   exactly path_mtu - 28).
        let frag = self
            .link
            .request_fragment_size(self.bearer.max_packet());
        // The first fragment (request header + frag payload) must
        // fit the bearer's datagram bound, or fragmentation cannot
        // make progress on this bearer at all -- `None` above.
        let Some(frag) = frag else {
            return Err(SubmitError::TooLarge);
        };
        let mut hdr_buf = self.take_tx();
        let mut hdr = RequestHeader::new(
            op,
            tenant,
            epoch,
            request_id,
            absolute_deadline,
            payload.len() as u32,
            [0u8; 16],
        );
        if idempotent {
            hdr.set_idempotent();
        }
        hdr.encode(&mut hdr_buf);
        let rid_prefix = request_id.to_le_bytes();
        // The caller already charged the whole message to the flow
        // window (first_packet); the remaining fragments are
        // numbering-only. Charging per fragment would leak the
        // window: bulk has no per-frame ACKs to release them.
        for &(start, end) in ranges {
            let mut offset = start as usize;
            let end = end as usize;
            while offset < end {
                let take = frag.min(end - offset);
                let last = offset + take == payload.len();
                let first = offset == 0;
                let flags = if first {
                    FRAME_FLAG_FIRST
                } else {
                    0
                } | if last {
                    FRAME_FLAG_UNIT_END | FRAME_FLAG_LAST
                } else {
                    0
                };
                let prefix: &[u8] = if first { &hdr_buf[..] } else { &rid_prefix[..] };
                let pkt = if first {
                    first_packet
                } else {
                    self.flow.next_packet()
                };
                self.build_data_datagram(
                    pkt,
                    CLASS_BLK,
                    request_id >> 32,
                    1,
                    1,
                    offset as u32,
                    (prefix.len() + take) as u32,
                    flags,
                    prefix,
                    &payload[offset..offset + take],
                );
                self.queue_scratch(destination);
                self.sent += 1;
                offset += take;
            }
        }
        self.push_tx(hdr_buf);
        Ok(first_packet)
    }
}
