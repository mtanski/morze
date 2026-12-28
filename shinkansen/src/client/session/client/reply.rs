use crate::client::session::Session;
use crate::client::session::stream_types::{StreamReceive, UnitFrag};
use crate::client::session::wire::{
    FRAME_FLAG_FIRST, FRAME_FLAG_LAST, FRAME_FLAG_UNIT_END, REPLY_HEADER_LEN, join_in_offset_order,
};
use crate::bearer::Bearer;
use crate::config::{GRANT_AHEAD_DEN, GRANT_AHEAD_NUM};
use crate::rpc::codec::decode_body;
use crate::rpc::dispatch::{Event, Reply, STATUS_OK};
use crate::rpc::frame::{Frame, FRAME_TYPE_DATA};
use crate::rpc::header::CLASS_BLK;
use crate::rpc::Op;

/// The finished-stream frontier memory's bound (C5, REVIEW.md R2):
/// request ids remembered for duplicate-release answers. A probe for
/// an id evicted here is swallowed as before; the outbox falls back
/// to its deadline expiry.
const FINISHED_GRANTS_MAX: usize = 4096;
use crate::rpc::wire::decode_datagram;

impl<B: Bearer> Session<B> {
    /// Client-side: match a reply by request id.
    ///
    /// A small reply (no open streaming receive for the id) completes
    /// the request; the reply is also the ack of the request packet.
    /// A streaming message is fed into the RPC's reassembler; whole
    /// messages are delivered in stream order as StreamChunk events,
    /// before the LAST one closes the RPC with StreamCompleted.
    ///
    /// No per-frame ACK is sent for bulk in v0 (protocol.md, section 8.5): the unit-bitmap
    /// REPORT (the repair timer) is bulk's only acknowledgement. The
    /// RPC completes when the
    /// LAST message is *delivered*, not when a datagram carrying LAST
    /// merely arrives (protocol.md, section 8.4). The last-message rule
    /// is pinned by the delivery tests in tests/units.rs.
    pub(in crate::client::session) fn handle_reply_path(
        &mut self,
        plain: &[u8],
        _packet_number: u64,
        now_ms: u64,
        events: &mut Vec<Event>,
        owned: Option<crate::bearer::OwnedRecv>,
    ) -> Option<crate::bearer::OwnedRecv> {
        let mut owned = owned;
        let datagram: &[u8] = owned.as_ref().map(|o| o.as_slice()).unwrap_or(plain);
        let Some((hdr, body)) = decode_datagram(datagram) else {
            self.malformed += 1;
            return owned;
        };
        let is_bulk = hdr.class == CLASS_BLK;
        let Some((frame, message)) = decode_body(FRAME_TYPE_DATA, body) else {
            self.malformed += 1;
            return owned;
        };
        if message.len() < REPLY_HEADER_LEN {
            self.malformed += 1;
            return owned;
        }
        let status = message[0];
        let code = u16::from_le_bytes([message[1], message[2]]);
        // The reply names the id: session(4) seq(4) in the low 8
        // bytes of the 16-byte field (the reserved tail is zero).
        let request_id = u64::from_le_bytes(message[3..11].try_into().unwrap());

        // Reply body as Bytes: zero-copy over the bearer's RX ring
        // handle for small replies and single-fragment stream units
        // (which do not park in the reassembler). Multi-fragment
        // stream units MUST copy out immediately so incomplete units
        // cannot pin the fixed-size io_uring RX provided-buffer ring
        // and deadlock reception (REVIEW.md R16: e.g. 1 MiB at MTU
        // 1500 is 745 fragments > 256 RX buffers, and 3x 1 MiB at MTU
        // 9000 is 354 > 256).
        let range_start = datagram.len() - message.len() + REPLY_HEADER_LEN;
        let range_end = datagram.len();
        let mut streaming = self.receiving.contains_key(&request_id);
        let single_frag = match &frame {
            Frame::Data { flags, .. } => {
                flags & FRAME_FLAG_FIRST != 0 && flags & FRAME_FLAG_UNIT_END != 0
            }
            _ => true,
        };
        // Reply framing decoupled from request framing: a small request
        // (submitted without pre-sending a GRANT or allocating a
        // StreamReceive) may receive a streamed (`CLASS_BLK`) reply.
        // Lazily register receive state on the first bulk packet so it
        // enters the normal reassembly/delivery/re-grant path without
        // stalling.
        if !streaming && is_bulk && !self.finished_grants.contains_key(&request_id) {
            if let Some(entry) = self.in_flight.get_mut(request_id) {
                if entry.op.is_small() {
                    let tag = entry.op.tag();
                    entry.op = Op::Streaming(tag);
                    self.small_in_flight = self.small_in_flight.saturating_sub(1);
                }
                let units = std::mem::take(&mut self.units_scratch);
                let mut recv = StreamReceive::new(units);
                let granted = self.link.initial_grant_units(self.limits.grant_bytes_max);
                recv.granted_units = granted as u32;
                recv.grant_len = granted as u32;
                recv.last_progress_ms = now_ms;
                self.receiving.insert(request_id, recv);
                streaming = true;
            }
        }
        let frame_bytes = if streaming && !single_frag {
            bytes::Bytes::copy_from_slice(&datagram[range_start..range_end])
        } else {
            let copied = if owned.is_none() {
                Some(bytes::Bytes::copy_from_slice(&message[REPLY_HEADER_LEN..]))
            } else {
                None
            };
            match owned.take() {
                Some(mut h) => {
                    if let Some(q) = self.bearer.frame_recycle_queue() {
                        h.set_recycle_queue(q);
                    }
                    bytes::Bytes::from_owner(h).slice(range_start..range_end)
                }
                None => copied.expect("copying-bearer body built above"),
            }
        };
        if !streaming {
            // C5 (REVIEW.md R2): a duplicate delivery for a stream the
            // client already finished -- the server is re-soliciting
            // the release GRANT whose datagram was lost (the release
            // probe re-sends the first piece of the first un-released
            // unit). Answer with the pure-release GRANT the finished
            // stream would have sent, once per received duplicate; the
            // server frees the outbox when it arrives. The remembered
            // frontiers are bounded: past the cap they are dropped
            // wholesale, and a probe for a forgotten id is answered
            // never (the outbox falls back to its deadline expiry).
            if let Some(&frontier) = self.finished_grants.get(&request_id) {
                self.send_grant(request_id, frontier + 1, 0, frontier);
                return owned;
            }
            // Small reply path. The reply is the acknowledgement of
            // the request packet.
            let reply = if status == STATUS_OK {
                Reply::Ok { body: frame_bytes }
            } else {
                Reply::Err {
                    code,
                    message: String::from_utf8_lossy(&frame_bytes[..]).into_owned(),
                }
            };
            // Known id only: the packet number is read out without
            // cloning the entry (design.md, N20), and the entry leaves the table
            // in one remove.
            //
            // A reply whose id is NOT in flight is a REPLAY of a
            // re-submitted request: the caller re-sent the same
            // logical request under a new id after a submit-side
            // NoCredit; the server's dedup replayed the STORED reply,
            // which names the ORIGINAL id. That reply must still free
            // the new submit's outstanding slot -- otherwise the slot
            // leaks and, once `cap` slots have leaked, every submit
            // NoCredits forever (the bench's held-back deadlock). The reply carries no new information for the
            // caller (the original completion was already delivered),
            // so free the slot and swallow it.
            if self.in_flight.get(request_id).is_none() {
                return owned;
            }
            // The reply is the acknowledgement (N15): it frees the
            // request's outstanding-cap slot (N24), so a parked
            // submit may go on the next round.
            self.small_in_flight = self.small_in_flight.saturating_sub(1);
            let packet = self.in_flight.packet_number(request_id).unwrap_or(0);
            self.sample_rtt_and_ack(request_id, packet, now_ms);
            events.push(Event::Completed { request_id, reply });
            return owned;
        }

        // Streaming path. The Frame::Data message_seq is the unit
        // number in the stream; offset and flags say which fragment
        // of that unit this datagram carries (protocol.md, section 8.2).
        let (message_seq, offset, first, last, unit_end) = match &frame {
            Frame::Data {
                message_seq,
                offset,
                flags,
                ..
            } => (
                *message_seq,
                *offset as usize,
                flags & FRAME_FLAG_FIRST != 0,
                flags & FRAME_FLAG_LAST != 0,
                flags & FRAME_FLAG_UNIT_END != 0,
            ),
            _ => (1, 0, false, false, false),
        };

        // Malformed checks BEFORE any state change: a bad fragment is
        // neither recorded, acked, nor fed to the reassembler
        // (protocol.md, section 8.2). The unit bound is computed in usize;
        // `offset` fits and body_len is small, no overflow. The bound
        // is this session's unit size: it follows the negotiated frame
        // size, the same bound the server's splitter enforced.
        let body_len = frame_bytes.len();
        let past_unit = offset.saturating_add(body_len) > self.unit_bytes()
            || (body_len == 0 && offset >= self.unit_bytes());
        if past_unit || (first && offset != 0) || (last && !unit_end) {
            self.malformed += 1;
            return owned;
        }

        // Past the stream's grant: drop, count malformed (protocol.md,
        // section 8.3 -- the grant replaced the fixed
        // 16-message cap).
        let granted = self.receiving.get(&request_id).map(|r| r.granted_units).unwrap_or(0);
        if message_seq > granted {
            self.malformed += 1;
            return owned;
        }

        // The datagram arrived: if it carries LAST, record that seq.
        // No ACK goes out (protocol.md, section 8.5): bulk's only acknowledgement is the
        // unit-bitmap REPORT.
        if last {
            // A LAST naming a unit at or below the delivered head is
            // the stream-truncation signal (protocol.md, section 8.5):
            // the server ended the stream with an error for a unit it
            // had already released -- the error travels as THAT
            // unit's single fragment, which the client has already
            // delivered past, so no later unit could ever carry the
            // LAST through the ordered delivery loop. The stream ends
            // HERE: the error unit is complete on arrival (one
            // FIRST | UNIT_END | LAST fragment), its label becomes the
            // final chunk (an already-delivered seq, distinguishable
            // by its error status), and the stream completes.
            // Recording last_seq backwards would only wedge the
            // reassembler behind a stale head.
            let delivered = self
                .receiving
                .get(&request_id)
                .map(|r| r.delivered_to)
                .unwrap_or(0);
            if message_seq <= delivered {
                let chunk = if status == STATUS_OK {
                    Reply::Ok { body: frame_bytes }
                } else {
                    Reply::Err {
                        code,
                        message: String::from_utf8_lossy(&frame_bytes[..]).into_owned(),
                    }
                };
                events.push(Event::StreamChunk {
                    request_id,
                    message_seq,
                    reply: chunk,
                });
                self.finish_stream(request_id, now_ms, events);
                return owned;
            }
            let recv = self.receiving.get_mut(&request_id).unwrap();
            recv.last_seq = Some(message_seq);
        } else {
            let delivered = self
                .receiving
                .get(&request_id)
                .map(|r| r.delivered_to)
                .unwrap_or(0);
            if message_seq <= delivered {
                // Duplicate fragment of an already-delivered unit (e.g.
                // from a release probe or resume_stream race): drop it
                // before touching `recv.units`, `last_arrival_ms`, or
                // `recv.stream` (inserting seq < next_seq into the
                // reassembler head-of-line blocks all later units).
                return owned;
            }
        }

        // The per-fragment arrival record (protocol.md, section 8.5):
        // bit i of `arrived` = fragment i arrived, where i is
        // offset / frame_bytes -- the negotiated frame size, the stride
        // the server cut the unit at. The STEP bitmap the reports
        // carry is DERIVED from these bits at report time
        // (`UnitFrag::step_bitmap`: bit k = step k, 16 KiB, fully
        // held; decision D6, REVIEW.md R1 step 4 (d)). The UNIT_END
        // fragment also fixes the unit's total byte length.
        {
            let idx = offset / self.link.frame_bytes();
            if idx >= 1024 {
                self.malformed += 1;
                return owned;
            }
            let recv = self.receiving.get_mut(&request_id).unwrap();
            let st = recv
                .units
                .entry(message_seq)
                .or_insert(UnitFrag {
                    arrived: [0; 16],
                    first_seen_ms: now_ms,
                    total_len: None,
                });
            st.arrived[idx / 64] |= 1 << (idx % 64);
            // REVIEW.md R25: the arrival clock the repair-report gate
            // reads -- a CLEAR step means "never arrived" only once
            // the arrivals have gone quiet (see `check_incomplete_units`).
            recv.last_arrival_ms = now_ms;
            if unit_end {
                st.total_len = Some(offset + body_len);
            }
        }
        // C5 (REVIEW.md R2): an END marker that PROVES the unit
        // incomplete -- the total is now known but some fragment of
        // it never arrived -- arms the report-at-once flag: the next
        // poll sends the REPORT without waiting out the repair
        // cadence, so the narrow step repair beats the server's
        // whole-piece release probe. (A unit that is in fact whole
        // arms nothing; the flag can therefore fire at most once per
        // genuine gap.)
        if unit_end {
            let frame_bytes = self.link.frame_bytes();
            let gap_proven = self
                .receiving
                .get(&request_id)
                .and_then(|r| r.units.get(&message_seq))
                .is_some_and(|u| !u.is_complete(frame_bytes));
            if gap_proven {
                self.receiving.get_mut(&request_id).unwrap().report_soon = true;
            }
        }

        // Feed the reassembler; deliver every unit that is now
        // complete and at the head, in order. The label (status,
        // code) of a unit is recorded from its FIRST fragment only:
        // the UNIT_END fragment's header carries the same request id
        // (that is what routed this datagram) but re-reading the
        // label from any fragment would let a forged or corrupted
        // tail relabel the message (protocol.md, section 8.4).
        let mut delivered: Vec<(u32, bytes::Bytes)> = {
            let recv = self.receiving.get_mut(&request_id).unwrap();
            if first {
                recv.set_label(message_seq, status, code);
            }
            // FIRST registers the unit with an unknown size; UNIT_END
            // supplies it as KNOWN (its offset + body length IS the
            // unit's total body size) -- including 0, so an empty
            // message completes on arrival with no stored frames (R24,
            // REVIEW.md R24). A single-fragment unit ends with the
            // size equal to its body length, exactly as before the 63 KiB fragment split.
            if first {
                recv.stream.start_message(message_seq, 0);
            }
            if unit_end {
                recv.stream.set_total(message_seq, offset + body_len);
            }
            recv.stream
                .add_frame(message_seq, offset, frame_bytes);
            recv.stream
                .poll_completed()
                .into_iter()
                .map(|msg| (msg.seq, join_in_offset_order(msg.frames)))
                .collect()
        };

        // Deliver everything the reassembler now holds that is complete
        // and at the head, not only what this datagram surfaced: a
        // gap-fill and a stalled buffer drain together, and the LAST
        // seq may have arrived before its predecessors.
        loop {
            let recv = self.receiving.get_mut(&request_id).unwrap();
            let Some(next) = recv.stream.poll_completed().pop() else {
                break;
            };
            delivered.push((next.seq, join_in_offset_order(next.frames)));
        }

        let mut finished = false;
        for (seq, body) in delivered {
            let (chunk, is_last, delivered_before) = {
                let recv = self.receiving.get_mut(&request_id).unwrap();
                let (msg_status, msg_code) = recv.label(seq);
                let chunk = if msg_status == STATUS_OK {
                    Reply::Ok { body }
                } else {
                    Reply::Err {
                        code: msg_code,
                        message: String::from_utf8_lossy(&body).into_owned(),
                    }
                };
                let delivered_before = recv.delivered_to;
                // The chunk goes to the caller by value; nothing is kept
                // here (design.md, N8).
                recv.delivered_to = seq;
                recv.prune_delivered();
                // Progress clock for the silence report.
                recv.last_progress_ms = now_ms;
                // Finish only when the LAST *message* is delivered, never
                // on its datagram's arrival.
                let is_last = recv.last_seq == Some(seq);
                (chunk, is_last, delivered_before)
            };
            // Re-grant (protocol.md, section 8.3): once at least GRANT_AHEAD_NUM /
            // GRANT_AHEAD_DEN of the outstanding grant has been delivered,
            // top up so the units granted-but-undelivered are at most the
            // grant length again. The stream is unbounded in length; the
            // client's memory per stream is bounded by the grant. The
            // rule reads the frontier as of before this delivery and
            // never fires on the final delivery: the stream is ending,
            // so units past it would never be sent.
            let (granted, grant_len) = {
                let r = self.receiving.get(&request_id).unwrap();
                (r.granted_units, r.grant_len)
            };
            let outstanding = granted.saturating_sub(delivered_before);
            let effective_len = if grant_len > 0 {
                self.apply_storage_pressure(grant_len as usize, 1) as u32
            } else {
                0
            };
            if !is_last
                && effective_len > 0
                && (outstanding == 0
                    || granted.saturating_sub(seq) == 0
                    || outstanding * GRANT_AHEAD_DEN as u32
                        <= effective_len * GRANT_AHEAD_NUM as u32)
            {
                let n = effective_len.saturating_sub(outstanding).max(1);
                // The delivered frontier rides this GRANT: one
                // datagram now does the window top-up and the
                // release the separate CREDIT frame used to send.
                self.send_grant(request_id, granted + 1, n as u16, delivered_before);
                if let Some(r) = self.receiving.get_mut(&request_id) {
                    r.granted_units = granted + n;
                }
            }
            events.push(Event::StreamChunk {
                request_id,
                message_seq: seq,
                reply: chunk,
            });
            if is_last {
                finished = true;
            }
        }

        if finished {
            self.finish_stream(request_id, now_ms, events);
        }
        owned
    }

    /// Close one streaming RPC: emit `StreamCompleted` with the count
    /// of messages delivered (they were already surfaced as
    /// `StreamChunk` events), free the receive state, return the
    /// request's packet credit and remove the in-flight entry.
    pub(in crate::client::session) fn finish_stream(&mut self, request_id: u64, now_ms: u64, events: &mut Vec<Event>) {
        let Some(mut recv) = self.receiving.remove(&request_id) else {
            return;
        };
        // The final release (no per-frame ACK in bulk): a pure-release
        // GRANT (n_units == 0) naming the delivered frontier, so the
        // server frees the tail frames without waiting for expiry.
        // The re-grant rule never fires on the final delivery, so no
        // window rides it. (The receive state is already removed, so
        // the grant carries no piggybacked bitmaps; the frontier
        // retire frees the frames directly.)
        self.send_grant(request_id, recv.delivered_to + 1, 0, recv.delivered_to);
        // C5 (REVIEW.md R2): remember the released frontier so a
        // duplicate delivery (the server's release probe) can be
        // answered with this GRANT again -- the grant datagram itself
        // can be lost, and nothing else would ever re-send it.
        if self.finished_grants.len() >= FINISHED_GRANTS_MAX {
            self.finished_grants.clear();
        }
        self.finished_grants.insert(request_id, recv.delivered_to);
        // The per-unit fragment map goes back to the session (protocol.md, section 8.5):
        // cleared for the next stream, keeping its capacity.
        let mut units = std::mem::take(&mut recv.units);
        units.clear();
        self.units_scratch = units;
        if let Some(packet) = self.in_flight.packet_number(request_id) {
            self.sample_rtt_and_ack(request_id, packet, now_ms);
        }
        events.push(Event::StreamCompleted {
            request_id,
            delivered: recv.delivered_to as usize,
        });
        // FIN ACK handled by the delivery batch above when the LAST
        // message is delivered; nothing extra to send here (one datagram,
        // one ack).
    }
}
