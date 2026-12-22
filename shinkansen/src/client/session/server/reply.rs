use crate::client::session::wire::{FRAME_FLAG_FIRST, FRAME_FLAG_LAST, FRAME_FLAG_UNIT_END, REPLY_HEADER_LEN};
use crate::client::session::Session;
use crate::bearer::Bearer;
use crate::rpc::dispatch::{CODE_EMPTY_STREAM, CODE_OVERLOADED, CODE_REPAIR_UNAVAILABLE, STATUS_ERROR};
use crate::rpc::header::CLASS_BLK;
use reactor_core::trace;
use reactor_core::trace::Ev;

impl<B: Bearer> Session<B> {
    /// Send the stream-ending error for one unit the client reported
    /// a fragment of that the server has already released (protocol.md,
    /// section 8.5): the error travels as that unit's single fragment (FIRST |
    /// UNIT_END | LAST), numbered but uncharged -- the stream is
    /// ending, so no window credit is taken and nothing is cached.
    #[allow(dead_code)]
    pub(in crate::client::session) fn send_unit_error(&mut self, source: &B::Peer, request_id: u64, unit: u32) {
        self.send_unit_error_with(source, request_id, unit, CODE_REPAIR_UNAVAILABLE, b"unit no longer retained");
    }

    /// A pushed stream whose producer closed its channel without ever
    /// sending (protocol.md, section 8.7): refused the way a finished empty list is, as the
    /// stream's single unit, so the client completes with the error
    /// instead of waiting forever.
    pub(in crate::client::session) fn send_unit_empty(&mut self, source: &B::Peer, request_id: u64) {
        self.send_unit_error_with(source, request_id, 1, CODE_EMPTY_STREAM, b"empty stream");
    }

    /// The one implementation behind the stream-ending errors: an
    /// error reply as `unit`'s single fragment (FIRST | UNIT_END |
    /// LAST), numbered but uncharged.
    pub(in crate::client::session) fn send_unit_error_with(
        &mut self,
        source: &B::Peer,
        request_id: u64,
        unit: u32,
        code: u16,
        text: &[u8],
    ) {
        // Reply header on the stack; single-pass datagram build
        // (build_data_datagram). Numbering-only packet in the
        // helper: the stream is ending, so no flow credit is
        // charged (like a control frame).
        let mut prefix = [0u8; REPLY_HEADER_LEN];
        prefix[0] = STATUS_ERROR;
        prefix[1..3].copy_from_slice(&code.to_le_bytes());
        // Id: session(4) seq(4) in the low 8 bytes (sequential-ids.md).
        prefix[3..].copy_from_slice(&request_id.to_le_bytes());
        let packet_number = self.flow.next_packet();
        self.build_data_datagram(
            packet_number,
            CLASS_BLK,
            request_id >> 32,
            1,
            unit,
            0,
            (REPLY_HEADER_LEN + text.len()) as u32,
            FRAME_FLAG_FIRST | FRAME_FLAG_UNIT_END | FRAME_FLAG_LAST,
            &prefix,
            text,
        );
        self.frames_built += 1;
        self.queue_scratch(source);
        self.sent += 1;
        self.data_sent += 1;
    }

    /// The shed-level stream end (design.md, N16): identical to `send_unit_error`
    /// except the code is `CODE_OVERLOADED` and the message is
    /// `pool pressure`. The error travels as one fragment (FIRST |
    /// UNIT_END | LAST), numbered but uncharged, and the client
    /// completes the stream with it.
    pub(in crate::client::session) fn send_unit_overloaded(&mut self, source: &B::Peer, request_id: u64, unit: u32) {
        self.send_unit_error_with(source, request_id, unit, CODE_OVERLOADED, b"pool pressure");
    }

    /// Whether a reply body is too large for one datagram and must
    /// be streamed: strictly above the single-reply body max -- the
    /// peer's frame size (the reply header rides inside it) or the
    /// bearer's largest datagram less the datagram, frame and reply
    /// headers, whichever is smaller. Checked where a handler's
    /// outcome enters: the `Reply` arm of both the synchronous and
    /// the deferred path used to call `send_reply` with any size,
    /// and `send_reply` builds ONE datagram -- over the limit the
    /// kernel refused it (EMSGSIZE), the session counted it sent,
    /// and the request stalled to its deadline on every retry.
    pub(in crate::client::session) fn reply_needs_stream(&self, peer: &B::Peer, body_len: usize) -> bool {
        self.link_for(peer)
            .reply_needs_stream(body_len, self.bearer.max_packet())
    }

    /// Build and send a reply datagram to the request's source. The
    /// send is queued (inside `poll` into the round's TX outbox,
    /// outside it flushed at once) and counted as sent -- there is no
    /// failure signal to return under the optimistic accounting. The
    /// three buffers are reused across sends (cleared, never shrunk).
    /// The body MUST fit one datagram: callers check
    /// `reply_needs_stream` first and route an oversize body through
    /// `complete_stream` as a one-message stream.
    pub(in crate::client::session) fn send_reply(
        &mut self,
        source: &B::Peer,
        request_id: u64,
        status: u8,
        code: u16,
        body: &[u8],
    ) {
        // A plain reply never creates the outbox an early grant
        // seeds: reap the entry here or it leaks one slot per
        // streamed submit until EARLY_GRANTS_MAX drops later
        // grants on the floor (wedging deferred streams at seed 0).
        self.early_grants.remove(&(source.clone(), request_id));
        // Reply header on the stack (status | code | id); the body
        // is written exactly once, into the datagram scratch
        // (build_data_datagram) -- no message/frame intermediates.
        let mut prefix = [0u8; REPLY_HEADER_LEN];
        prefix[0] = status;
        prefix[1..3].copy_from_slice(&code.to_le_bytes());
        prefix[3..].copy_from_slice(&request_id.to_le_bytes());
        // 0x07 = FIRST | UNIT_END | LAST: a small reply is also a
        // one-fragment unit, and a streaming refusal sent through
        // here must satisfy the client's rule that LAST sits on a
        // UNIT_END fragment. The small path never inspects flags.
        let packet_number = self.flow.next_packet();
        self.build_data_datagram(
            packet_number,
            0,
            request_id >> 32,
            1,
            1,
            0,
            (REPLY_HEADER_LEN + body.len()) as u32,
            0x07,
            &prefix,
            body,
        );
        if self.in_poll {
            self.queue_scratch(source);
        } else {
            // Outside a poll round the send is immediate: the scratch
            // goes straight to the bearer, no clone (design.md, N24
            // profiling: one heap copy per reply eliminated). The
            // bearer borrow is taken last so the scratch borrow ends
            // first. A refused immediate send (TX slots full) falls
            // back to the outbox -- the flush machinery retries it
            // next round instead of dropping the reply (deferred
            // completions drain in bursts that can exceed the TX
            // ring between polls).
            let batch = [(source.clone(), self.send_datagram.as_slice())];
            let n = match self.bearer.send_batch(&batch) {
                Ok(n) => n,
                Err(_) => {
                    self.send_errors += 1;
                    if let Some(t) = &self.trace {
                        trace!(t, Ev::Tx, request_id, 0, 1);
                    }
                    0
                }
            };
            if n == 0 {
                self.queue_scratch(source);
            }
        }
        self.sent += 1;
    }
}
