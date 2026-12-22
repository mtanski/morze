//! A stream: ordered delivery of messages, independent of every other
//! stream on the same flow. One lost fragment stalls one message and no
//! other. v0 tracks messages as a list of frames; delivery is in
//! sequence order, only when the full message has arrived.

#[derive(Clone, Debug)]
pub struct StreamMessage {
    pub seq: u32,
    pub size: usize,
    /// Whether `size` is authoritative. A message registers with
    /// `size` 0 and this false -- 0 is the UNKNOWN sentinel, a
    /// fragment-bearing stream cannot say "empty" at its first
    /// fragment. Only the unit-end fragment fixes the total
    /// (`set_total`), and it may fix 0: a known-empty message.
    pub size_known: bool,
    /// (offset, payload) frames in any order; the caller merges them
    /// back into the final byte stream.
    pub frames: Vec<(usize, bytes::Bytes)>,
}

impl StreamMessage {
    /// The total bytes in the stored frames.
    pub fn received(&self) -> usize {
        self.frames.iter().map(|(_, p)| p.len()).sum()
    }

    /// True when the message's total is known AND the frames, taken
    /// as a union of ranges, cover every byte of the message from 0
    /// to `size`. A known-empty message (total 0, R24) is complete
    /// with no stored frames: zero bytes are covered by zero frames.
    pub fn is_complete(&self) -> bool {
        if !self.size_known {
            return false;
        }
        if self.size == 0 {
            return true;
        }
        if self.frames.is_empty() {
            return false;
        }
        // Build coverage intervals, clipped to [0, size), sorted by start.
        let mut intervals: Vec<(usize, usize)> = self
            .frames
            .iter()
            .filter_map(|(off, p)| {
                let start = *off;
                let end = (*off + p.len()).min(self.size);
                if end > start { Some((start, end)) } else { None }
            })
            .collect();
        intervals.sort_by_key(|&(o, _)| o);
        let mut covered = 0usize;
        for (offset, end) in intervals {
            if offset > covered {
                // Bytes `covered..offset` never arrived.
                return false;
            }
            if end > covered {
                covered = end;
            }
        }
        covered >= self.size
    }
}

#[derive(Debug)]
pub struct Stream {
    pub id: u32,
    pub next_seq: u32,
    messages: Vec<StreamMessage>,
}

impl Stream {
    pub fn new(id: u32) -> Self {
        Self {
            id,
            next_seq: 1,
            messages: Vec::new(),
        }
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    /// Register a message with its expected total size. A `total_size`
    /// of 0 means UNKNOWN, never empty: the authoritative total only
    /// ever comes from the unit-end fragment (`set_total`), which may
    /// declare 0. A nonzero total here is already authoritative -- the
    /// caller that knows it knows it. If the message is already known,
    /// refresh the size only while it is unknown.
    pub fn start_message(&mut self, seq: u32, total_size: usize) {
        if seq < self.next_seq {
            return;
        }
        if let Some(m) = self.messages.iter_mut().find(|m| m.seq == seq) {
            if !m.size_known && total_size > 0 {
                m.size = total_size;
                m.size_known = true;
            }
            return;
        }
        self.messages.push(StreamMessage {
            seq,
            size: total_size,
            size_known: total_size > 0,
            frames: Vec::new(),
        });
    }

    /// The unit-end fragment's authoritative total for a message: its
    /// `offset` + body length IS the total body size (protocol.md,
    /// section 8.2), and it marks the size KNOWN whatever the value --
    /// a total of 0 is a known-empty message, complete on arrival with
    /// no stored frames (R24). Registers the message if unseen.
    pub fn set_total(&mut self, seq: u32, total: usize) {
        if seq < self.next_seq {
            return;
        }
        let idx = match self.messages.iter().position(|m| m.seq == seq) {
            Some(i) => i,
            None => {
                self.messages.push(StreamMessage {
                    seq,
                    size: total,
                    size_known: true,
                    frames: Vec::new(),
                });
                return;
            }
        };
        let m = &mut self.messages[idx];
        m.size = total;
        m.size_known = true;
        // R15: clip any already-stored frames to [0, total).
        m.frames.retain_mut(|(off, payload)| {
            if *off >= total {
                return false;
            }
            let max_len = total - *off;
            if payload.len() > max_len {
                *payload = payload.slice(..max_len);
            }
            true
        });
    }

    /// Record a frame of a message. A frame fully contained in an
    /// already-stored frame is dropped, so duplicate retransmits are
    /// safe and the stored set stays small.
    pub fn add_frame(
        &mut self,
        seq: u32,
        offset: usize,
        payload: impl Into<bytes::Bytes>,
    ) {
        if seq < self.next_seq {
            return;
        }
        let payload = payload.into();
        let idx = match self.messages.iter().position(|m| m.seq == seq) {
            Some(i) => i,
            None => {
                self.messages.push(StreamMessage {
                    seq,
                    size: 0,
                    size_known: false,
                    frames: Vec::new(),
                });
                self.messages.len() - 1
            }
        };
        let msg = &mut self.messages[idx];
        let payload = if msg.size_known {
            if offset >= msg.size {
                return;
            }
            let max_len = msg.size - offset;
            if payload.len() > max_len {
                payload.slice(..max_len)
            } else {
                payload
            }
        } else {
            payload
        };
        let len = payload.len();
        if len == 0 {
            return;
        }
        let contained = msg.frames.iter().any(|(o, p)| {
            offset >= *o && offset + payload.len() <= *o + p.len()
        });
        if !contained {
            msg.frames.push((offset, payload));
        }
    }

    /// Drain completed messages in stream order. Only messages at the
    /// head of the stream that are complete are delivered; a
    /// non-complete message blocks the head and is not delivered.
    pub fn poll_completed(&mut self) -> Vec<StreamMessage> {
        self.messages.retain(|m| m.seq >= self.next_seq);
        self.messages.sort_by_key(|m| m.seq);
        let mut delivered = Vec::new();
        while let Some(first) = self.messages.first() {
            if first.seq != self.next_seq {
                break; // out-of-order head: stop and keep it
            }
            if !first.is_complete() {
                break; // head is incomplete; stall
            }
            let msg = self.messages.remove(0);
            self.next_seq = msg.seq + 1;
            delivered.push(msg);
        }
        delivered
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_completes_and_delivers() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 4);
        stream.add_frame(1, 0, vec![1, 2]);
        stream.add_frame(1, 2, vec![3, 4]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].seq, 1);
    }

    #[test]
    fn out_of_order_frames_complete_message() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 6);
        stream.add_frame(1, 4, vec![5, 6]);
        stream.add_frame(1, 2, vec![3, 4]);
        stream.add_frame(1, 0, vec![1, 2]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].seq, 1);
    }

    #[test]
    fn in_order_delivery() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 2);
        stream.start_message(2, 2);
        stream.add_frame(2, 0, vec![9, 9]);
        stream.add_frame(1, 0, vec![1, 2]);
        // Message 2 is complete but must not be delivered ahead of
        // message 1; wait, message 1 is also complete and comes first.
        let done = stream.poll_completed();
        assert_eq!(done.len(), 2);
        assert_eq!(done[0].seq, 1);
        assert_eq!(done[1].seq, 2);
    }

    #[test]
    fn head_of_stream_blocks_later_messages() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 4);
        stream.start_message(2, 2);
        stream.add_frame(2, 0, vec![9, 9]);
        stream.add_frame(1, 0, vec![1, 2]); // message 1: half-covered
        let done = stream.poll_completed();
        assert!(done.is_empty());
        stream.add_frame(1, 2, vec![3, 4]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 2);
        assert_eq!(done[0].seq, 1);
        assert_eq!(done[1].seq, 2);
    }

    #[test]
    fn holes_are_not_delivered() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 8);
        stream.add_frame(1, 0, vec![0; 4]);
        stream.add_frame(1, 2, vec![0; 4]); // covers 0..6; 6..8 never arrive
        let done = stream.poll_completed();
        assert!(done.is_empty());
    }

    #[test]
    fn duplicate_frames_are_ignored() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 4);
        stream.add_frame(1, 0, vec![1, 2]);
        stream.add_frame(1, 0, vec![1, 2]);
        stream.add_frame(1, 2, vec![3, 4]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
    }

    #[test]
    fn partial_message_not_delivered() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 8);
        stream.add_frame(1, 0, vec![1, 2]);
        assert!(stream.poll_completed().is_empty());
    }

    /// R24: a known-empty message completes on arrival -- the
    /// unit-end fragment fixes total 0, `add_frame` stores nothing,
    /// and the head delivers with an empty body.
    #[test]
    fn a_known_empty_message_completes_on_arrival() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 0);
        assert!(stream.poll_completed().is_empty());
        stream.set_total(1, 0);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].seq, 1);
        assert_eq!(done[0].received(), 0);
    }

    /// The unknown sentinel still stalls: size 0 without the end
    /// fragment (FIRST only), and a fragment without a known total,
    /// never complete (R24).
    #[test]
    fn an_unknown_total_still_stalls() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 0);
        assert!(stream.poll_completed().is_empty());
        stream.add_frame(1, 0, vec![1, 2]);
        assert!(stream.poll_completed().is_empty());
        stream.set_total(1, 2);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].received(), 2);
    }

    /// The end fragment may arrive before the first: the known total
    /// stands, and a later FIRST registration cannot downgrade it
    /// back to unknown (R24).
    #[test]
    fn end_before_first_keeps_the_total_known() {
        let mut stream = Stream::new(1);
        stream.set_total(1, 0);
        stream.start_message(1, 0);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].seq, 1);
    }

    /// An empty message between two others delivers IN ORDER as its
    /// own message: the seq stays contiguous, the following message
    /// is not blocked behind it (R24, the middle-empty contract).
    #[test]
    fn an_empty_middle_message_delivers_in_order() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 2);
        stream.start_message(2, 0);
        stream.start_message(3, 2);
        stream.add_frame(3, 0, vec![7, 8]);
        assert!(
            stream.poll_completed().is_empty(),
            "the unknown head (seq 2 pending) stalls the complete seq 3"
        );
        stream.add_frame(1, 0, vec![1, 2]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1, "only seq 1: the empty seq 2 is unknown yet");
        assert_eq!(done[0].seq, 1);
        stream.set_total(2, 0);
        let done = stream.poll_completed();
        assert_eq!(
            done.iter().map(|m| m.seq).collect::<Vec<_>>(),
            vec![2, 3],
            "the empty middle delivers in order and unblocks the follower"
        );
        assert_eq!(done[0].received(), 0);
        assert_eq!(done[1].received(), 2);
    }

    /// A duplicate fragment for an already-delivered seq (< next_seq)
    /// must be ignored and must never re-enter `messages` to
    /// head-of-line block a later complete message (the mem-1m rw
    /// stall root cause).
    #[test]
    fn duplicate_below_next_seq_does_not_block_head() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 2);
        stream.add_frame(1, 0, vec![1, 2]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].seq, 1);
        assert_eq!(stream.next_seq, 2);

        // Stale duplicates for seq 1 via every mutation path.
        stream.start_message(1, 0);
        stream.set_total(1, 2);
        stream.add_frame(1, 0, vec![1, 2]);

        // seq 2 must complete and deliver cleanly without being
        // blocked behind a ghost seq 1 entry.
        stream.start_message(2, 0);
        stream.set_total(2, 2);
        stream.add_frame(2, 0, vec![3, 4]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1, "ghost seq 1 must not head-of-line block seq 2");
        assert_eq!(done[0].seq, 2);
        assert_eq!(done[0].received(), 2);
    }
}
