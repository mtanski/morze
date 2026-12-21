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
    /// Sorted, disjoint, non-adjacent `[start, end)` byte ranges covered by `frames`.
    covered: Vec<(usize, usize)>,
}

impl StreamMessage {
    /// The total bytes in the stored frames.
    pub fn received(&self) -> usize {
        self.frames.iter().map(|(_, p)| p.len()).sum()
    }

    fn insert_covered(&mut self, start: usize, end: usize) {
        if end <= start {
            return;
        }
        if let Some(last) = self.covered.last_mut() {
            if last.1 < start {
                self.covered.push((start, end));
                return;
            }
            if last.0 <= start && start <= last.1 {
                if end > last.1 {
                    last.1 = end;
                }
                return;
            }
        }
        let pos = self.covered.partition_point(|&(_, e)| e < start);
        let mut merged_start = start;
        let mut merged_end = end;
        let mut merge_end = pos;
        let len = self.covered.len();
        while merge_end < len && self.covered[merge_end].0 <= merged_end {
            merged_start = merged_start.min(self.covered[merge_end].0);
            merged_end = merged_end.max(self.covered[merge_end].1);
            merge_end += 1;
        }
        if merge_end > pos {
            self.covered[pos] = (merged_start, merged_end);
            if merge_end > pos + 1 {
                self.covered.drain(pos + 1..merge_end);
            }
        } else {
            self.covered.insert(pos, (merged_start, merged_end));
        }
    }

    fn clip_covered(&mut self, total: usize) {
        self.covered.retain_mut(|(s, e)| {
            if *s >= total {
                return false;
            }
            if *e > total {
                *e = total;
            }
            *e > *s
        });
    }

    /// True when the message's total is known AND the frames, taken
    /// as a union of ranges, cover every byte of the message from 0
    /// to `size`. A known-empty message (total 0) is complete
    /// with no stored frames: zero bytes are covered by zero frames.
    pub fn is_complete(&self) -> bool {
        if !self.size_known {
            return false;
        }
        if self.size == 0 {
            return true;
        }
        matches!(self.covered.first(), Some(&(0, end)) if end >= self.size)
    }
}

#[derive(Debug)]
pub struct Stream {
    pub id: u32,
    pub next_seq: u32,
    messages: std::collections::BTreeMap<u32, StreamMessage>,
}

impl Stream {
    pub fn new(id: u32) -> Self {
        Self {
            id,
            next_seq: 1,
            messages: std::collections::BTreeMap::new(),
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
        match self.messages.entry(seq) {
            std::collections::btree_map::Entry::Occupied(mut e) => {
                let m = e.get_mut();
                if !m.size_known && total_size > 0 {
                    m.size = total_size;
                    m.size_known = true;
                }
            }
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(StreamMessage {
                    seq,
                    size: total_size,
                    size_known: total_size > 0,
                    frames: Vec::new(),
                    covered: Vec::new(),
                });
            }
        }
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
        let m = self.messages.entry(seq).or_insert_with(|| StreamMessage {
            seq,
            size: total,
            size_known: true,
            frames: Vec::new(),
            covered: Vec::new(),
        });
        m.size = total;
        m.size_known = true;
        // Clip any already-stored frames and coverage intervals to [0, total).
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
        m.clip_covered(total);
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
        let msg = self.messages.entry(seq).or_insert_with(|| StreamMessage {
            seq,
            size: 0,
            size_known: false,
            frames: Vec::new(),
            covered: Vec::new(),
        });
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
            msg.insert_covered(offset, offset + len);
            msg.frames.push((offset, payload));
        }
    }

    /// Drain completed messages in stream order into `out`. Only messages
    /// at the head of the stream that are complete are delivered; a
    /// non-complete message blocks the head and is not delivered.
    pub fn poll_completed_into(&mut self, out: &mut Vec<StreamMessage>) {
        while let Some((&seq, _)) = self.messages.first_key_value() {
            if seq < self.next_seq {
                self.messages.pop_first();
            } else {
                break;
            }
        }
        while let Some((_, first)) = self.messages.first_key_value() {
            if first.seq != self.next_seq {
                break; // out-of-order head: stop and keep it
            }
            if !first.is_complete() {
                break; // head is incomplete; stall
            }
            let Some((_, msg)) = self.messages.pop_first() else {
                break;
            };
            self.next_seq = msg.seq + 1;
            out.push(msg);
        }
    }

    /// Drain completed messages in stream order. Only messages at the
    /// head of the stream that are complete are delivered; a
    /// non-complete message blocks the head and is not delivered.
    pub fn poll_completed(&mut self) -> Vec<StreamMessage> {
        let mut delivered = Vec::new();
        self.poll_completed_into(&mut delivered);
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

    #[test]
    fn overlapping_out_of_order_and_bridging_intervals_complete() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 10);
        stream.add_frame(1, 6, vec![6, 7, 8, 9]);
        assert!(stream.poll_completed().is_empty());
        stream.add_frame(1, 0, vec![0, 1, 2]);
        assert!(stream.poll_completed().is_empty());
        stream.add_frame(1, 2, vec![2, 3, 4]);
        assert!(stream.poll_completed().is_empty());
        // Bridge [4, 7) overlapping both [0, 5) and [6, 10).
        stream.add_frame(1, 4, vec![4, 5, 6]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].seq, 1);
        assert_eq!(done[0].covered, vec![(0, 10)]);
    }

    #[test]
    fn set_total_clips_pre_arrived_frames_and_covered_ranges() {
        let mut stream = Stream::new(1);
        stream.add_frame(1, 0, vec![0, 1, 2, 3]);
        stream.add_frame(1, 3, vec![3, 4, 5, 6]);
        stream.add_frame(1, 8, vec![8, 9]);
        assert!(stream.poll_completed().is_empty());

        stream.set_total(1, 5);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].size, 5);
        assert_eq!(done[0].covered, vec![(0, 5)]);
        assert!(done[0].frames.iter().all(|(o, p)| o + p.len() <= 5));
    }

    #[test]
    fn duplicate_and_contained_frames_preserve_covered_state() {
        let mut stream = Stream::new(1);
        stream.start_message(1, 8);
        stream.add_frame(1, 0, vec![0, 1, 2, 3, 4]);
        stream.add_frame(1, 1, vec![1, 2, 3]);
        stream.add_frame(1, 0, vec![0, 1, 2, 3, 4]);
        assert!(stream.poll_completed().is_empty());
        stream.add_frame(1, 5, vec![5, 6, 7]);
        let done = stream.poll_completed();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].covered, vec![(0, 8)]);
    }
}
