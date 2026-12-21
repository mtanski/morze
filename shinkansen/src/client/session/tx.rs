use super::{GatherItem, Session, TxDatagram};
use crate::bearer::{is_udp_payload_limit_error, Bearer};
use crate::rpc::codec::encode_frame;
use crate::rpc::frame::{Frame, FRAME_TYPE_DATA};
use crate::rpc::header::{Header, HeaderSpec, CLASS_LAT, HEADER_LEN, VER};
use crate::rpc::wire::encode_datagram;
use crate::transport::pool::HEADROOM;
#[cfg(feature = "fiber")]
use reactor_core::trace;
#[cfg(feature = "fiber")]
use reactor_core::trace::Ev;

impl<B: Bearer> Session<B> {
    /// Queue one datagram for the wire. Every send waits for the
    /// round's single `send_batch` at the next `poll` boundary --
    /// including sends queued OUTSIDE `poll` (the public submit
    /// paths): they leave at the end of the next poll round, which
    /// every driver reaches within microseconds-to-a-round-trip.
    /// Flushing per outside-poll submit instead made each submit a
    /// syscall of its own (one `io_uring_enter` per datagram on the
    /// ring bearers, measured as the dominant cost of the iouring
    /// client path); batching between polls is the demand-driven
    /// shape (Demikernel SOSP'21: the interface tax is first-order).
    /// A caller that needs bytes on the wire without polling calls
    /// `poll` -- there is no separate flush API, by design: drivers
    /// poll per round.
    pub(super) fn queue_send(&mut self, datagram: Vec<u8>, peer: &B::Peer) {
        self.tx_outbox.push((peer.clone(), TxDatagram::Owned(datagram)));
    }

    /// Queue a gather datagram: `handle`'s slot holds only the
    /// header bytes (released by the flush once the bearer
    /// accepts); the body travels as an iovec over `body`.
    pub(super) fn queue_gather(&mut self, datagram: TxDatagram, peer: &B::Peer) {
        if let TxDatagram::Gather {
            header_len,
            ref body,
            retains: true,
            ..
        } = datagram
        {
            self.queued_gather_bytes += header_len + body.len();
        }
        self.tx_outbox.push((peer.clone(), datagram));
    }

    /// Take a pooled TX buffer, cleared for reuse (fresh if the
    /// pool is empty).
    pub(super) fn take_tx(&mut self) -> Vec<u8> {
        self.tx_pool
            .pop()
            .map(|mut b| {
                b.clear();
                b
            })
            .unwrap_or_default()
    }

    /// Return a flushed datagram buffer to the pool (bounded: past
    /// the cap the buffer frees normally).
    pub(super) fn push_tx(&mut self, buf: Vec<u8>) {
        if self.tx_pool.len() < 128 {
            self.tx_pool.push(buf);
        }
    }

    /// Move the scratch-built datagram (`send_datagram`) into the
    /// outbox by swapping with a pooled buffer: no clone, no copy --
    /// the scratch keeps the pooled allocation for the next build
    /// (every build site clears before writing).
    pub(super) fn queue_scratch(&mut self, source: &B::Peer) {
        let mut datagram = self.take_tx();
        std::mem::swap(&mut datagram, &mut self.send_datagram);
        self.queue_send(datagram, source);
    }

    /// Hand the queued datagrams to the bearer as ONE `send_batch`
    /// (one syscall, e.g. one `sendmmsg`). `Err` means message 0
    /// itself failed, so nothing left. A partial batch (`Ok(n)`,
    /// `n < len`) means the kernel queue filled mid-batch: EAGAIN is
    /// kernel backpressure, not loss, so the refused tail STAYS in
    /// the outbox and goes out on the next flush (the next poll
    /// boundary: poll flushes at both its start and its end).
    /// Declaring it lost instead manufactures a retransmit storm
    /// under pressure. What the kernel accepted but the network
    /// dropped is still wire loss: recovery owns that, unchanged.
    ///
    /// The flush order is ARRIVAL order, deliberately: the fair
    /// pump (design.md, N18) produces a strictly interleaved wire
    /// order -- one message per stream per pass, start rotating per
    /// poll -- and that order IS the congestion policy. Reordering
    /// here for GSO runs would silently cancel the alternation.
    /// Bearers take GSO runs where arrival order naturally has
    /// them (same-peer bulk rounds); mixed rounds go via sendmmsg
    /// (still one syscall). GSO coverage grows where runs are
    /// real, not by reordering.
    ///
    /// Returns the number of datagrams the bearer accepted from
    /// this flush -- the round's pump signal for the lane's
    /// busy/idle accounting (REVIEW.md R8): 0 when nothing left.
    pub(super) fn flush_outbox(&mut self) -> usize {
        if self.tx_outbox.is_empty() {
            return 0;
        }
        // The batch views are built on the STACK for the common
        // case (<= 256 queued): one Vec allocation per flush round
        // was pure churn at poll rates. Larger backlogs take the
        // heap path unchanged. Slot entries borrow their bytes
        // from the pool in place (no copy out).
        //
        // The flush is PACED at STACK_BATCH datagrams per call:
        // an unbounded backlog flushed as one send_batch can
        // exceed the peer's socket receive buffer in a single
        // burst (kernel drops the excess silently, and dropped
        // fragments of streamed requests are only recoverable by
        // deadline re-submit). The remainder stays queued for the
        // next poll's flush -- rounds are the pacing clock, and
        // the peer drains its ring between them.
        const STACK_BATCH: usize = 256;
        let start_len = self.tx_outbox.len();
        let mut handled = 0usize;
        while handled < STACK_BATCH && handled < self.tx_outbox.len() {
            // Gather run: consecutive gather entries for one peer
            // with equal total lengths go out as one send_gathers
            // call (segmented SQE(s) inside the bearer, split by
            // its caps); the header slots release on acceptance
            // (their bytes now live in the bearer's TX slot) and
            // the retention charge lands per first-send piece (see
            // send_stream_piece).
            if matches!(self.tx_outbox[handled].1, TxDatagram::Gather { .. }) {
                let peer0 = self.tx_outbox[handled].0.clone();
                let total0 = match &self.tx_outbox[handled].1 {
                    TxDatagram::Gather {
                        header_len, body, ..
                    } => *header_len + body.len(),
                    _ => unreachable!("checked above"),
                };
                let allow_short_tail = matches!(
                    self.bearer.multi_iovec_gso_seg_max(),
                    Some(seg_max) if total0 <= seg_max
                );
                let mut run_end = handled + 1;
                while run_end < self.tx_outbox.len()
                    && run_end - handled < STACK_BATCH - handled
                {
                    match &self.tx_outbox[run_end] {
                        (
                            p,
                            TxDatagram::Gather {
                                header_len, body, ..
                            },
                        ) if *p == peer0 => {
                            let next_total = *header_len + body.len();
                            if next_total == total0 {
                                run_end += 1;
                            } else if allow_short_tail && next_total < total0 {
                                run_end += 1;
                                break;
                            } else {
                                break;
                            }
                        }
                        _ => break,
                    }
                }
                let mut items = std::mem::take(&mut self.gather_items_scratch);
                items.clear();
                let need_items = run_end - handled;
                if items.capacity() < need_items {
                    items.reserve(need_items - items.capacity());
                }
                for (_, entry) in &self.tx_outbox[handled..run_end] {
                    match entry {
                        TxDatagram::Gather {
                            handle,
                            header_len,
                            body,
                            retains,
                            request_id,
                            piece_idx,
                        } => {
                            let mut arr = [0u8; 64];
                            let slot_bytes = &self
                                .pool
                                .as_ref()
                                .expect("gather entries imply a pool")
                                .get(*handle)
                                .expect("purged above")[HEADROOM..HEADROOM + *header_len];
                            arr[..*header_len].copy_from_slice(slot_bytes);
                            items.push(GatherItem {
                                arr,
                                len: *header_len,
                                body: body.clone(),
                                handle: *handle,
                                retains: *retains,
                                request_id: *request_id,
                                piece_idx: *piece_idx,
                            });
                        }
                        _ => unreachable!("run is gathers by construction"),
                    }
                }
                let refs: Vec<(&[u8], bytes::Bytes)> = items
                    .iter()
                    .map(|i| (&i.arr[..i.len], i.body.clone()))
                    .collect();
                // Runs whose datagram total fits the bearer's
                // multi-iovec GSO segment cap leave through the
                // gather path as segmented send(s) (2 iovecs per
                // segment: the packed header plus the piece's own
                // `Bytes` -- zero body copies: no fold into pool
                // slots, and a deferred submit never re-copies the
                // payload into the bearer's TX slot; the TX slot
                // holds the `Bytes` until the send's CQE). The
                // bearer splits an offered run further by TOTAL
                // bytes (the kernel refuses one UDP_SEGMENT sendmsg
                // past the UDP payload maximum with EMSGSIZE at
                // completion, probed 2026-12-18), so this call may
                // answer with less than `items.len()` even on a
                // healthy wire -- the accounting below takes what
                // left and re-queues the tail. Larger pieces keep
                // the fold+GSO shape (contiguous per segment through
                // send_batch) and singles gather either way.
                let gather_run = matches!(
                    self.bearer.multi_iovec_gso_seg_max(),
                    Some(seg_max) if total0 <= seg_max
                );
                let sent = if !gather_run && items.len() >= 2 {
                    let mut arena = self.take_tx();
                    let need = items.len() * total0;
                    if arena.capacity() < need {
                        arena.reserve(need - arena.capacity());
                    }
                    for it in &items {
                        debug_assert_eq!(it.len + it.body.len(), total0);
                        arena.extend_from_slice(&it.arr[..it.len]);
                        arena.extend_from_slice(&it.body);
                    }
                    let views: Vec<(B::Peer, &[u8])> = (0..items.len())
                        .map(|i| (peer0.clone(), &arena[i * total0..(i + 1) * total0]))
                        .collect();
                    // The UDP payload limit refusal (an oversize
                    // datagram can never go out on this bearer --
                    // a caller bug, not backpressure) must NOT
                    // stay queued: kept, it sits at the outbox
                    // head, every later flush re-offers it first,
                    // errors and breaks -- and nothing behind it
                    // ever leaves (the stranded repairs). The
                    // poisoned run is dropped instead: its
                    // slots/handles are cleaned up exactly like
                    // accepted ones and what was lost stays wire
                    // loss for recovery. ANY other error keeps the
                    // re-queue shape unchanged (tests/tx_batch.rs
                    // counts a generic bearer Err and keeps it
                    // queued).
                    let res = match self.bearer.send_batch(&views) {
                        Ok(n) => n,
                        Err(e) => {
                            self.send_errors += 1;
                            #[cfg(feature = "fiber")]
                            if let Some(t) = &self.trace {
                                trace!(t, Ev::Tx, 0, 0, 1);
                            }
                            if is_udp_payload_limit_error(&e) {
                                items.len()
                            } else {
                                0
                            }
                        }
                    };
                    drop(views);
                    self.tx_pool.push(arena);
                    res
                } else {
                    match self.bearer.send_gathers(&peer0, &refs) {
                        Ok(n) => n,
                        Err(e) => {
                            self.send_errors += 1;
                            #[cfg(feature = "fiber")]
                            if let Some(t) = &self.trace {
                                trace!(t, Ev::Tx, 0, 0, 1);
                            }
                            if is_udp_payload_limit_error(&e) {
                                items.len()
                            } else {
                                0
                            }
                        }
                    }
                };
                let mut key = (peer0, 0u64);
                for it in &items[..sent] {
                    self.pool().release(it.handle);
                    if it.retains {
                        key.1 = it.request_id;
                        let cancelled = !self.cancelled_queued_gathers.is_empty()
                            && self.cancelled_queued_gathers.remove(&(
                                key.0.clone(),
                                key.1,
                                it.piece_idx,
                            ));
                        if !cancelled {
                            if let Some(q) = self
                                .outbox
                                .get_mut(&key)
                                .and_then(|o| o.queued_in_tx.get_mut(it.piece_idx))
                            {
                                *q = false;
                            }
                            let retained = it.len + it.body.len();
                            self.queued_gather_bytes =
                                self.queued_gather_bytes.saturating_sub(retained);
                            self.retained_gather_bytes += retained;
                        }
                    }
                }
                let items_len = items.len();
                items.clear();
                self.gather_items_scratch = items;
                handled += sent;
                if sent < items_len {
                    break;
                }
                continue;
            }
            // Owned/Slot run: batch views through send_batch (the
            // stack/heap paths below build views for the run).
            let run_start = handled;
            let mut run_end = handled + 1;
            while run_end < self.tx_outbox.len()
                && run_end - run_start < STACK_BATCH - handled
                && matches!(self.tx_outbox[run_end].1, TxDatagram::Owned(_))
            {
                run_end += 1;
            }
            let run_len = run_end - run_start;
            let sent = if run_len <= STACK_BATCH {
                let mut stack: [std::mem::MaybeUninit<(B::Peer, &[u8])>; STACK_BATCH] =
                    std::array::from_fn(|_| std::mem::MaybeUninit::uninit());
                    {
                        for (slot, (peer, entry)) in stack[..run_len]
                            .iter_mut()
                            .zip(self.tx_outbox[run_start..run_end].iter())
                        {
                            let bytes: &[u8] = match entry {
                                TxDatagram::Owned(v) => v.as_slice(),
                                TxDatagram::Gather { .. } => {
                                    unreachable!("runs exclude gathers")
                                }
                            };
                            slot.write((peer.clone(), bytes));
                        }
                    }
                // SAFETY: exactly the first run_len slots are
                // initialized, and they are dropped below before
                // the array goes away.
                let batch: &[(B::Peer, &[u8])] = unsafe {
                    std::slice::from_raw_parts(
                        stack.as_ptr() as *const (B::Peer, &[u8]),
                        run_len,
                    )
                };
                let sent = match self.bearer.send_batch(batch) {
                    Ok(n) => n,
                    // The payload limit refusal (oversize) is the
                    // one error that drops the run instead of
                    // wedging the outbox head on it (see the
                    // gather site above); any other Err stays
                    // queued.
                    Err(e) => {
                        self.send_errors += 1;
                        #[cfg(feature = "fiber")]
                        if let Some(t) = &self.trace {
                            trace!(t, Ev::Tx, 0, 0, 1);
                        }
                        if is_udp_payload_limit_error(&e) {
                            run_len
                        } else {
                            0
                        }
                    }
                };
                for slot in &mut stack[..run_len] {
                    // SAFETY: initialized above, dropped exactly once.
                    unsafe { slot.assume_init_drop() };
                }
                sent
            } else {
                let batch: Vec<(B::Peer, &[u8])> = self.tx_outbox[run_start..run_end]
                    .iter()
                    .map(|(peer, entry)| {
                        let bytes: &[u8] = match entry {
                            TxDatagram::Owned(v) => v.as_slice(),
                            TxDatagram::Gather { .. } => {
                                unreachable!("runs exclude gathers")
                            }
                        };
                        (peer.clone(), bytes)
                    })
                    .collect();
                match self.bearer.send_batch(&batch) {
                    Ok(n) => n,
                    // The payload limit refusal (oversize) is the
                    // one error that drops the run instead of
                    // wedging the outbox head on it (see the
                    // gather site above); any other Err stays
                    // queued.
                    Err(e) => {
                        self.send_errors += 1;
                        #[cfg(feature = "fiber")]
                        if let Some(t) = &self.trace {
                            trace!(t, Ev::Tx, 0, 0, 1);
                        }
                        if is_udp_payload_limit_error(&e) {
                            run_len
                        } else {
                            0
                        }
                    }
                }
            };
            handled += sent;
            if sent < run_len {
                break;
            }
        }
        let _ = self.bearer.submit_tx();
        let batch_len = start_len.min(STACK_BATCH);
        if handled < batch_len {
            self.tx_refused += batch_len - handled;
        }
        // Flushed owned datagrams return their buffers to the pool
        // for the next builds (bounded by push_tx's cap); slot
        // entries own no buffer (the outbox's cache keeps their
        // frame). The drained buffers stage through a taken
        // scratch vec so the pool push (a &mut self method) never
        // runs while the drain iterator borrows the outbox.
        let mut drained = std::mem::take(&mut self.tx_drain);
        for (_peer, entry) in self.tx_outbox.drain(..handled) {
            if let TxDatagram::Owned(buf) = entry {
                drained.push(buf);
            }
        }
        self.tx_drain = drained;
        while let Some(buf) = self.tx_drain.pop() {
            if self.tx_pool.len() < 128 {
                self.tx_pool.push(buf);
            }
        }
        handled
    }

    /// Begin a batched-send window outside a poll round:
    /// bearer submits defer until [`Session::end_batched_sends`]
    /// issues one `submit_tx` for everything queued in between.
    /// The lane wraps its completion drain in this pair so a round
    /// landing many completions costs one ring submit, not one
    /// per reply.
    pub fn begin_batched_sends(&mut self) {
        self.bearer.deferred_submit(true);
    }

    /// End a batched-send window (see [`Session::begin_batched_sends`]).
    pub fn end_batched_sends(&mut self) {
        self.bearer.deferred_submit(false);
        let _ = self.bearer.submit_tx();
    }

    /// Build and queue one control-frame datagram (GRANT /
    /// REPORT / LIMIT): pooled body + datagram buffers, latency
    /// class, numbering-only. Callers keep their own counters
    /// (`sent` plus the per-frame one where applicable).
    pub(super) fn send_control(&mut self, frame: &Frame, type_: u8, destination: &B::Peer) {
        let session_id = self.id as u64;
        self.send_control_as(frame, type_, destination, session_id);
    }

    /// `send_control` with an explicit header session id: server
    /// frames scoped to one peer's sub-session (LIMIT carries the
    /// peer's assigned id; HELLO_ACK carries the just-assigned
    /// one) instead of this object's own (server: 0).
    pub(super) fn send_control_as(
        &mut self,
        frame: &Frame,
        type_: u8,
        destination: &B::Peer,
        session_id: u64,
    ) {
        let mut body = self.take_tx();
        encode_frame(frame, &[], &mut body);
        let packet_number = self.flow.next_packet();
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_,
            flags: 0,
            length: 0,
            class: CLASS_LAT,
            hlen: 0,
            session_id,
            packet_number,
        });
        let mut datagram = self.take_tx();
        encode_datagram(&header, &body, &mut datagram);
        self.push_tx(body);
        self.queue_send(datagram, destination);
    }

    /// Build one DATA datagram into the `send_datagram` scratch in a
    /// single pass: datagram header, frame header (17 B), then the
    /// payload parts (`prefix` + `body`) -- no intermediate
    /// message/frame buffers, so the body is copied exactly once
    /// (the reply path used to copy it three times: message ->
    /// frame -> datagram). `size` is the frame's payload size
    /// (prefix + body lengths at every call site).
    #[allow(clippy::too_many_arguments)] // wire fields + payload parts, 3 call sites
    pub(super) fn build_data_datagram(
        &mut self,
        packet_number: u64,
        class: u8,
        session_id: u64,
        stream_id: u32,
        message_seq: u32,
        offset: u32,
        size: u32,
        flags: u8,
        prefix: &[u8],
        body: &[u8],
    ) {
        let total = HEADER_LEN + 17 + prefix.len() + body.len();
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_DATA,
            flags: 0,
            length: total as u32,
            class,
            hlen: 0,
            session_id,
            packet_number,
        });
        let datagram = &mut self.send_datagram;
        datagram.clear();
        datagram.reserve(total);
        datagram.extend_from_slice(&header.to_bytes());
        datagram.extend_from_slice(&stream_id.to_le_bytes());
        datagram.extend_from_slice(&message_seq.to_le_bytes());
        datagram.extend_from_slice(&offset.to_le_bytes());
        datagram.extend_from_slice(&size.to_le_bytes());
        datagram.push(flags);
        datagram.extend_from_slice(prefix);
        datagram.extend_from_slice(body);
    }
}
