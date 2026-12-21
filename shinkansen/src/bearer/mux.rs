//! Client-side bearer multiplexer: many client sessions
//! (sub-sessions) over ONE underlying bearer/socket.
//!
//! Each sub-session is a `Session<MuxBearer<B>>` holding one slot
//! handle (`MuxBearer::slot`). The shared inner bearer is drained
//! by whichever slot polls first; every inbound datagram is routed
//! to a slot queue by (source peer, header session id) -- the id
//! the server assigned that sub-session at HELLO (protocol.md,
//! section 5), namespaced by which server sent it (distinct
//! servers allocate overlapping id spaces). Outbound datagrams
//! pass straight to the inner bearer. A slot whose session
//! re-HELLOs after a seq wrap keeps its old binding too, so
//! replies to in-flight requests under the old id still reach it.
//!
//! Handshakes serialize per destination peer through the mux:
//! HELLO_ACK carries no nonce, so while one slot awaits its ACK
//! from a given peer, other slots' HELLOs to that same peer are
//! swallowed at send (their sessions retry on the 100 ms handshake
//! clock and pass once the gate clears). Handshakes to distinct
//! peers proceed in parallel. The ACK, when drained, binds its
//! header session id to the awaiting slot for that source peer.
//!
//! Queues are capped (`MUX_QUEUE_CAP` datagrams per slot); overflow
//! and unroutable datagrams (unknown session, dead slot) are
//! dropped and counted (`dropped_datagrams`). Dropping a slot
//! handle unregisters it: its bindings, queue and any outstanding
//! handshake gate are released.

use std::cell::{Cell, UnsafeCell};
use std::collections::VecDeque;
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use crate::bearer::Bearer;
use crate::config::FxHashMap;
use crate::rpc::frame::{FRAME_TYPE_HELLO, FRAME_TYPE_HELLO_ACK};

/// Per-slot inbound queue cap, in datagrams. A slot that is not
/// being polled while its peer floods it sheds past this; the
/// session's resend/repair machinery recovers the loss (the same
/// contract as kernel socket-buffer overflow).
pub const MUX_QUEUE_CAP: usize = 256;

/// Header offsets the mux reads (protocol.md, section 2): the type
/// byte and the session id. The mux routes on these without
/// validating the datagram; the session still checks magic, CRC
/// and lengths on delivery and drops garbage itself.
const TYPE_OFFSET: usize = 5;
const SESSION_OFFSET: usize = 16;

fn datagram_type(bytes: &[u8]) -> u8 {
    bytes.get(TYPE_OFFSET).copied().unwrap_or(0)
}

fn datagram_session(bytes: &[u8]) -> u64 {
    match bytes.get(SESSION_OFFSET..SESSION_OFFSET + 8) {
        Some(raw) => u64::from_le_bytes(raw.try_into().expect("8-byte session id")),
        None => 0,
    }
}

struct Slot<B: Bearer> {
    queue: VecDeque<(Vec<u8>, B::Peer)>,
    live: bool,
}

struct MuxShared<B: Bearer> {
    inner: B,
    scratch: Vec<u8>,
    slots: Vec<Slot<B>>,
    /// (source peer, assigned session id) -> slot index. Keyed by
    /// peer too: distinct servers (lanes) allocate overlapping id
    /// spaces (each starts at 1), so the session id alone is not
    /// unique across destinations. Bindings accumulate: a
    /// re-HELLOd slot keeps its old ids so late replies under them
    /// still route (the session matches by full request id).
    by_session: FxHashMap<(B::Peer, u64), usize>,
    /// Destination peer -> slot whose HELLO is out and whose ACK
    /// has not drained yet; gates other slots' HELLOs to the same
    /// peer while allowing distinct peers to handshake in parallel.
    awaiting: FxHashMap<B::Peer, usize>,
    /// Total queued bytes across slots (the recv-fill signal).
    queued_bytes: usize,
    /// Datagrams dropped: queue overflow, unknown session, dead
    /// slot, or too short to route.
    dropped: u64,
}

/// Enqueue one datagram into `slot`'s queue (the one copy on the
/// mux hop). Free function over disjoint fields so `drain` can
/// route straight from the scratch buffer without an intermediate
/// clone.
fn route_enqueue<B: Bearer>(
    slots: &mut [Slot<B>],
    dropped: &mut u64,
    queued_bytes: &mut usize,
    slot: usize,
    bytes: &[u8],
    src: B::Peer,
) {
    let state = &mut slots[slot];
    if !state.live || state.queue.len() >= MUX_QUEUE_CAP {
        *dropped += 1;
        return;
    }
    *queued_bytes += bytes.len();
    state.queue.push_back((bytes.to_vec(), src));
}

/// Route one inbound datagram: bind-on-ACK for the HELLO gate,
/// else by (source, session) binding.
fn route_datagram<B: Bearer>(
    slots: &mut [Slot<B>],
    by_session: &mut FxHashMap<(B::Peer, u64), usize>,
    awaiting: &mut FxHashMap<B::Peer, usize>,
    dropped: &mut u64,
    queued_bytes: &mut usize,
    bytes: &[u8],
    src: B::Peer,
) {
    if bytes.len() < SESSION_OFFSET + 8 {
        *dropped += 1;
        return;
    }
    let session = datagram_session(bytes);
    if datagram_type(bytes) == FRAME_TYPE_HELLO_ACK {
        if crate::rpc::wire::decode_datagram(bytes).is_some() {
            if let Some(slot) = awaiting.remove(&src) {
                by_session.insert((src.clone(), session), slot);
                route_enqueue(slots, dropped, queued_bytes, slot, bytes, src);
                return;
            }
        }
        *dropped += 1;
        return;
    }
    match by_session.get(&(src.clone(), session)) {
        Some(&slot) => route_enqueue(slots, dropped, queued_bytes, slot, bytes, src),
        None => *dropped += 1,
    }
}

impl<B: Bearer> MuxShared<B> {
    fn new(inner: B) -> Self {
        Self {
            inner,
            scratch: Vec::new(),
            slots: vec![Slot {
                queue: VecDeque::new(),
                live: true,
            }],
            by_session: FxHashMap::default(),
            awaiting: FxHashMap::default(),
            queued_bytes: 0,
            dropped: 0,
        }
    }

    /// True when this HELLO must be swallowed: another slot's
    /// handshake to the same peer is outstanding.
    fn hello_gated(&self, from: usize, peer: &B::Peer, bytes: &[u8]) -> bool {
        datagram_type(bytes) == FRAME_TYPE_HELLO
            && matches!(self.awaiting.get(peer), Some(&s) if s != from)
    }

    /// Record a passing HELLO as the outstanding handshake for `peer`.
    fn note_hello(&mut self, from: usize, peer: &B::Peer, bytes: &[u8]) {
        if datagram_type(bytes) == FRAME_TYPE_HELLO {
            self.awaiting.entry(peer.clone()).or_insert(from);
        }
    }

    /// Drain the inner bearer into slot queues. Bounded per call
    /// (`DRAIN_BATCH`) so one busy slot cannot starve other slots
    /// on the lane; the remainder drains on the next calls.
    /// Datagrams route straight from the scratch buffer (the
    /// enqueue clone is the only copy on this hop).
    fn drain(&mut self) -> io::Result<()> {
        const DRAIN_BATCH: usize = 64;
        let max_packet = self.inner.max_packet();
        if self.scratch.len() < max_packet {
            self.scratch.resize(max_packet, 0);
        }
        for _ in 0..DRAIN_BATCH {
            match self.inner.poll_recv(&mut self.scratch) {
                Ok(Some((n, src))) => {
                    route_datagram(
                        &mut self.slots,
                        &mut self.by_session,
                        &mut self.awaiting,
                        &mut self.dropped,
                        &mut self.queued_bytes,
                        &self.scratch[..n],
                        src,
                    );
                }
                Ok(None) => return Ok(()),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Single-lane cell wrapping `MuxShared<B>` with a release-active
/// re-entrancy guard (matching `laneio::Ring`).
///
/// # Safety contract
///
/// All `MuxBearer` slots sharing a `MuxSharedCell` must be driven on a
/// single owning lane/thread. `Send` allows constructing handles on a
/// setup thread and moving them onto the lane thread; concurrent access
/// from multiple threads is undefined behavior.
struct MuxSharedCell<B: Bearer> {
    state: UnsafeCell<MuxShared<B>>,
    in_borrow: Cell<bool>,
}

// SAFETY: Single-lane ownership invariant -- all slots are driven on one
// owning thread; `Sync` only satisfies `Arc`'s bound so `MuxBearer` stays
// `Send` for handoff onto that thread.
unsafe impl<B: Bearer> Sync for MuxSharedCell<B> {}

impl<B: Bearer> MuxSharedCell<B> {
    fn new(inner: B) -> Self {
        Self {
            state: UnsafeCell::new(MuxShared::new(inner)),
            in_borrow: Cell::new(false),
        }
    }

    fn borrow(&self) -> BorrowGuard<'_, B> {
        assert!(!self.in_borrow.get(), "re-entrant access to MuxBearer");
        self.in_borrow.set(true);
        BorrowGuard { cell: self }
    }
}

struct BorrowGuard<'a, B: Bearer> {
    cell: &'a MuxSharedCell<B>,
}

impl<B: Bearer> Deref for BorrowGuard<'_, B> {
    type Target = MuxShared<B>;
    fn deref(&self) -> &Self::Target {
        // SAFETY: `in_borrow` guarantees exclusive access on the owning lane.
        unsafe { &*self.cell.state.get() }
    }
}

impl<B: Bearer> DerefMut for BorrowGuard<'_, B> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: `in_borrow` guarantees exclusive access on the owning lane.
        unsafe { &mut *self.cell.state.get() }
    }
}

impl<B: Bearer> Drop for BorrowGuard<'_, B> {
    fn drop(&mut self) {
        self.cell.in_borrow.set(false);
    }
}

/// One sub-session's handle on a shared bearer. Create the root
/// with `MuxBearer::new(inner)` (slot 0, directly usable as a
/// session's bearer) and further slots with `slot()`.
///
/// # Single-lane ownership
///
/// All slots created from a `MuxBearer` must be polled and dropped on
/// the same owning lane/thread (no mutexes on the hot path). `MuxBearer`
/// is `Send` so slots may be constructed during setup and moved onto the
/// owning lane thread.
pub struct MuxBearer<B: Bearer> {
    shared: Arc<MuxSharedCell<B>>,
    slot: usize,
}

impl<B: Bearer> MuxBearer<B> {
    /// Wrap `inner` as a mux whose first slot is this handle.
    pub fn new(inner: B) -> Self {
        Self {
            shared: Arc::new(MuxSharedCell::new(inner)),
            slot: 0,
        }
    }

    /// A fresh slot handle on the same shared bearer (reuses a
    /// dropped slot's index when one is free).
    pub fn slot(&self) -> Self {
        let mut shared = self.shared.borrow();
        let idx = match shared.slots.iter().position(|s| !s.live) {
            Some(idx) => idx,
            None => {
                shared.slots.push(Slot {
                    queue: VecDeque::new(),
                    live: true,
                });
                shared.slots.len() - 1
            }
        };
        shared.slots[idx].live = true;
        Self {
            shared: Arc::clone(&self.shared),
            slot: idx,
        }
    }

    /// Datagrams dropped by the mux so far (all slots): queue
    /// overflow, unknown sessions, dead slots, unroutable shorts.
    pub fn dropped_datagrams(&self) -> u64 {
        self.shared.borrow().dropped
    }

    /// Datagrams currently queued for THIS slot.
    pub fn queued_datagrams(&self) -> usize {
        let shared = self.shared.borrow();
        shared.slots[self.slot].queue.len()
    }

    /// Access the shared inner bearer under the non-reentrant single-lane
    /// borrow (used by sans-IO drivers wrapping a
    /// [`QueueBearer`](crate::bearer::QueueBearer) to push inbound
    /// datagrams and drain outbound datagrams).
    ///
    /// # Re-entrancy
    ///
    /// Holds the non-reentrant `MuxSharedCell` borrow for the duration of
    /// `f`. Callers must not invoke any method on a `MuxBearer` handle,
    /// drop a `MuxBearer` handle, or call `poll_recv` directly on the
    /// inner bearer inside `f`.
    pub fn with_inner<R>(&self, f: impl FnOnce(&mut B) -> R) -> R {
        let mut shared = self.shared.borrow();
        f(&mut shared.inner)
    }
}

impl<B: Bearer> Drop for MuxBearer<B> {
    fn drop(&mut self) {
        if std::thread::panicking() && self.shared.in_borrow.get() {
            return;
        }
        let mut shared = self.shared.borrow();
        let drained = match shared.slots.get_mut(self.slot) {
            Some(state) if state.live => {
                let drained: usize = state.queue.iter().map(|(b, _)| b.len()).sum();
                state.queue.clear();
                state.live = false;
                drained
            }
            _ => 0,
        };
        shared.queued_bytes -= drained;
        shared.by_session.retain(|_, s| *s != self.slot);
        shared.awaiting.retain(|_, s| *s != self.slot);
    }
}

impl<B: Bearer> Bearer for MuxBearer<B> {
    type Peer = B::Peer;

    fn same_peer_host(a: &Self::Peer, b: &Self::Peer) -> bool {
        B::same_peer_host(a, b)
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        let mut shared = self.shared.borrow();
        if shared.hello_gated(self.slot, peer, bytes) {
            // Swallowed: the owning session retries on its
            // handshake clock once the outstanding ACK lands.
            return Ok(bytes.len());
        }
        shared.note_hello(self.slot, peer, bytes);
        shared.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        let mut shared = self.shared.borrow();
        let gated = batch
            .iter()
            .any(|(peer, bytes)| shared.hello_gated(self.slot, peer, bytes));
        if !gated {
            for (peer, bytes) in batch {
                shared.note_hello(self.slot, peer, bytes);
            }
            return shared.inner.send_batch(batch);
        }
        // Rare path (a handshake shares a batch with another
        // slot's gate): per-datagram sends preserve production
        // order; swallowed HELLOs count as accepted so the
        // session's prefix accounting stays exact.
        let mut n = 0;
        for (peer, bytes) in batch {
            if shared.hello_gated(self.slot, peer, bytes) {
                n += 1;
                continue;
            }
            shared.note_hello(self.slot, peer, bytes);
            match shared.inner.send(bytes, peer) {
                Ok(_) => n += 1,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    if n == 0 {
                        return Err(e);
                    }
                    break;
                }
            }
        }
        Ok(n)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> io::Result<usize> {
        let mut shared = self.shared.borrow();
        if shared.hello_gated(self.slot, peer, header) {
            return Ok(1);
        }
        shared.note_hello(self.slot, peer, header);
        shared.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        let mut shared = self.shared.borrow();
        let gated = items
            .iter()
            .any(|(header, _)| shared.hello_gated(self.slot, peer, header));
        if !gated {
            for (header, _) in items {
                shared.note_hello(self.slot, peer, header);
            }
            return shared.inner.send_gathers(peer, items);
        }
        let mut n = 0;
        for (header, body) in items {
            if shared.hello_gated(self.slot, peer, header) {
                n += 1;
                continue;
            }
            shared.note_hello(self.slot, peer, header);
            match shared.inner.send_gather(peer, header, body.clone()) {
                Ok(1) => n += 1,
                Ok(_) => break,
                Err(e) => {
                    if n == 0 {
                        return Err(e);
                    }
                    break;
                }
            }
        }
        Ok(n)
    }

    fn submit_tx(&mut self) -> io::Result<()> {
        let mut shared = self.shared.borrow();
        shared.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        let mut shared = self.shared.borrow();
        shared.inner.deferred_submit(on);
    }

    fn arm_receive_on_owner(&mut self) -> io::Result<()> {
        let mut shared = self.shared.borrow();
        shared.inner.arm_receive_on_owner()
    }

    fn reap_foreign(&mut self) -> io::Result<()> {
        let mut shared = self.shared.borrow();
        shared.inner.reap_foreign()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        let mut shared = self.shared.borrow();
        if !shared.slots[self.slot].queue.is_empty() {
            return Ok(0);
        }
        shared.inner.wait_for_completion(cap_us)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        let mut shared = self.shared.borrow();
        // Drain only when this slot has nothing queued: a poll
        // round pops many datagrams, and re-draining the inner
        // bearer per pop would re-poll the ring and re-copy other
        // slots' traffic on every call.
        if shared.slots[self.slot].queue.is_empty() {
            shared.drain()?;
        }
        loop {
            let state = &mut shared.slots[self.slot];
            if !state.live {
                return Ok(None);
            }
            match state.queue.pop_front() {
                Some((bytes, src)) => {
                    shared.queued_bytes -= bytes.len();
                    if bytes.len() > buf.len() {
                        // Cannot happen with a session buffer sized
                        // by max_packet; count and shed regardless.
                        shared.dropped += 1;
                        continue;
                    }
                    buf[..bytes.len()].copy_from_slice(&bytes);
                    return Ok(Some((bytes.len(), src)));
                }
                None => return Ok(None),
            }
        }
    }

    fn capabilities(&self) -> crate::bearer::Capabilities {
        let shared = self.shared.borrow();
        let mut caps = shared.inner.capabilities();
        caps.zero_copy_recv = false;
        caps
    }

    fn sent_packets(&self) -> usize {
        self.shared.borrow().inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.shared.borrow().inner.received_packets()
    }

    fn recv_queue_bytes(&self) -> usize {
        let shared = self.shared.borrow();
        shared.queued_bytes + shared.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.shared.borrow().inner.recv_fill_permille()
    }

    /// The inner bearer's shared ring (a `BatchIoUring` inside hands
    /// it out without any ring call inside the borrow).
    #[cfg(feature = "iouring")]
    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        self.shared.borrow().inner.shared_ring()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::frame::FRAME_TYPE_DATA;
    use crate::rpc::header::{Header, HeaderSpec, HEADER_LEN, VER};
    use crate::rpc::wire::encode_datagram;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    /// A fake inner bearer with test-visible queues (Peer = u32).
    #[derive(Clone, Default)]
    struct FakeInner {
        shared: Arc<Mutex<FakeShared>>,
    }

    #[derive(Default)]
    struct FakeShared {
        inbox: VecDeque<(Vec<u8>, u32)>,
        sent: Vec<(Vec<u8>, u32)>,
        send_batch_calls: usize,
        send_gather_calls: usize,
        send_gathers_calls: usize,
        wait_calls: usize,
        arm_calls: usize,
        reap_foreign_calls: usize,
    }

    impl Bearer for FakeInner {
        type Peer = u32;
        fn send(&mut self, bytes: &[u8], peer: &u32) -> io::Result<usize> {
            self.shared.lock().unwrap().sent.push((bytes.to_vec(), *peer));
            Ok(bytes.len())
        }
        fn send_batch(&mut self, batch: &[(u32, &[u8])]) -> io::Result<usize> {
            let mut s = self.shared.lock().unwrap();
            s.send_batch_calls += 1;
            for (peer, bytes) in batch {
                s.sent.push((bytes.to_vec(), *peer));
            }
            Ok(batch.len())
        }
        fn send_gather(
            &mut self,
            peer: &u32,
            header: &[u8],
            body: bytes::Bytes,
        ) -> io::Result<usize> {
            let mut s = self.shared.lock().unwrap();
            s.send_gather_calls += 1;
            let mut combined = Vec::with_capacity(header.len() + body.len());
            combined.extend_from_slice(header);
            combined.extend_from_slice(&body);
            s.sent.push((combined, *peer));
            Ok(1)
        }
        fn send_gathers(
            &mut self,
            peer: &u32,
            items: &[(&[u8], bytes::Bytes)],
        ) -> io::Result<usize> {
            let mut s = self.shared.lock().unwrap();
            s.send_gathers_calls += 1;
            for (header, body) in items {
                let mut combined = Vec::with_capacity(header.len() + body.len());
                combined.extend_from_slice(header);
                combined.extend_from_slice(body);
                s.sent.push((combined, *peer));
            }
            Ok(items.len())
        }
        fn arm_receive_on_owner(&mut self) -> io::Result<()> {
            self.shared.lock().unwrap().arm_calls += 1;
            Ok(())
        }
        fn reap_foreign(&mut self) -> io::Result<()> {
            self.shared.lock().unwrap().reap_foreign_calls += 1;
            Ok(())
        }
        fn wait_for_completion(&mut self, _cap_us: u64) -> io::Result<usize> {
            self.shared.lock().unwrap().wait_calls += 1;
            Ok(1)
        }
        fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, u32)>> {
            match self.shared.lock().unwrap().inbox.pop_front() {
                Some((datagram, src)) => {
                    buf[..datagram.len()].copy_from_slice(&datagram);
                    Ok(Some((datagram.len(), src)))
                }
                None => Ok(None),
            }
        }
        fn capabilities(&self) -> crate::bearer::Capabilities {
            crate::bearer::Capabilities::default()
        }
        fn sent_packets(&self) -> usize {
            self.shared.lock().unwrap().sent.len()
        }
        fn received_packets(&self) -> usize {
            0
        }
    }

    static PACKET: AtomicUsize = AtomicUsize::new(0);

    fn datagram(type_: u8, session_id: u64) -> Vec<u8> {
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_,
            flags: 0,
            length: HEADER_LEN as u32,
            class: 0,
            hlen: 0,
            session_id,
            packet_number: PACKET.fetch_add(1, Ordering::SeqCst) as u64,
        });
        let mut out = Vec::new();
        encode_datagram(&header, &[], &mut out);
        out
    }

    fn push_inbound(inner: &FakeInner, type_: u8, session_id: u64) {
        push_inbound_from(inner, type_, session_id, 7);
    }

    fn push_inbound_from(inner: &FakeInner, type_: u8, session_id: u64, src: u32) {
        inner
            .shared
            .lock()
            .unwrap()
            .inbox
            .push_back((datagram(type_, session_id), src));
    }

    fn sent_count(inner: &FakeInner) -> usize {
        inner.shared.lock().unwrap().sent.len()
    }

    /// HELLO from slot 0 passes and gates slot 1; the drained ACK
    /// binds slot 0 to its assigned session, clears the gate, and
    /// later datagrams demux by header session id.
    #[test]
    fn hello_gate_serializes_and_ack_binds() {
        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let mut b = a.slot();
        let hello = datagram(FRAME_TYPE_HELLO, 0);

        assert_eq!(a.send(&hello, &7).unwrap(), hello.len());
        assert_eq!(sent_count(&inner), 1, "slot 0's HELLO went out");
        assert_eq!(b.send(&hello, &7).unwrap(), hello.len());
        assert_eq!(sent_count(&inner), 1, "slot 1's HELLO is gated (swallowed)");

        // ACK for slot 0 (header session = the assignment).
        push_inbound(&inner, FRAME_TYPE_HELLO_ACK, 41);
        let mut buf = [0u8; 65536];
        let (n, _) = a.poll_recv(&mut buf).unwrap().expect("ACK routed to slot 0");
        assert_eq!(n, HEADER_LEN);
        assert_eq!(datagram_type(&buf[..n]), FRAME_TYPE_HELLO_ACK);

        // Gate cleared: slot 1's HELLO passes now.
        assert_eq!(b.send(&hello, &7).unwrap(), hello.len());
        assert_eq!(sent_count(&inner), 2, "slot 1's HELLO passes after the ACK");

        push_inbound(&inner, FRAME_TYPE_HELLO_ACK, 42);
        let _ = b.poll_recv(&mut buf).unwrap().expect("ACK routed to slot 1");

        // DATA demuxes by assigned session.
        push_inbound(&inner, FRAME_TYPE_DATA, 42);
        push_inbound(&inner, FRAME_TYPE_DATA, 41);
        let (n, _) = b.poll_recv(&mut buf).unwrap().expect("session-42 datagram");
        assert_eq!(datagram_session(&buf[..n]), 42);
        let (n, _) = a.poll_recv(&mut buf).unwrap().expect("session-41 datagram");
        assert_eq!(datagram_session(&buf[..n]), 41);
    }

    /// A slot's queue caps at MUX_QUEUE_CAP; overflow drops are
    /// counted and do not disturb the other slot.
    #[test]
    fn queue_cap_drops_and_counts() {
        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let mut b = a.slot();
        // Bind both slots to sessions 1 and 2 via HELLO/ACK cycles.
        let hello = datagram(FRAME_TYPE_HELLO, 0);
        let mut buf = [0u8; 65536];
        let _ = a.send(&hello, &7).unwrap();
        push_inbound(&inner, FRAME_TYPE_HELLO_ACK, 1);
        let _ = a.poll_recv(&mut buf).unwrap();
        let _ = b.send(&hello, &7).unwrap();
        push_inbound(&inner, FRAME_TYPE_HELLO_ACK, 2);
        let _ = b.poll_recv(&mut buf).unwrap();

        // Flood session 1 far past the cap; slot 1's poll drains.
        for _ in 0..MUX_QUEUE_CAP + 50 {
            push_inbound(&inner, FRAME_TYPE_DATA, 1);
        }
        push_inbound(&inner, FRAME_TYPE_DATA, 2);
        // Bounded drains (64/call): poll until the tail datagram
        // routes through.
        let mut got = None;
        for _ in 0..100 {
            if let Ok(Some((n, _))) = b.poll_recv(&mut buf) {
                got = Some(n);
                break;
            }
        }
        let n = got.expect("slot 1 datagram intact");
        assert_eq!(datagram_session(&buf[..n]), 2);
        assert_eq!(a.queued_datagrams(), MUX_QUEUE_CAP);
        assert_eq!(a.dropped_datagrams(), 50, "overflow beyond the cap is counted");
    }

    /// After a re-HELLO binds a fresh session id, datagrams under
    /// the OLD id still route to the slot (in-flight replies).
    #[test]
    fn old_session_binding_survives_rebind() {
        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let hello = datagram(FRAME_TYPE_HELLO, 0);
        let mut buf = [0u8; 65536];
        let _ = a.send(&hello, &7).unwrap();
        push_inbound(&inner, FRAME_TYPE_HELLO_ACK, 7);
        let _ = a.poll_recv(&mut buf).unwrap();

        // Re-HELLO (seq wrap): fresh ACK binds session 8.
        let _ = a.send(&hello, &7).unwrap();
        push_inbound(&inner, FRAME_TYPE_HELLO_ACK, 8);
        let _ = a.poll_recv(&mut buf).unwrap();

        push_inbound(&inner, FRAME_TYPE_DATA, 7);
        push_inbound(&inner, FRAME_TYPE_DATA, 8);
        let (n, _) = a.poll_recv(&mut buf).unwrap().expect("old-session datagram routes");
        assert_eq!(datagram_session(&buf[..n]), 7);
        let (n, _) = a.poll_recv(&mut buf).unwrap().expect("new-session datagram routes");
        assert_eq!(datagram_session(&buf[..n]), 8);
        assert_eq!(a.dropped_datagrams(), 0);
    }

    /// Distinct servers allocate overlapping session ids (each
    /// starts at 1): bindings are namespaced by source peer, so
    /// session 1 from server 99 and session 1 from server 100
    /// demux to different slots.
    #[test]
    fn same_session_id_from_two_peers_demuxes_by_source() {
        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let mut b = a.slot();
        let hello = datagram(FRAME_TYPE_HELLO, 0);
        let mut buf = [0u8; 65536];

        let _ = a.send(&hello, &99).unwrap();
        push_inbound_from(&inner, FRAME_TYPE_HELLO_ACK, 1, 99);
        let _ = a.poll_recv(&mut buf).unwrap().expect("ACK for a");
        let _ = b.send(&hello, &100).unwrap();
        push_inbound_from(&inner, FRAME_TYPE_HELLO_ACK, 1, 100);
        let _ = b.poll_recv(&mut buf).unwrap().expect("ACK for b");

        push_inbound_from(&inner, FRAME_TYPE_DATA, 1, 100);
        push_inbound_from(&inner, FRAME_TYPE_DATA, 1, 99);
        let (n, src) = b.poll_recv(&mut buf).unwrap().expect("server-100 datagram to b");
        assert_eq!(src, 100);
        assert_eq!(n, HEADER_LEN);
        let (n, src) = a.poll_recv(&mut buf).unwrap().expect("server-99 datagram to a");
        assert_eq!(src, 99);
        assert_eq!(n, HEADER_LEN);
        assert_eq!(a.dropped_datagrams(), 0);
    }

    /// Dropping a slot handle unregisters it: its session's
    /// datagrams drop (counted), and a gated handshake it owned
    /// stops blocking the next slot.
    #[test]
    fn drop_unregisters_and_releases_gate() {
        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let b = a.slot();
        let hello = datagram(FRAME_TYPE_HELLO, 0);
        let _ = a.send(&hello, &7).unwrap(); // a awaits its ACK
        drop(a);

        // The gate is released with the slot.
        let mut b = b;
        let _ = b.send(&hello, &7).unwrap();
        assert_eq!(sent_count(&inner), 2, "slot 1 HELLO passes after slot 0 dropped");

        // Session 41 (never bound; slot 0 died before its ACK)
        // drops as unroutable.
        push_inbound(&inner, FRAME_TYPE_DATA, 41);
        let mut buf = [0u8; 65536];
        assert!(b.poll_recv(&mut buf).unwrap().is_none());
        assert_eq!(b.dropped_datagrams(), 1);
    }

    /// Handshakes to distinct peers proceed in parallel without
    /// head-of-line blocking each other.
    #[test]
    fn handshakes_to_distinct_peers_are_not_gated() {
        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let mut b = a.slot();
        let hello = datagram(FRAME_TYPE_HELLO, 0);
        let mut buf = [0u8; 65536];

        assert_eq!(a.send(&hello, &10).unwrap(), hello.len());
        assert_eq!(b.send(&hello, &20).unwrap(), hello.len());
        assert_eq!(
            sent_count(&inner),
            2,
            "HELLOs to distinct peers must not gate each other"
        );

        // ACK from peer 20 arrives before peer 10 and binds to slot b.
        push_inbound_from(&inner, FRAME_TYPE_HELLO_ACK, 5, 20);
        let (n, src) = b.poll_recv(&mut buf).unwrap().expect("ACK for slot b");
        assert_eq!(src, 20);
        assert_eq!(datagram_session(&buf[..n]), 5);

        push_inbound_from(&inner, FRAME_TYPE_HELLO_ACK, 5, 10);
        let (n, src) = a.poll_recv(&mut buf).unwrap().expect("ACK for slot a");
        assert_eq!(src, 10);
        assert_eq!(datagram_session(&buf[..n]), 5);
        assert_eq!(a.dropped_datagrams(), 0);
    }

    #[test]
    fn fuzz_decode_datagram_and_hello_ack_routing() {
        use crate::rpc::wire::{build_datagram, decode_datagram};

        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next_u64 = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let mut b = a.slot();
        let hello = datagram(FRAME_TYPE_HELLO, 0);
        assert_eq!(a.send(&hello, &10).unwrap(), hello.len());
        let mut buf = [0u8; 65536];

        // 2,000 deterministic mutated / truncated / random datagrams.
        for i in 0..2_000usize {
            let mode = i % 4;
            let bytes: Vec<u8> = match mode {
                0 => {
                    // Completely random length (0..=128) and bytes.
                    let len = (next_u64() as usize) % 129;
                    (0..len).map(|_| (next_u64() & 0xff) as u8).collect()
                }
                1 => {
                    // Valid HELLO_ACK truncated to a random prefix.
                    let valid = build_datagram(FRAME_TYPE_HELLO_ACK, 77, i as u64, &[1, 2, 3, 4]);
                    let cut = (next_u64() as usize) % valid.len();
                    valid[..cut].to_vec()
                }
                2 => {
                    // Valid HELLO_ACK with 1-3 mutated bytes.
                    let mut valid =
                        build_datagram(FRAME_TYPE_HELLO_ACK, 88, i as u64, &[0xaa; 16]);
                    let flips = 1 + ((next_u64() as usize) % 3);
                    for _ in 0..flips {
                        let idx = (next_u64() as usize) % valid.len();
                        valid[idx] ^= ((next_u64() & 0xff) as u8) | 1;
                    }
                    valid
                }
                _ => {
                    // Valid DATA datagram with unknown session id.
                    build_datagram(FRAME_TYPE_DATA, 0xdead_0000 + i as u64, i as u64, &[0x55; 8])
                }
            };

            // Must never panic.
            let _ = decode_datagram(&bytes);

            // Push from an unrelated peer (99): must not hijack slot a's pending handshake to peer 10.
            let mut q = inner.shared.lock().unwrap();
            q.inbox.push_back((bytes, 99));
            drop(q);
            let _ = a.poll_recv(&mut buf).unwrap();
            let _ = b.poll_recv(&mut buf).unwrap();
        }

        // Legitimate HELLO_ACK from peer 10 still binds cleanly to slot a.
        push_inbound_from(&inner, FRAME_TYPE_HELLO_ACK, 4242, 10);
        let (n, src) = a.poll_recv(&mut buf).unwrap().expect("ACK for slot a");
        assert_eq!(src, 10);
        assert_eq!(datagram_session(&buf[..n]), 4242);
    }

    #[test]
    fn zero_copy_gather_and_lifecycle_forwarding() {
        let inner = FakeInner::default();
        let mut a = MuxBearer::new(inner.clone());
        let mut b = a.slot();
        let hello = datagram(FRAME_TYPE_HELLO, 0);
        let data = datagram(FRAME_TYPE_DATA, 11);

        // Bind slot a to session 11.
        assert_eq!(a.send(&hello, &7).unwrap(), hello.len());
        push_inbound(&inner, FRAME_TYPE_HELLO_ACK, 11);
        let mut buf = [0u8; 65536];
        let _ = a.poll_recv(&mut buf).unwrap().expect("ACK for slot a");

        // send_gather and send_gathers forward directly without send_batch.
        assert_eq!(
            a.send_gather(&7, &data, bytes::Bytes::from_static(b"body"))
                .unwrap(),
            1
        );
        let items = [
            (data.as_slice(), bytes::Bytes::from_static(b"one")),
            (data.as_slice(), bytes::Bytes::from_static(b"two")),
        ];
        assert_eq!(a.send_gathers(&7, &items).unwrap(), 2);
        {
            let s = inner.shared.lock().unwrap();
            assert_eq!(s.send_batch_calls, 0, "must not fall back to send_batch");
            assert_eq!(s.send_gather_calls, 1);
            assert_eq!(s.send_gathers_calls, 1);
        }

        // Lifecycle methods forward directly.
        a.arm_receive_on_owner().unwrap();
        a.reap_foreign().unwrap();
        {
            let s = inner.shared.lock().unwrap();
            assert_eq!(s.arm_calls, 1);
            assert_eq!(s.reap_foreign_calls, 1);
        }

        // wait_for_completion forwards when slot queue is empty.
        assert_eq!(a.queued_datagrams(), 0);
        assert_eq!(a.wait_for_completion(100).unwrap(), 1);
        assert_eq!(inner.shared.lock().unwrap().wait_calls, 1);

        // Fill slot a's queue by polling from slot b (which routes slot a's datagram).
        push_inbound(&inner, FRAME_TYPE_DATA, 11);
        assert!(b.poll_recv(&mut buf).unwrap().is_none());
        assert_eq!(a.queued_datagrams(), 1);

        // With queued datagrams for slot a, wait_for_completion returns Ok(0)
        // immediately without calling inner.wait_for_completion.
        assert_eq!(a.wait_for_completion(100).unwrap(), 0);
        assert_eq!(
            inner.shared.lock().unwrap().wait_calls,
            1,
            "inner wait_for_completion must not be called when slot queue is non-empty"
        );
    }
}
