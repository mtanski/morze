//! Bearers: the fast ways packets move.
//!
//! - AF_XDP (`af_xdp`, `af_xdp_bearer`): zero-copy XSK socket bearer.
//! - Two bearers under one, by traffic class (`dual`): `lat`
//!   datagrams on one socket, `blk` on another (design.md, N18).
//! - io_uring batch (`iouring_batch`): multishot receive into a
//!   provided buffer ring, one armed SQE for every datagram,
//!   single-peer via the peer slot.
//! - Client mux (`mux`): many client sessions over one inner
//!   bearer, demuxed by header session id into per-slot queues.
//!
//! The `Bearer` trait is the seam every upper layer talks through:
//! the reactor, the transport glue and `snode` do not know whether a
//! packet left through a kernel UDP socket, an AF_PACKET window or a
//! RDMA queue pair. Adding another bearer means implementing the
//! trait, not touching anything above.
//!
//! A bearer moves datagrams: one per `send`, or a whole batch per
//! `send_batch` (the default implementation falls back to per-datagram
//! sends). It returns one datagram per `poll_recv`. The upper layer
//! owns the flows, streams, grants and credits; the bearer only moves
//! bytes and tells the upper layer where a datagram came from.

#[cfg(feature = "iouring")]
pub mod af_xdp;
#[cfg(feature = "iouring")]
pub mod af_xdp_bearer;
pub mod dual;
#[cfg(feature = "iouring")]
pub mod iouring_batch;
pub mod metrics;
pub mod mux;
pub mod queue;
#[cfg(feature = "iouring")]
pub mod reuseport_bpf;
pub mod udp;
#[cfg(feature = "iouring")]
pub mod xdp_pkt;

#[cfg(feature = "iouring")]
pub use af_xdp::{raise_memlock, AfXdpError, UmemConfig, XdpBindMode, XdpSocket};
#[cfg(feature = "iouring")]
pub use af_xdp_bearer::{
    AfXdpBearer, AfXdpConfig, NeighborResolver, XdpAttachMode, XskMapProgram, XDP_FLAGS_SKB_MODE,
};
pub use dual::DualBearer;
#[cfg(feature = "iouring")]
pub use iouring_batch::{
    path_mtu_to, BatchIoUring, MULTI_IOVEC_GSO_RUN_MAX_BYTES, MULTI_IOVEC_GSO_SEG_MAX,
};
pub use mux::{MuxBearer, MUX_QUEUE_CAP};
pub use queue::QueueBearer;
#[cfg(feature = "iouring")]
pub use reuseport_bpf::{
    attach_reuseport_cbpf, bind_reuseport_udp, build_reuseport_cbpf, validate_lane_count,
    MAX_REUSEPORT_LANES, SESSION_ID_BYTE_OFFSET, UDP_HEADER_LEN,
};
pub use udp::StdUdpBearer;

/// The largest UDP payload one datagram can carry over IPv4: 65 535
/// minus the 20-byte IP and 8-byte UDP headers. A larger datagram is
/// refused by the kernel at completion time (`EMSGSIZE`) and the
/// session can only see it as wire loss, so EVERY send path checks
/// against this before queueing. `max_packet` (the arena buffer
/// size) is larger than this: the ring's slots are 64 KiB, so a
/// datagram that fits the slot can still exceed the wire.
pub const UDP_PAYLOAD_MAX: usize = 65507;

/// The payload-limit refusal's marker payload.
#[derive(Debug, thiserror::Error)]
#[error("datagram of {0} bytes exceeds the UDP payload limit ({UDP_PAYLOAD_MAX})")]
struct UdpPayloadLimit(usize);

/// The one error an oversize datagram produces (`len > UDP_PAYLOAD_MAX`).
pub(crate) fn udp_payload_limit_error(len: usize) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, UdpPayloadLimit(len))
}

/// True exactly when `e` is [`udp_payload_limit_error`]: the one
/// refusal that must never wedge the TX outbox.
pub(crate) fn is_udp_payload_limit_error(e: &std::io::Error) -> bool {
    e.get_ref()
        .is_some_and(|inner| inner.downcast_ref::<UdpPayloadLimit>().is_some())
}

/// Request a larger kernel socket buffer for a UDP bearer's socket.
///
/// A burst of small RPCs can overflow the default receive buffer
/// (~212 KiB unless raised) faster than a single lane drains it, and
/// the kernel silently drops datagrams when it does -- visible as
/// `RcvbufErrors` in /proc/net/snmp. The engine recovers by resending
/// (protocol.md, section 7), but a generous buffer absorbs the burst
/// instead. The kernel doubles the requested value and caps it at
/// `net.core.rmem_max`/`wmem_max`, so where those caps are small this
/// is clamped to today's behavior and the resend timer carries the
/// load.
pub(crate) fn size_socket_buffers(socket: &std::net::UdpSocket) {
    let want = crate::config::socket_buffer_bytes();
    let sock = socket2::SockRef::from(socket);
    // A buffer-size request cannot fail in a way worth reporting: a
    // clamped request still beats the default, and an unsupported
    // option leaves the default in place.
    let _ = sock.set_recv_buffer_size(want);
    let _ = sock.set_send_buffer_size(want);
}

/// One datagram received into a ring-owned buffer (zero-copy RX):
/// the bytes are read in place via `as_slice`. Dropping the handle
/// only frees the arena slot; republication to the kernel ring is
/// the bearer's job, via `Bearer::recycle_owned`, which the session
/// calls when it is done with the datagram. Handles never leave
/// the polling thread (one lane, one thread), so the return path
/// needs no lock and no atomic queue.
///
/// Exception: client reassembly frames convert the handle into a
/// `bytes::Bytes` owner (`Bytes::from_owner`), whose drop the
/// session cannot schedule. For those, `set_recycle_queue`
/// attaches the bearer's drop-recycle queue: on drop the slot id
/// is queued and republished at the bearer's next reap. `RecycleQueue`
/// is lock-free (zero mutexes on drop or drain).
/// Lock-free indexed MPSC queue for dropped zero-copy `Buf` handles.
///
/// Producers (frame owners dropped on any thread) push their `Buf`
/// handle here; the single owning lane thread drains and republishes
/// them together. Holding the full `Buf` prevents freeing the arena
/// slot before the kernel ring receives the buffer id again.
#[cfg(feature = "iouring")]
struct RecycleQueueInner {
    slots: Box<[std::cell::UnsafeCell<Option<reactor_core::buf::Buf>>]>,
    next: Box<[std::sync::atomic::AtomicU32]>,
    /// Low 32 bits = head slot index (or `RECYCLE_EMPTY`);
    /// high 32 bits = monotonic ABA tag.
    head: std::sync::atomic::AtomicU64,
    len: std::sync::atomic::AtomicUsize,
}

// SAFETY: Each `Buf` holds a unique `bid` slot index leased to at most
// one owner at a time. Producers write `slots[idx]` and `next[idx]`
// while owning that `Buf`, then publish `idx` via a Release CAS on
// `head`. The single consumer acquires the chain via an Acquire CAS on
// `head`, reads `next[cur]` and takes `slots[cur]` before decrementing
// `len` or invoking `f` (which is the only thing that may republish
// `cur`).
#[cfg(feature = "iouring")]
unsafe impl Send for RecycleQueueInner {}
#[cfg(feature = "iouring")]
unsafe impl Sync for RecycleQueueInner {}

#[cfg(feature = "iouring")]
const RECYCLE_EMPTY: u32 = u32::MAX;

#[cfg(feature = "iouring")]
#[derive(Clone)]
pub struct RecycleQueue(std::sync::Arc<RecycleQueueInner>);

#[cfg(feature = "iouring")]
impl RecycleQueue {
    /// Allocate a lock-free indexed MPSC recycle queue covering buffer IDs `0..capacity`.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity < RECYCLE_EMPTY as usize, "RecycleQueue capacity overflow");
        let slots = (0..capacity)
            .map(|_| std::cell::UnsafeCell::new(None))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let next = (0..capacity)
            .map(|_| std::sync::atomic::AtomicU32::new(RECYCLE_EMPTY))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self(std::sync::Arc::new(RecycleQueueInner {
            slots,
            next,
            head: std::sync::atomic::AtomicU64::new(u64::from(RECYCLE_EMPTY)),
            len: std::sync::atomic::AtomicUsize::new(0),
        }))
    }

    /// Push a dropped `Buf` handle onto the queue (callable from any thread).
    pub fn push(&self, buf: reactor_core::buf::Buf) {
        use std::sync::atomic::Ordering;
        let idx = buf.bid() as usize;
        assert!(idx < self.0.slots.len(), "RecycleQueue bid out of bounds");
        // SAFETY: unique slot lease invariant guarantees exclusive access
        // to `slots[idx]` and `next[idx]` while we own `buf`.
        let slot = unsafe { &mut *self.0.slots[idx].get() };
        assert!(slot.is_none(), "RecycleQueue duplicate push for bid {idx}");
        *slot = Some(buf);
        self.0.len.fetch_add(1, Ordering::Relaxed);

        let mut head = self.0.head.load(Ordering::Relaxed);
        loop {
            let old_idx = head as u32;
            let next_tag = ((head >> 32) as u32).wrapping_add(1);
            self.0.next[idx].store(old_idx, Ordering::Relaxed);
            let new_head = (u64::from(next_tag) << 32) | u64::from(idx as u32);
            match self.0.head.compare_exchange_weak(
                head,
                new_head,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => head = actual,
            }
        }
    }

    /// Drain all queued buffers on the single owning lane thread.
    pub fn drain_with(&self, mut f: impl FnMut(reactor_core::buf::Buf)) {
        use std::sync::atomic::Ordering;
        let mut head = self.0.head.load(Ordering::Relaxed);
        if (head as u32) == RECYCLE_EMPTY {
            return;
        }
        let cur = loop {
            let old_idx = head as u32;
            if old_idx == RECYCLE_EMPTY {
                return;
            }
            let next_tag = ((head >> 32) as u32).wrapping_add(1);
            let new_head = (u64::from(next_tag) << 32) | u64::from(RECYCLE_EMPTY);
            match self.0.head.compare_exchange_weak(
                head,
                new_head,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => break old_idx,
                Err(actual) => head = actual,
            }
        };
        struct DrainGuard<'a> {
            queue: &'a RecycleQueueInner,
            cur: u32,
        }
        impl Drop for DrainGuard<'_> {
            fn drop(&mut self) {
                use std::sync::atomic::Ordering;
                while self.cur != RECYCLE_EMPTY {
                    let idx = self.cur as usize;
                    let nxt = self.queue.next[idx].load(Ordering::Relaxed);
                    // SAFETY: the single consumer exclusively owns the detached
                    // chain starting at `self.cur`.
                    let buf = unsafe { (*self.queue.slots[idx].get()).take() };
                    self.queue.len.fetch_sub(1, Ordering::Relaxed);
                    self.cur = nxt;
                    drop(buf);
                }
            }
        }
        let mut guard = DrainGuard {
            queue: &self.0,
            cur,
        };
        while guard.cur != RECYCLE_EMPTY {
            let idx = guard.cur as usize;
            let nxt = self.0.next[idx].load(Ordering::Relaxed);
            // Read `nxt` and take `slots[idx]` BEFORE decrementing `len` or
            // calling `f`, so even if `f` immediately republishes `cur`,
            // `slots[idx]` and `next[idx]` are already completely vacated.
            let buf = unsafe { (*self.0.slots[idx].get()).take() }
                .expect("queued slot empty");
            self.0.len.fetch_sub(1, Ordering::Relaxed);
            guard.cur = nxt;
            f(buf);
        }
    }

    /// Number of queued buffers (relaxed snapshot).
    pub fn len(&self) -> usize {
        self.0.len.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// True when no buffers are currently queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

enum RecvBacking {
    #[cfg(feature = "iouring")]
    Arena(reactor_core::buf::Buf),
    Owned(Vec<u8>),
}

pub struct OwnedRecv {
    /// Backing storage. `None` only between `Drop` queueing it and
    /// the struct being torn down, so `Drop` can move it out safely.
    buf: Option<RecvBacking>,
    #[cfg(feature = "iouring")]
    recycle: Option<RecycleQueue>,
    /// `bytes::Buf` read cursor (from_owner consumers only; the
    /// inherent `as_slice` always reads the whole datagram).
    pos: usize,
    /// Payload offset inside the backing buffer: the bearer's
    /// receive header (peer name etc.) sits in front of the
    /// datagram. `as_slice` presents the datagram-relative view
    /// `&buf[start..]`, so no header-strip copy is needed.
    start: usize,
}

impl OwnedRecv {
    /// Wrap one filled arena buffer for handoff to the session.
    /// The bearer sets the buffer's used length before handing it
    /// out; `as_slice` reads exactly the datagram.
    #[cfg(feature = "iouring")]
    pub fn new(buf: reactor_core::buf::Buf) -> Self {
        Self {
            buf: Some(RecvBacking::Arena(buf)),
            recycle: None,
            pos: 0,
            start: 0,
        }
    }

    /// Wrap a filled arena buffer whose datagram payload starts at
    /// `start` (bearer receive-header prefix). The buffer's used
    /// length covers prefix + datagram; `as_slice` reads only the
    /// datagram span.
    #[cfg(feature = "iouring")]
    pub fn new_at(buf: reactor_core::buf::Buf, start: usize) -> Self {
        Self {
            buf: Some(RecvBacking::Arena(buf)),
            recycle: None,
            pos: 0,
            start,
        }
    }

    /// Wrap a heap-owned datagram buffer (e.g., assembled from
    /// multi-buffer AF_XDP `XDP_USE_SG` fragments whose UMEM chunks
    /// were already recycled back to the fill ring) whose payload
    /// starts at `start`.
    pub fn from_vec(buf: Vec<u8>, start: usize) -> Self {
        Self {
            buf: Some(RecvBacking::Owned(buf)),
            #[cfg(feature = "iouring")]
            recycle: None,
            pos: 0,
            start,
        }
    }

    /// Attach the drop-recycle queue (client frame owners only;
    /// see the type doc). On drop the WHOLE buffer handle moves to
    /// the queue; the lane frees and republishes it in one step.
    #[cfg(feature = "iouring")]
    pub(crate) fn set_recycle_queue(&mut self, q: RecycleQueue) {
        self.recycle = Some(q);
    }

    /// Take the arena buffer handle out of this `OwnedRecv` for
    /// `recycle_owned`: returns `None` for heap-owned buffers whose
    /// UMEM chunks were already recycled.
    #[cfg(feature = "iouring")]
    pub(crate) fn try_into_buf(mut self) -> Option<reactor_core::buf::Buf> {
        match self.buf.take() {
            Some(RecvBacking::Arena(buf)) => Some(buf),
            _ => None,
        }
    }

    /// Take the backing buffer for `recycle_owned`: returns `Ok(buf)`
    /// for arena buffers or `Err(Some(vec))` for heap-owned buffers so
    /// bearers can reclaim reassembly scratch storage.
    #[cfg(feature = "iouring")]
    pub(crate) fn into_buf_or_vec(mut self) -> Result<reactor_core::buf::Buf, Option<Vec<u8>>> {
        match self.buf.take() {
            Some(RecvBacking::Arena(buf)) => Ok(buf),
            Some(RecvBacking::Owned(vec)) => Err(Some(vec)),
            None => Err(None),
        }
    }

    /// Take the buffer handle out of this `OwnedRecv` for
    /// `recycle_owned`: the handle is returned on the caller's
    /// thread, where freeing and republishing happen together.
    #[cfg(feature = "iouring")]
    pub(crate) fn into_buf(self) -> reactor_core::buf::Buf {
        self.try_into_buf()
            .expect("OwnedRecv holds an arena buffer until drop")
    }

    /// The datagram's bytes, read in place (no copy). The span
    /// starts at the recorded payload offset, so callers index
    /// datagram-relative exactly as after a header-strip copy.
    pub fn as_slice(&self) -> &[u8] {
        match self.buf.as_ref().expect("buffer present until drop") {
            #[cfg(feature = "iouring")]
            RecvBacking::Arena(buf) => &buf.as_slice()[self.start..],
            RecvBacking::Owned(buf) => &buf[self.start..],
        }
    }
}

impl Drop for OwnedRecv {
    fn drop(&mut self) {
        // A frame owner (a `Bytes::from_owner` view) is dropped on
        // whatever thread releases it. Move the WHOLE buffer handle
        // into the recycle queue -- do NOT drop it here. `Buf::drop`
        // is what frees the slot, and the slot must stay unfree
        // until the lane has republished it to the kernel ring (see
        // RecycleQueue): freeing it here opened a window in which the
        // buffer was on the free list but not yet in the ring, so the
        // next completion naming it was taken as a fresh buffer and
        // the buffer ended up owned twice and published twice.
        #[cfg(feature = "iouring")]
        if let Some(q) = &self.recycle {
            if let Some(RecvBacking::Arena(buf)) = self.buf.take() {
                q.push(buf);
            }
        }
    }
}

impl AsRef<[u8]> for OwnedRecv {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl bytes::Buf for OwnedRecv {
    fn remaining(&self) -> usize {
        self.as_slice().len() - self.pos
    }

    fn chunk(&self) -> &[u8] {
        &self.as_slice()[self.pos..]
    }

    fn advance(&mut self, cnt: usize) {
        self.pos += cnt;
    }
}

/// What a bearer can do, answered in ONE struct (REVIEW.md R5): the
/// value-shaped capability queries a `Bearer` exposes -- `max_packet`,
/// `path_mtu`, `multi_iovec_gso_seg_max`, `zero_copy_recv` -- gathered
/// so a WRAPPER (`ConfiguredMtu`, `MuxBearer`, `DualBearer`, ...) has
/// a single thing to forward and cannot forget a field. The bug this
/// closes: `ConfiguredMtu` forwarded `path_mtu` but not the GSO
/// segment cap, so the zero-copy gather path never ran under `--mtu`
/// and two full payload copies per reply stayed for a day while the
/// loopback tests (no wrapper) passed. A bearer that overrides
/// `capabilities()` fills these fields directly (the per-query trait
/// methods read them) and must not call those methods inside it --
/// that would recurse through the defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capabilities {
    /// The largest datagram this bearer may carry.
    pub max_packet: usize,
    /// The path MTU the session sizes its frames against
    /// (`config::PATH_MTU_DEFAULT` when there is no discovery).
    pub path_mtu: u32,
    /// The multi-iovec GSO segment cap (`None`: no segmented gather
    /// sends; callers keep the fold path).
    pub multi_iovec_gso_seg_max: Option<usize>,
    /// Whether zero-copy receive (`poll_recv_owned`) is available.
    pub zero_copy_recv: bool,
}

impl Default for Capabilities {
    /// The unconstrained default: `max_packet` and `path_mtu` at the
    /// datagram ceiling (what test bearers report), no GSO, no
    /// zero-copy receive -- the old trait defaults, verbatim.
    fn default() -> Self {
        Self {
            max_packet: 65536,
            path_mtu: crate::config::PATH_MTU_DEFAULT,
            multi_iovec_gso_seg_max: None,
            zero_copy_recv: false,
        }
    }
}

/// One source handle is returned by `poll_recv` and consumed by `send`.
/// UDP / AF_XDP: the socket address.
///
/// What a bearer can do is answered in ONE struct (REVIEW.md R5): the
/// value-shaped capability queries the trait exposes -- `max_packet`,
/// `path_mtu`, `multi_iovec_gso_seg_max`, `zero_copy_recv` -- are
/// gathered in [`Capabilities`], so a WRAPPER (`ConfiguredMtu`,
/// `MuxBearer`, `DualBearer`, ...) has a single thing to forward and
/// cannot forget a field. The bug this closes: `ConfiguredMtu`
/// forwarded `path_mtu` but not the GSO segment cap, the zero-copy
/// gather path never ran under `--mtu`, and two full payload copies
/// per reply stayed for a day while the loopback tests (no wrapper)
/// passed. [`Bearer::capabilities`] has NO default: an
/// `impl Bearer for` that forgets it does not compile. A bearer that
/// overrides `capabilities()` fills its fields directly (the
/// per-query methods read them) and must not call those methods
/// inside it -- that would recurse through the defaults. Diagnostics
/// counters (`gso_stats`, `ring_buffers`, ...) are state, not
/// capability: they stay per-query methods.
pub trait Bearer: Send {
    /// Everything this bearer can do, in one struct: a bearer fills
    /// what it IS, a wrapper forwards its inner's struct (overriding
    /// only what it intentionally changes). No default on purpose:
    /// see [`Capabilities`].
    fn capabilities(&self) -> Capabilities;

    /// The address that identifies one peer.
    type Peer: Clone + PartialEq + Eq + std::hash::Hash + Send + 'static;

    /// True when `a` and `b` belong to the same remote host (used to accept
    /// `CLASS_BLK` streaming replies from a `DualBearer`'s bulk port on the
    /// same IP while still rejecting off-host spoofed packets).
    fn same_peer_host(a: &Self::Peer, b: &Self::Peer) -> bool {
        a == b
    }

    /// Send one datagram to `peer`; returns how many bytes were sent.
    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize>;

    /// Hand a batch of datagrams to the wire with as few syscalls as
    /// the bearer can. "Sent" still means handed to the kernel before
    /// this returns: no deferral. Returns how many datagrams the kernel
    /// accepted.
    ///
    /// The default falls back to one `send` per datagram, stopping at
    /// the first refusal: `WouldBlock` (kernel queue full) and any
    /// failure after message 0 end the batch as `Ok(n)` -- partial
    /// batches are legal and visible through the count. Only a failure
    /// on message 0 itself is `Err`, mirroring how `sendmmsg` reports.
    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> {
        let mut n = 0;
        for (peer, bytes) in batch {
            match self.send(bytes, peer) {
                Ok(_) => n += 1,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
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

    /// Send one datagram as header + body iovecs without copying
    /// the body: `header` is copied into the bearer's TX slot, the
    /// body `Bytes` is held by the bearer until the send completes
    /// (dropped at its CQE). Returns 1 accepted, 0 backpressured
    /// (retry later), Err only when nothing was accepted and the
    /// send itself failed. Default: join + `send_batch` (one copy).
    /// Submission may be deferred to `submit_tx` (batch bearers
    /// queue the SQE and submit once per flush).
    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> std::io::Result<usize> {
        let mut joined = Vec::with_capacity(header.len() + body.len());
        joined.extend_from_slice(header);
        joined.extend_from_slice(&body);
        self.send_batch(&[(peer.clone(), &joined[..])])
    }

    /// Submit any queued TX work (gather sends queue SQEs without
    /// submitting; `send_batch` submits internally). Default no-op.
    fn submit_tx(&mut self) -> std::io::Result<()> {
        Ok(())
    }

    /// Defer ring submits while `on`: `send_batch` queues its SQEs
    /// without submitting, and one `submit_tx` at the batch end
    /// covers the whole round instead of one syscall per batch
    /// call. The session sets this for the duration of a poll round
    /// (and around completion drains); bearers without a ring
    /// deliver synchronously regardless, so the default is no-op.
    fn deferred_submit(&mut self, _on: bool) {}

    /// Arm the receive path on the thread that now owns this
    /// bearer. Called ONCE, deliberately, at the lane hand-off --
    /// before the lane reactor's first round -- so the receive's
    /// io_uring task work pins to the thread that will serve it,
    /// and no datagram is ever served (or slept on) while the
    /// socket has no receive armed. Bind stays enter-free (it may
    /// run on any thread); a bearer whose arm is still due also
    /// covers it at its first poll_recv. Default: nothing to arm.
    fn arm_receive_on_owner(&mut self) -> std::io::Result<()> {
        Ok(())
    }

    /// Send a run of gather datagrams (`items`: (header, body)
    /// pairs, same peer, equal total lengths) as one segmented
    /// send where the bearer supports it. Returns how many
    /// datagrams were accepted (all-or-nothing on segmented
    /// bearers; prefix acceptance allowed on the default loop).
    /// Default: one `send_gather` per item.
    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        let mut n = 0;
        for (header, body) in items {
            match self.send_gather(peer, header, body.clone()) {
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

    /// Try to receive one datagram; `Ok(None)` when nothing is pending.
    /// Returns the byte count and the source of the datagram.
    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>>;

    /// The largest datagram total this bearer takes in a MULTI-iovec
    /// GSO run -- one segmented send where every segment is TWO
    /// iovecs (a packed header plus a held body `Bytes`), so a run
    /// of gather datagrams leaves zero-copy -- or `None` when such
    /// runs are not supported and callers must keep the fold path
    /// (bodies copied contiguously into staging, one iovec per
    /// segment through `send_batch`). Probed on the io_uring bearer
    /// (2026-12-18): the kernel's EMSGSIZE refusal for one
    /// multi-iovec UDP_SEGMENT send is about the send's TOTAL bytes
    /// (past the UDP payload maximum, `MULTI_IOVEC_GSO_RUN_MAX_BYTES`
    /// adds margin), not the per-segment size; this cap keeps each
    /// SEGMENT conservative.
    /// Default: `capabilities().multi_iovec_gso_seg_max`.
    fn multi_iovec_gso_seg_max(&self) -> Option<usize> {
        self.capabilities().multi_iovec_gso_seg_max
    }

    /// Zero-copy receive is available: `poll_recv_owned` hands over
    /// ring-owned buffers the session reads in place (no copy into a
    /// caller buffer) and drops to recycle. Default false: sessions
    /// use the copying `poll_recv` above.
    fn zero_copy_recv(&self) -> bool {
        self.capabilities().zero_copy_recv
    }

    /// Take one received datagram as an owned ring buffer. Only
    /// called when `zero_copy_recv()` is true; the default returns
    /// `Ok(None)` (never called by sessions in that case).
    fn poll_recv_owned(
        &mut self,
    ) -> std::io::Result<Option<(OwnedRecv, Self::Peer)>> {
        let _ = self;
        Ok(None)
    }

    /// Return a zero-copy handle's ring slot for republication.
    /// The session calls this on the polling thread when done with
    /// the datagram; handles never cross threads (one lane, one
    /// thread), so bearers queue the id on a plain local list --
    /// no lock, no atomic. Default: drop the handle (the arena
    /// slot frees; the ring slot is simply never republished,
    /// which only ring-buffer bearers must avoid).
    fn recycle_owned(&mut self, h: OwnedRecv) {
        drop(h);
    }

    /// Drop-recycle queue for handles converted into owned
    /// `Bytes` frames (client reassembly): the slot republishes
    /// when the frame's `Bytes` drops. `None` (default) means
    /// frame owners must not be built from this bearer's handles.
    #[cfg(feature = "iouring")]
    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        None
    }

    /// The largest datagram this bearer may carry. The upper layer
    /// uses it to reject oversized payloads before taking a credit.
    /// Default: `capabilities().max_packet`.
    fn max_packet(&self) -> usize {
        self.capabilities().max_packet
    }

    /// The path MTU the session sizes its frames against (REVIEW.md
    /// R1, decision D1: a frame never exceeds the path MTU). The
    /// default is the loopback MTU (`config::PATH_MTU_DEFAULT`):
    /// test bearers and bearers without discovery report it. A real
    /// bearer overrides with what discovery found
    /// (`BatchIoUring::bind_for_path`); a session reads this once at
    /// construction (`Session::client`/`server`), and
    /// `Session::set_path_mtu` remains the explicit override.
    /// Default: `capabilities().path_mtu`.
    fn path_mtu(&self) -> u32 {
        self.capabilities().path_mtu
    }

    /// Cumulative sent datagram count.
    fn sent_packets(&self) -> usize;
    /// Cumulative received datagram count.
    fn received_packets(&self) -> usize;
    /// GSO diagnostic counts: (segmented sends, datagrams through
    /// them, plain-batch sendmmsg calls, datagrams through those).
    /// Diagnostics only: the default reports zeros (bearers without
    /// a segmented send path).
    fn gso_stats(&self) -> (usize, usize, usize, usize) {
        (0, 0, 0, 0)
    }
    /// TX completions the kernel refused (negative result), the last
    /// refusal's errno (0 = none), and that datagram's (total bytes,
    /// segments). A refused send is wire loss to the session, so this
    /// is the only place a send the kernel always rejects becomes
    /// visible. Default: none.
    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        (0, 0, 0, 0)
    }
    /// Receive-buffer accounting, both sides: (ready, recycle,
    /// drop queue, userspace free, usable by the kernel). The last
    /// two must agree (see `BatchIoUring::ring_buffers`). Default
    /// zeros.
    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        (0, 0, 0, 0, 0)
    }
    /// RX completions that found no provided buffer (ENOBUFS, each a
    /// dropped datagram) and the last real RX error's errno (0 =
    /// none). Default zeros.
    fn rx_errors(&self) -> (u64, i32) {
        (0, 0)
    }
    /// Failed multishot re-arm attempts and the last failure's errno
    /// (0 = none). Default zeros.
    fn rearm_failures(&self) -> (u64, i32) {
        (0, 0)
    }
    /// Kernel completions that named a buffer id the free list did
    /// not hold while the slot table said Posted: a userspace/kernel
    /// accounting inconsistency (see `BatchIoUring::take_mismatch`).
    /// Default 0.
    fn take_mismatch(&self) -> u64 {
        0
    }
    /// Slot-table rejections: (double returns, completions naming a
    /// slot not Posted, take mismatches). All three are zero on a
    /// healthy ring; any nonzero value is a buffer-accounting bug.
    fn slot_rejections(&self) -> (u64, u64, u64) {
        (0, 0, 0)
    }
    /// The receive queue's current fill in BYTES (not datagrams):
    /// what arrived since the last poll and has not been consumed.
    /// The overload signal for the advertised outstanding limit
    /// (design.md, N24) -- the receiver measures its own queue, it
    /// does not infer congestion from loss. Default 0: bearers that
    /// cannot report a fill opt out, and the limit stays at its
    /// configured ceiling. Ring bearers report ready bytes PLUS
    /// kernel-claimed buffers (the datagrams in flight inside the
    /// kernel that a plain socket's FIONREAD cannot see).
    fn recv_queue_bytes(&self) -> usize {
        0
    }
    /// The receive queue's occupancy in PERMILLE of its capacity
    /// (0..1000): the signal the advertised outstanding limit's
    /// watermarks scale to (N24). A fraction of the real queue --
    /// ring buffers claimed of RING_ENTRIES, socket bytes of
    /// SO_RCVBUF -- so the thresholds mean the same thing on every
    /// bearer, unlike byte counts against a guessed datagram
    /// heuristic (which silently never fired: a 64-buffer ring
    /// under a 16 MiB byte budget spent its life under 25%).
    /// Default 0 = no signal: the session falls back to its
    /// byte-heuristic budget. NOTE: unlike `recv_queue_bytes` this
    /// does not feed lane idle rules -- it is read once per poll
    /// round by the LIMIT adjustment only.
    fn recv_fill_permille(&self) -> u32 {
        0
    }
    /// The lane's shared ring this bearer runs on, when it runs on
    /// one: `Some` for `BatchIoUring` (and the wrappers that hold a
    /// batch bearer inside), `None` for bearers without a ring or
    /// with a ring of their own. The lane loop uses it to attach the
    /// other completion sources -- the block device first -- to the
    /// SAME ring the bearer runs on, so one ring serves the lane,
    /// every domain's completions land in one CQ, and the lane's
    /// idle wait is woken by all of them (a completion from another
    /// domain is parked by the bearer's reap for its owner, never
    /// dropped).
    #[cfg(feature = "iouring")]
    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        None
    }

    /// Block until at least one completion lands or `cap_us` expires,
    /// whichever first. The idle wake for ring-driven bearers: the
    /// reactor's poll nap wakes a lane with in-flight completions at
    /// nap granularity (50 us), while one `io_uring_enter(min_complete=1,
    /// timeout)` is woken by the kernel the microsecond the CQE is
    /// ready. Default: no in-kernel wait (the caller's own nap
    /// policy applies); ring bearers override.
    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
        let _ = cap_us;
        Ok(0)
    }

    /// Reap the ring's completion queue ONCE without serving any
    /// receive (the lane's shutdown/quiesce path: the session is no
    /// longer polled, but foreign completions -- the block device's
    /// -- still have to leave the CQ into their domain inbox before
    /// the store can quiesce). RX/TX completions are processed by
    /// the bearer as in a normal reap; no re-arm is scheduled past
    /// this point. Default no-op: bearers whose completions the
    /// lane does not share have nothing to park between polls.
    fn reap_foreign(&mut self) -> std::io::Result<()> {
        Ok(())
    }
    /// The bearer's lock-free counters (see `metrics::BearerMetrics`).
    /// Default: a shared zero snapshot, so bearers without the
    /// instrumentation read as "no data" rather than lying.
    fn metrics(&self) -> [u64; 6] {
        [0; 6]
    }
}
