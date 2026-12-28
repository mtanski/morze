//! The io_uring batch bearer: multishot receive into a provided
//! buffer ring.
//!
//! One armed SQE serves every datagram: `RecvMsgMulti` with
//! `IORING_RECV_MULTISHOT` stays armed across completions, the kernel
//! picks a free buffer out of a registered provided buffer ring for
//! each datagram, and one CQE per datagram reports the byte count and
//! the buffer id (`cqueue::buffer_select`). There is no per-datagram
//! re-arm, and `poll_recv` reaps the whole completion queue in one
//! pass, serving one datagram per call and recycling its buffer back
//! onto the ring tail for the kernel to reuse.
//!
//! The arena is `reactor_core::buf::BufArena`: one anonymous mmap
//! with a page-aligned prefix holding the `rx_buffers`
//! `BufRingEntry` slots and `rx_buffers` buffers of `max_packet`
//! bytes behind it. The pages are lazily faulted -- untouched buffers
//! never cost a physical page -- which is the point of providing
//! buffers instead of copying. Buffers are owned handles (`Buf`):
//! the arena's free list is the pool the kernel picks from, a CQE
//! takes the reported buffer out of the pool as an owned `Buf`,
//! serving drops the handle back into the pool, and only then is the
//! id published back onto the ring tail.
//!
//! DEMUX RECEIVE: `RecvMsgMulti` (kernel 6.0+, crate 0.7) prepends
//! a `RecvMsgOut` header (source address included) to each
//! datagram in its provided buffer, so one ring demultiplexes any
//! number of peers -- a lane serves many clients, each with its
//! own session state in the layer above. The payload is compacted
//! to the buffer start on reap (out-header reclaimed in place);
//! everything else (ring recycling, zero-copy owned receives) is
//! unchanged from the plain multishot shape. See
//! docs/network/design.md for where this bearer sits.
//!
//! ONE-THREAD DISCIPLINE: the ring, the arena and the sockets are
//! driven from exactly one thread per lane, like every bearer in
//! this crate.

use std::cell::Cell;
use std::collections::VecDeque;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, UdpSocket};
use std::os::unix::io::AsRawFd;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};


use reactor_core::buf::{Buf, BufArena, SlotTable};
use crate::bearer::Capabilities;
use laneio::enters;
use reactor_core::trace;
use reactor_core::trace::Ev;

/// Provided-buffer-ring slots (and buffers). Powers of two are not
/// required by the interface, 64 comfortably exceeds any burst the
/// socket buffer absorbs before the lane drains it.
/// Default receive-buffer count (`bind`), see
/// `Limits::rx_buffers` for the knob.
const DEFAULT_RX_BUFFERS: usize = 256;
/// The largest UDP payload one datagram can carry over IPv4: 65 535
/// minus the 20-byte IP and 8-byte UDP headers. A larger datagram is
/// refused by the kernel at completion time (`EMSGSIZE`) and the
/// session can only see it as wire loss, so EVERY send path checks
/// against this before queueing. `max_packet` (the arena buffer
/// size) is larger than this: the ring's slots are 64 KiB, so a
/// datagram that fits the slot can still exceed the wire. The only
/// guard used to be a debug assertion on one path, which release
/// builds compile out -- a 64 KiB reply was then rejected on every
/// attempt and its request stalled to the deadline.
pub const UDP_PAYLOAD_MAX: usize = 65507;

/// The largest datagram total a MULTI-iovec GSO run may use (one
/// segmented sendmsg, two iovecs per segment: packed header + held
/// body `Bytes`). Probed on this kernel 6.18 (2026-12-18): the
/// kernel's refusal is about the sendmsg's TOTAL bytes, not the
/// per-segment size -- one sendmsg of up to 65 505 bytes goes out
/// whatever the segment split (1x16448, 2x16320, 5x13101), past
/// 65 505 everything is refused EMSGSIZE at completion (65 510
/// refused) -- the UDP payload maximum, the same wire that every
/// other send path checks. This cap keeps the per-datagram total
/// of a SEGMENTED gather run conservative (16 KiB segments): a
/// bounded RUN never trips it, so `send_gathers` stays the
/// zero-copy shape for session-sized pieces.
pub const MULTI_IOVEC_GSO_SEG_MAX: usize = 16384;

/// The largest TOTAL bytes one segmented multi-iovec GSO send may
/// carry (the run's equal pieces summed). Probed on this kernel
/// 6.18 (2026-12-18): one UDP_SEGMENT sendmsg is accepted up to
/// 65 505 total bytes and refused EMSGSIZE at completion past it
/// (65 510 refused; 72 128 = 49x1472 and 68 064 = 8x8508 refused
/// -- the unbounded MTU-1500/9000 64 KiB reply runs, which wedged
/// the negotiation tests). The bound carries ~4 KiB of margin:
/// 61 440 = 60 KiB, so a 49-fragment MTU-1500 reply leaves as a
/// 41-piece send plus an 8-piece tail and an 8-fragment MTU-9000
/// reply as 7 plus 1. Without the bound a run was accepted as an
/// SQE and refused at completion, and the session re-sent it as
/// wire loss until deadline: gate, don't try.
pub const MULTI_IOVEC_GSO_RUN_MAX_BYTES: usize = 61_440;
/// The payload-limit refusal's marker payload: it identifies the ONE
/// error every oversize datagram produces, wherever the check runs
/// (`send`, `send_batch`, `send_gathers_gso`). `flush_outbox`
/// downcasts to it so only the true wire-limit refusal -- the run
/// that must never wedge the outbox head -- is dropped; a plain
/// `InvalidInput` from any other bearer error keeps the
/// stay-queued behaviour (`tests/tx_batch.rs`).
#[derive(Debug, thiserror::Error)]
#[error("datagram of {0} bytes exceeds the UDP payload limit ({UDP_PAYLOAD_MAX})")]
struct UdpPayloadLimit(usize);

/// The one error an oversize datagram produces (`len >
/// UDP_PAYLOAD_MAX`): a caller bug, not backpressure -- the
/// datagram can never leave this bearer.
fn udp_payload_limit_error(len: usize) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, UdpPayloadLimit(len))
}

/// True exactly when `e` is [`udp_payload_limit_error`]: the one
/// refusal that must never wedge the TX outbox.
pub(crate) fn is_udp_payload_limit_error(e: &io::Error) -> bool {
    e.get_ref()
        .is_some_and(|inner| inner.downcast_ref::<UdpPayloadLimit>().is_some())
}
/// The buffer group id standalone bearers register their ring under.
const BGID: u16 = 1;
/// The io_uring user_data stamped on the multishot receive SQE (standalone rings).
const RECV_USER_DATA: u64 = 0x5348_494E_4B53; // "SHINKS"
/// The user_data stamped on TX SQEs (SendMsg, standalone rings): base plus the TX
/// slot index in the low bits, so a completion frees exactly the
/// slot its send used. (Slot allocation MUST NOT assume in-order
/// completions: the kernel may complete sends out of order, and a
/// counter-modulo slot assignment then overwrites a msghdr the
/// kernel is still reading -- corrupting in-flight datagrams,
/// measured at >64 outstanding SQEs.)
const SEND_USER_DATA: u64 = 0x5348_494E_4B53_0000;
/// Standalone cancel `user_data` values.
const RX_CANCEL_USER_DATA: u64 = 0xD1FF;
const TX_CANCEL_USER_DATA: u64 = 0xD1FE;
/// `DOMAIN_NETWORK` bit layout for shared rings:
/// - bits 48..63: `DOMAIN_NETWORK` tag (`0x4E53`)
/// - bits 32..47: per-bearer ID (allocated via `laneio::Ring::alloc_network_bearer_ids`)
/// - bit 31: multishot receive completion
/// - bit 30: async cancel completion (bit 0 distinguishes RX=0 vs TX=1 cancel)
/// - bits 0..15: TX slot index (when bits 31 and 30 are both 0)
const NET_RECV_BIT: u64 = 0x8000_0000;
const NET_CANCEL_BIT: u64 = 0x4000_0000;
/// Minimum caller-owned shared ring dimensions accepted by `bind_on_ring*`.
const MIN_SHARED_RING_SQ: u32 = 16;
const MIN_SHARED_RING_CQ: u32 = 64;
/// IPPROTO_UDP (17) for the UDP_SEGMENT cmsg level.
const IPPROTO_UDP: libc::c_int = 17;
/// UDP_SEGMENT (103): the cmsg value is the segment SIZE in bytes;
/// the kernel splits the payload into same-size datagrams (probe
/// facts in udp.rs apply: the whole segmented payload is ONE IP
/// datagram, capped at 65 507 bytes).
const UDP_SEGMENT: libc::c_int = 103;
/// SIOCGIFMTU (0x8921) and the `ifreq` name-array width: this libc
/// build does not export them for Linux, so they are defined here
/// like `IPPROTO_UDP` above. `ifr_name` is IFNAMSIZ bytes,
/// NUL-terminated; `ifr_mtu` is the c_int the kernel writes the
/// interface's MTU into (the union's first word, right after the
/// name).
const SIOCGIFMTU: libc::c_ulong = 0x0000_8921;
const IFNAMSIZ: usize = 16;

/// Parse a `sockaddr` blob (as carried in a RecvMsgOut name field)
/// into a SocketAddr. None for unknown families / short buffers
/// (the datagram is dropped by the caller on None).
pub(crate) fn parse_sockaddr(name: &[u8]) -> Option<SocketAddr> {
    if name.len() < 4 {
        return None;
    }
    let family = u16::from_ne_bytes([name[0], name[1]]);
    let port = u16::from_be_bytes([name[2], name[3]]);
    if family == libc::AF_INET as u16 {
        if name.len() < 8 {
            return None;
        }
        Some(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(name[4], name[5], name[6], name[7]),
            port,
        )))
    } else if family == libc::AF_INET6 as u16 {
        if name.len() < 28 {
            return None;
        }
        let flow = u32::from_be_bytes([name[4], name[5], name[6], name[7]]);
        let mut octets = [0u8; 16];
        octets.copy_from_slice(&name[8..24]);
        let scope = u32::from_ne_bytes([name[24], name[25], name[26], name[27]]);
        Some(SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::from(octets),
            port,
            flow,
            scope,
        )))
    } else {
        None
    }
}

/// Fill entry `tail % ring_entries` for `bid` and publish the new
/// tail with release ordering (the kernel-visible handoff). The
/// entries live in the arena's prefix at the page-aligned mmap base;
/// buffer `bid` sits behind the prefix at `bid * buf_len`.
fn publish(arena: &BufArena, buf_len: usize, bid: u16, tail: u16, ring_entries: usize) {
    let entries = arena.prefix_ptr().cast::<io_uring::types::BufRingEntry>();
    let e = unsafe { &mut *entries.add((tail as usize) % ring_entries) };
    let start =
        unsafe { arena.prefix_ptr().add(arena.prefix_len() + bid as usize * buf_len) };
    e.set_addr(start as u64);
    e.set_len(buf_len as u32);
    e.set_bid(bid);
    unsafe { io_uring::types::BufRingEntry::publish_tail(entries, tail.wrapping_add(1)) };
}

/// State machine for the multishot `RecvMsgMulti` SQE on the lane ring.
///
/// Transitions:
/// - `Idle` -> `QueuedInSq`: `RecvMsgMulti` SQE pushed onto the SQ.
/// - `QueuedInSq` -> `Armed`: `submit_at(ARM_MULTISHOT)` succeeded (or SQ drained).
/// - `Armed` -> `Idle`: multishot completion arrived without `MORE` flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MultishotState {
    Idle,
    QueuedInSq,
    Armed,
}

impl MultishotState {
    #[inline]
    const fn needs_arm(self) -> bool {
        !matches!(self, Self::Armed)
    }

    #[inline]
    const fn is_queued(self) -> bool {
        matches!(self, Self::QueuedInSq)
    }

    #[inline]
    const fn on_push_ok(self) -> Self {
        let _ = self;
        Self::QueuedInSq
    }

    #[inline]
    const fn on_submit_ok(self) -> Self {
        let _ = self;
        Self::Armed
    }

    #[inline]
    const fn on_stopped(self) -> Self {
        let _ = self;
        Self::Idle
    }
}

pub struct BatchIoUring {
    /// The lane's shared ring (`laneio::Ring`): this bearer is its
    /// network domain and no longer owns a private io_uring. The
    /// lane's other completion sources -- the block device first --
    /// submit through the SAME ring (see `shared_ring`), and the
    /// reap below parks every completion that is neither RX nor TX
    /// for its owning domain instead of dropping it.
    ring: Arc<laneio::Ring>,
    bgid: u16,
    recv_user_data: u64,
    send_user_data: u64,
    rx_cancel_user_data: u64,
    tx_cancel_user_data: u64,
    socket: UdpSocket,
    fd: io_uring::types::Fd,
    arena: std::mem::ManuallyDrop<BufArena>,
    /// Per-slot state of the provided-buffer ring (see
    /// `reactor_core::buf::SlotTable`): the transition guard every
    /// completion, handout and return below goes through. `posted()`
    /// is the userspace side of the ring invariant that
    /// `ring_buffers` reports.
    slots: SlotTable,
    /// Free-running ring tail: every recycle increments it; entry
    /// index is `tail % rx_buffers`.
    tail: u16,
    /// Received but not yet served: the owned buffer, its payload
    /// byte count (payload compacted to the buffer start at reap),
    /// and the demultiplexed source peer.
    ready: VecDeque<(Buf, usize, usize, SocketAddr)>,
    /// Buffer ids returned via `recycle_owned` (zero-copy RX):
    /// drained and republished to the kernel ring at the top of
    /// Handles released by the session on this same thread (one
    /// lane, one thread), returned by `recycle_owned`: freed and
    /// republished together by the drain, in the same step.
    recycle: VecDeque<reactor_core::buf::Buf>,
    /// Reusable scratch buffer for draining `drop_queue` without allocating per call.
    recycle_scratch: Vec<reactor_core::buf::Buf>,
    /// Drop-recycle queue for client frame owners (`Bytes` views
    /// over handles): the WHOLE buffer handle is queued at frame
    /// drop, on the dropping thread, and is freed and republished
    /// together by the lane's drain. Accessed via `try_lock` only on
    /// frame drops and occupancy reads, never on the poll fast path.
    drop_queue: crate::bearer::RecycleQueue,
    /// RecvMsgMulti template (stable heap addresses; the kernel
    /// reads name/control lengths from it per completion parse).
    recv_msghdr: std::mem::ManuallyDrop<Box<libc::msghdr>>,
    #[allow(dead_code)] // kernel writes peer address here per completion (read via RecvMsgOut)
    recv_name: std::mem::ManuallyDrop<Box<libc::sockaddr_storage>>,
    #[allow(dead_code)] // pointed to by recv_msghdr; read by the kernel
    recv_iov: std::mem::ManuallyDrop<Box<libc::iovec>>,
    sent: usize,
    received: usize,
    max_packet: usize,
    buf_len: usize,
    /// The discovered path MTU (`bind_for_path`): what the path to
    /// the socket's peers takes. `PATH_MTU_DEFAULT` when the
    /// constructor does no discovery (`bind`, `bind_with_sizing`).
    /// The session reads it once at construction (`Bearer::path_mtu`)
    /// and sizes its frames against it (REVIEW.md R1 step 3; D1).
    path_mtu: u32,
    /// Receive-buffer count (see `Limits::rx_buffers`): arena
    /// depth equals provided-ring depth; the ring tail wraps
    /// modulo this.
    rx_buffers: usize,
    /// TX slot count (see `Limits::tx_slots`).
    tx_slots: usize,
    /// SQ and CQ entry counts the shared ring was BUILT with (the
    /// two-domain sizing in `bind_with_sizing`), recorded for
    /// `ring_sizes`: the io_uring crate exposes the kernel's granted
    /// params only as flag queries, so the builder's own values are
    /// the read-back.
    sq_entries: u32,
    cq_entries: u32,
    /// State of the multishot `RecvMsgMulti` SQE: `Idle` before initial
    /// arm or after a `!MORE` stop completion, `QueuedInSq` after pushing
    /// the SQE onto the SQ but before `submit_at` succeeds, and `Armed`
    /// once submitted to the kernel.
    multishot_state: MultishotState,
    /// TX scratch: `tx_slots` entries, each holding one SendMsg's
    /// msghdr, up to TX_IOVS iovecs, the destination and the
    /// UDP_SEGMENT cmsg at STABLE addresses. The kernel reads these
    /// asynchronously: until its completion CQE is reaped, every
    /// pointer in a slot must stay put. Slots are allocated from
    /// `tx_free` and returned by their CQE (slot index rides in
    /// user_data) -- never by counter modulo, which assumes
    /// in-order completions the kernel does not guarantee.
    /// `send_batch` reaps first when the pool is full, and if every
    /// slot is still outstanding the flush reports `Ok(0)`
    /// (backpressure, the outbox retries next round).
    tx: std::mem::ManuallyDrop<Box<[TxSlot]>>,
    /// Free TX slot indices (stack): pop to allocate, push on CQE.
    tx_free: Vec<u32>,
    /// TX slots with SQEs submitted whose CQE has not been reaped.
    tx_pending: usize,
    /// TX SQEs pushed to the ring and not yet submitted.
    tx_unsent: usize,
    /// Deferred-submit mode (see `Bearer::deferred_submit`):
    /// `send_batch` queues without submitting.
    defer_submit: bool,
    /// Auto-enabled on the first `wait_for_completion` call: callers
    /// that drive the ring through `wait_for_completion` (like
    /// `snode`) let small TX batches coalesce into the wait's single
    /// `io_uring_enter(submit_and_wait)` instead of paying a separate
    /// `submit_tx` enter before blocking. Busy-polling callers (like
    /// `snode-bench`) never wait, so this stays `false` for them.
    coalesce_wait: bool,
    /// Lock-free counters (see bearer::metrics): the lane's profile
    /// print reads these. The hot path accumulates plain local
    /// deltas (`cnt_*` below) and publishes them in batches: one
    /// relaxed add per 256 events per counter, not one per event --
    /// spin-empty polls must not pay an atomic RMW per iteration.
    pub counters: crate::bearer::metrics::BearerMetrics,
    /// Unpublished counter deltas (see `counters`).
    cnt_served: u64,
    cnt_empty: u64,
    cnt_reaps: u64,
    /// TX completions the kernel refused (negative CQE result:
    /// EMSGSIZE, ENOBUFS, EPERM ...). The session treats a refused
    /// send as wire loss, so without this a send the kernel always
    /// rejects is indistinguishable from a dead network. Rare path:
    /// a plain field, no batching.
    tx_failed: u64,
    /// Last TX refusal's errno (0 = none): names the kernel's reason.
    tx_failed_errno: i32,
    /// The last refused send's datagram bytes and segment count.
    tx_failed_total: usize,
    tx_failed_run: usize,
    /// RX completions that found no provided buffer (ENOBUFS): each
    /// is a datagram the kernel dropped. With `rx_enobufs` climbing
    /// while `served` stays flat the ring is starved.
    rx_enobufs: u64,
    /// Last real RX error's errno (0 = none).
    rx_errno: i32,
    /// Diagnostic trace ring (see `reactor_core::trace`): the lane's
    /// one ring, shared with the session above via `set_trace`. None
    /// = every site below is one null check.
    trace: Option<Arc<reactor_core::trace::TraceRing>>,
    /// Multishot re-arm attempts that failed, and the last one's
    /// errno (0 = none). Any nonzero count with RX dead names the
    /// swallowed-error loop: `reap` fails the arm, the session
    /// counts the Err and breaks, the next poll retries the same
    /// failing arm.
    rearm_failed: u64,
    rearm_errno: i32,
    /// `drain_recycle` passes that skipped the drop-recycle queue:
    /// its lock was taken (a frame drop on another thread) or
    /// POISONED. The queue keeps the handles, so a contended pass is
    /// retried by the next one; a poisoned lock never drains again
    /// and no frame-owned buffer is ever republished -- this count
    /// climbing, with `dropq_len_missed`, is the only sign. Used to be
    /// a silent `else`.
    recycle_lock_missed: u64,
    /// Completions that named a buffer id the arena free list did not
    /// hold while the slot table said Posted: a userspace/kernel
    /// accounting inconsistency. Each also drops the datagram and
    /// publishes nothing.
    take_mismatch: u64,
    /// `reap` kicks (an empty submit, there only to post coop-taskrun
    /// task-work) the kernel refused: completions then sit unposted
    /// until the next send-side submit. Used to be a `let _ =`.
    reap_kick_failed: u64,
    /// Diagnostic reads that reported the drop queue as EMPTY because
    /// its lock could not be taken: `ring_buffers` on a poisoned lock,
    /// the LIMIT occupancy on a contended or poisoned one. `Cell`s:
    /// both readers are `&self`, and the bearer is one thread's.
    dropq_len_missed: Cell<u64>,
    /// `ring_buffers` head reads (`IORING_REGISTER_PBUF_STATUS`, kernel
    /// 6.8+) that failed: the kernel-usable count then reports 0, the
    /// deaf-ring signature, whatever the ring's real state.
    ring_head_read_failed: Cell<u64>,
    /// Datagrams served from `ready` since the last reap: paces the
    /// under-backlog reap (see `poll_recv_owned`).
    since_reap: usize,
    /// CQEs collected from the shared ring in one short ring borrow
    /// and processed OUTSIDE it (the processing loop calls back into
    /// the ring: `park` for foreign completions -- the ring state
    /// must never stay borrowed across that). Capacity is retained across
    /// reaps, so the steady state allocates nothing.
    cqe_scratch: Vec<(u64, i32, u32)>,
}

/// Fixed TX pool size: matches the ring's entry count, so every SQE
/// the queue can hold has a slot and the backpressure rule is exact
/// (submission full <=> pool full).
/// Default TX slot count (`bind`), see `Limits::tx_slots`.
const DEFAULT_TX_SLOTS: usize = 64;
/// The datagram bytes AROUND one frame payload on the receive
/// path: the RPC header (36) plus the frame header (17) plus the
/// reply header (11) -- the same 64 `LinkParams::from_mtu`
/// subtracts from the MTU next to the 28 bytes of IP+UDP. The
/// largest datagram a session can produce in either direction is
/// `36 + 17 + 11 + frame` bytes (a DATA datagram carries at most
/// one frame; the worst-shaped single-datagram reply and request
/// have the same bound), so a slot of `frame + RX_OVERHEAD` holds
/// every datagram the handshake allows on the path.
const RX_OVERHEAD: usize = 64;
/// The path bytes AROUND the userspace datagram: IP (20) + UDP (8)
/// -- the `28` half of `LinkParams::from_mtu`'s `28 + 64`.
const PATH_OVERHEAD: usize = 28;
/// Arena slot rounding: the slot size is the path datagram rounded
/// up to a 4 KiB page. Wastes at most a page minus one datagram per
/// slot, keeps `bid * buf_len` arithmetic page-friendly.
const RX_SLOT_ROUND: usize = 4096;
/// The hard cap on the receive-buffer count the path rule raises
/// to: the same bound `Limits::validate` enforces for configured
/// values (`16..=4096`), also far below the u16 tail arithmetic
/// `bind_with_sizing` clamps to. The unit rule alone never reaches
/// it (the worst case, MTU 1280, needs 883 buffers for a unit); a
/// big window can: past 2048 frames of window (2.8 MiB at MTU 1500,
/// 17 MiB at MTU 9000, 126 MiB on loopback) the power-of-two
/// rounding lands on the cap.
const RX_BUFFERS_CAP: usize = 4096;

/// The receive-ring sizing for a path of known MTU (REVIEW.md R1
/// step 4f, R16): a receiver holds every arrived fragment as a
/// zero-copy ring view until its unit completes, so the ring must
/// hold every fragment the session can legally have in flight --
/// the WINDOW's frames, not one unit's -- or a deep queue pins
/// every buffer and the ring goes deaf (nothing to post, ENOBUFS
/// on every arm; the field, 2026-12-18: 64 reply streams x 8
/// fragments = 512 held against a one-unit 256-slot ring, the
/// bench socket's RcvbufErrors 0 -> 60 268). Returns
/// `(buffer count, slot bytes)`:
///
/// - The slot shrinks to the path: `frame = min(FRAME_BYTES_MAX,
///   mtu - 92)` (the same arithmetic `LinkParams::from_mtu` does),
///   the slot is `round_up(frame + 64, 4096)`. At MTU 1500 that is
///   4096 bytes instead of 65536: the path's datagram is at most
///   1472 bytes.
/// - The count rises to the window: `ceil(max(UNIT_BYTES,
///   window_bytes) / frame)` -- `window_bytes` is the CALLER's
///   legal in-flight byte ceiling, not a constant (a client: what
///   its queue may hold unacknowledged, the bench's
///   `clients x inflight x size` of reply; a server: its
///   request-assembly bound, `peer_max_streams x UNIT_BYTES`
///   under `assembly_bytes_per_peer`) -- rounded UP to a power
///   of two (the kernel refuses a provided-buffer ring whose
///   entry count is not: `register_buf_ring` EINVAL; 256 and
///   1024 built only by luck), raised to `requested` (the
///   floor) and capped at `RX_BUFFERS_CAP`. The `UNIT_BYTES`
///   term keeps R1's one-unit rule as the floor: a unit always
///   fits, whatever the caller passes.
///
///   Memory per depth (arena bytes = count x slot; windows at or
///   under one unit keep the one-unit numbers): 256 x 64 KiB =
///   16 MiB loopback, 256 x 12 KiB = 3 MiB at MTU 9000, 1024 x
///   4 KiB = 4 MiB at MTU 1500; window 4 MiB (the bench at depth
///   64 x 64 KiB) -- 512 x 12 KiB = 6 MiB at MTU 9000, 256 x
///   64 KiB on loopback (the floor covers it), the 4096 cap x
///   4 KiB = 16 MiB at MTU 1500; window 16 MiB (the server's
///   assembly bound) -- 2048 x 12 KiB = 24 MiB at MTU 9000,
///   512 x 64 KiB = 32 MiB on loopback, the cap at MTU 1500.
///
/// `bind` and `bind_with_sizing` keep their callers' sizing; only
/// `bind_for_path` applies this (it is the only constructor that
/// knows the path).
fn rx_sizing_for_path(mtu: u32, requested: usize, window_bytes: usize) -> (usize, usize) {
    use crate::config::{FRAME_BYTES_MAX, UNIT_BYTES};
    let frame = (mtu as usize)
        .saturating_sub(PATH_OVERHEAD + RX_OVERHEAD)
        .min(FRAME_BYTES_MAX);
    let slot = (frame + RX_OVERHEAD).div_ceil(RX_SLOT_ROUND) * RX_SLOT_ROUND;
    let window_frames = UNIT_BYTES.max(window_bytes).div_ceil(frame);
    let count = requested
        .max(window_frames.next_power_of_two())
        .min(RX_BUFFERS_CAP);
    (count, slot)
}
/// SQ/CQ entries reserved on the lane's shared ring for the OTHER I/O
/// domains: the block device's queue depth (`diskio::device::RING_DEPTH`
/// -- the binding is asserted from `snode` in a later part of this
/// change; shinkansen must not depend on diskio). The ring's sizing
/// (see `bind_with_sizing`) adds this to BOTH queues, so the device's
/// SQEs and completions never crowd the network side's out.
pub const DEVICE_RING_RESERVE: u32 = 1024;

/// The lane ring's sizing budget for a bearer of `rx_buffers` receive
/// buffers and `tx_slots` TX slots, where `device` is the attached
/// device's demand (`diskio::device::lane_demand()` in the attached
/// lane; any other demand declares itself the same way).
///
/// Network demand: `sq = 1 + tx_slots` -- ONE multishot receive
/// arming plus one SendMsg per TX slot, the most SQEs the bearer can
/// have unsent on the ring at once; `cq = rx_buffers + tx_slots` --
/// each posted receive buffer can complete once before the ring is
/// re-armed, and each send completes once. Margins: 16 SQ (the
/// ring's own housekeeping SQEs -- cancels and the like) and 64 CQ
/// (completion headroom), as the hand-sized formula had. The
/// model's `sized(sq, cq)` predicate is `Budget::check` on this
/// budget (`models/shinkansen/lanering.qnt`); `Ring::for_budget`
/// refuses to build a ring whose queues could not cover it.
pub fn lane_budget(rx_buffers: u32, tx_slots: u32, device: laneio::Demand) -> laneio::Budget {
    let network = laneio::Demand {
        sq: 1 + tx_slots,
        cq: rx_buffers + tx_slots,
    };
    laneio::Budget::new(network, device, 16, 64)
}
/// Iovecs per SendMsg: the widest same-size run one GSO send can
/// carry under the 65 507-byte IP-datagram cap at the smallest wire
/// datagram (the 40-byte resend frame): 65507/40 + 1. Bigger runs
/// split into consecutive SendMsg SQEs.
const TX_IOVS: usize = 1639;

/// One in-flight SendMsg: the kernel holds pointers into these until
/// the completion lands. `hdr.msg_iov` points at `iovs`,
/// `hdr.msg_control` at `cmsg`; `iovs_used` says how much of the
/// iovec array this send occupies (1 for a plain datagram, up to
/// TX_IOVS for a GSO run).
struct TxSlot {
    hdr: libc::msghdr,
    iovs: Box<[libc::iovec]>,
    name: libc::sockaddr_storage,
    cmsg: [u64; 4],
    iovs_used: usize,
    /// Gather-send header bytes (datagram+frame+reply headers,
    /// HEADER_LEN + 17 + REPLY_HEADER_LEN = 64 max in practice),
    /// packed back-to-back for a GSO run, and the held body
    /// `Bytes` (dropped at the send CQE, which drop-recycles
    /// their ring slots if they are frame owners).
    gather_hdrs: Vec<u8>,
    bodies: Vec<bytes::Bytes>,
    /// Owned copy storage for deferred `send_batch` runs: queued
    /// SQEs must not borrow caller slices (the session drops or
    /// reuses them before the deferred submit executes). Cleared
    /// and refilled per use; capacity is retained.
    data: Vec<u8>,
    /// What this slot's queued send carries, for the failure report
    /// at the CQE (by then the caller's slices are gone): the
    /// datagram's total bytes and, for a segmented run, its segment
    /// count (1 for an unsegmented send).
    last_total: usize,
    last_run: usize,
}

// The bearer is driven by one thread per lane; the arena and the raw
// pointers into it are touched only from that thread. The session owns
// this and is moved into the lane's thread, so the struct must be Send.
// SAFETY: no other thread reads or writes the arena buffers or the
// bearer's TX slots while the bearer is in use. The ring is the lane's
// shared one (`Arc<laneio::Ring>`): accessed exclusively from the
// lane's single owning thread (`Ring` is `!Sync`-style single-owner
// via `UnsafeCell` + `unsafe impl Sync`).
unsafe impl Send for BatchIoUring {}

/// Retry `setup` while it fails with `ErrorKind::OutOfMemory`,
/// sleeping `delays_ms[attempt]` before the next attempt; any other
/// error returns at once, unchanged, and a failure after the last
/// delay returns the error as-is -- the ladder is the bound, never
/// an endless loop. The one caller is the bind setup all three
/// bearer constructors share (`BatchIoUring::bind_with_sizing`, so
/// `bind` and `bind_for_path` too): io_uring ring and
/// provided-buffer-ring setup return ENOMEM transiently under
/// kernel memory pressure (REVIEW.md R18) -- whether a bind hits
/// it depends on WHEN it runs, not on anything the caller controls
/// -- so a bounded retry turns a startup kill under load into a
/// short wait. Only OutOfMemory is retried: every other kind is a
/// real defect, and a real ENOMEM that outlasts the ladder is
/// returned, not masked. The constructors run at startup on the
/// caller's thread, so the sleep is a plain
/// `std::thread::sleep`; `delays_ms` is a parameter so the unit
/// tests can pass zeros and the production call the constant.
fn retry_on_enomem<T>(
    delays_ms: &[u64],
    mut setup: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut attempt = 0usize;
    loop {
        match setup() {
            Ok(b) => return Ok(b),
            Err(e) if e.kind() == io::ErrorKind::OutOfMemory => {
                let Some(&delay) = delays_ms.get(attempt) else {
                    return Err(e);
                };
                std::thread::sleep(std::time::Duration::from_millis(delay));
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

impl BatchIoUring {
    /// Bind with default sizing (`DEFAULT_RX_BUFFERS` /
    /// `DEFAULT_TX_SLOTS`); see `bind_with_sizing` for the
    /// environment-sized variant.
    pub fn bind(local: SocketAddr, max_packet: usize) -> io::Result<Self> {
        Self::bind_with_sizing(local, max_packet, DEFAULT_RX_BUFFERS, DEFAULT_TX_SLOTS)
    }

    /// Bind with explicit ring sizing: `rx_buffers` arena/ring
    /// buffers (the aggregate in-flight datagram window, see
    /// `Limits::rx_buffers`) and `tx_slots` TX pipeline slots
    /// (see `Limits::tx_slots`). Counts are clamped to what the
    /// u16 tail arithmetic supports; `Limits::validate` enforces
    /// the sane ranges for configured values.
    pub fn bind_with_sizing(
        local: SocketAddr,
        max_packet: usize,
        rx_buffers: usize,
        tx_slots: usize,
    ) -> io::Result<Self> {
        let rx_buffers = rx_buffers.clamp(1, u16::MAX as usize);
        let tx_slots = tx_slots.clamp(1, u16::MAX as usize);
        // The ENOMEM the ring / provided-buffer-ring setup returns
        // under kernel memory pressure is transient (REVIEW.md
        // R18): retry the whole setup on the bounded ladder instead
        // of failing the bind. Every other error returns at once;
        // see `retry_on_enomem` for the exact contract.
        retry_on_enomem(crate::config::RING_SETUP_RETRY_DELAYS_MS, || {
            Self::bind_with_sizing_inner(local, max_packet, rx_buffers, tx_slots, None, None)
        })
    }

    /// Bind on a caller-owned shared [`laneio::Ring`], tagging RX/TX SQEs
    /// with [`laneio::DOMAIN_NETWORK`].
    ///
    /// Foreign completions (`DOMAIN_TCP`, `DOMAIN_DEVICE`, or untagged) are
    /// parked via [`laneio::Ring::park`] and never consumed by this bearer.
    /// Existing constructors retain their legacy untagged `user_data` values.
    pub fn bind_on_ring(
        local: SocketAddr,
        max_packet: usize,
        ring: Arc<laneio::Ring>,
    ) -> io::Result<Self> {
        Self::bind_on_ring_with_sizing(
            local,
            max_packet,
            DEFAULT_RX_BUFFERS,
            DEFAULT_TX_SLOTS,
            ring,
        )
    }

    /// Bind on a caller-owned shared [`laneio::Ring`] with explicit RX buffer
    /// and TX slot sizing, tagging RX/TX SQEs with [`laneio::DOMAIN_NETWORK`].
    pub fn bind_on_ring_with_sizing(
        local: SocketAddr,
        max_packet: usize,
        rx_buffers: usize,
        tx_slots: usize,
        ring: Arc<laneio::Ring>,
    ) -> io::Result<Self> {
        let rx_buffers = rx_buffers.clamp(1, u16::MAX as usize);
        let tx_slots = tx_slots.clamp(1, u16::MAX as usize);
        retry_on_enomem(crate::config::RING_SETUP_RETRY_DELAYS_MS, || {
            Self::bind_with_sizing_inner(
                local,
                max_packet,
                rx_buffers,
                tx_slots,
                None,
                Some(Arc::clone(&ring)),
            )
        })
    }

    /// Bind with `SO_REUSEPORT` and `SO_ATTACH_REUSEPORT_CBPF` steering
    /// across `lanes` sockets sharing `local`'s port.
    pub fn bind_reuseport(
        local: SocketAddr,
        max_packet: usize,
        lanes: usize,
    ) -> io::Result<Self> {
        Self::bind_with_sizing_reuseport(
            local,
            max_packet,
            DEFAULT_RX_BUFFERS,
            DEFAULT_TX_SLOTS,
            lanes,
        )
    }

    /// Bind with explicit ring sizing and `SO_REUSEPORT` + cBPF steering
    /// across `lanes` sockets sharing `local`'s port.
    pub fn bind_with_sizing_reuseport(
        local: SocketAddr,
        max_packet: usize,
        rx_buffers: usize,
        tx_slots: usize,
        lanes: usize,
    ) -> io::Result<Self> {
        super::reuseport_bpf::validate_lane_count(lanes)?;
        let rx_buffers = rx_buffers.clamp(1, u16::MAX as usize);
        let tx_slots = tx_slots.clamp(1, u16::MAX as usize);
        retry_on_enomem(crate::config::RING_SETUP_RETRY_DELAYS_MS, || {
            Self::bind_with_sizing_inner(local, max_packet, rx_buffers, tx_slots, Some(lanes), None)
        })
    }

    /// The inner setup all three bind constructors share: `bind`
    /// and `bind_for_path` both delegate through
    /// `bind_with_sizing`, whose only job beyond this body is the
    /// retry on the transient-ENOMEM ladder. One attempt runs
    /// here: socket bind, lane ring build, arena and
    /// provided-buffer-ring registration -- a transient ENOMEM
    /// from any of them is retried whole (the retried attempt
    /// rebinds the socket, so nothing half-built leaks between
    /// attempts).
    fn bind_with_sizing_inner(
        local: SocketAddr,
        max_packet: usize,
        rx_buffers: usize,
        tx_slots: usize,
        reuseport_lanes: Option<usize>,
        existing_ring: Option<Arc<laneio::Ring>>,
    ) -> io::Result<Self> {
        let socket: UdpSocket = if let Some(lanes) = reuseport_lanes {
            super::reuseport_bpf::bind_reuseport_udp(local, lanes)?
        } else {
            let sock = socket2::Socket::new(
                socket2::Domain::for_address(local),
                socket2::Type::DGRAM,
                Some(socket2::Protocol::UDP),
            )?;
            sock.set_nonblocking(true)?;
            sock.bind(&local.into())?;
            sock.into()
        };
        // Burst absorption: see bearer::size_socket_buffers -- the
        // kernel drops datagrams silently when a receive buffer
        // overflows, and the engine recovers by resending, but a
        // generous buffer absorbs the burst instead.
        super::size_socket_buffers(&socket);
        // Coop taskrun: completions/task-work are flushed on the
        // submitting thread's next enter instead of cross-thread
        // wakeups (kernel >= 5.19); fall back to a plain ring on
        // older kernels rather than failing the bind.
        // NOTE: no SINGLE_ISSUER -- bearers legitimately migrate
        // across threads (bind on the spawner, poll on the lane),
        // and the kernel rejects submits from a non-issuer thread.
        // The ring now serves BOTH of the lane's I/O domains, and
        // its sizing is each domain's DECLARED demand summed by the
        // budget (`lane_budget`): the network's -- the receive side
        // stays ONE multishot SQE and sends are batched, so 1 + TX
        // slots of SQ, rx buffers + TX slots of CQ -- plus the
        // device's reserved queue depth on BOTH queues, plus the
        // margins (16 for the ring's own housekeeping SQEs, 64 of
        // CQ headroom).
        //
        // Why the CQ must be at least one per receive buffer, PLUS
        // the TX slots, PLUS the device's reserved depth: a CQ
        // smaller than the buffer ring overflows under a receive
        // burst: without NODROP the kernel DROPS the overflow
        // completion, and the dropped one can be the multishot's
        // final (!MORE) completion -- the stop is then never seen,
        // the op is never re-armed, and the ring goes permanently
        // deaf with buffers free and the socket queue filling (the
        // segment-bench collapse: served=0, cqes=0,
        // arena_free=rx_buffers). Raising the buffer count from 64
        // to 256 while leaving this at the default (= SQ size) is
        // exactly what produced it. With the ring shared, the same
        // reasoning spans BOTH domains: the CQ must hold every
        // completion the ring can have outstanding at once -- the
        // network side (rx buffers + TX slots) AND the device side
        // (its reserved queue depth) -- because an overflowing CQ
        // drops completions WHATEVER domain they belong to, and a
        // dropped device completion is the same deaf-ring collapse
        // one ring over. The budget prices exactly that sum; an
        // impossible one is refused at build time (`Budget::check`).
        let (
            ring,
            sq_entries,
            cq_entries,
            bgid,
            recv_user_data,
            send_user_data,
            rx_cancel_user_data,
            tx_cancel_user_data,
        ) = match existing_ring {
            Some(ring) => {
                let (sq, cq) = ring.budget();
                if sq < MIN_SHARED_RING_SQ || cq < MIN_SHARED_RING_CQ {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "shared laneio::Ring too small: sq={sq}, cq={cq} (minimum sq={MIN_SHARED_RING_SQ}, cq={MIN_SHARED_RING_CQ})"
                        ),
                    ));
                }
                let (bgid, bearer_id) = ring.alloc_network_bearer_ids()?;
                let base = laneio::tag(laneio::DOMAIN_NETWORK) | ((bearer_id as u64) << 32);
                (
                    ring,
                    sq,
                    cq,
                    bgid,
                    base | NET_RECV_BIT,
                    base,
                    base | NET_CANCEL_BIT,
                    base | NET_CANCEL_BIT | 1,
                )
            }
            None => {
                let budget = lane_budget(
                    rx_buffers as u32,
                    tx_slots as u32,
                    laneio::Demand {
                        sq: DEVICE_RING_RESERVE,
                        cq: DEVICE_RING_RESERVE,
                    },
                );
                let (sq_entries, cq_entries) = (budget.sq(), budget.cq());
                // Built through `laneio::Ring::for_budget`: the same build
                // sequence as before (`setup_coop_taskrun` + `setup_cqsize`,
                // with the plain-ring fallback for older kernels, where the
                // CQ size doubles as the SQ size) -- only the ring is the
                // lane's shared one now, both queues are sized from the
                // domains' declared demands, and an impossible budget is
                // refused, never built.
                let ring = std::sync::Arc::new(laneio::Ring::for_budget(&budget)?);
                (
                    ring,
                    sq_entries,
                    cq_entries,
                    BGID,
                    RECV_USER_DATA,
                    SEND_USER_DATA,
                    RX_CANCEL_USER_DATA,
                    TX_CANCEL_USER_DATA,
                )
            }
        };
        let ring_bytes = rx_buffers * std::mem::size_of::<io_uring::types::BufRingEntry>();
        let arena = BufArena::new(ring_bytes, rx_buffers, max_packet)?;
        // All-Posted BEFORE the publish loop below: every slot is
        // published and Posted -- both sides agree from the start.
        let slots = SlotTable::new(rx_buffers);
        // Publish every entry before registering: the kernel may pick
        // any of them the moment the multishot is armed.
        for i in 0..rx_buffers {
            publish(&arena, max_packet, i as u16, i as u16, rx_buffers);
        }
        let tail = rx_buffers as u16;
        // SAFETY: the arena outlives the registration (dropped after
        // the ring, see field order) and stays mapped at a fixed
        // page-aligned address until then. Ring-level operation on
        // the shared ring: one short ring borrow, nothing else inside
        // it.
        unsafe {
            ring.with(|io| {
                io.submitter().register_buf_ring_with_flags(
                    arena.prefix_ptr() as u64,
                    rx_buffers as u16,
                    bgid,
                    0,
                )
            })?;
        }
        struct BufRingGuard<'a> {
            ring: &'a laneio::Ring,
            bgid: u16,
            armed: bool,
        }
        impl Drop for BufRingGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let _ = self.ring.with(|io| io.submitter().unregister_buf_ring(self.bgid));
                }
            }
        }
        let mut buf_ring_guard = BufRingGuard {
            ring: &ring,
            bgid,
            armed: true,
        };
        // The opcode needs an fd for the SQEs; a dup keeps the std
        // socket (sends, local_addr, close) and the ring on separate
        // fds of the same socket, so neither drop double-closes.
        let dup = unsafe { libc::dup(socket.as_raw_fd()) };
        if dup < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = io_uring::types::Fd(dup);
        let mut recv_name = Box::new(unsafe { std::mem::zeroed::<libc::sockaddr_storage>() });
        let mut recv_iov = Box::new(libc::iovec {
            iov_base: std::ptr::null_mut(),
            iov_len: 0,
        });
        recv_iov.iov_base = recv_name.as_mut() as *mut _ as *mut libc::c_void;
        let recv_msghdr = Box::new(libc::msghdr {
            msg_name: recv_name.as_mut() as *mut _ as *mut libc::c_void,
            msg_namelen: std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
            msg_iov: &mut *recv_iov,
            msg_iovlen: 1,
            msg_control: std::ptr::null_mut(),
            msg_controllen: 0,
            msg_flags: 0,
        });
        buf_ring_guard.armed = false;
        drop(buf_ring_guard);
        let mut bearer = Self {
            ring,
            bgid,
            recv_user_data,
            send_user_data,
            rx_cancel_user_data,
            tx_cancel_user_data,
            socket,
            fd,
            arena: std::mem::ManuallyDrop::new(arena),
            slots,
            tail,
            ready: VecDeque::new(),
            recycle: VecDeque::new(),
            recycle_scratch: Vec::new(),
            drop_queue: Arc::new(Mutex::new(VecDeque::new())),
            recv_msghdr: std::mem::ManuallyDrop::new(recv_msghdr),
            recv_name: std::mem::ManuallyDrop::new(recv_name),
            recv_iov: std::mem::ManuallyDrop::new(recv_iov),
            sent: 0,
            received: 0,
            // `max_packet` is the trait's "largest datagram this
            // bearer may carry": what the WIRE takes, which is the
            // UDP payload limit whenever the buffer is 64 KiB or
            // more. It used to be the buffer size, so the session's
            // size arithmetic had 29 bytes more than a datagram can
            // hold and an oversize send was refused only by the
            // kernel. `buf_len` stays the full slot: the receive
            // ring publishes whole buffers.
            max_packet: max_packet.min(UDP_PAYLOAD_MAX),
            buf_len: max_packet,
            path_mtu: crate::config::PATH_MTU_DEFAULT,
            rx_buffers,
            tx_slots,
            sq_entries,
            cq_entries,
            multishot_state: MultishotState::Idle,
            tx: std::mem::ManuallyDrop::new(
                (0..tx_slots)
                    .map(|_| TxSlot {
                        hdr: unsafe { std::mem::zeroed() },
                        iovs: (0..TX_IOVS)
                            .map(|_| libc::iovec {
                                iov_base: std::ptr::null_mut(),
                                iov_len: 0,
                            })
                            .collect::<Box<[_]>>(),
                        name: unsafe { std::mem::zeroed() },
                        cmsg: [0; 4],
                        iovs_used: 0,
                        last_total: 0,
                        last_run: 0,
                        gather_hdrs: Vec::with_capacity((TX_IOVS / 2) * 64),
                        bodies: Vec::new(),
                        data: Vec::new(),
                    })
                    .collect::<Box<[_]>>(),
            ),
            tx_pending: 0,
            tx_unsent: 0,
            defer_submit: false,
            coalesce_wait: false,
            tx_free: (0..tx_slots as u32).rev().collect(),
            counters: Default::default(),
            cnt_served: 0,
            cnt_empty: 0,
            cnt_reaps: 0,
            tx_failed: 0,
            tx_failed_errno: 0,
            tx_failed_total: 0,
            tx_failed_run: 0,
            rx_enobufs: 0,
            rx_errno: 0,
            trace: None,
            rearm_failed: 0,
            rearm_errno: 0,
            recycle_lock_missed: 0,
            take_mismatch: 0,
            reap_kick_failed: 0,
            dropq_len_missed: Cell::new(0),
            ring_head_read_failed: Cell::new(0),
            since_reap: 0,
            cqe_scratch: Vec::new(),
        };
        // The multishot recv does NOT arm here. It is armed ONCE,
        // deliberately, on the OWNING THREAD: the lane calls
        // `arm_receive_on_owner` at the hand-off, before its reactor's
        // first round; a bare bearer's first poll_recv covers it (the
        // arm runs as that poll's first action). Either way the arm
        // SUBMITS on the owner: io_uring pins each request's task work
        // to the task that SUBMITTED it, and a coop-taskrun completion
        // wakes exactly that task. A bind-time arm submits from the
        // caller -- the server's main thread, which then moves the
        // bearer into its lane and blocks in `join` -- so every
        // received datagram thereafter woke MAIN out of its join
        // (signal-driven task work: the kernel ran
        // `io_recvmsg_multishot` + `udp_recvmsg` on main, spinning on
        // the ring lock the lane held): 15% of all server cycles,
        // 100% kernel, while "idle" (measured 2026-12-18, perf,
        // REVIEW.md R5). Bind performs NO ring enter (bind may run on
        // any thread); the owner pays ONE arm submit at ownership,
        // before it can serve or sleep on any datagram.
        bearer.multishot_state = MultishotState::Idle;
        Ok(bearer)
    }

    /// Bind with explicit ring sizing, with path MTU discovery
    /// (REVIEW.md R1 step 3): discovers the path MTU for `local`
    /// (`discover_path_mtu`: loopback 65536, the holding interface's
    /// MTU, `SNODE_MTU` or 1500 for an unspecified bind), sizes the
    /// ring for that path (REVIEW.md R1 step 4f, R16,
    /// `rx_sizing_for_path`: the arena slot shrinks to
    /// `round_up(frame + 64, 4096)` and the buffer count rises to
    /// `max(rx_buffers, ceil(max(UNIT_BYTES, window_bytes) /
    /// frame))` capped at 4096, so every fragment the side may hold
    /// as a zero-copy ring view fits the ring at ANY negotiated
    /// frame size -- one unit's (R1) as the floor, `window_bytes`'
    /// frames above it; `rx_buffers` here is the FLOOR, not the
    /// count), then builds exactly as
    /// `bind_with_sizing` does with those. What it chose is readable
    /// after the fact (`rx_buffer_count`, `max_packet`). Then turns
    /// PMTUDISC ON for the socket, so a datagram larger than the path
    /// is refused with EMSGSIZE -- landing in the existing completion
    /// accounting (`tx_failed`) -- instead of being IP-fragmented.
    /// Returns the bearer and the MTU it discovered; the session
    /// sizes its frames against it (`Bearer::path_mtu`, read once at
    /// construction by `Session::client`/`server`). `bind`/
    /// `bind_with_sizing` do none of this: they keep their callers'
    /// sizing, report `PATH_MTU_DEFAULT` and leave the socket's
    /// fragmentation behavior alone, so every existing test and
    /// example is untouched.
    /// `window_bytes` is what THIS side can have in flight
    /// unacknowledged on the ring -- the bytes it may legally hold
    /// as zero-copy views (a client: its queue's reply bytes; a
    /// server: its request-assembly bound). Under-declaring it is
    /// the field's deaf ring: the ring is sized for ONE unit while
    /// a deep queue holds many.
    pub fn bind_for_path(
        local: SocketAddr,
        rx_buffers: usize,
        tx_slots: usize,
        window_bytes: usize,
    ) -> io::Result<(Self, u32)> {
        // Discovery first: a bad SNODE_MTU refuses the bind before
        // any ring is built. `local` is Copy, so it still serves the
        // socket option below.
        let mtu = discover_path_mtu(&local)?;
        // R1 step 4f: the path is known -- size the ring for it. The
        // frame the handshake will negotiate is at most the path's
        // (`min` of the two offers, and both offers derive from the
        // same way), so the slot/count pair here covers it.
        let (rx_buffers, max_packet) = rx_sizing_for_path(mtu, rx_buffers, window_bytes);
        let mut bearer = Self::bind_with_sizing(local, max_packet, rx_buffers, tx_slots)?;
        enable_pmtudisc(&bearer.socket, &local)?;
        bearer.path_mtu = mtu;
        Ok((bearer, mtu))
    }

    /// Buffer group ID registered for this bearer's provided-buffer ring.
    pub fn bgid(&self) -> u16 {
        self.bgid
    }

    /// Failed multishot re-arm attempts and the last failure's errno.
    pub fn rearm_failures(&self) -> (u64, i32) {
        (self.rearm_failed, self.rearm_errno)
    }

    /// Attach the lane's diagnostic trace ring (see
    /// `reactor_core::trace`): the same Arc the session above holds,
    /// so receive, window and send events land on one timeline.
    pub fn set_trace(&mut self, t: Arc<reactor_core::trace::TraceRing>) {
        self.trace = Some(t);
    }

    /// The attached trace ring, if any.
    pub fn trace_ring(&self) -> Option<&Arc<reactor_core::trace::TraceRing>> {
        self.trace.as_ref()
    }

    /// Drop-recycle drains that skipped recycling: the queue lock was
    /// contended or poisoned. One per skipped drain, and every
    /// receive entry drains (twice on an idle one: the entry and the
    /// reap), so one contended poll counts two.
    pub fn recycle_lock_missed(&self) -> u64 {
        self.recycle_lock_missed
    }

    /// Completions that named an id the free list did not hold while
    /// the slot table said Posted (see the field).
    pub fn take_mismatch(&self) -> u64 {
        self.take_mismatch
    }

    /// `reap` kicks the kernel refused (see the field).
    pub fn reap_kick_failed(&self) -> u64 {
        self.reap_kick_failed
    }

    /// Drop-queue length reads that reported 0 because the lock was
    /// not taken (see the field).
    pub fn dropq_len_missed(&self) -> u64 {
        self.dropq_len_missed.get()
    }

    /// `ring_buffers` head reads that failed and reported a
    /// kernel-usable count of 0 (see the field).
    pub fn ring_head_read_failed(&self) -> u64 {
        self.ring_head_read_failed.get()
    }

    /// RX completions that found no buffer (ENOBUFS, each a dropped
    /// datagram) and the last real RX error's errno (0 = none).
    pub fn rx_errors(&self) -> (u64, i32) {
        (self.rx_enobufs, self.rx_errno)
    }

    /// TX completions the kernel refused, the last refusal's errno
    /// (0 = none), and that datagram's (total bytes, segments).
    pub fn tx_failed(&self) -> (u64, i32, usize, usize) {
        (self.tx_failed, self.tx_failed_errno, self.tx_failed_total, self.tx_failed_run)
    }

    /// The lane's shared ring this bearer runs on (the `Bearer`
    /// trait's seam): the block device and any other completion
    /// source attaches to THIS ring, so one CQ serves the lane and
    /// every domain's completions wake the lane's idle wait.
    pub fn shared_ring(&self) -> Arc<laneio::Ring> {
        Arc::clone(&self.ring)
    }

    /// The SQ and CQ entry counts the ring was built with (what
    /// `laneio::Ring::new` was given -- see `bind_with_sizing`).
    pub fn ring_sizes(&self) -> (u32, u32) {
        (self.sq_entries, self.cq_entries)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket
            .local_addr()
            .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)))
    }

    pub fn max_packet(&self) -> usize {
        self.max_packet
    }

    /// The receive-buffer count the bearer built with (REVIEW.md R1
    /// step 4f, R16): what was asked of `bind_for_path` AFTER the
    /// path rule raised it (`max(requested, one unit's frames, the
    /// window's frames)`), or what `bind`/`bind_with_sizing` were
    /// given verbatim. The window's worth of zero-copy ring views
    /// is what keeps a deep queue from pinning every buffer at any
    /// frame size.
    pub fn rx_buffer_count(&self) -> usize {
        self.rx_buffers
    }

    pub fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> io::Result<usize> {
        if bytes.len() > self.max_packet {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packet exceeds max_packet",
            ));
        }
        if bytes.len() > UDP_PAYLOAD_MAX {
            return Err(udp_payload_limit_error(bytes.len()));
        }
        // Through the ring like every send: one-datagram SendMsg, one
        // submit. Mixing this synchronous path with the async TX
        // scratch would break slot accounting; the session's public
        // API (outside-poll queue_send) flushes per datagram, so a
        // submit per send here is the same syscall count the old
        // synchronous send_to cost. `send`'s contract is BYTES sent,
        // not datagrams (one accepted datagram of `bytes.len()`).
        let batch = [(*peer, bytes)];
        let accepted = self.send_batch(&batch)?;
        Ok(accepted.min(1) * bytes.len())
    }

    /// Push one multishot recvmsg over the provided buffer ring:
    /// each CQE's buffer carries a RecvMsgOut header (source
    /// address included) followed by the datagram payload.
    fn arm_multishot(&mut self) -> io::Result<()> {
        match self.arm_multishot_inner() {
            Ok(()) => Ok(()),
            Err(e) => {
                self.rearm_failed += 1;
                self.rearm_errno = e.raw_os_error().unwrap_or(0);
                Err(e)
            }
        }
    }

    fn arm_multishot_inner(&mut self) -> io::Result<()> {
        if self.multishot_state.is_queued() && self.ring.sq_len() == 0 {
            self.multishot_state = self.multishot_state.on_submit_ok();
            self.tx_unsent = 0;
            return Ok(());
        }
        if !self.multishot_state.is_queued() {
            let entry = io_uring::opcode::RecvMsgMulti::new(
                self.fd,
                self.recv_msghdr.as_ref() as *const libc::msghdr,
                self.bgid,
            )
            .build()
            .user_data(self.recv_user_data);
            // One SQE through the shared ring (`Ring::push`: false = SQ
            // full, nothing pushed), then the submit through
            // `Ring::submit`.
            if !self.ring.push(entry) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "submission queue full",
                ));
            }
            self.multishot_state = self.multishot_state.on_push_ok();
        }
        // The SQE is now queued in the ring: transition to `Armed` only
        // after submit succeeds so a failed submit retries without pushing
        // a duplicate SQE (R38).
        self.ring.submit_at(enters::ARM_MULTISHOT)?;
        self.multishot_state = self.multishot_state.on_submit_ok();
        self.tx_unsent = 0;
        Ok(())
    }

    /// Arm the RX multishot on the thread that OWNS this bearer,
    /// called ONCE, deliberately, at ownership: the lane invokes it
    /// on the lane thread at the hand-off, before its reactor's
    /// first round (see `spawn_lane`); a bare bearer's first
    /// poll_recv covers it as that poll's first action. ONE ring
    /// enter -- the multishot SQE plus its submit, at the
    /// ARM_MULTISHOT site. io_uring pins a request's task work to
    /// the thread that submitted it, so arming at ownership pins
    /// the receive's completions to the lane it serves; a bind-time
    /// arm pinned them to the spawner (the server's main thread)
    /// instead, waking it for every datagram: 15% of server cycles,
    /// all kernel (perf, REVIEW.md R5). Bind performs no enter; an
    /// arm failure (SQ full) leaves `needs_rearm` set and the
    /// owner's next poll retries.
    pub fn arm_receive_on_owner(&mut self) -> io::Result<()> {
        if self.multishot_state.needs_arm() {
            self.arm_multishot()?;
        }
        Ok(())
    }

    /// Republish released owned-receive slots to the kernel ring.
    /// Cheap when the queue is empty (one len check): called on
    /// every receive entry, because under continuous load `ready`
    /// never empties and a reap-only drain would starve the ring
    /// of published buffers until it wedges.
    fn drain_recycle(&mut self) {
        while let Some(buf) = self.recycle.pop_front() {
            self.return_buf(buf);
        }
        // Frame-owner drops (client reassembly Bytes views):
        // same return, drained under the queue lock. A lock not
        // taken skips this pass (counted): the handles stay queued
        // for the next pass -- forever, if the lock is poisoned.
        self.recycle_scratch.clear();
        if let Ok(mut q) = self.drop_queue.try_lock() {
            self.recycle_scratch.extend(q.drain(..));
        } else {
            self.recycle_lock_missed += 1;
        }
        let mut scratch = std::mem::take(&mut self.recycle_scratch);
        for buf in scratch.drain(..) {
            self.return_buf(buf);
        }
        self.recycle_scratch = scratch;
    }

    /// Return one buffer to the ring: free it and publish it in a
    /// single step, on the lane thread. `drop` is `Buf::drop`, the
    /// only thing that pushes the slot id back onto the arena free
    /// list, and it runs here -- immediately before the publish that
    /// puts the buffer back in the kernel ring. The slot table gates
    /// the publish: a return for a slot that is not Lent/Ready is a
    /// double-return bug, counted and NOT published (a second ring
    /// entry for one slot runs the kernel ring's tail ahead of its
    /// head to a permanently deaf ring).
    fn return_buf(&mut self, buf: reactor_core::buf::Buf) {
        let bid = buf.bid();
        drop(buf);
        self.slots.on_return(bid);
        if self.slots.on_publish(bid) {
            publish(&self.arena, self.buf_len, bid, self.tail, self.rx_buffers);
            self.tail = self.tail.wrapping_add(1);
        } else if let Some(t) = &self.trace {
            trace!(t, Ev::Slot, 0, bid as u64, 1);
        }
    }

    /// The same return + gated publish as `return_buf`, for a
    /// just-reaped buffer that never left the lane (parse failure,
    /// undemultiplexable peer) or was served as a copy: the guard on
    /// the bid alone.
    fn republish(&mut self, bid: u16) {
        self.slots.on_return(bid);
        if self.slots.on_publish(bid) {
            publish(&self.arena, self.buf_len, bid, self.tail, self.rx_buffers);
            self.tail = self.tail.wrapping_add(1);
        } else if let Some(t) = &self.trace {
            trace!(t, Ev::Slot, 0, bid as u64, 1);
        }
    }

    /// Publish batched counter deltas to the shared atomics (one
    /// relaxed add per counter). Called when a delta crosses the
    /// batch threshold; readers lag by <256 per counter.
    fn flush_counters(&mut self) {
        if self.cnt_served != 0 {
            self.counters
                .recv_served
                .fetch_add(self.cnt_served, Ordering::Relaxed);
            self.cnt_served = 0;
        }
        if self.cnt_empty != 0 {
            self.counters
                .recv_empty
                .fetch_add(self.cnt_empty, Ordering::Relaxed);
            self.cnt_empty = 0;
        }
        if self.cnt_reaps != 0 {
            self.counters
                .reap_calls
                .fetch_add(self.cnt_reaps, Ordering::Relaxed);
            self.cnt_reaps = 0;
        }
    }

    /// Reap every pending completion non-blockingly. Multishot CQEs
    /// carry a buffer id; one without `IORING_CQE_F_MORE` means the
    /// kernel stopped the multishot and a re-arm is due: the in-reap
    /// arm covers the CQE-more path, a later poll_recv retries after
    /// an arm failure (`needs_rearm`). A CQE without a buffer id
    /// cannot be served (counted as an error).
    ///
    /// THE RING IS SHARED: this bearer runs on the lane's one ring
    /// (`laneio::Ring`, handed out by `shared_ring`), which the
    /// lane's other I/O domains -- the block device first of all --
    /// submit through as well. This drain therefore also sees
    /// completions that name neither the multishot receive nor a TX
    /// slot: those belong to another domain and are parked on the
    /// ring for their owner (`Ring::park`, untagged values into the
    /// catch-all), NEVER dropped, and the owner takes them back via
    /// `Ring::take`. A parked completion touches no slot, no counter
    /// and no trace of this bearer. The CQ is drained in one short
    /// ring borrow and processed outside it: the loop below calls
    /// back into the ring (`park`), and the ring state is never
    /// borrowed across that.
    fn reap(&mut self) -> io::Result<()> {
        self.cnt_reaps += 1;
        if self.cnt_reaps >= 256 {
            self.flush_counters();
        }
        let has_taskrun_flag = self.ring.has_taskrun_flag();
        let needs_flush = self.ring.with(|io| {
            io.completion().is_empty()
                && (!has_taskrun_flag
                    || io.submission().taskrun()
                    || io.submission().cq_overflow())
        });
        // Coop-taskrun rings post completions only on this
        // thread's io_uring enters: with an apparently empty CQ,
        // enter once (a submit with nothing queued) to flush
        // pending task-work before draining, or RX/TX completions
        // would sit unposted until the next send-side submit.
        // When IORING_SETUP_TASKRUN_FLAG is enabled, skip the
        // syscall unless the kernel actually flagged pending
        // task-work (`taskrun()`) or CQ overflow (`cq_overflow()`).
        // Short ring borrow for the look, `Ring::submit` for the
        // enter: the ring borrow is not held across the submit.
        if needs_flush {
            if self.ring.submit_at(enters::REAP_FLUSH).is_err() {
                self.reap_kick_failed += 1;
            } else {
                self.tx_unsent = 0;
            }
        }
        if self.tx_unsent > 0 && self.ring.sq_len() == 0 {
            self.tx_unsent = 0;
        }
        // Zero-copy RX returns: slots the session released via
        // `recycle_owned` since the last reap go back on the kernel
        // ring first (the release already returned each bid to the
        // arena free list; this is the kernel-visible half).
        self.drain_recycle();
        // Drain the shared ring's CQ in ONE short ring borrow: the
        // CQEs are collected as (user_data, result, flags) and
        // processed below OUTSIDE the borrow -- the processing loop
        // calls back into the ring (`park` for foreign completions)
        // and touches `&mut self`, neither of which may happen while
        // the ring state is borrowed. The scratch retains its capacity across
        // reaps, so the steady state allocates nothing.
        self.cqe_scratch.clear();
        self.ring.with(|io| {
            for cqe in io.completion() {
                self.cqe_scratch.push((cqe.user_data(), cqe.result(), cqe.flags()));
            }
        });
        // Count what the drain took off the kernel CQ (the "CQEs
        // harvested per enter" half of the enter census).
        self.ring.cqes_add(self.cqe_scratch.len() as u64);
        let mut stopped = false;
        let mut n_cqes = 0u64;
        // Bids reaped but held for republication until the CQ loop
        // ends: the loop body borrows across `&mut self` methods, so
        // the gated `republish` cannot run inside it. Never allocated
        // on the healthy path (both pushes are rare failure arms).
        let mut replays: Vec<u16> = Vec::new();
        let cqes = std::mem::take(&mut self.cqe_scratch);
        for &(user_data, result, flags) in cqes.iter() {
            if user_data & !0xFFFF == self.send_user_data {
                // A TX completion, ok or refused: the slot named in
                // user_data is free again. A refusal (negative
                // result: the kernel rejected the send at completion
                // time) is recovery's problem -- the session's
                // optimistic accounting treats a refused send exactly
                // like wire loss.
                let slot = (user_data & 0xFFFF) as usize;
                if slot < self.tx_slots {
                    if result < 0 {
                        self.tx_failed += 1;
                        self.tx_failed_errno = -result;
                        // What was rejected: total datagram bytes and the
                        // segment count of the run (1 = unsegmented).
                        let s = &self.tx[slot];
                        self.tx_failed_total = s.last_total;
                        self.tx_failed_run = s.last_run;
                        if let Some(t) = &self.trace {
                            trace!(t, Ev::Tx, 0, self.tx_failed_total as u64, self.tx_failed_errno as u64);
                        }
                    }
                    // Release any gather bodies (drop-recycles
                    // their ring slots) before the slot is reused.
                    self.tx[slot].bodies.clear();
                    self.tx_free.push(slot as u32);
                } else if result < 0 {
                    self.tx_failed += 1;
                    self.tx_failed_errno = -result;
                    if let Some(t) = &self.trace {
                        trace!(t, Ev::Tx, 0, 0, self.tx_failed_errno as u64);
                    }
                }
                self.tx_pending = self.tx_pending.saturating_sub(1);
                n_cqes += 1;
                continue;
            }
            if user_data != self.recv_user_data {
                // Neither the multishot receive nor a TX slot: a
                // completion of another domain on the shared ring
                // (the block device first of all). Park it for its
                // owner -- tagged values into the domain's inbox,
                // untagged into the catch-all -- NEVER dropped; the
                // owner takes it back via `Ring::take`. This touches
                // no slot, no counter and no trace of this bearer.
                // `park` borrows the ring itself: this runs outside the
                // drain's ring borrow on purpose.
                self.ring.park(user_data, result);
                continue;
            }
            let res = result;
            n_cqes += 1;
            match io_uring::cqueue::buffer_select(flags) {
                Some(bid) if res >= 0 => {
                    let bid = bid as usize;
                    let buf = if bid >= self.rx_buffers {
                        // Outside the ring: the table has no such
                        // slot; the kernel naming one is an
                        // inconsistency, counted here, and the
                        // datagram dropped (republished below WITHOUT
                        // the table, as before).
                        self.slots.unposted_completions += 1;
                        None
                    } else if self.slots.on_completion(bid as u16) {
                        match self.arena.take_bid(bid as u16) {
                            Some(b) => Some(b),
                            // The table said Posted, the free list did
                            // not hold the id: counted, the datagram
                            // dropped, nothing published (the slot is
                            // lent out somewhere in userspace).
                            None => {
                                self.take_mismatch += 1;
                                None
                            }
                        }
                    } else {
                        // Rejected by the table (counted there): not
                        // Posted, so NOTHING is republished -- a second
                        // ring entry for one slot is the deaf-ring bug.
                        None
                    };
                    match buf {
                        Some(mut b) => {
                            b.set_len(res as usize);
                            match io_uring::types::RecvMsgOut::parse(
                                b.as_slice(),
                                &self.recv_msghdr,
                            ) {
                                Ok(out) => {
                                    if out.flags() & (libc::MSG_TRUNC as u32) != 0 {
                                        // R37: drop truncated RX datagrams instead of delivering them.
                                        self.rx_errno = libc::EMSGSIZE;
                                        let bid = b.bid();
                                        drop(b);
                                        replays.push(bid);
                                        continue;
                                    }
                                    let peer = parse_sockaddr(out.name_data());
                                    let payload_len = out.payload_data().len();
                                    let payload_off = out.payload_data().as_ptr() as usize
                                        - b.as_slice().as_ptr() as usize;
                                    // No header-strip memmove: the
                                    // used length spans the receive
                                    // header prefix plus payload, and
                                    // consumers slice from payload_off
                                    // (OwnedRecv::new_at, or the
                                    // poll_recv copy source).
                                    b.set_len(payload_off + payload_len);
                                    match peer {
                                        Some(peer) => {
                                            self.ready.push_back((b, payload_off, payload_len, peer))
                                        }
                                        None => {
                                            let bid = b.bid();
                                            drop(b);
                                            replays.push(bid);
                                        }
                                    }
                                }
                                Err(()) => {
                                    let bid = b.bid();
                                    drop(b);
                                    replays.push(bid);
                                }
                            }
                        }
                        None if bid >= self.rx_buffers => {
                            // Outside the ring (counted above): never
                            // publish an out-of-range buffer id into the
                            // buf ring.
                        }
                        None => {
                            // Rejected by the table, or the free list
                            // did not hold an id the table said Posted
                            // (both counted above): drop the datagram,
                            // publish nothing.
                        }
                    }
                }
                _ => {
                    if res < 0 {
                        let err = io::Error::from_raw_os_error(-res);
                        // Classify by errno, NOT ErrorKind: this crate
                        // does not map ENOBUFS to WouldBlock, and the
                        // distinction matters. ENOBUFS means the
                        // datagram found no provided buffer -- it is
                        // DROPPED, and the multishot keeps running
                        // (the kernel retries when a buffer is
                        // published; `more` stays set). Re-arming on
                        // it would post a second multishot next to the
                        // live one. Whether the op stopped is decided
                        // by the MORE flag alone, below.
                        if err.raw_os_error() == Some(libc::ENOBUFS) {
                            self.rx_enobufs += 1;
                            // No bid here: the CQE named no provided
                            // buffer -- that is what ENOBUFS is.
                            if let Some(t) = &self.trace {
                                trace!(t, Ev::Rx, 0, 0, 105);
                            }
                        } else {
                            // A real receive error.
                            self.rx_errno = err.raw_os_error().unwrap_or(0);
                        }
                    }
                }
            }
            if !io_uring::cqueue::more(flags) {
                stopped = true;
            }
        }
        // The scratch (its capacity included) goes back for the next
        // reap.
        self.cqe_scratch = cqes;
        // The held republications, through the same gated publish as
        // every other return.
        for bid in replays {
            self.republish(bid);
        }
        if n_cqes != 0 {
            self.counters
                .cqes_reaped
                .fetch_add(n_cqes, Ordering::Relaxed);
        }
        if stopped {
            if !self.multishot_state.is_queued() || self.ring.sq_len() == 0 {
                // Transition first: if the arm fails, the next poll_recv
                // retries instead of leaving RX dead.
                self.multishot_state = self.multishot_state.on_stopped();
            }
            self.arm_multishot()?;
        }
        Ok(())
    }

    pub fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, SocketAddr)>> {
        // An arm still due -- the INITIAL arm (bind defers it to the
        // owning thread; the lane arms at attach via
        // `arm_receive_on_owner`, so this covers bare bearers and a
        // missed attach) or a mid-stream re-arm after a stop whose
        // arm failed -- happens HERE, as the poll's very first
        // action: push the multishot SQE and submit it, ONE enter,
        // before any reap, wait or handout this round. Whoever polls
        // owns the ring, so the request's task work pins to this
        // thread, and nothing is served (or slept on) while the
        // socket has no receive armed. On a failure the flag stays
        // set and the next poll retries.
        if self.multishot_state.needs_arm() {
            self.arm_multishot()?;
        }
        // Skip the completion scan while `ready` has backlog (the
        // drain-loop steady state), but ALWAYS drain the recycle
        // queue: under continuous load ready may never empty, and
        // starving republication wedges the ring (measured: the
        // scan-skip alone collapsed sustained runs to ~1K ops/s
        // via buffer exhaustion + retransmit grind).
        self.drain_recycle();
        if self.ready.is_empty() {
            self.reap()?;
        }
        let Some((b, start, len, peer)) = self.ready.pop_front() else {
            self.cnt_empty += 1;
            if self.cnt_empty >= 256 {
                self.flush_counters();
            }
            return Ok(None);
        };
        let bid = b.bid();
        self.slots.on_handout(bid);
        let served = len.min(buf.len());
        buf[..served].copy_from_slice(&b.as_slice()[start..start + served]);
        // Recycle immediately: the bid is back on the ring tail before
        // this call returns, so bursts larger than the ring survive.
        // The owned handle drops first (the id returns to the arena
        // free list), then the gated publish puts it back to the
        // kernel.
        drop(b);
        self.republish(bid);
        self.received += 1;
        self.cnt_served += 1;
        if self.cnt_served >= 256 {
            self.flush_counters();
        }
        Ok(Some((served, peer)))
    }

    /// Zero-copy receive: hand the ring buffer itself to the caller.
    /// The caller reads the datagram in place; `recycle_owned`
    /// queues the slot for republication (drained at the top of the
    /// next reap). No copy on this path.
    pub fn poll_recv_owned(
        &mut self,
    ) -> io::Result<Option<(crate::bearer::OwnedRecv, SocketAddr)>> {
        // An arm still due runs FIRST, as this poll's very first
        // action (same contract as `poll_recv` above): one enter at
        // the arm site, before any reap or handout this round.
        if self.multishot_state.needs_arm() {
            self.arm_multishot()?;
        }
        // Same discipline as poll_recv: always drain recycle (ring
        // liveness), scan completions only when `ready` runs dry --
        // and periodically under a backlog, so a receive burst never
        // leaves completions sitting in the CQ between `ready`
        // refills (a full CQ drops the multishot's stop completion:
        // see CQ_ENTRIES).
        self.drain_recycle();
        if self.ready.is_empty() {
            self.reap()?;
        } else {
            self.since_reap += 1;
            if self.since_reap >= 32 {
                self.since_reap = 0;
                self.reap()?;
            }
        }
        let Some((b, start, _len, peer)) = self.ready.pop_front() else {
            self.cnt_empty += 1;
            if self.cnt_empty >= 256 {
                self.flush_counters();
            }
            return Ok(None);
        };
        // b's used length was set at reap time (receive-header
        // prefix + datagram size); OwnedRecv::new_at slices the
        // datagram span from `start`, so as_slice reads exactly
        // the datagram with no strip copy.
        // The frame recycle queue rides EVERY handoff: any path
        // that drops the handle without an explicit
        // `recycle_owned`) still frees-and-publishes in one
        // step on the lane instead of freeing userspace-side only --
        // a bare `Buf::drop` here is the ring-leak window that ends
        // at userspace_free=RING, kernel_usable=0.
        self.slots.on_handout(b.bid());
        let mut owned = crate::bearer::OwnedRecv::new_at(b, start);
        owned.set_recycle_queue(Arc::clone(&self.drop_queue));
        self.received += 1;
        self.cnt_served += 1;
        if self.cnt_served >= 256 {
            self.flush_counters();
        }
        Ok(Some((owned, peer)))
    }

    /// Block until at least one completion lands (TX or RX) or the
    /// cap expires: one `io_uring_enter(min_complete=1)` with a
    /// getevents timeout -- the kernel wakes the caller in
    /// microseconds when a CQE is ready, instead of the reactor
    /// polling at its nap granularity. `min_wait_usec` (kernel 6.12+,
    /// this box runs 6.18) shortens the wait: return as soon as ONE
    /// completion arrives even if `want` asks for more, and the
    /// timespec caps the total block so the lane's timers still run.
    /// The next `poll_recv` reaps whatever landed.
    ///
    /// No queued SQEs is fine: the enter carries GETEVENTS and waits
    /// on completions only.
    pub fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        // The shared ring's timed wait (`laneio::Ring::wait`): one
        // `io_uring_enter(min_complete=1)` with the getevents timeout
        // -- EAGAIN, EINTR and ETIME (the timeout's errno on kernels
        // 6.12+) all map to `Ok(0)`: zero completions in the window,
        // not an error -- the same contract this method's callers
        // hold. The wait returns for ANY completion on the ring,
        // whatever its domain: device completions wake the lane too
        // (that is the point of the one-ring lane).
        self.coalesce_wait = true;
        // Wait for at most 1 completion on the shared ring so foreign
        // domain SQEs or a stalled deferred TX cannot delay wakeup.
        self.tx_unsent = 0;
        self.ring.wait_at(1, cap_us, enters::BEARER_WAIT)
    }

    /// Reap the CQ once without serving receives (the lane's
    /// quiesce path, see `Bearer::reap_foreign`): foreign
    /// completions park on the ring for their owners, TX slots
    /// free, RX buffers queue on `ready` for a poll_recv that will
    /// not come (the lane is shutting down; they recycle at drop).
    pub fn reap_foreign(&mut self) -> io::Result<()> {
        self.reap()
    }

    pub fn sent_packets(&self) -> usize {
        self.sent
    }

    /// Receive-buffer accounting, both sides. Returns (ready,
    /// recycle queue, drop queue, slot-table Posted count, buffers
    /// the KERNEL can use = published tail minus the kernel's ring
    /// head).
    ///
    /// The last two MUST agree: a buffer is usable only when it is on
    /// the userspace free list AND published to the kernel ring -- the
    /// Posted count IS that userspace side. When they diverge -- free
    /// count high, kernel count zero -- the kernel reports ENOBUFS
    /// for every datagram while userspace has every buffer "free": a
    /// deaf ring (see `RxRing`).
    pub fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        let dq = match self.drop_queue.lock() {
            Ok(q) => q.len(),
            Err(_) => {
                self.dropq_len_missed.set(self.dropq_len_missed.get() + 1);
                0
            }
        };
        let head = match self.ring.with(|io| io.submitter().register_buf_ring_head(self.bgid)) {
            Ok(head) => head as u16,
            Err(_) => {
                self.ring_head_read_failed
                    .set(self.ring_head_read_failed.get() + 1);
                self.tail
            }
        };
        let kernel_avail = self.tail.wrapping_sub(head) as usize;
        (
            self.ready.len(),
            self.recycle.len(),
            dq,
            self.slots.posted(),
            kernel_avail,
        )
    }

    /// Batched TX through the ring: same-size same-destination runs
    /// become ONE `SendMsg` SQE -- the run's slices go onto the slot's
    /// iovec array and one `UDP_SEGMENT` cmsg tells the kernel to
    /// split the concatenated payload into same-size datagrams (GSO).
    /// Every other datagram is one SendMsg SQE with one iovec. ONE
    /// `submit()` covers the whole batch plus any pending RX re-arm:
    /// the round's entire I/O leaves in one syscall.
    ///
    /// Completion is asynchronous: a CQE with a negative result means
    /// the kernel refused that send at completion time, and the
    /// session's optimistic accounting (a refused datagram is
    /// indistinguishable from wire loss; recovery re-sends) owns it.
    ///
    /// Backpressure: when every TX slot is outstanding (completions
    /// not yet reaped), reaping is tried once and, if nothing freed,
    /// the flush reports `Ok(0)` -- the outbox re-queues and the next
    /// round retries, exactly the shape a full kernel send buffer
    /// produces on the UDP bearer. Never `Err`: there is no
    /// synchronous failure to propagate.
    pub fn send_batch(&mut self, batch: &[(SocketAddr, &[u8])]) -> io::Result<usize> {
        if batch.is_empty() {
            return Ok(0);
        }
        // The pool has one slot per ring entry, so "all slots
        // outstanding" and "submission queue full" coincide; reap
        // once to free what completed.
        if self.tx_pending == self.tx_slots {
            self.reap()?;
            if self.tx_pending == self.tx_slots {
                return Ok(0);
            }
        }
        // Every datagram must fit the wire. Checked here, before any
        // slot is taken: an oversize datagram would otherwise be
        // accepted, refused by the kernel at completion (EMSGSIZE),
        // and re-queued by the session as if it were wire loss --
        // forever. This is a caller bug, not backpressure, so it is
        // an error rather than `Ok(0)`.
        if let Some((_, bytes)) = batch.iter().find(|(_, b)| b.len() > UDP_PAYLOAD_MAX) {
            return Err(udp_payload_limit_error(bytes.len()));
        }
        const GSO_PAYLOAD_MAX: usize = UDP_PAYLOAD_MAX;
        let mut accepted = 0usize;
        let mut i = 0usize;
        while i < batch.len() {
            if self.tx_pending == self.tx_slots {
                break;
            }
            let (peer, bytes) = &batch[i];
            // The leading same-size same-peer run, capped by the
            // iovec array and the IP-datagram payload limit.
            let mut run = 1usize;
            while i + run < batch.len()
                && batch[i + run].0 == *peer
                && batch[i + run].1.len() == bytes.len()
                && run < TX_IOVS
                && run * bytes.len() + bytes.len() <= GSO_PAYLOAD_MAX
            {
                run += 1;
            }
            if let Err(e) = self.push_sendmsg(peer, &batch[i..i + run], run >= 2) {
                if accepted == 0 {
                    return Err(e);
                }
                break;
            }
            accepted += run;
            i += run;
        }
        if accepted == 0 {
            return Ok(0);
        }
        // One submit: the batch's TX SQEs and any re-arm SQE already
        // pushed leave together. `submit` also kicks the kernel into
        // processing RX completions for the next poll. In deferred
        // mode (a poll round is in progress) the round's closing
        // `submit_tx` covers this batch and every other queued SQE.
        if !self.defer_submit {
            let mut res = self.ring.submit_at(enters::SEND_BATCH);
            while let Err(ref e) = res {
                if e.kind() == io::ErrorKind::Interrupted {
                    res = self.ring.submit_at(enters::SEND_BATCH);
                } else {
                    break;
                }
            }
            if res.is_ok() {
                self.tx_unsent = 0;
            } else {
                // R39: `accepted > 0` SQEs are already pushed into the SQ;
                // keep `tx_unsent` intact and report them accepted so
                // `flush_outbox` never re-queues already-queued SQEs.
                self.reap_kick_failed += 1;
            }
        }
        self.sent += accepted;
        Ok(accepted)
    }

    /// Queue a run of gather datagrams (header iovec + body iovec
    /// per datagram, no body copies): headers are packed into the
    /// slot's header buffer, bodies held in the slot until the
    /// CQE. The SQE is queued without submitting (see `submit_tx`).
    /// Gather runs: equal-total prefixes under the multi-iovec GSO
    /// segment cap leave as segmented sendmsg(s) (2 iovecs per
    /// segment: a packed header plus the HELD body `Bytes` -- zero
    /// body copies), each send ALSO bounded in total bytes
    /// (`MULTI_IOVEC_GSO_RUN_MAX_BYTES`: the kernel refuses one
    /// UDP_SEGMENT sendmsg past the UDP payload maximum with
    /// EMSGSIZE at completion, probed 2026-12-18); anything over
    /// the caps (or unequal totals) goes per-datagram, one SQE
    /// each, still zero-copy. Prefix acceptance: a backpressured or
    /// refused chunk ends the batch with what left so far (the
    /// session re-queues the tail).
    pub fn send_gathers(
        &mut self,
        peer: &SocketAddr,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        let mut n = 0;
        let mut i = 0usize;
        while i < items.len() {
            let total = items[i].0.len() + items[i].1.len();
            let mut run = 1usize;
            let mut run_bytes = total;
            if total <= MULTI_IOVEC_GSO_SEG_MAX {
                while i + run < items.len()
                    && 2 * (run + 1) <= TX_IOVS
                {
                    let next_total = items[i + run].0.len() + items[i + run].1.len();
                    if next_total > total || run_bytes + next_total > MULTI_IOVEC_GSO_RUN_MAX_BYTES {
                        break;
                    }
                    run += 1;
                    run_bytes += next_total;
                    if next_total < total {
                        break;
                    }
                }
            }
            match self.send_gathers_gso(peer, &items[i..i + run]) {
                Ok(0) => break,
                Ok(k) => {
                    n += k;
                    i += k;
                }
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

    fn send_gathers_gso(
        &mut self,
        peer: &SocketAddr,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        if items.is_empty() {
            return Ok(0);
        }
        let total_each = items[0].0.len() + items[0].1.len();
        debug_assert!(
            items[..items.len() - 1]
                .iter()
                .all(|(h, b)| h.len() + b.len() == total_each)
                && items
                    .last()
                    .map(|(h, b)| h.len() + b.len() <= total_each)
                    .unwrap_or(true),
            "gather runs have equal segments with an optional shorter tail"
        );
        // The wire limit, enforced: was a `debug_assert!`, which
        // release builds compile out -- the kernel then refused the
        // datagram (EMSGSIZE) and the session retried it as wire
        // loss until the request's deadline.
        if total_each > UDP_PAYLOAD_MAX {
            return Err(udp_payload_limit_error(total_each));
        }
        if self.tx_pending == self.tx_slots {
            self.reap()?;
            if self.tx_pending == self.tx_slots {
                return Ok(0);
            }
        }
        let Some(slot_idx) = self.tx_free.pop() else {
            return Ok(0);
        };
        let slot_idx = slot_idx as usize;
        let run = items.len();
        let gso = run >= 2;
        let slot = &mut self.tx[slot_idx];
        slot.name = sockaddr_storage_of(peer);
        // Pack headers back-to-back (capacity pre-reserved at
        // bind, so the buffer never reallocates under the iovecs).
        slot.gather_hdrs.clear();
        for (header, _) in items.iter() {
            slot.gather_hdrs.extend_from_slice(header);
        }
        slot.bodies.clear();
        slot.bodies.extend(items.iter().map(|(_, b)| b.clone()));
        let hdrs_base = slot.gather_hdrs.as_ptr();
        let mut off = 0usize;
        for (k, (header, body)) in items.iter().enumerate() {
            slot.iovs[2 * k] = libc::iovec {
                iov_base: unsafe { hdrs_base.add(off) } as *mut libc::c_void,
                iov_len: header.len(),
            };
            slot.iovs[2 * k + 1] = libc::iovec {
                iov_base: body.as_ptr() as *mut libc::c_void,
                iov_len: body.len(),
            };
            off += header.len();
        }
        slot.iovs_used = 2 * run;
        let cmsg_ptr = slot.cmsg.as_mut_ptr() as *mut libc::cmsghdr;
        slot.hdr = libc::msghdr {
            msg_name: &mut slot.name as *mut libc::sockaddr_storage as *mut libc::c_void,
            msg_namelen: std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
            msg_iov: slot.iovs.as_mut_ptr(),
            msg_iovlen: (2 * run) as libc::size_t,
            msg_control: if gso {
                cmsg_ptr as *mut libc::c_void
            } else {
                std::ptr::null_mut()
            },
            msg_controllen: if gso {
                (unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as libc::c_uint) }) as usize
            } else {
                0
            },
            msg_flags: 0,
        };
        if gso {
            let seg = total_each as u16;
            unsafe {
                (*cmsg_ptr).cmsg_len =
                    libc::CMSG_LEN(std::mem::size_of::<u16>() as libc::c_uint) as usize;
                (*cmsg_ptr).cmsg_level = IPPROTO_UDP;
                (*cmsg_ptr).cmsg_type = UDP_SEGMENT;
                std::ptr::copy_nonoverlapping(
                    seg.to_ne_bytes().as_ptr(),
                    libc::CMSG_DATA(cmsg_ptr),
                    2,
                );
            }
        }
        let entry = io_uring::opcode::SendMsg::new(self.fd, &slot.hdr as *const libc::msghdr)
            .build()
            .user_data(self.send_user_data | slot_idx as u64);
        let run_bytes: usize = items.iter().map(|(h, b)| h.len() + b.len()).sum();
        self.tx[slot_idx].last_total = run_bytes;
        self.tx[slot_idx].last_run = run;
        // One SQE through the shared ring (`Ring::push`: false = SQ
        // full); the gather slot is released and the send refused,
        // exactly like the SQ-full refusal this replaces.
        if !self.ring.push(entry) {
            self.tx[slot_idx].bodies.clear();
            self.tx[slot_idx].last_total = 0;
            self.tx_free.push(slot_idx as u32);
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "submission queue full",
            ));
        }
        self.tx_pending += 1;
        self.tx_unsent += 1;
        Ok(run)
    }

    /// Submit queued gather SQEs (see `send_gather`).
    pub fn submit_tx(&mut self) -> io::Result<()> {
        if self.ring.sq_len() == 0 {
            self.tx_unsent = 0;
            return Ok(());
        }
        if !self.defer_submit && self.tx_pending > 0 {
            if self.coalesce_wait
                && self.tx_unsent > 0
                && self.tx_unsent <= 32
                && self.tx_pending < self.tx_slots
            {
                return Ok(());
            }
            self.ring.submit_at(enters::SUBMIT_TX)?;
            self.tx_unsent = 0;
        }
        Ok(())
    }

    /// Fill the next TX slot from `batch[..count]` (one datagram when
    /// `gso` is false, a same-size run otherwise) and push its SendMsg
    /// SQE. All pointers live in the slot until the CQE.
    fn push_sendmsg(
        &mut self,
        peer: &SocketAddr,
        batch: &[(SocketAddr, &[u8])],
        gso: bool,
    ) -> io::Result<()> {
        // Allocate a genuinely free slot (never a still-referenced
        // one): callers check tx_pending < tx_slots first, which
        // keeps the free list non-empty by the paired accounting.
        let Some(slot_idx) = self.tx_free.pop() else {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "tx slot pool empty",
            ));
        };
        let slot_idx = slot_idx as usize;
        let slot = &mut self.tx[slot_idx];
        slot.name = sockaddr_storage_of(peer);
        slot.iovs_used = batch.len();
        slot.last_total = batch.iter().map(|(_, b)| b.len()).sum();
        slot.last_run = batch.len();
        // R1: always copy into slot-owned storage (both deferred and
        // immediate paths) so EAGAIN / io_setup_async_msg can never read
        // freed caller memory after send_batch returns.
        let total: usize = batch.iter().map(|(_, b)| b.len()).sum();
        slot.data.clear();
        slot.data.reserve(total);
        let mut off = 0usize;
        for (k, (_, bytes)) in batch.iter().enumerate() {
            slot.data.extend_from_slice(bytes);
            // SAFETY: `off` is the append cursor into the
            // reserved storage; extend_from_slice above cannot
            // realloc past the reserve.
            slot.iovs[k].iov_base =
                unsafe { slot.data.as_ptr().add(off) } as *mut libc::c_void;
            slot.iovs[k].iov_len = bytes.len();
            off += bytes.len();
        }
        let cmsg_ptr = slot.cmsg.as_mut_ptr() as *mut libc::cmsghdr;
        slot.hdr = libc::msghdr {
            msg_name: &mut slot.name as *mut libc::sockaddr_storage as *mut libc::c_void,
            msg_namelen: std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
            msg_iov: slot.iovs.as_mut_ptr(),
            msg_iovlen: batch.len() as libc::size_t,
            msg_control: if gso {
                cmsg_ptr as *mut libc::c_void
            } else {
                std::ptr::null_mut()
            },
            msg_controllen: if gso {
                (unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as libc::c_uint) }) as usize
            } else {
                0
            },
            msg_flags: 0,
        };
        if gso {
            // The cmsg value is the segment SIZE in bytes; the kernel
            // derives the count (payload / segment) itself.
            let seg = batch[0].1.len() as u16;
            unsafe {
                (*cmsg_ptr).cmsg_len =
                    libc::CMSG_LEN(std::mem::size_of::<u16>() as libc::c_uint) as usize;
                (*cmsg_ptr).cmsg_level = IPPROTO_UDP;
                (*cmsg_ptr).cmsg_type = UDP_SEGMENT;
                std::ptr::copy_nonoverlapping(
                    seg.to_ne_bytes().as_ptr(),
                    libc::CMSG_DATA(cmsg_ptr),
                    2,
                );
            }
        }
        // SAFETY: the SQE is pushed at once; the msghdr it points at
        // lives in self.tx[slot_idx] until this send's CQE is reaped
        // (the slot came from the free list and returns only via
        // its own CQE, which carries the slot index in user_data).
        let entry = io_uring::opcode::SendMsg::new(self.fd, &slot.hdr as *const libc::msghdr)
            .build()
            .user_data(self.send_user_data | slot_idx as u64);
        // One SQE through the shared ring (`Ring::push`: false = SQ
        // full); the slot goes back on the free list and the send is
        // refused, exactly like the SQ-full refusal this replaces.
        if !self.ring.push(entry) {
            self.tx_free.push(slot_idx as u32);
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "submission queue full",
            ));
        }
        self.tx_pending += 1;
        self.tx_unsent += 1;
        Ok(())
    }

    pub fn received_packets(&self) -> usize {
        self.received
    }

    /// The receive fill in BYTES: datagrams that arrived and are
    /// unserved (`ready`), PLUS the buffers the kernel has claimed
    /// from the provided-buffer ring but whose CQEs have not landed
    /// yet -- datagrams in flight inside the kernel, exactly the part
    /// a plain socket's FIONREAD cannot see. The claim count comes
    /// from the buf_ring itself: the kernel advances the ring's tail
    /// (the `resv` field, exposed by `BufRingEntry::tail`) as it
    /// takes buffers; the gap between our published tail and the
    /// kernel's is its outstanding borrow, valued at the full buffer
    /// length (the real datagrams may be smaller; an overestimate
    /// sheds a little early, which is the safe side). This is the
    /// N24 overload signal: the receiver measures its own queue,
    /// including the part still inside the kernel.
    pub fn recv_queue_bytes(&self) -> usize {
        let ready: usize = self.ready.iter().map(|(_, _, len, _)| *len).sum();
        self.counters
            .depth_at_round_start
            .store(self.ready.len() as u64, Ordering::Relaxed);
        ready + self.occupancy_buffers() * self.buf_len
    }

    /// Buffers currently unavailable to the kernel: reaped into
    /// `ready` (awaiting serve) plus dropped owned receives
    /// awaiting republication. This is the occupancy numerator for
    /// the LIMIT permille. (The kernel-side ring tail is
    /// userspace-written only -- it never advances on claim, so
    /// `kernel_tail - our_tail` reads 0 forever; occupancy must be
    /// counted from the userspace side, as here. Session-held
    /// owned receives are the one uncounted term -- zero at the
    /// poll-start measure points the LIMIT reads.)
    fn occupancy_buffers(&self) -> usize {
        self.ready.len()
            + self.recycle.len()
            + match self.drop_queue.try_lock() {
                Ok(q) => q.len(),
                Err(_) => {
                    self.dropq_len_missed.set(self.dropq_len_missed.get() + 1);
                    0
                }
            }
    }

    /// Ring occupancy in permille of `rx_buffers` (the LIMIT
    /// watermarks' signal; see the trait doc).
    pub fn recv_fill_permille(&self) -> u32 {
        let occ = self.occupancy_buffers();
        self.counters
            .claimed_at_round_start
            .store(occ as u64, Ordering::Relaxed);
        ((occ * 1000) / self.rx_buffers).min(1000) as u32
    }
}

impl Drop for BatchIoUring {
    fn drop(&mut self) {
        // Stop the multishot receive and any in-flight TX SQEs before the
        // arena, recv_msghdr, or TX slots go away.
        let mut cancel_expected = 0usize;
        let mut rx_done = matches!(self.multishot_state, MultishotState::Idle);
        if !rx_done {
            let rx_cancel = io_uring::opcode::AsyncCancel2::new(
                io_uring::types::CancelBuilder::user_data(self.recv_user_data),
            )
            .build()
            .user_data(self.rx_cancel_user_data);
            if self.ring.push(rx_cancel) {
                cancel_expected += 1;
            }
        }
        if self.tx_pending > 0 {
            let tx_cancel = io_uring::opcode::AsyncCancel2::new(
                io_uring::types::CancelBuilder::fd(self.fd).all(),
            )
            .build()
            .user_data(self.tx_cancel_user_data);
            if self.ring.push(tx_cancel) {
                cancel_expected += 1;
            }
        }
        if cancel_expected > 0 {
            let _ = self.ring.submit_at(enters::SHUTDOWN_SUBMIT);
        }

        // Reap CQEs until our own RX/TX/cancel CQEs complete or the
        // wall-clock deadline expires. Foreign completions on a shared ring
        // are parked back into their domain inboxes and do NOT eat into
        // our cancel budget.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
        let mut cancels_seen = 0usize;
        let mut cqes = std::mem::take(&mut self.cqe_scratch);
        while !(rx_done && self.tx_pending == 0 && cancels_seen >= cancel_expected) {
            cqes.clear();
            self.ring.with(|io| {
                let mut cq = io.completion();
                for cqe in &mut cq {
                    cqes.push((cqe.user_data(), cqe.result(), cqe.flags()));
                }
            });
            if cqes.is_empty() {
                let now = std::time::Instant::now();
                if now >= deadline {
                    break;
                }
                let remaining_us = deadline
                    .saturating_duration_since(now)
                    .as_micros()
                    .clamp(1, 20_000) as u64;
                let _ = self.ring.wait(1, remaining_us);
                continue;
            }
            for &(ud, result, flags) in &cqes {
                if ud == self.rx_cancel_user_data || ud == self.tx_cancel_user_data {
                    cancels_seen += 1;
                } else if ud & !0xFFFF == self.send_user_data {
                    self.tx_pending = self.tx_pending.saturating_sub(1);
                } else if ud == self.recv_user_data {
                    if !io_uring::cqueue::more(flags) {
                        rx_done = true;
                    }
                } else {
                    self.ring.park(ud, result);
                }
            }
        }
        self.cqe_scratch = cqes;

        if rx_done {
            let _ = self
                .ring
                .with(|io| io.submitter().unregister_buf_ring(self.bgid));
            // SAFETY: RX is stopped and the buf ring is unregistered, so the
            // kernel no longer references the arena or recv msghdr buffers.
            unsafe {
                std::mem::ManuallyDrop::drop(&mut self.recv_msghdr);
                std::mem::ManuallyDrop::drop(&mut self.recv_iov);
                std::mem::ManuallyDrop::drop(&mut self.recv_name);
                std::mem::ManuallyDrop::drop(&mut self.arena);
            }
        }
        if self.tx_pending == 0 {
            // SAFETY: no TX SQEs remain in flight, so the kernel no longer
            // references any TxSlot pointers.
            unsafe {
                std::mem::ManuallyDrop::drop(&mut self.tx);
            }
        }
        if rx_done && self.tx_pending == 0 {
            // All SQEs referencing `fd` have completed, so the dup can close
            // now; io_uring's Fd has no Drop of its own. The std socket still
            // owns and closes its own fd.
            unsafe { libc::close(self.fd.0) };
        }
    }
}

impl super::Bearer for BatchIoUring {
    type Peer = SocketAddr;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        BatchIoUring::send(self, bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        BatchIoUring::send_batch(self, batch)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> io::Result<usize> {
        BatchIoUring::send_gathers(self, peer, &[(header, body)])
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        BatchIoUring::send_gathers(self, peer, items)
    }

    fn submit_tx(&mut self) -> io::Result<()> {
        BatchIoUring::submit_tx(self)
    }

    fn deferred_submit(&mut self, on: bool) {
        self.defer_submit = on;
    }

    fn arm_receive_on_owner(&mut self) -> io::Result<()> {
        BatchIoUring::arm_receive_on_owner(self)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        BatchIoUring::poll_recv(self, buf)
    }

    fn poll_recv_owned(
        &mut self,
    ) -> io::Result<Option<(crate::bearer::OwnedRecv, Self::Peer)>> {
        BatchIoUring::poll_recv_owned(self)
    }

    fn recycle_owned(&mut self, h: crate::bearer::OwnedRecv) {
        self.recycle.push_back(h.into_buf());
    }

    fn frame_recycle_queue(&self) -> Option<crate::bearer::RecycleQueue> {
        Some(Arc::clone(&self.drop_queue))
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            max_packet: BatchIoUring::max_packet(self),
            path_mtu: self.path_mtu,
            multi_iovec_gso_seg_max: Some(MULTI_IOVEC_GSO_SEG_MAX),
            zero_copy_recv: true,
        }
    }

    fn sent_packets(&self) -> usize { self.sent_packets() }

    fn received_packets(&self) -> usize { self.received_packets() }

    fn recv_queue_bytes(&self) -> usize { BatchIoUring::recv_queue_bytes(self) }

    fn recv_fill_permille(&self) -> u32 { BatchIoUring::recv_fill_permille(self) }

    fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        BatchIoUring::wait_for_completion(self, cap_us)
    }

    fn reap_foreign(&mut self) -> io::Result<()> {
        BatchIoUring::reap_foreign(self)
    }

    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        Some(BatchIoUring::shared_ring(self))
    }

    fn metrics(&self) -> [u64; 6] {
        self.counters.snapshot()
    }

    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        BatchIoUring::tx_failed(self)
    }

    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        BatchIoUring::ring_buffers(self)
    }

    fn rx_errors(&self) -> (u64, i32) {
        BatchIoUring::rx_errors(self)
    }

    fn rearm_failures(&self) -> (u64, i32) {
        BatchIoUring::rearm_failures(self)
    }

    fn recycle_lock_missed(&self) -> u64 {
        BatchIoUring::recycle_lock_missed(self)
    }

    fn take_mismatch(&self) -> u64 {
        BatchIoUring::take_mismatch(self)
    }

    fn slot_rejections(&self) -> (u64, u64, u64) {
        (self.slots.double_returns, self.slots.unposted_completions, self.take_mismatch)
    }
}

/// `struct ifreq` for the SIOCGIFMTU query (see the constants above
/// for why it is defined here): the interface name, then the union
/// whose `ifr_mtu` member the kernel writes the MTU into.
#[repr(C)]
struct IfReq {
    name: [libc::c_char; IFNAMSIZ],
    mtu: libc::c_int,
}

/// The path MTU `bind_for_path` reports for a socket bound to
/// `local` (REVIEW.md R1 step 3; D1, a frame never exceeds the path
/// MTU):
///
/// - IPv4 loopback (127.0.0.0/8) and IPv6 `::1`: 65536 (the loopback
///   MTU, `config::PATH_MTU_DEFAULT`).
/// - A specific unicast address: the MTU of the interface holding
///   that address, via getifaddrs + SIOCGIFMTU on the interface's
///   name. If the interface cannot be found or queried -- or its
///   MTU is one the session cannot mean (outside 1280..=65536, the
///   range `Session::set_path_mtu` enforces) -- the unspecified rule
///   below applies.
/// - An unspecified address (`0.0.0.0`, `::`): the `SNODE_MTU`
///   environment variable when set (parsed as u32; values outside
///   1280..=65536 are a bind error naming the variable), else 1500.
///   A server bound to all interfaces has no single MTU; on a
///   storage fabric it is configured, not guessed.
fn discover_path_mtu(local: &SocketAddr) -> io::Result<u32> {
    match local.ip() {
        IpAddr::V4(v4) if v4.is_loopback() => Ok(crate::config::PATH_MTU_DEFAULT),
        IpAddr::V6(v6) if v6.is_loopback() => Ok(crate::config::PATH_MTU_DEFAULT),
        ip if ip.is_unspecified() => configured_mtu(),
        ip => match interface_mtu(&ip) {
            Some(mtu) if (1280..=65536).contains(&mtu) => Ok(mtu),
            _ => configured_mtu(),
        },
    }
}

/// The unspecified rule: `SNODE_MTU` when the environment configures
/// it, else the 1500 default.
fn configured_mtu() -> io::Result<u32> {
    match std::env::var("SNODE_MTU") {
        Ok(s) => {
            let mtu: u32 = s.trim().parse().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("SNODE_MTU={s:?} is not a number (1280..=65536)"),
                )
            })?;
            if !(1280..=65536).contains(&mtu) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("SNODE_MTU={mtu} outside the valid range 1280..=65536"),
                ));
            }
            Ok(mtu)
        }
        Err(std::env::VarError::NotPresent) => Ok(1500),
        Err(e) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("SNODE_MTU unreadable: {e}"),
        )),
    }
}

/// The MTU of the interface holding `ip`: getifaddrs to find the
/// interface whose address matches, then SIOCGIFMTU on its name.
/// None when the address belongs to no interface, the name does not
/// fit IFNAMSIZ, or the query fails -- the caller falls through to
/// the unspecified rule.
fn interface_mtu(ip: &IpAddr) -> Option<u32> {
    let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: the list is written by getifaddrs and released by
    // freeifaddrs before every return below.
    if unsafe { libc::getifaddrs(&mut list) } != 0 {
        return None;
    }
    let mut name: Option<Vec<u8>> = None;
    let mut cur = list;
    while !cur.is_null() {
        // SAFETY: each entry is owned by the getifaddrs list.
        let ifa = unsafe { &*cur };
        if !ifa.ifa_addr.is_null() {
            let family = unsafe { *(ifa.ifa_addr as *const libc::sockaddr) }.sa_family;
            let matches = match (family as libc::c_int, ip) {
                (libc::AF_INET, IpAddr::V4(v4)) => {
                    let sin = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in) };
                    sin.sin_addr.s_addr == u32::from_ne_bytes(v4.octets())
                }
                (libc::AF_INET6, IpAddr::V6(v6)) => {
                    let sin6 = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in6) };
                    sin6.sin6_addr.s6_addr == v6.octets()
                }
                _ => false,
            };
            if matches {
                // SAFETY: ifa_name is a NUL-terminated string owned
                // by the list.
                let cname = unsafe { std::ffi::CStr::from_ptr(ifa.ifa_name) };
                name = Some(cname.to_bytes().to_vec());
                break;
            }
        }
        cur = ifa.ifa_next;
    }
    // SAFETY: the list came from getifaddrs above.
    unsafe { libc::freeifaddrs(list) };
    let name = name?;
    if name.is_empty() || name.len() >= IFNAMSIZ {
        return None;
    }
    let mut req = IfReq {
        name: [0; IFNAMSIZ],
        mtu: 0,
    };
    for (i, b) in name.iter().enumerate() {
        req.name[i] = *b as libc::c_char;
    }
    // SAFETY: a scratch descriptor for the netdev query (any socket
    // serves the ioctl), closed when `sock` drops; `ioctl` reads
    // and writes only `req`.
    let sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).ok()?;
    let rc = unsafe {
        libc::ioctl(sock.as_raw_fd(), SIOCGIFMTU, &mut req as *mut IfReq as *mut libc::c_void)
    };
    if rc != 0 || req.mtu <= 0 {
        return None;
    }
    Some(req.mtu as u32)
}

/// The route's path MTU to `peer`: a temporary UDP socket CONNECTED
/// to the peer, then `getsockopt(IP_MTU)` (IPv6: `IPV6_MTU`) -- the
/// kernel answers the route's (or the cached path's) MTU, which for
/// a client is better than its own interface's. BEST EFFORT: a peer
/// reached through a smaller MTU than the local interface (a
/// tunnel, a smaller link downstream) is not known until a send
/// fails with `EMSGSIZE`; on a `bind_for_path` socket that refusal
/// surfaces in the bearer's completion accounting (`tx_failed`), on
/// a default socket it is IP fragments, per the socket's
/// IP_MTU_DISCOVER setting. Note the kernel's IPv4 answer is capped
/// at IP_MAX_MTU (65535) no matter the route: loopback comes back
/// 65535, one byte under the device's 65536 (`ipv4_mtu()` in
/// net/ipv4/route.c).
pub fn path_mtu_to(peer: SocketAddr) -> io::Result<u32> {
    let bind_ip = match peer {
        SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    };
    let socket = UdpSocket::bind(SocketAddr::new(bind_ip, 0))?;
    socket.connect(peer)?;
    let (level, opt) = match peer {
        SocketAddr::V4(_) => (libc::IPPROTO_IP, libc::IP_MTU),
        SocketAddr::V6(_) => (libc::IPPROTO_IPV6, libc::IPV6_MTU),
    };
    let mut mtu: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: a plain int-option getsockopt on the socket's fd.
    let rc = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            level,
            opt,
            &mut mtu as *mut libc::c_int as *mut libc::c_void,
            &mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if mtu <= 0 {
        return Err(io::Error::other(format!(
            "the route to {peer} reports no usable MTU ({mtu})"
        )));
    }
    Ok(mtu as u32)
}

/// Turn path MTU discovery ON for the bearer's socket
/// (`bind_for_path` only): a datagram larger than the path MTU is
/// refused with `EMSGSIZE` instead of being IP-fragmented (D1).
/// The refusal surfaces as a negative SendMsg CQE result -- the SQE
/// is queued fine, the kernel rejects it at completion time -- so it
/// lands in the EXISTING refusal accounting (`tx_failed` climbs,
/// `tx_failed_errno` = EMSGSIZE, `tx_failed_total`/`tx_failed_run`
/// name the datagram): no send-site check and no new counter,
/// because io_uring never reports a sendmsg failure at submit time.
fn enable_pmtudisc(socket: &UdpSocket, local: &SocketAddr) -> io::Result<()> {
    let (level, opt, on) = match local.ip() {
        IpAddr::V4(_) => (
            libc::IPPROTO_IP,
            libc::IP_MTU_DISCOVER,
            libc::IP_PMTUDISC_DO,
        ),
        IpAddr::V6(_) => (
            libc::IPPROTO_IPV6,
            libc::IPV6_MTU_DISCOVER,
            libc::IPV6_PMTUDISC_DO,
        ),
    };
    // SAFETY: a plain int-option setsockopt on the socket's fd.
    let rc = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            opt,
            &on as *const libc::c_int as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Build the kernel address image for one destination.
fn sockaddr_storage_of(peer: &SocketAddr) -> libc::sockaddr_storage {
    let mut name: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    match peer {
        SocketAddr::V4(v4) => {
            let sin = libc::sockaddr_in {
                sin_family: libc::AF_INET as u16,
                sin_port: v4.port().to_be(),
                sin_addr: libc::in_addr {
                    s_addr: u32::from_ne_bytes(v4.ip().octets()),
                },
                sin_zero: [0; 8],
            };
            // SAFETY: sockaddr_storage is the biggest member and
            // sockaddr_in fits inside it; this is the POSIX pattern.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    &sin as *const libc::sockaddr_in as *const u8,
                    &mut name as *mut libc::sockaddr_storage as *mut u8,
                    std::mem::size_of::<libc::sockaddr_in>(),
                );
            }
        }
        SocketAddr::V6(v6) => {
            let sin6 = libc::sockaddr_in6 {
                sin6_family: libc::AF_INET6 as u16,
                sin6_port: v6.port().to_be(),
                sin6_flowinfo: v6.flowinfo().to_be(),
                sin6_addr: libc::in6_addr {
                    s6_addr: v6.ip().octets(),
                },
                sin6_scope_id: v6.scope_id(),
            };
            unsafe {
                std::ptr::copy_nonoverlapping(
                    &sin6 as *const libc::sockaddr_in6 as *const u8,
                    &mut name as *mut libc::sockaddr_storage as *mut u8,
                    std::mem::size_of::<libc::sockaddr_in6>(),
                );
            }
        }
    }
    name
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bearer::Bearer;

    #[test]
    fn retry_on_enomem_succeeds_within_the_ladder() {
        // The production ladder sleeps real ms (REVIEW.md R18);
        // the test passes zeros so no wall-clock time is spent.
        let delays = [0u64; 4];
        let mut calls = 0usize;
        let got = retry_on_enomem(&delays, || {
            calls += 1;
            if calls < 3 {
                Err(io::Error::from(io::ErrorKind::OutOfMemory))
            } else {
                Ok(calls)
            }
        })
        .unwrap();
        assert_eq!(got, 3);
        assert_eq!(calls, 3);
    }

    #[test]
    fn retry_on_enomem_returns_the_error_after_the_ladder() {
        // One attempt per delay entry, plus the first: a bind still
        // out of memory past the ladder returns the error AS-IS --
        // the ladder is the bound, never an endless loop.
        let delays = [0u64; 3];
        let mut calls = 0usize;
        let err = retry_on_enomem(&delays, || -> io::Result<usize> {
            calls += 1;
            Err(io::Error::from(io::ErrorKind::OutOfMemory))
        })
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::OutOfMemory);
        assert_eq!(calls, delays.len() + 1);
    }

    #[test]
    fn retry_on_enomem_returns_other_errors_at_once() {
        // Only ErrorKind::OutOfMemory is transient: any other kind
        // returns after the FIRST failure, with no second setup
        // call -- a real defect is never retried.
        let delays = [0u64; 4];
        let mut calls = 0usize;
        let err = retry_on_enomem(&delays, || -> io::Result<usize> {
            calls += 1;
            Err(io::Error::from(io::ErrorKind::AddrInUse))
        })
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
        assert_eq!(calls, 1);
    }

    /// Foreign completions on the shared ring are parked for their
    /// owner, never dropped, and leave every bearer counter and slot
    /// untouched: a device-domain CQE reaches the device inbox
    /// exactly once, an untagged CQE is readable from the catch-all,
    /// and nothing moves on the bearer's own domains.
    /// One loopback round trip pays a bounded, exact number of
    /// enters per site (the census contract): bind performs NO ring
    /// enter -- the RX multishot arms ONCE on the owning thread,
    /// with one submit-only enter at the arm site: the lane arms at
    /// the hand-off (`arm_receive_on_owner`); a bare bearer's first
    /// poll_recv covers it (a bind-time arm would pin the request's
    /// task work to the CALLING thread, waking it for every
    /// datagram forever). The batch send submits exactly once when
    /// no deferred window is open, each blocking wait is exactly
    /// one submit-and-wait enter, and the drain reaps empty at most
    /// once per empty poll_recv. The async half (when the RX CQE
    /// lands relative to the first reap) is kernel-timed, so the
    /// drain's empty-reap count is PINNED ONLY IN BOUND (<= waits);
    /// the deterministic sites are exact.
    #[test]
    fn loopback_round_trip_enters_are_pinned_per_site() {
        let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
        let ring = bearer.shared_ring();
        let peer = bearer.local_addr();

        // Bind performs NO ring enter at any site: the RX multishot
        // arms ONCE on the owning thread -- the lane arms at the
        // hand-off, a bare bearer's first poll_recv covers it
        // (whoever submits a request owns its task work; a bind-time
        // arm would wake the CALLING thread for every datagram
        // forever). The arm's single enter is asserted after the
        // round trip.
        let before = ring.enters_snapshot();
        assert_eq!(
            before.total_enters(),
            0,
            "bind enters nothing: the arm belongs to the owning thread"
        );

        // One loopback datagram: batched send (no deferred window
        // open -> exactly one submit enter), then blocking waits
        // (each exactly one submit-and-wait enter).
        let payload = [7u8; 64];
        assert_eq!(
            bearer.send_batch(&[(peer, &payload)]).unwrap(),
            1,
            "one datagram in, one datagram accepted"
        );
        const WAITS: usize = 2;
        for _ in 0..WAITS {
            bearer.wait_for_completion(10_000).unwrap();
        }

        // Drain until the datagram is served, then run dry. Extra
        // waits only when a poll came back empty (the async RX CQE
        // had not landed yet); each counts at the wait site.
        let mut buf = vec![0u8; 4096];
        let mut got = 0usize;
        let mut extra_waits = 0usize;
        while got == 0 {
            match bearer.poll_recv(&mut buf).unwrap() {
                Some((n, _)) => {
                    assert_eq!(n, 64);
                    got += 1;
                }
                None => {
                    bearer.wait_for_completion(10_000).unwrap();
                    extra_waits += 1;
                }
            }
        }
        // Run dry: this poll MUST come back None (one datagram was
        // sent) -- its empty reap is the drain's flush enter.
        assert!(bearer.poll_recv(&mut buf).unwrap().is_none());

        let after = ring.enters_snapshot();
        let send = after.sites[enters::SEND_BATCH];
        assert_eq!(
            send.submit_only - before.sites[enters::SEND_BATCH].submit_only,
            1,
            "the batch send submits exactly once"
        );
        let wait = after.sites[enters::BEARER_WAIT];
        assert_eq!(
            wait.both - before.sites[enters::BEARER_WAIT].both,
            (WAITS + extra_waits) as u64,
            "every blocking wait is exactly one submit-and-wait enter"
        );
        assert_eq!(wait.wait, 0, "no pure-wait enter exists on this path");
        let reap = after.sites[enters::REAP_FLUSH];
        let reap_enters = reap.submit_only - before.sites[enters::REAP_FLUSH].submit_only;
        assert!(
            reap_enters <= 1 + extra_waits as u64,
            "the drain reaps empty once per empty poll_recv at most: {reap_enters}"
        );
        if !ring.has_taskrun_flag() {
            assert!(
                reap_enters >= 1,
                "without TASKRUN_FLAG the empty poll_recv must flush once: {reap_enters}"
            );
        }
        // The multishot armed EXACTLY ONCE, on this thread (the
        // owner): one submit-only enter at the arm site -- this
        // bearer's first poll_recv did it, before any reap or wait
        // of the drain.
        let arm = after.sites[enters::ARM_MULTISHOT];
        assert_eq!(arm, laneio::enters::SiteSnapshot {
            submit_only: 1,
            wait: 0,
            both: 0,
        });
        // No datagram went out through an unbatched path; no lane
        // round or device boundary exists on this ring here.
        assert_eq!(after.sites[enters::LANE_ROUND_SUBMIT].total(), 0);
        assert_eq!(after.sites[enters::DEVICE_SUBMIT].total(), 0);
        // CQEs harvested: the TX completion plus the RX completion.
        assert!(
            after.cqes >= 2,
            "the round trip harvests at least TX+RX CQEs: {}",
            after.cqes
        );
    }

    #[test]
    fn foreign_completions_are_parked_not_dropped() {
        let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
        let ring = bearer.shared_ring();
        let (before_sent, before_received) = (bearer.sent, bearer.received);
        let before_tx_pending = bearer.tx_pending;
        let before_metrics = bearer.metrics();

        // One completion in the device domain, one untagged odd
        // value: neither names the multishot receive nor a TX slot,
        // so today's reap would have dropped both.
        let device_ud = laneio::tag(laneio::DOMAIN_DEVICE) | 7;
        let odd_ud: u64 = 0x0000_DEAD_C0DE_0001;
        assert!(ring.push(io_uring::opcode::Nop::new().build().user_data(device_ud)));
        assert!(ring.push(io_uring::opcode::Nop::new().build().user_data(odd_ud)));
        assert_eq!(ring.submit().unwrap(), 2);

        // The bearer's reap drives the classification.
        bearer.reap().unwrap();

        // The device-domain completion reached its owner's inbox,
        // exactly once (the take drained it; nothing left parked).
        let mut device: Vec<(u64, i32)> = Vec::new();
        ring.take(laneio::DOMAIN_DEVICE, &mut device);
        assert_eq!(device, [(device_ud, 0)]);
        assert!(!ring.pending(laneio::DOMAIN_DEVICE));

        // The untagged one sits in the catch-all: readable, not
        // dropped.
        let mut stray: Vec<(u64, i32)> = Vec::new();
        ring.take_unrouted(&mut stray);
        assert_eq!(stray, [(odd_ud, 0)]);

        // The bearer saw nothing of it: no counter moved, no TX slot
        // was touched, nothing was served or counted as a CQE.
        assert_eq!(bearer.sent, before_sent);
        assert_eq!(bearer.received, before_received);
        assert_eq!(bearer.tx_pending, before_tx_pending);
        assert_eq!(bearer.metrics(), before_metrics);

        // Nothing is left parked anywhere (the bearer's own domains
        // included) and the SQ is drained.
        assert!(!ring.pending(laneio::DOMAIN_NETWORK));
        assert!(!ring.has_pending());
    }

    /// The ring serves both domains: with the default limits the SQ
    /// carries the device reserve + the TX slots (+16 margin) and the
    /// CQ carries every completion both domains can have outstanding
    /// at once.
    #[test]
    fn shared_ring_sizing_reserves_the_device_domain() {
        assert_eq!(DEVICE_RING_RESERVE, 1024);
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
        let (sq, cq) = bearer.ring_sizes();
        assert!(
            sq >= DEVICE_RING_RESERVE + DEFAULT_TX_SLOTS as u32 + 16,
            "SQ entries {sq} must carry the device reserve + TX slots + 16"
        );
        assert!(
            cq >= DEFAULT_RX_BUFFERS as u32
                + DEFAULT_TX_SLOTS as u32
                + DEVICE_RING_RESERVE
                + 64,
            "CQ entries {cq} must carry rx + tx + the device reserve + 64"
        );
    }

    /// `lane_budget` for the default limits (256 rx / 64 tx): the SQ
    /// and CQ are exactly the summed demands + the margins -- the
    /// model's `sized` arithmetic, code-side.
    #[test]
    fn lane_budget_default_sums_demands_and_margins() {
        let device = laneio::Demand {
            sq: DEVICE_RING_RESERVE,
            cq: DEVICE_RING_RESERVE,
        };
        let b = lane_budget(DEFAULT_RX_BUFFERS as u32, DEFAULT_TX_SLOTS as u32, device);
        assert_eq!(DEFAULT_RX_BUFFERS, 256);
        assert_eq!(DEFAULT_TX_SLOTS, 64);
        // SQ = 1 multishot arm + tx_slots + device + 16.
        assert_eq!(b.sq(), 1 + 64 + 1024 + 16);
        assert_eq!(b.sq(), 1105);
        // CQ = rx_buffers + tx_slots + device + 64.
        assert_eq!(b.cq(), 256 + 64 + 1024 + 64);
        assert_eq!(b.cq(), 1408);
        assert!(b.check().is_ok());
        assert_eq!(b.network(), laneio::Demand { sq: 65, cq: 320 });
    }

    /// `lane_budget` for the 400G profile (1024 rx): the CQ scales
    /// with the receive buffers, the SQ with the TX slots.
    #[test]
    fn lane_budget_400g_sums_demands_and_margins() {
        let device = laneio::Demand {
            sq: DEVICE_RING_RESERVE,
            cq: DEVICE_RING_RESERVE,
        };
        let b = lane_budget(1024, 64, device);
        assert_eq!(b.sq(), 1 + 64 + 1024 + 16);
        assert_eq!(b.cq(), 1024 + 64 + 1024 + 64);
        assert_eq!(b.cq(), 2176);
        assert!(b.check().is_ok());
    }

    /// `bind_with_sizing` builds the ring FROM the budget: the
    /// bearer's recorded sizes and the ring's own read-back are the
    /// budget's numbers, and the network's reserve is discoverable
    /// (the fair-share cap's input).
    #[test]
    fn bind_with_sizing_builds_the_ring_from_the_budget() {
        let device = laneio::Demand {
            sq: DEVICE_RING_RESERVE,
            cq: DEVICE_RING_RESERVE,
        };
        let b = lane_budget(256, 64, device);
        let bearer =
            BatchIoUring::bind_with_sizing("127.0.0.1:0".parse().unwrap(), 4096, 256, 64)
                .unwrap();
        assert_eq!(bearer.ring_sizes(), (b.sq(), b.cq()));
        assert_eq!(bearer.ring_sizes(), (1105, 1408));
        let ring = bearer.shared_ring();
        assert_eq!(ring.budget(), (b.sq(), b.cq()));
        assert_eq!(ring.network_sq_demand(), Some(65));
    }

    /// The model's `sized` premise, code-side: every profile's
    /// budget covers both domains' demands (`check` passes) and the
    /// SQ at least carries the network's own demand (1 + tx_slots)
    /// plus the device's reserve (`DEVICE_RING_RESERVE`, pinned to
    /// `diskio::device::lane_demand().sq` by snode's tie test).
    #[test]
    fn every_profile_budget_is_sized() {
        use crate::config::Profile;
        let device = laneio::Demand {
            sq: DEVICE_RING_RESERVE,
            cq: DEVICE_RING_RESERVE,
        };
        for profile in [Profile::Client, Profile::Edge, Profile::Storage100G, Profile::Storage400G] {
            let limits = profile.limits();
            let budget = lane_budget(
                limits.rx_buffers as u32,
                limits.tx_slots as u32,
                device,
            );
            assert!(
                budget.check().is_ok(),
                "{profile:?}: budget must be sized: {:?}",
                budget.check()
            );
            assert!(
                budget.sq() >= 1 + limits.tx_slots as u32 + DEVICE_RING_RESERVE,
                "{profile:?}: SQ {} must carry 1 + tx {} + device reserve",
                budget.sq(),
                limits.tx_slots
            );
            assert!(
                budget.cq() >= limits.rx_buffers as u32
                    + limits.tx_slots as u32
                    + DEVICE_RING_RESERVE,
                "{profile:?}: CQ {} must carry rx + tx + device reserve",
                budget.cq()
            );
        }
    }

    /// `bind_for_path` turns path MTU discovery ON for the socket
    /// (`IP_PMTUDISC_DO`, IPv6: `IPV6_PMTUDISC_DO`); the plain
    /// constructors leave the kernel default (`IP_PMTUDISC_WANT`, 1)
    /// alone. Read back with getsockopt(IP*_MTU_DISCOVER). With DO,
    /// a datagram larger than the path is refused (EMSGSIZE) instead
    /// of being IP-fragmented.
    #[test]
    fn bind_for_path_enables_pmtudisc_on_the_socket() {
        let read = |fd: std::os::unix::io::RawFd,
                    level: libc::c_int,
                    opt: libc::c_int|
         -> libc::c_int {
            let mut v: libc::c_int = 0;
            let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
            // SAFETY: a plain int-option getsockopt.
            let rc = unsafe {
                libc::getsockopt(fd, level, opt, &mut v as *mut _ as *mut libc::c_void, &mut len)
            };
            assert_eq!(rc, 0, "getsockopt: {}", io::Error::last_os_error());
            v
        };
        let (v4, mtu) =
            BatchIoUring::bind_for_path("127.0.0.1:0".parse().unwrap(), 256, 64, 1 << 20)
                .unwrap();
        assert_eq!(mtu, 65536);
        assert_eq!(
            read(v4.socket.as_raw_fd(), libc::IPPROTO_IP, libc::IP_MTU_DISCOVER),
            libc::IP_PMTUDISC_DO,
            "bind_for_path: PMTUDISC DO"
        );
        let (v6, mtu) =
            BatchIoUring::bind_for_path("[::1]:0".parse().unwrap(), 256, 64, 1 << 20).unwrap();
        assert_eq!(mtu, 65536);
        assert_eq!(
            read(
                v6.socket.as_raw_fd(),
                libc::IPPROTO_IPV6,
                libc::IPV6_MTU_DISCOVER
            ),
            libc::IPV6_PMTUDISC_DO,
            "bind_for_path v6: PMTUDISC DO"
        );
        // The plain constructors do not touch the option: on a fresh
        // UDP socket the kernel default is WANT (fragment with care).
        let plain = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
        assert_eq!(
            read(plain.socket.as_raw_fd(), libc::IPPROTO_IP, libc::IP_MTU_DISCOVER),
            libc::IP_PMTUDISC_WANT,
            "plain bind: the kernel default (WANT, 1)"
        );
    }

    /// R1 step 4f, the pure arithmetic of `rx_sizing_for_path`: the
    /// frame is the path's (`min(FRAME_BYTES_MAX, mtu - 92)`, the
    /// same arithmetic `LinkParams::from_mtu` does), the slot is the
    /// path datagram (`frame + 64`) rounded up to 4096, and the
    /// count is `max(requested, the window's frames, one unit's)`
    /// rounded up to the power of two the kernel's provided-buffer
    /// ring demands -- 17 frames at the loopback 64512, 118 at the
    /// jumbo 8908, 745 at the Ethernet 1408 (118 -> 128, 745 ->
    /// 1024). The three MTUs of
    /// `frame_size_follows_the_path_mtu`
    /// (`client/session/tests/frame_size.rs`). The window pins are
    /// R16's field shape: the bench's 64 x 64 KiB = 4 MiB of reply
    /// held as ring views asks 512 slots at the jumbo frame (the
    /// one-unit ask was 256) and rounds under the 256 floor on
    /// loopback; the server's 16 MiB assembly bound asks 2048 there
    /// and 512 on loopback; at MTU 1500 both land on the 4096 cap;
    /// a window UNDER the unit changes nothing (the unit term is
    /// the floor).
    #[test]
    fn rx_sizing_for_path_sizes_a_unit_at_the_frame_size() {
        // The slot: 64512 + 64 rounds to 64 KiB (today's loopback
        // shape, unchanged); 8908 + 64 = 8972 -> 3 pages; 1408 + 64
        // = 1472 -> 1 page.
        let unit = 1usize << 20; // UNIT_BYTES: the window's floor
        assert_eq!(rx_sizing_for_path(65536, 64, unit), (64, 65536));
        assert_eq!(rx_sizing_for_path(9000, 64, unit), (128, 12288));
        assert_eq!(rx_sizing_for_path(1500, 64, unit), (1024, 4096));

        // The count: the requested value is the floor -- a request
        // already at or above the window's rounded frame count
        // stands (the Client 64 on the loopback, the Storage400G
        // 1024), one below it rises to the unit (745 frames at MTU
        // 1500 round to 1024 buffers; 118 at 9000 round to 128).
        // Whatever the ask, one unit fits.
        assert_eq!(rx_sizing_for_path(1500, 256, unit), (1024, 4096));
        assert_eq!(rx_sizing_for_path(1500, 1024, unit), (1024, 4096));
        assert_eq!(rx_sizing_for_path(9000, 256, unit), (256, 12288));
        assert_eq!(rx_sizing_for_path(65536, 256, unit), (256, 65536));

        // The frame cap: above 64 412 (65536 - 92) the 63 KiB
        // FRAME_BYTES_MAX binds, not the MTU -- the loopback numbers
        // above are the capped shape; and the smallest MTU the range
        // allows (1280, `Session::set_path_mtu`) still fits a unit
        // under the 4096 hard cap (ceil(1 MiB / 1188) = 883 frames
        // -> 1024 buffers).
        assert_eq!(rx_sizing_for_path(1280, 16, unit), (1024, 4096));

        // The window above the unit (R16): a 4 MiB window (the
        // bench's depth 64 x 64 KiB) needs its 471 jumbo frames
        // -> 512 buffers; the server's 16 MiB assembly bound needs
        // 1883 jumbo frames -> 2048 buffers and 261 loopback frames
        // -> 512; at MTU 1500 either window lands on the 4096 cap.
        assert_eq!(rx_sizing_for_path(9000, 256, 4 << 20), (512, 12288));
        assert_eq!(rx_sizing_for_path(65536, 256, 4 << 20), (256, 65536));
        assert_eq!(rx_sizing_for_path(1500, 256, 4 << 20), (4096, 4096));
        assert_eq!(rx_sizing_for_path(9000, 256, 16 << 20), (2048, 12288));
        assert_eq!(rx_sizing_for_path(65536, 256, 16 << 20), (512, 65536));
        assert_eq!(rx_sizing_for_path(1500, 256, 16 << 20), (4096, 4096));
        assert_eq!(rx_sizing_for_path(1500, 64, 1 << 10), (1024, 4096));
    }

    struct DropOwner {
        data: Vec<u8>,
        drops: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }
    impl AsRef<[u8]> for DropOwner {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }
    impl Drop for DropOwner {
        fn drop(&mut self) {
            use std::sync::atomic::Ordering;
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A multi-piece gather send holds every piece's `Bytes` in its
    /// TX slot until the send's CQE: the drop-counting owners drop
    /// EXACTLY once -- only at the reap, never at the caller's own
    /// drops -- and the datagrams that reach the wire are read from
    /// the owners' own memory (the deferred-submit contract: the
    /// iovecs must not borrow anything the caller reuses).
    #[test]
    fn a_multi_piece_gather_reaps_with_its_bodies_released_once() {
        use std::sync::atomic::Ordering;

        let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
        let peer = bearer.local_addr();

        let drops1 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops2 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let body1 = bytes::Bytes::from_owner(DropOwner {
            data: vec![0xa1u8; 512],
            drops: std::sync::Arc::clone(&drops1),
        });
        let body2 = bytes::Bytes::from_owner(DropOwner {
            data: vec![0xb2u8; 512],
            drops: std::sync::Arc::clone(&drops2),
        });
        let header = [0u8; 32];

        // Deferred submit: the SQE only queues here; the payloads
        // must survive past the caller's moves until the CQE.
        bearer.deferred_submit(true);
        assert_eq!(
            bearer
                .send_gathers_gso(&peer, &[(&header, body1), (&header, body2)])
                .unwrap(),
            2,
            "both pieces accepted in one segmented send"
        );
        // The originals moved into the TX slot: nothing dropped yet.
        assert_eq!(drops1.load(Ordering::SeqCst), 0, "held for the CQE");
        assert_eq!(drops2.load(Ordering::SeqCst), 0, "held for the CQE");

        // Round boundary: the queued SQE leaves, the send completes,
        // the datagrams loop back (read from the owners' memory),
        // and the reap drops both owners exactly once.
        bearer.deferred_submit(false);
        bearer.submit_tx().unwrap();
        let mut buf = vec![0u8; 4096];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut got = Vec::new();
        while got.len() < 2 || drops1.load(Ordering::SeqCst) + drops2.load(Ordering::SeqCst) < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the send CQE never landed"
            );
            bearer.wait_for_completion(10_000).unwrap();
            if let Some((n, _)) = bearer.poll_recv(&mut buf).unwrap() {
                assert_eq!(n, 32 + 512, "one segmented piece per datagram");
                assert_eq!(&buf[..32], &[0u8; 32], "the gather header");
                let first = buf[32];
                assert!(
                    first == 0xa1 || first == 0xb2,
                    "the wire saw an owner's byte, got {first:#x}"
                );
                assert!(
                    buf[32..n].iter().all(|&b| b == first),
                    "one datagram = one owner's bytes, uniform"
                );
                got.push(first);
            }
        }
        assert_eq!(drops1.load(Ordering::SeqCst), 1, "released exactly once");
        assert_eq!(drops2.load(Ordering::SeqCst), 1, "released exactly once");
        assert_eq!(got.len(), 2, "both segmented datagrams arrived");
        assert!(
            got.contains(&0xa1) && got.contains(&0xb2),
            "each piece's own bytes reached the wire"
        );
    }

    #[test]
    fn send_gathers_packs_trailing_shorter_segment_in_one_gso_send() {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mut bearer = BatchIoUring::bind(addr, 4096).unwrap();
        let peer = bearer.local_addr();
        let header = [0u8; 32];
        let b1 = bytes::Bytes::from(vec![0x11u8; 512]);
        let b2 = bytes::Bytes::from(vec![0x22u8; 512]);
        let b3 = bytes::Bytes::from(vec![0x33u8; 100]);

        bearer.deferred_submit(true);
        assert_eq!(
            bearer
                .send_gathers(&peer, &[(&header, b1), (&header, b2), (&header, b3)])
                .unwrap(),
            3
        );
        assert_eq!(
            bearer.tx_pending, 1,
            "all 3 segments (full, full, short) should pack into one GSO sendmsg"
        );
        bearer.deferred_submit(false);
        bearer.submit_tx().unwrap();

        let mut buf = vec![0u8; 4096];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut got = Vec::new();
        while got.len() < 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "expected 3 datagrams, got {} (tx_failed={:?})",
                got.len(),
                bearer.tx_failed()
            );
            bearer.wait_for_completion(10_000).unwrap();
            while let Some((n, _)) = bearer.poll_recv(&mut buf).unwrap() {
                got.push((n, buf[32]));
                assert!(buf[32..n].iter().all(|&b| b == buf[32]));
            }
        }
        assert_eq!(bearer.tx_failed().0, 0, "kernel must accept trailing shorter segment");
        got.sort_by_key(|&(_, tag)| tag);
        assert_eq!(got, vec![(32 + 512, 0x11), (32 + 512, 0x22), (32 + 100, 0x33)]);
    }

    /// What ONE multi-iovec UDP_SEGMENT sendmsg takes, probed on the
    /// loopback: a raw `send_gathers_gso` of n equal pieces of
    /// `total_each` bytes, submitted, then the completion read
    /// (`tx_failed`: count, errno, total bytes, segments) and the
    /// pieces received back into 4096-byte buffers (count, sizes).
    /// Prints every result; the asserted cases pin the probed
    /// boundary this file's run bound documents.
    #[test]
    fn a_probe_the_kernel_takes_of_one_multi_iovec_gso_send() {
        use std::time::{Duration, Instant};

        fn probe(total_each: usize, n: usize) -> (io::Result<usize>, (u64, i32, usize, usize), Vec<usize>) {
            let mut bearer =
                BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
            let peer = bearer.local_addr();
            let header = [0u8; 64];
            let body = bytes::Bytes::from(vec![0x5au8; total_each - 64]);
            let items: Vec<(&[u8], bytes::Bytes)> =
                (0..n).map(|_| (&header[..], body.clone())).collect();
            let queued = bearer.send_gathers_gso(&peer, &items);
            bearer.submit_tx().unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut failed = (0u64, 0i32, 0usize, 0usize);
            let mut sizes: Vec<usize> = Vec::new();
            let mut buf = vec![0u8; 4096];
            while Instant::now() < deadline {
                bearer.wait_for_completion(100_000).unwrap();
                failed = bearer.tx_failed();
                while let Some((rx, _)) = bearer.poll_recv(&mut buf).unwrap() {
                    sizes.push(rx);
                }
                if failed.0 > 0 || sizes.len() >= n {
                    break;
                }
            }
            (queued, failed, sizes)
        }

        // (label, per-datagram total, piece count, bytes per run)
        let cases: &[(&str, usize, usize)] = &[
            ("64B+1408 x49 (the MTU-1500 64K reply, 72128B)", 1472, 49),
            ("64B+1408 x45 (66240B)", 1472, 45),
            ("64B+1408 x44 (64768B)", 1472, 44),
            ("64B+8444 x8 (the MTU-9000 64K reply, 68064B)", 8508, 8),
            ("64B+8444 x7 (59556B)", 8508, 7),
            ("64B+13038 x5 (65510B)", 13102, 5),
            ("64B+13037 x5 (65505B)", 13101, 5),
            ("64B+16320 x2 (32768B)", 16384, 2),
            ("64B+16320 x4 (65536B)", 16384, 4),
            ("64B+16384 x1 (16448B)", 16448, 1),
        ];
        for &(label, total_each, n) in cases {
            let (queued, failed, sizes) = probe(total_each, n);
            let uniform = sizes.iter().all(|&s| s == total_each);
            println!(
                "{label}: queued={queued:?} tx_failed={failed:?} rx={} datagrams \
                 sizes_uniform_at_{total_each}={uniform} first={:?}",
                sizes.len(),
                sizes.first()
            );
        }

        // The probed boundary, pinned (this kernel 6.18: the limit is
        // the UDP payload maximum -- the run's TOTAL bytes must stay
        // <= UDP_PAYLOAD_MAX; the segment cap of 16384 is separate):
        let (_, f49, _) = probe(1472, 49);
        assert_eq!(f49.0, 1, "49x1472=72128 refused at completion");
        assert_eq!(f49.1, libc::EMSGSIZE, "the refusal is EMSGSIZE");
        assert_eq!(f49.2, 72128, "the refused run's total bytes");
        assert_eq!(f49.3, 49, "the refused run's segment count");
        let (_, f8, _) = probe(8508, 8);
        assert_eq!(f8.0, 1, "8x8508=68064 refused at completion");
        assert_eq!(f8.1, libc::EMSGSIZE, "MTU-9000 64K run: EMSGSIZE");
        let (_, f45, _) = probe(1472, 45);
        assert_eq!(f45.0, 1, "45x1472=66240 refused at completion");
        let (q44, f44, s44) = probe(1472, 44);
        assert!(matches!(q44, Ok(44)), "44x1472=64768 queued");
        assert_eq!(f44.0, 0, "the 44-piece run was not refused");
        assert_eq!(s44.len(), 44, "all 44 datagrams looped back");
        assert!(s44.iter().all(|&s| s == 1472), "each 1472B, no coalescing");
        let (_, f10, _) = probe(13102, 5);
        assert_eq!(f10.0, 1, "5x13102=65510 > UDP_PAYLOAD_MAX refused");
        let (q05, f05, _) = probe(13101, 5);
        assert!(matches!(q05, Ok(5)), "5x13101=65505 queued");
        assert_eq!(f05.0, 0, "5x13101=65505 <= UDP_PAYLOAD_MAX not refused");
    }

    #[test]
    fn parse_sockaddr_ipv6_28_bytes() {
        // Linux sockaddr_in6 is 28 bytes (R40).
        let mut buf = [0u8; 28];
        buf[0..2].copy_from_slice(&(libc::AF_INET6 as u16).to_ne_bytes());
        buf[2..4].copy_from_slice(&4433u16.to_be_bytes());
        buf[4..8].copy_from_slice(&0x0102_0304u32.to_be_bytes());
        let ip = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
        buf[8..24].copy_from_slice(&ip.octets());
        buf[24..28].copy_from_slice(&7u32.to_ne_bytes());

        let parsed = parse_sockaddr(&buf).expect("28-byte AF_INET6 must parse");
        assert_eq!(
            parsed,
            SocketAddr::V6(SocketAddrV6::new(ip, 4433, 0x0102_0304, 7))
        );
        assert!(parse_sockaddr(&buf[..27]).is_none());
    }

    #[test]
    fn wait_for_completion_ignores_stale_tx_unsent_when_sq_empty() {
        use std::time::{Duration, Instant};

        let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
        let sink = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer = sink.local_addr().unwrap();
        bearer.arm_receive_on_owner().unwrap();
        bearer.coalesce_wait = true;

        let header = [0u8; 32];
        let body = bytes::Bytes::from(vec![0x5au8; 64]);
        for _ in 0..4 {
            assert_eq!(
                bearer
                    .send_gathers_gso(&peer, &[(&header, body.clone())])
                    .unwrap(),
                1
            );
        }
        assert_eq!(bearer.tx_unsent, 4);
        assert_eq!(bearer.shared_ring().sq_len(), 4);

        // Coalescing defers submit_tx; submitting directly on the shared ring
        // leaves tx_unsent stale while sq_len() is now 0.
        bearer.submit_tx().unwrap();
        assert_eq!(bearer.tx_unsent, 4);
        assert_eq!(bearer.shared_ring().sq_len(), 4);

        bearer.shared_ring().submit_at(enters::SUBMIT_TX).unwrap();
        assert_eq!(bearer.shared_ring().sq_len(), 0);
        assert_eq!(bearer.tx_unsent, 4);

        bearer.wait_for_completion(1_000).unwrap();
        assert_eq!(bearer.tx_unsent, 0);

        // Repeat with a longer cap to prove min_complete stayed at 1 instead of
        // waiting for 1 + stale tx_unsent (5 CQEs when only 4 TX CQEs exist).
        bearer.reap().unwrap();
        for _ in 0..4 {
            assert_eq!(
                bearer
                    .send_gathers_gso(&peer, &[(&header, body.clone())])
                    .unwrap(),
                1
            );
        }
        assert_eq!(bearer.tx_unsent, 4);
        bearer.shared_ring().submit_at(enters::SUBMIT_TX).unwrap();
        assert_eq!(bearer.shared_ring().sq_len(), 0);
        assert_eq!(bearer.tx_unsent, 4);

        let start = Instant::now();
        bearer.wait_for_completion(200_000).unwrap();
        assert!(
            start.elapsed() < Duration::from_millis(50),
            "wait_for_completion waited for stale tx_unsent: {:?}",
            start.elapsed()
        );
        assert_eq!(bearer.tx_unsent, 0);
    }

    #[test]
    fn multishot_state_transitions_preserve_queued_invariant() {
        let s = MultishotState::Idle;
        assert!(s.needs_arm());
        assert!(!s.is_queued());

        let s = s.on_push_ok();
        assert_eq!(s, MultishotState::QueuedInSq);
        assert!(s.needs_arm());
        assert!(s.is_queued());

        let s = s.on_submit_ok();
        assert_eq!(s, MultishotState::Armed);
        assert!(!s.needs_arm());
        assert!(!s.is_queued());

        let s = s.on_stopped();
        assert_eq!(s, MultishotState::Idle);
        assert!(s.needs_arm());
        assert!(!s.is_queued());
    }
}
