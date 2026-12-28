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

mod bind;
mod netlink;
mod rx;
mod stats;
mod tx;

pub use netlink::path_mtu_to;

use std::cell::Cell;
use std::collections::VecDeque;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, UdpSocket};
use std::sync::Arc;

use crate::bearer::Capabilities;
use laneio::enters;
use reactor_core::buf::{Buf, BufArena, SlotTable};
use tx::TxSlot;

/// Provided-buffer-ring slots (and buffers). Powers of two are not
/// required by the interface, 64 comfortably exceeds any burst the
/// socket buffer absorbs before the lane drains it.
/// Default receive-buffer count (`bind`), see
/// `Limits::rx_buffers` for the knob.
pub(super) const DEFAULT_RX_BUFFERS: usize = 256;
/// The largest UDP payload one datagram can carry over IPv4: 65 535
/// minus the 20-byte IP and 8-byte UDP headers. A larger datagram is
/// refused by the kernel at completion time (`EMSGSIZE`) and the
/// session can only see it as wire loss, so EVERY send path checks
/// against this before queueing. `max_packet` (the arena buffer
/// size) is larger than this: the ring's slots are 64 KiB, so a
/// datagram that fits the slot can still exceed the wire.
pub const UDP_PAYLOAD_MAX: usize = 65507;

/// The largest datagram total a MULTI-iovec GSO run may use (one
/// segmented sendmsg, two iovecs per segment: packed header + held
/// body `Bytes`).
pub const MULTI_IOVEC_GSO_SEG_MAX: usize = 16384;

/// The largest TOTAL bytes one segmented multi-iovec GSO send may
/// carry (the run's equal pieces summed).
pub const MULTI_IOVEC_GSO_RUN_MAX_BYTES: usize = 61_440;

/// The payload-limit refusal's marker payload.
#[derive(Debug, thiserror::Error)]
#[error("datagram of {0} bytes exceeds the UDP payload limit ({UDP_PAYLOAD_MAX})")]
struct UdpPayloadLimit(usize);

/// The one error an oversize datagram produces (`len > UDP_PAYLOAD_MAX`).
pub(super) fn udp_payload_limit_error(len: usize) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, UdpPayloadLimit(len))
}

/// True exactly when `e` is [`udp_payload_limit_error`]: the one
/// refusal that must never wedge the TX outbox.
pub(crate) fn is_udp_payload_limit_error(e: &io::Error) -> bool {
    e.get_ref()
        .is_some_and(|inner| inner.downcast_ref::<UdpPayloadLimit>().is_some())
}

/// The buffer group id standalone bearers register their ring under.
pub(super) const BGID: u16 = 1;
/// The io_uring user_data stamped on the multishot receive SQE (standalone rings).
pub(super) const RECV_USER_DATA: u64 = 0x5348_494E_4B53; // "SHINKS"
/// The user_data stamped on TX SQEs (SendMsg, standalone rings).
pub(super) const SEND_USER_DATA: u64 = 0x5348_494E_4B53_0000;
/// Standalone cancel `user_data` values.
pub(super) const RX_CANCEL_USER_DATA: u64 = 0xD1FF;
pub(super) const TX_CANCEL_USER_DATA: u64 = 0xD1FE;
/// `DOMAIN_NETWORK` bit layout for shared rings.
pub(super) const NET_RECV_BIT: u64 = 0x8000_0000;
pub(super) const NET_CANCEL_BIT: u64 = 0x4000_0000;
/// Minimum caller-owned shared ring dimensions accepted by `bind_on_ring*`.
pub(super) const MIN_SHARED_RING_SQ: u32 = 16;
pub(super) const MIN_SHARED_RING_CQ: u32 = 64;
/// IPPROTO_UDP (17) for the UDP_SEGMENT cmsg level.
pub(super) const IPPROTO_UDP: libc::c_int = 17;
/// UDP_SEGMENT (103): the cmsg value is the segment SIZE in bytes.
pub(super) const UDP_SEGMENT: libc::c_int = 103;
/// Fixed TX pool size default (`bind`).
pub(super) const DEFAULT_TX_SLOTS: usize = 64;
/// Iovecs per SendMsg.
pub(super) const TX_IOVS: usize = 1639;
/// SQ/CQ entries reserved on the lane's shared ring for the OTHER I/O domains.
pub const DEVICE_RING_RESERVE: u32 = 1024;

/// Parse a `sockaddr` blob (as carried in a RecvMsgOut name field)
/// into a SocketAddr. None for unknown families / short buffers.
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

/// State machine for the multishot `RecvMsgMulti` SQE on the lane ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MultishotState {
    Idle,
    QueuedInSq,
    Armed,
}

impl MultishotState {
    #[inline]
    pub(super) const fn needs_arm(self) -> bool {
        !matches!(self, Self::Armed)
    }

    #[inline]
    pub(super) const fn is_queued(self) -> bool {
        matches!(self, Self::QueuedInSq)
    }

    #[inline]
    pub(super) const fn on_push_ok(self) -> Self {
        let _ = self;
        Self::QueuedInSq
    }

    #[inline]
    pub(super) const fn on_submit_ok(self) -> Self {
        let _ = self;
        Self::Armed
    }

    #[inline]
    pub(super) const fn on_stopped(self) -> Self {
        let _ = self;
        Self::Idle
    }
}

pub struct BatchIoUring {
    pub(super) ring: Arc<laneio::Ring>,
    pub(super) bgid: u16,
    pub(super) recv_user_data: u64,
    pub(super) send_user_data: u64,
    pub(super) rx_cancel_user_data: u64,
    pub(super) tx_cancel_user_data: u64,
    pub(super) socket: UdpSocket,
    pub(super) fd: io_uring::types::Fd,
    pub(super) arena: std::mem::ManuallyDrop<BufArena>,
    pub(super) slots: SlotTable,
    pub(super) tail: u16,
    pub(super) ready: VecDeque<(Buf, usize, usize, SocketAddr)>,
    pub(super) recycle: VecDeque<reactor_core::buf::Buf>,
    pub(super) recycle_scratch: Vec<reactor_core::buf::Buf>,
    pub(super) drop_queue: crate::bearer::RecycleQueue,
    pub(super) recv_msghdr: std::mem::ManuallyDrop<Box<libc::msghdr>>,
    #[allow(dead_code)] // kernel writes peer address here per completion (read via RecvMsgOut)
    pub(super) recv_name: std::mem::ManuallyDrop<Box<libc::sockaddr_storage>>,
    #[allow(dead_code)] // pointed to by recv_msghdr; read by the kernel
    pub(super) recv_iov: std::mem::ManuallyDrop<Box<libc::iovec>>,
    pub(super) sent: usize,
    pub(super) received: usize,
    pub(super) max_packet: usize,
    pub(super) buf_len: usize,
    pub(super) path_mtu: u32,
    pub(super) rx_buffers: usize,
    pub(super) tx_slots: usize,
    pub(super) sq_entries: u32,
    pub(super) cq_entries: u32,
    pub(super) multishot_state: MultishotState,
    tx: std::mem::ManuallyDrop<Box<[TxSlot]>>,
    pub(super) tx_free: Vec<u32>,
    pub(super) tx_pending: usize,
    pub(super) tx_unsent: usize,
    pub(super) defer_submit: bool,
    pub(super) coalesce_wait: bool,
    pub counters: crate::bearer::metrics::BearerMetrics,
    pub(super) cnt_served: u64,
    pub(super) cnt_empty: u64,
    pub(super) cnt_reaps: u64,
    pub(super) tx_failed: u64,
    pub(super) tx_failed_errno: i32,
    pub(super) tx_failed_total: usize,
    pub(super) tx_failed_run: usize,
    pub(super) rx_enobufs: u64,
    pub(super) rx_errno: i32,
    pub(super) trace: Option<Arc<reactor_core::trace::TraceRing>>,
    pub(super) rearm_failed: u64,
    pub(super) rearm_errno: i32,
    pub(super) recycle_lock_missed: u64,
    pub(super) take_mismatch: u64,
    pub(super) reap_kick_failed: u64,
    pub(super) dropq_len_missed: Cell<u64>,
    pub(super) ring_head_read_failed: Cell<u64>,
    pub(super) since_reap: usize,
    pub(super) cqe_scratch: Vec<(u64, i32, u32)>,
}

/// The lane ring's sizing budget for a bearer of `rx_buffers` receive
/// buffers and `tx_slots` TX slots, where `device` is the attached
/// device's demand.
pub fn lane_budget(rx_buffers: u32, tx_slots: u32, device: laneio::Demand) -> laneio::Budget {
    let network = laneio::Demand {
        sq: 1 + tx_slots,
        cq: rx_buffers + tx_slots,
    };
    laneio::Budget::new(network, device, 16, 64)
}

// SAFETY: no other thread reads or writes the arena buffers or the
// bearer's TX slots while the bearer is in use. The ring is the lane's
// shared one (`Arc<laneio::Ring>`): accessed exclusively from the
// lane's single owning thread.
unsafe impl Send for BatchIoUring {}

impl Drop for BatchIoUring {
    fn drop(&mut self) {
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

        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
        let mut cancels_seen = 0usize;
        let mut cqes = std::mem::take(&mut self.cqe_scratch);
        let classify = |ud: u64,
                        result: i32,
                        flags: u32,
                        tx_pending: &mut usize,
                        rx_done: &mut bool,
                        cancels_seen: &mut usize| {
            if ud == self.rx_cancel_user_data || ud == self.tx_cancel_user_data {
                *cancels_seen += 1;
            } else if ud & !0xFFFF == self.send_user_data {
                *tx_pending = tx_pending.saturating_sub(1);
            } else if ud == self.recv_user_data {
                if !io_uring::cqueue::more(flags) {
                    *rx_done = true;
                }
            } else {
                self.ring.park_with_flags(ud, result, flags);
            }
        };
        cqes.clear();
        self.ring.take_with_flags(laneio::DOMAIN_NETWORK, &mut cqes);
        for &(ud, result, flags) in &cqes {
            classify(
                ud,
                result,
                flags,
                &mut self.tx_pending,
                &mut rx_done,
                &mut cancels_seen,
            );
        }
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
                classify(
                    ud,
                    result,
                    flags,
                    &mut self.tx_pending,
                    &mut rx_done,
                    &mut cancels_seen,
                );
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

    fn sent_packets(&self) -> usize {
        self.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.received_packets()
    }

    fn recv_queue_bytes(&self) -> usize {
        BatchIoUring::recv_queue_bytes(self)
    }

    fn recv_fill_permille(&self) -> u32 {
        BatchIoUring::recv_fill_permille(self)
    }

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
        (
            self.slots.double_returns,
            self.slots.unposted_completions,
            self.take_mismatch,
        )
    }
}

#[cfg(test)]
mod tests;
