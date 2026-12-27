//! Socket binding, shared/standalone ring construction, and path sizing
//! for [`BatchIoUring`].

use std::cell::Cell;
use std::collections::VecDeque;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::os::unix::io::AsRawFd;
use std::sync::Arc;

use reactor_core::buf::{BufArena, SlotTable};

use super::netlink::{discover_path_mtu, enable_pmtudisc};
use super::rx::publish;
use super::tx::TxSlot;
use super::{
    lane_budget, BatchIoUring, MultishotState, BGID, DEFAULT_RX_BUFFERS, DEFAULT_TX_SLOTS,
    DEVICE_RING_RESERVE, MIN_SHARED_RING_CQ, MIN_SHARED_RING_SQ, NET_CANCEL_BIT, NET_RECV_BIT,
    RECV_USER_DATA, RX_CANCEL_USER_DATA, SEND_USER_DATA, TX_CANCEL_USER_DATA,
    UDP_PAYLOAD_MAX,
};

/// The datagram bytes AROUND one frame payload on the receive path.
pub(super) const RX_OVERHEAD: usize = 64;
/// The path bytes AROUND the userspace datagram: IP (20) + UDP (8).
pub(super) const PATH_OVERHEAD: usize = 28;
/// Arena slot rounding: 4 KiB page.
pub(super) const RX_SLOT_ROUND: usize = 4096;
/// Hard cap on the receive-buffer count the path rule raises to.
pub(super) const RX_BUFFERS_CAP: usize = 4096;

/// The receive-ring sizing for a path of known MTU.
pub(super) fn rx_sizing_for_path(
    mtu: u32,
    requested: usize,
    window_bytes: usize,
) -> (usize, usize) {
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

/// Retry `setup` while it fails with `ErrorKind::OutOfMemory`, sleeping
/// `delays_ms[attempt]` before the next attempt.
pub(super) fn retry_on_enomem<T>(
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

/// Validate an explicit `rx_buffers` count for an io_uring provided buffer ring.
///
/// The kernel requires a power-of-two entry count in `1..=32768` (the largest
/// power of two representable as `u16`).
pub(super) fn validate_rx_buffers(rx_buffers: usize) -> io::Result<u16> {
    if !(1..=32_768).contains(&rx_buffers) || !rx_buffers.is_power_of_two() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("rx_buffers must be a power of two in 1..=32768, got {rx_buffers}"),
        ));
    }
    Ok(rx_buffers as u16)
}

impl BatchIoUring {
    /// Compute `(rx_buffers, slot_bytes)` for a path of known `mtu`, honoring
    /// `requested` as a floor and rounding `slot_bytes` to 4 KiB pages.
    pub fn rx_sizing_for_path(
        mtu: u32,
        requested: usize,
        window_bytes: usize,
    ) -> (usize, usize) {
        rx_sizing_for_path(mtu, requested, window_bytes)
    }

    /// Enable strict path MTU discovery (`IP_PMTUDISC_DO` / `IPV6_PMTUDISC_DO`)
    /// on this bearer's UDP socket.
    pub fn enable_pmtudisc(&self) -> io::Result<()> {
        enable_pmtudisc(&self.socket, &self.local_addr())
    }

    /// Bind with default sizing (`DEFAULT_RX_BUFFERS` / `DEFAULT_TX_SLOTS`).
    pub fn bind(local: SocketAddr, max_packet: usize) -> io::Result<Self> {
        Self::bind_with_sizing(local, max_packet, DEFAULT_RX_BUFFERS, DEFAULT_TX_SLOTS)
    }

    /// Bind with explicit ring sizing.
    pub fn bind_with_sizing(
        local: SocketAddr,
        max_packet: usize,
        rx_buffers: usize,
        tx_slots: usize,
    ) -> io::Result<Self> {
        let rx_buffers = validate_rx_buffers(rx_buffers)? as usize;
        let tx_slots = tx_slots.clamp(1, u16::MAX as usize);
        retry_on_enomem(crate::config::RING_SETUP_RETRY_DELAYS_MS, || {
            Self::bind_with_sizing_inner(local, max_packet, rx_buffers, tx_slots, None, None)
        })
    }

    /// Bind on a caller-owned shared [`laneio::Ring`], tagging RX/TX SQEs
    /// with [`laneio::DOMAIN_NETWORK`].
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
        let rx_buffers = validate_rx_buffers(rx_buffers)? as usize;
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
        crate::bearer::reuseport_bpf::validate_lane_count(lanes)?;
        let rx_buffers = validate_rx_buffers(rx_buffers)? as usize;
        let tx_slots = tx_slots.clamp(1, u16::MAX as usize);
        retry_on_enomem(crate::config::RING_SETUP_RETRY_DELAYS_MS, || {
            Self::bind_with_sizing_inner(local, max_packet, rx_buffers, tx_slots, Some(lanes), None)
        })
    }

    /// Bind on a caller-owned shared [`laneio::Ring`] with `SO_REUSEPORT` enabled.
    ///
    /// When `cbpf_lanes` is `Some(k)` (`k` in `{1, 2, 4, 8, 16}`), attaches the
    /// session-id cBPF steering program; when `None`, uses kernel 4-tuple
    /// `SO_REUSEPORT` hashing (supporting arbitrary non-power-of-two lane counts).
    pub fn bind_on_ring_reuseport(
        local: SocketAddr,
        max_packet: usize,
        ring: Arc<laneio::Ring>,
        cbpf_lanes: Option<usize>,
    ) -> io::Result<Self> {
        let rx_buffers = DEFAULT_RX_BUFFERS.clamp(1, u16::MAX as usize);
        let tx_slots = DEFAULT_TX_SLOTS.clamp(1, u16::MAX as usize);
        if let Some(lanes) = cbpf_lanes {
            crate::bearer::reuseport_bpf::validate_lane_count(lanes)?;
        }
        retry_on_enomem(crate::config::RING_SETUP_RETRY_DELAYS_MS, || {
            let socket = if let Some(lanes) = cbpf_lanes {
                crate::bearer::reuseport_bpf::bind_reuseport_udp(local, lanes)?
            } else {
                let sock = socket2::Socket::new(
                    socket2::Domain::for_address(local),
                    socket2::Type::DGRAM,
                    Some(socket2::Protocol::UDP),
                )?;
                sock.set_nonblocking(true)?;
                let enable: libc::c_int = 1;
                let ret = unsafe {
                    libc::setsockopt(
                        sock.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_REUSEPORT,
                        (&enable as *const libc::c_int).cast::<libc::c_void>(),
                        std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                    )
                };
                if ret != 0 {
                    return Err(io::Error::last_os_error());
                }
                sock.bind(&local.into())?;
                sock.into()
            };
            Self::bind_with_sizing_socket(
                socket,
                max_packet,
                rx_buffers,
                tx_slots,
                Some(Arc::clone(&ring)),
            )
        })
    }

    fn bind_with_sizing_inner(
        local: SocketAddr,
        max_packet: usize,
        rx_buffers: usize,
        tx_slots: usize,
        reuseport_lanes: Option<usize>,
        existing_ring: Option<Arc<laneio::Ring>>,
    ) -> io::Result<Self> {
        let socket: UdpSocket = if let Some(lanes) = reuseport_lanes {
            crate::bearer::reuseport_bpf::bind_reuseport_udp(local, lanes)?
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
        Self::bind_with_sizing_socket(socket, max_packet, rx_buffers, tx_slots, existing_ring)
    }

    fn bind_with_sizing_socket(
        socket: UdpSocket,
        max_packet: usize,
        rx_buffers: usize,
        tx_slots: usize,
        existing_ring: Option<Arc<laneio::Ring>>,
    ) -> io::Result<Self> {
        crate::bearer::size_socket_buffers(&socket);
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
                let ring = Arc::new(laneio::Ring::for_budget(&budget)?);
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
        let slots = SlotTable::new(rx_buffers);
        for i in 0..rx_buffers {
            publish(&arena, max_packet, i as u16, i as u16, rx_buffers);
        }
        let tail = rx_buffers as u16;
        // SAFETY: the arena outlives the registration (dropped after
        // the ring, see field order) and stays mapped at a fixed
        // page-aligned address until then.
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
                    let _ = self
                        .ring
                        .with(|io| io.submitter().unregister_buf_ring(self.bgid));
                }
            }
        }
        let mut buf_ring_guard = BufRingGuard {
            ring: &ring,
            bgid,
            armed: true,
        };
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
        let bearer = Self {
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
            drop_queue: crate::bearer::RecycleQueue::new(rx_buffers),
            recv_msghdr: std::mem::ManuallyDrop::new(recv_msghdr),
            recv_name: std::mem::ManuallyDrop::new(recv_name),
            recv_iov: std::mem::ManuallyDrop::new(recv_iov),
            sent: 0,
            received: 0,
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
                    .map(|_| TxSlot::new())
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
            take_mismatch: 0,
            reap_kick_failed: 0,
            ring_head_read_failed: Cell::new(0),
            since_reap: 0,
            cqe_scratch: Vec::new(),
        };
        Ok(bearer)
    }

    /// Bind with explicit ring sizing and path MTU discovery.
    pub fn bind_for_path(
        local: SocketAddr,
        rx_buffers: usize,
        tx_slots: usize,
        window_bytes: usize,
    ) -> io::Result<(Self, u32)> {
        let mtu = discover_path_mtu(&local)?;
        let (rx_buffers, max_packet) = rx_sizing_for_path(mtu, rx_buffers, window_bytes);
        let mut bearer = Self::bind_with_sizing(local, max_packet, rx_buffers, tx_slots)?;
        enable_pmtudisc(&bearer.socket, &local)?;
        bearer.path_mtu = mtu;
        Ok((bearer, mtu))
    }
}
