//! `AfXdpBearer`: implements `shinkansen::bearer::Bearer` and
//! `laneio::Source` on top of the AF_XDP UMEM/ring primitives in
//! [`super::af_xdp`] and the L2/L3/L4 packet codec in [`super::xdp_pkt`]
//! (`docs/network/af-xdp.md`, PR 4).
//!
//! Zero-copy RX: `Umem` is backed by `reactor_core::buf::BufArena`, so
//! `poll_recv_owned` wraps received UMEM frames directly in
//! `OwnedRecv::new_at(buf, frame_offset + decoded.payload_offset)`.
//!
//! TX: AF_XDP has no scatter-gather iovecs or `UDP_SEGMENT` GSO, so
//! `capabilities().multi_iovec_gso_seg_max` is `None`. Outbound packets
//! stamp L2/L3/L4 headers via `xdp_pkt::stamp_udp_v4_header` /
//! `stamp_udp_v6_header` into a free UMEM TX chunk (copying non-UMEM
//! header+body bytes once when called via `send_gather`).

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use io_uring::{opcode, types};
use reactor_core::buf::SlotTable;

use super::af_xdp::{
    raise_memlock, AfXdpError, UmemConfig, XdpBindMode, XdpDesc, XdpSocket,
};
use super::metrics::BearerMetrics;
use super::xdp_pkt;
use super::{Bearer, Capabilities, OwnedRecv, RecycleQueue};

#[path = "af_xdp_bpf.rs"]
mod af_xdp_bpf;
#[path = "af_xdp_neighbor.rs"]
mod af_xdp_neighbor;

pub use af_xdp_bpf::{XdpAttachMode, XdpRedirectHandle, XskMapProgram, XDP_FLAGS_SKB_MODE};
#[cfg(test)]
use af_xdp_bpf::{attach_link_with_fallback, build_xdp_redirect_prog};
use af_xdp_bpf::effective_verify_ipv4_udp_checksum;
pub use af_xdp_neighbor::{ifindex_for_ip, parse_proc_net_arp_line, NeighborResolver};

/// Default device SQ/CQ demand reserved on the shared lane ring
/// (matches `iouring_batch::DEVICE_RING_RESERVE`).
pub const DEFAULT_DEVICE_RING_RESERVE: u32 = 1024;

/// Low 48-bit token for the `POLL_ADD` SQE watching the AF_XDP fd.
const XSK_POLL_USER_DATA: u64 = 0x5853_4B50_4F4C; // "XSKPOL"

/// IPv4 + UDP header size subtracted from path MTU for `max_packet`.
const L3_L4_HDR_V4: u32 = (xdp_pkt::IPV4_HDR_LEN + xdp_pkt::UDP_HDR_LEN) as u32;
/// IPv6 + UDP header size subtracted from path MTU for `max_packet`.
const L3_L4_HDR_V6: u32 = (xdp_pkt::IPV6_HDR_LEN + xdp_pkt::UDP_HDR_LEN) as u32;

/// Configuration for [`AfXdpBearer`].
#[derive(Clone, Debug)]
pub struct AfXdpConfig {
    /// Local UDP socket address (IP determines address family and
    /// interface lookup; port is matched on RX and stamped on TX).
    pub local: SocketAddr,
    /// Network interface index to bind.
    pub ifindex: u32,
    /// NIC RX/TX queue id to bind (one per lane for RSS).
    pub queue_id: u32,
    /// Local interface MAC address stamped as Ethernet source.
    pub src_mac: [u8; 6],
    /// Configured/discovered path MTU (e.g. 1500 or 9000).
    pub path_mtu: u32,
    /// UMEM and descriptor ring configuration.
    pub umem: UmemConfig,
    /// Verify non-zero IPv4 UDP checksums on RX (IPv6 is always verified).
    pub verify_ipv4_udp_checksum: bool,
    /// Compute software UDP checksums on IPv4 TX (RFC 768 permits 0;
    /// IPv6 is always computed per RFC 8200).
    pub compute_ipv4_udp_checksum: bool,
    /// Optional static neighbor table entries `(ip, mac)` for tests/LANs.
    pub static_neighbors: Vec<(IpAddr, [u8; 6])>,
    /// Shared lane ring device demand (for `diskio` co-tenancy).
    pub device_demand: laneio::Demand,
}

impl AfXdpConfig {
    /// Build a default configuration for `(local, ifindex, queue_id, src_mac, path_mtu)`.
    pub fn new(
        local: SocketAddr,
        ifindex: u32,
        queue_id: u32,
        src_mac: [u8; 6],
        path_mtu: u32,
    ) -> Self {
        let mut umem = UmemConfig::default();
        if path_mtu > 1500 {
            umem.use_sg = true;
        }
        Self {
            local,
            ifindex,
            queue_id,
            src_mac,
            path_mtu,
            umem,
            verify_ipv4_udp_checksum: true,
            compute_ipv4_udp_checksum: false,
            static_neighbors: Vec::new(),
            device_demand: laneio::Demand {
                sq: DEFAULT_DEVICE_RING_RESERVE,
                cq: DEFAULT_DEVICE_RING_RESERVE,
            },
        }
    }
}

// ---------------------------------------------------------------------------
// AfXdpBearer
// ---------------------------------------------------------------------------

/// `Bearer` + `laneio::Source` implementation backed by an AF_XDP socket.
///
/// Field drop order ensures `xsk_prog` detaches before `sock` closes.
pub struct AfXdpBearer {
    xsk_prog: Option<Arc<XskMapProgram>>,
    sock: XdpSocket,
    ring: Arc<laneio::Ring>,
    local: SocketAddr,
    src_mac: [u8; 6],
    neighbors: NeighborResolver,
    probe_sock: Option<std::net::UdpSocket>,
    path_mtu: u32,
    verify_ipv4_udp_checksum: bool,
    compute_ipv4_udp_checksum: bool,
    defer_submit: bool,
    poll_armed: bool,
    /// Number of UMEM frames partitioned to RX (`0..rx_count`).
    /// Frames `rx_count..frame_count` belong to TX.
    rx_count: u32,
    rx_slots: SlotTable,
    rx_recycle: Vec<u16>,
    drop_queue: RecycleQueue,
    fill_scratch: Vec<u64>,
    cq_scratch: Vec<(u64, i32)>,
    jumbo_scratch: Vec<u8>,
    tx_free: Vec<u16>,
    tx_pending_submit: u32,
    tx_in_flight: u32,
    // Accounting
    sent_packets: usize,
    received_packets: usize,
    tx_failed_count: u64,
    tx_last_errno: i32,
    tx_last_bytes: usize,
    tx_last_segs: usize,
    rx_errors_count: u64,
    rx_last_errno: i32,
    take_mismatch: u64,
    metrics: BearerMetrics,
}

impl AfXdpBearer {
    /// Lane `io_uring` sizing budget for `AfXdpBearer`.
    ///
    /// Network demand shrinks to `sq = 1` (one `POLL_ADD` on the XSK
    /// fd) + `cq = 2`, because XSK RX/TX descriptors live in the UMEM
    /// lockless rings rather than the `io_uring` SQ/CQ.
    pub fn lane_budget(device: laneio::Demand) -> laneio::Budget {
        let network = laneio::Demand { sq: 1, cq: 2 };
        laneio::Budget::new(network, device, 16, 64)
    }

    /// Raise/check `RLIMIT_MEMLOCK`, probe & bind the AF_XDP socket,
    /// build the shared `laneio::Ring`, and attach a minimal
    /// `BPF_MAP_TYPE_XSKMAP` redirect program.
    pub fn bind_for_path(cfg: &AfXdpConfig) -> Result<Self, AfXdpError> {
        cfg.umem.validate()?;
        let umem_bytes = cfg
            .umem
            .total_bytes()
            .ok_or(AfXdpError::InvalidConfig("UMEM total_bytes overflow"))? as u64;
        raise_memlock(umem_bytes)?;

        let sock = XdpSocket::probe_and_bind(cfg.ifindex, cfg.queue_id, &cfg.umem)?;
        let xsk_prog = XskMapProgram::attach_port(
            cfg.ifindex,
            cfg.queue_id,
            sock.raw_fd(),
            Some(cfg.local.port()),
        )?;
        let verify_ipv4_udp_checksum = effective_verify_ipv4_udp_checksum(
            cfg.verify_ipv4_udp_checksum,
            sock.mode,
            xsk_prog.attach_mode(),
        );
        let budget = Self::lane_budget(cfg.device_demand);
        let ring = Arc::new(laneio::Ring::for_budget(&budget).map_err(AfXdpError::RingError)?);
        let mut neighbors = NeighborResolver::new(&cfg.static_neighbors);
        let _ = neighbors.seed_from_proc_arp();

        Ok(Self::from_socket(
            sock,
            Some(Arc::new(xsk_prog)),
            ring,
            cfg.local,
            cfg.src_mac,
            neighbors,
            cfg.path_mtu,
            verify_ipv4_udp_checksum,
            cfg.compute_ipv4_udp_checksum,
        ))
    }

    /// Convenience constructor that discovers `(ifindex, src_mac)` for
    /// `local.ip()` via `getifaddrs` and calls [`Self::bind_for_path`].
    pub fn bind(local: SocketAddr, path_mtu: u32) -> Result<Self, AfXdpError> {
        let (ifindex, src_mac, _ifname) = ifindex_for_ip(local.ip())?;
        let cfg = AfXdpConfig::new(local, ifindex, 0, src_mac, path_mtu);
        Self::bind_for_path(&cfg)
    }

    /// Bind `lanes` (`1, 2, 4, 8, 16`) AF_XDP bearers sharing one
    /// `BPF_MAP_TYPE_XSKMAP` with `max_entries = lanes`. Each lane owns its
    /// own UMEM and `XskSocket` on queue `lane_id` and registers
    /// `XSKMAP[lane_id] = xsk_fd`.
    pub fn bind_multilane(
        local: SocketAddr,
        path_mtu: u32,
        lanes: usize,
    ) -> Result<Vec<Self>, AfXdpError> {
        if !matches!(lanes, 1 | 2 | 4 | 8 | 16) {
            return Err(AfXdpError::InvalidConfig(
                "lanes must be one of 1, 2, 4, 8, 16",
            ));
        }
        let (ifindex, src_mac, _ifname) = ifindex_for_ip(local.ip())?;
        let base_cfg = AfXdpConfig::new(local, ifindex, 0, src_mac, path_mtu);
        base_cfg.umem.validate()?;
        let per_lane_bytes = base_cfg
            .umem
            .total_bytes()
            .ok_or(AfXdpError::InvalidConfig("UMEM total_bytes overflow"))? as u64;
        let total_memlock = per_lane_bytes
            .checked_mul(lanes as u64)
            .ok_or(AfXdpError::InvalidConfig("multi-lane UMEM overflow"))?;
        raise_memlock(total_memlock)?;

        let xsk_prog = Arc::new(XskMapProgram::attach_multilane(
            ifindex,
            lanes as u32,
            Some(local.port()),
        )?);
        let budget = Self::lane_budget(base_cfg.device_demand);
        let mut bearers = Vec::with_capacity(lanes);
        for lane_id in 0..lanes {
            let sock = XdpSocket::probe_and_bind(ifindex, lane_id as u32, &base_cfg.umem)?;
            xsk_prog.update_xsk(lane_id as u32, sock.raw_fd())?;
            let verify_ipv4_udp_checksum = effective_verify_ipv4_udp_checksum(
                base_cfg.verify_ipv4_udp_checksum,
                sock.mode,
                xsk_prog.attach_mode(),
            );
            let ring =
                Arc::new(laneio::Ring::for_budget(&budget).map_err(AfXdpError::RingError)?);
            let lane_port = local
                .port()
                .checked_add(lane_id as u16)
                .ok_or(AfXdpError::InvalidConfig("lane port overflow"))?;
            let lane_local = SocketAddr::new(local.ip(), lane_port);
            let mut neighbors = NeighborResolver::new(&base_cfg.static_neighbors);
            let _ = neighbors.seed_from_proc_arp();
            bearers.push(Self::from_socket(
                sock,
                Some(Arc::clone(&xsk_prog)),
                ring,
                lane_local,
                src_mac,
                neighbors,
                path_mtu,
                verify_ipv4_udp_checksum,
                base_cfg.compute_ipv4_udp_checksum,
            ));
        }
        Ok(bearers)
    }

    /// Internal constructor shared by `bind_for_path` and unit tests.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_socket(
        sock: XdpSocket,
        xsk_prog: Option<Arc<XskMapProgram>>,
        ring: Arc<laneio::Ring>,
        local: SocketAddr,
        src_mac: [u8; 6],
        neighbors: NeighborResolver,
        path_mtu: u32,
        verify_ipv4_udp_checksum: bool,
        compute_ipv4_udp_checksum: bool,
    ) -> Self {
        // Cap to u16::MAX so `frame_count == 65536` never truncates to 0
        // when converted to `u16` buffer IDs (R61).
        let total_frames = sock.umem.frame_count().min(u16::MAX as u32);
        let rx_count = (total_frames / 2).max(1);
        let mut rx_slots = SlotTable::new(rx_count as usize);
        let mut rx_recycle = Vec::new();
        // Mark RX frames initially Returned so `arm_receive_on_owner`
        // publishes them cleanly through `on_publish`.
        for bid in 0..rx_count as u16 {
            rx_slots.on_completion(bid);
            rx_slots.on_return(bid);
            rx_recycle.push(bid);
        }
        let tx_free: Vec<u16> = (rx_count as u16..total_frames as u16).rev().collect();

        Self {
            xsk_prog,
            sock,
            ring,
            local,
            src_mac,
            neighbors,
            probe_sock: None,
            path_mtu,
            verify_ipv4_udp_checksum,
            compute_ipv4_udp_checksum,
            defer_submit: false,
            poll_armed: false,
            rx_count,
            rx_slots,
            rx_recycle,
            drop_queue: RecycleQueue::new(total_frames as usize),
            fill_scratch: Vec::with_capacity(64),
            cq_scratch: Vec::with_capacity(64),
            jumbo_scratch: Vec::with_capacity(path_mtu as usize + 64),
            tx_free,
            tx_pending_submit: 0,
            tx_in_flight: 0,
            sent_packets: 0,
            received_packets: 0,
            tx_failed_count: 0,
            tx_last_errno: 0,
            tx_last_bytes: 0,
            tx_last_segs: 0,
            rx_errors_count: 0,
            rx_last_errno: 0,
            take_mismatch: 0,
            metrics: BearerMetrics::default(),
        }
    }

    /// Local UDP socket address bound by this bearer.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Which AF_XDP bind mode (`ZeroCopy` or `Copy`) is active.
    pub fn bind_mode(&self) -> XdpBindMode {
        self.sock.mode
    }

    /// Number of RX UMEM frames owned by this bearer.
    pub fn rx_buffer_count(&self) -> usize {
        self.rx_count as usize
    }

    /// Mutable access to the neighbor resolver (for static entries / tests).
    pub fn neighbors_mut(&mut self) -> &mut NeighborResolver {
        &mut self.neighbors
    }

    /// Whether the underlying XDP redirect BPF program is attached.
    pub fn has_bpf_program(&self) -> bool {
        self.xsk_prog.is_some()
    }

    /// Which XDP attach mode (`Native` or `Skb`) is active, if attached.
    pub fn xdp_attach_mode(&self) -> Option<XdpAttachMode> {
        self.xsk_prog.as_ref().map(|p| p.attach_mode())
    }

    fn has_xsk_pending(&mut self) -> bool {
        let (_, rx_n) = self.sock.rx.peek(1);
        let (_, cr_n) = self.sock.comp.peek(1);
        rx_n > 0 || cr_n > 0
    }

    /// Reclaim completed TX frame addresses from the Completion Ring.
    fn reap_comp(&mut self) {
        let frame_size = self.sock.umem.frame_size() as u64;
        let total = self.sock.umem.frame_count();
        let mut reaped = 0u32;
        loop {
            let (idx, n) = self.sock.comp.peek(64);
            if n == 0 {
                break;
            }
            for i in 0..n {
                let addr = self.sock.comp.read(idx.wrapping_add(i));
                let frame_idx = (addr / frame_size) as u32;
                if frame_idx >= self.rx_count && frame_idx < total {
                    self.tx_free.push(frame_idx as u16);
                    self.tx_in_flight = self.tx_in_flight.saturating_sub(1);
                }
            }
            self.sock.comp.release(n);
            reaped += n;
        }
        if reaped > 0 {
            self.metrics
                .cqes_reaped
                .fetch_add(reaped as u64, Ordering::Relaxed);
        }
    }

    /// Drain off-lane `drop_queue` handles on the lane thread and publish
    /// returned RX frames back into the Fill Ring.
    fn reap_fill_returns(&mut self) {
        if !self.drop_queue.is_empty() {
            let rx_slots = &mut self.rx_slots;
            let rx_recycle = &mut self.rx_recycle;
            self.drop_queue.drain_with(|buf| {
                let bid = buf.bid();
                drop(buf);
                rx_slots.on_return(bid);
                rx_recycle.push(bid);
            });
        }

        if self.rx_recycle.is_empty() {
            return;
        }

        let want = self.rx_recycle.len() as u32;
        let avail = self.sock.fill.free_slots(want);
        if avail == 0 {
            return;
        }
        let n = want.min(avail) as usize;
        self.fill_scratch.clear();
        while self.fill_scratch.len() < n {
            let Some(bid) = self.rx_recycle.pop() else {
                break;
            };
            if self.rx_slots.on_publish(bid) {
                if let Some(addr) = self.sock.umem.frame_addr(bid as u32) {
                    self.fill_scratch.push(addr);
                }
            }
        }
        if self.fill_scratch.is_empty() {
            return;
        }
        let Some(start) = self.sock.fill.reserve(self.fill_scratch.len() as u32) else {
            return;
        };
        for (i, &addr) in self.fill_scratch.iter().enumerate() {
            self.sock.fill.write(start.wrapping_add(i as u32), addr);
        }
        self.fill_scratch.clear();
        self.sock.fill.submit();
        let _ = self.sock.kick_fill();
    }

    fn record_tx_fail(&mut self, errno: i32, bytes: usize) {
        self.tx_failed_count += 1;
        self.tx_last_errno = errno;
        self.tx_last_bytes = bytes;
        self.tx_last_segs = 1;
    }

    fn trigger_arp_probe(&mut self, ip: IpAddr) {
        if !self.neighbors.should_probe_arp(ip, Instant::now()) {
            return;
        }
        if self.probe_sock.is_none() {
            let bind_addr = match ip {
                IpAddr::V4(_) => SocketAddr::new(
                    match self.local.ip() {
                        IpAddr::V4(v4) => IpAddr::V4(v4),
                        IpAddr::V6(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                    },
                    0,
                ),
                IpAddr::V6(_) => SocketAddr::new(
                    match self.local.ip() {
                        IpAddr::V6(v6) => IpAddr::V6(v6),
                        IpAddr::V4(_) => IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
                    },
                    0,
                ),
            };
            if let Ok(sock) = std::net::UdpSocket::bind(bind_addr) {
                let _ = sock.set_nonblocking(true);
                self.probe_sock = Some(sock);
            }
        }
        if let Some(sock) = self.probe_sock.as_ref() {
            let _ = sock.send_to(&[], SocketAddr::new(ip, 9));
        }
    }

    /// Encode one `(header, body)` pair into a free UMEM TX frame and
    /// write its descriptor to the TX ring without submitting yet.
    fn queue_tx_frame(
        &mut self,
        peer: &SocketAddr,
        header: &[u8],
        body: &[u8],
    ) -> io::Result<usize> {
        let payload_len = header.len() + body.len();
        let hdr_len = match (self.local, *peer) {
            (SocketAddr::V4(_), SocketAddr::V4(_)) => xdp_pkt::HDR_LEN_V4,
            (SocketAddr::V6(_), SocketAddr::V6(_)) => xdp_pkt::HDR_LEN_V6,
            _ => {
                self.record_tx_fail(libc::EAFNOSUPPORT, payload_len);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "src/dst IP family mismatch",
                ));
            }
        };
        let total = hdr_len + payload_len;
        let chunk_cap = self.sock.umem.frame_size() as usize;
        if total > chunk_cap {
            return self.queue_tx_frame_sg(peer, hdr_len, header, body, total, chunk_cap);
        }

        let dst_mac = match self.neighbors.resolve(peer.ip()) {
            Ok(m) => m,
            Err(e) => {
                self.trigger_arp_probe(peer.ip());
                self.record_tx_fail(e.raw_os_error().unwrap_or(libc::ENETUNREACH), payload_len);
                return Err(e);
            }
        };

        if self.tx_free.is_empty() {
            self.reap_comp();
            if self.tx_free.is_empty() && (self.tx_pending_submit > 0 || self.tx_in_flight > 0) {
                if self.tx_pending_submit > 0 {
                    let _ = self.submit_tx();
                } else {
                    let _ = self.sock.kick_tx();
                }
                self.reap_comp();
            }
        }
        let Some(bid) = self.tx_free.pop() else {
            return Err(io::Error::from_raw_os_error(libc::EAGAIN));
        };

        let addr = self
            .sock
            .umem
            .frame_addr(bid as u32)
            .expect("TX bid within UMEM");
        let src_mac = self.src_mac;
        let local = self.local;
        let compute_v4_csum = self.compute_ipv4_udp_checksum;
        let frame = self
            .sock
            .umem
            .slice_mut(addr, total)
            .expect("TX frame fits in UMEM");
        let (l2_l4, payload_buf) = frame.split_at_mut(hdr_len);
        payload_buf[..header.len()].copy_from_slice(header);
        if !body.is_empty() {
            payload_buf[header.len()..].copy_from_slice(body);
        }

        let stamp_res = match (local, *peer) {
            (SocketAddr::V4(s), SocketAddr::V4(d)) => xdp_pkt::stamp_udp_v4_header(
                l2_l4,
                src_mac,
                dst_mac,
                s,
                d,
                payload_buf,
                compute_v4_csum,
            ),
            (SocketAddr::V6(s), SocketAddr::V6(d)) => {
                xdp_pkt::stamp_udp_v6_header(l2_l4, src_mac, dst_mac, s, d, payload_buf)
            }
            _ => Err(xdp_pkt::PktError::AddressFamilyMismatch),
        };
        if let Err(e) = stamp_res {
            self.tx_free.push(bid);
            self.record_tx_fail(libc::EINVAL, payload_len);
            return Err(io::Error::new(io::ErrorKind::InvalidInput, e));
        }

        let tx_slot = match self.sock.tx.reserve(1) {
            Some(slot) => slot,
            None => {
                if self.tx_pending_submit > 0 {
                    let _ = self.submit_tx();
                } else {
                    let _ = self.sock.kick_tx();
                }
                match self.sock.tx.reserve(1) {
                    Some(slot) => slot,
                    None => {
                        self.tx_free.push(bid);
                        return Err(io::Error::from_raw_os_error(libc::EAGAIN));
                    }
                }
            }
        };

        self.sock.tx.write(
            tx_slot,
            XdpDesc {
                addr,
                len: total as u32,
                options: 0,
            },
        );
        self.tx_pending_submit += 1;
        self.tx_in_flight += 1;
        self.sent_packets += 1;
        Ok(payload_len)
    }

    /// Encode an oversized `(header, body)` frame across multiple UMEM TX
    /// chunks chained via `XDP_PKT_CONTD` (requires `XDP_USE_SG`).
    fn queue_tx_frame_sg(
        &mut self,
        peer: &SocketAddr,
        hdr_len: usize,
        header: &[u8],
        body: &[u8],
        total: usize,
        chunk_cap: usize,
    ) -> io::Result<usize> {
        let payload_len = header.len() + body.len();
        let n_frags = total.div_ceil(chunk_cap);
        if !self.sock.use_sg || n_frags > super::af_xdp::XDP_FRAGS_MAX {
            self.record_tx_fail(libc::EMSGSIZE, payload_len);
            return Err(io::Error::from_raw_os_error(libc::EMSGSIZE));
        }

        let dst_mac = match self.neighbors.resolve(peer.ip()) {
            Ok(m) => m,
            Err(e) => {
                self.trigger_arp_probe(peer.ip());
                self.record_tx_fail(e.raw_os_error().unwrap_or(libc::ENETUNREACH), payload_len);
                return Err(e);
            }
        };

        let mut hdr_buf = [0u8; xdp_pkt::HDR_LEN_V6];
        let stamp_res = match (self.local, *peer) {
            (SocketAddr::V4(s), SocketAddr::V4(d)) => xdp_pkt::stamp_udp_v4_header_slices(
                &mut hdr_buf[..hdr_len],
                self.src_mac,
                dst_mac,
                s,
                d,
                header,
                body,
                self.compute_ipv4_udp_checksum,
            ),
            (SocketAddr::V6(s), SocketAddr::V6(d)) => xdp_pkt::stamp_udp_v6_header_slices(
                &mut hdr_buf[..hdr_len],
                self.src_mac,
                dst_mac,
                s,
                d,
                header,
                body,
            ),
            _ => Err(xdp_pkt::PktError::AddressFamilyMismatch),
        };
        if let Err(e) = stamp_res {
            self.record_tx_fail(libc::EINVAL, payload_len);
            return Err(io::Error::new(io::ErrorKind::InvalidInput, e));
        }

        if self.tx_free.len() < n_frags {
            self.reap_comp();
            if self.tx_free.len() < n_frags
                && (self.tx_pending_submit > 0 || self.tx_in_flight > 0)
            {
                if self.tx_pending_submit > 0 {
                    let _ = self.submit_tx();
                } else {
                    let _ = self.sock.kick_tx();
                }
                self.reap_comp();
            }
        }
        if self.tx_free.len() < n_frags {
            return Err(io::Error::from_raw_os_error(libc::EAGAIN));
        }

        let tx_start = match self.sock.tx.reserve(n_frags as u32) {
            Some(slot) => slot,
            None => {
                if self.tx_pending_submit > 0 {
                    let _ = self.submit_tx();
                } else {
                    let _ = self.sock.kick_tx();
                }
                match self.sock.tx.reserve(n_frags as u32) {
                    Some(slot) => slot,
                    None => return Err(io::Error::from_raw_os_error(libc::EAGAIN)),
                }
            }
        };

        let mut bids = [0u16; super::af_xdp::XDP_FRAGS_MAX];
        let segs: [&[u8]; 3] = [&hdr_buf[..hdr_len], header, body];
        let mut seg_i = 0usize;
        let mut seg_off = 0usize;
        for (i, bid_slot) in bids.iter_mut().enumerate().take(n_frags) {
            let bid = self.tx_free.pop().expect("checked tx_free.len() >= n_frags");
            *bid_slot = bid;
            let addr = self
                .sock
                .umem
                .frame_addr(bid as u32)
                .expect("TX bid within UMEM");
            let frag_len = chunk_cap.min(total - i * chunk_cap);
            let dst = self
                .sock
                .umem
                .slice_mut(addr, frag_len)
                .expect("TX frag fits in UMEM");
            let mut written = 0usize;
            while written < frag_len {
                while seg_i < segs.len() && seg_off >= segs[seg_i].len() {
                    seg_i += 1;
                    seg_off = 0;
                }
                let src = &segs[seg_i][seg_off..];
                let take = src.len().min(frag_len - written);
                dst[written..written + take].copy_from_slice(&src[..take]);
                written += take;
                seg_off += take;
            }
            let options = if i + 1 < n_frags {
                super::af_xdp::XDP_PKT_CONTD
            } else {
                0
            };
            self.sock.tx.write(
                tx_start.wrapping_add(i as u32),
                XdpDesc {
                    addr,
                    len: frag_len as u32,
                    options,
                },
            );
        }
        self.tx_pending_submit += n_frags as u32;
        self.tx_in_flight += n_frags as u32;
        self.sent_packets += 1;
        Ok(payload_len)
    }

    /// Reap the lane's `io_uring` CQ, clearing `poll_armed` if our own
    /// `POLL_ADD` completed and parking foreign CQEs for their domains.
    fn reap_lane_cq(&mut self) -> io::Result<()> {
        let got = &mut self.cq_scratch;
        let ring = &self.ring;
        got.clear();
        ring.with(|io| {
            for cqe in io.completion() {
                got.push((cqe.user_data(), cqe.result()));
            }
        });
        if got.is_empty() {
            return Ok(());
        }
        let count = got.len() as u64;
        ring.cqes_add(count);
        self.metrics.cqes_reaped.fetch_add(count, Ordering::Relaxed);
        let net_tag = laneio::tag(laneio::DOMAIN_NETWORK);
        for &(ud, res) in got.iter() {
            if ud == (net_tag | XSK_POLL_USER_DATA) {
                self.poll_armed = false;
            } else {
                ring.park(ud, res);
            }
        }
        got.clear();
        Ok(())
    }

    fn ensure_poll_armed(&mut self) {
        if self.poll_armed || self.sock.raw_fd() < 0 {
            return;
        }
        let ud = laneio::tag(laneio::DOMAIN_NETWORK) | XSK_POLL_USER_DATA;
        let sqe = opcode::PollAdd::new(types::Fd(self.sock.raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(ud);
        // SAFETY: `PollAdd` references no userspace buffers, and `self.sock`
        // keeps the polled fd valid for the lifetime of `AfXdpBearer`.
        if unsafe { self.ring.push_for(laneio::DOMAIN_NETWORK, sqe) } {
            self.poll_armed = true;
        }
    }
}

use std::sync::atomic::Ordering;

impl Bearer for AfXdpBearer {
    type Peer = SocketAddr;

    fn same_peer_host(a: &SocketAddr, b: &SocketAddr) -> bool {
        a.ip() == b.ip()
    }

    fn capabilities(&self) -> Capabilities {
        let l3_l4 = match self.local {
            SocketAddr::V4(_) => L3_L4_HDR_V4,
            SocketAddr::V6(_) => L3_L4_HDR_V6,
        };
        Capabilities {
            max_packet: self.path_mtu.saturating_sub(l3_l4) as usize,
            path_mtu: self.path_mtu,
            multi_iovec_gso_seg_max: None,
            zero_copy_recv: true,
        }
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        let n = self.queue_tx_frame(peer, bytes, &[])?;
        if !self.defer_submit {
            self.submit_tx()?;
        }
        Ok(n)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        let mut accepted = 0usize;
        for (peer, bytes) in batch {
            match self.queue_tx_frame(peer, bytes, &[]) {
                Ok(_) => accepted += 1,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    if accepted == 0 {
                        return Err(e);
                    }
                    break;
                }
            }
        }
        if accepted > 0 && !self.defer_submit {
            self.submit_tx()?;
        }
        Ok(accepted)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: Bytes,
    ) -> io::Result<usize> {
        match self.queue_tx_frame(peer, header, &body) {
            Ok(_) => {
                if !self.defer_submit {
                    self.submit_tx()?;
                }
                Ok(1)
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(0),
            Err(e) => Err(e),
        }
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], Bytes)],
    ) -> io::Result<usize> {
        let mut accepted = 0usize;
        for (header, body) in items {
            match self.queue_tx_frame(peer, header, body) {
                Ok(_) => accepted += 1,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    if accepted == 0 {
                        return Err(e);
                    }
                    break;
                }
            }
        }
        if accepted > 0 && !self.defer_submit {
            self.submit_tx()?;
        }
        Ok(accepted)
    }

    fn submit_tx(&mut self) -> io::Result<()> {
        if self.tx_pending_submit > 0 {
            self.sock.tx.submit();
            self.tx_pending_submit = 0;
            self.sock.kick_tx()?;
        }
        Ok(())
    }

    fn deferred_submit(&mut self, on: bool) {
        self.defer_submit = on;
    }

    fn arm_receive_on_owner(&mut self) -> io::Result<()> {
        self.reap_fill_returns();
        let _ = self.reap_lane_cq();
        Ok(())
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        let Some((owned, peer)) = self.poll_recv_owned()? else {
            return Ok(None);
        };
        let src = owned.as_slice();
        if src.len() > buf.len() {
            self.rx_errors_count += 1;
            self.rx_last_errno = libc::EMSGSIZE;
            self.recycle_owned(owned);
            return Ok(None);
        }
        let n = src.len();
        buf[..n].copy_from_slice(src);
        self.recycle_owned(owned);
        Ok(Some((n, peer)))
    }

    fn poll_recv_owned(&mut self) -> io::Result<Option<(OwnedRecv, Self::Peer)>> {
        self.metrics.reap_calls.fetch_add(1, Ordering::Relaxed);
        if self.rx_recycle.len() >= 32 {
            self.reap_fill_returns();
        }

        let frame_size = self.sock.umem.frame_size() as u64;
        let expected_port = Some(self.local.port());
        let verify_v4 = self.verify_ipv4_udp_checksum;

        loop {
            let (idx, n) = self.sock.rx.peek(1);
            if n == 0 {
                if self.tx_in_flight > 0 {
                    self.reap_comp();
                }
                self.reap_fill_returns();
                let _ = self.reap_lane_cq();
                self.metrics.recv_empty.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
            let desc = self.sock.rx.read(idx);
            self.sock.rx.release(1);

            let bid = (desc.addr / frame_size) as u32;
            let off = (desc.addr % frame_size) as usize;
            let len = desc.len as usize;
            if bid >= self.rx_count || off.saturating_add(len) > frame_size as usize {
                self.rx_errors_count += 1;
                self.rx_last_errno = libc::EINVAL;
                if bid < self.rx_count {
                    let bid16 = bid as u16;
                    if self.rx_slots.on_completion(bid16) {
                        self.rx_slots.on_return(bid16);
                        self.rx_recycle.push(bid16);
                    }
                }
                continue;
            }
            let bid16 = bid as u16;
            if !self.rx_slots.on_completion(bid16) {
                self.rx_errors_count += 1;
                self.rx_last_errno = libc::EPROTO;
                continue;
            }
            if desc.options & super::af_xdp::XDP_PKT_CONTD != 0 {
                // Multi-buffer RX (`XDP_USE_SG`): copy all chained chunks
                // into the reusable scratch buffer and return every UMEM bid right away.
                self.jumbo_scratch.clear();
                if self.jumbo_scratch.capacity() == 0 {
                    self.jumbo_scratch.reserve(self.path_mtu as usize + 64);
                }
                let mut cur_bid = bid16;
                let mut cur_addr = desc.addr;
                let mut cur_len = len;
                let mut more = true;
                let mut frags = 0usize;
                let mut failed = false;
                loop {
                    if let Some(frame) = self.sock.umem.slice(cur_addr, cur_len) {
                        self.jumbo_scratch.extend_from_slice(frame);
                    } else {
                        failed = true;
                    }
                    self.rx_slots.on_return(cur_bid);
                    self.rx_recycle.push(cur_bid);
                    frags += 1;
                    if !more {
                        break;
                    }
                    if frags >= super::af_xdp::XDP_FRAGS_MAX {
                        failed = true;
                        break;
                    }
                    let (cidx, cn) = self.sock.rx.peek(1);
                    if cn == 0 {
                        failed = true;
                        break;
                    }
                    let cdesc = self.sock.rx.read(cidx);
                    self.sock.rx.release(1);
                    let cbid = (cdesc.addr / frame_size) as u32;
                    let coff = (cdesc.addr % frame_size) as usize;
                    let clen = cdesc.len as usize;
                    if cbid >= self.rx_count || coff.saturating_add(clen) > frame_size as usize {
                        self.rx_errors_count += 1;
                        self.rx_last_errno = libc::EINVAL;
                        failed = true;
                        break;
                    }
                    cur_bid = cbid as u16;
                    if !self.rx_slots.on_completion(cur_bid) {
                        self.rx_errors_count += 1;
                        self.rx_last_errno = libc::EPROTO;
                        failed = true;
                        break;
                    }
                    cur_addr = cdesc.addr;
                    cur_len = clen;
                    more = cdesc.options & super::af_xdp::XDP_PKT_CONTD != 0;
                }
                if failed {
                    self.rx_errors_count += 1;
                    self.rx_last_errno = libc::EBADMSG;
                    continue;
                }
                match xdp_pkt::decode_udp(&self.jumbo_scratch, expected_port, verify_v4) {
                    Ok(dec) => {
                        self.neighbors.learn(dec.src.ip(), dec.src_mac);
                        let mut assembled = std::mem::take(&mut self.jumbo_scratch);
                        assembled.truncate(dec.payload_offset + dec.payload_len);
                        let owned = OwnedRecv::from_vec(assembled, dec.payload_offset);
                        self.received_packets += 1;
                        self.metrics.recv_served.fetch_add(1, Ordering::Relaxed);
                        return Ok(Some((owned, dec.src)));
                    }
                    Err(_) => {
                        self.rx_errors_count += 1;
                        self.rx_last_errno = libc::EBADMSG;
                        continue;
                    }
                }
            }
            let Some(mut buf) = self.sock.umem.take_buf(bid16) else {
                self.take_mismatch += 1;
                self.rx_slots.on_return(bid16);
                self.rx_recycle.push(bid16);
                continue;
            };
            let decoded = match self.sock.umem.slice(desc.addr, len) {
                Some(frame) => xdp_pkt::decode_udp(frame, expected_port, verify_v4),
                None => Err(xdp_pkt::PktError::Truncated),
            };
            match decoded {
                Ok(dec) => {
                    self.rx_slots.on_handout(bid16);
                    self.neighbors.learn(dec.src.ip(), dec.src_mac);
                    buf.set_len(off + dec.payload_offset + dec.payload_len);
                    let owned = OwnedRecv::new_at(buf, off + dec.payload_offset);
                    self.received_packets += 1;
                    self.metrics.recv_served.fetch_add(1, Ordering::Relaxed);
                    return Ok(Some((owned, dec.src)));
                }
                Err(_) => {
                    drop(buf);
                    self.rx_slots.on_return(bid16);
                    self.rx_recycle.push(bid16);
                    self.rx_errors_count += 1;
                    self.rx_last_errno = libc::EBADMSG;
                }
            }
        }
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        match h.into_buf_or_vec() {
            Ok(buf) => {
                let bid = buf.bid();
                drop(buf);
                self.rx_slots.on_return(bid);
                self.rx_recycle.push(bid);
            }
            Err(Some(mut vec)) => {
                if vec.capacity() > self.jumbo_scratch.capacity() {
                    vec.clear();
                    self.jumbo_scratch = vec;
                }
            }
            Err(None) => {}
        }
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        Some(self.drop_queue.clone())
    }

    fn sent_packets(&self) -> usize {
        self.sent_packets
    }

    fn received_packets(&self) -> usize {
        self.received_packets
    }

    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        (
            self.tx_failed_count,
            self.tx_last_errno,
            self.tx_last_bytes,
            self.tx_last_segs,
        )
    }

    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        let drop_q = self.drop_queue.len();
        (
            0,
            self.rx_recycle.len(),
            drop_q,
            self.sock.umem.free_bufs(),
            self.rx_slots.posted(),
        )
    }

    fn rx_errors(&self) -> (u64, i32) {
        (self.rx_errors_count, self.rx_last_errno)
    }

    fn take_mismatch(&self) -> u64 {
        self.take_mismatch
    }

    fn slot_rejections(&self) -> (u64, u64, u64) {
        (
            self.rx_slots.double_returns,
            self.rx_slots.unposted_completions,
            self.take_mismatch,
        )
    }

    fn recv_queue_bytes(&self) -> usize {
        let avail = self.sock.rx.available();
        (avail as usize).saturating_mul(self.path_mtu as usize)
    }

    fn recv_fill_permille(&self) -> u32 {
        let avail = self.sock.rx.available();
        if self.rx_count == 0 {
            return 0;
        }
        ((avail as u64 * 1000) / self.rx_count as u64).min(1000) as u32
    }

    fn shared_ring(&self) -> Option<Arc<laneio::Ring>> {
        Some(Arc::clone(&self.ring))
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        self.reap_lane_cq()?;
        if self.tx_pending_submit > 0 {
            self.submit_tx()?;
        } else if self.sock.tx.pending_for_kernel() > 0 {
            let _ = self.sock.kick_tx();
        }
        self.reap_fill_returns();
        if self.has_xsk_pending() {
            return Ok(1);
        }
        self.ensure_poll_armed();
        let n = self
            .ring
            .wait_at(1, cap_us, laneio::enters::BEARER_WAIT)?;
        self.reap_lane_cq()?;
        Ok(n)
    }

    fn reap_foreign(&mut self) -> io::Result<()> {
        self.reap_lane_cq()
    }

    fn metrics(&self) -> [u64; 6] {
        self.metrics.snapshot()
    }
}

// SAFETY: `AfXdpBearer` is lane-thread-confined by reactor discipline.
// All `laneio::Source` methods that take `&self` only touch `self.ring`
// (`Arc<laneio::Ring>`, which is `Send + Sync`) and plain scalar state;
// ring/UMEM mutations always require `&mut self`.
unsafe impl Sync for AfXdpBearer {}

impl laneio::Source for AfXdpBearer {
    fn domain(&self) -> u16 {
        laneio::DOMAIN_NETWORK
    }

    unsafe fn push_sqe(&self, entry: io_uring::squeue::Entry) -> bool {
        unsafe { self.ring.push_for(laneio::DOMAIN_NETWORK, entry) }
    }

    unsafe fn push_sqes(&self, entries: &mut Vec<io_uring::squeue::Entry>) -> usize {
        self.ring.push_many_for(laneio::DOMAIN_NETWORK, entries)
    }

    fn submit(&self) -> io::Result<usize> {
        self.ring.submit_at(laneio::enters::SUBMIT_TX)
    }

    fn take_completions(&self, out: &mut Vec<(u64, i32)>) {
        self.ring.take(laneio::DOMAIN_NETWORK, out)
    }

    fn has_work(&self) -> bool {
        self.ring.pending(laneio::DOMAIN_NETWORK)
            || !self.rx_recycle.is_empty()
            || self.tx_pending_submit > 0
            || self.tx_in_flight > 0
    }

    fn has_queued(&self) -> bool {
        self.ring.queued_of(laneio::DOMAIN_NETWORK) > 0 || self.has_work()
    }

    fn enters_json(&self) -> Option<String> {
        Some(laneio::enters::json(&self.ring.enters_snapshot()))
    }
}

#[cfg(test)]
#[path = "af_xdp_tests.rs"]
mod tests;
