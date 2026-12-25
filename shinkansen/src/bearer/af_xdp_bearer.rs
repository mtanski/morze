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

use std::collections::VecDeque;
use std::ffi::CStr;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::os::unix::io::RawFd;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use io_uring::{opcode, types};
use reactor_core::buf::SlotTable;
use rustc_hash::FxHashMap;

use super::af_xdp::{
    raise_memlock, AfXdpError, UmemConfig, XdpBindMode, XdpDesc, XdpSocket,
};
use super::metrics::BearerMetrics;
use super::xdp_pkt;
use super::{Bearer, Capabilities, OwnedRecv, RecycleQueue};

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

/// Positive cache TTL for `/proc/net/arp` entries.
const ARP_CACHE_TTL: Duration = Duration::from_secs(10);
/// Minimum interval between `/proc/net/arp` refreshes (also bounds how
/// long an inline fast-path entry from `self.cache` is served before
/// re-checking `/proc/net/arp`).
const ARP_REFRESH_FLOOR: Duration = Duration::from_secs(1);

/// Shorter `/proc/net/arp` refresh floor when an ARP probe is pending
/// for the requested IP.
const ARP_PENDING_REFRESH_FLOOR: Duration = Duration::from_millis(50);

/// Minimum interval between kernel-assisted ARP/NDP probe datagrams
/// sent for a given peer IP.
const ARP_PROBE_INTERVAL: Duration = Duration::from_secs(1);

/// Neighbor / MAC resolver for outbound Ethernet headers.
///
/// Lookup order (R47): static table -> cached `/proc/net/arp` ->
/// dynamically learned cache.
#[derive(Clone, Debug, Default)]
pub struct NeighborResolver {
    static_table: FxHashMap<IpAddr, [u8; 6]>,
    arp_cache: FxHashMap<Ipv4Addr, ([u8; 6], Instant)>,
    arp_last_refresh: Option<Instant>,
    arp_last_probe: FxHashMap<IpAddr, Instant>,
    cache: FxHashMap<IpAddr, [u8; 6]>,
    /// 1-entry inline fast-path cache: `(ip, mac, from_learned, inserted_at)`.
    last: Option<(IpAddr, [u8; 6], bool, Instant)>,
}

impl NeighborResolver {
    /// Create a resolver seeded with optional static `(ip, mac)` entries.
    pub fn new(static_entries: &[(IpAddr, [u8; 6])]) -> Self {
        let mut static_table = FxHashMap::default();
        for &(ip, mac) in static_entries {
            static_table.insert(ip, mac);
        }
        Self {
            static_table,
            arp_cache: FxHashMap::default(),
            arp_last_refresh: None,
            arp_last_probe: FxHashMap::default(),
            cache: FxHashMap::default(),
            last: None,
        }
    }

    /// Return `true` (and record `now`) if a kernel-assisted ARP/NDP
    /// probe should be emitted for `ip`, rate-limited to 1 probe/sec
    /// per IP.
    pub fn should_probe_arp(&mut self, ip: IpAddr, now: Instant) -> bool {
        let can_probe = match self.arp_last_probe.get(&ip) {
            None => true,
            Some(&last) => now.saturating_duration_since(last) >= ARP_PROBE_INTERVAL,
        };
        if can_probe {
            self.arp_last_probe.insert(ip, now);
            true
        } else {
            false
        }
    }

    /// Insert or update a static neighbor entry.
    pub fn insert_static(&mut self, ip: IpAddr, mac: [u8; 6]) {
        self.static_table.insert(ip, mac);
        if matches!(self.last, Some((last_ip, _, _, _)) if last_ip == ip) {
            self.last = None;
        }
    }

    /// Learn a neighbor MAC dynamically (e.g. from an inbound frame).
    ///
    /// Only updates `self.cache` and invalidates `self.last` if `self.last`
    /// is a learned entry for `ip`, so it never overrides `static_table`
    /// or `arp_cache` (R47).
    pub fn learn(&mut self, ip: IpAddr, mac: [u8; 6]) {
        if mac != [0u8; 6] {
            if self.cache.get(&ip) == Some(&mac) {
                return;
            }
            self.cache.insert(ip, mac);
            if matches!(self.last, Some((last_ip, _, true, _)) if last_ip == ip) {
                self.last = None;
            }
        }
    }

    /// Resolve `ip` to its next-hop Ethernet MAC address.
    ///
    /// Prefers static entries, then the cached kernel `/proc/net/arp`
    /// table (so unsolicited inbound frames cannot hijack a known IPv4
    /// neighbor), and finally the dynamically learned cache (R47).
    pub fn resolve(&mut self, ip: IpAddr) -> io::Result<[u8; 6]> {
        self.resolve_at(ip, Instant::now(), || {
            std::fs::read_to_string("/proc/net/arp")
        })
    }

    fn resolve_at(
        &mut self,
        ip: IpAddr,
        now: Instant,
        read_arp: impl FnOnce() -> io::Result<String>,
    ) -> io::Result<[u8; 6]> {
        if let Some((last_ip, mac, from_learned, ts)) = self.last {
            if last_ip == ip {
                let ttl = if from_learned {
                    ARP_REFRESH_FLOOR
                } else {
                    ARP_CACHE_TTL
                };
                if now.saturating_duration_since(ts) < ttl {
                    return Ok(mac);
                }
                self.last = None;
            }
        }
        if let Some(&mac) = self.static_table.get(&ip) {
            self.last = Some((ip, mac, false, now));
            return Ok(mac);
        }
        if let IpAddr::V4(v4) = ip {
            if let Some((mac, ts)) = self.lookup_arp(v4, now, read_arp) {
                self.last = Some((ip, mac, false, ts));
                return Ok(mac);
            }
        }
        if let Some(&mac) = self.cache.get(&ip) {
            self.last = Some((ip, mac, true, now));
            return Ok(mac);
        }
        Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("no neighbor MAC entry for {ip}"),
        ))
    }

    fn lookup_arp(
        &mut self,
        v4: Ipv4Addr,
        now: Instant,
        read_arp: impl FnOnce() -> io::Result<String>,
    ) -> Option<([u8; 6], Instant)> {
        if let Some(&(mac, ts)) = self.arp_cache.get(&v4) {
            if now.saturating_duration_since(ts) < ARP_CACHE_TTL {
                return Some((mac, ts));
            }
        }
        let refresh_floor = if self.arp_last_probe.contains_key(&IpAddr::V4(v4)) {
            ARP_PENDING_REFRESH_FLOOR
        } else {
            ARP_REFRESH_FLOOR
        };
        let can_refresh = match self.arp_last_refresh {
            None => true,
            Some(last) => now.saturating_duration_since(last) >= refresh_floor,
        };
        if can_refresh {
            match read_arp() {
                Ok(content) => self.refresh_arp_from_content(&content, now),
                Err(_) => self.arp_last_refresh = Some(now),
            }
            if let Some(&(mac, ts)) = self.arp_cache.get(&v4) {
                if now.saturating_duration_since(ts) < ARP_CACHE_TTL {
                    return Some((mac, ts));
                }
            }
        }
        None
    }

    fn refresh_arp_from_content(&mut self, content: &str, now: Instant) {
        self.arp_cache.clear();
        for line in content.lines().skip(1) {
            if let Some((ip, mac)) = parse_proc_net_arp_entry(line) {
                self.arp_cache.insert(ip, (mac, now));
                self.arp_last_probe.remove(&IpAddr::V4(ip));
            }
        }
        self.arp_last_refresh = Some(now);
        // Drop any cached non-static entry so a newly loaded ARP entry
        // takes effect immediately (R47).
        self.last = None;
    }
}

/// Parse one data line from Linux `/proc/net/arp`, returning `(ip, mac)`
/// if it is valid and has a non-zero (complete) flags field.
fn parse_proc_net_arp_entry(line: &str) -> Option<(Ipv4Addr, [u8; 6])> {
    let mut fields = line.split_whitespace();
    let ip_str = fields.next()?;
    let _hw_type = fields.next()?;
    let flags_str = fields.next()?;
    let mac_str = fields.next()?;
    let ip: Ipv4Addr = ip_str.parse().ok()?;
    let flags = u32::from_str_radix(flags_str.trim_start_matches("0x"), 16).ok()?;
    if flags == 0 {
        return None;
    }
    Some((ip, parse_mac(mac_str)?))
}

/// Parse one data line from Linux `/proc/net/arp`, returning the MAC if
/// it matches `target` and has a non-zero (complete) flags field.
///
/// Format:
/// `IP address  HW type  Flags  HW address         Mask  Device`
pub fn parse_proc_net_arp_line(line: &str, target: Ipv4Addr) -> Option<[u8; 6]> {
    parse_proc_net_arp_entry(line)
        .filter(|(ip, _)| *ip == target)
        .map(|(_, mac)| mac)
}

/// Parse a colon-separated Ethernet MAC address (`aa:bb:cc:dd:ee:ff`).
fn parse_mac(s: &str) -> Option<[u8; 6]> {
    let mut out = [0u8; 6];
    let mut parts = s.split(':');
    for byte in &mut out {
        let p = parts.next()?;
        *byte = u8::from_str_radix(p, 16).ok()?;
    }
    if parts.next().is_some() {
        return None;
    }
    Some(out)
}

/// Look up `(ifindex, mac, ifname)` for the interface carrying `ip`
/// using `libc::getifaddrs`.
pub fn ifindex_for_ip(ip: IpAddr) -> Result<(u32, [u8; 6], String), AfXdpError> {
    let mut addrs: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut addrs) } != 0 {
        return Err(AfXdpError::InterfaceLookupFailed {
            ip,
            source: io::Error::last_os_error(),
        });
    }
    struct Guard(*mut libc::ifaddrs);
    impl Drop for Guard {
        fn drop(&mut self) {
            unsafe { libc::freeifaddrs(self.0) };
        }
    }
    let _guard = Guard(addrs);

    let mut matched_name: Option<String> = None;
    let mut cur = addrs;
    while !cur.is_null() {
        let ifa = unsafe { &*cur };
        if !ifa.ifa_addr.is_null() && !ifa.ifa_name.is_null() {
            let family = unsafe { (*ifa.ifa_addr).sa_family as libc::c_int };
            let matches = match (ip, family) {
                (IpAddr::V4(want), libc::AF_INET) => {
                    let sin = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in>()) };
                    Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr)) == want
                }
                (IpAddr::V6(want), libc::AF_INET6) => {
                    let sin6 = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in6>()) };
                    std::net::Ipv6Addr::from(sin6.sin6_addr.s6_addr) == want
                }
                _ => false,
            };
            if matches {
                let name = unsafe { CStr::from_ptr(ifa.ifa_name) }
                    .to_string_lossy()
                    .into_owned();
                matched_name = Some(name);
                break;
            }
        }
        cur = ifa.ifa_next;
    }

    let ifname = matched_name.ok_or_else(|| AfXdpError::InterfaceLookupFailed {
        ip,
        source: io::Error::new(
            io::ErrorKind::NotFound,
            format!("no interface has address {ip}"),
        ),
    })?;

    let c_name = std::ffi::CString::new(ifname.as_str()).map_err(|e| {
        AfXdpError::InterfaceLookupFailed {
            ip,
            source: io::Error::new(io::ErrorKind::InvalidInput, e),
        }
    })?;
    let ifindex = unsafe { libc::if_nametoindex(c_name.as_ptr()) };
    if ifindex == 0 {
        return Err(AfXdpError::InterfaceLookupFailed {
            ip,
            source: io::Error::last_os_error(),
        });
    }

    // Second pass: read hardware MAC from the matching AF_PACKET entry.
    let mut mac = [0u8; 6];
    let mut cur = addrs;
    while !cur.is_null() {
        let ifa = unsafe { &*cur };
        if !ifa.ifa_addr.is_null() && !ifa.ifa_name.is_null() {
            let family = unsafe { (*ifa.ifa_addr).sa_family as libc::c_int };
            if family == libc::AF_PACKET {
                let name = unsafe { CStr::from_ptr(ifa.ifa_name) }.to_string_lossy();
                if name == ifname {
                    let sll = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_ll>()) };
                    if sll.sll_halen == 6 {
                        mac.copy_from_slice(&sll.sll_addr[..6]);
                    }
                    break;
                }
            }
        }
        cur = ifa.ifa_next;
    }

    Ok((ifindex, mac, ifname))
}

// ---------------------------------------------------------------------------
// Minimal XDP BPF redirect helper (`BPF_MAP_TYPE_XSKMAP`)
// ---------------------------------------------------------------------------

const BPF_MAP_CREATE: libc::c_long = 0;
const BPF_MAP_UPDATE_ELEM: libc::c_long = 2;
const BPF_PROG_LOAD: libc::c_long = 5;
const BPF_LINK_CREATE: libc::c_long = 28;
const BPF_MAP_TYPE_XSKMAP: u32 = 17;
const BPF_PROG_TYPE_XDP: u32 = 6;
const BPF_XDP: u32 = 37;
const BPF_ANY: u64 = 0;
/// `<linux/if_link.h>`: force generic (SKB) XDP attach mode.
pub const XDP_FLAGS_SKB_MODE: u32 = 1 << 1;

/// XDP program attach mode recorded by [`XskMapProgram`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XdpAttachMode {
    /// Native / driver-mode XDP (`link_create.flags = 0`).
    Native,
    /// Generic / SKB-mode XDP (`link_create.flags = XDP_FLAGS_SKB_MODE`).
    Skb,
}

fn should_fallback_to_skb(errno: Option<i32>) -> bool {
    matches!(
        errno,
        Some(libc::ERANGE) | Some(libc::EOPNOTSUPP) | Some(libc::EINVAL)
    )
}

fn map_bpf_io_error(op: &'static str, source: io::Error) -> AfXdpError {
    match source.raw_os_error() {
        Some(libc::EPERM) | Some(libc::EACCES) => AfXdpError::PermissionDenied(source),
        _ => AfXdpError::BpfAttachFailed { op, source },
    }
}

fn attach_link_with_fallback<F>(mut try_attach: F) -> Result<(RawFd, XdpAttachMode), AfXdpError>
where
    F: FnMut(u32) -> io::Result<RawFd>,
{
    match try_attach(0) {
        Ok(fd) => Ok((fd, XdpAttachMode::Native)),
        Err(e) => {
            if matches!(e.raw_os_error(), Some(libc::EPERM) | Some(libc::EACCES)) {
                return Err(AfXdpError::PermissionDenied(e));
            }
            if !should_fallback_to_skb(e.raw_os_error()) {
                return Err(AfXdpError::BpfAttachFailed {
                    op: "BPF_LINK_CREATE(BPF_XDP)",
                    source: e,
                });
            }
            let fd = try_attach(XDP_FLAGS_SKB_MODE)
                .map_err(|e2| map_bpf_io_error("BPF_LINK_CREATE(BPF_XDP, SKB_MODE)", e2))?;
            Ok((fd, XdpAttachMode::Skb))
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
struct BpfInsn {
    code: u8,
    regs: u8, // dst_reg (low 4 bits) | src_reg (high 4 bits)
    off: i16,
    imm: i32,
}

impl BpfInsn {
    const fn new(code: u8, dst: u8, src: u8, off: i16, imm: i32) -> Self {
        Self {
            code,
            regs: (dst & 0x0f) | ((src & 0x0f) << 4),
            off,
            imm,
        }
    }
}

/// Handle owning a minimal `BPF_MAP_TYPE_XSKMAP` + XDP redirect program
/// attached via `bpf_link`. Dropping this handle closes the link fd
/// (detaching XDP from the interface), then the program and map fds.
pub struct XskMapProgram {
    link_fd: RawFd,
    prog_fd: RawFd,
    map_fd: RawFd,
    ifindex: u32,
    queue_id: u32,
    max_entries: u32,
    attach_mode: XdpAttachMode,
}

/// Alias for [`XskMapProgram`], shared across multi-lane [`AfXdpBearer`] instances.
pub type XdpRedirectHandle = XskMapProgram;

/// Effective IPv4 UDP RX checksum verification setting.
///
/// Generic/SKB XDP and `XDP_COPY` (e.g. Linux `veth` with
/// `tx-checksum-ip-generic`) can deliver `CHECKSUM_PARTIAL` frames whose
/// UDP checksum field holds only the pseudo-header partial sum rather
/// than the finalized RFC 768 checksum. Only enforce software IPv4 UDP
/// checksum verification on `ZeroCopy` + `Native` XDP paths.
fn effective_verify_ipv4_udp_checksum(
    requested: bool,
    bind_mode: XdpBindMode,
    attach_mode: XdpAttachMode,
) -> bool {
    requested && bind_mode == XdpBindMode::ZeroCopy && attach_mode == XdpAttachMode::Native
}

/// Build an eBPF XDP program that redirects `(key -> xsk_fd)` from
/// `map_fd` via `bpf_redirect_map`.
///
/// When `dst_port` is `Some(port)`, only untagged or single-802.1Q
/// IPv4/IPv6 UDP packets addressed to `port` are redirected; all other
/// traffic (ARP, ICMP, neighbor discovery, other UDP ports, TCP) returns
/// `XDP_PASS` so the host network stack keeps functioning normally.
///
/// When `lanes > 1` (power of two), the `XSKMAP` key is
/// `udp_payload[16] & (lanes - 1)` (the `shinkansen` wire v2 `session_id`
/// low byte), with a bounds check `udp_payload + 17 <= data_end` falling
/// back to `XDP_PASS`. For `lanes == 1`, the key is `ctx->rx_queue_index`.
fn build_xdp_redirect_prog(map_fd: RawFd, dst_port: Option<u16>, lanes: u32) -> Vec<BpfInsn> {
    let Some(port) = dst_port else {
        return vec![
            BpfInsn::new(0x61, 2, 1, 16, 0), // r2 = ctx->rx_queue_index
            BpfInsn::new(0x18, 1, 1, 0, map_fd), // lddw r1, map_fd (BPF_PSEUDO_MAP_FD)
            BpfInsn::new(0x00, 0, 0, 0, 0), // lddw second slot
            BpfInsn::new(0xb7, 3, 0, 0, 2), // r3 = XDP_PASS
            BpfInsn::new(0x85, 0, 0, 0, 51), // call bpf_redirect_map
            BpfInsn::new(0x95, 0, 0, 0, 0), // exit
        ];
    };

    let eth_ipv4_be = u16::from_ne_bytes(xdp_pkt::ETH_P_IP.to_be_bytes()) as i32;
    let eth_ipv6_be = u16::from_ne_bytes(xdp_pkt::ETH_P_IPV6.to_be_bytes()) as i32;
    let eth_vlan_be = u16::from_ne_bytes(xdp_pkt::ETH_P_8021Q.to_be_bytes()) as i32;
    let port_be = u16::from_ne_bytes(port.to_be_bytes()) as i32;

    let mut prog = Vec::with_capacity(48);
    let mut fixups: Vec<(usize, &'static str)> = Vec::new();
    let emit_jmp = |prog: &mut Vec<BpfInsn>,
                    fixups: &mut Vec<(usize, &'static str)>,
                    code: u8,
                    dst: u8,
                    src: u8,
                    imm: i32,
                    label: &'static str| {
        let idx = prog.len();
        prog.push(BpfInsn::new(code, dst, src, 0, imm));
        fixups.push((idx, label));
    };

    // r4 = ctx->data, r5 = ctx->data_end
    prog.push(BpfInsn::new(0x61, 4, 1, 0, 0));
    prog.push(BpfInsn::new(0x61, 5, 1, 4, 0));
    // Bounds check Ethernet header (14 B).
    prog.push(BpfInsn::new(0xbf, 3, 4, 0, 0)); // r3 = r4
    prog.push(BpfInsn::new(0x07, 3, 0, 0, 14)); // r3 += 14
    emit_jmp(&mut prog, &mut fixups, 0x2d, 3, 5, 0, "pass"); // if r3 > r5 goto pass

    // r0 = ethertype (network byte order as raw u16), r4 = l3_ptr.
    prog.push(BpfInsn::new(0x69, 0, 4, 12, 0));
    prog.push(BpfInsn::new(0x07, 4, 0, 0, 14));

    // Optional single 802.1Q VLAN tag.
    emit_jmp(&mut prog, &mut fixups, 0x55, 0, 0, eth_vlan_be, "check_l3");
    prog.push(BpfInsn::new(0xbf, 3, 4, 0, 0));
    prog.push(BpfInsn::new(0x07, 3, 0, 0, 4));
    emit_jmp(&mut prog, &mut fixups, 0x2d, 3, 5, 0, "pass");
    prog.push(BpfInsn::new(0x69, 0, 4, 2, 0));
    prog.push(BpfInsn::new(0x07, 4, 0, 0, 4));

    // check_l3:
    let check_l3 = prog.len();
    emit_jmp(&mut prog, &mut fixups, 0x15, 0, 0, eth_ipv4_be, "parse_v4");
    emit_jmp(&mut prog, &mut fixups, 0x15, 0, 0, eth_ipv6_be, "parse_v6");
    emit_jmp(&mut prog, &mut fixups, 0x05, 0, 0, 0, "pass");

    // parse_v4:
    let parse_v4 = prog.len();
    prog.push(BpfInsn::new(0xbf, 3, 4, 0, 0));
    prog.push(BpfInsn::new(0x07, 3, 0, 0, 20));
    emit_jmp(&mut prog, &mut fixups, 0x2d, 3, 5, 0, "pass");
    prog.push(BpfInsn::new(0x71, 0, 4, 9, 0)); // r0 = ip->protocol
    emit_jmp(
        &mut prog,
        &mut fixups,
        0x55,
        0,
        0,
        xdp_pkt::IPPROTO_UDP as i32,
        "pass",
    );
    prog.push(BpfInsn::new(0x71, 0, 4, 0, 0)); // r0 = ver_ihl
    prog.push(BpfInsn::new(0x57, 0, 0, 0, 0x0f)); // r0 &= 0x0f
    prog.push(BpfInsn::new(0x67, 0, 0, 0, 2)); // r0 <<= 2 (0..60)
    emit_jmp(&mut prog, &mut fixups, 0xa5, 0, 0, 20, "pass"); // BPF_JLT: if r0 < 20 goto pass
    prog.push(BpfInsn::new(0x0f, 4, 0, 0, 0)); // r4 += r0 (udp_ptr)
    prog.push(BpfInsn::new(0xbf, 3, 4, 0, 0));
    prog.push(BpfInsn::new(0x07, 3, 0, 0, 8));
    emit_jmp(&mut prog, &mut fixups, 0x2d, 3, 5, 0, "pass");
    prog.push(BpfInsn::new(0x69, 0, 4, 2, 0)); // r0 = udp->dest
    if lanes <= 1 {
        emit_jmp(&mut prog, &mut fixups, 0x15, 0, 0, port_be, "redirect");
    } else {
        // Check host-endian port in [port, port + lanes).
        prog.push(BpfInsn::new(0xdc, 0, 0, 0, 16)); // r0 = be16(r0)
        emit_jmp(&mut prog, &mut fixups, 0xa5, 0, 0, port as i32, "pass"); // if r0 < port goto pass
        emit_jmp(
            &mut prog,
            &mut fixups,
            0xa5,
            0,
            0,
            port.saturating_add(lanes as u16) as i32,
            "redirect",
        ); // if r0 < port + lanes goto redirect
    }
    emit_jmp(&mut prog, &mut fixups, 0x05, 0, 0, 0, "pass");

    // parse_v6:
    let parse_v6 = prog.len();
    prog.push(BpfInsn::new(0xbf, 3, 4, 0, 0));
    prog.push(BpfInsn::new(0x07, 3, 0, 0, 48)); // 40 B IPv6 + 8 B UDP
    emit_jmp(&mut prog, &mut fixups, 0x2d, 3, 5, 0, "pass");
    prog.push(BpfInsn::new(0x71, 0, 4, 6, 0)); // r0 = ip6->nexthdr
    emit_jmp(
        &mut prog,
        &mut fixups,
        0x55,
        0,
        0,
        xdp_pkt::IPPROTO_UDP as i32,
        "pass",
    );
    prog.push(BpfInsn::new(0x69, 0, 4, 42, 0)); // r0 = udp->dest (40 + 2)
    prog.push(BpfInsn::new(0x07, 4, 0, 0, 40)); // r4 = udp_ptr
    if lanes <= 1 {
        emit_jmp(&mut prog, &mut fixups, 0x15, 0, 0, port_be, "redirect");
    } else {
        prog.push(BpfInsn::new(0xdc, 0, 0, 0, 16)); // r0 = be16(r0)
        emit_jmp(&mut prog, &mut fixups, 0xa5, 0, 0, port as i32, "pass");
        emit_jmp(
            &mut prog,
            &mut fixups,
            0xa5,
            0,
            0,
            port.saturating_add(lanes as u16) as i32,
            "redirect",
        );
    }
    emit_jmp(&mut prog, &mut fixups, 0x05, 0, 0, 0, "pass");

    // redirect:
    let redirect = prog.len();
    let _ = lanes;
    prog.push(BpfInsn::new(0x61, 2, 1, 16, 0)); // r2 = ctx->rx_queue_index
    prog.push(BpfInsn::new(0x18, 1, 1, 0, map_fd)); // lddw r1, map_fd
    prog.push(BpfInsn::new(0x00, 0, 0, 0, 0)); // lddw second slot
    prog.push(BpfInsn::new(0xb7, 3, 0, 0, 2)); // r3 = XDP_PASS
    prog.push(BpfInsn::new(0x85, 0, 0, 0, 51)); // call bpf_redirect_map
    prog.push(BpfInsn::new(0x95, 0, 0, 0, 0)); // exit

    // pass:
    let pass = prog.len();
    prog.push(BpfInsn::new(0xb7, 0, 0, 0, 2)); // r0 = XDP_PASS
    prog.push(BpfInsn::new(0x95, 0, 0, 0, 0)); // exit

    for (idx, label) in fixups {
        let target = match label {
            "check_l3" => check_l3,
            "parse_v4" => parse_v4,
            "parse_v6" => parse_v6,
            "redirect" => redirect,
            "pass" => pass,
            other => panic!("unknown BPF label {other}"),
        };
        prog[idx].off = (target as isize - idx as isize - 1) as i16;
    }

    prog
}

impl XskMapProgram {
    /// Create a single-entry (or `queue_id + 1`-entry) `BPF_MAP_TYPE_XSKMAP`,
    /// insert `(queue_id -> xsk_fd)`, load a minimal XDP redirect program,
    /// and attach it to `ifindex` via `BPF_LINK_CREATE`.
    ///
    /// Returns a typed [`AfXdpError::BpfAttachFailed`] or
    /// [`AfXdpError::PermissionDenied`] when unprivileged or unsupported.
    pub fn attach(ifindex: u32, queue_id: u32, xsk_fd: RawFd) -> Result<Self, AfXdpError> {
        Self::attach_port(ifindex, queue_id, xsk_fd, None)
    }

    /// Like [`Self::attach`], but when `dst_port` is `Some(port)` the XDP
    /// program only redirects IPv4/IPv6 UDP packets addressed to `port`
    /// and passes all other traffic (ARP, ICMP, TCP, other UDP ports) to
    /// the kernel network stack.
    pub fn attach_port(
        ifindex: u32,
        queue_id: u32,
        xsk_fd: RawFd,
        dst_port: Option<u16>,
    ) -> Result<Self, AfXdpError> {
        let max_entries = queue_id.checked_add(1).ok_or(AfXdpError::InvalidConfig(
            "queue_id overflow for XSKMAP",
        ))?;
        let prog = Self::attach_with_map(ifindex, queue_id, max_entries, 1, dst_port)?;
        prog.update_xsk(queue_id, xsk_fd)?;
        Ok(prog)
    }

    /// Create a multi-lane `BPF_MAP_TYPE_XSKMAP` with `max_entries = lanes`,
    /// load an XDP redirect program that steers packets by
    /// `udp_payload[16] & (lanes - 1)` when `lanes > 1`, and attach it to
    /// `ifindex`. Callers then register each lane socket via
    /// [`Self::update_xsk`].
    pub fn attach_multilane(
        ifindex: u32,
        lanes: u32,
        dst_port: Option<u16>,
    ) -> Result<Self, AfXdpError> {
        if lanes == 0 || !lanes.is_power_of_two() || lanes > 16 {
            return Err(AfXdpError::InvalidConfig(
                "lanes must be a power of two in 1..=16",
            ));
        }
        Self::attach_with_map(ifindex, 0, lanes, lanes, dst_port)
    }

    /// Insert or update `XSKMAP[key] = xsk_fd`.
    pub fn update_xsk(&self, key: u32, xsk_fd: RawFd) -> Result<(), AfXdpError> {
        if key >= self.max_entries {
            return Err(AfXdpError::InvalidConfig("XSKMAP key out of bounds"));
        }
        let val: u32 = xsk_fd as u32;
        let mut upd_attr = [0u64; 8];
        unsafe {
            let p = upd_attr.as_mut_ptr().cast::<u8>();
            p.cast::<u32>().write(self.map_fd as u32); // map_fd @ 0
            p.add(8).cast::<u64>().write(&key as *const u32 as u64); // key @ 8
            p.add(16).cast::<u64>().write(&val as *const u32 as u64); // value @ 16
            p.add(24).cast::<u64>().write(BPF_ANY); // flags @ 24
        }
        sys_bpf(
            BPF_MAP_UPDATE_ELEM,
            upd_attr.as_ptr().cast::<libc::c_void>(),
            32,
            "BPF_MAP_UPDATE_ELEM(XSKMAP)",
        )?;
        Ok(())
    }

    fn attach_with_map(
        ifindex: u32,
        queue_id: u32,
        max_entries: u32,
        lanes: u32,
        dst_port: Option<u16>,
    ) -> Result<Self, AfXdpError> {
        // 1. BPF_MAP_CREATE (BPF_MAP_TYPE_XSKMAP, key=u32, val=u32 xsk_fd).
        let mut map_attr = [0u64; 16];
        unsafe {
            let p = map_attr.as_mut_ptr().cast::<u8>();
            p.cast::<u32>().write(BPF_MAP_TYPE_XSKMAP); // map_type @ 0
            p.add(4).cast::<u32>().write(4); // key_size @ 4
            p.add(8).cast::<u32>().write(4); // value_size @ 8
            p.add(12).cast::<u32>().write(max_entries); // max_entries @ 12
        }
        let map_fd = sys_bpf(
            BPF_MAP_CREATE,
            map_attr.as_ptr().cast::<libc::c_void>(),
            48,
            "BPF_MAP_CREATE(XSKMAP)",
        )?;

        let mut guard = Self {
            link_fd: -1,
            prog_fd: -1,
            map_fd,
            ifindex,
            queue_id,
            max_entries,
            attach_mode: XdpAttachMode::Native,
        };

        // 2. XDP redirect program (filtered to `dst_port` when specified
        //    so ARP/ICMP/other traffic stays on the kernel stack).
        //    Request `BPF_F_XDP_HAS_FRAGS` (prog_flags @ 44) so multi-buffer
        //    jumbo packets (`XDP_USE_SG`) can be redirected; fall back to 0
        //    on older kernels that return EINVAL.
        const BPF_F_XDP_HAS_FRAGS: u32 = 1 << 5;
        let prog = build_xdp_redirect_prog(map_fd, dst_port, lanes);
        let license = b"Dual BSD/GPL\0";
        let mut prog_attr = [0u64; 24];
        unsafe {
            let p = prog_attr.as_mut_ptr().cast::<u8>();
            p.cast::<u32>().write(BPF_PROG_TYPE_XDP); // prog_type @ 0
            p.add(4).cast::<u32>().write(prog.len() as u32); // insn_cnt @ 4
            p.add(8).cast::<u64>().write(prog.as_ptr() as u64); // insns @ 8
            p.add(16).cast::<u64>().write(license.as_ptr() as u64); // license @ 16
            p.add(44).cast::<u32>().write(BPF_F_XDP_HAS_FRAGS); // prog_flags @ 44
        }
        let prog_fd = match sys_bpf(
            BPF_PROG_LOAD,
            prog_attr.as_ptr().cast::<libc::c_void>(),
            128,
            "BPF_PROG_LOAD(XDP)",
        ) {
            Ok(fd) => fd,
            Err(AfXdpError::BpfAttachFailed { ref source, .. })
                if source.raw_os_error() == Some(libc::EINVAL) =>
            {
                unsafe {
                    prog_attr.as_mut_ptr().cast::<u8>().add(44).cast::<u32>().write(0);
                }
                sys_bpf(
                    BPF_PROG_LOAD,
                    prog_attr.as_ptr().cast::<libc::c_void>(),
                    128,
                    "BPF_PROG_LOAD(XDP)",
                )?
            }
            Err(e) => return Err(e),
        };
        guard.prog_fd = prog_fd;

        // 4. BPF_LINK_CREATE(BPF_XDP) on `ifindex`.
        //    Try native mode (flags = 0) first; on ERANGE/EOPNOTSUPP/EINVAL
        //    (e.g. veth or drivers without native XDP), fall back to
        //    XDP_FLAGS_SKB_MODE (generic XDP).
        let (link_fd, attach_mode) = attach_link_with_fallback(|flags| {
            let mut link_attr = [0u64; 8];
            unsafe {
                let p = link_attr.as_mut_ptr().cast::<u8>();
                p.cast::<u32>().write(prog_fd as u32); // prog_fd @ 0
                p.add(4).cast::<u32>().write(ifindex); // target_ifindex @ 4
                p.add(8).cast::<u32>().write(BPF_XDP); // attach_type @ 8
                p.add(12).cast::<u32>().write(flags); // flags @ 12
            }
            let rc = unsafe {
                libc::syscall(
                    libc::SYS_bpf,
                    BPF_LINK_CREATE,
                    link_attr.as_ptr().cast::<libc::c_void>(),
                    32 as libc::size_t,
                )
            };
            if rc < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(rc as RawFd)
            }
        })?;
        guard.link_fd = link_fd;
        guard.attach_mode = attach_mode;

        Ok(guard)
    }

    pub fn ifindex(&self) -> u32 {
        self.ifindex
    }

    pub fn queue_id(&self) -> u32 {
        self.queue_id
    }

    /// Which XDP attach mode (`Native` or `Skb`) succeeded.
    pub fn attach_mode(&self) -> XdpAttachMode {
        self.attach_mode
    }
}

impl Drop for XskMapProgram {
    fn drop(&mut self) {
        for fd in [self.link_fd, self.prog_fd, self.map_fd] {
            if fd >= 0 {
                unsafe { libc::close(fd) };
            }
        }
    }
}

fn sys_bpf(
    cmd: libc::c_long,
    attr: *const libc::c_void,
    size: libc::size_t,
    op: &'static str,
) -> Result<RawFd, AfXdpError> {
    let rc = unsafe { libc::syscall(libc::SYS_bpf, cmd, attr, size) };
    if rc < 0 {
        let e = io::Error::last_os_error();
        return Err(match e.raw_os_error() {
            Some(libc::EPERM) | Some(libc::EACCES) => AfXdpError::PermissionDenied(e),
            _ => AfXdpError::BpfAttachFailed { op, source: e },
        });
    }
    Ok(rc as RawFd)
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
    recycle_lock_missed: u64,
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

        Ok(Self::from_socket(
            sock,
            Some(Arc::new(xsk_prog)),
            ring,
            cfg.local,
            cfg.src_mac,
            NeighborResolver::new(&cfg.static_neighbors),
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
            let lane_local = SocketAddr::new(local.ip(), local.port() + lane_id as u16);
            bearers.push(Self::from_socket(
                sock,
                Some(Arc::clone(&xsk_prog)),
                ring,
                lane_local,
                src_mac,
                NeighborResolver::new(&base_cfg.static_neighbors),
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
            drop_queue: Arc::new(Mutex::new(VecDeque::new())),
            fill_scratch: Vec::with_capacity(64),
            cq_scratch: Vec::with_capacity(64),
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
            recycle_lock_missed: 0,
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
        match self.drop_queue.try_lock() {
            Ok(mut q) => {
                while let Some(buf) = q.pop_front() {
                    let bid = buf.bid();
                    drop(buf);
                    self.rx_slots.on_return(bid);
                    self.rx_recycle.push(bid);
                }
            }
            Err(_) => {
                self.recycle_lock_missed += 1;
            }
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
        if self.ring.push_for(laneio::DOMAIN_NETWORK, sqe) {
            self.poll_armed = true;
        }
    }
}

use std::sync::atomic::Ordering;

impl Bearer for AfXdpBearer {
    type Peer = SocketAddr;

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
        let n = src.len().min(buf.len());
        buf[..n].copy_from_slice(&src[..n]);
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
                // into a contiguous Vec and return every UMEM bid right away.
                let mut assembled = Vec::with_capacity(self.path_mtu as usize + 64);
                let mut cur_bid = bid16;
                let mut cur_addr = desc.addr;
                let mut cur_len = len;
                let mut more = true;
                let mut frags = 0usize;
                let mut failed = false;
                loop {
                    if let Some(frame) = self.sock.umem.slice(cur_addr, cur_len) {
                        assembled.extend_from_slice(frame);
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
                match xdp_pkt::decode_udp(&assembled, expected_port, verify_v4) {
                    Ok(dec) => {
                        self.neighbors.learn(dec.src.ip(), dec.src_mac);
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
        if let Some(buf) = h.try_into_buf() {
            let bid = buf.bid();
            drop(buf);
            self.rx_slots.on_return(bid);
            self.rx_recycle.push(bid);
        }
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        Some(Arc::clone(&self.drop_queue))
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
        let drop_q = self.drop_queue.try_lock().map(|g| g.len()).unwrap_or(0);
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

    fn recycle_lock_missed(&self) -> u64 {
        self.recycle_lock_missed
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

    fn push_sqe(&self, entry: io_uring::squeue::Entry) -> bool {
        self.ring.push_for(laneio::DOMAIN_NETWORK, entry)
    }

    fn push_sqes(&self, entries: &mut Vec<io_uring::squeue::Entry>) -> usize {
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
mod tests {
    use super::*;
    use crate::bearer::af_xdp::{ConsumerRing, ProducerRing, Umem};
    use std::net::SocketAddrV4;
    use std::sync::atomic::AtomicU32;

    const SRC_MAC: [u8; 6] = [0x02, 0x00, 0x00, 0x00, 0x00, 0x01];
    const DST_MAC: [u8; 6] = [0x02, 0x00, 0x00, 0x00, 0x00, 0x02];

    struct MockRing<T: Copy + Default> {
        prod: Box<AtomicU32>,
        cons: Box<AtomicU32>,
        flags: Box<AtomicU32>,
        entries: Box<[T]>,
    }

    impl<T: Copy + Default> MockRing<T> {
        fn new(size: u32) -> Self {
            Self {
                prod: Box::new(AtomicU32::new(0)),
                cons: Box::new(AtomicU32::new(0)),
                flags: Box::new(AtomicU32::new(0)),
                entries: vec![T::default(); size as usize].into_boxed_slice(),
            }
        }

        fn producer(&mut self) -> ProducerRing<T> {
            unsafe {
                ProducerRing::from_raw(
                    None,
                    &*self.prod,
                    &*self.cons,
                    &*self.flags,
                    self.entries.as_mut_ptr(),
                    self.entries.len() as u32,
                )
            }
        }

        fn consumer(&self) -> ConsumerRing<T> {
            unsafe {
                ConsumerRing::from_raw(
                    None,
                    &*self.prod,
                    &*self.cons,
                    self.entries.as_ptr(),
                    self.entries.len() as u32,
                )
            }
        }
    }

    struct MockBearer {
        bearer: AfXdpBearer,
        fill_back: MockRing<u64>,
        comp_back: MockRing<u64>,
        rx_back: MockRing<XdpDesc>,
        tx_back: MockRing<XdpDesc>,
    }

    fn make_mock_bearer(local: SocketAddr, peer: SocketAddr) -> MockBearer {
        let cfg = UmemConfig {
            frame_size: 4096,
            frame_count: 16,
            headroom: super::super::af_xdp::XSK_TX_HEADROOM,
            ring_size: 8,
            unaligned: false,
            use_sg: false,
        };
        let umem = Umem::allocate(&cfg).expect("umem");
        let mut fill_back = MockRing::<u64>::new(8);
        let comp_back = MockRing::<u64>::new(8);
        let rx_back = MockRing::<XdpDesc>::new(8);
        let mut tx_back = MockRing::<XdpDesc>::new(8);

        let sock = XdpSocket::from_test_parts(
            fill_back.producer(),
            comp_back.consumer(),
            rx_back.consumer(),
            tx_back.producer(),
            umem,
            XdpBindMode::Copy,
            false,
            1,
            0,
            -1,
        );
        let budget = AfXdpBearer::lane_budget(laneio::Demand { sq: 16, cq: 32 });
        let ring = Arc::new(laneio::Ring::for_budget(&budget).expect("lane ring"));
        let mut neighbors = NeighborResolver::default();
        neighbors.insert_static(peer.ip(), DST_MAC);
        let bearer = AfXdpBearer::from_socket(
            sock,
            None,
            ring,
            local,
            SRC_MAC,
            neighbors,
            1500,
            true,
            true,
        );
        MockBearer {
            bearer,
            fill_back,
            comp_back,
            rx_back,
            tx_back,
        }
    }

    #[test]
    fn capabilities_and_lane_budget() {
        let local: SocketAddr = "10.0.0.1:9000".parse().unwrap();
        let peer: SocketAddr = "10.0.0.2:40001".parse().unwrap();
        let m = make_mock_bearer(local, peer);

        let caps = m.bearer.capabilities();
        assert_eq!(caps.path_mtu, 1500);
        assert_eq!(caps.max_packet, 1472);
        assert_eq!(caps.multi_iovec_gso_seg_max, None);
        assert!(caps.zero_copy_recv);
        assert!(m.bearer.frame_recycle_queue().is_some());
        assert!(m.bearer.shared_ring().is_some());
        assert_eq!(m.bearer.slot_rejections(), (0, 0, 0));

        let b = AfXdpBearer::lane_budget(laneio::Demand { sq: 64, cq: 128 });
        assert_eq!(b.network().sq, 1);
        assert_eq!(b.network().cq, 2);
    }

    #[test]
    fn tx_stamps_ipv4_udp_and_reclaims_completion() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let mut m = make_mock_bearer(local, peer);

        let n = m.bearer.send_gather(&peer, b"hdr:", Bytes::from_static(b"payload")).unwrap();
        assert_eq!(n, 1);
        assert_eq!(m.bearer.sent_packets(), 1);
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 1);

        let desc = m.tx_back.entries[0];
        let frame = m.bearer.sock.umem.slice(desc.addr, desc.len as usize).unwrap();
        let dec = xdp_pkt::decode_udp(frame, Some(40001), true).expect("valid L2/L3/L4 frame");
        assert_eq!(dec.src_mac, SRC_MAC);
        assert_eq!(dec.dst_mac, DST_MAC);
        assert_eq!(dec.src, local);
        assert_eq!(dec.dst, peer);
        assert_eq!(
            &frame[dec.payload_offset..dec.payload_offset + dec.payload_len],
            b"hdr:payload"
        );

        // Return frame via Completion Ring and verify accounting.
        m.comp_back.entries[0] = desc.addr;
        m.comp_back.prod.store(1, Ordering::Release);
        m.bearer.reap_comp();
        assert_eq!(m.bearer.tx_in_flight, 0);
        assert_eq!(m.bearer.metrics()[4], 1); // cqes_reaped
    }

    #[test]
    fn rx_zero_copy_owned_recv_and_recycle() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let mut m = make_mock_bearer(local, peer);

        m.bearer.arm_receive_on_owner().expect("arm fill ring");
        assert_eq!(m.fill_back.prod.load(Ordering::Acquire), 8);

        // Write a valid UDP frame into RX frame 0 with 128 B headroom.
        let addr = m.bearer.sock.umem.frame_addr(0).unwrap() + 128;
        let payload = b"hello af_xdp zero-copy";
        let frame_len = {
            let dst = m.bearer.sock.umem.slice_mut(addr, 256).unwrap();
            xdp_pkt::encode_udp(dst, DST_MAC, SRC_MAC, peer, local, payload, true).unwrap()
        };
        // Simulate the kernel consuming RX frame 0 from the Fill Ring.
        m.fill_back.cons.store(1, Ordering::Release);
        m.rx_back.entries[0] = XdpDesc {
            addr,
            len: frame_len as u32,
            options: 0,
        };
        m.rx_back.prod.store(1, Ordering::Release);

        let (owned, src) = m.bearer.poll_recv_owned().unwrap().expect("one packet");
        assert_eq!(src, peer);
        assert_eq!(owned.as_slice(), payload);
        assert_eq!(m.bearer.received_packets(), 1);
        assert_eq!(m.bearer.slot_rejections(), (0, 0, 0));

        // Recycle and verify it returns to the Fill Ring on next drain.
        m.bearer.recycle_owned(owned);
        assert_eq!(m.bearer.ring_buffers().1, 1); // recycle len
        m.bearer.reap_fill_returns();
        assert_eq!(m.bearer.ring_buffers().1, 0);
        assert_eq!(m.bearer.slot_rejections(), (0, 0, 0));
    }

    #[test]
    fn rx_rejects_malformed_and_wrong_port_packets() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let wrong_dst = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9999));
        let mut m = make_mock_bearer(local, peer);

        m.bearer.arm_receive_on_owner().expect("arm");
        let addr = m.bearer.sock.umem.frame_addr(0).unwrap();
        let len = {
            let dst = m.bearer.sock.umem.slice_mut(addr, 256).unwrap();
            xdp_pkt::encode_udp(dst, DST_MAC, SRC_MAC, peer, wrong_dst, b"bad", true).unwrap()
        };
        m.rx_back.entries[0] = XdpDesc {
            addr,
            len: len as u32,
            options: 0,
        };
        m.rx_back.prod.store(1, Ordering::Release);

        assert!(m.bearer.poll_recv_owned().unwrap().is_none());
        let (errs, last_errno) = m.bearer.rx_errors();
        assert_eq!(errs, 1);
        assert_eq!(last_errno, libc::EBADMSG);
        assert_eq!(m.bearer.slot_rejections(), (0, 0, 0));
    }

    #[test]
    fn proc_net_arp_parser_and_resolver() {
        let target = Ipv4Addr::new(10, 0, 0, 2);
        let good = "10.0.0.2         0x1         0x2         aa:bb:cc:dd:ee:02     *        veth0";
        let incomplete =
            "10.0.0.2         0x1         0x0         00:00:00:00:00:00     *        veth0";
        let other = "10.0.0.9         0x1         0x2         aa:bb:cc:dd:ee:09     *        veth0";

        assert_eq!(
            parse_proc_net_arp_line(good, target),
            Some([0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02])
        );
        assert_eq!(parse_proc_net_arp_line(incomplete, target), None);
        assert_eq!(parse_proc_net_arp_line(other, target), None);
        assert_eq!(parse_proc_net_arp_line("malformed line", target), None);

        let mut res = NeighborResolver::new(&[(IpAddr::V4(target), DST_MAC)]);
        assert_eq!(res.resolve(IpAddr::V4(target)).unwrap(), DST_MAC);
        let err = res
            .resolve(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 254)))
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AddrNotAvailable);
    }

    #[test]
    fn laneio_source_uses_domain_network() {
        use laneio::Source;
        let local: SocketAddr = "10.0.0.1:9000".parse().unwrap();
        let peer: SocketAddr = "10.0.0.2:40001".parse().unwrap();
        let m = make_mock_bearer(local, peer);
        assert_eq!(m.bearer.domain(), laneio::DOMAIN_NETWORK);
        assert!(m.bearer.enters_json().is_some());
    }

    #[test]
    fn bpf_attach_returns_typed_error_when_unprivileged_or_invalid() {
        // Invalid fd / unprivileged environment: must return a typed
        // AfXdpError with a non-empty message instead of panicking.
        match XskMapProgram::attach(999_999, 0, -1) {
            Ok(_) => panic!("unexpected BPF attach success on invalid ifindex/fd"),
            Err(e) => assert!(!e.to_string().is_empty()),
        }
    }

    #[test]
    fn xdp_link_attach_falls_back_to_skb_mode() {
        // Native succeeds immediately.
        let mut seen = Vec::new();
        let (fd, mode) = attach_link_with_fallback(|flags| {
            seen.push(flags);
            Ok(7)
        })
        .unwrap();
        assert_eq!((fd, mode, seen), (7, XdpAttachMode::Native, vec![0]));

        // ERANGE, EOPNOTSUPP, EINVAL all fall back to XDP_FLAGS_SKB_MODE.
        for errno in [libc::ERANGE, libc::EOPNOTSUPP, libc::EINVAL] {
            let mut seen = Vec::new();
            let (fd, mode) = attach_link_with_fallback(|flags| {
                seen.push(flags);
                if flags == 0 {
                    Err(io::Error::from_raw_os_error(errno))
                } else {
                    Ok(9)
                }
            })
            .unwrap();
            assert_eq!(
                (fd, mode, seen),
                (9, XdpAttachMode::Skb, vec![0, XDP_FLAGS_SKB_MODE]),
                "errno {errno} should trigger SKB fallback"
            );
        }

        // EPERM must not retry with SKB mode.
        let mut seen = Vec::new();
        let err = attach_link_with_fallback(|flags| {
            seen.push(flags);
            Err(io::Error::from_raw_os_error(libc::EPERM))
        })
        .unwrap_err();
        assert!(matches!(err, AfXdpError::PermissionDenied(_)));
        assert_eq!(seen, vec![0]);

        // Unrelated errno (e.g. ENODEV) must not retry with SKB mode.
        let mut seen = Vec::new();
        let err = attach_link_with_fallback(|flags| {
            seen.push(flags);
            Err(io::Error::from_raw_os_error(libc::ENODEV))
        })
        .unwrap_err();
        assert!(matches!(
            err,
            AfXdpError::BpfAttachFailed {
                op: "BPF_LINK_CREATE(BPF_XDP)",
                ..
            }
        ));
        assert_eq!(seen, vec![0]);

        // When SKB fallback also fails, report the SKB_MODE op clearly.
        let err = attach_link_with_fallback(|flags| {
            let code = if flags == 0 {
                libc::ERANGE
            } else {
                libc::EINVAL
            };
            Err(io::Error::from_raw_os_error(code))
        })
        .unwrap_err();
        assert!(matches!(
            err,
            AfXdpError::BpfAttachFailed {
                op: "BPF_LINK_CREATE(BPF_XDP, SKB_MODE)",
                ..
            }
        ));
    }

    #[test]
    fn effective_verify_ipv4_udp_checksum_policy() {
        assert!(effective_verify_ipv4_udp_checksum(
            true,
            XdpBindMode::ZeroCopy,
            XdpAttachMode::Native
        ));
        assert!(!effective_verify_ipv4_udp_checksum(
            false,
            XdpBindMode::ZeroCopy,
            XdpAttachMode::Native
        ));
        assert!(!effective_verify_ipv4_udp_checksum(
            true,
            XdpBindMode::Copy,
            XdpAttachMode::Native
        ));
        assert!(!effective_verify_ipv4_udp_checksum(
            true,
            XdpBindMode::ZeroCopy,
            XdpAttachMode::Skb
        ));
        assert!(!effective_verify_ipv4_udp_checksum(
            true,
            XdpBindMode::Copy,
            XdpAttachMode::Skb
        ));
    }

    #[test]
    fn rx_accepts_partial_checksum_when_verify_disabled() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 1), 21248));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 2), 39289));
        let mut m = make_mock_bearer(local, peer);
        m.bearer.verify_ipv4_udp_checksum = effective_verify_ipv4_udp_checksum(
            true,
            XdpBindMode::Copy,
            XdpAttachMode::Skb,
        );

        m.bearer.arm_receive_on_owner().expect("arm fill ring");
        let addr = m.bearer.sock.umem.frame_addr(0).unwrap() + 128;
        let payload = b"veth checksum partial packet";
        let frame_len = {
            let dst = m.bearer.sock.umem.slice_mut(addr, 256).unwrap();
            let n = xdp_pkt::encode_udp(dst, DST_MAC, SRC_MAC, peer, local, payload, true).unwrap();
            // Simulate Linux veth CHECKSUM_PARTIAL (unfinalized UDP checksum).
            dst[xdp_pkt::HDR_LEN_V4 - 2] = 0x14;
            dst[xdp_pkt::HDR_LEN_V4 - 1] = 0xfc;
            n
        };
        m.fill_back.cons.store(1, Ordering::Release);
        m.rx_back.entries[0] = XdpDesc {
            addr,
            len: frame_len as u32,
            options: 0,
        };
        m.rx_back.prod.store(1, Ordering::Release);

        let (owned, src) = m.bearer.poll_recv_owned().unwrap().expect("packet accepted");
        assert_eq!(src, peer);
        assert_eq!(owned.as_slice(), payload);
        assert_eq!(m.bearer.rx_errors().0, 0);
        m.bearer.recycle_owned(owned);
    }

    #[test]
    fn tx_neighbor_miss_does_not_leak_tx_ring_slot() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let known_peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let unknown_peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 254), 40002));
        let mut m = make_mock_bearer(local, known_peer);
        let free_before = m.bearer.tx_free.len();

        let err = m.bearer.send(b"hello", &unknown_peer).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AddrNotAvailable);
        assert_eq!(m.bearer.tx_free.len(), free_before);
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 0);
        assert_eq!(m.bearer.tx_pending_submit, 0);
        assert_eq!(m.bearer.tx_in_flight, 0);

        // Next send to a known neighbor must land cleanly in slot 0.
        assert_eq!(m.bearer.send(b"world", &known_peer).unwrap(), 5);
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 1);
        let desc = m.tx_back.entries[0];
        assert!(desc.len as usize >= xdp_pkt::HDR_LEN_V4 + 5);
    }

    #[test]
    fn xdp_redirect_prog_filters_port_and_has_valid_jumps() {
        let unfiltered = build_xdp_redirect_prog(7, None, 1);
        assert_eq!(unfiltered.len(), 6);

        let prog = build_xdp_redirect_prog(7, Some(21248), 1);
        assert!(prog.len() > unfiltered.len());
        // Every jump must target an in-bounds forward instruction.
        for (i, insn) in prog.iter().enumerate() {
            if matches!(insn.code, 0x05 | 0x15 | 0x2d | 0x55 | 0xa5) {
                let target = i as isize + 1 + insn.off as isize;
                assert!(
                    target > i as isize && (target as usize) < prog.len(),
                    "invalid jump at insn {i} (code=0x{:02x}, off={}) -> {target}",
                    insn.code,
                    insn.off
                );
            }
        }
        // Final two instructions return XDP_PASS (2).
        let n = prog.len();
        assert_eq!(prog[n - 2].code, 0xb7);
        assert_eq!(prog[n - 2].imm, 2);
        assert_eq!(prog[n - 1].code, 0x95);
    }

    #[test]
    fn xdp_redirect_prog_multilane_k1_and_k4() {
        // Both K = 1 and K = 4 use ctx->rx_queue_index (0x61, dst=2, src=1, off=16)
        // unmasked and call bpf_redirect_map (helper 51), with no udp_payload[16] load.
        for lanes in [1u32, 4u32] {
            let prog = build_xdp_redirect_prog(7, Some(21248), lanes);
            assert!(prog
                .iter()
                .any(|i| i.code == 0x61 && i.regs == (2 | (1 << 4)) && i.off == 16));
            assert!(prog.iter().any(|i| i.code == 0x85 && i.imm == 51));
            assert!(!prog
                .iter()
                .any(|i| i.code == 0x71 && i.regs == (2 | (4 << 4)) && i.off == 24));
            for (i, insn) in prog.iter().enumerate() {
                if matches!(insn.code, 0x05 | 0x15 | 0x2d | 0x55 | 0xa5) {
                    let target = i as isize + 1 + insn.off as isize;
                    assert!(
                        target > i as isize && (target as usize) < prog.len(),
                        "invalid jump at insn {i} (code=0x{:02x}, off={}) -> {target}",
                        insn.code,
                        insn.off
                    );
                }
            }
        }
    }

    #[test]
    fn xdp_redirect_prog_port_range_be16_for_lanes_4() {
        let prog = build_xdp_redirect_prog(7, Some(9400), 4);
        // Locate the redirect block (loads ctx->rx_queue_index into r2) and
        // the trailing pass block (r0 = XDP_PASS; exit).
        let redirect_idx = prog
            .iter()
            .position(|i| i.code == 0x61 && i.regs == (2 | (1 << 4)) && i.off == 16)
            .expect("redirect block loads ctx->rx_queue_index");
        let pass_idx = prog.len() - 2;
        assert_eq!(prog[pass_idx].code, 0xb7);
        assert_eq!(prog[pass_idx].imm, 2);
        assert_eq!(prog[pass_idx + 1].code, 0x95);
        // Redirect calls bpf_redirect_map (helper 51).
        assert!(prog[redirect_idx..]
            .iter()
            .any(|i| i.code == 0x85 && i.imm == 51));

        // Both IPv4 and IPv6 branches must byte-swap udp->dest with be16
        // (BPF_END | BPF_TO_BE = 0xdc, imm = 16) and check [9400, 9404).
        let be16_positions: Vec<usize> = prog
            .iter()
            .enumerate()
            .filter(|(_, i)| i.code == 0xdc && i.regs == 0 && i.off == 0 && i.imm == 16)
            .map(|(idx, _)| idx)
            .collect();
        assert_eq!(be16_positions.len(), 2, "expected be16 swap for IPv4 and IPv6");
        for idx in be16_positions {
            let j_lo = prog[idx + 1];
            assert_eq!(j_lo.code, 0xa5, "expected BPF_JLT for lower bound");
            assert_eq!(j_lo.imm, 9400);
            assert_eq!(
                (idx + 1) as isize + 1 + j_lo.off as isize,
                pass_idx as isize,
                "port < 9400 must jump to XDP_PASS"
            );

            let j_hi = prog[idx + 2];
            assert_eq!(j_hi.code, 0xa5, "expected BPF_JLT for upper bound");
            assert_eq!(j_hi.imm, 9404);
            assert_eq!(
                (idx + 2) as isize + 1 + j_hi.off as isize,
                redirect_idx as isize,
                "port < 9404 must jump to redirect"
            );
        }
    }

    #[test]
    fn neighbor_resolver_arp_probe_rate_limit_and_pending_refresh_floor() {
        let target = Ipv4Addr::new(10, 0, 0, 42);
        let ip = IpAddr::V4(target);
        let mac = [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x42];
        let t0 = Instant::now();
        let mut res = NeighborResolver::default();

        // First probe allowed; second within 1s suppressed; after 1s allowed again.
        assert!(res.should_probe_arp(ip, t0));
        assert!(!res.should_probe_arp(ip, t0 + Duration::from_millis(200)));
        assert!(!res.should_probe_arp(ip, t0 + Duration::from_millis(999)));
        assert!(res.should_probe_arp(ip, t0 + Duration::from_secs(1)));

        // Pending probe lowers /proc/net/arp miss-refresh floor to 50 ms.
        let mut reads = 0usize;
        let empty = "IP address       HW type     Flags       HW address            Mask     Device\n";
        let populated = format!(
            "{empty}10.0.0.42        0x1         0x2         aa:bb:cc:dd:ee:42     *        veth0\n"
        );
        // Miss at t0+1s triggers initial read (reads = 1).
        assert!(res.resolve_at(ip, t0 + Duration::from_secs(1), || {
            reads += 1;
            Ok(empty.to_string())
        })
        .is_err());
        assert_eq!(reads, 1);
        // Within 50 ms: no re-read.
        assert!(res.resolve_at(ip, t0 + Duration::from_millis(1040), || {
            reads += 1;
            Ok(populated.clone())
        })
        .is_err());
        assert_eq!(reads, 1);
        // At >= 50 ms: re-read picks up newly populated ARP entry and clears pending flag.
        assert_eq!(
            res.resolve_at(ip, t0 + Duration::from_millis(1050), || {
                reads += 1;
                Ok(populated.clone())
            })
            .unwrap(),
            mac
        );
        assert_eq!(reads, 2);
        assert!(!res.arp_last_probe.contains_key(&ip));
    }

    #[test]
    fn tx_burst_exhaustion_reclaims_and_resumes() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let mut m = make_mock_bearer(local, peer);
        m.bearer.deferred_submit(true);

        // Mock bearer has 8 TX frames (8..16) and TX ring size 8.
        let mut items = Vec::new();
        for _ in 0..8 {
            items.push((&b"h"[..], Bytes::from_static(b"payload")));
        }
        assert_eq!(m.bearer.send_gathers(&peer, &items).unwrap(), 8);
        assert_eq!(m.bearer.tx_free.len(), 0);
        assert_eq!(m.bearer.tx_pending_submit, 8);
        // Not submitted yet while deferred_submit is on.
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 0);

        // 9th send hits empty tx_free, triggers submit_tx() to flush the
        // 8 pending TX descriptors to the kernel, then returns Ok(0).
        let accepted = m
            .bearer
            .send_gather(&peer, b"h", Bytes::from_static(b"payload"))
            .unwrap();
        assert_eq!(accepted, 0);
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 8);
        assert_eq!(m.bearer.tx_pending_submit, 0);

        // Simulate kernel consuming TX descriptors and returning 4 frames
        // via the Completion Ring.
        m.tx_back.cons.store(4, Ordering::Release);
        for i in 0..4usize {
            m.comp_back.entries[i] = m.tx_back.entries[i].addr;
        }
        m.comp_back.prod.store(4, Ordering::Release);

        // Next burst accepts exactly those 4 reclaimed frames; attempting the
        // 5th flushes them immediately via submit_tx().
        assert_eq!(m.bearer.send_gathers(&peer, &items).unwrap(), 4);
        assert_eq!(m.bearer.tx_in_flight, 8);
        assert_eq!(m.bearer.tx_pending_submit, 0);
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 12);
    }

    #[test]
    fn fill_refill_skips_unpublishable_bids_without_gaps() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let mut m = make_mock_bearer(local, peer);

        // Initial arm publishes all 8 RX frames (0..8).
        m.bearer.arm_receive_on_owner().unwrap();
        assert_eq!(m.fill_back.prod.load(Ordering::Acquire), 8);
        m.fill_back.cons.store(2, Ordering::Release);

        // Push a duplicate already-posted bid (0) and one legitimately
        // returned bid (1). Only bid 1 should be reserved and published.
        let _ = m.bearer.rx_slots.on_completion(1);
        m.bearer.rx_slots.on_return(1);
        m.bearer.rx_recycle.push(0); // already posted -> on_publish false
        m.bearer.rx_recycle.push(1); // valid -> should publish

        m.bearer.reap_fill_returns();
        assert_eq!(m.fill_back.prod.load(Ordering::Acquire), 9);
        assert_eq!(
            m.fill_back.entries[0],
            m.bearer.sock.umem.frame_addr(1).unwrap()
        );
    }

    #[test]
    fn wait_flushes_pending_tx_and_fill_returns() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let mut m = make_mock_bearer(local, peer);
        m.bearer.deferred_submit(true);

        // Queue one TX frame without submitting yet.
        assert_eq!(m.bearer.send(b"ping", &peer).unwrap(), 4);
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 0);
        assert_eq!(m.bearer.tx_pending_submit, 1);

        // wait_for_completion must flush pending TX and refill the Fill Ring
        // before sleeping (use a 10 us cap with fd=-1).
        let _ = m.bearer.wait_for_completion(10).unwrap();
        assert_eq!(m.tx_back.prod.load(Ordering::Acquire), 1);
        assert_eq!(m.bearer.tx_pending_submit, 0);
        assert_eq!(m.bearer.sock.tx.pending_for_kernel(), 1);
        assert_eq!(m.fill_back.prod.load(Ordering::Acquire), 8);

        // Once the kernel consumer advances, pending_for_kernel drops to 0.
        m.tx_back.cons.store(1, Ordering::Release);
        assert_eq!(m.bearer.sock.tx.pending_for_kernel(), 0);
    }

    #[test]
    fn neighbor_resolver_r47_precedence_and_caching() {
        let ip_static = Ipv4Addr::new(10, 0, 0, 1);
        let ip_arp = Ipv4Addr::new(10, 0, 0, 2);
        let ip_arp_other = Ipv4Addr::new(10, 0, 0, 3);
        let ip_learned = Ipv4Addr::new(10, 0, 0, 4);

        let static_mac = [0x02, 0x00, 0x00, 0x00, 0x00, 0x11];
        let static_mac_2 = [0x02, 0x00, 0x00, 0x00, 0x00, 0x12];
        let arp_mac = [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02];
        let arp_mac_other = [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x03];
        let learned_mac = [0xde, 0xad, 0xbe, 0xef, 0x00, 0x01];
        let learned_mac_2 = [0xde, 0xad, 0xbe, 0xef, 0x00, 0x02];

        let arp_table = "\
IP address       HW type     Flags       HW address            Mask     Device
10.0.0.1         0x1         0x2         aa:bb:cc:dd:ee:01     *        veth0
10.0.0.2         0x1         0x2         aa:bb:cc:dd:ee:02     *        veth0
10.0.0.3         0x1         0x2         aa:bb:cc:dd:ee:03     *        veth0
10.0.0.4         0x1         0x0         00:00:00:00:00:00     *        veth0
";

        let t0 = Instant::now();
        let mut reads = 0usize;
        let mut res = NeighborResolver::new(&[(IpAddr::V4(ip_static), static_mac)]);

        // 1. Static beats ARP and learned; learn() must not override static.
        res.learn(IpAddr::V4(ip_static), learned_mac);
        assert_eq!(
            res.resolve_at(IpAddr::V4(ip_static), t0, || {
                reads += 1;
                Ok(arp_table.to_string())
            })
            .unwrap(),
            static_mac
        );
        assert_eq!(reads, 0);
        // Repeated resolve hits inline `last`, still zero reads.
        res.learn(IpAddr::V4(ip_static), learned_mac_2);
        assert_eq!(
            res.resolve_at(IpAddr::V4(ip_static), t0 + Duration::from_millis(50), || {
                reads += 1;
                Ok(arp_table.to_string())
            })
            .unwrap(),
            static_mac
        );
        assert_eq!(reads, 0);
        // insert_static invalidates `last`.
        res.insert_static(IpAddr::V4(ip_static), static_mac_2);
        assert_eq!(
            res.resolve_at(IpAddr::V4(ip_static), t0 + Duration::from_millis(60), || {
                reads += 1;
                Ok(arp_table.to_string())
            })
            .unwrap(),
            static_mac_2
        );
        assert_eq!(reads, 0);

        // 2. Single ARP refresh loads ALL complete lines; incomplete 0x0 skipped.
        res.learn(IpAddr::V4(ip_arp), learned_mac);
        assert_eq!(
            res.resolve_at(IpAddr::V4(ip_arp), t0 + Duration::from_millis(100), || {
                reads += 1;
                Ok(arp_table.to_string())
            })
            .unwrap(),
            arp_mac
        );
        assert_eq!(reads, 1);
        // learn() must not override ARP entry (including cached `last`).
        res.learn(IpAddr::V4(ip_arp), learned_mac_2);
        assert_eq!(
            res.resolve_at(IpAddr::V4(ip_arp), t0 + Duration::from_millis(200), || {
                reads += 1;
                Ok(arp_table.to_string())
            })
            .unwrap(),
            arp_mac
        );
        assert_eq!(reads, 1);
        // Another complete IP from the same refresh hits arp_cache (0 extra reads).
        assert_eq!(
            res.resolve_at(
                IpAddr::V4(ip_arp_other),
                t0 + Duration::from_secs(5),
                || {
                    reads += 1;
                    Ok(arp_table.to_string())
                }
            )
            .unwrap(),
            arp_mac_other
        );
        assert_eq!(reads, 1);

        // 3. Negative refresh floor (1s): missing IP falls through to learned cache.
        res.learn(IpAddr::V4(ip_learned), learned_mac);
        assert_eq!(
            res.resolve_at(
                IpAddr::V4(ip_learned),
                t0 + Duration::from_millis(500),
                || {
                    reads += 1;
                    Ok(arp_table.to_string())
                }
            )
            .unwrap(),
            learned_mac
        );
        assert_eq!(reads, 1);
        // Learned entry update invalidates `last` when `from_learned == true`.
        res.learn(IpAddr::V4(ip_learned), learned_mac_2);
        assert_eq!(
            res.resolve_at(
                IpAddr::V4(ip_learned),
                t0 + Duration::from_millis(600),
                || {
                    reads += 1;
                    Ok(arp_table.to_string())
                }
            )
            .unwrap(),
            learned_mac_2
        );
        assert_eq!(reads, 1);

        // 4. After >= 1s, learned `last` expires and newly present ARP entry wins (R47).
        let updated_arp = "\
IP address       HW type     Flags       HW address            Mask     Device
10.0.0.2         0x1         0x2         aa:bb:cc:dd:ee:02     *        veth0
10.0.0.4         0x1         0x2         aa:bb:cc:dd:ee:04     *        veth0
";
        assert_eq!(
            res.resolve_at(
                IpAddr::V4(ip_learned),
                t0 + Duration::from_millis(1700),
                || {
                    reads += 1;
                    Ok(updated_arp.to_string())
                }
            )
            .unwrap(),
            [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x04]
        );
        assert_eq!(reads, 2);

        // 5. After positive 10s TTL, ARP cache refreshes again.
        let refreshed_arp = "\
IP address       HW type     Flags       HW address            Mask     Device
10.0.0.2         0x1         0x2         aa:bb:cc:dd:ee:22     *        veth0
";
        assert_eq!(
            res.resolve_at(IpAddr::V4(ip_arp), t0 + Duration::from_secs(12), || {
                reads += 1;
                Ok(refreshed_arp.to_string())
            })
            .unwrap(),
            [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x22]
        );
        assert_eq!(reads, 3);
    }

    #[test]
    fn default_config_skips_ipv4_udp_tx_checksum() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let cfg = AfXdpConfig::new(local, 1, 0, SRC_MAC, 1500);
        assert!(!cfg.compute_ipv4_udp_checksum);

        let mut m = make_mock_bearer(local, peer);
        m.bearer.compute_ipv4_udp_checksum = cfg.compute_ipv4_udp_checksum;
        assert_eq!(m.bearer.send(b"fast", &peer).unwrap(), 4);
        let desc = m.tx_back.entries[0];
        let frame = m.bearer.sock.umem.slice(desc.addr, desc.len as usize).unwrap();
        assert_eq!(&frame[xdp_pkt::HDR_LEN_V4 - 2..xdp_pkt::HDR_LEN_V4], &[0, 0]);
        let dec = xdp_pkt::decode_udp(frame, Some(40001), true).expect("RFC 768 zero csum");
        assert_eq!(
            &frame[dec.payload_offset..dec.payload_offset + dec.payload_len],
            b"fast"
        );
    }

    #[test]
    fn tx_multibuffer_sg_jumbo_frame_splits_with_pkt_contd_and_reclaims() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let mut m = make_mock_bearer(local, peer);
        m.bearer.sock.use_sg = true;
        m.bearer.path_mtu = 9000;
        let payload = vec![0x5Au8; 8900];
        let total = xdp_pkt::HDR_LEN_V4 + payload.len(); // 8942 B -> 4096 + 4096 + 750
        let free_before = m.bearer.tx_free.len();

        assert_eq!(m.bearer.send(&payload, &peer).unwrap(), payload.len());
        assert_eq!(m.bearer.tx_in_flight, 3);
        assert_eq!(m.bearer.tx_free.len(), free_before - 3);

        let d0 = m.tx_back.entries[0];
        let d1 = m.tx_back.entries[1];
        let d2 = m.tx_back.entries[2];
        assert_eq!((d0.len, d0.options), (4096, super::super::af_xdp::XDP_PKT_CONTD));
        assert_eq!((d1.len, d1.options), (4096, super::super::af_xdp::XDP_PKT_CONTD));
        assert_eq!((d2.len, d2.options), (750, 0));

        let mut reassembled = Vec::with_capacity(total);
        for d in [d0, d1, d2] {
            reassembled.extend_from_slice(m.bearer.sock.umem.slice(d.addr, d.len as usize).unwrap());
        }
        let dec = xdp_pkt::decode_udp(&reassembled, Some(40001), true).unwrap();
        assert_eq!(&reassembled[dec.payload_offset..dec.payload_offset + dec.payload_len], &payload[..]);

        for (i, d) in [d0, d1, d2].into_iter().enumerate() {
            m.comp_back.entries[i] = d.addr;
        }
        m.comp_back.prod.store(3, Ordering::Release);
        m.bearer.reap_comp();
        assert_eq!(m.bearer.tx_in_flight, 0);
        assert_eq!(m.bearer.tx_free.len(), free_before);
    }

    #[test]
    fn rx_multibuffer_sg_jumbo_frame_reassembles_and_recycles_all_chunks() {
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
        let mut m = make_mock_bearer(local, peer);
        m.bearer.sock.use_sg = true;
        m.bearer.path_mtu = 9000;
        let payload: Vec<u8> = (0..8900).map(|i| (i & 0xff) as u8).collect();
        let mut wire = vec![0u8; xdp_pkt::HDR_LEN_V4 + payload.len()];
        let n = xdp_pkt::encode_udp(&mut wire, DST_MAC, SRC_MAC, peer, local, &payload, true).unwrap();

        let mut off = 0usize;
        let mut slot = 0usize;
        while off < n {
            let take = (4096).min(n - off);
            let bid = slot as u16;
            m.bearer.rx_slots.on_publish(bid);
            let addr = m.bearer.sock.umem.frame_addr(bid as u32).unwrap();
            m.bearer.sock.umem.slice_mut(addr, take).unwrap().copy_from_slice(&wire[off..off + take]);
            let options = if off + take < n {
                super::super::af_xdp::XDP_PKT_CONTD
            } else {
                0
            };
            m.rx_back.entries[slot] = XdpDesc { addr, len: take as u32, options };
            off += take;
            slot += 1;
        }
        assert_eq!(slot, 3);
        m.rx_back.prod.store(3, Ordering::Release);

        let (owned, src) = m.bearer.poll_recv_owned().unwrap().expect("sg packet");
        assert_eq!(src, peer);
        assert_eq!(owned.as_slice(), &payload[..]);
        assert!(m.bearer.rx_recycle.len() >= 3);
        m.bearer.recycle_owned(owned);
    }
}
