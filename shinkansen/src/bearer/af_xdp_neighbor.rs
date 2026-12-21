//! Neighbor / MAC resolution and interface lookup helpers for [`super::AfXdpBearer`].

use std::ffi::CStr;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::os::unix::io::RawFd;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

use crate::bearer::af_xdp::AfXdpError;

/// Positive cache TTL for `/proc/net/arp` entries.
const ARP_CACHE_TTL: Duration = Duration::from_secs(10);
/// Minimum interval between `/proc/net/arp` refreshes (also bounds how
/// long an inline fast-path entry from `self.cache` is served before
/// re-checking `/proc/net/arp`).
const ARP_REFRESH_FLOOR: Duration = Duration::from_secs(1);

/// Shorter `/proc/net/arp` refresh floor when an ARP probe is pending
/// for the requested IP.
#[cfg(test)]
const ARP_PENDING_REFRESH_FLOOR: Duration = Duration::from_millis(50);

/// Minimum interval between kernel-assisted ARP/NDP probe datagrams
/// sent for a given peer IP.
const ARP_PROBE_INTERVAL: Duration = Duration::from_secs(1);

/// Neighbor / MAC resolver for outbound Ethernet headers.
///
/// Lookup order: static table -> cached `/proc/net/arp` ->
/// dynamically learned cache.
#[derive(Clone, Debug, Default)]
pub struct NeighborResolver {
    static_table: FxHashMap<IpAddr, [u8; 6]>,
    arp_cache: FxHashMap<Ipv4Addr, ([u8; 6], Instant)>,
    arp_last_refresh: Option<Instant>,
    pub(super) arp_last_probe: FxHashMap<IpAddr, Instant>,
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
    /// or `arp_cache`.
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

    /// Resolve `ip` to its next-hop Ethernet MAC address purely in memory.
    ///
    /// Prefers static entries, then the cached kernel `/proc/net/arp`
    /// table (seeded at bind time via [`Self::seed_from_proc_arp`]), and
    /// finally the dynamically learned cache. Never blocks or touches the
    /// filesystem, so it is safe on reactor lane threads.
    pub fn resolve(&mut self, ip: IpAddr) -> io::Result<[u8; 6]> {
        self.resolve_in_memory(ip, Instant::now())
    }

    fn resolve_in_memory(&mut self, ip: IpAddr, now: Instant) -> io::Result<[u8; 6]> {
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
            if let Some(&(mac, ts)) = self.arp_cache.get(&v4) {
                if now.saturating_duration_since(ts) < ARP_CACHE_TTL {
                    self.last = Some((ip, mac, false, ts));
                    return Ok(mac);
                }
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

    /// Seed the ARP cache from `/proc/net/arp` during cold setup.
    ///
    /// Panics if called from inside a reactor lane thread. Uses raw
    /// `libc::open`/`read`/`close` so the file descriptor is always closed
    /// even on read error.
    pub fn seed_from_proc_arp(&mut self) -> io::Result<()> {
        reactor_core::assert_not_in_reactor_lane("NeighborResolver::seed_from_proc_arp");
        struct FdGuard(RawFd);
        impl Drop for FdGuard {
            fn drop(&mut self) {
                if self.0 >= 0 {
                    unsafe {
                        libc::close(self.0);
                    }
                }
            }
        }
        let fd = unsafe {
            libc::open(
                c"/proc/net/arp".as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let _guard = FdGuard(fd);
        let mut bytes = Vec::with_capacity(4096);
        let mut buf = [0u8; 4096];
        loop {
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len()) };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if n == 0 {
                break;
            }
            bytes.extend_from_slice(&buf[..n as usize]);
        }
        let content = String::from_utf8_lossy(&bytes);
        self.refresh_arp_from_content(&content, Instant::now());
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn resolve_at(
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

    #[cfg(test)]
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
        // takes effect immediately.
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
