//! Interface/route MTU discovery, PMTUDISC socket option, and sockaddr
//! encoding helpers.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::unix::io::AsRawFd;

/// SIOCGIFMTU (0x8921) and the `ifreq` name-array width.
const SIOCGIFMTU: libc::c_ulong = 0x0000_8921;
const IFNAMSIZ: usize = 16;

/// `struct ifreq` for the SIOCGIFMTU query.
#[repr(C)]
struct IfReq {
    name: [libc::c_char; IFNAMSIZ],
    mtu: libc::c_int,
}

/// The path MTU `bind_for_path` reports for a socket bound to `local`.
pub(super) fn discover_path_mtu(local: &SocketAddr) -> io::Result<u32> {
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

/// The unspecified rule: `SNODE_MTU` when set, else 1500.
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

/// The MTU of the interface holding `ip`.
fn interface_mtu(ip: &IpAddr) -> Option<u32> {
    let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut list) } != 0 {
        return None;
    }
    let mut name: Option<Vec<u8>> = None;
    let mut cur = list;
    while !cur.is_null() {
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
                let cname = unsafe { std::ffi::CStr::from_ptr(ifa.ifa_name) };
                name = Some(cname.to_bytes().to_vec());
                break;
            }
        }
        cur = ifa.ifa_next;
    }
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
    let sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).ok()?;
    let rc = unsafe {
        libc::ioctl(
            sock.as_raw_fd(),
            SIOCGIFMTU,
            &mut req as *mut IfReq as *mut libc::c_void,
        )
    };
    if rc != 0 || req.mtu <= 0 {
        return None;
    }
    Some(req.mtu as u32)
}

/// The route's path MTU to `peer`.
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

/// Turn path MTU discovery ON for the bearer's socket (`bind_for_path` only).
pub(super) fn enable_pmtudisc(socket: &UdpSocket, local: &SocketAddr) -> io::Result<()> {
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
pub(super) fn sockaddr_storage_of(peer: &SocketAddr) -> libc::sockaddr_storage {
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
