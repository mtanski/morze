//! Path MTU discovery on the bearer (REVIEW.md R1 step 3; D1, a
//! frame never exceeds the path MTU): `bind_for_path` reports what
//! the path to its bind address takes -- loopback 65536, the
//! holding interface's MTU for a specific address, `SNODE_MTU` or
//! 1500 for an unspecified bind -- while `bind`/`bind_with_sizing`
//! keep reporting `PATH_MTU_DEFAULT`, and `path_mtu_to` asks the
//! route. A session built over a `bind_for_path` bearer takes the
//! discovery at construction (checked in `tests/negotiation.rs`,
//! which has the session pair rig). The PMTUDISC socket option
//! itself is read back in the bearer's unit tests
//! (`src/bearer/iouring_batch.rs`), which can reach the socket fd.

use std::env;
use std::ffi::CStr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use shinkansen::bearer::{path_mtu_to, BatchIoUring, Bearer};

/// One datagram-capable binding each for the loopback families:
/// discovery is the loopback MTU (65536), on both the returned MTU
/// and the `Bearer` seam the session reads.
#[test]
fn bind_for_path_reports_loopback_65536() {
    let (v4, mtu4) =
        BatchIoUring::bind_for_path("127.0.0.1:0".parse().unwrap(), 256, 64, 1 << 20).unwrap();
    let (v6, mtu6) =
        BatchIoUring::bind_for_path("[::1]:0".parse().unwrap(), 256, 64, 1 << 20).unwrap();
    assert_eq!(mtu4, 65536);
    assert_eq!(mtu6, 65536);
    assert_eq!(Bearer::path_mtu(&v4), 65536);
    assert_eq!(Bearer::path_mtu(&v6), 65536);
}

/// The constructors without discovery keep today's behavior: the
/// default, the loopback MTU, on both.
#[test]
fn bind_and_bind_with_sizing_keep_reporting_the_default() {
    let b = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    assert_eq!(Bearer::path_mtu(&b), shinkansen::config::PATH_MTU_DEFAULT);
    let b = BatchIoUring::bind_with_sizing("127.0.0.1:0".parse().unwrap(), 4096, 256, 64)
        .unwrap();
    assert_eq!(Bearer::path_mtu(&b), shinkansen::config::PATH_MTU_DEFAULT);
}

/// The unspecified rule is the environment's, when it is set: a
/// server bound to all interfaces has no single MTU. SNODE_MTU is
/// process-wide, so the three cases run here, in this one test, in
/// a fixed order, and the pre-existing state is restored on the way
/// out (and on a panic, via the guard's Drop).
#[test]
fn unspecified_binds_follow_snode_mtu() {
    let prior = env::var("SNODE_MTU").ok();
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            match &self.0 {
                Some(v) => env::set_var("SNODE_MTU", v),
                None => env::remove_var("SNODE_MTU"),
            }
        }
    }
    let _restore = Restore(prior.clone());

    // Unset: the 1500 default (saved above for the restore, not
    // assumed absent).
    env::remove_var("SNODE_MTU");
    let (_, mtu) = BatchIoUring::bind_for_path(
        "0.0.0.0:0".parse().unwrap(),
        256,
        64,
        1 << 20,
    )
    .unwrap();
    assert_eq!(mtu, 1500, "unset: the 1500 default");

    // Configured: the fabric's MTU.
    env::set_var("SNODE_MTU", "9000");
    let (_, mtu) = BatchIoUring::bind_for_path(
        "0.0.0.0:0".parse().unwrap(),
        256,
        64,
        1 << 20,
    )
    .unwrap();
    assert_eq!(mtu, 9000, "SNODE_MTU=9000: the configured MTU");

    // Out of range: a bind error naming the variable.
    env::set_var("SNODE_MTU", "1000");
    let err = match BatchIoUring::bind_for_path("0.0.0.0:0".parse().unwrap(), 256, 64, 1 << 20)
    {
        Ok(_) => panic!("SNODE_MTU=1000 must refuse the bind"),
        Err(e) => e,
    };
    let msg = err.to_string();
    assert!(
        msg.contains("SNODE_MTU"),
        "the bind error must name the variable: {msg}"
    );
    assert!(
        msg.contains("1280"),
        "the bind error must name the valid range: {msg}"
    );
}

/// (address, interface name) for every non-loopback address the
/// machine holds, via getifaddrs; the loopback FLAG decides, not
/// the address shape.
fn non_loopback_addresses() -> Vec<(IpAddr, String)> {
    let mut out = Vec::new();
    let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: the list is released before the return below.
    if unsafe { libc::getifaddrs(&mut list) } != 0 {
        return out;
    }
    let mut cur = list;
    while !cur.is_null() {
        // SAFETY: entries are owned by the list.
        let ifa = unsafe { &*cur };
        let loopback = ifa.ifa_flags & libc::IFF_LOOPBACK as libc::c_uint != 0;
        if !loopback && !ifa.ifa_addr.is_null() {
            let family = unsafe { *(ifa.ifa_addr as *const libc::sockaddr) }.sa_family;
            let addr = match family as libc::c_int {
                libc::AF_INET => {
                    let sin = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in) };
                    IpAddr::V4(Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr)))
                }
                libc::AF_INET6 => {
                    let sin6 = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in6) };
                    IpAddr::V6(Ipv6Addr::from(sin6.sin6_addr.s6_addr))
                }
                _ => {
                    cur = ifa.ifa_next;
                    continue;
                }
            };
            // SAFETY: ifa_name is a NUL-terminated string owned by
            // the list.
            let name = unsafe { CStr::from_ptr(ifa.ifa_name) };
            out.push((addr, name.to_string_lossy().into_owned()));
        }
        cur = ifa.ifa_next;
    }
    // SAFETY: the list came from getifaddrs above.
    unsafe { libc::freeifaddrs(list) };
    out
}

/// The interface's own answer for its MTU, from sysfs -- an
/// independent source against the bearer's getifaddrs + SIOCGIFMTU
/// plumbing.
fn sysfs_mtu(name: &str) -> Option<u32> {
    std::fs::read_to_string(format!("/sys/class/net/{name}/mtu"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
}

/// A specific non-loopback bind reports the holding interface's MTU.
/// The test must not fail on a machine without a usable external
/// interface: it skips (with a note) when there is nothing to bind.
#[test]
#[ignore = "requires a bindable non-loopback network interface"]
fn a_specific_interface_address_reports_that_interface_s_mtu() {
    let mut candidates: Vec<(IpAddr, u32, String)> = Vec::new();
    for (addr, name) in non_loopback_addresses() {
        let Some(mtu) = sysfs_mtu(&name) else {
            continue;
        };
        candidates.push((addr, mtu, name));
    }
    let mut checked = 0;
    for (addr, mtu, name) in candidates {
        // Discovery falls through below the session's range; skip
        // such interfaces rather than compare against the fallback.
        if !(1280..=65536).contains(&mtu) {
            continue;
        }
        let (bearer, reported) = match BatchIoUring::bind_for_path(
            SocketAddr::new(addr, 0),
            256,
            64,
            1 << 20,
        ) {
                Ok(pair) => pair,
                Err(e) => {
                    eprintln!("skip {name} ({addr}): bind failed: {e}");
                    continue;
                }
            };
        assert_eq!(
            reported, mtu,
            "{name} ({addr}): discovery must report the interface's MTU"
        );
        assert_eq!(Bearer::path_mtu(&bearer), mtu);
        assert!(mtu >= 1280, "interface MTU must be at least the IPv6 minimum");
        checked += 1;
        break; // one interface proves the plumbing
    }
    assert!(
        checked > 0,
        "no bindable non-loopback interface with an MTU in 1280..=65536"
    );
}

/// `path_mtu_to` asks the route through a connected socket, and the
/// loopback route answers what the kernel really has: IPv6 ::1 is
/// the device MTU 65536; IPv4 127.0.0.1 comes back 65535 -- the
/// kernel caps every reported IPv4 route MTU at IP_MAX_MTU (0xFFFF,
/// `ipv4_mtu()` in net/ipv4/route.c), one byte under the device's
/// 65536. Both are the kernel's deterministic answers, asserted as
/// such.
#[test]
fn path_mtu_to_loopback_is_the_route_s_mtu() {
    let v4 = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    assert_eq!(
        path_mtu_to(v4.local_addr().unwrap()).unwrap(),
        65535,
        "the kernel's IP_MAX_MTU cap on every reported IPv4 route MTU"
    );
    let v6 = std::net::UdpSocket::bind("[::1]:0").unwrap();
    assert_eq!(path_mtu_to(v6.local_addr().unwrap()).unwrap(), 65536);
}
