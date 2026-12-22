//! Unprivileged `SO_REUSEPORT` + `SO_ATTACH_REUSEPORT_CBPF` steering.
//!
//! All `K` lanes of a drive bind to the same `(ip, port)` with
//! `SO_REUSEPORT`. A classic BPF program attached to the reuseport
//! group selects socket index `udp_payload[12] & (K - 1)` without
//! requiring `CAP_BPF`.
//!
//! `K` must be a power of two in `{1, 2, 4, 8, 16}`.

use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::os::unix::io::RawFd;

/// Length of the UDP header in bytes. Under `SO_ATTACH_REUSEPORT_CBPF`,
/// packet offsets start at the UDP header.
pub const UDP_HEADER_LEN: u32 = 8;

/// Byte offset of the `session_id` low byte inside the UDP payload.
/// Matches `WireHeader::session_id` (bytes `16..24`) in `shinkansen::rpc::header`.
pub const SESSION_ID_BYTE_OFFSET: u32 = 16;

/// Maximum supported lane count for single-port steering.
pub const MAX_REUSEPORT_LANES: usize = 16;

// Classic BPF opcodes (from linux/filter.h).
const BPF_LD: u16 = 0x00;
const BPF_B: u16 = 0x10;
const BPF_ABS: u16 = 0x20;
const BPF_ALU: u16 = 0x04;
const BPF_AND: u16 = 0x50;
const BPF_K: u16 = 0x00;
const BPF_RET: u16 = 0x06;
const BPF_A: u16 = 0x10;

/// Verify that `lanes` is a power of two in `{1, 2, 4, 8, 16}`.
pub fn validate_lane_count(lanes: usize) -> io::Result<()> {
    if matches!(lanes, 1 | 2 | 4 | 8 | 16) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "reuseport lane count must be a power of two in {{1, 2, 4, 8, 16}}, got {lanes}"
            ),
        ))
    }
}

/// Build the classic BPF program selecting `udp_payload[12] & (lanes - 1)`.
pub fn build_reuseport_cbpf(lanes: usize) -> io::Result<Vec<libc::sock_filter>> {
    validate_lane_count(lanes)?;
    // On Linux, SO_ATTACH_REUSEPORT_CBPF executes on the UDP payload (k=0 is udp_payload[0])
    // for UDP sockets in __udp4_lib_lookup_skb? Let's use SESSION_ID_BYTE_OFFSET (12).
    let offset = SESSION_ID_BYTE_OFFSET;
    let mask = (lanes - 1) as u32;
    Ok(vec![
        // ldb [12]  (payload offset 12)
        libc::sock_filter {
            code: BPF_LD | BPF_B | BPF_ABS,
            jt: 0,
            jf: 0,
            k: offset,
        },
        // and #(K - 1)
        libc::sock_filter {
            code: BPF_ALU | BPF_AND | BPF_K,
            jt: 0,
            jf: 0,
            k: mask,
        },
        // ret a
        libc::sock_filter {
            code: BPF_RET | BPF_A,
            jt: 0,
            jf: 0,
            k: 0,
        },
    ])
}

/// Attach the `udp_payload[12] & (lanes - 1)` reuseport cBPF program to `fd`.
pub fn attach_reuseport_cbpf(fd: RawFd, lanes: usize) -> io::Result<()> {
    let mut filter = build_reuseport_cbpf(lanes)?;
    let prog = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    let ret = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_ATTACH_REUSEPORT_CBPF,
            (&prog as *const libc::sock_fprog).cast::<libc::c_void>(),
            std::mem::size_of::<libc::sock_fprog>() as libc::socklen_t,
        )
    };
    if ret != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Bind a non-blocking UDP socket with `SO_REUSEPORT` enabled and attach the
/// lane-steering cBPF program for `lanes`.
pub fn bind_reuseport_udp(local: SocketAddr, lanes: usize) -> io::Result<UdpSocket> {
    validate_lane_count(lanes)?;
    let sock = socket2::Socket::new(
        socket2::Domain::for_address(local),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    sock.set_nonblocking(true)?;
    {
        use std::os::unix::io::AsRawFd;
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
    }
    sock.bind(&local.into())?;
    let socket: UdpSocket = sock.into();
    if lanes > 1 {
        use std::os::unix::io::AsRawFd;
        attach_reuseport_cbpf(socket.as_raw_fd(), lanes)?;
    }
    Ok(socket)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_lane_counts() {
        for k in [1, 2, 4, 8, 16] {
            assert!(validate_lane_count(k).is_ok(), "expected {k} to be valid");
        }
        for k in [0, 3, 5, 6, 7, 9, 12, 15, 17, 32] {
            assert!(validate_lane_count(k).is_err(), "expected {k} to be invalid");
        }
    }

    #[test]
    fn cbpf_program_has_expected_offset_and_mask() {
        let prog = build_reuseport_cbpf(4).unwrap();
        assert_eq!(prog.len(), 3);
        assert_eq!(prog[0].k, 16);
        assert_eq!(prog[1].k, 3);
    }
}
