//! Minimal XDP BPF redirect helper (`BPF_MAP_TYPE_XSKMAP`) for [`super::AfXdpBearer`].

use std::io;
use std::os::unix::io::RawFd;

use crate::bearer::af_xdp::{AfXdpError, XdpBindMode};
use crate::bearer::xdp_pkt;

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

pub(super) fn attach_link_with_fallback<F>(
    mut try_attach: F,
) -> Result<(RawFd, XdpAttachMode), AfXdpError>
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
pub(super) struct BpfInsn {
    pub(super) code: u8,
    pub(super) regs: u8, // dst_reg (low 4 bits) | src_reg (high 4 bits)
    pub(super) off: i16,
    pub(super) imm: i32,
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

/// Alias for [`XskMapProgram`], shared across multi-lane [`super::AfXdpBearer`] instances.
pub type XdpRedirectHandle = XskMapProgram;

/// Effective IPv4 UDP RX checksum verification setting.
///
/// Generic/SKB XDP and `XDP_COPY` (e.g. Linux `veth` with
/// `tx-checksum-ip-generic`) can deliver `CHECKSUM_PARTIAL` frames whose
/// UDP checksum field holds only the pseudo-header partial sum rather
/// than the finalized RFC 768 checksum. Only enforce software IPv4 UDP
/// checksum verification on `ZeroCopy` + `Native` XDP paths.
pub(super) fn effective_verify_ipv4_udp_checksum(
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
/// When `lanes > 1`, only packets whose UDP destination port lies in
/// `[port, port + lanes)` are redirected. The `XSKMAP` key is always
/// `ctx->rx_queue_index`.
pub(super) fn build_xdp_redirect_prog(
    map_fd: RawFd,
    dst_port: Option<u16>,
    lanes: u32,
) -> Vec<BpfInsn> {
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
    /// load an XDP redirect program that redirects packets addressed to
    /// `[port, port + lanes)` via `ctx->rx_queue_index` when `lanes > 1`, and
    /// attach it to `ifindex`. Callers then register each lane socket via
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
