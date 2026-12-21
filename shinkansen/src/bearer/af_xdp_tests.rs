use super::*;
use crate::bearer::af_xdp::{ConsumerRing, ProducerRing, Umem};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::atomic::AtomicU32;
use std::time::{Duration, Instant};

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

    // 4. After >= 1s, learned `last` expires and newly present ARP entry wins.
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

#[test]
fn poll_recv_rejects_oversize_datagram_with_emsgsize() {
    let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 9000));
    let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 40001));
    let mut m = make_mock_bearer(local, peer);
    let payload = vec![0xABu8; 64];
    let mut wire = vec![0u8; xdp_pkt::HDR_LEN_V4 + payload.len()];
    let n = xdp_pkt::encode_udp(&mut wire, DST_MAC, SRC_MAC, peer, local, &payload, true).unwrap();

    let bid = 0u16;
    m.bearer.rx_slots.on_publish(bid);
    let addr = m.bearer.sock.umem.frame_addr(bid as u32).unwrap();
    m.bearer.sock.umem.slice_mut(addr, n).unwrap().copy_from_slice(&wire[..n]);
    m.rx_back.entries[0] = XdpDesc { addr, len: n as u32, options: 0 };
    m.rx_back.prod.store(1, Ordering::Release);

    let mut small_buf = [0u8; 16];
    let res = m.bearer.poll_recv(&mut small_buf).unwrap();
    assert!(res.is_none());
    let (count, last_errno) = m.bearer.rx_errors();
    assert_eq!(count, 1);
    assert_eq!(last_errno, libc::EMSGSIZE);
}

#[test]
fn seed_from_proc_arp_panics_on_lane_while_resolve_is_pure_in_memory() {
    let hit_ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 55));
    let miss_ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 200));
    let hit_mac = [0x02, 0x00, 0x00, 0x00, 0x00, 0x55];

    let panicked = std::thread::spawn(move || {
        reactor_core::enter_reactor_lane();
        let mut res = NeighborResolver::new(&[(hit_ip, hit_mac)]);
        // Pure in-memory resolve succeeds on hit and returns AddrNotAvailable on miss.
        assert_eq!(res.resolve(hit_ip).unwrap(), hit_mac);
        let err = res.resolve(miss_ip).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AddrNotAvailable);
        // Cold /proc/net/arp seeding must panic on a reactor lane thread.
        let _ = res.seed_from_proc_arp();
    })
    .join();
    assert!(
        panicked.is_err(),
        "seed_from_proc_arp must panic when enter_reactor_lane() is active"
    );
}
