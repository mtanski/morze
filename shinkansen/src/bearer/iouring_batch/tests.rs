use super::bind::{retry_on_enomem, rx_sizing_for_path};
use super::*;
use crate::bearer::Bearer;
use std::os::unix::io::AsRawFd;

#[test]
fn retry_on_enomem_succeeds_within_the_ladder() {
    let delays = [0u64; 4];
    let mut calls = 0usize;
    let got = retry_on_enomem(&delays, || {
        calls += 1;
        if calls < 3 {
            Err(io::Error::from(io::ErrorKind::OutOfMemory))
        } else {
            Ok(calls)
        }
    })
    .unwrap();
    assert_eq!(got, 3);
    assert_eq!(calls, 3);
}

#[test]
fn retry_on_enomem_returns_the_error_after_the_ladder() {
    let delays = [0u64; 3];
    let mut calls = 0usize;
    let err = retry_on_enomem(&delays, || -> io::Result<usize> {
        calls += 1;
        Err(io::Error::from(io::ErrorKind::OutOfMemory))
    })
    .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::OutOfMemory);
    assert_eq!(calls, delays.len() + 1);
}

#[test]
fn retry_on_enomem_returns_other_errors_at_once() {
    let delays = [0u64; 4];
    let mut calls = 0usize;
    let err = retry_on_enomem(&delays, || -> io::Result<usize> {
        calls += 1;
        Err(io::Error::from(io::ErrorKind::AddrInUse))
    })
    .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(calls, 1);
}

#[test]
fn loopback_round_trip_enters_are_pinned_per_site() {
    let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let ring = bearer.shared_ring();
    let peer = bearer.local_addr();

    let before = ring.enters_snapshot();
    assert_eq!(
        before.total_enters(),
        0,
        "bind enters nothing: the arm belongs to the owning thread"
    );

    let payload = [7u8; 64];
    assert_eq!(
        bearer.send_batch(&[(peer, &payload)]).unwrap(),
        1,
        "one datagram in, one datagram accepted"
    );
    const WAITS: usize = 2;
    for _ in 0..WAITS {
        bearer.wait_for_completion(10_000).unwrap();
    }

    let mut buf = vec![0u8; 4096];
    let mut got = 0usize;
    let mut extra_waits = 0usize;
    while got == 0 {
        match bearer.poll_recv(&mut buf).unwrap() {
            Some((n, _)) => {
                assert_eq!(n, 64);
                got += 1;
            }
            None => {
                bearer.wait_for_completion(10_000).unwrap();
                extra_waits += 1;
            }
        }
    }
    assert!(bearer.poll_recv(&mut buf).unwrap().is_none());

    let after = ring.enters_snapshot();
    let send = after.sites[enters::SEND_BATCH];
    assert_eq!(
        send.submit_only - before.sites[enters::SEND_BATCH].submit_only,
        1,
        "the batch send submits exactly once"
    );
    let wait = after.sites[enters::BEARER_WAIT];
    assert_eq!(
        wait.both - before.sites[enters::BEARER_WAIT].both,
        (WAITS + extra_waits) as u64,
        "every blocking wait is exactly one submit-and-wait enter"
    );
    assert_eq!(wait.wait, 0, "no pure-wait enter exists on this path");
    let reap = after.sites[enters::REAP_FLUSH];
    let reap_enters = reap.submit_only - before.sites[enters::REAP_FLUSH].submit_only;
    assert!(
        reap_enters <= 1 + extra_waits as u64,
        "the drain reaps empty once per empty poll_recv at most: {reap_enters}"
    );
    if !ring.has_taskrun_flag() {
        assert!(
            reap_enters >= 1,
            "without TASKRUN_FLAG the empty poll_recv must flush once: {reap_enters}"
        );
    }
    let arm = after.sites[enters::ARM_MULTISHOT];
    assert_eq!(
        arm,
        laneio::enters::SiteSnapshot {
            submit_only: 1,
            wait: 0,
            both: 0,
        }
    );
    assert_eq!(after.sites[enters::LANE_ROUND_SUBMIT].total(), 0);
    assert_eq!(after.sites[enters::DEVICE_SUBMIT].total(), 0);
    assert!(
        after.cqes >= 2,
        "the round trip harvests at least TX+RX CQEs: {}",
        after.cqes
    );
}

#[test]
fn foreign_completions_are_parked_not_dropped() {
    let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let ring = bearer.shared_ring();
    let (before_sent, before_received) = (bearer.sent, bearer.received);
    let before_tx_pending = bearer.tx_pending;
    let before_metrics = bearer.metrics();

    let device_ud = laneio::tag(laneio::DOMAIN_DEVICE) | 7;
    let odd_ud: u64 = 0x0000_DEAD_C0DE_0001;
    assert!(ring.push_nop(device_ud));
    assert!(ring.push_nop(odd_ud));
    assert_eq!(ring.submit().unwrap(), 2);

    bearer.reap().unwrap();

    let mut device: Vec<(u64, i32)> = Vec::new();
    ring.take(laneio::DOMAIN_DEVICE, &mut device);
    assert_eq!(device, [(device_ud, 0)]);
    assert!(!ring.pending(laneio::DOMAIN_DEVICE));

    let mut stray: Vec<(u64, i32)> = Vec::new();
    ring.take_unrouted(&mut stray);
    assert_eq!(stray, [(odd_ud, 0)]);

    assert_eq!(bearer.sent, before_sent);
    assert_eq!(bearer.received, before_received);
    assert_eq!(bearer.tx_pending, before_tx_pending);
    assert_eq!(bearer.metrics(), before_metrics);

    assert!(!ring.pending(laneio::DOMAIN_NETWORK));
    assert!(!ring.has_pending());
}

#[test]
fn shared_ring_sizing_reserves_the_device_domain() {
    assert_eq!(DEVICE_RING_RESERVE, 1024);
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let (sq, cq) = bearer.ring_sizes();
    assert!(
        sq >= DEVICE_RING_RESERVE + DEFAULT_TX_SLOTS as u32 + 16,
        "SQ entries {sq} must carry the device reserve + TX slots + 16"
    );
    assert!(
        cq >= DEFAULT_RX_BUFFERS as u32 + DEFAULT_TX_SLOTS as u32 + DEVICE_RING_RESERVE + 64,
        "CQ entries {cq} must carry rx + tx + the device reserve + 64"
    );
}

#[test]
fn lane_budget_default_sums_demands_and_margins() {
    let device = laneio::Demand {
        sq: DEVICE_RING_RESERVE,
        cq: DEVICE_RING_RESERVE,
    };
    let b = lane_budget(DEFAULT_RX_BUFFERS as u32, DEFAULT_TX_SLOTS as u32, device);
    assert_eq!(DEFAULT_RX_BUFFERS, 256);
    assert_eq!(DEFAULT_TX_SLOTS, 64);
    assert_eq!(b.sq(), 1 + 64 + 1024 + 16);
    assert_eq!(b.sq(), 1105);
    assert_eq!(b.cq(), 256 + 64 + 1024 + 64);
    assert_eq!(b.cq(), 1408);
    assert!(b.check().is_ok());
    assert_eq!(b.network(), laneio::Demand { sq: 65, cq: 320 });
}

#[test]
fn lane_budget_400g_sums_demands_and_margins() {
    let device = laneio::Demand {
        sq: DEVICE_RING_RESERVE,
        cq: DEVICE_RING_RESERVE,
    };
    let b = lane_budget(1024, 64, device);
    assert_eq!(b.sq(), 1 + 64 + 1024 + 16);
    assert_eq!(b.cq(), 1024 + 64 + 1024 + 64);
    assert_eq!(b.cq(), 2176);
    assert!(b.check().is_ok());
}

#[test]
fn bind_with_sizing_builds_the_ring_from_the_budget() {
    let device = laneio::Demand {
        sq: DEVICE_RING_RESERVE,
        cq: DEVICE_RING_RESERVE,
    };
    let b = lane_budget(256, 64, device);
    let bearer =
        BatchIoUring::bind_with_sizing("127.0.0.1:0".parse().unwrap(), 4096, 256, 64).unwrap();
    assert_eq!(bearer.ring_sizes(), (b.sq(), b.cq()));
    assert_eq!(bearer.ring_sizes(), (1105, 1408));
    let ring = bearer.shared_ring();
    assert_eq!(ring.budget(), (b.sq(), b.cq()));
    assert_eq!(ring.network_sq_demand(), Some(65));
}

#[test]
fn every_profile_budget_is_sized() {
    use crate::config::Profile;
    let device = laneio::Demand {
        sq: DEVICE_RING_RESERVE,
        cq: DEVICE_RING_RESERVE,
    };
    for profile in [
        Profile::Client,
        Profile::Edge,
        Profile::Storage100G,
        Profile::Storage400G,
    ] {
        let limits = profile.limits();
        let budget = lane_budget(limits.rx_buffers as u32, limits.tx_slots as u32, device);
        assert!(
            budget.check().is_ok(),
            "{profile:?}: budget must be sized: {:?}",
            budget.check()
        );
        assert!(
            budget.sq() >= 1 + limits.tx_slots as u32 + DEVICE_RING_RESERVE,
            "{profile:?}: SQ {} must carry 1 + tx {} + device reserve",
            budget.sq(),
            limits.tx_slots
        );
        assert!(
            budget.cq()
                >= limits.rx_buffers as u32 + limits.tx_slots as u32 + DEVICE_RING_RESERVE,
            "{profile:?}: CQ {} must carry rx + tx + device reserve",
            budget.cq()
        );
    }
}

#[test]
fn bind_for_path_enables_pmtudisc_on_the_socket() {
    let read = |fd: std::os::unix::io::RawFd, level: libc::c_int, opt: libc::c_int| -> libc::c_int {
        let mut v: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                fd,
                level,
                opt,
                &mut v as *mut _ as *mut libc::c_void,
                &mut len,
            )
        };
        assert_eq!(rc, 0, "getsockopt: {}", io::Error::last_os_error());
        v
    };
    let (v4, mtu) =
        BatchIoUring::bind_for_path("127.0.0.1:0".parse().unwrap(), 256, 64, 1 << 20).unwrap();
    assert_eq!(mtu, 65536);
    assert_eq!(
        read(
            v4.socket.as_raw_fd(),
            libc::IPPROTO_IP,
            libc::IP_MTU_DISCOVER
        ),
        libc::IP_PMTUDISC_DO,
        "bind_for_path: PMTUDISC DO"
    );
    let (v6, mtu) =
        BatchIoUring::bind_for_path("[::1]:0".parse().unwrap(), 256, 64, 1 << 20).unwrap();
    assert_eq!(mtu, 65536);
    assert_eq!(
        read(
            v6.socket.as_raw_fd(),
            libc::IPPROTO_IPV6,
            libc::IPV6_MTU_DISCOVER
        ),
        libc::IPV6_PMTUDISC_DO,
        "bind_for_path v6: PMTUDISC DO"
    );
    let plain = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    assert_eq!(
        read(
            plain.socket.as_raw_fd(),
            libc::IPPROTO_IP,
            libc::IP_MTU_DISCOVER
        ),
        libc::IP_PMTUDISC_WANT,
        "plain bind: the kernel default (WANT, 1)"
    );
}

#[test]
fn rx_sizing_for_path_sizes_a_unit_at_the_frame_size() {
    let unit = 1usize << 20;
    assert_eq!(rx_sizing_for_path(65536, 64, unit), (64, 65536));
    assert_eq!(rx_sizing_for_path(9000, 64, unit), (128, 12288));
    assert_eq!(rx_sizing_for_path(1500, 64, unit), (1024, 4096));

    assert_eq!(rx_sizing_for_path(1500, 256, unit), (1024, 4096));
    assert_eq!(rx_sizing_for_path(1500, 1024, unit), (1024, 4096));
    assert_eq!(rx_sizing_for_path(9000, 256, unit), (256, 12288));
    assert_eq!(rx_sizing_for_path(65536, 256, unit), (256, 65536));

    assert_eq!(rx_sizing_for_path(1280, 16, unit), (1024, 4096));

    assert_eq!(rx_sizing_for_path(9000, 256, 4 << 20), (512, 12288));
    assert_eq!(rx_sizing_for_path(65536, 256, 4 << 20), (256, 65536));
    assert_eq!(rx_sizing_for_path(1500, 256, 4 << 20), (4096, 4096));
    assert_eq!(rx_sizing_for_path(9000, 256, 16 << 20), (2048, 12288));
    assert_eq!(rx_sizing_for_path(65536, 256, 16 << 20), (512, 65536));
    assert_eq!(rx_sizing_for_path(1500, 256, 16 << 20), (4096, 4096));
    assert_eq!(rx_sizing_for_path(1500, 64, 1 << 10), (1024, 4096));
}

struct DropOwner {
    data: Vec<u8>,
    drops: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}
impl AsRef<[u8]> for DropOwner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}
impl Drop for DropOwner {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_multi_piece_gather_reaps_with_its_bodies_released_once() {
    use std::sync::atomic::Ordering;

    let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let peer = bearer.local_addr();

    let drops1 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops2 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let body1 = bytes::Bytes::from_owner(DropOwner {
        data: vec![0xa1u8; 512],
        drops: std::sync::Arc::clone(&drops1),
    });
    let body2 = bytes::Bytes::from_owner(DropOwner {
        data: vec![0xb2u8; 512],
        drops: std::sync::Arc::clone(&drops2),
    });
    let header = [0u8; 32];

    bearer.deferred_submit(true);
    assert_eq!(
        bearer
            .send_gathers_gso(&peer, &[(&header, body1), (&header, body2)])
            .unwrap(),
        2,
        "both pieces accepted in one segmented send"
    );
    assert_eq!(drops1.load(Ordering::SeqCst), 0, "held for the CQE");
    assert_eq!(drops2.load(Ordering::SeqCst), 0, "held for the CQE");

    bearer.deferred_submit(false);
    bearer.submit_tx().unwrap();
    let mut buf = vec![0u8; 4096];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut got = Vec::new();
    while got.len() < 2 || drops1.load(Ordering::SeqCst) + drops2.load(Ordering::SeqCst) < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "the send CQE never landed"
        );
        bearer.wait_for_completion(10_000).unwrap();
        if let Some((n, _)) = bearer.poll_recv(&mut buf).unwrap() {
            assert_eq!(n, 32 + 512, "one segmented piece per datagram");
            assert_eq!(&buf[..32], &[0u8; 32], "the gather header");
            let first = buf[32];
            assert!(
                first == 0xa1 || first == 0xb2,
                "the wire saw an owner's byte, got {first:#x}"
            );
            assert!(
                buf[32..n].iter().all(|&b| b == first),
                "one datagram = one owner's bytes, uniform"
            );
            got.push(first);
        }
    }
    assert_eq!(drops1.load(Ordering::SeqCst), 1, "released exactly once");
    assert_eq!(drops2.load(Ordering::SeqCst), 1, "released exactly once");
    assert_eq!(got.len(), 2, "both segmented datagrams arrived");
    assert!(
        got.contains(&0xa1) && got.contains(&0xb2),
        "each piece's own bytes reached the wire"
    );
}

#[test]
fn send_gathers_packs_trailing_shorter_segment_in_one_gso_send() {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut bearer = BatchIoUring::bind(addr, 4096).unwrap();
    let peer = bearer.local_addr();
    let header = [0u8; 32];
    let b1 = bytes::Bytes::from(vec![0x11u8; 512]);
    let b2 = bytes::Bytes::from(vec![0x22u8; 512]);
    let b3 = bytes::Bytes::from(vec![0x33u8; 100]);

    bearer.deferred_submit(true);
    assert_eq!(
        bearer
            .send_gathers(&peer, &[(&header, b1), (&header, b2), (&header, b3)])
            .unwrap(),
        3
    );
    assert_eq!(
        bearer.tx_pending, 1,
        "all 3 segments (full, full, short) should pack into one GSO sendmsg"
    );
    bearer.deferred_submit(false);
    bearer.submit_tx().unwrap();

    let mut buf = vec![0u8; 4096];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut got = Vec::new();
    while got.len() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "expected 3 datagrams, got {} (tx_failed={:?})",
            got.len(),
            bearer.tx_failed()
        );
        bearer.wait_for_completion(10_000).unwrap();
        while let Some((n, _)) = bearer.poll_recv(&mut buf).unwrap() {
            got.push((n, buf[32]));
            assert!(buf[32..n].iter().all(|&b| b == buf[32]));
        }
    }
    assert_eq!(
        bearer.tx_failed().0,
        0,
        "kernel must accept trailing shorter segment"
    );
    got.sort_by_key(|&(_, tag)| tag);
    assert_eq!(
        got,
        vec![(32 + 512, 0x11), (32 + 512, 0x22), (32 + 100, 0x33)]
    );
}

#[test]
fn a_probe_the_kernel_takes_of_one_multi_iovec_gso_send() {
    use std::time::{Duration, Instant};

    fn probe(
        total_each: usize,
        n: usize,
    ) -> (io::Result<usize>, (u64, i32, usize, usize), Vec<usize>) {
        let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
        let peer = bearer.local_addr();
        let header = [0u8; 64];
        let body = bytes::Bytes::from(vec![0x5au8; total_each - 64]);
        let items: Vec<(&[u8], bytes::Bytes)> =
            (0..n).map(|_| (&header[..], body.clone())).collect();
        let queued = bearer.send_gathers_gso(&peer, &items);
        bearer.submit_tx().unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut failed = (0u64, 0i32, 0usize, 0usize);
        let mut sizes: Vec<usize> = Vec::new();
        let mut buf = vec![0u8; 4096];
        while Instant::now() < deadline {
            bearer.wait_for_completion(100_000).unwrap();
            failed = bearer.tx_failed();
            while let Some((rx, _)) = bearer.poll_recv(&mut buf).unwrap() {
                sizes.push(rx);
            }
            if failed.0 > 0 || sizes.len() >= n {
                break;
            }
        }
        (queued, failed, sizes)
    }

    let cases: &[(&str, usize, usize)] = &[
        ("64B+1408 x49 (the MTU-1500 64K reply, 72128B)", 1472, 49),
        ("64B+1408 x45 (66240B)", 1472, 45),
        ("64B+1408 x44 (64768B)", 1472, 44),
        ("64B+8444 x8 (the MTU-9000 64K reply, 68064B)", 8508, 8),
        ("64B+8444 x7 (59556B)", 8508, 7),
        ("64B+13038 x5 (65510B)", 13102, 5),
        ("64B+13037 x5 (65505B)", 13101, 5),
        ("64B+16320 x2 (32768B)", 16384, 2),
        ("64B+16320 x4 (65536B)", 16384, 4),
        ("64B+16384 x1 (16448B)", 16448, 1),
    ];
    for &(label, total_each, n) in cases {
        let (queued, failed, sizes) = probe(total_each, n);
        let uniform = sizes.iter().all(|&s| s == total_each);
        println!(
            "{label}: queued={queued:?} tx_failed={failed:?} rx={} datagrams \
             sizes_uniform_at_{total_each}={uniform} first={:?}",
            sizes.len(),
            sizes.first()
        );
    }

    let (_, f49, _) = probe(1472, 49);
    assert_eq!(f49.0, 1, "49x1472=72128 refused at completion");
    assert_eq!(f49.1, libc::EMSGSIZE, "the refusal is EMSGSIZE");
    assert_eq!(f49.2, 72128, "the refused run's total bytes");
    assert_eq!(f49.3, 49, "the refused run's segment count");
    let (_, f8, _) = probe(8508, 8);
    assert_eq!(f8.0, 1, "8x8508=68064 refused at completion");
    assert_eq!(f8.1, libc::EMSGSIZE, "MTU-9000 64K run: EMSGSIZE");
    let (_, f45, _) = probe(1472, 45);
    assert_eq!(f45.0, 1, "45x1472=66240 refused at completion");
    let (q44, f44, s44) = probe(1472, 44);
    assert!(matches!(q44, Ok(44)), "44x1472=64768 queued");
    assert_eq!(f44.0, 0, "the 44-piece run was not refused");
    assert_eq!(s44.len(), 44, "all 44 datagrams looped back");
    assert!(s44.iter().all(|&s| s == 1472), "each 1472B, no coalescing");
    let (_, f10, _) = probe(13102, 5);
    assert_eq!(f10.0, 1, "5x13102=65510 > UDP_PAYLOAD_MAX refused");
    let (q05, f05, _) = probe(13101, 5);
    assert!(matches!(q05, Ok(5)), "5x13101=65505 queued");
    assert_eq!(f05.0, 0, "5x13101=65505 <= UDP_PAYLOAD_MAX not refused");
}

#[test]
fn parse_sockaddr_ipv6_28_bytes() {
    let mut buf = [0u8; 28];
    buf[0..2].copy_from_slice(&(libc::AF_INET6 as u16).to_ne_bytes());
    buf[2..4].copy_from_slice(&4433u16.to_be_bytes());
    buf[4..8].copy_from_slice(&0x0102_0304u32.to_be_bytes());
    let ip = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
    buf[8..24].copy_from_slice(&ip.octets());
    buf[24..28].copy_from_slice(&7u32.to_ne_bytes());

    let parsed = parse_sockaddr(&buf).expect("28-byte AF_INET6 must parse");
    assert_eq!(
        parsed,
        SocketAddr::V6(SocketAddrV6::new(ip, 4433, 0x0102_0304, 7))
    );
    assert!(parse_sockaddr(&buf[..27]).is_none());
}

#[test]
fn wait_for_completion_ignores_stale_tx_unsent_when_sq_empty() {
    use std::time::{Duration, Instant};

    let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let sink = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let peer = sink.local_addr().unwrap();
    bearer.arm_receive_on_owner().unwrap();
    bearer.coalesce_wait = true;

    let header = [0u8; 32];
    let body = bytes::Bytes::from(vec![0x5au8; 64]);
    for _ in 0..4 {
        assert_eq!(
            bearer
                .send_gathers_gso(&peer, &[(&header, body.clone())])
                .unwrap(),
            1
        );
    }
    assert_eq!(bearer.tx_unsent, 4);
    assert_eq!(bearer.shared_ring().sq_len(), 4);

    bearer.submit_tx().unwrap();
    assert_eq!(bearer.tx_unsent, 4);
    assert_eq!(bearer.shared_ring().sq_len(), 4);

    bearer.shared_ring().submit_at(enters::SUBMIT_TX).unwrap();
    assert_eq!(bearer.shared_ring().sq_len(), 0);
    assert_eq!(bearer.tx_unsent, 4);

    bearer.wait_for_completion(1_000).unwrap();
    assert_eq!(bearer.tx_unsent, 0);

    bearer.reap().unwrap();
    for _ in 0..4 {
        assert_eq!(
            bearer
                .send_gathers_gso(&peer, &[(&header, body.clone())])
                .unwrap(),
            1
        );
    }
    assert_eq!(bearer.tx_unsent, 4);
    bearer.shared_ring().submit_at(enters::SUBMIT_TX).unwrap();
    assert_eq!(bearer.shared_ring().sq_len(), 0);
    assert_eq!(bearer.tx_unsent, 4);

    let start = Instant::now();
    bearer.wait_for_completion(200_000).unwrap();
    assert!(
        start.elapsed() < Duration::from_millis(50),
        "wait_for_completion waited for stale tx_unsent: {:?}",
        start.elapsed()
    );
    assert_eq!(bearer.tx_unsent, 0);
}

#[test]
fn multishot_state_transitions_preserve_queued_invariant() {
    let s = MultishotState::Idle;
    assert!(s.needs_arm());
    assert!(!s.is_queued());

    let s = s.on_push_ok();
    assert_eq!(s, MultishotState::QueuedInSq);
    assert!(s.needs_arm());
    assert!(s.is_queued());

    let s = s.on_submit_ok();
    assert_eq!(s, MultishotState::Armed);
    assert!(!s.needs_arm());
    assert!(!s.is_queued());

    let s = s.on_stopped();
    assert_eq!(s, MultishotState::Idle);
    assert!(s.needs_arm());
    assert!(!s.is_queued());
}

#[test]
fn reap_and_park_preserves_multishot_rx_flags_for_batch_io_uring() {
    let ring = Arc::new(laneio::Ring::new(128, 256).unwrap());
    let mut bearer = BatchIoUring::bind_on_ring(
        "127.0.0.1:0".parse().unwrap(),
        4096,
        Arc::clone(&ring),
    )
    .unwrap();
    let dst = bearer.local_addr();
    bearer.arm_receive_on_owner().unwrap();
    ring.submit().unwrap();

    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let src = sender.local_addr().unwrap();
    let payload = b"flags-preserved-via-reap-and-park";
    sender.send_to(payload, dst).unwrap();

    let _ = ring.wait(1, 500_000).unwrap();
    let reaped = ring.reap_and_park();
    assert!(reaped >= 1, "expected at least 1 CQE from kernel CQ");
    assert!(ring.pending(laneio::DOMAIN_NETWORK));

    let mut buf = [0u8; 256];
    let got = bearer.poll_recv(&mut buf).unwrap();
    let (n, peer) = got.expect("poll_recv must consume parked DOMAIN_NETWORK CQE with flags");
    assert_eq!(&buf[..n], payload);
    assert_eq!(peer, src);
}

#[test]
fn two_shared_ring_bearers_reap_preserves_sibling_rx_flags() {
    let ring = Arc::new(laneio::Ring::new(128, 256).unwrap());
    let mut a = BatchIoUring::bind_on_ring(
        "127.0.0.1:0".parse().unwrap(),
        4096,
        Arc::clone(&ring),
    )
    .unwrap();
    let mut b = BatchIoUring::bind_on_ring(
        "127.0.0.1:0".parse().unwrap(),
        4096,
        Arc::clone(&ring),
    )
    .unwrap();
    let dst_b = b.local_addr();
    a.arm_receive_on_owner().unwrap();
    b.arm_receive_on_owner().unwrap();
    ring.submit().unwrap();

    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let src = sender.local_addr().unwrap();
    let payload = b"sibling-bearer-flags-preserved";
    sender.send_to(payload, dst_b).unwrap();

    let _ = ring.wait(1, 500_000).unwrap();
    a.reap().unwrap();
    assert!(
        ring.pending(laneio::DOMAIN_NETWORK),
        "bearer A must re-park bearer B's CQE in DOMAIN_NETWORK inbox"
    );

    let mut buf = [0u8; 256];
    let (n, peer) = b
        .poll_recv(&mut buf)
        .unwrap()
        .expect("bearer B must receive its parked CQE with intact flags");
    assert_eq!(&buf[..n], payload);
    assert_eq!(peer, src);
}

#[test]
fn wait_for_completion_clears_coalesce_wait() {
    let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let sink = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let peer = sink.local_addr().unwrap();
    bearer.arm_receive_on_owner().unwrap();
    bearer.coalesce_wait = true;

    bearer.wait_for_completion(1_000).unwrap();
    assert!(
        !bearer.coalesce_wait,
        "wait_for_completion must clear coalesce_wait after returning"
    );

    let header = [0u8; 32];
    let body = bytes::Bytes::from(vec![0x5au8; 64]);
    assert_eq!(
        bearer
            .send_gathers_gso(&peer, &[(&header, body)])
            .unwrap(),
        1
    );
    assert_eq!(bearer.tx_unsent, 1);
    bearer.submit_tx().unwrap();
    assert_eq!(
        bearer.shared_ring().sq_len(),
        0,
        "subsequent small-batch submit_tx must not be suppressed"
    );
    assert_eq!(bearer.tx_unsent, 0);
}

#[test]
fn recycle_queue_concurrent_drops_and_producer_panic() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    const BUFS: usize = 64;
    const ITERS_PER_BUF: usize = 200;
    let arena = BufArena::new(4096, BUFS, 64).unwrap();
    let q = crate::bearer::RecycleQueue::new(BUFS);

    // 4 producer threads repeatedly drop leased `Buf` handles while the
    // consumer drains and immediately republishes them back to producers.
    let done = Arc::new(AtomicBool::new(false));
    let drained_total = Arc::new(AtomicUsize::new(0));
    let (txs, rxs): (Vec<_>, Vec<_>) = (0..4)
        .map(|_| std::sync::mpsc::channel::<reactor_core::buf::Buf>())
        .unzip();

    for bid in 0..BUFS {
        let b = arena.take_bid(bid as u16).expect("initial take_bid");
        txs[bid % 4].send(b).unwrap();
    }

    let mut handles = Vec::new();
    for (tid, rx) in rxs.into_iter().enumerate() {
        let q_prod = q.clone();
        handles.push(thread::spawn(move || {
            let mut count = 0usize;
            while let Ok(buf) = rx.recv() {
                q_prod.push(buf);
                count += 1;
                if tid == 0 && count == 10 {
                    // Simulate an unrelated producer panic after pushing its buffer.
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        panic!("simulated producer panic");
                    }));
                }
            }
            count
        }));
    }

    let mut seen = vec![0usize; BUFS];
    let total_target = BUFS * ITERS_PER_BUF;
    while drained_total.load(Ordering::Relaxed) < total_target {
        q.drain_with(|buf| {
            let bid = buf.bid() as usize;
            let got = drained_total.fetch_add(1, Ordering::Relaxed) + 1;
            seen[bid] += 1;
            let should_republish = seen[bid] < ITERS_PER_BUF && got <= total_target;
            drop(buf);
            if should_republish {
                let fresh = arena.take_bid(bid as u16).expect("re-lease bid");
                let _ = txs[bid % 4].send(fresh);
            }
        });
        if drained_total.load(Ordering::Relaxed) < total_target {
            thread::yield_now();
        }
    }
    done.store(true, Ordering::Release);
    drop(txs);
    for h in handles {
        h.join().expect("producer thread must not propagate panic");
    }
    assert!(q.is_empty());
    assert_eq!(q.len(), 0);
    assert_eq!(drained_total.load(Ordering::Relaxed), total_target);
    assert!(seen.iter().all(|&c| c == ITERS_PER_BUF));
}

#[test]
fn bind_with_sizing_rejects_non_power_of_two_rx_buffers() {
    let err = match BatchIoUring::bind_with_sizing("127.0.0.1:0".parse().unwrap(), 4096, 3, 64) {
        Ok(_) => panic!("non-power-of-two rx_buffers must be rejected"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn poll_recv_rejects_oversize_datagram_with_emsgsize_and_recycles() {
    let mut bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let dst = bearer.local_addr();
    bearer.arm_receive_on_owner().unwrap();

    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let payload = [0xabu8; 512];
    sender.send_to(&payload, dst).unwrap();

    let (_, _, _, posted_before, _) = bearer.ring_buffers();
    let mut small = [0u8; 64];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if let Some((n, _)) = bearer.poll_recv(&mut small).unwrap() {
            panic!("oversize datagram must not be truncated/returned (got {n} bytes)");
        }
        if bearer.rx_errors().1 != 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for oversize datagram"
        );
        bearer.wait_for_completion(50_000).unwrap();
    }
    assert_eq!(bearer.rx_errors().1, libc::EMSGSIZE);
    let (_, _, _, posted_after, _) = bearer.ring_buffers();
    assert_eq!(
        posted_after, posted_before,
        "rejected oversize datagram buffer must be recycled cleanly"
    );
}

#[test]
fn validate_rx_buffers_enforces_power_of_two_up_to_32768() {
    use super::bind::validate_rx_buffers;

    assert_eq!(validate_rx_buffers(1).unwrap(), 1);
    assert_eq!(validate_rx_buffers(256).unwrap(), 256);
    assert_eq!(validate_rx_buffers(32_768).unwrap(), 32_768);

    for bad in [0, 3, 255, 32_769, 65_535, 65_536] {
        let err = validate_rx_buffers(bad).unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidInput,
            "expected InvalidInput for rx_buffers={bad}"
        );
    }

    let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    assert_eq!(
        BatchIoUring::bind_with_sizing(addr, 4096, 65_536, 16)
            .err()
            .expect("expected error for rx_buffers=65536")
            .kind(),
        io::ErrorKind::InvalidInput
    );
    let ring = Arc::new(laneio::Ring::new(32, 64).unwrap());
    assert_eq!(
        BatchIoUring::bind_on_ring_with_sizing(addr, 4096, 65_536, 16, ring)
            .err()
            .expect("expected error for rx_buffers=65536")
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        BatchIoUring::bind_with_sizing_reuseport(addr, 4096, 65_536, 16, 1)
            .err()
            .expect("expected error for rx_buffers=65536")
            .kind(),
        io::ErrorKind::InvalidInput
    );
}
