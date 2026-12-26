use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use laneio::tcp::{decode_user_data, encode_user_data, TCP_TOKEN_MASK};
use laneio::{
    domain_of, tag, CrossLaneMesh, LaneRuntime, LaneRuntimeConfig, Ring, Source, TcpCompletion,
    TcpSource, DOMAIN_DEVICE, DOMAIN_NETWORK, DOMAIN_TCP,
};

fn reap_tcp(ring: &Ring, tcp: &mut TcpSource, out: &mut Vec<TcpCompletion>) {
    out.clear();
    let _ = ring.submit();
    let mut got = Vec::new();
    ring.with(|io| {
        for cqe in io.completion() {
            got.push((cqe.user_data(), cqe.result()));
        }
    });
    for (ud, res) in got {
        ring.park(ud, res);
    }
    tcp.drain_completions(out);
}

#[test]
fn tcp_domain_tag_round_trip() {
    assert_eq!(DOMAIN_TCP, 0x5443);
    assert_eq!(tag(DOMAIN_TCP), 0x5443_0000_0000_0000);
    let token = 0x1234_5678_9ABC;
    let ud = encode_user_data(token);
    assert_eq!(domain_of(ud), DOMAIN_TCP);
    assert_eq!(decode_user_data(ud), Some(token));
    // Upper 16 bits are masked off.
    let overflow = encode_user_data(u64::MAX);
    assert_eq!(domain_of(overflow), DOMAIN_TCP);
    assert_eq!(decode_user_data(overflow), Some(TCP_TOKEN_MASK));
    // Non-TCP tag rejected.
    assert_eq!(decode_user_data(0x0000_0000_0000_0001), None);
}

#[test]
fn tcp_reuseport_echo_through_io_uring() {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listen_fd = TcpSource::bind_reuseport(addr, 16).expect("bind_reuseport failed");

    // Discover assigned ephemeral port.
    let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    let mut sa_len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockname(
            listen_fd.as_raw_fd(),
            (&mut sa as *mut libc::sockaddr_in).cast(),
            &mut sa_len,
        )
    };
    assert_eq!(rc, 0, "getsockname failed");
    let port = u16::from_be(sa.sin_port);
    let connect_addr = SocketAddr::from(([127, 0, 0, 1], port));

    // Verify a second socket can bind the exact same address with SO_REUSEPORT,
    // then drop it before connecting so the kernel deterministically routes the
    // single test connection to `listen_fd`.
    let listen_fd_2 =
        TcpSource::bind_reuseport(connect_addr, 16).expect("second bind_reuseport failed");
    drop(listen_fd_2);

    let ring = Arc::new(Ring::new(64, 128).expect("Ring::new failed"));
    let mut tcp = TcpSource::new(Arc::clone(&ring));
    let mut completions = Vec::new();

    const TOK_ACCEPT: u64 = 1;
    const TOK_RECV: u64 = 2;
    const TOK_SEND: u64 = 3;
    const TOK_CLOSE: u64 = 4;

    assert!(tcp.queue_accept(listen_fd.as_raw_fd(), TOK_ACCEPT));
    assert_eq!(ring.submit().unwrap(), 1);

    let payload = b"hello laneio tcp";
    let done = Arc::new(AtomicBool::new(false));
    let done_c = Arc::clone(&done);
    let client = std::thread::spawn(move || {
        let mut s = TcpStream::connect(connect_addr).expect("connect failed");
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(payload).expect("write_all failed");
        let mut reply = vec![0u8; payload.len()];
        s.read_exact(&mut reply).expect("read_exact failed");
        assert_eq!(&reply, payload);
        done_c.store(true, Ordering::Release);
    });

    // Wait for accept completion.
    let accept_deadline = Instant::now() + Duration::from_secs(5);
    let conn_fd = 'accept: loop {
        assert!(Instant::now() < accept_deadline, "accept timed out");
        reap_tcp(&ring, &mut tcp, &mut completions);
        for c in &completions {
            if c.token == TOK_ACCEPT {
                assert!(c.result >= 0, "accept failed: {}", c.result);
                break 'accept c.result;
            }
        }
        let _ = ring.wait(1, 50_000);
    };

    // Recv payload.
    let mut recv_buf = vec![0u8; 64];
    assert!(unsafe {
        tcp.queue_recv(conn_fd, recv_buf.as_mut_ptr(), recv_buf.len() as u32, TOK_RECV)
    });
    assert_eq!(ring.submit().unwrap(), 1);

    let recv_deadline = Instant::now() + Duration::from_secs(5);
    let n = 'recv: loop {
        assert!(Instant::now() < recv_deadline, "recv timed out");
        reap_tcp(&ring, &mut tcp, &mut completions);
        for c in &completions {
            if c.token == TOK_RECV {
                assert!(c.result > 0, "recv failed: {}", c.result);
                break 'recv c.result as usize;
            }
        }
        let _ = ring.wait(1, 50_000);
    };
    assert_eq!(&recv_buf[..n], payload);

    // Send echoed payload back.
    assert!(unsafe { tcp.queue_send(conn_fd, recv_buf.as_ptr(), n as u32, TOK_SEND) });
    assert_eq!(ring.submit().unwrap(), 1);

    let send_deadline = Instant::now() + Duration::from_secs(5);
    'send: loop {
        assert!(Instant::now() < send_deadline, "send timed out");
        reap_tcp(&ring, &mut tcp, &mut completions);
        for c in &completions {
            if c.token == TOK_SEND {
                assert_eq!(c.result, n as i32, "short or failed send: {}", c.result);
                break 'send;
            }
        }
        let _ = ring.wait(1, 50_000);
    }

    // Close accepted socket through io_uring.
    assert!(tcp.queue_close(conn_fd, TOK_CLOSE));
    assert_eq!(ring.submit().unwrap(), 1);

    let close_deadline = Instant::now() + Duration::from_secs(5);
    'close: loop {
        assert!(Instant::now() < close_deadline, "close timed out");
        reap_tcp(&ring, &mut tcp, &mut completions);
        for c in &completions {
            if c.token == TOK_CLOSE {
                assert_eq!(c.result, 0, "close failed: {}", c.result);
                break 'close;
            }
        }
        let _ = ring.wait(1, 50_000);
    }

    client.join().expect("client thread panicked");
    assert!(done.load(Ordering::Acquire));
}

#[test]
fn lane_runtime_cross_lane_mesh_steering() {
    let cfg = LaneRuntimeConfig {
        num_lanes: 2,
        ring_sq: 32,
        ring_cq: 64,
        pin_cores: false,
        mesh_ring_cap: 16,
    };

    let saw_from_0 = Arc::new(AtomicBool::new(false));
    let saw_from_1 = Arc::new(AtomicBool::new(false));
    let saw_0_c = Arc::clone(&saw_from_0);
    let saw_1_c = Arc::clone(&saw_from_1);

    let rt = LaneRuntime::spawn_with_mesh::<u64, _>(cfg, move |lane, mut mesh| {
        assert_eq!(mesh.lane_id(), lane.lane_id);
        assert_eq!(mesh.num_lanes(), 2);
        // Self-send is rejected.
        assert_eq!(mesh.try_send(lane.lane_id, 999), Err(999));

        let peer = 1 - lane.lane_id;
        let msg = (lane.lane_id as u64) + 100;
        mesh.try_send(peer, msg).expect("peer send failed");

        let mut inbox = Vec::new();
        while !lane.is_stopped() {
            if mesh.drain_inbox(&mut inbox) > 0 {
                for v in inbox.drain(..) {
                    if lane.lane_id == 1 && v == 100 {
                        saw_0_c.store(true, Ordering::Release);
                    } else if lane.lane_id == 0 && v == 101 {
                        saw_1_c.store(true, Ordering::Release);
                    }
                }
                break;
            }
            std::thread::yield_now();
        }
        let _ = lane.now_us();
        let _ = lane.ring.sq_len();
    })
    .expect("spawn_with_mesh failed");

    // Wait briefly for both lanes to exchange messages before shutdown.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !(saw_from_0.load(Ordering::Acquire) && saw_from_1.load(Ordering::Acquire)) {
        assert!(std::time::Instant::now() < deadline, "mesh exchange timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
    rt.shutdown();
}

#[test]
fn tcp_domain_inbox_isolation_with_network_and_device() {
    let ring = Ring::new(32, 64).expect("Ring::new failed");

    let net_ud = tag(DOMAIN_NETWORK) | 1;
    let dev_ud = tag(DOMAIN_DEVICE) | 2;
    let tcp_ud = tag(DOMAIN_TCP) | 3;

    ring.park(net_ud, 10);
    ring.park(dev_ud, 20);
    ring.park(tcp_ud, 30);

    assert!(ring.pending(DOMAIN_NETWORK));
    assert!(ring.pending(DOMAIN_DEVICE));
    assert!(ring.pending(DOMAIN_TCP));

    let mut tcp_out = Vec::new();
    ring.take(DOMAIN_TCP, &mut tcp_out);
    assert_eq!(tcp_out, vec![(tcp_ud, 30)]);
    assert!(!ring.pending(DOMAIN_TCP));
    assert!(ring.pending(DOMAIN_NETWORK));
    assert!(ring.pending(DOMAIN_DEVICE));

    let mut net_out = Vec::new();
    ring.take(DOMAIN_NETWORK, &mut net_out);
    assert_eq!(net_out, vec![(net_ud, 10)]);

    let mut dev_out = Vec::new();
    ring.take(DOMAIN_DEVICE, &mut dev_out);
    assert_eq!(dev_out, vec![(dev_ud, 20)]);
}

#[test]
fn tcp_source_trait_impl_round_trip() {
    let ring = Arc::new(Ring::new(32, 64).expect("Ring::new failed"));
    let src = TcpSource::new(Arc::clone(&ring));

    assert_eq!(src.domain(), DOMAIN_TCP);
    assert!(!src.has_work());
    assert!(!src.has_queued());

    let mut entries = vec![
        io_uring::opcode::Nop::new()
            .build()
            .user_data(encode_user_data(11)),
        io_uring::opcode::Nop::new()
            .build()
            .user_data(encode_user_data(22)),
    ];
    let pushed = src.push_sqes(&mut entries);
    assert_eq!(pushed, 2);
    assert!(entries.is_empty());
    assert!(src.has_queued());

    let submitted = src.submit().expect("submit failed");
    assert_eq!(submitted, 2);

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut parked = 0usize;
    while parked < 2 {
        assert!(Instant::now() < deadline, "nop completions timed out");
        let mut got = Vec::new();
        ring.with(|io| {
            for cqe in io.completion() {
                got.push((cqe.user_data(), cqe.result()));
            }
        });
        for (ud, res) in got {
            ring.park(ud, res);
            parked += 1;
        }
        if parked < 2 {
            let _ = ring.wait(1, 50_000);
        }
    }

    assert!(src.has_work());
    assert!(src.has_queued());

    let mut out = Vec::new();
    src.take_completions(&mut out);
    out.sort_by_key(|(ud, _)| *ud);
    assert_eq!(
        out,
        vec![(encode_user_data(11), 0), (encode_user_data(22), 0)]
    );
    assert!(!src.has_work());
    assert!(!src.has_queued());
}

#[test]
fn lane_runtime_spawn_zero_lanes_errors() {
    let cfg = LaneRuntimeConfig {
        num_lanes: 0,
        ring_sq: 16,
        ring_cq: 32,
        pin_cores: false,
        mesh_ring_cap: 8,
    };
    let res = LaneRuntime::spawn(cfg, |_lane| {});
    let err = match res {
        Ok(_) => panic!("expected Err for num_lanes == 0"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn cross_lane_mesh_backpressure_on_full_ring() {
    let mut handles = CrossLaneMesh::<u64>::new(2, 2);
    let mut h0 = handles.remove(0);
    let mut h1 = handles.remove(0);

    assert_eq!(h0.try_send(1, 10), Ok(()));
    assert_eq!(h0.try_send(1, 20), Ok(()));
    assert_eq!(h0.try_send(1, 30), Err(30));

    assert!(h1.has_pending());
    let mut inbox = Vec::new();
    assert_eq!(h1.drain_inbox(&mut inbox), 2);
    assert_eq!(inbox, vec![10, 20]);
    assert!(!h1.has_pending());

    assert_eq!(h0.try_send(1, 30), Ok(()));
}

#[test]
fn lane_runtime_returns_while_lanes_loop() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let ticks = Arc::new(AtomicUsize::new(0));
    let ticks_c = Arc::clone(&ticks);
    let cfg = LaneRuntimeConfig {
        num_lanes: 2,
        ring_sq: 16,
        ring_cq: 32,
        pin_cores: false,
        mesh_ring_cap: 8,
    };
    let rt = LaneRuntime::spawn_with_mesh::<u64, _>(cfg, move |lane, _mesh| {
        while !lane.is_stopped() {
            ticks_c.fetch_add(1, Ordering::Relaxed);
            let _ = lane.ring.wait(1, 5_000);
        }
    })
    .expect("spawn_with_mesh must return while lanes are still running");
    assert_eq!(rt.num_lanes(), 2);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while ticks.load(Ordering::Relaxed) < 2 && std::time::Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(ticks.load(Ordering::Relaxed) >= 2);
    rt.shutdown();
}
