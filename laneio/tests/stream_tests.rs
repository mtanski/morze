//! Integration tests for `laneio::stream` (`TcpStreamDriver` + `FiberTcpStream`).

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use laneio::stream::{
    ConnConfig, FiberTcpStream, ListenerConfig, TcpConnId, TcpEvent, TcpOwnerTag, TcpStreamDriver,
    TcpStreamOp,
};
use reactor::{GenericFiber, GenericFiberStatus};

const OWNER_SERVER: TcpOwnerTag = TcpOwnerTag(1);
const OWNER_CLIENT: TcpOwnerTag = TcpOwnerTag(2);

#[test]
fn shared_driver_coexisting_server_and_client_large_payload() {
    let mut driver = TcpStreamDriver::new(64, 128).expect("driver");
    let std_listener = TcpListener::bind("127.0.0.1:0").expect("std bind");
    let listen_addr = std_listener.local_addr().unwrap();
    let _lid = driver.add_listener(
        std_listener.into(),
        ListenerConfig {
            tcp_nodelay: true,
            owner: OWNER_SERVER,
            ..ListenerConfig::default()
        },
    );

    // Build a 1 MiB payload to exercise partial send_all and multi-chunk recv_slice.
    let payload: Vec<u8> = (0..(1024 * 1024)).map(|i| (i * 31 + 7) as u8).collect();
    let expected = Arc::new(payload.clone());
    let client_conn = driver
        .connect(
            listen_addr,
            ConnConfig {
                recv_buf_len: 32 * 1024,
                owner: OWNER_CLIENT,
            },
        )
        .expect("connect");

    let mut fibers: HashMap<TcpConnId, GenericFiber<TcpStreamOp, i32, ()>> = HashMap::new();
    let server_verified = Arc::new(AtomicBool::new(false));
    let mut client_sent = false;
    let mut client_done = false;
    let mut events = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);

    while !(client_done && server_verified.load(Ordering::Acquire)) && Instant::now() < deadline {
        events.clear();
        driver.poll_into(&mut events);
        for ev in events.drain(..) {
            match ev {
                TcpEvent::Accepted { owner, conn, .. } => {
                    assert_eq!(owner, OWNER_SERVER);
                    let exp = Arc::clone(&expected);
                    let verified = Arc::clone(&server_verified);
                    let mut fiber = GenericFiber::spawn(move |api| {
                        let mut stream = FiberTcpStream::direct(api);
                        let mut buf = vec![0u8; exp.len()];
                        stream.read_exact(&mut buf).expect("server read_exact");
                        assert_eq!(&buf[..], &exp[..]);
                        verified.store(true, Ordering::Release);
                        stream.close();
                    });
                    if let GenericFiberStatus::Waiting(op) = fiber.start() {
                        assert!(unsafe { driver.submit_raw_op(conn, op) });
                    }
                    fibers.insert(conn, fiber);
                }
                TcpEvent::RawOpDone {
                    owner,
                    conn,
                    result,
                } => {
                    assert_eq!(owner, OWNER_SERVER);
                    if let Some(mut fiber) = fibers.remove(&conn) {
                        match fiber.resume(result) {
                            GenericFiberStatus::Waiting(op) => {
                                let _ = unsafe { driver.submit_raw_op(conn, op) };
                                fibers.insert(conn, fiber);
                            }
                            GenericFiberStatus::Done(()) => driver.close(conn),
                        }
                    }
                }
                TcpEvent::Connected { owner, conn } => {
                    assert_eq!(owner, OWNER_CLIENT);
                    assert_eq!(conn, client_conn);
                    driver.send_all(conn, payload.clone()).expect("send_all");
                }
                TcpEvent::SendDone { owner, conn } => {
                    assert_eq!(owner, OWNER_CLIENT);
                    assert_eq!(conn, client_conn);
                    client_sent = true;
                    driver.close(conn);
                }
                TcpEvent::Closed { owner, conn, .. } => {
                    if owner == OWNER_CLIENT && conn == client_conn {
                        client_done = true;
                    } else if owner == OWNER_SERVER {
                        fibers.remove(&conn);
                    }
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
        if !(client_done && server_verified.load(Ordering::Acquire)) {
            let _ = driver.wait_once(5_000);
        }
    }
    assert!(client_sent && client_done && server_verified.load(Ordering::Acquire));
}

#[test]
fn managed_client_large_payload_and_fiber_server_echo_on_one_driver() {
    let std_listener = TcpListener::bind("127.0.0.1:0").expect("std bind");
    let addr = std_listener.local_addr().expect("addr");
    let mut driver = TcpStreamDriver::new(64, 128).expect("driver");
    let _lid = driver.add_listener(
        std_listener.into(),
        ListenerConfig {
            tcp_nodelay: true,
            owner: OWNER_SERVER,
            ..ListenerConfig::default()
        },
    );

    // 512 KiB payload echoed back by a stackful GenericFiber using FiberTcpStream.
    let payload: Vec<u8> = (0..(512 * 1024)).map(|i| (i * 17 + 3) as u8).collect();
    let expected_len = payload.len();
    let client_conn = driver
        .connect(
            addr,
            ConnConfig {
                recv_buf_len: 16 * 1024,
                owner: OWNER_CLIENT,
            },
        )
        .expect("connect");

    let mut fibers: HashMap<TcpConnId, GenericFiber<TcpStreamOp, i32, ()>> = HashMap::new();
    let mut client_recv = Vec::with_capacity(expected_len);
    let mut client_sent = false;
    let server_done = Arc::new(AtomicBool::new(false));
    let mut events = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);

    while client_recv.len() < expected_len && Instant::now() < deadline {
        events.clear();
        driver.poll_into(&mut events);
        for ev in events.drain(..) {
            match ev {
                TcpEvent::Accepted { owner, conn, .. } => {
                    assert_eq!(owner, OWNER_SERVER);
                    let flag = Arc::clone(&server_done);
                    let mut fiber = GenericFiber::spawn(move |api| {
                        let mut stream = FiberTcpStream::direct(api);
                        let mut buf = vec![0u8; expected_len];
                        stream.read_exact(&mut buf).expect("fiber read_exact");
                        stream.write_all(&buf).expect("fiber write_all");
                        flag.store(true, Ordering::Release);
                        stream.close();
                    });
                    if let GenericFiberStatus::Waiting(op) = fiber.start() {
                        assert!(unsafe { driver.submit_raw_op(conn, op) });
                    }
                    fibers.insert(conn, fiber);
                }
                TcpEvent::RawOpDone {
                    owner,
                    conn,
                    result,
                } => {
                    assert_eq!(owner, OWNER_SERVER);
                    if let Some(mut fiber) = fibers.remove(&conn) {
                        match fiber.resume(result) {
                            GenericFiberStatus::Waiting(op) => {
                                let _ = unsafe { driver.submit_raw_op(conn, op) };
                                fibers.insert(conn, fiber);
                            }
                            GenericFiberStatus::Done(()) => {
                                driver.close(conn);
                            }
                        }
                    }
                }
                TcpEvent::Connected { owner, conn } => {
                    assert_eq!(owner, OWNER_CLIENT);
                    assert_eq!(conn, client_conn);
                    driver.arm_recv(conn).expect("arm_recv");
                    driver.send_all(conn, payload.clone()).expect("send_all");
                }
                TcpEvent::SendDone { owner, conn } => {
                    assert_eq!(owner, OWNER_CLIENT);
                    assert_eq!(conn, client_conn);
                    client_sent = true;
                }
                TcpEvent::Recv { owner, conn, len } => {
                    assert_eq!(owner, OWNER_CLIENT);
                    let slice = driver.recv_slice(conn, len).expect("recv_slice");
                    client_recv.extend_from_slice(slice);
                    if client_recv.len() < expected_len {
                        driver.arm_recv(conn).expect("re-arm recv");
                    }
                }
                TcpEvent::Closed { owner, conn, .. } => {
                    if owner == OWNER_SERVER {
                        fibers.remove(&conn);
                    }
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
        if client_recv.len() < expected_len {
            let _ = driver.wait_once(5_000);
        }
    }

    assert!(client_sent);
    assert!(server_done.load(Ordering::Acquire));
    assert_eq!(client_recv, payload);

    let report = driver.shutdown_and_drain();
    assert!(report.unclosed_raw_conns.is_empty());
    for cid in report.unclosed_raw_conns {
        if let Some(f) = fibers.remove(&cid) {
            std::mem::forget(f);
        }
    }
}

#[test]
fn raw_vs_managed_exclusion_and_recv_slice_guard() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut peer = TcpStream::connect(addr).expect("peer connect");
    let (srv_stream, _) = listener.accept().expect("accept");

    let mut driver = TcpStreamDriver::new(16, 32).expect("driver");
    let conn = driver.attach_fd(
        srv_stream.into(),
        ConnConfig {
            recv_buf_len: 1024,
            owner: OWNER_SERVER,
        },
    );
    // arm_recv queues a managed Recv SQE; recv_slice must return None while in flight.
    driver.arm_recv(conn).expect("arm_recv");
    assert!(driver.recv_slice(conn, 16).is_none());
    // submit_raw_op must fail while managed recv is active.
    let mut stack_buf = [0u8; 8];
    assert!(!unsafe {
        driver.submit_raw_op(
            conn,
            TcpStreamOp::Recv {
                ptr: stack_buf.as_mut_ptr(),
                len: stack_buf.len() as u32,
            },
        )
    });
    // Closing via submit_raw_op rejection drains cleanly with zero unclosed raw conns.
    let report = driver.shutdown_and_drain();
    assert!(report.unclosed_raw_conns.is_empty());
    // Operations after shutdown_and_drain must fail closed.
    assert!(driver.connect(addr, ConnConfig::default()).is_err());
    assert!(driver.arm_recv(conn).is_err());
    assert!(driver.send_all(conn, b"nope".to_vec()).is_err());
    peer.write_all(b"").ok();
}

#[test]
fn connect_refused_and_drop_with_inflight_raw_op_eof() {
    // 1. ECONNREFUSED via TcpStreamDriver::connect.
    let tmp = TcpListener::bind("127.0.0.1:0").expect("bind");
    let refused_addr = tmp.local_addr().expect("addr");
    drop(tmp);

    let mut driver = TcpStreamDriver::new(16, 32).expect("driver");
    let cid = driver
        .connect(refused_addr, ConnConfig::default())
        .expect("connect");
    let mut events = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut saw_refused = false;
    while !saw_refused && Instant::now() < deadline {
        events.clear();
        driver.poll_into(&mut events);
        for ev in events.drain(..) {
            if let TcpEvent::ConnectFailed { conn, err, .. } = ev {
                assert_eq!(conn, cid);
                assert_eq!(err.raw_os_error(), Some(libc::ECONNREFUSED));
                saw_refused = true;
            }
        }
        if !saw_refused {
            let _ = driver.wait_once(5_000);
        }
    }
    assert!(saw_refused);

    // 2. Drop driver with active accept + raw fiber recv SQE; peer sees EOF promptly.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut peer = TcpStream::connect(addr).expect("peer connect");
    peer.set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
    let (srv_stream, _) = listener.accept().expect("accept");

    let mut drv2 = TcpStreamDriver::new(16, 32).expect("driver2");
    let _lid = drv2.add_listener(listener.into(), ListenerConfig::default());
    let conn = drv2.attach_fd(srv_stream.into(), ConnConfig { recv_buf_len: 0, owner: OWNER_SERVER });
    let mut fiber = GenericFiber::spawn(move |api| {
        let mut s = FiberTcpStream::direct(api);
        let mut buf = [0u8; 64];
        let _ = s.read(&mut buf);
    });
    if let GenericFiberStatus::Waiting(op) = fiber.start() {
        assert!(unsafe { drv2.submit_raw_op(conn, op) });
    }
    let _ = drv2.submit_if_queued();

    let report = drv2.shutdown_and_drain();
    assert!(report.unclosed_raw_conns.is_empty(), "expected clean cancel reap");
    drop(fiber);
    drop(drv2);

    let mut buf = [0u8; 8];
    assert_eq!(peer.read(&mut buf).expect("peer read"), 0);
}

#[test]
fn ipv6_loopback_and_tiny_ring_sq_pressure() {
    // Tiny ring SQ pressure test with 8 concurrent echo connections.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv_thread = std::thread::spawn(move || {
        let mut handlers = Vec::new();
        for _ in 0..8 {
            let (mut s, _) = listener.accept().expect("accept");
            handlers.push(std::thread::spawn(move || {
                let mut buf = [0u8; 4096];
                let n = s.read(&mut buf).expect("srv read");
                s.write_all(&buf[..n]).expect("srv write");
            }));
        }
        for h in handlers {
            h.join().expect("join");
        }
    });

    let mut driver = TcpStreamDriver::new(8, 16).expect("tiny ring");
    let mut conns = Vec::new();
    let mut received: HashMap<TcpConnId, Vec<u8>> = HashMap::new();
    for i in 0..8u8 {
        let cid = driver
            .connect(
                addr,
                ConnConfig {
                    recv_buf_len: 1024,
                    owner: TcpOwnerTag(i as u32),
                },
            )
            .expect("connect");
        conns.push(cid);
        received.insert(cid, Vec::new());
    }

    let mut events = Vec::new();
    let mut completed = 0usize;
    let deadline = Instant::now() + Duration::from_secs(10);
    while completed < 8 && Instant::now() < deadline {
        events.clear();
        driver.poll_into(&mut events);
        for ev in events.drain(..) {
            match ev {
                TcpEvent::Connected { owner, conn } => {
                    driver.arm_recv(conn).expect("arm");
                    driver.send_all(conn, vec![owner.0 as u8; 2048]).expect("send");
                }
                TcpEvent::Recv { owner, conn, len } => {
                    let s = driver.recv_slice(conn, len).expect("slice");
                    let buf = received.get_mut(&conn).unwrap();
                    buf.extend_from_slice(s);
                    if buf.len() == 2048 {
                        assert!(buf.iter().all(|&b| b == owner.0 as u8));
                        completed += 1;
                        driver.close(conn);
                    } else {
                        driver.arm_recv(conn).expect("re-arm");
                    }
                }
                TcpEvent::SendDone { .. } | TcpEvent::Closed { .. } => {}
                other => panic!("unexpected event under SQ pressure: {other:?}"),
            }
        }
        if completed < 8 {
            let _ = driver.wait_once(5_000);
        }
    }
    assert_eq!(completed, 8);
    srv_thread.join().expect("srv thread");

    // Optional IPv6 loopback check (skip only if kernel disables IPv6).
    let v6_listener = match TcpListener::bind("[::1]:0") {
        Ok(l) => l,
        Err(e) if matches!(e.raw_os_error(), Some(libc::EADDRNOTAVAIL | libc::EAFNOSUPPORT)) => {
            return;
        }
        Err(e) => panic!("ipv6 bind failed unexpectedly: {e}"),
    };
    let v6_addr = v6_listener.local_addr().unwrap();
    let v6_srv = std::thread::spawn(move || {
        let (mut s, _) = v6_listener.accept().expect("v6 accept");
        let mut buf = [0u8; 4];
        s.read_exact(&mut buf).expect("v6 read");
        assert_eq!(&buf, b"v6ok");
        s.write_all(b"pong").expect("v6 write");
    });

    let mut v6_driver = TcpStreamDriver::new(16, 32).expect("v6 driver");
    let v6_cid = v6_driver
        .connect(v6_addr, ConnConfig::default())
        .expect("v6 connect");
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while got.len() < 4 && Instant::now() < deadline {
        events.clear();
        v6_driver.poll_into(&mut events);
        for ev in events.drain(..) {
            match ev {
                TcpEvent::Connected { conn, .. } if conn == v6_cid => {
                    v6_driver.arm_recv(conn).expect("arm");
                    v6_driver.send_all(conn, b"v6ok".to_vec()).expect("send");
                }
                TcpEvent::Recv { conn, len, .. } if conn == v6_cid => {
                    got.extend_from_slice(v6_driver.recv_slice(conn, len).unwrap());
                }
                TcpEvent::SendDone { .. } | TcpEvent::Closed { .. } => {}
                other => panic!("unexpected v6 event: {other:?}"),
            }
        }
        if got.len() < 4 {
            let _ = v6_driver.wait_once(5_000);
        }
    }
    assert_eq!(&got, b"pong");
    v6_srv.join().expect("v6 srv");
}

#[test]
fn tcp_fiber_table_handles_tcp_external_ops_and_drop_safety() {
    use laneio::stream::{FiberStep, TcpFiberTable};

    #[derive(Debug)]
    enum MixedOp {
        Tcp(TcpStreamOp),
        Double(i32),
    }

    #[derive(Debug)]
    enum MixedRes {
        Io(i32),
        Val(i32),
    }

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let client_thread = std::thread::spawn(move || {
        let mut s = TcpStream::connect(addr).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        s.write_all(&[7u8]).expect("write");
        let mut out = [0u8; 1];
        s.read_exact(&mut out).expect("read");
        assert_eq!(out[0], 14);
    });

    let mut driver = TcpStreamDriver::new(16, 32).expect("driver");
    let _lid = driver.add_listener(
        listener.into(),
        ListenerConfig {
            owner: OWNER_SERVER,
            ..ListenerConfig::default()
        },
    );

    let mut table: TcpFiberTable<MixedOp, MixedRes> = TcpFiberTable::new();
    let split = |op| match op {
        MixedOp::Tcp(t) => Ok(t),
        other => Err(other),
    };
    let mut events = Vec::new();
    let mut pending_ext: Option<(TcpConnId, i32)> = None;
    let mut done = false;
    let deadline = Instant::now() + Duration::from_secs(5);

    while !done && Instant::now() < deadline {
        events.clear();
        driver.poll_into(&mut events);
        for ev in events.drain(..) {
            match ev {
                TcpEvent::Accepted { conn, .. } => {
                    let fiber = GenericFiber::spawn(|api| {
                        let mut b = [0u8; 1];
                        {
                            let mut s = FiberTcpStream::new(api, MixedOp::Tcp, |r| match r {
                                MixedRes::Io(n) => n,
                                _ => -libc::EIO,
                            });
                            s.read_exact(&mut b).expect("read 1");
                        }
                        let doubled = match api.yield_op(MixedOp::Double(i32::from(b[0]))) {
                            MixedRes::Val(v) => v as u8,
                            _ => panic!("expected Val"),
                        };
                        let mut s = FiberTcpStream::new(api, MixedOp::Tcp, |r| match r {
                            MixedRes::Io(n) => n,
                            _ => -libc::EIO,
                        });
                        s.write_all(&[doubled]).expect("write 1");
                        s.close();
                    });
                    if let FiberStep::WaitingExternal(MixedOp::Double(v)) =
                        table.start(&mut driver, conn, fiber, split)
                    {
                        pending_ext = Some((conn, v));
                    }
                }
                TcpEvent::RawOpDone { conn, result, .. } => {
                    if let FiberStep::WaitingExternal(MixedOp::Double(v)) =
                        table.resume_io(&mut driver, conn, MixedRes::Io(result), split)
                    {
                        pending_ext = Some((conn, v));
                    }
                }
                TcpEvent::Closed { conn, .. } => {
                    table.on_closed(conn);
                    done = true;
                }
                _ => {}
            }
        }
        if let Some((conn, v)) = pending_ext.take() {
            assert!(matches!(
                table.resume_external(&mut driver, conn, MixedRes::Val(v * 2), split),
                FiberStep::WaitingTcp
            ));
        }
        if !done {
            let _ = driver.wait_once(5_000);
        }
    }
    assert!(done);
    client_thread.join().expect("client thread");
    let report = driver.shutdown_and_drain();
    assert!(report.unclosed_raw_conns.is_empty());
    table.quarantine_unclosed(&report);
    assert!(table.is_empty());
}

#[test]
fn tcp_fiber_table_drop_with_inflight_raw_op_is_safe() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut peer = TcpStream::connect(addr).expect("connect");
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let (srv, _) = listener.accept().expect("accept");

    let mut driver = TcpStreamDriver::new(16, 32).expect("driver");
    let conn = driver.attach_fd(
        srv.into(),
        ConnConfig {
            recv_buf_len: 0,
            owner: OWNER_SERVER,
        },
    );
    let mut table: laneio::stream::TcpFiberTable<TcpStreamOp, i32> =
        laneio::stream::TcpFiberTable::new();
    let fiber = GenericFiber::spawn(|api| {
        let mut s = FiberTcpStream::direct(api);
        let mut buf = [0u8; 32];
        let _ = s.read(&mut buf);
    });
    assert!(matches!(
        table.start(&mut driver, conn, fiber, Ok),
        laneio::stream::FiberStep::WaitingTcp
    ));
    let _ = driver.submit_if_queued();

    // Dropping table before driver drains must quarantine (not UAF) the fiber.
    drop(table);
    let report = driver.shutdown_and_drain();
    assert!(report.unclosed_raw_conns.is_empty());
    let mut buf = [0u8; 8];
    assert_eq!(peer.read(&mut buf).expect("eof"), 0);
}
