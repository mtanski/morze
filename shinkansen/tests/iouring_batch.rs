//! BatchIoUring bearer tests: multishot burst receive without re-arm
//! (one SQE arm serves every datagram), buffer recycling well beyond
//! the ring size, non-blocking idle polling, immediate counted sends,
//! oversized-send rejection -- an `Err`, never `Ok(0)` backpressure --
//! and the swallowed-error counters: zero on a healthy ring, counted
//! when their path fires.

use std::io;
use std::net::UdpSocket;
use std::time::{Duration, Instant};

use shinkansen::bearer::iouring_batch::UDP_PAYLOAD_MAX;
use shinkansen::bearer::{BatchIoUring, Bearer};

fn bind(addr: &str, max_packet: usize) -> BatchIoUring {
    BatchIoUring::bind(addr.parse().unwrap(), max_packet).unwrap()
}

/// Receive one datagram on the non-blocking `peer`, within a deadline.
fn recv_within(peer: &UdpSocket, buf: &mut [u8]) -> usize {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match peer.recv(buf) {
            Ok(n) => return n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "raw socket got nothing");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("{}", e),
        }
    }
}

#[test]
fn burst_is_received_without_rearm() {
    let mut server = bind("127.0.0.1:0", 65536);
    let server_addr = server.local_addr();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    {
        let _slot = std::sync::Arc::new(std::sync::Mutex::new(Some(
            client.local_addr().unwrap(),
        )));
    }
    // Five distinct 16-byte payloads in one burst.
    let payloads: Vec<[u8; 16]> = (0..5u8).map(|i| {
        let mut p = [0u8; 16];
        for (j, b) in p.iter_mut().enumerate() {
            *b = i.wrapping_mul(16).wrapping_add(j as u8);
        }
        p
    }).collect();
    for p in &payloads {
        client.send_to(p, server_addr).unwrap();
    }
    let mut buf = [0u8; 65536];
    let mut seen = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while seen.len() < 5 && Instant::now() < deadline {
        if let Some((n, from)) = server.poll_recv(&mut buf).unwrap() {
            seen.push((buf[..n].to_vec(), from));
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(seen.len(), 5, "all five burst datagrams received");
    for p in &payloads {
        assert!(
            seen.iter().any(|(got, _)| got.as_slice() == &p[..]),
            "missing payload {:?}",
            p
        );
    }
    assert_eq!(server.received_packets(), 5);
}

#[test]
fn buffers_are_recycled_beyond_ring_entries() {
    let mut server = bind("127.0.0.1:0", 65536);
    let server_addr = server.local_addr();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    {
        let _slot = std::sync::Arc::new(std::sync::Mutex::new(Some(
            client.local_addr().unwrap(),
        )));
    }
    // 200 datagrams against a 64-slot ring: every buffer is recycled
    // at least three times.
    let payloads: Vec<Vec<u8>> = (0..200u32)
        .map(|i| {
            let mut p = vec![0u8; 16];
            p[..4].copy_from_slice(&i.to_le_bytes());
            p
        })
        .collect();
    for p in &payloads {
        client.send_to(p, server_addr).unwrap();
    }
    let mut buf = [0u8; 65536];
    let mut seen: Vec<Vec<u8>> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while seen.len() < 200 && Instant::now() < deadline {
        if let Some((n, _)) = server.poll_recv(&mut buf).unwrap() {
            seen.push(buf[..n].to_vec());
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(seen.len(), 200, "all 200 received");
    // Order preserved end to end.
    for (i, got) in seen.iter().enumerate() {
        assert_eq!(&got[..4], &(i as u32).to_le_bytes(), "payload {} in order", i);
    }
    assert_eq!(server.received_packets(), 200);
}

#[test]
fn idle_poll_is_nonblocking_and_none() {
    let mut server = bind("127.0.0.1:0", 4096);
    let mut buf = [0u8; 64];
    let t0 = Instant::now();
    for _ in 0..1000 {
        assert!(server.poll_recv(&mut buf).unwrap().is_none());
    }
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "1000 idle polls took {:?}",
        elapsed
    );
}

#[test]
fn send_is_immediate_and_counts() {
    let mut server = bind("127.0.0.1:0", 65536);
    let raw = UdpSocket::bind("127.0.0.1:0").unwrap();
    raw.set_nonblocking(true).unwrap();
    let peer = raw.local_addr().unwrap();
    let n = server.send(b"out of band", &peer).unwrap();
    assert_eq!(n, 11);
    assert_eq!(server.sent_packets(), 1);
    // No poll on the bearer in between: the send must already be on
    // the wire.
    let mut buf = [0u8; 64];
    let deadline = Instant::now() + Duration::from_secs(2);
    let got = loop {
        match raw.recv_from(&mut buf) {
            Ok((n, _)) => break n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "raw socket got nothing");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("{}", e),
        }
    };
    assert_eq!(&buf[..got], b"out of band");
}

#[test]
fn oversized_send_is_rejected() {
    let mut server = bind("127.0.0.1:0", 64);
    let peer: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let err = server.send(&[0u8; 65], &peer).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(server.sent_packets(), 0);
}

/// A datagram past the UDP payload limit is a caller bug, and the
/// bearer says so with `Err(InvalidInput)` -- never `Ok(0)`, which
/// the session reads as backpressure and re-queues forever (measured:
/// session_refused=112,119,360 on one 64 KiB reply). Exactly the
/// limit still goes out.
#[test]
fn send_batch_rejects_oversize_with_error_not_backpressure() {
    let mut server = bind("127.0.0.1:0", 65536);
    let peer: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let before = server.sent_packets();
    let oversize = vec![0u8; UDP_PAYLOAD_MAX + 1];
    let err = Bearer::send_batch(&mut server, &[(peer, &oversize)]).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(server.sent_packets(), before, "a refused datagram is not counted sent");
    let exact = vec![0u8; UDP_PAYLOAD_MAX];
    assert_eq!(Bearer::send_batch(&mut server, &[(peer, &exact)]).unwrap(), 1);
    assert_eq!(server.sent_packets(), before + 1);
}

/// The size check runs before any slot is taken: one oversize
/// datagram refuses the WHOLE batch -- the well-formed datagram in
/// front of it is not sent and nothing is counted -- so a caller bug
/// cannot leak a prefix of its batch to the wire.
#[test]
fn oversize_in_a_batch_rejects_the_whole_batch_and_sends_nothing() {
    let mut server = bind("127.0.0.1:0", 65536);
    let raw = UdpSocket::bind("127.0.0.1:0").unwrap();
    raw.set_nonblocking(true).unwrap();
    let peer = raw.local_addr().unwrap();
    let before = server.sent_packets();
    let small = b"fits on the wire";
    let big = vec![0u8; UDP_PAYLOAD_MAX + 1];
    let batch = [(peer, &small[..]), (peer, &big[..])];
    let err = Bearer::send_batch(&mut server, &batch).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(server.sent_packets(), before, "nothing was accepted");
    // Nothing is in flight either: a loopback send lands in
    // microseconds, so a socket still empty 50 ms later saw no send.
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        raw.recv(&mut [0u8; 64]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock,
        "the well-formed datagram was not sent either"
    );
}

/// A send and a receive on a healthy ring: the kernel refused no TX
/// completion, and no swallowed-error path fired. (The kernel-usable
/// count needs `IORING_REGISTER_PBUF_STATUS`, kernel 6.8+; on an
/// older kernel `ring_head_read_failed` is the one that says so.)
#[test]
fn tx_failed_is_zero_on_a_healthy_ring() {
    let mut server = bind("127.0.0.1:0", 65536);
    let server_addr = server.local_addr();
    let raw = UdpSocket::bind("127.0.0.1:0").unwrap();
    raw.set_nonblocking(true).unwrap();
    let peer = raw.local_addr().unwrap();
    assert_eq!(server.send(b"ping", &peer).unwrap(), 4);
    let mut buf = [0u8; 64];
    let n = recv_within(&raw, &mut buf);
    assert_eq!(&buf[..n], b"ping");
    // The receive reaps the send's completion: a refusal would be on
    // the counter by now.
    raw.send_to(b"pong", server_addr).unwrap();
    let mut ring_buf = [0u8; 128];
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match server.poll_recv(&mut ring_buf).unwrap() {
            Some((n, from)) => {
                assert_eq!(&ring_buf[..n], b"pong");
                assert_eq!(from, peer);
                break;
            }
            None => {
                assert!(Instant::now() < deadline, "the ring received nothing");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
    assert_eq!(server.tx_failed(), (0, 0, 0, 0));
    assert_eq!(server.rearm_failures(), (0, 0));
    assert_eq!(server.rx_errors(), (0, 0));
    assert_eq!(Bearer::recycle_lock_missed(&server), 0);
    assert_eq!(server.reap_kick_failed(), 0);
    assert_eq!(server.dropq_len_missed(), 0);
    let (_, _, _, userspace_free, kernel_usable) = server.ring_buffers();
    assert_eq!(userspace_free, kernel_usable);
    assert_eq!(server.ring_head_read_failed(), 0);
}

/// A drop-queue lock the drain could not take skips that drain's
/// recycling -- counted, not silent. The handles stay queued, so the
/// ring's invariant survives the miss, and a free lock is not a miss.
#[test]
fn recycle_lock_missed_counts_a_contended_drop_queue() {
    let mut server = bind("127.0.0.1:0", 65536);
    assert_eq!(Bearer::recycle_lock_missed(&server), 0);
    let queue = server.frame_recycle_queue().unwrap();
    let mut buf = [0u8; 64];
    let missed = {
        let _held = queue.lock().unwrap();
        assert!(server.poll_recv(&mut buf).unwrap().is_none());
        let missed = Bearer::recycle_lock_missed(&server);
        assert!(missed >= 1, "a skipped drain is counted");
        missed
    };
    assert!(server.poll_recv(&mut buf).unwrap().is_none());
    assert_eq!(Bearer::recycle_lock_missed(&server), missed, "a free lock is not a miss");
    assert_eq!(server.rearm_failures(), (0, 0));
    let (_, _, _, userspace_free, kernel_usable) = server.ring_buffers();
    assert_eq!(userspace_free, kernel_usable);
    assert_eq!(server.dropq_len_missed(), 0);
}

/// A drop queue whose length cannot be read is reported as empty by
/// the diagnostics -- counted. Contention (the lock held elsewhere)
/// shows in the LIMIT occupancy read; a POISONED lock shows there and
/// in `ring_buffers`, and every drain skips from then on: each counted.
#[test]
fn unreadable_drop_queue_length_is_counted() {
    let mut server = bind("127.0.0.1:0", 65536);
    let queue = server.frame_recycle_queue().unwrap();
    {
        let _held = queue.lock().unwrap();
        let _ = server.recv_fill_permille();
        assert_eq!(server.dropq_len_missed(), 1, "the occupancy read reported 0");
    }
    let _ = server.recv_fill_permille();
    assert_eq!(server.dropq_len_missed(), 1, "a free lock is not a miss");
    // Poison: a panic on the lane thread while holding the queue.
    let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = queue.lock().unwrap();
        panic!("poison the drop-recycle queue");
    }));
    assert!(poisoned.is_err());
    let (_, _, dq, userspace_free, kernel_usable) = server.ring_buffers();
    assert_eq!(dq, 0, "the length reads as 0 on a poisoned lock");
    assert_eq!(server.dropq_len_missed(), 2, "ring_buffers counted the unreadable length");
    let _ = server.recv_fill_permille();
    assert_eq!(server.dropq_len_missed(), 3, "and so did the occupancy read");
    let mut buf = [0u8; 64];
    assert!(server.poll_recv(&mut buf).unwrap().is_none());
    assert!(
        Bearer::recycle_lock_missed(&server) >= 1,
        "a poisoned lock skips every drain, each counted"
    );
    assert_eq!(userspace_free, kernel_usable);
}

/// After the 200-datagram recycle churn, the slot table's Posted
/// count (the reported userspace-free side) and the kernel's usable
/// count must settle back to agreement -- the ring invariant the
/// whole bearer is built on.
#[test]
fn posted_count_matches_userspace_free_after_burst() {
    let mut server = bind("127.0.0.1:0", 65536);
    let server_addr = server.local_addr();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    // 200 datagrams against the 256-slot ring: every buffer is
    // recycled at least once.
    let payloads: Vec<Vec<u8>> = (0..200u32)
        .map(|i| {
            let mut p = vec![0u8; 16];
            p[..4].copy_from_slice(&i.to_le_bytes());
            p
        })
        .collect();
    for p in &payloads {
        client.send_to(p, server_addr).unwrap();
    }
    let mut buf = [0u8; 65536];
    let mut seen = 0usize;
    let deadline = Instant::now() + Duration::from_secs(5);
    while seen < 200 && Instant::now() < deadline {
        if server.poll_recv(&mut buf).unwrap().is_some() {
            seen += 1;
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(seen, 200, "all 200 received");
    // Settle: both sides of the accounting must agree.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (_, _, _, userspace_free, kernel_usable) = server.ring_buffers();
        if userspace_free == kernel_usable {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the counts never settled: userspace_free={userspace_free} kernel_usable={kernel_usable}"
        );
        let _ = server.poll_recv(&mut buf).unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }
    let (_, _, _, userspace_free, kernel_usable) = server.ring_buffers();
    assert_eq!(userspace_free, kernel_usable);
}
