//! The shared loss injector (tests/support/lossy.rs) against the real
//! io_uring batch bearer: forwarding without loss, the exact every-Nth
//! schedule on receive and on send, and the ring slot of a swallowed
//! zero-copy handle finding its way back to the kernel ring -- a
//! handle dropped without `recycle_owned` frees its slot userspace-
//! side only, and with every slot leaked that way the ring is deaf.

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use shinkansen::bearer::{BatchIoUring, Bearer, OwnedRecv};
use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::transport::Budget;
use support::lossy::Lossy;

/// Provided-buffer-ring slots of BatchIoUring.
const RING_ENTRIES: usize = 256;

fn bind() -> BatchIoUring {
    BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap()
}

/// One small datagram carrying the ordinal `n` in its first four bytes.
fn datagram(n: u32) -> [u8; 16] {
    let mut p = [0u8; 16];
    p[..4].copy_from_slice(&n.to_le_bytes());
    p
}

fn ordinal(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes[..4].try_into().unwrap())
}

/// The two-sided buffer accounting and the error counters, for
/// assertion messages.
fn ring_report<B: Bearer>(b: &B) -> String {
    let (ready, recycle, dropq, free, kernel) = b.ring_buffers();
    let (enobufs, rx_errno) = b.rx_errors();
    let (rearm, rearm_errno) = b.rearm_failures();
    let (tx_failed, tx_errno, tx_bytes, tx_segs) = b.tx_failed();
    format!(
        "ready={ready} recycle={recycle} dropq={dropq} userspace_free={free} kernel_usable={kernel} \
         rx_errors=({enobufs}, {rx_errno}) rearm_failures=({rearm}, {rearm_errno}) \
         tx_failed=({tx_failed}, {tx_errno}, {tx_bytes}, {tx_segs})"
    )
}

/// Poll the zero-copy receive, releasing every handle in the loop,
/// until nothing has landed for `quiet`. The release happens before
/// the next poll, so the ring is settled when this returns -- a
/// handle released after the last poll would sit in the recycle
/// queue, on neither side of the accounting.
fn settle_recycling<B: Bearer>(b: &mut B, quiet: Duration) -> usize {
    let mut landed = 0usize;
    let mut quiet_since = Instant::now();
    while quiet_since.elapsed() < quiet {
        match b.poll_recv_owned().unwrap() {
            Some((h, _)) => {
                landed += 1;
                b.recycle_owned(h);
                quiet_since = Instant::now();
            }
            None => std::thread::sleep(Duration::from_micros(100)),
        }
    }
    landed
}

/// The next datagram as an owned handle, polling up to `cap`.
fn recv_one<B: Bearer>(b: &mut B, cap: Duration) -> OwnedRecv {
    let until = Instant::now() + cap;
    loop {
        if let Some((h, _)) = b.poll_recv_owned().unwrap() {
            return h;
        }
        assert!(
            Instant::now() < until,
            "nothing landed within {cap:?}: {}",
            ring_report(b)
        );
        std::thread::sleep(Duration::from_micros(50));
    }
}

/// `send` until the bearer accepts the datagram: `Ok(0)` is
/// backpressure (every TX slot outstanding), not a send.
fn send_all(sender: &mut BatchIoUring, bytes: &[u8], addr: SocketAddr) {
    while sender.send(bytes, &addr).unwrap() == 0 {
        std::thread::sleep(Duration::from_micros(50));
    }
}

/// Both sides of a session pair over the wrapper, no dropping (both
/// periods 0): 200 small RPCs all answered exactly once, nothing
/// swallowed, and the forwarded paths are live -- zero-copy receive,
/// the drop-recycle queue and the ring accounting itself, which ends
/// at the full ring on both sides.
#[test]
fn lossy_never_drops_forwards_everything() {
    let client_bearer = Lossy::new(bind(), 0, 0);
    let server_bearer = Lossy::new(bind(), 0, 0);
    let server_addr = server_bearer.inner().local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
    let mut client = Session::client(client_bearer, Budget::new(8, 4096), server_addr);
    support::drive_handshake(&mut client, &mut server);

    const TOTAL: usize = 200;
    const WINDOW: usize = 4;
    let start = Instant::now();
    let now_ms = |start: Instant| start.elapsed().as_millis() as u64;
    let (mut submitted, mut answered) = (0usize, 0usize);
    let mut seen = [false; TOTAL];
    let mut events = Vec::new();
    while answered < TOTAL {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "answered {answered}/{TOTAL}: client {} | server {}",
            ring_report(client.bearer_ref()),
            ring_report(server.bearer_ref())
        );
        while submitted < TOTAL && submitted - answered < WINDOW {
            // NoCredit (the advertised outstanding cap) is transient:
            // every completion frees a slot and the next round submits.
            if client
                .submit_small(
                    0x01,
                    0,
                    0,
                    format!("req-{submitted}").as_bytes(),
                    10_000,
                    now_ms(start),
                    false,
                )
                .is_ok()
            {
                submitted += 1;
            } else {
                break;
            }
        }
        let _ = server.poll(now_ms(start));
        events.extend(client.poll(now_ms(start)));
        for e in events.drain(..) {
            match e {
                Event::Completed { reply, .. } => {
                    let Reply::Ok { body } = reply else {
                        panic!("expected an Ok reply");
                    };
                    let n: usize = std::str::from_utf8(&body)
                        .unwrap()
                        .trim_start_matches("req-")
                        .parse()
                        .unwrap();
                    assert_eq!(&body[..], format!("req-{n}").as_bytes());
                    assert!(!seen[n], "request {n} completed twice");
                    seen[n] = true;
                    answered += 1;
                }
                Event::TimedOut { request_id } => {
                    panic!("request {request_id} timed out with no loss")
                }
                _ => {}
            }
        }
    }
    assert_eq!(submitted, TOTAL);

    // The server takes the client's trailing traffic; both rings settle.
    for _ in 0..4 {
        let _ = server.poll(now_ms(start));
    }
    settle_recycling(client.bearer_ref_mut(), Duration::from_millis(20));
    settle_recycling(server.bearer_ref_mut(), Duration::from_millis(20));
    for (side, b) in [("client", client.bearer_ref()), ("server", server.bearer_ref())] {
        assert_eq!(b.rx_dropped(), 0, "{side}: rx_dropped");
        assert_eq!(b.tx_dropped(), 0, "{side}: tx_dropped");
        assert!(b.rx_seen() > 0 && b.tx_seen() > 0, "{side}: both directions carried traffic");
        assert!(b.zero_copy_recv(), "{side}: zero-copy receive is forwarded");
        assert!(
            b.frame_recycle_queue().is_some(),
            "{side}: the drop-recycle queue is forwarded"
        );
        assert!(
            b.inner().sent_packets() > 0,
            "{side}: sends reached the inner bearer"
        );
        assert_eq!(
            b.inner().received_packets() as u64,
            b.rx_seen(),
            "{side}: received_packets is forwarded"
        );
        let (ready, recycle, dropq, free, kernel) = b.ring_buffers();
        println!(
            "{side}: rx_seen={} tx_seen={} ready={ready} recycle={recycle} dropq={dropq} userspace_free={free} kernel_usable={kernel}",
            b.rx_seen(),
            b.tx_seen()
        );
        assert!(
            free == kernel && free == RING_ENTRIES,
            "{side}: {}",
            ring_report(b)
        );
    }
}

/// BEARER level: every fifth datagram the inner bearer yields is
/// swallowed -- exactly the multiples of 5, in order -- and the other
/// 80 come through the copying receive.
#[test]
fn lossy_drops_exactly_every_nth_rx() {
    let mut sender = bind();
    let mut receiver = Lossy::new(bind(), 5, 0);
    let addr = receiver.inner().local_addr();
    let mut buf = [0u8; 64];
    let mut arrived = Vec::new();
    for n in 1..=100u32 {
        send_all(&mut sender, &datagram(n), addr);
        std::thread::sleep(Duration::from_micros(200));
        while let Some((len, _)) = receiver.poll_recv(&mut buf).unwrap() {
            arrived.push(ordinal(&buf[..len]));
        }
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while receiver.rx_seen() < 100 && Instant::now() < deadline {
        if let Some((len, _)) = receiver.poll_recv(&mut buf).unwrap() {
            arrived.push(ordinal(&buf[..len]));
        } else {
            std::thread::sleep(Duration::from_micros(100));
        }
    }
    assert_eq!(receiver.rx_seen(), 100);
    assert_eq!(receiver.rx_dropped(), 20);
    assert_eq!(arrived.len(), 80);
    let expected: Vec<u32> = (1..=100).filter(|n| n % 5 != 0).collect();
    assert_eq!(arrived, expected, "exactly every fifth datagram swallowed");
}

/// Drain the wrapper's zero-copy receive, releasing in the loop, until
/// `empties` consecutive polls find nothing. Under an every-Nth
/// schedule a backlog shows a `Some` at least every N-th poll, so
/// consecutive empties mean the queue is really dry: the next burst
/// starts from an empty ring, and nothing is lost to a full one.
fn drain_dry(receiver: &mut Lossy<BatchIoUring>, empties: usize) -> usize {
    let mut arrived = 0usize;
    let mut dry = 0;
    while dry < empties {
        match receiver.poll_recv_owned().unwrap() {
            Some((h, _)) => {
                arrived += 1;
                receiver.recycle_owned(h);
                dry = 0;
            }
            None => {
                dry += 1;
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }
    arrived
}

/// BEARER level, zero-copy receive: every second datagram is
/// swallowed and its ring slot must go back through `recycle_owned`.
/// A swallowed handle that is merely dropped frees its slot
/// userspace-side only; after 256 of those the kernel ring has no
/// buffer left (userspace_free=256, kernel_usable=0) and nothing
/// arrives any more.
#[test]
fn lossy_rx_drop_returns_the_ring_slot() {
    let mut sender = bind();
    let mut receiver = Lossy::new(bind(), 2, 0);
    let addr = receiver.inner().local_addr();
    const TOTAL: u32 = 1024;
    // Bursts of 32 against the 256-slot ring, each drained dry before
    // the next: at most 32 buffers are ever out of the ring, so the
    // kernel never wants for one and the count is exact.
    let mut arrived = 0usize;
    for first in (1..=TOTAL).step_by(32) {
        for n in first..first + 32 {
            send_all(&mut sender, &datagram(n), addr);
        }
        arrived += drain_dry(&mut receiver, 4);
    }
    arrived += settle_recycling(&mut receiver, Duration::from_millis(50));
    assert_eq!(receiver.rx_seen(), TOTAL as u64, "{}", ring_report(&receiver));
    assert_eq!(receiver.rx_dropped(), 512);
    assert_eq!(arrived, 512);
    // No datagram found the ring empty: every swallowed handle's slot
    // went back. The signature of a leak is ENOBUFS climbing with the
    // ring at userspace_free=256, kernel_usable=0.
    let (enobufs, _) = receiver.rx_errors();
    let (ready, recycle, dropq, free, kernel) = receiver.ring_buffers();
    println!(
        "after {TOTAL} datagrams, 512 swallowed: ready={ready} recycle={recycle} dropq={dropq} userspace_free={free} kernel_usable={kernel} enobufs={enobufs}"
    );
    assert_eq!(enobufs, 0, "{}", ring_report(&receiver));
    assert!(
        free == kernel && free >= 250 && kernel >= 250,
        "the swallowed handles' slots must be back on the kernel ring: {}",
        ring_report(&receiver)
    );
    // The ring is not deaf: the next datagram (ordinal 1025, let
    // through) arrives.
    send_all(&mut sender, &datagram(TOTAL + 1), addr);
    let h = recv_one(&mut receiver, Duration::from_secs(2));
    assert_eq!(ordinal(h.as_slice()), TOTAL + 1);
    receiver.recycle_owned(h);
    settle_recycling(&mut receiver, Duration::from_millis(5));
    let (_, _, _, free, kernel) = receiver.ring_buffers();
    println!("after one more: userspace_free={free} kernel_usable={kernel}");
    assert!(free == kernel && free >= 250, "{}", ring_report(&receiver));
}

/// The copying receive drained until nothing has landed for `quiet`.
fn drain(receiver: &mut BatchIoUring, arrived: &mut Vec<u32>, quiet: Duration) {
    let mut buf = [0u8; 64];
    let mut quiet_since = Instant::now();
    while quiet_since.elapsed() < quiet {
        match receiver.poll_recv(&mut buf).unwrap() {
            Some((n, _)) => {
                arrived.push(ordinal(&buf[..n]));
                quiet_since = Instant::now();
            }
            None => std::thread::sleep(Duration::from_micros(50)),
        }
    }
}

/// BEARER level: every third datagram the upper layer hands over is
/// reported as sent and never reaches the inner bearer -- on `send`,
/// on `send_batch` and on `send_gathers` alike, the unit being the
/// datagram: a ten-datagram batch or gather run lets exactly its
/// multiples of 3 go, so the schedule is the same however sends are
/// grouped. What reached the wire is counted at the receiver (the
/// inner bearer's `sent_packets` does not count gather sends).
#[test]
fn lossy_drops_every_nth_tx() {
    let mut sender = Lossy::new(bind(), 0, 3);
    let mut receiver = bind();
    let addr = receiver.local_addr();
    let mut arrived = Vec::new();
    let mut n = 0u32;

    // 100 singles, spaced so the bearer's TX pool never fills: a
    // refused send is backpressure (`Ok(0)`, not re-handed: the
    // schedule already counted it) and would miss at the receiver.
    while n < 100 {
        n += 1;
        sender.send(&datagram(n), &addr).unwrap();
        std::thread::sleep(Duration::from_micros(50));
    }
    drain(&mut receiver, &mut arrived, Duration::from_millis(1));

    // 100 in batches of 10: swallowed datagrams count as sent.
    while n < 200 {
        let batch: Vec<[u8; 16]> = (0..10)
            .map(|_| {
                n += 1;
                datagram(n)
            })
            .collect();
        let views: Vec<(SocketAddr, &[u8])> = batch.iter().map(|d| (addr, &d[..])).collect();
        assert_eq!(sender.send_batch(&views).unwrap(), 10);
        drain(&mut receiver, &mut arrived, Duration::from_millis(1));
    }

    // 100 as gather runs of 10 (header: the ordinal; body: 4 bytes),
    // the shape the session's flush uses.
    while n < 300 {
        let headers: Vec<[u8; 4]> = (0..10)
            .map(|_| {
                n += 1;
                n.to_le_bytes()
            })
            .collect();
        let items: Vec<(&[u8], bytes::Bytes)> = headers
            .iter()
            .map(|h| (&h[..], bytes::Bytes::from_static(b"body")))
            .collect();
        assert_eq!(sender.send_gathers(&addr, &items).unwrap(), 10);
        sender.submit_tx().unwrap();
        drain(&mut receiver, &mut arrived, Duration::from_millis(1));
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while arrived.len() < 200 && Instant::now() < deadline {
        drain(&mut receiver, &mut arrived, Duration::from_micros(500));
    }

    assert_eq!(sender.tx_seen(), 300);
    assert_eq!(sender.tx_dropped(), 100, "N/3");
    assert_eq!(receiver.received_packets(), 200);
    let expected: Vec<u32> = (1..=300).filter(|k| k % 3 != 0).collect();
    assert_eq!(arrived, expected, "exactly every third datagram swallowed, in order");
}
