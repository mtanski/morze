//! The receive-ring accounting of the io_uring batch bearer, asserted
//! against the real bearer through the trait: what the userspace free
//! list holds and what the kernel may use must agree at every point,
//! and must come back to the full ring after a burst past the ring
//! and after frame owners are released from another thread. The leak
//! this guards against frees a buffer userspace-side without
//! republishing it: it ends at userspace_free=256, kernel_usable=0 --
//! every buffer looks free and the kernel finds no buffer for any
//! datagram. At the session layer the same accounting bounds a
//! stalled request assembly: its fragments are read in place, and
//! once the request has stopped completing their slots go back to the
//! ring while the assembly waits out its expiry.

mod support;

use bytes::Bytes;
use std::sync::mpsc::{channel, TryRecvError};
use std::time::{Duration, Instant};

use shinkansen::bearer::{BatchIoUring, Bearer, OwnedRecv};
use shinkansen::client::session::Session;
use shinkansen::config::FRAME_BYTES_BLK;
use shinkansen::rpc::dispatch::{Reply, Request};
use shinkansen::transport::Budget;
use support::lossy::Lossy;

/// Provided-buffer-ring slots of BatchIoUring.
const RING_ENTRIES: usize = 256;

/// One small datagram carrying the ordinal `n` in its first four bytes.
fn datagram(n: u32) -> [u8; 16] {
    let mut p = [0u8; 16];
    p[..4].copy_from_slice(&n.to_le_bytes());
    p
}

fn ordinal(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes[..4].try_into().unwrap())
}

/// Both sides of the accounting and the error counters: the line
/// every failure here prints.
fn report<B: Bearer>(b: &B) -> String {
    let (ready, recycle, dropq, free, kernel) = b.ring_buffers();
    let (enobufs, rx_errno) = b.rx_errors();
    let (rearm, rearm_errno) = b.rearm_failures();
    let (tx_failed, tx_errno, tx_bytes, tx_segs) = b.tx_failed();
    let (double_returns, unposted, take_mismatch) = b.slot_rejections();
    format!(
        "ready={ready} recycle={recycle} dropq={dropq} userspace_free={free} kernel_usable={kernel} \
         rx_errors=({enobufs}, {rx_errno}) rearm_failures=({rearm}, {rearm_errno}) \
         tx_failed=({tx_failed}, {tx_errno}, {tx_bytes}, {tx_segs}) \
         slot_rejections=({double_returns}, {unposted}, {take_mismatch})"
    )
}

fn assert_equal<B: Bearer>(b: &B, what: &str) {
    let (_, _, _, free, kernel) = b.ring_buffers();
    assert!(
        free == kernel,
        "{what}: userspace_free={free} kernel_usable={kernel} | {}",
        report(b)
    );
}

fn assert_full<B: Bearer>(b: &B, what: &str) {
    let (_, _, _, free, kernel) = b.ring_buffers();
    assert!(
        free == kernel && free == RING_ENTRIES,
        "{what}: userspace_free={free} kernel_usable={kernel} | {}",
        report(b)
    );
}

/// Poll the zero-copy receive until nothing has landed for `quiet`;
/// what landed is returned for the caller to hold.
fn settle<B: Bearer>(b: &mut B, quiet: Duration) -> Vec<OwnedRecv> {
    let mut landed = Vec::new();
    let mut quiet_since = Instant::now();
    while quiet_since.elapsed() < quiet {
        match b.poll_recv_owned().unwrap() {
            Some((h, _)) => {
                landed.push(h);
                quiet_since = Instant::now();
            }
            None => std::thread::sleep(Duration::from_micros(100)),
        }
    }
    landed
}

/// The same, releasing every handle in the loop, and back to how many
/// landed. The release happens before the next poll, so the ring is
/// settled when this returns: a handle released after the last poll
/// would sit in the recycle queue, on neither side of the accounting.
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
            report(b)
        );
        std::thread::sleep(Duration::from_micros(50));
    }
}

/// One datagram at a time, both directions, every handle released
/// through `recycle_owned`: the two counts move together throughout --
/// a released handle is on neither side until the lane's drain frees
/// and publishes it in one step.
#[test]
fn steady_state_keeps_free_equal_to_kernel_usable() {
    let (mut a, mut b, a_addr, b_addr) = support::io_pair();
    for n in 1..=2000u32 {
        let (tx, rx, dst) = if n % 2 == 1 {
            (&mut a, &mut b, b_addr)
        } else {
            (&mut b, &mut a, a_addr)
        };
        tx.send(&datagram(n), &dst).unwrap();
        let h = recv_one(rx, Duration::from_secs(2));
        assert_eq!(ordinal(h.as_slice()), n);
        rx.recycle_owned(h);
        if n % 100 == 0 {
            assert_equal(&a, &format!("a at {n}"));
            assert_equal(&b, &format!("b at {n}"));
        }
        if n % 500 == 0 {
            let (_, _, _, fa, ka) = a.ring_buffers();
            let (_, _, _, fb, kb) = b.ring_buffers();
            println!(
                "steady state at {n}: a userspace_free={fa} kernel_usable={ka} enobufs={} | b userspace_free={fb} kernel_usable={kb} enobufs={}",
                a.rx_errors().0,
                b.rx_errors().0
            );
        }
    }
    settle_recycling(&mut a, Duration::from_millis(10));
    settle_recycling(&mut b, Duration::from_millis(10));
    let (_, _, _, fa, ka) = a.ring_buffers();
    let (_, _, _, fb, kb) = b.ring_buffers();
    println!(
        "steady state, 2000 datagrams: a userspace_free={fa} kernel_usable={ka} | b userspace_free={fb} kernel_usable={kb}"
    );
    assert_full(&a, "steady state, a");
    assert_full(&b, "steady state, b");
}

/// The same 2000 send/receive/recycle cycles on a healthy ring: the
/// slot table must not have rejected a single transition. A nonzero
/// triple means a buffer-accounting bug fired (a double return, a
/// completion naming a slot not Posted, an id the free list did not
/// hold) even if every datagram arrived.
#[test]
fn healthy_ring_has_zero_slot_rejections() {
    let (mut a, mut b, a_addr, b_addr) = support::io_pair();
    for n in 1..=2000u32 {
        let (tx, rx, dst) = if n % 2 == 1 {
            (&mut a, &mut b, b_addr)
        } else {
            (&mut b, &mut a, a_addr)
        };
        tx.send(&datagram(n), &dst).unwrap();
        let h = recv_one(rx, Duration::from_secs(2));
        assert_eq!(ordinal(h.as_slice()), n);
        rx.recycle_owned(h);
    }
    settle_recycling(&mut a, Duration::from_millis(10));
    settle_recycling(&mut b, Duration::from_millis(10));
    let ra = a.slot_rejections();
    let rb = b.slot_rejections();
    assert_eq!(ra, (0, 0, 0), "a | {}", report(&a));
    assert_eq!(rb, (0, 0, 0), "b | {}", report(&b));
}

/// 4 x 256 datagrams with NOTHING recycled: once every buffer is
/// claimed the kernel finds none and reports ENOBUFS. Releasing what
/// was received and settling must bring the ring all the way back,
/// and the bearer must keep receiving.
#[test]
fn burst_past_the_ring_recovers_and_keeps_the_invariant() {
    let (mut a, mut b, _a_addr, b_addr) = support::io_pair();
    let mut held: Vec<OwnedRecv> = Vec::new();
    let mut n = 0u32;
    for _ in 0..4 {
        for _ in 0..256 {
            n += 1;
            a.send(&datagram(n), &b_addr).unwrap();
        }
        // Take what landed so the kernel keeps claiming buffers, and
        // HOLD the handles: no recycling.
        let until = Instant::now() + Duration::from_millis(2);
        loop {
            match b.poll_recv_owned().unwrap() {
                Some((h, _)) => held.push(h),
                None if Instant::now() >= until => break,
                None => std::thread::sleep(Duration::from_micros(50)),
            }
        }
    }
    held.extend(settle(&mut b, Duration::from_millis(50)));
    let (enobufs, rx_errno) = b.rx_errors();
    println!(
        "burst: {n} datagrams, {} held, enobufs={enobufs} rx_errno={rx_errno} | {}",
        held.len(),
        report(&b)
    );
    assert!(
        enobufs > 0,
        "ENOBUFS must occur once the ring is exhausted: {}",
        report(&b)
    );
    // Every buffer was claimed when the kernel ran out, so every
    // buffer is in hand.
    assert_eq!(held.len(), RING_ENTRIES, "{}", report(&b));
    for h in held.drain(..) {
        b.recycle_owned(h);
    }
    // Datagrams the kernel kept while no buffer was available land
    // as the slots come back.
    let late = settle_recycling(&mut b, Duration::from_millis(50));
    let (_, _, _, free, kernel) = b.ring_buffers();
    println!(
        "burst released: {late} delivered late, {} of {n} never delivered | userspace_free={free} kernel_usable={kernel} enobufs={}",
        n as usize - RING_ENTRIES - late,
        b.rx_errors().0
    );
    assert!(free == kernel && free == RING_ENTRIES, "{}", report(&b));
    assert_full(&a, "sender a");

    // Not deaf: 20 more, one at a time, all arrive.
    for _ in 0..20 {
        n += 1;
        a.send(&datagram(n), &b_addr).unwrap();
        let h = recv_one(&mut b, Duration::from_secs(2));
        assert_eq!(ordinal(h.as_slice()), n, "nothing stale may be left over");
        b.recycle_owned(h);
        assert_equal(&b, &format!("after {n}"));
    }
    settle_recycling(&mut b, Duration::from_millis(10));
    let (_, _, _, free, kernel) = b.ring_buffers();
    println!("burst, after 20 more: userspace_free={free} kernel_usable={kernel}");
    assert_full(&b, "after 20 more, b");
}

/// The path that leaked: each received handle becomes a frame owner
/// (`Bytes::from_owner`, the session's `into_bytes` shape) that is
/// dropped on ANOTHER thread, where nothing can call `recycle_owned`.
/// The handle carries the bearer's drop-recycle queue, so its drop
/// there queues the whole buffer and the lane's next poll frees and
/// republishes it. The lane polls while it waits for the other thread
/// to let go -- that is what returns the slots -- and after every
/// round the ring is full again.
#[test]
fn cross_thread_release_keeps_the_invariant() {
    let (mut a, mut b, _a_addr, b_addr) = support::io_pair();
    let (tx, rx) = channel::<Bytes>();
    let (ack_tx, ack_rx) = channel::<()>();
    let holder = std::thread::spawn(move || {
        for frame in rx {
            std::thread::sleep(Duration::from_micros(50));
            drop(frame);
            ack_tx.send(()).unwrap();
        }
    });

    const HANDOFFS: usize = 5000;
    const PER_ROUND: usize = 8;
    let rounds = HANDOFFS / PER_ROUND;
    let mut n = 0u32;
    for round in 0..rounds {
        for _ in 0..PER_ROUND {
            n += 1;
            a.send(&datagram(n), &b_addr).unwrap();
        }
        let first = n - PER_ROUND as u32 + 1;
        let mut got = 0u32;
        while got < PER_ROUND as u32 {
            if let Some((h, _)) = b.poll_recv_owned().unwrap() {
                got += 1;
                let frame = Bytes::from_owner(h);
                assert_eq!(ordinal(&frame), first + got - 1);
                tx.send(frame).unwrap();
            } else {
                std::thread::sleep(Duration::from_micros(20));
            }
        }
        // The other thread holds and drops this round's frames; the
        // lane polls meanwhile.
        let mut acks = 0usize;
        let until = Instant::now() + Duration::from_secs(10);
        while acks < PER_ROUND {
            match ack_rx.try_recv() {
                Ok(()) => acks += 1,
                Err(TryRecvError::Empty) => {
                    assert!(
                        Instant::now() < until,
                        "the other thread stalled in round {round}: {}",
                        report(&b)
                    );
                    if let Some((h, _)) = b.poll_recv_owned().unwrap() {
                        b.recycle_owned(h);
                    } else {
                        std::thread::sleep(Duration::from_micros(20));
                    }
                }
                Err(TryRecvError::Disconnected) => {
                    panic!("the other thread exited in round {round}: {}", report(&b))
                }
            }
        }
        let late = settle_recycling(&mut b, Duration::from_micros(200));
        assert_eq!(late, 0, "nothing else was sent: {}", report(&b));
        if round < 2 || round % 100 == 0 || round + 1 == rounds {
            let (_, _, dropq, free, kernel) = b.ring_buffers();
            println!(
                "cross-thread round {round} ({} hand-offs): dropq={dropq} userspace_free={free} kernel_usable={kernel} enobufs={}",
                (round + 1) * PER_ROUND,
                b.rx_errors().0
            );
        }
        assert_full(&b, &format!("round {round}, {} hand-offs", (round + 1) * PER_ROUND));
    }
    drop(tx);
    holder.join().unwrap();

    settle_recycling(&mut b, Duration::from_millis(50));
    let (_, _, _, free, kernel) = b.ring_buffers();
    println!("cross-thread, {HANDOFFS} hand-offs: userspace_free={free} kernel_usable={kernel}");
    assert_full(&b, "after cross-thread releases, b");
    assert_full(&a, "sender a");
    assert_eq!(
        b.received_packets(),
        HANDOFFS,
        "every datagram was handed off: {}",
        report(&b)
    );
    assert_eq!(
        b.rx_errors().0,
        0,
        "a release that keeps up never lets the ring run dry: {}",
        report(&b)
    );
}

/// SESSION level, on the pattern of tests/stall_repro.rs: a stalled
/// request assembly gives its ring slots back after the pin grace. One
/// client submits a fragmented request whose SECOND fragment never
/// reaches the server -- the server's bearer swallows it: the handshake
/// is its first datagram (the HELLO), the FIRST fragment its second,
/// the CONTINUATION its third -- and the server's clock is the poll's
/// `now_ms`, which the test sets.
///
/// Before the grace the first fragment is still read in place: its
/// slot is out of the ring (nothing is copied out while the request
/// may still complete) and both sides of the accounting agree on one
/// short. Past RING_PIN_GRACE_MS the expiry sweep copies the fragment
/// out and the slot is back on the kernel ring, the assembly itself
/// still waiting; past ASSEMBLY_EXPIRY_GRACE_MS it is gone.
#[test]
fn stalled_assembly_releases_its_ring_slots_after_the_grace() {
    // The server swallows every 3rd datagram it receives.
    const DROP_EVERY_RX: usize = 3;
    // The session's RING_PIN_GRACE_MS (client/session/mod.rs).
    const PIN_GRACE_MS: u64 = 2;
    // Where the test's poll clock stands when the request is
    // submitted (the handshake ran on 0).
    const T0: u64 = 1_000;
    const EXPIRY_MS: u64 = shinkansen::config::ASSEMBLY_EXPIRY_GRACE_MS;

    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server_bearer = Lossy::new(
        BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap(),
        DROP_EVERY_RX,
        0,
    );
    let server_addr = server_bearer.inner().local_addr();
    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    let counter = std::sync::Arc::clone(&calls);
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x10,
        "echo",
        move |req: &Request<'_>| {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Reply::ok(req.payload.to_vec())
        }
    )));
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);
    support::drive_handshake(&mut client, &mut server);
    let handshake_rx = server.bearer_ref().rx_seen();
    assert_eq!(
        handshake_rx,
        1,
        "the handshake is ONE datagram at the server (its HELLO): the drop schedule is counted from it | {}",
        report(server.bearer_ref())
    );

    // Two fragments, of which the server receives one.
    let body = vec![0xABu8; FRAME_BYTES_BLK + 1024];
    client.submit_stream(0x10, 0, 0, &body, 10_000, T0).unwrap();
    // One client poll puts the request on the wire: FIRST fragment,
    // CONTINUATION, then the reply stream's GRANT.
    let _ = client.poll(T0);

    // The server takes all three in at T0 -- the FIRST fragment opens
    // the assembly, the CONTINUATION is swallowed, the GRANT lands --
    // so the grace has not begun to run on its clock.
    let mut polls = 0usize;
    while server.bearer_ref().rx_seen() < handshake_rx + 3 {
        assert!(
            polls < 2_000,
            "the request never reached the server: {}",
            report(server.bearer_ref())
        );
        let _ = server.poll(T0);
        polls += 1;
        std::thread::sleep(Duration::from_micros(100));
    }
    let _ = server.poll(T0);

    assert_eq!(
        server.bearer_ref().rx_dropped(),
        1,
        "exactly one datagram swallowed, the CONTINUATION | {}",
        report(server.bearer_ref())
    );
    assert_eq!(server.request_assemblies(), 1, "one assembly, stalled");
    let stalled = server.request_assembly_states();
    assert_eq!(stalled.len(), 1);
    let (covered, total, offsets) = stalled[0].clone();
    assert_eq!(total, Some(body.len()));
    assert_eq!(offsets, vec![0], "the FIRST fragment, at offset 0");
    assert!(
        covered > 0 && covered < body.len(),
        "the FIRST fragment's body bytes only: covered={covered} of {}",
        body.len()
    );
    // Multi-fragment requests copy out immediately so incomplete
    // assemblies never pin RX ring slots (mirror of client R16 fix).
    let (_, _, _, free, kernel) = server.bearer_ref().ring_buffers();
    println!(
        "stalled assembly, before the grace: covered={covered}/{} userspace_free={free} kernel_usable={kernel}",
        body.len()
    );
    assert!(
        free == kernel && free == RING_ENTRIES,
        "incomplete multi-fragment assembly must not pin RX ring slots | {}",
        report(server.bearer_ref())
    );

    // Past the grace (waited on the wall clock as well, as the lane
    // would): the sweep copies the fragment out and the handle's slot
    // goes to the drop queue; the next receive entry frees and
    // publishes it.
    std::thread::sleep(Duration::from_millis(PIN_GRACE_MS + 3));
    let past_grace = T0 + PIN_GRACE_MS + 1;
    for _ in 0..3 {
        let _ = server.poll(past_grace);
    }
    let (_, _, _, free, kernel) = server.bearer_ref().ring_buffers();
    println!(
        "stalled assembly, past the grace: assemblies={} userspace_free={free} kernel_usable={kernel}",
        server.request_assemblies()
    );
    assert_eq!(
        server.request_assemblies(),
        1,
        "the assembly itself waits out its expiry | {}",
        report(server.bearer_ref())
    );
    assert_eq!(
        server.request_assembly_states(),
        vec![(covered, total, offsets)],
        "with its fragment still held, as a copy"
    );
    assert_full(
        server.bearer_ref(),
        "past the grace, the first fragment's slot is back on the kernel ring",
    );

    // Past the expiry grace the assembly is gone.
    let past_expiry = T0 + EXPIRY_MS + 1;
    let _ = server.poll(past_expiry);
    assert_eq!(
        server.request_assemblies(),
        0,
        "the stalled assembly expired {EXPIRY_MS} ms after its last fragment | {}",
        report(server.bearer_ref())
    );
    for _ in 0..2 {
        let _ = server.poll(past_expiry);
    }
    assert_full(server.bearer_ref(), "after the assembly expired");
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the handler never ran: the request never assembled"
    );
}
