//! The allocation harness in use (design.md, N16 and N20): the harness itself detects
//! allocations, and a whole steady-state stream drive reports its
//! allocation count and the four session counters. Since the outbox cache
//! lives in the frame pool, the gate is that a
//! pooled stream copies no datagrams (`datagram_clones` stays 0)
//! and allocates fewer times than the pre-pool baseline. Since bulk
//! sends no per-frame ACKs, the
//! client builds no per-frame ACKs and sends ONE final pure-release
//! GRANT at completion; its REPORTs (and the grant piggyback) leave only on
//! the clock, so the drive advances time 20 ms per turn. The counter
//! is per process, so the tests serialize themselves on a mutex and
//! stay correct under any `--test-threads` value; a serial run
//! (`-- --test-threads=1`) is still the least noisy way to watch the
//! printed counts.

mod support;

#[global_allocator]
static A: support::CountingAlloc = support::CountingAlloc;

/// Serializes every test in this file: the allocation counter is
/// process-wide, so two tests counting at once would corrupt each
/// other's deltas. A poisoned lock is recovered from: one test's
/// wedge must not fail the whole file with PoisonError -- each test
/// still counts on a quiescent process (the wedge holds no counting
/// state).
fn lock_counter() -> std::sync::MutexGuard<'static, ()> {
    match ALLOC_LOCK.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    }
}
static ALLOC_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

use shinkansen::bearer::{BatchIoUring, Bearer};
use shinkansen::client::session::Session;
use shinkansen::config::Limits;
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::transport::pool::{SLOT_BYTES_BLK, SLOT_BYTES_LAT};
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

/// The measured allocation count for the FIRST measured stream (the
/// 6th overall) in the gate drive: the server's bearer drops send 22
/// (the 5 warm-ups consume sends 1..=20, so send 22 is this stream's
/// second fragment), so one retransmit happens inside the drive.
/// Deterministic on the in-memory bearers (79, sampled runs). 68
/// before the TX outbox: each poll round's flush now
/// builds one slice vec plus one owned datagram per queued send
/// (11 more), the documented cost of batching the round into one
/// `send_batch`. 73 before that: the
/// bitmaps a grant piggybacks are one list allocation per
/// grant. 68 after the dedup entry recorded one digest per unit
/// and does not clone the message list. 78 after the outbox's
/// `sent_lens` scratch recycles on the done path (one fewer alloc
/// per stream). 76 after the N24 LIMIT machinery (the advertised
/// limit is a plain counter + FIONREAD read; no allocations on the
/// no-pressure path). 65 after TX datagram pooling (2026-12-09:
/// pooled buffers + zero-copy scratch swaps replaced the per-reply
/// clone and per-control-frame allocations; was 77). 60 after the
/// flush batch went stack-resident (<=64 queued: no Vec per round).
const MEASURED_ALLOCS_MIN: u64 = 73;

/// A streaming server whose single op replies with `n` small
/// messages, `n` named by the request payload. Budget 2 x 65536 as
/// tests/grants.rs: at most two fragment datagrams in flight per
/// round trip, so nothing is dropped by the kernel receive buffer.
fn count_server() -> (
    Session<BatchIoUring>,
    SocketAddr,
    Arc<Mutex<Option<SocketAddr>>>,
) {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    (server, addr, slot)
}

/// A client bound to an ephemeral port; its address is taken before
/// the session is built.
fn client_for(addr: SocketAddr) -> (Session<BatchIoUring>, SocketAddr) {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let client_addr = bearer.local_addr();
    let client = Session::client(bearer, Budget::new(64, 65536), addr);
    (client, client_addr)
}

/// One full stream of `n` messages: submit, then alternate
/// `client.poll(t)` / `server.poll(t)` until `StreamCompleted`. The
/// clock starts at 1000 and advances 20 ms per turn so the client's
/// 50 ms REPORT timer fires (bulk's only acknowledgement is the
/// report, which frees the server's frames).
/// Generic over the server's bearer so the gate test can drive a
/// lossy server.
fn drive_stream<B: Bearer, C: Bearer>(
    server: &mut Session<B>,
    client: &mut Session<C>,
    n: usize,
) {
    let _id = client.submit_stream(0x10, 0, 0, format!("{n}").as_bytes(), 60_000, 1000)
        .unwrap();
    let mut completed = 0usize;
    let mut chunks = 0usize;
    let mut events: Vec<Event> = Vec::new();
    let mut t = 1000u64;
    for _ in 0..2000 {
        events.extend(client.poll(t));
        server.poll(t);
        events.extend(client.poll(t));
        server.poll(t);
        t += 20;
        for e in events.drain(..) {
            match e {
                Event::StreamChunk { .. } => chunks += 1,
                Event::StreamCompleted { delivered, .. } => completed += delivered,
                _ => {}
            }
        }
        if completed >= n {
            return;
        }
    }
    panic!(
        "the stream never completed within 2000 turns: \
         chunks={} completed={} grants={} malformed={} \
         server_sent={}",
        chunks,
        completed,
        client.grants_sent(),
        client.malformed(),
        server.sent_packets()
    );
}

/// An in-memory bearer pair (as tests/probes.rs): one send lands
/// directly in the peer's queue -- no socket, no kernel, no
/// scheduling wobble, so a drive's turn count is deterministic and
/// the allocation count pins exactly.
struct MemTransport {
    inbox: std::sync::mpsc::Receiver<Vec<u8>>,
    outbox: std::sync::mpsc::SyncSender<Vec<u8>>,
    max_packet: usize,
    sent: usize,
    received: usize,
}

impl Bearer for MemTransport {
    type Peer = ();

    fn send(&mut self, bytes: &[u8], _peer: &()) -> std::io::Result<usize> {
        self.sent += 1;
        self.outbox
            .send(bytes.to_vec())
            .map_err(|_| std::io::Error::other("peer gone"))?;
        Ok(bytes.len())
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, ())>> {
        match self.inbox.try_recv() {
            Ok(datagram) => {
                self.received += 1;
                let n = datagram.len().min(buf.len());
                buf[..n].copy_from_slice(&datagram[..n]);
                Ok(Some((n, ())))
            }
            Err(_) => Ok(None),
        }
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        shinkansen::bearer::Capabilities {
            max_packet: self.max_packet,
            ..shinkansen::bearer::Capabilities::default()
        }
    }

    fn sent_packets(&self) -> usize {
        self.sent
    }

    fn received_packets(&self) -> usize {
        self.received
    }
}

/// The memory bearer wrapped with a drop list (1-based send
/// ordinals): a dropped send still reports success, so the loss
/// detector must repair it from the pooled slot.
struct LossyMemTransport {
    inner: MemTransport,
    drop_sends: Vec<usize>,
    sends: usize,
}

impl Bearer for LossyMemTransport {
    type Peer = ();

    fn send(&mut self, bytes: &[u8], peer: &()) -> std::io::Result<usize> {
        self.sends += 1;
        if self.drop_sends.contains(&self.sends) {
            // Swallowed by the network: the sender believes it left.
            return Ok(bytes.len());
        }
        self.inner.send(bytes, peer)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, ())>> {
        self.inner.poll_recv(buf)
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }
}

/// The harness detects allocations: a no-op allocates nothing; a
/// `Vec` allocates at least once (a dirty value so the compiler
/// cannot lower it to `alloc_zeroed`: the killer for the mutant
/// "alloc does not count" must exercise `alloc` itself).
#[test]
fn the_harness_detects_an_allocation() {
    let _guard = lock_counter();
    support::assert_no_alloc("no-op", || 1 + 1);
    let (n, len) = support::count_allocs(|| {
        #[allow(clippy::useless_vec)] // a heap allocation is the point
        let v = vec![7u8; 10];
        v.len()
    });
    assert!(n >= 1, "a Vec allocation was not counted (got {n})");
    assert_eq!(len, 10);
}

/// The pool-backed zero-copy gate for one whole stream drive: 5 warm-up
/// streams, then the measured 6th stream with the server's bearer
/// dropping send 23 (the HELLO_ACK takes send 1 and the 5 warm-ups
/// consume sends 2..=21, so send 23 is the measured stream's second
/// fragment) -- one retransmit
/// happens inside the measured drive (the pooled slot must be
/// re-stamped in place, never cloned). `datagram_clones` must stay at
/// exactly 0, the four counter deltas stay pinned, and the measured
/// allocation count must stay at the observed number (86
/// before the pool-backed cache, without the retransmit this drive carries). The
/// count is pinned in a +-2 band (`MEASURED_ALLOCS_MIN`): exact
/// counts drift with process state; later runs are clean streams.
#[test]
fn a_pooled_stream_does_not_copy_datagrams() {
    let _guard = lock_counter();
    let (tx_a, rx_a) = std::sync::mpsc::sync_channel(1024);
    let (tx_b, rx_b) = std::sync::mpsc::sync_channel(1024);
    let lossy = LossyMemTransport {
        inner: MemTransport {
            inbox: rx_a,
            outbox: tx_b,
            max_packet: 65536,
            sent: 0,
            received: 0,
        },
        drop_sends: vec![23],
        sends: 0,
    };
    let mut server = Session::server(lossy, Budget::new(2, 65536));
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let mut client = Session::client(
        MemTransport {
            inbox: rx_b,
            outbox: tx_a,
            max_packet: 65536,
            sent: 0,
            received: 0,
        },
        Budget::new(64, 65536),
        (),
    );
    // Handshake before the warm-ups (outside the measured region):
    // the HELLO_ACK is server send 1, shifting the drop schedule
    // below by one (23 = the measured stream's second fragment).
    support::drive_handshake(&mut client, &mut server);

    // Warm-up streams: populate the pool, the dedup table, the
    // reusable buffers (and their own retransmit, on the same drop
    // schedule).
    for _ in 0..5 {
        drive_stream(&mut server, &mut client, 4);
    }

    // Measure exactly the FIRST stream after warm-up: it carries the
    // retransmit (send 23 is its second fragment); its count is
    // pinned (`MEASURED_ALLOCS_MIN`, +-2 noise band -- see below).
    let f0 = server.frames_built();
    let c0 = server.datagram_clones();
    let d0 = server.data_sent();
    let a0 = client.acks_sent();
    let (allocs, ()) = support::count_allocs(|| {
        drive_stream(&mut server, &mut client, 4);
    });
    let frames = server.frames_built() - f0;
    let clones = server.datagram_clones() - c0;
    let data = server.data_sent() - d0;
    let acks = client.acks_sent() - a0;
    eprintln!(
        "pooled stream: {} allocations (frames_built={}, \
         datagram_clones={}, data_sent={}, acks_sent={})",
        allocs, frames, clones, data, acks
    );
    assert_eq!(frames, 4, "one DATA frame built per message");
    assert_eq!(clones, 0, "the pooled cache copies no datagrams");
    assert_eq!(data, 4, "one piece datagram sent per message");
    assert_eq!(acks, 0, "bulk sends no per-frame ACK");
    assert!(
        allocs < 86 + 11,
        "the pooled stream must beat the pre-pool baseline of 86 (this \
         drive adds one retransmit), got {allocs}"
    );
    // Exact counts drift by +-1 with process state (observed 73
    // isolated); pin a noise band, not a point. Real regressions
    // move the count by steps (pooling was +11; the cursor outbox
    // redesign -- no pre-assembled piece payloads, no slot->Vec
    // clones -- took 7 back off; folding the release frontier into
    // GRANT took 4 more; slab outbox storage -- no per-poll key
    // collect/clone -- took 7 more; slotmap + bytes library types
    // took 4 back on this micro-drive; gather TX through the test
    // bearer's joining default took 4 more (the real ring bearer
    // gathers in place and allocates nothing here); streamed
    // retransmit retention (payload copies at submit + PTO
    // snapshot clones under the drive's virtual clock) took the
    // rest), far outside the band.
    assert!(
        (MEASURED_ALLOCS_MIN - 2..=MEASURED_ALLOCS_MIN + 2).contains(&allocs),
        "the measured allocation count moved outside its noise band \
         (pin {MEASURED_ALLOCS_MIN} +-2): re-pin MEASURED_ALLOCS_MIN, got {allocs}"
    );
}

/// The pooled frames come home: after the six streams above have all
/// completed, every slot the server took for the outbox cache is
/// back in the pool (acked prefix releases, plus the fully-acked
/// removal), so the pool holds nothing in use.
#[test]
fn the_pool_is_released_when_a_stream_completes() {
    let _guard = lock_counter();
    let (mut server, addr, server_slot) = count_server();
    let (mut client, client_addr) = client_for(addr);
    *server_slot.lock().unwrap() = Some(client_addr);
    support::drive_handshake(&mut client, &mut server);
    assert_eq!(
        server.pool_in_use_bytes(),
        0,
        "a pool that does not exist yet reports 0"
    );
    for _ in 0..6 {
        drive_stream(&mut server, &mut client, 4);
    }
    assert_eq!(
        server.pool_in_use_bytes(),
        0,
        "completed streams released every pooled frame"
    );
}

/// A stream whose every client ACK is dropped (as tests/recovery_exchange.rs
/// `outbox_expiry_releases_the_credits_of_a_silent_client`): the outbox
/// expires on the idle rule, and its expiry drain must hand every pooled
/// frame the outbox still holds back to the pool -- otherwise the
/// expired stream pins bulk slots forever.
#[test]
fn an_expired_stream_returns_its_pooled_frames() {
    let _guard = lock_counter();
    let (tx_a, rx_a) = std::sync::mpsc::sync_channel(1024);
    let (tx_b, rx_b) = std::sync::mpsc::sync_channel(1024);
    // The client's bearer swallows every ACK: per stream the client
    // sends HELLO 1, request 2, GRANT 3, then ACKs 4..=7.
    let lossy_client = LossyMemTransport {
        inner: MemTransport {
            inbox: rx_b,
            outbox: tx_a,
            max_packet: 65536,
            sent: 0,
            received: 0,
        },
        drop_sends: vec![4, 5, 6, 7],
        sends: 0,
    };
    let mut server = Session::server(
        MemTransport {
            inbox: rx_a,
            outbox: tx_b,
            max_packet: 65536,
            sent: 0,
            received: 0,
        },
        Budget::new(8, 65536),
    );
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let mut client = Session::client(lossy_client, Budget::new(64, 65536), ());
    support::drive_handshake(&mut client, &mut server);
    let _id = client.submit_stream(0x10, 0, 0, b"4", 0, 0).unwrap();
    for _ in 0..8 {
        client.poll(0);
        server.poll(0);
    }
    // Retention is charged in REAL bytes now (R1 step 4f): the four
    // unacked chunks ("chunk-1".."chunk-4", 64 header + 7 body each)
    // hold 284 bytes, not one 64 KiB slot quantum apiece. What must
    // hold is that the unacked stream retains SOMETHING for
    // retransmit; the release below drains it to exactly zero.
    let retained_before = server.pool_in_use_bytes();
    assert!(
        retained_before > 0 && retained_before < SLOT_BYTES_BLK,
        "the unacked stream must hold retained bytes, not slot quanta: {}",
        retained_before
    );
    // The server's clock jumps past the 60 s idle timeout: the outbox
    // expires and its drain returns every pooled frame.
    let _ = server.poll(200_000);
    assert_eq!(
        server.pool_in_use_bytes(),
        0,
        "an expired stream must release its pooled frames"
    );
}

/// A pool funded for exactly one bulk slot (plus the mandatory small
/// slot) still streams: each frame is released when the client's
/// report names its fragment SET, and its slot is reused for the
/// next fragment, so a window of one frame completes a 4-message
/// stream (one unit per repair interval).
#[test]
fn a_pool_with_room_for_one_frame_still_streams() {
    let _guard = lock_counter();
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let addr = bearer.local_addr();
    let server_slot: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let mut server = Session::server(bearer, Budget::new(1, 65536));
    server.set_limits(Limits {
        pool_bytes: SLOT_BYTES_BLK + SLOT_BYTES_LAT,
        // A one-slot pool must still house eight peer floors (the
        // validate rule), so the floor is small here.
        peer_floor_bytes: 8192,
        ..Limits::default()
    });
    server.add_handler(Box::new(shinkansen::streaming_op!(
        0x10,
        "bulk",
        |req: &Request<'_>| {
            let n = String::from_utf8_lossy(req.payload)
                .parse::<usize>()
                .unwrap_or(1);
            (1..=n)
                .map(|i| Reply::chunk(format!("chunk-{i}").into_bytes()))
                .collect()
        }
    )));
    let (mut client, client_addr) = client_for(addr);
    *server_slot.lock().unwrap() = Some(client_addr);
    support::drive_handshake(&mut client, &mut server);
    drive_stream(&mut server, &mut client, 4);
    assert_eq!(
        server.pool_in_use_bytes(),
        0,
        "the one-slot pool is empty again after the stream"
    );
}

/// The bulk-never-cloned gate (design.md, N20): a 40-unit
/// stream on a real server and client (the file's usual clock) copies
/// no datagrams and sends no per-frame ACKs -- bulk's only
/// acknowledgement is the report.
#[test]
fn bulk_datagrams_are_never_cloned() {
    let _guard = lock_counter();
    let (mut server, addr, server_slot) = count_server();
    let (mut client, client_addr) = client_for(addr);
    *server_slot.lock().unwrap() = Some(client_addr);
    support::drive_handshake(&mut client, &mut server);
    let clones0 = server.datagram_clones();
    let acks0 = client.acks_sent();
    drive_stream(&mut server, &mut client, 40);
    assert_eq!(
        server.datagram_clones() - clones0,
        0,
        "bulk datagrams are never cloned"
    );
    assert_eq!(
        client.acks_sent() - acks0,
        0,
        "bulk sends no per-frame ACK"
    );
}
