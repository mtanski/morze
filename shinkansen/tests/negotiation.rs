//! The negotiated frame size (REVIEW.md R1, decision D1): a frame
//! never exceeds the path MTU. The client offers its path's frame
//! size in HELLO, the server answers with the smaller of the two
//! offers, and both sides cut at the answer. Checked here over real
//! bearer pairs on loopback, where a session's path MTU is set by
//! hand: the handshake must agree on the expected size, and a
//! streamed exchange must arrive in frames no larger than it and
//! reassemble byte for byte.
//!
//! What does NOT follow the negotiated size yet (later steps of
//! R1): the pool slot size, the request-repair granularity and the
//! receive buffer count. Since R1 step 4 (d) the reply repair bitmap
//! counts 16 KiB steps of a unit, not frames (decision D6). Since R1
//! step 4 (c) a message is one unit of 1 MiB at every MTU -- a 64 KiB
//! submit is accepted at 1500 (the exchange round-trips at this MTU
//! are step 4 (e)).

mod support;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::{BatchIoUring, Bearer, OwnedRecv, RecycleQueue};
use shinkansen::client::session::Session;
use shinkansen::config::{REPAIR_STEP_BYTES, UNIT_BYTES};
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::rpc::frame::FRAME_TYPE_ASM_REPORT;
use shinkansen::rpc::FRAME_TYPE_DATA;
use shinkansen::transport::pool::SLOT_BYTES_HDR;
use shinkansen::transport::Budget;

/// The wire v2 header sizes the arithmetic subtracts.
const IPV4_UDP: usize = 28;
const DATAGRAM_AND_FRAME_HEADERS: usize = 36 + 17 + 11;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Echoes the request body and records the segment lengths the
/// handler was handed (the frames the request arrived in). With
/// segmented delivery the body is NOT in `payload` (it is empty):
/// it is the segments, so the echo joins them.
struct Echo {
    segment_lens: Arc<Mutex<Vec<usize>>>,
}

impl RpcHandler for Echo {
    fn name(&self) -> &'static str {
        "echo"
    }
    fn tag(&self) -> u8 {
        0x21
    }
    fn wants_segments(&self) -> bool {
        true
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let body: Vec<u8> = match req.segments {
            Some(segs) => {
                *self.segment_lens.lock().unwrap() = segs.iter().map(|s| s.len()).collect();
                segs.concat()
            }
            None => {
                *self.segment_lens.lock().unwrap() = vec![req.payload.len()];
                req.payload.to_vec()
            }
        };
        HandlerOutcome::Reply(Reply::ok(body))
    }
}

/// A handshaked pair ready for an exchange.
struct Rig {
    client: Session<BatchIoUring>,
    server: Session<BatchIoUring>,
    /// The segment lengths of the last request the handler saw.
    segment_lens: Arc<Mutex<Vec<usize>>>,
    /// The client's address: the server's name for that peer.
    client_addr: SocketAddr,
}

/// A handshaked pair; each side's path MTU is set BEFORE the
/// handshake (it sizes the HELLO's offer).
fn pair(client_mtu: Option<u32>, server_mtu: Option<u32>) -> Rig {
    let (client_bearer, server_bearer, client_addr, server_addr) = support::io_pair();
    // Flow budgets that can carry a 64 KiB stream in flight (the
    // small-message tests use 16 x 4096, which is 64 KiB in total).
    let budget = || Budget::new(256, 65536);
    let mut server = Session::server(server_bearer, budget());
    let mut client = Session::client(client_bearer, budget(), server_addr);
    if let Some(mtu) = client_mtu {
        client.set_path_mtu(mtu);
    }
    if let Some(mtu) = server_mtu {
        server.set_path_mtu(mtu);
    }
    support::drive_handshake(&mut client, &mut server);
    let segment_lens = Arc::new(Mutex::new(Vec::new()));
    server.add_handler(Box::new(Echo {
        segment_lens: Arc::clone(&segment_lens),
    }));
    Rig {
        client,
        server,
        segment_lens,
        client_addr,
    }
}

fn frame_size_for(mtu: u32) -> usize {
    (mtu as usize - IPV4_UDP - DATAGRAM_AND_FRAME_HEADERS).min(63 * 1024)
}

/// One streamed echo round trip; returns the reassembled reply.
fn exchange(
    client: &mut Session<BatchIoUring>,
    server: &mut Session<BatchIoUring>,
    body: &[u8],
) -> Vec<u8> {
    let rid = client
        .submit_stream(0x21, 0, 0, body, 60_000, now_ms())
        .expect("submit");
    let mut got = Vec::new();
    let started = Instant::now();
    loop {
        let _ = server.poll(now_ms());
        for ev in client.poll(now_ms()) {
            match ev {
                Event::StreamChunk {
                    request_id,
                    reply,
                    ..
                } if request_id == rid => match reply {
                    Reply::Ok { body } | Reply::Chunk { body } => got.extend_from_slice(&body),
                    other => panic!("reply piece is an error: {other:?}"),
                },
                Event::Completed {
                    request_id,
                    reply,
                } if request_id == rid => match reply {
                    Reply::Ok { body } => got.extend_from_slice(&body),
                    other => panic!("reply is an error: {other:?}"),
                },
                Event::StreamCompleted { request_id, .. } if request_id == rid => {
                    return got;
                }
                other => panic!("unexpected event for the exchange: {other:?}"),
            }
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(30),
            "the exchange did not complete"
        );
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
}

/// A body with position-dependent bytes: a misplaced or duplicated
/// frame cannot reassemble into it.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| ((i * 7919 + 13) % 251) as u8).collect()
}

#[test]
fn loopback_negotiates_the_full_frame() {
    let Rig {
        client,
        server,
        client_addr,
        ..
    } = pair(None, None);
    assert_eq!(client.negotiated_frame_bytes(), Some(63 * 1024));
    assert_eq!(server.peer_frame_bytes(&client_addr), 63 * 1024);
}

#[test]
fn mtu_9000_on_the_client_negotiates_8908_and_frames_fit_the_mtu() {
    let Rig {
        mut client,
        mut server,
        segment_lens,
        client_addr,
    } = pair(Some(9000), None);
    let frame = frame_size_for(9000);
    assert_eq!(frame, 8908);
    assert_eq!(client.negotiated_frame_bytes(), Some(frame));
    assert_eq!(server.peer_frame_bytes(&client_addr), frame);

    let body = pattern(64 * 1024);
    let reply = exchange(&mut client, &mut server, &body);
    assert_eq!(reply, body, "reassembled byte for byte");

    let lens = segment_lens.lock().unwrap().clone();
    assert!(!lens.is_empty());
    for (i, len) in lens.iter().enumerate() {
        assert!(
            *len <= frame,
            "request frame {i} is {len} bytes, over the negotiated {frame}"
        );
    }
    assert_eq!(lens.iter().sum::<usize>(), body.len(), "every byte arrived once");
    let min_frames = body.len().div_ceil(frame);
    assert!(
        lens.len() <= min_frames + 1,
        "cut at the negotiated size, not smaller: {} frames for {} bytes",
        lens.len(),
        body.len()
    );
}

/// A 64 KiB round trip at MTU 1500 with the client's path set and
/// the server on loopback (R1 step 4 (e); REVIEW.md R1 step 4,
/// decision D6): the submit is accepted (the unit is 1 MiB at every
/// MTU since step 4 (c)), the request reaches the handler as
/// fragments each within the negotiated 1408 bytes and summing to
/// the payload, and the reply reassembles byte for byte. Run ten
/// times: the MTU-1500 path is the smallest shape the engine must
/// carry, so it is pinned repeatedly, not once.
#[test]
fn mtu_1500_negotiates_1408_and_frames_fit_the_mtu() {
    for _ in 0..10 {
        let Rig {
            mut client,
            mut server,
            segment_lens,
            client_addr,
        } = pair(Some(1500), None);
        let frame = frame_size_for(1500);
        assert_eq!(frame, 1408);
        assert_eq!(client.negotiated_frame_bytes(), Some(frame));
        assert_eq!(server.peer_frame_bytes(&client_addr), frame);

        let body = pattern(64 * 1024);
        let reply = exchange(&mut client, &mut server, &body);
        assert_eq!(reply, body, "reassembled byte for byte");
        let lens = segment_lens.lock().unwrap().clone();
        assert!(!lens.is_empty());
        for (i, len) in lens.iter().enumerate() {
            assert!(
                *len <= frame,
                "request fragment {i} is {len} bytes, over the negotiated {frame}"
            );
        }
        assert_eq!(lens.iter().sum::<usize>(), body.len(), "every byte arrived once");
    }
}

/// The mirror of the client-side 1500 test: the SERVER's path is
/// MTU 1500 and the client sits on loopback (R1 step 4 (e);
/// REVIEW.md R1 step 4, decision D6). The smaller offer still wins
/// the handshake, so the request is cut at the negotiated 1408 even
/// though the client's own path would carry 63 KiB fragments
/// (protocol.md, section 8.2), and the reply is cut at the server's
/// 1500 path. Ten loops, like its mirror.
#[test]
fn mtu_1500_on_the_server_round_trips_64k() {
    for _ in 0..10 {
        let Rig {
            mut client,
            mut server,
            segment_lens,
            client_addr,
        } = pair(None, Some(1500));
        let frame = frame_size_for(1500);
        assert_eq!(client.negotiated_frame_bytes(), Some(frame));
        assert_eq!(server.peer_frame_bytes(&client_addr), frame);

        let body = pattern(64 * 1024);
        let reply = exchange(&mut client, &mut server, &body);
        assert_eq!(reply, body, "reassembled byte for byte");
        let lens = segment_lens.lock().unwrap().clone();
        assert!(!lens.is_empty());
        for (i, len) in lens.iter().enumerate() {
            assert!(
                *len <= frame,
                "request fragment {i} is {len} bytes, over the negotiated {frame}"
            );
        }
        assert_eq!(lens.iter().sum::<usize>(), body.len(), "every byte arrived once");
    }
}

/// Both paths at MTU 1500 (R1 step 4 (e); REVIEW.md R1 step 4,
/// decision D6): neither side can fall back to a bigger fragment, so
/// every datagram of the exchange must fit a 1500-byte packet
/// (decision D1 -- no IP fragmentation). Ten loops.
#[test]
fn mtu_1500_on_both_sides_round_trips_64k() {
    for _ in 0..10 {
        let Rig {
            mut client,
            mut server,
            segment_lens,
            client_addr,
        } = pair(Some(1500), Some(1500));
        let frame = frame_size_for(1500);
        assert_eq!(client.negotiated_frame_bytes(), Some(frame));
        assert_eq!(server.peer_frame_bytes(&client_addr), frame);

        let body = pattern(64 * 1024);
        let reply = exchange(&mut client, &mut server, &body);
        assert_eq!(reply, body, "reassembled byte for byte");
        let lens = segment_lens.lock().unwrap().clone();
        assert!(!lens.is_empty());
        for (i, len) in lens.iter().enumerate() {
            assert!(
                *len <= frame,
                "request fragment {i} is {len} bytes, over the negotiated {frame}"
            );
        }
        assert_eq!(lens.iter().sum::<usize>(), body.len(), "every byte arrived once");
    }
}

#[test]
fn the_smaller_offer_wins_whichever_side_makes_it() {
    let Rig {
        client,
        server,
        client_addr,
        ..
    } = pair(None, Some(9000));
    assert_eq!(client.negotiated_frame_bytes(), Some(frame_size_for(9000)));
    assert_eq!(server.peer_frame_bytes(&client_addr), frame_size_for(9000));

    let Rig {
        mut client,
        mut server,
        ..
    } = pair(Some(9000), Some(1500));
    assert_eq!(client.negotiated_frame_bytes(), Some(frame_size_for(1500)));
    let body = pattern(8 * 1024);
    assert_eq!(exchange(&mut client, &mut server, &body), body);
}

/// A bearer that DISCOVERED the path MTU (R1 step 3) seeds the
/// session at construction -- no hand-set MTU here -- and loopback
/// discovery is 65536, so the pair still negotiates the full frame
/// and a 64 KiB message round-trips over the discovery bearers.
#[test]
fn a_discovery_bearer_seeds_the_session_and_negotiates_the_full_frame() {
    let (client_bearer, client_mtu) = support::bind_uring_for_path(
        "client bind",
        "127.0.0.1:0".parse().unwrap(),
        256,
        64,
        1 << 20,
    );
    let (server_bearer, server_mtu) = support::bind_uring_for_path(
        "server bind",
        "127.0.0.1:0".parse().unwrap(),
        256,
        64,
        1 << 20,
    );
    assert_eq!(client_mtu, 65536);
    assert_eq!(server_mtu, 65536);
    let server_addr = server_bearer.local_addr();
    let budget = || Budget::new(256, 65536);
    let mut server = Session::server(server_bearer, budget());
    let mut client = Session::client(client_bearer, budget(), server_addr);
    assert_eq!(
        client.path_mtu(),
        65536,
        "the session took the bearer's discovery"
    );
    assert_eq!(server.path_mtu(), 65536);
    support::drive_handshake(&mut client, &mut server);
    assert_eq!(client.negotiated_frame_bytes(), Some(63 * 1024));

    let segment_lens = Arc::new(Mutex::new(Vec::new()));
    server.add_handler(Box::new(Echo {
        segment_lens: Arc::clone(&segment_lens),
    }));
    let body = pattern(64 * 1024);
    let reply = exchange(&mut client, &mut server, &body);
    assert_eq!(reply, body, "reassembled byte for byte");
    let lens = segment_lens.lock().unwrap().clone();
    for (i, len) in lens.iter().enumerate() {
        assert!(
            len <= &(63 * 1024),
            "request frame {i} is {len} bytes, over the negotiated frame"
        );
    }
    assert_eq!(lens.iter().sum::<usize>(), body.len());
}

/// Answers every request with one fixed body: the handler the
/// full-unit reply test uses (the reply, not the request, is the
/// 1 MiB side).
struct FixedReply {
    body: Arc<Vec<u8>>,
}

impl RpcHandler for FixedReply {
    fn name(&self) -> &'static str {
        "big"
    }
    fn tag(&self) -> u8 {
        0x21
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Reply(Reply::ok((*self.body).clone()))
    }
}

/// The (unit, offset) piece key a DATA datagram carries: the frame
/// header follows the datagram header at a fixed offset, which a
/// gather's stamped header slice also shows whole (only the declared
/// length lies about the payload). Frame layout (protocol.md,
/// section 2): stream_id(4) message_seq(4) offset(4) size(4)
/// flags(1); message_seq is the unit number, offset the piece's
/// byte offset in the unit.
fn data_piece_key(bytes: &[u8]) -> Option<(u32, u32)> {
    let b = shinkansen::rpc::header::HEADER_LEN;
    if bytes.len() < b + 17 {
        return None;
    }
    let unit = u32::from_le_bytes(bytes[b + 4..b + 8].try_into().unwrap());
    let offset = u32::from_le_bytes(bytes[b + 8..b + 12].try_into().unwrap());
    Some((unit, offset))
}

/// Shared counters and the armed drop rule for `DropOne`. The rule:
/// among the datagrams handed over while armed, count those of
/// EXACTLY `arm_len` bytes (a full reply piece at MTU 1500 is 1472
/// userspace bytes = mtu - 28; control frames are far smaller) and
/// swallow the `arm_nth`-th of them, exactly once. Size-gating keeps
/// the drop on a reply piece even if a LIMIT interleaves.
#[derive(Default)]
struct DropOneState {
    tx_seen: AtomicU64,
    tx_dropped: AtomicU64,
    /// DATA-class datagrams handed to the bearer: first sends and
    /// step repairs. Control datagrams (ACK, LIMIT, ...) are not
    /// counted, and neither is the C5 release probe -- a repeat of
    /// piece (1, 0), see `data_piece_key` -- which legitimately
    /// fires while a slow poller leaves the delivery grant in
    /// flight past `RELEASE_PROBE_MIN_MS` of outbox silence and
    /// which no session counter counts.
    tx_data: AtomicU64,
    /// The (unit, offset) piece keys already handed over: a DATA
    /// datagram naming a seen key is a repeat.
    seen: Mutex<HashSet<(u32, u32)>>,
    /// Repeats of piece (1, 0): the release probe's signature.
    release_probes: AtomicU64,
    armed_seen: AtomicU64,
    /// 0 = pass-through; otherwise the size a datagram must have to
    /// count toward the drop.
    arm_len: AtomicU64,
    arm_nth: AtomicU64,
}

impl DropOneState {
    fn tx_seen(&self) -> u64 {
        self.tx_seen.load(Ordering::Relaxed)
    }
    fn tx_dropped(&self) -> u64 {
        self.tx_dropped.load(Ordering::Relaxed)
    }
    fn tx_data(&self) -> u64 {
        self.tx_data.load(Ordering::Relaxed)
    }
    fn release_probes(&self) -> u64 {
        self.release_probes.load(Ordering::Relaxed)
    }
}

/// A bearer wrapper around the SERVER's bearer: one deterministic
/// loss, then everything passes. Every method forwards (no trait
/// defaults: a default would silently turn the ring bearer into a
/// copying one -- see support/lossy.rs).
struct DropOne<B: Bearer> {
    inner: B,
    st: Arc<DropOneState>,
}

impl<B: Bearer> DropOne<B> {
    /// Count one handed-over datagram; true (and counted) when it is
    /// the armed one.
    fn drop_tx(&mut self, bytes: &[u8]) -> bool {
        self.st.tx_seen.fetch_add(1, Ordering::Relaxed);
        // The frame-type byte sits at offset 5 of the datagram
        // header (protocol.md, section 2); a gather send probes the
        // stamped header, so the offset holds for every path.
        if bytes.len() > 5 && bytes[5] == FRAME_TYPE_DATA {
            match data_piece_key(bytes) {
                Some(key) => {
                    let mut seen = self.st.seen.lock().unwrap();
                    if seen.contains(&key) {
                        if key == (1, 0) {
                            // A repeat of piece (1, 0): the C5
                            // release probe (the first
                            // un-released unit's first piece,
                            // re-sent after RELEASE_PROBE_MIN_MS
                            // of outbox silence). Correct engine
                            // behaviour under a slow poller,
                            // counted by no session counter:
                            // excluded from tx_data.
                            self.st.release_probes.fetch_add(1, Ordering::Relaxed);
                        } else {
                            // A repeat of another piece: a
                            // report-driven step repair, which
                            // `repairs_sent` counts.
                            self.st.tx_data.fetch_add(1, Ordering::Relaxed);
                        }
                    } else {
                        seen.insert(key);
                        self.st.tx_data.fetch_add(1, Ordering::Relaxed);
                    }
                }
                // No parseable piece header: count it (a DATA
                // datagram the key read cannot see).
                None => {
                    self.st.tx_data.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let len = self.st.arm_len.load(Ordering::Relaxed);
        if len == 0 || bytes.len() as u64 != len {
            return false;
        }
        let n = self.st.armed_seen.fetch_add(1, Ordering::Relaxed) + 1;
        if n == self.st.arm_nth.load(Ordering::Relaxed) {
            self.st.tx_dropped.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Complete a partly swallowed batch as fully sent: the
    /// survivors go to the inner bearer in one call, the swallowed
    /// ones count as accepted (to the sender they left: wire loss).
    fn forward_rest<T>(
        &mut self,
        offered: usize,
        kept: &[T],
        send: impl FnOnce(&mut B, &[T]) -> std::io::Result<usize>,
    ) -> std::io::Result<usize> {
        if kept.is_empty() {
            return Ok(offered);
        }
        Ok(send(&mut self.inner, kept)? + (offered - kept.len()))
    }
}

impl<B: Bearer> Bearer for DropOne<B> {
    type Peer = B::Peer;

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize> {
        if self.drop_tx(bytes) {
            return Ok(bytes.len());
        }
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> {
        let mut kept: Vec<(B::Peer, &[u8])> = Vec::with_capacity(batch.len());
        for (peer, bytes) in batch {
            if !self.drop_tx(bytes) {
                kept.push((peer.clone(), *bytes));
            }
        }
        self.forward_rest(batch.len(), &kept, |b, k| b.send_batch(k))
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> std::io::Result<usize> {
        // The drop counts datagrams; the gather's datagram is the
        // header and the body together. A probe of the header's
        // length prefix is enough: pieces are matched by size.
        let mut probe = Vec::with_capacity(header.len() + body.len());
        probe.extend_from_slice(header);
        probe.resize(header.len() + body.len(), 0);
        if self.drop_tx(&probe) {
            return Ok(1);
        }
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        let mut kept: Vec<(&[u8], bytes::Bytes)> = Vec::with_capacity(items.len());
        for (header, body) in items {
            let mut probe = Vec::with_capacity(header.len() + body.len());
            probe.extend_from_slice(header);
            probe.resize(header.len() + body.len(), 0);
            if !self.drop_tx(&probe) {
                kept.push((*header, body.clone()));
            }
        }
        self.forward_rest(items.len(), &kept, |b, k| b.send_gathers(peer, k))
    }

    fn submit_tx(&mut self) -> std::io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>> {
        self.inner.poll_recv(buf)
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> std::io::Result<Option<(OwnedRecv, Self::Peer)>> {
        self.inner.poll_recv_owned()
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
    }

    fn max_packet(&self) -> usize {
        self.inner.max_packet()
    }

    fn path_mtu(&self) -> u32 {
        self.inner.path_mtu()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }

    fn gso_stats(&self) -> (usize, usize, usize, usize) {
        self.inner.gso_stats()
    }

    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        self.inner.tx_failed()
    }

    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        self.inner.ring_buffers()
    }

    fn rx_errors(&self) -> (u64, i32) {
        self.inner.rx_errors()
    }

    fn rearm_failures(&self) -> (u64, i32) {
        self.inner.rearm_failures()
    }

    fn recycle_lock_missed(&self) -> u64 {
        self.inner.recycle_lock_missed()
    }

    fn take_mismatch(&self) -> u64 {
        self.inner.take_mismatch()
    }

    fn slot_rejections(&self) -> (u64, u64, u64) {
        self.inner.slot_rejections()
    }

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        self.inner.shared_ring()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn reap_foreign(&mut self) -> std::io::Result<()> {
        self.inner.reap_foreign()
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

/// R1 step 4 (e) (REVIEW.md R1 step 4, decision D6): the reply
/// repair of a unit whose first send is COMPLETE. The client asks
/// (at MTU 1500) for a reply of `UNIT_BYTES - 11` bytes -- a full
/// 1 MiB unit, 745 frames of at most 1408 bytes. Exactly one reply
/// piece is dropped on the wire (piece 300, deterministically, by
/// datagram size + ordinal); the client then REPORTs it and the
/// server re-sends the lost piece's 16 KiB step (protocol.md,
/// section 8.5). Measured on the loopback rig: the exchange
/// completes in ~0.06 s with exactly 1 REPORT and 13 repair
/// datagrams (pieces 290-302), `data_sent() == 745`.
///
/// The client binds with 1024 receive buffers: each fragment is
/// held as a zero-copy ring view until the unit completes, so a
/// unit needs as many receive buffers as it has frames (745 > the
/// 256 default; a 256-buffer ring covers only ~350 KiB at MTU
/// 1500 -- REVIEW.md R1 step 5). The engine bounds a unit at 1024
/// fragments (the 1024-bit arrival bitmap, client/reply.rs), so
/// 1024 buffers cover the worst case.
#[test]
fn reply_repair_of_a_fully_sent_unit_reaches_the_client() {
    // The client's ring must hold a whole unit's fragments
    // zero-copy until the unit completes: see the doc comment
    // above for the sizing math. The server's ring stays at the
    // default: it receives one small request plus reports/grants.
    let client_bearer =
        support::bind_uring_sized("client bind", "127.0.0.1:0".parse().unwrap(), 65536, 1024, 64);
    let server_bearer = support::bind_uring("server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    drop_one_unit_rig(client_bearer, server_bearer);
}

/// R1 step 4 (f) (REVIEW.md R1 step 4): the same dropped-frame
/// exchange with the client's ring sized by `bind_for_path` ALONE
/// -- no explicit sizing, the discovered path decides (the rule
/// `rx_sizing_for_path` applies: slot `round_up(frame + 64,
/// 4096)`, count `max(requested, one unit's frames, the window's)`
/// rounded up to the kernel's power of two; the window passed is
/// the unit itself). SNODE_MTU=1500 makes discovery
/// report the Ethernet MTU for an unspecified bind (the restore
/// guard below is the shape `tests/path_mtu.rs` uses), so the
/// rule picks 1024 buffers of 4096 bytes -- one unit's 745 frames
/// plus the rounding's headroom, 4 MiB instead of the 1024 x 64
/// KiB = 64 MiB the rig above holds. The same 1 MiB round trip
/// with one dropped frame must complete and the ring must be
/// healthy at the end: the rule "a client on any path the
/// handshake allows can receive a 1 MiB unit with one frame
/// missing, without the ring going deaf".
#[test]
fn path_sized_ring_carries_a_dropped_unit_at_mtu_1500() {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            match &self.0 {
                Some(v) => std::env::set_var("SNODE_MTU", v),
                None => std::env::remove_var("SNODE_MTU"),
            }
        }
    }
    let _restore = Restore(std::env::var("SNODE_MTU").ok());
    std::env::set_var("SNODE_MTU", "1500");
    let (client_bearer, mtu) = support::bind_uring_for_path(
        "client bind",
        "0.0.0.0:0".parse().unwrap(),
        256,
        64,
        1 << 20,
    );
    assert_eq!(mtu, 1500, "SNODE_MTU=1500: the discovered path");
    assert_eq!(
        client_bearer.rx_buffer_count(),
        1024,
        "the path rule raised the count to one unit's frames"
    );
    assert_eq!(
        client_bearer.max_packet(),
        4096,
        "the path rule shrank the slot to the path datagram"
    );
    let server_bearer = support::bind_uring("server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    drop_one_unit_rig(client_bearer, server_bearer);
}

/// The rig both dropped-unit tests drive: a 1 MiB streamed reply
/// at MTU 1500, one piece dropped on the wire, repairs carrying
/// the loss home. The client's ring holds a whole unit either way
/// (1024 x 64 KiB above, 1024 x 4 KiB here), so no receive error
/// is tolerated: the ring never goes deaf.
fn drop_one_unit_rig(client_bearer: BatchIoUring, server_bearer: BatchIoUring) {
    let _client_addr = client_bearer.local_addr();
    let server_addr = server_bearer.local_addr();
    let st = Arc::new(DropOneState::default());
    let server_bearer = DropOne {
        inner: server_bearer,
        st: Arc::clone(&st),
    };
    // Flow budgets that can carry a 1 MiB stream in flight.
    let budget = || Budget::new(256, 65536);
    let mut server: Session<DropOne<BatchIoUring>> = Session::server(server_bearer, budget());
    let mut client = Session::client(client_bearer, budget(), server_addr);
    client.set_path_mtu(1500);
    support::drive_handshake(&mut client, &mut server);

    // A full 1 MiB unit: 745 frames of at most 1408 bytes at MTU
    // 1500. A full piece is 1472 userspace bytes (mtu - 28).
    let reply_body = Arc::new(pattern(UNIT_BYTES - 11));
    let frames = (UNIT_BYTES - 11).div_ceil(frame_size_for(1500));
    assert_eq!(frames, 745, "the reply is 745 frames at MTU 1500");
    let piece_bytes = (frame_size_for(1500) + DATAGRAM_AND_FRAME_HEADERS) as u64;
    server.add_handler(Box::new(FixedReply {
        body: Arc::clone(&reply_body),
    }));

    // Arm BEFORE the submit: drop reply piece 300 (of 745), by size
    // + ordinal, exactly once. Everything after passes.
    st.arm_len.store(piece_bytes, Ordering::Relaxed);
    st.arm_nth.store(300, Ordering::Relaxed);

    let rid = client
        .submit_stream(0x21, 0, 0, &pattern(1024), 60_000, now_ms())
        .expect("submit");
    let want: Arc<Vec<u8>> = reply_body;
    let mut got = Vec::new();
    let mut completions = 0u32;
    let mut done_at: Option<Instant> = None;
    let started = Instant::now();
    let deadline = Duration::from_secs(10);
    loop {
        let _ = server.poll(now_ms());
        for ev in client.poll(now_ms()) {
            match ev {
                Event::StreamChunk {
                    request_id,
                    reply,
                    ..
                } if request_id == rid => match reply {
                    Reply::Ok { body } | Reply::Chunk { body } => got.extend_from_slice(&body),
                    other => panic!("reply piece is an error: {other:?}"),
                },
                Event::Completed {
                    request_id,
                    reply,
                } if request_id == rid => match reply {
                    Reply::Ok { body } => got.extend_from_slice(&body),
                    other => panic!("reply is an error: {other:?}"),
                },
                Event::StreamCompleted { request_id, .. } if request_id == rid => {
                    completions += 1;
                    if completions > 1 {
                        continue;
                    }
                    // Byte-exact, every reply byte arrived once.
                    assert_eq!(got.len(), want.len(), "every reply byte arrived once");
                    assert!(got == *want, "reassembled byte for byte");
                    assert_eq!(st.tx_dropped(), 1, "exactly one piece was dropped");
                    assert_eq!(
                        server.data_sent(),
                        frames as u64,
                        "every piece first-sent exactly once"
                    );
                    // The FIRST answer to the lost piece's REPORT
                    // re-sends exactly its 16 KiB step: 13 repair
                    // datagrams, measured on the rig. A repeated
                    // report cannot multiply it: the unchanged-report
                    // backoff (client) and the repeat-suppression
                    // window (server) hold the total at the first
                    // re-send, one in-flight repeat, and one
                    // confirmation -- 13 x 3, the same bound G15 pins
                    // on the virtual clock (REVIEW.md R25). G15
                    // measures 26 with one repair round swallowed;
                    // the extra 13 here covers one in-flight repeat
                    // under real-clock scheduling.
                    assert!(
                        server.repairs_sent() >= 13,
                        "the lost piece's step was re-sent a whole step at a time: repairs={}",
                        server.repairs_sent()
                    );
                    assert!(
                        server.repairs_sent() <= 13 * 3,
                        "a repeated report re-sent the step past the bound: repairs={}",
                        server.repairs_sent()
                    );
                    // The wire carried exactly the DATA datagrams: 745
                    // first sends + 13 repairs. The release probe -- a
                    // repeat of piece (1, 0) that fires when a slow
                    // poller leaves the delivery grant in flight past
                    // RELEASE_PROBE_MIN_MS of outbox silence -- is
                    // excluded from tx_data: it is a legitimate
                    // duplicate the session counts nowhere. The
                    // session's datagram counter is deliberately not
                    // asserted against the bearer's: control datagrams
                    // (an ACK or a LIMIT) reach the bearer without
                    // being session-counted.
                    assert_eq!(
                        st.tx_data(),
                        frames as u64 + server.repairs_sent() as u64,
                        "the wire carried exactly the DATA datagrams \
                         ({} release probes excluded)",
                        st.release_probes()
                    );
                    // The client's ring stayed healthy: the userspace
                    // free list and the kernel's view agree (a divergence
                    // is the deaf ring), buffers remain usable, and the
                    // receive path recorded no errors.
                    let (_, _, _, posted, kernel_usable) = client.bearer_ref().ring_buffers();
                    assert_eq!(
                        posted, kernel_usable,
                        "the ring's free list and kernel view agree"
                    );
                    assert!(kernel_usable > 0, "the ring still has usable buffers");
                    assert_eq!(
                        client.bearer_ref().rx_errors().0,
                        0,
                        "no receive errors"
                    );
                    done_at = Some(Instant::now());
                }
                other => panic!("unexpected event for the exchange: {other:?}"),
            }
        }
        if done_at.is_some()
            && server.grants_received() >= 2
            && server.pool_in_use_bytes() == 0
        {
            // Settle condition, not a quiescence window: the
            // delivery-driven release GRANT has been processed and
            // the pool has drained -- the exchange's retired end
            // state, observed as a condition under the same generous
            // 10 s deadline (the counters are in the panic below). A
            // duplicate completion would have had to arrive by now.
            assert_eq!(completions, 1, "the stream completed exactly once");
            return;
        }
        assert!(
            started.elapsed() < deadline,
            "the exchange did not settle in 10 s: completions={completions}, data_sent={}, repairs_sent={}, \
             grants={}, pool_in_use={}, session_sent={}, bearer_tx_seen={}, bearer_tx_dropped={}, \
             bearer_wire={}, release_probes={}, watermark=({}, {} latched)",
            server.data_sent(),
            server.repairs_sent(),
            server.grants_received(),
            server.pool_in_use_bytes(),
            server.sent_packets(),
            st.tx_seen(),
            st.tx_dropped(),
            server.bearer_ref().sent_packets(),
            st.release_probes(),
            server.watermark_level(),
            server.watermark_latched(),
        );
        std::thread::sleep(Duration::from_micros(200));
    }
}

/// The DATA-datagram wire record of one run: how many DATA datagrams
/// the bearer handed over, the largest, and their byte sum. Shared
/// counters; one rig per instance, so the numbers are one run's.
#[derive(Default)]
struct DataTapeState {
    /// DATA datagrams on the wire: first sends plus step-repair
    /// repeats. The C5 release probe -- a repeat of piece (1, 0),
    /// the first un-released unit's first piece re-sent after
    /// RELEASE_PROBE_MIN_MS of outbox silence -- is EXCLUDED: under
    /// a slow poller it legitimately fires while the delivery grant
    /// is still in flight, and the session counts it in neither
    /// `data_sent` nor `repairs_sent`.
    count: AtomicU64,
    /// Distinct (unit, offset) piece keys seen: the first sends by
    /// construction.
    first_sends: AtomicU64,
    max: AtomicU64,
    sum: AtomicU64,
    /// The piece keys already recorded: a repeat of one is a repair
    /// or the release probe.
    seen: Mutex<HashSet<(u32, u32)>>,
    /// Repeats of piece (1, 0): the release probe's signature.
    probes: AtomicU64,
}

impl DataTapeState {
    fn record(&self, len: usize, data: bool, key: Option<(u32, u32)>) {
        if !data {
            return;
        }
        if let Some(key) = key {
            let mut seen = self.seen.lock().unwrap();
            if seen.contains(&key) {
                if key == (1, 0) {
                    // The release probe: excluded from every
                    // counter here (see the field's doc).
                    self.probes.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                // A step repair: counted, `repairs_sent` covers it.
            } else {
                seen.insert(key);
                self.first_sends.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.max.fetch_max(len as u64, Ordering::Relaxed);
        self.sum.fetch_add(len as u64, Ordering::Relaxed);
    }

    fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    fn max(&self) -> u64 {
        self.max.load(Ordering::Relaxed)
    }

    fn sum(&self) -> u64 {
        self.sum.load(Ordering::Relaxed)
    }

    fn first_sends(&self) -> u64 {
        self.first_sends.load(Ordering::Relaxed)
    }

    fn probes(&self) -> u64 {
        self.probes.load(Ordering::Relaxed)
    }
}

/// A bearer wrapper that records every DATA datagram's length on its
/// way out and forwards everything untouched. Every method is
/// forwarded (no trait defaults: a default would silently turn the
/// ring bearer into a copying one -- see support/lossy.rs). The tape
/// reads the frame-type byte at offset 5 of the datagram header
/// (protocol.md, section 2); a gather send probes the stamped
/// header, so the offset holds for every path.
struct DataTape<B: Bearer> {
    inner: B,
    st: Arc<DataTapeState>,
}

impl<B: Bearer> DataTape<B> {
    fn record_bytes(&self, bytes: &[u8]) {
        let data = bytes.len() > 5 && bytes[5] == FRAME_TYPE_DATA;
        let key = if data { data_piece_key(bytes) } else { None };
        self.st.record(bytes.len(), data, key);
    }

    fn record_gather(&self, header: &[u8], body_len: usize) {
        let data = header.len() > 5 && header[5] == FRAME_TYPE_DATA;
        let key = if data { data_piece_key(header) } else { None };
        self.st.record(header.len() + body_len, data, key);
    }
}

impl<B: Bearer> Bearer for DataTape<B> {
    type Peer = B::Peer;

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize> {
        self.record_bytes(bytes);
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> {
        for (_, bytes) in batch {
            self.record_bytes(bytes);
        }
        self.inner.send_batch(batch)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> std::io::Result<usize> {
        self.record_gather(header, body.len());
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        for (header, body) in items {
            self.record_gather(header, body.len());
        }
        self.inner.send_gathers(peer, items)
    }

    fn submit_tx(&mut self) -> std::io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>> {
        self.inner.poll_recv(buf)
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> std::io::Result<Option<(OwnedRecv, Self::Peer)>> {
        self.inner.poll_recv_owned()
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
    }

    fn max_packet(&self) -> usize {
        self.inner.max_packet()
    }

    fn path_mtu(&self) -> u32 {
        self.inner.path_mtu()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }

    fn gso_stats(&self) -> (usize, usize, usize, usize) {
        self.inner.gso_stats()
    }

    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        self.inner.tx_failed()
    }

    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        self.inner.ring_buffers()
    }

    fn rx_errors(&self) -> (u64, i32) {
        self.inner.rx_errors()
    }

    fn rearm_failures(&self) -> (u64, i32) {
        self.inner.rearm_failures()
    }

    fn recycle_lock_missed(&self) -> u64 {
        self.inner.recycle_lock_missed()
    }

    fn take_mismatch(&self) -> u64 {
        self.inner.take_mismatch()
    }

    fn slot_rejections(&self) -> (u64, u64, u64) {
        self.inner.slot_rejections()
    }

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        self.inner.shared_ring()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn reap_foreign(&mut self) -> std::io::Result<()> {
        self.inner.reap_foreign()
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

/// The rig for the no-loss 1 MiB reply tests: the client bound with
/// 1024 receive buffers -- a client holds every fragment of a unit
/// as a zero-copy ring view until the unit completes, so 745 frames
/// need 745 buffers (the sizing math is in the reply-repair test
/// above; the parallel run is moving that sizing into
/// `bind_for_path`, so it is bound by hand here) -- and the server's
/// bearer wrapped in the wire tape. The server's ring stays at the
/// default: it receives one small request plus grants. The client's
/// path MTU is 1500; the pair is handshaked, handlerless.
fn unit_reply_rig() -> (
    Session<BatchIoUring>,
    Session<DataTape<BatchIoUring>>,
    Arc<DataTapeState>,
) {
    let client_bearer =
        support::bind_uring_sized("client bind", "127.0.0.1:0".parse().unwrap(), 65536, 1024, 64);
    let server_bearer = support::bind_uring("server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let server_addr = server_bearer.local_addr();
    let st = Arc::new(DataTapeState::default());
    let server_bearer = DataTape {
        inner: server_bearer,
        st: Arc::clone(&st),
    };
    // Flow budgets that can carry a 1 MiB stream in flight.
    let budget = || Budget::new(256, 65536);
    let mut server: Session<DataTape<BatchIoUring>> = Session::server(server_bearer, budget());
    let mut client = Session::client(client_bearer, budget(), server_addr);
    client.set_path_mtu(1500);
    support::drive_handshake(&mut client, &mut server);
    (client, server, st)
}

/// Drives one no-loss 1 MiB reply to completion AND to its release:
/// after the client's `StreamCompleted` the loop keeps polling until
/// the server has processed the delivery-driven GRANT
/// (`grants_received() == 2`) and the pool has drained
/// (`pool_in_use_bytes() == 0`) -- the exchange's settled end state,
/// observed as a CONDITION under a generous 10 s deadline (the
/// counters are in the panic message), never as a fixed-width
/// quiescence window. A (grants received, pool in use bytes) sample
/// is recorded after every driver round, so the caller reads a full
/// trace, not fixed-width snapshots.
fn drive_full_unit_reply(
    client: &mut Session<BatchIoUring>,
    server: &mut Session<DataTape<BatchIoUring>>,
    rid: u64,
) -> (Vec<u8>, Vec<(u64, usize)>) {
    let mut got = Vec::new();
    let mut completions = 0u32;
    let mut samples: Vec<(u64, usize)> = Vec::new();
    let started = Instant::now();
    loop {
        let _ = server.poll(now_ms());
        for ev in client.poll(now_ms()) {
            match ev {
                Event::StreamChunk {
                    request_id,
                    reply,
                    ..
                } if request_id == rid => match reply {
                    Reply::Ok { body } | Reply::Chunk { body } => got.extend_from_slice(&body),
                    other => panic!("reply piece is an error: {other:?}"),
                },
                Event::Completed {
                    request_id,
                    reply,
                } if request_id == rid => match reply {
                    Reply::Ok { body } => got.extend_from_slice(&body),
                    other => panic!("reply is an error: {other:?}"),
                },
                Event::StreamCompleted { request_id, .. } if request_id == rid => {
                    completions += 1;
                }
                other => panic!("unexpected event for the exchange: {other:?}"),
            }
        }
        samples.push((server.grants_received() as u64, server.pool_in_use_bytes()));
        if completions == 1
            && server.grants_received() >= 2
            && server.pool_in_use_bytes() == 0
        {
            assert_eq!(completions, 1, "the stream completed exactly once");
            return (got, samples);
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the exchange did not settle in 10 s: completions={completions}, data_sent={}, pool_in_use={}, \
             grants={}, reports={}, repairs={}, bulk_frames_outstanding={}",
            server.data_sent(),
            server.pool_in_use_bytes(),
            server.grants_received(),
            server.reports_received(),
            server.repairs_sent(),
            server.bulk_frames_outstanding(),
        );
        std::thread::sleep(Duration::from_micros(200));
    }
}

/// R1 step 4 (e) (REVIEW.md R1 step 4, decision D6): a reply of
/// `UNIT_BYTES - 11` bytes at MTU 1500 with no loss is ONE full unit
/// -- the 11-byte reply header completes it -- and the wire carries
/// exactly the 745 DATA FIRST sends: every piece stays within the
/// negotiated 1408 bytes (the datagram fits the path MTU whole,
/// decision D1), the piece bodies sum to the message, the
/// reassembly is byte-exact and the stream completes exactly once.
/// (A REPORT that load lands inside the exchange adds step
/// re-sends, accounted as repairs -- it never changes a first-send
/// count or a datagram shape.) Ten loops.
#[test]
fn a_full_unit_reply_at_mtu_1500_is_745_data_pieces() {
    let frame = frame_size_for(1500);
    let frames = (UNIT_BYTES - 11).div_ceil(frame);
    assert_eq!(frames, 745, "the reply is 745 frames at MTU 1500");
    for _ in 0..10 {
        let (mut client, mut server, tape) = unit_reply_rig();
        let reply_body = pattern(UNIT_BYTES - 11);
        server.add_handler(Box::new(FixedReply {
            body: Arc::new(reply_body.clone()),
        }));
        let rid = client
            .submit_stream(0x21, 0, 0, &pattern(1024), 60_000, now_ms())
            .expect("submit");
        let (got, _) = drive_full_unit_reply(&mut client, &mut server, rid);
        assert_eq!(got.len(), reply_body.len(), "every reply byte arrived once");
        assert_eq!(got, reply_body, "reassembled byte for byte");
        // Every piece is FIRST-sent exactly once: `data_sent` counts
        // first sends only, so neither a loss nor a duplicate can move
        // it. A client REPORT (the reply's head unacknowledged past a
        // PTO under heavy load) adds step re-sends -- each repeated
        // report re-sends without backoff (REVIEW.md R25) -- so the
        // the WIRE count is first sends + repairs -- deterministic
        // either way, unlike a bare 745 on the wire.
        let repairs = server.repairs_sent();
        assert_eq!(
            server.data_sent(),
            frames as u64,
            "every piece first-sent exactly once"
        );
        assert_eq!(
            tape.first_sends() as usize,
            frames,
            "every piece sent exactly once on the wire"
        );
        assert_eq!(
            tape.count() as usize,
            frames + repairs,
            "the wire carried exactly the DATA datagrams: {} first sends + {} repairs \
             ({} release probes excluded)",
            frames,
            repairs,
            tape.probes()
        );
        assert!(
            tape.max() <= (frame + DATAGRAM_AND_FRAME_HEADERS) as u64,
            "every piece fits the path MTU: max datagram {}", tape.max()
        );
        // Byte conservation: every DATA datagram carries the fixed
        // 64-byte header set (36 datagram + 17 frame + the 11-byte
        // reply header) plus its piece's payload. The first sends
        // carry the reply body exactly once; each repair adds one
        // more header set and at most one full piece's payload. With
        // no repairs the two bounds collapse to the exact sum:
        // 745 x 64 + (UNIT_BYTES - 11).
        let first_send_bytes = frames * DATAGRAM_AND_FRAME_HEADERS + (UNIT_BYTES - 11);
        let wired = tape.sum() as usize;
        assert!(
            wired >= first_send_bytes,
            "the first sends alone carry the header sets and the body: {wired} < {first_send_bytes}"
        );
        assert!(
            wired <= first_send_bytes + repairs * (DATAGRAM_AND_FRAME_HEADERS + frame),
            "each repair adds at most one header set plus one full piece: {wired} > {} \
             for {repairs} repairs",
            first_send_bytes + repairs * (DATAGRAM_AND_FRAME_HEADERS + frame)
        );
    }
}

/// R1 step 4 (e) (REVIEW.md R1 step 4, decision D6): the GRANT
/// piggyback frees the frames the steps it carries cover. During the
/// no-loss 745-piece reply the client sends the delivery-driven
/// GRANT (protocol.md, sections 8.3 and 8.5: a re-grant doubles as
/// the acknowledgement of everything that arrived -- the released
/// frontier covers the whole unit, every piece of which lies fully
/// inside steps the client holds), and the server frees every piece
/// of the unit: the pool in use drops by the whole unit's retained
/// gather charge -- every piece's REAL datagram length, R1 step 4 (f)
/// -- to zero, and nothing re-sends (`repairs_sent() == 0`; no
/// REPORT was needed). Ten loops.
#[test]
fn the_grant_frees_the_frames_its_steps_cover_at_mtu_1500() {
    let frame = frame_size_for(1500);
    let frames = (UNIT_BYTES - 11).div_ceil(frame);
    assert_eq!(frames, 745, "the reply is 745 frames at MTU 1500");
    for _ in 0..10 {
        let (mut client, mut server, _tape) = unit_reply_rig();
        let reply_body = pattern(UNIT_BYTES - 11);
        server.add_handler(Box::new(FixedReply {
            body: Arc::new(reply_body.clone()),
        }));
        let rid = client
            .submit_stream(0x21, 0, 0, &pattern(1024), 60_000, now_ms())
            .expect("submit");
        let (got, samples) = drive_full_unit_reply(&mut client, &mut server, rid);
        assert_eq!(got, reply_body, "reassembled byte for byte");
        assert_eq!(
            server.grants_received(),
            2,
            "the initial window grant and the delivery-driven release grant"
        );
        assert_eq!(server.repairs_sent(), 0, "a grant frees; nothing re-sends");
        assert_eq!(
            server.reports_received(),
            0,
            "no REPORT was needed: the grant carried the arrival"
        );
        // What the pool holds at an ARBITRARY poll instant is not a
        // deterministic observable: while the unit streams, a piece
        // is either still queued in the TX outbox -- holding one
        // small header slot (SLOT_BYTES_HDR = 256, R26), released at
        // the flush -- or already sent -- holding only its RETENTION,
        // the real datagram length (R1 step 4 (f)): 64 bytes of
        // header set + payload. Each of the 745 pieces contributes
        // either its header slot or its retention, so
        //     floor    745 x 256 = 190,720 -- the all-queued start
        //              (header slots are smaller than any piece's
        //              retention),
        //     ceiling  744 x (64 + 1,408) + (64 + 1,013) = 1,096,245
        //              -- the all-sent end (every full piece retains
        //              64 + 1,408, the tail piece 64 + 1,013; never
        //              more than one retention per piece, and no
        //              slot on top of retention).
        let fulls = frames - 1;
        let tail = (UNIT_BYTES - 11) - fulls * frame;
        let retention =
            fulls * (DATAGRAM_AND_FRAME_HEADERS + frame) + (DATAGRAM_AND_FRAME_HEADERS + tail);
        assert_eq!(
            retention, 1_096_245,
            "the all-sent retention: 744 x (64 + 1,408) + (64 + 1,013)"
        );
        let floor = frames * SLOT_BYTES_HDR;
        let ceiling = retention;
        let mut violation: Option<String> = None;
        let mut pre_grant_max = 0usize;
        for (idx, &(grants, pool)) in samples.iter().enumerate() {
            if grants == 0 {
                // Before the initial grant is even processed nothing
                // has been queued: the sample may predate the whole
                // exchange.
                if pool != 0 {
                    violation = Some(format!(
                        "sample {idx}: grants={grants} pool={pool}, queued before any grant"
                    ));
                    break;
                }
            } else if grants < 2 {
                if pool < floor || pool > ceiling {
                    violation = Some(format!(
                        "sample {idx}: grants={grants} pool={pool} outside [{floor}, {ceiling}]"
                    ));
                    break;
                }
                pre_grant_max = pre_grant_max.max(pool);
            } else if pool != 0 {
                violation = Some(format!(
                    "sample {idx}: grants={grants} pool={pool}, the grant had not freed"
                ));
                break;
            }
        }
        assert!(
            violation.is_none(),
            "the pool trace broke its invariant bounds: {violation:?} \
             (pre-grant max {pre_grant_max} over {} samples; trace tail {:?})",
            samples.len(),
            samples.iter().rev().take(40).rev().collect::<Vec<_>>()
        );
        assert_eq!(
            samples.last().copied(),
            Some((2, 0)),
            "the trace ends settled: the release grant processed, the pool drained to 0"
        );
        assert_eq!(server.bulk_frames_outstanding(), 0, "no frame is still held");
    }
}

/// Echoes the request body and counts its invocations: the
/// lost-fragment repair test needs the handler to have run EXACTLY
/// once -- a request that arrives again after it completed must be
/// served from the dedup table, never re-run (protocol.md, section
/// 6).
struct OnceEcho {
    segment_lens: Arc<Mutex<Vec<usize>>>,
    runs: Arc<AtomicU64>,
}

impl RpcHandler for OnceEcho {
    fn name(&self) -> &'static str {
        "echo-once"
    }
    fn tag(&self) -> u8 {
        0x21
    }
    fn wants_segments(&self) -> bool {
        true
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        self.runs.fetch_add(1, Ordering::Relaxed);
        let body: Vec<u8> = match req.segments {
            Some(segs) => {
                *self.segment_lens.lock().unwrap() = segs.iter().map(|s| s.len()).collect();
                segs.concat()
            }
            None => {
                *self.segment_lens.lock().unwrap() = vec![req.payload.len()];
                req.payload.to_vec()
            }
        };
        HandlerOutcome::Reply(Reply::ok(body))
    }
}

/// Shared state for `DropRxOne`: the armed one-shot drop rule, the
/// wire record of what the bearer yielded, and the ASM_REPORT count
/// the session handed over. The rule: among the datagrams yielded
/// while armed, count those of EXACTLY `arm_len` bytes (a full
/// request continuation at MTU 1500 is 1416 userspace bytes; the
/// FIRST fragment and the tail carry other sizes, control frames
/// are far smaller) and swallow the `arm_nth`-th of them, exactly
/// once; arm_len 0 disarms. `rx_data` records the lengths of the
/// DATA datagrams received, in arrival order -- the wire log the
/// step arithmetic is checked against.
#[derive(Default)]
struct DropRxState {
    rx_data: Mutex<Vec<usize>>,
    arm_len: AtomicU64,
    arm_seen: AtomicU64,
    arm_nth: AtomicU64,
    dropped: AtomicU64,
    asm_reports: AtomicU64,
}

impl DropRxState {
    fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    fn asm_reports(&self) -> u64 {
        self.asm_reports.load(Ordering::Relaxed)
    }
}

/// A bearer wrapper around the SERVER's bearer that drops ONE chosen
/// received datagram (deterministically, by size + ordinal) and
/// records the DATA datagrams it yields. Everything else passes;
/// every method is forwarded (no trait defaults: a default would
/// silently turn the ring bearer into a copying one -- see
/// support/lossy.rs).
struct DropRxOne<B: Bearer> {
    inner: B,
    st: Arc<DropRxState>,
}

impl<B: Bearer> DropRxOne<B> {
    /// Count one yielded datagram; true (and counted) when it is the
    /// armed one.
    fn drop_rx(&mut self, bytes: &[u8]) -> bool {
        let len = self.st.arm_len.load(Ordering::Relaxed);
        if len == 0 || bytes.len() as u64 != len {
            return false;
        }
        let n = self.st.arm_seen.fetch_add(1, Ordering::Relaxed) + 1;
        if n == self.st.arm_nth.load(Ordering::Relaxed) {
            self.st.dropped.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    fn record_rx(&self, bytes: &[u8]) {
        if bytes.len() > 5 && bytes[5] == FRAME_TYPE_DATA {
            self.st.rx_data.lock().unwrap().push(bytes.len());
        }
    }

    fn record_tx(&self, bytes: &[u8]) {
        if bytes.len() > 5 && bytes[5] == FRAME_TYPE_ASM_REPORT {
            self.st.asm_reports.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl<B: Bearer> Bearer for DropRxOne<B> {
    type Peer = B::Peer;

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize> {
        self.record_tx(bytes);
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> {
        for (_, bytes) in batch {
            self.record_tx(bytes);
        }
        self.inner.send_batch(batch)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> std::io::Result<usize> {
        self.record_tx(header);
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        for (header, _) in items {
            self.record_tx(header);
        }
        self.inner.send_gathers(peer, items)
    }

    fn submit_tx(&mut self) -> std::io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>> {
        let Some((n, peer)) = self.inner.poll_recv(buf)? else {
            return Ok(None);
        };
        if self.drop_rx(&buf[..n]) {
            return Ok(None);
        }
        self.record_rx(&buf[..n]);
        Ok(Some((n, peer)))
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> std::io::Result<Option<(OwnedRecv, Self::Peer)>> {
        let Some((h, peer)) = self.inner.poll_recv_owned()? else {
            return Ok(None);
        };
        let bytes = h.as_slice();
        if self.drop_rx(bytes) {
            // The swallowed handle's slot must go back: a dropped
            // OwnedRecv whose slot is not returned frees it
            // userspace-side only, and with slots leaked that way the
            // kernel ring has no buffer left (the deaf ring -- see
            // support/lossy.rs).
            self.inner.recycle_owned(h);
            return Ok(None);
        }
        self.record_rx(bytes);
        Ok(Some((h, peer)))
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
    }

    fn max_packet(&self) -> usize {
        self.inner.max_packet()
    }

    fn path_mtu(&self) -> u32 {
        self.inner.path_mtu()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }

    fn gso_stats(&self) -> (usize, usize, usize, usize) {
        self.inner.gso_stats()
    }

    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        self.inner.tx_failed()
    }

    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        self.inner.ring_buffers()
    }

    fn rx_errors(&self) -> (u64, i32) {
        self.inner.rx_errors()
    }

    fn rearm_failures(&self) -> (u64, i32) {
        self.inner.rearm_failures()
    }

    fn recycle_lock_missed(&self) -> u64 {
        self.inner.recycle_lock_missed()
    }

    fn take_mismatch(&self) -> u64 {
        self.inner.take_mismatch()
    }

    fn slot_rejections(&self) -> (u64, u64, u64) {
        self.inner.slot_rejections()
    }

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        self.inner.shared_ring()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn reap_foreign(&mut self) -> std::io::Result<()> {
        self.inner.reap_foreign()
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

/// R1 step 4 (e) (REVIEW.md R1 step 4, decision D6): a lost request
/// fragment at MTU 1500 repairs only its step. The wrapper bearer
/// around the SERVER's bearer swallows exactly one chosen request
/// continuation -- fragment 20 of the 64 KiB request, the 20th
/// 1416-byte datagram it yields, which sits fully inside step 1
/// ([16 KiB, 32 KiB) of the request) -- and passes everything else.
/// The client's retransmit first probes step 0 (the one-step probe:
/// the server answers the duplicate FIRST fragment with the
/// assembly's coverage bitmap, protocol.md, section 8.5), and the
/// bitmap-driven retransmit re-sends ONLY the missing 16 KiB step's
/// fragments: the wire carries the 48 first-pass fragments that got
/// through, then 13 probe datagrams (step 0's range [0, 16 KiB)),
/// then 13 repair datagrams (step 1's range [16 KiB, 32 KiB)) -- not
/// the whole request again. Exactly one ASM_REPORT answered the
/// probe, and the handler ran exactly once on a byte-exact payload.
/// Ten loops.
#[test]
fn a_lost_request_fragment_at_mtu_1500_repairs_only_its_step() {
    // The request fragment payload size at MTU 1500: the path MTU
    // less the IP/UDP headers (28) and the first fragment's full
    // header set (36 datagram + 17 frame + the 64-byte request
    // header) -- here the MTU bound, tighter than the negotiated
    // 1408 frame (protocol.md, section 8.2). The datagram sizes
    // follow: the FIRST fragment carries the request header in place
    // of the later fragments' 8-byte request-id prefix; the tail
    // fragment of a range is cut at its end.
    let frag = 1500 - IPV4_UDP - (36 + 17 + 64);
    assert_eq!(frag, 1355);
    let first_datagram = 36 + 17 + 64 + frag;
    let continuation = 36 + 17 + 8 + frag;
    let step_tail = 36 + 17 + 8 + (REPAIR_STEP_BYTES - 12 * frag);
    assert_eq!(first_datagram, 1472);
    assert_eq!(continuation, 1416);
    assert_eq!(step_tail, 185);
    // The body is 49 fragments: 48 x 1355 + 556.
    let body_len: usize = 64 * 1024;
    assert_eq!(body_len.div_ceil(frag), 49);

    // What the server's bearer must have yielded, in order: the
    // first pass -- 49 fragments, fragment 20 swallowed -- then the
    // repair traffic: whole-step re-send groups of exactly 13
    // datagrams each, step 0's probe answer [the FIRST fragment
    // again, 11 full continuations, the 124-byte range tail] and
    // step 1's bitmap repair [12 full continuations and the range
    // tail]. Under load the probe's PTO re-fires and whole EXTRA
    // groups append; the first pass and the group shapes are what
    // stay deterministic.
    let mut first_pass: Vec<usize> = Vec::new();
    first_pass.push(first_datagram);
    first_pass.extend(std::iter::repeat_n(continuation, 19));
    first_pass.extend(std::iter::repeat_n(continuation, 27));
    first_pass.push(36 + 17 + 8 + (body_len - 48 * frag));
    assert_eq!(first_pass.len(), 48);

    for _ in 0..10 {
        let (client_bearer, server_bearer, _client_addr, server_addr) = support::io_pair();
        let st = Arc::new(DropRxState::default());
        let server_bearer = DropRxOne {
            inner: server_bearer,
            st: Arc::clone(&st),
        };
        let budget = || Budget::new(256, 65536);
        let mut server: Session<DropRxOne<BatchIoUring>> =
            Session::server(server_bearer, budget());
        let mut client = Session::client(client_bearer, budget(), server_addr);
        client.set_path_mtu(1500);
        support::drive_handshake(&mut client, &mut server);
        let segment_lens = Arc::new(Mutex::new(Vec::new()));
        let runs = Arc::new(AtomicU64::new(0));
        server.add_handler(Box::new(OnceEcho {
            segment_lens: Arc::clone(&segment_lens),
            runs: Arc::clone(&runs),
        }));

        // Arm BEFORE the submit: swallow fragment 20, deterministically.
        st.arm_len.store(continuation as u64, Ordering::Relaxed);
        st.arm_nth.store(20, Ordering::Relaxed);

        let body = pattern(body_len);
        let rid = client
            .submit_stream(0x21, 0, 0, &body, 60_000, now_ms())
            .expect("submit");
        let mut got = Vec::new();
        let mut completions = 0u32;
        let started = Instant::now();
        loop {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk {
                        request_id,
                        reply,
                        ..
                    } if request_id == rid => match reply {
                        Reply::Ok { body } | Reply::Chunk { body } => got.extend_from_slice(&body),
                        other => panic!("reply piece is an error: {other:?}"),
                    },
                    Event::Completed {
                        request_id,
                        reply,
                    } if request_id == rid => match reply {
                        Reply::Ok { body } => got.extend_from_slice(&body),
                        other => panic!("reply is an error: {other:?}"),
                    },
                    Event::StreamCompleted { .. } => {
                        completions += 1;
                    }
                    other => panic!("unexpected event for the exchange: {other:?}"),
                }
            }
            if completions == 1 && server.pool_in_use_bytes() == 0 {
                // Settle condition, not a quiescence window: the echo
                // reply's release has been processed -- the pool holds
                // neither bulk slots nor retentions -- so the exchange
                // is retired, observed as a condition under a
                // generous 10 s deadline (the counters are in the
                // panic below). At the completion instant the pool
                // still holds the pieces' retentions (the delivery
                // grant is in flight), so 0 here is strictly after.
                // This rig's grant count is not the test's subject
                // and is not pinned.
                assert_eq!(completions, 1, "the stream completed exactly once");
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the exchange did not settle in 10 s: completions={completions}, rx_data={}, dropped={}, \
                 asm_reports={}, grants={}, pool_in_use={}, repairs_sent={}, assembly={:?}",
                st.rx_data.lock().unwrap().len(),
                st.dropped(),
                st.asm_reports(),
                server.grants_received(),
                server.pool_in_use_bytes(),
                server.repairs_sent(),
                server.request_assembly_states(),
            );
            std::thread::sleep(Duration::from_micros(200));
        }

        // The repair filled the assembly: the handler ran exactly
        // once, on the whole payload, in fragments within the frame.
        assert_eq!(
            runs.load(Ordering::Relaxed),
            1,
            "the handler ran exactly once"
        );
        let lens = segment_lens.lock().unwrap().clone();
        assert!(!lens.is_empty());
        for (i, len) in lens.iter().enumerate() {
            assert!(
                *len <= 1408,
                "request fragment {i} is {len} bytes, over the negotiated 1408"
            );
        }
        assert_eq!(
            lens.iter().sum::<usize>(),
            body_len,
            "the handler saw every byte"
        );
        assert_eq!(got, body, "the reply reassembled byte for byte");
        // Exactly one datagram was swallowed, nothing mis-decoded.
        assert_eq!(st.dropped(), 1, "exactly one fragment was dropped");
        // The loss must have been REPORTed for the request to
        // complete: at least one ASM_REPORT. Under load the probe's
        // PTO can re-fire before an answer lands, so the COUNT rides
        // the interleave -- only the floor is deterministic.
        assert!(
            st.asm_reports() >= 1,
            "the lost fragment was probed: asm_reports={}",
            st.asm_reports()
        );
        assert_eq!(client.malformed(), 0, "the ASM_REPORT decoded");
        assert_eq!(server.malformed(), 0, "nothing mis-decoded at the server");
        // The echo reply is 47 frames at the negotiated 1408
        // (65,536 = 46 x 1,408 + a 768-byte tail): every piece
        // FIRST-sent exactly once, re-sends never counted. A reply
        // head unacknowledged past a PTO under load is legitimately
        // step-re-sent (repairs_sent), so the server's silence is not
        // what is pinned here -- the first-send count is.
        let reply_pieces = body_len.div_ceil(frame_size_for(1500));
        assert_eq!(
            server.data_sent(),
            reply_pieces as u64,
            "every reply piece first-sent exactly once ({reply_pieces})"
        );
        // The wire carried the deterministic exchange: the first
        // pass in order (fragment 20 swallowed), then whole-step
        // re-send groups -- each exactly one 16 KiB step's 13
        // datagrams, step 0's [first + 11 continuations + range
        // tail] or step 1's [12 continuations + range tail]. Extra
        // probe/re-send rounds under load append MORE whole groups;
        // they never re-shape the exchange (a whole unit would be 48
        // datagrams, never observed).
        let rx = st.rx_data.lock().unwrap().clone();
        assert!(
            rx.len() >= first_pass.len() + 26,
            "the probe and the repair both re-sent a step: {} datagrams on the wire",
            rx.len()
        );
        assert_eq!(
            &rx[..first_pass.len()],
            first_pass.as_slice(),
            "the wire carried the first pass in order, one fragment swallowed"
        );
        let tail_wire = &rx[first_pass.len()..];
        assert_eq!(
            tail_wire.len() % 13,
            0,
            "every re-send group is exactly one step's 13 datagrams: {} datagrams",
            tail_wire.len()
        );
        let (mut step0_groups, mut step1_groups) = (0usize, 0usize);
        for group in tail_wire.as_chunks::<13>().0 {
            if group[0] == first_datagram {
                assert!(
                    group[1..12].iter().all(|&l| l == continuation)
                        && group[12] == step_tail,
                    "step 0's re-send is [first + 11 continuations + range tail]: {group:?}"
                );
                step0_groups += 1;
            } else {
                assert!(
                    group[0..12].iter().all(|&l| l == continuation)
                        && group[12] == step_tail,
                    "step 1's re-send is [12 continuations + range tail]: {group:?}"
                );
                step1_groups += 1;
            }
        }
        assert!(
            step0_groups >= 1,
            "the head probe was answered by a whole step 0"
        );
        assert!(
            step1_groups >= 1,
            "the lost fragment's step was repaired by a whole step 1"
        );
    }
}
