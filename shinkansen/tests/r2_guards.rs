//! Guards for the r2 wedge fix (REVIEW.md R2): one focused test per
//! rule, real-clock `poll(now_ms())` driven, deterministic by
//! construction (no loss injector -- the raw socket delivers exactly
//! the datagrams the test chooses to send, and conditions are waited
//! for, never sampled at fixed instants).
//!
//! - G1 (C1): an assembly that expires BEFORE the request's deadline
//!   records no fatal reply -- a re-sent fragment afterwards executes
//!   (handler called exactly once) and answers OK; one that expires
//!   AFTER the deadline still records the fatal reply.
//! - G2 (C2): a probe for an expired assembly gets an ASM_REPORT
//!   within one poll round.
//! - G3 (C3): one lost fragment at in-flight 1 is recovered in ONE
//!   PTO fire + one round trip, and the PTO backoff is reset by the
//!   report.
//! - G4 (C4): a client TimedOut produces a release grant.
//! - G8 (C9): a swallowed FIRST fragment gets a bitmap with bit 0
//!   clear; the request still executes exactly once and answers OK.
//! - G10 (C10): a lossy repair -- the missing fragment's re-send
//!   swallowed three times in a row -- still executes exactly once,
//!   answers OK, and never lets the server's assembly expire
//!   between the attempts.
//! - G12 (REVIEW.md R3, R16): the dedup base never passes a seq
//!   whose assembly silence-expired while the client was still
//!   repairing it -- another completion's window walk parks at the
//!   repairing head, the repair lands, executes exactly once, and
//!   the parked successor drains in order behind it.
//! - G13 (REVIEW.md R3, R16): a repairing request that never
//!   completes is fatal-converted no later than its deadline +
//!   grace (or REPAIR_AGE_BOUND_MS when no deadline is on
//!   record), and the parked window drains behind it -- the
//!   window cannot be blocked forever.
//! - G14 (REVIEW.md R16): a streamed outbox whose request deadline
//!   has passed retires at deadline + OUTBOX_DEADLINE_GRACE_MS (a
//!   new request is accepted, not refused CODE_RESOURCE_EXHAUSTED);
//!   one ms before the bound the outbox is untouched.
//! - G15 (REVIEW.md R25): a repeated repair REPORT for a reply stream
//!   whose missing-step bitmap never changes cannot make the server
//!   re-send the step forever: a slow client (50-200 ms poll gaps,
//!   virtual clock) reporting until a 1 MiB reply with one lost
//!   fragment completes draws at most 13 x 3 repair datagrams (the
//!   first re-send, one repeat, one confirmation), byte for byte.
//! - G16 (REVIEW.md R25): repeated UNCHANGED ASM_REPORTs for a
//!   request -- the same partial coverage answered every poll -- draw
//!   at most 13 x 3 re-sent datagrams from the client (the first
//!   re-send, one repeat, one confirmation): the request side of the
//!   same ladder.
//! - G18 (REVIEW.md R3): a re-send below the window base and INSIDE
//!   its deadline is never answered CODE_ID_EXPIRED -- a held entry
//!   replays the stored reply; no entry, idempotent, re-runs and
//!   answers OK; no entry, non-idempotent, is refused
//!   CODE_REPAIR_UNAVAILABLE (not recorded); past the deadline
//!   CODE_ID_EXPIRED stays, whatever the table still holds.
//! - G19 (REVIEW.md R3): a non-idempotent request re-sent after its
//!   entry was budget-evicted (the per-peer entry cap or byte cap,
//!   driven small through `Limits`) executes exactly once -- the
//!   unretained refusal, never a re-run; the newest entries replay.
//! - G20 (REVIEW.md R3): retention evicts at the deadline bound and
//!   at each per-peer budget, oldest first, never before its bound
//!   (every eviction's instant is pinned through the wire).
//! - G21 (REVIEW.md R15, R2): a SMALL request whose single datagram
//!   is swallowed on a silent flow -- nothing else in flight, the
//!   ACK frontier cannot move, so the packet threshold never fires --
//!   is re-sent by time alone (the session's PTO): zero re-sends
//!   before the interval, one re-send plus one RESEND chase per PTO
//!   fire, three re-sends held and the fourth lands, the handler
//!   runs and the answer arrives exactly once.

mod support;

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::{BatchIoUring, Bearer, OwnedRecv, RecycleQueue};
use shinkansen::client::session::Session;
use shinkansen::rpc::codec::{decode_body, encode_frame};
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler, CODE_ID_EXPIRED, CODE_REPAIR_UNAVAILABLE, STATUS_ERROR, STATUS_OK};
use shinkansen::rpc::wire::{build_datagram, decode_datagram};
use shinkansen::rpc::frame::{FRAME_TYPE_ASM_REPORT, FRAME_TYPE_DATA, FRAME_TYPE_GRANT, FRAME_TYPE_HELLO_ACK, FRAME_TYPE_RESEND};
use shinkansen::rpc::{Frame, RequestHeader, REQUEST_HEADER_LEN};
use shinkansen::transport::Budget;
use shinkansen::config::{ASSEMBLY_EXPIRY_GRACE_MS, Limits, OUTBOX_DEADLINE_GRACE_MS, REPAIR_AGE_BOUND_MS, UNIT_BYTES};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Counts handler invocations, answers a small OK reply.
struct CountingHandler {
    calls: Arc<AtomicUsize>,
}

impl RpcHandler for CountingHandler {
    fn name(&self) -> &'static str {
        "counted"
    }
    fn tag(&self) -> u8 {
        0x30
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        HandlerOutcome::Reply(Reply::ok(b"done".to_vec()))
    }
}

fn server_with_counter() -> (Session<BatchIoUring>, SocketAddr, Arc<AtomicUsize>) {
    let bearer =
        support::bind_uring("bearer bind", "127.0.0.1:0".parse().unwrap(), 65536);
    server_with_counter_bearer(bearer)
}

/// Answers with a 96 KiB OK reply (two pieces at the loopback frame):
/// the reply shape the R2 wedge's chunk handler has -- too large for
/// one datagram, so the synchronous-Reply arm routes it through
/// `complete_stream` and it owns a real outbox.
struct BigReplyHandler {
    calls: Arc<AtomicUsize>,
}

impl RpcHandler for BigReplyHandler {
    fn name(&self) -> &'static str {
        "bigreply"
    }
    fn tag(&self) -> u8 {
        0x31
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; 96 * 1024]))
    }
}

/// The same server over a caller-supplied bearer (tests that need
/// both ends' bearers in hand, e.g. G3's paired bind).
fn server_with_counter_bearer(
    bearer: BatchIoUring,
) -> (Session<BatchIoUring>, SocketAddr, Arc<AtomicUsize>) {
    let addr = bearer.local_addr();
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    let calls = Arc::new(AtomicUsize::new(0));
    server.add_handler(Box::new(CountingHandler {
        calls: calls.clone(),
    }));
    (server, addr, calls)
}

/// Answers with a streamed reply of SIXTEEN whole-unit messages
/// (16 x 1 MiB): far more than a client's socket buffer holds
/// (`SOCKET_BUFFER_BYTES`, 4 MiB), so a polled client can never
/// complete the stream -- G14's dead client must stay dead no matter
/// when it is polled. Exactly the unit size per message: one byte
/// more would be refused CODE_TOO_LARGE.
struct ThreeUnitReplyHandler {
    calls: Arc<AtomicUsize>,
}

impl RpcHandler for ThreeUnitReplyHandler {
    fn name(&self) -> &'static str {
        "threeunit"
    }
    fn tag(&self) -> u8 {
        0x32
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        HandlerOutcome::Stream(
            (0..16u8)
                .map(|i| Reply::chunk(vec![0xCDu8.wrapping_add(i); 1 << 20]))
                .collect(),
        )
    }
}

/// A fragment datagram of a streamed (fragmented) request: FIRST
/// without LAST (flag 0x01; LAST is 0x02, wire.rs), carrying the
/// request header plus the first `body_len` body bytes of a request
/// whose total body is `total` bytes.
fn raw_first_fragment(
    packet_number: u64,
    request_id: u64,
    deadline_ms: u64,
    total: usize,
    body_len: usize,
) -> Vec<u8> {
    let header = RequestHeader::new(0x30, 0, 0, request_id, deadline_ms, total as u32, [0u8; 16]);
    let mut message = Vec::with_capacity(REQUEST_HEADER_LEN + body_len);
    header.encode(&mut message);
    message.extend_from_slice(&vec![0xA5u8; body_len]);
    let mut body = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x01, // FIRST, no LAST: opens an assembly
        },
        &message,
        &mut body,
    );
    build_datagram(FRAME_TYPE_DATA, 1, packet_number, &body)
}

/// A small complete request (FIRST|LAST, flag 0x03) with the given
/// id: what a client's re-send of a dead request looks like after
/// reassembly on the wire's other end.
fn raw_small_request(packet_number: u64, request_id: u64, deadline_ms: u64) -> Vec<u8> {
    let header = RequestHeader::new(0x30, 0, 0, request_id, deadline_ms, 8, [0u8; 16]);
    let mut message = Vec::with_capacity(REQUEST_HEADER_LEN + 8);
    header.encode(&mut message);
    message.extend_from_slice(b"resend!!");
    let mut body = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x03, // FIRST | LAST
        },
        &message,
        &mut body,
    );
    build_datagram(FRAME_TYPE_DATA, 1, packet_number, &body)
}

/// One reply datagram from the raw socket: (status, code,
/// request_id) of the first DATA reply received (control frames
/// like the N24 LIMIT are skipped). None when no reply arrived this
/// round.
fn drain_reply(raw: &mut BatchIoUring) -> Option<(u8, u16, u64)> {
    drain_raw(raw).map(|(kind, r)| match kind {
        RawRx::Reply => r,
        _ => unreachable!("drain_reply only returns replies"),
    })
}

#[derive(Debug)]
enum RawRx {
    Reply,
    AsmReport,
}

/// The first interesting datagram from the raw socket: a reply's
/// (status, code, request_id) or an ASM_REPORT (its request id).
/// Control frames (ACK, LIMIT) are skipped.
fn drain_raw(raw: &mut BatchIoUring) -> Option<(RawRx, (u8, u16, u64))> {
    let mut buf = [0u8; 65536];
    while let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
        let Some((h, body)) = decode_datagram(&buf[..n]) else {
            continue;
        };
        if h.type_ != FRAME_TYPE_DATA && h.type_ != FRAME_TYPE_ASM_REPORT {
            continue; // ACK/LIMIT control, not a reply or report
        }
        let Some((frame, payload)) = decode_body(h.type_, body) else {
            continue;
        };
        match (h.type_, frame) {
            (FRAME_TYPE_DATA, Frame::Data { .. }) => {
                if payload.len() < 11 {
                    continue;
                }
                // Reply header: status(1) code(2) request_id(8).
                let status = payload[0];
                let code = u16::from_le_bytes([payload[1], payload[2]]);
                let request_id = u64::from_le_bytes(payload[3..11].try_into().unwrap());
                return Some((RawRx::Reply, (status, code, request_id)));
            }
            (FRAME_TYPE_ASM_REPORT, Frame::AsmReport { request_id, .. }) => {
                return Some((RawRx::AsmReport, (STATUS_OK, 0, request_id)));
            }
            _ => {}
        }
    }
    None
}

/// Poll until the condition holds or the wall cap runs out (real
/// clock; the condition is a counter, never an elapsed time).
fn wait_for(mut cond: impl FnMut() -> bool, cap: Duration, what: &str) {
    let start = Instant::now();
    while !cond() {
        assert!(
            start.elapsed() < cap,
            "{what}: condition did not hold within {cap:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// G1, first half (C1): an assembly that expires on the silence
/// clock BEFORE the request's deadline records no fatal reply. The
/// re-sent request afterwards is executed (handler called exactly
/// once overall) and answered OK.
#[test]
fn g1_expiry_before_deadline_records_no_fatal_reply() {
    let (mut server, addr, calls) = server_with_counter();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid = 0x1_0000_0000;

    // A 40_000-byte fragmented request, only the first 30_000 bytes
    // arrive, deadline 10 s out: the assembly can never complete,
    // and at 1 s of silence it expires while the (imaginary)
    // client's repair is still in flight.
    let start = now_ms();
    raw.send(&raw_first_fragment(1, rid, start + 10_000, 40_000, 30_000), &addr)
        .unwrap();
    let _ = server.poll(now_ms());
    assert_eq!(server.request_assemblies(), 1, "the assembly is open");
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    // Wait out ASSEMBLY_EXPIRY_GRACE_MS (1 s) of silence.
    wait_for(
        || {
            let _ = server.poll(now_ms());
            server.request_assemblies() == 0
        },
        Duration::from_secs(3),
        "G1a: the assembly never expired",
    );
    // The memory is freed, and NO fatal reply was recorded (C1):
    // the dedup table holds no stored reply for the id.
    assert_eq!(server.dedup_len(), 0, "no fatal reply recorded");

    // The re-send afterwards (same id, deadline still ahead) is a
    // live request again: executed exactly once, answered OK.
    raw.send(&raw_small_request(2, rid, now_ms() + 10_000), &addr)
        .unwrap();
    let _ = server.poll(now_ms());
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "G1a: the re-sent request must execute exactly once"
    );
    let reply = drain_reply(&mut raw);
    assert_eq!(
        reply,
        Some((STATUS_OK, 0, rid)),
        "G1a: the re-sent request must be answered OK, got {reply:?}"
    );
}

/// G1, second half (C1, existing behaviour kept): an assembly that
/// expires AFTER the request's deadline still records the fatal
/// reply -- a later request with the same id is refused with
/// CODE_ID_EXPIRED and the handler never runs.
#[test]
fn g1_expiry_after_deadline_still_records_the_fatal_reply() {
    let (mut server, addr, calls) = server_with_counter();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid = 0x1_0000_0000;

    // Deadline 80 ms out: deadline + 1 s grace passes before the
    // 1 s silence clock, so the expiry records the fatal.
    let start = now_ms();
    raw.send(&raw_first_fragment(1, rid, start + 80, 40_000, 30_000), &addr)
        .unwrap();
    let _ = server.poll(now_ms());
    assert_eq!(server.request_assemblies(), 1, "the assembly is open");

    wait_for(
        || {
            let _ = server.poll(now_ms());
            server.request_assemblies() == 0
        },
        Duration::from_secs(3),
        "G1b: the assembly never expired",
    );
    assert_eq!(
        server.dedup_len(),
        1,
        "G1b: the fatal reply must be recorded"
    );

    // The same id afterwards is dead: refused with CODE_ID_EXPIRED,
    // the handler does not run again.
    raw.send(&raw_small_request(2, rid, now_ms() + 10_000), &addr)
        .unwrap();
    let _ = server.poll(now_ms());
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "G1b: the expired id must not re-run the handler"
    );
    let reply = drain_reply(&mut raw);
    assert_eq!(
        reply,
        Some((STATUS_ERROR, CODE_ID_EXPIRED, rid)),
        "G1b: the expired id must be answered CODE_ID_EXPIRED, got {reply:?}"
    );
}

/// G2 (C2): a probe for an EXPIRED assembly gets an ASM_REPORT
/// within one poll round. The probe is an ordinary first fragment
/// of a request id the dedup table already holds (C1 admitted it at
/// expiry): its fresh assembly answers the coverage bitmap at once
/// instead of silence (the fresh branch never reported anything
/// before, so the client's exact re-send waited out its next PTO).
#[test]
fn g2_probe_for_an_expired_assembly_gets_an_asm_report_within_one_round() {
    let (mut server, addr, calls) = server_with_counter();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid = 0x1_0000_0000;

    // The assembly expires while the deadline is far ahead (C1's
    // no-fatal branch admits the id).
    let start = now_ms();
    raw.send(
        &raw_first_fragment(1, rid, start + 10_000, 40_000, 30_000),
        &addr,
    )
    .unwrap();
    let _ = server.poll(now_ms());
    wait_for(
        || {
            let _ = server.poll(now_ms());
            server.request_assemblies() == 0
        },
        Duration::from_secs(3),
        "G2: the assembly never expired",
    );

    // The probe: a duplicate first fragment of the same id, ONE
    // poll round later the bitmap must be on the wire.
    raw.send(
        &raw_first_fragment(2, rid, now_ms() + 10_000, 40_000, 30_000),
        &addr,
    )
    .unwrap();
    let _ = server.poll(now_ms());
    let rx = drain_raw(&mut raw);
    assert!(
        matches!(rx, Some((RawRx::AsmReport, (_, _, r))) if r == rid),
        "G2: the probe must be answered with an ASM_REPORT for the id \
         within one poll round, got {rx:?}"
    );
    // The bitmap covers the probe's own step: the handler must not
    // have run (the assembly is still incomplete).
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "G2: a probe fragment must not execute the handler"
    );
}

/// The frame-type byte of a datagram (the header's type field sits
/// at offset 5; the same read every r2 test uses).
fn type_byte(bytes: &[u8]) -> u8 {
    if bytes.len() > 5 {
        bytes[5]
    } else {
        0
    }
}

/// A bearer that drops exactly ONE chosen client TX datagram -- the
/// Nth DATA datagram (control frames never count) -- and records
/// every datagram's direction and frame type: the deterministic
/// single-loss injector G3 needs (no randomness, the drop is one
/// named datagram, the recorded log is the evidence the assertions
/// read).
struct RecordDrop<B: Bearer> {
    inner: B,
    /// Some(n): armed -- the n-th TX DATA datagram from now on is
    /// swallowed (counted, reported as sent, never handed to the
    /// inner bearer). None: everything passes. DATA-only counting
    /// keeps the drop pinned to the request's fragments whatever
    /// control datagrams (a handshake retry, an ACK) interleave.
    arm_data_nth: Option<usize>,
    data_seen: usize,
    /// Some(n): armed -- the n-th TX GRANT datagram from now on is
    /// swallowed (counted, reported as sent, never handed to the
    /// inner bearer). GRANT-only counting pins the drop to the
    /// stream's grant frames whatever else interleaves.
    arm_grant_nth: Option<usize>,
    grant_seen: usize,
    rx_seen: usize,
    dropped: usize,
    log: std::sync::Mutex<Vec<(bool, u8)>>,
    /// The coverage bitmap of every ASM_REPORT received (G8 reads
    /// the first one: it must leave bit 0 clear).
    reports: std::sync::Mutex<Vec<u64>>,
    /// Some((offset, n)): armed -- the next n TX DATA CONTINUATION
    /// datagrams whose body offset matches are swallowed (the
    /// deterministic lossy-repair injector G10 needs: a fragment
    /// re-send carries `[rid][chunk]` at the fragment's offset; the
    /// FIRST flag bit distinguishes it from a first fragment).
    arm_cont_offset: Option<(u32, usize)>,
    /// How many continuation datagrams the arm has swallowed.
    cont_dropped: usize,
    /// Some(rid): armed -- EVERY TX GRANT naming this request id is
    /// swallowed (counted, reported as sent). The dead-client rule
    /// G14 needs: a client past its own deadline still emits the
    /// release GRANT (G4's behaviour) and possibly re-grants for
    /// whatever it delivered before dying, and batching can
    /// interleave them in any TX order -- an ordinal arm cannot
    /// tell them apart. The content rule drops them all, so the
    /// server never learns the request died and only the expiry
    /// sweep can free its outbox -- the field's shape exactly.
    arm_grants_of: Option<u64>,
    /// How many grants the `arm_grants_of` rule has swallowed.
    grants_of_dropped: usize,
}

impl<B: Bearer> RecordDrop<B> {
    fn record(&self, rx: bool, bytes: &[u8]) {
        let ty = type_byte(bytes);
        if rx && ty == FRAME_TYPE_ASM_REPORT {
            // G8 evidence: the bitmap every answered report carries.
            if let Some((_, body)) = decode_datagram(bytes) {
                if let Some((Frame::AsmReport { bitmap, .. }, _)) =
                    decode_body(FRAME_TYPE_ASM_REPORT, body)
                {
                    self.reports.lock().unwrap().push(bitmap);
                }
            }
        }
        self.log.lock().unwrap().push((rx, ty));
    }

    /// Count one TX datagram; true (and counted) when it is the
    /// armed DATA datagram to swallow.
    fn drop_tx(&mut self, bytes: &[u8]) -> bool {
        let ty = type_byte(bytes);
        if ty == FRAME_TYPE_DATA {
            self.data_seen += 1;
            if self.arm_data_nth == Some(self.data_seen) {
                self.dropped += 1;
                return true;
            }
            // The continuation-by-offset rule (G10): swallow the
            // re-send of one named missing fragment, a bounded
            // number of times. The DATA datagram body is the raw
            // 17-byte frame header (stream_id, message_seq, offset,
            // size, flags) -- no frame preamble -- then the payload.
            // A gather re-send probes the stamped header ONLY (a
            // 64-byte slice whose declared length it does not carry,
            // so decode_datagram cannot parse it): the stream frame
            // header sits at a fixed offset in the datagram and is
            // read directly there (G15's reply repairs leave as
            // gathers).
            if let Some((offset, left)) = self.arm_cont_offset {
                if left > 0 {
                    let (o, flags) = match decode_datagram(bytes) {
                        Some((_, body)) if body.len() >= 17 => (
                            u32::from_le_bytes([
                                body[8], body[9], body[10], body[11],
                            ]),
                            body[16],
                        ),
                        _ if bytes.len()
                            >= shinkansen::rpc::header::HEADER_LEN + 17 =>
                        {
                            let b = shinkansen::rpc::header::HEADER_LEN;
                            (
                                u32::from_le_bytes([
                                    bytes[b + 8],
                                    bytes[b + 9],
                                    bytes[b + 10],
                                    bytes[b + 11],
                                ]),
                                bytes[b + 16],
                            )
                        }
                        _ => (0, 1),
                    };
                    if flags & 1 == 0 && o == offset {
                        self.arm_cont_offset = Some((offset, left - 1));
                        self.cont_dropped += 1;
                        self.dropped += 1;
                        return true;
                    }
                }
            }
        }
        if ty == FRAME_TYPE_GRANT {
            self.grant_seen += 1;
            if self.arm_grant_nth == Some(self.grant_seen) {
                self.dropped += 1;
                return true;
            }
            // The dead-client content rule (G14): every GRANT naming
            // the armed request id is swallowed.
            if let Some(rid) = self.arm_grants_of {
                if let Some((_, body)) = decode_datagram(bytes) {
                    if let Some((Frame::Grant { request_id, .. }, _)) =
                        decode_body(FRAME_TYPE_GRANT, body)
                    {
                        if request_id == rid {
                            self.grants_of_dropped += 1;
                            self.dropped += 1;
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    fn tx_dropped(&self) -> usize {
        self.dropped
    }

    /// How many TX GRANTs the dead-client rule has swallowed.
    fn grants_of_dropped(&self) -> usize {
        self.grants_of_dropped
    }

    /// The recorded (rx?, frame type) pairs in wire order.
    fn frames(&self) -> Vec<(bool, u8)> {
        self.log.lock().unwrap().clone()
    }

    /// The bitmap of every ASM_REPORT received, in arrival order.
    fn reports(&self) -> Vec<u64> {
        self.reports.lock().unwrap().clone()
    }
}

impl<B: Bearer> Bearer for RecordDrop<B> {
    type Peer = B::Peer;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        self.record(false, bytes);
        if self.drop_tx(bytes) {
            return Ok(bytes.len());
        }
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        let mut kept = Vec::with_capacity(batch.len());
        let mut swallowed = 0usize;
        for (peer, bytes) in batch {
            self.record(false, bytes);
            if self.drop_tx(bytes) {
                swallowed += 1;
            } else {
                kept.push((peer.clone(), *bytes));
            }
        }
        if kept.is_empty() {
            return Ok(swallowed);
        }
        Ok(self.inner.send_batch(&kept)? + swallowed)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> io::Result<usize> {
        self.record(false, header);
        if self.drop_tx(header) {
            return Ok(1);
        }
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        let mut kept = Vec::with_capacity(items.len());
        let mut swallowed = 0usize;
        for (header, body) in items {
            self.record(false, header);
            if self.drop_tx(header) {
                swallowed += 1;
            } else {
                kept.push((*header, body.clone()));
            }
        }
        if kept.is_empty() {
            return Ok(swallowed);
        }
        Ok(self.inner.send_gathers(peer, &kept)? + swallowed)
    }

    fn submit_tx(&mut self) -> io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        let out = self.inner.poll_recv(buf)?;
        if let Some((n, _)) = &out {
            self.record(true, &buf[..*n]);
            self.rx_seen += 1;
        }
        Ok(out)
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> io::Result<Option<(OwnedRecv, Self::Peer)>> {
        let out = self.inner.poll_recv_owned()?;
        if let Some((h, _)) = &out {
            self.record(true, h.as_slice());
            self.rx_seen += 1;
        }
        Ok(out)
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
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

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

/// G3 (C3): one lost fragment at in-flight = 1 is recovered after
/// ONE PTO fire plus one round trip, with no second PTO fire
/// needed. The client submits a fragmented streamed request (two
/// datagrams at the loopback frame); exactly the SECOND datagram
/// (the continuation fragment) is dropped -- the first fragment
/// still opens a headed assembly, so the server can answer the
/// PTO probe with a coverage bitmap at once. The wire must then
/// show, in order: the probe fragment and exactly ONE RESEND at
/// the PTO fire, the server's ASM_REPORT, and a DATA re-send
/// derived from the bitmap (C3: the repair acts on the report
/// immediately instead of waiting for the next timer). After the
/// report no further RESEND may leave (a second PTO fire would
/// mean the report was ignored). Every assertion is a count or an
/// order in the recorded log -- never an elapsed time.
#[test]
fn g3_one_lost_fragment_recovers_after_one_pto_fire() {
    let client_bearer =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let (mut server, addr, calls) = server_with_counter_bearer(support::bind_uring(
        "server bind",
        "127.0.0.1:0".parse().unwrap(),
        65536,
    ));
    let mut client = Session::client(
        RecordDrop {
            inner: client_bearer,
            arm_data_nth: None,
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        addr,
    );
    support::drive_handshake(&mut client, &mut server);

    // A 96 KiB streamed request: two fragments at the loopback
    // frame (64 512). Submit sends fragment 0, fragment 1, then
    // the initial GRANT -- arming before the submit makes the
    // drop exactly the continuation fragment (the 2nd TX DATA
    // datagram).
    let payload = vec![0x5Au8; 96 * 1024];
    client.bearer_ref_mut().arm_data_nth = Some(2);
    let rid = client
        .submit_stream(0x30, 0, 0, &payload, 10_000, now_ms())
        .expect("G3: submit");
    // The arm stays set: the rule can only ever match the 2nd TX
    // DATA datagram, so nothing later is dropped; the assertion
    // below confirms the swallow happened (the submit's queued
    // datagrams flush on the next poll).

    // Drive both sides until the stream completes (generous cap;
    // the condition is the completion event, never a clock).
    let mut completed = 0usize;
    let mut delivered = 0usize;
    wait_for(
        || {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk { request_id, .. } => {
                        assert_eq!(request_id, rid, "G3: the only stream is ours");
                    }
                    Event::StreamCompleted { request_id, delivered: d } => {
                        assert_eq!(request_id, rid, "G3: the only stream is ours");
                        completed += 1;
                        delivered = d;
                    }
                    other => panic!("G3: unexpected event {other:?}"),
                }
            }
            completed > 0
        },
        Duration::from_secs(5),
        "G3: the stream never completed",
    );
    assert_eq!(completed, 1, "G3: the stream completes exactly once");
    assert_eq!(delivered, 1, "G3: the reply is one message");
    assert_eq!(calls.load(Ordering::Relaxed), 1, "G3: the handler ran exactly once");

    // The single loss: exactly one datagram was swallowed. The
    // wire before the PTO fire carries exactly three TX DATA
    // datagrams: fragment 0, the swallowed fragment 1, and the
    // PTO probe (the RESEND rides with the probe in the same
    // fire, after it).
    let dropped = client.bearer_ref().tx_dropped();
    let frames = client.bearer_ref().frames();
    assert_eq!(dropped, 1, "G3: exactly one datagram was dropped");
    let resend_pos = frames
        .iter()
        .position(|&(rx, t)| !rx && t == FRAME_TYPE_RESEND)
        .expect("G3: a RESEND left (the PTO fired)");
    assert_eq!(
        frames[..resend_pos]
            .iter()
            .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_DATA)
            .count(),
        3,
        "G3: fragments 0 and 1, then the probe, before the RESEND: {frames:?}"
    );
    // Exactly ONE PTO fire: one RESEND on the wire total, and the
    // session's counter agrees (one send_resend call).
    let resends = frames
        .iter()
        .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_RESEND)
        .count();
    assert_eq!(resends, 1, "G3: exactly one RESEND (one PTO fire): {frames:?}");
    assert_eq!(client.resends_sent(), 1, "G3: one PTO fire, session counter agrees");

    // The report came back after that fire, and the repair acted
    // on it at once: a DATA re-send follows the report with NO
    // second RESEND in between or after (C3 -- the old behaviour
    // waited out the next PTO here).
    let report_pos = frames
        .iter()
        .position(|&(rx, t)| rx && t == FRAME_TYPE_ASM_REPORT);
    let report_pos = report_pos.expect("G3: the server answered the probe with an ASM_REPORT");
    assert!(
        report_pos > resend_pos,
        "G3: the report answers the PTO probe: {frames:?}"
    );
    assert!(
        frames[report_pos + 1..]
            .iter()
            .any(|&(rx, t)| !rx && t == FRAME_TYPE_DATA),
        "G3: a DATA re-send leaves after the report (C3): {frames:?}"
    );
    assert!(
        !frames[report_pos..]
            .iter()
            .any(|&(rx, t)| !rx && t == FRAME_TYPE_RESEND),
        "G3: no second PTO fire after the report: {frames:?}"
    );
}

/// G5 (REVIEW.md R2): a stream whose final release GRANT is dropped is
/// released by the server after its probe round. The client answers
/// the probe's duplicate piece with the release GRANT it would have
/// sent; `stream_outboxes` returns to its prior value; the duplicate
/// re-send count is exactly 1 for the one lost grant.
#[test]
fn g5_a_lost_final_release_grant_is_re_solicited_by_the_server() {
    let client_bearer =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let server_bearer =
        support::bind_uring("server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let addr = server_bearer.local_addr();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut server = Session::server(server_bearer, Budget::new(256, 1 << 20));
    server.add_handler(Box::new(BigReplyHandler {
        calls: calls.clone(),
    }));
    let mut client = Session::client(
        RecordDrop {
            inner: client_bearer,
            arm_data_nth: None,
            arm_grant_nth: Some(2),
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        addr,
    );
    support::drive_handshake(&mut client, &mut server);

    // One streamed request (96 KiB: two fragments, so the server's
    // Stream arm owns it) whose reply is a single unit ("done"): the
    // client emits exactly two GRANT datagrams for it -- the initial
    // window grant and the final pure-release grant. The arm swallows
    // the second (the release): the server's outbox parks fully sent.
    let payload = vec![0x5Au8; 96 * 1024];
    let rid = client
        .submit_stream(0x31, 0, 0, &payload, 10_000, now_ms())
        .expect("G5: submit");

    // The stream completes on the client (its release grant never
    // reached the server).
    let mut completed = 0usize;
    wait_for(
        || {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk { request_id, .. } => {
                        assert_eq!(request_id, rid, "G5: the only stream is ours");
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        assert_eq!(request_id, rid, "G5: the only stream is ours");
                        completed += 1;
                    }
                    other => panic!("G5: unexpected event {other:?}"),
                }
            }
            completed > 0
        },
        Duration::from_secs(5),
        "G5: the stream never completed",
    );

    // The outbox parks (fully sent, released frontier below its last
    // unit).
    wait_for(
        || {
            let _ = server.poll(now_ms());
            server.stream_outboxes() == 1
        },
        Duration::from_secs(2),
        "G5: the outbox never parked",
    );

    // ... and the release probe recovers it: the server re-sends the
    // reply's first piece (a duplicate of delivered data), the client
    // answers with the release GRANT it would have sent, and the
    // outbox leaves. `stream_outboxes` returns to its prior value.
    wait_for(
        || {
            let _ = server.poll(now_ms());
            let _ = client.poll(now_ms());
            server.stream_outboxes() == 0
        },
        Duration::from_secs(5),
        "G5: the parked outbox was never released by a probe",
    );

    // Exactly ONE probe for the one lost grant, exactly one swallow,
    // and exactly three TX grants (initial + swallowed release + the
    // re-emitted release).
    assert_eq!(
        server.release_probes(),
        1,
        "G5: one lost grant, exactly one probe"
    );
    assert_eq!(
        client.bearer_ref().tx_dropped(),
        1,
        "G5: exactly the release grant was swallowed"
    );
    let frames = client.bearer_ref().frames();
    let grants_tx = frames
        .iter()
        .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_GRANT)
        .count();
    assert_eq!(
        grants_tx, 3,
        "G5: initial + release + re-emitted grant: {frames:?}"
    );
    assert_eq!(
        server.grants_received(),
        2,
        "G5: initial + re-emitted grant arrived (the release was dropped)"
    );
}

/// G6 (REVIEW.md R2): an all-set assembly bitmap is not progress, and
/// the reply chase for a fully-held request still backs off. The
/// "server" answers every arriving request datagram with a fresh
/// all-set ASM_REPORT (the C3 report loop) and never sends a reply:
/// the entry keeps chasing until its deadline. The promise is not a
/// probe count but the shape of the chase (the old "at most 16
/// probes" bound predated the reply chase): the probe gaps are
/// non-decreasing (each PTO fire re-arms the stall gate and doubles
/// the interval, capped at PTO_MAX_US), no probe leaves after the
/// request's deadline, and the fallback still probes once the bitmap
/// goes stale.
#[test]
fn g6_an_all_set_bitmap_keeps_probes_bounded_over_many_polls() {
    let client_inner =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let client_addr = client_inner.local_addr();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let mut client = Session::client(
        RecordDrop {
            inner: client_inner,
            arm_data_nth: None,
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        raw.local_addr(),
    );

    // Manual handshake against the raw "server": answer every HELLO
    // with a HELLO_ACK naming the frame-size ceiling (the client's own
    // offer at the loopback MTU is this or lower).
    let ack_body = {
        let mut b = Vec::new();
        encode_frame(
            &Frame::HelloAck {
                session_id: 7,
                version: 2,
                features: 0,
                initial_packet_number: 0,
                time: 0,
                reset_token: 0,
                frame_size: 64512,
            },
            &[],
            &mut b,
        );
        b
    };
    let mut established = false;
    for _ in 0..50 {
        let _ = client.poll(0);
        if client.established() {
            established = true;
            break;
        }
        let dg = build_datagram(FRAME_TYPE_HELLO_ACK, 7, 1, &ack_body);
        raw.send(&dg, &client_addr).unwrap();
    }
    assert!(established, "G6: the manual handshake never established");

    // One fragmented streamed request (96 KiB = 6 repair steps) with
    // a 20 s deadline: the chase must stop when the request expires,
    // not run for the whole virtual run.
    const DEADLINE_MS: u64 = 20_000;
    let payload = vec![0x5Au8; 96 * 1024];
    let rid = client
        .submit_stream(0x30, 0, 0, &payload, DEADLINE_MS, 100)
        .expect("G6: submit");

    // 30 s of virtual time in 20 ms polls. Every arriving request
    // datagram is answered with a fresh all-set bitmap (all 64 steps
    // set): the server, in this story, already holds everything.
    let mut now = 100u64;
    let mut reports_answered = 0usize;
    let mut data_tx = 0usize;
    let mut probe_at: Vec<u64> = Vec::new();
    for _ in 0..1500 {
        now += 20;
        let mut buf = [0u8; 65536];
        while let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
            if let Some((h, _)) = decode_datagram(&buf[..n]) {
                if h.type_ == FRAME_TYPE_DATA {
                    let mut fbody = Vec::new();
                    encode_frame(
                        &Frame::AsmReport {
                            request_id: rid,
                            bitmap: u64::MAX,
                        },
                        &[],
                        &mut fbody,
                    );
                    let dg = build_datagram(FRAME_TYPE_ASM_REPORT, 7, now, &fbody);
                    raw.send(&dg, &client_addr).unwrap();
                    reports_answered += 1;
                }
            }
        }
        let _ = client.poll(now);
        // The virtual time of every TX DATA datagram, read off the
        // poll that flushed it (the datagram header carries no time):
        // the probe gaps are the evidence, not a probe count.
        let tx = client
            .bearer_ref()
            .frames()
            .iter()
            .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_DATA)
            .count();
        while data_tx < tx {
            data_tx += 1;
            if data_tx > 2 {
                probe_at.push(now);
            }
        }
    }
    assert!(
        reports_answered > 1,
        "G6: the report loop never ran (answers={reports_answered})"
    );

    // The submit's own fragments are the first two TX DATA datagrams;
    // everything after them is a reply-chase probe, stamped with the
    // virtual time of the poll that flushed it. The promise: the
    // gaps between probes are non-decreasing (backoff -- each fire
    // waits out the interval, doubled per fire without progress,
    // capped at PTO_MAX_US), and the chase stops at the request's
    // deadline.
    assert!(
        probe_at.len() >= 2,
        "G6: the PTO fallback must still probe once the bitmap goes \
         stale (got {} probes)",
        probe_at.len()
    );
    let gaps: Vec<u64> = probe_at.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(
        gaps.windows(2).all(|w| w[1] >= w[0]),
        "G6: probe gaps must be non-decreasing (backoff), got probes \
         at {probe_at:?} (gaps {gaps:?})"
    );
    assert!(
        probe_at.iter().all(|&t| t < 100 + DEADLINE_MS),
        "G6: the chase must stop at the request's deadline ({}), got \
         probes at {probe_at:?}",
        100 + DEADLINE_MS
    );
    // Every all-set report derives an empty repair set (C6); the
    // reply chase adds its own counted no-ops beyond the reports
    // (P3), so the count can only exceed the reports.
    assert!(
        client.reports_empty() >= reports_answered,
        "G6: every all-set report is counted as an empty repair set \
         ({} empty no-ops, {reports_answered} reports)",
        client.reports_empty()
    );
}

/// G8 (C9, REVIEW.md R2): a swallowed FIRST fragment recovers in one
/// probe round. With fragment 0 dropped, the server's assembly is
/// headerless (only the continuation arrived); the client's one-step
/// probe fills the header in, and C9 makes that fill-in answer the
/// coverage bitmap with step 0 explicitly NOT held -- the client then
/// re-sends its FIRST fragment (the only datagram carrying the
/// request header) and the request executes exactly once, answered
/// OK. Counts and the recorded report bitmap only -- never elapsed
/// time.
#[test]
fn g8_a_swallowed_first_fragment_gets_a_header_missing_bitmap() {
    let client_bearer =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let (mut server, addr, calls) = server_with_counter_bearer(support::bind_uring(
        "server bind",
        "127.0.0.1:0".parse().unwrap(),
        65536,
    ));
    let mut client = Session::client(
        RecordDrop {
            inner: client_bearer,
            arm_data_nth: Some(1),
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        addr,
    );
    support::drive_handshake(&mut client, &mut server);

    // A 96 KiB streamed request: two fragments. The arm swallows the
    // FIRST TX DATA datagram (fragment 0, the request header rides
    // it); fragment 1 arrives alone, so the server's assembly is
    // headerless until the probe lands.
    let payload = vec![0x5Au8; 96 * 1024];
    let rid = client
        .submit_stream(0x30, 0, 0, &payload, 10_000, now_ms())
        .expect("G8: submit");

    // Drive both sides until the stream completes (generous cap;
    // the condition is the completion event, never a clock).
    let mut completed = 0usize;
    let mut delivered = 0usize;
    wait_for(
        || {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk { request_id, .. } => {
                        assert_eq!(request_id, rid, "G8: the only stream is ours");
                    }
                    Event::StreamCompleted { request_id, delivered: d } => {
                        assert_eq!(request_id, rid, "G8: the only stream is ours");
                        completed += 1;
                        delivered = d;
                    }
                    other => panic!("G8: unexpected event {other:?}"),
                }
            }
            completed > 0
        },
        Duration::from_secs(5),
        "G8: the stream never completed",
    );
    assert_eq!(completed, 1, "G8: the stream completes exactly once");
    assert_eq!(delivered, 1, "G8: the reply is one message");
    assert_eq!(calls.load(Ordering::Relaxed), 1, "G8: the handler ran exactly once");
    assert_eq!(
        client.bearer_ref().tx_dropped(),
        1,
        "G8: exactly the first fragment was swallowed"
    );

    // The server answered the headerless fill-in probe with a
    // coverage bitmap whose step 0 is explicitly clear (C9): the
    // client must re-send its FIRST fragment, not continuations.
    let reports = client.bearer_ref().reports();
    assert!(
        !reports.is_empty(),
        "G8: the server answered the headerless fill-in with a bitmap"
    );
    assert_eq!(
        reports[0] & 1,
        0,
        "G8: the fill-in bitmap leaves step 0 clear (header step missing): {reports:?}"
    );
}

/// G10 (C10, REVIEW.md R2): a probe or re-send is liveness. A
/// deterministic "lossy repair" -- the submit's continuation
/// fragment is swallowed once and every re-send of that same missing
/// fragment is swallowed three more times in a row -- still executes
/// the request exactly once and answers OK, and the server's
/// assembly does not expire between the attempts: every report the
/// client receives keeps step 0 set, which only a live HEADED
/// assembly answers (a mid-repair expiry would re-create a
/// headerless assembly whose fill-in probe gets a bit-0-clear
/// report, C9). Counts and bitmaps only -- never elapsed time.
#[test]
fn g10_a_lossy_repair_keeps_the_assembly_alive_and_executes_once() {
    let client_bearer =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let (mut server, addr, calls) = server_with_counter_bearer(support::bind_uring(
        "server bind",
        "127.0.0.1:0".parse().unwrap(),
        65536,
    ));
    let mut client = Session::client(
        RecordDrop {
            inner: client_bearer,
            arm_data_nth: Some(2),
            arm_grant_nth: None,
            arm_cont_offset: Some((49_152, 3)),
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_grants_of: None,
            grants_of_dropped: 0,
            cont_dropped: 0,
        },
        Budget::new(64, 65536),
        addr,
    );
    support::drive_handshake(&mut client, &mut server);

    // A 96 KiB streamed request: fragment 0 (0..64 512 -- steps 0-2
    // whole, step 3 partial) arrives and opens a headed assembly;
    // fragment 1 (offset 64 512, steps 4-5) is swallowed by the
    // nth-DATA arm, and the next three re-sends of the uncovered
    // range -- one CONTINUATION at offset 49 152 (step 3 is only
    // partly held, so the repair run starts there) -- by the offset
    // arm. The fourth arrives.
    let payload = vec![0x5Au8; 96 * 1024];
    let rid = client
        .submit_stream(0x30, 0, 0, &payload, 10_000, now_ms())
        .expect("G10: submit");

    let mut completed = 0usize;
    let mut delivered = 0usize;
    wait_for(
        || {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk { request_id, .. } => {
                        assert_eq!(request_id, rid, "G10: the only stream is ours");
                    }
                    Event::StreamCompleted { request_id, delivered: d } => {
                        assert_eq!(request_id, rid, "G10: the only stream is ours");
                        completed += 1;
                        delivered = d;
                    }
                    other => panic!("G10: unexpected event {other:?}"),
                }
            }
            completed > 0
        },
        Duration::from_secs(5),
        "G10: the stream never completed",
    );
    assert_eq!(completed, 1, "G10: the stream completes exactly once");
    assert_eq!(delivered, 1, "G10: the reply is one message");
    assert_eq!(calls.load(Ordering::Relaxed), 1, "G10: the handler ran exactly once");

    let b = client.bearer_ref();
    assert_eq!(
        b.cont_dropped,
        3,
        "G10: exactly the three armed re-sends of the missing fragment were swallowed"
    );
    assert_eq!(
        b.dropped,
        4,
        "G10: the submit fragment plus the three repair re-sends"
    );
    let reports = b.reports();
    assert!(
        !reports.is_empty(),
        "G10: the server answered the repair probe with a bitmap"
    );
    assert!(
        reports.iter().all(|&bm| bm & 1 == 1),
        "G10: every report keeps step 0 set -- the assembly stayed headed, \
         never expired and re-created mid-repair (a C9 fill-in after an \
         expiry would answer a bit-0-clear bitmap): {reports:?}"
    );
}

/// G11 (REVIEW.md R2): a deterministic stall-and-recover followed by
/// a clean exchange leaves the client's probe timer clamped and the
/// srtt unchanged by the recovered request. A seeding exchange
/// (nothing dropped) gives the estimate its value; the stall is
/// G3's, made deterministic by the armed drop: the continuation
/// fragment is swallowed exactly once, the PTO fires (probe +
/// RESEND), the server's ASM_REPORT derives the repair, the stream
/// completes. Karn's rule (P2): the recovered request retransmitted,
/// so it samples NO RTT -- the srtt still reads exactly the seed.
/// The clamp (P1): whatever the backoff ratcheted during the stall,
/// `pto_us()` reads at most PTO_MAX_US -- before the loss, right
/// after the recovery, and after a final clean exchange (whose
/// completion adds no further PTO fire). Every assertion is a count
/// or a getter read -- never an elapsed time.
#[test]
fn g11_recovery_does_not_ratchet_the_probe_timer() {
    let client_bearer =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let (mut server, addr, calls) = server_with_counter_bearer(support::bind_uring(
        "server bind",
        "127.0.0.1:0".parse().unwrap(),
        65536,
    ));
    let mut client = Session::client(
        RecordDrop {
            inner: client_bearer,
            arm_data_nth: None,
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        addr,
    );
    support::drive_handshake(&mut client, &mut server);
    assert!(
        client.pto_us() <= shinkansen::transport::rtt::PTO_MAX_US,
        "G11: the clamp holds before any loss (P1)"
    );

    // Seed the estimator: one clean streamed exchange (nothing
    // dropped) completes on its first sends and its reply samples
    // the srtt. The stall below must leave that sample standing.
    let payload = vec![0x5Au8; 96 * 1024];
    let rid0 = client
        .submit_stream(0x30, 0, 0, &payload, 10_000, now_ms())
        .expect("G11: seeding submit");
    let mut seeded = 0usize;
    wait_for(
        || {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk { request_id, .. } => {
                        assert_eq!(request_id, rid0, "G11: the seeding stream is ours");
                    }
                    Event::StreamCompleted {
                        request_id,
                        delivered: d,
                    } => {
                        assert_eq!(request_id, rid0, "G11: the seeding stream is ours");
                        seeded += 1;
                        assert_eq!(d, 1, "G11: the seeding reply is one message");
                    }
                    other => panic!("G11: unexpected event {other:?}"),
                }
            }
            seeded > 0
        },
        Duration::from_secs(5),
        "G11: the seeding exchange never completed",
    );
    assert_eq!(seeded, 1, "G11: the seeding exchange completes exactly once");
    assert_eq!(
        client.resends_sent(),
        0,
        "G11: the seeding exchange needed no PTO fire"
    );
    // The reply sampled: remember the seed -- the value the
    // recovered request must leave untouched (P2).
    let srtt_seeded = client.srtt_us();
    assert!(srtt_seeded > 0, "G11: the clean exchange seeded the estimator");

    // The stall: one streamed request whose continuation fragment is
    // swallowed exactly once (the 2nd TX DATA datagram of the
    // stream; the count already carries the seeding stream's two),
    // recovered by one PTO fire and the report-driven repair.
    let frag_seen = client.bearer_ref().data_seen;
    client.bearer_ref_mut().arm_data_nth = Some(frag_seen + 2);
    let rid = client
        .submit_stream(0x30, 0, 0, &payload, 10_000, now_ms())
        .expect("G11: submit");
    let mut completed = 0usize;
    wait_for(
        || {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk { request_id, .. } => {
                        assert_eq!(request_id, rid, "G11: the only stream is ours");
                    }
                    Event::StreamCompleted {
                        request_id,
                        delivered: d,
                    } => {
                        assert_eq!(request_id, rid, "G11: the only stream is ours");
                        completed += 1;
                        assert_eq!(d, 1, "G11: the reply is one message");
                    }
                    other => panic!("G11: unexpected event {other:?}"),
                }
            }
            completed > 0
        },
        Duration::from_secs(5),
        "G11: the stalled stream never completed",
    );
    assert_eq!(completed, 1, "G11: the stream completes exactly once");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        2,
        "G11: the handler ran for the seed and the stall, no duplicates"
    );
    // The stall really happened: one swallowed datagram and at least
    // one PTO fire. Count the fires: the clean exchange below must
    // add none.
    assert_eq!(client.bearer_ref().tx_dropped(), 1, "G11: exactly one drop");
    let resends_after_stall = client.resends_sent();
    assert!(
        resends_after_stall >= 1,
        "G11: the PTO fired during the stall"
    );
    // Karn (P2): the recovered request retransmitted -- it sampled
    // nothing. The srtt still reads the handshake's seed.
    assert_eq!(
        client.srtt_us(),
        srtt_seeded,
        "G11: the recovered request left the srtt unchanged (P2, Karn)"
    );
    // The clamp (P1): even with the stall's backoff ratchet in it,
    // the probe interval never reads past 250 ms.
    assert!(
        client.pto_us() <= shinkansen::transport::rtt::PTO_MAX_US,
        "G11: the clamp holds right after the stall (P1)"
    );

    // The clean exchange: a second stream, nothing dropped. It must
    // complete on its first sends -- a second PTO fire would mean
    // the recovery state leaked into a healthy exchange.
    client.bearer_ref_mut().arm_data_nth = None;
    let rid2 = client
        .submit_stream(0x30, 0, 0, &payload, 10_000, now_ms())
        .expect("G11: clean submit");
    let mut clean = 0usize;
    wait_for(
        || {
            let _ = server.poll(now_ms());
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::StreamChunk { request_id, .. } => {
                        assert_eq!(request_id, rid2, "G11: the clean stream is ours");
                    }
                    Event::StreamCompleted {
                        request_id,
                        delivered: d,
                    } => {
                        assert_eq!(request_id, rid2, "G11: the clean stream is ours");
                        clean += 1;
                        assert_eq!(d, 1, "G11: the clean reply is one message");
                    }
                    other => panic!("G11: unexpected event {other:?}"),
                }
            }
            clean > 0
        },
        Duration::from_secs(5),
        "G11: the clean stream never completed",
    );
    assert_eq!(clean, 1, "G11: the clean stream completes exactly once");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        3,
        "G11: the handler ran for seed, stall and clean exchange"
    );
    assert_eq!(
        client.resends_sent(),
        resends_after_stall,
        "G11: the clean exchange added no PTO fire"
    );
    assert!(
        client.pto_us() <= shinkansen::transport::rtt::PTO_MAX_US,
        "G11: the clamp holds after the clean exchange (P1)"
    );
}

/// The LAST continuation fragment of a streamed request: payload
/// `[request id u64][chunk]` at the given body offset, flags LAST
/// (0x02) | UNIT_END (0x04) -- the shape the client's fragment
/// splitter sends for a final chunk (submit.rs).
fn raw_last_continuation(
    packet_number: u64,
    request_id: u64,
    offset: u32,
    body_len: usize,
) -> Vec<u8> {
    let mut message = Vec::with_capacity(8 + body_len);
    message.extend_from_slice(&request_id.to_le_bytes());
    message.extend_from_slice(&vec![0x5Eu8; body_len]);
    let mut body = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset,
            size: message.len() as u32,
            flags: 0x02 | 0x04, // LAST | UNIT_END
        },
        &message,
        &mut body,
    );
    build_datagram(FRAME_TYPE_DATA, 1, packet_number, &body)
}

/// Every DATA reply currently receivable from the raw socket, in
/// arrival order, as (status, code, request_id). Control frames
/// (ACK, LIMIT) and ASM_REPORTs (the probe answers) are skipped.
fn drain_data_replies(raw: &mut BatchIoUring) -> Vec<(u8, u16, u64)> {
    let mut out = Vec::new();
    let mut buf = [0u8; 65536];
    while let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
        let Some((h, body)) = decode_datagram(&buf[..n]) else {
            continue;
        };
        if h.type_ != FRAME_TYPE_DATA {
            continue;
        }
        let Some((frame, payload)) = decode_body(h.type_, body) else {
            continue;
        };
        if !matches!(frame, Frame::Data { .. }) || payload.len() < 11 {
            continue;
        }
        let status = payload[0];
        let code = u16::from_le_bytes([payload[1], payload[2]]);
        let request_id = u64::from_le_bytes(payload[3..11].try_into().unwrap());
        out.push((status, code, request_id));
    }
    out
}

/// G12 (REVIEW.md R3, REVIEW.md R16): the dedup base never passes a
/// seq whose assembly silence-expired while the client was still
/// repairing it. Two requests are in flight, both missing their
/// continuation fragment; both assemblies silence-expire before
/// their deadline (the C1 non-fatal branch: admitted AND marked
/// repairing, no fatal stored). The repair of the first lands and
/// its completion's window walk MUST park at the second (still
/// repairing) seq -- the pre-fix walk went over it, put the base on
/// seq 2, and every later probe or re-send of the live request then
/// arrived seq < base and died CODE_ID_EXPIRED ("request id
/// expired") before the request's own deadline. Pinned WITHOUT a
/// base getter: a NEW request at seq 2 must stay parked (no
/// execution, no reply) between the two repairs -- walking past the
/// repairing head would have the base sitting on seq 2 and this
/// request would execute at once. Then the second repair lands:
/// exactly once, answered OK, and the parked successor drains in
/// order behind it. Counts, orders and replies only -- never
/// elapsed time.
#[test]
fn g12_the_base_never_passes_a_repairing_head() {
    let (mut server, addr, calls) = server_with_counter();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid0 = 0x1_0000_0000;
    let rid1 = 0x1_0000_0001;
    let rid2 = 0x1_0000_0002;

    // Two fragmented requests, each missing its continuation: two
    // headed assemblies open, neither completable, deadlines 10 s
    // out. The continuations are simply never sent -- the raw
    // socket delivers exactly what the test chooses (no injector).
    let t0 = now_ms();
    raw.send(
        &raw_first_fragment(1, rid0, t0 + 10_000, 40_000, 30_000),
        &addr,
    )
    .unwrap();
    let _ = server.poll(t0);
    raw.send(
        &raw_first_fragment(2, rid1, t0 + 10_000, 40_000, 30_000),
        &addr,
    )
    .unwrap();
    let _ = server.poll(t0);
    assert_eq!(server.request_assemblies(), 2, "both assemblies open");
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    // One poll past the silence grace: both assemblies expire
    // while their deadlines are far ahead -- the C1 non-fatal
    // branch: both seqs admitted AND marked repairing, NO fatal
    // recorded, the client still repairing.
    let _ = server.poll(t0 + ASSEMBLY_EXPIRY_GRACE_MS + 100);
    assert_eq!(server.request_assemblies(), 0, "both assemblies expired");
    assert_eq!(
        server.dedup_len(),
        0,
        "no fatal reply recorded for either repairing seq"
    );

    // The repair of rid0 lands: the FIRST fragment again (after
    // the expiry it re-opens the fresh assembly and answers the
    // coverage bitmap, C2/C9 -- skipped by the drain below), then
    // the missing continuation. The assembly completes, rid0
    // executes exactly once, the reply records, and the base
    // moves to seq 1 -- where it must STOP: rid1 is still
    // repairing.
    raw.send(
        &raw_first_fragment(3, rid0, t0 + 10_000, 40_000, 30_000),
        &addr,
    )
    .unwrap();
    raw.send(&raw_last_continuation(4, rid0, 30_000, 10_000), &addr)
        .unwrap();
    let _ = server.poll(t0 + ASSEMBLY_EXPIRY_GRACE_MS + 150);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "G12: rid0 executes exactly once"
    );
    assert_eq!(
        drain_data_replies(&mut raw),
        vec![(STATUS_OK, 0, rid0)],
        "G12: rid0's repair is answered OK"
    );

    // The base pin: a NEW request at seq 2 must neither execute
    // nor be answered -- it parks behind the base, which sits at
    // rid1's repairing seq. Walking past the repairing head (the
    // pre-fix defect) would have put the base ON seq 2, and this
    // request would have executed and answered at once.
    raw.send(&raw_small_request(5, rid2, t0 + 10_000), &addr).unwrap();
    let _ = server.poll(t0 + ASSEMBLY_EXPIRY_GRACE_MS + 200);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "G12: the successor stays parked behind the repairing head"
    );
    assert!(
        drain_data_replies(&mut raw).is_empty(),
        "G12: no reply for the parked successor (not expired, not executed)"
    );

    // The repair of rid1 lands the same way: rid1 executes exactly
    // once and is answered OK, the base drains past it, and the
    // parked rid2 executes in order behind it (also exactly once,
    // also OK).
    raw.send(
        &raw_first_fragment(6, rid1, t0 + 10_000, 40_000, 30_000),
        &addr,
    )
    .unwrap();
    raw.send(&raw_last_continuation(7, rid1, 30_000, 10_000), &addr)
        .unwrap();
    let _ = server.poll(t0 + ASSEMBLY_EXPIRY_GRACE_MS + 250);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        3,
        "G12: rid1 executes, then the parked rid2 drains: exactly once each"
    );
    assert_eq!(
        drain_data_replies(&mut raw),
        vec![(STATUS_OK, 0, rid1), (STATUS_OK, 0, rid2)],
        "G12: in-order OK replies for rid1 then the drained rid2"
    );
}

/// G13 (REVIEW.md R3, REVIEW.md R16): a repairing request that
/// never completes is fatal-converted no later than its give-up
/// bound, so the window cannot be blocked forever. Two phases on
/// fresh servers, both pinned on the virtual poll clock by counts
/// and orders only (the poll clock is an argument -- never a
/// sample of elapsed time):
/// - a repairing seq whose header carried a deadline converts at
///   deadline + ASSEMBLY_EXPIRY_GRACE_MS: one ms before the bound
///   nothing is recorded and the parked successor still waits; at
///   the bound the fatal is stored and the parked successor drains
///   and executes; the abandoned id replays CODE_ID_EXPIRED;
/// - a HEADERLESS assembly (the first fragment, its deadline with
///   it, was lost) has no deadline on record: its repair converts
///   at REPAIR_AGE_BOUND_MS after the expiry, same pin.
#[test]
fn g13_an_abandoned_repair_fatally_converts_at_its_bound() {
    // Phase A: deadline-carrying repair, give-up at deadline +
    // grace = t0 + 11_000.
    let (mut server, addr, calls) = server_with_counter();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid0 = 0x1_0000_0000;
    let rid1 = 0x1_0000_0001;
    let t0 = now_ms();
    raw.send(
        &raw_first_fragment(1, rid0, t0 + 10_000, 40_000, 30_000),
        &addr,
    )
    .unwrap();
    let _ = server.poll(t0);
    // A successor arrives behind the repairing head and parks (no
    // execution, no reply).
    raw.send(&raw_small_request(2, rid1, t0 + 10_000), &addr).unwrap();
    let _ = server.poll(t0);
    assert_eq!(calls.load(Ordering::Relaxed), 0, "parked behind the gap");
    // Silence expiry while the deadline is far ahead: the seq is
    // admitted and marked repairing, no fatal.
    let _ = server.poll(t0 + ASSEMBLY_EXPIRY_GRACE_MS + 100);
    assert_eq!(server.request_assemblies(), 0);
    assert_eq!(server.dedup_len(), 0, "no fatal while the repair is live");
    // One ms before the bound: nothing converted, the successor
    // still parked, no reply of any kind on the wire.
    let _ = server.poll(t0 + 10_999);
    assert_eq!(
        server.dedup_len(),
        0,
        "G13a: no conversion before deadline + grace"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(drain_data_replies(&mut raw).is_empty());
    // At the bound: the expiry sweep converts the abandoned repair
    // to the fatal and the window drains -- the parked successor
    // executes exactly once and is answered OK (the fatal at seq 0
    // plus the successor's reply: two stored entries).
    let _ = server.poll(t0 + 11_000);
    assert_eq!(
        server.dedup_len(),
        2,
        "G13a: the fatal recorded at the bound + the successor's reply"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "G13a: the parked successor drained and executed"
    );
    assert_eq!(
        drain_data_replies(&mut raw),
        vec![(STATUS_OK, 0, rid1)],
        "G13a: the drained successor is answered OK"
    );
    // The abandoned id is dead: CODE_ID_EXPIRED (the stored fatal
    // replays), the handler never runs again.
    raw.send(&raw_small_request(3, rid0, t0 + 20_000), &addr).unwrap();
    let _ = server.poll(t0 + 11_050);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "G13a: the expired id must not re-run the handler"
    );
    assert_eq!(
        drain_data_replies(&mut raw),
        vec![(STATUS_ERROR, CODE_ID_EXPIRED, rid0)],
        "G13a: the abandoned id replays the fatal"
    );

    // Phase B: deadline-less repair (the header was lost with the
    // first fragment), give-up at REPAIR_AGE_BOUND_MS after the
    // expiry.
    let (mut server, addr, calls) = server_with_counter();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid = 0x1_0000_0000;
    let t0 = now_ms();
    // Only the continuation arrives: a headerless placeholder --
    // no header, no deadline on record, never completes alone.
    raw.send(&raw_last_continuation(1, rid, 30_000, 10_000), &addr)
        .unwrap();
    let _ = server.poll(t0);
    assert_eq!(server.request_assemblies(), 1, "the placeholder is open");
    // Silence expiry: no header, so no deadline branch -- the seq
    // is admitted and marked repairing with the age bound.
    let _ = server.poll(t0 + ASSEMBLY_EXPIRY_GRACE_MS + 100);
    assert_eq!(server.request_assemblies(), 0);
    assert_eq!(server.dedup_len(), 0);
    // One ms before the age bound: nothing converted.
    let _ = server.poll(t0 + 1_100 + REPAIR_AGE_BOUND_MS - 1);
    assert_eq!(
        server.dedup_len(),
        0,
        "G13b: no conversion before the age bound"
    );
    // At the bound: converted to the fatal.
    let _ = server.poll(t0 + 1_100 + REPAIR_AGE_BOUND_MS);
    assert_eq!(
        server.dedup_len(),
        1,
        "G13b: the fatal recorded at the age bound"
    );
    // The abandoned id is dead: CODE_ID_EXPIRED, no execution.
    raw.send(&raw_small_request(2, rid, t0 + 100_000), &addr).unwrap();
    let _ = server.poll(t0 + 1_100 + REPAIR_AGE_BOUND_MS + 50);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "G13b: the expired id must not re-run the handler"
    );
    assert_eq!(
        drain_data_replies(&mut raw),
        vec![(STATUS_ERROR, CODE_ID_EXPIRED, rid)],
        "G13b: the abandoned id replays the fatal"
    );
}

/// G14 (REVIEW.md R16): a streamed reply outbox whose request
/// deadline has PASSED retires at deadline +
/// `OUTBOX_DEADLINE_GRACE_MS` (1 s), not deadline +
/// `OUTBOX_GRACE_MS` (60 s). A streamed reply is never replayed
/// (the dedup entry is `StoredReply::Streamed`, payload-less), so
/// the dead outbox serves nothing -- it only holds the peer's
/// stream slot, and holding that slot past the client's own
/// timeout is the field's 60 s `CODE_RESOURCE_EXHAUSTED` outage.
/// The client drops every fragment of a request it has timed out,
/// so retiring early loses nothing the client would have taken.
///
/// The field's shape is reproduced exactly: the client's release
/// GRANT for the timed-out stream (G4's behaviour) is DROPPED in
/// flight, so the server never learns of the timeout -- only the
/// expiry sweep can free the slot. On a server whose
/// `peer_max_streams` is 1 (the one dead outbox saturates the
/// peer's stream table exactly as the field's 64 did), two phases
/// on the virtual poll clock:
/// - phase A, inside the grace: a NEW streamed request B from the
///   dead peer runs the handler (the refusal is decided at outbox
///   admission, AFTER the handler) and is refused -- the client
///   receives the stream's single error message
///   `CODE_RESOURCE_EXHAUSTED`, then StreamCompleted. The lockout
///   is correctly still in force there: the slot is legitimately
///   held inside the grace;
/// - phase B, at deadline + grace: strictly before the bound the
///   dead outbox still holds the slot (a further request B2 is
///   still refused); one ms past it the sweep has retired it --
///   after which the same new request is ACCEPTED and answered
///   OK: the handler runs again, the client takes its chunks and
///   StreamCompleted, and the new reply's own outbox owns the
///   freed slot until its release retires it. (A second peer's
///   outbox cannot witness "only the deadline-passed one retires":
///   a silent client's fully-sent outbox is retired by the IDLE
///   rule long before, as it should be.)
#[test]
fn g14_a_deadline_passed_streamed_outbox_frees_its_stream_slot_at_the_small_grace() {
    let client_bearer =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let server_bearer =
        support::bind_uring("server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let addr = server_bearer.local_addr();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut server = Session::server(server_bearer, Budget::new(256, 1 << 20));
    server.set_limits(shinkansen::config::Limits {
        peer_max_streams: 1,
        ..shinkansen::config::Limits::default()
    });
    server.add_handler(Box::new(ThreeUnitReplyHandler {
        calls: calls.clone(),
    }));
    // The client's bearer drops every GRANT naming the dead
    // request once the rule is armed below (the arm is content-
    // based, not ordinal: the client's timeout emits the release
    // GRANT (G4 pins that) and possibly re-grants for whatever it
    // delivered before dying, and batching can interleave them).
    // The server never learns of the timeout -- only the expiry
    // sweep can free the slot, exactly the field's dead-client
    // shape. The stream's INITIAL grant must pass (it creates the
    // outbox), so the rule arms only after the outbox exists.
    let mut client = Session::client(
        RecordDrop {
            inner: client_bearer,
            arm_data_nth: None,
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        addr,
    );
    support::drive_handshake(&mut client, &mut server);

    // A streamed request with a deliberately short deadline; the
    // reply is a 16-unit outbox (16 x 1 MiB: far more than any
    // socket buffer holds, so a poll of the client can never
    // complete the stream -- the client can only die, never
    // release). The client stops being polled once the outbox
    // exists; when polled again it is past its own deadline and
    // drops everything for the dead request.
    let t0 = now_ms();
    let deadline = t0 + 400;
    let payload = vec![0x5Au8; 96 * 1024];
    let rid_a = client
        .submit_stream(0x32, 0, 0, &payload, 400, t0)
        .expect("G14: submit");
    // From here the client is the field's dead client for this
    // stream: every GRANT naming it is swallowed, the initial window
    // grant included (the server admits the reply outbox on the
    // request, ungranted, so the slot is taken all the same).
    client.bearer_ref_mut().arm_grants_of = Some(rid_a);
    let mut now = t0;
    for _ in 0..40 {
        now += 5;
        let _ = client.poll(now);
        let _ = server.poll(now);
        if server.stream_outboxes() == 1 {
            break;
        }
    }
    assert_eq!(
        server.stream_outboxes(),
        1,
        "G14: the reply outbox exists"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1, "G14: the request ran");

    // Past the client's own deadline it times out (G4 pins the
    // release grant) -- and THIS test's bearer drops that grant, so
    // the server never learns of the timeout. Only the expiry sweep
    // can free the slot now, exactly the field's dead-client shape.
    now = deadline + 10;
    let mut timed_out = false;
    for ev in client.poll(now) {
        if let Event::TimedOut { .. } = ev {
            timed_out = true;
        }
    }
    assert!(timed_out, "G14: the client timed out");
    let _ = server.poll(now);
    let _ = client.poll(now + 5);
    assert!(
        client.bearer_ref().grants_of_dropped() >= 1,
        "G14: the release grant was swallowed ({})",
        client.bearer_ref().grants_of_dropped()
    );
    for _ in 0..4 {
        now += 20;
        let _ = server.poll(now);
    }
    assert_eq!(
        server.stream_outboxes(),
        1,
        "G14: the dead outbox still holds the slot"
    );

    // Phase A, inside the grace: a NEW streamed request B is refused
    // while the dead outbox holds the peer's only stream slot. The
    // refusal is decided at outbox admission, AFTER the handler ran,
    // so the observable is the client's stream events for B: its
    // single message is the error, then StreamCompleted. No Ok chunk.
    client
        .submit_stream(0x32, 0, 0, &payload, 10_000, now)
        .expect("G14: probe submit");
    let mut refused_code = None;
    let mut refused_done = false;
    let mut refused_ok_chunks = 0usize;
    for _ in 0..8 {
        now += 5;
        for ev in client.poll(now) {
            match ev {
                Event::StreamChunk {
                    reply: Reply::Ok { .. },
                    ..
                } => refused_ok_chunks += 1,
                Event::StreamChunk {
                    reply: Reply::Err { code, .. },
                    ..
                } => refused_code = Some(code),
                Event::StreamCompleted { .. } => refused_done = true,
                _ => {}
            }
        }
        let _ = server.poll(now);
    }
    assert_eq!(
        refused_code,
        Some(shinkansen::rpc::dispatch::CODE_RESOURCE_EXHAUSTED),
        "G14: B is refused CODE_RESOURCE_EXHAUSTED inside the grace"
    );
    assert!(refused_done, "G14: the refusal terminates B's stream");
    assert_eq!(
        refused_ok_chunks, 0,
        "G14: the refused B sent no Ok chunk"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        2,
        "G14: the refusal is decided at outbox admission, after the handler ran"
    );
    assert_eq!(
        server.stream_outboxes(),
        1,
        "G14: the dead outbox still holds the slot"
    );

    // Strictly before the bound the dead outbox is untouched: a
    // further request B2, submitted early enough to be answered
    // before it, is still refused.
    let bound = deadline + shinkansen::config::OUTBOX_DEADLINE_GRACE_MS;
    client
        .submit_stream(0x32, 0, 0, &payload, 10_000, bound - 40)
        .expect("G14: probe submit 2");
    let mut refused2_code = None;
    let mut t = bound - 40;
    for _ in 0..6 {
        t += 5;
        for ev in client.poll(t) {
            if let Event::StreamChunk {
                reply: Reply::Err { code, .. },
                ..
            } = ev
            {
                refused2_code = Some(code);
            }
        }
        let _ = server.poll(t);
    }
    assert!(
        t < bound,
        "G14: the probe was answered before the bound (t {t}, bound {bound})"
    );
    assert_eq!(
        refused2_code,
        Some(shinkansen::rpc::dispatch::CODE_RESOURCE_EXHAUSTED),
        "G14: B2 is still refused before the bound"
    );
    assert_eq!(
        server.stream_outboxes(),
        1,
        "G14: the deadline-passed outbox is untouched before the bound"
    );

    // One ms past the bound the sweep has retired it.
    let _ = server.poll(bound + 1);
    assert_eq!(
        server.stream_outboxes(),
        0,
        "G14: the deadline-passed outbox retired at the small grace"
    );

    // Phase B: the same new request B3 is ACCEPTED -- the handler
    // runs, its reply owns the freed slot, and the client takes the
    // stream: three Ok chunks, no error, then StreamCompleted.
    client
        .submit_stream(0x32, 0, 0, &payload, 10_000, t)
        .expect("G14: resubmit");
    let mut ok_chunks = 0usize;
    let mut err_chunks = 0usize;
    let mut accepted_done = false;
    for _ in 0..4000 {
        t += 5;
        for ev in client.poll(t) {
            match ev {
                Event::StreamChunk {
                    reply: Reply::Ok { .. },
                    ..
                } => ok_chunks += 1,
                Event::StreamChunk {
                    reply: Reply::Err { .. },
                    ..
                } => err_chunks += 1,
                Event::StreamCompleted { .. } => accepted_done = true,
                _ => {}
            }
        }
        let _ = server.poll(t);
        if accepted_done {
            break;
        }
    }
    assert!(accepted_done, "G14: the accepted request's stream completed");
    assert_eq!(err_chunks, 0, "G14: the accepted request is answered OK");
    assert!(
        ok_chunks >= 1,
        "G14: the accepted request delivered its chunks ({ok_chunks})"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        4,
        "G14: B, B2 and B3 each ran the handler (A ran once)"
    );
    // The accepted reply's own outbox owned the freed slot; the
    // client's release grant retires it, leaving a clean table.
    let mut released = false;
    for _ in 0..40 {
        t += 5;
        let _ = client.poll(t);
        let _ = server.poll(t);
        if server.stream_outboxes() == 0 {
            released = true;
            break;
        }
    }
    assert!(
        released,
        "G14: the accepted reply's outbox retired behind its release"
    );
}

/// G15 (REVIEW.md R25): a repeated repair REPORT for a reply stream
/// whose missing-step bitmap never changes cannot re-send the step
/// forever. One lost fragment in a 1 MiB reply at MTU 1500 (745
/// fragments; a step = 13 fragments), a deliberately slow client --
/// poll gaps of 50-200 ms on a virtual clock, sustained until the
/// reply completes -- and the server's total repair datagrams stay
/// within 13 x 3: the first re-send, one repeat (a report that lands
/// before the repair is processed), one confirmation. The reply
/// completes byte for byte. The old behaviour re-sent the whole step
/// on EVERY repeated report (60 datagrams for one loss under load;
/// the R25 field shape). Deterministic by construction: the drop is
/// one named datagram plus one named re-send, the clock is virtual,
/// every assertion is a count or a byte compare.
#[test]
fn g15_a_repeated_repair_report_backs_off_under_a_slow_client() {
    // The client's ring holds a whole unit's fragments zero-copy
    // until the unit completes (the negotiation rig's sizing): no
    // receive error is tolerated -- the collapse's client-side half.
    let client_bearer = support::bind_uring_sized(
        "G15: client bind",
        "127.0.0.1:0".parse().unwrap(),
        65536,
        1024,
        64,
    );
    let server_bearer =
        support::bind_uring("G15: server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let server_addr = server_bearer.local_addr();
    let mut server = Session::server(
        RecordDrop {
            inner: server_bearer,
            // The 300th TX DATA datagram (a reply piece; control frames
            // never count) is swallowed: one lost fragment.
            arm_data_nth: Some(300),
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            // The re-send of THAT fragment -- a continuation whose
            // body offset is the lost piece's -- is swallowed once:
            // the first repair round cannot land whole, so the client
            // genuinely repeats its report while the repair is in
            // flight (the R25 shape).
            arm_cont_offset: Some((299 * 1408, 1)),
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(256, 65536),
    );
    let want = Arc::new(pattern(UNIT_BYTES - 11));
    server.add_handler(Box::new(OneMiBReply {
        body: Arc::clone(&want),
    }));
    let mut client = Session::client(client_bearer, Budget::new(256, 65536), server_addr);
    client.set_path_mtu(1500);
    support::drive_handshake(&mut client, &mut server);

    let rid = client
        .submit_stream(0x30, 0, 0, &pattern(1024), 60_000, 1_000)
        .expect("G15: submit");
    let mut got: Vec<u8> = Vec::new();
    let mut completions = 0u32;
    // Virtual clock: the client polls every 50 ms with an occasional
    // 200 ms gap; the server pumps and answers at every tick. The
    // client's report cadence and the server's repair path therefore
    // run at the slow client's pace, sustained until the reply
    // completes.
    let mut vt = 1_000u64;
    for tick in 0..2000 {
        let _ = server.poll(vt);
        let _ = server.poll(vt);
        for ev in client.poll(vt) {
            match ev {
                Event::StreamChunk { request_id, reply, .. } if request_id == rid => match reply {
                    Reply::Ok { body } | Reply::Chunk { body } => got.extend_from_slice(&body),
                    other => panic!("G15: reply piece is an error: {other:?}"),
                },
                Event::Completed { request_id, reply } if request_id == rid => match reply {
                    Reply::Ok { body } => got.extend_from_slice(&body),
                    other => panic!("G15: reply is an error: {other:?}"),
                },
                Event::StreamCompleted { request_id, .. } if request_id == rid => {
                    completions += 1;
                }
                other => panic!("G15: unexpected event for the exchange: {other:?}"),
            }
        }
        if completions > 0 && server.pool_in_use_bytes() == 0 {
            break;
        }
        vt += if tick % 4 == 3 { 200 } else { 50 };
    }
    assert_eq!(completions, 1, "G15: the stream completed exactly once");
    assert_eq!(got.len(), want.len(), "G15: every reply byte arrived once");
    assert!(got == *want, "G15: reassembled byte for byte");
    // Exactly the armed drops: the lost fragment and one swallowed
    // repair re-send of it (the drop lives on the SERVER's bearer:
    // its TX DATA is the reply's fragments and repairs).
    assert_eq!(
        server.bearer_ref().tx_dropped(),
        2,
        "G15: the fragment and one repair re-send were swallowed"
    );
    let repairs = server.repairs_sent();
    assert!(
        repairs >= 13,
        "G15: the lost piece's step was re-sent whole-step at a time: repairs={repairs}"
    );
    assert!(
        repairs <= 13 * 3,
        "G15: a repeated report re-sent the step past the bound (first re-send, \
         one repeat, one confirmation = 13 x 3): repairs={repairs}"
    );
    // The client's ring stayed healthy: the userspace free list and
    // the kernel's view agree, and the receive path recorded no
    // errors.
    let (_, _, _, posted, kernel_usable) = client.bearer_ref().ring_buffers();
    assert_eq!(posted, kernel_usable, "G15: the ring's free list and kernel view agree");
    assert_eq!(
        client.bearer_ref().rx_errors().0,
        0,
        "G15: no receive errors"
    );
}

/// G16 (REVIEW.md R25, request side): repeated UNCHANGED ASM_REPORTs
/// cannot keep the client re-sending the same request steps. G6's
/// rig, with a PARTIAL bitmap: the fake server holds only the
/// request's first fragment (steps 0-2 of the 96 KiB payload) and
/// answers EVERY arriving DATA datagram with that same coverage --
/// the unchanged-report loop. The client's re-sent datagrams for the
/// request stay within 13 x 3 (the first re-send, one repeat, one
/// confirmation; at the loopback frame one 16 KiB step is one
/// datagram, so the bound reads on the wire count). The old
/// behaviour re-sent on every report (C3 with no gate): one re-send
/// per answer, hundreds over the drive. Virtual clock, counts only.
#[test]
fn g16_repeated_unchanged_asm_reports_back_off_the_request_repair() {
    let client_inner =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let client_addr = client_inner.local_addr();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let mut client = Session::client(
        RecordDrop {
            inner: client_inner,
            // Exactly the request's second fragment is swallowed (the
            // lost fragment whose steps the reports keep re-asking).
            arm_data_nth: Some(2),
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        raw.local_addr(),
    );

    // Manual handshake against the raw "server" (G6's).
    let ack_body = {
        let mut b = Vec::new();
        encode_frame(
            &Frame::HelloAck {
                session_id: 7,
                version: 2,
                features: 0,
                initial_packet_number: 0,
                time: 0,
                reset_token: 0,
                frame_size: 64512,
            },
            &[],
            &mut b,
        );
        b
    };
    let mut established = false;
    for _ in 0..50 {
        let _ = client.poll(0);
        if client.established() {
            established = true;
            break;
        }
        let dg = build_datagram(FRAME_TYPE_HELLO_ACK, 7, 1, &ack_body);
        raw.send(&dg, &client_addr).unwrap();
    }
    assert!(established, "G16: the manual handshake never established");

    // One fragmented streamed request (96 KiB = 6 repair steps) with
    // a 20 s deadline: the drive ends well before it.
    const DEADLINE_MS: u64 = 20_000;
    let payload = vec![0x5Au8; 96 * 1024];
    let rid = client
        .submit_stream(0x30, 0, 0, &payload, DEADLINE_MS, 100)
        .expect("G16: submit");

    // 2 s of virtual time in 20 ms polls. Every arriving DATA datagram
    // is answered with the SAME partial bitmap -- steps 0-2 held, the
    // lost fragment's steps 3-5 uncovered forever. The reports are
    // unchanged by construction; the R25 request-side ladder owns the
    // re-send rate (and the PTO fallback keeps its own bounded ladder).
    let mut now = 100u64;
    let mut reports_answered = 0usize;
    for _ in 0..100 {
        now += 20;
        let mut buf = [0u8; 65536];
        while let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
            if let Some((h, _)) = decode_datagram(&buf[..n]) {
                if h.type_ == FRAME_TYPE_DATA {
                    let mut fbody = Vec::new();
                    encode_frame(
                        &Frame::AsmReport {
                            request_id: rid,
                            bitmap: 0b111,
                        },
                        &[],
                        &mut fbody,
                    );
                    let dg = build_datagram(FRAME_TYPE_ASM_REPORT, 7, now, &fbody);
                    raw.send(&dg, &client_addr).unwrap();
                    reports_answered += 1;
                }
            }
        }
        let _ = client.poll(now);
    }
    assert!(
        reports_answered > 10,
        "G16: the unchanged-report loop never ran (answers={reports_answered})"
    );
    // The client's re-sent datagrams for the request: every TX DATA
    // datagram beyond the submit's two fragments. The bound is the
    // reply side's 13 x 3 (G15): the first re-send, one repeat, one
    // confirmation -- the PTO fallback's own bounded ladder folded in.
    let tx_data = client
        .bearer_ref()
        .frames()
        .iter()
        .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_DATA)
        .count();
    assert_eq!(
        client.bearer_ref().tx_dropped(),
        1,
        "G16: exactly the second submit fragment was swallowed"
    );
    assert!(
        tx_data - 2 <= 13 * 3,
        "G16: repeated unchanged reports drew {}/39 re-sent datagrams -- the \
         request repair did not back off",
        tx_data - 2
    );
}

/// G15's handler: one streamed op replying with a fixed 1 MiB-ish
/// body (the negotiation rig's FixedReply, tagged 0x30 like the
/// other guards' handlers).
struct OneMiBReply {
    body: Arc<Vec<u8>>,
}

impl RpcHandler for OneMiBReply {
    fn name(&self) -> &'static str {
        "one-mib"
    }
    fn tag(&self) -> u8 {
        0x30
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Reply(Reply::ok((*self.body).clone()))
    }
}

/// The deterministic byte pattern the G15 reply carries (the
/// negotiation rig's).
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| ((i * 7919 + 13) % 251) as u8).collect()
}

/// Counts the TX DATA datagrams whose stream-frame flags carry LAST
/// (0x02; FIRST is 0x01, FIRST|LAST 0x03): a WHOLE re-send is exactly
/// the re-sent request's LAST fragment, so this count minus the
/// submit's own names the whole re-sends (a step or probe re-send
/// carries no LAST). Forwards everything to the inner bearer; counts,
/// drops nothing.
struct LastFlagCount<B: Bearer> {
    inner: B,
    last_flags: AtomicUsize,
}

impl<B: Bearer> LastFlagCount<B> {
    /// The LAST flag bit in a DATA stream-frame header.
    const FRAME_FLAG_LAST: u8 = 0x02;

    /// TX DATA datagrams carrying LAST, over the whole test so far.
    fn tx_last_flags(&self) -> usize {
        self.last_flags.load(Ordering::Relaxed)
    }

    /// The wrapped bearer (the drop injector's own counters).
    fn inner(&self) -> &B {
        &self.inner
    }

    /// Whether one TX datagram is a DATA frame carrying LAST. A full
    /// datagram parses with decode_datagram (the 17-byte stream-frame
    /// header ends at body[16]); a gather send hands the bearer only
    /// the stamped transport header, and the stream-frame header sits
    /// right after it (RecordDrop's reading, G10/G15).
    fn counts_last(&self, bytes: &[u8]) -> bool {
        if let Some((h, body)) = decode_datagram(bytes) {
            return h.type_ == FRAME_TYPE_DATA
                && body.len() >= 17
                && body[16] & Self::FRAME_FLAG_LAST != 0;
        }
        type_byte(bytes) == FRAME_TYPE_DATA
            && bytes.len() >= shinkansen::rpc::header::HEADER_LEN + 17
            && bytes[shinkansen::rpc::header::HEADER_LEN + 16] & Self::FRAME_FLAG_LAST != 0
    }

    fn note(&self, bytes: &[u8]) {
        if self.counts_last(bytes) {
            self.last_flags.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl<B: Bearer> Bearer for LastFlagCount<B> {
    type Peer = B::Peer;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        self.note(bytes);
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        for (_, bytes) in batch {
            self.note(bytes);
        }
        self.inner.send_batch(batch)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> io::Result<usize> {
        self.note(header);
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        for (header, _) in items {
            self.note(header);
        }
        self.inner.send_gathers(peer, items)
    }

    fn submit_tx(&mut self) -> io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        self.inner.poll_recv(buf)
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> io::Result<Option<(OwnedRecv, Self::Peer)>> {
        self.inner.poll_recv_owned()
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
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

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

/// G17 (REVIEW.md R27, request side): a request whose FIRST fragment
/// is lost draws repeated "hold nothing" (zero-bitmap) ASM_REPORT
/// answers -- the raw server holds no fragment of the request, so the
/// only correct repair is a WHOLE re-send. The first answer re-sends
/// the whole payload at once (correct: nothing is held); further
/// identical answers are changed = false, so the R25 repeat ladder
/// owns the rate (handle_asm_report; it resets only on changed ||
/// settled). The manual handshake seeds no RTT sample, so the
/// client's PTO sits at its 50 ms floor and the ladder's repeats land
/// on doubling shifts after that first whole re-send (measured here:
/// +60 ms, then +100 ms) -- one whole re-send per 100 ms window, the
/// P5 bound (at most 2 rounds per request per window, probe +
/// step-set; this rig draws the step-set only). The bound is read in
/// the contract's unit: whole re-sends PER 100 MS WINDOW over a 320
/// ms drive. Whole re-sends are counted ON THE WIRE: TX DATA
/// datagrams carrying LAST, minus the submit's own (a step or probe
/// repair carries no LAST). Then the raw server answers for real with
/// one streamed OK reply unit for the id (the client self-grants its
/// reply stream at submit_stream, so message_seq 1 is deliverable):
/// the request completes exactly once, zero errors. Virtual clock;
/// counts and order only, never elapsed time.
#[test]
fn g17_a_hold_nothing_answer_draws_at_most_two_whole_re_sends_and_the_request_still_completes_once() {
    let client_inner =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let client_addr = client_inner.local_addr();
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let mut client = Session::client(
        LastFlagCount {
            inner: RecordDrop {
                inner: client_inner,
                // Exactly the request's FIRST fragment is swallowed:
                // the raw server can never open an assembly, so its
                // honest answer to whatever arrives is bitmap 0.
                arm_data_nth: Some(1),
                arm_grant_nth: None,
                grant_seen: 0,
                data_seen: 0,
                rx_seen: 0,
                dropped: 0,
                log: std::sync::Mutex::new(Vec::new()),
                reports: std::sync::Mutex::new(Vec::new()),
                arm_cont_offset: None,
                cont_dropped: 0,
                arm_grants_of: None,
                grants_of_dropped: 0,
            },
            last_flags: AtomicUsize::new(0),
        },
        Budget::new(64, 65536),
        raw.local_addr(),
    );

    // Manual handshake against the raw "server" (G6/G16's): no RTT
    // sample is ever seeded, so the client's PTO stays at its floor.
    let ack_body = {
        let mut b = Vec::new();
        encode_frame(
            &Frame::HelloAck {
                session_id: 7,
                version: 2,
                features: 0,
                initial_packet_number: 0,
                time: 0,
                reset_token: 0,
                frame_size: 64512,
            },
            &[],
            &mut b,
        );
        b
    };
    let mut established = false;
    for _ in 0..50 {
        let _ = client.poll(0);
        if client.established() {
            established = true;
            break;
        }
        let dg = build_datagram(FRAME_TYPE_HELLO_ACK, 7, 1, &ack_body);
        raw.send(&dg, &client_addr).unwrap();
    }
    assert!(established, "G17: the manual handshake never established");

    // One fragmented streamed request (96 KiB = 2 fragments at the
    // negotiated 64512-byte frame) with a 20 s deadline: the drive
    // ends long before it.
    const DEADLINE_MS: u64 = 20_000;
    let payload = vec![0x5Au8; 96 * 1024];
    let rid = client
        .submit_stream(0x30, 0, 0, &payload, DEADLINE_MS, 100)
        .expect("G17: submit");

    // 320 ms of virtual time in 20 ms polls: every arriving DATA
    // datagram is answered with the SAME zero bitmap -- hold nothing.
    // Whole re-sends are attributed to the 100 ms window their LAST
    // datagram leaves in (P5's contract window).
    let mut now = 100u64;
    let mut pn = 10u64;
    let mut reports_answered = 0usize;
    let mut per_window: Vec<(u64, usize)> = Vec::new();
    // The submit's own LAST fragment is already on the wire.
    let mut prev_flags = client.bearer_ref().tx_last_flags();
    for _ in 0..16 {
        now += 20;
        let mut buf = [0u8; 65536];
        while let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
            if let Some((h, _)) = decode_datagram(&buf[..n]) {
                if h.type_ == FRAME_TYPE_DATA {
                    let mut fbody = Vec::new();
                    encode_frame(
                        &Frame::AsmReport {
                            request_id: rid,
                            bitmap: 0,
                        },
                        &[],
                        &mut fbody,
                    );
                    let dg = build_datagram(FRAME_TYPE_ASM_REPORT, 7, pn, &fbody);
                    pn += 1;
                    raw.send(&dg, &client_addr).unwrap();
                    reports_answered += 1;
                }
            }
        }
        let _ = client.poll(now);
        let flags = client.bearer_ref().tx_last_flags();
        if flags > prev_flags {
            let win = now / 100;
            match per_window.iter_mut().find(|(w, _)| *w == win) {
                Some((_, c)) => *c += flags - prev_flags,
                None => per_window.push((win, flags - prev_flags)),
            }
            prev_flags = flags;
        }
    }
    assert!(
        reports_answered >= 1,
        "G17: the hold-nothing loop never ran (answers={reports_answered})"
    );
    assert_eq!(
        client.bearer_ref().inner().tx_dropped(),
        1,
        "G17: exactly the first submit fragment was swallowed"
    );
    // The P5 bound in the contract's unit: whole re-sends per request
    // per 100 ms window (at most 2; probe + step-set, both laddered).
    let worst_window = per_window.iter().map(|(_, c)| *c).max().unwrap_or(0);
    assert!(
        (1..=2).contains(&worst_window),
        "G17: repeated hold-nothing answers drew {worst_window} whole re-sends \
         in one 100 ms window (bound: 2; per window: {per_window:?})"
    );

    // The raw server answers for real: one streamed OK reply unit for
    // the id (FIRST|LAST, message_seq 1; the client self-granted its
    // reply stream at submit_stream, so unit 1 is deliverable).
    let body: &[u8; 14] = b"completes-once";
    let mut message = Vec::with_capacity(11 + body.len());
    message.push(STATUS_OK);
    message.extend_from_slice(&0u16.to_le_bytes()); // code 0
    message.extend_from_slice(&rid.to_le_bytes());
    message.extend_from_slice(body);
    let mut fbody = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x07, // FIRST | UNIT_END | LAST: a single-fragment unit
                           // closes the stream (a LAST without UNIT_END is
                           // malformed, reply.rs's check)
        },
        &message,
        &mut fbody,
    );
    pn += 10;
    let dg = build_datagram(FRAME_TYPE_DATA, 7, pn, &fbody);
    raw.send(&dg, &client_addr).unwrap();

    // The reply unit delivers; the stream closes exactly once, and
    // nothing errors anywhere along the drive.
    let mut completions = 0u32;
    let mut got: Vec<u8> = Vec::new();
    for _ in 0..40 {
        now += 20;
        let mut buf = [0u8; 65536];
        while let Ok(Some(_)) = raw.poll_recv(&mut buf) {} // acks
        for ev in client.poll(now) {
            match ev {
                Event::StreamChunk { request_id, reply, .. } if request_id == rid => match reply
                {
                    Reply::Ok { body } | Reply::Chunk { body } => {
                        got.extend_from_slice(&body)
                    }
                    other => panic!("G17: reply piece is an error: {other:?}"),
                },
                Event::Completed { request_id, reply } if request_id == rid => match reply {
                    Reply::Ok { body } => got.extend_from_slice(&body),
                    other => panic!("G17: completion reply is an error: {other:?}"),
                },
                Event::StreamCompleted { request_id, .. } if request_id == rid => {
                    completions += 1;
                }
                Event::TimedOut { .. } => panic!("G17: the request timed out"),
                Event::HandshakeFailed { .. } => panic!("G17: the handshake failed"),
                _ => {}
            }
        }
        if completions > 0 {
            break;
        }
    }
    assert_eq!(
        completions, 1,
        "G17: the stream must complete exactly once"
    );
    assert_eq!(
        got.as_slice(),
        &body[..],
        "G17: the reply unit's body arrived once, whole"
    );
}

/// The idempotent twin of `raw_small_request`: the same one-datagram
/// FIRST|LAST request with the header's idempotent flag set -- the
/// bit the unretained contract's re-run arm reads (REVIEW.md R3).
fn raw_small_request_idempotent(packet_number: u64, request_id: u64, deadline_ms: u64) -> Vec<u8> {
    let mut header = RequestHeader::new(0x30, 0, 0, request_id, deadline_ms, 8, [0u8; 16]);
    header.set_idempotent();
    let mut message = Vec::with_capacity(REQUEST_HEADER_LEN + 8);
    header.encode(&mut message);
    message.extend_from_slice(b"resend!!");
    let mut body = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x03, // FIRST | LAST
        },
        &message,
        &mut body,
    );
    build_datagram(FRAME_TYPE_DATA, 1, packet_number, &body)
}

/// A counting server whose `Limits` the caller sets whole: the dedup
/// window depth and the per-peer dedup budgets (G19/G20 drive those
/// small through `Limits::dedup_*`). Must run before any traffic --
/// the limits configure the table, not a live one.
fn server_with_limits(limits: Limits) -> (Session<BatchIoUring>, SocketAddr, Arc<AtomicUsize>) {
    let bearer =
        support::bind_uring("bearer bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let addr = bearer.local_addr();
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    server.set_limits(limits);
    let calls = Arc::new(AtomicUsize::new(0));
    server.add_handler(Box::new(CountingHandler {
        calls: calls.clone(),
    }));
    (server, addr, calls)
}

/// Send `bytes` (a whole small request) to the server, poll once at
/// `now`, and return the (status, code, request_id) of the one DATA
/// reply that answers it. G18..G20's observation primitive: a re-send
/// of a sequential id is answered from the table -- the stored reply
/// while its entry is held, CODE_REPAIR_UNAVAILABLE unretained
/// (non-idempotent), CODE_ID_EXPIRED past its deadline -- never
/// silence, so the reply names the table's state exactly.
fn probe_reply(
    server: &mut Session<BatchIoUring>,
    raw: &mut BatchIoUring,
    addr: &SocketAddr,
    bytes: &[u8],
    now: u64,
) -> (u8, u16, u64) {
    raw.send(bytes, addr).unwrap();
    let _ = server.poll(now);
    let mut replies = drain_data_replies(raw);
    assert_eq!(
        replies.len(),
        1,
        "exactly one DATA reply answers a whole small request"
    );
    replies.pop().unwrap()
}

/// G18 (REVIEW.md R3): a re-send below the window base and INSIDE its
/// deadline is never answered CODE_ID_EXPIRED. The request's own
/// deadline decides first, and inside it the retention state picks
/// the answer (the unretained contract):
/// - a held entry: the stored reply replays (the handler does not
///   re-run), one ms before the retention bound as well as at the
///   base walk;
/// - no entry, idempotent flag: the op re-runs like any duplicate
///   with nothing held, answered OK, exactly one re-run;
/// - no entry, non-idempotent: refused CODE_REPAIR_UNAVAILABLE
///   ("executed earlier; its reply is no longer held") -- never
///   CODE_ID_EXPIRED -- not recorded, counted in replays_unserved;
/// - past the deadline the request is dead whatever the table holds:
///   CODE_ID_EXPIRED is the only expired answer.
///
/// Raw-socket rig, virtual poll clock; counts and replies only.
#[test]
fn g18_a_resend_below_the_base_inside_its_deadline_is_never_expired() {
    let (mut server, addr, calls) = server_with_limits(Limits {
        max_outstanding_smalls: 4,
        ..Limits::default()
    });
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid = 0x1_0000_0000u64; // session 1, seq 0

    // seq 0: non-idempotent with a deliberately SHORT deadline
    // (t0 + 300 ms): its retention bound -- the deadline plus the
    // skew grace -- is the prune instant phases (b)-(d) drive to.
    let t0 = now_ms();
    let bound = t0 + 300 + OUTBOX_DEADLINE_GRACE_MS;
    let first = raw_small_request(1, rid, t0 + 300);
    raw.send(&first, &addr).unwrap();
    let _ = server.poll(t0);
    assert_eq!(calls.load(Ordering::Relaxed), 1, "seq 0 executed once");
    assert_eq!(drain_data_replies(&mut raw), vec![(STATUS_OK, 0, rid)]);

    // seq 1: one successor, so the base (2) sits past seq 0 -- every
    // re-send below is a BELOW-BASE arrival, and seq 0's entry is
    // retained behind the base (R3: the base no longer prunes).
    raw.send(&raw_small_request(2, 0x1_0000_0001, t0 + 20_000), &addr)
        .unwrap();
    let _ = server.poll(t0 + 10);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(
        drain_data_replies(&mut raw),
        vec![(STATUS_OK, 0, 0x1_0000_0001)]
    );

    // (a) Below the base, inside its deadline, entry held: the stored
    // reply replays verbatim; the handler does not re-run; the answer
    // is OK -- never CODE_ID_EXPIRED.
    let reply = probe_reply(&mut server, &mut raw, &addr, &first, t0 + 50);
    assert_eq!(
        reply,
        (STATUS_OK, 0, rid),
        "a below-base re-send with its entry held replays the stored reply"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2, "the replay did not re-run");

    // (b) One ms before the retention bound the entry is still held:
    // nothing prunes before its bound.
    let reply = probe_reply(&mut server, &mut raw, &addr, &first, bound - 1);
    assert_eq!(reply, (STATUS_OK, 0, rid), "nothing prunes before the bound");
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    // The deadline prune at the bound: a bare poll (the sweep drops
    // the expired below-base front; nothing to answer).
    let _ = server.poll(bound);

    // (c) Below the base, a fresh deadline still ahead, NO entry,
    // NON-idempotent: refused CODE_REPAIR_UNAVAILABLE -- never
    // CODE_ID_EXPIRED -- the handler does not re-run, and the refusal
    // is NOT recorded (counted in replays_unserved).
    let resend = raw_small_request(3, rid, t0 + 20_000);
    let reply = probe_reply(&mut server, &mut raw, &addr, &resend, bound + 10);
    assert_eq!(
        reply,
        (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, rid),
        "an unretained non-idempotent re-send is refused, not expired"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2, "the refusal re-ran nothing");
    assert_eq!(
        server.replays_unserved(),
        1,
        "the refusal is counted in replays_unserved"
    );
    assert_eq!(
        server.dedup_len(),
        1,
        "the refusal is not recorded (only seq 1's entry is held)"
    );

    // (d) The same unretained id, IDEMPOTENT flag: re-runs like any
    // duplicate with nothing held, answered OK, exactly once; the
    // fresh reply is stored again (below the span).
    let idem = raw_small_request_idempotent(4, rid, t0 + 20_000);
    let reply = probe_reply(&mut server, &mut raw, &addr, &idem, bound + 20);
    assert_eq!(reply, (STATUS_OK, 0, rid), "the idempotent re-send re-runs");
    assert_eq!(calls.load(Ordering::Relaxed), 3, "exactly one re-run");
    assert_eq!(server.dedup_len(), 2, "the re-run's reply is stored again");

    // (e) Past its own deadline the request is DEAD whatever the
    // table holds: the same idempotent datagram re-sent past
    // deadline + grace is CODE_ID_EXPIRED (the only expired answer)
    // although the re-run's entry is still held.
    let reply = probe_reply(&mut server, &mut raw, &addr, &idem, t0 + 21_001);
    assert_eq!(reply, (STATUS_ERROR, CODE_ID_EXPIRED, rid));
    assert_eq!(
        calls.load(Ordering::Relaxed),
        3,
        "the dead request never re-runs"
    );
}

/// G19 (REVIEW.md R3): a NON-idempotent request re-sent after its
/// entry was EVICTED executes exactly once. The eviction is one of
/// the two per-peer budgets, driven small through `Limits` (the
/// entry cap in phase A, the held-bytes cap in phase B -- the
/// handler's reply is 4 bytes, so the byte cap is exact); the re-send
/// inside its deadline is answered CODE_REPAIR_UNAVAILABLE -- never
/// CODE_ID_EXPIRED -- and the execution count never moves: the
/// exactly-once contract survives the eviction. The survivors replay
/// (oldest evicted first), so the order is read on the wire too.
/// Raw-socket rig, virtual clock; counts and replies only.
#[test]
fn g19_a_non_idempotent_resend_after_budget_eviction_executes_exactly_once() {
    // Phase A: the per-peer ENTRY budget (cap 2, bytes unlimited).
    let (mut server, addr, calls) = server_with_limits(Limits {
        max_outstanding_smalls: 4,
        dedup_max_entries_per_peer: 2,
        dedup_bytes_per_peer: 0,
        ..Limits::default()
    });
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let t0 = now_ms();
    let mut first = None;
    for seq in 0..5u64 {
        let rid = (1u64 << 32) | seq;
        let bytes = raw_small_request(seq + 1, rid, t0 + 10_000);
        if seq == 0 {
            first = Some(bytes.clone());
        }
        raw.send(&bytes, &addr).unwrap();
        let _ = server.poll(t0 + seq * 10);
        assert_eq!(calls.load(Ordering::Relaxed), (seq + 1) as usize);
        assert_eq!(drain_data_replies(&mut raw), vec![(STATUS_OK, 0, rid)]);
    }
    // The cap evicted the OLDEST three (seqs 0, 1, 2) and holds
    // {3, 4}. A re-send of the evicted seq 0 INSIDE its deadline:
    let first = first.expect("seq 0's datagram");
    let reply = probe_reply(&mut server, &mut raw, &addr, &first, t0 + 1_000);
    assert_eq!(
        reply,
        (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, 1u64 << 32),
        "the budget-evicted re-send is refused unretained, not expired"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        5,
        "G19: executed exactly once -- the eviction re-ran nothing"
    );
    // The order, read through the wire: seq 1 is gone too, seq 2
    // gone, the newest two replay.
    let reply = probe_reply(
        &mut server,
        &mut raw,
        &addr,
        &raw_small_request(20, 0x1_0000_0001, t0 + 10_000),
        t0 + 1_010,
    );
    assert_eq!(reply, (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, 0x1_0000_0001));
    let reply = probe_reply(
        &mut server,
        &mut raw,
        &addr,
        &raw_small_request(21, 0x1_0000_0002, t0 + 10_000),
        t0 + 1_020,
    );
    assert_eq!(reply, (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, 0x1_0000_0002));
    let reply = probe_reply(
        &mut server,
        &mut raw,
        &addr,
        &raw_small_request(22, 0x1_0000_0003, t0 + 10_000),
        t0 + 1_030,
    );
    assert_eq!(
        reply,
        (STATUS_OK, 0, 0x1_0000_0003),
        "the newest entries survive the cap and replay"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        5,
        "no probe re-ran anything"
    );

    // Phase B: the per-peer BYTE budget (the handler's 4-byte reply;
    // the cap is exactly two entries' bytes, 0 = entries unlimited).
    let (mut server, addr, calls) = server_with_limits(Limits {
        max_outstanding_smalls: 4,
        dedup_max_entries_per_peer: 0,
        dedup_bytes_per_peer: 8,
        ..Limits::default()
    });
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    for seq in 0..3u64 {
        let rid = (1u64 << 32) | seq;
        raw.send(&raw_small_request(seq + 1, rid, t0 + 10_000), &addr)
            .unwrap();
        let _ = server.poll(t0 + 2_000 + seq * 10);
        assert_eq!(calls.load(Ordering::Relaxed), (seq + 1) as usize);
        assert_eq!(drain_data_replies(&mut raw), vec![(STATUS_OK, 0, rid)]);
    }
    // 3 x 4 bytes = 12 > 8: seq 0's entry was evicted at the third
    // record; {1, 2} hold exactly the cap. The evicted id re-sent
    // inside its deadline is refused, executed exactly once; its
    // neighbour replays.
    let reply = probe_reply(
        &mut server,
        &mut raw,
        &addr,
        &raw_small_request(30, 1u64 << 32, t0 + 10_000),
        t0 + 2_100,
    );
    assert_eq!(
        reply,
        (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, 1u64 << 32),
        "the byte-budget-evicted re-send is refused unretained"
    );
    let reply = probe_reply(
        &mut server,
        &mut raw,
        &addr,
        &raw_small_request(31, 0x1_0000_0001, t0 + 10_000),
        t0 + 2_110,
    );
    assert_eq!(reply, (STATUS_OK, 0, 0x1_0000_0001));
    assert_eq!(
        calls.load(Ordering::Relaxed),
        3,
        "G19: the byte-budget eviction re-ran nothing"
    );
}

/// G20 (REVIEW.md R3): retention evicts at the deadline bound and at
/// each per-peer budget, OLDEST first, and NEVER before its bound.
/// Every bound is probed at every step: a re-send of the oldest seq
/// answers with the stored reply while its entry is held and with
/// CODE_REPAIR_UNAVAILABLE the poll after its eviction, so the
/// eviction INSTANT is pinned, not just the end state -- at the entry
/// cap and the byte cap the eviction lands exactly when the budget
/// first binds (the probe replays at occupancy == cap), and at the
/// staggered deadline bounds each entry leaves at its own bound, one
/// per bound, in seq order. Counts and replies only; virtual clock.
#[test]
fn g20_retention_evicts_at_each_bound_oldest_first_and_never_before() {
    let t0 = now_ms();

    // (a) The per-peer ENTRY budget (cap 3): the probe of seq 0
    // replays at occupancies 1, 2 and 3 (the cap binds only when it
    // is EXCEEDED) and is refused exactly when the 4th entry lands.
    let (mut server, addr, calls) = server_with_limits(Limits {
        max_outstanding_smalls: 4,
        dedup_max_entries_per_peer: 3,
        dedup_bytes_per_peer: 0,
        ..Limits::default()
    });
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let rid0 = 1u64 << 32;
    for seq in 0..4u64 {
        let rid = (1u64 << 32) | seq;
        raw.send(&raw_small_request(seq + 1, rid, t0 + 30_000), &addr)
            .unwrap();
        let _ = server.poll(t0 + seq * 10);
        assert_eq!(drain_data_replies(&mut raw), vec![(STATUS_OK, 0, rid)]);
        let expect = if seq < 3 {
            (STATUS_OK, 0, rid0)
        } else {
            (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, rid0)
        };
        let reply = probe_reply(
            &mut server,
            &mut raw,
            &addr,
            &raw_small_request(100 + seq, rid0, t0 + 30_000),
            t0 + seq * 10 + 1,
        );
        assert_eq!(
            reply, expect,
            "entry-cap eviction lands exactly at the 4th entry, never before"
        );
    }
    // The survivors, oldest LAST: seqs 1, 2, 3 replay.
    for seq in 1..4u64 {
        let reply = probe_reply(
            &mut server,
            &mut raw,
            &addr,
            &raw_small_request(110 + seq, (1u64 << 32) | seq, t0 + 30_000),
            t0 + 50 + seq,
        );
        assert_eq!(reply, (STATUS_OK, 0, (1u64 << 32) | seq));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 4, "no probe re-ran anything");

    // (b) The per-peer BYTE budget (12 bytes = exactly three of the
    // handler's 4-byte replies): the same pin at the byte bound.
    let (mut server, addr, calls) = server_with_limits(Limits {
        max_outstanding_smalls: 4,
        dedup_max_entries_per_peer: 0,
        dedup_bytes_per_peer: 12,
        ..Limits::default()
    });
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    for seq in 0..4u64 {
        let rid = (1u64 << 32) | seq;
        raw.send(&raw_small_request(seq + 1, rid, t0 + 30_000), &addr)
            .unwrap();
        let _ = server.poll(t0 + 1_000 + seq * 10);
        assert_eq!(drain_data_replies(&mut raw), vec![(STATUS_OK, 0, rid)]);
        let expect = if seq < 3 {
            (STATUS_OK, 0, rid0)
        } else {
            (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, rid0)
        };
        let reply = probe_reply(
            &mut server,
            &mut raw,
            &addr,
            &raw_small_request(120 + seq, rid0, t0 + 30_000),
            t0 + 1_000 + seq * 10 + 1,
        );
        assert_eq!(
            reply, expect,
            "byte-cap eviction lands exactly when 16 bytes exceed 12, never before"
        );
    }
    for seq in 1..4u64 {
        let reply = probe_reply(
            &mut server,
            &mut raw,
            &addr,
            &raw_small_request(130 + seq, (1u64 << 32) | seq, t0 + 30_000),
            t0 + 1_050 + seq,
        );
        assert_eq!(reply, (STATUS_OK, 0, (1u64 << 32) | seq));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 4, "no probe re-ran anything");

    // (c) The DEADLINE bound, staggered in seq order (the oldest
    // expires first): each entry leaves at its own bound -- one per
    // bare prune poll -- and nothing leaves before its bound. The
    // bound is deadline + OUTBOX_DEADLINE_GRACE_MS (the skew grace).
    let (mut server, addr, calls) = server_with_limits(Limits {
        max_outstanding_smalls: 4,
        ..Limits::default()
    });
    let mut raw =
        support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let deadlines = [300u64, 400, 500, 30_000];
    for (seq, &d) in deadlines.iter().enumerate() {
        let rid = (1u64 << 32) | seq as u64;
        raw.send(&raw_small_request(seq as u64 + 1, rid, t0 + d), &addr)
            .unwrap();
        let _ = server.poll(t0 + seq as u64 * 10); // inside its own deadline
        assert_eq!(drain_data_replies(&mut raw), vec![(STATUS_OK, 0, rid)]);
    }
    // Before the first bound every entry is held.
    for seq in 0..3u64 {
        let reply = probe_reply(
            &mut server,
            &mut raw,
            &addr,
            &raw_small_request(140 + seq, (1u64 << 32) | seq, t0 + 30_000),
            t0 + 300 + OUTBOX_DEADLINE_GRACE_MS - 1,
        );
        assert_eq!(
            reply,
            (STATUS_OK, 0, (1u64 << 32) | seq),
            "nothing prunes before its bound"
        );
    }
    // At each bound exactly the expired front leaves; the probe of
    // the pruned seq is refused, its successor still replays.
    for seq in 0..3u64 {
        let bound = t0 + 300 + seq * 100 + OUTBOX_DEADLINE_GRACE_MS;
        let _ = server.poll(bound); // the prune poll (nothing to answer)
        let reply = probe_reply(
            &mut server,
            &mut raw,
            &addr,
            &raw_small_request(150 + seq, (1u64 << 32) | seq, t0 + 30_000),
            bound + 10,
        );
        assert_eq!(
            reply,
            (STATUS_ERROR, CODE_REPAIR_UNAVAILABLE, (1u64 << 32) | seq),
            "the entry pruned at its own bound, oldest first"
        );
        let next = seq + 1;
        let keep = t0 + 300 + next * 100 + OUTBOX_DEADLINE_GRACE_MS;
        assert!(
            bound + 20 < keep,
            "the successor's probe lands before its own bound"
        );
        let reply = probe_reply(
            &mut server,
            &mut raw,
            &addr,
            &raw_small_request(160 + seq, (1u64 << 32) | next, t0 + 30_000),
            bound + 20,
        );
        assert_eq!(reply, (STATUS_OK, 0, (1u64 << 32) | next));
    }
    // The far-deadline entry survives all three bounds.
    let reply = probe_reply(
        &mut server,
        &mut raw,
        &addr,
        &raw_small_request(170, 0x1_0000_0003, t0 + 30_000),
        t0 + 300 + 3 * 100 + OUTBOX_DEADLINE_GRACE_MS + 30,
    );
    assert_eq!(reply, (STATUS_OK, 0, 0x1_0000_0003));
    assert_eq!(calls.load(Ordering::Relaxed), 4, "no probe re-ran anything");
}

/// G21 (REVIEW.md R15, R2): a SMALL request -- one datagram, the
/// latency class -- whose datagram is swallowed on an otherwise
/// silent flow (nothing else in flight, the ACK frontier cannot
/// move, so the packet threshold never declares loss) is re-sent by
/// time alone: the session's PTO (`resend_stalled_small`,
/// recovery.rs). Zero re-sends leave before the interval: the
/// first TX after the swallow is the first PTO fire's re-send,/// chased by the RESEND in the same fire (one DATA + one RESEND per
/// fire). The loss is held permanent for the request and its first
/// three re-sends (bounded repeats: exactly three re-sends inside
/// the armed window), then the arm opens, the fourth re-send lands,/// the handler runs exactly once, and the answer arrives exactly
/// once -- the server replays the chase's duplicate reply, which
/// the client must drop. The assertions are counts and wire order;
/// the one elapsed-time check is a lower bound (a fire cannot
/// precede its interval), read against `pto_us()` as it stood at
/// submit.
#[test]
fn g21_lost_small_request_on_a_quiet_flow_is_resent_by_time_alone() {
    let client_bearer =
        support::bind_uring("client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let (mut server, addr, calls) = server_with_counter_bearer(support::bind_uring(
        "server bind",
        "127.0.0.1:0".parse().unwrap(),
        65536,
    ));
    let mut client = Session::client(
        RecordDrop {
            inner: client_bearer,
            arm_data_nth: None,
            arm_grant_nth: None,
            grant_seen: 0,
            data_seen: 0,
            rx_seen: 0,
            dropped: 0,
            log: std::sync::Mutex::new(Vec::new()),
            reports: std::sync::Mutex::new(Vec::new()),
            arm_cont_offset: None,
            cont_dropped: 0,
            arm_grants_of: None,
            grants_of_dropped: 0,
        },
        Budget::new(64, 65536),
        addr,
    );
    support::drive_handshake(&mut client, &mut server);

    // One small request, then silence: its only datagram is the 1st
    // TX DATA and it is swallowed. Nothing else is in flight, so no
    // ack can ever move the frontier -- the packet threshold is
    // structurally silent, the PTO is the only detector.
    client.bearer_ref_mut().arm_data_nth = Some(1);
    let rid = client
        .submit_small(0x30, 0, 0, b"ping", 60_000, now_ms(), false)
        .expect("G21: submit");
    let interval_us = client.pto_us();
    let t0 = Instant::now();

    // Hold the loss permanent until four DATA datagrams (the request
    // plus three PTO re-sends) have been swallowed, then open the
    // wire for the fourth re-send.
    let mut completed = 0usize;
    let mut first_fire_us: Option<u128> = None;
    wait_for(
        || {
            {
                let b = client.bearer_ref_mut();
                if b.dropped < 4 {
                    b.arm_data_nth = Some(b.data_seen + 1);
                } else {
                    b.arm_data_nth = None;
                }
            }
            let _ = server.poll(now_ms());
            if first_fire_us.is_none()
                && client
                    .bearer_ref()
                    .frames()
                    .iter()
                    .any(|&(rx, t)| !rx && t == FRAME_TYPE_RESEND)
            {
                first_fire_us = Some(t0.elapsed().as_micros());
            }
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::Completed { request_id, reply } if request_id == rid => match reply {
                        Reply::Ok { body } => {
                            assert_eq!(body.as_ref(), b"done", "G21: the handler's answer");
                            completed += 1;
                        }
                        other => panic!("G21: completion reply is an error: {other:?}"),
                    },
                    Event::TimedOut { .. } => panic!("G21: the request timed out"),
                    Event::HandshakeFailed { .. } => panic!("G21: the handshake failed"),
                    _ => {}
                }
            }
            completed > 0
        },
        Duration::from_secs(5),
        "G21: the small request never completed",
    );

    // Completion and execution are singular, whatever the chase
    // replayed.
    assert_eq!(completed, 1, "G21: the request completes exactly once");
    assert_eq!(calls.load(Ordering::Relaxed), 1, "G21: the handler ran exactly once");

    // The single loss held for exactly the request plus three
    // re-sends; the wire agrees: one re-send + one chase per fire.
    assert_eq!(client.bearer_ref().tx_dropped(), 4, "G21: the request and three re-sends were swallowed");
    let frames = client.bearer_ref().frames();
    let tx_data = frames
        .iter()
        .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_DATA)
        .count();
    let tx_resend = frames
        .iter()
        .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_RESEND)
        .count();
    assert_eq!(tx_resend, 4, "G21: one RESEND chase per PTO fire: {frames:?}");
    assert_eq!(
        tx_data,
        tx_resend + 1,
        "G21: exactly one re-send per fire plus the swallowed request: {frames:?}"
    );
    let first_resend = frames
        .iter()
        .position(|&(rx, t)| !rx && t == FRAME_TYPE_RESEND)
        .expect("G21: a RESEND left (the PTO fired)");
    // The fire's re-send shares the fire with its chase (the DATA
    // precedes the RESEND on the wire), so before the first RESEND
    // there are exactly TWO TX DATA: the swallowed request and the
    // first fire's re-send. More would mean a re-send raced ahead of
    // the fire.
    assert_eq!(
        frames[..first_resend]
            .iter()
            .filter(|&&(rx, t)| !rx && t == FRAME_TYPE_DATA)
            .count(),
        2,
        "G21: the swallowed request and the first fire's re-send, nothing else, precede the first chase: {frames:?}"
    );

    // The first fire cannot precede its interval: `pto_us()` read at
    // submit is the interval in force (no ack ever arrived to reset
    // it, and the backoff only doubles after a fire).
    let first_fire_us = first_fire_us.expect("G21: the first fire was observed");
    assert!(
        first_fire_us >= interval_us as u128,
        "G21: the first re-send left before its PTO interval ({first_fire_us} us < {interval_us} us)"
    );
}

/// G22: idempotent duplicate streamed request while the peer's outbox is
/// at `peer_max_streams`:
/// - Re-sending the active request `rid_1` keeps its active outbox
///   stream without re-running the handler, double-counting against
///   `peer_max_streams`, or returning `"stream replay mismatch"`.
/// - Sending a different idempotent request `rid_2` while `rid_1` holds
///   the peer's single stream slot refuses with `CODE_RESOURCE_EXHAUSTED`
///   (`"too many streams"`) and does NOT permanently cache that
///   transient refusal in dedup.
/// - Once `rid_1`'s outbox is retired (via deadline + grace), re-sending
///   `rid_2` succeeds and opens a stream instead of replaying the cached
///   refusal.
#[test]
fn g22_idempotent_stream_retry_at_peer_max_streams() {
    use shinkansen::rpc::dispatch::CODE_RESOURCE_EXHAUSTED;

    let server_bearer =
        support::bind_uring("server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let addr = server_bearer.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(256, 1 << 20));
    server.set_limits(Limits {
        peer_max_streams: 1,
        ..Limits::default()
    });
    let calls = Arc::new(AtomicUsize::new(0));
    server.add_handler(Box::new(BigReplyHandler {
        calls: calls.clone(),
    }));

    let mut raw = support::bind_uring("raw client", "127.0.0.1:0".parse().unwrap(), 65536);

    let mk_idem_big_req = |pkt: u64, rid: u64, deadline_ms: u64| -> Vec<u8> {
        let mut header = RequestHeader::new(0x31, 0, 0, rid, deadline_ms, 8, [0u8; 16]);
        header.set_idempotent();
        let mut message = Vec::with_capacity(REQUEST_HEADER_LEN + 8);
        header.encode(&mut message);
        message.extend_from_slice(b"bigget!!");
        let mut body = Vec::new();
        encode_frame(
            &Frame::Data {
                stream_id: 1,
                message_seq: 1,
                offset: 0,
                size: message.len() as u32,
                flags: 0x03, // FIRST | LAST
            },
            &message,
            &mut body,
        );
        build_datagram(FRAME_TYPE_DATA, 1, pkt, &body)
    };

    let t0 = now_ms();
    let rid_1: u64 = 0x1_0000_0000;
    let rid_2: u64 = 0x1_0000_0001;
    let req_1 = mk_idem_big_req(1, rid_1, t0 + 400);
    let req_2 = mk_idem_big_req(2, rid_2, t0 + 20_000);

    // 1. First request opens the peer's sole outbox slot.
    raw.send(&req_1, &addr).unwrap();
    let _ = server.poll(t0);
    assert_eq!(server.stream_outboxes(), 1, "G22: rid_1 opens outbox");
    assert_eq!(calls.load(Ordering::Relaxed), 1, "G22: rid_1 ran once");

    // 2. Duplicate of active idempotent streamed request while at cap:
    //    must keep the active stream, not re-run the handler, and send
    //    no error reply ("stream replay mismatch" or otherwise).
    raw.send(&req_1, &addr).unwrap();
    let _ = server.poll(t0 + 5);
    assert_eq!(server.stream_outboxes(), 1, "G22: rid_1 outbox preserved");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "G22: duplicate of active stream must not re-run handler"
    );
    let dup_replies = drain_data_replies(&mut raw);
    assert!(
        dup_replies.is_empty(),
        "G22: duplicate of active stream must not emit error reply: {dup_replies:?}"
    );

    // 3. Different idempotent request while outbox is full: refused with
    //    CODE_RESOURCE_EXHAUSTED ("too many streams"), not "stream replay
    //    mismatch", and NOT cached in dedup.
    raw.send(&req_2, &addr).unwrap();
    let _ = server.poll(t0 + 10);
    assert_eq!(server.stream_outboxes(), 1, "G22: cap still held by rid_1");
    assert_eq!(calls.load(Ordering::Relaxed), 2, "G22: rid_2 ran once");
    let mut refused_bodies = Vec::new();
    let mut buf = vec![0u8; 65536];
    let deadline = Instant::now() + Duration::from_millis(200);
    while Instant::now() < deadline {
        if let Ok(Some((n, _))) = raw.poll_recv(&mut buf) {
            if let Some((h, body)) = decode_datagram(&buf[..n]) {
                if h.type_ == FRAME_TYPE_DATA {
                    if let Some((_f, payload)) = decode_body(h.type_, body) {
                        if payload.len() >= 11 {
                            let status = payload[0];
                            let code = u16::from_le_bytes([payload[1], payload[2]]);
                            let rid = u64::from_le_bytes(payload[3..11].try_into().unwrap());
                            let msg = payload[11..].to_vec();
                            refused_bodies.push((status, code, rid, msg));
                            break;
                        }
                    }
                }
            }
        }
    }
    assert_eq!(refused_bodies.len(), 1, "G22: one refusal reply for rid_2");
    let (status, code, rid, msg) = &refused_bodies[0];
    assert_eq!((*status, *code, *rid), (STATUS_ERROR, CODE_RESOURCE_EXHAUSTED, rid_2));
    assert_eq!(
        std::str::from_utf8(msg).unwrap_or("<non-utf8>"),
        "too many streams",
        "G22: refusal body must be 'too many streams', never 'stream replay mismatch'"
    );

    // 4. Retire rid_1's outbox past its deadline + grace, then retry
    //    rid_2: because the transient refusal was NOT cached, rid_2
    //    re-executes and opens its own outbox stream.
    let after_expiry = t0 + 400 + OUTBOX_DEADLINE_GRACE_MS + 1;
    let _ = server.poll(after_expiry);
    assert_eq!(server.stream_outboxes(), 0, "G22: rid_1 outbox retired");

    raw.send(&req_2, &addr).unwrap();
    let _ = server.poll(after_expiry + 1);
    assert_eq!(
        server.stream_outboxes(),
        1,
        "G22: rid_2 retry must succeed and open outbox (transient refusal not cached)"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3, "G22: rid_2 re-ran on retry");
}

/// G23: a duplicate of an in-flight (pending) idempotent request with
/// the same `(peer, request_id)` must NOT re-execute the handler (the
/// prior request is already executing on the server, e.g. an NVMe read
/// under a PTO retransmit).
#[test]
fn g23_duplicate_pending_idempotent_request_does_not_rerun() {
    struct PendingCounter {
        calls: Arc<AtomicUsize>,
    }
    impl RpcHandler for PendingCounter {
        fn name(&self) -> &'static str {
            "pending_counter"
        }
        fn tag(&self) -> u8 {
            0x34
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            self.calls.fetch_add(1, Ordering::Relaxed);
            HandlerOutcome::Pending
        }
    }

    let bearer = support::bind_uring("bearer bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let addr = bearer.local_addr();
    let mut server = Session::server(bearer, Budget::new(64, 4096));
    let calls = Arc::new(AtomicUsize::new(0));
    server.add_handler(Box::new(PendingCounter {
        calls: calls.clone(),
    }));
    let mut raw = support::bind_uring("raw bind", "127.0.0.1:0".parse().unwrap(), 65536);

    let t0 = now_ms();
    let rid = 0x1_0000_0000u64;
    let make_req = |pkt: u64| {
        let mut header = RequestHeader::new(0x34, 0, 0, rid, t0 + 10_000, 4, [0u8; 16]);
        header.set_idempotent();
        let mut msg = Vec::with_capacity(REQUEST_HEADER_LEN + 4);
        header.encode(&mut msg);
        msg.extend_from_slice(b"test");
        let mut body = Vec::new();
        encode_frame(
            &Frame::Data {
                stream_id: 1,
                message_seq: 1,
                offset: 0,
                size: msg.len() as u32,
                flags: 0x03,
            },
            &msg,
            &mut body,
        );
        build_datagram(FRAME_TYPE_DATA, 1, pkt, &body)
    };

    raw.send(&make_req(1), &addr).unwrap();
    let _ = server.poll(t0);
    assert_eq!(calls.load(Ordering::Relaxed), 1, "G23: first request runs handler");
    assert_eq!(server.pending_count(), 1, "G23: request is pending");

    let unserved_before = server.replays_unserved();
    raw.send(&make_req(2), &addr).unwrap();
    let _ = server.poll(t0 + 1);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "G23: duplicate pending idempotent request must not re-run handler"
    );
    assert_eq!(
        server.replays_unserved(),
        unserved_before + 1,
        "G23: duplicate pending idempotent request must be counted in replays_unserved"
    );
}
