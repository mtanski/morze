//! Lane event ring end-to-end: the always-compiled-in, off-by-default
//! diagnostic trace, wired through a REAL io_uring lane.
//!
//! One ring per lane, shared by the server session and its bearer:
//! request-window decisions (session) and send/refuse events (bearer,
//! session flush) land on one timeline, a dump reads them back in
//! insertion order, and the scope filter narrows a live dump to one
//! request id. Drives real sessions on real bearers over loopback
//! with the wall clock, like the lane does (stall_repro's shape).

mod support;

use reactor_core::trace::{Ev, Rec, TraceRing};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::Session;
use shinkansen::config::{ASSEMBLY_EXPIRY_GRACE_MS, FRAME_BYTES_BLK};
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Answers every request with an OK reply of `reply_len` bytes
/// (stall_repro's Echo handler shape).
struct Echo {
    reply_len: usize,
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl RpcHandler for Echo {
    fn name(&self) -> &'static str {
        "echo"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _ = req;
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; self.reply_len]))
    }
}

struct Client {
    session: Session<BatchIoUring>,
    in_flight: Vec<u64>,
    answered: usize,
    errors: usize,
    timed_out: usize,
}

impl Client {
    fn finish(&mut self, request_id: u64, ok: bool) {
        if let Some(pos) = self.in_flight.iter().position(|&id| id == request_id) {
            self.in_flight.remove(pos);
            if ok {
                self.answered += 1;
            } else {
                self.errors += 1;
            }
        }
    }
}

/// Poll the server once, then every client once.
fn round(server: &mut Session<BatchIoUring>, clients: &mut [Client], now_ms: u64) {
    let _ = server.poll(now_ms);
    for c in clients.iter_mut() {
        let mut stream_err: Option<u64> = None;
        for ev in c.session.poll(now_ms) {
            match ev {
                Event::Completed { request_id, reply } => {
                    let ok = matches!(reply, Reply::Ok { .. });
                    c.finish(request_id, ok);
                }
                Event::StreamChunk { request_id, reply, .. } => {
                    if let Reply::Err { .. } = reply {
                        stream_err = Some(request_id);
                    }
                }
                Event::StreamCompleted { request_id, .. } => {
                    let ok = stream_err != Some(request_id);
                    c.finish(request_id, ok);
                    if !ok {
                        stream_err = None;
                    }
                }
                Event::Answered { .. } => {}
                Event::TimedOut { request_id } => {
                    if let Some(pos) = c.in_flight.iter().position(|&id| id == request_id) {
                        c.in_flight.remove(pos);
                        c.timed_out += 1;
                    }
                }
                Event::HandshakeFailed { reason } => {
                    panic!("unexpected handshake failure: {reason:?}");
                }
            }
        }
    }
}

fn refill(clients: &mut [Client], body: &[u8], inflight: usize, deadline_ms: u64, now_ms: u64) {
    for c in clients.iter_mut() {
        while c.in_flight.len() < inflight {
            match c.session.submit_stream(0x10, 0, 0, body, deadline_ms, now_ms) {
                Ok(id) => c.in_flight.push(id),
                Err(_) => break,
            }
        }
    }
}

/// A server session + bearer with `ring` attached to both, and
/// `clients_n` clients driven through the handshake against it.
fn topology(
    ring: &Arc<TraceRing>,
    reply_len: usize,
    clients_n: usize,
) -> (Session<BatchIoUring>, Vec<Client>) {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let server_addr = server_bearer.local_addr();
    let mut server = Session::server(server_bearer, Budget::new(256, 1 << 20));
    server.add_handler(Box::new(Echo {
        reply_len,
        calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    }));
    // ONE ring object on both halves of the server lane.
    server.set_trace(Arc::clone(ring));
    server.bearer_ref_mut().set_trace(Arc::clone(ring));

    let mut clients: Vec<Client> = Vec::new();
    for _ in 0..clients_n {
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
        let mut session =
            Session::client(bearer, Budget::new(64, 65536), server_addr);
        support::drive_handshake(&mut session, &mut server);
        clients.push(Client {
            session,
            in_flight: Vec::new(),
            answered: 0,
            errors: 0,
            timed_out: 0,
        });
    }
    (server, clients)
}

/// Drive `total` fragmented requests to their answers, with the same
/// no-progress guard stall_repro uses (a lost fragment legitimately
/// costs one assembly-expiry grace; more than that is a wedge).
fn run_exchange(
    server: &mut Session<BatchIoUring>,
    clients: &mut [Client],
    total: usize,
) -> usize {
    let start = Instant::now();
    let mut now_ms = 0u64;
    let body = vec![0xABu8; FRAME_BYTES_BLK + 1024];
    refill(clients, &body, 16, now_ms + 10_000, now_ms);
    let stall_after = Duration::from_millis(ASSEMBLY_EXPIRY_GRACE_MS * 3);
    let mut last_progress = (0usize, Instant::now());
    loop {
        now_ms = start.elapsed().as_millis() as u64;
        round(server, clients, now_ms);
        refill(clients, &body, 16, now_ms + 10_000, now_ms);
        let answered: usize = clients.iter().map(|c| c.answered).sum();
        let errors: usize = clients.iter().map(|c| c.errors).sum();
        let done = answered + errors;
        if answered >= total {
            return answered;
        }
        if done > last_progress.0 {
            last_progress = (done, Instant::now());
        }
        let in_flight_now: usize = clients.iter().map(|c| c.in_flight.len()).sum();
        if in_flight_now > 0 && last_progress.1.elapsed() > stall_after {
            panic!(
                "wedged: answered={answered} errors={errors} total={total} \
                 in_flight={in_flight_now}"
            );
        }
    }
}

fn all_records(ring: &TraceRing) -> Vec<(u64, Rec)> {
    ring.iter().collect()
}

#[test]
fn trace_off_is_inert_and_empty() {
    let ring = Arc::new(TraceRing::new(0, 14));
    let (mut server, mut clients) = topology(&ring, 16, 4);
    // Level stays 0: attached but inert.
    assert_eq!(ring.level.load(Ordering::Relaxed), 0);
    let answered = run_exchange(&mut server, &mut clients, 200);
    let timed_out: usize = clients.iter().map(|c| c.timed_out).sum();
    assert!(answered >= 200, "every request is answered");
    assert_eq!(timed_out, 0);
    assert!(ring.is_empty(), "level 0 must record nothing");
    assert_eq!(ring.len(), 0);
    assert_eq!(all_records(&ring).len(), 0);
}

#[test]
fn trace_zooms_into_one_request() {
    let ring = Arc::new(TraceRing::new(0, 14));
    let (mut server, mut clients) = topology(&ring, 16, 4);
    // Zoom before any traffic: level 3 = Win and below, scope narrowed
    // to request ids whose low byte is 0x11.
    ring.level.store(Ev::Win as u8, Ordering::Relaxed);
    ring.scope_mask.store(0xFF, Ordering::Relaxed);
    ring.scope_val.store(0x11, Ordering::Relaxed);
    let answered = run_exchange(&mut server, &mut clients, 200);
    assert!(answered >= 200);
    let records = all_records(&ring);
    assert!(!records.is_empty(), "the zoomed exchange must record");
    // 200 requests over 4 clients means some client passes seq 17
    // (rid & 0xFF == 0x11), and the session gates it -- parked or
    // processed, every Win decision lands here.
    for (seq, r) in &records {
        assert_eq!(r.rid & 0xFF, 0x11, "seq {seq}: unmasked rid escaped the scope filter");
    }
    assert!(
        records.iter().all(|(_, r)| r.ev == Ev::Win as u8),
        "at level Win only the session's window decisions (rid-bearing) pass the scope filter"
    );
    for (seq, r) in records.iter().take(5) {
        println!("{}", ring.format(*seq, *r));
    }
}

#[test]
fn trace_ring_is_shared_across_bearer_and_session() {
    let ring = Arc::new(TraceRing::new(0, 14));
    // The 200000-byte reply shape (stall_repro's Echo handler): the
    // session streams it fragmented (all datagrams within the UDP
    // payload bound), so the refusal for the Tx record is driven at
    // the bearer's send_batch below -- a datagram the kernel refuses
    // at completion (broadcast destination without SO_BROADCAST:
    // EACCES), which is exactly what the reap Tx site records.
    let (mut server, mut clients) = topology(&ring, 200_000, 1);
    assert!(
        Arc::ptr_eq(server.bearer_ref().trace_ring().unwrap(), &ring),
        "the bearer holds the SAME Arc the session was given"
    );
    // Level 0 on the shared ring = off on both halves.
    assert_eq!(ring.level.load(Ordering::Relaxed), 0);
    let answered = run_exchange(&mut server, &mut clients, 1);
    assert!(answered >= 1, "the oversize reply is streamed and answered");
    assert!(ring.is_empty(), "level 0 recorded nothing during the exchange");

    // Now turn the shared ring on and drive a send_batch refusal.
    ring.level.store(Ev::Tx as u8, Ordering::Relaxed);
    let probe = [0x42u8; 64];
    let refused: SocketAddr = "255.255.255.255:9".parse().unwrap();
    let n = server
        .bearer_ref_mut()
        .send_batch(&[(refused, &probe)])
        .expect("send_batch accepts the datagram into a TX slot");
    assert_eq!(n, 1);
    server.bearer_ref_mut().submit_tx().unwrap();
    // Reap until the kernel's refusal CQE lands beside `tx_failed`.
    // Use reap_foreign() so a trailing datagram in `ready` from
    // run_exchange cannot skip reap(), and wait briefly if the async
    // SendMsg completion is still in flight.
    let deadline = Instant::now() + Duration::from_secs(2);
    while server.bearer_ref().tx_failed().0 < 1 && Instant::now() < deadline {
        server.bearer_ref_mut().reap_foreign().unwrap();
        if server.bearer_ref().tx_failed().0 < 1 {
            let _ = server.bearer_ref_mut().wait_for_completion(10_000);
        }
    }
    assert!(
        server.bearer_ref().tx_failed().0 >= 1,
        "the send_batch refusal must increment tx_failed"
    );
    let tx: Vec<(u64, Rec)> = all_records(&ring)
        .into_iter()
        .filter(|(_, r)| r.ev == Ev::Tx as u8)
        .collect();
    assert!(!tx.is_empty(), "the send_batch refusal must leave a Tx record");
    for (seq, r) in &tx {
        println!("{}", ring.format(*seq, *r));
    }
}

#[test]
fn iter_yields_insertion_order_after_wrap() {
    let ring = TraceRing::new(0, 6); // capacity 64
    assert_eq!(ring.capacity(), 64);
    ring.level.store(Ev::Limit as u8, Ordering::Relaxed);
    for i in 0..200u64 {
        reactor_core::trace!(ring, Ev::Win, i, 0, 0);
    }
    assert_eq!(ring.len(), 64);
    let seqs: Vec<u64> = ring.iter().map(|(seq, _)| seq).collect();
    assert_eq!(seqs.len(), 64);
    assert!(
        seqs.windows(2).all(|w| w[1] == w[0] + 1),
        "strictly increasing absolute sequence numbers"
    );
    assert_eq!(*seqs.last().unwrap(), 199, "the newest record is seq 199");
}
