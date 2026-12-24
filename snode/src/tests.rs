use super::*;
use crate::lane::{DeferredGet, DeferredPut, InstallEpoch, LaneTask, ListChunks};
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

fn chunk_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    id[0] = b't';
    id[1] = b'o';
    id[2] = b'y';
    id
}

#[test]
fn mem_fs_put_get_list() {
    let fs = MemFs::new();
    let id = chunk_id();
    fs.put(&id, b"payload").unwrap();
    assert_eq!(fs.get(&id).unwrap(), Some(b"payload".to_vec()));
    assert_eq!(fs.list().unwrap(), vec![id]);
}

#[test]
fn list_chunks_paginates_beyond_one_page() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, RpcHandler};
    use std::collections::HashSet;

    fn id_for(i: u128) -> [u8; 16] {
        i.to_le_bytes()
    }
    fn list_req(cursor: u128, limit: u32) -> [u8; 20] {
        let mut buf = [0u8; 20];
        buf[..16].copy_from_slice(&cursor.to_le_bytes());
        buf[16..20].copy_from_slice(&limit.to_le_bytes());
        buf
    }
    fn page_ids(body: &[u8]) -> Vec<[u8; 16]> {
        let count = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
        assert_eq!(body.len(), 4 + count * 16);
        (0..count)
            .map(|i| <[u8; 16]>::try_from(&body[4 + i * 16..4 + (i + 1) * 16]).unwrap())
            .collect()
    }
    fn mk_req(payload: &[u8]) -> shinkansen::rpc::dispatch::Request<'_> {
        shinkansen::rpc::dispatch::Request {
            op: 0x12,
            flags: 0,
            tenant: 0,
            epoch: 0,
            request_id: 1,
            peer_key: 0,
            deadline_ms: 0,
            payload,
            segments: None,
        }
    }

    let fs = Arc::new(MemFs::new());
    for i in 0..1025u128 {
        fs.put(&id_for(i), b"x").unwrap();
    }
    fs.put(&id_for(u128::MAX), b"max").unwrap();
    let mut h = ListChunks {
        fs: fs.clone(),
        trace: None,
    };

    // Paginate with bounded [cursor: u128 LE][limit: u32 LE] requests.
    let mut cursor = 0u128;
    let mut got = HashSet::new();
    let mut pages = 0usize;
    loop {
        let req = list_req(cursor, 1024);
        match h.handle(&mk_req(&req)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                pages += 1;
                let ids = page_ids(&body);
                assert!(ids.len() <= 1024);
                for id in &ids {
                    assert!(got.insert(*id), "duplicate id in pages");
                }
                if ids.len() < 1024 {
                    break;
                }
                let last = u128::from_le_bytes(*ids.last().unwrap());
                match last.checked_add(1) {
                    Some(next) => cursor = next,
                    None => break,
                }
            }
            other => panic!("expected Ok page, got {other:?}"),
        }
    }
    assert_eq!(pages, 2);
    assert_eq!(got.len(), 1026);
    for i in 0..1025u128 {
        assert!(got.contains(&id_for(i)));
    }
    assert!(got.contains(&id_for(u128::MAX)));

    // Verify numeric ordering across 256-carry boundary.
    let carry_req = list_req(255, 3);
    match h.handle(&mk_req(&carry_req)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(page_ids(&body), vec![id_for(255), id_for(256), id_for(257)]);
        }
        other => panic!("expected Ok carry page, got {other:?}"),
    }

    // Malformed payload lengths rejected with CODE_BAD_REQUEST.
    for bad in [&[0u8; 4][..], &[0u8; 19][..], &[0u8; 21][..]] {
        assert!(matches!(
            h.handle(&mk_req(bad)),
            HandlerOutcome::Reply(Reply::Err { code, .. }) if code == CODE_BAD_REQUEST
        ));
    }

    // Empty-body request returns up to first page (1024 entries).
    let small = Arc::new(MemFs::new());
    for i in 0..3u128 {
        small.put(&id_for(i), b"x").unwrap();
    }
    let mut h_small = ListChunks {
        fs: small,
        trace: None,
    };
    match h_small.handle(&mk_req(&[])) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(page_ids(&body).len(), 3);
        }
        other => panic!("expected Reply, got {other:?}"),
    }
}

#[test]
fn mem_fs_overwrites_the_same_id() {
    let fs = MemFs::new();
    let id = chunk_id();
    fs.put(&id, b"version-1").unwrap();
    fs.put(&id, b"version-2").unwrap();
    assert_eq!(fs.get(&id).unwrap(), Some(b"version-2".to_vec()));
    assert_eq!(fs.list().unwrap().len(), 1);
}

#[test]
fn mem_fs_never_stored_is_absent() {
    let fs = MemFs::new();
    let missing = [0xAA; 16];
    assert_eq!(fs.get(&missing).unwrap(), None);
    assert!(fs.list().unwrap().is_empty());
}

#[test]
fn test_fs_sync_all_succeeds_on_live_and_empty_dirs() {
    let dir = std::env::temp_dir().join(format!(
        "snode-test-fsync-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    let f = TestFs::new(dir.clone()).unwrap();
    f.sync_all().unwrap();
    let id = [7u8; 16];
    f.put(&id, b"durable").unwrap();
    f.sync_all().unwrap();
    assert_eq!(f.get(&id).unwrap(), Some(b"durable".to_vec()));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rid_of_is_the_first_eight_bytes_little_endian() {
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&0x8877665544332211u64.to_le_bytes());
    id[8] = 0xAA; // past the rid: never read
    assert_eq!(rid_of(&id), 0x8877665544332211);
    assert_eq!(rid_of(&[0u8; 16]), 0);
}

#[test]
fn op_vocabulary_matches_the_dump_formatter() {
    // Recording uses these constants; the reactor formatter's
    // name table prints them. One drifts, dumps lie -- pinned
    // here.
    let ring = TraceRing::new(0, 8);
    ring.set_level(Ev::Op as u8);
    for (code, name, b) in [
        (OP_PUT_ADMIT, "put_admit", 16u64),
        (OP_PUT_DONE, "put_done", 16),
        (OP_PUT_ERR, "put_err", 0x0002),
        (OP_GET_ADMIT, "get_admit", 0),
        (OP_GET_FOUND, "get_found", 4096),
        (OP_GET_MISSING, "get_missing", 0),
        (OP_GET_ERR, "get_err", 0x0002),
        (OP_LIST, "list", 1024),
    ] {
        let rid = 0x1234 + code;
        trace!(ring, Ev::Op, rid, code, b);
        let (seq, rec) = ring.iter().last().unwrap();
        assert_eq!(rec.a, code);
        assert_eq!(rec.b, b);
        let line = ring.format(seq, rec);
        assert!(
            line.contains(&format!("op={name} ")),
            "{code} must print as {name}: {line}"
        );
        assert!(line.contains(&format!("rid={rid} ")), "{line}");
    }
}

#[test]
fn deferred_put_records_admit_and_done_on_the_ring() {
    // MemFs is synchronous (Submit::Done): one handled put
    // leaves exactly ADMIT + DONE, same rid (the chunk id's
    // first 8 bytes LE), b = payload bytes.
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, RpcHandler};
    let fs = Arc::new(MemFs::new());
    let ring = Arc::new(TraceRing::new(0, 8));
    ring.set_level(Ev::Op as u8);
    let mut h = DeferredPut {
        fs,
        trace: Some(ring.clone()),
        fence: Arc::new(cluster_caps::LaneEpochFence::new(0)),
        seg_scratch: Vec::new(),
    };
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&0x0102030405060708u64.to_le_bytes());
    let body: Vec<u8> = id.iter().copied().chain(b"abc".iter().copied()).collect();
    let req = shinkansen::rpc::dispatch::Request {
        op: 0x10,
        flags: 0,
        tenant: 0,
        epoch: 0,
        request_id: 7,
        peer_key: 0,
        deadline_ms: 0,
        payload: &body,
        segments: None,
    };
    match h.handle(&req) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(&body[..], b"ok"),
        other => panic!("expected ok reply, got {other:?}"),
    }
    let got: Vec<(u64, u64, u64)> = ring.iter().map(|(_, r)| (r.rid, r.a, r.b)).collect();
    assert_eq!(
        got,
        vec![
            (rid_of(&id), OP_PUT_ADMIT, 3),
            (rid_of(&id), OP_PUT_DONE, 3),
        ]
    );
}

#[test]
fn deferred_get_records_found_and_missing_on_the_ring() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, RpcHandler};
    let fs = Arc::new(MemFs::new());
    let ring = Arc::new(TraceRing::new(0, 8));
    ring.set_level(Ev::Op as u8);
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&0x42u64.to_le_bytes());
    fs.put(&id, b"xy").unwrap();
    let mut h = DeferredGet {
        fs,
        trace: Some(ring.clone()),
    };
    fn mk(payload: &[u8]) -> shinkansen::rpc::dispatch::Request<'_> {
        shinkansen::rpc::dispatch::Request {
            op: 0x11,
            flags: 0,
            tenant: 0,
            epoch: 0,
            request_id: 1,
            peer_key: 0,
            deadline_ms: 0,
            payload,
            segments: None,
        }
    }
    // Hit: ADMIT + FOUND(b = payload bytes).
    match h.handle(&mk(&id)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(&body[..], b"xy"),
        other => panic!("expected payload reply, got {other:?}"),
    }
    // Miss: ADMIT + MISSING, a CODE_NOT_FOUND reply.
    let miss = [0xEE; 16];
    match h.handle(&mk(&miss)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND)
        }
        other => panic!("expected not-found, got {other:?}"),
    }
    let got: Vec<(u64, u64, u64)> = ring.iter().map(|(_, r)| (r.rid, r.a, r.b)).collect();
    assert_eq!(
        got,
        vec![
            (rid_of(&id), OP_GET_ADMIT, 0),
            (rid_of(&id), OP_GET_FOUND, 2),
            (rid_of(&miss), OP_GET_ADMIT, 0),
            (rid_of(&miss), OP_GET_MISSING, 0),
        ]
    );
}

/// Compile-time tie between the two mirror constants (they are
/// the same number by design: the lane ring reserves exactly
/// the device's declared SQ demand). shinkansen must NOT depend
/// on diskio -- this test in snode is what pins them together,
/// and it is the code-side form of the model's `sized` premise
/// (lanering.qnt: the device demand the ring budgets for IS the
/// demand the device declares).
#[test]
fn device_ring_reserve_mirrors_the_store_ring_depth() {
    assert_eq!(
        shinkansen::bearer::iouring_batch::DEVICE_RING_RESERVE,
        diskio::device::lane_demand().sq,
        "mirror constants drifted: size the lane ring for the device"
    );
    assert_eq!(diskio::device::lane_demand().sq, diskio::device::RING_DEPTH);
}

// -- LaneTask idle-rule unit test ------------------------------------

use std::net::SocketAddr;

/// A minimal bearer with a REAL shared ring and a counted
/// `wait_for_completion`: the idle rule's observable behavior
/// -- wait invoked only when nothing is pending on the ring --
/// is pinned through it.
struct CountBearer {
    ring: Option<Arc<laneio::Ring>>,
    waits: Arc<std::sync::atomic::AtomicUsize>,
}

impl Bearer for CountBearer {
    type Peer = SocketAddr;

    fn send(&mut self, _bytes: &[u8], _peer: &SocketAddr) -> std::io::Result<usize> {
        // Accept every datagram: the pump-round test needs a
        // flush whose bytes the bearer took (a refused send
        // books no pump).
        Ok(1)
    }

    fn poll_recv(
        &mut self,
        _buf: &mut [u8],
    ) -> std::io::Result<Option<(usize, SocketAddr)>> {
        Ok(None)
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        shinkansen::bearer::Capabilities {
            max_packet: 1500,
            ..shinkansen::bearer::Capabilities::default()
        }
    }

    fn sent_packets(&self) -> usize {
        0
    }

    fn received_packets(&self) -> usize {
        0
    }

    fn shared_ring(&self) -> Option<Arc<laneio::Ring>> {
        self.ring.clone()
    }

    fn wait_for_completion(&mut self, _cap_us: u64) -> std::io::Result<usize> {
        self.waits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(0)
    }
}

#[allow(clippy::type_complexity)] // the task plus its three handles, as the lane hands them out
fn lane_task_for(
    server: Session<CountBearer>,
) -> (
    LaneTask<MemFs, CountBearer>,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
    Arc<std::sync::OnceLock<Result<(), String>>>,
) {
    let stop = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let outcome = Arc::new(std::sync::OnceLock::new());
    let task = LaneTask {
        server,
        fs: Arc::new(MemFs::new()),
        fence: None,
        shared_epoch: None,
        profile: false,
        lane: 0,
        trace: None,
        stop: Arc::clone(&stop),
        finished: Arc::clone(&finished),
        outcome: Arc::clone(&outcome),
        census: Arc::new(std::sync::OnceLock::new()),
        stalls: Arc::new(AtomicU64::new(0)),
        stall_rounds: 0,
        stall_reported: false,
        busy_ns: Arc::new(AtomicU64::new(0)),
        idle_ns: Arc::new(AtomicU64::new(0)),
        rounds_with_work: Arc::new(AtomicU64::new(0)),
        rounds_idle: Arc::new(AtomicU64::new(0)),
        rx_errors: Arc::new(AtomicU64::new(0)),
        tx_failed: Arc::new(AtomicU64::new(0)),
        busy_acc_ns: 0,
        idle_acc_ns: 0,
        rounds_work_acc: 0,
        rounds_idle_acc: 0,
        events_buf: Vec::new(),
        completions_buf: Vec::new(),
        rdma_poll_fd: None,
        rdma_lane: None,
        rdma_completions_buf: Vec::new(),
        disconnected_peers_buf: Vec::new(),
        spin_rounds: 0,
        lane_rounds: 0,
        prev_served: 0,
        prev_empty: 0,
        prev_claim: 0,
        prev_claimed: 0,
        prev_cqes: 0,
        prev_reaps: 0,
        prev_events: 0,
        prev_handled: 0,
        prev_metrics_handled: 0,
        prev_metrics_puts: 0,
        prev_metrics_put_bytes: 0,
        prev_metrics_gets: 0,
        prev_metrics_get_bytes: 0,
        prev_metrics_errors: 0,
        idle_flush_rounds: 0,
        metrics: None,
        logger: None,
    };
    (task, stop, finished, outcome)
}

/// The idle-rule helper's task: a SERVER session over the
/// counted fake bearer (the established shape).
#[allow(clippy::type_complexity)] // the task and its three shared slots
fn idle_task(
    ring: Option<Arc<laneio::Ring>>,
    waits: Arc<std::sync::atomic::AtomicUsize>,
) -> (
    LaneTask<MemFs, CountBearer>,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
    Arc<std::sync::OnceLock<Result<(), String>>>,
) {
    let bearer = CountBearer {
        ring: ring.clone(),
        waits: waits.clone(),
    };
    lane_task_for(build_server(bearer, Arc::new(MemFs::new()), None))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn waits_of(waits: &std::sync::atomic::AtomicUsize) -> usize {
    waits.load(std::sync::atomic::Ordering::SeqCst)
}

/// The idle rule against a real shared ring, with the
/// adaptive spin: (1) an idle round blocks at once -- the wait
/// fires when nothing is pending, with no spin rounds before
/// it; (2) it is SKIPPED while a completion sits parked in a
/// domain inbox (`has_pending`); (3) it is SKIPPED while SQEs
/// sit unsent (`queued`) -- and the round's single submit
/// sends them; (4) the round after a WORK round spins (no
/// wait), the one after that blocks; (5) the stop path
/// records `Ok(())` for a backend with nothing to quiesce and
/// ends the task.
#[test]
fn lane_idle_rule_waits_only_when_nothing_is_pending() {
    use shinkansen::reactor::PollTask as _;
    let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
    let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (mut task, stop, finished, outcome) = idle_task(Some(Arc::clone(&ring)), waits.clone());

    // Round 1: idle, nothing armed -- the lane blocks at once
    // (the fake wait fires immediately; no spin rounds first).
    task.poll(now_ms());
    assert_eq!(waits_of(&waits), 1, "an idle round blocks at once");

    // Parked completion in the device inbox: pending work on
    // the ring -- the wait must be skipped.
    ring.park(laneio::tag(laneio::DOMAIN_DEVICE) | 7, 0);
    task.poll(now_ms());
    assert_eq!(waits_of(&waits), 1, "no wait while completions are parked");
    ring.take(laneio::DOMAIN_DEVICE, &mut Vec::new());

    // Unsent SQEs: the round submits them and ARMS the spin --
    // prove the submit happened by the ring's emptiness, with
    // no wait in the round.
    assert!(ring.push_nop(laneio::tag(laneio::DOMAIN_DEVICE) | 9), "SQ has room");
    assert!(ring.queued());
    task.poll(now_ms());
    assert!(!ring.queued(), "the round's one submit sent the SQE");
    assert_eq!(waits_of(&waits), 1, "a work round runs no wait");

    // The armed window: the round right after work spins --
    // `SPIN_ROUNDS_AFTER_WORK` non-blocking polls, no wait.
    for _ in 0..SPIN_ROUNDS_AFTER_WORK {
        task.poll(now_ms());
        assert_eq!(waits_of(&waits), 1, "the spin rounds do not wait");
    }

    // The spin is spent and the idle rounds did no work (they
    // never re-arms): nothing is pending (the SQE went out,
    // the inbox is drained) -- the wait fires exactly once
    // more.
    task.poll(now_ms());
    assert_eq!(
        waits_of(&waits),
        2,
        "past the armed round the lane blocks again"
    );

    // A stop now ends the task with a clean outcome.
    stop.store(true, Ordering::Relaxed);
    let status = task.poll(now_ms());
    assert_eq!(status, shinkansen::reactor::TaskStatus::Done);
    assert!(finished.load(Ordering::Relaxed), "lane-owned flag set");
    let recorded = outcome.get();
    assert!(
        matches!(recorded, Some(Ok(()))),
        "quiesce of a nothing-to-do backend is Ok: {recorded:?}"
    );
}

/// The adaptive spin's contract, counted through the fake
/// bearer's `wait_for_completion`: (1) after an idle round the
/// lane does NOT spin before it blocks -- every idle round
/// with nothing armed fires the wait; (2) after a round with
/// work the next round spins first (no wait), and only the
/// round after that blocks.
#[test]
fn lane_spins_only_after_a_round_with_work() {
    use shinkansen::reactor::PollTask as _;
    let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
    let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (mut task, _stop, _finished, _outcome) = idle_task(Some(Arc::clone(&ring)), waits.clone());

    // (1) Idle from the start, nothing armed: three rounds,
    // three waits -- no spin rounds before any block.
    for _ in 0..3 {
        task.poll(now_ms());
    }
    assert_eq!(
        waits_of(&waits),
        3,
        "an idle round blocks immediately: one wait per round, no spin"
    );

    // (2) A round with work (a SQE to submit) arms the spin:
    // the next round polls without waiting; the one after
    // blocks again.
    assert!(ring.push_nop(laneio::tag(laneio::DOMAIN_DEVICE) | 9), "SQ has room");
    task.poll(now_ms()); // the work round: submits, arms
    assert!(!ring.queued(), "the work round submitted the SQE");
    assert_eq!(task.rounds_work_acc, 1, "the submit was work");
    // The armed window: the rounds right after work spin.
    for _ in 0..SPIN_ROUNDS_AFTER_WORK {
        task.poll(now_ms());
    }
    assert_eq!(
        waits_of(&waits),
        3,
        "the rounds after work spin, they do not wait"
    );
    task.poll(now_ms()); // the arm is spent: block
    assert_eq!(waits_of(&waits), 4, "past the armed round the lane blocks");
    // And idle stays idle: no re-arm without work.
    task.poll(now_ms());
    assert_eq!(waits_of(&waits), 5, "an idle round never re-arms the spin");
}

/// A bearer with NO shared ring: there is no owed check to
/// skip the block, so the adaptive rule blocks on every idle
/// round -- one wait per round, and the round after a work
/// round still spins first. (Ring steps are no-ops; the attach
/// is a no-op default too.)
#[test]
fn lane_without_shared_ring_keeps_the_plain_idle_wait() {
    use shinkansen::reactor::PollTask as _;
    let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (mut task, _stop, _finished, _outcome) = idle_task(None, waits.clone());
    task.poll(now_ms());
    assert_eq!(waits_of(&waits), 1, "the first idle round blocks at once");
    task.poll(now_ms());
    assert_eq!(waits_of(&waits), 2, "every idle round blocks: the plain bearer wait still fires");
    task.poll(now_ms());
    assert_eq!(waits_of(&waits), 3, "one wait per idle round, no spin in between");
}

/// A round whose only output was send work (REVIEW.md R8): the
/// client session's HELLO leaves through the poll's boundary
/// flush -- no RX event, no disk ticket, no ring submit -- and
/// the round books busy, not idle. A truly empty round still
/// books idle, and busy + idle still covers the time inside
/// poll.
#[test]
fn lane_counts_a_pump_round_as_work() {
    use shinkansen::reactor::PollTask as _;
    let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let bearer = CountBearer {
        ring: None,
        waits: waits.clone(),
    };
    let peer: SocketAddr = "127.0.0.1:40001".parse().unwrap();
    let server = Session::client(
        bearer,
        shinkansen::transport::Budget::new(64, 65536),
        peer,
    );
    let (mut task, _stop, _finished, _outcome) = lane_task_for(server);

    // One `now` for both rounds: the HELLO re-offer stays past
    // HELLO_RETRY_MS, so round 2 truly has nothing to send.
    let now = now_ms();

    // Round 1: the pump round -- the boundary flush moved the
    // HELLO to the bearer; nothing else happened. Work.
    let t = std::time::Instant::now();
    task.poll(now);
    let inside_us = t.elapsed().as_nanos() as u64 / 1000;
    assert_eq!(
        task.rounds_work_acc, 1,
        "a round that only pumped reply bytes is work"
    );
    assert_eq!(task.rounds_idle_acc, 0, "a work round books no idle");
    assert!(task.busy_acc_ns > 0, "the pump round's span is busy");

    // Round 2: HELLO sent, nothing due, nothing arriving, no
    // tickets: a truly empty round. Idle.
    let t = std::time::Instant::now();
    task.poll(now);
    let inside_us = inside_us + t.elapsed().as_nanos() as u64 / 1000;
    assert_eq!(task.rounds_work_acc, 1, "an empty round is not work");
    assert_eq!(task.rounds_idle_acc, 1);

    // The accounted split covers (only) the time inside poll.
    // Allow generous slack so OS preemption between the outer and
    // inner timestamps does not flake under load.
    let acc = task.busy_acc_ns / 1000 + task.idle_acc_ns / 1000;
    assert!(
        task.busy_acc_ns > 0 && task.idle_acc_ns > 0,
        "expected both busy and idle ns > 0: busy={}ns idle={}ns",
        task.busy_acc_ns,
        task.idle_acc_ns
    );
    let slack = 500;
    assert!(
        acc <= inside_us + slack,
        "busy + idle must not exceed time inside poll: acc {acc} us vs inside {inside_us} us (slack {slack} us)"
    );
}

/// The busy/idle accounting (REVIEW.md R8): a round with work
/// (here: a SQE the round submits) adds its span to busy; a
/// round without adds to idle; and the two sum to the time
/// actually spent inside poll, within a tolerance that only
/// absorbs the clock-read overhead. The sleeps BETWEEN rounds
/// are deliberately outside the measured spans -- no assertion
/// on elapsed wall time, only on the accounted split.
#[test]
fn lane_busy_idle_accounting_splits_work_from_spin() {
    let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
    let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (mut task, _stop, _finished, _outcome) =
        idle_task(Some(Arc::clone(&ring)), waits.clone());

    let mut inside_us = 0u64;
    // Stopwatch around one poll: only the time inside poll is
    // comparable to busy + idle.
    fn timed_round(task: &mut LaneTask<MemFs, CountBearer>, inside_us: &mut u64) {
        use shinkansen::reactor::PollTask as _;
        let t = std::time::Instant::now();
        task.poll(now_ms());
        *inside_us += t.elapsed().as_nanos() as u64 / 1000;
    }

    // Round 1: idle, nothing armed -- blocks at once (the fake
    // wait fires), contributes idle.
    timed_round(&mut task, &mut inside_us);
    assert_eq!(task.rounds_idle_acc, 1);
    assert_eq!(task.rounds_work_acc, 0);
    assert_eq!(task.busy_acc_ns, 0);
    assert!(task.idle_acc_ns > 0);

    // Round 2: idle again -- the fake wait fires; still an
    // idle round.
    timed_round(&mut task, &mut inside_us);
    assert_eq!(task.rounds_idle_acc, 2);
    assert_eq!(waits_of(&waits), 2);

    // Round 3: a SQE to submit -- a work round: busy grows, idle
    // does not (a work round runs no idle rule), and it arms
    // the spin.
    assert!(ring.push_nop(laneio::tag(laneio::DOMAIN_DEVICE) | 9), "SQ has room");
    timed_round(&mut task, &mut inside_us);
    assert!(!ring.queued(), "the work round submitted the SQE");
    assert_eq!(task.rounds_work_acc, 1);
    assert_eq!(task.rounds_idle_acc, 2);
    assert!(task.busy_acc_ns > 0);
    let busy_after_work = task.busy_acc_ns;

    // Rounds 4..: the armed window round 3 opened --
    // `SPIN_ROUNDS_AFTER_WORK` spin rounds: no wait, busy stays
    // put, idle grows by one round each.
    for i in 0..SPIN_ROUNDS_AFTER_WORK {
        timed_round(&mut task, &mut inside_us);
        assert_eq!(task.rounds_work_acc, 1);
        assert_eq!(task.rounds_idle_acc, 2 + i as u64 + 1);
        assert_eq!(task.busy_acc_ns, busy_after_work);
        assert_eq!(waits_of(&waits), 2, "armed spin rounds do not wait");
    }

    // Last round: the arm is spent and no spin round re-armed
    // it -- the fake wait fires; idle grows.
    timed_round(&mut task, &mut inside_us);
    assert_eq!(task.rounds_idle_acc, 2 + SPIN_ROUNDS_AFTER_WORK as u64 + 1);
    assert_eq!(waits_of(&waits), 3);

    // The accounted split covers (only) the time inside poll:
    // busy + idle tracks the stopwatch around the five rounds,
    // within a tolerance for the clock reads themselves.
    let acc = task.busy_acc_ns / 1000 + task.idle_acc_ns / 1000;
    assert!(
        acc <= inside_us + 50,
        "accounted {acc}us must not exceed the {inside_us}us spent in poll"
    );
    assert!(
        acc + 50 >= inside_us,
        "accounted {acc}us must cover the {inside_us}us spent in poll"
    );
}

// -- LaneTask stall watchdog unit test -------------------------------

/// A backend whose tickets-in-flight count is a switch: the
/// watchdog's third "work is outstanding" signal, without a
/// device. Every other FsBackend method keeps its default.
struct StuckFs {
    tickets: AtomicU64,
    inner: MemFs,
}

impl FsBackend for StuckFs {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        self.inner.put(id, body)
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        self.inner.get(id)
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        self.inner.list()
    }

    fn tickets_in_flight(&self) -> u64 {
        self.tickets.load(Ordering::Relaxed)
    }

    fn pipelined(&self) -> bool {
        true
    }
}

/// A lane task over `fs`, on a ring that already holds one parked
/// (undispatched) completion, tracing every event class.
fn stall_task(
    ring: &Arc<laneio::Ring>,
    fs: Arc<StuckFs>,
) -> (LaneTask<StuckFs, CountBearer>, Arc<AtomicU64>, Arc<TraceRing>) {
    let bearer = CountBearer {
        ring: Some(Arc::clone(ring)),
        waits: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let server = build_server(bearer, Arc::new(MemFs::new()), None);
    let trace = Arc::new(TraceRing::new(0, 10));
    trace.set_level(Ev::Stall as u8);
    let stalls = Arc::new(AtomicU64::new(0));
    let task = LaneTask {
        server,
        fs,
        fence: None,
        shared_epoch: None,
        profile: false,
        lane: 0,
        trace: Some(Arc::clone(&trace)),
        stop: Arc::new(AtomicBool::new(false)),
        finished: Arc::new(AtomicBool::new(false)),
        outcome: Arc::new(std::sync::OnceLock::new()),
        census: Arc::new(std::sync::OnceLock::new()),
        stalls: Arc::clone(&stalls),
        stall_rounds: 0,
        stall_reported: false,
        busy_ns: Arc::new(AtomicU64::new(0)),
        idle_ns: Arc::new(AtomicU64::new(0)),
        rounds_with_work: Arc::new(AtomicU64::new(0)),
        rounds_idle: Arc::new(AtomicU64::new(0)),
        rx_errors: Arc::new(AtomicU64::new(0)),
        tx_failed: Arc::new(AtomicU64::new(0)),
        busy_acc_ns: 0,
        idle_acc_ns: 0,
        rounds_work_acc: 0,
        rounds_idle_acc: 0,
        events_buf: Vec::new(),
        completions_buf: Vec::new(),
        rdma_poll_fd: None,
        rdma_lane: None,
        rdma_completions_buf: Vec::new(),
        disconnected_peers_buf: Vec::new(),
        spin_rounds: 0,
        lane_rounds: 0,
        prev_served: 0,
        prev_empty: 0,
        prev_claim: 0,
        prev_claimed: 0,
        prev_cqes: 0,
        prev_reaps: 0,
        prev_events: 0,
        prev_handled: 0,
        prev_metrics_handled: 0,
        prev_metrics_puts: 0,
        prev_metrics_put_bytes: 0,
        prev_metrics_gets: 0,
        prev_metrics_get_bytes: 0,
        prev_metrics_errors: 0,
        idle_flush_rounds: 0,
        metrics: None,
        logger: None,
    };
    (task, stalls, trace)
}

fn stall_records(ring: &TraceRing) -> Vec<(u64, u64)> {
    ring.iter()
        .filter(|(_, r)| r.ev == Ev::Stall as u8)
        .map(|(_, r)| (r.a, r.b))
        .collect()
}

/// The watchdog: unproductive rounds with work outstanding are
/// counted; crossing STALL_ROUNDS fires exactly ONE Ev::Stall and
/// ONE counter bump per episode (more rounds do not repeat it);
/// the episode ends when the work drains or a round is
/// productive, and a later episode fires again.
#[test]
fn stall_watchdog_fires_once_per_episode_and_resets() {
    use shinkansen::reactor::PollTask as _;
    let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
    let fs = Arc::new(StuckFs {
        tickets: AtomicU64::new(1),
        inner: MemFs::new(),
    });
    let (mut task, stalls, trace) = stall_task(&ring, Arc::clone(&fs));

    // No parked completion yet: tickets in flight alone are
    // outstanding work. Below the threshold: counted, silent.
    for _ in 0..STALL_ROUNDS - 1 {
        task.poll(now_ms());
    }
    assert_eq!(stalls.load(Ordering::Relaxed), 0, "below the threshold");
    assert!(stall_records(&trace).is_empty());

    // The threshold: one record, one bump.
    task.poll(now_ms());
    assert_eq!(stalls.load(Ordering::Relaxed), 1);
    let recs = stall_records(&trace);
    assert_eq!(recs.len(), 1, "one Ev::Stall per episode: {recs:?}");
    assert_eq!(recs[0].0, STALL_ROUNDS as u64, "a = the round count");
    // b: bit 2 (4) = tickets in flight; no parked, no queued.
    assert_eq!(recs[0].1, 4);

    // Many more unproductive rounds: still one per episode.
    for _ in 0..500 {
        task.poll(now_ms());
    }
    assert_eq!(stalls.load(Ordering::Relaxed), 1, "no repeat within an episode");
    assert_eq!(stall_records(&trace).len(), 1);

    // The work drains: the episode ends (the next stall is a new
    // one, counted from zero rounds).
    fs.tickets.store(0, Ordering::Relaxed);
    task.poll(now_ms());
    // A second episode, this time with a parked completion too
    // (bit 1) and tickets (bit 2): a and b reflect the new state.
    ring.park(laneio::tag(laneio::DOMAIN_DEVICE) | 1, 0);
    fs.tickets.store(3, Ordering::Relaxed);
    for _ in 0..STALL_ROUNDS {
        task.poll(now_ms());
    }
    assert_eq!(stalls.load(Ordering::Relaxed), 2, "a new episode fires again");
    let recs = stall_records(&trace);
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[1].0, STALL_ROUNDS as u64, "count restarts after a reset");
    assert_eq!(recs[1].1, 5, "parked (1) + tickets (4)");
}

/// With nothing outstanding, unproductive rounds are just idle:
/// the watchdog stays silent however long the lane idles.
#[test]
fn stall_watchdog_is_silent_when_idle() {
    use shinkansen::reactor::PollTask as _;
    let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
    let (mut task, stalls, trace) = stall_task(
        &ring,
        Arc::new(StuckFs {
            tickets: AtomicU64::new(0),
            inner: MemFs::new(),
        }),
    );
    for _ in 0..STALL_ROUNDS * 3 {
        task.poll(now_ms());
    }
    assert_eq!(stalls.load(Ordering::Relaxed), 0);
    assert!(stall_records(&trace).is_empty());
}

#[test]
fn runtime_map_epoch_fencing_handlers() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(0));
    let mut put = DeferredPut {
        fs: Arc::new(MemFs::new()),
        trace: None,
        fence: Arc::clone(&fence),
        seg_scratch: Vec::new(),
    };
    let mut install = InstallEpoch { fence };
    let put_body = [0x11u8; 20];
    let make_req = |op, epoch, payload| Request {
        op,
        flags: 0,
        tenant: 0,
        epoch,
        deadline_ms: 0,
        request_id: 1,
        peer_key: 1,
        payload,
        segments: None,
    };

    // Initially epoch=0 succeeds.
    match put.handle(&make_req(0x10, 0, &put_body)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok for initial epoch=0 PUT, got {other:?}"),
    }

    // Install epoch=5.
    let e5 = 5u64.to_le_bytes();
    match install.handle(&make_req(0x13, 0, &e5)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(body.as_ref(), &e5);
        }
        other => panic!("expected Ok installing epoch=5, got {other:?}"),
    }

    // PUT with epoch=4 is rejected with CODE_STALE_EPOCH.
    match put.handle(&make_req(0x10, 4, &put_body)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH for epoch=4 PUT, got {other:?}"),
    }

    // PUT with epoch=5 succeeds.
    match put.handle(&make_req(0x10, 5, &put_body)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok for epoch=5 PUT, got {other:?}"),
    }

    // Installing epoch=3 fails with CODE_STALE_EPOCH.
    let e3 = 3u64.to_le_bytes();
    match install.handle(&make_req(0x13, 0, &e3)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH installing epoch=3, got {other:?}"),
    }
}
