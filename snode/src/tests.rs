use super::*;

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

    fn id_for(i: u32) -> [u8; 16] {
        let mut id = [0u8; 16];
        id[..4].copy_from_slice(&i.to_le_bytes());
        id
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
    for i in 0..1025u32 {
        fs.put(&id_for(i), b"x").unwrap();
    }
    let mut h = ListChunks {
        fs: fs.clone(),
        trace: None,
    };

    // Cursor 0 over 1025 ids: Stream of pages 1024 + 1,
    // together covering every id exactly once.
    let c0 = 0u32.to_le_bytes();
    match h.handle(&mk_req(&c0)) {
        HandlerOutcome::Stream(msgs) => {
            assert_eq!(msgs.len(), 2);
            let mut got = HashSet::new();
            for m in &msgs {
                match m {
                    Reply::Ok { body } => {
                        for id in page_ids(body) {
                            assert!(got.insert(id), "duplicate id in pages");
                        }
                    }
                    other => panic!("expected Ok page, got {other:?}"),
                }
            }
            assert_eq!(got.len(), 1025);
            for i in 0..1025u32 {
                assert!(got.contains(&id_for(i)));
            }
        }
        other => panic!("expected Stream, got {other:?}"),
    }

    // Cursor at the last id: one short page.
    let c_last = 1024u32.to_le_bytes();
    match h.handle(&mk_req(&c_last)) {
        HandlerOutcome::Stream(msgs) => {
            assert_eq!(msgs.len(), 1);
            match &msgs[0] {
                Reply::Ok { body } => assert_eq!(page_ids(body).len(), 1),
                other => panic!("expected Ok page, got {other:?}"),
            }
        }
        other => panic!("expected Stream, got {other:?}"),
    }

    // Cursor past the end: one empty page, still a Stream.
    let c_end = 5000u32.to_le_bytes();
    match h.handle(&mk_req(&c_end)) {
        HandlerOutcome::Stream(msgs) => {
            assert_eq!(msgs.len(), 1);
            match &msgs[0] {
                Reply::Ok { body } => assert!(page_ids(body).is_empty()),
                other => panic!("expected Ok page, got {other:?}"),
            }
        }
        other => panic!("expected Stream, got {other:?}"),
    }

    // Small store, empty-body request: legacy single Reply.
    let small = Arc::new(MemFs::new());
    for i in 0..3u32 {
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
        other => panic!("expected legacy Reply, got {other:?}"),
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
    Arc<std::sync::Mutex<Option<io::Result<()>>>>,
) {
    let stop = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let outcome = Arc::new(std::sync::Mutex::new(None));
    let task = LaneTask {
        server,
        fs: Arc::new(MemFs::new()),
        fence: None,
        shared_epoch: None,
        #[cfg(feature = "rdma")]
        rdma_lane: None,
        #[cfg(feature = "rdma")]
        rdma_completions_buf: Vec::new(),
        profile: false,
        lane: 0,
        trace: None,
        dump: Arc::new(AtomicBool::new(false)),
        stop: Arc::clone(&stop),
        finished: Arc::clone(&finished),
        outcome: Arc::clone(&outcome),
        census: Arc::new(std::sync::Mutex::new(String::new())),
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
    Arc<std::sync::Mutex<Option<io::Result<()>>>>,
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
    let entry = io_uring::opcode::Nop::new()
        .build()
        .user_data(laneio::tag(laneio::DOMAIN_DEVICE) | 9);
    assert!(ring.push(entry), "SQ has room");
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
    let recorded = outcome.lock().unwrap().take();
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
    let entry = io_uring::opcode::Nop::new()
        .build()
        .user_data(laneio::tag(laneio::DOMAIN_DEVICE) | 9);
    assert!(ring.push(entry), "SQ has room");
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
    let entry = io_uring::opcode::Nop::new()
        .build()
        .user_data(laneio::tag(laneio::DOMAIN_DEVICE) | 9);
    assert!(ring.push(entry), "SQ has room");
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
        #[cfg(feature = "rdma")]
        rdma_lane: None,
        #[cfg(feature = "rdma")]
        rdma_completions_buf: Vec::new(),
        profile: false,
        lane: 0,
        trace: Some(Arc::clone(&trace)),
        dump: Arc::new(AtomicBool::new(false)),
        stop: Arc::new(AtomicBool::new(false)),
        finished: Arc::new(AtomicBool::new(false)),
        outcome: Arc::new(std::sync::Mutex::new(None)),
        census: Arc::new(std::sync::Mutex::new(String::new())),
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

#[test]
fn pool_scoped_handlers_and_epoch_fencing() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let fs = Arc::new(MemFs::new());
    let table = Arc::new(PoolChunkTable::new());
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(2));
    let mut put = PoolPut {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        seg_scratch: Vec::new(),
    };
    let mut get = PoolGet {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut list = PoolList {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut del = PoolDelete {
        fs,
        table,
        fence,
        lane_count: 1,
    };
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
    let id = [0xAAu8; 16];

    // Stale epoch rejected on 0x15.
    let mut put1 = Vec::new();
    put1.extend_from_slice(&1u32.to_le_bytes());
    put1.extend_from_slice(&id);
    put1.extend_from_slice(b"pool-one");
    match put.handle(&make_req(OP_POOL_PUT, 1, &put1)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH, got {other:?}"),
    }

    // Write same chunk_id into pool 1 and pool 2.
    match put.handle(&make_req(OP_POOL_PUT, 2, &put1)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok for pool 1 put, got {other:?}"),
    }
    let mut put2 = Vec::new();
    put2.extend_from_slice(&2u32.to_le_bytes());
    put2.extend_from_slice(&id);
    put2.extend_from_slice(b"pool-two");
    match put.handle(&make_req(OP_POOL_PUT, 2, &put2)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok for pool 2 put, got {other:?}"),
    }

    // Pool isolation on GET.
    let mut key1 = Vec::new();
    key1.extend_from_slice(&1u32.to_le_bytes());
    key1.extend_from_slice(&id);
    match get.handle(&make_req(OP_POOL_GET, 0, &key1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-one"),
        other => panic!("expected pool-one, got {other:?}"),
    }
    let mut key2 = Vec::new();
    key2.extend_from_slice(&2u32.to_le_bytes());
    key2.extend_from_slice(&id);
    match get.handle(&make_req(OP_POOL_GET, 0, &key2)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-two"),
        other => panic!("expected pool-two, got {other:?}"),
    }

    // LIST pool 1 returns only 1 chunk (and inclusive cursor matches exact id).
    let mut list1 = Vec::new();
    list1.extend_from_slice(&1u32.to_le_bytes());
    list1.extend_from_slice(&id);
    list1.extend_from_slice(&10u32.to_le_bytes());
    match list.handle(&make_req(OP_POOL_LIST, 0, &list1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u32::from_le_bytes(body[..4].try_into().unwrap()), 1);
            assert_eq!(&body[4..20], &id);
        }
        other => panic!("expected inclusive list result, got {other:?}"),
    }

    // Stale epoch rejected on 0x18 (leaves pool 1 intact).
    match del.handle(&make_req(OP_POOL_DELETE, 1, &key1)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH on delete, got {other:?}"),
    }
    match get.handle(&make_req(OP_POOL_GET, 0, &key1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-one"),
        other => panic!("expected pool-one after stale delete, got {other:?}"),
    }

    // DELETE pool 1 at current epoch leaves pool 2 intact.
    match del.handle(&make_req(OP_POOL_DELETE, 2, &key1)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok on delete, got {other:?}"),
    }
    match get.handle(&make_req(OP_POOL_GET, 0, &key2)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-two"),
        other => panic!("expected pool-two after pool-1 delete, got {other:?}"),
    }
}

#[test]
fn ram_pool_byte_cap_enforced() {
    let table = PoolChunkTable::with_cap(16);
    let id1 = [1u8; 16];
    let id2 = [2u8; 16];
    // Fits within 16-byte cap.
    assert!(table.put(1, id1, b"0123456789").is_ok());
    // Adding 7 bytes would exceed 16 -> rejected.
    assert!(table.put(1, id2, b"abcdefg").is_err());
    // Overwriting id1 with 16 bytes fits (replaces 10 bytes).
    assert!(table.put(1, id1, b"0123456789abcdef").is_ok());
    // Deleting id1 frees its bytes.
    assert!(table.delete(1, &id1));
    assert!(table.put(1, id2, b"abcdefg").is_ok());
}

#[test]
fn ram_pool_entry_cap_enforced() {
    let table = PoolChunkTable::with_limits(1024, 2);
    let id1 = [1u8; 16];
    let id2 = [2u8; 16];
    let id3 = [3u8; 16];
    // Zero-byte chunks count against max_entries.
    assert!(table.put(1, id1, b"").is_ok());
    assert!(table.put(1, id2, b"").is_ok());
    assert!(table.put(1, id3, b"").is_err());
    assert!(matches!(
        table.append(1, id3, 0, b""),
        Err(pool_table::PoolAppendErr::ResourceExhausted)
    ));
    // Overwriting an existing entry is still allowed at the cap.
    assert!(table.put(1, id1, b"ok").is_ok());
    // Deleting frees a slot.
    assert!(table.delete(1, &id2));
    assert!(table.put(1, id3, b"").is_ok());
}

#[test]
fn pool_append_and_seal_ram_handlers() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let fs = Arc::new(MemFs::new());
    let table = Arc::new(PoolChunkTable::with_cap(20));
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(3));
    let mut put = PoolPut {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        seg_scratch: Vec::new(),
    };
    let mut get = PoolGet {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut del = PoolDelete {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
    };
    let mut append = PoolAppend {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        scratch: Vec::new(),
    };
    let mut seal = PoolSeal {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
    };
    fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
        Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            deadline_ms: 0,
            request_id: 1,
            peer_key: 1,
            payload,
            segments: None,
        }
    }
    let append_body = |pool: u32, id: &[u8; 16], off: u64, data: &[u8]| {
        let mut v = Vec::with_capacity(28 + data.len());
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(&off.to_le_bytes());
        v.extend_from_slice(data);
        v
    };
    let key_body = |pool: u32, id: &[u8; 16]| {
        let mut v = Vec::with_capacity(20);
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v
    };

    let id = [0x11u8; 16];
    let missing = [0x22u8; 16];

    // Stale epoch rejected on both append and seal.
    let req_stale = append_body(1, &id, 0, b"hello");
    match append.handle(&make_req(OP_POOL_APPEND, 2, &req_stale)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH on append, got {other:?}"),
    }
    let seal_req = key_body(1, &id);
    match seal.handle(&make_req(OP_POOL_SEAL, 2, &seal_req)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH on seal, got {other:?}"),
    }

    // Non-zero offset on missing chunk and seal on missing chunk return CODE_NOT_FOUND.
    let miss_off = append_body(1, &missing, 5, b"x");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &miss_off)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND on missing non-zero append, got {other:?}"),
    }
    let miss_seal = key_body(1, &missing);
    match seal.handle(&make_req(OP_POOL_SEAL, 3, &miss_seal)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND on missing seal, got {other:?}"),
    }

    // Auto-create at offset 0 and multi-block sequential append.
    let a1 = append_body(1, &id, 0, b"hello ");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &a1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 6);
        }
        other => panic!("expected Ok(6), got {other:?}"),
    }
    let a2 = append_body(1, &id, 6, b"world!");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &a2)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 12);
        }
        other => panic!("expected Ok(12), got {other:?}"),
    }

    // Offset mismatch rejected (too low and too high).
    for bad_off in [0u64, 5, 13] {
        let bad = append_body(1, &id, bad_off, b"x");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &bad)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, CODE_OFFSET_MISMATCH);
            }
            other => panic!("expected CODE_OFFSET_MISMATCH for off={bad_off}, got {other:?}"),
        }
    }

    // Byte cap enforced (12 + 9 > 20) without mutating existing chunk.
    let over = append_body(1, &id, 12, b"123456789");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &over)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, CODE_RESOURCE_EXHAUSTED);
        }
        other => panic!("expected CODE_RESOURCE_EXHAUSTED, got {other:?}"),
    }
    match get.handle(&make_req(OP_POOL_GET, 0, &seal_req)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"hello world!"),
        other => panic!("expected unchanged bytes after cap error, got {other:?}"),
    }

    // Seal and idempotent double-seal return final_len = 12.
    for _ in 0..2 {
        match seal.handle(&make_req(OP_POOL_SEAL, 3, &seal_req)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 12);
            }
            other => panic!("expected Ok(12) on seal, got {other:?}"),
        }
    }

    // Post-seal append rejected with CODE_SEALED.
    let post_seal = append_body(1, &id, 12, b"!");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &post_seal)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
        other => panic!("expected CODE_SEALED, got {other:?}"),
    }

    // PoolPut overwrites and clears sealed flag; append works again.
    let mut overwrite = key_body(1, &id);
    overwrite.extend_from_slice(b"new");
    match put.handle(&make_req(OP_POOL_PUT, 3, &overwrite)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok on overwrite put, got {other:?}"),
    }
    let after_put = append_body(1, &id, 3, b"!");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &after_put)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 4);
        }
        other => panic!("expected Ok(4) after overwrite put, got {other:?}"),
    }

    // Seal then delete clears sealed flag; re-create at offset 0 works.
    assert!(matches!(
        seal.handle(&make_req(OP_POOL_SEAL, 3, &seal_req)),
        HandlerOutcome::Reply(Reply::Ok { .. })
    ));
    assert!(matches!(
        del.handle(&make_req(OP_POOL_DELETE, 3, &seal_req)),
        HandlerOutcome::Reply(Reply::Ok { .. })
    ));
    let recreate = append_body(1, &id, 0, b"again");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &recreate)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 5);
        }
        other => panic!("expected Ok(5) after delete + recreate, got {other:?}"),
    }
}

#[test]
fn pool_append_and_seal_extent_fs_durable_reopen() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let path = std::env::temp_dir().join(format!(
        "snode_extent_pool_append_{}.img",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    let cfg = diskio::ExtentFormatConfig {
        device_class: diskio::DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 8192,
        unit_count: 8,
        shard_meta_len: 1024 * 1024,
    };
    diskio::format_extent_store(&path, &cfg).expect("format extent store");

    fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
        Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            deadline_ms: 0,
            request_id: 1,
            peer_key: 1,
            payload,
            segments: None,
        }
    }
    let append_body = |pool: u32, id: &[u8; 16], off: u64, data: &[u8]| {
        let mut v = Vec::with_capacity(28 + data.len());
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(&off.to_le_bytes());
        v.extend_from_slice(data);
        v
    };
    let key_body = |pool: u32, id: &[u8; 16]| {
        let mut v = Vec::with_capacity(20);
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v
    };

    let pool_id = 7u32;
    let id = [0x5Au8; 16];
    let b1 = vec![0x11u8; 3000];
    let b2 = vec![0x22u8; 4000];
    let b3 = vec![0x33u8; 3000]; // spans across 8192-byte unit boundary
    let mut expected = Vec::with_capacity(10_000);
    expected.extend_from_slice(&b1);
    expected.extend_from_slice(&b2);
    expected.extend_from_slice(&b3);

    // Open, multi-block append, check offset mismatch, seal, double-seal, reject post-seal.
    {
        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open extent store");
        let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut append = PoolAppend {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
            scratch: Vec::new(),
        };
        let mut seal = PoolSeal {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
        };

        let r1 = append_body(pool_id, &id, 0, &b1);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r1)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 3000);
            }
            other => panic!("expected Ok(3000), got {other:?}"),
        }
        let r_bad = append_body(pool_id, &id, 2999, &b2);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r_bad)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, CODE_OFFSET_MISMATCH);
            }
            other => panic!("expected CODE_OFFSET_MISMATCH, got {other:?}"),
        }
        let r2 = append_body(pool_id, &id, 3000, &b2);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r2)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 7000);
            }
            other => panic!("expected Ok(7000), got {other:?}"),
        }
        let r3 = append_body(pool_id, &id, 7000, &b3);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r3)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 10_000);
            }
            other => panic!("expected Ok(10000), got {other:?}"),
        }
        let seal_req = key_body(pool_id, &id);
        for _ in 0..2 {
            match seal.handle(&make_req(OP_POOL_SEAL, 1, &seal_req)) {
                HandlerOutcome::Reply(Reply::Ok { body }) => {
                    assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 10_000);
                }
                other => panic!("expected Ok(10000) on seal, got {other:?}"),
            }
        }
        let r_post = append_body(pool_id, &id, 10_000, b"nope");
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r_post)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
            other => panic!("expected CODE_SEALED, got {other:?}"),
        }
        drop(append);
        drop(seal);
        drop(fs);
        mgr.shutdown();
    }

    // Reopen and verify exact bytes and durable sealed flag.
    {
        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("reopen extent store");
        let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut get = PoolGet {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut append = PoolAppend {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
            scratch: Vec::new(),
        };
        let key = key_body(pool_id, &id);
        match get.handle(&make_req(OP_POOL_GET, 0, &key)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &expected[..]),
            other => panic!("expected durable appended bytes after reopen, got {other:?}"),
        }
        let r_post = append_body(pool_id, &id, 10_000, b"nope");
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r_post)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
            other => panic!("expected CODE_SEALED after reopen, got {other:?}"),
        }
        drop(get);
        drop(append);
        drop(fs);
        mgr.shutdown();
    }

    let _ = std::fs::remove_file(&path);
}

#[test]
fn pool_get_range_ram_and_durable() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    use std::sync::atomic::{AtomicU64, Ordering};

    fn range_body(pool_id: u32, id: &[u8; 16], offset: u64, len: u32) -> Vec<u8> {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(&offset.to_le_bytes());
        v.extend_from_slice(&len.to_le_bytes());
        v
    }

    fn put_body(pool_id: u32, id: &[u8; 16], body: &[u8]) -> Vec<u8> {
        let mut v = Vec::with_capacity(20 + body.len());
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(body);
        v
    }

    fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
        Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            request_id: 0,
            peer_key: 0,
            deadline_ms: 0,
            payload,
            segments: None,
        }
    }

    fn assert_range_cases<B: FsBackend + ?Sized>(
        put: &mut PoolPut<B>,
        get_range: &mut PoolGetRange<B>,
    ) {
        let pool_id = 7u32;
        let id = [0x42u8; 16];
        let missing_id = [0x99u8; 16];
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();

        match put.handle(&make_req(OP_POOL_PUT, 1, &put_body(pool_id, &id, &data))) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok on pool_put, got {other:?}"),
        }

        // Head
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 0, 128))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[0..128]),
            other => panic!("expected head range, got {other:?}"),
        }
        // Middle
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 4000, 512))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[4000..4512]),
            other => panic!("expected middle range, got {other:?}"),
        }
        // Tail
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 9900, 100))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[9900..10000]),
            other => panic!("expected tail range, got {other:?}"),
        }
        // Clamped past EOF
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 9950, 500))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[9950..10000]),
            other => panic!("expected clamped range, got {other:?}"),
        }
        // offset == len -> empty
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 10_000, 64))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert!(body.is_empty()),
            other => panic!("expected empty at EOF, got {other:?}"),
        }
        // offset > len -> empty
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 20_000, 64))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert!(body.is_empty()),
            other => panic!("expected empty past EOF, got {other:?}"),
        }
        // Missing chunk -> CODE_NOT_FOUND
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &missing_id, 0, 16))) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND)
            }
            other => panic!("expected CODE_NOT_FOUND, got {other:?}"),
        }
    }

    // RAM PoolChunkTable backend
    {
        let fs = Arc::new(MemFs::new());
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut put = PoolPut {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence,
            lane_count: 1,
            seg_scratch: Vec::new(),
        };
        let mut get_range = PoolGetRange {
            fs,
            table,
            lane_count: 1,
        };
        assert_range_cases(&mut put, &mut get_range);
    }

    // Durable ExtentFs backend
    {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir()
            .join(format!("snode-pool-get-range-{}-{id}.img", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let cfg = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 8192,
            unit_count: 8,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &cfg).expect("format extent store");

        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open extent store");
        let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut put = PoolPut {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence,
            lane_count: 1,
            seg_scratch: Vec::new(),
        };
        let mut get_range = PoolGetRange {
            fs,
            table,
            lane_count: 1,
        };
        assert_range_cases(&mut put, &mut get_range);
        drop(put);
        drop(get_range);
        mgr.shutdown();
        let _ = std::fs::remove_file(&path);
    }
}
