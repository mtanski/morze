//! one_ring: the lane drives ONE ring (the bearer's shared ring,
//! the store's device attached to it -- see `laneio` and the snode
//! spawn path). The three behaviors this pins:
//!
//! 1. device completions wake the idle lane: with the client
//!    entirely silent (no datagrams arriving), a batch of in-flight
//!    puts still completes and the acks go out -- the lane's wait
//!    returns for ANY domain's completion, not just network ones;
//! 2. the attached-mode overload path: with the adapter's
//!    pending-put cap tiny, puts the store cannot take yet are
//!    refused with the protocol's OVERLOADED status (not an error,
//!    not a block), the queued ones complete once the ring is
//!    driven, and `attached_refusals` stays 0 (no store call ever
//!    came back with the attached-mode error);
//! 3. shutdown quiesces INSIDE the lane: a stop with writes in
//!    flight completes them, records the Ok outcome, and detaches;
//!    detaching a never-attached backend is harmless.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::{CODE_OVERLOADED, Event};
use shinkansen::transport::Budget;
use snode::disk_fs::{DiskFs, DiskOpts, FlushPolicy};
use snode::FsBackend;

const TRAFFIC_TIMEOUT: Duration = Duration::from_secs(60);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Removes the backing image when dropped -- success, assertion
/// failure, or panic alike (Drop runs on unwind).
struct TempImage(PathBuf);

impl TempImage {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "mz-onering-{}-{}.img",
            std::process::id(),
            tag
        ));
        let _ = std::fs::remove_file(&p);
        TempImage(p)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempImage {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn chunk_id(i: u32, tag: u8) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[..4].copy_from_slice(&i.to_le_bytes());
    id[15] = tag;
    id
}

fn put_body(id: &[u8; 16], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + payload.len());
    body.extend_from_slice(id);
    body.extend_from_slice(payload);
    body
}

/// One in-process lane (attached: BatchIoUring always has a shared
/// ring) plus a client session. The test keeps a handle to the SAME
/// `Arc<DiskFs>` the lane serves -- safe to read its ATOMIC counters
/// (`lane_attached`, `attached_refusals`) from this thread while
/// the lane runs; its lane-thread state is never touched here.
struct Rig {
    client: Option<Session<BatchIoUring>>,
    replies: HashMap<u64, Vec<u8>>,
    refusals: HashMap<u64, u16>,
    errors: HashMap<u64, u16>,
    fs: Arc<DiskFs>,
    lanes: Vec<snode::Lane>,
    _image: TempImage,
}

impl Rig {
    /// `cap`: the adapter's pending-put byte cap (None = default);
    /// `segment_size` small enough that 8 KiB records seal often.
    fn spawn(tag: &str, cap: Option<u64>, segment_size: u64) -> Self {
        let image = TempImage::new(tag);
        let image_path = image.0.clone();
        let fs = Arc::new(
            DiskFs::open(
                &image_path,
                DiskOpts {
                    total_bytes: 32 * 1024 * 1024,
                    segment_size,
                    log_len: 256 * 1024,
                    verify_on_read: true,
                    flush_policy: FlushPolicy::Fsync,
                    pipelined: true,
                    pending_cap_bytes: cap,
                },
            )
            .expect("open store"),
        );
        let fs_in = Arc::clone(&fs);
        let lanes = snode::spawn_lanes_with_limits(
            1,
            |_lane| -> io::Result<(BatchIoUring, std::net::SocketAddr)> {
                let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536)?;
                let addr = bearer.local_addr();
                Ok((bearer, addr))
            },
            move |_lane| -> io::Result<Arc<DiskFs>> { Ok(Arc::clone(&fs_in)) },
            None,
            shinkansen::config::Limits::default(),
        )
        .expect("spawn lane");
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], lanes[0].port));
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
        Self {
            client: Some(Session::client(bearer, Budget::new(64, 65536), addr)),
            replies: Default::default(),
            refusals: Default::default(),
            errors: Default::default(),
            fs,
            lanes,
            _image: image,
        }
    }

    fn client(&mut self) -> &mut Session<BatchIoUring> {
        self.client.as_mut().unwrap()
    }

    /// Poll once, recording completions (ok bodies, refusal codes,
    /// error codes).
    fn pump(&mut self) {
        let c = self.client();
        for ev in c.poll(now_ms()) {
            match ev {
                Event::Completed { request_id, reply } => match reply.code() {
                    0 => {
                        self.replies.insert(request_id, reply.body());
                    }
                    code => {
                        self.refusals.insert(request_id, code);
                    }
                },
                Event::TimedOut { request_id } => {
                    self.errors.insert(request_id, 0xFFFF);
                }
                _ => {}
            }
        }
    }

    /// Submit with handshake + credit retry (pumping only on the
    /// benign errors; the datagram leaves as soon as submit
    /// succeeds).
    fn submit_small(&mut self, op: u8, body: &[u8]) -> u64 {
        let deadline = Instant::now() + TRAFFIC_TIMEOUT;
        loop {
            match self.client().submit_small(op, 0, 0, body, 30_000, now_ms(), false) {
                Ok(rid) => return rid,
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                    self.pump();
                    assert!(Instant::now() < deadline, "submit deadline");
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(e) => panic!("submit: {e:?}"),
            }
        }
    }

    /// Drive the client until `rid` answers ok; a refusal or a
    /// timeout is a hard failure.
    fn wait_ok(&mut self, rid: u64, what: &str) {
        let deadline = Instant::now() + TRAFFIC_TIMEOUT;
        loop {
            if self.replies.remove(&rid).is_some() {
                return;
            }
            if let Some(code) = self.refusals.remove(&rid) {
                panic!("{what}: request {rid:#x} refused ({code:#x})");
            }
            if let Some(code) = self.errors.remove(&rid) {
                panic!("{what}: request {rid:#x} failed ({code:#x})");
            }
            self.pump();
            assert!(
                Instant::now() < deadline,
                "{what}: no reply for {rid:#x} within {TRAFFIC_TIMEOUT:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// (1) The wake: submit a batch of puts, then go entirely silent
/// (no pump, no datagrams flow) -- the lane must still complete
/// them (device completions wake its idle wait) and send the acks;
/// when the client resumes, every ack is there.
#[test]
fn put_acks_arrive_after_the_client_stops_sending() {
    let mut rig = Rig::spawn("silent", None, 1024 * 1024);
    const PUTS: u32 = 12;
    const PAYLOAD: usize = 4096;
    let mut rids = Vec::new();
    for i in 0..PUTS {
        let id = chunk_id(i, 0x51);
        let payload = vec![(i % 251) as u8; PAYLOAD];
        rids.push((i, rig.submit_small(0x10, &put_body(&id, &payload))));
    }
    // Total silence: the client polls nothing, sends nothing; the
    // only thing that can complete the puts is the lane's device
    // wake. (ReTransmits are client-driven -- no poll, no resend.)
    std::thread::sleep(Duration::from_millis(300));
    for (i, rid) in rids {
        rig.wait_ok(rid, &format!("silent put {i}"));
    }
    assert_eq!(
        rig.fs.attached_refusals(),
        0,
        "no attached-mode error may surface"
    );
    assert_eq!(rig.client().small_in_flight(), 0, "all acks accounted");
}

/// (2) Overload at a tiny pending cap: 8 KiB records over 64 KiB
/// segments seal constantly; puts the store cannot take yet are
/// answered with OVERLOADED (never an error, never a block), the
/// queued ones complete as the ring is driven, retries succeed, and
/// the store-side refusal counter stays 0.
#[test]
fn attached_overload_refuses_overloaded_and_stays_zero() {
    let mut rig = Rig::spawn("overload", Some(64 * 1024), 64 * 1024);
    const PUTS: u32 = 200;
    const PAYLOAD: usize = 8192;
    let mut accepted = Vec::new();
    let mut refused_ids = Vec::new();
    let mut refusal_count = 0usize;
    // A WAVE of puts goes out before any outcome is collected: the
    // cap holds eight 8 KiB records, so a wave crosses it, where a
    // one-at-a-time client never could (each put would finish before
    // the next is submitted).
    const WAVE: u32 = 24;
    let mut first = 0;
    while first < PUTS {
    let wave: Vec<(u32, [u8; 16], Vec<u8>, u64)> = (first..(first + WAVE).min(PUTS))
        .map(|i| {
            let id = chunk_id(i, 0x52);
            let body = put_body(&id, &vec![(i % 251) as u8; PAYLOAD]);
            let rid = rig.submit_small(0x10, &body);
            (i, id, body, rid)
        })
        .collect();
    for (i, id, body, rid) in wave {
        // Drain this put's outcome (keeps
        // the client's frame budget cycling; the refusal is the
        // interesting outcome, not a failure).
        let deadline = Instant::now() + TRAFFIC_TIMEOUT;
        let mut done = false;
        while !done {
            if rig.replies.remove(&rid).is_some() {
                accepted.push((i, id, body.clone()));
                done = true;
            } else if let Some(code) = rig.refusals.remove(&rid) {
                assert_eq!(
                    code, CODE_OVERLOADED,
                    "the only permitted refusal is OVERLOADED"
                );
                refusal_count += 1;
                refused_ids.push((i, id, body.clone()));
                done = true;
            } else if let Some(code) = rig.errors.remove(&rid) {
                panic!("put {i} errored ({code:#x}): not a refusal");
            } else {
                rig.pump();
                assert!(Instant::now() < deadline, "put {i} never answered");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
    first += WAVE;
    }
    assert!(
        refusal_count > 0,
        "the flood must cross the cap: {refusal_count} refusals so far"
    );
    // The queued ones complete (the ring is driven by the lane);
    // every refused put retried lands too -- the protocol's
    // retry-the-refusal story, end to end.
    for (i, id, body) in &refused_ids {
        let rid = rig.submit_small(0x10, body);
        rig.wait_ok(rid, &format!("retry of refused put {i}"));
        accepted.push((*i, *id, body.clone()));
    }
    assert_eq!(accepted.len(), PUTS as usize, "every put landed");
    assert_eq!(rig.fs.attached_refusals(), 0, "store never refused");
    assert!(rig.fs.lane_attached(), "the lane served attached");
    // And the image knows every chunk. Stop the lane and close the writer
    // cleanly so offline fsck can open redb read-only.
    let Rig {
        lanes,
        fs,
        _image: image,
        ..
    } = rig;
    for lane in lanes {
        lane.stop.store(true, std::sync::atomic::Ordering::Release);
        let _ = lane.handle.join();
    }
    let _ = fs.detach_lane();
    let _ = fs.sync_all();
    drop(fs);
    let report = DiskFs::fsck(image.path(), false).unwrap();
    assert!(report.problems.is_empty(), "fsck: {:?}", report.problems);
    assert_eq!(report.index_entries, PUTS as u64);
}

/// (3) Stop with writes in flight: the lane quiesces inside the
/// thread (outcome Ok), the store detaches cleanly, the shutdown
/// sync works standalone, every acked put is on the image, and
/// detaching a never-attached backend is harmless (trait default
/// Ok; a plain DiskFs reports a named error that main would
/// ignore).
#[test]
fn quiesce_with_writes_in_flight_then_detach() {
    let mut rig = Rig::spawn("quiesce", None, 256 * 1024);
    const PUTS: u32 = 40;
    const PAYLOAD: usize = 4096;
    let mut acked = Vec::new();
    for i in 0..PUTS {
        let id = chunk_id(i, 0x53);
        let payload = vec![(i % 251) as u8; PAYLOAD];
        let rid = rig.submit_small(0x10, &put_body(&id, &payload));
        if i < PUTS / 2 {
            // Half wait for their ack; the rest stay in flight
            // across the stop.
            rig.wait_ok(rid, &format!("put {i}"));
            acked.push((id, payload));
        } else {
            // In flight across the stop. Whether the server even
            // received it is not knowable from here, so it carries
            // no durability claim; only ACKED puts must be durable.
        }
    }
    // Give the in-flight half a moment to be mid-write, then stop.
    std::thread::sleep(Duration::from_millis(20));

    let lane = &rig.lanes[0];
    lane.request_stop();
    let deadline = Instant::now() + EXIT_TIMEOUT;
    loop {
        if lane.handle.is_finished() {
            break;
        }
        assert!(Instant::now() < deadline, "lane did not stop in time");
        std::thread::sleep(Duration::from_millis(5));
    }
    // Take the lane out of the rig to join it (joining consumes the
    // handle); `rig.fs` and the client stay usable for the checks below.
    let lane = rig.lanes.remove(0);
    lane.handle.join().expect("lane thread");
    let outcome = lane.quiesced.lock().unwrap().take();
    assert!(
        matches!(outcome, Some(Ok(()))),
        "quiesce outcome must be Ok: {outcome:?}"
    );
    assert!(rig.fs.lane_attached(), "still attached before detach");
    rig.fs.detach_lane().expect("detach after quiesce");
    assert!(!rig.fs.lane_attached(), "detached now");
    rig.fs.sync_all().expect("standalone sync_all");

    // Everything the server ACKED is durable. Stronger and exact:
    // everything the store ADMITTED (acked or not) is recovered.
    let admitted = rig.fs.payload_counters().0;
    assert!(admitted >= acked.len() as u64, "admitted {admitted}, acked {}", acked.len());
    let image = rig._image;
    drop(rig.fs);
    let reopened = DiskFs::open_readonly(image.path(), DiskOpts {
        total_bytes: 32 * 1024 * 1024,
        segment_size: 256 * 1024,
        log_len: 256 * 1024,
        verify_on_read: true,
        flush_policy: FlushPolicy::Fsync,
        pipelined: false,
        pending_cap_bytes: None,
    })
    .expect("reopen");
    for (id, payload) in &acked {
        assert_eq!(
            reopened.get(id).unwrap().as_deref(),
            Some(&payload[..]),
            "chunk {:?} after reopen",
            id[15]
        );
    }
    let report = DiskFs::fsck(image.path(), false).unwrap();
    assert!(report.problems.is_empty(), "fsck: {:?}", report.problems);
    assert_eq!(
        report.index_entries, admitted,
        "every put the store admitted is recovered: {:?}",
        report
    );

    // Detaching a never-attached backend is harmless: the trait
    // default is Ok (mem/dir), and a plain never-attached DiskFs
    // reports a named error -- the main-thread sequence ignores it
    // when `lane_attached()` was never true.
    let mem = Arc::new(snode::MemFs::new());
    assert!(mem.detach_lane().is_ok(), "mem backend: default Ok");
    assert!(!mem.lane_attached());
    let plain = DiskFs::open_readonly(image.path(), DiskOpts {
        total_bytes: 32 * 1024 * 1024,
        segment_size: 256 * 1024,
        log_len: 256 * 1024,
        verify_on_read: true,
        flush_policy: FlushPolicy::Fsync,
        pipelined: false,
        pending_cap_bytes: None,
    })
    .expect("reopen plain");
    let e = plain.detach_lane().expect_err("never attached");
    assert!(e.to_string().contains("not attached"), "{e}");
    assert!(!plain.lane_attached());
}

/// (4) Fair share: the device attaches under a cap that leaves the
/// network's SQ reserve free. With the default limits the ring is
/// built for SQ = (1 + 64) + 1024 + 16 = 1105 entries; the network
/// demands 65 of them, so the device may never hold more than 1040
/// unsent at once -- whatever a profile says.
#[test]
fn device_attaches_under_the_fair_share_cap() {
    let rig = Rig::spawn("fair-share", None, 256 * 1024);
    // The attach happens on the lane thread as it starts (after the
    // store is opened and recovered): wait for it, bounded.
    let deadline = Instant::now() + EXIT_TIMEOUT;
    while !rig.fs.lane_attached() {
        assert!(
            Instant::now() < deadline,
            "the lane did not attach the store in time"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(rig.fs.lane_attached(), "the lane attached the store");
    let device_sq = diskio::device::lane_demand().sq;
    let budget = shinkansen::bearer::iouring_batch::lane_budget(256, 64, diskio::device::lane_demand());
    let expected = budget.sq() - budget.network().sq;
    assert_eq!(
        rig.fs.device_queue_cap(),
        expected,
        "cap = SQ capacity minus the network's SQ demand"
    );
    // And that is the device's own demand plus the SQ margin, never
    // the whole queue: the network's 65 stay its own.
    assert_eq!(expected, device_sq + 16);
    assert!(expected < budget.sq());
    rig.lanes[0].request_stop();
    let deadline = Instant::now() + EXIT_TIMEOUT;
    while !rig.lanes[0].handle.is_finished() {
        assert!(Instant::now() < deadline, "lane did not stop in time");
        std::thread::sleep(Duration::from_millis(5));
    }
}
