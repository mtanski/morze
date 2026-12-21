//! Pipelined (deferred-ticket) disk execution end to end: a real
//! segment store behind `spawn_lanes` handlers that return
//! `Pending`; completions flow diskio tickets -> backend registry
//! -> lane drain -> `Session::complete_by_key` -> client.
//!
//! Covers: put/get roundtrip, read-your-writes ordering for
//! back-to-back pipelined puts to one id (FIFO worker-free ticket
//! pipeline: the get observes the second put), not-found, and a
//! concurrent batch all completing exactly once.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::transport::Budget;
use snode::disk_fs::{DiskFs, DiskOpts, FlushPolicy};

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn tmp_image(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("mz-pipelined-{}-{}.img", std::process::id(), tag));
    let _ = std::fs::remove_file(&p);
    p
}

/// Removes the backing image when dropped -- success, assertion
/// failure, or panic alike (Drop runs on unwind): these 16 MiB
/// files used to pile up in the temp dir. The guard is owned by
/// the Rig / test fn, never by the `make_fs` closure, which drops
/// as soon as `spawn_lanes*` returns (mid-run).
struct TempImage(PathBuf);

impl Drop for TempImage {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct Rig {
    client: Option<Session<BatchIoUring>>,
    replies: std::collections::HashMap<u64, Vec<u8>>,
    stream_chunks: std::collections::HashMap<u64, Vec<u8>>,
    errors: std::collections::HashMap<u64, u16>,
    _lanes: Vec<snode::Lane>,
    _image: TempImage,
}

impl Rig {
    fn spawn(tag: &str) -> Self {
        Self::spawn_policy(tag, FlushPolicy::Fsync)
    }

    fn spawn_policy(tag: &str, policy: FlushPolicy) -> Self {
        let image = TempImage(tmp_image(tag));
        let image_path = image.0.clone();
        let lanes = snode::spawn_lanes_with_limits(
            1,
            |_lane| -> io::Result<(BatchIoUring, std::net::SocketAddr)> {
                let bearer =
                    BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536)?;
                let addr = bearer.local_addr();
                Ok((bearer, addr))
            },
            move |_lane| -> io::Result<Arc<DiskFs>> {
                Ok(Arc::new(DiskFs::open(
                    &image_path,
                    DiskOpts {
                        total_bytes: 64 * 1024 * 1024,
                        segment_size: 1024 * 1024,
                        log_len: 256 * 1024,
                        verify_on_read: true,
                        flush_policy: policy,
                        pipelined: true,
                        pending_cap_bytes: None,
                    },
                )?))
            },
            None,
            shinkansen::config::Limits::default(),
        )
        .unwrap();
        let addr = lanes[0].port;
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
        // spawn_lanes reports the lane's bound port; rebuild the
        // full addr from it (loopback).
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], addr));
        Self {
            client: Some(Session::client(
                bearer,
                Budget::new(64, 65536),
                addr,
            )),
            replies: Default::default(),
            stream_chunks: Default::default(),
            errors: Default::default(),
            _lanes: lanes,
            _image: image,
        }
    }

    fn client(&mut self) -> &mut Session<BatchIoUring> {
        self.client.as_mut().unwrap()
    }

    /// Poll once, recording completions.
    fn pump(&mut self) {
        let c = self.client();
        for ev in c.poll(now_ms()) {
            eprintln!("DEBUG client event disc={:?}", std::mem::discriminant(&ev));
            use shinkansen::rpc::dispatch::Event;
            match ev {
                Event::Completed { request_id, reply } => {
                    self.replies.insert(request_id, reply.body());
                }
                // Streamed replies surface chunkwise: fold the
                // accumulated chunk bodies into replies at LAST.
                Event::StreamCompleted { request_id, .. } => {
                    if let Some(b) = self.stream_chunks.remove(&request_id) {
                        self.replies.insert(request_id, b);
                    }
                }
                Event::StreamChunk {
                    request_id, reply, ..
                } => {
                    self.stream_chunks
                        .entry(request_id)
                        .or_default()
                        .extend_from_slice(&reply.body());
                }
                Event::TimedOut { request_id } => {
                    self.errors.insert(request_id, 0xFFFF);
                }
                _ => {}
            }
        }
    }

    /// Submit with handshake + credit retry (fresh client per rig).
    fn submit_small(&mut self, op: u8, body: &[u8]) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(30);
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

    fn wait_reply(&mut self, rid: u64) -> Vec<u8> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(b) = self.replies.remove(&rid) {
                return b;
            }
            if let Some(code) = self.errors.remove(&rid) {
                panic!("request {rid:#x} failed with code {code:#x}");
            }
            self.pump();
            assert!(Instant::now() < deadline, "reply deadline for {rid:#x}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn chunk_id(n: u8) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[0] = n;
    id[15] = n;
    id
}

fn put_body(id: &[u8; 16], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + payload.len());
    body.extend_from_slice(id);
    body.extend_from_slice(payload);
    body
}

#[test]
fn pipelined_put_get_roundtrip_and_overwrite_ordering() {
    let mut rig = Rig::spawn("roundtrip");
    let a = chunk_id(1);

    // Back-to-back pipelined puts to the same id, then a get --
    // all issued before any poll drives completion. FIFO ticket
    // order + index-at-stage: the get observes the second put.
    let r1 = rig.submit_small(0x10, &put_body(&a, b"first"));
    let r2 = rig.submit_small(0x10, &put_body(&a, b"second"));
    let r3 = rig.submit_small(0x11, &a);
    assert_eq!(rig.wait_reply(r1), b"ok".to_vec());
    assert_eq!(rig.wait_reply(r2), b"ok".to_vec());
    let got = rig.wait_reply(r3);
    assert_eq!(&got[..], b"second", "get reads own latest pipelined put");

    // Miss: Err reply whose body() is the NOT_FOUND message.
    let miss = chunk_id(2);
    let r4 = rig.submit_small(0x11, &miss);
    assert_eq!(rig.wait_reply(r4), b"not found".to_vec());
}

#[test]
fn pipelined_concurrent_batch_completes_exactly_once() {
    let mut rig = Rig::spawn("batch");
    // 8 pipelined puts, distinct ids, issued back to back.
    let mut puts = Vec::new();
    for i in 0..8u8 {
        let id = chunk_id(10 + i);
        let payload = format!("payload-{i}");
        puts.push((rig.submit_small(0x10, &put_body(&id, payload.as_bytes())), id, payload));
    }
    // (scale repro lives in pipelined_scale_unique_ids below)
    for (rid, _, _) in &puts {
        assert_eq!(rig.wait_reply(*rid), b"ok".to_vec());
    }
    // Each get returns its own payload (no cross-talk between
    // tickets/sessions).
    for (_, id, payload) in &puts {
        let r = rig.submit_small(0x11, id);
        let got = rig.wait_reply(r);
        assert_eq!(&got[..], payload.as_bytes());
    }
    // Nothing left in flight: a second wait on a completed id
    // would hang; instead assert the session drained clean.
    assert_eq!(rig.client().small_in_flight(), 0);
}

/// Bench-shaped large payloads under Delayed policy: 4KiB
/// records (unaligned offsets, staging-cap batch closes, segment
/// seals) pipelined through one lane.
#[test]
fn pipelined_large_payloads_delayed() {
    let mut rig = Rig::spawn_policy("large", FlushPolicy::Delayed);
    let uniq_id = |i: u32| -> [u8; 16] {
        let mut id = [0u8; 16];
        id[..4].copy_from_slice(&i.to_le_bytes());
        id[15] = 0xCD;
        id
    };
    let mut put_rids = Vec::new();
    for i in 0..600u32 {
        let payload = vec![(i % 251) as u8; 4096];
        let rid = rig.submit_small(0x10, &put_body(&uniq_id(i), &payload));
        put_rids.push(rid);
        if i % 16 == 0 {
            rig.pump();
        }
    }
    for (i, rid) in put_rids.iter().enumerate() {
        assert_eq!(rig.wait_reply(*rid), b"ok".to_vec(), "put {i}");
    }
    for i in 0..600u32 {
        let rid = rig.submit_small(0x11, &uniq_id(i));
        let got = rig.wait_reply(rid);
        assert_eq!(&got[..], &vec![(i % 251) as u8; 4096][..], "get {i} payload");
    }
}

/// Bench topology: 4 lanes, ONE worker thread owning 4 client
/// sessions (one per lane), chunk->lane hashed placement,
/// 4KiB payloads, Delayed policy -- the shape that failed gets
/// on raw slices.
#[test]
fn pipelined_four_lanes_one_worker() {
    use shinkansen::rpc::dispatch::Event;
    // Guards live in the test fn scope (removed on drop, however
    // the test ends); the closures get plain path clones.
    let images: Vec<TempImage> =
        (0..4).map(|i| TempImage(tmp_image(&format!("four-{i}")))).collect();
    let paths: Vec<PathBuf> = images.iter().map(|t| t.0.clone()).collect();
    let lanes = snode::spawn_lanes_with_limits(
        4,
        |_lane| -> io::Result<(BatchIoUring, std::net::SocketAddr)> {
            let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536)?;
            let addr = bearer.local_addr();
            Ok((bearer, addr))
        },
        move |lane| -> io::Result<Arc<DiskFs>> {
            Ok(Arc::new(DiskFs::open(
                &paths[lane],
                DiskOpts {
                    total_bytes: 64 * 1024 * 1024,
                    segment_size: 1024 * 1024,
                    log_len: 256 * 1024,
                    verify_on_read: true,
                    flush_policy: FlushPolicy::Delayed,
                    pipelined: true,
                    pending_cap_bytes: None,
                },
            )?))
        },
        None,
        shinkansen::config::Limits {
            max_outstanding_smalls: 1024,
            ..shinkansen::config::Limits::default()
        },
    )
    .unwrap();
    let lane_addrs: Vec<std::net::SocketAddr> = lanes
        .iter()
        .map(|l| std::net::SocketAddr::from(([127, 0, 0, 1], l.port)))
        .collect();
    // One worker, four sessions (one socket per lane, bench-style).
    let mut sessions: Vec<Session<BatchIoUring>> = lane_addrs
        .iter()
        .map(|a| {
            Session::client(
                BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap(),
                Budget::new(1024, 65536),
                *a,
            )
        })
        .collect();
    // Keyed by (session lane, request id): every lane server
    // assigns session 1, so rids collide across sessions.
    let mut replies: std::collections::HashMap<(usize, u64), Vec<u8>> = Default::default();
    let mut pump_all = |sessions: &mut Vec<Session<BatchIoUring>>,
                        replies: &mut std::collections::HashMap<(usize, u64), Vec<u8>>,
                        chunks: &mut std::collections::HashMap<(usize, u64), Vec<u8>>| {
        for (lane, s) in sessions.iter_mut().enumerate() {
            for ev in s.poll(now_ms()) {
                let rid_of = match &ev {
                    Event::Completed { request_id, .. } => Some(*request_id),
                    Event::StreamChunk { request_id, .. } => Some(*request_id),
                    Event::StreamCompleted { request_id, .. } => Some(*request_id),
                    Event::TimedOut { request_id } => Some(*request_id),
                    _ => None,
                };
                if rid_of == Some(0x100000098) {
                    eprintln!("DEBUG client ev lane={lane} disc={:?}", std::mem::discriminant(&ev));
                }
                match ev {
                    Event::Completed { request_id, reply } => {
                        replies.insert((lane, request_id), reply.body());
                    }
                    Event::StreamChunk { request_id, reply, .. } => {
                        chunks
                            .entry((lane, request_id))
                            .or_default()
                            .extend_from_slice(&reply.body());
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        if let Some(b) = chunks.remove(&(lane, request_id)) {
                            replies.insert((lane, request_id), b);
                        }
                    }
                    _ => {}
                }
            }
        }
    };
    let _ = &mut pump_all;

    let uniq_id = |i: u32| -> [u8; 16] {
        let mut id = [0u8; 16];
        id[..4].copy_from_slice(&i.to_le_bytes());
        id[15] = 0xEF;
        id
    };
    let lane_of = |id: &[u8; 16]| snode::lane_for(id, 4) as usize;
    const PAYSIZE: usize = 65536;
    // Streamed submit with retry (fragmented puts: reply lands as
    // StreamCompleted; record the folded body like pump_all does).
    let submit_stream_retry = |sessions: &mut Vec<Session<BatchIoUring>>,
                               replies: &mut std::collections::HashMap<(usize, u64), Vec<u8>>,
                               chunks: &mut std::collections::HashMap<(usize, u64), Vec<u8>>,
                               lane: usize,
                               op: u8,
                               body: &[u8]| -> u64 {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match sessions[lane].submit_stream(op, 0, 0, body, 30_000, now_ms()) {
                Ok(rid) => return rid,
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                    for (l2, s) in sessions.iter_mut().enumerate() {
                        for ev in s.poll(now_ms()) {
                            match ev {
                                Event::Completed { request_id, reply } => {
                                    replies.insert((l2, request_id), reply.body());
                                }
                                Event::StreamChunk { request_id, reply, .. } => {
                                    chunks
                                        .entry((l2, request_id))
                                        .or_default()
                                        .extend_from_slice(&reply.body());
                                }
                                Event::StreamCompleted { request_id, .. } => {
                                    if let Some(b) = chunks.remove(&(l2, request_id)) {
                                        replies.insert((l2, request_id), b);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    assert!(Instant::now() < deadline, "stream submit deadline");
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(e) => panic!("submit_stream: {e:?}"),
            }
        }
    };
    let mut stream_chunks: std::collections::HashMap<(usize, u64), Vec<u8>> = Default::default();
    let mut put_rids: Vec<(usize, u64, u32)> = Vec::new();
    // Wave-paced submits (64 outstanding): an unpaced 750/lane
    // burst overruns the servers' kernel recv buffers and drops
    // fragments before assembly -- transport overload, not a
    // product path (bench clients are inflight-paced the same way).
    let mut wave: Vec<(usize, u64)> = Vec::new();
    for i in 0..3000u32 {
        let id = uniq_id(i);
        let payload = vec![(i % 251) as u8; PAYSIZE];
        let lane = lane_of(&id);
        let rid = submit_stream_retry(
            &mut sessions,
            &mut replies,
            &mut stream_chunks,
            lane,
            0x10,
            &put_body(&id, &payload),
        );
        put_rids.push((lane, rid, i));
        wave.push((lane, rid));
        if wave.len() == 64 {
            pump_all(&mut sessions, &mut replies, &mut stream_chunks);
            let deadline = Instant::now() + Duration::from_secs(30);
            while wave.iter().any(|k| !replies.contains_key(k)) {
                pump_all(&mut sessions, &mut replies, &mut stream_chunks);
                assert!(Instant::now() < deadline, "wave drain deadline");
                std::thread::sleep(Duration::from_millis(1));
            }
            wave.clear();
        }
    }
    if !wave.is_empty() {
        let deadline = Instant::now() + Duration::from_secs(30);
        while wave.iter().any(|k| !replies.contains_key(k)) {
            pump_all(&mut sessions, &mut replies, &mut stream_chunks);
            assert!(Instant::now() < deadline, "wave drain deadline");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    for (lane, rid, i) in &put_rids {
        loop {
            if let Some(b) = replies.remove(&(*lane, *rid)) {
                assert_eq!(b, b"ok".to_vec(), "put {i}");
                break;
            }
            pump_all(&mut sessions, &mut replies, &mut stream_chunks);
            assert!(Instant::now() < deadline, "put {i} deadline");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    for i in 0..3000u32 {
        let id = uniq_id(i);
        let lane = lane_of(&id);
        let rid = submit_stream_retry(
            &mut sessions,
            &mut replies,
            &mut stream_chunks,
            lane,
            0x11,
            &id,
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(got) = replies.remove(&(lane, rid)) {
                assert_eq!(
                    &got[..],
                    &vec![(i % 251) as u8; PAYSIZE][..],
                    "get {i} payload"
                );
                break;
            }
            pump_all(&mut sessions, &mut replies, &mut stream_chunks);
            assert!(Instant::now() < deadline, "get {i} deadline");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    drop(lanes);
    drop(sessions);
}

/// Streamed (fragmented) 64KiB put through the deferred handler.
#[test]
fn pipelined_streamed_put_large() {
    let mut rig = Rig::spawn_policy("streamed", FlushPolicy::Delayed);
    // Establish first (submit_stream gates like submit_small).
    let id = chunk_id(42);
    let payload = vec![0x5Au8; 65536];
    let body = put_body(&id, &payload);
    let deadline = Instant::now() + Duration::from_secs(10);
    let rid = loop {
        match rig.client().submit_stream(0x10, 0, 0, &body, 30_000, now_ms()) {
            Ok(rid) => break rid,
            Err(SubmitError::Handshake) => {
                rig.pump();
                assert!(Instant::now() < deadline, "handshake deadline");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("submit_stream: {e:?}"),
        }
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(b) = rig.replies.remove(&rid) {
            assert_eq!(b, b"ok".to_vec());
            break;
        }
        rig.pump();
        assert!(Instant::now() < deadline, "streamed put reply deadline");
        std::thread::sleep(Duration::from_millis(1));
    }
    // And the get returns the payload. The reply exceeds 32 KiB,
    // so it streams back: the get must be a streamed submit (it
    // registers the receiving grant state -- bench does the same).
    let rg = rig
        .client()
        .submit_stream(0x11, 0, 0, &id, 30_000, now_ms())
        .unwrap();
    let got = rig.wait_reply(rg);
    assert_eq!(&got[..], &payload[..]);
}

/// Bench-shaped burst: thousands of unique-id put/get pairs
/// pipelined through one lane (the shape that exposed get
/// failures at scale on raw slices).
#[test]
fn pipelined_scale_unique_ids() {
    let mut rig = Rig::spawn("scale");
    let uniq_id = |i: u32| -> [u8; 16] {
        let mut id = [0u8; 16];
        id[..4].copy_from_slice(&i.to_le_bytes());
        id[15] = 0xAB;
        id
    };
    let mut put_rids = Vec::new();
    for i in 0..2000u32 {
        let payload = format!("chunk-{i}-payload-padding-to-64B-x");
        let rid = rig.submit_small(0x10, &put_body(&uniq_id(i), payload.as_bytes()));
        put_rids.push(rid);
        if i % 64 == 0 {
            rig.pump();
        }
    }
    for (i, rid) in put_rids.iter().enumerate() {
        let body = rig.wait_reply(*rid);
        assert_eq!(body, b"ok".to_vec(), "put {i} reply");
    }
    for i in 0..2000u32 {
        let rid = rig.submit_small(0x11, &uniq_id(i));
        let got = rig.wait_reply(rid);
        assert_eq!(
            &got[..],
            format!("chunk-{i}-payload-padding-to-64B-x").as_bytes(),
            "get {i} payload"
        );
        if i % 64 == 0 {
            rig.pump();
        }
    }
}
