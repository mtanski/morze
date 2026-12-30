use super::*;
use std::path::{Path, PathBuf};

use inner::DirectDev;
use laneio::{domain_of, tag, Ring, RingSource, DOMAIN_DEVICE, DOMAIN_NETWORK};

fn tmp(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("mz-diskio-{}-{}.img", std::process::id(), name));
    let _ = std::fs::remove_file(&p);
    p
}

struct Cleanup(PathBuf);

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn lane_ring() -> (Arc<Ring>, Arc<RingSource>) {
    let ring = Arc::new(Ring::new(RING_DEPTH, 2 * RING_DEPTH).unwrap());
    let source = Arc::new(RingSource::new(Arc::clone(&ring), DOMAIN_DEVICE));
    (ring, source)
}

fn drive_record(ring: &Ring) -> Vec<(u64, i32)> {
    let _ = ring.with(|io| io.submit());
    let mut got: Vec<(u64, i32)> = Vec::new();
    ring.with(|io| {
        for cqe in io.completion() {
            got.push((cqe.user_data(), cqe.result()));
        }
    });
    for (ud, res) in &got {
        ring.park(*ud, *res);
    }
    got
}

fn drive_until_device_cqe(ring: &Ring) {
    drive_until_device_cqes(ring, 1);
}

fn drive_until_device_cqes(ring: &Ring, n: usize) {
    let mut seen = 0;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut iters = 0u32;
    while std::time::Instant::now() < deadline {
        let got = drive_record(ring);
        seen += got
            .iter()
            .filter(|(ud, _)| domain_of(*ud) == DOMAIN_DEVICE)
            .count();
        if seen >= n {
            return;
        }
        if iters < 100 {
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        iters = iters.saturating_add(1);
    }
    panic!("only {seen} of {n} device completions ever arrived");
}

fn attached_dev_cfg(p: &Path) -> DeviceConfig {
    DeviceConfig {
        path: p.to_path_buf(),
        mode: IoMode::Direct,
        read_only: false,
        create_bytes: Some(4 * 1024 * 1024),
        nsid: 1,
        flush_policy: FlushPolicy::Fsync,
    }
}

#[test]
fn direct_write_read_roundtrip() {
    let p = tmp("roundtrip");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
    assert_eq!(dev.size(), 4 * 1024 * 1024);
    dev.write_all_sync(0, b"hello meta").unwrap();
    let mut a = AlignedBuf::zeroed(4096);
    a[..5].copy_from_slice(b"AAAAA");
    let mut b = AlignedBuf::zeroed(8192);
    b[..4].copy_from_slice(b"BBBB");
    dev.write_batch(&[
        BatchWrite {
            offset: 4096,
            data: &a[..],
        },
        BatchWrite {
            offset: 8192,
            data: &b[..],
        },
    ])
    .unwrap();
    let mut out = [0u8; 10];
    dev.read_exact_at(&mut out, 0).unwrap();
    assert_eq!(&out, b"hello meta");
    let mut out2 = vec![0u8; 8192];
    dev.read_exact_at(&mut out2[4096..], 4096).unwrap();
    assert_eq!(&out2[4096..4101], b"AAAAA");
    dev.read_exact_at(&mut out2, 8192).unwrap();
    assert_eq!(&out2[..4], b"BBBB");
    let mut mid = [0u8; 4];
    dev.read_exact_at(&mut mid, 8194).unwrap();
    assert_eq!(&mid, b"BB\0\0");
}

#[test]
fn io_counters_count_submitted_device_ops() {
    let p = tmp("counters");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
    assert_eq!(dev.io_counters(), IoCounters::default());

    dev.write_all_sync(0, b"hello meta").unwrap();
    let c = dev.io_counters();
    assert_eq!(c.dev_writes, 1, "{c:?}");
    assert_eq!(c.dev_write_bytes, 4096, "{c:?}");
    assert_eq!(c.dev_syncs, 1, "{c:?}");
    assert_eq!(c.dev_reads, 0, "{c:?}");
    assert_eq!(c.dev_read_bytes, 0, "{c:?}");

    let mut a = AlignedBuf::zeroed(4096);
    a[..5].copy_from_slice(b"AAAAA");
    let mut b = AlignedBuf::zeroed(8192);
    b[..4].copy_from_slice(b"BBBB");
    dev.write_batch(&[
        BatchWrite {
            offset: 4096,
            data: &a[..],
        },
        BatchWrite {
            offset: 8192,
            data: &b[..],
        },
    ])
    .unwrap();
    let c = dev.io_counters();
    assert_eq!(c.dev_writes, 3, "{c:?}");
    assert_eq!(c.dev_write_bytes, 4096 + 4096 + 8192, "{c:?}");
    assert_eq!(c.dev_syncs, 2, "{c:?}");

    let mut out = [0u8; 10];
    dev.read_exact_at(&mut out, 0).unwrap();
    let c = dev.io_counters();
    assert_eq!(c.dev_reads, 1, "{c:?}");
    assert_eq!(c.dev_read_bytes, 4096, "{c:?}");

    let mut mid = [0u8; 4];
    dev.read_exact_at(&mut mid, 8194).unwrap();
    let c = dev.io_counters();
    assert_eq!(c.dev_reads, 2, "{c:?}");
    assert_eq!(c.dev_read_bytes, 8192, "{c:?}");

    let mut w = AlignedBuf::zeroed(4096);
    w[..3].copy_from_slice(b"XYZ");
    let wtoken = dev.submit_write(4096, Arc::new(w), 4096).unwrap();
    let c = dev.io_counters();
    assert_eq!(c.dev_writes, 4, "{c:?}");
    assert_eq!(c.dev_write_bytes, 4096 + 4096 + 8192 + 4096, "{c:?}");

    let rtoken = match dev.submit_read(0, AlignedBuf::zeroed(4096)) {
        Ok(t) => t,
        Err((e, _)) => panic!("submit_read failed: {e}"),
    };
    let c = dev.io_counters();
    assert_eq!(c.dev_reads, 3, "{c:?}");
    assert_eq!(c.dev_read_bytes, 8192 + 4096, "{c:?}");

    dev.sync().unwrap();
    assert_eq!(dev.io_counters().dev_syncs, 3, "{c:?}");
    let stoken = dev.submit_sync().unwrap();
    assert_eq!(dev.io_counters().dev_syncs, 4, "{c:?}");

    let mut seen_w = false;
    let mut seen_r = false;
    let mut seen_s = false;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut spins = 0usize;
    while std::time::Instant::now() < deadline {
        for c in dev.poll_completions() {
            match c {
                DevCompletion::Write { token, result } => {
                    assert_eq!(token, wtoken);
                    result.unwrap();
                    seen_w = true;
                }
                DevCompletion::Read { token, result } => {
                    assert_eq!(token, rtoken);
                    result.unwrap();
                    seen_r = true;
                }
                DevCompletion::Sync { token, result } => {
                    assert_eq!(token, stoken);
                    result.unwrap();
                    seen_s = true;
                }
                other => panic!("unexpected completion: {other:?}"),
            }
        }
        if seen_w && seen_r && seen_s {
            break;
        }
        if spins < 100 {
            spins += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    assert!(seen_w && seen_r && seen_s, "all async ops completed");
    let c = dev.io_counters();
    assert_eq!(c.dev_writes, 4, "{c:?}");
    assert_eq!(c.dev_reads, 3, "{c:?}");
    assert_eq!(c.dev_syncs, 4, "{c:?}");
}

#[test]
fn plp_write_read_roundtrip() {
    let p = tmp("plp");
    let _clean = Cleanup(p.clone());
    let cfg = DeviceConfig {
        path: p.clone(),
        mode: IoMode::Direct,
        read_only: false,
        create_bytes: Some(4 * 1024 * 1024),
        nsid: 1,
        flush_policy: FlushPolicy::None,
    };
    let dev = BlockDevice::open(&cfg).unwrap();
    dev.write_all_sync(0, b"plp-meta").unwrap();
    let mut buf = AlignedBuf::zeroed(4096);
    buf[..3].copy_from_slice(b"XYZ");
    dev.write_batch(&[BatchWrite {
        offset: 4096,
        data: &buf[..],
    }])
    .unwrap();
    let mut out = [0u8; 8];
    dev.read_exact_at(&mut out, 0).unwrap();
    assert_eq!(&out, b"plp-meta");
    let mut out2 = [0u8; 3];
    dev.read_exact_at(&mut out2, 4096).unwrap();
    assert_eq!(&out2, b"XYZ");
}

#[test]
fn async_submit_poll_roundtrip() {
    let p = tmp("async");
    let _clean = Cleanup(p.clone());
    let cfg = DeviceConfig {
        path: p.clone(),
        mode: IoMode::Direct,
        read_only: false,
        create_bytes: Some(4 * 1024 * 1024),
        nsid: 1,
        flush_policy: FlushPolicy::Delayed { max_ms: 50 },
    };
    let dev = BlockDevice::open(&cfg).unwrap();

    let mut wbuf = AlignedBuf::zeroed(4096);
    wbuf[..5].copy_from_slice(b"ASYNC");
    let wtoken = dev.submit_write(0, Arc::new(wbuf), 4096).unwrap();
    let stoken = dev.submit_sync().unwrap();
    assert_ne!(wtoken, 0);
    assert_ne!(stoken, 0);
    assert_ne!(wtoken, stoken);

    let mut seen_write = false;
    let mut seen_sync = false;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut spins = 0usize;
    while std::time::Instant::now() < deadline {
        for c in dev.poll_completions() {
            match c {
                DevCompletion::Write { token, result } => {
                    assert_eq!(token, wtoken);
                    result.unwrap();
                    seen_write = true;
                }
                DevCompletion::Sync { token, result } => {
                    assert_eq!(token, stoken);
                    result.unwrap();
                    seen_sync = true;
                }
                other => panic!("unexpected completion: {other:?}"),
            }
        }
        if seen_write && seen_sync {
            break;
        }
        if spins < 100 {
            spins += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    assert!(seen_write && seen_sync, "both async ops completed");

    let rtoken = match dev.submit_read(0, AlignedBuf::zeroed(4096)) {
        Ok(t) => t,
        Err((e, _)) => panic!("submit_read failed: {e}"),
    };
    let mut seen_read = false;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut spins = 0usize;
    while std::time::Instant::now() < deadline {
        for c in dev.poll_completions() {
            if let DevCompletion::Read { token, result } = c {
                assert_eq!(token, rtoken);
                let buf = result.unwrap();
                assert_eq!(&buf[..5], b"ASYNC");
                seen_read = true;
            }
        }
        if seen_read {
            break;
        }
        if spins < 100 {
            spins += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    assert!(seen_read, "async read completed");
    let mut out = [0u8; 5];
    dev.read_exact_at(&mut out, 0).unwrap();
    assert_eq!(&out, b"ASYNC");
}

#[test]
fn attached_blocking_wrappers_refuse_and_swallow_nothing() {
    let p = tmp("attached-refuse");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
    dev.write_all_sync(0, b"persist").unwrap();

    let (ring, source) = lane_ring();
    dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>)
        .unwrap();

    let mut w = AlignedBuf::zeroed(4096);
    w[..4].copy_from_slice(b"WKID");
    let token = dev.submit_write(4096, Arc::new(w), 4096).unwrap();
    drive_until_device_cqe(&ring);
    assert!(ring.pending(DOMAIN_DEVICE), "write CQE parked in the inbox");
    let before = dev.io_counters();

    ring.park(tag(DOMAIN_NETWORK) | 0xE1, 42);
    assert!(ring.pending(DOMAIN_NETWORK));

    let mut out = [0u8; 7];
    let e = dev.read_exact_at(&mut out, 0).unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    let e = dev.write_all_sync(8192, b"late").unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    let batch_buf = AlignedBuf::zeroed(4096);
    let e = dev
        .write_batch(&[BatchWrite {
            offset: 12288,
            data: batch_buf.as_slice(),
        }])
        .unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    let e = dev.sync().unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    let e = dev.wait_completions().unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");

    assert_eq!(dev.io_counters(), before, "refused calls submitted nothing");
    assert!(ring.pending(DOMAIN_DEVICE), "device completion untouched");
    assert!(ring.pending(DOMAIN_NETWORK), "foreign completion untouched");

    let mut got = dev.poll_completions();
    assert_eq!(got.len(), 1);
    match got.pop().unwrap() {
        DevCompletion::Write { token: t, result } => {
            assert_eq!(t, token);
            result.unwrap();
        }
        other => panic!("expected the write completion, got {other:?}"),
    }
    let mut foreign = Vec::new();
    ring.take(DOMAIN_NETWORK, &mut foreign);
    assert_eq!(foreign, vec![(tag(DOMAIN_NETWORK) | 0xE1, 42)]);

    assert!(!dev.has_inflight());
    dev.detach_lane().unwrap();
    dev.write_all_sync(16384, b"standalone").unwrap();
    let mut out = [0u8; 10];
    dev.read_exact_at(&mut out, 0).unwrap();
    assert_eq!(&out[..7], b"persist");
    dev.read_exact_at(&mut out, 4096).unwrap();
    assert_eq!(&out[..4], b"WKID");
    dev.read_exact_at(&mut out, 16384).unwrap();
    assert_eq!(&out, b"standalone");
}

#[test]
fn device_attach_detach_refuse_ops_in_flight() {
    let p = tmp("attach-inflight");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
    let (ring, source) = lane_ring();

    let mut w = AlignedBuf::zeroed(4096);
    w[..3].copy_from_slice(b"RUN");
    let wtoken = dev.submit_write(0, Arc::new(w), 4096).unwrap();
    let e = dev
        .attach_lane(Arc::clone(&source) as Arc<dyn Source>)
        .unwrap_err();
    assert!(e.to_string().contains("in flight"), "{e}");
    let mut landed = false;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut spins = 0usize;
    while std::time::Instant::now() < deadline {
        for c in dev.poll_completions() {
            match c {
                DevCompletion::Write { token, result } => {
                    assert_eq!(token, wtoken);
                    result.unwrap();
                    landed = true;
                }
                _ => panic!("unexpected completion"),
            }
        }
        if landed {
            break;
        }
        if spins < 100 {
            spins += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    assert!(landed && !dev.has_inflight());
    dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>)
        .unwrap();
    let e = dev
        .attach_lane(Arc::clone(&source) as Arc<dyn Source>)
        .unwrap_err();
    assert!(e.to_string().contains("already attached"), "{e}");

    let rtoken = match dev.submit_read(0, AlignedBuf::zeroed(4096)) {
        Ok(t) => t,
        Err((e, _)) => panic!("submit_read failed: {e}"),
    };
    let e = dev.detach_lane().unwrap_err();
    assert!(e.to_string().contains("in flight"), "{e}");
    drive_until_device_cqe(&ring);
    let mut got = dev.poll_completions();
    assert_eq!(got.len(), 1);
    match got.pop().unwrap() {
        DevCompletion::Read { token, result } => {
            assert_eq!(token, rtoken);
            result.unwrap();
        }
        other => panic!("unexpected completion: {other:?}"),
    }
    assert!(!dev.has_inflight());
    dev.detach_lane().unwrap();
    let e = dev.detach_lane().unwrap_err();
    assert!(e.to_string().contains("not attached"), "{e}");
    dev.write_all_sync(8192, b"after detach").unwrap();
}

#[test]
fn lane_demand_mirrors_the_ring_depth() {
    assert_eq!(
        lane_demand(),
        laneio::Demand {
            sq: RING_DEPTH,
            cq: RING_DEPTH,
        }
    );
    assert_eq!(lane_demand().sq, RING_DEPTH);
}

#[test]
fn attached_poll_does_not_submit_when_nothing_queued() {
    let p = tmp("attached_no_empty_submit");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
    let ring = Arc::new(Ring::new(32, 64).unwrap());
    let source = Arc::new(RingSource::new(Arc::clone(&ring), DOMAIN_DEVICE));
    dev.attach_lane(source).unwrap();

    let _tok = dev
        .submit_read(0, unsafe { AlignedBuf::uninit(4096) })
        .map_err(|(e, _)| e)
        .unwrap();
    assert!(dev.poll_completions().is_empty());
    let after_first = ring.enters_snapshot().sites[laneio::enters::DEVICE_SUBMIT].total();
    assert_eq!(after_first, 1, "initial queued read submits once");

    for _ in 0..5 {
        assert!(dev.poll_completions().is_empty());
    }
    let after_polls = ring.enters_snapshot().sites[laneio::enters::DEVICE_SUBMIT].total();
    assert_eq!(
        after_polls, after_first,
        "attached poll must not call source.submit() when nothing is queued"
    );

    drive_until_device_cqes(&ring, 1);
    assert_eq!(dev.poll_completions().len(), 1);
    dev.detach_lane().unwrap();
}

#[test]
fn token_generation_prevents_aba_when_done_unconsumed() {
    let p = tmp("token-aba");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();

    let blk_a = vec![0xA5u8; 4096];
    let blk_b = vec![0x5Au8; 4096];
    dev.write_all_sync(0, &blk_a).unwrap();
    dev.write_all_sync(4096, &blk_b).unwrap();

    let direct = dev.direct_for_test();

    let token_a = dev
        .submit_read(0, unsafe { AlignedBuf::uninit(4096) })
        .map_err(|(e, _)| e)
        .unwrap();
    direct.harvest_more_for_test().unwrap();
    assert_eq!(direct.done_len_for_test(), 1);

    let token_b = dev
        .submit_read(4096, unsafe { AlignedBuf::uninit(8192) })
        .map_err(|(e, _)| e)
        .unwrap();
    assert_ne!(
        token_a, token_b,
        "reused slab slot must carry a new generation"
    );
    assert_eq!(
        token_a & DirectDev::TOKEN_SLOT_MASK_TEST,
        token_b & DirectDev::TOKEN_SLOT_MASK_TEST,
        "test must exercise slot reuse"
    );
    assert_eq!(token_b >> 48, 0, "token must stay within 48 bits");

    direct.route_completion_for_test(token_a, 4096);
    assert_eq!(direct.live_for_test(), 1);

    match direct.wait_for_for_test(token_b).unwrap() {
        DevCompletion::Read {
            result: Ok(buf),
            token,
        } => {
            assert_eq!(token, token_b);
            assert_eq!(buf.len(), 8192);
            assert!(buf.as_slice()[..4096].iter().all(|&b| b == 0x5A));
        }
        _ => panic!("expected Ok Read completion for op B"),
    }

    let done = dev.poll_completions();
    assert_eq!(done.len(), 1);
    match &done[0] {
        DevCompletion::Read {
            result: Ok(buf),
            token,
        } => {
            assert_eq!(*token, token_a);
            assert_eq!(buf.len(), 4096);
            assert!(buf.as_slice().iter().all(|&b| b == 0xA5));
        }
        _ => panic!("expected Ok Read completion for op A"),
    }
}

#[test]
fn read_fixed_hit_path_and_bytes_match() {
    let required_bytes = (DEFAULT_FIXED_READ_SLOTS * DEFAULT_FIXED_READ_SLOT_SIZE) as u64;
    unsafe {
        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut rl) == 0 && rl.rlim_cur < required_bytes {
            let target = rl.rlim_max.min(64 * 1024 * 1024).max(rl.rlim_cur);
            if target > rl.rlim_cur {
                rl.rlim_cur = target;
                let _ = libc::setrlimit(libc::RLIMIT_MEMLOCK, &rl);
            }
        }
    }
    let p = tmp("read-fixed-hit");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
    let Some(pool) = dev.read_fixed_pool() else {
        return;
    };
    assert!(pool.slots() >= 16 && pool.slots() <= DEFAULT_FIXED_READ_SLOTS);
    assert_eq!(pool.slot_size(), DEFAULT_FIXED_READ_SLOT_SIZE);
    assert_eq!(pool.free_slots(), pool.slots());

    let mut blk4 = vec![0x3Cu8; 4096];
    blk4[0..4].copy_from_slice(b"RF4K");
    dev.write_all_sync(0, &blk4).unwrap();

    let mut blk64 = vec![0x7Eu8; 64 * 1024];
    blk64[0..5].copy_from_slice(b"RF64K");
    dev.write_all_sync(4096, &blk64).unwrap();

    let mut out4 = vec![0u8; 4096];
    dev.read_exact_at(&mut out4, 0).unwrap();
    assert_eq!(out4, blk4);
    assert_eq!(dev.read_fixed_ops(), 1);
    assert_eq!(dev.read_fixed_fallback_ops(), 0);
    assert_eq!(pool.free_slots(), pool.slots());

    let tok = dev
        .submit_read_auto(4096, 64 * 1024, None)
        .map_err(|(e, _)| e)
        .unwrap();
    assert_eq!(dev.read_fixed_ops(), 2);
    assert_eq!(pool.free_slots(), pool.slots() - 1);

    let mut completed = None;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut spins = 0usize;
    while std::time::Instant::now() < deadline {
        for c in dev.poll_completions() {
            if c.token() == tok {
                completed = Some(c);
                break;
            }
        }
        if completed.is_some() {
            break;
        }
        if spins < 100 {
            spins += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    let bytes = match completed.expect("ReadFixed completion") {
        DevCompletion::ReadFixed { token, result } => {
            assert_eq!(token, tok);
            let lease = result.unwrap();
            assert_eq!(lease.as_slice(), &blk64[..]);
            bytes::Bytes::from_owner(FixedBufOwner::new(lease, 0..64 * 1024))
        }
        other => panic!("expected ReadFixed completion, got {other:?}"),
    };
    assert_eq!(&bytes[..], &blk64[..]);
    drop(bytes);
    assert_eq!(pool.free_slots(), pool.slots());
}

#[test]
fn read_fixed_attached_lane_ring_and_drop_after_ring() {
    let p = tmp("read-fixed-attached");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
    let seed = vec![0xB7u8; 4096];
    dev.write_all_sync(0, &seed).unwrap();

    let (ring, source) = lane_ring();
    dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>)
        .unwrap();
    let Some(pool) = dev.read_fixed_pool() else {
        dev.detach_lane().unwrap();
        return;
    };

    let tok = dev
        .submit_read_auto(0, 4096, None)
        .map_err(|(e, _)| e)
        .unwrap();
    assert_eq!(dev.read_fixed_ops(), 1);
    dev.submit_pending_now();
    drive_until_device_cqe(&ring);

    let mut got = dev.poll_completions();
    assert_eq!(got.len(), 1);
    let bytes = match got.pop().unwrap() {
        DevCompletion::ReadFixed { token, result } => {
            assert_eq!(token, tok);
            let lease = result.unwrap();
            assert_eq!(&lease[..], &seed[..]);
            bytes::Bytes::from_owner(FixedBufOwner::new(lease, 0..4096))
        }
        other => panic!("expected ReadFixed completion, got {other:?}"),
    };

    dev.detach_lane().unwrap();
    drop(dev);
    drop(source);
    drop(ring);

    assert_eq!(&bytes[..], &seed[..]);
    assert_eq!(pool.free_slots(), pool.slots() - 1);
    drop(bytes);
    assert_eq!(pool.free_slots(), pool.slots());
}

#[test]
fn read_fixed_tiered_attached_subslice_offsets_match() {
    let p = tmp("read-fixed-tiered");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();

    const SMALL_READS: usize = 20;
    let mut expected_small = Vec::with_capacity(SMALL_READS);
    for i in 0..SMALL_READS {
        let mut blk = vec![(0x20 + i) as u8; 4096];
        blk[0..4].copy_from_slice(&(i as u32).to_le_bytes());
        dev.write_all_sync((i as u64) * 4096, &blk).unwrap();
        expected_small.push(blk);
    }
    let large_off = (SMALL_READS as u64) * 4096;
    let mut expected_large = vec![0x9Du8; 64 * 1024];
    expected_large[0..5].copy_from_slice(b"TIERL");
    expected_large[64 * 1024 - 4..].copy_from_slice(b"END!");
    dev.write_all_sync(large_off, &expected_large).unwrap();

    let (ring, source) = lane_ring();
    let Some(pool) = ring.ensure_tiered_read_buf_pool(1) else {
        return;
    };
    assert_eq!(pool.small_slots(), 64);
    assert_eq!(pool.large_slots(), 12);
    dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>)
        .unwrap();

    let mut small_tokens = Vec::with_capacity(SMALL_READS);
    for i in 0..SMALL_READS {
        let tok = dev
            .submit_read_auto((i as u64) * 4096, 4096, None)
            .map_err(|(e, _)| e)
            .unwrap();
        small_tokens.push((tok, i));
    }
    let large_tok = dev
        .submit_read_auto(large_off, 64 * 1024, None)
        .map_err(|(e, _)| e)
        .unwrap();
    assert_eq!(dev.read_fixed_ops(), (SMALL_READS + 1) as u64);
    assert_eq!(pool.small_free_slots(), 64 - SMALL_READS);
    assert_eq!(pool.large_free_slots(), 11);

    dev.submit_pending_now();
    drive_until_device_cqes(&ring, SMALL_READS + 1);
    let completions = dev.poll_completions();
    assert_eq!(completions.len(), SMALL_READS + 1);

    let mut seen_small = vec![false; SMALL_READS];
    let mut seen_large = false;
    let mut seen_nonzero_offset = false;
    for c in completions {
        match c {
            DevCompletion::ReadFixed { token, result } => {
                let lease = result.unwrap();
                if token == large_tok {
                    assert!(!lease.is_small());
                    assert_eq!(lease.iov_offset(), 0);
                    assert_eq!(lease.slot(), 4);
                    assert_eq!(lease.as_slice(), &expected_large[..]);
                    seen_large = true;
                } else {
                    let &(_, idx) = small_tokens.iter().find(|(t, _)| *t == token).unwrap();
                    assert!(lease.is_small());
                    assert_eq!(lease.slot(), (idx / 16) as u16);
                    assert_eq!(lease.iov_offset(), (idx % 16) * 4096);
                    if lease.iov_offset() > 0 {
                        seen_nonzero_offset = true;
                    }
                    assert_eq!(lease.as_slice(), &expected_small[idx][..]);
                    seen_small[idx] = true;
                }
            }
            other => panic!("expected ReadFixed completion, got {other:?}"),
        }
    }
    assert!(seen_nonzero_offset);
    assert!(seen_large);
    assert!(seen_small.into_iter().all(|v| v));
    assert_eq!(pool.small_free_slots(), 64);
    assert_eq!(pool.large_free_slots(), 12);
    dev.detach_lane().unwrap();
}

#[test]
fn fallback_read_pools_reuse_4k_and_64k_and_cross_thread_owner_drop_safe() {
    let p = tmp("fallback-pool-reuse");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open_for_lane(&attached_dev_cfg(&p)).unwrap();
    assert!(dev.read_fixed_pool().is_none(), "no fixed pool registered");

    let seed4 = vec![0x41u8; 4096];
    let seed64 = vec![0x64u8; 65536];
    dev.write_all_sync(0, &seed4).unwrap();
    dev.write_all_sync(4096, &seed64).unwrap();

    // Verify 4 KiB fallback pool reuses the exact same allocation pointer.
    let ptr4_first = {
        let tok = dev
            .submit_read_auto(0, 4096, None)
            .map_err(|(e, _)| e)
            .unwrap();
        match dev.direct_for_test().wait_for_for_test(tok).unwrap() {
            DevCompletion::Read {
                result: Ok(buf), ..
            } => {
                assert_eq!(&buf[..], &seed4[..]);
                buf.as_ptr() as usize
            }
            other => panic!("expected Read completion, got {other:?}"),
        }
    };
    let ptr4_second = {
        let tok = dev
            .submit_read_auto(0, 4096, None)
            .map_err(|(e, _)| e)
            .unwrap();
        match dev.direct_for_test().wait_for_for_test(tok).unwrap() {
            DevCompletion::Read {
                result: Ok(buf), ..
            } => {
                assert_eq!(&buf[..], &seed4[..]);
                buf.as_ptr() as usize
            }
            other => panic!("expected Read completion, got {other:?}"),
        }
    };
    assert_eq!(ptr4_first, ptr4_second, "4 KiB fallback pool must reuse buffer");

    // Verify 64 KiB fallback pool reuses the exact same allocation pointer.
    let ptr64_first = {
        let tok = dev
            .submit_read_auto(4096, 65536, None)
            .map_err(|(e, _)| e)
            .unwrap();
        match dev.direct_for_test().wait_for_for_test(tok).unwrap() {
            DevCompletion::Read {
                result: Ok(buf), ..
            } => {
                assert_eq!(&buf[..], &seed64[..]);
                buf.as_ptr() as usize
            }
            other => panic!("expected Read completion, got {other:?}"),
        }
    };
    let ptr64_second = {
        let tok = dev
            .submit_read_auto(4096, 65536, None)
            .map_err(|(e, _)| e)
            .unwrap();
        match dev.direct_for_test().wait_for_for_test(tok).unwrap() {
            DevCompletion::Read {
                result: Ok(buf), ..
            } => {
                assert_eq!(&buf[..], &seed64[..]);
                buf.as_ptr() as usize
            }
            other => panic!("expected Read completion, got {other:?}"),
        }
    };
    assert_eq!(
        ptr64_first, ptr64_second,
        "64 KiB fallback pool must reuse buffer"
    );

    // Safe cross-thread drop via AlignedOwner after detaching from pool.
    let tok = dev
        .submit_read_auto(0, 4096, None)
        .map_err(|(e, _)| e)
        .unwrap();
    let mut buf = match dev.direct_for_test().wait_for_for_test(tok).unwrap() {
        DevCompletion::Read {
            result: Ok(buf), ..
        } => buf,
        other => panic!("expected Read completion, got {other:?}"),
    };
    buf.detach_pool();
    let bytes = bytes::Bytes::from_owner(AlignedOwner::new(Arc::new(buf), 0..4096));
    let handle = std::thread::spawn(move || {
        assert_eq!(&bytes[..], &seed4[..]);
        drop(bytes);
    });
    handle.join().unwrap();
}

#[test]
fn submit_poll_readable_wakes_attached_lane_ring_without_bumping_disk_counters() {
    let p = tmp("poll-readable");
    let _clean = Cleanup(p.clone());
    let dev = BlockDevice::open_for_lane(&attached_dev_cfg(&p)).unwrap();
    let (ring, source) = lane_ring();
    dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>)
        .unwrap();

    let efd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
    assert!(efd >= 0, "eventfd failed");
    struct FdGuard(libc::c_int);
    impl Drop for FdGuard {
        fn drop(&mut self) {
            unsafe {
                libc::close(self.0);
            }
        }
    }
    let _fd_guard = FdGuard(efd);

    let before = dev.io_counters();
    let tok = dev.submit_poll_readable(efd).unwrap();
    assert_eq!(
        dev.io_counters(),
        before,
        "submit_poll_readable must not increment disk read/write/sync counters"
    );
    dev.submit_pending_now();

    let signaler = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(5));
        let val = 1u64.to_ne_bytes();
        let rc = unsafe { libc::write(efd, val.as_ptr() as *const libc::c_void, val.len()) };
        assert_eq!(rc, 8);
    });

    drive_until_device_cqe(&ring);
    signaler.join().unwrap();

    let mut got = dev.poll_completions();
    assert_eq!(got.len(), 1);
    match got.pop().unwrap() {
        DevCompletion::Poll { token, result } => {
            assert_eq!(token, tok);
            result.unwrap();
        }
        other => panic!("expected Poll completion, got {other:?}"),
    }
    assert_eq!(dev.io_counters(), before);
    dev.detach_lane().unwrap();
}

#[test]
fn aligned_buf_pool_lazily_binds_to_worker_thread_and_recycles() {
    let pool = AlignedBufPool::new(4096, 4);
    let ptr = std::thread::spawn({
        let pool = Arc::clone(&pool);
        move || {
            let p1 = pool.acquire(4096).as_ptr() as usize;
            let p2 = pool.acquire(4096).as_ptr() as usize;
            assert_eq!(p1, p2);
            p1
        }
    })
    .join()
    .unwrap();
    assert_ne!(ptr, 0);
}

#[test]
fn aligned_buf_pool_rejects_cross_thread_acquire() {
    let pool = AlignedBufPool::new(4096, 4);
    let _b = pool.acquire(4096);
    let res = std::thread::spawn(move || {
        let _ = pool.acquire(4096);
    })
    .join();
    assert!(res.is_err());
}

#[test]
fn aligned_owner_advance_bounds_checked() {
    let buf = Arc::new(AlignedBuf::zeroed(4096));
    let mut owner = AlignedOwner::new(buf, 0..16);
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        bytes::Buf::advance(&mut owner, 17);
    }));
    assert!(res.is_err());
}

#[test]
fn write_result_handles_i32_min_without_overflow() {
    let err = write_result(i32::MIN, 4096).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EIO));
}

#[test]
fn aligned_buf_as_mut_ptr_matches_allocation() {
    let mut buf = AlignedBuf::zeroed(4096);
    assert_eq!(buf.as_mut_ptr(), buf.as_mut_slice().as_mut_ptr());
}
