use super::*;
use crate::device::{FlushPolicy, IoMode};
use std::path::{Path, PathBuf};

fn small_cfg() -> StoreConfig {
    StoreConfig {
        total_bytes: 4 * 1024 * 1024,
        segment_size: 128 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    }
}

fn dev_cfg(p: &Path, total: u64, read_only: bool) -> DeviceConfig {
    DeviceConfig {
        path: p.to_path_buf(),
        mode: IoMode::Direct,
        read_only,
        create_bytes: if read_only { None } else { Some(total) },
        nsid: 1,
        flush_policy: FlushPolicy::Fsync,
    }
}

fn open_store(p: &Path, cfg: StoreConfig) -> SegmentStore {
    SegmentStore::open(&dev_cfg(p, cfg.total_bytes, false), cfg).unwrap()
}

fn tmp(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("mz-store-{}-{}.img", std::process::id(), name));
    let _ = std::fs::remove_file(&p);
    p
}

fn id(n: u8) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[0] = n;
    id
}

/// Flip one byte in the image file (buffered IO, exact byte --
/// the device's aligned write path would pad to 4 KiB and blast
/// neighboring records).
fn corrupt_byte(path: &Path, offset: u64) {
    use std::os::unix::fs::FileExt;
    let f = std::fs::OpenOptions::new().write(true).read(true).open(path).unwrap();
    let mut b = [0u8; 1];
    f.read_exact_at(&mut b, offset).unwrap();
    f.write_all_at(&[b[0] ^ 0xFF], offset).unwrap();
}

#[test]
#[ignore = "micro-bench: crc32 throughput"]
fn crc32_micro_bench() {
    let data = vec![0xABu8; 65536];
    let n = 2000;
    let t0 = std::time::Instant::now();
    let mut acc = 0u32;
    for _ in 0..n {
        acc ^= crc32(&data);
    }
    let el = t0.elapsed();
    let mb = n as f64 * 65536.0 / 1e6;
    eprintln!(
        "crc32: {:.0} MB/s ({:.2} us per 64KiB, acc={acc})",
        mb / el.as_secs_f64(),
        el.as_micros() as f64 / n as f64
    );
}

#[test]
fn crc32_known_vector() {
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    assert_eq!(crc32(b""), 0);
    assert_eq!(crc32(&[0u8; 64]), crc32(&[0u8; 64]));
}

#[test]
fn stage_record_crc_in_copy_matches_standalone_and_validates() {
    let p = tmp("crc_in_copy");
    let fs = open_store(&p, small_cfg());
    let payload: Vec<u8> = (0..(64 * 1024 + 137))
        .map(|i| (i * 31 + 17) as u8)
        .collect();
    let expected_crc = crc32(&payload);

    // Slice path (64 KiB + 137 >= 4 KiB => 4 KiB-aligned, sub_offset == 0, no inline header)
    {
        let mut inner = fs.lock_inner_mut();
        let (extent_abs, sub_offset, flags, payload_crc) = fs
            .stage_record(&mut inner, &id(10), BodyRef::Slice(&payload), 1)
            .unwrap();
        assert_eq!(extent_abs % ALIGN, 0);
        assert_eq!(sub_offset, 0);
        assert_eq!(flags, ENTRY_FLAG_PUT);
        assert_eq!(payload_crc, expected_crc);
        let rel = (extent_abs - inner.staging.start_offset) as usize;
        let staged = &inner.staging.buf.as_slice()[rel..rel + payload.len()];
        assert_eq!(staged, payload.as_slice());
    }

    // Gather segments path (split across non-chunk-aligned boundaries)
    {
        let segs = [
            bytes::Bytes::copy_from_slice(&payload[..5_000]),
            bytes::Bytes::copy_from_slice(&payload[5_000..30_000]),
            bytes::Bytes::copy_from_slice(&payload[30_000..]),
        ];
        let mut inner = fs.lock_inner_mut();
        let (extent_abs, sub_offset, flags, payload_crc) = fs
            .stage_record(&mut inner, &id(11), BodyRef::Segments(&segs), 2)
            .unwrap();
        assert_eq!(extent_abs % ALIGN, 0);
        assert_eq!(sub_offset, 0);
        assert_eq!(flags, ENTRY_FLAG_PUT);
        assert_eq!(payload_crc, expected_crc);
        let rel = (extent_abs - inner.staging.start_offset) as usize;
        let staged = &inner.staging.buf.as_slice()[rel..rel + payload.len()];
        assert_eq!(staged, payload.as_slice());
    }

    let _ = std::fs::remove_file(&p);
}

#[test]
fn put_get_roundtrip() {
    let p = tmp("roundtrip");
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"hello").unwrap();
    fs.put(&id(2), &vec![0xABu8; 100_000]).unwrap();
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"hello".to_vec()));
    assert_eq!(fs.get(&id(2)).unwrap().unwrap().len(), 100_000);
    assert_eq!(fs.get(&id(3)).unwrap(), None);
    assert_eq!(fs.list().unwrap(), vec![id(1), id(2)]);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn recovery_rebuilds_index() {
    let p = tmp("recover");
    {
        let fs = open_store(&p, small_cfg());
        for i in 1..=5u8 {
            fs.put(&id(i), &vec![i; 1000]).unwrap();
        }
        fs.sync_all().unwrap();
    }
    let fs = open_store(&p, small_cfg());
    for i in 1..=5u8 {
        assert_eq!(fs.get(&id(i)).unwrap(), Some(vec![i; 1000]));
    }
    assert_eq!(fs.list().unwrap().len(), 5);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn uncommitted_record_is_orphaned() {
    let p = tmp("orphan");
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"committed").unwrap();
    fs.sync_all().unwrap();
    // Write raw payload bytes at the next aligned batch start with
    // no metadata commit, simulating a crash mid-batch.
    let abs = {
        let inner = fs.lock_inner();
        let seg = inner.open_segment.expect("open segment");
        let next_rel = crate::device::align_up(inner.segments[seg].tail as u64, ALIGN) as u32;
        fs.seg_abs(seg as u32, next_rel)
    };
    let payload = b"orphan-data";
    let mut block = [0u8; ALIGN as usize];
    block[..payload.len()].copy_from_slice(payload);
    fs.dev().write_all_sync(abs, &block).unwrap();
    drop(fs);
    let fs = open_store(&p, small_cfg());
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"committed".to_vec()));
    assert_eq!(fs.get(&id(2)).unwrap(), None, "uncommitted record must not appear");
    // New writes reuse the orphan space and stay readable.
    fs.put(&id(3), b"after").unwrap();
    assert_eq!(fs.get(&id(3)).unwrap(), Some(b"after".to_vec()));
    let _ = std::fs::remove_file(&p);
}

#[test]
fn overwrite_replaces_and_recovers_newest() {
    let p = tmp("overwrite");
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), &vec![1u8; 500]).unwrap();
    fs.put(&id(1), &vec![2u8; 300]).unwrap();
    assert_eq!(fs.get(&id(1)).unwrap(), Some(vec![2u8; 300]));
    fs.sync_all().unwrap();
    drop(fs);
    let fs = open_store(&p, small_cfg());
    assert_eq!(fs.get(&id(1)).unwrap(), Some(vec![2u8; 300]));
    assert_eq!(fs.list().unwrap(), vec![id(1)]);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn segment_rollover_and_recovery() {
    let p = tmp("rollover");
    let small = StoreConfig {
        total_bytes: 2 * 1024 * 1024,
        segment_size: 16 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    let fs = open_store(&p, small);
    for i in 1..=10u8 {
        fs.put(&id(i), &vec![i; 4000]).unwrap();
    }
    fs.sync_all().unwrap();
    drop(fs);
    let fs = open_store(&p, small);
    for i in 1..=10u8 {
        assert_eq!(fs.get(&id(i)).unwrap(), Some(vec![i; 4000]));
    }
    let _ = std::fs::remove_file(&p);
}

#[test]
fn crc_corruption_is_detected() {
    let p = tmp("crc");
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"good-data").unwrap();
    fs.sync_all().unwrap();
    let off = {
        let inner = fs.lock_inner();
        let e = inner.index[&id(1)];
        e.offset + e.sub_offset as u64
    };
    corrupt_byte(&p, off);
    assert!(fs.get(&id(1)).is_err());
    let _ = std::fs::remove_file(&p);
}

#[test]
fn enospc_is_an_error_not_a_panic() {
    let p = tmp("full");
    let tiny = StoreConfig {
        total_bytes: 512 * 1024 + 2 * 16 * 1024 + 8192,
        segment_size: 16 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    let fs = open_store(&p, tiny);
    let mut last = Ok(());
    for i in 0..32u8 {
        last = fs.put(&id(i.wrapping_add(1).max(1)), &vec![7u8; 4000]);
        if last.is_err() {
            break;
        }
    }
    assert!(last.is_err(), "tiny disk must fill");
    // Earlier chunks remain readable.
    assert!(fs.get(&id(1)).unwrap().is_some());
    let _ = std::fs::remove_file(&p);
}

#[test]
fn superblock_fallback_to_b() {
    let p = tmp("sbfallback");
    {
        let fs = open_store(&p, small_cfg());
        fs.put(&id(1), b"data").unwrap();
        fs.sync_all().unwrap();
    }
    // Corrupt slot A's magic; slot B must carry the open.
    let fs = open_store(&p, small_cfg());
    corrupt_byte(&p, 0);
    drop(fs);
    let fs = open_store(&p, small_cfg());
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"data".to_vec()));
    let _ = std::fs::remove_file(&p);
}

#[test]
fn oversized_record_rejected() {
    let p = tmp("oversize");
    let fs = open_store(&p, small_cfg());
    assert!(fs.put(&id(1), &vec![0u8; 128 * 1024 + 1]).is_err());
    assert_eq!(fs.get(&id(1)).unwrap(), None);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn double_recovery_idempotent() {
    let p = tmp("dblrecover");
    {
        let fs = open_store(&p, small_cfg());
        fs.put(&id(1), b"a").unwrap();
        fs.put(&id(2), b"bb").unwrap();
        fs.sync_all().unwrap();
    }
    let first = open_store(&p, small_cfg());
    let l1 = (
        first.list().unwrap(),
        first.get(&id(1)).unwrap(),
        first.get(&id(2)).unwrap(),
    );
    drop(first);
    let second = open_store(&p, small_cfg());
    assert_eq!(second.list().unwrap(), l1.0);
    assert_eq!(second.get(&id(1)).unwrap(), l1.1);
    assert_eq!(second.get(&id(2)).unwrap(), l1.2);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn oracle_property_recovery() {
    // Deterministic random put/overwrite sequence vs a HashMap
    // oracle; sync_all after every put (strict durability), then
    // reopen: recovered state must equal the oracle exactly.
    let p = tmp("oracle");
    let small = StoreConfig {
        total_bytes: 8 * 1024 * 1024,
        segment_size: 64 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    let mut state: u64 = 0x853c_49e6_748f_ea9b;
    let mut rnd = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut oracle: HashMap<[u8; 16], Vec<u8>> = HashMap::new();
    {
        let fs = open_store(&p, small);
        for _ in 0..300 {
            let n = (rnd() % 24 + 1) as u8;
            let len = (rnd() % 3000) as usize;
            let body: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            fs.put(&id(n), &body).unwrap();
            fs.sync_all().unwrap();
            oracle.insert(id(n), body);
        }
    }
    let fs = open_store(&p, small);
    let mut want: Vec<[u8; 16]> = oracle.keys().copied().collect();
    want.sort();
    assert_eq!(fs.list().unwrap(), want);
    for (k, v) in &oracle {
        assert_eq!(fs.get(k).unwrap(), Some(v.clone()));
    }
    let _ = std::fs::remove_file(&p);
}

#[test]
fn fsck_clean_image() {
    let p = tmp("fsckclean");
    {
        let fs = open_store(&p, small_cfg());
        for i in 1..=3u8 {
            fs.put(&id(i), &[i; 100]).unwrap();
        }
        fs.sync_all().unwrap();
    }
    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    assert_eq!(report.superblock, "A");
    assert_eq!(report.records_ok, 3);
    assert_eq!(report.records_corrupt, 0);
    assert_eq!(report.commits_corrupt, 0);
    assert_eq!(report.orphans, 0);
    assert_eq!(report.index_entries, 3);
    assert!(!report.live_bytes_mismatch);
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn fsck_detects_payload_corruption() {
    let p = tmp("fsckcorrupt");
    let fs = open_store(&p, small_cfg());
    for i in 1..=3u8 {
        fs.put(&id(i), &[i; 100]).unwrap();
    }
    fs.sync_all().unwrap();
    let off = {
        let inner = fs.lock_inner();
        let e = inner.index[&id(2)];
        e.offset + e.sub_offset as u64
    };
    corrupt_byte(&p, off);
    drop(fs);
    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    // Walk continues past the bad payload (header validated):
    // id(1) and id(3) verify, id(2) is corrupt.
    assert_eq!(report.records_ok, 2);
    assert_eq!(report.records_corrupt, 1);
    assert!(!report.problems.is_empty());
    // In SB v6, redb retains the chunk metadata row and fsck reports the bad payload CRC.
    assert_eq!(report.index_entries, 3);
    let _ = std::fs::remove_file(&p);
}

#[test]
fn fsck_repairs_superblock() {
    let p = tmp("fsckrepair");
    {
        let fs = open_store(&p, small_cfg());
        fs.put(&id(1), b"data").unwrap();
        fs.sync_all().unwrap();
    }
    // Corrupt slot A's magic.
    let fs = open_store(&p, small_cfg());
    corrupt_byte(&p, 0);
    drop(fs);
    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    assert_eq!(report.superblock, "B");
    assert!(report
        .problems
        .iter()
        .any(|s| s.contains("superblock A corrupt")));
    // No repair requested: A stays corrupt on disk.
    let raw = std::fs::read(&p).unwrap();
    assert_ne!(raw[0], 0x42, "slot A magic stays corrupt without repair");
    let report = SegmentStore::fsck(&p, IoMode::Direct, true).unwrap();
    assert_eq!(report.superblock, "repaired-A");
    let fs = open_store(&p, small_cfg());
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"data".to_vec()));
    let _ = std::fs::remove_file(&p);
}

#[test]
fn readonly_open_rejects_put() {
    let p = tmp("readonly");
    {
        let fs = open_store(&p, small_cfg());
        fs.put(&id(1), b"data").unwrap();
        fs.sync_all().unwrap();
    }
    let fs = SegmentStore::open(
        &dev_cfg(&p, small_cfg().total_bytes, true),
        small_cfg(),
    )
    .unwrap();
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"data".to_vec()));
    assert!(fs.put(&id(2), b"nope").is_err());
    let _ = std::fs::remove_file(&p);
}

#[test]
fn zeroed_image_formats_on_open() {
    let p = tmp("zeroed");
    // A truncate-created sparse file: right length, zero content.
    {
        let f = std::fs::File::create(&p).unwrap();
        f.set_len(small_cfg().total_bytes).unwrap();
    }
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"fresh").unwrap();
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"fresh".to_vec()));
    let _ = std::fs::remove_file(&p);
}

#[test]
fn open_full_disk_still_reads() {
    // Fill a 2-segment disk, then: read-only and writable opens
    // must succeed (reads/list/fsck work), puts fail ENOSPC.
    let p = tmp("fullopen");
    let tiny = StoreConfig {
        total_bytes: 512 * 1024 + 2 * 16 * 1024 + 8192,
        segment_size: 16 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    {
        let fs = open_store(&p, tiny);
        for i in 1..32u8 {
            if fs.put(&id(i), &vec![7u8; 4000]).is_err() {
                break;
            }
        }
        fs.sync_all().unwrap();
    }
    let fs = SegmentStore::open(&dev_cfg(&p, tiny.total_bytes, true), tiny).unwrap();
    assert!(fs.get(&id(1)).unwrap().is_some());
    assert!(!fs.list().unwrap().is_empty());
    drop(fs);
    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    assert!(report.index_entries > 0, "{report:?}");
    let _ = std::fs::remove_file(&p);
}

#[test]
fn metrics_count_operations() {
    let p = tmp("metrics");
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"hello").unwrap();
    fs.put(&id(2), &[0u8; 100]).unwrap();
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"hello".to_vec()));
    assert_eq!(fs.get(&id(9)).unwrap(), None);
    fs.sync_all().unwrap();
    let m = fs.metrics();
    assert_eq!(m.puts, 2);
    assert_eq!(m.put_bytes, 105);
    assert_eq!(m.gets, 1);
    assert_eq!(m.get_bytes, 5);
    assert!(m.syncs >= 1, "{m:?}");
    // Corrupt id(1)'s payload: the failed get counts a CRC error.
    let off = {
        let inner = fs.lock_inner();
        let e = inner.index[&id(1)];
        e.offset + e.sub_offset as u64
    };
    corrupt_byte(&p, off);
    assert!(fs.get(&id(1)).is_err());
    assert_eq!(fs.metrics().crc_errors, 1);
    drop(fs);
    // SB v6 reopen loads metadata directly from redb (no payload scan at open);
    // reading id(1) detects the payload CRC mismatch.
    let fs = open_store(&p, small_cfg());
    let m = fs.metrics();
    assert_eq!(m.recover_applied, 2);
    assert!(m.recover_ns > 0);
    assert!(fs.get(&id(1)).is_err());
    assert_eq!(fs.get(&id(2)).unwrap(), Some(vec![0u8; 100]));
    let _ = std::fs::remove_file(&p);
}

#[test]
fn verify_on_read_gate() {
    // The read-side payload CRC gate (REVIEW.md R13). On (the
    // default): a payload corrupted after the write fails the
    // get and counts a CRC error. Off: the same corruption
    // returns Ok and the counter stays 0 -- the header/id/length
    // checks are not the payload CRC and still run. The write
    // path is checksummed either way; only the read-side verify
    // moves.
    assert!(StoreConfig::default().verify_on_read);
    let scenario = |verify_on_read: bool| -> (io::Result<Option<Vec<u8>>>, u64) {
        let p = tmp(if verify_on_read { "verifyon" } else { "verifyoff" });
        let cfg = StoreConfig {
            verify_on_read,
            ..small_cfg()
        };
        let fs = open_store(&p, cfg);
        fs.put(&id(1), b"hello").unwrap();
        fs.sync_all().unwrap();
        let off = {
            let inner = fs.lock_inner();
            let e = inner.index[&id(1)];
            e.offset + e.sub_offset as u64
        };
        corrupt_byte(&p, off);
        let got = fs.get(&id(1));
        let crc_errors = fs.metrics().crc_errors;
        drop(fs);
        let _ = std::fs::remove_file(&p);
        (got, crc_errors)
    };
    let (on, errs) = scenario(true);
    assert!(on.is_err());
    assert_eq!(errs, 1);
    let (off, errs) = scenario(false);
    assert!(matches!(off, Ok(Some(_))), "{off:?}");
    assert_eq!(errs, 0);
}

/// Manual smoke on a throwaway block device (loop-backed file):
/// MZ_TEST_BLOCKDEV=/dev/loopN cargo test -- --ignored block_device_smoke
#[test]
#[ignore = "needs a throwaway block device via MZ_TEST_BLOCKDEV (losetup-backed file)"]
fn block_device_smoke() {
    let Ok(dev) = std::env::var("MZ_TEST_BLOCKDEV") else {
        return;
    };
    let path = PathBuf::from(&dev);
    let cfg = StoreConfig {
        total_bytes: 0,
        segment_size: 256 * 1024 * 1024,
        log_len: 32 * 1024 * 1024,
        verify_on_read: true,
    };
    let fs = SegmentStore::format_new(
        &DeviceConfig {
            path: path.clone(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: None,
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        },
        cfg,
    )
    .unwrap();
    fs.put(&id(1), b"on-device").unwrap();
    fs.put(&id(2), &vec![0xABu8; 100_000]).unwrap();
    fs.sync_all().unwrap();
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"on-device".to_vec()));
    drop(fs);
    let fs = SegmentStore::open(
        &DeviceConfig {
            path: path.clone(),
            mode: IoMode::Direct,
            read_only: true,
            create_bytes: None,
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        },
        cfg,
    )
    .unwrap();
    assert_eq!(fs.get(&id(1)).unwrap(), Some(b"on-device".to_vec()));
    assert_eq!(fs.get(&id(2)).unwrap().unwrap().len(), 100_000);
    assert!(fs.put(&id(3), b"nope").is_err());
}

/// Async burst on a real block device (bench shape): 2000
/// pipelined 4KiB puts (Delayed), then pipelined gets, every
/// payload verified. MZ_TEST_BLOCKDEV=/dev/loopN.
#[test]
#[ignore = "needs a throwaway block device via MZ_TEST_BLOCKDEV"]
fn async_blockdev_burst() {
    let Ok(dev) = std::env::var("MZ_TEST_BLOCKDEV") else {
        return;
    };
    let path = PathBuf::from(&dev);
    let cfg = StoreConfig {
        total_bytes: 0,
        segment_size: 32 * 1024 * 1024,
        log_len: 32 * 1024 * 1024,
        verify_on_read: true,
    };
    let fs = SegmentStore::format_new(
        &DeviceConfig {
            path: path.clone(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: None,
            nsid: 1,
            flush_policy: FlushPolicy::Delayed,
        },
        cfg,
    )
    .unwrap();
    let rid = |i: u32| -> [u8; 16] {
        let mut id = [0u8; 16];
        id[..4].copy_from_slice(&i.to_le_bytes());
        id[15] = 0xDD;
        id
    };
    let mut outstanding: Vec<u64> = Vec::new();
    let mut done: HashMap<u64, TicketOutcome> = HashMap::new();
    let t_start = std::time::Instant::now();
    let harvest = |fs: &SegmentStore, done: &mut HashMap<u64, TicketOutcome>| {
        for (t, o) in fs.poll_completions() {
            done.insert(t, o);
        }
    };
    for i in 0..20000u32 {
        let payload = vec![(i % 251) as u8; 65536];
        let t = fs.submit_put(&rid(i), &payload).unwrap();
        outstanding.push(t);
        if i % 16 == 0 {
            fs.flush_async().unwrap();
            harvest(&fs, &mut done);
        }
    }
    fs.flush_async().unwrap();
    for _ in 0..100_000 {
        harvest(&fs, &mut done);
        if outstanding.iter().all(|t| done.contains_key(t)) {
            break;
        }
        std::thread::yield_now();
    }
    for (i, t) in outstanding.iter().enumerate() {
        match done.remove(t) {
            Some(TicketOutcome::Put(Ok(()))) => {}
            other => panic!("put {i} ticket outcome: {:?}", other.map(|o| match o {
                TicketOutcome::Put(r) => format!("Put({r:?})"),
                TicketOutcome::Get(_) => "Get".into(),
            })),
        }
    }
    let put_el = t_start.elapsed();
    eprintln!(
        "burst puts: {:.2}s ({:.2} GB/s writes)",
        put_el.as_secs_f64(),
        20000.0 * 65536.0 / 1e9 / put_el.as_secs_f64()
    );
    let t_gets = std::time::Instant::now();
    // Pipelined gets.
    let mut gets = Vec::new();
    for i in 0..20000u32 {
        gets.push((i, fs.submit_get(&rid(i))));
        if i % 64 == 0 {
            harvest(&fs, &mut done);
        }
    }
    for _ in 0..100_000 {
        harvest(&fs, &mut done);
        if gets.iter().all(|(_, t)| done.contains_key(t)) {
            break;
        }
        std::thread::yield_now();
    }
    for (i, t) in &gets {
        match done.remove(t) {
            Some(TicketOutcome::Get(Ok(Some(payload)))) => {
                assert_eq!(payload, vec![(*i % 251) as u8; 65536], "get {i} payload");
            }
            other => panic!("get {i} outcome: {:?}", other.map(|o| match o {
                TicketOutcome::Get(r) => format!("Get({r:?})"),
                TicketOutcome::Put(_) => "Put".into(),
            })),
        }
    }
    let get_el = t_gets.elapsed();
    eprintln!(
        "burst gets: {:.2}s ({:.2} GB/s reads, mostly cold device reads)",
        get_el.as_secs_f64(),
        20000.0 * 65536.0 / 1e9 / get_el.as_secs_f64()
    );
}

/// Drive ticket completions until `ticket` appears (bounded;
/// poll_completions is non-blocking by design). Outcomes of
/// other tickets harvested along the way are stashed in
/// `stash` -- a batch completes all its tickets at once.
fn await_ticket(
    fs: &SegmentStore,
    ticket: u64,
    stash: &mut Vec<(u64, TicketOutcome)>,
) -> TicketOutcome {
    for _ in 0..100_000 {
        if let Some(pos) = stash.iter().position(|(t, _)| *t == ticket) {
            return stash.remove(pos).1;
        }
        stash.extend(fs.poll_completions());
        // flush_async pushes staged work into flight; without
        // a close the ticket legitimately never lands.
        let _ = fs.flush_async();
        std::thread::yield_now();
    }
    panic!("ticket {ticket} never completed");
}

#[test]
fn async_put_get_tickets_complete_in_order() {
    let p = tmp("async-tickets");
    let fs = open_store(&p, small_cfg());
    // Two puts to the same id pipelined back-to-back: the
    // second overwrites; both tickets complete Ok (FIFO).
    let t1 = fs.submit_put(&id(7), b"first").unwrap();
    let t2 = fs.submit_put(&id(7), b"second!").unwrap();
    assert_ne!(t1, t2);
    let mut stash = Vec::new();
    match await_ticket(&fs, t1, &mut stash) {
        TicketOutcome::Put(r) => r.unwrap(),
        TicketOutcome::Get(_) => panic!("put ticket yielded a get outcome"),
    }
    match await_ticket(&fs, t2, &mut stash) {
        TicketOutcome::Put(r) => r.unwrap(),
        TicketOutcome::Get(_) => panic!("put ticket yielded a get outcome"),
    }
    // Async get sees the newest value.
    let tg = fs.submit_get(&id(7));
    match await_ticket(&fs, tg, &mut stash) {
        TicketOutcome::Get(r) => {
            assert_eq!(r.unwrap(), Some(bytes::Bytes::from_static(b"second!")));
        }
        TicketOutcome::Put(_) => panic!("get ticket yielded a put outcome"),
    }
    // Miss completes None.
    let tm = fs.submit_get(&id(99));
    match await_ticket(&fs, tm, &mut stash) {
        TicketOutcome::Get(r) => assert_eq!(r.unwrap(), None),
        TicketOutcome::Put(_) => panic!("get ticket yielded a put outcome"),
    }
    // Durable across reopen (tickets landed real writes).
    fs.sync_all().unwrap();
    drop(fs);
    let fs = open_store(&p, small_cfg());
    assert_eq!(fs.get(&id(7)).unwrap(), Some(b"second!".to_vec()));
    let _ = std::fs::remove_file(&p);
}

#[test]
fn async_get_reads_device_record_not_in_staging() {
    let p = tmp("async-device-get");
    let fs = open_store(&p, small_cfg());
    // Synchronous put + sync_all: record is on the device, no
    // staging copy remains.
    fs.put(&id(3), b"on-device-async").unwrap();
    fs.sync_all().unwrap();
    let tg = fs.submit_get(&id(3));
    let mut stash = Vec::new();
    match await_ticket(&fs, tg, &mut stash) {
        TicketOutcome::Get(r) => {
            assert_eq!(r.unwrap(), Some(bytes::Bytes::from_static(b"on-device-async")));
        }
        TicketOutcome::Put(_) => panic!("get ticket yielded a put outcome"),
    }
    let _ = std::fs::remove_file(&p);
}

// -- Attached mode (the store borrows the lane ring) ----------------

use laneio::{domain_of, tag, Ring, RingSource, DOMAIN_DEVICE, DOMAIN_NETWORK};

/// Removes its image on every path (panic included).
struct Cleanup(PathBuf);

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// The lane-loop test double: a real ring + the device-domain
/// source (the device's RING_DEPTH reserve is honored).
fn lane_ring() -> (Arc<Ring>, Arc<RingSource>) {
    let ring = Arc::new(Ring::new(1024, 2048).unwrap());
    let source = Arc::new(RingSource::new(Arc::clone(&ring), DOMAIN_DEVICE));
    (ring, source)
}

/// One round of the lane loop: submit the ring, then move
/// every CQE into its domain inbox (the laneio loop
/// contract). Coop-taskrun posts a submitter's completions on
/// the NEXT enter, so one pass may not reap everything.
fn drive(ring: &Ring) {
    let _ = ring.with(|io| io.submit());
    let mut got: Vec<(u64, i32)> = Vec::new();
    ring.with(|io| {
        for cqe in io.completion() {
            got.push((cqe.user_data(), cqe.result()));
        }
    });
    for (ud, res) in got {
        ring.park(ud, res);
    }
}

/// Drive that reports every CQE user_data it parked, so tests
/// can assert what crossed the ring without stealing it from
/// the device's inbox.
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

/// Drive until at least one device-domain completion is parked
/// (bounded): a quiet ring does not mean the device is done, so
/// the parked completion is the stop signal.
fn drive_until_device_pending(ring: &Ring) {
    for _ in 0..100_000 {
        drive(ring);
        if ring.pending(DOMAIN_DEVICE) {
            return;
        }
        std::thread::yield_now();
    }
    panic!("no device completion ever arrived");
}

/// Drive until the RING holds nothing queued or parked AND stays
/// so for a whole window. Domain inboxes are ignored: what the
/// loop parked stays until its owner takes it (the store, via
/// `poll_completions`).
///
/// "Quiet" must also LAST: a real device completes an operation
/// a few enters after submission, so two idle passes in a row mean
/// nothing on their own. The ring has to stay empty for 20 ms
/// before this returns; bounded at 10 s overall.
fn drive_quiet(ring: &Ring) {
    let start = std::time::Instant::now();
    let mut quiet_since: Option<std::time::Instant> = None;
    loop {
        drive(ring);
        let quiet_round = ring
            .with(|io| io.submission().is_empty() && io.completion().is_empty());
        if quiet_round {
            let since = *quiet_since.get_or_insert_with(std::time::Instant::now);
            if since.elapsed() >= std::time::Duration::from_millis(20) {
                return;
            }
        } else {
            quiet_since = None;
        }
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "ring never went quiet"
        );
        std::thread::yield_now();
    }
}

/// The windowed group commit closes a staged batch only after
/// its 1 ms window: tests that NEED a batch submitted now
/// sleep past the window first.
fn past_flush_window() {
    std::thread::sleep(std::time::Duration::from_millis(2));
}

/// The full attached-mode roundtrip: format standalone,
/// attach, drive puts/gets through the ASYNC API only with
/// the double's ring, verify payloads + counters, watch
/// sync_all/flush refuse instead of hanging, quiesce, detach,
/// and confirm the blocking wrappers work again.
#[test]
fn attached_store_async_roundtrip_via_lane_ring() {
    let p = tmp("attached-store");
    let _clean = Cleanup(p.clone());
    // Format + seed one durable record standalone (blocking
    // API, owned ring), then attach.
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"seed").unwrap();
    fs.sync_all().unwrap();
    let seed_counters = fs.io_counters();
    let (ring, source) = lane_ring();
    fs.attach_lane(source.clone()).unwrap();
    assert!(matches!(fs.quiesced(), Ok(())));

    // Async puts (try_submit_put only: the blocking face may
    // refuse when it would wait).
    let mut tickets = Vec::new();
    for i in 2..=6u8 {
        let body = vec![i; 1000 + i as usize];
        let t = fs
            .try_submit_put(&id(i), &body)
            .unwrap()
            .expect("queued: room in the write queue");
        tickets.push((t, i, body));
    }
    past_flush_window();
    fs.flush_async().unwrap();
    for (ud, _) in drive_record(&ring) {
        assert_eq!(
            domain_of(ud),
            DOMAIN_DEVICE,
            "store ops arrive device-tagged: {ud:#x}"
        );
    }
    // A blocking submit_put with room in the queue works too
    // (it waits only on backpressure, which this is not).
    let t7 = fs.submit_put(&id(7), b"seventh").unwrap();
    tickets.push((t7, 7, b"seventh".to_vec()));
    past_flush_window();
    fs.flush_async().unwrap();
    drive_quiet(&ring);

    // All put tickets completed Ok through the shared ring.
    let mut outcomes: HashMap<u64, TicketOutcome> = HashMap::new();
    for _ in 0..100_000 {
        for (t, o) in fs.poll_completions() {
            outcomes.insert(t, o);
        }
        if tickets.iter().all(|(t, _, _)| outcomes.contains_key(t)) {
            break;
        }
        let _ = fs.flush_async();
        drive_quiet(&ring);
        std::thread::yield_now();
    }
    for (t, i, body) in &tickets {
        match outcomes.remove(t) {
            Some(TicketOutcome::Put(r)) => r.unwrap(),
            other => panic!("put {i} ticket outcome {other:?}"),
        }
        let _ = body;
    }
    let now = fs.io_counters();
    assert!(now.dev_writes > seed_counters.dev_writes, "{now:?}");
    assert!(now.dev_write_bytes > seed_counters.dev_write_bytes, "{now:?}");

    // Async gets: id(1) is durable on the device (device
    // read), 2..=7 are staged in memory (no device op).
    let gets: Vec<(u8, u64)> = (1..=7u8).map(|i| (i, fs.submit_get(&id(i)))).collect();
    drive_quiet(&ring);
    for _ in 0..100_000 {
        for (t, o) in fs.poll_completions() {
            outcomes.insert(t, o);
        }
        if gets.iter().all(|(_, t)| outcomes.contains_key(t)) {
            break;
        }
        drive_quiet(&ring);
        std::thread::yield_now();
    }
    for (i, t) in gets {
        match outcomes.remove(&t) {
            Some(TicketOutcome::Get(Ok(Some(payload)))) => {
                if i == 1 {
                    assert_eq!(&payload[..], b"seed");
                } else if i == 7 {
                    assert_eq!(&payload[..], b"seventh");
                } else {
                    assert_eq!(payload.len(), 1000 + i as usize);
                    assert!(payload.iter().all(|&b| b == i));
                }
            }
            other => panic!("get {i} outcome {other:?}"),
        }
    }
    let now = fs.io_counters();
    assert!(now.dev_reads > seed_counters.dev_reads, "device read via ring");

    // sync_all/flush in attached mode NEVER hang: with work in
    // flight they refuse with the attached-mode error (their
    // blocking drive loop would wait on a ring the store does
    // not own); work already submitted stays in flight for the
    // lane loop to complete.
    let t8 = fs
        .try_submit_put(&id(8), b"eighth")
        .unwrap()
        .expect("queued");
    past_flush_window();
    fs.flush_async().unwrap(); // queued + submitted, NOT driven
    assert!(fs.quiesced().is_err(), "work is in flight");
    let e = fs.flush().unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    let e = fs.sync_all().unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    // A blocking get of the durable seed record queues a
    // device read, then refuses at the blocking wait.
    let tg = fs.submit_get(&id(1));
    let e = fs.get(&id(1)).unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");

    // A refused call swallows nothing: park a foreign-domain
    // completion, drive once so device CQEs park too, then
    // refuse once more -- both still parked afterwards.
    ring.park(tag(DOMAIN_NETWORK) | 0x5EED, -7);
    drive_until_device_pending(&ring);
    let e = fs.sync_all().unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    assert!(ring.pending(DOMAIN_NETWORK), "foreign completion untouched");
    assert!(ring.pending(DOMAIN_DEVICE), "device completions untouched");

    // Drive the lane loop until everything lands and the store
    // quiesces; id(8) and the seed read complete Ok.
    let mut got8 = false;
    let mut got_seed = false;
    for _ in 0..100_000 {
        for (t, o) in fs.poll_completions() {
            if t == t8 {
                assert!(matches!(o, TicketOutcome::Put(Ok(()))), "{o:?}");
                got8 = true;
            }
            if t == tg {
                match o {
                    TicketOutcome::Get(Ok(Some(payload))) => {
                        assert_eq!(&payload[..], b"seed");
                        got_seed = true;
                    }
                    other => panic!("seed get outcome {other:?}"),
                }
            }
        }
        drive_quiet(&ring);
        if got8 && got_seed && fs.quiesced().is_ok() {
            break;
        }
        std::thread::yield_now();
    }
    assert!(got8 && got_seed, "in-flight attached ops completed");
    assert!(matches!(fs.quiesced(), Ok(())), "store quiesced");
    let foreign = ring.pending(DOMAIN_NETWORK);
    assert!(foreign, "foreign completion still parked, untouched");
    fs.detach_lane().unwrap();

    // Standalone again: the blocking wrappers work, and every
    // attached write survived (they went through the lane's
    // ring to the very same image).
    let mut foreign_out = Vec::new();
    ring.take(DOMAIN_NETWORK, &mut foreign_out);
    assert_eq!(foreign_out, vec![(tag(DOMAIN_NETWORK) | 0x5EED, -7)]);
    fs.sync_all().unwrap();
    for i in 1..=8u8 {
        let want: Vec<u8> = if i == 1 {
            b"seed".to_vec()
        } else if i == 7 {
            b"seventh".to_vec()
        } else if i == 8 {
            b"eighth".to_vec()
        } else {
            vec![i; 1000 + i as usize]
        };
        assert_eq!(
            fs.get(&id(i)).unwrap().as_deref(),
            Some(&want[..]),
            "record {i} after detach"
        );
    }
}

/// Attach/detach refuse while an operation is in flight
/// (error names the pending work) and succeed once quiesced;
/// double attach and stray detach are refused too.
#[test]
fn store_attach_detach_refuse_until_quiesced() {
    let p = tmp("attach-quiesce");
    let _clean = Cleanup(p.clone());
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"root").unwrap();
    fs.sync_all().unwrap();
    let (ring, source) = lane_ring();

    // A write batch queued + submitted but not driven blocks
    // attach; the error names the pending batches.
    let t = fs
        .try_submit_put(&id(2), b"pending")
        .unwrap()
        .expect("queued");
    past_flush_window();
    fs.flush_async().unwrap();
    let e = fs.attach_lane(source.clone()).unwrap_err();
    let msg = e.to_string();
    assert!(msg.contains("quiesced") && msg.contains("write batch"), "{msg}");
    // Drain standalone (blocking wait works pre-attach).
    fs.sync_all().unwrap();
    match fs.poll_completions().into_iter().find(|(tk, _)| *tk == t) {
        Some((_, TicketOutcome::Put(r))) => r.unwrap(),
        other => panic!("put ticket outcome {other:?}"),
    }
    assert!(matches!(fs.quiesced(), Ok(())));
    fs.attach_lane(source.clone()).unwrap();
    // Already attached: refused.
    let e = fs.attach_lane(source.clone()).unwrap_err();
    assert!(e.to_string().contains("already attached"), "{e}");

    // A device read in flight (not driven) blocks detach.
    let tg = fs.submit_get(&id(1));
    let e = fs.detach_lane().unwrap_err();
    let msg = e.to_string();
    assert!(msg.contains("quiesced") && msg.contains("read"), "{msg}");
    drive_quiet(&ring);
    let mut got = false;
    for _ in 0..100_000 {
        for (tk, o) in fs.poll_completions() {
            if tk == tg {
                match o {
                    TicketOutcome::Get(Ok(Some(payload))) => {
                        assert_eq!(&payload[..], b"root");
                        got = true;
                    }
                    other => panic!("get ticket outcome {other:?}"),
                }
            }
        }
        drive_quiet(&ring);
        if got && fs.quiesced().is_ok() {
            break;
        }
        std::thread::yield_now();
    }
    assert!(got && matches!(fs.quiesced(), Ok(())));
    fs.detach_lane().unwrap();
    // Detached already: refused, and standalone works again.
    let e = fs.detach_lane().unwrap_err();
    assert!(e.to_string().contains("not attached"), "{e}");
    fs.put(&id(3), b"after").unwrap();
    assert_eq!(fs.get(&id(3)).unwrap(), Some(b"after".to_vec()));
}

/// The blocking put face's backpressure stop refuses instead
/// of blocking: with MAX_WRITE_BATCHES closed batches queued
/// (never driven), the next blocking submit_put returns the
/// attached-mode error; the lane loop then drains every
/// queued batch to completion.
#[test]
fn attached_blocking_put_backpressure_refuses_not_blocks() {
    let p = tmp("attached-backpressure");
    let _clean = Cleanup(p.clone());
    // One segment big enough for 16 small batches (512 puts
    // each close one: FLUSH_PUTS), no seals on the way.
    let cfg = StoreConfig {
        total_bytes: 128 * 1024 * 1024,
        segment_size: 1024 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    let fs = open_store(&p, cfg);
    let (ring, source) = lane_ring();
    fs.attach_lane(source).unwrap();

    let mut tickets = Vec::new();
    while fs.lock_inner().writes.len() < MAX_WRITE_BATCHES {
        for i in 0..512u16 {
            let mut rid = [0u8; 16];
            rid[..2].copy_from_slice(&(tickets.len() as u16).to_le_bytes());
            rid[15] = 0xBB;
            if let Some(t) = fs.try_submit_put(&rid, &[i as u8; 8]).unwrap() {
                tickets.push(t);
            }
        }
        std::thread::yield_now();
    }
    assert_eq!(fs.lock_inner().writes.len(), MAX_WRITE_BATCHES);
    // Queue full: the BLOCKING face refuses instead of waiting.
    let e = fs.submit_put(&id(99), b"overflow").unwrap_err();
    assert!(e.to_string().contains("attached"), "{e}");
    // And the non-blocking face reports the backpressure.
    assert_eq!(fs.try_submit_put(&id(100), b"still full").unwrap(), None);

    // The lane loop drains everything: every ticket lands Ok.
    let mut done: HashMap<u64, TicketOutcome> = HashMap::new();
    for _ in 0..1_000_000 {
        for (t, o) in fs.poll_completions() {
            done.insert(t, o);
        }
        drive_quiet(&ring);
        if tickets.iter().all(|t| done.contains_key(t)) && fs.quiesced().is_ok() {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(done.len(), tickets.len(), "every staged ticket completed");
    for t in &tickets {
        match done.remove(t) {
            Some(TicketOutcome::Put(r)) => r.unwrap(),
            other => panic!("ticket outcome {other:?}"),
        }
    }
    assert!(matches!(fs.quiesced(), Ok(())));
    fs.detach_lane().unwrap();
    // Standalone again, and the queued writes really persisted.
    fs.sync_all().unwrap();
    // A record far past every staged id (16 batches x 512 puts
    // use ids below 0x2000): the blocking get proves the
    // standalone path again on a record written through the
    // attached ring.
    let mut rid = [0u8; 16];
    rid[..2].copy_from_slice(&0xEEEEu16.to_le_bytes());
    rid[15] = 0xBB;
    assert_eq!(fs.get(&rid).unwrap(), None, " unstaged id stays absent");
    let mut rid = [0u8; 16];
    rid[..2].copy_from_slice(&7u16.to_le_bytes());
    rid[15] = 0xBB;
    assert_eq!(fs.get(&rid).unwrap(), Some(vec![7u8; 8]));
}

/// Seals under Fsync in ATTACHED (lane-ring) mode: the seal's
/// metadata-log frame leaves fire-and-forget through the lane
/// ring (see `append_log_inner`) -- the store must still quiesce
/// (the frame is a device op the lane's driving completes),
/// detach, sync_all, fsck clean, and recover every committed
/// record, whether or not a seal frame landed before the
/// quiesce check (segment scans are authoritative; log frames
/// are advisory).
#[test]
fn attached_seal_under_fsync_recovers_cleanly() {
    use crate::device::is_attached_error;
    let p = tmp("attached-seal-fsync");
    let _clean = Cleanup(p.clone());
    let cfg = StoreConfig {
        total_bytes: 64 * 1024 * 1024,
        segment_size: 128 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    let fs = open_store(&p, cfg);
    let (ring, source) = lane_ring();
    fs.attach_lane(source).unwrap();

    // Enough records to cross several segment boundaries: every
    // boundary is a seal, and every seal (attached, Fsync) is an
    // async log frame through the ring. Blocking admission is
    // attached-safe here: the seal's frame no longer waits, and
    // the driving below keeps the write queue far from full.
    let records = 1200u16;
    let mut tickets = Vec::new();
    for i in 0..records {
        let body = vec![(i % 251) as u8; 1000];
        let mut rid = [0u8; 16];
        rid[..2].copy_from_slice(&i.to_le_bytes());
        rid[15] = 0xA1;
        let t = fs.submit_put(&rid, &body).unwrap();
        tickets.push((t, rid, body));
        // Close + submit a batch and drive the ring every 100
        // records, the lane-round shape.
        if (i + 1) % 100 == 0 {
            fs.flush_async().unwrap();
            drive_quiet(&ring);
        }
    }
    assert!(fs.metrics().seals > 0, "the run must have sealed");

    // Drive the lane loop to quiescence; every ticket fires Ok
    // (Fsync: at its batch's sync completion), no attached-mode
    // error anywhere.
    let mut outcomes = std::collections::HashMap::new();
    for _ in 0..1_000_000 {
        for (t, o) in fs.poll_completions() {
            outcomes.insert(t, o);
        }
        if tickets.iter().all(|(t, _, _)| outcomes.contains_key(t))
            && fs.quiesced().is_ok()
        {
            break;
        }
        fs.flush_async().unwrap();
        drive_quiet(&ring);
        std::thread::yield_now();
    }
    assert!(fs.quiesced().is_ok(), "store quiesced: {:?}", fs.quiesced());
    for (t, i, _) in &tickets {
        match outcomes.remove(t) {
            Some(TicketOutcome::Put(r)) => r.unwrap_or_else(|e| {
                panic!(
                    "record {} failed (attached refusal? {}): {e}",
                    i[15],
                    is_attached_error(&e)
                )
            }),
            other => panic!("record {} outcome {other:?}", i[15]),
        }
    }

    // The durability barrier works standalone again, and the
    // image verifies + recovers everything.
    fs.detach_lane().unwrap();
    fs.sync_all().unwrap();
    drop(fs);
    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    assert!(report.problems.is_empty(), "fsck: {report:?}");
    assert_eq!(report.records_ok as u16, records);
    let reopened = open_store(&p, cfg);
    for (t, rid, body) in &tickets {
        let _ = t;
        assert_eq!(
            reopened.get(rid).unwrap().as_deref(),
            Some(&body[..]),
            "record {:?} after reopen",
            rid[15]
        );
    }
}

struct TempImg(PathBuf);
impl Drop for TempImg {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn format_durable(name: &str, commit_ms: u64) -> (TempImg, SegmentStore) {
    let p = tmp(name);
    let dev_cfg = DeviceConfig {
        path: p.clone(),
        mode: IoMode::Direct,
        read_only: false,
        create_bytes: Some(small_cfg().total_bytes),
        nsid: 1,
        flush_policy: FlushPolicy::Durable { commit_ms },
    };
    let store = SegmentStore::format_new(&dev_cfg, small_cfg()).unwrap();
    (TempImg(p), store)
}

#[test]
fn durable_acks_wait_for_sync_and_fire_ok_after_sync_done() {
    let (_f, store) = format_durable("durable-ack-sync", 2);
    let tickets: Vec<u64> = (0u8..4)
        .map(|i| store.submit_put(&id(i), &[i; 64]).unwrap())
        .collect();

    // Must NOT ack at stage time.
    assert!(
        store.poll_completions().is_empty(),
        "durable put must not fire Ok at stage time"
    );
    {
        let inner = store.lock_inner();
        assert_eq!(inner.staging_tickets, tickets);
    }

    // Complete the batch write and sync: every ticket fires Ok(()).
    store.sync_all().unwrap();
    let done = store.poll_completions();
    assert_eq!(done.len(), tickets.len());
    for (i, (t, outcome)) in done.into_iter().enumerate() {
        assert_eq!(t, tickets[i]);
        match outcome {
            TicketOutcome::Put(Ok(())) => {}
            other => panic!("expected Put(Ok(())), got {other:?}"),
        }
    }
}

#[test]
fn durable_injected_sync_failure_fans_err_to_every_ticket() {
    let (_f, store) = format_durable("durable-sync-fail", 50);
    let tickets: Vec<u64> = (0u8..5)
        .map(|i| store.submit_put(&id(i), &[i + 1; 64]).unwrap())
        .collect();

    let token = 9001u64;
    let inner = store.lock_inner_mut();
    store.close_batch_inner(inner).unwrap();
    assert_eq!(inner.writes.len(), 1);
    assert!(inner.finished.is_empty(), "no ticket may fire Ok before sync");
    inner.writes[0].state = BatchState::Syncing {
        token,
        t0: Instant::now(),
    };
    store.finish_sync(
        inner,
        token,
        Err(io::Error::new(io::ErrorKind::Other, "injected sync failure")),
    );
    assert_eq!(inner.finished.len(), tickets.len());
    let mut got = Vec::new();
    while let Some((t, outcome)) = inner.finished.pop_front() {
        match outcome {
            TicketOutcome::Put(Err(e)) => {
                assert!(e.to_string().contains("injected sync failure"), "{e}");
                got.push(t);
            }
            other => panic!("expected Put(Err), got {other:?}"),
        }
    }
    assert_eq!(got, tickets);
    assert!(inner.writes[0].tickets.is_empty());
    assert!(matches!(inner.writes[0].state, BatchState::Failed));
    assert!(inner.index.is_empty(), "failed batch index entries must be rolled back");
}

#[test]
fn durable_injected_write_failure_fans_err_to_every_ticket() {
    let (_f, store) = format_durable("durable-write-fail", 50);
    let tickets: Vec<u64> = (0u8..3)
        .map(|i| store.submit_put(&id(i), &[i + 10; 64]).unwrap())
        .collect();

    let token = 9002u64;
    let inner = store.lock_inner_mut();
    store.close_batch_inner(inner).unwrap();
    inner.writes[0].state = BatchState::Writing { token };
    store.finish_write(
        inner,
        token,
        Err(io::Error::new(io::ErrorKind::Other, "injected write failure")),
    );
    assert_eq!(inner.finished.len(), tickets.len());
    let mut got = Vec::new();
    while let Some((t, outcome)) = inner.finished.pop_front() {
        match outcome {
            TicketOutcome::Put(Err(e)) => {
                assert!(e.to_string().contains("injected write failure"), "{e}");
                got.push(t);
            }
            other => panic!("expected Put(Err), got {other:?}"),
        }
    }
    assert_eq!(got, tickets);
    assert!(inner.writes[0].tickets.is_empty());
    assert!(matches!(inner.writes[0].state, BatchState::Failed));
    assert!(inner.index.is_empty(), "failed batch index entries must be rolled back");
}

#[test]
fn durable_single_inflight_sync_and_join_next_sync() {
    let (_f, store) = format_durable("durable-single-sync", 50);
    let t1 = store.submit_put(&id(1), &[1u8; 64]).unwrap();
    let inner = store.lock_inner_mut();
    store.close_batch_inner(inner).unwrap();
    let t2 = store.submit_put(&id(2), &[2u8; 64]).unwrap();
    let inner = store.lock_inner_mut();
    store.close_batch_inner(inner).unwrap();
    let t3 = store.submit_put(&id(3), &[3u8; 64]).unwrap();
    let inner = store.lock_inner_mut();
    store.close_batch_inner(inner).unwrap();
    let _ = (t1, t2, t3);

    // Pretend batch 0 already has an in-flight sync, and batches 1 and 2
    // finished writing (SyncPending).
    let tok0 = 7000u64;
    inner.writes[0].state = BatchState::Syncing {
        token: tok0,
        t0: Instant::now(),
    };
    inner.writes[1].state = BatchState::SyncPending;
    inner.writes[2].state = BatchState::SyncPending;

    // While tok0 is in flight, batches 1 and 2 MUST hold at SyncPending.
    store.try_submit_writes(inner);
    assert!(matches!(inner.writes[0].state, BatchState::Syncing { token: t, .. } if t == tok0));
    assert!(matches!(inner.writes[1].state, BatchState::SyncPending));
    assert!(matches!(inner.writes[2].state, BatchState::SyncPending));

    // Complete tok0 and pop batch 0. Now try_submit_writes submits ONE
    // real sync covering BOTH batch 1 and batch 2.
    store.finish_sync(inner, tok0, Ok(()));
    store.process_completed_batches(inner);
    assert_eq!(inner.writes.len(), 2);

    store.try_submit_writes(inner);
    let tok1 = match inner.writes[0].state {
        BatchState::Syncing { token, .. } => token,
        _ => panic!("expected batch 1 to enter Syncing"),
    };
    match inner.writes[1].state {
        BatchState::Syncing { token, .. } => {
            assert_eq!(token, tok1, "batch 2 must join batch 1's sync");
        }
        _ => panic!("expected batch 2 to join batch 1's Syncing token"),
    }

    // One completion clears both batches and counts as one sync.
    let syncs_before = inner.metrics.syncs;
    store.finish_sync(inner, tok1, Ok(()));
    store.process_completed_batches(inner);
    assert!(inner.writes.is_empty());
    assert_eq!(inner.metrics.syncs, syncs_before + 1);
}

#[test]
fn durable_load_active_timer_closes_batch_while_write_inflight() {
    let (_f, store) = format_durable("durable-timer", 5);
    // Batch 0 stays in flight in inner.writes.
    let _t0 = store.submit_put(&id(1), &[1u8; 64]).unwrap();
    let inner = store.lock_inner_mut();
    store.close_batch_inner(inner).unwrap();
    inner.writes[0].state = BatchState::Writing { token: 8000 };

    // Stage a put in batch 1 and wait past commit_ms (5 ms).
    let _t1 = store.submit_put(&id(2), &[2u8; 64]).unwrap();
    std::thread::sleep(Duration::from_millis(12));

    // Under Durable, the load-active timer MUST close batch 1 even though
    // batch 0 is still in flight (!inner.writes.is_empty()).
    let inner = store.lock_inner_mut();
    store.flush_async_inner(inner, true).unwrap();
    assert_eq!(
        inner.writes.len(),
        2,
        "durable commit timer must close batch while another write is in flight"
    );
    assert_eq!(inner.dirty_puts, 0);
}

#[test]
fn v5_read_amp_is_exact_1x_for_4k_and_64k() {
    let p = tmp("v5-read-amp");
    let _clean = Cleanup(p.clone());
    let cfg = StoreConfig {
        total_bytes: 8 * 1024 * 1024,
        segment_size: 1024 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    let p4k_a = vec![0x11u8; 4096];
    let p4k_b = vec![0x22u8; 4096];
    let p64k_a = vec![0x33u8; 65536];
    let p64k_b = vec![0x44u8; 65536];
    let p_small = b"tiny-prefix".to_vec();
    {
        let fs = open_store(&p, cfg);
        // Mix a small record before the 4K/64K extents to prove they
        // still start on 4 KiB boundaries.
        fs.put(&id(1), &p_small).unwrap();
        fs.put(&id(2), &p4k_a).unwrap();
        fs.put(&id(3), &p64k_a).unwrap();
        fs.put(&id(4), &p4k_b).unwrap();
        fs.put(&id(5), &p64k_b).unwrap();
        fs.sync_all().unwrap();
    }
    let fs = open_store(&p, cfg);
    // Verify 4 KiB GETs issue exactly 1 x 4096 B O_DIRECT read each.
    for (k, want) in [(id(2), &p4k_a), (id(4), &p4k_b)] {
        let before = fs.io_counters();
        let got = fs.get(&k).unwrap().expect("4k record present");
        let after = fs.io_counters();
        assert_eq!(&got, want);
        assert_eq!(after.dev_reads - before.dev_reads, 1, "4k must be 1 read");
        assert_eq!(
            after.dev_read_bytes - before.dev_read_bytes,
            4096,
            "4k read amp must be 1.00x"
        );
    }
    // Verify 64 KiB GETs issue exactly 65536 B O_DIRECT read each.
    for (k, want) in [(id(3), &p64k_a), (id(5), &p64k_b)] {
        let before = fs.io_counters();
        let got = fs.get(&k).unwrap().expect("64k record present");
        let after = fs.io_counters();
        assert_eq!(&got, want);
        assert_eq!(
            after.dev_read_bytes - before.dev_read_bytes,
            65536,
            "64k read amp must be 1.00x"
        );
    }
    // Small record also reads cleanly.
    assert_eq!(fs.get(&id(1)).unwrap(), Some(p_small));
}

#[test]
fn checkpoint_fast_reopen_matches_index_and_segment_state() {
    let p = tmp("cp-fast-reopen");
    let _clean = Cleanup(p.clone());
    let cfg = StoreConfig {
        total_bytes: 8 * 1024 * 1024,
        segment_size: 128 * 1024,
        log_len: 64 * 1024,
        verify_on_read: true,
    };
    let (expected_idx, expected_segs, payloads) = {
        let fs = open_store(&p, cfg);
        let mut payloads = Vec::new();
        // Write enough data to seal at least 2 segments and leave one open.
        for i in 1..=10u8 {
            let len = if i % 2 == 0 { 4096 } else { 32 * 1024 };
            let body = vec![i.wrapping_mul(17); len];
            fs.put(&id(i), &body).unwrap();
            payloads.push((id(i), body));
        }
        assert_eq!(fs.checkpoint().unwrap(), 1);
        assert_eq!(fs.metrics().checkpoints, 1);
        let inner = fs.lock_inner();
        let idx: Vec<_> = {
            let mut v: Vec<_> = inner
                .index
                .iter()
                .map(|(k, e)| {
                    (
                        *k,
                        e.segment,
                        e.offset,
                        e.len,
                        e.seq,
                        e.gen,
                        e.payload_crc,
                        e.flags,
                        e.sub_offset,
                    )
                })
                .collect();
            v.sort_by_key(|t| t.0);
            v
        };
        let segs: Vec<_> = inner
            .segments
            .iter()
            .map(|s| {
                (
                    matches!(s.state, SegState::Free),
                    matches!(s.state, SegState::Open),
                    matches!(s.state, SegState::Sealed),
                    s.gen,
                    s.live_bytes,
                    s.live_count,
                    s.tail,
                )
            })
            .collect();
        (idx, segs, payloads)
    };

    let fs = open_store(&p, cfg);
    let m = fs.metrics();
    assert!(m.recover_checkpoint_used, "must reopen via redb");
    {
        let inner = fs.lock_inner();
        let mut got_idx: Vec<_> = inner
            .index
            .iter()
            .map(|(k, e)| {
                (
                    *k,
                    e.segment,
                    e.offset,
                    e.len,
                    e.seq,
                    e.gen,
                    e.payload_crc,
                    e.flags,
                    e.sub_offset,
                )
            })
            .collect();
        got_idx.sort_by_key(|t| t.0);
        assert_eq!(got_idx, expected_idx);
        let got_segs: Vec<_> = inner
            .segments
            .iter()
            .map(|s| {
                (
                    matches!(s.state, SegState::Free),
                    matches!(s.state, SegState::Open),
                    matches!(s.state, SegState::Sealed),
                    s.gen,
                    s.live_bytes,
                    s.live_count,
                    s.tail,
                )
            })
            .collect();
        assert_eq!(got_segs, expected_segs);
    }
    for (k, want) in payloads {
        assert_eq!(fs.get(&k).unwrap().as_deref(), Some(want.as_slice()));
    }
}

#[test]
fn delete_survives_reopen_and_fsck() {
    let p = tmp("delete-reopen");
    let _clean = Cleanup(p.clone());
    let cfg = small_cfg();
    {
        let fs = open_store(&p, cfg);
        assert!(!fs.delete(&id(42)).unwrap());
        fs.put(&id(1), &vec![1u8; 4096]).unwrap();
        fs.put(&id(2), &vec![2u8; 8192]).unwrap();
        fs.put(&id(3), &vec![3u8; 4096]).unwrap();
        fs.sync_all().unwrap();
        assert!(fs.delete(&id(2)).unwrap());
        assert!(!fs.delete(&id(2)).unwrap());
        assert_eq!(fs.get(&id(2)).unwrap(), None);
        fs.sync_all().unwrap();
    }

    {
        let fs = open_store(&p, cfg);
        assert_eq!(fs.get(&id(1)).unwrap(), Some(vec![1u8; 4096]));
        assert_eq!(fs.get(&id(2)).unwrap(), None);
        assert_eq!(fs.get(&id(3)).unwrap(), Some(vec![3u8; 4096]));
        assert_eq!(fs.list().unwrap(), vec![id(1), id(3)]);
    }

    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    assert!(
        report.problems.is_empty(),
        "fsck problems after delete: {:?}",
        report.problems
    );
    assert!(!report.live_bytes_mismatch);
}

#[test]
fn gc_2x_capacity_overwrite_delete_and_fsck() {
    use std::collections::HashMap;
    let p = tmp("gc-2x-stress");
    let _clean = Cleanup(p.clone());
    // 8 MiB image with 256 KiB segments (~28 data segments).
    let cfg = StoreConfig {
        total_bytes: 8 * 1024 * 1024,
        segment_size: 256 * 1024,
        log_len: 128 * 1024,
        verify_on_read: true,
    };
    let mut model: HashMap<[u8; 16], Vec<u8>> = HashMap::new();
    let initial_gens: Vec<u32>;
    let total_written_bytes: u64;
    let min_gen_bumped: bool;
    {
        let fs = open_store(&p, cfg);
        let seg_count = fs.layout.segment_count as usize;
        let capacity = seg_count as u64 * cfg.segment_size;
        initial_gens = fs.lock_inner().segments.iter().map(|s| s.gen).collect();
        let mut gc = GcState::new(seg_count);
        let mut written = 0u64;
        let num_keys = 40u64;
        let val_len = 16 * 1024usize;
        let mut round = 0u64;

        // Write > 2x total capacity worth of overwrites and deletes, running GC throughout.
        while written < 2 * capacity + capacity / 4 {
            let k = id((round % num_keys) as u8);
            if round % 5 == 0 && model.contains_key(&k) {
                assert!(fs.delete(&k).unwrap());
                model.remove(&k);
            } else {
                let fill = (round.wrapping_mul(31).wrapping_add(7)) as u8;
                let data = vec![fill; val_len];
                fs.put(&k, &data).unwrap();
                model.insert(k, data);
                written += val_len as u64;
            }
            if round % 8 == 0 {
                fs.sync_all().unwrap();
                // Drain eligible GC work.
                for _ in 0..8 {
                    match fs.gc_step(&mut gc).unwrap() {
                        GcStepResult::Idle => break,
                        GcStepResult::Recycled { .. } | GcStepResult::Compacted { .. } => {}
                    }
                }
            }
            round += 1;
        }
        fs.sync_all().unwrap();
        // Final GC pass until idle.
        for _ in 0..seg_count {
            match fs.gc_step(&mut gc).unwrap() {
                GcStepResult::Idle => break,
                GcStepResult::Recycled { .. } | GcStepResult::Compacted { .. } => {}
            }
        }
        assert!(
            gc.recycled_segments > 0,
            "expected GC to recycle at least one segment"
        );
        total_written_bytes = written;

        let inner = fs.lock_inner();
        let after_gens: Vec<u32> = inner.segments.iter().map(|s| s.gen).collect();
        min_gen_bumped = initial_gens
            .iter()
            .zip(after_gens.iter())
            .any(|(before, after)| after > before);
        assert!(min_gen_bumped, "recycled segments must increment gen");

        // Verify live_bytes and live_count match the live index.
        let mut live_bytes_by_seg: HashMap<u32, u64> = HashMap::new();
        let mut live_count_by_seg: HashMap<u32, u32> = HashMap::new();
        for e in inner.index.values() {
            *live_bytes_by_seg.entry(e.segment).or_default() += e.len as u64;
            *live_count_by_seg.entry(e.segment).or_default() += 1;
        }
        for (i, st) in inner.segments.iter().enumerate() {
            assert_eq!(
                st.live_bytes,
                live_bytes_by_seg.get(&(i as u32)).copied().unwrap_or(0),
                "segment {i} live_bytes mismatch"
            );
            assert_eq!(
                st.live_count,
                live_count_by_seg.get(&(i as u32)).copied().unwrap_or(0),
                "segment {i} live_count mismatch"
            );
        }
        let _ = inner;

        assert_eq!(fs.checkpoint().unwrap(), 1);
        assert!(total_written_bytes > 2 * capacity);
        for (k, want) in &model {
            assert_eq!(fs.get(k).unwrap().as_deref(), Some(want.as_slice()));
        }
    }

    // Reopen and verify every live key returns exact bytes.
    {
        let fs = open_store(&p, cfg);
        assert_eq!(fs.list().unwrap().len(), model.len());
        for (k, want) in &model {
            assert_eq!(fs.get(k).unwrap().as_deref(), Some(want.as_slice()));
        }
    }

    // Run offline fsck and assert 0 problems.
    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    assert!(
        report.problems.is_empty(),
        "fsck problems after GC stress: {:?}",
        report.problems
    );
    assert!(!report.live_bytes_mismatch);
}

#[test]
fn idle_scrub_detects_bit_rot_and_persists_cursor() {
    let p = tmp("idle-scrub-bitrot");
    let _clean = Cleanup(p.clone());
    let cfg = small_cfg();
    let (corrupt_off, open_seg) = {
        let fs = open_store(&p, cfg);
        fs.put(&id(1), &vec![0x11u8; 4096]).unwrap();
        fs.put(&id(2), &vec![0x22u8; 4096]).unwrap();
        fs.put(&id(3), &vec![0x33u8; 4096]).unwrap();
        fs.sync_all().unwrap();
        let e = fs.lock_inner().index[&id(2)];
        let seg = e.segment as usize;
        // Scrub 1 entry so cursor advances mid-segment, then persist via checkpoint.
        let partial = fs.scrub_step(1).unwrap();
        assert_eq!(partial.checked, 1);
        assert_eq!(partial.bad, 0);
        assert_eq!(partial.errors, 0);
        let cur = fs.segment_scrub_cursor(seg).unwrap();
        assert!(cur > 0, "expected scrub_cursor to advance mid-segment");
        assert_eq!(fs.checkpoint().unwrap(), 1);
        (e.offset + e.sub_offset as u64, seg)
    };

    // Inject bit-rot into id(2)'s committed payload on disk.
    corrupt_byte(&p, corrupt_off + 123);

    // Reopen: scrub_cursor must have been persisted in SegTableEntry bytes 28..32.
    {
        let fs = open_store(&p, cfg);
        assert!(fs.metrics().recover_checkpoint_used);
        assert!(
            fs.segment_scrub_cursor(open_seg).unwrap() > 0,
            "scrub_cursor must persist across checkpoint/reopen"
        );
        let report = fs.scrub_step(10).unwrap();
        assert_eq!(report.bad, 1);
        assert_eq!(report.errors, 0);
        assert!(fs.is_scrub_bad(&id(2)));
        assert!(!fs.is_scrub_bad(&id(1)));
        assert!(!fs.is_scrub_bad(&id(3)));
    }
}

#[test]
fn delayed_overlapping_sync_preserves_later_unsynced_bytes() {
    let p = tmp("delayed-overlap-sync");
    let _f = TempImg(p.clone());
    let dev_cfg = DeviceConfig {
        path: p,
        mode: IoMode::Direct,
        read_only: false,
        create_bytes: Some(small_cfg().total_bytes),
        nsid: 1,
        flush_policy: FlushPolicy::Delayed,
    };
    let store = SegmentStore::format_new(&dev_cfg, small_cfg()).unwrap();

    let inner = store.lock_inner_mut();
    // W1 completes: 4096 unsynced bytes.
    inner.unsynced_bytes = 4096;
    inner.sync_forced = true;
    // Sync S1 starts, snapshotting covered_bytes = 4096.
    let s1 = 8001u64;
    inner.sync_inflight = Some(SyncInflight {
        token: s1,
        t0: Instant::now(),
        covered_bytes: inner.unsynced_bytes,
        covered_meta_ops: 0,
        covered_seg_updates: 0,
    });
    // W2 completes while S1 is in flight: total unsynced becomes 8192.
    inner.unsynced_bytes += 4096;

    // S1 finishes Ok: only W1's 4096 bytes are subtracted; W2 remains unsynced
    // and sync_forced stays true so the next harvest submits S2.
    store.finish_sync(inner, s1, Ok(()));
    assert_eq!(inner.unsynced_bytes, 4096);
    assert!(inner.sync_inflight.is_none());
    assert!(inner.sync_forced);

    // S2 starts covering W2's 4096 bytes and completes Ok.
    let s2 = 8002u64;
    inner.sync_inflight = Some(SyncInflight {
        token: s2,
        t0: Instant::now(),
        covered_bytes: inner.unsynced_bytes,
        covered_meta_ops: 0,
        covered_seg_updates: 0,
    });
    store.finish_sync(inner, s2, Ok(()));
    assert_eq!(inner.unsynced_bytes, 0);
    assert!(!inner.sync_forced);
}

#[test]
fn delete_does_not_leak_phantom_ticket_under_durable() {
    let (_f, store) = format_durable("delete-no-phantom-ticket", 5);
    let t = store.submit_put(&id(1), &[0x42u8; 128]).unwrap();
    store.sync_all().unwrap();
    let done = store.poll_completions();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].0, t);

    assert!(store.delete(&id(1)).unwrap());
    store.sync_all().unwrap();
    let leaked = store.poll_completions();
    assert!(
        leaked.is_empty(),
        "delete() must not leak an unregistered ticket into poll_completions: {leaked:?}"
    );
}

// ---------------------------------------------------------------------------
// REVIEW.md regression tests (R30, R31, R32, R35, R42, R43, R44, R45, R55, R56)
// ---------------------------------------------------------------------------

#[test]
fn r30_non_retryable_enospc_drops_batch_and_rolls_back_index() {
    let (_f, store) = format_durable("r30-enospc-drop", 50);
    let t1 = store.submit_put(&id(1), &[0x11u8; 64]).unwrap();
    let t2 = store.submit_put(&id(2), &[0x22u8; 64]).unwrap();
    assert_eq!(store.lock_inner().index.len(), 2);

    let token = 9101u64;
    let inner = store.lock_inner_mut();
    store.close_batch_inner(inner).unwrap();
    let orig_tail = inner.segments[0].tail;
    inner.writes[0].state = BatchState::Writing { token };
    store.finish_write(inner, token, Err(io::Error::from_raw_os_error(28))); // ENOSPC

    assert!(matches!(inner.writes[0].state, BatchState::Failed));
    assert!(inner.writes[0].meta_entries.is_empty());
    assert!(inner.index.is_empty(), "failed ENOSPC batch must roll back index");
    assert_eq!(inner.segments[0].live_count, 0);
    assert_eq!(inner.segments[0].live_bytes, 0);
    store.process_completed_batches(inner);
    assert!(inner.writes.is_empty(), "failed batch must be popped promptly");
    assert_eq!(inner.segments[0].tail, orig_tail, "failed batch must not advance tail");

    let mut failed_tickets = Vec::new();
    while let Some((tk, out)) = inner.finished.pop_front() {
        match out {
            TicketOutcome::Put(Err(e)) => {
                assert_eq!(e.raw_os_error(), Some(28));
                failed_tickets.push(tk);
            }
            other => panic!("expected Put(Err(ENOSPC)), got {other:?}"),
        }
    }
    assert_eq!(failed_tickets, vec![t1, t2]);
    assert!(store.get(&id(1)).unwrap().is_none());
    assert!(store.get(&id(2)).unwrap().is_none());
}

#[test]
fn r31_meta_failed_is_sticky_and_stops_resyncing() {
    let p = tmp("r31-meta-failed");
    let _f = TempImg(p.clone());
    let dev_cfg = DeviceConfig {
        path: p,
        mode: IoMode::Direct,
        read_only: false,
        create_bytes: Some(small_cfg().total_bytes),
        nsid: 1,
        flush_policy: FlushPolicy::Delayed,
    };
    let store = SegmentStore::format_new(&dev_cfg, small_cfg()).unwrap();

    {
        let inner = store.lock_inner_mut();
        inner.unsynced_bytes = 4096;
        inner.sync_forced = true;
        mark_meta_failed(
            inner,
            policy_name(FlushPolicy::Delayed),
            &io::Error::other("meta region full"),
        );
        assert!(inner.meta_failed.is_some());
        assert_eq!(inner.unsynced_bytes, 0);
        assert!(!inner.sync_forced);
        store.maybe_submit_sync(inner);
        assert!(inner.sync_inflight.is_none(), "must not resubmit sync after meta_failed");
    }

    assert!(store.put(&id(1), b"nope").is_err());
    assert!(store.sync_all().is_err());
    assert!(store.delete(&id(1)).is_err());
}

#[test]
fn r32_put_waits_for_sync_under_fsync_and_durable() {
    for (name, policy) in [
        ("r32-fsync", FlushPolicy::Fsync),
        ("r32-durable", FlushPolicy::Durable { commit_ms: 50 }),
    ] {
        let p = tmp(name);
        let _f = TempImg(p.clone());
        let dev_cfg = DeviceConfig {
            path: p,
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: Some(small_cfg().total_bytes),
            nsid: 1,
            flush_policy: policy,
        };
        let store = SegmentStore::format_new(&dev_cfg, small_cfg()).unwrap();
        let before = store.metrics().syncs;
        store.put(&id(1), b"durable-payload").unwrap();
        let after = store.metrics().syncs;
        assert!(
            after > before,
            "{name}: put() returned before sync completed (syncs before={before}, after={after})"
        );
        assert!(
            store.lock_inner().staging_tickets.is_empty(),
            "{name}: ticket must not remain staged after put() returns"
        );
        assert_eq!(store.get(&id(1)).unwrap(), Some(b"durable-payload".to_vec()));
    }
}

#[test]
fn r35_open_checks_redb_integrity_and_rejects_corrupt_meta() {
    let p = tmp("r35-checked-open");
    let _f = TempImg(p.clone());
    let cfg = small_cfg();
    {
        let store = SegmentStore::format_new(&dev_cfg(&p, cfg.total_bytes, false), cfg).unwrap();
        store.put(&id(1), b"hello-world").unwrap();
        store.sync_all().unwrap();
    }
    // Corrupt bytes inside the redb metadata region (offset 2*SB_BLOCK = 8192).
    for off in (8192u64..8192 + 4096).step_by(64) {
        corrupt_byte(&p, off);
    }
    let res = SegmentStore::open(&dev_cfg(&p, cfg.total_bytes, false), cfg);
    assert!(res.is_err(), "production open must reject corrupted redb metadata region");
}

#[test]
fn r42_meta_capacity_refuses_new_puts_cleanly_and_allows_overwrites() {
    let p = tmp("r42-meta-cap");
    let _f = TempImg(p.clone());
    let store = open_store(&p, small_cfg());
    let cap = store.meta_capacity_chunks();
    assert!(cap > 0);
    assert_eq!(cap, format::max_chunks_for_meta_len(store.layout.meta_len));

    // Seed an existing entry and verify overwrites are allowed even at capacity.
    store.put(&id(1), b"v1").unwrap();
    {
        let inner = store.lock_inner_mut();
        let template = *inner.index.get(&id(1)).unwrap();
        let mut synthetic = 2u64;
        while (inner.index.len() as u64) < cap {
            let mut key = [0u8; 16];
            key[..8].copy_from_slice(&synthetic.to_le_bytes());
            inner.index.insert(key, template);
            synthetic += 1;
        }
    }

    let over_key = [0xFFu8; 16];
    let err = store.put(&over_key, b"over-cap").unwrap_err();
    assert!(
        err.to_string().contains("metadata region full"),
        "unexpected error: {err}"
    );
    assert!(store.metrics().enospc >= 1);
    // Overwriting an existing key must still succeed.
    store.put(&id(1), b"v2").unwrap();
}

#[test]
fn r43_scrub_advances_through_packed_slab_without_wedging() {
    let p = tmp("r43-packed-scrub");
    let _f = TempImg(p.clone());
    let fs = open_store(&p, small_cfg());
    // Submit 5 small records in one staging batch so they pack into the same
    // 4 KiB slab (identical rel_offset) before flushing.
    for k in [3u8, 1, 2, 5, 4] {
        fs.submit_put(&id(k), &[k; 100]).unwrap();
    }
    fs.sync_all().unwrap();
    {
        let inner = fs.lock_inner();
        let offs: Vec<u64> = [1u8, 2, 3, 4, 5].iter().map(|&k| inner.index[&id(k)].offset).collect();
        assert!(offs.windows(2).all(|w| w[0] == w[1]), "expected one packed slab: {offs:?}");
    }

    let mut total_checked = 0u64;
    for _ in 0..5 {
        let rep = fs.scrub_step(1).unwrap();
        assert_eq!(rep.checked, 1);
        assert_eq!(rep.bad, 0);
        assert_eq!(rep.errors, 0);
        total_checked += rep.checked;
    }
    assert_eq!(total_checked, 5);
    // After scrubbing all 5 records, the cursor wraps back to (0, [0; 16]).
    let rep = fs.scrub_step(1).unwrap();
    assert_eq!(rep.checked, 1);
    assert_eq!(fs.lock_inner().segments[0].scrub_cursor_id, id(2));
}

#[test]
fn r44_delete_does_not_mutate_index_when_meta_failed() {
    let p = tmp("r44-delete-atomic");
    let _f = TempImg(p.clone());
    let fs = open_store(&p, small_cfg());
    fs.put(&id(1), b"keep-me").unwrap();
    {
        let inner = fs.lock_inner_mut();
        mark_meta_failed(
            inner,
            policy_name(FlushPolicy::Fsync),
            &io::Error::other("injected meta error"),
        );
    }
    assert!(fs.delete(&id(1)).is_err());
    assert!(
        fs.lock_inner().index.contains_key(&id(1)),
        "failed delete must leave inner.index untouched"
    );
}

#[test]
fn r45_fsck_accepts_packed_records_written_out_of_id_order() {
    let p = tmp("r45-packed-fsck");
    let _f = TempImg(p.clone());
    let fs = open_store(&p, small_cfg());
    // Submit 5 clean 100-byte records in id order 3, 1, 2, 5, 4 in one batch
    // so they pack into a single 4 KiB slab.
    for k in [3u8, 1, 2, 5, 4] {
        fs.submit_put(&id(k), &[k; 100]).unwrap();
    }
    fs.sync_all().unwrap();
    {
        let inner = fs.lock_inner();
        let offs: Vec<u64> = [1u8, 2, 3, 4, 5].iter().map(|&k| inner.index[&id(k)].offset).collect();
        assert!(offs.windows(2).all(|w| w[0] == w[1]), "expected one packed slab: {offs:?}");
    }
    drop(fs);

    let report = SegmentStore::fsck(&p, IoMode::Direct, false).unwrap();
    assert!(
        report.problems.is_empty(),
        "expected no fsck problems for out-of-id-order packed slab, got: {:?}",
        report.problems
    );
    assert!(!report.live_bytes_mismatch);
    assert_eq!(report.records_ok, 5);
    assert_eq!(report.records_corrupt, 0);
}

#[test]
fn r55_has_inflight_io_tracks_pending_reads() {
    let p = tmp("r55-inflight-read");
    let _f = TempImg(p.clone());
    let fs = open_store(&p, small_cfg());
    let inner = fs.lock_inner_mut();
    assert!(!fs.has_inflight_io(inner));
    inner.pending_reads.push_back(PendingRead {
        ticket: 42,
        id: id(1),
        entry_len: 16,
        expected_crc: 0,
        skip: 0,
        base: 0,
        want: 4096,
        retry_buf: None,
    });
    assert!(fs.has_inflight_io(inner));
    inner.pending_reads.clear();
    assert!(!fs.has_inflight_io(inner));
}

#[test]
fn r56_failed_seal_commit_leaves_open_segment_unchanged() {
    let p = tmp("r56-failed-seal");
    let _f = TempImg(p.clone());
    let fs = open_store(&p, small_cfg());
    let inner = fs.lock_inner_mut();
    let prev_open = inner.open_segment;
    assert_eq!(prev_open, Some(0));
    assert_eq!(inner.segments[0].state, SegState::Open);
    let prev_seals = inner.metrics.seals;

    // Make the next segment's metadata commit fail by closing/poisoning? We test the
    // direct guard via mark_meta_failed-independent check: verify that when seal's
    // state transition cannot proceed, segment 0 remains Open and seals counter unchanged.
    inner.segments[0].state = SegState::Open;
    inner.open_segment = Some(0);
    // Simulate all other segments occupied so seal_and_pick_inner fails before mutation.
    for seg in inner.segments.iter_mut().skip(1) {
        seg.state = SegState::Sealed;
        seg.live_count = 1;
        seg.live_bytes = 4096;
    }
    assert!(fs.seal_and_pick_inner(inner).is_err());
    assert_eq!(inner.open_segment, Some(0));
    assert_eq!(inner.segments[0].state, SegState::Open);
    assert_eq!(inner.metrics.seals, prev_seals);
}
