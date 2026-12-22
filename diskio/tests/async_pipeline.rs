//! Targeted integration tests for per-key async pipelining, delayed retired-extent
//! sync gating, attached-ring unaligned multi-extent reads and cold RMW appends,
//! CRC32 corruption detection, and UnitDoorbell wakeups.

use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use diskio::{
    format_extent_store, fsck_extent_store, open_lanes, ChunkId, DeviceClass, ExtentCompletion,
    ExtentFormatConfig, ExtentSubmit, FlushPolicy, LaneExtentStore,
};

struct TempStore {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl TempStore {
    fn new(tag: &str) -> Self {
        let dir = tempfile::Builder::new()
            .prefix(&format!("diskio_async_pipeline_{tag}_"))
            .tempdir()
            .unwrap();
        let path = dir.path().join("store.img");
        Self { _dir: dir, path }
    }
}

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len).map(|i| seed.wrapping_add((i * 31) as u8)).collect()
}

fn drive_ring_once(ring: &laneio::Ring, timeout: Duration) -> bool {
    let _ = ring.submit();
    let _ = ring.wait(1, timeout.as_micros() as u64);
    let mut got = Vec::new();
    ring.with(|io| {
        for cqe in io.completion() {
            got.push((cqe.user_data(), cqe.result()));
        }
    });
    let hit = !got.is_empty();
    for (ud, res) in got {
        ring.park(ud, res);
    }
    hit
}

fn poll_attached_op(
    store: &mut LaneExtentStore,
    ring: &laneio::Ring,
    tok: u64,
) -> ExtentCompletion {
    let mut out = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        store.submit_pending_now();
        store.poll_op_completions_into(&mut out);
        if let Some(pos) = out.iter().position(|c| match c {
            ExtentCompletion::Write { token, .. } | ExtentCompletion::Read { token, .. } => {
                *token == tok
            }
        }) {
            return out.remove(pos);
        }
        out.clear();
        let _ = store.flush_async();
        store.submit_pending_now();
        let _ = drive_ring_once(ring, Duration::from_millis(50));
    }
    panic!("timed out waiting for attached completion token {tok}");
}

#[test]
fn key_pipeline_append_then_seal_preserves_order_and_sealed_flag() {
    let tmp = TempStore::new("append_then_seal");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(2),
        alloc_unit_bytes: 64 * 1024,
        unit_count: 16,
        shard_meta_len: 512 * 1024,
    };
    format_extent_store(&tmp.path, &cfg).expect("format");

    let payload = pattern(0x3D, 16 * 1024);
    {
        let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("open");
        let store = &mut lanes[0];
        store.set_flush_policy(FlushPolicy::Durable { commit_ms: 0 });
        store.drain_standby();

        let create_sub = store.submit_create_in_pool(0, 0, 7).expect("submit create");
        if let ExtentSubmit::Done(r) = create_sub {
            r.expect("create ok");
        }

        let append_tok = match store
            .submit_append_in_pool(0, 0, 7, 0, &payload)
            .expect("submit append")
        {
            ExtentSubmit::Pending(t) => t,
            other => panic!("expected Pending for append, got {other:?}"),
        };

        let seal_tok = match store.submit_seal_in_pool(0, 0, 7).expect("submit seal") {
            ExtentSubmit::Pending(t) => t,
            other => panic!("expected Pending for pipelined seal, got {other:?}"),
        };

        let mut out = Vec::new();
        let mut saw_append = false;
        let mut saw_seal = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(saw_append && saw_seal) && Instant::now() < deadline {
            let _ = store.flush_async();
            store.submit_pending_now();
            store.poll_op_completions_into(&mut out);
            for c in out.drain(..) {
                match c {
                    ExtentCompletion::Write { token, result } if token == append_tok => {
                        assert_eq!(result.expect("append ok"), payload.len() as u64);
                        assert!(!saw_seal, "seal must not ACK before append data completes");
                        saw_append = true;
                    }
                    ExtentCompletion::Write { token, result } if token == seal_tok => {
                        assert!(saw_append, "seal must not ACK before append");
                        let _ = result.expect("seal ok");
                        saw_seal = true;
                    }
                    ExtentCompletion::Write { result, .. } => {
                        let _ = result.expect("create ok");
                    }
                    ExtentCompletion::Read { .. } => panic!("unexpected Read completion"),
                }
            }
            if !(saw_append && saw_seal) {
                std::thread::yield_now();
            }
        }
        assert!(saw_append && saw_seal, "both append and seal must complete");

        let _ = store.quiesce().expect("quiesce");
        store.sync().expect("sync");
        drop(lanes);
        mgr.shutdown();
    }

    let report = fsck_extent_store(&tmp.path).expect("fsck");
    assert_eq!(report.chunk_count, 1);

    let (mgr, lanes) = open_lanes(&tmp.path, 1).expect("reopen");
    let meta = lanes[0].meta(0, 7).expect("meta").expect("chunk 7 present");
    assert!(meta.sealed, "chunk 7 must remain sealed after reopen");
    assert_eq!(meta.len, payload.len() as u64);
    assert_eq!(
        lanes[0]
            .read_range_in_pool(0, 0, 7, 0, payload.len())
            .expect("read back"),
        payload
    );
    drop(lanes);
    mgr.shutdown();
}

#[test]
fn key_pipeline_put_then_delete_leaves_no_ghost_chunk() {
    let tmp = TempStore::new("put_then_delete");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(2),
        alloc_unit_bytes: 64 * 1024,
        unit_count: 16,
        shard_meta_len: 512 * 1024,
    };
    format_extent_store(&tmp.path, &cfg).expect("format");

    // Larger than staging threshold so it hits submit_write_segments and stays in-flight.
    let large = pattern(0x91, 192 * 1024);
    {
        let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("open");
        let store = &mut lanes[0];
        store.set_flush_policy(FlushPolicy::Durable { commit_ms: 0 });
        store.drain_standby();

        let put_tok = match store
            .submit_put_whole_in_pool(0, 0, 55, &large)
            .expect("submit large put")
        {
            ExtentSubmit::Pending(t) => t,
            other => panic!("expected Pending for large put, got {other:?}"),
        };
        let del_res = store
            .submit_delete_in_pool(0, 0, 55)
            .expect("submit delete while put in-flight");
        let del_tok = match del_res {
            ExtentSubmit::Pending(t) => Some(t),
            ExtentSubmit::Done(r) => {
                r.expect("delete ok");
                None
            }
        };

        let mut out = Vec::new();
        let mut saw_put = false;
        let mut saw_del = del_tok.is_none();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(saw_put && saw_del) && Instant::now() < deadline {
            let _ = store.flush_async();
            store.submit_pending_now();
            store.poll_op_completions_into(&mut out);
            for c in out.drain(..) {
                match c {
                    ExtentCompletion::Write { token, result } if token == put_tok => {
                        let _ = result.expect("put ok");
                        saw_put = true;
                    }
                    ExtentCompletion::Write { token, result } if Some(token) == del_tok => {
                        let _ = result.expect("delete ok");
                        saw_del = true;
                    }
                    _ => panic!("unexpected completion"),
                }
            }
            if !(saw_put && saw_del) {
                std::thread::yield_now();
            }
        }
        assert!(saw_put && saw_del, "put and delete must both complete");

        let _ = store.quiesce().expect("quiesce");
        store.sync().expect("sync");
        assert!(store.meta(0, 55).expect("meta").is_none());
        drop(lanes);
        mgr.shutdown();
    }

    let report = fsck_extent_store(&tmp.path).expect("fsck after put+delete");
    assert_eq!(report.chunk_count, 0, "no ghost chunk allowed");
    assert_eq!(report.used_units, 0, "no leaked extents allowed");

    let (mgr, lanes) = open_lanes(&tmp.path, 1).expect("reopen");
    assert!(lanes[0].meta(0, 55).expect("meta").is_none());
    drop(lanes);
    mgr.shutdown();
}

#[test]
fn delayed_policy_gates_retired_extents_until_sync() {
    let tmp = TempStore::new("delayed_retired_gate");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(2),
        alloc_unit_bytes: 64 * 1024,
        unit_count: 16,
        shard_meta_len: 512 * 1024,
    };
    format_extent_store(&tmp.path, &cfg).expect("format");

    let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("open");
    let store = &mut lanes[0];
    store.set_flush_policy(FlushPolicy::Delayed { max_ms: 60_000 });
    store.drain_standby();

    let payload = pattern(0x44, 64 * 1024);
    store
        .put_whole_in_pool(0, 0, 12, &payload)
        .expect("put chunk");
    store.sync().expect("sync initial put");
    assert!(!store.has_retired_awaiting_sync());

    // Delete under Delayed policy with a large max_ms window: the WAL write
    // drains without issuing DelayedDataSync, so retired extents must stay gated.
    let del_sub = store.submit_delete_in_pool(0, 0, 12).expect("delete chunk");
    if let ExtentSubmit::Done(r) = del_sub {
        r.expect("delete ok");
    }

    let mut out = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !store.has_retired_awaiting_sync() && Instant::now() < deadline {
        let _ = store.flush_async();
        store.submit_pending_now();
        store.poll_op_completions_into(&mut out);
        std::thread::yield_now();
    }
    assert!(
        store.has_retired_awaiting_sync(),
        "retired extents must remain gated until sync under Delayed policy"
    );

    // Triggering sync / quiesce must flush and release the retired extents.
    let _ = store.quiesce().expect("quiesce");
    store.sync().expect("sync");
    assert!(
        !store.has_retired_awaiting_sync(),
        "sync/quiesce must release gated retired extents"
    );

    drop(lanes);
    mgr.shutdown();
    let report = fsck_extent_store(&tmp.path).expect("fsck");
    assert_eq!(report.chunk_count, 0);
}

#[test]
fn attached_async_unaligned_multi_extent_read_and_rmw_append() {
    let tmp = TempStore::new("attached_unaligned_rmw");
    let unit_bytes = 64 * 1024u64;
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: unit_bytes,
        unit_count: 16,
        shard_meta_len: 512 * 1024,
    };
    format_extent_store(&tmp.path, &cfg).expect("format");

    let multi_payload = pattern(0x55, (unit_bytes as usize) * 2 + 8192);
    let sub_part1 = pattern(0x21, 1500);
    let sub_part2 = pattern(0x73, 1900);

    // Populate initial chunks synchronously (closed/reopened so tail_cache is cold).
    {
        let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("open populate");
        let store = &mut lanes[0];
        store.drain_standby();
        store
            .put_whole_in_pool(0, 0, 1, &multi_payload)
            .expect("put multi-extent chunk");
        store.create_in_pool(0, 0, 2).expect("create unsealed chunk");
        store
            .append_in_pool(0, 0, 2, 0, &sub_part1)
            .expect("append sub_part1");
        store.sync().expect("sync populate");
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen on an attached laneio::Ring (cold tail_cache miss for chunk 2).
    {
        let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("open attached");
        let store = &mut lanes[0];
        let ring = Arc::new(laneio::Ring::new(128, 256).expect("create ring"));
        let source = Arc::new(laneio::RingSource::new(
            Arc::clone(&ring),
            laneio::DOMAIN_DEVICE,
        ));
        store.attach_lane(source).expect("attach lane");

        // 1. Unaligned read straddling the first 64 KiB extent boundary.
        let read_off = unit_bytes - 513;
        let read_len: usize = 4096 + 1027;
        let rtok = store
            .submit_read_any_in_pool(0, 0, 1, read_off, read_len)
            .expect("submit unaligned multi-extent read");
        match poll_attached_op(store, &ring, rtok) {
            ExtentCompletion::Read { result, .. } => {
                let got = result.expect("read bytes");
                let start = read_off as usize;
                assert_eq!(&got[..], &multi_payload[start..start + read_len]);
            }
            ExtentCompletion::Write { .. } => panic!("expected Read completion"),
        }

        // 2. Cold tail_cache RMW append to unsealed sub-4 KiB chunk 2.
        let atok = match store
            .submit_append_in_pool(0, 0, 2, sub_part1.len() as u64, &sub_part2)
            .expect("submit attached RMW append")
        {
            ExtentSubmit::Pending(t) => t,
            other => panic!("expected Pending for cold RMW append, got {other:?}"),
        };
        match poll_attached_op(store, &ring, atok) {
            ExtentCompletion::Write { result, .. } => {
                assert_eq!(
                    result.expect("RMW append ok"),
                    (sub_part1.len() + sub_part2.len()) as u64
                );
            }
            ExtentCompletion::Read { .. } => panic!("expected Write completion"),
        }

        // Flush WAL/metadata on the attached ring before detaching.
        let deadline = Instant::now() + Duration::from_secs(2);
        while store.has_inflight_io() && Instant::now() < deadline {
            let _ = store.flush_async();
            store.submit_pending_now();
            let mut out = Vec::new();
            store.poll_op_completions_into(&mut out);
            let _ = drive_ring_once(&ring, Duration::from_millis(20));
        }

        store.detach_lane().expect("detach lane");
        store.sync().expect("sync attached");
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen and verify exact concatenated bytes for chunk 2.
    let mut expected = Vec::new();
    expected.extend_from_slice(&sub_part1);
    expected.extend_from_slice(&sub_part2);
    let (mgr, lanes) = open_lanes(&tmp.path, 1).expect("reopen verify");
    assert_eq!(
        lanes[0]
            .read_range_in_pool(0, 0, 2, 0, expected.len())
            .expect("read chunk 2"),
        expected
    );
    drop(lanes);
    mgr.shutdown();
}

#[test]
fn crc32_verification_detects_on_disk_corruption() {
    let tmp = TempStore::new("crc32_corrupt");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 64 * 1024,
        unit_count: 8,
        shard_meta_len: 512 * 1024,
    };
    let sb = format_extent_store(&tmp.path, &cfg).expect("format");
    let payload = pattern(0x6C, 16 * 1024);

    let corrupt_off = {
        let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("open");
        let store = &mut lanes[0];
        store.drain_standby();
        store
            .put_whole_in_pool(0, 0, 1, &payload)
            .expect("put chunk");
        store.sync().expect("sync");
        let meta = store.meta(0, 1).expect("meta").expect("chunk 1");
        let off = if let Some(b) = meta.block_extents.as_slice().first() {
            sb.data_offset + b.offset_blocks * 4096 + 17
        } else {
            sb.data_offset + (meta.extents[0] as u64) * sb.alloc_unit_bytes + 17
        };
        drop(lanes);
        mgr.shutdown();
        off
    };

    // Flip 1 byte on disk.
    {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&tmp.path)
            .expect("open raw image");
        let mut b = [0u8; 1];
        f.read_exact_at(&mut b, corrupt_off).expect("read byte");
        b[0] ^= 0x01;
        f.write_all_at(&b, corrupt_off).expect("write byte");
        f.sync_all().expect("fsync");
    }

    // (a) fsck must detect corruption.
    let fsck_err = fsck_extent_store(&tmp.path).expect_err("fsck must reject corrupted chunk");
    assert_eq!(fsck_err.kind(), io::ErrorKind::InvalidData);

    // (b) With verify_read_crc enabled, sync and async reads must fail with InvalidData.
    let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("reopen corrupt");
    let store = &mut lanes[0];
    store.set_verify_read_crc(true);
    assert!(store.verify_read_crc());
    assert_eq!(store.crc_mismatch_errors(), 0);

    let sync_err = store
        .read_range_in_pool(0, 0, 1, 0, payload.len())
        .expect_err("sync read must detect CRC mismatch");
    assert_eq!(sync_err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(store.crc_mismatch_errors(), 1);

    let tok_any = store
        .submit_read_any_in_pool(0, 0, 1, 0, payload.len())
        .expect("submit async read_any");
    let mut out = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while out.is_empty() && Instant::now() < deadline {
        store.submit_pending_now();
        store.poll_op_completions_into(&mut out);
        std::thread::yield_now();
    }
    match out.pop().expect("read_any completion") {
        ExtentCompletion::Read { token, result } => {
            assert_eq!(token, tok_any);
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        }
        ExtentCompletion::Write { .. } => panic!("expected Read completion"),
    }
    assert_eq!(store.crc_mismatch_errors(), 2);

    let tok_range = store
        .submit_read_range_in_pool(0, 0, 1, 0, payload.len())
        .expect("submit async read_range")
        .expect("token");
    let deadline = Instant::now() + Duration::from_secs(2);
    while out.is_empty() && Instant::now() < deadline {
        store.submit_pending_now();
        store.poll_op_completions_into(&mut out);
        std::thread::yield_now();
    }
    match out.pop().expect("read_range completion") {
        ExtentCompletion::Read { token, result } => {
            assert_eq!(token, tok_range);
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        }
        ExtentCompletion::Write { .. } => panic!("expected Read completion"),
    }
    assert_eq!(store.crc_mismatch_errors(), 3);

    drop(lanes);
    mgr.shutdown();
}

#[test]
fn attached_unit_doorbell_wakes_parked_lane() {
    let tmp = TempStore::new("unit_doorbell_wake");
    let unit_bytes = 64 * 1024u64;
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: unit_bytes,
        unit_count: 2,
        shard_meta_len: 512 * 1024,
    };
    format_extent_store(&tmp.path, &cfg).expect("format");

    let (mgr, mut lanes) = open_lanes(&tmp.path, 1).expect("open");
    let store = &mut lanes[0];
    store.drain_standby();

    // Consume all units so a refill is needed, then delete one so UnitManager
    // discards it and rings the doorbell to wake the parked lane.
    let data = pattern(0x7A, unit_bytes as usize);
    let mut created: Vec<ChunkId> = Vec::new();
    for cid in 1u128..=4 {
        match store.put_whole_in_pool(0, 0, cid, &data) {
            Ok(()) => created.push(cid),
            Err(e)
                if e.raw_os_error() == Some(libc::ENOSPC)
                    || e.kind() == io::ErrorKind::WouldBlock =>
            {
                break;
            }
            Err(e) => panic!("unexpected put error: {e}"),
        }
    }
    assert!(!created.is_empty(), "expected at least one allocated chunk");
    store.delete_in_pool(0, 0, created[0]).expect("delete to trigger refill");
    store.sync().expect("sync delete");

    let ring = Arc::new(laneio::Ring::new(128, 256).expect("create ring"));
    let source = Arc::new(laneio::RingSource::new(
        Arc::clone(&ring),
        laneio::DOMAIN_DEVICE,
    ));
    store.attach_lane(source).expect("attach lane");

    let parked = store.prepare_park().expect("prepare_park");
    let woke_fast = if parked {
        let start = Instant::now();
        assert!(store.request_unit_refill(1), "request refill while parked");
        store.submit_pending_now();
        let _ = ring.submit();
        let _ = ring.wait(1, Duration::from_secs(5).as_micros() as u64);
        let elapsed = start.elapsed();
        let _ = ring.reap_and_park();
        let mut out = Vec::new();
        store.poll_op_completions_into(&mut out);
        store.finish_park();
        elapsed < Duration::from_millis(500)
    } else {
        // Grant was already queued before we parked; still verify finish_park is clean.
        store.finish_park();
        true
    };
    assert!(woke_fast, "parked lane must wake promptly via UnitDoorbell");
    assert!(store.standby_len() >= 1, "expected granted unit after wakeup");

    store.detach_lane().expect("detach lane");
    drop(lanes);
    mgr.shutdown();
}
