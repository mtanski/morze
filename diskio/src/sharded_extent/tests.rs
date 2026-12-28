//! Unit tests for `sharded_extent`.

use super::*;
use crate::extent_alloc::ExtentList;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

fn temp_path(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "sharded_extent_{tag}_{}_{id}.img",
        std::process::id()
    ))
}

fn test_fmt() -> ExtentFormatConfig {
    ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(8),
        alloc_unit_bytes: 8192,
        unit_count: 16,
        shard_meta_len: 1024 * 1024, // 1 MiB per shard
    }
}

#[test]
fn cross_k_restart_preserves_all_chunks_and_zero_leaks() {
    let path = temp_path("cross_k");
    let sb = format_extent_store(&path, &test_fmt()).expect("format");
    assert_eq!(sb.shard_count, 8);

    // Populate across K = 4 lanes (1 chunk per shard, each 8192 bytes).
    let mut expected: Vec<(u16, ChunkId, Vec<u8>)> = Vec::new();
    {
        let (mgr, mut lanes) = open_lanes(&path, 4).expect("open K=4");
        for s in 0..8u16 {
            let lane = (s as usize) % 4;
            let cid = 1000 + s as ChunkId;
            let data = vec![(0x10 + s) as u8; 8192];
            lanes[lane].create(s, cid).expect("create");
            lanes[lane].append(s, cid, 0, &data).expect("append");
            lanes[lane].seal(s, cid).expect("seal");
            expected.push((s, cid, data));
        }
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen with K = 1 lane and verify byte-for-byte.
    {
        let (mgr, lanes) = open_lanes(&path, 1).expect("open K=1");
        assert_eq!(lanes[0].shard_ids().len(), 8);
        for (s, cid, data) in &expected {
            let got = lanes[0].read_range(*s, *cid, 0, data.len()).expect("read");
            assert_eq!(&got, data);
        }
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen with K = 8 lanes and verify byte-for-byte.
    {
        let (mgr, lanes) = open_lanes(&path, 8).expect("open K=8");
        for (s, cid, data) in &expected {
            let lane = (*s as usize) % 8;
            let got = lanes[lane]
                .read_range(*s, *cid, 0, data.len())
                .expect("read");
            assert_eq!(&got, data);
        }
        drop(lanes);
        mgr.shutdown();
    }

    let report = fsck_extent_store(&path).expect("fsck");
    assert_eq!(report.chunk_count, 8);
    assert_eq!(report.used_units, 8);
    assert_eq!(report.free_units, 8);

    let _ = std::fs::remove_file(path);
}

#[test]
fn corrupt_shard_refuses_open_and_fsck() {
    let path = temp_path("corrupt_shard");
    let sb = format_extent_store(&path, &test_fmt()).expect("format");

    {
        let (mgr, mut lanes) = open_lanes(&path, 4).expect("open");
        lanes[3].create(3, 42).unwrap();
        lanes[3].append(3, 42, 0, &vec![0xABu8; 4096]).unwrap();
        drop(lanes);
        mgr.shutdown();
    }

    // Flip bytes inside BOTH Manifest A and Manifest B of shard 3.
    let shard3_base = sb.meta_offset + 3 * sb.shard_meta_len;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    for off in [MANIFEST_A_OFFSET, MANIFEST_B_OFFSET] {
        let mut buf = [0u8; 64];
        file.read_exact_at(&mut buf, shard3_base + off).unwrap();
        for b in &mut buf {
            *b ^= 0xFF;
        }
        file.write_all_at(&buf, shard3_base + off).unwrap();
    }
    file.sync_all().unwrap();
    drop(file);

    assert!(open_lanes(&path, 4).is_err(), "corrupt shard must refuse open");
    assert!(
        fsck_extent_store(&path).is_err(),
        "fsck must report corrupt shard"
    );

    let _ = std::fs::remove_file(path);
}

#[test]
fn metadata_headroom_floor_blocks_create_but_allows_delete() {
    let path = temp_path("headroom");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::CmrHdd,
        shard_count: Some(1),
        alloc_unit_bytes: 4096,
        unit_count: 8,
        shard_meta_len: 128 * 1024, // small region to hit >= 90% easily
    };
    let _sb = format_extent_store(&path, &cfg).expect("format");

    {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        lanes[0].create(0, 77).expect("create before full");
        lanes[0].append(0, 77, 0, &vec![0x5Au8; 4096]).expect("append");

        // Force shard 0's mdb allocated bytes to 91% of usable capacity.
        let usable = lanes[0].shard(0).unwrap().usable_cap;
        let over_90 = (usable * 91) / 100;
        lanes[0].shard_mut(0).unwrap().forced_used_bytes = Some(over_90);

        // Create and append must fail with StorageFull.
        let err = lanes[0].create(0, 78).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);
        let err = lanes[0].append(0, 77, 4096, &[0u8; 4]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);

        // Read, seal, and delete still succeed at >= 90%.
        assert_eq!(lanes[0].read_range(0, 77, 0, 4096).unwrap(), vec![0x5Au8; 4096]);
        lanes[0].seal(0, 77).expect("seal must succeed at >= 90%");
        lanes[0].delete(0, 77).expect("delete must succeed at >= 90%");

        drop(lanes);
        mgr.shutdown();
    }

    let _ = std::fs::remove_file(path);
}

#[test]
fn fsck_detects_duplicate_unit_id() {
    let path = temp_path("dup_unit");
    let sb = format_extent_store(&path, &test_fmt()).expect("format");

    // Write two shards directly referencing the same UnitId (0).
    let file = Arc::new(
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap(),
    );
    let meta = ChunkExtentMeta {
        len: 4096,
        sealed: true,
        crc: 0,
        extents: vec![0],
        block_extents: ExtentList::Empty,
    };
    for s in [0u16, 1u16] {
        let mut sh = ShardHandle::open_checked(Arc::clone(&file), &sb, s).unwrap();
        sh.mdb_put_in_pool(0, 10 + s as ChunkId, &meta).unwrap();
        sh.flush_wal_sync_for_test().unwrap();
        drop(sh);
    }
    drop(file);

    let err = fsck_extent_store(&path).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("duplicate UnitId 0"),
        "unexpected error: {err}"
    );

    let _ = std::fs::remove_file(path);
}

#[test]
fn read_fixed_copyout_valve_frees_slot_below_watermark() {
    let path = temp_path("copyout_valve");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 64 * 1024,
        unit_count: 4,
        shard_meta_len: 1024 * 1024,
    };
    let _ = format_extent_store(&path, &cfg).expect("format");
    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    let store = &mut lanes[0];

    let mut payload = vec![0x6Bu8; 64 * 1024];
    payload[0..4].copy_from_slice(b"VALV");
    payload[4096..4100].copy_from_slice(b"SUB1");
    store.create(0, 1).unwrap();
    store.append(0, 1, 0, &payload).unwrap();
    store.seal(0, 1).unwrap();

    let ring = Arc::new(laneio::Ring::new(128, 256).unwrap());
    let Some(pool) = ring.ensure_tiered_read_buf_pool(1) else {
        eprintln!("skipping read_fixed_copyout_valve test: register_buffers unavailable");
        drop(lanes);
        mgr.shutdown();
        let _ = std::fs::remove_file(path);
        return;
    };
    assert_eq!(pool.small_slots(), 64);
    assert_eq!(pool.large_slots(), 12);
    let source = Arc::new(laneio::RingSource::new(
        Arc::clone(&ring),
        laneio::DOMAIN_DEVICE,
    ));
    store.attach_lane(source).unwrap();

    let drive_one = |ring: &laneio::Ring| {
        for _ in 0..100_000 {
            let _ = ring.submit();
            let mut got = Vec::new();
            ring.with(|io| {
                for cqe in io.completion() {
                    got.push((cqe.user_data(), cqe.result()));
                }
            });
            let hit = got
                .iter()
                .any(|(ud, _)| laneio::domain_of(*ud) == laneio::DOMAIN_DEVICE);
            for (ud, res) in got {
                ring.park(ud, res);
            }
            if hit {
                return;
            }
            std::thread::yield_now();
        }
        panic!("device completion did not arrive");
    };

    let mut out = Vec::new();

    // Above watermark (small: 63 free >= 16): stays zero-copy and holds the slot.
    let tok0 = store.submit_read_range(0, 1, 0, 4096).unwrap().unwrap();
    store.submit_pending_now();
    drive_one(&ring);
    store.poll_read_completions_into(&mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0, tok0);
    let zc = out.pop().unwrap().1.unwrap();
    assert_eq!(&zc[..], &payload[..4096]);
    assert_eq!(store.read_fixed_copyout_ops(), 0);
    assert_eq!(pool.small_free_slots(), 63);
    drop(zc);
    assert_eq!(pool.small_free_slots(), 64);

    // Below watermark (small: hold 49 -> 15 free < 16): copies out and frees slot immediately.
    let held_small: Vec<_> = (0..49).map(|_| pool.try_acquire(4096).unwrap()).collect();
    assert_eq!(pool.small_free_slots(), 15);
    let tok1 = store.submit_read_range(0, 1, 4096, 4096).unwrap().unwrap();
    store.submit_pending_now();
    drive_one(&ring);
    store.poll_read_completions_into(&mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0, tok1);
    let copied_small = out.pop().unwrap().1.unwrap();
    assert_eq!(&copied_small[..], &payload[4096..8192]);
    assert_eq!(store.read_fixed_copyout_ops(), 1);
    assert_eq!(pool.small_free_slots(), 15);
    drop(copied_small);
    drop(held_small);
    assert_eq!(pool.small_free_slots(), 64);

    // Below watermark (large: hold 10 -> 2 free < 3): copies out and frees slot immediately.
    let held_large: Vec<_> = (0..10).map(|_| pool.try_acquire(64 * 1024).unwrap()).collect();
    assert_eq!(pool.large_free_slots(), 2);
    let tok2 = store.submit_read_range(0, 1, 0, 64 * 1024).unwrap().unwrap();
    store.submit_pending_now();
    drive_one(&ring);
    store.poll_read_completions_into(&mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0, tok2);
    let copied_large = out.pop().unwrap().1.unwrap();
    assert_eq!(&copied_large[..], &payload[..]);
    assert_eq!(store.read_fixed_copyout_ops(), 2);
    assert_eq!(pool.large_free_slots(), 2);
    drop(copied_large);
    drop(held_large);
    assert_eq!(pool.large_free_slots(), 12);

    store.detach_lane().unwrap();
    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn pool_chunks_persist_across_reopen_and_isolate_pools() {
    let path = temp_path("pool_chunks");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");

    // Create same chunk_id=42 across pools 0, 1, 2 with distinct payloads,
    // plus an extra chunk_id=100 in pool 1.
    let p0 = vec![0xA0u8; 4096];
    let p1_42 = vec![0xB1u8; 4096];
    let p1_100 = vec![0xB2u8; 4096];
    let p2 = vec![0xC2u8; 4096];

    {
        let (mgr, mut lanes) = open_lanes(&path, 2).expect("open K=2");
        let store = &mut lanes[0]; // owns shards 0, 2, 4, 6
        store.create_in_pool(0, 0, 42).unwrap();
        store.append_in_pool(0, 0, 42, 0, &p0).unwrap();
        store.seal_in_pool(0, 0, 42).unwrap();

        store.create_in_pool(0, 1, 42).unwrap();
        store.append_in_pool(0, 1, 42, 0, &p1_42).unwrap();
        store.seal_in_pool(0, 1, 42).unwrap();

        store.put_whole_in_pool(2, 1, 100, &p1_100).unwrap();

        store.create_in_pool(0, 2, 42).unwrap();
        store.append_in_pool(0, 2, 42, 0, &p2).unwrap();
        store.seal_in_pool(0, 2, 42).unwrap();

        // Pool isolation on read_range_in_pool.
        assert_eq!(store.read_range_in_pool(0, 0, 42, 0, p0.len()).unwrap(), p0);
        assert_eq!(
            store.read_range_in_pool(0, 1, 42, 0, p1_42.len()).unwrap(),
            p1_42
        );
        assert_eq!(
            store.read_range_in_pool(2, 1, 100, 0, p1_100.len()).unwrap(),
            p1_100
        );
        assert_eq!(store.read_range_in_pool(0, 2, 42, 0, p2.len()).unwrap(), p2);

        // list_pool_chunks across owned shards with cursor & limit.
        assert_eq!(store.list_pool_chunks(0, 0, 10), vec![42]);
        assert_eq!(store.list_pool_chunks(1, 0, 10), vec![42, 100]);
        assert_eq!(store.list_pool_chunks(1, 0, 1), vec![42]);
        assert_eq!(store.list_pool_chunks(1, 50, 10), vec![100]);
        assert_eq!(store.list_pool_chunks(2, 0, 10), vec![42]);
        assert_eq!(store.list_pool_chunks(3, 0, 10), Vec::<ChunkId>::new());
        assert_eq!(store.used_bytes(), 4 * 4096);
        assert_eq!(store.device_class().unwrap(), DeviceClass::Nvme);
        assert_eq!(store.superblock().shard_count, 8);

        // Delete in pool 1 must not affect pool 0 or pool 2.
        store.delete_in_pool(0, 1, 42).unwrap();
        assert!(store.read_range_in_pool(0, 1, 42, 0, 1).is_err());
        assert_eq!(store.read_range_in_pool(0, 0, 42, 0, p0.len()).unwrap(), p0);
        assert_eq!(store.read_range_in_pool(0, 2, 42, 0, p2.len()).unwrap(), p2);

        drop(lanes);
        mgr.shutdown();
    }

    // Reopen and verify persistence across K=1.
    {
        let (mgr, lanes) = open_lanes(&path, 1).expect("reopen K=1");
        let store = &lanes[0];
        assert_eq!(store.read_range_in_pool(0, 0, 42, 0, p0.len()).unwrap(), p0);
        assert!(store.read_range_in_pool(0, 1, 42, 0, 1).is_err());
        assert_eq!(
            store.read_range_in_pool(2, 1, 100, 0, p1_100.len()).unwrap(),
            p1_100
        );
        assert_eq!(store.read_range_in_pool(0, 2, 42, 0, p2.len()).unwrap(), p2);
        assert_eq!(store.list_pool_chunks(1, 0, 10), vec![100]);
        drop(lanes);
        mgr.shutdown();
    }

    let report = fsck_extent_store(&path).expect("fsck");
    assert_eq!(report.chunk_count, 3);
    assert_eq!(report.used_units, 3);
    assert_eq!(report.free_units, 13);

    let _ = std::fs::remove_file(path);
}

#[test]
fn flush_policies_and_group_commit_persist_across_reopen() {
    let path = temp_path("flush_policies");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");

    let cases = [
        (0u16, 101u128, FlushPolicy::Fsync, vec![0x11u8; 4096]),
        (1u16, 102u128, FlushPolicy::None, vec![0x22u8; 4096]),
        (2u16, 103u128, FlushPolicy::Delayed { max_ms: 50 }, vec![0x33u8; 4096]),
        (
            3u16,
            104u128,
            FlushPolicy::Durable { commit_ms: 20 },
            vec![0x44u8; 4096],
        ),
    ];

    {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        let store = &mut lanes[0];
        assert_eq!(store.flush_policy(), FlushPolicy::Fsync);

        for (shard, cid, policy, payload) in &cases {
            store.set_flush_policy(*policy);
            assert_eq!(store.flush_policy(), *policy);
            store.create(*shard, *cid).unwrap();
            store.append(*shard, *cid, 0, payload).unwrap();
            store.seal(*shard, *cid).unwrap();

            match policy {
                FlushPolicy::Fsync | FlushPolicy::None => {
                    assert!(!store.dirty, "dirty must be false for {policy:?}");
                }
                FlushPolicy::Delayed { .. } => {
                    assert!(store.dirty, "dirty must be true for Delayed");
                    store.maybe_group_commit().unwrap();
                    assert!(store.dirty, "Delayed does not auto-sync on maybe_group_commit");
                    store.sync().unwrap();
                    assert!(!store.dirty, "sync must clear dirty");
                }
                FlushPolicy::Durable { commit_ms } => {
                    assert!(store.dirty, "dirty must be true for Durable");
                    // Immediately calling maybe_group_commit before timer elapses stays dirty.
                    store.maybe_group_commit().unwrap();
                    if store.last_sync.elapsed() < std::time::Duration::from_millis(*commit_ms) {
                        assert!(store.dirty);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(*commit_ms + 10));
                    store.maybe_group_commit().unwrap();
                    assert!(!store.dirty, "maybe_group_commit must flush after commit_ms");
                }
            }
        }

        // Verify writes are readable immediately before reopen.
        for (shard, cid, _, payload) in &cases {
            assert_eq!(store.read_range(*shard, *cid, 0, payload.len()).unwrap(), *payload);
        }

        store.sync().unwrap();
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen and verify all chunks persisted across policies.
    {
        let (mgr, lanes) = open_lanes(&path, 1).expect("reopen");
        let store = &lanes[0];
        for (shard, cid, _, payload) in &cases {
            assert_eq!(store.read_range(*shard, *cid, 0, payload.len()).unwrap(), *payload);
        }
        drop(lanes);
        mgr.shutdown();
    }

    let report = fsck_extent_store(&path).expect("fsck");
    assert_eq!(report.chunk_count, 4);
    assert_eq!(report.used_units, 4);
    assert_eq!(report.free_units, 12);

    let _ = std::fs::remove_file(path);
}

#[test]
fn async_durable_group_commit_defers_ack_until_fsync() {
    let path = temp_path("async_durable_gc");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");

    let p1 = vec![0x31u8; 4096];
    let p2 = vec![0x32u8; 4096];
    let p3 = vec![0x33u8; 4096];

    {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        let store = &mut lanes[0];
        store.set_flush_policy(FlushPolicy::Durable { commit_ms: 5000 });

        // Submit two whole-chunk puts across different shards (batched dirty_meta).
        let tok1 = match store.submit_put_whole_in_pool(0, 0, 1, &p1).unwrap() {
            ExtentSubmit::Pending(t) => t,
            other => panic!("expected Pending, got {other:?}"),
        };
        let tok2 = match store.submit_put_whole_in_pool(1, 0, 2, &p2).unwrap() {
            ExtentSubmit::Pending(t) => t,
            other => panic!("expected Pending, got {other:?}"),
        };
        store.flush_staging().unwrap();
        // P0-04: metadata WAL ops must not be staged until data write CQEs complete.
        assert!(!store.has_pending_wal_ops());

        let mut out = Vec::new();
        // Poll until both write CQEs complete; neither ACK may be released yet.
        for _ in 0..10_000 {
            store.poll_op_completions_into(&mut out);
            if store.awaiting_sync.len() == 2 {
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(store.awaiting_sync.len(), 2);
        assert!(store.has_pending_wal_ops());
        assert!(
            out.is_empty(),
            "Durable write ACKs must NOT fire before IORING_OP_FSYNC completes"
        );

        // Check flush_async timer does not fire yet.
        store.flush_async().unwrap();
        assert!(!store.sync_inflight);

        // Force commit via quiesce (flushes dirty_meta with Durability::None + 1 fsync).
        let mut drained = store.quiesce().unwrap();
        out.append(&mut drained);
        assert_eq!(out.len(), 2);
        let mut tokens: Vec<u64> = out
            .iter()
            .map(|c| match c {
                ExtentCompletion::Write { token, result } => {
                    assert_eq!(*result.as_ref().unwrap(), 4096);
                    *token
                }
                _ => panic!("expected Write completion"),
            })
            .collect();
        tokens.sort_unstable();
        let mut expected = vec![tok1, tok2];
        expected.sort_unstable();
        assert_eq!(tokens, expected);
        assert!(!store.has_pending_wal_ops());
        assert!(store.awaiting_sync.is_empty());

        // Under FlushPolicy::None, write CQE releases immediately without fsync and must
        // NOT reset `last_sync` (otherwise the 50 ms dirty_meta timer starves).
        store.set_flush_policy(FlushPolicy::None);
        store.last_sync = std::time::Instant::now() - std::time::Duration::from_millis(60);
        let tok3 = match store.submit_put_whole_in_pool(2, 1, 3, &p3).unwrap() {
            ExtentSubmit::Pending(t) => t,
            other => panic!("expected Pending, got {other:?}"),
        };
        store.flush_staging().unwrap();
        out.clear();
        for _ in 0..10_000 {
            store.poll_op_completions_into(&mut out);
            if !out.is_empty() {
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(out.len(), 1);
        match &out[0] {
            ExtentCompletion::Write { token, result } => {
                assert_eq!(*token, tok3);
                assert_eq!(*result.as_ref().unwrap(), 4096);
            }
            _ => panic!("expected Write completion"),
        }
        store.flush_async().unwrap();
        assert!(!store.has_pending_wal_ops());

        // Async read in pool 1 returns exact bytes.
        let rtok = store
            .submit_read_range_in_pool(2, 1, 3, 0, p3.len())
            .unwrap()
            .unwrap();
        out.clear();
        for _ in 0..10_000 {
            store.poll_op_completions_into(&mut out);
            if !out.is_empty() {
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(out.len(), 1);
        match &out[0] {
            ExtentCompletion::Read { token, result } => {
                assert_eq!(*token, rtok);
                assert_eq!(result.as_ref().unwrap().as_ref(), p3.as_slice());
            }
            _ => panic!("expected Read completion"),
        }

        store.sync().unwrap();
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen and verify all three chunks persisted via batched dirty_meta.
    {
        let (mgr, lanes) = open_lanes(&path, 1).expect("reopen");
        let store = &lanes[0];
        assert_eq!(store.read_range_in_pool(0, 0, 1, 0, p1.len()).unwrap(), p1);
        assert_eq!(store.read_range_in_pool(1, 0, 2, 0, p2.len()).unwrap(), p2);
        assert_eq!(store.read_range_in_pool(2, 1, 3, 0, p3.len()).unwrap(), p3);
        drop(lanes);
        mgr.shutdown();
    }

    let _ = std::fs::remove_file(path);
}

#[test]
fn async_sub_4k_append_uses_tail_cache_and_evicts_on_seal() {
    let path = temp_path("async_tail_cache");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");

    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    let store = &mut lanes[0];
    store.set_flush_policy(FlushPolicy::Durable { commit_ms: 0 });
    store.create_in_pool(0, 0, 99).unwrap();

    let part1 = vec![0xA1u8; 500];
    let part2 = vec![0xB2u8; 700];
    let part3 = vec![0xC3u8; 3200]; // crosses 4 KiB boundary into second block

    let s1 = store.submit_append_in_pool(0, 0, 99, 0, &part1).unwrap();
    assert!(matches!(s1, ExtentSubmit::Pending(_)));
    assert!(store.tail_cache.contains_key(&(0, 0, 99)));
    assert_eq!(store.tail_cache.get(&(0, 0, 99)).unwrap().valid_len, 500);

    // Second sub-4 KiB append hits tail_cache (zero reads issued).
    let reads_before = store.dev.io_counters().dev_reads;
    let s2 = store.submit_append_in_pool(0, 0, 99, 500, &part2).unwrap();
    assert!(matches!(s2, ExtentSubmit::Pending(_)));
    assert_eq!(store.dev.io_counters().dev_reads, reads_before);
    assert_eq!(store.tail_cache.get(&(0, 0, 99)).unwrap().valid_len, 1200);

    // Third append crosses 4096 boundary without any pread RMW.
    let s3 = store.submit_append_in_pool(0, 0, 99, 1200, &part3).unwrap();
    assert!(matches!(s3, ExtentSubmit::Pending(_)));
    assert_eq!(store.dev.io_counters().dev_reads, reads_before);
    assert_eq!(store.tail_cache.get(&(0, 0, 99)).unwrap().valid_len, 304);

    // Seal evicts tail_cache and parks a durable token.
    let seal_sub = store.submit_seal_in_pool(0, 0, 99).unwrap();
    assert!(matches!(seal_sub, ExtentSubmit::Pending(_)));
    assert!(!store.tail_cache.contains_key(&(0, 0, 99)));

    let _ = store.quiesce().unwrap();
    store.sync().unwrap();

    let mut expected = Vec::new();
    expected.extend_from_slice(&part1);
    expected.extend_from_slice(&part2);
    expected.extend_from_slice(&part3);
    let got = store.read_range_in_pool(0, 0, 99, 0, expected.len()).unwrap();
    assert_eq!(got, expected);

    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn tail_cache_is_bounded_and_evicts_fifo() {
    let path = temp_path("tail_cache_bounded");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");

    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    let store = &mut lanes[0];

    let total = TAIL_CACHE_CAP + 128;
    for i in 0..total {
        store.tail_cache_insert(
            (0, 0, i as ChunkId),
            TailBlock {
                aligned_dev_off: (i as u64) * ALIGN,
                valid_len: 123,
                data: [0u8; ALIGN as usize],
                slot: 0,
                referenced: false,
            },
        );
    }

    assert_eq!(store.tail_cache.len(), TAIL_CACHE_CAP);
    // Oldest 128 entries were evicted FIFO.
    assert!(!store.tail_cache.contains_key(&(0, 0, 0)));
    assert!(!store.tail_cache.contains_key(&(0, 0, 127)));
    assert!(store.tail_cache.contains_key(&(0, 0, 128)));
    assert!(store.tail_cache.contains_key(&(0, 0, (total - 1) as ChunkId)));

    // Remove and re-insert must not exceed cap or leave unbounded slot storage.
    for i in 128..(128 + TAIL_CACHE_CAP) {
        store.tail_cache_remove(&(0, 0, i as ChunkId));
        store.tail_cache_insert(
            (0, 0, (total + i) as ChunkId),
            TailBlock {
                aligned_dev_off: 0,
                valid_len: 64,
                data: [0u8; ALIGN as usize],
                slot: 0,
                referenced: false,
            },
        );
    }
    assert_eq!(store.tail_cache.len(), TAIL_CACHE_CAP);
    assert!(store.tail_cache_slots.len() <= TAIL_CACHE_CAP);

    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn tail_cache_clock_preserves_referenced_hot_block() {
    let path = temp_path("tail_cache_clock");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");

    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    let store = &mut lanes[0];

    // Fill the cache to capacity.
    for i in 0..TAIL_CACHE_CAP {
        store.tail_cache_insert(
            (0, 0, i as ChunkId),
            TailBlock {
                aligned_dev_off: (i as u64) * ALIGN,
                valid_len: 128,
                data: [0u8; ALIGN as usize],
                slot: 0,
                referenced: false,
            },
        );
    }
    assert_eq!(store.tail_cache.len(), TAIL_CACHE_CAP);

    // Touch chunk 0 (oldest slot, right at the clock hand) so it gets a second chance.
    let hot_key = (0, 0, 0 as ChunkId);
    assert!(store.tail_cache_get(&hot_key).is_some());

    // Push TAIL_CACHE_CAP - 1 cold entries: clock clears hot_key's ref bit and
    // evicts the unreferenced slots 1..TAIL_CACHE_CAP instead of hot_key.
    for i in 0..(TAIL_CACHE_CAP - 1) {
        let cold_id = (TAIL_CACHE_CAP + i) as ChunkId;
        store.tail_cache_insert(
            (0, 0, cold_id),
            TailBlock {
                aligned_dev_off: (cold_id as u64) * ALIGN,
                valid_len: 64,
                data: [0u8; ALIGN as usize],
                slot: 0,
                referenced: false,
            },
        );
    }
    assert_eq!(store.tail_cache.len(), TAIL_CACHE_CAP);
    assert!(
        store.tail_cache.contains_key(&hot_key),
        "referenced hot tail block must survive cold wave"
    );
    assert!(!store.tail_cache.contains_key(&(0, 0, 1 as ChunkId)));

    // One more cold insert without re-referencing hot_key now evicts it.
    let extra_id = (TAIL_CACHE_CAP * 2) as ChunkId;
    store.tail_cache_insert(
        (0, 0, extra_id),
        TailBlock {
            aligned_dev_off: (extra_id as u64) * ALIGN,
            valid_len: 64,
            data: [0u8; ALIGN as usize],
            slot: 0,
            referenced: false,
        },
    );
    assert!(!store.tail_cache.contains_key(&hot_key));
    assert_eq!(store.tail_cache.len(), TAIL_CACHE_CAP);

    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn async_write_cqe_error_rolls_back_index_and_frees_owned_extents() {
    let path = temp_path("write_cqe_rollback");
    let fmt = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(8),
        alloc_unit_bytes: 8192,
        unit_count: 64,
        shard_meta_len: 1024 * 1024,
    };
    let _sb = format_extent_store(&path, &fmt).expect("format");
    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    let store = &mut lanes[0];
    store.set_flush_policy(FlushPolicy::None);

    // Large write (> 64 KiB) bypasses staging so it uses `submit_write_segments`
    // and attaches `owned_units` / `owned_blocks` directly to `PendingWrite`.
    let large_a = vec![0xA1u8; 128 * 1024];
    let large_b = vec![0xB2u8; 128 * 1024];

    let poll_one = |store: &mut LaneExtentStore| -> ExtentCompletion {
        let mut out = Vec::new();
        for _ in 0..10_000 {
            store.poll_op_completions_into(&mut out);
            if !out.is_empty() {
                return out.remove(0);
            }
            std::thread::yield_now();
        }
        panic!("timed out waiting for ExtentCompletion");
    };

    // 1. New key with submit_put_whole_in_pool: CQE error removes key from index.
    let new_key = (0u16, 0u32, 42u128);
    let tok_new = match store.submit_put_whole_in_pool(0, 0, 42, &large_a).unwrap() {
        ExtentSubmit::Pending(t) => t,
        other => panic!("expected Pending, got {other:?}"),
    };
    assert!(store.index.contains_key(&new_key));
    let units_before = store.unit_cache.standby_len();
    store
        .inflight_writes
        .get_mut(&tok_new)
        .unwrap()
        .first_err = Some(io::Error::from_raw_os_error(libc::EIO));
    match poll_one(store) {
        ExtentCompletion::Write { token, result } => {
            assert_eq!(token, tok_new);
            assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EIO));
        }
        _ => panic!("expected Write completion"),
    }
    assert!(!store.index.contains_key(&new_key));
    assert_eq!(store.unit_cache.standby_len(), units_before);

    // 2. Overwrite key with submit_put_whole_in_pool: CQE error restores previous meta.
    let ow_key = (0u16, 0u32, 99u128);
    let orig_data = vec![0x11u8; 128 * 1024];
    match store.submit_put_whole_in_pool(0, 0, 99, &orig_data).unwrap() {
        ExtentSubmit::Pending(_) => {}
        other => panic!("expected Pending, got {other:?}"),
    }
    match poll_one(store) {
        ExtentCompletion::Write { result, .. } => assert_eq!(result.unwrap(), orig_data.len() as u64),
        _ => panic!("expected Write completion"),
    }
    let orig_meta = store.index.get(&ow_key).cloned().expect("orig meta present");
    let tok_ow = match store.submit_put_whole_in_pool(0, 0, 99, &large_b).unwrap() {
        ExtentSubmit::Pending(t) => t,
        other => panic!("expected Pending, got {other:?}"),
    };
    assert_ne!(store.index.get(&ow_key).unwrap().crc, orig_meta.crc);
    store.inflight_writes.get_mut(&tok_ow).unwrap().first_err =
        Some(io::Error::from_raw_os_error(libc::EIO));
    match poll_one(store) {
        ExtentCompletion::Write { token, result } => {
            assert_eq!(token, tok_ow);
            assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EIO));
        }
        _ => panic!("expected Write completion"),
    }
    assert_eq!(store.index.get(&ow_key).unwrap(), &orig_meta);
    assert_eq!(store.read_range(0, 99, 0, orig_data.len()).unwrap(), orig_data);

    // 3. Gather new key: CQE error removes key and frees block_extents cleanly.
    let gather_key = (0u16, 0u32, 123u128);
    let segs = [
        bytes::Bytes::from(vec![0xC3u8; 64 * 1024]),
        bytes::Bytes::from(vec![0xD4u8; 64 * 1024]),
    ];
    let tok_g = match store.submit_put_gather_in_pool(0, 0, 123, &segs).unwrap() {
        ExtentSubmit::Pending(t) => t,
        other => panic!("expected Pending, got {other:?}"),
    };
    assert!(store.index.contains_key(&gather_key));
    store.inflight_writes.get_mut(&tok_g).unwrap().first_err =
        Some(io::Error::from_raw_os_error(libc::EIO));
    match poll_one(store) {
        ExtentCompletion::Write { token, result } => {
            assert_eq!(token, tok_g);
            assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EIO));
        }
        _ => panic!("expected Write completion"),
    }
    assert!(!store.index.contains_key(&gather_key));

    // Re-quiesce and shut down cleanly (verifies no double-free / dangling blocks).
    store.quiesce().unwrap();
    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn staging_buf_bytes_validation_and_clamping() {
    let path = temp_path("staging_buf_bytes");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");
    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open K=1");
    let store = &mut lanes[0];
    let unit_bytes = store.superblock().alloc_unit_bytes as usize;

    assert_eq!(
        store.staging_buf_bytes(),
        DEFAULT_STAGING_BUF_BYTES
            .min(unit_bytes)
            .max(PACKED_THRESHOLD_BYTES)
    );
    assert_eq!(
        store.set_staging_buf_bytes(4096).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        store.set_staging_buf_bytes(65536).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        store.set_staging_buf_bytes(128 * 1024 + 1).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    if unit_bytes >= PACKED_THRESHOLD_BYTES {
        assert_eq!(
            store.set_staging_buf_bytes(unit_bytes + 65536).unwrap(),
            unit_bytes
        );
    } else {
        assert_eq!(store.set_staging_buf_bytes(256 * 1024).unwrap(), 256 * 1024);
    }
    assert_eq!(store.set_staging_buf_bytes(256 * 1024).unwrap(), 256 * 1024);

    let payload = vec![0x5Au8; 4096];
    store.put_whole_in_pool(0, 0, 7, &payload).unwrap();
    assert_eq!(
        store.read_range_in_pool(0, 0, 7, 0, payload.len()).unwrap(),
        payload
    );

    store.quiesce().unwrap();
    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn recovered_entries_cleared_after_open_lanes() {
    let path = temp_path("recovered_entries_cleared");
    let _sb = format_extent_store(&path, &test_fmt()).expect("format");

    {
        let (mgr, mut lanes) = open_lanes(&path, 2).expect("open K=2");
        for s in 0..8u16 {
            let lane = (s as usize) % 2;
            lanes[lane]
                .put_whole_in_pool(s, 0, 2000 + s as ChunkId, &vec![0x3Cu8; 4096])
                .unwrap();
        }
        for l in &mut lanes {
            l.sync().unwrap();
        }
        drop(lanes);
        mgr.shutdown();
    }

    let (mgr, lanes) = open_lanes(&path, 2).expect("reopen K=2");
    for lane in &lanes {
        for sh in lane.shards.iter().flatten() {
            assert!(
                sh.recovered_entries.is_empty(),
                "shard {} recovered_entries must be empty after open_lanes",
                sh.shard_id
            );
            assert_eq!(
                sh.recovered_entries.capacity(),
                0,
                "shard {} recovered_entries capacity must be shrunk to 0",
                sh.shard_id
            );
        }
    }
    assert_eq!(lanes[0].read_range_in_pool(0, 0, 2000, 0, 4096).unwrap(), vec![0x3Cu8; 4096]);
    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn packed_zone_preserved_on_reopen_with_gc_and_no_overwrite() {
    use crate::extent_alloc::{ZoneKind, EXTENT_BLOCK_SIZE};

    let path = temp_path("packed_reopen_gc");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 256 * 1024, // 64 x 4 KiB blocks
        unit_count: 8,
        shard_meta_len: 4 * 1024 * 1024,
    };
    format_extent_store(&path, &cfg).expect("format");

    let chunk_bytes = 16 * 1024usize; // 4 x 4 KiB blocks each (packed)
    let chunk_blocks = (chunk_bytes as u64 / EXTENT_BLOCK_SIZE) as u32;
    let chunk_count = 6u128; // 24 blocks total in one packed zone

    let submit_packed = |store: &mut LaneExtentStore, cids_and_data: &[(ChunkId, Vec<u8>)]| {
        for (cid, data) in cids_and_data {
            match store.submit_put_whole_in_pool(0, 0, *cid, data).unwrap() {
                ExtentSubmit::Pending(_) | ExtentSubmit::Done(Ok(_)) => {}
                ExtentSubmit::Done(Err(e)) => panic!("packed put failed: {e}"),
            }
        }
        store.flush_staging().unwrap();
        let _ = store.quiesce().unwrap();
        store.sync().unwrap();
    };

    let packed_uid = {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        lanes[0].drain_standby();
        let batch: Vec<_> = (0..chunk_count)
            .map(|i| (100 + i, vec![(i + 1) as u8; chunk_bytes]))
            .collect();
        submit_packed(&mut lanes[0], &batch);
        let meta = lanes[0].index.get(&(0, 0, 100)).unwrap();
        let uid = lanes[0]
            .zone_alloc
            .unit_of_block(meta.block_extents.as_slice()[0].offset_blocks);
        let z = lanes[0].zone_alloc.zone_state(uid).unwrap();
        assert_eq!(z.kind, ZoneKind::Packed);
        assert!(z.bitmap.is_none());
        drop(lanes);
        mgr.shutdown();
        uid
    };

    // Reopen and verify the zone remains ZoneKind::Packed with zero FreeExtent bitmap.
    let (mgr, mut lanes) = open_lanes(&path, 1).expect("reopen");
    lanes[0].drain_standby();
    {
        let z = lanes[0]
            .zone_alloc
            .zone_state(packed_uid)
            .expect("packed zone must exist after reopen");
        assert_eq!(
            z.kind,
            ZoneKind::Packed,
            "recovered packed zone must remain ZoneKind::Packed"
        );
        assert!(
            z.bitmap.is_none(),
            "recovered packed zone must not allocate a FreeExtent bitmap"
        );
        assert!(z.sealed, "recovered packed zone should be sealed for GC");
        assert_eq!(z.cursor_blocks, chunk_blocks * chunk_count as u32);
        assert_eq!(z.live_blocks, chunk_blocks * chunk_count as u32);
    }

    // All reads succeed after reopen.
    for i in 0..chunk_count {
        let got = lanes[0]
            .read_range_in_pool(0, 0, 100 + i, 0, chunk_bytes)
            .unwrap();
        assert_eq!(got, vec![(i + 1) as u8; chunk_bytes]);
    }

    // Delete 4 of 6 chunks -> live_blocks drops to 8/64 = 12.5% (< 50%).
    for i in 0..4u128 {
        lanes[0].delete_in_pool(0, 0, 100 + i).unwrap();
    }
    lanes[0].sync().unwrap();
    {
        let z = lanes[0].zone_alloc.zone_state(packed_uid).unwrap();
        assert_eq!(z.live_blocks, chunk_blocks * 2);
        assert_eq!(
            lanes[0].zone_alloc.gc_candidate(0, 50),
            Some(packed_uid),
            "gc_candidate must immediately select the recovered packed zone"
        );
    }

    // New packed writes after reopen must not overwrite the remaining live chunks.
    let new_batch: Vec<_> = (0..4u128)
        .map(|i| (200 + i, vec![(0xA0 + i) as u8; chunk_bytes]))
        .collect();
    submit_packed(&mut lanes[0], &new_batch);
    for i in 4..chunk_count {
        let got = lanes[0]
            .read_range_in_pool(0, 0, 100 + i, 0, chunk_bytes)
            .unwrap();
        assert_eq!(got, vec![(i + 1) as u8; chunk_bytes]);
    }
    for i in 0..4u128 {
        let got = lanes[0]
            .read_range_in_pool(0, 0, 200 + i, 0, chunk_bytes)
            .unwrap();
        assert_eq!(got, vec![(0xA0 + i) as u8; chunk_bytes]);
    }

    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn mdb_bounded_cache_evicts_and_faults_back_on_put_delete_reopen() {
    let path = temp_path("mdb_bounded_cache");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 256 * 1024,
        unit_count: 32,
        shard_meta_len: 8 * 1024 * 1024,
    };
    format_extent_store(&path, &cfg).expect("format");

    let chunk_count = 400u128;
    let payload = vec![0x5Au8; 4096];

    let drain_store = |store: &mut LaneExtentStore| {
        let _ = store.flush_staging();
        let _ = store.quiesce().unwrap();
    };

    {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        lanes[0].set_mdb_max_cached_pages(16);
        assert_eq!(lanes[0].mdb_max_cached_pages(0), Some(16));
        lanes[0].drain_standby();

        for i in 0..chunk_count {
            match lanes[0]
                .submit_put_whole_in_pool(0, 0, 1000 + i, &payload)
                .unwrap()
            {
                ExtentSubmit::Pending(_) | ExtentSubmit::Done(Ok(_)) => {}
                ExtentSubmit::Done(Err(e)) => panic!("put failed: {e}"),
            }
            if i % 32 == 31 {
                drain_store(&mut lanes[0]);
                lanes[0].sync().unwrap();
            }
        }
        drain_store(&mut lanes[0]);
        lanes[0].sync().unwrap();
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen, cap cache at 8 pages, delete half, overwrite a quarter, reopen again.
    {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("reopen");
        lanes[0].set_mdb_max_cached_pages(8);
        lanes[0].drain_standby();

        for i in 0..chunk_count {
            if i % 2 == 0 {
                lanes[0].delete_in_pool(0, 0, 1000 + i).unwrap();
            } else if i % 4 == 1 {
                let updated = vec![0xC3u8; 4096];
                match lanes[0]
                    .submit_put_whole_in_pool(0, 0, 1000 + i, &updated)
                    .unwrap()
                {
                    ExtentSubmit::Pending(_) | ExtentSubmit::Done(Ok(_)) => {}
                    ExtentSubmit::Done(Err(e)) => panic!("overwrite failed: {e}"),
                }
            }
            if i % 32 == 31 {
                drain_store(&mut lanes[0]);
                lanes[0].sync().unwrap();
            }
        }
        drain_store(&mut lanes[0]);
        lanes[0].sync().unwrap();
        drop(lanes);
        mgr.shutdown();
    }

    let (mgr, lanes) = open_lanes(&path, 1).expect("reopen-final");
    for i in 0..chunk_count {
        let got = lanes[0].read_range_in_pool(0, 0, 1000 + i, 0, 4096);
        if i % 2 == 0 {
            assert!(got.is_err());
        } else if i % 4 == 1 {
            assert_eq!(got.unwrap(), vec![0xC3u8; 4096]);
        } else {
            assert_eq!(got.unwrap(), payload);
        }
    }
    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn list_pool_chunks_numeric_order_pagination_delete_and_reopen() {
    let path = temp_path("list_pool_chunks_btreeset");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(2),
        alloc_unit_bytes: 256 * 1024,
        unit_count: 16,
        shard_meta_len: 256 * 1024,
    };
    format_extent_store(&path, &cfg).expect("format");

    {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        lanes[0].drain_standby();

        // Insert out-of-order across 256-carry boundaries in pool 7 across both shards,
        // plus an unrelated pool 9 entry to verify pool isolation.
        lanes[0].put_whole_in_pool(1, 7, 512, b"five-twelve").unwrap();
        lanes[0].put_whole_in_pool(0, 7, 1, b"one").unwrap();
        lanes[0].put_whole_in_pool(1, 7, 256, b"two-fifty-six").unwrap();
        lanes[0].put_whole_in_pool(0, 9, 2, b"other-pool").unwrap();

        // Numeric ordering across 256-carry boundaries.
        assert_eq!(lanes[0].list_pool_chunks(7, 0, 10), vec![1, 256, 512]);
        assert_eq!(lanes[0].list_pool_chunks(9, 0, 10), vec![2]);

        // Cursor pagination.
        let p1 = lanes[0].list_pool_chunks(7, 0, 1);
        assert_eq!(p1, vec![1]);
        let p2 = lanes[0].list_pool_chunks(7, p1[0] + 1, 1);
        assert_eq!(p2, vec![256]);
        let p3 = lanes[0].list_pool_chunks(7, p2[0] + 1, 2);
        assert_eq!(p3, vec![512]);
        let p4 = lanes[0].list_pool_chunks(7, p3[0] + 1, 2);
        assert!(p4.is_empty());

        // Delete middle element and verify immediate removal from pool_keys.
        lanes[0].delete_in_pool(1, 7, 256).unwrap();
        assert_eq!(lanes[0].list_pool_chunks(7, 0, 10), vec![1, 512]);

        lanes[0].sync().unwrap();
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen and verify pool_keys was rebuilt accurately from recovery.
    let (mgr, lanes) = open_lanes(&path, 1).expect("reopen");
    assert_eq!(lanes[0].list_pool_chunks(7, 0, 10), vec![1, 512]);
    assert_eq!(lanes[0].list_pool_chunks(9, 0, 10), vec![2]);
    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn delayed_policy_continuous_writes_trigger_cow_without_would_block() {
    let path = temp_path("delayed_cow_no_wouldblock");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 256 * 1024,
        unit_count: 32,
        // wal_len = 64 KiB, so wal_len / 2 = 32 KiB (8 WAL frames trigger CoW).
        shard_meta_len: 256 * 1024,
    };
    format_extent_store(&path, &cfg).expect("format");

    let chunk_count = 80u128;
    let payload = vec![0x3Cu8; 4096];

    {
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        let store = &mut lanes[0];
        store.set_flush_policy(FlushPolicy::Delayed { max_ms: 50 });
        store.drain_standby();

        let mut completions = Vec::new();
        let mut saw_cow_checkpoint = false;

        for cid in 1..=chunk_count {
            match store
                .submit_put_whole_in_pool(0, 0, cid, &payload)
                .expect("submit_put_whole_in_pool must succeed")
            {
                ExtentSubmit::Pending(_) | ExtentSubmit::Done(Ok(_)) => {}
                ExtentSubmit::Done(Err(e)) => panic!("put {cid} failed: {e}"),
            }
            store.flush_staging().expect("flush_staging must succeed");
            store.submit_pending_now();

            // Drive completions and flush_async continuously while WAL writes are active.
            for _ in 0..8 {
                completions.clear();
                store.poll_op_completions_into(&mut completions);
                for c in completions.drain(..) {
                    if let ExtentCompletion::Write { result, .. } = c {
                        result.expect("write completion must succeed");
                    }
                }
                if let Err(e) = store.flush_async() {
                    panic!(
                        "flush_async under Delayed policy returned unexpected error at cid={cid}: {e} (kind={:?})",
                        e.kind()
                    );
                }
                store.submit_pending_now();
                if let Some(err) = store.take_last_cow_err() {
                    panic!("async CoW flush failed at cid={cid}: {err}");
                }
                if store.shard_meta_used_bytes(0).unwrap() > 0 {
                    saw_cow_checkpoint = true;
                }
                std::thread::yield_now();
            }
        }

        let drained = store.quiesce().expect("quiesce must succeed");
        for c in drained {
            if let ExtentCompletion::Write { result, .. } = c {
                result.expect("quiesced write completion must succeed");
            }
        }
        assert!(
            store.take_last_cow_err().is_none(),
            "CoW must complete with zero errors"
        );
        if store.shard_meta_used_bytes(0).unwrap() > 0 {
            saw_cow_checkpoint = true;
        }
        assert!(
            saw_cow_checkpoint,
            "continuous writes past wal_len / 2 must trigger a CoW B+tree checkpoint"
        );

        store.sync().expect("sync must succeed");
        drop(lanes);
        mgr.shutdown();
    }

    // Reopen and verify all chunks are intact after CoW checkpoints.
    let (mgr, lanes) = open_lanes(&path, 1).expect("reopen");
    for cid in 1..=chunk_count {
        let got = lanes[0]
            .read_range_in_pool(0, 0, cid, 0, payload.len())
            .expect("read after reopen");
        assert_eq!(got, payload);
    }
    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn alloc_chunks_bulk_success_and_atomic_rollback_on_enospc() {
    let path = temp_path("alloc_chunks_bulk_enospc");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 256 * 1024,
        // Total capacity: 4 units = 1 MiB.
        unit_count: 4,
        shard_meta_len: 256 * 1024,
    };
    format_extent_store(&path, &cfg).expect("format");

    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    lanes[0].drain_standby();

    // Mixed zero, small (packed), and large (free-extent) batch that fits.
    let batch = lanes[0]
        .alloc_chunks_bulk(0, &[0, 4096, 8192, 256 * 1024])
        .expect("bulk alloc fitting in 4 units must succeed");
    assert_eq!(batch.len(), 4);
    assert!(batch[0].is_empty());
    assert!(!batch[1].is_empty());
    assert!(!batch[2].is_empty());
    assert!(!batch[3].is_empty());
    lanes[0].free_extents_bulk(batch);

    // Oversized batch must fail with ENOSPC and roll back every previously
    // allocated extent so no units are leaked.
    let err = lanes[0]
        .alloc_chunks_bulk(
            0,
            &[256 * 1024, 256 * 1024, 256 * 1024, 256 * 1024, 256 * 1024],
        )
        .expect_err("oversized bulk alloc must fail with ENOSPC");
    assert_eq!(err.raw_os_error(), Some(libc::ENOSPC));

    // Allow background UnitManager to recycle released units, then verify all 4 are free.
    let mut retry_ok = false;
    for _ in 0..50 {
        lanes[0].drain_standby();
        if let Ok(retry) = lanes[0].alloc_chunks_bulk(
            0,
            &[256 * 1024, 256 * 1024, 256 * 1024, 256 * 1024],
        ) {
            assert_eq!(retry.len(), 4);
            lanes[0].free_extents_bulk(retry);
            retry_ok = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(retry_ok, "all 4 units must be free after atomic rollback");

    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn durable_put_waits_for_wal_sync_before_ack_when_wal_full() {
    let path = temp_path("durable_wal_full_gate");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 8192,
        unit_count: 16,
        shard_meta_len: 1024 * 1024,
    };
    format_extent_store(&path, &cfg).expect("format");

    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    lanes[0].set_flush_policy(FlushPolicy::Durable { commit_ms: 0 });
    lanes[0].drain_standby();

    let mut out = Vec::new();
    lanes[0].shards[0].as_mut().unwrap().wal_dirty = true;
    lanes[0].dirty = true;
    lanes[0].wal_batch = Some(WalBatchInflight {
        batch_id: 1,
        remaining_writes: 0,
        covered_ops: vec![AwaitingSyncOp {
            token: 77,
            new_len: 256,
        }],
        covered_bytes: 256,
        covered_retired: RetiredExtents::default(),
        shard_seqs: Vec::new(),
        need_post_sync: false,
        used_dsync: true,
        has_deferred_wal: true,
        failed_dsync_writes: Vec::new(),
        first_err: None,
    });
    lanes[0].on_wal_batch_drained(&mut out);
    assert!(
        out.is_empty(),
        "durable PUT must NOT ACK while a shard's WAL delta is deferred"
    );
    assert_eq!(lanes[0].awaiting_sync.len(), 1);
    assert_eq!(lanes[0].awaiting_sync[0].token, 77);
    assert!(lanes[0].dirty);

    // Once the deferred WAL delta finishes without `has_deferred_wal`, ACK emits.
    lanes[0].shards[0].as_mut().unwrap().wal_dirty = false;
    lanes[0].wal_batch = Some(WalBatchInflight {
        batch_id: 2,
        remaining_writes: 0,
        covered_ops: std::mem::take(&mut lanes[0].awaiting_sync),
        covered_bytes: 256,
        covered_retired: RetiredExtents::default(),
        shard_seqs: Vec::new(),
        need_post_sync: false,
        used_dsync: true,
        has_deferred_wal: false,
        failed_dsync_writes: Vec::new(),
        first_err: None,
    });
    lanes[0].on_wal_batch_drained(&mut out);
    assert_eq!(out.len(), 1);
    match &out[0] {
        ExtentCompletion::Write { token, result } => {
            assert_eq!(*token, 77);
            assert_eq!(*result.as_ref().unwrap(), 256);
        }
        ExtentCompletion::Read { .. } => panic!("expected Write completion, got Read"),
    }

    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}

#[test]
fn failed_deferred_wal_apply_frees_newly_allocated_extents() {
    let path = temp_path("deferred_wal_apply_leak");
    let cfg = ExtentFormatConfig {
        device_class: DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 256 * 1024,
        // Total capacity: 4 units = 1 MiB.
        unit_count: 4,
        shard_meta_len: 256 * 1024,
    };
    format_extent_store(&path, &cfg).expect("format");

    let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
    lanes[0].set_flush_policy(FlushPolicy::Durable { commit_ms: 0 });
    lanes[0].drain_standby();

    let blocks = lanes[0]
        .alloc_chunks_bulk(0, &[256 * 1024])
        .expect("alloc chunk")
        .pop()
        .unwrap();
    let op_tok = 9001u64;
    let meta = ChunkExtentMeta {
        len: 256 * 1024,
        sealed: true,
        crc: 0,
        extents: Vec::new(),
        block_extents: blocks.clone(),
    };
    let pw = PendingWrite {
        is_staging: false,
        remaining_sqes: 1,
        new_len: 256 * 1024,
        aligned_bytes: 256 * 1024,
        first_err: None,
        owned_units: Vec::new(),
        owned_blocks: blocks,
        meta_update: Some(PendingMetaUpdate {
            shard: 99, // invalid shard -> mdb_put_in_pool returns Err
            pool_id: 0,
            chunk_id: 1,
            meta,
            prev_meta: None,
            old_legacy: Vec::new(),
            old_blocks: ExtentList::Empty,
        }),
        extra_ops: Vec::new(),
    };
    lanes[0].inflight_writes.insert(op_tok, pw);

    let buf = lanes[0].buf_pool_4k.acquire(4096);
    let real_dev_tok = lanes[0]
        .dev
        .submit_write(lanes[0].data_offset, Arc::new(buf), 4096)
        .expect("submit write");
    lanes[0].dev_to_op.insert(real_dev_tok, op_tok);

    let mut out = Vec::new();
    for _ in 0..200 {
        lanes[0].poll_op_completions_into(&mut out);
        if !out.is_empty() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(out.len(), 1);
    match &out[0] {
        ExtentCompletion::Write { token, result } => {
            assert_eq!(*token, op_tok);
            assert!(result.is_err(), "invalid shard meta apply must fail");
        }
        ExtentCompletion::Read { .. } => panic!("expected Write Err completion, got Read"),
    }

    let mut recovered = false;
    for _ in 0..50 {
        lanes[0].drain_standby();
        if let Ok(all) = lanes[0].alloc_chunks_bulk(
            0,
            &[256 * 1024, 256 * 1024, 256 * 1024, 256 * 1024],
        ) {
            lanes[0].free_extents_bulk(all);
            recovered = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(
        recovered,
        "extents must be freed when deferred WAL meta apply fails"
    );

    drop(lanes);
    mgr.shutdown();
    let _ = std::fs::remove_file(path);
}
