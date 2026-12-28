//! Chaos, cleanup, outbox, and auto-split fault-injection test suite for `morzedb-dbnode`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use morze_log::{LogManifest, SegmentMeta};
use morze_lsm::{LsmConfig, LsmEngine, LsmGet, SstMeta};
use morzedb_dbnode::cleanup::{
    flush_memtable_to_store, pick_split_key, run_compaction_cf, should_auto_split,
    trim_wal_before, PendingManifestGc,
};
use morzedb_dbnode::cluster::{ClusterMetaStore, InMemoryClusterStore, LeaseStatus};
use morzedb_dbnode::config::DbnodeConfig;
use morzedb_dbnode::lane::{LaneState, BG_RING_CAP};
use morzedb_dbnode::meta::{ShardRecord, ShardZero};
use morzedb_dbnode::outbox::{
    OutboxBatchItem, OutboxDrainer, TempPinTable, MAX_TEMP_PIN_ENTRIES, MAX_TEMP_PIN_TTL_MS,
};
use morzedb_proto::{OutboxEntry, RpcRequest, RpcResponse};
use rtrb::RingBuffer;

/// Helper to read a key synchronously from `LsmEngine` backed by `ClusterMetaStore`.
fn lsm_get_sync(lsm: &mut LsmEngine, cf_id: u32, key: &[u8], store: &dyn ClusterMetaStore) -> Option<Vec<u8>> {
    loop {
        match lsm.get_cf(cf_id, key) {
            LsmGet::Hit(v) => return v,
            LsmGet::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = store
                    .get_chunk(chunk_id)
                    .expect("get_chunk meta")
                    .expect("meta chunk present");
                let start = offset as usize;
                let end = start + len as usize;
                lsm.on_meta_loaded(sst_id, &bytes[start..end])
                    .expect("on_meta_loaded");
            }
            LsmGet::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = store
                    .get_chunk(chunk_id)
                    .expect("get_chunk block")
                    .expect("block chunk present");
                let start = offset as usize;
                let end = start + len as usize;
                lsm.on_block_loaded(sst_id, offset, &bytes[start..end])
                    .expect("on_block_loaded");
            }
        }
    }
}

#[test]
fn tombstone_ratio_compaction_reclaims_dead_entries() {
    let store = InMemoryClusterStore::new();
    let shard_zero = ShardZero::new();
    let mut cfg = LsmConfig::default();
    cfg.num_levels = 3;
    cfg.l0_compaction_trigger = 10; // Ensure compaction triggers via tombstone ratio, not L0 count.
    cfg.tombstone_compaction_ratio = 0.25;

    let mut lsm = LsmEngine::new(cfg);
    let mut next_chunk_id = 100u128;

    // Write 100 keys and flush to L0.
    let mut lsn = 1u64;
    for i in 0..100u32 {
        lsm.put_cf(
            0,
            format!("k{i:04}").into_bytes(),
            format!("v{i:04}").into_bytes(),
            lsn,
        );
        lsn += 1;
    }
    let sst1 = flush_memtable_to_store(&mut lsm, 0, lsn, &store, &mut next_chunk_id)
        .expect("flush sst1")
        .expect("sst1 meta");
    let cid1 = sst1.chunk_id_128();
    assert!(store.get_chunk(cid1).unwrap().is_some());

    // Delete 60 keys (> 50%) and flush to L0 -> tombstone ratio is 1.0 in sst2.
    for i in 0..60u32 {
        lsm.delete_cf(0, format!("k{i:04}").into_bytes(), lsn);
        lsn += 1;
    }
    let sst2 = flush_memtable_to_store(&mut lsm, 0, lsn, &store, &mut next_chunk_id)
        .expect("flush sst2")
        .expect("sst2 meta");
    let cid2 = sst2.chunk_id_128();
    assert!(store.get_chunk(cid2).unwrap().is_some());
    assert!(sst2.tombstone_ratio() > 0.25);

    // Run compaction: must reclaim dead entries and delete obsolete SST chunks.
    let report = run_compaction_cf(&mut lsm, 0, &store, &shard_zero, &mut next_chunk_id, false)
        .expect("run compaction");
    assert!(report.files_compacted >= 2);
    assert!(report.bytes_rewritten > 0);
    assert!(report.deleted_chunks.contains(&cid1));
    assert!(report.deleted_chunks.contains(&cid2));
    assert!(store.get_chunk(cid1).unwrap().is_none());
    assert!(store.get_chunk(cid2).unwrap().is_none());

    // Deleted keys must be gone; live keys must be intact.
    for i in 0..60u32 {
        let key = format!("k{i:04}").into_bytes();
        assert_eq!(lsm_get_sync(&mut lsm, 0, &key, &store), None);
    }
    for i in 60..100u32 {
        let key = format!("k{i:04}").into_bytes();
        let expected = format!("v{i:04}").into_bytes();
        assert_eq!(lsm_get_sync(&mut lsm, 0, &key, &store), Some(expected));
    }
}

#[test]
fn cold_sibling_clamped_rewrite_releases_shared_ref_to_zero() {
    let store = InMemoryClusterStore::new();
    let shard_zero = ShardZero::new();
    let mut cfg = LsmConfig::default();
    cfg.num_levels = 3;
    cfg.l0_compaction_trigger = 10;
    cfg.clamped_waste_threshold = 0.50;

    let mut parent_lsm = LsmEngine::new(cfg.clone());
    let mut next_chunk_id = 1_000u128;

    // Seed parent with keys "a000".."z999" and flush one SST.
    let mut lsn = 1u64;
    for ch in b'a'..=b'z' {
        for j in 0..4u32 {
            let key = vec![ch, b'0' + (j as u8)];
            let val = format!("val-{}-{}", ch as char, j).into_bytes();
            parent_lsm.put_cf(0, key, val, lsn);
            lsn += 1;
        }
    }
    let parent_sst = flush_memtable_to_store(&mut parent_lsm, 0, lsn, &store, &mut next_chunk_id)
        .expect("flush parent")
        .expect("parent sst");
    let shared_cid = parent_sst.chunk_id_128();
    assert!(store.get_chunk(shared_cid).unwrap().is_some());

    // Split parent manifest at "m" -> shared SST gets ref_count = 2.
    let split = parent_lsm
        .manifest()
        .split_manifest(b"m")
        .expect("split manifest");
    assert_eq!(split.shared_ssts.len(), 1);
    let shared_cids: Vec<u128> = split.shared_ssts.iter().map(|m| m.chunk_id_128()).collect();
    assert_eq!(shared_cids, vec![shared_cid]);

    shard_zero.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
    let left_rec = ShardRecord {
        shard_id: 2,
        group_id: 1,
        low_key: vec![],
        high_key: b"m".to_vec(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9400".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: 0,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: 0,
        state: "active".to_string(),
    };
    let right_rec = ShardRecord {
        shard_id: 3,
        group_id: 1,
        low_key: b"m".to_vec(),
        high_key: vec![],
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9400".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: 0,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: 0,
        state: "active".to_string(),
    };
    shard_zero
        .apply_split(1, b"m", left_rec, right_rec, &shared_cids)
        .expect("apply_split");
    assert_eq!(shard_zero.shared_ref_count(shared_cid), 2);

    let mut left_lsm = LsmEngine::open(cfg.clone(), split.left);
    let mut right_lsm = LsmEngine::open(cfg, split.right);

    // Compact right sibling: shared refcount 2 -> 1, shared chunk MUST STILL EXIST!
    let r_report = run_compaction_cf(
        &mut right_lsm,
        0,
        &store,
        &shard_zero,
        &mut next_chunk_id,
        true,
    )
    .expect("compact right");
    assert!(r_report.files_compacted >= 1);
    assert_eq!(shard_zero.shared_ref_count(shared_cid), 1);
    assert!(
        store.get_chunk(shared_cid).unwrap().is_some(),
        "shared chunk must remain while left sibling still references it"
    );

    // Force clamped rewrite on cold left sibling: refcount 1 -> 0, chunk MUST BE DELETED!
    let l_report = run_compaction_cf(
        &mut left_lsm,
        0,
        &store,
        &shard_zero,
        &mut next_chunk_id,
        true,
    )
    .expect("compact cold left");
    assert!(l_report.files_compacted >= 1);
    assert_eq!(shard_zero.shared_ref_count(shared_cid), 0);
    assert!(l_report.deleted_chunks.contains(&shared_cid));
    assert!(
        store.get_chunk(shared_cid).unwrap().is_none(),
        "shared chunk must be deleted when ref_count reaches 0"
    );

    // Both siblings still serve every single one of their keys.
    for ch in b'a'..=b'z' {
        for j in 0..4u32 {
            let key = vec![ch, b'0' + (j as u8)];
            let expected = Some(format!("val-{}-{}", ch as char, j).into_bytes());
            if key.as_slice() < b"m".as_slice() {
                assert_eq!(lsm_get_sync(&mut left_lsm, 0, &key, &store), expected);
                assert_eq!(lsm_get_sync(&mut right_lsm, 0, &key, &store), None);
            } else {
                assert_eq!(lsm_get_sync(&mut right_lsm, 0, &key, &store), expected);
                assert_eq!(lsm_get_sync(&mut left_lsm, 0, &key, &store), None);
            }
        }
    }
}

#[test]
fn wal_trim_before_deletes_only_sealed_segments_below_checkpoint() {
    let store = InMemoryClusterStore::new();
    let shard_zero = ShardZero::new();
    let lm_store = shard_zero.log_manifest_store();

    // Seed 3 WAL segment chunks:
    // - seg 1: sealed, end_lsn = 49 (< 100)  -> MUST be deleted
    // - seg 2: sealed, end_lsn = 100 (>= 100) -> MUST be preserved
    // - seg 3: unsealed, end_lsn = None       -> MUST be preserved
    store.put_chunk(11, b"seg1".to_vec()).unwrap();
    store.put_chunk(12, b"seg2".to_vec()).unwrap();
    store.put_chunk(13, b"seg3".to_vec()).unwrap();

    let mut manifest = LogManifest {
        log_name: "shard-1".to_string(),
        epoch: 1,
        next_seg_id: 4,
        trimmed_lsn: 0,
        segments: vec![
            SegmentMeta {
                seg_id: 1,
                pool_id: 1,
                chunk_id: 11,
                start_lsn: 1,
                end_lsn: Some(49),
                byte_len: 4,
                sealed: true,
            },
            SegmentMeta {
                seg_id: 2,
                pool_id: 1,
                chunk_id: 12,
                start_lsn: 50,
                end_lsn: Some(100),
                byte_len: 4,
                sealed: true,
            },
            SegmentMeta {
                seg_id: 3,
                pool_id: 1,
                chunk_id: 13,
                start_lsn: 101,
                end_lsn: None,
                byte_len: 4,
                sealed: false,
            },
        ],
    };

    let mut next_chunk_id = 500u128;
    let report = trim_wal_before(1, &store, &lm_store, &mut manifest, 100, &mut next_chunk_id)
        .expect("trim_wal_before");

    // Updated LogManifest committed in Shard 0 and persisted in ClusterMetaStore.
    let ptr = lm_store.get(1).expect("log manifest pointer committed");
    assert_eq!(ptr.chunk_id, report.manifest_chunk_id);
    assert_eq!(ptr.generation, 1);
    let saved_bytes = store
        .get_chunk(ptr.chunk_id)
        .unwrap()
        .expect("committed manifest chunk exists");
    let saved: LogManifest = morze_log::decode_manifest(&saved_bytes).expect("decode saved manifest");
    assert_eq!(saved.trimmed_lsn, 100);
    assert_eq!(saved.segments.len(), 2);

    // Only sealed segment strictly < checkpoint_lsn deleted.
    assert_eq!(report.deleted_chunks, vec![11]);
    assert!(store.get_chunk(11).unwrap().is_none());
    assert!(store.get_chunk(12).unwrap().is_some());
    assert!(store.get_chunk(13).unwrap().is_some());
}

#[test]
fn old_manifest_gc_respects_grace_window() {
    let store = InMemoryClusterStore::new();
    let old_chunk = 9_999u128;
    store.put_chunk(old_chunk, b"old-manifest".to_vec()).unwrap();

    let mut gc = PendingManifestGc::new(5_000);
    gc.enqueue(old_chunk, 1_000);

    // Before grace window expires: must NOT delete.
    let d1 = gc.drain_ready(5_999, &store).expect("drain before grace");
    assert!(d1.is_empty());
    assert_eq!(gc.len(), 1);
    assert!(store.get_chunk(old_chunk).unwrap().is_some());

    // At/after grace window expires: MUST delete.
    let d2 = gc.drain_ready(6_000, &store).expect("drain at grace");
    assert_eq!(d2, vec![old_chunk]);
    assert!(gc.is_empty());
    assert!(store.get_chunk(old_chunk).unwrap().is_none());
}

#[test]
fn split_crash_matrix_recovery() {
    let store = InMemoryClusterStore::new();
    let parent_rows: BTreeMap<String, String> = (0..20u32)
        .map(|i| (format!("k{i:02}"), format!("v{i:02}")))
        .collect();

    // Case A: crash BEFORE apply_split -> parent remains authoritative and active.
    {
        let s0 = ShardZero::new();
        s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
        let parent_cid = 777u128;
        store
            .put_chunk(parent_cid, serde_json::to_vec(&parent_rows).unwrap())
            .unwrap();
        s0.update_shard_manifest(1, parent_cid, 100);
        // Simulate crash before apply_split: save snapshot and reload.
        s0.save_snapshot(&store).expect("save snapshot before split");
        let recovered = ShardZero::load_or_new(&store).expect("recover before split");
        let p = recovered.get_shard(1).expect("parent exists");
        assert_eq!(p.state, "active");
        assert!(recovered.get_shard(2).is_none());
        assert!(recovered.get_shard(3).is_none());
        let recovered_rows: BTreeMap<String, String> =
            serde_json::from_slice(&store.get_chunk(p.manifest_chunk_id).unwrap().unwrap()).unwrap();
        assert_eq!(recovered_rows.len(), 20);
    }

    // Case B: crash AFTER apply_split -> children + shared ref_count = 2 authoritative,
    // zero lost or duplicate keys.
    {
        let s0 = ShardZero::load_or_new(&store).expect("load shard 0");
        s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
        let shared_sst = 888u128;
        store.put_chunk(shared_sst, b"shared-sst-bytes".to_vec()).unwrap();

        let split_key = "k10";
        let left_rows: BTreeMap<String, String> = parent_rows
            .iter()
            .filter(|(k, _)| k.as_str() < split_key)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let right_rows: BTreeMap<String, String> = parent_rows
            .iter()
            .filter(|(k, _)| k.as_str() >= split_key)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        store.put_chunk(2002, serde_json::to_vec(&left_rows).unwrap()).unwrap();
        store.put_chunk(2003, serde_json::to_vec(&right_rows).unwrap()).unwrap();

        let left = ShardRecord {
            shard_id: 2,
            group_id: 1,
            low_key: vec![],
            high_key: split_key.as_bytes().to_vec(),
            owner_node_id: 1,
            owner_addr: "127.0.0.1:9400".to_string(),
            owner_lane: 0,
            host_lease_epoch: 1,
            log_manifest_chunk_id: 0,
            manifest_chunk_id: 2002,
            manifest_gen: 1,
            route_epoch: 0,
            size_bytes: 50,
            state: "active".to_string(),
        };
        let right = ShardRecord {
            shard_id: 3,
            group_id: 1,
            low_key: split_key.as_bytes().to_vec(),
            high_key: vec![],
            owner_node_id: 1,
            owner_addr: "127.0.0.1:9400".to_string(),
            owner_lane: 0,
            host_lease_epoch: 1,
            log_manifest_chunk_id: 0,
            manifest_chunk_id: 2003,
            manifest_gen: 1,
            route_epoch: 0,
            size_bytes: 50,
            state: "active".to_string(),
        };
        s0.apply_split(1, split_key.as_bytes(), left, right, &[shared_sst])
            .expect("apply_split");
        s0.save_snapshot(&store).expect("save snapshot after split");

        let recovered = ShardZero::load_or_new(&store).expect("recover after split");
        assert_eq!(recovered.get_shard(1).unwrap().state, "split");
        assert_eq!(recovered.get_shard(2).unwrap().state, "active");
        assert_eq!(recovered.get_shard(3).unwrap().state, "active");
        assert_eq!(recovered.shared_ref_count(shared_sst), 2);

        let lr: BTreeMap<String, String> =
            serde_json::from_slice(&store.get_chunk(2002).unwrap().unwrap()).unwrap();
        let rr: BTreeMap<String, String> =
            serde_json::from_slice(&store.get_chunk(2003).unwrap().unwrap()).unwrap();
        let lk: BTreeSet<&str> = lr.keys().map(|k| k.as_str()).collect();
        let rk: BTreeSet<&str> = rr.keys().map(|k| k.as_str()).collect();
        assert!(lk.is_disjoint(&rk), "duplicate keys across siblings");
        assert_eq!(lr.len() + rr.len(), parent_rows.len(), "lost keys across siblings");
    }
}

#[test]
fn outbox_drainer_exact_once_across_retries_and_crashes() {
    struct FakeTarget {
        watermark: BTreeMap<u64, u64>,
        refcounts: BTreeMap<Vec<u8>, i64>,
        drop_next_ack: bool,
    }
    impl FakeTarget {
        fn apply(&mut self, src: u64, batch: Vec<OutboxBatchItem>) -> Result<u64, String> {
            let mut wm = self.watermark.get(&src).copied().unwrap_or(0);
            for item in batch {
                if item.outbox_seq <= wm {
                    continue;
                }
                *self.refcounts.entry(item.target_hash).or_insert(0) += item.delta;
                wm = item.outbox_seq;
            }
            self.watermark.insert(src, wm);
            if self.drop_next_ack {
                self.drop_next_ack = false;
                return Err("simulated dropped ack after target apply".to_string());
            }
            Ok(wm)
        }
    }

    let mut drainer = OutboxDrainer::new();
    drainer.enqueue(
        1,
        2,
        OutboxBatchItem {
            outbox_seq: 3,
            op_kind: "inc".to_string(),
            target_hash: b"objA".to_vec(),
            delta: 4,
        },
    );
    drainer.enqueue(
        1,
        2,
        OutboxBatchItem {
            outbox_seq: 1,
            op_kind: "inc".to_string(),
            target_hash: b"objA".to_vec(),
            delta: 2,
        },
    );
    drainer.enqueue(
        1,
        2,
        OutboxBatchItem {
            outbox_seq: 2,
            op_kind: "inc".to_string(),
            target_hash: b"objB".to_vec(),
            delta: 5,
        },
    );

    let mut target = FakeTarget {
        watermark: BTreeMap::new(),
        refcounts: BTreeMap::new(),
        drop_next_ack: true,
    };

    // First attempt applies on target but drops ack -> source rows must NOT be deleted.
    let err = drainer.drain_pair(1, 2, 10, |src, _dst, batch| {
        let seqs: Vec<u64> = batch.iter().map(|i| i.outbox_seq).collect();
        assert_eq!(seqs, vec![1, 2, 3], "must drain in ascending outbox_seq");
        target.apply(src, batch)
    });
    assert!(err.is_err());
    assert_eq!(drainer.pending_count(1, 2), 3);

    // Retry replays the exact batch -> target watermark dedups so refcounts remain exact!
    let res = drainer
        .drain_pair(1, 2, 10, |src, _dst, batch| target.apply(src, batch))
        .expect("retry succeeds")
        .expect("drained result");
    assert_eq!(res.acked_seq, 3);
    assert_eq!(res.deleted_rows, 3);
    assert_eq!(drainer.pending_count(1, 2), 0);
    assert_eq!(drainer.acked_seq(1, 2), 3);

    assert_eq!(target.refcounts.get(b"objA".as_slice()), Some(&6));
    assert_eq!(target.refcounts.get(b"objB".as_slice()), Some(&5));
}

#[test]
fn auto_split_picks_median_key_and_preserves_all_rows() {
    assert!(!should_auto_split(999, 1_000));
    assert!(should_auto_split(1_000, 1_000));
    assert!(!should_auto_split(5_000, 0));

    let store = InMemoryClusterStore::new();
    let mut cfg = LsmConfig::default();
    cfg.num_levels = 3;
    cfg.l0_compaction_trigger = 10;
    let mut lsm = LsmEngine::new(cfg.clone());
    let mut next_chunk_id = 3_000u128;

    // Create 5 non-overlapping SSTs across key ranges so pick_split_key chooses a median boundary.
    let mut lsn = 1u64;
    let mut all_expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for bucket in 0..5u8 {
        let base = b'a' + bucket * 4;
        for j in 0..4u8 {
            let k = vec![base + j];
            let v = format!("row-{}-{}", bucket, j).into_bytes();
            lsm.put_cf(0, k.clone(), v.clone(), lsn);
            all_expected.insert(k, v);
            lsn += 1;
        }
        let meta: SstMeta = flush_memtable_to_store(&mut lsm, 0, lsn, &store, &mut next_chunk_id)
            .expect("flush bucket")
            .expect("meta");
        assert!(!meta.min_key.is_empty());
    }

    let split_key = pick_split_key(lsm.manifest()).expect("median split key");
    assert!(split_key.as_slice() > b"a".as_slice());
    assert!(split_key.as_slice() < b"t".as_slice());

    let split = lsm
        .manifest()
        .split_manifest(&split_key)
        .expect("split manifest");
    let mut left_lsm = LsmEngine::open(cfg.clone(), split.left);
    let mut right_lsm = LsmEngine::open(cfg, split.right);

    for (k, v) in &all_expected {
        if k.as_slice() < split_key.as_slice() {
            assert_eq!(lsm_get_sync(&mut left_lsm, 0, k, &store), Some(v.clone()));
            assert_eq!(lsm_get_sync(&mut right_lsm, 0, k, &store), None);
        } else {
            assert_eq!(lsm_get_sync(&mut right_lsm, 0, k, &store), Some(v.clone()));
            assert_eq!(lsm_get_sync(&mut left_lsm, 0, k, &store), None);
        }
    }
}

#[test]
fn temp_pin_blocks_gc_until_ttl_expires() {
    let store = InMemoryClusterStore::new();
    let chunk_id = 42_000u128;
    store.put_chunk(chunk_id, b"pinned-manifest".to_vec()).unwrap();

    let mut pins = TempPinTable::new();
    let exp = pins
        .pin(chunk_id.to_le_bytes().to_vec(), 2_000, 10_000)
        .expect("pin should succeed");
    assert_eq!(exp, 12_000);
    assert!(pins.is_pinned(&chunk_id.to_le_bytes(), 11_000));

    let mut gc = PendingManifestGc::new(500);
    gc.enqueue(chunk_id, 10_000);

    // Grace elapsed (11_000 - 10_000 >= 500), but pin is still active -> blocked!
    let blocked = gc
        .drain_ready_with_pins(11_000, &store, Some(&pins))
        .expect("drain while pinned");
    assert!(blocked.is_empty());
    assert!(store.get_chunk(chunk_id).unwrap().is_some());

    // After pin TTL expires: reap pin and GC deletes the chunk.
    let reaped = pins.reap_expired(12_000);
    assert_eq!(reaped, 1);
    assert!(!pins.is_pinned(&chunk_id.to_le_bytes(), 12_000));

    let deleted = gc
        .drain_ready_with_pins(12_000, &store, Some(&pins))
        .expect("drain after pin expiry");
    assert_eq!(deleted, vec![chunk_id]);
    assert!(store.get_chunk(chunk_id).unwrap().is_none());
}

#[test]
fn pending_manifest_gc_retains_remaining_entries_on_delete_error() {
    struct FailOnceDeleteStore {
        inner: InMemoryClusterStore,
        fail_chunk: u128,
        should_fail: AtomicBool,
    }

    impl ClusterMetaStore for FailOnceDeleteStore {
        fn acquire_or_renew_lease(
            &self,
            node_id: u64,
            addr: &str,
            ttl_ms: u64,
            now_ms: u64,
        ) -> Result<u64, String> {
            self.inner.acquire_or_renew_lease(node_id, addr, ttl_ms, now_ms)
        }
        fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
            self.inner.release_lease(node_id, epoch)
        }
        fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_lease(node_id, now_ms)
        }
        fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
            self.inner.list_leases(now_ms)
        }
        fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
            self.inner.get_root_meta_pointer()
        }
        fn cas_root_meta_pointer(
            &self,
            expected: Option<&[u8]>,
            new_val: &[u8],
        ) -> Result<bool, String> {
            self.inner.cas_root_meta_pointer(expected, new_val)
        }
        fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
            self.inner.put_chunk(chunk_id, bytes)
        }
        fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
            self.inner.get_chunk(chunk_id)
        }
        fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
            self.inner.get_range(chunk_id, offset, len)
        }
        fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
            self.inner.seal_chunk(chunk_id, epoch)
        }
        fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
            if chunk_id == self.fail_chunk && self.should_fail.swap(false, Ordering::AcqRel) {
                return Err("injected delete failure".to_string());
            }
            self.inner.delete_chunk(chunk_id)
        }
        fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
            self.inner.append_chunk(chunk_id, offset, bytes)
        }
        fn acquire_or_renew_shard0_lease(
            &self,
            owner_node_id: u64,
            owner_addr: &str,
            ttl_ms: u64,
            now_ms: u64,
        ) -> Result<u64, String> {
            self.inner
                .acquire_or_renew_shard0_lease(owner_node_id, owner_addr, ttl_ms, now_ms)
        }
        fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
            self.inner.release_shard0_lease(epoch)
        }
        fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_shard0_lease(now_ms)
        }
        fn next_cluster_epoch(&self) -> Result<u64, String> {
            self.inner.next_cluster_epoch()
        }
    }

    let store = FailOnceDeleteStore {
        inner: InMemoryClusterStore::new(),
        fail_chunk: 2,
        should_fail: AtomicBool::new(true),
    };
    for cid in [1u128, 2, 3] {
        store.put_chunk(cid, b"manifest".to_vec()).unwrap();
    }

    let mut gc = PendingManifestGc::new(100);
    gc.enqueue(1, 0);
    gc.enqueue(2, 0);
    gc.enqueue(3, 0);

    let err = gc.drain_ready_with_pins(500, &store, None);
    assert!(err.is_err());
    // Healthy chunks 1 and 3 are deleted without head-of-line blocking;
    // failing chunk 2 is rotated to the back with backoff.
    assert!(store.get_chunk(1).unwrap().is_none());
    assert!(store.get_chunk(3).unwrap().is_none());
    assert!(store.get_chunk(2).unwrap().is_some());
    assert_eq!(gc.len(), 1);

    // Before backoff elapses, chunk 2 is not retried.
    let early = gc.drain_ready_with_pins(500, &store, None).expect("early drain");
    assert!(early.is_empty());
    assert!(store.get_chunk(2).unwrap().is_some());

    // After backoff elapses, retry deletes chunk 2 cleanly.
    let deleted = gc
        .drain_ready_with_pins(500 + 2_000, &store, None)
        .expect("retry drain");
    assert_eq!(deleted, vec![2]);
    assert!(gc.is_empty());
    assert!(store.get_chunk(2).unwrap().is_none());
}

#[test]
fn temp_pin_table_enforces_max_entries_and_max_ttl() {
    let mut pins = TempPinTable::new();
    let now = 1_000u64;

    // TTL above MAX_TEMP_PIN_TTL_MS must be clamped.
    let exp = pins
        .pin(b"huge-ttl".to_vec(), MAX_TEMP_PIN_TTL_MS.saturating_mul(10), now)
        .expect("pin should succeed");
    assert_eq!(exp, now + MAX_TEMP_PIN_TTL_MS);

    // Insert beyond MAX_TEMP_PIN_ENTRIES: table length must stay capped.
    for i in 0..(MAX_TEMP_PIN_ENTRIES + 25) {
        let key = format!("pin-{i:05}").into_bytes();
        let _ = pins.pin(key, 60_000, now + (i as u64));
    }
    assert_eq!(pins.len(), MAX_TEMP_PIN_ENTRIES);
}

#[test]
fn handle_split_populates_shared_sst_refs_from_live_split_manifests() {
    let store = Arc::new(InMemoryClusterStore::new());
    let s0 = ShardZero::new();
    let tmp_dir = std::env::temp_dir().join(format!(
        "morzedb-dbnode-split-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let cfg = DbnodeConfig {
        data_dir: tmp_dir.clone(),
        ..DbnodeConfig::default()
    };
    let lease = Arc::new(LeaseStatus::new(1, u64::MAX / 2, true));
    let (bg_tx, _bg_rx) = RingBuffer::new(BG_RING_CAP);
    let (_log_sys, mut loggers) = morze_logging::LoggerSystem::start(morze_logging::LoggerConfig {
        num_lanes: 1,
        output: morze_logging::LogOutput::None,
        ..morze_logging::LoggerConfig::default()
    })
    .expect("start logger");
    let metrics_reg = Arc::new(morze_metrics::MetricsRegistry::new(
        "dbnode",
        morzedb_dbnode::lane::METRIC_COUNTERS,
        morzedb_dbnode::lane::METRIC_GAUGES,
        morzedb_dbnode::lane::METRIC_HISTOGRAMS,
        1,
    ));
    s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
    let lane = LaneState::new(
        0,
        &cfg,
        store.clone(),
        s0.clone(),
        lease,
        bg_tx,
        morzedb_dbnode::lane::LaneAuth::default(),
        loggers.remove(0),
        metrics_reg.lane_writer(0),
    );

    // Seed parent shard 1 via OutboxApply with keys spanning split key "m".
    let apply_resp = lane.handle_request(RpcRequest::OutboxApply {
        target_shard_id: 1,
        source_shard_id: 99,
        entries: vec![
            OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"alpha".to_vec(),
                delta: 1,
            },
            OutboxEntry {
                outbox_seq: 2,
                op_kind: "inc".to_string(),
                target_hash: b"zeta".to_vec(),
                delta: 2,
            },
        ],
    });
    assert!(matches!(apply_resp, RpcResponse::OutboxApply { applied_count: 2, .. }));

    // Compact flushes memtable to an L0 SST stored in `store` spanning "alpha".."zeta".
    let compact_resp = lane.handle_request(RpcRequest::Compact {
        shard_id: 1,
        cf_id: Some(0),
        force_rewrite_clamped: false,
        major: false,
    });
    match compact_resp {
        RpcResponse::Compact { files_compacted, .. } => assert!(files_compacted >= 1),
        other => panic!("expected Compact response, got {other:?}"),
    }

    // Verify ScanRange reads from `cluster_store` (not an empty local chunk store).
    let scan_resp = lane.handle_request(RpcRequest::ScanRange {
        shard_id: 1,
        route_epoch: 0,
        cf_id: 0,
        low_key: vec![],
        high_key: vec![],
        limit: 10,
    });
    match scan_resp {
        RpcResponse::Query { .. } => panic!("unexpected Query response"),
        RpcResponse::ScanRange { pairs, .. } => {
            assert_eq!(pairs.len(), 2);
            assert_eq!(pairs[0].key, b"alpha");
            assert_eq!(pairs[1].key, b"zeta");
        }
        other => panic!("expected ScanRange response, got {other:?}"),
    }

    // Split parent shard 1 at "m": the SST spanning "alpha".."zeta" must be recorded in sys_shared_sst_refs.
    let split_resp = lane.handle_request(RpcRequest::Split {
        shard_id: 1,
        split_key: b"m".to_vec(),
        request_id: 42,
    });
    let (left_shard_id, right_shard_id) = match split_resp {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            ..
        } => (left_shard_id, right_shard_id),
        other => panic!("expected Split response, got {other:?}"),
    };

    let left_rec = s0.get_shard(left_shard_id).expect("left shard record");
    let right_rec = s0.get_shard(right_shard_id).expect("right shard record");
    let left_manifest_bytes = store
        .get_chunk(left_rec.manifest_chunk_id)
        .unwrap()
        .expect("left manifest chunk");
    let right_manifest_bytes = store
        .get_chunk(right_rec.manifest_chunk_id)
        .unwrap()
        .expect("right manifest chunk");
    let left_manifest = morze_lsm::LsmManifest::decode(&left_manifest_bytes)
        .expect("decode left binary LsmManifest");
    let right_manifest = morze_lsm::LsmManifest::decode(&right_manifest_bytes)
        .expect("decode right binary LsmManifest");

    let shared_cids: BTreeSet<u128> = left_manifest
        .iter_all_ssts()
        .chain(right_manifest.iter_all_ssts())
        .filter(|m| m.shared)
        .map(|m| m.chunk_id_128())
        .collect();
    assert!(!shared_cids.is_empty(), "expected at least one shared SST across split children");
    for cid in shared_cids {
        assert_eq!(
            s0.shared_ref_count(cid),
            2,
            "split must register live shared SST chunk ID {cid:#x} in Shard 0 sys_shared_sst_refs"
        );
    }
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn sync_routes_paginates_by_route_epoch_then_shard_id() {
    let s0 = ShardZero::new();
    let s1 = s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 1);
    let s2 = s0.ensure_shard(2, 1, 1, "127.0.0.1:9400", 1);
    let s3 = s0.ensure_shard(3, 1, 1, "127.0.0.1:9400", 1);
    let s4 = s0.ensure_shard(4, 1, 1, "127.0.0.1:9400", 1);

    // Bump shard 1 epoch so its route_epoch is now HIGHER than shards 2, 3, 4.
    let s1_bumped = s0
        .claim_shard(1, 1, 2, "127.0.0.1:9401", 2)
        .expect("claim shard 1");
    assert!(s1_bumped.route_epoch > s4.route_epoch);
    assert!(s1_bumped.route_epoch > s1.route_epoch);

    let (page1, latest1, has_more1) = s0.sync_routes(0, 2);
    assert!(has_more1);
    assert_eq!(
        page1.iter().map(|r| r.shard_id).collect::<Vec<_>>(),
        vec![s2.shard_id, s3.shard_id]
    );
    let cursor_epoch = page1.last().unwrap().route_epoch;

    let (page2, latest2, has_more2) = s0.sync_routes(cursor_epoch, 2);
    assert!(!has_more2);
    assert_eq!(latest1, latest2);
    assert_eq!(
        page2.iter().map(|r| r.shard_id).collect::<Vec<_>>(),
        vec![s4.shard_id, s1_bumped.shard_id]
    );
}

#[test]
fn claim_shard_rejects_non_increasing_epoch() {
    let s0 = ShardZero::new();
    s0.ensure_shard(1, 1, 1, "127.0.0.1:9400", 5);

    assert!(s0.claim_shard(1, 5, 2, "127.0.0.1:9401", 5).is_err());
    assert!(s0.claim_shard(1, 5, 2, "127.0.0.1:9401", 4).is_err());
    let claimed = s0
        .claim_shard(1, 5, 2, "127.0.0.1:9401", 6)
        .expect("strictly greater epoch succeeds");
    assert_eq!(claimed.host_lease_epoch, 6);
    assert_eq!(claimed.owner_node_id, 2);
}
