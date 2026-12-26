use std::collections::BTreeMap;
use std::sync::Mutex;

use morze_lsm::{LsmManifest, SstMeta};
use morzedb_fsck::{
    audit_cluster, gc_orphans_with_barrier, ChunkInventory, FsckIssue, InMemoryChunkInventory,
    OutboxBarrier,
};
use morzedb_mdnode::{ClusterMetaStore, InMemoryClusterStore, ShardRecord, ShardZero, TempPinTable};

fn make_sst(sst_id: u64, chunk_id: u128, min_key: &[u8], max_key: &[u8], shared: bool) -> SstMeta {
    SstMeta {
        sst_id,
        chunk_id: chunk_id as u64,
        chunk_id_hi: (chunk_id >> 64) as u64,
        level: 0,
        size_bytes: 1024,
        min_key: min_key.to_vec(),
        max_key: max_key.to_vec(),
        num_entries: 10,
        footer_off: 960,
        index_off: 512,
        index_len: 128,
        bloom_off: 640,
        bloom_len: 64,
        clamp_low: None,
        clamp_high: None,
        shared,
        tombstone_count: 0,
        pool_id: 1,
    }
}

fn make_manifest_bytes(manifest_gen: u64, ssts: Vec<SstMeta>) -> Vec<u8> {
    let mut m = LsmManifest::new(1);
    m.manifest_gen = manifest_gen;
    m.levels[0] = ssts;
    m.encode()
}

struct MockInventory {
    chunks: Mutex<BTreeMap<u128, u64>>,
    deleted: Mutex<Vec<u128>>,
}

impl MockInventory {
    fn new(entries: impl IntoIterator<Item = (u128, u64)>) -> Self {
        Self {
            chunks: Mutex::new(entries.into_iter().collect()),
            deleted: Mutex::new(Vec::new()),
        }
    }

    fn deleted(&self) -> Vec<u128> {
        self.deleted.lock().expect("lock").clone()
    }
}

impl ChunkInventory for MockInventory {
    fn list_chunks_with_age(&self) -> Vec<(u128, u64)> {
        self.chunks
            .lock()
            .expect("lock")
            .iter()
            .map(|(&cid, &age)| (cid, age))
            .collect()
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        self.chunks.lock().expect("lock").remove(&chunk_id);
        self.deleted.lock().expect("lock").push(chunk_id);
        Ok(())
    }
}

fn setup_split_cluster() -> (InMemoryClusterStore, ShardZero, u128, u128, u128) {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("orders", "range", "CREATE TABLE orders (id INT)");

    let parent_id = 1u64;
    sz.ensure_shard(parent_id, grp.group_id, 1, "127.0.0.1:9001", 1);

    let shared_sst_cid = 0x1000_0000_0000_0001_u128;
    store.put_chunk(shared_sst_cid, b"sst-data".to_vec()).unwrap();

    let left_manifest_cid = 0x2000_0000_0000_0001_u128;
    let right_manifest_cid = 0x2000_0000_0000_0002_u128;
    store
        .put_chunk(
            left_manifest_cid,
            make_manifest_bytes(1, vec![make_sst(1, shared_sst_cid, b"a", b"m", true)]),
        )
        .unwrap();
    store
        .put_chunk(
            right_manifest_cid,
            make_manifest_bytes(1, vec![make_sst(1, shared_sst_cid, b"a", b"m", true)]),
        )
        .unwrap();

    let left = ShardRecord {
        shard_id: 2,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: left_manifest_cid,
        manifest_gen: 1,
        route_epoch: 1,
        size_bytes: 1024,
        state: "active".to_string(),
    };
    let right = ShardRecord {
        shard_id: 3,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: right_manifest_cid,
        manifest_gen: 1,
        route_epoch: 1,
        size_bytes: 1024,
        state: "active".to_string(),
    };
    sz.apply_split(parent_id, b"m", left, right, &[shared_sst_cid])
        .unwrap();
    assert_eq!(sz.shared_ref_count(shared_sst_cid), 2);
    sz.save_snapshot(&store).unwrap();

    (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid)
}

#[test]
fn clean_cluster_with_split_siblings_reports_zero_issues() {
    let (store, sz, _, _, _) = setup_split_cluster();
    let report = audit_cluster(&store, &sz, &[(2, 10, 12), (3, 5, 5)], None, false, 3600);
    assert!(report.is_clean(), "expected clean report, got: {:?}", report.issues);
    assert_eq!(report.checked_shards, 2);
    assert_eq!(report.checked_ssts, 2);
    assert_eq!(report.reaped_orphans, 0);
}

#[test]
fn detects_overlapping_shards_and_gaps() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("items", "range", "CREATE TABLE items (id INT)");

    // Overlap: parent [a, k), child [g, m)
    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    let left = ShardRecord {
        shard_id: 2,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: 0,
        manifest_gen: 0,
        route_epoch: 1,
        size_bytes: 0,
        state: "active".to_string(),
    };
    let right = ShardRecord {
        shard_id: 3,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: 0,
        manifest_gen: 0,
        route_epoch: 1,
        size_bytes: 0,
        state: "active".to_string(),
    };
    sz.apply_split(1, b"m", left, right, &[]).unwrap();

    // Inject an overlapping shard via a second split snapshot by patching JSON.
    sz.save_snapshot(&store).unwrap();
    let ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(ptr[..16].try_into().unwrap());
    let mut json: serde_json::Value =
        serde_json::from_slice(&store.get_chunk(root_cid).unwrap().unwrap()).unwrap();
    json["sys_shards"]["2"]["high_key"] = serde_json::json!(b"p".to_vec());
    store
        .put_chunk(root_cid, serde_json::to_vec(&json).unwrap())
        .unwrap();
    let sz_overlap = ShardZero::load_or_new(&store).unwrap();
    let report = audit_cluster(&store, &sz_overlap, &[], None, false, 3600);
    assert!(report.issues.contains(&FsckIssue::OverlappingShards {
        group_id: grp.group_id,
        shard_a: 2,
        shard_b: 3,
    }));

    // Gap: shard 2 ends at "f", shard 3 starts at "m".
    json["sys_shards"]["2"]["high_key"] = serde_json::json!(b"f".to_vec());
    store
        .put_chunk(root_cid, serde_json::to_vec(&json).unwrap())
        .unwrap();
    let sz_gap = ShardZero::load_or_new(&store).unwrap();
    let report = audit_cluster(&store, &sz_gap, &[], None, false, 3600);
    assert!(report.issues.contains(&FsckIssue::GapBetweenShards {
        group_id: grp.group_id,
        expected_low: b"f".to_vec(),
        actual_low: b"m".to_vec(),
    }));
}

#[test]
fn detects_missing_manifest_corrupt_crc_and_missing_sst() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("t", "range", "CREATE TABLE t (id INT)");

    // Shard 1: missing manifest chunk.
    let missing_manifest_cid = 0x3001_u128;
    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.update_shard_manifest(1, missing_manifest_cid, 10);

    // Split shard 1 into 2 (corrupt CRC manifest) and 3 (missing SST).
    let corrupt_manifest_cid = 0x3002_u128;
    let mut bad_bytes = make_manifest_bytes(1, vec![]);
    let last = bad_bytes.len() - 1;
    bad_bytes[last] ^= 0xFF;
    store.put_chunk(corrupt_manifest_cid, bad_bytes).unwrap();

    let missing_sst_cid = 0x4001_u128;
    let ok_manifest_with_missing_sst = 0x3003_u128;
    store
        .put_chunk(
            ok_manifest_with_missing_sst,
            make_manifest_bytes(1, vec![make_sst(7, missing_sst_cid, b"m", b"z", false)]),
        )
        .unwrap();

    let left = ShardRecord {
        shard_id: 2,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: corrupt_manifest_cid,
        manifest_gen: 1,
        route_epoch: 1,
        size_bytes: 0,
        state: "active".to_string(),
    };
    let right = ShardRecord {
        shard_id: 3,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: ok_manifest_with_missing_sst,
        manifest_gen: 1,
        route_epoch: 1,
        size_bytes: 0,
        state: "active".to_string(),
    };
    sz.apply_split(1, b"m", left, right, &[]).unwrap();
    sz.save_snapshot(&store).unwrap();

    let report = audit_cluster(&store, &sz, &[], None, false, 3600);
    assert!(report.issues.iter().any(|i| matches!(
        i,
        FsckIssue::CorruptManifestChunk { shard_id: 2, chunk_id, .. }
        if *chunk_id == corrupt_manifest_cid
    )));
    assert!(report.issues.contains(&FsckIssue::MissingSstChunk {
        shard_id: 3,
        sst_id: 7,
        chunk_id: missing_sst_cid,
    }));

    // Now test MissingManifestChunk directly on shard 2.
    store.delete_chunk(corrupt_manifest_cid).unwrap();
    let report2 = audit_cluster(&store, &sz, &[], None, false, 3600);
    assert!(report2.issues.contains(&FsckIssue::MissingManifestChunk {
        shard_id: 2,
        chunk_id: corrupt_manifest_cid,
    }));
}

#[test]
fn detects_shared_ref_count_mismatch_too_low_and_too_high() {
    let (store, sz, shared_sst_cid, _, _) = setup_split_cluster();

    // Too low (recorded 1, actual 2).
    sz.update_shared_ref(shared_sst_cid, -1);
    let low_report = audit_cluster(&store, &sz, &[], None, false, 3600);
    assert!(low_report.issues.contains(&FsckIssue::SharedRefCountMismatch {
        chunk_id: shared_sst_cid,
        recorded: 1,
        actual: 2,
    }));

    // Too high (recorded 3, actual 2).
    sz.update_shared_ref(shared_sst_cid, 2);
    let high_report = audit_cluster(&store, &sz, &[], None, false, 3600);
    assert!(high_report.issues.contains(&FsckIssue::SharedRefCountMismatch {
        chunk_id: shared_sst_cid,
        recorded: 3,
        actual: 2,
    }));
}

#[test]
fn detects_watermark_regression() {
    let (store, sz, _, _, _) = setup_split_cluster();
    let report = audit_cluster(&store, &sz, &[(2, 25, 20)], None, false, 3600);
    assert!(report.issues.contains(&FsckIssue::WatermarkRegression {
        source_shard_id: 2,
        watermark: 25,
        max_committed_seq: 20,
    }));
}

#[test]
fn gc_orphans_respects_min_age_and_preserves_live_chunks() {
    let (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid) = setup_split_cluster();
    let root_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(root_ptr[..16].try_into().unwrap());

    let young_orphan = 0x9000_0001_u128;
    let old_orphan = 0x9000_0002_u128;
    let inv = MockInventory::new([
        (root_cid, 9999),
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (young_orphan, 100),
        (old_orphan, 7200),
    ]);

    let report = audit_cluster(&store, &sz, &[], Some(&inv), true, 3600);
    assert_eq!(report.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![old_orphan]);
    assert!(report.issues.contains(&FsckIssue::OrphanChunk {
        chunk_id: young_orphan,
        age_secs: 100,
    }));
    assert!(report.issues.contains(&FsckIssue::OrphanChunk {
        chunk_id: old_orphan,
        age_secs: 7200,
    }));
}

#[test]
fn root_meta_load_error_disables_orphan_gc() {
    struct ErrRootStore;

    impl ClusterMetaStore for ErrRootStore {
        fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
            Err("simulated root meta read error".to_string())
        }
        fn cas_root_meta_pointer(
            &self,
            _expected: Option<&[u8]>,
            _new_val: &[u8],
        ) -> Result<bool, String> {
            Ok(false)
        }
        fn put_chunk(&self, _chunk_id: u128, _data: Vec<u8>) -> Result<(), String> {
            Ok(())
        }
        fn get_chunk(&self, _chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
            Ok(None)
        }
        fn delete_chunk(&self, _chunk_id: u128) -> Result<(), String> {
            Ok(())
        }
        fn acquire_or_renew_lease(
            &self,
            _node_id: u64,
            _addr: &str,
            _ttl_ms: u64,
            _now_ms: u64,
        ) -> Result<u64, String> {
            Ok(1)
        }
        fn release_lease(&self, _node_id: u64, _epoch: u64) -> Result<(), String> {
            Ok(())
        }
        fn get_lease(
            &self,
            _node_id: u64,
            _now_ms: u64,
        ) -> Result<Option<(String, u64, u64)>, String> {
            Ok(None)
        }
        fn list_leases(&self, _now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
            Ok(Vec::new())
        }
        fn get_range(&self, _chunk_id: u128, _offset: u64, _len: u32) -> Result<Vec<u8>, String> {
            Err("simulated range read error".to_string())
        }
        fn seal_chunk(&self, _chunk_id: u128, _epoch: u64) -> Result<u64, String> {
            Err("simulated seal error".to_string())
        }
    }

    let sz = ShardZero::new();
    let candidate_chunk = 0xDEAD_BEEF_u128;
    let inv = MockInventory::new([(candidate_chunk, 9999)]);

    let report = audit_cluster(&ErrRootStore, &sz, &[], Some(&inv), true, 60);
    assert!(
        report
            .issues
            .iter()
            .any(|i| matches!(i, FsckIssue::CorruptRootMeta { .. })),
        "expected CorruptRootMeta, got: {:?}",
        report.issues
    );
    assert_eq!(report.reaped_orphans, 0, "GC must be disabled on root-meta error");
    assert!(
        inv.deleted().is_empty(),
        "no chunk may be deleted when root-meta failed to load"
    );
}

#[test]
fn draining_shard_and_snapshot_ref_chunks_are_protected_from_gc() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("draining_tbl", "range", "CREATE TABLE draining_tbl (id INT)");

    let draining_sst_cid = 0x5000_0001_u128;
    let draining_manifest_cid = 0x5000_0002_u128;
    let draining_log_cid = 0x5000_0003_u128;
    let orphan_cid = 0x5000_9999_u128;

    store.put_chunk(draining_sst_cid, b"sst".to_vec()).unwrap();
    store
        .put_chunk(
            draining_manifest_cid,
            make_manifest_bytes(1, vec![make_sst(1, draining_sst_cid, b"a", b"z", false)]),
        )
        .unwrap();
    store.put_chunk(draining_log_cid, b"log".to_vec()).unwrap();

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.update_shard_manifest(1, draining_manifest_cid, 1);
    sz.save_snapshot(&store).unwrap();

    // Mark shard 1 as draining and attach a log_manifest_chunk_id in the persisted snapshot.
    let ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(ptr[..16].try_into().unwrap());
    let mut json: serde_json::Value =
        serde_json::from_slice(&store.get_chunk(root_cid).unwrap().unwrap()).unwrap();
    json["sys_shards"]["1"]["state"] = serde_json::json!("draining");
    json["sys_shards"]["1"]["log_manifest_chunk_id"] = serde_json::json!(draining_log_cid);
    store
        .put_chunk(root_cid, serde_json::to_vec(&json).unwrap())
        .unwrap();
    let sz_reloaded = ShardZero::load_or_new(&store).unwrap();

    let inv = MockInventory::new([
        (root_cid, 9999),
        (draining_sst_cid, 9999),
        (draining_manifest_cid, 9999),
        (draining_log_cid, 9999),
        (orphan_cid, 9999),
    ]);

    let report = audit_cluster(&store, &sz_reloaded, &[], Some(&inv), true, 60);
    assert_eq!(report.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![orphan_cid]);
}

#[test]
fn gc_orphans_with_barrier_blocks_live_pin_and_lagging_outbox_and_deletes_safe_orphan() {
    let (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid) = setup_split_cluster();
    let root_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(root_ptr[..16].try_into().unwrap());

    let pinned_orphan = 0x9100_0001_u128;
    let free_orphan = 0x9100_0002_u128;
    let young_orphan = 0x9100_0003_u128;
    let inv = InMemoryChunkInventory::new([
        (root_cid, 9999),
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (pinned_orphan, 9999),
        (free_orphan, 9999),
        (young_orphan, 10),
    ]);

    let mut pins = TempPinTable::new();
    pins.pin(pinned_orphan.to_le_bytes().to_vec(), 60_000, 1_000)
        .unwrap();

    // 1. Lagging outbox barrier blocks ALL orphan deletion.
    let lagging = OutboxBarrier::lagging(2_000);
    let r1 = gc_orphans_with_barrier(&store, &sz, &[], &inv, &pins, &lagging, 3600);
    assert_eq!(r1.reaped_orphans, 0);
    assert!(inv.deleted().is_empty());
    assert!(inv.contains(pinned_orphan));
    assert!(inv.contains(free_orphan));

    // 2. Caught-up barrier deletes unpinned zero-ref orphan past min_age_secs,
    //    but MUST preserve live-pinned orphan and young orphan.
    let caught_up = OutboxBarrier::caught_up(2_000);
    let r2 = gc_orphans_with_barrier(&store, &sz, &[], &inv, &pins, &caught_up, 3600);
    assert_eq!(r2.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![free_orphan]);
    assert!(inv.contains(pinned_orphan));
    assert!(inv.contains(young_orphan));

    // 3. Once pin expires, caught-up barrier reaps the formerly pinned orphan.
    let after_expiry = OutboxBarrier::caught_up(62_000);
    let r3 = gc_orphans_with_barrier(&store, &sz, &[], &inv, &pins, &after_expiry, 3600);
    assert_eq!(r3.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![free_orphan, pinned_orphan]);
    assert!(!inv.contains(pinned_orphan));
    assert!(inv.contains(young_orphan));
}

#[test]
fn negative_ref_count_blocks_gc_and_protects_chunk() {
    let (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid) = setup_split_cluster();
    let root_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(root_ptr[..16].try_into().unwrap());

    let bad_chunk_cid = 0x7777_0001_u128;
    let orphan_cid = 0x7777_9999_u128;

    let mut json: serde_json::Value =
        serde_json::from_slice(&store.get_chunk(root_cid).unwrap().unwrap()).unwrap();
    json["sys_shared_sst_refs"][bad_chunk_cid.to_string()] = serde_json::json!({
        "chunk_id": bad_chunk_cid,
        "ref_count": -1,
    });
    store
        .put_chunk(root_cid, serde_json::to_vec(&json).unwrap())
        .unwrap();

    let inv = InMemoryChunkInventory::new([
        (root_cid, 9999),
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (bad_chunk_cid, 9999),
        (orphan_cid, 9999),
    ]);

    let report = audit_cluster(&store, &sz, &[], Some(&inv), true, 60);
    assert!(report.issues.contains(&FsckIssue::NegativeRefCount {
        chunk_id: bad_chunk_cid,
        value: -1,
    }));
    assert_eq!(report.reaped_orphans, 0);
    assert!(inv.deleted().is_empty());
    assert!(inv.contains(bad_chunk_cid));
    assert!(inv.contains(orphan_cid));
}

#[test]
fn watermark_regression_blocks_gc() {
    let (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid) = setup_split_cluster();
    let root_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(root_ptr[..16].try_into().unwrap());
    let orphan_cid = 0x8888_9999_u128;

    let inv = InMemoryChunkInventory::new([
        (root_cid, 9999),
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (orphan_cid, 9999),
    ]);

    let report = audit_cluster(&store, &sz, &[(2, 50, 40)], Some(&inv), true, 60);
    assert!(report.issues.contains(&FsckIssue::WatermarkRegression {
        source_shard_id: 2,
        watermark: 50,
        max_committed_seq: 40,
    }));
    assert_eq!(report.reaped_orphans, 0);
    assert!(inv.deleted().is_empty());
    assert!(inv.contains(orphan_cid));
}

#[test]
fn delete_chunk_error_is_reported() {
    struct FailDeleteInventory(u128);

    impl ChunkInventory for FailDeleteInventory {
        fn list_chunks_with_age(&self) -> Vec<(u128, u64)> {
            vec![(self.0, 9999)]
        }

        fn delete_chunk(&self, _chunk_id: u128) -> Result<(), String> {
            Err("simulated delete failure".to_string())
        }
    }

    let (store, sz, _, _, _) = setup_split_cluster();
    let orphan_cid = 0x9999_0001_u128;
    let inv = FailDeleteInventory(orphan_cid);

    let report = audit_cluster(&store, &sz, &[], Some(&inv), true, 60);
    assert_eq!(report.reaped_orphans, 0);
    assert!(report.issues.contains(&FsckIssue::DeleteChunkError {
        chunk_id: orphan_cid,
        err: "simulated delete failure".to_string(),
    }));
}

#[test]
fn barrier_now_ms_u64_max_blocks_gc() {
    let (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid) = setup_split_cluster();
    let root_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(root_ptr[..16].try_into().unwrap());
    let orphan_cid = 0xAAAA_0001_u128;

    let inv = InMemoryChunkInventory::new([
        (root_cid, 9999),
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (orphan_cid, 9999),
    ]);

    let pins = TempPinTable::new();
    let skewed = OutboxBarrier::caught_up(u64::MAX);
    let report = gc_orphans_with_barrier(&store, &sz, &[], &inv, &pins, &skewed, 60);
    assert!(report.issues.contains(&FsckIssue::InvalidBarrierTimestamp {
        now_ms: u64::MAX,
    }));
    assert_eq!(report.reaped_orphans, 0);
    assert!(inv.deleted().is_empty());
    assert!(inv.contains(orphan_cid));
}

#[test]
fn split_parent_shard_chunks_are_protected_from_gc() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("split_prot", "range", "CREATE TABLE split_prot (id INT)");

    let parent_sst_cid = 0xBBBB_0001_u128;
    let parent_manifest_cid = 0xBBBB_0002_u128;
    let parent_log_cid = 0xBBBB_0003_u128;
    let orphan_cid = 0xBBBB_9999_u128;

    store.put_chunk(parent_sst_cid, b"parent-sst".to_vec()).unwrap();
    store
        .put_chunk(
            parent_manifest_cid,
            make_manifest_bytes(1, vec![make_sst(1, parent_sst_cid, b"a", b"z", false)]),
        )
        .unwrap();
    store.put_chunk(parent_log_cid, b"parent-log".to_vec()).unwrap();

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.update_shard_manifest(1, parent_manifest_cid, 1);
    let left = ShardRecord {
        shard_id: 2,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: 0,
        manifest_gen: 0,
        route_epoch: 1,
        size_bytes: 0,
        state: "active".to_string(),
    };
    let right = ShardRecord {
        shard_id: 3,
        group_id: grp.group_id,
        low_key: Vec::new(),
        high_key: Vec::new(),
        owner_node_id: 1,
        owner_addr: "127.0.0.1:9001".to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id: 0,
        manifest_gen: 0,
        route_epoch: 1,
        size_bytes: 0,
        state: "active".to_string(),
    };
    sz.apply_split(1, b"m", left, right, &[]).unwrap();
    sz.save_snapshot(&store).unwrap();

    // Attach log_manifest_chunk_id to the split parent shard in the snapshot.
    let ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(ptr[..16].try_into().unwrap());
    let mut json: serde_json::Value =
        serde_json::from_slice(&store.get_chunk(root_cid).unwrap().unwrap()).unwrap();
    json["sys_shards"]["1"]["log_manifest_chunk_id"] = serde_json::json!(parent_log_cid);
    store
        .put_chunk(root_cid, serde_json::to_vec(&json).unwrap())
        .unwrap();
    let sz_reloaded = ShardZero::load_or_new(&store).unwrap();
    assert_eq!(sz_reloaded.get_shard(1).unwrap().state, "split");

    let inv = InMemoryChunkInventory::new([
        (root_cid, 9999),
        (parent_sst_cid, 9999),
        (parent_manifest_cid, 9999),
        (parent_log_cid, 9999),
        (orphan_cid, 9999),
    ]);

    let report = audit_cluster(&store, &sz_reloaded, &[], Some(&inv), true, 60);
    assert_eq!(report.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![orphan_cid]);
    assert!(inv.contains(parent_sst_cid));
    assert!(inv.contains(parent_manifest_cid));
    assert!(inv.contains(parent_log_cid));
}

#[test]
fn detects_missing_unbounded_outer_shard_coverage() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("bounded", "range", "CREATE TABLE bounded (id INT)");

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.save_snapshot(&store).unwrap();

    // Patch sole active shard to cover ["a", "z"] instead of (-inf, +inf).
    let ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(ptr[..16].try_into().unwrap());
    let mut json: serde_json::Value =
        serde_json::from_slice(&store.get_chunk(root_cid).unwrap().unwrap()).unwrap();
    json["sys_shards"]["1"]["low_key"] = serde_json::json!(b"a".to_vec());
    json["sys_shards"]["1"]["high_key"] = serde_json::json!(b"z".to_vec());
    store
        .put_chunk(root_cid, serde_json::to_vec(&json).unwrap())
        .unwrap();
    let sz_bounded = ShardZero::load_or_new(&store).unwrap();

    let report = audit_cluster(&store, &sz_bounded, &[], None, false, 3600);
    assert!(report.issues.contains(&FsckIssue::ShardRangeGap {
        group_id: grp.group_id,
        boundary: "-inf".to_string(),
        shard_id: 1,
        actual_key: b"a".to_vec(),
    }));
    assert!(report.issues.contains(&FsckIssue::ShardRangeGap {
        group_id: grp.group_id,
        boundary: "+inf".to_string(),
        shard_id: 1,
        actual_key: b"z".to_vec(),
    }));
}

#[test]
fn gc_orphans_with_barrier_protects_persisted_root_snapshot_shard_missing_from_stale_shard_zero() {
    let store = InMemoryClusterStore::new();
    let sz_live = ShardZero::new();
    let grp = sz_live.register_table_group("persisted", "range", "CREATE TABLE persisted (id INT)");

    let live_sst_cid = 0xCCCC_0001_u128;
    let live_manifest_cid = 0xCCCC_0002_u128;
    let live_log_cid = 0xCCCC_0003_u128;
    let orphan_cid = 0xCCCC_9999_u128;

    store.put_chunk(live_sst_cid, b"live-sst".to_vec()).unwrap();
    store
        .put_chunk(
            live_manifest_cid,
            make_manifest_bytes(1, vec![make_sst(1, live_sst_cid, b"a", b"z", false)]),
        )
        .unwrap();
    store.put_chunk(live_log_cid, b"live-log".to_vec()).unwrap();

    sz_live.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz_live.update_shard_manifest(1, live_manifest_cid, 1);
    sz_live.save_snapshot(&store).unwrap();

    // Attach log_manifest_chunk_id to shard 1 in the persisted root snapshot.
    let ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let root_cid = u128::from_le_bytes(ptr[..16].try_into().unwrap());
    let mut json: serde_json::Value =
        serde_json::from_slice(&store.get_chunk(root_cid).unwrap().unwrap()).unwrap();
    json["sys_shards"]["1"]["log_manifest_chunk_id"] = serde_json::json!(live_log_cid);
    store
        .put_chunk(root_cid, serde_json::to_vec(&json).unwrap())
        .unwrap();

    // Pass a completely stale/empty ShardZero missing shard 1.
    let stale_sz = ShardZero::new();
    assert!(stale_sz.get_shard(1).is_none());

    let inv = InMemoryChunkInventory::new([
        (root_cid, 9999),
        (live_sst_cid, 9999),
        (live_manifest_cid, 9999),
        (live_log_cid, 9999),
        (orphan_cid, 9999),
    ]);
    let pins = TempPinTable::new();
    let barrier = OutboxBarrier::caught_up(2_000);

    let report = gc_orphans_with_barrier(&store, &stale_sz, &[], &inv, &pins, &barrier, 60);
    assert_eq!(report.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![orphan_cid]);
    assert!(inv.contains(live_sst_cid));
    assert!(inv.contains(live_manifest_cid));
    assert!(inv.contains(live_log_cid));
    assert!(inv.contains(root_cid));
}
