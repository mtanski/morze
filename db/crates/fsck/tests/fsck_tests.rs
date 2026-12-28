use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest, SstMeta, ValueEntry};
use morzedb_fsck::{
    audit_cluster, gc_orphans_with_barrier, ChunkInventory, FsckIssue, InMemoryChunkInventory,
    OutboxBarrier, PoolChunkBackend, SnodeChunkInventory,
};
use morzedb_dbnode::meta::{
    decode_shard_record, read_sst_entries, RootMetaPointer, CF_SHARDS,
};
use morzedb_dbnode::{ClusterMetaStore, InMemoryClusterStore, ShardRecord, ShardZero, TempPinTable};

fn collect_root_chunks(store: &InMemoryClusterStore) -> Vec<u128> {
    let ptr_bytes = store.get_root_meta_pointer().unwrap().unwrap();
    let ptr = RootMetaPointer::decode(&ptr_bytes).unwrap();
    let mut out = vec![ptr.manifest_chunk_id, ptr.log_manifest_chunk_id];
    let manifest_bytes = store.get_chunk(ptr.manifest_chunk_id).unwrap().unwrap();
    let manifest = LsmManifest::decode(&manifest_bytes).unwrap();
    for sst in manifest.iter_all_ssts() {
        out.push(sst.chunk_id_128());
    }
    out
}

fn encode_test_shard_record(rec: &ShardRecord) -> Vec<u8> {
    let put_bytes = |out: &mut Vec<u8>, b: &[u8]| {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    };
    let mut out = Vec::new();
    out.extend_from_slice(&rec.shard_id.to_le_bytes());
    out.extend_from_slice(&rec.group_id.to_le_bytes());
    put_bytes(&mut out, &rec.low_key);
    put_bytes(&mut out, &rec.high_key);
    out.extend_from_slice(&rec.owner_node_id.to_le_bytes());
    put_bytes(&mut out, rec.owner_addr.as_bytes());
    out.extend_from_slice(&rec.owner_lane.to_le_bytes());
    out.extend_from_slice(&rec.host_lease_epoch.to_le_bytes());
    out.extend_from_slice(&rec.log_manifest_chunk_id.to_le_bytes());
    out.extend_from_slice(&rec.manifest_chunk_id.to_le_bytes());
    out.extend_from_slice(&rec.manifest_gen.to_le_bytes());
    out.extend_from_slice(&rec.route_epoch.to_le_bytes());
    out.extend_from_slice(&rec.size_bytes.to_le_bytes());
    put_bytes(&mut out, rec.state.as_bytes());
    out
}

fn patch_root_shard(
    store: &InMemoryClusterStore,
    target_shard_id: u64,
    f: impl FnOnce(&mut ShardRecord),
) {
    let ptr_bytes = store.get_root_meta_pointer().unwrap().unwrap();
    let ptr = RootMetaPointer::decode(&ptr_bytes).unwrap();
    let manifest_bytes = store.get_chunk(ptr.manifest_chunk_id).unwrap().unwrap();
    let mut manifest = LsmManifest::decode(&manifest_bytes).unwrap();
    let sst_meta = manifest.cf_levels(CF_SHARDS).unwrap()[0][0].clone();
    let sst_cid = sst_meta.chunk_id_128();
    let sst_bytes = store.get_chunk(sst_cid).unwrap().unwrap();

    let mut eng = LsmEngine::new(LsmConfig::default());
    let mut f = Some(f);
    for (k, v) in read_sst_entries(&sst_bytes).unwrap() {
        if let ValueEntry::Put(val) = v {
            let mut rec = decode_shard_record(&val).unwrap();
            if rec.shard_id == target_shard_id {
                if let Some(func) = f.take() {
                    func(&mut rec);
                }
            }
            eng.put_cf(CF_SHARDS, k, encode_test_shard_record(&rec), 99);
        }
    }
    eng.freeze_memtable_cf(CF_SHARDS);
    let new_sst_cid = sst_cid ^ 0x0010_0000_0000_0000;
    let (new_meta, new_sst_bytes) = eng
        .build_l0_sst_cf(CF_SHARDS, new_sst_cid as u64, (new_sst_cid >> 64) as u64)
        .unwrap();
    store.put_chunk(new_sst_cid, new_sst_bytes).unwrap();
    manifest.cf_levels_mut(CF_SHARDS, 4)[0] = vec![new_meta];
    store
        .put_chunk(ptr.manifest_chunk_id, manifest.encode())
        .unwrap();
}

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

    // Inject an overlapping shard by patching the binary CF_SHARDS SST.
    sz.save_snapshot(&store).unwrap();
    patch_root_shard(&store, 2, |rec| rec.high_key = b"p".to_vec());
    let sz_overlap = ShardZero::load_or_new(&store).unwrap();
    let report = audit_cluster(&store, &sz_overlap, &[], None, false, 3600);
    assert!(report.issues.contains(&FsckIssue::OverlappingShards {
        group_id: grp.group_id,
        shard_a: 2,
        shard_b: 3,
    }));

    // Gap: shard 2 ends at "f", shard 3 starts at "m".
    patch_root_shard(&store, 2, |rec| rec.high_key = b"f".to_vec());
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
    let young_orphan = 0x9000_0001_u128;
    let old_orphan = 0x9000_0002_u128;
    let mut entries: Vec<(u128, u64)> = collect_root_chunks(&store)
        .into_iter()
        .map(|cid| (cid, 9999))
        .collect();
    entries.extend([
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (young_orphan, 100),
        (old_orphan, 7200),
    ]);
    let inv = MockInventory::new(entries);

    let report = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        3600,
    );
    assert_eq!(report.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![old_orphan]);
    assert!(
        !report.issues.contains(&FsckIssue::OrphanChunk {
            chunk_id: young_orphan,
            age_secs: 100,
        }),
        "young orphan below min_age_secs must not be reported as OrphanChunk"
    );
    assert!(
        !report.issues.contains(&FsckIssue::OrphanChunk {
            chunk_id: old_orphan,
            age_secs: 7200,
        }),
        "cleanly reaped old orphan must not be reported as OrphanChunk"
    );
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
        fn append_chunk(&self, _chunk_id: u128, _offset: u64, _bytes: &[u8]) -> Result<u64, String> {
            Err("simulated append error".to_string())
        }
        fn acquire_or_renew_shard0_lease(
            &self,
            _owner_node_id: u64,
            _owner_addr: &str,
            _ttl_ms: u64,
            _now_ms: u64,
        ) -> Result<u64, String> {
            Ok(1)
        }
        fn release_shard0_lease(&self, _epoch: u64) -> Result<(), String> {
            Ok(())
        }
        fn get_shard0_lease(&self, _now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
            Ok(None)
        }
        fn next_cluster_epoch(&self) -> Result<u64, String> {
            Ok(1)
        }
    }

    let sz = ShardZero::new();
    let candidate_chunk = 0xDEAD_BEEF_u128;
    let inv = MockInventory::new([(candidate_chunk, 9999)]);

    let report = gc_orphans_with_barrier(
        &ErrRootStore,
        &sz,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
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
    store
        .put_chunk(
            draining_log_cid,
            morze_log::encode_manifest(&morze_log::LogManifest {
                log_name: "draining".to_string(),
                epoch: 1,
                next_seg_id: 1,
                trimmed_lsn: 0,
                segments: Vec::new(),
            })
            .unwrap(),
        )
        .unwrap();

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.update_shard_manifest(1, draining_manifest_cid, 1);
    sz.save_snapshot(&store).unwrap();

    // Mark shard 1 as draining and attach a log_manifest_chunk_id in the persisted binary snapshot.
    patch_root_shard(&store, 1, |rec| {
        rec.state = "draining".to_string();
        rec.log_manifest_chunk_id = draining_log_cid;
    });
    let sz_reloaded = ShardZero::load_or_new(&store).unwrap();

    let mut entries: Vec<(u128, u64)> = collect_root_chunks(&store)
        .into_iter()
        .map(|cid| (cid, 9999))
        .collect();
    entries.extend([
        (draining_sst_cid, 9999),
        (draining_manifest_cid, 9999),
        (draining_log_cid, 9999),
        (orphan_cid, 9999),
    ]);
    let inv = MockInventory::new(entries);

    let report = gc_orphans_with_barrier(
        &store,
        &sz_reloaded,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
    assert_eq!(report.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![orphan_cid]);
}

#[test]
fn gc_orphans_with_barrier_blocks_live_pin_and_lagging_outbox_and_deletes_safe_orphan() {
    let (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid) = setup_split_cluster();

    let pinned_orphan = 0x9100_0001_u128;
    let free_orphan = 0x9100_0002_u128;
    let young_orphan = 0x9100_0003_u128;
    let mut entries: Vec<(u128, u64)> = collect_root_chunks(&store)
        .into_iter()
        .map(|cid| (cid, 9999))
        .collect();
    entries.extend([
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (pinned_orphan, 9999),
        (free_orphan, 9999),
        (young_orphan, 10),
    ]);
    let inv = InMemoryChunkInventory::new(entries);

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
fn corrupt_root_pointer_crc_blocks_gc_and_protects_chunks() {
    let (store, sz, shared_sst_cid, left_manifest_cid, right_manifest_cid) = setup_split_cluster();
    let root_chunks = collect_root_chunks(&store);
    let mut bad_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    // Flip a bit in the CRC32 trailer of the MZR2 root pointer.
    let last = bad_ptr.len() - 1;
    bad_ptr[last] ^= 0xFF;
    let orig_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    store
        .cas_root_meta_pointer(Some(&orig_ptr), &bad_ptr)
        .unwrap();

    let orphan_cid = 0x7777_9999_u128;
    let mut entries: Vec<(u128, u64)> = root_chunks.into_iter().map(|cid| (cid, 9999)).collect();
    entries.extend([
        (shared_sst_cid, 9999),
        (left_manifest_cid, 9999),
        (right_manifest_cid, 9999),
        (orphan_cid, 9999),
    ]);
    let inv = InMemoryChunkInventory::new(entries);

    let report = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
    assert!(report
        .issues
        .iter()
        .any(|i| matches!(i, FsckIssue::CorruptRootMeta { err } if err.contains("CRC32"))));
    assert_eq!(report.reaped_orphans, 0);
    assert!(inv.deleted().is_empty());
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

    let report = gc_orphans_with_barrier(
        &store,
        &sz,
        &[(2, 50, 40)],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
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

    let report = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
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
    store
        .put_chunk(
            parent_log_cid,
            morze_log::encode_manifest(&morze_log::LogManifest {
                log_name: "parent".to_string(),
                epoch: 1,
                next_seg_id: 1,
                trimmed_lsn: 0,
                segments: Vec::new(),
            })
            .unwrap(),
        )
        .unwrap();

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

    // Attach log_manifest_chunk_id to the split parent shard in the binary snapshot.
    patch_root_shard(&store, 1, |rec| rec.log_manifest_chunk_id = parent_log_cid);
    let sz_reloaded = ShardZero::load_or_new(&store).unwrap();
    assert_eq!(sz_reloaded.get_shard(1).unwrap().state, "split");

    let mut entries: Vec<(u128, u64)> = collect_root_chunks(&store)
        .into_iter()
        .map(|cid| (cid, 9999))
        .collect();
    entries.extend([
        (parent_sst_cid, 9999),
        (parent_manifest_cid, 9999),
        (parent_log_cid, 9999),
        (orphan_cid, 9999),
    ]);
    let inv = InMemoryChunkInventory::new(entries);

    let report = gc_orphans_with_barrier(
        &store,
        &sz_reloaded,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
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
    patch_root_shard(&store, 1, |rec| {
        rec.low_key = b"a".to_vec();
        rec.high_key = b"z".to_vec();
    });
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
    store
        .put_chunk(
            live_log_cid,
            morze_log::encode_manifest(&morze_log::LogManifest {
                log_name: "live".to_string(),
                epoch: 1,
                next_seg_id: 1,
                trimmed_lsn: 0,
                segments: Vec::new(),
            })
            .unwrap(),
        )
        .unwrap();

    sz_live.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz_live.update_shard_manifest(1, live_manifest_cid, 1);
    sz_live.save_snapshot(&store).unwrap();

    // Attach log_manifest_chunk_id to shard 1 in the persisted binary root snapshot.
    patch_root_shard(&store, 1, |rec| rec.log_manifest_chunk_id = live_log_cid);

    // Pass a completely stale/empty ShardZero missing shard 1.
    let stale_sz = ShardZero::new();
    assert!(stale_sz.get_shard(1).is_none());

    let root_chunks = collect_root_chunks(&store);
    let root_cid = root_chunks[0];
    let mut entries: Vec<(u128, u64)> = root_chunks.into_iter().map(|cid| (cid, 9999)).collect();
    entries.extend([
        (live_sst_cid, 9999),
        (live_manifest_cid, 9999),
        (live_log_cid, 9999),
        (orphan_cid, 9999),
    ]);
    let inv = InMemoryChunkInventory::new(entries);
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

#[test]
fn gc_orphans_protects_live_wal_segments_from_shard_log_manifest() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("wal_gc", "range", "CREATE TABLE wal_gc (id INT)");

    let lm_cid = 0xDDDD_0001_u128;
    let wal_seg_cid = 0xDDDD_0002_u128;
    let orphan_cid = 0xDDDD_9999_u128;

    let lm_bytes = morze_log::encode_manifest(&morze_log::LogManifest {
        log_name: "shard-1".to_string(),
        epoch: 1,
        next_seg_id: 2,
        trimmed_lsn: 0,
        segments: vec![morze_log::SegmentMeta {
            seg_id: 1,
            pool_id: 0,
            chunk_id: wal_seg_cid,
            start_lsn: 1,
            end_lsn: Some(10),
            byte_len: 512,
            sealed: true,
        }],
    })
    .unwrap();
    store.put_chunk(lm_cid, lm_bytes).unwrap();
    store.put_chunk(wal_seg_cid, b"wal-data".to_vec()).unwrap();

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.log_manifest_store().put(1, lm_cid, 1);
    sz.save_snapshot(&store).unwrap();

    let mut entries: Vec<(u128, u64)> = collect_root_chunks(&store)
        .into_iter()
        .map(|cid| (cid, 9999))
        .collect();
    entries.extend([
        (lm_cid, 9999),
        (wal_seg_cid, 9999),
        (orphan_cid, 9999),
    ]);
    let inv = InMemoryChunkInventory::new(entries);

    let report = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
    assert_eq!(report.reaped_orphans, 1);
    assert_eq!(inv.deleted(), vec![orphan_cid]);
    assert!(inv.contains(lm_cid));
    assert!(inv.contains(wal_seg_cid));
}

#[test]
fn corrupt_root_log_manifest_flags_corrupt_root_meta_and_blocks_gc() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    sz.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    sz.save_snapshot(&store).unwrap();

    let ptr_bytes = store.get_root_meta_pointer().unwrap().unwrap();
    let ptr = RootMetaPointer::decode(&ptr_bytes).unwrap();
    store
        .put_chunk(ptr.log_manifest_chunk_id, b"corrupt-root-lm".to_vec())
        .unwrap();

    let orphan_cid = 0xEEEE_9999_u128;
    let inv = InMemoryChunkInventory::new(vec![(orphan_cid, 9999)]);
    let report = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
    assert!(report
        .issues
        .iter()
        .any(|i| matches!(i, FsckIssue::CorruptRootMeta { err } if err.contains("log manifest"))));
    assert_eq!(report.reaped_orphans, 0);
    assert!(inv.contains(orphan_cid));
}

#[test]
fn parse_binary_root_manifest_honors_l0_tombstone_over_l1() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("tomb", "range", "CREATE TABLE tomb (id INT)");

    let stale_log_cid = 0xF000_0001_u128;
    let orphan_cid = 0xF000_9999_u128;

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.ensure_shard(2, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.save_snapshot(&store).unwrap();

    // Point shard 2 at a stale/missing log manifest in the persisted snapshot.
    patch_root_shard(&store, 2, |rec| rec.log_manifest_chunk_id = stale_log_cid);

    let ptr_bytes = store.get_root_meta_pointer().unwrap().unwrap();
    let ptr = RootMetaPointer::decode(&ptr_bytes).unwrap();
    let manifest_bytes = store.get_chunk(ptr.manifest_chunk_id).unwrap().unwrap();
    let mut manifest = LsmManifest::decode(&manifest_bytes).unwrap();

    // Move shard SST to L1 and add an L0 tombstone for shard 2.
    let old_l0 = std::mem::take(&mut manifest.cf_levels_mut(CF_SHARDS, 4)[0]);
    manifest.cf_levels_mut(CF_SHARDS, 4)[1] = old_l0;

    let mut eng = LsmEngine::new(LsmConfig::default());
    eng.delete_cf(CF_SHARDS, 2u64.to_be_bytes().to_vec(), 999);
    eng.freeze_memtable_cf(CF_SHARDS);
    let tomb_cid = 0xF000_0002_u128;
    let (tomb_meta, tomb_bytes) = eng
        .build_l0_sst_cf(CF_SHARDS, tomb_cid as u64, (tomb_cid >> 64) as u64)
        .unwrap();
    store.put_chunk(tomb_cid, tomb_bytes).unwrap();
    manifest.cf_levels_mut(CF_SHARDS, 4)[0].push(tomb_meta);
    store
        .put_chunk(ptr.manifest_chunk_id, manifest.encode())
        .unwrap();

    // Because shard 2 is tombstoned in L0, stale_log_cid must NOT be treated as live/missing.
    let sz_reloaded = ShardZero::load_or_new(&store).unwrap();
    let inv = InMemoryChunkInventory::new(vec![(orphan_cid, 9999)]);
    let report = gc_orphans_with_barrier(
        &store,
        &sz_reloaded,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
    assert!(!report.issues.iter().any(|i| matches!(
        i,
        FsckIssue::MissingManifestChunk { chunk_id, .. } if *chunk_id == stale_log_cid
    )));
    assert_eq!(report.reaped_orphans, 1);
}

struct MockPoolBackend {
    chunks: Mutex<Vec<u128>>,
    deleted: Mutex<Vec<u128>>,
    fail_list: Mutex<Option<String>>,
}

impl MockPoolBackend {
    fn new(chunks: impl IntoIterator<Item = u128>) -> Self {
        Self {
            chunks: Mutex::new(chunks.into_iter().collect()),
            deleted: Mutex::new(Vec::new()),
            fail_list: Mutex::new(None),
        }
    }

    fn set_chunks(&self, chunks: impl IntoIterator<Item = u128>) {
        *self.chunks.lock().unwrap() = chunks.into_iter().collect();
    }

    fn set_fail_list(&self, err: Option<&str>) {
        *self.fail_list.lock().unwrap() = err.map(str::to_string);
    }

    fn deleted(&self) -> Vec<u128> {
        self.deleted.lock().unwrap().clone()
    }
}

impl PoolChunkBackend for MockPoolBackend {
    fn list_all_pool_chunks(&self) -> Result<Vec<u128>, String> {
        if let Some(err) = self.fail_list.lock().unwrap().clone() {
            return Err(err);
        }
        let mut ids = self.chunks.lock().unwrap().clone();
        ids.sort();
        ids.dedup();
        Ok(ids)
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        self.chunks.lock().unwrap().retain(|&id| id != chunk_id);
        self.deleted.lock().unwrap().push(chunk_id);
        Ok(())
    }
}

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_seen_state_path(label: &str) -> (PathBuf, PathBuf) {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb-fsck-{label}-{}-{seq}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("seen-state.json");
    (dir, path)
}

#[test]
fn snode_inventory_first_scan_records_age_zero_and_second_scan_reaps_only_orphans() {
    let (dir, seen_path) = temp_seen_state_path("two-scan");
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("snode_gc", "range", "CREATE TABLE snode_gc (id INT)");

    let live_lm = 0xAA01_0001_u128;
    let orphan_old = 0xAA01_9001_u128;
    let orphan_new = 0xAA01_9002_u128;

    let lm_bytes = morze_log::encode_manifest(&morze_log::LogManifest {
        log_name: "shard-1".to_string(),
        epoch: 1,
        next_seg_id: 1,
        trimmed_lsn: 0,
        segments: Vec::new(),
    })
    .unwrap();
    store.put_chunk(live_lm, lm_bytes).unwrap();
    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 1);
    sz.log_manifest_store().put(1, live_lm, 1);
    sz.save_snapshot(&store).unwrap();

    let mut initial = collect_root_chunks(&store);
    initial.extend([live_lm, orphan_old]);
    let backend = MockPoolBackend::new(initial.clone());

    // First scan at t=1000: brand-new orphan has age 0, must NOT be reaped with min_age_secs=300.
    let inv1 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_000).unwrap();
    let snap1 = inv1.refresh().unwrap();
    assert!(snap1.iter().all(|&(_, age)| age == 0));
    let report1 = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv1,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        300,
    );
    assert_eq!(report1.reaped_orphans, 0);
    assert!(backend.deleted().is_empty());
    assert!(seen_path.exists());

    // Second scan at t=1300 with a newly appearing orphan_new:
    // orphan_old has age 300 (reaped), orphan_new has age 0 (spared), live chunks spared.
    let mut second = initial;
    second.push(orphan_new);
    backend.set_chunks(second);
    let inv2 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_300).unwrap();
    let snap2: BTreeMap<u128, u64> = inv2.refresh().unwrap().into_iter().collect();
    assert_eq!(snap2.get(&orphan_old), Some(&300));
    assert_eq!(snap2.get(&orphan_new), Some(&0));

    let report2 = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv2,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        300,
    );
    assert_eq!(report2.reaped_orphans, 1);
    assert_eq!(backend.deleted(), vec![orphan_old]);

    // Reload persisted seen-state: deleted orphan_old must be pruned, orphan_new preserved at t=1300.
    let inv3 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_400).unwrap();
    let persisted = inv3.seen_map();
    assert!(!persisted.contains_key(&orphan_old));
    assert_eq!(persisted.get(&orphan_new), Some(&1_300));
    assert_eq!(persisted.get(&live_lm), Some(&1_000));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snode_inventory_prunes_disappeared_chunks_on_refresh() {
    let (dir, seen_path) = temp_seen_state_path("prune");
    let gone = 0xBB01_0001_u128;
    let kept = 0xBB01_0002_u128;
    let backend = MockPoolBackend::new([gone, kept]);

    let inv1 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 500).unwrap();
    inv1.refresh().unwrap();
    assert!(inv1.seen_map().contains_key(&gone));
    assert!(inv1.seen_map().contains_key(&kept));

    backend.set_chunks([kept]);
    let inv2 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 600).unwrap();
    inv2.refresh().unwrap();

    let reloaded = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 700).unwrap();
    let map = reloaded.seen_map();
    assert!(!map.contains_key(&gone));
    assert_eq!(map.get(&kept), Some(&500));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snode_inventory_corrupt_seen_state_and_max_timestamp_fail_closed() {
    let (dir, seen_path) = temp_seen_state_path("corrupt");
    let backend = MockPoolBackend::new([0xCC01_0001_u128]);

    fs::write(&seen_path, b"{not-valid-json").unwrap();
    let err = match SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_000) {
        Ok(_) => panic!("expected corrupt JSON seen-state to fail closed"),
        Err(e) => e,
    };
    assert!(err.contains("corrupt seen-state"));

    fs::write(&seen_path, br#"{"not_a_chunk_id": 100}"#).unwrap();
    assert!(SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_000).is_err());

    fs::write(
        &seen_path,
        format!(r#"{{"0x01": {}}}"#, u64::MAX).as_bytes(),
    )
    .unwrap();
    assert!(SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_000).is_err());

    let _ = fs::remove_dir_all(&dir);
    let (dir2, seen_path2) = temp_seen_state_path("max-ts");
    assert!(SnodeChunkInventory::with_now_secs(&backend, &seen_path2, u64::MAX).is_err());
    let _ = fs::remove_dir_all(&dir2);
}

#[test]
fn snode_inventory_failing_lister_fails_closed_without_deletions_or_state_clobber() {
    let (dir, seen_path) = temp_seen_state_path("fail-list");
    let cid = 0xDD01_0001_u128;
    let backend = MockPoolBackend::new([cid]);

    let inv1 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 100).unwrap();
    inv1.refresh().unwrap();

    backend.set_fail_list(Some("snode 127.0.0.1:9999 unreachable"));
    let inv2 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 500).unwrap();
    let err = inv2.refresh().unwrap_err();
    assert!(err.contains("unreachable"));
    assert!(backend.deleted().is_empty());

    // Previously persisted first-seen timestamp must remain intact.
    let reloaded = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 500).unwrap();
    assert_eq!(reloaded.seen_map().get(&cid), Some(&100));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cli_gc_orphans_without_seen_state_exits_with_code_2() {
    let bin = env!("CARGO_BIN_EXE_morzedb-fsck");
    let output = Command::new(bin)
        .args(["--cnode-peers", "1=127.0.0.1:19999", "--gc-orphans"])
        .output()
        .expect("spawn morzedb-fsck");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("--seen-state"),
        "expected stderr to mention --seen-state, got: {stderr}"
    );
}

#[test]
fn snode_inventory_rejects_duplicate_hex_and_decimal_alias_keys() {
    let (dir, seen_path) = temp_seen_state_path("dup-alias");
    let backend = MockPoolBackend::new([16_u128]);

    fs::write(&seen_path, br#"{"0x10": 100, "16": 200}"#).unwrap();
    let err = match SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_000) {
        Ok(_) => panic!("expected duplicate decimal/hex alias keys to fail closed"),
        Err(e) => e,
    };
    assert!(err.contains("duplicate chunk id"), "unexpected error: {err}");

    fs::write(&seen_path, br#"{"0x10": 100, "0X0010": 200}"#).unwrap();
    let err = match SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_000) {
        Ok(_) => panic!("expected duplicate hex alias keys to fail closed"),
        Err(e) => e,
    };
    assert!(err.contains("duplicate chunk id"), "unexpected error: {err}");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snode_inventory_backwards_clock_skew_yields_age_zero() {
    let (dir, seen_path) = temp_seen_state_path("clock-skew");
    let cid = 0xEE01_0001_u128;
    let backend = MockPoolBackend::new([cid]);

    let inv1 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 2_000).unwrap();
    inv1.refresh().unwrap();

    // Clock jumps backwards relative to persisted first_seen=2000.
    let inv2 = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_500).unwrap();
    let snap = inv2.refresh().unwrap();
    assert_eq!(snap, vec![(cid, 0)]);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snode_inventory_delete_chunk_preserves_in_memory_state_when_persist_fails() {
    let (dir, seen_path) = temp_seen_state_path("persist-fail");
    let cid = 0xFF01_0001_u128;
    let backend = MockPoolBackend::new([cid]);

    let inv = SnodeChunkInventory::with_now_secs(&backend, &seen_path, 1_000).unwrap();
    inv.refresh().unwrap();

    // Replace the seen-state file with a directory so atomic rename fails.
    fs::remove_file(&seen_path).unwrap();
    fs::create_dir(&seen_path).unwrap();

    let err = inv.delete_chunk(cid).unwrap_err();
    assert!(
        err.contains("failed to atomically replace seen-state"),
        "unexpected error: {err}"
    );
    // In-memory state must remain untouched after persist failure.
    assert_eq!(inv.seen_map().get(&cid), Some(&1_000));
    assert_eq!(inv.list_chunks_with_age(), vec![(cid, 0)]);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn fsck_cli_validates_flags_and_documents_outbox_barrier() {
    let bin = env!("CARGO_BIN_EXE_morzedb-fsck");

    let out = Command::new(bin)
        .args(["--cnode-peers", "1=127.0.0.1:9001", "--gc-orphans"])
        .output()
        .expect("run morzedb-fsck");
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--seen-state"),
        "expected --seen-state error, got: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = Command::new(bin)
        .args(["--cnode-peers", "0=127.0.0.1:9001"])
        .output()
        .expect("run morzedb-fsck");
    assert_eq!(out.status.code(), Some(2));

    let out = Command::new(bin)
        .args(["--cnode-peers", "1=127.0.0.1:9001,1=127.0.0.1:9002"])
        .output()
        .expect("run morzedb-fsck");
    assert_eq!(out.status.code(), Some(2));

    let out = Command::new(bin)
        .args(["--cnode-peers", "1=127.0.0.1:9001", "--tenant-id", "bad/tenant"])
        .output()
        .expect("run morzedb-fsck");
    assert_eq!(out.status.code(), Some(2));

    let out = Command::new(bin).arg("--help").output().expect("run --help");
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(
        help.contains("--assume-outbox-caught-up"),
        "expected --assume-outbox-caught-up in --help: {help}"
    );
    assert!(
        help.contains("--dry-run"),
        "expected --dry-run in --help: {help}"
    );
    assert!(
        help.contains("Two-pass orphan GC runbook"),
        "expected two-pass GC runbook in --help: {help}"
    );
    assert!(
        help.contains("MORZEDB_AUTH_TOKEN"),
        "expected MORZEDB_AUTH_TOKEN in --help: {help}"
    );

    // --dry-run with --gc-orphans still validates --seen-state requirement.
    let out = Command::new(bin)
        .args(["--cnode-peers", "1=127.0.0.1:9001", "--gc-orphans", "--dry-run"])
        .output()
        .expect("run morzedb-fsck --dry-run");
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--seen-state"),
        "expected --seen-state error with --dry-run, got: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn fsck_issue_display_is_human_readable() {
    let cases = vec![
        (
            FsckIssue::MissingRootMetaPointer,
            "missing root metadata pointer",
        ),
        (
            FsckIssue::CorruptRootMeta {
                err: "bad crc".to_string(),
            },
            "bad crc",
        ),
        (
            FsckIssue::OverlappingShards {
                group_id: 7,
                shard_a: 1,
                shard_b: 2,
            },
            "overlapping shards in group 7: shard 1 and shard 2",
        ),
        (
            FsckIssue::GapBetweenShards {
                group_id: 3,
                expected_low: vec![0xaa],
                actual_low: vec![0xbb],
            },
            "key range gap in group 3: expected low key 0xaa but found 0xbb",
        ),
        (
            FsckIssue::MissingSstChunk {
                shard_id: 5,
                sst_id: 9,
                chunk_id: 0xdead,
            },
            "sst_id=9",
        ),
        (
            FsckIssue::OrphanChunk {
                chunk_id: 0x1234,
                age_secs: 4200,
            },
            "age=4200s",
        ),
        (
            FsckIssue::InvalidBarrierTimestamp { now_ms: u64::MAX },
            "invalid orphan GC barrier timestamp",
        ),
    ];
    for (issue, expected_substr) in cases {
        let rendered = issue.to_string();
        assert!(
            rendered.contains(expected_substr),
            "expected '{rendered}' to contain '{expected_substr}'"
        );
        assert!(
            !rendered.contains("FsckIssue::"),
            "Display output should be human-readable, got: {rendered}"
        );
    }
}

#[test]
fn fsck_audit_cluster_dry_run_never_deletes_orphans() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    sz.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    sz.save_snapshot(&store).unwrap();

    let orphan_cid = 0xCAFE_0001_u128;
    let inv = InMemoryChunkInventory::new(vec![(orphan_cid, 9999)]);
    let report = audit_cluster(&store, &sz, &[], Some(&inv), false, 60);
    assert_eq!(report.reaped_orphans, 0);
    assert!(inv.deleted().is_empty());
    assert!(inv.contains(orphan_cid));
    assert!(report.issues.iter().any(|i| matches!(
        i,
        FsckIssue::OrphanChunk { chunk_id, age_secs } if *chunk_id == orphan_cid && *age_secs == 9999
    )));
}

#[test]
fn fsck_audit_cluster_cleanly_reaped_orphans_and_young_orphans_omit_orphan_issue() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    sz.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    sz.save_snapshot(&store).unwrap();

    let old_orphan = 0xCAFE_0010_u128;
    let young_orphan = 0xCAFE_0011_u128;
    let inv = InMemoryChunkInventory::new(vec![(old_orphan, 120), (young_orphan, 10)]);
    let report = gc_orphans_with_barrier(
        &store,
        &sz,
        &[],
        &inv,
        &TempPinTable::new(),
        &OutboxBarrier::caught_up(1_000),
        60,
    );
    assert_eq!(report.reaped_orphans, 1);
    assert!(!inv.contains(old_orphan));
    assert!(inv.contains(young_orphan));
    assert!(
        !report
            .issues
            .iter()
            .any(|i| matches!(i, FsckIssue::OrphanChunk { .. })),
        "cleanly reaped and young orphans must not produce OrphanChunk issues: {:?}",
        report.issues
    );
}
