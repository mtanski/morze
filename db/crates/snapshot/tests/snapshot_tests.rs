use std::collections::BTreeMap;

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest};
use morzedb_mdnode::{
    ClusterMetaStore, InMemoryClusterStore, ShardRecord, ShardZero, TempPinTable,
    MAX_TEMP_PIN_ENTRIES,
};
use morzedb_snapshot::{plan_shard_splits, plan_splits, SnapshotError, SnapshotHandle, SplitReader};

const CF_DATA: u32 = 0;
const CF_INDEX: u32 = 1;

fn build_and_store_sst(
    store: &InMemoryClusterStore,
    cf_id: u32,
    chunk_id: u128,
    puts: &[(&[u8], &[u8])],
    deletes: &[&[u8]],
    start_lsn: u64,
) -> (LsmEngine, u128, morze_lsm::SstMeta) {
    let mut engine = LsmEngine::new(LsmConfig::default());
    let mut lsn = start_lsn;
    for (k, v) in puts {
        engine.put_cf(cf_id, k.to_vec(), v.to_vec(), lsn);
        lsn += 1;
    }
    for k in deletes {
        engine.delete_cf(cf_id, k.to_vec(), lsn);
        lsn += 1;
    }
    engine.freeze_memtable_cf(cf_id);
    let (meta, bytes) = engine
        .build_l0_sst_cf(cf_id, chunk_id as u64, (chunk_id >> 64) as u64)
        .expect("build sst");
    store.put_chunk(meta.chunk_id_128(), bytes).unwrap();
    engine.commit_flush_cf(cf_id, meta.clone(), lsn);
    (engine, meta.chunk_id_128(), meta)
}

fn store_manifest(store: &InMemoryClusterStore, chunk_id: u128, manifest: &LsmManifest) -> u128 {
    store.put_chunk(chunk_id, manifest.encode()).unwrap();
    chunk_id
}

fn make_shard_record(
    shard_id: u64,
    group_id: u64,
    low_key: Vec<u8>,
    high_key: Vec<u8>,
    manifest_chunk_id: u128,
    addr: &str,
) -> ShardRecord {
    ShardRecord {
        shard_id,
        group_id,
        low_key,
        high_key,
        owner_node_id: shard_id,
        owner_addr: addr.to_string(),
        owner_lane: 0,
        host_lease_epoch: 1,
        log_manifest_chunk_id: 0,
        manifest_chunk_id,
        manifest_gen: 1,
        route_epoch: 1,
        size_bytes: 1024,
        state: "active".to_string(),
    }
}

#[test]
fn snapshot_reads_frozen_state_after_live_mutations_and_tombstones() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("events", "range", "CREATE TABLE events (k TEXT, v TEXT)");

    // Build initial shard 1 SST containing both CF_DATA and CF_INDEX.
    let sst1_cid = 0x1001_u128;
    let (_, _, data_meta) = build_and_store_sst(
        &store,
        CF_DATA,
        sst1_cid,
        &[(b"a", b"v1"), (b"b", b"v2"), (b"c", b"v3")],
        &[],
        1,
    );
    let sst_idx_cid = 0x1002_u128;
    let (_, _, idx_meta) = build_and_store_sst(
        &store,
        CF_INDEX,
        sst_idx_cid,
        &[(b"idx:a", b"1"), (b"idx:b", b"2")],
        &[],
        10,
    );
    let mut manifest = LsmManifest::new(LsmConfig::default().num_levels);
    manifest.manifest_gen = 1;
    manifest.cf_levels_mut(CF_DATA, manifest.levels.len())[0].push(data_meta);
    manifest.cf_levels_mut(CF_INDEX, manifest.levels.len())[0].push(idx_meta);
    let m1_cid = store_manifest(&store, 0x2001_u128, &manifest);

    // Split shard 1 into shard 2 [empty, "m") and shard 3 ["m", empty).
    let sst2_cid = 0x1003_u128;
    let (_, _, s3_meta) = build_and_store_sst(
        &store,
        CF_DATA,
        sst2_cid,
        &[(b"m", b"vm"), (b"z", b"vz")],
        &[],
        20,
    );
    let mut m3 = LsmManifest::new(LsmConfig::default().num_levels);
    m3.manifest_gen = 1;
    m3.cf_levels_mut(CF_DATA, m3.levels.len())[0].push(s3_meta);
    let m3_cid = store_manifest(&store, 0x2003_u128, &m3);

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9101", 1);
    let left = make_shard_record(2, grp.group_id, Vec::new(), Vec::new(), m1_cid, "127.0.0.1:9101");
    let right = make_shard_record(3, grp.group_id, Vec::new(), Vec::new(), m3_cid, "127.0.0.1:9102");
    sz.apply_split(1, b"m", left, right, &[]).unwrap();

    // Capture snapshot and pin all chunks.
    let mut pins = TempPinTable::new();
    let now_ms = 1_000;
    let ttl_ms = 60_000;
    let mut snap = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, now_ms, ttl_ms)
        .expect("capture snapshot");
    assert_eq!(snap.shards.len(), 2);
    assert!(pins.is_pinned(&m1_cid.to_le_bytes(), now_ms));
    assert!(pins.is_pinned(&sst1_cid.to_le_bytes(), now_ms));
    assert!(pins.is_pinned(&sst_idx_cid.to_le_bytes(), now_ms));
    assert!(pins.is_pinned(&m3_cid.to_le_bytes(), now_ms));
    assert!(pins.is_pinned(&sst2_cid.to_le_bytes(), now_ms));

    // Mutate the live engine AFTER snapshot capture: overwrite "a", delete "b", insert "d".
    let sst_mut_cid = 0x1099_u128;
    let (_, _, mut_meta) = build_and_store_sst(
        &store,
        CF_DATA,
        sst_mut_cid,
        &[(b"a", b"v1-new"), (b"d", b"v4-new")],
        &[b"b"],
        100,
    );
    let mut m1_new = manifest.clone();
    m1_new.manifest_gen = 2;
    m1_new.cf_levels_mut(CF_DATA, m1_new.levels.len())[0].push(mut_meta);
    let m1_new_cid = store_manifest(&store, 0x2099_u128, &m1_new);
    sz.update_shard_manifest(2, m1_new_cid, 2);

    // Plan splits on CF_DATA across both shards and read directly from immutable SST chunks.
    let data_splits = plan_splits(&snap, CF_DATA, 0);
    assert_eq!(data_splits.len(), 2);
    assert_eq!(data_splits[0].snode_hint, "127.0.0.1:9101");
    assert_eq!(data_splits[1].snode_hint, "127.0.0.1:9102");

    let mut collected = BTreeMap::new();
    for split in &data_splits {
        let shard = snap.shard(split.shard_id).expect("snapshot shard");
        let mut reader = SplitReader::open(shard, split).expect("open split reader");
        for (k, v) in reader.collect_all(&store).expect("collect split") {
            collected.insert(k, v);
        }
    }
    let expected: BTreeMap<Vec<u8>, Vec<u8>> = [
        (b"a".to_vec(), b"v1".to_vec()),
        (b"b".to_vec(), b"v2".to_vec()),
        (b"c".to_vec(), b"v3".to_vec()),
        (b"m".to_vec(), b"vm".to_vec()),
        (b"z".to_vec(), b"vz".to_vec()),
    ]
    .into_iter()
    .collect();
    assert_eq!(collected, expected);

    // Verify CF_INDEX splits also read cleanly.
    let idx_splits = plan_splits(&snap, CF_INDEX, 0);
    assert_eq!(idx_splits.len(), 1);
    let idx_shard = snap.shard(idx_splits[0].shard_id).unwrap();
    let idx_rows = SplitReader::open(idx_shard, &idx_splits[0])
        .unwrap()
        .collect_all(&store)
        .unwrap();
    assert_eq!(
        idx_rows,
        vec![
            (b"idx:a".to_vec(), b"1".to_vec()),
            (b"idx:b".to_vec(), b"2".to_vec()),
        ]
    );

    // Pins protect old SST chunks from orphan GC until released.
    assert!(!pins.can_gc_target(&sst1_cid.to_le_bytes(), 0, now_ms + 100, true));
    assert!(!pins.can_gc_target(&m1_cid.to_le_bytes(), 0, now_ms + 100, true));

    let expected_released = snap.pinned_chunks.len();
    let released = snap.release(&mut pins);
    assert_eq!(released, expected_released);
    assert!(snap.pinned_chunks.is_empty());
    assert!(pins.can_gc_target(&sst1_cid.to_le_bytes(), 0, now_ms + 100, true));
    assert!(pins.can_gc_target(&m1_cid.to_le_bytes(), 0, now_ms + 100, true));
}

#[test]
fn split_reader_enforces_clamp_bounds_across_split_siblings() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("orders", "range", "CREATE TABLE orders (id INT)");

    // Build one parent SST spanning [a, f].
    let parent_sst_cid = 0x3001_u128;
    let (_, _, parent_meta) = build_and_store_sst(
        &store,
        CF_DATA,
        parent_sst_cid,
        &[
            (b"a", b"1"),
            (b"b", b"2"),
            (b"c", b"3"),
            (b"d", b"4"),
            (b"e", b"5"),
            (b"f", b"6"),
        ],
        &[],
        1,
    );
    let mut parent_manifest = LsmManifest::new(LsmConfig::default().num_levels);
    parent_manifest.cf_levels_mut(CF_DATA, parent_manifest.levels.len())[0].push(parent_meta);

    // Split manifest at "d" so left has clamp_high="d" and right has clamp_low="d".
    let split_res = parent_manifest.split_manifest(b"d").expect("split manifest");
    let left_m_cid = store_manifest(&store, 0x3010_u128, &split_res.left);
    let right_m_cid = store_manifest(&store, 0x3011_u128, &split_res.right);

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9201", 1);
    let left = make_shard_record(2, grp.group_id, Vec::new(), Vec::new(), left_m_cid, "127.0.0.1:9201");
    let right = make_shard_record(3, grp.group_id, Vec::new(), Vec::new(), right_m_cid, "127.0.0.1:9202");
    sz.apply_split(1, b"d", left, right, &[parent_sst_cid]).unwrap();

    let mut pins = TempPinTable::new();
    let snap = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, 1_000, 60_000)
        .expect("capture split snapshot");

    let splits = plan_splits(&snap, CF_DATA, 0);
    assert_eq!(splits.len(), 2);

    let left_split = splits.iter().find(|s| s.shard_id == 2).unwrap();
    let right_split = splits.iter().find(|s| s.shard_id == 3).unwrap();

    let left_rows = SplitReader::open(snap.shard(2).unwrap(), left_split)
        .unwrap()
        .collect_all(&store)
        .unwrap();
    let right_rows = SplitReader::open(snap.shard(3).unwrap(), right_split)
        .unwrap()
        .collect_all(&store)
        .unwrap();

    assert_eq!(
        left_rows,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ]
    );
    assert_eq!(
        right_rows,
        vec![
            (b"d".to_vec(), b"4".to_vec()),
            (b"e".to_vec(), b"5".to_vec()),
            (b"f".to_vec(), b"6".to_vec()),
        ]
    );
}

#[test]
fn capture_fails_without_evicting_when_pin_table_is_full() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("full_pin", "range", "CREATE TABLE full_pin (id INT)");

    let sst_cid = 0x4001_u128;
    let (_, _, meta) =
        build_and_store_sst(&store, CF_DATA, sst_cid, &[(b"k", b"v")], &[], 1);
    let mut m = LsmManifest::new(LsmConfig::default().num_levels);
    m.cf_levels_mut(CF_DATA, m.levels.len())[0].push(meta);
    let m_cid = store_manifest(&store, 0x4002_u128, &m);

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9301", 1);
    sz.update_shard_manifest(1, m_cid, 1);

    let mut pins = TempPinTable::new();
    let now_ms = 1_000;
    for i in 0..MAX_TEMP_PIN_ENTRIES {
        pins.pin(format!("live-{i}").into_bytes(), 60_000, now_ms)
            .unwrap();
    }

    let err = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, now_ms, 60_000)
        .expect_err("capture must fail when pin table is full");
    assert!(matches!(err, SnapshotError::PinFailed(_)), "got: {err:?}");
    // Existing live pins must remain completely intact.
    assert_eq!(pins.len(), MAX_TEMP_PIN_ENTRIES);
    assert!(pins.is_pinned(b"live-0", now_ms));
    assert!(!pins.is_pinned(&sst_cid.to_le_bytes(), now_ms));
    assert!(!pins.is_pinned(&m_cid.to_le_bytes(), now_ms));
}

#[test]
fn concurrent_snapshots_refcount_shared_pins_and_double_release_is_safe() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("shared", "range", "CREATE TABLE shared (id INT)");

    let sst_cid = 0x5001_u128;
    let (_, _, meta) = build_and_store_sst(&store, CF_DATA, sst_cid, &[(b"a", b"1")], &[], 1);
    let mut m = LsmManifest::new(LsmConfig::default().num_levels);
    m.cf_levels_mut(CF_DATA, m.levels.len())[0].push(meta);
    let m_cid = store_manifest(&store, 0x5002_u128, &m);

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9401", 1);
    sz.update_shard_manifest(1, m_cid, 1);

    let mut pins = TempPinTable::new();
    let now_ms = 1_000;
    let mut snap_a = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, now_ms, 30_000)
        .expect("capture snap_a");
    let mut snap_b = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, now_ms + 10, 60_000)
        .expect("capture snap_b");

    // Releasing snap_a TWICE while snap_b is live must NOT decrement snap_b's refcount (rc == 1).
    assert_eq!(snap_a.release(&mut pins), 0);
    assert_eq!(snap_a.release(&mut pins), 0);
    assert!(pins.is_pinned(&sst_cid.to_le_bytes(), now_ms + 20));
    assert!(pins.is_pinned(&m_cid.to_le_bytes(), now_ms + 20));

    // Releasing snap_b removes the final refcount (proving snap_b still held rc == 1).
    let expected_b = snap_b.pinned_chunks.len();
    assert_eq!(snap_b.release(&mut pins), expected_b);
    assert!(!pins.is_pinned(&sst_cid.to_le_bytes(), now_ms + 20));
    assert!(!pins.is_pinned(&m_cid.to_le_bytes(), now_ms + 20));

    // Double-release is a safe no-op.
    assert_eq!(snap_b.release(&mut pins), 0);
    assert!(pins.is_empty());

    // Round-trip serialization preserves refcounts (MTP2).
    pins.pin(sst_cid.to_le_bytes().to_vec(), 60_000, now_ms)
        .unwrap();
    pins.pin(sst_cid.to_le_bytes().to_vec(), 60_000, now_ms)
        .unwrap();
    let encoded = pins.serialize();
    let mut decoded = TempPinTable::deserialize(&encoded).expect("deserialize MTP2");
    assert!(!decoded.unpin(&sst_cid.to_le_bytes()));
    assert!(decoded.is_pinned(&sst_cid.to_le_bytes(), now_ms + 1));
    assert!(decoded.unpin(&sst_cid.to_le_bytes()));
    assert!(!decoded.is_pinned(&sst_cid.to_le_bytes(), now_ms + 1));
}

#[test]
fn split_reader_from_shard_reconciles_l0_overwrites_and_tombstones() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("l0_merge", "range", "CREATE TABLE l0_merge (k TEXT)");

    // Older L0 SST: a=old, b=del-me, c=keep.
    let sst_old_cid = 0x6001_u128;
    let (_, _, old_meta) = build_and_store_sst(
        &store,
        CF_DATA,
        sst_old_cid,
        &[(b"a", b"old"), (b"b", b"del-me"), (b"c", b"keep")],
        &[],
        1,
    );
    // Newer L0 SST: overwrite a=new, tombstone b, insert d=fresh.
    let sst_new_cid = 0x6002_u128;
    let (_, _, mut new_meta) = build_and_store_sst(
        &store,
        CF_DATA,
        sst_new_cid,
        &[(b"a", b"new"), (b"d", b"fresh")],
        &[b"b"],
        10,
    );
    new_meta.sst_id = old_meta.sst_id + 1;

    let mut manifest = LsmManifest::new(LsmConfig::default().num_levels);
    manifest.manifest_gen = 2;
    let l0 = &mut manifest.cf_levels_mut(CF_DATA, manifest.levels.len())[0];
    l0.push(old_meta);
    l0.push(new_meta);
    let m_cid = store_manifest(&store, 0x6010_u128, &manifest);

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9501", 1);
    sz.update_shard_manifest(1, m_cid, 2);

    let mut pins = TempPinTable::new();
    let snap = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, 1_000, 60_000)
        .expect("capture l0 snapshot");
    let shard = snap.shard(1).expect("shard 1");

    let rows = SplitReader::from_shard(shard, CF_DATA, &store)
        .collect_all(&store)
        .expect("collect merged shard");
    assert_eq!(
        rows,
        vec![
            (b"a".to_vec(), b"new".to_vec()),
            (b"c".to_vec(), b"keep".to_vec()),
            (b"d".to_vec(), b"fresh".to_vec()),
        ]
    );
}

#[test]
fn plan_splits_respects_clamp_high_and_empty_manifest() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("clamped", "range", "CREATE TABLE clamped (k TEXT)");

    // Empty manifest yields zero splits.
    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9601", 1);
    let mut pins = TempPinTable::new();
    let empty_snap = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, 1_000, 60_000)
        .expect("capture empty snapshot");
    assert!(plan_splits(&empty_snap, CF_DATA, 0).is_empty());

    // SST with max_key="z" clamped to clamp_high="d".
    let sst_cid = 0x7001_u128;
    let (_, _, mut meta) =
        build_and_store_sst(&store, CF_DATA, sst_cid, &[(b"a", b"1"), (b"z", b"2")], &[], 1);
    meta.clamp_high = Some(b"d".to_vec());
    let mut manifest = LsmManifest::new(LsmConfig::default().num_levels);
    manifest.cf_levels_mut(CF_DATA, manifest.levels.len())[0].push(meta);
    let m_cid = store_manifest(&store, 0x7002_u128, &manifest);
    sz.update_shard_manifest(1, m_cid, 1);

    let snap = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, 1_000, 60_000)
        .expect("capture clamped snapshot");
    let splits = plan_splits(&snap, CF_DATA, 0);
    assert_eq!(splits.len(), 1);
    assert_eq!(splits[0].min_key, b"a".to_vec());
    assert_eq!(splits[0].max_key, b"d".to_vec());
}

#[test]
fn split_reader_propagates_get_range_errors() {
    struct ErrRangeStore;

    impl ClusterMetaStore for ErrRangeStore {
        fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
            Ok(None)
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
        fn append_chunk(&self, _chunk_id: u128, _offset: u64, _bytes: &[u8]) -> Result<u64, String> {
            Err("unsupported".to_string())
        }
        fn get_chunk(&self, _chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
            Ok(None)
        }
        fn delete_chunk(&self, _chunk_id: u128) -> Result<(), String> {
            Ok(())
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
            Err("simulated get_range io error".to_string())
        }
        fn seal_chunk(&self, _chunk_id: u128, _epoch: u64) -> Result<u64, String> {
            Err("unsupported".to_string())
        }
    }

    let store = InMemoryClusterStore::new();
    let (_, _, meta) =
        build_and_store_sst(&store, CF_DATA, 0x8001_u128, &[(b"a", b"1")], &[], 1);
    let mut reader = SplitReader::from_sst(CF_DATA, meta);
    let err = reader
        .next_kv(&ErrRangeStore)
        .expect_err("expected get_range error to propagate");
    assert!(
        matches!(err, SnapshotError::Store(ref msg) if msg.contains("simulated get_range")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn plan_shard_splits_and_batched_reader_reconcile_multi_level_overwrites_and_tombstones() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new();
    let grp = sz.register_table_group("batch_merge", "range", "CREATE TABLE batch_merge (k TEXT)");

    // Build an L1 base SST with 260 keys (k0000..k0259).
    let mut base_owned: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(260);
    for i in 0..260usize {
        base_owned.push((
            format!("k{i:04}").into_bytes(),
            format!("l1-{i:04}").into_bytes(),
        ));
    }
    let base_refs: Vec<(&[u8], &[u8])> = base_owned
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let (_, _, mut l1_meta) =
        build_and_store_sst(&store, CF_DATA, 0x9001_u128, &base_refs, &[], 1);
    l1_meta.level = 1;
    l1_meta.sst_id = 1;

    // Older L0 SST: overwrite every 5th key and delete every 7th key.
    let mut l0_old_puts_owned: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut l0_old_dels_owned: Vec<Vec<u8>> = Vec::new();
    for i in 0..260usize {
        if i % 5 == 0 {
            l0_old_puts_owned.push((
                format!("k{i:04}").into_bytes(),
                format!("l0-old-{i:04}").into_bytes(),
            ));
        }
        if i % 7 == 0 {
            l0_old_dels_owned.push(format!("k{i:04}").into_bytes());
        }
    }
    let l0_old_puts: Vec<(&[u8], &[u8])> = l0_old_puts_owned
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let l0_old_dels: Vec<&[u8]> = l0_old_dels_owned.iter().map(|k| k.as_slice()).collect();
    let (_, _, mut l0_old_meta) =
        build_and_store_sst(&store, CF_DATA, 0x9002_u128, &l0_old_puts, &l0_old_dels, 1_000);
    l0_old_meta.level = 0;
    l0_old_meta.sst_id = 2;

    // Newer L0 SST: overwrite every 10th key (including some previously tombstoned),
    // delete every 11th key, and insert 20 brand-new keys (k0260..k0279).
    let mut l0_new_puts_owned: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut l0_new_dels_owned: Vec<Vec<u8>> = Vec::new();
    for i in 0..260usize {
        if i % 10 == 0 {
            l0_new_puts_owned.push((
                format!("k{i:04}").into_bytes(),
                format!("l0-new-{i:04}").into_bytes(),
            ));
        } else if i % 11 == 0 {
            l0_new_dels_owned.push(format!("k{i:04}").into_bytes());
        }
    }
    for i in 260..280usize {
        l0_new_puts_owned.push((
            format!("k{i:04}").into_bytes(),
            format!("l0-fresh-{i:04}").into_bytes(),
        ));
    }
    let l0_new_puts: Vec<(&[u8], &[u8])> = l0_new_puts_owned
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let l0_new_dels: Vec<&[u8]> = l0_new_dels_owned.iter().map(|k| k.as_slice()).collect();
    let (_, _, mut l0_new_meta) =
        build_and_store_sst(&store, CF_DATA, 0x9003_u128, &l0_new_puts, &l0_new_dels, 2_000);
    l0_new_meta.level = 0;
    l0_new_meta.sst_id = 3;

    // Build expected reconciled map.
    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for (k, v) in &base_owned {
        expected.insert(k.clone(), v.clone());
    }
    for (k, v) in &l0_old_puts_owned {
        expected.insert(k.clone(), v.clone());
    }
    for k in &l0_old_dels_owned {
        expected.remove(k);
    }
    for (k, v) in &l0_new_puts_owned {
        expected.insert(k.clone(), v.clone());
    }
    for k in &l0_new_dels_owned {
        expected.remove(k);
    }
    assert!(expected.len() > 200);

    // Mount all three SSTs in shard 1 manifest (L0 oldest -> newest, L1 base).
    let mut manifest = LsmManifest::new(LsmConfig::default().num_levels);
    manifest.manifest_gen = 3;
    {
        let levels = manifest.cf_levels_mut(CF_DATA, manifest.levels.len());
        levels[0].push(l0_old_meta);
        levels[0].push(l0_new_meta);
        levels[1].push(l1_meta);
    }
    let m_cid = store_manifest(&store, 0x9010_u128, &manifest);

    sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9701", 1);
    sz.update_shard_manifest(1, m_cid, 3);

    let mut pins = TempPinTable::new();
    let snap = SnapshotHandle::capture(grp.group_id, &sz, &store, &mut pins, 1_000, 60_000)
        .expect("capture multi-level snapshot");

    // One-call shard split planner returns a single reconciled split for shard 1.
    let shard_splits = plan_shard_splits(&snap, CF_DATA);
    assert_eq!(shard_splits.len(), 1);
    assert_eq!(shard_splits[0].shard_id, 1);
    assert_eq!(shard_splits[0].sst_count, 3);
    assert!(shard_splits[0].estimated_bytes > 0);
    assert_eq!(shard_splits[0].manifest_chunk_id, m_cid);
    assert_eq!(shard_splits[0].snode_hint, "127.0.0.1:9701");

    let shard = snap.shard(shard_splits[0].shard_id).expect("shard 1");
    let rows = SplitReader::from_shard(shard, CF_DATA, &store)
        .collect_all(&store)
        .expect("collect batched reconciled rows");
    let actual: BTreeMap<Vec<u8>, Vec<u8>> = rows.iter().cloned().collect();
    // Ensure strictly ascending order with no duplicates.
    for pair in rows.windows(2) {
        assert!(pair[0].0 < pair[1].0, "out-of-order or duplicate key");
    }
    assert_eq!(actual, expected);
}
