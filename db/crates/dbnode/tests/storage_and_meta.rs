//! Integration tests for `morzedb-dbnode` config, storage, manifest CAS,
//! WAL replay/trim, zero-copy split/snapshot, `ShardZero`, leases, and outbox.

use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use morze_lsm::{CompressionCodec, LsmConfig, LsmEngine};
use morzedb_dbnode::{
    default_lsm_config, host_lease_key, now_ms, root_meta_key, shard0_lease_key,
    shard0_snapshot_path, shard_manifest_path, shard_manifest_ptr_key, shard_sst_path,
    validate_tenant_id, DbFsBackend, DbStorageError, DbnodeConfig, DeferredUnlinkQueue,
    HostLeaseManager, InMemoryFsBackend, LeaseFence, LfsShardStorage, OutboxBatchItem,
    OutboxDrainer, RootMetaPointer, Shard0LeaseManager, ShardManifestFile, ShardManifestPtr,
    ShardZero, ShardZeroSnapshot, SstFileId, TempPinTable, DEFAULT_FAILOVER_POLL_MS,
    DEFAULT_LEASE_TTL_MS, DEFAULT_MANIFEST_GC_GRACE_MS, DEFAULT_MAX_WAL_SEG_BYTES,
    DEFAULT_MAX_WAL_SEG_EXTENTS, MAX_TEMP_PIN_TTL_MS, MAX_U48,
};
use morzedb_turso_lsm::{drive_get_cf, encode_batch, WalBatch, WalOp, RESP_EXEC};

fn test_lsm_config() -> LsmConfig {
    let mut cfg = LsmConfig::default();
    cfg.num_levels = 4;
    cfg.block_size = 512;
    cfg.l0_compaction_trigger = 2;
    cfg.level_size_base_bytes = 64 * 1024;
    cfg.target_sst_bytes = 4 * 1024;
    cfg.max_cached_bytes = 1024 * 1024;
    cfg.max_meta_cache_bytes = 1024 * 1024;
    cfg
}

fn make_wal_frame(tx_seq: u64, key: &[u8], val: &[u8]) -> Vec<u8> {
    let batch = WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 7,
        request_id: tx_seq,
        tx_seq,
        rows_affected: 1,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: key.to_vec(),
            val: val.to_vec(),
        }],
    };
    encode_batch(&batch).expect("encode WAL batch")
}

#[test]
fn config_defaults_toml_lsm_and_validation() {
    let def = DbnodeConfig::default();
    assert_eq!(def.failover_poll_ms, DEFAULT_FAILOVER_POLL_MS);
    assert_eq!(def.lease_ttl_ms, DEFAULT_LEASE_TTL_MS);
    assert_eq!(def.manifest_gc_grace_ms, DEFAULT_MANIFEST_GC_GRACE_MS);
    assert_eq!(def.max_wal_seg_bytes, DEFAULT_MAX_WAL_SEG_BYTES);
    assert_eq!(def.max_wal_seg_extents, DEFAULT_MAX_WAL_SEG_EXTENTS);
    assert!(def.auth_token.is_none());
    assert!(def.auth_tenants.is_empty());
    assert_eq!(DbnodeConfig::for_test().failover_poll_ms, 0);
    assert!(def.validate().is_ok());

    let raw = r#"
node_id = 3
tenant_id = "acme_prod-1"
pool_id = 2
cluster_uuid = "0x1234"
bind_addr = "127.0.0.1:9500"
cnode_peers = ["127.0.0.1:7100"]
max_wal_seg_bytes = 1048576
max_wal_seg_extents = 8
auth_token = "secret-admin"

[[auth_tenants]]
tenant_id = "acme_prod-1"
token = "tenant-tok"
capabilities = 7

[lsm]
num_levels = 5
l0_compaction_trigger = 3
l0_backpressure_threshold = 9
level_pool_ids = [1, 1, 2, 3, 3]
level_compression = ["none", "lz4", "zstd"]
l2_compression = "zstd"
"#;
    let parsed = DbnodeConfig::from_toml_str(raw).expect("parse valid TOML");
    assert_eq!(parsed.node_id, 3);
    assert_eq!(parsed.tenant_id, "acme_prod-1");
    assert_eq!(parsed.cluster_uuid, 0x1234);
    assert_eq!(parsed.max_wal_seg_bytes, 1_048_576);
    assert_eq!(parsed.max_wal_seg_extents, 8);
    assert_eq!(parsed.auth_token.as_deref(), Some("secret-admin"));
    assert_eq!(parsed.auth_tenants.len(), 1);
    assert_eq!(parsed.lsm.level_pool_ids, vec![1, 1, 2, 3, 3]);
    assert_eq!(parsed.lsm.compression_for_level(0), CompressionCodec::None);
    assert_eq!(parsed.lsm.compression_for_level(1), CompressionCodec::Lz4);
    assert_eq!(parsed.lsm.compression_for_level(2), CompressionCodec::Zstd);
    assert_eq!(parsed.lsm.compression_for_level(4), CompressionCodec::Zstd);
    assert_eq!(parsed.lsm.l0_backpressure_threshold, 9);

    assert!(validate_tenant_id("").is_err());
    assert!(validate_tenant_id("bad/tenant").is_err());
    assert!(validate_tenant_id("bad tenant").is_err());
    assert!(DbnodeConfig::from_toml_str("tenant_id = \"../escape\"").is_err());
    assert!(DbnodeConfig::from_toml_str("nvme_cache_path = \"/tmp/x\"").is_err());
    assert_eq!(default_lsm_config().num_levels, 5);
}

#[test]
fn sst_file_id_bounds_and_codecs() {
    let fid = SstFileId::new(42, 0x1234_5678_9abc, 0x0fed_cba9_8765).expect("valid fid");
    let packed = fid.to_u128();
    assert_eq!(SstFileId::from_u128(packed), fid);
    assert_eq!(SstFileId::from_lo_hi(fid.chunk_lo(), fid.chunk_hi()), fid);
    assert!(SstFileId::new(1, MAX_U48 + 1, 1).is_err());
    assert!(SstFileId::new(1, 1, MAX_U48 + 1).is_err());

    let ptr = ShardManifestPtr {
        manifest_gen: 9,
        flushed_wal_seg: 4,
        flushed_tx_seq: 123,
    };
    let enc_ptr = ptr.encode();
    assert_eq!(ShardManifestPtr::decode(&enc_ptr).expect("decode ptr"), ptr);
    let mut bad_ptr = enc_ptr;
    bad_ptr[10] ^= 1;
    assert!(ShardManifestPtr::decode(&bad_ptr).is_err());

    let mf = ShardManifestFile {
        manifest_gen: 9,
        flushed_wal_seg: 4,
        flushed_tx_seq: 123,
        lsm_manifest_bytes: vec![1, 2, 3],
        catalog_bytes: vec![4, 5],
    };
    let enc_mf = mf.encode().expect("encode mf");
    assert_eq!(ShardManifestFile::decode(&enc_mf).expect("decode mf"), mf);
    let mut bad_mf = enc_mf;
    bad_mf[20] ^= 0xff;
    assert!(ShardManifestFile::decode(&bad_mf).is_err());

    let root = RootMetaPointer {
        snapshot_gen: 7,
        leader_epoch: 3,
    };
    assert_eq!(RootMetaPointer::decode(&root.encode()).unwrap(), root);
    let snap = ShardZeroSnapshot {
        snapshot_gen: 7,
        next_group_id: 2,
        next_shard_id: 5,
        next_ddl_seq: 2,
        latest_route_epoch: 4,
        table_groups: Vec::new(),
        shards: Vec::new(),
        ddl_history: Vec::new(),
    };
    let enc_snap = snap.encode().expect("encode snap");
    assert_eq!(ShardZeroSnapshot::decode(&enc_snap).unwrap(), snap);
}

#[test]
fn flush_manifest_cas_wal_roll_replay_trim_and_corruption() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut storage = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 256, 2);
    let shard_id = 10u64;
    let lease = mem
        .acquire_lease(&host_lease_key("t1", 1), 1, 5_000, now_ms())
        .expect("acquire host lease");
    let fence = LeaseFence {
        lease_key: lease.key,
        expected_owner: 1,
        expected_epoch: lease.lease_epoch,
    };

    // Append enough WAL frames to force multiple segment rolls.
    let mut segs = Vec::new();
    for seq in 1..=5u64 {
        let frame = make_wal_frame(seq, format!("k{seq}").as_bytes(), b"value-payload-123456");
        segs.push(storage.wal_append_batch(shard_id, &frame).expect("wal append"));
    }
    assert!(segs.windows(2).any(|w| w[1] > w[0]), "expected WAL segment roll");

    // Flush keys 1..=2 and commit manifest at flushed_wal_seg = segs[2] (seg 2),
    // which trims strictly older seg 1 while retaining active seg 2.
    let mut eng = LsmEngine::new(test_lsm_config());
    eng.put(b"k1".to_vec(), b"v1".to_vec(), 1);
    eng.put(b"k2".to_vec(), b"v2".to_vec(), 2);
    let flush = storage
        .flush_memtable_and_commit(
            shard_id,
            &mut eng,
            &[0],
            segs[2],
            2,
            b"cat".to_vec(),
            None,
            Some(&fence),
        )
        .expect("flush and commit");
    assert_eq!(flush.pointer.manifest_gen, 1);

    // Trim strictly obsolete WAL segments (< flushed_wal_seg); flushed_wal_seg is retained.
    let trim = storage
        .trim_obsolete_wal_segments(shard_id, flush.pointer.flushed_wal_seg)
        .expect("trim wal");
    assert!(!trim.trimmed_segments.is_empty());
    let remaining = storage.wal_list_segments(shard_id).expect("list wal");
    assert!(remaining.iter().all(|s| s.seg_seq >= flush.pointer.flushed_wal_seg));
    assert!(remaining.iter().any(|s| s.seg_seq == flush.pointer.flushed_wal_seg));

    // Replay remaining WAL into a fresh engine opened from the manifest.
    let (ptr, mf) = storage.load_manifest(shard_id).unwrap().unwrap();
    let lm = morze_lsm::LsmManifest::decode(&mf.lsm_manifest_bytes).unwrap();
    let mut recovered = LsmEngine::open(test_lsm_config(), lm);
    let replay = storage
        .wal_replay_into_engine(shard_id, &mut recovered, ptr.flushed_wal_seg, ptr.flushed_tx_seq)
        .expect("wal replay");
    assert_eq!(replay.last_tx_seq, 5);
    assert!(!replay.truncated_tail_ignored);
    let store = storage.sst_store(shard_id);
    assert_eq!(drive_get_cf(&mut recovered, 0, b"k1", &store).unwrap(), Some(b"v1".to_vec()));
    assert_eq!(drive_get_cf(&mut recovered, 0, b"k5", &store).unwrap(), Some(b"value-payload-123456".to_vec()));

    // Truncated tail on the highest segment must be tolerated.
    let highest = storage.wal_list_segments(shard_id).unwrap().pop().unwrap();
    mem.append_file(&highest.path, b"\xff\x00").expect("append partial header");
    let mut rec_tail = LsmEngine::new(test_lsm_config());
    let tail_rep = storage
        .wal_replay_into_engine(shard_id, &mut rec_tail, ptr.flushed_wal_seg, ptr.flushed_tx_seq)
        .expect("truncated tail should be tolerated");
    assert!(tail_rep.truncated_tail_ignored);

    // Mid-log corruption (bad frame followed by valid frame) must fail closed.
    let mut bad_frame = make_wal_frame(99, b"bad", b"corrupt");
    bad_frame[10] ^= 0x55;
    let good_frame = make_wal_frame(100, b"ok", b"good");
    let mid_path = format!("/morzedb/t1/shards/{shard_id:016x}/wal/{:016x}.wal", highest.seg_seq + 1);
    let mut payload = Vec::new();
    payload.extend_from_slice(&(bad_frame.len() as u32).to_le_bytes());
    payload.extend_from_slice(&bad_frame);
    payload.extend_from_slice(&(good_frame.len() as u32).to_le_bytes());
    payload.extend_from_slice(&good_frame);
    mem.put_file(&mid_path, &payload).expect("write mid-corrupt segment");
    let mut rec_bad = LsmEngine::new(test_lsm_config());
    assert!(matches!(
        storage.wal_replay_into_engine(shard_id, &mut rec_bad, ptr.flushed_wal_seg, ptr.flushed_tx_seq),
        Err(DbStorageError::Corrupt(_))
    ));
}

#[test]
fn ambiguous_cas_safety_for_shard_manifest_and_shard0() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut storage = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 4096, 4);
    let shard_id = 1u64;

    // 1. Ambiguous AFTER apply -> keeps new SST & manifest, reports success.
    let mut eng = LsmEngine::new(test_lsm_config());
    eng.put(b"a".to_vec(), b"1".to_vec(), 1);
    mem.fail_next_cas_ambiguous_after_apply();
    let r1 = storage
        .flush_memtable_and_commit(shard_id, &mut eng, &[0], 0, 1, Vec::new(), None, None)
        .expect("re-read confirms commit");
    assert!(mem.file_exists(&r1.manifest_path));
    assert!(mem.file_exists(&r1.written_sst_paths[0]));

    // 2. Ambiguous WITHOUT apply -> re-read confirms not applied, unlinks new files.
    eng.put(b"b".to_vec(), b"2".to_vec(), 2);
    mem.fail_next_cas_ambiguous_without_apply();
    let err2 = storage.flush_memtable_and_commit(
        shard_id,
        &mut eng,
        &[0],
        0,
        2,
        Vec::new(),
        Some(r1.pointer),
        None,
    );
    assert!(matches!(err2, Err(DbStorageError::Ambiguous(_))));
    let gen2_manifest = shard_manifest_path("t1", shard_id, r1.pointer.manifest_gen + 1);
    assert!(!mem.file_exists(&gen2_manifest));

    // 3. Double failure (CAS ambiguous AND kv_get fails) -> fails closed, keeps files!
    mem.fail_next_cas_ambiguous_without_apply();
    mem.fail_next_kv_get();
    let err3 = storage.flush_memtable_and_commit(
        shard_id,
        &mut eng,
        &[0],
        0,
        3,
        Vec::new(),
        Some(r1.pointer),
        None,
    );
    assert!(matches!(err3, Err(DbStorageError::Ambiguous(_))));
    assert!(mem.file_exists(&gen2_manifest));

    // Same 3 scenarios for ShardZero::save_snapshot_durable.
    let mut s0 = ShardZero::new("t1");
    let _ = s0.register_table_group("users", "range", "CREATE TABLE users (id INT)", 100);
    mem.fail_next_cas_ambiguous_after_apply();
    let (p1, sup1) = s0.save_snapshot_durable(mem.as_ref(), None).expect("shard0 confirmed");
    assert!(sup1.is_none());
    assert!(mem.file_exists(&shard0_snapshot_path("t1", p1.snapshot_gen)));
    assert!(mem.kv_get(&root_meta_key("t1")).unwrap().is_some());

    mem.fail_next_cas_ambiguous_without_apply();
    assert!(matches!(
        s0.save_snapshot_durable(mem.as_ref(), None),
        Err(DbStorageError::Ambiguous(_))
    ));
    assert!(!mem.file_exists(&shard0_snapshot_path("t1", p1.snapshot_gen + 1)));

    mem.fail_next_cas_ambiguous_without_apply();
    mem.fail_next_kv_get();
    assert!(matches!(
        s0.save_snapshot_durable(mem.as_ref(), None),
        Err(DbStorageError::Ambiguous(_))
    ));
    assert!(mem.file_exists(&shard0_snapshot_path("t1", p1.snapshot_gen + 1)));

    // Verify rejected CAS unlinks manifest cleanly.
    mem.fail_next_cas_rejected();
    assert!(matches!(
        s0.save_snapshot_durable(mem.as_ref(), None),
        Err(DbStorageError::CasConflict(_))
    ));
    assert!(!mem.file_exists(&shard0_snapshot_path("t1", p1.snapshot_gen + 1)));
    assert!(mem.kv_get(&shard_manifest_ptr_key("t1", shard_id)).unwrap().is_some());

    // Subsequent save returns the superseded snapshot path for deferred GC.
    let (p2, sup2) = s0.save_snapshot_durable(mem.as_ref(), None).expect("shard0 gen2");
    assert_eq!(p2.snapshot_gen, p1.snapshot_gen + 1);
    assert_eq!(sup2.as_deref(), Some(shard0_snapshot_path("t1", p1.snapshot_gen).as_str()));
}

#[test]
fn zero_copy_reflink_split_compaction_and_snapshot() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut cfg = test_lsm_config();
    cfg.level_pool_ids = vec![1, 2, 2, 2];
    let mut storage = LfsShardStorage::new("t1", mem.clone(), cfg.clone(), 4096, 4);

    let parent = 1u64;
    let left = 2u64;
    let right = 3u64;

    let mut eng_p = LsmEngine::new(cfg.clone());
    for i in 0..20u32 {
        eng_p.put(format!("k{i:03}").into_bytes(), format!("v{i:03}").into_bytes(), i as u64 + 1);
    }
    let fp = storage
        .flush_memtable_and_commit(parent, &mut eng_p, &[0], 0, 20, Vec::new(), None, None)
        .expect("flush parent");
    assert_eq!(mem.dir_pool(&format!("/morzedb/t1/shards/{parent:016x}/sst/p1")), Some(1));

    let extents_before_split = mem.live_extent_count();
    let split = storage
        .split_shard_files(
            parent,
            left,
            right,
            eng_p.manifest(),
            b"k010",
            0,
            20,
            Vec::new(),
            Vec::new(),
            None,
        )
        .expect("split parent");
    assert_eq!(split.shared_file_ids.len(), 1);
    let extents_after_split = mem.live_extent_count();
    // Only the two new manifest files add extents; SST data extents are shared.
    assert_eq!(extents_after_split, extents_before_split + 2);

    // Unlink parent SST + manifest; children must remain completely readable.
    mem.unlink_and_gc(&fp.written_sst_paths[0]).expect("unlink parent sst");
    mem.unlink_and_gc(&fp.manifest_path).expect("unlink parent manifest");

    // Flush one more L0 SST on L and compact L -> L1.
    let (lptr, lmf) = storage.load_manifest(left).unwrap().unwrap();
    let mut eng_l = LsmEngine::open(cfg.clone(), morze_lsm::LsmManifest::decode(&lmf.lsm_manifest_bytes).unwrap());
    eng_l.put(b"k001".to_vec(), b"v001-updated".to_vec(), 21);
    let fl2 = storage
        .flush_memtable_and_commit(left, &mut eng_l, &[0], 0, 21, Vec::new(), Some(lptr), None)
        .expect("flush left");
    let compact = storage
        .run_compaction_cf(left, &mut eng_l, 0, true, Vec::new(), fl2.pointer, None)
        .expect("compact left")
        .expect("job picked");
    for obs in compact.1 {
        let _ = mem.unlink_and_gc(&obs);
    }

    // Verify L sees updated k001 and not k015, while R still sees k015 and not k001.
    let store_l = storage.sst_store(left);
    assert_eq!(drive_get_cf(&mut eng_l, 0, b"k001", &store_l).unwrap(), Some(b"v001-updated".to_vec()));
    assert_eq!(drive_get_cf(&mut eng_l, 0, b"k015", &store_l).unwrap(), None);

    let (_, rmf) = storage.load_manifest(right).unwrap().unwrap();
    let mut eng_r = LsmEngine::open(cfg, morze_lsm::LsmManifest::decode(&rmf.lsm_manifest_bytes).unwrap());
    let store_r = storage.sst_store(right);
    assert_eq!(drive_get_cf(&mut eng_r, 0, b"k015", &store_r).unwrap(), Some(b"v015".to_vec()));
    assert_eq!(drive_get_cf(&mut eng_r, 0, b"k001", &store_r).unwrap(), None);

    // Snapshot R and verify reflinked SST exists.
    let snap_count = storage.snapshot_shard(right, "snap1").expect("snapshot right");
    assert_eq!(snap_count, 1);
    let fid = split.shared_file_ids[0];
    let orig_sst = shard_sst_path("t1", right, fid);
    assert!(mem.file_extent_refcounts(&orig_sst).unwrap()[0] >= 2);
}

#[test]
fn deferred_unlink_queue_grace_and_backoff_rotation() {
    let mem = InMemoryFsBackend::new();
    mem.mkdir_p("/d").unwrap();
    mem.put_file("/d/fail", b"1").unwrap();
    mem.put_file("/d/ok", b"2").unwrap();

    let mut q = DeferredUnlinkQueue::new();
    q.push("/d/fail".to_string(), 100, 500);
    q.push("/d/ok".to_string(), 100, 500);

    // Before grace period elapses, nothing is attempted.
    assert_eq!(q.drain(&mem, 599, 10), 0);
    assert_eq!(q.len(), 2);

    // Inject failure on first unlink: /d/fail rotates back with backoff, /d/ok still unlinks!
    mem.fail_next_unlink();
    let removed = q.drain(&mem, 600, 2);
    assert_eq!(removed, 1);
    assert!(!mem.file_exists("/d/ok"));
    assert!(mem.file_exists("/d/fail"));

    // Immediate retry before backoff (50ms) does not attempt /d/fail.
    assert_eq!(q.drain(&mem, 620, 2), 0);
    // After backoff expires, /d/fail succeeds.
    assert_eq!(q.drain(&mem, 650, 2), 1);
    assert!(!mem.file_exists("/d/fail"));
    assert!(q.is_empty());
}

#[test]
fn shard0_sync_routes_pagination_and_concurrent_reader_unblocked() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut s0 = ShardZero::new("t1");
    let g = s0
        .register_table_group("orders", "range", "CREATE TABLE orders (id INT)", 1)
        .expect("register group");
    s0.create_shard(10, g.group_id, vec![], vec![], 1, "127.0.0.1:9000".into(), 0, 1)
        .expect("create shard 10");
    let (left, right, split_epoch) = s0
        .apply_split(10, 11, 12, b"m".to_vec(), 1, 1)
        .expect("apply split");
    assert_eq!(left.route_epoch, split_epoch);
    assert_eq!(right.route_epoch, split_epoch);

    // Paginate with limit = 1 across same-epoch split group without losing any route.
    let mut collected = Vec::new();
    let mut since_epoch = 0u64;
    let mut after_shard = 0u64;
    loop {
        let page = s0.sync_routes(since_epoch, after_shard, 1);
        assert_eq!(page.routes.len(), 1);
        collected.push(page.routes[0].shard_id);
        if !page.has_more {
            break;
        }
        since_epoch = page.next_route_epoch;
        after_shard = page.next_after_shard_id;
    }
    assert_eq!(collected, vec![10, 11, 12]);

    // Also verify limit = 2 returns all 3 across 2 pages.
    let p1 = s0.sync_routes(0, 0, 2);
    assert_eq!(p1.routes.len(), 2);
    assert!(p1.has_more);
    let p2 = s0.sync_routes(p1.next_route_epoch, p1.next_after_shard_id, 2);
    assert_eq!(p2.routes.len(), 1);
    assert!(!p2.has_more);

    // Verify lock-free RouteSnapshot reads complete while save_snapshot_durable is stalled inside put_file.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
    mem.set_put_hook(Some(Arc::new(move |_path| {
        let _ = entered_tx.send(());
        let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(5));
    })));

    let snap = s0.route_snapshot();
    let mem_writer = Arc::clone(&mem);
    let writer = thread::spawn(move || s0.save_snapshot_durable(mem_writer.as_ref(), None));

    entered_rx.recv_timeout(Duration::from_secs(3)).expect("writer entered put_file");
    let start = Instant::now();
    assert!(snap.get_shard(11).is_some());
    assert_eq!(snap.sync_routes(0, 0, 10).routes.len(), 3);
    assert!(start.elapsed() < Duration::from_secs(1), "RouteSnapshot read blocked on snapshot I/O");

    let _ = release_tx.send(());
    let (ptr, _superseded) = writer.join().unwrap().expect("snapshot committed");
    assert_eq!(ptr.snapshot_gen, 1);
    mem.set_put_hook(None);
}

#[test]
fn host_and_shard0_lease_managers_and_outbox_temp_pin() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut host = HostLeaseManager::start("t1", 1, 150, mem.clone()).expect("host lease");
    let mut s0_mgr = Shard0LeaseManager::start("t1", 2, 150, mem.clone()).expect("shard0 lease");
    assert_eq!(host.lease_key(), host_lease_key("t1", 1));
    assert_eq!(s0_mgr.lease_key(), shard0_lease_key("t1"));
    assert!(host.status().is_valid(now_ms()));
    assert!(s0_mgr.status().is_valid(now_ms()));

    // Another node cannot steal active ShardZero lease.
    assert!(Shard0LeaseManager::start("t1", 3, 150, mem.clone()).is_err());

    // Wait briefly so heartbeat thread executes at least one renewal.
    thread::sleep(Duration::from_millis(80));
    assert!(!host.status().was_lost());
    assert!(!s0_mgr.status().was_lost());

    s0_mgr.shutdown();
    host.shutdown();
    assert!(s0_mgr.status().was_lost());
    assert!(host.status().was_lost());

    // Released lease is immediately acquirable by node 3 with monotonic epoch.
    let mut s0_takeover = Shard0LeaseManager::start("t1", 3, 150, mem).expect("takeover");
    assert_eq!(s0_takeover.epoch(), 2);
    s0_takeover.shutdown();

    // Outbox drainer exact-once behavior.
    let mut drainer = OutboxDrainer::new();
    for seq in 1..=3 {
        drainer.enqueue(
            1,
            2,
            OutboxBatchItem {
                outbox_seq: seq,
                op_kind: "inc".into(),
                target_hash: vec![seq as u8],
                delta: 1,
            },
        );
    }
    assert!(drainer.drain_pair(1, 2, 2, |_, _, _| Err("transient".into())).is_err());
    assert_eq!(drainer.total_pending(), 3);
    let r = drainer.drain_pair(1, 2, 2, |_, _, b| Ok(b.last().unwrap().outbox_seq)).unwrap().unwrap();
    assert_eq!(r.acked_seq, 2);
    assert_eq!(r.deleted_rows, 2);
    assert_eq!(drainer.pending_count(1, 2), 1);

    // TempPinTable TTL bounds and serde roundtrip.
    let mut pins = TempPinTable::new();
    let exp = pins.pin(b"obj1".to_vec(), MAX_TEMP_PIN_TTL_MS * 2, 1000).unwrap();
    assert_eq!(exp, 1000 + MAX_TEMP_PIN_TTL_MS);
    assert!(!pins.can_gc_target(b"obj1", 0, 2000, true));
    let raw = pins.try_serialize().unwrap();
    let decoded = TempPinTable::deserialize(&raw).unwrap();
    assert!(decoded.is_pinned(b"obj1", 2000));
    assert!(decoded.can_gc_target(b"obj1", 0, exp, true));
}

#[test]
fn wal_cold_init_after_trim_and_same_segment_replay() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut storage = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 4096, 16);
    let shard_id = 42u64;

    // Two transactions sharing the exact same active segment (seg_seq = 1).
    let f1 = make_wal_frame(1, b"k1", b"v1");
    let f2 = make_wal_frame(2, b"k2", b"v2");
    let seg1 = storage.wal_append_batch(shard_id, &f1).expect("append f1");
    let seg2 = storage.wal_append_batch(shard_id, &f2).expect("append f2");
    assert_eq!(seg1, 1);
    assert_eq!(seg2, 1);

    // Flush only tx_seq = 1 while flushed_wal_seg = 1.
    let mut eng = LsmEngine::new(test_lsm_config());
    eng.put(b"k1".to_vec(), b"v1".to_vec(), 1);
    let flush = storage
        .flush_memtable_and_commit(shard_id, &mut eng, &[0], 1, 1, Vec::new(), None, None)
        .expect("flush tx 1");

    // Trim at flushed_wal_seg = 1 MUST retain seg_seq = 1.
    let trim1 = storage.trim_obsolete_wal_segments(shard_id, 1).expect("trim 1");
    assert!(trim1.trimmed_segments.is_empty());
    assert_eq!(storage.wal_list_segments(shard_id).unwrap().len(), 1);

    // Replay recovers tx_seq = 2 and skips already-flushed tx_seq = 1.
    let lm = morze_lsm::LsmManifest::decode(
        &storage.load_manifest(shard_id).unwrap().unwrap().1.lsm_manifest_bytes,
    )
    .unwrap();
    let mut rec = LsmEngine::open(test_lsm_config(), lm);
    let rep = storage
        .wal_replay_into_engine(shard_id, &mut rec, 1, 1)
        .expect("replay");
    assert_eq!(rep.frames_skipped, 1);
    assert_eq!(rep.frames_replayed, 1);
    let store = storage.sst_store(shard_id);
    assert_eq!(drive_get_cf(&mut rec, 0, b"k1", &store).unwrap(), Some(b"v1".to_vec()));
    assert_eq!(drive_get_cf(&mut rec, 0, b"k2", &store).unwrap(), Some(b"v2".to_vec()));

    // Flush with flushed_wal_seg = 3, trim everything so wal/ is empty, reopen fresh
    // LfsShardStorage, and confirm next append uses seg_seq >= 4 and survives trim(3).
    eng.put(b"k2".to_vec(), b"v2".to_vec(), 2);
    let _f2 = storage
        .flush_memtable_and_commit(
            shard_id,
            &mut eng,
            &[0],
            3,
            2,
            Vec::new(),
            Some(flush.pointer),
            None,
        )
        .expect("flush at seg 3");
    let _ = storage.trim_obsolete_wal_segments(shard_id, 4).unwrap();
    assert!(storage.wal_list_segments(shard_id).unwrap().is_empty());

    let mut fresh = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 4096, 16);
    let f3 = make_wal_frame(3, b"k3", b"v3");
    let next_seg = fresh.wal_append_batch(shard_id, &f3).expect("append after restart");
    assert!(next_seg >= 4, "expected seg_seq >= 4 after cold init, got {next_seg}");
    let trim3 = fresh.trim_obsolete_wal_segments(shard_id, 3).unwrap();
    assert!(trim3.trimmed_segments.is_empty());
    assert_eq!(fresh.wal_list_segments(shard_id).unwrap()[0].seg_seq, next_seg);
}

#[test]
fn flush_all_queued_frozen_memtables_and_split_rollback() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut storage = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 4096, 8);
    let shard_id = 7u64;

    let mut eng = LsmEngine::new(test_lsm_config());
    eng.put(b"f1".to_vec(), b"one".to_vec(), 1);
    eng.freeze_memtable_cf(0);
    eng.put(b"f2".to_vec(), b"two".to_vec(), 2);
    eng.freeze_memtable_cf(0);
    assert_eq!(eng.frozen_memtable_count(), 2);

    let report = storage
        .flush_memtable_and_commit(shard_id, &mut eng, &[0], 1, 2, Vec::new(), None, None)
        .expect("flush both frozen memtables");
    assert_eq!(report.ssts_flushed, 2);
    assert_eq!(
        report.pointer.manifest_gen, 1,
        "multiple frozen memtables must flush in a single manifest CAS"
    );
    assert_eq!(eng.frozen_memtable_count(), 0);

    let (_, mf) = storage.load_manifest(shard_id).unwrap().unwrap();
    let lm = morze_lsm::LsmManifest::decode(&mf.lsm_manifest_bytes).unwrap();
    let mut reopened = LsmEngine::open(test_lsm_config(), lm.clone());
    let store = storage.sst_store(shard_id);
    assert_eq!(drive_get_cf(&mut reopened, 0, b"f1", &store).unwrap(), Some(b"one".to_vec()));
    assert_eq!(drive_get_cf(&mut reopened, 0, b"f2", &store).unwrap(), Some(b"two".to_vec()));

    // Split failure injection rolls back created reflink SSTs & manifest files.
    mem.fail_next_put();
    let err = storage.split_shard_files(
        shard_id,
        8,
        9,
        &lm,
        b"f1z",
        1,
        2,
        Vec::new(),
        Vec::new(),
        None,
    );
    assert!(err.is_err());
    assert!(storage.load_manifest(8).unwrap().is_none());
    assert!(storage.load_manifest(9).unwrap().is_none());
    assert!(
        mem.readdir_names("/morzedb/t1/shards/0000000000000008/sst")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn ambiguous_cas_newer_gen_fails_closed_and_concurrent_shard0_saves() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut storage = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 4096, 8);
    let shard_id = 55u64;

    let mut eng = LsmEngine::new(test_lsm_config());
    eng.put(b"a".to_vec(), b"1".to_vec(), 1);
    let r1 = storage
        .flush_memtable_and_commit(shard_id, &mut eng, &[0], 0, 1, Vec::new(), None, None)
        .expect("initial flush");

    // Simulate Writer B advancing manifest_ptr to gen N+2 right after Writer A's
    // gen N+1 CAS completes ambiguously. Writer A must NOT unlink its SSTs.
    let mem_hook = Arc::clone(&mem);
    let ptr_key = shard_manifest_ptr_key("t1", shard_id);
    let newer_gen = r1.pointer.manifest_gen + 2;
    mem.set_cas_hook(Some(Arc::new(move |key| {
        if key == ptr_key {
            mem_hook.set_cas_hook(None);
            let cur = mem_hook.kv_get(key).unwrap();
            let newer = ShardManifestPtr {
                manifest_gen: newer_gen,
                flushed_wal_seg: 0,
                flushed_tx_seq: 99,
            }
            .encode();
            let _ = mem_hook.kv_cas(key, cur.as_deref(), &newer, None);
        }
    })));
    eng.put(b"b".to_vec(), b"2".to_vec(), 2);
    mem.fail_next_cas_ambiguous_after_apply();
    let err = storage.flush_memtable_and_commit(
        shard_id,
        &mut eng,
        &[0],
        0,
        2,
        Vec::new(),
        Some(r1.pointer),
        None,
    );
    mem.set_cas_hook(None);
    assert!(matches!(err, Err(DbStorageError::Ambiguous(_))));
    let gen2_manifest = shard_manifest_path("t1", shard_id, r1.pointer.manifest_gen + 1);
    assert!(
        mem.file_exists(&gen2_manifest),
        "must fail closed and retain files when newer gen is observed"
    );

    // Sequential single-owner ShardZero::save_snapshot_durable advances snapshot_gen monotonically.
    let mut s0 = ShardZero::new("t_conc");
    let g = s0
        .register_table_group("t", "range", "CREATE TABLE t (id INT)", 1)
        .unwrap();
    s0.create_shard(1, g.group_id, vec![], vec![], 1, "127.0.0.1:9400".into(), 0, 1)
        .unwrap();
    let (p1, _sup1) = s0.save_snapshot_durable(mem.as_ref(), None).expect("save 1");
    let (p2, _sup2) = s0.save_snapshot_durable(mem.as_ref(), None).expect("save 2");
    assert_eq!(p2.snapshot_gen, p1.snapshot_gen + 1);
    let reloaded = ShardZero::load_or_new("t_conc", mem.as_ref()).expect("reload shard0");
    assert!(reloaded.get_shard(1).is_some());
    assert_eq!(reloaded.persisted_gen(), p2.snapshot_gen);
}

#[test]
fn load_manifest_preserves_higher_wal_segments_and_split_bounds() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut storage = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 4096, 8);
    let shard_id = 77u64;

    // Commit manifest with flushed_wal_seg = 2.
    let mut eng = LsmEngine::new(test_lsm_config());
    eng.put(b"k".to_vec(), b"v".to_vec(), 1);
    let _ = storage
        .flush_memtable_and_commit(shard_id, &mut eng, &[0], 2, 1, Vec::new(), None, None)
        .expect("flush at wal seg 2");

    // Simulate existing higher WAL segments (0003.wal, 0004.wal) left after crash.
    let wal_dir = format!("/morzedb/t1/shards/{shard_id:016x}/wal");
    mem.mkdir_p(&wal_dir).expect("mkdir wal");
    let f3 = make_wal_frame(2, b"k3", b"v3");
    let f4 = make_wal_frame(3, b"k4", b"v4");
    for (seq, frame) in [(3u64, &f3), (4u64, &f4)] {
        let mut rec = Vec::with_capacity(4 + frame.len());
        rec.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        rec.extend_from_slice(frame);
        mem.put_file(&format!("{wal_dir}/{seq:016x}.wal"), &rec)
            .expect("put crash wal segment");
    }

    // Reopen fresh storage, call load_manifest(), then append: MUST land in seg 5.
    let mut fresh = LfsShardStorage::new("t1", mem.clone(), test_lsm_config(), 4096, 8);
    let loaded = fresh.load_manifest(shard_id).expect("load manifest");
    assert!(loaded.is_some());
    let f5 = make_wal_frame(4, b"k5", b"v5");
    let appended_seg = fresh
        .wal_append_batch(shard_id, &f5)
        .expect("append after load_manifest");
    assert_eq!(appended_seg, 5);

    // ShardZero::apply_split rejects out-of-range split_key values.
    let mut s0 = ShardZero::new("t1");
    let g = s0
        .register_table_group("bounded", "range", "CREATE TABLE bounded (id INT)", 1)
        .expect("register group");
    s0.create_shard(
        10,
        g.group_id,
        b"c".to_vec(),
        b"m".to_vec(),
        1,
        "127.0.0.1:9400".into(),
        0,
        1,
    )
    .expect("create bounded shard");
    assert!(s0.apply_split(10, 11, 12, b"a".to_vec(), 1, 1).is_err());
    assert!(s0.apply_split(10, 11, 12, b"c".to_vec(), 1, 1).is_err());
    assert!(s0.apply_split(10, 11, 12, b"m".to_vec(), 1, 1).is_err());
    assert!(s0.apply_split(10, 11, 12, b"z".to_vec(), 1, 1).is_err());
    assert!(s0.apply_split(10, 11, 12, b"g".to_vec(), 1, 1).is_ok());
}

#[test]
fn shard0_superseded_snapshot_cleanup_and_orphan_sweep() {
    let mem = Arc::new(InMemoryFsBackend::new());
    let mut s0 = ShardZero::new("t1");
    let g = s0
        .register_table_group("orders", "range", "CREATE TABLE orders (id INT)", 1)
        .expect("register group");
    s0.create_shard(
        1,
        g.group_id,
        Vec::new(),
        Vec::new(),
        1,
        "127.0.0.1:9400".into(),
        0,
        1,
    )
    .expect("create shard");

    let lease_key = morzedb_dbnode::shard0_lease_key("t1");
    let now = morzedb_dbnode::now_ms();
    let info1 = mem
        .acquire_lease(&lease_key, 1, 60_000, now)
        .expect("acquire lease");
    let fence = morzedb_dbnode::LeaseFence {
        lease_key: lease_key.clone(),
        expected_owner: 1,
        expected_epoch: info1.lease_epoch,
    };

    // Gen 1: no superseded snapshot.
    let (p1, sup1) = s0
        .save_snapshot_durable(mem.as_ref(), Some(&fence))
        .expect("save gen 1");
    assert!(sup1.is_none());

    // Gen 2 via persist_reassignments_durable: returns gen 1 path as superseded.
    let (changed, p2, sup2) = s0
        .persist_reassignments_durable(
            &[(1, 2, "127.0.0.1:9401".into(), 0, 2)],
            mem.as_ref(),
            Some(&fence),
        )
        .expect("reassign durable");
    assert_eq!(changed, 1);
    assert_eq!(p2.snapshot_gen, p1.snapshot_gen + 1);
    assert_eq!(
        sup2.as_deref(),
        Some(shard0_snapshot_path("t1", p1.snapshot_gen).as_str())
    );

    // Gen 3 via apply_split_durable: returns gen 2 path as superseded.
    let (_l, _r, _epoch, p3, sup3) = s0
        .apply_split_durable(
            1,
            2,
            3,
            b"m".to_vec(),
            1,
            1,
            mem.as_ref(),
            Some(&fence),
        )
        .expect("split durable");
    assert_eq!(p3.snapshot_gen, p2.snapshot_gen + 1);
    assert_eq!(
        sup3.as_deref(),
        Some(shard0_snapshot_path("t1", p2.snapshot_gen).as_str())
    );

    // Save gen 4 so active=4, cutoff=3 (gen 1 and gen 2 are orphans; gen 3 & 4 remain).
    let (p4, _sup4) = s0
        .save_snapshot_durable(mem.as_ref(), Some(&fence))
        .expect("save gen 4");
    assert_eq!(p4.snapshot_gen, 4);

    // Stale fence must fail closed without deleting snapshots.
    let stale_fence = morzedb_dbnode::LeaseFence {
        lease_key: lease_key.clone(),
        expected_owner: 1,
        expected_epoch: 0,
    };
    let info2 = mem
        .acquire_lease(&lease_key, 1, 60_000, now.saturating_add(100_000))
        .expect("re-acquire lease at epoch 2");
    let fence2 = morzedb_dbnode::LeaseFence {
        lease_key: lease_key.clone(),
        expected_owner: 1,
        expected_epoch: info2.lease_epoch,
    };
    let _ = s0
        .save_snapshot_durable(mem.as_ref(), Some(&fence2))
        .expect("save gen 5 at epoch 2");
    assert!(matches!(
        s0.sweep_orphan_snapshots(mem.as_ref(), &stale_fence),
        Err(DbStorageError::CasConflict(_))
    ));

    // Active=5, cutoff=4 => gens 1, 2, 3 are swept; gens 4 and 5 stay.
    let removed = s0
        .sweep_orphan_snapshots(mem.as_ref(), &fence2)
        .expect("sweep orphans");
    assert_eq!(removed, 3);
    assert!(!mem.file_exists(&shard0_snapshot_path("t1", 1)));
    assert!(!mem.file_exists(&shard0_snapshot_path("t1", 2)));
    assert!(!mem.file_exists(&shard0_snapshot_path("t1", 3)));
    assert!(mem.file_exists(&shard0_snapshot_path("t1", 4)));
    assert!(mem.file_exists(&shard0_snapshot_path("t1", 5)));
}
