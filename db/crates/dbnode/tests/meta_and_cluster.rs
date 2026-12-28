//! Targeted tests for `ClusterMetaStore` extensions, `MZR2` binary root pointers,
//! binary `morze-lsm` + `morze-log` `Shard 0` persistence, and lease/epoch fencing.

use morze_log::decode_manifest;
use morze_lsm::{LsmManifest, MANIFEST_MAGIC};
use morzedb_dbnode::cluster::{ClusterMetaStore, InMemoryClusterStore, LeaseStatus};
use morzedb_dbnode::meta::{
    RootMetaPointer, ShardZero, ROOT_POINTER_LEN, ROOT_POINTER_MAGIC,
};

#[test]
fn in_memory_append_chunk_sequential_mismatch_and_sealed() {
    let store = InMemoryClusterStore::new();
    let cid = 0xAA01_u128;

    // Non-zero offset on missing chunk is rejected.
    let err = store.append_chunk(cid, 4, b"oops").unwrap_err();
    assert!(err.contains("offset mismatch"), "unexpected err: {err}");

    // Sequential appends succeed and return cumulative length.
    assert_eq!(store.append_chunk(cid, 0, b"hello ").unwrap(), 6);
    assert_eq!(store.append_chunk(cid, 6, b"world").unwrap(), 11);
    assert_eq!(store.get_chunk(cid).unwrap().unwrap(), b"hello world");

    // Stale or gap offset is rejected without corrupting existing bytes.
    assert!(store
        .append_chunk(cid, 5, b"x")
        .unwrap_err()
        .contains("offset mismatch"));
    assert!(store
        .append_chunk(cid, 12, b"x")
        .unwrap_err()
        .contains("offset mismatch"));
    assert_eq!(store.get_chunk(cid).unwrap().unwrap(), b"hello world");

    // Sealed chunks reject further appends.
    assert_eq!(store.seal_chunk(cid, 1).unwrap(), 11);
    let sealed_err = store.append_chunk(cid, 11, b"!").unwrap_err();
    assert!(
        sealed_err.contains("sealed"),
        "unexpected sealed err: {sealed_err}"
    );
}

#[test]
fn next_cluster_epoch_monotonic_and_claim_orphaned_rejects_stale_epoch() {
    let store = InMemoryClusterStore::new();
    let e1 = store.next_cluster_epoch().unwrap();
    let e2 = store.next_cluster_epoch().unwrap();
    let e3 = store.next_cluster_epoch().unwrap();
    assert!(e1 >= 1);
    assert!(e2 > e1);
    assert!(e3 > e2);

    let sz = ShardZero::new();
    sz.ensure_shard(1, 1, 10, "127.0.0.1:9010", 5);
    sz.ensure_shard(2, 1, 10, "127.0.0.1:9010", 9);

    // Equal or lower epoch MUST be rejected (no fabrication of rec.epoch + 1).
    let err_eq = sz
        .claim_orphaned_shards(10, 20, "127.0.0.1:9020", 1, 9)
        .unwrap_err();
    assert!(err_eq.contains("must be > 9"), "unexpected err: {err_eq}");
    let err_lt = sz
        .claim_orphaned_shards(10, 20, "127.0.0.1:9020", 1, 6)
        .unwrap_err();
    assert!(err_lt.contains("must be > 9"), "unexpected err: {err_lt}");

    // Original owner must remain untouched after rejection.
    assert_eq!(sz.get_shard(1).unwrap().owner_node_id, 10);
    assert_eq!(sz.get_shard(2).unwrap().owner_node_id, 10);

    // Strictly higher epoch claims all orphaned shards.
    let claimed = sz
        .claim_orphaned_shards(10, 20, "127.0.0.1:9020", 1, 10)
        .unwrap();
    assert_eq!(claimed.len(), 2);
    for rec in claimed {
        assert_eq!(rec.owner_node_id, 20);
        assert_eq!(rec.host_lease_epoch, 10);
    }
}

#[test]
fn lease_status_advance_epoch_preserves_host_epoch_and_lost_latch() {
    let status = LeaseStatus::new(3, u64::MAX / 2, true);
    assert_eq!(status.epoch(), 3);
    assert_eq!(status.fencing_epoch(), 3);
    assert!(!status.was_lost());

    // Advancing fencing epoch does NOT alter host_lease_epoch.
    assert_eq!(status.advance_epoch(10), 10);
    assert_eq!(status.epoch(), 3);
    assert_eq!(status.fencing_epoch(), 10);

    // Regressing value is ignored (fetch_max).
    assert_eq!(status.advance_epoch(4), 10);
    assert_eq!(status.fencing_epoch(), 10);

    // Once invalidated, advance_epoch does NOT clear lease_lost.
    status.invalidate();
    assert!(status.was_lost());
    assert_eq!(status.advance_epoch(25), 25);
    assert!(status.was_lost());
    assert!(!status.is_valid());
}

#[test]
fn mzr2_root_pointer_roundtrip_and_negative_validation() {
    let ptr = RootMetaPointer {
        manifest_chunk_id: 0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210,
        log_manifest_chunk_id: 0xDEAD_BEEF_CAFE_BABE_1122_3344_5566_7788,
        leader_epoch: 42,
        snapshot_gen: 7,
    };
    let encoded = ptr.encode();
    assert_eq!(encoded.len(), ROOT_POINTER_LEN);
    assert_eq!(&encoded[..4], &ROOT_POINTER_MAGIC);

    let decoded = RootMetaPointer::decode(&encoded).unwrap();
    assert_eq!(decoded, ptr);

    // Truncated / oversized rejected.
    assert!(RootMetaPointer::decode(&encoded[..ROOT_POINTER_LEN - 1]).is_err());
    let mut oversized = encoded.to_vec();
    oversized.push(0);
    assert!(RootMetaPointer::decode(&oversized).is_err());

    // Bad magic rejected.
    let mut bad_magic = encoded;
    bad_magic[0] = b'X';
    assert!(RootMetaPointer::decode(&bad_magic)
        .unwrap_err()
        .contains("magic"));

    // Bad CRC32 rejected.
    let mut bad_crc = encoded;
    bad_crc[ROOT_POINTER_LEN - 1] ^= 0x01;
    assert!(RootMetaPointer::decode(&bad_crc)
        .unwrap_err()
        .contains("CRC32"));
    let mut bad_payload = encoded;
    bad_payload[40] ^= 0x80;
    assert!(RootMetaPointer::decode(&bad_payload)
        .unwrap_err()
        .contains("CRC32"));
}

#[test]
fn shard_zero_binary_lsm_and_log_manifest_roundtrip_and_cas_race() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new().with_node_id(1);
    let grp = sz.register_table_group("users", "range", "CREATE TABLE users (id INT PRIMARY KEY)");
    let s1 = sz.ensure_shard(1, grp.group_id, 1, "127.0.0.1:9001", 2);
    sz.update_shard_manifest(s1.shard_id, 0xAAAA_0001_u128, 4096);
    sz.update_shared_ref(0xBBBB_0001_u128, 2);
    sz.log_manifest_store().put(1, 0xCCCC_0001_u128, 5);

    let manifest_cid = sz.save_snapshot(&store).unwrap();

    // Verify wire format is 100% pure binary MZR2 + MZMF + morze-log LogManifest.
    let raw_ptr = store.get_root_meta_pointer().unwrap().unwrap();
    let ptr = RootMetaPointer::decode(&raw_ptr).unwrap();
    assert_eq!(ptr.manifest_chunk_id, manifest_cid);
    assert_eq!(ptr.snapshot_gen, 1);

    let raw_manifest = store.get_chunk(ptr.manifest_chunk_id).unwrap().unwrap();
    assert_eq!(&raw_manifest[..4], &MANIFEST_MAGIC);
    assert!(LsmManifest::decode(&raw_manifest).is_ok());

    let raw_lm = store.get_chunk(ptr.log_manifest_chunk_id).unwrap().unwrap();
    let lm = decode_manifest(&raw_lm).unwrap();
    assert_eq!(lm.log_name, "shard0");
    assert_eq!(lm.segments.len(), 1);
    assert_eq!(lm.segments[0].chunk_id, manifest_cid);

    // Full reload recovers every table group, shard, shared ref, DDL entry, and log pointer.
    let reloaded = ShardZero::load_or_new(&store).unwrap();
    assert_eq!(reloaded.table_groups().len(), 1);
    assert_eq!(reloaded.table_groups()[0].group_name, "users");
    assert_eq!(reloaded.ddl_history().len(), 1);
    let rs1 = reloaded.get_shard(1).unwrap();
    assert_eq!(rs1.manifest_chunk_id, 0xAAAA_0001_u128);
    assert_eq!(rs1.size_bytes, 4096);
    assert_eq!(reloaded.shared_ref_count(0xBBBB_0001_u128), 2);
    let rlm = reloaded.log_manifest_store().get(1).unwrap();
    assert_eq!(rlm.chunk_id, 0xCCCC_0001_u128);
    assert_eq!(rlm.generation, 5);
    assert_eq!(reloaded.alloc_shard_id(), 2);

    // CAS race: first writer succeeds, stale second writer loses cleanly.
    reloaded.update_shard_manifest(1, 0xAAAA_0002_u128, 8192);
    reloaded.save_snapshot(&store).unwrap();
    let race_err = sz.save_snapshot(&store).unwrap_err();
    assert!(
        race_err.contains("CAS failed"),
        "unexpected CAS error: {race_err}"
    );
}

#[test]
fn shard_zero_leader_lease_fences_stale_leader_on_save_and_put_durable() {
    let store = InMemoryClusterStore::new();
    let leader_a = ShardZero::new().with_node_id(1);
    let epoch_a = leader_a
        .try_acquire_shard0_lease(&store, 1, "127.0.0.1:9001", 5_000)
        .unwrap();
    assert_eq!(epoch_a, 1);

    leader_a.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    leader_a.save_snapshot(&store).unwrap();

    // Another node cannot steal an unexpired shard0 lease.
    let leader_b = ShardZero::load_or_new(&store).unwrap().with_node_id(2);
    assert!(leader_b
        .try_acquire_shard0_lease(&store, 2, "127.0.0.1:9002", 5_000)
        .is_err());

    // After leader A releases its lease, leader B acquires epoch 2.
    store.release_shard0_lease(epoch_a).unwrap();
    let epoch_b = leader_b
        .try_acquire_shard0_lease(&store, 2, "127.0.0.1:9002", 5_000)
        .unwrap();
    assert_eq!(epoch_b, 2);

    // Leader A is now fenced out from both save_snapshot and put_durable.
    let save_err = leader_a.save_snapshot(&store).unwrap_err();
    assert!(
        save_err.contains("lease fenced"),
        "unexpected save_err: {save_err}"
    );
    let put_err = leader_a
        .log_manifest_store()
        .put_durable(1, 0xDEAD_u128, 9, &store)
        .unwrap_err();
    assert!(
        put_err.contains("lease fenced"),
        "unexpected put_err: {put_err}"
    );

    // Leader B can still persist normally.
    leader_b
        .log_manifest_store()
        .put_durable(1, 0xBEEF_u128, 10, &store)
        .unwrap();
    let check = ShardZero::load_or_new(&store).unwrap();
    assert_eq!(
        check.log_manifest_store().get(1).unwrap().chunk_id,
        0xBEEF_u128
    );
}

#[test]
fn claim_orphaned_shards_durable_leaves_memory_unchanged_on_cas_failure() {
    let store = InMemoryClusterStore::new();
    let sz_a = ShardZero::new().with_node_id(1);
    sz_a.ensure_shard(3, 1, 10, "127.0.0.1:9010", 5);
    sz_a.ensure_shard(5, 1, 10, "127.0.0.1:9010", 5);
    sz_a.save_snapshot(&store).unwrap();

    // Advance remote root pointer with a competing writer so sz_a's CAS will lose.
    let sz_other = ShardZero::load_or_new(&store).unwrap().with_node_id(2);
    sz_other.ensure_shard(99, 1, 20, "127.0.0.1:9020", 1);
    sz_other.save_snapshot(&store).unwrap();

    let epoch = store.next_cluster_epoch().unwrap() + 10;
    let err = sz_a
        .claim_orphaned_shards_durable(10, 20, "127.0.0.1:9020", 4, epoch, &store)
        .unwrap_err();
    assert!(err.contains("CAS failed"), "unexpected err: {err}");

    // In-memory state on sz_a MUST remain untouched.
    assert_eq!(sz_a.get_shard(3).unwrap().owner_node_id, 10);
    assert_eq!(sz_a.get_shard(3).unwrap().host_lease_epoch, 5);
    assert_eq!(sz_a.get_shard(5).unwrap().owner_node_id, 10);
    assert_eq!(sz_a.get_shard(5).unwrap().host_lease_epoch, 5);

    // Reloading and claiming succeeds and assigns per-shard owner_lane = shard_id % lane_count.
    assert!(sz_a.reload_from_store(&store).unwrap());
    let claimed = sz_a
        .claim_orphaned_shards_durable(10, 20, "127.0.0.1:9020", 4, epoch, &store)
        .unwrap();
    assert_eq!(claimed.len(), 2);
    assert_eq!(sz_a.get_shard(3).unwrap().owner_lane, 3);
    assert_eq!(sz_a.get_shard(5).unwrap().owner_lane, 1);
    assert_eq!(sz_a.get_shard(3).unwrap().owner_node_id, 20);
    assert_eq!(sz_a.get_shard(5).unwrap().owner_node_id, 20);
}

#[test]
fn require_leader_lease_and_ddl_rollback_work() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new().with_node_id(1);
    sz.require_leader_lease(true);

    let (grp, seq) = sz.register_table_group_with_seq("orders", "range", "CREATE TABLE orders (id INT)");
    assert_eq!(grp.schema_version, 1);
    assert_eq!(sz.ddl_history().len(), 1);

    let err = sz.save_snapshot(&store).unwrap_err();
    assert!(
        err.contains("leader lease required"),
        "unexpected err: {err}"
    );

    assert!(sz.rollback_last_ddl(grp.group_id, seq));
    assert!(sz.table_groups().is_empty());
    assert!(sz.ddl_history().is_empty());
}

#[test]
fn shard_zero_load_respects_multilevel_override_and_tombstone() {
    use morze_lsm::{LsmConfig, LsmEngine};
    use morzedb_dbnode::meta::CF_SHARDS;

    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new().with_node_id(1);
    sz.ensure_shard(1, 1, 10, "127.0.0.1:9010", 1);
    sz.ensure_shard(2, 1, 10, "127.0.0.1:9010", 1);
    sz.save_snapshot(&store).unwrap();

    let ptr_bytes = store.get_root_meta_pointer().unwrap().unwrap();
    let ptr = RootMetaPointer::decode(&ptr_bytes).unwrap();
    let manifest_bytes = store.get_chunk(ptr.manifest_chunk_id).unwrap().unwrap();
    let mut manifest = LsmManifest::decode(&manifest_bytes).unwrap();

    // Move original shard SST (shards 1 & 2) down to L1.
    let old_l0 = std::mem::take(&mut manifest.cf_levels_mut(CF_SHARDS, 4)[0]);
    manifest.cf_levels_mut(CF_SHARDS, 4)[1] = old_l0;

    // Build a newer L0 SST that tombstones shard 2.
    let mut eng = LsmEngine::new(LsmConfig::default());
    eng.delete_cf(CF_SHARDS, 2u64.to_be_bytes().to_vec(), 999);
    eng.freeze_memtable_cf(CF_SHARDS);
    let tomb_cid = 0xFFFF_0099_0000_0001_u128;
    let (tomb_meta, tomb_bytes) = eng
        .build_l0_sst_cf(CF_SHARDS, tomb_cid as u64, (tomb_cid >> 64) as u64)
        .unwrap();
    store.put_chunk(tomb_cid, tomb_bytes).unwrap();
    manifest.cf_levels_mut(CF_SHARDS, 4)[0].push(tomb_meta);
    store
        .put_chunk(ptr.manifest_chunk_id, manifest.encode())
        .unwrap();

    // Reloading MUST honor the L0 tombstone over the older L1 entry.
    let reloaded = ShardZero::load_or_new(&store).unwrap();
    assert!(reloaded.get_shard(1).is_some());
    assert!(reloaded.get_shard(2).is_none());
}

#[test]
fn shard_zero_concurrent_in_process_persists_serialize_and_remote_cas_fences() {
    use std::sync::{Arc, Barrier};
    use std::thread;

    let store = Arc::new(InMemoryClusterStore::new());
    let sz = ShardZero::new().with_node_id(1);
    sz.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    sz.save_snapshot(store.as_ref()).unwrap();

    // Concurrent save_snapshot / put_durable on clones of the same ShardZero serialize cleanly.
    let threads = 6usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::new();
    for i in 0..threads {
        let sz_c = sz.clone();
        let store_c = Arc::clone(&store);
        let barrier_c = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier_c.wait();
            for step in 0..10u64 {
                if i % 2 == 0 {
                    sz_c.ensure_shard((i as u64 + 1) * 100 + step, 1, 1, "127.0.0.1:9001", 1);
                    sz_c.save_snapshot(store_c.as_ref()).unwrap();
                } else {
                    sz_c.log_manifest_store()
                        .put_durable(
                            1,
                            0xDEAD_0000_u128 + ((i as u128) << 16) + step as u128,
                            step + 1,
                            store_c.as_ref(),
                        )
                        .unwrap();
                }
            }
        }));
    }
    for h in handles {
        h.join().expect("thread panicked");
    }

    // Two independent ShardZero handles sharing one store still enforce real CAS fencing.
    let rival = ShardZero::load_or_new(store.as_ref()).unwrap().with_node_id(2);
    rival.ensure_shard(999, 1, 2, "127.0.0.1:9002", 2);
    rival.save_snapshot(store.as_ref()).unwrap();

    let err = sz.save_snapshot(store.as_ref()).unwrap_err();
    assert!(
        err.contains("CAS failed: lost root pointer race"),
        "expected remote CAS fencing error, got: {err}"
    );
}

#[test]
fn claim_orphaned_shards_durable_preserves_concurrent_in_memory_mutations() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct HookStore {
        inner: InMemoryClusterStore,
        fired: AtomicBool,
        on_cas: Box<dyn Fn() + Send + Sync>,
    }

    impl ClusterMetaStore for HookStore {
        fn acquire_or_renew_lease(
            &self,
            node_id: u64,
            addr: &str,
            ttl_ms: u64,
            now_ms: u64,
        ) -> Result<u64, String> {
            self.inner
                .acquire_or_renew_lease(node_id, addr, ttl_ms, now_ms)
        }

        fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
            self.inner.release_lease(node_id, epoch)
        }

        fn get_lease(
            &self,
            node_id: u64,
            now_ms: u64,
        ) -> Result<Option<(String, u64, u64)>, String> {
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
            if !self.fired.swap(true, Ordering::AcqRel) {
                (self.on_cas)();
            }
            self.inner.cas_root_meta_pointer(expected, new_val)
        }

        fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
            self.inner.put_chunk(chunk_id, bytes)
        }

        fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
            self.inner.append_chunk(chunk_id, offset, bytes)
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

        fn seal_chunk_opt(&self, chunk_id: u128, epoch: u64) -> Result<Option<u64>, String> {
            self.inner.seal_chunk_opt(chunk_id, epoch)
        }

        fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
            self.inner.delete_chunk(chunk_id)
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

    let base_store = InMemoryClusterStore::new();
    let sz = Arc::new(ShardZero::new().with_node_id(1));
    sz.ensure_shard(3, 1, 10, "127.0.0.1:9010", 5);
    sz.ensure_shard(4, 1, 20, "127.0.0.1:9020", 7);
    sz.save_snapshot(&base_store).unwrap();

    // Hook fires during persist_state (inside cas_root_meta_pointer) to simulate a
    // concurrent in-memory ShardZero mutation before claim_orphaned_shards_durable commits.
    let sz_hook = Arc::clone(&sz);
    let hook_store = HookStore {
        inner: base_store,
        fired: AtomicBool::new(false),
        on_cas: Box::new(move || {
            sz_hook.ensure_shard(77, 1, 20, "127.0.0.1:9020", 9);
            sz_hook.update_shard_manifest(4, 0xABCD_0042, 4096);
            sz_hook.update_shared_ref(0xEEEE_0001, 3);
        }),
    };

    let epoch = hook_store.next_cluster_epoch().unwrap() + 10;
    let claimed = sz
        .claim_orphaned_shards_durable(10, 20, "127.0.0.1:9020", 4, epoch, &hook_store)
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].shard_id, 3);
    assert_eq!(sz.get_shard(3).unwrap().owner_node_id, 20);
    assert_eq!(sz.get_shard(3).unwrap().host_lease_epoch, epoch);

    // Concurrent mutations made during persist_state MUST be preserved.
    let s77 = sz
        .get_shard(77)
        .expect("concurrently added shard 77 must not be clobbered");
    assert_eq!(s77.owner_node_id, 20);
    assert_eq!(s77.host_lease_epoch, 9);
    let s4 = sz.get_shard(4).unwrap();
    assert_eq!(s4.manifest_chunk_id, 0xABCD_0042);
    assert_eq!(s4.size_bytes, 4096);
    assert_eq!(sz.shared_ref_count(0xEEEE_0001), 3);
}
