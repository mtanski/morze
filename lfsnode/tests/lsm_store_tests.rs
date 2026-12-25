//! Integration tests for `lfsnode::lsm_store`.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, PoolId, ProtectionSpec};
use lfsnode::{
    check_cluster, check_lsm_manifest, decode_dirent_key, decode_inode_key, decode_lsm_manifest,
    dirent_key, dirent_prefix, encode_lsm_manifest, format_protection_spec, init_fs_root,
    inode_key, lease_key, lsm_manifest_key, parse_protection_spec, CoordClient, CoordError,
    DirEntry, FsError, FsckIssue, FsckReport, Inode, InodeMeta, LsmMetadataStore, LsmStoreConfig,
    ShardStore, StoreError, KEY_PREFIX_DIRENT, KEY_PREFIX_INODE,
};
use lfsnode::fsck::gc_orphan_chunks;
use lfsnode::lsm_store::{
    decode_wal_records, lsm_wal_key, SST_ID_WINDOW_LIMIT,
};
use morze_log::model::{LogManifest, SegmentMeta};
use morze_lsm::LsmConfig;

const META_POOL: PoolId = 7;

#[derive(Default)]
struct RecordingShardStore {
    chunks: RefCell<BTreeMap<(PoolId, ChunkId), Vec<u8>>>,
    protections: RefCell<BTreeMap<(PoolId, ChunkId), ProtectionSpec>>,
    range_fetches: Cell<u64>,
    put_protected_calls: Cell<u64>,
    delete_protected_calls: Cell<u64>,
}

impl RecordingShardStore {
    fn chunk_count(&self, pool_id: PoolId) -> usize {
        self.chunks
            .borrow()
            .keys()
            .filter(|(p, _)| *p == pool_id)
            .count()
    }

    fn chunk_ids(&self, pool_id: PoolId) -> BTreeSet<ChunkId> {
        self.chunks
            .borrow()
            .keys()
            .filter(|(p, _)| *p == pool_id)
            .map(|(_, c)| *c)
            .collect()
    }

    fn protection_of(&self, pool_id: PoolId, chunk_id: ChunkId) -> Option<ProtectionSpec> {
        self.protections.borrow().get(&(pool_id, chunk_id)).copied()
    }

    fn truncate_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, new_len: usize) {
        if let Some(buf) = self.chunks.borrow_mut().get_mut(&(pool_id, chunk_id)) {
            buf.truncate(new_len);
        }
    }
}

impl ShardStore for RecordingShardStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        self.chunks
            .borrow_mut()
            .insert((pool_id, chunk_id), data.to_vec());
        Ok(())
    }

    fn put_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        self.put_protected_calls
            .set(self.put_protected_calls.get() + 1);
        self.protections
            .borrow_mut()
            .insert((pool_id, chunk_id), *protection);
        self.put_chunk(pool_id, chunk_id, data)
    }

    fn append_chunk(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        let mut map = self.chunks.borrow_mut();
        let buf = map.entry((pool_id, chunk_id)).or_default();
        if buf.len() as u64 != offset {
            return Err(StoreError::OffsetMismatch {
                expected: buf.len() as u64,
                got: offset,
            });
        }
        buf.extend_from_slice(data);
        Ok(buf.len() as u64)
    }

    fn get_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<Vec<u8>, StoreError> {
        self.chunks
            .borrow()
            .get(&(pool_id, chunk_id))
            .cloned()
            .ok_or(StoreError::NotFound { pool_id, chunk_id })
    }

    fn get_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        if let Some(stored) = self.protections.borrow().get(&(pool_id, chunk_id)) {
            assert_eq!(stored, protection, "mismatched protection on get_chunk");
        }
        self.get_chunk(pool_id, chunk_id)
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StoreError> {
        self.range_fetches.set(self.range_fetches.get() + 1);
        let map = self.chunks.borrow();
        let buf = map
            .get(&(pool_id, chunk_id))
            .ok_or(StoreError::NotFound { pool_id, chunk_id })?;
        let start = offset as usize;
        let end = start.saturating_add(len).min(buf.len());
        if start > buf.len() {
            return Ok(Vec::new());
        }
        Ok(buf[start..end].to_vec())
    }

    fn get_range_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        if let Some(stored) = self.protections.borrow().get(&(pool_id, chunk_id)) {
            assert_eq!(stored, protection, "mismatched protection on get_range");
        }
        self.get_range(pool_id, chunk_id, offset, len)
    }

    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        if self.chunks.borrow_mut().remove(&(pool_id, chunk_id)).is_some() {
            self.protections.borrow_mut().remove(&(pool_id, chunk_id));
            Ok(())
        } else {
            Err(StoreError::NotFound { pool_id, chunk_id })
        }
    }

    fn delete_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        if let Some(stored) = self.protections.borrow().get(&(pool_id, chunk_id)) {
            assert_eq!(stored, protection, "mismatched protection on delete_chunk");
        }
        self.delete_protected_calls
            .set(self.delete_protected_calls.get() + 1);
        self.delete_chunk(pool_id, chunk_id)
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        self.chunk_len(pool_id, chunk_id)
    }

    fn chunk_len(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        self.chunks
            .borrow()
            .get(&(pool_id, chunk_id))
            .map(|b| b.len() as u64)
            .ok_or(StoreError::NotFound { pool_id, chunk_id })
    }

    fn chunk_len_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<u64, StoreError> {
        if let Some(stored) = self.protections.borrow().get(&(pool_id, chunk_id)) {
            assert_eq!(stored, protection, "mismatched protection on chunk_len");
        }
        self.chunk_len(pool_id, chunk_id)
    }

    fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
        Ok(self.chunk_ids(pool_id).into_iter().collect())
    }
}

struct SimCoord {
    map: RefCell<cnode::CnodeState>,
}

impl Default for SimCoord {
    fn default() -> Self {
        Self {
            map: RefCell::new(cnode::CnodeState::new(1)),
        }
    }
}

impl SimCoord {
    fn acquire_lease(&self, shard_id: u64) -> u64 {
        let key = lease_key(shard_id);
        self.propose(CnodeCommand::AcquireLease {
            key: key.clone(),
            owner: 1,
            lease_until_ms: 60_000,
            now_ms: 1_000,
        })
        .expect("acquire lease");
        self.map
            .borrow()
            .leases
            .get(&key)
            .expect("lease exists")
            .lease_epoch
    }
}

impl CoordClient for SimCoord {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        Ok(self.map.borrow().map.clone())
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        let mut map = self.map.borrow_mut();
        map.apply(cmd)?;
        Ok(map.map.map_epoch)
    }

    fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, CoordError> {
        Ok(self.map.borrow().kv.get(key).cloned())
    }

    fn kv_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::KvEntry>, CoordError> {
        Ok(self
            .map
            .borrow()
            .kv
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn lease_get(&self, key: &str) -> Result<Option<cnode::LeaseRecord>, CoordError> {
        Ok(self.map.borrow().leases.get(key).cloned())
    }

    fn lease_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::LeaseRecord>, CoordError> {
        Ok(self
            .map
            .borrow()
            .leases
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

fn make_config(shard_id: u64, sst_prot: ProtectionSpec, max_cached_blocks: usize) -> LsmStoreConfig {
    let mut cfg = LsmStoreConfig::new(shard_id, META_POOL);
    cfg.wal_protection = ProtectionSpec::Replicate { n: 3, w: 2 };
    cfg.sst_protection = sst_prot;
    cfg.memtable_flush_threshold = 400;
    cfg.lsm = LsmConfig {
        num_levels: 4,
        block_size: 4096,
        l0_compaction_trigger: 4,
        level_size_base_bytes: 128 * 1024,
        level_size_multiplier: 4,
        target_sst_bytes: 16 * 1024 * 1024,
        max_cached_blocks,
        bits_per_key: 10,
    };
    cfg
}

#[test]
fn key_schema_and_protection_spec_roundtrip() {
    let ik = inode_key(0x0102_0304_0506_0708);
    assert_eq!(ik.len(), 9);
    assert_eq!(ik[0], KEY_PREFIX_INODE);
    assert_eq!(decode_inode_key(&ik), Some(0x0102_0304_0506_0708));
    assert_eq!(decode_inode_key(&dirent_key(1, "a")), None);

    let dk = dirent_key(42, "hello.txt");
    assert_eq!(dk[0], KEY_PREFIX_DIRENT);
    assert!(dk.starts_with(&dirent_prefix(42)));
    assert_eq!(decode_dirent_key(&dk), Some((42, "hello.txt")));
    assert_eq!(decode_dirent_key(&ik), None);

    // Big-endian ordering preserves inode_id sort order.
    assert!(inode_key(1) < inode_key(256));
    assert!(dirent_prefix(1) < dirent_prefix(256));
    assert!(dirent_key(7, "alpha") < dirent_key(7, "beta"));

    for s in ["rep:3:2", "ec:5:2:4096", "ec:8:3:4096"] {
        let parsed = parse_protection_spec(s).expect("valid protection spec");
        assert_eq!(format_protection_spec(&parsed), s);
    }
    assert!(parse_protection_spec("ec:5:2:3000").is_err());
    assert!(parse_protection_spec("rep:2:3").is_err());
    assert!(parse_protection_spec("unknown").is_err());
}

#[test]
fn tight_cache_eviction_and_paginated_readdir_over_2000_entries() {
    let coord = SimCoord::default();
    let store = RecordingShardStore::default();
    let shard_id = 1;
    let lease_epoch = coord.acquire_lease(shard_id);

    let cfg = make_config(shard_id, ProtectionSpec::Replicate { n: 3, w: 2 }, 4);
    let mut lsm = LsmMetadataStore::new(cfg.clone()).expect("create store");

    let total: u64 = 2_200;
    let parent_id: u64 = 1;
    let mut lsn = 1u64;

    let root = Inode::new_dir(parent_id, None, InodeMeta::new(0, 0, 0o755, 100), None);
    lsm.put_inode(&root, lsn).unwrap();
    lsn += 1;

    for i in 0..total {
        let ino = 100 + i;
        let name = format!("file_{i:05}");
        let node = Inode::new_file(ino, parent_id, InodeMeta::new(1000, 1000, 0o644, 100 + i), None);
        lsm.put_inode(&node, lsn).unwrap();
        lsn += 1;
        lsm.put_dirent(parent_id, &name, &DirEntry::Inode(ino), lsn)
            .unwrap();
        lsn += 1;
        let _ = lsm.flush_if_needed(&store, &coord, lease_epoch).unwrap();
    }
    let _ = lsm.flush(&store, &coord, lease_epoch).unwrap();
    assert!(
        store.chunk_count(META_POOL) >= 5,
        "expected multiple L0 SST chunks, got {}",
        store.chunk_count(META_POOL)
    );

    // Reopen cold from coord manifest with tight max_cached_blocks = 4.
    let mut reopened = LsmMetadataStore::open_from_coord(cfg, &coord).expect("reopen from coord");
    assert_eq!(reopened.block_cache().capacity(), 4);

    // Spot-check inodes spread across all SSTs and verify tight cache eviction.
    for i in (0..total).step_by(7) {
        let ino = 100 + i;
        let got = reopened
            .get_inode(&store, ino)
            .expect("get_inode")
            .expect("inode exists");
        assert_eq!(got.id, ino);
        assert_eq!(got.parent, Some(parent_id));
        assert!(reopened.block_cache().len() <= 4);
    }

    assert!(
        reopened.block_cache().evictions() > 0,
        "expected LRU evictions with max_cached_blocks=4"
    );
    assert!(
        store.range_fetches.get() > 0,
        "expected cold get_range fetches"
    );

    // Paginated readdir over all 2,200 entries (page size 127).
    let mut seen: Vec<(String, DirEntry)> = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = reopened
            .readdir(&store, parent_id, cursor.as_deref(), 127)
            .expect("readdir page");
        if page.is_empty() {
            break;
        }
        assert!(reopened.block_cache().len() <= 4);
        cursor = Some(page.last().unwrap().0.clone());
        seen.extend(page);
    }

    assert_eq!(seen.len(), total as usize);
    for (idx, (name, entry)) in seen.iter().enumerate() {
        let expected_name = format!("file_{idx:05}");
        assert_eq!(name, &expected_name);
        assert_eq!(*entry, DirEntry::Inode(100 + idx as u64));
    }
}

#[test]
fn ec_5_2_4096_flush_reopen_compaction_and_obsolete_sst_cleanup() {
    let coord = SimCoord::default();
    let store = RecordingShardStore::default();
    let shard_id = 3;
    let lease_epoch = coord.acquire_lease(shard_id);

    let ec_prot = parse_protection_spec("ec:5:2:4096").expect("parse ec:5:2:4096");
    let cfg = make_config(shard_id, ec_prot, 8);
    let mut lsm = LsmMetadataStore::new(cfg.clone()).expect("create store");

    let parent_id = 1u64;
    let mut lsn = 1u64;
    // Flush 5 distinct L0 SSTs (>= l0_compaction_trigger = 4) with overlapping keys and tombstones.
    for round in 0..5u64 {
        for i in 0..40u64 {
            let ino = 1000 + i;
            let name = format!("entry_{i:03}");
            let meta = InodeMeta::new(0, 0, 0o644, round * 100 + i);
            let node = Inode::new_file(ino, parent_id, meta, None);
            lsm.put_inode(&node, lsn).unwrap();
            lsn += 1;
            lsm.put_dirent(parent_id, &name, &DirEntry::Inode(ino), lsn)
                .unwrap();
            lsn += 1;
        }
        if round == 4 {
            // Delete even entries in the newest batch so bottom-level compaction drops tombstones.
            for i in (0..40u64).step_by(2) {
                lsm.delete_inode(1000 + i, lsn);
                lsn += 1;
                lsm.delete_dirent(parent_id, &format!("entry_{i:03}"), lsn);
                lsn += 1;
            }
        }
        let flushed = lsm
            .flush(&store, &coord, lease_epoch)
            .expect("flush L0")
            .expect("flushed sst meta");
        assert_eq!(
            store.protection_of(META_POOL, u128::from(flushed.chunk_id)),
            Some(ec_prot)
        );
    }

    let chunks_before = store.chunk_ids(META_POOL);
    assert_eq!(chunks_before.len(), 5);
    assert_eq!(lsm.manifest().levels[0].len(), 5);

    // Verify manifest binary roundtrip in cnode KV.
    let raw_manifest = coord
        .kv_get(&lsm_manifest_key(shard_id))
        .unwrap()
        .expect("manifest persisted")
        .value;
    let decoded = decode_lsm_manifest(&raw_manifest).expect("decode MZMF");
    assert_eq!(encode_lsm_manifest(&decoded), raw_manifest);
    assert_eq!(decoded.levels[0].len(), 5);

    // Reopen from durable LsmManifest and run compaction.
    let mut reopened = LsmMetadataStore::open_from_coord(cfg, &coord).expect("reopen from coord");
    let outcome = reopened
        .compact_once(&store, &coord, lease_epoch)
        .expect("compact_once")
        .expect("compaction ran");

    assert_eq!(outcome.source_level, 0);
    assert_eq!(outcome.target_level, 1);
    assert_eq!(outcome.obsolete_ssts.len(), 5);
    assert_eq!(outcome.deleted_chunk_ids.len(), 5);
    assert!(!outcome.new_ssts.is_empty());

    // All obsolete SST chunks must be gone from snode, and new SST(s) must use ec:5:2:4096.
    let chunks_after = store.chunk_ids(META_POOL);
    for old_id in &outcome.deleted_chunk_ids {
        assert!(!chunks_after.contains(old_id), "obsolete chunk {old_id} leaked");
    }
    for new_meta in &outcome.new_ssts {
        let cid = u128::from(new_meta.chunk_id);
        assert!(chunks_after.contains(&cid));
        assert_eq!(store.protection_of(META_POOL, cid), Some(ec_prot));
    }
    assert_eq!(chunks_after.len(), outcome.new_ssts.len());

    // Reopen again after compaction and verify live keys vs deleted tombstones.
    let cfg_check = reopened.config().clone();
    let mut post_compact =
        LsmMetadataStore::open_from_coord(cfg_check, &coord).expect("reopen post-compact");
    for i in 0..40u64 {
        let got_inode = post_compact.get_inode(&store, 1000 + i).unwrap();
        let got_dirent = post_compact
            .get_dirent(&store, parent_id, &format!("entry_{i:03}"))
            .unwrap();
        if i % 2 == 0 {
            assert!(got_inode.is_none(), "deleted inode {i} should be gone");
            assert!(got_dirent.is_none(), "deleted dirent {i} should be gone");
        } else {
            let inode = got_inode.expect("live inode");
            assert_eq!(inode.meta.mtime_ms, 400 + i);
            assert_eq!(got_dirent, Some(DirEntry::Inode(1000 + i)));
        }
    }

    // fsck validation helper passes cleanly on valid manifest.
    let mut report = FsckReport::default();
    let live = check_lsm_manifest(
        shard_id,
        META_POOL,
        post_compact.manifest(),
        &store,
        &ec_prot,
        &mut report,
    );
    assert!(report.is_clean(), "expected clean report, got {:?}", report.issues);
    assert_eq!(live, chunks_after);

    // Truncating an SST chunk is caught by check_lsm_manifest.
    let target_chunk = *chunks_after.iter().next().unwrap();
    store.truncate_chunk(META_POOL, target_chunk, 12);
    let mut bad_report = FsckReport::default();
    check_lsm_manifest(
        shard_id,
        META_POOL,
        post_compact.manifest(),
        &store,
        &ec_prot,
        &mut bad_report,
    );
    assert!(bad_report
        .issues
        .iter()
        .any(|i| matches!(i, FsckIssue::TruncatedSstChunk { chunk_id, .. } if *chunk_id == target_chunk)));

    // Deleting an SST chunk is caught as MissingSstChunk.
    store.delete_chunk_protected(META_POOL, target_chunk, &ec_prot).unwrap();
    let mut missing_report = FsckReport::default();
    check_lsm_manifest(
        shard_id,
        META_POOL,
        post_compact.manifest(),
        &store,
        &ec_prot,
        &mut missing_report,
    );
    assert!(missing_report
        .issues
        .iter()
        .any(|i| matches!(i, FsckIssue::MissingSstChunk { chunk_id, .. } if *chunk_id == target_chunk)));
}

#[test]
fn stale_lease_flush_cleans_up_orphan_sst_chunk() {
    let coord = SimCoord::default();
    let store = RecordingShardStore::default();
    let shard_id = 9;
    let lease_epoch = coord.acquire_lease(shard_id);

    let cfg = make_config(shard_id, ProtectionSpec::Replicate { n: 3, w: 2 }, 4);
    let mut lsm = LsmMetadataStore::new(cfg).expect("create store");
    let node = Inode::new_dir(1, None, InodeMeta::new(0, 0, 0o755, 1), None);
    lsm.put_inode(&node, 1).unwrap();

    // Flush with a stale epoch must fail and delete the newly written SST chunk.
    let err = lsm
        .flush(&store, &coord, lease_epoch + 99)
        .expect_err("stale lease must fail");
    assert!(
        matches!(err, lfsnode::FsError::StaleLease(_)),
        "expected StaleLease, got {err:?}"
    );
    assert_eq!(store.chunk_count(META_POOL), 0, "orphan SST chunk should be cleaned up");
    assert!(lsm.manifest().levels[0].is_empty());
}

struct AmbiguousFailCoord {
    inner: SimCoord,
    fail_unavailable: Cell<bool>,
}

impl AmbiguousFailCoord {
    fn new(inner: SimCoord) -> Self {
        Self {
            inner,
            fail_unavailable: Cell::new(false),
        }
    }
}

impl CoordClient for AmbiguousFailCoord {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        self.inner.get_map()
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        if self.fail_unavailable.get() {
            return Err(CoordError::Unavailable("rpc timeout".into()));
        }
        self.inner.propose(cmd)
    }

    fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, CoordError> {
        self.inner.kv_get(key)
    }

    fn kv_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::KvEntry>, CoordError> {
        self.inner.kv_list(prefix)
    }

    fn lease_get(&self, key: &str) -> Result<Option<cnode::LeaseRecord>, CoordError> {
        self.inner.lease_get(key)
    }

    fn lease_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::LeaseRecord>, CoordError> {
        self.inner.lease_list(prefix)
    }
}

#[test]
fn compaction_preserves_memtable_and_cache_and_keeps_chunks_on_ambiguous_error() {
    let base_coord = SimCoord::default();
    let shard_id = 11;
    let lease_epoch = base_coord.acquire_lease(shard_id);
    let coord = AmbiguousFailCoord::new(base_coord);
    let store = RecordingShardStore::default();

    let cfg = make_config(shard_id, ProtectionSpec::Replicate { n: 3, w: 2 }, 16);
    let mut lsm = LsmMetadataStore::new(cfg).expect("create store");

    // Flush 4 L0 SSTs to trigger compaction.
    for round in 0..4u64 {
        let ino = 10 + round;
        let node = Inode::new_file(ino, 1, InodeMeta::new(0, 0, 0o644, round), None);
        lsm.put_inode(&node, round + 1).unwrap();
        lsm.flush(&store, &coord, lease_epoch).unwrap();
    }
    let chunks_before = store.chunk_count(META_POOL);
    assert_eq!(chunks_before, 4);

    // Warm the block cache and insert an unflushed active MemTable entry.
    assert!(lsm.get_inode(&store, 10).unwrap().is_some());
    assert!(!lsm.block_cache().is_empty());
    let hot_inode = Inode::new_file(999, 1, InodeMeta::new(0, 0, 0o644, 999), None);
    lsm.put_inode(&hot_inode, 100).unwrap();

    // 1. Ambiguous CAS timeout must NOT wipe active MemTable, warm cache, or new SST chunks.
    coord.fail_unavailable.set(true);
    let err = lsm
        .compact_once(&store, &coord, lease_epoch)
        .expect_err("ambiguous error must fail");
    assert!(matches!(err, lfsnode::FsError::Coord(CoordError::Unavailable(_))));
    assert_eq!(lsm.engine().active_memtable_len(), 1);
    assert!(!lsm.block_cache().is_empty());
    assert!(
        store.chunk_count(META_POOL) > chunks_before,
        "ambiguous CAS failure must NOT delete speculative new SST chunks"
    );

    // 2. Explicit StaleLease rejection MUST delete speculative chunks and keep MemTable/cache.
    coord.fail_unavailable.set(false);
    let err = lsm
        .compact_once(&store, &coord, lease_epoch + 99)
        .expect_err("stale lease must fail");
    assert!(matches!(err, lfsnode::FsError::StaleLease(_)));
    assert_eq!(lsm.engine().active_memtable_len(), 1);
    assert!(!lsm.block_cache().is_empty());
    assert_eq!(
        store.chunk_count(META_POOL),
        chunks_before,
        "explicit CAS rejection must delete speculative new SST chunks"
    );

    // 3. Successful compaction preserves the unflushed active MemTable entry.
    let outcome = lsm
        .compact_once(&store, &coord, lease_epoch)
        .expect("compact succeeds")
        .expect("compaction ran");
    assert!(!outcome.new_ssts.is_empty());
    assert_eq!(lsm.engine().active_memtable_len(), 1);
    assert_eq!(
        lsm.get_inode(&store, 999).unwrap().map(|i| i.id),
        Some(999)
    );
}

#[test]
fn lsm_memtable_wal_survives_restart_and_rotates_on_flush() {
    let coord = SimCoord::default();
    let store = RecordingShardStore::default();
    let shard_id = 5;
    let lease_epoch = coord.acquire_lease(shard_id);

    let cfg = make_config(shard_id, ProtectionSpec::Replicate { n: 3, w: 2 }, 8);
    let mut lsm = LsmMetadataStore::new(cfg.clone()).expect("create store");

    let node1 = Inode::new_file(10, 1, InodeMeta::new(0, 0, 0o644, 1), None);
    let node2 = Inode::new_file(11, 1, InodeMeta::new(0, 0, 0o644, 2), None);
    let node3 = Inode::new_file(12, 1, InodeMeta::new(0, 0, 0o644, 3), None);

    // Write below memtable_flush_threshold so nothing is flushed to SST yet.
    lsm.put_inode_durable(&store, &coord, lease_epoch, &node1, 1)
        .expect("put_inode_durable 1");
    lsm.put_inode_durable(&store, &coord, lease_epoch, &node2, 2)
        .expect("put_inode_durable 2");
    lsm.put_dirent_durable(&store, &coord, lease_epoch, 1, "a.txt", &DirEntry::Inode(10), 3)
        .expect("put_dirent_durable");
    lsm.put_inode_durable(&store, &coord, lease_epoch, &node3, 4)
        .expect("put_inode_durable 3");
    lsm.delete_inode_durable(&store, &coord, lease_epoch, 12, 5)
        .expect("delete_inode_durable");

    let old_wal = lsm.active_wal().expect("active wal registered").clone();
    assert_eq!(old_wal.seq, 0);
    assert!(coord.kv_get(&lsm_wal_key(shard_id)).unwrap().is_some());
    assert_eq!(store.chunk_count(META_POOL), 1);

    // Simulate torn tail bytes appended after the last valid MLWL frame.
    let mut wal_bytes = store
        .get_chunk_protected(META_POOL, old_wal.chunk_id, &cfg.wal_protection)
        .unwrap();
    wal_bytes.extend_from_slice(b"MLWL\x01\x04\x00");
    store
        .put_chunk_protected(META_POOL, old_wal.chunk_id, &wal_bytes, &cfg.wal_protection)
        .unwrap();

    // Restart from coord + WAL: unflushed writes and tombstone must survive.
    let mut reopened =
        LsmMetadataStore::open_with_wal(cfg.clone(), &coord, &store).expect("open_with_wal");
    assert_eq!(reopened.get_inode(&store, 10).unwrap().map(|i| i.id), Some(10));
    assert_eq!(reopened.get_inode(&store, 11).unwrap().map(|i| i.id), Some(11));
    assert_eq!(reopened.get_inode(&store, 12).unwrap(), None);
    assert_eq!(
        reopened.get_dirent(&store, 1, "a.txt").unwrap(),
        Some(DirEntry::Inode(10))
    );

    // Flush commits the SST and rotates the WAL chunk, deleting the old WAL chunk.
    let flushed = reopened
        .flush(&store, &coord, lease_epoch)
        .expect("flush")
        .expect("flushed sst");
    let new_wal = reopened.active_wal().expect("rotated wal").clone();
    assert_eq!(new_wal.seq, 1);
    assert_ne!(new_wal.chunk_id, old_wal.chunk_id);
    assert!(
        !store.chunk_ids(META_POOL).contains(&old_wal.chunk_id),
        "superseded WAL chunk must be deleted after flush"
    );
    assert!(store.chunk_ids(META_POOL).contains(&u128::from(flushed.chunk_id)));

    // Reopen again after flush: data served cleanly from SST with empty new WAL.
    let mut post_flush =
        LsmMetadataStore::open_with_wal(cfg, &coord, &store).expect("reopen post-flush");
    assert_eq!(post_flush.engine().active_memtable_len(), 0);
    assert_eq!(post_flush.get_inode(&store, 10).unwrap().map(|i| i.id), Some(10));
    assert_eq!(post_flush.get_inode(&store, 11).unwrap().map(|i| i.id), Some(11));
    assert_eq!(post_flush.get_inode(&store, 12).unwrap(), None);

    // Corrupt middle record must return Err(FsError::Corrupt).
    let mut bad = Vec::new();
    bad.extend_from_slice(&lfsnode::lsm_store::encode_wal_record(1, b"k1", b"v1"));
    bad.extend_from_slice(&lfsnode::lsm_store::encode_wal_record(1, b"k2", b"v2"));
    bad[13] ^= 0xff; // flip key byte in first (middle) record
    assert!(matches!(decode_wal_records(&bad), Err(FsError::Corrupt(_))));
}

#[test]
fn sst_chunk_id_bounds_reject_overflow() {
    let cfg = make_config(2, ProtectionSpec::Replicate { n: 3, w: 2 }, 4);
    let lsm = LsmMetadataStore::new(cfg).expect("create store");
    assert!(lsm.chunk_id_for_sst(0).is_ok());
    assert!(lsm.chunk_id_for_sst(SST_ID_WINDOW_LIMIT - 1).is_ok());
    assert!(matches!(
        lsm.chunk_id_for_sst(SST_ID_WINDOW_LIMIT),
        Err(FsError::InvalidState(_))
    ));
    assert!(matches!(
        lsm.chunk_id_for_sst(u64::MAX),
        Err(FsError::InvalidState(_))
    ));
}

#[test]
fn fsck_deep_sst_checks_and_layer2_log_protection() {
    let coord = SimCoord::default();
    let store = RecordingShardStore::default();
    let shard_id = 0;
    init_fs_root(&coord, META_POOL, 1).expect("init_fs_root");
    let lease_epoch = coord.acquire_lease(shard_id);

    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let cfg = make_config(shard_id, prot, 4);
    let mut lsm = LsmMetadataStore::new(cfg.clone()).expect("create store");
    let node = Inode::new_file(42, 1, InodeMeta::new(0, 0, 0o644, 1), None);
    lsm.put_inode(&node, 1).unwrap();
    let flushed = lsm.flush(&store, &coord, lease_epoch).unwrap().unwrap();
    let sst_cid = u128::from(flushed.chunk_id);

    // 1. Register a valid Layer-2 log manifest under `fs/logs/` referencing a chunk in META_POOL.
    let protected_log_chunk: ChunkId = 0x1111_2222;
    store.put_chunk_protected(META_POOL, protected_log_chunk, b"log-seg", &prot).unwrap();
    let log_manifest = LogManifest {
        log_name: "audit".into(),
        epoch: 1,
        next_seg_id: 2,
        trimmed_lsn: 0,
        segments: vec![SegmentMeta {
            seg_id: 1,
            pool_id: META_POOL,
            chunk_id: protected_log_chunk,
            start_lsn: 1,
            end_lsn: None,
            byte_len: 7,
            sealed: false,
        }],
    };
    coord
        .propose(CnodeCommand::KvTxn {
            compares: vec![],
            ops: vec![cnode::KvOp::Put {
                key: "fs/logs/audit".into(),
                value: morze_log::codec::encode_manifest(&log_manifest).unwrap(),
                lease_key: None,
            }],
        })
        .unwrap();

    // 2. Also plant an orphan SST chunk inside shard 0's reserved SST ID space.
    let orphan_sst_cid = u128::from(lsm.chunk_id_for_sst(999).unwrap());
    store.put_chunk_protected(META_POOL, orphan_sst_cid, b"orphan", &prot).unwrap();

    let report = check_cluster(&coord, &store);
    assert!(
        !report
            .issues
            .iter()
            .any(|i| matches!(i, FsckIssue::LeakedMetaChunk { chunk_id, .. } if *chunk_id == protected_log_chunk)),
        "live fs/logs/ segment must NOT be flagged as leaked: {:?}",
        report.issues
    );
    assert!(
        report
            .issues
            .iter()
            .any(|i| matches!(i, FsckIssue::LeakedMetaChunk { chunk_id, .. } if *chunk_id == orphan_sst_cid)),
        "orphan SST chunk must be flagged as LeakedMetaChunk: {:?}",
        report.issues
    );

    // 3. Malformed JSON under `fs/logs/` must report an issue.
    coord
        .propose(CnodeCommand::KvTxn {
            compares: vec![],
            ops: vec![cnode::KvOp::Put {
                key: "fs/logs/broken".into(),
                value: b"{not-json".to_vec(),
                lease_key: None,
            }],
        })
        .unwrap();
    let bad_log_report = check_cluster(&coord, &store);
    assert!(
        bad_log_report
            .issues
            .iter()
            .any(|i| matches!(i, FsckIssue::ReplayFailed { shard_id: 0, err } if err.contains("fs/logs/broken"))),
        "malformed fs/logs/ manifest must report ReplayFailed: {:?}",
        bad_log_report.issues
    );

    // 4. Out-of-range index offset in manifest is caught by check_lsm_manifest.
    let mut bad_manifest = lsm.manifest().clone();
    bad_manifest.levels[0][0].index_off = bad_manifest.levels[0][0].size_bytes;
    let mut off_report = FsckReport::default();
    check_lsm_manifest(shard_id, META_POOL, &bad_manifest, &store, &prot, &mut off_report);
    assert!(
        off_report
            .issues
            .iter()
            .any(|i| matches!(i, FsckIssue::InvalidLsmManifest { err, .. } if err.contains("index range"))),
        "out-of-range index offset must be caught: {:?}",
        off_report.issues
    );

    // 5. Corrupted footer byte in the SST chunk is caught by check_lsm_manifest.
    let mut sst_bytes = store.get_chunk_protected(META_POOL, sst_cid, &prot).unwrap();
    let last = sst_bytes.len() - 1;
    sst_bytes[last] ^= 0xaa;
    store.put_chunk_protected(META_POOL, sst_cid, &sst_bytes, &prot).unwrap();
    let mut footer_report = FsckReport::default();
    check_lsm_manifest(shard_id, META_POOL, lsm.manifest(), &store, &prot, &mut footer_report);
    assert!(
        footer_report
            .issues
            .iter()
            .any(|i| matches!(i, FsckIssue::InvalidLsmManifest { err, .. } if err.contains("corrupt footer"))),
        "corrupted footer byte must be caught: {:?}",
        footer_report.issues
    );
}

#[test]
fn gc_orphan_chunks_removes_only_unreferenced_data_chunks() {
    let coord = SimCoord::default();
    let store = RecordingShardStore::default();
    const DATA_POOL: PoolId = 9;
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };

    // Initialize root shard on META_POOL.
    init_fs_root(&coord, META_POOL, 1).expect("init_fs_root");

    // Register DATA_POOL in the cluster map.
    let policy: cnode::PoolPolicy = serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": { "Replicate": { "n": 3, "w": 2 } },
        "allowed_protections": [{ "Replicate": { "n": 3, "w": 2 } }],
        "max_bytes": null,
        "domain_constraints": [],
        "is_meta": false
    }))
    .expect("construct PoolPolicy");
    coord
        .propose(CnodeCommand::CreatePool {
            pool_id: DATA_POOL,
            name: "data".into(),
            policy,
            pg_count: 64,
        })
        .expect("create data pool");

    // Create a live file with a referenced extent chunk on DATA_POOL.
    let live_chunk: ChunkId = 0xAAAA_0001;
    let orphan_chunk: ChunkId = 0xBBBB_0002;
    let missing_orphan_chunk: ChunkId = 0xCCCC_0003;
    store
        .put_chunk_protected(DATA_POOL, live_chunk, b"live-data", &prot)
        .unwrap();
    store
        .put_chunk_protected(DATA_POOL, orphan_chunk, b"orphan-data", &prot)
        .unwrap();

    // Open shard 0 and create a file referencing `live_chunk`.
    let mut engine =
        lfsnode::ShardEngine::open_from_store(0, 1, 60_000, 1_000, &coord, &store)
            .expect("open shard 0");
    let file_ino = engine
        .create(1, "keep.bin", 0, 0, 0o644, None, 1_000, &store)
        .expect("create");
    engine
        .commit_rolling_append(
            file_ino,
            lfsnode::FileExtent {
                file_offset: 0,
                len: 9,
                pool_id: DATA_POOL,
                chunk_id: live_chunk,
                chunk_offset: 0,
                protection: lfsnode::FsProtectionSpec::Replicate { n: 3, w: 2 },
                sealed: true,
            },
            1_001,
            &store,
        )
        .expect("attach extent");

    let mut report = check_cluster(&coord, &store);
    assert!(
        report.issues.iter().any(|i| matches!(
            i,
            FsckIssue::LeakedDataChunk { pool_id, chunk_id }
                if *pool_id == DATA_POOL && *chunk_id == orphan_chunk
        )),
        "expected orphan_chunk flagged as LeakedDataChunk: {:?}",
        report.issues
    );
    assert!(
        !report.issues.iter().any(|i| matches!(
            i,
            FsckIssue::LeakedDataChunk { pool_id, chunk_id }
                if *pool_id == DATA_POOL && *chunk_id == live_chunk
        )),
        "live_chunk must NOT be flagged as leaked: {:?}",
        report.issues
    );

    // Also include an already-deleted chunk ID to verify NotFound is ignored.
    report.issues.push(FsckIssue::LeakedDataChunk {
        pool_id: DATA_POOL,
        chunk_id: missing_orphan_chunk,
    });

    let deleted = gc_orphan_chunks(&store, &report).expect("gc_orphan_chunks");
    assert_eq!(deleted, 1, "only the existing orphan_chunk should be deleted");
    assert!(
        store.chunk_len(DATA_POOL, live_chunk).is_ok(),
        "live_chunk must be preserved"
    );
    assert!(
        matches!(
            store.chunk_len(DATA_POOL, orphan_chunk),
            Err(StoreError::NotFound { .. })
        ),
        "orphan_chunk must be deleted"
    );

    let after = check_cluster(&coord, &store);
    assert!(
        after.is_clean(),
        "expected clean fsck after gc_orphan_chunks, got {:?}",
        after.issues
    );
}

#[test]
fn lsm_shard_id_24bit_guard_and_separate_kv_prefixes() {
    let limit = 1u64 << 24;
    let cfg_bad = make_config(limit, ProtectionSpec::Replicate { n: 3, w: 2 }, 8);
    let lsm_bad = LsmMetadataStore::new(cfg_bad).expect("create store");
    assert!(
        lsm_bad.chunk_id_for_sst(0).is_err(),
        "chunk_id_for_sst must reject shard_id >= 2^24"
    );
    assert!(
        lsm_bad.chunk_id_for_wal(0).is_err(),
        "chunk_id_for_wal must reject shard_id >= 2^24"
    );

    let cfg_ok = make_config(limit - 1, ProtectionSpec::Replicate { n: 3, w: 2 }, 8);
    let lsm_ok = LsmMetadataStore::new(cfg_ok).expect("create store");
    assert!(lsm_ok.chunk_id_for_sst(0).is_ok());
    assert!(lsm_ok.chunk_id_for_wal(0).is_ok());

    let shard_id = 42u64;
    let m_key = lsm_manifest_key(shard_id);
    let w_key = lsm_wal_key(shard_id);
    let wm_key = lfsnode::log_bridge::wal_manifest_key(shard_id);
    assert_eq!(m_key, "fs/lsm_manifests/42");
    assert_eq!(w_key, "fs/lsm_wal/42");
    assert_eq!(wm_key, "fs/wal_manifests/42");
    assert!(!m_key.starts_with("fs/shards/"));
    assert!(!w_key.starts_with("fs/shards/"));
    assert!(!wm_key.starts_with("fs/shards/"));

    let coord = SimCoord::default();
    init_fs_root(&coord, META_POOL, 1).expect("init root");
    coord
        .propose(CnodeCommand::KvTxn {
            compares: vec![],
            ops: vec![
                cnode::KvOp::Put {
                    key: m_key,
                    value: vec![1, 2, 3],
                    lease_key: None,
                },
                cnode::KvOp::Put {
                    key: w_key,
                    value: vec![4, 5, 6],
                    lease_key: None,
                },
                cnode::KvOp::Put {
                    key: wm_key,
                    value: vec![7, 8, 9],
                    lease_key: None,
                },
            ],
        })
        .expect("put manifest keys");

    let shard_entries = coord.kv_list("fs/shards/").expect("kv_list fs/shards/");
    assert_eq!(
        shard_entries.len(),
        1,
        "fs/shards/ must only contain compact FsShardRecord entries"
    );
    assert!(shard_entries.contains_key("fs/shards/0"));
}
