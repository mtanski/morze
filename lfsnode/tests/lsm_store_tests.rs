//! Integration tests for `lfsnode::lsm_store`.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, PoolId, ProtectionSpec};
use lfsnode::{
    check_lsm_manifest, decode_dirent_key, decode_inode_key, decode_lsm_manifest, dirent_key,
    dirent_prefix, encode_lsm_manifest, format_protection_spec, inode_key, lease_key,
    lsm_manifest_key, parse_protection_spec, CoordClient, CoordError, DirEntry, FsckIssue,
    FsckReport, Inode, InodeMeta, LsmMetadataStore, LsmStoreConfig, ShardStore, StoreError,
    KEY_PREFIX_DIRENT, KEY_PREFIX_INODE,
};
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
    map: RefCell<ClusterMap>,
}

impl Default for SimCoord {
    fn default() -> Self {
        Self {
            map: RefCell::new(ClusterMap::new(1)),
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
        Ok(self.map.borrow().clone())
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        let mut map = self.map.borrow_mut();
        map.apply(cmd)?;
        Ok(map.map_epoch)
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
    let map = coord.get_map().unwrap();
    let raw_manifest = map
        .kv
        .get(&lsm_manifest_key(shard_id))
        .expect("manifest persisted")
        .value
        .clone();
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
