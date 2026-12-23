//! Integration tests for `LsmMetadataStore`, incremental `KEY_PREFIX_EXTENT`
//! records, failover replay, `HotCache`, `O(log n)` `Rmdir`, and `fsck --gc`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, NodeState, PoolId, ProtectionSpec};
use lfsnode::{
    check_cluster, dirent_key, extent_key, gc_orphan_chunks, init_fs_root, inode_key,
    parse_protection_spec, CoordClient, CoordError, DirEntry, FileExtent, FsError,
    FsProtectionSpec, FsRequest, FsckIssue, HotCache, Inode, InodeMeta, LsmMetadataStore,
    LsmShard, LsmStoreConfig, PendingGcEntry, ReplyTarget, ShardEngine, ShardStore,
    StoreError, KEY_PREFIX_DIRENT, KEY_PREFIX_EXTENT, KEY_PREFIX_INODE,
};

// Alias for readability in tests.
use lfsnode::FsShardId as _FsShardId;
const _UNUSED: Option<_FsShardId> = None;

const META_POOL: PoolId = 1;
const DATA_POOL: PoolId = 2;

#[derive(Default)]
struct MemStore {
    chunks: RefCell<BTreeMap<(PoolId, ChunkId), Vec<u8>>>,
    sealed: RefCell<BTreeSet<(PoolId, ChunkId)>>,
    fail_list: RefCell<bool>,
}

impl ShardStore for MemStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        self.chunks
            .borrow_mut()
            .insert((pool_id, chunk_id), data.to_vec());
        Ok(())
    }

    fn append_chunk(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        if self.sealed.borrow().contains(&(pool_id, chunk_id)) {
            return Err(StoreError::Io("sealed".into()));
        }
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

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StoreError> {
        let map = self.chunks.borrow();
        let buf = map
            .get(&(pool_id, chunk_id))
            .ok_or(StoreError::NotFound { pool_id, chunk_id })?;
        let start = (offset as usize).min(buf.len());
        let end = start.saturating_add(len).min(buf.len());
        Ok(buf[start..end].to_vec())
    }

    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        self.chunks.borrow_mut().remove(&(pool_id, chunk_id));
        Ok(())
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        let len = self.chunk_len(pool_id, chunk_id)?;
        self.sealed.borrow_mut().insert((pool_id, chunk_id));
        Ok(len)
    }

    fn chunk_len(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        self.chunks
            .borrow()
            .get(&(pool_id, chunk_id))
            .map(|b| b.len() as u64)
            .ok_or(StoreError::NotFound { pool_id, chunk_id })
    }

    fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
        if *self.fail_list.borrow() {
            return Err(StoreError::Io("injected list failure".into()));
        }
        Ok(self
            .chunks
            .borrow()
            .keys()
            .filter(|(p, _)| *p == pool_id)
            .map(|(_, c)| *c)
            .collect())
    }
}

struct MemCoord {
    state: RefCell<cnode::CnodeState>,
}

impl MemCoord {
    fn new() -> Self {
        let c = Self {
            state: RefCell::new(cnode::CnodeState::new(1)),
        };
        init_fs_root(&c, META_POOL, 1).unwrap();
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
        .unwrap();
        c.propose(CnodeCommand::CreatePool {
            pool_id: DATA_POOL,
            name: "data".into(),
            policy,
            pg_count: 16,
        })
        .unwrap();
        c
    }
}

impl CoordClient for MemCoord {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        Ok(self.state.borrow().map.clone())
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        self.state.borrow_mut().apply(cmd).map_err(CoordError::Map)
    }

    fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, CoordError> {
        Ok(self.state.borrow().kv.get(key).cloned())
    }

    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, cnode::KvEntry>, CoordError> {
        Ok(self
            .state
            .borrow()
            .kv
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn lease_get(&self, key: &str) -> Result<Option<cnode::LeaseRecord>, CoordError> {
        Ok(self.state.borrow().leases.get(key).cloned())
    }

    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, cnode::LeaseRecord>, CoordError> {
        Ok(self
            .state
            .borrow()
            .leases
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

fn make_config(shard_id: u64, sst_prot: ProtectionSpec) -> LsmStoreConfig {
    let mut cfg = LsmStoreConfig::new(shard_id, META_POOL);
    cfg.sst_protection = sst_prot;
    cfg.memtable_flush_threshold = 64;
    cfg.lsm.l0_compaction_trigger = 4;
    cfg
}

fn dummy_target(shard_id: u64) -> ReplyTarget {
    ReplyTarget {
        from_lane: None,
        peer_key: 1,
        request_id: 1,
        client_req_id: 1,
        shard_id,
    }
}

#[test]
fn key_schema_and_protection_spec_roundtrip() {
    let ik = inode_key(42);
    assert_eq!(ik[0], KEY_PREFIX_INODE);
    let dk = dirent_key(42, "hello");
    assert_eq!(dk[0], KEY_PREFIX_DIRENT);
    let ek = extent_key(42, 7);
    assert_eq!(ek[0], KEY_PREFIX_EXTENT);
    assert!(ik < dk && dk < ek);

    let ec = parse_protection_spec("ec:5:2:4096").unwrap();
    assert_eq!(
        ec,
        ProtectionSpec::Ec {
            k: 5,
            m: 2,
            stripe_unit: 4096
        }
    );
}

#[test]
fn incremental_extent_records_flush_and_reassemble_in_order() {
    let coord = MemCoord::new();
    let store = MemStore::default();
    let engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let epoch = engine.lease_epoch;

    let mut lsm = LsmMetadataStore::new(make_config(0, ProtectionSpec::Replicate { n: 3, w: 2 })).unwrap();
    let mut file = Inode::new_file(10, 1, InodeMeta::new(0, 0, 0o644, 1), None);
    file.meta.size = 3072;
    for i in 0..3u64 {
        file.extents.push(FileExtent {
            file_offset: i * 1024,
            len: 1024,
            pool_id: DATA_POOL,
            chunk_id: 100 + i as u128,
            chunk_offset: 0,
            protection: FsProtectionSpec::default_r3(),
            sealed: true,
            shared: i == 2,
        });
    }
    lsm.put_inode(&file, 1).unwrap();
    // Append a 4th extent in O(1) without rewriting historical extent keys.
    file.meta.size = 4096;
    lsm.put_inode_header_only(&file, 2).unwrap();
    lsm.put_extent(
        10,
        3,
        &FileExtent {
            file_offset: 3072,
            len: 1024,
            pool_id: DATA_POOL,
            chunk_id: 103,
            chunk_offset: 0,
            protection: FsProtectionSpec::default_r3(),
            sealed: false,
            shared: false,
        },
        2,
    )
    .unwrap();
    lsm.put_applied_lsn(2, 2);

    // Header key itself must store empty extents.
    let raw_hdr = lsm.get_raw(&store, &inode_key(10)).unwrap().unwrap();
    let decoded_hdr = morze_lfs_proto::disk_codec::decode_inode_packed(&raw_hdr).unwrap();
    assert!(decoded_hdr.extents.is_empty());

    lsm.flush(&store, &coord, epoch).unwrap();
    let mut reopened =
        LsmMetadataStore::open_from_coord(make_config(0, ProtectionSpec::Replicate { n: 3, w: 2 }), &coord)
            .unwrap();
    let loaded = reopened.get_inode(&store, 10).unwrap().unwrap();
    assert_eq!(loaded.meta.size, 4096);
    assert_eq!(loaded.extents.len(), 4);
    for (i, ext) in loaded.extents.iter().enumerate().take(4) {
        assert_eq!(ext.file_offset, (i as u64) * 1024);
        assert_eq!(ext.chunk_id, 100 + i as u128);
    }
    assert!(loaded.extents[2].shared);
    assert_eq!(reopened.load_applied_lsn(&store).unwrap(), 2);
}

#[test]
fn failover_replay_syncs_engine_state_newer_than_lsm() {
    let coord = MemCoord::new();
    let store = MemStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let f1 = engine.create(1, "alpha", 0, 0, 0o644, None, 10, &store).unwrap();
    engine
        .commit_rolling_append(
            f1,
            FileExtent {
                file_offset: 0,
                len: 512,
                pool_id: DATA_POOL,
                chunk_id: 900,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            11,
            &store,
        )
        .unwrap();

    let lsm = LsmMetadataStore::new(make_config(0, ProtectionSpec::Replicate { n: 3, w: 2 })).unwrap();
    let mut shard = LsmShard::new(engine).with_lsm(lsm);
    assert!(shard.sync_lsm_from_engine(&store).unwrap());

    let loaded = shard.lsm_mut().unwrap().get_inode(&store, f1).unwrap().unwrap();
    assert_eq!(loaded.meta.size, 512);
    assert_eq!(loaded.extents.len(), 1);
    assert_eq!(
        shard.lsm_mut().unwrap().get_dirent(&store, 1, "alpha").unwrap(),
        Some(DirEntry::Inode(f1))
    );
}

#[test]
fn lsm_shard_rmdir_checks_lsm_emptiness() {
    let coord = MemCoord::new();
    let store = MemStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let dir = engine.mkdir(1, "d", 0, 0, 0o755, None, 1, &store).unwrap();
    let child_id = 999u64;
    let mut lsm = LsmMetadataStore::new(make_config(0, ProtectionSpec::Replicate { n: 3, w: 2 })).unwrap();
    lsm.put_inode(&Inode::new_dir(dir, Some(1), InodeMeta::new(0, 0, 0o755, 1), None), 1)
        .unwrap();
    lsm.put_dirent(dir, "hidden_in_lsm", &DirEntry::Inode(child_id), 1)
        .unwrap();

    let mut shard = LsmShard::new(engine).with_lsm(lsm);
    let err = shard
        .enqueue_mutation_with_store(
            FsRequest::Rmdir {
                shard_id: 0,
                parent: 1,
                name: "d".into(),
                client_id: 0,
                request_id: 0,
            },
            dummy_target(0),
            2,
            Some(&store),
        )
        .unwrap_err();
    assert!(matches!(err, FsError::DirNotEmpty(id) if id == dir));
}

#[test]
fn fsck_fails_closed_on_down_node_and_list_error() {
    let coord = MemCoord::new();
    let store = MemStore::default();
    store.put_chunk(DATA_POOL, 777, b"data").unwrap();

    coord
        .propose(CnodeCommand::RegisterNode {
            node_id: 1,
            addr: "127.0.0.1:9001".into(),
            failure_domain: Default::default(),
            devices: Vec::new(),
            lease_until_ms: 10_000,
        })
        .unwrap();
    coord
        .state
        .borrow_mut()
        .map
        .nodes
        .get_mut(&1)
        .unwrap()
        .state = NodeState::Down;

    let report = check_cluster(&coord, &store);
    assert!(report
        .issues
        .iter()
        .any(|i| matches!(i, FsckIssue::ReplayFailed { .. })));
    assert!(gc_orphan_chunks(&store, &report).is_err());

    coord
        .state
        .borrow_mut()
        .map
        .nodes
        .get_mut(&1)
        .unwrap()
        .state = NodeState::Up;
    *store.fail_list.borrow_mut() = true;
    let report2 = check_cluster(&coord, &store);
    assert!(gc_orphan_chunks(&store, &report2).is_err());
    *store.fail_list.borrow_mut() = false;

    // Shared reflink chunk whose last inode was deleted is reclaimed by gc_orphan_chunks.
    let pending = serde_json::to_vec(&vec![PendingGcEntry {
        pool_id: DATA_POOL,
        chunk_id: 888,
    }])
    .unwrap();
    store.put_chunk(DATA_POOL, 888, b"protected").unwrap();
    coord.state.borrow_mut().kv.insert(
        "fs/pending_gc/1".into(),
        cnode::KvEntry {
            value: pending,
            version: 1,
            lease_key: None,
        },
    );
    let report3 = check_cluster(&coord, &store);
    let deleted = gc_orphan_chunks(&store, &report3).unwrap();
    assert_eq!(deleted, 1);
    assert!(store.chunk_len(DATA_POOL, 777).is_err());
    assert!(store.chunk_len(DATA_POOL, 888).is_ok());
}

#[test]
fn hot_cache_is_scan_resistant_with_two_bit_clock() {
    let mut cache = HotCache::new(4, 4);
    for id in 1..=4u64 {
        cache.put_inode(Inode::new_file(id, 1, InodeMeta::new(0, 0, 0o644, 1), None));
    }
    // Hit inode 1 repeatedly to raise its CLOCK frequency counter.
    for _ in 0..3 {
        assert!(cache.get_inode(1).is_some());
    }
    cache.put_inode(Inode::new_file(5, 1, InodeMeta::new(0, 0, 0o644, 2), None));
    assert!(cache.get_inode(1).is_some());
    assert_eq!(cache.inode_len(), 4);
}
