//! Adversarial & crash-recovery tests for `ShardEngine`, split/merge self-heal,
//! reflink shared-chunk GC safety, and `fsck`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, PoolId};
use lfsnode::{
    check_cluster, gc_orphan_chunks, init_fs_root, CoordClient, CoordError, FileExtent, FsError,
    FsProtectionSpec, FsckIssue, ShardEngine, ShardState, ShardStore, StoreError,
};

const META_POOL: PoolId = 1;
const DATA_POOL: PoolId = 2;

#[derive(Default)]
struct SimShardStore {
    chunks: RefCell<BTreeMap<(PoolId, ChunkId), Vec<u8>>>,
    sealed: RefCell<BTreeSet<(PoolId, ChunkId)>>,
}

impl ShardStore for SimShardStore {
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
            return Err(StoreError::Sealed(format!(
                "chunk ({pool_id}, {chunk_id}) is sealed"
            )));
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
        self.sealed.borrow_mut().remove(&(pool_id, chunk_id));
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
        Ok(self
            .chunks
            .borrow()
            .keys()
            .filter(|(p, _)| *p == pool_id)
            .map(|(_, c)| *c)
            .collect())
    }
}

struct SimCoord {
    state: RefCell<cnode::CnodeState>,
}

impl SimCoord {
    fn new() -> Self {
        let coord = Self {
            state: RefCell::new(cnode::CnodeState::new(1)),
        };
        init_fs_root(&coord, META_POOL, 1).unwrap();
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
        coord
            .propose(CnodeCommand::CreatePool {
                pool_id: DATA_POOL,
                name: "data".into(),
                policy,
                pg_count: 16,
            })
            .unwrap();
        coord
    }
}

impl CoordClient for SimCoord {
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

#[test]
fn atomic_file_overwrite_rename_and_cold_replay() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();

    let a = engine.create(1, "a", 0, 0, 0o644, None, 1, &store).unwrap();
    let b = engine.create(1, "b", 0, 0, 0o644, None, 2, &store).unwrap();
    store.put_chunk(DATA_POOL, 10, b"old-b").unwrap();
    store.put_chunk(DATA_POOL, 11, b"new-a").unwrap();
    engine
        .commit_rolling_append(
            b,
            FileExtent {
                file_offset: 0,
                len: 5,
                pool_id: DATA_POOL,
                chunk_id: 10,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            3,
            &store,
        )
        .unwrap();
    engine
        .commit_rolling_append(
            a,
            FileExtent {
                file_offset: 0,
                len: 5,
                pool_id: DATA_POOL,
                chunk_id: 11,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            4,
            &store,
        )
        .unwrap();

    let replaced = engine.rename(1, "a", 1, "b", 5, &store).unwrap();
    assert_eq!(replaced.len(), 1);
    assert_eq!(replaced[0].chunk_id, 10);

    // Leaked replaced chunk is caught by fsck and reclaimed by gc_orphan_chunks.
    let report = check_cluster(&coord, &store);
    assert!(report.issues.iter().any(|i| matches!(
        i,
        FsckIssue::LeakedDataChunk {
            pool_id: DATA_POOL,
            chunk_id: 10
        }
    )));
    assert_eq!(gc_orphan_chunks(&store, &report).unwrap(), 1);

    coord
        .propose(CnodeCommand::ExpireLeases {
            now_ms: 20_000,
            down_out_grace_ms: 0,
        })
        .unwrap();
    let replayed = ShardEngine::open_from_store(0, 2, 40_000, 20_000, &coord, &store).unwrap();
    assert!(matches!(
        replayed.lookup(1, "a"),
        Err(FsError::NotFound { .. })
    ));
    assert_eq!(replayed.lookup(1, "b").unwrap(), a);
    assert!(check_cluster(&coord, &store).is_clean());
}

#[test]
fn reflink_shared_chunk_gc_safety() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();

    let src = engine.create(1, "src", 0, 0, 0o644, None, 1, &store).unwrap();
    store.put_chunk(DATA_POOL, 42, b"shared-payload").unwrap();
    engine
        .commit_rolling_append(
            src,
            FileExtent {
                file_offset: 0,
                len: 14,
                pool_id: DATA_POOL,
                chunk_id: 42,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            2,
            &store,
        )
        .unwrap();
    let clone = engine
        .reflink(src, 1, "clone", 0, None, 3, &store)
        .unwrap();
    assert_eq!(engine.stat(clone).unwrap().meta.size, 14);

    // Unlinking src keeps chunk 42 live because clone still references it.
    engine.unlink(1, "src", &store).unwrap();
    assert!(check_cluster(&coord, &store).is_clean());

    // Unlinking clone leaves chunk 42 unreferenced; fsck detects & GC reclaims it.
    engine.unlink(1, "clone", &store).unwrap();
    let report = check_cluster(&coord, &store);
    assert!(report.issues.iter().any(|i| matches!(
        i,
        FsckIssue::LeakedDataChunk {
            pool_id: DATA_POOL,
            chunk_id: 42
        }
    )));
    assert_eq!(gc_orphan_chunks(&store, &report).unwrap(), 1);
    assert!(check_cluster(&coord, &store).is_clean());
}

#[test]
fn fsck_reports_extent_offset_plus_len_overflow() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let f = engine.create(1, "bad", 0, 0, 0o644, None, 1, &store).unwrap();
    engine
        .commit_rolling_append(
            f,
            FileExtent {
                file_offset: 0,
                len: u64::MAX,
                pool_id: DATA_POOL,
                chunk_id: 77,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            2,
            &store,
        )
        .unwrap();
    // Corrupt chunk_offset post-commit so fsck observes chunk_offset + len overflow.
    engine.inodes.get_mut(&f).unwrap().extents[0].chunk_offset = 10;
    engine.checkpoint_and_gc(50, &coord, &store).unwrap();

    let report = check_cluster(&coord, &store);
    assert!(report
        .issues
        .iter()
        .any(|i| matches!(i, FsckIssue::ExtentOverflow { .. })));
}

#[test]
fn repeated_split_merge_thrash() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut root = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let dir = root.mkdir(1, "thrash", 0, 0, 0o755, None, 1, &store).unwrap();
    root.create(dir, "keep", 0, 0, 0o644, None, 2, &store).unwrap();

    for round in 1..=3u64 {
        let child_id = round;
        let ckpt = 100 + round;
        root.split_subtree(1, "thrash", child_id, ckpt.into(), &coord, &store)
            .unwrap();
        let child = ShardEngine::open_from_store(child_id, 2, 10_000, 10 + round, &coord, &store)
            .unwrap();
        let snap = child
            .prepare_merge(0, 10 + round, lfsnode::DEFAULT_MERGE_TIMEOUT_MS, &coord)
            .unwrap();
        root.complete_merge(1, "thrash", snap, &coord, &store)
            .unwrap();
        assert_eq!(
            lfsnode::load_shard_table(&coord)[&child_id].state,
            ShardState::Dissolved
        );
        assert!(root.lookup(dir, "keep").is_ok());
    }
    assert!(check_cluster(&coord, &store).is_clean());
}
