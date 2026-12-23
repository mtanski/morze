use super::*;
use std::cell::RefCell;

use cnode::CnodeCommand;

use crate::shard_table::init_fs_root;
use crate::traits::{CoordClient, CoordError};

struct MockCoord {
    state: RefCell<cnode::CnodeState>,
}

impl MockCoord {
    fn new() -> Self {
        Self {
            state: RefCell::new(cnode::CnodeState::new(1)),
        }
    }
}

impl CoordClient for MockCoord {
    fn get_map(&self) -> Result<cnode::ClusterMap, CoordError> {
        Ok(self.state.borrow().map.clone())
    }
    fn propose(&self, cmd: CnodeCommand) -> Result<cnode::MapEpoch, CoordError> {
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

#[derive(Default)]
struct MockStore {
    chunks: RefCell<BTreeMap<(PoolId, ChunkId), Vec<u8>>>,
    deleted: RefCell<Vec<(PoolId, ChunkId)>>,
}

impl ShardStore for MockStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        self.chunks
            .borrow_mut()
            .insert((pool_id, chunk_id), data.to_vec());
        Ok(())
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
    fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
        Ok(self
            .chunks
            .borrow()
            .keys()
            .filter(|(p, _)| *p == pool_id)
            .map(|(_, c)| *c)
            .collect())
    }
    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        self.deleted.borrow_mut().push((pool_id, chunk_id));
        self.chunks
            .borrow_mut()
            .remove(&(pool_id, chunk_id))
            .map(|_| ())
            .ok_or(StoreError::NotFound { pool_id, chunk_id })
    }
}

fn data_pool_policy() -> cnode::PoolPolicy {
    serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": { "Replicate": { "n": 3, "w": 2 } },
        "allowed_protections": [{ "Replicate": { "n": 3, "w": 2 } }],
        "max_bytes": null,
        "domain_constraints": [],
        "is_meta": false
    }))
    .unwrap()
}

#[test]
fn fsck_reports_undecodable_shard_and_gc_fails_closed() {
    let coord = MockCoord::new();
    let store = MockStore::default();
    const META_POOL: PoolId = 1;
    const DATA_POOL: PoolId = 2;

    init_fs_root(&coord, META_POOL, 1).expect("init_fs_root");
    coord
        .propose(CnodeCommand::CreatePool {
            pool_id: DATA_POOL,
            name: "data".into(),
            policy: data_pool_policy(),
            pg_count: 16,
        })
        .unwrap();

    coord.state.borrow_mut().kv.insert(
        "fs/shards/99".to_string(),
        cnode::KvEntry {
            value: vec![0xDE, 0xAD, 0xBE, 0xEF],
            version: 1,
            lease_key: None,
        },
    );
    store.put_chunk(DATA_POOL, 0x1234, b"maybe-live").unwrap();

    let report = check_cluster(&coord, &store);
    assert!(report
        .issues
        .iter()
        .any(|i| matches!(i, FsckIssue::ReplayFailed { shard_id: 99, .. })));

    let err = gc_orphan_chunks(&store, &report)
        .expect_err("gc_orphan_chunks must fail closed on ReplayFailed");
    assert!(matches!(err, FsError::InvalidState(_)));
    assert!(store.deleted.borrow().is_empty());
    assert!(store.chunk_len(DATA_POOL, 0x1234).is_ok());
}

#[test]
fn fsck_protects_pending_gc_and_reclaims_unreferenced_chunks() {
    let coord = MockCoord::new();
    let store = MockStore::default();
    const META_POOL: PoolId = 1;
    const DATA_POOL: PoolId = 2;

    init_fs_root(&coord, META_POOL, 1).expect("init_fs_root");
    coord
        .propose(CnodeCommand::CreatePool {
            pool_id: DATA_POOL,
            name: "data".into(),
            policy: data_pool_policy(),
            pg_count: 16,
        })
        .unwrap();

    store.put_chunk(DATA_POOL, 0xAAAA, b"pending").unwrap();
    store.put_chunk(DATA_POOL, 0xBBBB, b"leaked").unwrap();

    let pending = serde_json::to_vec(&vec![PendingGcEntry {
        pool_id: DATA_POOL,
        chunk_id: 0xAAAA,
    }])
    .unwrap();
    coord.state.borrow_mut().kv.insert(
        "fs/pending_gc/job-1".to_string(),
        cnode::KvEntry {
            value: pending,
            version: 1,
            lease_key: None,
        },
    );

    let report = check_cluster(&coord, &store);
    assert!(!report.issues.iter().any(|i| matches!(
        i,
        FsckIssue::LeakedDataChunk {
            pool_id: DATA_POOL,
            chunk_id: 0xAAAA
        }
    )));
    assert!(report.issues.iter().any(|i| matches!(
        i,
        FsckIssue::LeakedDataChunk {
            pool_id: DATA_POOL,
            chunk_id: 0xBBBB
        }
    )));

    let deleted = gc_orphan_chunks(&store, &report).expect("gc should succeed");
    assert_eq!(deleted, 1);
    assert!(store.chunk_len(DATA_POOL, 0xAAAA).is_ok());
    assert!(store.chunk_len(DATA_POOL, 0xBBBB).is_err());
}

#[test]
fn fsck_fails_closed_on_undecodable_pending_gc() {
    let coord = MockCoord::new();
    let store = MockStore::default();
    const META_POOL: PoolId = 1;
    const DATA_POOL: PoolId = 2;

    init_fs_root(&coord, META_POOL, 1).expect("init_fs_root");
    coord
        .propose(CnodeCommand::CreatePool {
            pool_id: DATA_POOL,
            name: "data".into(),
            policy: data_pool_policy(),
            pg_count: 16,
        })
        .unwrap();
    store.put_chunk(DATA_POOL, 0xCCCC, b"data").unwrap();
    coord.state.borrow_mut().kv.insert(
        "fs/pending_gc/bad".to_string(),
        cnode::KvEntry {
            value: b"not json".to_vec(),
            version: 1,
            lease_key: None,
        },
    );

    let report = check_cluster(&coord, &store);
    assert!(gc_orphan_chunks(&store, &report).is_err());
    assert!(store.chunk_len(DATA_POOL, 0xCCCC).is_ok());
}
