//! Deterministic seeded simulator harness for `lfsnode`.
//!
//! Runs the exact production sans-IO `ShardEngine` against an unsharded
//! single-tree reference oracle (`RefFs`), with fault injection for zombie
//! leaders, torn WAL tails, bad CRCs, splits, merges/dissolves, and `lfsck`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, PoolId};
use lfsnode::{
    check_cluster, init_fs_root, CompressionMode, CoordClient, CoordError, DirSettings,
    FileExtent, FsProtectionSpec, ShardEngine, ShardStore, StoreError, WriteMode,
};

const META_POOL: PoolId = 1;
const DATA_POOL: PoolId = 2;

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

#[derive(Default)]
struct SimShardStore {
    chunks: RefCell<BTreeMap<(PoolId, ChunkId), Vec<u8>>>,
    sealed: RefCell<BTreeSet<(PoolId, ChunkId)>>,
}

impl SimShardStore {
    fn corrupt_tail(&self, pool_id: PoolId, chunk_id: ChunkId, garbage: &[u8]) {
        self.chunks
            .borrow_mut()
            .entry((pool_id, chunk_id))
            .or_default()
            .extend_from_slice(garbage);
    }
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
            return Err(StoreError::Io(format!(
                "chunk ({pool_id}, {chunk_id}) is sealed (CODE_SEALED)"
            )));
        }
        let mut map = self.chunks.borrow_mut();
        let buf = map
            .entry((pool_id, chunk_id))
            .or_default();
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
        let start = offset as usize;
        if start >= buf.len() {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(len).min(buf.len());
        Ok(buf[start..end].to_vec())
    }

    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        self.chunks.borrow_mut().remove(&(pool_id, chunk_id));
        self.sealed.borrow_mut().remove(&(pool_id, chunk_id));
        Ok(())
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        let map = self.chunks.borrow();
        let len = map
            .get(&(pool_id, chunk_id))
            .map(|b| b.len() as u64)
            .ok_or(StoreError::NotFound { pool_id, chunk_id })?;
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
    map: RefCell<cnode::CnodeState>,
}

impl SimCoord {
    fn new() -> Self {
        let coord = Self {
            map: RefCell::new(cnode::CnodeState::new(7)),
        };
        init_fs_root(&coord, META_POOL, 1).unwrap();
        coord
    }
}

impl CoordClient for SimCoord {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        Ok(self.map.borrow().map.clone())
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        self.map.borrow_mut().apply(cmd).map_err(CoordError::Map)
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

fn read_file_bytes(engine: &ShardEngine, inode: u64, store: &SimShardStore) -> Vec<u8> {
    let node = engine.stat(inode).unwrap();
    let mut out = Vec::with_capacity(node.meta.size as usize);
    for ext in &node.extents {
        let chunk = store.get_chunk(ext.pool_id, ext.chunk_id).unwrap();
        let start = ext.chunk_offset as usize;
        let end = start + ext.len as usize;
        out.extend_from_slice(&chunk[start..end]);
    }
    out.truncate(node.meta.size as usize);
    out
}

fn rep_settings() -> DirSettings {
    DirSettings {
        pool_id: Some(DATA_POOL),
        default_protection: Some(FsProtectionSpec::default_r3()),
        ..Default::default()
    }
}

#[test]
fn sim_random_ops_and_cold_replay() {
    let seed: u64 = std::env::var("SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0xCAFE_BABE_1234_5678);
    let mut rng = Rng(seed);
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut next_chunk: ChunkId = 100;

    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    next_chunk += 1;

    // Simple RefFs: path name -> file bytes (all created under root for oracle clarity).
    let mut ref_files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut file_inodes: BTreeMap<String, u64> = BTreeMap::new();
    let mut file_sealed: BTreeMap<String, bool> = BTreeMap::new();

    for i in 0..80u64 {
        let op = rng.range(5);
        match op {
            0 => {
                // Create file
                let name = format!("f_{i}");
                let id = engine
                    .create(1, &name, 1000, 1000, 0o644, Some(rep_settings()), i, &store)
                    .unwrap();
                ref_files.insert(name.clone(), Vec::new());
                file_inodes.insert(name.clone(), id);
                file_sealed.insert(name, false);
            }
            1 if !file_inodes.is_empty() => {
                // Rolling append
                let keys: Vec<String> = file_inodes.keys().cloned().collect();
                let name = keys[rng.range(keys.len() as u64) as usize].clone();
                let id = file_inodes[&name];
                let data = format!("roll-{i}-").into_bytes();
                let cid = next_chunk;
                next_chunk += 1;
                store.put_chunk(DATA_POOL, cid, &data).unwrap();
                let off = ref_files[&name].len() as u64;
                let ext = FileExtent {
                    file_offset: off,
                    len: data.len() as u64,
                    pool_id: DATA_POOL,
                    chunk_id: cid,
                    chunk_offset: 0,
                    protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
                    sealed: false,
                };
                engine.commit_rolling_append(id, ext, i, &store).unwrap();
                ref_files.get_mut(&name).unwrap().extend_from_slice(&data);
                file_sealed.insert(name, false);
            }
            2 if !file_inodes.is_empty() => {
                // In-place tail append if unsealed and has an extent
                let keys: Vec<String> = file_inodes.keys().cloned().collect();
                let name = keys[rng.range(keys.len() as u64) as usize].clone();
                let id = file_inodes[&name];
                if !file_sealed[&name] && !engine.stat(id).unwrap().extents.is_empty() {
                    let ext = engine.stat(id).unwrap().extents.last().unwrap().clone();
                    let data = format!("tail-{i}!").into_bytes();
                    let tail_end = ext.chunk_offset + ext.len;
                    store
                        .append_chunk(ext.pool_id, ext.chunk_id, tail_end, &data)
                        .unwrap();
                    let off = ref_files[&name].len() as u64;
                    engine
                        .commit_tail_append(id, off, data.len() as u64, i, &store)
                        .unwrap();
                    ref_files.get_mut(&name).unwrap().extend_from_slice(&data);
                }
            }
            3 if !file_inodes.is_empty() => {
                // Seal file
                let keys: Vec<String> = file_inodes.keys().cloned().collect();
                let name = keys[rng.range(keys.len() as u64) as usize].clone();
                let id = file_inodes[&name];
                engine.seal_file(id, i, &store).unwrap();
                file_sealed.insert(name, true);
            }
            _ => {
                // Periodic checkpoint + GC
                let ckpt = next_chunk;
                next_chunk += 1;
                engine.checkpoint_and_gc(ckpt, &coord, &store).unwrap();
            }
        }
    }

    // Expire lease and cold-replay from store on a fresh engine instance.
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms: 20_000 })
        .unwrap();
    let replayed = ShardEngine::open_from_store(0, 2, 40_000, 20_000, &coord, &store).unwrap();

    for (name, expected) in &ref_files {
        let id = replayed.lookup(1, name).unwrap();
        let actual = read_file_bytes(&replayed, id, &store);
        assert_eq!(&actual, expected, "mismatch for {name} (seed={seed})");
    }

    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck issues: {:?}", report.issues);
}

#[test]
fn sim_split_and_merge_lifecycle() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut root = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();

    let sub = root
        .mkdir(1, "hotdir", 0, 0, 0o755, Some(rep_settings()), 1, &store)
        .unwrap();
    let f1 = root
        .create(sub, "alpha", 0, 0, 0o644, None, 2, &store)
        .unwrap();
    let data = b"hello-split-merge".to_vec();
    store.put_chunk(DATA_POOL, 500, &data).unwrap();
    root.commit_rolling_append(
        f1,
        FileExtent {
            file_offset: 0,
            len: data.len() as u64,
            pool_id: DATA_POOL,
            chunk_id: 500,
            chunk_offset: 0,
            protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
            sealed: false,
        },
        3,
        &store,
    )
    .unwrap();

    // Split `hotdir` onto child shard 1.
    let child_root = root
        .split_subtree(1, "hotdir", 1, 20, &coord, &store)
        .unwrap();
    assert_eq!(child_root, sub);
    assert!(matches!(
        root.lookup(1, "hotdir"),
        Err(lfsnode::FsError::Delegated { child_shard: 1, .. })
    ));

    // Open child shard 1 on lfsnode 2 and verify inherited data.
    let child = ShardEngine::open_from_store(1, 2, 10_000, 4, &coord, &store).unwrap();
    let child_f1 = child.lookup(sub, "alpha").unwrap();
    assert_eq!(read_file_bytes(&child, child_f1, &store), data);

    // Check cluster mid-split state.
    let mid_report = check_cluster(&coord, &store);
    assert!(mid_report.is_clean(), "mid fsck: {:?}", mid_report.issues);

    // Merge child shard 1 back into root shard 0 and dissolve.
    let snap = child.prepare_merge(0, &coord).unwrap();
    root.complete_merge(1, "hotdir", snap, &coord, &store)
        .unwrap();

    let merged_sub = root.lookup(1, "hotdir").unwrap();
    let merged_f1 = root.lookup(merged_sub, "alpha").unwrap();
    assert_eq!(read_file_bytes(&root, merged_f1, &store), data);

    let final_report = check_cluster(&coord, &store);
    assert!(
        final_report.is_clean(),
        "final fsck: {:?}",
        final_report.issues
    );
}

#[test]
fn sim_zombie_leader_fencing() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();

    let mut leader1 = ShardEngine::open_from_store(0, 1, 1_000, 0, &coord, &store).unwrap();
    let _f = leader1
        .create(1, "committed", 0, 0, 0o644, None, 1, &store)
        .unwrap();

    // Leader 1 pauses past TTL; leader 2 takes over and rotates WAL chunk.
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms: 2_000 })
        .unwrap();
    let mut leader2 = ShardEngine::open_from_store(0, 2, 5_000, 2_000, &coord, &store).unwrap();
    assert_eq!(leader2.lease_epoch, 2);
    assert_ne!(leader2.active_wal_chunk(), leader1.active_wal_chunk());
    leader2
        .create(1, "after_failover", 0, 0, 0o644, None, 2_001, &store)
        .unwrap();

    // Zombie leader 1 tries to checkpoint/commit with stale lease_epoch=1 -> rejected.
    let err = leader1
        .checkpoint_and_gc(99, &coord, &store)
        .unwrap_err();
    assert!(matches!(
        err,
        lfsnode::FsError::Coord(lfsnode::CoordError::Map(cnode::MapError::TxnFailed(_)))
    ));
}

#[test]
fn sim_dir_settings_field_inheritance() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();

    // Unset root defaults to r=3 protection.
    let root_defaults = engine.get_dir_settings(1).unwrap();
    assert_eq!(root_defaults.pool_id, None);
    assert_eq!(
        root_defaults.default_protection,
        FsProtectionSpec::Replicate { n: 3, w: 2 }
    );
    assert_eq!(root_defaults.compression, CompressionMode::None);

    // Parent sets pool_id and compression, leaving default_protection unset (r=3).
    let parent = engine
        .mkdir(
            1,
            "data",
            0,
            0,
            0o755,
            Some(DirSettings {
                pool_id: Some(DATA_POOL),
                compression: Some(CompressionMode::Lz4),
                ..Default::default()
            }),
            1,
            &store,
        )
        .unwrap();

    // Child overrides only default_write_mode, inheriting pool_id, compression, and r=3.
    let child = engine
        .mkdir(
            parent,
            "logs",
            0,
            0,
            0o755,
            Some(DirSettings {
                default_write_mode: Some(WriteMode::TailAppend {
                    max_chunk_bytes: 64 * 1024 * 1024,
                }),
                ..Default::default()
            }),
            2,
            &store,
        )
        .unwrap();

    let resolved = engine.get_dir_settings(child).unwrap();
    assert_eq!(resolved.pool_id, Some(DATA_POOL));
    assert_eq!(
        resolved.default_protection,
        FsProtectionSpec::Replicate { n: 3, w: 2 }
    );
    assert_eq!(
        resolved.default_write_mode,
        Some(WriteMode::TailAppend {
            max_chunk_bytes: 64 * 1024 * 1024,
        })
    );
    assert_eq!(resolved.compression, CompressionMode::Lz4);
}

#[test]
fn sim_torn_wal_tail_and_bad_crc() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();

    let mut engine = ShardEngine::open_from_store(0, 1, 1_000, 0, &coord, &store).unwrap();
    engine
        .create(1, "good_file", 0, 0, 0o644, None, 1, &store)
        .unwrap();
    // Inject a torn WAL record + bad CRC bytes at the tail.
    store.corrupt_tail(META_POOL, 10, b"LFWL\x10\x00\x00\x00\xDE\xAD\xBE\xEFpartial");

    coord
        .propose(CnodeCommand::ExpireLeases { now_ms: 2_000 })
        .unwrap();
    let recovered = ShardEngine::open_from_store(0, 2, 5_000, 2_000, &coord, &store).unwrap();
    assert!(recovered.lookup(1, "good_file").is_ok());
}
