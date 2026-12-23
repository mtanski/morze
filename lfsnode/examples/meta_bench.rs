//! In-memory metadata throughput benchmark for `ShardEngine` using the
//! `morze-log` WAL bridge.
//!
//! Run in release mode under `scripts/capped.sh`:
//! ```sh
//! BINDGEN_EXTRA_CLANG_ARGS=-I/usr/lib/gcc/x86_64-linux-gnu/15/include \
//!   CARGO_TARGET_DIR=/home/mtanski/projects/morze/target \
//!   ./scripts/capped.sh -m 4G -- \
//!   cargo run --release --manifest-path lfsnode/Cargo.toml --example meta_bench
//! ```

use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Instant;

use cnode::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, PoolId};
use lfsnode::{
    init_fs_root, CoordClient, CoordError, ShardEngine, ShardStore, StoreError,
};

struct MemShardStore {
    chunks: RefCell<HashMap<(PoolId, ChunkId), Vec<u8>>>,
}

impl MemShardStore {
    fn new() -> Self {
        Self {
            chunks: RefCell::new(HashMap::new()),
        }
    }
}

impl ShardStore for MemShardStore {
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
        let mut chunks = self.chunks.borrow_mut();
        let buf = chunks.entry((pool_id, chunk_id)).or_default();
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
        let chunks = self.chunks.borrow();
        let buf = chunks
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
        Ok(())
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        Ok(self
            .chunks
            .borrow()
            .get(&(pool_id, chunk_id))
            .map(|b| b.len() as u64)
            .unwrap_or(0))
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

struct MemCoordClient {
    map: RefCell<cnode::CnodeState>,
}

impl MemCoordClient {
    fn new() -> Self {
        Self {
            map: RefCell::new(cnode::CnodeState::new(1)),
        }
    }
}

impl CoordClient for MemCoordClient {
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
    ) -> Result<std::collections::BTreeMap<String, cnode::KvEntry>, CoordError> {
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
    ) -> Result<std::collections::BTreeMap<String, cnode::LeaseRecord>, CoordError> {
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

fn percentile_us(sorted_us: &[f64], p: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_us.len() - 1) as f64 * p).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)]
}

fn report(op: &str, count: usize, elapsed_secs: f64, latencies_us: &mut [f64]) {
    let ops_per_sec = count as f64 / elapsed_secs;
    latencies_us.sort_by(|a, b| a.total_cmp(b));
    let p50 = percentile_us(latencies_us, 0.50);
    let p99 = percentile_us(latencies_us, 0.99);
    println!(
        "{op:<10} ops={count:<6} elapsed={elapsed_secs:.4}s throughput={ops_per_sec:.0} ops/s p50={p50:.2}us p99={p99:.2}us"
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const N_FILES: usize = 5_000;
    const N_READDIR: usize = 200;
    const POOL_ID: PoolId = 1;
    const NOW_MS: u64 = 1_000;

    let store = MemShardStore::new();
    let coord = MemCoordClient::new();
    let root_shard_id = 0u64;
    let root_inode = 1u64;
    init_fs_root(&coord, POOL_ID, root_inode)?;

    let mut engine = ShardEngine::open_from_store(
        root_shard_id,
        1,
        NOW_MS + 60_000,
        NOW_MS,
        &coord,
        &store,
    )?;

    let mut inodes = Vec::with_capacity(N_FILES);
    let mut names = Vec::with_capacity(N_FILES);
    let mut renamed_names = Vec::with_capacity(N_FILES);
    for i in 0..N_FILES {
        names.push(format!("f_{i:06}"));
        renamed_names.push(format!("r_{i:06}"));
    }

    let mut latencies_us = Vec::with_capacity(N_FILES);

    let t0 = Instant::now();
    for name in &names {
        let op_t0 = Instant::now();
        let ino = engine.create(root_inode, name, 0, 0, 0o644, None, NOW_MS, &store)?;
        latencies_us.push(op_t0.elapsed().as_secs_f64() * 1e6);
        inodes.push(ino);
    }
    report("create", N_FILES, t0.elapsed().as_secs_f64(), &mut latencies_us);

    latencies_us.clear();
    let t0 = Instant::now();
    let mut stat_sum = 0u64;
    for &ino in &inodes {
        let op_t0 = Instant::now();
        let st = engine.stat(ino)?;
        latencies_us.push(op_t0.elapsed().as_secs_f64() * 1e6);
        stat_sum = stat_sum.wrapping_add(st.id);
    }
    report("stat", N_FILES, t0.elapsed().as_secs_f64(), &mut latencies_us);

    latencies_us.clear();
    let t0 = Instant::now();
    let mut entry_sum = 0usize;
    for _ in 0..N_READDIR {
        let op_t0 = Instant::now();
        let entries = engine.readdir(root_inode)?;
        latencies_us.push(op_t0.elapsed().as_secs_f64() * 1e6);
        entry_sum += entries.len();
    }
    report("readdir", N_READDIR, t0.elapsed().as_secs_f64(), &mut latencies_us);

    latencies_us.clear();
    let t0 = Instant::now();
    for (src, dst) in names.iter().zip(renamed_names.iter()) {
        let op_t0 = Instant::now();
        engine.rename(root_inode, src, root_inode, dst, NOW_MS, &store)?;
        latencies_us.push(op_t0.elapsed().as_secs_f64() * 1e6);
    }
    report("rename", N_FILES, t0.elapsed().as_secs_f64(), &mut latencies_us);

    println!("meta_bench complete (stat_sum={stat_sum}, entry_sum={entry_sum})");
    Ok(())
}
