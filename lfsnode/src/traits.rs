//! Sans-IO storage and coordination traits used by both the deterministic
//! simulator and the real `lfsnode` server binary.

use std::collections::BTreeMap;

use cnode::{ChunkId, ClusterMap, CnodeCommand, KvEntry, LeaseRecord, MapEpoch, MapError, PoolId, ProtectionSpec};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("chunk ({pool_id}, {chunk_id}) not found")]
    NotFound { pool_id: PoolId, chunk_id: ChunkId },
    #[error("append offset mismatch: expected {expected}, got {got}")]
    OffsetMismatch { expected: u64, got: u64 },
    #[error("chunk is sealed: {0}")]
    Sealed(String),
    #[error("injected store failure: {0}")]
    Io(String),
}

#[derive(Debug, Error)]
pub enum CoordError {
    #[error("map error: {0}")]
    Map(#[from] MapError),
    #[error("kv transaction failed: {0}")]
    TxnFailed(String),
    #[error("lease held or stale epoch: {0}")]
    LeaseHeld(String),
    #[error("injected coord failure: {0}")]
    Unavailable(String),
}

/// Chunk store abstraction (backed by `client/snode` in production or an
/// in-memory fault-injecting store in simulation).
pub trait ShardStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError>;
    fn put_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        _protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        self.put_chunk(pool_id, chunk_id, data)
    }
    fn append_chunk(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, StoreError>;
    fn get_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<Vec<u8>, StoreError>;
    fn get_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        _protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        self.get_chunk(pool_id, chunk_id)
    }
    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StoreError>;
    fn get_range_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
        _protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        self.get_range(pool_id, chunk_id, offset, len)
    }
    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError>;
    fn delete_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        _protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        self.delete_chunk(pool_id, chunk_id)
    }
    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError>;
    fn chunk_len(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError>;
    fn chunk_len_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        _protection: &ProtectionSpec,
    ) -> Result<u64, StoreError> {
        self.chunk_len(pool_id, chunk_id)
    }
    fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError>;
}

/// `cnode` coordination abstraction (backed by `client/cnode` in production or
/// an in-memory `CnodeState` in simulation).
pub trait CoordClient {
    fn get_map(&self) -> Result<ClusterMap, CoordError>;
    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError>;
    fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, CoordError>;
    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, CoordError>;
    fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, CoordError>;
    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, CoordError>;
}
