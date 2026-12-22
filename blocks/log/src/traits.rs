//! Sans-IO storage traits for chunk data and manifest/lease control plane.

use cnode::{ChunkId, PoolId};

use crate::model::{AppendOutcome, LogError, LogManifest};

/// Data-plane chunk storage abstraction (backed in production by `rnode`/`snode`).
pub trait LogChunkStore {
    fn append_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        expected_offset: u64,
        data: &[u8],
    ) -> Result<AppendOutcome, LogError>;

    /// Quorum-seal a chunk (`OP_POOL_SEAL`) and return its durable byte length.
    ///
    /// Returns `Ok(0)` if the chunk has never been written.
    fn seal_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
    ) -> Result<u64, LogError>;

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, LogError>;

    fn delete_chunk(&mut self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), LogError>;
}

/// Control-plane manifest and writer-epoch lease abstraction (backed by `cnode`).
pub trait LogManifestStore {
    fn acquire_epoch(
        &mut self,
        log_name: &str,
        owner_id: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, LogError>;

    fn load_manifest(&self, log_name: &str) -> Result<Option<LogManifest>, LogError>;

    fn cas_manifest(
        &mut self,
        expected_epoch: u64,
        manifest: &LogManifest,
    ) -> Result<(), LogError>;
}
