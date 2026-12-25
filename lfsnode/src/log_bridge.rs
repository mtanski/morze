//! Bridge adapters connecting `lfsnode`'s [`ShardStore`] and [`CoordClient`]
//! to `morze-log`'s [`LogChunkStore`] and [`LogManifestStore`].
//!
//! Single-lease invariant: `ShardLogManifestStore` binds directly to the
//! shard's own lease (`shard_table::lease_key(shard_id)`) rather than acquiring
//! a separate log lease, eliminating dual-lease skew.

use cnode::{ChunkId, CnodeCommand, KvCompare, KvOp, PoolId};
use morze_log::{AppendOutcome, LogChunkStore, LogError, LogManifest, LogManifestStore};

use crate::shard_table::{self, FsShardId};
use crate::traits::{CoordClient, ShardStore, StoreError};

/// `cnode` KV key storing the serialized `morze_log::LogManifest` for `shard_id`.
pub fn wal_manifest_key(shard_id: FsShardId) -> String {
    format!("fs/shards/{shard_id}/wal_manifest")
}

/// Deterministic `morze-log` name for `shard_id`'s WAL.
pub fn shard_log_name(shard_id: FsShardId) -> String {
    format!("fs-shard-{shard_id}")
}

/// Load a shard's `LogManifest` from `cnode` KV (or `None` if unset).
pub fn load_manifest_from_coord(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<LogManifest>, LogError> {
    let key = wal_manifest_key(shard_id);
    let Some(entry) = coord.kv_get(&key).map_err(|e| LogError::Io(e.to_string()))? else {
        return Ok(None);
    };
    let manifest = crate::disk_codec::decode_log_manifest_packed(&entry.value)
        .map_err(|e| LogError::Corrupt(format!("invalid wal manifest for shard {shard_id}: {e}")))?;
    Ok(Some(manifest))
}

/// [`LogChunkStore`] backed by a borrowed [`ShardStore`].
pub struct ShardLogChunkStore<'a>(pub &'a dyn ShardStore);

impl LogChunkStore for ShardLogChunkStore<'_> {
    fn append_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        expected_offset: u64,
        data: &[u8],
    ) -> Result<AppendOutcome, LogError> {
        match self.0.append_chunk(pool_id, chunk_id, expected_offset, data) {
            Ok(new_len) => Ok(AppendOutcome {
                new_len,
                degraded: false,
            }),
            Err(StoreError::OffsetMismatch { expected, got }) => Err(LogError::OffsetMismatch {
                expected,
                actual: got,
            }),
            Err(StoreError::Io(ref msg)) if is_sealed_msg(msg) => Err(LogError::Sealed),
            Err(e) => Err(LogError::Io(e.to_string())),
        }
    }

    fn seal_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        _epoch: u64,
    ) -> Result<u64, LogError> {
        match self.0.seal_chunk(pool_id, chunk_id) {
            Ok(len) => Ok(len),
            Err(StoreError::NotFound { .. }) => Err(LogError::MissingSegment {
                seg_id: 0,
                chunk_id,
            }),
            Err(e) => Err(LogError::Io(e.to_string())),
        }
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, LogError> {
        match self.0.get_range(pool_id, chunk_id, offset, len) {
            Ok(bytes) => Ok(bytes),
            Err(StoreError::NotFound { .. }) => Err(LogError::MissingSegment {
                seg_id: 0,
                chunk_id,
            }),
            Err(e) => Err(LogError::Io(e.to_string())),
        }
    }

    fn delete_chunk(&mut self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), LogError> {
        match self.0.delete_chunk(pool_id, chunk_id) {
            Ok(()) | Err(StoreError::NotFound { .. }) => Ok(()),
            Err(e) => Err(LogError::Io(e.to_string())),
        }
    }
}

/// [`LogManifestStore`] bound to a [`CoordClient`] and an already-acquired
/// shard lease (`shard_table::lease_key(shard_id)`).
pub struct ShardLogManifestStore<'a> {
    coord: &'a dyn CoordClient,
    shard_id: FsShardId,
    lease_epoch: u64,
}

impl<'a> ShardLogManifestStore<'a> {
    pub fn new(coord: &'a dyn CoordClient, shard_id: FsShardId, lease_epoch: u64) -> Self {
        Self {
            coord,
            shard_id,
            lease_epoch,
        }
    }
}

impl LogManifestStore for ShardLogManifestStore<'_> {
    fn acquire_epoch(
        &mut self,
        _log_name: &str,
        _owner_id: u64,
        _ttl_ms: u64,
        _now_ms: u64,
    ) -> Result<u64, LogError> {
        Ok(self.lease_epoch)
    }

    fn load_manifest(&self, _log_name: &str) -> Result<Option<LogManifest>, LogError> {
        load_manifest_from_coord(self.coord, self.shard_id)
    }

    fn cas_manifest(
        &mut self,
        expected_epoch: u64,
        manifest: &LogManifest,
    ) -> Result<(), LogError> {
        let lkey = shard_table::lease_key(self.shard_id);
        let mkey = wal_manifest_key(self.shard_id);
        let value = crate::disk_codec::encode_log_manifest_packed(manifest)
            .map_err(|e| LogError::Corrupt(format!("serialize wal manifest failed: {e}")))?;
        let cmd = CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: expected_epoch,
            }],
            ops: vec![KvOp::Put {
                key: mkey,
                value,
                lease_key: Some(lkey.clone()),
            }],
        };
        match self.coord.propose(cmd) {
            Ok(_) => Ok(()),
            Err(e) => {
                let msg = e.to_string();
                if is_stale_epoch_msg(&msg) {
                    let actual = self
                        .coord
                        .lease_get(&lkey)
                        .ok()
                        .flatten()
                        .map(|l| l.lease_epoch)
                        .unwrap_or(0);
                    Err(LogError::StaleEpoch {
                        expected: expected_epoch,
                        actual,
                    })
                } else {
                    Err(LogError::Io(msg))
                }
            }
        }
    }
}

fn is_sealed_msg(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("code_sealed") || lower.contains("is sealed") || lower.contains("sealed")
}

fn is_stale_epoch_msg(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("kv transaction failed")
        || lower.contains("txnfailed")
        || lower.contains("epoch mismatch")
        || lower.contains("lease")
}
