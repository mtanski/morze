//! Bridge adapters connecting `lfsnode`'s [`ShardStore`] and [`CoordClient`]
//! to `morze-log`'s [`LogChunkStore`] and [`LogManifestStore`].
//!
//! Single-lease invariant: `ShardLogManifestStore` binds directly to the
//! shard's own lease (`shard_table::lease_key(shard_id)`) rather than acquiring
//! a separate log lease, eliminating dual-lease skew.

use cnode::{ChunkId, CnodeCommand, KvCompare, KvOp, PoolId};
use morze_lfs_proto::model as proto_model;
use morze_log::{AppendOutcome, LogChunkStore, LogError, LogManifest, LogManifestStore, SegmentMeta};

use crate::shard_table::{self, FsShardId};
use crate::traits::{CoordClient, CoordError, ShardStore, StoreError};

/// Logical `morze-log` name for a shard's WAL.
pub fn shard_log_name(shard_id: FsShardId) -> String {
    format!("lfs-shard-{shard_id}")
}

/// `cnode` KV key storing the serialized `morze-log` [`LogManifest`] for `shard_id`.
pub fn wal_manifest_key(shard_id: FsShardId) -> String {
    format!("fs/wal_manifests/{shard_id}")
}

/// Convert a `morze-log` [`LogManifest`] into the `morze-lfs-proto` wire/disk representation.
pub fn manifest_to_proto(m: &LogManifest) -> proto_model::LogManifest {
    proto_model::LogManifest {
        log_name: m.log_name.clone(),
        epoch: m.epoch,
        next_seg_id: m.next_seg_id,
        trimmed_lsn: m.trimmed_lsn,
        segments: m
            .segments
            .iter()
            .map(|s| proto_model::SegmentMeta {
                seg_id: s.seg_id,
                pool_id: s.pool_id,
                chunk_id: s.chunk_id,
                start_lsn: s.start_lsn,
                end_lsn: s.end_lsn,
                byte_len: s.byte_len,
                sealed: s.sealed,
            })
            .collect(),
    }
}

/// Convert a `morze-lfs-proto` [`proto_model::LogManifest`] into `morze-log`'s [`LogManifest`].
pub fn manifest_from_proto(m: proto_model::LogManifest) -> LogManifest {
    LogManifest {
        log_name: m.log_name,
        epoch: m.epoch,
        next_seg_id: m.next_seg_id,
        trimmed_lsn: m.trimmed_lsn,
        segments: m
            .segments
            .into_iter()
            .map(|s| SegmentMeta {
                seg_id: s.seg_id,
                pool_id: s.pool_id,
                chunk_id: s.chunk_id,
                start_lsn: s.start_lsn,
                end_lsn: s.end_lsn,
                byte_len: s.byte_len,
                sealed: s.sealed,
            })
            .collect(),
    }
}

/// Load a shard's `morze-log` [`LogManifest`] from `cnode` KV.
pub fn load_manifest_from_coord(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<LogManifest>, LogError> {
    let key = wal_manifest_key(shard_id);
    let Some(entry) = coord.kv_get(&key).map_err(|e| LogError::Io(e.to_string()))? else {
        return Ok(None);
    };
    morze_lfs_proto::disk_codec::decode_log_manifest_packed(&entry.value)
        .map(manifest_from_proto)
        .map(Some)
        .map_err(|e| LogError::Corrupt(format!("invalid wal manifest for shard {shard_id}: {e}")))
}

/// [`LogChunkStore`] adapter over a borrowed [`ShardStore`].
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
            Err(StoreError::Sealed(_)) => Err(LogError::Sealed),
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
        let proto = manifest_to_proto(manifest);
        let value = morze_lfs_proto::disk_codec::encode_log_manifest_packed(&proto)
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
            now_ms: 0,
        };
        match self.coord.propose(cmd) {
            Ok(_) => Ok(()),
            Err(
                CoordError::TxnFailed(_)
                | CoordError::LeaseHeld(_)
                | CoordError::Map(cnode::MapError::TxnFailed(_) | cnode::MapError::LeaseHeld { .. }),
            ) => {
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
            }
            Err(e) => Err(LogError::Io(e.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use cnode::{ClusterMap, KvEntry, LeaseRecord, MapEpoch, MapError, ProtectionSpec};

    struct ErrStore(fn() -> StoreError);
    impl ShardStore for ErrStore {
        fn put_chunk(&self, _: PoolId, _: ChunkId, _: &[u8]) -> Result<(), StoreError> {
            Err((self.0)())
        }
        fn append_chunk(
            &self,
            _: PoolId,
            _: ChunkId,
            _: u64,
            _: &[u8],
        ) -> Result<u64, StoreError> {
            Err((self.0)())
        }
        fn get_chunk(&self, _: PoolId, _: ChunkId) -> Result<Vec<u8>, StoreError> {
            Err((self.0)())
        }
        fn get_range(&self, _: PoolId, _: ChunkId, _: u64, _: usize) -> Result<Vec<u8>, StoreError> {
            Err((self.0)())
        }
        fn delete_chunk(&self, _: PoolId, _: ChunkId) -> Result<(), StoreError> {
            Err((self.0)())
        }
        fn seal_chunk(&self, _: PoolId, _: ChunkId) -> Result<u64, StoreError> {
            Err((self.0)())
        }
        fn chunk_len(&self, _: PoolId, _: ChunkId) -> Result<u64, StoreError> {
            Err((self.0)())
        }
        fn list_chunks(&self, _: PoolId) -> Result<Vec<ChunkId>, StoreError> {
            Err((self.0)())
        }
        fn put_chunk_protected(
            &self,
            _: PoolId,
            _: ChunkId,
            _: &[u8],
            _: &ProtectionSpec,
        ) -> Result<(), StoreError> {
            Err((self.0)())
        }
    }

    struct ErrCoord {
        make_err: fn() -> CoordError,
        lease_epoch: u64,
    }
    impl CoordClient for ErrCoord {
        fn get_map(&self) -> Result<ClusterMap, CoordError> {
            Err((self.make_err)())
        }
        fn propose(&self, _: CnodeCommand) -> Result<MapEpoch, CoordError> {
            Err((self.make_err)())
        }
        fn kv_get(&self, _: &str) -> Result<Option<KvEntry>, CoordError> {
            Ok(None)
        }
        fn kv_list(&self, _: &str) -> Result<BTreeMap<String, KvEntry>, CoordError> {
            Ok(BTreeMap::new())
        }
        fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, CoordError> {
            Ok(Some(LeaseRecord {
                key: key.to_string(),
                owner: Some(1),
                lease_epoch: self.lease_epoch,
                lease_until_ms: 1000,
            }))
        }
        fn lease_list(&self, _: &str) -> Result<BTreeMap<String, LeaseRecord>, CoordError> {
            Ok(BTreeMap::new())
        }
    }

    fn dummy_manifest() -> LogManifest {
        LogManifest {
            log_name: "lfs-shard-1".to_string(),
            epoch: 3,
            next_seg_id: 1,
            trimmed_lsn: 0,
            segments: Vec::new(),
        }
    }

    #[test]
    fn append_classifies_typed_sealed_only() {
        let store = ErrStore(|| StoreError::Sealed("sealed".into()));
        let mut adapter = ShardLogChunkStore(&store);
        assert!(matches!(
            adapter.append_chunk(1, 2, 0, b"x"),
            Err(LogError::Sealed)
        ));

        let io_store = ErrStore(|| StoreError::Io("message mentioning sealed".into()));
        let mut io_adapter = ShardLogChunkStore(&io_store);
        assert!(matches!(
            io_adapter.append_chunk(1, 2, 0, b"x"),
            Err(LogError::Io(_))
        ));
    }

    #[test]
    fn cas_manifest_classifies_typed_stale_epoch_only() {
        for make_err in [
            (|| CoordError::TxnFailed("mismatch".into())) as fn() -> CoordError,
            || CoordError::LeaseHeld("held".into()),
            || CoordError::Map(MapError::TxnFailed("failed".into())),
        ] {
            let coord = ErrCoord {
                make_err,
                lease_epoch: 9,
            };
            let mut store = ShardLogManifestStore::new(&coord, 1, 3);
            assert!(matches!(
                store.cas_manifest(3, &dummy_manifest()),
                Err(LogError::StaleEpoch {
                    expected: 3,
                    actual: 9
                })
            ));
        }

        let unavail = ErrCoord {
            make_err: || CoordError::Unavailable("network timeout referencing lease".into()),
            lease_epoch: 9,
        };
        let mut store = ShardLogManifestStore::new(&unavail, 1, 3);
        assert!(matches!(
            store.cas_manifest(3, &dummy_manifest()),
            Err(LogError::Io(_))
        ));
    }
}
