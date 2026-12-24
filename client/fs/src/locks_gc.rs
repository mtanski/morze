//! Advisory file locks (`ReleaseLease`), KV helpers, and durable pending-GC ledger.

use cnode::map::CnodeCommand;
use cnode::KvOp;
use morze_lfs_proto::model::{FileExtent, FsProtectionSpec};
pub use morze_lfs_proto::{PendingGcEntry, PENDING_GC_PREFIX};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{fs_prot_to_snode, is_not_found_snode_err, now_ms, split_path, FsClient, FsClientError};

/// Durable tombstone stored under `fs/pending_gc/{pool_id}/{chunk_id:032x}`.
///
/// Wraps [`PendingGcEntry`] from `morze-lfs-proto` with the extent protection
/// spec so `fsck` decodes the same JSON record directly (ignoring the extra
/// `protection` field) and `chunk_id` always encodes as a native integer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingGcRecord {
    pub(crate) entry: PendingGcEntry,
    pub(crate) protection: FsProtectionSpec,
}

impl Serialize for PendingGcRecord {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut s = serializer.serialize_struct("PendingGcRecord", 3)?;
        s.serialize_field("pool_id", &self.entry.pool_id)?;
        s.serialize_field("chunk_id", &self.entry.chunk_id)?;
        s.serialize_field("protection", &self.protection)?;
        s.end()
    }
}

impl<'de> Deserialize<'de> for PendingGcRecord {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire {
            pool_id: u32,
            chunk_id: cnode::ChunkId,
            protection: FsProtectionSpec,
        }
        let w = Wire::deserialize(deserializer)?;
        Ok(Self {
            entry: PendingGcEntry {
                pool_id: w.pool_id,
                chunk_id: w.chunk_id,
            },
            protection: w.protection,
        })
    }
}

impl PendingGcRecord {
    pub(crate) fn new(pool_id: u32, chunk_id: cnode::ChunkId, protection: FsProtectionSpec) -> Self {
        Self {
            entry: PendingGcEntry { pool_id, chunk_id },
            protection,
        }
    }

    pub(crate) fn kv_key(&self) -> String {
        format!(
            "{PENDING_GC_PREFIX}{}/{:032x}",
            self.entry.pool_id, self.entry.chunk_id
        )
    }

    pub(crate) fn to_json_bytes(&self) -> Result<Vec<u8>, FsClientError> {
        Ok(serde_json::to_vec(self)?)
    }

    pub(crate) fn from_json_bytes(bytes: &[u8]) -> Option<Self> {
        serde_json::from_slice(bytes).ok()
    }
}

impl FsClient {
    /// Acquire or renew a lease-backed advisory file lock in `cnode` KV,
    /// returning its monotonic `lease_epoch`.
    pub fn lock_file(
        &mut self,
        path: &str,
        owner_id: u64,
        ttl_ms: u64,
    ) -> Result<u64, FsClientError> {
        let norm = split_path(path)?.join("/");
        let key = format!("fs/locks/{norm}");
        let now = now_ms();
        self.cnode.propose(&CnodeCommand::AcquireLease {
            key: key.clone(),
            owner: owner_id,
            lease_until_ms: now.saturating_add(ttl_ms),
            now_ms: now,
        })?;
        let lease = self
            .cnode
            .lease_get(&key)?
            .ok_or_else(|| FsClientError::Fs(format!("lock lease '{key}' missing after acquire")))?;
        if lease.owner != Some(owner_id) {
            return Err(FsClientError::Fs(format!(
                "lock '{path}' is held by another owner ({:?})",
                lease.owner
            )));
        }
        Ok(lease.lease_epoch)
    }

    /// Release a lease-backed advisory file lock held by `(owner_id, lease_epoch)`
    /// via `CnodeCommand::ReleaseLease` so another owner can acquire immediately
    /// without waiting for TTL expiry.
    pub fn unlock_file(
        &mut self,
        path: &str,
        owner_id: u64,
        lease_epoch: u64,
    ) -> Result<(), FsClientError> {
        let norm = split_path(path)?.join("/");
        let key = format!("fs/locks/{norm}");
        let Some(lease) = self.cnode.lease_get(&key)? else {
            return Ok(());
        };
        if lease.owner != Some(owner_id) {
            return Err(FsClientError::Fs(format!(
                "cannot unlock '{path}': held by owner {:?}, not {owner_id}",
                lease.owner
            )));
        }
        if lease.lease_epoch != lease_epoch {
            return Err(FsClientError::Fs(format!(
                "cannot unlock '{path}': stale lease_epoch {lease_epoch}, current {}",
                lease.lease_epoch
            )));
        }
        self.cnode.release_lease(key, owner_id, lease_epoch)?;
        Ok(())
    }

    /// Put a key/value entry into `cnode` KV.
    pub fn put_kv(&mut self, key: &str, value: &[u8]) -> Result<(), FsClientError> {
        self.cnode.propose(&CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Put {
                key: key.to_owned(),
                value: value.to_vec(),
                lease_key: None,
            }],
        })?;
        Ok(())
    }

    pub(crate) fn delete_kv(&mut self, key: &str) -> Result<(), FsClientError> {
        self.cnode.propose(&CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Delete {
                key: key.to_owned(),
            }],
        })?;
        Ok(())
    }

    /// Unlink a file and delete its non-empty orphaned data chunk extents from `snode`.
    ///
    /// Persists pending chunk GC tombstones under `fs/pending_gc/{pool_id}/{chunk_id:032x}`
    /// *after* unlinking succeeds so a failed `unlink` never causes
    /// [`Self::resume_pending_gc`] to delete live data. Keeps any tombstone
    /// whose deletion fails with a non-`CODE_NOT_FOUND` error.
    pub fn unlink_and_gc(&mut self, path: &str) -> Result<usize, FsClientError> {
        let ino = self.stat(path)?;
        let unlinked_chunks = self.unlink(path)?;
        let mut pending = Vec::new();
        for ext in &ino.extents {
            if ext.len > 0 && unlinked_chunks.contains(&ext.chunk_id) {
                let record = PendingGcRecord::new(ext.pool_id, ext.chunk_id, ext.protection.clone());
                let key = record.kv_key();
                let bytes = record.to_json_bytes()?;
                self.put_kv(&key, &bytes)?;
                pending.push((key, record));
            }
        }
        self.drain_pending_records(pending)
    }

    pub(crate) fn gc_replaced_extents(&mut self, extents: &[FileExtent]) -> Result<(), FsClientError> {
        let mut pending = Vec::new();
        for ext in extents {
            if ext.len > 0 {
                let record = PendingGcRecord::new(ext.pool_id, ext.chunk_id, ext.protection.clone());
                let key = record.kv_key();
                let bytes = record.to_json_bytes()?;
                self.put_kv(&key, &bytes)?;
                pending.push((key, record));
            }
        }
        let _ = self.drain_pending_records(pending)?;
        Ok(())
    }

    /// Resume deleting any chunks left behind by interrupted `unlink_and_gc`
    /// or extent-replacement operations by scanning `fs/pending_gc/` tombstones.
    ///
    /// Treats `CODE_NOT_FOUND` (including on `delete_ec` / `delete_ulrc`) as
    /// already-deleted idempotent success. Keeps any tombstone whose deletion
    /// fails with a non-`CODE_NOT_FOUND` error so a subsequent call can retry.
    pub fn resume_pending_gc(&mut self) -> Result<usize, FsClientError> {
        let entries = self.cnode.kv_list(PENDING_GC_PREFIX)?;
        let mut pending = Vec::new();
        for (key, kv) in entries {
            let Some(record) = PendingGcRecord::from_json_bytes(&kv.value) else {
                continue;
            };
            pending.push((key, record));
        }
        self.drain_pending_records(pending)
    }

    fn drain_pending_records(
        &mut self,
        pending: Vec<(String, PendingGcRecord)>,
    ) -> Result<usize, FsClientError> {
        let mut deleted = 0usize;
        let mut first_err: Option<FsClientError> = None;
        for (key, record) in pending {
            let prot = fs_prot_to_snode(&record.protection);
            match self
                .snode
                .delete_protected(record.entry.pool_id, record.entry.chunk_id, &prot)
            {
                Ok(_) => {}
                Err(ref err) if is_not_found_snode_err(err) => {}
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err.into());
                    }
                    continue;
                }
            }
            if let Err(err) = self.delete_kv(&key) {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                continue;
            }
            deleted += 1;
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(deleted),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_gc_record_roundtrips_and_decodes_as_fsck_entry() {
        let record = PendingGcRecord::new(
            7,
            0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10_u128,
            FsProtectionSpec::Ec {
                k: 4,
                m: 2,
                stripe_unit: 4096,
            },
        );
        assert_eq!(
            record.kv_key(),
            "fs/pending_gc/7/0102030405060708090a0b0c0d0e0f10"
        );

        let bytes = record.to_json_bytes().expect("serialize pending gc");
        let decoded = PendingGcRecord::from_json_bytes(&bytes).expect("decode PendingGcRecord");
        assert_eq!(decoded, record);

        // Must also decode cleanly as morze_lfs_proto::PendingGcEntry so fsck protects the chunk.
        let fsck_entry: PendingGcEntry =
            serde_json::from_slice(&bytes).expect("decode as morze_lfs_proto::PendingGcEntry");
        assert_eq!(fsck_entry, record.entry);
    }
}
