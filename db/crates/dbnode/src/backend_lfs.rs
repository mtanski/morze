//! Production [`DbFsBackend`] backed by `morze_fs_client::FsClientPool`
//! and `morze_cnode_client::CnodeClient`.

use std::sync::{Arc, Mutex};

use cnode::map::CnodeCommand;
use cnode::wire::{Anchor, CODE_LEASE_HELD, CODE_TXN_FAILED};
use cnode::{KvCompare, KvOp};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_fs_client::{FsClientError, FsClientPool};
use morze_lfs_proto::model::DirSettings;

use crate::backend::{CasOutcome, DbFsBackend, DbStorageError, LeaseFence, LeaseInfo};

fn map_fs_err(err: FsClientError) -> DbStorageError {
    match err {
        FsClientError::NotFound(msg) => DbStorageError::NotFound(msg),
        FsClientError::InvalidPath(msg) => DbStorageError::InvalidArgument(msg),
        FsClientError::Timeout(ms) => DbStorageError::Ambiguous(format!("fs timeout after {ms} ms")),
        other => DbStorageError::Io(other.to_string()),
    }
}

fn map_cnode_err(err: CnodeClientError) -> DbStorageError {
    match err {
        CnodeClientError::Rpc { code, message } if code == CODE_LEASE_HELD => {
            DbStorageError::LeaseLost(message)
        }
        CnodeClientError::Rpc { code, message } if code == CODE_TXN_FAILED => {
            DbStorageError::CasConflict(message)
        }
        CnodeClientError::Timeout(ms) => {
            DbStorageError::Ambiguous(format!("cnode timeout after {ms} ms"))
        }
        other => DbStorageError::Io(other.to_string()),
    }
}

/// Real `lfs` + `cnode` storage backend for background/control-plane operations.
///
/// Preserves [`Anchor::auth_token`] across both `FsClientPool` and `CnodeClient`.
/// Lane hot-path reads and WAL appends use the lock-free `LaneLfsBridge` instead.
pub struct LfsFsBackend {
    pool: Arc<FsClientPool>,
    cnode: Mutex<CnodeClient>,
}

impl LfsFsBackend {
    /// Connect to `lfs` and `cnode` using `anchor` (preserving `auth_token`).
    pub fn from_anchor(anchor: Anchor, max_fs_clients: usize) -> Result<Self, DbStorageError> {
        let cnode = CnodeClient::from_anchor(&anchor).map_err(map_cnode_err)?;
        let pool = Arc::new(FsClientPool::from_anchor(anchor, max_fs_clients));
        Ok(Self {
            pool,
            cnode: Mutex::new(cnode),
        })
    }

    /// Wrap an existing [`FsClientPool`] and [`Anchor`].
    pub fn with_pool(pool: Arc<FsClientPool>, anchor: &Anchor) -> Result<Self, DbStorageError> {
        let cnode = CnodeClient::from_anchor(anchor).map_err(map_cnode_err)?;
        Ok(Self {
            pool,
            cnode: Mutex::new(cnode),
        })
    }

    /// Access the underlying [`FsClientPool`].
    pub fn pool(&self) -> &Arc<FsClientPool> {
        &self.pool
    }

    fn lock_cnode(&self) -> Result<std::sync::MutexGuard<'_, CnodeClient>, DbStorageError> {
        self.cnode
            .lock()
            .map_err(|_| DbStorageError::Io("cnode client lock poisoned".to_string()))
    }
}

impl DbFsBackend for LfsFsBackend {
    fn mkdir_p(&self, path: &str) -> Result<(), DbStorageError> {
        self.pool.mkdir_p(path).map_err(map_fs_err)
    }

    fn put_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError> {
        let _ = self.pool.put_file(path, data, None).map_err(map_fs_err)?;
        Ok(())
    }

    fn append_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError> {
        if data.is_empty() {
            return Ok(());
        }
        self.pool.invalidate(path);
        let res = self.pool.with_client(|client| {
            match client.stat(path) {
                Ok(_) => {}
                Err(FsClientError::NotFound(_)) => {
                    if let Err(err) = client.create(path, None) {
                        match client.stat(path) {
                            Ok(_) => {}
                            Err(_) => return Err(err),
                        }
                    }
                }
                Err(e) => return Err(e),
            }
            client.write_append(path, data)?;
            Ok(())
        });
        self.pool.invalidate(path);
        res.map_err(map_fs_err)
    }

    fn read_file(&self, path: &str) -> Result<Vec<u8>, DbStorageError> {
        self.pool
            .with_client(|client| client.read_file(path))
            .map_err(map_fs_err)
    }

    fn read_range(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>, DbStorageError> {
        if path.ends_with(".wal") {
            self.pool
                .with_client(|client| client.read_range(path, offset, len))
                .map_err(map_fs_err)
        } else {
            self.pool
                .read_range_cached(path, offset, len)
                .map_err(map_fs_err)
        }
    }

    fn readdir_names(&self, path: &str) -> Result<Vec<String>, DbStorageError> {
        let entries = self.pool.readdir(path).map_err(map_fs_err)?;
        Ok(entries.into_iter().map(|(name, _)| name).collect())
    }

    fn reflink(&self, src: &str, dst: &str) -> Result<(), DbStorageError> {
        self.pool.invalidate(dst);
        let res = self.pool.with_client(|client| {
            let _ = client.reflink(src, dst, 0, None)?;
            Ok(())
        });
        self.pool.invalidate(dst);
        res.map_err(map_fs_err)
    }

    fn unlink_and_gc(&self, path: &str) -> Result<(), DbStorageError> {
        self.pool.unlink(path).map_err(map_fs_err)
    }

    fn set_dir_pool(&self, path: &str, pool_id: u32) -> Result<(), DbStorageError> {
        let settings = DirSettings {
            pool_id: Some(pool_id),
            ..Default::default()
        };
        self.pool
            .with_client(|client| client.set_dir_settings(path, settings))
            .map_err(map_fs_err)
    }

    fn kv_get(&self, key: &str) -> Result<Option<Vec<u8>>, DbStorageError> {
        let mut cnode = self.lock_cnode()?;
        let entry = cnode.kv_get(key).map_err(map_cnode_err)?;
        Ok(entry.map(|e| e.value))
    }

    fn kv_cas(
        &self,
        key: &str,
        expected_value: Option<&[u8]>,
        new_value: &[u8],
        required_lease: Option<&LeaseFence>,
    ) -> CasOutcome {
        let mut cnode = match self.lock_cnode() {
            Ok(g) => g,
            Err(e) => return CasOutcome::Ambiguous(e.to_string()),
        };

        let mut compares = Vec::with_capacity(2);
        let mut lease_key_opt = None;

        if let Some(fence) = required_lease {
            match cnode.lease_get(&fence.lease_key) {
                Ok(Some(rec)) => {
                    if rec.owner != Some(fence.expected_owner)
                        || rec.lease_epoch != fence.expected_epoch
                    {
                        return CasOutcome::Rejected;
                    }
                }
                Ok(None) => return CasOutcome::Rejected,
                Err(e) => return CasOutcome::Ambiguous(e.to_string()),
            }
            compares.push(KvCompare::LeaseEpochEq {
                lease_key: fence.lease_key.clone(),
                epoch: fence.expected_epoch,
            });
            lease_key_opt = Some(fence.lease_key.clone());
        }

        let current = match cnode.kv_get(key) {
            Ok(v) => v,
            Err(e) => return CasOutcome::Ambiguous(e.to_string()),
        };

        match (expected_value, current) {
            (None, None) => {
                compares.push(KvCompare::NotExists(key.to_string()));
            }
            (None, Some(_)) => return CasOutcome::Rejected,
            (Some(_), None) => return CasOutcome::Rejected,
            (Some(exp), Some(entry)) => {
                if entry.value.as_slice() != exp {
                    return CasOutcome::Rejected;
                }
                compares.push(KvCompare::VersionEq {
                    key: key.to_string(),
                    version: entry.version,
                });
            }
        }

        let cmd = CnodeCommand::KvTxn {
            compares,
            ops: vec![KvOp::Put {
                key: key.to_string(),
                value: new_value.to_vec(),
                lease_key: lease_key_opt,
            }],
        };

        match cnode.propose(&cmd) {
            Ok(_) => CasOutcome::Committed,
            Err(CnodeClientError::Rpc { code, .. })
                if code == CODE_TXN_FAILED || code == CODE_LEASE_HELD =>
            {
                CasOutcome::Rejected
            }
            Err(e) => CasOutcome::Ambiguous(e.to_string()),
        }
    }

    fn acquire_lease(
        &self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        let mut cnode = self.lock_cnode()?;
        cnode
            .propose(&CnodeCommand::AcquireLease {
                key: key.to_string(),
                owner,
                lease_until_ms: now_ms.saturating_add(ttl_ms),
                now_ms,
            })
            .map_err(map_cnode_err)?;
        let rec = cnode
            .lease_get(key)
            .map_err(map_cnode_err)?
            .ok_or_else(|| {
                DbStorageError::Ambiguous(format!("lease '{key}' missing after acquire"))
            })?;
        if rec.owner != Some(owner) {
            return Err(DbStorageError::LeaseLost(format!(
                "lease '{key}' held by {:?}",
                rec.owner
            )));
        }
        Ok(LeaseInfo {
            key: rec.key,
            owner: rec.owner,
            lease_epoch: rec.lease_epoch,
            lease_until_ms: rec.lease_until_ms,
        })
    }

    fn renew_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        let mut cnode = self.lock_cnode()?;
        let before = cnode
            .lease_get(key)
            .map_err(map_cnode_err)?
            .ok_or_else(|| DbStorageError::LeaseLost(format!("lease '{key}' missing")))?;
        if before.owner != Some(owner) || before.lease_epoch != expected_epoch {
            return Err(DbStorageError::LeaseLost(format!(
                "lease '{key}' mismatch: owner={:?} epoch={}, expected owner={owner} epoch={expected_epoch}",
                before.owner, before.lease_epoch
            )));
        }
        if before.lease_until_ms <= now_ms {
            return Err(DbStorageError::LeaseLost(format!(
                "lease '{key}' expired at {} (now {now_ms})",
                before.lease_until_ms
            )));
        }
        cnode
            .propose(&CnodeCommand::AcquireLease {
                key: key.to_string(),
                owner,
                lease_until_ms: now_ms.saturating_add(ttl_ms),
                now_ms,
            })
            .map_err(map_cnode_err)?;
        let after = cnode
            .lease_get(key)
            .map_err(map_cnode_err)?
            .ok_or_else(|| DbStorageError::LeaseLost(format!("lease '{key}' missing after renew")))?;
        if after.owner != Some(owner) || after.lease_epoch != expected_epoch {
            return Err(DbStorageError::LeaseLost(format!(
                "lease '{key}' fenced during renew: got owner={:?} epoch={}, expected owner={owner} epoch={expected_epoch}",
                after.owner, after.lease_epoch
            )));
        }
        Ok(LeaseInfo {
            key: after.key,
            owner: after.owner,
            lease_epoch: after.lease_epoch,
            lease_until_ms: after.lease_until_ms,
        })
    }

    fn release_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError> {
        let mut cnode = self.lock_cnode()?;
        cnode
            .release_lease(key.to_string(), owner, expected_epoch)
            .map_err(map_cnode_err)?;
        Ok(())
    }

    fn list_leases(&self, prefix: &str, now_ms: u64) -> Result<Vec<LeaseInfo>, DbStorageError> {
        let mut cnode = self.lock_cnode()?;
        let map = cnode.lease_list(prefix).map_err(map_cnode_err)?;
        Ok(map
            .into_values()
            .map(|rec| LeaseInfo {
                key: rec.key,
                owner: if rec.lease_until_ms > now_ms {
                    rec.owner
                } else {
                    None
                },
                lease_epoch: rec.lease_epoch,
                lease_until_ms: rec.lease_until_ms,
            })
            .collect())
    }
}
