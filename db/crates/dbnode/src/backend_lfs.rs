//! Production [`DbFsBackend`] and [`LeaseBackend`] backed directly by
//! `morze_fs_client::FsClient` and `morze_cnode_client::CnodeClient` with zero locks.

use cnode::map::CnodeCommand;
use cnode::wire::{Anchor, CODE_LEASE_HELD, CODE_TXN_FAILED};
use cnode::{KvCompare, KvOp};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_fs_client::{FsClient, FsClientError};
use morze_lfs_proto::model::{DirSettings, InodeKind};
use reactor::LaneCell;

use crate::backend::{
    CasOutcome, DbFsBackend, DbStorageError, LeaseBackend, LeaseFence, LeaseInfo,
};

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

fn split_abs_path(path: &str) -> Result<Vec<&str>, DbStorageError> {
    if !path.starts_with('/') {
        return Err(DbStorageError::InvalidArgument(format!(
            "path must start with '/': {path}"
        )));
    }
    Ok(path.split('/').filter(|p| !p.is_empty()).collect())
}

fn cnode_acquire_lease(
    cnode: &mut CnodeClient,
    key: &str,
    owner: u64,
    ttl_ms: u64,
    _now_ms: u64,
) -> Result<LeaseInfo, DbStorageError> {
    cnode
        .propose(&CnodeCommand::AcquireLease {
            key: key.to_string(),
            owner,
            lease_until_ms: 0,
            now_ms: 0,
            ttl_ms,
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

fn cnode_renew_lease(
    cnode: &mut CnodeClient,
    key: &str,
    owner: u64,
    expected_epoch: u64,
    ttl_ms: u64,
    _now_ms: u64,
) -> Result<LeaseInfo, DbStorageError> {
    cnode
        .propose(&CnodeCommand::RenewLease {
            key: key.to_string(),
            owner,
            expected_epoch,
            lease_until_ms: 0,
            now_ms: 0,
            ttl_ms,
        })
        .map_err(|err| match err {
            CnodeClientError::Rpc { code, message }
                if code == CODE_TXN_FAILED || code == CODE_LEASE_HELD =>
            {
                DbStorageError::LeaseLost(message)
            }
            other => map_cnode_err(other),
        })?;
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

fn cnode_release_lease(
    cnode: &mut CnodeClient,
    key: &str,
    owner: u64,
    expected_epoch: u64,
) -> Result<(), DbStorageError> {
    cnode
        .release_lease(key.to_string(), owner, expected_epoch)
        .map_err(map_cnode_err)?;
    Ok(())
}

/// Dedicated lock-free [`LeaseBackend`] owned exclusively by a lease heartbeat thread.
pub struct CnodeLeaseBackend {
    cnode: CnodeClient,
}

impl CnodeLeaseBackend {
    /// Connect a dedicated `CnodeClient` from `anchor` (preserving `auth_token`).
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, DbStorageError> {
        let cnode = CnodeClient::from_anchor(anchor).map_err(map_cnode_err)?;
        Ok(Self { cnode })
    }
}

impl LeaseBackend for CnodeLeaseBackend {
    fn acquire_lease(
        &mut self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        cnode_acquire_lease(&mut self.cnode, key, owner, ttl_ms, now_ms)
    }

    fn renew_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        cnode_renew_lease(&mut self.cnode, key, owner, expected_epoch, ttl_ms, now_ms)
    }

    fn release_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError> {
        cnode_release_lease(&mut self.cnode, key, owner, expected_epoch)
    }
}

struct LfsFsInner {
    fs: FsClient,
    cnode: CnodeClient,
}

/// Single-thread-affine `lfs` + `cnode` storage backend for `dbnode-bg` and CLI tools.
///
/// Holds [`FsClient`] and [`CnodeClient`] inside a [`LaneCell`] with zero locks.
/// Preserves [`Anchor::auth_token`] across both clients.
/// Lane hot-path reads and WAL appends use the lock-free `LaneLfsBridge` instead.
pub struct LfsFsBackend {
    inner: LaneCell<LfsFsInner>,
    owner_thread: std::thread::ThreadId,
}

impl LfsFsBackend {
    /// Connect to `lfs` and `cnode` using `anchor` (preserving `auth_token`).
    pub fn from_anchor(anchor: Anchor) -> Result<Self, DbStorageError> {
        let cnode = CnodeClient::from_anchor(&anchor).map_err(map_cnode_err)?;
        let fs = FsClient::from_anchor(&anchor).map_err(map_fs_err)?;
        Ok(Self {
            inner: LaneCell::new(LfsFsInner { fs, cnode }),
            owner_thread: std::thread::current().id(),
        })
    }

    #[inline]
    fn with_inner<R>(&self, f: impl FnOnce(&mut LfsFsInner) -> R) -> R {
        assert_owner_thread(self.owner_thread);
        self.inner.with_mut(f)
    }
}

#[inline]
fn assert_owner_thread(owner_thread: std::thread::ThreadId) {
    assert_eq!(
        std::thread::current().id(),
        owner_thread,
        "LfsFsBackend accessed from non-owner thread"
    );
}

impl DbFsBackend for LfsFsBackend {
    fn mkdir_p(&self, path: &str) -> Result<(), DbStorageError> {
        let parts = split_abs_path(path)?;
        if parts.is_empty() {
            return Ok(());
        }
        self.with_inner(|st| {
            let mut cur = String::new();
            for part in parts {
                cur.push('/');
                cur.push_str(part);
                match st.fs.stat(&cur) {
                    Ok(ino) => {
                        if ino.kind != InodeKind::Dir {
                            return Err(DbStorageError::Io(format!(
                                "path component is not a directory: {cur}"
                            )));
                        }
                    }
                    Err(FsClientError::NotFound(_)) => {
                        if let Err(e) = st.fs.mkdir(&cur, None) {
                            match st.fs.stat(&cur) {
                                Ok(ino) if ino.kind == InodeKind::Dir => {}
                                _ => return Err(map_fs_err(e)),
                            }
                        }
                    }
                    Err(e) => return Err(map_fs_err(e)),
                }
            }
            Ok(())
        })
    }

    fn put_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError> {
        self.with_inner(|st| {
            match st.fs.stat(path) {
                Ok(_) => {
                    let _ = st.fs.unlink_and_gc(path).map_err(map_fs_err)?;
                }
                Err(FsClientError::NotFound(_)) => {}
                Err(e) => return Err(map_fs_err(e)),
            }
            st.fs.create(path, None).map_err(map_fs_err)?;
            let _ = st.fs.write_append(path, data).map_err(map_fs_err)?;
            Ok(())
        })
    }

    fn append_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError> {
        if data.is_empty() {
            return Ok(());
        }
        self.with_inner(|st| {
            match st.fs.stat(path) {
                Ok(_) => {}
                Err(FsClientError::NotFound(_)) => {
                    if let Err(err) = st.fs.create(path, None) {
                        match st.fs.stat(path) {
                            Ok(_) => {}
                            Err(_) => return Err(map_fs_err(err)),
                        }
                    }
                }
                Err(e) => return Err(map_fs_err(e)),
            }
            let _ = st.fs.write_append(path, data).map_err(map_fs_err)?;
            Ok(())
        })
    }

    fn seal_file(&self, path: &str) -> Result<(), DbStorageError> {
        self.with_inner(|st| st.fs.seal_file(path).map_err(map_fs_err))
    }

    fn read_file(&self, path: &str) -> Result<Vec<u8>, DbStorageError> {
        self.with_inner(|st| st.fs.read_file(path).map_err(map_fs_err))
    }

    fn read_range(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>, DbStorageError> {
        self.with_inner(|st| st.fs.read_range(path, offset, len).map_err(map_fs_err))
    }

    fn readdir_names(&self, path: &str) -> Result<Vec<String>, DbStorageError> {
        self.with_inner(|st| {
            let entries = st.fs.readdir(path).map_err(map_fs_err)?;
            Ok(entries.into_iter().map(|(name, _)| name).collect())
        })
    }

    fn reflink(&self, src: &str, dst: &str) -> Result<(), DbStorageError> {
        self.with_inner(|st| {
            let _ = st.fs.reflink(src, dst, 0, None).map_err(map_fs_err)?;
            Ok(())
        })
    }

    fn unlink_and_gc(&self, path: &str) -> Result<(), DbStorageError> {
        self.with_inner(|st| {
            let _ = st.fs.unlink_and_gc(path).map_err(map_fs_err)?;
            Ok(())
        })
    }

    fn set_dir_pool(&self, path: &str, pool_id: u32) -> Result<(), DbStorageError> {
        let settings = DirSettings {
            pool_id: Some(pool_id),
            ..Default::default()
        };
        self.with_inner(|st| st.fs.set_dir_settings(path, settings).map_err(map_fs_err))
    }

    fn kv_get(&self, key: &str) -> Result<Option<Vec<u8>>, DbStorageError> {
        self.with_inner(|st| {
            let entry = st.cnode.kv_get(key).map_err(map_cnode_err)?;
            Ok(entry.map(|e| e.value))
        })
    }

    fn kv_cas(
        &self,
        key: &str,
        expected_value: Option<&[u8]>,
        new_value: &[u8],
        required_lease: Option<&LeaseFence>,
    ) -> CasOutcome {
        self.with_inner(|st| {
            let mut compares = Vec::with_capacity(2);
            let mut lease_key_opt = None;

            if let Some(fence) = required_lease {
                match st.cnode.lease_get(&fence.lease_key) {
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

            let current = match st.cnode.kv_get(key) {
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
                now_ms: 0,
            };

            match st.cnode.propose(&cmd) {
                Ok(_) => CasOutcome::Committed,
                Err(CnodeClientError::Rpc { code, .. })
                    if code == CODE_TXN_FAILED || code == CODE_LEASE_HELD =>
                {
                    CasOutcome::Rejected
                }
                Err(e) => CasOutcome::Ambiguous(e.to_string()),
            }
        })
    }

    fn acquire_lease(
        &self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        self.with_inner(|st| cnode_acquire_lease(&mut st.cnode, key, owner, ttl_ms, now_ms))
    }

    fn renew_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        self.with_inner(|st| {
            cnode_renew_lease(&mut st.cnode, key, owner, expected_epoch, ttl_ms, now_ms)
        })
    }

    fn release_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError> {
        self.with_inner(|st| cnode_release_lease(&mut st.cnode, key, owner, expected_epoch))
    }

    fn list_leases(&self, prefix: &str, _now_ms: u64) -> Result<Vec<LeaseInfo>, DbStorageError> {
        self.with_inner(|st| {
            let map = st.cnode.lease_list(prefix).map_err(map_cnode_err)?;
            Ok(map
                .into_values()
                .map(|rec| LeaseInfo {
                    key: rec.key,
                    owner: rec.owner,
                    lease_epoch: rec.lease_epoch,
                    lease_until_ms: rec.lease_until_ms,
                })
                .collect())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_thread_confinement_panics_from_other_thread() {
        let owner_thread = std::thread::current().id();
        assert_owner_thread(owner_thread);
        let handle = std::thread::spawn(move || {
            assert_owner_thread(owner_thread);
        });
        let err = handle.join().expect_err("non-owner thread must panic");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(msg.contains("LfsFsBackend accessed from non-owner thread"));
    }
}
