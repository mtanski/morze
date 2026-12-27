//! Abstract LFS + `cnode` KV/lease storage backend traits and error types.

use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

/// Current Unix wall-clock timestamp in milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Typed storage errors returned by [`DbFsBackend`] and higher-level modules.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DbStorageError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("already exists: {0}")]
    AlreadyExists(String),
    #[error("CAS conflict: {0}")]
    CasConflict(String),
    #[error("lease lost or fenced: {0}")]
    LeaseLost(String),
    #[error("ambiguous outcome: {0}")]
    Ambiguous(String),
    #[error("corrupt data: {0}")]
    Corrupt(String),
    #[error("io error: {0}")]
    Io(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

/// Outcome of an atomic `cnode` KV compare-and-swap operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasOutcome {
    /// The CAS definitively committed.
    Committed,
    /// The CAS was definitively rejected (compare mismatch or lease fence failed).
    Rejected,
    /// Transport/timeout failure: the CAS may or may not have committed on `cnode`.
    Ambiguous(String),
}

/// Lease snapshot returned by `cnode` lease operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseInfo {
    pub key: String,
    pub owner: Option<u64>,
    pub lease_epoch: u64,
    pub lease_until_ms: u64,
}

/// Fencing precondition requiring an active lease held by `expected_owner` at `expected_epoch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseFence {
    pub lease_key: String,
    pub expected_owner: u64,
    pub expected_epoch: u64,
}

/// Control-plane and background-worker filesystem + `cnode` backend.
pub trait DbFsBackend: Send + Sync {
    /// Create `path` and any missing parent directories (idempotent).
    fn mkdir_p(&self, path: &str) -> Result<(), DbStorageError>;

    /// Create or replace `path` with `data`.
    fn put_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError>;

    /// Append `data` to `path` as a durable sealed extent, creating `path` if absent.
    fn append_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError>;

    /// Seal `path` so no further appends can succeed.
    fn seal_file(&self, path: &str) -> Result<(), DbStorageError>;

    /// Read the complete contents of `path`.
    fn read_file(&self, path: &str) -> Result<Vec<u8>, DbStorageError>;

    /// Read `[offset, offset + len)` from `path`.
    fn read_range(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>, DbStorageError>;

    /// Return entry names inside directory `path` (empty if directory exists and is empty).
    fn readdir_names(&self, path: &str) -> Result<Vec<String>, DbStorageError>;

    /// Create a zero-copy copy-on-write reflink at `dst` sharing extents with `src`.
    fn reflink(&self, src: &str, dst: &str) -> Result<(), DbStorageError>;

    /// Unlink `path` and garbage-collect any unshared data extents.
    fn unlink_and_gc(&self, path: &str) -> Result<(), DbStorageError>;

    /// Configure the default storage `pool_id` on directory `path`.
    fn set_dir_pool(&self, path: &str, pool_id: u32) -> Result<(), DbStorageError>;

    /// Fetch the raw value stored at `cnode` KV `key`.
    fn kv_get(&self, key: &str) -> Result<Option<Vec<u8>>, DbStorageError>;

    /// Atomically compare `key` against `expected_value` (`None` means must not exist),
    /// optionally fenced by `required_lease`, and store `new_value`.
    fn kv_cas(
        &self,
        key: &str,
        expected_value: Option<&[u8]>,
        new_value: &[u8],
        required_lease: Option<&LeaseFence>,
    ) -> CasOutcome;

    /// Acquire (or renew if already owned by `owner`) a lease on `key`.
    fn acquire_lease(
        &self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError>;

    /// Renew an active lease verifying `owner` and `expected_epoch`.
    fn renew_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError>;

    /// Release a lease if held by `owner` at `expected_epoch`.
    fn release_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError>;

    /// List all leases matching `prefix` with active status evaluated at `now_ms`.
    fn list_leases(&self, prefix: &str, now_ms: u64) -> Result<Vec<LeaseInfo>, DbStorageError>;
}

/// Exclusive, lock-free lease backend moved into a dedicated heartbeat thread.
pub trait LeaseBackend: Send + 'static {
    /// Acquire (or renew if already owned by `owner`) a lease on `key`.
    fn acquire_lease(
        &mut self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError>;

    /// Renew an active lease verifying `owner` and `expected_epoch`.
    fn renew_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError>;

    /// Release a lease if held by `owner` at `expected_epoch`.
    fn release_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError>;
}

impl LeaseBackend for std::sync::Arc<dyn DbFsBackend> {
    fn acquire_lease(
        &mut self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        (**self).acquire_lease(key, owner, ttl_ms, now_ms)
    }

    fn renew_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        (**self).renew_lease(key, owner, expected_epoch, ttl_ms, now_ms)
    }

    fn release_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError> {
        (**self).release_lease(key, owner, expected_epoch)
    }
}

impl<T: DbFsBackend + 'static> LeaseBackend for std::sync::Arc<T> {
    fn acquire_lease(
        &mut self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        (**self).acquire_lease(key, owner, ttl_ms, now_ms)
    }

    fn renew_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        (**self).renew_lease(key, owner, expected_epoch, ttl_ms, now_ms)
    }

    fn release_lease(
        &mut self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError> {
        (**self).release_lease(key, owner, expected_epoch)
    }
}
