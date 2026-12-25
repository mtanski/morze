//! Layer 2 manifest adapter backed by `lfsnode` files and `cnode` advisory locks.
//!
//! Data segments still flow directly to `snode` via [`morze_log::SnodeLogStore`]
//! with zero `lfsnode` RPCs per append or read.

use std::cell::RefCell;

use morze_log::model::{LogError, LogManifest};
use morze_log::traits::LogManifestStore;

use crate::{FsClient, FsClientError};

const DEFAULT_LOCK_TTL_MS: u64 = 30_000;

/// Control-plane [`LogManifestStore`] storing JSON manifests as files under `base_dir`
/// on `lfsnode` with epoch fencing via `FsClient::lock_file`.
pub struct LfsManifestStore {
    fs: RefCell<FsClient>,
    base_dir: String,
    owner_id: u64,
    ttl_ms: u64,
}

impl LfsManifestStore {
    pub fn new(fs: FsClient, base_dir: impl Into<String>, owner_id: u64) -> Self {
        let base_dir = base_dir.into();
        let trimmed = base_dir.trim_end_matches('/');
        let normalized = if trimmed.is_empty() {
            "/".to_owned()
        } else {
            trimmed.to_owned()
        };
        Self {
            fs: RefCell::new(fs),
            base_dir: normalized,
            owner_id,
            ttl_ms: DEFAULT_LOCK_TTL_MS,
        }
    }

    pub fn with_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.ttl_ms = ttl_ms;
        self
    }

    pub fn manifest_path(&self, log_name: &str) -> String {
        if self.base_dir == "/" {
            format!("/{log_name}.manifest")
        } else {
            format!("{}/{log_name}.manifest", self.base_dir)
        }
    }

    pub fn fs_mut(&mut self) -> &mut FsClient {
        self.fs.get_mut()
    }
}

impl LogManifestStore for LfsManifestStore {
    fn acquire_epoch(
        &mut self,
        log_name: &str,
        owner_id: u64,
        ttl_ms: u64,
        _now_ms: u64,
    ) -> Result<u64, LogError> {
        let path = self.manifest_path(log_name);
        let epoch = self
            .fs
            .borrow_mut()
            .lock_file(&path, owner_id, ttl_ms)
            .map_err(map_fs_err)?;
        self.owner_id = owner_id;
        self.ttl_ms = ttl_ms;
        Ok(epoch)
    }

    fn load_manifest(&self, log_name: &str) -> Result<Option<LogManifest>, LogError> {
        let path = self.manifest_path(log_name);
        let bytes = match self.fs.borrow_mut().read_file(&path) {
            Ok(data) => data,
            Err(ref e) if is_fs_not_found(e) => return Ok(None),
            Err(e) => return Err(map_fs_err(e)),
        };
        let manifest = morze_log::codec::decode_manifest(&bytes)
            .map_err(|e| LogError::Corrupt(format!("invalid manifest capnp at {path}: {e}")))?;
        Ok(Some(manifest))
    }

    fn cas_manifest(
        &mut self,
        expected_epoch: u64,
        manifest: &LogManifest,
    ) -> Result<(), LogError> {
        let path = self.manifest_path(&manifest.log_name);
        let tmp_path = format!("{path}.tmp");
        let payload = morze_log::codec::encode_manifest(manifest)
            .map_err(|e| LogError::Corrupt(format!("serialize manifest failed: {e}")))?;

        let mut fs = self.fs.borrow_mut();
        let actual_epoch = fs
            .lock_file(&path, self.owner_id, self.ttl_ms)
            .map_err(map_fs_err)?;
        if actual_epoch != expected_epoch {
            return Err(LogError::StaleEpoch {
                expected: expected_epoch,
                actual: actual_epoch,
            });
        }

        // Remove any leftover temp file from a previous failed attempt.
        match fs.unlink(&tmp_path) {
            Ok(_) => {}
            Err(ref e) if is_fs_not_found(e) => {}
            Err(e) => return Err(map_fs_err(e)),
        }

        fs.create(&tmp_path, None).map_err(map_fs_err)?;
        fs.write_append(&tmp_path, &payload).map_err(map_fs_err)?;
        // Register the manifest in cnode KV before rename so fsck sees every
        // live segment even if the process crashes right after rename.
        fs.put_kv(&format!("fs/logs/{}", manifest.log_name), &payload)
            .map_err(map_fs_err)?;
        fs.rename(&tmp_path, &path).map_err(map_fs_err)?;
        Ok(())
    }
}

fn is_fs_not_found(err: &FsClientError) -> bool {
    match err {
        FsClientError::NotFound(_) => true,
        FsClientError::Rpc { code, .. } => {
            *code == lfsnode::wire::CODE_NOT_FOUND
                || *code == shinkansen::rpc::dispatch::CODE_NOT_FOUND
        }
        _ => false,
    }
}

fn map_fs_err(err: FsClientError) -> LogError {
    LogError::Io(err.to_string())
}
