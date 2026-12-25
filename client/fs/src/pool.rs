//! Thread-safe connection pool and immutable sealed-file extent cache for [`FsClient`].

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use cnode::map::ProtectionSpec;
use cnode::wire::Anchor;
use lfsnode::model::{DirEntry, DirSettings, FileExtent, Inode, InodeKind};

use morze_snode_client::SnodeClientError;

use crate::{
    fs_prot_to_snode, snode_prot_to_fs, split_path, AppendHandle, AppendOpts, FsClient,
    FsClientError,
};

const EXTENT_CACHE_CAP: usize = 4096;

/// Cached immutable extent metadata for a sealed file.
#[derive(Clone, Debug)]
pub struct CachedFile {
    pub size: u64,
    pub extents: Vec<FileExtent>,
}

struct PoolState {
    idle: Vec<FsClient>,
    created: usize,
}

/// Thread-safe (`Send + Sync`) pool of [`FsClient`] instances with an immutable
/// extent cache for sealed files.
///
/// Each pooled [`FsClient`] owns its own Shinkansen `io_uring` sessions, so
/// concurrent threads execute metadata and data RPCs in parallel with no
/// hot-path serialization.
pub struct FsClientPool {
    anchor: Anchor,
    max_clients: usize,
    state: Mutex<PoolState>,
    available: Condvar,
    cache: RwLock<HashMap<String, Arc<CachedFile>>>,
}

/// RAII guard returning a borrowed [`FsClient`] to its [`FsClientPool`] on drop.
pub struct PooledFsClient<'a> {
    pool: &'a FsClientPool,
    client: Option<FsClient>,
}

impl Deref for PooledFsClient<'_> {
    type Target = FsClient;

    fn deref(&self) -> &Self::Target {
        self.client
            .as_ref()
            .expect("pooled FsClient already discarded")
    }
}

impl DerefMut for PooledFsClient<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.client
            .as_mut()
            .expect("pooled FsClient already discarded")
    }
}

impl PooledFsClient<'_> {
    /// Drop the underlying client instead of returning it to the pool (for
    /// example, after a fatal transport error).
    pub fn discard(&mut self) {
        if self.client.take().is_some() {
            let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
            state.created = state.created.saturating_sub(1);
            self.pool.available.notify_one();
        }
    }
}

impl Drop for PooledFsClient<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
            state.idle.push(client);
            self.pool.available.notify_one();
        }
    }
}

impl FsClientPool {
    /// Create a new pool that lazily opens up to `max_clients` connections
    /// (clamped to at least 1).
    pub fn from_anchor(anchor: Anchor, max_clients: usize) -> Self {
        Self {
            anchor,
            max_clients: max_clients.max(1),
            state: Mutex::new(PoolState {
                idle: Vec::new(),
                created: 0,
            }),
            available: Condvar::new(),
            cache: RwLock::new(HashMap::new()),
        }
    }

    /// Acquire an [`FsClient`] from the pool, creating one lazily if below
    /// `max_clients` or waiting until one is returned when at capacity.
    pub fn acquire(&self) -> Result<PooledFsClient<'_>, FsClientError> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(client) = state.idle.pop() {
                return Ok(PooledFsClient {
                    pool: self,
                    client: Some(client),
                });
            }
            if state.created < self.max_clients {
                state.created += 1;
                drop(state);
                match FsClient::from_anchor(&self.anchor) {
                    Ok(client) => {
                        return Ok(PooledFsClient {
                            pool: self,
                            client: Some(client),
                        });
                    }
                    Err(e) => {
                        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.created = state.created.saturating_sub(1);
                        self.available.notify_one();
                        return Err(e);
                    }
                }
            }
            state = self
                .available
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Execute `f` with a pooled [`FsClient`].
    pub fn with_client<F, R>(&self, f: F) -> Result<R, FsClientError>
    where
        F: FnOnce(&mut FsClient) -> Result<R, FsClientError>,
    {
        let mut client = self.acquire()?;
        f(&mut client)
    }

    /// Remove a single path from the extent cache.
    pub fn invalidate(&self, path: &str) {
        let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
        cache.remove(path);
    }

    /// Remove all entries from the extent cache.
    pub fn clear_cache(&self) {
        let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
        cache.clear();
    }

    /// Read a byte range `[offset, offset + len)` using the immutable extent
    /// cache when available.
    ///
    /// On a cache hit, reads go directly to `snode` via `get_range_protected`
    /// in 1 RTT with zero `lfsnode` `stat` RPCs. On a miss, `stat` is issued
    /// and the entry is cached only when all extents are `sealed`.
    pub fn read_range_cached(
        &self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        let cached = {
            let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
            cache.get(path).cloned()
        };

        let mut client = self.acquire()?;
        let file = match cached {
            Some(c) => c,
            None => {
                let ino = client.stat(path)?;
                let entry = Arc::new(CachedFile {
                    size: ino.meta.size,
                    extents: ino.extents,
                });
                if entry.extents.iter().all(|e| e.sealed) {
                    let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
                    if cache.len() >= EXTENT_CACHE_CAP && !cache.contains_key(path) {
                        if let Some(evict_key) = cache.keys().next().cloned() {
                            cache.remove(&evict_key);
                        }
                    }
                    cache.insert(path.to_string(), Arc::clone(&entry));
                }
                entry
            }
        };

        let missing_pool = {
            let map = client.snode_mut().map();
            file.extents
                .iter()
                .any(|e| e.len > 0 && !map.pools.contains_key(&e.pool_id))
        };
        if missing_pool {
            let _ = client.snode_mut().refresh_map();
        }

        match read_cached_range(&mut client, &file, offset, len) {
            Ok(bytes) => Ok(bytes),
            Err(FsClientError::Snode(ref err)) if should_refresh_map_on_read_err(err) => {
                let _ = client.snode_mut().refresh_map();
                let res = read_cached_range(&mut client, &file, offset, len);
                match res {
                    Err(FsClientError::NotFound(_))
                    | Err(FsClientError::Snode(SnodeClientError::AllReplicasFailed { .. })) => {
                        self.invalidate(path);
                        let ino = client.stat(path)?;
                        let entry = Arc::new(CachedFile {
                            size: ino.meta.size,
                            extents: ino.extents,
                        });
                        if entry.extents.iter().all(|e| e.sealed) {
                            let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
                            if cache.len() >= EXTENT_CACHE_CAP && !cache.contains_key(path) {
                                if let Some(evict_key) = cache.keys().next().cloned() {
                                    cache.remove(&evict_key);
                                }
                            }
                            cache.insert(path.to_string(), Arc::clone(&entry));
                        }
                        read_cached_range(&mut client, &entry, offset, len)
                    }
                    other => other,
                }
            }
            Err(FsClientError::NotFound(_)) => {
                self.invalidate(path);
                let ino = client.stat(path)?;
                let entry = Arc::new(CachedFile {
                    size: ino.meta.size,
                    extents: ino.extents,
                });
                if entry.extents.iter().all(|e| e.sealed) {
                    let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
                    if cache.len() >= EXTENT_CACHE_CAP && !cache.contains_key(path) {
                        if let Some(evict_key) = cache.keys().next().cloned() {
                            cache.remove(&evict_key);
                        }
                    }
                    cache.insert(path.to_string(), Arc::clone(&entry));
                }
                read_cached_range(&mut client, &entry, offset, len)
            }
            Err(err) => Err(err),
        }
    }

    /// Create or replace `path` with `data` (optionally overriding its
    /// protection spec) and invalidate its cache entry.
    pub fn put_file(
        &self,
        path: &str,
        data: &[u8],
        prot: Option<ProtectionSpec>,
    ) -> Result<u64, FsClientError> {
        self.invalidate(path);
        let res = self.with_client(|client| {
            match client.stat(path) {
                Ok(_) => {
                    let _ = client.unlink_and_gc(path)?;
                }
                Err(FsClientError::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
            let settings = prot.map(|p| DirSettings {
                default_protection: Some(snode_prot_to_fs(&p)),
                ..Default::default()
            });
            client.create(path, settings)?;
            client.write_append(path, data)
        });
        self.invalidate(path);
        res
    }

    /// Unlink `path`, GC its orphaned chunks, and invalidate its cache entry.
    pub fn unlink(&self, path: &str) -> Result<(), FsClientError> {
        self.invalidate(path);
        let res = self.with_client(|client| {
            let _ = client.unlink_and_gc(path)?;
            Ok(())
        });
        self.invalidate(path);
        res
    }

    /// Rename `src` to `dst` and invalidate both cache entries.
    pub fn rename(&self, src: &str, dst: &str) -> Result<(), FsClientError> {
        self.invalidate(src);
        self.invalidate(dst);
        let res = self.with_client(|client| client.rename(src, dst));
        self.invalidate(src);
        self.invalidate(dst);
        res
    }

    /// Create `path` and any missing parent directories.
    ///
    /// Existing directories along `path` are ignored. Returns an error if an
    /// existing component is not a directory.
    pub fn mkdir_p(&self, path: &str) -> Result<(), FsClientError> {
        let parts = split_path(path)?;
        if parts.is_empty() {
            return Ok(());
        }
        self.with_client(|client| {
            let mut cur = String::new();
            for part in parts {
                cur.push('/');
                cur.push_str(part);
                match client.stat(&cur) {
                    Ok(ino) => {
                        if ino.kind != InodeKind::Dir {
                            return Err(FsClientError::Fs(format!(
                                "path component is not a directory: {cur}"
                            )));
                        }
                    }
                    Err(FsClientError::NotFound(_)) => {
                        if let Err(e) = client.mkdir(&cur, None) {
                            match client.stat(&cur) {
                                Ok(ino) if ino.kind == InodeKind::Dir => {}
                                _ => return Err(e),
                            }
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
            Ok(())
        })
    }

    /// Fetch inode metadata for `path` using a pooled [`FsClient`].
    pub fn stat(&self, path: &str) -> Result<Inode, FsClientError> {
        self.with_client(|client| client.stat(path))
    }

    /// List directory entries under `path` using a pooled [`FsClient`].
    pub fn readdir(&self, path: &str) -> Result<Vec<(String, DirEntry)>, FsClientError> {
        self.with_client(|client| client.readdir(path))
    }

    /// Open a fast [`AppendHandle`] for `path` using a pooled [`FsClient`].
    pub fn open_append(&self, path: &str, opts: AppendOpts) -> Result<AppendHandle, FsClientError> {
        self.with_client(|client| client.open_append(path, opts))
    }

    /// Re-encode `path` to `target_protection` and invalidate its cache entry.
    pub fn reencode_file(
        &self,
        path: &str,
        target_protection: ProtectionSpec,
    ) -> Result<(), FsClientError> {
        self.invalidate(path);
        let res = self.with_client(|client| client.reencode_file(path, target_protection));
        self.invalidate(path);
        res
    }
}

fn should_refresh_map_on_read_err(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::Placement(_)
        | SnodeClientError::AllReplicasFailed { .. }
        | SnodeClientError::QuorumNotReached { .. } => true,
        SnodeClientError::Rpc { code, .. } => *code == morze_snode_client::CODE_STALE_EPOCH,
        _ => false,
    }
}

fn read_cached_range(
    client: &mut FsClient,
    file: &CachedFile,
    offset: u64,
    len: usize,
) -> Result<Vec<u8>, FsClientError> {
    if offset >= file.size || len == 0 {
        return Ok(Vec::new());
    }
    let end = offset.saturating_add(len as u64).min(file.size);
    let total = (end - offset) as usize;
    let mut out = vec![0u8; total];

    for ext in &file.extents {
        if ext.len == 0 {
            continue;
        }
        let ext_start = ext.file_offset;
        let ext_end = ext.file_offset.saturating_add(ext.len);
        if ext_end <= offset || ext_start >= end {
            continue;
        }
        let req_start = offset.max(ext_start);
        let req_end = end.min(ext_end);
        let rel_off = req_start - ext_start;
        let chunk_off = ext.chunk_offset.saturating_add(rel_off);
        let req_len = (req_end - req_start) as usize;
        let req_len_u32 = u32::try_from(req_len).map_err(|_| {
            FsClientError::Fs(format!("range read length {req_len} exceeds u32::MAX"))
        })?;
        let prot = fs_prot_to_snode(&ext.protection);
        let slice = client.snode_mut().get_range_protected(
            ext.pool_id,
            ext.chunk_id,
            chunk_off,
            req_len_u32,
            &prot,
        )?;
        if slice.len() < req_len {
            return Err(FsClientError::Fs(format!(
                "chunk {} too short at offset {chunk_off}: need {req_len}, got {}",
                ext.chunk_id,
                slice.len()
            )));
        }
        let dst_start = (req_start - offset) as usize;
        out[dst_start..dst_start + req_len].copy_from_slice(&slice[..req_len]);
    }
    Ok(out)
}
