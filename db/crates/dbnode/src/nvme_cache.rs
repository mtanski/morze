//! Off-lane Tier-2 local NVMe ephemeral read cache for SST/chunk payloads.
//!
//! # Hot-path discipline
//! This cache performs synchronous `std::fs` I/O and uses a `std::sync::Mutex`
//! for its in-memory LRU index. It MUST only be called from off-lane worker
//! threads (e.g. `bg_worker` compaction, outbox draining, and manifest reads)
//! and never from attached lane reactor threads.
//!
//! # Durability
//! Writes intentionally skip `fsync`/`sync_all` because this is an ephemeral
//! read cache: every entry carries a CRC32 checksum over header + payload, so
//! torn writes or bit flips are detected on read, deleted, and transparently
//! refetched from the backing `ClusterMetaStore` (`snode`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::cluster::ClusterMetaStore;

/// File magic for Tier-2 NVMe cache entries.
pub const NVME_CACHE_MAGIC: [u8; 4] = *b"MZNC";
/// On-disk entry format version.
pub const NVME_CACHE_VERSION: u8 = 1;
/// Header size in bytes:
/// magic (4) + version (1) + reserved (3) + chunk_id (16) + payload_len (8) + crc32 (4).
pub const NVME_CACHE_HEADER_LEN: usize = 36;
/// File extension for committed cache entries.
const ENTRY_EXT: &str = "mznc";
/// File extension for in-flight temporary files.
const TMP_EXT: &str = "tmp";

/// Snapshot of [`NvmeReadCache`] atomic counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NvmeCacheMetricsSnapshot {
    pub hits: u64,
    pub misses: u64,
    pub corrupt_evictions: u64,
    pub bytes_used: u64,
    pub write_errors: u64,
    pub entries: u64,
}

#[derive(Debug, Clone, Copy)]
struct CacheEntry {
    file_bytes: u64,
    last_access_seq: u64,
    generation: u64,
}

#[derive(Default)]
struct CacheIndex {
    entries: BTreeMap<u128, CacheEntry>,
    lru_order: BTreeSet<(u64, u128)>,
    used_bytes: u64,
    access_seq: u64,
    next_gen: u64,
}

impl CacheIndex {
    fn next_seq(&mut self) -> u64 {
        self.access_seq = self.access_seq.wrapping_add(1);
        self.access_seq
    }

    fn next_generation(&mut self) -> u64 {
        self.next_gen = self.next_gen.wrapping_add(1);
        if self.next_gen == 0 {
            self.next_gen = 1;
        }
        self.next_gen
    }

    fn insert_or_update(&mut self, chunk_id: u128, file_bytes: u64) -> u64 {
        let seq = self.next_seq();
        let generation = self.next_generation();
        if let Some(prev) = self.entries.remove(&chunk_id) {
            self.lru_order.remove(&(prev.last_access_seq, chunk_id));
            self.used_bytes = self.used_bytes.saturating_sub(prev.file_bytes);
        }
        self.entries.insert(
            chunk_id,
            CacheEntry {
                file_bytes,
                last_access_seq: seq,
                generation,
            },
        );
        self.lru_order.insert((seq, chunk_id));
        self.used_bytes = self.used_bytes.saturating_add(file_bytes);
        self.used_bytes
    }

    fn touch(&mut self, chunk_id: u128) {
        let Some(entry) = self.entries.get_mut(&chunk_id) else {
            return;
        };
        let old_seq = entry.last_access_seq;
        let new_seq = self.access_seq.wrapping_add(1);
        self.access_seq = new_seq;
        self.lru_order.remove(&(old_seq, chunk_id));
        entry.last_access_seq = new_seq;
        self.lru_order.insert((new_seq, chunk_id));
    }

    fn remove(&mut self, chunk_id: u128) -> Option<u64> {
        let prev = self.entries.remove(&chunk_id)?;
        self.lru_order.remove(&(prev.last_access_seq, chunk_id));
        self.used_bytes = self.used_bytes.saturating_sub(prev.file_bytes);
        Some(prev.file_bytes)
    }

    fn pop_lru(&mut self) -> Option<(u128, u64)> {
        let &(seq, chunk_id) = self.lru_order.iter().next()?;
        self.lru_order.remove(&(seq, chunk_id));
        let entry = self.entries.remove(&chunk_id)?;
        self.used_bytes = self.used_bytes.saturating_sub(entry.file_bytes);
        Some((chunk_id, entry.file_bytes))
    }
}

/// Off-lane local NVMe ephemeral read cache storing CRC32-protected SST/chunk payloads.
pub struct NvmeReadCache {
    dir: PathBuf,
    max_bytes: u64,
    index: Mutex<CacheIndex>,
    tmp_seq: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    corrupt_evictions: AtomicU64,
    bytes_used: AtomicU64,
    write_errors: AtomicU64,
    invalidation_gen: AtomicU64,
}

impl std::fmt::Debug for NvmeReadCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NvmeReadCache")
            .field("dir", &self.dir)
            .field("max_bytes", &self.max_bytes)
            .field("bytes_used", &self.bytes_used.load(Ordering::Relaxed))
            .finish()
    }
}

fn entry_path(dir: &Path, chunk_id: u128) -> PathBuf {
    dir.join(format!("{chunk_id:032x}.{ENTRY_EXT}"))
}

fn parse_entry_chunk_id(path: &Path) -> Option<u128> {
    if path.extension().and_then(|s| s.to_str()) != Some(ENTRY_EXT) {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    if stem.len() != 32 {
        return None;
    }
    u128::from_str_radix(stem, 16).ok()
}

fn compute_crc32(header_prefix: &[u8; 32], payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(header_prefix);
    hasher.update(payload);
    hasher.finalize()
}

fn encode_header(chunk_id: u128, payload: &[u8]) -> [u8; NVME_CACHE_HEADER_LEN] {
    let mut header = [0u8; NVME_CACHE_HEADER_LEN];
    header[0..4].copy_from_slice(&NVME_CACHE_MAGIC);
    header[4] = NVME_CACHE_VERSION;
    // header[5..8] reserved = 0
    header[8..24].copy_from_slice(&chunk_id.to_le_bytes());
    header[24..32].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    let mut prefix = [0u8; 32];
    prefix.copy_from_slice(&header[0..32]);
    let crc = compute_crc32(&prefix, payload);
    header[32..36].copy_from_slice(&crc.to_le_bytes());
    header
}

fn validate_header(
    header: &[u8; NVME_CACHE_HEADER_LEN],
    expected_chunk_id: u128,
    max_bytes: u64,
) -> Option<(u64, u32)> {
    if header[0..4] != NVME_CACHE_MAGIC {
        return None;
    }
    if header[4] != NVME_CACHE_VERSION {
        return None;
    }
    if header[5..8] != [0, 0, 0] {
        return None;
    }
    let mut id_bytes = [0u8; 16];
    id_bytes.copy_from_slice(&header[8..24]);
    let chunk_id = u128::from_le_bytes(id_bytes);
    if chunk_id != expected_chunk_id {
        return None;
    }
    let mut len_bytes = [0u8; 8];
    len_bytes.copy_from_slice(&header[24..32]);
    let payload_len = u64::from_le_bytes(len_bytes);
    let total_bytes = (NVME_CACHE_HEADER_LEN as u64).checked_add(payload_len)?;
    if total_bytes > max_bytes {
        return None;
    }
    let mut crc_bytes = [0u8; 4];
    crc_bytes.copy_from_slice(&header[32..36]);
    let expected_crc = u32::from_le_bytes(crc_bytes);
    Some((payload_len, expected_crc))
}

fn read_and_verify_file(
    path: &Path,
    expected_chunk_id: u128,
    max_bytes: u64,
) -> Result<Vec<u8>, ReadVerifyErr> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(ReadVerifyErr::NotFound),
        Err(_) => return Err(ReadVerifyErr::IoError),
    };
    let meta = file.metadata().map_err(|_| ReadVerifyErr::IoError)?;
    let file_len = meta.len();
    if file_len < NVME_CACHE_HEADER_LEN as u64 || file_len > max_bytes {
        return Err(ReadVerifyErr::Corrupt);
    }

    let mut header = [0u8; NVME_CACHE_HEADER_LEN];
    file.read_exact(&mut header)
        .map_err(|_| ReadVerifyErr::Corrupt)?;
    let Some((payload_len, expected_crc)) = validate_header(&header, expected_chunk_id, max_bytes)
    else {
        return Err(ReadVerifyErr::Corrupt);
    };
    let expected_total = (NVME_CACHE_HEADER_LEN as u64).saturating_add(payload_len);
    if file_len != expected_total {
        return Err(ReadVerifyErr::Corrupt);
    }
    let alloc_len = usize::try_from(payload_len).map_err(|_| ReadVerifyErr::Corrupt)?;
    let mut payload = vec![0u8; alloc_len];
    if alloc_len > 0 {
        file.read_exact(&mut payload)
            .map_err(|_| ReadVerifyErr::Corrupt)?;
    }

    let mut prefix = [0u8; 32];
    prefix.copy_from_slice(&header[0..32]);
    let actual_crc = compute_crc32(&prefix, &payload);
    if actual_crc != expected_crc {
        return Err(ReadVerifyErr::Corrupt);
    }
    Ok(payload)
}

enum ReadVerifyErr {
    NotFound,
    Corrupt,
    IoError,
}

impl NvmeReadCache {
    /// Open or create an [`NvmeReadCache`] directory, rebuilding the in-memory
    /// index from valid `.mznc` entries and deleting corrupt/temp leftovers.
    pub fn open(dir: impl AsRef<Path>, max_bytes: u64) -> io::Result<Self> {
        if max_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "nvme_cache max_bytes must be > 0",
            ));
        }
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let cache = Self {
            dir,
            max_bytes,
            index: Mutex::new(CacheIndex::default()),
            tmp_seq: AtomicU64::new(1),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            corrupt_evictions: AtomicU64::new(0),
            bytes_used: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
            invalidation_gen: AtomicU64::new(0),
        };
        cache.rebuild_from_disk()?;
        Ok(cache)
    }

    fn rebuild_from_disk(&self) -> io::Result<()> {
        let mut idx = self.index.lock().expect("nvme cache index poisoned");
        let mut entries_to_evict = Vec::new();
        for dir_entry in fs::read_dir(&self.dir)? {
            let Ok(entry) = dir_entry else {
                continue;
            };
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            if path.extension().and_then(|s| s.to_str()) == Some(TMP_EXT) {
                let _ = fs::remove_file(&path);
                continue;
            }
            let Some(chunk_id) = parse_entry_chunk_id(&path) else {
                let _ = fs::remove_file(&path);
                continue;
            };
            match read_and_verify_file(&path, chunk_id, self.max_bytes) {
                Ok(payload) => {
                    let file_bytes = (NVME_CACHE_HEADER_LEN as u64)
                        .saturating_add(payload.len() as u64);
                    idx.insert_or_update(chunk_id, file_bytes);
                }
                Err(_) => {
                    let _ = fs::remove_file(&path);
                    self.corrupt_evictions.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        while idx.used_bytes > self.max_bytes {
            let Some((evict_id, _)) = idx.pop_lru() else {
                break;
            };
            entries_to_evict.push(evict_id);
        }
        let used = idx.used_bytes;
        drop(idx);
        for evict_id in entries_to_evict {
            let _ = fs::remove_file(entry_path(&self.dir, evict_id));
        }
        self.bytes_used.store(used, Ordering::Relaxed);
        Ok(())
    }

    /// Cache directory path.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Configured maximum cache capacity in bytes.
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    /// Snapshot current cache counters.
    pub fn metrics(&self) -> NvmeCacheMetricsSnapshot {
        let entries = self
            .index
            .lock()
            .expect("nvme cache index poisoned")
            .entries
            .len() as u64;
        NvmeCacheMetricsSnapshot {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            corrupt_evictions: self.corrupt_evictions.load(Ordering::Relaxed),
            bytes_used: self.bytes_used.load(Ordering::Relaxed),
            write_errors: self.write_errors.load(Ordering::Relaxed),
            entries,
        }
    }

    /// Read a full cached chunk payload.
    ///
    /// Silently falls back (returns `Ok(None)`) on cache miss, I/O error, or
    /// CRC32/header corruption. Corrupt files are deleted from disk and
    /// `corrupt_evictions` is incremented.
    pub fn get(&self, chunk_id: u128) -> io::Result<Option<Vec<u8>>> {
        let expected_gen = self
            .index
            .lock()
            .expect("nvme cache index poisoned")
            .entries
            .get(&chunk_id)
            .map(|e| e.generation);
        let Some(expected_gen) = expected_gen else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };

        let path = entry_path(&self.dir, chunk_id);
        match read_and_verify_file(&path, chunk_id, self.max_bytes) {
            Ok(payload) => {
                let mut idx = self.index.lock().expect("nvme cache index poisoned");
                idx.touch(chunk_id);
                self.hits.fetch_add(1, Ordering::Relaxed);
                Ok(Some(payload))
            }
            Err(ReadVerifyErr::NotFound) => {
                let mut idx = self.index.lock().expect("nvme cache index poisoned");
                if idx
                    .entries
                    .get(&chunk_id)
                    .is_some_and(|e| e.generation == expected_gen)
                {
                    idx.remove(chunk_id);
                    let used = idx.used_bytes;
                    drop(idx);
                    self.bytes_used.store(used, Ordering::Relaxed);
                }
                self.misses.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }
            Err(ReadVerifyErr::Corrupt) => {
                let mut idx = self.index.lock().expect("nvme cache index poisoned");
                if idx
                    .entries
                    .get(&chunk_id)
                    .is_some_and(|e| e.generation == expected_gen)
                {
                    let _ = fs::remove_file(&path);
                    idx.remove(chunk_id);
                    let used = idx.used_bytes;
                    drop(idx);
                    self.bytes_used.store(used, Ordering::Relaxed);
                    self.corrupt_evictions.fetch_add(1, Ordering::Relaxed);
                }
                self.misses.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }
            Err(ReadVerifyErr::IoError) => {
                let mut idx = self.index.lock().expect("nvme cache index poisoned");
                if idx
                    .entries
                    .get(&chunk_id)
                    .is_some_and(|e| e.generation == expected_gen)
                {
                    let _ = fs::remove_file(&path);
                    idx.remove(chunk_id);
                    let used = idx.used_bytes;
                    drop(idx);
                    self.bytes_used.store(used, Ordering::Relaxed);
                }
                self.misses.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }
        }
    }

    /// Read a byte slice `[offset..offset+len]` from a cached full chunk.
    pub fn get_range(
        &self,
        chunk_id: u128,
        offset: u64,
        len: usize,
    ) -> io::Result<Option<Vec<u8>>> {
        let Some(full) = self.get(chunk_id)? else {
            return Ok(None);
        };
        let Some(start) = usize::try_from(offset).ok() else {
            return Ok(None);
        };
        let Some(end) = start.checked_add(len) else {
            return Ok(None);
        };
        if end > full.len() {
            return Ok(None);
        }
        Ok(Some(full[start..end].to_vec()))
    }

    /// Store a chunk payload in the cache using temp-file + atomic rename.
    ///
    /// Returns `Ok(false)` when the entry exceeds `max_bytes`.
    /// Deliberately skips `fsync`/`sync_all`: CRC32 validates entries on read
    /// and torn writes silently fall back to the backing store.
    pub fn put(&self, chunk_id: u128, payload: &[u8]) -> io::Result<bool> {
        let Some(file_bytes) = (NVME_CACHE_HEADER_LEN as u64).checked_add(payload.len() as u64)
        else {
            return Ok(false);
        };
        if file_bytes > self.max_bytes {
            return Ok(false);
        }

        let header = encode_header(chunk_id, payload);
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_path = self.dir.join(format!("{chunk_id:032x}.{seq}.{TMP_EXT}"));
        let final_path = entry_path(&self.dir, chunk_id);

        let write_res = (|| -> io::Result<()> {
            let mut f = File::create(&tmp_path)?;
            f.write_all(&header)?;
            if !payload.is_empty() {
                f.write_all(payload)?;
            }
            f.flush()?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = fs::remove_file(&tmp_path);
            self.write_errors.fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }

        // Hold the index mutex across eviction, atomic rename, and index insert so
        // concurrent puts/gets/removes cannot observe a torn eviction or unlink a fresh entry.
        let mut idx = self.index.lock().expect("nvme cache index poisoned");
        while {
            let existing = idx.entries.get(&chunk_id).map_or(0, |e| e.file_bytes);
            idx.used_bytes
                .saturating_sub(existing)
                .saturating_add(file_bytes)
                > self.max_bytes
        } {
            let Some((evict_id, _)) = idx.pop_lru() else {
                break;
            };
            if evict_id != chunk_id {
                let _ = fs::remove_file(entry_path(&self.dir, evict_id));
            }
        }

        if let Err(e) = fs::rename(&tmp_path, &final_path) {
            let _ = fs::remove_file(&tmp_path);
            self.bytes_used.store(idx.used_bytes, Ordering::Relaxed);
            self.write_errors.fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }

        let used = idx.insert_or_update(chunk_id, file_bytes);
        self.bytes_used.store(used, Ordering::Relaxed);
        Ok(true)
    }

    /// Remove an entry from the cache index and disk if present.
    pub fn remove(&self, chunk_id: u128) {
        self.invalidation_gen.fetch_add(1, Ordering::Release);
        let mut idx = self.index.lock().expect("nvme cache index poisoned");
        let had = idx.remove(chunk_id).is_some();
        let used = idx.used_bytes;
        if had {
            let _ = fs::remove_file(entry_path(&self.dir, chunk_id));
        }
        self.bytes_used.store(used, Ordering::Relaxed);
    }

    /// Monotonic counter incremented on cache invalidations (`remove`, `append_chunk`,
    /// `delete_chunk`) so concurrent read-fills do not repopulate stale data.
    pub fn invalidation_gen(&self) -> u64 {
        self.invalidation_gen.load(Ordering::Acquire)
    }

    fn bump_invalidation_gen(&self) {
        self.invalidation_gen.fetch_add(1, Ordering::Release);
    }
}

/// Off-lane [`ClusterMetaStore`] wrapper that caches immutable SST/chunk reads
/// in an [`NvmeReadCache`].
pub struct NvmeCachingClusterStore {
    inner: Arc<dyn ClusterMetaStore>,
    cache: Arc<NvmeReadCache>,
}

impl NvmeCachingClusterStore {
    pub fn new(inner: Arc<dyn ClusterMetaStore>, cache: Arc<NvmeReadCache>) -> Self {
        Self { inner, cache }
    }

    pub fn cache(&self) -> &Arc<NvmeReadCache> {
        &self.cache
    }

    pub fn inner(&self) -> &Arc<dyn ClusterMetaStore> {
        &self.inner
    }
}

impl ClusterMetaStore for NvmeCachingClusterStore {
    fn acquire_or_renew_lease(
        &self,
        node_id: u64,
        addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        self.inner
            .acquire_or_renew_lease(node_id, addr, ttl_ms, now_ms)
    }

    fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
        self.inner.release_lease(node_id, epoch)
    }

    fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        self.inner.get_lease(node_id, now_ms)
    }

    fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
        self.inner.list_leases(now_ms)
    }

    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
        self.inner.get_root_meta_pointer()
    }

    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String> {
        self.inner.cas_root_meta_pointer(expected, new_val)
    }

    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
        match self.inner.put_chunk(chunk_id, bytes.clone()) {
            Ok(()) => {
                self.cache.bump_invalidation_gen();
                let _ = self.cache.put(chunk_id, &bytes);
                Ok(())
            }
            Err(e) => {
                self.cache.remove(chunk_id);
                Err(e)
            }
        }
    }

    fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
        self.cache.bump_invalidation_gen();
        self.cache.remove(chunk_id);
        self.inner.append_chunk(chunk_id, offset, bytes)
    }

    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        if let Ok(Some(hit)) = self.cache.get(chunk_id) {
            return Ok(Some(hit));
        }
        let gen_before = self.cache.invalidation_gen();
        let res = self.inner.get_chunk(chunk_id)?;
        if let Some(ref bytes) = res {
            if self.cache.invalidation_gen() == gen_before {
                let _ = self.cache.put(chunk_id, bytes);
            }
        }
        Ok(res)
    }

    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        if let Ok(Some(hit)) = self.cache.get_range(chunk_id, offset, len as usize) {
            return Ok(hit);
        }
        self.inner.get_range(chunk_id, offset, len)
    }

    fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
        self.inner.seal_chunk(chunk_id, epoch)
    }

    fn seal_chunk_opt(&self, chunk_id: u128, epoch: u64) -> Result<Option<u64>, String> {
        self.inner.seal_chunk_opt(chunk_id, epoch)
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        self.cache.bump_invalidation_gen();
        self.cache.remove(chunk_id);
        self.inner.delete_chunk(chunk_id)
    }

    fn acquire_or_renew_shard0_lease(
        &self,
        owner_node_id: u64,
        owner_addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        self.inner
            .acquire_or_renew_shard0_lease(owner_node_id, owner_addr, ttl_ms, now_ms)
    }

    fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
        self.inner.release_shard0_lease(epoch)
    }

    fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        self.inner.get_shard0_lease(now_ms)
    }

    fn next_cluster_epoch(&self) -> Result<u64, String> {
        self.inner.next_cluster_epoch()
    }
}
