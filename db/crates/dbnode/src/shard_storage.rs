//! LFS-backed shard storage: SST store adapter, manifest CAS with ambiguous-CAS
//! safety, and zero-copy reflink split and snapshot.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest, SstMeta};
use morzedb_turso_lsm::SstChunkStore;

use crate::backend::{CasOutcome, DbFsBackend, DbStorageError, LeaseFence};
use crate::paths::{
    shard_dir, shard_manifest_path, shard_manifest_ptr_key, shard_manifests_dir, shard_sst_dir,
    shard_sst_path, shard_wal_dir, snapshot_shard_dir, snapshot_shard_manifest_path,
    snapshot_shard_sst_dir, snapshot_shard_sst_path, SstFileId,
};
use crate::shard_storage_codec::{ShardManifestFile, ShardManifestPtr};

/// [`SstChunkStore`] adapter reading and writing SSTable files on a [`DbFsBackend`].
pub struct ShardSstStore {
    tenant_id: String,
    shard_id: u64,
    backend: Arc<dyn DbFsBackend>,
}

impl ShardSstStore {
    pub fn new(tenant_id: impl Into<String>, shard_id: u64, backend: Arc<dyn DbFsBackend>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            shard_id,
            backend,
        }
    }

    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    pub fn sst_path(&self, chunk_id: u128) -> String {
        let fid = SstFileId::from_u128(chunk_id);
        shard_sst_path(&self.tenant_id, self.shard_id, fid)
    }
}

impl SstChunkStore for ShardSstStore {
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        let path = self.sst_path(chunk_id);
        self.backend
            .read_range(&path, offset, len as usize)
            .map_err(|e| e.to_string())
    }

    fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
        let fid = SstFileId::from_u128(chunk_id);
        let dir = shard_sst_dir(&self.tenant_id, self.shard_id, fid.pool_id);
        self.backend.mkdir_p(&dir).map_err(|e| e.to_string())?;
        let path = shard_sst_path(&self.tenant_id, self.shard_id, fid);
        self.backend.put_file(&path, &data).map_err(|e| e.to_string())
    }
}

/// Report returned by [`LfsShardStorage::flush_memtable_and_commit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlushReport {
    pub pointer: ShardManifestPtr,
    pub manifest_path: String,
    pub written_sst_paths: Vec<String>,
    pub ssts_flushed: usize,
    pub bytes_written: u64,
}

/// Report returned by [`LfsShardStorage::run_compaction_cf`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionReport {
    pub pointer: ShardManifestPtr,
    pub manifest_path: String,
    pub files_compacted: usize,
    pub bytes_rewritten: u64,
    pub output_sst_paths: Vec<String>,
}

/// Result of a zero-copy reflink shard split.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitReport {
    pub left_pointer: ShardManifestPtr,
    pub right_pointer: ShardManifestPtr,
    pub shared_file_ids: Vec<SstFileId>,
    pub left_sst_count: usize,
    pub right_sst_count: usize,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ActiveWalSeg {
    pub(crate) seg_seq: u64,
    pub(crate) extents: u32,
    pub(crate) bytes: u64,
}

#[derive(Default)]
pub(crate) struct StorageState {
    next_sst_seq: HashMap<u64, u64>,
    pub(crate) active_wal: HashMap<u64, ActiveWalSeg>,
    pub(crate) wal_locks: HashMap<u64, Arc<Mutex<()>>>,
    configured_pool_dirs: BTreeSet<String>,
}

/// High-level LFS shard storage coordinator for manifests, SSTs, WALs, splits,
/// and snapshots.
pub struct LfsShardStorage {
    pub(crate) tenant_id: String,
    pub(crate) backend: Arc<dyn DbFsBackend>,
    lsm_config: LsmConfig,
    pub(crate) max_wal_seg_bytes: u64,
    pub(crate) max_wal_seg_extents: u32,
    pub(crate) state: Mutex<StorageState>,
}

impl LfsShardStorage {
    pub fn new(
        tenant_id: impl Into<String>,
        backend: Arc<dyn DbFsBackend>,
        lsm_config: LsmConfig,
        max_wal_seg_bytes: u64,
        max_wal_seg_extents: u32,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            backend,
            lsm_config,
            max_wal_seg_bytes: max_wal_seg_bytes.max(1),
            max_wal_seg_extents: max_wal_seg_extents.max(1),
            state: Mutex::new(StorageState::default()),
        }
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn backend(&self) -> &Arc<dyn DbFsBackend> {
        &self.backend
    }

    /// Construct a synchronous [`SstChunkStore`] scoped to `shard_id`.
    pub fn sst_store(&self, shard_id: u64) -> ShardSstStore {
        ShardSstStore::new(self.tenant_id.clone(), shard_id, Arc::clone(&self.backend))
    }

    /// Create all base LFS directories for `shard_id` (idempotent).
    pub fn ensure_shard_dirs(&self, shard_id: u64) -> Result<(), DbStorageError> {
        self.backend.mkdir_p(&shard_dir(&self.tenant_id, shard_id))?;
        self.backend
            .mkdir_p(&shard_sst_dir(&self.tenant_id, shard_id, 0))?;
        self.backend
            .mkdir_p(&shard_wal_dir(&self.tenant_id, shard_id))?;
        self.backend
            .mkdir_p(&shard_manifests_dir(&self.tenant_id, shard_id))?;
        Ok(())
    }

    fn ensure_sst_pool_dir(&self, shard_id: u64, pool_id: u32) -> Result<(), DbStorageError> {
        let dir = shard_sst_dir(&self.tenant_id, shard_id, pool_id);
        let already = self
            .state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?
            .configured_pool_dirs
            .contains(&dir);
        if already {
            return Ok(());
        }
        self.backend.mkdir_p(&dir)?;
        if pool_id != 0 {
            self.backend.set_dir_pool(&dir, pool_id)?;
        }
        self.state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?
            .configured_pool_dirs
            .insert(dir);
        Ok(())
    }

    /// Seed the active WAL segment sequence for `shard_id` so subsequent appends
    /// start at least at `next_seg_seq`.
    pub fn set_wal_seg_seq(&self, shard_id: u64, next_seg_seq: u64) -> Result<(), DbStorageError> {
        let shard_lock = self.shard_wal_lock(shard_id)?;
        let _wal_guard = shard_lock
            .lock()
            .map_err(|_| DbStorageError::Io("shard WAL lock poisoned".to_string()))?;
        let mut st = self
            .state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
        let target = next_seg_seq.max(1);
        match st.active_wal.get_mut(&shard_id) {
            Some(seg) => {
                if seg.seg_seq < target {
                    seg.seg_seq = target;
                    seg.extents = 0;
                    seg.bytes = 0;
                }
            }
            None => {
                st.active_wal.insert(
                    shard_id,
                    ActiveWalSeg {
                        seg_seq: target,
                        extents: 0,
                        bytes: 0,
                    },
                );
            }
        }
        Ok(())
    }

    // Immutable SST filenames must be unique across restarts and crashes so we
    // never overwrite a live or ambiguously committed file with `put_file`.
    fn alloc_file_id(
        &self,
        shard_id: u64,
        pool_id: u32,
        min_next_seq: u64,
    ) -> Result<SstFileId, DbStorageError> {
        let warm = self
            .state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?
            .next_sst_seq
            .contains_key(&shard_id);
        let ptr_floor = if !warm {
            let ptr_key = shard_manifest_ptr_key(&self.tenant_id, shard_id);
            match self.backend.kv_get(&ptr_key)? {
                Some(raw) => {
                    let ptr = ShardManifestPtr::decode(&raw)?;
                    let mpath = shard_manifest_path(&self.tenant_id, shard_id, ptr.manifest_gen);
                    let mf_raw = self.backend.read_file(&mpath)?;
                    let mf = ShardManifestFile::decode(&mf_raw)?;
                    let lm = LsmManifest::decode(&mf.lsm_manifest_bytes)
                        .map_err(|e| DbStorageError::Corrupt(e.to_string()))?;
                    lm.next_sst_id.max(1)
                }
                None => 1,
            }
        } else {
            1
        };
        let mut st = self
            .state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
        let entry = st.next_sst_seq.entry(shard_id).or_insert(ptr_floor);
        let floor = min_next_seq.max(ptr_floor);
        if *entry < floor {
            *entry = floor;
        }
        let seq = *entry;
        *entry = entry.saturating_add(1);
        SstFileId::new(pool_id, shard_id, seq)
    }

    /// Load the authoritative shard manifest pointer from `cnode` and its file
    /// from LFS, returning `Ok(None)` if the shard has no committed manifest yet.
    pub fn load_manifest(
        &self,
        shard_id: u64,
    ) -> Result<Option<(ShardManifestPtr, ShardManifestFile)>, DbStorageError> {
        let ptr_key = shard_manifest_ptr_key(&self.tenant_id, shard_id);
        let Some(ptr_bytes) = self.backend.kv_get(&ptr_key)? else {
            return Ok(None);
        };
        let ptr = ShardManifestPtr::decode(&ptr_bytes)?;
        let path = shard_manifest_path(&self.tenant_id, shard_id, ptr.manifest_gen);
        let raw = self.backend.read_file(&path)?;
        let file = ShardManifestFile::decode(&raw)?;
        if file.manifest_gen != ptr.manifest_gen {
            return Err(DbStorageError::Corrupt(format!(
                "shard {shard_id} manifest generation mismatch: ptr={}, file={}",
                ptr.manifest_gen, file.manifest_gen
            )));
        }
        let lm = LsmManifest::decode(&file.lsm_manifest_bytes)
            .map_err(|e| DbStorageError::Corrupt(e.to_string()))?;
        {
            let mut st = self
                .state
                .lock()
                .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
            let entry = st.next_sst_seq.entry(shard_id).or_insert(1);
            if *entry < lm.next_sst_id {
                *entry = lm.next_sst_id;
            }
        }
        Ok(Some((ptr, file)))
    }

    fn commit_manifest_cas(
        &self,
        shard_id: u64,
        prev_ptr: Option<ShardManifestPtr>,
        new_ptr: ShardManifestPtr,
        new_files: &[String],
        lease_fence: Option<&LeaseFence>,
    ) -> Result<(), DbStorageError> {
        let ptr_key = shard_manifest_ptr_key(&self.tenant_id, shard_id);
        let expected_bytes = prev_ptr.map(|p| p.encode());
        let expected_ref = expected_bytes.as_ref().map(|b| b.as_slice());
        let new_bytes = new_ptr.encode();

        match self
            .backend
            .kv_cas(&ptr_key, expected_ref, &new_bytes, lease_fence)
        {
            CasOutcome::Committed => Ok(()),
            CasOutcome::Rejected => {
                for p in new_files {
                    let _ = self.backend.unlink_and_gc(p);
                }
                Err(DbStorageError::CasConflict(format!(
                    "shard {shard_id} manifest CAS rejected for gen {}",
                    new_ptr.manifest_gen
                )))
            }
            CasOutcome::Ambiguous(msg) => {
                // Re-read authoritative pointer before deleting any newly written file.
                match self.backend.kv_get(&ptr_key) {
                    Ok(Some(raw)) => match ShardManifestPtr::decode(&raw) {
                        Ok(cur) if cur == new_ptr => Ok(()),
                        Ok(cur) if cur.manifest_gen == new_ptr.manifest_gen => {
                            // Fail closed: same generation with mismatched fields.
                            Err(DbStorageError::Ambiguous(format!(
                                "shard {shard_id} manifest CAS ambiguous: gen {} matches but fields differ: {msg}",
                                new_ptr.manifest_gen
                            )))
                        }
                        Ok(cur) if cur.manifest_gen < new_ptr.manifest_gen => {
                            for p in new_files {
                                let _ = self.backend.unlink_and_gc(p);
                            }
                            Err(DbStorageError::Ambiguous(format!(
                                "shard {shard_id} manifest CAS did not apply for gen {} (current {}): {msg}",
                                new_ptr.manifest_gen, cur.manifest_gen
                            )))
                        }
                        Ok(cur) => {
                            // Fail closed: a concurrent writer may have committed atop new_gen
                            // and inherited our newly written SST files.
                            Err(DbStorageError::Ambiguous(format!(
                                "shard {shard_id} manifest CAS ambiguous with newer gen {} > {}: {msg}",
                                cur.manifest_gen, new_ptr.manifest_gen
                            )))
                        }
                        Err(_) => {
                            // Fail closed on corrupt pointer read.
                            Err(DbStorageError::Ambiguous(format!(
                                "shard {shard_id} manifest CAS ambiguous and pointer corrupt: {msg}"
                            )))
                        }
                    },
                    Ok(None) => {
                        for p in new_files {
                            let _ = self.backend.unlink_and_gc(p);
                        }
                        Err(DbStorageError::Ambiguous(format!(
                            "shard {shard_id} manifest CAS did not apply (pointer absent): {msg}"
                        )))
                    }
                    Err(_) => {
                        // Fail closed: cannot verify commit state, so keep new files.
                        Err(DbStorageError::Ambiguous(format!(
                            "shard {shard_id} manifest CAS ambiguous and re-read failed: {msg}"
                        )))
                    }
                }
            }
        }
    }

    /// Freeze MemTables across `cf_ids`, flush all queued frozen MemTables as
    /// L0 SSTables to LFS, and CAS-advance the authoritative shard manifest
    /// pointer. Raw SST bytes are dropped immediately after each `put_file`.
    ///
    /// If this returns `Err`, callers must reload via [`Self::load_manifest`]
    /// before retrying so in-memory state matches the durable pointer.
    #[allow(clippy::too_many_arguments)]
    pub fn flush_memtable_and_commit(
        &self,
        shard_id: u64,
        engine: &mut LsmEngine,
        cf_ids: &[u32],
        flushed_wal_seg: u64,
        flushed_tx_seq: u64,
        catalog_bytes: Vec<u8>,
        prev_ptr: Option<ShardManifestPtr>,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<FlushReport, DbStorageError> {
        self.ensure_shard_dirs(shard_id)?;
        let pool_id = self.lsm_config.pool_id_for_level(0);
        let mut unique_cfs: BTreeSet<u32> = cf_ids.iter().copied().collect();
        if unique_cfs.is_empty() {
            unique_cfs.insert(0);
        }
        for &cf_id in &unique_cfs {
            engine.freeze_memtable_cf(cf_id);
        }

        let mut cur_ptr = prev_ptr;
        let mut all_written_paths: Vec<String> = Vec::new();
        let mut total_ssts = 0usize;
        let mut total_bytes = 0u64;
        let mut last_manifest_path = String::new();
        let only_cf0 = unique_cfs.len() == 1 && unique_cfs.contains(&0);

        loop {
            let mut built_ssts: Vec<(u32, SstMeta)> = Vec::new();
            let mut round_paths: Vec<String> = Vec::new();
            let mut round_bytes = 0u64;
            let mut min_seq = engine.manifest().next_sst_id.max(1);

            for &cf_id in &unique_cfs {
                let fid = match self.alloc_file_id(shard_id, pool_id, min_seq) {
                    Ok(f) => f,
                    Err(e) => {
                        for p in &round_paths {
                            let _ = self.backend.unlink_and_gc(p);
                        }
                        return Err(e);
                    }
                };
                min_seq = fid.sst_seq.saturating_add(1);
                let Some((meta, bytes)) =
                    engine.build_l0_sst_cf(cf_id, fid.chunk_lo(), fid.chunk_hi())
                else {
                    continue;
                };
                if let Err(e) = self.ensure_sst_pool_dir(shard_id, pool_id) {
                    for p in &round_paths {
                        let _ = self.backend.unlink_and_gc(p);
                    }
                    return Err(e);
                }
                let sst_path = shard_sst_path(&self.tenant_id, shard_id, fid);
                if let Err(e) = self.backend.put_file(&sst_path, &bytes) {
                    for p in &round_paths {
                        let _ = self.backend.unlink_and_gc(p);
                    }
                    return Err(e);
                }
                round_bytes = round_bytes.saturating_add(bytes.len() as u64);
                drop(bytes);
                round_paths.push(sst_path);
                built_ssts.push((cf_id, meta));
            }

            let is_final_round = if built_ssts.is_empty() {
                true
            } else {
                only_cf0 && engine.frozen_memtable_count() <= 1
            };

            let target_wal_seg = if is_final_round {
                flushed_wal_seg
            } else {
                cur_ptr.map(|p| p.flushed_wal_seg).unwrap_or(0)
            }
            .max(cur_ptr.map(|p| p.flushed_wal_seg).unwrap_or(0));
            let target_tx_seq = if is_final_round {
                flushed_tx_seq
            } else {
                cur_ptr.map(|p| p.flushed_tx_seq).unwrap_or(0)
            }
            .max(cur_ptr.map(|p| p.flushed_tx_seq).unwrap_or(0));

            if built_ssts.is_empty() {
                if let Some(p) = cur_ptr {
                    if p.flushed_wal_seg >= target_wal_seg && p.flushed_tx_seq >= target_tx_seq {
                        break;
                    }
                }
            }

            let mut next_manifest = engine.manifest().clone();
            for (cf_id, meta) in &built_ssts {
                if meta.sst_id >= next_manifest.next_sst_id {
                    next_manifest.next_sst_id = meta.sst_id + 1;
                }
                let levels = next_manifest.cf_levels_mut(*cf_id, self.lsm_config.num_levels);
                levels[0].push(meta.clone());
                levels[0].sort_by_key(|m| m.sst_id);
            }
            let next_gen = cur_ptr
                .map(|p| p.manifest_gen.saturating_add(1))
                .unwrap_or(1)
                .max(next_manifest.manifest_gen.saturating_add(1));
            next_manifest.manifest_gen = next_gen;
            next_manifest.wal_checkpoint_lsn = next_manifest.wal_checkpoint_lsn.max(target_tx_seq);

            let manifest_file = ShardManifestFile {
                manifest_gen: next_gen,
                flushed_wal_seg: target_wal_seg,
                flushed_tx_seq: target_tx_seq,
                lsm_manifest_bytes: next_manifest.encode(),
                catalog_bytes: catalog_bytes.clone(),
            };
            let manifest_bytes = match manifest_file.encode() {
                Ok(b) => b,
                Err(e) => {
                    for p in &round_paths {
                        let _ = self.backend.unlink_and_gc(p);
                    }
                    return Err(e);
                }
            };
            let manifest_path = shard_manifest_path(&self.tenant_id, shard_id, next_gen);
            if let Err(e) = self.backend.put_file(&manifest_path, &manifest_bytes) {
                for p in &round_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e);
            }
            let mut new_files = round_paths.clone();
            new_files.push(manifest_path.clone());

            let new_ptr = manifest_file.to_pointer();
            self.commit_manifest_cas(shard_id, cur_ptr, new_ptr, &new_files, lease_fence)?;

            let round_ssts = built_ssts.len();
            for (cf_id, meta) in built_ssts {
                engine.commit_flush_cf(cf_id, meta, target_tx_seq);
            }
            engine.replace_manifest_preserve_memtables(next_manifest);

            cur_ptr = Some(new_ptr);
            last_manifest_path = manifest_path;
            total_ssts += round_ssts;
            total_bytes = total_bytes.saturating_add(round_bytes);
            all_written_paths.extend(round_paths);

            if is_final_round {
                break;
            }
        }

        let Some(final_ptr) = cur_ptr else {
            return Err(DbStorageError::Io(format!(
                "shard {shard_id} flush produced no manifest pointer"
            )));
        };
        Ok(FlushReport {
            pointer: final_ptr,
            manifest_path: last_manifest_path,
            written_sst_paths: all_written_paths,
            ssts_flushed: total_ssts,
            bytes_written: total_bytes,
        })
    }

    /// Run a compaction job for `cf_id`, returning the commit report and all
    /// obsolete SST/manifest paths ready for a [`DeferredUnlinkQueue`].
    #[allow(clippy::too_many_arguments)]
    pub fn run_compaction_cf(
        &self,
        shard_id: u64,
        engine: &mut LsmEngine,
        cf_id: u32,
        major: bool,
        catalog_bytes: Vec<u8>,
        prev_ptr: ShardManifestPtr,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<Option<(CompactionReport, Vec<String>)>, DbStorageError> {
        let Some(job) = (if major {
            engine.pick_major_compaction_cf(cf_id)
        } else {
            engine.pick_compaction_cf(cf_id)
        }) else {
            return Ok(None);
        };

        let mut input_bytes = Vec::with_capacity(job.input_ssts.len());
        for meta in &job.input_ssts {
            let fid = SstFileId::from_u128(meta.chunk_id_128());
            let path = shard_sst_path(&self.tenant_id, shard_id, fid);
            input_bytes.push(self.backend.read_file(&path)?);
        }

        let target_pool_id = self.lsm_config.pool_id_for_level(job.target_level);
        let min_seq = engine.manifest().next_sst_id.max(1);
        let mut alloc_err: Option<DbStorageError> = None;
        let mut fallback_idx = 0u128;
        let result = engine
            .build_compaction_cf_with_alloc(cf_id, &job, &input_bytes, || {
                match self.alloc_file_id(shard_id, target_pool_id, min_seq) {
                    Ok(fid) => fid.to_u128(),
                    Err(e) => {
                        if alloc_err.is_none() {
                            alloc_err = Some(e);
                        }
                        let sentinel = u128::MAX.saturating_sub(fallback_idx);
                        fallback_idx = fallback_idx.saturating_add(1);
                        sentinel
                    }
                }
            })
            .map_err(|e| DbStorageError::Io(e.to_string()))?;
        if let Some(err) = alloc_err {
            return Err(err);
        }

        let mut output_sst_paths: Vec<String> = Vec::with_capacity(result.new_ssts.len());
        let mut bytes_rewritten = 0u64;
        if !result.new_ssts.is_empty() {
            self.ensure_sst_pool_dir(shard_id, target_pool_id)?;
        }
        for (meta, bytes) in &result.new_ssts {
            let fid = SstFileId::from_u128(meta.chunk_id_128());
            let path = shard_sst_path(&self.tenant_id, shard_id, fid);
            if let Err(e) = self.backend.put_file(&path, bytes) {
                for p in &output_sst_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e);
            }
            bytes_rewritten = bytes_rewritten.saturating_add(bytes.len() as u64);
            output_sst_paths.push(path);
        }

        let next_gen = prev_ptr
            .manifest_gen
            .saturating_add(1)
            .max(result.new_manifest.manifest_gen);
        let mut next_manifest = result.new_manifest;
        next_manifest.manifest_gen = next_gen;

        let manifest_file = ShardManifestFile {
            manifest_gen: next_gen,
            flushed_wal_seg: prev_ptr.flushed_wal_seg,
            flushed_tx_seq: prev_ptr.flushed_tx_seq,
            lsm_manifest_bytes: next_manifest.encode(),
            catalog_bytes,
        };
        let manifest_bytes = match manifest_file.encode() {
            Ok(b) => b,
            Err(e) => {
                for p in &output_sst_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e);
            }
        };
        let manifest_path = shard_manifest_path(&self.tenant_id, shard_id, next_gen);
        if let Err(e) = self.backend.put_file(&manifest_path, &manifest_bytes) {
            for p in &output_sst_paths {
                let _ = self.backend.unlink_and_gc(p);
            }
            return Err(e);
        }

        let mut new_files = output_sst_paths.clone();
        new_files.push(manifest_path.clone());
        let new_ptr = manifest_file.to_pointer();
        self.commit_manifest_cas(shard_id, Some(prev_ptr), new_ptr, &new_files, lease_fence)?;

        let mut obsolete_paths: Vec<String> = result
            .obsolete_ssts
            .iter()
            .map(|m| {
                let fid = SstFileId::from_u128(m.chunk_id_128());
                shard_sst_path(&self.tenant_id, shard_id, fid)
            })
            .collect();
        obsolete_paths.push(shard_manifest_path(
            &self.tenant_id,
            shard_id,
            prev_ptr.manifest_gen,
        ));

        let files_compacted = result.obsolete_ssts.len();
        engine.commit_compaction_cf(cf_id, next_manifest, &result.obsolete_ssts);

        Ok(Some((
            CompactionReport {
                pointer: new_ptr,
                manifest_path,
                files_compacted,
                bytes_rewritten,
                output_sst_paths,
            },
            obsolete_paths,
        )))
    }

    /// Split `parent_shard_id` into `(left_shard_id, right_shard_id)` at `split_key`
    /// using zero-copy `backend.reflink` for all SSTs referenced by each child.
    #[allow(clippy::too_many_arguments)]
    pub fn split_shard_files(
        &self,
        parent_shard_id: u64,
        left_shard_id: u64,
        right_shard_id: u64,
        parent_manifest: &LsmManifest,
        split_key: &[u8],
        flushed_wal_seg: u64,
        flushed_tx_seq: u64,
        left_catalog_bytes: Vec<u8>,
        right_catalog_bytes: Vec<u8>,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<SplitReport, DbStorageError> {
        let split = parent_manifest
            .split_manifest(split_key)
            .map_err(|e| DbStorageError::InvalidArgument(e.to_string()))?;

        self.ensure_shard_dirs(left_shard_id)?;
        self.ensure_shard_dirs(right_shard_id)?;

        let mut left_created = Vec::new();
        if let Err(e) = self.reflink_manifest_ssts(
            parent_shard_id,
            left_shard_id,
            &split.left,
            &mut left_created,
        ) {
            for p in &left_created {
                let _ = self.backend.unlink_and_gc(p);
            }
            return Err(e);
        }
        let mut right_created = Vec::new();
        if let Err(e) = self.reflink_manifest_ssts(
            parent_shard_id,
            right_shard_id,
            &split.right,
            &mut right_created,
        ) {
            for p in left_created.iter().chain(right_created.iter()) {
                let _ = self.backend.unlink_and_gc(p);
            }
            return Err(e);
        }
        let left_count = left_created.len();
        let right_count = right_created.len();

        let left_file = ShardManifestFile {
            manifest_gen: split.left.manifest_gen,
            flushed_wal_seg,
            flushed_tx_seq,
            lsm_manifest_bytes: split.left.encode(),
            catalog_bytes: left_catalog_bytes,
        };
        let right_file = ShardManifestFile {
            manifest_gen: split.right.manifest_gen,
            flushed_wal_seg,
            flushed_tx_seq,
            lsm_manifest_bytes: split.right.encode(),
            catalog_bytes: right_catalog_bytes,
        };

        let left_enc = match left_file.encode() {
            Ok(b) => b,
            Err(e) => {
                for p in left_created.iter().chain(right_created.iter()) {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e);
            }
        };
        let right_enc = match right_file.encode() {
            Ok(b) => b,
            Err(e) => {
                for p in left_created.iter().chain(right_created.iter()) {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e);
            }
        };

        let left_mpath =
            shard_manifest_path(&self.tenant_id, left_shard_id, left_file.manifest_gen);
        let right_mpath =
            shard_manifest_path(&self.tenant_id, right_shard_id, right_file.manifest_gen);
        if let Err(e) = self.backend.put_file(&left_mpath, &left_enc) {
            for p in left_created.iter().chain(right_created.iter()) {
                let _ = self.backend.unlink_and_gc(p);
            }
            return Err(e);
        }
        left_created.push(left_mpath);
        if let Err(e) = self.backend.put_file(&right_mpath, &right_enc) {
            for p in left_created.iter().chain(right_created.iter()) {
                let _ = self.backend.unlink_and_gc(p);
            }
            return Err(e);
        }
        right_created.push(right_mpath);

        let left_ptr = left_file.to_pointer();
        let right_ptr = right_file.to_pointer();
        if let Err(e) =
            self.commit_manifest_cas(left_shard_id, None, left_ptr, &left_created, lease_fence)
        {
            if matches!(e, DbStorageError::CasConflict(_)) {
                for p in &right_created {
                    let _ = self.backend.unlink_and_gc(p);
                }
            }
            return Err(e);
        }
        self.commit_manifest_cas(right_shard_id, None, right_ptr, &right_created, lease_fence)?;

        self.set_wal_seg_seq(left_shard_id, flushed_wal_seg.saturating_add(1))?;
        self.set_wal_seg_seq(right_shard_id, flushed_wal_seg.saturating_add(1))?;

        let shared_file_ids = split
            .shared_ssts
            .iter()
            .map(|m| SstFileId::from_u128(m.chunk_id_128()))
            .collect();

        Ok(SplitReport {
            left_pointer: left_ptr,
            right_pointer: right_ptr,
            shared_file_ids,
            left_sst_count: left_count,
            right_sst_count: right_count,
        })
    }

    fn reflink_manifest_ssts(
        &self,
        src_shard_id: u64,
        dst_shard_id: u64,
        manifest: &LsmManifest,
        created_out: &mut Vec<String>,
    ) -> Result<(), DbStorageError> {
        let mut seen = BTreeSet::new();
        for meta in manifest.iter_all_ssts() {
            let fid = SstFileId::from_u128(meta.chunk_id_128());
            if !seen.insert(fid) {
                continue;
            }
            self.ensure_sst_pool_dir(dst_shard_id, fid.pool_id)?;
            let src = shard_sst_path(&self.tenant_id, src_shard_id, fid);
            let dst = shard_sst_path(&self.tenant_id, dst_shard_id, fid);
            self.backend.reflink(&src, &dst)?;
            created_out.push(dst);
        }
        Ok(())
    }

    /// Create a zero-copy reflink snapshot of `shard_id`'s live SSTs and current
    /// manifest under `/morzedb/<tenant>/snapshots/<snap_id>/shards/<shard_id:016x>/`.
    pub fn snapshot_shard(&self, shard_id: u64, snap_id: &str) -> Result<usize, DbStorageError> {
        let Some((ptr, file)) = self.load_manifest(shard_id)? else {
            return Err(DbStorageError::NotFound(format!(
                "shard {shard_id} has no committed manifest"
            )));
        };
        let lsm_manifest = LsmManifest::decode(&file.lsm_manifest_bytes)
            .map_err(|e| DbStorageError::Corrupt(e.to_string()))?;

        let snap_dir = snapshot_shard_dir(&self.tenant_id, snap_id, shard_id);
        self.backend.mkdir_p(&snap_dir)?;
        self.backend.mkdir_p(&format!("{snap_dir}/manifests"))?;

        let mut seen = BTreeSet::new();
        for meta in lsm_manifest.iter_all_ssts() {
            let fid = SstFileId::from_u128(meta.chunk_id_128());
            if !seen.insert(fid) {
                continue;
            }
            let sst_dir = snapshot_shard_sst_dir(&self.tenant_id, snap_id, shard_id, fid.pool_id);
            self.backend.mkdir_p(&sst_dir)?;
            let src = shard_sst_path(&self.tenant_id, shard_id, fid);
            let dst = snapshot_shard_sst_path(&self.tenant_id, snap_id, shard_id, fid);
            self.backend.reflink(&src, &dst)?;
        }

        let src_m = shard_manifest_path(&self.tenant_id, shard_id, ptr.manifest_gen);
        let dst_m = snapshot_shard_manifest_path(&self.tenant_id, snap_id, shard_id, ptr.manifest_gen);
        self.backend.reflink(&src_m, &dst_m)?;
        Ok(seen.len())
    }
}
