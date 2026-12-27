//! LFS-backed shard storage: SST store adapter, manifest CAS with ambiguous-CAS
//! safety, and zero-copy reflink split and snapshot.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest, SstMeta};
use morzedb_sql::TablePlacement;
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
    configured_pool_dirs: BTreeSet<String>,
}

/// High-level single-owner LFS shard storage coordinator for manifests, SSTs,
/// WALs, splits, and snapshots.
pub struct LfsShardStorage {
    pub(crate) tenant_id: String,
    pub(crate) backend: Arc<dyn DbFsBackend>,
    lsm_config: LsmConfig,
    pub(crate) max_wal_seg_bytes: u64,
    pub(crate) max_wal_seg_extents: u32,
    pub(crate) state: StorageState,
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
            state: StorageState::default(),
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

    fn ensure_sst_pool_dir(&mut self, shard_id: u64, pool_id: u32) -> Result<(), DbStorageError> {
        let dir = shard_sst_dir(&self.tenant_id, shard_id, pool_id);
        if self.state.configured_pool_dirs.contains(&dir) {
            return Ok(());
        }
        self.backend.mkdir_p(&dir)?;
        if pool_id != 0 {
            self.backend.set_dir_pool(&dir, pool_id)?;
        }
        self.state.configured_pool_dirs.insert(dir);
        Ok(())
    }

    /// Seed the active WAL segment sequence for `shard_id` so subsequent appends
    /// start at least at `next_seg_seq`.
    pub fn set_wal_seg_seq(&mut self, shard_id: u64, next_seg_seq: u64) -> Result<(), DbStorageError> {
        let target = next_seg_seq.max(1);
        match self.state.active_wal.get_mut(&shard_id) {
            Some(seg) => {
                if seg.seg_seq < target {
                    seg.seg_seq = target;
                    seg.extents = 0;
                    seg.bytes = 0;
                }
            }
            None => {
                self.state.active_wal.insert(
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
    pub(crate) fn alloc_file_id(
        &mut self,
        shard_id: u64,
        pool_id: u32,
        min_next_seq: u64,
    ) -> Result<SstFileId, DbStorageError> {
        let warm = self.state.next_sst_seq.contains_key(&shard_id);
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
                    let max_seq = lm
                        .iter_all_ssts()
                        .map(|m| SstFileId::from_u128(m.chunk_id_128()))
                        .filter(|fid| fid.origin_shard_id == shard_id)
                        .map(|fid| fid.sst_seq)
                        .max()
                        .unwrap_or(0);
                    lm.next_sst_id.max(max_seq.saturating_add(1)).max(1)
                }
                None => 1,
            }
        } else {
            1
        };
        let entry = self.state.next_sst_seq.entry(shard_id).or_insert(ptr_floor);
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
        let _ = LsmManifest::decode(&file.lsm_manifest_bytes)
            .map_err(|e| DbStorageError::Corrupt(e.to_string()))?;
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
        &mut self,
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

        let cur_ptr = prev_ptr;
        let orig_manifest = engine.manifest().clone();
        let mut built_ssts: Vec<(u32, SstMeta)> = Vec::new();
        let mut written_paths: Vec<String> = Vec::new();
        let mut total_bytes = 0u64;
        let mut min_seq = orig_manifest.next_sst_id.max(1);

        for &cf_id in &unique_cfs {
            while engine.frozen_memtable_count_cf(cf_id) > 0 {
                let fid = match self.alloc_file_id(shard_id, pool_id, min_seq) {
                    Ok(f) => f,
                    Err(e) => {
                        for p in &written_paths {
                            let _ = self.backend.unlink_and_gc(p);
                        }
                        engine.replace_manifest_preserve_memtables(orig_manifest);
                        return Err(e);
                    }
                };
                min_seq = fid.sst_seq.saturating_add(1);
                let Some((meta, bytes)) =
                    engine.build_l0_sst_cf(cf_id, fid.chunk_lo(), fid.chunk_hi())
                else {
                    break;
                };
                if let Err(e) = self.ensure_sst_pool_dir(shard_id, pool_id) {
                    for p in &written_paths {
                        let _ = self.backend.unlink_and_gc(p);
                    }
                    engine.replace_manifest_preserve_memtables(orig_manifest);
                    return Err(e);
                }
                let sst_path = shard_sst_path(&self.tenant_id, shard_id, fid);
                if let Err(e) = self.backend.put_file(&sst_path, &bytes) {
                    for p in &written_paths {
                        let _ = self.backend.unlink_and_gc(p);
                    }
                    engine.replace_manifest_preserve_memtables(orig_manifest);
                    return Err(e);
                }
                total_bytes = total_bytes.saturating_add(bytes.len() as u64);
                drop(bytes);
                written_paths.push(sst_path);
                engine.commit_flush_cf(cf_id, meta.clone(), orig_manifest.wal_checkpoint_lsn);
                built_ssts.push((cf_id, meta));
            }
        }

        let target_wal_seg = flushed_wal_seg.max(cur_ptr.map(|p| p.flushed_wal_seg).unwrap_or(0));
        let target_tx_seq = flushed_tx_seq.max(cur_ptr.map(|p| p.flushed_tx_seq).unwrap_or(0));

        if built_ssts.is_empty() {
            if let Some(p) = cur_ptr {
                if p.flushed_wal_seg >= target_wal_seg && p.flushed_tx_seq >= target_tx_seq {
                    let manifest_path =
                        shard_manifest_path(&self.tenant_id, shard_id, p.manifest_gen);
                    return Ok(FlushReport {
                        pointer: p,
                        manifest_path,
                        written_sst_paths: Vec::new(),
                        ssts_flushed: 0,
                        bytes_written: 0,
                    });
                }
            }
        }

        let mut next_manifest = engine.manifest().clone();
        let next_gen = cur_ptr
            .map(|p| p.manifest_gen.saturating_add(1))
            .unwrap_or(1)
            .max(orig_manifest.manifest_gen.saturating_add(1));
        next_manifest.manifest_gen = next_gen;
        next_manifest.wal_checkpoint_lsn = next_manifest.wal_checkpoint_lsn.max(target_tx_seq);

        let manifest_file = ShardManifestFile {
            manifest_gen: next_gen,
            flushed_wal_seg: target_wal_seg,
            flushed_tx_seq: target_tx_seq,
            lsm_manifest_bytes: next_manifest.encode(),
            catalog_bytes,
        };
        let manifest_bytes = match manifest_file.encode() {
            Ok(b) => b,
            Err(e) => {
                for p in &written_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                engine.replace_manifest_preserve_memtables(orig_manifest);
                return Err(e);
            }
        };
        let manifest_path = shard_manifest_path(&self.tenant_id, shard_id, next_gen);
        if let Err(e) = self.backend.put_file(&manifest_path, &manifest_bytes) {
            for p in &written_paths {
                let _ = self.backend.unlink_and_gc(p);
            }
            engine.replace_manifest_preserve_memtables(orig_manifest);
            return Err(e);
        }
        let mut new_files = written_paths.clone();
        new_files.push(manifest_path.clone());

        let new_ptr = manifest_file.to_pointer();
        if let Err(e) =
            self.commit_manifest_cas(shard_id, cur_ptr, new_ptr, &new_files, lease_fence)
        {
            engine.replace_manifest_preserve_memtables(orig_manifest);
            return Err(e);
        }

        engine.replace_manifest_preserve_memtables(next_manifest);

        Ok(FlushReport {
            pointer: new_ptr,
            manifest_path,
            written_sst_paths: written_paths,
            ssts_flushed: built_ssts.len(),
            bytes_written: total_bytes,
        })
    }

    /// Run a compaction job for `cf_id`, returning the commit report and all
    /// obsolete SST/manifest paths ready for a [`DeferredUnlinkQueue`].
    #[allow(clippy::too_many_arguments)]
    pub fn run_compaction_cf(
        &mut self,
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

        let target_pool_id = self.lsm_config.pool_id_for_level(job.target_level);
        let min_seq = engine.manifest().next_sst_id.max(1);
        let tenant_id = self.tenant_id.clone();
        let backend = Arc::clone(&self.backend);
        let mut output_sst_paths: Vec<String> = Vec::new();
        let mut bytes_rewritten = 0u64;
        let mut pool_dir_ready = false;

        let stream_res = engine.build_compaction_cf_streaming(
            cf_id,
            &job,
            |chunk_id, offset, len| {
                let fid = SstFileId::from_u128(chunk_id);
                let path = shard_sst_path(&tenant_id, shard_id, fid);
                backend.read_range(&path, offset, len as usize)
            },
            || {
                if !pool_dir_ready {
                    self.ensure_sst_pool_dir(shard_id, target_pool_id)?;
                    pool_dir_ready = true;
                }
                self.alloc_file_id(shard_id, target_pool_id, min_seq)
                    .map(|fid| fid.to_u128())
            },
            |meta, bytes| {
                let fid = SstFileId::from_u128(meta.chunk_id_128());
                let path = shard_sst_path(&tenant_id, shard_id, fid);
                backend.put_file(&path, bytes)?;
                bytes_rewritten = bytes_rewritten.saturating_add(bytes.len() as u64);
                output_sst_paths.push(path);
                Ok(())
            },
        );
        let (_new_sst_metas, obsolete_ssts, mut next_manifest) = match stream_res {
            Ok(tuple) => tuple,
            Err(err) => {
                for p in &output_sst_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(match err {
                    morze_lsm::compaction::StreamingCompactionError::Lsm(e) => {
                        DbStorageError::Io(e.to_string())
                    }
                    morze_lsm::compaction::StreamingCompactionError::Io(e) => e,
                });
            }
        };

        let next_gen = prev_ptr
            .manifest_gen
            .saturating_add(1)
            .max(next_manifest.manifest_gen);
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

        let mut obsolete_paths: Vec<String> = obsolete_ssts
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

        let files_compacted = obsolete_ssts.len();
        engine.commit_compaction_cf(cf_id, next_manifest, &obsolete_ssts);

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
        &mut self,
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
        let mut cf_overrides: BTreeMap<u32, Option<Vec<u8>>> = BTreeMap::new();
        cf_overrides.insert(crate::lane::SYS_META_CF_ID, None);
        if let Ok(catalog) = crate::lane::shard::serde_json_decode_catalog(&left_catalog_bytes) {
            for group in catalog.groups() {
                for table in group.tables.values() {
                    if let TablePlacement::ColocatedCf { cf_id } = table.placement {
                        if !table.inlined {
                            let mut prefixed = Vec::with_capacity(2 + split_key.len());
                            prefixed.extend_from_slice(&0u16.to_be_bytes());
                            prefixed.extend_from_slice(split_key);
                            cf_overrides.insert(cf_id, Some(prefixed));
                        }
                    }
                }
            }
        }
        let split = parent_manifest
            .split_manifest_with_cf_keys(split_key, &cf_overrides)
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
        &mut self,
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
