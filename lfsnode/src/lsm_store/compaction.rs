//! MemTable flush, SSTable creation, manifest CAS, and leveled compaction
//! for [`LsmMetadataStore`].

use std::collections::BTreeSet;

use cnode::ChunkId;
use morze_lsm::{CompactionJob, SstMeta};

use crate::lsm_store::wal;
use crate::lsm_store::{cas_lsm_manifest, CompactionOutcome, LsmMetadataStore};
use crate::model::FsError;
use crate::traits::{CoordClient, ShardStore, StoreError};

impl LsmMetadataStore {
    pub fn should_flush(&self) -> bool {
        self.engine.active_memtable_len() >= self.config.memtable_flush_threshold
            || self.engine.frozen_memtable_count() > 0
    }

    pub fn flush_if_needed(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        if !self.should_flush() {
            return Ok(None);
        }
        let flushed = self.flush(store, coord, lease_epoch)?;
        if flushed.is_some() {
            self.compact_if_needed(store, coord, lease_epoch)?;
        }
        Ok(flushed)
    }

    /// Flush the memtable to L0 without running compaction.
    pub fn flush_memtable_no_compact(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        if !self.should_flush() {
            return Ok(None);
        }
        self.flush(store, coord, lease_epoch)
    }

    pub fn flush(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        self.engine.freeze_memtable();
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        let mut last_meta = None;

        while let Some(checkpoint_lsn) = self.engine.oldest_frozen_lsn() {
            let next_id = self.engine.manifest().next_sst_id;
            let chunk_id = self.chunk_id_for_sst(next_id)?;
            let prev_manifest = self.engine.manifest().clone();
            let Some((meta, bytes)) = self.engine.build_l0_sst(chunk_id) else {
                break;
            };
            store.put_chunk_protected(pool_id, u128::from(meta.chunk_id), &bytes, &prot)?;

            let mut candidate_manifest = prev_manifest.clone();
            candidate_manifest.next_sst_id = meta.sst_id + 1;
            candidate_manifest.levels[0].push(meta.clone());
            candidate_manifest.manifest_gen += 1;
            if checkpoint_lsn > candidate_manifest.wal_checkpoint_lsn {
                candidate_manifest.wal_checkpoint_lsn = checkpoint_lsn;
            }

            if let Err(err) = cas_lsm_manifest(
                coord,
                self.config.shard_id,
                lease_epoch,
                self.manifest_version,
                &candidate_manifest,
            ) {
                if wal::is_explicit_cas_rejection(&err) {
                    let _ =
                        store.delete_chunk_protected(pool_id, u128::from(meta.chunk_id), &prot);
                }
                return Err(err);
            }

            self.engine.commit_flush(meta.clone(), checkpoint_lsn);
            if let Ok(Some((_, ver))) =
                wal::load_lsm_manifest_with_version(coord, self.config.shard_id)
            {
                self.manifest_version = ver;
            } else {
                self.manifest_version = self.manifest_version.saturating_add(1);
            }
            last_meta = Some(meta);
        }

        if last_meta.is_some() {
            self.rotate_wal_after_flush(store, coord, lease_epoch)?;
        }

        Ok(last_meta)
    }

    pub fn compact_once(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<CompactionOutcome>, FsError> {
        let Some(job) = self.engine.pick_compaction() else {
            return Ok(None);
        };
        let outcome = self.run_compaction_job(&job, store, coord, lease_epoch)?;
        Ok(Some(outcome))
    }

    pub fn compact_if_needed(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Vec<CompactionOutcome>, FsError> {
        self.compact_all(store, coord, lease_epoch)
    }

    pub fn compact(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<CompactionOutcome>, FsError> {
        if let Some(outcome) = self.compact_once(store, coord, lease_epoch)? {
            return Ok(Some(outcome));
        }
        let manifest = self.engine.manifest();
        if manifest.levels.len() < 2 || manifest.levels[0].is_empty() {
            return Ok(None);
        }
        let mut inputs: Vec<SstMeta> = manifest.levels[0].clone();
        let mut min_k = inputs[0].min_key.clone();
        let mut max_k = inputs[0].max_key.clone();
        for m in inputs.iter().skip(1) {
            if m.min_key < min_k {
                min_k = m.min_key.clone();
            }
            if m.max_key > max_k {
                max_k = m.max_key.clone();
            }
        }
        for m in &manifest.levels[1] {
            if m.max_key >= min_k && m.min_key <= max_k {
                inputs.push(m.clone());
            }
        }
        let job = CompactionJob {
            source_level: 0,
            target_level: 1,
            input_ssts: inputs,
            is_bottom_level: false,
        };
        let outcome = self.run_compaction_job(&job, store, coord, lease_epoch)?;
        Ok(Some(outcome))
    }

    pub fn compact_all(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Vec<CompactionOutcome>, FsError> {
        let mut outcomes = Vec::new();
        for _ in 0..64 {
            match self.compact_once(store, coord, lease_epoch)? {
                Some(o) => outcomes.push(o),
                None => break,
            }
        }
        Ok(outcomes)
    }

    fn run_compaction_job(
        &mut self,
        job: &CompactionJob,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<CompactionOutcome, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        let prev_manifest = self.engine.manifest().clone();

        let mut loaded: Vec<Vec<u8>> = Vec::with_capacity(job.input_ssts.len());
        for meta in &job.input_ssts {
            let bytes = store.get_chunk_protected(pool_id, u128::from(meta.chunk_id), &prot)?;
            loaded.push(bytes);
        }

        let placeholder_chunk = u128::from(self.chunk_id_for_sst(prev_manifest.next_sst_id)?);
        let result = self
            .engine
            .build_compaction(job, &loaded, placeholder_chunk)
            .map_err(|e| FsError::Corrupt(format!("lsm compaction failed: {e}")))?;

        let mut final_manifest = result.new_manifest.clone();
        let mut final_new_ssts = Vec::with_capacity(result.new_ssts.len());
        let mut written_chunks = Vec::with_capacity(result.new_ssts.len());

        for (mut meta, bytes) in result.new_ssts {
            let target_chunk = self.chunk_id_for_sst(meta.sst_id)?;
            if meta.chunk_id != target_chunk {
                meta.chunk_id = target_chunk;
                if let Some(level) = final_manifest.levels.get_mut(meta.level as usize) {
                    if let Some(entry) = level.iter_mut().find(|m| m.sst_id == meta.sst_id) {
                        entry.chunk_id = target_chunk;
                    }
                }
            }
            if let Err(err) =
                store.put_chunk_protected(pool_id, u128::from(meta.chunk_id), &bytes, &prot)
            {
                for cid in &written_chunks {
                    let _ = store.delete_chunk_protected(pool_id, *cid, &prot);
                }
                return Err(err.into());
            }
            written_chunks.push(u128::from(meta.chunk_id));
            final_new_ssts.push(meta);
        }

        if let Err(err) = cas_lsm_manifest(
            coord,
            self.config.shard_id,
            lease_epoch,
            self.manifest_version,
            &final_manifest,
        ) {
            if wal::is_explicit_cas_rejection(&err) {
                for cid in &written_chunks {
                    let _ = store.delete_chunk_protected(pool_id, *cid, &prot);
                }
            }
            return Err(err);
        }

        self.engine
            .commit_compaction(final_manifest.clone(), &result.obsolete_ssts);
        if let Ok(Some((_, ver))) =
            wal::load_lsm_manifest_with_version(coord, self.config.shard_id)
        {
            self.manifest_version = ver;
        } else {
            self.manifest_version = self.manifest_version.saturating_add(1);
        }

        let live_chunks: BTreeSet<u64> = final_manifest.all_live_chunk_ids();
        let mut deleted_chunk_ids: Vec<ChunkId> = Vec::new();
        for old in &result.obsolete_ssts {
            if live_chunks.contains(&old.chunk_id) {
                continue;
            }
            let cid = u128::from(old.chunk_id);
            match store.delete_chunk_protected(pool_id, cid, &prot) {
                Ok(()) | Err(StoreError::NotFound { .. }) => {
                    deleted_chunk_ids.push(cid);
                }
                Err(_) => {}
            }
        }

        Ok(CompactionOutcome {
            source_level: job.source_level,
            target_level: job.target_level,
            new_ssts: final_new_ssts,
            obsolete_ssts: result.obsolete_ssts,
            deleted_chunk_ids,
        })
    }
}
