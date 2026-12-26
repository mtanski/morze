//! Local multi-CF tablet engine supporting interleaved sibling skip,
//! `O(K log N)` prefix skip-scan, zero-copy correlated `SPLIT AT`,
//! `O(1)` column-family drop, and SQL execution via `MorzeDbLocal`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine, SstMeta};
use morzedb_turso_lsm::memcmp::{encode_key, encoded_key_prefix_len, KeyCol, KeySpec};
use morzedb_turso_lsm::store::drive_cursor_op;
use morzedb_turso_lsm::{InMemoryChunkStore, MorzeDbLocal, SstChunkStore};
use turso_core::Value;

#[path = "tablet_sql.rs"]
mod sql;

use crate::catalog::{Catalog, ShardStrategy, TablePlacement};
use crate::ddl::{CompactShardStmt, SplitAtStmt};
use crate::udf::morze_next_prefix;
use crate::SqlError;

/// Reference counts for immutable SST chunks shared across tablet splits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SharedSstRefs {
    counts: BTreeMap<u128, u64>,
}

impl SharedSstRefs {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, chunk_id: u128) -> u64 {
        self.counts.get(&chunk_id).copied().unwrap_or(0)
    }

    pub fn len(&self) -> usize {
        self.counts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.counts.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&u128, &u64)> {
        self.counts.iter()
    }

    pub fn on_split_share(&mut self, chunk_id: u128) -> u64 {
        let entry = self.counts.entry(chunk_id).or_insert(1);
        *entry += 1;
        *entry
    }

    pub fn release(&mut self, chunk_id: u128) -> bool {
        let Some(count) = self.counts.get_mut(&chunk_id) else {
            return true;
        };
        if *count <= 1 {
            self.counts.remove(&chunk_id);
            true
        } else {
            *count -= 1;
            false
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryCell {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

#[derive(Debug)]
pub enum ExecResult {
    Ok,
    Rows(Vec<Vec<Value>>),
    DroppedChunks(Vec<u128>),
    SplitRequested(SplitAtStmt),
    CompactRequested(CompactShardStmt),
}

pub struct LocalTablet {
    config: LsmConfig,
    lsm: LsmEngine,
    store: Arc<InMemoryChunkStore>,
    catalog: Catalog,
    shared_refs: Arc<Mutex<SharedSstRefs>>,
    next_lsn: Arc<AtomicU64>,
    next_chunk_id: Arc<Mutex<u128>>,
    sql_db: Option<MorzeDbLocal>,
}

impl LocalTablet {
    pub fn new(config: LsmConfig) -> Self {
        Self {
            lsm: LsmEngine::new(config.clone()),
            config,
            store: Arc::new(InMemoryChunkStore::new()),
            catalog: Catalog::new(),
            shared_refs: Arc::new(Mutex::new(SharedSstRefs::new())),
            next_lsn: Arc::new(AtomicU64::new(1)),
            next_chunk_id: Arc::new(Mutex::new(1)),
            sql_db: None,
        }
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn catalog_mut(&mut self) -> &mut Catalog {
        &mut self.catalog
    }

    pub fn lsm(&self) -> &LsmEngine {
        &self.lsm
    }

    pub fn lsm_mut(&mut self) -> &mut LsmEngine {
        &mut self.lsm
    }

    pub fn store(&self) -> &Arc<InMemoryChunkStore> {
        &self.store
    }

    pub fn shared_refs(&self) -> SharedSstRefs {
        self.shared_refs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn shared_refcount(&self, chunk_id: u128) -> u64 {
        self.shared_refs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(chunk_id)
    }

    fn lock_shared_refs(&self) -> Result<std::sync::MutexGuard<'_, SharedSstRefs>, SqlError> {
        self.shared_refs
            .lock()
            .map_err(|_| SqlError::Lsm("shared_refs lock poisoned".to_string()))
    }

    pub fn encode_row_key(
        &self,
        group: &str,
        table: &str,
        part_cols: &[KeyCol<'_>],
        clust_cols: &[KeyCol<'_>],
    ) -> Result<Vec<u8>, SqlError> {
        let meta = self.catalog.get_table(group, table).ok_or_else(|| {
            SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
        })?;
        let mut key = self.catalog.encode_row_prefix(group, table, part_cols)?;
        if !clust_cols.is_empty() {
            let specs: Vec<KeySpec> = meta
                .clustering_cols
                .iter()
                .map(|(_, desc)| {
                    if *desc {
                        KeySpec::desc()
                    } else {
                        KeySpec::asc()
                    }
                })
                .collect();
            key.extend_from_slice(&encode_key(clust_cols, &specs));
        }
        Ok(key)
    }

    pub fn put_row(
        &mut self,
        group: &str,
        table: &str,
        part_cols: &[KeyCol<'_>],
        clust_cols: &[KeyCol<'_>],
        value: Vec<u8>,
    ) -> Result<(), SqlError> {
        let cf_id = self
            .catalog
            .get_table(group, table)
            .ok_or_else(|| {
                SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
            })?
            .cf_id;
        let key = self.encode_row_key(group, table, part_cols, clust_cols)?;
        let lsn = self.alloc_lsn();
        self.lsm.put_cf(cf_id, key, value, lsn);
        Ok(())
    }

    pub fn delete_row(
        &mut self,
        group: &str,
        table: &str,
        part_cols: &[KeyCol<'_>],
        clust_cols: &[KeyCol<'_>],
    ) -> Result<(), SqlError> {
        let cf_id = self
            .catalog
            .get_table(group, table)
            .ok_or_else(|| {
                SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
            })?
            .cf_id;
        let key = self.encode_row_key(group, table, part_cols, clust_cols)?;
        let lsn = self.alloc_lsn();
        self.lsm.delete_cf(cf_id, key, lsn);
        Ok(())
    }

    pub fn flush_cf(&mut self, cf_id: u32) -> Result<Option<SstMeta>, SqlError> {
        self.lsm.freeze_memtable_cf(cf_id);
        let chunk_id = self.alloc_chunk_id()?;
        let lo = chunk_id as u64;
        let hi = (chunk_id >> 64) as u64;
        let Some((meta, bytes)) = self.lsm.build_l0_sst_cf(cf_id, lo, hi) else {
            return Ok(None);
        };
        self.store
            .put_chunk(meta.chunk_id_128(), bytes)
            .map_err(SqlError::Lsm)?;
        let lsn = self.next_lsn.load(Ordering::Relaxed).saturating_sub(1);
        self.lsm.commit_flush_cf(cf_id, meta.clone(), lsn);
        Ok(Some(meta))
    }

    pub fn compact_cf(&mut self, cf_id: u32, rewrite_clamped: bool) -> Result<bool, SqlError> {
        let job = if rewrite_clamped {
            self.lsm.pick_clamped_rewrite_cf(cf_id)
        } else {
            self.lsm.pick_compaction_cf(cf_id)
        };
        let Some(job) = job else {
            return Ok(false);
        };
        let mut inputs: Vec<Vec<u8>> = Vec::with_capacity(job.input_ssts.len());
        for sst in &job.input_ssts {
            let cid = sst.chunk_id_128();
            let size = u32::try_from(sst.size_bytes).map_err(|_| {
                SqlError::Lsm(format!(
                    "SST {} size {} exceeds u32::MAX",
                    sst.sst_id, sst.size_bytes
                ))
            })?;
            let bytes = self
                .store
                .get_range(cid, 0, size)
                .map_err(SqlError::Lsm)?;
            inputs.push(bytes);
        }
        let mut next_id_guard = self
            .next_chunk_id
            .lock()
            .map_err(|_| SqlError::Lsm("next_chunk_id lock poisoned".to_string()))?;
        let mut alloc_err: Option<SqlError> = None;
        let mut fallback = 0u128;
        let result = self
            .lsm
            .build_compaction_cf_with_alloc(cf_id, &job, &inputs, || {
                if alloc_err.is_some() {
                    let s = u128::MAX - fallback;
                    fallback = fallback.saturating_add(1);
                    return s;
                }
                match alloc_chunk_id_locked(&mut next_id_guard) {
                    Ok(id) => id,
                    Err(err) => {
                        alloc_err = Some(err);
                        let s = u128::MAX - fallback;
                        fallback = fallback.saturating_add(1);
                        s
                    }
                }
            });
        drop(next_id_guard);
        if let Some(err) = alloc_err {
            return Err(err);
        }
        let result = result?;
        let mut stored_chunks = BTreeSet::new();
        for (meta, _) in &result.new_ssts {
            let cid = meta.chunk_id_128();
            if !stored_chunks.insert(cid) {
                return Err(SqlError::Lsm(format!(
                    "compaction produced duplicate output chunk_id {cid} for sst {}",
                    meta.sst_id
                )));
            }
        }
        for (meta, bytes) in &result.new_ssts {
            let cid = meta.chunk_id_128();
            self.store
                .put_chunk(cid, bytes.clone())
                .map_err(SqlError::Lsm)?;
        }
        self.lsm
            .commit_compaction_cf(cf_id, result.new_manifest, &result.obsolete_ssts);
        Ok(true)
    }

    pub fn flush_all(&mut self) -> Result<Vec<(u32, SstMeta)>, SqlError> {
        let mut cf_ids = self.catalog.all_cf_ids();
        if !cf_ids.contains(&0) {
            cf_ids.insert(0, 0);
        }
        let mut flushed = Vec::new();
        for cf_id in cf_ids {
            if let Some(meta) = self.flush_cf(cf_id)? {
                flushed.push((cf_id, meta));
            }
        }
        Ok(flushed)
    }

    pub fn scan_table(
        &mut self,
        group: &str,
        table: &str,
        part_cols: &[KeyCol<'_>],
    ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, usize), SqlError> {
        let meta = self
            .catalog
            .get_table(group, table)
            .ok_or_else(|| {
                SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
            })?
            .clone();
        let part_prefix = self.catalog.compute_partition_key(group, part_cols)?;
        let is_inlined = self.catalog.is_cf_inlined(group, meta.cf_id);
        let strategy = self
            .catalog
            .get_group(group)
            .map(|gm| gm.strategy)
            .unwrap_or(ShardStrategy::None);
        let hash_prefix_len = match strategy {
            ShardStrategy::Hash => 8usize,
            ShardStrategy::Range | ShardStrategy::None => 0usize,
        };
        let target_id = meta.table_id;

        let mut rows = Vec::new();
        let mut seeks = 0usize;

        let mut probe = if is_inlined && !part_prefix.is_empty() {
            let mut p = Vec::with_capacity(part_prefix.len() + 2);
            p.extend_from_slice(&part_prefix);
            p.extend_from_slice(&target_id.to_be_bytes());
            p
        } else {
            part_prefix.clone()
        };

        loop {
            seeks += 1;
            let entry =
                drive_cursor_op(&mut self.lsm, meta.cf_id, self.store.as_ref(), |c| {
                    c.seek_ge(&probe)
                })
                .map_err(SqlError::Lsm)?;
            let Some((k, v)) = entry else {
                break;
            };
            if !part_prefix.is_empty() && !k.starts_with(&part_prefix) {
                break;
            }
            if is_inlined {
                let tid_off = if !part_prefix.is_empty() {
                    part_prefix.len()
                } else {
                    if k.len() < hash_prefix_len + 2 {
                        probe = k;
                        probe.push(0x00);
                        continue;
                    }
                    let Ok(part_len) =
                        encoded_key_prefix_len(&k[hash_prefix_len..], meta.partition_cols.len())
                    else {
                        probe = k;
                        probe.push(0x00);
                        continue;
                    };
                    hash_prefix_len + part_len
                };
                if k.len() < tid_off + 2 {
                    probe = k;
                    probe.push(0x00);
                    continue;
                }
                let found_id = u16::from_be_bytes([k[tid_off], k[tid_off + 1]]);
                if found_id == target_id {
                    probe = k.clone();
                    probe.push(0x00);
                    rows.push((k, v));
                } else if found_id < target_id {
                    probe = Vec::with_capacity(tid_off + 2);
                    probe.extend_from_slice(&k[..tid_off]);
                    probe.extend_from_slice(&target_id.to_be_bytes());
                } else if !part_prefix.is_empty() {
                    break;
                } else {
                    match morze_next_prefix(&k[..tid_off]) {
                        Some(next) => probe = next,
                        None => break,
                    }
                }
            } else {
                probe = k.clone();
                probe.push(0x00);
                rows.push((k, v));
            }
        }

        Ok((rows, seeks))
    }

    pub fn scan_cf_forward(&mut self, cf_id: u32) -> Result<Vec<(Vec<u8>, Vec<u8>)>, SqlError> {
        let mut out = Vec::new();
        let mut probe: Vec<u8> = Vec::new();
        loop {
            let entry = drive_cursor_op(&mut self.lsm, cf_id, self.store.as_ref(), |c| {
                c.seek_ge(&probe)
            })
            .map_err(SqlError::Lsm)?;
            let Some((k, v)) = entry else {
                break;
            };
            probe = k.clone();
            probe.push(0x00);
            out.push((k, v));
        }
        Ok(out)
    }

    pub fn scan_cf_reverse(&mut self, cf_id: u32) -> Result<Vec<(Vec<u8>, Vec<u8>)>, SqlError> {
        let mut out = Vec::new();
        let mut entry = drive_cursor_op(&mut self.lsm, cf_id, self.store.as_ref(), |c| c.last())
            .map_err(SqlError::Lsm)?;
        while let Some((k, v)) = entry {
            let upper = k.clone();
            out.push((k, v));
            entry = drive_cursor_op(&mut self.lsm, cf_id, self.store.as_ref(), |c| {
                c.seek_lt(&upper)
            })
            .map_err(SqlError::Lsm)?;
        }
        Ok(out)
    }

    pub fn skip_scan_prefixes(
        &mut self,
        cf_id: u32,
        prefix_len: usize,
        start_key: &[u8],
        limit: usize,
    ) -> Result<(Vec<Vec<u8>>, usize), SqlError> {
        let mut results = Vec::new();
        let mut seeks = 0usize;
        if limit == 0 || prefix_len == 0 {
            return Ok((results, seeks));
        }
        let mut probe = start_key.to_vec();
        while results.len() < limit {
            seeks += 1;
            let entry = drive_cursor_op(&mut self.lsm, cf_id, self.store.as_ref(), |c| {
                c.seek_ge(&probe)
            })
            .map_err(SqlError::Lsm)?;
            let Some((k, _)) = entry else {
                break;
            };
            if k.len() < prefix_len {
                probe = k;
                probe.push(0x00);
                continue;
            }
            let prefix = k[..prefix_len].to_vec();
            results.push(prefix.clone());
            match morze_next_prefix(&prefix) {
                Some(next) => probe = next,
                None => break,
            }
        }
        Ok((results, seeks))
    }

    pub fn split_at(
        &mut self,
        split_key: &[u8],
    ) -> Result<(LocalTablet, LocalTablet, Vec<u128>), SqlError> {
        self.flush_all()?;
        let split = self.lsm.manifest().split_manifest(split_key)?;

        let mut left = LocalTablet {
            config: self.config.clone(),
            lsm: LsmEngine::open(self.config.clone(), split.left),
            store: self.store.clone(),
            catalog: self.catalog.clone(),
            shared_refs: self.shared_refs.clone(),
            next_lsn: self.next_lsn.clone(),
            next_chunk_id: self.next_chunk_id.clone(),
            sql_db: None,
        };
        let mut right = LocalTablet {
            config: self.config.clone(),
            lsm: LsmEngine::open(self.config.clone(), split.right),
            store: self.store.clone(),
            catalog: self.catalog.clone(),
            shared_refs: self.shared_refs.clone(),
            next_lsn: self.next_lsn.clone(),
            next_chunk_id: self.next_chunk_id.clone(),
            sql_db: None,
        };
        if self.sql_db.is_some() {
            left.rehydrate_sql_db()?;
            right.rehydrate_sql_db()?;
        }

        let mut shared_chunk_ids = Vec::new();
        {
            let mut refs = self.lock_shared_refs()?;
            let mut seen = BTreeSet::new();
            for meta in &split.shared_ssts {
                let cid = meta.chunk_id_128();
                if seen.insert(cid) {
                    refs.on_split_share(cid);
                    shared_chunk_ids.push(cid);
                }
            }
        }
        Ok((left, right, shared_chunk_ids))
    }

    fn delete_inlined_table_rows(
        &mut self,
        strategy: ShardStrategy,
        cf_id: u32,
        table_id: u16,
        part_col_count: usize,
    ) -> Result<(), SqlError> {
        let hash_prefix_len = match strategy {
            ShardStrategy::Hash => 8usize,
            ShardStrategy::Range | ShardStrategy::None => 0usize,
        };
        let mut probe: Vec<u8> = Vec::new();
        loop {
            let entry = drive_cursor_op(&mut self.lsm, cf_id, self.store.as_ref(), |c| {
                c.seek_ge(&probe)
            })
            .map_err(SqlError::Lsm)?;
            let Some((k, _)) = entry else {
                break;
            };
            let mut next_probe = k.clone();
            next_probe.push(0x00);
            if k.len() >= hash_prefix_len + 2 {
                if let Ok(part_len) = encoded_key_prefix_len(&k[hash_prefix_len..], part_col_count)
                {
                    let tid_off = hash_prefix_len + part_len;
                    if k.len() >= tid_off + 2
                        && u16::from_be_bytes([k[tid_off], k[tid_off + 1]]) == table_id
                    {
                        let lsn = self.alloc_lsn();
                        self.lsm.delete_cf(cf_id, k, lsn);
                    }
                }
            }
            probe = next_probe;
        }
        Ok(())
    }

    pub fn drop_table(&mut self, group: &str, table: &str) -> Result<Vec<u128>, SqlError> {
        let prev_catalog = self.catalog.clone();
        let strategy = self
            .catalog
            .get_group(group)
            .map(|gm| gm.strategy)
            .unwrap_or(ShardStrategy::None);
        let removed_meta = self.catalog.drop_table(group, table)?;
        let mut reclaimable = Vec::new();
        match removed_meta.placement {
            TablePlacement::ColocatedCf { cf_id } => {
                let shared_refs = Arc::clone(&self.shared_refs);
                let mut refs = match shared_refs.lock() {
                    Ok(guard) => guard,
                    Err(_) => {
                        self.catalog = prev_catalog;
                        return Err(SqlError::Engine("shared_refs mutex poisoned".into()));
                    }
                };
                let removed_ssts = self.lsm.drop_cf(cf_id);
                let mut seen = BTreeSet::new();
                for meta in removed_ssts {
                    let cid = meta.chunk_id_128();
                    if seen.insert(cid) && refs.release(cid) {
                        reclaimable.push(cid);
                    }
                }
            }
            TablePlacement::Inlined {
                cf_id, table_id, ..
            } => {
                if let Err(err) = self.delete_inlined_table_rows(
                    strategy,
                    cf_id,
                    table_id,
                    removed_meta.partition_cols.len(),
                ) {
                    self.catalog = prev_catalog;
                    return Err(err);
                }
            }
        }
        Ok(reclaimable)
    }

    fn alloc_lsn(&self) -> u64 {
        self.next_lsn.fetch_add(1, Ordering::Relaxed)
    }

    fn alloc_chunk_id(&self) -> Result<u128, SqlError> {
        let mut guard = self
            .next_chunk_id
            .lock()
            .map_err(|_| SqlError::Lsm("next_chunk_id lock poisoned".to_string()))?;
        alloc_chunk_id_locked(&mut guard)
    }
}

fn alloc_chunk_id_locked(guard: &mut u128) -> Result<u128, SqlError> {
    let id = *guard;
    *guard = guard
        .checked_add(1)
        .ok_or_else(|| SqlError::Lsm("chunk_id space exhausted".to_string()))?;
    Ok(id)
}
