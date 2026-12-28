//! Local multi-CF tablet engine supporting interleaved sibling skip,
//! `O(K log N)` prefix skip-scan, zero-copy correlated `SPLIT AT`,
//! `O(1)` column-family drop, and SQL execution via `MorzeDbLocal`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine, SstMeta};
use morzedb_turso_lsm::memcmp::{encode_key, encoded_key_prefix_len, KeyCol, KeySpec};
use morzedb_turso_lsm::store::drive_cursor_op;
use morzedb_turso_lsm::{InMemoryChunkStore, MorzeDbLocal, SstChunkStore};
use turso_core::Value;

use crate::catalog::{Catalog, ShardStrategy, TablePlacement};
use crate::ddl::{parse_statements, CompactShardStmt, MorzeStmt, SplitAtStmt};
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

    /// Record that `chunk_id` is now shared by an additional sibling tablet.
    /// Transitions `0 -> 2`, or `n -> n + 1` for already-shared chunks.
    pub fn on_split_share(&mut self, chunk_id: u128) -> u64 {
        let entry = self.counts.entry(chunk_id).or_insert(1);
        *entry += 1;
        *entry
    }

    /// Decrement refcount for `chunk_id`. Returns `true` if the chunk is safe
    /// to reclaim (either unshared or refcount just reached `0`).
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

/// Typed cell value returned by [`LocalTablet::query_table_cells`].
#[derive(Debug, Clone, PartialEq)]
pub enum QueryCell {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

/// Result of executing a single statement through [`LocalTablet::execute_sql`].
#[derive(Debug)]
pub enum ExecResult {
    Ok,
    Rows(Vec<Vec<Value>>),
    DroppedChunks(Vec<u128>),
    SplitRequested(SplitAtStmt),
    CompactRequested(CompactShardStmt),
}

/// Synchronous local tablet wrapping `morze-lsm`, an [`InMemoryChunkStore`],
/// a [`Catalog`], and a shared [`SharedSstRefs`] table.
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
            .expect("shared_refs lock poisoned")
            .clone()
    }

    pub fn shared_refcount(&self, chunk_id: u128) -> u64 {
        self.shared_refs
            .lock()
            .expect("shared_refs lock poisoned")
            .get(chunk_id)
    }

    /// Encode the physical row key for `(group, table, part_cols, clust_cols)`.
    ///
    /// - Inlined CF: `[part_key_mc][table_id: 2B BE][clust_key_mc]`
    /// - Un-inlined CF: `[part_key_mc][clust_key_mc]`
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

    /// Insert or overwrite a row in the table's column family.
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

    /// Delete a row by writing a tombstone into the table's column family.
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

    /// Flush a single column family's active memtable into a new L0 SSTable.
    pub fn flush_cf(&mut self, cf_id: u32) -> Result<Option<SstMeta>, SqlError> {
        self.lsm.freeze_memtable_cf(cf_id);
        let chunk_id = self.alloc_chunk_id();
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

    /// Pick and execute a compaction job for `cf_id` against the tablet's
    /// chunk store. Returns `Ok(true)` if a job ran and committed.
    pub fn compact_cf(&mut self, cf_id: u32, rewrite_clamped: bool) -> Result<bool, SqlError> {
        let job = if rewrite_clamped {
            self.lsm.pick_clamped_rewrite_cf(cf_id)
        } else {
            self.lsm.pick_compaction_cf(cf_id)
        };
        let Some(job) = job else {
            return Ok(false);
        };
        let mut inputs: HashMap<u64, Vec<u8>> = HashMap::with_capacity(job.input_ssts.len());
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
            inputs.insert(sst.sst_id, bytes);
        }
        let next_chunk_id = self.alloc_chunk_id();
        let result = self
            .lsm
            .build_compaction_cf(cf_id, &job, &inputs, next_chunk_id)?;
        let mut stored_chunks = BTreeSet::new();
        let mut max_used = next_chunk_id;
        for (meta, _) in &result.new_ssts {
            let cid = meta.chunk_id_128();
            if !stored_chunks.insert(cid) {
                return Err(SqlError::Lsm(format!(
                    "compaction produced duplicate output chunk_id {cid} for sst {}",
                    meta.sst_id
                )));
            }
            max_used = max_used.max(cid);
        }
        {
            let mut guard = self.next_chunk_id.lock().expect("next_chunk_id lock poisoned");
            let advance = next_chunk_id
                .saturating_add((result.new_ssts.len() as u128).max(1))
                .max(max_used.saturating_add(1));
            *guard = (*guard).max(advance);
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

    /// Flush active memtables across CF 0 and all extra column families.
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

    /// Scan all rows for `(group, table)` under `part_cols`.
    ///
    /// For interleaved CFs, skips non-matching sibling `table_id` ranges via
    /// `seek_ge` on `morze_next_prefix` instead of reading sibling rows.
    ///
    /// Returns `(rows, seek_count)`.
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

    /// Scan all live `(key, value)` pairs in `cf_id` in forward key order.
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

    /// Scan all live `(key, value)` pairs in `cf_id` in reverse key order.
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

    /// Enumerate up to `limit` distinct prefixes of length `prefix_len` starting
    /// at `start_key` inside `cf_id`, jumping over each prefix with `seek_ge`.
    ///
    /// Returns `(distinct_prefixes, seek_count)`.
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

    /// Perform a zero-copy correlated split across all column families at
    /// `split_key`. Shared SSTs spanning `split_key` are registered in
    /// [`SharedSstRefs`] (refcount `0 -> 2`, or `n -> n + 1` on nested splits).
    pub fn split_at(
        &mut self,
        split_key: &[u8],
    ) -> Result<(LocalTablet, LocalTablet, Vec<u128>), SqlError> {
        self.flush_all()?;
        let split = self.lsm.manifest().split_manifest(split_key)?;

        let mut shared_chunk_ids = Vec::new();
        {
            let mut refs = self.shared_refs.lock().expect("shared_refs lock poisoned");
            let mut seen = BTreeSet::new();
            for meta in &split.shared_ssts {
                let cid = meta.chunk_id_128();
                if seen.insert(cid) {
                    refs.on_split_share(cid);
                    shared_chunk_ids.push(cid);
                }
            }
        }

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
        Ok((left, right, shared_chunk_ids))
    }

    /// Drop a table from the catalog. For un-inlined (`ColocatedCf`) tables,
    /// drops the column family in `O(1)`, decrements [`SharedSstRefs`] for
    /// shared chunks, and returns chunk IDs whose refcount reached `0` (plus
    /// unshared chunks) for reclamation.
    pub fn drop_table(&mut self, group: &str, table: &str) -> Result<Vec<u128>, SqlError> {
        let removed_meta = self.catalog.drop_table(group, table)?;
        let mut reclaimable = Vec::new();
        if let TablePlacement::ColocatedCf { cf_id } = removed_meta.placement {
            let removed_ssts = self.lsm.drop_cf(cf_id);
            let mut seen = BTreeSet::new();
            let mut refs = self.shared_refs.lock().expect("shared_refs lock poisoned");
            for meta in removed_ssts {
                let cid = meta.chunk_id_128();
                if seen.insert(cid) && refs.release(cid) {
                    reclaimable.push(cid);
                }
            }
        }
        Ok(reclaimable)
    }

    /// Execute one or more SQL or `morzedb` extended DDL statements.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<ExecResult>, SqlError> {
        let stmts = parse_statements(sql)?;
        let mut results = Vec::with_capacity(stmts.len());
        for stmt in stmts {
            match stmt {
                MorzeStmt::CreateTableGroup(g) => {
                    self.catalog.create_table_group(&g.name, g.strategy)?;
                    results.push(ExecResult::Ok);
                }
                MorzeStmt::CreateTable(ct) => {
                    let prev_catalog = self.catalog.clone();
                    self.catalog.create_table(&ct)?;
                    let ddl = ct.normalized_sqlite_ddl.clone();
                    let exec_res = self
                        .ensure_sql_db()
                        .and_then(|db| db.execute(&ddl).map_err(|e| SqlError::Engine(e.to_string())));
                    if let Err(err) = exec_res {
                        self.catalog = prev_catalog;
                        return Err(err);
                    }
                    results.push(ExecResult::Ok);
                }
                MorzeStmt::DropTable(dt) => {
                    let group_name = match self.catalog.find_table(&dt.name) {
                        Some((g, _)) => Some(g.to_string()),
                        None if dt.if_exists => None,
                        None => {
                            return Err(SqlError::Catalog(format!(
                                "unknown table '{}'",
                                dt.name
                            )));
                        }
                    };
                    if let Some(ref g) = group_name {
                        if let Some(grp) = self.catalog.get_group(g) {
                            let tk = dt
                                .name
                                .trim()
                                .trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']')
                                .to_ascii_lowercase();
                            if let Some(child) = grp
                                .tables
                                .values()
                                .find(|t| t.parent.as_deref() == Some(tk.as_str()))
                            {
                                return Err(SqlError::Catalog(format!(
                                    "cannot drop table '{}': child table '{}' is interleaved in it",
                                    dt.name, child.name
                                )));
                            }
                        }
                    }
                    let quoted_name = crate::quote_ident(&dt.name);
                    let drop_sql = if dt.if_exists {
                        format!("DROP TABLE IF EXISTS {quoted_name}")
                    } else {
                        format!("DROP TABLE {quoted_name}")
                    };
                    let db = self.ensure_sql_db()?;
                    db.execute(&drop_sql)
                        .map_err(|e| SqlError::Engine(e.to_string()))?;
                    let dropped_chunks = match group_name {
                        Some(g) => self.drop_table(&g, &dt.name)?,
                        None => Vec::new(),
                    };
                    results.push(ExecResult::DroppedChunks(dropped_chunks));
                }
                MorzeStmt::TruncateTable(tt) => {
                    let mut dropped_chunks = Vec::new();
                    let target = self.catalog.find_table(&tt.name).map(|(g, m)| {
                        let strategy = self
                            .catalog
                            .get_group(g)
                            .map(|gm| gm.strategy)
                            .unwrap_or(ShardStrategy::None);
                        (
                            g.to_string(),
                            strategy,
                            m.cf_id,
                            m.table_id,
                            m.partition_cols.len(),
                            m.placement.clone(),
                        )
                    });
                    if let Some((group, strategy, cf_id, table_id, part_col_count, placement)) =
                        target
                    {
                        let is_inlined = matches!(placement, TablePlacement::Inlined { .. })
                            || self.catalog.is_cf_inlined(&group, cf_id);
                        if is_inlined {
                            let existing = self.scan_cf_forward(cf_id)?;
                            let hash_prefix_len = match strategy {
                                ShardStrategy::Hash => 8usize,
                                ShardStrategy::Range | ShardStrategy::None => 0usize,
                            };
                            let mut to_delete = Vec::new();
                            for (k, _) in existing {
                                if k.len() < hash_prefix_len + 2 {
                                    continue;
                                }
                                let Ok(part_len) =
                                    encoded_key_prefix_len(&k[hash_prefix_len..], part_col_count)
                                else {
                                    continue;
                                };
                                let tid_off = hash_prefix_len + part_len;
                                if k.len() >= tid_off + 2
                                    && u16::from_be_bytes([k[tid_off], k[tid_off + 1]]) == table_id
                                {
                                    to_delete.push(k);
                                }
                            }
                            for k in to_delete {
                                let lsn = self.alloc_lsn();
                                self.lsm.delete_cf(cf_id, k, lsn);
                            }
                        } else if let TablePlacement::ColocatedCf { cf_id } = placement {
                            let removed = self.lsm.drop_cf(cf_id);
                            let mut seen = BTreeSet::new();
                            let mut refs =
                                self.shared_refs.lock().expect("shared_refs lock poisoned");
                            for s in removed {
                                let cid = s.chunk_id_128();
                                if seen.insert(cid) && refs.release(cid) {
                                    dropped_chunks.push(cid);
                                }
                            }
                        }
                    } else {
                        return Err(SqlError::Catalog(format!(
                            "unknown table '{}'",
                            tt.name
                        )));
                    }
                    let db = self.ensure_sql_db()?;
                    let quoted_name = crate::quote_ident(&tt.name);
                    db.execute(&format!("DELETE FROM {quoted_name}"))
                        .map_err(|e| SqlError::Engine(e.to_string()))?;
                    results.push(ExecResult::DroppedChunks(dropped_chunks));
                }
                MorzeStmt::SplitAt(sp) => {
                    results.push(ExecResult::SplitRequested(sp));
                }
                MorzeStmt::CompactShard(cs) => {
                    results.push(ExecResult::CompactRequested(cs));
                }
                MorzeStmt::Sql(s) => {
                    let db = self.ensure_sql_db()?;
                    let first_kw = s.split_whitespace().next().unwrap_or("");
                    if first_kw.eq_ignore_ascii_case("SELECT")
                        || first_kw.eq_ignore_ascii_case("WITH")
                        || first_kw.eq_ignore_ascii_case("PRAGMA")
                        || first_kw.eq_ignore_ascii_case("EXPLAIN")
                    {
                        let rows = db
                            .query_rows(&s)
                            .map_err(|e| SqlError::Engine(e.to_string()))?;
                        results.push(ExecResult::Rows(rows));
                    } else {
                        db.execute(&s)
                            .map_err(|e| SqlError::Engine(e.to_string()))?;
                        results.push(ExecResult::Ok);
                    }
                }
            }
        }
        Ok(results)
    }

    /// Execute a read-only SQL query and return `(column_names, typed_rows)`.
    pub fn query_table_cells(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<String>, Vec<Vec<QueryCell>>), SqlError> {
        let db = self.ensure_sql_db()?;
        let (cols, raw_rows) = db
            .query_rows_with_columns(sql)
            .map_err(|e| SqlError::Engine(e.to_string()))?;
        let rows = raw_rows
            .into_iter()
            .map(|r| r.into_iter().map(value_to_query_cell).collect())
            .collect();
        Ok((cols, rows))
    }

    /// Execute a read-only SQL query and return `(column_names, formatted_rows)`.
    pub fn query_table_strings(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<String>, Vec<Vec<String>>), SqlError> {
        let db = self.ensure_sql_db()?;
        let (cols, raw_rows) = db
            .query_rows_with_columns(sql)
            .map_err(|e| SqlError::Engine(e.to_string()))?;
        let rows = raw_rows
            .into_iter()
            .map(|r| r.iter().map(format_sql_value).collect())
            .collect();
        Ok((cols, rows))
    }

    fn ensure_sql_db(&mut self) -> Result<&MorzeDbLocal, SqlError> {
        if self.sql_db.is_none() {
            let db =
                MorzeDbLocal::open_in_memory().map_err(|e| SqlError::Engine(e.to_string()))?;
            self.sql_db = Some(db);
        }
        Ok(self.sql_db.as_ref().expect("initialized"))
    }

    fn rehydrate_sql_db(&mut self) -> Result<(), SqlError> {
        let ddls: Vec<String> = self
            .catalog
            .groups()
            .flat_map(|g| g.tables.values().map(|t| t.normalized_ddl.clone()))
            .filter(|ddl| !ddl.trim().is_empty())
            .collect();
        let db = self.ensure_sql_db()?;
        for ddl in ddls {
            db.execute(&ddl)
                .map_err(|e| SqlError::Engine(e.to_string()))?;
        }
        Ok(())
    }

    fn alloc_lsn(&self) -> u64 {
        self.next_lsn.fetch_add(1, Ordering::Relaxed)
    }

    fn alloc_chunk_id(&self) -> u128 {
        let mut guard = self.next_chunk_id.lock().expect("next_chunk_id lock poisoned");
        let id = *guard;
        *guard = guard.saturating_add(1);
        id
    }
}

fn value_to_query_cell(value: Value) -> QueryCell {
    match value {
        Value::Null => QueryCell::Null,
        Value::Numeric(turso_core::Numeric::Integer(i)) => QueryCell::Int(i),
        Value::Numeric(turso_core::Numeric::Float(f)) => QueryCell::Real(f64::from(f)),
        Value::Text(t) => QueryCell::Text(t.as_str().to_string()),
        Value::Blob(b) => QueryCell::Blob(b),
    }
}

fn format_sql_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Blob(bytes) => {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("0x");
            for b in bytes {
                use std::fmt::Write;
                let _ = write!(out, "{b:02x}");
            }
            out
        }
        other => other.to_string(),
    }
}
