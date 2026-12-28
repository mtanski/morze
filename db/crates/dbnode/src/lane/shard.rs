//! Open shard state, `SYS_META_CF_ID` key codecs, prepared statement LRU cache,
//! table binding synchronization, and CLOCK eviction cache (`OpenShardCache`).

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use morze_lsm::{LsmConfig, LsmGet, SstMeta};
use morzedb_sql::catalog::{TableMeta, TablePlacement};
use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_sql::Catalog;
use morzedb_turso_lsm::store::{drive_cursor_batch_forward, SstChunkStore};
use morzedb_turso_lsm::LaneDbHandle;
use turso_core::RowStorageEngine;

use crate::cleanup::flush_memtable_to_store;
use crate::cluster::{now_ms, ClusterMetaStore};
use crate::meta::ShardZero;

use super::sql_helpers::{contains_ascii_ci, quote_ident};
use super::tx::{DedupeRing, ShardLock};
use super::wal::{ReplayGuard, ShardWalSink};
use super::{ClusterChunkStore, MAX_OUTBOX_APPLIED, SYS_META_CF_ID};

static SST_SALT_COUNTER: AtomicU64 = AtomicU64::new(1);

pub(super) fn next_sst_chunk_base(node_id: u64, lane_idx: usize) -> u128 {
    let seq = SST_SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or_else(|_| now_ms().saturating_mul(1_000_000));
    // Dedicated non-overlapping bitfields in upper 64 bits (below type nibble 0x2):
    // bits 123..112: node_id (12 bits)
    // bits 111..104: lane_idx (8 bits)
    // bits 103..64:  mixed nanos ^ pid ^ seq (40 bits)
    let mixed = (nanos.wrapping_mul(0xbf58_476d_1ce4_e5b9)
        ^ pid.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ seq.wrapping_mul(0x94d0_49bb_1331_11eb))
        & 0x0000_00FF_FFFF_FFFF;
    let node_bits = ((node_id & 0x0FFF) as u128) << 112;
    let lane_bits = ((lane_idx as u64 & 0xFF) as u128) << 104;
    0x2000_0000_0000_0000_0000_0000_0000_0000u128 | node_bits | lane_bits | ((mixed as u128) << 64) | 1
}

pub(super) const SYS_PREFIX_DDL: &[u8] = b"ddl/";
pub(super) const SYS_PREFIX_WM: &[u8] = b"wm/";
pub(super) const SYS_PREFIX_OB: &[u8] = b"ob/";
const SYS_PREFIX_PIN: &[u8] = b"pin/";
pub(super) const SYS_KEY_NEXT_LSN: &[u8] = b"meta/lsn";
pub(super) const SYS_KEY_GROUP_DDL_SEQ: &[u8] = b"meta/gddl_seq";
const MAX_SYS_META_SCAN_BATCH: usize = 256;
pub(super) const MAX_OB_FIELD_LEN: usize = 64 * 1024;

/// Compact applied outbox entry stored in [`SYS_META_CF_ID`].
#[derive(Debug, Clone)]
pub(super) struct AppliedOutboxRecord {
    pub(super) _source_shard_id: u64,
    pub(super) _outbox_seq: u64,
    pub(super) _op_kind: String,
    pub(super) _target_hash: Vec<u8>,
    pub(super) _delta: i64,
}

pub(super) fn sys_ddl_key(seq: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_DDL.len() + 8);
    k.extend_from_slice(SYS_PREFIX_DDL);
    k.extend_from_slice(&seq.to_be_bytes());
    k
}

pub(super) fn sys_wm_key(source_shard_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_WM.len() + 8);
    k.extend_from_slice(SYS_PREFIX_WM);
    k.extend_from_slice(&source_shard_id.to_be_bytes());
    k
}

pub(super) fn sys_ob_key(source_shard_id: u64, outbox_seq: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_OB.len() + 16);
    k.extend_from_slice(SYS_PREFIX_OB);
    k.extend_from_slice(&source_shard_id.to_be_bytes());
    k.extend_from_slice(&outbox_seq.to_be_bytes());
    k
}

#[allow(dead_code)]
fn sys_pin_key(target_hash: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_PIN.len() + target_hash.len());
    k.extend_from_slice(SYS_PREFIX_PIN);
    k.extend_from_slice(target_hash);
    k
}

pub(super) fn encode_outbox_record(
    op_kind: &str,
    target_hash: &[u8],
    delta: i64,
) -> Result<Vec<u8>, String> {
    if op_kind.len() > MAX_OB_FIELD_LEN {
        return Err(format!(
            "outbox op_kind length {} exceeds max {MAX_OB_FIELD_LEN}",
            op_kind.len()
        ));
    }
    if target_hash.len() > MAX_OB_FIELD_LEN {
        return Err(format!(
            "outbox target_hash length {} exceeds max {MAX_OB_FIELD_LEN}",
            target_hash.len()
        ));
    }
    let mut out = Vec::with_capacity(4 + op_kind.len() + 4 + target_hash.len() + 8);
    out.extend_from_slice(&(op_kind.len() as u32).to_be_bytes());
    out.extend_from_slice(op_kind.as_bytes());
    out.extend_from_slice(&(target_hash.len() as u32).to_be_bytes());
    out.extend_from_slice(target_hash);
    out.extend_from_slice(&delta.to_be_bytes());
    Ok(out)
}

fn decode_outbox_record(
    source_shard_id: u64,
    outbox_seq: u64,
    bytes: &[u8],
) -> Option<AppliedOutboxRecord> {
    if bytes.len() < 4 {
        return None;
    }
    let op_len = u32::from_be_bytes(bytes[0..4].try_into().ok()?) as usize;
    if op_len > MAX_OB_FIELD_LEN {
        return None;
    }
    let op_end = 4usize.checked_add(op_len)?;
    let hash_len_end = op_end.checked_add(4)?;
    if hash_len_end > bytes.len() {
        return None;
    }
    let op_kind = String::from_utf8(bytes[4..op_end].to_vec()).ok()?;
    let hash_len = u32::from_be_bytes(bytes[op_end..hash_len_end].try_into().ok()?) as usize;
    if hash_len > MAX_OB_FIELD_LEN {
        return None;
    }
    let hash_end = hash_len_end.checked_add(hash_len)?;
    let total = hash_end.checked_add(8)?;
    if total != bytes.len() {
        return None;
    }
    let target_hash = bytes[hash_len_end..hash_end].to_vec();
    let delta = i64::from_be_bytes(bytes[hash_end..total].try_into().ok()?);
    Some(AppliedOutboxRecord {
        _source_shard_id: source_shard_id,
        _outbox_seq: outbox_seq,
        _op_kind: op_kind,
        _target_hash: target_hash,
        _delta: delta,
    })
}

fn scan_sys_prefix(
    db: &LaneDbHandle,
    prefix: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    let mut out = Vec::new();
    let mut resume = prefix.to_vec();
    let mut batch = Vec::with_capacity(MAX_SYS_META_SCAN_BATCH);
    loop {
        batch.clear();
        let exhausted = db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                drive_cursor_batch_forward(
                    lsm,
                    SYS_META_CF_ID,
                    prefix,
                    &resume,
                    MAX_SYS_META_SCAN_BATCH,
                    db.chunk_store.as_ref(),
                    &mut batch,
                )
            })
            .map_err(|e| e.to_string())??;
        let last_k = batch.last().map(|(k, _)| k.clone());
        out.extend(batch.drain(..));
        if exhausted {
            break;
        }
        let Some(lk) = last_k else {
            break;
        };
        resume = lk;
        resume.push(0);
    }
    Ok(out)
}

fn find_table_meta<'a>(catalog: &'a Catalog, table_name: &str) -> Option<&'a TableMeta> {
    for group in catalog.groups() {
        if let Some(meta) = group.tables.get(table_name) {
            return Some(meta);
        }
    }
    None
}

pub(super) fn sync_table_bindings(shard: &mut ShardState) -> Result<(), String> {
    let rows = shard
        .db
        .query_rows("SELECT name, tbl_name, rootpage, type FROM sqlite_schema WHERE rootpage > 0")
        .map_err(|e| e.to_string())?;
    for row in rows {
        if row.len() < 4 {
            continue;
        }
        let Some(name) = row[0].to_text() else {
            continue;
        };
        let Some(tbl_name) = row[1].to_text() else {
            continue;
        };
        let Some(root_page) = row[2].as_int() else {
            continue;
        };
        let Some(obj_type) = row[3].to_text() else {
            continue;
        };
        match obj_type {
            "table" => {
                let norm_name = name.to_ascii_lowercase();
                if let Some(meta) = find_table_meta(&shard.catalog, &norm_name) {
                    let has_rowid = !contains_ascii_ci(&meta.normalized_ddl, b"without rowid");
                    let binding = meta.to_binding(&[], has_rowid);
                    shard.db.engine.register_binding(root_page, binding);
                }
            }
            "index" => {
                let norm_tbl = tbl_name.to_ascii_lowercase();
                if let Some(meta) = find_table_meta(&shard.catalog, &norm_tbl) {
                    let has_rowid = !contains_ascii_ci(&meta.normalized_ddl, b"without rowid");
                    let mut binding = meta.to_binding(&[], has_rowid);
                    binding.is_index = true;
                    // Secondary index keys use the index's own IndexInfo specs, not the base table's PK specs.
                    binding.key_specs.clear();
                    // Keep index table_id disjoint from Inlined table IDs (1..0x7FFF) in CF 0.
                    let idx_id = u16::try_from(root_page).unwrap_or(meta.table_id);
                    binding.table_id = 0x8000 | (idx_id & 0x7FFF);
                    shard.db.engine.register_binding(root_page, binding);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Maximum number of cached prepared statements per shard.
pub(super) const PREPARED_STMT_CACHE_CAP: usize = 128;

struct CachedPreparedStmt {
    stmt: turso_core::Statement,
    last_used: u64,
}

/// Lane-local, lock-free bounded LRU cache of compiled `turso_core::Statement`s.
///
/// `turso_core::Statement` is fully owned (`'static`, no borrow from `&Connection`)
/// and supports `clear_bindings()` + `reset()` for safe parameter re-binding.
pub(super) struct PreparedStmtCache {
    cap: usize,
    entries: HashMap<String, CachedPreparedStmt>,
    clock: u64,
    #[allow(dead_code)]
    hits: u64,
    #[allow(dead_code)]
    misses: u64,
    pending_hits: u64,
    pending_misses: u64,
}

impl PreparedStmtCache {
    pub(super) fn new(cap: usize) -> Self {
        Self {
            cap,
            entries: HashMap::new(),
            clock: 0,
            hits: 0,
            misses: 0,
            pending_hits: 0,
            pending_misses: 0,
        }
    }

    pub(super) fn take(&mut self, sql: &str) -> Option<turso_core::Statement> {
        if let Some(entry) = self.entries.remove(sql) {
            self.hits = self.hits.saturating_add(1);
            self.pending_hits = self.pending_hits.saturating_add(1);
            Some(entry.stmt)
        } else {
            self.misses = self.misses.saturating_add(1);
            self.pending_misses = self.pending_misses.saturating_add(1);
            None
        }
    }

    pub(super) fn put(&mut self, sql: String, mut stmt: turso_core::Statement) {
        if self.cap == 0 {
            return;
        }
        stmt.clear_bindings();
        if stmt.reset().is_err() {
            // Drop statements that fail to reset rather than caching dirty state.
            return;
        }
        if self.entries.len() >= self.cap && !self.entries.contains_key(&sql) {
            if let Some(lru_key) = self
                .entries
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&lru_key);
            }
        }
        self.clock = self.clock.wrapping_add(1);
        self.entries.insert(
            sql,
            CachedPreparedStmt {
                stmt,
                last_used: self.clock,
            },
        );
    }

    pub(super) fn invalidate_all(&mut self) {
        self.entries.clear();
    }

    pub(super) fn drain_metric_deltas(&mut self) -> (u64, u64) {
        let h = self.pending_hits;
        let m = self.pending_misses;
        self.pending_hits = 0;
        self.pending_misses = 0;
        (h, m)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub(super) fn hits(&self) -> u64 {
        self.hits
    }

    #[cfg(test)]
    pub(super) fn misses(&self) -> u64 {
        self.misses
    }
}

/// State of a single open shard owned exclusively by one lane thread.
pub(super) struct ShardState {
    pub(super) shard_id: u64,
    pub(super) group_id: u64,
    pub(super) lock: ShardLock,
    pub(super) dedupe: DedupeRing,
    pub(super) catalog: Catalog,
    pub(super) db: LaneDbHandle,
    pub(super) stmt_cache: PreparedStmtCache,
    pub(super) wal_sink: Arc<ShardWalSink>,
    pub(super) ddl_log: Vec<(u64, String)>,
    pub(super) next_ddl_seq: u64,
    pub(super) last_group_ddl_seq: u64,
    pub(super) outbox_watermarks: BTreeMap<u64, u64>,
    pub(super) outbox_applied: VecDeque<AppliedOutboxRecord>,
    pub(super) temp_pins: BTreeMap<Vec<u8>, u64>,
    pub(super) approx_bytes: u64,
    pub(super) next_lsn: u64,
    pub(super) dirty: bool,
    pub(super) clock_ref: bool,
    pub(super) pending_reload: Option<(u128, u64)>,
    pub(super) uncommitted_ssts: Vec<(u32, SstMeta)>,
    pub(super) uncommitted_dropped_cfs: BTreeSet<u32>,
}

impl ShardState {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn open_new(
        shard_id: u64,
        group_id: u64,
        pool_id: u32,
        node_id: u64,
        epoch: u64,
        max_segment_bytes: u64,
        lsm_cfg: LsmConfig,
        dedupe_cap: usize,
        cluster_store: Arc<dyn ClusterMetaStore>,
        shard_zero: ShardZero,
    ) -> Result<Self, String> {
        let wal_sink = Arc::new(ShardWalSink::new(
            shard_id,
            pool_id,
            node_id,
            epoch,
            max_segment_bytes,
            Arc::clone(&cluster_store),
            shard_zero,
        ));
        let chunk_store: Arc<dyn SstChunkStore> = Arc::new(ClusterChunkStore {
            store: cluster_store,
        });
        // SAFETY: `ShardState` is created, used, and dropped exclusively on one lane thread.
        let db = unsafe { LaneDbHandle::open(lsm_cfg, chunk_store, wal_sink.clone()) }
            .map_err(|e| e.to_string())?;
        if shard_id == 0 {
            let res = {
                let _replay = ReplayGuard::new(&wal_sink);
                db.execute(
                    "CREATE TABLE IF NOT EXISTS sys_table_groups (\
                        group_id INTEGER, \
                        group_name TEXT PRIMARY KEY, \
                        shard_strategy TEXT, \
                        ddl_sql TEXT, \
                        schema_version INTEGER, \
                        created_at_ms INTEGER\
                    )",
                )
            };
            if let Err(e) = res {
                let _ = db.engine.rollback();
                return Err(e.to_string());
            }
        }
        Ok(Self {
            shard_id,
            group_id,
            lock: ShardLock::default(),
            dedupe: DedupeRing::new(dedupe_cap),
            catalog: Catalog::new(),
            db,
            stmt_cache: PreparedStmtCache::new(PREPARED_STMT_CACHE_CAP),
            wal_sink,
            ddl_log: Vec::new(),
            next_ddl_seq: 1,
            last_group_ddl_seq: 0,
            outbox_watermarks: BTreeMap::new(),
            outbox_applied: VecDeque::new(),
            temp_pins: BTreeMap::new(),
            approx_bytes: 0,
            next_lsn: 1,
            dirty: false,
            clock_ref: true,
            pending_reload: None,
            uncommitted_ssts: Vec::new(),
            uncommitted_dropped_cfs: BTreeSet::new(),
        })
    }

    #[allow(dead_code)]
    fn alloc_lsn(&mut self) -> u64 {
        let lsn = self.next_lsn;
        self.next_lsn = self.next_lsn.saturating_add(1);
        lsn
    }

    pub(super) fn alloc_ddl_seq(&mut self) -> u64 {
        let seq = self.next_ddl_seq;
        self.next_ddl_seq = self.next_ddl_seq.saturating_add(1);
        seq
    }

    fn collect_all_cf_ids(&self) -> Vec<u32> {
        let mut cfs = BTreeSet::new();
        cfs.insert(0);
        cfs.insert(SYS_META_CF_ID);
        if let Ok(ids) = self.db.engine.with_lsm(|lsm| lsm.manifest().cf_ids()) {
            cfs.extend(ids);
        }
        if let Ok(dirty) = self.db.engine.dirty_cf_ids() {
            cfs.extend(dirty);
        }
        for group in self.catalog.groups() {
            for table in group.tables.values() {
                cfs.insert(table.cf_id);
            }
        }
        cfs.into_iter().collect()
    }

    pub(super) fn flush_all_memtables(
        &mut self,
        store: &dyn ClusterMetaStore,
        next_chunk_id: &mut u128,
    ) -> Result<u64, String> {
        let cfs = self.collect_all_cf_ids();
        let checkpoint_lsn = self.next_lsn;
        let mut total_sst_bytes = 0u64;
        for cf_id in cfs {
            let meta = self
                .db
                .engine
                .with_lsm_mut(|lsm| {
                    flush_memtable_to_store(lsm, cf_id, checkpoint_lsn, store, next_chunk_id)
                })
                .map_err(|e| e.to_string())??;
            if let Some(m) = meta {
                total_sst_bytes = total_sst_bytes.saturating_add(m.size_bytes);
                self.uncommitted_ssts.push((cf_id, m));
            }
            let _ = self.db.engine.reset_cf_memtable_bytes(cf_id);
        }
        Ok(total_sst_bytes)
    }

    pub(super) fn estimate_memtable_bytes(&self) -> usize {
        self.db.engine.lsm_memtable_bytes().unwrap_or(0)
    }

    pub(super) fn recompute_approx_bytes(&mut self) {
        let mem = self.db.engine.lsm_memtable_bytes().unwrap_or(0) as u64;
        let sst_bytes = self
            .db
            .engine
            .with_lsm(|lsm| {
                lsm.manifest()
                    .iter_all_ssts()
                    .map(|m| m.size_bytes)
                    .fold(0u64, u64::saturating_add)
            })
            .unwrap_or(0);
        self.approx_bytes = mem.saturating_add(sst_bytes).max(self.approx_bytes);
    }

    pub(super) fn sync_meta_from_lsm(&mut self) -> Result<(), String> {
        // 1. Read DDL entries in ascending seq order and replay onto sqlite_schema.
        let ddl_rows = scan_sys_prefix(&self.db, SYS_PREFIX_DDL)?;
        let mut ddl_entries: Vec<(u64, String)> = Vec::with_capacity(ddl_rows.len());
        for (k, v) in ddl_rows {
            if k.len() == SYS_PREFIX_DDL.len() + 8 {
                let seq = u64::from_be_bytes(k[SYS_PREFIX_DDL.len()..].try_into().unwrap());
                if let Ok(sql) = String::from_utf8(v) {
                    ddl_entries.push((seq, sql));
                }
            }
        }
        ddl_entries.sort_by_key(|(seq, _)| *seq);

        {
            let wal_sink = Arc::clone(&self.wal_sink);
            let _replay = ReplayGuard::new(&wal_sink);
            for (seq, sql) in ddl_entries {
                replay_ddl_into_catalog_and_db(self, &sql)?;
                let _ = self.db.engine.rollback();
                self.next_ddl_seq = self.next_ddl_seq.max(seq.saturating_add(1));
                self.ddl_log.push((seq, sql));
            }
        }

        // 2. Read outbox watermarks.
        for (k, v) in scan_sys_prefix(&self.db, SYS_PREFIX_WM)? {
            if k.len() == SYS_PREFIX_WM.len() + 8 && v.len() == 8 {
                let src = u64::from_be_bytes(k[SYS_PREFIX_WM.len()..].try_into().unwrap());
                let wm = u64::from_be_bytes(v[..8].try_into().unwrap());
                self.outbox_watermarks.insert(src, wm);
            }
        }

        // 3. Read applied outbox records ordered by (outbox_seq, source_shard_id)
        // so truncation never drops lower source_shard_ids preferentially.
        self.outbox_applied.clear();
        let mut loaded_ob = Vec::new();
        for (k, v) in scan_sys_prefix(&self.db, SYS_PREFIX_OB)? {
            if k.len() == SYS_PREFIX_OB.len() + 16 {
                let src = u64::from_be_bytes(
                    k[SYS_PREFIX_OB.len()..SYS_PREFIX_OB.len() + 8]
                        .try_into()
                        .unwrap(),
                );
                let oseq = u64::from_be_bytes(k[SYS_PREFIX_OB.len() + 8..].try_into().unwrap());
                if let Some(rec) = decode_outbox_record(src, oseq, &v) {
                    loaded_ob.push(rec);
                }
            }
        }
        loaded_ob.sort_by_key(|r| (r._outbox_seq, r._source_shard_id));
        if loaded_ob.len() > MAX_OUTBOX_APPLIED {
            let excess = loaded_ob.len() - MAX_OUTBOX_APPLIED;
            loaded_ob.drain(..excess);
        }
        self.outbox_applied.extend(loaded_ob);

        // 4. Read temp pins.
        for (k, v) in scan_sys_prefix(&self.db, SYS_PREFIX_PIN)? {
            if k.len() > SYS_PREFIX_PIN.len() && v.len() == 8 {
                let hash = k[SYS_PREFIX_PIN.len()..].to_vec();
                let exp = u64::from_be_bytes(v[..8].try_into().unwrap());
                self.temp_pins.insert(hash, exp);
            }
        }

        // 5. Read next_lsn and last_group_ddl_seq.
        if let Ok(LsmGet::Hit(Some(bytes))) = self
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| lsm.get_cf(SYS_META_CF_ID, SYS_KEY_NEXT_LSN))
        {
            if bytes.len() == 8 {
                let lsn = u64::from_be_bytes(bytes[..8].try_into().unwrap());
                self.next_lsn = self.next_lsn.max(lsn);
            }
        }
        if let Ok(LsmGet::Hit(Some(bytes))) = self
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| lsm.get_cf(SYS_META_CF_ID, SYS_KEY_GROUP_DDL_SEQ))
        {
            if bytes.len() == 8 {
                let gseq = u64::from_be_bytes(bytes[..8].try_into().unwrap());
                self.last_group_ddl_seq = self.last_group_ddl_seq.max(gseq);
            }
        }
        let _ = self.db.engine.set_next_tx_seq(self.next_lsn);
        Ok(())
    }

    pub(super) fn catch_up_group_ddls(
        &mut self,
        shard_zero: &ShardZero,
        exclude_gddl_from: Option<u64>,
    ) -> Result<(), String> {
        let history = shard_zero.ddl_history();
        let pending: Vec<(u64, String)> = history
            .into_iter()
            .filter(|h| {
                h.group_id == self.group_id
                    && h.seq > self.last_group_ddl_seq
                    && exclude_gddl_from.map_or(true, |cutoff| h.seq < cutoff)
            })
            .map(|h| (h.seq, h.ddl_sql))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        self.stmt_cache.invalidate_all();
        {
            let wal_sink = Arc::clone(&self.wal_sink);
            let _replay = ReplayGuard::new(&wal_sink);
            for (gseq, sql) in pending {
                replay_ddl_into_catalog_and_db(self, &sql)?;
                let _ = self.db.engine.rollback();
                self.last_group_ddl_seq = self.last_group_ddl_seq.max(gseq);
            }
        }
        // Persist updated group DDL cursor in SYS_META_CF_ID.
        let _ = self.db.engine.stage_system_put(
            SYS_META_CF_ID,
            SYS_KEY_GROUP_DDL_SEQ.to_vec(),
            self.last_group_ddl_seq.to_be_bytes().to_vec(),
        );
        self.db.engine.commit().map_err(|e| e.to_string())?;
        sync_table_bindings(self)?;
        Ok(())
    }
}

fn replay_ddl_into_catalog_and_db(shard: &mut ShardState, sql: &str) -> Result<(), String> {
    match parse_statements(sql) {
        Ok(stmts) => {
            for stmt in stmts {
                match stmt {
                    MorzeStmt::CreateTableGroup(g) => {
                        let _ = shard.catalog.create_table_group(&g.name, g.strategy);
                    }
                    MorzeStmt::CreateTable(ct) => {
                        let _ = shard.catalog.create_table(&ct);
                        let _ = shard.db.execute(&ct.normalized_sqlite_ddl);
                    }
                    MorzeStmt::DropTable(dt) => {
                        let norm = dt.name.to_ascii_lowercase();
                        if let Some((grp_name, meta)) = shard.catalog.find_table(&norm) {
                            let grp_name = grp_name.to_string();
                            let cf_id = meta.cf_id;
                            let is_colocated =
                                matches!(meta.placement, TablePlacement::ColocatedCf { .. });
                            if is_colocated {
                                shard
                                    .db
                                    .engine
                                    .drop_cf_in_overlay(cf_id)
                                    .map_err(|e| e.to_string())?;
                                shard.uncommitted_dropped_cfs.insert(cf_id);
                                shard.uncommitted_ssts.retain(|(cid, _)| *cid != cf_id);
                            }
                            let _ = shard.catalog.drop_table(&grp_name, &norm);
                        }
                        let qname = quote_ident(&dt.name);
                        let drop_sql = if dt.if_exists {
                            format!("DROP TABLE IF EXISTS {qname}")
                        } else {
                            format!("DROP TABLE {qname}")
                        };
                        let _ = shard.db.execute(&drop_sql);
                    }
                    MorzeStmt::Sql(s) => {
                        let _ = shard.db.execute(&s);
                    }
                    MorzeStmt::TruncateTable(_)
                    | MorzeStmt::SplitAt(_)
                    | MorzeStmt::CompactShard(_) => {}
                }
            }
            Ok(())
        }
        Err(_) => shard.db.execute(sql).map_err(|e| e.to_string()),
    }
}

/// CLOCK eviction cache of open shards on a single lane thread.
pub(super) struct OpenShardCache {
    pub(super) shards: BTreeMap<u64, ShardState>,
    clock_hand: usize,
    clock_order: Vec<u64>,
    max_open_shards: Option<usize>,
    evictions: u64,
}

impl OpenShardCache {
    pub(super) fn new(max_open_shards: Option<usize>) -> Self {
        Self {
            shards: BTreeMap::new(),
            clock_hand: 0,
            clock_order: Vec::new(),
            max_open_shards,
            evictions: 0,
        }
    }

    pub(super) fn get_mut(&mut self, shard_id: u64) -> Option<&mut ShardState> {
        let st = self.shards.get_mut(&shard_id)?;
        st.clock_ref = true;
        Some(st)
    }

    pub(super) fn contains(&self, shard_id: u64) -> bool {
        self.shards.contains_key(&shard_id)
    }

    pub(super) fn insert(&mut self, shard: ShardState) {
        let sid = shard.shard_id;
        if !self.shards.contains_key(&sid) {
            self.clock_order.push(sid);
        }
        self.shards.insert(sid, shard);
    }

    /// Pick a victim shard using CLOCK second-chance replacement.
    /// Skips `pin_shard_id` and any locked shard.
    pub(super) fn pick_victim(&mut self, pin_shard_id: u64) -> Option<u64> {
        let max = self.max_open_shards?;
        if self.shards.len() < max || self.clock_order.is_empty() {
            return None;
        }
        let len = self.clock_order.len();
        for _ in 0..(len * 2) {
            if self.clock_hand >= self.clock_order.len() {
                self.clock_hand = 0;
            }
            let sid = self.clock_order[self.clock_hand];
            self.clock_hand = (self.clock_hand + 1) % self.clock_order.len();
            if sid == pin_shard_id {
                continue;
            }
            let Some(st) = self.shards.get_mut(&sid) else {
                continue;
            };
            if st.lock.locked {
                continue;
            }
            if st.clock_ref {
                st.clock_ref = false;
            } else {
                return Some(sid);
            }
        }
        None
    }

    pub(super) fn remove(&mut self, shard_id: u64) -> Option<ShardState> {
        self.clock_order.retain(|&id| id != shard_id);
        if self.clock_hand >= self.clock_order.len() {
            self.clock_hand = 0;
        }
        let out = self.shards.remove(&shard_id);
        if out.is_some() {
            self.evictions = self.evictions.saturating_add(1);
        }
        out
    }

    pub(super) fn total_memtable_bytes(&self) -> usize {
        self.shards
            .values()
            .map(|s| s.estimate_memtable_bytes())
            .sum()
    }
}
