//! Shard opening, WAL replay with dedupe rehydration, outbox watermark reload,
//! and flush coordination helpers.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use morze_lsm::{LsmManifest, SstMeta};
use morzedb_sql::{parse_statements, Catalog, MorzeStmt, ShardStrategy};
use morzedb_turso_lsm::{
    drive_cursor_batch_forward, materialize_cleared_prefixes_into_lsm, ClearedPrefixesSnapshot,
    DedupeEntry, LaneDbHandle, LaneRowEngine, SstChunkStore, TableBinding, WalSink,
};
use turso_core::{Database, DatabaseOpts, MemoryIO, Numeric, OpenOptions, SqliteDialect, Value};

use crate::meta_codec::{DdlHistoryRecord, ShardRecord};
use crate::paths::SstFileId;
use crate::shard_storage::{FlushReport, ShardSstStore};
use crate::shard_storage_codec::ShardManifestPtr;

use super::shard::{
    encode_catalog_bytes, serde_json_decode_catalog, DdlLogEntry, OpenShard, ShardDedupeRing,
    ShardLock,
};
use super::{BuiltFlushBatch, LaneState, LaneWalSink, OUTBOX_WM_KEY_PREFIX, SYS_META_CF_ID};

/// Fail-closed [`SstChunkStore`] installed on async LFS lanes where synchronous
/// SST reads and writes are forbidden.
pub struct AsyncOnlySstStore;

impl SstChunkStore for AsyncOnlySstStore {
    fn get_range(&self, _chunk_id: u128, _offset: u64, _len: u32) -> Result<Vec<u8>, String> {
        Err("synchronous SST I/O forbidden on async LFS lane".to_string())
    }

    fn put_chunk(&self, _chunk_id: u128, _data: Vec<u8>) -> Result<(), String> {
        Err("synchronous SST I/O forbidden on async LFS lane".to_string())
    }
}

pub(crate) fn index_table_binding(cf_id: u32, index_id: u16) -> TableBinding {
    TableBinding {
        cf_id,
        key_prefix: Vec::new(),
        table_id: index_id,
        is_index: true,
        has_rowid: false,
        key_specs: Vec::new(),
        col_types: Vec::new(),
        key_layout: morzedb_turso_lsm::KeyLayout::Prefixed,
    }
}

/// Synchronize `turso-lsm` `rootpage -> TableBinding` mappings from `sqlite_schema`
/// against the shard's authoritative [`Catalog`] (fail-closed: zero fallback aliasing).
///
/// Allocates and persists CF-scoped object IDs for any SQLite auto-indexes not
/// yet recorded in `catalog`.
pub(crate) fn sync_table_bindings(db: &LaneDbHandle, catalog: &mut Catalog) -> Result<(), String> {
    let rows = db
        .query_rows(
            "SELECT type, name, tbl_name, rootpage, sql FROM sqlite_schema \
             WHERE rootpage IS NOT NULL AND rootpage > 0 \
             ORDER BY type DESC, name ASC",
        )
        .map_err(|e| format!("failed to query sqlite_schema for table bindings: {e}"))?;

    let mut bindings: BTreeMap<i64, TableBinding> = BTreeMap::new();

    for row in rows {
        if row.len() < 5 {
            continue;
        }
        let obj_type = match &row[0] {
            Value::Text(s) => s.as_str(),
            _ => continue,
        };
        let name = match &row[1] {
            Value::Text(s) => s.as_str(),
            _ => continue,
        };
        let tbl_name = match &row[2] {
            Value::Text(s) => s.as_str(),
            _ => continue,
        };
        let root_page = match &row[3] {
            Value::Numeric(Numeric::Integer(rp)) => *rp,
            _ => continue,
        };
        let sql_text = match &row[4] {
            Value::Text(s) => s.as_str(),
            _ => "",
        };
        if root_page <= 1 {
            continue;
        }
        match obj_type {
            "table" => {
                if name.starts_with("sqlite_") {
                    bindings.insert(
                        root_page,
                        TableBinding {
                            cf_id: 0,
                            key_prefix: Vec::new(),
                            table_id: u16::MAX,
                            is_index: false,
                            has_rowid: true,
                            key_specs: Vec::new(),
                            col_types: Vec::new(),
                            key_layout: morzedb_turso_lsm::KeyLayout::Prefixed,
                        },
                    );
                } else if let Some((_group, meta)) = catalog.find_table(name) {
                    let has_rowid = !sql_text.to_ascii_uppercase().contains("WITHOUT ROWID");
                    bindings.insert(root_page, meta.to_binding(&[], has_rowid));
                }
            }
            "index" => {
                let resolved = catalog.find_table(tbl_name).map(|(group, meta)| {
                    let explicit_id = meta
                        .local_indexes
                        .iter()
                        .find(|i| i.name.eq_ignore_ascii_case(name))
                        .map(|i| i.index_id);
                    (group.to_string(), meta.cf_id, explicit_id)
                });
                if let Some((group, cf_id, explicit_id)) = resolved {
                    let index_id = match explicit_id {
                        Some(id) => id,
                        None => catalog
                            .get_or_alloc_auto_index_id(&group, tbl_name, name)
                            .map_err(|e| e.to_string())?,
                    };
                    bindings.insert(root_page, index_table_binding(cf_id, index_id));
                }
            }
            _ => {}
        }
    }

    db.engine.replace_bindings(bindings);
    Ok(())
}

/// Register per-CF [`morzedb_turso_lsm::SqliteRecordCodec`] instances on `lsm`
/// from an authoritative shard [`Catalog`] (used by off-lane compaction).
pub(crate) fn register_codecs_from_catalog(
    lsm: &mut morze_lsm::LsmEngine,
    catalog: &Catalog,
) {
    let mut by_cf: BTreeMap<u32, Vec<TableBinding>> = BTreeMap::new();
    for group in catalog.groups() {
        for meta in group.tables.values() {
            if !meta.strict_col_types.is_empty() {
                let has_rowid = !meta.normalized_ddl.to_ascii_uppercase().contains("WITHOUT ROWID");
                by_cf
                    .entry(meta.cf_id)
                    .or_default()
                    .push(meta.to_binding(&[], has_rowid));
            }
        }
    }
    for (cf_id, bindings) in by_cf {
        if let Some(codec) =
            morzedb_turso_lsm::SqliteRecordCodec::from_bindings(cf_id, bindings.iter())
        {
            lsm.register_cf_row_codec(cf_id, Arc::new(codec));
        }
    }
}

fn restore_sqlite_schema(
    db: &LaneDbHandle,
    wal_sink: &LaneWalSink,
    catalog: &mut Catalog,
) -> Result<(), String> {
    wal_sink.set_suppress_append(true);
    let mut err_out = None;
    let table_ddls: Vec<(String, String)> = catalog
        .groups()
        .flat_map(|grp| grp.tables.values())
        .map(|tbl| (tbl.name.clone(), tbl.normalized_ddl.clone()))
        .collect();
    for (name, ddl) in table_ddls {
        if let Err(e) = db.execute(&ddl) {
            err_out = Some(format!("failed to restore table '{name}' schema: {e}"));
            break;
        }
    }
    if err_out.is_none() {
        if let Err(e) = sync_table_bindings(db, catalog) {
            err_out = Some(e);
        }
    }
    if err_out.is_none() {
        let idx_ddls: Vec<(String, String, u32, u16, String)> = catalog
            .groups()
            .flat_map(|grp| grp.tables.values())
            .flat_map(|tbl| {
                tbl.local_indexes.iter().map(move |idx| {
                    (
                        tbl.name.clone(),
                        idx.name.clone(),
                        tbl.cf_id,
                        idx.index_id,
                        idx.ddl_sql.clone(),
                    )
                })
            })
            .collect();
        for (tbl_name, idx_name, cf_id, index_id, ddl_sql) in idx_ddls {
            if ddl_sql.trim().is_empty() {
                continue;
            }
            db.engine
                .set_pending_index_binding(Some(index_table_binding(cf_id, index_id)));
            let res = db.execute(&ddl_sql);
            db.engine.set_pending_index_binding(None);
            if let Err(e) = res {
                err_out = Some(format!(
                    "failed to restore index '{idx_name}' on table '{tbl_name}': {e}"
                ));
                break;
            }
        }
    }
    wal_sink.set_suppress_append(false);
    match err_out {
        Some(msg) => Err(msg),
        None => Ok(()),
    }
}

fn replay_ddl_history(
    db: &LaneDbHandle,
    wal_sink: &LaneWalSink,
    catalog: &mut Catalog,
    ddl_log: &mut Vec<DdlLogEntry>,
    next_ddl_seq: &mut u64,
    history: &[DdlHistoryRecord],
) -> Result<(), String> {
    if history.is_empty() {
        return Ok(());
    }
    wal_sink.set_suppress_append(true);
    let mut err_out = None;
    for entry in history {
        if entry.seq <= catalog.last_applied_ddl_seq
            || entry.schema_version <= 1
            || entry.ddl_sql.trim().is_empty()
        {
            catalog.last_applied_ddl_seq = catalog.last_applied_ddl_seq.max(entry.seq);
            continue;
        }
        let stmts = match parse_statements(&entry.ddl_sql) {
            Ok(s) => s,
            Err(e) => {
                err_out = Some(format!(
                    "failed to parse DDL history seq {}: {e}",
                    entry.seq
                ));
                break;
            }
        };
        for stmt in &stmts {
            match stmt {
                MorzeStmt::CreateTableGroup(g) => {
                    let _ = catalog.create_table_group(&g.name, g.strategy);
                }
                MorzeStmt::CreateTable(ct) => {
                    if catalog.find_table(&ct.name).is_some() {
                        continue;
                    }
                    if let Err(e) = catalog.create_table(ct) {
                        err_out = Some(format!("DDL replay seq {} failed: {e}", entry.seq));
                        break;
                    }
                    if let Err(e) = db.execute(&ct.normalized_sqlite_ddl) {
                        err_out = Some(format!(
                            "DDL replay seq {} table '{}' failed: {e}",
                            entry.seq, ct.name
                        ));
                        break;
                    }
                    if let Err(e) = sync_table_bindings(db, catalog) {
                        err_out = Some(e);
                        break;
                    }
                    let seq = *next_ddl_seq;
                    *next_ddl_seq = next_ddl_seq.saturating_add(1);
                    ddl_log.push(DdlLogEntry {
                        seq,
                        ddl_sql: ct.normalized_sqlite_ddl.clone(),
                    });
                }
                MorzeStmt::DropTable(dt) => {
                    if catalog.find_table(&dt.name).is_none() {
                        continue;
                    }
                    let q = morzedb_sql::quote_ident(&dt.name);
                    let drop_sql = format!("DROP TABLE IF EXISTS {q}");
                    if let Err(e) = db.execute(&drop_sql) {
                        err_out = Some(format!("DDL replay seq {} drop failed: {e}", entry.seq));
                        break;
                    }
                    if let Some((g, _)) = catalog.find_table(&dt.name) {
                        let g = g.to_string();
                        if let Err(e) = catalog.drop_table(&g, &dt.name) {
                            err_out = Some(format!("DDL replay seq {} drop failed: {e}", entry.seq));
                            break;
                        }
                    }
                    if let Err(e) = sync_table_bindings(db, catalog) {
                        err_out = Some(e);
                        break;
                    }
                    let seq = *next_ddl_seq;
                    *next_ddl_seq = next_ddl_seq.saturating_add(1);
                    ddl_log.push(DdlLogEntry {
                        seq,
                        ddl_sql: drop_sql,
                    });
                }
                MorzeStmt::TruncateTable(_) => {}
                MorzeStmt::Sql(s) => {
                    if ddl_log.iter().any(|x| x.ddl_sql == *s) {
                        continue;
                    }
                    let idx_ddl = super::handlers_sql::prepare_index_ddl_binding_on(catalog, s);
                    if let Some((super::handlers_sql::IndexDdl::Create { ref name, ref table }, _)) =
                        idx_ddl
                    {
                        if catalog.find_table(table).is_some_and(|(_, m)| {
                            m.local_indexes
                                .iter()
                                .any(|i| i.name.eq_ignore_ascii_case(name))
                        }) {
                            continue;
                        }
                    }
                    if let Some((_, Some((_, _, ref binding)))) = idx_ddl {
                        db.engine.set_pending_index_binding(Some(binding.clone()));
                    }
                    let exec_res = db.execute(s);
                    db.engine.set_pending_index_binding(None);
                    if let Err(e) = exec_res {
                        err_out = Some(format!("DDL replay seq {} SQL failed: {e}", entry.seq));
                        break;
                    }
                    if let Some((parsed, info)) = idx_ddl {
                        if let Err(e) =
                            super::handlers_sql::apply_index_ddl_catalog_on(catalog, parsed, info, s)
                        {
                            err_out = Some(format!("DDL replay seq {} index catalog failed: {e}", entry.seq));
                            break;
                        }
                    }
                    if let Err(e) = sync_table_bindings(db, catalog) {
                        err_out = Some(e);
                        break;
                    }
                    let seq = *next_ddl_seq;
                    *next_ddl_seq = next_ddl_seq.saturating_add(1);
                    ddl_log.push(DdlLogEntry {
                        seq,
                        ddl_sql: s.clone(),
                    });
                }
                _ => {}
            }
        }
        if err_out.is_some() {
            break;
        }
        catalog.last_applied_ddl_seq = catalog.last_applied_ddl_seq.max(entry.seq);
    }
    wal_sink.set_suppress_append(false);
    match err_out {
        Some(msg) => Err(msg),
        None => Ok(()),
    }
}

fn load_outbox_watermarks(
    db: &LaneDbHandle,
    store: &dyn SstChunkStore,
) -> (BTreeMap<u64, u64>, u64) {
    let mut raw = Vec::new();
    let res = db.engine.with_lsm_mut_no_bump(|lsm| {
        drive_cursor_batch_forward(
            lsm,
            SYS_META_CF_ID,
            OUTBOX_WM_KEY_PREFIX,
            OUTBOX_WM_KEY_PREFIX,
            10_000,
            store,
            &mut raw,
        )
    });
    let mut watermarks = BTreeMap::new();
    let mut max_seq = 0u64;
    if matches!(res, Ok(Ok(_))) {
        let prefix_len = OUTBOX_WM_KEY_PREFIX.len();
        for (k, v) in raw {
            if k.len() == prefix_len + 8 && v.len() == 8 {
                let src = u64::from_be_bytes([
                    k[prefix_len],
                    k[prefix_len + 1],
                    k[prefix_len + 2],
                    k[prefix_len + 3],
                    k[prefix_len + 4],
                    k[prefix_len + 5],
                    k[prefix_len + 6],
                    k[prefix_len + 7],
                ]);
                let wm = u64::from_be_bytes([v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7]]);
                watermarks.insert(src, wm);
                if wm > max_seq {
                    max_seq = wm;
                }
            }
        }
    }
    (watermarks, max_seq)
}

fn build_open_shard_struct(
    rec: &ShardRecord,
    db: LaneDbHandle,
    catalog: Catalog,
    dedupe: ShardDedupeRing,
    wal_seg_seq: u64,
    flushed_wal_seg: u64,
    flushed_tx_seq: u64,
    manifest_ptr: Option<ShardManifestPtr>,
    next_tx_seq: u64,
    outbox_watermarks: BTreeMap<u64, u64>,
    outbox_max_seq: u64,
) -> OpenShard {
    let mut shard = OpenShard {
        shard_id: rec.shard_id,
        group_id: rec.group_id,
        route_epoch: rec.route_epoch,
        state: rec.state.clone(),
        db,
        catalog,
        dedupe,
        lock: ShardLock::default(),
        pending_reload: None,
        uncommitted_dropped_cfs: BTreeSet::new(),
        uncommitted_ssts: Vec::new(),
        drop_gen: 0,
        ddl_log: Vec::new(),
        next_ddl_seq: 1,
        wal_seg_seq,
        flushed_wal_seg,
        flushed_tx_seq,
        manifest_ptr,
        next_tx_seq,
        last_memtable_bytes: 0,
        outbox_applied: BTreeSet::new(),
        outbox_applied_order: VecDeque::new(),
        outbox_watermarks,
        outbox_pending_count: 0,
        outbox_max_seq,
        dirty: false,
        clock_ref: true,
        flush_in_flight: false,
        compact_in_flight: false,
        splitting: false,
        wal_poisoned: None,
        active_query_readers: 0,
        pending_wal_commit: false,
        mutating_fiber_in_flight: false,
        pending_evict: false,
    };
    shard.last_memtable_bytes = shard.measure_memtable_bytes();
    shard
}

impl LaneState {
    pub(crate) fn sst_store_for_shard(&self, shard_id: u64) -> Arc<dyn SstChunkStore> {
        if let Some(ref st) = self.standalone_storage {
            st.with(|s| Arc::new(s.sst_store(shard_id)) as Arc<dyn SstChunkStore>)
        } else if let Some(ref backend) = self.backend {
            Arc::new(ShardSstStore::new(
                self.cfg.tenant_id.clone(),
                shard_id,
                Arc::clone(backend),
            ))
        } else {
            Arc::new(AsyncOnlySstStore)
        }
    }

    fn open_lane_db_handle(
        &self,
        shard_id: u64,
        chunk_store: Arc<dyn SstChunkStore>,
        wal_sink: Arc<LaneWalSink>,
    ) -> Result<LaneDbHandle, String> {
        // SAFETY: LaneState and every derived LaneDbHandle live strictly on one lane thread.
        if let Some(ref bridge) = self.lfs_bridge {
            let mut raw_engine = unsafe {
                LaneRowEngine::new(
                    self.cfg.lsm.clone(),
                    Arc::clone(&chunk_store),
                    Arc::clone(&wal_sink) as Arc<dyn WalSink>,
                )
            };
            raw_engine.set_auto_register_bindings(false);
            raw_engine.set_async_io(Some(bridge.async_sst_io(shard_id)));
            let engine = Arc::new(raw_engine);
            let io = Arc::new(MemoryIO::new());
            let opts = OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::default().with_without_rowid(true));
            let database = Database::open_with_row_engine(io, ":memory:", opts, engine.clone())
                .map_err(|e| format!("failed to open Database for shard {shard_id}: {e}"))?;
            let conn = database
                .connect()
                .map_err(|e| format!("failed to connect Database for shard {shard_id}: {e}"))?;
            engine.set_pager(conn.get_pager());
            Ok(LaneDbHandle::from_parts(
                database,
                conn,
                engine,
                chunk_store,
                Arc::clone(&wal_sink) as Arc<dyn WalSink>,
            ))
        } else {
            let handle = unsafe {
                LaneDbHandle::open_with_opts(
                    self.cfg.lsm.clone(),
                    DatabaseOpts::default().with_without_rowid(true),
                    chunk_store,
                    Arc::clone(&wal_sink) as Arc<dyn WalSink>,
                )
            }
            .map_err(|e| format!("failed to open LaneDbHandle for shard {shard_id}: {e}"))?;
            handle.engine.set_auto_register_bindings(false);
            Ok(handle)
        }
    }

    fn decode_or_init_catalog(
        &self,
        group_id: u64,
        catalog_bytes: &[u8],
    ) -> Result<Catalog, String> {
        if !catalog_bytes.is_empty() {
            return serde_json_decode_catalog(catalog_bytes);
        }
        let mut cat = Catalog::new();
        if let Some(grp) = self
            .table_groups_info()
            .into_iter()
            .find(|g| g.group_id == group_id)
        {
            let strategy = match grp.shard_strategy.to_ascii_lowercase().as_str() {
                "range" => ShardStrategy::Range,
                "none" => ShardStrategy::None,
                _ => ShardStrategy::Hash,
            };
            let _ = cat.create_table_group(&grp.group_name, strategy);
        }
        Ok(cat)
    }

    /// Install an already-loaded [`super::OpenedShardData`] snapshot strictly on the
    /// owning lane thread without performing any blocking disk or network I/O.
    pub fn install_opened_shard_data(
        &mut self,
        rec: &ShardRecord,
        data: super::OpenedShardData,
        now_ms: u64,
    ) -> Result<(), String> {
        let shard_id = rec.shard_id;
        if self.shards.contains(shard_id) {
            if let Some(shard) = self.shards.get_mut(shard_id) {
                shard.clock_ref = true;
                shard.route_epoch = rec.route_epoch;
                shard.state = rec.state.clone();
            }
            return Ok(());
        }

        // Evict one clean victim if over max_open_shards (never performs sync I/O here).
        while self
            .shards
            .max_open()
            .is_some_and(|cap| self.shards.len() >= cap)
        {
            let Some(victim_id) = self.shards.pick_victim(now_ms) else {
                return Err("open shard cache full of pinned or split shards".to_string());
            };
            if self.shards.get(victim_id).is_some_and(|s| s.dirty) {
                return Err(format!(
                    "victim shard {victim_id} is dirty; flush before opening {shard_id}"
                ));
            }
            self.shards.remove(victim_id);
            self.wal_sinks.remove(&victim_id);
        }

        let flushed_wal_seg = data.manifest_ptr.map(|p| p.flushed_wal_seg).unwrap_or(0);
        let flushed_tx_seq = data.manifest_ptr.map(|p| p.flushed_tx_seq).unwrap_or(0);
        let chunk_store = self.sst_store_for_shard(shard_id);
        let wal_sink = if self.lfs_bridge.is_some() || self.backend.is_none() {
            Arc::new(LaneWalSink::new_buffered(shard_id, flushed_wal_seg.max(1)))
        } else {
            let backend = self
                .backend
                .as_ref()
                .ok_or_else(|| "missing backend for direct WAL sink".to_string())?;
            Arc::new(LaneWalSink::new_direct(
                self.cfg.tenant_id.clone(),
                shard_id,
                Arc::clone(backend),
                self.cfg.max_wal_seg_bytes,
                self.cfg.max_wal_seg_extents,
                flushed_wal_seg.max(1),
            ))
        };

        let db = self.open_lane_db_handle(shard_id, Arc::clone(&chunk_store), Arc::clone(&wal_sink))?;
        if !rec.low_key.is_empty() || !rec.high_key.is_empty() {
            db.engine
                .set_shard_key_range(rec.low_key.clone(), rec.high_key.clone());
        }
        let mut catalog = self.decode_or_init_catalog(rec.group_id, &data.catalog_bytes)?;
        restore_sqlite_schema(&db, &wal_sink, &mut catalog)?;
        sync_table_bindings(&db, &mut catalog)?;
        let mut ddl_log = Vec::new();
        let mut next_ddl_seq = 1u64;
        replay_ddl_history(
            &db,
            &wal_sink,
            &mut catalog,
            &mut ddl_log,
            &mut next_ddl_seq,
            &data.group_ddl_history,
        )?;

        db.set_max_vm_steps(self.cfg.max_vm_steps);
        db.engine
            .install_manifest(data.lsm_manifest)
            .map_err(|e| format!("failed to install manifest for shard {shard_id}: {e}"))?;

        let mut dedupe_all = Vec::new();
        let mut highest_seg = flushed_wal_seg;
        let mut last_tx_seq = flushed_tx_seq;
        let seg_count = data.wal_segments.len();
        for (idx, (seg_seq, raw)) in data.wal_segments.iter().enumerate() {
            let is_highest = idx + 1 == seg_count;
            let mut frames: Vec<&[u8]> = Vec::new();
            let mut off = 0usize;
            while off + 4 <= raw.len() {
                let len = u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]])
                    as usize;
                let start = off + 4;
                let Some(end) = start.checked_add(len) else {
                    break;
                };
                if len == 0 || end > raw.len() {
                    if is_highest {
                        break;
                    }
                    return Err(format!(
                        "truncated WAL segment {seg_seq} for shard {shard_id}"
                    ));
                }
                frames.push(&raw[start..end]);
                off = end;
            }
            if !frames.is_empty() {
                let (summary, dedupe) = db
                    .engine
                    .replay_wal_with_dedupe(&frames, flushed_tx_seq, is_highest)
                    .map_err(|e| {
                        format!("WAL replay failed on shard {shard_id} seg {seg_seq}: {e}")
                    })?;
                dedupe_all.extend(dedupe);
                if summary.last_tx_seq > last_tx_seq {
                    last_tx_seq = summary.last_tx_seq;
                }
            }
            if *seg_seq > highest_seg {
                highest_seg = *seg_seq;
            }
        }

        let next_wal_seg = highest_seg.max(flushed_wal_seg).saturating_add(1);
        if let Some(ref mut bridge) = self.lfs_bridge {
            let _ = bridge.set_wal_seg_seq(shard_id, next_wal_seg);
        }
        wal_sink.set_wal_seg_seq(next_wal_seg);
        wal_sink.set_last_seg_seq(highest_seg.max(flushed_wal_seg));

        let mut dedupe = ShardDedupeRing::new(self.cfg.dedupe_ring_cap);
        dedupe.rehydrate_from_wal(&dedupe_all);

        let (outbox_watermarks, outbox_max_seq) = (data.outbox_watermarks, data.outbox_max_seq);
        db.conn
            .force_reparse_schema_without_publish()
            .map_err(|e| format!("schema reparse failed: {e}"))?;
        let next_tx_seq = last_tx_seq.max(flushed_tx_seq).saturating_add(1);
        let _ = db.engine.set_next_tx_seq(next_tx_seq);

        self.wal_sinks.insert(shard_id, wal_sink);
        let mut shard = build_open_shard_struct(
            rec,
            db,
            catalog,
            dedupe,
            highest_seg.max(flushed_wal_seg),
            flushed_wal_seg,
            flushed_tx_seq,
            data.manifest_ptr,
            next_tx_seq,
            outbox_watermarks,
            outbox_max_seq,
        );
        shard.ddl_log = ddl_log;
        shard.next_ddl_seq = next_ddl_seq;
        self.shards.insert(shard);
        Ok(())
    }

    /// Freeze and serialize L0 SSTables strictly in memory (zero disk/network I/O)
    /// so `dbnode-bg` can upload them, CAS the manifest, and trim obsolete WAL segments.
    ///
    /// Computes `flushed_tx_seq` strictly from the built frozen memtable(s)' `max_lsn`
    /// so an older frozen memtable never advances the checkpoint past newer writes.
    pub fn build_flush_batch_in_memory(
        &mut self,
        shard_id: u64,
        now_ms: u64,
    ) -> Result<Option<BuiltFlushBatch>, String> {
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let Some(shard) = self.shards.get_mut(shard_id) else {
            return Ok(None);
        };
        if shard.flush_in_flight {
            return Err(format!(
                "refusing to flush shard {shard_id}: flush already in flight"
            ));
        }
        if shard.compact_in_flight {
            return Err(format!(
                "refusing to flush shard {shard_id}: compaction in flight"
            ));
        }
        if shard.splitting {
            return Err(format!("refusing to flush shard {shard_id}: split in flight"));
        }
        if shard.mutating_fiber_in_flight {
            return Err(format!(
                "refusing to flush shard {shard_id}: async DML fiber in flight"
            ));
        }
        if shard.pending_reload.is_some() {
            return Err(format!(
                "refusing to flush shard {shard_id}: deferred manifest reload pending"
            ));
        }
        if shard.lock.is_held(now_ms) {
            return Err(format!(
                "refusing to flush shard {shard_id}: active transaction lock held"
            ));
        }
        let mut cf_ids = shard.all_flush_cf_ids();
        let flushed_wal_seg = shard.wal_seg_seq;
        let prev_flushed_tx_seq = shard.flushed_tx_seq;
        let max_committed_seq = shard.next_tx_seq.saturating_sub(1);
        let catalog_bytes = encode_catalog_bytes(&shard.catalog)?;
        let prev_ptr = shard.manifest_ptr;
        let pool_id = self.cfg.lsm.pool_id_for_level(0);
        let drop_gen = shard.drop_gen;
        let dropped_cfs_snapshot = shard.uncommitted_dropped_cfs.clone();
        let uncommitted_ssts_snapshot: BTreeSet<u128> =
            shard.uncommitted_ssts.iter().copied().collect();
        let mut cleared_prefixes = shard
            .db
            .engine
            .snapshot_cleared_prefixes()
            .map_err(|e| e.to_string())?;
        if !cleared_prefixes.is_empty() {
            for &cid in cleared_prefixes.entries.keys() {
                if !cf_ids.contains(&cid) {
                    cf_ids.push(cid);
                }
            }
            cf_ids.sort_unstable();
            cf_ids.dedup();
        }

        let (ssts, base_manifest, flushed_tx_seq, skip_clear_cfs) = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                let mut out = Vec::new();
                let mut skip_clear_cfs = BTreeSet::new();
                let max_manifest_seq = lsm
                    .manifest()
                    .iter_all_ssts()
                    .map(|m| SstFileId::from_u128(m.chunk_id_128()))
                    .filter(|fid| fid.origin_shard_id == shard_id)
                    .map(|fid| fid.sst_seq)
                    .max()
                    .unwrap_or(0);
                let mut min_seq = lsm
                    .manifest()
                    .next_sst_id
                    .max(max_manifest_seq.saturating_add(1))
                    .max(1);
                let mut built_lsn: Option<u64> = None;
                let mut unknown_older_frozen = false;

                for &cf_id in &cf_ids {
                    let total_before = lsm.memtable_bytes(cf_id);
                    let active_before = lsm.active_memtable_bytes(cf_id);
                    let had_prior_frozen = total_before > active_before;
                    if active_before > 0 {
                        lsm.freeze_memtable_cf(cf_id);
                    }
                    // Defer ClearPrefix tombstone materialization/pruning when more
                    // than one frozen memtable remains so an unbuilt frozen memtable
                    // cannot resurrect pre-clear keys.
                    if lsm.frozen_memtable_count_cf(cf_id) > 1 {
                        skip_clear_cfs.insert(cf_id);
                    }
                    let cf_lsn = lsm.oldest_frozen_lsn_cf(cf_id).or_else(|| {
                        if !had_prior_frozen && active_before > 0 {
                            Some(max_committed_seq)
                        } else {
                            None
                        }
                    });
                    let fid = match SstFileId::new(pool_id, shard_id, min_seq) {
                        Ok(f) => f,
                        Err(_) => {
                            skip_clear_cfs.insert(cf_id);
                            continue;
                        }
                    };
                    if let Some((meta, bytes)) =
                        lsm.build_l0_sst_cf(cf_id, fid.chunk_lo(), fid.chunk_hi())
                    {
                        match cf_lsn {
                            Some(lsn) => {
                                built_lsn = Some(built_lsn.map_or(lsn, |cur| cur.min(lsn)));
                            }
                            None => {
                                unknown_older_frozen = true;
                            }
                        }
                        min_seq = min_seq.saturating_add(1);
                        out.push((cf_id, meta, bytes));
                    }
                }
                let safe_tx_seq = if unknown_older_frozen {
                    prev_flushed_tx_seq
                } else {
                    built_lsn.unwrap_or(prev_flushed_tx_seq).max(prev_flushed_tx_seq)
                };
                let base_manifest = lsm.manifest().clone();
                (out, base_manifest, safe_tx_seq, skip_clear_cfs)
            })
            .map_err(|e| e.to_string())?;
        if !skip_clear_cfs.is_empty() {
            cleared_prefixes
                .entries
                .retain(|cf_id, _| !skip_clear_cfs.contains(cf_id));
        }
        if ssts.is_empty()
            && cleared_prefixes.is_empty()
            && dropped_cfs_snapshot.is_empty()
            && prev_ptr.is_some()
        {
            shard.dirty = shard.measure_memtable_bytes() > 0
                || shard.db.engine.has_cleared_prefixes().unwrap_or(false)
                || !shard.uncommitted_dropped_cfs.is_empty();
            self.shards.refresh_shard_memtable_bytes(shard_id);
            return Ok(None);
        }
        shard.flush_in_flight = true;
        Ok(Some(BuiltFlushBatch {
            shard_id,
            ssts,
            base_manifest,
            flushed_wal_seg,
            flushed_tx_seq,
            catalog_bytes,
            prev_ptr,
            pool_id,
            drop_gen,
            dropped_cfs_snapshot,
            uncommitted_ssts_snapshot,
            cleared_prefixes,
        }))
    }

    /// Clear `flush_in_flight` after an off-lane flush fails or is abandoned.
    pub fn abort_flush_in_flight(&mut self, shard_id: u64) {
        if let Some(shard) = self.shards.get_mut(shard_id) {
            shard.flush_in_flight = false;
        }
        let _ = self.maybe_complete_pending_evict(shard_id, 0);
    }

    /// Pop the frozen memtables corresponding to a completed off-lane flush and
    /// install the committed manifest pointer without dropping concurrent writes
    /// or clearing newer uncommitted drops/SSTs.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_completed_flush(
        &mut self,
        shard_id: u64,
        pointer: ShardManifestPtr,
        flushed_ssts: &[(u32, SstMeta)],
        tombstone_ssts: &[(u32, SstMeta)],
        bytes_written: u64,
        cleared_prefixes: &ClearedPrefixesSnapshot,
        dropped_cfs_snapshot: &BTreeSet<u32>,
        uncommitted_ssts_snapshot: &BTreeSet<u128>,
    ) {
        let Some(shard) = self.shards.get_mut(shard_id) else {
            return;
        };
        let dropped_tomb_cfs: BTreeSet<u32> = tombstone_ssts
            .iter()
            .map(|(cf_id, _)| *cf_id)
            .filter(|&cf_id| {
                shard
                    .db
                    .engine
                    .has_cf_been_dropped_since(cf_id, cleared_prefixes)
                    .unwrap_or(false)
            })
            .collect();
        let num_levels = self.cfg.lsm.num_levels;
        let max_flushed_seq_next = flushed_ssts
            .iter()
            .map(|(_, meta)| SstFileId::from_u128(meta.chunk_id_128()))
            .filter(|fid| fid.origin_shard_id == shard_id)
            .map(|fid| fid.sst_seq.saturating_add(1))
            .max()
            .unwrap_or(0);
        let _ = shard.db.engine.with_lsm_mut_no_bump(|lsm| {
            for (cf_id, meta) in flushed_ssts {
                lsm.commit_flush_cf(*cf_id, meta.clone(), pointer.flushed_tx_seq);
            }
            if !tombstone_ssts.is_empty() || max_flushed_seq_next > lsm.manifest().next_sst_id {
                let mut merged = lsm.manifest().clone();
                if max_flushed_seq_next > merged.next_sst_id {
                    merged.next_sst_id = max_flushed_seq_next;
                }
                for (cf_id, meta) in tombstone_ssts {
                    let fid = SstFileId::from_u128(meta.chunk_id_128());
                    let seq_next = if fid.origin_shard_id == shard_id {
                        fid.sst_seq.saturating_add(1)
                    } else {
                        0
                    };
                    merged.next_sst_id = merged
                        .next_sst_id
                        .max(meta.sst_id.saturating_add(1))
                        .max(seq_next);
                    if dropped_tomb_cfs.contains(cf_id) || lsm.pending_drops().contains(cf_id) {
                        continue;
                    }
                    let levels = merged.cf_levels_mut(*cf_id, num_levels);
                    if !levels[0].iter().any(|existing| existing.sst_id == meta.sst_id) {
                        levels[0].push(meta.clone());
                        if levels[0].len() >= 2 {
                            levels[0].sort_by_key(|m| m.sst_id);
                        }
                    }
                }
                merged.manifest_gen = merged.manifest_gen.max(pointer.manifest_gen);
                if pointer.flushed_tx_seq > merged.wal_checkpoint_lsn {
                    merged.wal_checkpoint_lsn = pointer.flushed_tx_seq;
                }
                lsm.replace_manifest_preserve_memtables(merged);
            }
        });
        let _ = shard.db.engine.prune_flushed_cleared_prefixes(cleared_prefixes);
        shard.manifest_ptr = Some(pointer);
        shard.flushed_wal_seg = shard.flushed_wal_seg.max(pointer.flushed_wal_seg);
        shard.flushed_tx_seq = shard.flushed_tx_seq.max(pointer.flushed_tx_seq);
        shard.flush_in_flight = false;
        shard.clear_committed_uncommitted_tracking(dropped_cfs_snapshot, uncommitted_ssts_snapshot);
        shard.dirty = shard.measure_memtable_bytes() > 0
            || shard.db.engine.has_cleared_prefixes().unwrap_or(false)
            || !shard.uncommitted_dropped_cfs.is_empty();
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with_mut(|s| {
                let _ = s.update_shard_manifest(shard_id, pointer.manifest_gen, bytes_written);
            });
        }
        self.shards.refresh_shard_memtable_bytes(shard_id);
        let _ = self.maybe_complete_pending_evict(shard_id, 0);
    }

    pub(crate) fn open_shard_from_storage(&mut self, rec: &ShardRecord) -> Result<OpenShard, String> {
        let storage = self
            .standalone_storage
            .as_ref()
            .cloned()
            .ok_or_else(|| {
                "synchronous shard open forbidden without standalone storage".to_string()
            })?;
        let backend = self
            .backend
            .as_ref()
            .cloned()
            .ok_or_else(|| "missing backend for shard open".to_string())?;
        let shard_id = rec.shard_id;
        let loaded = storage
            .with(|s| s.load_manifest(shard_id))
            .map_err(|e| format!("failed to load manifest for shard {shard_id}: {e}"))?;

        let (manifest_ptr, lsm_manifest, catalog_bytes) = match loaded {
            Some((ptr, file)) => {
                let lm = LsmManifest::decode(&file.lsm_manifest_bytes)
                    .map_err(|e| format!("corrupt LSM manifest for shard {shard_id}: {e}"))?;
                (Some(ptr), lm, file.catalog_bytes)
            }
            None => (None, LsmManifest::new(self.cfg.lsm.num_levels), Vec::new()),
        };
        let flushed_wal_seg = manifest_ptr.map(|p| p.flushed_wal_seg).unwrap_or(0);
        let flushed_tx_seq = manifest_ptr.map(|p| p.flushed_tx_seq).unwrap_or(0);

        let chunk_store = self.sst_store_for_shard(shard_id);
        let wal_sink = Arc::new(LaneWalSink::new_direct(
            self.cfg.tenant_id.clone(),
            shard_id,
            backend,
            self.cfg.max_wal_seg_bytes,
            self.cfg.max_wal_seg_extents,
            flushed_wal_seg.max(1),
        ));

        let db = self.open_lane_db_handle(shard_id, Arc::clone(&chunk_store), Arc::clone(&wal_sink))?;
        if !rec.low_key.is_empty() || !rec.high_key.is_empty() {
            db.engine
                .set_shard_key_range(rec.low_key.clone(), rec.high_key.clone());
        }
        let mut catalog = self.decode_or_init_catalog(rec.group_id, &catalog_bytes)?;
        restore_sqlite_schema(&db, &wal_sink, &mut catalog)?;
        sync_table_bindings(&db, &mut catalog)?;

        db.set_max_vm_steps(self.cfg.max_vm_steps);
        db.engine
            .install_manifest(lsm_manifest)
            .map_err(|e| format!("failed to install manifest for shard {shard_id}: {e}"))?;

        let (dedupe_entries, highest_seg, last_tx_seq) =
            self.replay_wal_with_dedupe(shard_id, &db, flushed_wal_seg, flushed_tx_seq)?;
        let next_wal_seg = highest_seg.max(flushed_wal_seg).saturating_add(1);
        wal_sink.set_wal_seg_seq(next_wal_seg);
        let _ = storage.with_mut(|s| s.set_wal_seg_seq(shard_id, next_wal_seg));

        let mut dedupe = ShardDedupeRing::new(self.cfg.dedupe_ring_cap);
        dedupe.rehydrate_from_wal(&dedupe_entries);

        let (outbox_watermarks, outbox_max_seq) = load_outbox_watermarks(&db, chunk_store.as_ref());
        db.conn
            .force_reparse_schema_without_publish()
            .map_err(|e| format!("schema reparse failed: {e}"))?;
        let next_tx_seq = last_tx_seq.max(flushed_tx_seq).saturating_add(1);
        let _ = db.engine.set_next_tx_seq(next_tx_seq);

        self.wal_sinks.insert(shard_id, wal_sink);
        Ok(build_open_shard_struct(
            rec,
            db,
            catalog,
            dedupe,
            highest_seg.max(flushed_wal_seg),
            flushed_wal_seg,
            flushed_tx_seq,
            manifest_ptr,
            next_tx_seq,
            outbox_watermarks,
            outbox_max_seq,
        ))
    }

    fn replay_wal_with_dedupe(
        &self,
        shard_id: u64,
        db: &LaneDbHandle,
        flushed_wal_seg: u64,
        flushed_tx_seq: u64,
    ) -> Result<(Vec<DedupeEntry>, u64, u64), String> {
        let storage = self
            .standalone_storage
            .as_ref()
            .ok_or_else(|| "standalone storage unavailable for WAL replay".to_string())?;
        let backend = self
            .backend
            .as_ref()
            .ok_or_else(|| "backend unavailable for WAL replay".to_string())?;
        let segs = storage
            .with(|s| s.wal_list_segments(shard_id))
            .map_err(|e| format!("failed to list WAL segments for shard {shard_id}: {e}"))?;
        let mut dedupe_all = Vec::new();
        let mut highest_seg = flushed_wal_seg;
        let mut last_tx_seq = flushed_tx_seq;
        let relevant: Vec<_> = segs
            .into_iter()
            .filter(|s| s.seg_seq >= flushed_wal_seg)
            .collect();
        for (idx, seg) in relevant.iter().enumerate() {
            let is_highest = idx + 1 == relevant.len();
            let raw = backend
                .read_file(&seg.path)
                .map_err(|e| format!("failed to read WAL segment {}: {e}", seg.path))?;
            let mut frames: Vec<&[u8]> = Vec::new();
            let mut off = 0usize;
            while off + 4 <= raw.len() {
                let len = u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]])
                    as usize;
                let start = off + 4;
                let Some(end) = start.checked_add(len) else {
                    break;
                };
                if len == 0 || end > raw.len() {
                    if is_highest {
                        break;
                    }
                    return Err(format!("truncated WAL segment {}", seg.path));
                }
                frames.push(&raw[start..end]);
                off = end;
            }
            if !frames.is_empty() {
                let (summary, dedupe) = db
                    .engine
                    .replay_wal_with_dedupe(&frames, flushed_tx_seq, is_highest)
                    .map_err(|e| format!("WAL replay failed on {}: {e}", seg.path))?;
                dedupe_all.extend(dedupe);
                if summary.last_tx_seq > last_tx_seq {
                    last_tx_seq = summary.last_tx_seq;
                }
            }
            if seg.seg_seq > highest_seg {
                highest_seg = seg.seg_seq;
            }
        }
        Ok((dedupe_all, highest_seg, last_tx_seq))
    }

    /// Synchronously flush an open shard's memtables to LFS and CAS its manifest.
    ///
    /// Refuses to flush while `pending_reload` is `Some` or any exclusive op is active.
    pub fn flush_shard_sync(
        &mut self,
        shard_id: u64,
        now_ms: u64,
    ) -> Result<Option<FlushReport>, String> {
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let Some(shard) = self.shards.get_mut(shard_id) else {
            return Ok(None);
        };
        if shard.flush_in_flight || shard.compact_in_flight || shard.splitting {
            return Err(format!(
                "refusing to flush shard {shard_id}: conflicting operation in flight"
            ));
        }
        if shard.pending_reload.is_some() {
            return Err(format!(
                "refusing to flush shard {shard_id}: deferred manifest reload pending"
            ));
        }
        if shard.lock.is_held(now_ms) {
            return Err(format!(
                "refusing to flush shard {shard_id}: active transaction lock held"
            ));
        }
        let mut cf_ids = shard.all_flush_cf_ids();
        let flushed_wal_seg = shard.wal_seg_seq;
        let flushed_tx_seq = shard.next_tx_seq.saturating_sub(1);
        let catalog_bytes = encode_catalog_bytes(&shard.catalog)?;
        let prev_ptr = shard.manifest_ptr;
        let dropped_snap = shard.uncommitted_dropped_cfs.clone();
        let ssts_snap: BTreeSet<u128> = shard.uncommitted_ssts.iter().copied().collect();
        let cleared_prefixes = shard
            .db
            .engine
            .snapshot_cleared_prefixes()
            .map_err(|e| e.to_string())?;
        let storage = self
            .standalone_storage
            .as_ref()
            .cloned()
            .ok_or_else(|| {
                "synchronous flush forbidden without standalone storage".to_string()
            })?;
        let sst_store = storage.with(|s| s.sst_store(shard_id));
        let report = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| -> Result<FlushReport, String> {
                if !cleared_prefixes.is_empty() {
                    let touched = materialize_cleared_prefixes_into_lsm(
                        lsm,
                        &sst_store,
                        &cleared_prefixes,
                        flushed_tx_seq,
                    )?;
                    for cid in touched {
                        if !cf_ids.contains(&cid) {
                            cf_ids.push(cid);
                        }
                    }
                    cf_ids.sort_unstable();
                    cf_ids.dedup();
                }
                storage.with_mut(|st| {
                    st.flush_memtable_and_commit(
                        shard_id,
                        lsm,
                        &cf_ids,
                        flushed_wal_seg,
                        flushed_tx_seq,
                        catalog_bytes,
                        prev_ptr,
                        None,
                    )
                    .map_err(|e| e.to_string())
                })
            })
            .map_err(|e| e.to_string())??;
        let _ = shard.db.engine.prune_flushed_cleared_prefixes(&cleared_prefixes);
        shard.manifest_ptr = Some(report.pointer);
        shard.flushed_wal_seg = report.pointer.flushed_wal_seg;
        shard.flushed_tx_seq = report.pointer.flushed_tx_seq;
        shard.clear_committed_uncommitted_tracking(&dropped_snap, &ssts_snap);
        shard.dirty = shard.measure_memtable_bytes() > 0
            || shard.db.engine.has_cleared_prefixes().unwrap_or(false)
            || !shard.uncommitted_dropped_cfs.is_empty();
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with_mut(|s| {
                let _ = s.update_shard_manifest(
                    shard_id,
                    report.pointer.manifest_gen,
                    report.bytes_written,
                );
            });
        }
        self.shards.refresh_shard_memtable_bytes(shard_id);
        Ok(Some(report))
    }
}
