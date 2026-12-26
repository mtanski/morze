//! `MorzeRowEngine` implementing `turso_core::RowStorageEngine`.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine};
use turso_core::{
    Connection, CursorTrait, Database, LimboError, MemoryIO, OpenOptions, Pager, Result,
    RowStorageEngine, SavepointAction, SqliteDialect,
};

use crate::cursor::MorzeLsmCursor;
use crate::memcmp::KeySpec;
use crate::overlay::{OverlayEntry, TxnOverlay};
use crate::store::{drive_cursor_op, InMemoryChunkStore, InMemoryWalSink, SstChunkStore, WalSink};
use crate::wal::{encode_batch, replay_frames_into_lsm, ReplaySummary};

/// Physical mapping for a SQL table or index `root_page`.
#[derive(Debug, Clone)]
pub struct TableBinding {
    pub cf_id: u32,
    pub key_prefix: Vec<u8>,
    pub table_id: u16,
    pub is_index: bool,
    pub has_rowid: bool,
    pub key_specs: Vec<KeySpec>,
}

impl TableBinding {
    /// Full physical prefix: `key_prefix || table_id (u16 BE)`.
    pub fn full_prefix(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.key_prefix.len() + 2);
        out.extend_from_slice(&self.key_prefix);
        out.extend_from_slice(&self.table_id.to_be_bytes());
        out
    }

    pub fn default_for_root_page(root_page: i64, is_index: bool, has_rowid: bool) -> Result<Self> {
        let table_id = u16::try_from(root_page).map_err(|_| {
            LimboError::InternalError(format!(
                "root_page {root_page} out of range for default TableBinding (0..={})",
                u16::MAX
            ))
        })?;
        Ok(Self {
            cf_id: 0,
            key_prefix: Vec::new(),
            table_id,
            is_index,
            has_rowid,
            key_specs: Vec::new(),
        })
    }
}

pub(crate) struct EngineState {
    pub(crate) lsm: LsmEngine,
    pub(crate) overlay: TxnOverlay,
    pub(crate) bindings: BTreeMap<i64, TableBinding>,
    pub(crate) next_tx_seq: u64,
    pub(crate) pending_flags: u16,
    pub(crate) pager: Option<Arc<Pager>>,
}

impl EngineState {
    fn new(config: LsmConfig) -> Self {
        Self {
            lsm: LsmEngine::new(config),
            overlay: TxnOverlay::new(),
            bindings: BTreeMap::new(),
            next_tx_seq: 1,
            pending_flags: 0,
            pager: None,
        }
    }

    pub(crate) fn get_or_register_binding(
        &mut self,
        root_page: i64,
        is_index: bool,
        has_rowid: bool,
    ) -> Result<TableBinding> {
        if let Some(binding) = self.bindings.get(&root_page) {
            return Ok(binding.clone());
        }
        let binding = TableBinding::default_for_root_page(root_page, is_index, has_rowid)?;
        self.bindings.insert(root_page, binding.clone());
        Ok(binding)
    }

    pub(crate) fn next_merged_ge(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        start_key: &[u8],
        store: &dyn SstChunkStore,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let overlay_next: Option<(&[u8], &[u8])> = self.overlay.cf_map(cf_id).and_then(|map| {
            map.range::<[u8], _>((Bound::Included(start_key), Bound::Unbounded))
                .find_map(|(k, v)| {
                    if !k.starts_with(prefix) {
                        return None;
                    }
                    match v {
                        OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                        OverlayEntry::Delete => None,
                    }
                })
        });

        let lsm_next = if self.overlay.is_cf_dropped(cf_id) {
            None
        } else {
            let mut probe = start_key.to_vec();
            loop {
                let candidate = drive_cursor_op(&mut self.lsm, cf_id, store, |c| c.seek_ge(&probe))
                    .map_err(LimboError::InternalError)?;
                match candidate {
                    None => break None,
                    Some((k, v)) => {
                        if !k.starts_with(prefix) {
                            break None;
                        }
                        if self.overlay.get(cf_id, &k).is_some() {
                            probe = k;
                            probe.push(0x00);
                            continue;
                        }
                        break Some((k, v));
                    }
                }
            }
        };

        Ok(match (overlay_next, lsm_next) {
            (Some((ok, ov)), Some((lk, lv))) => {
                if ok <= lk.as_slice() {
                    Some((ok.to_vec(), ov.to_vec()))
                } else {
                    Some((lk, lv))
                }
            }
            (Some((ok, ov)), None) => Some((ok.to_vec(), ov.to_vec())),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    pub(crate) fn prev_merged_le(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        max_key: &[u8],
        inclusive: bool,
        store: &dyn SstChunkStore,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let overlay_prev: Option<(&[u8], &[u8])> = self.overlay.cf_map(cf_id).and_then(|map| {
            let upper = if inclusive {
                Bound::Included(max_key)
            } else {
                Bound::Excluded(max_key)
            };
            map.range::<[u8], _>((Bound::Included(prefix), upper))
                .rev()
                .find_map(|(k, v)| {
                    if !k.starts_with(prefix) {
                        return None;
                    }
                    match v {
                        OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                        OverlayEntry::Delete => None,
                    }
                })
        });

        let lsm_prev = if self.overlay.is_cf_dropped(cf_id) {
            None
        } else {
            let mut upper = max_key.to_vec();
            let mut inc = inclusive;
            loop {
                let candidate = if inc {
                    let mut gt = upper.clone();
                    gt.push(0x00);
                    drive_cursor_op(&mut self.lsm, cf_id, store, |c| c.seek_lt(&gt))
                } else {
                    drive_cursor_op(&mut self.lsm, cf_id, store, |c| c.seek_lt(&upper))
                }
                .map_err(LimboError::InternalError)?;
                match candidate {
                    None => break None,
                    Some((k, v)) => {
                        if !k.starts_with(prefix) {
                            break None;
                        }
                        if self.overlay.get(cf_id, &k).is_some() {
                            upper = k;
                            inc = false;
                            continue;
                        }
                        break Some((k, v));
                    }
                }
            }
        };

        Ok(match (overlay_prev, lsm_prev) {
            (Some((ok, ov)), Some((lk, lv))) => {
                if ok >= lk.as_slice() {
                    Some((ok.to_vec(), ov.to_vec()))
                } else {
                    Some((lk, lv))
                }
            }
            (Some((ok, ov)), None) => Some((ok.to_vec(), ov.to_vec())),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    pub(crate) fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
        let mut end = prefix.to_vec();
        while let Some(last) = end.last_mut() {
            if *last < 0xFF {
                *last += 1;
                return Some(end);
            }
            end.pop();
        }
        None
    }

    pub(crate) fn last_merged(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        store: &dyn SstChunkStore,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if let Some(end) = Self::prefix_end(prefix) {
            self.prev_merged_le(cf_id, prefix, &end, false, store)
        } else {
            let overlay_last: Option<(&[u8], &[u8])> = self.overlay.cf_map(cf_id).and_then(|map| {
                map.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
                    .rev()
                    .find_map(|(k, v)| match v {
                        OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                        OverlayEntry::Delete => None,
                    })
            });
            let lsm_last = if self.overlay.is_cf_dropped(cf_id) {
                None
            } else {
                let mut probe = drive_cursor_op(&mut self.lsm, cf_id, store, |c| c.last())
                    .map_err(LimboError::InternalError)?;
                loop {
                    match probe {
                        None => break None,
                        Some((k, v)) => {
                            if !k.starts_with(prefix) {
                                break None;
                            }
                            if self.overlay.get(cf_id, &k).is_some() {
                                probe = drive_cursor_op(&mut self.lsm, cf_id, store, |c| {
                                    c.seek_lt(&k)
                                })
                                .map_err(LimboError::InternalError)?;
                                continue;
                            }
                            break Some((k, v));
                        }
                    }
                }
            };
            Ok(match (overlay_last, lsm_last) {
                (Some((ok, ov)), Some((lk, lv))) => {
                    if ok >= lk.as_slice() {
                        Some((ok.to_vec(), ov.to_vec()))
                    } else {
                        Some((lk, lv))
                    }
                }
                (Some((ok, ov)), None) => Some((ok.to_vec(), ov.to_vec())),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            })
        }
    }

    pub(crate) fn clear_table_locked(
        &mut self,
        root_page: i64,
        store: &dyn SstChunkStore,
    ) -> Result<()> {
        let binding = self.bindings.get(&root_page).cloned().ok_or_else(|| {
            LimboError::InternalError(format!(
                "unregistered root_page {root_page} in clear_table"
            ))
        })?;
        let cf_id = binding.cf_id;
        let prefix = binding.full_prefix();
        let mut keys_to_delete = Vec::new();
        let mut next_key = prefix.clone();
        loop {
            let entry = self.next_merged_ge(cf_id, &prefix, &next_key, store)?;
            let Some((k, _)) = entry else {
                break;
            };
            next_key = k.clone();
            next_key.push(0x00);
            keys_to_delete.push(k);
        }
        for k in keys_to_delete {
            self.overlay.delete(cf_id, k);
        }
        Ok(())
    }
}

/// `turso_core::RowStorageEngine` implementation backed by `morze-lsm`.
pub struct MorzeRowEngine {
    pub(crate) state: Arc<Mutex<EngineState>>,
    pub(crate) store: Arc<dyn SstChunkStore>,
    pub(crate) wal_sink: Arc<dyn WalSink>,
}

impl MorzeRowEngine {
    pub fn new(
        config: LsmConfig,
        store: Arc<dyn SstChunkStore>,
        wal_sink: Arc<dyn WalSink>,
    ) -> Self {
        Self {
            state: Arc::new(Mutex::new(EngineState::new(config))),
            store,
            wal_sink,
        }
    }

    pub fn in_memory() -> Self {
        Self::new(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            Arc::new(InMemoryWalSink::new()),
        )
    }

    pub fn set_pager(&self, pager: Arc<Pager>) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.pager = Some(pager);
    }

    pub fn register_binding(&self, root_page: i64, binding: TableBinding) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.bindings.insert(root_page, binding);
    }

    pub fn set_pending_flags(&self, flags: u16) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.pending_flags |= flags;
    }

    pub fn replay_wal(
        &self,
        frames: &[&[u8]],
        checkpoint_lsn: u64,
        tolerate_corrupt_tail: bool,
    ) -> Result<ReplaySummary> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        let summary = replay_frames_into_lsm(
            &mut guard.lsm,
            frames,
            checkpoint_lsn,
            tolerate_corrupt_tail,
        )
        .map_err(|e| LimboError::InternalError(e.to_string()))?;
        if summary.last_tx_seq >= guard.next_tx_seq {
            guard.next_tx_seq = summary.last_tx_seq.saturating_add(1);
        }
        Ok(summary)
    }

    pub fn manifest_bytes(&self) -> Result<Vec<u8>> {
        let guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        Ok(guard.lsm.manifest().encode())
    }
}

impl RowStorageEngine for MorzeRowEngine {
    fn open_cursor(
        &self,
        root_page: i64,
        is_index: bool,
        _writable: bool,
        _num_columns: usize,
        has_rowid: bool,
    ) -> Result<Box<dyn CursorTrait>> {
        let binding = {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
            guard.get_or_register_binding(root_page, is_index, has_rowid)?
        };
        Ok(Box::new(MorzeLsmCursor::new(
            self.state.clone(),
            self.store.clone(),
            root_page,
            binding,
        )))
    }

    fn clear_table(&self, root_page: i64) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        guard.clear_table_locked(root_page, self.store.as_ref())
    }

    fn savepoint(&self, action: SavepointAction) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        match action {
            SavepointAction::Begin(name) => {
                guard.overlay.begin_savepoint(name);
            }
            SavepointAction::Release(name) => {
                if !guard.overlay.release_savepoint(&name) {
                    return Err(LimboError::InternalError(format!(
                        "no such savepoint: {name}"
                    )));
                }
            }
            SavepointAction::RollbackTo(name) => {
                if !guard.overlay.rollback_to_savepoint(&name) {
                    return Err(LimboError::InternalError(format!(
                        "no such savepoint: {name}"
                    )));
                }
            }
            SavepointAction::BeginStmt => {
                guard.overlay.begin_stmt_savepoint();
            }
            SavepointAction::ReleaseStmt => {
                if !guard.overlay.release_stmt_savepoint() {
                    return Err(LimboError::InternalError(
                        "no active statement savepoint".to_string(),
                    ));
                }
            }
            SavepointAction::RollbackStmt => {
                if !guard.overlay.rollback_to_stmt_savepoint() {
                    return Err(LimboError::InternalError(
                        "no active statement savepoint".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn commit(&self) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        if guard.overlay.is_empty() && guard.pending_flags == 0 {
            return Ok(());
        }
        let tx_seq = guard.next_tx_seq;
        let flags = guard.pending_flags;
        let batch = guard.overlay.snapshot_to_wal_batch(tx_seq, flags);
        let frame = encode_batch(&batch).map_err(|e| LimboError::InternalError(e.to_string()))?;
        self.wal_sink
            .append(&frame)
            .map_err(LimboError::InternalError)?;
        TxnOverlay::apply_to_lsm(&batch, &mut guard.lsm);
        guard.overlay.clear();
        guard.pending_flags = 0;
        guard.next_tx_seq = tx_seq.saturating_add(1);
        Ok(())
    }

    fn rollback(&self) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        guard.overlay.clear();
        guard.pending_flags = 0;
        Ok(())
    }
}

/// Convenience handle bundling an in-memory `sqlite_schema` `Database` with a
/// [`MorzeRowEngine`].
pub struct MorzeDbLocal {
    pub db: Arc<Database>,
    pub conn: Arc<Connection>,
    pub engine: Arc<MorzeRowEngine>,
    pub wal_sink: Arc<InMemoryWalSink>,
    pub chunk_store: Arc<InMemoryChunkStore>,
}

impl MorzeDbLocal {
    pub fn open_in_memory() -> Result<Self> {
        let chunk_store = Arc::new(InMemoryChunkStore::new());
        let wal_sink = Arc::new(InMemoryWalSink::new());
        let engine = Arc::new(MorzeRowEngine::new(
            LsmConfig::default(),
            chunk_store.clone(),
            wal_sink.clone(),
        ));
        let io = Arc::new(MemoryIO::new());
        let options = OpenOptions::new(Arc::new(SqliteDialect));
        let db = Database::open_with_row_engine(io, ":memory:", options, engine.clone())?;
        let conn = db.connect()?;
        engine.set_pager(conn.get_pager());
        Ok(Self {
            db,
            conn,
            engine,
            wal_sink,
            chunk_store,
        })
    }

    pub fn execute(&self, sql: &str) -> Result<()> {
        let mut runner = self.conn.query_runner(sql.as_bytes());
        while let Some(res) = runner.next() {
            if let Some(mut stmt) = res? {
                stmt.run_ignore_rows()?;
            }
        }
        Ok(())
    }

    pub fn query_rows(&self, sql: &str) -> Result<Vec<Vec<turso_core::Value>>> {
        let mut stmt = self.conn.prepare(sql)?;
        let mut rows = Vec::new();
        stmt.run_with_row_callback(|row| {
            rows.push(row.get_values().cloned().collect());
            Ok(())
        })?;
        Ok(rows)
    }

    /// Execute a query and return `(column_names, rows)`.
    pub fn query_rows_with_columns(
        &self,
        sql: &str,
    ) -> Result<(Vec<String>, Vec<Vec<turso_core::Value>>)> {
        let mut stmt = self.conn.prepare(sql)?;
        let cols: Vec<String> = (0..stmt.num_columns())
            .map(|i| stmt.get_column_name(i).into_owned())
            .collect();
        let mut rows = Vec::new();
        stmt.run_with_row_callback(|row| {
            rows.push(row.get_values().cloned().collect());
            Ok(())
        })?;
        Ok((cols, rows))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_core::types::{IOResult, ImmutableRecord, SeekKey, SeekOp, SeekResult};
    use turso_core::{BTreeKey, Value};

    fn done<T>(res: IOResult<T>) -> T {
        match res {
            IOResult::Done(v) => v,
            IOResult::IO(_) => panic!("expected synchronous IOResult::Done"),
        }
    }

    #[test]
    fn multiple_flushed_ssts_cursor_seek_next_prev_delete() {
        let store = Arc::new(InMemoryChunkStore::new());
        let wal = Arc::new(InMemoryWalSink::new());
        let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), wal);
        let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();

        // Flush 3 separate L0 SSTs into the chunk store so subsequent cursor
        // operations must drive NeedMeta/NeedBlock loops.
        for (idx, rowids) in [[1i64, 4, 7], [2, 5, 8], [3, 6, 9]].iter().enumerate() {
            for &rowid in rowids {
                let rec = ImmutableRecord::from_values(&[Value::from_i64(rowid * 10)], 1).unwrap();
                done(
                    cur.insert(&BTreeKey::TableRowId((rowid, Some(&rec))))
                        .unwrap(),
                );
            }
            engine.commit().unwrap();
            let mut guard = engine.state.lock().unwrap();
            guard.lsm.freeze_memtable();
            let chunk_id = 100 + idx as u64;
            let (meta, bytes) = guard.lsm.build_l0_sst(chunk_id).expect("build l0 sst");
            store.put_chunk(meta.chunk_id.into(), bytes).unwrap();
            guard.lsm.commit_flush(meta, (idx as u64 + 1) * 10);
        }

        // Verify seek, next, prev, delete across the 3 flushed SSTs.
        assert_eq!(done(cur.count().unwrap()), 9);
        let res = done(
            cur.seek(SeekKey::TableRowId(5), SeekOp::GE { eq_only: true })
                .unwrap(),
        );
        assert!(matches!(res, SeekResult::Found));
        assert_eq!(done(cur.rowid().unwrap()), Some(5));

        done(cur.next().unwrap());
        assert_eq!(done(cur.rowid().unwrap()), Some(6));

        done(cur.prev().unwrap());
        assert_eq!(done(cur.rowid().unwrap()), Some(5));

        done(cur.delete().unwrap());
        done(cur.next().unwrap());
        assert_eq!(done(cur.rowid().unwrap()), Some(6));

        done(cur.prev().unwrap());
        assert_eq!(done(cur.rowid().unwrap()), Some(4));
    }
}
