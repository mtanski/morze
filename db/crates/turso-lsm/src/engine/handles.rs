//! Public engine and standalone DB handle types (`MorzeRowEngine`,
//! `LaneRowEngine`, `MorzeDbLocal`, `LaneDbHandle`).

use std::cell::UnsafeCell;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest};
use turso_core::{
    Connection, CursorTrait, Database, DatabaseOpts, MemoryIO, OpenOptions, Pager, Result,
    RowStorageEngine, SavepointAction, SqliteDialect,
};

use super::{
    set_max_vm_steps, ClearedPrefixesSnapshot, EngineState, LaneState, LaneStateCell, MutexState,
    StateAccess, TableBinding,
};
use crate::async_io::AsyncSstIo;
use crate::cursor::{LaneLsmCursor, MorzeLsmCursor};
use crate::store::{InMemoryChunkStore, InMemoryWalSink, SstChunkStore, WalSink};
use crate::wal::{DedupeEntry, ReplaySummary, RESP_EXEC};

/// Mutex-guarded `turso_core::RowStorageEngine` implementation backed by
/// `morze-lsm` + `TxnOverlay`.
pub struct MorzeRowEngine {
    pub(crate) state: Arc<Mutex<EngineState>>,
    pub(crate) store: Arc<dyn SstChunkStore>,
    pub(crate) wal_sink: Arc<dyn WalSink>,
    pub(crate) async_io: Option<Arc<dyn AsyncSstIo>>,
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
            async_io: None,
        }
    }

    pub fn with_async_io(mut self, async_io: Arc<dyn AsyncSstIo>) -> Self {
        self.async_io = Some(async_io);
        self
    }

    pub fn set_async_io(&mut self, async_io: Option<Arc<dyn AsyncSstIo>>) {
        self.async_io = async_io;
    }

    pub fn in_memory() -> Self {
        Self::new(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            Arc::new(InMemoryWalSink::new()),
        )
    }

    pub fn set_auto_register_bindings(&self, enabled: bool) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.auto_register_bindings = enabled;
    }

    pub fn set_pending_index_binding(&self, binding: Option<TableBinding>) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.pending_index_binding = binding;
    }

    pub fn set_max_tx_bytes(&self, max_tx_bytes: usize) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.overlay.set_max_tx_bytes(max_tx_bytes);
    }

    pub fn set_pager(&self, pager: Arc<Pager>) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.pager = Some(pager);
    }

    pub fn register_binding(&self, root_page: i64, binding: TableBinding) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.bindings.insert(root_page, binding);
        guard.rebuild_row_codecs_from_bindings();
    }

    pub fn replace_bindings(&self, bindings: BTreeMap<i64, TableBinding>) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.bindings = bindings;
        guard.rebuild_row_codecs_from_bindings();
        guard.bump_epoch();
    }

    pub fn set_pending_flags(&self, flags: u16) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.pending_flags |= flags;
    }

    pub fn set_pending_commit_meta(
        &self,
        client_instance_id: u64,
        request_id: u64,
        rows_affected: u64,
    ) {
        self.set_pending_commit_meta_with_kind(
            client_instance_id,
            request_id,
            rows_affected,
            RESP_EXEC,
        );
    }

    pub fn set_pending_commit_meta_with_kind(
        &self,
        client_instance_id: u64,
        request_id: u64,
        rows_affected: u64,
        response_kind: u8,
    ) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
        guard.pending_client_instance_id = client_instance_id;
        guard.pending_request_id = request_id;
        guard.pending_rows_affected = rows_affected;
        guard.pending_response_kind = response_kind;
    }

    pub fn replay_wal(
        &self,
        frames: &[&[u8]],
        checkpoint_lsn: u64,
        tolerate_corrupt_tail: bool,
    ) -> Result<ReplaySummary> {
        let (summary, _dedupe) =
            self.replay_wal_with_dedupe(frames, checkpoint_lsn, tolerate_corrupt_tail)?;
        Ok(summary)
    }

    pub fn replay_wal_with_dedupe(
        &self,
        frames: &[&[u8]],
        checkpoint_lsn: u64,
        tolerate_corrupt_tail: bool,
    ) -> Result<(ReplaySummary, Vec<DedupeEntry>)> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        guard.replay_wal_with_dedupe_state(frames, checkpoint_lsn, tolerate_corrupt_tail)
    }

    pub fn manifest_bytes(&self) -> Result<Vec<u8>> {
        let guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        Ok(guard.lsm.manifest().encode())
    }

    pub fn snapshot_cleared_prefixes(&self) -> Result<ClearedPrefixesSnapshot> {
        let guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        Ok(guard.snapshot_cleared_prefixes())
    }

    pub fn prune_flushed_cleared_prefixes(&self, flushed: &ClearedPrefixesSnapshot) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        guard.prune_flushed_cleared_prefixes(flushed);
        Ok(())
    }

    pub fn has_cf_been_dropped_since(
        &self,
        cf_id: u32,
        snap: &ClearedPrefixesSnapshot,
    ) -> Result<bool> {
        let guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        Ok(guard.has_cf_been_dropped_since(cf_id, snap))
    }

    pub fn has_cleared_prefixes(&self) -> Result<bool> {
        let guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        Ok(!guard.cleared_prefixes.is_empty())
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
                .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
            guard.get_or_register_binding(root_page, is_index, has_rowid)?
        };
        let cur = MorzeLsmCursor::new(
            MutexState(self.state.clone()),
            self.store.clone(),
            self.async_io.clone(),
            root_page,
            binding,
        );
        Ok(Box::new(cur))
    }

    fn clear_table(&self, root_page: i64) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        guard.clear_table_locked(root_page)
    }

    fn savepoint(&self, action: SavepointAction) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        guard.apply_savepoint(action)
    }

    fn commit(&self) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        guard.commit_with_sink(self.wal_sink.as_ref())
    }

    fn rollback(&self) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| turso_core::LimboError::InternalError("row engine lock poisoned".into()))?;
        guard.rollback_state();
        Ok(())
    }
}

/// Lock-free single-lane `turso_core::RowStorageEngine` implementation backed
/// by `UnsafeCell<EngineState>`.
///
/// # Safety
/// Must be created, accessed, and dropped on a single owning lane thread.
pub struct LaneRowEngine {
    pub(crate) state: LaneState,
    pub(crate) store: Arc<dyn SstChunkStore>,
    pub(crate) wal_sink: Arc<dyn WalSink>,
    pub(crate) async_io: Option<Arc<dyn AsyncSstIo>>,
}

impl LaneRowEngine {
    /// Create a new single-lane [`LaneRowEngine`].
    ///
    /// # Safety
    /// Caller MUST keep this engine and every derived handle strictly on a
    /// single owning lane thread.
    pub unsafe fn new(
        config: LsmConfig,
        store: Arc<dyn SstChunkStore>,
        wal_sink: Arc<dyn WalSink>,
    ) -> Self {
        Self {
            state: LaneState(Arc::new(LaneStateCell {
                state: UnsafeCell::new(EngineState::new(config)),
                in_use: UnsafeCell::new(false),
            })),
            store,
            wal_sink,
            async_io: None,
        }
    }

    pub fn with_async_io(mut self, async_io: Arc<dyn AsyncSstIo>) -> Self {
        self.async_io = Some(async_io);
        self
    }

    pub fn set_async_io(&mut self, async_io: Option<Arc<dyn AsyncSstIo>>) {
        self.async_io = async_io;
    }

    /// Create an in-memory single-lane [`LaneRowEngine`].
    ///
    /// # Safety
    /// Caller MUST keep this engine and every derived handle strictly on a
    /// single owning lane thread.
    pub unsafe fn in_memory() -> Self {
        Self::new(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            Arc::new(InMemoryWalSink::new()),
        )
    }

    pub fn set_auto_register_bindings(&self, enabled: bool) {
        let _ = self.state.with_state_mut(|s| {
            s.auto_register_bindings = enabled;
        });
    }

    pub fn set_max_tx_bytes(&self, max_tx_bytes: usize) {
        let _ = self.state.with_state_mut(|s| {
            s.overlay.set_max_tx_bytes(max_tx_bytes);
        });
    }

    pub fn set_shard_key_range(&self, low_key: Vec<u8>, high_key: Vec<u8>) {
        let _ = self.state.with_state_mut(|s| {
            if low_key.is_empty() && high_key.is_empty() {
                s.shard_key_range = None;
            } else {
                s.shard_key_range = Some((low_key, high_key));
            }
        });
    }

    pub fn set_pager(&self, pager: Arc<Pager>) {
        let _ = self.state.with_state_mut(|s| {
            s.pager = Some(pager);
        });
    }

    pub fn register_binding(&self, root_page: i64, binding: TableBinding) {
        let _ = self.state.with_state_mut(|s| {
            s.bindings.insert(root_page, binding);
            s.rebuild_row_codecs_from_bindings();
        });
    }

    pub fn replace_bindings(&self, bindings: BTreeMap<i64, TableBinding>) {
        let _ = self.state.with_state_mut(|s| {
            s.bindings = bindings;
            s.rebuild_row_codecs_from_bindings();
            s.bump_epoch();
        });
    }

    pub fn set_pending_index_binding(&self, binding: Option<TableBinding>) {
        let _ = self.state.with_state_mut(|s| {
            s.pending_index_binding = binding;
        });
    }

    pub fn set_pending_flags(&self, flags: u16) {
        let _ = self.state.with_state_mut(|s| {
            s.pending_flags |= flags;
        });
    }

    pub fn set_pending_commit_meta(
        &self,
        client_instance_id: u64,
        request_id: u64,
        rows_affected: u64,
    ) {
        self.set_pending_commit_meta_with_kind(
            client_instance_id,
            request_id,
            rows_affected,
            RESP_EXEC,
        );
    }

    pub fn set_pending_commit_meta_with_kind(
        &self,
        client_instance_id: u64,
        request_id: u64,
        rows_affected: u64,
        response_kind: u8,
    ) {
        let _ = self.state.with_state_mut(|s| {
            s.pending_client_instance_id = client_instance_id;
            s.pending_request_id = request_id;
            s.pending_rows_affected = rows_affected;
            s.pending_response_kind = response_kind;
        });
    }

    pub fn replay_wal(
        &self,
        frames: &[&[u8]],
        checkpoint_lsn: u64,
        tolerate_corrupt_tail: bool,
    ) -> Result<ReplaySummary> {
        let (summary, _dedupe) =
            self.replay_wal_with_dedupe(frames, checkpoint_lsn, tolerate_corrupt_tail)?;
        Ok(summary)
    }

    pub fn replay_wal_with_dedupe(
        &self,
        frames: &[&[u8]],
        checkpoint_lsn: u64,
        tolerate_corrupt_tail: bool,
    ) -> Result<(ReplaySummary, Vec<DedupeEntry>)> {
        self.state.with_state_mut(|s| {
            s.replay_wal_with_dedupe_state(frames, checkpoint_lsn, tolerate_corrupt_tail)
        })?
    }

    pub fn manifest_bytes(&self) -> Result<Vec<u8>> {
        self.state.with_state(|s| s.lsm.manifest().encode())
    }

    pub fn with_lsm<R>(&self, f: impl FnOnce(&LsmEngine) -> R) -> Result<R> {
        self.state.with_state(|s| f(&s.lsm))
    }

    pub fn with_lsm_mut<R>(&self, f: impl FnOnce(&mut LsmEngine) -> R) -> Result<R> {
        self.state.with_state_mut(|s| {
            let out = f(&mut s.lsm);
            s.bump_epoch();
            out
        })
    }

    pub fn with_lsm_mut_no_bump<R>(&self, f: impl FnOnce(&mut LsmEngine) -> R) -> Result<R> {
        self.state.with_state_mut(|s| f(&mut s.lsm))
    }

    pub fn install_manifest(&self, manifest: LsmManifest) -> Result<()> {
        self.state.with_state_mut(|s| {
            let cfg = s.lsm.config().clone();
            s.lsm = LsmEngine::open(cfg, manifest);
            s.rebuild_row_codecs_from_bindings();
            s.overlay.clear();
            s.cf_memtable_bytes.clear();
            s.cleared_prefixes.clear();
            s.cleared_prefix_gens.clear();
            s.cf_drop_gens.clear();
            s.pending_flags = 0;
            s.pending_response_kind = RESP_EXEC;
            s.pending_client_instance_id = 0;
            s.pending_request_id = 0;
            s.pending_rows_affected = 0;
            s.bump_epoch();
        })
    }

    pub fn replace_manifest_preserve_memtables(&self, manifest: LsmManifest) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.lsm.replace_manifest_preserve_memtables(manifest);
            s.bump_epoch();
        })
    }

    pub fn lsm_memtable_bytes(&self) -> Result<usize> {
        self.state.with_state(|s| {
            s.cf_memtable_bytes
                .keys()
                .copied()
                .fold(0usize, |acc, cf_id| acc.saturating_add(s.lsm.memtable_bytes(cf_id)))
        })
    }

    pub fn stage_system_put(&self, cf_id: u32, key: Vec<u8>, val: Vec<u8>) -> Result<()> {
        self.state.with_state_mut(|s| -> Result<()> {
            s.overlay
                .try_put(cf_id, key, val)
                .map_err(|e| turso_core::LimboError::InternalError(e.to_string()))?;
            s.bump_epoch();
            Ok(())
        })?
    }

    pub fn stage_system_delete(&self, cf_id: u32, key: Vec<u8>) -> Result<()> {
        self.state.with_state_mut(|s| -> Result<()> {
            s.overlay
                .try_delete(cf_id, key)
                .map_err(|e| turso_core::LimboError::InternalError(e.to_string()))?;
            s.bump_epoch();
            Ok(())
        })?
    }

    pub fn drop_cf_in_overlay(&self, cf_id: u32) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.overlay.drop_cf(cf_id);
            s.bump_epoch();
        })
    }

    pub fn clear_bindings(&self) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.bindings.clear();
        })
    }

    pub fn next_tx_seq(&self) -> Result<u64> {
        self.state.with_state(|s| s.next_tx_seq)
    }

    pub fn set_next_tx_seq(&self, seq: u64) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.next_tx_seq = seq;
        })
    }

    pub fn drain_overlay_is_empty(&self) -> Result<bool> {
        self.state.with_state(|s| s.overlay.is_empty())
    }

    pub fn dirty_cf_ids(&self) -> Result<Vec<u32>> {
        self.state
            .with_state(|s| s.cf_memtable_bytes.keys().copied().collect())
    }

    pub fn reset_cf_memtable_bytes(&self, cf_id: u32) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.cf_memtable_bytes.remove(&cf_id);
        })
    }

    pub fn snapshot_cleared_prefixes(&self) -> Result<ClearedPrefixesSnapshot> {
        self.state.with_state(|s| s.snapshot_cleared_prefixes())
    }

    pub fn prune_flushed_cleared_prefixes(&self, flushed: &ClearedPrefixesSnapshot) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.prune_flushed_cleared_prefixes(flushed);
        })
    }

    pub fn has_cf_been_dropped_since(
        &self,
        cf_id: u32,
        snap: &ClearedPrefixesSnapshot,
    ) -> Result<bool> {
        self.state
            .with_state(|s| s.has_cf_been_dropped_since(cf_id, snap))
    }

    pub fn has_cleared_prefixes(&self) -> Result<bool> {
        self.state.with_state(|s| !s.cleared_prefixes.is_empty())
    }
}

impl RowStorageEngine for LaneRowEngine {
    fn open_cursor(
        &self,
        root_page: i64,
        is_index: bool,
        _writable: bool,
        _num_columns: usize,
        has_rowid: bool,
    ) -> Result<Box<dyn CursorTrait>> {
        let binding = self
            .state
            .with_state_mut(|s| s.get_or_register_binding(root_page, is_index, has_rowid))??;
        let cur = LaneLsmCursor::new(
            self.state.clone(),
            self.store.clone(),
            self.async_io.clone(),
            root_page,
            binding,
        );
        Ok(Box::new(cur))
    }

    fn clear_table(&self, root_page: i64) -> Result<()> {
        self.state
            .with_state_mut(|s| s.clear_table_locked(root_page))?
    }

    fn savepoint(&self, action: SavepointAction) -> Result<()> {
        self.state.with_state_mut(|s| s.apply_savepoint(action))?
    }

    fn commit(&self) -> Result<()> {
        self.state
            .with_state_mut(|s| s.commit_with_sink(self.wal_sink.as_ref()))?
    }

    fn rollback(&self) -> Result<()> {
        self.state.with_state_mut(|s| s.rollback_state())
    }
}

/// Shared inner state of [`LaneDbHandle`].
pub struct LaneDbInner {
    pub db: Arc<Database>,
    pub conn: Arc<Connection>,
    pub engine: Arc<LaneRowEngine>,
    pub chunk_store: Arc<dyn SstChunkStore>,
    pub wal_sink: Arc<dyn WalSink>,
}

/// Convenience handle bundling an in-memory `sqlite_schema` `Database` with a
/// lock-free single-lane [`LaneRowEngine`].
///
/// Cloning performs a single `Arc::clone`.
///
/// # Safety
/// Must be created, used, and dropped on a single owning lane thread.
#[derive(Clone)]
pub struct LaneDbHandle {
    inner: Arc<LaneDbInner>,
}

impl std::ops::Deref for LaneDbHandle {
    type Target = LaneDbInner;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl LaneDbHandle {
    /// Wrap pre-constructed components into a single-`Arc` [`LaneDbHandle`].
    pub fn from_parts(
        db: Arc<Database>,
        conn: Arc<Connection>,
        engine: Arc<LaneRowEngine>,
        chunk_store: Arc<dyn SstChunkStore>,
        wal_sink: Arc<dyn WalSink>,
    ) -> Self {
        Self {
            inner: Arc::new(LaneDbInner {
                db,
                conn,
                engine,
                chunk_store,
                wal_sink,
            }),
        }
    }

    /// # Safety
    /// Caller MUST keep this handle strictly on a single owning lane thread.
    pub unsafe fn open(
        config: LsmConfig,
        chunk_store: Arc<dyn SstChunkStore>,
        wal_sink: Arc<dyn WalSink>,
    ) -> Result<Self> {
        Self::open_with_opts(config, DatabaseOpts::default(), chunk_store, wal_sink)
    }

    /// # Safety
    /// Caller MUST keep this handle strictly on a single owning lane thread.
    pub unsafe fn open_with_opts(
        config: LsmConfig,
        opts: DatabaseOpts,
        chunk_store: Arc<dyn SstChunkStore>,
        wal_sink: Arc<dyn WalSink>,
    ) -> Result<Self> {
        let engine = Arc::new(LaneRowEngine::new(
            config,
            chunk_store.clone(),
            wal_sink.clone(),
        ));
        engine.set_auto_register_bindings(true);
        let io = Arc::new(MemoryIO::new());
        let options = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(opts);
        let db = Database::open_with_row_engine(io, ":memory:", options, engine.clone())?;
        let conn = db.connect()?;
        engine.set_pager(conn.get_pager());
        Ok(Self::from_parts(db, conn, engine, chunk_store, wal_sink))
    }

    /// # Safety
    /// Caller MUST keep this handle strictly on a single owning lane thread.
    pub unsafe fn open_in_memory() -> Result<Self> {
        Self::open(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            Arc::new(InMemoryWalSink::new()),
        )
    }

    pub fn set_max_vm_steps(&self, max_vm_steps: Option<u64>) {
        set_max_vm_steps(&self.conn, max_vm_steps);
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

/// Convenience handle bundling an in-memory `sqlite_schema` `Database` with a
/// mutex-guarded [`MorzeRowEngine`].
pub struct MorzeDbLocal {
    pub db: Arc<Database>,
    pub conn: Arc<Connection>,
    pub engine: Arc<MorzeRowEngine>,
    pub wal_sink: Arc<InMemoryWalSink>,
    pub chunk_store: Arc<InMemoryChunkStore>,
}

impl MorzeDbLocal {
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with_opts(DatabaseOpts::default())
    }

    pub fn open_in_memory_with_opts(opts: DatabaseOpts) -> Result<Self> {
        let chunk_store = Arc::new(InMemoryChunkStore::new());
        let wal_sink = Arc::new(InMemoryWalSink::new());
        let engine = Arc::new(MorzeRowEngine::new(
            LsmConfig::default(),
            chunk_store.clone(),
            wal_sink.clone(),
        ));
        engine.set_auto_register_bindings(true);
        let io = Arc::new(MemoryIO::new());
        let options = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(opts);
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

    pub fn set_max_vm_steps(&self, max_vm_steps: Option<u64>) {
        set_max_vm_steps(&self.conn, max_vm_steps);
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
