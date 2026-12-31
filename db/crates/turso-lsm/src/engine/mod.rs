//! Shared engine state, bindings, and single-lane / mutex state access wrappers.

mod cursor_ops;
mod handles;
mod tx_ops;

use std::cell::UnsafeCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine};
use turso_core::{Connection, LimboError, Numeric, Pager, Result, ValueRef};

use crate::memcmp::{encoded_key_prefix_len_with_specs, KeySpec};
use crate::overlay::TxnOverlay;
use crate::wal::RESP_EXEC;

pub use handles::{LaneDbHandle, LaneRowEngine, MorzeDbLocal, MorzeRowEngine};

/// Strict storage class enforced on non-NULL column values written to user tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ColumnType {
    Int,
    Real,
    Text,
    Blob,
}

/// Physical key layout for a table or index binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum KeyLayout {
    /// Leading 2-byte big-endian `table_id` prefix: `key_prefix || table_id || encode(pk)`.
    #[default]
    Prefixed,
    /// Interleaved layout placing `table_id` immediately after `parent_pk_cols`
    /// memcomparable key columns: `key_prefix || encode(parent_pk) || table_id || encode(child_pk)`.
    Interleaved { parent_pk_cols: usize },
}

/// Physical mapping for a SQL table or index `root_page`.
#[derive(Debug, Clone)]
pub struct TableBinding {
    pub cf_id: u32,
    pub key_prefix: Vec<u8>,
    pub table_id: u16,
    pub is_index: bool,
    pub has_rowid: bool,
    pub key_specs: Vec<KeySpec>,
    pub col_types: Vec<ColumnType>,
    pub key_layout: KeyLayout,
}

impl TableBinding {
    /// Full physical scan prefix shared by all rows under this binding.
    ///
    /// - For [`KeyLayout::Prefixed`]: `key_prefix || table_id (u16 BE)`.
    /// - For [`KeyLayout::Interleaved`]: `key_prefix` (callers filter by
    ///   [`Self::matches_key`] since sibling tables share the leading parent PK).
    pub fn full_prefix(&self) -> Vec<u8> {
        match self.key_layout {
            KeyLayout::Prefixed => {
                let mut out = Vec::with_capacity(self.key_prefix.len() + 2);
                out.extend_from_slice(&self.key_prefix);
                out.extend_from_slice(&self.table_id.to_be_bytes());
                out
            }
            KeyLayout::Interleaved { .. } => self.key_prefix.clone(),
        }
    }

    /// Return `true` if `key` belongs to this binding's table.
    pub fn matches_key(&self, key: &[u8]) -> bool {
        match self.key_layout {
            KeyLayout::Prefixed => {
                if key.len() < self.key_prefix.len() + 2 {
                    return false;
                }
                key.starts_with(&self.key_prefix)
                    && key[self.key_prefix.len()..self.key_prefix.len() + 2]
                        == self.table_id.to_be_bytes()
            }
            KeyLayout::Interleaved { parent_pk_cols } => {
                if !key.starts_with(&self.key_prefix) {
                    return false;
                }
                let rest = &key[self.key_prefix.len()..];
                let Ok(parent_len) =
                    encoded_key_prefix_len_with_specs(rest, parent_pk_cols, &self.key_specs)
                else {
                    return false;
                };
                rest.len() >= parent_len + 2
                    && rest[parent_len..parent_len + 2] == self.table_id.to_be_bytes()
            }
        }
    }

    /// Return `true` if inserts under this binding must validate declared strict column types.
    #[inline]
    pub fn needs_strict_type_check(&self) -> bool {
        self.cf_id != 0 && !self.is_index && !self.col_types.is_empty()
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
            col_types: Vec::new(),
            key_layout: KeyLayout::Prefixed,
        })
    }
}

/// Point-in-time snapshot of committed `ClearPrefix` masks and their
/// monotonic generation counters for safe off-lane tombstone materialization
/// and concurrent-clear-preserving pruning.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClearedPrefixesSnapshot {
    /// `cf_id -> prefix -> (clear_gen, keys_written_after_clear)`.
    pub entries: BTreeMap<u32, BTreeMap<Vec<u8>, (u64, BTreeSet<Vec<u8>>)>>,
    /// Per-CF drop generation recorded when the snapshot was taken.
    pub cf_drop_gens: BTreeMap<u32, u64>,
}

impl ClearedPrefixesSnapshot {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Shared mutable engine state wrapped by either [`MutexState`] or [`LaneState`].
pub struct EngineState {
    pub(crate) lsm: LsmEngine,
    pub(crate) overlay: TxnOverlay,
    pub(crate) bindings: BTreeMap<i64, TableBinding>,
    /// Whether `open_cursor` may synthesize a default CF-0 binding for an
    /// unregistered `root_page`. Production engines leave this `false`
    /// (fail-closed); standalone in-memory SQL handles opt in explicitly.
    pub(crate) auto_register_bindings: bool,
    /// Single-use binding consumed when `CREATE INDEX` allocates and backfills
    /// a new index `root_page` inside a single statement execution.
    pub(crate) pending_index_binding: Option<TableBinding>,
    pub(crate) cf_memtable_bytes: BTreeMap<u32, usize>,
    /// Per-CF cleared-prefix masks (`cf_id -> prefix -> keys written after clear`).
    ///
    /// Materialized into SST tombstones on flush/checkpoint and pruned by
    /// matching generation in [`EngineState::prune_flushed_cleared_prefixes`].
    pub(crate) cleared_prefixes: BTreeMap<u32, BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>>,
    /// Monotonic counter assigned to each committed or replayed `ClearPrefix`.
    pub(crate) next_clear_gen: u64,
    /// Sibling generation map (`(cf_id, prefix) -> clear_gen`) paired with
    /// [`Self::cleared_prefixes`].
    pub(crate) cleared_prefix_gens: BTreeMap<(u32, Vec<u8>), u64>,
    /// Monotonic counter incremented on every committed or replayed `DropCf`.
    pub(crate) next_cf_drop_gen: u64,
    /// Per-CF drop generation map used to detect drop+recreate across flushes.
    pub(crate) cf_drop_gens: BTreeMap<u32, u64>,
    pub(crate) next_tx_seq: u64,
    pub(crate) pending_flags: u16,
    pub(crate) pending_response_kind: u8,
    pub(crate) pending_client_instance_id: u64,
    pub(crate) pending_request_id: u64,
    pub(crate) pending_rows_affected: u64,
    pub(crate) mutation_epoch: u64,
    pub(crate) pager: Option<Arc<Pager>>,
    /// Optional shard key range `[low_key, high_key)` enforced on non-system,
    /// non-index row writes. An empty bound means unbounded on that side.
    pub(crate) shard_key_range: Option<(Vec<u8>, Vec<u8>)>,
}

impl EngineState {
    pub(crate) fn new(config: LsmConfig) -> Self {
        Self {
            lsm: LsmEngine::new(config),
            overlay: TxnOverlay::new(),
            bindings: BTreeMap::new(),
            auto_register_bindings: false,
            pending_index_binding: None,
            cf_memtable_bytes: BTreeMap::new(),
            cleared_prefixes: BTreeMap::new(),
            next_clear_gen: 0,
            cleared_prefix_gens: BTreeMap::new(),
            next_cf_drop_gen: 0,
            cf_drop_gens: BTreeMap::new(),
            next_tx_seq: 1,
            pending_flags: 0,
            pending_response_kind: RESP_EXEC,
            pending_client_instance_id: 0,
            pending_request_id: 0,
            pending_rows_affected: 0,
            mutation_epoch: 0,
            pager: None,
            shard_key_range: None,
        }
    }

    #[inline]
    pub(crate) fn bump_epoch(&mut self) {
        self.mutation_epoch = self.mutation_epoch.wrapping_add(1);
    }

    /// Rebuild and register per-CF [`crate::record_codec::SqliteRecordCodec`]
    /// instances on `self.lsm` from current non-index table bindings.
    pub(crate) fn rebuild_row_codecs_from_bindings(&mut self) {
        self.lsm.clear_cf_row_codecs();
        let cf_ids: BTreeSet<u32> = self
            .bindings
            .values()
            .filter(|b| !b.is_index && !b.col_types.is_empty())
            .map(|b| b.cf_id)
            .collect();
        for cf_id in cf_ids {
            if let Some(codec) =
                crate::record_codec::SqliteRecordCodec::from_bindings(cf_id, self.bindings.values())
            {
                self.lsm.register_cf_row_codec(cf_id, Arc::new(codec));
            }
        }
    }

    pub(crate) fn record_clear_gen(&mut self, cf_id: u32, prefix: Vec<u8>) {
        self.next_clear_gen = self.next_clear_gen.wrapping_add(1).max(1);
        let gen = self.next_clear_gen;
        self.cleared_prefix_gens.insert((cf_id, prefix), gen);
    }

    pub(crate) fn remove_clear_gens_for_cf(&mut self, cf_id: u32) {
        self.cleared_prefix_gens.retain(|(c, _), _| *c != cf_id);
        self.next_cf_drop_gen = self.next_cf_drop_gen.wrapping_add(1).max(1);
        self.cf_drop_gens.insert(cf_id, self.next_cf_drop_gen);
    }

    pub(crate) fn snapshot_cleared_prefixes(&self) -> ClearedPrefixesSnapshot {
        let mut entries: BTreeMap<u32, BTreeMap<Vec<u8>, (u64, BTreeSet<Vec<u8>>)>> =
            BTreeMap::new();
        let mut cf_drop_gens: BTreeMap<u32, u64> = BTreeMap::new();
        for (&cf_id, cf_map) in &self.cleared_prefixes {
            let mut snap_cf = BTreeMap::new();
            for (prefix, live) in cf_map {
                let gen = self
                    .cleared_prefix_gens
                    .get(&(cf_id, prefix.clone()))
                    .copied()
                    .unwrap_or(0);
                snap_cf.insert(prefix.clone(), (gen, live.clone()));
            }
            if !snap_cf.is_empty() {
                cf_drop_gens.insert(cf_id, self.cf_drop_gens.get(&cf_id).copied().unwrap_or(0));
                entries.insert(cf_id, snap_cf);
            }
        }
        ClearedPrefixesSnapshot {
            entries,
            cf_drop_gens,
        }
    }

    pub(crate) fn has_cf_been_dropped_since(
        &self,
        cf_id: u32,
        snap: &ClearedPrefixesSnapshot,
    ) -> bool {
        self.cf_drop_gens.get(&cf_id).copied().unwrap_or(0)
            != snap.cf_drop_gens.get(&cf_id).copied().unwrap_or(0)
    }

    pub(crate) fn prune_flushed_cleared_prefixes(&mut self, flushed: &ClearedPrefixesSnapshot) {
        for (&cf_id, prefixes) in &flushed.entries {
            for (prefix, (flushed_gen, _live)) in prefixes {
                let key = (cf_id, prefix.clone());
                let cur_gen = self.cleared_prefix_gens.get(&key).copied().unwrap_or(0);
                if cur_gen == *flushed_gen {
                    self.cleared_prefix_gens.remove(&key);
                    if let Some(cf_map) = self.cleared_prefixes.get_mut(&cf_id) {
                        cf_map.remove(prefix);
                        if cf_map.is_empty() {
                            self.cleared_prefixes.remove(&cf_id);
                        }
                    }
                }
            }
        }
        self.bump_epoch();
    }

    /// Return `true` if `key` in `cf_id` is masked by a committed or
    /// uncommitted `ClearPrefix` operation (and has not been re-inserted).
    #[inline]
    pub(crate) fn is_masked_in_lsm(&self, cf_id: u32, key: &[u8]) -> bool {
        if self.overlay.is_key_prefix_cleared(cf_id, key) {
            return true;
        }
        if let Some(cf_cleared) = self.cleared_prefixes.get(&cf_id) {
            for (prefix, live) in cf_cleared {
                if key.starts_with(prefix.as_slice()) && !live.contains(key) {
                    return true;
                }
            }
        }
        false
    }

    /// Return `true` if `cf_id` is exclusively owned by `root_page` and is not
    /// the default shared CF `0`.
    #[inline]
    pub(crate) fn is_exclusive_cf(&self, root_page: i64, cf_id: u32) -> bool {
        if cf_id == 0 {
            return false;
        }
        !self
            .bindings
            .iter()
            .any(|(&rp, b)| rp != root_page && b.cf_id == cf_id)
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
        if is_index {
            if let Some(binding) = self.pending_index_binding.take() {
                self.bindings.insert(root_page, binding.clone());
                return Ok(binding);
            }
        }
        if !self.auto_register_bindings {
            return Err(LimboError::InternalError(format!(
                "unregistered root_page {root_page}: register binding via sync_table_bindings before opening cursor"
            )));
        }
        let binding = TableBinding::default_for_root_page(root_page, is_index, has_rowid)?;
        self.bindings.insert(root_page, binding.clone());
        Ok(binding)
    }

    #[inline]
    pub(crate) fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
        morze_lsm::next_prefix(prefix)
    }

    /// Validate that a write to `key` under `binding` falls within the shard's
    /// configured `[low_key, high_key)` range.
    ///
    /// System metadata (`cf_id == 0`) and local secondary indexes (`is_index`)
    /// are exempt. Dedicated non-inlined CFs (`table_id == 0`) strip their
    /// 2-byte big-endian `0u16` prefix to match `split_manifest_with_cf_keys`.
    pub(crate) fn check_shard_key_range(
        &self,
        binding: &TableBinding,
        key: &[u8],
    ) -> Result<()> {
        let Some((ref low_key, ref high_key)) = self.shard_key_range else {
            return Ok(());
        };
        if binding.cf_id == 0 || binding.is_index {
            return Ok(());
        }
        if low_key.is_empty() && high_key.is_empty() {
            return Ok(());
        }
        let effective_key = match binding.key_layout {
            KeyLayout::Interleaved { .. } => key,
            KeyLayout::Prefixed if binding.table_id == 0 && key.len() >= 2 => &key[2..],
            KeyLayout::Prefixed => key,
        };
        let below_low = !low_key.is_empty() && effective_key < low_key.as_slice();
        let at_or_above_high = !high_key.is_empty() && effective_key >= high_key.as_slice();
        if below_low || at_or_above_high {
            return Err(LimboError::InternalError(
                "key out of shard range [low_key, high_key)".to_string(),
            ));
        }
        Ok(())
    }

    /// Enforce declared strict column types on a row record before writing.
    ///
    /// System metadata (`cf_id == 0`), secondary indexes (`is_index`), and
    /// tables without declared `col_types` are skipped. `NULL` is always
    /// permitted (including SQLite's `INTEGER PRIMARY KEY` placeholder).
    pub fn check_strict_row_types(
        binding: &TableBinding,
        values: &[ValueRef<'_>],
    ) -> Result<()> {
        if !binding.needs_strict_type_check() {
            return Ok(());
        }
        for (idx, val) in values.iter().enumerate() {
            let Some(&expected) = binding.col_types.get(idx) else {
                continue;
            };
            let ok = match (expected, val) {
                (_, ValueRef::Null) => true,
                (ColumnType::Int, ValueRef::Numeric(Numeric::Integer(_))) => true,
                (
                    ColumnType::Real,
                    ValueRef::Numeric(Numeric::Float(_)) | ValueRef::Numeric(Numeric::Integer(_)),
                ) => true,
                (ColumnType::Text, ValueRef::Text(_)) => true,
                (ColumnType::Blob, ValueRef::Blob(_)) => true,
                _ => false,
            };
            if !ok {
                let actual = match val {
                    ValueRef::Null => "NULL",
                    ValueRef::Numeric(Numeric::Integer(_)) => "INT",
                    ValueRef::Numeric(Numeric::Float(_)) => "REAL",
                    ValueRef::Text(_) => "TEXT",
                    ValueRef::Blob(_) => "BLOB",
                };
                return Err(LimboError::Constraint(format!(
                    "strict type mismatch on column {idx}: expected {expected:?}, got {actual}"
                )));
            }
        }
        Ok(())
    }
}

/// Abstract access to [`EngineState`] so [`crate::cursor::MorzeCursor`] runs
/// identically over mutex-guarded and lock-free single-lane engines.
pub trait StateAccess: Clone + Send + Sync + 'static {
    fn with_state<R>(&self, f: impl FnOnce(&EngineState) -> R) -> Result<R>;
    fn with_state_mut<R>(&self, f: impl FnOnce(&mut EngineState) -> R) -> Result<R>;
}

/// Mutex-guarded state handle backing [`MorzeRowEngine`] and [`crate::cursor::MorzeLsmCursor`].
#[derive(Clone)]
pub struct MutexState(pub(crate) Arc<Mutex<EngineState>>);

impl StateAccess for MutexState {
    fn with_state<R>(&self, f: impl FnOnce(&EngineState) -> R) -> Result<R> {
        let guard = self
            .0
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        Ok(f(&guard))
    }

    fn with_state_mut<R>(&self, f: impl FnOnce(&mut EngineState) -> R) -> Result<R> {
        let mut guard = self
            .0
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        Ok(f(&mut guard))
    }
}

pub(crate) struct LaneStateCell {
    pub(crate) state: UnsafeCell<EngineState>,
    pub(crate) in_use: UnsafeCell<bool>,
}

// SAFETY: `LaneRowEngine::new` requires callers to keep the engine and all
// derived `LaneState` handles strictly on a single owning lane thread.
unsafe impl Send for LaneStateCell {}
// SAFETY: `LaneRowEngine::new` forbids cross-thread sharing; `Sync` only
// satisfies `turso_core::RowStorageEngine: Send + Sync`.
unsafe impl Sync for LaneStateCell {}

struct ReentrancyGuard<'a>(&'a UnsafeCell<bool>);

impl Drop for ReentrancyGuard<'_> {
    fn drop(&mut self) {
        // SAFETY: Strictly single-threaded lane ownership.
        unsafe {
            *self.0.get() = false;
        }
    }
}

/// Lock-free single-lane state handle backing [`LaneRowEngine`] and
/// [`crate::cursor::LaneLsmCursor`].
#[derive(Clone)]
pub struct LaneState(pub(crate) Arc<LaneStateCell>);

impl StateAccess for LaneState {
    fn with_state<R>(&self, f: impl FnOnce(&EngineState) -> R) -> Result<R> {
        // SAFETY: Strictly single-threaded lane ownership; `assert!` enforces
        // non-re-entrancy in both debug and release builds.
        unsafe {
            assert!(
                !*self.0.in_use.get(),
                "re-entrant borrow of LaneRowEngine state"
            );
            *self.0.in_use.get() = true;
            let _guard = ReentrancyGuard(&self.0.in_use);
            let state_ref = &*self.0.state.get();
            Ok(f(state_ref))
        }
    }

    fn with_state_mut<R>(&self, f: impl FnOnce(&mut EngineState) -> R) -> Result<R> {
        // SAFETY: Strictly single-threaded lane ownership; `assert!` enforces
        // non-re-entrancy in both debug and release builds.
        unsafe {
            assert!(
                !*self.0.in_use.get(),
                "re-entrant mutable borrow of LaneRowEngine state"
            );
            *self.0.in_use.get() = true;
            let _guard = ReentrancyGuard(&self.0.in_use);
            let state_ref = &mut *self.0.state.get();
            Ok(f(state_ref))
        }
    }
}

/// Configure a cooperative VDBE step budget on `conn` via `turso_core`'s
/// built-in progress handler. When a query crosses `max_vm_steps`, execution
/// interrupts cleanly with `LimboError::Interrupt`.
pub fn set_max_vm_steps(conn: &Connection, max_vm_steps: Option<u64>) {
    match max_vm_steps {
        Some(limit) if limit > 0 => conn.set_progress_handler(limit, Some(Box::new(|| true))),
        _ => conn.set_progress_handler(0, None),
    }
}
