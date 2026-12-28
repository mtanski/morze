//! `turso_core::storage::btree::CursorTrait` implementation backed by
//! `morze-lsm` + `TxnOverlay`.

use std::collections::VecDeque;
use std::sync::Arc;

use turso_core::types::{
    CollationSeq, IOResult, ImmutableRecord, ImmutableRecordRef, SeekKey, SeekOp, SeekResult,
};
use turso_core::{
    BTreeKey, CursorTrait, IndexInfo, LimboError, Pager, Register, Result, Value, ValueRef,
};

type IOResultOr<T> = std::result::Result<IOResult<T>, Box<LimboError>>;

use crate::engine::{EngineState, LaneState, MutexState, StateAccess, TableBinding};
use crate::memcmp::{decode_key, encode_col_into, Collation, KeyCol, KeySpec, OwnedKeyCol};
use crate::store::SstChunkStore;

const PREFETCH_BATCH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrefetchDir {
    None,
    Forward,
    Backward,
}

/// Generic cursor implementation parameterized by [`StateAccess`] so both
/// mutex-guarded [`MorzeLsmCursor`] and lock-free single-lane [`LaneLsmCursor`]
/// share one code path.
pub struct MorzeCursor<S: StateAccess> {
    state: S,
    store: Arc<dyn SstChunkStore>,
    root_page: i64,
    binding: TableBinding,
    prefix: Vec<u8>,
    current_key: Option<Vec<u8>>,
    key_buf: Vec<u8>,
    cached_record: Option<ImmutableRecord>,
    has_record: bool,
    null_flag: bool,
    index_info: Option<Arc<IndexInfo>>,
    index_key_specs: Vec<KeySpec>,
    last_deleted_key: Option<Vec<u8>>,
    prefetch: VecDeque<(Vec<u8>, Vec<u8>)>,
    batch_buf: Vec<(Vec<u8>, Vec<u8>)>,
    prefetch_dir: PrefetchDir,
    prefetch_epoch: u64,
}

/// Mutex-guarded cursor opened from [`crate::engine::MorzeRowEngine`].
pub type MorzeLsmCursor = MorzeCursor<MutexState>;

/// Lock-free single-lane cursor opened from [`crate::engine::LaneRowEngine`].
pub type LaneLsmCursor = MorzeCursor<LaneState>;

impl<S: StateAccess> MorzeCursor<S> {
    pub(crate) fn new(
        state: S,
        store: Arc<dyn SstChunkStore>,
        root_page: i64,
        binding: TableBinding,
    ) -> Self {
        let prefix = binding.full_prefix();
        Self {
            state,
            store,
            root_page,
            binding,
            prefix,
            current_key: None,
            key_buf: Vec::new(),
            cached_record: None,
            has_record: false,
            null_flag: false,
            index_info: None,
            index_key_specs: Vec::new(),
            last_deleted_key: None,
            prefetch: VecDeque::new(),
            batch_buf: Vec::with_capacity(PREFETCH_BATCH),
            prefetch_dir: PrefetchDir::None,
            prefetch_epoch: 0,
        }
    }

    #[inline]
    fn clear_prefetch(&mut self) {
        self.prefetch.clear();
        self.prefetch_dir = PrefetchDir::None;
    }

    fn set_current(&mut self, entry: Option<(Vec<u8>, Vec<u8>)>) {
        match entry {
            Some((k, v)) => {
                self.current_key = Some(k);
                self.cached_record = Some(ImmutableRecord::from_bin_record(v));
                self.has_record = true;
            }
            None => {
                self.current_key = None;
                self.cached_record = None;
                self.has_record = false;
            }
        }
        self.null_flag = false;
        self.last_deleted_key = None;
    }

    fn encode_rowid_key_into(&mut self, rowid: i64) {
        self.key_buf.clear();
        self.key_buf.extend_from_slice(&self.prefix);
        encode_col_into(&mut self.key_buf, &KeyCol::Int(rowid), KeySpec::asc());
    }

    fn value_ref_to_key_col<'a>(v: &ValueRef<'a>) -> KeyCol<'a> {
        match *v {
            ValueRef::Null => KeyCol::Null,
            ValueRef::Numeric(turso_core::Numeric::Integer(i)) => KeyCol::Int(i),
            ValueRef::Numeric(turso_core::Numeric::Float(f)) => KeyCol::Real(f64::from(f)),
            ValueRef::Text(t) => KeyCol::Text(t.as_str()),
            ValueRef::Blob(b) => KeyCol::Blob(b),
        }
    }

    #[inline]
    fn effective_key_spec(&self, idx: usize) -> KeySpec {
        if self.binding.is_index {
            return self.index_key_specs.get(idx).copied().unwrap_or_default();
        }
        self.binding.key_specs.get(idx).copied().unwrap_or_default()
    }

    fn encode_record_key_into(&mut self, record: &ImmutableRecordRef<'_>) -> Result<()> {
        let values = record.get_values()?;
        self.key_buf.clear();
        self.key_buf.extend_from_slice(&self.prefix);
        for (i, v) in values.iter().enumerate() {
            let col = Self::value_ref_to_key_col(v);
            let spec = self.effective_key_spec(i);
            encode_col_into(&mut self.key_buf, &col, spec);
        }
        Ok(())
    }

    fn encode_registers_key_into(&mut self, registers: &[Register]) {
        self.key_buf.clear();
        self.key_buf.extend_from_slice(&self.prefix);
        for (i, reg) in registers.iter().enumerate() {
            let spec = self.effective_key_spec(i);
            let val = reg.get_value();
            let col = match val {
                Value::Null => KeyCol::Null,
                Value::Numeric(turso_core::Numeric::Integer(n)) => KeyCol::Int(*n),
                Value::Numeric(turso_core::Numeric::Float(f)) => KeyCol::Real(f64::from(*f)),
                Value::Text(t) => KeyCol::Text(t.as_str()),
                Value::Blob(b) => KeyCol::Blob(b.as_slice()),
            };
            encode_col_into(&mut self.key_buf, &col, spec);
        }
    }

    fn seek_with_encoded_key(&mut self, seek_key: &[u8], op: SeekOp) -> Result<SeekResult> {
        self.clear_prefetch();
        let is_prefix_match = |found: &[u8]| found.starts_with(seek_key);
        let cf_id = self.binding.cf_id;
        let prefix = &self.prefix;
        let store = self.store.as_ref();

        let (found, matched) = self.state.with_state_mut(|s| -> Result<_> {
            match op {
                SeekOp::GE { eq_only } => {
                    let found = s.next_merged_ge(cf_id, prefix, seek_key, store)?;
                    let matched = found
                        .as_ref()
                        .is_some_and(|e| !eq_only || is_prefix_match(&e.0));
                    Ok((found, matched))
                }
                SeekOp::GT => {
                    let start = if self.binding.is_index {
                        EngineState::prefix_end(seek_key)
                    } else {
                        let mut gt = seek_key.to_vec();
                        gt.push(0x00);
                        Some(gt)
                    };
                    let found = match start {
                        Some(st) => s.next_merged_ge(cf_id, prefix, &st, store)?,
                        None => None,
                    };
                    let matched = found.is_some();
                    Ok((found, matched))
                }
                SeekOp::LE { eq_only } => {
                    let found = if self.binding.is_index {
                        match EngineState::prefix_end(seek_key) {
                            Some(end) => s.prev_merged_le(cf_id, prefix, &end, false, store)?,
                            None => s.last_merged(cf_id, prefix, store)?,
                        }
                    } else {
                        s.prev_merged_le(cf_id, prefix, seek_key, true, store)?
                    };
                    let matched = found
                        .as_ref()
                        .is_some_and(|e| !eq_only || is_prefix_match(&e.0));
                    Ok((found, matched))
                }
                SeekOp::LT => {
                    let found = s.prev_merged_le(cf_id, prefix, seek_key, false, store)?;
                    let matched = found.is_some();
                    Ok((found, matched))
                }
            }
        })??;

        self.set_current(found);
        Ok(if matched {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        })
    }
}

impl<S: StateAccess> CursorTrait for MorzeCursor<S> {
    fn last(&mut self) -> IOResultOr<()> {
        self.clear_prefetch();
        let entry = self
            .state
            .with_state_mut(|s| s.last_merged(self.binding.cf_id, &self.prefix, self.store.as_ref()))??;
        self.set_current(entry);
        Ok(IOResult::Done(()))
    }

    fn next(&mut self) -> IOResultOr<()> {
        if self.current_key.is_none() && self.last_deleted_key.is_none() {
            return Ok(IOResult::Done(()));
        }

        if self.prefetch_dir == PrefetchDir::Forward {
            let epoch = self.state.with_state(|s| s.mutation_epoch)?;
            if epoch == self.prefetch_epoch {
                if let Some(entry) = self.prefetch.pop_front() {
                    self.set_current(Some(entry));
                    return Ok(IOResult::Done(()));
                }
            } else {
                self.clear_prefetch();
            }
        } else {
            self.clear_prefetch();
        }

        let cur_key = self
            .current_key
            .as_deref()
            .or(self.last_deleted_key.as_deref())
            .expect("checked above");
        self.key_buf.clear();
        self.key_buf.extend_from_slice(cur_key);
        self.key_buf.push(0x00);

        let mut batch = std::mem::take(&mut self.batch_buf);
        batch.clear();
        let res = self.state.with_state_mut(|s| -> Result<u64> {
            s.fetch_merged_forward_batch(
                self.binding.cf_id,
                &self.prefix,
                &self.key_buf,
                PREFETCH_BATCH,
                self.store.as_ref(),
                &mut batch,
            )?;
            Ok(s.mutation_epoch)
        });
        let epoch = match res {
            Ok(Ok(ep)) => ep,
            Ok(Err(e)) => {
                batch.clear();
                self.batch_buf = batch;
                return Err(Box::new(e));
            }
            Err(e) => {
                batch.clear();
                self.batch_buf = batch;
                return Err(Box::new(e));
            }
        };

        let mut iter = batch.drain(..);
        let first = iter.next();
        if first.is_some() {
            self.prefetch.extend(&mut iter);
            self.prefetch_dir = PrefetchDir::Forward;
            self.prefetch_epoch = epoch;
        }
        drop(iter);
        batch.clear();
        self.batch_buf = batch;
        self.set_current(first);
        Ok(IOResult::Done(()))
    }

    fn prev(&mut self) -> IOResultOr<()> {
        if self.current_key.is_none() && self.last_deleted_key.is_none() {
            return Ok(IOResult::Done(()));
        }

        if self.prefetch_dir == PrefetchDir::Backward {
            let epoch = self.state.with_state(|s| s.mutation_epoch)?;
            if epoch == self.prefetch_epoch {
                if let Some(entry) = self.prefetch.pop_front() {
                    self.set_current(Some(entry));
                    return Ok(IOResult::Done(()));
                }
            } else {
                self.clear_prefetch();
            }
        } else {
            self.clear_prefetch();
        }

        let cur_key = self
            .current_key
            .as_deref()
            .or(self.last_deleted_key.as_deref())
            .expect("checked above");
        self.key_buf.clear();
        self.key_buf.extend_from_slice(cur_key);

        let mut batch = std::mem::take(&mut self.batch_buf);
        batch.clear();
        let res = self.state.with_state_mut(|s| -> Result<u64> {
            s.fetch_merged_backward_batch(
                self.binding.cf_id,
                &self.prefix,
                &self.key_buf,
                PREFETCH_BATCH,
                self.store.as_ref(),
                &mut batch,
            )?;
            Ok(s.mutation_epoch)
        });
        let epoch = match res {
            Ok(Ok(ep)) => ep,
            Ok(Err(e)) => {
                batch.clear();
                self.batch_buf = batch;
                return Err(Box::new(e));
            }
            Err(e) => {
                batch.clear();
                self.batch_buf = batch;
                return Err(Box::new(e));
            }
        };

        let mut iter = batch.drain(..);
        let first = iter.next();
        if first.is_some() {
            self.prefetch.extend(&mut iter);
            self.prefetch_dir = PrefetchDir::Backward;
            self.prefetch_epoch = epoch;
        }
        drop(iter);
        batch.clear();
        self.batch_buf = batch;
        self.set_current(first);
        Ok(IOResult::Done(()))
    }

    fn rowid(&mut self) -> IOResultOr<Option<i64>> {
        if self.null_flag {
            return Ok(IOResult::Done(None));
        }
        let Some(key) = self.current_key.as_ref() else {
            return Ok(IOResult::Done(None));
        };
        if !self.binding.is_index && self.binding.has_rowid {
            let suffix = &key[self.prefix.len()..];
            let decoded = decode_key(suffix, &[KeySpec::asc()])
                .map_err(|e| Box::new(LimboError::InternalError(e.to_string())))?;
            return match decoded.first() {
                Some(OwnedKeyCol::Int(id)) => Ok(IOResult::Done(Some(*id))),
                _ => Err(Box::new(LimboError::InternalError(
                    "corrupt rowid key".to_string(),
                ))),
            };
        }
        // Index cursor: rowid is the last column in the index record.
        if self.binding.is_index {
            if let Some(rec) = self.cached_record.as_ref() {
                let vals = rec.get_values()?;
                if let Some(ValueRef::Numeric(turso_core::Numeric::Integer(id))) = vals.last() {
                    return Ok(IOResult::Done(Some(*id)));
                }
            }
        }
        Ok(IOResult::Done(None))
    }

    fn record(&mut self) -> IOResultOr<Option<&ImmutableRecord>> {
        if self.null_flag {
            return Ok(IOResult::Done(None));
        }
        Ok(IOResult::Done(self.cached_record.as_ref()))
    }

    fn seek(&mut self, key: SeekKey<'_>, op: SeekOp) -> IOResultOr<SeekResult> {
        match key {
            SeekKey::TableRowId(rowid) => self.encode_rowid_key_into(rowid),
            SeekKey::IndexKey(rec_ref) => self.encode_record_key_into(&rec_ref)?,
        }
        let buf = std::mem::take(&mut self.key_buf);
        let res = self.seek_with_encoded_key(&buf, op);
        self.key_buf = buf;
        Ok(IOResult::Done(res?))
    }

    fn seek_unpacked(&mut self, registers: &[Register], op: SeekOp) -> IOResultOr<SeekResult> {
        self.encode_registers_key_into(registers);
        let buf = std::mem::take(&mut self.key_buf);
        let res = self.seek_with_encoded_key(&buf, op);
        self.key_buf = buf;
        Ok(IOResult::Done(res?))
    }

    fn insert(&mut self, key: &BTreeKey) -> IOResultOr<()> {
        self.clear_prefetch();
        let val_bytes = match key {
            BTreeKey::TableRowId((rowid, maybe_rec)) => {
                self.encode_rowid_key_into(*rowid);
                maybe_rec
                    .map(|r| r.get_payload().to_vec())
                    .unwrap_or_default()
            }
            BTreeKey::IndexKey(rec_ref) => {
                self.encode_record_key_into(rec_ref)?;
                rec_ref.get_payload().to_vec()
            }
        };
        let phys_key = self.key_buf.clone();
        self.state.with_state_mut(|s| {
            s.overlay
                .put(self.binding.cf_id, phys_key.clone(), val_bytes.clone());
            s.bump_epoch();
        })?;
        self.set_current(Some((phys_key, val_bytes)));
        Ok(IOResult::Done(()))
    }

    fn delete(&mut self) -> IOResultOr<()> {
        self.clear_prefetch();
        let Some(key) = self.current_key.take() else {
            return Ok(IOResult::Done(()));
        };
        self.cached_record = None;
        self.has_record = false;
        self.last_deleted_key = Some(key.clone());
        self.state.with_state_mut(|s| {
            s.overlay.delete(self.binding.cf_id, key);
            s.bump_epoch();
        })?;
        Ok(IOResult::Done(()))
    }

    fn set_null_flag(&mut self, flag: bool) {
        self.null_flag = flag;
    }

    fn get_null_flag(&self) -> bool {
        self.null_flag
    }

    fn exists(&mut self, key: &Value) -> IOResultOr<bool> {
        let rowid = match key {
            Value::Numeric(turso_core::Numeric::Integer(i)) => *i,
            _ => return Ok(IOResult::Done(false)),
        };
        self.encode_rowid_key_into(rowid);
        let buf = std::mem::take(&mut self.key_buf);
        let res = self.seek_with_encoded_key(&buf, SeekOp::GE { eq_only: true });
        self.key_buf = buf;
        Ok(IOResult::Done(matches!(res?, SeekResult::Found)))
    }

    fn clear_btree(&mut self) -> IOResultOr<Option<usize>> {
        self.clear_prefetch();
        self.state
            .with_state_mut(|s| s.clear_table_locked(self.root_page, self.store.as_ref()))??;
        self.set_current(None);
        Ok(IOResult::Done(Some(0)))
    }

    fn btree_destroy(&mut self) -> IOResultOr<Option<usize>> {
        self.clear_btree()
    }

    fn count(&mut self) -> IOResultOr<usize> {
        let count = self
            .state
            .with_state_mut(|s| s.count_merged(self.binding.cf_id, &self.prefix, self.store.as_ref()))??;
        Ok(IOResult::Done(count))
    }

    fn is_empty(&self) -> bool {
        self.current_key.is_none()
    }

    fn root_page(&self) -> i64 {
        self.root_page
    }

    fn set_root_page(&mut self, root_page: i64) {
        if self.root_page != root_page {
            let new_binding = self
                .state
                .with_state_mut(|s| {
                    s.get_or_register_binding(
                        root_page,
                        self.binding.is_index,
                        self.binding.has_rowid,
                    )
                })
                .ok()
                .and_then(|r| r.ok());
            if let Some(binding) = new_binding {
                self.root_page = root_page;
                self.prefix = binding.full_prefix();
                self.binding = binding;
                self.clear_prefetch();
                self.set_current(None);
            }
        }
    }

    fn rewind(&mut self) -> IOResultOr<()> {
        self.clear_prefetch();
        let mut batch = std::mem::take(&mut self.batch_buf);
        batch.clear();
        let res = self.state.with_state_mut(|s| -> Result<u64> {
            s.fetch_merged_forward_batch(
                self.binding.cf_id,
                &self.prefix,
                &self.prefix,
                PREFETCH_BATCH,
                self.store.as_ref(),
                &mut batch,
            )?;
            Ok(s.mutation_epoch)
        });
        let epoch = match res {
            Ok(Ok(ep)) => ep,
            Ok(Err(e)) => {
                batch.clear();
                self.batch_buf = batch;
                return Err(Box::new(e));
            }
            Err(e) => {
                batch.clear();
                self.batch_buf = batch;
                return Err(Box::new(e));
            }
        };
        let mut iter = batch.drain(..);
        let first = iter.next();
        if first.is_some() {
            self.prefetch.extend(&mut iter);
            self.prefetch_dir = PrefetchDir::Forward;
            self.prefetch_epoch = epoch;
        }
        drop(iter);
        batch.clear();
        self.batch_buf = batch;
        self.set_current(first);
        Ok(IOResult::Done(()))
    }

    fn has_record(&self) -> bool {
        self.has_record && self.current_key.is_some()
    }

    fn set_has_record(&mut self, has_record: bool) {
        self.has_record = has_record;
    }

    fn index_info(&self) -> Option<&Arc<IndexInfo>> {
        self.index_info.as_ref()
    }

    fn set_index_info(&mut self, index_info: Arc<IndexInfo>) {
        // `turso_core` does not re-export `turso_parser::ast::SortOrder` publicly,
        // so convert `KeyInfo` specs once when `IndexInfo` is installed on the cursor.
        self.index_key_specs.clear();
        self.index_key_specs.reserve(index_info.key_info.len());
        for ki in &index_info.key_info {
            let collation = match ki.collation {
                CollationSeq::NoCase => Collation::NoCase,
                _ => Collation::Binary,
            };
            let desc = format!("{:?}", ki.sort_order) == "Desc";
            self.index_key_specs.push(KeySpec { desc, collation });
        }
        self.index_info = Some(index_info);
    }

    fn seek_end(&mut self) -> IOResultOr<()> {
        self.last()
    }

    fn seek_to_last(&mut self) -> IOResultOr<()> {
        self.last()
    }

    fn invalidate_record(&mut self) {
        self.has_record = false;
    }

    fn has_rowid(&self) -> bool {
        self.binding.has_rowid
    }

    fn get_pager(&self) -> Arc<Pager> {
        self.state
            .with_state(|s| {
                s.pager
                    .clone()
                    .expect("MorzeRowEngine pager not initialized")
            })
            .expect("row engine state unavailable")
    }

    fn get_skip_advance(&self) -> bool {
        false
    }

    fn invalidate_btree_cache(&mut self) {
        self.clear_prefetch();
        self.set_current(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::LaneDbHandle;
    use crate::store::{InMemoryChunkStore, InMemoryWalSink};
    use morze_lsm::LsmConfig;

    #[test]
    fn index_cursor_uses_index_info_specs_not_base_table_key_specs() {
        let store = Arc::new(InMemoryChunkStore::new());
        let wal = Arc::new(InMemoryWalSink::new());
        // SAFETY: Strictly single-threaded unit test.
        let handle = unsafe { LaneDbHandle::open(LsmConfig::default(), store, wal) }.unwrap();
        handle
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        handle
            .execute("CREATE INDEX idx_name_asc ON t (name COLLATE NOCASE ASC)")
            .unwrap();
        handle
            .execute("CREATE INDEX idx_name_desc ON t (name DESC)")
            .unwrap();

        // Register a stale base-table PK spec (DESC + Binary) onto every index binding
        // to prove `MorzeCursor` ignores `binding.key_specs` for index cursors and
        // honors `IndexInfo::key_info` instead.
        let idx_roots = handle
            .query_rows("SELECT rootpage FROM sqlite_schema WHERE type = 'index'")
            .unwrap();
        assert_eq!(idx_roots.len(), 2);
        for row in idx_roots {
            let root = row[0].as_int().unwrap();
            let mut binding = TableBinding::default_for_root_page(root, true, true).unwrap();
            binding.table_id = 0x8000 | (root as u16 & 0x7FFF);
            binding.key_specs = vec![KeySpec::desc()];
            handle.engine.register_binding(root, binding);
        }

        handle
            .execute("INSERT INTO t (id, name) VALUES (1, 'charlie'), (2, 'Alpha'), (3, 'bravo')")
            .unwrap();

        let asc_rows = handle
            .query_rows("SELECT name FROM t INDEXED BY idx_name_asc ORDER BY name COLLATE NOCASE ASC")
            .unwrap();
        let asc_names: Vec<&str> = asc_rows.iter().map(|r| r[0].to_text().unwrap()).collect();
        assert_eq!(asc_names, vec!["Alpha", "bravo", "charlie"]);

        let desc_rows = handle
            .query_rows("SELECT name FROM t INDEXED BY idx_name_desc ORDER BY name DESC")
            .unwrap();
        let desc_names: Vec<&str> = desc_rows.iter().map(|r| r[0].to_text().unwrap()).collect();
        assert_eq!(desc_names, vec!["charlie", "bravo", "Alpha"]);
    }
}
