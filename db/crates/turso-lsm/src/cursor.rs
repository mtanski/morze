//! `turso_core::storage::btree::CursorTrait` implementation backed by
//! `morze-lsm` + `TxnOverlay`.

use std::sync::{Arc, Mutex};

use turso_core::types::{IOResult, ImmutableRecord, ImmutableRecordRef, SeekKey, SeekOp, SeekResult};
use turso_core::{
    BTreeKey, CursorTrait, IndexInfo, LimboError, Pager, Register, Result, Value, ValueRef,
};

type IOResultOr<T> = std::result::Result<IOResult<T>, Box<LimboError>>;

use crate::engine::{EngineState, TableBinding};
use crate::memcmp::{decode_key, encode_col_into, encode_key_into, KeyCol, KeySpec, OwnedKeyCol};
use crate::store::SstChunkStore;

pub struct MorzeLsmCursor {
    state: Arc<Mutex<EngineState>>,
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
    last_deleted_key: Option<Vec<u8>>,
}

impl MorzeLsmCursor {
    pub(crate) fn new(
        state: Arc<Mutex<EngineState>>,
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
            last_deleted_key: None,
        }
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

    fn encode_record_key_into(&mut self, record: &ImmutableRecordRef<'_>) -> Result<()> {
        let values = record.get_values()?;
        let cols: Vec<KeyCol<'_>> = values.iter().map(Self::value_ref_to_key_col).collect();
        self.key_buf.clear();
        self.key_buf.extend_from_slice(&self.prefix);
        encode_key_into(&mut self.key_buf, &cols, &self.binding.key_specs);
        Ok(())
    }

    fn encode_registers_key_into(&mut self, registers: &[Register]) {
        self.key_buf.clear();
        self.key_buf.extend_from_slice(&self.prefix);
        for (i, reg) in registers.iter().enumerate() {
            let spec = self.binding.key_specs.get(i).copied().unwrap_or_default();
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
        let is_prefix_match = |found: &[u8]| found.starts_with(seek_key);

        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;

        let cf_id = self.binding.cf_id;
        let result = match op {
            SeekOp::GE { eq_only } => {
                let found = guard.next_merged_ge(cf_id, &self.prefix, seek_key, self.store.as_ref())?;
                match found {
                    Some(entry) if !eq_only || is_prefix_match(&entry.0) => {
                        drop(guard);
                        self.set_current(Some(entry));
                        SeekResult::Found
                    }
                    Some(entry) => {
                        drop(guard);
                        self.set_current(Some(entry));
                        SeekResult::NotFound
                    }
                    None => {
                        drop(guard);
                        self.set_current(None);
                        SeekResult::NotFound
                    }
                }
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
                    Some(s) => guard.next_merged_ge(cf_id, &self.prefix, &s, self.store.as_ref())?,
                    None => None,
                };
                drop(guard);
                match found {
                    Some(entry) => {
                        self.set_current(Some(entry));
                        SeekResult::Found
                    }
                    None => {
                        self.set_current(None);
                        SeekResult::NotFound
                    }
                }
            }
            SeekOp::LE { eq_only } => {
                let found = if self.binding.is_index {
                    match EngineState::prefix_end(seek_key) {
                        Some(end) => guard.prev_merged_le(
                            cf_id,
                            &self.prefix,
                            &end,
                            false,
                            self.store.as_ref(),
                        )?,
                        None => guard.last_merged(cf_id, &self.prefix, self.store.as_ref())?,
                    }
                } else {
                    guard.prev_merged_le(cf_id, &self.prefix, seek_key, true, self.store.as_ref())?
                };
                match found {
                    Some(entry) if !eq_only || is_prefix_match(&entry.0) => {
                        drop(guard);
                        self.set_current(Some(entry));
                        SeekResult::Found
                    }
                    Some(entry) => {
                        drop(guard);
                        self.set_current(Some(entry));
                        SeekResult::NotFound
                    }
                    None => {
                        drop(guard);
                        self.set_current(None);
                        SeekResult::NotFound
                    }
                }
            }
            SeekOp::LT => {
                let found =
                    guard.prev_merged_le(cf_id, &self.prefix, seek_key, false, self.store.as_ref())?;
                drop(guard);
                match found {
                    Some(entry) => {
                        self.set_current(Some(entry));
                        SeekResult::Found
                    }
                    None => {
                        self.set_current(None);
                        SeekResult::NotFound
                    }
                }
            }
        };
        Ok(result)
    }
}

impl CursorTrait for MorzeLsmCursor {
    fn last(&mut self) -> IOResultOr<()> {
        let entry = {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
            guard.last_merged(self.binding.cf_id, &self.prefix, self.store.as_ref())?
        };
        self.set_current(entry);
        Ok(IOResult::Done(()))
    }

    fn next(&mut self) -> IOResultOr<()> {
        let Some(cur_key) = self
            .current_key
            .as_deref()
            .or(self.last_deleted_key.as_deref())
        else {
            return Ok(IOResult::Done(()));
        };
        self.key_buf.clear();
        self.key_buf.extend_from_slice(cur_key);
        self.key_buf.push(0x00);
        let entry = {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
            guard.next_merged_ge(
                self.binding.cf_id,
                &self.prefix,
                &self.key_buf,
                self.store.as_ref(),
            )?
        };
        self.set_current(entry);
        Ok(IOResult::Done(()))
    }

    fn prev(&mut self) -> IOResultOr<()> {
        let Some(cur_key) = self
            .current_key
            .as_deref()
            .or(self.last_deleted_key.as_deref())
        else {
            return Ok(IOResult::Done(()));
        };
        self.key_buf.clear();
        self.key_buf.extend_from_slice(cur_key);
        let entry = {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
            guard.prev_merged_le(
                self.binding.cf_id,
                &self.prefix,
                &self.key_buf,
                false,
                self.store.as_ref(),
            )?
        };
        self.set_current(entry);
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
        if let Some(rec) = self.cached_record.as_ref() {
            let vals = rec.get_values()?;
            if let Some(ValueRef::Numeric(turso_core::Numeric::Integer(id))) = vals.last() {
                return Ok(IOResult::Done(Some(*id)));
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
        {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
            guard
                .overlay
                .put(self.binding.cf_id, phys_key.clone(), val_bytes.clone());
        }
        self.set_current(Some((phys_key, val_bytes)));
        Ok(IOResult::Done(()))
    }

    fn delete(&mut self) -> IOResultOr<()> {
        let Some(key) = self.current_key.take() else {
            return Ok(IOResult::Done(()));
        };
        self.cached_record = None;
        self.has_record = false;
        self.last_deleted_key = Some(key.clone());
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        guard.overlay.delete(self.binding.cf_id, key);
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
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        guard.clear_table_locked(self.root_page, self.store.as_ref())?;
        drop(guard);
        self.set_current(None);
        Ok(IOResult::Done(Some(0)))
    }

    fn btree_destroy(&mut self) -> IOResultOr<Option<usize>> {
        self.clear_btree()
    }

    fn count(&mut self) -> IOResultOr<usize> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        let mut count = 0usize;
        let mut probe = self.prefix.clone();
        loop {
            let entry = guard.next_merged_ge(
                self.binding.cf_id,
                &self.prefix,
                &probe,
                self.store.as_ref(),
            )?;
            let Some((k, _)) = entry else {
                break;
            };
            count += 1;
            probe = k;
            probe.push(0x00);
        }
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
            let new_binding = self.state.lock().ok().and_then(|mut guard| {
                guard
                    .get_or_register_binding(
                        root_page,
                        self.binding.is_index,
                        self.binding.has_rowid,
                    )
                    .ok()
            });
            if let Some(binding) = new_binding {
                self.root_page = root_page;
                self.prefix = binding.full_prefix();
                self.binding = binding;
                self.set_current(None);
            }
        }
    }

    fn rewind(&mut self) -> IOResultOr<()> {
        let entry = {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
            guard.next_merged_ge(
                self.binding.cf_id,
                &self.prefix,
                &self.prefix,
                self.store.as_ref(),
            )?
        };
        self.set_current(entry);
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
        let guard = self.state.lock().expect("row engine lock poisoned");
        guard
            .pager
            .clone()
            .expect("MorzeRowEngine pager not initialized")
    }

    fn get_skip_advance(&self) -> bool {
        false
    }

    fn invalidate_btree_cache(&mut self) {
        self.set_current(None);
    }
}
