//! `turso_core::storage::btree::CursorTrait` implementation backed by
//! `morze-lsm` + `TxnOverlay` with optional non-blocking `IOResult::IO`.

mod async_ops;
#[cfg(test)]
mod tests;

use std::collections::{HashSet, VecDeque};
use std::fmt::{self, Write as _};
use std::sync::Arc;

use turso_core::types::{
    CollationSeq, IOResult, ImmutableRecord, ImmutableRecordRef, SeekKey, SeekOp, SeekResult,
};
use turso_core::{
    BTreeKey, CursorTrait, IndexInfo, LimboError, Pager, Register, Result, Value, ValueRef,
};

pub(super) type IOResultOr<T> = std::result::Result<IOResult<T>, Box<LimboError>>;

use crate::async_io::{AsyncSstIo, PendingSstRead};
use crate::engine::{EngineState, KeyLayout, LaneState, MutexState, StateAccess, TableBinding};
use crate::memcmp::{decode_single_i64, encode_col_into, Collation, KeyCol, KeySpec};
use crate::store::{AsyncStep, SstChunkStore};

/// Zero-allocation check for `turso_core::types::SortOrder::Desc` via `Debug`.
fn is_sort_order_desc(order: &impl fmt::Debug) -> bool {
    struct DescMatcher {
        pos: usize,
        ok: bool,
    }
    impl fmt::Write for DescMatcher {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            const TARGET: &[u8] = b"Desc";
            let bytes = s.as_bytes();
            if self.pos + bytes.len() > TARGET.len()
                || &TARGET[self.pos..self.pos + bytes.len()] != bytes
            {
                self.ok = false;
            }
            self.pos += bytes.len();
            Ok(())
        }
    }
    let mut m = DescMatcher { pos: 0, ok: true };
    let _ = write!(&mut m, "{order:?}");
    m.ok && m.pos == 4
}

const PREFETCH_BATCH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PrefetchDir {
    None,
    Forward,
    Backward,
}

/// Generic cursor implementation parameterized by [`StateAccess`] so both
/// mutex-guarded [`MorzeLsmCursor`] and lock-free single-lane [`LaneLsmCursor`]
/// share one code path.
pub struct MorzeCursor<S: StateAccess> {
    pub(super) state: S,
    store: Arc<dyn SstChunkStore>,
    async_io: Option<Arc<dyn AsyncSstIo>>,
    pub(super) pending_read: Option<PendingSstRead>,
    pub(super) seen_metas: HashSet<(u64, u64, u32)>,
    pub(super) seen_blocks: HashSet<(u64, u64, u32)>,
    pub(super) count_accum: Option<(usize, u64)>,
    pub(super) async_skip_key: Vec<u8>,
    pub(super) async_skip_active: bool,
    root_page: i64,
    pub(super) binding: TableBinding,
    pub(super) prefix: Vec<u8>,
    current_key: Option<Vec<u8>>,
    key_buf: Vec<u8>,
    pub(super) probe_buf: Vec<u8>,
    lsm_resume_buf: Vec<u8>,
    ov_resume_buf: Vec<u8>,
    lsm_batch_buf: Vec<(Vec<u8>, Vec<u8>)>,
    batch_buf: Vec<(Vec<u8>, Vec<u8>)>,
    interleaved_raw_buf: Vec<(Vec<u8>, Vec<u8>)>,
    cached_record: Option<ImmutableRecord>,
    has_record: bool,
    null_flag: bool,
    index_info: Option<Arc<IndexInfo>>,
    index_key_specs: Vec<KeySpec>,
    last_deleted_key: Option<Vec<u8>>,
    prefetch: VecDeque<(Vec<u8>, Vec<u8>)>,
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
        async_io: Option<Arc<dyn AsyncSstIo>>,
        root_page: i64,
        binding: TableBinding,
    ) -> Self {
        let prefix = binding.full_prefix();
        Self {
            state,
            store,
            async_io,
            pending_read: None,
            seen_metas: HashSet::new(),
            seen_blocks: HashSet::new(),
            count_accum: None,
            async_skip_key: Vec::new(),
            async_skip_active: false,
            root_page,
            binding,
            prefix,
            current_key: None,
            key_buf: Vec::new(),
            probe_buf: Vec::new(),
            lsm_resume_buf: Vec::new(),
            ov_resume_buf: Vec::new(),
            lsm_batch_buf: Vec::with_capacity(PREFETCH_BATCH),
            batch_buf: Vec::with_capacity(PREFETCH_BATCH),
            interleaved_raw_buf: Vec::new(),
            cached_record: None,
            has_record: false,
            null_flag: false,
            index_info: None,
            index_key_specs: Vec::new(),
            last_deleted_key: None,
            prefetch: VecDeque::new(),
            prefetch_dir: PrefetchDir::None,
            prefetch_epoch: 0,
        }
    }

    #[inline]
    fn clear_prefetch(&mut self) {
        self.prefetch.clear();
        self.prefetch_dir = PrefetchDir::None;
    }

    pub(super) fn set_current(&mut self, entry: Option<(Vec<u8>, Vec<u8>)>) {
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

    #[inline]
    pub(super) fn is_interleaved(&self) -> bool {
        matches!(self.binding.key_layout, KeyLayout::Interleaved { .. })
    }

    fn encode_rowid_key_into(&mut self, rowid: i64) {
        self.key_buf.clear();
        self.key_buf.extend_from_slice(&self.prefix);
        match self.binding.key_layout {
            KeyLayout::Prefixed => {
                encode_col_into(&mut self.key_buf, &KeyCol::Int(rowid), KeySpec::asc());
            }
            KeyLayout::Interleaved { parent_pk_cols } => {
                if parent_pk_cols == 0 {
                    self.key_buf
                        .extend_from_slice(&self.binding.table_id.to_be_bytes());
                    encode_col_into(&mut self.key_buf, &KeyCol::Int(rowid), KeySpec::asc());
                } else {
                    encode_col_into(&mut self.key_buf, &KeyCol::Int(rowid), KeySpec::asc());
                    self.key_buf
                        .extend_from_slice(&self.binding.table_id.to_be_bytes());
                }
            }
        }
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
        let tid_at = match self.binding.key_layout {
            KeyLayout::Prefixed => None,
            KeyLayout::Interleaved { parent_pk_cols } => Some(parent_pk_cols),
        };
        for (i, v) in values.iter().enumerate() {
            if tid_at == Some(i) {
                self.key_buf
                    .extend_from_slice(&self.binding.table_id.to_be_bytes());
            }
            let col = Self::value_ref_to_key_col(v);
            let spec = self.effective_key_spec(i);
            encode_col_into(&mut self.key_buf, &col, spec);
        }
        if tid_at == Some(values.len()) {
            self.key_buf
                .extend_from_slice(&self.binding.table_id.to_be_bytes());
        }
        Ok(())
    }

    fn encode_registers_key_into(&mut self, registers: &[Register]) {
        self.key_buf.clear();
        self.key_buf.extend_from_slice(&self.prefix);
        let tid_at = match self.binding.key_layout {
            KeyLayout::Prefixed => None,
            KeyLayout::Interleaved { parent_pk_cols } => Some(parent_pk_cols),
        };
        for (i, reg) in registers.iter().enumerate() {
            if tid_at == Some(i) {
                self.key_buf
                    .extend_from_slice(&self.binding.table_id.to_be_bytes());
            }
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
        if tid_at == Some(registers.len()) {
            self.key_buf
                .extend_from_slice(&self.binding.table_id.to_be_bytes());
        }
    }

    fn seek_exact_rowid_step(&mut self, seek_key: &[u8]) -> IOResultOr<SeekResult> {
        let resuming = self.pending_read.is_some();
        self.clear_prefetch();
        self.count_accum = None;
        if let Some(io) = self.poll_pending_io()? {
            return Ok(IOResult::IO(io));
        }
        if !resuming {
            self.async_skip_active = false;
        }
        let cf_id = self.binding.cf_id;
        let async_io = self.async_io.clone();
        let step = if let Some(ref aio) = async_io {
            let mut seen_metas = std::mem::take(&mut self.seen_metas);
            let mut seen_blocks = std::mem::take(&mut self.seen_blocks);
            let res = self.state.with_state_mut(|s| {
                s.step_get_merged_exact_async(
                    cf_id,
                    seek_key,
                    aio.as_ref(),
                    &mut seen_metas,
                    &mut seen_blocks,
                )
            });
            self.seen_metas = seen_metas;
            self.seen_blocks = seen_blocks;
            match res {
                Ok(Ok(AsyncStep::Pending(req))) => {
                    let io = req.io_completions();
                    self.pending_read = Some(req);
                    return Ok(IOResult::IO(io));
                }
                Ok(Ok(AsyncStep::Ready(entry))) => entry,
                Ok(Err(e)) | Err(e) => {
                    self.seen_metas.clear();
                    self.seen_blocks.clear();
                    return Err(Box::new(e));
                }
            }
        } else {
            let store = self.store.as_ref();
            self.state
                .with_state_mut(|s| s.get_merged_exact(cf_id, seek_key, store))??
        };
        let found = step.is_some();
        self.set_current(step);
        Ok(IOResult::Done(if found {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        }))
    }

    fn seek_with_encoded_key(&mut self, seek_key: &[u8], op: SeekOp) -> IOResultOr<SeekResult> {
        let resuming = self.pending_read.is_some();
        self.clear_prefetch();
        self.count_accum = None;
        if let Some(io) = self.poll_pending_io()? {
            return Ok(IOResult::IO(io));
        }
        if !resuming {
            self.async_skip_active = false;
        }
        if let Some(aio) = self.async_io.clone() {
            return self.seek_with_encoded_key_async(seek_key, op, &aio);
        }
        let cf_id = self.binding.cf_id;
        let prefix = &self.prefix;
        let is_index = self.binding.is_index;
        let binding = &self.binding;
        let is_interleaved = self.is_interleaved();
        let store = self.store.as_ref();
        let mut probe = std::mem::take(&mut self.probe_buf);
        let mut scratch = std::mem::take(&mut self.lsm_resume_buf);
        let res = self.state.with_state_mut(|s| -> Result<_> {
            let filter_fwd =
                |s: &mut EngineState,
                 mut found: Option<(Vec<u8>, Vec<u8>)>,
                 probe: &mut Vec<u8>|
                 -> Result<Option<(Vec<u8>, Vec<u8>)>> {
                    if !is_interleaved {
                        return Ok(found);
                    }
                    while let Some((ref k, _)) = found {
                        if binding.matches_key(k) {
                            break;
                        }
                        let mut next_start = k.clone();
                        next_start.push(0x00);
                        found = s.next_merged_ge(cf_id, prefix, &next_start, store, probe)?;
                    }
                    Ok(found)
                };
            let filter_bwd =
                |s: &mut EngineState,
                 mut found: Option<(Vec<u8>, Vec<u8>)>,
                 probe: &mut Vec<u8>|
                 -> Result<Option<(Vec<u8>, Vec<u8>)>> {
                    if !is_interleaved {
                        return Ok(found);
                    }
                    while let Some((ref k, _)) = found {
                        if binding.matches_key(k) {
                            break;
                        }
                        let prev_bound = k.clone();
                        found = s.prev_merged_le(cf_id, prefix, &prev_bound, false, store, probe)?;
                    }
                    Ok(found)
                };
            match op {
                SeekOp::GE { eq_only } => {
                    let found = s.next_merged_ge(cf_id, prefix, seek_key, store, &mut probe)?;
                    let found = filter_fwd(s, found, &mut probe)?;
                    let matched = found
                        .as_ref()
                        .is_some_and(|e| !eq_only || e.0.starts_with(seek_key));
                    Ok((found, matched))
                }
                SeekOp::GT => {
                    let found = if async_ops::write_gt_start(seek_key, is_index, &mut probe) {
                        let raw = s.next_merged_ge(cf_id, prefix, &probe, store, &mut scratch)?;
                        filter_fwd(s, raw, &mut scratch)?
                    } else {
                        None
                    };
                    let matched = found.is_some();
                    Ok((found, matched))
                }
                SeekOp::LE { eq_only } => {
                    let found = if is_index {
                        match EngineState::prefix_end(seek_key) {
                            Some(end) => {
                                s.prev_merged_le(cf_id, prefix, &end, false, store, &mut probe)?
                            }
                            None => s.last_merged(cf_id, prefix, store, &mut probe)?,
                        }
                    } else {
                        let raw =
                            s.prev_merged_le(cf_id, prefix, seek_key, true, store, &mut probe)?;
                        filter_bwd(s, raw, &mut probe)?
                    };
                    let matched = found
                        .as_ref()
                        .is_some_and(|e| !eq_only || e.0.starts_with(seek_key));
                    Ok((found, matched))
                }
                SeekOp::LT => {
                    let raw =
                        s.prev_merged_le(cf_id, prefix, seek_key, false, store, &mut probe)?;
                    let found = filter_bwd(s, raw, &mut probe)?;
                    let matched = found.is_some();
                    Ok((found, matched))
                }
            }
        });
        self.probe_buf = probe;
        self.lsm_resume_buf = scratch;
        let (found, matched) = res??;
        self.set_current(found);
        Ok(IOResult::Done(if matched {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        }))
    }
}

impl<S: StateAccess> CursorTrait for MorzeCursor<S> {
    fn last(&mut self) -> IOResultOr<()> {
        let resuming = self.pending_read.is_some();
        self.clear_prefetch();
        self.count_accum = None;
        if let Some(io) = self.poll_pending_io()? {
            return Ok(IOResult::IO(io));
        }
        if !resuming {
            self.async_skip_active = false;
        }
        if let Some(aio) = self.async_io.clone() {
            return self.step_last_async(&aio);
        }
        let is_interleaved = self.is_interleaved();
        let binding = &self.binding;
        let mut probe = std::mem::take(&mut self.probe_buf);
        let res = self.state.with_state_mut(|s| -> Result<_> {
            let mut found = s.last_merged(
                binding.cf_id,
                &self.prefix,
                self.store.as_ref(),
                &mut probe,
            )?;
            if is_interleaved {
                while let Some((ref k, _)) = found {
                    if binding.matches_key(k) {
                        break;
                    }
                    let prev_bound = k.clone();
                    found = s.prev_merged_le(
                        binding.cf_id,
                        &self.prefix,
                        &prev_bound,
                        false,
                        self.store.as_ref(),
                        &mut probe,
                    )?;
                }
            }
            Ok(found)
        });
        self.probe_buf = probe;
        self.set_current(res??);
        Ok(IOResult::Done(()))
    }

    fn next(&mut self) -> IOResultOr<()> {
        if self.current_key.is_none() && self.last_deleted_key.is_none() {
            return Ok(IOResult::Done(()));
        }
        if let Some(io) = self.poll_pending_io()? {
            return Ok(IOResult::IO(io));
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

        if let Some(aio) = self.async_io.clone() {
            let key = std::mem::take(&mut self.key_buf);
            let out = self.step_forward_batch_async(&key, &aio);
            self.key_buf = key;
            return out;
        }

        let is_interleaved = self.is_interleaved();
        let binding = &self.binding;
        let mut batch = std::mem::take(&mut self.batch_buf);
        let mut lsm_batch = std::mem::take(&mut self.lsm_batch_buf);
        let mut lsm_resume = std::mem::take(&mut self.lsm_resume_buf);
        let mut ov_resume = std::mem::take(&mut self.ov_resume_buf);
        let mut raw_batch = std::mem::take(&mut self.interleaved_raw_buf);
        batch.clear();
        let res = self.state.with_state_mut(|s| -> Result<u64> {
            if !is_interleaved {
                s.fetch_merged_forward_batch(
                    binding.cf_id,
                    &self.prefix,
                    &self.key_buf,
                    PREFETCH_BATCH,
                    self.store.as_ref(),
                    &mut lsm_batch,
                    &mut lsm_resume,
                    &mut ov_resume,
                    &mut batch,
                )?;
            } else {
                let mut cursor_start = self.key_buf.clone();
                while batch.len() < PREFETCH_BATCH {
                    raw_batch.clear();
                    s.fetch_merged_forward_batch(
                        binding.cf_id,
                        &self.prefix,
                        &cursor_start,
                        PREFETCH_BATCH,
                        self.store.as_ref(),
                        &mut lsm_batch,
                        &mut lsm_resume,
                        &mut ov_resume,
                        &mut raw_batch,
                    )?;
                    if raw_batch.is_empty() {
                        break;
                    }
                    let got = raw_batch.len();
                    let next_start = raw_batch.last().map(|(k, _)| {
                        let mut ns = k.clone();
                        ns.push(0x00);
                        ns
                    });
                    for entry in raw_batch.drain(..) {
                        if binding.matches_key(&entry.0) {
                            batch.push(entry);
                        }
                    }
                    if got < PREFETCH_BATCH || batch.len() >= PREFETCH_BATCH {
                        break;
                    }
                    let Some(ns) = next_start else {
                        break;
                    };
                    cursor_start = ns;
                }
            }
            Ok(s.mutation_epoch)
        });
        raw_batch.clear();
        self.interleaved_raw_buf = raw_batch;
        self.lsm_batch_buf = lsm_batch;
        self.lsm_resume_buf = lsm_resume;
        self.ov_resume_buf = ov_resume;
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
        if let Some(io) = self.poll_pending_io()? {
            return Ok(IOResult::IO(io));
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

        if let Some(aio) = self.async_io.clone() {
            let key = std::mem::take(&mut self.key_buf);
            let out = self.step_backward_batch_async(&key, &aio);
            self.key_buf = key;
            return out;
        }

        let is_interleaved = self.is_interleaved();
        let binding = &self.binding;
        let mut batch = std::mem::take(&mut self.batch_buf);
        let mut lsm_batch = std::mem::take(&mut self.lsm_batch_buf);
        let mut lsm_resume = std::mem::take(&mut self.lsm_resume_buf);
        let mut ov_resume = std::mem::take(&mut self.ov_resume_buf);
        let mut raw_batch = std::mem::take(&mut self.interleaved_raw_buf);
        batch.clear();
        let res = self.state.with_state_mut(|s| -> Result<u64> {
            if !is_interleaved {
                s.fetch_merged_backward_batch(
                    binding.cf_id,
                    &self.prefix,
                    &self.key_buf,
                    PREFETCH_BATCH,
                    self.store.as_ref(),
                    &mut lsm_batch,
                    &mut lsm_resume,
                    &mut ov_resume,
                    &mut batch,
                )?;
            } else {
                let mut cursor_max = self.key_buf.clone();
                while batch.len() < PREFETCH_BATCH {
                    raw_batch.clear();
                    s.fetch_merged_backward_batch(
                        binding.cf_id,
                        &self.prefix,
                        &cursor_max,
                        PREFETCH_BATCH,
                        self.store.as_ref(),
                        &mut lsm_batch,
                        &mut lsm_resume,
                        &mut ov_resume,
                        &mut raw_batch,
                    )?;
                    if raw_batch.is_empty() {
                        break;
                    }
                    let got = raw_batch.len();
                    let next_max = raw_batch.last().map(|(k, _)| k.clone());
                    for entry in raw_batch.drain(..) {
                        if binding.matches_key(&entry.0) {
                            batch.push(entry);
                        }
                    }
                    if got < PREFETCH_BATCH || batch.len() >= PREFETCH_BATCH {
                        break;
                    }
                    let Some(nm) = next_max else {
                        break;
                    };
                    cursor_max = nm;
                }
            }
            Ok(s.mutation_epoch)
        });
        raw_batch.clear();
        self.interleaved_raw_buf = raw_batch;
        self.lsm_batch_buf = lsm_batch;
        self.lsm_resume_buf = lsm_resume;
        self.ov_resume_buf = ov_resume;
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
            let encoded_rowid = match self.binding.key_layout {
                KeyLayout::Prefixed => suffix,
                KeyLayout::Interleaved { parent_pk_cols: 0 } => suffix.get(2..).ok_or_else(|| {
                    Box::new(LimboError::InternalError(
                        "interleaved rowid key shorter than table_id".to_string(),
                    ))
                })?,
                KeyLayout::Interleaved { .. } => {
                    if suffix.len() < 2 {
                        return Err(Box::new(LimboError::InternalError(
                            "interleaved rowid key shorter than table_id".to_string(),
                        )));
                    }
                    &suffix[..suffix.len() - 2]
                }
            };
            let id = decode_single_i64(encoded_rowid)
                .map_err(|e| Box::new(LimboError::InternalError(e.to_string())))?;
            return Ok(IOResult::Done(Some(id)));
        }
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
        let is_exact_rowid = matches!(
            (&key, op),
            (SeekKey::TableRowId(_), SeekOp::GE { eq_only: true })
        ) && !self.binding.is_index;
        match key {
            SeekKey::TableRowId(rowid) => self.encode_rowid_key_into(rowid),
            SeekKey::IndexKey(rec_ref) => self.encode_record_key_into(&rec_ref)?,
        }
        let buf = std::mem::take(&mut self.key_buf);
        let res = if is_exact_rowid {
            self.seek_exact_rowid_step(&buf)
        } else {
            self.seek_with_encoded_key(&buf, op)
        };
        self.key_buf = buf;
        res
    }

    fn seek_unpacked(&mut self, registers: &[Register], op: SeekOp) -> IOResultOr<SeekResult> {
        self.encode_registers_key_into(registers);
        let buf = std::mem::take(&mut self.key_buf);
        let res = self.seek_with_encoded_key(&buf, op);
        self.key_buf = buf;
        res
    }

    fn insert(&mut self, key: &BTreeKey) -> IOResultOr<()> {
        self.clear_prefetch();
        self.clear_io_state();
        let val_bytes = match key {
            BTreeKey::TableRowId((rowid, maybe_rec)) => {
                if self.binding.needs_strict_type_check() {
                    if let Some(rec) = maybe_rec {
                        let values = rec.get_values()?;
                        EngineState::check_strict_row_types(&self.binding, &values)?;
                    }
                }
                self.encode_rowid_key_into(*rowid);
                maybe_rec
                    .map(|r| r.get_payload().to_vec())
                    .unwrap_or_default()
            }
            BTreeKey::IndexKey(rec_ref) => {
                if self.binding.needs_strict_type_check() {
                    let values = rec_ref.get_values()?;
                    EngineState::check_strict_row_types(&self.binding, &values)?;
                }
                self.encode_record_key_into(rec_ref)?;
                rec_ref.get_payload().to_vec()
            }
        };
        let overlay_key = self.key_buf.clone();
        self.state.with_state_mut(|s| -> Result<()> {
            s.check_shard_key_range(&self.binding, &overlay_key)?;
            s.overlay
                .try_put(self.binding.cf_id, overlay_key, val_bytes.clone())
                .map_err(|e| LimboError::InternalError(e.to_string()))?;
            s.bump_epoch();
            Ok(())
        })??;
        let mut cur_key = self.current_key.take().unwrap_or_default();
        cur_key.clear();
        cur_key.extend_from_slice(&self.key_buf);
        self.set_current(Some((cur_key, val_bytes)));
        Ok(IOResult::Done(()))
    }

    fn delete(&mut self) -> IOResultOr<()> {
        self.clear_prefetch();
        self.clear_io_state();
        let Some(key) = self.current_key.clone() else {
            return Ok(IOResult::Done(()));
        };
        self.state.with_state_mut(|s| -> Result<()> {
            s.check_shard_key_range(&self.binding, &key)?;
            s.overlay
                .try_delete(self.binding.cf_id, key.clone())
                .map_err(|e| LimboError::InternalError(e.to_string()))?;
            s.bump_epoch();
            Ok(())
        })??;
        self.current_key = None;
        self.cached_record = None;
        self.has_record = false;
        self.last_deleted_key = Some(key);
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
        let res = self.seek_exact_rowid_step(&buf);
        self.key_buf = buf;
        match res? {
            IOResult::IO(io) => Ok(IOResult::IO(io)),
            IOResult::Done(sr) => Ok(IOResult::Done(matches!(sr, SeekResult::Found))),
        }
    }

    fn clear_btree(&mut self) -> IOResultOr<Option<usize>> {
        self.clear_prefetch();
        self.clear_io_state();
        self.state
            .with_state_mut(|s| s.clear_table_locked(self.root_page))??;
        self.set_current(None);
        Ok(IOResult::Done(Some(0)))
    }

    fn btree_destroy(&mut self) -> IOResultOr<Option<usize>> {
        self.clear_btree()
    }

    fn count(&mut self) -> IOResultOr<usize> {
        if let Some(aio) = self.async_io.clone() {
            return self.step_count_async(&aio);
        }
        let is_interleaved = self.is_interleaved();
        let binding = &self.binding;
        let mut lsm_batch = std::mem::take(&mut self.lsm_batch_buf);
        let mut lsm_resume = std::mem::take(&mut self.lsm_resume_buf);
        let mut ov_resume = std::mem::take(&mut self.ov_resume_buf);
        let mut raw_batch = std::mem::take(&mut self.interleaved_raw_buf);
        let count_res = self.state.with_state_mut(|s| -> Result<usize> {
            if !is_interleaved {
                return s.count_merged(binding.cf_id, &self.prefix, self.store.as_ref());
            }
            let mut total = 0usize;
            let mut start = self.prefix.clone();
            loop {
                raw_batch.clear();
                s.fetch_merged_forward_batch(
                    binding.cf_id,
                    &self.prefix,
                    &start,
                    PREFETCH_BATCH,
                    self.store.as_ref(),
                    &mut lsm_batch,
                    &mut lsm_resume,
                    &mut ov_resume,
                    &mut raw_batch,
                )?;
                if raw_batch.is_empty() {
                    break;
                }
                for (k, _) in &raw_batch {
                    if binding.matches_key(k) {
                        total += 1;
                    }
                }
                if raw_batch.len() < PREFETCH_BATCH {
                    break;
                }
                let Some((last_k, _)) = raw_batch.last() else {
                    break;
                };
                start = last_k.clone();
                start.push(0x00);
            }
            Ok(total)
        });
        raw_batch.clear();
        self.interleaved_raw_buf = raw_batch;
        self.lsm_batch_buf = lsm_batch;
        self.lsm_resume_buf = lsm_resume;
        self.ov_resume_buf = ov_resume;
        let count = count_res??;
        Ok(IOResult::Done(count))
    }

    fn is_empty(&self) -> bool {
        self.current_key.is_none()
    }

    fn root_page(&self) -> i64 {
        self.root_page
    }

    /// Rebind this cursor to `root_page`.
    ///
    /// Note: `CursorTrait::set_root_page` cannot return `Result`, so if
    /// `root_page` is unregistered (fail-closed) the cursor retains its
    /// previous binding unchanged.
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
                self.index_info = None;
                self.index_key_specs.clear();
                self.clear_prefetch();
                self.clear_io_state();
                self.set_current(None);
            }
        }
    }

    fn rewind(&mut self) -> IOResultOr<()> {
        let resuming = self.pending_read.is_some();
        self.clear_prefetch();
        self.count_accum = None;
        if let Some(io) = self.poll_pending_io()? {
            return Ok(IOResult::IO(io));
        }
        if !resuming {
            self.async_skip_active = false;
        }
        if let Some(aio) = self.async_io.clone() {
            self.key_buf.clear();
            self.key_buf.extend_from_slice(&self.prefix);
            let key = std::mem::take(&mut self.key_buf);
            let out = self.step_forward_batch_async(&key, &aio);
            self.key_buf = key;
            return out;
        }

        let is_interleaved = self.is_interleaved();
        let binding = &self.binding;
        let mut batch = std::mem::take(&mut self.batch_buf);
        let mut lsm_batch = std::mem::take(&mut self.lsm_batch_buf);
        let mut lsm_resume = std::mem::take(&mut self.lsm_resume_buf);
        let mut ov_resume = std::mem::take(&mut self.ov_resume_buf);
        let mut raw_batch = std::mem::take(&mut self.interleaved_raw_buf);
        batch.clear();
        let res = self.state.with_state_mut(|s| -> Result<u64> {
            if !is_interleaved {
                s.fetch_merged_forward_batch(
                    binding.cf_id,
                    &self.prefix,
                    &self.prefix,
                    PREFETCH_BATCH,
                    self.store.as_ref(),
                    &mut lsm_batch,
                    &mut lsm_resume,
                    &mut ov_resume,
                    &mut batch,
                )?;
            } else {
                let mut cursor_start = self.prefix.clone();
                while batch.len() < PREFETCH_BATCH {
                    raw_batch.clear();
                    s.fetch_merged_forward_batch(
                        binding.cf_id,
                        &self.prefix,
                        &cursor_start,
                        PREFETCH_BATCH,
                        self.store.as_ref(),
                        &mut lsm_batch,
                        &mut lsm_resume,
                        &mut ov_resume,
                        &mut raw_batch,
                    )?;
                    if raw_batch.is_empty() {
                        break;
                    }
                    let got = raw_batch.len();
                    let next_start = raw_batch.last().map(|(k, _)| {
                        let mut ns = k.clone();
                        ns.push(0x00);
                        ns
                    });
                    for entry in raw_batch.drain(..) {
                        if binding.matches_key(&entry.0) {
                            batch.push(entry);
                        }
                    }
                    if got < PREFETCH_BATCH || batch.len() >= PREFETCH_BATCH {
                        break;
                    }
                    let Some(ns) = next_start else {
                        break;
                    };
                    cursor_start = ns;
                }
            }
            Ok(s.mutation_epoch)
        });
        raw_batch.clear();
        self.interleaved_raw_buf = raw_batch;
        self.lsm_batch_buf = lsm_batch;
        self.lsm_resume_buf = lsm_resume;
        self.ov_resume_buf = ov_resume;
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
        self.index_key_specs.clear();
        self.index_key_specs.reserve(index_info.key_info.len());
        for ki in &index_info.key_info {
            // `CursorTrait::set_index_info` cannot return `Result`; unknown
            // collation sequences fall back to `Collation::Binary`.
            let collation = match ki.collation {
                CollationSeq::NoCase => Collation::NoCase,
                CollationSeq::Rtrim => Collation::Rtrim,
                _ => Collation::Binary,
            };
            let desc = is_sort_order_desc(&ki.sort_order);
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
        self.clear_io_state();
        self.set_current(None);
    }
}
