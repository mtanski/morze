//! `MorzeRowEngine` (mutex-guarded) and `LaneRowEngine` (lock-free single-lane)
//! implementing `turso_core::RowStorageEngine`.

use std::cell::UnsafeCell;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest};
use turso_core::{
    Connection, CursorTrait, Database, DatabaseOpts, LimboError, MemoryIO, OpenOptions, Pager,
    Result, RowStorageEngine, SavepointAction, SqliteDialect,
};

use crate::cursor::{LaneLsmCursor, MorzeLsmCursor};
use crate::memcmp::KeySpec;
use crate::overlay::{OverlayEntry, TxnOverlay};
use crate::store::{
    drive_cursor_batch_backward, drive_cursor_batch_forward, drive_cursor_op, InMemoryChunkStore,
    InMemoryWalSink, SstChunkStore, WalSink,
};
use crate::wal::{
    encode_batch, replay_frames_into_lsm_with_dedupe, DedupeEntry, ReplaySummary, WalOp, RESP_EXEC,
};

const COUNT_BATCH_SIZE: usize = 64;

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

/// Shared mutable engine state wrapped by either [`MutexState`] or [`LaneState`].
pub struct EngineState {
    pub(crate) lsm: LsmEngine,
    pub(crate) overlay: TxnOverlay,
    pub(crate) bindings: BTreeMap<i64, TableBinding>,
    pub(crate) cf_memtable_bytes: BTreeMap<u32, usize>,
    pub(crate) next_tx_seq: u64,
    pub(crate) pending_flags: u16,
    pub(crate) pending_response_kind: u8,
    pub(crate) pending_request_id: u64,
    pub(crate) pending_rows_affected: u64,
    pub(crate) mutation_epoch: u64,
    pub(crate) pager: Option<Arc<Pager>>,
}

impl EngineState {
    fn new(config: LsmConfig) -> Self {
        Self {
            lsm: LsmEngine::new(config),
            overlay: TxnOverlay::new(),
            bindings: BTreeMap::new(),
            cf_memtable_bytes: BTreeMap::new(),
            next_tx_seq: 1,
            pending_flags: 0,
            pending_response_kind: RESP_EXEC,
            pending_request_id: 0,
            pending_rows_affected: 0,
            mutation_epoch: 0,
            pager: None,
        }
    }

    #[inline]
    pub(crate) fn bump_epoch(&mut self) {
        self.mutation_epoch = self.mutation_epoch.wrapping_add(1);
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

    /// Fill up to `limit` live merged entries `>= start_key` within `prefix`
    /// using a single batched `LsmCursor` scan to avoid `O(N^2)` re-seeking.
    pub(crate) fn fetch_merged_forward_batch(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        start_key: &[u8],
        limit: usize,
        store: &dyn SstChunkStore,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<()> {
        if limit == 0 {
            return Ok(());
        }
        let mut lsm_batch = Vec::with_capacity(limit.min(COUNT_BATCH_SIZE));
        let mut lsm_resume = start_key.to_vec();
        let mut lsm_done = self.overlay.is_cf_dropped(cf_id);
        let mut lsm_idx = 0usize;

        let mut overlay_resume = start_key.to_vec();
        let mut overlay_done = self.overlay.cf_map(cf_id).is_none();

        while out.len() < limit {
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                lsm_batch.clear();
                lsm_idx = 0;
                lsm_done = drive_cursor_batch_forward(
                    &mut self.lsm,
                    cf_id,
                    prefix,
                    &lsm_resume,
                    COUNT_BATCH_SIZE,
                    store,
                    &mut lsm_batch,
                )
                .map_err(LimboError::InternalError)?;
                if let Some((last_k, _)) = lsm_batch.last() {
                    lsm_resume.clear();
                    lsm_resume.extend_from_slice(last_k);
                    lsm_resume.push(0x00);
                } else {
                    lsm_done = true;
                }
            }

            // Skip LSM entries shadowed by the overlay.
            while lsm_idx < lsm_batch.len()
                && self.overlay.get(cf_id, &lsm_batch[lsm_idx].0).is_some()
            {
                lsm_idx += 1;
            }
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                continue;
            }

            let ov_next = if overlay_done {
                None
            } else {
                self.overlay.cf_map(cf_id).and_then(|map| {
                    map.range::<[u8], _>((Bound::Included(overlay_resume.as_slice()), Bound::Unbounded))
                        .find_map(|(k, v)| {
                            if !k.starts_with(prefix) {
                                return None;
                            }
                            match v {
                                OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                                OverlayEntry::Delete => None,
                            }
                        })
                })
            };
            if ov_next.is_none() {
                overlay_done = true;
            }

            let lsm_next = lsm_batch.get(lsm_idx);
            match (ov_next, lsm_next) {
                (Some((ok, ov)), Some((lk, _))) if ok <= lk.as_slice() => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    overlay_resume.push(0x00);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (Some(_), Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (Some((ok, ov)), None) => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    overlay_resume.push(0x00);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (None, Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (None, None) => break,
            }
        }
        Ok(())
    }

    /// Fill up to `limit` live merged entries `< max_key` (in descending order)
    /// within `prefix` using a single batched `LsmCursor` scan.
    pub(crate) fn fetch_merged_backward_batch(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        max_key: &[u8],
        limit: usize,
        store: &dyn SstChunkStore,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<()> {
        if limit == 0 {
            return Ok(());
        }
        let mut lsm_batch = Vec::with_capacity(limit.min(COUNT_BATCH_SIZE));
        let mut lsm_resume = max_key.to_vec();
        let mut lsm_done = self.overlay.is_cf_dropped(cf_id);
        let mut lsm_idx = 0usize;

        let mut overlay_resume = max_key.to_vec();
        let mut overlay_done = self.overlay.cf_map(cf_id).is_none();

        while out.len() < limit {
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                lsm_batch.clear();
                lsm_idx = 0;
                lsm_done = drive_cursor_batch_backward(
                    &mut self.lsm,
                    cf_id,
                    prefix,
                    &lsm_resume,
                    COUNT_BATCH_SIZE,
                    store,
                    &mut lsm_batch,
                )
                .map_err(LimboError::InternalError)?;
                if let Some((last_k, _)) = lsm_batch.last() {
                    lsm_resume.clear();
                    lsm_resume.extend_from_slice(last_k);
                } else {
                    lsm_done = true;
                }
            }

            while lsm_idx < lsm_batch.len()
                && self.overlay.get(cf_id, &lsm_batch[lsm_idx].0).is_some()
            {
                lsm_idx += 1;
            }
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                continue;
            }

            let ov_prev = if overlay_done {
                None
            } else {
                self.overlay.cf_map(cf_id).and_then(|map| {
                    map.range::<[u8], _>((
                        Bound::Included(prefix),
                        Bound::Excluded(overlay_resume.as_slice()),
                    ))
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
                })
            };
            if ov_prev.is_none() {
                overlay_done = true;
            }

            let lsm_prev = lsm_batch.get(lsm_idx);
            match (ov_prev, lsm_prev) {
                (Some((ok, ov)), Some((lk, _))) if ok >= lk.as_slice() => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (Some(_), Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (Some((ok, ov)), None) => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (None, Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (None, None) => break,
            }
        }
        Ok(())
    }

    /// Count all live merged keys matching `prefix` using batched `LsmCursor`
    /// forward iteration (avoids `O(N^2)` per-row re-seeking).
    pub(crate) fn count_merged(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        store: &dyn SstChunkStore,
    ) -> Result<usize> {
        let mut count = 0usize;
        if let Some(map) = self.overlay.cf_map(cf_id) {
            for (k, v) in map.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded)) {
                if !k.starts_with(prefix) {
                    break;
                }
                if matches!(v, OverlayEntry::Put(_)) {
                    count += 1;
                }
            }
        }
        if !self.overlay.is_cf_dropped(cf_id) {
            let mut batch = Vec::with_capacity(COUNT_BATCH_SIZE);
            let mut resume = prefix.to_vec();
            loop {
                batch.clear();
                let exhausted = drive_cursor_batch_forward(
                    &mut self.lsm,
                    cf_id,
                    prefix,
                    &resume,
                    COUNT_BATCH_SIZE,
                    store,
                    &mut batch,
                )
                .map_err(LimboError::InternalError)?;
                for (k, _) in &batch {
                    if self.overlay.get(cf_id, k).is_none() {
                        count += 1;
                    }
                }
                if exhausted {
                    break;
                }
                let Some((last_k, _)) = batch.last() else {
                    break;
                };
                resume.clear();
                resume.extend_from_slice(last_k);
                resume.push(0x00);
            }
        }
        Ok(count)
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
        let mut batch = Vec::with_capacity(COUNT_BATCH_SIZE);
        let mut resume = prefix.clone();
        loop {
            batch.clear();
            self.fetch_merged_forward_batch(cf_id, &prefix, &resume, COUNT_BATCH_SIZE, store, &mut batch)?;
            if batch.is_empty() {
                break;
            }
            if let Some((last_k, _)) = batch.last() {
                resume.clear();
                resume.extend_from_slice(last_k);
                resume.push(0x00);
            }
            for (k, _) in batch.drain(..) {
                keys_to_delete.push(k);
            }
        }
        for k in keys_to_delete {
            self.overlay.delete(cf_id, k);
        }
        self.bump_epoch();
        Ok(())
    }

    pub(crate) fn apply_savepoint(&mut self, action: SavepointAction) -> Result<()> {
        match action {
            SavepointAction::Begin(name) => {
                self.overlay.begin_savepoint(name);
            }
            SavepointAction::Release(name) => {
                if !self.overlay.release_savepoint(&name) {
                    return Err(LimboError::InternalError(format!(
                        "no such savepoint: {name}"
                    )));
                }
            }
            SavepointAction::RollbackTo(name) => {
                if !self.overlay.rollback_to_savepoint(&name) {
                    return Err(LimboError::InternalError(format!(
                        "no such savepoint: {name}"
                    )));
                }
                self.bump_epoch();
            }
            SavepointAction::BeginStmt => {
                self.overlay.begin_stmt_savepoint();
            }
            SavepointAction::ReleaseStmt => {
                if !self.overlay.release_stmt_savepoint() {
                    return Err(LimboError::InternalError(
                        "no active statement savepoint".to_string(),
                    ));
                }
            }
            SavepointAction::RollbackStmt => {
                if !self.overlay.rollback_to_stmt_savepoint() {
                    return Err(LimboError::InternalError(
                        "no active statement savepoint".to_string(),
                    ));
                }
                self.bump_epoch();
            }
        }
        Ok(())
    }

    pub(crate) fn commit_with_sink(&mut self, wal_sink: &dyn WalSink) -> Result<()> {
        if self.overlay.is_empty() && self.pending_flags == 0 && self.pending_request_id == 0 {
            self.pending_response_kind = RESP_EXEC;
            self.pending_rows_affected = 0;
            return Ok(());
        }
        let tx_seq = self.next_tx_seq;
        let flags = self.pending_flags;
        let response_kind = self.pending_response_kind;
        let request_id = self.pending_request_id;
        let rows_affected = self.pending_rows_affected;
        let batch = self.overlay.snapshot_to_wal_batch_with_kind(
            tx_seq,
            flags,
            request_id,
            rows_affected,
            response_kind,
        );
        let frame = encode_batch(&batch).map_err(|e| LimboError::InternalError(e.to_string()))?;
        wal_sink
            .append(&frame)
            .map_err(LimboError::InternalError)?;
        TxnOverlay::apply_to_lsm(&batch, &mut self.lsm);
        for op in &batch.ops {
            match op {
                WalOp::Put { cf_id, key, val } => {
                    let entry = self.cf_memtable_bytes.entry(*cf_id).or_insert(0);
                    *entry = entry.saturating_add(key.len()).saturating_add(val.len());
                }
                WalOp::Delete { cf_id, key } => {
                    let entry = self.cf_memtable_bytes.entry(*cf_id).or_insert(0);
                    *entry = entry.saturating_add(key.len());
                }
                WalOp::DropCf { cf_id } => {
                    self.cf_memtable_bytes.remove(cf_id);
                }
            }
        }
        self.overlay.clear();
        self.pending_flags = 0;
        self.pending_response_kind = RESP_EXEC;
        self.pending_request_id = 0;
        self.pending_rows_affected = 0;
        self.next_tx_seq = tx_seq.saturating_add(1);
        self.bump_epoch();
        Ok(())
    }

    pub(crate) fn rollback_state(&mut self) {
        self.overlay.clear();
        self.pending_flags = 0;
        self.pending_response_kind = RESP_EXEC;
        self.pending_request_id = 0;
        self.pending_rows_affected = 0;
        self.bump_epoch();
    }

    pub(crate) fn replay_wal_with_dedupe_state(
        &mut self,
        frames: &[&[u8]],
        checkpoint_lsn: u64,
        tolerate_corrupt_tail: bool,
    ) -> Result<(ReplaySummary, Vec<DedupeEntry>)> {
        let (summary, dedupe) = replay_frames_into_lsm_with_dedupe(
            &mut self.lsm,
            frames,
            checkpoint_lsn,
            tolerate_corrupt_tail,
        )
        .map_err(|e| LimboError::InternalError(e.to_string()))?;
        if summary.last_tx_seq >= self.next_tx_seq {
            self.next_tx_seq = summary.last_tx_seq.saturating_add(1);
        }
        if summary.frames_replayed > 0 {
            let replayed_bytes: usize = frames.iter().map(|f| f.len()).sum();
            let entry = self.cf_memtable_bytes.entry(0).or_insert(0);
            *entry = entry.saturating_add(replayed_bytes);
        }
        self.bump_epoch();
        Ok((summary, dedupe))
    }
}

/// Access abstraction allowing [`crate::cursor::MorzeCursor`] to share its
/// implementation between mutex-guarded [`MorzeRowEngine`] and lock-free
/// single-lane [`LaneRowEngine`].
pub trait StateAccess: Clone + Send + Sync + 'static {
    fn with_state<R>(&self, f: impl FnOnce(&EngineState) -> R) -> Result<R>;
    fn with_state_mut<R>(&self, f: impl FnOnce(&mut EngineState) -> R) -> Result<R>;
}

/// Mutex-backed [`StateAccess`] handle used by [`MorzeRowEngine`].
#[derive(Clone)]
pub struct MutexState(pub(crate) Arc<Mutex<EngineState>>);

impl StateAccess for MutexState {
    #[inline]
    fn with_state<R>(&self, f: impl FnOnce(&EngineState) -> R) -> Result<R> {
        let guard = self
            .0
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        Ok(f(&guard))
    }

    #[inline]
    fn with_state_mut<R>(&self, f: impl FnOnce(&mut EngineState) -> R) -> Result<R> {
        let mut guard = self
            .0
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        Ok(f(&mut guard))
    }
}

/// Single-lane cell backing [`LaneRowEngine`].
///
/// # Safety
/// Must be created, accessed, and dropped on a single owning lane thread.
/// Never share across threads. Re-entrant borrows on the owning thread are
/// caught immediately by the non-atomic `in_use` flag (no mutex, no atomics).
pub(crate) struct LaneStateCell {
    state: UnsafeCell<EngineState>,
    in_use: UnsafeCell<bool>,
}

// SAFETY: Single-lane ownership contract mirrors `ExtentFs` and `laneio::Ring`:
// `LaneRowEngine` and every cursor/connection opened from it are owned and
// polled exclusively on one lane thread. `Send`/`Sync` are required solely to
// satisfy `turso_core::RowStorageEngine: Send + Sync`.
unsafe impl Send for LaneStateCell {}
unsafe impl Sync for LaneStateCell {}

struct BorrowGuard<'a>(&'a mut bool);

impl Drop for BorrowGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        *self.0 = false;
    }
}

/// Lock-free single-lane [`StateAccess`] handle used by [`LaneRowEngine`].
#[derive(Clone)]
pub struct LaneState(pub(crate) Arc<LaneStateCell>);

impl StateAccess for LaneState {
    #[inline]
    fn with_state<R>(&self, f: impl FnOnce(&EngineState) -> R) -> Result<R> {
        // SAFETY: Single-lane ownership contract guarantees exclusive thread access.
        let in_use = unsafe { &mut *self.0.in_use.get() };
        assert!(!*in_use, "LaneRowEngine re-entrant access on same lane");
        *in_use = true;
        let _guard = BorrowGuard(in_use);
        let state = unsafe { &*self.0.state.get() };
        Ok(f(state))
    }

    #[inline]
    fn with_state_mut<R>(&self, f: impl FnOnce(&mut EngineState) -> R) -> Result<R> {
        // SAFETY: Single-lane ownership contract guarantees exclusive thread access.
        let in_use = unsafe { &mut *self.0.in_use.get() };
        assert!(!*in_use, "LaneRowEngine re-entrant access on same lane");
        *in_use = true;
        let _guard = BorrowGuard(in_use);
        let state = unsafe { &mut *self.0.state.get() };
        Ok(f(state))
    }
}

/// Mutex-guarded `turso_core::RowStorageEngine` implementation backed by
/// `morze-lsm` for standalone and multi-threaded test use.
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

    pub fn set_pending_commit_meta(&self, request_id: u64, rows_affected: u64) {
        self.set_pending_commit_meta_with_kind(request_id, rows_affected, RESP_EXEC);
    }

    pub fn set_pending_commit_meta_with_kind(
        &self,
        request_id: u64,
        rows_affected: u64,
        response_kind: u8,
    ) {
        let mut guard = self.state.lock().expect("row engine lock poisoned");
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
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        guard.replay_wal_with_dedupe_state(frames, checkpoint_lsn, tolerate_corrupt_tail)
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
            MutexState(self.state.clone()),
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
        guard.apply_savepoint(action)
    }

    fn commit(&self) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        guard.commit_with_sink(self.wal_sink.as_ref())
    }

    fn rollback(&self) -> Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| LimboError::InternalError("row engine lock poisoned".to_string()))?;
        guard.rollback_state();
        Ok(())
    }
}

/// Lock-free single-lane `turso_core::RowStorageEngine` implementation backed
/// by `UnsafeCell<EngineState>` (mirroring `ExtentFs` and `laneio::Ring`).
///
/// # Safety
/// Must be created, accessed, and dropped on a single owning lane thread.
/// Never share a `LaneRowEngine` or any cursor opened from it across threads.
pub struct LaneRowEngine {
    pub(crate) state: LaneState,
    pub(crate) store: Arc<dyn SstChunkStore>,
    pub(crate) wal_sink: Arc<dyn WalSink>,
}

impl LaneRowEngine {
    /// Create a new single-lane [`LaneRowEngine`].
    ///
    /// # Safety
    /// The caller MUST keep this engine and every cursor, connection, or
    /// [`LaneState`] handle derived from it strictly on a single owning lane
    /// thread. Re-entrant borrows on that thread panic immediately via a
    /// non-atomic `in_use` guard.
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
        }
    }

    /// Create an in-memory single-lane [`LaneRowEngine`].
    ///
    /// # Safety
    /// The caller MUST keep this engine and every cursor, connection, or
    /// [`LaneState`] handle derived from it strictly on a single owning lane
    /// thread.
    pub unsafe fn in_memory() -> Self {
        Self::new(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            Arc::new(InMemoryWalSink::new()),
        )
    }

    pub fn set_pager(&self, pager: Arc<Pager>) {
        let _ = self.state.with_state_mut(|s| {
            s.pager = Some(pager);
        });
    }

    pub fn register_binding(&self, root_page: i64, binding: TableBinding) {
        let _ = self.state.with_state_mut(|s| {
            s.bindings.insert(root_page, binding);
        });
    }

    pub fn set_pending_flags(&self, flags: u16) {
        let _ = self.state.with_state_mut(|s| {
            s.pending_flags |= flags;
        });
    }

    pub fn set_pending_commit_meta(&self, request_id: u64, rows_affected: u64) {
        self.set_pending_commit_meta_with_kind(request_id, rows_affected, RESP_EXEC);
    }

    pub fn set_pending_commit_meta_with_kind(
        &self,
        request_id: u64,
        rows_affected: u64,
        response_kind: u8,
    ) {
        let _ = self.state.with_state_mut(|s| {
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

    /// Borrow the underlying `LsmEngine` mutably for read-only cache/cursor
    /// operations without bumping `mutation_epoch`.
    pub fn with_lsm_mut_no_bump<R>(&self, f: impl FnOnce(&mut LsmEngine) -> R) -> Result<R> {
        self.state.with_state_mut(|s| f(&mut s.lsm))
    }

    pub fn install_manifest(&self, manifest: LsmManifest) -> Result<()> {
        self.state.with_state_mut(|s| {
            let cfg = s.lsm.config().clone();
            s.lsm = LsmEngine::open(cfg, manifest);
            s.overlay.clear();
            s.cf_memtable_bytes.clear();
            s.pending_flags = 0;
            s.pending_response_kind = RESP_EXEC;
            s.pending_request_id = 0;
            s.pending_rows_affected = 0;
            s.bump_epoch();
        })
    }

    /// Replace only the persisted `LsmManifest` while preserving live active and
    /// frozen memtables, extra-CF memtables, uncommitted overlay, memtable byte
    /// accounting, and any attached shared block cache.
    pub fn replace_manifest_preserve_memtables(&self, manifest: LsmManifest) -> Result<()> {
        self.state.with_state_mut(|s| {
            let new_ids: std::collections::HashSet<u128> =
                manifest.all_live_chunk_ids_128().into_iter().collect();
            let obsolete: Vec<morze_lsm::SstMeta> = s
                .lsm
                .manifest()
                .iter_all_ssts()
                .filter(|m| !new_ids.contains(&m.chunk_id_128()))
                .cloned()
                .collect();
            s.lsm.commit_compaction_cf(0, manifest, &obsolete);
        })
    }

    /// Estimated bytes written to active/frozen memtables since the last
    /// manifest install. (`morze_lsm::LsmEngine` does not expose per-CF
    /// memtable byte counters directly, so this is tracked per CF in
    /// `EngineState`.)
    pub fn lsm_memtable_bytes(&self) -> Result<usize> {
        self.state
            .with_state(|s| s.cf_memtable_bytes.values().copied().fold(0usize, usize::saturating_add))
    }

    pub fn stage_system_put(&self, cf_id: u32, key: Vec<u8>, val: Vec<u8>) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.overlay.put(cf_id, key, val);
            s.bump_epoch();
        })
    }

    pub fn stage_system_delete(&self, cf_id: u32, key: Vec<u8>) -> Result<()> {
        self.state.with_state_mut(|s| {
            s.overlay.delete(cf_id, key);
            s.bump_epoch();
        })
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
        Ok(Box::new(LaneLsmCursor::new(
            self.state.clone(),
            self.store.clone(),
            root_page,
            binding,
        )))
    }

    fn clear_table(&self, root_page: i64) -> Result<()> {
        self.state
            .with_state_mut(|s| s.clear_table_locked(root_page, self.store.as_ref()))?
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

/// Configure a cooperative VDBE step budget on `conn` via `turso_core`'s
/// built-in progress handler. When a query crosses `max_vm_steps`, execution
/// interrupts cleanly with `LimboError::Interrupt`.
pub fn set_max_vm_steps(conn: &Connection, max_vm_steps: Option<u64>) {
    match max_vm_steps {
        Some(limit) if limit > 0 => conn.set_progress_handler(limit, Some(Box::new(|| true))),
        _ => conn.set_progress_handler(0, None),
    }
}

/// Convenience handle bundling an in-memory `sqlite_schema` `Database` with a
/// lock-free single-lane [`LaneRowEngine`].
///
/// # Safety
/// Must be created, used, and dropped on a single owning lane thread.
pub struct LaneDbHandle {
    pub db: Arc<Database>,
    pub conn: Arc<Connection>,
    pub engine: Arc<LaneRowEngine>,
    pub chunk_store: Arc<dyn SstChunkStore>,
    pub wal_sink: Arc<dyn WalSink>,
}

impl LaneDbHandle {
    /// Open a new single-lane [`LaneDbHandle`] with explicit `LsmConfig`,
    /// `SstChunkStore`, and `WalSink`.
    ///
    /// # Safety
    /// Caller MUST keep this handle and every object derived from it strictly
    /// on a single owning lane thread.
    pub unsafe fn open(
        config: LsmConfig,
        chunk_store: Arc<dyn SstChunkStore>,
        wal_sink: Arc<dyn WalSink>,
    ) -> Result<Self> {
        Self::open_with_opts(config, DatabaseOpts::default(), chunk_store, wal_sink)
    }

    /// Open a new single-lane [`LaneDbHandle`] with explicit `DatabaseOpts`.
    ///
    /// # Safety
    /// Caller MUST keep this handle and every object derived from it strictly
    /// on a single owning lane thread.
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
        let io = Arc::new(MemoryIO::new());
        let options = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(opts);
        let db = Database::open_with_row_engine(io, ":memory:", options, engine.clone())?;
        let conn = db.connect()?;
        engine.set_pager(conn.get_pager());
        Ok(Self {
            db,
            conn,
            engine,
            chunk_store,
            wal_sink,
        })
    }

    /// Open an in-memory single-lane [`LaneDbHandle`] using default config and
    /// in-memory chunk store / WAL sink.
    ///
    /// # Safety
    /// Caller MUST keep this handle and every object derived from it strictly
    /// on a single owning lane thread.
    pub unsafe fn open_in_memory() -> Result<Self> {
        Self::open(
            LsmConfig::default(),
            Arc::new(InMemoryChunkStore::new()),
            Arc::new(InMemoryWalSink::new()),
        )
    }

    /// Install or clear a cooperative VDBE step budget for queries on this handle.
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

    /// Install or clear a cooperative VDBE step budget for queries on this handle.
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
            guard.bump_epoch();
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

    #[test]
    fn lane_row_engine_lock_free_crud_and_dedupe_replay() {
        let store = Arc::new(InMemoryChunkStore::new());
        let wal = Arc::new(InMemoryWalSink::new());
        // SAFETY: This test keeps `engine` and `cur` strictly on this thread.
        let engine = unsafe { LaneRowEngine::new(LsmConfig::default(), store.clone(), wal.clone()) };
        let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();

        for rowid in 1i64..=128 {
            let rec = ImmutableRecord::from_values(&[Value::from_i64(rowid * 3)], 1).unwrap();
            done(
                cur.insert(&BTreeKey::TableRowId((rowid, Some(&rec))))
                    .unwrap(),
            );
        }
        engine.set_pending_commit_meta(777, 128);
        engine.commit().unwrap();

        // Sequential forward & backward iteration over batch-prefetched cursor.
        done(cur.rewind().unwrap());
        let mut fwd = Vec::new();
        while let Some(id) = done(cur.rowid().unwrap()) {
            fwd.push(id);
            done(cur.next().unwrap());
        }
        assert_eq!(fwd, (1i64..=128).collect::<Vec<_>>());
        assert_eq!(done(cur.count().unwrap()), 128);

        done(cur.last().unwrap());
        let mut rev = Vec::new();
        while let Some(id) = done(cur.rowid().unwrap()) {
            rev.push(id);
            done(cur.prev().unwrap());
        }
        assert_eq!(rev, (1i64..=128).rev().collect::<Vec<_>>());

        // Replay WAL into a fresh LaneRowEngine and verify dedupe metadata.
        let frames = wal.snapshot_frames();
        let refs: Vec<&[u8]> = frames.iter().map(|f| f.as_slice()).collect();
        // SAFETY: This test keeps `replayed` strictly on this thread.
        let replayed = unsafe { LaneRowEngine::in_memory() };
        let (summary, dedupe) = replayed.replay_wal_with_dedupe(&refs, 0, true).unwrap();
        assert_eq!(summary.frames_replayed, 1);
        assert_eq!(dedupe.len(), 1);
        assert_eq!(dedupe[0].request_id, 777);
        assert_eq!(dedupe[0].rows_affected, 128);
    }

    struct ToggleWalSink {
        fail: std::sync::atomic::AtomicBool,
        frames: Mutex<Vec<Vec<u8>>>,
    }

    impl ToggleWalSink {
        fn new() -> Self {
            Self {
                fail: std::sync::atomic::AtomicBool::new(false),
                frames: Mutex::new(Vec::new()),
            }
        }

        fn set_fail(&self, fail: bool) {
            self.fail.store(fail, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl WalSink for ToggleWalSink {
        fn append(&self, frame: &[u8]) -> std::result::Result<(), String> {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err("injected wal append failure".to_string());
            }
            self.frames.lock().unwrap().push(frame.to_vec());
            Ok(())
        }
    }

    #[test]
    fn lane_db_handle_wal_failure_rolls_back_overlay_and_schema() {
        let store = Arc::new(InMemoryChunkStore::new());
        let wal = Arc::new(ToggleWalSink::new());
        // SAFETY: Strictly single-threaded test.
        let handle = unsafe { LaneDbHandle::open(LsmConfig::default(), store, wal.clone()) }.unwrap();

        handle
            .execute("CREATE TABLE keep(id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        handle
            .execute("INSERT INTO keep VALUES (1, 'ok');")
            .unwrap();
        let seq_before_fail = handle.engine.next_tx_seq().unwrap();
        let bytes_before_fail = handle.engine.lsm_memtable_bytes().unwrap();

        // Inject WAL failure during a transaction with DDL + DML.
        wal.set_fail(true);
        handle
            .execute("BEGIN; CREATE TABLE doomed(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO doomed VALUES (1, 'bad');")
            .unwrap();
        let err = handle.execute("COMMIT;").expect_err("COMMIT must fail on WAL error");
        assert!(
            err.to_string().contains("injected wal append failure"),
            "unexpected error: {err}"
        );
        // Commit failure is non-destructive and retryable: LSM / tx_seq / memtable bytes
        // are unchanged, and overlay stays staged until retry or explicit ROLLBACK.
        assert!(!handle.engine.drain_overlay_is_empty().unwrap());
        assert_eq!(handle.engine.next_tx_seq().unwrap(), seq_before_fail);
        assert_eq!(handle.engine.lsm_memtable_bytes().unwrap(), bytes_before_fail);

        // turso_core already exits the SQL transaction on COMMIT failure, so SQL
        // ROLLBACK reports no active transaction; callers explicitly roll back the
        // row engine overlay (which stays preserved on commit error for retry).
        assert!(handle.execute("ROLLBACK;").is_err());
        handle.engine.rollback().unwrap();
        assert!(handle.engine.drain_overlay_is_empty().unwrap());
        let tables = handle
            .query_rows("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name;")
            .unwrap();
        let table_names: Vec<String> = tables
            .iter()
            .map(|r| r[0].to_text().unwrap().to_string())
            .collect();
        assert_eq!(table_names, vec!["keep".to_string()]);
        assert!(handle.query_rows("SELECT * FROM doomed;").is_err());

        // Subsequent commit succeeds cleanly without leaking anything from `doomed`.
        wal.set_fail(false);
        handle
            .execute("CREATE TABLE after_fail(id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        handle
            .execute("INSERT INTO after_fail VALUES (2, 'good');")
            .unwrap();
        let rows = handle.query_rows("SELECT id, v FROM keep;").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_int(), Some(1));
        assert_eq!(rows[0][1].to_text(), Some("ok"));
        let rows2 = handle.query_rows("SELECT id, v FROM after_fail;").unwrap();
        assert_eq!(rows2.len(), 1);
        assert_eq!(rows2[0][0].as_int(), Some(2));
        assert_eq!(rows2[0][1].to_text(), Some("good"));
    }

    #[test]
    fn lane_db_handle_system_put_drop_cf_install_manifest_and_replay() {
        let store = Arc::new(InMemoryChunkStore::new());
        let wal = Arc::new(InMemoryWalSink::new());
        // SAFETY: Strictly single-threaded test.
        let handle =
            unsafe { LaneDbHandle::open(LsmConfig::default(), store.clone(), wal.clone()) }.unwrap();

        handle.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);").unwrap();
        // Stage system KV + DropCf(7) in the same overlay as DML.
        handle
            .engine
            .with_lsm_mut(|lsm| {
                lsm.put_cf(7, b"old_cf_key".to_vec(), b"old_cf_val".to_vec(), 1);
            })
            .unwrap();
        handle
            .engine
            .stage_system_put(0, b"__sys/k1".to_vec(), b"v1".to_vec())
            .unwrap();
        handle
            .engine
            .stage_system_put(0, b"__sys/tmp".to_vec(), b"gone".to_vec())
            .unwrap();
        handle
            .engine
            .stage_system_delete(0, b"__sys/tmp".to_vec())
            .unwrap();
        handle.engine.drop_cf_in_overlay(7).unwrap();
        assert!(!handle.engine.drain_overlay_is_empty().unwrap());

        handle.execute("INSERT INTO t VALUES (10, 'hello');").unwrap();
        assert!(handle.engine.drain_overlay_is_empty().unwrap());
        assert!(handle.engine.lsm_memtable_bytes().unwrap() > 0);

        let (cols, rows) = handle
            .query_rows_with_columns("SELECT id, v FROM t;")
            .unwrap();
        assert_eq!(cols, vec!["id".to_string(), "v".to_string()]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_int(), Some(10));

        // Verify system put applied and CF 7 was dropped.
        let sys_val = handle
            .engine
            .with_lsm_mut(|lsm| lsm.get_cf(0, b"__sys/k1"))
            .unwrap();
        assert!(matches!(sys_val, morze_lsm::LsmGet::Hit(Some(ref v)) if v == b"v1"));
        let cf7_val = handle
            .engine
            .with_lsm_mut(|lsm| lsm.get_cf(7, b"old_cf_key"))
            .unwrap();
        assert!(matches!(cf7_val, morze_lsm::LsmGet::Hit(None)));

        // Replay WAL frames into a fresh LaneDbHandle.
        let frames = wal.snapshot_frames();
        let refs: Vec<&[u8]> = frames.iter().map(|f| f.as_slice()).collect();
        let has_drop_cf = frames.iter().any(|f| {
            crate::wal::decode_batch(f)
                .map(|b| b.ops.iter().any(|op| matches!(op, WalOp::DropCf { cf_id: 7 })))
                .unwrap_or(false)
        });
        assert!(has_drop_cf, "expected WalOp::DropCf {{ cf_id: 7 }} in WAL");

        // SAFETY: Strictly single-threaded test.
        let replayed = unsafe { LaneDbHandle::open_in_memory() }.unwrap();
        let summary = replayed.engine.replay_wal(&refs, 0, true).unwrap();
        assert_eq!(summary.frames_replayed, frames.len());
        let replayed_sys = replayed
            .engine
            .with_lsm_mut(|lsm| lsm.get_cf(0, b"__sys/k1"))
            .unwrap();
        assert!(matches!(replayed_sys, morze_lsm::LsmGet::Hit(Some(ref v)) if v == b"v1"));

        // install_manifest replaces LsmEngine, preserves config, clears overlay & memtable bytes.
        let cfg_before = handle.engine.with_lsm(|lsm| lsm.config().max_cached_blocks).unwrap();
        handle
            .engine
            .stage_system_put(0, b"__sys/pending".to_vec(), b"drop_me".to_vec())
            .unwrap();
        let fresh_manifest = LsmManifest::new(handle.engine.with_lsm(|lsm| lsm.config().num_levels).unwrap());
        handle.engine.install_manifest(fresh_manifest).unwrap();
        assert!(handle.engine.drain_overlay_is_empty().unwrap());
        assert_eq!(handle.engine.lsm_memtable_bytes().unwrap(), 0);
        let cfg_after = handle.engine.with_lsm(|lsm| lsm.config().max_cached_blocks).unwrap();
        assert_eq!(cfg_before, cfg_after);

        handle.engine.clear_bindings().unwrap();
        handle.engine.set_next_tx_seq(42).unwrap();
        assert_eq!(handle.engine.next_tx_seq().unwrap(), 42);
        handle.set_max_vm_steps(Some(100_000));
        handle.set_max_vm_steps(None);
    }
}
