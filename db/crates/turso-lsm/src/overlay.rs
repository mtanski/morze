//! Per-transaction write overlay with O(ops_since_savepoint) rollback,
//! byte-budget enforcement, prefix clears, and zero-copy WAL commit drain.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use morze_lsm::LsmEngine;
use thiserror::Error;

use crate::wal::WalOpRef;

/// Default per-transaction overlay memory cap (64 MiB).
pub const DEFAULT_MAX_TX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum OverlayError {
    #[error("transaction overlay byte limit exceeded: {current} + {adding} > {limit} bytes")]
    TxBytesExceeded {
        current: usize,
        adding: usize,
        limit: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OverlayEntry {
    Put(Vec<u8>),
    Delete,
}

#[inline]
fn entry_bytes(key_len: usize, entry: &OverlayEntry) -> usize {
    match entry {
        OverlayEntry::Put(val) => key_len.saturating_add(val.len()),
        OverlayEntry::Delete => key_len,
    }
}

#[derive(Debug)]
enum UndoEntry {
    Key {
        cf_id: u32,
        key: Vec<u8>,
        prev: Option<OverlayEntry>,
    },
    DropCf {
        cf_id: u32,
        was_dropped: bool,
        prev_entries: BTreeMap<Vec<u8>, OverlayEntry>,
        prev_cleared_prefixes: BTreeSet<Vec<u8>>,
    },
    ClearPrefix {
        cf_id: u32,
        prefix: Vec<u8>,
        was_cleared: bool,
        removed_entries: BTreeMap<Vec<u8>, OverlayEntry>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SavepointKey {
    User(String),
    Stmt,
}

#[derive(Debug)]
struct SavepointFrame {
    key: SavepointKey,
    undo_len: usize,
}

#[derive(Debug)]
pub struct TxnOverlay {
    entries: BTreeMap<u32, BTreeMap<Vec<u8>, OverlayEntry>>,
    dropped_cfs: BTreeSet<u32>,
    cleared_prefixes: BTreeMap<u32, BTreeSet<Vec<u8>>>,
    undo: Vec<UndoEntry>,
    savepoints: Vec<SavepointFrame>,
    approx_bytes: usize,
    max_tx_bytes: usize,
}

impl Default for TxnOverlay {
    fn default() -> Self {
        Self::with_max_tx_bytes(DEFAULT_MAX_TX_BYTES)
    }
}

impl TxnOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_tx_bytes(max_tx_bytes: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            dropped_cfs: BTreeSet::new(),
            cleared_prefixes: BTreeMap::new(),
            undo: Vec::new(),
            savepoints: Vec::new(),
            approx_bytes: 0,
            max_tx_bytes,
        }
    }

    #[inline]
    pub fn approx_bytes(&self) -> usize {
        self.approx_bytes
    }

    #[inline]
    pub fn max_tx_bytes(&self) -> usize {
        self.max_tx_bytes
    }

    #[inline]
    pub fn set_max_tx_bytes(&mut self, max_tx_bytes: usize) {
        self.max_tx_bytes = max_tx_bytes;
    }

    pub fn is_empty(&self) -> bool {
        self.dropped_cfs.is_empty()
            && self.cleared_prefixes.values().all(BTreeSet::is_empty)
            && self.entries.values().all(BTreeMap::is_empty)
    }

    pub fn is_cf_dropped(&self, cf_id: u32) -> bool {
        self.dropped_cfs.contains(&cf_id)
    }

    pub fn is_key_prefix_cleared(&self, cf_id: u32, key: &[u8]) -> bool {
        self.cleared_prefixes
            .get(&cf_id)
            .is_some_and(|set| set.iter().any(|p| key.starts_with(p.as_slice())))
    }

    pub fn cleared_prefixes(&self, cf_id: u32) -> Option<&BTreeSet<Vec<u8>>> {
        self.cleared_prefixes.get(&cf_id)
    }

    pub fn cleared_prefixes_all(&self) -> &BTreeMap<u32, BTreeSet<Vec<u8>>> {
        &self.cleared_prefixes
    }

    pub fn dropped_cfs(&self) -> &BTreeSet<u32> {
        &self.dropped_cfs
    }

    pub fn get(&self, cf_id: u32, key: &[u8]) -> Option<&OverlayEntry> {
        self.entries.get(&cf_id)?.get(key)
    }

    pub fn cf_map(&self, cf_id: u32) -> Option<&BTreeMap<Vec<u8>, OverlayEntry>> {
        self.entries.get(&cf_id)
    }

    fn check_byte_budget(&self, prev_bytes: usize, new_bytes: usize) -> Result<(), OverlayError> {
        if self.max_tx_bytes == 0 {
            return Ok(());
        }
        let next = self
            .approx_bytes
            .saturating_sub(prev_bytes)
            .saturating_add(new_bytes);
        if next > self.max_tx_bytes {
            return Err(OverlayError::TxBytesExceeded {
                current: self.approx_bytes,
                adding: new_bytes.saturating_sub(prev_bytes),
                limit: self.max_tx_bytes,
            });
        }
        Ok(())
    }

    pub fn try_put(&mut self, cf_id: u32, key: Vec<u8>, val: Vec<u8>) -> Result<(), OverlayError> {
        let entry = OverlayEntry::Put(val);
        let new_bytes = entry_bytes(key.len(), &entry);
        let prev_bytes = self
            .entries
            .get(&cf_id)
            .and_then(|m| m.get(&key))
            .map(|e| entry_bytes(key.len(), e))
            .unwrap_or(0);
        self.check_byte_budget(prev_bytes, new_bytes)?;

        let map = self.entries.entry(cf_id).or_default();
        self.approx_bytes = self
            .approx_bytes
            .saturating_sub(prev_bytes)
            .saturating_add(new_bytes);
        if self.savepoints.is_empty() {
            map.insert(key, entry);
        } else {
            let prev = map.insert(key.clone(), entry);
            self.undo.push(UndoEntry::Key { cf_id, key, prev });
        }
        Ok(())
    }

    pub fn try_delete(&mut self, cf_id: u32, key: Vec<u8>) -> Result<(), OverlayError> {
        let new_bytes = key.len();
        let prev_bytes = self
            .entries
            .get(&cf_id)
            .and_then(|m| m.get(&key))
            .map(|e| entry_bytes(key.len(), e))
            .unwrap_or(0);
        self.check_byte_budget(prev_bytes, new_bytes)?;

        let map = self.entries.entry(cf_id).or_default();
        self.approx_bytes = self
            .approx_bytes
            .saturating_sub(prev_bytes)
            .saturating_add(new_bytes);
        if self.savepoints.is_empty() {
            map.insert(key, OverlayEntry::Delete);
        } else {
            let prev = map.insert(key.clone(), OverlayEntry::Delete);
            self.undo.push(UndoEntry::Key { cf_id, key, prev });
        }
        Ok(())
    }

    pub fn put(&mut self, cf_id: u32, key: Vec<u8>, val: Vec<u8>) {
        let _ = self.try_put(cf_id, key, val);
    }

    pub fn delete(&mut self, cf_id: u32, key: Vec<u8>) {
        let _ = self.try_delete(cf_id, key);
    }

    pub fn drop_cf(&mut self, cf_id: u32) {
        let was_dropped = !self.dropped_cfs.insert(cf_id);
        let prev_entries = self.entries.remove(&cf_id).unwrap_or_default();
        let prev_cleared_prefixes = self.cleared_prefixes.remove(&cf_id).unwrap_or_default();
        let removed_bytes: usize = prev_entries
            .iter()
            .map(|(k, v)| entry_bytes(k.len(), v))
            .chain(prev_cleared_prefixes.iter().map(Vec::len))
            .sum();
        self.approx_bytes = self.approx_bytes.saturating_sub(removed_bytes);
        if !self.savepoints.is_empty() {
            self.undo.push(UndoEntry::DropCf {
                cf_id,
                was_dropped,
                prev_entries,
                prev_cleared_prefixes,
            });
        }
    }

    /// Clear all uncommitted and persisted keys starting with `prefix` in `cf_id`
    /// using an O(1) prefix marker rather than per-row tombstones.
    pub fn clear_prefix(&mut self, cf_id: u32, prefix: Vec<u8>) {
        let mut removed_entries = BTreeMap::new();
        let mut removed_bytes = 0usize;
        if let Some(map) = self.entries.get_mut(&cf_id) {
            let matching: Vec<Vec<u8>> = map
                .range::<[u8], _>((Bound::Included(prefix.as_slice()), Bound::Unbounded))
                .take_while(|(k, _)| k.starts_with(prefix.as_slice()))
                .map(|(k, _)| k.clone())
                .collect();
            for k in matching {
                if let Some(v) = map.remove(&k) {
                    removed_bytes = removed_bytes.saturating_add(entry_bytes(k.len(), &v));
                    removed_entries.insert(k, v);
                }
            }
            if map.is_empty() {
                self.entries.remove(&cf_id);
            }
        }
        let was_cleared = !self
            .cleared_prefixes
            .entry(cf_id)
            .or_default()
            .insert(prefix.clone());
        let added_bytes = if was_cleared { 0 } else { prefix.len() };
        self.approx_bytes = self
            .approx_bytes
            .saturating_sub(removed_bytes)
            .saturating_add(added_bytes);
        if !self.savepoints.is_empty() {
            self.undo.push(UndoEntry::ClearPrefix {
                cf_id,
                prefix,
                was_cleared,
                removed_entries,
            });
        }
    }

    pub fn begin_savepoint(&mut self, name: String) {
        self.savepoints.push(SavepointFrame {
            key: SavepointKey::User(name),
            undo_len: self.undo.len(),
        });
    }

    pub fn begin_stmt_savepoint(&mut self) {
        self.savepoints.push(SavepointFrame {
            key: SavepointKey::Stmt,
            undo_len: self.undo.len(),
        });
    }

    pub fn release_savepoint(&mut self, name: &str) -> bool {
        self.release_savepoint_key(&SavepointKey::User(name.to_string()))
    }

    pub fn release_stmt_savepoint(&mut self) -> bool {
        self.release_savepoint_key(&SavepointKey::Stmt)
    }

    fn release_savepoint_key(&mut self, key: &SavepointKey) -> bool {
        let Some(pos) = self.savepoints.iter().rposition(|sp| &sp.key == key) else {
            return false;
        };
        self.savepoints.truncate(pos);
        if self.savepoints.is_empty() {
            self.undo.clear();
        }
        true
    }

    pub fn rollback_to_savepoint(&mut self, name: &str) -> bool {
        self.rollback_to_savepoint_key(&SavepointKey::User(name.to_string()))
    }

    pub fn rollback_to_stmt_savepoint(&mut self) -> bool {
        self.rollback_to_savepoint_key(&SavepointKey::Stmt)
    }

    fn rollback_to_savepoint_key(&mut self, key: &SavepointKey) -> bool {
        let Some(pos) = self.savepoints.iter().rposition(|sp| &sp.key == key) else {
            return false;
        };
        let target_len = self.savepoints[pos].undo_len;
        self.savepoints.truncate(pos + 1);
        while self.undo.len() > target_len {
            match self.undo.pop().expect("len checked") {
                UndoEntry::Key { cf_id, key, prev } => {
                    let map = self.entries.entry(cf_id).or_default();
                    let removed_bytes = map
                        .get(&key)
                        .map(|e| entry_bytes(key.len(), e))
                        .unwrap_or(0);
                    let restored_bytes = prev
                        .as_ref()
                        .map(|e| entry_bytes(key.len(), e))
                        .unwrap_or(0);
                    self.approx_bytes = self
                        .approx_bytes
                        .saturating_sub(removed_bytes)
                        .saturating_add(restored_bytes);
                    match prev {
                        Some(entry) => {
                            map.insert(key, entry);
                        }
                        None => {
                            map.remove(&key);
                        }
                    }
                }
                UndoEntry::DropCf {
                    cf_id,
                    was_dropped,
                    prev_entries,
                    prev_cleared_prefixes,
                } => {
                    if !was_dropped {
                        self.dropped_cfs.remove(&cf_id);
                    }
                    let restored_bytes: usize = prev_entries
                        .iter()
                        .map(|(k, v)| entry_bytes(k.len(), v))
                        .chain(prev_cleared_prefixes.iter().map(Vec::len))
                        .sum();
                    self.approx_bytes = self.approx_bytes.saturating_add(restored_bytes);
                    if prev_entries.is_empty() {
                        self.entries.remove(&cf_id);
                    } else {
                        self.entries.insert(cf_id, prev_entries);
                    }
                    if prev_cleared_prefixes.is_empty() {
                        self.cleared_prefixes.remove(&cf_id);
                    } else {
                        self.cleared_prefixes.insert(cf_id, prev_cleared_prefixes);
                    }
                }
                UndoEntry::ClearPrefix {
                    cf_id,
                    prefix,
                    was_cleared,
                    removed_entries,
                } => {
                    if !was_cleared {
                        self.approx_bytes = self.approx_bytes.saturating_sub(prefix.len());
                        if let Some(set) = self.cleared_prefixes.get_mut(&cf_id) {
                            set.remove(&prefix);
                            if set.is_empty() {
                                self.cleared_prefixes.remove(&cf_id);
                            }
                        }
                    }
                    if !removed_entries.is_empty() {
                        let restored_bytes: usize = removed_entries
                            .iter()
                            .map(|(k, v)| entry_bytes(k.len(), v))
                            .sum();
                        self.approx_bytes = self.approx_bytes.saturating_add(restored_bytes);
                        let map = self.entries.entry(cf_id).or_default();
                        for (k, v) in removed_entries {
                            map.insert(k, v);
                        }
                    }
                }
            }
        }
        true
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.dropped_cfs.clear();
        self.cleared_prefixes.clear();
        self.undo.clear();
        self.savepoints.clear();
        self.approx_bytes = 0;
    }

    /// Collect borrowed [`WalOpRef`] descriptors referencing overlay buffers
    /// directly (zero key/value cloning) for [`crate::wal::encode_batch_borrowed`].
    pub fn collect_wal_ops_ref(&self) -> Vec<WalOpRef<'_>> {
        let mut ops = Vec::new();
        for &cf_id in &self.dropped_cfs {
            ops.push(WalOpRef::DropCf { cf_id });
        }
        for (&cf_id, prefixes) in &self.cleared_prefixes {
            for prefix in prefixes {
                ops.push(WalOpRef::ClearPrefix {
                    cf_id,
                    prefix: prefix.as_slice(),
                });
            }
        }
        for (&cf_id, map) in &self.entries {
            for (key, entry) in map {
                match entry {
                    OverlayEntry::Put(val) => ops.push(WalOpRef::Put {
                        cf_id,
                        key: key.as_slice(),
                        val: val.as_slice(),
                    }),
                    OverlayEntry::Delete => ops.push(WalOpRef::Delete {
                        cf_id,
                        key: key.as_slice(),
                    }),
                }
            }
        }
        ops
    }

    /// Drain this overlay directly into `lsm` by moving every `Vec<u8>` key and
    /// value without cloning. Updates `cf_bytes` and `cleared` prefix masks.
    pub fn drain_apply_to_lsm(
        &mut self,
        tx_seq: u64,
        lsm: &mut LsmEngine,
        cf_bytes: &mut BTreeMap<u32, usize>,
        cleared: &mut BTreeMap<u32, BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>>,
    ) {
        let dropped = std::mem::take(&mut self.dropped_cfs);
        let cleared_prefixes = std::mem::take(&mut self.cleared_prefixes);
        let entries = std::mem::take(&mut self.entries);
        self.undo.clear();
        self.savepoints.clear();
        self.approx_bytes = 0;

        for cf_id in dropped {
            let _ = lsm.drop_cf(cf_id);
            cf_bytes.remove(&cf_id);
            cleared.remove(&cf_id);
        }
        for (cf_id, prefixes) in cleared_prefixes {
            let cf_cleared = cleared.entry(cf_id).or_default();
            for prefix in prefixes {
                cf_cleared.insert(prefix, BTreeSet::new());
            }
        }
        for (cf_id, map) in entries {
            for (key, entry) in map {
                match entry {
                    OverlayEntry::Put(val) => {
                        let bytes = cf_bytes.entry(cf_id).or_insert(0);
                        *bytes = bytes.saturating_add(key.len()).saturating_add(val.len());
                        if let Some(cf_cleared) = cleared.get_mut(&cf_id) {
                            for (prefix, live) in cf_cleared.iter_mut() {
                                if key.starts_with(prefix.as_slice()) {
                                    live.insert(key.clone());
                                }
                            }
                        }
                        lsm.put_cf(cf_id, key, val, tx_seq);
                    }
                    OverlayEntry::Delete => {
                        let bytes = cf_bytes.entry(cf_id).or_insert(0);
                        *bytes = bytes.saturating_add(key.len());
                        if let Some(cf_cleared) = cleared.get_mut(&cf_id) {
                            for (prefix, live) in cf_cleared.iter_mut() {
                                if key.starts_with(prefix.as_slice()) {
                                    live.remove(&key);
                                }
                            }
                        }
                        lsm.delete_cf(cf_id, key, tx_seq);
                    }
                }
            }
        }
    }
}
