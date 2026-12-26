//! Per-transaction write overlay with O(ops_since_savepoint) rollback.

use std::collections::{BTreeMap, BTreeSet};

use morze_lsm::LsmEngine;

use crate::wal::{WalBatch, WalOp, RESP_EXEC};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OverlayEntry {
    Put(Vec<u8>),
    Delete,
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

#[derive(Debug, Default)]
pub struct TxnOverlay {
    entries: BTreeMap<u32, BTreeMap<Vec<u8>, OverlayEntry>>,
    dropped_cfs: BTreeSet<u32>,
    undo: Vec<UndoEntry>,
    savepoints: Vec<SavepointFrame>,
}

impl TxnOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.dropped_cfs.is_empty() && self.entries.values().all(BTreeMap::is_empty)
    }

    pub fn is_cf_dropped(&self, cf_id: u32) -> bool {
        self.dropped_cfs.contains(&cf_id)
    }

    pub fn get(&self, cf_id: u32, key: &[u8]) -> Option<&OverlayEntry> {
        self.entries.get(&cf_id)?.get(key)
    }

    pub fn cf_map(&self, cf_id: u32) -> Option<&BTreeMap<Vec<u8>, OverlayEntry>> {
        self.entries.get(&cf_id)
    }

    pub fn put(&mut self, cf_id: u32, key: Vec<u8>, val: Vec<u8>) {
        let map = self.entries.entry(cf_id).or_default();
        if self.savepoints.is_empty() {
            map.insert(key, OverlayEntry::Put(val));
        } else {
            let prev = map.insert(key.clone(), OverlayEntry::Put(val));
            self.undo.push(UndoEntry::Key { cf_id, key, prev });
        }
    }

    pub fn delete(&mut self, cf_id: u32, key: Vec<u8>) {
        let map = self.entries.entry(cf_id).or_default();
        if self.savepoints.is_empty() {
            map.insert(key, OverlayEntry::Delete);
        } else {
            let prev = map.insert(key.clone(), OverlayEntry::Delete);
            self.undo.push(UndoEntry::Key { cf_id, key, prev });
        }
    }

    pub fn drop_cf(&mut self, cf_id: u32) {
        let was_dropped = !self.dropped_cfs.insert(cf_id);
        let prev_entries = self.entries.remove(&cf_id).unwrap_or_default();
        if !self.savepoints.is_empty() {
            self.undo.push(UndoEntry::DropCf {
                cf_id,
                was_dropped,
                prev_entries,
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
                } => {
                    if !was_dropped {
                        self.dropped_cfs.remove(&cf_id);
                    }
                    if prev_entries.is_empty() {
                        self.entries.remove(&cf_id);
                    } else {
                        self.entries.insert(cf_id, prev_entries);
                    }
                }
            }
        }
        true
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.dropped_cfs.clear();
        self.undo.clear();
        self.savepoints.clear();
    }

    pub fn snapshot_to_wal_batch(&self, tx_seq: u64, flags: u16) -> WalBatch {
        self.snapshot_to_wal_batch_with_meta(tx_seq, flags, 0, 0)
    }

    pub fn snapshot_to_wal_batch_with_meta(
        &self,
        tx_seq: u64,
        flags: u16,
        request_id: u64,
        rows_affected: u64,
    ) -> WalBatch {
        self.snapshot_to_wal_batch_with_kind(tx_seq, flags, request_id, rows_affected, RESP_EXEC)
    }

    pub fn snapshot_to_wal_batch_with_kind(
        &self,
        tx_seq: u64,
        flags: u16,
        request_id: u64,
        rows_affected: u64,
        response_kind: u8,
    ) -> WalBatch {
        let mut ops = Vec::new();
        for &cf_id in &self.dropped_cfs {
            ops.push(WalOp::DropCf { cf_id });
        }
        for (&cf_id, map) in &self.entries {
            for (key, entry) in map {
                match entry {
                    OverlayEntry::Put(val) => ops.push(WalOp::Put {
                        cf_id,
                        key: key.clone(),
                        val: val.clone(),
                    }),
                    OverlayEntry::Delete => ops.push(WalOp::Delete {
                        cf_id,
                        key: key.clone(),
                    }),
                }
            }
        }
        WalBatch {
            flags,
            response_kind,
            request_id,
            tx_seq,
            rows_affected,
            ops,
        }
    }

    pub fn drain_to_wal_batch(&mut self, tx_seq: u64, flags: u16) -> WalBatch {
        self.drain_to_wal_batch_with_meta(tx_seq, flags, 0, 0)
    }

    pub fn drain_to_wal_batch_with_meta(
        &mut self,
        tx_seq: u64,
        flags: u16,
        request_id: u64,
        rows_affected: u64,
    ) -> WalBatch {
        let mut ops = Vec::new();
        let dropped = std::mem::take(&mut self.dropped_cfs);
        let entries = std::mem::take(&mut self.entries);
        self.undo.clear();
        self.savepoints.clear();

        for cf_id in dropped {
            ops.push(WalOp::DropCf { cf_id });
        }
        for (cf_id, map) in entries {
            for (key, entry) in map {
                match entry {
                    OverlayEntry::Put(val) => ops.push(WalOp::Put { cf_id, key, val }),
                    OverlayEntry::Delete => ops.push(WalOp::Delete { cf_id, key }),
                }
            }
        }
        WalBatch {
            flags,
            response_kind: RESP_EXEC,
            request_id,
            tx_seq,
            rows_affected,
            ops,
        }
    }

    pub fn apply_to_lsm(batch: &WalBatch, engine: &mut LsmEngine) {
        for op in &batch.ops {
            match op {
                WalOp::Put { cf_id, key, val } => {
                    engine.put_cf(*cf_id, key.clone(), val.clone(), batch.tx_seq);
                }
                WalOp::Delete { cf_id, key } => {
                    engine.delete_cf(*cf_id, key.clone(), batch.tx_seq);
                }
                WalOp::DropCf { cf_id } => {
                    let _ = engine.drop_cf(*cf_id);
                }
            }
        }
    }
}
