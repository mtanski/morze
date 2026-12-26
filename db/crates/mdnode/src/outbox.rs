//! Exact-once cross-shard `OutboxDrainer` and TTL-based `TempPinTable`.

use std::collections::BTreeMap;

use morzedb_proto::OutboxEntry;
use serde::{Deserialize, Serialize};

/// One queued cross-shard outbox delta entry awaiting delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxBatchItem {
    pub outbox_seq: u64,
    pub op_kind: String,
    pub target_hash: Vec<u8>,
    pub delta: i64,
}

impl OutboxBatchItem {
    pub fn to_proto(&self) -> OutboxEntry {
        OutboxEntry {
            outbox_seq: self.outbox_seq,
            op_kind: self.op_kind.clone(),
            target_hash: self.target_hash.clone(),
            delta: self.delta,
        }
    }

    pub fn from_proto(entry: &OutboxEntry) -> Self {
        Self {
            outbox_seq: entry.outbox_seq,
            op_kind: entry.op_kind.clone(),
            target_hash: entry.target_hash.clone(),
            delta: entry.delta,
        }
    }
}

/// Outcome of draining a single `(source_shard_id, target_shard_id)` batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainResult {
    pub source_shard_id: u64,
    pub target_shard_id: u64,
    pub acked_seq: u64,
    pub deleted_rows: usize,
}

/// Exact-once outbox drainer keyed by `(source_shard_id, target_shard_id)`.
///
/// Entries are drained strictly in ascending `outbox_seq` order. Source rows
/// with `outbox_seq <= acked_seq` are deleted ONLY after the target shard
/// acknowledges the batch. If a crash or dropped ack occurs anywhere, the
/// retained rows are replayed on retry and deduplicated by the target shard's
/// watermark.
#[derive(Debug, Clone, Default)]
pub struct OutboxDrainer {
    queues: BTreeMap<(u64, u64), BTreeMap<u64, OutboxBatchItem>>,
    acked_seqs: BTreeMap<(u64, u64), u64>,
}

impl OutboxDrainer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue a single outbox item for delivery from `source_shard_id` to `target_shard_id`.
    pub fn enqueue(
        &mut self,
        source_shard_id: u64,
        target_shard_id: u64,
        item: OutboxBatchItem,
    ) {
        self.queues
            .entry((source_shard_id, target_shard_id))
            .or_default()
            .insert(item.outbox_seq, item);
    }

    /// Return the highest acknowledged `outbox_seq` for `(source_shard_id, target_shard_id)`.
    pub fn acked_seq(&self, source_shard_id: u64, target_shard_id: u64) -> u64 {
        self.acked_seqs
            .get(&(source_shard_id, target_shard_id))
            .copied()
            .unwrap_or(0)
    }

    /// Number of unacknowledged rows waiting for `(source_shard_id, target_shard_id)`.
    pub fn pending_count(&self, source_shard_id: u64, target_shard_id: u64) -> usize {
        self.queues
            .get(&(source_shard_id, target_shard_id))
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// Total number of unacknowledged rows across all shard pairs.
    pub fn total_pending(&self) -> usize {
        self.queues.values().map(|m| m.len()).sum()
    }

    /// Return all `(source_shard_id, target_shard_id)` pairs with queued items.
    pub fn pending_pairs(&self) -> Vec<(u64, u64)> {
        self.queues.keys().copied().collect()
    }

    /// Drain up to `max_batch` entries for `(source_shard_id, target_shard_id)` in ascending
    /// `outbox_seq` order.
    ///
    /// `send_fn(source_shard_id, target_shard_id, batch)` must return the target's
    /// durable `acked_seq` (`last_seq`). On error, NO source rows are deleted.
    pub fn drain_pair<F>(
        &mut self,
        source_shard_id: u64,
        target_shard_id: u64,
        max_batch: usize,
        mut send_fn: F,
    ) -> Result<Option<DrainResult>, String>
    where
        F: FnMut(u64, u64, Vec<OutboxBatchItem>) -> Result<u64, String>,
    {
        let key = (source_shard_id, target_shard_id);
        let limit = max_batch.max(1);
        let batch: Vec<OutboxBatchItem> = {
            let Some(q) = self.queues.get(&key) else {
                return Ok(None);
            };
            if q.is_empty() {
                return Ok(None);
            }
            q.values().take(limit).cloned().collect()
        };

        let acked_seq = send_fn(source_shard_id, target_shard_id, batch)?;

        // Advance watermark and delete ONLY rows <= acked_seq.
        let prev = self.acked_seqs.get(&key).copied().unwrap_or(0);
        let new_acked = prev.max(acked_seq);
        self.acked_seqs.insert(key, new_acked);

        let mut deleted_rows = 0usize;
        let remove_entry = if let Some(q) = self.queues.get_mut(&key) {
            let to_remove: Vec<u64> = q
                .range(..=new_acked)
                .map(|(&seq, _)| seq)
                .collect();
            deleted_rows = to_remove.len();
            for seq in to_remove {
                q.remove(&seq);
            }
            q.is_empty()
        } else {
            false
        };
        if remove_entry {
            self.queues.remove(&key);
        }

        Ok(Some(DrainResult {
            source_shard_id,
            target_shard_id,
            acked_seq: new_acked,
            deleted_rows,
        }))
    }

    /// Attempt to drain one batch from every pending `(source, target)` pair.
    pub fn drain_all<F>(
        &mut self,
        max_batch: usize,
        mut send_fn: F,
    ) -> Vec<Result<DrainResult, String>>
    where
        F: FnMut(u64, u64, Vec<OutboxBatchItem>) -> Result<u64, String>,
    {
        let pairs = self.pending_pairs();
        let mut results = Vec::new();
        for (src, dst) in pairs {
            match self.drain_pair(src, dst, max_batch, &mut send_fn) {
                Ok(Some(r)) => results.push(Ok(r)),
                Ok(None) => {}
                Err(e) => results.push(Err(e)),
            }
        }
        results
    }
}

/// TTL-bounded temporary pin table preventing GC of in-flight referenced objects/chunks.
#[derive(Debug, Clone, Default)]
pub struct TempPinTable {
    pins: BTreeMap<Vec<u8>, u64>,
}

impl TempPinTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pin `target_hash` until `now_ms + ttl_ms`, returning the expiry timestamp.
    pub fn pin(&mut self, target_hash: Vec<u8>, ttl_ms: u64, now_ms: u64) -> u64 {
        let expires_at_ms = now_ms.saturating_add(ttl_ms);
        let entry = self
            .pins
            .entry(target_hash)
            .and_modify(|exp| {
                if expires_at_ms > *exp {
                    *exp = expires_at_ms;
                }
            })
            .or_insert(expires_at_ms);
        *entry
    }

    /// Return `true` if `target_hash` is currently pinned and unexpired at `now_ms`.
    pub fn is_pinned(&self, target_hash: &[u8], now_ms: u64) -> bool {
        self.pins
            .get(target_hash)
            .is_some_and(|&exp| exp > now_ms)
    }

    /// Remove all pins with `expires_at_ms <= now_ms`, returning the count reaped.
    pub fn reap_expired(&mut self, now_ms: u64) -> usize {
        let before = self.pins.len();
        self.pins.retain(|_, exp| *exp > now_ms);
        before - self.pins.len()
    }

    pub fn len(&self) -> usize {
        self.pins.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pins.is_empty()
    }
}
