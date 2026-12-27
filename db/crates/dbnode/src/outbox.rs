//! Exact-once cross-shard `OutboxDrainer` and TTL-bounded `TempPinTable`.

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
/// with `outbox_seq <= acked_seq` are deleted only after the target shard
/// acknowledges the batch.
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

    /// Number of unacknowledged rows waiting across all targets for `source_shard_id`.
    pub fn pending_count_for_source(&self, source_shard_id: u64) -> u64 {
        self.queues
            .iter()
            .filter(|&(&(src, _), _)| src == source_shard_id)
            .map(|(_, m)| m.len() as u64)
            .sum()
    }

    /// Total number of unacknowledged rows across all shard pairs.
    pub fn total_pending(&self) -> usize {
        self.queues.values().map(|m| m.len()).sum()
    }

    /// Return all `(source_shard_id, target_shard_id)` pairs with queued items.
    pub fn pending_pairs(&self) -> Vec<(u64, u64)> {
        self.queues.keys().copied().collect()
    }

    /// Drain up to `max_batch` entries for `(source_shard_id, target_shard_id)` in
    /// ascending `outbox_seq` order. On error, no source rows are deleted.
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
        if max_batch == 0 {
            return Ok(None);
        }
        let key = (source_shard_id, target_shard_id);
        let limit = max_batch;
        let batch: Vec<OutboxBatchItem> = {
            let Some(q) = self.queues.get(&key) else {
                return Ok(None);
            };
            if q.is_empty() {
                return Ok(None);
            }
            q.values().take(limit).cloned().collect()
        };

        let max_sent_seq = batch.last().map(|item| item.outbox_seq).unwrap_or(0);
        let acked_seq = send_fn(source_shard_id, target_shard_id, batch)?.min(max_sent_seq);

        let prev = self.acked_seqs.get(&key).copied().unwrap_or(0);
        let new_acked = prev.max(acked_seq);
        self.acked_seqs.insert(key, new_acked);

        let mut deleted_rows = 0usize;
        let remove_entry = if let Some(q) = self.queues.get_mut(&key) {
            let to_remove: Vec<u64> = q.range(..=new_acked).map(|(&seq, _)| seq).collect();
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

/// Maximum number of entries retained in [`TempPinTable`].
pub const MAX_TEMP_PIN_ENTRIES: usize = 10_000;

/// Maximum TTL allowed for a single temporary pin (1 hour).
pub const MAX_TEMP_PIN_TTL_MS: u64 = 3_600_000;

const PIN_MAGIC: [u8; 4] = *b"MTPT";

/// TTL-bounded temporary pin table preventing GC of in-flight referenced objects.
#[derive(Debug, Clone, Default)]
pub struct TempPinTable {
    pins: BTreeMap<Vec<u8>, (u64, u64)>,
}

impl TempPinTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pin `target_hash` until `now_ms + min(ttl_ms, MAX_TEMP_PIN_TTL_MS)`.
    pub fn pin(&mut self, target_hash: Vec<u8>, ttl_ms: u64, now_ms: u64) -> Result<u64, String> {
        let clamped_ttl = ttl_ms.min(MAX_TEMP_PIN_TTL_MS);
        let expires_at_ms = now_ms.saturating_add(clamped_ttl);
        self.pin_until(target_hash, expires_at_ms, now_ms)
    }

    /// Pin `target_hash` until `min(expires_at_ms, now_ms + MAX_TEMP_PIN_TTL_MS)`.
    pub fn pin_until(
        &mut self,
        target_hash: Vec<u8>,
        expires_at_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        if target_hash.len() > morzedb_proto::MAX_KEY_BYTES {
            return Err(format!(
                "temp pin key length {} exceeds max {}",
                target_hash.len(),
                morzedb_proto::MAX_KEY_BYTES
            ));
        }
        if expires_at_ms <= now_ms {
            return Err("temp pin expires_at_ms must be > now_ms".to_string());
        }
        let clamped_exp = expires_at_ms.min(now_ms.saturating_add(MAX_TEMP_PIN_TTL_MS));
        if !self.pins.contains_key(&target_hash) && self.pins.len() >= MAX_TEMP_PIN_ENTRIES {
            self.reap_expired(now_ms);
            if self.pins.len() >= MAX_TEMP_PIN_ENTRIES {
                return Err("temp pin table full of active pins".to_string());
            }
        }
        let entry = self
            .pins
            .entry(target_hash)
            .and_modify(|(exp, rc)| {
                if *exp <= now_ms || *rc == 0 {
                    *exp = clamped_exp;
                    *rc = 1;
                } else {
                    if clamped_exp > *exp {
                        *exp = clamped_exp;
                    }
                    *rc = rc.saturating_add(1);
                }
            })
            .or_insert((clamped_exp, 1));
        Ok(entry.0)
    }

    /// Return whether `target_hash` holds an active unexpired pin at `now_ms`.
    pub fn is_pinned(&self, target_hash: &[u8], now_ms: u64) -> bool {
        self.pins
            .get(target_hash)
            .is_some_and(|&(exp, rc)| rc > 0 && exp > now_ms)
    }

    /// Decrement the refcount for `target_hash`, removing it when it reaches zero.
    pub fn unpin(&mut self, target_hash: &[u8]) -> bool {
        let should_remove = match self.pins.get_mut(target_hash) {
            Some((_, rc)) => {
                *rc = rc.saturating_sub(1);
                *rc == 0
            }
            None => return false,
        };
        if should_remove {
            self.pins.remove(target_hash);
            true
        } else {
            false
        }
    }

    /// Remove all expired or zero-refcount entries, returning the count reaped.
    pub fn reap_expired(&mut self, now_ms: u64) -> usize {
        let before = self.pins.len();
        self.pins.retain(|_, (exp, rc)| *rc > 0 && *exp > now_ms);
        before - self.pins.len()
    }

    pub fn len(&self) -> usize {
        self.pins.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pins.is_empty()
    }

    /// Return `true` only when `ref_count == 0`, the outbox barrier caught up,
    /// and no active pin exists for `target_hash` at `now_ms`.
    pub fn can_gc_target(
        &self,
        target_hash: &[u8],
        ref_count: u64,
        now_ms: u64,
        global_outbox_caught_up: bool,
    ) -> bool {
        ref_count == 0 && global_outbox_caught_up && !self.is_pinned(target_hash, now_ms)
    }

    /// Encode the pin table into a bounded binary format.
    pub fn try_serialize(&self) -> Result<Vec<u8>, String> {
        let count = self.pins.len();
        if count > MAX_TEMP_PIN_ENTRIES {
            return Err(format!(
                "temp pin table entry count {count} exceeds max {MAX_TEMP_PIN_ENTRIES}"
            ));
        }
        let mut out = Vec::with_capacity(8 + count * 32);
        out.extend_from_slice(&PIN_MAGIC);
        out.extend_from_slice(&(count as u32).to_le_bytes());
        for (key, &(expires_at_ms, ref_count)) in &self.pins {
            if key.len() > morzedb_proto::MAX_KEY_BYTES {
                return Err(format!(
                    "temp pin key length {} exceeds max {}",
                    key.len(),
                    morzedb_proto::MAX_KEY_BYTES
                ));
            }
            out.extend_from_slice(&(key.len() as u32).to_le_bytes());
            out.extend_from_slice(key);
            out.extend_from_slice(&expires_at_ms.to_le_bytes());
            out.extend_from_slice(&ref_count.to_le_bytes());
        }
        Ok(out)
    }

    /// Decode a pin table produced by [`Self::try_serialize`].
    pub fn deserialize(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 8 {
            return Err(format!(
                "temp pin table too short: {} bytes (min 8)",
                bytes.len()
            ));
        }
        if bytes[0..4] != PIN_MAGIC {
            return Err("invalid temp pin table magic".to_string());
        }
        let count = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
        if count > MAX_TEMP_PIN_ENTRIES {
            return Err(format!(
                "temp pin table entry count {count} exceeds max {MAX_TEMP_PIN_ENTRIES}"
            ));
        }
        let mut off = 8usize;
        let mut pins = BTreeMap::new();
        for _ in 0..count {
            let len_slice = bytes
                .get(off..off.saturating_add(4))
                .ok_or_else(|| "truncated temp pin key length".to_string())?;
            let key_len =
                u32::from_le_bytes([len_slice[0], len_slice[1], len_slice[2], len_slice[3]])
                    as usize;
            off += 4;
            if key_len > morzedb_proto::MAX_KEY_BYTES {
                return Err(format!(
                    "temp pin key length {key_len} exceeds max {}",
                    morzedb_proto::MAX_KEY_BYTES
                ));
            }
            let entry_end = off
                .checked_add(key_len)
                .and_then(|n| n.checked_add(16))
                .ok_or_else(|| "temp pin entry offset overflow".to_string())?;
            let entry_slice = bytes
                .get(off..entry_end)
                .ok_or_else(|| "truncated temp pin entry".to_string())?;
            let key = entry_slice[..key_len].to_vec();
            let exp_bytes = &entry_slice[key_len..key_len + 8];
            let rc_bytes = &entry_slice[key_len + 8..key_len + 16];
            let expires_at_ms = u64::from_le_bytes([
                exp_bytes[0],
                exp_bytes[1],
                exp_bytes[2],
                exp_bytes[3],
                exp_bytes[4],
                exp_bytes[5],
                exp_bytes[6],
                exp_bytes[7],
            ]);
            let ref_count = u64::from_le_bytes([
                rc_bytes[0],
                rc_bytes[1],
                rc_bytes[2],
                rc_bytes[3],
                rc_bytes[4],
                rc_bytes[5],
                rc_bytes[6],
                rc_bytes[7],
            ]);
            off = entry_end;
            if ref_count == 0 {
                return Err("invalid zero temp pin ref_count".to_string());
            }
            if pins.insert(key, (expires_at_ms, ref_count)).is_some() {
                return Err("duplicate temp pin key".to_string());
            }
        }
        if off != bytes.len() {
            return Err(format!(
                "trailing bytes after temp pin table: {} bytes",
                bytes.len() - off
            ));
        }
        Ok(Self { pins })
    }
}
