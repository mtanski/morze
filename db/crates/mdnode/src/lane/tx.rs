//! Cooperative per-shard locks, idempotent retry dedupe ring, and lane-local
//! interactive transaction table.

use std::collections::{BTreeMap, HashMap, VecDeque};

use morzedb_proto::RpcResponse;

/// Default interactive transaction TTL if the client passes `0`.
const DEFAULT_TX_TTL_MS: u64 = 5_000;
/// Maximum interactive transaction TTL allowed.
const MAX_TX_TTL_MS: u64 = 60_000;

/// Maximum number of fibers queued on a single shard's cooperative lock.
pub const MAX_LOCK_WAITERS: usize = 256;

/// Single-threaded cooperative lock for a shard on a lane thread.
#[derive(Default)]
pub(super) struct ShardLock {
    pub(super) locked: bool,
    waiters: VecDeque<u64>,
}

impl ShardLock {
    pub(super) fn try_acquire(&mut self) -> bool {
        if self.locked {
            false
        } else {
            self.locked = true;
            true
        }
    }

    pub(super) fn release(&mut self) {
        self.locked = false;
    }

    pub(super) fn release_and_next_waiter(&mut self) -> Option<u64> {
        self.locked = false;
        self.waiters.pop_front()
    }

    pub(super) fn pop_next_waiter(&mut self) -> Option<u64> {
        self.waiters.pop_front()
    }

    pub(super) fn remove_waiter(&mut self, fiber_id: u64) {
        self.waiters.retain(|&id| id != fiber_id);
    }

    pub(super) fn enqueue_waiter(&mut self, fiber_id: u64) -> bool {
        if self.waiters.contains(&fiber_id) {
            return true;
        }
        if self.waiters.len() >= MAX_LOCK_WAITERS {
            return false;
        }
        self.waiters.push_back(fiber_id);
        true
    }
}

/// Maximum total cached response bytes per shard `DedupeRing`.
const MAX_DEDUPE_BYTES: usize = 16 * 1024 * 1024;

fn estimate_rpc_response_bytes(resp: &RpcResponse) -> usize {
    match resp {
        RpcResponse::Exec { .. }
        | RpcResponse::TxCommit { .. }
        | RpcResponse::TxRollback
        | RpcResponse::Ddl { .. }
        | RpcResponse::Split { .. }
        | RpcResponse::Compact { .. }
        | RpcResponse::OutboxApply { .. }
        | RpcResponse::TempPin { .. }
        | RpcResponse::Drain { .. }
        | RpcResponse::TxBegin { .. } => 64,
        RpcResponse::ExecBatch { results, .. } => 64 + results.len() * 16,
        RpcResponse::Query {
            columns,
            rows,
            next_cursor,
            ..
        } => {
            64 + next_cursor.len()
                + columns.iter().map(|c| c.len()).sum::<usize>()
                + rows.len() * 32
        }
        RpcResponse::TxStep { columns, rows, .. } => {
            64 + columns.iter().map(|c| c.len()).sum::<usize>() + rows.len() * 32
        }
        RpcResponse::Error(e) => 64 + e.message.len() + e.owner_addr.len(),
        RpcResponse::ScanRange { pairs, .. } => {
            64 + pairs.iter().map(|p| p.key.len() + p.val.len()).sum::<usize>()
        }
        RpcResponse::SkipScanPrefixes { prefixes, .. } => {
            64 + prefixes.iter().map(|p| p.len()).sum::<usize>()
        }
        RpcResponse::QueryOutbox { watermarks, .. } => 64 + watermarks.len() * 16,
        RpcResponse::SyncRoutes {
            routes,
            table_groups,
            ..
        } => 64 + routes.len() * 128 + table_groups.len() * 128,
        RpcResponse::Health { status, .. } => 64 + status.len(),
    }
}

/// Bounded ring buffer caching recent `(request_id, RpcResponse)` results for idempotent retries.
pub(super) struct DedupeRing {
    cap: usize,
    max_bytes: usize,
    total_bytes: usize,
    order: VecDeque<u64>,
    map: HashMap<u64, (RpcResponse, usize)>,
}

impl DedupeRing {
    pub(super) fn new(cap: usize) -> Self {
        Self::with_max_bytes(cap, MAX_DEDUPE_BYTES)
    }

    pub(super) fn with_max_bytes(cap: usize, max_bytes: usize) -> Self {
        Self {
            cap: cap.max(1),
            max_bytes: max_bytes.max(64),
            total_bytes: 0,
            order: VecDeque::with_capacity(cap.min(256)),
            map: HashMap::new(),
        }
    }

    pub(super) fn get(&self, request_id: u64) -> Option<RpcResponse> {
        if request_id == 0 {
            return None;
        }
        self.map.get(&request_id).map(|(r, _)| r.clone())
    }

    pub(super) fn insert(&mut self, request_id: u64, resp: RpcResponse) {
        if request_id == 0 {
            return;
        }
        let size = estimate_rpc_response_bytes(&resp);
        if let Some((existing, old_size)) = self.map.get_mut(&request_id) {
            self.total_bytes = self.total_bytes.saturating_sub(*old_size).saturating_add(size);
            *existing = resp;
            *old_size = size;
            while self.total_bytes > self.max_bytes && self.order.len() > 1 {
                if let Some(old_id) = self.order.pop_front() {
                    if old_id == request_id {
                        self.order.push_back(old_id);
                        break;
                    }
                    if let Some((_, evicted_size)) = self.map.remove(&old_id) {
                        self.total_bytes = self.total_bytes.saturating_sub(evicted_size);
                    }
                }
            }
            return;
        }
        while (self.order.len() >= self.cap
            || self.total_bytes.saturating_add(size) > self.max_bytes)
            && !self.order.is_empty()
        {
            if let Some(old) = self.order.pop_front() {
                if let Some((_, evicted_size)) = self.map.remove(&old) {
                    self.total_bytes = self.total_bytes.saturating_sub(evicted_size);
                }
            }
        }
        self.order.push_back(request_id);
        self.total_bytes = self.total_bytes.saturating_add(size);
        self.map.insert(request_id, (resp, size));
    }
}

/// Active interactive transaction entry.
pub(super) struct ActiveTx {
    pub(super) shard_id: u64,
    _tx_id: u64,
    pub(super) expires_at_ms: u64,
    /// Stack of `(savepoint_name, redo_sql_log_len)` entries for rollback truncation.
    pub(super) savepoints: Vec<(String, usize)>,
    pub(super) redo_sql_log: Vec<String>,
}

/// Short-TTL interactive transaction table local to a lane.
pub(super) struct TxTable {
    next_tx_id: u64,
    pub(super) entries: BTreeMap<u64, ActiveTx>,
}

impl TxTable {
    pub(super) fn new(lane_idx: usize) -> Self {
        Self {
            next_tx_id: ((lane_idx as u64) << 40) | 1,
            entries: BTreeMap::new(),
        }
    }

    pub(super) fn begin(&mut self, shard_id: u64, ttl_ms: u64, now_ms: u64) -> (u64, u64) {
        let clamped_ttl = if ttl_ms == 0 {
            DEFAULT_TX_TTL_MS
        } else {
            ttl_ms.min(MAX_TX_TTL_MS)
        };
        let tx_id = self.next_tx_id;
        self.next_tx_id = self.next_tx_id.saturating_add(1);
        let expires_at_ms = now_ms.saturating_add(clamped_ttl);
        self.entries.insert(
            tx_id,
            ActiveTx {
                shard_id,
                _tx_id: tx_id,
                expires_at_ms,
                savepoints: Vec::new(),
                redo_sql_log: Vec::new(),
            },
        );
        (tx_id, expires_at_ms)
    }

    pub(super) fn take_expired(&mut self, now_ms: u64) -> Vec<ActiveTx> {
        let expired_ids: Vec<u64> = self
            .entries
            .iter()
            .filter(|(_, tx)| tx.expires_at_ms <= now_ms)
            .map(|(&id, _)| id)
            .collect();
        let mut out = Vec::with_capacity(expired_ids.len());
        for id in expired_ids {
            if let Some(tx) = self.entries.remove(&id) {
                out.push(tx);
            }
        }
        out
    }

    pub(super) fn remove_all(&mut self) -> Vec<ActiveTx> {
        let keys: Vec<u64> = self.entries.keys().copied().collect();
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(tx) = self.entries.remove(&k) {
                out.push(tx);
            }
        }
        out
    }
}
