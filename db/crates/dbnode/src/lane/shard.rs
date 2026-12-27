//! Per-lane open shard state, CLOCK eviction cache with O(1) memtable byte
//! accounting, exclusive shard locks, and interactive transaction table.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use morze_lsm::LsmManifest;
use morzedb_proto::BatchStmtResult;
use morzedb_sql::Catalog;
use morzedb_turso_lsm::{
    DedupeEntry, LaneDbHandle, RESP_DDL, RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT,
};

use crate::shard_storage_codec::ShardManifestPtr;

use super::{MAX_DDL_LOG, MAX_OUTBOX_APPLIED, SYS_META_CF_ID};

/// Cached idempotency outcome for a `(client_instance_id, request_id)` pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DedupeOutcome {
    Exec {
        rows_affected: u64,
        last_insert_rowid: i64,
    },
    ExecBatch {
        results: Vec<BatchStmtResult>,
        tx_seq: u64,
    },
    TxCommit {
        committed_seq: u64,
    },
    Ddl {
        schema_version: u64,
    },
    Split {
        left_shard_id: u64,
        right_shard_id: u64,
        route_epoch: u64,
    },
}

/// Bounded per-shard (or per-lane) FIFO idempotency ring keyed by
/// `(client_instance_id, request_id)`.
#[derive(Debug, Clone)]
pub struct ShardDedupeRing {
    entries: HashMap<(u64, u64), DedupeOutcome>,
    order: VecDeque<(u64, u64)>,
    cap: usize,
}

impl ShardDedupeRing {
    pub fn new(cap: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    pub fn get(&self, client_instance_id: u64, request_id: u64) -> Option<&DedupeOutcome> {
        if request_id == 0 {
            return None;
        }
        self.entries.get(&(client_instance_id, request_id))
    }

    /// Record an idempotent outcome unless `request_id == 0`.
    pub fn insert(&mut self, client_instance_id: u64, request_id: u64, outcome: DedupeOutcome) {
        if request_id == 0 {
            return;
        }
        let key = (client_instance_id, request_id);
        if let Some(existing) = self.entries.get_mut(&key) {
            *existing = outcome;
            return;
        }
        while self.entries.len() >= self.cap {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(key);
        self.entries.insert(key, outcome);
    }

    /// Populate dedupe entries recovered from `MDBC` v2 WAL headers on shard open.
    pub fn rehydrate_from_wal(&mut self, entries: &[DedupeEntry]) {
        for entry in entries {
            if entry.request_id == 0 {
                continue;
            }
            let outcome = match entry.response_kind {
                RESP_EXEC => DedupeOutcome::Exec {
                    rows_affected: entry.rows_affected,
                    last_insert_rowid: 0,
                },
                RESP_EXEC_BATCH => DedupeOutcome::ExecBatch {
                    results: Vec::new(),
                    tx_seq: entry.tx_seq,
                },
                RESP_TX_COMMIT => DedupeOutcome::TxCommit {
                    committed_seq: entry.tx_seq,
                },
                RESP_DDL => DedupeOutcome::Ddl {
                    schema_version: entry.rows_affected,
                },
                _ => continue,
            };
            self.insert(entry.client_instance_id, entry.request_id, outcome);
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Deferred manifest installation staged while a shard holds an active lock.
#[derive(Debug, Clone)]
pub struct PendingReloadManifest {
    pub manifest_gen: u64,
    pub flushed_wal_seg: u64,
    pub flushed_tx_seq: u64,
    pub lsm_manifest: LsmManifest,
    pub catalog_bytes: Vec<u8>,
    pub dropped_cfs_snapshot: BTreeSet<u32>,
    pub uncommitted_ssts_snapshot: BTreeSet<u128>,
}

/// One DDL operation recorded in a shard's in-memory DDL history log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlLogEntry {
    pub seq: u64,
    pub ddl_sql: String,
}

/// Snapshot of mutable shard DDL/metadata state used for atomic rollback on error.
#[derive(Debug, Clone)]
pub struct ShardExecSnapshot {
    pub catalog: Catalog,
    pub uncommitted_dropped_cfs: BTreeSet<u32>,
    pub uncommitted_ssts: Vec<u128>,
    pub ddl_log: Vec<DdlLogEntry>,
    pub next_ddl_seq: u64,
    pub drop_gen: u64,
}

/// Exclusive per-shard transaction lock with TTL expiration.
#[derive(Debug, Clone, Copy, Default)]
pub struct ShardLock {
    owner_tx_id: u64,
    expires_at_ms: u64,
}

impl ShardLock {
    pub fn owner(&self) -> Option<u64> {
        if self.owner_tx_id == 0 {
            None
        } else {
            Some(self.owner_tx_id)
        }
    }

    pub fn is_held(&self, now_ms: u64) -> bool {
        self.owner_tx_id != 0 && now_ms < self.expires_at_ms
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.owner_tx_id != 0 && now_ms >= self.expires_at_ms
    }

    pub fn try_acquire(&mut self, tx_id: u64, expires_at_ms: u64, _now_ms: u64) -> Result<(), u64> {
        // Never steal an un-reaped owner lock; callers must reap expired locks first.
        if self.owner_tx_id != 0 && self.owner_tx_id != tx_id {
            return Err(self.owner_tx_id);
        }
        self.owner_tx_id = tx_id;
        self.expires_at_ms = expires_at_ms;
        Ok(())
    }

    pub fn check_owner(&self, tx_id: u64, now_ms: u64) -> bool {
        self.owner_tx_id != 0 && self.owner_tx_id == tx_id && now_ms < self.expires_at_ms
    }

    pub fn release(&mut self, tx_id: u64) -> bool {
        if self.owner_tx_id == tx_id {
            self.owner_tx_id = 0;
            self.expires_at_ms = 0;
            true
        } else {
            false
        }
    }

    pub fn force_release(&mut self) -> Option<u64> {
        if self.owner_tx_id == 0 {
            return None;
        }
        let prev = self.owner_tx_id;
        self.owner_tx_id = 0;
        self.expires_at_ms = 0;
        Some(prev)
    }
}

/// One live shard currently open on a lane.
pub struct OpenShard {
    pub shard_id: u64,
    pub group_id: u64,
    pub route_epoch: u64,
    pub state: String,
    pub db: LaneDbHandle,
    pub catalog: Catalog,
    pub dedupe: ShardDedupeRing,
    pub lock: ShardLock,
    pub pending_reload: Option<PendingReloadManifest>,
    pub uncommitted_dropped_cfs: BTreeSet<u32>,
    pub uncommitted_ssts: Vec<u128>,
    pub drop_gen: u64,
    pub ddl_log: Vec<DdlLogEntry>,
    pub next_ddl_seq: u64,
    pub wal_seg_seq: u64,
    pub flushed_wal_seg: u64,
    pub flushed_tx_seq: u64,
    pub manifest_ptr: Option<ShardManifestPtr>,
    pub next_tx_seq: u64,
    pub last_memtable_bytes: usize,
    pub outbox_applied: BTreeSet<(u64, u64)>,
    pub outbox_applied_order: VecDeque<(u64, u64)>,
    pub outbox_watermarks: BTreeMap<u64, u64>,
    pub outbox_pending_count: u64,
    pub outbox_max_seq: u64,
    pub dirty: bool,
    pub clock_ref: bool,
    pub flush_in_flight: bool,
    pub compact_in_flight: bool,
    pub splitting: bool,
    pub wal_poisoned: Option<String>,
    pub active_query_readers: u32,
    pub pending_wal_commit: bool,
    pub mutating_fiber_in_flight: bool,
    pub pending_evict: bool,
}

impl OpenShard {
    /// Returns `true` if any background or cooperative operation is currently
    /// in flight on this shard.
    #[inline]
    pub fn is_busy(&self) -> bool {
        self.active_query_readers > 0
            || self.flush_in_flight
            || self.compact_in_flight
            || self.splitting
            || self.pending_wal_commit
            || self.mutating_fiber_in_flight
    }

    /// Snapshot all mutable DDL/catalog/tracking fields before executing DDL.
    pub fn snapshot_exec_state(&self) -> ShardExecSnapshot {
        ShardExecSnapshot {
            catalog: self.catalog.clone(),
            uncommitted_dropped_cfs: self.uncommitted_dropped_cfs.clone(),
            uncommitted_ssts: self.uncommitted_ssts.clone(),
            ddl_log: self.ddl_log.clone(),
            next_ddl_seq: self.next_ddl_seq,
            drop_gen: self.drop_gen,
        }
    }

    /// Restore all mutable DDL/catalog/tracking fields after an execution error.
    pub fn restore_exec_state(&mut self, snap: ShardExecSnapshot) {
        self.catalog = snap.catalog;
        self.uncommitted_dropped_cfs = snap.uncommitted_dropped_cfs;
        self.uncommitted_ssts = snap.uncommitted_ssts;
        self.ddl_log = snap.ddl_log;
        self.next_ddl_seq = snap.next_ddl_seq;
        self.drop_gen = snap.drop_gen;
        let _ = super::open::sync_table_bindings(&self.db, &mut self.catalog);
    }

    /// Record an uncommitted column-family drop and advance `drop_gen`.
    pub fn mark_uncommitted_dropped_cf(&mut self, cf_id: u32) {
        if self.uncommitted_dropped_cfs.insert(cf_id) {
            self.drop_gen = self.drop_gen.wrapping_add(1);
        }
    }

    /// Clear a column family from `uncommitted_dropped_cfs` (e.g. re-created).
    pub fn unmark_uncommitted_dropped_cf(&mut self, cf_id: u32) {
        if self.uncommitted_dropped_cfs.remove(&cf_id) {
            self.drop_gen = self.drop_gen.wrapping_add(1);
        }
    }

    /// Remove only entries covered by the provided snapshot, preserving newer drops/SSTs.
    pub fn clear_committed_uncommitted_tracking(
        &mut self,
        dropped_cfs_snapshot: &BTreeSet<u32>,
        uncommitted_ssts_snapshot: &BTreeSet<u128>,
    ) {
        if !dropped_cfs_snapshot.is_empty() {
            self.uncommitted_dropped_cfs
                .retain(|cf| !dropped_cfs_snapshot.contains(cf));
        }
        if !uncommitted_ssts_snapshot.is_empty() {
            self.uncommitted_ssts
                .retain(|sst| !uncommitted_ssts_snapshot.contains(sst));
        }
    }

    /// Return whether an identical DDL statement is already recorded in `ddl_log`.
    pub fn has_ddl_log(&self, ddl_sql: &str) -> bool {
        self.ddl_log.iter().any(|e| e.ddl_sql == ddl_sql)
    }

    /// Append one DDL log entry, keeping the in-memory ring bounded.
    pub fn record_ddl_log(&mut self, ddl_sql: String) {
        let seq = self.next_ddl_seq;
        self.next_ddl_seq = self.next_ddl_seq.saturating_add(1);
        if self.ddl_log.len() >= MAX_DDL_LOG {
            self.ddl_log.remove(0);
        }
        self.ddl_log.push(DdlLogEntry { seq, ddl_sql });
    }

    /// Install a deferred manifest reload once the shard lock is no longer held.
    pub fn apply_pending_reload(&mut self, now_ms: u64) -> Result<bool, String> {
        if self.lock.is_held(now_ms) {
            return Ok(false);
        }
        let Some(reload) = self.pending_reload.take() else {
            return Ok(false);
        };
        if let Err(err) = self
            .db
            .engine
            .replace_manifest_preserve_memtables(reload.lsm_manifest)
        {
            return Err(err.to_string());
        }
        if !reload.catalog_bytes.is_empty() {
            if let Ok(cat) = serde_json_decode_catalog(&reload.catalog_bytes) {
                self.catalog = cat;
            }
        }
        self.manifest_ptr = Some(ShardManifestPtr {
            manifest_gen: reload.manifest_gen,
            flushed_wal_seg: reload.flushed_wal_seg,
            flushed_tx_seq: reload.flushed_tx_seq,
        });
        self.flushed_wal_seg = self.flushed_wal_seg.max(reload.flushed_wal_seg);
        self.flushed_tx_seq = self.flushed_tx_seq.max(reload.flushed_tx_seq);
        self.clear_committed_uncommitted_tracking(
            &reload.dropped_cfs_snapshot,
            &reload.uncommitted_ssts_snapshot,
        );
        Ok(true)
    }

    /// Compute live memtable bytes across CF `0`, `SYS_META_CF_ID`, catalog CFs,
    /// and any dirty CFs tracked by the row engine.
    pub fn measure_memtable_bytes(&self) -> usize {
        let mut cfs: BTreeSet<u32> = self.catalog.all_cf_ids().into_iter().collect();
        cfs.insert(0);
        cfs.insert(SYS_META_CF_ID);
        if let Ok(dirty) = self.db.engine.dirty_cf_ids() {
            cfs.extend(dirty);
        }
        self.db
            .engine
            .with_lsm(|lsm| {
                cfs.iter()
                    .copied()
                    .fold(0usize, |acc, cf_id| acc.saturating_add(lsm.memtable_bytes(cf_id)))
            })
            .unwrap_or(self.last_memtable_bytes)
    }

    /// Return `true` if `(source_shard_id, outbox_seq)` was already applied
    /// (either at/below the monotonic per-source watermark or in the dedupe set).
    pub fn is_outbox_applied(&self, source_shard_id: u64, outbox_seq: u64) -> bool {
        let wm = self
            .outbox_watermarks
            .get(&source_shard_id)
            .copied()
            .unwrap_or(0);
        outbox_seq <= wm || self.outbox_applied.contains(&(source_shard_id, outbox_seq))
    }

    /// Record an applied `(source_shard_id, outbox_seq)` pair in a bounded set
    /// and advance the monotonic per-source watermark.
    pub fn record_outbox_applied(&mut self, source_shard_id: u64, outbox_seq: u64) -> bool {
        if self.is_outbox_applied(source_shard_id, outbox_seq) {
            return false;
        }
        let key = (source_shard_id, outbox_seq);
        self.outbox_applied.insert(key);
        while self.outbox_applied_order.len() >= MAX_OUTBOX_APPLIED {
            if let Some(oldest) = self.outbox_applied_order.pop_front() {
                self.outbox_applied.remove(&oldest);
            }
        }
        self.outbox_applied_order.push_back(key);
        let wm = self.outbox_watermarks.entry(source_shard_id).or_insert(0);
        if outbox_seq > *wm {
            *wm = outbox_seq;
        }
        if outbox_seq > self.outbox_max_seq {
            self.outbox_max_seq = outbox_seq;
        }
        true
    }

    /// Update the tracked outbound pending outbox entry count.
    pub fn set_outbox_pending_count(&mut self, count: u64) {
        self.outbox_pending_count = count;
    }

    /// Collect all live CF IDs for flushing/compacting this shard.
    pub fn all_flush_cf_ids(&self) -> Vec<u32> {
        let mut cfs: BTreeSet<u32> = self.catalog.all_cf_ids().into_iter().collect();
        cfs.insert(0);
        if let Ok(dirty) = self.db.engine.dirty_cf_ids() {
            cfs.extend(dirty);
        }
        cfs.into_iter().collect()
    }
}

/// Encode a `Catalog` into compact TOML bytes for manifest persistence.
pub fn encode_catalog_bytes(catalog: &Catalog) -> Result<Vec<u8>, String> {
    toml::to_string(catalog)
        .map(String::into_bytes)
        .map_err(|e| format!("failed to encode shard catalog: {e}"))
}

/// Decode a `Catalog` from bytes stored inside a shard manifest.
pub fn serde_json_decode_catalog(bytes: &[u8]) -> Result<Catalog, String> {
    let s = std::str::from_utf8(bytes).map_err(|e| format!("catalog UTF-8 error: {e}"))?;
    toml::from_str(s).map_err(|e| format!("failed to decode shard catalog: {e}"))
}

/// Bounded open-shard cache with CLOCK eviction and O(1) incremental
/// `total_memtable_bytes` tracking.
pub struct OpenShardCache {
    shards: HashMap<u64, OpenShard>,
    clock_ring: Vec<u64>,
    clock_hand: usize,
    max_open: Option<usize>,
    total_memtable_bytes: usize,
}

impl OpenShardCache {
    pub fn new(max_open: Option<usize>) -> Self {
        Self {
            shards: HashMap::new(),
            clock_ring: Vec::new(),
            clock_hand: 0,
            max_open,
            total_memtable_bytes: 0,
        }
    }

    pub fn max_open(&self) -> Option<usize> {
        self.max_open
    }

    pub fn len(&self) -> usize {
        self.shards.len()
    }

    pub fn is_empty(&self) -> bool {
        self.shards.is_empty()
    }

    /// O(1) incrementally maintained total memtable byte usage across open shards.
    #[inline]
    pub fn total_memtable_bytes(&self) -> usize {
        self.total_memtable_bytes
    }

    pub fn contains(&self, shard_id: u64) -> bool {
        self.shards.contains_key(&shard_id)
    }

    pub fn get(&self, shard_id: u64) -> Option<&OpenShard> {
        self.shards.get(&shard_id)
    }

    pub fn get_mut(&mut self, shard_id: u64) -> Option<&mut OpenShard> {
        self.shards.get_mut(&shard_id)
    }

    pub fn shard_ids(&self) -> Vec<u64> {
        self.shards.keys().copied().collect()
    }

    /// Return the eligible dirty shard with the largest tracked memtable usage
    /// without allocating.
    pub fn pick_flush_candidate(&self, now_ms: u64) -> Option<u64> {
        let mut best: Option<(u64, usize)> = None;
        for (&sid, s) in &self.shards {
            if !s.dirty
                || s.state == "split"
                || s.flush_in_flight
                || s.compact_in_flight
                || s.splitting
                || s.pending_wal_commit
                || s.pending_reload.is_some()
                || s.lock.is_held(now_ms)
            {
                continue;
            }
            if best.is_none_or(|(_, b)| s.last_memtable_bytes > b) {
                best = Some((sid, s.last_memtable_bytes));
            }
        }
        best.map(|(sid, _)| sid)
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut OpenShard> {
        self.shards.values_mut()
    }

    /// Insert a shard and add its memtable bytes in O(1).
    pub fn insert(&mut self, shard: OpenShard) {
        let shard_id = shard.shard_id;
        let new_bytes = shard.last_memtable_bytes;
        if let Some(prev) = self.shards.insert(shard_id, shard) {
            self.total_memtable_bytes = self
                .total_memtable_bytes
                .saturating_sub(prev.last_memtable_bytes)
                .saturating_add(new_bytes);
        } else {
            self.clock_ring.push(shard_id);
            self.total_memtable_bytes = self.total_memtable_bytes.saturating_add(new_bytes);
        }
    }

    /// Remove a shard and subtract its memtable bytes in O(1).
    pub fn remove(&mut self, shard_id: u64) -> Option<OpenShard> {
        let removed = self.shards.remove(&shard_id)?;
        self.total_memtable_bytes = self
            .total_memtable_bytes
            .saturating_sub(removed.last_memtable_bytes);
        if let Some(pos) = self.clock_ring.iter().position(|&id| id == shard_id) {
            self.clock_ring.swap_remove(pos);
            if self.clock_hand >= self.clock_ring.len() {
                self.clock_hand = 0;
            }
        }
        Some(removed)
    }

    /// Update a shard's tracked memtable bytes and adjust the global sum in O(1).
    #[inline]
    pub fn update_memtable_bytes(&mut self, shard_id: u64, new_bytes: usize) {
        if let Some(shard) = self.shards.get_mut(&shard_id) {
            let old = shard.last_memtable_bytes;
            if new_bytes != old {
                shard.last_memtable_bytes = new_bytes;
                self.total_memtable_bytes = self
                    .total_memtable_bytes
                    .saturating_sub(old)
                    .saturating_add(new_bytes);
            }
        }
    }

    /// Refresh a single shard's measured memtable bytes and update the global sum in O(1).
    pub fn refresh_shard_memtable_bytes(&mut self, shard_id: u64) {
        let measured = self
            .shards
            .get(&shard_id)
            .map(OpenShard::measure_memtable_bytes);
        if let Some(bytes) = measured {
            self.update_memtable_bytes(shard_id, bytes);
        }
    }

    /// Select a CLOCK eviction victim, skipping split parents, locked shards,
    /// and shards awaiting deferred manifest reload.
    ///
    /// Prefers clean victims on the first pass; falls back to dirty eligible
    /// shards on a second pass so callers can flush before dropping.
    pub fn pick_victim(&mut self, now_ms: u64) -> Option<u64> {
        let n = self.clock_ring.len();
        if n == 0 {
            return None;
        }
        for allow_dirty in [false, true] {
            for _ in 0..(n.saturating_mul(2)) {
                let idx = self.clock_hand % n;
                self.clock_hand = (idx + 1) % n;
                let sid = self.clock_ring[idx];
                let Some(shard) = self.shards.get_mut(&sid) else {
                    continue;
                };
                if shard.state == "split"
                    || shard.splitting
                    || shard.flush_in_flight
                    || shard.compact_in_flight
                    || shard.pending_wal_commit
                    || shard.active_query_readers > 0
                    || shard.lock.is_held(now_ms)
                    || shard.lock.is_expired(now_ms)
                    || shard.pending_reload.is_some()
                {
                    continue;
                }
                if !allow_dirty && shard.dirty {
                    continue;
                }
                if shard.clock_ref {
                    shard.clock_ref = false;
                    continue;
                }
                return Some(sid);
            }
        }
        None
    }
}

/// Active interactive transaction metadata owned by a lane.
#[derive(Debug, Clone)]
pub struct TxEntry {
    pub tx_id: u64,
    pub shard_id: u64,
    pub peer_key: u64,
    pub client_instance_id: u64,
    pub started_at_ms: u64,
    pub expires_at_ms: u64,
    pub savepoints: Vec<String>,
}

/// Per-lane interactive transaction table with unpredictable 64-bit tx IDs and TTL reaping.
#[derive(Debug)]
pub struct TxTable {
    entries: HashMap<u64, TxEntry>,
    prng_state: u64,
}

impl Default for TxTable {
    fn default() -> Self {
        Self::new()
    }
}

impl TxTable {
    pub fn new() -> Self {
        use std::collections::hash_map::RandomState;
        use std::hash::BuildHasher;
        let rs = RandomState::new();
        let mut seed = rs.hash_one(0x9e37_79b9_7f4a_7c15u64);
        if seed == 0 {
            seed = rs.hash_one(1u64) | 1;
        }
        Self {
            entries: HashMap::new(),
            prng_state: seed,
        }
    }

    fn next_rand_u64(&mut self) -> u64 {
        self.prng_state = self.prng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.prng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn alloc_tx_id(&mut self) -> u64 {
        loop {
            let id = self.next_rand_u64();
            if id != 0 && !self.entries.contains_key(&id) {
                return id;
            }
        }
    }

    pub fn insert(&mut self, entry: TxEntry) {
        self.entries.insert(entry.tx_id, entry);
    }

    pub fn get(&self, tx_id: u64) -> Option<&TxEntry> {
        self.entries.get(&tx_id)
    }

    pub fn get_mut(&mut self, tx_id: u64) -> Option<&mut TxEntry> {
        self.entries.get_mut(&tx_id)
    }

    pub fn remove(&mut self, tx_id: u64) -> Option<TxEntry> {
        self.entries.remove(&tx_id)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Remove all expired transactions, returning `(shard_id, tx_id)` pairs so
    /// the lane unlocks, rolls back overlay, and applies deferred reloads.
    pub fn reap_expired(&mut self, now_ms: u64) -> Vec<(u64, u64)> {
        let expired: Vec<(u64, u64)> = self
            .entries
            .values()
            .filter(|e| now_ms >= e.expires_at_ms)
            .map(|e| (e.shard_id, e.tx_id))
            .collect();
        for &(_sid, tid) in &expired {
            self.entries.remove(&tid);
        }
        expired
    }
}
