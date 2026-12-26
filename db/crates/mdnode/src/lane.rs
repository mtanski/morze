//! Shared-nothing lane reactor executing `morzedb` RPCs on pooled `reactor::Fiber`s.
//!
//! Each lane thread owns its assigned shards (`shard_id % lanes == lane_idx`)
//! through [`LaneState`] (`UnsafeCell` + `unsafe impl Sync`) with zero
//! `Mutex`/`RwLock` on hot paths. Background compaction, split, outbox, GC,
//! and temp-pin jobs are sent to the worker thread over a lock-free `rtrb`
//! SPSC ring.

use std::cell::{RefCell, UnsafeCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::num::NonZero;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::{Duration, Instant};

use morze_auth::{
    Action, AllowAllAuth, AuthError, Authenticator, Authorizer, LaneAuthCache, Resource,
};
use morze_logging::{
    LaneLogger, TAG_AUTH, TAG_COMPACT, TAG_LEASE, TAG_OUTBOX, TAG_SEAL, TAG_SLOW_QUERY, TAG_SPLIT,
};
use morze_lsm::{LsmConfig, LsmEngine};
use morze_metrics::{LaneMetricsWriter, MetricDef};
use morzedb_proto::{
    BatchStmt, BatchStmtResult, ErrorCode, KvPair, OutboxEntry, OutboxWatermark, RpcErrorPayload,
    RpcRequest, RpcResponse, SavepointOp, SqlRow, SqlValue, MAX_AUTH_TOKEN_BYTES, MAX_BATCH_STMTS,
    MAX_ROWS_PER_PAGE, MAX_WATERMARKS,
};
use morzedb_sql::catalog::validate_split_key_for_group;
use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_sql::udf::morze_next_prefix;
use morzedb_sql::Catalog;
use morzedb_turso_lsm::store::{drive_cursor_op, SstChunkStore};
use morzedb_turso_lsm::wal::{
    encode_batch, replay_frames_into_lsm_with_dedupe, WalBatch, WalOp, FLAG_HAS_OUTBOX_ROWS,
    RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT,
};
use morzedb_turso_lsm::{set_max_vm_steps, MorzeDbLocal};
use reactor::{Fiber, FiberApi, FiberStatus};
use rtrb::Producer;
use serde::{Deserialize, Serialize};
use turso_core::Value;

use crate::cleanup::{
    flush_memtable_to_store, run_compaction_cf, run_major_compaction_cf, should_auto_split,
};
use crate::cluster::{now_ms, ClusterMetaStore, LeaseStatus};
use crate::config::MdnodeConfig;
use crate::meta::{ShardRecord, ShardZero};
use crate::outbox::MAX_TEMP_PIN_TTL_MS;

/// Maximum number of buffered `rtrb` background jobs per lane.
pub const BG_RING_CAP: usize = 256;
/// Default interactive transaction TTL if the client passes `0`.
const DEFAULT_TX_TTL_MS: u64 = 5_000;
/// Maximum interactive transaction TTL allowed.
const MAX_TX_TTL_MS: u64 = 60_000;
/// Default temp-pin TTL if the client passes `0`.
const DEFAULT_TEMP_PIN_TTL_MS: u64 = 10_000;
/// Maximum number of recently applied outbox records retained per shard.
const MAX_OUTBOX_APPLIED: usize = 1_024;
/// Maximum number of cached entries in a lane-local `LaneAuthCache`.
const AUTH_CACHE_MAX_ENTRIES: usize = 1_024;
/// TTL for cached authenticated principals on a lane (ms).
const AUTH_CACHE_TTL_MS: u64 = 30_000;
/// Maximum number of `MDBC` v2 WAL frames retained in a shard snapshot.
pub const MAX_RETAINED_WAL_FRAMES: usize = 512;

/// Append `chunk_id` to `ring`, draining any excess oldest chunk IDs beyond
/// [`MAX_RETAINED_WAL_FRAMES`] into `out`.
pub fn push_wal_frame_chunk_id_into(ring: &mut Vec<u128>, chunk_id: u128, out: &mut Vec<u128>) {
    if ring.len() >= MAX_RETAINED_WAL_FRAMES {
        let drain = ring.len() + 1 - MAX_RETAINED_WAL_FRAMES;
        out.extend(ring.drain(..drain));
    }
    ring.push(chunk_id);
}
/// Flush thread-local metrics to shared atomics every N requests.
const METRICS_FLUSH_INTERVAL: u64 = 64;

/// Counter definitions registered with `morze_metrics::MetricsRegistry`.
pub const METRIC_COUNTERS: &[MetricDef] = &[
    MetricDef::new("requests_total", "Total RPC requests handled"),
    MetricDef::new("errors_total", "Total RPC error responses returned"),
    MetricDef::new("exec_total", "Total Exec and ExecBatch requests"),
    MetricDef::new("query_total", "Total Query requests"),
    MetricDef::new("splits_total", "Total shard split operations"),
    MetricDef::new("compactions_total", "Total shard compaction operations"),
    MetricDef::new("auth_denied_total", "Total authentication/authorization denials"),
    MetricDef::new("deadline_exceeded_total", "Total requests rejected past deadline"),
    MetricDef::new("wal_commits_total", "Total durable MDBC v2 WAL commits"),
];

pub const M_CTR_REQUESTS: usize = 0;
pub const M_CTR_ERRORS: usize = 1;
pub const M_CTR_EXEC: usize = 2;
pub const M_CTR_QUERY: usize = 3;
pub const M_CTR_SPLITS: usize = 4;
pub const M_CTR_COMPACTIONS: usize = 5;
pub const M_CTR_AUTH_DENIED: usize = 6;
pub const M_CTR_DEADLINE_EXCEEDED: usize = 7;
pub const M_CTR_WAL_COMMITS: usize = 8;

/// Gauge definitions registered with `morze_metrics::MetricsRegistry`.
pub const METRIC_GAUGES: &[MetricDef] = &[
    MetricDef::new("open_shards", "Number of currently open shards on lane"),
    MetricDef::new("active_txs", "Number of active interactive transactions on lane"),
    MetricDef::new("slow_queries", "Total slow queries observed on lane"),
];

pub const M_GAUGE_OPEN_SHARDS: usize = 0;
pub const M_GAUGE_ACTIVE_TXS: usize = 1;
pub const M_GAUGE_SLOW_QUERIES: usize = 2;

/// Histogram definitions registered with `morze_metrics::MetricsRegistry`.
pub const METRIC_HISTOGRAMS: &[MetricDef] = &[MetricDef::new(
    "request_latency_us",
    "RPC request execution latency in microseconds",
)];

pub const M_HIST_REQUEST_LATENCY_US: usize = 0;

/// Pluggable authentication and authorization bundle attached to each lane.
#[derive(Clone)]
pub struct LaneAuth {
    pub authenticator: Arc<dyn Authenticator>,
    pub authorizer: Arc<dyn Authorizer>,
}

impl Default for LaneAuth {
    fn default() -> Self {
        let allow = Arc::new(AllowAllAuth::new());
        Self {
            authenticator: allow.clone(),
            authorizer: allow,
        }
    }
}

/// Adapter exposing [`ClusterMetaStore`] as an [`SstChunkStore`] for LSM cursor scans.
struct ClusterChunkStore {
    store: Arc<dyn ClusterMetaStore>,
}

impl SstChunkStore for ClusterChunkStore {
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        self.store.get_range(chunk_id, offset, len)
    }

    fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
        self.store.put_chunk(chunk_id, data)
    }
}

/// One request dispatched from the TCP ingress loop to a lane thread.
pub struct LaneRequest {
    pub req: RpcRequest,
    pub deadline_ms: u64,
    pub auth_token: Vec<u8>,
    pub reply: Sender<RpcResponse>,
}

/// Background job emitted by a lane to the background worker over `rtrb`.
#[derive(Debug, Clone)]
pub enum BgJob {
    Compact {
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
    },
    AutoSplit {
        shard_id: u64,
        size_bytes: u64,
    },
    DrainOutbox {
        source_shard_id: u64,
        target_shard_id: u64,
    },
    GcManifests {
        obsolete_chunk_id: Option<u128>,
        obsolete_at_ms: u64,
    },
    ShardFlushed {
        shard_id: u64,
        manifest_chunk_id: u128,
        size_bytes: u64,
    },
    TempPin {
        target_hash: Vec<u8>,
        ttl_ms: u64,
        expires_at_ms: u64,
        reply: Option<std::sync::mpsc::SyncSender<Result<u64, String>>>,
    },
}

/// Single-threaded cooperative lock for a shard on a lane thread.
#[derive(Default)]
struct ShardLock {
    locked: bool,
    waiters: VecDeque<u64>,
}

impl ShardLock {
    fn try_acquire(&mut self) -> bool {
        if self.locked {
            false
        } else {
            self.locked = true;
            true
        }
    }

    fn release(&mut self) {
        self.locked = false;
        let _ = self.waiters.pop_front();
    }

    fn enqueue_waiter(&mut self, fiber_id: u64) {
        if !self.waiters.contains(&fiber_id) {
            self.waiters.push_back(fiber_id);
        }
    }
}

/// Bounded ring buffer caching recent `(request_id, RpcResponse)` results for idempotent retries.
struct DedupeRing {
    cap: usize,
    order: VecDeque<u64>,
    map: HashMap<u64, RpcResponse>,
}

impl DedupeRing {
    fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            order: VecDeque::with_capacity(cap.min(256)),
            map: HashMap::new(),
        }
    }

    fn get(&self, request_id: u64) -> Option<RpcResponse> {
        if request_id == 0 {
            return None;
        }
        self.map.get(&request_id).cloned()
    }

    fn insert(&mut self, request_id: u64, resp: RpcResponse) {
        if request_id == 0 {
            return;
        }
        if let Some(existing) = self.map.get_mut(&request_id) {
            *existing = resp;
            return;
        }
        if self.order.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
        self.order.push_back(request_id);
        self.map.insert(request_id, resp);
    }
}

/// Lane-local S3-FIFO-inspired block cache budget tracker.
struct BlockCacheTracker {
    budget_bytes: usize,
    used_bytes: usize,
    small: VecDeque<(u128, usize)>,
    main: VecDeque<(u128, usize)>,
    ghost: BTreeSet<u128>,
}

impl BlockCacheTracker {
    fn new(budget_bytes: usize) -> Self {
        Self {
            budget_bytes,
            used_bytes: 0,
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghost: BTreeSet::new(),
        }
    }

    fn record_access(&mut self, key: u128, bytes: usize) {
        if self.budget_bytes == 0 || bytes > self.budget_bytes {
            return;
        }
        if self.ghost.remove(&key) {
            self.main.push_back((key, bytes));
        } else {
            self.small.push_back((key, bytes));
        }
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        while self.used_bytes > self.budget_bytes {
            if let Some((evicted_key, evicted_bytes)) = self.small.pop_front() {
                self.used_bytes = self.used_bytes.saturating_sub(evicted_bytes);
                self.ghost.insert(evicted_key);
                if self.ghost.len() > 1024 {
                    if let Some(&first) = self.ghost.iter().next() {
                        self.ghost.remove(&first);
                    }
                }
            } else if let Some((_, evicted_bytes)) = self.main.pop_front() {
                self.used_bytes = self.used_bytes.saturating_sub(evicted_bytes);
            } else {
                break;
            }
        }
    }
}

/// Active interactive transaction entry.
struct ActiveTx {
    shard_id: u64,
    _tx_id: u64,
    expires_at_ms: u64,
    /// Stack of `(savepoint_name, redo_sql_log_len)` entries for rollback truncation.
    savepoints: Vec<(String, usize)>,
    redo_sql_log: Vec<String>,
}

/// Short-TTL interactive transaction table local to a lane.
struct TxTable {
    next_tx_id: u64,
    entries: BTreeMap<u64, ActiveTx>,
}

impl TxTable {
    fn new(lane_idx: usize) -> Self {
        Self {
            next_tx_id: ((lane_idx as u64) << 40) | 1,
            entries: BTreeMap::new(),
        }
    }

    fn begin(&mut self, shard_id: u64, ttl_ms: u64, now_ms: u64) -> (u64, u64) {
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

    fn take_expired(&mut self, now_ms: u64) -> Vec<ActiveTx> {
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

    fn remove_all(&mut self) -> Vec<ActiveTx> {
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

/// Persisted snapshot for a single shard (used for CLOCK eviction and clean shutdown).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedShard {
    shard_id: u64,
    group_id: u64,
    ddl_log: Vec<String>,
    sql_replay: Vec<String>,
    kv_entries: Vec<(u32, Vec<u8>, Vec<u8>)>,
    outbox_watermarks: BTreeMap<u64, u64>,
    outbox_applied: Vec<OutboxEntrySer>,
    temp_pins: BTreeMap<Vec<u8>, u64>,
    #[serde(default)]
    wal_frame_chunk_ids: Vec<u128>,
    #[serde(default)]
    wal_frames: Vec<Vec<u8>>,
    approx_bytes: u64,
    next_lsn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OutboxEntrySer {
    source_shard_id: u64,
    outbox_seq: u64,
    op_kind: String,
    target_hash: Vec<u8>,
    delta: i64,
}

/// State of a single open shard owned exclusively by one lane thread.
struct ShardState {
    shard_id: u64,
    group_id: u64,
    lock: ShardLock,
    dedupe: DedupeRing,
    catalog: Catalog,
    lsm: LsmEngine,
    sql_db: MorzeDbLocal,
    ddl_log: Vec<String>,
    sql_replay: Vec<String>,
    kv_live: BTreeMap<(u32, Vec<u8>), Vec<u8>>,
    outbox_watermarks: BTreeMap<u64, u64>,
    outbox_applied: Vec<OutboxEntrySer>,
    temp_pins: BTreeMap<Vec<u8>, u64>,
    wal_frame_chunk_ids: Vec<u128>,
    pending_wal_gc: Vec<u128>,
    approx_bytes: u64,
    next_lsn: u64,
    dirty: bool,
    clock_ref: bool,
}

impl ShardState {
    fn open_new(
        shard_id: u64,
        group_id: u64,
        lsm_cfg: LsmConfig,
        dedupe_cap: usize,
    ) -> Result<Self, String> {
        let sql_db = MorzeDbLocal::open_in_memory().map_err(|e| e.to_string())?;
        if shard_id == 0 {
            sql_db
                .execute(
                    "CREATE TABLE IF NOT EXISTS sys_table_groups (\
                        group_id INTEGER, \
                        group_name TEXT PRIMARY KEY, \
                        shard_strategy TEXT, \
                        ddl_sql TEXT, \
                        schema_version INTEGER, \
                        created_at_ms INTEGER\
                    )",
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(Self {
            shard_id,
            group_id,
            lock: ShardLock::default(),
            dedupe: DedupeRing::new(dedupe_cap),
            catalog: Catalog::new(),
            lsm: LsmEngine::new(lsm_cfg),
            sql_db,
            ddl_log: Vec::new(),
            sql_replay: Vec::new(),
            kv_live: BTreeMap::new(),
            outbox_watermarks: BTreeMap::new(),
            outbox_applied: Vec::new(),
            temp_pins: BTreeMap::new(),
            wal_frame_chunk_ids: Vec::new(),
            pending_wal_gc: Vec::new(),
            approx_bytes: 0,
            next_lsn: 1,
            dirty: false,
            clock_ref: true,
        })
    }

    fn from_snapshot(
        snap: PersistedShard,
        loaded_wal_frames: &[Vec<u8>],
        lsm_cfg: LsmConfig,
        dedupe_cap: usize,
    ) -> Result<Self, String> {
        let mut st = Self::open_new(snap.shard_id, snap.group_id, lsm_cfg, dedupe_cap)?;
        for ddl in &snap.ddl_log {
            let _ = st.sql_db.execute(ddl);
        }
        for sql in &snap.sql_replay {
            let _ = st.sql_db.execute(sql);
        }
        let mut lsn = 1u64;
        for (cf_id, k, v) in &snap.kv_entries {
            st.lsm.put_cf(*cf_id, k.clone(), v.clone(), lsn);
            st.kv_live.insert((*cf_id, k.clone()), v.clone());
            lsn = lsn.saturating_add(1);
        }
        // Rehydrate DedupeRing and LSM state from sequenced MDBC v2 WAL frames.
        // Fall back to legacy inline `snap.wal_frames` if no chunk-backed frames were loaded.
        let replay_source: &[Vec<u8>] = if !loaded_wal_frames.is_empty() {
            loaded_wal_frames
        } else {
            &snap.wal_frames
        };
        if !replay_source.is_empty() {
            let frame_refs: Vec<&[u8]> = replay_source.iter().map(|f| f.as_slice()).collect();
            if let Ok((summary, dedupe_entries)) =
                replay_frames_into_lsm_with_dedupe(&mut st.lsm, &frame_refs, 0, true)
            {
                lsn = lsn.max(summary.last_tx_seq.saturating_add(1));
                for entry in dedupe_entries {
                    let resp = match entry.response_kind {
                        RESP_EXEC_BATCH => RpcResponse::ExecBatch {
                            results: Vec::new(),
                            tx_seq: entry.tx_seq,
                        },
                        RESP_TX_COMMIT => RpcResponse::TxCommit {
                            committed_seq: entry.tx_seq,
                        },
                        _ => RpcResponse::Exec {
                            rows_affected: entry.rows_affected,
                            last_insert_rowid: 0,
                        },
                    };
                    st.dedupe.insert(entry.request_id, resp);
                }
            }
        }
        st.ddl_log = snap.ddl_log;
        st.sql_replay = snap.sql_replay;
        st.outbox_watermarks = snap.outbox_watermarks;
        st.outbox_applied = snap.outbox_applied;
        if st.outbox_applied.len() > MAX_OUTBOX_APPLIED {
            let excess = st.outbox_applied.len() - MAX_OUTBOX_APPLIED;
            st.outbox_applied.drain(..excess);
        }
        st.temp_pins = snap.temp_pins;
        st.wal_frame_chunk_ids = snap.wal_frame_chunk_ids;
        st.approx_bytes = snap.approx_bytes;
        st.next_lsn = snap.next_lsn.max(lsn);
        st.dirty = false;
        st.clock_ref = true;
        Ok(st)
    }

    fn to_snapshot(&self) -> PersistedShard {
        let kv_entries = self
            .kv_live
            .iter()
            .map(|((cf, k), v)| (*cf, k.clone(), v.clone()))
            .collect();
        PersistedShard {
            shard_id: self.shard_id,
            group_id: self.group_id,
            ddl_log: self.ddl_log.clone(),
            sql_replay: self.sql_replay.clone(),
            kv_entries,
            outbox_watermarks: self.outbox_watermarks.clone(),
            outbox_applied: self.outbox_applied.clone(),
            temp_pins: self.temp_pins.clone(),
            wal_frame_chunk_ids: self.wal_frame_chunk_ids.clone(),
            wal_frames: Vec::new(),
            approx_bytes: self.approx_bytes,
            next_lsn: self.next_lsn,
        }
    }

    fn alloc_lsn(&mut self) -> u64 {
        let lsn = self.next_lsn;
        self.next_lsn = self.next_lsn.saturating_add(1);
        lsn
    }

    fn record_kv_put(&mut self, cf_id: u32, key: Vec<u8>, val: Vec<u8>) {
        let lsn = self.alloc_lsn();
        let new_len = (key.len() + val.len()) as u64;
        self.lsm.put_cf(cf_id, key.clone(), val.clone(), lsn);
        let old_len = self
            .kv_live
            .insert((cf_id, key.clone()), val)
            .map(|prev| (key.len() + prev.len()) as u64)
            .unwrap_or(0);
        self.approx_bytes = self.approx_bytes.saturating_sub(old_len).saturating_add(new_len);
        self.dirty = true;
    }

    fn push_wal_frame_chunk_id(&mut self, chunk_id: u128) {
        push_wal_frame_chunk_id_into(
            &mut self.wal_frame_chunk_ids,
            chunk_id,
            &mut self.pending_wal_gc,
        );
    }

    fn recompute_approx_bytes(&mut self) {
        let kv_bytes: usize = self
            .kv_live
            .iter()
            .map(|((_, k), v)| k.len() + v.len())
            .sum();
        let sql_bytes: usize = self.sql_replay.iter().map(|s| s.len()).sum();
        self.approx_bytes = (kv_bytes + sql_bytes) as u64;
    }

    fn estimate_memtable_bytes(&self) -> usize {
        self.approx_bytes as usize
    }
}

/// CLOCK eviction cache of open shards on a single lane thread.
struct OpenShardCache {
    shards: BTreeMap<u64, ShardState>,
    clock_hand: usize,
    clock_order: Vec<u64>,
    max_open_shards: Option<usize>,
    evictions: u64,
}

impl OpenShardCache {
    fn new(max_open_shards: Option<usize>) -> Self {
        Self {
            shards: BTreeMap::new(),
            clock_hand: 0,
            clock_order: Vec::new(),
            max_open_shards,
            evictions: 0,
        }
    }

    fn get_mut(&mut self, shard_id: u64) -> Option<&mut ShardState> {
        let st = self.shards.get_mut(&shard_id)?;
        st.clock_ref = true;
        Some(st)
    }

    fn contains(&self, shard_id: u64) -> bool {
        self.shards.contains_key(&shard_id)
    }

    fn insert(&mut self, shard: ShardState) {
        let sid = shard.shard_id;
        if !self.shards.contains_key(&sid) {
            self.clock_order.push(sid);
        }
        self.shards.insert(sid, shard);
    }

    /// Pick a victim shard using CLOCK second-chance replacement.
    /// Skips `pin_shard_id` and any locked shard.
    fn pick_victim(&mut self, pin_shard_id: u64) -> Option<u64> {
        let max = self.max_open_shards?;
        if self.shards.len() < max || self.clock_order.is_empty() {
            return None;
        }
        let len = self.clock_order.len();
        for _ in 0..(len * 2) {
            if self.clock_hand >= self.clock_order.len() {
                self.clock_hand = 0;
            }
            let sid = self.clock_order[self.clock_hand];
            self.clock_hand = (self.clock_hand + 1) % self.clock_order.len();
            if sid == pin_shard_id {
                continue;
            }
            let Some(st) = self.shards.get_mut(&sid) else {
                continue;
            };
            if st.lock.locked {
                continue;
            }
            if st.clock_ref {
                st.clock_ref = false;
            } else {
                return Some(sid);
            }
        }
        None
    }

    fn remove(&mut self, shard_id: u64) -> Option<ShardState> {
        self.clock_order.retain(|&id| id != shard_id);
        if self.clock_hand >= self.clock_order.len() {
            self.clock_hand = 0;
        }
        let out = self.shards.remove(&shard_id);
        if out.is_some() {
            self.evictions = self.evictions.saturating_add(1);
        }
        out
    }

    fn total_memtable_bytes(&self) -> usize {
        self.shards
            .values()
            .map(|s| s.estimate_memtable_bytes())
            .sum()
    }
}

/// Shared-nothing lane state wrapped in `UnsafeCell` (zero `Mutex`/`RwLock` on hot paths).
///
/// Only the single owning lane thread ever dereferences `inner`.
pub struct LaneState {
    inner: UnsafeCell<LaneInner>,
}

// SAFETY: A `LaneState` instance is moved to exactly one lane thread and never
// shared concurrently across threads.
unsafe impl Sync for LaneState {}

struct LaneInner {
    _lane_idx: usize,
    lane_count: usize,
    node_id: u64,
    tenant_id: String,
    owner_addr: String,
    started_at: Instant,
    cached_ts_us: u64,
    data_dir: PathBuf,
    split_threshold_bytes: u64,
    memtable_budget_bytes: usize,
    tombstone_compaction_ratio: f64,
    clamped_waste_threshold: f64,
    slow_query_ms: u64,
    reply_timeout_ms: u64,
    max_vm_steps: Option<u64>,
    dedupe_ring_cap: usize,
    cluster_store: Arc<dyn ClusterMetaStore>,
    shard_zero: ShardZero,
    shard_route_cache: BTreeMap<u64, (u64, ShardRecord)>,
    lease_status: Arc<LeaseStatus>,
    open_shards: OpenShardCache,
    tx_table: TxTable,
    block_cache: BlockCacheTracker,
    bg_tx: Producer<BgJob>,
    committed_seq: u64,
    next_sst_chunk_id: u128,
    auth: LaneAuth,
    auth_cache: LaneAuthCache,
    logger: LaneLogger,
    metrics: LaneMetricsWriter,
    reqs_since_metrics_flush: u64,
    slow_queries_total: u64,
    next_fiber_id: u64,
}

impl LaneState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lane_idx: usize,
        cfg: &MdnodeConfig,
        cluster_store: Arc<dyn ClusterMetaStore>,
        shard_zero: ShardZero,
        lease_status: Arc<LeaseStatus>,
        bg_tx: Producer<BgJob>,
        auth: LaneAuth,
        logger: LaneLogger,
        metrics: LaneMetricsWriter,
    ) -> Self {
        let lane_count = cfg.lanes.max(1);
        let lane_mem_budget = (cfg.memtable_budget_bytes / lane_count).max(1024);
        let lane_bc_budget = (cfg.block_cache_bytes / lane_count).max(1024);
        Self {
            inner: UnsafeCell::new(LaneInner {
                _lane_idx: lane_idx,
                lane_count,
                node_id: cfg.node_id,
                tenant_id: cfg.tenant_id.clone(),
                owner_addr: cfg.bind_addr.to_string(),
                started_at: Instant::now(),
                cached_ts_us: 0,
                data_dir: cfg.data_dir.clone(),
                split_threshold_bytes: cfg.split_threshold_bytes,
                memtable_budget_bytes: lane_mem_budget,
                tombstone_compaction_ratio: cfg.tombstone_compaction_ratio,
                clamped_waste_threshold: cfg.clamped_waste_threshold,
                slow_query_ms: cfg.slow_query_ms,
                reply_timeout_ms: cfg.reply_timeout_ms,
                max_vm_steps: cfg.max_vm_steps,
                dedupe_ring_cap: cfg.dedupe_ring_cap.max(1),
                cluster_store,
                shard_zero,
                shard_route_cache: BTreeMap::new(),
                lease_status,
                open_shards: OpenShardCache::new(cfg.max_open_shards),
                tx_table: TxTable::new(lane_idx),
                block_cache: BlockCacheTracker::new(lane_bc_budget),
                bg_tx,
                committed_seq: 1,
                next_sst_chunk_id: 0x2000_0000_0000_0000_0000_0000_0000_0000u128
                    | ((cfg.node_id as u128) << 64)
                    | ((lane_idx as u128) << 48)
                    | 1,
                auth,
                auth_cache: LaneAuthCache::new(
                    AUTH_CACHE_MAX_ENTRIES,
                    MAX_AUTH_TOKEN_BYTES,
                    AUTH_CACHE_TTL_MS,
                ),
                logger,
                metrics,
                reqs_since_metrics_flush: 0,
                slow_queries_total: 0,
                next_fiber_id: 1,
            }),
        }
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn get_mut(&self) -> &mut LaneInner {
        &mut *self.inner.get()
    }

    /// Execute a single RPC with default envelope metadata (no deadline, empty token).
    pub fn handle_request(&self, req: RpcRequest) -> RpcResponse {
        self.handle_request_with_envelope(req, 0, &[])
    }

    /// Execute a single RPC envelope on a pooled `reactor::Fiber`.
    pub fn handle_request_with_envelope(
        &self,
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: &[u8],
    ) -> RpcResponse {
        let req_start = Instant::now();
        let (fiber_id, ts_us) = unsafe {
            let st = self.get_mut();
            let id = st.next_fiber_id;
            st.next_fiber_id = st.next_fiber_id.saturating_add(1);
            st.cached_ts_us = st.started_at.elapsed().as_micros() as u64;
            (id, st.cached_ts_us)
        };
        let state_ptr = self as *const LaneState as usize;
        let out: Rc<RefCell<Option<RpcResponse>>> = Rc::new(RefCell::new(None));
        let out_slot = Rc::clone(&out);
        let auth_token_owned = auth_token.to_vec();
        let mut fiber = Fiber::new(move |api: &FiberApi<'_>| {
            // SAFETY: Fiber runs exclusively on this lane thread and never yields
            // while holding a borrow into `LaneInner`.
            let lane = unsafe { &*(state_ptr as *const LaneState) };
            let resp = dispatch_on_fiber(lane, fiber_id, req, deadline_ms, &auth_token_owned, api);
            *out_slot.borrow_mut() = Some(resp);
            Ok(())
        });
        let resp = loop {
            match fiber.poll(now_ms()) {
                FiberStatus::Done => {
                    break out.borrow_mut().take().unwrap_or_else(|| {
                        rpc_err(
                            ErrorCode::IoError,
                            "fiber finished without response",
                            0,
                            0,
                            String::new(),
                        )
                    });
                }
                FiberStatus::Waiting(_) => {
                    continue;
                }
            }
        };
        let latency_us = req_start.elapsed().as_micros() as u64;
        unsafe {
            let st = self.get_mut();
            st.cached_ts_us = ts_us.saturating_add(latency_us);
            st.metrics.inc_counter(M_CTR_REQUESTS);
            if matches!(resp, RpcResponse::Error(_)) {
                st.metrics.inc_counter(M_CTR_ERRORS);
            }
            st.metrics
                .observe_histogram_us(M_HIST_REQUEST_LATENCY_US, latency_us);
            st.metrics
                .set_gauge(M_GAUGE_OPEN_SHARDS, st.open_shards.shards.len() as u64);
            st.metrics
                .set_gauge(M_GAUGE_ACTIVE_TXS, st.tx_table.entries.len() as u64);
            st.metrics
                .set_gauge(M_GAUGE_SLOW_QUERIES, st.slow_queries_total);
            st.reqs_since_metrics_flush = st.reqs_since_metrics_flush.saturating_add(1);
            if st.reqs_since_metrics_flush >= METRICS_FLUSH_INTERVAL {
                st.metrics.flush_to_shared();
                st.reqs_since_metrics_flush = 0;
            }
            st.logger.flush_dropped();
        }
        resp
    }

    /// Reclaim expired interactive transactions on this lane.
    pub fn reap_expired_txs(&self) {
        let now = now_ms();
        let st = unsafe { self.get_mut() };
        let expired = st.tx_table.take_expired(now);
        for tx in expired {
            if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
            }
        }
        if st.reqs_since_metrics_flush > 0 {
            st.metrics.flush_to_shared();
            st.reqs_since_metrics_flush = 0;
        }
    }

    /// Flush all open shards and seal their WAL chunks on this lane (used by `Drain` & shutdown).
    pub fn drain_shards(&self) -> (u32, bool) {
        let st = unsafe { self.get_mut() };
        for tx in st.tx_table.remove_all() {
            if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
            }
        }
        let shard_ids: Vec<u64> = st.open_shards.shards.keys().copied().collect();
        let mut drained = 0u32;
        let mut ok = true;
        if !st.lease_status.is_valid() {
            return (0, false);
        }
        let epoch = st.lease_status.epoch();
        for sid in shard_ids {
            let mut manifest_cid = 0u128;
            if let Some(rec) = st.shard_zero.get_shard(sid) {
                if rec.owner_node_id != st.node_id {
                    continue;
                }
                manifest_cid = rec.manifest_chunk_id;
            }
            match st.flush_shard(sid) {
                Ok(()) => {
                    drained = drained.saturating_add(1);
                    if let Some(rec) = st.shard_zero.get_shard(sid) {
                        manifest_cid = rec.manifest_chunk_id;
                    }
                    let wal_cids: Vec<u128> = st
                        .open_shards
                        .shards
                        .get(&sid)
                        .map(|s| s.wal_frame_chunk_ids.clone())
                        .unwrap_or_default();
                    let mut sealed_any = false;
                    if manifest_cid != 0 && st.cluster_store.seal_chunk(manifest_cid, epoch).is_ok()
                    {
                        sealed_any = true;
                    }
                    for wal_cid in wal_cids {
                        if st.cluster_store.seal_chunk(wal_cid, epoch).is_ok() {
                            sealed_any = true;
                        }
                    }
                    if sealed_any {
                        st.logger.info(
                            st.cached_ts_us,
                            TAG_SEAL,
                            0,
                            sid,
                            epoch as i64,
                            0,
                            "wal sealed on drain",
                        );
                    }
                }
                Err(e) => {
                    ok = false;
                    st.logger.error(
                        st.cached_ts_us,
                        TAG_SEAL,
                        0,
                        sid,
                        ErrorCode::IoError as i64,
                        0,
                        &e,
                    );
                }
            }
        }
        st.metrics.flush_to_shared();
        st.reqs_since_metrics_flush = 0;
        st.logger.flush_dropped();
        (drained, ok)
    }

    /// Clean shutdown: rollback idle open txs and flush all open shards to storage.
    pub fn flush_and_shutdown(&self) {
        let _ = self.drain_shards();
    }
}

fn action_for_request(req: &RpcRequest) -> Action {
    match req {
        RpcRequest::Query { .. }
        | RpcRequest::ScanRange { .. }
        | RpcRequest::SkipScanPrefixes { .. }
        | RpcRequest::SyncRoutes { .. }
        | RpcRequest::Health
        | RpcRequest::QueryOutbox { .. } => Action::Read,
        RpcRequest::Exec { .. }
        | RpcRequest::ExecBatch { .. }
        | RpcRequest::TxBegin { .. }
        | RpcRequest::TxStep { .. }
        | RpcRequest::TxCommit { .. }
        | RpcRequest::TxRollback { .. }
        | RpcRequest::OutboxApply { .. }
        | RpcRequest::TempPin { .. }
        | RpcRequest::Split { .. } => Action::Write,
        RpcRequest::Ddl { .. } => Action::Ddl,
        RpcRequest::Compact { .. } | RpcRequest::Drain { .. } => Action::Admin,
    }
}

fn request_id_and_shard(req: &RpcRequest) -> (u64, u64) {
    match req {
        RpcRequest::Exec {
            request_id,
            shard_id,
            ..
        }
        | RpcRequest::ExecBatch {
            request_id,
            shard_id,
            ..
        }
        | RpcRequest::TxCommit {
            request_id,
            shard_id,
            ..
        }
        | RpcRequest::Split {
            request_id,
            shard_id,
            ..
        } => (*request_id, *shard_id),
        RpcRequest::Ddl { request_id, .. } => (*request_id, 0),
        RpcRequest::TempPin { request_id, .. } => (*request_id, 0),
        RpcRequest::Query { shard_id, .. }
        | RpcRequest::TxBegin { shard_id, .. }
        | RpcRequest::TxStep { shard_id, .. }
        | RpcRequest::TxRollback { shard_id, .. }
        | RpcRequest::Compact { shard_id, .. }
        | RpcRequest::ScanRange { shard_id, .. }
        | RpcRequest::SkipScanPrefixes { shard_id, .. }
        | RpcRequest::QueryOutbox { shard_id, .. } => (0, *shard_id),
        RpcRequest::OutboxApply {
            target_shard_id, ..
        } => (0, *target_shard_id),
        RpcRequest::SyncRoutes { .. } | RpcRequest::Health | RpcRequest::Drain { .. } => (0, 0),
    }
}

fn dispatch_on_fiber(
    lane: &LaneState,
    fiber_id: u64,
    req: RpcRequest,
    deadline_ms: u64,
    auth_token: &[u8],
    _api: &FiberApi<'_>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let now = now_ms();
    let (req_id, req_shard_id) = request_id_and_shard(&req);

    // 1. Deadline check before any work.
    if deadline_ms > 0 && now > deadline_ms {
        st.metrics.inc_counter(M_CTR_DEADLINE_EXCEEDED);
        return rpc_err(
            ErrorCode::Overloaded,
            "request deadline exceeded",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    // 2. Authentication & authorization via lane-local LaneAuthCache.
    if !matches!(req, RpcRequest::Health) {
        let action = action_for_request(&req);
        if let Err(err_resp) = st.check_auth(auth_token, action, req_id, req_shard_id, now) {
            return err_resp;
        }
    }

    // Reap any expired interactive transactions before handling the request.
    lane.reap_expired_txs();

    match req {
        RpcRequest::Exec {
            shard_id,
            route_epoch,
            request_id,
            sql,
            params,
        } => handle_exec(lane, fiber_id, shard_id, route_epoch, request_id, sql, params),
        RpcRequest::ExecBatch {
            shard_id,
            route_epoch,
            request_id,
            statements,
        } => handle_exec_batch(lane, fiber_id, shard_id, route_epoch, request_id, statements),
        RpcRequest::Query {
            shard_id,
            route_epoch,
            sql,
            params,
            limit,
            cursor,
        } => handle_query(lane, shard_id, route_epoch, sql, params, limit, cursor),
        RpcRequest::TxBegin {
            shard_id,
            route_epoch,
            ttl_ms,
        } => handle_tx_begin(lane, fiber_id, shard_id, route_epoch, ttl_ms),
        RpcRequest::TxStep {
            shard_id,
            tx_id,
            sql,
            params,
            savepoint_op,
        } => handle_tx_step(lane, shard_id, tx_id, sql, params, savepoint_op),
        RpcRequest::TxCommit {
            shard_id,
            tx_id,
            request_id,
        } => handle_tx_commit(lane, shard_id, tx_id, request_id),
        RpcRequest::TxRollback { shard_id, tx_id } => handle_tx_rollback(lane, shard_id, tx_id),
        RpcRequest::Ddl {
            group_name,
            ddl_sql,
            request_id,
        } => handle_ddl(lane, group_name, ddl_sql, request_id),
        RpcRequest::Split {
            shard_id,
            split_key,
            request_id,
        } => handle_split(lane, shard_id, split_key, request_id),
        RpcRequest::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
            major,
        } => handle_compact(lane, shard_id, cf_id, force_rewrite_clamped, major),
        RpcRequest::ScanRange {
            shard_id,
            route_epoch,
            cf_id,
            low_key,
            high_key,
            limit,
        } => handle_scan_range(lane, shard_id, route_epoch, cf_id, low_key, high_key, limit),
        RpcRequest::SkipScanPrefixes {
            shard_id,
            route_epoch,
            cf_id,
            prefix_len,
            start_key,
            limit,
        } => handle_skip_scan(
            lane,
            shard_id,
            route_epoch,
            cf_id,
            prefix_len,
            start_key,
            limit,
        ),
        RpcRequest::OutboxApply {
            target_shard_id,
            source_shard_id,
            entries,
        } => handle_outbox_apply(lane, target_shard_id, source_shard_id, entries),
        RpcRequest::QueryOutbox { shard_id, limit } => handle_query_outbox(lane, shard_id, limit),
        RpcRequest::TempPin {
            target_hash,
            ttl_ms,
            request_id,
        } => handle_temp_pin(lane, target_hash, ttl_ms, request_id),
        RpcRequest::SyncRoutes {
            since_route_epoch,
            limit,
        } => handle_sync_routes(lane, since_route_epoch, limit),
        RpcRequest::Health => handle_health(lane),
        RpcRequest::Drain { timeout_ms: _ } => {
            let (drained_shards, ok) = lane.drain_shards();
            RpcResponse::Drain { drained_shards, ok }
        }
    }
}

fn rpc_err(
    code: ErrorCode,
    message: impl Into<String>,
    latest_route_epoch: u64,
    owner_node_id: u64,
    owner_addr: String,
) -> RpcResponse {
    RpcResponse::Error(RpcErrorPayload {
        code,
        message: message.into(),
        latest_route_epoch,
        owner_node_id,
        owner_addr,
    })
}

impl LaneInner {
    fn owner_lane_for(&self, shard_id: u64) -> u16 {
        (shard_id as usize % self.lane_count.max(1)) as u16
    }

    fn check_auth(
        &mut self,
        token: &[u8],
        action: Action,
        req_id: u64,
        shard_id: u64,
        now_ms: u64,
    ) -> Result<(), RpcResponse> {
        if token.len() > MAX_AUTH_TOKEN_BYTES {
            self.metrics.inc_counter(M_CTR_AUTH_DENIED);
            self.logger.debug(
                self.cached_ts_us,
                TAG_AUTH,
                req_id,
                shard_id,
                ErrorCode::Unauthenticated as i64,
                0,
                "auth token exceeds max length",
            );
            return Err(rpc_err(
                ErrorCode::Unauthenticated,
                "auth token exceeds maximum length",
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }

        let principal = if token.is_empty() {
            match self.auth.authenticator.authenticate(&[], now_ms) {
                Ok(p) => Arc::new(p),
                Err(e) => {
                    self.metrics.inc_counter(M_CTR_AUTH_DENIED);
                    let msg = e.to_string();
                    self.logger.debug(
                        self.cached_ts_us,
                        TAG_AUTH,
                        req_id,
                        shard_id,
                        ErrorCode::Unauthenticated as i64,
                        0,
                        &msg,
                    );
                    return Err(rpc_err(
                        ErrorCode::Unauthenticated,
                        msg,
                        self.shard_zero.latest_route_epoch(),
                        self.node_id,
                        self.owner_addr.clone(),
                    ));
                }
            }
        } else if let Some(cached) = self.auth_cache.get(token, now_ms) {
            cached
        } else {
            match self.auth.authenticator.authenticate(token, now_ms) {
                Ok(p) => match self.auth_cache.insert(token, p, now_ms) {
                    Ok(arc_p) => arc_p,
                    Err(e) => {
                        self.metrics.inc_counter(M_CTR_AUTH_DENIED);
                        let msg = e.to_string();
                        self.logger.debug(
                            self.cached_ts_us,
                            TAG_AUTH,
                            req_id,
                            shard_id,
                            ErrorCode::Unauthenticated as i64,
                            0,
                            &msg,
                        );
                        return Err(rpc_err(
                            ErrorCode::Unauthenticated,
                            msg,
                            self.shard_zero.latest_route_epoch(),
                            self.node_id,
                            self.owner_addr.clone(),
                        ));
                    }
                },
                Err(e) => {
                    self.metrics.inc_counter(M_CTR_AUTH_DENIED);
                    let msg = e.to_string();
                    self.logger.debug(
                        self.cached_ts_us,
                        TAG_AUTH,
                        req_id,
                        shard_id,
                        ErrorCode::Unauthenticated as i64,
                        0,
                        &msg,
                    );
                    return Err(rpc_err(
                        ErrorCode::Unauthenticated,
                        msg,
                        self.shard_zero.latest_route_epoch(),
                        self.node_id,
                        self.owner_addr.clone(),
                    ));
                }
            }
        };

        // Enforce tenant isolation when principal specifies a tenant_id.
        if !principal.tenant_id.is_empty() && principal.tenant_id != self.tenant_id {
            self.metrics.inc_counter(M_CTR_AUTH_DENIED);
            let msg = format!(
                "tenant mismatch: principal='{}' server='{}'",
                principal.tenant_id, self.tenant_id
            );
            self.logger.debug(
                self.cached_ts_us,
                TAG_AUTH,
                req_id,
                shard_id,
                ErrorCode::PermissionDenied as i64,
                0,
                &msg,
            );
            return Err(rpc_err(
                ErrorCode::PermissionDenied,
                msg,
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }

        let resource = Resource::new(
            if principal.tenant_id.is_empty() {
                ""
            } else {
                self.tenant_id.as_str()
            },
            "shard",
            shard_id.to_string(),
        );
        if let Err(e) = self.auth.authorizer.authorize(&principal, &resource, action) {
            self.metrics.inc_counter(M_CTR_AUTH_DENIED);
            let msg = e.to_string();
            let code = match e {
                AuthError::MissingCredential | AuthError::InvalidCredential | AuthError::Expired { .. } => {
                    ErrorCode::Unauthenticated
                }
                AuthError::TenantMismatch { .. } | AuthError::Denied(_) => ErrorCode::PermissionDenied,
            };
            self.logger.debug(
                self.cached_ts_us,
                TAG_AUTH,
                req_id,
                shard_id,
                code as i64,
                0,
                &msg,
            );
            return Err(rpc_err(
                code,
                msg,
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }
        Ok(())
    }

    fn check_lease_valid(&mut self) -> Result<(), RpcResponse> {
        if !self.lease_status.is_valid() {
            self.logger.warn(
                self.cached_ts_us,
                TAG_LEASE,
                0,
                0,
                ErrorCode::LeaseLost as i64,
                0,
                "host lease expired or invalid",
            );
            return Err(rpc_err(
                ErrorCode::LeaseLost,
                "host lease expired or invalid",
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }
        Ok(())
    }

    fn maybe_log_slow_query(&mut self, req_id: u64, shard_id: u64, elapsed_us: u64, label: &str) {
        let elapsed_ms = elapsed_us / 1000;
        if self.slow_query_ms > 0 && elapsed_ms >= self.slow_query_ms {
            self.slow_queries_total = self.slow_queries_total.saturating_add(1);
            self.logger.warn(
                self.cached_ts_us,
                TAG_SLOW_QUERY,
                req_id,
                shard_id,
                0,
                elapsed_us,
                label,
            );
        }
    }

    fn lsm_config(&self) -> LsmConfig {
        LsmConfig {
            tombstone_compaction_ratio: self.tombstone_compaction_ratio,
            clamped_waste_threshold: self.clamped_waste_threshold,
            ..LsmConfig::default()
        }
    }

    fn check_shard_epoch(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        require_owner: bool,
    ) -> Result<ShardRecord, RpcResponse> {
        let cur_gen = self.shard_zero.route_gen();
        let rec = if let Some((seen_gen, cached)) = self.shard_route_cache.get(&shard_id) {
            if *seen_gen == cur_gen {
                cached.clone()
            } else {
                let fresh = match self.shard_zero.get_shard(shard_id) {
                    Some(r) => r,
                    None => {
                        let r = self.shard_zero.ensure_shard(
                            shard_id,
                            1,
                            self.node_id,
                            &self.owner_addr,
                            self.lease_status.epoch(),
                        );
                        self.shard_zero
                            .set_owner_lane(shard_id, self.owner_lane_for(shard_id));
                        r
                    }
                };
                self.shard_route_cache
                    .insert(shard_id, (cur_gen, fresh.clone()));
                fresh
            }
        } else {
            let fresh = match self.shard_zero.get_shard(shard_id) {
                Some(r) => r,
                None => {
                    let r = self.shard_zero.ensure_shard(
                        shard_id,
                        1,
                        self.node_id,
                        &self.owner_addr,
                        self.lease_status.epoch(),
                    );
                    self.shard_zero
                        .set_owner_lane(shard_id, self.owner_lane_for(shard_id));
                    r
                }
            };
            self.shard_route_cache
                .insert(shard_id, (cur_gen, fresh.clone()));
            fresh
        };
        if require_owner && rec.owner_node_id != self.node_id {
            return Err(rpc_err(
                ErrorCode::NotOwner,
                format!("shard {shard_id} owned by node {}", rec.owner_node_id),
                rec.route_epoch,
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if rec.state == "split" {
            return Err(rpc_err(
                ErrorCode::StaleEpoch,
                format!("shard {shard_id} has been split"),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if rec.state == "splitting" {
            return Err(rpc_err(
                ErrorCode::ShardSplitting,
                format!("shard {shard_id} is currently splitting"),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if route_epoch != 0 && route_epoch < rec.route_epoch {
            return Err(rpc_err(
                ErrorCode::StaleEpoch,
                format!(
                    "stale route_epoch {route_epoch} < current {}",
                    rec.route_epoch
                ),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        Ok(rec)
    }

    fn shard_file_path(&self, shard_id: u64) -> PathBuf {
        self.data_dir.join(format!("shard_{shard_id}.json"))
    }

    fn shard_chunk_id(shard_id: u64) -> u128 {
        0x1000_0000_0000_0000_0000_0000_0000_0000u128 | (shard_id as u128)
    }

    fn shard_manifest_chunk_id(
        shard_id: u64,
        node_id: u64,
        manifest_gen: u64,
    ) -> Result<u128, String> {
        checked_shard_manifest_chunk_id(shard_id, node_id, manifest_gen)
    }

    fn shard_wal_frame_chunk_id(
        shard_id: u64,
        node_id: u64,
        tx_seq: u64,
    ) -> Result<u128, String> {
        checked_shard_wal_frame_chunk_id(shard_id, node_id, tx_seq)
    }

    #[allow(clippy::too_many_arguments)]
    fn persist_wal_frame(
        &mut self,
        shard_id: u64,
        request_id: u64,
        tx_seq: u64,
        rows_affected: u64,
        response_kind: u8,
        has_outbox_rows: bool,
        payload_key: Vec<u8>,
        payload_val: Vec<u8>,
    ) -> Result<u128, String> {
        let flags = if has_outbox_rows {
            FLAG_HAS_OUTBOX_ROWS
        } else {
            0
        };
        let batch = WalBatch {
            flags,
            response_kind,
            request_id,
            tx_seq,
            rows_affected,
            ops: vec![WalOp::Put {
                cf_id: 0,
                key: payload_key,
                val: payload_val,
            }],
        };
        let frame = encode_batch(&batch).map_err(|e| format!("encode MDBC v2 frame: {e}"))?;
        let wal_chunk_id = Self::shard_wal_frame_chunk_id(shard_id, self.node_id, tx_seq)?;
        self.cluster_store.put_chunk(wal_chunk_id, frame)?;
        self.metrics.inc_counter(M_CTR_WAL_COMMITS);
        Ok(wal_chunk_id)
    }

    fn flush_shard(&mut self, shard_id: u64) -> Result<(), String> {
        let (bytes, size_bytes) = {
            let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
                return Ok(());
            };
            shard.recompute_approx_bytes();
            let snap = shard.to_snapshot();
            let bytes =
                serde_json::to_vec(&snap).map_err(|e| format!("encode shard {shard_id}: {e}"))?;
            (bytes, snap.approx_bytes)
        };
        let shard_meta = self.shard_zero.get_shard(shard_id);
        if let Some(ref rec) = shard_meta {
            if rec.owner_node_id != self.node_id {
                return Err(format!(
                    "shard {shard_id} flush fenced out: owned by node {}, not {}",
                    rec.owner_node_id, self.node_id
                ));
            }
        }
        let next_gen = shard_meta
            .as_ref()
            .map(|r| r.manifest_gen.saturating_add(1))
            .unwrap_or(1);
        let expected_epoch = shard_meta.as_ref().map(|r| r.host_lease_epoch);
        let chunk_id = Self::shard_manifest_chunk_id(shard_id, self.node_id, next_gen)?;

        if std::fs::create_dir_all(&self.data_dir).is_ok() {
            let _ = std::fs::write(self.shard_file_path(shard_id), &bytes);
        }
        self.cluster_store.put_chunk(chunk_id, bytes)?;
        if let Some(epoch) = expected_epoch {
            let updated = match self.shard_zero.update_shard_manifest_fenced(
                shard_id,
                self.node_id,
                epoch,
                chunk_id,
                size_bytes,
            ) {
                Ok(ok) => ok,
                Err(e) => {
                    let _ = self.cluster_store.delete_chunk(chunk_id);
                    return Err(e);
                }
            };
            if !updated {
                let _ = self.cluster_store.delete_chunk(chunk_id);
                return Err(format!(
                    "shard {shard_id} manifest update fenced out (node {} epoch {epoch})",
                    self.node_id
                ));
            }
        }
        self.block_cache.record_access(chunk_id, size_bytes as usize);
        let evicted_wal_gc = if let Some(shard) = self.open_shards.shards.get_mut(&shard_id) {
            shard.dirty = false;
            std::mem::take(&mut shard.pending_wal_gc)
        } else {
            Vec::new()
        };
        let _ = self.bg_tx.push(BgJob::ShardFlushed {
            shard_id,
            manifest_chunk_id: chunk_id,
            size_bytes,
        });
        if !evicted_wal_gc.is_empty() {
            let ts_ms = now_ms();
            let mut retry_gc = Vec::new();
            for wal_cid in evicted_wal_gc {
                if self
                    .bg_tx
                    .push(BgJob::GcManifests {
                        obsolete_chunk_id: Some(wal_cid),
                        obsolete_at_ms: ts_ms,
                    })
                    .is_err()
                {
                    retry_gc.push(wal_cid);
                }
            }
            if !retry_gc.is_empty() {
                if let Some(shard) = self.open_shards.shards.get_mut(&shard_id) {
                    shard.pending_wal_gc.extend(retry_gc);
                }
            }
        }
        Ok(())
    }

    fn ensure_shard_open(&mut self, shard_id: u64, group_id: u64) -> Result<&mut ShardState, String> {
        if self.open_shards.contains(shard_id) {
            return Ok(self.open_shards.get_mut(shard_id).expect("shard open"));
        }
        while let Some(victim_id) = self.open_shards.pick_victim(shard_id) {
            self.flush_shard(victim_id)?;
            let _ = self.open_shards.remove(victim_id);
        }
        let manifest_cid = self
            .shard_zero
            .get_shard(shard_id)
            .map(|r| r.manifest_chunk_id)
            .unwrap_or(0);
        let legacy_cid = Self::shard_chunk_id(shard_id);
        let (chunk_id, loaded_bytes) = if manifest_cid != 0 {
            if let Ok(Some(b)) = self.cluster_store.get_chunk(manifest_cid) {
                (manifest_cid, Some(b))
            } else if let Ok(Some(b)) = self.cluster_store.get_chunk(legacy_cid) {
                (legacy_cid, Some(b))
            } else {
                (manifest_cid, std::fs::read(self.shard_file_path(shard_id)).ok())
            }
        } else if let Ok(Some(b)) = self.cluster_store.get_chunk(legacy_cid) {
            (legacy_cid, Some(b))
        } else {
            (legacy_cid, std::fs::read(self.shard_file_path(shard_id)).ok())
        };
        let shard = if let Some(bytes) = loaded_bytes {
            let snap: PersistedShard = serde_json::from_slice(&bytes)
                .map_err(|e| format!("decode shard {shard_id}: {e}"))?;
            let mut loaded_wal_frames = Vec::with_capacity(snap.wal_frame_chunk_ids.len());
            for &wal_cid in &snap.wal_frame_chunk_ids {
                if let Ok(Some(frame)) = self.cluster_store.get_chunk(wal_cid) {
                    loaded_wal_frames.push(frame);
                }
            }
            self.block_cache.record_access(chunk_id, bytes.len());
            let s = ShardState::from_snapshot(
                snap,
                &loaded_wal_frames,
                self.lsm_config(),
                self.dedupe_ring_cap,
            )?;
            self.committed_seq = self.committed_seq.max(s.next_lsn);
            s
        } else {
            ShardState::open_new(shard_id, group_id, self.lsm_config(), self.dedupe_ring_cap)?
        };
        self.open_shards.insert(shard);
        Ok(self.open_shards.get_mut(shard_id).expect("just inserted"))
    }

    fn maybe_hint_bg(&mut self, shard_id: u64) {
        let mem_bytes = self.open_shards.total_memtable_bytes();
        if mem_bytes > self.memtable_budget_bytes {
            let _ = self.bg_tx.push(BgJob::Compact {
                shard_id,
                cf_id: None,
                force_rewrite_clamped: false,
            });
        }
        if let Some(shard) = self.open_shards.shards.get(&shard_id) {
            if should_auto_split(shard.approx_bytes, self.split_threshold_bytes) {
                let _ = self.bg_tx.push(BgJob::AutoSplit {
                    shard_id,
                    size_bytes: shard.approx_bytes,
                });
            }
        }
    }

    fn sync_sys_table_groups_on_shard0(&mut self) -> Result<(), String> {
        let groups = self.shard_zero.table_groups();
        let shard0 = self.ensure_shard_open(0, 0)?;
        for g in groups {
            let mut sql = String::from(
                "INSERT INTO sys_table_groups \
                 (group_id, group_name, shard_strategy, ddl_sql, schema_version, created_at_ms) \
                 VALUES (",
            );
            sql.push_str(&g.group_id.to_string());
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.group_name));
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.shard_strategy));
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.ddl_sql));
            sql.push_str(", ");
            sql.push_str(&g.schema_version.to_string());
            sql.push_str(", ");
            sql.push_str(&g.created_at_ms.to_string());
            sql.push_str(
                ") ON CONFLICT(group_name) DO UPDATE SET \
                 shard_strategy = excluded.shard_strategy, \
                 ddl_sql = excluded.ddl_sql, \
                 schema_version = excluded.schema_version",
            );
            shard0.sql_db.execute(&sql).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

fn handle_exec(
    lane: &LaneState,
    fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    request_id: u64,
    sql: String,
    params: Vec<SqlValue>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_EXEC);
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let max_vm_steps = st.max_vm_steps;
    let t0 = Instant::now();
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if !shard.lock.try_acquire() {
        shard.lock.enqueue_waiter(fiber_id);
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let prev_ddl_len = shard.ddl_log.len();
    let prev_replay_len = shard.sql_replay.len();
    let prev_approx = shard.approx_bytes;
    let use_tx = shard.sql_db.execute("BEGIN").is_ok();
    let exec_res = exec_sql_on_shard_bound(shard, &sql, &params, false, max_vm_steps);
    let elapsed_us = t0.elapsed().as_micros() as u64;
    st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec");

    match exec_res {
        Ok((rows_affected, last_insert_rowid)) => {
            let tx_seq = st.committed_seq.max(
                st.open_shards
                    .shards
                    .get(&shard_id)
                    .map(|s| s.next_lsn)
                    .unwrap_or(1),
            );
            let key = format!("wal:{shard_id}:{tx_seq}").into_bytes();
            let val = render_sql_with_params(&sql, &params).into_bytes();
            let has_outbox = sql.to_ascii_lowercase().contains("morze_ref_outbox");
            let wal_cid = match st.persist_wal_frame(
                shard_id,
                request_id,
                tx_seq,
                rows_affected,
                RESP_EXEC,
                has_outbox,
                key,
                val,
            ) {
                Ok(cid) => cid,
                Err(e) => {
                    let shard = st.open_shards.get_mut(shard_id).expect("shard open");
                    if use_tx {
                        let _ = shard.sql_db.execute("ROLLBACK");
                    } else if let Ok(rebuilt) = MorzeDbLocal::open_in_memory() {
                        for ddl in &shard.ddl_log[..prev_ddl_len] {
                            let _ = rebuilt.execute(ddl);
                        }
                        for s in &shard.sql_replay[..prev_replay_len] {
                            let _ = rebuilt.execute(s);
                        }
                        shard.sql_db = rebuilt;
                    }
                    shard.ddl_log.truncate(prev_ddl_len);
                    shard.sql_replay.truncate(prev_replay_len);
                    shard.approx_bytes = prev_approx;
                    shard.lock.release();
                    return rpc_err(
                        ErrorCode::IoError,
                        e,
                        rec.route_epoch,
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
            };
            st.committed_seq = tx_seq.saturating_add(1);
            let shard = st.open_shards.get_mut(shard_id).expect("shard open");
            if use_tx {
                if let Err(e) = shard.sql_db.execute("COMMIT") {
                    let _ = shard.sql_db.execute("ROLLBACK");
                    shard.ddl_log.truncate(prev_ddl_len);
                    shard.sql_replay.truncate(prev_replay_len);
                    shard.approx_bytes = prev_approx;
                    shard.lock.release();
                    return rpc_err(
                        ErrorCode::SqlError,
                        e.to_string(),
                        rec.route_epoch,
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
            }
            shard.lock.release();
            shard.next_lsn = shard.next_lsn.max(tx_seq.saturating_add(1));
            shard.push_wal_frame_chunk_id(wal_cid);
            shard.dirty = true;
            let r = RpcResponse::Exec {
                rows_affected,
                last_insert_rowid,
            };
            shard.dedupe.insert(request_id, r.clone());
            st.maybe_hint_bg(shard_id);
            r
        }
        Err(e) => {
            let shard = st.open_shards.get_mut(shard_id).expect("shard open");
            if use_tx {
                let _ = shard.sql_db.execute("ROLLBACK");
            }
            shard.ddl_log.truncate(prev_ddl_len);
            shard.sql_replay.truncate(prev_replay_len);
            shard.approx_bytes = prev_approx;
            shard.lock.release();
            rpc_err(
                ErrorCode::SqlError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    }
}

fn handle_exec_batch(
    lane: &LaneState,
    fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    request_id: u64,
    statements: Vec<BatchStmt>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_EXEC);
    if statements.len() > MAX_BATCH_STMTS {
        return rpc_err(
            ErrorCode::InvalidArgument,
            format!(
                "batch size {} exceeds max {MAX_BATCH_STMTS}",
                statements.len()
            ),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let max_vm_steps = st.max_vm_steps;
    let t0 = Instant::now();
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if !shard.lock.try_acquire() {
        shard.lock.enqueue_waiter(fiber_id);
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    if let Err(e) = shard.sql_db.execute("BEGIN") {
        shard.lock.release();
        return rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let mut results = Vec::with_capacity(statements.len());
    let mut total_rows = 0u64;
    let mut replay_batch = Vec::with_capacity(statements.len());
    let mut has_outbox = false;

    for stmt in &statements {
        if stmt.sql.to_ascii_lowercase().contains("morze_ref_outbox") {
            has_outbox = true;
        }
        match execute_bound(&shard.sql_db, &stmt.sql, &stmt.params, max_vm_steps) {
            Ok(()) => {
                total_rows = total_rows.saturating_add(1);
                replay_batch.push(render_sql_with_params(&stmt.sql, &stmt.params));
                results.push(BatchStmtResult {
                    rows_affected: 1,
                    last_insert_rowid: 0,
                });
            }
            Err(e) => {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
                return rpc_err(
                    ErrorCode::SqlError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        }
    }

    let elapsed_us = t0.elapsed().as_micros() as u64;
    st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec_batch");

    let tx_seq = st.committed_seq.max(
        st.open_shards
            .shards
            .get(&shard_id)
            .map(|s| s.next_lsn)
            .unwrap_or(1),
    );
    let key = format!("wal:{shard_id}:{tx_seq}").into_bytes();
    let val = replay_batch.join("; ").into_bytes();
    let wal_cid = match st.persist_wal_frame(
        shard_id,
        request_id,
        tx_seq,
        total_rows,
        RESP_EXEC_BATCH,
        has_outbox,
        key,
        val,
    ) {
        Ok(cid) => cid,
        Err(e) => {
            let shard = st.open_shards.get_mut(shard_id).expect("shard open");
            let _ = shard.sql_db.execute("ROLLBACK");
            shard.lock.release();
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };

    st.committed_seq = tx_seq.saturating_add(1);
    let shard = st.open_shards.get_mut(shard_id).expect("shard open");
    if let Err(e) = shard.sql_db.execute("COMMIT") {
        let _ = shard.sql_db.execute("ROLLBACK");
        shard.lock.release();
        return rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    shard.lock.release();
    let added_bytes: u64 = replay_batch.iter().map(|s| s.len() as u64).sum();
    shard.sql_replay.extend(replay_batch);
    shard.approx_bytes = shard.approx_bytes.saturating_add(added_bytes);
    shard.next_lsn = shard.next_lsn.max(tx_seq.saturating_add(1));
    shard.push_wal_frame_chunk_id(wal_cid);
    shard.dirty = true;
    let resp = RpcResponse::ExecBatch { results, tx_seq };
    shard.dedupe.insert(request_id, resp.clone());
    st.maybe_hint_bg(shard_id);
    resp
}

fn handle_query(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    sql: String,
    params: Vec<SqlValue>,
    limit: u32,
    cursor: Vec<u8>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_QUERY);
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if shard_id == 0 {
        if let Err(e) = st.sync_sys_table_groups_on_shard0() {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let max_vm_steps = st.max_vm_steps;
    let t0 = Instant::now();
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let offset = decode_cursor_offset(&cursor);
    let page_limit = if limit == 0 {
        MAX_ROWS_PER_PAGE
    } else {
        (limit as usize).min(MAX_ROWS_PER_PAGE)
    };
    let res = query_bound_with_columns(&shard.sql_db, &sql, &params, max_vm_steps);
    let elapsed_us = t0.elapsed().as_micros() as u64;
    st.maybe_log_slow_query(0, shard_id, elapsed_us, "query");

    match res {
        Ok((columns, all_rows)) => {
            let total = all_rows.len();
            let start = offset.min(total);
            let end = start.saturating_add(page_limit).min(total);
            let has_more = end < total;
            let rows: Vec<SqlRow> = all_rows[start..end]
                .iter()
                .map(|r| SqlRow {
                    values: r.iter().map(turso_value_to_proto).collect(),
                })
                .collect();
            let next_cursor = if has_more {
                (end as u64).to_le_bytes().to_vec()
            } else {
                Vec::new()
            };
            RpcResponse::Query {
                columns,
                rows,
                next_cursor,
                has_more,
            }
        }
        Err(e) => rpc_err(
            ErrorCode::SqlError,
            e,
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        ),
    }
}

fn handle_tx_begin(
    lane: &LaneState,
    fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    ttl_ms: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if !shard.lock.try_acquire() {
        shard.lock.enqueue_waiter(fiber_id);
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} busy with another transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(e) = shard.sql_db.execute("BEGIN") {
        shard.lock.release();
        return rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let (tx_id, expires_at_ms) = st.tx_table.begin(shard_id, ttl_ms, now_ms());
    RpcResponse::TxBegin {
        tx_id,
        expires_at_ms,
    }
}

fn handle_tx_step(
    lane: &LaneState,
    shard_id: u64,
    tx_id: u64,
    sql: String,
    params: Vec<SqlValue>,
    savepoint_op: SavepointOp,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let now = now_ms();
    let (sp_sql, undo_push) = {
        let Some(tx) = st.tx_table.entries.get_mut(&tx_id) else {
            return rpc_err(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} not found or expired"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        };
        if tx.shard_id != shard_id || tx.expires_at_ms <= now {
            let expired_sid = tx.shard_id;
            st.tx_table.entries.remove(&tx_id);
            if let Some(shard) = st.open_shards.get_mut(expired_sid) {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
            }
            return rpc_err(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} expired"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }

        let sp_sql = match savepoint_op {
            SavepointOp::None => None,
            SavepointOp::Begin(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                let log_len = tx.redo_sql_log.len();
                tx.savepoints.push((name.clone(), log_len));
                Some(format!("SAVEPOINT {name}"))
            }
            SavepointOp::Release(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                if let Some(pos) = tx.savepoints.iter().rposition(|(n, _)| n == &name) {
                    tx.savepoints.truncate(pos);
                }
                Some(format!("RELEASE SAVEPOINT {name}"))
            }
            SavepointOp::RollbackTo(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                if let Some(pos) = tx.savepoints.iter().rposition(|(n, _)| n == &name) {
                    let log_len = tx.savepoints[pos].1;
                    tx.redo_sql_log.truncate(log_len);
                    tx.savepoints.truncate(pos + 1);
                }
                Some(format!("ROLLBACK TO SAVEPOINT {name}"))
            }
        };
        (sp_sql, tx_id)
    };

    let group_id = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.group_id)
        .unwrap_or(1);
    let max_vm_steps = st.max_vm_steps;
    let t0 = Instant::now();
    let shard = match st.ensure_shard_open(shard_id, group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(s) = sp_sql {
        if let Err(e) = shard.sql_db.execute(&s) {
            return rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }

    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return RpcResponse::TxStep {
            rows_affected: 0,
            columns: Vec::new(),
            rows: Vec::new(),
        };
    }

    let first_kw = trimmed.split_whitespace().next().unwrap_or("");
    if first_kw.eq_ignore_ascii_case("SELECT")
        || first_kw.eq_ignore_ascii_case("WITH")
        || first_kw.eq_ignore_ascii_case("PRAGMA")
    {
        let res = query_bound_with_columns(&shard.sql_db, trimmed, &params, max_vm_steps);
        let elapsed_us = t0.elapsed().as_micros() as u64;
        st.maybe_log_slow_query(0, shard_id, elapsed_us, "tx_step_query");
        match res {
            Ok((columns, raw_rows)) => {
                let rows = raw_rows
                    .iter()
                    .map(|r| SqlRow {
                        values: r.iter().map(turso_value_to_proto).collect(),
                    })
                    .collect();
                RpcResponse::TxStep {
                    rows_affected: 0,
                    columns,
                    rows,
                }
            }
            Err(e) => rpc_err(
                ErrorCode::SqlError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            ),
        }
    } else {
        let res = execute_bound(&shard.sql_db, trimmed, &params, max_vm_steps);
        let elapsed_us = t0.elapsed().as_micros() as u64;
        st.maybe_log_slow_query(0, shard_id, elapsed_us, "tx_step_exec");
        match res {
            Ok(()) => {
                if let Some(tx) = st.tx_table.entries.get_mut(&undo_push) {
                    tx.redo_sql_log.push(render_sql_with_params(trimmed, &params));
                }
                RpcResponse::TxStep {
                    rows_affected: 1,
                    columns: Vec::new(),
                    rows: Vec::new(),
                }
            }
            Err(e) => rpc_err(
                ErrorCode::SqlError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            ),
        }
    }
}

fn handle_tx_commit(lane: &LaneState, shard_id: u64, tx_id: u64, request_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    if let Some(shard) = st.open_shards.get_mut(shard_id) {
        if let Some(cached) = shard.dedupe.get(request_id) {
            return cached;
        }
    }
    let Some(tx) = st.tx_table.entries.remove(&tx_id) else {
        return rpc_err(
            ErrorCode::TxExpired,
            format!("transaction {tx_id} not found or expired"),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    };
    if tx.shard_id != shard_id || tx.expires_at_ms <= now_ms() {
        if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
            let _ = shard.sql_db.execute("ROLLBACK");
            shard.lock.release();
        }
        return rpc_err(
            ErrorCode::TxExpired,
            format!("transaction {tx_id} expired"),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let seq = st.committed_seq.max(
        st.open_shards
            .shards
            .get(&shard_id)
            .map(|s| s.next_lsn)
            .unwrap_or(1),
    );
    let group_id = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.group_id)
        .unwrap_or(1);
    if let Err(e) = st.ensure_shard_open(shard_id, group_id) {
        return rpc_err(
            ErrorCode::IoError,
            e,
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let rows_affected = tx.redo_sql_log.len() as u64;
    let has_outbox = tx
        .redo_sql_log
        .iter()
        .any(|s| s.to_ascii_lowercase().contains("morze_ref_outbox"));
    let val = tx.redo_sql_log.join("; ").into_bytes();
    let key = format!("wal:{shard_id}:{seq}").into_bytes();
    let wal_cid = match st.persist_wal_frame(
        shard_id,
        request_id,
        seq,
        rows_affected,
        RESP_TX_COMMIT,
        has_outbox,
        key,
        val,
    ) {
        Ok(cid) => cid,
        Err(e) => {
            if let Some(shard) = st.open_shards.get_mut(shard_id) {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
            }
            return rpc_err(
                ErrorCode::IoError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };
    let shard = st.open_shards.get_mut(shard_id).expect("shard open");
    let res = shard.sql_db.execute("COMMIT");
    shard.lock.release();
    match res {
        Ok(()) => {
            let added_sql_bytes: u64 = tx.redo_sql_log.iter().map(|s| s.len() as u64).sum();
            shard.sql_replay.extend(tx.redo_sql_log);
            shard.approx_bytes = shard.approx_bytes.saturating_add(added_sql_bytes);
            shard.next_lsn = shard.next_lsn.max(seq.saturating_add(1));
            shard.push_wal_frame_chunk_id(wal_cid);
            shard.dirty = true;
            let resp = RpcResponse::TxCommit { committed_seq: seq };
            shard.dedupe.insert(request_id, resp.clone());
            st.committed_seq = seq.saturating_add(1);
            resp
        }
        Err(e) => {
            let _ = shard.sql_db.execute("ROLLBACK");
            rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    }
}

fn handle_tx_rollback(lane: &LaneState, shard_id: u64, tx_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Some(tx) = st.tx_table.entries.get(&tx_id) {
        if tx.shard_id != shard_id {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {}, not {shard_id}",
                    tx.shard_id
                ),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let Some(tx) = st.tx_table.entries.remove(&tx_id) else {
        return RpcResponse::TxRollback;
    };
    if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
        let _ = shard.sql_db.execute("ROLLBACK");
        shard.lock.release();
    }
    RpcResponse::TxRollback
}

fn handle_ddl(lane: &LaneState, group_name: String, ddl_sql: String, request_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let strategy = match parse_statements(&ddl_sql) {
        Ok(stmts) => stmts
            .iter()
            .find_map(|s| match s {
                MorzeStmt::CreateTableGroup(g) => Some(format!("{:?}", g.strategy)),
                _ => None,
            })
            .unwrap_or_else(|| "Hash".to_string()),
        Err(_) => "Hash".to_string(),
    };
    let group_rec = st
        .shard_zero
        .register_table_group(&group_name, &strategy, &ddl_sql);

    let target_shard_id = 1u64;
    let shard_rec = st.shard_zero.ensure_shard(
        target_shard_id,
        group_rec.group_id,
        st.node_id,
        &st.owner_addr,
        st.lease_status.epoch(),
    );
    st.shard_zero
        .set_owner_lane(target_shard_id, st.owner_lane_for(target_shard_id));
    let max_vm_steps = st.max_vm_steps;
    let shard = match st.ensure_shard_open(shard_rec.shard_id, group_rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if let Err(e) = exec_sql_on_shard_bound(shard, &ddl_sql, &[], true, max_vm_steps) {
        return rpc_err(
            ErrorCode::SqlError,
            e,
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    shard.dirty = true;
    let resp = RpcResponse::Ddl {
        schema_version: group_rec.schema_version,
    };
    shard.dedupe.insert(request_id, resp.clone());
    if st.open_shards.contains(0) {
        let _ = st.sync_sys_table_groups_on_shard0();
    }
    resp
}

fn handle_split(
    lane: &LaneState,
    shard_id: u64,
    split_key: Vec<u8>,
    request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_SPLITS);
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let parent_rec = match st.check_shard_epoch(shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let parent_group_name = st
        .shard_zero
        .table_groups()
        .into_iter()
        .find(|g| g.group_id == parent_rec.group_id)
        .map(|g| g.group_name);
    let (left_kv, right_kv, ddl_log, sql_replay, shared_ssts) = {
        let parent = match st.ensure_shard_open(shard_id, parent_rec.group_id) {
            Ok(s) => s,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    parent_rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                )
            }
        };
        if let Some(cached) = parent.dedupe.get(request_id) {
            return cached;
        }
        if parent.lock.locked {
            return rpc_err(
                ErrorCode::ShardSplitting,
                format!("cannot split shard {shard_id}: locked by active transaction"),
                parent_rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        // Validate split key against table group metadata when a matching group exists in catalog.
        let split_err = parent_group_name
            .as_deref()
            .and_then(|name| parent.catalog.get_group(name))
            .and_then(|group_meta| {
                let tables: Vec<_> = group_meta.tables.values().cloned().collect();
                validate_split_key_for_group(group_meta, &tables, &split_key)
                    .err()
                    .map(|e| e.to_string())
            });
        if let Some(msg) = split_err {
            return rpc_err(
                ErrorCode::InvalidArgument,
                msg,
                parent_rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        let mut left_kv = BTreeMap::new();
        let mut right_kv = BTreeMap::new();
        for ((cf, k), v) in &parent.kv_live {
            if k.as_slice() < split_key.as_slice() {
                left_kv.insert((*cf, k.clone()), v.clone());
            } else {
                right_kv.insert((*cf, k.clone()), v.clone());
            }
        }
        let mut shared_set = BTreeSet::new();
        if let Ok(split_res) = parent.lsm.manifest().split_manifest(&split_key) {
            for meta in split_res
                .left
                .iter_all_ssts()
                .chain(split_res.right.iter_all_ssts())
            {
                if meta.shared {
                    shared_set.insert(meta.chunk_id_128());
                }
            }
        } else {
            for meta in parent.lsm.manifest().iter_all_ssts() {
                if meta.shared {
                    shared_set.insert(meta.chunk_id_128());
                }
            }
        }
        let shared_ssts: Vec<u128> = shared_set.into_iter().collect();
        (
            left_kv,
            right_kv,
            parent.ddl_log.clone(),
            parent.sql_replay.clone(),
            shared_ssts,
        )
    };

    let left_id = st.shard_zero.alloc_shard_id();
    let right_id = st.shard_zero.alloc_shard_id();
    let child_lsm_cfg = st.lsm_config();
    let dedupe_cap = st.dedupe_ring_cap;

    let materialize_child = |child_id: u64,
                             kv: BTreeMap<(u32, Vec<u8>), Vec<u8>>,
                             ddl: &[String],
                             replay: &[String]|
     -> Result<(u128, u64), String> {
        let mut child =
            ShardState::open_new(child_id, parent_rec.group_id, child_lsm_cfg.clone(), dedupe_cap)?;
        for s in ddl {
            child.sql_db.execute(s).map_err(|e| e.to_string())?;
        }
        for s in replay {
            child.sql_db.execute(s).map_err(|e| e.to_string())?;
        }
        child.ddl_log = ddl.to_vec();
        child.sql_replay = replay.to_vec();
        for ((cf, k), v) in kv {
            child.record_kv_put(cf, k, v);
        }
        child.recompute_approx_bytes();
        let bytes = serde_json::to_vec(&child.to_snapshot())
            .map_err(|e| format!("encode child shard {child_id}: {e}"))?;
        let cid = LaneInner::shard_chunk_id(child_id);
        std::fs::create_dir_all(&st.data_dir)
            .map_err(|e| format!("create data_dir for child shard {child_id}: {e}"))?;
        std::fs::write(st.shard_file_path(child_id), &bytes)
            .map_err(|e| format!("write child shard {child_id}: {e}"))?;
        st.cluster_store.put_chunk(cid, bytes)?;
        Ok((cid, child.approx_bytes))
    };

    let (left_cid, left_size) = match materialize_child(left_id, left_kv, &ddl_log, &sql_replay) {
        Ok(v) => v,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                parent_rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let (right_cid, right_size) =
        match materialize_child(right_id, right_kv, &ddl_log, &sql_replay) {
            Ok(v) => v,
            Err(e) => {
                let _ = st.cluster_store.delete_chunk(left_cid);
                let _ = std::fs::remove_file(st.shard_file_path(left_id));
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    parent_rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };

    let left_rec = ShardRecord {
        shard_id: left_id,
        group_id: parent_rec.group_id,
        low_key: parent_rec.low_key.clone(),
        high_key: split_key.clone(),
        owner_node_id: st.node_id,
        owner_addr: st.owner_addr.clone(),
        owner_lane: st.owner_lane_for(left_id),
        host_lease_epoch: st.lease_status.epoch(),
        log_manifest_chunk_id: 0,
        manifest_chunk_id: left_cid,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: left_size,
        state: "active".to_string(),
    };
    let right_rec = ShardRecord {
        shard_id: right_id,
        group_id: parent_rec.group_id,
        low_key: split_key.clone(),
        high_key: parent_rec.high_key.clone(),
        owner_node_id: st.node_id,
        owner_addr: st.owner_addr.clone(),
        owner_lane: st.owner_lane_for(right_id),
        host_lease_epoch: st.lease_status.epoch(),
        log_manifest_chunk_id: 0,
        manifest_chunk_id: right_cid,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: right_size,
        state: "active".to_string(),
    };

    let new_route_epoch = match st.shard_zero.apply_split(
        shard_id,
        &split_key,
        left_rec,
        right_rec,
        &shared_ssts,
    ) {
        Ok(ep) => ep,
        Err(e) => {
            let _ = st.cluster_store.delete_chunk(left_cid);
            let _ = st.cluster_store.delete_chunk(right_cid);
            let _ = std::fs::remove_file(st.shard_file_path(left_id));
            let _ = std::fs::remove_file(st.shard_file_path(right_id));
            return rpc_err(
                ErrorCode::InvalidArgument,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };

    let cache_gen = st.shard_zero.route_gen();
    st.shard_route_cache.remove(&shard_id);
    if let Some(lr) = st.shard_zero.get_shard(left_id) {
        st.shard_route_cache.insert(left_id, (cache_gen, lr));
    }
    if let Some(rr) = st.shard_zero.get_shard(right_id) {
        st.shard_route_cache.insert(right_id, (cache_gen, rr));
    }

    st.logger.info(
        st.cached_ts_us,
        TAG_SPLIT,
        request_id,
        shard_id,
        new_route_epoch as i64,
        0,
        "shard split committed",
    );

    let resp = RpcResponse::Split {
        left_shard_id: left_id,
        right_shard_id: right_id,
        route_epoch: new_route_epoch,
    };
    if let Some(p) = st.open_shards.get_mut(shard_id) {
        p.dedupe.insert(request_id, resp.clone());
    }
    resp
}

fn handle_compact(
    lane: &LaneState,
    shard_id: u64,
    cf_id: Option<u32>,
    force_rewrite_clamped: bool,
    major: bool,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_COMPACTIONS);
    let rec = st.shard_zero.ensure_shard(
        shard_id,
        1,
        st.node_id,
        &st.owner_addr,
        st.lease_status.epoch(),
    );
    st.shard_zero
        .set_owner_lane(shard_id, st.owner_lane_for(shard_id));
    let manifest_gen_before = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.manifest_gen)
        .unwrap_or(0);
    let mut next_chunk_id = st.next_sst_chunk_id;
    let store = Arc::clone(&st.cluster_store);
    let shard_zero = st.shard_zero.clone();
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let cf = cf_id.unwrap_or(0);
    let mut files_compacted = 0u64;
    let mut bytes_rewritten = 0u64;
    let flushed_meta = match flush_memtable_to_store(
        &mut shard.lsm,
        cf,
        shard.next_lsn,
        store.as_ref(),
        &mut next_chunk_id,
    ) {
        Ok(m) => m,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(ref meta) = flushed_meta {
        files_compacted = files_compacted.saturating_add(1);
        bytes_rewritten = bytes_rewritten.saturating_add(meta.size_bytes);
    }

    // Abort compaction if another writer bumped manifest_gen underneath us.
    let manifest_gen_now = shard_zero
        .get_shard(shard_id)
        .map(|r| r.manifest_gen)
        .unwrap_or(0);
    if manifest_gen_now != manifest_gen_before {
        // Note: `flush_memtable_to_store` already committed `flushed_meta` into
        // `shard.lsm`'s live L0 manifest, so keep the chunk intact rather than
        // deleting a referenced SST.
        st.next_sst_chunk_id = next_chunk_id;
        st.logger.warn(
            st.cached_ts_us,
            TAG_COMPACT,
            0,
            shard_id,
            manifest_gen_now as i64,
            0,
            "compaction aborted: manifest_gen changed",
        );
        return RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        };
    }

    let report = if major {
        run_major_compaction_cf(
            &mut shard.lsm,
            cf,
            store.as_ref(),
            &shard_zero,
            &mut next_chunk_id,
        )
    } else {
        run_compaction_cf(
            &mut shard.lsm,
            cf,
            store.as_ref(),
            &shard_zero,
            &mut next_chunk_id,
            force_rewrite_clamped,
        )
    };
    let report = match report {
        Ok(r) => r,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    files_compacted = files_compacted.saturating_add(report.files_compacted);
    bytes_rewritten = bytes_rewritten.saturating_add(report.bytes_rewritten);
    st.next_sst_chunk_id = next_chunk_id;
    let _ = st.bg_tx.push(BgJob::Compact {
        shard_id,
        cf_id,
        force_rewrite_clamped,
    });
    st.logger.info(
        st.cached_ts_us,
        TAG_COMPACT,
        0,
        shard_id,
        files_compacted as i64,
        0,
        if major {
            "major compaction finished"
        } else {
            "compaction finished"
        },
    );
    let _ = st.flush_shard(shard_id);
    RpcResponse::Compact {
        files_compacted,
        bytes_rewritten,
    }
}

fn handle_scan_range(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    cf_id: u32,
    low_key: Vec<u8>,
    high_key: Vec<u8>,
    limit: u32,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let chunk_store = ClusterChunkStore {
        store: Arc::clone(&st.cluster_store),
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let cap = if limit == 0 {
        MAX_ROWS_PER_PAGE
    } else {
        (limit as usize).min(MAX_ROWS_PER_PAGE)
    };
    let mut pairs = Vec::new();
    let mut has_more = false;
    let mut probe = low_key;
    loop {
        let next = drive_cursor_op(&mut shard.lsm, cf_id, &chunk_store, |c| {
            c.seek_ge(&probe)
        });
        let (k, v) = match next {
            Ok(Some(kv)) => kv,
            Ok(None) => break,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        if !high_key.is_empty() && k.as_slice() >= high_key.as_slice() {
            break;
        }
        if pairs.len() >= cap {
            has_more = true;
            break;
        }
        probe = k.clone();
        probe.push(0);
        pairs.push(KvPair { key: k, val: v });
    }
    RpcResponse::ScanRange { pairs, has_more }
}

fn handle_skip_scan(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    cf_id: u32,
    prefix_len: u32,
    start_key: Vec<u8>,
    limit: u32,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if prefix_len == 0 {
        return rpc_err(
            ErrorCode::InvalidArgument,
            "prefix_len must be > 0",
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let chunk_store = ClusterChunkStore {
        store: Arc::clone(&st.cluster_store),
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let cap = if limit == 0 {
        morzedb_proto::MAX_PREFIXES_PER_SKIP_SCAN
    } else {
        (limit as usize).min(morzedb_proto::MAX_PREFIXES_PER_SKIP_SCAN)
    };
    let plen = prefix_len as usize;
    let mut prefixes = Vec::new();
    let mut has_more = false;
    let mut probe = start_key;
    loop {
        let next = drive_cursor_op(&mut shard.lsm, cf_id, &chunk_store, |c| {
            c.seek_ge(&probe)
        });
        let (k, _) = match next {
            Ok(Some(kv)) => kv,
            Ok(None) => break,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        if k.len() < plen {
            let mut next_probe = k;
            next_probe.push(0);
            probe = next_probe;
            continue;
        }
        let prefix = k[..plen].to_vec();
        if prefixes.len() >= cap {
            has_more = true;
            break;
        }
        prefixes.push(prefix.clone());
        match morze_next_prefix(&prefix) {
            Some(next_p) => probe = next_p,
            None => break,
        }
    }
    RpcResponse::SkipScanPrefixes { prefixes, has_more }
}

fn handle_outbox_apply(
    lane: &LaneState,
    target_shard_id: u64,
    source_shard_id: u64,
    entries: Vec<OutboxEntry>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(target_shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    for pair in entries.windows(2) {
        if pair[1].outbox_seq < pair[0].outbox_seq {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "outbox entries out of order: {} before {}",
                    pair[0].outbox_seq, pair[1].outbox_seq
                ),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let shard = match st.ensure_shard_open(target_shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let mut watermark = shard
        .outbox_watermarks
        .get(&source_shard_id)
        .copied()
        .unwrap_or(0);
    let mut applied_count = 0u64;
    for entry in entries {
        if entry.outbox_seq <= watermark {
            continue;
        }
        let key = entry.target_hash.clone();
        let existing = shard
            .kv_live
            .get(&(0, key.clone()))
            .filter(|v| v.len() >= 8)
            .map(|v| i64::from_le_bytes(v[..8].try_into().unwrap()))
            .unwrap_or(0);
        let updated = existing.saturating_add(entry.delta);
        if updated < 0 {
            // Defer negative delta when it would drive the target refcount below
            // zero. Do not apply it or advance the watermark past the last
            // contiguous applied sequence so the source retries once the causal
            // +1 arrives.
            break;
        }
        let val = updated.to_le_bytes().to_vec();
        shard.record_kv_put(0, key, val);
        shard.outbox_applied.push(OutboxEntrySer {
            source_shard_id,
            outbox_seq: entry.outbox_seq,
            op_kind: entry.op_kind,
            target_hash: entry.target_hash,
            delta: entry.delta,
        });
        if shard.outbox_applied.len() > MAX_OUTBOX_APPLIED {
            let excess = shard.outbox_applied.len() - MAX_OUTBOX_APPLIED;
            shard.outbox_applied.drain(..excess);
        }
        watermark = entry.outbox_seq;
        applied_count = applied_count.saturating_add(1);
    }
    shard.outbox_watermarks.insert(source_shard_id, watermark);
    shard.dirty = true;
    let _ = st.bg_tx.push(BgJob::DrainOutbox {
        source_shard_id,
        target_shard_id,
    });
    st.logger.debug(
        st.cached_ts_us,
        TAG_OUTBOX,
        0,
        target_shard_id,
        applied_count as i64,
        0,
        "outbox batch applied",
    );
    RpcResponse::OutboxApply {
        applied_count,
        last_seq: watermark,
    }
}

fn handle_query_outbox(lane: &LaneState, shard_id: u64, limit: u32) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, 0, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let (pending_count, max_outbox_seq) = match shard
        .sql_db
        .query_rows("SELECT COUNT(*), COALESCE(MAX(outbox_seq), 0) FROM morze_ref_outbox")
    {
        Ok(rows) if !rows.is_empty() && rows[0].len() >= 2 => {
            let cnt = match &rows[0][0] {
                Value::Numeric(turso_core::Numeric::Integer(i)) => (*i).max(0) as u64,
                _ => 0,
            };
            let max_seq = match &rows[0][1] {
                Value::Numeric(turso_core::Numeric::Integer(i)) => (*i).max(0) as u64,
                _ => 0,
            };
            (cnt, max_seq)
        }
        _ => (0, 0),
    };
    let cap = if limit == 0 {
        MAX_WATERMARKS
    } else {
        (limit as usize).min(MAX_WATERMARKS)
    };
    let watermarks: Vec<OutboxWatermark> = shard
        .outbox_watermarks
        .iter()
        .take(cap)
        .map(|(&source_shard_id, &applied_seq)| OutboxWatermark {
            source_shard_id,
            applied_seq,
        })
        .collect();
    RpcResponse::QueryOutbox {
        pending_count,
        max_outbox_seq,
        watermarks,
    }
}

fn handle_temp_pin(
    lane: &LaneState,
    target_hash: Vec<u8>,
    ttl_ms: u64,
    _request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let now = now_ms();
    let effective_ttl = if ttl_ms == 0 {
        DEFAULT_TEMP_PIN_TTL_MS
    } else {
        ttl_ms
    }
    .min(MAX_TEMP_PIN_TTL_MS);
    let expires_at_ms = now.saturating_add(effective_ttl);
    // Lock-free handoff to background worker which exclusively owns TempPinTable.
    // Wait for the background worker to record and persist the pin before ACKing.
    let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
    if st
        .bg_tx
        .push(BgJob::TempPin {
            target_hash,
            ttl_ms: effective_ttl,
            expires_at_ms,
            reply: Some(reply_tx),
        })
        .is_err()
    {
        return rpc_err(
            ErrorCode::Overloaded,
            "background temp-pin ring full",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let timeout = Duration::from_millis(st.reply_timeout_ms.max(100));
    match reply_rx.recv_timeout(timeout) {
        Ok(Ok(confirmed_expires_at_ms)) => RpcResponse::TempPin {
            expires_at_ms: confirmed_expires_at_ms,
        },
        Ok(Err(e)) => {
            let code = if e.starts_with("overloaded:") {
                ErrorCode::Overloaded
            } else {
                ErrorCode::IoError
            };
            rpc_err(
                code,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => rpc_err(
            ErrorCode::IoError,
            "background temp-pin persistence timed out",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        ),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => rpc_err(
            ErrorCode::IoError,
            "background worker disconnected before temp-pin ack",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        ),
    }
}

fn handle_sync_routes(lane: &LaneState, since_route_epoch: u64, limit: u32) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let (routes, latest_route_epoch, has_more) = st.shard_zero.sync_routes(since_route_epoch, limit);
    let table_groups = st.shard_zero.table_groups_info();
    RpcResponse::SyncRoutes {
        routes,
        latest_route_epoch,
        has_more,
        table_groups,
    }
}

fn handle_health(lane: &LaneState) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let shard_count = st.shard_zero.all_shard_ids().len() as u32;
    let uptime_ms = st.started_at.elapsed().as_millis() as u64;
    let status = if st.lease_status.is_valid() {
        "ok".to_string()
    } else {
        "lease_lost".to_string()
    };
    RpcResponse::Health {
        node_id: st.node_id,
        shard_count,
        uptime_ms,
        status,
    }
}

fn proto_value_to_turso(v: &SqlValue) -> Value {
    match v {
        SqlValue::Null => Value::Null,
        SqlValue::Int(i) => Value::from_i64(*i),
        SqlValue::Real(f) => {
            if f.is_finite() {
                Value::from_f64(*f)
            } else {
                Value::Null
            }
        }
        SqlValue::Text(s) => Value::from_text(s.clone()),
        SqlValue::Blob(b) => Value::Blob(b.clone()),
    }
}

fn execute_bound(
    db: &MorzeDbLocal,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if params.is_empty() {
        return db.execute(sql).map_err(|e| e.to_string());
    }
    let mut stmt = db.conn.prepare(sql).map_err(|e| e.to_string())?;
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        stmt.bind_at(idx, proto_value_to_turso(p))
            .map_err(|e| e.to_string())?;
    }
    stmt.run_ignore_rows().map_err(|e| e.to_string())
}

fn query_bound_with_columns(
    db: &MorzeDbLocal,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(Vec<String>, Vec<Vec<Value>>), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if params.is_empty() {
        return db.query_rows_with_columns(sql).map_err(|e| e.to_string());
    }
    let mut stmt = db.conn.prepare(sql).map_err(|e| e.to_string())?;
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        stmt.bind_at(idx, proto_value_to_turso(p))
            .map_err(|e| e.to_string())?;
    }
    let cols: Vec<String> = (0..stmt.num_columns())
        .map(|i| stmt.get_column_name(i).into_owned())
        .collect();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    })
    .map_err(|e| e.to_string())?;
    Ok((cols, rows))
}

fn exec_sql_on_shard_bound(
    shard: &mut ShardState,
    sql: &str,
    params: &[SqlValue],
    is_ddl: bool,
    max_vm_steps: Option<u64>,
) -> Result<(u64, i64), String> {
    // When parameters are supplied, execute directly with native binding.
    if !params.is_empty() {
        execute_bound(&shard.sql_db, sql, params, max_vm_steps)?;
        let replay = render_sql_with_params(sql, params);
        shard.approx_bytes = shard.approx_bytes.saturating_add(replay.len() as u64);
        if is_ddl {
            shard.ddl_log.push(replay);
            return Ok((0, 0));
        }
        shard.sql_replay.push(replay);
        return Ok((1, 0));
    }

    let parsed = parse_statements(sql);
    match parsed {
        Ok(stmts) => {
            let mut rows_affected = 0u64;
            for stmt in stmts {
                match stmt {
                    MorzeStmt::CreateTableGroup(g) => {
                        let _ = shard.catalog.create_table_group(&g.name, g.strategy);
                        shard.ddl_log.push(sql.to_string());
                    }
                    MorzeStmt::CreateTable(ct) => {
                        let _ = shard.catalog.create_table(&ct);
                        execute_bound(&shard.sql_db, &ct.normalized_sqlite_ddl, &[], max_vm_steps)?;
                        shard.ddl_log.push(ct.normalized_sqlite_ddl);
                    }
                    MorzeStmt::DropTable(dt) => {
                        let qname = quote_ident(&dt.name);
                        let drop_sql = if dt.if_exists {
                            format!("DROP TABLE IF EXISTS {qname}")
                        } else {
                            format!("DROP TABLE {qname}")
                        };
                        execute_bound(&shard.sql_db, &drop_sql, &[], max_vm_steps)?;
                        shard.ddl_log.push(drop_sql);
                    }
                    MorzeStmt::TruncateTable(tt) => {
                        let del = format!("DELETE FROM {}", quote_ident(&tt.name));
                        execute_bound(&shard.sql_db, &del, &[], max_vm_steps)?;
                        shard.approx_bytes = shard.approx_bytes.saturating_add(del.len() as u64);
                        shard.sql_replay.push(del);
                    }
                    MorzeStmt::SplitAt(_) | MorzeStmt::CompactShard(_) => {}
                    MorzeStmt::Sql(s) => {
                        execute_bound(&shard.sql_db, &s, &[], max_vm_steps)?;
                        shard.approx_bytes = shard.approx_bytes.saturating_add(s.len() as u64);
                        if is_ddl {
                            shard.ddl_log.push(s);
                        } else {
                            shard.sql_replay.push(s);
                            rows_affected = rows_affected.saturating_add(1);
                        }
                    }
                }
            }
            Ok((rows_affected, 0))
        }
        Err(_) => {
            execute_bound(&shard.sql_db, sql, &[], max_vm_steps)?;
            shard.approx_bytes = shard.approx_bytes.saturating_add(sql.len() as u64);
            if is_ddl {
                shard.ddl_log.push(sql.to_string());
                Ok((0, 0))
            } else {
                shard.sql_replay.push(sql.to_string());
                Ok((1, 0))
            }
        }
    }
}

fn decode_cursor_offset(cursor: &[u8]) -> usize {
    if cursor.len() >= 8 {
        u64::from_le_bytes(cursor[..8].try_into().unwrap()) as usize
    } else {
        0
    }
}

fn turso_value_to_proto(v: &Value) -> SqlValue {
    match v {
        Value::Null => SqlValue::Null,
        Value::Numeric(n) => match n {
            turso_core::Numeric::Integer(i) => SqlValue::Int(*i),
            turso_core::Numeric::Float(f) => SqlValue::Real(f64::from(*f)),
        },
        Value::Text(t) => SqlValue::Text(t.as_str().to_string()),
        Value::Blob(b) => SqlValue::Blob(b.to_vec()),
    }
}

/// Checked manifest chunk ID encoder rejecting silent bit-mask truncation.
pub fn checked_shard_manifest_chunk_id(
    shard_id: u64,
    node_id: u64,
    manifest_gen: u64,
) -> Result<u128, String> {
    if shard_id > u32::MAX as u64 {
        return Err(format!("shard_id {shard_id} exceeds u32::MAX"));
    }
    if node_id > u32::MAX as u64 {
        return Err(format!("node_id {node_id} exceeds u32::MAX"));
    }
    if manifest_gen >= (1u64 << 56) {
        return Err(format!("manifest_gen {manifest_gen} exceeds 56-bit range"));
    }
    if manifest_gen == 0 {
        Ok(0x1000_0000_0000_0000_0000_0000_0000_0000u128 | (shard_id as u128))
    } else {
        Ok(0x1100_0000_0000_0000_0000_0000_0000_0000u128
            | ((shard_id as u128) << 88)
            | ((node_id as u128) << 56)
            | (manifest_gen as u128))
    }
}

/// Checked WAL frame chunk ID encoder rejecting silent bit-mask truncation.
pub fn checked_shard_wal_frame_chunk_id(
    shard_id: u64,
    node_id: u64,
    tx_seq: u64,
) -> Result<u128, String> {
    if shard_id > u32::MAX as u64 {
        return Err(format!("shard_id {shard_id} exceeds u32::MAX"));
    }
    if node_id > u32::MAX as u64 {
        return Err(format!("node_id {node_id} exceeds u32::MAX"));
    }
    if tx_seq >= (1u64 << 56) {
        return Err(format!("tx_seq {tx_seq} exceeds 56-bit range"));
    }
    Ok(0x3000_0000_0000_0000_0000_0000_0000_0000u128
        | ((shard_id as u128) << 88)
        | ((node_id as u128) << 56)
        | (tx_seq as u128))
}

/// Validate a SQLite savepoint identifier (`[A-Za-z_][A-Za-z0-9_]*`, max 64 chars).
pub fn validate_savepoint_name(name: &str) -> Result<&str, String> {
    if name.is_empty() || name.len() > 64 {
        return Err(format!("invalid savepoint name length: {}", name.len()));
    }
    let mut bytes = name.bytes();
    let first = bytes.next().unwrap();
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(format!("invalid savepoint name: '{name}'"));
    }
    if !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(format!("invalid savepoint name: '{name}'"));
    }
    Ok(name)
}

/// Safely double-quote a SQL identifier, escaping embedded double quotes.
pub fn quote_ident(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for ch in name.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/// Render bound SQL parameters into a SQLite statement string (used for replay logs & tests).
///
/// Live SQL execution uses native `turso_core` parameter binding (`stmt.bind_at`).
pub fn render_sql_with_params(sql: &str, params: &[SqlValue]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + params.len() * 8);
    let mut p_idx = 0usize;
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            out.push(ch);
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '\'' {
                    if chars.peek() == Some(&'\'') {
                        out.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if ch == '"' {
            out.push(ch);
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        out.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if ch == '-' && chars.peek() == Some(&'-') {
            out.push(ch);
            out.push(chars.next().unwrap());
            for c in chars.by_ref() {
                out.push(c);
                if c == '\n' {
                    break;
                }
            }
            continue;
        }
        if ch == '/' && chars.peek() == Some(&'*') {
            out.push(ch);
            out.push(chars.next().unwrap());
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '*' && chars.peek() == Some(&'/') {
                    out.push(chars.next().unwrap());
                    break;
                }
            }
            continue;
        }
        if ch == '?' {
            let mut digits = String::new();
            while let Some(&next) = chars.peek() {
                if next.is_ascii_digit() {
                    digits.push(chars.next().unwrap());
                } else {
                    break;
                }
            }
            if !digits.is_empty() {
                if let Ok(one_based) = digits.parse::<usize>() {
                    if one_based >= 1 && one_based - 1 < params.len() {
                        let idx = one_based - 1;
                        append_sql_literal(&mut out, &params[idx]);
                        if p_idx <= idx {
                            p_idx = idx + 1;
                        }
                        continue;
                    }
                }
                out.push('?');
                out.push_str(&digits);
            } else if p_idx < params.len() {
                append_sql_literal(&mut out, &params[p_idx]);
                p_idx += 1;
            } else {
                out.push('?');
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn append_sql_literal(out: &mut String, val: &SqlValue) {
    match val {
        SqlValue::Null => out.push_str("NULL"),
        SqlValue::Int(i) => out.push_str(&i.to_string()),
        SqlValue::Real(f) => {
            if f.is_finite() {
                out.push_str(&f.to_string());
            } else {
                out.push_str("NULL");
            }
        }
        SqlValue::Text(s) => {
            out.push('\'');
            for ch in s.chars() {
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
            out.push('\'');
        }
        SqlValue::Blob(b) => {
            out.push_str("X'");
            for byte in b {
                use std::fmt::Write;
                let _ = write!(out, "{byte:02X}");
            }
            out.push('\'');
        }
    }
}
