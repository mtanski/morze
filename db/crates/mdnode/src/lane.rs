//! Shared-nothing lane reactor executing `morzedb` RPCs on pooled `reactor::Fiber`s.
//!
//! Each lane thread owns its assigned shards (`shard_id % lanes == lane_idx`)
//! through [`LaneState`] (`UnsafeCell` + `unsafe impl Sync`) with zero
//! `Mutex`/`RwLock` on hot paths. Background compaction, split, outbox, GC,
//! and temp-pin jobs are sent to the worker thread over a lock-free `rtrb`
//! SPSC ring.

use std::cell::UnsafeCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::num::NonZero;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::{Duration, Instant};

static SST_SALT_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_sst_chunk_base(node_id: u64, lane_idx: usize) -> u128 {
    let seq = SST_SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or_else(|_| now_ms().saturating_mul(1_000_000));
    // Dedicated non-overlapping bitfields in upper 64 bits (below type nibble 0x2):
    // bits 123..112: node_id (12 bits)
    // bits 111..104: lane_idx (8 bits)
    // bits 103..64:  mixed nanos ^ pid ^ seq (40 bits)
    let mixed = (nanos.wrapping_mul(0xbf58_476d_1ce4_e5b9)
        ^ pid.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ seq.wrapping_mul(0x94d0_49bb_1331_11eb))
        & 0x0000_00FF_FFFF_FFFF;
    let node_bits = ((node_id & 0x0FFF) as u128) << 112;
    let lane_bits = ((lane_idx as u64 & 0xFF) as u128) << 104;
    0x2000_0000_0000_0000_0000_0000_0000_0000u128 | node_bits | lane_bits | ((mixed as u128) << 64) | 1
}

/// Zero-allocation ASCII case-insensitive substring check.
fn contains_ascii_ci(haystack: &str, needle: &[u8]) -> bool {
    let h = haystack.as_bytes();
    if needle.is_empty() {
        return true;
    }
    if h.len() < needle.len() {
        return false;
    }
    h.windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle))
}

/// Returns true if `sql` contains a top-level SQLite transaction-control
/// statement (`BEGIN`, `COMMIT`, `ROLLBACK`, `END`), skipping leading
/// whitespace and SQL comments (`-- ...` and `/* ... */`).
fn has_top_level_tx_control(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut at_stmt_start = true;
    while i < bytes.len() {
        if at_stmt_start {
            // Skip whitespace and comments.
            while i < bytes.len() {
                let b = bytes[i];
                if b.is_ascii_whitespace() || b == b';' {
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        i += 1;
                    }
                    i = (i + 2).min(bytes.len());
                } else {
                    break;
                }
            }
            if i >= bytes.len() {
                break;
            }
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if i > start {
                let kw = &bytes[start..i];
                if kw.eq_ignore_ascii_case(b"BEGIN")
                    || kw.eq_ignore_ascii_case(b"COMMIT")
                    || kw.eq_ignore_ascii_case(b"END")
                {
                    return true;
                }
                if kw.eq_ignore_ascii_case(b"ROLLBACK") {
                    // Allow `ROLLBACK TO [SAVEPOINT] name` inside statements only?
                    // Reject all top-level ROLLBACK in Exec/Ddl.
                    return true;
                }
            }
            at_stmt_start = false;
            continue;
        }
        match bytes[i] {
            b'\'' | b'"' => {
                let q = bytes[i];
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == q {
                        if bytes.get(i + 1) == Some(&q) {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b';' => {
                i += 1;
                at_stmt_start = true;
            }
            _ => {
                i += 1;
            }
        }
    }
    false
}

use morze_auth::{
    Action, AllowAllAuth, AuthError, Authenticator, Authorizer, LaneAuthCache, Resource,
};
use morze_log::{
    decode_manifest as decode_log_manifest, decode_stream as decode_log_stream,
    derive_chunk_id as derive_log_chunk_id, encode_into as encode_log_into,
    encode_manifest as encode_log_manifest, LogManifest, SegmentMeta, DEFAULT_MAX_SEGMENT_BYTES,
};
use morze_logging::{
    LaneLogger, TAG_AUTH, TAG_COMPACT, TAG_LEASE, TAG_OUTBOX, TAG_SEAL, TAG_SLOW_QUERY, TAG_SPLIT,
};
use morze_lsm::{LaneBlockCache, LsmConfig, LsmGet, LsmManifest, SstMeta};
use morze_metrics::{LaneMetricsWriter, MetricDef};
use morzedb_proto::{
    BatchStmt, BatchStmtResult, ErrorCode, KvPair, OutboxEntry, OutboxWatermark, RpcErrorPayload,
    RpcRequest, RpcResponse, SavepointOp, SqlRow, SqlValue, MAX_AUTH_TOKEN_BYTES, MAX_BATCH_STMTS,
    MAX_ROWS_PER_PAGE, MAX_WATERMARKS,
};
use morzedb_sql::catalog::{validate_split_key_for_group, TableMeta, TablePlacement};
use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_sql::udf::morze_next_prefix;
use morzedb_sql::Catalog;
use morzedb_turso_lsm::store::{
    drive_cursor_batch_forward, drive_cursor_op, SstChunkStore, WalSink,
};
use morzedb_turso_lsm::wal::{
    decode_batch_ref, FLAG_HAS_OUTBOX_ROWS, RESP_DDL, RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT,
};
use morzedb_turso_lsm::{set_max_vm_steps, LaneDbHandle};
use rtrb::Producer;
use turso_core::{RowStorageEngine, Value};

use crate::cleanup::{
    defer_compaction_release, discard_staged_compaction, flush_memtable_to_store,
    should_auto_split, stage_compaction_cf, stage_major_compaction_cf,
};
use crate::cluster::{now_ms, ClusterMetaStore, LeaseStatus};
use crate::config::MdnodeConfig;
use crate::meta::{ShardRecord, ShardZero};
use crate::outbox::MAX_TEMP_PIN_TTL_MS;

/// Reserved column family storing shard-internal metadata atomically inside
/// `morze-lsm` and `morze-log` (`MDBC` v2 batches).
pub const SYS_META_CF_ID: u32 = 0xFFFF_0000;

const SYS_PREFIX_DDL: &[u8] = b"ddl/";
const SYS_PREFIX_WM: &[u8] = b"wm/";
const SYS_PREFIX_OB: &[u8] = b"ob/";
const SYS_PREFIX_PIN: &[u8] = b"pin/";
const SYS_KEY_NEXT_LSN: &[u8] = b"meta/lsn";
const SYS_KEY_GROUP_DDL_SEQ: &[u8] = b"meta/gddl_seq";
const MAX_SYS_META_SCAN_BATCH: usize = 256;
const MAX_OB_FIELD_LEN: usize = 64 * 1024;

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
    MetricDef::new("stmt_cache_hits_total", "Total prepared statement cache hits"),
    MetricDef::new("stmt_cache_misses_total", "Total prepared statement cache misses"),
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
pub const M_CTR_STMT_CACHE_HITS: usize = 9;
pub const M_CTR_STMT_CACHE_MISSES: usize = 10;

/// Gauge definitions registered with `morze_metrics::MetricsRegistry`.
pub const METRIC_GAUGES: &[morze_metrics::GaugeDef] = &[
    morze_metrics::GaugeDef::new(
        "open_shards",
        "Number of currently open shards on lane",
        morze_metrics::GaugeAgg::Sum,
    ),
    morze_metrics::GaugeDef::new(
        "active_txs",
        "Number of active interactive transactions on lane",
        morze_metrics::GaugeAgg::Sum,
    ),
    morze_metrics::GaugeDef::new(
        "slow_queries",
        "Total slow queries observed on lane",
        morze_metrics::GaugeAgg::Sum,
    ),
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

/// Control message sent to a lane from background tasks or the control plane.
#[derive(Debug, Clone)]
pub enum LaneControl {
    ReloadManifest {
        shard_id: u64,
        manifest_chunk_id: u128,
        manifest_gen: u64,
    },
    AutoSplit {
        shard_id: u64,
        split_key: Vec<u8>,
    },
    ApplyOutboxLocal {
        target_shard_id: u64,
        source_shard_id: u64,
        entries: Vec<OutboxEntry>,
    },
}

/// Non-blocking background offload request emitted by a lane fiber.
#[derive(Debug, Clone)]
pub struct BgOffloadReq {
    pub token: u64,
    pub job: BgJob,
}

/// Completion response returned from a background worker to a lane fiber.
#[derive(Debug, Clone)]
pub struct BgOffloadResp {
    pub token: u64,
    pub result: Result<u64, String>,
}

/// Outcome of executing a single request on a lane without blocking.
#[derive(Debug, Clone)]
pub enum LaneStepOutcome {
    Done(RpcResponse),
    OffloadBg(BgJob),
}

/// Maximum number of fibers queued on a single shard's cooperative lock.
pub const MAX_LOCK_WAITERS: usize = 256;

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
    }

    fn release_and_next_waiter(&mut self) -> Option<u64> {
        self.locked = false;
        self.waiters.pop_front()
    }

    fn pop_next_waiter(&mut self) -> Option<u64> {
        self.waiters.pop_front()
    }

    fn remove_waiter(&mut self, fiber_id: u64) {
        self.waiters.retain(|&id| id != fiber_id);
    }

    fn enqueue_waiter(&mut self, fiber_id: u64) -> bool {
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
        RpcResponse::Query { columns, rows, next_cursor, .. } => {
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
        RpcResponse::SyncRoutes { routes, table_groups, .. } => {
            64 + routes.len() * 128 + table_groups.len() * 128
        }
        RpcResponse::Health { status, .. } => 64 + status.len(),
    }
}

/// Bounded ring buffer caching recent `(request_id, RpcResponse)` results for idempotent retries.
struct DedupeRing {
    cap: usize,
    max_bytes: usize,
    total_bytes: usize,
    order: VecDeque<u64>,
    map: HashMap<u64, (RpcResponse, usize)>,
}

impl DedupeRing {
    fn new(cap: usize) -> Self {
        Self::with_max_bytes(cap, MAX_DEDUPE_BYTES)
    }

    fn with_max_bytes(cap: usize, max_bytes: usize) -> Self {
        Self {
            cap: cap.max(1),
            max_bytes: max_bytes.max(64),
            total_bytes: 0,
            order: VecDeque::with_capacity(cap.min(256)),
            map: HashMap::new(),
        }
    }

    fn get(&self, request_id: u64) -> Option<RpcResponse> {
        if request_id == 0 {
            return None;
        }
        self.map.get(&request_id).map(|(r, _)| r.clone())
    }

    fn insert(&mut self, request_id: u64, resp: RpcResponse) {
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

/// Compact applied outbox entry stored in [`SYS_META_CF_ID`].
#[derive(Debug, Clone)]
struct AppliedOutboxRecord {
    _source_shard_id: u64,
    _outbox_seq: u64,
    _op_kind: String,
    _target_hash: Vec<u8>,
    _delta: i64,
}

fn sys_ddl_key(seq: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_DDL.len() + 8);
    k.extend_from_slice(SYS_PREFIX_DDL);
    k.extend_from_slice(&seq.to_be_bytes());
    k
}

fn sys_wm_key(source_shard_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_WM.len() + 8);
    k.extend_from_slice(SYS_PREFIX_WM);
    k.extend_from_slice(&source_shard_id.to_be_bytes());
    k
}

fn sys_ob_key(source_shard_id: u64, outbox_seq: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_OB.len() + 16);
    k.extend_from_slice(SYS_PREFIX_OB);
    k.extend_from_slice(&source_shard_id.to_be_bytes());
    k.extend_from_slice(&outbox_seq.to_be_bytes());
    k
}

#[allow(dead_code)]
fn sys_pin_key(target_hash: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(SYS_PREFIX_PIN.len() + target_hash.len());
    k.extend_from_slice(SYS_PREFIX_PIN);
    k.extend_from_slice(target_hash);
    k
}

fn encode_outbox_record(op_kind: &str, target_hash: &[u8], delta: i64) -> Result<Vec<u8>, String> {
    if op_kind.len() > MAX_OB_FIELD_LEN {
        return Err(format!(
            "outbox op_kind length {} exceeds max {MAX_OB_FIELD_LEN}",
            op_kind.len()
        ));
    }
    if target_hash.len() > MAX_OB_FIELD_LEN {
        return Err(format!(
            "outbox target_hash length {} exceeds max {MAX_OB_FIELD_LEN}",
            target_hash.len()
        ));
    }
    let mut out = Vec::with_capacity(4 + op_kind.len() + 4 + target_hash.len() + 8);
    out.extend_from_slice(&(op_kind.len() as u32).to_be_bytes());
    out.extend_from_slice(op_kind.as_bytes());
    out.extend_from_slice(&(target_hash.len() as u32).to_be_bytes());
    out.extend_from_slice(target_hash);
    out.extend_from_slice(&delta.to_be_bytes());
    Ok(out)
}

fn decode_outbox_record(
    source_shard_id: u64,
    outbox_seq: u64,
    bytes: &[u8],
) -> Option<AppliedOutboxRecord> {
    if bytes.len() < 4 {
        return None;
    }
    let op_len = u32::from_be_bytes(bytes[0..4].try_into().ok()?) as usize;
    if op_len > MAX_OB_FIELD_LEN {
        return None;
    }
    let op_end = 4usize.checked_add(op_len)?;
    let hash_len_end = op_end.checked_add(4)?;
    if hash_len_end > bytes.len() {
        return None;
    }
    let op_kind = String::from_utf8(bytes[4..op_end].to_vec()).ok()?;
    let hash_len = u32::from_be_bytes(bytes[op_end..hash_len_end].try_into().ok()?) as usize;
    if hash_len > MAX_OB_FIELD_LEN {
        return None;
    }
    let hash_end = hash_len_end.checked_add(hash_len)?;
    let total = hash_end.checked_add(8)?;
    if total != bytes.len() {
        return None;
    }
    let target_hash = bytes[hash_len_end..hash_end].to_vec();
    let delta = i64::from_be_bytes(bytes[hash_end..total].try_into().ok()?);
    Some(AppliedOutboxRecord {
        _source_shard_id: source_shard_id,
        _outbox_seq: outbox_seq,
        _op_kind: op_kind,
        _target_hash: target_hash,
        _delta: delta,
    })
}

fn scan_sys_prefix(
    db: &LaneDbHandle,
    prefix: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    let mut out = Vec::new();
    let mut resume = prefix.to_vec();
    let mut batch = Vec::with_capacity(MAX_SYS_META_SCAN_BATCH);
    loop {
        batch.clear();
        let exhausted = db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                drive_cursor_batch_forward(
                    lsm,
                    SYS_META_CF_ID,
                    prefix,
                    &resume,
                    MAX_SYS_META_SCAN_BATCH,
                    db.chunk_store.as_ref(),
                    &mut batch,
                )
            })
            .map_err(|e| e.to_string())??;
        let last_k = batch.last().map(|(k, _)| k.clone());
        out.extend(batch.drain(..));
        if exhausted {
            break;
        }
        let Some(lk) = last_k else {
            break;
        };
        resume = lk;
        resume.push(0);
    }
    Ok(out)
}

fn find_table_meta<'a>(catalog: &'a Catalog, table_name: &str) -> Option<&'a TableMeta> {
    for group in catalog.groups() {
        if let Some(meta) = group.tables.get(table_name) {
            return Some(meta);
        }
    }
    None
}

fn sync_table_bindings(shard: &mut ShardState) -> Result<(), String> {
    let rows = shard
        .db
        .query_rows("SELECT name, tbl_name, rootpage, type FROM sqlite_schema WHERE rootpage > 0")
        .map_err(|e| e.to_string())?;
    for row in rows {
        if row.len() < 4 {
            continue;
        }
        let Some(name) = row[0].to_text() else {
            continue;
        };
        let Some(tbl_name) = row[1].to_text() else {
            continue;
        };
        let Some(root_page) = row[2].as_int() else {
            continue;
        };
        let Some(obj_type) = row[3].to_text() else {
            continue;
        };
        match obj_type {
            "table" => {
                let norm_name = name.to_ascii_lowercase();
                if let Some(meta) = find_table_meta(&shard.catalog, &norm_name) {
                    let has_rowid = !contains_ascii_ci(&meta.normalized_ddl, b"without rowid");
                    let binding = meta.to_binding(&[], has_rowid);
                    shard.db.engine.register_binding(root_page, binding);
                }
            }
            "index" => {
                let norm_tbl = tbl_name.to_ascii_lowercase();
                if let Some(meta) = find_table_meta(&shard.catalog, &norm_tbl) {
                    let has_rowid = !contains_ascii_ci(&meta.normalized_ddl, b"without rowid");
                    let mut binding = meta.to_binding(&[], has_rowid);
                    binding.is_index = true;
                    // Keep index table_id disjoint from Inlined table IDs (1..0x7FFF) in CF 0.
                    let idx_id = u16::try_from(root_page).unwrap_or(meta.table_id);
                    binding.table_id = 0x8000 | (idx_id & 0x7FFF);
                    shard.db.engine.register_binding(root_page, binding);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

struct ShardWalInner {
    shard_id: u64,
    pool_id: u32,
    node_id: u64,
    epoch: u64,
    max_segment_bytes: u64,
    replaying: bool,
    needs_seal: bool,
    manifest: LogManifest,
    manifest_gen: u64,
    next_lsn: u64,
    active_offset: u64,
    pending_frames: Vec<Vec<u8>>,
    scratch: Vec<u8>,
    cluster_store: Arc<dyn ClusterMetaStore>,
    shard_zero: ShardZero,
    log_manifest_chunk_id: u128,
    frames_committed: u64,
    on_commit_cb: Option<u64>,
}

impl ShardWalInner {
    fn log_name(&self) -> String {
        format!("shard-{}", self.shard_id)
    }

    fn persist_manifest(&mut self) -> Result<u128, String> {
        let next_gen = self.manifest_gen.saturating_add(1);
        let lm_chunk_id = derive_log_chunk_id(
            self.node_id,
            self.epoch.max(1),
            next_gen,
            &format!("manifest-{}", self.shard_id),
        );
        let encoded = encode_log_manifest(&self.manifest)
            .map_err(|e| format!("encode shard {} log manifest: {e}", self.shard_id))?;
        self.cluster_store.put_chunk(lm_chunk_id, encoded)?;
        let lm_store = self.shard_zero.log_manifest_store();
        lm_store.put_durable(
            self.shard_id,
            lm_chunk_id,
            next_gen,
            self.cluster_store.as_ref(),
        )?;
        self.manifest_gen = next_gen;
        self.log_manifest_chunk_id = lm_chunk_id;
        Ok(lm_chunk_id)
    }

    fn retire_active_segment(&mut self) {
        if let Some(idx) = self.manifest.segments.iter().rposition(|s| !s.sealed) {
            let cid = self.manifest.segments[idx].chunk_id;
            let best_len = self
                .cluster_store
                .seal_chunk_opt(cid, self.epoch.max(1))
                .ok()
                .flatten()
                .unwrap_or(self.manifest.segments[idx].byte_len);
            self.manifest.segments[idx].byte_len = best_len;
            self.manifest.segments[idx].sealed = true;
            self.active_offset = 0;
            self.needs_seal = false;
            let _ = self.persist_manifest();
        }
    }

    fn ensure_active_segment(&mut self) -> Result<(u128, usize), String> {
        if self.needs_seal {
            if self.seal_active_segment().is_err() {
                // Force rotation to a new segment without reusing the old offset.
                self.retire_active_segment();
            } else {
                self.needs_seal = false;
            }
        }
        if let Some(idx) = self.manifest.segments.iter().rposition(|s| !s.sealed) {
            let cid = self.manifest.segments[idx].chunk_id;
            return Ok((cid, idx));
        }
        let seg_id = self.manifest.next_seg_id;
        self.manifest.next_seg_id = self.manifest.next_seg_id.saturating_add(1);
        let log_name = self.log_name();
        let chunk_id = derive_log_chunk_id(self.node_id, self.epoch.max(1), seg_id, &log_name);
        self.manifest.segments.push(SegmentMeta {
            seg_id,
            pool_id: self.pool_id,
            chunk_id,
            start_lsn: self.next_lsn,
            end_lsn: None,
            byte_len: 0,
            sealed: false,
        });
        self.active_offset = 0;
        self.persist_manifest()?;
        Ok((chunk_id, self.manifest.segments.len() - 1))
    }

    fn seal_active_segment(&mut self) -> Result<bool, String> {
        let Some(idx) = self.manifest.segments.iter().rposition(|s| !s.sealed) else {
            self.needs_seal = false;
            return Ok(false);
        };
        let cid = self.manifest.segments[idx].chunk_id;
        let sealed_len = self
            .cluster_store
            .seal_chunk_opt(cid, self.epoch.max(1))?
            .unwrap_or(self.manifest.segments[idx].byte_len);
        self.manifest.segments[idx].byte_len = sealed_len;
        self.manifest.segments[idx].sealed = true;
        self.active_offset = 0;
        self.needs_seal = false;
        self.persist_manifest()?;
        Ok(true)
    }

    fn flush_pending(&mut self) -> Result<usize, String> {
        if self.pending_frames.is_empty() {
            return Ok(0);
        }
        let count = self.pending_frames.len();
        let first_lsn = self.next_lsn;
        self.scratch.clear();
        for (i, frame) in self.pending_frames.iter().enumerate() {
            let lsn = first_lsn.saturating_add(i as u64);
            if let Err(e) = encode_log_into(&mut self.scratch, self.epoch.max(1), lsn, frame) {
                self.pending_frames.clear();
                self.scratch.clear();
                return Err(format!("encode morze-log record: {e}"));
            }
        }
        let (chunk_id, active_idx) = match self.ensure_active_segment() {
            Ok(v) => v,
            Err(e) => {
                self.pending_frames.clear();
                self.scratch.clear();
                return Err(e);
            }
        };
        let new_len = match self
            .cluster_store
            .append_chunk(chunk_id, self.active_offset, &self.scratch)
        {
            Ok(len) => len,
            Err(e) => {
                self.pending_frames.clear();
                self.scratch.clear();
                // Retire the active segment so subsequent writes never reuse a
                // potentially dirty or partially written `active_offset`.
                self.retire_active_segment();
                return Err(e);
            }
        };
        let last_lsn = first_lsn.saturating_add((count as u64).saturating_sub(1));
        self.active_offset = new_len;
        self.manifest.segments[active_idx].byte_len = new_len;
        self.manifest.segments[active_idx].end_lsn = Some(last_lsn);
        self.next_lsn = last_lsn.saturating_add(1);
        self.frames_committed = self.frames_committed.saturating_add(count as u64);
        self.on_commit_cb = Some(last_lsn);
        self.pending_frames.clear();
        self.scratch.clear();

        // Opportunistic post-append seal must NOT fail a durably appended commit.
        if self.active_offset >= self.max_segment_bytes {
            if self.seal_active_segment().is_err() {
                self.needs_seal = true;
            }
        }
        Ok(count)
    }
}

/// Lock-free single-lane `WalSink` writing `MDBC` v2 frames into `morze-log`
/// segments backed by [`ClusterMetaStore::append_chunk`].
///
/// # Safety
/// Owned and accessed exclusively on one lane thread (matching `LaneRowEngine`).
struct ShardWalSink {
    inner: UnsafeCell<ShardWalInner>,
    in_use: UnsafeCell<bool>,
}

// SAFETY: Strictly single-lane ownership, mirroring `LaneStateCell` in `turso-lsm`.
unsafe impl Send for ShardWalSink {}
unsafe impl Sync for ShardWalSink {}

struct WalBorrowGuard<'a>(&'a mut bool);

impl Drop for WalBorrowGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        *self.0 = false;
    }
}

struct ReplayGuard<'a>(&'a ShardWalSink);

impl<'a> ReplayGuard<'a> {
    fn new(sink: &'a ShardWalSink) -> Self {
        sink.set_replaying(true);
        Self(sink)
    }
}

impl Drop for ReplayGuard<'_> {
    fn drop(&mut self) {
        self.0.set_replaying(false);
    }
}

impl ShardWalSink {
    fn new(
        shard_id: u64,
        pool_id: u32,
        node_id: u64,
        epoch: u64,
        max_segment_bytes: u64,
        cluster_store: Arc<dyn ClusterMetaStore>,
        shard_zero: ShardZero,
    ) -> Self {
        let log_name = format!("shard-{shard_id}");
        Self {
            inner: UnsafeCell::new(ShardWalInner {
                shard_id,
                pool_id,
                node_id,
                epoch,
                max_segment_bytes: max_segment_bytes.max(1024),
                replaying: false,
                needs_seal: false,
                manifest: LogManifest {
                    log_name,
                    epoch,
                    next_seg_id: 1,
                    trimmed_lsn: 0,
                    segments: Vec::new(),
                },
                manifest_gen: 0,
                next_lsn: 1,
                active_offset: 0,
                pending_frames: Vec::new(),
                scratch: Vec::new(),
                cluster_store,
                shard_zero,
                log_manifest_chunk_id: 0,
                frames_committed: 0,
                on_commit_cb: None,
            }),
            in_use: UnsafeCell::new(false),
        }
    }

    #[inline]
    fn with_inner_mut<R>(&self, f: impl FnOnce(&mut ShardWalInner) -> R) -> R {
        // SAFETY: Single-lane ownership contract guarantees exclusive thread access.
        let in_use = unsafe { &mut *self.in_use.get() };
        assert!(!*in_use, "ShardWalSink re-entrant access on same lane");
        *in_use = true;
        let _guard = WalBorrowGuard(in_use);
        let st = unsafe { &mut *self.inner.get() };
        f(st)
    }

    fn set_replaying(&self, replaying: bool) {
        self.with_inner_mut(|st| {
            st.replaying = replaying;
        });
    }

    #[allow(dead_code)]
    fn set_epoch(&self, epoch: u64) {
        self.with_inner_mut(|st| {
            st.epoch = epoch;
            st.manifest.epoch = epoch;
        });
    }

    fn restore_manifest(&self, manifest: LogManifest, manifest_gen: u64, lm_chunk_id: u128, next_lsn: u64) {
        self.with_inner_mut(|st| {
            st.manifest = manifest;
            st.manifest_gen = manifest_gen;
            st.log_manifest_chunk_id = lm_chunk_id;
            st.next_lsn = st.next_lsn.max(next_lsn);
            st.active_offset = 0;
            st.needs_seal = st.manifest.segments.iter().any(|s| !s.sealed);
        });
    }

    #[allow(dead_code)]
    fn enqueue_frame(&self, frame: Vec<u8>) {
        self.with_inner_mut(|st| {
            st.pending_frames.push(frame);
        });
    }

    fn flush_group(&self) -> Result<usize, String> {
        self.with_inner_mut(|st| st.flush_pending())
    }

    fn seal_active_segment(&self) -> Result<bool, String> {
        self.with_inner_mut(|st| {
            let _ = st.flush_pending()?;
            st.seal_active_segment()
        })
    }

    fn seal_all_segments(&self) -> Result<usize, String> {
        self.with_inner_mut(|st| {
            let _ = st.flush_pending()?;
            let mut sealed = 0usize;
            for seg in &mut st.manifest.segments {
                if !seg.sealed {
                    let len = st
                        .cluster_store
                        .seal_chunk_opt(seg.chunk_id, st.epoch.max(1))?
                        .unwrap_or(seg.byte_len);
                    seg.byte_len = len;
                    seg.sealed = true;
                    sealed += 1;
                }
            }
            if sealed > 0 {
                st.active_offset = 0;
                st.needs_seal = false;
                st.persist_manifest()?;
            }
            Ok(sealed)
        })
    }

    fn take_frames_committed(&self) -> u64 {
        self.with_inner_mut(|st| {
            let n = st.frames_committed;
            st.frames_committed = 0;
            n
        })
    }

    #[allow(dead_code)]
    fn log_manifest_chunk_id(&self) -> u128 {
        self.with_inner_mut(|st| st.log_manifest_chunk_id)
    }
}

impl WalSink for ShardWalSink {
    fn append(&self, frame: &[u8]) -> Result<(), String> {
        self.with_inner_mut(|st| {
            if st.replaying {
                return Ok(());
            }
            st.pending_frames.push(frame.to_vec());
            st.flush_pending()?;
            Ok(())
        })
    }
}

/// Maximum number of cached prepared statements per shard.
const PREPARED_STMT_CACHE_CAP: usize = 128;

struct CachedPreparedStmt {
    stmt: turso_core::Statement,
    last_used: u64,
}

/// Lane-local, lock-free bounded LRU cache of compiled `turso_core::Statement`s.
///
/// `turso_core::Statement` is fully owned (`'static`, no borrow from `&Connection`)
/// and supports `clear_bindings()` + `reset()` for safe parameter re-binding.
struct PreparedStmtCache {
    cap: usize,
    entries: HashMap<String, CachedPreparedStmt>,
    clock: u64,
    hits: u64,
    misses: u64,
    pending_hits: u64,
    pending_misses: u64,
}

impl PreparedStmtCache {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            entries: HashMap::new(),
            clock: 0,
            hits: 0,
            misses: 0,
            pending_hits: 0,
            pending_misses: 0,
        }
    }

    fn take(&mut self, sql: &str) -> Option<turso_core::Statement> {
        if let Some(entry) = self.entries.remove(sql) {
            self.hits = self.hits.saturating_add(1);
            self.pending_hits = self.pending_hits.saturating_add(1);
            Some(entry.stmt)
        } else {
            self.misses = self.misses.saturating_add(1);
            self.pending_misses = self.pending_misses.saturating_add(1);
            None
        }
    }

    fn put(&mut self, sql: String, mut stmt: turso_core::Statement) {
        if self.cap == 0 {
            return;
        }
        stmt.clear_bindings();
        if stmt.reset().is_err() {
            // Drop statements that fail to reset rather than caching dirty state.
            return;
        }
        if self.entries.len() >= self.cap && !self.entries.contains_key(&sql) {
            if let Some(lru_key) = self
                .entries
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&lru_key);
            }
        }
        self.clock = self.clock.wrapping_add(1);
        self.entries.insert(
            sql,
            CachedPreparedStmt {
                stmt,
                last_used: self.clock,
            },
        );
    }

    fn invalidate_all(&mut self) {
        self.entries.clear();
    }

    fn drain_metric_deltas(&mut self) -> (u64, u64) {
        let h = self.pending_hits;
        let m = self.pending_misses;
        self.pending_hits = 0;
        self.pending_misses = 0;
        (h, m)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    fn hits(&self) -> u64 {
        self.hits
    }

    #[cfg(test)]
    fn misses(&self) -> u64 {
        self.misses
    }
}

fn first_sql_keyword(sql: &str) -> Option<&str> {
    let mut s = sql;
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(idx) => s = &rest[idx + 1..],
                None => return Some(""),
            }
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(idx) => s = &rest[idx + 2..],
                None => return None,
            }
        } else {
            break;
        }
    }
    Some(s.split_whitespace().next().unwrap_or(""))
}

fn is_tx_control(sql: &str) -> bool {
    let Some(kw) = first_sql_keyword(sql) else {
        return false;
    };
    kw.eq_ignore_ascii_case("BEGIN")
        || kw.eq_ignore_ascii_case("COMMIT")
        || kw.eq_ignore_ascii_case("ROLLBACK")
        || kw.eq_ignore_ascii_case("SAVEPOINT")
        || kw.eq_ignore_ascii_case("RELEASE")
}

/// Returns `true` if `sql` starts with a schema-mutating DDL keyword (`CREATE`, `ALTER`, or `DROP`),
/// skipping leading whitespace, `-- ...` line comments, and `/* ... */` block comments.
fn is_schema_ddl(sql: &str) -> bool {
    let Some(kw) = first_sql_keyword(sql) else {
        return false;
    };
    kw.eq_ignore_ascii_case("CREATE")
        || kw.eq_ignore_ascii_case("ALTER")
        || kw.eq_ignore_ascii_case("DROP")
}

/// Returns `true` if `sql` starts with a DDL/schema-mutating or session-control keyword,
/// skipping leading whitespace, `-- ...` line comments, and `/* ... */` block comments.
/// Unterminated block comments return `true` conservatively so the statement cache invalidates.
fn is_likely_ddl(sql: &str) -> bool {
    let Some(kw) = first_sql_keyword(sql) else {
        return true;
    };
    kw.eq_ignore_ascii_case("CREATE")
        || kw.eq_ignore_ascii_case("ALTER")
        || kw.eq_ignore_ascii_case("DROP")
        || kw.eq_ignore_ascii_case("VACUUM")
        || kw.eq_ignore_ascii_case("REINDEX")
        || kw.eq_ignore_ascii_case("ATTACH")
        || kw.eq_ignore_ascii_case("DETACH")
        || kw.eq_ignore_ascii_case("PRAGMA")
        || is_tx_control(sql)
}

/// Returns `true` when `sql` contains at most one statement (ignoring a trailing `;`).
fn is_single_statement(sql: &str) -> bool {
    let trimmed = sql.trim();
    let without_trailing = trimmed.strip_suffix(';').unwrap_or(trimmed);
    !without_trailing.contains(';')
}

/// State of a single open shard owned exclusively by one lane thread.
struct ShardState {
    shard_id: u64,
    group_id: u64,
    lock: ShardLock,
    dedupe: DedupeRing,
    catalog: Catalog,
    db: LaneDbHandle,
    stmt_cache: PreparedStmtCache,
    wal_sink: Arc<ShardWalSink>,
    ddl_log: Vec<(u64, String)>,
    next_ddl_seq: u64,
    last_group_ddl_seq: u64,
    outbox_watermarks: BTreeMap<u64, u64>,
    outbox_applied: VecDeque<AppliedOutboxRecord>,
    temp_pins: BTreeMap<Vec<u8>, u64>,
    approx_bytes: u64,
    next_lsn: u64,
    dirty: bool,
    clock_ref: bool,
    pending_reload: Option<(u128, u64)>,
    uncommitted_ssts: Vec<(u32, SstMeta)>,
    uncommitted_dropped_cfs: BTreeSet<u32>,
}

impl ShardState {
    #[allow(clippy::too_many_arguments)]
    fn open_new(
        shard_id: u64,
        group_id: u64,
        pool_id: u32,
        node_id: u64,
        epoch: u64,
        max_segment_bytes: u64,
        lsm_cfg: LsmConfig,
        dedupe_cap: usize,
        cluster_store: Arc<dyn ClusterMetaStore>,
        shard_zero: ShardZero,
    ) -> Result<Self, String> {
        let wal_sink = Arc::new(ShardWalSink::new(
            shard_id,
            pool_id,
            node_id,
            epoch,
            max_segment_bytes,
            Arc::clone(&cluster_store),
            shard_zero,
        ));
        let chunk_store: Arc<dyn SstChunkStore> = Arc::new(ClusterChunkStore {
            store: cluster_store,
        });
        // SAFETY: `ShardState` is created, used, and dropped exclusively on one lane thread.
        let db = unsafe {
            LaneDbHandle::open(lsm_cfg, chunk_store, wal_sink.clone())
        }
        .map_err(|e| e.to_string())?;
        if shard_id == 0 {
            let res = {
                let _replay = ReplayGuard::new(&wal_sink);
                db.execute(
                    "CREATE TABLE IF NOT EXISTS sys_table_groups (\
                        group_id INTEGER, \
                        group_name TEXT PRIMARY KEY, \
                        shard_strategy TEXT, \
                        ddl_sql TEXT, \
                        schema_version INTEGER, \
                        created_at_ms INTEGER\
                    )",
                )
            };
            if let Err(e) = res {
                let _ = db.engine.rollback();
                return Err(e.to_string());
            }
        }
        Ok(Self {
            shard_id,
            group_id,
            lock: ShardLock::default(),
            dedupe: DedupeRing::new(dedupe_cap),
            catalog: Catalog::new(),
            db,
            stmt_cache: PreparedStmtCache::new(PREPARED_STMT_CACHE_CAP),
            wal_sink,
            ddl_log: Vec::new(),
            next_ddl_seq: 1,
            last_group_ddl_seq: 0,
            outbox_watermarks: BTreeMap::new(),
            outbox_applied: VecDeque::new(),
            temp_pins: BTreeMap::new(),
            approx_bytes: 0,
            next_lsn: 1,
            dirty: false,
            clock_ref: true,
            pending_reload: None,
            uncommitted_ssts: Vec::new(),
            uncommitted_dropped_cfs: BTreeSet::new(),
        })
    }

    #[allow(dead_code)]
    fn alloc_lsn(&mut self) -> u64 {
        let lsn = self.next_lsn;
        self.next_lsn = self.next_lsn.saturating_add(1);
        lsn
    }

    fn alloc_ddl_seq(&mut self) -> u64 {
        let seq = self.next_ddl_seq;
        self.next_ddl_seq = self.next_ddl_seq.saturating_add(1);
        seq
    }

    fn collect_all_cf_ids(&self) -> Vec<u32> {
        let mut cfs = BTreeSet::new();
        cfs.insert(0);
        cfs.insert(SYS_META_CF_ID);
        if let Ok(ids) = self.db.engine.with_lsm(|lsm| lsm.manifest().cf_ids()) {
            cfs.extend(ids);
        }
        if let Ok(dirty) = self.db.engine.dirty_cf_ids() {
            cfs.extend(dirty);
        }
        for group in self.catalog.groups() {
            for table in group.tables.values() {
                cfs.insert(table.cf_id);
            }
        }
        cfs.into_iter().collect()
    }

    fn flush_all_memtables(
        &mut self,
        store: &dyn ClusterMetaStore,
        next_chunk_id: &mut u128,
    ) -> Result<u64, String> {
        let cfs = self.collect_all_cf_ids();
        let checkpoint_lsn = self.next_lsn;
        let mut total_sst_bytes = 0u64;
        for cf_id in cfs {
            let meta = self
                .db
                .engine
                .with_lsm_mut(|lsm| {
                    flush_memtable_to_store(lsm, cf_id, checkpoint_lsn, store, next_chunk_id)
                })
                .map_err(|e| e.to_string())??;
            if let Some(m) = meta {
                total_sst_bytes = total_sst_bytes.saturating_add(m.size_bytes);
                self.uncommitted_ssts.push((cf_id, m));
            }
            let _ = self.db.engine.reset_cf_memtable_bytes(cf_id);
        }
        Ok(total_sst_bytes)
    }

    fn estimate_memtable_bytes(&self) -> usize {
        self.db.engine.lsm_memtable_bytes().unwrap_or(0)
    }

    fn recompute_approx_bytes(&mut self) {
        let mem = self.db.engine.lsm_memtable_bytes().unwrap_or(0) as u64;
        let sst_bytes = self
            .db
            .engine
            .with_lsm(|lsm| {
                lsm.manifest()
                    .iter_all_ssts()
                    .map(|m| m.size_bytes)
                    .fold(0u64, u64::saturating_add)
            })
            .unwrap_or(0);
        self.approx_bytes = mem.saturating_add(sst_bytes).max(self.approx_bytes);
    }

    fn sync_meta_from_lsm(&mut self) -> Result<(), String> {
        // 1. Read DDL entries in ascending seq order and replay onto sqlite_schema.
        let ddl_rows = scan_sys_prefix(&self.db, SYS_PREFIX_DDL)?;
        let mut ddl_entries: Vec<(u64, String)> = Vec::with_capacity(ddl_rows.len());
        for (k, v) in ddl_rows {
            if k.len() == SYS_PREFIX_DDL.len() + 8 {
                let seq = u64::from_be_bytes(k[SYS_PREFIX_DDL.len()..].try_into().unwrap());
                if let Ok(sql) = String::from_utf8(v) {
                    ddl_entries.push((seq, sql));
                }
            }
        }
        ddl_entries.sort_by_key(|(seq, _)| *seq);

        {
            let wal_sink = Arc::clone(&self.wal_sink);
            let _replay = ReplayGuard::new(&wal_sink);
            for (seq, sql) in ddl_entries {
                replay_ddl_into_catalog_and_db(self, &sql)?;
                let _ = self.db.engine.rollback();
                self.next_ddl_seq = self.next_ddl_seq.max(seq.saturating_add(1));
                self.ddl_log.push((seq, sql));
            }
        }

        // 2. Read outbox watermarks.
        for (k, v) in scan_sys_prefix(&self.db, SYS_PREFIX_WM)? {
            if k.len() == SYS_PREFIX_WM.len() + 8 && v.len() == 8 {
                let src = u64::from_be_bytes(k[SYS_PREFIX_WM.len()..].try_into().unwrap());
                let wm = u64::from_be_bytes(v[..8].try_into().unwrap());
                self.outbox_watermarks.insert(src, wm);
            }
        }

        // 3. Read applied outbox records ordered by (outbox_seq, source_shard_id)
        // so truncation never drops lower source_shard_ids preferentially.
        self.outbox_applied.clear();
        let mut loaded_ob = Vec::new();
        for (k, v) in scan_sys_prefix(&self.db, SYS_PREFIX_OB)? {
            if k.len() == SYS_PREFIX_OB.len() + 16 {
                let src = u64::from_be_bytes(k[SYS_PREFIX_OB.len()..SYS_PREFIX_OB.len() + 8].try_into().unwrap());
                let oseq = u64::from_be_bytes(k[SYS_PREFIX_OB.len() + 8..].try_into().unwrap());
                if let Some(rec) = decode_outbox_record(src, oseq, &v) {
                    loaded_ob.push(rec);
                }
            }
        }
        loaded_ob.sort_by_key(|r| (r._outbox_seq, r._source_shard_id));
        if loaded_ob.len() > MAX_OUTBOX_APPLIED {
            let excess = loaded_ob.len() - MAX_OUTBOX_APPLIED;
            loaded_ob.drain(..excess);
        }
        self.outbox_applied.extend(loaded_ob);

        // 4. Read temp pins.
        for (k, v) in scan_sys_prefix(&self.db, SYS_PREFIX_PIN)? {
            if k.len() > SYS_PREFIX_PIN.len() && v.len() == 8 {
                let hash = k[SYS_PREFIX_PIN.len()..].to_vec();
                let exp = u64::from_be_bytes(v[..8].try_into().unwrap());
                self.temp_pins.insert(hash, exp);
            }
        }

        // 5. Read next_lsn and last_group_ddl_seq.
        if let Ok(LsmGet::Hit(Some(bytes))) = self
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| lsm.get_cf(SYS_META_CF_ID, SYS_KEY_NEXT_LSN))
        {
            if bytes.len() == 8 {
                let lsn = u64::from_be_bytes(bytes[..8].try_into().unwrap());
                self.next_lsn = self.next_lsn.max(lsn);
            }
        }
        if let Ok(LsmGet::Hit(Some(bytes))) = self
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| lsm.get_cf(SYS_META_CF_ID, SYS_KEY_GROUP_DDL_SEQ))
        {
            if bytes.len() == 8 {
                let gseq = u64::from_be_bytes(bytes[..8].try_into().unwrap());
                self.last_group_ddl_seq = self.last_group_ddl_seq.max(gseq);
            }
        }
        let _ = self.db.engine.set_next_tx_seq(self.next_lsn);
        Ok(())
    }

    fn catch_up_group_ddls(
        &mut self,
        shard_zero: &ShardZero,
        exclude_gddl_from: Option<u64>,
    ) -> Result<(), String> {
        let history = shard_zero.ddl_history();
        let pending: Vec<(u64, String)> = history
            .into_iter()
            .filter(|h| {
                h.group_id == self.group_id
                    && h.seq > self.last_group_ddl_seq
                    && exclude_gddl_from.map_or(true, |cutoff| h.seq < cutoff)
            })
            .map(|h| (h.seq, h.ddl_sql))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        self.stmt_cache.invalidate_all();
        {
            let wal_sink = Arc::clone(&self.wal_sink);
            let _replay = ReplayGuard::new(&wal_sink);
            for (gseq, sql) in pending {
                replay_ddl_into_catalog_and_db(self, &sql)?;
                let _ = self.db.engine.rollback();
                self.last_group_ddl_seq = self.last_group_ddl_seq.max(gseq);
            }
        }
        // Persist updated group DDL cursor in SYS_META_CF_ID.
        let _ = self.db.engine.stage_system_put(
            SYS_META_CF_ID,
            SYS_KEY_GROUP_DDL_SEQ.to_vec(),
            self.last_group_ddl_seq.to_be_bytes().to_vec(),
        );
        self.db.engine.commit().map_err(|e| e.to_string())?;
        sync_table_bindings(self)?;
        Ok(())
    }
}

fn replay_ddl_into_catalog_and_db(shard: &mut ShardState, sql: &str) -> Result<(), String> {
    match parse_statements(sql) {
        Ok(stmts) => {
            for stmt in stmts {
                match stmt {
                    MorzeStmt::CreateTableGroup(g) => {
                        let _ = shard.catalog.create_table_group(&g.name, g.strategy);
                    }
                    MorzeStmt::CreateTable(ct) => {
                        let _ = shard.catalog.create_table(&ct);
                        let _ = shard.db.execute(&ct.normalized_sqlite_ddl);
                    }
                    MorzeStmt::DropTable(dt) => {
                        let norm = dt.name.to_ascii_lowercase();
                        if let Some((grp_name, meta)) = shard.catalog.find_table(&norm) {
                            let grp_name = grp_name.to_string();
                            let cf_id = meta.cf_id;
                            let is_colocated = matches!(meta.placement, TablePlacement::ColocatedCf { .. });
                            if is_colocated {
                                shard
                                    .db
                                    .engine
                                    .drop_cf_in_overlay(cf_id)
                                    .map_err(|e| e.to_string())?;
                                shard.uncommitted_dropped_cfs.insert(cf_id);
                                shard.uncommitted_ssts.retain(|(cid, _)| *cid != cf_id);
                            }
                            let _ = shard.catalog.drop_table(&grp_name, &norm);
                        }
                        let qname = quote_ident(&dt.name);
                        let drop_sql = if dt.if_exists {
                            format!("DROP TABLE IF EXISTS {qname}")
                        } else {
                            format!("DROP TABLE {qname}")
                        };
                        let _ = shard.db.execute(&drop_sql);
                    }
                    MorzeStmt::Sql(s) => {
                        let _ = shard.db.execute(&s);
                    }
                    MorzeStmt::TruncateTable(_)
                    | MorzeStmt::SplitAt(_)
                    | MorzeStmt::CompactShard(_) => {}
                }
            }
            Ok(())
        }
        Err(_) => shard.db.execute(sql).map_err(|e| e.to_string()),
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
    pool_id: u32,
    tenant_id: String,
    owner_addr: String,
    started_at: Instant,
    cached_ts_us: u64,
    split_threshold_bytes: u64,
    max_wal_segment_bytes: u64,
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
    block_cache: LaneBlockCache,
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
        let lane_bc_budget = (cfg.block_cache_bytes / lane_count).max(4096);
        // SAFETY: `LaneState` and all cloned `LaneBlockCache` handles inside its
        // shards are owned and accessed exclusively on this single lane thread.
        let block_cache = unsafe { LaneBlockCache::with_byte_limit(lane_bc_budget) };
        let max_wal_segment_bytes = cfg
            .split_threshold_bytes
            .max(64 * 1024)
            .min(DEFAULT_MAX_SEGMENT_BYTES);
        Self {
            inner: UnsafeCell::new(LaneInner {
                _lane_idx: lane_idx,
                lane_count,
                node_id: cfg.node_id,
                pool_id: cfg.pool_id,
                tenant_id: cfg.tenant_id.clone(),
                owner_addr: cfg.bind_addr.to_string(),
                started_at: Instant::now(),
                cached_ts_us: 0,
                split_threshold_bytes: cfg.split_threshold_bytes,
                max_wal_segment_bytes,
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
                block_cache,
                bg_tx,
                committed_seq: 1,
                next_sst_chunk_id: next_sst_chunk_base(cfg.node_id, lane_idx),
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

    /// Return `(hits, misses, evictions, current_bytes)` for this lane's shared `LaneBlockCache`.
    pub fn block_cache_stats(&self) -> (u64, u64, u64, usize) {
        let st = unsafe { self.get_mut() };
        (
            st.block_cache.hits(),
            st.block_cache.misses(),
            st.block_cache.evictions(),
            st.block_cache.current_bytes(),
        )
    }

    /// Refresh cached monotonic timestamp once per event-loop round.
    pub fn update_cached_ts(&self) {
        let st = unsafe { self.get_mut() };
        st.cached_ts_us = st.started_at.elapsed().as_micros() as u64;
    }

    /// Return `true` if `shard_id` is currently open and held by an active transaction.
    pub fn is_shard_locked(&self, shard_id: u64) -> bool {
        let st = unsafe { self.get_mut() };
        st.open_shards
            .shards
            .get(&shard_id)
            .map(|s| s.lock.locked)
            .unwrap_or(false)
    }

    /// Try acquiring `shard_id`'s cooperative lock, or enqueue `fiber_id` FIFO if busy.
    ///
    /// Returns `false` if the lock is currently held (whether or not `fiber_id` fit
    /// in the wait queue capped at [`MAX_LOCK_WAITERS`]).
    pub fn try_acquire_shard_lock(&self, shard_id: u64, fiber_id: u64) -> bool {
        let st = unsafe { self.get_mut() };
        let Some(shard) = st.open_shards.shards.get_mut(&shard_id) else {
            return false;
        };
        if shard.lock.try_acquire() {
            true
        } else {
            let _ = shard.lock.enqueue_waiter(fiber_id);
            false
        }
    }

    /// Release `shard_id`'s cooperative lock, apply any deferred `ReloadManifest`,
    /// and pop the next waiting `fiber_id` FIFO.
    pub fn release_shard_lock_and_next_waiter(&self, shard_id: u64) -> Option<u64> {
        let next = {
            let st = unsafe { self.get_mut() };
            let shard = st.open_shards.shards.get_mut(&shard_id)?;
            shard.lock.release_and_next_waiter()
        };
        self.apply_pending_reloads();
        next
    }

    /// Apply any deferred `ReloadManifest` updates on open shards that are now unlocked.
    pub fn apply_pending_reloads(&self) {
        let st = unsafe { self.get_mut() };
        let pending: Vec<(u64, u128, u64)> = st
            .open_shards
            .shards
            .iter_mut()
            .filter_map(|(&sid, shard)| {
                if shard.lock.locked {
                    return None;
                }
                shard.pending_reload.take().map(|(cid, gen)| (sid, cid, gen))
            })
            .collect();
        for (shard_id, manifest_chunk_id, manifest_gen) in pending {
            if let Err(e) = st.apply_reload_manifest(shard_id, manifest_chunk_id, manifest_gen) {
                st.logger.warn(
                    st.cached_ts_us,
                    TAG_COMPACT,
                    0,
                    shard_id,
                    ErrorCode::IoError as i64,
                    0,
                    &format!("deferred reload manifest failed: {e}"),
                );
            }
        }
    }

    /// Pop the next waiting `fiber_id` for `shard_id` FIFO without altering lock state.
    pub fn pop_next_lock_waiter(&self, shard_id: u64) -> Option<u64> {
        let st = unsafe { self.get_mut() };
        let shard = st.open_shards.shards.get_mut(&shard_id)?;
        shard.lock.pop_next_waiter()
    }

    /// Remove a cancelled or deadline-expired `fiber_id` from `shard_id`'s lock wait queue.
    pub fn remove_lock_waiter(&self, shard_id: u64, fiber_id: u64) {
        let st = unsafe { self.get_mut() };
        if let Some(shard) = st.open_shards.shards.get_mut(&shard_id) {
            shard.lock.remove_waiter(fiber_id);
        }
    }

    /// Enforce `memtable_budget_bytes` by flushing the largest dirty unlocked shard.
    ///
    /// Returns `Ok(Some(shard_id))` if a shard was flushed, or `Ok(None)` if under
    /// budget or no dirty unlocked shard is available.
    pub fn enforce_memtable_budget(&self) -> Result<Option<u64>, String> {
        let st = unsafe { self.get_mut() };
        st.enforce_memtable_budget_inner()
    }

    /// Flush all dirty unlocked shards owned by this node on this lane.
    pub fn flush_all_dirty_shards(&self) -> Result<u32, String> {
        let st = unsafe { self.get_mut() };
        if !st.lease_status.is_valid() {
            return Err("host lease expired or invalid".to_string());
        }
        let victims: Vec<u64> = st
            .open_shards
            .shards
            .iter()
            .filter(|(_, s)| s.dirty && !s.lock.locked)
            .map(|(&sid, _)| sid)
            .collect();
        let mut flushed = 0u32;
        for sid in victims {
            if let Some(rec) = st.shard_zero.get_shard(sid) {
                if rec.owner_node_id != st.node_id {
                    continue;
                }
            }
            st.flush_shard(sid)?;
            flushed = flushed.saturating_add(1);
        }
        Ok(flushed)
    }

    /// Pick a candidate split key from `shard_id`'s manifest (if open or persisted).
    pub fn pick_auto_split_key(&self, shard_id: u64) -> Option<Vec<u8>> {
        let st = unsafe { self.get_mut() };
        if let Some(shard) = st.open_shards.shards.get(&shard_id) {
            return shard
                .db
                .engine
                .with_lsm(|lsm| crate::cleanup::pick_split_key(lsm.manifest()))
                .ok()
                .flatten();
        }
        let rec = st.shard_zero.get_shard(shard_id)?;
        if rec.manifest_chunk_id == 0 {
            return None;
        }
        let bytes = st.cluster_store.get_chunk(rec.manifest_chunk_id).ok().flatten()?;
        let manifest = LsmManifest::decode(&bytes).ok()?;
        crate::cleanup::pick_split_key(&manifest)
    }

    /// Read pending `morze_ref_outbox` entries from an open shard, grouped by `target_shard_id`.
    ///
    /// Returns `Ok(Vec::new())` if the shard is not open, the table does not exist, or no rows are pending.
    pub fn read_pending_outbox_entries(
        &self,
        source_shard_id: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<OutboxEntry>)>, String> {
        let st = unsafe { self.get_mut() };
        let Some(shard) = st.open_shards.shards.get(&source_shard_id) else {
            return Ok(Vec::new());
        };
        let cap = limit.clamp(1, MAX_ROWS_PER_PAGE);
        let sql = format!(
            "SELECT target_shard_id, outbox_seq, op_kind, target_hash, delta \
             FROM morze_ref_outbox ORDER BY outbox_seq ASC LIMIT {cap}"
        );
        let rows = match shard.db.query_rows(&sql) {
            Ok(r) => r,
            Err(_) => return Ok(Vec::new()),
        };
        let mut grouped: BTreeMap<u64, Vec<OutboxEntry>> = BTreeMap::new();
        for row in rows {
            if row.len() < 5 {
                continue;
            }
            let Some(target_i64) = row[0].as_int() else {
                continue;
            };
            let Some(seq_i64) = row[1].as_int() else {
                continue;
            };
            let op_kind = row[2].to_text().unwrap_or("inc").to_string();
            let target_hash = match &row[3] {
                Value::Blob(b) => b.to_vec(),
                Value::Text(t) => t.as_str().as_bytes().to_vec(),
                _ => continue,
            };
            let delta = row[4].as_int().unwrap_or(0);
            if target_i64 < 0 || seq_i64 < 0 {
                continue;
            }
            grouped
                .entry(target_i64 as u64)
                .or_default()
                .push(OutboxEntry {
                    outbox_seq: seq_i64 as u64,
                    op_kind,
                    target_hash,
                    delta,
                });
        }
        Ok(grouped.into_iter().collect())
    }

    /// Apply a control message received from background tasks or the control plane.
    pub fn apply_lane_control(&self, ctrl: LaneControl) -> Result<(), String> {
        match ctrl {
            LaneControl::ReloadManifest {
                shard_id,
                manifest_chunk_id,
                manifest_gen,
            } => {
                let st = unsafe { self.get_mut() };
                st.apply_reload_manifest(shard_id, manifest_chunk_id, manifest_gen)
            }
            LaneControl::AutoSplit {
                shard_id,
                split_key,
            } => match handle_split(self, shard_id, split_key, 0) {
                RpcResponse::Error(e) => Err(e.message),
                _ => Ok(()),
            },
            LaneControl::ApplyOutboxLocal {
                target_shard_id,
                source_shard_id,
                entries,
            } => match handle_outbox_apply(self, target_shard_id, source_shard_id, entries) {
                RpcResponse::Error(e) => Err(e.message),
                _ => Ok(()),
            },
        }
    }

    /// Run deadline and authentication/authorization checks for `req` without
    /// executing it (e.g. before flipping node-level `draining`/`ready` state for
    /// `RpcRequest::Drain`).
    pub fn authorize_request(
        &self,
        req: &RpcRequest,
        deadline_ms: u64,
        auth_token: &[u8],
    ) -> Result<(), RpcResponse> {
        let st = unsafe { self.get_mut() };
        let now = now_ms();
        let (req_id, req_shard_id) = request_id_and_shard(req);
        if deadline_ms > 0 && now > deadline_ms {
            st.metrics.inc_counter(M_CTR_DEADLINE_EXCEEDED);
            return Err(rpc_err(
                ErrorCode::Overloaded,
                "request deadline exceeded",
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            ));
        }
        if !matches!(req, RpcRequest::Health) {
            let action = action_for_request(req);
            st.check_auth(auth_token, action, req_id, req_shard_id, now)?;
        }
        Ok(())
    }

    /// Execute a single RPC envelope without blocking on background replies.
    ///
    /// For `RpcRequest::TempPin` (after auth, deadline, and lease checks), returns
    /// [`LaneStepOutcome::OffloadBg`] so the fiber runtime can push it onto an
    /// `rtrb` offload ring and resume cooperatively on completion.
    pub fn handle_request_with_bg_offload(
        &self,
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: &[u8],
    ) -> LaneStepOutcome {
        let req_start = Instant::now();
        let (fiber_id, ts_us) = unsafe {
            let st = self.get_mut();
            let id = st.next_fiber_id;
            st.next_fiber_id = st.next_fiber_id.saturating_add(1);
            st.cached_ts_us = st.started_at.elapsed().as_micros() as u64;
            (id, st.cached_ts_us)
        };
        let outcome = dispatch_request_inner(self, fiber_id, req, deadline_ms, auth_token, true);
        let latency_us = req_start.elapsed().as_micros() as u64;
        unsafe {
            let st = self.get_mut();
            st.cached_ts_us = ts_us.saturating_add(latency_us);
            st.metrics.inc_counter(M_CTR_REQUESTS);
            if matches!(outcome, LaneStepOutcome::Done(RpcResponse::Error(_))) {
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
        outcome
    }

    /// Execute a single RPC with default envelope metadata (no deadline, empty token).
    pub fn handle_request(&self, req: RpcRequest) -> RpcResponse {
        self.handle_request_with_envelope(req, 0, &[])
    }

    /// Execute a single RPC envelope synchronously on this lane thread.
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
        let resp = dispatch_request_sync(self, fiber_id, req, deadline_ms, auth_token);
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
        let reaped_any = {
            let st = unsafe { self.get_mut() };
            let expired = st.tx_table.take_expired(now);
            let any = !expired.is_empty();
            for tx in expired {
                if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
                    let _ = shard.db.execute("ROLLBACK");
                    let _ = shard.db.engine.rollback();
                    shard.lock.release();
                }
            }
            if st.reqs_since_metrics_flush > 0 {
                st.metrics.flush_to_shared();
                st.reqs_since_metrics_flush = 0;
            }
            any
        };
        if reaped_any {
            self.apply_pending_reloads();
        }
    }

    /// Flush all open shards and seal their WAL chunks on this lane (used by `Drain` & shutdown).
    pub fn drain_shards(&self) -> (u32, bool) {
        let st = unsafe { self.get_mut() };
        if st.open_shards.shards.is_empty() && st.tx_table.entries.is_empty() {
            return (0, true);
        }
        for tx in st.tx_table.remove_all() {
            if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
                let _ = shard.db.execute("ROLLBACK");
                let _ = shard.db.engine.rollback();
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
            if let Some(rec) = st.shard_zero.get_shard(sid) {
                if rec.owner_node_id != st.node_id {
                    continue;
                }
            }
            match st.flush_shard(sid) {
                Ok(()) => {
                    drained = drained.saturating_add(1);
                    let manifest_cid = st
                        .shard_zero
                        .get_shard(sid)
                        .map(|r| r.manifest_chunk_id)
                        .unwrap_or(0);
                    let mut sealed_any = false;
                    if manifest_cid != 0 && st.cluster_store.seal_chunk_opt(manifest_cid, epoch).is_ok()
                    {
                        sealed_any = true;
                    }
                    if let Some(shard) = st.open_shards.shards.get(&sid) {
                        if let Ok(n) = shard.wal_sink.seal_all_segments() {
                            if n > 0 {
                                sealed_any = true;
                            }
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

fn dispatch_request_sync(
    lane: &LaneState,
    fiber_id: u64,
    req: RpcRequest,
    deadline_ms: u64,
    auth_token: &[u8],
) -> RpcResponse {
    match dispatch_request_inner(lane, fiber_id, req, deadline_ms, auth_token, false) {
        LaneStepOutcome::Done(resp) => resp,
        LaneStepOutcome::OffloadBg(_) => rpc_err(
            ErrorCode::IoError,
            "unexpected non-blocking bg offload in synchronous dispatch",
            0,
            0,
            String::new(),
        ),
    }
}

fn dispatch_request_inner(
    lane: &LaneState,
    fiber_id: u64,
    req: RpcRequest,
    deadline_ms: u64,
    auth_token: &[u8],
    allow_bg_offload: bool,
) -> LaneStepOutcome {
    let st = unsafe { lane.get_mut() };
    let now = now_ms();
    let (req_id, req_shard_id) = request_id_and_shard(&req);

    // 1. Deadline check before any work.
    if deadline_ms > 0 && now > deadline_ms {
        st.metrics.inc_counter(M_CTR_DEADLINE_EXCEEDED);
        return LaneStepOutcome::Done(rpc_err(
            ErrorCode::Overloaded,
            "request deadline exceeded",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        ));
    }

    // 2. Authentication & authorization via lane-local LaneAuthCache.
    if !matches!(req, RpcRequest::Health) {
        let action = action_for_request(&req);
        if let Err(err_resp) = st.check_auth(auth_token, action, req_id, req_shard_id, now) {
            return LaneStepOutcome::Done(err_resp);
        }
    }

    // Reap any expired interactive transactions before handling the request.
    lane.reap_expired_txs();

    let resp = match req {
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
        } => {
            if allow_bg_offload {
                if let Err(resp) = st.check_lease_valid() {
                    return LaneStepOutcome::Done(resp);
                }
                let effective_ttl = if ttl_ms == 0 {
                    DEFAULT_TEMP_PIN_TTL_MS
                } else {
                    ttl_ms
                }
                .min(MAX_TEMP_PIN_TTL_MS);
                let expires_at_ms = now.saturating_add(effective_ttl);
                return LaneStepOutcome::OffloadBg(BgJob::TempPin {
                    target_hash,
                    ttl_ms: effective_ttl,
                    expires_at_ms,
                    reply: None,
                });
            }
            handle_temp_pin(lane, target_hash, ttl_ms, request_id)
        }
        RpcRequest::SyncRoutes {
            since_route_epoch,
            limit,
        } => handle_sync_routes(lane, since_route_epoch, limit),
        RpcRequest::Health => handle_health(lane),
        RpcRequest::Drain { timeout_ms: _ } => {
            let (drained_shards, ok) = lane.drain_shards();
            RpcResponse::Drain { drained_shards, ok }
        }
    };
    LaneStepOutcome::Done(resp)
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

    fn shard_manifest_chunk_id(
        shard_id: u64,
        node_id: u64,
        manifest_gen: u64,
    ) -> Result<u128, String> {
        checked_shard_manifest_chunk_id(shard_id, node_id, manifest_gen)
    }

    fn flush_shard(&mut self, shard_id: u64) -> Result<(), String> {
        let _ = self.flush_shard_with_bytes(shard_id)?;
        Ok(())
    }

    fn flush_shard_with_bytes(&mut self, shard_id: u64) -> Result<u64, String> {
        const MAX_CAS_RETRIES: usize = 8;

        let initial_meta = self.shard_zero.get_shard(shard_id);
        if let Some(ref rec) = initial_meta {
            if rec.owner_node_id != self.node_id {
                return Err(format!(
                    "shard {shard_id} flush fenced out: owned by node {}, not {}",
                    rec.owner_node_id, self.node_id
                ));
            }
            if rec.state == "split" {
                return Err(format!("shard {shard_id} flush fenced out: shard is split"));
            }
        }
        let expected_epoch = initial_meta.as_ref().map(|r| r.host_lease_epoch);

        let store = Arc::clone(&self.cluster_store);
        let mut next_sst_cid = self.next_sst_chunk_id;
        let (flushed_bytes, checkpoint_lsn, size_bytes) = {
            let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
                return Ok(0);
            };
            // Flush any queued WAL frames before flushing memtables to SSTs.
            let _ = shard.wal_sink.flush_group()?;
            let fb = shard.flush_all_memtables(store.as_ref(), &mut next_sst_cid)?;
            shard.recompute_approx_bytes();
            (fb, shard.next_lsn, shard.approx_bytes)
        };
        self.next_sst_chunk_id = next_sst_cid;

        let mut last_err = None;
        for attempt in 0..MAX_CAS_RETRIES {
            let shard_meta = self.shard_zero.get_shard(shard_id);
            if let Some(ref rec) = shard_meta {
                if rec.owner_node_id != self.node_id {
                    return Err(format!(
                        "shard {shard_id} flush fenced out: owned by node {}, not {}",
                        rec.owner_node_id, self.node_id
                    ));
                }
                if rec.state == "split" {
                    return Err(format!("shard {shard_id} flush fenced out: shard is split"));
                }
                if let Some(exp) = expected_epoch {
                    if rec.host_lease_epoch != exp {
                        return Err(format!(
                            "shard {shard_id} flush fenced out: lease epoch changed ({exp} -> {})",
                            rec.host_lease_epoch
                        ));
                    }
                }
            }
            let expected_manifest_gen = shard_meta.as_ref().map(|r| r.manifest_gen).unwrap_or(0);
            let next_gen = expected_manifest_gen.saturating_add(1);
            let chunk_id = Self::shard_manifest_chunk_id(shard_id, self.node_id, next_gen)?;

            let (bytes, rebased_manifest, eff_size_bytes) = {
                let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
                    return Ok(flushed_bytes);
                };
                if attempt == 0 {
                    let manifest_bytes = shard
                        .db
                        .engine
                        .manifest_bytes()
                        .map_err(|e| format!("encode shard {shard_id} LsmManifest: {e}"))?;
                    (manifest_bytes, None, size_bytes)
                } else {
                    let win_cid = shard_meta.as_ref().map(|r| r.manifest_chunk_id).unwrap_or(0);
                    let mut base = if win_cid != 0 {
                        match self.cluster_store.get_chunk(win_cid)? {
                            Some(raw) => LsmManifest::decode(&raw)
                                .map_err(|e| format!("decode shard {shard_id} winning LsmManifest: {e}"))?,
                            None => {
                                return Err(format!(
                                    "shard {shard_id} winning manifest chunk {win_cid:#x} missing during flush rebase"
                                ));
                            }
                        }
                    } else {
                        let num_levels = shard
                            .db
                            .engine
                            .with_lsm(|l| l.config().num_levels)
                            .unwrap_or(4)
                            .max(1);
                        LsmManifest::new(num_levels)
                    };
                    for cf_id in &shard.uncommitted_dropped_cfs {
                        base.drop_cf(*cf_id);
                    }
                    let mut present: std::collections::HashSet<u128> =
                        base.all_live_chunk_ids_128().into_iter().collect();
                    for (cf_id, meta) in &shard.uncommitted_ssts {
                        if shard.uncommitted_dropped_cfs.contains(cf_id) {
                            continue;
                        }
                        let cid = meta.chunk_id_128();
                        if present.insert(cid) {
                            base.cf_levels_mut(*cf_id, 1)[0].push(meta.clone());
                        }
                    }
                    base.wal_checkpoint_lsn = base.wal_checkpoint_lsn.max(checkpoint_lsn);
                    let encoded = base.encode();
                    let sz = base
                        .iter_all_ssts()
                        .map(|m| m.size_bytes)
                        .fold(0u64, u64::saturating_add)
                        .max(size_bytes);
                    (encoded, Some(base), sz)
                }
            };

            self.cluster_store.put_chunk(chunk_id, bytes)?;
            if let Some(epoch) = expected_epoch {
                let updated = match self.shard_zero.update_shard_manifest_fenced(
                    shard_id,
                    self.node_id,
                    epoch,
                    expected_manifest_gen,
                    chunk_id,
                    eff_size_bytes,
                ) {
                    Ok(ok) => ok,
                    Err(e) => {
                        let _ = self.cluster_store.delete_chunk(chunk_id);
                        return Err(e);
                    }
                };
                if !updated {
                    let _ = self.cluster_store.delete_chunk(chunk_id);
                    last_err = Some(format!(
                        "shard {shard_id} manifest update fenced out (node {} epoch {epoch})",
                        self.node_id
                    ));
                    continue;
                }
            }

            if let Some(shard) = self.open_shards.shards.get_mut(&shard_id) {
                if let Some(manifest) = rebased_manifest {
                    shard
                        .db
                        .engine
                        .replace_manifest_preserve_memtables(manifest)
                        .map_err(|e| e.to_string())?;
                    shard.recompute_approx_bytes();
                }
                shard.uncommitted_ssts.clear();
                shard.uncommitted_dropped_cfs.clear();
                let _ = shard.wal_sink.seal_active_segment();
                shard.dirty = false;
            }
            let _ = self.bg_tx.push(BgJob::ShardFlushed {
                shard_id,
                manifest_chunk_id: chunk_id,
                size_bytes: eff_size_bytes,
            });
            return Ok(flushed_bytes);
        }
        Err(last_err.unwrap_or_else(|| {
            format!(
                "shard {shard_id} manifest update exceeded CAS rebase retries (node {})",
                self.node_id
            )
        }))
    }

    fn ensure_shard_open(&mut self, shard_id: u64, group_id: u64) -> Result<&mut ShardState, String> {
        self.ensure_shard_open_ex(shard_id, group_id, None)
    }

    fn ensure_shard_open_ex(
        &mut self,
        shard_id: u64,
        group_id: u64,
        exclude_gddl_from: Option<u64>,
    ) -> Result<&mut ShardState, String> {
        if self.open_shards.contains(shard_id) {
            return Ok(self.open_shards.get_mut(shard_id).expect("shard open"));
        }
        while let Some(victim_id) = self.open_shards.pick_victim(shard_id) {
            self.flush_shard(victim_id)?;
            let _ = self.open_shards.remove(victim_id);
        }

        let shard_rec = self.shard_zero.get_shard(shard_id);
        let manifest_cid = shard_rec.as_ref().map(|r| r.manifest_chunk_id).unwrap_or(0);
        let log_manifest_cid = shard_rec
            .as_ref()
            .map(|r| r.log_manifest_chunk_id)
            .filter(|&c| c != 0)
            .or_else(|| {
                self.shard_zero
                    .log_manifest_store()
                    .get(shard_id)
                    .map(|p| p.chunk_id)
            })
            .unwrap_or(0);

        let mut shard = ShardState::open_new(
            shard_id,
            group_id,
            self.pool_id,
            self.node_id,
            self.lease_status.epoch(),
            self.max_wal_segment_bytes,
            self.lsm_config(),
            self.dedupe_ring_cap,
            Arc::clone(&self.cluster_store),
            self.shard_zero.clone(),
        )?;

        // Attach this lane's shared LaneBlockCache before any manifest install or reads.
        let shared_bc = self.block_cache.clone();
        let _ = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| lsm.set_shared_block_cache(shared_bc));

        // 1. Install binary LsmManifest if present.
        let mut checkpoint_lsn = 0u64;
        if manifest_cid != 0 {
            if let Some(bytes) = self.cluster_store.get_chunk(manifest_cid)? {
                let manifest = LsmManifest::decode(&bytes)
                    .map_err(|e| format!("decode shard {shard_id} LsmManifest: {e}"))?;
                checkpoint_lsn = manifest.wal_checkpoint_lsn;
                shard.next_lsn = shard.next_lsn.max(checkpoint_lsn.saturating_add(1));
                shard
                    .db
                    .engine
                    .install_manifest(manifest)
                    .map_err(|e| e.to_string())?;
                // Re-attach shared LaneBlockCache after install_manifest replaces LsmEngine.
                let shared_bc = self.block_cache.clone();
                let _ = shard
                    .db
                    .engine
                    .with_lsm_mut_no_bump(|lsm| lsm.set_shared_block_cache(shared_bc));
            }
        }

        // 2. Load morze-log manifest and replay all segments with records >= checkpoint_lsn.
        if log_manifest_cid != 0 {
            if let Some(lm_bytes) = self.cluster_store.get_chunk(log_manifest_cid)? {
                let log_manifest = decode_log_manifest(&lm_bytes)
                    .map_err(|e| format!("decode shard {shard_id} LogManifest: {e}"))?;
                let mut frames: Vec<Vec<u8>> = Vec::new();
                let mut next_log_lsn = log_manifest.trimmed_lsn.max(1);
                for seg in &log_manifest.segments {
                    if let Some(seg_bytes) = self.cluster_store.get_chunk(seg.chunk_id)? {
                        let (recs, _valid_len) = decode_log_stream(&seg_bytes);
                        for rec in recs {
                            next_log_lsn = next_log_lsn.max(rec.lsn.saturating_add(1));
                            frames.push(rec.payload);
                        }
                    }
                }
                if !frames.is_empty() {
                    let frame_refs: Vec<&[u8]> = frames.iter().map(|f| f.as_slice()).collect();
                    let (summary, dedupe_entries) = shard
                        .db
                        .engine
                        .replay_wal_with_dedupe(&frame_refs, checkpoint_lsn, true)
                        .map_err(|e| format!("replay wal shard {shard_id}: {e}"))?;
                    shard.next_lsn = shard.next_lsn.max(summary.last_tx_seq.saturating_add(1));
                    for entry in dedupe_entries {
                        let resp = match entry.response_kind {
                            RESP_EXEC_BATCH => RpcResponse::ExecBatch {
                                results: Vec::new(),
                                tx_seq: entry.tx_seq,
                            },
                            RESP_TX_COMMIT => RpcResponse::TxCommit {
                                committed_seq: entry.tx_seq,
                            },
                            RESP_DDL => RpcResponse::Ddl {
                                schema_version: entry.rows_affected,
                            },
                            _ => RpcResponse::Exec {
                                rows_affected: entry.rows_affected,
                                last_insert_rowid: 0,
                            },
                        };
                        shard.dedupe.insert(entry.request_id, resp);
                    }
                    // Also rehydrate DedupeRing headers for frames already captured in
                    // SST checkpoints (tx_seq <= checkpoint_lsn) without re-applying LSM ops.
                    for frame in &frames {
                        if let Ok(batch) = decode_batch_ref(frame) {
                            shard.next_lsn =
                                shard.next_lsn.max(batch.tx_seq.saturating_add(1));
                            if batch.request_id != 0 {
                                let resp = match batch.response_kind {
                                    RESP_EXEC_BATCH => RpcResponse::ExecBatch {
                                        results: Vec::new(),
                                        tx_seq: batch.tx_seq,
                                    },
                                    RESP_TX_COMMIT => RpcResponse::TxCommit {
                                        committed_seq: batch.tx_seq,
                                    },
                                    RESP_DDL => RpcResponse::Ddl {
                                        schema_version: batch.rows_affected,
                                    },
                                    _ => RpcResponse::Exec {
                                        rows_affected: batch.rows_affected,
                                        last_insert_rowid: 0,
                                    },
                                };
                                shard.dedupe.insert(batch.request_id, resp);
                            }
                        }
                    }
                }
                let lm_gen = self
                    .shard_zero
                    .log_manifest_store()
                    .get(shard_id)
                    .map(|p| p.generation)
                    .unwrap_or(1);
                // Mark restored segments sealed only after sealing succeeds on the store.
                let mut restored_manifest = log_manifest;
                for seg in &mut restored_manifest.segments {
                    if !seg.sealed {
                        let sealed_len = self
                            .cluster_store
                            .seal_chunk_opt(seg.chunk_id, self.lease_status.epoch().max(1))?
                            .unwrap_or(seg.byte_len);
                        seg.byte_len = sealed_len;
                        seg.sealed = true;
                    }
                }
                let synced_lsn = shard.next_lsn.max(next_log_lsn);
                shard
                    .wal_sink
                    .restore_manifest(restored_manifest, lm_gen, log_manifest_cid, synced_lsn);
            }
        }

        // 3. Rebuild sqlite_schema, Catalog, watermarks, outbox ring, pins, LSN from SYS_META_CF_ID.
        shard.sync_meta_from_lsm()?;
        // 4. Catch up any group DDLs added to ShardZero while this shard was closed.
        shard.catch_up_group_ddls(&self.shard_zero, exclude_gddl_from)?;
        // 5. Wire live TableMeta::to_binding mappings onto turso_core rootpages.
        sync_table_bindings(&mut shard)?;
        shard.recompute_approx_bytes();
        self.committed_seq = self.committed_seq.max(shard.next_lsn);

        self.open_shards.insert(shard);
        Ok(self.open_shards.get_mut(shard_id).expect("just inserted"))
    }

    fn pick_largest_dirty_unlocked_shard(&self) -> Option<u64> {
        self.open_shards
            .shards
            .iter()
            .filter(|(_, s)| s.dirty && !s.lock.locked)
            .max_by_key(|(_, s)| s.estimate_memtable_bytes())
            .map(|(&sid, _)| sid)
    }

    fn enforce_memtable_budget_inner(&mut self) -> Result<Option<u64>, String> {
        if self.open_shards.total_memtable_bytes() <= self.memtable_budget_bytes {
            return Ok(None);
        }
        let Some(victim_sid) = self.pick_largest_dirty_unlocked_shard() else {
            return Ok(None);
        };
        self.flush_shard(victim_sid)?;
        let _ = self.bg_tx.push(BgJob::Compact {
            shard_id: victim_sid,
            cf_id: None,
            force_rewrite_clamped: false,
        });
        Ok(Some(victim_sid))
    }

    fn apply_reload_manifest(
        &mut self,
        shard_id: u64,
        manifest_chunk_id: u128,
        manifest_gen: u64,
    ) -> Result<(), String> {
        if let Some(rec) = self.shard_zero.get_shard(shard_id) {
            if rec.manifest_gen > manifest_gen {
                return Ok(());
            }
        }
        let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
            return Ok(());
        };
        if shard.lock.locked {
            let replace = match shard.pending_reload {
                Some((_, existing_gen)) => manifest_gen >= existing_gen,
                None => true,
            };
            if replace {
                shard.pending_reload = Some((manifest_chunk_id, manifest_gen));
            }
            return Ok(());
        }
        let Some(bytes) = self.cluster_store.get_chunk(manifest_chunk_id)? else {
            return Ok(());
        };
        let mut manifest = LsmManifest::decode(&bytes)
            .map_err(|e| format!("decode shard {shard_id} LsmManifest: {e}"))?;
        let local_checkpoint_lsn = shard
            .db
            .engine
            .with_lsm(|lsm| lsm.manifest().wal_checkpoint_lsn)
            .unwrap_or(0);
        for cf_id in &shard.uncommitted_dropped_cfs {
            manifest.drop_cf(*cf_id);
        }
        if !shard.uncommitted_ssts.is_empty() {
            let mut present: std::collections::HashSet<u128> =
                manifest.all_live_chunk_ids_128().into_iter().collect();
            for (cf_id, meta) in &shard.uncommitted_ssts {
                if shard.uncommitted_dropped_cfs.contains(cf_id) {
                    continue;
                }
                if present.insert(meta.chunk_id_128()) {
                    manifest.cf_levels_mut(*cf_id, 1)[0].push(meta.clone());
                }
            }
        }
        manifest.wal_checkpoint_lsn = manifest.wal_checkpoint_lsn.max(local_checkpoint_lsn);
        let checkpoint_lsn = manifest.wal_checkpoint_lsn;
        shard
            .db
            .engine
            .replace_manifest_preserve_memtables(manifest)
            .map_err(|e| e.to_string())?;
        shard.next_lsn = shard.next_lsn.max(checkpoint_lsn.saturating_add(1));
        shard.recompute_approx_bytes();
        sync_table_bindings(shard)?;
        Ok(())
    }

    fn maybe_hint_bg(&mut self, shard_id: u64) {
        if let Err(e) = self.enforce_memtable_budget_inner() {
            self.logger.warn(
                self.cached_ts_us,
                TAG_COMPACT,
                0,
                shard_id,
                ErrorCode::IoError as i64,
                0,
                &format!("memtable budget flush failed: {e}"),
            );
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
            shard0.db.execute(&sql).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

fn handle_exec(
    lane: &LaneState,
    _fiber_id: u64,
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
    let base_committed_seq = st.committed_seq;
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
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    if has_top_level_tx_control(&sql) {
        shard.lock.release();
        return rpc_err(
            ErrorCode::SqlError,
            "explicit transaction control statements (BEGIN/COMMIT/ROLLBACK/END) are not allowed in Exec",
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let prev_ddl_len = shard.ddl_log.len();
    let prev_next_ddl_seq = shard.next_ddl_seq;
    let prev_approx = shard.approx_bytes;
    let has_outbox = contains_ascii_ci(&sql, b"morze_ref_outbox");
    let tx_seq = base_committed_seq.max(shard.next_lsn);
    let _ = shard.db.engine.set_next_tx_seq(tx_seq);
    shard
        .db
        .engine
        .set_pending_commit_meta_with_kind(request_id, 0, RESP_EXEC);
    if has_outbox {
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
    }

    if let Err(e) = shard.db.execute("BEGIN") {
        shard.lock.release();
        return rpc_err(
            ErrorCode::SqlError,
            format!("BEGIN failed: {e}"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let exec_res = exec_sql_on_shard_bound(shard, &sql, &params, false, max_vm_steps);
    let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
    let elapsed_us = t0.elapsed().as_micros() as u64;
    let (resp, committed_frames, new_committed_seq) = match exec_res {
        Ok((rows_affected, last_insert_rowid)) => {
            let next_lsn = tx_seq.saturating_add(1);
            let _ = shard.db.engine.stage_system_put(
                SYS_META_CF_ID,
                SYS_KEY_NEXT_LSN.to_vec(),
                next_lsn.to_be_bytes().to_vec(),
            );
            shard
                .db
                .engine
                .set_pending_commit_meta_with_kind(request_id, rows_affected, RESP_EXEC);
            if has_outbox {
                shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
            }
            if let Err(e) = shard.db.execute("COMMIT") {
                let _ = shard.db.execute("ROLLBACK");
                let _ = shard.db.engine.rollback();
                shard.ddl_log.truncate(prev_ddl_len);
                shard.next_ddl_seq = prev_next_ddl_seq;
                shard.approx_bytes = prev_approx;
                shard.lock.release();
                let msg = e.to_string();
                let code = if msg.contains("wal") || msg.contains("append") || msg.contains("sealed") {
                    ErrorCode::IoError
                } else {
                    ErrorCode::SqlError
                };
                let err_resp = rpc_err(
                    code,
                    msg,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
                st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec");
                return err_resp;
            }
            let committed_frames = shard.wal_sink.take_frames_committed();
            shard.next_lsn = shard.next_lsn.max(next_lsn);
            shard.dirty = true;
            shard.lock.release();
            let r = RpcResponse::Exec {
                rows_affected,
                last_insert_rowid,
            };
            shard.dedupe.insert(request_id, r.clone());
            (r, committed_frames, Some(next_lsn))
        }
        Err(e) => {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.ddl_log.truncate(prev_ddl_len);
            shard.next_ddl_seq = prev_next_ddl_seq;
            shard.approx_bytes = prev_approx;
            shard.lock.release();
            (
                rpc_err(
                    ErrorCode::SqlError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                ),
                0,
                None,
            )
        }
    };
    st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec");
    for _ in 0..cache_hits {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
    }
    for _ in 0..cache_misses {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
    }
    for _ in 0..committed_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    if let Some(next_lsn) = new_committed_seq {
        st.committed_seq = st.committed_seq.max(next_lsn);
        st.maybe_hint_bg(shard_id);
    }
    resp
}

fn handle_exec_batch(
    lane: &LaneState,
    _fiber_id: u64,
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
    let base_committed_seq = st.committed_seq;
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
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    if let Err(e) = shard.db.execute("BEGIN") {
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
    let mut has_outbox = false;

    for stmt in &statements {
        if contains_ascii_ci(&stmt.sql, b"morze_ref_outbox") {
            has_outbox = true;
        }
        match execute_bound_cached(
            &shard.db,
            &mut shard.stmt_cache,
            &stmt.sql,
            &stmt.params,
            max_vm_steps,
        ) {
            Ok(()) => {
                total_rows = total_rows.saturating_add(1);
                results.push(BatchStmtResult {
                    rows_affected: 1,
                    last_insert_rowid: 0,
                });
            }
            Err(e) => {
                let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
                let _ = shard.db.execute("ROLLBACK");
                let _ = shard.db.engine.rollback();
                shard.lock.release();
                for _ in 0..cache_hits {
                    st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
                }
                for _ in 0..cache_misses {
                    st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
                }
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
    let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();

    let elapsed_us = t0.elapsed().as_micros() as u64;
    let tx_seq = base_committed_seq.max(shard.next_lsn);
    let next_lsn = tx_seq.saturating_add(1);
    let _ = shard.db.engine.set_next_tx_seq(tx_seq);
    let _ = shard.db.engine.stage_system_put(
        SYS_META_CF_ID,
        SYS_KEY_NEXT_LSN.to_vec(),
        next_lsn.to_be_bytes().to_vec(),
    );
    shard
        .db
        .engine
        .set_pending_commit_meta_with_kind(request_id, total_rows, RESP_EXEC_BATCH);
    if has_outbox {
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
    }
    if let Err(e) = shard.db.execute("COMMIT") {
        let _ = shard.db.execute("ROLLBACK");
        let _ = shard.db.engine.rollback();
        shard.lock.release();
        return rpc_err(
            ErrorCode::IoError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let committed_frames = shard.wal_sink.take_frames_committed();
    shard.next_lsn = shard.next_lsn.max(next_lsn);
    shard.dirty = true;
    shard.lock.release();
    let resp = RpcResponse::ExecBatch { results, tx_seq };
    shard.dedupe.insert(request_id, resp.clone());
    st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec_batch");
    for _ in 0..cache_hits {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
    }
    for _ in 0..cache_misses {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
    }
    for _ in 0..committed_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    st.committed_seq = st.committed_seq.max(next_lsn);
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
    let res = query_bound_with_columns_cached(
        &shard.db,
        &mut shard.stmt_cache,
        &sql,
        &params,
        max_vm_steps,
    );
    let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
    for _ in 0..cache_hits {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
    }
    for _ in 0..cache_misses {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
    }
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
    _fiber_id: u64,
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
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} busy with another transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(e) = shard.db.execute("BEGIN") {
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
                let _ = shard.db.execute("ROLLBACK");
                let _ = shard.db.engine.rollback();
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
        if let Err(e) = shard.db.execute(&s) {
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
        let res = query_bound_with_columns_cached(
            &shard.db,
            &mut shard.stmt_cache,
            trimmed,
            &params,
            max_vm_steps,
        );
        let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
        for _ in 0..cache_hits {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
        }
        for _ in 0..cache_misses {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
        }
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
        let res = execute_bound_cached(
            &shard.db,
            &mut shard.stmt_cache,
            trimmed,
            &params,
            max_vm_steps,
        );
        let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
        for _ in 0..cache_hits {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
        }
        for _ in 0..cache_misses {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
        }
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
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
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
    let next_lsn = seq.saturating_add(1);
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
        .any(|s| contains_ascii_ci(s, b"morze_ref_outbox"));
    let shard = st.open_shards.get_mut(shard_id).expect("shard open");
    let _ = shard.db.engine.set_next_tx_seq(seq);
    let _ = shard.db.engine.stage_system_put(
        SYS_META_CF_ID,
        SYS_KEY_NEXT_LSN.to_vec(),
        next_lsn.to_be_bytes().to_vec(),
    );
    shard
        .db
        .engine
        .set_pending_commit_meta_with_kind(request_id, rows_affected, RESP_TX_COMMIT);
    if has_outbox {
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
    }
    let res = shard.db.execute("COMMIT");
    match res {
        Ok(()) => {
            let committed_frames = shard.wal_sink.take_frames_committed();
            for _ in 0..committed_frames {
                st.metrics.inc_counter(M_CTR_WAL_COMMITS);
            }
            shard.next_lsn = shard.next_lsn.max(next_lsn);
            shard.dirty = true;
            shard.lock.release();
            let resp = RpcResponse::TxCommit { committed_seq: seq };
            shard.dedupe.insert(request_id, resp.clone());
            st.committed_seq = st.committed_seq.max(next_lsn);
            resp
        }
        Err(e) => {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.lock.release();
            rpc_err(
                ErrorCode::IoError,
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
        let _ = shard.db.execute("ROLLBACK");
        let _ = shard.db.engine.rollback();
        shard.lock.release();
    }
    lane.apply_pending_reloads();
    RpcResponse::TxRollback
}

fn handle_ddl(lane: &LaneState, group_name: String, ddl_sql: String, request_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    if has_top_level_tx_control(&ddl_sql) {
        return rpc_err(
            ErrorCode::SqlError,
            "explicit transaction control statements (BEGIN/COMMIT/ROLLBACK/END) are not allowed in Ddl",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let strategy = match parse_statements(&ddl_sql) {
        Ok(stmts) => stmts
            .iter()
            .find_map(|s| match s {
                MorzeStmt::CreateTableGroup(g) => Some(format!("{:?}", g.strategy)),
                _ => None,
            })
            .unwrap_or_else(|| "Hash".to_string()),
        Err(e) => {
            return rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };

    // Check existing table group shards owned by this lane for a cached
    // request_id or lock contention BEFORE calling register_table_group so
    // retried/conflicted DDLs do not append duplicate ddl_history entries.
    if request_id != 0 {
        if let Some(existing_group) = st
            .shard_zero
            .table_groups()
            .into_iter()
            .find(|g| g.group_name == group_name)
        {
            let existing_sids: Vec<u64> = st
                .shard_zero
                .all_shard_ids()
                .into_iter()
                .filter_map(|sid| st.shard_zero.get_shard(sid))
                .filter(|r| {
                    r.shard_id != 0
                        && r.state != "split"
                        && r.group_id == existing_group.group_id
                        && r.owner_node_id == st.node_id
                        && r.owner_lane == st._lane_idx as u16
                })
                .map(|r| r.shard_id)
                .collect();
            for sid in existing_sids {
                if let Some(shard) = st.open_shards.get_mut(sid) {
                    if let Some(cached) = shard.dedupe.get(request_id) {
                        return cached;
                    }
                    if shard.lock.locked {
                        return rpc_err(
                            ErrorCode::Overloaded,
                            format!("shard {sid} locked by active transaction"),
                            st.shard_zero.latest_route_epoch(),
                            st.node_id,
                            st.owner_addr.clone(),
                        );
                    }
                }
            }
        }
    }

    let (group_rec, group_ddl_seq) = st
        .shard_zero
        .register_table_group_with_seq(&group_name, &strategy, &ddl_sql);

    // Propagate DDL only to active shards belonging to this table group owned by this node AND lane.
    let mut target_shard_ids: Vec<(u64, u64)> = st
        .shard_zero
        .all_shard_ids()
        .into_iter()
        .filter_map(|sid| st.shard_zero.get_shard(sid))
        .filter(|r| {
            r.shard_id != 0
                && r.state != "split"
                && r.group_id == group_rec.group_id
                && r.owner_node_id == st.node_id
                && r.owner_lane == st._lane_idx as u16
        })
        .map(|r| (r.shard_id, r.group_id))
        .collect();

    if target_shard_ids.is_empty() {
        let fallback_id = 1u64;
        let shard_rec = st.shard_zero.ensure_shard(
            fallback_id,
            group_rec.group_id,
            st.node_id,
            &st.owner_addr,
            st.lease_status.epoch(),
        );
        st.shard_zero
            .set_owner_lane(fallback_id, st.owner_lane_for(fallback_id));
        target_shard_ids.push((shard_rec.shard_id, shard_rec.group_id));
    }

    let max_vm_steps = st.max_vm_steps;
    let base_committed_seq = st.committed_seq;
    let resp = RpcResponse::Ddl {
        schema_version: group_rec.schema_version,
    };
    let mut total_wal_frames = 0u64;
    let mut max_next_lsn = base_committed_seq;
    for (sid, gid) in target_shard_ids {
        let shard = match st.ensure_shard_open_ex(
            sid,
            gid,
            if group_ddl_seq > 0 {
                Some(group_ddl_seq)
            } else {
                None
            },
        ) {
            Ok(s) => s,
            Err(e) => {
                if total_wal_frames == 0 {
                    st.shard_zero
                        .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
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
        if let Some(cached) = shard.dedupe.get(request_id) {
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            return cached;
        }
        if !shard.lock.try_acquire() {
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            return rpc_err(
                ErrorCode::Overloaded,
                format!("shard {sid} locked by active transaction"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        let prev_ddl_len = shard.ddl_log.len();
        let prev_next_ddl_seq = shard.next_ddl_seq;
        let prev_gddl_seq = shard.last_group_ddl_seq;
        let prev_dropped_cfs = shard.uncommitted_dropped_cfs.clone();
        let prev_uncommitted_ssts = shard.uncommitted_ssts.clone();
        let prev_catalog = shard.catalog.clone();
        if let Err(e) = shard.db.execute("BEGIN") {
            shard.lock.release();
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            return rpc_err(
                ErrorCode::SqlError,
                format!("BEGIN failed: {e}"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        if let Err(e) = exec_sql_on_shard_bound(shard, &ddl_sql, &[], true, max_vm_steps) {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.ddl_log.truncate(prev_ddl_len);
            shard.next_ddl_seq = prev_next_ddl_seq;
            shard.last_group_ddl_seq = prev_gddl_seq;
            shard.uncommitted_dropped_cfs = prev_dropped_cfs;
            shard.uncommitted_ssts = prev_uncommitted_ssts;
            shard.catalog = prev_catalog;
            shard.lock.release();
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            return rpc_err(
                ErrorCode::SqlError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        if group_ddl_seq > 0 {
            let _ = shard.db.engine.stage_system_put(
                SYS_META_CF_ID,
                SYS_KEY_GROUP_DDL_SEQ.to_vec(),
                group_ddl_seq.to_be_bytes().to_vec(),
            );
            shard.last_group_ddl_seq = shard.last_group_ddl_seq.max(group_ddl_seq);
        }
        let tx_seq = max_next_lsn.max(shard.next_lsn);
        let next_lsn = tx_seq.saturating_add(1);
        let _ = shard.db.engine.set_next_tx_seq(tx_seq);
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            SYS_KEY_NEXT_LSN.to_vec(),
            next_lsn.to_be_bytes().to_vec(),
        );
        shard
            .db
            .engine
            .set_pending_commit_meta_with_kind(request_id, group_rec.schema_version, RESP_DDL);
        if let Err(e) = shard.db.execute("COMMIT") {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.ddl_log.truncate(prev_ddl_len);
            shard.next_ddl_seq = prev_next_ddl_seq;
            shard.last_group_ddl_seq = prev_gddl_seq;
            shard.uncommitted_dropped_cfs = prev_dropped_cfs;
            shard.uncommitted_ssts = prev_uncommitted_ssts;
            shard.catalog = prev_catalog;
            shard.lock.release();
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            return rpc_err(
                ErrorCode::IoError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        total_wal_frames = total_wal_frames.saturating_add(shard.wal_sink.take_frames_committed());
        max_next_lsn = max_next_lsn.max(next_lsn);
        shard.next_lsn = shard.next_lsn.max(next_lsn);
        shard.dirty = true;
        shard.dedupe.insert(request_id, resp.clone());
        shard.lock.release();
    }
    for _ in 0..total_wal_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    st.committed_seq = st.committed_seq.max(max_next_lsn);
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
    let store = Arc::clone(&st.cluster_store);
    let mut next_sst_cid = st.next_sst_chunk_id;

    let split_outcome: Result<_, (ErrorCode, String, bool)> = (|| {
        let parent = st
            .ensure_shard_open(shard_id, parent_rec.group_id)
            .map_err(|e| (ErrorCode::IoError, e, false))?;
        if let Some(cached) = parent.dedupe.get(request_id) {
            return Ok(Err(cached));
        }
        if parent.lock.locked {
            return Err((
                ErrorCode::ShardSplitting,
                format!("cannot split shard {shard_id}: locked by active transaction"),
                false,
            ));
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
            return Err((ErrorCode::InvalidArgument, msg, false));
        }

        parent.stmt_cache.invalidate_all();

        // Flush all pending WAL frames and dirty memtables across all CFs (including SYS_META_CF_ID).
        parent
            .wal_sink
            .flush_group()
            .map_err(|e| (ErrorCode::IoError, e, false))?;
        parent
            .flush_all_memtables(store.as_ref(), &mut next_sst_cid)
            .map_err(|e| (ErrorCode::IoError, e, false))?;

        let split_res = match parent
            .db
            .engine
            .with_lsm(|lsm| lsm.manifest().split_manifest(&split_key))
        {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                return Err((ErrorCode::InvalidArgument, e.to_string(), true));
            }
            Err(e) => {
                return Err((ErrorCode::IoError, e.to_string(), true));
            }
        };

        let mut left_manifest = split_res.left;
        let mut right_manifest = split_res.right;
        let mut shared_set = BTreeSet::new();
        for meta in left_manifest
            .iter_all_ssts()
            .chain(right_manifest.iter_all_ssts())
        {
            if meta.shared {
                shared_set.insert(meta.chunk_id_128());
            }
        }

        // Copy ALL SYS_META_CF_ID SSTs UNCLAMPED into BOTH children so DDL logs,
        // watermarks, outbox records, pins, and LSN survive zero-copy splits intact.
        let sys_levels: Vec<Vec<SstMeta>> = parent
            .db
            .engine
            .with_lsm(|lsm| {
                lsm.manifest()
                    .cf_levels(SYS_META_CF_ID)
                    .map(|lvls| lvls.to_vec())
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        if !sys_levels.is_empty() {
            left_manifest.extra_cfs.remove(&SYS_META_CF_ID);
            right_manifest.extra_cfs.remove(&SYS_META_CF_ID);
            let left_sys = left_manifest.cf_levels_mut(SYS_META_CF_ID, sys_levels.len());
            let right_sys = right_manifest.cf_levels_mut(SYS_META_CF_ID, sys_levels.len());
            for (lvl_idx, lvl) in sys_levels.into_iter().enumerate() {
                for mut meta in lvl {
                    meta.clamp_low = None;
                    meta.clamp_high = None;
                    meta.shared = true;
                    shared_set.insert(meta.chunk_id_128());
                    left_sys[lvl_idx].push(meta.clone());
                    right_sys[lvl_idx].push(meta);
                }
            }
        }

        let left_size: u64 = left_manifest
            .iter_all_ssts()
            .map(|m| m.size_bytes)
            .fold(0u64, u64::saturating_add);
        let right_size: u64 = right_manifest
            .iter_all_ssts()
            .map(|m| m.size_bytes)
            .fold(0u64, u64::saturating_add);
        parent
            .wal_sink
            .seal_active_segment()
            .map_err(|e| (ErrorCode::IoError, e, true))?;
        Ok(Ok((
            left_manifest.encode(),
            right_manifest.encode(),
            left_size,
            right_size,
            shared_set.into_iter().collect::<Vec<u128>>(),
        )))
    })();
    // Always persist advanced SST chunk ID counter even if flush/split failed.
    st.next_sst_chunk_id = next_sst_cid;
    let (left_manifest_bytes, right_manifest_bytes, left_size, right_size, shared_ssts) =
        match split_outcome {
            Ok(Ok(v)) => v,
            Ok(Err(cached)) => return cached,
            Err((code, msg, persist_parent)) => {
                if persist_parent {
                    let _ = st.flush_shard(shard_id);
                }
                return rpc_err(
                    code,
                    msg,
                    parent_rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };

    let left_id = st.shard_zero.alloc_shard_id();
    let right_id = st.shard_zero.alloc_shard_id();
    let left_cid = match LaneInner::shard_manifest_chunk_id(left_id, st.node_id, 1) {
        Ok(c) => c,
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
    let right_cid = match LaneInner::shard_manifest_chunk_id(right_id, st.node_id, 1) {
        Ok(c) => c,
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

    if let Err(e) = st.cluster_store.put_chunk(left_cid, left_manifest_bytes) {
        return rpc_err(
            ErrorCode::IoError,
            e,
            parent_rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(e) = st.cluster_store.put_chunk(right_cid, right_manifest_bytes) {
        let _ = st.cluster_store.delete_chunk(left_cid);
        return rpc_err(
            ErrorCode::IoError,
            e,
            parent_rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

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
        "zero-copy shard split committed",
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
    let rec = match st.check_shard_epoch(shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let node_id = st.node_id;
    let store = Arc::clone(&st.cluster_store);
    let shard_zero = st.shard_zero.clone();
    {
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
        if shard.lock.locked {
            return rpc_err(
                ErrorCode::Overloaded,
                format!("shard {shard_id} locked by active transaction"),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let cf = cf_id.unwrap_or(0);
    let mut files_compacted = 0u64;
    let mut bytes_rewritten = 0u64;
    // Flush memtables durably into ShardZero (rebasing on concurrent bg compaction if
    // needed) BEFORE staging compaction so a lost compaction CAS can never strand or
    // wipe newly flushed L0 SSTs.
    let flushed_bytes = match st.flush_shard_with_bytes(shard_id) {
        Ok(b) => b,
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
    if flushed_bytes > 0 {
        files_compacted = files_compacted.saturating_add(1);
        bytes_rewritten = bytes_rewritten.saturating_add(flushed_bytes);
    }
    let manifest_gen_before = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.manifest_gen)
        .unwrap_or(0);
    let mut next_chunk_id = st.next_sst_chunk_id;
    let shard = match st.open_shards.shards.get_mut(&shard_id) {
        Some(s) => s,
        None => {
            return RpcResponse::Compact {
                files_compacted,
                bytes_rewritten,
            };
        }
    };

    // Abort compaction if another writer bumped manifest_gen underneath us.
    let (manifest_gen_now, old_manifest_cid) = shard_zero
        .get_shard(shard_id)
        .map(|r| (r.manifest_gen, r.manifest_chunk_id))
        .unwrap_or((0, 0));
    if manifest_gen_now != manifest_gen_before {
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

    // Stage compaction without committing or deleting any obsolete SST chunk until
    // the new LsmManifest is durably persisted and CAS-committed into ShardZero.
    let staged = shard
        .db
        .engine
        .with_lsm_mut(|lsm| {
            if major {
                stage_major_compaction_cf(lsm, cf, store.as_ref(), &mut next_chunk_id)
            } else {
                stage_compaction_cf(
                    lsm,
                    cf,
                    store.as_ref(),
                    &mut next_chunk_id,
                    force_rewrite_clamped,
                )
            }
        })
        .map_err(|e| e.to_string())
        .and_then(|r| r);
    let Some(mut staged) = (match staged {
        Ok(s) => s,
        Err(e) => {
            st.next_sst_chunk_id = next_chunk_id;
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }) else {
        st.next_sst_chunk_id = next_chunk_id;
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
        return RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        };
    };

    let next_gen = manifest_gen_now.saturating_add(1);
    let new_manifest_cid = match LaneInner::shard_manifest_chunk_id(shard_id, node_id, next_gen) {
        Ok(c) => c,
        Err(e) => {
            discard_staged_compaction(&staged, store.as_ref());
            st.next_sst_chunk_id = next_chunk_id;
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };
    let new_manifest_bytes = staged.new_manifest.encode();
    if let Err(e) = store.put_chunk(new_manifest_cid, new_manifest_bytes) {
        discard_staged_compaction(&staged, store.as_ref());
        st.next_sst_chunk_id = next_chunk_id;
        return rpc_err(
            ErrorCode::IoError,
            e,
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let new_size_bytes: u64 = staged
        .new_manifest
        .iter_all_ssts()
        .map(|m| m.size_bytes)
        .fold(0u64, u64::saturating_add);

    match shard_zero.update_shard_manifest_fenced(
        shard_id,
        node_id,
        rec.host_lease_epoch,
        manifest_gen_now,
        new_manifest_cid,
        new_size_bytes,
    ) {
        Ok(true) => {}
        Ok(false) => {
            discard_staged_compaction(&staged, store.as_ref());
            let _ = store.delete_chunk(new_manifest_cid);
            st.next_sst_chunk_id = next_chunk_id;
            st.logger.warn(
                st.cached_ts_us,
                TAG_COMPACT,
                0,
                shard_id,
                manifest_gen_now as i64,
                0,
                "compaction aborted: manifest CAS fenced out",
            );
            return RpcResponse::Compact {
                files_compacted,
                bytes_rewritten,
            };
        }
        Err(e) => {
            discard_staged_compaction(&staged, store.as_ref());
            let _ = store.delete_chunk(new_manifest_cid);
            st.next_sst_chunk_id = next_chunk_id;
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }

    // Only commit in-memory LSM state and defer obsolete SST deletion after
    // ShardZero points at `new_manifest_cid`.
    let _ = shard.db.engine.with_lsm_mut(|lsm| {
        lsm.commit_compaction_cf(cf, staged.new_manifest.clone(), &staged.obsolete_ssts);
        staged.live_chunks = lsm.manifest().all_live_chunk_ids_128();
    });
    defer_compaction_release(&mut staged, &shard_zero);
    let _ = shard.wal_sink.seal_active_segment();
    shard.dirty = false;
    shard.recompute_approx_bytes();
    st.next_sst_chunk_id = next_chunk_id;

    files_compacted = files_compacted.saturating_add(staged.report.files_compacted);
    bytes_rewritten = bytes_rewritten.saturating_add(staged.report.bytes_rewritten);
    let now = now_ms();
    let _ = st.bg_tx.push(BgJob::ShardFlushed {
        shard_id,
        manifest_chunk_id: new_manifest_cid,
        size_bytes: new_size_bytes,
    });
    if old_manifest_cid != 0 {
        let _ = st.bg_tx.push(BgJob::GcManifests {
            obsolete_chunk_id: Some(old_manifest_cid),
            obsolete_at_ms: now,
        });
    }
    for &cid in &staged.report.deferred_chunks {
        let _ = st.bg_tx.push(BgJob::GcManifests {
            obsolete_chunk_id: Some(cid),
            obsolete_at_ms: now,
        });
    }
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
        let next = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| drive_cursor_op(lsm, cf_id, &chunk_store, |c| c.seek_ge(&probe)))
            .map_err(|e| e.to_string())
            .and_then(|r| r);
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
        let next = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| drive_cursor_op(lsm, cf_id, &chunk_store, |c| c.seek_ge(&probe)))
            .map_err(|e| e.to_string())
            .and_then(|r| r);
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
    let base_committed_seq = st.committed_seq;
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
    let mut staged_any = false;
    let mut pending_refcounts: BTreeMap<Vec<u8>, i64> = BTreeMap::new();
    let mut pending_applied: Vec<AppliedOutboxRecord> = Vec::new();
    for entry in entries {
        if entry.outbox_seq <= watermark {
            continue;
        }
        let key = entry.target_hash.clone();
        let existing = if let Some(&v) = pending_refcounts.get(&key) {
            v
        } else {
            shard
                .db
                .engine
                .with_lsm_mut_no_bump(|lsm| lsm.get_cf(0, &key))
                .ok()
                .and_then(|g| match g {
                    LsmGet::Hit(Some(v)) if v.len() >= 8 => {
                        Some(i64::from_le_bytes(v[..8].try_into().unwrap()))
                    }
                    _ => None,
                })
                .unwrap_or(0)
        };
        let updated = existing.saturating_add(entry.delta);
        if updated < 0 {
            // Defer negative delta when it would drive the target refcount below
            // zero. Do not apply it or advance the watermark past the last
            // contiguous applied sequence so the source retries once the causal
            // +1 arrives.
            break;
        }
        let ob_val = match encode_outbox_record(&entry.op_kind, &entry.target_hash, entry.delta) {
            Ok(v) => v,
            Err(e) => {
                let _ = shard.db.engine.rollback();
                return rpc_err(
                    ErrorCode::InvalidArgument,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        pending_refcounts.insert(key.clone(), updated);
        let val = updated.to_le_bytes().to_vec();
        let _ = shard.db.engine.stage_system_put(0, key, val);
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            sys_ob_key(source_shard_id, entry.outbox_seq),
            ob_val,
        );
        pending_applied.push(AppliedOutboxRecord {
            _source_shard_id: source_shard_id,
            _outbox_seq: entry.outbox_seq,
            _op_kind: entry.op_kind,
            _target_hash: entry.target_hash,
            _delta: entry.delta,
        });
        watermark = entry.outbox_seq;
        applied_count = applied_count.saturating_add(1);
        staged_any = true;
    }
    let mut committed_frames = 0u64;
    let mut new_committed_seq = None;
    let evicted_count = (shard.outbox_applied.len() + pending_applied.len())
        .saturating_sub(MAX_OUTBOX_APPLIED);
    if staged_any {
        // Stage deletes for any oldest `ob/` keys that will be evicted when
        // rotating past MAX_OUTBOX_APPLIED so SYS_META_CF_ID stays bounded.
        let mut to_evict_from_existing = evicted_count.min(shard.outbox_applied.len());
        for rec_old in shard.outbox_applied.iter().take(to_evict_from_existing) {
            let _ = shard.db.engine.stage_system_delete(
                SYS_META_CF_ID,
                sys_ob_key(rec_old._source_shard_id, rec_old._outbox_seq),
            );
        }
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            sys_wm_key(source_shard_id),
            watermark.to_be_bytes().to_vec(),
        );
        let next_lsn = base_committed_seq.max(shard.next_lsn).saturating_add(1);
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            SYS_KEY_NEXT_LSN.to_vec(),
            next_lsn.to_be_bytes().to_vec(),
        );
        shard
            .db
            .engine
            .set_pending_commit_meta_with_kind(0, applied_count, RESP_EXEC);
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
        if let Err(e) = shard.db.engine.commit() {
            let _ = shard.db.engine.rollback();
            return rpc_err(
                ErrorCode::IoError,
                e.to_string(),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        // Only mutate in-memory outbox state after durable commit succeeds.
        while to_evict_from_existing > 0 {
            let _ = shard.outbox_applied.pop_front();
            to_evict_from_existing -= 1;
        }
        for r in pending_applied {
            if shard.outbox_applied.len() >= MAX_OUTBOX_APPLIED {
                let _ = shard.outbox_applied.pop_front();
            }
            shard.outbox_applied.push_back(r);
        }
        shard.outbox_watermarks.insert(source_shard_id, watermark);
        shard.next_lsn = shard.next_lsn.max(next_lsn);
        shard.dirty = true;
        committed_frames = shard.wal_sink.take_frames_committed();
        new_committed_seq = Some(next_lsn);
    } else {
        let _ = shard.db.engine.rollback();
    }
    for _ in 0..committed_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    if let Some(next_lsn) = new_committed_seq {
        st.committed_seq = st.committed_seq.max(next_lsn);
        let _ = st.bg_tx.push(BgJob::DrainOutbox {
            source_shard_id,
            target_shard_id,
        });
    }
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
        .db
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
    db: &LaneDbHandle,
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

fn execute_bound_cached(
    db: &LaneDbHandle,
    stmt_cache: &mut PreparedStmtCache,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if is_likely_ddl(sql) {
        stmt_cache.invalidate_all();
        let res = execute_bound(db, sql, params, max_vm_steps);
        stmt_cache.invalidate_all();
        return res;
    }
    if !is_single_statement(sql) {
        return execute_bound(db, sql, params, max_vm_steps);
    }
    let mut stmt = match stmt_cache.take(sql) {
        Some(mut cached) => {
            cached.clear_bindings();
            if cached.reset().is_ok() {
                cached
            } else {
                db.conn.prepare(sql).map_err(|e| e.to_string())?
            }
        }
        None => db.conn.prepare(sql).map_err(|e| e.to_string())?,
    };
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        if let Err(e) = stmt.bind_at(idx, proto_value_to_turso(p)) {
            return Err(e.to_string());
        }
    }
    match stmt.run_ignore_rows() {
        Ok(()) => {
            stmt_cache.put(sql.to_owned(), stmt);
            Ok(())
        }
        Err(e) => {
            // Do not return a failing statement to the cache.
            stmt.reset_best_effort();
            Err(e.to_string())
        }
    }
}

fn query_bound_with_columns(
    db: &LaneDbHandle,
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

fn query_bound_with_columns_cached(
    db: &LaneDbHandle,
    stmt_cache: &mut PreparedStmtCache,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(Vec<String>, Vec<Vec<Value>>), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if is_likely_ddl(sql) {
        stmt_cache.invalidate_all();
        let res = query_bound_with_columns(db, sql, params, max_vm_steps);
        stmt_cache.invalidate_all();
        return res;
    }
    if !is_single_statement(sql) {
        return query_bound_with_columns(db, sql, params, max_vm_steps);
    }
    let mut stmt = match stmt_cache.take(sql) {
        Some(mut cached) => {
            cached.clear_bindings();
            if cached.reset().is_ok() {
                cached
            } else {
                db.conn.prepare(sql).map_err(|e| e.to_string())?
            }
        }
        None => db.conn.prepare(sql).map_err(|e| e.to_string())?,
    };
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        if let Err(e) = stmt.bind_at(idx, proto_value_to_turso(p)) {
            return Err(e.to_string());
        }
    }
    let cols: Vec<String> = (0..stmt.num_columns())
        .map(|i| stmt.get_column_name(i).into_owned())
        .collect();
    let mut rows = Vec::new();
    match stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    }) {
        Ok(()) => {
            stmt_cache.put(sql.to_owned(), stmt);
            Ok((cols, rows))
        }
        Err(e) => {
            // Do not return a failing statement to the cache.
            stmt.reset_best_effort();
            Err(e.to_string())
        }
    }
}

fn stage_ddl_entry(shard: &mut ShardState, ddl_sql: &str) {
    let seq = shard.alloc_ddl_seq();
    let _ = shard.db.engine.stage_system_put(
        SYS_META_CF_ID,
        sys_ddl_key(seq),
        ddl_sql.as_bytes().to_vec(),
    );
    shard.ddl_log.push((seq, ddl_sql.to_string()));
}

fn exec_sql_on_shard_bound(
    shard: &mut ShardState,
    sql: &str,
    params: &[SqlValue],
    is_ddl: bool,
    max_vm_steps: Option<u64>,
) -> Result<(u64, i64), String> {
    // When parameters are supplied, execute directly with native binding (and stmt cache for DML).
    if !params.is_empty() {
        if is_ddl {
            shard.stmt_cache.invalidate_all();
            execute_bound(&shard.db, sql, params, max_vm_steps)?;
            shard.stmt_cache.invalidate_all();
            let replay = render_sql_with_params(sql, params);
            stage_ddl_entry(shard, &replay);
            let _ = sync_table_bindings(shard);
            return Ok((0, 0));
        }
        execute_bound_cached(
            &shard.db,
            &mut shard.stmt_cache,
            sql,
            params,
            max_vm_steps,
        )?;
        return Ok((1, 0));
    }

    let parsed = parse_statements(sql);
    match parsed {
        Ok(stmts) => {
            let mut rows_affected = 0u64;
            let mut schema_changed = false;
            for stmt in stmts {
                match stmt {
                    MorzeStmt::CreateTableGroup(g) => {
                        let _ = shard.catalog.create_table_group(&g.name, g.strategy);
                        stage_ddl_entry(shard, sql);
                    }
                    MorzeStmt::CreateTable(ct) => {
                        let mut trial_catalog = shard.catalog.clone();
                        trial_catalog
                            .create_table(&ct)
                            .map_err(|e| e.to_string())?;
                        execute_bound(&shard.db, &ct.normalized_sqlite_ddl, &[], max_vm_steps)?;
                        shard
                            .catalog
                            .create_table(&ct)
                            .map_err(|e| e.to_string())?;
                        stage_ddl_entry(shard, &ct.normalized_sqlite_ddl);
                        schema_changed = true;
                    }
                    MorzeStmt::DropTable(dt) => {
                        let qname = quote_ident(&dt.name);
                        let drop_sql = if dt.if_exists {
                            format!("DROP TABLE IF EXISTS {qname}")
                        } else {
                            format!("DROP TABLE {qname}")
                        };
                        let norm = dt.name.to_ascii_lowercase();
                        let meta_info = shard.catalog.find_table(&norm).map(|(g, m)| {
                            (
                                g.to_string(),
                                m.cf_id,
                                matches!(m.placement, TablePlacement::ColocatedCf { .. }),
                            )
                        });
                        if let Some((ref grp_name, _, _)) = meta_info {
                            let mut trial_catalog = shard.catalog.clone();
                            trial_catalog
                                .drop_table(grp_name, &norm)
                                .map_err(|e| e.to_string())?;
                        }
                        execute_bound(&shard.db, &drop_sql, &[], max_vm_steps)?;
                        if let Some((grp_name, cf_id, is_colocated)) = meta_info {
                            if is_colocated {
                                shard
                                    .db
                                    .engine
                                    .drop_cf_in_overlay(cf_id)
                                    .map_err(|e| e.to_string())?;
                                shard.uncommitted_dropped_cfs.insert(cf_id);
                                shard.uncommitted_ssts.retain(|(cid, _)| *cid != cf_id);
                            }
                            shard
                                .catalog
                                .drop_table(&grp_name, &norm)
                                .map_err(|e| e.to_string())?;
                        }
                        stage_ddl_entry(shard, &drop_sql);
                        schema_changed = true;
                    }
                    MorzeStmt::TruncateTable(tt) => {
                        let del = format!("DELETE FROM {}", quote_ident(&tt.name));
                        execute_bound(&shard.db, &del, &[], max_vm_steps)?;
                        rows_affected = rows_affected.saturating_add(1);
                    }
                    MorzeStmt::SplitAt(_) | MorzeStmt::CompactShard(_) => {}
                    MorzeStmt::Sql(s) => {
                        execute_bound(&shard.db, &s, &[], max_vm_steps)?;
                        if is_ddl {
                            stage_ddl_entry(shard, &s);
                            schema_changed = true;
                        } else {
                            rows_affected = rows_affected.saturating_add(1);
                            if is_likely_ddl(&s) {
                                if is_schema_ddl(&s) {
                                    stage_ddl_entry(shard, &s);
                                }
                                schema_changed = true;
                            }
                        }
                    }
                }
            }
            if schema_changed {
                shard.stmt_cache.invalidate_all();
                let _ = sync_table_bindings(shard);
            }
            Ok((rows_affected, 0))
        }
        Err(_) => {
            if is_ddl || is_likely_ddl(sql) {
                shard.stmt_cache.invalidate_all();
                execute_bound(&shard.db, sql, &[], max_vm_steps)?;
                shard.stmt_cache.invalidate_all();
                stage_ddl_entry(shard, sql);
                let _ = sync_table_bindings(shard);
                Ok((0, 0))
            } else {
                execute_bound_cached(
                    &shard.db,
                    &mut shard.stmt_cache,
                    sql,
                    &[],
                    max_vm_steps,
                )?;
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

#[cfg(test)]
mod phase_b_tests {
    use super::*;
    use crate::cluster::InMemoryClusterStore;
    use morze_metrics::MetricsRegistry;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;

    struct FaultyStore {
        inner: InMemoryClusterStore,
        fail_seal: AtomicBool,
        fail_append: AtomicBool,
        last_append_offset: Mutex<Option<(u128, u64)>>,
        append_calls: AtomicU64,
    }

    impl FaultyStore {
        fn new() -> Self {
            Self {
                inner: InMemoryClusterStore::new(),
                fail_seal: AtomicBool::new(false),
                fail_append: AtomicBool::new(false),
                last_append_offset: Mutex::new(None),
                append_calls: AtomicU64::new(0),
            }
        }
    }

    impl ClusterMetaStore for FaultyStore {
        fn acquire_or_renew_lease(
            &self,
            node_id: u64,
            addr: &str,
            ttl_ms: u64,
            now_ms: u64,
        ) -> Result<u64, String> {
            self.inner
                .acquire_or_renew_lease(node_id, addr, ttl_ms, now_ms)
        }
        fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
            self.inner.release_lease(node_id, epoch)
        }
        fn get_lease(
            &self,
            node_id: u64,
            now_ms: u64,
        ) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_lease(node_id, now_ms)
        }
        fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
            self.inner.list_leases(now_ms)
        }
        fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
            self.inner.get_root_meta_pointer()
        }
        fn cas_root_meta_pointer(
            &self,
            expected: Option<&[u8]>,
            new_bytes: &[u8],
        ) -> Result<bool, String> {
            self.inner.cas_root_meta_pointer(expected, new_bytes)
        }
        fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
            self.inner.put_chunk(chunk_id, bytes)
        }
        fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
            self.append_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_append_offset.lock().unwrap() = Some((chunk_id, offset));
            if self.fail_append.load(Ordering::SeqCst) {
                return Err("injected append failure".to_string());
            }
            self.inner.append_chunk(chunk_id, offset, bytes)
        }
        fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
            self.inner.get_chunk(chunk_id)
        }
        fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
            self.inner.get_range(chunk_id, offset, len)
        }
        fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
            if self.fail_seal.load(Ordering::SeqCst) {
                return Err("injected seal failure".to_string());
            }
            self.inner.seal_chunk(chunk_id, epoch)
        }
        fn seal_chunk_opt(&self, chunk_id: u128, epoch: u64) -> Result<Option<u64>, String> {
            if self.fail_seal.load(Ordering::SeqCst) {
                return Err("injected seal failure".to_string());
            }
            self.inner.seal_chunk_opt(chunk_id, epoch)
        }
        fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
            self.inner.delete_chunk(chunk_id)
        }
        fn acquire_or_renew_shard0_lease(
            &self,
            owner_node_id: u64,
            owner_addr: &str,
            ttl_ms: u64,
            now_ms: u64,
        ) -> Result<u64, String> {
            self.inner
                .acquire_or_renew_shard0_lease(owner_node_id, owner_addr, ttl_ms, now_ms)
        }
        fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
            self.inner.release_shard0_lease(epoch)
        }
        fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_shard0_lease(now_ms)
        }
        fn next_cluster_epoch(&self) -> Result<u64, String> {
            self.inner.next_cluster_epoch()
        }
    }

    fn make_lane(store: Arc<dyn ClusterMetaStore>) -> (LaneState, ShardZero, rtrb::Consumer<BgJob>) {
        let mut cfg = MdnodeConfig::default();
        cfg.lanes = 1;
        cfg.node_id = 1;
        let epoch = store
            .acquire_or_renew_shard0_lease(1, &cfg.bind_addr.to_string(), 60_000, now_ms())
            .expect("acquire shard0 lease");
        let sz = ShardZero::new().with_node_id(1);
        sz.set_leader_lease(epoch);
        let lease = Arc::new(LeaseStatus::new(epoch, u64::MAX / 2, true));
        let (bg_tx, bg_rx) = rtrb::RingBuffer::new(BG_RING_CAP);
        let (_log_sys, mut loggers) = morze_logging::LoggerSystem::start(morze_logging::LoggerConfig {
            num_lanes: 1,
            output: morze_logging::LogOutput::None,
            ..morze_logging::LoggerConfig::default()
        })
        .expect("start logger");
        let registry = Arc::new(MetricsRegistry::new(
            "mdnode",
            METRIC_COUNTERS,
            METRIC_GAUGES,
            METRIC_HISTOGRAMS,
            1,
        ));
        let metrics = registry.lane_writer(0);
        let lane = LaneState::new(
            0,
            &cfg,
            store,
            sz.clone(),
            lease,
            bg_tx,
            LaneAuth::default(),
            loggers.remove(0),
            metrics,
        );
        (lane, sz, bg_rx)
    }

    #[test]
    fn post_append_seal_error_does_not_fail_commit() {
        let store = Arc::new(FaultyStore::new());
        let epoch = store
            .acquire_or_renew_shard0_lease(1, "127.0.0.1:9400", 60_000, now_ms())
            .unwrap();
        let sz = ShardZero::new().with_node_id(1);
        sz.set_leader_lease(epoch);
        // max_segment_bytes = 1024 so a >1KiB frame triggers opportunistic seal.
        let sink = ShardWalSink::new(1, 0, 1, epoch, 1024, store.clone(), sz);
        store.fail_seal.store(true, Ordering::SeqCst);
        let big_frame = vec![0xABu8; 2048];
        sink.append(&big_frame)
            .expect("opportunistic post-append seal error must not fail commit");
        let needs_seal = sink.with_inner_mut(|st| st.needs_seal);
        assert!(needs_seal, "needs_seal should be set when post-append seal fails");
    }

    #[test]
    fn append_error_retires_segment_without_reusing_stale_offset() {
        let store = Arc::new(FaultyStore::new());
        let epoch = store
            .acquire_or_renew_shard0_lease(1, "127.0.0.1:9400", 60_000, now_ms())
            .unwrap();
        let sz = ShardZero::new().with_node_id(1);
        sz.set_leader_lease(epoch);
        let sink = ShardWalSink::new(2, 0, 1, epoch, 64 * 1024, store.clone(), sz);

        // First append succeeds on seg 1.
        sink.append(b"first-frame").unwrap();
        let (seg1_cid, seg1_off) = store.last_append_offset.lock().unwrap().unwrap();
        assert_eq!(seg1_off, 0);

        // Second append fails -> must retire seg 1.
        store.fail_append.store(true, Ordering::SeqCst);
        assert!(sink.append(b"second-frame").is_err());

        // Third append succeeds -> must use a NEW segment with offset 0.
        store.fail_append.store(false, Ordering::SeqCst);
        sink.append(b"third-frame").unwrap();
        let (seg2_cid, seg2_off) = store.last_append_offset.lock().unwrap().unwrap();
        assert_ne!(seg2_cid, seg1_cid, "must rotate to a new segment after append failure");
        assert_eq!(seg2_off, 0, "new segment must start at offset 0");
    }

    #[test]
    fn exec_rejects_embedded_tx_control_statements() {
        let store = Arc::new(FaultyStore::new());
        let (lane, _sz, _bg_rx) = make_lane(store);
        assert!(has_top_level_tx_control("COMMIT;"));
        assert!(has_top_level_tx_control("/* c */ -- l\n  ROLLBACK;"));
        assert!(has_top_level_tx_control("INSERT INTO t VALUES(1); COMMIT;"));
        assert!(has_top_level_tx_control("BEGIN IMMEDIATE;"));
        assert!(has_top_level_tx_control("END TRANSACTION;"));
        assert!(!has_top_level_tx_control("INSERT INTO t VALUES('COMMIT; ROLLBACK;');"));

        for bad in ["COMMIT;", "ROLLBACK;", "BEGIN;", "SELECT 1; COMMIT;"] {
            let resp = lane.handle_request(RpcRequest::Exec {
                shard_id: 1,
                route_epoch: 0,
                request_id: 1,
                sql: bad.to_string(),
                params: Vec::new(),
            });
            match resp {
                RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::SqlError, "sql={bad}"),
                other => panic!("expected SqlError for {bad}, got {other:?}"),
            }
        }
    }

    #[test]
    fn ddl_while_tx_active_returns_overloaded_and_drop_table_cleans_catalog() {
        let store = Arc::new(FaultyStore::new());
        let (lane, _sz, _bg_rx) = make_lane(store);

        // Create a table group + table via DDL.
        let r = lane.handle_request(RpcRequest::Ddl {
            group_name: "g1".to_string(),
            ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
            request_id: 10,
        });
        assert!(matches!(r, RpcResponse::Ddl { .. }), "got {r:?}");

        // Retry same request_id -> cached Ddl response.
        let r_retry = lane.handle_request(RpcRequest::Ddl {
            group_name: "g1".to_string(),
            ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
            request_id: 10,
        });
        assert!(matches!(r_retry, RpcResponse::Ddl { .. }), "got {r_retry:?}");

        // Start an interactive TX on shard 1.
        let tx = lane.handle_request(RpcRequest::TxBegin {
            shard_id: 1,
            route_epoch: 0,
            ttl_ms: 5000,
        });
        let tx_id = match tx {
            RpcResponse::TxBegin { tx_id, .. } => tx_id,
            other => panic!("expected TxBegin, got {other:?}"),
        };

        // Concurrent DDL on the locked shard must return Overloaded.
        let blocked = lane.handle_request(RpcRequest::Ddl {
            group_name: "g1".to_string(),
            ddl_sql: "CREATE TABLE items2 (id INTEGER PRIMARY KEY)".to_string(),
            request_id: 11,
        });
        match blocked {
            RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::Overloaded),
            other => panic!("expected Overloaded, got {other:?}"),
        }

        // Rollback TX and verify DROP TABLE removes it from catalog cleanly.
        let _ = lane.handle_request(RpcRequest::TxRollback {
            shard_id: 1,
            tx_id,
        });
        let dropped = lane.handle_request(RpcRequest::Ddl {
            group_name: "g1".to_string(),
            ddl_sql: "DROP TABLE items".to_string(),
            request_id: 12,
        });
        assert!(matches!(dropped, RpcResponse::Ddl { .. }), "got {dropped:?}");
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.get_mut(1).unwrap();
        assert!(shard.catalog.find_table("items").is_none());
    }

    #[test]
    fn split_invalid_key_advances_next_sst_chunk_id() {
        let store = Arc::new(FaultyStore::new());
        let (lane, _sz, _bg_rx) = make_lane(store);
        let _ = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
            params: Vec::new(),
        });
        let _ = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 2,
            sql: "INSERT INTO t VALUES (1, 'hello')".to_string(),
            params: Vec::new(),
        });
        let before = unsafe { lane.get_mut().next_sst_chunk_id };
        // Empty split_key triggers InvalidArgument after flush_all_memtables.
        let resp = lane.handle_request(RpcRequest::Split {
            shard_id: 1,
            split_key: Vec::new(),
            request_id: 3,
        });
        assert!(matches!(resp, RpcResponse::Error(_)), "expected split error, got {resp:?}");
        let after = unsafe { lane.get_mut().next_sst_chunk_id };
        assert!(
            after > before,
            "next_sst_chunk_id must advance after flush even if split_manifest fails ({before} -> {after})"
        );
    }

    #[test]
    fn split_copies_multiple_sys_meta_ssts_unclamped_with_refcount_two() {
        let store = Arc::new(FaultyStore::new());
        let (lane, sz, _bg_rx) = make_lane(store.clone());

        // Seed shard 1 with two distinct SYS_META_CF_ID SSTs and one user SST.
        {
            let st = unsafe { lane.get_mut() };
            st.shard_zero.ensure_shard(1, 1, 1, &st.owner_addr, 1);
            let mut next_cid = st.next_sst_chunk_id;
            let shard = st.ensure_shard_open(1, 1).unwrap();
            shard
                .db
                .engine
                .with_lsm_mut(|lsm| {
                    lsm.put_cf(0, b"a".to_vec(), b"1".to_vec(), 1);
                    lsm.put_cf(0, b"z".to_vec(), b"2".to_vec(), 1);
                    lsm.put_cf(SYS_META_CF_ID, b"ddl/1".to_vec(), b"sql1".to_vec(), 1);
                    let _ = flush_memtable_to_store(lsm, 0, 1, store.as_ref(), &mut next_cid).unwrap();
                    let _ = flush_memtable_to_store(lsm, SYS_META_CF_ID, 1, store.as_ref(), &mut next_cid).unwrap();
                    lsm.put_cf(SYS_META_CF_ID, b"ddl/2".to_vec(), b"sql2".to_vec(), 2);
                    let _ = flush_memtable_to_store(lsm, SYS_META_CF_ID, 2, store.as_ref(), &mut next_cid).unwrap();
                })
                .unwrap();
            st.next_sst_chunk_id = next_cid;
        }

        let resp = lane.handle_request(RpcRequest::Split {
            shard_id: 1,
            split_key: b"m".to_vec(),
            request_id: 99,
        });
        let (left_id, right_id) = match resp {
            RpcResponse::Split {
                left_shard_id,
                right_shard_id,
                ..
            } => (left_shard_id, right_shard_id),
            other => panic!("expected Split, got {other:?}"),
        };

        let left_cid = sz.get_shard(left_id).unwrap().manifest_chunk_id;
        let right_cid = sz.get_shard(right_id).unwrap().manifest_chunk_id;
        let left_m = LsmManifest::decode(&store.get_chunk(left_cid).unwrap().unwrap()).unwrap();
        let right_m = LsmManifest::decode(&store.get_chunk(right_cid).unwrap().unwrap()).unwrap();
        let left_sys: Vec<&SstMeta> = left_m.cf_levels(SYS_META_CF_ID).unwrap().iter().flatten().collect();
        let right_sys: Vec<&SstMeta> = right_m.cf_levels(SYS_META_CF_ID).unwrap().iter().flatten().collect();
        assert_eq!(left_sys.len(), 2, "left child must keep all SYS_META_CF_ID SSTs");
        assert_eq!(right_sys.len(), 2, "right child must keep all SYS_META_CF_ID SSTs");
        for m in left_sys.iter().chain(right_sys.iter()) {
            assert!(m.clamp_low.is_none() && m.clamp_high.is_none());
            assert!(m.shared);
            assert_eq!(sz.shared_ref_count(m.chunk_id_128()), 2);
        }
    }

    #[test]
    fn outbox_apply_rollback_leaves_in_memory_state_clean_and_bounds_ob() {
        let store = Arc::new(FaultyStore::new());
        let (lane, _sz, _bg_rx) = make_lane(store.clone());

        // Inject append failure so commit() fails on OutboxApply.
        store.fail_append.store(true, Ordering::SeqCst);
        let resp = lane.handle_request(RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 2,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"h1".to_vec(),
                delta: 1,
            }],
        });
        assert!(matches!(resp, RpcResponse::Error(_)));
        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.get_mut(1).unwrap();
            assert!(shard.outbox_applied.is_empty());
            assert!(!shard.outbox_watermarks.contains_key(&2));
            assert!(!shard.dirty);
        }

        // Now allow appends and apply more than MAX_OUTBOX_APPLIED entries across sources.
        store.fail_append.store(false, Ordering::SeqCst);
        let batch: Vec<OutboxEntry> = (1..=(MAX_OUTBOX_APPLIED as u64 + 10))
            .map(|seq| OutboxEntry {
                outbox_seq: seq,
                op_kind: "inc".to_string(),
                target_hash: format!("k-{seq}").into_bytes(),
                delta: 1,
            })
            .collect();
        let resp = lane.handle_request(RpcRequest::OutboxApply {
            target_shard_id: 1,
            source_shard_id: 2,
            entries: batch,
        });
        assert!(matches!(resp, RpcResponse::OutboxApply { .. }));
        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.get_mut(1).unwrap();
            assert_eq!(shard.outbox_applied.len(), MAX_OUTBOX_APPLIED);
        }
        assert!(encode_outbox_record(&"x".repeat(MAX_OB_FIELD_LEN + 1), b"h", 1).is_err());
    }

    #[test]
    fn dedupe_ring_byte_cap_and_ddl_replay() {
        let mut ring = DedupeRing::with_max_bytes(100, 200);
        ring.insert(
            1,
            RpcResponse::Health {
                node_id: 1,
                shard_count: 1,
                uptime_ms: 1,
                status: "a".repeat(80),
            },
        );
        ring.insert(
            2,
            RpcResponse::Health {
                node_id: 1,
                shard_count: 1,
                uptime_ms: 1,
                status: "b".repeat(80),
            },
        );
        assert!(ring.get(1).is_none(), "oldest entry must be evicted under byte cap");
        assert!(ring.get(2).is_some());

        // Verify RESP_DDL replays back as RpcResponse::Ddl with schema_version.
        let store = Arc::new(FaultyStore::new());
        let (lane, _sz, _bg_rx) = make_lane(store.clone());
        let r = lane.handle_request(RpcRequest::Ddl {
            group_name: "g_replay".to_string(),
            ddl_sql: "CREATE TABLE rt (id INTEGER PRIMARY KEY)".to_string(),
            request_id: 777,
        });
        let expected_ver = match r {
            RpcResponse::Ddl { schema_version } => schema_version,
            other => panic!("expected Ddl, got {other:?}"),
        };
        // Evict shard from memory and reopen from store/WAL.
        {
            let st = unsafe { lane.get_mut() };
            st.open_shards.remove(1);
        }
        let replayed = {
            let st = unsafe { lane.get_mut() };
            let shard = st.ensure_shard_open(1, 1).unwrap();
            shard.dedupe.get(777)
        };
        assert_eq!(
            replayed,
            Some(RpcResponse::Ddl {
                schema_version: expected_ver
            })
        );
    }
}

#[cfg(test)]
mod phase_c_lane_tests {
    use super::*;
    use crate::cluster::InMemoryClusterStore;
    use morze_metrics::MetricsRegistry;

    fn make_lane_with_cfg(
        mut cfg: MdnodeConfig,
        store: Arc<dyn ClusterMetaStore>,
    ) -> (LaneState, ShardZero, rtrb::Consumer<BgJob>) {
        cfg.lanes = 1;
        cfg.node_id = 1;
        let epoch = store
            .acquire_or_renew_shard0_lease(1, &cfg.bind_addr.to_string(), 60_000, now_ms())
            .expect("acquire shard0 lease");
        let sz = ShardZero::new().with_node_id(1);
        sz.set_leader_lease(epoch);
        let lease = Arc::new(LeaseStatus::new(epoch, u64::MAX / 2, true));
        let (bg_tx, bg_rx) = rtrb::RingBuffer::new(BG_RING_CAP);
        let (_log_sys, mut loggers) = morze_logging::LoggerSystem::start(morze_logging::LoggerConfig {
            num_lanes: 1,
            output: morze_logging::LogOutput::None,
            ..morze_logging::LoggerConfig::default()
        })
        .expect("start logger");
        let registry = Arc::new(MetricsRegistry::new(
            "mdnode",
            METRIC_COUNTERS,
            METRIC_GAUGES,
            METRIC_HISTOGRAMS,
            1,
        ));
        let metrics = registry.lane_writer(0);
        let lane = LaneState::new(
            0,
            &cfg,
            store,
            sz.clone(),
            lease,
            bg_tx,
            LaneAuth::default(),
            loggers.remove(0),
            metrics,
        );
        (lane, sz, bg_rx)
    }

    #[test]
    fn lane_block_cache_shared_across_shards_and_evicts() {
        let store = Arc::new(InMemoryClusterStore::new());
        let mut cfg = MdnodeConfig::default();
        // Byte limit large enough to hold individual SST blocks (~4KB) while
        // forcing eviction once blocks from multiple SSTs across two shards load.
        let bc_limit = 16 * 1024;
        cfg.block_cache_bytes = bc_limit;
        let (lane, _sz, _bg_rx) = make_lane_with_cfg(cfg, store.clone());

        // Populate two shards with multiple small SST flushes each so every block
        // fits in the cache individually but the total exceeds `bc_limit`.
        let chunk_store = ClusterChunkStore {
            store: store.clone(),
        };
        for sid in [1u64, 2u64] {
            let st = unsafe { lane.get_mut() };
            st.shard_zero.ensure_shard(sid, 1, 1, &st.owner_addr, 1);
            for batch in 0..4u32 {
                let shard = st.ensure_shard_open(sid, 1).unwrap();
                shard
                    .db
                    .engine
                    .with_lsm_mut(|lsm| {
                        for i in 0..15u32 {
                            let k = format!("s{sid}-b{batch}-k-{i:04}").into_bytes();
                            let v = vec![b'x'; 200];
                            lsm.put_cf(0, k, v, 1);
                        }
                    })
                    .unwrap();
                st.flush_shard(sid).unwrap();
            }
        }

        // First read on shard 1 populates the shared LaneBlockCache (misses > 0).
        {
            let st = unsafe { lane.get_mut() };
            let shard1 = st.ensure_shard_open(1, 1).unwrap();
            let _ = shard1
                .db
                .engine
                .with_lsm_mut_no_bump(|lsm| {
                    drive_cursor_op(lsm, 0, &chunk_store, |c| c.seek_ge(b"s1-b0-k-0000"))
                })
                .unwrap()
                .unwrap();
        }
        let (_h0, misses_after_s1, _e0, bytes_after_s1) = lane.block_cache_stats();
        assert!(misses_after_s1 > 0, "expected misses on first shard 1 read");
        assert!(bytes_after_s1 <= bc_limit, "cache must respect byte limit");

        // Second identical read on shard 1 must hit the cache.
        {
            let st = unsafe { lane.get_mut() };
            let shard1 = st.ensure_shard_open(1, 1).unwrap();
            let _ = shard1
                .db
                .engine
                .with_lsm_mut_no_bump(|lsm| {
                    drive_cursor_op(lsm, 0, &chunk_store, |c| c.seek_ge(b"s1-b0-k-0000"))
                })
                .unwrap()
                .unwrap();
        }
        let (hits_after_s1_repeat, _m1, _e1, _b1) = lane.block_cache_stats();
        assert!(hits_after_s1_repeat > 0, "expected cache hit on repeated shard 1 read");

        // Reading blocks across all flushes of shard 2 shares the same cache and
        // drives evictions once total cached bytes exceed `bc_limit`.
        {
            let st = unsafe { lane.get_mut() };
            let shard2 = st.ensure_shard_open(2, 1).unwrap();
            for batch in 0..4u32 {
                let probe = format!("s2-b{batch}-k-0000").into_bytes();
                let _ = shard2
                    .db
                    .engine
                    .with_lsm_mut_no_bump(|lsm| {
                        drive_cursor_op(lsm, 0, &chunk_store, |c| c.seek_ge(&probe))
                    })
                    .unwrap()
                    .unwrap();
            }
        }
        let (_h2, misses_after_s2, evictions_after_s2, bytes_after_s2) = lane.block_cache_stats();
        assert!(misses_after_s2 > misses_after_s1, "shard 2 shares the same cache stats");
        assert!(bytes_after_s2 <= bc_limit, "shared cache must remain within byte budget");
        assert!(
            evictions_after_s2 > 0,
            "expected evictions after loading blocks from both shards beyond {bc_limit}B budget"
        );
    }

    #[test]
    fn enforce_memtable_budget_flushes_largest_dirty_unlocked_shard() {
        let store = Arc::new(InMemoryClusterStore::new());
        let mut cfg = MdnodeConfig::default();
        // Low budget so enforce_memtable_budget triggers easily.
        cfg.memtable_budget_bytes = 1024;
        let (lane, _sz, mut bg_rx) = make_lane_with_cfg(cfg, store);

        // Create shard 1 (small dirty unlocked), shard 2 (largest dirty LOCKED),
        // shard 3 (medium-large dirty unlocked).
        {
            let st = unsafe { lane.get_mut() };
            for sid in [1u64, 2u64, 3u64] {
                st.shard_zero.ensure_shard(sid, 1, 1, &st.owner_addr, 1);
                let s = st.ensure_shard_open(sid, 1).unwrap();
                s.dirty = true;
            }
            // Seed byte counts directly via engine overlay/commit.
            let s1 = st.open_shards.shards.get_mut(&1).unwrap();
            s1.db.engine.stage_system_put(0, b"a".to_vec(), vec![1u8; 200]).unwrap();
            s1.db.engine.commit().unwrap();

            let s2 = st.open_shards.shards.get_mut(&2).unwrap();
            s2.db.engine.stage_system_put(0, b"b".to_vec(), vec![2u8; 5000]).unwrap();
            s2.db.engine.commit().unwrap();
            s2.lock.locked = true; // Must be skipped!

            let s3 = st.open_shards.shards.get_mut(&3).unwrap();
            s3.db.engine.stage_system_put(0, b"c".to_vec(), vec![3u8; 2000]).unwrap();
            s3.db.engine.commit().unwrap();
        }

        let flushed = lane.enforce_memtable_budget().expect("enforce budget");
        assert_eq!(flushed, Some(3), "must flush largest dirty UNLOCKED shard (3), skipping locked shard (2)");
        {
            let st = unsafe { lane.get_mut() };
            assert!(!st.open_shards.shards.get(&3).unwrap().dirty);
            assert!(st.open_shards.shards.get(&2).unwrap().dirty);
            assert!(st.open_shards.shards.get(&1).unwrap().dirty);
        }

        let mut saw_flushed = false;
        let mut saw_compact = false;
        while let Ok(job) = bg_rx.pop() {
            match job {
                BgJob::ShardFlushed { shard_id: 3, .. } => saw_flushed = true,
                BgJob::Compact { shard_id: 3, .. } => saw_compact = true,
                _ => {}
            }
        }
        assert!(saw_flushed, "expected BgJob::ShardFlushed for shard 3");
        assert!(saw_compact, "expected BgJob::Compact hint for shard 3");
    }

    #[test]
    fn shard_lock_wait_queue_fifo_and_removal() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _sz, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);
        {
            let st = unsafe { lane.get_mut() };
            st.shard_zero.ensure_shard(1, 1, 1, &st.owner_addr, 1);
            let _ = st.ensure_shard_open(1, 1).unwrap();
        }

        assert!(lane.try_acquire_shard_lock(1, 10));
        assert!(!lane.try_acquire_shard_lock(1, 20));
        assert!(!lane.try_acquire_shard_lock(1, 30));
        assert!(!lane.try_acquire_shard_lock(1, 40));
        // Duplicate waiter is ignored.
        assert!(!lane.try_acquire_shard_lock(1, 20));

        // Remove middle waiter (expired deadline).
        lane.remove_lock_waiter(1, 30);

        assert_eq!(lane.release_shard_lock_and_next_waiter(1), Some(20));
        assert_eq!(lane.pop_next_lock_waiter(1), Some(40));
        assert_eq!(lane.pop_next_lock_waiter(1), None);
    }

    #[test]
    fn apply_lane_control_reload_split_and_outbox() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, sz, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store.clone());

        // Seed shard 1 with keys spanning 'a'..'z' and flush.
        {
            let st = unsafe { lane.get_mut() };
            st.shard_zero.ensure_shard(1, 1, 1, &st.owner_addr, 1);
            let shard = st.ensure_shard_open(1, 1).unwrap();
            shard
                .db
                .engine
                .with_lsm_mut(|lsm| {
                    lsm.put_cf(0, b"a".to_vec(), b"1".to_vec(), 1);
                    lsm.put_cf(0, b"z".to_vec(), b"2".to_vec(), 1);
                })
                .unwrap();
            st.flush_shard(1).unwrap();
        }

        // ReloadManifest on unlocked shard succeeds and preserves shared block cache.
        let rec = sz.get_shard(1).unwrap();
        lane.apply_lane_control(LaneControl::ReloadManifest {
            shard_id: 1,
            manifest_chunk_id: rec.manifest_chunk_id,
            manifest_gen: rec.manifest_gen,
        })
        .expect("reload manifest");

        // ReloadManifest on locked shard defers safely until lock release.
        assert!(lane.try_acquire_shard_lock(1, 1));
        lane.apply_lane_control(LaneControl::ReloadManifest {
            shard_id: 1,
            manifest_chunk_id: rec.manifest_chunk_id,
            manifest_gen: rec.manifest_gen,
        })
        .expect("reload manifest while locked should defer safely");
        assert!(
            unsafe { lane.get_mut() }
                .open_shards
                .shards
                .get(&1)
                .unwrap()
                .pending_reload
                .is_some(),
            "expected deferred reload to be queued while locked"
        );
        assert_eq!(lane.release_shard_lock_and_next_waiter(1), None);
        assert!(
            unsafe { lane.get_mut() }
                .open_shards
                .shards
                .get(&1)
                .unwrap()
                .pending_reload
                .is_none(),
            "expected deferred reload to apply on lock release"
        );

        // ApplyOutboxLocal applies refcount delta on shard 1.
        lane.apply_lane_control(LaneControl::ApplyOutboxLocal {
            target_shard_id: 1,
            source_shard_id: 9,
            entries: vec![OutboxEntry {
                outbox_seq: 1,
                op_kind: "inc".to_string(),
                target_hash: b"ref-hash".to_vec(),
                delta: 1,
            }],
        })
        .expect("apply outbox local");

        // AutoSplit splits shard 1 at key "m".
        lane.apply_lane_control(LaneControl::AutoSplit {
            shard_id: 1,
            split_key: b"m".to_vec(),
        })
        .expect("auto split");
        assert_eq!(sz.get_shard(1).unwrap().state, "split");
    }

    #[test]
    fn handle_request_with_bg_offload_returns_offload_for_temp_pin() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _sz, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        // TempPin must return OffloadBg immediately without blocking.
        let step = lane.handle_request_with_bg_offload(
            RpcRequest::TempPin {
                target_hash: b"chunk-abc".to_vec(),
                ttl_ms: 5_000,
                request_id: 42,
            },
            0,
            &[],
        );
        match step {
            LaneStepOutcome::OffloadBg(BgJob::TempPin {
                target_hash,
                ttl_ms,
                reply,
                ..
            }) => {
                assert_eq!(target_hash, b"chunk-abc");
                assert_eq!(ttl_ms, 5_000);
                assert!(reply.is_none());
            }
            other => panic!("expected OffloadBg(TempPin), got {other:?}"),
        }

        // Health returns Done immediately.
        let health = lane.handle_request_with_bg_offload(RpcRequest::Health, 0, &[]);
        assert!(matches!(health, LaneStepOutcome::Done(RpcResponse::Health { .. })));
    }

    #[test]
    fn prepared_stmt_cache_reuses_and_rebinds_params() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _sz, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        let insert_sql = "INSERT INTO items (id, val) VALUES (?, ?)".to_string();
        for (i, val) in [(1i64, "alpha"), (2, "beta"), (3, "gamma")] {
            let r = lane.handle_request(RpcRequest::Exec {
                shard_id: 1,
                sql: insert_sql.clone(),
                params: vec![SqlValue::Int(i), SqlValue::Text(val.to_string())],
                route_epoch: 0,
                request_id: (10 + i) as u64,
            });
            assert!(matches!(r, RpcResponse::Exec { .. }));
        }

        let select_sql = "SELECT val FROM items WHERE id = ?".to_string();
        for (i, expected) in [(1i64, "alpha"), (3, "gamma"), (2, "beta"), (1, "alpha")] {
            let r = lane.handle_request(RpcRequest::Query {
                shard_id: 1,
                sql: select_sql.clone(),
                params: vec![SqlValue::Int(i)],
                route_epoch: 0,
                cursor: Vec::new(),
                limit: 10,
            });
            match r {
                RpcResponse::Query { rows, .. } => {
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].values, vec![SqlValue::Text(expected.to_string())]);
                }
                other => panic!("expected Query response, got {other:?}"),
            }
        }

        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.shards.get(&1).expect("shard 1 open");
        assert!(
            shard.stmt_cache.hits() >= 5,
            "expected >=5 cache hits (2 inserts + 3 selects), got {}",
            shard.stmt_cache.hits()
        );
        assert!(
            shard.stmt_cache.misses() >= 2,
            "expected >=2 cache misses (1 insert + 1 select), got {}",
            shard.stmt_cache.misses()
        );
    }

    #[test]
    fn prepared_stmt_cache_invalidates_on_ddl() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _sz, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let _ = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        let _ = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "INSERT INTO t (id, name) VALUES (?, ?)".to_string(),
            params: vec![SqlValue::Int(1), SqlValue::Text("a".to_string())],
            route_epoch: 0,
            request_id: 2,
        });
        let _ = lane.handle_request(RpcRequest::Query {
            shard_id: 1,
            sql: "SELECT name FROM t WHERE id = ?".to_string(),
            params: vec![SqlValue::Int(1)],
            route_epoch: 0,
            cursor: Vec::new(),
            limit: 10,
        });
        {
            let st = unsafe { lane.get_mut() };
            assert!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len() >= 1);
        }

        // DDL: ALTER TABLE must invalidate the cache.
        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "ALTER TABLE t ADD COLUMN extra INTEGER".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 3,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));
        {
            let st = unsafe { lane.get_mut() };
            assert_eq!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len(), 0);
        }

        // Re-populate cache, then DROP TABLE must also invalidate.
        let _ = lane.handle_request(RpcRequest::Query {
            shard_id: 1,
            sql: "SELECT name FROM t WHERE id = ?".to_string(),
            params: vec![SqlValue::Int(1)],
            route_epoch: 0,
            cursor: Vec::new(),
            limit: 10,
        });
        {
            let st = unsafe { lane.get_mut() };
            assert_eq!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len(), 1);
        }
        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "DROP TABLE t".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 4,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));
        {
            let st = unsafe { lane.get_mut() };
            assert_eq!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len(), 0);
        }
        // Subsequent SELECT against dropped table must fail cleanly.
        let r = lane.handle_request(RpcRequest::Query {
            shard_id: 1,
            sql: "SELECT name FROM t WHERE id = ?".to_string(),
            params: vec![SqlValue::Int(1)],
            route_epoch: 0,
            cursor: Vec::new(),
            limit: 10,
        });
        assert!(matches!(r, RpcResponse::Error(_)));
    }

    #[test]
    fn prepared_stmt_cache_evicts_lru_at_cap() {
        // SAFETY: test runs strictly on this single thread.
        let db = unsafe { LaneDbHandle::open_in_memory() }.expect("open in-memory db");
        let mut cache = PreparedStmtCache::new(PREPARED_STMT_CACHE_CAP);

        for i in 0..(PREPARED_STMT_CACHE_CAP + 20) {
            let sql = format!("SELECT {i}");
            execute_bound_cached(&db, &mut cache, &sql, &[], None).expect("exec select");
            assert!(
                cache.len() <= PREPARED_STMT_CACHE_CAP,
                "cache exceeded cap: {} > {}",
                cache.len(),
                PREPARED_STMT_CACHE_CAP
            );
        }
        assert_eq!(cache.len(), PREPARED_STMT_CACHE_CAP);
        // Oldest entries (0..20) must have been evicted.
        assert!(cache.take("SELECT 0").is_none());
        // Most recent entry must still be present.
        assert!(cache
            .take(&format!("SELECT {}", PREPARED_STMT_CACHE_CAP + 19))
            .is_some());
    }

    #[test]
    fn prepared_stmt_cache_evicts_failing_entry() {
        // SAFETY: test runs strictly on this single thread.
        let db = unsafe { LaneDbHandle::open_in_memory() }.expect("open in-memory db");
        db.execute("CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT)")
            .expect("create table");
        let mut cache = PreparedStmtCache::new(PREPARED_STMT_CACHE_CAP);

        let sql = "INSERT INTO u (id, name) VALUES (?, ?)";
        execute_bound_cached(
            &db,
            &mut cache,
            sql,
            &[SqlValue::Int(1), SqlValue::Text("ok".to_string())],
            None,
        )
        .expect("first insert");
        assert_eq!(cache.len(), 1);

        // Duplicate PK causes constraint error; cached entry must NOT be kept.
        let err = execute_bound_cached(
            &db,
            &mut cache,
            sql,
            &[SqlValue::Int(1), SqlValue::Text("dup".to_string())],
            None,
        );
        assert!(err.is_err());
        assert_eq!(cache.len(), 0);

        // A valid insert afterwards succeeds cleanly (re-prepares fresh stmt).
        execute_bound_cached(
            &db,
            &mut cache,
            sql,
            &[SqlValue::Int(2), SqlValue::Text("second".to_string())],
            None,
        )
        .expect("second insert");
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn is_likely_ddl_strips_leading_comments() {
        assert!(is_likely_ddl("-- comment\nALTER TABLE t ADD COLUMN c INT"));
        assert!(is_likely_ddl("/* c */ DROP TABLE t"));
        assert!(is_likely_ddl("/* unterminated comment"));
        assert!(is_likely_ddl("/* c1 */ -- c2\nCREATE TABLE t (id INT)"));
        assert!(is_likely_ddl("  \n\t-- leading\n  /* block */ PRAGMA wal_checkpoint"));
        assert!(!is_likely_ddl("/* c */ SELECT 1"));
        assert!(!is_likely_ddl("-- comment\nSELECT * FROM t"));
        assert!(!is_likely_ddl("-- comment only with no newline"));
    }

    #[test]
    fn catch_up_group_ddls_invalidates_stmt_cache() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, s0, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "INSERT INTO t (id, name) VALUES (?, ?)".to_string(),
            params: vec![SqlValue::Int(1), SqlValue::Text("a".to_string())],
            route_epoch: 0,
            request_id: 2,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));
        {
            let st = unsafe { lane.get_mut() };
            assert!(st.open_shards.shards.get(&1).unwrap().stmt_cache.len() >= 1);
        }

        // Simulate a cross-shard DDL appended to the same table group's DDL history.
        let group_id = s0.get_shard(1).expect("shard 1").group_id;
        let _ = s0.register_table_group(
            &format!("grp-{group_id}"),
            "",
            "ALTER TABLE t ADD COLUMN extra TEXT",
        );
        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.shards.get_mut(&1).unwrap();
            shard.group_id = s0
                .ddl_history()
                .last()
                .expect("ddl history entry")
                .group_id;
            shard
                .catch_up_group_ddls(&s0, None)
                .expect("catch_up_group_ddls");
            assert_eq!(
                shard.stmt_cache.len(),
                0,
                "stmt_cache must be invalidated when catch_up_group_ddls replays DDL"
            );
        }
    }

    #[test]
    fn drop_table_cf_survives_reload_manifest_and_flush_rebase() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, s0, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store.clone());

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE t_cf (id INTEGER PRIMARY KEY, val TEXT)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        // Capture a manifest that contains a live SST for a colocated CF (cf_id = 77).
        let cf_id = 77u32;
        let pre_drop_cid = 0x1001u128;
        let mut pre_drop_manifest = LsmManifest::new(4);
        pre_drop_manifest.cf_levels_mut(cf_id, 1)[0].push(SstMeta {
            sst_id: 1,
            chunk_id: pre_drop_cid as u64,
            chunk_id_hi: (pre_drop_cid >> 64) as u64,
            level: 0,
            min_key: b"a".to_vec(),
            max_key: b"z".to_vec(),
            size_bytes: 128,
            num_entries: 1,
            footer_off: 64,
            index_off: 0,
            index_len: 32,
            bloom_off: 32,
            bloom_len: 32,
            clamp_low: None,
            clamp_high: None,
            shared: false,
            tombstone_count: 0,
            pool_id: 0,
        });
        let pre_drop_bytes = pre_drop_manifest.encode();
        let pre_drop_manifest_cid = 0x2001u128;
        store
            .put_chunk(pre_drop_manifest_cid, pre_drop_bytes)
            .expect("put pre-drop manifest");

        {
            let st = unsafe { lane.get_mut() };
            // First publish pre-drop manifest at gen 1 into ShardZero so CAS rebase sees it.
            let rec = st.shard_zero.get_shard(1).expect("shard 1");
            assert!(st
                .shard_zero
                .update_shard_manifest_fenced(
                    1,
                    st.node_id,
                    rec.host_lease_epoch,
                    rec.manifest_gen,
                    pre_drop_manifest_cid,
                    128,
                )
                .expect("publish pre-drop manifest"));

            let shard = st.open_shards.shards.get_mut(&1).expect("shard 1 open");
            shard.uncommitted_dropped_cfs.insert(cf_id);
            shard.uncommitted_ssts.push((
                cf_id,
                SstMeta {
                    sst_id: 2,
                    chunk_id: 0x1002,
                    chunk_id_hi: 0,
                    level: 0,
                    min_key: b"a".to_vec(),
                    max_key: b"z".to_vec(),
                    size_bytes: 64,
                    num_entries: 1,
                    footer_off: 32,
                    index_off: 0,
                    index_len: 16,
                    bloom_off: 16,
                    bloom_len: 16,
                    clamp_low: None,
                    clamp_high: None,
                    shared: false,
                    tombstone_count: 0,
                    pool_id: 0,
                },
            ));

            // 1) apply_reload_manifest with the pre-drop manifest must drop cf_id.
            st.apply_reload_manifest(1, pre_drop_manifest_cid, rec.manifest_gen + 1)
                .expect("apply_reload_manifest");
            let shard = st.open_shards.shards.get(&1).expect("shard 1 open");
            let has_cf = shard
                .db
                .engine
                .with_lsm(|l| l.manifest().cf_levels(cf_id).is_some())
                .unwrap();
            assert!(!has_cf, "apply_reload_manifest must not resurrect dropped CF");

            // 2) Simulate a concurrent writer bumping ShardZero manifest_gen so
            // flush_shard_with_bytes enters its CAS rebase loop with pre_drop_manifest.
            let pre_drop_cid_2 = 0x2002u128;
            store
                .put_chunk(pre_drop_cid_2, pre_drop_manifest.encode())
                .expect("put pre-drop manifest 2");
            let rec2 = st.shard_zero.get_shard(1).expect("shard 1");
            // Update ShardZero right before rebase by forcing flush attempt 0 to fail CAS
            // isn't directly injectable without a second handle, so verify via a second
            // apply_reload_manifest after bumping manifest_gen + flushing.
            assert!(st
                .shard_zero
                .update_shard_manifest_fenced(
                    1,
                    st.node_id,
                    rec2.host_lease_epoch,
                    rec2.manifest_gen,
                    pre_drop_cid_2,
                    128,
                )
                .expect("publish pre-drop manifest 2"));
            st.flush_shard_with_bytes(1).expect("flush shard 1");
            let rec_after = s0.get_shard(1).expect("shard 1 after flush");
            let flushed_bytes = store
                .get_chunk(rec_after.manifest_chunk_id)
                .expect("get flushed manifest")
                .expect("manifest exists");
            let flushed_manifest = LsmManifest::decode(&flushed_bytes).expect("decode manifest");
            assert!(
                flushed_manifest.cf_levels(cf_id).is_none(),
                "flushed manifest must not contain dropped CF"
            );
            let shard = st.open_shards.shards.get(&1).expect("shard 1 open");
            assert!(
                shard.uncommitted_dropped_cfs.is_empty(),
                "uncommitted_dropped_cfs must be cleared after flush commits"
            );
        }
    }

    #[test]
    fn exec_sql_on_shard_bound_uses_comment_aware_ddl_detection() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _s0, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE t_ddl (id INTEGER PRIMARY KEY, name TEXT)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
            let base_ddl_len = shard.ddl_log.len();

            exec_sql_on_shard_bound(
                shard,
                "-- leading comment\nALTER TABLE t_ddl ADD COLUMN extra TEXT",
                &[],
                false,
                st.max_vm_steps,
            )
            .expect("commented ALTER TABLE");
            assert_eq!(
                shard.ddl_log.len(),
                base_ddl_len + 1,
                "commented ALTER TABLE must stage DDL entry"
            );

            exec_sql_on_shard_bound(
                shard,
                "CREATE\tINDEX idx_t_ddl_name ON t_ddl (name)",
                &[],
                false,
                st.max_vm_steps,
            )
            .expect("tab-separated CREATE INDEX");
            assert_eq!(
                shard.ddl_log.len(),
                base_ddl_len + 2,
                "CREATE\\tINDEX must stage DDL entry"
            );
        }
    }

    #[test]
    fn failing_ddl_leaves_catalog_unchanged() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _s0, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE t_keep (id INTEGER PRIMARY KEY)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
            assert!(shard.catalog.find_table("t_keep").is_some());

            // Duplicate CREATE TABLE fails in SQLite; catalog must still have t_keep only.
            let err = exec_sql_on_shard_bound(
                shard,
                "CREATE TABLE t_keep (id INTEGER PRIMARY KEY)",
                &[],
                true,
                st.max_vm_steps,
            );
            assert!(err.is_err(), "duplicate CREATE TABLE should fail");
            assert!(shard.catalog.find_table("t_keep").is_some());
            assert!(shard.catalog.find_table("t_bad").is_none());

            // Failing DROP TABLE (without IF EXISTS) on missing table leaves catalog intact.
            let err = exec_sql_on_shard_bound(
                shard,
                "DROP TABLE t_does_not_exist",
                &[],
                true,
                st.max_vm_steps,
            );
            assert!(err.is_err(), "DROP TABLE on missing table should fail");
            assert!(shard.catalog.find_table("t_keep").is_some());
        }
    }

    #[test]
    fn handle_ddl_rolls_back_shard_zero_on_locked_shard() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, s0, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE t_lock (id INTEGER PRIMARY KEY)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        let group_id = s0.get_shard(1).expect("shard 1").group_id;
        let group_name = s0
            .table_groups()
            .into_iter()
            .find(|g| g.group_id == group_id)
            .map(|g| g.group_name)
            .unwrap_or_else(|| {
                let g = s0.register_table_group("grp_lock", "", "");
                let st = unsafe { lane.get_mut() };
                st.open_shards.shards.get_mut(&1).expect("shard 1").group_id = g.group_id;
                g.group_name
            });
        let before_history_len = s0.ddl_history().len();
        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
            assert!(shard.lock.try_acquire(), "lock shard 1");
        }

        let r = lane.handle_request(RpcRequest::Ddl {
            group_name,
            ddl_sql: "ALTER TABLE t_lock ADD COLUMN nope INT".to_string(),
            request_id: 2,
        });
        assert!(matches!(r, RpcResponse::Error { .. }));
        assert_eq!(
            s0.ddl_history().len(),
            before_history_len,
            "handle_ddl must roll back shard_zero DDL history when shard is locked"
        );

        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
            shard.lock.release();
        }
    }

    #[test]
    fn drop_parent_with_interleaved_child_fails_cleanly() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _s0, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE parents (tenant_id INT, id INT, PRIMARY KEY (tenant_id, id))".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
            exec_sql_on_shard_bound(
                shard,
                "CREATE TABLE children (tenant_id INT, id INT, child_id INT, PRIMARY KEY (tenant_id, id, child_id)) INTERLEAVE IN PARENT parents",
                &[],
                true,
                st.max_vm_steps,
            )
            .expect("create children");
            let parent_cf = shard
                .catalog
                .find_table("parents")
                .expect("parents in catalog")
                .1
                .cf_id;
            shard.uncommitted_ssts.push((
                parent_cf,
                SstMeta {
                    sst_id: 999,
                    chunk_id: 0x999,
                    chunk_id_hi: 0,
                    level: 0,
                    min_key: b"a".to_vec(),
                    max_key: b"z".to_vec(),
                    size_bytes: 64,
                    num_entries: 1,
                    footer_off: 32,
                    index_off: 0,
                    index_len: 16,
                    bloom_off: 16,
                    bloom_len: 16,
                    clamp_low: None,
                    clamp_high: None,
                    shared: false,
                    tombstone_count: 0,
                    pool_id: 0,
                },
            ));
            let prev_dropped = shard.uncommitted_dropped_cfs.clone();
            let prev_sst_ids: Vec<(u32, u64)> = shard
                .uncommitted_ssts
                .iter()
                .map(|(cid, m)| (*cid, m.sst_id))
                .collect();

            let err = exec_sql_on_shard_bound(
                shard,
                "DROP TABLE parents",
                &[],
                true,
                st.max_vm_steps,
            )
            .expect_err("dropping parent with interleaved child must fail");
            assert!(
                err.contains("interleaved"),
                "unexpected error: {err}"
            );
            assert!(
                shard.catalog.find_table("parents").is_some(),
                "parents must remain in catalog"
            );
            assert!(
                shard.catalog.find_table("children").is_some(),
                "children must remain in catalog"
            );
            assert_eq!(shard.uncommitted_dropped_cfs, prev_dropped);
            let after_sst_ids: Vec<(u32, u64)> = shard
                .uncommitted_ssts
                .iter()
                .map(|(cid, m)| (*cid, m.sst_id))
                .collect();
            assert_eq!(after_sst_ids, prev_sst_ids);

            let (_cols, rows) = shard
                .db
                .query_rows_with_columns(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='parents'",
                )
                .expect("query sqlite_master");
            assert_eq!(rows.len(), 1, "parents table must remain in SQLite");
        }
    }

    #[test]
    fn create_table_validates_catalog_before_sqlite() {
        let store = Arc::new(InMemoryClusterStore::new());
        let (lane, _s0, _bg_rx) = make_lane_with_cfg(MdnodeConfig::default(), store);

        let r = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE t_seed (id INT PRIMARY KEY)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        });
        assert!(matches!(r, RpcResponse::Exec { .. }));

        {
            let st = unsafe { lane.get_mut() };
            let shard = st.open_shards.shards.get_mut(&1).expect("shard 1");
            let err = exec_sql_on_shard_bound(
                shard,
                "CREATE TABLE orphan_child (id INT PRIMARY KEY) INTERLEAVE IN PARENT missing_parent",
                &[],
                true,
                st.max_vm_steps,
            )
            .expect_err("CREATE TABLE with missing interleave parent must fail");
            assert!(
                err.contains("missing_parent"),
                "unexpected error: {err}"
            );
            assert!(
                shard.catalog.find_table("orphan_child").is_none(),
                "orphan_child must not be in catalog"
            );
            let (_cols, rows) = shard
                .db
                .query_rows_with_columns(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='orphan_child'",
                )
                .expect("query sqlite_master");
            assert!(
                rows.is_empty(),
                "orphan_child must not be created in SQLite when catalog validation fails"
            );
        }
    }
}
