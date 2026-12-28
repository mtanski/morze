//! Shared-nothing lane reactor executing `morzedb` RPCs on pooled `reactor::Fiber`s.
//!
//! Each lane thread owns its assigned shards (`shard_id % lanes == lane_idx`)
//! through [`LaneState`] (`UnsafeCell` + `unsafe impl Sync`) with zero
//! `Mutex`/`RwLock` on hot paths. Background compaction, split, outbox, GC,
//! and temp-pin jobs are sent to the worker thread over a lock-free `rtrb`
//! SPSC ring.

mod dispatch;
mod handlers_admin;
mod handlers_sql;
mod shard;
mod sql_helpers;
#[cfg(test)]
mod tests_core;
#[cfg(test)]
mod tests_runtime;
mod tx;
mod wal;

use std::cell::UnsafeCell;
use std::collections::{BTreeMap, VecDeque};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::Instant;

use morze_auth::{
    hash_tenant_id, Action, AllowAllAuth, AuthenticatedSession, Authenticator, Authorizer,
    ConnectionAuthMiddleware,
};
use morze_log::DEFAULT_MAX_SEGMENT_BYTES;
use morze_logging::{LaneLogger, TAG_COMPACT, TAG_SEAL};
use morze_lsm::{LaneBlockCache, LsmConfig, LsmManifest};
use morze_metrics::{LaneMetricsWriter, MetricDef};
use morzedb_proto::{
    ErrorCode, OutboxEntry, RpcErrorPayload, RpcRequest, RpcResponse, MAX_ROWS_PER_PAGE,
};
use morzedb_turso_lsm::store::SstChunkStore;
use rtrb::Producer;
use turso_core::{RowStorageEngine, Value};

use crate::cluster::{now_ms, ClusterMetaStore, LeaseStatus};
use crate::config::DbnodeConfig;
use crate::meta::{ShardRecord, ShardZero};
use crate::outbox::MAX_TEMP_PIN_TTL_MS;

use self::handlers_admin::{
    handle_compact, handle_ddl, handle_health, handle_outbox_apply, handle_query_outbox,
    handle_scan_range, handle_skip_scan, handle_split, handle_sync_routes, handle_temp_pin,
};
use self::handlers_sql::{
    handle_exec, handle_exec_batch, handle_query, handle_tx_begin, handle_tx_commit,
    handle_tx_rollback, handle_tx_step,
};
use self::shard::{next_sst_chunk_base, OpenShardCache};
use self::tx::TxTable;

pub use self::sql_helpers::{
    checked_shard_manifest_chunk_id, checked_shard_wal_frame_chunk_id, quote_ident,
    render_sql_with_params, validate_savepoint_name,
};
pub use self::tx::MAX_LOCK_WAITERS;

/// Reserved column family storing shard-internal metadata atomically inside
/// `morze-lsm` and `morze-log` (`MDBC` v2 batches).
pub const SYS_META_CF_ID: u32 = 0xFFFF_0000;

/// Maximum number of buffered `rtrb` background jobs per lane.
pub const BG_RING_CAP: usize = 256;
/// Default temp-pin TTL if the client passes `0`.
const DEFAULT_TEMP_PIN_TTL_MS: u64 = 10_000;
/// Maximum number of recently applied outbox records retained per shard.
const MAX_OUTBOX_APPLIED: usize = 1_024;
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
pub(super) struct ClusterChunkStore {
    pub(super) store: Arc<dyn ClusterMetaStore>,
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

/// Shared-nothing lane state wrapped in `UnsafeCell` (zero `Mutex`/`RwLock` on hot paths).
///
/// Only the single owning lane thread ever dereferences `inner`.
pub struct LaneState {
    inner: UnsafeCell<LaneInner>,
}

// SAFETY: A `LaneState` instance is moved to exactly one lane thread and never
// shared concurrently across threads.
unsafe impl Sync for LaneState {}

pub(in crate::lane) struct LaneInner {
    pub(super) _lane_idx: usize,
    pub(super) lane_count: usize,
    pub(super) node_id: u64,
    pub(super) pool_id: u32,
    pub(super) tenant_id: String,
    pub(super) owner_addr: String,
    pub(super) started_at: Instant,
    pub(super) cached_ts_us: u64,
    pub(super) split_threshold_bytes: u64,
    pub(super) max_wal_segment_bytes: u64,
    pub(super) memtable_budget_bytes: usize,
    pub(super) lsm_cfg: LsmConfig,
    pub(super) slow_query_ms: u64,
    pub(super) reply_timeout_ms: u64,
    pub(super) max_vm_steps: Option<u64>,
    pub(super) dedupe_ring_cap: usize,
    pub(super) cluster_store: Arc<dyn ClusterMetaStore>,
    pub(super) shard_zero: ShardZero,
    pub(super) shard_route_cache: BTreeMap<u64, (u64, ShardRecord)>,
    pub(super) lease_status: Arc<LeaseStatus>,
    pub(super) open_shards: OpenShardCache,
    pub(super) split_dedupe: VecDeque<((u64, u64), RpcResponse)>,
    pub(super) tx_table: TxTable,
    pub(super) block_cache: LaneBlockCache,
    pub(super) bg_tx: Producer<BgJob>,
    pub(super) committed_seq: u64,
    pub(super) next_sst_chunk_id: u128,
    pub(super) auth_middleware: ConnectionAuthMiddleware,
    pub(super) tenant_hash: u64,
    pub(super) allow_all_session: Option<AuthenticatedSession>,
    pub(super) cached_auth: Option<(Vec<u8>, AuthenticatedSession)>,
    pub(super) logger: LaneLogger,
    pub(super) metrics: LaneMetricsWriter,
    pub(super) reqs_since_metrics_flush: u64,
    pub(super) slow_queries_total: u64,
    pub(super) next_fiber_id: u64,
}

impl LaneState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lane_idx: usize,
        cfg: &DbnodeConfig,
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
                lsm_cfg: {
                    let mut lsm = cfg.lsm.clone();
                    lsm.tombstone_compaction_ratio = cfg.tombstone_compaction_ratio;
                    lsm.clamped_waste_threshold = cfg.clamped_waste_threshold;
                    lsm
                },
                slow_query_ms: cfg.slow_query_ms,
                reply_timeout_ms: cfg.reply_timeout_ms,
                max_vm_steps: cfg.max_vm_steps,
                dedupe_ring_cap: cfg.dedupe_ring_cap.max(1),
                cluster_store,
                shard_zero,
                shard_route_cache: BTreeMap::new(),
                lease_status,
                open_shards: OpenShardCache::new(cfg.max_open_shards),
                split_dedupe: VecDeque::new(),
                tx_table: TxTable::new(lane_idx),
                block_cache,
                bg_tx,
                committed_seq: 1,
                next_sst_chunk_id: next_sst_chunk_base(cfg.node_id, lane_idx),
                auth_middleware: ConnectionAuthMiddleware::new(
                    auth.authenticator,
                    auth.authorizer,
                ),
                tenant_hash: hash_tenant_id(&cfg.tenant_id),
                allow_all_session: None,
                cached_auth: None,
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
    pub(in crate::lane) unsafe fn get_mut(&self) -> &mut LaneInner {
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
        // Apply any deferred compaction reloads before flushing shards.
        self.apply_pending_reloads();
        let st = unsafe { self.get_mut() };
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

    // 2. Authentication & authorization via lane-local ConnectionAuthMiddleware session cache.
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

pub(super) fn rpc_err(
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
