//! Shared-nothing per-lane execution engine, session-level authentication
//! middleware, background job messages, and RPC dispatcher for `dbnode`.

pub mod auth;
pub mod handlers_admin;
pub mod handlers_ops;
pub mod handlers_sql;
pub mod handlers_tx;
pub mod open;
pub mod shard;
pub mod sql_helpers;
pub mod types;

use std::collections::HashMap;
use std::sync::Arc;

use morze_auth::Action;
use morze_logging::{LaneLogger, LogFields, TAG_AUTH};
use morze_metrics::{
    CounterId, GaugeAgg, GaugeDef, GaugeId, HistogramId, LaneMetricsWriter, MetricDef,
};
use morzedb_proto::{ErrorCode, RpcErrorPayload, RpcRequest, RpcResponse, TableGroupInfo};
use reactor::{LaneCell, WakeSender};
use turso_core::RowStorageEngine;

use crate::backend::DbFsBackend;
use crate::config::DbnodeConfig;
use crate::lane_fs::LaneLfsBridge;
use crate::leases::LeaseStatus;
use crate::meta::{RouteSnapshot, ShardZero, SyncRoutesPage};
use crate::meta_codec::{ShardRecord, TableGroupRecord};
use crate::outbox::TempPinTable;
use crate::shard_storage::LfsShardStorage;

pub use auth::{roles_from_capability_mask, LaneAuth};
pub use handlers_admin::parse_create_table_group_ddl;
pub use open::AsyncOnlySstStore;
pub use shard::{
    encode_catalog_bytes, serde_json_decode_catalog, DdlLogEntry, DedupeOutcome, OpenShard,
    OpenShardCache, PendingReloadManifest, ShardDedupeRing, ShardExecSnapshot, ShardLock, TxEntry,
    TxTable,
};
pub use types::{
    BgJob, BgOffloadReq, BgOffloadResp, BuiltFlushBatch, DbFiberOp, DbFiberOutcome, LaneControl,
    LaneStepOutcome, LaneWalSink, OpenedShardData, PreparedDdlTx,
};

/// Dedicated system metadata column family ID (outbox rows and internal state).
pub const SYS_META_CF_ID: u32 = 0xFFFF_0000;

/// Key prefix in `SYS_META_CF_ID` storing durable per-source outbox watermarks.
pub const OUTBOX_WM_KEY_PREFIX: &[u8] = b"outbox_wm/";

/// Default SPSC ring capacity between each lane and the background worker.
pub const BG_RING_CAP: usize = 256;

/// Maximum cached authenticated peer sessions per lane.
pub const MAX_PEER_SESSIONS: usize = 4096;

/// Maximum retained outbox applied sequence entries per shard.
pub const MAX_OUTBOX_APPLIED: usize = 1024;

/// Maximum retained DDL log entries per shard.
pub const MAX_DDL_LOG: usize = 1024;

/// Default interactive transaction TTL in milliseconds.
pub const DEFAULT_TX_TTL_MS: u64 = 30_000;

/// Maximum interactive transaction TTL in milliseconds.
pub const MAX_TX_TTL_MS: u64 = 300_000;

/// Default bounded TTL for multi-lane prepared DDL shard locks.
pub const DEFAULT_DDL_LOCK_TTL_MS: u64 = 5_000;

pub const CTR_REQUESTS: CounterId = CounterId(0);
pub const CTR_ERRORS: CounterId = CounterId(1);
pub const CTR_EXEC_COMMITS: CounterId = CounterId(2);
pub const CTR_QUERIES: CounterId = CounterId(3);
pub const CTR_DEDUPE_HITS: CounterId = CounterId(4);
pub const CTR_AUTH_DENIED: CounterId = CounterId(5);
pub const CTR_SPLITS: CounterId = CounterId(6);
pub const CTR_OUTBOX_APPLIED: CounterId = CounterId(7);

pub const GAUGE_OPEN_SHARDS: GaugeId = GaugeId(0);
pub const GAUGE_MEMTABLE_BYTES: GaugeId = GaugeId(1);
pub const GAUGE_ACTIVE_TXS: GaugeId = GaugeId(2);

pub const HIST_RPC_US: HistogramId = HistogramId(0);

pub const METRIC_COUNTERS: &[MetricDef] = &[
    MetricDef::new("requests_total", "Total RPC requests dispatched."),
    MetricDef::new("errors_total", "Total RPC error responses returned."),
    MetricDef::new("exec_commits_total", "Total durable Exec/Tx commits."),
    MetricDef::new("queries_total", "Total read-only Query RPCs executed."),
    MetricDef::new("dedupe_hits_total", "Total idempotency cache hits."),
    MetricDef::new("auth_denied_total", "Total unauthenticated/denied RPCs."),
    MetricDef::new("splits_total", "Total shard splits completed."),
    MetricDef::new("outbox_applied_total", "Total outbox entries applied."),
];

pub const METRIC_GAUGES: &[GaugeDef] = &[
    GaugeDef::new("open_shards", "Currently open shards on lane.", GaugeAgg::Sum),
    GaugeDef::new(
        "memtable_bytes",
        "Total live memtable bytes across open shards.",
        GaugeAgg::Sum,
    ),
    GaugeDef::new("active_txs", "Active interactive transactions.", GaugeAgg::Sum),
];

pub const METRIC_HISTOGRAMS: &[MetricDef] = &[MetricDef::new(
    "rpc_latency_us",
    "RPC handler execution latency in microseconds.",
)];

/// Shared-nothing execution state owned exclusively by one lane thread.
pub struct LaneState {
    pub lane_idx: usize,
    pub lanes: usize,
    pub node_id: u64,
    pub owner_addr: String,
    pub cfg: DbnodeConfig,
    pub started_at_ms: u64,
    pub auth: LaneAuth,
    pub shards: OpenShardCache,
    pub txs: TxTable,
    pub temp_pins: TempPinTable,
    pub routes: Arc<RouteSnapshot>,
    pub standalone_shard0: Option<Arc<LaneCell<ShardZero>>>,
    pub standalone_storage: Option<Arc<LaneCell<LfsShardStorage>>>,
    pub backend: Option<Arc<dyn DbFsBackend>>,
    pub host_lease: Arc<LeaseStatus>,
    pub bg_tx: WakeSender<BgJob>,
    pub lfs_bridge: Option<LaneLfsBridge>,
    pub metrics: Option<LaneMetricsWriter>,
    pub logger: Option<LaneLogger>,
    pub ddl_dedupe: ShardDedupeRing,
    pub split_dedupe: ShardDedupeRing,
    pub prepared_ddls: HashMap<(u64, u64), PreparedDdlTx>,
    pub(crate) wal_sinks: HashMap<u64, Arc<LaneWalSink>>,
}

impl LaneState {
    /// Server-mode constructor decoupled from `ShardZero` and `LfsShardStorage`.
    #[allow(clippy::too_many_arguments)]
    pub fn new_for_server(
        lane_idx: usize,
        lanes: usize,
        cfg: DbnodeConfig,
        auth: LaneAuth,
        routes: Arc<RouteSnapshot>,
        backend: Option<Arc<dyn DbFsBackend>>,
        host_lease: Arc<LeaseStatus>,
        bg_tx: WakeSender<BgJob>,
        started_at_ms: u64,
    ) -> Self {
        let dedupe_cap = cfg.dedupe_ring_cap;
        let max_open = cfg.max_open_shards;
        let node_id = cfg.node_id;
        let owner_addr = cfg.bind_addr.to_string();
        Self {
            lane_idx,
            lanes: lanes.max(1),
            node_id,
            owner_addr,
            cfg,
            started_at_ms,
            auth,
            shards: OpenShardCache::new(max_open),
            txs: TxTable::new(),
            temp_pins: TempPinTable::new(),
            routes,
            standalone_shard0: None,
            standalone_storage: None,
            backend,
            host_lease,
            bg_tx,
            lfs_bridge: None,
            metrics: None,
            logger: None,
            ddl_dedupe: ShardDedupeRing::new(dedupe_cap),
            split_dedupe: ShardDedupeRing::new(dedupe_cap),
            prepared_ddls: HashMap::new(),
            wal_sinks: HashMap::new(),
        }
    }

    /// Standalone constructor for direct single-lane execution and unit tests.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lane_idx: usize,
        lanes: usize,
        cfg: DbnodeConfig,
        auth: LaneAuth,
        storage: Arc<LaneCell<LfsShardStorage>>,
        shard0: Arc<LaneCell<ShardZero>>,
        backend: Arc<dyn DbFsBackend>,
        host_lease: Arc<LeaseStatus>,
        bg_tx: WakeSender<BgJob>,
        started_at_ms: u64,
    ) -> Self {
        let routes = shard0.with(ShardZero::route_snapshot);
        let dedupe_cap = cfg.dedupe_ring_cap;
        let max_open = cfg.max_open_shards;
        let node_id = cfg.node_id;
        let owner_addr = cfg.bind_addr.to_string();
        Self {
            lane_idx,
            lanes: lanes.max(1),
            node_id,
            owner_addr,
            cfg,
            started_at_ms,
            auth,
            shards: OpenShardCache::new(max_open),
            txs: TxTable::new(),
            temp_pins: TempPinTable::new(),
            routes,
            standalone_shard0: Some(shard0),
            standalone_storage: Some(storage),
            backend: Some(backend),
            host_lease,
            bg_tx,
            lfs_bridge: None,
            metrics: None,
            logger: None,
            ddl_dedupe: ShardDedupeRing::new(dedupe_cap),
            split_dedupe: ShardDedupeRing::new(dedupe_cap),
            prepared_ddls: HashMap::new(),
            wal_sinks: HashMap::new(),
        }
    }

    /// Return the latest route epoch from standalone `ShardZero` or `self.routes`.
    pub fn latest_route_epoch(&self) -> u64 {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(ShardZero::latest_route_epoch)
        } else {
            self.routes.latest_route_epoch()
        }
    }

    /// Look up a shard record from standalone `ShardZero` or `self.routes`.
    pub fn get_shard(&self, shard_id: u64) -> Option<ShardRecord> {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(|s| s.get_shard(shard_id))
        } else {
            self.routes.get_shard(shard_id)
        }
    }

    /// Paginate routes from standalone `ShardZero` or `self.routes`.
    pub fn sync_routes(
        &self,
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    ) -> SyncRoutesPage {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(|s| s.sync_routes(since_route_epoch, after_shard_id, limit))
        } else {
            self.routes
                .sync_routes(since_route_epoch, after_shard_id, limit)
        }
    }

    /// Return all table groups from standalone `ShardZero` or `self.routes`.
    pub fn table_groups_info(&self) -> Vec<TableGroupInfo> {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(ShardZero::table_groups_info)
        } else {
            self.routes.table_groups_info()
        }
    }

    /// Look up a table group by name from standalone `ShardZero` or `self.routes`.
    pub fn get_table_group_by_name(&self, name: &str) -> Option<TableGroupRecord> {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(|s| s.get_table_group_by_name(name).cloned())
        } else {
            self.routes.get_table_group_by_name(name).cloned()
        }
    }

    /// Return all shards in `group_id` from standalone `ShardZero` or `self.routes`.
    pub fn shards_in_group(&self, group_id: u64) -> Vec<ShardRecord> {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(|s| s.shards_in_group(group_id))
        } else {
            self.routes.shards_in_group(group_id)
        }
    }

    /// Return all shards owned by `node_id` from standalone `ShardZero` or `self.routes`.
    pub fn shards_owned_by_node(&self, node_id: u64) -> Vec<ShardRecord> {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(|s| s.shards_owned_by_node(node_id))
        } else {
            self.routes.shards_owned_by_node(node_id)
        }
    }

    /// Return all known shard IDs in ascending order.
    pub fn all_shard_ids(&self) -> Vec<u64> {
        if let Some(ref s0) = self.standalone_shard0 {
            s0.with(ShardZero::all_shard_ids)
        } else {
            self.routes.all_shard_ids()
        }
    }

    /// Attach a per-lane metrics writer.
    pub fn with_metrics(mut self, metrics: LaneMetricsWriter) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Attach a per-lane non-blocking structured logger.
    pub fn with_logger(mut self, logger: LaneLogger) -> Self {
        self.logger = Some(logger);
        self
    }

    /// Attach a cooperative non-blocking [`LaneLfsBridge`].
    pub fn with_lfs_bridge(mut self, bridge: LaneLfsBridge) -> Self {
        self.lfs_bridge = Some(bridge);
        self
    }

    /// Non-blockingly enqueue a background job onto the lane's SPSC ring.
    pub fn try_enqueue_bg(&mut self, job: BgJob) -> bool {
        self.bg_tx.try_send(job).is_ok()
    }

    /// Return the required [`Action`] for `req`, or `None` for `Health` and `Hello`.
    pub fn required_action(req: &RpcRequest) -> Option<Action> {
        match req {
            RpcRequest::Health | RpcRequest::Hello { .. } => None,
            RpcRequest::Query { .. }
            | RpcRequest::ScanRange { .. }
            | RpcRequest::SkipScanPrefixes { .. }
            | RpcRequest::QueryOutbox { .. }
            | RpcRequest::SyncRoutes { .. } => Some(Action::Read),
            RpcRequest::Exec { .. }
            | RpcRequest::ExecBatch { .. }
            | RpcRequest::TxBegin { .. }
            | RpcRequest::TxStep { .. }
            | RpcRequest::TxCommit { .. }
            | RpcRequest::TxRollback { .. }
            | RpcRequest::OutboxApply { .. }
            | RpcRequest::TempPin { .. } => Some(Action::Write),
            RpcRequest::Ddl { .. } => Some(Action::Ddl),
            RpcRequest::Split { .. } | RpcRequest::Compact { .. } | RpcRequest::Drain { .. } => {
                Some(Action::Admin)
            }
        }
    }

    /// Return `true` for RPCs that must be fenced by a valid node host lease.
    ///
    /// Covers both mutating RPCs and read RPCs (`Query`, `ScanRange`,
    /// `SkipScanPrefixes`, `QueryOutbox`). Keeps `Health`, `Hello`,
    /// `SyncRoutes`, `Drain`, and `TxRollback` exempt.
    pub fn is_lease_fenced_rpc(req: &RpcRequest) -> bool {
        !matches!(
            req,
            RpcRequest::Health
                | RpcRequest::Hello { .. }
                | RpcRequest::SyncRoutes { .. }
                | RpcRequest::Drain { .. }
                | RpcRequest::TxRollback { .. }
        )
    }

    /// Return `true` for RPCs that mutate lane or shard state and must be
    /// fenced by a valid node host lease.
    pub fn is_mutating_rpc(req: &RpcRequest) -> bool {
        matches!(
            req,
            RpcRequest::Exec { .. }
                | RpcRequest::ExecBatch { .. }
                | RpcRequest::TxBegin { .. }
                | RpcRequest::TxStep { .. }
                | RpcRequest::TxCommit { .. }
                | RpcRequest::Ddl { .. }
                | RpcRequest::OutboxApply { .. }
                | RpcRequest::TempPin { .. }
                | RpcRequest::Split { .. }
                | RpcRequest::Compact { .. }
        )
    }

    /// Verify that this node's host lease is still valid before mutating state.
    ///
    /// On lease loss or expiry, latches `host_lease` as lost, evicts every open
    /// shard owned by this lane (aborting any attached txs and prepared DDLs),
    /// and returns [`ErrorCode::LeaseLost`].
    pub fn require_valid_host_lease(&mut self, now_ms: u64) -> Result<(), RpcErrorPayload> {
        if self.host_lease.is_valid(now_ms) {
            return Ok(());
        }
        self.host_lease.mark_lost();
        let sids = self.shards.shard_ids();
        for sid in sids {
            self.evict_poisoned_shard(sid, now_ms);
        }
        Err(RpcErrorPayload {
            code: ErrorCode::LeaseLost,
            message: format!("node {} host lease lost or expired", self.node_id),
            latest_route_epoch: self.latest_route_epoch(),
            owner_node_id: self.node_id,
            owner_addr: self.owner_addr.clone(),
        })
    }

    /// Dispatch a single RPC request, enforcing fail-closed session auth on all
    /// non-`Health`/non-`Hello` operations.
    pub fn dispatch_rpc(
        &mut self,
        peer_key: u64,
        req: RpcRequest,
        deadline_ms: u64,
        now_ms: u64,
    ) -> LaneStepOutcome {
        if let Some(m) = self.metrics.as_mut() {
            m.inc_counter_id(CTR_REQUESTS);
        }
        if deadline_ms != 0 && now_ms > deadline_ms && !matches!(req, RpcRequest::Health) {
            return LaneStepOutcome::Immediate(self.err_response(
                ErrorCode::Overloaded,
                "request deadline exceeded".to_string(),
            ));
        }
        if let Some(action) = Self::required_action(&req) {
            if let Err(code) = self.auth.authorize_peer(peer_key, action, now_ms) {
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter_id(CTR_AUTH_DENIED);
                    m.inc_counter_id(CTR_ERRORS);
                }
                if let Some(log) = self.logger.as_mut() {
                    log.warn_fields(
                        now_ms.saturating_mul(1000),
                        TAG_AUTH,
                        LogFields::new()
                            .code(code as i64)
                            .msg("peer authorization denied"),
                    );
                }
                let msg = match code {
                    ErrorCode::Unauthenticated => "authentication required".to_string(),
                    _ => format!("action {action:?} not permitted"),
                };
                return LaneStepOutcome::Immediate(self.err_response(code, msg));
            }
        }
        LaneStepOutcome::Immediate(self.dispatch_rpc_authorized(peer_key, req, now_ms))
    }

    /// Dispatch an already-authorized RPC request (used after ingress auth on
    /// cross-lane steered requests).
    pub fn dispatch_rpc_authorized(
        &mut self,
        peer_key: u64,
        req: RpcRequest,
        now_ms: u64,
    ) -> RpcResponse {
        if Self::is_lease_fenced_rpc(&req) {
            if let Err(err) = self.require_valid_host_lease(now_ms) {
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter_id(CTR_ERRORS);
                    m.set_gauge_id(GAUGE_OPEN_SHARDS, self.shards.len() as u64);
                    m.set_gauge_id(GAUGE_MEMTABLE_BYTES, self.shards.total_memtable_bytes() as u64);
                    m.set_gauge_id(GAUGE_ACTIVE_TXS, self.txs.len() as u64);
                }
                return RpcResponse::Error(err);
            }
        }
        let resp = match req {
            RpcRequest::Health => self.handle_health(now_ms),
            RpcRequest::Hello {
                auth_token,
                tenant_id,
            } => self.handle_hello(peer_key, &auth_token, &tenant_id, now_ms),
            RpcRequest::Exec {
                shard_id,
                route_epoch,
                client_instance_id,
                request_id,
                sql,
                params,
            } => self.handle_exec(
                shard_id,
                route_epoch,
                client_instance_id,
                request_id,
                &sql,
                &params,
                now_ms,
            ),
            RpcRequest::ExecBatch {
                shard_id,
                route_epoch,
                client_instance_id,
                request_id,
                statements,
            } => self.handle_exec_batch(
                shard_id,
                route_epoch,
                client_instance_id,
                request_id,
                &statements,
                now_ms,
            ),
            RpcRequest::Query {
                shard_id,
                route_epoch,
                sql,
                params,
                limit,
                cursor,
            } => self.handle_query(shard_id, route_epoch, &sql, &params, limit, &cursor, now_ms),
            RpcRequest::TxBegin {
                shard_id,
                route_epoch,
                ttl_ms,
            } => self.handle_tx_begin(peer_key, shard_id, route_epoch, ttl_ms, now_ms),
            RpcRequest::TxStep {
                shard_id,
                tx_id,
                sql,
                params,
                savepoint_op,
            } => self.handle_tx_step(
                peer_key,
                shard_id,
                tx_id,
                &sql,
                &params,
                savepoint_op,
                now_ms,
            ),
            RpcRequest::TxCommit {
                shard_id,
                tx_id,
                client_instance_id,
                request_id,
            } => self.handle_tx_commit(
                peer_key,
                shard_id,
                tx_id,
                client_instance_id,
                request_id,
                now_ms,
            ),
            RpcRequest::TxRollback { shard_id, tx_id } => {
                self.handle_tx_rollback(peer_key, shard_id, tx_id, now_ms)
            }
            RpcRequest::Ddl {
                group_name,
                ddl_sql,
                client_instance_id,
                request_id,
            } => self.handle_ddl(&group_name, &ddl_sql, client_instance_id, request_id, now_ms),
            RpcRequest::Split {
                shard_id,
                split_key,
                client_instance_id,
                request_id,
            } => self.handle_split(shard_id, &split_key, client_instance_id, request_id, now_ms),
            RpcRequest::Compact {
                shard_id,
                cf_id,
                force_rewrite_clamped,
                major,
            } => self.handle_compact(shard_id, cf_id, force_rewrite_clamped, major, now_ms),
            RpcRequest::ScanRange {
                shard_id,
                route_epoch,
                cf_id,
                low_key,
                high_key,
                limit,
            } => self.handle_scan_range(
                shard_id,
                route_epoch,
                cf_id,
                &low_key,
                &high_key,
                limit,
                now_ms,
            ),
            RpcRequest::SkipScanPrefixes {
                shard_id,
                route_epoch,
                cf_id,
                prefix_len,
                start_key,
                limit,
            } => self.handle_skip_scan(
                shard_id,
                route_epoch,
                cf_id,
                prefix_len,
                &start_key,
                limit,
                now_ms,
            ),
            RpcRequest::OutboxApply {
                target_shard_id,
                source_shard_id,
                entries,
            } => self.handle_outbox_apply(target_shard_id, source_shard_id, &entries, now_ms),
            RpcRequest::QueryOutbox { shard_id, limit } => {
                self.handle_query_outbox(shard_id, limit, now_ms)
            }
            RpcRequest::TempPin {
                target_hash,
                ttl_ms,
                client_instance_id,
                request_id,
            } => self.handle_temp_pin(target_hash, ttl_ms, client_instance_id, request_id, now_ms),
            RpcRequest::SyncRoutes {
                since_route_epoch,
                after_shard_id,
                limit,
            } => self.handle_sync_routes(since_route_epoch, after_shard_id, limit),
            RpcRequest::Drain { timeout_ms } => self.handle_drain(timeout_ms, now_ms),
        };
        if let Some(m) = self.metrics.as_mut() {
            if matches!(resp, RpcResponse::Error(_)) {
                m.inc_counter_id(CTR_ERRORS);
            }
            m.set_gauge_id(GAUGE_OPEN_SHARDS, self.shards.len() as u64);
            m.set_gauge_id(GAUGE_MEMTABLE_BYTES, self.shards.total_memtable_bytes() as u64);
            m.set_gauge_id(GAUGE_ACTIVE_TXS, self.txs.len() as u64);
        }
        resp
    }

    /// Convenience wrapper returning the immediate [`RpcResponse`].
    pub fn dispatch_rpc_immediate(
        &mut self,
        peer_key: u64,
        req: RpcRequest,
        deadline_ms: u64,
        now_ms: u64,
    ) -> RpcResponse {
        match self.dispatch_rpc(peer_key, req, deadline_ms, now_ms) {
            LaneStepOutcome::Immediate(r) => r,
            LaneStepOutcome::Yield(_) => self.err_response(
                ErrorCode::IoError,
                "unexpected async yield in immediate dispatch".to_string(),
            ),
        }
    }

    pub(crate) fn err_response(&self, code: ErrorCode, message: String) -> RpcResponse {
        RpcResponse::Error(RpcErrorPayload {
            code,
            message,
            latest_route_epoch: self.latest_route_epoch(),
            owner_node_id: self.node_id,
            owner_addr: self.owner_addr.clone(),
        })
    }

    /// Attach a deferred manifest reload; applies immediately if unlocked.
    pub fn set_pending_reload(
        &mut self,
        shard_id: u64,
        reload: PendingReloadManifest,
        now_ms: u64,
    ) -> Result<bool, String> {
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let Some(shard) = self.shards.get_mut(shard_id) else {
            return Err(format!("shard {shard_id} is not open"));
        };
        shard.pending_reload = Some(reload);
        shard.apply_pending_reload(now_ms)
    }

    /// Reap an expired interactive transaction or expired prepared DDL lock on
    /// `shard_id`, restoring snapshots, releasing the lock, and applying any
    /// deferred manifest reload. Returns `true` if a lock was reaped.
    pub fn reap_shard_if_expired(&mut self, shard_id: u64, now_ms: u64) -> bool {
        let mut reaped = false;
        if !self.prepared_ddls.is_empty() {
            let expired_ddl_keys: Vec<(u64, u64)> = self
                .prepared_ddls
                .iter()
                .filter(|(_, p)| {
                    now_ms >= p.expires_at_ms
                        && p.shard_snapshots.iter().any(|(sid, _)| *sid == shard_id)
                })
                .map(|(k, _)| *k)
                .collect();
            for (cid, rid) in expired_ddl_keys {
                self.abort_ddl(cid, rid, now_ms);
                reaped = true;
            }
        }
        let expired_tx_id = self.shards.get(shard_id).and_then(|s| {
            if s.lock.is_expired(now_ms) {
                s.lock.owner()
            } else {
                None
            }
        });
        if let Some(tx_id) = expired_tx_id {
            let _ = self.txs.remove(tx_id);
            if self
                .shards
                .get(shard_id)
                .is_some_and(|s| s.lock.owner() == Some(tx_id))
            {
                if self.rollback_shard_or_evict(shard_id, now_ms, true, false) {
                    if let Some(shard) = self.shards.get_mut(shard_id) {
                        shard.lock.release(tx_id);
                        let _ = shard.apply_pending_reload(now_ms);
                    }
                    reaped = true;
                }
            }
            self.shards.refresh_shard_memtable_bytes(shard_id);
        }
        reaped
    }

    /// Reap all expired interactive transactions and expired prepared DDL locks,
    /// roll back their overlays, release shard locks, and apply deferred reloads.
    pub fn reap_expired_txs(&mut self, now_ms: u64) -> usize {
        if self.prepared_ddls.is_empty() && self.txs.is_empty() {
            return 0;
        }
        let mut count = 0usize;
        if !self.prepared_ddls.is_empty() {
            let expired_ddl_keys: Vec<(u64, u64)> = self
                .prepared_ddls
                .iter()
                .filter(|(_, p)| now_ms >= p.expires_at_ms)
                .map(|(k, _)| *k)
                .collect();
            for (cid, rid) in expired_ddl_keys {
                self.abort_ddl(cid, rid, now_ms);
                count = count.saturating_add(1);
            }
        }
        if !self.txs.is_empty() {
            let expired = self.txs.reap_expired(now_ms);
            count = count.saturating_add(expired.len());
            for (shard_id, tx_id) in expired {
                if self
                    .shards
                    .get(shard_id)
                    .is_some_and(|s| s.lock.owner() == Some(tx_id))
                {
                    if self.rollback_shard_or_evict(shard_id, now_ms, true, false) {
                        if let Some(shard) = self.shards.get_mut(shard_id) {
                            shard.lock.release(tx_id);
                            let _ = shard.apply_pending_reload(now_ms);
                        }
                    }
                }
                self.shards.refresh_shard_memtable_bytes(shard_id);
            }
        }
        let shard_ids = self.shards.shard_ids();
        for sid in shard_ids {
            let mut cleared = false;
            if self
                .shards
                .get(sid)
                .is_some_and(|s| s.lock.is_expired(now_ms))
            {
                if self.rollback_shard_or_evict(sid, now_ms, true, false) {
                    if let Some(shard) = self.shards.get_mut(sid) {
                        shard.lock.force_release();
                        let _ = shard.apply_pending_reload(now_ms);
                        cleared = true;
                    }
                }
            }
            if cleared {
                self.shards.refresh_shard_memtable_bytes(sid);
            }
        }
        count
    }

    /// Complete a deferred shard eviction once all in-flight operations have cleared.
    pub fn maybe_complete_pending_evict(&mut self, shard_id: u64, now_ms: u64) -> bool {
        let should_evict = self
            .shards
            .get(shard_id)
            .is_some_and(|s| s.pending_evict && !s.is_busy());
        if should_evict {
            self.evict_poisoned_shard(shard_id, now_ms);
            true
        } else {
            false
        }
    }

    /// Return `true` when lane-wide unflushed memtable usage has reached
    /// `memtable_budget_bytes` (`0` disables enforcement).
    pub fn is_memtable_backpressured(&self) -> bool {
        self.cfg.memtable_budget_bytes > 0
            && self.shards.total_memtable_bytes() >= self.cfg.memtable_budget_bytes
    }

    /// Roll back SQLite transaction state, LSM overlay state, and optionally
    /// reparse the in-memory SQLite schema. If any step fails, evict the shard
    /// so divergent in-memory state can never be served, and return `false`.
    pub fn rollback_shard_or_evict(
        &mut self,
        shard_id: u64,
        now_ms: u64,
        sql_rollback: bool,
        reparse_schema: bool,
    ) -> bool {
        self.rollback_shard_with_snap_or_evict(shard_id, now_ms, sql_rollback, None, reparse_schema)
    }

    /// Same as [`Self::rollback_shard_or_evict`], optionally restoring a
    /// [`ShardExecSnapshot`] between `engine.rollback()` and schema reparse.
    pub(crate) fn rollback_shard_with_snap_or_evict(
        &mut self,
        shard_id: u64,
        now_ms: u64,
        sql_rollback: bool,
        snap: Option<shard::ShardExecSnapshot>,
        reparse_schema: bool,
    ) -> bool {
        let ok = if let Some(shard) = self.shards.get_mut(shard_id) {
            let mut ok = true;
            if sql_rollback {
                if let Err(e) = shard.db.execute("ROLLBACK") {
                    if !e
                        .to_string()
                        .to_ascii_lowercase()
                        .contains("no transaction is active")
                    {
                        ok = false;
                    }
                }
            }
            if shard.db.engine.rollback().is_err() {
                ok = false;
            }
            if let Some(snap) = snap {
                shard.restore_exec_state(snap);
            }
            if reparse_schema && shard.db.conn.force_reparse_schema_without_publish().is_err() {
                ok = false;
            }
            ok
        } else {
            return false;
        };
        if !ok {
            self.evict_poisoned_shard(shard_id, now_ms);
            return false;
        }
        true
    }

    /// Evict a shard poisoned by an async WAL failure so no unpersisted state
    /// leaks into subsequent reads or retries. Aborts any prepared DDL touching it.
    pub fn evict_poisoned_shard(&mut self, shard_id: u64, now_ms: u64) {
        let tx_owner = self.shards.get(shard_id).and_then(|s| s.lock.owner());
        // Remove the shard before aborting prepared DDLs so rollback helpers
        // cannot recurse back into evicting this shard.
        self.shards.remove(shard_id);
        self.wal_sinks.remove(&shard_id);
        if let Some(tx_id) = tx_owner {
            let _ = self.txs.remove(tx_id);
        }
        let ddl_keys: Vec<(u64, u64)> = self
            .prepared_ddls
            .iter()
            .filter(|(_, p)| p.shard_snapshots.iter().any(|(sid, _)| *sid == shard_id))
            .map(|(k, _)| *k)
            .collect();
        for (cid, rid) in ddl_keys {
            self.abort_ddl(cid, rid, now_ms);
        }
    }

    /// Ensure `shard_id` is registered in `ShardZero`, owned by this node/lane,
    /// active, and opened in `self.shards`. Never auto-creates unknown shards.
    pub fn ensure_shard_open(
        &mut self,
        shard_id: u64,
        now_ms: u64,
    ) -> Result<(), RpcErrorPayload> {
        let latest_epoch = self.latest_route_epoch();
        let Some(rec) = self.get_shard(shard_id) else {
            return Err(RpcErrorPayload {
                code: ErrorCode::InvalidArgument,
                message: format!("unknown shard {shard_id}"),
                latest_route_epoch: latest_epoch,
                owner_node_id: 0,
                owner_addr: String::new(),
            });
        };
        if rec.state == "split" {
            return Err(RpcErrorPayload {
                code: ErrorCode::ShardSplitting,
                message: format!("shard {shard_id} has been split"),
                latest_route_epoch: rec.route_epoch.max(latest_epoch),
                owner_node_id: rec.owner_node_id,
                owner_addr: rec.owner_addr,
            });
        }
        if rec.owner_node_id != self.node_id || rec.effective_lane(self.lanes) != self.lane_idx {
            return Err(RpcErrorPayload {
                code: ErrorCode::NotOwner,
                message: format!(
                    "shard {shard_id} owned by node {} lane {}, not node {} lane {}",
                    rec.owner_node_id, rec.owner_lane, self.node_id, self.lane_idx
                ),
                latest_route_epoch: rec.route_epoch.max(latest_epoch),
                owner_node_id: rec.owner_node_id,
                owner_addr: rec.owner_addr,
            });
        }
        if let Some(shard) = self.shards.get_mut(shard_id) {
            shard.clock_ref = true;
            shard.route_epoch = rec.route_epoch;
            shard.state = rec.state;
            return Ok(());
        }

        // Enforce max_open_shards via CLOCK eviction (skipping split parents).
        while self
            .shards
            .max_open()
            .is_some_and(|cap| self.shards.len() >= cap)
        {
            let Some(victim_id) = self.shards.pick_victim(now_ms) else {
                return Err(RpcErrorPayload {
                    code: ErrorCode::Overloaded,
                    message: "open shard cache full of pinned or split shards".to_string(),
                    latest_route_epoch: latest_epoch,
                    owner_node_id: self.node_id,
                    owner_addr: self.owner_addr.clone(),
                });
            };
            let is_dirty = self.shards.get(victim_id).is_some_and(|s| s.dirty);
            if is_dirty {
                if let Err(err) = self.flush_shard_sync(victim_id, now_ms) {
                    return Err(RpcErrorPayload {
                        code: ErrorCode::IoError,
                        message: format!("failed to flush evicted shard {victim_id}: {err}"),
                        latest_route_epoch: latest_epoch,
                        owner_node_id: self.node_id,
                        owner_addr: self.owner_addr.clone(),
                    });
                }
            }
            self.shards.remove(victim_id);
            self.wal_sinks.remove(&victim_id);
        }

        let shard = self
            .open_shard_from_storage(&rec)
            .map_err(|e| RpcErrorPayload {
                code: ErrorCode::IoError,
                message: e,
                latest_route_epoch: latest_epoch,
                owner_node_id: self.node_id,
                owner_addr: self.owner_addr.clone(),
            })?;
        self.shards.insert(shard);
        Ok(())
    }
}
