//! Per-lane metrics counters and Prometheus `/metrics` endpoint backed by `morze-metrics`.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use morze_logging::LogControl;
use morze_metrics::{
    DebugLogsFn, LaneMetricsWriter, MetricDef, MetricsServer, MetricsServerConfig, OffLaneRuntime,
};

const IDX_OPS_TOTAL: usize = 0;
const IDX_READS_TOTAL: usize = 1;
const IDX_WRITES_TOTAL: usize = 2;
const IDX_GROUP_COMMIT_BATCHES: usize = 3;
const IDX_HOT_CACHE_HITS: usize = 4;
const IDX_HOT_CACHE_MISSES: usize = 5;
const IDX_SNODE_RETRIES: usize = 6;
const IDX_OVERLOADED_TOTAL: usize = 7;
const IDX_SPLITS_COMPLETED: usize = 8;
const IDX_LSM_MIRROR_ERRORS: usize = 9;
const IDX_FWD_REPLY_DROPS: usize = 10;
const IDX_CHECKPOINT_ERRORS: usize = 11;
const IDX_FIBER_OPS: usize = 12;

const COUNTER_DEFS: &[MetricDef] = &[
    MetricDef::new(
        "ops_total",
        "Total filesystem metadata operations dispatched.",
    ),
    MetricDef::new("reads_total", "Total read metadata operations dispatched."),
    MetricDef::new("writes_total", "Total write metadata operations enqueued."),
    MetricDef::new(
        "group_commit_batches",
        "Total WAL group-commit batches submitted.",
    ),
    MetricDef::new(
        "hot_cache_hits",
        "Total hot-cache lookup and stat hits.",
    ),
    MetricDef::new(
        "hot_cache_misses",
        "Total hot-cache lookup and stat misses.",
    ),
    MetricDef::new(
        "snode_retries",
        "Total WAL batch retries on new snode segments.",
    ),
    MetricDef::new(
        "overloaded_total",
        "Total requests rejected with CODE_OVERLOADED.",
    ),
    MetricDef::new("splits_completed", "Total shard subtree splits completed."),
    MetricDef::new(
        "lsm_mirror_errors",
        "Total LSM mirror errors encountered during WAL commit.",
    ),
    MetricDef::new(
        "fwd_reply_drops",
        "Total forwarded cross-lane replies dropped due to full ring/queue.",
    ),
    MetricDef::new(
        "checkpoint_errors",
        "Total non-StaleLease checkpoint errors encountered on lane threads.",
    ),
    MetricDef::new(
        "fiber_ops",
        "Total shard fiber operations launched on lane threads.",
    ),
];

/// Lane-owned non-atomic metrics writer. Flushed periodically into the shared
/// mirror with store-only `Ordering::Relaxed` writes.
pub struct LaneMetrics {
    writer: LaneMetricsWriter,
    registry: Arc<morze_metrics::MetricsRegistry>,
    lane_id: usize,
}

impl LaneMetrics {
    pub fn new(registry: Arc<morze_metrics::MetricsRegistry>, lane_id: usize) -> Self {
        let writer = LaneMetricsWriter::new(Arc::clone(&registry), lane_id);
        Self {
            writer,
            registry,
            lane_id,
        }
    }

    #[inline]
    pub fn inc_ops(&mut self) {
        self.writer.inc_counter(IDX_OPS_TOTAL);
    }

    #[inline]
    pub fn inc_reads(&mut self) {
        self.writer.inc_counter(IDX_READS_TOTAL);
    }

    #[inline]
    pub fn inc_writes(&mut self) {
        self.writer.inc_counter(IDX_WRITES_TOTAL);
    }

    #[inline]
    pub fn inc_group_commit_batches(&mut self) {
        self.writer.inc_counter(IDX_GROUP_COMMIT_BATCHES);
    }

    #[inline]
    pub fn inc_hot_cache_hits(&mut self) {
        self.writer.inc_counter(IDX_HOT_CACHE_HITS);
    }

    #[inline]
    pub fn inc_hot_cache_misses(&mut self) {
        self.writer.inc_counter(IDX_HOT_CACHE_MISSES);
    }

    #[inline]
    pub fn inc_snode_retries(&mut self) {
        self.writer.inc_counter(IDX_SNODE_RETRIES);
    }

    #[inline]
    pub fn inc_overloaded(&mut self) {
        self.writer.inc_counter(IDX_OVERLOADED_TOTAL);
    }

    #[inline]
    pub fn inc_splits_completed(&mut self) {
        self.writer.inc_counter(IDX_SPLITS_COMPLETED);
    }

    #[inline]
    pub fn inc_lsm_mirror_errors(&mut self) {
        self.writer.inc_counter(IDX_LSM_MIRROR_ERRORS);
    }

    #[inline]
    pub fn inc_fwd_reply_drops(&mut self) {
        self.writer.inc_counter(IDX_FWD_REPLY_DROPS);
    }

    #[inline]
    pub fn inc_checkpoint_errors(&mut self) {
        self.writer.inc_counter(IDX_CHECKPOINT_ERRORS);
    }

    #[inline]
    pub fn inc_fiber_ops(&mut self) {
        self.writer.inc_counter(IDX_FIBER_OPS);
    }

    /// Publish dirty lane-local counters into the shared registry mirror.
    #[inline]
    pub fn flush(&mut self) {
        self.writer.flush_to_shared();
    }

    #[inline]
    pub fn splits_completed(&self) -> u64 {
        self.registry
            .load_counter(self.lane_id, IDX_SPLITS_COMPLETED)
    }

    #[inline]
    pub fn fwd_reply_drops(&self) -> u64 {
        self.registry
            .load_counter(self.lane_id, IDX_FWD_REPLY_DROPS)
    }

    #[inline]
    pub fn checkpoint_errors(&self) -> u64 {
        self.registry
            .load_counter(self.lane_id, IDX_CHECKPOINT_ERRORS)
    }
}

/// Shared registry holding `lfsnode` metrics backed by `morze-metrics`.
#[derive(Debug)]
pub struct MetricsRegistry {
    inner: Arc<morze_metrics::MetricsRegistry>,
}

impl MetricsRegistry {
    pub fn new(num_lanes: usize) -> Self {
        let count = num_lanes.max(1);
        let inner = Arc::new(morze_metrics::MetricsRegistry::new(
            "lfsnode",
            COUNTER_DEFS,
            &[],
            &[],
            count,
        ));
        Self { inner }
    }

    pub fn lane_writer(&self, lane_id: usize) -> LaneMetrics {
        LaneMetrics::new(Arc::clone(&self.inner), lane_id)
    }

    pub fn lane_count(&self) -> usize {
        self.inner.lane_count()
    }

    /// Expose the underlying `morze-metrics` registry.
    pub fn inner(&self) -> &Arc<morze_metrics::MetricsRegistry> {
        &self.inner
    }

    /// Read `splits_completed` across all lanes from the shared mirror.
    pub fn total_splits_completed(&self) -> u64 {
        (0..self.lane_count())
            .map(|l| self.inner.load_counter(l, IDX_SPLITS_COMPLETED))
            .sum()
    }

    /// Read `checkpoint_errors` across all lanes from the shared mirror.
    pub fn total_checkpoint_errors(&self) -> u64 {
        (0..self.lane_count())
            .map(|l| self.inner.load_counter(l, IDX_CHECKPOINT_ERRORS))
            .sum()
    }

    /// Read `fwd_reply_drops` across all lanes from the shared mirror.
    pub fn total_fwd_reply_drops(&self) -> u64 {
        (0..self.lane_count())
            .map(|l| self.inner.load_counter(l, IDX_FWD_REPLY_DROPS))
            .sum()
    }

    /// Render all lane counters in Prometheus text exposition format.
    pub fn render_prometheus(&self) -> String {
        self.inner.render_prometheus(true)
    }
}

/// Running off-lane metrics HTTP/HTTPS server handle.
pub struct RunningMetricsServer {
    local_addr: SocketAddr,
    server: Option<MetricsServer>,
    _runtime: OffLaneRuntime,
}

impl RunningMetricsServer {
    pub fn start(
        bind: SocketAddr,
        registry: Arc<MetricsRegistry>,
        default_per_lane: bool,
        log_control: Option<Arc<LogControl>>,
        debug_logs_fn: Option<DebugLogsFn>,
        debug_auth_token: Option<String>,
    ) -> io::Result<Self> {
        let runtime = OffLaneRuntime::start("lfsnode-metrics")?;
        let mut cfg = MetricsServerConfig::new(bind);
        cfg.default_per_lane = default_per_lane;
        cfg.log_control = log_control;
        cfg.debug_logs_fn = debug_logs_fn;
        cfg.debug_auth_token = debug_auth_token.filter(|t| !t.is_empty());
        cfg.runtime = Some(runtime.handle().clone());
        let server = MetricsServer::start(Arc::clone(registry.inner()), cfg)?;
        let local_addr = server.local_addr();
        Ok(Self {
            local_addr,
            server: Some(server),
            _runtime: runtime,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn shutdown(&mut self) {
        if let Some(mut srv) = self.server.take() {
            srv.shutdown();
        }
    }
}

impl Drop for RunningMetricsServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}
