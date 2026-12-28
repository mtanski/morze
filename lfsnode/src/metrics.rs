//! Per-lane metrics counters and Prometheus `/metrics` endpoint backed by `morze-metrics`.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use morze_logging::LogControl;
use morze_metrics::{DebugLogsFn, MetricDef, MetricsServer, MetricsServerConfig};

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
];

/// Per-lane metrics handle delegating to the shared `morze-metrics` registry.
#[derive(Debug)]
pub struct LaneMetrics {
    registry: Arc<morze_metrics::MetricsRegistry>,
    lane_id: usize,
}

impl LaneMetrics {
    #[inline]
    pub fn inc_ops(&self) {
        self.registry.inc_counter_atomic(self.lane_id, IDX_OPS_TOTAL);
    }

    #[inline]
    pub fn inc_reads(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_READS_TOTAL);
    }

    #[inline]
    pub fn inc_writes(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_WRITES_TOTAL);
    }

    #[inline]
    pub fn inc_group_commit_batches(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_GROUP_COMMIT_BATCHES);
    }

    #[inline]
    pub fn inc_hot_cache_hits(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_HOT_CACHE_HITS);
    }

    #[inline]
    pub fn inc_hot_cache_misses(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_HOT_CACHE_MISSES);
    }

    #[inline]
    pub fn inc_snode_retries(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_SNODE_RETRIES);
    }

    #[inline]
    pub fn inc_overloaded(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_OVERLOADED_TOTAL);
    }

    #[inline]
    pub fn inc_splits_completed(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_SPLITS_COMPLETED);
    }

    #[inline]
    pub fn splits_completed(&self) -> u64 {
        self.registry
            .load_counter(self.lane_id, IDX_SPLITS_COMPLETED)
    }

    #[inline]
    pub fn inc_lsm_mirror_errors(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_LSM_MIRROR_ERRORS);
    }

    #[inline]
    pub fn inc_fwd_reply_drops(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_FWD_REPLY_DROPS);
    }

    #[inline]
    pub fn fwd_reply_drops(&self) -> u64 {
        self.registry
            .load_counter(self.lane_id, IDX_FWD_REPLY_DROPS)
    }

    #[inline]
    pub fn inc_checkpoint_errors(&self) {
        self.registry
            .inc_counter_atomic(self.lane_id, IDX_CHECKPOINT_ERRORS);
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
    lanes: Vec<Arc<LaneMetrics>>,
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
        let lanes = (0..count)
            .map(|lane_id| {
                Arc::new(LaneMetrics {
                    registry: Arc::clone(&inner),
                    lane_id,
                })
            })
            .collect();
        Self { inner, lanes }
    }

    pub fn lane(&self, lane_id: usize) -> Arc<LaneMetrics> {
        Arc::clone(&self.lanes[lane_id])
    }

    pub fn lane_count(&self) -> usize {
        self.inner.lane_count()
    }

    /// Expose the underlying `morze-metrics` registry.
    pub fn inner(&self) -> &Arc<morze_metrics::MetricsRegistry> {
        &self.inner
    }

    /// Render all lane counters in Prometheus text exposition format.
    pub fn render_prometheus(&self) -> String {
        self.inner.render_prometheus(true)
    }
}

/// Spawn a `morze-metrics` HTTP `/metrics` listener that stops when `stop` becomes true.
pub fn spawn_metrics_http(
    bind: SocketAddr,
    registry: Arc<MetricsRegistry>,
    stop: Arc<AtomicBool>,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    spawn_metrics_http_with_options(bind, registry, stop, true, None, None)
}

/// Spawn a `morze-metrics` HTTP listener with explicit per-lane default and logging hooks.
pub fn spawn_metrics_http_with_options(
    bind: SocketAddr,
    registry: Arc<MetricsRegistry>,
    stop: Arc<AtomicBool>,
    default_per_lane: bool,
    log_control: Option<Arc<LogControl>>,
    debug_logs_fn: Option<DebugLogsFn>,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let mut cfg = MetricsServerConfig::new(bind);
    cfg.default_per_lane = default_per_lane;
    cfg.log_control = log_control;
    cfg.debug_logs_fn = debug_logs_fn;
    let mut server = MetricsServer::start(Arc::clone(registry.inner()), cfg)?;
    let local_addr = server.local_addr();

    let join = thread::Builder::new()
        .name("lfsnode-metrics".to_string())
        .spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(25));
            }
            server.shutdown();
        })?;

    Ok((local_addr, join))
}
