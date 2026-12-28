//! Shared-nothing per-lane metrics and HTTP scrape/debug server.
//!
//! Each lane owns a [`LaneMetricsWriter`] holding plain `u64` counters, gauges,
//! and fixed-bucket log2 microsecond histograms. Hot-path updates perform zero
//! locks, zero allocations, and zero atomic read-modify-write instructions
//! (`LOCK XADD`). Once per reactor round, the lane calls
//! [`LaneMetricsWriter::flush_to_shared`], which performs store-only
//! `Ordering::Relaxed` writes to its cache-line-aligned mirror slot.
//! Aggregation happens only on the cold pull/scrape side inside
//! [`MetricsRegistry::render_prometheus`].

#![deny(unused_must_use)]

use std::fmt::Write as _;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use morze_http::server::{HttpHandler, HttpResponseData, HttpServer, HttpServerConfig};
use morze_http::{query_param, HttpRequestHead};
use morze_logging::{LogControl, LogFormat, LogLevel};

/// Number of log2 microsecond buckets in every [`LocalHistogram`].
pub const HISTOGRAM_BUCKETS: usize = 32;

/// Default line limit for `GET /debug/logs`.
pub const DEFAULT_DEBUG_LOG_LIMIT: usize = 100;

/// Maximum line limit accepted by `GET /debug/logs`.
pub const MAX_DEBUG_LOG_LIMIT: usize = 1024;

/// Default record limit for `GET /debug/trace`.
pub const DEFAULT_DEBUG_TRACE_LIMIT: usize = 256;

/// Maximum record limit accepted by `GET /debug/trace`.
pub const MAX_DEBUG_TRACE_LIMIT: usize = 4096;

/// Maximum HTTP request body accepted by [`MetricsServer`].
pub const METRICS_MAX_REQUEST_BYTES: usize = 4096;

/// Compute the log2 histogram bucket index for a microsecond duration.
///
/// Branchless `LZCNT` mapping into `0..HISTOGRAM_BUCKETS`:
/// - `0..=1` us -> bucket `0`
/// - `2..=3` us -> bucket `1`
/// - `4..=7` us -> bucket `2`
/// - ...
/// - `>= 2^31` us -> bucket `31` (`+Inf`)
#[inline]
pub fn bucket_for_us(us: u64) -> usize {
    let bits = (64 - (us | 1).leading_zeros()) as usize;
    bits.saturating_sub(1).min(HISTOGRAM_BUCKETS - 1)
}

/// Prometheus `le` upper-bound label for a histogram bucket index.
#[inline]
pub const fn bucket_upper_bound_us(bucket: usize) -> Option<u64> {
    if bucket + 1 >= HISTOGRAM_BUCKETS {
        None
    } else {
        Some((1u64 << (bucket + 1)) - 1)
    }
}

/// Cache-line-aligned wrapper preventing false sharing between sibling lanes.
#[repr(align(64))]
#[derive(Debug, Default)]
pub struct LaneSlot<T>(pub T);

/// Cache-line-aligned `AtomicU64` mirror slot for store-only publication.
#[repr(align(64))]
#[derive(Debug, Default)]
pub struct PaddedAtomicU64(AtomicU64);

impl PaddedAtomicU64 {
    #[inline]
    pub const fn new(val: u64) -> Self {
        Self(AtomicU64::new(val))
    }

    #[inline]
    pub fn store_relaxed(&self, val: u64) {
        self.0.store(val, Ordering::Relaxed);
    }

    #[inline]
    pub fn load_relaxed(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Atomic increment for cold or legacy shared-handle paths.
    #[inline]
    pub fn fetch_add_relaxed(&self, delta: u64) -> u64 {
        self.0.fetch_add(delta, Ordering::Relaxed)
    }
}

/// Lane-local monotonic counter backed by a plain `u64`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LocalCounter {
    value: u64,
}

impl LocalCounter {
    #[inline]
    pub const fn new() -> Self {
        Self { value: 0 }
    }

    #[inline]
    pub fn inc(&mut self) {
        self.value = self.value.wrapping_add(1);
    }

    #[inline]
    pub fn add(&mut self, n: u64) {
        self.value = self.value.wrapping_add(n);
    }

    #[inline]
    pub fn get(&self) -> u64 {
        self.value
    }
}

/// Lane-local gauge backed by a plain `u64`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LocalGauge {
    value: u64,
}

impl LocalGauge {
    #[inline]
    pub const fn new() -> Self {
        Self { value: 0 }
    }

    #[inline]
    pub fn set(&mut self, val: u64) {
        self.value = val;
    }

    #[inline]
    pub fn inc(&mut self) {
        self.value = self.value.saturating_add(1);
    }

    #[inline]
    pub fn dec(&mut self) {
        self.value = self.value.saturating_sub(1);
    }

    #[inline]
    pub fn get(&self) -> u64 {
        self.value
    }
}

/// Lane-local fixed-bucket log2 microsecond histogram.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalHistogram {
    buckets: [u64; HISTOGRAM_BUCKETS],
    sum_us: u64,
    count: u64,
}

impl Default for LocalHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalHistogram {
    #[inline]
    pub const fn new() -> Self {
        Self {
            buckets: [0u64; HISTOGRAM_BUCKETS],
            sum_us: 0,
            count: 0,
        }
    }

    #[inline]
    pub fn observe_us(&mut self, us: u64) {
        let idx = bucket_for_us(us);
        self.buckets[idx] = self.buckets[idx].wrapping_add(1);
        self.sum_us = self.sum_us.wrapping_add(us);
        self.count = self.count.wrapping_add(1);
    }

    /// Observe `us` only when `(sample_seq & sample_mask) == 0`.
    ///
    /// For example, `sample_mask = 15` records 1 in every 16 operations.
    #[inline]
    pub fn observe_sampled(&mut self, us: u64, sample_seq: u64, sample_mask: u64) {
        if (sample_seq & sample_mask) == 0 {
            self.observe_us(us);
        }
    }

    #[inline]
    pub fn buckets(&self) -> &[u64; HISTOGRAM_BUCKETS] {
        &self.buckets
    }

    #[inline]
    pub fn sum_us(&self) -> u64 {
        self.sum_us
    }

    #[inline]
    pub fn count(&self) -> u64 {
        self.count
    }
}

/// Zero-cost typed index for a registered counter metric.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CounterId(pub usize);

/// Zero-cost typed index for a registered gauge metric.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GaugeId(pub usize);

/// Zero-cost typed index for a registered histogram metric.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HistogramId(pub usize);

/// How a gauge is aggregated across lanes when `per_lane` is `false`.
///
/// There is intentionally no `Default` implementation so every gauge
/// declaration chooses `Sum` or `Max` explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GaugeAgg {
    Sum,
    Max,
}

/// Metadata definition for a counter or histogram metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetricDef {
    pub name: &'static str,
    pub help: &'static str,
}

impl MetricDef {
    pub const fn new(name: &'static str, help: &'static str) -> Self {
        Self { name, help }
    }
}

/// Metadata definition for a gauge metric requiring an explicit [`GaugeAgg`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GaugeDef {
    pub name: &'static str,
    pub help: &'static str,
    pub agg: GaugeAgg,
}

impl GaugeDef {
    pub const fn new(name: &'static str, help: &'static str, agg: GaugeAgg) -> Self {
        Self { name, help, agg }
    }
}

#[repr(align(64))]
struct HistogramMirror {
    buckets: [AtomicU64; HISTOGRAM_BUCKETS],
    sum_us: AtomicU64,
    count: AtomicU64,
}

impl HistogramMirror {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_us: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    #[inline]
    fn store_relaxed(&self, hist: &LocalHistogram) {
        for (slot, &val) in self.buckets.iter().zip(hist.buckets.iter()) {
            slot.store(val, Ordering::Relaxed);
        }
        self.sum_us.store(hist.sum_us, Ordering::Relaxed);
        self.count.store(hist.count, Ordering::Relaxed);
    }

    fn load_relaxed(&self) -> ([u64; HISTOGRAM_BUCKETS], u64, u64) {
        let mut out = [0u64; HISTOGRAM_BUCKETS];
        for (dst, slot) in out.iter_mut().zip(self.buckets.iter()) {
            *dst = slot.load(Ordering::Relaxed);
        }
        (
            out,
            self.sum_us.load(Ordering::Relaxed),
            self.count.load(Ordering::Relaxed),
        )
    }
}

struct LaneMirror {
    counters: Box<[PaddedAtomicU64]>,
    gauges: Box<[PaddedAtomicU64]>,
    histograms: Box<[HistogramMirror]>,
}

impl LaneMirror {
    fn new(num_counters: usize, num_gauges: usize, num_histograms: usize) -> Self {
        let counters = (0..num_counters)
            .map(|_| PaddedAtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let gauges = (0..num_gauges)
            .map(|_| PaddedAtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let histograms = (0..num_histograms)
            .map(|_| HistogramMirror::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            counters,
            gauges,
            histograms,
        }
    }
}

/// Shared metrics registry holding cache-line-aligned per-lane mirror slots.
pub struct MetricsRegistry {
    service_name: String,
    counter_defs: Box<[MetricDef]>,
    gauge_defs: Box<[GaugeDef]>,
    histogram_defs: Box<[MetricDef]>,
    lanes: Box<[LaneSlot<LaneMirror>]>,
    ready: AtomicBool,
}

impl std::fmt::Debug for MetricsRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricsRegistry")
            .field("service_name", &self.service_name)
            .field("num_counters", &self.counter_defs.len())
            .field("num_gauges", &self.gauge_defs.len())
            .field("num_histograms", &self.histogram_defs.len())
            .field("num_lanes", &self.lanes.len())
            .field("ready", &self.is_ready())
            .finish()
    }
}

impl MetricsRegistry {
    /// Construct a new shared-nothing metrics registry for `num_lanes` lanes.
    pub fn new(
        service_name: impl Into<String>,
        counter_defs: &[MetricDef],
        gauge_defs: &[GaugeDef],
        histogram_defs: &[MetricDef],
        num_lanes: usize,
    ) -> Self {
        let count = num_lanes.max(1);
        let lanes = (0..count)
            .map(|_| {
                LaneSlot(LaneMirror::new(
                    counter_defs.len(),
                    gauge_defs.len(),
                    histogram_defs.len(),
                ))
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            service_name: service_name.into(),
            counter_defs: counter_defs.to_vec().into_boxed_slice(),
            gauge_defs: gauge_defs.to_vec().into_boxed_slice(),
            histogram_defs: histogram_defs.to_vec().into_boxed_slice(),
            lanes,
            ready: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    #[inline]
    pub fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    #[inline]
    pub fn counter_count(&self) -> usize {
        self.counter_defs.len()
    }

    #[inline]
    pub fn gauge_count(&self) -> usize {
        self.gauge_defs.len()
    }

    #[inline]
    pub fn histogram_count(&self) -> usize {
        self.histogram_defs.len()
    }

    /// Update the readiness flag served by `GET /readyz`.
    #[inline]
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    /// Read the readiness flag served by `GET /readyz`.
    #[inline]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Create a lane-local [`LaneMetricsWriter`] bound to `lane_id`.
    pub fn lane_writer(self: &Arc<Self>, lane_id: usize) -> LaneMetricsWriter {
        LaneMetricsWriter::new(Arc::clone(self), lane_id)
    }

    /// Direct relaxed store into a lane counter mirror slot.
    #[inline]
    pub fn store_counter(&self, lane_id: usize, idx: usize, val: u64) {
        if let Some(slot) = self.lanes.get(lane_id).and_then(|l| l.0.counters.get(idx)) {
            slot.store_relaxed(val);
        }
    }

    /// Direct relaxed atomic increment into a lane counter mirror slot.
    ///
    /// Intended for cold paths or legacy shared-handle adapters; lane hot paths
    /// should use [`LaneMetricsWriter`] + [`LaneMetricsWriter::flush_to_shared`].
    #[inline]
    pub fn inc_counter_atomic(&self, lane_id: usize, idx: usize) {
        if let Some(slot) = self.lanes.get(lane_id).and_then(|l| l.0.counters.get(idx)) {
            slot.fetch_add_relaxed(1);
        }
    }

    /// Direct relaxed store into a lane gauge mirror slot.
    #[inline]
    pub fn store_gauge(&self, lane_id: usize, idx: usize, val: u64) {
        if let Some(slot) = self.lanes.get(lane_id).and_then(|l| l.0.gauges.get(idx)) {
            slot.store_relaxed(val);
        }
    }

    /// Load a single lane counter value from its shared mirror.
    #[inline]
    pub fn load_counter(&self, lane_id: usize, idx: usize) -> u64 {
        self.lanes
            .get(lane_id)
            .and_then(|l| l.0.counters.get(idx))
            .map(PaddedAtomicU64::load_relaxed)
            .unwrap_or(0)
    }

    /// Direct relaxed store into a lane counter mirror slot using a typed [`CounterId`].
    #[inline]
    pub fn store_counter_id(&self, lane_id: usize, id: CounterId, val: u64) {
        self.store_counter(lane_id, id.0, val);
    }

    /// Direct relaxed atomic increment into a lane counter mirror slot using a typed [`CounterId`].
    #[inline]
    pub fn inc_counter_id_atomic(&self, lane_id: usize, id: CounterId) {
        self.inc_counter_atomic(lane_id, id.0);
    }

    /// Direct relaxed store into a lane gauge mirror slot using a typed [`GaugeId`].
    #[inline]
    pub fn store_gauge_id(&self, lane_id: usize, id: GaugeId, val: u64) {
        self.store_gauge(lane_id, id.0, val);
    }

    /// Load a single lane counter value using a typed [`CounterId`].
    #[inline]
    pub fn load_counter_id(&self, lane_id: usize, id: CounterId) -> u64 {
        self.load_counter(lane_id, id.0)
    }

    /// Load a single lane gauge value using a typed [`GaugeId`].
    #[inline]
    pub fn load_gauge_id(&self, lane_id: usize, id: GaugeId) -> u64 {
        self.load_gauge(lane_id, id.0)
    }

    /// Load a single lane gauge value from its shared mirror.
    #[inline]
    pub fn load_gauge(&self, lane_id: usize, idx: usize) -> u64 {
        self.lanes
            .get(lane_id)
            .and_then(|l| l.0.gauges.get(idx))
            .map(PaddedAtomicU64::load_relaxed)
            .unwrap_or(0)
    }

    fn format_metric_name(&self, name: &str) -> String {
        if self.service_name.is_empty() {
            return name.to_string();
        }
        let prefix = format!("{}_", self.service_name);
        if name.starts_with(&prefix) {
            name.to_string()
        } else {
            format!("{prefix}{name}")
        }
    }

    /// Render all registered metrics in Prometheus text exposition format.
    ///
    /// When `per_lane` is `false`, values are aggregated across all lanes on the
    /// pull side. When `per_lane` is `true`, every series carries `lane="N"`.
    pub fn render_prometheus(&self, per_lane: bool) -> String {
        let mut out = String::with_capacity(
            (self.counter_defs.len() + self.gauge_defs.len() + self.histogram_defs.len() * 8) * 96,
        );

        for (idx, def) in self.counter_defs.iter().enumerate() {
            let name = self.format_metric_name(def.name);
            let _ = writeln!(out, "# HELP {name} {}", def.help);
            let _ = writeln!(out, "# TYPE {name} counter");
            if per_lane {
                for (lane_id, lane) in self.lanes.iter().enumerate() {
                    let val = lane.0.counters[idx].load_relaxed();
                    let _ = writeln!(out, "{name}{{lane=\"{lane_id}\"}} {val}");
                }
            } else {
                let total = self
                    .lanes
                    .iter()
                    .map(|l| l.0.counters[idx].load_relaxed())
                    .fold(0u64, u64::wrapping_add);
                let _ = writeln!(out, "{name} {total}");
            }
        }

        for (idx, def) in self.gauge_defs.iter().enumerate() {
            let name = self.format_metric_name(def.name);
            let _ = writeln!(out, "# HELP {name} {}", def.help);
            let _ = writeln!(out, "# TYPE {name} gauge");
            if per_lane {
                for (lane_id, lane) in self.lanes.iter().enumerate() {
                    let val = lane.0.gauges[idx].load_relaxed();
                    let _ = writeln!(out, "{name}{{lane=\"{lane_id}\"}} {val}");
                }
            } else {
                let total = match def.agg {
                    GaugeAgg::Sum => self
                        .lanes
                        .iter()
                        .map(|l| l.0.gauges[idx].load_relaxed())
                        .fold(0u64, u64::saturating_add),
                    GaugeAgg::Max => self
                        .lanes
                        .iter()
                        .map(|l| l.0.gauges[idx].load_relaxed())
                        .max()
                        .unwrap_or(0),
                };
                let _ = writeln!(out, "{name} {total}");
            }
        }

        for (idx, def) in self.histogram_defs.iter().enumerate() {
            let name = self.format_metric_name(def.name);
            let _ = writeln!(out, "# HELP {name} {}", def.help);
            let _ = writeln!(out, "# TYPE {name} histogram");
            if per_lane {
                for (lane_id, lane) in self.lanes.iter().enumerate() {
                    let (buckets, sum_us, count) = lane.0.histograms[idx].load_relaxed();
                    write_histogram_series(&mut out, &name, Some(lane_id), &buckets, sum_us, count);
                }
            } else {
                let mut agg_buckets = [0u64; HISTOGRAM_BUCKETS];
                let mut agg_sum = 0u64;
                let mut agg_count = 0u64;
                for lane in self.lanes.iter() {
                    let (buckets, sum_us, count) = lane.0.histograms[idx].load_relaxed();
                    for (dst, &bv) in agg_buckets.iter_mut().zip(buckets.iter()) {
                        *dst = dst.wrapping_add(bv);
                    }
                    agg_sum = agg_sum.wrapping_add(sum_us);
                    agg_count = agg_count.wrapping_add(count);
                }
                write_histogram_series(&mut out, &name, None, &agg_buckets, agg_sum, agg_count);
            }
        }

        out
    }
}

fn write_histogram_series(
    out: &mut String,
    name: &str,
    lane_id: Option<usize>,
    buckets: &[u64; HISTOGRAM_BUCKETS],
    sum_us: u64,
    count: u64,
) {
    let mut cumulative = 0u64;
    for (b, &bv) in buckets.iter().enumerate() {
        cumulative = cumulative.wrapping_add(bv);
        let le_str;
        let le = match bucket_upper_bound_us(b) {
            Some(v) => {
                le_str = v.to_string();
                le_str.as_str()
            }
            None => "+Inf",
        };
        match lane_id {
            Some(id) => {
                let _ = writeln!(out, "{name}_bucket{{lane=\"{id}\",le=\"{le}\"}} {cumulative}");
            }
            None => {
                let _ = writeln!(out, "{name}_bucket{{le=\"{le}\"}} {cumulative}");
            }
        }
    }
    match lane_id {
        Some(id) => {
            let _ = writeln!(out, "{name}_sum{{lane=\"{id}\"}} {sum_us}");
            let _ = writeln!(out, "{name}_count{{lane=\"{id}\"}} {count}");
        }
        None => {
            let _ = writeln!(out, "{name}_sum {sum_us}");
            let _ = writeln!(out, "{name}_count {count}");
        }
    }
}

/// Exclusive per-lane metrics writer with plain `u64` hot-path updates.
///
/// Updates mutate only lane-local memory. Call [`Self::flush_to_shared`] once
/// per reactor round to publish values with store-only `Ordering::Relaxed`
/// writes into the lane's cache-line-aligned mirror slot.
pub struct LaneMetricsWriter {
    registry: Arc<MetricsRegistry>,
    lane_id: usize,
    counters: Vec<LocalCounter>,
    gauges: Vec<LocalGauge>,
    gauge_dirty: Vec<bool>,
    histograms: Vec<LocalHistogram>,
}

impl LaneMetricsWriter {
    pub fn new(registry: Arc<MetricsRegistry>, lane_id: usize) -> Self {
        assert!(
            lane_id < registry.lane_count(),
            "lane_id {lane_id} out of range for registry with {} lanes",
            registry.lane_count()
        );
        let counters = vec![LocalCounter::new(); registry.counter_count()];
        let gauges = vec![LocalGauge::new(); registry.gauge_count()];
        let gauge_dirty = vec![false; registry.gauge_count()];
        let histograms = vec![LocalHistogram::new(); registry.histogram_count()];
        Self {
            registry,
            lane_id,
            counters,
            gauges,
            gauge_dirty,
            histograms,
        }
    }

    #[inline]
    pub fn lane_id(&self) -> usize {
        self.lane_id
    }

    #[inline]
    pub fn inc_counter(&mut self, idx: usize) {
        self.counters[idx].inc();
    }

    #[inline]
    pub fn add_counter(&mut self, idx: usize, delta: u64) {
        self.counters[idx].add(delta);
    }

    #[inline]
    pub fn set_gauge(&mut self, idx: usize, val: u64) {
        self.gauges[idx].set(val);
        self.gauge_dirty[idx] = true;
    }

    #[inline]
    pub fn inc_gauge(&mut self, idx: usize) {
        self.gauges[idx].inc();
        self.gauge_dirty[idx] = true;
    }

    #[inline]
    pub fn dec_gauge(&mut self, idx: usize) {
        self.gauges[idx].dec();
        self.gauge_dirty[idx] = true;
    }

    #[inline]
    pub fn observe_histogram_us(&mut self, idx: usize, us: u64) {
        self.histograms[idx].observe_us(us);
    }

    #[inline]
    pub fn observe_histogram_sampled(
        &mut self,
        idx: usize,
        us: u64,
        sample_seq: u64,
        sample_mask: u64,
    ) {
        self.histograms[idx].observe_sampled(us, sample_seq, sample_mask);
    }

    #[inline]
    pub fn inc_counter_id(&mut self, id: CounterId) {
        self.inc_counter(id.0);
    }

    #[inline]
    pub fn add_counter_id(&mut self, id: CounterId, delta: u64) {
        self.add_counter(id.0, delta);
    }

    #[inline]
    pub fn set_gauge_id(&mut self, id: GaugeId, val: u64) {
        self.set_gauge(id.0, val);
    }

    #[inline]
    pub fn inc_gauge_id(&mut self, id: GaugeId) {
        self.inc_gauge(id.0);
    }

    #[inline]
    pub fn dec_gauge_id(&mut self, id: GaugeId) {
        self.dec_gauge(id.0);
    }

    #[inline]
    pub fn observe_histogram_id_us(&mut self, id: HistogramId, us: u64) {
        self.observe_histogram_us(id.0, us);
    }

    #[inline]
    pub fn observe_histogram_id_sampled(
        &mut self,
        id: HistogramId,
        us: u64,
        sample_seq: u64,
        sample_mask: u64,
    ) {
        self.observe_histogram_sampled(id.0, us, sample_seq, sample_mask);
    }

    /// Publish all lane-local metrics into the shared mirror using store-only
    /// `Ordering::Relaxed` writes.
    #[inline]
    pub fn flush_to_shared(&mut self) {
        let mirror = &self.registry.lanes[self.lane_id].0;
        for (slot, counter) in mirror.counters.iter().zip(self.counters.iter()) {
            slot.store_relaxed(counter.get());
        }
        for ((slot, gauge), dirty) in mirror
            .gauges
            .iter()
            .zip(self.gauges.iter())
            .zip(self.gauge_dirty.iter_mut())
        {
            if *dirty {
                slot.store_relaxed(gauge.get());
                *dirty = false;
            }
        }
        for (slot, hist) in mirror.histograms.iter().zip(self.histograms.iter()) {
            slot.store_relaxed(hist);
        }
    }
}

/// Callback that returns up to `limit` recent structured log lines.
pub type DebugLogsFn = Arc<dyn Fn(usize, LogFormat) -> String + Send + Sync + 'static>;

/// Callback that returns up to `limit` recent trace ring records.
pub type DebugTraceFn = Arc<dyn Fn(usize) -> String + Send + Sync + 'static>;

/// Configuration for [`MetricsServer`].
pub struct MetricsServerConfig {
    pub bind_addr: SocketAddr,
    pub default_per_lane: bool,
    pub log_control: Option<Arc<LogControl>>,
    pub debug_logs_fn: Option<DebugLogsFn>,
    pub debug_trace_fn: Option<DebugTraceFn>,
    /// Optional bearer token required (`Authorization: Bearer <token>`) on `/debug/*` endpoints.
    pub debug_auth_token: Option<String>,
    /// Allow `POST /debug/log-level` to set the log level to `off`.
    pub allow_debug_log_off: bool,
    #[cfg(feature = "tls")]
    pub tls_cert: Option<std::path::PathBuf>,
    #[cfg(feature = "tls")]
    pub tls_key: Option<std::path::PathBuf>,
}

impl MetricsServerConfig {
    pub fn new(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr,
            default_per_lane: false,
            log_control: None,
            debug_logs_fn: None,
            debug_trace_fn: None,
            debug_auth_token: None,
            allow_debug_log_off: false,
            #[cfg(feature = "tls")]
            tls_cert: None,
            #[cfg(feature = "tls")]
            tls_key: None,
        }
    }
}

/// Blocking HTTP/1.1 metrics, health, readiness, and debug endpoint server.
pub struct MetricsServer {
    inner: HttpServer,
}

impl MetricsServer {
    /// Start the metrics server on `cfg.bind_addr`.
    pub fn start(registry: Arc<MetricsRegistry>, cfg: MetricsServerConfig) -> io::Result<Self> {
        let default_per_lane = cfg.default_per_lane;
        let log_control = cfg.log_control;
        let debug_logs_fn = cfg.debug_logs_fn;
        let debug_trace_fn = cfg.debug_trace_fn;
        let debug_auth_token = cfg.debug_auth_token;
        let allow_debug_log_off = cfg.allow_debug_log_off;

        let handler: HttpHandler = Arc::new(move |head: &HttpRequestHead, body: &[u8]| {
            route_request(
                head,
                body,
                &registry,
                default_per_lane,
                log_control.as_deref(),
                debug_logs_fn.as_deref(),
                debug_trace_fn.as_deref(),
                debug_auth_token.as_deref(),
                allow_debug_log_off,
            )
        });

        let http_cfg = HttpServerConfig {
            bind_addr: cfg.bind_addr,
            max_request_bytes: METRICS_MAX_REQUEST_BYTES,
            #[cfg(feature = "tls")]
            tls_config: match (cfg.tls_cert.as_deref(), cfg.tls_key.as_deref()) {
                (None, None) => None,
                (Some(cert_path), Some(key_path)) => {
                    let cert_pem = std::fs::read(cert_path)?;
                    let key_pem = std::fs::read(key_path)?;
                    let tls_cfg =
                        morze_http::tls::build_server_config_pem(&cert_pem, &key_pem, None)
                            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    Some(tls_cfg)
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "both tls_cert and tls_key must be provided together",
                    ));
                }
            },
            ..HttpServerConfig::default()
        };
        let inner = HttpServer::start(http_cfg, handler)?;
        Ok(Self { inner })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    pub fn shutdown(&mut self) {
        self.inner.shutdown();
    }
}

fn split_path_query(target: &str) -> (&str, &str) {
    match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    }
}

fn parse_bool_flag(v: &str) -> bool {
    v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("yes")
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_debug_auth(
    head: &HttpRequestHead,
    expected_token: Option<&str>,
) -> Option<HttpResponseData> {
    let expected = expected_token?;
    let auth = head
        .headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case("authorization"))
        .map(|h| h.value.as_str());
    let authorized = auth
        .and_then(|v| {
            let (scheme, token) = v.trim().split_once(' ')?;
            if !scheme.eq_ignore_ascii_case("bearer") {
                return None;
            }
            Some(token.trim())
        })
        .is_some_and(|tok| constant_time_eq(tok.as_bytes(), expected.as_bytes()));
    if authorized {
        None
    } else {
        Some(HttpResponseData::text(
            401,
            "Unauthorized",
            b"unauthorized\n".to_vec(),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn route_request(
    head: &HttpRequestHead,
    body: &[u8],
    registry: &MetricsRegistry,
    default_per_lane: bool,
    log_control: Option<&LogControl>,
    debug_logs_fn: Option<&(dyn Fn(usize, LogFormat) -> String + Send + Sync)>,
    debug_trace_fn: Option<&(dyn Fn(usize) -> String + Send + Sync)>,
    debug_auth_token: Option<&str>,
    allow_debug_log_off: bool,
) -> HttpResponseData {
    let (path, query) = split_path_query(&head.target);
    let is_get_or_head = head.method == "GET" || head.method == "HEAD";

    match path {
        "/" if is_get_or_head => {
            const INDEX: &[u8] = b"/metrics\n/metrics/lanes\n/healthz\n/readyz\n/debug/trace\n/debug/logs\n/debug/log-level\n";
            HttpResponseData::text(200, "OK", INDEX.to_vec())
        }
        "/metrics" if is_get_or_head => {
            let per_lane = match query_param(query, "per_lane") {
                Some(v) => parse_bool_flag(v),
                None => default_per_lane,
            };
            HttpResponseData::ok(
                "text/plain; version=0.0.4; charset=utf-8",
                registry.render_prometheus(per_lane).into_bytes(),
            )
        }
        "/metrics/lanes" if is_get_or_head => HttpResponseData::ok(
            "text/plain; version=0.0.4; charset=utf-8",
            registry.render_prometheus(true).into_bytes(),
        ),
        "/healthz" if is_get_or_head => HttpResponseData::text(200, "OK", b"ok\n".to_vec()),
        "/readyz" if is_get_or_head => {
            if registry.is_ready() {
                HttpResponseData::text(200, "OK", b"ready\n".to_vec())
            } else {
                HttpResponseData::text(503, "Service Unavailable", b"not ready\n".to_vec())
            }
        }
        "/debug/log-level" => {
            if let Some(resp) = check_debug_auth(head, debug_auth_token) {
                return resp;
            }
            let Some(ctrl) = log_control else {
                return HttpResponseData::text(
                    404,
                    "Not Found",
                    b"log control not configured\n".to_vec(),
                );
            };
            if is_get_or_head {
                if query_param(query, "set").is_some() {
                    HttpResponseData::text(
                        405,
                        "Method Not Allowed",
                        b"use POST to change log level\n".to_vec(),
                    )
                } else {
                    HttpResponseData::text(200, "OK", format!("{}\n", ctrl.get_level().as_str()))
                }
            } else if head.method == "POST" {
                let raw = std::str::from_utf8(body).unwrap_or("");
                match LogLevel::parse_level(raw) {
                    Some(LogLevel::Off) if !allow_debug_log_off => HttpResponseData::text(
                        400,
                        "Bad Request",
                        b"log level 'off' is disallowed\n".to_vec(),
                    ),
                    Some(level) => {
                        ctrl.set_level(level);
                        HttpResponseData::text(200, "OK", format!("{}\n", level.as_str()))
                    }
                    None => {
                        HttpResponseData::text(400, "Bad Request", b"invalid log level\n".to_vec())
                    }
                }
            } else {
                HttpResponseData::text(
                    405,
                    "Method Not Allowed",
                    b"method not allowed\n".to_vec(),
                )
            }
        }
        "/debug/logs" if is_get_or_head => {
            if let Some(resp) = check_debug_auth(head, debug_auth_token) {
                return resp;
            }
            let Some(dump) = debug_logs_fn else {
                return HttpResponseData::text(
                    404,
                    "Not Found",
                    b"debug logs not configured\n".to_vec(),
                );
            };
            let limit = match query_param(query, "limit") {
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => n.clamp(1, MAX_DEBUG_LOG_LIMIT),
                    Err(_) => {
                        return HttpResponseData::text(
                            400,
                            "Bad Request",
                            b"invalid limit\n".to_vec(),
                        );
                    }
                },
                None => DEFAULT_DEBUG_LOG_LIMIT,
            };
            let (format, content_type) = match query_param(query, "format") {
                None | Some("kv") => (LogFormat::Kv, "text/plain; charset=utf-8"),
                Some("json") => (LogFormat::Json, "application/x-ndjson; charset=utf-8"),
                Some(_) => {
                    return HttpResponseData::text(
                        400,
                        "Bad Request",
                        b"invalid format\n".to_vec(),
                    );
                }
            };
            HttpResponseData::ok(content_type, dump(limit, format).into_bytes())
        }
        "/debug/trace" if is_get_or_head => {
            if let Some(resp) = check_debug_auth(head, debug_auth_token) {
                return resp;
            }
            let Some(dump) = debug_trace_fn else {
                return HttpResponseData::text(
                    404,
                    "Not Found",
                    b"debug trace not configured\n".to_vec(),
                );
            };
            let limit = match query_param(query, "limit") {
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => n.clamp(1, MAX_DEBUG_TRACE_LIMIT),
                    Err(_) => {
                        return HttpResponseData::text(
                            400,
                            "Bad Request",
                            b"invalid limit\n".to_vec(),
                        );
                    }
                },
                None => DEFAULT_DEBUG_TRACE_LIMIT,
            };
            HttpResponseData::ok("text/plain; charset=utf-8", dump(limit).into_bytes())
        }
        _ => HttpResponseData::text(404, "Not Found", b"not found\n".to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_for_us_boundaries() {
        assert_eq!(bucket_for_us(0), 0);
        assert_eq!(bucket_for_us(1), 0);
        assert_eq!(bucket_for_us(2), 1);
        assert_eq!(bucket_for_us(3), 1);
        assert_eq!(bucket_for_us(4), 2);
        assert_eq!(bucket_for_us(100), 6);
        assert_eq!(bucket_for_us(u64::MAX), HISTOGRAM_BUCKETS - 1);
    }

    #[test]
    fn local_primitives_and_flush() {
        const COUNTERS: &[MetricDef] = &[MetricDef::new("ops_total", "Total ops.")];
        const GAUGES: &[GaugeDef] = &[GaugeDef::new("inflight", "Inflight ops.", GaugeAgg::Sum)];
        const HISTS: &[MetricDef] = &[MetricDef::new("lat_us", "Latency us.")];

        let reg = Arc::new(MetricsRegistry::new("svc", COUNTERS, GAUGES, HISTS, 2));
        let mut w0 = reg.lane_writer(0);
        let mut w1 = reg.lane_writer(1);

        w0.inc_counter_id(CounterId(0));
        w0.add_counter_id(CounterId(0), 4);
        w0.set_gauge_id(GaugeId(0), 3);
        w0.inc_gauge_id(GaugeId(0));
        w0.dec_gauge_id(GaugeId(0));
        w0.observe_histogram_id_us(HistogramId(0), 10);
        w0.flush_to_shared();

        w1.add_counter(0, 7);
        w1.set_gauge(0, 9);
        w1.observe_histogram_us(0, 100);
        w1.flush_to_shared();

        assert_eq!(reg.load_counter_id(0, CounterId(0)), 5);
        assert_eq!(reg.load_gauge_id(1, GaugeId(0)), 9);

        let agg = reg.render_prometheus(false);
        assert!(agg.contains("svc_ops_total 12\n"), "{agg}");
        assert!(agg.contains("svc_inflight 12\n"), "{agg}");
        assert!(agg.contains("svc_lat_us_sum 110\n"), "{agg}");
        assert!(agg.contains("svc_lat_us_count 2\n"), "{agg}");

        let per_lane = reg.render_prometheus(true);
        assert!(per_lane.contains("svc_ops_total{lane=\"0\"} 5\n"), "{per_lane}");
        assert!(per_lane.contains("svc_ops_total{lane=\"1\"} 7\n"), "{per_lane}");
    }

    fn req_get(target: &str) -> HttpRequestHead {
        let (path, query) = split_path_query(target);
        HttpRequestHead {
            method: "GET".to_string(),
            target: target.to_string(),
            path: path.to_string(),
            query: query.to_string(),
            version: 1,
            headers: Vec::new(),
            content_length: None,
            chunked: false,
            keep_alive: false,
            expect_100_continue: false,
            range: None,
        }
    }

    #[test]
    fn debug_trace_endpoint_unconfigured_returns_404() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let resp = route_request(
            &req_get("/debug/trace"),
            &[],
            &reg,
            false,
            None,
            None,
            None,
            None,
            false,
        );
        assert_eq!(resp.status, 404);
    }

    #[test]
    fn debug_trace_endpoint_configured_handles_limit_and_invalid() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let dump = |limit: usize| format!("limit={limit}\n");

        let resp = route_request(
            &req_get("/debug/trace"),
            &[],
            &reg,
            false,
            None,
            None,
            Some(&dump),
            None,
            false,
        );
        assert_eq!(resp.status, 200);
        assert_eq!(resp.content_type, "text/plain; charset=utf-8");
        assert_eq!(resp.body, format!("limit={DEFAULT_DEBUG_TRACE_LIMIT}\n").into_bytes());

        let resp = route_request(
            &req_get("/debug/trace?limit=5"),
            &[],
            &reg,
            false,
            None,
            None,
            Some(&dump),
            None,
            false,
        );
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"limit=5\n");

        // Clamping: 0 -> 1, > MAX -> MAX.
        let resp = route_request(
            &req_get("/debug/trace?limit=0"),
            &[],
            &reg,
            false,
            None,
            None,
            Some(&dump),
            None,
            false,
        );
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"limit=1\n");

        let resp = route_request(
            &req_get("/debug/trace?limit=99999"),
            &[],
            &reg,
            false,
            None,
            None,
            Some(&dump),
            None,
            false,
        );
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, format!("limit={MAX_DEBUG_TRACE_LIMIT}\n").into_bytes());

        // Invalid non-numeric limit -> 400.
        let resp = route_request(
            &req_get("/debug/trace?limit=abc"),
            &[],
            &reg,
            false,
            None,
            None,
            Some(&dump),
            None,
            false,
        );
        assert_eq!(resp.status, 400);
    }

    #[test]
    fn root_endpoint_lists_all_routes() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let resp = route_request(
            &req_get("/"),
            &[],
            &reg,
            false,
            None,
            None,
            None,
            None,
            false,
        );
        assert_eq!(resp.status, 200);
        assert_eq!(resp.content_type, "text/plain; charset=utf-8");
        let body = String::from_utf8(resp.body).unwrap();
        for route in [
            "/metrics",
            "/metrics/lanes",
            "/healthz",
            "/readyz",
            "/debug/trace",
            "/debug/logs",
            "/debug/log-level",
        ] {
            assert!(body.contains(route), "missing {route} in index:\n{body}");
        }
    }

    #[test]
    fn gauge_aggregation_supports_sum_and_max() {
        const GAUGES: &[GaugeDef] = &[
            GaugeDef::new("in_flight", "Sum gauge across lanes.", GaugeAgg::Sum),
            GaugeDef::new(
                "storage_pressure_pct",
                "Max gauge across lanes.",
                GaugeAgg::Max,
            ),
        ];
        let reg = Arc::new(MetricsRegistry::new("snode", &[], GAUGES, &[], 3));

        let mut l0 = reg.lane_writer(0);
        l0.set_gauge(0, 10);
        l0.set_gauge(1, 50);
        l0.flush_to_shared();

        let mut l1 = reg.lane_writer(1);
        l1.set_gauge(0, 20);
        l1.set_gauge(1, 80);
        l1.flush_to_shared();

        let mut l2 = reg.lane_writer(2);
        l2.set_gauge(0, 5);
        l2.set_gauge(1, 30);
        l2.flush_to_shared();

        let agg = reg.render_prometheus(false);
        assert!(agg.contains("snode_in_flight 35\n"), "{agg}");
        assert!(agg.contains("snode_storage_pressure_pct 80\n"), "{agg}");

        let per_lane = reg.render_prometheus(true);
        assert!(per_lane.contains("snode_storage_pressure_pct{lane=\"0\"} 50\n"), "{per_lane}");
        assert!(per_lane.contains("snode_storage_pressure_pct{lane=\"1\"} 80\n"), "{per_lane}");
        assert!(per_lane.contains("snode_storage_pressure_pct{lane=\"2\"} 30\n"), "{per_lane}");
    }

    #[test]
    fn lane_flush_does_not_clobber_process_level_gauges() {
        const GAUGES: &[GaugeDef] = &[
            GaugeDef::new("ready", "Ready flag.", GaugeAgg::Max),
            GaugeDef::new("uptime_s", "Uptime seconds.", GaugeAgg::Max),
            GaugeDef::new("lanes", "Lane count.", GaugeAgg::Max),
            GaugeDef::new("inflight", "Lane inflight ops.", GaugeAgg::Sum),
        ];
        let reg = Arc::new(MetricsRegistry::new("snode", &[], GAUGES, &[], 2));
        reg.store_gauge(0, 0, 1);
        reg.store_gauge(0, 1, 123);
        reg.store_gauge(0, 2, 2);

        let mut w0 = reg.lane_writer(0);
        w0.set_gauge(3, 7);
        w0.flush_to_shared();

        assert_eq!(reg.load_gauge(0, 0), 1);
        assert_eq!(reg.load_gauge(0, 1), 123);
        assert_eq!(reg.load_gauge(0, 2), 2);
        assert_eq!(reg.load_gauge(0, 3), 7);

        // Updating process-level gauge after flush is also preserved on next flush.
        reg.store_gauge(0, 1, 456);
        w0.flush_to_shared();
        assert_eq!(reg.load_gauge(0, 1), 456);
    }

    #[test]
    fn debug_endpoints_require_bearer_token_and_reject_off_by_default() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let ctrl = LogControl::new(LogLevel::Info, 1);
        let dump_logs = |_limit: usize, _fmt: LogFormat| "logline\n".to_string();
        let dump_trace = |_limit: usize| "traceline\n".to_string();

        // Missing token -> 401 on all /debug/* endpoints.
        for path in ["/debug/log-level", "/debug/logs", "/debug/trace"] {
            let resp = route_request(
                &req_get(path),
                &[],
                &reg,
                false,
                Some(&ctrl),
                Some(&dump_logs),
                Some(&dump_trace),
                Some("s3cr3t"),
                false,
            );
            assert_eq!(resp.status, 401, "expected 401 for {path}");
        }

        // Wrong token -> 401.
        let mut bad = req_get("/debug/logs");
        bad.headers.push(morze_http::Header {
            name: "Authorization".to_string(),
            value: "Bearer wrong!".to_string(),
        });
        let resp = route_request(
            &bad,
            &[],
            &reg,
            false,
            Some(&ctrl),
            Some(&dump_logs),
            Some(&dump_trace),
            Some("s3cr3t"),
            false,
        );
        assert_eq!(resp.status, 401);

        // Non-debug path still accessible without token.
        let resp = route_request(
            &req_get("/metrics"),
            &[],
            &reg,
            false,
            Some(&ctrl),
            Some(&dump_logs),
            Some(&dump_trace),
            Some("s3cr3t"),
            false,
        );
        assert_eq!(resp.status, 200);

        // Correct token -> 200.
        let mut ok = req_get("/debug/trace");
        ok.headers.push(morze_http::Header {
            name: "Authorization".to_string(),
            value: "Bearer s3cr3t".to_string(),
        });
        let resp = route_request(
            &ok,
            &[],
            &reg,
            false,
            Some(&ctrl),
            Some(&dump_logs),
            Some(&dump_trace),
            Some("s3cr3t"),
            false,
        );
        assert_eq!(resp.status, 200);

        // POST off disallowed by default.
        let mut post_off = req_get("/debug/log-level");
        post_off.method = "POST".to_string();
        post_off.headers.push(morze_http::Header {
            name: "Authorization".to_string(),
            value: "Bearer s3cr3t".to_string(),
        });
        let resp = route_request(
            &post_off,
            b"off",
            &reg,
            false,
            Some(&ctrl),
            Some(&dump_logs),
            Some(&dump_trace),
            Some("s3cr3t"),
            false,
        );
        assert_eq!(resp.status, 400);
        assert_eq!(ctrl.get_level(), LogLevel::Info);

        // POST off allowed when explicitly opted in.
        let resp = route_request(
            &post_off,
            b"off",
            &reg,
            false,
            Some(&ctrl),
            Some(&dump_logs),
            Some(&dump_trace),
            Some("s3cr3t"),
            true,
        );
        assert_eq!(resp.status, 200);
        assert_eq!(ctrl.get_level(), LogLevel::Off);
    }
}
