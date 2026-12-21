//! Shared-nothing per-lane metrics and HTTP scrape/debug server.
//!
//! Each lane owns a [`LaneMetricsWriter`] holding plain `u64` counters, gauges,
//! and fixed-bucket log2 microsecond histograms. Hot-path updates perform zero
//! locks, zero allocations, and zero atomic read-modify-write instructions
//! (`LOCK XADD`). Once per reactor round, the lane calls
//! [`LaneMetricsWriter::flush_to_shared`], which performs store-only
//! `Ordering::Relaxed` writes to dirty slots in its cache-line-aligned mirror.
//! Aggregation happens only on the cold pull/scrape side inside
//! [`MetricsRegistry::render_prometheus`].

#![deny(unused_must_use)]

mod render;
mod server;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

pub use morze_http::{OffLaneRuntime, OffLaneRuntimeConfig};
pub use server::{
    DebugLogsFn, DebugTraceFn, MetricsServer, MetricsServerConfig, DEFAULT_DEBUG_LOG_LIMIT,
    DEFAULT_DEBUG_TRACE_LIMIT, MAX_DEBUG_LOG_LIMIT, MAX_DEBUG_TRACE_LIMIT,
    METRICS_MAX_REQUEST_BYTES,
};

/// Number of log2 microsecond buckets in every [`LocalHistogram`].
pub const HISTOGRAM_BUCKETS: usize = 32;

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

    /// Atomic increment for cold or shared-handle paths.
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
pub(crate) struct HistogramMirror {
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

    pub(crate) fn load_relaxed(&self) -> ([u64; HISTOGRAM_BUCKETS], u64, u64) {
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

pub(crate) struct LaneMirror {
    pub(crate) counters: Box<[PaddedAtomicU64]>,
    pub(crate) gauges: Box<[PaddedAtomicU64]>,
    pub(crate) histograms: Box<[HistogramMirror]>,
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
    pub(crate) service_name: String,
    pub(crate) counter_defs: Box<[MetricDef]>,
    pub(crate) gauge_defs: Box<[GaugeDef]>,
    pub(crate) histogram_defs: Box<[MetricDef]>,
    pub(crate) lanes: Box<[LaneSlot<LaneMirror>]>,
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
    /// Intended for cold paths or shared-handle adapters; lane hot paths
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
}

/// Exclusive per-lane metrics writer with plain `u64` hot-path updates.
///
/// Updates mutate only lane-local memory and mark modified slots dirty. Call
/// [`Self::flush_to_shared`] once per reactor round to publish dirty values
/// with store-only `Ordering::Relaxed` writes into the lane's
/// cache-line-aligned mirror slot without clobbering untouched slots.
pub struct LaneMetricsWriter {
    registry: Arc<MetricsRegistry>,
    lane_id: usize,
    counters: Vec<LocalCounter>,
    counter_dirty: Vec<bool>,
    gauges: Vec<LocalGauge>,
    gauge_dirty: Vec<bool>,
    histograms: Vec<LocalHistogram>,
    histogram_dirty: Vec<bool>,
}

impl LaneMetricsWriter {
    pub fn new(registry: Arc<MetricsRegistry>, lane_id: usize) -> Self {
        assert!(
            lane_id < registry.lane_count(),
            "lane_id {lane_id} out of range for registry with {} lanes",
            registry.lane_count()
        );
        let counters = vec![LocalCounter::new(); registry.counter_count()];
        let counter_dirty = vec![false; registry.counter_count()];
        let gauges = vec![LocalGauge::new(); registry.gauge_count()];
        let gauge_dirty = vec![false; registry.gauge_count()];
        let histograms = vec![LocalHistogram::new(); registry.histogram_count()];
        let histogram_dirty = vec![false; registry.histogram_count()];
        Self {
            registry,
            lane_id,
            counters,
            counter_dirty,
            gauges,
            gauge_dirty,
            histograms,
            histogram_dirty,
        }
    }

    #[inline]
    pub fn lane_id(&self) -> usize {
        self.lane_id
    }

    #[inline]
    pub fn inc_counter(&mut self, idx: usize) {
        self.counters[idx].inc();
        self.counter_dirty[idx] = true;
    }

    #[inline]
    pub fn add_counter(&mut self, idx: usize, delta: u64) {
        self.counters[idx].add(delta);
        self.counter_dirty[idx] = true;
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
        self.histogram_dirty[idx] = true;
    }

    #[inline]
    pub fn observe_histogram_sampled(
        &mut self,
        idx: usize,
        us: u64,
        sample_seq: u64,
        sample_mask: u64,
    ) {
        if (sample_seq & sample_mask) == 0 {
            self.histograms[idx].observe_us(us);
            self.histogram_dirty[idx] = true;
        }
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

    /// Publish dirty lane-local metrics into the shared mirror using store-only
    /// `Ordering::Relaxed` writes and clear their dirty flags.
    #[inline]
    pub fn flush_to_shared(&mut self) {
        let mirror = &self.registry.lanes[self.lane_id].0;
        for ((slot, counter), dirty) in mirror
            .counters
            .iter()
            .zip(self.counters.iter())
            .zip(self.counter_dirty.iter_mut())
        {
            if *dirty {
                slot.store_relaxed(counter.get());
                *dirty = false;
            }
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
        for ((slot, hist), dirty) in mirror
            .histograms
            .iter()
            .zip(self.histograms.iter())
            .zip(self.histogram_dirty.iter_mut())
        {
            if *dirty {
                slot.store_relaxed(hist);
                *dirty = false;
            }
        }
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

    #[test]
    fn gauge_aggregation_supports_sum_and_max() {
        const GAUGES: &[GaugeDef] = &[
            GaugeDef::new("in_flight", "Sum gauge across lanes.", GaugeAgg::Sum),
            GaugeDef::new("storage_pressure_pct", "Max gauge across lanes.", GaugeAgg::Max),
        ];
        let reg = Arc::new(MetricsRegistry::new("svc", &[], GAUGES, &[], 3));

        for (lane, inflight, pressure) in [(0, 10, 50), (1, 20, 80), (2, 5, 30)] {
            let mut w = reg.lane_writer(lane);
            w.set_gauge(0, inflight);
            w.set_gauge(1, pressure);
            w.flush_to_shared();
        }

        let agg = reg.render_prometheus(false);
        assert!(agg.contains("svc_in_flight 35\n"), "{agg}");
        assert!(agg.contains("svc_storage_pressure_pct 80\n"), "{agg}");

        let per_lane = reg.render_prometheus(true);
        assert!(per_lane.contains("svc_storage_pressure_pct{lane=\"0\"} 50\n"), "{per_lane}");
        assert!(per_lane.contains("svc_storage_pressure_pct{lane=\"1\"} 80\n"), "{per_lane}");
        assert!(per_lane.contains("svc_storage_pressure_pct{lane=\"2\"} 30\n"), "{per_lane}");
    }

    #[test]
    fn lane_flush_does_not_clobber_untouched_slots() {
        const COUNTERS: &[MetricDef] = &[
            MetricDef::new("cold_total", "Cold-path counter."),
            MetricDef::new("hot_total", "Hot-path counter."),
        ];
        const GAUGES: &[GaugeDef] = &[
            GaugeDef::new("ready", "Ready flag.", GaugeAgg::Max),
            GaugeDef::new("uptime_s", "Uptime seconds.", GaugeAgg::Max),
            GaugeDef::new("lanes", "Lane count.", GaugeAgg::Max),
            GaugeDef::new("inflight", "Lane inflight ops.", GaugeAgg::Sum),
        ];
        let reg = Arc::new(MetricsRegistry::new("svc", COUNTERS, GAUGES, &[], 2));
        reg.store_counter_id(0, CounterId(0), 99);
        reg.store_gauge_id(0, GaugeId(0), 1);
        reg.store_gauge_id(0, GaugeId(1), 123);
        reg.store_gauge_id(0, GaugeId(2), 2);

        let mut w0 = reg.lane_writer(0);
        w0.add_counter_id(CounterId(1), 4);
        w0.set_gauge_id(GaugeId(3), 7);
        w0.flush_to_shared();

        assert_eq!(reg.load_counter_id(0, CounterId(0)), 99);
        assert_eq!(reg.load_counter_id(0, CounterId(1)), 4);
        assert_eq!(reg.load_gauge_id(0, GaugeId(0)), 1);
        assert_eq!(reg.load_gauge_id(0, GaugeId(1)), 123);
        assert_eq!(reg.load_gauge_id(0, GaugeId(2)), 2);
        assert_eq!(reg.load_gauge_id(0, GaugeId(3)), 7);

        // Updating process-level values after flush is also preserved on next flush.
        reg.store_counter_id(0, CounterId(0), 105);
        reg.store_gauge_id(0, GaugeId(1), 456);
        w0.flush_to_shared();
        assert_eq!(reg.load_counter_id(0, CounterId(0)), 105);
        assert_eq!(reg.load_gauge_id(0, GaugeId(1)), 456);
    }
}
