//! Prometheus text exposition rendering for [`MetricsRegistry`].

use std::fmt::Write as _;

use morze_logging::LogControl;

use crate::{bucket_upper_bound_us, GaugeAgg, MetricsRegistry, HISTOGRAM_BUCKETS};

impl MetricsRegistry {
    pub(crate) fn format_metric_name(&self, name: &str) -> String {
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

pub(crate) fn append_runtime_metrics(
    out: &mut String,
    registry: &MetricsRegistry,
    accept_errors: u64,
    log_control: Option<&LogControl>,
) {
    let accept_name = registry.format_metric_name("http_accept_errors_total");
    let _ = writeln!(
        out,
        "# HELP {accept_name} Total HTTP listener accept errors."
    );
    let _ = writeln!(out, "# TYPE {accept_name} counter");
    let _ = writeln!(out, "{accept_name} {accept_errors}");

    if let Some(ctrl) = log_control {
        let dropped_name = registry.format_metric_name("log_dropped_events_total");
        let _ = writeln!(
            out,
            "# HELP {dropped_name} Total log events dropped due to full lane rings."
        );
        let _ = writeln!(out, "# TYPE {dropped_name} counter");
        let _ = writeln!(out, "{dropped_name} {}", ctrl.dropped_count());

        let errors_name = registry.format_metric_name("log_write_errors_total");
        let _ = writeln!(
            out,
            "# HELP {errors_name} Total background log writer I/O errors."
        );
        let _ = writeln!(out, "# TYPE {errors_name} counter");
        let _ = writeln!(out, "{errors_name} {}", ctrl.write_error_count());

        let written_name = registry.format_metric_name("log_written_events_total");
        let _ = writeln!(
            out,
            "# HELP {written_name} Total log events written by background log writer."
        );
        let _ = writeln!(out, "# TYPE {written_name} counter");
        let _ = writeln!(out, "{written_name} {}", ctrl.written_count());
    }
}
