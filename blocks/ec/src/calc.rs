//! Offline erasure coding, LRC, and replication overhead and durability calculator.
//!
//! Uses a log-space birth-death Markov chain for drive and correlated failure-domain
//! MTTDL/durability estimates so probabilities never underflow to NaN.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::stripe::MZEC_HEADER_LEN;

const HOURS_PER_YEAR: f64 = 8760.0;
const LN_10: f64 = std::f64::consts::LN_10;

/// Protection scheme supported by the offline calculator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CalcScheme {
    /// N-way replication with write quorum W.
    Replicate { n: u8, w: u8 },
    /// Reed-Solomon erasure coding with K data and M parity shards.
    Rs { k: u8, m: u8 },
    /// Locally Repairable Code with K data shards split into L local groups
    /// (each with 1 local parity) and R global parity shards. Total shards = K + L + R.
    Lrc { k: u8, l: u8, r: u8 },
}

impl CalcScheme {
    /// Parses a protection scheme string (case-insensitive).
    ///
    /// Accepted formats:
    /// - Replication: `rep:3:2`, `3/2`
    /// - Reed-Solomon: `rs:5:2`, `5+2`
    /// - LRC: `lrc:32:2:2`, `32+2+2`
    pub fn parse(s: &str) -> Result<Self, String> {
        let trimmed = s.trim();
        let lower = trimmed.to_ascii_lowercase();

        let scheme = if let Some(rest) = lower.strip_prefix("rep:") {
            let mut parts = rest.split(':');
            let n = parse_u8(parts.next(), "n", trimmed)?;
            let w = parse_u8(parts.next(), "w", trimmed)?;
            if parts.next().is_some() {
                return Err(format!("invalid rep scheme '{trimmed}': expected rep:<n>:<w>"));
            }
            CalcScheme::Replicate { n, w }
        } else if let Some(rest) = lower.strip_prefix("rs:") {
            let mut parts = rest.split(':');
            let k = parse_u8(parts.next(), "k", trimmed)?;
            let m = parse_u8(parts.next(), "m", trimmed)?;
            if parts.next().is_some() {
                return Err(format!("invalid rs scheme '{trimmed}': expected rs:<k>:<m>"));
            }
            CalcScheme::Rs { k, m }
        } else if let Some(rest) = lower.strip_prefix("lrc:") {
            let mut parts = rest.split(':');
            let k = parse_u8(parts.next(), "k", trimmed)?;
            let l = parse_u8(parts.next(), "l", trimmed)?;
            let r = parse_u8(parts.next(), "r", trimmed)?;
            if parts.next().is_some() {
                return Err(format!(
                    "invalid lrc scheme '{trimmed}': expected lrc:<k>:<l>:<r>"
                ));
            }
            CalcScheme::Lrc { k, l, r }
        } else if lower.contains('/') {
            let mut parts = lower.split('/');
            let n = parse_u8(parts.next(), "n", trimmed)?;
            let w = parse_u8(parts.next(), "w", trimmed)?;
            if parts.next().is_some() {
                return Err(format!("invalid rep scheme '{trimmed}': expected <n>/<w>"));
            }
            CalcScheme::Replicate { n, w }
        } else if lower.contains('+') {
            let parts: Vec<&str> = lower.split('+').collect();
            match parts.len() {
                2 => {
                    let k = parse_u8(Some(parts[0]), "k", trimmed)?;
                    let m = parse_u8(Some(parts[1]), "m", trimmed)?;
                    CalcScheme::Rs { k, m }
                }
                3 => {
                    let k = parse_u8(Some(parts[0]), "k", trimmed)?;
                    let l = parse_u8(Some(parts[1]), "l", trimmed)?;
                    let r = parse_u8(Some(parts[2]), "r", trimmed)?;
                    CalcScheme::Lrc { k, l, r }
                }
                _ => {
                    return Err(format!(
                        "invalid scheme '{trimmed}': expected <k>+<m> or <k>+<l>+<r>"
                    ));
                }
            }
        } else {
            return Err(format!(
                "invalid scheme '{trimmed}': expected rep:N:W, N/W, rs:K:M, K+M, lrc:K:L:R, or K+L+R"
            ));
        };

        scheme.validate()?;
        Ok(scheme)
    }

    /// Validates scheme parameters.
    pub fn validate(&self) -> Result<(), String> {
        match *self {
            CalcScheme::Replicate { n, w } => {
                if n == 0 {
                    return Err("replication factor n must be >= 1".to_string());
                }
                if w == 0 || w > n {
                    return Err(format!("write quorum w={w} must satisfy 1 <= w <= n={n}"));
                }
            }
            CalcScheme::Rs { k, m } => {
                if k == 0 || m == 0 {
                    return Err("RS requires k >= 1 and m >= 1".to_string());
                }
                let total = k as u16 + m as u16;
                if total > 255 {
                    return Err(format!("RS total shards k+m={total} exceeds GF(2^8) limit 255"));
                }
            }
            CalcScheme::Lrc { k, l, r } => {
                if k == 0 || l == 0 || r == 0 {
                    return Err("LRC requires k >= 1, l >= 1, and r >= 1".to_string());
                }
                if l > k {
                    return Err(format!("LRC local groups l={l} must be <= k={k}"));
                }
                let total = k as u16 + l as u16 + r as u16;
                if total > 255 {
                    return Err(format!(
                        "LRC total shards k+l+r={total} exceeds GF(2^8) limit 255"
                    ));
                }
            }
        }
        Ok(())
    }

    /// Number of data shards (1 for replication, `k` for RS/LRC).
    pub fn data_shards(&self) -> u32 {
        match *self {
            CalcScheme::Replicate { .. } => 1,
            CalcScheme::Rs { k, .. } | CalcScheme::Lrc { k, .. } => k as u32,
        }
    }

    /// Total number of shards stored per stripe.
    pub fn total_shards(&self) -> u32 {
        match *self {
            CalcScheme::Replicate { n, .. } => n as u32,
            CalcScheme::Rs { k, m } => k as u32 + m as u32,
            CalcScheme::Lrc { k, l, r } => k as u32 + l as u32 + r as u32,
        }
    }

    /// Guaranteed minimum number of simultaneous shard losses tolerated.
    pub fn min_fault_tolerance(&self) -> u32 {
        match *self {
            CalcScheme::Replicate { n, .. } => (n - 1) as u32,
            CalcScheme::Rs { m, .. } => m as u32,
            CalcScheme::Lrc { r, .. } => r as u32 + 1,
        }
    }

    /// Maximum number of simultaneous shard losses tolerated in the best case.
    pub fn max_fault_tolerance(&self) -> u32 {
        match *self {
            CalcScheme::Replicate { n, .. } => (n - 1) as u32,
            CalcScheme::Rs { m, .. } => m as u32,
            CalcScheme::Lrc { l, r, .. } => l as u32 + r as u32,
        }
    }

    /// Maximum data shards in a single LRC local group (`ceil(k / l)`).
    pub fn local_group_data_shards(&self) -> Option<u32> {
        match *self {
            CalcScheme::Lrc { k, l, .. } => Some((k as u32).div_ceil(l as u32)),
            _ => None,
        }
    }
}

impl fmt::Display for CalcScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            CalcScheme::Replicate { n, w } => write!(f, "rep:{n}:{w}"),
            CalcScheme::Rs { k, m } => write!(f, "rs:{k}:{m}"),
            CalcScheme::Lrc { k, l, r } => write!(f, "lrc:{k}:{l}:{r}"),
        }
    }
}

/// A fault-domain layer (hierarchical or overlapping) for multi-layer durability modeling.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FaultLayer {
    pub name: String,
    pub domains: u32,
    pub afr: f64,
    pub mttr_hours: f64,
    #[serde(default)]
    pub max_per_domain: Option<u32>,
}

impl FaultLayer {
    /// Parses a fault layer spec: `<name>:<domains>:<afr>:<mttr_hours>[:<max_per_domain>]`.
    pub fn parse(s: &str) -> Result<Self, String> {
        let trimmed = s.trim();
        let parts: Vec<&str> = trimmed.split(':').map(str::trim).collect();
        if parts.len() != 4 && parts.len() != 5 {
            return Err(format!(
                "invalid fault layer '{trimmed}': expected name:domains:afr:mttr_hours[:max_per_domain]"
            ));
        }
        let name = parts[0].to_string();
        if name.is_empty() {
            return Err(format!("invalid fault layer '{trimmed}': empty name"));
        }
        let domains: u32 = parts[1]
            .parse()
            .map_err(|_| format!("invalid domains '{}' in fault layer '{trimmed}'", parts[1]))?;
        if domains == 0 {
            return Err(format!(
                "invalid fault layer '{trimmed}': domains must be >= 1"
            ));
        }
        let afr: f64 = parts[2]
            .parse()
            .map_err(|_| format!("invalid afr '{}' in fault layer '{trimmed}'", parts[2]))?;
        if !afr.is_finite() || afr < 0.0 {
            return Err(format!(
                "invalid fault layer '{trimmed}': afr must be finite and >= 0"
            ));
        }
        let mttr_hours: f64 = parts[3].parse().map_err(|_| {
            format!(
                "invalid mttr_hours '{}' in fault layer '{trimmed}'",
                parts[3]
            )
        })?;
        if !mttr_hours.is_finite() || mttr_hours <= 0.0 {
            return Err(format!(
                "invalid fault layer '{trimmed}': mttr_hours must be finite and > 0"
            ));
        }
        let max_per_domain = if parts.len() == 5 {
            let max_per: u32 = parts[4].parse().map_err(|_| {
                format!(
                    "invalid max_per_domain '{}' in fault layer '{trimmed}'",
                    parts[4]
                )
            })?;
            if max_per == 0 {
                return Err(format!(
                    "invalid fault layer '{trimmed}': max_per_domain must be >= 1"
                ));
            }
            Some(max_per)
        } else {
            None
        };
        Ok(Self {
            name,
            domains,
            afr,
            mttr_hours,
            max_per_domain,
        })
    }
}

/// Per-layer durability summary produced when `TopologyParams::layers` is non-empty.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LayerDurabilityReport {
    pub name: String,
    pub domains: u32,
    pub max_shards_per_domain: u32,
    pub effective_tolerance: u32,
    pub annual_loss_prob: f64,
    pub durability_nines: f64,
    pub is_bottleneck: bool,
}

/// Hardware, topology, and failure-rate parameters for durability calculations.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TopologyParams {
    pub domains: u32,
    pub drives_per_domain: u32,
    pub drive_size_tb: f64,
    pub drive_afr: f64,
    pub domain_afr: f64,
    pub domain_mttr_hours: f64,
    pub rebuild_bw_mbps: f64,
    pub mttr_hours_override: Option<f64>,
    pub chunk_bytes: u64,
    pub loss_rate: f64,
    pub pg_count: u64,
    #[serde(default)]
    pub layers: Vec<FaultLayer>,
}

impl Default for TopologyParams {
    fn default() -> Self {
        Self {
            domains: 40,
            drives_per_domain: 12,
            drive_size_tb: 16.0,
            drive_afr: 0.02,
            domain_afr: 0.005,
            domain_mttr_hours: 2.0,
            rebuild_bw_mbps: 200.0,
            mttr_hours_override: None,
            chunk_bytes: 4 * 1024 * 1024,
            loss_rate: 0.01,
            pg_count: 1024,
            layers: Vec::new(),
        }
    }
}

/// Full analytical report for a protection scheme under a given topology.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CalcReport {
    pub scheme: CalcScheme,
    pub scheme_label: String,
    pub total_shards: u32,
    pub data_shards: u32,
    pub min_fault_tolerance: u32,
    pub max_fault_tolerance: u32,
    pub storage_overhead: f64,
    pub effective_storage_overhead: f64,
    pub usable_ratio: f64,
    pub raw_tb_per_pb_usable: f64,
    pub write_bw_overhead: f64,
    pub write_iops_fanout: u32,
    pub healthy_read_amp: f64,
    pub degraded_point_read_amp: f64,
    pub expected_point_read_amp: f64,
    pub expected_stripe_read_amp: f64,
    pub degraded_stripe_prob: f64,
    pub read_failure_prob: f64,
    pub single_shard_repair_amp: f64,
    pub max_shards_per_domain: u32,
    pub effective_domain_tolerance: u32,
    pub warnings: Vec<String>,
    pub drive_mttr_hours: f64,
    pub annual_stripe_loss_prob: f64,
    pub annual_cluster_loss_prob: f64,
    pub drive_durability_nines: f64,
    pub mttdl_years: f64,
    pub annual_domain_loss_prob: f64,
    pub domain_durability_nines: f64,
    pub layer_reports: Vec<LayerDurabilityReport>,
    pub bottleneck_layer: String,
}

/// Formats a durability-nines metric, capping display at `>15.0`.
pub fn format_nines(nines: f64) -> String {
    if !nines.is_finite() || nines >= 15.0 {
        ">15.0".to_string()
    } else if nines < 0.0 {
        "0.0".to_string()
    } else {
        format!("{nines:.2}")
    }
}

/// Computes the full overhead, read/repair amplification, and durability report.
pub fn calculate(scheme: CalcScheme, topo: &TopologyParams) -> Result<CalcReport, String> {
    scheme.validate()?;

    let total_shards = scheme.total_shards();
    let data_shards = scheme.data_shards();
    let min_fault_tolerance = scheme.min_fault_tolerance();
    let max_fault_tolerance = scheme.max_fault_tolerance();

    let storage_overhead = total_shards as f64 / data_shards as f64;
    let effective_storage_overhead = match scheme {
        CalcScheme::Replicate { .. } => storage_overhead,
        CalcScheme::Rs { .. } | CalcScheme::Lrc { .. } => {
            if topo.chunk_bytes > 0 {
                let header_overhead =
                    (total_shards as f64 * MZEC_HEADER_LEN as f64) / topo.chunk_bytes as f64;
                storage_overhead + header_overhead
            } else {
                storage_overhead
            }
        }
    };
    let usable_ratio = data_shards as f64 / total_shards as f64;
    let raw_tb_per_pb_usable = effective_storage_overhead * 1000.0;

    let write_bw_overhead = storage_overhead;
    let write_iops_fanout = total_shards;

    let healthy_read_amp = 1.0;
    let degraded_point_read_amp = match scheme {
        CalcScheme::Replicate { .. } => 1.0,
        CalcScheme::Rs { k, .. } => k as f64,
        CalcScheme::Lrc { k, l, .. } => (k as u32).div_ceil(l as u32) as f64,
    };
    let single_shard_repair_amp = degraded_point_read_amp;

    let p = topo.loss_rate.clamp(0.0, 1.0);
    let degraded_stripe_prob = prob_at_least_one(total_shards, p);
    let read_failure_prob = binomial_tail_gt(total_shards, p, min_fault_tolerance);

    let expected_point_read_amp = match scheme {
        CalcScheme::Replicate { .. } => 1.0,
        CalcScheme::Rs { k, .. } => {
            let kf = k as f64;
            (1.0 - p) * 1.0 + p * kf
        }
        CalcScheme::Lrc { k, l, .. } => {
            let g = (k as u32).div_ceil(l as u32);
            let gf = g as f64;
            let kf = k as f64;
            let local_ok = (1.0 - p).powi(g as i32);
            (1.0 - p) * 1.0 + p * (local_ok * gf + (1.0 - local_ok) * kf)
        }
    };

    let expected_stripe_read_amp = match scheme {
        CalcScheme::Replicate { .. } => 1.0,
        CalcScheme::Rs { .. } | CalcScheme::Lrc { .. } => {
            let degraded_data_prob = prob_at_least_one(data_shards, p);
            1.0 + degraded_data_prob * ((degraded_point_read_amp - 1.0) / data_shards as f64)
        }
    };

    let domains = topo.domains.max(1);
    let max_shards_per_domain = total_shards.div_ceil(domains);
    let effective_domain_tolerance = min_fault_tolerance / max_shards_per_domain;
    let mut warnings = Vec::new();
    if topo.domains < total_shards {
        warnings.push(format!(
            "domains ({}) < total_shards ({total_shards}): up to {max_shards_per_domain} shard(s) share a failure domain (effective domain tolerance = {effective_domain_tolerance})",
            topo.domains
        ));
    }

    let drive_mttr_hours = match topo.mttr_hours_override {
        Some(h) if h.is_finite() && h > 0.0 => h,
        _ => {
            let bw_bps = (topo.rebuild_bw_mbps.max(1e-9)) * 1e6;
            let drive_bytes = topo.drive_size_tb.max(1e-9) * 1e12;
            (drive_bytes / bw_bps) / 3600.0
        }
    };

    let drive_lambda = (topo.drive_afr.max(0.0)) / HOURS_PER_YEAR;
    let drive_mu = 1.0 / drive_mttr_hours.max(1e-9);
    let log_drive_mttdl_hours =
        birth_death_log_mttdl_hours(total_shards, min_fault_tolerance, drive_lambda, drive_mu);
    let mttdl_years = log_to_years(log_drive_mttdl_hours);
    let annual_stripe_loss_prob = loss_prob_from_log_mttdl(log_drive_mttdl_hours, 1.0);
    let annual_cluster_loss_prob =
        loss_prob_from_log_mttdl(log_drive_mttdl_hours, topo.pg_count.max(1) as f64);
    let drive_durability_nines = nines_from_log_mttdl(log_drive_mttdl_hours, 1.0);

    let domain_lambda = (topo.domain_afr.max(0.0)) / HOURS_PER_YEAR;
    let domain_mu = 1.0 / topo.domain_mttr_hours.max(1e-9);
    let log_domain_mttdl_hours = birth_death_log_mttdl_hours(
        domains,
        effective_domain_tolerance,
        domain_lambda,
        domain_mu,
    );
    let annual_domain_loss_prob = loss_prob_from_log_mttdl(log_domain_mttdl_hours, 1.0);
    let domain_durability_nines = nines_from_log_mttdl(log_domain_mttdl_hours, 1.0);

    let mut layer_reports = Vec::with_capacity(topo.layers.len());
    let mut bottleneck_layer = if !topo.layers.is_empty() {
        "drive".to_string()
    } else if domain_durability_nines < drive_durability_nines {
        "domain".to_string()
    } else {
        "drive".to_string()
    };

    if !topo.layers.is_empty() {
        let mut weakest_nines = drive_durability_nines;
        let mut weakest_idx: Option<usize> = None;

        for (idx, layer) in topo.layers.iter().enumerate() {
            let layer_domains = layer.domains.max(1);
            let layer_max_shards = layer
                .max_per_domain
                .unwrap_or_else(|| total_shards.div_ceil(layer_domains))
                .max(1);
            let layer_eff_tol = min_fault_tolerance / layer_max_shards;
            let layer_lambda = (layer.afr.max(0.0)) / HOURS_PER_YEAR;
            let layer_mu = 1.0 / layer.mttr_hours.max(1e-9);
            let log_layer_mttdl = birth_death_log_mttdl_hours(
                layer_domains,
                layer_eff_tol,
                layer_lambda,
                layer_mu,
            );
            let layer_loss_prob = loss_prob_from_log_mttdl(log_layer_mttdl, 1.0);
            let layer_nines = nines_from_log_mttdl(log_layer_mttdl, 1.0);

            if layer_max_shards > min_fault_tolerance {
                warnings.push(format!(
                    "layer '{}' ({layer_domains} domain(s)): up to {layer_max_shards} shard(s)/domain > min_fault_tolerance ({min_fault_tolerance}): single {} outage causes data loss (effective tolerance = 0)",
                    layer.name, layer.name
                ));
            }

            if layer_nines < weakest_nines {
                weakest_nines = layer_nines;
                weakest_idx = Some(idx);
                bottleneck_layer = layer.name.clone();
            }

            layer_reports.push(LayerDurabilityReport {
                name: layer.name.clone(),
                domains: layer_domains,
                max_shards_per_domain: layer_max_shards,
                effective_tolerance: layer_eff_tol,
                annual_loss_prob: layer_loss_prob,
                durability_nines: layer_nines,
                is_bottleneck: false,
            });
        }

        if let Some(idx) = weakest_idx {
            layer_reports[idx].is_bottleneck = true;
        }
    }

    Ok(CalcReport {
        scheme,
        scheme_label: scheme.to_string(),
        total_shards,
        data_shards,
        min_fault_tolerance,
        max_fault_tolerance,
        storage_overhead,
        effective_storage_overhead,
        usable_ratio,
        raw_tb_per_pb_usable,
        write_bw_overhead,
        write_iops_fanout,
        healthy_read_amp,
        degraded_point_read_amp,
        expected_point_read_amp,
        expected_stripe_read_amp,
        degraded_stripe_prob,
        read_failure_prob,
        single_shard_repair_amp,
        max_shards_per_domain,
        effective_domain_tolerance,
        warnings,
        drive_mttr_hours,
        annual_stripe_loss_prob,
        annual_cluster_loss_prob,
        drive_durability_nines,
        mttdl_years,
        annual_domain_loss_prob,
        domain_durability_nines,
        layer_reports,
        bottleneck_layer,
    })
}

fn parse_u8(part: Option<&str>, name: &str, full: &str) -> Result<u8, String> {
    let raw = part.ok_or_else(|| format!("missing {name} in scheme '{full}'"))?;
    raw.parse::<u8>()
        .map_err(|_| format!("invalid {name} '{raw}' in scheme '{full}'"))
}

fn prob_at_least_one(n: u32, p: f64) -> f64 {
    if p <= 0.0 {
        return 0.0;
    }
    if p >= 1.0 {
        return 1.0;
    }
    let ln_q = (-p).ln_1p();
    (-(n as f64 * ln_q).exp_m1()).clamp(0.0, 1.0)
}

fn log_gamma_int(n: u32) -> f64 {
    let mut acc = 0.0;
    for i in 2..=n {
        acc += (i as f64).ln();
    }
    acc
}

fn binomial_tail_gt(n: u32, p: f64, threshold: u32) -> f64 {
    if threshold >= n || p <= 0.0 {
        return 0.0;
    }
    if p >= 1.0 {
        return 1.0;
    }
    let ln_p = p.ln();
    let ln_q = (-p).ln_1p();
    let ln_n_fact = log_gamma_int(n);

    let mut log_sum = f64::NEG_INFINITY;
    for k in (threshold + 1)..=n {
        let ln_choose = ln_n_fact - log_gamma_int(k) - log_gamma_int(n - k);
        let ln_term = ln_choose + (k as f64) * ln_p + ((n - k) as f64) * ln_q;
        log_sum = log_add_exp(log_sum, ln_term);
    }
    log_sum.exp().clamp(0.0, 1.0)
}

fn log_add_exp(a: f64, b: f64) -> f64 {
    if a == f64::NEG_INFINITY {
        return b;
    }
    if b == f64::NEG_INFINITY {
        return a;
    }
    let (hi, lo) = if a >= b { (a, b) } else { (b, a) };
    hi + (lo - hi).exp().ln_1p()
}

/// Computes `ln(MTTDL_hours)` for a birth-death Markov chain with `n` items,
/// absorbing failure at `tolerance + 1` simultaneous outages, per-item failure
/// rate `lambda` (per hour), and serial repair rate `mu` (per hour).
fn birth_death_log_mttdl_hours(n: u32, tolerance: u32, lambda: f64, mu: f64) -> f64 {
    if lambda <= 0.0 || n == 0 {
        return f64::INFINITY;
    }
    let max_state = tolerance.min(n.saturating_sub(1));
    let ln_mu = mu.max(1e-300).ln();

    let mut log_h = -((n as f64) * lambda).ln();
    let mut log_sum = log_h;

    for i in 1..=max_state {
        let b_i = ((n - i) as f64) * lambda;
        let ln_b_i = b_i.ln();
        // h_i = (1 + mu * h_{i-1}) / b_i
        log_h = log_add_exp(0.0, ln_mu + log_h) - ln_b_i;
        log_sum = log_add_exp(log_sum, log_h);
    }

    log_sum
}

fn log_to_years(log_hours: f64) -> f64 {
    if !log_hours.is_finite() {
        return f64::MAX;
    }
    let log_years = log_hours - HOURS_PER_YEAR.ln();
    if log_years > f64::MAX.ln() {
        f64::MAX
    } else {
        log_years.exp()
    }
}

fn loss_prob_from_log_mttdl(log_mttdl_hours: f64, multiplier: f64) -> f64 {
    if !log_mttdl_hours.is_finite() || multiplier <= 0.0 {
        return 0.0;
    }
    let log_hazard = multiplier.ln() + HOURS_PER_YEAR.ln() - log_mttdl_hours;
    if log_hazard >= 20.0 {
        1.0
    } else {
        let hazard = log_hazard.exp();
        (-(-hazard).exp_m1()).clamp(0.0, 1.0)
    }
}

fn nines_from_log_mttdl(log_mttdl_hours: f64, multiplier: f64) -> f64 {
    if !log_mttdl_hours.is_finite() || multiplier <= 0.0 {
        return 99.9;
    }
    let log_hazard = multiplier.ln() + HOURS_PER_YEAR.ln() - log_mttdl_hours;
    if log_hazard < -20.0 {
        // For tiny hazards, 1 - exp(-h) ~= h, so -log10(p) ~= -ln(h) / ln(10).
        (-log_hazard / LN_10).max(0.0)
    } else {
        let p = (-(-log_hazard.exp()).exp_m1()).clamp(0.0, 1.0);
        if p <= 0.0 {
            99.9
        } else {
            (-p.log10()).max(0.0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx_eq(a: f64, b: f64, tol: f64) {
        assert!(
            (a - b).abs() <= tol,
            "expected {a} ~= {b} (diff {}, tol {tol})",
            (a - b).abs()
        );
    }

    #[test]
    fn parse_all_formats() {
        assert_eq!(
            CalcScheme::parse("rep:3:2").unwrap(),
            CalcScheme::Replicate { n: 3, w: 2 }
        );
        assert_eq!(
            CalcScheme::parse("REP:3:2").unwrap(),
            CalcScheme::Replicate { n: 3, w: 2 }
        );
        assert_eq!(
            CalcScheme::parse("3/2").unwrap(),
            CalcScheme::Replicate { n: 3, w: 2 }
        );
        assert_eq!(
            CalcScheme::parse("rs:5:2").unwrap(),
            CalcScheme::Rs { k: 5, m: 2 }
        );
        assert_eq!(
            CalcScheme::parse("5+2").unwrap(),
            CalcScheme::Rs { k: 5, m: 2 }
        );
        assert_eq!(
            CalcScheme::parse("lrc:32:2:2").unwrap(),
            CalcScheme::Lrc { k: 32, l: 2, r: 2 }
        );
        assert_eq!(
            CalcScheme::parse("LRC:32:2:2").unwrap(),
            CalcScheme::Lrc { k: 32, l: 2, r: 2 }
        );
        assert_eq!(
            CalcScheme::parse("32+2+2").unwrap(),
            CalcScheme::Lrc { k: 32, l: 2, r: 2 }
        );
    }

    #[test]
    fn parse_rejects_invalid() {
        assert!(CalcScheme::parse("").is_err());
        assert!(CalcScheme::parse("rep:2:3").is_err());
        assert!(CalcScheme::parse("rs:0:2").is_err());
        assert!(CalcScheme::parse("lrc:4:5:1").is_err());
        assert!(CalcScheme::parse("1+2+3+4").is_err());
    }

    #[test]
    fn exact_storage_overheads() {
        let topo = TopologyParams::default();

        let rep = calculate(CalcScheme::parse("rep:3:2").unwrap(), &topo).unwrap();
        approx_eq(rep.storage_overhead, 3.0, 1e-9);
        assert_eq!(rep.min_fault_tolerance, 2);
        assert_eq!(rep.max_fault_tolerance, 2);

        let rs52 = calculate(CalcScheme::parse("5+2").unwrap(), &topo).unwrap();
        approx_eq(rs52.storage_overhead, 1.4, 1e-9);
        assert_eq!(rs52.min_fault_tolerance, 2);

        let rs103 = calculate(CalcScheme::parse("10+3").unwrap(), &topo).unwrap();
        approx_eq(rs103.storage_overhead, 1.3, 1e-9);
        assert_eq!(rs103.min_fault_tolerance, 3);

        let lrc32 = calculate(CalcScheme::parse("32+2+2").unwrap(), &topo).unwrap();
        approx_eq(lrc32.storage_overhead, 1.125, 1e-9);
        assert_eq!(lrc32.min_fault_tolerance, 3);
        assert_eq!(lrc32.max_fault_tolerance, 4);

        let lrc30 = calculate(CalcScheme::parse("30+2+2").unwrap(), &topo).unwrap();
        approx_eq(lrc30.storage_overhead, 34.0 / 30.0, 1e-4);
    }

    #[test]
    fn repair_amplification() {
        let topo = TopologyParams::default();

        let rep = calculate(CalcScheme::parse("rep:3:2").unwrap(), &topo).unwrap();
        approx_eq(rep.single_shard_repair_amp, 1.0, 1e-9);

        let rs103 = calculate(CalcScheme::parse("rs:10:3").unwrap(), &topo).unwrap();
        approx_eq(rs103.single_shard_repair_amp, 10.0, 1e-9);

        let lrc32 = calculate(CalcScheme::parse("lrc:32:2:2").unwrap(), &topo).unwrap();
        approx_eq(lrc32.single_shard_repair_amp, 16.0, 1e-9);
    }

    #[test]
    fn durability_monotonic_with_parity() {
        let topo = TopologyParams::default();
        let rs102 = calculate(CalcScheme::parse("rs:10:2").unwrap(), &topo).unwrap();
        let rs103 = calculate(CalcScheme::parse("rs:10:3").unwrap(), &topo).unwrap();

        assert!(rs103.mttdl_years > rs102.mttdl_years);
        assert!(rs103.drive_durability_nines > rs102.drive_durability_nines);
        assert!(rs103.annual_stripe_loss_prob <= rs102.annual_stripe_loss_prob);
    }

    #[test]
    fn warns_when_domains_less_than_total_shards() {
        let topo = TopologyParams {
            domains: 10,
            ..TopologyParams::default()
        };
        let report = calculate(CalcScheme::parse("lrc:32:2:2").unwrap(), &topo).unwrap();
        assert_eq!(report.max_shards_per_domain, 4);
        assert_eq!(report.effective_domain_tolerance, 0);
        assert!(!report.warnings.is_empty());
        assert!(report.warnings[0].contains("domains (10) < total_shards (36)"));
    }

    #[test]
    fn no_nan_at_extreme_loss_rates() {
        for loss_rate in [0.0, 1e-12, 0.5, 1.0] {
            let topo = TopologyParams {
                loss_rate,
                ..TopologyParams::default()
            };
            let report = calculate(CalcScheme::parse("lrc:32:2:2").unwrap(), &topo).unwrap();
            assert!(!report.read_failure_prob.is_nan());
            assert!(!report.degraded_stripe_prob.is_nan());
            assert!(!report.annual_stripe_loss_prob.is_nan());
            assert!(!report.annual_domain_loss_prob.is_nan());
            assert!(!report.drive_durability_nines.is_nan());
            assert!(!report.domain_durability_nines.is_nan());
        }
    }

    #[test]
    fn fault_layer_parse_all_and_invalid() {
        let host = FaultLayer::parse("host:48:0.01:2.0").unwrap();
        assert_eq!(host.name, "host");
        assert_eq!(host.domains, 48);
        approx_eq(host.afr, 0.01, 1e-12);
        approx_eq(host.mttr_hours, 2.0, 1e-12);
        assert_eq!(host.max_per_domain, None);

        let rack = FaultLayer::parse("rack:12:0.01:4").unwrap();
        assert_eq!(rack.name, "rack");
        assert_eq!(rack.domains, 12);
        assert_eq!(rack.max_per_domain, None);

        let power = FaultLayer::parse("power:4:0.002:2.0:2").unwrap();
        assert_eq!(power.name, "power");
        assert_eq!(power.domains, 4);
        approx_eq(power.afr, 0.002, 1e-12);
        approx_eq(power.mttr_hours, 2.0, 1e-12);
        assert_eq!(power.max_per_domain, Some(2));

        let net = FaultLayer::parse("net:4:0.005:1:2").unwrap();
        assert_eq!(net.name, "net");
        assert_eq!(net.max_per_domain, Some(2));

        assert!(FaultLayer::parse("").is_err());
        assert!(FaultLayer::parse(":4:0.01:1").is_err());
        assert!(FaultLayer::parse("power:0:0.01:1").is_err());
        assert!(FaultLayer::parse("power:4:-0.01:1").is_err());
        assert!(FaultLayer::parse("power:4:0.01:0").is_err());
        assert!(FaultLayer::parse("power:4:0.01:1:0").is_err());
        assert!(FaultLayer::parse("power:4:0.01").is_err());
        assert!(FaultLayer::parse("power:4:0.01:1:2:3").is_err());
    }

    #[test]
    fn multi_layer_identifies_bottleneck_and_pdu_warning() {
        let topo = TopologyParams {
            layers: vec![
                FaultLayer::parse("host:48:0.005:1:1").unwrap(),
                FaultLayer::parse("rack:12:0.01:4").unwrap(),
                FaultLayer::parse("power:2:0.002:2.0:4").unwrap(),
                FaultLayer::parse("net:4:0.005:1:2").unwrap(),
            ],
            ..TopologyParams::default()
        };
        // rs:5:2 has min_fault_tolerance = 2, total_shards = 7
        // power has max_per_domain = 4 > 2 => effective_tolerance = 0 => warning + bottleneck
        let report = calculate(CalcScheme::parse("rs:5:2").unwrap(), &topo).unwrap();
        assert_eq!(report.layer_reports.len(), 4);
        assert_eq!(report.bottleneck_layer, "power");
        let power = report
            .layer_reports
            .iter()
            .find(|l| l.name == "power")
            .unwrap();
        assert_eq!(power.max_shards_per_domain, 4);
        assert_eq!(power.effective_tolerance, 0);
        assert!(power.is_bottleneck);
        assert_eq!(
            report
                .layer_reports
                .iter()
                .filter(|l| l.is_bottleneck)
                .count(),
            1
        );
        assert!(
            report
                .warnings
                .iter()
                .any(|w| w.contains("layer 'power'") && w.contains("single power outage")),
            "expected single-PDU-outage warning, got {:?}",
            report.warnings
        );

        // When all fault layers have high durability, drive can be the bottleneck.
        let strong_layers = TopologyParams {
            drive_afr: 0.2,
            layers: vec![FaultLayer::parse("power:10:0.0001:0.5:1").unwrap()],
            ..TopologyParams::default()
        };
        let drive_btl = calculate(CalcScheme::parse("rs:5:2").unwrap(), &strong_layers).unwrap();
        assert_eq!(drive_btl.bottleneck_layer, "drive");
        assert!(drive_btl.layer_reports.iter().all(|l| !l.is_bottleneck));
    }
}
