//! Offline EC, LRC, ULRC, and replication overhead/durability calculator commands.

use std::fmt::Write as _;

use clap::{Args, Subcommand};
use morze_ec::{
    calculate, format_nines, CalcReport, CalcScheme, FaultLayer, TopologyParams, MZEC_HEADER_LEN,
};

use crate::CliError;

#[derive(Subcommand, Debug, Clone)]
pub(crate) enum EcAction {
    /// Compute overhead, amplification, and durability metrics for a single scheme
    Calc {
        /// Scheme spec (e.g. rep:3:2, 3/2, rs:5:2, 5+2, lrc:32:2:2, 32+2+2, ulrc:24:3:3)
        spec: String,
        #[command(flatten)]
        topo: TopoArgs,
    },
    /// Compare multiple protection schemes side-by-side
    Compare {
        /// Comma-separated list of scheme specs
        #[arg(
            value_delimiter = ',',
            default_value = "rep:3:2,rs:5:2,rs:8:2,rs:10:3,lrc:12:2:2,lrc:32:2:2"
        )]
        specs: Vec<String>,
        #[command(flatten)]
        topo: TopoArgs,
    },
    /// Search Pareto-optimal RS / UniformLRC shapes meeting a durability target
    Search(SearchArgs),
}

#[derive(Args, Clone, Debug)]
pub(crate) struct SearchArgs {
    /// Drive size in TB
    #[arg(long, default_value_t = 16.0)]
    pub(crate) drive_size_tb: f64,
    /// Drive rebuild bandwidth in MB/s
    #[arg(long, default_value_t = 200.0)]
    pub(crate) rebuild_bw_mbps: f64,
    /// Minimum permanent durability in nines
    #[arg(long, default_value_t = 11.0)]
    pub(crate) min_dur_nines: f64,
    /// Number of failure domains (racks/hosts)
    #[arg(long, default_value_t = 40)]
    pub(crate) domains: u32,
    /// Annualized drive failure rate (AFR)
    #[arg(long, default_value_t = 0.02)]
    pub(crate) drive_afr: f64,
    /// Annualized failure-domain outage rate
    #[arg(long, default_value_t = 0.005)]
    pub(crate) domain_afr: f64,
    /// Failure-domain MTTR in hours
    #[arg(long, default_value_t = 2.0)]
    pub(crate) domain_mttr_hours: f64,
    /// Placement group count for cluster-level annual loss probability
    #[arg(long, default_value_t = 1024)]
    pub(crate) pg_count: u64,
    /// Per-shard unavailability/loss rate for read amplification modeling
    #[arg(long, default_value_t = 0.01)]
    pub(crate) loss_rate: f64,
}

#[derive(Args, Clone, Debug)]
pub(crate) struct TopoArgs {
    /// Number of failure domains (e.g. racks/hosts)
    #[arg(long, default_value_t = 40)]
    pub(crate) domains: u32,
    /// Drives per failure domain
    #[arg(long, default_value_t = 12)]
    pub(crate) drives_per_domain: u32,
    /// Drive size in TB
    #[arg(long, default_value_t = 16.0)]
    pub(crate) drive_size_tb: f64,
    /// Annualized drive failure rate (AFR)
    #[arg(long, default_value_t = 0.02)]
    pub(crate) drive_afr: f64,
    /// Annualized failure-domain outage rate
    #[arg(long, default_value_t = 0.005)]
    pub(crate) domain_afr: f64,
    /// Failure-domain MTTR in hours
    #[arg(long, default_value_t = 2.0)]
    pub(crate) domain_mttr_hours: f64,
    /// Drive rebuild bandwidth in MB/s
    #[arg(long, default_value_t = 200.0)]
    pub(crate) rebuild_bw_mbps: f64,
    /// Optional override for drive MTTR in hours
    #[arg(long)]
    pub(crate) mttr_hours: Option<f64>,
    /// Chunk size in bytes for MZEC header overhead calculation
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    pub(crate) chunk_bytes: u64,
    /// Per-shard unavailability/loss rate for read amplification modeling
    #[arg(long, default_value_t = 0.01)]
    pub(crate) loss_rate: f64,
    /// Placement group count for cluster-level annual loss probability
    #[arg(long, default_value_t = 1024)]
    pub(crate) pg_count: u64,
    /// Repeatable fault layer spec: name:domains:afr:mttr_h[:max_per_domain|perm|trans][:perm|trans]
    #[arg(long = "layer")]
    pub(crate) layers: Vec<String>,
}

fn validate_topology(params: &TopologyParams) -> Result<(), CliError> {
    if params.domains == 0 {
        return Err(CliError::usage("invalid --domains: must be >= 1"));
    }
    if params.drives_per_domain == 0 {
        return Err(CliError::usage("invalid --drives-per-domain: must be >= 1"));
    }
    if !params.drive_size_tb.is_finite() || params.drive_size_tb <= 0.0 {
        return Err(CliError::usage(
            "invalid --drive-size-tb: must be finite and > 0",
        ));
    }
    let drive_bytes = params.drive_size_tb * 1e12;
    if !drive_bytes.is_finite() || drive_bytes <= 0.0 {
        return Err(CliError::usage(
            "invalid --drive-size-tb: scaled byte size overflows or is not positive",
        ));
    }
    if !params.drive_afr.is_finite() || !(0.0..=1.0).contains(&params.drive_afr) {
        return Err(CliError::usage(
            "invalid --drive-afr: must be finite and within [0, 1]",
        ));
    }
    if !params.domain_afr.is_finite() || !(0.0..=1.0).contains(&params.domain_afr) {
        return Err(CliError::usage(
            "invalid --domain-afr: must be finite and within [0, 1]",
        ));
    }
    if !params.domain_mttr_hours.is_finite() || params.domain_mttr_hours <= 0.0 {
        return Err(CliError::usage(
            "invalid --domain-mttr-hours: must be finite and > 0",
        ));
    }
    if !params.rebuild_bw_mbps.is_finite() || params.rebuild_bw_mbps <= 0.0 {
        return Err(CliError::usage(
            "invalid --rebuild-bw-mbps: must be finite and > 0",
        ));
    }
    let bw_bps = params.rebuild_bw_mbps * 1e6;
    if !bw_bps.is_finite() || bw_bps <= 0.0 {
        return Err(CliError::usage(
            "invalid --rebuild-bw-mbps: scaled bandwidth overflows or is not positive",
        ));
    }
    if let Some(m) = params.mttr_hours_override {
        if !m.is_finite() || m <= 0.0 {
            return Err(CliError::usage(
                "invalid --mttr-hours: must be finite and > 0",
            ));
        }
    } else {
        let drive_mttr_hours = (drive_bytes / bw_bps) / 3600.0;
        if !drive_mttr_hours.is_finite() || drive_mttr_hours <= 0.0 {
            return Err(CliError::usage(
                "invalid drive MTTR: derived (drive_size_tb * 1e12 / (rebuild_bw_mbps * 1e6)) / 3600 overflows or is not positive",
            ));
        }
    }
    if params.chunk_bytes == 0 {
        return Err(CliError::usage("invalid --chunk-bytes: must be >= 1"));
    }
    if !params.loss_rate.is_finite() || !(0.0..=1.0).contains(&params.loss_rate) {
        return Err(CliError::usage(
            "invalid --loss-rate: must be finite and within [0, 1]",
        ));
    }
    if params.pg_count == 0 {
        return Err(CliError::usage("invalid --pg-count: must be >= 1"));
    }
    for layer in &params.layers {
        if !layer.afr.is_finite() || !(0.0..=1.0).contains(&layer.afr) {
            return Err(CliError::usage(format!(
                "invalid --layer '{}': afr {} must be finite and within [0, 1]",
                layer.name, layer.afr
            )));
        }
    }
    Ok(())
}

impl TopoArgs {
    fn to_params(&self) -> Result<TopologyParams, CliError> {
        let mut layers = Vec::with_capacity(self.layers.len());
        for spec in &self.layers {
            layers.push(FaultLayer::parse(spec).map_err(CliError::usage)?);
        }
        let params = TopologyParams {
            domains: self.domains,
            drives_per_domain: self.drives_per_domain,
            drive_size_tb: self.drive_size_tb,
            drive_afr: self.drive_afr,
            domain_afr: self.domain_afr,
            domain_mttr_hours: self.domain_mttr_hours,
            rebuild_bw_mbps: self.rebuild_bw_mbps,
            mttr_hours_override: self.mttr_hours,
            chunk_bytes: self.chunk_bytes,
            loss_rate: self.loss_rate,
            pg_count: self.pg_count,
            layers,
        };
        validate_topology(&params)?;
        Ok(params)
    }
}

impl SearchArgs {
    fn to_params(&self) -> Result<TopologyParams, CliError> {
        if !self.min_dur_nines.is_finite() || self.min_dur_nines < 0.0 {
            return Err(CliError::usage(
                "invalid --min-dur-nines: must be finite and >= 0",
            ));
        }
        let params = TopologyParams {
            domains: self.domains,
            drive_size_tb: self.drive_size_tb,
            drive_afr: self.drive_afr,
            domain_afr: self.domain_afr,
            domain_mttr_hours: self.domain_mttr_hours,
            rebuild_bw_mbps: self.rebuild_bw_mbps,
            loss_rate: self.loss_rate,
            pg_count: self.pg_count,
            ..TopologyParams::default()
        };
        validate_topology(&params)?;
        Ok(params)
    }
}

pub(crate) fn run_ec(action: &EcAction, json: bool) -> Result<(), CliError> {
    match action {
        EcAction::Calc { spec, topo } => {
            let scheme = CalcScheme::parse(spec).map_err(CliError::usage)?;
            let params = topo.to_params()?;
            let report = calculate(scheme, &params).map_err(CliError::usage)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else {
                let is_tty = std::io::IsTerminal::is_terminal(&std::io::stdout());
                print!("{}", format_ec_report(&report, &params, is_tty));
            }
        }
        EcAction::Compare { specs, topo } => {
            let params = topo.to_params()?;
            let mut reports = Vec::with_capacity(specs.len());
            for spec in specs {
                let s = spec.trim();
                if s.is_empty() {
                    return Err(CliError::usage(
                        "invalid ec compare specs: empty scheme entry",
                    ));
                }
                let scheme = CalcScheme::parse(s).map_err(CliError::usage)?;
                reports.push(calculate(scheme, &params).map_err(CliError::usage)?);
            }
            if reports.is_empty() {
                return Err(CliError::usage(
                    "invalid ec compare specs: provide at least one protection scheme",
                ));
            }
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&reports)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else {
                let is_tty = std::io::IsTerminal::is_terminal(&std::io::stdout());
                print!("{}", format_ec_compare(&reports, &params, is_tty));
            }
        }
        EcAction::Search(args) => {
            let params = args.to_params()?;
            let frontier = ec_search(&params, args.min_dur_nines)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&frontier)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else {
                print!("{}", format_ec_search(&frontier, &params, args.min_dur_nines));
            }
        }
    }
    Ok(())
}

pub(crate) fn ec_search(topo: &TopologyParams, min_dur_nines: f64) -> Result<Vec<CalcReport>, CliError> {
    let mut candidates = Vec::new();
    for &k in &[4u8, 6, 8, 10, 12, 16, 20, 24] {
        for m in 1u8..=4 {
            let scheme = CalcScheme::Rs { k, m };
            if scheme.total_shards() > topo.domains {
                continue;
            }
            let r = calculate(scheme, topo).map_err(CliError::usage)?;
            if r.permanent_durability_nines >= min_dur_nines {
                candidates.push(r);
            }
        }
    }
    for &k in &[8u8, 12, 16, 20, 24, 32] {
        for &l in &[2u8, 3, 4] {
            for &g in &[2u8, 3, 4] {
                let scheme = CalcScheme::UniformLrc { k, l, g };
                if scheme.total_shards() > topo.domains {
                    continue;
                }
                let r = calculate(scheme, topo).map_err(CliError::usage)?;
                if r.permanent_durability_nines >= min_dur_nines {
                    candidates.push(r);
                }
            }
        }
    }

    let mut frontier = Vec::new();
    for (i, a) in candidates.iter().enumerate() {
        let dominated = candidates.iter().enumerate().any(|(j, b)| {
            if i == j {
                return false;
            }
            let le_ovhd = b.effective_storage_overhead <= a.effective_storage_overhead;
            let le_rep = b.single_shard_repair_amp <= a.single_shard_repair_amp;
            let strict = b.effective_storage_overhead < a.effective_storage_overhead
                || b.single_shard_repair_amp < a.single_shard_repair_amp;
            le_ovhd && le_rep && strict
        });
        if !dominated {
            frontier.push(a.clone());
        }
    }
    frontier.sort_by(|a, b| {
        a.effective_storage_overhead
            .total_cmp(&b.effective_storage_overhead)
            .then_with(|| a.single_shard_repair_amp.total_cmp(&b.single_shard_repair_amp))
            .then_with(|| a.scheme_label.cmp(&b.scheme_label))
    });
    Ok(frontier)
}

fn format_tolerance(r: &CalcReport) -> String {
    if r.min_fault_tolerance == r.max_fault_tolerance {
        format!("{}", r.min_fault_tolerance)
    } else {
        format!("{}/{}", r.min_fault_tolerance, r.max_fault_tolerance)
    }
}

pub(crate) fn format_ec_search(
    reports: &[CalcReport],
    topo: &TopologyParams,
    min_dur_nines: f64,
) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "ec search: drive={:.1}TB, rebuild={:.0}MB/s, domains={}, min_dur_nines={:.2}",
        topo.drive_size_tb, topo.rebuild_bw_mbps, topo.domains, min_dur_nines
    );
    if reports.is_empty() {
        let _ = writeln!(
            out,
            "no candidate RS or UniformLRC shape met the durability target"
        );
        return out;
    }
    let _ = writeln!(
        out,
        "{:<14} {:>4} {:>7} {:>7} {:>7} {:>8} {:>8}",
        "SCHEME", "N", "MIN/MAX", "OVHD", "REPAIR", "DUR_9S", "AVAIL_9S"
    );
    for r in reports {
        let _ = writeln!(
            out,
            "{:<14} {:>4} {:>7} {:>7.3} {:>7.1} {:>8} {:>8}",
            r.scheme_label,
            r.total_shards,
            format_tolerance(r),
            r.effective_storage_overhead,
            r.single_shard_repair_amp,
            format_nines(r.permanent_durability_nines),
            format_nines(r.availability_nines)
        );
    }
    out
}

pub(crate) fn format_ec_report(r: &CalcReport, topo: &TopologyParams, include_notes: bool) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "scheme:                    {}", r.scheme_label);
    let _ = writeln!(
        out,
        "shards:                    {} total ({} data)",
        r.total_shards, r.data_shards
    );
    let _ = writeln!(
        out,
        "fault tolerance:           min={} max={} shard(s)",
        r.min_fault_tolerance, r.max_fault_tolerance
    );
    let _ = writeln!(
        out,
        "storage overhead:          {:.4}x (effective: {:.4}x)",
        r.storage_overhead, r.effective_storage_overhead
    );
    let _ = writeln!(out, "usable ratio:              {:.2}%", r.usable_ratio * 100.0);
    let _ = writeln!(out, "raw TB per PB usable:      {:.1} TB", r.raw_tb_per_pb_usable);
    let _ = writeln!(out, "write bw overhead:         {:.4}x", r.write_bw_overhead);
    let _ = writeln!(out, "write IOPS fanout:         {}", r.write_iops_fanout);
    let _ = writeln!(out, "healthy read amp:          {:.2}x", r.healthy_read_amp);
    let _ = writeln!(out, "degraded point read amp:   {:.2}x", r.degraded_point_read_amp);
    let _ = writeln!(
        out,
        "expected point read amp:   {:.4}x (loss_rate={:.4})",
        r.expected_point_read_amp, topo.loss_rate
    );
    let _ = writeln!(
        out,
        "expected stripe read amp:  {:.4}x",
        r.expected_stripe_read_amp
    );
    let _ = writeln!(out, "degraded stripe prob:      {:.6e}", r.degraded_stripe_prob);
    let _ = writeln!(out, "read failure prob:         {:.6e}", r.read_failure_prob);
    let _ = writeln!(out, "single-shard repair amp:   {:.2}x", r.single_shard_repair_amp);
    let _ = writeln!(
        out,
        "domains:                   {} (max {} shard/domain, eff dom tol={})",
        topo.domains, r.max_shards_per_domain, r.effective_domain_tolerance
    );
    let _ = writeln!(out, "drive MTTR:                {:.2} hours", r.drive_mttr_hours);
    let _ = writeln!(out, "MTTDL (drive, stripe):     {:.3e} years", r.mttdl_years);
    let _ = writeln!(
        out,
        "annual stripe loss prob:   {:.3e}",
        r.annual_stripe_loss_prob
    );
    let _ = writeln!(
        out,
        "annual cluster loss prob:  {:.3e} (pg_count={})",
        r.annual_cluster_loss_prob, topo.pg_count
    );
    let _ = writeln!(
        out,
        "drive durability (nines):  {}",
        format_nines(r.drive_durability_nines)
    );
    let _ = writeln!(
        out,
        "annual domain loss prob:   {:.3e}",
        r.annual_domain_loss_prob
    );
    let _ = writeln!(
        out,
        "domain durability (nines): {}",
        format_nines(r.domain_durability_nines)
    );
    let _ = writeln!(out, "bottleneck layer:          {}", r.bottleneck_layer);
    if !r.layer_reports.is_empty() {
        let _ = writeln!(out, "fault layers:");
        let _ = writeln!(
            out,
            "  {:<12} {:>7} {:>7} {:>7} {:>11} {:>8}",
            "LAYER", "DOMAINS", "MAX/DOM", "EFF_TOL", "LOSS_PROB", "NINES"
        );
        for lr in &r.layer_reports {
            let marker = if lr.is_bottleneck { " [BOTTLENECK]" } else { "" };
            let _ = writeln!(
                out,
                "  {:<12} {:>7} {:>7} {:>7} {:>11.3e} {:>8}{marker}",
                lr.name,
                lr.domains,
                lr.max_shards_per_domain,
                lr.effective_tolerance,
                lr.annual_loss_prob,
                format_nines(lr.durability_nines)
            );
        }
    }
    for w in &r.warnings {
        let _ = writeln!(out, "warning: {w}");
    }
    if include_notes {
        let _ = writeln!(out);
        let _ = writeln!(out, "Notes:");
        let _ = writeln!(
            out,
            "  storage overhead   Raw N/K; effective includes the {MZEC_HEADER_LEN}-byte MZEC shard header."
        );
        let _ = writeln!(
            out,
            "  read amp           Expected multiplier at loss_rate; degraded uses k (RS) or ceil(k/l) (LRC)."
        );
        let _ = writeln!(
            out,
            "  repair amp         Shards read to reconstruct one missing shard (1x rep, k RS, ceil(k/l) LRC)."
        );
        let _ = writeln!(
            out,
            "  drive durability   Annualized nines (-log10 P_loss) from a Markov drive failure/rebuild model."
        );
        let _ = writeln!(
            out,
            "  domain durability  Annualized nines for correlated failure-domain outages."
        );
    }
    out
}

pub(crate) fn format_ec_compare(
    reports: &[CalcReport],
    topo: &TopologyParams,
    include_legend: bool,
) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "topology: domains={}, drive={:.1}TB, afr={:.3}, dom_afr={:.4}, dom_mttr={:.1}h, rebuild={:.0}MB/s, loss={:.4}, pgs={}",
        topo.domains,
        topo.drive_size_tb,
        topo.drive_afr,
        topo.domain_afr,
        topo.domain_mttr_hours,
        topo.rebuild_bw_mbps,
        topo.loss_rate,
        topo.pg_count
    );
    let show_bottleneck = reports.iter().any(|r| !r.layer_reports.is_empty());
    let _ = write!(
        out,
        "{:<13} {:>4} {:>7} {:>6} {:>6} {:>5} {:>7} {:>7} {:>6} {:>7} {:>7} {:>8} {:>8}",
        "SCHEME",
        "N",
        "MIN/MAX",
        "OVHD",
        "WR_BW",
        "WR_IO",
        "AVG_RD",
        "STRP_RD",
        "REPAIR",
        "DOM_TOL",
        "DUR_9S",
        "AVAIL_9S",
        "FAIL_P"
    );
    if show_bottleneck {
        let _ = write!(out, " {:<10}", "BOTTLENECK");
    }
    let _ = writeln!(out);
    for r in reports {
        let _ = write!(
            out,
            "{:<13} {:>4} {:>7} {:>6.3} {:>6.2} {:>5} {:>7.3} {:>7.3} {:>6.1} {:>7} {:>7} {:>8} {:>8.2e}",
            r.scheme_label,
            r.total_shards,
            format_tolerance(r),
            r.effective_storage_overhead,
            r.write_bw_overhead,
            r.write_iops_fanout,
            r.expected_point_read_amp,
            r.expected_stripe_read_amp,
            r.single_shard_repair_amp,
            r.effective_domain_tolerance,
            format_nines(r.permanent_durability_nines),
            format_nines(r.availability_nines),
            r.read_failure_prob
        );
        if show_bottleneck {
            let _ = write!(out, " {:<10}", r.bottleneck_layer);
        }
        let _ = writeln!(out);
    }
    for r in reports {
        for w in &r.warnings {
            let _ = writeln!(out, "warning [{}]: {w}", r.scheme_label);
        }
    }
    if include_legend {
        let _ = writeln!(out);
        let _ = writeln!(out, "Columns:");
        let _ = writeln!(out, "  N        Total shards per stripe (data + local parity + global parity)");
        let _ = writeln!(out, "  MIN/MAX  Guaranteed / maximum simultaneous shard erasures survived");
        let _ = writeln!(
            out,
            "  OVHD     Effective storage overhead (includes {MZEC_HEADER_LEN}-byte MZEC shard header)"
        );
        let _ = writeln!(out, "  WR_BW    Write bandwidth overhead (total_shards / data_shards)");
        let _ = writeln!(out, "  WR_IO    Write IOPS fan-out (shards written per stripe write)");
        let _ = writeln!(out, "  AVG_RD   Average point-read amplification at the given loss_rate");
        let _ = writeln!(out, "  STRP_RD  Average full-stripe read amplification at the given loss_rate");
        let _ = writeln!(out, "  REPAIR   Shards read to rebuild one missing shard (1x rep, k RS, ceil(k/l) LRC, r_loc TB)");
        let _ = writeln!(out, "  DOM_TOL  Effective failure-domain outages tolerated simultaneously");
        let _ = writeln!(out, "  DUR_9S   Permanent durability in nines across drives and permanent layers");
        let _ = writeln!(out, "  AVAIL_9S Steady-state read availability in nines across all layers");
        let _ = writeln!(out, "  FAIL_P   Probability a stripe is unreadable at the given loss_rate");
    }
    out
}

#[cfg(test)]
mod tests {
    use std::process::ExitCode;

    use clap::Parser;

    use super::*;
    use crate::{Cli, Command};

    #[test]
    fn cli_parses_ec_subcommands() {
        let calc = Cli::try_parse_from(["morze-ctl", "ec", "calc", "rs:8:2", "--domains", "16"])
            .expect("parse ec calc");
        match calc.command {
            Command::Ec {
                action: EcAction::Calc { spec, topo },
            } => {
                assert_eq!(spec, "rs:8:2");
                assert_eq!(topo.domains, 16);
            }
            _ => panic!("expected Ec::Calc"),
        }

        let cmp = Cli::try_parse_from(["morze-ctl", "ec", "compare", "rep:3:2,rs:8:2"])
            .expect("parse ec compare");
        match cmp.command {
            Command::Ec {
                action: EcAction::Compare { specs, .. },
            } => {
                assert_eq!(specs, vec!["rep:3:2".to_string(), "rs:8:2".to_string()]);
            }
            _ => panic!("expected Ec::Compare"),
        }

        let search = Cli::try_parse_from([
            "morze-ctl",
            "ec",
            "search",
            "--min-dur-nines",
            "9.5",
            "--domains",
            "32",
        ])
        .expect("parse ec search");
        match search.command {
            Command::Ec {
                action: EcAction::Search(args),
            } => {
                assert_eq!(args.min_dur_nines, 9.5);
                assert_eq!(args.domains, 32);
            }
            _ => panic!("expected Ec::Search"),
        }
    }

    #[test]
    fn invalid_ec_geometry_and_topology_return_exit_code_2() {
        let bad_cases: &[&[&str]] = &[
            &["morze-ctl", "ec", "calc", "rs:0:2"],
            &["morze-ctl", "ec", "calc", "rs:250:10"],
            &["morze-ctl", "ec", "calc", "ulrc:16:1:3"],
            &["morze-ctl", "ec", "calc", "tb:10:12:2"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--domains", "0"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--drives-per-domain", "0"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--drive-size-tb=-1"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--drive-size-tb", "1e308"],
            &[
                "morze-ctl",
                "ec",
                "calc",
                "rs:8:2",
                "--drive-size-tb",
                "1e305",
                "--rebuild-bw-mbps",
                "1e-10",
            ],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--rebuild-bw-mbps", "1e305"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--chunk-bytes", "0"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--drive-afr", "1.5"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--loss-rate", "2.0"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--mttr-hours", "0"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--pg-count", "0"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--layer", "rack:0:0.01:2"],
            &["morze-ctl", "ec", "calc", "rs:8:2", "--layer", "rack:4:1.5:2"],
            &["morze-ctl", "ec", "compare", " , "],
            &["morze-ctl", "ec", "compare", "rs:8:2,,rep:3:2"],
            &["morze-ctl", "ec", "search", "--min-dur-nines=-1"],
            &["morze-ctl", "ec", "search", "--drive-size-tb", "1e308"],
        ];

        for argv in bad_cases {
            let cli = Cli::try_parse_from(*argv).expect("should parse to reach validator");
            let Command::Ec { ref action } = cli.command else {
                panic!("expected Ec command for {argv:?}");
            };
            let err = run_ec(action, false).expect_err(&format!("expected error for {argv:?}"));
            assert_eq!(
                err.exit_code(),
                ExitCode::from(2),
                "expected exit code 2 for {argv:?}, got {err:?}"
            );
        }
    }

    #[test]
    fn ec_calc_and_compare_format_overhead_and_durability() {
        let topo = TopologyParams::default();
        let rs = calculate(CalcScheme::Rs { k: 8, m: 2 }, &topo).expect("calculate rs:8:2");
        assert!((rs.storage_overhead - 1.25).abs() < 1e-6);
        assert_eq!(rs.min_fault_tolerance, 2);
        assert_eq!(rs.max_fault_tolerance, 2);
        let report_text = format_ec_report(&rs, &topo, true);
        assert!(report_text.contains("scheme:                    rs:8:2"));
        assert!(report_text.contains("storage overhead:          1.2500x"));
        assert!(report_text.contains("drive durability (nines):"));
        assert!(report_text.contains(&format!("{MZEC_HEADER_LEN}-byte MZEC shard header")));

        let rep = calculate(CalcScheme::Replicate { n: 3, w: 2 }, &topo).expect("calculate rep:3:2");
        let cmp_text = format_ec_compare(&[rep, rs], &topo, true);
        assert!(cmp_text.contains("SCHEME"));
        assert!(cmp_text.contains("rep:3:2"));
        assert!(cmp_text.contains("rs:8:2"));
        assert!(cmp_text.contains(&format!("{MZEC_HEADER_LEN}-byte MZEC shard header")));
    }

    #[test]
    fn ec_search_returns_sorted_pareto_frontier() {
        let topo = TopologyParams {
            domains: 40,
            drive_size_tb: 16.0,
            rebuild_bw_mbps: 200.0,
            ..TopologyParams::default()
        };
        let min_nines = 9.0;
        let frontier = ec_search(&topo, min_nines).expect("ec_search should succeed");
        assert!(!frontier.is_empty(), "expected Pareto-optimal candidates");
        for w in frontier.windows(2) {
            assert!(w[0].effective_storage_overhead <= w[1].effective_storage_overhead);
            assert!(w[0].single_shard_repair_amp >= w[1].single_shard_repair_amp);
        }
        for r in &frontier {
            assert!(r.permanent_durability_nines >= min_nines);
            assert!(r.total_shards <= topo.domains);
        }
        let text = format_ec_search(&frontier, &topo, min_nines);
        assert!(text.contains("ec search:"));
        assert!(text.contains("SCHEME"));
    }
}
