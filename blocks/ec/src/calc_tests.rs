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

#[test]
fn tamo_barg_parse_validate_and_metrics() {
    let tb_mult = CalcScheme::parse("tb:165:145:14").unwrap();
    assert_eq!(
        tb_mult,
        CalcScheme::TamoBarg {
            n: 165,
            k: 145,
            r_loc: 14
        }
    );
    assert_eq!(tb_mult.to_string(), "tb:165:145:14");
    assert_eq!(tb_mult.data_shards(), 145);
    assert_eq!(tb_mult.total_shards(), 165);
    assert_eq!(tb_mult.min_fault_tolerance(), 10);
    assert_eq!(tb_mult.max_fault_tolerance(), 20);
    assert_eq!(tb_mult.local_group_data_shards(), Some(14));

    let tb_add = CalcScheme::parse("TB:144:128:15").unwrap();
    assert_eq!(
        tb_add,
        CalcScheme::TamoBarg {
            n: 144,
            k: 128,
            r_loc: 15
        }
    );
    assert_eq!(tb_add.min_fault_tolerance(), 8);
    assert_eq!(tb_add.max_fault_tolerance(), 16);
    assert_eq!(tb_add.local_group_data_shards(), Some(15));

    let tb_105 = CalcScheme::parse("tb:105:92:14").unwrap();
    assert_eq!(tb_105.min_fault_tolerance(), 7);
    assert_eq!(tb_105.max_fault_tolerance(), 13);

    // Invalid coset size: g = 10 neither divides 255 nor is a power of 2.
    assert!(CalcScheme::parse("tb:100:85:9").is_err());
    // Group size does not divide n.
    assert!(CalcScheme::parse("tb:100:85:14").is_err());
    // n <= k.
    assert!(CalcScheme::parse("tb:15:15:14").is_err());
    // Extra fields.
    assert!(CalcScheme::parse("tb:165:145:14:1").is_err());

    let topo = TopologyParams::default();
    for (spec, expected_t_min, expected_r) in [
        ("tb:165:145:14", 10, 14.0),
        ("tb:144:128:15", 8, 15.0),
        ("tb:105:92:14", 7, 14.0),
    ] {
        let report = calculate(CalcScheme::parse(spec).unwrap(), &topo).unwrap();
        assert_eq!(report.min_fault_tolerance, expected_t_min, "{spec}");
        assert!(
            report.storage_overhead < 1.15,
            "{spec} overhead {} >= 1.15",
            report.storage_overhead
        );
        approx_eq(report.single_shard_repair_amp, expected_r, 1e-9);
        approx_eq(report.degraded_point_read_amp, expected_r, 1e-9);
        assert!(report.expected_point_read_amp.is_finite());
        assert!(report.expected_stripe_read_amp.is_finite());
    }
}

#[test]
fn fault_kind_parse_and_transient_vs_permanent() {
    let l4 = FaultLayer::parse("host:48:0.01:2.0").unwrap();
    assert_eq!(l4.max_per_domain, None);
    assert_eq!(l4.kind, FaultKind::Permanent);

    let l5_kind = FaultLayer::parse("cooling:2:0.05:1.0:transient").unwrap();
    assert_eq!(l5_kind.max_per_domain, None);
    assert_eq!(l5_kind.kind, FaultKind::Transient);

    let l5_perm = FaultLayer::parse("rack:12:0.01:4.0:perm").unwrap();
    assert_eq!(l5_perm.max_per_domain, None);
    assert_eq!(l5_perm.kind, FaultKind::Permanent);

    let l5_max = FaultLayer::parse("power:4:0.002:2.0:2").unwrap();
    assert_eq!(l5_max.max_per_domain, Some(2));
    assert_eq!(l5_max.kind, FaultKind::Permanent);

    let l6_auto = FaultLayer::parse("cooling:2:0.05:1.0:auto:trans").unwrap();
    assert_eq!(l6_auto.max_per_domain, None);
    assert_eq!(l6_auto.kind, FaultKind::Transient);

    let l6_num = FaultLayer::parse("power:2:0.02:2.0:4:transient").unwrap();
    assert_eq!(l6_num.max_per_domain, Some(4));
    assert_eq!(l6_num.kind, FaultKind::Transient);

    assert!(FaultLayer::parse("cooling:2:0.05:1.0:unknown").is_err());
    assert!(FaultLayer::parse("cooling:2:0.05:1.0:0:trans").is_err());

    // Transient cooling trip reduces availability_nines without dragging down
    // permanent_durability_nines or emitting permanent data-loss warnings.
    let topo = TopologyParams {
        layers: vec![
            FaultLayer::parse("host:48:0.005:1.0:1:permanent").unwrap(),
            FaultLayer::parse("cooling:2:0.2:4.0:4:transient").unwrap(),
        ],
        ..TopologyParams::default()
    };
    let report = calculate(CalcScheme::parse("rs:5:2").unwrap(), &topo).unwrap();
    let host = report
        .layer_reports
        .iter()
        .find(|l| l.name == "host")
        .unwrap();
    let cooling = report
        .layer_reports
        .iter()
        .find(|l| l.name == "cooling")
        .unwrap();

    assert_eq!(host.kind, FaultKind::Permanent);
    assert_eq!(cooling.kind, FaultKind::Transient);
    assert_eq!(cooling.effective_tolerance, 0);
    assert!(!cooling.is_bottleneck);

    assert_ne!(report.bottleneck_layer, "cooling");
    assert_eq!(report.availability_bottleneck_layer, "cooling");
    assert!(
        report.availability_nines < report.permanent_durability_nines,
        "availability {} should be lower than permanent durability {}",
        report.availability_nines,
        report.permanent_durability_nines
    );
    assert!(
        report.warnings.iter().any(|w| w.contains(
            "single cooling outage causes transient read unavailability (no permanent data loss)"
        )),
        "expected transient warning, got {:?}",
        report.warnings
    );
    assert!(
        !report
            .warnings
            .iter()
            .any(|w| w.contains("single cooling outage causes data loss")),
        "did not expect permanent data-loss warning for transient layer, got {:?}",
        report.warnings
    );
}
