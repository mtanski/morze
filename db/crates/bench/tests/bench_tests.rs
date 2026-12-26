//! Smoke tests for `morzedb-bench` workloads and latency percentile helpers.

use std::sync::atomic::{AtomicU64, Ordering};

use morzedb_bench::{compute_percentiles_us, percentile_us, run_bench, BenchConfig, Workload};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_dir(label: &str) -> std::path::PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "morzedb-bench-test-{}-{}-{seq}",
        std::process::id(),
        label
    ))
}

fn assert_valid_report(report: &morzedb_bench::BenchReport, expected: Workload) {
    assert_eq!(report.workload, expected);
    assert!(report.ops_completed > 0, "expected ops_completed > 0");
    assert_eq!(report.failed, 0, "expected zero failed ops");
    assert!(report.elapsed_ms > 0.0, "expected elapsed_ms > 0");
    assert!(report.ops_per_sec > 0.0, "expected ops_per_sec > 0");
    assert!(
        report.p50_us <= report.p95_us && report.p95_us <= report.p99_us,
        "invalid latency ordering: p50={} p95={} p99={}",
        report.p50_us,
        report.p95_us,
        report.p99_us
    );
}

#[test]
fn percentile_helper_handles_empty_single_and_sorted() {
    let mut empty: Vec<u64> = Vec::new();
    assert_eq!(compute_percentiles_us(&mut empty), (0, 0, 0));
    assert_eq!(percentile_us(&[], 99.0), 0);

    let mut single = vec![42];
    assert_eq!(compute_percentiles_us(&mut single), (42, 42, 42));

    let mut samples: Vec<u64> = (1..=100).rev().collect();
    assert_eq!(compute_percentiles_us(&mut samples), (50, 95, 99));
}

#[test]
fn smoke_oltp_kv() {
    let report = run_bench(BenchConfig {
        workload: Workload::OltpKv,
        ops: 24,
        keys: 8,
        prefixes: 4,
        anchor_addr: None,
        data_dir: temp_dir("oltp-kv"),
        json: false,
    })
    .expect("run oltp-kv bench");
    assert_valid_report(&report, Workload::OltpKv);
}

#[test]
fn smoke_range_scan() {
    let report = run_bench(BenchConfig {
        workload: Workload::RangeScan,
        ops: 16,
        keys: 32,
        prefixes: 4,
        anchor_addr: None,
        data_dir: temp_dir("range-scan"),
        json: false,
    })
    .expect("run range-scan bench");
    assert_valid_report(&report, Workload::RangeScan);
}

#[test]
fn smoke_skip_scan() {
    let report = run_bench(BenchConfig {
        workload: Workload::SkipScan,
        ops: 16,
        keys: 40,
        prefixes: 8,
        anchor_addr: None,
        data_dir: temp_dir("skip-scan"),
        json: false,
    })
    .expect("run skip-scan bench");
    assert_valid_report(&report, Workload::SkipScan);
}

#[test]
fn smoke_split_under_load() {
    let report = run_bench(BenchConfig {
        workload: Workload::SplitUnderLoad,
        ops: 24,
        keys: 12,
        prefixes: 4,
        anchor_addr: None,
        data_dir: temp_dir("split-under-load"),
        json: false,
    })
    .expect("run split-under-load bench");
    assert_valid_report(&report, Workload::SplitUnderLoad);
}
