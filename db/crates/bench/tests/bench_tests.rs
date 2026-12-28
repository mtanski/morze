//! Integration tests for `morzedb-bench` verifying auth-token & tenant
//! propagation across both seeding and OLTP workloads, latency percentile math,
//! JSON output, and CLI exit code `2` on invalid flags.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use morzedb_bench::{compute_percentiles, run_workload, BenchConfig, Workload};
use morzedb_dbnode::{now_ms, DbFsBackend, DbnodeConfig, DbnodeServer, InMemoryFsBackend};

const TENANT: &str = "bench-auth-tenant";
const AUTH_TOKEN: &str = "bench-secret-token";

fn bench_bin_path() -> PathBuf {
    if let Ok(p) = std::env::var("MORZE_MORZEDB_BENCH_BIN") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .expect("crates")
        .parent()
        .expect("db")
        .parent()
        .expect("repo");
    let release = repo_root.join("target").join("release").join("morzedb-bench");
    if release.exists() {
        return release;
    }
    repo_root.join("target").join("debug").join("morzedb-bench")
}

fn start_auth_dbnode() -> DbnodeServer {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut cfg = DbnodeConfig::for_test();
    cfg.node_id = 1;
    cfg.tenant_id = TENANT.to_string();
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = 2;
    cfg.lease_ttl_ms = 10_000;
    cfg.auth_token = Some(AUTH_TOKEN.to_string());

    let srv = DbnodeServer::start_with_backend(
        cfg,
        backend.clone() as Arc<dyn DbFsBackend>,
        Some(AUTH_TOKEN.as_bytes().to_vec()),
    )
    .expect("start auth dbnode");

    let grp = srv
        .register_table_group("bench", "range", "", now_ms())
        .expect("register group");
    srv.create_shard(
        1,
        grp.group_id,
        Vec::new(),
        Vec::new(),
        1,
        srv.bind_addr().to_string(),
        0,
        1,
    )
    .expect("create shard 1");
    srv.save_shard0_durable().expect("save shard0");
    srv
}

#[test]
fn percentiles_basic() {
    assert_eq!(compute_percentiles(&mut []), (0, 0, 0));
    let mut samples: Vec<u64> = (1..=100).collect();
    let (p50, p95, p99) = compute_percentiles(&mut samples);
    assert!((49..=51).contains(&p50), "p50={p50}");
    assert!((94..=96).contains(&p95), "p95={p95}");
    assert!((98..=100).contains(&p99), "p99={p99}");
}

#[test]
fn bench_propagates_auth_token_and_tenant_on_seed_and_workload() {
    let mut srv = start_auth_dbnode();

    // Wrong token must fail closed during seeding.
    let bad_cfg = BenchConfig {
        dbnode_addr: srv.bind_addr(),
        tenant_id: TENANT.to_string(),
        auth_token: Some("wrong-token".to_string()),
        shard_id: 1,
        group_name: "bench".to_string(),
        workload: Workload::Mixed,
        rows: 5,
        ops: 10,
        threads: 1,
        read_ratio: 0.5,
        value_bytes: 32,
        request_timeout: Duration::from_secs(5),
        skip_seed: false,
        embedded_lfs: false,
    };
    assert!(
        run_workload(&bad_cfg).is_err(),
        "wrong auth_token must fail closed"
    );

    // Correct token + tenant succeeds with zero errors across mixed & scan workloads.
    for (workload, skip_seed) in [
        (Workload::Mixed, false),
        (Workload::PointRead, true),
        (Workload::PointWrite, true),
        (Workload::Scan, true),
    ] {
        let ok_cfg = BenchConfig {
            dbnode_addr: srv.bind_addr(),
            tenant_id: TENANT.to_string(),
            auth_token: Some(AUTH_TOKEN.to_string()),
            shard_id: 1,
            group_name: "bench".to_string(),
            workload,
            rows: 16,
            ops: 32,
            threads: 2,
            read_ratio: 0.7,
            value_bytes: 32,
            request_timeout: Duration::from_secs(10),
            skip_seed,
            embedded_lfs: false,
        };
        let rep = run_workload(&ok_cfg).expect("authenticated workload");
        assert_eq!(rep.errors, 0, "expected 0 errors for {workload:?}: {rep:?}");
        assert_eq!(rep.ops, 32);
        assert_eq!(rep.tenant_id, TENANT);
        assert!(rep.ops_per_sec > 0.0);
        assert!(rep.p99_us >= rep.p95_us && rep.p95_us >= rep.p50_us);

        let json = serde_json::to_string(&rep).expect("serialize report");
        assert!(json.contains("\"ops_per_sec\""));
        assert!(json.contains("\"p99_us\""));
        assert!(json.contains("\"retries\""));
    }

    // Exercise the real binary against the live auth-enabled server with --json.
    let bin = bench_bin_path();
    let out = Command::new(&bin)
        .args([
            "--dbnode",
            &srv.bind_addr().to_string(),
            "--tenant",
            TENANT,
            "--auth-token",
            AUTH_TOKEN,
            "--skip-seed",
            "--rows",
            "16",
            "--ops",
            "20",
            "--threads",
            "2",
            "--json",
        ])
        .output()
        .expect("spawn morzedb-bench");
    assert!(
        out.status.success(),
        "bench bin failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("parse bench JSON output");
    assert_eq!(parsed["errors"], 0);
    assert_eq!(parsed["ops"], 20);
    assert_eq!(parsed["tenant_id"], TENANT);

    srv.shutdown();
}

#[test]
fn bench_cli_usage_errors_exit_2() {
    let bin = bench_bin_path();
    let cases: &[&[&str]] = &[
        &[],
        &["--unknown-flag"],
        &["--embedded-lfs", "--auth-token="],
        &["--embedded-lfs", "--embedded-lanes=0"],
        &["--dbnode=127.0.0.1:9400", "--embedded-lfs"],
    ];
    for args in cases {
        let out = Command::new(&bin).args(*args).output().expect("spawn bench");
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit code 2 for {args:?}, got {:?} stderr={}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
