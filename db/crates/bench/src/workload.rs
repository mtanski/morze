//! OLTP seeding and multi-threaded workload driver over `MorzeDbClient`.
//!
//! Preserves configured `auth_token` and `tenant_id` on BOTH the seeding client
//! and every worker client.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use morzedb_client::{DbClientConfig, MorzeDbClient, SqlValue};

use crate::{BenchConfig, BenchReport, Workload};

/// Construct a [`DbClientConfig`] carrying both `tenant_id` and `auth_token`
/// (and `transport_auth_token` when configured).
pub fn build_client_config(cfg: &BenchConfig) -> DbClientConfig {
    let mut client_cfg = DbClientConfig::new(vec![cfg.dbnode_addr])
        .with_tenant_id(cfg.tenant_id.clone())
        .with_request_timeout(cfg.request_timeout);
    if let Some(ref tok) = cfg.auth_token {
        let bytes = tok.as_bytes().to_vec();
        client_cfg = client_cfg
            .with_auth_token(bytes.clone())
            .with_transport_auth_token(bytes);
    }
    client_cfg
}

/// Compute `(p50_us, p95_us, p99_us)` from collected latency samples in microseconds.
pub fn compute_percentiles(samples_us: &mut [u64]) -> (u64, u64, u64) {
    if samples_us.is_empty() {
        return (0, 0, 0);
    }
    samples_us.sort_unstable();
    let pick = |pct: usize| -> u64 {
        let rank = (samples_us.len() * pct).div_ceil(100);
        let idx = rank.saturating_sub(1).min(samples_us.len() - 1);
        samples_us[idx]
    };
    (pick(50), pick(95), pick(99))
}

fn next_rand(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn seed_table(cfg: &BenchConfig) -> Result<usize, String> {
    let mut client =
        MorzeDbClient::connect(build_client_config(cfg)).map_err(|e| format!("seed connect: {e}"))?;
    client
        .refresh_routes()
        .map_err(|e| format!("seed refresh_routes: {e}"))?;
    client
        .ddl(
            &cfg.group_name,
            "CREATE TABLE IF NOT EXISTS bench_kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)",
        )
        .map_err(|e| format!("seed DDL: {e}"))?;

    let payload = "x".repeat(cfg.value_bytes);
    for id in 0..cfg.rows {
        client
            .exec(
                cfg.shard_id,
                "INSERT OR REPLACE INTO bench_kv (id, val) VALUES (?, ?)",
                vec![SqlValue::Int(id as i64), SqlValue::Text(payload.clone())],
            )
            .map_err(|e| format!("seed row {id}: {e}"))?;
    }
    Ok(cfg.rows)
}

/// Seed (unless `cfg.skip_seed`) and run the configured OLTP workload.
pub fn run_workload(cfg: &BenchConfig) -> Result<BenchReport, String> {
    cfg.validate()?;

    let rows_seeded = if cfg.skip_seed {
        0
    } else {
        seed_table(cfg)?
    };

    let worker_count = cfg.threads.min(cfg.ops.max(1));
    let base_ops = cfg.ops / worker_count;
    let rem_ops = cfg.ops % worker_count;
    let errors_total = Arc::new(AtomicU64::new(0));
    let retries_total = Arc::new(AtomicU64::new(0));
    let payload_template = Arc::new("y".repeat(cfg.value_bytes));

    let start = Instant::now();
    let mut handles = Vec::with_capacity(worker_count);
    let mut handle_ops = Vec::with_capacity(worker_count);

    for tid in 0..worker_count {
        let my_ops = base_ops + usize::from(tid < rem_ops);
        handle_ops.push(my_ops as u64);
        let cfg_clone = cfg.clone();
        let errs = Arc::clone(&errors_total);
        let retries_ctr = Arc::clone(&retries_total);
        let payload = Arc::clone(&payload_template);
        handles.push(thread::spawn(move || -> Vec<u64> {
            let mut client = match MorzeDbClient::connect(build_client_config(&cfg_clone)) {
                Ok(c) => c,
                Err(_) => {
                    errs.fetch_add(my_ops as u64, Ordering::Relaxed);
                    return Vec::new();
                }
            };
            if client.refresh_routes().is_err() {
                errs.fetch_add(my_ops as u64, Ordering::Relaxed);
                return Vec::new();
            }
            let mut rng = 0x9E37_79B9_7F4A_7C15_u64 ^ ((tid as u64).wrapping_add(1) << 17);
            let mut lats = Vec::with_capacity(my_ops);
            let rows_u64 = cfg_clone.rows.max(1) as u64;
            let read_cutoff = (cfg_clone.read_ratio * 10_000.0) as u64;

            for i in 0..my_ops {
                let key = (next_rand(&mut rng) % rows_u64) as i64;
                let op_start = Instant::now();
                let res = match cfg_clone.workload {
                    Workload::PointRead => client
                        .query(
                            cfg_clone.shard_id,
                            "SELECT id, val FROM bench_kv WHERE id = ?",
                            vec![SqlValue::Int(key)],
                            1,
                            &[],
                        )
                        .map(|_| ()),
                    Workload::PointWrite => client
                        .exec(
                            cfg_clone.shard_id,
                            "INSERT OR REPLACE INTO bench_kv (id, val) VALUES (?, ?)",
                            vec![
                                SqlValue::Int(key),
                                SqlValue::Text(format!("{payload}:{tid}:{i}")),
                            ],
                        )
                        .map(|_| ()),
                    Workload::Mixed => {
                        let pick = next_rand(&mut rng) % 10_000;
                        if pick < read_cutoff {
                            client
                                .query(
                                    cfg_clone.shard_id,
                                    "SELECT id, val FROM bench_kv WHERE id = ?",
                                    vec![SqlValue::Int(key)],
                                    1,
                                    &[],
                                )
                                .map(|_| ())
                        } else {
                            client
                                .exec(
                                    cfg_clone.shard_id,
                                    "INSERT OR REPLACE INTO bench_kv (id, val) VALUES (?, ?)",
                                    vec![
                                        SqlValue::Int(key),
                                        SqlValue::Text(format!("{payload}:{tid}:{i}")),
                                    ],
                                )
                                .map(|_| ())
                        }
                    }
                    Workload::Scan => client
                        .query(
                            cfg_clone.shard_id,
                            "SELECT id, val FROM bench_kv WHERE id >= ? ORDER BY id ASC",
                            vec![SqlValue::Int(key)],
                            16,
                            &[],
                        )
                        .map(|_| ()),
                };
                match res {
                    Ok(()) => {
                        lats.push(op_start.elapsed().as_micros() as u64);
                    }
                    Err(_) => {
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            retries_ctr.fetch_add(client.retry_count(), Ordering::Relaxed);
            lats
        }));
    }

    let mut all_lats = Vec::with_capacity(cfg.ops);
    for (h, assigned_ops) in handles.into_iter().zip(handle_ops) {
        match h.join() {
            Ok(mut lats) => all_lats.append(&mut lats),
            Err(_) => {
                errors_total.fetch_add(assigned_ops, Ordering::Relaxed);
            }
        }
    }

    let elapsed = start.elapsed();
    let elapsed_s = elapsed.as_secs_f64().max(1e-9);
    let ops_ok = all_lats.len() as u64;
    let (p50_us, p95_us, p99_us) = compute_percentiles(&mut all_lats);

    Ok(BenchReport {
        mode: if cfg.embedded_lfs {
            "embedded_lfs".to_string()
        } else {
            "external".to_string()
        },
        workload: cfg.workload.to_string(),
        tenant_id: cfg.tenant_id.clone(),
        threads: worker_count,
        rows_seeded,
        ops: ops_ok,
        elapsed_ms: elapsed.as_secs_f64() * 1000.0,
        ops_per_sec: (ops_ok as f64) / elapsed_s,
        p50_us,
        p95_us,
        p99_us,
        errors: errors_total.load(Ordering::Relaxed),
        retries: retries_total.load(Ordering::Relaxed),
    })
}
