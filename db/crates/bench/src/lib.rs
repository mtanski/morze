//! Benchmark runner and workload library for `morzedb`.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::{Duration, Instant};

use morzedb_client::{params, ClientConfig, MorzeDb, MorzeDbError, RpcTransport, TcpTransport};
use morzedb_dbnode::{DbnodeConfig, DbnodeServer};
use morzedb_proto::{OutboxEntry, RpcRequest, RpcResponse};
use morzedb_sql::parse_statement;
use serde::{Deserialize, Serialize};

const DEFAULT_GROUP: &str = "bench";
const DEFAULT_GROUP_ID: u64 = 1;
const DEFAULT_VALUE_LEN: usize = 64;
const SEED_CHUNK_SIZE: usize = 256;

/// Supported generic benchmark workloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Workload {
    OltpKv,
    RangeScan,
    SkipScan,
    SplitUnderLoad,
}

impl Workload {
    pub fn as_str(self) -> &'static str {
        match self {
            Workload::OltpKv => "oltp-kv",
            Workload::RangeScan => "range-scan",
            Workload::SkipScan => "skip-scan",
            Workload::SplitUnderLoad => "split-under-load",
        }
    }
}

impl fmt::Display for Workload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Workload {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "oltp-kv" => Ok(Workload::OltpKv),
            "range-scan" => Ok(Workload::RangeScan),
            "skip-scan" => Ok(Workload::SkipScan),
            "split-under-load" => Ok(Workload::SplitUnderLoad),
            other => Err(format!(
                "unknown workload '{other}'; expected one of: oltp-kv, range-scan, skip-scan, split-under-load"
            )),
        }
    }
}

/// Configuration for a single benchmark run.
#[derive(Clone)]
pub struct BenchConfig {
    pub workload: Workload,
    pub ops: usize,
    pub keys: usize,
    pub prefixes: usize,
    pub anchor_addr: Option<String>,
    pub data_dir: PathBuf,
    pub cleanup_data_dir: bool,
    pub auth_token: Option<Vec<u8>>,
    pub json: bool,
}

impl fmt::Debug for BenchConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BenchConfig")
            .field("workload", &self.workload)
            .field("ops", &self.ops)
            .field("keys", &self.keys)
            .field("prefixes", &self.prefixes)
            .field("anchor_addr", &self.anchor_addr)
            .field("data_dir", &self.data_dir)
            .field("cleanup_data_dir", &self.cleanup_data_dir)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("json", &self.json)
            .finish()
    }
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            workload: Workload::OltpKv,
            ops: 500,
            keys: 100,
            prefixes: 16,
            anchor_addr: None,
            data_dir: default_tmpfs_dir(),
            cleanup_data_dir: true,
            auth_token: None,
            json: false,
        }
    }
}

/// Aggregated metrics reported by [`run_bench`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub workload: Workload,
    pub ops_completed: u64,
    pub elapsed_ms: f64,
    pub ops_per_sec: f64,
    pub mb_per_sec: f64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub failed: u64,
    pub stale_epoch_retries: u64,
    pub overloaded: u64,
}

impl BenchReport {
    /// Formats a concise single-line human-readable summary.
    pub fn format_human(&self) -> String {
        format!(
            "workload={} ops_completed={} elapsed_ms={:.2} ops_per_sec={:.1} mb_per_sec={:.3} \
             p50_us={} p95_us={} p99_us={} failed={} stale_epoch_retries={} overloaded={}",
            self.workload,
            self.ops_completed,
            self.elapsed_ms,
            self.ops_per_sec,
            self.mb_per_sec,
            self.p50_us,
            self.p95_us,
            self.p99_us,
            self.failed,
            self.stale_epoch_retries,
            self.overloaded
        )
    }
}

/// Returns a sorted-slice percentile using nearest-rank interpolation.
/// Returns `0` for an empty slice.
pub fn percentile_us(sorted_us: &[u64], pct: f64) -> u64 {
    if sorted_us.is_empty() {
        return 0;
    }
    let clamped = pct.clamp(0.0, 100.0);
    let rank = ((clamped / 100.0) * sorted_us.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted_us.len() - 1);
    sorted_us[idx]
}

/// Sorts `latencies_us` in place and returns `(p50_us, p95_us, p99_us)`.
pub fn compute_percentiles_us(latencies_us: &mut [u64]) -> (u64, u64, u64) {
    if latencies_us.is_empty() {
        return (0, 0, 0);
    }
    latencies_us.sort_unstable();
    (
        percentile_us(latencies_us, 50.0),
        percentile_us(latencies_us, 95.0),
        percentile_us(latencies_us, 99.0),
    )
}

/// Returns a unique directory under the platform temp dir (`tmpfs` on Linux CI/WSL).
pub fn default_tmpfs_dir() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir().join(format!("morzedb-bench-{}-{nanos}", std::process::id()))
}

/// Executes the configured benchmark workload against either an external anchor
/// address or a local in-process [`DbnodeServer`] backed by `config.data_dir`.
pub fn run_bench(config: BenchConfig) -> Result<BenchReport, String> {
    if config.ops == 0 {
        return Err("ops must be > 0".to_string());
    }
    if config.keys == 0 {
        return Err("keys must be > 0".to_string());
    }
    if config.prefixes == 0 {
        return Err("prefixes must be > 0".to_string());
    }
    let keys = config.keys;
    let prefixes = config.prefixes;

    let (server, anchor_addr, cleanup_dir) = match &config.anchor_addr {
        Some(addr) => (None, addr.clone(), None),
        None => {
            let dir = config.data_dir.clone();
            let auto_cleanup = config.cleanup_data_dir;
            if auto_cleanup {
                let _ = std::fs::remove_dir_all(&dir);
            }
            std::fs::create_dir_all(&dir)
                .map_err(|e| format!("failed to create data_dir {}: {e}", dir.display()))?;
            let server_cfg = DbnodeConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0"
                    .parse()
                    .map_err(|e| format!("invalid bind addr: {e}"))?,
                cnode_peers: Vec::new(),
                data_dir: dir.clone(),
                lanes: 2,
                lease_ttl_ms: 5_000,
                ingress_channel_cap: 1024,
                block_cache_bytes: 16 * 1024 * 1024,
                memtable_budget_bytes: 16 * 1024 * 1024,
                max_open_shards: None,
                split_threshold_bytes: 64 * 1024 * 1024,
                tombstone_compaction_ratio: 0.25,
                clamped_waste_threshold: 0.50,
                ..DbnodeConfig::default()
            };
            let (srv, _store) = DbnodeServer::start_in_memory(server_cfg)?;
            let addr = srv.local_addr().to_string();
            let cleanup = if auto_cleanup { Some(dir) } else { None };
            (Some(srv), addr, cleanup)
        }
    };

    let result = run_against_anchor(
        config.workload,
        config.ops,
        keys,
        prefixes,
        &anchor_addr,
        config.auth_token,
    );

    if let Some(mut srv) = server {
        srv.shutdown();
    }
    if let Some(dir) = cleanup_dir {
        let _ = std::fs::remove_dir_all(&dir);
    }

    result
}

fn run_against_anchor(
    workload: Workload,
    ops: usize,
    keys: usize,
    prefixes: usize,
    anchor_addr: &str,
    auth_token: Option<Vec<u8>>,
) -> Result<BenchReport, String> {
    let db = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![anchor_addr.to_string()],
        request_timeout: Duration::from_secs(10),
        max_retries: 8,
        initial_backoff: Duration::from_millis(2),
        max_backoff: Duration::from_millis(50),
        auth_token: auth_token.clone(),
    })
    .map_err(|e| format!("failed to connect to {anchor_addr}: {e}"))?;
    db.register_group(DEFAULT_GROUP, DEFAULT_GROUP_ID);

    match workload {
        Workload::OltpKv => run_oltp_kv(&db, ops, keys),
        Workload::RangeScan => run_range_scan(&db, anchor_addr, auth_token, ops, keys, prefixes),
        Workload::SkipScan => run_skip_scan(&db, anchor_addr, auth_token, ops, keys, prefixes),
        Workload::SplitUnderLoad => run_split_under_load(&db, ops, keys),
    }
}

fn ensure_kv_table(db: &MorzeDb) -> Result<(), String> {
    let ddl = "CREATE TABLE kv_items (id INTEGER PRIMARY KEY, k TEXT, v TEXT)";
    // Validate DDL syntax via morzedb-sql parser before sending to the server.
    parse_statement(ddl).map_err(|e| format!("invalid benchmark DDL: {e}"))?;
    db.exec_ddl(ddl)
        .map_err(|e| format!("failed to create kv_items table: {e}"))?;
    Ok(())
}

fn make_value_string(seq: usize, len: usize) -> String {
    let mut s = format!("v{seq:08}-");
    while s.len() < len {
        s.push('x');
    }
    s.truncate(len);
    s
}

fn run_oltp_kv(db: &MorzeDb, ops: usize, keys: usize) -> Result<BenchReport, String> {
    ensure_kv_table(db)?;

    let mut latencies_us = Vec::with_capacity(ops);
    let mut ops_completed: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut failed: u64 = 0;
    let mut stale_epoch_retries: u64 = 0;
    let mut overloaded: u64 = 0;

    // Seed initial keyspace so reads hit real rows immediately.
    let seed_count = keys.min(ops.max(1));
    for i in 0..seed_count {
        let key = format!("k{i:06}");
        let val = make_value_string(i, DEFAULT_VALUE_LEN);
        db.partition(DEFAULT_GROUP, key.as_bytes())
            .exec(
                "INSERT OR REPLACE INTO kv_items (id, k, v) VALUES (?, ?, ?)",
                params![i as i64, key, val],
            )
            .map_err(|e| format!("seed insert failed at i={i}: {e}"))?;
    }

    let start = Instant::now();
    for i in 0..ops {
        let id = (i % keys) as i64;
        let key = format!("k{id:06}");
        let op_start = Instant::now();
        let res: Result<u64, MorzeDbError> = if i % 2 == 0 {
            let val = make_value_string(i, DEFAULT_VALUE_LEN);
            let bytes = (key.len() + val.len() + 8) as u64;
            db.partition(DEFAULT_GROUP, key.as_bytes())
                .exec(
                    "INSERT OR REPLACE INTO kv_items (id, k, v) VALUES (?, ?, ?)",
                    params![id, key, val],
                )
                .map(|_| bytes)
        } else {
            db.partition(DEFAULT_GROUP, key.as_bytes())
                .query(
                    "SELECT k, v FROM kv_items WHERE id = ?",
                    params![id],
                )
                .map(|rows| {
                    rows.iter()
                        .map(|r| {
                            let k = r.get::<String>(0).unwrap_or_default();
                            let v = r.get::<String>(1).unwrap_or_default();
                            (k.len() + v.len()) as u64
                        })
                        .sum()
                })
        };
        let elapsed_us = op_start.elapsed().as_micros() as u64;
        match res {
            Ok(bytes) => {
                latencies_us.push(elapsed_us);
                ops_completed += 1;
                total_bytes += bytes;
            }
            Err(err) => {
                classify_error(&err, &mut failed, &mut stale_epoch_retries, &mut overloaded);
            }
        }
    }
    let total_elapsed = start.elapsed();
    Ok(finalize_report(
        Workload::OltpKv,
        ops_completed,
        total_elapsed,
        total_bytes,
        &mut latencies_us,
        failed,
        stale_epoch_retries,
        overloaded,
    ))
}

fn seed_kv_entries(
    anchor_addr: &str,
    auth_token: Option<Vec<u8>>,
    keys: usize,
    prefixes: usize,
) -> Result<(), String> {
    let transport = TcpTransport::new().with_auth_token(auth_token);
    let timeout = Duration::from_secs(10);
    let mut seq: u64 = 1;
    let mut batch = Vec::with_capacity(SEED_CHUNK_SIZE);

    for i in 0..keys {
        let p = i % prefixes;
        let raw_key = format!("p{p:05}/k{i:06}").into_bytes();
        batch.push(OutboxEntry {
            outbox_seq: seq,
            op_kind: "put".to_string(),
            target_hash: raw_key,
            delta: (i + 1) as i64,
        });
        seq += 1;
        if batch.len() >= SEED_CHUNK_SIZE {
            flush_seed_batch(&transport, anchor_addr, std::mem::take(&mut batch), timeout)?;
        }
    }
    if !batch.is_empty() {
        flush_seed_batch(&transport, anchor_addr, batch, timeout)?;
    }
    Ok(())
}

fn flush_seed_batch(
    transport: &TcpTransport,
    anchor_addr: &str,
    entries: Vec<OutboxEntry>,
    timeout: Duration,
) -> Result<(), String> {
    let req = RpcRequest::OutboxApply {
        target_shard_id: 1,
        source_shard_id: 999,
        entries,
    };
    match transport
        .call(anchor_addr, &req, timeout)
        .map_err(|e| format!("OutboxApply seed RPC failed: {e}"))?
    {
        RpcResponse::OutboxApply { .. } => Ok(()),
        RpcResponse::Error(payload) => {
            Err(format!("OutboxApply seed error: {:?}", payload))
        }
        other => Err(format!("unexpected response to OutboxApply: {other:?}")),
    }
}

fn run_range_scan(
    db: &MorzeDb,
    anchor_addr: &str,
    auth_token: Option<Vec<u8>>,
    ops: usize,
    keys: usize,
    prefixes: usize,
) -> Result<BenchReport, String> {
    seed_kv_entries(anchor_addr, auth_token, keys, prefixes)?;

    let mut latencies_us = Vec::with_capacity(ops);
    let mut ops_completed: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut failed: u64 = 0;
    let mut stale_epoch_retries: u64 = 0;
    let mut overloaded: u64 = 0;
    let scan_window = 16.min(keys).max(1) as u32;

    let start = Instant::now();
    for i in 0..ops {
        let p = i % prefixes;
        let low = format!("p{p:05}/");
        let high = format!("p{:05}/", p + 1);
        let op_start = Instant::now();
        let mut bytes: u64 = 0;
        let mut scan_err: Option<MorzeDbError> = None;
        for item in db
            .scan_range(DEFAULT_GROUP, 0, low.as_bytes(), high.as_bytes(), scan_window)
            .take(scan_window as usize)
        {
            match item {
                Ok(pair) => {
                    bytes += (pair.key.len() + pair.val.len()) as u64;
                }
                Err(err) => {
                    scan_err = Some(err);
                    break;
                }
            }
        }
        let elapsed_us = op_start.elapsed().as_micros() as u64;
        match scan_err {
            None => {
                latencies_us.push(elapsed_us);
                ops_completed += 1;
                total_bytes += bytes;
            }
            Some(err) => {
                classify_error(&err, &mut failed, &mut stale_epoch_retries, &mut overloaded);
            }
        }
    }
    let total_elapsed = start.elapsed();
    Ok(finalize_report(
        Workload::RangeScan,
        ops_completed,
        total_elapsed,
        total_bytes,
        &mut latencies_us,
        failed,
        stale_epoch_retries,
        overloaded,
    ))
}

fn run_skip_scan(
    db: &MorzeDb,
    anchor_addr: &str,
    auth_token: Option<Vec<u8>>,
    ops: usize,
    keys: usize,
    prefixes: usize,
) -> Result<BenchReport, String> {
    seed_kv_entries(anchor_addr, auth_token, keys, prefixes)?;

    let mut latencies_us = Vec::with_capacity(ops);
    let mut ops_completed: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut failed: u64 = 0;
    let mut stale_epoch_retries: u64 = 0;
    let mut overloaded: u64 = 0;
    let prefix_len: u32 = 6; // "p00000"
    let limit = prefixes.min(64) as u32;

    let start = Instant::now();
    for i in 0..ops {
        let start_p = i % prefixes;
        let start_key = format!("p{start_p:05}/");
        let op_start = Instant::now();
        let mut bytes: u64 = 0;
        let mut scan_err: Option<MorzeDbError> = None;
        for item in db.skip_scan_prefixes(DEFAULT_GROUP, 0, prefix_len, start_key.as_bytes(), limit) {
            match item {
                Ok(prefix) => {
                    bytes += prefix.len() as u64;
                }
                Err(err) => {
                    scan_err = Some(err);
                    break;
                }
            }
        }
        let elapsed_us = op_start.elapsed().as_micros() as u64;
        match scan_err {
            None => {
                latencies_us.push(elapsed_us);
                ops_completed += 1;
                total_bytes += bytes;
            }
            Some(err) => {
                classify_error(&err, &mut failed, &mut stale_epoch_retries, &mut overloaded);
            }
        }
    }
    let total_elapsed = start.elapsed();
    Ok(finalize_report(
        Workload::SkipScan,
        ops_completed,
        total_elapsed,
        total_bytes,
        &mut latencies_us,
        failed,
        stale_epoch_retries,
        overloaded,
    ))
}

fn run_split_under_load(db: &MorzeDb, ops: usize, keys: usize) -> Result<BenchReport, String> {
    ensure_kv_table(db)?;

    // Seed initial rows across left/right halves of keyspace.
    let seed_pairs = (keys / 2).max(2).min(64);
    for i in 0..seed_pairs {
        let left_key = format!("a{i:05}");
        let right_key = format!("z{i:05}");
        let val = make_value_string(i, DEFAULT_VALUE_LEN);
        db.partition(DEFAULT_GROUP, left_key.as_bytes())
            .exec(
                "INSERT OR REPLACE INTO kv_items (id, k, v) VALUES (?, ?, ?)",
                params![i as i64, left_key, val.clone()],
            )
            .map_err(|e| format!("seed left insert failed: {e}"))?;
        db.partition(DEFAULT_GROUP, right_key.as_bytes())
            .exec(
                "INSERT OR REPLACE INTO kv_items (id, k, v) VALUES (?, ?, ?)",
                params![(seed_pairs + i) as i64, right_key, val],
            )
            .map_err(|e| format!("seed right insert failed: {e}"))?;
    }

    let split_at_op = (ops / 2).max(1);
    let mut latencies_us = Vec::with_capacity(ops);
    let mut ops_completed: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut failed: u64 = 0;
    let mut stale_epoch_retries: u64 = 0;
    let mut overloaded: u64 = 0;

    let (total_elapsed, split_result) = std::thread::scope(|scope| {
        let mut split_handle: Option<std::thread::ScopedJoinHandle<'_, Result<(), String>>> = None;
        let start = Instant::now();
        for i in 0..ops {
            if split_handle.is_none() && i == split_at_op {
                split_handle = Some(scope.spawn(|| -> Result<(), String> {
                    let route = db
                        .explain_route(DEFAULT_GROUP, b"m")
                        .map_err(|e| format!("split-under-load explain_route failed: {e}"))?;
                    db.split_shard(route.shard_id, b"m").map_err(|e| {
                        format!(
                            "split-under-load split_shard({}) failed: {e}",
                            route.shard_id
                        )
                    })?;
                    Ok(())
                }));
            }

            let side = if i % 2 == 0 { 'a' } else { 'z' };
            let id = (i % keys) as i64;
            let key = format!("{side}{id:05}");
            let val = make_value_string(i, DEFAULT_VALUE_LEN);
            let bytes = (key.len() + val.len() + 8) as u64;
            let op_start = Instant::now();
            let res = if i % 3 == 0 {
                db.partition(DEFAULT_GROUP, key.as_bytes())
                    .query("SELECT k, v FROM kv_items WHERE id = ?", params![id])
                    .map(|rows| {
                        rows.iter()
                            .map(|r| {
                                let k = r.get::<String>(0).unwrap_or_default();
                                let v = r.get::<String>(1).unwrap_or_default();
                                (k.len() + v.len()) as u64
                            })
                            .sum()
                    })
            } else {
                db.partition(DEFAULT_GROUP, key.as_bytes())
                    .exec(
                        "INSERT OR REPLACE INTO kv_items (id, k, v) VALUES (?, ?, ?)",
                        params![id, key, val],
                    )
                    .map(|_| bytes)
            };
            let elapsed_us = op_start.elapsed().as_micros() as u64;
            match res {
                Ok(b) => {
                    latencies_us.push(elapsed_us);
                    ops_completed += 1;
                    total_bytes += b;
                }
                Err(err) => {
                    classify_error(&err, &mut failed, &mut stale_epoch_retries, &mut overloaded);
                }
            }
        }
        let split_res = match split_handle {
            Some(handle) => match handle.join() {
                Ok(res) => res,
                Err(_) => Err("split-under-load background split thread panicked".to_string()),
            },
            None => Ok(()),
        };
        let total_elapsed = start.elapsed();
        (total_elapsed, split_res)
    });
    split_result?;
    Ok(finalize_report(
        Workload::SplitUnderLoad,
        ops_completed,
        total_elapsed,
        total_bytes,
        &mut latencies_us,
        failed,
        stale_epoch_retries,
        overloaded,
    ))
}

fn classify_error(
    err: &MorzeDbError,
    failed: &mut u64,
    stale_epoch_retries: &mut u64,
    overloaded: &mut u64,
) {
    match err {
        MorzeDbError::StaleEpoch { .. }
        | MorzeDbError::NotOwner { .. }
        | MorzeDbError::ShardSplitting(_) => {
            *stale_epoch_retries += 1;
            *failed += 1;
        }
        MorzeDbError::Overloaded(_) => {
            *overloaded += 1;
            *failed += 1;
        }
        _ => {
            *failed += 1;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn finalize_report(
    workload: Workload,
    ops_completed: u64,
    elapsed: Duration,
    total_bytes: u64,
    latencies_us: &mut [u64],
    failed: u64,
    stale_epoch_retries: u64,
    overloaded: u64,
) -> BenchReport {
    let elapsed_secs = elapsed.as_secs_f64().max(1e-9);
    let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
    let ops_per_sec = ops_completed as f64 / elapsed_secs;
    let mb_per_sec = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed_secs;
    let (p50_us, p95_us, p99_us) = compute_percentiles_us(latencies_us);

    BenchReport {
        workload,
        ops_completed,
        elapsed_ms,
        ops_per_sec,
        mb_per_sec,
        p50_us,
        p95_us,
        p99_us,
        failed,
        stale_epoch_retries,
        overloaded,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bench_config_debug_redacts_auth_token() {
        let cfg = BenchConfig {
            auth_token: Some(b"super-secret-token".to_vec()),
            ..BenchConfig::default()
        };
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("<redacted>"));
        assert!(!dbg.contains("super-secret-token"));
    }
}
