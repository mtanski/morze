//! End-to-end OLTP benchmark library for `morzedb`.
//!
//! Supports both external clusters (`--dbnode <addr>`) and self-contained
//! `--embedded-lfs` mode (spawning real in-process `cnode`, `ExtentFs` `snode`s,
//! `lfsnode`, and multi-lane `DbnodeServer` on tmpfs).

pub mod embedded;
pub mod workload;

use std::net::SocketAddr;
use std::time::Duration;

use clap::ValueEnum;
use morzedb_client::DbClientConfig;
use serde::{Deserialize, Serialize};

pub use embedded::EmbeddedLfsCluster;
pub use workload::{build_client_config, compute_percentiles, run_workload};

/// Supported OLTP workload patterns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workload {
    PointRead,
    PointWrite,
    #[default]
    Mixed,
    Scan,
}

impl std::fmt::Display for Workload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Workload::PointRead => write!(f, "point_read"),
            Workload::PointWrite => write!(f, "point_write"),
            Workload::Mixed => write!(f, "mixed"),
            Workload::Scan => write!(f, "scan"),
        }
    }
}

/// Configuration for a `morzedb-bench` run.
#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub dbnode_addr: SocketAddr,
    pub tenant_id: String,
    pub auth_token: Option<String>,
    pub shard_id: u64,
    pub group_name: String,
    pub workload: Workload,
    pub rows: usize,
    pub ops: usize,
    pub threads: usize,
    pub read_ratio: f64,
    pub value_bytes: usize,
    pub request_timeout: Duration,
    pub skip_seed: bool,
    pub embedded_lfs: bool,
}

impl BenchConfig {
    /// Validate benchmark parameters before connecting or seeding.
    pub fn validate(&self) -> Result<(), String> {
        if self.tenant_id.is_empty() {
            return Err("tenant_id must not be empty".to_string());
        }
        if let Some(ref tok) = self.auth_token {
            if tok.is_empty() {
                return Err("auth_token must not be empty when set".to_string());
            }
        }
        if self.shard_id == 0 {
            return Err("shard_id must be > 0".to_string());
        }
        if self.group_name.is_empty() {
            return Err("group_name must not be empty".to_string());
        }
        if self.rows == 0 {
            return Err("rows must be > 0".to_string());
        }
        if self.ops == 0 {
            return Err("ops must be > 0".to_string());
        }
        if self.threads == 0 {
            return Err("threads must be > 0".to_string());
        }
        if !self.read_ratio.is_finite() || !(0.0..=1.0).contains(&self.read_ratio) {
            return Err(format!(
                "read_ratio {} must be finite and in [0.0, 1.0]",
                self.read_ratio
            ));
        }
        if self.value_bytes == 0 {
            return Err("value_bytes must be > 0".to_string());
        }
        let client_cfg: DbClientConfig = build_client_config(self);
        client_cfg.validate().map_err(|e| e.to_string())?;
        Ok(())
    }
}

/// Summary metrics emitted by `morzedb-bench`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchReport {
    pub mode: String,
    pub workload: String,
    pub tenant_id: String,
    pub threads: usize,
    pub rows_seeded: usize,
    pub ops: u64,
    pub elapsed_ms: f64,
    pub ops_per_sec: f64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub errors: u64,
    pub retries: u64,
}

impl BenchReport {
    /// Format a concise human-readable summary.
    pub fn format_human(&self) -> String {
        format!(
            "morzedb-bench mode={} workload={} tenant={} threads={} rows={} \
             ops={} elapsed_ms={:.2} ops_per_sec={:.1} p50_us={} p95_us={} p99_us={} \
             errors={} retries={}\n",
            self.mode,
            self.workload,
            self.tenant_id,
            self.threads,
            self.rows_seeded,
            self.ops,
            self.elapsed_ms,
            self.ops_per_sec,
            self.p50_us,
            self.p95_us,
            self.p99_us,
            self.errors,
            self.retries
        )
    }
}
