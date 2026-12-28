//! Configuration for a `morzedb` metadata node (`dbnode`).

use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use morze_lsm::LsmConfig;
use serde::Deserialize;

/// Maximum allowed length for `tenant_id`.
pub const MAX_TENANT_ID_LEN: usize = 128;

/// Default maximum size (256 MiB) for the Tier-2 local NVMe ephemeral read cache.
pub const DEFAULT_NVME_CACHE_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// Production default LSM configuration for `dbnode`.
pub fn default_lsm_config() -> LsmConfig {
    let mut cfg = LsmConfig::default();
    cfg.num_levels = 5;
    cfg.l0_compaction_trigger = 4;
    cfg.l0_backpressure_threshold = 16;
    cfg.level_size_base_bytes = 64 * 1024 * 1024;
    cfg.target_sst_bytes = 16 * 1024 * 1024;
    cfg.max_cached_bytes = 64 * 1024 * 1024;
    cfg.max_meta_cache_bytes = 16 * 1024 * 1024;
    cfg.tombstone_compaction_ratio = 0.25;
    cfg.clamped_waste_threshold = 0.50;
    cfg
}

/// Runtime configuration for [`crate::DbnodeServer`].
#[derive(Debug, Clone)]
pub struct DbnodeConfig {
    pub node_id: u64,
    pub tenant_id: String,
    pub pool_id: u32,
    pub cluster_uuid: u128,
    pub bind_addr: SocketAddr,
    pub cnode_peers: Vec<SocketAddr>,
    pub data_dir: PathBuf,
    pub lanes: usize,
    pub lease_ttl_ms: u64,
    pub ingress_channel_cap: usize,
    pub block_cache_bytes: usize,
    pub memtable_budget_bytes: usize,
    pub max_open_shards: Option<usize>,
    pub split_threshold_bytes: u64,
    pub tombstone_compaction_ratio: f64,
    pub clamped_waste_threshold: f64,
    pub metrics_bind: Option<SocketAddr>,
    pub metrics_per_lane: bool,
    pub log_level: String,
    pub log_file: Option<PathBuf>,
    pub slow_query_ms: u64,
    pub max_vm_steps: Option<u64>,
    pub nvme_cache_path: Option<PathBuf>,
    pub nvme_cache_max_bytes: u64,
    pub max_connections: usize,
    pub reply_timeout_ms: u64,
    pub dedupe_ring_cap: usize,
    pub manifest_gc_grace_ms: u64,
    /// Interval in milliseconds for the autonomous dead-lease failover watchdog.
    /// Production default is `1000`; `0` disables background polling (used by
    /// [`DbnodeConfig::for_test`]).
    pub failover_poll_ms: u64,
    pub lsm: LsmConfig,
}

impl Default for DbnodeConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            tenant_id: "default".to_string(),
            pool_id: 1,
            cluster_uuid: 0,
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9400),
            cnode_peers: Vec::new(),
            data_dir: PathBuf::from("./dbnode-data"),
            lanes: 1,
            lease_ttl_ms: 3_000,
            ingress_channel_cap: 1024,
            block_cache_bytes: 64 * 1024 * 1024,
            memtable_budget_bytes: 64 * 1024 * 1024,
            max_open_shards: None,
            split_threshold_bytes: 64 * 1024 * 1024,
            tombstone_compaction_ratio: 0.25,
            clamped_waste_threshold: 0.50,
            metrics_bind: None,
            metrics_per_lane: false,
            log_level: "info".to_string(),
            log_file: None,
            slow_query_ms: 250,
            max_vm_steps: Some(1_000_000),
            nvme_cache_path: None,
            nvme_cache_max_bytes: DEFAULT_NVME_CACHE_MAX_BYTES,
            max_connections: 256,
            reply_timeout_ms: 10_000,
            dedupe_ring_cap: 1024,
            manifest_gc_grace_ms: 5_000,
            failover_poll_ms: 1_000,
            lsm: default_lsm_config(),
        }
    }
}

#[cfg(test)]
impl DbnodeConfig {
    /// Deterministic configuration for unit tests (disables background failover polling).
    pub fn for_test() -> Self {
        Self {
            failover_poll_ms: 0,
            ..Self::default()
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct LsmConfigToml {
    num_levels: Option<usize>,
    block_size: Option<usize>,
    l0_compaction_trigger: Option<usize>,
    level_size_base_bytes: Option<u64>,
    level_size_multiplier: Option<u64>,
    target_sst_bytes: Option<u64>,
    max_cached_blocks: Option<usize>,
    max_cached_bytes: Option<usize>,
    max_meta_cache_bytes: Option<usize>,
    bits_per_key: Option<usize>,
    tombstone_compaction_ratio: Option<f64>,
    clamped_waste_threshold: Option<f64>,
    level_pool_ids: Option<Vec<u32>>,
    l0_backpressure_threshold: Option<usize>,
}

impl LsmConfigToml {
    fn into_lsm_config(self) -> LsmConfig {
        let mut cfg = default_lsm_config();
        if let Some(v) = self.num_levels {
            cfg.num_levels = v;
        }
        if let Some(v) = self.block_size {
            cfg.block_size = v;
        }
        if let Some(v) = self.l0_compaction_trigger {
            cfg.l0_compaction_trigger = v;
        }
        if let Some(v) = self.level_size_base_bytes {
            cfg.level_size_base_bytes = v;
        }
        if let Some(v) = self.level_size_multiplier {
            cfg.level_size_multiplier = v;
        }
        if let Some(v) = self.target_sst_bytes {
            cfg.target_sst_bytes = v;
        }
        if let Some(v) = self.max_cached_blocks {
            cfg.max_cached_blocks = v;
        }
        if let Some(v) = self.max_cached_bytes {
            cfg.max_cached_bytes = v;
        }
        if let Some(v) = self.max_meta_cache_bytes {
            cfg.max_meta_cache_bytes = v;
        }
        if let Some(v) = self.bits_per_key {
            cfg.bits_per_key = v;
        }
        if let Some(v) = self.tombstone_compaction_ratio {
            cfg.tombstone_compaction_ratio = v;
        }
        if let Some(v) = self.clamped_waste_threshold {
            cfg.clamped_waste_threshold = v;
        }
        if let Some(v) = self.level_pool_ids {
            cfg.level_pool_ids = v;
        }
        if let Some(v) = self.l0_backpressure_threshold {
            cfg.l0_backpressure_threshold = v;
        }
        cfg
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DbnodeConfigToml {
    node_id: Option<u64>,
    tenant_id: Option<String>,
    pool_id: Option<u32>,
    cluster_uuid: Option<String>,
    bind_addr: Option<String>,
    cnode_peers: Option<Vec<String>>,
    data_dir: Option<PathBuf>,
    lanes: Option<usize>,
    lease_ttl_ms: Option<u64>,
    ingress_channel_cap: Option<usize>,
    block_cache_bytes: Option<usize>,
    memtable_budget_bytes: Option<usize>,
    max_open_shards: Option<usize>,
    split_threshold_bytes: Option<u64>,
    tombstone_compaction_ratio: Option<f64>,
    clamped_waste_threshold: Option<f64>,
    metrics_bind: Option<String>,
    metrics_per_lane: Option<bool>,
    log_level: Option<String>,
    log_file: Option<PathBuf>,
    slow_query_ms: Option<u64>,
    max_vm_steps: Option<u64>,
    nvme_cache_path: Option<PathBuf>,
    nvme_cache_max_bytes: Option<u64>,
    max_connections: Option<usize>,
    reply_timeout_ms: Option<u64>,
    dedupe_ring_cap: Option<usize>,
    manifest_gc_grace_ms: Option<u64>,
    failover_poll_ms: Option<u64>,
    lsm: Option<LsmConfigToml>,
}

fn validate_ratio(name: &str, value: f64) -> Result<(), String> {
    if !value.is_finite() || value <= 0.0 || value >= 1.0 {
        return Err(format!(
            "invalid {name}={value}: must be finite and strictly in (0.0, 1.0)"
        ));
    }
    Ok(())
}

/// Validate a tenant identifier (non-empty ASCII alphanumeric, `-`, or `_`).
pub fn validate_tenant_id(tenant_id: &str) -> Result<(), String> {
    if tenant_id.is_empty() {
        return Err("tenant_id must not be empty".to_string());
    }
    if tenant_id.len() > MAX_TENANT_ID_LEN {
        return Err(format!(
            "tenant_id length {} exceeds max {MAX_TENANT_ID_LEN}",
            tenant_id.len()
        ));
    }
    if !tenant_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(format!(
            "invalid tenant_id '{tenant_id}': only ASCII alphanumeric, '-', and '_' are allowed"
        ));
    }
    Ok(())
}

impl DbnodeConfig {
    /// Load and strictly validate configuration from a TOML file.
    pub fn from_toml(path: &Path) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read config '{}': {e}", path.display()))?;
        let parsed: DbnodeConfigToml = toml::from_str(&raw)
            .map_err(|e| format!("failed to parse TOML config '{}': {e}", path.display()))?;

        let mut cfg = Self::default();
        if let Some(v) = parsed.node_id {
            cfg.node_id = v;
        }
        if let Some(v) = parsed.tenant_id {
            cfg.tenant_id = v;
        }
        if let Some(v) = parsed.pool_id {
            cfg.pool_id = v;
        }
        if let Some(v) = parsed.cluster_uuid {
            let trimmed = v.trim();
            cfg.cluster_uuid = if let Some(hex) = trimmed
                .strip_prefix("0x")
                .or_else(|| trimmed.strip_prefix("0X"))
            {
                u128::from_str_radix(hex, 16)
                    .map_err(|e| format!("invalid hex cluster_uuid '{v}': {e}"))?
            } else {
                trimmed
                    .parse::<u128>()
                    .map_err(|e| format!("invalid cluster_uuid '{v}': {e}"))?
            };
        }
        if let Some(v) = parsed.bind_addr {
            cfg.bind_addr = v
                .parse::<SocketAddr>()
                .map_err(|e| format!("invalid bind_addr '{v}': {e}"))?;
        }
        if let Some(peers) = parsed.cnode_peers {
            let mut out = Vec::with_capacity(peers.len());
            for p in peers {
                let addr = p
                    .parse::<SocketAddr>()
                    .map_err(|e| format!("invalid cnode_peers entry '{p}': {e}"))?;
                out.push(addr);
            }
            cfg.cnode_peers = out;
        }
        if let Some(v) = parsed.data_dir {
            cfg.data_dir = v;
        }
        if let Some(v) = parsed.lanes {
            cfg.lanes = v;
        }
        if let Some(v) = parsed.lease_ttl_ms {
            cfg.lease_ttl_ms = v;
        }
        if let Some(v) = parsed.ingress_channel_cap {
            cfg.ingress_channel_cap = v;
        }
        if let Some(v) = parsed.block_cache_bytes {
            cfg.block_cache_bytes = v;
        }
        if let Some(v) = parsed.memtable_budget_bytes {
            cfg.memtable_budget_bytes = v;
        }
        if let Some(v) = parsed.max_open_shards {
            cfg.max_open_shards = Some(v);
        }
        if let Some(v) = parsed.split_threshold_bytes {
            cfg.split_threshold_bytes = v;
        }
        if let Some(v) = parsed.tombstone_compaction_ratio {
            cfg.tombstone_compaction_ratio = v;
        }
        if let Some(v) = parsed.clamped_waste_threshold {
            cfg.clamped_waste_threshold = v;
        }
        if let Some(v) = parsed.metrics_bind {
            cfg.metrics_bind = Some(
                v.parse::<SocketAddr>()
                    .map_err(|e| format!("invalid metrics_bind '{v}': {e}"))?,
            );
        }
        if let Some(v) = parsed.metrics_per_lane {
            cfg.metrics_per_lane = v;
        }
        if let Some(v) = parsed.log_level {
            cfg.log_level = v;
        }
        if let Some(v) = parsed.log_file {
            cfg.log_file = Some(v);
        }
        if let Some(v) = parsed.slow_query_ms {
            cfg.slow_query_ms = v;
        }
        if let Some(v) = parsed.max_vm_steps {
            cfg.max_vm_steps = Some(v);
        }
        if let Some(v) = parsed.nvme_cache_path {
            cfg.nvme_cache_path = Some(v);
        }
        if let Some(v) = parsed.nvme_cache_max_bytes {
            cfg.nvme_cache_max_bytes = v;
        }
        if let Some(v) = parsed.max_connections {
            cfg.max_connections = v;
        }
        if let Some(v) = parsed.reply_timeout_ms {
            cfg.reply_timeout_ms = v;
        }
        if let Some(v) = parsed.dedupe_ring_cap {
            cfg.dedupe_ring_cap = v;
        }
        if let Some(v) = parsed.manifest_gc_grace_ms {
            cfg.manifest_gc_grace_ms = v;
        }
        if let Some(v) = parsed.failover_poll_ms {
            cfg.failover_poll_ms = v;
        }
        let lsm_has_tombstone = parsed
            .lsm
            .as_ref()
            .is_some_and(|l| l.tombstone_compaction_ratio.is_some());
        let lsm_has_waste = parsed
            .lsm
            .as_ref()
            .is_some_and(|l| l.clamped_waste_threshold.is_some());
        let lsm_has_cache = parsed
            .lsm
            .as_ref()
            .is_some_and(|l| l.max_cached_bytes.is_some());
        if let Some(lsm) = parsed.lsm {
            cfg.lsm = lsm.into_lsm_config();
        }
        if parsed.tombstone_compaction_ratio.is_some() && !lsm_has_tombstone {
            cfg.lsm.tombstone_compaction_ratio = cfg.tombstone_compaction_ratio;
        }
        if parsed.clamped_waste_threshold.is_some() && !lsm_has_waste {
            cfg.lsm.clamped_waste_threshold = cfg.clamped_waste_threshold;
        }
        if parsed.block_cache_bytes.is_some() && !lsm_has_cache {
            cfg.lsm.max_cached_bytes = cfg.block_cache_bytes;
        }

        cfg.validate()?;
        Ok(cfg)
    }

    /// Strictly validate all configuration fields without silently clamping.
    pub fn validate(&self) -> Result<(), String> {
        if self.node_id == 0 {
            return Err("node_id must be > 0".to_string());
        }
        validate_tenant_id(&self.tenant_id)?;
        if self.pool_id == 0 {
            return Err("pool_id must be > 0".to_string());
        }
        if !self.cnode_peers.is_empty() && self.cluster_uuid == 0 {
            return Err("cluster_uuid must be non-zero when cnode_peers is set".to_string());
        }
        let mut seen_peers = std::collections::BTreeSet::new();
        for peer in &self.cnode_peers {
            if !seen_peers.insert(*peer) {
                return Err(format!("duplicate cnode_peers entry: {peer}"));
            }
        }
        if self.bind_addr.port() != 0 && self.metrics_bind == Some(self.bind_addr) {
            return Err(format!(
                "metrics_bind ({}) must not equal bind_addr ({})",
                self.bind_addr, self.bind_addr
            ));
        }
        if self.lanes == 0 {
            return Err("lanes must be > 0".to_string());
        }
        if self.lanes > 253 {
            return Err(format!(
                "lanes={} exceeds maximum supported value 253 (lane tags 254..=255 are reserved for background chunk IDs)",
                self.lanes
            ));
        }
        if self.lease_ttl_ms < 100 {
            return Err(format!(
                "lease_ttl_ms={} is too small: must be >= 100",
                self.lease_ttl_ms
            ));
        }
        if self.ingress_channel_cap == 0 {
            return Err("ingress_channel_cap must be > 0".to_string());
        }
        if self.block_cache_bytes == 0 {
            return Err("block_cache_bytes must be > 0".to_string());
        }
        if self.memtable_budget_bytes == 0 {
            return Err("memtable_budget_bytes must be > 0".to_string());
        }
        if self.max_open_shards == Some(0) {
            return Err("max_open_shards must be > 0 when set".to_string());
        }
        if self.max_connections == 0 {
            return Err("max_connections must be > 0".to_string());
        }
        if self.reply_timeout_ms == 0 {
            return Err("reply_timeout_ms must be > 0".to_string());
        }
        if self.dedupe_ring_cap == 0 {
            return Err("dedupe_ring_cap must be > 0".to_string());
        }
        if self.max_vm_steps == Some(0) {
            return Err("max_vm_steps must be > 0 when set".to_string());
        }
        if self.nvme_cache_path.is_some() && self.nvme_cache_max_bytes == 0 {
            return Err(
                "nvme_cache_max_bytes must be > 0 when nvme_cache_path is set".to_string(),
            );
        }
        if self.manifest_gc_grace_ms == 0 {
            return Err("manifest_gc_grace_ms must be > 0".to_string());
        }
        validate_ratio("tombstone_compaction_ratio", self.tombstone_compaction_ratio)?;
        validate_ratio("clamped_waste_threshold", self.clamped_waste_threshold)?;

        match self.log_level.to_ascii_lowercase().as_str() {
            "off" | "trace" | "debug" | "info" | "warn" | "error" => {}
            other => {
                return Err(format!(
                    "invalid log_level '{other}': expected off, trace, debug, info, warn, or error"
                ));
            }
        }

        if self.lsm.num_levels == 0 {
            return Err("lsm.num_levels must be > 0".to_string());
        }
        if self.lsm.block_size == 0 {
            return Err("lsm.block_size must be > 0".to_string());
        }
        if self.lsm.l0_compaction_trigger == 0 {
            return Err("lsm.l0_compaction_trigger must be > 0".to_string());
        }
        if self.lsm.l0_backpressure_threshold < self.lsm.l0_compaction_trigger {
            return Err(format!(
                "lsm.l0_backpressure_threshold ({}) must be >= lsm.l0_compaction_trigger ({})",
                self.lsm.l0_backpressure_threshold, self.lsm.l0_compaction_trigger
            ));
        }
        if self.lsm.level_size_base_bytes == 0 {
            return Err("lsm.level_size_base_bytes must be > 0".to_string());
        }
        if self.lsm.level_size_multiplier == 0 {
            return Err("lsm.level_size_multiplier must be > 0".to_string());
        }
        if self.lsm.target_sst_bytes == 0 {
            return Err("lsm.target_sst_bytes must be > 0".to_string());
        }
        if self.lsm.max_cached_bytes == 0 {
            return Err("lsm.max_cached_bytes must be > 0".to_string());
        }
        if self.lsm.max_meta_cache_bytes == 0 {
            return Err("lsm.max_meta_cache_bytes must be > 0".to_string());
        }
        if self.lsm.bits_per_key == 0 {
            return Err("lsm.bits_per_key must be > 0".to_string());
        }
        if let Some(idx) = self.lsm.level_pool_ids.iter().position(|&id| id == 0) {
            return Err(format!("lsm.level_pool_ids[{idx}] must be > 0"));
        }
        validate_ratio(
            "lsm.tombstone_compaction_ratio",
            self.lsm.tombstone_compaction_ratio,
        )?;
        validate_ratio(
            "lsm.clamped_waste_threshold",
            self.lsm.clamped_waste_threshold,
        )?;

        Ok(())
    }

    /// Legacy compatibility helper; prefer [`Self::validate`] for strict startup checks.
    pub fn normalized(&self) -> Self {
        let mut cfg = self.clone();
        if cfg.lanes == 0 {
            cfg.lanes = 1;
        }
        if cfg.ingress_channel_cap == 0 {
            cfg.ingress_channel_cap = 1;
        }
        if cfg.lease_ttl_ms < 100 {
            cfg.lease_ttl_ms = 100;
        }
        cfg
    }
}
