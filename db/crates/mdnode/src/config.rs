//! Configuration for a `morzedb` metadata node (`mdnode`).

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

/// Runtime configuration for [`crate::MdnodeServer`].
#[derive(Debug, Clone)]
pub struct MdnodeConfig {
    pub node_id: u64,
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
}

impl Default for MdnodeConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9400),
            cnode_peers: Vec::new(),
            data_dir: PathBuf::from("./mdnode-data"),
            lanes: 1,
            lease_ttl_ms: 3_000,
            ingress_channel_cap: 1024,
            block_cache_bytes: 64 * 1024 * 1024,
            memtable_budget_bytes: 64 * 1024 * 1024,
            max_open_shards: None,
            split_threshold_bytes: 64 * 1024 * 1024,
            tombstone_compaction_ratio: 0.25,
            clamped_waste_threshold: 0.50,
        }
    }
}

impl MdnodeConfig {
    /// Normalize derived constraints (at least 1 lane, non-zero channel cap/TTL).
    pub fn normalized(&self) -> Self {
        let mut cfg = self.clone();
        if cfg.lanes == 0 {
            cfg.lanes = 1;
        }
        if cfg.ingress_channel_cap == 0 {
            cfg.ingress_channel_cap = 1;
        }
        if cfg.lease_ttl_ms < 30 {
            cfg.lease_ttl_ms = 30;
        }
        cfg
    }
}
