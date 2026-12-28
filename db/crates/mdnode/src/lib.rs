//! Metadata node (`mdnode`) server for `morzedb`.

pub mod chunk_id;
pub mod cleanup;
pub mod cluster;
pub mod config;
pub mod lane;
pub mod meta;
pub mod nvme_cache;
pub mod outbox;
pub mod server;

pub use chunk_id::{temp_pins_chunk_id, TEMP_PINS_CHUNK_ID};
pub use cleanup::{
    flush_memtable_to_store, pick_split_key, run_compaction_cf, should_auto_split,
    trim_wal_before, CompactionReport, PendingManifestGc, WalTrimReport,
    DEFAULT_MANIFEST_GC_GRACE_MS,
};
pub use cluster::{
    is_cnode_cas_rejection, is_snode_not_found, lease_addr_key, lease_key, lease_prefix,
    root_meta_key, shard0_lease_key, ClusterMetaStore, HostLeaseManager, InMemoryClusterStore,
    LeaseStatus, RealClusterStore, DEFAULT_TENANT_ID, ROOT_META_KEY,
};
pub use config::{
    default_lsm_config, validate_tenant_id, MdnodeConfig, DEFAULT_NVME_CACHE_MAX_BYTES,
    MAX_TENANT_ID_LEN,
};
pub use lane::{
    BgJob, BgOffloadReq, BgOffloadResp, LaneAuth, LaneControl, LaneRequest, LaneState,
    LaneStepOutcome, BG_RING_CAP, SYS_META_CF_ID,
};
pub use meta::{
    DdlHistoryRecord, LogManifestPointer, ShardRecord, ShardZero, ShardZeroLogManifestStore,
    SharedSstRefRecord, TableGroupRecord,
};
pub use nvme_cache::{
    NvmeCacheMetricsSnapshot, NvmeCachingClusterStore, NvmeReadCache, NVME_CACHE_HEADER_LEN,
    NVME_CACHE_MAGIC, NVME_CACHE_VERSION,
};
pub use outbox::{
    DrainResult, OutboxBatchItem, OutboxDrainer, TempPinTable, MAX_TEMP_PIN_ENTRIES,
    MAX_TEMP_PIN_TTL_MS,
};
pub use server::MdnodeServer;
