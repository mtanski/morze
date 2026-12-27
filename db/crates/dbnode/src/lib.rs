//! LFS-backed shard storage, manifest CAS, WAL, `ShardZero` catalog,
//! lease managers, outbox/temp-pin, and non-blocking `LaneLfsBridge` for
//! `morzedb`.

pub mod backend;
pub mod backend_lfs;
pub mod backend_mem;
pub mod config;
pub mod lane_fs;
pub mod leases;
pub mod meta;
pub mod meta_codec;
pub mod outbox;
pub mod paths;
pub mod shard_storage;
pub mod shard_storage_codec;
pub mod shard_storage_wal;

pub use backend::{now_ms, CasOutcome, DbFsBackend, DbStorageError, LeaseFence, LeaseInfo};
pub use backend_lfs::LfsFsBackend;
pub use backend_mem::InMemoryFsBackend;
pub use config::{
    default_lsm_config, validate_tenant_id, DbnodeConfig, TenantAuthConfig,
    DEFAULT_FAILOVER_POLL_MS, DEFAULT_LEASE_TTL_MS, DEFAULT_MANIFEST_GC_GRACE_MS,
    DEFAULT_MAX_WAL_SEG_BYTES, DEFAULT_MAX_WAL_SEG_EXTENTS, MAX_TENANT_ID_LEN,
};
pub use lane_fs::{LaneAsyncSstIo, LaneLfsBridge, WalAppendCompletion};
pub use leases::{HostLeaseManager, LeaseStatus, Shard0LeaseManager};
pub use meta::{ShardZero, SyncRoutesPage};
pub use meta_codec::{
    DdlHistoryRecord, RootMetaPointer, ShardRecord, ShardZeroSnapshot, TableGroupRecord,
    ROOT_META_LEN, ROOT_META_MAGIC, SHARD0_SNAP_MAGIC, SHARD0_SNAP_VERSION,
};
pub use outbox::{
    DrainResult, OutboxBatchItem, OutboxDrainer, TempPinTable, MAX_TEMP_PIN_ENTRIES,
    MAX_TEMP_PIN_TTL_MS,
};
pub use paths::{
    host_lease_key, host_lease_prefix, root_meta_key, shard0_lease_key, shard0_snapshot_path,
    shard0_snapshots_dir, shard_dir, shard_manifest_path, shard_manifest_ptr_key,
    shard_manifests_dir, shard_sst_dir, shard_sst_path, shard_wal_dir, shard_wal_path,
    snapshot_shard_dir, snapshot_shard_manifest_path, snapshot_shard_sst_dir,
    snapshot_shard_sst_path, tenant_root, SstFileId, MAX_U48,
};
pub use shard_storage::{
    CompactionReport, FlushReport, LfsShardStorage, ShardSstStore, SplitReport,
};
pub use shard_storage_wal::{
    DeferredUnlinkQueue, WalReplayReport, WalSegmentInfo, WalTrimReport,
};
pub use shard_storage_codec::{
    ShardManifestFile, ShardManifestPtr, MAX_MANIFEST_PAYLOAD_BYTES, SHARD_MANIFEST_MAGIC,
    SHARD_MANIFEST_PTR_LEN, SHARD_MANIFEST_PTR_MAGIC, SHARD_MANIFEST_VERSION,
};
