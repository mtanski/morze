//! Deterministic LFS path layout, `cnode` KV/lease keys, and packed
//! [`SstFileId`] identifiers for `morzedb`.

use crate::backend::DbStorageError;

/// Maximum inclusive value for 48-bit fields packed into [`SstFileId`].
pub const MAX_U48: u64 = (1u64 << 48) - 1;

/// Packed 128-bit SSTable file identifier encoding `(pool_id, origin_shard_id, sst_seq)`.
///
/// Bit layout:
/// - bits `96..128`: `pool_id: u32`
/// - bits `48..96`: `origin_shard_id: u48`
/// - bits `0..48`: `sst_seq: u48`
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SstFileId {
    pub pool_id: u32,
    pub origin_shard_id: u64,
    pub sst_seq: u64,
}

impl SstFileId {
    /// Construct a validated [`SstFileId`], rejecting shard IDs or sequences `>= 2^48`.
    pub fn new(
        pool_id: u32,
        origin_shard_id: u64,
        sst_seq: u64,
    ) -> Result<Self, DbStorageError> {
        if origin_shard_id > MAX_U48 {
            return Err(DbStorageError::InvalidArgument(format!(
                "origin_shard_id {origin_shard_id:#x} exceeds 48-bit maximum {MAX_U48:#x}"
            )));
        }
        if sst_seq > MAX_U48 {
            return Err(DbStorageError::InvalidArgument(format!(
                "sst_seq {sst_seq:#x} exceeds 48-bit maximum {MAX_U48:#x}"
            )));
        }
        Ok(Self {
            pool_id,
            origin_shard_id,
            sst_seq,
        })
    }

    /// Pack into a 128-bit integer (`chunk_lo` in low 64 bits, `chunk_hi` in high 64 bits).
    #[inline]
    pub const fn to_u128(self) -> u128 {
        ((self.pool_id as u128) << 96)
            | (((self.origin_shard_id & MAX_U48) as u128) << 48)
            | ((self.sst_seq & MAX_U48) as u128)
    }

    /// Unpack from a 128-bit integer.
    #[inline]
    pub const fn from_u128(v: u128) -> Self {
        let pool_id = (v >> 96) as u32;
        let origin_shard_id = ((v >> 48) as u64) & MAX_U48;
        let sst_seq = (v as u64) & MAX_U48;
        Self {
            pool_id,
            origin_shard_id,
            sst_seq,
        }
    }

    /// Lower 64 bits matching `morze_lsm::SstMeta::chunk_id`.
    #[inline]
    pub const fn chunk_lo(self) -> u64 {
        self.to_u128() as u64
    }

    /// Upper 64 bits matching `morze_lsm::SstMeta::chunk_id_hi`.
    #[inline]
    pub const fn chunk_hi(self) -> u64 {
        (self.to_u128() >> 64) as u64
    }

    /// Reconstruct from `(chunk_lo, chunk_hi)` stored in `morze_lsm::SstMeta`.
    #[inline]
    pub const fn from_lo_hi(chunk_lo: u64, chunk_hi: u64) -> Self {
        let v = (chunk_lo as u128) | ((chunk_hi as u128) << 64);
        Self::from_u128(v)
    }
}

/// Root LFS directory for `tenant`.
pub fn tenant_root(tenant: &str) -> String {
    format!("/morzedb/{tenant}")
}

/// LFS directory for a single shard.
pub fn shard_dir(tenant: &str, shard_id: u64) -> String {
    format!("/morzedb/{tenant}/shards/{shard_id:016x}")
}

/// LFS directory storing SST files for `(shard_id, pool_id)`.
pub fn shard_sst_dir(tenant: &str, shard_id: u64, pool_id: u32) -> String {
    if pool_id == 0 {
        format!("/morzedb/{tenant}/shards/{shard_id:016x}/sst")
    } else {
        format!("/morzedb/{tenant}/shards/{shard_id:016x}/sst/p{pool_id}")
    }
}

/// LFS path for an SSTable file owned by `shard_id`.
pub fn shard_sst_path(tenant: &str, shard_id: u64, file_id: SstFileId) -> String {
    let dir = shard_sst_dir(tenant, shard_id, file_id.pool_id);
    format!("{dir}/{:032x}.sst", file_id.to_u128())
}

/// LFS directory storing WAL segments for `shard_id`.
pub fn shard_wal_dir(tenant: &str, shard_id: u64) -> String {
    format!("/morzedb/{tenant}/shards/{shard_id:016x}/wal")
}

/// LFS path for a single WAL segment file.
pub fn shard_wal_path(tenant: &str, shard_id: u64, seg_seq: u64) -> String {
    format!("/morzedb/{tenant}/shards/{shard_id:016x}/wal/{seg_seq:016x}.wal")
}

/// LFS directory storing immutable shard manifest files.
pub fn shard_manifests_dir(tenant: &str, shard_id: u64) -> String {
    format!("/morzedb/{tenant}/shards/{shard_id:016x}/manifests")
}

/// LFS path for a specific shard manifest generation.
pub fn shard_manifest_path(tenant: &str, shard_id: u64, manifest_gen: u64) -> String {
    format!("/morzedb/{tenant}/shards/{shard_id:016x}/manifests/{manifest_gen:016x}.manifest")
}

/// LFS directory storing `ShardZero` metadata files.
pub fn shard0_dir(tenant: &str) -> String {
    format!("/morzedb/{tenant}/shard0")
}

/// LFS path for persisted `TempPin` entries.
pub fn temp_pins_path(tenant: &str) -> String {
    format!("/morzedb/{tenant}/shard0/temp_pins.bin")
}

/// LFS directory storing `ShardZero` snapshot files.
pub fn shard0_snapshots_dir(tenant: &str) -> String {
    format!("/morzedb/{tenant}/shard0/snapshots")
}

/// LFS path for a specific `ShardZero` snapshot generation.
pub fn shard0_snapshot_path(tenant: &str, snapshot_gen: u64) -> String {
    format!("/morzedb/{tenant}/shard0/snapshots/{snapshot_gen:016x}.snap")
}

/// LFS directory for a shard snapshot under `snap_id`.
pub fn snapshot_shard_dir(tenant: &str, snap_id: &str, shard_id: u64) -> String {
    format!("/morzedb/{tenant}/snapshots/{snap_id}/shards/{shard_id:016x}")
}

/// LFS directory for snapshot SST files belonging to `(snap_id, shard_id, pool_id)`.
pub fn snapshot_shard_sst_dir(
    tenant: &str,
    snap_id: &str,
    shard_id: u64,
    pool_id: u32,
) -> String {
    if pool_id == 0 {
        format!("/morzedb/{tenant}/snapshots/{snap_id}/shards/{shard_id:016x}/sst")
    } else {
        format!("/morzedb/{tenant}/snapshots/{snap_id}/shards/{shard_id:016x}/sst/p{pool_id}")
    }
}

/// LFS path for a reflinked SST file inside a shard snapshot.
pub fn snapshot_shard_sst_path(
    tenant: &str,
    snap_id: &str,
    shard_id: u64,
    file_id: SstFileId,
) -> String {
    let dir = snapshot_shard_sst_dir(tenant, snap_id, shard_id, file_id.pool_id);
    format!("{dir}/{:032x}.sst", file_id.to_u128())
}

/// LFS path for a reflinked manifest file inside a shard snapshot.
pub fn snapshot_shard_manifest_path(
    tenant: &str,
    snap_id: &str,
    shard_id: u64,
    manifest_gen: u64,
) -> String {
    format!(
        "/morzedb/{tenant}/snapshots/{snap_id}/shards/{shard_id:016x}/manifests/{manifest_gen:016x}.manifest"
    )
}

/// `cnode` KV key storing the authoritative 32-byte shard manifest pointer.
pub fn shard_manifest_ptr_key(tenant: &str, shard_id: u64) -> String {
    format!("morzedb/{tenant}/shards/{shard_id:016x}/manifest_ptr")
}

/// `cnode` KV key storing the authoritative `ShardZero` root metadata pointer.
pub fn root_meta_key(tenant: &str) -> String {
    format!("morzedb/{tenant}/root_meta_shard")
}

/// `cnode` lease key prefix for all `dbnode` host leases in `tenant`.
pub fn host_lease_prefix(tenant: &str) -> String {
    format!("morzedb/{tenant}/lease/dbnode/")
}

/// `cnode` lease key for a specific `dbnode` host in `tenant`.
pub fn host_lease_key(tenant: &str, node_id: u64) -> String {
    format!("morzedb/{tenant}/lease/dbnode/{node_id}")
}

/// `cnode` lease key for the `ShardZero` leader in `tenant`.
pub fn shard0_lease_key(tenant: &str) -> String {
    format!("morzedb/{tenant}/lease/shard0")
}
