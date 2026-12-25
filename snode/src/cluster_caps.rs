//! Drive capability advertisement and `map_epoch` fencing types.
//!
//! See `docs/architecture/multi-lane-storage.md` Section 2.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Physical/logical storage device class for a drive in `ClusterMap`.
pub use diskio::DeviceClass;

/// Default placement group count (power of two).
pub const DEFAULT_PG_COUNT: u64 = 1024;

/// Deterministic splitmix-style hash mapping a 128-bit `chunk_id` to a PG.
#[inline]
pub fn chunk_pg(chunk_id: u128, pg_count: u64) -> u64 {
    debug_assert!(pg_count.is_power_of_two());
    let mut z = (chunk_id as u64) ^ ((chunk_id >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) & (pg_count - 1)
}

/// Map `chunk_id` to its virtual shard `0..shard_count`.
#[inline]
pub fn chunk_shard(chunk_id: u128, pg_count: u64, shard_count: usize) -> usize {
    (chunk_pg(chunk_id, pg_count) as usize) % shard_count
}

/// Map `chunk_id` to its owning lane `0..lane_count`.
#[inline]
pub fn chunk_lane(
    chunk_id: u128,
    pg_count: u64,
    shard_count: usize,
    lane_count: usize,
) -> usize {
    chunk_shard(chunk_id, pg_count, shard_count) % lane_count
}

/// Lane-local per-pool `pg_count` lookup table (zero mutexes, zero atomics).
///
/// Pools not present in the table fall back to [`DEFAULT_PG_COUNT`].
#[derive(Clone, Debug, Default)]
pub struct PoolPgTable {
    pools: diskio::FxHashMap<u32, u64>,
}

impl PoolPgTable {
    pub fn new() -> Self {
        Self {
            pools: diskio::FxHashMap::default(),
        }
    }

    /// Record `pg_count` for `pool_id` if `pg_count` is a non-zero power of two.
    pub fn set_pool(&mut self, pool_id: u32, pg_count: u64) {
        if pg_count > 0 && pg_count.is_power_of_two() {
            self.pools.insert(pool_id, pg_count);
        }
    }

    /// Replace all pool entries from a `cnode` `ClusterMap`.
    pub fn update_from_cluster_map(&mut self, map: &cnode::map::ClusterMap) {
        self.pools.clear();
        for (&pool_id, pool) in &map.pools {
            if pool.pg_count > 0 && pool.pg_count.is_power_of_two() {
                self.pools.insert(pool_id, pool.pg_count);
            }
        }
    }

    /// Replace all pool entries from a flat `(pool_id, pg_count)` slice.
    pub fn update_from_pairs(&mut self, pairs: &[(u32, u64)]) {
        self.pools.clear();
        for &(pool_id, pg_count) in pairs {
            if pg_count > 0 && pg_count.is_power_of_two() {
                self.pools.insert(pool_id, pg_count);
            }
        }
    }

    /// Return the configured `pg_count` for `pool_id`, or `DEFAULT_PG_COUNT`
    /// if `pool_id` is unknown (e.g. standalone mode).
    #[inline]
    pub fn pg_count(&self, pool_id: u32) -> u64 {
        self.pools.get(&pool_id).copied().unwrap_or(DEFAULT_PG_COUNT)
    }

    #[inline]
    pub fn chunk_pg_for_pool(&self, pool_id: u32, chunk_id: u128) -> u64 {
        chunk_pg(chunk_id, self.pg_count(pool_id))
    }

    #[inline]
    pub fn chunk_shard_for_pool(
        &self,
        pool_id: u32,
        chunk_id: u128,
        shard_count: usize,
    ) -> usize {
        chunk_shard(chunk_id, self.pg_count(pool_id), shard_count)
    }
}

/// Cross-thread publisher for `ClusterMap` pool `pg_count` snapshots.
///
/// Lane threads check a single `Acquire` atomic version once per flush round
/// (never per op) and only lock `entries` when the version advances.
pub struct SharedPoolPgTable {
    version: std::sync::atomic::AtomicU64,
    entries: std::sync::Mutex<Vec<(u32, u64)>>,
}

impl Default for SharedPoolPgTable {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedPoolPgTable {
    pub fn new() -> Self {
        Self {
            version: std::sync::atomic::AtomicU64::new(0),
            entries: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Publish all valid pool `pg_count` entries from `map`.
    pub fn publish_cluster_map(&self, map: &cnode::map::ClusterMap) {
        let mut next = Vec::with_capacity(map.pools.len());
        for (&pool_id, pool) in &map.pools {
            if pool.pg_count > 0 && pool.pg_count.is_power_of_two() {
                next.push((pool_id, pool.pg_count));
            }
        }
        let mut guard = self.entries.lock().expect("shared pool pg table lock");
        *guard = next;
        drop(guard);
        self.version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Refresh `dst` if a newer snapshot has been published since `local_version`.
    #[inline]
    pub fn sync_into(&self, local_version: &mut u64, dst: &mut PoolPgTable) {
        let v = self.version.load(std::sync::atomic::Ordering::Acquire);
        if v == *local_version {
            return;
        }
        let guard = self.entries.lock().expect("shared pool pg table lock");
        dst.update_from_pairs(&guard);
        *local_version = v;
    }
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "DeviceClass")]
enum DeviceClassDef {
    Nvme,
    Zns,
    CmrHdd,
    HmSmr,
}

/// Per-drive capability descriptor published in `ClusterMap`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriveCaps {
    #[serde(with = "DeviceClassDef")]
    pub device_class: DeviceClass,
    pub alloc_unit_bytes: u64,
    pub lanes: u8,
}

/// Monotonic cluster map epoch carried on writes for fencing.
pub type MapEpoch = u64;

/// Wire error code returned when a write or `install_epoch` carries a stale `map_epoch`.
pub const CODE_STALE_EPOCH: u16 = 0x0005;

/// Error returned when a write or epoch transition carries a stale `map_epoch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StaleEpochError {
    pub incoming: MapEpoch,
    pub installed: MapEpoch,
}

impl fmt::Display for StaleEpochError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "stale map_epoch: incoming {} < installed {}",
            self.incoming, self.installed
        )
    }
}

impl std::error::Error for StaleEpochError {}

/// Reject writes whose `map_epoch` is behind the node's installed epoch.
pub fn check_write_epoch(incoming: MapEpoch, installed: MapEpoch) -> Result<(), StaleEpochError> {
    if incoming < installed {
        Err(StaleEpochError {
            incoming,
            installed,
        })
    } else {
        Ok(())
    }
}

/// Per-node or per-lane `map_epoch` fence state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct EpochFence {
    installed: MapEpoch,
}

impl EpochFence {
    pub fn new(initial: MapEpoch) -> Self {
        Self { installed: initial }
    }

    pub fn installed(&self) -> MapEpoch {
        self.installed
    }

    /// Install a newer (or equal) epoch. Returns `Err` if `epoch < self.installed`.
    pub fn install(&mut self, epoch: MapEpoch) -> Result<(), StaleEpochError> {
        check_write_epoch(epoch, self.installed)?;
        self.installed = epoch;
        Ok(())
    }

    /// Check whether a write carrying `incoming` may proceed under this fence.
    pub fn check_write(&self, incoming: MapEpoch) -> Result<(), StaleEpochError> {
        check_write_epoch(incoming, self.installed)
    }
}

/// Zero-mutex per-lane `map_epoch` fence.
///
/// One instance is owned by a single lane thread (shared via `Arc` only
/// between that lane's RPC handlers on the same thread).
pub struct LaneEpochFence(std::cell::UnsafeCell<EpochFence>);

// SAFETY: accessed exclusively from the single owning lane thread.
unsafe impl Sync for LaneEpochFence {}

impl LaneEpochFence {
    pub fn new(initial: MapEpoch) -> Self {
        Self(std::cell::UnsafeCell::new(EpochFence::new(initial)))
    }

    #[inline]
    pub fn installed(&self) -> MapEpoch {
        unsafe { (*self.0.get()).installed() }
    }

    /// Install a newer (or equal) epoch. Returns the installed epoch or `StaleEpochError`.
    #[inline]
    pub fn install(&self, epoch: MapEpoch) -> Result<MapEpoch, StaleEpochError> {
        unsafe {
            let f = &mut *self.0.get();
            f.install(epoch)?;
            Ok(f.installed())
        }
    }

    #[inline]
    pub fn check_write(&self, incoming: MapEpoch) -> Result<(), StaleEpochError> {
        unsafe { (*self.0.get()).check_write(incoming) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drive_caps_serde_roundtrip() {
        let caps = DriveCaps {
            device_class: DeviceClass::Nvme,
            alloc_unit_bytes: 4 * 1024 * 1024,
            lanes: 4,
        };
        let json = serde_json::to_string(&caps).unwrap();
        let decoded: DriveCaps = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, caps);
    }

    #[test]
    fn epoch_fence_rejects_stale_and_advances_monotonically() {
        let mut fence = EpochFence::new(5);
        assert!(fence.check_write(4).is_err());
        assert!(fence.check_write(5).is_ok());
        assert!(fence.check_write(6).is_ok());
        assert!(fence.install(4).is_err());
        assert_eq!(fence.installed(), 5);
        assert!(fence.install(7).is_ok());
        assert_eq!(fence.installed(), 7);
        assert_eq!(
            fence.check_write(6),
            Err(StaleEpochError {
                incoming: 6,
                installed: 7
            })
        );
    }

    #[test]
    fn pool_pg_table_routes_non_default_pg_counts_identically_to_cnode() {
        use cnode::map::{ClusterMap, Pool, PoolPolicy, ProtectionSpec};
        use std::collections::BTreeMap;

        let mut pools = BTreeMap::new();
        for (pool_id, pg_count) in [(1u32, 65_536u64), (2u32, 262_144u64)] {
            pools.insert(
                pool_id,
                Pool {
                    pool_id,
                    name: format!("pool-{pool_id}"),
                    policy: PoolPolicy {
                        device_class: None,
                        failure_domain_level: "host".to_string(),
                        flush_policy: diskio::FlushPolicy::Fsync,
                        default_protection: ProtectionSpec::Replicate { n: 1, w: 1 },
                        allowed_protections: vec![ProtectionSpec::Replicate { n: 1, w: 1 }],
                        max_bytes: None,
                        domain_constraints: Vec::new(),
                        is_meta: false,
                    },
                    pg_count,
                },
            );
        }
        let map = ClusterMap {
            cluster_uuid: 42,
            map_epoch: 3,
            nodes: BTreeMap::new(),
            pools,
            acting_overrides: BTreeMap::new(),
        };

        let mut table = PoolPgTable::new();
        table.update_from_cluster_map(&map);

        assert_eq!(table.pg_count(1), 65_536);
        assert_eq!(table.pg_count(2), 262_144);
        assert_eq!(table.pg_count(999), DEFAULT_PG_COUNT);

        for pool_id in [1u32, 2u32] {
            let pg_count = map.pools[&pool_id].pg_count;
            for i in 0..256u128 {
                let cid = i.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c834);
                let expected_pg = cnode::placement::chunk_pg(cid, pg_count);
                assert_eq!(table.chunk_pg_for_pool(pool_id, cid), expected_pg);
                assert_eq!(
                    table.chunk_shard_for_pool(pool_id, cid, 16),
                    (expected_pg as usize) % 16
                );
            }
        }
    }
}
