//! Drive capability advertisement and `map_epoch` fencing types.
//!
//! See `docs/design/multi-lane-storage.md` Section 2.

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
}
