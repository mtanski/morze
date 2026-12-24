//! Drive capability advertisement, chunk shard routing, and `map_epoch` fencing types.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Physical/logical storage device class for a drive.
pub use diskio::DeviceClass;

/// Default placement group count (power of two).
pub const DEFAULT_PG_COUNT: u64 = 1024;

/// Deterministic splitmix64 hash for a 128-bit `chunk_id`.
#[inline]
pub fn chunk_hash(chunk_id: u128) -> u64 {
    let mut z = (chunk_id as u64) ^ ((chunk_id >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Deterministic splitmix-style hash mapping a 128-bit `chunk_id` to a PG.
#[inline]
pub fn chunk_pg(chunk_id: u128, pg_count: u64) -> u64 {
    debug_assert!(pg_count.is_power_of_two());
    chunk_hash(chunk_id) & (pg_count - 1)
}

/// Map `chunk_id` to its virtual shard `0..shard_count`.
///
/// For power-of-two `shard_count <= pg_count`, this matches
/// `chunk_pg(chunk_id, pg_count) % shard_count` without requiring `pg_count`.
#[inline]
pub fn chunk_shard(chunk_id: u128, shard_count: usize) -> usize {
    (chunk_hash(chunk_id) as usize) % shard_count
}

/// Map `chunk_id` to its owning lane `0..lane_count`.
#[inline]
pub fn chunk_lane(chunk_id: u128, shard_count: usize, lane_count: usize) -> usize {
    chunk_shard(chunk_id, shard_count) % lane_count
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "DeviceClass")]
enum DeviceClassDef {
    Nvme,
    Zns,
    CmrHdd,
    HmSmr,
}

/// Per-drive capability descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriveCaps {
    #[serde(with = "DeviceClassDef")]
    pub device_class: DeviceClass,
    pub alloc_unit_bytes: u64,
    pub lanes: u8,
}

/// Monotonic cluster map epoch carried on writes for fencing.
pub type MapEpoch = u64;

/// Sentinel indicating that a node has not yet received an authoritative `map_epoch`
/// from `cnode`. All writes are rejected until a real epoch is installed.
pub const FENCE_UNINITIALIZED: MapEpoch = u64::MAX;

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

/// Reject writes whose `map_epoch` is behind the node's installed epoch,
/// or any write while the fence is [`FENCE_UNINITIALIZED`].
pub fn check_write_epoch(incoming: MapEpoch, installed: MapEpoch) -> Result<(), StaleEpochError> {
    if installed == FENCE_UNINITIALIZED || incoming < installed {
        Err(StaleEpochError {
            incoming,
            installed,
        })
    } else {
        Ok(())
    }
}

/// Per-lane monotonic epoch fence state.
#[derive(Clone, Copy, Debug)]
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

    /// Install a newer (or equal) epoch. Allows transitioning once from
    /// [`FENCE_UNINITIALIZED`] to any epoch `!= FENCE_UNINITIALIZED`; thereafter
    /// enforces monotonic `epoch >= self.installed` and rejects `FENCE_UNINITIALIZED`.
    pub fn install(&mut self, epoch: MapEpoch) -> Result<(), StaleEpochError> {
        if epoch == FENCE_UNINITIALIZED
            || (self.installed != FENCE_UNINITIALIZED && epoch < self.installed)
        {
            return Err(StaleEpochError {
                incoming: epoch,
                installed: self.installed,
            });
        }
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
pub struct LaneEpochFence(reactor::LaneCell<EpochFence>);

impl LaneEpochFence {
    pub fn new(initial: MapEpoch) -> Self {
        Self(reactor::LaneCell::new(EpochFence::new(initial)))
    }

    #[inline]
    pub fn installed(&self) -> MapEpoch {
        self.0.with(EpochFence::installed)
    }

    /// Install a newer (or equal) epoch. Returns the installed epoch or `StaleEpochError`.
    #[inline]
    pub fn install(&self, epoch: MapEpoch) -> Result<MapEpoch, StaleEpochError> {
        self.0.with_mut(|f| {
            f.install(epoch)?;
            Ok(f.installed())
        })
    }

    #[inline]
    pub fn check_write(&self, incoming: MapEpoch) -> Result<(), StaleEpochError> {
        self.0.with(|f| f.check_write(incoming))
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
    fn epoch_fence_uninitialized_fails_closed_until_initialized() {
        let mut fence = EpochFence::new(FENCE_UNINITIALIZED);
        assert_eq!(fence.installed(), FENCE_UNINITIALIZED);
        assert_eq!(
            fence.check_write(0),
            Err(StaleEpochError {
                incoming: 0,
                installed: FENCE_UNINITIALIZED
            })
        );
        assert_eq!(
            fence.check_write(u64::MAX),
            Err(StaleEpochError {
                incoming: u64::MAX,
                installed: FENCE_UNINITIALIZED
            })
        );
        assert_eq!(
            fence.install(FENCE_UNINITIALIZED),
            Err(StaleEpochError {
                incoming: FENCE_UNINITIALIZED,
                installed: FENCE_UNINITIALIZED
            })
        );
        assert!(fence.install(5).is_ok());
        assert_eq!(fence.installed(), 5);
        assert!(fence.check_write(4).is_err());
        assert!(fence.check_write(5).is_ok());
        assert!(fence.check_write(6).is_ok());
        assert!(fence.install(4).is_err());
        assert!(fence.install(FENCE_UNINITIALIZED).is_err());
        assert_eq!(fence.installed(), 5);
        assert!(fence.install(8).is_ok());
        assert_eq!(fence.installed(), 8);
    }

    #[test]
    fn chunk_shard_matches_chunk_pg_for_power_of_two_shapes() {
        for shard_count in [1usize, 4, 8, 16] {
            for pg_count in [16u64, 64, 1024, 65_536, 262_144] {
                for i in 0..64u128 {
                    let cid = i.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c834);
                    let expected = (chunk_pg(cid, pg_count) as usize) % shard_count;
                    assert_eq!(chunk_shard(cid, shard_count), expected);
                }
            }
        }
    }
}
