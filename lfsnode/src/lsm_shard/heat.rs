//! Per-directory decaying EWMA op counter for automatic split/merge hysteresis.

use std::collections::BTreeMap;

use crate::shard_table::{FsShardId, InodeId};

/// Default EWMA decay half-life in milliseconds.
pub const EWMA_HALF_LIFE_MS: f64 = 1_000.0;
/// Fraction of shard heat required to trigger an auto-split candidate.
pub const DEFAULT_HEAT_SHARE_THRESHOLD: f64 = 0.25;
/// Minimum directory ops/sec required to trigger an auto-split candidate.
pub const DEFAULT_HEAT_OPS_PER_SEC: f64 = 5_000.0;
/// Ratio between split and merge thresholds (4:1 hysteresis).
pub const MERGE_HYSTERESIS_RATIO: f64 = 4.0;
/// Cooldown between consecutive splits on the same shard.
pub const SPLIT_COOLDOWN_MS: u64 = 60_000;
/// Maximum number of tracked directories per shard heat tracker.
pub const HEAT_TRACKER_CAP: usize = 1_024;

/// Split recommendation emitted by [`HeatTracker`].
#[derive(Clone, Debug, PartialEq)]
pub struct SplitCandidate {
    pub shard_id: FsShardId,
    pub dir_inode: InodeId,
    pub target_child_shard: FsShardId,
    pub target_lane: usize,
    pub ops_per_sec: f64,
}

/// Per-directory decaying EWMA op counter with bounded capacity.
pub struct HeatTracker {
    cap: usize,
    dirs: BTreeMap<InodeId, (f64, u64)>,
    shard_heat: f64,
    shard_last_ms: u64,
    last_split_ms: Option<u64>,
    split_in_flight: bool,
    half_life_ms: f64,
    heat_share_threshold: f64,
    heat_ops_per_sec: f64,
    cooldown_ms: u64,
}

impl Default for HeatTracker {
    fn default() -> Self {
        Self::new(HEAT_TRACKER_CAP)
    }
}

impl HeatTracker {
    pub fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            dirs: BTreeMap::new(),
            shard_heat: 0.0,
            shard_last_ms: 0,
            last_split_ms: None,
            split_in_flight: false,
            half_life_ms: EWMA_HALF_LIFE_MS,
            heat_share_threshold: DEFAULT_HEAT_SHARE_THRESHOLD,
            heat_ops_per_sec: DEFAULT_HEAT_OPS_PER_SEC,
            cooldown_ms: SPLIT_COOLDOWN_MS,
        }
    }

    #[inline]
    fn decay(&self, value: f64, last_ms: u64, now_ms: u64) -> f64 {
        if now_ms <= last_ms {
            return value;
        }
        let dt = (now_ms - last_ms) as f64;
        value * 0.5_f64.powf(dt / self.half_life_ms)
    }

    #[inline]
    fn heat_to_ops_per_sec(&self, heat: f64) -> f64 {
        heat * std::f64::consts::LN_2 / (self.half_life_ms / 1000.0)
    }

    pub fn record_op(&mut self, dir: InodeId, now_ms: u64) {
        self.shard_heat = self.decay(self.shard_heat, self.shard_last_ms, now_ms) + 1.0;
        self.shard_last_ms = self.shard_last_ms.max(now_ms);

        if let Some((h, last)) = self.dirs.get_mut(&dir) {
            let dt = now_ms.saturating_sub(*last) as f64;
            if dt > 0.0 {
                *h *= 0.5_f64.powf(dt / self.half_life_ms);
                *last = now_ms;
            }
            *h += 1.0;
            return;
        }

        if self.dirs.len() >= self.cap {
            if let Some((cool_id, _)) = self
                .dirs
                .iter()
                .map(|(&id, &(h, last))| (id, self.decay(h, last, now_ms)))
                .min_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
            {
                self.dirs.remove(&cool_id);
            }
        }
        self.dirs.insert(dir, (1.0, now_ms));
    }

    pub fn dir_ops_per_sec(&mut self, dir: InodeId, now_ms: u64) -> f64 {
        let Some(&(h, last)) = self.dirs.get(&dir) else {
            return 0.0;
        };
        let decayed = self.decay(h, last, now_ms);
        if let Some(entry) = self.dirs.get_mut(&dir) {
            *entry = (decayed, last.max(now_ms));
        }
        self.heat_to_ops_per_sec(decayed)
    }

    pub fn shard_ops_per_sec(&mut self, now_ms: u64) -> f64 {
        self.shard_heat = self.decay(self.shard_heat, self.shard_last_ms, now_ms);
        self.shard_last_ms = self.shard_last_ms.max(now_ms);
        self.heat_to_ops_per_sec(self.shard_heat)
    }

    pub fn split_in_flight(&self) -> bool {
        self.split_in_flight
    }

    pub fn mark_split_started(&mut self, now_ms: u64) {
        self.split_in_flight = true;
        self.last_split_ms = Some(now_ms);
    }

    pub fn mark_split_finished(&mut self) {
        self.split_in_flight = false;
    }

    pub fn cooldown_elapsed(&self, now_ms: u64) -> bool {
        match self.last_split_ms {
            None => true,
            Some(last) => now_ms.saturating_sub(last) >= self.cooldown_ms,
        }
    }

    pub fn should_split(
        &mut self,
        dir: InodeId,
        dir_split_threshold: Option<u64>,
        now_ms: u64,
    ) -> Option<f64> {
        if self.split_in_flight || !self.cooldown_elapsed(now_ms) {
            return None;
        }
        self.shard_heat = self.decay(self.shard_heat, self.shard_last_ms, now_ms);
        self.shard_last_ms = self.shard_last_ms.max(now_ms);

        let &(raw_h, last) = self.dirs.get(&dir)?;
        let dir_heat = self.decay(raw_h, last, now_ms);
        if let Some(entry) = self.dirs.get_mut(&dir) {
            *entry = (dir_heat, last.max(now_ms));
        }
        let dir_ops = self.heat_to_ops_per_sec(dir_heat);

        if let Some(explicit) = dir_split_threshold {
            if dir_ops >= explicit as f64 {
                return Some(dir_ops);
            }
        }
        let share = if self.shard_heat > 0.0 {
            dir_heat / self.shard_heat
        } else {
            0.0
        };
        if share > self.heat_share_threshold && dir_ops > self.heat_ops_per_sec {
            Some(dir_ops)
        } else {
            None
        }
    }

    pub fn should_merge(&mut self, dir_merge_threshold: Option<u64>, now_ms: u64) -> bool {
        if self.split_in_flight || !self.cooldown_elapsed(now_ms) {
            return false;
        }
        let ops = self.shard_ops_per_sec(now_ms);
        let threshold = dir_merge_threshold
            .map(|t| t as f64)
            .unwrap_or(self.heat_ops_per_sec / MERGE_HYSTERESIS_RATIO);
        ops < threshold
    }

    #[allow(clippy::too_many_arguments)]
    pub fn maybe_emit_split(
        &mut self,
        shard_id: FsShardId,
        dir: InodeId,
        dir_split_threshold: Option<u64>,
        min_child_shard_id: FsShardId,
        num_lanes: usize,
        lane_loads: &[u64],
        now_ms: u64,
    ) -> Option<SplitCandidate> {
        let ops_per_sec = self.should_split(dir, dir_split_threshold, now_ms)?;
        let lanes = num_lanes.max(1);
        let (target_lane, target_child_shard) =
            select_child_shard_for_least_loaded_lane(min_child_shard_id, lanes, lane_loads);
        Some(SplitCandidate {
            shard_id,
            dir_inode: dir,
            target_child_shard,
            target_lane,
            ops_per_sec,
        })
    }
}

/// Select the least-loaded lane and return `(target_lane, child_shard_id)`
/// where `child_shard_id >= min_shard_id` and `child_shard_id % num_lanes == target_lane`.
pub fn select_child_shard_for_least_loaded_lane(
    min_shard_id: FsShardId,
    num_lanes: usize,
    lane_loads: &[u64],
) -> (usize, FsShardId) {
    let lanes = num_lanes.max(1);
    let mut best_lane = 0usize;
    let mut best_load = u64::MAX;
    for lane in 0..lanes {
        let load = lane_loads.get(lane).copied().unwrap_or(0);
        if load < best_load {
            best_load = load;
            best_lane = lane;
        }
    }
    let cur_mod = (min_shard_id as usize) % lanes;
    let delta = (best_lane + lanes - cur_mod) % lanes;
    (best_lane, min_shard_id.saturating_add(delta as FsShardId))
}
