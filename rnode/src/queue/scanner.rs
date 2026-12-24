//! Cluster-map PG degradation scanner built on `PlacementIndex` and
//! `PlacementScratch`, scanning every `(encoding_id, ProtectionSpec)` per pool
//! with an `out_or_down_devices / total_devices` circuit breaker.

use cnode::placement::PlacementTarget;
use cnode::placement_index::{rank_drives_indexed_into, PlacementScratch};
use cnode::{
    validate_pg_count, ClusterMap, DeviceId, DeviceState, NodeId, NodeState, PgId, PoolId,
};

use super::{enqueue_or_escalate_batch, PendingJobEnqueue, RepairCoord, RepairError};
use crate::model::{RepairJob, RepairTarget};

/// Default circuit-breaker threshold: halt auto-enqueue if more than 15% of
/// cluster devices are `Out` or on `Down` nodes.
pub const DEFAULT_MAX_OUT_FRACTION: f64 = 0.15;

fn device_is_out_or_down(node_state: NodeState, dev_state: DeviceState) -> bool {
    matches!(node_state, NodeState::Down) || matches!(dev_state, DeviceState::Out)
}

fn device_is_degraded(node_state: NodeState, dev_state: DeviceState) -> bool {
    matches!(node_state, NodeState::Down | NodeState::Draining)
        || matches!(dev_state, DeviceState::Out | DeviceState::Degraded)
}

/// Counts `(out_or_down_devices, total_devices)` across the cluster map.
fn count_out_devices(map: &ClusterMap) -> (usize, usize) {
    let mut out_devices = 0usize;
    let mut total_devices = 0usize;
    for node in map.nodes.values() {
        for dev in node.devices.values() {
            total_devices += 1;
            if device_is_out_or_down(node.state, dev.state) {
                out_devices += 1;
            }
        }
    }
    (out_devices, total_devices)
}

/// Builds a copy of `map` with all nodes marked `Up` and all devices marked `In`
/// once per scan so `build_ideal_placement_index` can rank the full ideal
/// topology (including `Down`/`Out` devices) without per-PG cloning.
fn build_full_topology_map(map: &ClusterMap) -> ClusterMap {
    let mut full = map.clone();
    for node in full.nodes.values_mut() {
        node.state = NodeState::Up;
        for dev in node.devices.values_mut() {
            dev.state = DeviceState::In;
        }
    }
    full
}

/// Rank ideal drives for `(pool_id, pg_id)` treating every node as `Up` and
/// every device as `In`, honoring `acting_overrides` when present.
pub fn rank_ideal_drives(map: &ClusterMap, pool_id: PoolId, pg_id: PgId) -> Option<Vec<(NodeId, DeviceId)>> {
    let pool = map.pools.get(&pool_id)?;
    if let Some(override_devs) = map.acting_overrides.get(&(pool_id, pg_id)) {
        let mut out = Vec::with_capacity(override_devs.len());
        for &dev_id in override_devs {
            let (node, dev) = map
                .nodes
                .values()
                .find_map(|n| n.devices.get(&dev_id).map(|d| (n, d)))?;
            out.push((node.node_id, dev.device_id));
        }
        return Some(out);
    }
    let full = build_full_topology_map(map);
    let ideal_index = full.build_ideal_placement_index(pool_id).ok()?;
    let mut scratch = PlacementScratch::default();
    let mut ranked: Vec<PlacementTarget> = Vec::new();
    rank_drives_indexed_into(&ideal_index, pg_id, pool.policy.default_protection.total_shards(), &mut scratch, &mut ranked)
        .ok()?;
    Some(ranked.into_iter().map(|t| (t.node_id, t.device_id)).collect())
}

/// Scans `ClusterMap` for degraded PGs across every `(encoding_id, spec)` in
/// every pool using [`DEFAULT_MAX_OUT_FRACTION`].
pub fn scan_cluster_map_for_degraded_pgs<C: RepairCoord + ?Sized>(
    coord: &mut C,
    now_ms: u64,
) -> Result<Vec<RepairJob>, RepairError> {
    scan_cluster_map_for_degraded_pgs_with_limit(coord, now_ms, DEFAULT_MAX_OUT_FRACTION)
}

/// Scans `ClusterMap` for `Down`/`Draining` nodes and `Out`/`Degraded` devices
/// using prebuilt [`PlacementIndex`] + [`PlacementScratch`] buffers, enqueuing
/// or escalating repair jobs for every affected `(pool_id, encoding_id, pg_id)`.
///
/// Enforces:
/// - `max_out_fraction` circuit breaker (`out_or_down_devices / total_devices`).
/// - `validate_pg_count` (`pg_count` power of two and `<= MAX_POOL_PG_COUNT`).
/// - Batched `KvTxn` enqueue capped at [`super::MAX_JOBS_PER_TXN`] jobs.
pub fn scan_cluster_map_for_degraded_pgs_with_limit<C: RepairCoord + ?Sized>(
    coord: &mut C,
    now_ms: u64,
    max_out_fraction: f64,
) -> Result<Vec<RepairJob>, RepairError> {
    let map = coord.get_map();

    let (out_devices, total_devices) = count_out_devices(map);
    if !max_out_fraction.is_finite()
        || max_out_fraction < 0.0
        || (total_devices > 0 && (out_devices as f64) / (total_devices as f64) > max_out_fraction)
    {
        return Err(RepairError::CircuitBreakerOpen {
            out_devices,
            total_devices,
            max_out_fraction,
        });
    }

    let has_bad = map.nodes.values().any(|node| {
        matches!(node.state, NodeState::Down | NodeState::Draining)
            || node
                .devices
                .values()
                .any(|dev| matches!(dev.state, DeviceState::Out | DeviceState::Degraded))
    });
    if !has_bad {
        return Ok(Vec::new());
    }

    // Clone topology once per scan (never per PG) so build_ideal_placement_index
    // sees Down nodes and Out devices when ranking ideal placements.
    let full_map = build_full_topology_map(map);
    let mut scratch = PlacementScratch::default();
    let mut ranked: Vec<PlacementTarget> = Vec::new();
    let mut override_pairs: Vec<(NodeId, DeviceId)> = Vec::new();
    let mut pending_enqueues: Vec<PendingJobEnqueue> = Vec::new();

    for pool in map.pools.values() {
        validate_pg_count(pool.pg_count)?;

        let specs = pool.all_encoding_specs();
        let max_total = specs.iter().map(|(_, s)| s.total_shards()).max().unwrap_or(0);
        if max_total == 0 {
            continue;
        }

        let ideal_index = match full_map.build_ideal_placement_index(pool.pool_id) {
            Ok(idx) => idx,
            Err(_) => continue,
        };
        let acting_index = map.build_placement_index(pool.pool_id).ok();
        let is_meta_pool = pool.policy.is_meta;

        for pg_id in 0..pool.pg_count {
            let use_override = if let Some(devs) = map.acting_overrides.get(&(pool.pool_id, pg_id)) {
                override_pairs.clear();
                for &dev_id in devs {
                    if let Some((node, _)) = map
                        .nodes
                        .values()
                        .find_map(|n| n.devices.get(&dev_id).map(|d| (n, d)))
                    {
                        override_pairs.push((node.node_id, dev_id));
                    }
                }
                true
            } else {
                if rank_drives_indexed_into(
                    &ideal_index,
                    pg_id,
                    max_total,
                    &mut scratch,
                    &mut ranked,
                )
                .is_err()
                {
                    if let Some(ref aidx) = acting_index {
                        if rank_drives_indexed_into(
                            aidx,
                            pg_id,
                            max_total,
                            &mut scratch,
                            &mut ranked,
                        )
                        .is_err()
                        {
                            continue;
                        }
                    } else {
                        continue;
                    }
                }
                false
            };

            let drive_len = if use_override {
                override_pairs.len()
            } else {
                ranked.len()
            };

            for &(encoding_id, spec) in &specs {
                let total = spec.total_shards();
                let take = drive_len.min(total);

                let mut failed_devices: Vec<DeviceId> = Vec::new();
                for idx in 0..take {
                    let (node_id, device_id) = if use_override {
                        override_pairs[idx]
                    } else {
                        (ranked[idx].node_id, ranked[idx].device_id)
                    };
                    let is_bad = match map.nodes.get(&node_id) {
                        None => true,
                        Some(node) => node
                            .devices
                            .get(&device_id)
                            .map(|d| device_is_degraded(node.state, d.state))
                            .unwrap_or(true),
                    };
                    if is_bad {
                        failed_devices.push(device_id);
                    }
                }
                failed_devices.sort_unstable();
                failed_devices.dedup();

                let missing_slots = total.saturating_sub(take) + failed_devices.len();
                if missing_slots == 0 {
                    continue;
                }

                let denom = total.max(1);
                let surviving = total.saturating_sub(missing_slots) as u8;
                let domain_risk_bps =
                    ((missing_slots as u64 * 10_000) / denom as u64).min(10_000) as u16;
                let job_id = format!("pg-{}-{encoding_id}-{pg_id}", pool.pool_id);
                let target = RepairTarget::Pg {
                    pool_id: pool.pool_id,
                    pg_id,
                    failed_devices,
                    protection: spec,
                };
                pending_enqueues.push(PendingJobEnqueue {
                    job_id,
                    target,
                    surviving_shards: surviving,
                    domain_risk_bps,
                    is_meta_pool,
                });
            }
        }
    }

    enqueue_or_escalate_batch(coord, pending_enqueues, now_ms)
}
