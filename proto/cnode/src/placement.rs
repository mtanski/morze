//! Deterministic capacity-weighted HRW (rendezvous) placement for `cnode`.

use morze_placement::{DomainConstraint, PlacementCandidate};

use crate::map::{
    ChunkId, ClusterMap, DeviceId, DeviceRecord, DeviceState, NodeId, NodeRecord, NodeState, PgId,
    PoolId, ProtectionSpec,
};

/// Compute the placement group for a chunk ID using splitmix64.
///
/// Mirrors the formula in `snode/src/cluster_caps.rs`.
pub fn chunk_pg(chunk_id: u128, pg_count: u64) -> PgId {
    assert!(pg_count.is_power_of_two() && pg_count > 0);
    let mut z = (chunk_id as u64) ^ ((chunk_id >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) & (pg_count - 1)
}

/// Map `chunk_id` to its virtual shard `0..shard_count`.
///
/// Mirrors the formula in `snode/src/cluster_caps.rs`.
#[inline]
pub fn chunk_shard(chunk_id: u128, pg_count: u64, shard_count: usize) -> usize {
    assert!(shard_count > 0, "shard_count must be > 0");
    (chunk_pg(chunk_id, pg_count) as usize) % shard_count
}

/// A resolved target drive + shard/lane for a chunk replica or EC shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementTarget {
    pub node_id: NodeId,
    pub device_id: DeviceId,
    pub addr: String,
    pub udp_port: u16,
    pub shard: u16,
    pub lane: u8,
}

/// Errors returned by placement functions.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PlacementError {
    #[error("unknown pool {0}")]
    UnknownPool(PoolId),
    #[error("protection spec is not allowed for pool")]
    ProtectionNotAllowed,
    #[error("insufficient drives: need {need}, got {got}")]
    InsufficientDrives { need: usize, got: usize },
    #[error("invalid override device {0}")]
    InvalidOverrideDevice(DeviceId),
}

#[inline]
fn make_target(node: &NodeRecord, dev: &DeviceRecord, pg_id: PgId) -> PlacementTarget {
    let shard = (pg_id as usize % dev.shard_count.max(1) as usize) as u16;
    let lane = (shard as usize % dev.caps.lanes.max(1) as usize) as u8;
    PlacementTarget {
        node_id: node.node_id,
        device_id: dev.device_id,
        addr: node.addr.clone(),
        udp_port: dev.udp_port,
        shard,
        lane,
    }
}

/// Rank eligible drives for `(pool_id, pg_id)` using capacity-weighted HRW,
/// enforcing `pool.policy.domain_constraints` (or at most one drive per
/// `pool.policy.failure_domain_level` when `domain_constraints` is empty).
///
/// If `map.acting_overrides` has an entry for `(pool_id, pg_id)`, those devices
/// are resolved in order and returned directly.
pub fn rank_drives(
    map: &ClusterMap,
    pool_id: PoolId,
    pg_id: PgId,
) -> Result<Vec<PlacementTarget>, PlacementError> {
    let pool = map
        .pools
        .get(&pool_id)
        .ok_or(PlacementError::UnknownPool(pool_id))?;

    if let Some(override_devs) = map.acting_overrides.get(&(pool_id, pg_id)) {
        let mut out = Vec::with_capacity(override_devs.len());
        for &dev_id in override_devs {
            let found = map
                .nodes
                .values()
                .find_map(|n| n.devices.get(&dev_id).map(|d| (n, d)))
                .ok_or(PlacementError::InvalidOverrideDevice(dev_id))?;
            out.push(make_target(found.0, found.1, pg_id));
        }
        return Ok(out);
    }

    let mut candidates: Vec<PlacementCandidate> = Vec::new();
    let mut refs: Vec<(&NodeRecord, &DeviceRecord)> = Vec::new();
    for node in map.nodes.values() {
        if node.state != NodeState::Up {
            continue;
        }
        for dev in node.devices.values() {
            if dev.state != DeviceState::In {
                continue;
            }
            if let Some(ref required_class) = pool.policy.device_class {
                if dev.caps.device_class != *required_class {
                    continue;
                }
            }
            candidates.push(PlacementCandidate {
                id: dev.device_id,
                weight: dev.capacity_bytes.max(1) as f64,
                domains: node.failure_domain.0.clone(),
                fallback_domain: node.node_id.to_string(),
            });
            refs.push((node, dev));
        }
    }

    let default_constraints;
    let constraints: &[DomainConstraint] = if pool.policy.domain_constraints.is_empty() {
        default_constraints = [DomainConstraint::max_one(&pool.policy.failure_domain_level)];
        &default_constraints
    } else {
        &pool.policy.domain_constraints
    };

    let selected = morze_placement::rank_candidates(
        u64::from(pool_id),
        pg_id,
        &candidates,
        constraints,
        None,
        None,
    );

    Ok(selected
        .into_iter()
        .map(|idx| make_target(refs[idx].0, refs[idx].1, pg_id))
        .collect())
}

/// Place a chunk in `pool_id` with the given `protection` spec.
///
/// Because `rank_drives` produces a deterministic total order independent of
/// `protection`, any smaller `ProtectionSpec` is an exact prefix of a larger one
/// for the same `(pool_id, chunk_id)`.
pub fn place_chunk(
    map: &ClusterMap,
    pool_id: PoolId,
    chunk_id: ChunkId,
    protection: &ProtectionSpec,
) -> Result<Vec<PlacementTarget>, PlacementError> {
    let pool = map
        .pools
        .get(&pool_id)
        .ok_or(PlacementError::UnknownPool(pool_id))?;

    let allowed = *protection == pool.policy.default_protection
        || (!pool.policy.allowed_protections.is_empty()
            && pool.policy.allowed_protections.contains(protection));
    if !allowed {
        return Err(PlacementError::ProtectionNotAllowed);
    }

    let pg_id = chunk_pg(chunk_id, pool.pg_count);
    let mut ranked = rank_drives(map, pool_id, pg_id)?;
    let need = protection.total_shards();
    if ranked.len() < need {
        return Err(PlacementError::InsufficientDrives {
            need,
            got: ranked.len(),
        });
    }
    ranked.truncate(need);
    Ok(ranked)
}

/// Severity of a pool feasibility check against a live [`ClusterMap`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FeasibilitySeverity {
    Ok,
    Warning,
    Error,
}

/// Rebuildability and placement assessment for a single [`ProtectionSpec`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtectionFeasibility {
    pub protection: ProtectionSpec,
    pub severity: FeasibilitySeverity,
    pub total_shards: usize,
    pub parity_shards: usize,
    pub placeable_slots: usize,
    pub survivable_after_one_domain_loss: usize,
    pub min_slots_to_place: usize,
    pub min_slots_to_rebuild_one: usize,
    pub min_slots_to_rebuild_full: usize,
    pub messages: Vec<String>,
}

/// Cluster-wide feasibility report for creating or graduating a [`PoolPolicy`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolFeasibility {
    pub eligible_drives: usize,
    pub distinct_primary_domains: usize,
    pub placeable_slots: usize,
    pub survivable_after_one_domain_loss: usize,
    pub recommended_graduation: String,
    pub checks: Vec<ProtectionFeasibility>,
}

impl PoolFeasibility {
    /// Highest severity across all protection specs in this policy.
    pub fn severity(&self) -> FeasibilitySeverity {
        self.checks
            .iter()
            .map(|c| c.severity)
            .max()
            .unwrap_or(FeasibilitySeverity::Ok)
    }

    pub fn has_errors(&self) -> bool {
        self.severity() == FeasibilitySeverity::Error
    }

    pub fn has_warnings(&self) -> bool {
        self.checks
            .iter()
            .any(|c| c.severity == FeasibilitySeverity::Warning)
    }
}

fn format_protection_short(p: &ProtectionSpec) -> String {
    match p {
        ProtectionSpec::Replicate { n, w } => format!("rep:{n}:{w}"),
        ProtectionSpec::Ec { k, m, stripe_unit } => format!("ec:{k}:{m}:{stripe_unit}"),
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => format!("ulrc:{k}:{l}:{g}:{stripe_unit}"),
    }
}

fn recommended_scheme_for_slots(slots: usize, eligible_drives: usize) -> String {
    if slots >= 140 && eligible_drives >= 2_000 {
        "warm: ulrc:48:6:5:4096 or ulrc:32:4:4:4096; cold streaming: ulrc:80:5:6:4096 or ulrc:120:8:8:4096 (hot: rep:3:2)".to_string()
    } else if slots >= 64 {
        "ulrc:48:6:5:4096 or ulrc:32:4:4:4096 (1.23-1.25x, ~9x pure-XOR repair, spike-safe)".to_string()
    } else if slots >= 44 {
        "ulrc:32:4:4:4096 (1.25x, 9x pure-XOR repair, full rebuild headroom)".to_string()
    } else if slots >= 25 {
        "ulrc:16:2:3:4096 or ulrc:24:3:3:4096 (1.25-1.31x, ~9-10x pure-XOR repair)".to_string()
    } else if slots >= 18 {
        "ec:10:4:4096 or ec:12:4:4096 (1.33-1.40x, full parity rebuild headroom + 2.5% spike safe)".to_string()
    } else if slots >= 12 {
        "ec:8:3:4096 or ec:6:3:4096 (1.38-1.50x; graduate to ec:10:4 or ulrc:16:2:3 as cluster grows)".to_string()
    } else if slots >= 8 {
        "ec:4:2:4096 (1.5x overhead, full 2-domain rebuild headroom)".to_string()
    } else if slots >= 7 {
        "ec:4:2:4096 (rebuildable for 1 domain loss; add 1 more domain for full 2-loss headroom)".to_string()
    } else if slots >= 4 {
        "rep:3:2 (3x overhead, rebuildable after 1 domain loss; graduate to ec:4:2 at >= 7 domains)".to_string()
    } else if slots >= 3 {
        "rep:3:2 (writable only; add >= 1 more failure domain before production so rebuilds have a spare target)".to_string()
    } else {
        "add at least 3-4 failure domains before creating a redundant production pool".to_string()
    }
}

/// Evaluate whether every protection spec in `policy` can be placed and cleanly
/// rebuilt on `map` without violating `policy.failure_domain_level` or
/// `policy.domain_constraints`.
///
/// - [`FeasibilitySeverity::Error`]: unplaceable (`placeable_slots < total_shards`).
/// - [`FeasibilitySeverity::Warning`]: writable, but cannot rebuild after 1 domain
///   loss (`placeable_slots < total_shards + 1` or losing one domain drops below
///   `total_shards`), lacks full parity rebuild headroom (`< total_shards + parity`),
///   or carries elevated 2.5% outage-spike risk on large clusters.
pub fn assess_pool_feasibility(
    map: &ClusterMap,
    policy: &crate::map::PoolPolicy,
) -> PoolFeasibility {
    let mut candidates: Vec<PlacementCandidate> = Vec::new();
    let mut primary_domains: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut domain_of_candidate: Vec<String> = Vec::new();

    for node in map.nodes.values() {
        if node.state != NodeState::Up {
            continue;
        }
        let dom = node
            .failure_domain
            .domain_at(&policy.failure_domain_level)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| node.node_id.to_string());
        for dev in node.devices.values() {
            if dev.state != DeviceState::In {
                continue;
            }
            if let Some(ref required_class) = policy.device_class {
                if dev.caps.device_class != *required_class {
                    continue;
                }
            }
            primary_domains.insert(dom.clone());
            domain_of_candidate.push(dom.clone());
            candidates.push(PlacementCandidate {
                id: dev.device_id,
                weight: dev.capacity_bytes.max(1) as f64,
                domains: node.failure_domain.0.clone(),
                fallback_domain: node.node_id.to_string(),
            });
        }
    }

    let eligible_drives = candidates.len();
    let distinct_primary_domains = primary_domains.len();

    let default_constraints;
    let constraints: &[DomainConstraint] = if policy.domain_constraints.is_empty() {
        default_constraints = [DomainConstraint::max_one(&policy.failure_domain_level)];
        &default_constraints
    } else {
        &policy.domain_constraints
    };

    let placeable_slots =
        morze_placement::rank_candidates(0, 0, &candidates, constraints, None, None).len();

    // Compute the worst-case placeable slot count when any single primary failure
    // domain goes offline.
    let survivable_after_one_domain_loss = if distinct_primary_domains <= 1 {
        0
    } else {
        let mut worst = placeable_slots;
        let mut filtered: Vec<PlacementCandidate> = Vec::with_capacity(candidates.len());
        for dom in &primary_domains {
            filtered.clear();
            for (cand, cand_dom) in candidates.iter().zip(domain_of_candidate.iter()) {
                if cand_dom != dom {
                    filtered.push(cand.clone());
                }
            }
            let slots =
                morze_placement::rank_candidates(0, 0, &filtered, constraints, None, None).len();
            if slots < worst {
                worst = slots;
            }
        }
        worst
    };

    let mut specs: Vec<ProtectionSpec> = Vec::new();
    specs.push(policy.default_protection);
    for &p in &policy.allowed_protections {
        if !specs.contains(&p) {
            specs.push(p);
        }
    }

    let recommended_graduation =
        recommended_scheme_for_slots(placeable_slots, eligible_drives);

    let mut checks = Vec::with_capacity(specs.len());
    for p in specs {
        let total_shards = p.total_shards();
        let parity_shards = p.guaranteed_tolerance();
        let min_slots_to_place = total_shards;
        let min_slots_to_rebuild_one = total_shards + 1;
        let min_slots_to_rebuild_full = total_shards + parity_shards;
        let label = format_protection_short(&p);
        let mut severity = FeasibilitySeverity::Ok;
        let mut messages = Vec::new();

        if placeable_slots < min_slots_to_place {
            severity = FeasibilitySeverity::Error;
            messages.push(format!(
                "{label} is UNPLACEABLE: requires {min_slots_to_place} constraint-compliant slots across '{}' domains, but cluster only provides {placeable_slots} ({eligible_drives} eligible drives in {distinct_primary_domains} domains)",
                policy.failure_domain_level
            ));
        } else if placeable_slots < min_slots_to_rebuild_one
            || survivable_after_one_domain_loss < min_slots_to_place
        {
            severity = FeasibilitySeverity::Warning;
            messages.push(format!(
                "{label} is NOT REBUILDABLE after 1 '{}' failure: stripe needs {min_slots_to_place} slots and cluster has only {placeable_slots} ({survivable_after_one_domain_loss} after losing 1 domain); add at least {} more '{}' domain(s) (need >= {min_slots_to_rebuild_one} for 1-loss rebuild, >= {min_slots_to_rebuild_full} for full parity rebuild)",
                policy.failure_domain_level,
                min_slots_to_rebuild_one.saturating_sub(placeable_slots).max(1),
                policy.failure_domain_level,
            ));
        } else if placeable_slots < min_slots_to_rebuild_full {
            severity = FeasibilitySeverity::Warning;
            messages.push(format!(
                "{label} has partial rebuild headroom: {placeable_slots} slots can rebuild 1 failure (need >= {min_slots_to_rebuild_one}), but full {parity_shards}-shard parity rebuild needs >= {min_slots_to_rebuild_full} slots"
            ));
        }

        if severity != FeasibilitySeverity::Error {
            match p {
                ProtectionSpec::Ec { k, m, .. } => {
                    let width = (k as usize) + (m as usize);
                    if eligible_drives >= 200 && m <= 2 && (width as f64) * 0.025 >= 0.20 {
                        if severity < FeasibilitySeverity::Warning {
                            severity = FeasibilitySeverity::Warning;
                        }
                        messages.push(format!(
                            "{label} has elevated 2.5% outage-spike risk on a {eligible_drives}-drive cluster (expected {:.2} dead shards/stripe at 2.5% simultaneous loss with m={m}); consider graduating to m >= 3 (e.g. ec:8:3 or ec:10:4) or ulrc",
                            (width as f64) * 0.025
                        ));
                    }
                    if k > 12 {
                        if severity < FeasibilitySeverity::Warning {
                            severity = FeasibilitySeverity::Warning;
                        }
                        messages.push(format!(
                            "{label} has wide plain RS k={k} > 12 (high {k}x single-shard repair amplification); prefer ulrc (e.g. ulrc:16:2:3, ulrc:32:4:4, or ulrc:48:6:5) for lower repair traffic"
                        ));
                    }
                }
                ProtectionSpec::UniformLrc { k, l, g, .. } => {
                    let width = (k as usize) + (l as usize) + (g as usize);
                    let r_loc = ((k as usize) + (g as usize)).div_ceil(l as usize);
                    let t_min = (g as usize) + 1;
                    if eligible_drives >= 200 && t_min <= 3 && (width as f64) * 0.025 >= 0.30 {
                        if severity < FeasibilitySeverity::Warning {
                            severity = FeasibilitySeverity::Warning;
                        }
                        messages.push(format!(
                            "{label} has elevated 2.5% outage-spike risk (expected {:.2} dead shards/stripe with t_min={t_min}); consider increasing global parities g >= 3",
                            (width as f64) * 0.025
                        ));
                    }
                    if r_loc >= 14 {
                        if severity < FeasibilitySeverity::Warning {
                            severity = FeasibilitySeverity::Warning;
                        }
                        messages.push(format!(
                            "{label} has wide local group r_loc={r_loc} >= 14 (2.5%-spike random point-read amp > 2x); use strictly for cold sequential / full-stripe streaming tiers and verify >= 48 permanent fw cohorts"
                        ));
                    }
                }
                ProtectionSpec::Replicate { .. } => {}
            }
        }

        checks.push(ProtectionFeasibility {
            protection: p,
            severity,
            total_shards,
            parity_shards,
            placeable_slots,
            survivable_after_one_domain_loss,
            min_slots_to_place,
            min_slots_to_rebuild_one,
            min_slots_to_rebuild_full,
            messages,
        });
    }

    PoolFeasibility {
        eligible_drives,
        distinct_primary_domains,
        placeable_slots,
        survivable_after_one_domain_loss,
        recommended_graduation,
        checks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::{DriveCaps, FailureDomain, Pool, PoolPolicy};
    use diskio::{DeviceClass, FlushPolicy};
    use std::collections::{BTreeMap, HashMap, HashSet};

    const REP3: ProtectionSpec = ProtectionSpec::Replicate { n: 3, w: 2 };
    const EC82: ProtectionSpec = ProtectionSpec::Ec {
        k: 8,
        m: 2,
        stripe_unit: 4096,
    };

    fn make_caps(device_class: DeviceClass, lanes: u8) -> DriveCaps {
        DriveCaps {
            device_class,
            alloc_unit_bytes: 4 * 1024 * 1024,
            lanes,
        }
    }

    fn make_map_with_racks(num_racks: usize, nodes_per_rack: usize) -> ClusterMap {
        let mut map = ClusterMap::new(1);
        let mut node_id = 1u64;
        let mut dev_id = 1u64;
        for rack in 0..num_racks {
            for _ in 0..nodes_per_rack {
                let mut devices = BTreeMap::new();
                devices.insert(
                    dev_id,
                    DeviceRecord {
                        device_id: dev_id,
                        udp_port: 9000,
                        caps: make_caps(DeviceClass::Nvme, 4),
                        shard_count: 64,
                        capacity_bytes: 1_000_000_000_000,
                        used_bytes: 0,
                        state: DeviceState::In,
                        rdma: None,
                    },
                );
                map.nodes.insert(
                    node_id,
                    NodeRecord {
                        node_id,
                        addr: format!("10.0.0.{node_id}"),
                        failure_domain: FailureDomain(vec![
                            ("rack".to_string(), format!("rack-{rack}")),
                            ("host".to_string(), format!("host-{node_id}")),
                        ]),
                        state: NodeState::Up,
                        lease_until_ms: 60_000,
                        devices,
                    },
                );
                node_id += 1;
                dev_id += 1;
            }
        }
        map.pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "default".to_string(),
                pg_count: 256,
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "rack".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: REP3,
                    allowed_protections: vec![REP3, EC82],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
            },
        );
        map
    }

    #[test]
    fn failure_domain_spread_at_most_one_per_rack() {
        let map = make_map_with_racks(4, 3);
        let targets = place_chunk(&map, 1, 42, &REP3).unwrap();
        assert_eq!(targets.len(), 3);
        let mut racks = HashSet::new();
        for t in targets {
            let rack = map.nodes[&t.node_id]
                .failure_domain
                .domain_at("rack")
                .unwrap()
                .to_string();
            assert!(racks.insert(rack), "duplicate rack in placement");
        }
    }

    #[test]
    fn mixed_protection_prefix_property() {
        let map = make_map_with_racks(12, 1);
        let rep3 = place_chunk(&map, 1, 12345, &REP3).unwrap();
        let ec82 = place_chunk(&map, 1, 12345, &EC82).unwrap();
        assert_eq!(rep3.len(), 3);
        assert_eq!(ec82.len(), 10);
        assert_eq!(rep3, ec82[..3]);
    }

    #[test]
    fn acting_override_takes_precedence() {
        let mut map = make_map_with_racks(4, 1);
        let pg = chunk_pg(99, 256);
        map.acting_overrides.insert((1, pg), vec![4, 2, 1]);
        let targets = place_chunk(&map, 1, 99, &REP3).unwrap();
        let ids: Vec<DeviceId> = targets.iter().map(|t| t.device_id).collect();
        assert_eq!(ids, vec![4, 2, 1]);

        map.acting_overrides.insert((1, pg), vec![999]);
        let err = rank_drives(&map, 1, pg).unwrap_err();
        assert_eq!(err, PlacementError::InvalidOverrideDevice(999));
    }

    #[test]
    fn device_class_filtering() {
        let mut map = make_map_with_racks(6, 1);
        for dev_id in 1..=3 {
            map.nodes
                .get_mut(&dev_id)
                .unwrap()
                .devices
                .get_mut(&dev_id)
                .unwrap()
                .caps
                .device_class = DeviceClass::HmSmr;
        }
        map.pools.get_mut(&1).unwrap().policy.device_class = Some(DeviceClass::HmSmr);
        let targets = place_chunk(&map, 1, 7, &REP3).unwrap();
        assert!(targets.iter().all(|t| (1..=3).contains(&t.device_id)));

        map.pools.get_mut(&1).unwrap().policy.device_class = Some(DeviceClass::Nvme);
        let targets = place_chunk(&map, 1, 7, &REP3).unwrap();
        assert!(targets.iter().all(|t| (4..=6).contains(&t.device_id)));
    }

    #[test]
    fn excludes_draining_down_and_out() {
        let mut map = make_map_with_racks(6, 1);
        map.nodes.get_mut(&1).unwrap().state = NodeState::Down;
        map.nodes
            .get_mut(&2)
            .unwrap()
            .devices
            .get_mut(&2)
            .unwrap()
            .state = DeviceState::Out;
        map.nodes.get_mut(&3).unwrap().state = NodeState::Draining;
        let targets = place_chunk(&map, 1, 10, &REP3).unwrap();
        let ids: HashSet<DeviceId> = targets.iter().map(|t| t.device_id).collect();
        assert!(!ids.contains(&1));
        assert!(!ids.contains(&2));
        assert!(!ids.contains(&3));
        assert_eq!(ids.len(), 3);
    }

    #[test]
    fn minimal_movement_when_adding_node() {
        let map_before = make_map_with_racks(10, 1);
        let mut map_after = map_before.clone();
        let mut devices = BTreeMap::new();
        devices.insert(
            11,
            DeviceRecord {
                device_id: 11,
                udp_port: 9000,
                caps: make_caps(DeviceClass::Nvme, 4),
                shard_count: 64,
                capacity_bytes: 1_000_000_000_000,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: None,
            },
        );
        map_after.nodes.insert(
            11,
            NodeRecord {
                node_id: 11,
                addr: "10.0.0.11".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), "rack-10".to_string())]),
                state: NodeState::Up,
                lease_until_ms: 60_000,
                devices,
            },
        );

        let total_pgs = 256u64;
        let mut moved = 0u64;
        for pg in 0..total_pgs {
            let b = rank_drives(&map_before, 1, pg).unwrap()[0].device_id;
            let a = rank_drives(&map_after, 1, pg).unwrap()[0].device_id;
            if b != a {
                moved += 1;
            }
        }
        // Expected fraction moved when going from 10 to 11 equal nodes is ~1/11 (~9%).
        // Bound generously to avoid flakiness while still proving minimal movement.
        assert!(moved > 0, "expected some PGs to move to the new node");
        assert!(moved < total_pgs / 4, "too many PGs moved: {moved}/{total_pgs}");
    }

    #[test]
    fn overlapping_domain_constraints_rack_power_net() {
        let mut map = ClusterMap::new(99);
        // 8 nodes in distinct racks, sharing 4 power PDUs (2 nodes/PDU)
        // and 4 network switches (2 nodes/switch).
        for i in 1u64..=8 {
            let mut devices = BTreeMap::new();
            devices.insert(
                i,
                DeviceRecord {
                    device_id: i,
                    udp_port: 9000,
                    caps: make_caps(DeviceClass::Nvme, 4),
                    shard_count: 64,
                    capacity_bytes: 1_000_000_000_000,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                },
            );
            let pdu = format!("pdu-{}", (i - 1) % 4);
            let net = format!("tor-{}", ((i - 1) / 2) % 4);
            map.nodes.insert(
                i,
                NodeRecord {
                    node_id: i,
                    addr: format!("10.0.1.{i}"),
                    failure_domain: FailureDomain(vec![
                        ("rack".to_string(), format!("rack-{i}")),
                        ("power".to_string(), pdu),
                        ("net".to_string(), net),
                    ]),
                    state: NodeState::Up,
                    lease_until_ms: 60_000,
                    devices,
                },
            );
        }

        let ec42 = ProtectionSpec::Ec {
            k: 4,
            m: 2,
            stripe_unit: 4096,
        };
        map.pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "constrained".to_string(),
                pg_count: 64,
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "rack".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: ec42,
                    allowed_protections: vec![ec42],
                    max_bytes: None,
                    domain_constraints: vec![
                        DomainConstraint::parse("rack:1").unwrap(),
                        DomainConstraint::parse("power:2").unwrap(),
                        DomainConstraint::parse("net:2").unwrap(),
                    ],
                    is_meta: false,
                },
            },
        );

        for chunk_id in 0u128..64 {
            let targets = place_chunk(&map, 1, chunk_id, &ec42).unwrap();
            assert_eq!(targets.len(), 6);

            let mut rack_counts: HashMap<&str, usize> = HashMap::new();
            let mut power_counts: HashMap<&str, usize> = HashMap::new();
            let mut net_counts: HashMap<&str, usize> = HashMap::new();
            for t in &targets {
                let fd = &map.nodes[&t.node_id].failure_domain;
                *rack_counts.entry(fd.domain_at("rack").unwrap()).or_insert(0) += 1;
                *power_counts
                    .entry(fd.domain_at("power").unwrap())
                    .or_insert(0) += 1;
                *net_counts.entry(fd.domain_at("net").unwrap()).or_insert(0) += 1;
            }
            assert!(rack_counts.values().all(|&c| c <= 1));
            assert!(power_counts.values().all(|&c| c <= 2));
            assert!(net_counts.values().all(|&c| c <= 2));
        }
    }

    #[test]
    fn chunk_shard_matches_chunk_pg_modulo_shard_count() {
        let pg_count = 1024;
        let shard_count = 8;
        for chunk_id in 0u128..64 {
            let expected = (chunk_pg(chunk_id, pg_count) as usize) % shard_count;
            assert_eq!(chunk_shard(chunk_id, pg_count, shard_count), expected);
            assert!(chunk_shard(chunk_id, pg_count, shard_count) < shard_count);
        }
    }

    #[test]
    fn assess_pool_feasibility_flags_unplaceable_and_non_rebuildable_ec() {
        let policy = PoolPolicy {
            device_class: None,
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::Fsync,
            default_protection: EC82,
            allowed_protections: vec![EC82],
            max_bytes: None,
            domain_constraints: Vec::new(),
            is_meta: false,
        };

        // 6 racks: EC(8,2) cannot even place (hard Error).
        let map6 = make_map_with_racks(6, 2);
        let r6 = assess_pool_feasibility(&map6, &policy);
        assert_eq!(r6.severity(), FeasibilitySeverity::Error);
        assert!(r6.has_errors());
        assert_eq!(r6.placeable_slots, 6);

        // 10 racks: EC(8,2) can write, but CANNOT rebuild after 1 rack failure (Warning).
        let map10 = make_map_with_racks(10, 1);
        let r10 = assess_pool_feasibility(&map10, &policy);
        assert_eq!(r10.severity(), FeasibilitySeverity::Warning);
        assert!(!r10.has_errors());
        assert!(r10.has_warnings());
        assert_eq!(r10.survivable_after_one_domain_loss, 9);
        assert!(r10.checks[0].messages[0].contains("NOT REBUILDABLE"));

        // 11 racks: rebuildable for 1 failure, partial headroom for 2 failures (Warning).
        let map11 = make_map_with_racks(11, 1);
        let r11 = assess_pool_feasibility(&map11, &policy);
        assert_eq!(r11.severity(), FeasibilitySeverity::Warning);
        assert!(r11.checks[0].messages[0].contains("partial rebuild headroom"));

        // 12 racks: full 2-shard parity rebuild headroom (Ok).
        let map12 = make_map_with_racks(12, 1);
        let r12 = assess_pool_feasibility(&map12, &policy);
        assert_eq!(r12.severity(), FeasibilitySeverity::Ok);
        assert!(!r12.has_errors());
        assert!(!r12.has_warnings());
    }
}
