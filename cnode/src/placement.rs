//! Deterministic capacity-weighted HRW (rendezvous) placement for `cnode`.

use std::collections::HashSet;

use crate::map::{
    ChunkId, ClusterMap, DeviceId, DeviceRecord, DeviceState, NodeId, NodeRecord, NodeState, PgId,
    PoolId, ProtectionSpec,
};

/// Compute the placement group for a chunk ID using splitmix64.
///
/// Mirrors the formula in `snode/src/cluster_caps.rs`.
pub fn chunk_pg(chunk_id: u128, pg_count: u64) -> PgId {
    debug_assert!(pg_count.is_power_of_two() && pg_count > 0);
    let mut z = (chunk_id as u64) ^ ((chunk_id >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) & (pg_count - 1)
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

/// Splitmix64 mixing step.
#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Deterministic open-interval `(0.0, 1.0)` hash over `(pool_id, pg_id, device_id)`.
#[inline]
fn hash_unit_open_01(pool_id: PoolId, pg_id: PgId, device_id: DeviceId) -> f64 {
    let h = splitmix64(u64::from(pool_id) ^ splitmix64(pg_id ^ splitmix64(device_id)));
    // Use top 53 bits mapped to (0, 1).
    let mantissa = (h >> 11) as f64;
    (mantissa + 0.5) / ((1u64 << 53) as f64)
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
/// selecting at most one drive per failure domain at `pool.policy.failure_domain_level`.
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

    let mut scored: Vec<(f64, DeviceId, &NodeRecord, &DeviceRecord)> = Vec::new();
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
            let weight = dev.capacity_bytes.max(1) as f64;
            let u = hash_unit_open_01(pool_id, pg_id, dev.device_id);
            let score = weight / (-u.ln());
            scored.push((score, dev.device_id, node, dev));
        }
    }

    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

    let level = pool.policy.failure_domain_level.as_str();
    let mut used_domains: HashSet<String> = HashSet::new();
    let mut out = Vec::new();

    for (_score, _dev_id, node, dev) in scored {
        let domain_key = node
            .failure_domain
            .domain_at(level)
            .map(str::to_owned)
            .unwrap_or_else(|| node.node_id.to_string());
        if used_domains.insert(domain_key) {
            out.push(make_target(node, dev, pg_id));
        }
    }

    Ok(out)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::{DriveCaps, FailureDomain, Pool, PoolPolicy};
    use diskio::{DeviceClass, FlushPolicy};
    use std::collections::BTreeMap;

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
}
