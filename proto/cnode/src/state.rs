//! Combined Raft-replicated control-plane state (`ClusterMap` + KV + leases).
//!
//! `ClusterMap` holds only cluster topology (nodes, devices, pools, acting
//! overrides) and is served on `OP_GET_MAP`. `CnodeState` adds the generic KV
//! store and lease table for Raft state-machine execution and snapshots.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::kv::{KvEntry, LeaseRecord};
use crate::map::{
    ClusterMap, CnodeCommand, DeviceState, MapDelta, MapEpoch, MapError, NodeRecord, NodeState,
    Pool,
};

/// Maximum number of placement groups allowed per pool.
pub const MAX_POOL_PG_COUNT: u64 = 65_536;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CnodeState {
    pub map: ClusterMap,
    #[serde(default)]
    pub kv: BTreeMap<String, KvEntry>,
    #[serde(default)]
    pub leases: BTreeMap<String, LeaseRecord>,
}

impl CnodeState {
    pub fn new(cluster_uuid: u128) -> Self {
        Self {
            map: ClusterMap::new(cluster_uuid),
            kv: BTreeMap::new(),
            leases: BTreeMap::new(),
        }
    }

    pub fn from_map(map: ClusterMap) -> Self {
        Self {
            map,
            kv: BTreeMap::new(),
            leases: BTreeMap::new(),
        }
    }

    pub fn apply(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, MapError> {
        self.apply_with_delta(cmd).map(|(epoch, _)| epoch)
    }

    /// Apply a command to the state machine, returning the new `map_epoch` and
    /// an optional `MapDelta` whenever cluster topology changed.
    pub fn apply_with_delta(
        &mut self,
        cmd: CnodeCommand,
    ) -> Result<(MapEpoch, Option<MapDelta>), MapError> {
        let mut topology_changed = false;
        let mut delta = MapDelta::default();

        match cmd {
            CnodeCommand::RegisterNode {
                node_id,
                addr,
                failure_domain,
                devices,
                lease_until_ms,
            } => {
                if let Some(existing) = self.map.nodes.get_mut(&node_id) {
                    let mut node_changed = false;
                    if existing.addr != addr {
                        existing.addr = addr;
                        node_changed = true;
                    }
                    if existing.failure_domain != failure_domain {
                        existing.failure_domain = failure_domain;
                        node_changed = true;
                    }
                    if existing.state == NodeState::Down {
                        existing.state = NodeState::Up;
                        node_changed = true;
                    }
                    existing.lease_until_ms = lease_until_ms;

                    let mut merged_devices = BTreeMap::new();
                    for mut dev in devices {
                        if let Some(prev) = existing.devices.get(&dev.device_id) {
                            if matches!(prev.state, DeviceState::Out | DeviceState::Degraded) {
                                dev.state = prev.state;
                            }
                            dev.used_bytes = prev.used_bytes;
                            if *prev != dev {
                                node_changed = true;
                            }
                        } else {
                            node_changed = true;
                        }
                        merged_devices.insert(dev.device_id, dev);
                    }
                    if merged_devices.len() != existing.devices.len() {
                        node_changed = true;
                    }
                    existing.devices = merged_devices;
                    if node_changed {
                        topology_changed = true;
                        delta.upsert_nodes.push(existing.clone());
                    }
                } else {
                    let device_map = devices
                        .into_iter()
                        .map(|d| (d.device_id, d))
                        .collect::<BTreeMap<_, _>>();
                    let record = NodeRecord {
                        node_id,
                        addr,
                        failure_domain,
                        state: NodeState::Up,
                        lease_until_ms,
                        devices: device_map,
                    };
                    delta.upsert_nodes.push(record.clone());
                    self.map.nodes.insert(node_id, record);
                    topology_changed = true;
                }
            }
            CnodeCommand::Heartbeat {
                node_id,
                lease_until_ms,
                device_used,
            } => {
                let node = self
                    .map
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(MapError::NodeNotFound(node_id))?;
                let mut node_changed = false;
                if node.state == NodeState::Down {
                    node.state = NodeState::Up;
                    node_changed = true;
                }
                node.lease_until_ms = lease_until_ms;
                for (device_id, used_bytes) in device_used {
                    if let Some(dev) = node.devices.get_mut(&device_id) {
                        dev.used_bytes = used_bytes;
                    }
                }
                if node_changed {
                    topology_changed = true;
                    delta.upsert_nodes.push(node.clone());
                }
                // Routine heartbeats do NOT bump map_epoch unless state flipped Down -> Up.
            }
            CnodeCommand::ExpireLeases { now_ms } => {
                for node in self.map.nodes.values_mut() {
                    if node.state == NodeState::Up && node.lease_until_ms <= now_ms {
                        node.state = NodeState::Down;
                        topology_changed = true;
                        delta.upsert_nodes.push(node.clone());
                    }
                }
                // KV lease expiry does NOT alter cluster topology or placement,
                // so it must NOT bump map_epoch (which fences in-flight snode writes).
                let _ = crate::kv::expire_leases(&mut self.leases, now_ms);
            }
            CnodeCommand::SetNodeState { node_id, state } => {
                let node = self
                    .map
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(MapError::NodeNotFound(node_id))?;
                if node.state != state {
                    node.state = state;
                    topology_changed = true;
                    delta.upsert_nodes.push(node.clone());
                }
            }
            CnodeCommand::SetDeviceState {
                node_id,
                device_id,
                state,
            } => {
                let node = self
                    .map
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(MapError::NodeNotFound(node_id))?;
                let dev = node
                    .devices
                    .get_mut(&device_id)
                    .ok_or(MapError::DeviceNotFound { node_id, device_id })?;
                if dev.state != state {
                    dev.state = state;
                    topology_changed = true;
                    delta.upsert_nodes.push(node.clone());
                }
            }
            CnodeCommand::CreatePool {
                pool_id,
                name,
                policy,
                pg_count,
            } => {
                if self.map.pools.contains_key(&pool_id) {
                    return Err(MapError::PoolExists(pool_id));
                }
                if pg_count == 0
                    || !pg_count.is_power_of_two()
                    || pg_count > MAX_POOL_PG_COUNT
                {
                    return Err(MapError::InvalidPgCount(pg_count));
                }
                policy.default_protection.validate()?;
                for spec in &policy.allowed_protections {
                    spec.validate()?;
                }
                for constraint in &policy.domain_constraints {
                    constraint
                        .validate()
                        .map_err(|e| MapError::InvalidDomainConstraint(e.to_string()))?;
                }
                if !policy.allowed_protections.is_empty()
                    && !policy
                        .allowed_protections
                        .contains(&policy.default_protection)
                {
                    return Err(MapError::DefaultProtectionNotAllowed);
                }
                let pool = Pool {
                    pool_id,
                    name,
                    policy,
                    pg_count,
                };
                delta.upsert_pools.push(pool.clone());
                self.map.pools.insert(pool_id, pool);
                topology_changed = true;
            }
            CnodeCommand::SetActingOverride {
                pool_id,
                pg_id,
                devices,
            } => {
                let pool = self
                    .map
                    .pools
                    .get(&pool_id)
                    .ok_or(MapError::PoolNotFound(pool_id))?;
                if pg_id >= pool.pg_count {
                    return Err(MapError::InvalidPgCount(pg_id));
                }
                for &dev_id in &devices {
                    if !self
                        .map
                        .nodes
                        .values()
                        .any(|n| n.devices.contains_key(&dev_id))
                    {
                        return Err(MapError::DeviceNotFound {
                            node_id: 0,
                            device_id: dev_id,
                        });
                    }
                }
                delta
                    .upsert_acting_overrides
                    .push((pool_id, pg_id, devices.clone()));
                self.map.acting_overrides.insert((pool_id, pg_id), devices);
                topology_changed = true;
            }
            CnodeCommand::ClearActingOverride { pool_id, pg_id } => {
                if self.map.acting_overrides.remove(&(pool_id, pg_id)).is_some() {
                    delta.remove_acting_overrides.push((pool_id, pg_id));
                    topology_changed = true;
                }
            }
            CnodeCommand::AcquireLease {
                key,
                owner,
                lease_until_ms,
                now_ms,
            } => {
                // Leases and KV transactions do not alter cluster topology or
                // placement, so they must not bump map_epoch.
                let _ = crate::kv::acquire_lease(
                    &mut self.leases,
                    key,
                    owner,
                    lease_until_ms,
                    now_ms,
                )?;
            }
            CnodeCommand::ReleaseLease {
                key,
                owner,
                lease_epoch,
            } => {
                let _ = crate::kv::release_lease(&mut self.leases, &key, owner, lease_epoch);
            }
            CnodeCommand::KvTxn { compares, ops } => {
                // `CnodeCommand::KvTxn` has no wall-clock `now_ms` field on the
                // wire, so pass 0 here to keep Raft replica apply deterministic
                // (rejecting released leases with `lease_until_ms == 0`).
                // Leader admission in `cnode` checks `lease_until_ms > now_ms`
                // before proposing into the Raft log.
                let _ = crate::kv::kv_txn(&mut self.kv, &self.leases, compares, ops, 0)?;
            }
            CnodeCommand::NoOp => {}
        }

        if topology_changed {
            delta.from_epoch = self.map.map_epoch;
            self.map.map_epoch += 1;
            delta.to_epoch = self.map.map_epoch;
            Ok((self.map.map_epoch, Some(delta)))
        } else {
            Ok((self.map.map_epoch, None))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::{PoolPolicy, ProtectionSpec};
    use diskio::FlushPolicy;

    fn test_policy() -> PoolPolicy {
        PoolPolicy {
            device_class: None,
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::Fsync,
            default_protection: ProtectionSpec::Replicate { n: 3, w: 2 },
            allowed_protections: vec![ProtectionSpec::Replicate { n: 3, w: 2 }],
            max_bytes: None,
            domain_constraints: Vec::new(),
            is_meta: false,
        }
    }

    #[test]
    fn create_pool_caps_pg_count() {
        let mut state = CnodeState::new(42);
        let ok = state.apply(CnodeCommand::CreatePool {
            pool_id: 1,
            name: "max-pg".to_string(),
            policy: test_policy(),
            pg_count: MAX_POOL_PG_COUNT,
        });
        assert!(ok.is_ok(), "MAX_POOL_PG_COUNT must be allowed");

        let too_large = MAX_POOL_PG_COUNT * 2;
        let err = state
            .apply(CnodeCommand::CreatePool {
                pool_id: 2,
                name: "too-many-pg".to_string(),
                policy: test_policy(),
                pg_count: too_large,
            })
            .expect_err("pg_count above MAX_POOL_PG_COUNT must be rejected");
        assert!(matches!(err, MapError::InvalidPgCount(v) if v == too_large));
    }
}
