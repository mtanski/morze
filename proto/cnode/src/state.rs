//! Combined Raft-replicated control-plane state (`ClusterMap` + KV + leases).
//!
//! `ClusterMap` holds only cluster topology (nodes, devices, pools, acting
//! overrides) and is served on `OP_GET_MAP`. `CnodeState` adds the generic KV
//! store, lease table, and bounded FIFO proposal deduplication table for Raft
//! state-machine execution and snapshots.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::kv::{KvEntry, LeaseRecord};
use crate::map::{
    ClusterMap, CnodeCommand, DeviceState, MapDelta, MapEpoch, MapError, NodeRecord, NodeState,
    Pool,
};

pub use crate::map::MAX_POOL_PG_COUNT;

/// Maximum number of client proposal keys retained for exact-once replay idempotency.
pub const MAX_APPLIED_PROPOSALS: usize = 16_384;

/// Exact-once proposal envelope carrying an optional client idempotency key.
///
/// When both `client_id != 0` and `proposal_seq != 0`, re-applying the same
/// `(client_id, proposal_seq)` returns the original result epoch with no delta
/// and without re-executing `command`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposeEnvelope {
    pub client_id: u128,
    pub proposal_seq: u64,
    pub command: CnodeCommand,
}

fn default_next_counter() -> u64 {
    1
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CnodeState {
    pub map: ClusterMap,
    #[serde(default)]
    pub kv: BTreeMap<String, KvEntry>,
    #[serde(default)]
    pub leases: BTreeMap<String, LeaseRecord>,
    #[serde(default = "default_next_counter")]
    pub next_lease_epoch: u64,
    #[serde(default = "default_next_counter")]
    pub next_kv_version: u64,
    #[serde(default)]
    pub applied_order: VecDeque<(u128, u64)>,
    #[serde(default)]
    pub applied_proposals: BTreeMap<(u128, u64), MapEpoch>,
}

impl CnodeState {
    pub fn new(cluster_uuid: u128) -> Self {
        Self {
            map: ClusterMap::new(cluster_uuid),
            kv: BTreeMap::new(),
            leases: BTreeMap::new(),
            next_lease_epoch: 1,
            next_kv_version: 1,
            applied_order: VecDeque::new(),
            applied_proposals: BTreeMap::new(),
        }
    }

    pub fn from_map(map: ClusterMap) -> Self {
        Self {
            map,
            kv: BTreeMap::new(),
            leases: BTreeMap::new(),
            next_lease_epoch: 1,
            next_kv_version: 1,
            applied_order: VecDeque::new(),
            applied_proposals: BTreeMap::new(),
        }
    }

    /// Look up the result `map_epoch` for a previously applied proposal key.
    pub fn lookup_applied_proposal(&self, client_id: u128, proposal_seq: u64) -> Option<MapEpoch> {
        if client_id == 0 || proposal_seq == 0 {
            return None;
        }
        self.applied_proposals.get(&(client_id, proposal_seq)).copied()
    }

    /// Apply a `ProposeEnvelope`, enforcing exact-once replay idempotency when
    /// `client_id != 0 && proposal_seq != 0`.
    pub fn apply_envelope(
        &mut self,
        env: ProposeEnvelope,
    ) -> Result<(MapEpoch, Option<MapDelta>), MapError> {
        let track = env.client_id != 0 && env.proposal_seq != 0;
        let key = (env.client_id, env.proposal_seq);
        if track {
            if let Some(&epoch) = self.applied_proposals.get(&key) {
                return Ok((epoch, None));
            }
        }
        let (epoch, delta) = self.apply_with_delta(env.command)?;
        if track {
            self.applied_proposals.insert(key, epoch);
            self.applied_order.push_back(key);
            while self.applied_order.len() > MAX_APPLIED_PROPOSALS {
                if let Some(oldest) = self.applied_order.pop_front() {
                    self.applied_proposals.remove(&oldest);
                }
            }
        }
        Ok((epoch, delta))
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
                        existing.down_since_ms = None;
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
                        down_since_ms: None,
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
                    node.down_since_ms = None;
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
            CnodeCommand::ExpireLeases {
                now_ms,
                down_out_grace_ms,
            } => {
                for node in self.map.nodes.values_mut() {
                    let mut node_changed = false;
                    if node.state == NodeState::Up && node.lease_until_ms <= now_ms {
                        node.state = NodeState::Down;
                        node.down_since_ms = Some(now_ms.max(1));
                        node_changed = true;
                    }
                    if down_out_grace_ms > 0
                        && node.state == NodeState::Down
                        && node
                            .down_since_ms
                            .is_some_and(|ds| now_ms.saturating_sub(ds) >= down_out_grace_ms)
                    {
                        for dev in node.devices.values_mut() {
                            if dev.state == DeviceState::In {
                                dev.state = DeviceState::Out;
                                node_changed = true;
                            }
                        }
                    }
                    if node_changed {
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
                    match state {
                        NodeState::Up => node.down_since_ms = None,
                        NodeState::Down => {
                            if node.down_since_ms.is_none() {
                                node.down_since_ms = Some(1);
                            }
                        }
                        NodeState::Draining => {}
                    }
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
                let pool = Pool {
                    pool_id,
                    name,
                    policy,
                    pg_count,
                };
                pool.validate()?;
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
                ttl_ms: _,
            } => {
                // Leases and KV transactions do not alter cluster topology or
                // placement, so they must not bump map_epoch.
                let _ = crate::kv::acquire_lease(
                    &mut self.leases,
                    &mut self.next_lease_epoch,
                    key,
                    owner,
                    lease_until_ms,
                    now_ms,
                )?;
            }
            CnodeCommand::RenewLease {
                key,
                owner,
                expected_epoch,
                lease_until_ms,
                now_ms,
                ttl_ms: _,
            } => {
                let _ = crate::kv::renew_lease(
                    &mut self.leases,
                    key,
                    owner,
                    expected_epoch,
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
            CnodeCommand::KvTxn {
                compares,
                ops,
                now_ms,
            } => {
                // `now_ms` is stamped by the Raft leader at propose time so
                // every replica evaluates lease expiry deterministically.
                let _ = crate::kv::kv_txn(
                    &mut self.kv,
                    &mut self.next_kv_version,
                    &self.leases,
                    compares,
                    ops,
                    now_ms,
                )?;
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
    use crate::kv::{KvCompare, KvOp};
    use crate::map::{PoolPolicy, ProtectionSpec};
    use morze_placement::FlushPolicy;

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

        for bad in [0u64, 3, MAX_POOL_PG_COUNT * 2] {
            let err = state
                .apply(CnodeCommand::CreatePool {
                    pool_id: 2,
                    name: "bad-pg".to_string(),
                    policy: test_policy(),
                    pg_count: bad,
                })
                .expect_err("invalid pg_count must be rejected");
            assert!(matches!(err, MapError::InvalidPgCount(v) if v == bad));
        }
    }

    #[test]
    fn propose_envelope_replay_idempotency() {
        let mut state = CnodeState::new(99);
        let create_env = ProposeEnvelope {
            client_id: 0x1111_2222_3333_4444_5555_6666_7777_8888,
            proposal_seq: 1,
            command: CnodeCommand::CreatePool {
                pool_id: 7,
                name: "data".to_string(),
                policy: test_policy(),
                pg_count: 64,
            },
        };

        let (epoch1, delta1) = state.apply_envelope(create_env.clone()).unwrap();
        assert_eq!(epoch1, 1);
        assert!(delta1.is_some());
        assert_eq!(
            state.lookup_applied_proposal(create_env.client_id, create_env.proposal_seq),
            Some(1)
        );

        // Replay returns original epoch and None delta instead of PoolExists.
        let (epoch_replay, delta_replay) = state.apply_envelope(create_env).unwrap();
        assert_eq!(epoch_replay, 1);
        assert!(delta_replay.is_none());

        // KvTxn with NotExists compare succeeds once and replays cleanly.
        let txn_env = ProposeEnvelope {
            client_id: 0x1111_2222_3333_4444_5555_6666_7777_8888,
            proposal_seq: 2,
            command: CnodeCommand::KvTxn {
                compares: vec![KvCompare::NotExists("k/once".to_string())],
                ops: vec![KvOp::Put {
                    key: "k/once".to_string(),
                    value: b"v1".to_vec(),
                    lease_key: None,
                }],
                now_ms: 0,
            },
        };
        let (txn_ep1, txn_d1) = state.apply_envelope(txn_env.clone()).unwrap();
        assert_eq!(txn_ep1, 1);
        assert!(txn_d1.is_none());
        assert_eq!(state.kv["k/once"].version, 1);

        let (txn_ep2, txn_d2) = state.apply_envelope(txn_env).unwrap();
        assert_eq!(txn_ep2, 1);
        assert!(txn_d2.is_none());
        assert_eq!(state.kv["k/once"].version, 1);

        // Zero client_id or proposal_seq is not tracked.
        let untracked = ProposeEnvelope {
            client_id: 0,
            proposal_seq: 5,
            command: CnodeCommand::NoOp,
        };
        state.apply_envelope(untracked).unwrap();
        assert_eq!(state.lookup_applied_proposal(0, 5), None);
    }

    #[test]
    fn applied_proposals_fifo_eviction_and_snapshot_order() {
        let mut state = CnodeState::new(7);
        for seq in 1..=(MAX_APPLIED_PROPOSALS as u64 + 5) {
            state
                .apply_envelope(ProposeEnvelope {
                    client_id: 42,
                    proposal_seq: seq,
                    command: CnodeCommand::NoOp,
                })
                .unwrap();
        }
        assert_eq!(state.applied_order.len(), MAX_APPLIED_PROPOSALS);
        assert_eq!(state.applied_proposals.len(), MAX_APPLIED_PROPOSALS);

        // Oldest 5 entries were evicted.
        for evicted in 1..=5u64 {
            assert_eq!(state.lookup_applied_proposal(42, evicted), None);
        }
        // Remaining entries starting at 6 are preserved in exact FIFO order.
        assert_eq!(state.applied_order.front(), Some(&(42, 6)));
        assert_eq!(
            state.applied_order.back(),
            Some(&(42, MAX_APPLIED_PROPOSALS as u64 + 5))
        );

        let snap = state.to_capnp_packed();
        let restored = CnodeState::from_capnp_packed(&snap).unwrap();
        assert_eq!(restored.applied_order, state.applied_order);
        assert_eq!(restored.applied_proposals, state.applied_proposals);

        // Next insert after snapshot restore evicts seq 6 on both sides identically.
        let mut state2 = restored;
        state2
            .apply_envelope(ProposeEnvelope {
                client_id: 42,
                proposal_seq: MAX_APPLIED_PROPOSALS as u64 + 6,
                command: CnodeCommand::NoOp,
            })
            .unwrap();
        assert_eq!(state2.lookup_applied_proposal(42, 6), None);
        assert_eq!(state2.applied_order.front(), Some(&(42, 7)));
    }

    fn test_device(device_id: u64) -> crate::map::DeviceRecord {
        crate::map::DeviceRecord {
            device_id,
            udp_port: 9000 + device_id as u16,
            caps: crate::map::DriveCaps {
                device_class: morze_placement::DeviceClass::Nvme,
                alloc_unit_bytes: 4096,
                lanes: 1,
            },
            shard_count: 1,
            capacity_bytes: 1_000_000,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        }
    }

    #[test]
    fn flap_damping_recovery_before_grace_keeps_devices_in() {
        let mut state = CnodeState::new(101);
        state
            .apply(CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "127.0.0.1:9001".to_string(),
                failure_domain: crate::map::FailureDomain::default(),
                devices: vec![test_device(10), test_device(11)],
                lease_until_ms: 1_000,
            })
            .unwrap();

        // Lease expires at 1_000: node goes Down with down_since_ms=1_000, devices remain In.
        let e1 = state
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 1_000,
                down_out_grace_ms: 300_000,
            })
            .unwrap();
        assert_eq!(e1, 2);
        let n = &state.map.nodes[&1];
        assert_eq!(n.state, NodeState::Down);
        assert_eq!(n.down_since_ms, Some(1_000));
        assert_eq!(n.devices[&10].state, DeviceState::In);
        assert_eq!(n.devices[&11].state, DeviceState::In);

        // Before grace expiry (1_000 + 299_999), devices still remain In and epoch does not bump.
        let e2 = state
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 300_999,
                down_out_grace_ms: 300_000,
            })
            .unwrap();
        assert_eq!(e2, 2);
        assert_eq!(state.map.nodes[&1].devices[&10].state, DeviceState::In);

        // Node flaps back via heartbeat before grace expires: clears down_since_ms, devices stay In.
        let e3 = state
            .apply(CnodeCommand::Heartbeat {
                node_id: 1,
                lease_until_ms: 310_000,
                device_used: Vec::new(),
            })
            .unwrap();
        assert_eq!(e3, 3);
        let n = &state.map.nodes[&1];
        assert_eq!(n.state, NodeState::Up);
        assert_eq!(n.down_since_ms, None);
        assert_eq!(n.devices[&10].state, DeviceState::In);
        assert_eq!(n.devices[&11].state, DeviceState::In);

        // Round-trip Cap'n Proto preserves down_since_ms=None.
        let decoded = ClusterMap::from_capnp(&state.map.to_capnp()).unwrap();
        assert_eq!(decoded.nodes[&1].down_since_ms, None);
    }

    #[test]
    fn flap_damping_marks_devices_out_after_grace_and_keeps_out_on_reregister() {
        let mut state = CnodeState::new(102);
        state
            .apply(CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "127.0.0.1:9001".to_string(),
                failure_domain: crate::map::FailureDomain::default(),
                devices: vec![test_device(10)],
                lease_until_ms: 5_000,
            })
            .unwrap();

        // Node expires -> Down with down_since_ms=5_000, device still In.
        let e1 = state
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 5_000,
                down_out_grace_ms: 60_000,
            })
            .unwrap();
        assert_eq!(e1, 2);
        assert_eq!(state.map.nodes[&1].down_since_ms, Some(5_000));
        assert_eq!(state.map.nodes[&1].devices[&10].state, DeviceState::In);

        // Cap'n Proto round-trip preserves down_since_ms=Some(5_000).
        let decoded = ClusterMap::from_capnp(&state.map.to_capnp()).unwrap();
        assert_eq!(decoded.nodes[&1].down_since_ms, Some(5_000));

        // After grace window (5_000 + 60_000), device transitions In -> Out.
        let e2 = state
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 65_000,
                down_out_grace_ms: 60_000,
            })
            .unwrap();
        assert_eq!(e2, 3);
        assert_eq!(state.map.nodes[&1].state, NodeState::Down);
        assert_eq!(state.map.nodes[&1].devices[&10].state, DeviceState::Out);

        // Repeating ExpireLeases does not bump epoch again.
        let e3 = state
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 70_000,
                down_out_grace_ms: 60_000,
            })
            .unwrap();
        assert_eq!(e3, 3);

        // Late re-register clears down_since_ms and brings node Up, but Out stays Out.
        let e4 = state
            .apply(CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "127.0.0.1:9001".to_string(),
                failure_domain: crate::map::FailureDomain::default(),
                devices: vec![test_device(10)],
                lease_until_ms: 100_000,
            })
            .unwrap();
        assert_eq!(e4, 4);
        assert_eq!(state.map.nodes[&1].state, NodeState::Up);
        assert_eq!(state.map.nodes[&1].down_since_ms, None);
        assert_eq!(state.map.nodes[&1].devices[&10].state, DeviceState::Out);
    }
}
