//! Cluster topology, pool policies, commands, and deterministic state machine.

use std::collections::BTreeMap;

use diskio::{DeviceClass, FlushPolicy};
use morze_placement::DomainConstraint;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub type NodeId = u64;
pub type DeviceId = u64;
pub type PoolId = u32;
pub type MapEpoch = u64;
pub type PgId = u64;
pub type ChunkId = u128;

#[derive(Serialize, Deserialize)]
#[serde(remote = "DeviceClass")]
enum DeviceClassDef {
    Nvme,
    Zns,
    CmrHdd,
    HmSmr,
}

mod opt_device_class_serde {
    use super::{DeviceClass, DeviceClassDef};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(value: &Option<DeviceClass>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Wrapper<'a>(#[serde(with = "DeviceClassDef")] &'a DeviceClass);
        value.as_ref().map(Wrapper).serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<DeviceClass>, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Wrapper(#[serde(with = "DeviceClassDef")] DeviceClass);
        Ok(Option::<Wrapper>::deserialize(deserializer)?.map(|w| w.0))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "FlushPolicy")]
enum FlushPolicyDef {
    Fsync,
    Delayed { max_ms: u64 },
    None,
    Durable { commit_ms: u64 },
}

/// Ordered hierarchy of failure domain labels (e.g. `[("region", "us-east"), ("rack", "r1")]`).
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FailureDomain(pub Vec<(String, String)>);

impl FailureDomain {
    pub fn domain_at(&self, level: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == level)
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeState {
    Up,
    Draining,
    Down,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeviceState {
    In,
    Out,
    Degraded,
}

/// Per-drive capability descriptor published in `ClusterMap`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriveCaps {
    #[serde(with = "DeviceClassDef")]
    pub device_class: DeviceClass,
    pub alloc_unit_bytes: u64,
    pub lanes: u8,
}

/// RDMA transport type advertised by a device.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RdmaTransport {
    RoceV2,
    InfiniBand,
}

/// Optional RDMA capability descriptor advertised by a device in `ClusterMap`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaCaps {
    pub transport: RdmaTransport,
    pub gid: [u8; 16],
    pub lid: u16,
    pub mtu: u32,
    pub max_mr_bytes: u64,
    pub device_name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceRecord {
    pub device_id: DeviceId,
    pub udp_port: u16,
    pub caps: DriveCaps,
    pub shard_count: u16,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub state: DeviceState,
    #[serde(default)]
    pub rdma: Option<RdmaCaps>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRecord {
    pub node_id: NodeId,
    pub addr: String,
    pub failure_domain: FailureDomain,
    pub state: NodeState,
    pub lease_until_ms: u64,
    pub devices: BTreeMap<DeviceId, DeviceRecord>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProtectionSpec {
    Replicate { n: u8, w: u8 },
    Ec { k: u8, m: u8, stripe_unit: u32 },
}

impl ProtectionSpec {
    pub fn total_shards(&self) -> usize {
        match *self {
            ProtectionSpec::Replicate { n, .. } => n as usize,
            ProtectionSpec::Ec { k, m, .. } => (k as usize) + (m as usize),
        }
    }

    pub fn validate(&self) -> Result<(), MapError> {
        match *self {
            ProtectionSpec::Replicate { n, w } => {
                if n == 0 || w == 0 || w > n {
                    return Err(MapError::InvalidProtection(format!(
                        "replicate requires 1 <= w <= n (got n={n}, w={w})"
                    )));
                }
                Ok(())
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                if k == 0 || m == 0 {
                    return Err(MapError::InvalidProtection(format!(
                        "ec requires k >= 1 and m >= 1 (got k={k}, m={m})"
                    )));
                }
                if stripe_unit == 0 || !stripe_unit.is_power_of_two() {
                    return Err(MapError::InvalidProtection(format!(
                        "ec stripe_unit must be a non-zero power of two (got {stripe_unit})"
                    )));
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolPolicy {
    #[serde(with = "opt_device_class_serde")]
    pub device_class: Option<DeviceClass>,
    pub failure_domain_level: String,
    #[serde(with = "FlushPolicyDef")]
    pub flush_policy: FlushPolicy,
    pub default_protection: ProtectionSpec,
    pub allowed_protections: Vec<ProtectionSpec>,
    pub max_bytes: Option<u64>,
    #[serde(default)]
    pub domain_constraints: Vec<DomainConstraint>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pool {
    pub pool_id: PoolId,
    pub name: String,
    pub policy: PoolPolicy,
    pub pg_count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMap {
    pub cluster_uuid: u128,
    pub map_epoch: MapEpoch,
    pub nodes: BTreeMap<NodeId, NodeRecord>,
    pub pools: BTreeMap<PoolId, Pool>,
    pub acting_overrides: BTreeMap<(PoolId, PgId), Vec<DeviceId>>,
    #[serde(default)]
    pub kv: BTreeMap<String, crate::kv::KvEntry>,
    #[serde(default)]
    pub leases: BTreeMap<String, crate::kv::LeaseRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CnodeCommand {
    RegisterNode {
        node_id: NodeId,
        addr: String,
        failure_domain: FailureDomain,
        devices: Vec<DeviceRecord>,
        lease_until_ms: u64,
    },
    Heartbeat {
        node_id: NodeId,
        lease_until_ms: u64,
        device_used: Vec<(DeviceId, u64)>,
    },
    ExpireLeases {
        now_ms: u64,
    },
    SetNodeState {
        node_id: NodeId,
        state: NodeState,
    },
    SetDeviceState {
        node_id: NodeId,
        device_id: DeviceId,
        state: DeviceState,
    },
    CreatePool {
        pool_id: PoolId,
        name: String,
        policy: PoolPolicy,
        pg_count: u64,
    },
    SetActingOverride {
        pool_id: PoolId,
        pg_id: PgId,
        devices: Vec<DeviceId>,
    },
    ClearActingOverride {
        pool_id: PoolId,
        pg_id: PgId,
    },
    AcquireLease {
        key: String,
        owner: NodeId,
        lease_until_ms: u64,
        now_ms: u64,
    },
    KvTxn {
        compares: Vec<crate::kv::KvCompare>,
        ops: Vec<crate::kv::KvOp>,
    },
    NoOp,
}

#[derive(Debug, Error)]
pub enum MapError {
    #[error("node {0} not found")]
    NodeNotFound(NodeId),
    #[error("device {device_id} not found on node {node_id}")]
    DeviceNotFound {
        node_id: NodeId,
        device_id: DeviceId,
    },
    #[error("pool {0} already exists")]
    PoolExists(PoolId),
    #[error("pool {0} not found")]
    PoolNotFound(PoolId),
    #[error("invalid pg_count {0}: must be a non-zero power of two")]
    InvalidPgCount(u64),
    #[error("invalid protection spec: {0}")]
    InvalidProtection(String),
    #[error("default protection is not in allowed_protections")]
    DefaultProtectionNotAllowed,
    #[error("invalid domain constraint: {0}")]
    InvalidDomainConstraint(String),
    #[error("lease {key:?} held by node {holder} until {until_ms}")]
    LeaseHeld {
        key: String,
        holder: NodeId,
        until_ms: u64,
    },
    #[error("kv transaction failed: {0}")]
    TxnFailed(String),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}

impl ClusterMap {
    pub fn new(cluster_uuid: u128) -> Self {
        Self {
            cluster_uuid,
            map_epoch: 0,
            nodes: BTreeMap::new(),
            pools: BTreeMap::new(),
            acting_overrides: BTreeMap::new(),
            kv: BTreeMap::new(),
            leases: BTreeMap::new(),
        }
    }

    pub fn apply(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, MapError> {
        let mut changed = false;

        match cmd {
            CnodeCommand::RegisterNode {
                node_id,
                addr,
                failure_domain,
                devices,
                lease_until_ms,
            } => {
                if let Some(existing) = self.nodes.get_mut(&node_id) {
                    if existing.addr != addr {
                        existing.addr = addr;
                        changed = true;
                    }
                    if existing.failure_domain != failure_domain {
                        existing.failure_domain = failure_domain;
                        changed = true;
                    }
                    if existing.state == NodeState::Down {
                        existing.state = NodeState::Up;
                        changed = true;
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
                                changed = true;
                            }
                        } else {
                            changed = true;
                        }
                        merged_devices.insert(dev.device_id, dev);
                    }
                    if merged_devices.len() != existing.devices.len() {
                        changed = true;
                    }
                    existing.devices = merged_devices;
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
                    self.nodes.insert(node_id, record);
                    changed = true;
                }
            }
            CnodeCommand::Heartbeat {
                node_id,
                lease_until_ms,
                device_used,
            } => {
                let node = self
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(MapError::NodeNotFound(node_id))?;
                if node.state == NodeState::Down {
                    node.state = NodeState::Up;
                    changed = true;
                }
                node.lease_until_ms = lease_until_ms;
                for (device_id, used_bytes) in device_used {
                    if let Some(dev) = node.devices.get_mut(&device_id) {
                        dev.used_bytes = used_bytes;
                    }
                }
                // Routine heartbeats do NOT bump map_epoch unless state flipped Down -> Up.
            }
            CnodeCommand::ExpireLeases { now_ms } => {
                for node in self.nodes.values_mut() {
                    if node.state == NodeState::Up && node.lease_until_ms <= now_ms {
                        node.state = NodeState::Down;
                        changed = true;
                    }
                }
                if crate::kv::expire_leases(&mut self.leases, now_ms) {
                    changed = true;
                }
            }
            CnodeCommand::SetNodeState { node_id, state } => {
                let node = self
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(MapError::NodeNotFound(node_id))?;
                if node.state != state {
                    node.state = state;
                    changed = true;
                }
            }
            CnodeCommand::SetDeviceState {
                node_id,
                device_id,
                state,
            } => {
                let node = self
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(MapError::NodeNotFound(node_id))?;
                let dev = node
                    .devices
                    .get_mut(&device_id)
                    .ok_or(MapError::DeviceNotFound { node_id, device_id })?;
                if dev.state != state {
                    dev.state = state;
                    changed = true;
                }
            }
            CnodeCommand::CreatePool {
                pool_id,
                name,
                policy,
                pg_count,
            } => {
                if self.pools.contains_key(&pool_id) {
                    return Err(MapError::PoolExists(pool_id));
                }
                if pg_count == 0 || !pg_count.is_power_of_two() {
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
                self.pools.insert(
                    pool_id,
                    Pool {
                        pool_id,
                        name,
                        policy,
                        pg_count,
                    },
                );
                changed = true;
            }
            CnodeCommand::SetActingOverride {
                pool_id,
                pg_id,
                devices,
            } => {
                if !self.pools.contains_key(&pool_id) {
                    return Err(MapError::PoolNotFound(pool_id));
                }
                self.acting_overrides.insert((pool_id, pg_id), devices);
                changed = true;
            }
            CnodeCommand::ClearActingOverride { pool_id, pg_id } => {
                if self.acting_overrides.remove(&(pool_id, pg_id)).is_some() {
                    changed = true;
                }
            }
            CnodeCommand::AcquireLease {
                key,
                owner,
                lease_until_ms,
                now_ms,
            } => {
                // Leases and KV transactions do not alter cluster topology or
                // placement, so they must not bump map_epoch (which fences
                // in-flight snode writes).
                let _ = crate::kv::acquire_lease(
                    &mut self.leases,
                    key,
                    owner,
                    lease_until_ms,
                    now_ms,
                )?;
            }
            CnodeCommand::KvTxn { compares, ops } => {
                let _ = crate::kv::kv_txn(&mut self.kv, &self.leases, compares, ops)?;
            }
            CnodeCommand::NoOp => {}
        }

        if changed {
            self.map_epoch += 1;
        }
        Ok(self.map_epoch)
    }

    pub fn to_json(&self) -> Result<Vec<u8>, MapError> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, MapError> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_device(device_id: DeviceId) -> DeviceRecord {
        DeviceRecord {
            device_id,
            udp_port: 9000 + device_id as u16,
            caps: DriveCaps {
                device_class: DeviceClass::Nvme,
                alloc_unit_bytes: 4 * 1024 * 1024,
                lanes: 4,
            },
            shard_count: 16,
            capacity_bytes: 1024 * 1024 * 1024,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        }
    }

    fn sample_policy() -> PoolPolicy {
        PoolPolicy {
            device_class: Some(DeviceClass::Nvme),
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::None,
            default_protection: ProtectionSpec::Replicate { n: 3, w: 2 },
            allowed_protections: vec![
                ProtectionSpec::Replicate { n: 3, w: 2 },
                ProtectionSpec::Ec {
                    k: 4,
                    m: 2,
                    stripe_unit: 65536,
                },
            ],
            max_bytes: None,
            domain_constraints: Vec::new(),
        }
    }

    #[test]
    fn register_heartbeat_and_lease_expiry() {
        let mut map = ClusterMap::new(42);
        assert_eq!(map.map_epoch, 0);

        let e1 = map
            .apply(CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "127.0.0.1:8000".to_string(),
                failure_domain: FailureDomain(vec![
                    ("region".to_string(), "us-east".to_string()),
                    ("rack".to_string(), "r1".to_string()),
                ]),
                devices: vec![sample_device(10)],
                lease_until_ms: 1000,
            })
            .unwrap();
        assert_eq!(e1, 1);
        assert_eq!(
            map.nodes[&1].failure_domain.domain_at("rack"),
            Some("r1")
        );
        assert_eq!(map.nodes[&1].failure_domain.domain_at("host"), None);

        let e2 = map
            .apply(CnodeCommand::Heartbeat {
                node_id: 1,
                lease_until_ms: 2000,
                device_used: vec![(10, 4096)],
            })
            .unwrap();
        assert_eq!(e2, 1);
        assert_eq!(map.nodes[&1].lease_until_ms, 2000);
        assert_eq!(map.nodes[&1].devices[&10].used_bytes, 4096);

        let e3 = map
            .apply(CnodeCommand::ExpireLeases { now_ms: 1500 })
            .unwrap();
        assert_eq!(e3, 1);
        assert_eq!(map.nodes[&1].state, NodeState::Up);

        let e4 = map
            .apply(CnodeCommand::ExpireLeases { now_ms: 2000 })
            .unwrap();
        assert_eq!(e4, 2);
        assert_eq!(map.nodes[&1].state, NodeState::Down);

        // Expiring again does not bump epoch.
        let e5 = map
            .apply(CnodeCommand::ExpireLeases { now_ms: 3000 })
            .unwrap();
        assert_eq!(e5, 2);
    }

    #[test]
    fn pool_validation_and_acting_overrides() {
        let mut map = ClusterMap::new(7);

        // Non-power-of-two pg_count
        let err = map
            .apply(CnodeCommand::CreatePool {
                pool_id: 1,
                name: "bad".to_string(),
                policy: sample_policy(),
                pg_count: 10,
            })
            .unwrap_err();
        assert!(matches!(err, MapError::InvalidPgCount(10)));

        // Invalid protection spec
        let mut bad_policy = sample_policy();
        bad_policy.default_protection = ProtectionSpec::Replicate { n: 2, w: 3 };
        let err = map
            .apply(CnodeCommand::CreatePool {
                pool_id: 1,
                name: "bad-prot".to_string(),
                policy: bad_policy,
                pg_count: 64,
            })
            .unwrap_err();
        assert!(matches!(err, MapError::InvalidProtection(_)));

        // Default protection not in allowed_protections
        let mut mismatch_policy = sample_policy();
        mismatch_policy.default_protection = ProtectionSpec::Replicate { n: 1, w: 1 };
        let err = map
            .apply(CnodeCommand::CreatePool {
                pool_id: 1,
                name: "mismatch".to_string(),
                policy: mismatch_policy,
                pg_count: 64,
            })
            .unwrap_err();
        assert!(matches!(err, MapError::DefaultProtectionNotAllowed));

        // Valid pool
        let e1 = map
            .apply(CnodeCommand::CreatePool {
                pool_id: 1,
                name: "nvme-main".to_string(),
                policy: sample_policy(),
                pg_count: 64,
            })
            .unwrap();
        assert_eq!(e1, 1);

        let e2 = map
            .apply(CnodeCommand::SetActingOverride {
                pool_id: 1,
                pg_id: 3,
                devices: vec![10, 11, 12],
            })
            .unwrap();
        assert_eq!(e2, 2);
        assert_eq!(map.acting_overrides[&(1, 3)], vec![10, 11, 12]);

        let e3 = map
            .apply(CnodeCommand::ClearActingOverride {
                pool_id: 1,
                pg_id: 3,
            })
            .unwrap();
        assert_eq!(e3, 3);
        assert!(map.acting_overrides.is_empty());

        let e4 = map.apply(CnodeCommand::NoOp).unwrap();
        assert_eq!(e4, 3);
    }

    #[test]
    fn json_roundtrip() {
        let mut map = ClusterMap::new(0xdead_beef);
        map.apply(CnodeCommand::RegisterNode {
            node_id: 1,
            addr: "10.0.0.1:8000".to_string(),
            failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
            devices: vec![sample_device(10)],
            lease_until_ms: 5000,
        })
        .unwrap();
        map.apply(CnodeCommand::CreatePool {
            pool_id: 1,
            name: "p1".to_string(),
            policy: sample_policy(),
            pg_count: 16,
        })
        .unwrap();

        let bytes = map.to_json().unwrap();
        let decoded = ClusterMap::from_json(&bytes).unwrap();
        assert_eq!(decoded, map);
    }

    #[test]
    fn device_record_rdma_serde_roundtrip_and_compat() {
        let mut dev = sample_device(42);
        dev.rdma = Some(RdmaCaps {
            transport: RdmaTransport::RoceV2,
            gid: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
            lid: 0x1234,
            mtu: 4096,
            max_mr_bytes: 16 * 1024 * 1024 * 1024,
            device_name: "mlx5_0".to_string(),
        });
        let encoded = serde_json::to_vec(&dev).unwrap();
        let decoded: DeviceRecord = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, dev);

        // Omit `rdma` field to verify backward compatibility with older JSON.
        let mut val: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        val.as_object_mut().unwrap().remove("rdma");
        let legacy: DeviceRecord = serde_json::from_value(val).unwrap();
        assert_eq!(legacy.rdma, None);
        assert_eq!(legacy.device_id, 42);
    }
}
