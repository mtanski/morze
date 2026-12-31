//! Cluster topology, pool policies, commands, and deterministic state machine.

use std::collections::BTreeMap;

use morze_placement::{DeviceClass, DomainConstraint, FlushPolicy};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub type NodeId = u64;
pub type DeviceId = u64;
pub type PoolId = u32;
pub type MapEpoch = u64;
pub type PgId = u64;
pub type ChunkId = u128;

/// Maximum number of placement groups allowed per pool.
pub const MAX_POOL_PG_COUNT: u64 = 1 << 20;

/// Reserved encoding ID for a pool's `default_protection`.
pub const ENCODING_ID_DEFAULT: u8 = 0;

/// Sentinel encoding ID matching any encoding in filtered PG listings.
pub const ENCODING_ID_ANY: u8 = 0xFF;

/// Validate that a pool `pg_count` is a non-zero power of two within [`MAX_POOL_PG_COUNT`].
pub fn validate_pg_count(pg_count: u64) -> Result<(), MapError> {
    if pg_count == 0 || !pg_count.is_power_of_two() || pg_count > MAX_POOL_PG_COUNT {
        return Err(MapError::InvalidPgCount(pg_count));
    }
    Ok(())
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
    #[serde(default)]
    pub down_since_ms: Option<u64>,
    pub devices: BTreeMap<DeviceId, DeviceRecord>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProtectionSpec {
    Replicate { n: u8, w: u8 },
    Ec { k: u8, m: u8, stripe_unit: u32 },
    UniformLrc {
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    },
}

impl ProtectionSpec {
    pub fn total_shards(&self) -> usize {
        match *self {
            ProtectionSpec::Replicate { n, .. } => n as usize,
            ProtectionSpec::Ec { k, m, .. } => (k as usize) + (m as usize),
            ProtectionSpec::UniformLrc { k, l, g, .. } => {
                (k as usize) + (l as usize) + (g as usize)
            }
        }
    }

    /// Guaranteed minimum simultaneous shard erasures tolerated.
    pub fn guaranteed_tolerance(&self) -> usize {
        match *self {
            ProtectionSpec::Replicate { n, w } => n.saturating_sub(w) as usize,
            ProtectionSpec::Ec { m, .. } => m as usize,
            ProtectionSpec::UniformLrc { l, g, .. } => {
                if l >= 2 {
                    (g as usize) + 1
                } else {
                    g as usize
                }
            }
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
                if (k as u16) + (m as u16) > 255 {
                    return Err(MapError::InvalidProtection(format!(
                        "ec k + m exceeds GF(2^8) limit 255 (got k={k}, m={m})"
                    )));
                }
                if stripe_unit == 0 || !stripe_unit.is_power_of_two() {
                    return Err(MapError::InvalidProtection(format!(
                        "ec stripe_unit must be a non-zero power of two (got {stripe_unit})"
                    )));
                }
                Ok(())
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => {
                if k == 0 || g == 0 {
                    return Err(MapError::InvalidProtection(format!(
                        "ulrc requires k >= 1 and g >= 1 (got k={k}, l={l}, g={g})"
                    )));
                }
                if l < 2 {
                    return Err(MapError::InvalidProtection(format!(
                        "ulrc requires l >= 2 local groups (got k={k}, l={l}, g={g})"
                    )));
                }
                if (k as u16) + (l as u16) + (g as u16) > 255 {
                    return Err(MapError::InvalidProtection(format!(
                        "ulrc k + l + g exceeds GF(2^8) limit 255 (got k={k}, l={l}, g={g})"
                    )));
                }
                if (k as u16) + (g as u16) < (l as u16) {
                    return Err(MapError::InvalidProtection(format!(
                        "ulrc requires k + g >= l (got k={k}, l={l}, g={g})"
                    )));
                }
                if stripe_unit == 0 || !stripe_unit.is_power_of_two() {
                    return Err(MapError::InvalidProtection(format!(
                        "ulrc stripe_unit must be a non-zero power of two (got {stripe_unit})"
                    )));
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolPolicy {
    pub device_class: Option<DeviceClass>,
    pub failure_domain_level: String,
    pub flush_policy: FlushPolicy,
    pub default_protection: ProtectionSpec,
    pub allowed_protections: Vec<ProtectionSpec>,
    pub max_bytes: Option<u64>,
    #[serde(default)]
    pub domain_constraints: Vec<DomainConstraint>,
    #[serde(default)]
    pub is_meta: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pool {
    pub pool_id: PoolId,
    pub name: String,
    pub policy: PoolPolicy,
    pub pg_count: u64,
}

impl Pool {
    /// Return the stable per-pool `encoding_id` (`0` for `default_protection`,
    /// `1..=254` for distinct entries in `allowed_protections` excluding
    /// `default_protection`, preserving order).
    pub fn encoding_id_for(&self, spec: &ProtectionSpec) -> Option<u8> {
        if *spec == self.policy.default_protection {
            return Some(ENCODING_ID_DEFAULT);
        }
        let mut next_id: u8 = 1;
        for (idx, allowed) in self.policy.allowed_protections.iter().enumerate() {
            if *allowed == self.policy.default_protection {
                continue;
            }
            if self.policy.allowed_protections[..idx].contains(allowed) {
                continue;
            }
            if next_id == ENCODING_ID_ANY {
                return None;
            }
            if allowed == spec {
                return Some(next_id);
            }
            next_id += 1;
        }
        None
    }

    /// Resolve a per-pool `encoding_id` back to its [`ProtectionSpec`].
    pub fn protection_for_encoding_id(&self, id: u8) -> Option<ProtectionSpec> {
        if id == ENCODING_ID_DEFAULT {
            return Some(self.policy.default_protection);
        }
        if id == ENCODING_ID_ANY {
            return None;
        }
        let mut next_id: u8 = 1;
        for (idx, allowed) in self.policy.allowed_protections.iter().enumerate() {
            if *allowed == self.policy.default_protection {
                continue;
            }
            if self.policy.allowed_protections[..idx].contains(allowed) {
                continue;
            }
            if next_id == ENCODING_ID_ANY {
                return None;
            }
            if next_id == id {
                return Some(*allowed);
            }
            next_id += 1;
        }
        None
    }

    /// Enumerate all `(encoding_id, ProtectionSpec)` pairs registered on this pool.
    pub fn all_encoding_specs(&self) -> Vec<(u8, ProtectionSpec)> {
        let mut out = vec![(ENCODING_ID_DEFAULT, self.policy.default_protection)];
        let mut next_id: u8 = 1;
        for (idx, allowed) in self.policy.allowed_protections.iter().enumerate() {
            if *allowed == self.policy.default_protection {
                continue;
            }
            if self.policy.allowed_protections[..idx].contains(allowed) {
                continue;
            }
            if next_id == ENCODING_ID_ANY {
                break;
            }
            out.push((next_id, *allowed));
            next_id += 1;
        }
        out
    }

    /// Validate this pool's `pg_count` and policy invariants.
    pub fn validate(&self) -> Result<(), MapError> {
        validate_pg_count(self.pg_count)?;
        self.policy.default_protection.validate()?;
        for spec in &self.policy.allowed_protections {
            spec.validate()?;
        }
        for constraint in &self.policy.domain_constraints {
            constraint
                .validate()
                .map_err(|e| MapError::InvalidDomainConstraint(e.to_string()))?;
        }
        if !self.policy.allowed_protections.is_empty()
            && !self
                .policy
                .allowed_protections
                .contains(&self.policy.default_protection)
        {
            return Err(MapError::DefaultProtectionNotAllowed);
        }
        // Distinct protection count must fit in 0..=254 (0xFF is reserved for ENCODING_ID_ANY).
        let mut distinct = 1usize;
        for (idx, allowed) in self.policy.allowed_protections.iter().enumerate() {
            if *allowed == self.policy.default_protection {
                continue;
            }
            if self.policy.allowed_protections[..idx].contains(allowed) {
                continue;
            }
            distinct += 1;
            if distinct > 255 {
                return Err(MapError::InvalidProtection(
                    "pool exceeds maximum of 255 distinct protection specs (0xFF reserved)"
                        .to_string(),
                ));
            }
        }
        Ok(())
    }
}

mod acting_overrides_serde {
    use super::{DeviceId, PgId, PoolId};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<S>(
        value: &BTreeMap<(PoolId, PgId), Vec<DeviceId>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let items: Vec<(PoolId, PgId, &Vec<DeviceId>)> = value
            .iter()
            .map(|((pool_id, pg_id), devs)| (*pool_id, *pg_id, devs))
            .collect();
        items.serialize(serializer)
    }

    type ActingOverrides = BTreeMap<(PoolId, PgId), Vec<DeviceId>>;

    pub fn deserialize<'de, D>(deserializer: D) -> Result<ActingOverrides, D::Error>
    where
        D: Deserializer<'de>,
    {
        let items = Vec::<(PoolId, PgId, Vec<DeviceId>)>::deserialize(deserializer)?;
        Ok(items
            .into_iter()
            .map(|(pool_id, pg_id, devs)| ((pool_id, pg_id), devs))
            .collect())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMap {
    pub cluster_uuid: u128,
    pub map_epoch: MapEpoch,
    pub nodes: BTreeMap<NodeId, NodeRecord>,
    pub pools: BTreeMap<PoolId, Pool>,
    #[serde(default, with = "acting_overrides_serde")]
    pub acting_overrides: BTreeMap<(PoolId, PgId), Vec<DeviceId>>,
}

/// Incremental topology diff transitioning a `ClusterMap` from `from_epoch`
/// to `to_epoch`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MapDelta {
    pub from_epoch: MapEpoch,
    pub to_epoch: MapEpoch,
    pub upsert_nodes: Vec<NodeRecord>,
    pub upsert_pools: Vec<Pool>,
    pub upsert_acting_overrides: Vec<(PoolId, PgId, Vec<DeviceId>)>,
    pub remove_acting_overrides: Vec<(PoolId, PgId)>,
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
        down_out_grace_ms: u64,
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
        #[serde(default)]
        ttl_ms: u64,
    },
    RenewLease {
        key: String,
        owner: NodeId,
        expected_epoch: u64,
        lease_until_ms: u64,
        now_ms: u64,
        #[serde(default)]
        ttl_ms: u64,
    },
    ReleaseLease {
        key: String,
        owner: NodeId,
        lease_epoch: u64,
    },
    KvTxn {
        compares: Vec<crate::kv::KvCompare>,
        ops: Vec<crate::kv::KvOp>,
        #[serde(default)]
        now_ms: u64,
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
    #[error("invalid pg_count {0}: must be a non-zero power of two <= {MAX_POOL_PG_COUNT}")]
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
    #[error("protobuf decode error: {0}")]
    ProtoDecode(String),
}

impl MapError {
    /// Map this error to a structured `cnode` wire status code.
    pub fn wire_code(&self) -> u16 {
        match self {
            MapError::NodeNotFound(_) => crate::wire::CODE_NODE_NOT_FOUND,
            MapError::DeviceNotFound { .. } => crate::wire::CODE_DEVICE_NOT_FOUND,
            MapError::PoolExists(_) => crate::wire::CODE_POOL_EXISTS,
            MapError::PoolNotFound(_) => crate::wire::CODE_POOL_NOT_FOUND,
            MapError::InvalidPgCount(_)
            | MapError::InvalidProtection(_)
            | MapError::DefaultProtectionNotAllowed
            | MapError::InvalidDomainConstraint(_) => crate::wire::CODE_INVALID_ARG,
            MapError::LeaseHeld { .. } => crate::wire::CODE_LEASE_HELD,
            MapError::TxnFailed(_) => crate::wire::CODE_TXN_FAILED,
            MapError::Serde(_) | MapError::ProtoDecode(_) => crate::wire::CODE_INVALID_REQ,
        }
    }
}

impl ClusterMap {
    pub fn new(cluster_uuid: u128) -> Self {
        Self {
            cluster_uuid,
            map_epoch: 0,
            nodes: BTreeMap::new(),
            pools: BTreeMap::new(),
            acting_overrides: BTreeMap::new(),
        }
    }

    /// Encode this `ClusterMap` into self-contained Cap'n Proto bytes.
    pub fn encode(&self) -> Vec<u8> {
        self.to_capnp()
    }

    /// Decode a `ClusterMap` from self-contained Cap'n Proto bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, MapError> {
        Self::from_capnp(bytes)
    }

    /// Serialize this `ClusterMap` to JSON for CLI/debug output.
    pub fn to_json(&self) -> Result<String, MapError> {
        Ok(serde_json::to_string_pretty(self)?)
    }

    /// Deserialize a `ClusterMap` from JSON for CLI/config input.
    pub fn from_json(s: &str) -> Result<Self, MapError> {
        Ok(serde_json::from_str(s)?)
    }

    pub fn apply(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, MapError> {
        let mut state = crate::state::CnodeState::from_map(std::mem::replace(self, Self::new(0)));
        let res = state.apply(cmd);
        *self = state.map;
        res
    }

    /// Apply a `MapDelta` in place, verifying `delta.from_epoch == self.map_epoch`.
    pub fn apply_delta(&mut self, delta: &MapDelta) -> Result<(), MapError> {
        if delta.from_epoch != self.map_epoch {
            return Err(MapError::ProtoDecode(format!(
                "map delta epoch mismatch: have {}, delta expects {}",
                self.map_epoch, delta.from_epoch
            )));
        }
        for node in &delta.upsert_nodes {
            self.nodes.insert(node.node_id, node.clone());
        }
        for pool in &delta.upsert_pools {
            self.pools.insert(pool.pool_id, pool.clone());
        }
        for key in &delta.remove_acting_overrides {
            self.acting_overrides.remove(key);
        }
        for (pool_id, pg_id, devices) in &delta.upsert_acting_overrides {
            self.acting_overrides
                .insert((*pool_id, *pg_id), devices.clone());
        }
        self.map_epoch = delta.to_epoch;
        Ok(())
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
            is_meta: false,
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
                devices: vec![sample_device(10), sample_device(11)],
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
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 1500,
                down_out_grace_ms: 0,
            })
            .unwrap();
        assert_eq!(e3, 1);
        assert_eq!(map.nodes[&1].state, NodeState::Up);

        let e4 = map
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 2000,
                down_out_grace_ms: 0,
            })
            .unwrap();
        assert_eq!(e4, 2);
        assert_eq!(map.nodes[&1].state, NodeState::Down);

        // Expiring again does not bump epoch.
        let e5 = map
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 3000,
                down_out_grace_ms: 0,
            })
            .unwrap();
        assert_eq!(e5, 2);
    }

    #[test]
    fn pool_validation_and_acting_overrides() {
        let mut map = ClusterMap::new(7);

        // Zero, non-power-of-two, and oversized pg_count
        for bad in [0u64, 10, MAX_POOL_PG_COUNT * 2] {
            let pool = Pool {
                pool_id: 1,
                name: "bad".to_string(),
                policy: sample_policy(),
                pg_count: bad,
            };
            assert!(matches!(pool.validate(), Err(MapError::InvalidPgCount(v)) if v == bad));
            let err = map
                .apply(CnodeCommand::CreatePool {
                    pool_id: 1,
                    name: "bad".to_string(),
                    policy: sample_policy(),
                    pg_count: bad,
                })
                .unwrap_err();
            assert!(matches!(err, MapError::InvalidPgCount(v) if v == bad));
        }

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

        // Register node with devices 10, 11, 12 so acting override validation passes.
        let e0 = map
            .apply(CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "10.0.0.1:8000".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
                devices: vec![sample_device(10), sample_device(11), sample_device(12)],
                lease_until_ms: 5000,
            })
            .unwrap();
        assert_eq!(e0, 1);

        // Valid pool
        let e1 = map
            .apply(CnodeCommand::CreatePool {
                pool_id: 1,
                name: "nvme-main".to_string(),
                policy: sample_policy(),
                pg_count: 64,
            })
            .unwrap();
        assert_eq!(e1, 2);

        let e2 = map
            .apply(CnodeCommand::SetActingOverride {
                pool_id: 1,
                pg_id: 3,
                devices: vec![10, 11, 12],
            })
            .unwrap();
        assert_eq!(e2, 3);
        assert_eq!(map.acting_overrides[&(1, 3)], vec![10, 11, 12]);

        let e3 = map
            .apply(CnodeCommand::ClearActingOverride {
                pool_id: 1,
                pg_id: 3,
            })
            .unwrap();
        assert_eq!(e3, 4);
        assert!(map.acting_overrides.is_empty());

        let e4 = map.apply(CnodeCommand::NoOp).unwrap();
        assert_eq!(e4, 4);
    }

    #[test]
    fn json_roundtrip() {
        let mut map = ClusterMap::new(0xdead_beef);
        map.apply(CnodeCommand::RegisterNode {
            node_id: 1,
            addr: "10.0.0.1:8000".to_string(),
            failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
            devices: vec![sample_device(10), sample_device(11)],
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
        map.apply(CnodeCommand::SetActingOverride {
            pool_id: 1,
            pg_id: 2,
            devices: vec![10, 11],
        })
        .unwrap();

        let bytes = serde_json::to_vec(&map).unwrap();
        let decoded: ClusterMap = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, map);
        assert_eq!(decoded.acting_overrides[&(1, 2)], vec![10, 11]);
    }

    #[test]
    fn device_record_rdma_serde_roundtrip() {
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
    }

    #[test]
    fn cluster_map_binary_encode_decode_and_rejects_corrupt() {
        let mut map = ClusterMap::new(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10);
        map.apply(CnodeCommand::RegisterNode {
            node_id: 1,
            addr: "127.0.0.1:7000".to_string(),
            failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
            devices: vec![sample_device(10)],
            lease_until_ms: 9000,
        })
        .unwrap();
        let bytes = map.encode();
        let decoded = ClusterMap::decode(&bytes).unwrap();
        assert_eq!(decoded, map);

        let json = map.to_json().unwrap();
        assert_eq!(ClusterMap::from_json(&json).unwrap(), map);

        assert!(ClusterMap::decode(&[]).is_err());
        assert!(ClusterMap::decode(b"not-a-cluster-map").is_err());
    }

    #[test]
    fn pool_encoding_id_mapping_and_limit() {
        let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
        let ec = ProtectionSpec::Ec {
            k: 4,
            m: 2,
            stripe_unit: 4096,
        };
        let ulrc = ProtectionSpec::UniformLrc {
            k: 3,
            l: 2,
            g: 1,
            stripe_unit: 4096,
        };
        let other = ProtectionSpec::Replicate { n: 2, w: 1 };

        // Order preserves distinct non-default entries even when default appears in the middle.
        let pool = Pool {
            pool_id: 1,
            name: "mixed".to_string(),
            pg_count: 64,
            policy: PoolPolicy {
                device_class: Some(DeviceClass::Nvme),
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::None,
                default_protection: rep,
                allowed_protections: vec![ec, rep, ec, ulrc, ulrc],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
        };
        pool.validate().unwrap();
        assert_eq!(pool.encoding_id_for(&rep), Some(ENCODING_ID_DEFAULT));
        assert_eq!(pool.encoding_id_for(&ec), Some(1));
        assert_eq!(pool.encoding_id_for(&ulrc), Some(2));
        assert_eq!(pool.encoding_id_for(&other), None);
        assert_eq!(pool.protection_for_encoding_id(0), Some(rep));
        assert_eq!(pool.protection_for_encoding_id(1), Some(ec));
        assert_eq!(pool.protection_for_encoding_id(2), Some(ulrc));
        assert_eq!(pool.protection_for_encoding_id(3), None);
        assert_eq!(pool.protection_for_encoding_id(ENCODING_ID_ANY), None);
        assert_eq!(
            pool.all_encoding_specs(),
            vec![(0, rep), (1, ec), (2, ulrc)]
        );

        // Exactly 255 distinct protections (ids 0..=254) succeeds.
        let mut allowed_255 = Vec::with_capacity(255);
        for i in 0..255u32 {
            let su = 1u32 << (i % 20);
            let k = ((i / 20) + 1) as u8;
            allowed_255.push(ProtectionSpec::Ec {
                k,
                m: 1,
                stripe_unit: su,
            });
        }
        let pool_ok = Pool {
            pool_id: 2,
            name: "max-255".to_string(),
            pg_count: 64,
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::None,
                default_protection: allowed_255[0],
                allowed_protections: allowed_255.clone(),
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
        };
        pool_ok.validate().unwrap();
        assert_eq!(pool_ok.all_encoding_specs().len(), 255);
        assert_eq!(pool_ok.encoding_id_for(&allowed_255[254]), Some(254));
        assert_eq!(
            pool_ok.protection_for_encoding_id(254),
            Some(allowed_255[254])
        );

        // 256 distinct protections must be rejected (0xFF is reserved for ENCODING_ID_ANY).
        let mut allowed_256 = allowed_255;
        allowed_256.push(ProtectionSpec::Replicate { n: 1, w: 1 });
        let pool_too_many = Pool {
            pool_id: 3,
            name: "too-many".to_string(),
            pg_count: 64,
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::None,
                default_protection: allowed_256[0],
                allowed_protections: allowed_256,
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
        };
        assert!(matches!(
            pool_too_many.validate(),
            Err(MapError::InvalidProtection(_))
        ));
    }

    #[test]
    fn device_class_and_flush_policy_json_format() {
        for (val, expected) in [
            (DeviceClass::Nvme, r#""Nvme""#),
            (DeviceClass::Zns, r#""Zns""#),
            (DeviceClass::CmrHdd, r#""CmrHdd""#),
            (DeviceClass::HmSmr, r#""HmSmr""#),
        ] {
            let s = serde_json::to_string(&val).unwrap();
            assert_eq!(s, expected);
            assert_eq!(serde_json::from_str::<DeviceClass>(&s).unwrap(), val);
            let caps = DriveCaps {
                device_class: val,
                alloc_unit_bytes: 4096,
                lanes: 1,
            };
            let caps_json = serde_json::to_string(&caps).unwrap();
            assert_eq!(
                caps_json,
                format!(r#"{{"device_class":{expected},"alloc_unit_bytes":4096,"lanes":1}}"#)
            );
            assert_eq!(serde_json::from_str::<DriveCaps>(&caps_json).unwrap(), caps);
        }

        for (val, expected) in [
            (FlushPolicy::Fsync, r#""Fsync""#),
            (
                FlushPolicy::Delayed { max_ms: 50 },
                r#"{"Delayed":{"max_ms":50}}"#,
            ),
            (FlushPolicy::None, r#""None""#),
            (
                FlushPolicy::Durable { commit_ms: 10 },
                r#"{"Durable":{"commit_ms":10}}"#,
            ),
        ] {
            let s = serde_json::to_string(&val).unwrap();
            assert_eq!(s, expected);
            assert_eq!(serde_json::from_str::<FlushPolicy>(&s).unwrap(), val);
        }

        let mut policy = sample_policy();
        policy.device_class = None;
        policy.flush_policy = FlushPolicy::Durable { commit_ms: 10 };
        let pj = serde_json::to_string(&policy).unwrap();
        assert!(pj.contains(r#""device_class":null"#));
        assert!(pj.contains(r#""flush_policy":{"Durable":{"commit_ms":10}}"#));
        assert_eq!(serde_json::from_str::<PoolPolicy>(&pj).unwrap(), policy);
    }
}
