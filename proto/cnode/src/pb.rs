//! Protobuf (`prost`) wire and snapshot schema for `cnode`.
//!
//! Avoids a `protoc` / `build.rs` dependency by defining the message structs
//! directly with `#[derive(prost::Message)]` and `#[derive(prost::Oneof)]`.

use std::collections::BTreeMap;

use diskio::{DeviceClass, FlushPolicy};
use morze_placement::DomainConstraint;
use prost::Message;

use crate::kv::{KvCompare, KvEntry, KvOp, LeaseRecord};
use crate::map::{
    ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain, MapError,
    NodeRecord, NodeState, Pool, PoolPolicy, ProtectionSpec, RdmaCaps, RdmaTransport,
};
use crate::state::CnodeState;
use crate::wire::{CnodeStatus, ConfChangeReq, MORZE_PROTOCOL_VERSION};

fn proto_err(msg: impl Into<String>) -> MapError {
    MapError::ProtoDecode(msg.into())
}

// ---------------------------------------------------------------------------
// Primitive / nested messages
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
struct FailureDomainEntryPb {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, Message)]
struct DriveCapsPb {
    #[prost(uint32, tag = "1")]
    device_class: u32,
    #[prost(uint64, tag = "2")]
    alloc_unit_bytes: u64,
    #[prost(uint32, tag = "3")]
    lanes: u32,
}

#[derive(Clone, PartialEq, Message)]
struct RdmaCapsPb {
    #[prost(uint32, tag = "1")]
    transport: u32,
    #[prost(bytes = "vec", tag = "2")]
    gid: Vec<u8>,
    #[prost(uint32, tag = "3")]
    lid: u32,
    #[prost(uint32, tag = "4")]
    mtu: u32,
    #[prost(uint64, tag = "5")]
    max_mr_bytes: u64,
    #[prost(string, tag = "6")]
    device_name: String,
}

#[derive(Clone, PartialEq, Message)]
struct DeviceRecordPb {
    #[prost(uint64, tag = "1")]
    device_id: u64,
    #[prost(uint32, tag = "2")]
    udp_port: u32,
    #[prost(message, optional, tag = "3")]
    caps: Option<DriveCapsPb>,
    #[prost(uint32, tag = "4")]
    shard_count: u32,
    #[prost(uint64, tag = "5")]
    capacity_bytes: u64,
    #[prost(uint64, tag = "6")]
    used_bytes: u64,
    #[prost(uint32, tag = "7")]
    state: u32,
    #[prost(message, optional, tag = "8")]
    rdma: Option<RdmaCapsPb>,
}

#[derive(Clone, PartialEq, Message)]
struct NodeRecordPb {
    #[prost(uint64, tag = "1")]
    node_id: u64,
    #[prost(string, tag = "2")]
    addr: String,
    #[prost(message, repeated, tag = "3")]
    failure_domain: Vec<FailureDomainEntryPb>,
    #[prost(uint32, tag = "4")]
    state: u32,
    #[prost(uint64, tag = "5")]
    lease_until_ms: u64,
    #[prost(message, repeated, tag = "6")]
    devices: Vec<DeviceRecordPb>,
}

#[derive(Clone, PartialEq, Message)]
struct FlushPolicyPb {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint64, tag = "2")]
    param_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ProtectionSpecPb {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint32, tag = "2")]
    n_or_k: u32,
    #[prost(uint32, tag = "3")]
    w_or_m: u32,
    #[prost(uint32, tag = "4")]
    stripe_unit: u32,
}

#[derive(Clone, PartialEq, Message)]
struct DomainConstraintPb {
    #[prost(string, tag = "1")]
    dimension: String,
    #[prost(uint64, tag = "2")]
    max_per_domain: u64,
}

#[derive(Clone, PartialEq, Message)]
struct PoolPolicyPb {
    #[prost(uint32, optional, tag = "1")]
    device_class: Option<u32>,
    #[prost(string, tag = "2")]
    failure_domain_level: String,
    #[prost(message, optional, tag = "3")]
    flush_policy: Option<FlushPolicyPb>,
    #[prost(message, optional, tag = "4")]
    default_protection: Option<ProtectionSpecPb>,
    #[prost(message, repeated, tag = "5")]
    allowed_protections: Vec<ProtectionSpecPb>,
    #[prost(uint64, optional, tag = "6")]
    max_bytes: Option<u64>,
    #[prost(message, repeated, tag = "7")]
    domain_constraints: Vec<DomainConstraintPb>,
    #[prost(bool, tag = "8")]
    is_meta: bool,
}

#[derive(Clone, PartialEq, Message)]
struct PoolPb {
    #[prost(uint32, tag = "1")]
    pool_id: u32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(message, optional, tag = "3")]
    policy: Option<PoolPolicyPb>,
    #[prost(uint64, tag = "4")]
    pg_count: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ActingOverridePb {
    #[prost(uint32, tag = "1")]
    pool_id: u32,
    #[prost(uint64, tag = "2")]
    pg_id: u64,
    #[prost(uint64, repeated, tag = "3")]
    devices: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct ClusterMapPb {
    #[prost(bytes = "vec", tag = "1")]
    cluster_uuid: Vec<u8>,
    #[prost(uint64, tag = "2")]
    map_epoch: u64,
    #[prost(message, repeated, tag = "3")]
    nodes: Vec<NodeRecordPb>,
    #[prost(message, repeated, tag = "4")]
    pools: Vec<PoolPb>,
    #[prost(message, repeated, tag = "5")]
    acting_overrides: Vec<ActingOverridePb>,
}

#[derive(Clone, PartialEq, Message)]
pub struct KvEntryPb {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(bytes = "vec", tag = "2")]
    pub value: Vec<u8>,
    #[prost(uint64, tag = "3")]
    pub version: u64,
    #[prost(string, optional, tag = "4")]
    pub lease_key: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct LeaseRecordPb {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(uint64, optional, tag = "2")]
    pub owner: Option<u64>,
    #[prost(uint64, tag = "3")]
    pub lease_epoch: u64,
    #[prost(uint64, tag = "4")]
    pub lease_until_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CnodeStatePb {
    #[prost(message, optional, tag = "1")]
    map: Option<ClusterMapPb>,
    #[prost(message, repeated, tag = "2")]
    kv: Vec<KvEntryPb>,
    #[prost(message, repeated, tag = "3")]
    leases: Vec<LeaseRecordPb>,
}

// ---------------------------------------------------------------------------
// CnodeCommand
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
struct DeviceUsedPb {
    #[prost(uint64, tag = "1")]
    device_id: u64,
    #[prost(uint64, tag = "2")]
    used_bytes: u64,
}

#[derive(Clone, PartialEq, Message)]
struct KvComparePb {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(string, tag = "2")]
    key: String,
    #[prost(uint64, tag = "3")]
    version_or_epoch: u64,
}

#[derive(Clone, PartialEq, Message)]
struct KvOpPb {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(string, tag = "2")]
    key: String,
    #[prost(bytes = "vec", tag = "3")]
    value: Vec<u8>,
    #[prost(string, optional, tag = "4")]
    lease_key: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct RegisterNodeCmdPb {
    #[prost(uint64, tag = "1")]
    node_id: u64,
    #[prost(string, tag = "2")]
    addr: String,
    #[prost(message, repeated, tag = "3")]
    failure_domain: Vec<FailureDomainEntryPb>,
    #[prost(message, repeated, tag = "4")]
    devices: Vec<DeviceRecordPb>,
    #[prost(uint64, tag = "5")]
    lease_until_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct HeartbeatCmdPb {
    #[prost(uint64, tag = "1")]
    node_id: u64,
    #[prost(uint64, tag = "2")]
    lease_until_ms: u64,
    #[prost(message, repeated, tag = "3")]
    device_used: Vec<DeviceUsedPb>,
}

#[derive(Clone, PartialEq, Message)]
struct ExpireLeasesCmdPb {
    #[prost(uint64, tag = "1")]
    now_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct SetNodeStateCmdPb {
    #[prost(uint64, tag = "1")]
    node_id: u64,
    #[prost(uint32, tag = "2")]
    state: u32,
}

#[derive(Clone, PartialEq, Message)]
struct SetDeviceStateCmdPb {
    #[prost(uint64, tag = "1")]
    node_id: u64,
    #[prost(uint64, tag = "2")]
    device_id: u64,
    #[prost(uint32, tag = "3")]
    state: u32,
}

#[derive(Clone, PartialEq, Message)]
struct CreatePoolCmdPb {
    #[prost(uint32, tag = "1")]
    pool_id: u32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(message, optional, tag = "3")]
    policy: Option<PoolPolicyPb>,
    #[prost(uint64, tag = "4")]
    pg_count: u64,
}

#[derive(Clone, PartialEq, Message)]
struct SetActingOverrideCmdPb {
    #[prost(uint32, tag = "1")]
    pool_id: u32,
    #[prost(uint64, tag = "2")]
    pg_id: u64,
    #[prost(uint64, repeated, tag = "3")]
    devices: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct ClearActingOverrideCmdPb {
    #[prost(uint32, tag = "1")]
    pool_id: u32,
    #[prost(uint64, tag = "2")]
    pg_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct AcquireLeaseCmdPb {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(uint64, tag = "2")]
    owner: u64,
    #[prost(uint64, tag = "3")]
    lease_until_ms: u64,
    #[prost(uint64, tag = "4")]
    now_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ReleaseLeaseCmdPb {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(uint64, tag = "2")]
    owner: u64,
    #[prost(uint64, tag = "3")]
    lease_epoch: u64,
}

#[derive(Clone, PartialEq, Message)]
struct KvTxnCmdPb {
    #[prost(message, repeated, tag = "1")]
    compares: Vec<KvComparePb>,
    #[prost(message, repeated, tag = "2")]
    ops: Vec<KvOpPb>,
}

#[derive(Clone, PartialEq, Message)]
struct NoOpCmdPb {}

#[derive(Clone, PartialEq, prost::Oneof)]
enum CnodeCommandOneofPb {
    #[prost(message, tag = "1")]
    RegisterNode(RegisterNodeCmdPb),
    #[prost(message, tag = "2")]
    Heartbeat(HeartbeatCmdPb),
    #[prost(message, tag = "3")]
    ExpireLeases(ExpireLeasesCmdPb),
    #[prost(message, tag = "4")]
    SetNodeState(SetNodeStateCmdPb),
    #[prost(message, tag = "5")]
    SetDeviceState(SetDeviceStateCmdPb),
    #[prost(message, tag = "6")]
    CreatePool(CreatePoolCmdPb),
    #[prost(message, tag = "7")]
    SetActingOverride(SetActingOverrideCmdPb),
    #[prost(message, tag = "8")]
    ClearActingOverride(ClearActingOverrideCmdPb),
    #[prost(message, tag = "9")]
    AcquireLease(AcquireLeaseCmdPb),
    #[prost(message, tag = "10")]
    ReleaseLease(ReleaseLeaseCmdPb),
    #[prost(message, tag = "11")]
    KvTxn(KvTxnCmdPb),
    #[prost(message, tag = "12")]
    NoOp(NoOpCmdPb),
}

#[derive(Clone, PartialEq, Message)]
struct CnodeCommandPb {
    #[prost(oneof = "CnodeCommandOneofPb", tags = "1,2,3,4,5,6,7,8,9,10,11,12")]
    cmd: Option<CnodeCommandOneofPb>,
}

// ---------------------------------------------------------------------------
// Wire RPC messages (public)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct GetMapReq {
    #[prost(uint64, tag = "1")]
    pub since_epoch: u64,
}

impl GetMapReq {
    pub fn to_proto(&self) -> Vec<u8> {
        self.encode_to_vec()
    }
    pub fn from_proto(bytes: &[u8]) -> Result<Self, MapError> {
        Self::decode(bytes).map_err(|e| proto_err(e.to_string()))
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct KvGetReq {
    #[prost(string, tag = "1")]
    pub key: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct KvGetResp {
    #[prost(message, optional, tag = "1")]
    pub entry: Option<KvEntryPb>,
}

#[derive(Clone, PartialEq, Message)]
pub struct KvListReq {
    #[prost(string, tag = "1")]
    pub prefix: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct KvListResp {
    #[prost(message, repeated, tag = "1")]
    pub entries: Vec<KvEntryPb>,
}

#[derive(Clone, PartialEq, Message)]
pub struct LeaseGetReq {
    #[prost(string, tag = "1")]
    pub key: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct LeaseGetResp {
    #[prost(message, optional, tag = "1")]
    pub record: Option<LeaseRecordPb>,
}

#[derive(Clone, PartialEq, Message)]
pub struct LeaseListReq {
    #[prost(string, tag = "1")]
    pub prefix: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct LeaseListResp {
    #[prost(message, repeated, tag = "1")]
    pub records: Vec<LeaseRecordPb>,
}

macro_rules! impl_rpc_proto {
    ($($ty:ty),* $(,)?) => {
        $(
            impl $ty {
                pub fn to_proto(&self) -> Vec<u8> {
                    self.encode_to_vec()
                }
                pub fn from_proto(bytes: &[u8]) -> Result<Self, MapError> {
                    Self::decode(bytes).map_err(|e| proto_err(e.to_string()))
                }
            }
        )*
    };
}

impl_rpc_proto!(
    KvGetReq,
    KvGetResp,
    KvListReq,
    KvListResp,
    LeaseGetReq,
    LeaseGetResp,
    LeaseListReq,
    LeaseListResp,
);

impl KvEntryPb {
    pub fn from_entry(key: String, e: &KvEntry) -> Self {
        Self {
            key,
            value: e.value.clone(),
            version: e.version,
            lease_key: e.lease_key.clone(),
        }
    }
    pub fn into_kv(self) -> (String, KvEntry) {
        (
            self.key,
            KvEntry {
                value: self.value,
                version: self.version,
                lease_key: self.lease_key,
            },
        )
    }
}

impl LeaseRecordPb {
    pub fn from_record(r: &LeaseRecord) -> Self {
        Self {
            key: r.key.clone(),
            owner: r.owner,
            lease_epoch: r.lease_epoch,
            lease_until_ms: r.lease_until_ms,
        }
    }
    pub fn into_record(self) -> LeaseRecord {
        LeaseRecord {
            key: self.key,
            owner: self.owner,
            lease_epoch: self.lease_epoch,
            lease_until_ms: self.lease_until_ms,
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct CnodeStatusPb {
    #[prost(uint64, tag = "1")]
    node_id: u64,
    #[prost(string, tag = "2")]
    role: String,
    #[prost(uint64, tag = "3")]
    leader_id: u64,
    #[prost(string, optional, tag = "4")]
    leader_addr: Option<String>,
    #[prost(uint64, tag = "5")]
    term: u64,
    #[prost(uint64, tag = "6")]
    commit_index: u64,
    #[prost(uint64, tag = "7")]
    applied_index: u64,
    #[prost(uint64, tag = "8")]
    map_epoch: u64,
    #[prost(uint64, tag = "9")]
    nodes: u64,
    #[prost(uint64, tag = "10")]
    pools: u64,
    #[prost(uint32, tag = "11")]
    protocol_version: u32,
}

#[derive(Clone, PartialEq, Message)]
struct AddVoterPb {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(string, tag = "2")]
    addr: String,
}

#[derive(Clone, PartialEq, Message)]
struct RemoveVoterPb {
    #[prost(uint64, tag = "1")]
    id: u64,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum ConfChangeOneofPb {
    #[prost(message, tag = "1")]
    AddVoter(AddVoterPb),
    #[prost(message, tag = "2")]
    RemoveVoter(RemoveVoterPb),
}

#[derive(Clone, PartialEq, Message)]
struct ConfChangeReqPb {
    #[prost(oneof = "ConfChangeOneofPb", tags = "1,2")]
    req: Option<ConfChangeOneofPb>,
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

fn dev_class_to_u32(c: DeviceClass) -> u32 {
    match c {
        DeviceClass::Nvme => 0,
        DeviceClass::Zns => 1,
        DeviceClass::CmrHdd => 2,
        DeviceClass::HmSmr => 3,
    }
}

fn dev_class_from_u32(v: u32) -> Result<DeviceClass, MapError> {
    match v {
        0 => Ok(DeviceClass::Nvme),
        1 => Ok(DeviceClass::Zns),
        2 => Ok(DeviceClass::CmrHdd),
        3 => Ok(DeviceClass::HmSmr),
        _ => Err(proto_err(format!("unknown DeviceClass {v}"))),
    }
}

fn node_state_to_u32(s: NodeState) -> u32 {
    match s {
        NodeState::Up => 0,
        NodeState::Draining => 1,
        NodeState::Down => 2,
    }
}

fn node_state_from_u32(v: u32) -> Result<NodeState, MapError> {
    match v {
        0 => Ok(NodeState::Up),
        1 => Ok(NodeState::Draining),
        2 => Ok(NodeState::Down),
        _ => Err(proto_err(format!("unknown NodeState {v}"))),
    }
}

fn dev_state_to_u32(s: DeviceState) -> u32 {
    match s {
        DeviceState::In => 0,
        DeviceState::Out => 1,
        DeviceState::Degraded => 2,
    }
}

fn dev_state_from_u32(v: u32) -> Result<DeviceState, MapError> {
    match v {
        0 => Ok(DeviceState::In),
        1 => Ok(DeviceState::Out),
        2 => Ok(DeviceState::Degraded),
        _ => Err(proto_err(format!("unknown DeviceState {v}"))),
    }
}

fn rdma_transport_to_u32(t: RdmaTransport) -> u32 {
    match t {
        RdmaTransport::RoceV2 => 0,
        RdmaTransport::InfiniBand => 1,
    }
}

fn rdma_transport_from_u32(v: u32) -> Result<RdmaTransport, MapError> {
    match v {
        0 => Ok(RdmaTransport::RoceV2),
        1 => Ok(RdmaTransport::InfiniBand),
        _ => Err(proto_err(format!("unknown RdmaTransport {v}"))),
    }
}

fn fd_to_pb(fd: &FailureDomain) -> Vec<FailureDomainEntryPb> {
    fd.0.iter()
        .map(|(k, v)| FailureDomainEntryPb {
            key: k.clone(),
            value: v.clone(),
        })
        .collect()
}

fn fd_from_pb(entries: Vec<FailureDomainEntryPb>) -> FailureDomain {
    FailureDomain(entries.into_iter().map(|e| (e.key, e.value)).collect())
}

fn flush_to_pb(f: FlushPolicy) -> FlushPolicyPb {
    match f {
        FlushPolicy::Fsync => FlushPolicyPb { kind: 0, param_ms: 0 },
        FlushPolicy::Delayed { max_ms } => FlushPolicyPb {
            kind: 1,
            param_ms: max_ms,
        },
        FlushPolicy::None => FlushPolicyPb { kind: 2, param_ms: 0 },
        FlushPolicy::Durable { commit_ms } => FlushPolicyPb {
            kind: 3,
            param_ms: commit_ms,
        },
    }
}

fn flush_from_pb(p: FlushPolicyPb) -> Result<FlushPolicy, MapError> {
    match p.kind {
        0 => Ok(FlushPolicy::Fsync),
        1 => Ok(FlushPolicy::Delayed { max_ms: p.param_ms }),
        2 => Ok(FlushPolicy::None),
        3 => Ok(FlushPolicy::Durable {
            commit_ms: p.param_ms,
        }),
        _ => Err(proto_err(format!("unknown FlushPolicy {}", p.kind))),
    }
}

fn prot_to_pb(p: ProtectionSpec) -> ProtectionSpecPb {
    match p {
        ProtectionSpec::Replicate { n, w } => ProtectionSpecPb {
            kind: 0,
            n_or_k: n as u32,
            w_or_m: w as u32,
            stripe_unit: 0,
        },
        ProtectionSpec::Ec { k, m, stripe_unit } => ProtectionSpecPb {
            kind: 1,
            n_or_k: k as u32,
            w_or_m: m as u32,
            stripe_unit,
        },
    }
}

fn prot_from_pb(p: ProtectionSpecPb) -> Result<ProtectionSpec, MapError> {
    match p.kind {
        0 => Ok(ProtectionSpec::Replicate {
            n: p.n_or_k as u8,
            w: p.w_or_m as u8,
        }),
        1 => Ok(ProtectionSpec::Ec {
            k: p.n_or_k as u8,
            m: p.w_or_m as u8,
            stripe_unit: p.stripe_unit,
        }),
        _ => Err(proto_err(format!("unknown ProtectionSpec {}", p.kind))),
    }
}

fn dev_to_pb(d: &DeviceRecord) -> DeviceRecordPb {
    DeviceRecordPb {
        device_id: d.device_id,
        udp_port: d.udp_port as u32,
        caps: Some(DriveCapsPb {
            device_class: dev_class_to_u32(d.caps.device_class),
            alloc_unit_bytes: d.caps.alloc_unit_bytes,
            lanes: d.caps.lanes as u32,
        }),
        shard_count: d.shard_count as u32,
        capacity_bytes: d.capacity_bytes,
        used_bytes: d.used_bytes,
        state: dev_state_to_u32(d.state),
        rdma: d.rdma.as_ref().map(|r| RdmaCapsPb {
            transport: rdma_transport_to_u32(r.transport),
            gid: r.gid.to_vec(),
            lid: r.lid as u32,
            mtu: r.mtu,
            max_mr_bytes: r.max_mr_bytes,
            device_name: r.device_name.clone(),
        }),
    }
}

fn dev_from_pb(p: DeviceRecordPb) -> Result<DeviceRecord, MapError> {
    let caps = p
        .caps
        .ok_or_else(|| proto_err("DeviceRecord missing caps"))?;
    let rdma = match p.rdma {
        Some(r) => {
            let gid: [u8; 16] = r
                .gid
                .try_into()
                .map_err(|_| proto_err("RdmaCaps.gid must be 16 bytes"))?;
            Some(RdmaCaps {
                transport: rdma_transport_from_u32(r.transport)?,
                gid,
                lid: r.lid as u16,
                mtu: r.mtu,
                max_mr_bytes: r.max_mr_bytes,
                device_name: r.device_name,
            })
        }
        None => None,
    };
    Ok(DeviceRecord {
        device_id: p.device_id,
        udp_port: p.udp_port as u16,
        caps: DriveCaps {
            device_class: dev_class_from_u32(caps.device_class)?,
            alloc_unit_bytes: caps.alloc_unit_bytes,
            lanes: caps.lanes as u8,
        },
        shard_count: p.shard_count as u16,
        capacity_bytes: p.capacity_bytes,
        used_bytes: p.used_bytes,
        state: dev_state_from_u32(p.state)?,
        rdma,
    })
}

fn policy_to_pb(p: &PoolPolicy) -> PoolPolicyPb {
    PoolPolicyPb {
        device_class: p.device_class.map(dev_class_to_u32),
        failure_domain_level: p.failure_domain_level.clone(),
        flush_policy: Some(flush_to_pb(p.flush_policy)),
        default_protection: Some(prot_to_pb(p.default_protection)),
        allowed_protections: p.allowed_protections.iter().copied().map(prot_to_pb).collect(),
        max_bytes: p.max_bytes,
        domain_constraints: p
            .domain_constraints
            .iter()
            .map(|c| DomainConstraintPb {
                dimension: c.dimension.clone(),
                max_per_domain: c.max_per_domain as u64,
            })
            .collect(),
        is_meta: p.is_meta,
    }
}

fn policy_from_pb(p: PoolPolicyPb) -> Result<PoolPolicy, MapError> {
    let device_class = match p.device_class {
        Some(v) => Some(dev_class_from_u32(v)?),
        None => None,
    };
    let flush_policy = flush_from_pb(
        p.flush_policy
            .ok_or_else(|| proto_err("PoolPolicy missing flush_policy"))?,
    )?;
    let default_protection = prot_from_pb(
        p.default_protection
            .ok_or_else(|| proto_err("PoolPolicy missing default_protection"))?,
    )?;
    let mut allowed_protections = Vec::with_capacity(p.allowed_protections.len());
    for ap in p.allowed_protections {
        allowed_protections.push(prot_from_pb(ap)?);
    }
    let domain_constraints = p
        .domain_constraints
        .into_iter()
        .map(|c| DomainConstraint {
            dimension: c.dimension,
            max_per_domain: c.max_per_domain as usize,
        })
        .collect();
    Ok(PoolPolicy {
        device_class,
        failure_domain_level: p.failure_domain_level,
        flush_policy,
        default_protection,
        allowed_protections,
        max_bytes: p.max_bytes,
        domain_constraints,
        is_meta: p.is_meta,
    })
}

fn map_to_pb(map: &ClusterMap) -> ClusterMapPb {
    ClusterMapPb {
        cluster_uuid: map.cluster_uuid.to_le_bytes().to_vec(),
        map_epoch: map.map_epoch,
        nodes: map
            .nodes
            .values()
            .map(|n| NodeRecordPb {
                node_id: n.node_id,
                addr: n.addr.clone(),
                failure_domain: fd_to_pb(&n.failure_domain),
                state: node_state_to_u32(n.state),
                lease_until_ms: n.lease_until_ms,
                devices: n.devices.values().map(dev_to_pb).collect(),
            })
            .collect(),
        pools: map
            .pools
            .values()
            .map(|p| PoolPb {
                pool_id: p.pool_id,
                name: p.name.clone(),
                policy: Some(policy_to_pb(&p.policy)),
                pg_count: p.pg_count,
            })
            .collect(),
        acting_overrides: map
            .acting_overrides
            .iter()
            .map(|((pool_id, pg_id), devices)| ActingOverridePb {
                pool_id: *pool_id,
                pg_id: *pg_id,
                devices: devices.clone(),
            })
            .collect(),
    }
}

fn map_from_pb(p: ClusterMapPb) -> Result<ClusterMap, MapError> {
    let uuid_bytes: [u8; 16] = p
        .cluster_uuid
        .try_into()
        .map_err(|_| proto_err("cluster_uuid must be 16 bytes"))?;
    let mut nodes = BTreeMap::new();
    for n in p.nodes {
        let mut devices = BTreeMap::new();
        for d in n.devices {
            let dev = dev_from_pb(d)?;
            devices.insert(dev.device_id, dev);
        }
        nodes.insert(
            n.node_id,
            NodeRecord {
                node_id: n.node_id,
                addr: n.addr,
                failure_domain: fd_from_pb(n.failure_domain),
                state: node_state_from_u32(n.state)?,
                lease_until_ms: n.lease_until_ms,
                devices,
            },
        );
    }
    let mut pools = BTreeMap::new();
    for pool in p.pools {
        let policy = policy_from_pb(
            pool.policy
                .ok_or_else(|| proto_err("Pool missing policy"))?,
        )?;
        pools.insert(
            pool.pool_id,
            Pool {
                pool_id: pool.pool_id,
                name: pool.name,
                policy,
                pg_count: pool.pg_count,
            },
        );
    }
    let acting_overrides = p
        .acting_overrides
        .into_iter()
        .map(|o| ((o.pool_id, o.pg_id), o.devices))
        .collect();
    Ok(ClusterMap {
        cluster_uuid: u128::from_le_bytes(uuid_bytes),
        map_epoch: p.map_epoch,
        nodes,
        pools,
        acting_overrides,
    })
}

impl ClusterMap {
    pub fn to_proto(&self) -> Vec<u8> {
        map_to_pb(self).encode_to_vec()
    }

    pub fn from_proto(bytes: &[u8]) -> Result<Self, MapError> {
        let pb = ClusterMapPb::decode(bytes).map_err(|e| proto_err(e.to_string()))?;
        map_from_pb(pb)
    }
}

impl CnodeState {
    pub fn to_proto(&self) -> Vec<u8> {
        let pb = CnodeStatePb {
            map: Some(map_to_pb(&self.map)),
            kv: self
                .kv
                .iter()
                .map(|(k, v)| KvEntryPb::from_entry(k.clone(), v))
                .collect(),
            leases: self
                .leases
                .values()
                .map(LeaseRecordPb::from_record)
                .collect(),
        };
        pb.encode_to_vec()
    }

    pub fn from_proto(bytes: &[u8]) -> Result<Self, MapError> {
        let pb = CnodeStatePb::decode(bytes).map_err(|e| proto_err(e.to_string()))?;
        let map = map_from_pb(pb.map.ok_or_else(|| proto_err("CnodeState missing map"))?)?;
        let kv = pb.kv.into_iter().map(KvEntryPb::into_kv).collect();
        let leases = pb
            .leases
            .into_iter()
            .map(|r| {
                let rec = r.into_record();
                (rec.key.clone(), rec)
            })
            .collect();
        Ok(Self { map, kv, leases })
    }
}

impl CnodeCommand {
    pub fn to_proto(&self) -> Vec<u8> {
        let oneof = match self {
            CnodeCommand::RegisterNode {
                node_id,
                addr,
                failure_domain,
                devices,
                lease_until_ms,
            } => CnodeCommandOneofPb::RegisterNode(RegisterNodeCmdPb {
                node_id: *node_id,
                addr: addr.clone(),
                failure_domain: fd_to_pb(failure_domain),
                devices: devices.iter().map(dev_to_pb).collect(),
                lease_until_ms: *lease_until_ms,
            }),
            CnodeCommand::Heartbeat {
                node_id,
                lease_until_ms,
                device_used,
            } => CnodeCommandOneofPb::Heartbeat(HeartbeatCmdPb {
                node_id: *node_id,
                lease_until_ms: *lease_until_ms,
                device_used: device_used
                    .iter()
                    .map(|(d, u)| DeviceUsedPb {
                        device_id: *d,
                        used_bytes: *u,
                    })
                    .collect(),
            }),
            CnodeCommand::ExpireLeases { now_ms } => {
                CnodeCommandOneofPb::ExpireLeases(ExpireLeasesCmdPb { now_ms: *now_ms })
            }
            CnodeCommand::SetNodeState { node_id, state } => {
                CnodeCommandOneofPb::SetNodeState(SetNodeStateCmdPb {
                    node_id: *node_id,
                    state: node_state_to_u32(*state),
                })
            }
            CnodeCommand::SetDeviceState {
                node_id,
                device_id,
                state,
            } => CnodeCommandOneofPb::SetDeviceState(SetDeviceStateCmdPb {
                node_id: *node_id,
                device_id: *device_id,
                state: dev_state_to_u32(*state),
            }),
            CnodeCommand::CreatePool {
                pool_id,
                name,
                policy,
                pg_count,
            } => CnodeCommandOneofPb::CreatePool(CreatePoolCmdPb {
                pool_id: *pool_id,
                name: name.clone(),
                policy: Some(policy_to_pb(policy)),
                pg_count: *pg_count,
            }),
            CnodeCommand::SetActingOverride {
                pool_id,
                pg_id,
                devices,
            } => CnodeCommandOneofPb::SetActingOverride(SetActingOverrideCmdPb {
                pool_id: *pool_id,
                pg_id: *pg_id,
                devices: devices.clone(),
            }),
            CnodeCommand::ClearActingOverride { pool_id, pg_id } => {
                CnodeCommandOneofPb::ClearActingOverride(ClearActingOverrideCmdPb {
                    pool_id: *pool_id,
                    pg_id: *pg_id,
                })
            }
            CnodeCommand::AcquireLease {
                key,
                owner,
                lease_until_ms,
                now_ms,
            } => CnodeCommandOneofPb::AcquireLease(AcquireLeaseCmdPb {
                key: key.clone(),
                owner: *owner,
                lease_until_ms: *lease_until_ms,
                now_ms: *now_ms,
            }),
            CnodeCommand::ReleaseLease {
                key,
                owner,
                lease_epoch,
            } => CnodeCommandOneofPb::ReleaseLease(ReleaseLeaseCmdPb {
                key: key.clone(),
                owner: *owner,
                lease_epoch: *lease_epoch,
            }),
            CnodeCommand::KvTxn { compares, ops } => CnodeCommandOneofPb::KvTxn(KvTxnCmdPb {
                compares: compares
                    .iter()
                    .map(|c| match c {
                        KvCompare::Exists(key) => KvComparePb {
                            kind: 0,
                            key: key.clone(),
                            version_or_epoch: 0,
                        },
                        KvCompare::NotExists(key) => KvComparePb {
                            kind: 1,
                            key: key.clone(),
                            version_or_epoch: 0,
                        },
                        KvCompare::VersionEq { key, version } => KvComparePb {
                            kind: 2,
                            key: key.clone(),
                            version_or_epoch: *version,
                        },
                        KvCompare::LeaseEpochEq { lease_key, epoch } => KvComparePb {
                            kind: 3,
                            key: lease_key.clone(),
                            version_or_epoch: *epoch,
                        },
                    })
                    .collect(),
                ops: ops
                    .iter()
                    .map(|o| match o {
                        KvOp::Put {
                            key,
                            value,
                            lease_key,
                        } => KvOpPb {
                            kind: 0,
                            key: key.clone(),
                            value: value.clone(),
                            lease_key: lease_key.clone(),
                        },
                        KvOp::Delete { key } => KvOpPb {
                            kind: 1,
                            key: key.clone(),
                            value: Vec::new(),
                            lease_key: None,
                        },
                    })
                    .collect(),
            }),
            CnodeCommand::NoOp => CnodeCommandOneofPb::NoOp(NoOpCmdPb {}),
        };
        CnodeCommandPb { cmd: Some(oneof) }.encode_to_vec()
    }

    pub fn from_proto(bytes: &[u8]) -> Result<Self, MapError> {
        let pb = CnodeCommandPb::decode(bytes).map_err(|e| proto_err(e.to_string()))?;
        let oneof = pb
            .cmd
            .ok_or_else(|| proto_err("CnodeCommand missing variant"))?;
        Ok(match oneof {
            CnodeCommandOneofPb::RegisterNode(c) => {
                let mut devices = Vec::with_capacity(c.devices.len());
                for d in c.devices {
                    devices.push(dev_from_pb(d)?);
                }
                CnodeCommand::RegisterNode {
                    node_id: c.node_id,
                    addr: c.addr,
                    failure_domain: fd_from_pb(c.failure_domain),
                    devices,
                    lease_until_ms: c.lease_until_ms,
                }
            }
            CnodeCommandOneofPb::Heartbeat(c) => CnodeCommand::Heartbeat {
                node_id: c.node_id,
                lease_until_ms: c.lease_until_ms,
                device_used: c
                    .device_used
                    .into_iter()
                    .map(|d| (d.device_id, d.used_bytes))
                    .collect(),
            },
            CnodeCommandOneofPb::ExpireLeases(c) => CnodeCommand::ExpireLeases { now_ms: c.now_ms },
            CnodeCommandOneofPb::SetNodeState(c) => CnodeCommand::SetNodeState {
                node_id: c.node_id,
                state: node_state_from_u32(c.state)?,
            },
            CnodeCommandOneofPb::SetDeviceState(c) => CnodeCommand::SetDeviceState {
                node_id: c.node_id,
                device_id: c.device_id,
                state: dev_state_from_u32(c.state)?,
            },
            CnodeCommandOneofPb::CreatePool(c) => CnodeCommand::CreatePool {
                pool_id: c.pool_id,
                name: c.name,
                policy: policy_from_pb(
                    c.policy
                        .ok_or_else(|| proto_err("CreatePool missing policy"))?,
                )?,
                pg_count: c.pg_count,
            },
            CnodeCommandOneofPb::SetActingOverride(c) => CnodeCommand::SetActingOverride {
                pool_id: c.pool_id,
                pg_id: c.pg_id,
                devices: c.devices,
            },
            CnodeCommandOneofPb::ClearActingOverride(c) => CnodeCommand::ClearActingOverride {
                pool_id: c.pool_id,
                pg_id: c.pg_id,
            },
            CnodeCommandOneofPb::AcquireLease(c) => CnodeCommand::AcquireLease {
                key: c.key,
                owner: c.owner,
                lease_until_ms: c.lease_until_ms,
                now_ms: c.now_ms,
            },
            CnodeCommandOneofPb::ReleaseLease(c) => CnodeCommand::ReleaseLease {
                key: c.key,
                owner: c.owner,
                lease_epoch: c.lease_epoch,
            },
            CnodeCommandOneofPb::KvTxn(c) => {
                let mut compares = Vec::with_capacity(c.compares.len());
                for cmp in c.compares {
                    compares.push(match cmp.kind {
                        0 => KvCompare::Exists(cmp.key),
                        1 => KvCompare::NotExists(cmp.key),
                        2 => KvCompare::VersionEq {
                            key: cmp.key,
                            version: cmp.version_or_epoch,
                        },
                        3 => KvCompare::LeaseEpochEq {
                            lease_key: cmp.key,
                            epoch: cmp.version_or_epoch,
                        },
                        _ => return Err(proto_err(format!("unknown KvCompare {}", cmp.kind))),
                    });
                }
                let mut ops = Vec::with_capacity(c.ops.len());
                for op in c.ops {
                    ops.push(match op.kind {
                        0 => KvOp::Put {
                            key: op.key,
                            value: op.value,
                            lease_key: op.lease_key,
                        },
                        1 => KvOp::Delete { key: op.key },
                        _ => return Err(proto_err(format!("unknown KvOp {}", op.kind))),
                    });
                }
                CnodeCommand::KvTxn { compares, ops }
            }
            CnodeCommandOneofPb::NoOp(_) => CnodeCommand::NoOp,
        })
    }
}

impl CnodeStatus {
    pub fn to_proto(&self) -> Vec<u8> {
        CnodeStatusPb {
            node_id: self.node_id,
            role: self.role.clone(),
            leader_id: self.leader_id,
            leader_addr: self.leader_addr.clone(),
            term: self.term,
            commit_index: self.commit_index,
            applied_index: self.applied_index,
            map_epoch: self.map_epoch,
            nodes: self.nodes as u64,
            pools: self.pools as u64,
            protocol_version: self.protocol_version,
        }
        .encode_to_vec()
    }

    pub fn from_proto(bytes: &[u8]) -> Result<Self, MapError> {
        let pb = CnodeStatusPb::decode(bytes).map_err(|e| proto_err(e.to_string()))?;
        Ok(Self {
            node_id: pb.node_id,
            role: pb.role,
            leader_id: pb.leader_id,
            leader_addr: pb.leader_addr,
            term: pb.term,
            commit_index: pb.commit_index,
            applied_index: pb.applied_index,
            map_epoch: pb.map_epoch,
            nodes: pb.nodes as usize,
            pools: pb.pools as usize,
            protocol_version: if pb.protocol_version == 0 {
                MORZE_PROTOCOL_VERSION
            } else {
                pb.protocol_version
            },
        })
    }
}

impl ConfChangeReq {
    pub fn to_proto(&self) -> Vec<u8> {
        let req = match self {
            ConfChangeReq::AddVoter { id, addr } => ConfChangeOneofPb::AddVoter(AddVoterPb {
                id: *id,
                addr: addr.clone(),
            }),
            ConfChangeReq::RemoveVoter { id } => {
                ConfChangeOneofPb::RemoveVoter(RemoveVoterPb { id: *id })
            }
        };
        ConfChangeReqPb { req: Some(req) }.encode_to_vec()
    }

    pub fn from_proto(bytes: &[u8]) -> Result<Self, MapError> {
        let pb = ConfChangeReqPb::decode(bytes).map_err(|e| proto_err(e.to_string()))?;
        match pb
            .req
            .ok_or_else(|| proto_err("ConfChangeReq missing variant"))?
        {
            ConfChangeOneofPb::AddVoter(a) => Ok(ConfChangeReq::AddVoter {
                id: a.id,
                addr: a.addr,
            }),
            ConfChangeOneofPb::RemoveVoter(r) => Ok(ConfChangeReq::RemoveVoter { id: r.id }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::DriveCaps;

    fn sample_state() -> CnodeState {
        let mut st = CnodeState::new(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
        st.apply(CnodeCommand::RegisterNode {
            node_id: 1,
            addr: "10.0.0.1:8000".to_string(),
            failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
            devices: vec![DeviceRecord {
                device_id: 10,
                udp_port: 9010,
                caps: DriveCaps {
                    device_class: DeviceClass::Nvme,
                    alloc_unit_bytes: 4 * 1024 * 1024,
                    lanes: 4,
                },
                shard_count: 8,
                capacity_bytes: 1024 * 1024 * 1024,
                used_bytes: 4096,
                state: DeviceState::In,
                rdma: Some(RdmaCaps {
                    transport: RdmaTransport::RoceV2,
                    gid: [1; 16],
                    lid: 7,
                    mtu: 4096,
                    max_mr_bytes: 1 << 30,
                    device_name: "rxe0".to_string(),
                }),
            }],
            lease_until_ms: 5000,
        })
        .unwrap();
        st.apply(CnodeCommand::CreatePool {
            pool_id: 1,
            name: "meta".to_string(),
            policy: PoolPolicy {
                device_class: Some(DeviceClass::Nvme),
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::Durable { commit_ms: 10 },
                default_protection: ProtectionSpec::Replicate { n: 3, w: 2 },
                allowed_protections: vec![ProtectionSpec::Replicate { n: 3, w: 2 }],
                max_bytes: Some(1 << 40),
                domain_constraints: vec![DomainConstraint::max_one("rack")],
                is_meta: true,
            },
            pg_count: 16,
        })
        .unwrap();
        st.apply(CnodeCommand::SetActingOverride {
            pool_id: 1,
            pg_id: 3,
            devices: vec![10],
        })
        .unwrap();
        st.apply(CnodeCommand::AcquireLease {
            key: "l/1".to_string(),
            owner: 1,
            lease_until_ms: 9000,
            now_ms: 1000,
        })
        .unwrap();
        st.apply(CnodeCommand::KvTxn {
            compares: vec![],
            ops: vec![KvOp::Put {
                key: "k/1".to_string(),
                value: vec![0, 1, 2, 255],
                lease_key: Some("l/1".to_string()),
            }],
        })
        .unwrap();
        st
    }

    #[test]
    fn state_and_map_proto_roundtrip() {
        let st = sample_state();
        let st_bytes = st.to_proto();
        let st_dec = CnodeState::from_proto(&st_bytes).unwrap();
        assert_eq!(st_dec, st);

        let map_bytes = st.map.to_proto();
        let map_dec = ClusterMap::from_proto(&map_bytes).unwrap();
        assert_eq!(map_dec, st.map);
        assert!(map_bytes.len() < st_bytes.len());
    }

    #[test]
    fn commands_and_wire_proto_roundtrip() {
        let cmds = vec![
            CnodeCommand::ReleaseLease {
                key: "l/1".to_string(),
                owner: 1,
                lease_epoch: 2,
            },
            CnodeCommand::ExpireLeases { now_ms: 1234 },
            CnodeCommand::KvTxn {
                compares: vec![KvCompare::LeaseEpochEq {
                    lease_key: "l/1".to_string(),
                    epoch: 2,
                }],
                ops: vec![KvOp::Delete {
                    key: "k/1".to_string(),
                }],
            },
            CnodeCommand::NoOp,
        ];
        for cmd in cmds {
            let bytes = cmd.to_proto();
            let dec = CnodeCommand::from_proto(&bytes).unwrap();
            assert_eq!(dec, cmd);
        }

        let status = CnodeStatus {
            node_id: 1,
            role: "Leader".to_string(),
            leader_id: 1,
            leader_addr: Some("127.0.0.1:7000".to_string()),
            term: 3,
            commit_index: 10,
            applied_index: 10,
            map_epoch: 4,
            nodes: 3,
            pools: 2,
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        assert_eq!(CnodeStatus::from_proto(&status.to_proto()).unwrap(), status);

        let cc = ConfChangeReq::AddVoter {
            id: 4,
            addr: "127.0.0.1:7004".to_string(),
        };
        assert_eq!(ConfChangeReq::from_proto(&cc.to_proto()).unwrap(), cc);
    }

    #[test]
    fn check_protocol_version() {
        let status = CnodeStatus {
            node_id: 1,
            role: "leader".to_string(),
            leader_id: 1,
            leader_addr: None,
            term: 1,
            commit_index: 0,
            applied_index: 0,
            map_epoch: 0,
            nodes: 1,
            pools: 0,
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        let encoded = status.to_proto();
        let decoded = CnodeStatus::from_proto(&encoded).unwrap();
        assert_eq!(decoded.protocol_version, MORZE_PROTOCOL_VERSION);

        // Old payload without tag 11 defaults to MORZE_PROTOCOL_VERSION.
        let legacy = CnodeStatusPb {
            node_id: 2,
            role: "follower".to_string(),
            leader_id: 1,
            leader_addr: None,
            term: 1,
            commit_index: 0,
            applied_index: 0,
            map_epoch: 0,
            nodes: 1,
            pools: 0,
            protocol_version: 0,
        };
        let dec_legacy = CnodeStatus::from_proto(&legacy.encode_to_vec()).unwrap();
        assert_eq!(dec_legacy.protocol_version, MORZE_PROTOCOL_VERSION);

        // Explicit non-default version is preserved verbatim.
        let future = CnodeStatus {
            protocol_version: 42,
            ..status
        };
        let dec_future = CnodeStatus::from_proto(&future.to_proto()).unwrap();
        assert_eq!(dec_future.protocol_version, 42);
    }
}
