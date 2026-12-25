//! Cap'n Proto wire and durable codecs for `cnode`.
//!
//! - RPC messages use UNPACKED framing (`to_capnp` / `from_capnp` via
//!   `capnp::serialize::write_message_to_words` and `read_message_from_flat_slice`).
//! - Durable Raft snapshots (`CnodeState`) and Raft log entries (`CnodeCommand`)
//!   use PACKED framing (`to_capnp_packed` / `from_capnp_packed` via
//!   `capnp::serialize_packed`).

use std::collections::BTreeMap;

use capnp::message::{Builder, HeapAllocator, ReaderOptions};
use capnp::serialize;
use capnp::serialize_packed;
use diskio::{DeviceClass, FlushPolicy};
use morze_placement::DomainConstraint;

use crate::cnode_capnp as cp;
use crate::kv::{KvCompare, KvEntry, KvOp, LeaseRecord};
use crate::map::{
    ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain, MapDelta,
    MapError, NodeRecord, NodeState, Pool, PoolPolicy, ProtectionSpec, RdmaCaps, RdmaTransport,
};
use crate::state::CnodeState;
use crate::wire::{CnodeStatus, ConfChangeReq, MORZE_PROTOCOL_VERSION};

pub const DEFAULT_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(64 * 1024 * 1024),
    nesting_limit: 64,
};

pub const PACKED_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(4 * 1024 * 1024),
    nesting_limit: 64,
};

fn capnp_err(msg: impl Into<String>) -> MapError {
    MapError::ProtoDecode(msg.into())
}

fn encode_unpacked(msg: &Builder<HeapAllocator>) -> Vec<u8> {
    serialize::write_message_to_words(msg)
}

fn read_unpacked(
    mut bytes: &[u8],
) -> Result<capnp::message::Reader<capnp::serialize::BufferSegments<&[u8]>>, MapError> {
    serialize::read_message_from_flat_slice(&mut bytes, DEFAULT_READER_OPTIONS)
        .map_err(|e| capnp_err(format!("capnp read: {e}")))
}

fn encode_packed(msg: &Builder<HeapAllocator>) -> Vec<u8> {
    let mut out = Vec::new();
    serialize_packed::write_message(&mut out, msg)
        .expect("capnp serialize_packed::write_message to Vec cannot fail");
    out
}

fn read_packed(
    mut bytes: &[u8],
) -> Result<capnp::message::Reader<capnp::serialize::OwnedSegments>, MapError> {
    serialize_packed::read_message(&mut bytes, PACKED_READER_OPTIONS)
        .map_err(|e| capnp_err(format!("capnp unpack: {e}")))
}

fn read_text(res: Result<capnp::text::Reader<'_>, capnp::Error>) -> Result<String, MapError> {
    res.map_err(|e| capnp_err(e.to_string()))?
        .to_str()
        .map(|s| s.to_owned())
        .map_err(|e| capnp_err(e.to_string()))
}

// ---------------------------------------------------------------------------
// Wire RPC messages (public)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GetMapReq {
    pub since_epoch: u64,
    pub chunk_offset: u32,
    pub max_chunk_bytes: u32,
    pub expected_epoch: u64,
}

impl GetMapReq {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::get_map_req::Builder<'_>>();
        root.set_since_epoch(self.since_epoch);
        root.set_chunk_offset(self.chunk_offset);
        root.set_max_chunk_bytes(self.max_chunk_bytes);
        root.set_expected_epoch(self.expected_epoch);
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::get_map_req::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        Ok(Self {
            since_epoch: root.get_since_epoch(),
            chunk_offset: root.get_chunk_offset(),
            max_chunk_bytes: root.get_max_chunk_bytes(),
            expected_epoch: root.get_expected_epoch(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GetMapBody {
    Unchanged,
    Deltas(Vec<MapDelta>),
    Chunk {
        offset: u32,
        total_bytes: u32,
        has_more: bool,
        data: Vec<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetMapResp {
    pub map_epoch: u64,
    pub body: GetMapBody,
}

impl GetMapResp {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::get_map_resp::Builder<'_>>();
        root.set_map_epoch(self.map_epoch);
        match &self.body {
            GetMapBody::Unchanged => root.set_unchanged(()),
            GetMapBody::Deltas(deltas) => {
                let mut list = root.init_deltas(deltas.len() as u32);
                for (i, d) in deltas.iter().enumerate() {
                    write_map_delta(d, list.reborrow().get(i as u32));
                }
            }
            GetMapBody::Chunk {
                offset,
                total_bytes,
                has_more,
                data,
            } => {
                let mut chunk = root.init_chunk();
                chunk.set_offset(*offset);
                chunk.set_total_bytes(*total_bytes);
                chunk.set_has_more(*has_more);
                chunk.set_data(data.as_slice());
            }
        }
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::get_map_resp::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        let map_epoch = root.get_map_epoch();
        let body = match root.which().map_err(|e| capnp_err(e.to_string()))? {
            cp::get_map_resp::Unchanged(()) => GetMapBody::Unchanged,
            cp::get_map_resp::Deltas(list) => {
                let list = list.map_err(|e| capnp_err(e.to_string()))?;
                let mut deltas = Vec::with_capacity(list.len() as usize);
                for d in list.iter() {
                    deltas.push(read_map_delta(d)?);
                }
                GetMapBody::Deltas(deltas)
            }
            cp::get_map_resp::Chunk(c) => {
                let data = c
                    .get_data()
                    .map_err(|e| capnp_err(e.to_string()))?
                    .to_vec();
                GetMapBody::Chunk {
                    offset: c.get_offset(),
                    total_bytes: c.get_total_bytes(),
                    has_more: c.get_has_more(),
                    data,
                }
            }
        };
        Ok(Self { map_epoch, body })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvGetReq {
    pub key: String,
}

impl KvGetReq {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::kv_get_req::Builder<'_>>();
        root.set_key(self.key.as_str());
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::kv_get_req::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        Ok(Self {
            key: read_text(root.get_key())?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvGetResp {
    pub entry: Option<(String, KvEntry)>,
}

impl KvGetResp {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::kv_get_resp::Builder<'_>>();
        if let Some((k, e)) = &self.entry {
            root.set_has_entry(true);
            write_kv_entry(k, e, root.init_entry());
        } else {
            root.set_has_entry(false);
        }
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::kv_get_resp::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        let entry = if root.get_has_entry() {
            let e = root.get_entry().map_err(|e| capnp_err(e.to_string()))?;
            Some(read_kv_entry(e)?)
        } else {
            None
        };
        Ok(Self { entry })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvListReq {
    pub prefix: String,
    pub cursor: String,
    pub limit: u32,
}

impl KvListReq {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::kv_list_req::Builder<'_>>();
        root.set_prefix(self.prefix.as_str());
        root.set_cursor(self.cursor.as_str());
        root.set_limit(self.limit);
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::kv_list_req::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        Ok(Self {
            prefix: read_text(root.get_prefix())?,
            cursor: read_text(root.get_cursor())?,
            limit: root.get_limit(),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvListResp {
    pub entries: Vec<(String, KvEntry)>,
    pub has_more: bool,
    pub next_cursor: String,
}

impl KvListResp {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::kv_list_resp::Builder<'_>>();
        root.set_has_more(self.has_more);
        root.set_next_cursor(self.next_cursor.as_str());
        let mut list = root.init_entries(self.entries.len() as u32);
        for (i, (k, e)) in self.entries.iter().enumerate() {
            write_kv_entry(k, e, list.reborrow().get(i as u32));
        }
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::kv_list_resp::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        let has_more = root.get_has_more();
        let next_cursor = read_text(root.get_next_cursor())?;
        let list = root.get_entries().map_err(|e| capnp_err(e.to_string()))?;
        let mut entries = Vec::with_capacity(list.len() as usize);
        for e in list.iter() {
            entries.push(read_kv_entry(e)?);
        }
        Ok(Self {
            entries,
            has_more,
            next_cursor,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseGetReq {
    pub key: String,
}

impl LeaseGetReq {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::lease_get_req::Builder<'_>>();
        root.set_key(self.key.as_str());
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::lease_get_req::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        Ok(Self {
            key: read_text(root.get_key())?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseGetResp {
    pub record: Option<LeaseRecord>,
}

impl LeaseGetResp {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::lease_get_resp::Builder<'_>>();
        if let Some(r) = &self.record {
            root.set_has_record(true);
            write_lease_record(r, root.init_record());
        } else {
            root.set_has_record(false);
        }
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::lease_get_resp::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        let record = if root.get_has_record() {
            let r = root.get_record().map_err(|e| capnp_err(e.to_string()))?;
            Some(read_lease_record(r)?)
        } else {
            None
        };
        Ok(Self { record })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaseListReq {
    pub prefix: String,
    pub cursor: String,
    pub limit: u32,
}

impl LeaseListReq {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::lease_list_req::Builder<'_>>();
        root.set_prefix(self.prefix.as_str());
        root.set_cursor(self.cursor.as_str());
        root.set_limit(self.limit);
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::lease_list_req::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        Ok(Self {
            prefix: read_text(root.get_prefix())?,
            cursor: read_text(root.get_cursor())?,
            limit: root.get_limit(),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaseListResp {
    pub records: Vec<LeaseRecord>,
    pub has_more: bool,
    pub next_cursor: String,
}

impl LeaseListResp {
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::lease_list_resp::Builder<'_>>();
        root.set_has_more(self.has_more);
        root.set_next_cursor(self.next_cursor.as_str());
        let mut list = root.init_records(self.records.len() as u32);
        for (i, r) in self.records.iter().enumerate() {
            write_lease_record(r, list.reborrow().get(i as u32));
        }
        encode_unpacked(&msg)
    }

    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::lease_list_resp::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        let has_more = root.get_has_more();
        let next_cursor = read_text(root.get_next_cursor())?;
        let list = root.get_records().map_err(|e| capnp_err(e.to_string()))?;
        let mut records = Vec::with_capacity(list.len() as usize);
        for r in list.iter() {
            records.push(read_lease_record(r)?);
        }
        Ok(Self {
            records,
            has_more,
            next_cursor,
        })
    }
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

fn dev_class_to_cp(c: DeviceClass) -> cp::DeviceClass {
    match c {
        DeviceClass::Nvme => cp::DeviceClass::Nvme,
        DeviceClass::Zns => cp::DeviceClass::Zns,
        DeviceClass::CmrHdd => cp::DeviceClass::CmrHdd,
        DeviceClass::HmSmr => cp::DeviceClass::HmSmr,
    }
}

fn dev_class_from_cp(c: cp::DeviceClass) -> DeviceClass {
    match c {
        cp::DeviceClass::Nvme => DeviceClass::Nvme,
        cp::DeviceClass::Zns => DeviceClass::Zns,
        cp::DeviceClass::CmrHdd => DeviceClass::CmrHdd,
        cp::DeviceClass::HmSmr => DeviceClass::HmSmr,
    }
}

fn node_state_to_cp(s: NodeState) -> cp::NodeState {
    match s {
        NodeState::Up => cp::NodeState::Up,
        NodeState::Draining => cp::NodeState::Draining,
        NodeState::Down => cp::NodeState::Down,
    }
}

fn node_state_from_cp(s: cp::NodeState) -> NodeState {
    match s {
        cp::NodeState::Up => NodeState::Up,
        cp::NodeState::Draining => NodeState::Draining,
        cp::NodeState::Down => NodeState::Down,
    }
}

fn dev_state_to_cp(s: DeviceState) -> cp::DeviceState {
    match s {
        DeviceState::In => cp::DeviceState::InState,
        DeviceState::Out => cp::DeviceState::Out,
        DeviceState::Degraded => cp::DeviceState::Degraded,
    }
}

fn dev_state_from_cp(s: cp::DeviceState) -> DeviceState {
    match s {
        cp::DeviceState::InState => DeviceState::In,
        cp::DeviceState::Out => DeviceState::Out,
        cp::DeviceState::Degraded => DeviceState::Degraded,
    }
}

fn rdma_transport_to_cp(t: RdmaTransport) -> cp::RdmaTransport {
    match t {
        RdmaTransport::RoceV2 => cp::RdmaTransport::RoceV2,
        RdmaTransport::InfiniBand => cp::RdmaTransport::InfiniBand,
    }
}

fn rdma_transport_from_cp(t: cp::RdmaTransport) -> RdmaTransport {
    match t {
        cp::RdmaTransport::RoceV2 => RdmaTransport::RoceV2,
        cp::RdmaTransport::InfiniBand => RdmaTransport::InfiniBand,
    }
}

fn write_failure_domain(
    fd: &FailureDomain,
    mut list: capnp::struct_list::Builder<'_, cp::failure_domain_entry::Owned>,
) {
    for (i, (k, v)) in fd.0.iter().enumerate() {
        let mut entry = list.reborrow().get(i as u32);
        entry.set_key(k.as_str());
        entry.set_value(v.as_str());
    }
}

fn read_failure_domain(
    list: capnp::struct_list::Reader<'_, cp::failure_domain_entry::Owned>,
) -> Result<FailureDomain, MapError> {
    let mut out = Vec::with_capacity(list.len() as usize);
    for entry in list.iter() {
        out.push((read_text(entry.get_key())?, read_text(entry.get_value())?));
    }
    Ok(FailureDomain(out))
}

fn write_flush_policy(f: FlushPolicy, mut b: cp::flush_policy::Builder<'_>) {
    match f {
        FlushPolicy::Fsync => b.set_fsync(()),
        FlushPolicy::Delayed { max_ms } => b.set_delayed(max_ms),
        FlushPolicy::None => b.set_none(()),
        FlushPolicy::Durable { commit_ms } => b.set_durable(commit_ms),
    }
}

fn read_flush_policy(r: cp::flush_policy::Reader<'_>) -> Result<FlushPolicy, MapError> {
    match r.which().map_err(|e| capnp_err(e.to_string()))? {
        cp::flush_policy::Fsync(()) => Ok(FlushPolicy::Fsync),
        cp::flush_policy::Delayed(max_ms) => Ok(FlushPolicy::Delayed { max_ms }),
        cp::flush_policy::None(()) => Ok(FlushPolicy::None),
        cp::flush_policy::Durable(commit_ms) => Ok(FlushPolicy::Durable { commit_ms }),
    }
}

fn write_protection(p: ProtectionSpec, b: cp::protection_spec::Builder<'_>) {
    match p {
        ProtectionSpec::Replicate { n, w } => {
            let mut r = b.init_replicate();
            r.set_n(n);
            r.set_w(w);
        }
        ProtectionSpec::Ec { k, m, stripe_unit } => {
            let mut e = b.init_ec();
            e.set_k(k);
            e.set_m(m);
            e.set_stripe_unit(stripe_unit);
        }
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => {
            let mut u = b.init_uniform_lrc();
            u.set_k(k);
            u.set_l(l);
            u.set_g(g);
            u.set_stripe_unit(stripe_unit);
        }
    }
}

fn read_protection(r: cp::protection_spec::Reader<'_>) -> Result<ProtectionSpec, MapError> {
    match r.which().map_err(|e| capnp_err(e.to_string()))? {
        cp::protection_spec::Replicate(rep) => Ok(ProtectionSpec::Replicate {
            n: rep.get_n(),
            w: rep.get_w(),
        }),
        cp::protection_spec::Ec(ec) => Ok(ProtectionSpec::Ec {
            k: ec.get_k(),
            m: ec.get_m(),
            stripe_unit: ec.get_stripe_unit(),
        }),
        cp::protection_spec::UniformLrc(u) => Ok(ProtectionSpec::UniformLrc {
            k: u.get_k(),
            l: u.get_l(),
            g: u.get_g(),
            stripe_unit: u.get_stripe_unit(),
        }),
    }
}

fn write_device(d: &DeviceRecord, mut b: cp::device_record::Builder<'_>) {
    b.set_device_id(d.device_id);
    b.set_udp_port(d.udp_port);
    let mut caps = b.reborrow().init_caps();
    caps.set_device_class(dev_class_to_cp(d.caps.device_class));
    caps.set_alloc_unit_bytes(d.caps.alloc_unit_bytes);
    caps.set_lanes(d.caps.lanes);
    b.set_shard_count(d.shard_count);
    b.set_capacity_bytes(d.capacity_bytes);
    b.set_used_bytes(d.used_bytes);
    b.set_state(dev_state_to_cp(d.state));
    if let Some(rdma) = &d.rdma {
        b.set_has_rdma(true);
        let mut r = b.init_rdma();
        r.set_transport(rdma_transport_to_cp(rdma.transport));
        r.set_gid(&rdma.gid);
        r.set_lid(rdma.lid);
        r.set_mtu(rdma.mtu);
        r.set_max_mr_bytes(rdma.max_mr_bytes);
        r.set_device_name(rdma.device_name.as_str());
    } else {
        b.set_has_rdma(false);
    }
}

fn read_device(r: cp::device_record::Reader<'_>) -> Result<DeviceRecord, MapError> {
    let caps = r.get_caps().map_err(|e| capnp_err(e.to_string()))?;
    let device_class =
        dev_class_from_cp(caps.get_device_class().map_err(|e| capnp_err(e.to_string()))?);
    let state = dev_state_from_cp(r.get_state().map_err(|e| capnp_err(e.to_string()))?);
    let rdma = if r.get_has_rdma() {
        let rr = r.get_rdma().map_err(|e| capnp_err(e.to_string()))?;
        let gid_slice = rr.get_gid().map_err(|e| capnp_err(e.to_string()))?;
        let gid: [u8; 16] = gid_slice
            .try_into()
            .map_err(|_| capnp_err("RdmaCaps.gid must be 16 bytes"))?;
        Some(RdmaCaps {
            transport: rdma_transport_from_cp(
                rr.get_transport().map_err(|e| capnp_err(e.to_string()))?,
            ),
            gid,
            lid: rr.get_lid(),
            mtu: rr.get_mtu(),
            max_mr_bytes: rr.get_max_mr_bytes(),
            device_name: read_text(rr.get_device_name())?,
        })
    } else {
        None
    };
    Ok(DeviceRecord {
        device_id: r.get_device_id(),
        udp_port: r.get_udp_port(),
        caps: DriveCaps {
            device_class,
            alloc_unit_bytes: caps.get_alloc_unit_bytes(),
            lanes: caps.get_lanes(),
        },
        shard_count: r.get_shard_count(),
        capacity_bytes: r.get_capacity_bytes(),
        used_bytes: r.get_used_bytes(),
        state,
        rdma,
    })
}

fn write_policy(p: &PoolPolicy, mut b: cp::pool_policy::Builder<'_>) {
    if let Some(dc) = p.device_class {
        b.set_has_device_class(true);
        b.set_device_class(dev_class_to_cp(dc));
    } else {
        b.set_has_device_class(false);
    }
    b.set_failure_domain_level(p.failure_domain_level.as_str());
    write_flush_policy(p.flush_policy, b.reborrow().init_flush_policy());
    write_protection(
        p.default_protection,
        b.reborrow().init_default_protection(),
    );
    let mut allowed = b
        .reborrow()
        .init_allowed_protections(p.allowed_protections.len() as u32);
    for (i, ap) in p.allowed_protections.iter().copied().enumerate() {
        write_protection(ap, allowed.reborrow().get(i as u32));
    }
    if let Some(max_bytes) = p.max_bytes {
        b.set_has_max_bytes(true);
        b.set_max_bytes(max_bytes);
    } else {
        b.set_has_max_bytes(false);
    }
    let mut constraints = b
        .reborrow()
        .init_domain_constraints(p.domain_constraints.len() as u32);
    for (i, c) in p.domain_constraints.iter().enumerate() {
        let mut cb = constraints.reborrow().get(i as u32);
        cb.set_dimension(c.dimension.as_str());
        cb.set_max_per_domain(c.max_per_domain as u64);
    }
    b.set_is_meta(p.is_meta);
}

fn read_policy(r: cp::pool_policy::Reader<'_>) -> Result<PoolPolicy, MapError> {
    let device_class = if r.get_has_device_class() {
        Some(dev_class_from_cp(
            r.get_device_class().map_err(|e| capnp_err(e.to_string()))?,
        ))
    } else {
        None
    };
    let flush_policy =
        read_flush_policy(r.get_flush_policy().map_err(|e| capnp_err(e.to_string()))?)?;
    let default_protection = read_protection(
        r.get_default_protection()
            .map_err(|e| capnp_err(e.to_string()))?,
    )?;
    let ap_list = r
        .get_allowed_protections()
        .map_err(|e| capnp_err(e.to_string()))?;
    let mut allowed_protections = Vec::with_capacity(ap_list.len() as usize);
    for ap in ap_list.iter() {
        allowed_protections.push(read_protection(ap)?);
    }
    let max_bytes = if r.get_has_max_bytes() {
        Some(r.get_max_bytes())
    } else {
        None
    };
    let dc_list = r
        .get_domain_constraints()
        .map_err(|e| capnp_err(e.to_string()))?;
    let mut domain_constraints = Vec::with_capacity(dc_list.len() as usize);
    for dc in dc_list.iter() {
        domain_constraints.push(DomainConstraint {
            dimension: read_text(dc.get_dimension())?,
            max_per_domain: dc.get_max_per_domain() as usize,
        });
    }
    Ok(PoolPolicy {
        device_class,
        failure_domain_level: read_text(r.get_failure_domain_level())?,
        flush_policy,
        default_protection,
        allowed_protections,
        max_bytes,
        domain_constraints,
        is_meta: r.get_is_meta(),
    })
}

fn write_kv_entry(key: &str, e: &KvEntry, mut b: cp::kv_entry::Builder<'_>) {
    b.set_key(key);
    b.set_value(&e.value);
    b.set_version(e.version);
    if let Some(lk) = &e.lease_key {
        b.set_has_lease_key(true);
        b.set_lease_key(lk.as_str());
    } else {
        b.set_has_lease_key(false);
    }
}

fn read_kv_entry(r: cp::kv_entry::Reader<'_>) -> Result<(String, KvEntry), MapError> {
    let key = read_text(r.get_key())?;
    let value = r
        .get_value()
        .map_err(|e| capnp_err(e.to_string()))?
        .to_vec();
    let version = r.get_version();
    let lease_key = if r.get_has_lease_key() {
        Some(read_text(r.get_lease_key())?)
    } else {
        None
    };
    Ok((
        key,
        KvEntry {
            value,
            version,
            lease_key,
        },
    ))
}

fn write_lease_record(rec: &LeaseRecord, mut b: cp::lease_record::Builder<'_>) {
    b.set_key(rec.key.as_str());
    if let Some(owner) = rec.owner {
        b.set_has_owner(true);
        b.set_owner(owner);
    } else {
        b.set_has_owner(false);
    }
    b.set_lease_epoch(rec.lease_epoch);
    b.set_lease_until_ms(rec.lease_until_ms);
}

fn read_lease_record(r: cp::lease_record::Reader<'_>) -> Result<LeaseRecord, MapError> {
    let owner = if r.get_has_owner() {
        Some(r.get_owner())
    } else {
        None
    };
    Ok(LeaseRecord {
        key: read_text(r.get_key())?,
        owner,
        lease_epoch: r.get_lease_epoch(),
        lease_until_ms: r.get_lease_until_ms(),
    })
}

fn write_node_record(n: &NodeRecord, mut nb: cp::node_record::Builder<'_>) {
    nb.set_node_id(n.node_id);
    nb.set_addr(n.addr.as_str());
    write_failure_domain(
        &n.failure_domain,
        nb.reborrow()
            .init_failure_domain(n.failure_domain.0.len() as u32),
    );
    nb.set_state(node_state_to_cp(n.state));
    nb.set_lease_until_ms(n.lease_until_ms);
    let mut devs = nb.init_devices(n.devices.len() as u32);
    for (j, d) in n.devices.values().enumerate() {
        write_device(d, devs.reborrow().get(j as u32));
    }
}

fn read_node_record(nr: cp::node_record::Reader<'_>) -> Result<NodeRecord, MapError> {
    let fd = read_failure_domain(
        nr.get_failure_domain()
            .map_err(|e| capnp_err(e.to_string()))?,
    )?;
    let state = node_state_from_cp(nr.get_state().map_err(|e| capnp_err(e.to_string()))?);
    let mut devices = BTreeMap::new();
    for dr in nr
        .get_devices()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        let dev = read_device(dr)?;
        devices.insert(dev.device_id, dev);
    }
    Ok(NodeRecord {
        node_id: nr.get_node_id(),
        addr: read_text(nr.get_addr())?,
        failure_domain: fd,
        state,
        lease_until_ms: nr.get_lease_until_ms(),
        devices,
    })
}

fn write_pool(p: &Pool, mut pb: cp::pool::Builder<'_>) {
    pb.set_pool_id(p.pool_id);
    pb.set_name(p.name.as_str());
    write_policy(&p.policy, pb.reborrow().init_policy());
    pb.set_pg_count(p.pg_count);
}

fn read_pool(pr: cp::pool::Reader<'_>) -> Result<Pool, MapError> {
    Ok(Pool {
        pool_id: pr.get_pool_id(),
        name: read_text(pr.get_name())?,
        policy: read_policy(pr.get_policy().map_err(|e| capnp_err(e.to_string()))?)?,
        pg_count: pr.get_pg_count(),
    })
}

fn write_map_delta(d: &MapDelta, mut b: cp::map_delta::Builder<'_>) {
    b.set_from_epoch(d.from_epoch);
    b.set_to_epoch(d.to_epoch);

    let mut un = b.reborrow().init_upsert_nodes(d.upsert_nodes.len() as u32);
    for (i, n) in d.upsert_nodes.iter().enumerate() {
        write_node_record(n, un.reborrow().get(i as u32));
    }

    let mut rn = b.reborrow().init_remove_nodes(d.remove_nodes.len() as u32);
    for (i, &id) in d.remove_nodes.iter().enumerate() {
        rn.set(i as u32, id);
    }

    let mut up = b.reborrow().init_upsert_pools(d.upsert_pools.len() as u32);
    for (i, p) in d.upsert_pools.iter().enumerate() {
        write_pool(p, up.reborrow().get(i as u32));
    }

    let mut rp = b.reborrow().init_remove_pools(d.remove_pools.len() as u32);
    for (i, &id) in d.remove_pools.iter().enumerate() {
        rp.set(i as u32, id);
    }

    let mut uo = b
        .reborrow()
        .init_upsert_acting_overrides(d.upsert_acting_overrides.len() as u32);
    for (i, (pool_id, pg_id, devs)) in d.upsert_acting_overrides.iter().enumerate() {
        let mut ob = uo.reborrow().get(i as u32);
        ob.set_pool_id(*pool_id);
        ob.set_pg_id(*pg_id);
        let mut dlist = ob.init_devices(devs.len() as u32);
        for (j, &did) in devs.iter().enumerate() {
            dlist.set(j as u32, did);
        }
    }

    let mut ro = b.init_remove_acting_overrides(d.remove_acting_overrides.len() as u32);
    for (i, (pool_id, pg_id)) in d.remove_acting_overrides.iter().enumerate() {
        let mut kb = ro.reborrow().get(i as u32);
        kb.set_pool_id(*pool_id);
        kb.set_pg_id(*pg_id);
    }
}

fn read_map_delta(r: cp::map_delta::Reader<'_>) -> Result<MapDelta, MapError> {
    let mut upsert_nodes = Vec::new();
    for nr in r
        .get_upsert_nodes()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        upsert_nodes.push(read_node_record(nr)?);
    }
    let mut remove_nodes = Vec::new();
    for id in r
        .get_remove_nodes()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        remove_nodes.push(id);
    }
    let mut upsert_pools = Vec::new();
    for pr in r
        .get_upsert_pools()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        upsert_pools.push(read_pool(pr)?);
    }
    let mut remove_pools = Vec::new();
    for id in r
        .get_remove_pools()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        remove_pools.push(id);
    }
    let mut upsert_acting_overrides = Vec::new();
    for ov in r
        .get_upsert_acting_overrides()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        let dlist = ov.get_devices().map_err(|e| capnp_err(e.to_string()))?;
        let mut devs = Vec::with_capacity(dlist.len() as usize);
        for d in dlist.iter() {
            devs.push(d);
        }
        upsert_acting_overrides.push((ov.get_pool_id(), ov.get_pg_id(), devs));
    }
    let mut remove_acting_overrides = Vec::new();
    for k in r
        .get_remove_acting_overrides()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        remove_acting_overrides.push((k.get_pool_id(), k.get_pg_id()));
    }
    Ok(MapDelta {
        from_epoch: r.get_from_epoch(),
        to_epoch: r.get_to_epoch(),
        upsert_nodes,
        remove_nodes,
        upsert_pools,
        remove_pools,
        upsert_acting_overrides,
        remove_acting_overrides,
    })
}

fn write_cluster_map(map: &ClusterMap, mut b: cp::cluster_map::Builder<'_>) {
    let uuid_bytes = map.cluster_uuid.to_le_bytes();
    b.set_cluster_uuid(&uuid_bytes);
    b.set_map_epoch(map.map_epoch);

    let mut nodes = b.reborrow().init_nodes(map.nodes.len() as u32);
    for (i, n) in map.nodes.values().enumerate() {
        write_node_record(n, nodes.reborrow().get(i as u32));
    }

    let mut pools = b.reborrow().init_pools(map.pools.len() as u32);
    for (i, p) in map.pools.values().enumerate() {
        write_pool(p, pools.reborrow().get(i as u32));
    }

    let mut overrides = b
        .reborrow()
        .init_acting_overrides(map.acting_overrides.len() as u32);
    for (i, ((pool_id, pg_id), devs)) in map.acting_overrides.iter().enumerate() {
        let mut ob = overrides.reborrow().get(i as u32);
        ob.set_pool_id(*pool_id);
        ob.set_pg_id(*pg_id);
        let mut dlist = ob.init_devices(devs.len() as u32);
        for (j, &did) in devs.iter().enumerate() {
            dlist.set(j as u32, did);
        }
    }
}

fn read_cluster_map(r: cp::cluster_map::Reader<'_>) -> Result<ClusterMap, MapError> {
    let uuid_slice = r
        .get_cluster_uuid()
        .map_err(|e| capnp_err(e.to_string()))?;
    let uuid_bytes: [u8; 16] = uuid_slice
        .try_into()
        .map_err(|_| capnp_err("cluster_uuid must be 16 bytes"))?;
    let mut nodes = BTreeMap::new();
    for nr in r
        .get_nodes()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        let node = read_node_record(nr)?;
        nodes.insert(node.node_id, node);
    }

    let mut pools = BTreeMap::new();
    for pr in r
        .get_pools()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        let pool = read_pool(pr)?;
        pools.insert(pool.pool_id, pool);
    }

    let mut acting_overrides = BTreeMap::new();
    for ov in r
        .get_acting_overrides()
        .map_err(|e| capnp_err(e.to_string()))?
        .iter()
    {
        let dlist = ov.get_devices().map_err(|e| capnp_err(e.to_string()))?;
        let mut devs = Vec::with_capacity(dlist.len() as usize);
        for d in dlist.iter() {
            devs.push(d);
        }
        acting_overrides.insert((ov.get_pool_id(), ov.get_pg_id()), devs);
    }

    Ok(ClusterMap {
        cluster_uuid: u128::from_le_bytes(uuid_bytes),
        map_epoch: r.get_map_epoch(),
        nodes,
        pools,
        acting_overrides,
    })
}

fn build_cnode_command_msg(cmd: &CnodeCommand) -> Builder<HeapAllocator> {
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<cp::cnode_command::Builder<'_>>();
    match cmd {
        CnodeCommand::RegisterNode {
            node_id,
            addr,
            failure_domain,
            devices,
            lease_until_ms,
        } => {
            let mut b = root.init_register_node();
            b.set_node_id(*node_id);
            b.set_addr(addr.as_str());
            write_failure_domain(
                failure_domain,
                b.reborrow()
                    .init_failure_domain(failure_domain.0.len() as u32),
            );
            let mut dlist = b.reborrow().init_devices(devices.len() as u32);
            for (i, d) in devices.iter().enumerate() {
                write_device(d, dlist.reborrow().get(i as u32));
            }
            b.set_lease_until_ms(*lease_until_ms);
        }
        CnodeCommand::Heartbeat {
            node_id,
            lease_until_ms,
            device_used,
        } => {
            let mut b = root.init_heartbeat();
            b.set_node_id(*node_id);
            b.set_lease_until_ms(*lease_until_ms);
            let mut ulist = b.init_device_used(device_used.len() as u32);
            for (i, (did, used)) in device_used.iter().enumerate() {
                let mut ub = ulist.reborrow().get(i as u32);
                ub.set_device_id(*did);
                ub.set_used_bytes(*used);
            }
        }
        CnodeCommand::ExpireLeases { now_ms } => root.set_expire_leases(*now_ms),
        CnodeCommand::SetNodeState { node_id, state } => {
            let mut b = root.init_set_node_state();
            b.set_node_id(*node_id);
            b.set_state(node_state_to_cp(*state));
        }
        CnodeCommand::SetDeviceState {
            node_id,
            device_id,
            state,
        } => {
            let mut b = root.init_set_device_state();
            b.set_node_id(*node_id);
            b.set_device_id(*device_id);
            b.set_state(dev_state_to_cp(*state));
        }
        CnodeCommand::CreatePool {
            pool_id,
            name,
            policy,
            pg_count,
        } => {
            let mut b = root.init_create_pool();
            b.set_pool_id(*pool_id);
            b.set_name(name.as_str());
            write_policy(policy, b.reborrow().init_policy());
            b.set_pg_count(*pg_count);
        }
        CnodeCommand::SetActingOverride {
            pool_id,
            pg_id,
            devices,
        } => {
            let mut b = root.init_set_acting_override();
            b.set_pool_id(*pool_id);
            b.set_pg_id(*pg_id);
            let mut dlist = b.init_devices(devices.len() as u32);
            for (i, &did) in devices.iter().enumerate() {
                dlist.set(i as u32, did);
            }
        }
        CnodeCommand::ClearActingOverride { pool_id, pg_id } => {
            let mut b = root.init_clear_acting_override();
            b.set_pool_id(*pool_id);
            b.set_pg_id(*pg_id);
        }
        CnodeCommand::AcquireLease {
            key,
            owner,
            lease_until_ms,
            now_ms,
        } => {
            let mut b = root.init_acquire_lease();
            b.set_key(key.as_str());
            b.set_owner(*owner);
            b.set_lease_until_ms(*lease_until_ms);
            b.set_now_ms(*now_ms);
        }
        CnodeCommand::ReleaseLease {
            key,
            owner,
            lease_epoch,
        } => {
            let mut b = root.init_release_lease();
            b.set_key(key.as_str());
            b.set_owner(*owner);
            b.set_lease_epoch(*lease_epoch);
        }
        CnodeCommand::KvTxn { compares, ops } => {
            let mut b = root.init_kv_txn();
            let mut clist = b.reborrow().init_compares(compares.len() as u32);
            for (i, cmp) in compares.iter().enumerate() {
                let mut cb = clist.reborrow().get(i as u32);
                match cmp {
                    KvCompare::Exists(k) => cb.set_exists(k.as_str()),
                    KvCompare::NotExists(k) => cb.set_not_exists(k.as_str()),
                    KvCompare::VersionEq { key, version } => {
                        let mut vb = cb.init_version_eq();
                        vb.set_key(key.as_str());
                        vb.set_version(*version);
                    }
                    KvCompare::LeaseEpochEq { lease_key, epoch } => {
                        let mut lb = cb.init_lease_epoch_eq();
                        lb.set_lease_key(lease_key.as_str());
                        lb.set_epoch(*epoch);
                    }
                }
            }
            let mut olist = b.init_ops(ops.len() as u32);
            for (i, op) in ops.iter().enumerate() {
                let mut ob = olist.reborrow().get(i as u32);
                match op {
                    KvOp::Put {
                        key,
                        value,
                        lease_key,
                    } => {
                        let mut pb = ob.init_put();
                        pb.set_key(key.as_str());
                        pb.set_value(value.as_slice());
                        if let Some(lk) = lease_key {
                            pb.set_has_lease_key(true);
                            pb.set_lease_key(lk.as_str());
                        } else {
                            pb.set_has_lease_key(false);
                        }
                    }
                    KvOp::Delete { key } => ob.set_delete(key.as_str()),
                }
            }
        }
        CnodeCommand::NoOp => root.set_no_op(()),
    }
    msg
}

fn read_cnode_command(r: cp::cnode_command::Reader<'_>) -> Result<CnodeCommand, MapError> {
    Ok(match r.which().map_err(|e| capnp_err(e.to_string()))? {
        cp::cnode_command::RegisterNode(c) => {
            let fd = read_failure_domain(
                c.get_failure_domain()
                    .map_err(|e| capnp_err(e.to_string()))?,
            )?;
            let dlist = c.get_devices().map_err(|e| capnp_err(e.to_string()))?;
            let mut devices = Vec::with_capacity(dlist.len() as usize);
            for d in dlist.iter() {
                devices.push(read_device(d)?);
            }
            CnodeCommand::RegisterNode {
                node_id: c.get_node_id(),
                addr: read_text(c.get_addr())?,
                failure_domain: fd,
                devices,
                lease_until_ms: c.get_lease_until_ms(),
            }
        }
        cp::cnode_command::Heartbeat(c) => {
            let ulist = c.get_device_used().map_err(|e| capnp_err(e.to_string()))?;
            let mut device_used = Vec::with_capacity(ulist.len() as usize);
            for u in ulist.iter() {
                device_used.push((u.get_device_id(), u.get_used_bytes()));
            }
            CnodeCommand::Heartbeat {
                node_id: c.get_node_id(),
                lease_until_ms: c.get_lease_until_ms(),
                device_used,
            }
        }
        cp::cnode_command::ExpireLeases(now_ms) => CnodeCommand::ExpireLeases { now_ms },
        cp::cnode_command::SetNodeState(c) => CnodeCommand::SetNodeState {
            node_id: c.get_node_id(),
            state: node_state_from_cp(c.get_state().map_err(|e| capnp_err(e.to_string()))?),
        },
        cp::cnode_command::SetDeviceState(c) => CnodeCommand::SetDeviceState {
            node_id: c.get_node_id(),
            device_id: c.get_device_id(),
            state: dev_state_from_cp(c.get_state().map_err(|e| capnp_err(e.to_string()))?),
        },
        cp::cnode_command::CreatePool(c) => CnodeCommand::CreatePool {
            pool_id: c.get_pool_id(),
            name: read_text(c.get_name())?,
            policy: read_policy(c.get_policy().map_err(|e| capnp_err(e.to_string()))?)?,
            pg_count: c.get_pg_count(),
        },
        cp::cnode_command::SetActingOverride(c) => {
            let dlist = c.get_devices().map_err(|e| capnp_err(e.to_string()))?;
            let mut devices = Vec::with_capacity(dlist.len() as usize);
            for d in dlist.iter() {
                devices.push(d);
            }
            CnodeCommand::SetActingOverride {
                pool_id: c.get_pool_id(),
                pg_id: c.get_pg_id(),
                devices,
            }
        }
        cp::cnode_command::ClearActingOverride(c) => CnodeCommand::ClearActingOverride {
            pool_id: c.get_pool_id(),
            pg_id: c.get_pg_id(),
        },
        cp::cnode_command::AcquireLease(c) => CnodeCommand::AcquireLease {
            key: read_text(c.get_key())?,
            owner: c.get_owner(),
            lease_until_ms: c.get_lease_until_ms(),
            now_ms: c.get_now_ms(),
        },
        cp::cnode_command::ReleaseLease(c) => CnodeCommand::ReleaseLease {
            key: read_text(c.get_key())?,
            owner: c.get_owner(),
            lease_epoch: c.get_lease_epoch(),
        },
        cp::cnode_command::KvTxn(c) => {
            let clist = c.get_compares().map_err(|e| capnp_err(e.to_string()))?;
            let mut compares = Vec::with_capacity(clist.len() as usize);
            for cmp in clist.iter() {
                compares.push(match cmp.which().map_err(|e| capnp_err(e.to_string()))? {
                    cp::kv_compare::Exists(k) => KvCompare::Exists(read_text(k)?),
                    cp::kv_compare::NotExists(k) => KvCompare::NotExists(read_text(k)?),
                    cp::kv_compare::VersionEq(v) => KvCompare::VersionEq {
                        key: read_text(v.get_key())?,
                        version: v.get_version(),
                    },
                    cp::kv_compare::LeaseEpochEq(l) => KvCompare::LeaseEpochEq {
                        lease_key: read_text(l.get_lease_key())?,
                        epoch: l.get_epoch(),
                    },
                });
            }
            let olist = c.get_ops().map_err(|e| capnp_err(e.to_string()))?;
            let mut ops = Vec::with_capacity(olist.len() as usize);
            for op in olist.iter() {
                ops.push(match op.which().map_err(|e| capnp_err(e.to_string()))? {
                    cp::kv_op::Put(p) => {
                        let lease_key = if p.get_has_lease_key() {
                            Some(read_text(p.get_lease_key())?)
                        } else {
                            None
                        };
                        KvOp::Put {
                            key: read_text(p.get_key())?,
                            value: p
                                .get_value()
                                .map_err(|e| capnp_err(e.to_string()))?
                                .to_vec(),
                            lease_key,
                        }
                    }
                    cp::kv_op::Delete(k) => KvOp::Delete {
                        key: read_text(k)?,
                    },
                });
            }
            CnodeCommand::KvTxn { compares, ops }
        }
        cp::cnode_command::NoOp(()) => CnodeCommand::NoOp,
    })
}

// ---------------------------------------------------------------------------
// Public codec impls on domain / wire types
// ---------------------------------------------------------------------------

impl ClusterMap {
    /// Encode as unpacked Cap'n Proto for RPC transport (`OP_GET_MAP`).
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let root = msg.init_root::<cp::cluster_map::Builder<'_>>();
        write_cluster_map(self, root);
        encode_unpacked(&msg)
    }

    /// Decode from unpacked Cap'n Proto bytes.
    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::cluster_map::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        read_cluster_map(root)
    }
}

impl CnodeState {
    /// Encode as packed Cap'n Proto for durable Raft snapshots.
    pub fn to_capnp_packed(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::cnode_state::Builder<'_>>();
        write_cluster_map(&self.map, root.reborrow().init_map());
        let mut kv_list = root.reborrow().init_kv(self.kv.len() as u32);
        for (i, (k, v)) in self.kv.iter().enumerate() {
            write_kv_entry(k, v, kv_list.reborrow().get(i as u32));
        }
        let mut leases_list = root.init_leases(self.leases.len() as u32);
        for (i, rec) in self.leases.values().enumerate() {
            write_lease_record(rec, leases_list.reborrow().get(i as u32));
        }
        encode_packed(&msg)
    }

    /// Decode from packed Cap'n Proto Raft snapshot bytes.
    pub fn from_capnp_packed(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_packed(bytes)?;
        let root = reader
            .get_root::<cp::cnode_state::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        let map = read_cluster_map(root.get_map().map_err(|e| capnp_err(e.to_string()))?)?;
        let kv_list = root.get_kv().map_err(|e| capnp_err(e.to_string()))?;
        let mut kv = BTreeMap::new();
        for e in kv_list.iter() {
            let (k, v) = read_kv_entry(e)?;
            kv.insert(k, v);
        }
        let leases_list = root.get_leases().map_err(|e| capnp_err(e.to_string()))?;
        let mut leases = BTreeMap::new();
        for r in leases_list.iter() {
            let rec = read_lease_record(r)?;
            leases.insert(rec.key.clone(), rec);
        }
        Ok(Self { map, kv, leases })
    }
}

impl CnodeCommand {
    /// Encode as unpacked Cap'n Proto for RPC transport (`OP_PROPOSE`).
    pub fn to_capnp(&self) -> Vec<u8> {
        let msg = build_cnode_command_msg(self);
        encode_unpacked(&msg)
    }

    /// Decode from unpacked Cap'n Proto RPC bytes.
    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::cnode_command::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        read_cnode_command(root)
    }

    /// Encode as packed Cap'n Proto for durable Raft log storage.
    pub fn to_capnp_packed(&self) -> Vec<u8> {
        let msg = build_cnode_command_msg(self);
        encode_packed(&msg)
    }

    /// Decode from packed Cap'n Proto Raft log bytes.
    pub fn from_capnp_packed(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_packed(bytes)?;
        let root = reader
            .get_root::<cp::cnode_command::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        read_cnode_command(root)
    }
}

impl CnodeStatus {
    /// Encode as unpacked Cap'n Proto for RPC transport (`OP_STATUS`).
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::cnode_status::Builder<'_>>();
        root.set_node_id(self.node_id);
        root.set_role(self.role.as_str());
        root.set_leader_id(self.leader_id);
        if let Some(addr) = &self.leader_addr {
            root.set_has_leader_addr(true);
            root.set_leader_addr(addr.as_str());
        } else {
            root.set_has_leader_addr(false);
        }
        root.set_term(self.term);
        root.set_commit_index(self.commit_index);
        root.set_applied_index(self.applied_index);
        root.set_map_epoch(self.map_epoch);
        root.set_nodes(self.nodes as u64);
        root.set_pools(self.pools as u64);
        root.set_protocol_version(self.protocol_version);
        encode_unpacked(&msg)
    }

    /// Decode from unpacked Cap'n Proto RPC bytes.
    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::cnode_status::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        let leader_addr = if root.get_has_leader_addr() {
            Some(read_text(root.get_leader_addr())?)
        } else {
            None
        };
        let pv = root.get_protocol_version();
        Ok(Self {
            node_id: root.get_node_id(),
            role: read_text(root.get_role())?,
            leader_id: root.get_leader_id(),
            leader_addr,
            term: root.get_term(),
            commit_index: root.get_commit_index(),
            applied_index: root.get_applied_index(),
            map_epoch: root.get_map_epoch(),
            nodes: root.get_nodes() as usize,
            pools: root.get_pools() as usize,
            protocol_version: if pv == 0 {
                MORZE_PROTOCOL_VERSION
            } else {
                pv
            },
        })
    }
}

impl ConfChangeReq {
    /// Encode as unpacked Cap'n Proto for RPC transport (`OP_CONF_CHANGE`).
    pub fn to_capnp(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::conf_change_req::Builder<'_>>();
        match self {
            ConfChangeReq::AddVoter { id, addr } => {
                let mut b = root.init_add_voter();
                b.set_id(*id);
                b.set_addr(addr.as_str());
            }
            ConfChangeReq::RemoveVoter { id } => root.set_remove_voter(*id),
        }
        encode_unpacked(&msg)
    }

    /// Decode from unpacked Cap'n Proto RPC bytes.
    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::conf_change_req::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        match root.which().map_err(|e| capnp_err(e.to_string()))? {
            cp::conf_change_req::AddVoter(a) => Ok(ConfChangeReq::AddVoter {
                id: a.get_id(),
                addr: read_text(a.get_addr())?,
            }),
            cp::conf_change_req::RemoveVoter(id) => Ok(ConfChangeReq::RemoveVoter { id }),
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
    fn state_and_map_capnp_roundtrip() {
        let st = sample_state();
        let st_bytes = st.to_capnp_packed();
        let st_dec = CnodeState::from_capnp_packed(&st_bytes).unwrap();
        assert_eq!(st_dec, st);

        let map_bytes = st.map.to_capnp();
        let map_dec = ClusterMap::from_capnp(&map_bytes).unwrap();
        assert_eq!(map_dec, st.map);
    }

    #[test]
    fn commands_and_wire_capnp_roundtrip() {
        let cmds = vec![
            CnodeCommand::RegisterNode {
                node_id: 7,
                addr: "10.0.0.7:8000".to_string(),
                failure_domain: FailureDomain(vec![("zone".to_string(), "z1".to_string())]),
                devices: vec![DeviceRecord {
                    device_id: 42,
                    udp_port: 9042,
                    caps: DriveCaps {
                        device_class: DeviceClass::Zns,
                        alloc_unit_bytes: 2 * 1024 * 1024,
                        lanes: 2,
                    },
                    shard_count: 4,
                    capacity_bytes: 1 << 32,
                    used_bytes: 8192,
                    state: DeviceState::Degraded,
                    rdma: None,
                }],
                lease_until_ms: 12345,
            },
            CnodeCommand::Heartbeat {
                node_id: 7,
                lease_until_ms: 23456,
                device_used: vec![(42, 16384)],
            },
            CnodeCommand::ExpireLeases { now_ms: 1234 },
            CnodeCommand::SetNodeState {
                node_id: 7,
                state: NodeState::Draining,
            },
            CnodeCommand::SetDeviceState {
                node_id: 7,
                device_id: 42,
                state: DeviceState::Out,
            },
            CnodeCommand::CreatePool {
                pool_id: 2,
                name: "ec-pool".to_string(),
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "host".to_string(),
                    flush_policy: FlushPolicy::Delayed { max_ms: 50 },
                    default_protection: ProtectionSpec::Ec {
                        k: 4,
                        m: 2,
                        stripe_unit: 65536,
                    },
                    allowed_protections: vec![ProtectionSpec::Ec {
                        k: 4,
                        m: 2,
                        stripe_unit: 65536,
                    }],
                    max_bytes: None,
                    domain_constraints: vec![],
                    is_meta: false,
                },
                pg_count: 32,
            },
            CnodeCommand::SetActingOverride {
                pool_id: 2,
                pg_id: 1,
                devices: vec![42, 43],
            },
            CnodeCommand::ClearActingOverride {
                pool_id: 2,
                pg_id: 1,
            },
            CnodeCommand::AcquireLease {
                key: "l/1".to_string(),
                owner: 7,
                lease_until_ms: 9999,
                now_ms: 1000,
            },
            CnodeCommand::ReleaseLease {
                key: "l/1".to_string(),
                owner: 1,
                lease_epoch: 2,
            },
            CnodeCommand::KvTxn {
                compares: vec![
                    KvCompare::Exists("a".to_string()),
                    KvCompare::NotExists("b".to_string()),
                    KvCompare::VersionEq {
                        key: "c".to_string(),
                        version: 3,
                    },
                    KvCompare::LeaseEpochEq {
                        lease_key: "l/1".to_string(),
                        epoch: 2,
                    },
                ],
                ops: vec![
                    KvOp::Put {
                        key: "a".to_string(),
                        value: vec![1, 2, 3],
                        lease_key: Some("l/1".to_string()),
                    },
                    KvOp::Delete {
                        key: "k/1".to_string(),
                    },
                ],
            },
            CnodeCommand::NoOp,
        ];
        for cmd in cmds {
            let unpacked = cmd.to_capnp();
            assert_eq!(CnodeCommand::from_capnp(&unpacked).unwrap(), cmd);
            let packed = cmd.to_capnp_packed();
            assert_eq!(CnodeCommand::from_capnp_packed(&packed).unwrap(), cmd);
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
        assert_eq!(CnodeStatus::from_capnp(&status.to_capnp()).unwrap(), status);

        let cc_add = ConfChangeReq::AddVoter {
            id: 4,
            addr: "127.0.0.1:7004".to_string(),
        };
        assert_eq!(
            ConfChangeReq::from_capnp(&cc_add.to_capnp()).unwrap(),
            cc_add
        );
        let cc_rm = ConfChangeReq::RemoveVoter { id: 4 };
        assert_eq!(
            ConfChangeReq::from_capnp(&cc_rm.to_capnp()).unwrap(),
            cc_rm
        );

        let gm = GetMapReq {
            since_epoch: 42,
            chunk_offset: 1024,
            max_chunk_bytes: 512 * 1024,
            expected_epoch: 43,
        };
        assert_eq!(GetMapReq::from_capnp(&gm.to_capnp()).unwrap(), gm);

        let gmr_unchanged = GetMapResp {
            map_epoch: 42,
            body: GetMapBody::Unchanged,
        };
        assert_eq!(
            GetMapResp::from_capnp(&gmr_unchanged.to_capnp()).unwrap(),
            gmr_unchanged
        );

        let gmr_chunk = GetMapResp {
            map_epoch: 43,
            body: GetMapBody::Chunk {
                offset: 512,
                total_bytes: 2048,
                has_more: true,
                data: vec![7, 8, 9, 10],
            },
        };
        assert_eq!(
            GetMapResp::from_capnp(&gmr_chunk.to_capnp()).unwrap(),
            gmr_chunk
        );

        let mut delta_st = CnodeState::new(99);
        let (_, d1) = delta_st
            .apply_with_delta(CnodeCommand::RegisterNode {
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
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                }],
                lease_until_ms: 5000,
            })
            .unwrap();
        let d1 = d1.expect("register node produces delta");
        let base_map = delta_st.map.clone();
        let (_, d2) = delta_st
            .apply_with_delta(CnodeCommand::SetDeviceState {
                node_id: 1,
                device_id: 10,
                state: DeviceState::Out,
            })
            .unwrap();
        let d2 = d2.expect("set device state produces delta");
        let gmr_deltas = GetMapResp {
            map_epoch: delta_st.map.map_epoch,
            body: GetMapBody::Deltas(vec![d1.clone(), d2.clone()]),
        };
        let dec_deltas = GetMapResp::from_capnp(&gmr_deltas.to_capnp()).unwrap();
        assert_eq!(dec_deltas, gmr_deltas);

        let mut rebuilt = ClusterMap::new(99);
        rebuilt.apply_delta(&d1).unwrap();
        assert_eq!(rebuilt, base_map);
        rebuilt.apply_delta(&d2).unwrap();
        assert_eq!(rebuilt, delta_st.map);
        assert!(rebuilt.apply_delta(&d1).is_err());

        let kg = KvGetReq {
            key: "k/1".to_string(),
        };
        assert_eq!(KvGetReq::from_capnp(&kg.to_capnp()).unwrap(), kg);

        let kv_entry = (
            "k/1".to_string(),
            KvEntry {
                value: vec![1, 2, 3],
                version: 5,
                lease_key: Some("l/1".to_string()),
            },
        );
        let kgr_some = KvGetResp {
            entry: Some(kv_entry.clone()),
        };
        assert_eq!(KvGetResp::from_capnp(&kgr_some.to_capnp()).unwrap(), kgr_some);
        let kgr_none = KvGetResp { entry: None };
        assert_eq!(KvGetResp::from_capnp(&kgr_none.to_capnp()).unwrap(), kgr_none);

        let kl = KvListReq {
            prefix: "k/".to_string(),
            cursor: "k/0".to_string(),
            limit: 128,
        };
        assert_eq!(KvListReq::from_capnp(&kl.to_capnp()).unwrap(), kl);
        let klr = KvListResp {
            entries: vec![kv_entry],
            has_more: true,
            next_cursor: "k/1".to_string(),
        };
        assert_eq!(KvListResp::from_capnp(&klr.to_capnp()).unwrap(), klr);

        let lg = LeaseGetReq {
            key: "l/1".to_string(),
        };
        assert_eq!(LeaseGetReq::from_capnp(&lg.to_capnp()).unwrap(), lg);
        let lease_rec = LeaseRecord {
            key: "l/1".to_string(),
            owner: Some(9),
            lease_epoch: 3,
            lease_until_ms: 9999,
        };
        let lgr_some = LeaseGetResp {
            record: Some(lease_rec.clone()),
        };
        assert_eq!(
            LeaseGetResp::from_capnp(&lgr_some.to_capnp()).unwrap(),
            lgr_some
        );
        let lgr_none = LeaseGetResp { record: None };
        assert_eq!(
            LeaseGetResp::from_capnp(&lgr_none.to_capnp()).unwrap(),
            lgr_none
        );

        let ll = LeaseListReq {
            prefix: "l/".to_string(),
            cursor: "l/0".to_string(),
            limit: 64,
        };
        assert_eq!(LeaseListReq::from_capnp(&ll.to_capnp()).unwrap(), ll);
        let llr = LeaseListResp {
            records: vec![lease_rec],
            has_more: true,
            next_cursor: "l/1".to_string(),
        };
        assert_eq!(LeaseListResp::from_capnp(&llr.to_capnp()).unwrap(), llr);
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
        let encoded = status.to_capnp();
        let decoded = CnodeStatus::from_capnp(&encoded).unwrap();
        assert_eq!(decoded.protocol_version, MORZE_PROTOCOL_VERSION);

        // Old payload with protocol_version == 0 defaults to MORZE_PROTOCOL_VERSION.
        let legacy = CnodeStatus {
            protocol_version: 0,
            ..status.clone()
        };
        let dec_legacy = CnodeStatus::from_capnp(&legacy.to_capnp()).unwrap();
        assert_eq!(dec_legacy.protocol_version, MORZE_PROTOCOL_VERSION);

        // Explicit non-default version is preserved verbatim.
        let future = CnodeStatus {
            protocol_version: 42,
            ..status
        };
        let dec_future = CnodeStatus::from_capnp(&future.to_capnp()).unwrap();
        assert_eq!(dec_future.protocol_version, 42);
    }

    #[test]
    fn packed_read_rejects_huge_segment_header() {
        // Packed 8-byte header word: segment_count - 1 = 0, segment_0_words = 0x1000_0000 (2 GiB).
        let huge_segment = [0x80u8, 0x10];
        match read_packed(&huge_segment) {
            Err(MapError::ProtoDecode(_)) => {}
            Err(err) => panic!("unexpected error variant: {err:?}"),
            Ok(_) => panic!("expected huge_segment to be rejected"),
        }

        // Packed 8-byte header word: segment_count - 1 = 0x0100_0000 (huge segment table).
        let huge_count = [0x08u8, 0x01];
        match read_packed(&huge_count) {
            Err(MapError::ProtoDecode(_)) => {}
            Err(err) => panic!("unexpected error variant: {err:?}"),
            Ok(_) => panic!("expected huge_count to be rejected"),
        }
    }
}
