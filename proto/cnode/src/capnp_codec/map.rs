//! Cap'n Proto codecs for `ClusterMap`, nodes, devices, pools, and `MapDelta`.

use std::collections::BTreeMap;

use capnp::message::Builder;
use morze_placement::{DeviceClass, DomainConstraint, FlushPolicy};

use crate::cnode_capnp as cp;
use crate::map::{
    validate_pg_count, ClusterMap, DeviceRecord, DeviceState, DriveCaps, FailureDomain, MapDelta,
    MapError, NodeRecord, NodeState, Pool, PoolPolicy, ProtectionSpec, RdmaCaps, RdmaTransport,
};

use super::{
    capnp_err, check_list_len, encode_unpacked, read_text, read_unpacked, MAX_ACTING_OVERRIDES,
    MAX_DEVICES_PER_NODE, MAX_LIST_LEN, MAX_NODES, MAX_POOLS,
};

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

pub(crate) fn node_state_to_cp(s: NodeState) -> cp::NodeState {
    match s {
        NodeState::Up => cp::NodeState::Up,
        NodeState::Draining => cp::NodeState::Draining,
        NodeState::Down => cp::NodeState::Down,
    }
}

pub(crate) fn node_state_from_cp(s: cp::NodeState) -> NodeState {
    match s {
        cp::NodeState::Up => NodeState::Up,
        cp::NodeState::Draining => NodeState::Draining,
        cp::NodeState::Down => NodeState::Down,
    }
}

pub(crate) fn dev_state_to_cp(s: DeviceState) -> cp::DeviceState {
    match s {
        DeviceState::In => cp::DeviceState::InState,
        DeviceState::Out => cp::DeviceState::Out,
        DeviceState::Degraded => cp::DeviceState::Degraded,
    }
}

pub(crate) fn dev_state_from_cp(s: cp::DeviceState) -> DeviceState {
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

pub(crate) fn write_failure_domain(
    fd: &FailureDomain,
    mut list: capnp::struct_list::Builder<'_, cp::failure_domain_entry::Owned>,
) {
    for (i, (k, v)) in fd.0.iter().enumerate() {
        let mut entry = list.reborrow().get(i as u32);
        entry.set_key(k.as_str());
        entry.set_value(v.as_str());
    }
}

pub(crate) fn read_failure_domain(
    list: capnp::struct_list::Reader<'_, cp::failure_domain_entry::Owned>,
) -> Result<FailureDomain, MapError> {
    let n = check_list_len(list.len(), MAX_LIST_LEN, "failure_domain")?;
    let mut out = Vec::with_capacity(n);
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

pub(crate) fn write_device(d: &DeviceRecord, mut b: cp::device_record::Builder<'_>) {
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

pub(crate) fn read_device(r: cp::device_record::Reader<'_>) -> Result<DeviceRecord, MapError> {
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

pub(crate) fn write_policy(p: &PoolPolicy, mut b: cp::pool_policy::Builder<'_>) {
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

pub(crate) fn read_policy(r: cp::pool_policy::Reader<'_>) -> Result<PoolPolicy, MapError> {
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
    let ap_len = check_list_len(ap_list.len(), MAX_LIST_LEN, "allowed_protections")?;
    let mut allowed_protections = Vec::with_capacity(ap_len);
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
    let dc_len = check_list_len(dc_list.len(), MAX_LIST_LEN, "domain_constraints")?;
    let mut domain_constraints = Vec::with_capacity(dc_len);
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
    nb.set_down_since_ms(n.down_since_ms.unwrap_or(0));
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
    let dlist = nr.get_devices().map_err(|e| capnp_err(e.to_string()))?;
    check_list_len(dlist.len(), MAX_DEVICES_PER_NODE, "node.devices")?;
    let mut devices = BTreeMap::new();
    for dr in dlist.iter() {
        let dev = read_device(dr)?;
        devices.insert(dev.device_id, dev);
    }
    let down_since_raw = nr.get_down_since_ms();
    Ok(NodeRecord {
        node_id: nr.get_node_id(),
        addr: read_text(nr.get_addr())?,
        failure_domain: fd,
        state,
        lease_until_ms: nr.get_lease_until_ms(),
        down_since_ms: if down_since_raw == 0 {
            None
        } else {
            Some(down_since_raw)
        },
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
    let pg_count = pr.get_pg_count();
    validate_pg_count(pg_count)?;
    Ok(Pool {
        pool_id: pr.get_pool_id(),
        name: read_text(pr.get_name())?,
        policy: read_policy(pr.get_policy().map_err(|e| capnp_err(e.to_string()))?)?,
        pg_count,
    })
}

pub(crate) fn write_map_delta(d: &MapDelta, mut b: cp::map_delta::Builder<'_>) {
    b.set_from_epoch(d.from_epoch);
    b.set_to_epoch(d.to_epoch);

    let mut un = b.reborrow().init_upsert_nodes(d.upsert_nodes.len() as u32);
    for (i, n) in d.upsert_nodes.iter().enumerate() {
        write_node_record(n, un.reborrow().get(i as u32));
    }

    let mut up = b.reborrow().init_upsert_pools(d.upsert_pools.len() as u32);
    for (i, p) in d.upsert_pools.iter().enumerate() {
        write_pool(p, up.reborrow().get(i as u32));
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

pub(crate) fn read_map_delta(r: cp::map_delta::Reader<'_>) -> Result<MapDelta, MapError> {
    let un = r
        .get_upsert_nodes()
        .map_err(|e| capnp_err(e.to_string()))?;
    let un_len = check_list_len(un.len(), MAX_NODES, "delta.upsert_nodes")?;
    let mut upsert_nodes = Vec::with_capacity(un_len);
    for nr in un.iter() {
        upsert_nodes.push(read_node_record(nr)?);
    }

    let up = r
        .get_upsert_pools()
        .map_err(|e| capnp_err(e.to_string()))?;
    let up_len = check_list_len(up.len(), MAX_POOLS, "delta.upsert_pools")?;
    let mut upsert_pools = Vec::with_capacity(up_len);
    for pr in up.iter() {
        upsert_pools.push(read_pool(pr)?);
    }

    let uo = r
        .get_upsert_acting_overrides()
        .map_err(|e| capnp_err(e.to_string()))?;
    let uo_len = check_list_len(
        uo.len(),
        MAX_ACTING_OVERRIDES,
        "delta.upsert_acting_overrides",
    )?;
    let mut upsert_acting_overrides = Vec::with_capacity(uo_len);
    for ov in uo.iter() {
        let dlist = ov.get_devices().map_err(|e| capnp_err(e.to_string()))?;
        let d_len = check_list_len(dlist.len(), MAX_LIST_LEN, "acting_override.devices")?;
        let mut devs = Vec::with_capacity(d_len);
        for d in dlist.iter() {
            devs.push(d);
        }
        upsert_acting_overrides.push((ov.get_pool_id(), ov.get_pg_id(), devs));
    }

    let ro = r
        .get_remove_acting_overrides()
        .map_err(|e| capnp_err(e.to_string()))?;
    let ro_len = check_list_len(
        ro.len(),
        MAX_ACTING_OVERRIDES,
        "delta.remove_acting_overrides",
    )?;
    let mut remove_acting_overrides = Vec::with_capacity(ro_len);
    for k in ro.iter() {
        remove_acting_overrides.push((k.get_pool_id(), k.get_pg_id()));
    }

    Ok(MapDelta {
        from_epoch: r.get_from_epoch(),
        to_epoch: r.get_to_epoch(),
        upsert_nodes,
        upsert_pools,
        upsert_acting_overrides,
        remove_acting_overrides,
    })
}

pub(crate) fn write_cluster_map(map: &ClusterMap, mut b: cp::cluster_map::Builder<'_>) {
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

pub(crate) fn read_cluster_map(r: cp::cluster_map::Reader<'_>) -> Result<ClusterMap, MapError> {
    let uuid_slice = r
        .get_cluster_uuid()
        .map_err(|e| capnp_err(e.to_string()))?;
    let uuid_bytes: [u8; 16] = uuid_slice
        .try_into()
        .map_err(|_| capnp_err("cluster_uuid must be 16 bytes"))?;

    let nlist = r.get_nodes().map_err(|e| capnp_err(e.to_string()))?;
    check_list_len(nlist.len(), MAX_NODES, "cluster_map.nodes")?;
    let mut nodes = BTreeMap::new();
    for nr in nlist.iter() {
        let node = read_node_record(nr)?;
        nodes.insert(node.node_id, node);
    }

    let plist = r.get_pools().map_err(|e| capnp_err(e.to_string()))?;
    check_list_len(plist.len(), MAX_POOLS, "cluster_map.pools")?;
    let mut pools = BTreeMap::new();
    for pr in plist.iter() {
        let pool = read_pool(pr)?;
        pools.insert(pool.pool_id, pool);
    }

    let olist = r
        .get_acting_overrides()
        .map_err(|e| capnp_err(e.to_string()))?;
    check_list_len(olist.len(), MAX_ACTING_OVERRIDES, "cluster_map.acting_overrides")?;
    let mut acting_overrides = BTreeMap::new();
    for ov in olist.iter() {
        let dlist = ov.get_devices().map_err(|e| capnp_err(e.to_string()))?;
        let d_len = check_list_len(dlist.len(), MAX_LIST_LEN, "acting_override.devices")?;
        let mut devs = Vec::with_capacity(d_len);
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
