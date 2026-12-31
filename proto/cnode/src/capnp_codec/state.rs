//! Cap'n Proto codecs for `CnodeState`, `CnodeCommand`, `ProposeEnvelope`,
//! `KvEntry`, and `LeaseRecord`.

use std::collections::{BTreeMap, VecDeque};

use capnp::message::{Builder, HeapAllocator};

use crate::cnode_capnp as cp;
use crate::kv::{KvCompare, KvEntry, KvOp, LeaseRecord};
use crate::map::{validate_pg_count, CnodeCommand, MapError};
use crate::state::{CnodeState, ProposeEnvelope, MAX_APPLIED_PROPOSALS};

use super::map::{
    dev_state_from_cp, dev_state_to_cp, node_state_from_cp, node_state_to_cp, read_cluster_map,
    read_device, read_failure_domain, read_policy, write_cluster_map, write_device,
    write_failure_domain, write_policy,
};
use super::{
    capnp_err, check_list_len, encode_packed, encode_unpacked, read_packed, read_text,
    read_unpacked, MAX_DEVICES_PER_NODE, MAX_KV_ENTRIES, MAX_LEASES, MAX_LIST_LEN,
};

pub(crate) fn write_kv_entry(key: &str, e: &KvEntry, mut b: cp::kv_entry::Builder<'_>) {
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

pub(crate) fn read_kv_entry(r: cp::kv_entry::Reader<'_>) -> Result<(String, KvEntry), MapError> {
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

pub(crate) fn write_lease_record(rec: &LeaseRecord, mut b: cp::lease_record::Builder<'_>) {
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

pub(crate) fn read_lease_record(r: cp::lease_record::Reader<'_>) -> Result<LeaseRecord, MapError> {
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

fn write_cnode_command(cmd: &CnodeCommand, mut root: cp::cnode_command::Builder<'_>) {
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
        CnodeCommand::ExpireLeases {
            now_ms,
            down_out_grace_ms,
        } => {
            let mut b = root.init_expire_leases();
            b.set_now_ms(*now_ms);
            b.set_down_out_grace_ms(*down_out_grace_ms);
        }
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
            ttl_ms,
        } => {
            let mut b = root.init_acquire_lease();
            b.set_key(key.as_str());
            b.set_owner(*owner);
            b.set_lease_until_ms(*lease_until_ms);
            b.set_now_ms(*now_ms);
            b.set_ttl_ms(*ttl_ms);
        }
        CnodeCommand::RenewLease {
            key,
            owner,
            expected_epoch,
            lease_until_ms,
            now_ms,
            ttl_ms,
        } => {
            let mut b = root.init_renew_lease();
            b.set_key(key.as_str());
            b.set_owner(*owner);
            b.set_expected_epoch(*expected_epoch);
            b.set_lease_until_ms(*lease_until_ms);
            b.set_now_ms(*now_ms);
            b.set_ttl_ms(*ttl_ms);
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
        CnodeCommand::KvTxn {
            compares,
            ops,
            now_ms,
        } => {
            let mut b = root.init_kv_txn();
            b.set_now_ms(*now_ms);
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
}

fn read_cnode_command(r: cp::cnode_command::Reader<'_>) -> Result<CnodeCommand, MapError> {
    Ok(match r.which().map_err(|e| capnp_err(e.to_string()))? {
        cp::cnode_command::RegisterNode(c) => {
            let fd = read_failure_domain(
                c.get_failure_domain()
                    .map_err(|e| capnp_err(e.to_string()))?,
            )?;
            let dlist = c.get_devices().map_err(|e| capnp_err(e.to_string()))?;
            let d_len = check_list_len(dlist.len(), MAX_DEVICES_PER_NODE, "register_node.devices")?;
            let mut devices = Vec::with_capacity(d_len);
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
            let u_len = check_list_len(ulist.len(), MAX_DEVICES_PER_NODE, "heartbeat.device_used")?;
            let mut device_used = Vec::with_capacity(u_len);
            for u in ulist.iter() {
                device_used.push((u.get_device_id(), u.get_used_bytes()));
            }
            CnodeCommand::Heartbeat {
                node_id: c.get_node_id(),
                lease_until_ms: c.get_lease_until_ms(),
                device_used,
            }
        }
        cp::cnode_command::ExpireLeases(c) => CnodeCommand::ExpireLeases {
            now_ms: c.get_now_ms(),
            down_out_grace_ms: c.get_down_out_grace_ms(),
        },
        cp::cnode_command::SetNodeState(c) => CnodeCommand::SetNodeState {
            node_id: c.get_node_id(),
            state: node_state_from_cp(c.get_state().map_err(|e| capnp_err(e.to_string()))?),
        },
        cp::cnode_command::SetDeviceState(c) => CnodeCommand::SetDeviceState {
            node_id: c.get_node_id(),
            device_id: c.get_device_id(),
            state: dev_state_from_cp(c.get_state().map_err(|e| capnp_err(e.to_string()))?),
        },
        cp::cnode_command::CreatePool(c) => {
            let pg_count = c.get_pg_count();
            validate_pg_count(pg_count)?;
            CnodeCommand::CreatePool {
                pool_id: c.get_pool_id(),
                name: read_text(c.get_name())?,
                policy: read_policy(c.get_policy().map_err(|e| capnp_err(e.to_string()))?)?,
                pg_count,
            }
        }
        cp::cnode_command::SetActingOverride(c) => {
            let dlist = c.get_devices().map_err(|e| capnp_err(e.to_string()))?;
            let d_len = check_list_len(dlist.len(), MAX_LIST_LEN, "set_acting_override.devices")?;
            let mut devices = Vec::with_capacity(d_len);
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
            ttl_ms: c.get_ttl_ms(),
        },
        cp::cnode_command::RenewLease(c) => CnodeCommand::RenewLease {
            key: read_text(c.get_key())?,
            owner: c.get_owner(),
            expected_epoch: c.get_expected_epoch(),
            lease_until_ms: c.get_lease_until_ms(),
            now_ms: c.get_now_ms(),
            ttl_ms: c.get_ttl_ms(),
        },
        cp::cnode_command::ReleaseLease(c) => CnodeCommand::ReleaseLease {
            key: read_text(c.get_key())?,
            owner: c.get_owner(),
            lease_epoch: c.get_lease_epoch(),
        },
        cp::cnode_command::KvTxn(c) => {
            let now_ms = c.get_now_ms();
            let clist = c.get_compares().map_err(|e| capnp_err(e.to_string()))?;
            let c_len = check_list_len(clist.len(), MAX_LIST_LEN, "kv_txn.compares")?;
            let mut compares = Vec::with_capacity(c_len);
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
            let o_len = check_list_len(olist.len(), MAX_LIST_LEN, "kv_txn.ops")?;
            let mut ops = Vec::with_capacity(o_len);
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
            CnodeCommand::KvTxn {
                compares,
                ops,
                now_ms,
            }
        }
        cp::cnode_command::NoOp(()) => CnodeCommand::NoOp,
    })
}

fn build_cnode_command_msg(cmd: &CnodeCommand) -> Builder<HeapAllocator> {
    let mut msg = Builder::new_default();
    let root = msg.init_root::<cp::cnode_command::Builder<'_>>();
    write_cnode_command(cmd, root);
    msg
}

fn build_propose_envelope_msg(env: &ProposeEnvelope) -> Builder<HeapAllocator> {
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<cp::propose_envelope::Builder<'_>>();
    root.set_client_id_lo(env.client_id as u64);
    root.set_client_id_hi((env.client_id >> 64) as u64);
    root.set_proposal_seq(env.proposal_seq);
    write_cnode_command(&env.command, root.init_command());
    msg
}

fn read_propose_envelope(r: cp::propose_envelope::Reader<'_>) -> Result<ProposeEnvelope, MapError> {
    let client_id = (u128::from(r.get_client_id_hi()) << 64) | u128::from(r.get_client_id_lo());
    let proposal_seq = r.get_proposal_seq();
    let command = read_cnode_command(r.get_command().map_err(|e| capnp_err(e.to_string()))?)?;
    Ok(ProposeEnvelope {
        client_id,
        proposal_seq,
        command,
    })
}

impl CnodeState {
    /// Encode as packed Cap'n Proto for durable Raft snapshots.
    ///
    /// `applied_proposals` is written in exact `applied_order` FIFO order so
    /// every voter evicts identically after snapshot restore.
    pub fn to_capnp_packed(&self) -> Vec<u8> {
        let mut msg = Builder::new_default();
        let mut root = msg.init_root::<cp::cnode_state::Builder<'_>>();
        write_cluster_map(&self.map, root.reborrow().init_map());
        let mut kv_list = root.reborrow().init_kv(self.kv.len() as u32);
        for (i, (k, v)) in self.kv.iter().enumerate() {
            write_kv_entry(k, v, kv_list.reborrow().get(i as u32));
        }
        let mut leases_list = root.reborrow().init_leases(self.leases.len() as u32);
        for (i, rec) in self.leases.values().enumerate() {
            write_lease_record(rec, leases_list.reborrow().get(i as u32));
        }
        let mut ap_list = root
            .reborrow()
            .init_applied_proposals(self.applied_order.len() as u32);
        for (i, key) in self.applied_order.iter().enumerate() {
            let mut b = ap_list.reborrow().get(i as u32);
            b.set_client_id_lo(key.0 as u64);
            b.set_client_id_hi((key.0 >> 64) as u64);
            b.set_proposal_seq(key.1);
            b.set_result_epoch(self.applied_proposals.get(key).copied().unwrap_or(0));
        }
        root.set_next_lease_epoch(self.next_lease_epoch);
        root.set_next_kv_version(self.next_kv_version);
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
        check_list_len(kv_list.len(), MAX_KV_ENTRIES, "cnode_state.kv")?;
        let mut kv = BTreeMap::new();
        for e in kv_list.iter() {
            let (k, v) = read_kv_entry(e)?;
            kv.insert(k, v);
        }

        let leases_list = root.get_leases().map_err(|e| capnp_err(e.to_string()))?;
        check_list_len(leases_list.len(), MAX_LEASES, "cnode_state.leases")?;
        let mut leases = BTreeMap::new();
        for r in leases_list.iter() {
            let rec = read_lease_record(r)?;
            leases.insert(rec.key.clone(), rec);
        }

        let ap_list = root
            .get_applied_proposals()
            .map_err(|e| capnp_err(e.to_string()))?;
        let ap_len = check_list_len(
            ap_list.len(),
            MAX_APPLIED_PROPOSALS,
            "cnode_state.applied_proposals",
        )?;
        let mut applied_order = VecDeque::with_capacity(ap_len);
        let mut applied_proposals = BTreeMap::new();
        for ap in ap_list.iter() {
            let client_id =
                (u128::from(ap.get_client_id_hi()) << 64) | u128::from(ap.get_client_id_lo());
            let proposal_seq = ap.get_proposal_seq();
            let result_epoch = ap.get_result_epoch();
            let key = (client_id, proposal_seq);
            if applied_proposals.insert(key, result_epoch).is_some() {
                return Err(capnp_err("duplicate entry in applied_proposals"));
            }
            applied_order.push_back(key);
        }

        let next_lease_epoch = root.get_next_lease_epoch();
        let next_kv_version = root.get_next_kv_version();
        if next_lease_epoch == 0 || next_kv_version == 0 {
            return Err(capnp_err(
                "cnode_state next_lease_epoch and next_kv_version must be >= 1",
            ));
        }

        Ok(Self {
            map,
            kv,
            leases,
            next_lease_epoch,
            next_kv_version,
            applied_order,
            applied_proposals,
        })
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

impl ProposeEnvelope {
    /// Encode as unpacked Cap'n Proto for RPC transport (`OP_PROPOSE`).
    pub fn to_capnp(&self) -> Vec<u8> {
        let msg = build_propose_envelope_msg(self);
        encode_unpacked(&msg)
    }

    /// Decode from unpacked Cap'n Proto RPC bytes.
    pub fn from_capnp(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_unpacked(bytes)?;
        let root = reader
            .get_root::<cp::propose_envelope::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        read_propose_envelope(root)
    }

    /// Encode as packed Cap'n Proto for durable Raft log storage.
    pub fn to_capnp_packed(&self) -> Vec<u8> {
        let msg = build_propose_envelope_msg(self);
        encode_packed(&msg)
    }

    /// Decode from packed Cap'n Proto Raft log bytes.
    pub fn from_capnp_packed(bytes: &[u8]) -> Result<Self, MapError> {
        let reader = read_packed(bytes)?;
        let root = reader
            .get_root::<cp::propose_envelope::Reader<'_>>()
            .map_err(|e| capnp_err(e.to_string()))?;
        read_propose_envelope(root)
    }
}
