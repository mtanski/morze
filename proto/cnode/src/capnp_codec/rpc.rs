//! Cap'n Proto codecs for `cnode` wire RPC requests and responses.

use capnp::message::Builder;

use crate::cnode_capnp as cp;
use crate::kv::{KvEntry, LeaseRecord};
use crate::map::{MapDelta, MapError};
use crate::wire::{CnodeStatus, ConfChangeReq, MORZE_PROTOCOL_VERSION};

use super::map::{read_map_delta, write_map_delta};
use super::state::{read_kv_entry, read_lease_record, write_kv_entry, write_lease_record};
use super::{capnp_err, check_list_len, encode_unpacked, read_text, read_unpacked, MAX_LIST_LEN};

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
                let n = check_list_len(list.len(), MAX_LIST_LEN, "get_map_resp.deltas")?;
                let mut deltas = Vec::with_capacity(n);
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
        let n = check_list_len(list.len(), MAX_LIST_LEN, "kv_list_resp.entries")?;
        let mut entries = Vec::with_capacity(n);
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
        let n = check_list_len(list.len(), MAX_LIST_LEN, "lease_list_resp.records")?;
        let mut records = Vec::with_capacity(n);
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
