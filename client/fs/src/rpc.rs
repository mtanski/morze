//! `lfsnode` discovery, session pooling, typed shard failover, and RPC dispatch.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use morze_lfs_proto::model::FsShardId;
use morze_lfs_proto::wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, CODE_NOT_OWNER, OP_LFS_STATUS,
};
use morze_client_core::{open_udp_session, poll_call, RpcCallError};

use crate::shard_ops::{lease_key, shard_key};
use crate::{
    FsClient, FsClientError, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, FRAME_SIZE, FS_NODES_PREFIX,
};

/// Returns `true` only for typed shard-ownership/frozen RPC status codes.
///
/// Never inspects error message strings.
#[inline]
pub(crate) fn is_failover_rpc_code(code: u16) -> bool {
    code == CODE_NOT_OWNER
}

impl FsClient {
    /// Discover registered `lfsnode` servers from `cnode` KV prefix `fs/nodes/`.
    pub fn discover_nodes(&mut self) -> Result<Vec<LfsNodeInfo>, FsClientError> {
        let entries = self.cnode.kv_list(FS_NODES_PREFIX)?;
        let mut found = Vec::new();
        let mut nodes = BTreeMap::new();
        let mut node_lanes = BTreeMap::new();
        for (_key, entry) in entries {
            if let Ok(info) = morze_lfs_proto::disk_codec::decode_node_info_packed(&entry.value) {
                let Ok(addr) = info.addr.parse::<SocketAddr>() else {
                    continue;
                };
                let parsed_lanes: Vec<SocketAddr> = info
                    .lane_addrs
                    .iter()
                    .filter_map(|s| s.parse::<SocketAddr>().ok())
                    .collect();
                if !parsed_lanes.is_empty() {
                    node_lanes.insert(info.node_id, parsed_lanes);
                }
                nodes.insert(info.node_id, addr);
                found.push(info);
            }
        }
        self.nodes = nodes;
        self.node_lanes = node_lanes;
        Ok(found)
    }

    pub(crate) fn owner_addr(&self, node_id: u64, shard_id: FsShardId) -> Option<SocketAddr> {
        if let Some(lanes) = self.node_lanes.get(&node_id) {
            if !lanes.is_empty() {
                return Some(lanes[(shard_id as usize) % lanes.len()]);
            }
        }
        self.nodes.get(&node_id).copied()
    }

    /// Query `OP_LFS_STATUS` from a specific `lfsnode` address.
    pub fn node_status(&mut self, addr: SocketAddr) -> Result<LfsStatus, FsClientError> {
        let body = self.call_addr(addr, OP_LFS_STATUS, &[])?;
        LfsStatus::from_capnp(&body).map_err(FsClientError::Fs)
    }

    fn lookup_shard_owner_id(&mut self, shard_id: FsShardId) -> Option<u64> {
        let lkey = lease_key(shard_id);
        let lease_owner = self
            .cnode
            .lease_get(&lkey)
            .ok()
            .flatten()
            .and_then(|l| l.owner);
        lease_owner.or_else(|| {
            let skey = shard_key(shard_id);
            self.cnode
                .kv_get(&skey)
                .ok()
                .flatten()
                .and_then(|e| morze_lfs_proto::disk_codec::decode_shard_record_packed(&e.value).ok())
                .and_then(|rec| rec.leader_lfsnode)
        })
    }

    pub(crate) fn call_shard(
        &mut self,
        shard_id: FsShardId,
        mut req: FsRequest,
    ) -> Result<FsResponse, FsClientError> {
        if self.nodes.is_empty() {
            self.discover_nodes()?;
        }
        if self.nodes.is_empty() {
            return Err(FsClientError::NoNodes);
        }

        // Stamp a non-zero (client_id, request_id) pair once before any retries/failover.
        if req.request_id() == 0 {
            let cid = self.client_id;
            let rid = self.next_req_id();
            req.set_idempotency_key(cid, rid);
        }

        let op = req.op();
        let payload = req.to_capnp();

        // Try cached owner first.
        if let Some(&owner_addr) = self.shard_owners.get(&shard_id) {
            match self.call_addr(owner_addr, op, &payload) {
                Ok(body) => return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs),
                Err(FsClientError::Rpc { code, .. }) if is_failover_rpc_code(code) => {
                    self.shard_owners.remove(&shard_id);
                }
                Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                    self.shard_owners.remove(&shard_id);
                    let _ = self.discover_nodes();
                }
                Err(e) => return Err(e),
            }
        }

        // Prefer the live cnode lease owner over potentially stale shard metadata.
        if let Some(owner_id) = self.lookup_shard_owner_id(shard_id) {
            if let Some(addr) = self.owner_addr(owner_id, shard_id) {
                match self.call_addr(addr, op, &payload) {
                    Ok(body) => {
                        self.shard_owners.insert(shard_id, addr);
                        return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                    }
                    Err(FsClientError::Rpc { code, .. }) if is_failover_rpc_code(code) => {}
                    Err(FsClientError::Timeout(_)) | Err(FsClientError::Handshake(_)) => {
                        self.shard_owners.remove(&shard_id);
                        let _ = self.discover_nodes();
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // Fallback: try each known node, refreshing ownership strictly on typed failover codes.
        let addrs: Vec<SocketAddr> = self.nodes.values().copied().collect();
        let mut last_err = FsClientError::NoNodes;
        for addr in addrs {
            match self.call_addr(addr, op, &payload) {
                Ok(body) => {
                    self.shard_owners.insert(shard_id, addr);
                    return FsResponse::from_capnp(op, &body).map_err(FsClientError::Fs);
                }
                Err(FsClientError::Rpc { code, message }) if is_failover_rpc_code(code) => {
                    let _ = self.discover_nodes();
                    if let Some(owner_id) = self.lookup_shard_owner_id(shard_id) {
                        if let Some(owner_addr) = self.owner_addr(owner_id, shard_id) {
                            if owner_addr != addr {
                                match self.call_addr(owner_addr, op, &payload) {
                                    Ok(body) => {
                                        self.shard_owners.insert(shard_id, owner_addr);
                                        return FsResponse::from_capnp(op, &body)
                                            .map_err(FsClientError::Fs);
                                    }
                                    Err(FsClientError::Rpc { code: rc, .. })
                                        if is_failover_rpc_code(rc) => {}
                                    Err(e) => return Err(e),
                                }
                            }
                        }
                    }
                    if matches!(last_err, FsClientError::NoNodes) {
                        last_err = FsClientError::Rpc { code, message };
                    }
                }
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    pub(crate) fn call_addr(
        &mut self,
        addr: SocketAddr,
        op: u8,
        payload: &[u8],
    ) -> Result<Vec<u8>, FsClientError> {
        if let std::collections::btree_map::Entry::Vacant(e) = self.sessions.entry(addr) {
            let mut session =
                open_udp_session(addr, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, FRAME_SIZE, None)?;
            session.set_auth_token(crate::async_helpers::anchor_auth_bytes(&self.anchor));
            e.insert(session);
        }
        let session = self.sessions.get_mut(&addr).expect("session inserted");

        match poll_call(session, op, 0, 0, payload, self.timeout_ms, false) {
            Ok(body) => Ok(body),
            Err(RpcCallError::Timeout(ms)) => {
                self.sessions.remove(&addr);
                Err(FsClientError::Timeout(ms))
            }
            Err(RpcCallError::Handshake(msg)) => {
                self.sessions.remove(&addr);
                Err(FsClientError::Handshake(msg))
            }
            Err(RpcCallError::Submit(msg)) => Err(FsClientError::Submit(msg)),
            Err(RpcCallError::Rpc { code, message }) => Err(FsClientError::Rpc { code, message }),
            Err(RpcCallError::UnexpectedReply(kind)) => Err(FsClientError::UnexpectedReply(kind)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use morze_lfs_proto::wire::CODE_FS_ERR;

    #[test]
    fn failover_triggers_strictly_on_typed_codes() {
        assert!(is_failover_rpc_code(CODE_NOT_OWNER));
        assert!(!is_failover_rpc_code(CODE_FS_ERR));
        assert!(!is_failover_rpc_code(morze_lfs_proto::wire::CODE_NOT_FOUND));
        assert!(!is_failover_rpc_code(morze_lfs_proto::wire::CODE_CONFLICT));

        // Verify CODE_FS_ERR never triggers failover regardless of message content.
        let spoofed = FsClientError::Rpc {
            code: CODE_FS_ERR,
            message: "shard 0 held by node 2".to_string(),
        };
        match spoofed {
            FsClientError::Rpc { code, .. } => assert!(!is_failover_rpc_code(code)),
            _ => unreachable!(),
        }
    }
}
