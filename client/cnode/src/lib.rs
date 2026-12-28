//! Client library for communicating with the `cnode` cluster control plane.

pub mod discovery;
pub mod fiber_client;
pub mod sansio;
#[cfg(feature = "tokio")]
pub mod tokio_client;

pub use fiber_client::{
    cnode_get_map, cnode_kv_get, cnode_lease_get, cnode_propose, cnode_status, AsyncCnodeClient,
    CnodeFiberReactor,
};
pub use sansio::{CnodeClientCore, CnodeCompletion, CnodeOp, CnodeOpId, CnodeOutcome};
#[cfg(feature = "tokio")]
pub use tokio_client::TokioCnodeClient;

use std::collections::BTreeMap;
use std::net::SocketAddr;

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{
    ClusterMap, CnodeCommand, DeviceId, DeviceRecord, DeviceState, FailureDomain, MapEpoch, NodeId,
    NodeState, PgId, PoolId, PoolPolicy,
};
use cnode::capnp_codec::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq,
    LeaseGetResp, LeaseListReq, LeaseListResp,
};
use cnode::wire::{
    Anchor, CnodeStatus, ConfChangeReq, CODE_NOT_LEADER, CODE_VERSION_MISMATCH,
    MORZE_PROTOCOL_VERSION, OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_KV_LIST, OP_LEASE_GET,
    OP_LEASE_LIST, OP_PROPOSE, OP_STATUS,
};
use morze_client_core::{bind_addr_for, open_udp_session, poll_call, RpcCallError};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use thiserror::Error;

const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_MAX_INFLIGHT: usize = 8;
const DEFAULT_MTU: usize = 4096;
const FRAME_SIZE: usize = 65_507;
const MAX_CLUSTER_MAP_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_CNODE_PEERS: usize = 64;

#[derive(Debug, Error)]
pub enum CnodeClientError {
    #[error("no cnode peers configured")]
    NoPeers,
    #[error("failed to bind UDP socket {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        source: std::io::Error,
    },
    #[error("invalid peer address '{addr}': {source}")]
    InvalidAddr {
        addr: String,
        source: std::net::AddrParseError,
    },
    #[error("rpc submit error: {0}")]
    Submit(String),
    #[error("rpc error (code={code:#x}): {message}")]
    Rpc { code: u16, message: String },
    #[error("request timed out after {0} ms")]
    Timeout(u64),
    #[error("handshake failed: {0}")]
    Handshake(String),
    #[error("unexpected reply variant: {0}")]
    UnexpectedReply(&'static str),
    #[error("protobuf codec error: {0}")]
    Proto(String),
    #[error("not leader after {attempts} attempts across {peers} peers")]
    NotLeader { attempts: usize, peers: usize },
}

/// Client for issuing control-plane RPCs against a `cnode` cluster.
pub struct CnodeClient {
    peers: Vec<SocketAddr>,
    leader_idx: usize,
    target_addr: SocketAddr,
    session: Session<BatchIoUring>,
    auth_token: Option<Vec<u8>>,
    timeout_ms: u64,
}

pub(crate) fn anchor_auth_token(anchor: &Anchor) -> Option<Vec<u8>> {
    anchor
        .auth_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map(|t| t.as_bytes().to_vec())
}

impl CnodeClient {
    /// Construct a client from a cluster [`Anchor`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, CnodeClientError> {
        let mut peers = Vec::with_capacity(anchor.peers.len());
        for peer in &anchor.peers {
            let addr: SocketAddr =
                peer.addr
                    .parse()
                    .map_err(|source| CnodeClientError::InvalidAddr {
                        addr: peer.addr.clone(),
                        source,
                    })?;
            peers.push(addr);
        }
        Self::from_peers_with_auth(peers, anchor_auth_token(anchor))
    }

    /// Construct a client from an explicit list of `cnode` RPC addresses
    /// without handshake authentication.
    pub fn from_peers(peers: Vec<SocketAddr>) -> Result<Self, CnodeClientError> {
        Self::from_peers_with_auth(peers, None)
    }

    /// Construct a client from an explicit list of `cnode` RPC addresses and an
    /// optional handshake auth token.
    pub fn from_peers_with_auth(
        peers: Vec<SocketAddr>,
        auth_token: Option<Vec<u8>>,
    ) -> Result<Self, CnodeClientError> {
        let first = *peers.first().ok_or(CnodeClientError::NoPeers)?;
        let auth_token = auth_token.filter(|t| !t.is_empty());
        let session = open_session(first, auth_token.as_deref())?;
        Ok(Self {
            peers,
            leader_idx: 0,
            target_addr: first,
            session,
            auth_token,
            timeout_ms: DEFAULT_TIMEOUT_MS,
        })
    }

    /// Configure an optional handshake auth token for this client.
    pub fn with_auth_token(mut self, token: Option<Vec<u8>>) -> Self {
        self.auth_token = token.filter(|t| !t.is_empty());
        self.session.set_auth_token(self.auth_token.clone());
        self
    }

    /// Set the per-RPC timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Current cached leader address.
    pub fn leader_addr(&self) -> SocketAddr {
        self.peers[self.leader_idx]
    }

    /// Query status from the current leader (or next responsive peer).
    pub fn status(&mut self) -> Result<CnodeStatus, CnodeClientError> {
        let body = self.call_leader(OP_STATUS, &[])?;
        let status =
            CnodeStatus::from_capnp(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        check_protocol_version(status.protocol_version)?;
        Ok(status)
    }

    /// Query status directly from a specific `cnode` address.
    pub fn status_at(&mut self, addr: SocketAddr) -> Result<CnodeStatus, CnodeClientError> {
        let body = self.call_addr(addr, OP_STATUS, &[])?;
        let status =
            CnodeStatus::from_capnp(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        check_protocol_version(status.protocol_version)?;
        Ok(status)
    }

    /// Fetch the full cluster topology map from the leader, transparently
    /// reassembling chunked responses when the map exceeds `UNIT_BYTES`.
    pub fn get_map(&mut self, _since_epoch: u64) -> Result<ClusterMap, CnodeClientError> {
        self.fetch_full_map(None)
    }

    /// Incrementally synchronize `current` with the leader using `Unchanged`,
    /// multi-epoch `Deltas`, or chunked full-map sync when needed.
    ///
    /// Returns `Ok(true)` if `current` was updated, or `Ok(false)` if unchanged.
    pub fn sync_map(&mut self, current: &mut Option<ClusterMap>) -> Result<bool, CnodeClientError> {
        let Some(cached) = current.as_mut() else {
            let map = self.fetch_full_map(None)?;
            *current = Some(map);
            return Ok(true);
        };
        let req = GetMapReq {
            since_epoch: cached.map_epoch,
            chunk_offset: 0,
            max_chunk_bytes: 0,
            expected_epoch: 0,
        };
        let payload = req.to_capnp();
        let body = self.call_leader(OP_GET_MAP, &payload)?;
        let resp =
            GetMapResp::from_capnp(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        match resp.body {
            GetMapBody::Unchanged => Ok(false),
            GetMapBody::Deltas(deltas) => {
                let mut patched = cached.clone();
                let mut ok = true;
                for d in &deltas {
                    if patched.apply_delta(d).is_err() {
                        ok = false;
                        break;
                    }
                }
                if ok && patched.map_epoch == resp.map_epoch {
                    *cached = patched;
                    Ok(true)
                } else {
                    let full = self.fetch_full_map(None)?;
                    *cached = full;
                    Ok(true)
                }
            }
            GetMapBody::Chunk {
                offset,
                total_bytes,
                has_more,
                data,
            } => {
                let full =
                    self.fetch_full_map(Some((resp.map_epoch, offset, total_bytes, has_more, data)))?;
                *cached = full;
                Ok(true)
            }
        }
    }

    fn fetch_full_map(
        &mut self,
        initial: Option<(u64, u32, u32, bool, Vec<u8>)>,
    ) -> Result<ClusterMap, CnodeClientError> {
        const MAX_EPOCH_RETRIES: usize = 5;
        let mut first = initial;
        for _ in 0..MAX_EPOCH_RETRIES {
            let (pinned_epoch, mut offset, total_bytes, mut has_more, mut buf) =
                if let Some((epoch, off, total, more, data)) = first.take() {
                    if off != 0 {
                        let req = GetMapReq {
                            since_epoch: 0,
                            chunk_offset: 0,
                            max_chunk_bytes: 0,
                            expected_epoch: 0,
                        };
                        let body = self.call_leader(OP_GET_MAP, &req.to_capnp())?;
                        let resp = GetMapResp::from_capnp(&body)
                            .map_err(|e| CnodeClientError::Proto(e.to_string()))?;
                        match resp.body {
                            GetMapBody::Chunk {
                                offset: o,
                                total_bytes: t,
                                has_more: m,
                                data: d,
                            } => {
                                if o != 0 {
                                    continue;
                                }
                                if t > MAX_CLUSTER_MAP_BYTES as u32 {
                                    return Err(CnodeClientError::Proto(format!(
                                        "cluster map total_bytes {t} exceeds MAX_CLUSTER_MAP_BYTES ({MAX_CLUSTER_MAP_BYTES})"
                                    )));
                                }
                                let mut b = Vec::with_capacity((t as usize).min(1024 * 1024));
                                b.extend_from_slice(&d);
                                (resp.map_epoch, d.len() as u32, t, m, b)
                            }
                            _ => {
                                return Err(CnodeClientError::UnexpectedReply("GetMapResp::Chunk"));
                            }
                        }
                    } else {
                        if total > MAX_CLUSTER_MAP_BYTES as u32 {
                            return Err(CnodeClientError::Proto(format!(
                                "cluster map total_bytes {total} exceeds MAX_CLUSTER_MAP_BYTES ({MAX_CLUSTER_MAP_BYTES})"
                            )));
                        }
                        let mut b = Vec::with_capacity((total as usize).min(1024 * 1024));
                        b.extend_from_slice(&data);
                        (epoch, data.len() as u32, total, more, b)
                    }
                } else {
                    let req = GetMapReq {
                        since_epoch: 0,
                        chunk_offset: 0,
                        max_chunk_bytes: 0,
                        expected_epoch: 0,
                    };
                    let body = self.call_leader(OP_GET_MAP, &req.to_capnp())?;
                    let resp = GetMapResp::from_capnp(&body)
                        .map_err(|e| CnodeClientError::Proto(e.to_string()))?;
                    match resp.body {
                        GetMapBody::Chunk {
                            offset: o,
                            total_bytes: t,
                            has_more: m,
                            data: d,
                        } => {
                            if o != 0 {
                                continue;
                            }
                            if t > MAX_CLUSTER_MAP_BYTES as u32 {
                                return Err(CnodeClientError::Proto(format!(
                                    "cluster map total_bytes {t} exceeds MAX_CLUSTER_MAP_BYTES ({MAX_CLUSTER_MAP_BYTES})"
                                )));
                            }
                            let mut b = Vec::with_capacity((t as usize).min(1024 * 1024));
                            b.extend_from_slice(&d);
                            (resp.map_epoch, d.len() as u32, t, m, b)
                        }
                        _ => return Err(CnodeClientError::UnexpectedReply("GetMapResp::Chunk")),
                    }
                };

            let mut restarted = false;
            while has_more {
                let req = GetMapReq {
                    since_epoch: 0,
                    chunk_offset: offset,
                    max_chunk_bytes: 0,
                    expected_epoch: pinned_epoch,
                };
                let body = self.call_leader(OP_GET_MAP, &req.to_capnp())?;
                let resp = GetMapResp::from_capnp(&body)
                    .map_err(|e| CnodeClientError::Proto(e.to_string()))?;
                match resp.body {
                    GetMapBody::Chunk {
                        offset: got_off,
                        total_bytes: got_total,
                        has_more: more,
                        data,
                    } => {
                        if resp.map_epoch != pinned_epoch || got_off == 0 {
                            // Map epoch advanced mid-fetch; restart cleanly from chunk 0.
                            first = Some((resp.map_epoch, got_off, got_total, more, data));
                            restarted = true;
                            break;
                        }
                        if got_off != offset || got_total != total_bytes {
                            restarted = true;
                            break;
                        }
                        if data.is_empty() && more {
                            return Err(CnodeClientError::Proto(
                                "empty cluster map chunk with has_more=true".into(),
                            ));
                        }
                        if buf.len().saturating_add(data.len()) > total_bytes as usize {
                            return Err(CnodeClientError::Proto(format!(
                                "cluster map chunk overflows total_bytes ({total_bytes})"
                            )));
                        }
                        let next_offset = offset
                            .checked_add(data.len() as u32)
                            .ok_or_else(|| {
                                CnodeClientError::Proto(
                                    "cluster map chunk offset overflow".into(),
                                )
                            })?;
                        buf.extend_from_slice(&data);
                        offset = next_offset;
                        has_more = more;
                    }
                    _ => return Err(CnodeClientError::UnexpectedReply("GetMapResp::Chunk")),
                }
            }

            if restarted {
                continue;
            }
            return ClusterMap::from_capnp(&buf)
                .map_err(|e| CnodeClientError::Proto(e.to_string()));
        }

        Err(CnodeClientError::Proto(format!(
            "cluster map epoch changed repeatedly during chunked sync ({MAX_EPOCH_RETRIES} retries)"
        )))
    }

    /// Fetch a single KV entry by key.
    pub fn kv_get(&mut self, key: &str) -> Result<Option<KvEntry>, CnodeClientError> {
        let payload = KvGetReq {
            key: key.to_string(),
        }
        .to_capnp();
        let body = self.call_leader(OP_KV_GET, &payload)?;
        let resp =
            KvGetResp::from_capnp(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        Ok(resp.entry.map(|(_, e)| e))
    }

    /// Fetch a single page of KV entries matching `prefix` with exclusive `cursor`
    /// and maximum entry count `limit` (0 = server default).
    pub fn kv_list_page(
        &mut self,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<KvListResp, CnodeClientError> {
        let payload = KvListReq {
            prefix: prefix.to_string(),
            cursor: cursor.to_string(),
            limit,
        }
        .to_capnp();
        let body = self.call_leader(OP_KV_LIST, &payload)?;
        KvListResp::from_capnp(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))
    }

    /// List all KV entries whose keys start with `prefix`, auto-paginating
    /// transparently across multiple RPC pages.
    pub fn kv_list(&mut self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, CnodeClientError> {
        let mut out = BTreeMap::new();
        let mut cursor = String::new();
        loop {
            let page = self.kv_list_page(prefix, &cursor, 0)?;
            for (k, v) in page.entries {
                out.insert(k, v);
            }
            if !page.has_more || page.next_cursor.is_empty() || page.next_cursor <= cursor {
                break;
            }
            cursor = page.next_cursor;
        }
        Ok(out)
    }

    /// Fetch a single lease record by key.
    pub fn lease_get(&mut self, key: &str) -> Result<Option<LeaseRecord>, CnodeClientError> {
        let payload = LeaseGetReq {
            key: key.to_string(),
        }
        .to_capnp();
        let body = self.call_leader(OP_LEASE_GET, &payload)?;
        let resp =
            LeaseGetResp::from_capnp(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        Ok(resp.record)
    }

    /// Fetch a single page of lease records matching `prefix` with exclusive
    /// `cursor` and maximum entry count `limit` (0 = server default).
    pub fn lease_list_page(
        &mut self,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<LeaseListResp, CnodeClientError> {
        let payload = LeaseListReq {
            prefix: prefix.to_string(),
            cursor: cursor.to_string(),
            limit,
        }
        .to_capnp();
        let body = self.call_leader(OP_LEASE_LIST, &payload)?;
        LeaseListResp::from_capnp(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))
    }

    /// List all lease records whose keys start with `prefix`, auto-paginating
    /// transparently across multiple RPC pages.
    pub fn lease_list(
        &mut self,
        prefix: &str,
    ) -> Result<BTreeMap<String, LeaseRecord>, CnodeClientError> {
        let mut out = BTreeMap::new();
        let mut cursor = String::new();
        loop {
            let page = self.lease_list_page(prefix, &cursor, 0)?;
            for rec in page.records {
                out.insert(rec.key.clone(), rec);
            }
            if !page.has_more || page.next_cursor.is_empty() || page.next_cursor <= cursor {
                break;
            }
            cursor = page.next_cursor;
        }
        Ok(out)
    }

    /// Release a lease explicitly without bumping `map_epoch`.
    pub fn release_lease(
        &mut self,
        key: String,
        owner: NodeId,
        lease_epoch: u64,
    ) -> Result<MapEpoch, CnodeClientError> {
        self.propose(&CnodeCommand::ReleaseLease {
            key,
            owner,
            lease_epoch,
        })
    }

    /// Propose a [`CnodeCommand`] to the Raft leader and return the new map epoch.
    pub fn propose(&mut self, cmd: &CnodeCommand) -> Result<MapEpoch, CnodeClientError> {
        let payload = cmd.to_capnp();
        let body = self.call_leader(OP_PROPOSE, &payload)?;
        if body.len() == 8 {
            Ok(u64::from_le_bytes(body[..8].try_into().unwrap()))
        } else if body.is_empty() {
            Ok(0)
        } else {
            Err(CnodeClientError::Proto(format!(
                "unexpected propose reply length: {} bytes (expected 0 or 8)",
                body.len()
            )))
        }
    }

    pub fn register_node(
        &mut self,
        node_id: NodeId,
        addr: String,
        failure_domain: FailureDomain,
        devices: Vec<DeviceRecord>,
        lease_until_ms: u64,
    ) -> Result<MapEpoch, CnodeClientError> {
        self.propose(&CnodeCommand::RegisterNode {
            node_id,
            addr,
            failure_domain,
            devices,
            lease_until_ms,
        })
    }

    pub fn heartbeat(
        &mut self,
        node_id: NodeId,
        lease_until_ms: u64,
        device_used: Vec<(DeviceId, u64)>,
    ) -> Result<MapEpoch, CnodeClientError> {
        self.propose(&CnodeCommand::Heartbeat {
            node_id,
            lease_until_ms,
            device_used,
        })
    }

    pub fn create_pool(
        &mut self,
        pool_id: PoolId,
        name: String,
        policy: PoolPolicy,
        pg_count: u64,
    ) -> Result<MapEpoch, CnodeClientError> {
        self.propose(&CnodeCommand::CreatePool {
            pool_id,
            name,
            policy,
            pg_count,
        })
    }

    pub fn set_node_state(
        &mut self,
        node_id: NodeId,
        state: NodeState,
    ) -> Result<MapEpoch, CnodeClientError> {
        self.propose(&CnodeCommand::SetNodeState { node_id, state })
    }

    pub fn set_device_state(
        &mut self,
        node_id: NodeId,
        device_id: DeviceId,
        state: DeviceState,
    ) -> Result<MapEpoch, CnodeClientError> {
        self.propose(&CnodeCommand::SetDeviceState {
            node_id,
            device_id,
            state,
        })
    }

    pub fn set_acting_override(
        &mut self,
        pool_id: PoolId,
        pg_id: PgId,
        devices: Vec<DeviceId>,
    ) -> Result<MapEpoch, CnodeClientError> {
        self.propose(&CnodeCommand::SetActingOverride {
            pool_id,
            pg_id,
            devices,
        })
    }

    /// Submit a Raft configuration change request to the leader.
    pub fn conf_change(&mut self, req: &ConfChangeReq) -> Result<Vec<u8>, CnodeClientError> {
        let payload = req.to_capnp();
        self.call_leader(OP_CONF_CHANGE, &payload)
    }

    fn call_leader(&mut self, op: u8, payload: &[u8]) -> Result<Vec<u8>, CnodeClientError> {
        let max_attempts = self.peers.len().max(1) * 2;
        for attempt in 0..max_attempts {
            let addr = self.peers[self.leader_idx];
            match self.call_addr(addr, op, payload) {
                Ok(body) => return Ok(body),
                Err(CnodeClientError::Rpc { code, message }) if code == CODE_NOT_LEADER => {
                    if let Some(hint) = parse_leader_hint(&message) {
                        if let Some(idx) = self.peers.iter().position(|p| *p == hint) {
                            self.leader_idx = idx;
                        } else if self.peers.len() < MAX_CNODE_PEERS {
                            self.peers.push(hint);
                            self.leader_idx = self.peers.len() - 1;
                        } else {
                            self.leader_idx = (self.leader_idx + 1) % self.peers.len();
                        }
                    } else {
                        self.leader_idx = (self.leader_idx + 1) % self.peers.len();
                    }
                    if attempt + 1 == max_attempts {
                        return Err(CnodeClientError::NotLeader {
                            attempts: max_attempts,
                            peers: self.peers.len(),
                        });
                    }
                }
                Err(CnodeClientError::Timeout(_))
                    if attempt + 1 < max_attempts.min(self.peers.len().max(2)) =>
                {
                    self.leader_idx = (self.leader_idx + 1) % self.peers.len();
                }
                Err(CnodeClientError::Handshake(_)) if attempt + 1 < max_attempts => {
                    self.leader_idx = (self.leader_idx + 1) % self.peers.len();
                }
                Err(err) => return Err(err),
            }
        }
        Err(CnodeClientError::NotLeader {
            attempts: max_attempts,
            peers: self.peers.len(),
        })
    }

    fn call_addr(
        &mut self,
        addr: SocketAddr,
        op: u8,
        payload: &[u8],
    ) -> Result<Vec<u8>, CnodeClientError> {
        if self.target_addr != addr {
            self.session = open_session(addr, self.auth_token.as_deref())?;
            self.target_addr = addr;
        }

        poll_call(&mut self.session, op, 0, 0, payload, self.timeout_ms, false).map_err(|err| {
            if matches!(
                err,
                RpcCallError::Timeout(_) | RpcCallError::Handshake(_) | RpcCallError::Submit(_)
            ) {
                if let Ok(new_session) = open_session(addr, self.auth_token.as_deref()) {
                    self.session = new_session;
                    self.target_addr = addr;
                }
            }
            match err {
                RpcCallError::Submit(msg) => CnodeClientError::Submit(msg),
                RpcCallError::Rpc { code, message } => CnodeClientError::Rpc { code, message },
                RpcCallError::Timeout(ms) => CnodeClientError::Timeout(ms),
                RpcCallError::Handshake(msg) => CnodeClientError::Handshake(msg),
                RpcCallError::UnexpectedReply(kind) => CnodeClientError::UnexpectedReply(kind),
            }
        })
    }
}

fn open_session(
    target: SocketAddr,
    auth_token: Option<&[u8]>,
) -> Result<Session<BatchIoUring>, CnodeClientError> {
    let bind_addr = bind_addr_for(target);
    let mut session =
        open_udp_session(target, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, FRAME_SIZE, None).map_err(
            |source| CnodeClientError::Bind {
                addr: bind_addr,
                source,
            },
        )?;
    session.set_auth_token(auth_token.map(|t| t.to_vec()));
    Ok(session)
}

/// Extract an optional `SocketAddr` leader hint from a `CODE_NOT_LEADER` error message.
fn parse_leader_hint(msg: &str) -> Option<SocketAddr> {
    for token in msg.split(|c: char| c.is_whitespace() || c == '=' || c == ',' || c == ';') {
        if let Ok(addr) = token.parse::<SocketAddr>() {
            return Some(addr);
        }
    }
    None
}

/// Verify that a peer's reported `protocol_version` matches [`MORZE_PROTOCOL_VERSION`].
pub fn check_protocol_version(peer_version: u32) -> Result<(), CnodeClientError> {
    if peer_version == MORZE_PROTOCOL_VERSION {
        Ok(())
    } else {
        Err(CnodeClientError::Rpc {
            code: CODE_VERSION_MISMATCH,
            message: format!(
                "protocol version mismatch: local={MORZE_PROTOCOL_VERSION}, peer={peer_version}"
            ),
        })
    }
}
