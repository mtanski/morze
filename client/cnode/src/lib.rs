//! Client library for communicating with the `cnode` cluster control plane.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{
    ClusterMap, CnodeCommand, DeviceId, DeviceRecord, DeviceState, FailureDomain, MapEpoch, NodeId,
    NodeState, PgId, PoolId, PoolPolicy,
};
use cnode::pb::{
    GetMapReq, KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq, LeaseGetResp,
    LeaseListReq, LeaseListResp,
};
use cnode::wire::{
    Anchor, CnodeStatus, ConfChangeReq, CODE_NOT_LEADER, CODE_VERSION_MISMATCH,
    MORZE_PROTOCOL_VERSION, OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_KV_LIST, OP_LEASE_GET,
    OP_LEASE_LIST, OP_PROPOSE, OP_STATUS,
};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;
use thiserror::Error;

const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_MAX_INFLIGHT: usize = 8;
const DEFAULT_MTU: usize = 4096;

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
    #[error("json codec error: {0}")]
    Json(#[from] serde_json::Error),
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
    timeout_ms: u64,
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
        Self::from_peers(peers)
    }

    /// Construct a client from an explicit list of `cnode` RPC addresses.
    pub fn from_peers(peers: Vec<SocketAddr>) -> Result<Self, CnodeClientError> {
        let first = *peers.first().ok_or(CnodeClientError::NoPeers)?;
        let session = open_session(first)?;
        Ok(Self {
            peers,
            leader_idx: 0,
            target_addr: first,
            session,
            timeout_ms: DEFAULT_TIMEOUT_MS,
        })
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
        CnodeStatus::from_proto(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))
    }

    /// Query status directly from a specific `cnode` address.
    pub fn status_at(&mut self, addr: SocketAddr) -> Result<CnodeStatus, CnodeClientError> {
        let body = self.call_addr(addr, OP_STATUS, &[])?;
        CnodeStatus::from_proto(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))
    }

    /// Fetch the cluster topology map from the leader.
    pub fn get_map(&mut self, since_epoch: u64) -> Result<ClusterMap, CnodeClientError> {
        let payload = GetMapReq { since_epoch }.to_proto();
        let body = self.call_leader(OP_GET_MAP, &payload)?;
        ClusterMap::from_proto(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))
    }

    /// Fetch a single KV entry by key.
    pub fn kv_get(&mut self, key: &str) -> Result<Option<KvEntry>, CnodeClientError> {
        let payload = KvGetReq {
            key: key.to_string(),
        }
        .to_proto();
        let body = self.call_leader(OP_KV_GET, &payload)?;
        let resp = KvGetResp::from_proto(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        Ok(resp.entry.map(|e| e.into_kv().1))
    }

    /// List KV entries whose keys start with `prefix`.
    pub fn kv_list(&mut self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, CnodeClientError> {
        let payload = KvListReq {
            prefix: prefix.to_string(),
        }
        .to_proto();
        let body = self.call_leader(OP_KV_LIST, &payload)?;
        let resp =
            KvListResp::from_proto(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        Ok(resp.entries.into_iter().map(|e| e.into_kv()).collect())
    }

    /// Fetch a single lease record by key.
    pub fn lease_get(&mut self, key: &str) -> Result<Option<LeaseRecord>, CnodeClientError> {
        let payload = LeaseGetReq {
            key: key.to_string(),
        }
        .to_proto();
        let body = self.call_leader(OP_LEASE_GET, &payload)?;
        let resp =
            LeaseGetResp::from_proto(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        Ok(resp.record.map(|r| r.into_record()))
    }

    /// List lease records whose keys start with `prefix`.
    pub fn lease_list(
        &mut self,
        prefix: &str,
    ) -> Result<BTreeMap<String, LeaseRecord>, CnodeClientError> {
        let payload = LeaseListReq {
            prefix: prefix.to_string(),
        }
        .to_proto();
        let body = self.call_leader(OP_LEASE_LIST, &payload)?;
        let resp =
            LeaseListResp::from_proto(&body).map_err(|e| CnodeClientError::Proto(e.to_string()))?;
        Ok(resp
            .records
            .into_iter()
            .map(|r| {
                let rec = r.into_record();
                (rec.key.clone(), rec)
            })
            .collect())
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
        let payload = cmd.to_proto();
        let body = self.call_leader(OP_PROPOSE, &payload)?;
        if body.len() == 8 {
            Ok(u64::from_le_bytes(body[..8].try_into().unwrap()))
        } else if body.is_empty() {
            Ok(0)
        } else {
            Ok(serde_json::from_slice(&body)?)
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
        let payload = req.to_proto();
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
                        } else {
                            self.peers.push(hint);
                            self.leader_idx = self.peers.len() - 1;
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
                Err(CnodeClientError::Timeout(_)) if attempt + 1 < self.peers.len() => {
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
            self.session = open_session(addr)?;
            self.target_addr = addr;
        }

        let start_ms = now_ms();
        let deadline_ms = start_ms.saturating_add(self.timeout_ms);
        let mut req_id: Option<u64> = None;
        let mut stream_buf: Vec<u8> = Vec::new();
        loop {
            let now = now_ms();
            if req_id.is_none() {
                let res = if payload.len() > 8192 {
                    self.session.submit_stream_idempotent(
                        op,
                        0,
                        0,
                        payload,
                        self.timeout_ms,
                        now,
                        false,
                    )
                } else {
                    self.session
                        .submit_small(op, 0, 0, payload, self.timeout_ms, now, false)
                };
                match res {
                    Ok(id) => req_id = Some(id),
                    Err(shinkansen::client::session::SubmitError::Handshake)
                    | Err(shinkansen::client::session::SubmitError::NoCredit) => {
                        // Handshake or flow credit may still be settling; poll and retry.
                    }
                    Err(e) => {
                        return Err(CnodeClientError::Submit(format!("{e:?}")));
                    }
                }
            }
            for event in self.session.poll(now) {
                match event {
                    Event::Completed { request_id, reply } if Some(request_id) == req_id => {
                        match reply {
                            Reply::Ok { body } => return Ok(body.to_vec()),
                            Reply::Err { code, message } => {
                                return Err(CnodeClientError::Rpc { code, message });
                            }
                            Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                return Err(CnodeClientError::UnexpectedReply("chunk"));
                            }
                        }
                    }
                    Event::StreamChunk {
                        request_id, reply, ..
                    } if Some(request_id) == req_id => match reply {
                        Reply::Ok { body } | Reply::Chunk { body } => {
                            stream_buf.extend_from_slice(&body);
                        }
                        Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                            return Err(CnodeClientError::Rpc { code, message });
                        }
                    },
                    Event::StreamCompleted { request_id, .. } if Some(request_id) == req_id => {
                        return Ok(stream_buf);
                    }
                    Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                        return Err(CnodeClientError::Timeout(self.timeout_ms));
                    }
                    Event::HandshakeFailed { reason } => {
                        return Err(CnodeClientError::Handshake(format!("{reason:?}")));
                    }
                    _ => {}
                }
            }
            if now >= deadline_ms {
                return Err(CnodeClientError::Timeout(self.timeout_ms));
            }
            std::thread::sleep(Duration::from_micros(500));
        }
    }
}

fn open_session(target: SocketAddr) -> Result<Session<BatchIoUring>, CnodeClientError> {
    let bind_addr: SocketAddr = if target.ip().is_loopback() {
        if target.is_ipv6() {
            "[::1]:0".parse().expect("valid ipv6 loopback")
        } else {
            "127.0.0.1:0".parse().expect("valid ipv4 loopback")
        }
    } else if target.is_ipv6() {
        "[::]:0".parse().expect("valid ipv6 unspecified")
    } else {
        "0.0.0.0:0".parse().expect("valid ipv4 unspecified")
    };

    let bearer = BatchIoUring::bind(bind_addr, 65_507)
        .map_err(|source| CnodeClientError::Bind {
            addr: bind_addr,
            source,
        })?;
    Ok(Session::client(
        bearer,
        Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU),
        target,
    ))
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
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
