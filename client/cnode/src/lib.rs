//! Client library for communicating with the `cnode` cluster control plane.

pub mod discovery;
#[cfg(feature = "fiber")]
pub mod fiber_client;
pub mod sansio;
#[cfg(feature = "tokio")]
pub mod tokio_client;

#[cfg(feature = "fiber")]
pub use fiber_client::{
    cnode_get_map, cnode_kv_get, cnode_lease_get, cnode_propose, cnode_status, cnode_sync_map,
    AsyncCnodeClient, CnodeFiberReactor,
};
pub use morze_client_core::unix_now_ms;
pub use sansio::{CnodeClientCore, CnodeCompletion, CnodeOp, CnodeOpId, CnodeOutcome};
#[cfg(feature = "tokio")]
pub use tokio_client::TokioCnodeClient;

use std::collections::BTreeMap;
use std::net::SocketAddr;

use cnode::capnp_codec::{KvListResp, LeaseListResp};
use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{
    ClusterMap, CnodeCommand, DeviceId, DeviceRecord, DeviceState, FailureDomain, MapEpoch, NodeId,
    NodeState, PgId, PoolId, PoolPolicy,
};
use cnode::state::ProposeEnvelope;
use cnode::wire::{Anchor, CnodeStatus, ConfChangeReq, CODE_VERSION_MISMATCH, MORZE_PROTOCOL_VERSION};
use morze_client_core::{now_ms, PollBackoff};
use thiserror::Error;

pub(crate) use morze_client_core::{mint_client_id, DefaultBlockingBearer};

const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_MAX_INFLIGHT: usize = 8;
const DEFAULT_MTU: usize = 4096;
const FRAME_SIZE: usize = 65_507;
const MAX_CLUSTER_MAP_BYTES: usize = 64 * 1024 * 1024;
const POLL_CLOCK_STRIDE: usize = 128;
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
    core: CnodeClientCore<DefaultBlockingBearer>,
    completions: Vec<CnodeCompletion>,
}

pub(crate) fn anchor_auth_token(anchor: &Anchor) -> Option<Vec<u8>> {
    anchor
        .auth_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map(|t| t.as_bytes().to_vec())
}

pub(crate) fn parse_anchor_peers(anchor: &Anchor) -> Result<Vec<SocketAddr>, CnodeClientError> {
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
    Ok(peers)
}

impl CnodeClient {
    /// Construct a client from a cluster [`Anchor`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, CnodeClientError> {
        let peers = parse_anchor_peers(anchor)?;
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
        let mut core = CnodeClientCore::new_default(peers)?;
        core.set_auth_token_bytes(auth_token);
        Ok(Self {
            core,
            completions: Vec::new(),
        })
    }

    /// Configure an optional handshake auth token for this client.
    pub fn with_auth_token(mut self, tok: Option<String>) -> Self {
        self.core = self.core.with_auth_token(tok);
        self
    }

    /// Set the per-RPC timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.core = self.core.with_timeout_ms(timeout_ms);
        self
    }

    /// Current cached leader address.
    pub fn leader_addr(&self) -> SocketAddr {
        self.core.leader_addr()
    }

    /// Random non-zero client ID attached to outgoing `ProposeEnvelope` requests.
    pub fn client_id(&self) -> u128 {
        self.core.client_id()
    }

    fn run_op(&mut self, op: CnodeOp) -> Result<CnodeOutcome, CnodeClientError> {
        let mut backoff = PollBackoff::new();
        let mut now = now_ms();
        let mut clock_tick: usize = 0;
        let op_id = self.core.submit(op, now);
        loop {
            if clock_tick == 0 {
                now = now_ms();
            }
            clock_tick = (clock_tick + 1) & (POLL_CLOCK_STRIDE - 1);
            self.completions.clear();
            self.core.poll_into(now, &mut self.completions);
            for done in self.completions.drain(..) {
                if done.op_id == op_id {
                    return match done.outcome {
                        CnodeOutcome::Error(e) => Err(e),
                        other => Ok(other),
                    };
                }
            }
            if backoff.wait() {
                clock_tick = 0;
            }
        }
    }

    /// Query status from the current leader (or next responsive peer).
    pub fn status(&mut self) -> Result<CnodeStatus, CnodeClientError> {
        match self.run_op(CnodeOp::Status)? {
            CnodeOutcome::Status(status) => Ok(status),
            _ => Err(CnodeClientError::UnexpectedReply("expected Status")),
        }
    }

    /// Query status directly from a specific `cnode` address.
    pub fn status_at(&mut self, addr: SocketAddr) -> Result<CnodeStatus, CnodeClientError> {
        match self.run_op(CnodeOp::StatusAt { addr })? {
            CnodeOutcome::Status(status) => Ok(status),
            _ => Err(CnodeClientError::UnexpectedReply("expected Status")),
        }
    }

    /// Fetch the full cluster topology map from the leader, transparently
    /// reassembling chunked responses when the map exceeds `UNIT_BYTES`.
    pub fn get_map(&mut self, since_epoch: u64) -> Result<ClusterMap, CnodeClientError> {
        match self.run_op(CnodeOp::GetMap { since_epoch })? {
            CnodeOutcome::Map(map) => Ok(map),
            _ => Err(CnodeClientError::UnexpectedReply("expected Map")),
        }
    }

    /// Incrementally synchronize `current` with the leader using `Unchanged`,
    /// multi-epoch `Deltas`, or chunked full-map sync when needed.
    ///
    /// Returns `Ok(true)` if `current` was updated, or `Ok(false)` if unchanged.
    pub fn sync_map(&mut self, current: &mut Option<ClusterMap>) -> Result<bool, CnodeClientError> {
        let Some(cached) = current.as_mut() else {
            let map = self.get_map(0)?;
            *current = Some(map);
            return Ok(true);
        };
        match self.run_op(CnodeOp::SyncMap {
            since_epoch: cached.map_epoch,
        })? {
            CnodeOutcome::MapOpt(None) => Ok(false),
            CnodeOutcome::MapOpt(Some(full)) => {
                *cached = full;
                Ok(true)
            }
            CnodeOutcome::MapDeltas { map_epoch, deltas } => {
                let mut patched = cached.clone();
                let mut ok = true;
                for d in &deltas {
                    if patched.apply_delta(d).is_err() {
                        ok = false;
                        break;
                    }
                }
                if ok && patched.map_epoch == map_epoch {
                    *cached = patched;
                } else {
                    *cached = self.get_map(0)?;
                }
                Ok(true)
            }
            _ => Err(CnodeClientError::UnexpectedReply("expected SyncMap")),
        }
    }

    /// Fetch a single KV entry by key.
    pub fn kv_get(&mut self, key: &str) -> Result<Option<KvEntry>, CnodeClientError> {
        match self.run_op(CnodeOp::KvGet {
            key: key.to_string(),
        })? {
            CnodeOutcome::KvGet(entry) => Ok(entry.map(|(_, e)| e)),
            _ => Err(CnodeClientError::UnexpectedReply("expected KvGet")),
        }
    }

    /// Fetch a single page of KV entries matching `prefix` with exclusive `cursor`
    /// and maximum entry count `limit` (0 = server default).
    pub fn kv_list_page(
        &mut self,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<KvListResp, CnodeClientError> {
        match self.run_op(CnodeOp::KvList {
            prefix: prefix.to_string(),
            cursor: cursor.to_string(),
            limit,
        })? {
            CnodeOutcome::KvList {
                entries,
                next_cursor,
            } => Ok(KvListResp {
                entries,
                has_more: !next_cursor.is_empty(),
                next_cursor,
            }),
            _ => Err(CnodeClientError::UnexpectedReply("expected KvList")),
        }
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
            let Some(next) = next_page_cursor(page.has_more, page.next_cursor, &cursor)? else {
                break;
            };
            cursor = next;
        }
        Ok(out)
    }

    /// Fetch a single lease record by key.
    pub fn lease_get(&mut self, key: &str) -> Result<Option<LeaseRecord>, CnodeClientError> {
        match self.run_op(CnodeOp::LeaseGet {
            key: key.to_string(),
        })? {
            CnodeOutcome::LeaseGet(record) => Ok(record),
            _ => Err(CnodeClientError::UnexpectedReply("expected LeaseGet")),
        }
    }

    /// Fetch a single page of lease records matching `prefix` with exclusive
    /// `cursor` and maximum entry count `limit` (0 = server default).
    pub fn lease_list_page(
        &mut self,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<LeaseListResp, CnodeClientError> {
        match self.run_op(CnodeOp::LeaseList {
            prefix: prefix.to_string(),
            cursor: cursor.to_string(),
            limit,
        })? {
            CnodeOutcome::LeaseList {
                leases,
                next_cursor,
            } => Ok(LeaseListResp {
                records: leases,
                has_more: !next_cursor.is_empty(),
                next_cursor,
            }),
            _ => Err(CnodeClientError::UnexpectedReply("expected LeaseList")),
        }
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
            let Some(next) = next_page_cursor(page.has_more, page.next_cursor, &cursor)? else {
                break;
            };
            cursor = next;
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

    /// Propose a [`CnodeCommand`] wrapped in a fresh exact-once [`ProposeEnvelope`].
    ///
    /// The envelope is encoded once before entering the retry/redirect loop so
    /// every retry carries the same `(client_id, proposal_seq)`.
    pub fn propose(&mut self, cmd: &CnodeCommand) -> Result<MapEpoch, CnodeClientError> {
        match self.run_op(CnodeOp::Propose(cmd.clone()))? {
            CnodeOutcome::Proposed(epoch) => Ok(epoch),
            _ => Err(CnodeClientError::UnexpectedReply("expected Proposed")),
        }
    }

    /// Propose an explicit [`ProposeEnvelope`] to the Raft leader and return the
    /// committed map epoch.
    pub fn propose_envelope(&mut self, env: &ProposeEnvelope) -> Result<MapEpoch, CnodeClientError> {
        match self.run_op(CnodeOp::ProposeEnvelope(env.clone()))? {
            CnodeOutcome::Proposed(epoch) => Ok(epoch),
            _ => Err(CnodeClientError::UnexpectedReply("expected Proposed")),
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
        match self.run_op(CnodeOp::ConfChange(req.clone()))? {
            CnodeOutcome::ConfChanged(body) => Ok(body),
            _ => Err(CnodeClientError::UnexpectedReply("expected ConfChanged")),
        }
    }
}

/// Extract an optional `SocketAddr` leader hint from a `CODE_NOT_LEADER` error message.
pub(crate) fn parse_leader_hint(msg: &str) -> Option<SocketAddr> {
    for token in msg.split(|c: char| c.is_whitespace() || c == '=' || c == ',' || c == ';') {
        if let Ok(addr) = token.parse::<SocketAddr>() {
            return Some(addr);
        }
    }
    None
}

fn next_page_cursor(
    has_more: bool,
    next_cursor: String,
    current_cursor: &str,
) -> Result<Option<String>, CnodeClientError> {
    if !has_more {
        return Ok(None);
    }
    if next_cursor.is_empty() || next_cursor.as_str() <= current_cursor {
        return Err(CnodeClientError::Proto(
            "non-advancing pagination cursor".to_string(),
        ));
    }
    Ok(Some(next_cursor))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pagination_cursor_distinguishes_end_from_non_advancing_cursor() {
        assert_eq!(next_page_cursor(false, String::new(), "k/1").unwrap(), None);
        assert_eq!(
            next_page_cursor(false, "k/0".to_string(), "k/1").unwrap(),
            None
        );
        assert_eq!(
            next_page_cursor(true, "k/2".to_string(), "k/1").unwrap(),
            Some("k/2".to_string())
        );

        for bad in ["", "k/1", "k/0"] {
            let err = next_page_cursor(true, bad.to_string(), "k/1").unwrap_err();
            assert!(
                matches!(err, CnodeClientError::Proto(ref msg) if msg == "non-advancing pagination cursor"),
                "expected non-advancing cursor error for {bad:?}, got {err:?}"
            );
        }
    }
}
