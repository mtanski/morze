//! Wire definitions for `cnode` RPCs over `shinkansen`, cluster anchor files,
//! status payloads, and configuration change requests.

use std::fs;
use std::io;
use std::path::Path;

use serde::{Deserialize, Serialize};

/// Raft transport step (`raft::eraftpb::Message` encoded with `prost`).
pub const OP_RAFT_STEP: u8 = 0x30;
/// Propose a Cap'n Proto `CnodeCommand` to the Raft leader.
pub const OP_PROPOSE: u8 = 0x31;
/// Fetch the current Cap'n Proto `ClusterMap`.
pub const OP_GET_MAP: u8 = 0x32;
/// Fetch the current Cap'n Proto `CnodeStatus`.
pub const OP_STATUS: u8 = 0x33;
/// Propose a `ConfChangeV2` (`ConfChangeReq` Cap'n Proto) on the leader.
pub const OP_CONF_CHANGE: u8 = 0x34;
/// Fetch a single KV entry by key (`KvGetReq` -> `KvGetResp` Cap'n Proto).
pub const OP_KV_GET: u8 = 0x35;
/// List KV entries matching a prefix (`KvListReq` -> `KvListResp` Cap'n Proto).
pub const OP_KV_LIST: u8 = 0x36;
/// Fetch a single lease record by key (`LeaseGetReq` -> `LeaseGetResp` Cap'n Proto).
pub const OP_LEASE_GET: u8 = 0x37;
/// List lease records matching a prefix (`LeaseListReq` -> `LeaseListResp` Cap'n Proto).
pub const OP_LEASE_LIST: u8 = 0x38;
/// Chunked Raft transport step for messages exceeding `shinkansen::UNIT_BYTES`.
pub const OP_RAFT_SNAP_CHUNK: u8 = 0x39;

/// Wire protocol version shared across morze services and clients.
pub const MORZE_PROTOCOL_VERSION: u32 = 1;
/// Error code returned when a peer's protocol version does not match.
pub const CODE_VERSION_MISMATCH: u16 = 0x000F;

/// Error code returned when a mutating RPC hits a follower or candidate.
/// The error message carries the leader address if known (empty string otherwise).
pub const CODE_NOT_LEADER: u16 = 0x0010;
/// Error code returned for malformed request payloads.
pub const CODE_INVALID_REQ: u16 = 0x0011;
/// Error code returned when Raft or state-machine application fails.
pub const CODE_RAFT_ERR: u16 = 0x0012;

/// Structured state-machine error codes.
pub const CODE_NODE_NOT_FOUND: u16 = 0x0020;
pub const CODE_DEVICE_NOT_FOUND: u16 = 0x0021;
pub const CODE_POOL_EXISTS: u16 = 0x0022;
pub const CODE_POOL_NOT_FOUND: u16 = 0x0023;
pub const CODE_INVALID_ARG: u16 = 0x0024;
pub const CODE_LEASE_HELD: u16 = 0x0025;
pub const CODE_TXN_FAILED: u16 = 0x0026;

/// One peer entry in a cluster `Anchor` file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnchorPeer {
    pub id: u64,
    pub addr: String,
}

/// Static bootstrap anchor describing the cluster UUID and initial voters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Anchor {
    pub cluster_uuid: u128,
    pub peers: Vec<AnchorPeer>,
    #[serde(default)]
    pub auth_token: Option<String>,
}

impl Anchor {
    /// Load an `Anchor` from a JSON file at `path`.
    pub fn load(path: impl AsRef<Path>) -> io::Result<Self> {
        let data = fs::read_to_string(path)?;
        serde_json::from_str(&data).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Save this `Anchor` as pretty-printed JSON to `path`.
    pub fn save(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let data = serde_json::to_string_pretty(self)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        fs::write(path, data)
    }

    /// Look up a peer's socket address string by Raft node ID.
    pub fn peer_addr(&self, id: u64) -> Option<&str> {
        self.peers
            .iter()
            .find(|p| p.id == id)
            .map(|p| p.addr.as_str())
    }
}

fn default_protocol_version() -> u32 {
    MORZE_PROTOCOL_VERSION
}

/// Status snapshot returned by `OP_STATUS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CnodeStatus {
    pub node_id: u64,
    pub role: String,
    pub leader_id: u64,
    pub leader_addr: Option<String>,
    pub term: u64,
    pub commit_index: u64,
    pub applied_index: u64,
    pub map_epoch: u64,
    pub nodes: usize,
    pub pools: usize,
    #[serde(default = "default_protocol_version")]
    pub protocol_version: u32,
}

/// JSON request payload for `OP_CONF_CHANGE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfChangeReq {
    AddVoter { id: u64, addr: String },
    RemoveVoter { id: u64 },
}
