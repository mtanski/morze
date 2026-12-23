//! Wire definitions for `cnode` RPCs over `shinkansen`, cluster anchor files,
//! status payloads, and configuration change requests.

use std::fs;
use std::io;
use std::path::Path;

use serde::{Deserialize, Serialize};

/// Raft transport step (`raft::eraftpb::Message` encoded with `prost`).
pub const OP_RAFT_STEP: u8 = 0x30;
/// Propose a JSON-encoded `CnodeCommand` to the Raft leader.
pub const OP_PROPOSE: u8 = 0x31;
/// Fetch the current JSON-encoded `ClusterMap`.
pub const OP_GET_MAP: u8 = 0x32;
/// Fetch the current JSON-encoded `CnodeStatus`.
pub const OP_STATUS: u8 = 0x33;
/// Propose a `ConfChangeV2` (`ConfChangeReq` JSON) on the leader.
pub const OP_CONF_CHANGE: u8 = 0x34;

/// Error code returned when a mutating RPC hits a follower or candidate.
/// The error message carries the leader address if known (empty string otherwise).
pub const CODE_NOT_LEADER: u16 = 0x0010;
/// Error code returned for malformed request payloads.
pub const CODE_INVALID_REQ: u16 = 0x0011;
/// Error code returned when Raft or state-machine application fails.
pub const CODE_RAFT_ERR: u16 = 0x0012;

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
}

/// JSON request payload for `OP_CONF_CHANGE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfChangeReq {
    AddVoter { id: u64, addr: String },
    RemoveVoter { id: u64 },
}
