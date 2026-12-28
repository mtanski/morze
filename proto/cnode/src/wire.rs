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

const ANCHOR_MAGIC: [u8; 4] = *b"MZAN";
const ANCHOR_BIN_VERSION: u16 = 1;
const MAX_ANCHOR_PEERS: usize = 1024;
const MAX_ANCHOR_STR_BYTES: usize = 4096;

impl Anchor {
    /// Load an `Anchor` from a JSON file at `path`.
    pub fn load(path: impl AsRef<Path>) -> io::Result<Self> {
        let data = fs::read_to_string(path)?;
        Self::from_json(&data)
    }

    /// Save this `Anchor` as pretty-printed JSON to `path`.
    ///
    /// When `auth_token` is present, writes with mode `0o600` on Unix so the
    /// embedded secret is not world-readable.
    pub fn save(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let data = self.to_json()?;
        let path = path.as_ref();
        #[cfg(unix)]
        if self.auth_token.is_some() {
            use std::io::Write;
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let mut file = fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .mode(0o600)
                .open(path)?;
            file.write_all(data.as_bytes())?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
            file.sync_all()?;
            return Ok(());
        }
        fs::write(path, data)
    }

    /// Serialize this `Anchor` to pretty-printed JSON.
    pub fn to_json(&self) -> io::Result<String> {
        serde_json::to_string_pretty(self)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Parse an `Anchor` from JSON.
    pub fn from_json(s: &str) -> io::Result<Self> {
        serde_json::from_str(s).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Encode this `Anchor` into a self-contained bounded binary format.
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        if self.peers.len() > MAX_ANCHOR_PEERS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "anchor peer count exceeds limit",
            ));
        }
        let mut out = Vec::with_capacity(4 + 2 + 16 + 4 + self.peers.len() * 24);
        out.extend_from_slice(&ANCHOR_MAGIC);
        out.extend_from_slice(&ANCHOR_BIN_VERSION.to_le_bytes());
        out.extend_from_slice(&self.cluster_uuid.to_le_bytes());
        out.extend_from_slice(&(self.peers.len() as u32).to_le_bytes());
        for peer in &self.peers {
            if peer.addr.len() > MAX_ANCHOR_STR_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "anchor peer addr exceeds limit",
                ));
            }
            out.extend_from_slice(&peer.id.to_le_bytes());
            out.extend_from_slice(&(peer.addr.len() as u32).to_le_bytes());
            out.extend_from_slice(peer.addr.as_bytes());
        }
        match &self.auth_token {
            Some(tok) => {
                if tok.len() > MAX_ANCHOR_STR_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "anchor auth_token exceeds limit",
                    ));
                }
                out.push(1);
                out.extend_from_slice(&(tok.len() as u32).to_le_bytes());
                out.extend_from_slice(tok.as_bytes());
            }
            None => out.push(0),
        }
        Ok(out)
    }

    /// Decode an `Anchor` from the self-contained binary format produced by [`Self::encode`].
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        let invalid = |msg: &str| io::Error::new(io::ErrorKind::InvalidData, msg);
        let mut off = 0usize;
        let take = |off: &mut usize, n: usize| -> io::Result<&[u8]> {
            let end = off
                .checked_add(n)
                .ok_or_else(|| invalid("anchor decode overflow"))?;
            let slice = bytes
                .get(*off..end)
                .ok_or_else(|| invalid("truncated anchor"))?;
            *off = end;
            Ok(slice)
        };
        if take(&mut off, 4)? != ANCHOR_MAGIC {
            return Err(invalid("bad anchor magic"));
        }
        let ver_b = take(&mut off, 2)?;
        let version = u16::from_le_bytes([ver_b[0], ver_b[1]]);
        if version != ANCHOR_BIN_VERSION {
            return Err(invalid("unsupported anchor version"));
        }
        let uuid_b: [u8; 16] = take(&mut off, 16)?.try_into().unwrap();
        let cluster_uuid = u128::from_le_bytes(uuid_b);
        let pc_b: [u8; 4] = take(&mut off, 4)?.try_into().unwrap();
        let peer_count = u32::from_le_bytes(pc_b) as usize;
        if peer_count > MAX_ANCHOR_PEERS {
            return Err(invalid("anchor peer count exceeds limit"));
        }
        let mut peers = Vec::new();
        peers
            .try_reserve(peer_count)
            .map_err(|_| invalid("anchor peers allocation failed"))?;
        for _ in 0..peer_count {
            let id_b: [u8; 8] = take(&mut off, 8)?.try_into().unwrap();
            let id = u64::from_le_bytes(id_b);
            let al_b: [u8; 4] = take(&mut off, 4)?.try_into().unwrap();
            let addr_len = u32::from_le_bytes(al_b) as usize;
            if addr_len > MAX_ANCHOR_STR_BYTES {
                return Err(invalid("anchor peer addr exceeds limit"));
            }
            let addr = std::str::from_utf8(take(&mut off, addr_len)?)
                .map_err(|_| invalid("invalid utf8 in anchor peer addr"))?
                .to_owned();
            peers.push(AnchorPeer { id, addr });
        }
        let has_tok = take(&mut off, 1)?[0];
        let auth_token = match has_tok {
            0 => None,
            1 => {
                let tl_b: [u8; 4] = take(&mut off, 4)?.try_into().unwrap();
                let tok_len = u32::from_le_bytes(tl_b) as usize;
                if tok_len > MAX_ANCHOR_STR_BYTES {
                    return Err(invalid("anchor auth_token exceeds limit"));
                }
                let tok = std::str::from_utf8(take(&mut off, tok_len)?)
                    .map_err(|_| invalid("invalid utf8 in anchor auth_token"))?
                    .to_owned();
                Some(tok)
            }
            _ => return Err(invalid("invalid anchor auth_token tag")),
        };
        if off != bytes.len() {
            return Err(invalid("trailing bytes in anchor"));
        }
        Ok(Self {
            cluster_uuid,
            peers,
            auth_token,
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anchor_binary_and_json_roundtrip_and_malformed_rejection() {
        let anchor = Anchor {
            cluster_uuid: 0x1122_3344_5566_7788_99aa_bbcc_ddee_ff00,
            peers: vec![
                AnchorPeer {
                    id: 1,
                    addr: "127.0.0.1:7001".to_string(),
                },
                AnchorPeer {
                    id: 2,
                    addr: "127.0.0.1:7002".to_string(),
                },
            ],
            auth_token: Some("secret-token".to_string()),
        };

        let bin = anchor.encode().unwrap();
        assert_eq!(Anchor::decode(&bin).unwrap(), anchor);

        let json = anchor.to_json().unwrap();
        assert_eq!(Anchor::from_json(&json).unwrap(), anchor);

        let mut no_tok = anchor.clone();
        no_tok.auth_token = None;
        let bin2 = no_tok.encode().unwrap();
        assert_eq!(Anchor::decode(&bin2).unwrap(), no_tok);

        // Reject bad magic, truncation, trailing bytes, and oversized peer count.
        assert!(Anchor::decode(&[]).is_err());
        assert!(Anchor::decode(b"BAD!").is_err());
        assert!(Anchor::decode(&bin[..bin.len() - 1]).is_err());
        let mut trailing = bin.clone();
        trailing.push(0);
        assert!(Anchor::decode(&trailing).is_err());
        let mut bad_count = bin.clone();
        bad_count[22..26].copy_from_slice(&(u32::MAX).to_le_bytes());
        assert!(Anchor::decode(&bad_count).is_err());
    }
}
