//! Layer 1 production adapters backed directly by `snode` and `cnode`.
//!
//! Single-threaded, lock-free (`RefCell`) wrappers around [`SnodeClient`] and
//! [`CnodeClient`].

use std::cell::RefCell;

use cnode::kv::{KvCompare, KvOp};
use cnode::wire::Anchor;
use cnode::{ChunkId, CnodeCommand, PoolId, ProtectionSpec};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_snode_client::{
    SnodeClient, SnodeClientError, CODE_NOT_FOUND, CODE_OFFSET_MISMATCH, CODE_SEALED,
};

use crate::model::{AppendOutcome, LogError, LogManifest};
use crate::traits::{LogChunkStore, LogManifestStore};

/// Data-plane [`LogChunkStore`] backed by [`SnodeClient`].
pub struct SnodeLogStore {
    client: RefCell<SnodeClient>,
    protection: ProtectionSpec,
}

impl SnodeLogStore {
    pub fn new(client: SnodeClient, protection: ProtectionSpec) -> Self {
        Self {
            client: RefCell::new(client),
            protection,
        }
    }

    pub fn from_anchor(anchor: &Anchor, protection: ProtectionSpec) -> Result<Self, LogError> {
        let client = SnodeClient::from_anchor(anchor).map_err(|e| LogError::Io(e.to_string()))?;
        Ok(Self::new(client, protection))
    }

    pub fn protection(&self) -> &ProtectionSpec {
        &self.protection
    }

    pub fn set_protection(&mut self, protection: ProtectionSpec) {
        self.protection = protection;
    }

    pub fn refresh_map(&mut self) -> Result<(), LogError> {
        self.client
            .borrow_mut()
            .refresh_map()
            .map(|_| ())
            .map_err(|e| LogError::Io(e.to_string()))
    }

    pub fn client_mut(&mut self) -> &mut SnodeClient {
        self.client.get_mut()
    }
}

impl LogChunkStore for SnodeLogStore {
    fn append_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        expected_offset: u64,
        data: &[u8],
    ) -> Result<AppendOutcome, LogError> {
        let (new_len, degraded) = self
            .client
            .borrow_mut()
            .append_replicated_checked(pool_id, chunk_id, expected_offset, data, &self.protection)
            .map_err(|e| map_snode_err(e, expected_offset))?;
        Ok(AppendOutcome { new_len, degraded })
    }

    fn seal_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        _epoch: u64,
    ) -> Result<u64, LogError> {
        match self
            .client
            .borrow_mut()
            .seal_replicated(pool_id, chunk_id, &self.protection)
        {
            Ok(final_len) => Ok(final_len),
            Err(e) if is_not_found_err(&e) => Ok(0),
            Err(e) => Err(map_snode_err(e, 0)),
        }
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, LogError> {
        let len_u32 = u32::try_from(len).map_err(|_| {
            LogError::InvalidArg(format!("get_range len {len} exceeds u32::MAX"))
        })?;
        match self
            .client
            .borrow_mut()
            .get_range_replicated(pool_id, chunk_id, offset, len_u32, &self.protection)
        {
            Ok(data) => Ok(data),
            Err(e) if is_not_found_err(&e) => Err(LogError::MissingSegment {
                seg_id: 0,
                chunk_id,
            }),
            Err(e) => Err(map_snode_err(e, offset)),
        }
    }

    fn delete_chunk(&mut self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), LogError> {
        self.client
            .borrow_mut()
            .delete_replicated(pool_id, chunk_id, &self.protection)
            .map(|_| ())
            .map_err(|e| map_snode_err(e, 0))
    }
}

/// Control-plane [`LogManifestStore`] backed by [`CnodeClient`] KV + leases.
pub struct CnodeManifestStore {
    client: RefCell<CnodeClient>,
}

impl CnodeManifestStore {
    pub fn new(client: CnodeClient) -> Self {
        Self {
            client: RefCell::new(client),
        }
    }

    pub fn from_anchor(anchor: &Anchor) -> Result<Self, LogError> {
        let client = CnodeClient::from_anchor(anchor).map_err(|e| LogError::Io(e.to_string()))?;
        Ok(Self::new(client))
    }

    pub fn lease_key(log_name: &str) -> String {
        format!("logs/{log_name}/lease")
    }

    pub fn manifest_key(log_name: &str) -> String {
        format!("logs/{log_name}/manifest")
    }

    pub fn client_mut(&mut self) -> &mut CnodeClient {
        self.client.get_mut()
    }
}

impl LogManifestStore for CnodeManifestStore {
    fn acquire_epoch(
        &mut self,
        log_name: &str,
        owner_id: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, LogError> {
        let lease_key = Self::lease_key(log_name);
        let cmd = CnodeCommand::AcquireLease {
            key: lease_key.clone(),
            owner: owner_id,
            lease_until_ms: now_ms.saturating_add(ttl_ms),
            now_ms,
            ttl_ms,
        };
        let mut client = self.client.borrow_mut();
        if let Err(err) = client.propose(&cmd) {
            if let Ok(Some(lease)) = client.lease_get(&lease_key) {
                if lease.owner.is_some_and(|holder| holder != owner_id) {
                    return Err(LogError::LeaseHeld {
                        owner: lease.owner.unwrap_or(0),
                        expires_at_ms: lease.lease_until_ms,
                    });
                }
            }
            return Err(LogError::Io(err.to_string()));
        }
        let lease = client
            .lease_get(&lease_key)
            .map_err(|e| LogError::Io(e.to_string()))?
            .ok_or_else(|| LogError::Corrupt(format!("missing lease record for {lease_key}")))?;
        if lease.owner != Some(owner_id) {
            return Err(LogError::LeaseHeld {
                owner: lease.owner.unwrap_or(0),
                expires_at_ms: lease.lease_until_ms,
            });
        }
        Ok(lease.lease_epoch)
    }

    fn load_manifest(&self, log_name: &str) -> Result<Option<LogManifest>, LogError> {
        let manifest_key = Self::manifest_key(log_name);
        let entry = self
            .client
            .borrow_mut()
            .kv_get(&manifest_key)
            .map_err(|e| LogError::Io(e.to_string()))?;
        let Some(entry) = entry else {
            return Ok(None);
        };
        let manifest = crate::codec::decode_manifest(&entry.value)
            .map_err(|e| LogError::Corrupt(format!("invalid manifest capnp for {log_name}: {e}")))?;
        Ok(Some(manifest))
    }

    fn cas_manifest(
        &mut self,
        expected_epoch: u64,
        manifest: &LogManifest,
    ) -> Result<(), LogError> {
        let lease_key = Self::lease_key(&manifest.log_name);
        let manifest_key = Self::manifest_key(&manifest.log_name);
        let value = crate::codec::encode_manifest(manifest)
            .map_err(|e| LogError::Corrupt(format!("serialize manifest failed: {e}")))?;

        let cmd = CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: lease_key.clone(),
                epoch: expected_epoch,
            }],
            ops: vec![KvOp::Put {
                key: manifest_key,
                value,
                lease_key: Some(lease_key.clone()),
            }],
            now_ms: 0,
        };

        let mut client = self.client.borrow_mut();
        match client.propose(&cmd) {
            Ok(_) => Ok(()),
            Err(ref err) if is_txn_failed_err(err) => {
                let actual = client
                    .lease_get(&lease_key)
                    .ok()
                    .flatten()
                    .map(|l| l.lease_epoch)
                    .unwrap_or(0);
                Err(LogError::StaleEpoch {
                    expected: expected_epoch,
                    actual,
                })
            }
            Err(e) => Err(LogError::Io(e.to_string())),
        }
    }
}

fn map_snode_err(err: SnodeClientError, expected_offset: u64) -> LogError {
    match err {
        SnodeClientError::Rpc {
            code: CODE_SEALED, ..
        } => LogError::Sealed,
        SnodeClientError::Rpc {
            code: CODE_OFFSET_MISMATCH,
            message,
        } => {
            let actual = parse_offset_from_msg(&message).unwrap_or(0);
            LogError::OffsetMismatch {
                expected: expected_offset,
                actual,
            }
        }
        other => LogError::Io(other.to_string()),
    }
}

fn parse_offset_from_msg(msg: &str) -> Option<u64> {
    msg.split(|c: char| !c.is_ascii_digit())
        .rfind(|s| !s.is_empty())
        .and_then(|s| s.parse::<u64>().ok())
}

fn is_not_found_err(err: &SnodeClientError) -> bool {
    matches!(
        err,
        SnodeClientError::Rpc {
            code: CODE_NOT_FOUND,
            ..
        } | SnodeClientError::AllReplicasFailed {
            last_status_code: Some(CODE_NOT_FOUND),
            ..
        }
    )
}

fn is_txn_failed_err(err: &CnodeClientError) -> bool {
    matches!(
        err,
        CnodeClientError::Rpc {
            code: cnode::CODE_TXN_FAILED,
            ..
        }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn txn_failed_classification_uses_typed_status_code() {
        let typed = CnodeClientError::Rpc {
            code: cnode::CODE_TXN_FAILED,
            message: "unrelated text".to_owned(),
        };
        assert!(is_txn_failed_err(&typed));

        let other = CnodeClientError::Rpc {
            code: cnode::CODE_INVALID_REQ,
            message: "kv transaction failed: epoch mismatch".to_owned(),
        };
        assert!(!is_txn_failed_err(&other));
    }

    #[test]
    fn not_found_classification_uses_typed_status_code() {
        let rpc_nf = SnodeClientError::Rpc {
            code: CODE_NOT_FOUND,
            message: "missing".to_owned(),
        };
        assert!(is_not_found_err(&rpc_nf));

        let quorum_nf = SnodeClientError::AllReplicasFailed {
            chunk_id: 42,
            last_error: "unrelated text".to_owned(),
            last_status_code: Some(CODE_NOT_FOUND),
        };
        assert!(is_not_found_err(&quorum_nf));

        // Arbitrary text without CODE_NOT_FOUND must not be misclassified.
        let rpc_other = SnodeClientError::Rpc {
            code: 0x0009,
            message: "key not found in message".to_owned(),
        };
        assert!(!is_not_found_err(&rpc_other));
    }
}
