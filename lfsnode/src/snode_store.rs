//! `ShardStore` adapter backed by `morze_snode_client::SnodeClient`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::net::SocketAddr;

use cnode::wire::Anchor;
use cnode::{ChunkId, NodeState, PoolId, ProtectionSpec};
use morze_snode_client::{SnodeClient, SnodeClientError, CODE_NOT_FOUND, CODE_SEALED};

use crate::traits::{ShardStore, StoreError};

const DEFAULT_PROTECTION: ProtectionSpec = ProtectionSpec::Replicate { n: 3, w: 2 };

/// Single-threaded [`ShardStore`] wrapping a `SnodeClient` in a `RefCell`.
pub struct SnodeShardStore {
    inner: RefCell<SnodeClient>,
}

impl SnodeShardStore {
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let client = SnodeClient::from_anchor(anchor)?.with_timeout_ms(1_500);
        Ok(Self {
            inner: RefCell::new(client),
        })
    }

    pub fn new(client: SnodeClient) -> Self {
        Self {
            inner: RefCell::new(client),
        }
    }

    fn protection_for(&self, pool_id: PoolId) -> ProtectionSpec {
        let mut client = self.inner.borrow_mut();
        if !client.map().pools.contains_key(&pool_id) {
            let _ = client.refresh_map();
        }
        client
            .map()
            .pools
            .get(&pool_id)
            .map(|p| p.policy.default_protection)
            .unwrap_or(DEFAULT_PROTECTION)
    }

    fn map_err(err: SnodeClientError) -> StoreError {
        match err {
            SnodeClientError::Rpc {
                code: CODE_SEALED,
                message,
            } => StoreError::Sealed(message),
            other => StoreError::Io(other.to_string()),
        }
    }

    fn is_not_found(err: &SnodeClientError) -> bool {
        matches!(
            err,
            SnodeClientError::Rpc {
                code: CODE_NOT_FOUND,
                ..
            } | SnodeClientError::AllReplicasFailed {
                last_status_code: Some(CODE_NOT_FOUND),
                ..
            } | SnodeClientError::QuorumNotReached {
                acked: 0,
                last_status_code: Some(CODE_NOT_FOUND),
                ..
            }
        )
    }
}

fn collect_list_addrs(map: &cnode::map::ClusterMap) -> Result<Vec<SocketAddr>, StoreError> {
    let mut out = BTreeSet::new();
    for (node_id, n) in &map.nodes {
        if n.state == NodeState::Down {
            return Err(StoreError::Io(format!(
                "node {node_id} is down; failing closed in list_chunks"
            )));
        }
        if n.state != NodeState::Up {
            continue;
        }
        for dev in n.devices.values() {
            if let Ok(addr) = format!("{}:{}", n.addr, dev.udp_port).parse::<SocketAddr>() {
                out.insert(addr);
            }
        }
        if n.devices.is_empty() {
            if let Ok(addr) = n.addr.parse::<SocketAddr>() {
                out.insert(addr);
            }
        }
    }
    Ok(out.into_iter().collect())
}

#[inline]
fn next_list_cursor(batch_len: usize, last: ChunkId, limit: usize) -> Option<ChunkId> {
    if batch_len < limit || last == u128::MAX {
        None
    } else {
        Some(last + 1)
    }
}

impl ShardStore for SnodeShardStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        if data.is_empty() {
            return Ok(());
        }
        let prot = self.protection_for(pool_id);
        self.inner
            .borrow_mut()
            .put_replicated(pool_id, chunk_id, data, &prot)
            .map(|_| ())
            .map_err(Self::map_err)
    }

    fn put_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        if data.is_empty() {
            return Ok(());
        }
        self.inner
            .borrow_mut()
            .put_protected(pool_id, chunk_id, data, protection)
            .map(|_| ())
            .map_err(Self::map_err)
    }

    fn append_chunk(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        let prot = self.protection_for(pool_id);
        self.inner
            .borrow_mut()
            .append_replicated(pool_id, chunk_id, offset, data, &prot)
            .map_err(Self::map_err)
    }

    fn get_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<Vec<u8>, StoreError> {
        let prot = self.protection_for(pool_id);
        match self
            .inner
            .borrow_mut()
            .get_replicated(pool_id, chunk_id, &prot)
        {
            Ok(bytes) => Ok(bytes),
            Err(ref e) if Self::is_not_found(e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            Err(e) => Err(Self::map_err(e)),
        }
    }

    fn get_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        match self
            .inner
            .borrow_mut()
            .get_protected(pool_id, chunk_id, protection)
        {
            Ok(bytes) => Ok(bytes),
            Err(ref e) if Self::is_not_found(e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            Err(e) => Err(Self::map_err(e)),
        }
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StoreError> {
        let len_u32 = u32::try_from(len)
            .map_err(|_| StoreError::Io(format!("get_range len {len} exceeds u32::MAX")))?;
        let prot = self.protection_for(pool_id);
        match self
            .inner
            .borrow_mut()
            .get_range_replicated(pool_id, chunk_id, offset, len_u32, &prot)
        {
            Ok(bytes) => Ok(bytes),
            Err(ref e) if Self::is_not_found(e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            Err(e) => Err(Self::map_err(e)),
        }
    }

    fn get_range_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        let len_u32 = u32::try_from(len)
            .map_err(|_| StoreError::Io(format!("get_range len {len} exceeds u32::MAX")))?;
        match self
            .inner
            .borrow_mut()
            .get_range_protected(pool_id, chunk_id, offset, len_u32, protection)
        {
            Ok(bytes) => Ok(bytes),
            Err(ref e) if Self::is_not_found(e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            Err(e) => Err(Self::map_err(e)),
        }
    }

    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        let prot = self.protection_for(pool_id);
        self.inner
            .borrow_mut()
            .delete_replicated(pool_id, chunk_id, &prot)
            .map(|_| ())
            .map_err(Self::map_err)
    }

    fn delete_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        self.inner
            .borrow_mut()
            .delete_protected(pool_id, chunk_id, protection)
            .map(|_| ())
            .map_err(Self::map_err)
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        let prot = self.protection_for(pool_id);
        match self
            .inner
            .borrow_mut()
            .seal_replicated(pool_id, chunk_id, &prot)
        {
            Ok(len) => Ok(len),
            Err(ref e) if Self::is_not_found(e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            Err(e) => Err(Self::map_err(e)),
        }
    }

    fn chunk_len(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        self.get_chunk(pool_id, chunk_id).map(|b| b.len() as u64)
    }

    fn chunk_len_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<u64, StoreError> {
        match self
            .inner
            .borrow_mut()
            .get_protected(pool_id, chunk_id, protection)
        {
            Ok(bytes) => Ok(bytes.len() as u64),
            Err(ref e) if Self::is_not_found(e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            Err(e) => Err(Self::map_err(e)),
        }
    }

    fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
        let addrs = {
            let client = self.inner.borrow();
            collect_list_addrs(client.map())?
        };
        if addrs.is_empty() {
            return Ok(Vec::new());
        }
        const LIST_LIMIT: u32 = 1024;
        let mut unique = BTreeSet::new();
        for addr in addrs {
            let mut cursor: ChunkId = 0;
            loop {
                let batch = self
                    .inner
                    .borrow_mut()
                    .list_pool_chunks(addr, pool_id, cursor, LIST_LIMIT)
                    .map_err(Self::map_err)?;
                if batch.is_empty() {
                    break;
                }
                let Some(&last) = batch.last() else {
                    break;
                };
                let count = batch.len();
                unique.extend(batch);
                match next_list_cursor(count, last, LIST_LIMIT as usize) {
                    Some(next) => cursor = next,
                    None => break,
                }
            }
        }
        Ok(unique.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cnode::map::ClusterMap;
    use cnode::NodeRecord;

    #[test]
    fn list_addrs_fails_closed_when_node_is_down() {
        let mut map = ClusterMap::new(1);
        map.nodes.insert(
            1,
            NodeRecord {
                node_id: 1,
                addr: "127.0.0.1:9001".into(),
                state: NodeState::Up,
                devices: Default::default(),
                failure_domain: Default::default(),
                lease_until_ms: 0,
                down_since_ms: None,
            },
        );
        assert_eq!(collect_list_addrs(&map).unwrap().len(), 1);

        map.nodes.insert(
            2,
            NodeRecord {
                node_id: 2,
                addr: "127.0.0.1:9002".into(),
                state: NodeState::Down,
                devices: Default::default(),
                failure_domain: Default::default(),
                lease_until_ms: 0,
                down_since_ms: None,
            },
        );
        let err = collect_list_addrs(&map).expect_err("must fail closed when a node is Down");
        assert!(format!("{err:?}").contains("down"));
    }

    #[test]
    fn next_list_cursor_terminates_at_u128_max() {
        assert_eq!(next_list_cursor(1024, u128::MAX, 1024), None);
        assert_eq!(next_list_cursor(1023, 42, 1024), None);
        assert_eq!(next_list_cursor(1024, 42, 1024), Some(43));
    }

    #[test]
    fn is_not_found_uses_typed_code_only() {
        assert!(SnodeShardStore::is_not_found(&SnodeClientError::Rpc {
            code: CODE_NOT_FOUND,
            message: String::new(),
        }));
        assert!(SnodeShardStore::is_not_found(
            &SnodeClientError::AllReplicasFailed {
                chunk_id: 1,
                last_error: "opaque".into(),
                last_status_code: Some(CODE_NOT_FOUND),
            }
        ));
        assert!(SnodeShardStore::is_not_found(
            &SnodeClientError::QuorumNotReached {
                acked: 0,
                need: 2,
                last_error: "not found".into(),
                last_status_code: Some(CODE_NOT_FOUND),
            }
        ));
        assert!(!SnodeShardStore::is_not_found(
            &SnodeClientError::QuorumNotReached {
                acked: 1,
                need: 2,
                last_error: "not found".into(),
                last_status_code: Some(CODE_NOT_FOUND),
            }
        ));
        assert!(!SnodeShardStore::is_not_found(&SnodeClientError::Rpc {
            code: CODE_SEALED,
            message: "not found".into(),
        }));
        assert!(!SnodeShardStore::is_not_found(
            &SnodeClientError::AllReplicasFailed {
                chunk_id: 1,
                last_error: "chunk not found (0xff8)".into(),
                last_status_code: None,
            }
        ));
    }
}
