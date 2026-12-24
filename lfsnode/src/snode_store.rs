//! `ShardStore` adapter backed by `morze_snode_client::SnodeClient`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::net::SocketAddr;

use cnode::wire::Anchor;
use cnode::{ChunkId, NodeState, PoolId, ProtectionSpec};
use morze_snode_client::{SnodeClient, SnodeClientError, CODE_SEALED};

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

    /// Enable opt-in RDMA data-plane transfers on the underlying `SnodeClient`.
    #[cfg(feature = "rdma")]
    pub fn enable_rdma(&self, cfg: morze_snode_client::RdmaClientConfig) {
        self.inner.borrow_mut().enable_rdma(cfg);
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
            } => StoreError::Io(format!("CODE_SEALED: {message}")),
            other => StoreError::Io(other.to_string()),
        }
    }

    fn is_not_found(err: &SnodeClientError) -> bool {
        match err {
            SnodeClientError::AllReplicasFailed { last_error, .. } => {
                last_error.contains("not found")
                    || last_error.contains("NotFound")
                    || last_error.contains("0xff8")
            }
            SnodeClientError::Rpc { code, message } => {
                *code == 0xff8
                    || message.contains("not found")
                    || message.contains("NotFound")
            }
            _ => false,
        }
    }
}

impl ShardStore for SnodeShardStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        if data.is_empty() {
            // Avoid writing a 16-byte MZVR header for empty chunks that may be
            // written later via raw OP_POOL_APPEND(offset=0).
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
        let addrs: Vec<SocketAddr> = {
            let client = self.inner.borrow();
            let mut out = BTreeSet::new();
            for n in client.map().nodes.values().filter(|n| n.state == NodeState::Up) {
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
            out.into_iter().collect()
        };
        if addrs.is_empty() {
            return Ok(Vec::new());
        }
        const LIST_LIMIT: u32 = 1024;
        let mut unique = BTreeSet::new();
        for addr in addrs {
            let mut cursor: ChunkId = 0;
            while let Ok(batch) = self
                .inner
                .borrow_mut()
                .list_pool_chunks(addr, pool_id, cursor, LIST_LIMIT)
            {
                if batch.is_empty() {
                    break;
                }
                let last = *batch.last().expect("non-empty batch");
                let count = batch.len();
                unique.extend(batch);
                if count < LIST_LIMIT as usize {
                    break;
                }
                cursor = last.saturating_add(1);
            }
        }
        Ok(unique.into_iter().collect())
    }
}
