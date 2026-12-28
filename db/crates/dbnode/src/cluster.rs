//! Cluster metadata store and isolated host-lease renewal thread.
//!
//! All `cnode` Raft keys are tenant-namespaced:
//! - `morzedb/<tenant_id>/root_meta_shard` -- root pointer to `Shard 0`
//! - `morzedb/<tenant_id>/lease/dbnode/<node_id>` -- host session lease
//! - `morzedb/<tenant_id>/lease/dbnode/<node_id>/addr` -- owner address companion key
//! - `morzedb/<tenant_id>/lease/shard0` -- `Shard 0` leader lease

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_cnode_proto::kv::{KvCompare, KvOp};
use morze_cnode_proto::map::{
    ClusterMap, CnodeCommand, DeviceState, NodeState, PoolId, ProtectionSpec,
};
use morze_cnode_proto::wire::{Anchor, AnchorPeer, CODE_LEASE_HELD, CODE_TXN_FAILED};
use morze_snode_client::{SnodeClient, SnodeClientError};
use shinkansen::rpc::dispatch::CODE_NOT_FOUND;

/// Default tenant ID used when none is specified.
pub const DEFAULT_TENANT_ID: &str = "default";

/// Legacy default root pointer key (prefer [`root_meta_key`] with an explicit tenant ID).
pub const ROOT_META_KEY: &str = "morzedb/default/root_meta_shard";

/// Tenant-namespaced `cnode` Raft KV key holding the root pointer to `Shard 0`.
pub fn root_meta_key(tenant_id: &str) -> String {
    format!("morzedb/{tenant_id}/root_meta_shard")
}

/// Tenant-namespaced `cnode` Raft lease key for a given `dbnode` host.
pub fn lease_key(tenant_id: &str, node_id: u64) -> String {
    format!("morzedb/{tenant_id}/lease/dbnode/{node_id}")
}

/// Tenant-namespaced companion KV key storing the owner address for `lease_key(tenant_id, node_id)`.
pub fn lease_addr_key(tenant_id: &str, node_id: u64) -> String {
    format!("morzedb/{tenant_id}/lease/dbnode/{node_id}/addr")
}

/// Tenant-namespaced prefix matching all host leases.
pub fn lease_prefix(tenant_id: &str) -> String {
    format!("morzedb/{tenant_id}/lease/dbnode/")
}

/// Tenant-namespaced `cnode` Raft lease key for the `Shard 0` leader.
pub fn shard0_lease_key(tenant_id: &str) -> String {
    format!("morzedb/{tenant_id}/lease/shard0")
}

/// Tenant-namespaced companion KV key storing the owner address for `shard0_lease_key(tenant_id)`.
pub fn shard0_lease_addr_key(tenant_id: &str) -> String {
    format!("morzedb/{tenant_id}/lease/shard0/addr")
}

/// Tenant-namespaced `cnode` Raft KV key storing the strictly monotonic cluster epoch sequence.
pub fn epoch_seq_key(tenant_id: &str) -> String {
    format!("morzedb/{tenant_id}/epoch_seq")
}

/// Current wall-clock timestamp in milliseconds since UNIX_EPOCH.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

/// Return `true` if a `CnodeClientError` represents an application-level CAS/lease rejection
/// rather than a transport or leadership error.
pub fn is_cnode_cas_rejection(err: &CnodeClientError) -> bool {
    matches!(
        err,
        CnodeClientError::Rpc {
            code: CODE_TXN_FAILED | CODE_LEASE_HELD,
            ..
        }
    )
}

/// Return `true` if an `SnodeClientError` represents a typed `CODE_NOT_FOUND` response.
pub fn is_snode_not_found(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::Rpc { code, .. } => *code == CODE_NOT_FOUND,
        SnodeClientError::AllReplicasFailed {
            last_status_code, ..
        } => *last_status_code == Some(CODE_NOT_FOUND),
        SnodeClientError::QuorumNotReached {
            last_status_code, ..
        } => *last_status_code == Some(CODE_NOT_FOUND),
        _ => false,
    }
}

/// Storage backend for `cnode` root pointer, host leases, and immutable chunks.
pub trait ClusterMetaStore: Send + Sync {
    /// Acquire or renew the host lease for `node_id` and return its epoch.
    fn acquire_or_renew_lease(
        &self,
        node_id: u64,
        addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String>;

    /// Release the host lease held by `node_id` at `epoch`.
    fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String>;

    /// Read the active (unexpired) lease record as `(owner_addr, lease_epoch, expires_at_ms)`.
    fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String>;

    /// List all active (unexpired) host leases as `(node_id, owner_addr, lease_epoch, expires_at_ms)`.
    fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String>;

    /// Fetch the root metadata pointer bytes stored at `root_meta_key(tenant_id)`.
    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String>;

    /// Atomically compare-and-swap `root_meta_key(tenant_id)`.
    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String>;

    /// Persist an immutable chunk (backed by `snode` in cluster mode).
    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String>;

    /// Append bytes at exact `offset` to an unsealed chunk and return the new total length.
    fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String>;

    /// Load an immutable chunk by ID.
    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String>;

    /// Read a byte range `[offset, offset + len)` from a chunk (clamped at EOF).
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String>;

    /// Seal a chunk (`OP_POOL_SEAL`) at `epoch` and return its finalized length in bytes.
    fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String>;

    /// Seal a chunk (`OP_POOL_SEAL`) at `epoch`, returning `Ok(None)` when the chunk
    /// does not exist.
    fn seal_chunk_opt(&self, chunk_id: u128, epoch: u64) -> Result<Option<u64>, String> {
        match self.seal_chunk(chunk_id, epoch) {
            Ok(len) => Ok(Some(len)),
            Err(e) if e.to_ascii_lowercase().contains("not found") => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete an immutable chunk by ID.
    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String>;

    /// Acquire or renew the `Shard 0` leader lease and return its epoch.
    fn acquire_or_renew_shard0_lease(
        &self,
        owner_node_id: u64,
        owner_addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String>;

    /// Release the `Shard 0` leader lease held at `epoch`.
    fn release_shard0_lease(&self, epoch: u64) -> Result<(), String>;

    /// Read the active (unexpired) `Shard 0` leader lease as `(owner_addr, lease_epoch, expires_at_ms)`.
    fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String>;

    /// Mint a strictly monotonic cluster-wide fencing epoch (`>= 1`).
    fn next_cluster_epoch(&self) -> Result<u64, String>;
}

#[derive(Debug, Clone)]
struct MemLease {
    owner_addr: String,
    epoch: u64,
    expires_at_ms: u64,
}

#[derive(Debug, Clone)]
struct MemShard0Lease {
    owner_node_id: u64,
    owner_addr: String,
    epoch: u64,
    expires_at_ms: u64,
}

#[derive(Default)]
struct InMemoryState {
    leases: BTreeMap<u64, MemLease>,
    shard0_lease: Option<MemShard0Lease>,
    epoch_seq: u64,
    root_meta: Option<Vec<u8>>,
    chunks: BTreeMap<u128, Vec<u8>>,
    sealed_chunks: BTreeMap<u128, u64>,
    fault_lease_renew: bool,
}

/// Thread-safe in-memory [`ClusterMetaStore`] for deterministic tests.
#[derive(Clone, Default)]
pub struct InMemoryClusterStore {
    inner: Arc<Mutex<InMemoryState>>,
}

impl InMemoryClusterStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inject or clear lease renewal failures for zombie-fencing tests.
    pub fn set_lease_renew_fault(&self, fail: bool) {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        st.fault_lease_renew = fail;
    }

    /// Force an existing lease (and any `Shard 0` leader lease held by `node_id`)
    /// to appear expired immediately.
    pub fn expire_lease_now(&self, node_id: u64) {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if let Some(rec) = st.leases.get_mut(&node_id) {
            rec.expires_at_ms = 0;
        }
        if let Some(s0) = st.shard0_lease.as_mut() {
            if s0.owner_node_id == node_id {
                s0.expires_at_ms = 0;
            }
        }
    }

    /// Return the number of live chunks stored in memory.
    pub fn chunk_count(&self) -> usize {
        self.inner
            .lock()
            .expect("in-memory store poisoned")
            .chunks
            .len()
    }

    /// Return `true` if `chunk_id` has been sealed.
    pub fn is_chunk_sealed(&self, chunk_id: u128) -> bool {
        self.inner
            .lock()
            .expect("in-memory store poisoned")
            .sealed_chunks
            .contains_key(&chunk_id)
    }
}

impl ClusterMetaStore for InMemoryClusterStore {
    fn acquire_or_renew_lease(
        &self,
        node_id: u64,
        addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if st.fault_lease_renew {
            return Err("injected lease renewal failure".to_string());
        }
        let expires_at_ms = now_ms.saturating_add(ttl_ms);
        if let Some(rec) = st.leases.get_mut(&node_id) {
            if rec.expires_at_ms > now_ms && rec.owner_addr == addr {
                rec.expires_at_ms = expires_at_ms;
                return Ok(rec.epoch);
            }
            let next_epoch = rec.epoch.saturating_add(1).max(1);
            rec.owner_addr = addr.to_string();
            rec.epoch = next_epoch;
            rec.expires_at_ms = expires_at_ms;
            return Ok(next_epoch);
        }
        let rec = MemLease {
            owner_addr: addr.to_string(),
            epoch: 1,
            expires_at_ms,
        };
        st.leases.insert(node_id, rec);
        Ok(1)
    }

    fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if let Some(rec) = st.leases.get_mut(&node_id) {
            if rec.epoch == epoch {
                rec.expires_at_ms = 0;
            }
        }
        Ok(())
    }

    fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        let st = self.inner.lock().expect("in-memory store poisoned");
        let Some(rec) = st.leases.get(&node_id) else {
            return Ok(None);
        };
        if rec.expires_at_ms <= now_ms {
            return Ok(None);
        }
        Ok(Some((rec.owner_addr.clone(), rec.epoch, rec.expires_at_ms)))
    }

    fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
        let st = self.inner.lock().expect("in-memory store poisoned");
        let mut out = Vec::new();
        for (&node_id, rec) in &st.leases {
            if rec.expires_at_ms > now_ms {
                out.push((node_id, rec.owner_addr.clone(), rec.epoch, rec.expires_at_ms));
            }
        }
        Ok(out)
    }

    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
        let st = self.inner.lock().expect("in-memory store poisoned");
        Ok(st.root_meta.clone())
    }

    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if st.root_meta.as_deref() == expected {
            st.root_meta = Some(new_val.to_vec());
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if st.sealed_chunks.contains_key(&chunk_id) {
            return Err(format!("chunk {chunk_id} is sealed and immutable"));
        }
        st.chunks.insert(chunk_id, bytes);
        Ok(())
    }

    fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if st.sealed_chunks.contains_key(&chunk_id) {
            return Err(format!("chunk {chunk_id} is sealed and immutable"));
        }
        let buf = st.chunks.entry(chunk_id).or_default();
        let current_len = buf.len() as u64;
        if offset != current_len {
            return Err(format!(
                "chunk {chunk_id} append offset mismatch: expected {current_len}, got {offset}"
            ));
        }
        buf.extend_from_slice(bytes);
        Ok(buf.len() as u64)
    }

    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        let st = self.inner.lock().expect("in-memory store poisoned");
        Ok(st.chunks.get(&chunk_id).cloned())
    }

    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        let st = self.inner.lock().expect("in-memory store poisoned");
        let Some(bytes) = st.chunks.get(&chunk_id) else {
            return Err(format!("chunk {chunk_id} not found"));
        };
        let total = bytes.len() as u64;
        if offset >= total || len == 0 {
            return Ok(Vec::new());
        }
        let start = offset as usize;
        let end = offset.saturating_add(len as u64).min(total) as usize;
        Ok(bytes[start..end].to_vec())
    }

    fn seal_chunk(&self, chunk_id: u128, _epoch: u64) -> Result<u64, String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if let Some(&len) = st.sealed_chunks.get(&chunk_id) {
            return Ok(len);
        }
        let Some(bytes) = st.chunks.get(&chunk_id) else {
            return Err(format!("chunk {chunk_id} not found"));
        };
        let len = bytes.len() as u64;
        st.sealed_chunks.insert(chunk_id, len);
        Ok(len)
    }

    fn seal_chunk_opt(&self, chunk_id: u128, _epoch: u64) -> Result<Option<u64>, String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if let Some(&len) = st.sealed_chunks.get(&chunk_id) {
            return Ok(Some(len));
        }
        let Some(bytes) = st.chunks.get(&chunk_id) else {
            return Ok(None);
        };
        let len = bytes.len() as u64;
        st.sealed_chunks.insert(chunk_id, len);
        Ok(Some(len))
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        st.chunks.remove(&chunk_id);
        st.sealed_chunks.remove(&chunk_id);
        Ok(())
    }

    fn acquire_or_renew_shard0_lease(
        &self,
        owner_node_id: u64,
        owner_addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        let expires_at_ms = now_ms.saturating_add(ttl_ms);
        if let Some(rec) = st.shard0_lease.as_mut() {
            if rec.expires_at_ms > now_ms {
                if rec.owner_node_id == owner_node_id && rec.owner_addr == owner_addr {
                    rec.expires_at_ms = rec.expires_at_ms.max(expires_at_ms);
                    return Ok(rec.epoch);
                }
                return Err(format!(
                    "shard0 lease held by node {} until {}",
                    rec.owner_node_id, rec.expires_at_ms
                ));
            }
            let next_epoch = rec.epoch.saturating_add(1).max(1);
            rec.owner_node_id = owner_node_id;
            rec.owner_addr = owner_addr.to_string();
            rec.epoch = next_epoch;
            rec.expires_at_ms = expires_at_ms;
            return Ok(next_epoch);
        }
        st.shard0_lease = Some(MemShard0Lease {
            owner_node_id,
            owner_addr: owner_addr.to_string(),
            epoch: 1,
            expires_at_ms,
        });
        Ok(1)
    }

    fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if let Some(rec) = st.shard0_lease.as_mut() {
            if rec.epoch == epoch {
                rec.expires_at_ms = 0;
            }
        }
        Ok(())
    }

    fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        let st = self.inner.lock().expect("in-memory store poisoned");
        let Some(rec) = st.shard0_lease.as_ref() else {
            return Ok(None);
        };
        if rec.expires_at_ms <= now_ms {
            return Ok(None);
        }
        Ok(Some((rec.owner_addr.clone(), rec.epoch, rec.expires_at_ms)))
    }

    fn next_cluster_epoch(&self) -> Result<u64, String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        st.epoch_seq = st.epoch_seq.saturating_add(1).max(1);
        Ok(st.epoch_seq)
    }
}

struct SnodeState {
    client: Option<SnodeClient>,
}

/// Real cluster [`ClusterMetaStore`] backed by `morze-cnode-client` and `morze-snode-client`.
///
/// Separate locks keep slow `snode` chunk I/O from stalling `cnode` lease renewals.
/// For per-lane zero-lock reads, call [`Self::clone_snode_handle`] so each lane owns
/// its own [`SnodeClient`].
pub struct RealClusterStore {
    tenant_id: String,
    pool_id: PoolId,
    anchor: Anchor,
    cnode: Mutex<CnodeClient>,
    snode: Mutex<SnodeState>,
}

/// Collect UDP addresses of all storage devices serving `pool_id`.
///
/// Fails closed if `pool_id` is missing, any `NodeState::Down` node owns a non-`Out`
/// device matching the pool's `device_class`, any matching device has an invalid address
/// or port, or no matching devices remain. `NodeState::Draining` nodes and
/// `DeviceState::Degraded` devices are included because they still hold live replicas.
pub fn collect_pool_snode_addrs(
    map: &ClusterMap,
    pool_id: PoolId,
) -> Result<BTreeSet<SocketAddr>, String> {
    let pool = map
        .pools
        .get(&pool_id)
        .ok_or_else(|| format!("pool {pool_id} not found in snode cluster map"))?;
    let required_class = pool.policy.device_class;

    let mut active_addrs: BTreeSet<SocketAddr> = BTreeSet::new();
    for (&node_id, node) in &map.nodes {
        let mut matching_devices = Vec::new();
        for (&dev_id, dev) in &node.devices {
            if dev.state == DeviceState::Out {
                continue;
            }
            if let Some(class) = required_class {
                if dev.caps.device_class != class {
                    continue;
                }
            }
            matching_devices.push((dev_id, dev));
        }

        if matching_devices.is_empty() {
            continue;
        }

        match node.state {
            NodeState::Up | NodeState::Draining => {}
            NodeState::Down => {
                return Err(format!(
                    "snode {node_id} is Down while owning {} non-Out device(s) serving pool {pool_id}",
                    matching_devices.len()
                ));
            }
        }

        for (dev_id, dev) in matching_devices {
            if dev.udp_port == 0 {
                return Err(format!(
                    "active snode {node_id} device {dev_id} has invalid udp_port 0"
                ));
            }
            let addr = if let Ok(ip) = node.addr.parse::<IpAddr>() {
                SocketAddr::new(ip, dev.udp_port)
            } else if let Ok(mut sock) = node.addr.parse::<SocketAddr>() {
                sock.set_port(dev.udp_port);
                sock
            } else {
                return Err(format!(
                    "active snode {node_id} device {dev_id} has invalid addr '{}'",
                    node.addr
                ));
            };
            active_addrs.insert(addr);
        }
    }

    if active_addrs.is_empty() {
        return Err(format!("no active snodes found for pool {pool_id}"));
    }

    Ok(active_addrs)
}

impl RealClusterStore {
    /// Connect to a `cnode` cluster with explicit tenant isolation, pool ID,
    /// cluster UUID, and real `AnchorPeer` node IDs.
    pub fn connect(
        tenant_id: String,
        pool_id: PoolId,
        cluster_uuid: u128,
        peers: Vec<AnchorPeer>,
    ) -> Result<Self, String> {
        Self::connect_with_auth(tenant_id, pool_id, cluster_uuid, peers, None)
    }

    /// Connect to a `cnode` cluster with an optional anchor authentication token.
    pub fn connect_with_auth(
        tenant_id: String,
        pool_id: PoolId,
        cluster_uuid: u128,
        peers: Vec<AnchorPeer>,
        auth_token: Option<String>,
    ) -> Result<Self, String> {
        crate::config::validate_tenant_id(&tenant_id)
            .map_err(|e| format!("RealClusterStore::connect: {e}"))?;
        if pool_id == 0 {
            return Err("RealClusterStore::connect: pool_id must be > 0".to_string());
        }
        if peers.is_empty() {
            return Err("RealClusterStore::connect: peers must not be empty".to_string());
        }
        let mut addrs = Vec::with_capacity(peers.len());
        let mut seen_ids = std::collections::BTreeSet::new();
        for peer in &peers {
            if peer.id == 0 {
                return Err("RealClusterStore::connect: AnchorPeer id must be > 0".to_string());
            }
            if !seen_ids.insert(peer.id) {
                return Err(format!(
                    "RealClusterStore::connect: duplicate AnchorPeer id {}",
                    peer.id
                ));
            }
            let addr: SocketAddr = peer
                .addr
                .parse()
                .map_err(|e| format!("invalid AnchorPeer addr '{}': {e}", peer.addr))?;
            addrs.push(addr);
        }
        let anchor = Anchor {
            cluster_uuid,
            peers,
            auth_token,
        };
        let cnode = CnodeClient::from_peers(addrs).map_err(|e| e.to_string())?;
        Ok(Self {
            tenant_id,
            pool_id,
            anchor,
            cnode: Mutex::new(cnode),
            snode: Mutex::new(SnodeState { client: None }),
        })
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn pool_id(&self) -> PoolId {
        self.pool_id
    }

    pub fn anchor(&self) -> &Anchor {
        &self.anchor
    }

    /// Create an independent per-lane [`SnodeClient`] handle without touching any mutex.
    ///
    /// Lanes call this once at startup so hot-path chunk reads do not contend on
    /// `RealClusterStore`'s internal `snode` mutex.
    pub fn clone_snode_handle(&self) -> Result<SnodeClient, String> {
        SnodeClient::from_anchor(&self.anchor).map_err(|e| e.to_string())
    }

    fn ensure_snode<'a>(
        state: &'a mut SnodeState,
        anchor: &Anchor,
    ) -> Result<&'a mut SnodeClient, String> {
        if state.client.is_none() {
            let client = SnodeClient::from_anchor(anchor).map_err(|e| e.to_string())?;
            state.client = Some(client);
        }
        Ok(state.client.as_mut().expect("snode initialized"))
    }

    fn protection_for(snode: &SnodeClient, pool_id: PoolId) -> Result<ProtectionSpec, String> {
        snode
            .map()
            .pools
            .get(&pool_id)
            .map(|p| p.policy.default_protection)
            .ok_or_else(|| format!("pool {pool_id} not found in snode cluster map"))
    }

    /// List every chunk ID stored in `self.pool_id` across all active snodes serving the pool.
    ///
    /// Paginates monotonically with bounded page size and returns a sorted, deduplicated
    /// `Vec<u128>`. Fails closed if the cluster map cannot be refreshed, no active snodes
    /// serve the pool, any active snode fails to respond, or pagination fails to advance.
    pub fn list_all_pool_chunks(&self) -> Result<Vec<u128>, String> {
        const PAGE_LIMIT: u32 = 1024;

        let mut guard = self.snode.lock().expect("real snode client poisoned");
        let pool_id = self.pool_id;
        let snode = Self::ensure_snode(&mut guard, &self.anchor)?;
        snode
            .refresh_map()
            .map_err(|e| format!("failed to refresh snode cluster map: {e}"))?;

        let active_addrs = collect_pool_snode_addrs(snode.map(), pool_id)?;

        let mut all_ids: BTreeSet<u128> = BTreeSet::new();
        for addr in active_addrs {
            let mut cursor: u128 = 0;
            loop {
                let page = snode
                    .list_pool_chunks(addr, pool_id, cursor, PAGE_LIMIT)
                    .map_err(|e| {
                        format!(
                            "list_pool_chunks failed on snode {addr} pool {pool_id} cursor {cursor:#x}: {e}"
                        )
                    })?;
                if page.is_empty() {
                    break;
                }
                let last = *page.last().expect("page is non-empty");
                if last < cursor {
                    return Err(format!(
                        "non-advancing cursor from snode {addr} pool {pool_id}: last={last:#x} < cursor={cursor:#x}"
                    ));
                }
                let page_len = page.len() as u32;
                all_ids.extend(page);
                if page_len < PAGE_LIMIT {
                    break;
                }
                match last.checked_add(1) {
                    Some(next) if next > cursor => cursor = next,
                    Some(_) => {
                        return Err(format!(
                            "non-advancing cursor from snode {addr} pool {pool_id}: cursor={cursor:#x}"
                        ));
                    }
                    None => break,
                }
            }
        }

        Ok(all_ids.into_iter().collect())
    }
}

impl ClusterMetaStore for RealClusterStore {
    fn acquire_or_renew_lease(
        &self,
        node_id: u64,
        addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let lkey = lease_key(&self.tenant_id, node_id);
        let akey = lease_addr_key(&self.tenant_id, node_id);
        let lease_until_ms = now_ms.saturating_add(ttl_ms);

        // Step 1: acquire or extend the Raft lease.
        cnode
            .propose(&CnodeCommand::AcquireLease {
                key: lkey.clone(),
                owner: node_id,
                lease_until_ms,
                now_ms,
            })
            .map_err(|e| {
                if is_cnode_cas_rejection(&e) {
                    format!("lease rejected for node {node_id}: {e}")
                } else {
                    format!("lease transport error for node {node_id}: {e}")
                }
            })?;

        let rec = cnode
            .lease_get(&lkey)
            .map_err(|e| format!("lease_get transport error for node {node_id}: {e}"))?
            .ok_or_else(|| format!("lease missing after acquire for node {node_id}"))?;

        // Step 2: atomically bind the owner address to the acquired lease epoch via KvTxn CAS.
        if let Err(e) = cnode.propose(&CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: rec.lease_epoch,
            }],
            ops: vec![KvOp::Put {
                key: akey,
                value: addr.as_bytes().to_vec(),
                lease_key: Some(lkey.clone()),
            }],
        }) {
            let _ = cnode.release_lease(lkey, node_id, rec.lease_epoch);
            return Err(if is_cnode_cas_rejection(&e) {
                format!("lease addr CAS rejected for node {node_id}: {e}")
            } else {
                format!("lease addr transport error for node {node_id}: {e}")
            });
        }

        Ok(rec.lease_epoch)
    }

    fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        cnode
            .release_lease(lease_key(&self.tenant_id, node_id), node_id, epoch)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let Some(rec) = cnode
            .lease_get(&lease_key(&self.tenant_id, node_id))
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        if rec.owner.is_none() || rec.lease_until_ms <= now_ms {
            return Ok(None);
        }
        let addr = match cnode
            .kv_get(&lease_addr_key(&self.tenant_id, node_id))
            .map_err(|e| e.to_string())?
        {
            Some(e) => String::from_utf8(e.value)
                .map_err(|err| format!("invalid UTF-8 lease addr for node {node_id}: {err}"))?,
            None => String::new(),
        };
        Ok(Some((addr, rec.lease_epoch, rec.lease_until_ms)))
    }

    fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let prefix = lease_prefix(&self.tenant_id);
        let records = cnode.lease_list(&prefix).map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        for (key, rec) in records {
            let Some(suffix) = key.strip_prefix(&prefix) else {
                continue;
            };
            let Ok(node_id) = suffix.parse::<u64>() else {
                continue;
            };
            if rec.owner.is_none() || rec.lease_until_ms <= now_ms {
                continue;
            }
            let addr = match cnode
                .kv_get(&lease_addr_key(&self.tenant_id, node_id))
                .map_err(|e| e.to_string())?
            {
                Some(e) => String::from_utf8(e.value).map_err(|err| {
                    format!("invalid UTF-8 lease addr for node {node_id}: {err}")
                })?,
                None => String::new(),
            };
            out.push((node_id, addr, rec.lease_epoch, rec.lease_until_ms));
        }
        Ok(out)
    }

    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let key = root_meta_key(&self.tenant_id);
        Ok(cnode
            .kv_get(&key)
            .map_err(|e| e.to_string())?
            .map(|e| e.value))
    }

    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let key = root_meta_key(&self.tenant_id);
        let current = cnode.kv_get(&key).map_err(|e| e.to_string())?;
        let compares = match (expected, &current) {
            (None, None) => vec![KvCompare::NotExists(key.clone())],
            (Some(exp), Some(cur)) if cur.value.as_slice() == exp => {
                vec![KvCompare::VersionEq {
                    key: key.clone(),
                    version: cur.version,
                }]
            }
            _ => return Ok(false),
        };
        match cnode.propose(&CnodeCommand::KvTxn {
            compares,
            ops: vec![KvOp::Put {
                key,
                value: new_val.to_vec(),
                lease_key: None,
            }],
        }) {
            Ok(_) => Ok(true),
            Err(e) if is_cnode_cas_rejection(&e) => Ok(false),
            Err(e) => Err(format!("cas_root_meta_pointer transport error: {e}")),
        }
    }

    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
        let mut guard = self.snode.lock().expect("real snode client poisoned");
        let pool_id = self.pool_id;
        let snode = Self::ensure_snode(&mut guard, &self.anchor)?;
        let spec = Self::protection_for(snode, pool_id)?;
        snode
            .put_protected(pool_id, chunk_id, &bytes, &spec)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
        let mut guard = self.snode.lock().expect("real snode client poisoned");
        let pool_id = self.pool_id;
        let snode = Self::ensure_snode(&mut guard, &self.anchor)?;
        let spec = Self::protection_for(snode, pool_id)?;
        snode
            .append_replicated(pool_id, chunk_id, offset, bytes, &spec)
            .map_err(|e| e.to_string())
    }

    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        let mut guard = self.snode.lock().expect("real snode client poisoned");
        let pool_id = self.pool_id;
        let snode = Self::ensure_snode(&mut guard, &self.anchor)?;
        let spec = Self::protection_for(snode, pool_id)?;
        match snode.get_protected(pool_id, chunk_id, &spec) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if is_snode_not_found(&e) => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        let mut guard = self.snode.lock().expect("real snode client poisoned");
        let pool_id = self.pool_id;
        let snode = Self::ensure_snode(&mut guard, &self.anchor)?;
        let spec = Self::protection_for(snode, pool_id)?;
        match snode.get_range_protected(pool_id, chunk_id, offset, len, &spec) {
            Ok(bytes) => Ok(bytes),
            Err(e) if is_snode_not_found(&e) => Err(format!("chunk {chunk_id} not found")),
            Err(e) => Err(e.to_string()),
        }
    }

    fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
        match self.seal_chunk_opt(chunk_id, epoch)? {
            Some(len) => Ok(len),
            None => Err(format!("chunk {chunk_id} not found")),
        }
    }

    fn seal_chunk_opt(&self, chunk_id: u128, _epoch: u64) -> Result<Option<u64>, String> {
        let mut guard = self.snode.lock().expect("real snode client poisoned");
        let pool_id = self.pool_id;
        let snode = Self::ensure_snode(&mut guard, &self.anchor)?;
        let spec = Self::protection_for(snode, pool_id)?;
        match spec {
            ProtectionSpec::Replicate { .. } => {
                match snode.seal_replicated(pool_id, chunk_id, &spec) {
                    Ok(len) => Ok(Some(len)),
                    Err(e) if is_snode_not_found(&e) => Ok(None),
                    Err(e) => Err(e.to_string()),
                }
            }
            other => Err(format!(
                "seal_chunk requires replicated protection, got {other:?}"
            )),
        }
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        let mut guard = self.snode.lock().expect("real snode client poisoned");
        let pool_id = self.pool_id;
        let snode = Self::ensure_snode(&mut guard, &self.anchor)?;
        let spec = Self::protection_for(snode, pool_id)?;
        match snode.delete_protected(pool_id, chunk_id, &spec) {
            Ok(_) => Ok(()),
            Err(e) if is_snode_not_found(&e) => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }

    fn acquire_or_renew_shard0_lease(
        &self,
        owner_node_id: u64,
        owner_addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let lkey = shard0_lease_key(&self.tenant_id);
        let akey = shard0_lease_addr_key(&self.tenant_id);
        let lease_until_ms = now_ms.saturating_add(ttl_ms);

        cnode
            .propose(&CnodeCommand::AcquireLease {
                key: lkey.clone(),
                owner: owner_node_id,
                lease_until_ms,
                now_ms,
            })
            .map_err(|e| {
                if is_cnode_cas_rejection(&e) {
                    format!("shard0 lease rejected for node {owner_node_id}: {e}")
                } else {
                    format!("shard0 lease transport error for node {owner_node_id}: {e}")
                }
            })?;

        let rec = cnode
            .lease_get(&lkey)
            .map_err(|e| format!("shard0 lease_get transport error: {e}"))?
            .ok_or_else(|| "shard0 lease missing after acquire".to_string())?;

        if let Err(e) = cnode.propose(&CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: rec.lease_epoch,
            }],
            ops: vec![KvOp::Put {
                key: akey,
                value: owner_addr.as_bytes().to_vec(),
                lease_key: Some(lkey.clone()),
            }],
        }) {
            let _ = cnode.release_lease(lkey, owner_node_id, rec.lease_epoch);
            return Err(if is_cnode_cas_rejection(&e) {
                format!("shard0 lease addr CAS rejected for node {owner_node_id}: {e}")
            } else {
                format!("shard0 lease addr transport error for node {owner_node_id}: {e}")
            });
        }

        Ok(rec.lease_epoch)
    }

    fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let lkey = shard0_lease_key(&self.tenant_id);
        let Some(rec) = cnode.lease_get(&lkey).map_err(|e| e.to_string())? else {
            return Ok(());
        };
        let Some(owner) = rec.owner else {
            return Ok(());
        };
        if rec.lease_epoch != epoch {
            return Ok(());
        }
        cnode
            .release_lease(lkey, owner, epoch)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let Some(rec) = cnode
            .lease_get(&shard0_lease_key(&self.tenant_id))
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        if rec.owner.is_none() || rec.lease_until_ms <= now_ms {
            return Ok(None);
        }
        let addr = match cnode
            .kv_get(&shard0_lease_addr_key(&self.tenant_id))
            .map_err(|e| e.to_string())?
        {
            Some(e) => String::from_utf8(e.value)
                .map_err(|err| format!("invalid UTF-8 shard0 lease addr: {err}"))?,
            None => String::new(),
        };
        Ok(Some((addr, rec.lease_epoch, rec.lease_until_ms)))
    }

    fn next_cluster_epoch(&self) -> Result<u64, String> {
        let mut cnode = self.cnode.lock().expect("real cnode client poisoned");
        let key = epoch_seq_key(&self.tenant_id);
        for _ in 0..32 {
            let current = cnode.kv_get(&key).map_err(|e| e.to_string())?;
            let (compares, next_val) = match &current {
                None => (vec![KvCompare::NotExists(key.clone())], 1u64),
                Some(entry) => {
                    if entry.value.len() != 8 {
                        return Err(format!(
                            "invalid epoch_seq length: {} bytes (expected 8)",
                            entry.value.len()
                        ));
                    }
                    let prev = u64::from_le_bytes(entry.value[..8].try_into().unwrap());
                    let next = prev.max(entry.version).saturating_add(1).max(1);
                    (
                        vec![KvCompare::VersionEq {
                            key: key.clone(),
                            version: entry.version,
                        }],
                        next,
                    )
                }
            };
            match cnode.propose(&CnodeCommand::KvTxn {
                compares,
                ops: vec![KvOp::Put {
                    key: key.clone(),
                    value: next_val.to_le_bytes().to_vec(),
                    lease_key: None,
                }],
            }) {
                Ok(_) => return Ok(next_val),
                Err(e) if is_cnode_cas_rejection(&e) => continue,
                Err(e) => return Err(format!("next_cluster_epoch transport error: {e}")),
            }
        }
        Err("next_cluster_epoch exceeded CAS retry budget".to_string())
    }
}

/// Shared read-only lease state published by [`HostLeaseManager`] to lanes.
///
/// `host_lease_epoch` tracks the `cnode` host session lease epoch verified by
/// [`HostLeaseManager`]'s renewal loop. `fencing_epoch` tracks the highest
/// cluster-wide fencing epoch observed or minted by this node (e.g. via
/// [`ClusterMetaStore::next_cluster_epoch`] during failover) so advancing the
/// fencing epoch never triggers false lease-loss self-invalidation.
///
/// Fencing invariant: once `lease_lost` latches `true` (on renewal failure,
/// expiry, unexpected epoch change, or explicit invalidation), it NEVER reverts
/// to `false` and `is_lease_valid` NEVER reverts to `true` on this instance.
/// Callers must drop and re-claim shards through a fresh [`HostLeaseManager`].
pub struct LeaseStatus {
    pub host_lease_epoch: AtomicU64,
    pub fencing_epoch: AtomicU64,
    pub is_lease_valid: AtomicBool,
    pub lease_expires_at_ms: AtomicU64,
    pub lease_lost: AtomicBool,
}

impl LeaseStatus {
    pub fn new(epoch: u64, expires_at_ms: u64, valid: bool) -> Self {
        Self {
            host_lease_epoch: AtomicU64::new(epoch),
            fencing_epoch: AtomicU64::new(epoch),
            is_lease_valid: AtomicBool::new(valid),
            lease_expires_at_ms: AtomicU64::new(expires_at_ms),
            lease_lost: AtomicBool::new(!valid),
        }
    }

    /// Return the `cnode` host session lease epoch.
    pub fn epoch(&self) -> u64 {
        self.host_lease_epoch.load(Ordering::Acquire)
    }

    /// Return the highest cluster-wide fencing epoch minted/observed by this node.
    pub fn fencing_epoch(&self) -> u64 {
        self.fencing_epoch.load(Ordering::Acquire)
    }

    /// Monotonically advance `fencing_epoch` via `fetch_max`.
    /// Does NOT touch `host_lease_epoch` and NEVER reverts `lease_lost`.
    pub fn advance_epoch(&self, new_epoch: u64) -> u64 {
        let prev = self.fencing_epoch.fetch_max(new_epoch, Ordering::AcqRel);
        prev.max(new_epoch)
    }

    /// Return `true` if this lease has permanently lost validity.
    pub fn was_lost(&self) -> bool {
        self.lease_lost.load(Ordering::Acquire)
    }

    pub fn is_valid(&self) -> bool {
        if self.lease_lost.load(Ordering::Acquire) {
            return false;
        }
        if !self.is_lease_valid.load(Ordering::Acquire) {
            return false;
        }
        let exp = self.lease_expires_at_ms.load(Ordering::Acquire);
        now_ms() < exp
    }

    /// Permanently invalidate this lease status. Never reverts.
    pub fn invalidate(&self) {
        self.lease_lost.store(true, Ordering::Release);
        self.is_lease_valid.store(false, Ordering::Release);
    }
}

/// Dedicated background thread renewing `morzedb/<tenant_id>/lease/dbnode/<node_id>` every `ttl_ms / 3`.
///
/// Once renewal fails or the lease expires, `status.was_lost()` latches `true`
/// permanently and the renewal thread exits.
pub struct HostLeaseManager {
    node_id: u64,
    store: Arc<dyn ClusterMetaStore>,
    status: Arc<LeaseStatus>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl HostLeaseManager {
    /// Acquire the initial lease synchronously and start the renewal thread.
    pub fn start(
        node_id: u64,
        addr: String,
        ttl_ms: u64,
        store: Arc<dyn ClusterMetaStore>,
    ) -> Result<Self, String> {
        let ttl_ms = ttl_ms.max(100);
        let t0 = now_ms();
        let epoch = store.acquire_or_renew_lease(node_id, &addr, ttl_ms, t0)?;
        let expires_at_ms = t0.saturating_add(ttl_ms);
        let status = Arc::new(LeaseStatus::new(epoch, expires_at_ms, true));
        let stop = Arc::new(AtomicBool::new(false));

        let renew_every = Duration::from_millis((ttl_ms / 3).max(10));
        let margin_ms = (ttl_ms / 10).max(5);

        let bg_store = Arc::clone(&store);
        let bg_status = Arc::clone(&status);
        let bg_stop = Arc::clone(&stop);

        let handle = thread::Builder::new()
            .name(format!("dbnode-lease-{node_id}"))
            .spawn(move || {
                let initial_epoch = epoch;
                while !bg_stop.load(Ordering::Acquire) {
                    let sleep_step = Duration::from_millis(10).min(renew_every);
                    let mut slept = Duration::ZERO;
                    while slept < renew_every {
                        if bg_stop.load(Ordering::Acquire) || bg_status.was_lost() {
                            return;
                        }
                        thread::sleep(sleep_step);
                        slept += sleep_step;
                    }
                    if bg_stop.load(Ordering::Acquire) || bg_status.was_lost() {
                        return;
                    }
                    let t = now_ms();
                    let prev_exp = bg_status.lease_expires_at_ms.load(Ordering::Acquire);
                    if t >= prev_exp || t.saturating_add(margin_ms) >= prev_exp {
                        // Lease expired or entered safety margin before renewal completed:
                        // latch permanent loss and exit so a fresh manager must re-claim.
                        bg_status.invalidate();
                        return;
                    }
                    match bg_store.acquire_or_renew_lease(node_id, &addr, ttl_ms, t) {
                        Ok(new_epoch) => {
                            let new_exp = t.saturating_add(ttl_ms);
                            if new_epoch != initial_epoch || bg_status.was_lost() || now_ms() >= new_exp {
                                // Epoch jump means another owner took over, lease was lost,
                                // or the renewal RPC stalled past expiry.
                                bg_status.invalidate();
                                return;
                            }
                            bg_status
                                .lease_expires_at_ms
                                .store(new_exp, Ordering::Release);
                        }
                        Err(_) => {
                            bg_status.invalidate();
                            return;
                        }
                    }
                }
            })
            .map_err(|e| format!("failed to spawn lease thread: {e}"))?;

        Ok(Self {
            node_id,
            store,
            status,
            stop,
            handle: Some(handle),
        })
    }

    pub fn status(&self) -> &Arc<LeaseStatus> {
        &self.status
    }

    /// Stop renewal, permanently invalidate status, release lease, and join thread.
    pub fn shutdown(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.status.invalidate();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let epoch = self.status.epoch();
        let _ = self.store.release_lease(self.node_id, epoch);
    }
}

impl Drop for HostLeaseManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use morze_cnode_proto::{
        DeviceClass, DeviceRecord, DriveCaps, FailureDomain, FlushPolicy, NodeRecord, Pool,
        PoolPolicy,
    };

    fn make_device(
        device_id: u64,
        udp_port: u16,
        class: DeviceClass,
        state: DeviceState,
    ) -> (u64, DeviceRecord) {
        (
            device_id,
            DeviceRecord {
                device_id,
                udp_port,
                caps: DriveCaps {
                    device_class: class,
                    alloc_unit_bytes: 1_048_576,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1_073_741_824,
                used_bytes: 0,
                state,
                rdma: None,
            },
        )
    }

    fn make_node(
        node_id: u64,
        addr: &str,
        state: NodeState,
        lease_until_ms: u64,
        devices: impl IntoIterator<Item = (u64, DeviceRecord)>,
    ) -> (u64, NodeRecord) {
        (
            node_id,
            NodeRecord {
                node_id,
                addr: addr.to_string(),
                failure_domain: FailureDomain::default(),
                state,
                lease_until_ms,
                devices: devices.into_iter().collect(),
            },
        )
    }

    fn make_map(
        required_class: Option<DeviceClass>,
        nodes: impl IntoIterator<Item = (u64, NodeRecord)>,
    ) -> ClusterMap {
        let mut pools = BTreeMap::new();
        pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "data".to_string(),
                policy: PoolPolicy {
                    device_class: required_class,
                    failure_domain_level: "host".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: ProtectionSpec::Replicate { n: 1, w: 1 },
                    allowed_protections: vec![ProtectionSpec::Replicate { n: 1, w: 1 }],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
                pg_count: 1,
            },
        );
        ClusterMap {
            cluster_uuid: 1,
            map_epoch: 1,
            nodes: nodes.into_iter().collect(),
            pools,
            acting_overrides: BTreeMap::new(),
        }
    }

    #[test]
    fn collect_pool_snode_addrs_includes_up_draining_and_degraded() {
        let map = make_map(
            Some(DeviceClass::Nvme),
            [
                make_node(
                    1,
                    "10.0.0.1",
                    NodeState::Up,
                    1000,
                    [
                        make_device(11, 9001, DeviceClass::Nvme, DeviceState::In),
                        make_device(12, 9002, DeviceClass::Nvme, DeviceState::Degraded),
                        make_device(13, 9003, DeviceClass::Nvme, DeviceState::Out),
                        make_device(14, 9004, DeviceClass::CmrHdd, DeviceState::In),
                    ],
                ),
                make_node(
                    2,
                    "10.0.0.2",
                    NodeState::Draining,
                    1000,
                    [make_device(21, 9021, DeviceClass::Nvme, DeviceState::In)],
                ),
            ],
        );

        let addrs = collect_pool_snode_addrs(&map, 1).expect("collect should succeed");
        let expected: BTreeSet<SocketAddr> = [
            "10.0.0.1:9001".parse().unwrap(),
            "10.0.0.1:9002".parse().unwrap(),
            "10.0.0.2:9021".parse().unwrap(),
        ]
        .into_iter()
        .collect();
        assert_eq!(addrs, expected);
    }

    #[test]
    fn collect_pool_snode_addrs_fails_closed_for_down_node_with_matching_device() {
        let map = make_map(
            Some(DeviceClass::Nvme),
            [
                make_node(
                    1,
                    "10.0.0.1",
                    NodeState::Up,
                    1000,
                    [make_device(11, 9001, DeviceClass::Nvme, DeviceState::In)],
                ),
                make_node(
                    2,
                    "10.0.0.2",
                    NodeState::Down,
                    0,
                    [make_device(21, 9021, DeviceClass::Nvme, DeviceState::In)],
                ),
            ],
        );

        let err = collect_pool_snode_addrs(&map, 1).unwrap_err();
        assert!(err.contains("Down"), "unexpected error: {err}");
        assert!(err.contains("snode 2"), "unexpected error: {err}");
    }

    #[test]
    fn collect_pool_snode_addrs_skips_down_node_with_only_out_or_other_class_devices() {
        let map = make_map(
            Some(DeviceClass::Nvme),
            [
                make_node(
                    1,
                    "10.0.0.1",
                    NodeState::Up,
                    1000,
                    [make_device(11, 9001, DeviceClass::Nvme, DeviceState::In)],
                ),
                make_node(
                    2,
                    "10.0.0.2",
                    NodeState::Down,
                    0,
                    [
                        make_device(21, 9021, DeviceClass::Nvme, DeviceState::Out),
                        make_device(22, 9022, DeviceClass::CmrHdd, DeviceState::In),
                    ],
                ),
            ],
        );

        let addrs = collect_pool_snode_addrs(&map, 1).expect("should skip irrelevant down node");
        assert_eq!(
            addrs,
            ["10.0.0.1:9001".parse().unwrap()].into_iter().collect()
        );
    }

    #[test]
    fn collect_pool_snode_addrs_fails_closed_for_down_degraded_device() {
        let map = make_map(
            None,
            [make_node(
                1,
                "10.0.0.1",
                NodeState::Down,
                0,
                [make_device(11, 9001, DeviceClass::Nvme, DeviceState::Degraded)],
            )],
        );

        let err = collect_pool_snode_addrs(&map, 1).unwrap_err();
        assert!(err.contains("Down"), "unexpected error: {err}");
    }
}
