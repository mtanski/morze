//! Cluster metadata store and isolated host-lease renewal thread.
//!
//! Only two key families are stored in `cnode` Raft:
//! - `metadb/root_meta_shard` -- root pointer to `Shard 0`
//! - `lease/mdnode/<node_id>` -- host session lease

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morze_cnode_client::CnodeClient;
use morze_cnode_proto::kv::{KvCompare, KvOp};
use morze_cnode_proto::map::{CnodeCommand, PoolId, ProtectionSpec};
use morze_cnode_proto::wire::{Anchor, AnchorPeer};
use morze_snode_client::SnodeClient;

/// `cnode` Raft KV key holding the root pointer to `Shard 0`.
pub const ROOT_META_KEY: &str = "metadb/root_meta_shard";

/// `cnode` Raft lease key for a given `mdnode` host.
pub fn lease_key(node_id: u64) -> String {
    format!("lease/mdnode/{node_id}")
}

/// Companion KV key storing the owner address for `lease/mdnode/<node_id>`.
fn lease_addr_key(node_id: u64) -> String {
    format!("lease/mdnode/{node_id}/addr")
}

/// Current wall-clock timestamp in milliseconds since UNIX_EPOCH.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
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

    /// Fetch the root metadata pointer bytes stored at `metadb/root_meta_shard`.
    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String>;

    /// Atomically compare-and-swap `metadb/root_meta_shard`.
    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String>;

    /// Persist an immutable chunk (backed by `snode` in cluster mode).
    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String>;

    /// Load an immutable chunk by ID.
    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String>;

    /// Delete an immutable chunk by ID.
    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String>;
}

#[derive(Debug, Clone)]
struct MemLease {
    owner_addr: String,
    epoch: u64,
    expires_at_ms: u64,
}

#[derive(Default)]
struct InMemoryState {
    leases: BTreeMap<u64, MemLease>,
    root_meta: Option<Vec<u8>>,
    chunks: BTreeMap<u128, Vec<u8>>,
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

    /// Force an existing lease to appear expired immediately.
    pub fn expire_lease_now(&self, node_id: u64) {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        if let Some(rec) = st.leases.get_mut(&node_id) {
            rec.expires_at_ms = 0;
        }
    }

    /// Return the number of live chunks stored in memory.
    pub fn chunk_count(&self) -> usize {
        self.inner.lock().expect("in-memory store poisoned").chunks.len()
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
        st.chunks.insert(chunk_id, bytes);
        Ok(())
    }

    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        let st = self.inner.lock().expect("in-memory store poisoned");
        Ok(st.chunks.get(&chunk_id).cloned())
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        let mut st = self.inner.lock().expect("in-memory store poisoned");
        st.chunks.remove(&chunk_id);
        Ok(())
    }
}

struct RealClients {
    cnode: CnodeClient,
    snode: Option<SnodeClient>,
    anchor: Anchor,
    pool_id: PoolId,
}

/// Real cluster [`ClusterMetaStore`] backed by `morze-cnode-client` and `morze-snode-client`.
///
/// Only invoked by the isolated host-lease thread, control-plane operations,
/// and background workers -- never on lane hot paths.
pub struct RealClusterStore {
    clients: Mutex<RealClients>,
}

impl RealClusterStore {
    /// Connect to a `cnode` cluster for leases and root pointer, using `pool_id` on `snode` for chunks.
    pub fn connect(peers: Vec<SocketAddr>, pool_id: PoolId) -> Result<Self, String> {
        let anchor_peers = peers
            .iter()
            .enumerate()
            .map(|(idx, addr)| AnchorPeer {
                id: (idx as u64) + 1,
                addr: addr.to_string(),
            })
            .collect();
        let anchor = Anchor {
            cluster_uuid: 1,
            peers: anchor_peers,
            auth_token: None,
        };
        let cnode = CnodeClient::from_peers(peers).map_err(|e| e.to_string())?;
        Ok(Self {
            clients: Mutex::new(RealClients {
                cnode,
                snode: None,
                anchor,
                pool_id,
            }),
        })
    }

    fn ensure_snode(clients: &mut RealClients) -> Result<&mut SnodeClient, String> {
        if clients.snode.is_none() {
            let client = SnodeClient::from_anchor(&clients.anchor).map_err(|e| e.to_string())?;
            clients.snode = Some(client);
        }
        Ok(clients.snode.as_mut().expect("snode initialized"))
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
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        let lkey = lease_key(node_id);
        let lease_until_ms = now_ms.saturating_add(ttl_ms);
        guard
            .cnode
            .propose(&CnodeCommand::AcquireLease {
                key: lkey.clone(),
                owner: node_id,
                lease_until_ms,
                now_ms,
            })
            .map_err(|e| e.to_string())?;
        let rec = guard
            .cnode
            .lease_get(&lkey)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "lease missing after acquire".to_string())?;
        guard
            .cnode
            .propose(&CnodeCommand::KvTxn {
                compares: vec![KvCompare::LeaseEpochEq {
                    lease_key: lkey.clone(),
                    epoch: rec.lease_epoch,
                }],
                ops: vec![KvOp::Put {
                    key: lease_addr_key(node_id),
                    value: addr.as_bytes().to_vec(),
                    lease_key: Some(lkey),
                }],
            })
            .map_err(|e| format!("failed to persist lease addr for node {node_id}: {e}"))?;
        Ok(rec.lease_epoch)
    }

    fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        guard
            .cnode
            .release_lease(lease_key(node_id), node_id, epoch)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        let Some(rec) = guard
            .cnode
            .lease_get(&lease_key(node_id))
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        if rec.owner.is_none() || rec.lease_until_ms <= now_ms {
            return Ok(None);
        }
        let addr = match guard
            .cnode
            .kv_get(&lease_addr_key(node_id))
            .map_err(|e| e.to_string())?
        {
            Some(e) => String::from_utf8(e.value)
                .map_err(|err| format!("invalid UTF-8 lease addr for node {node_id}: {err}"))?,
            None => String::new(),
        };
        Ok(Some((addr, rec.lease_epoch, rec.lease_until_ms)))
    }

    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        Ok(guard
            .cnode
            .kv_get(ROOT_META_KEY)
            .map_err(|e| e.to_string())?
            .map(|e| e.value))
    }

    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String> {
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        let current = guard
            .cnode
            .kv_get(ROOT_META_KEY)
            .map_err(|e| e.to_string())?;
        let compares = match (expected, &current) {
            (None, None) => vec![KvCompare::NotExists(ROOT_META_KEY.to_string())],
            (Some(exp), Some(cur)) if cur.value.as_slice() == exp => {
                vec![KvCompare::VersionEq {
                    key: ROOT_META_KEY.to_string(),
                    version: cur.version,
                }]
            }
            _ => return Ok(false),
        };
        guard
            .cnode
            .propose(&CnodeCommand::KvTxn {
                compares,
                ops: vec![KvOp::Put {
                    key: ROOT_META_KEY.to_string(),
                    value: new_val.to_vec(),
                    lease_key: None,
                }],
            })
            .map_err(|e| format!("cas_root_meta_pointer propose failed: {e}"))?;
        Ok(true)
    }

    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        let pool_id = guard.pool_id;
        let snode = Self::ensure_snode(&mut guard)?;
        let spec = snode
            .map()
            .pools
            .get(&pool_id)
            .map(|p| p.policy.default_protection.clone())
            .unwrap_or(ProtectionSpec::Replicate { n: 1, w: 1 });
        snode
            .put_protected(pool_id, chunk_id, &bytes, &spec)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        let pool_id = guard.pool_id;
        let snode = Self::ensure_snode(&mut guard)?;
        let spec = snode
            .map()
            .pools
            .get(&pool_id)
            .map(|p| p.policy.default_protection.clone())
            .unwrap_or(ProtectionSpec::Replicate { n: 1, w: 1 });
        match snode.get_protected(pool_id, chunk_id, &spec) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("not found") || msg.contains("ENOENT") {
                    Ok(None)
                } else {
                    Err(msg)
                }
            }
        }
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        let mut guard = self.clients.lock().expect("real cluster store poisoned");
        let pool_id = guard.pool_id;
        let snode = Self::ensure_snode(&mut guard)?;
        let spec = snode
            .map()
            .pools
            .get(&pool_id)
            .map(|p| p.policy.default_protection.clone())
            .unwrap_or(ProtectionSpec::Replicate { n: 1, w: 1 });
        snode
            .delete_protected(pool_id, chunk_id, &spec)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

/// Shared read-only lease state published by [`HostLeaseManager`] to lanes.
///
/// Lanes read these atomics ONLY at commit/fencing boundaries, never inside
/// inner scan/cursor loops.
pub struct LeaseStatus {
    pub host_lease_epoch: AtomicU64,
    pub is_lease_valid: AtomicBool,
    pub lease_expires_at_ms: AtomicU64,
}

impl LeaseStatus {
    pub fn new(epoch: u64, expires_at_ms: u64, valid: bool) -> Self {
        Self {
            host_lease_epoch: AtomicU64::new(epoch),
            is_lease_valid: AtomicBool::new(valid),
            lease_expires_at_ms: AtomicU64::new(expires_at_ms),
        }
    }

    pub fn epoch(&self) -> u64 {
        self.host_lease_epoch.load(Ordering::Acquire)
    }

    pub fn is_valid(&self) -> bool {
        if !self.is_lease_valid.load(Ordering::Acquire) {
            return false;
        }
        let exp = self.lease_expires_at_ms.load(Ordering::Acquire);
        now_ms() < exp
    }

    /// Force lease invalidation (used by shutdown and fault tests).
    pub fn invalidate(&self) {
        self.is_lease_valid.store(false, Ordering::Release);
    }
}

/// Dedicated background thread renewing `lease/mdnode/<node_id>` every `ttl_ms / 3`.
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
        let ttl_ms = ttl_ms.max(30);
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
            .name(format!("mdnode-lease-{node_id}"))
            .spawn(move || {
                while !bg_stop.load(Ordering::Acquire) {
                    let sleep_step = Duration::from_millis(10).min(renew_every);
                    let mut slept = Duration::ZERO;
                    while slept < renew_every {
                        if bg_stop.load(Ordering::Acquire) {
                            return;
                        }
                        thread::sleep(sleep_step);
                        slept += sleep_step;
                    }
                    if bg_stop.load(Ordering::Acquire) {
                        return;
                    }
                    let t = now_ms();
                    let prev_exp = bg_status.lease_expires_at_ms.load(Ordering::Acquire);
                    if t.saturating_add(margin_ms) >= prev_exp {
                        bg_status.is_lease_valid.store(false, Ordering::Release);
                    }
                    match bg_store.acquire_or_renew_lease(node_id, &addr, ttl_ms, t) {
                        Ok(new_epoch) => {
                            let new_exp = t.saturating_add(ttl_ms);
                            bg_status
                                .host_lease_epoch
                                .store(new_epoch, Ordering::Release);
                            bg_status
                                .lease_expires_at_ms
                                .store(new_exp, Ordering::Release);
                            bg_status.is_lease_valid.store(true, Ordering::Release);
                        }
                        Err(_) => {
                            bg_status.is_lease_valid.store(false, Ordering::Release);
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

    /// Stop renewal, invalidate status, release lease, and join thread.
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
