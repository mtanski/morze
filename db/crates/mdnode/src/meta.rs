//! `Shard 0` (`metadb_meta`) system catalog and log manifest pointer store.
//!
//! All per-shard routing, manifest pointers, shared SST refcounts, and DDL
//! history live here -- never in `cnode` Raft.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use morzedb_proto::{ShardRouteInfo, TableGroupInfo};
use serde::{Deserialize, Serialize};

use crate::cluster::{now_ms, ClusterMetaStore};

/// High tag bits reserved for `Shard 0` snapshots in `ClusterMetaStore`.
const SHARD_ZERO_SNAPSHOT_TAG: u128 = 0xFFFF_0000_0000_0000_0000_0000_0000_0000;
/// Process-local monotonic salt generator so multiple nodes/instances do not collide.
static SNAPSHOT_SALT_COUNTER: AtomicU64 = AtomicU64::new(1);
/// Monotonic per-attempt counter so concurrent snapshot writes never collide on chunk ID.
static SNAPSHOT_ATTEMPT_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_snapshot_salt() -> u64 {
    let seq = SNAPSHOT_SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let mixed = pid.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ seq.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed & 0x0000_FFFF_FFFF_FFFF
}

fn next_snapshot_chunk_id(salt: u64, next_gen: u64) -> u128 {
    let attempt = SNAPSHOT_ATTEMPT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mixed_hi = (salt.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ attempt.wrapping_mul(0xbf58_476d_1ce4_e5b9))
        & 0x0000_FFFF_FFFF_FFFF;
    SHARD_ZERO_SNAPSHOT_TAG | ((mixed_hi as u128) << 64) | (next_gen as u128)
}

/// Record stored in `sys_table_groups`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableGroupRecord {
    pub group_id: u64,
    pub group_name: String,
    pub shard_strategy: String,
    pub ddl_sql: String,
    pub schema_version: u64,
    pub created_at_ms: u64,
}

/// Record stored in `sys_shards`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRecord {
    pub shard_id: u64,
    pub group_id: u64,
    pub low_key: Vec<u8>,
    pub high_key: Vec<u8>,
    pub owner_node_id: u64,
    pub owner_addr: String,
    #[serde(default)]
    pub owner_lane: u16,
    pub host_lease_epoch: u64,
    pub log_manifest_chunk_id: u128,
    pub manifest_chunk_id: u128,
    pub manifest_gen: u64,
    pub route_epoch: u64,
    pub size_bytes: u64,
    pub state: String,
}

impl ShardRecord {
    pub fn to_route_info(&self) -> ShardRouteInfo {
        ShardRouteInfo {
            shard_id: self.shard_id,
            group_id: self.group_id,
            low_key: self.low_key.clone(),
            high_key: self.high_key.clone(),
            owner_node_id: self.owner_node_id,
            owner_addr: self.owner_addr.clone(),
            host_lease_epoch: self.host_lease_epoch,
            route_epoch: self.route_epoch,
            size_bytes: self.size_bytes,
            state: self.state.clone(),
            owner_lane: self.owner_lane,
        }
    }
}

/// Record stored in `sys_shared_sst_refs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedSstRefRecord {
    pub chunk_id: u128,
    pub ref_count: u64,
    pub created_at_ms: u64,
}

/// Record stored in `sys_ddl_history`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DdlHistoryRecord {
    pub seq: u64,
    pub group_id: u64,
    pub schema_version: u64,
    pub ddl_sql: String,
    pub applied_at_ms: u64,
}

/// Pointer to a user shard's `LogManifest` stored inside `Shard 0`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogManifestPointer {
    pub shard_id: u64,
    pub chunk_id: u128,
    pub generation: u64,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ShardZeroState {
    next_group_id: u64,
    next_shard_id: u64,
    next_ddl_seq: u64,
    latest_route_epoch: u64,
    snapshot_gen: u64,
    sys_table_groups: BTreeMap<u64, TableGroupRecord>,
    group_name_to_id: BTreeMap<String, u64>,
    sys_shards: BTreeMap<u64, ShardRecord>,
    sys_shared_sst_refs: BTreeMap<u128, SharedSstRefRecord>,
    sys_ddl_history: Vec<DdlHistoryRecord>,
    log_manifests: BTreeMap<u64, LogManifestPointer>,
    #[serde(skip)]
    last_persisted_ptr: Option<Vec<u8>>,
}

/// Shared handle to `Shard 0` (`metadb_meta`) state.
///
/// Accessed on control-plane operations (DDL, split, route sync, manifest
/// flush, startup/shutdown) -- never inside inner lane cursor loops.
#[derive(Clone)]
pub struct ShardZero {
    inner: Arc<RwLock<ShardZeroState>>,
    route_gen: Arc<AtomicU64>,
    snapshot_salt: u64,
}

impl Default for ShardZero {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardZero {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(ShardZeroState {
                next_group_id: 1,
                next_shard_id: 1,
                next_ddl_seq: 1,
                latest_route_epoch: 1,
                snapshot_gen: 0,
                ..ShardZeroState::default()
            })),
            route_gen: Arc::new(AtomicU64::new(1)),
            snapshot_salt: next_snapshot_salt(),
        }
    }

    /// Set a deterministic node-specific salt for snapshot chunk IDs.
    pub fn with_node_id(mut self, node_id: u64) -> Self {
        let mixed = node_id
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ (self.snapshot_salt.wrapping_mul(0xbf58_476d_1ce4_e5b9));
        self.snapshot_salt = mixed & 0x0000_FFFF_FFFF_FFFF;
        self
    }

    /// Load `Shard 0` from the cluster root pointer if present, otherwise initialize empty.
    pub fn load_or_new(store: &dyn ClusterMetaStore) -> Result<Self, String> {
        let Some(ptr_bytes) = store.get_root_meta_pointer()? else {
            return Ok(Self::new());
        };
        if ptr_bytes.len() < 16 {
            return Err(format!(
                "invalid shard 0 root pointer length: {} bytes (expected >= 16)",
                ptr_bytes.len()
            ));
        }
        let chunk_id = u128::from_le_bytes(ptr_bytes[..16].try_into().unwrap());
        let Some(data) = store.get_chunk(chunk_id)? else {
            return Err(format!("missing shard 0 snapshot chunk {chunk_id}"));
        };
        let mut state: ShardZeroState =
            serde_json::from_slice(&data).map_err(|e| format!("decode shard 0 snapshot: {e}"))?;
        state.last_persisted_ptr = Some(ptr_bytes);
        Ok(Self {
            inner: Arc::new(RwLock::new(state)),
            route_gen: Arc::new(AtomicU64::new(1)),
            snapshot_salt: next_snapshot_salt(),
        })
    }

    /// Persist a snapshot of `Shard 0` into `ClusterMetaStore` and update `metadb/root_meta_shard`.
    pub fn save_snapshot(&self, store: &dyn ClusterMetaStore) -> Result<u128, String> {
        let (expected, bytes, next_gen, chunk_id) = {
            let st = self.inner.read().expect("shard 0 lock poisoned");
            let expected = st.last_persisted_ptr.clone();
            let next_gen = st.snapshot_gen.saturating_add(1);
            let mut copy = st.clone();
            copy.snapshot_gen = next_gen;
            let chunk_id = next_snapshot_chunk_id(self.snapshot_salt, next_gen);
            let bytes =
                serde_json::to_vec(&copy).map_err(|e| format!("encode shard 0 snapshot: {e}"))?;
            (expected, bytes, next_gen, chunk_id)
        };
        store.put_chunk(chunk_id, bytes)?;
        let ptr = chunk_id.to_le_bytes();
        let won = match store.cas_root_meta_pointer(expected.as_deref(), &ptr) {
            Ok(won) => won,
            Err(e) => {
                let _ = store.delete_chunk(chunk_id);
                return Err(e);
            }
        };
        if !won {
            let _ = store.delete_chunk(chunk_id);
            return Err("shard 0 snapshot CAS failed: lost root pointer race".to_string());
        }
        {
            let mut st = self.inner.write().expect("shard 0 lock poisoned");
            st.snapshot_gen = st.snapshot_gen.max(next_gen);
            st.last_persisted_ptr = Some(ptr.to_vec());
        }
        Ok(chunk_id)
    }

    /// Refresh `Shard 0` from `ClusterMetaStore` if a newer snapshot has been committed.
    ///
    /// Returns `Ok(true)` when the local in-memory state was replaced with a newer
    /// remote snapshot, `Ok(false)` when no root pointer exists or the remote snapshot
    /// is not newer than the local copy.
    pub fn reload_from_store(&self, store: &dyn ClusterMetaStore) -> Result<bool, String> {
        let Some(ptr_bytes) = store.get_root_meta_pointer()? else {
            return Ok(false);
        };
        if ptr_bytes.len() < 16 {
            return Err(format!(
                "invalid shard 0 root pointer length: {} bytes (expected >= 16)",
                ptr_bytes.len()
            ));
        }
        let chunk_id = u128::from_le_bytes(ptr_bytes[..16].try_into().unwrap());
        let Some(data) = store.get_chunk(chunk_id)? else {
            return Err(format!("missing shard 0 snapshot chunk {chunk_id}"));
        };
        let mut remote: ShardZeroState =
            serde_json::from_slice(&data).map_err(|e| format!("decode shard 0 snapshot: {e}"))?;
        let mut local = self.inner.write().expect("shard 0 lock poisoned");
        if remote.snapshot_gen > local.snapshot_gen
            || (remote.snapshot_gen == local.snapshot_gen
                && remote.latest_route_epoch > local.latest_route_epoch)
        {
            remote.last_persisted_ptr = Some(ptr_bytes);
            *local = remote;
            drop(local);
            self.route_gen.fetch_add(1, Ordering::Release);
            return Ok(true);
        }
        Ok(false)
    }

    /// Return `(routes, latest_route_epoch, has_more)` ordered by `(route_epoch, shard_id)` ascending.
    pub fn sync_routes(&self, since_route_epoch: u64, limit: u32) -> (Vec<ShardRouteInfo>, u64, bool) {
        let st = self.inner.read().expect("shard 0 lock poisoned");
        let cap = if limit == 0 {
            morzedb_proto::MAX_ROUTES_PER_PAGE
        } else {
            (limit as usize).min(morzedb_proto::MAX_ROUTES_PER_PAGE)
        };
        let mut matching: Vec<&ShardRecord> = st
            .sys_shards
            .values()
            .filter(|rec| rec.route_epoch > since_route_epoch)
            .collect();
        matching.sort_by_key(|rec| (rec.route_epoch, rec.shard_id));
        let has_more = matching.len() > cap;
        let routes = matching
            .into_iter()
            .take(cap)
            .map(ShardRecord::to_route_info)
            .collect();
        (routes, st.latest_route_epoch, has_more)
    }

    /// Register or update a table group and record its DDL history entry.
    pub fn register_table_group(
        &self,
        group_name: &str,
        shard_strategy: &str,
        ddl_sql: &str,
    ) -> TableGroupRecord {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let norm = group_name.to_ascii_lowercase();
        let ts = now_ms();
        let rec = if let Some(&gid) = st.group_name_to_id.get(&norm) {
            let existing = st.sys_table_groups.get_mut(&gid).expect("group exists");
            existing.schema_version = existing.schema_version.saturating_add(1);
            existing.ddl_sql = ddl_sql.to_string();
            existing.clone()
        } else {
            let gid = st.next_group_id;
            st.next_group_id = st.next_group_id.saturating_add(1);
            let rec = TableGroupRecord {
                group_id: gid,
                group_name: norm.clone(),
                shard_strategy: shard_strategy.to_string(),
                ddl_sql: ddl_sql.to_string(),
                schema_version: 1,
                created_at_ms: ts,
            };
            st.group_name_to_id.insert(norm, gid);
            st.sys_table_groups.insert(gid, rec.clone());
            rec
        };
        let seq = st.next_ddl_seq;
        st.next_ddl_seq = st.next_ddl_seq.saturating_add(1);
        st.sys_ddl_history.push(DdlHistoryRecord {
            seq,
            group_id: rec.group_id,
            schema_version: rec.schema_version,
            ddl_sql: ddl_sql.to_string(),
            applied_at_ms: ts,
        });
        rec
    }

    /// Ensure a shard record exists (inserting with default range if absent).
    pub fn ensure_shard(
        &self,
        shard_id: u64,
        group_id: u64,
        owner_node_id: u64,
        owner_addr: &str,
        host_lease_epoch: u64,
    ) -> ShardRecord {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        if let Some(rec) = st.sys_shards.get(&shard_id) {
            return rec.clone();
        }
        st.latest_route_epoch = st.latest_route_epoch.saturating_add(1);
        let epoch = st.latest_route_epoch;
        if st.next_shard_id <= shard_id {
            st.next_shard_id = shard_id.saturating_add(1);
        }
        let rec = ShardRecord {
            shard_id,
            group_id,
            low_key: Vec::new(),
            high_key: Vec::new(),
            owner_node_id,
            owner_addr: owner_addr.to_string(),
            owner_lane: 0,
            host_lease_epoch,
            log_manifest_chunk_id: 0,
            manifest_chunk_id: 0,
            manifest_gen: 0,
            route_epoch: epoch,
            size_bytes: 0,
            state: "active".to_string(),
        };
        st.sys_shards.insert(shard_id, rec.clone());
        drop(st);
        self.route_gen.fetch_add(1, Ordering::Release);
        rec
    }

    /// Fetch a single shard record by ID.
    pub fn get_shard(&self, shard_id: u64) -> Option<ShardRecord> {
        let st = self.inner.read().expect("shard 0 lock poisoned");
        st.sys_shards.get(&shard_id).cloned()
    }

    /// List all shard IDs known to `Shard 0`.
    pub fn all_shard_ids(&self) -> Vec<u64> {
        let st = self.inner.read().expect("shard 0 lock poisoned");
        st.sys_shards.keys().copied().collect()
    }

    /// Allocate a fresh monotonic shard ID.
    pub fn alloc_shard_id(&self) -> u64 {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let id = st.next_shard_id;
        st.next_shard_id = st.next_shard_id.saturating_add(1);
        id
    }

    /// Current lock-free route-change generation counter.
    #[inline]
    pub fn route_gen(&self) -> u64 {
        self.route_gen.load(Ordering::Acquire)
    }

    /// Current global route epoch.
    pub fn latest_route_epoch(&self) -> u64 {
        self.inner.read().expect("shard 0 lock poisoned").latest_route_epoch
    }

    /// Update a shard's approximate size and manifest pointer.
    pub fn update_shard_manifest(
        &self,
        shard_id: u64,
        manifest_chunk_id: u128,
        size_bytes: u64,
    ) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            rec.manifest_chunk_id = manifest_chunk_id;
            rec.manifest_gen = rec.manifest_gen.saturating_add(1);
            rec.size_bytes = size_bytes;
        }
    }

    /// Owner- and lease-epoch-guarded manifest pointer update.
    ///
    /// Returns `Ok(true)` if the shard exists and both `owner_node_id` and
    /// `host_lease_epoch` match, updating the manifest pointer and bumping
    /// `manifest_gen`. Returns `Ok(false)` if the shard is absent or fenced out
    /// by a different owner or lease epoch.
    pub fn update_shard_manifest_fenced(
        &self,
        shard_id: u64,
        expected_owner_node_id: u64,
        expected_lease_epoch: u64,
        manifest_chunk_id: u128,
        size_bytes: u64,
    ) -> Result<bool, String> {
        if expected_lease_epoch == 0 {
            return Err(
                "update_shard_manifest_fenced rejected: expected_lease_epoch must be > 0"
                    .to_string(),
            );
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let Some(rec) = st.sys_shards.get_mut(&shard_id) else {
            return Ok(false);
        };
        if rec.owner_node_id != expected_owner_node_id
            || rec.host_lease_epoch != expected_lease_epoch
        {
            return Ok(false);
        }
        rec.manifest_chunk_id = manifest_chunk_id;
        rec.manifest_gen = rec.manifest_gen.saturating_add(1);
        rec.size_bytes = size_bytes;
        Ok(true)
    }

    /// Update a shard's owning lane index.
    pub fn set_owner_lane(&self, shard_id: u64, owner_lane: u16) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let next_route = st.latest_route_epoch.saturating_add(1);
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            if rec.owner_lane != owner_lane {
                rec.owner_lane = owner_lane;
                rec.route_epoch = next_route;
                st.latest_route_epoch = next_route;
                drop(st);
                self.route_gen.fetch_add(1, Ordering::Release);
            }
        }
    }

    /// CAS-guarded shard claim for failover and zombie writer fencing.
    pub fn claim_shard(
        &self,
        shard_id: u64,
        expected_epoch: u64,
        new_owner_id: u64,
        new_owner_addr: &str,
        new_epoch: u64,
    ) -> Result<ShardRecord, String> {
        if new_epoch <= expected_epoch {
            return Err(format!(
                "claim rejected: new_epoch {new_epoch} must be > expected_epoch {expected_epoch}"
            ));
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let next_route = st.latest_route_epoch.saturating_add(1);
        let rec = st
            .sys_shards
            .get_mut(&shard_id)
            .ok_or_else(|| format!("shard {shard_id} not found"))?;
        if rec.host_lease_epoch != expected_epoch {
            return Err(format!(
                "claim CAS failed: expected host_lease_epoch {expected_epoch}, found {}",
                rec.host_lease_epoch
            ));
        }
        rec.owner_node_id = new_owner_id;
        rec.owner_addr = new_owner_addr.to_string();
        rec.host_lease_epoch = new_epoch;
        rec.route_epoch = next_route;
        let out = rec.clone();
        st.latest_route_epoch = next_route;
        drop(st);
        self.route_gen.fetch_add(1, Ordering::Release);
        Ok(out)
    }

    /// Claim all active shards owned by `dead_node_id` in `Shard 0`.
    ///
    /// Performs epoch-guarded reassignment, bumps `route_epoch` and `route_gen`,
    /// and returns the updated [`ShardRecord`]s.
    pub fn claim_orphaned_shards(
        &self,
        dead_node_id: u64,
        new_owner_node_id: u64,
        new_owner_addr: &str,
        new_owner_lane: u16,
        new_lease_epoch: u64,
    ) -> Result<Vec<ShardRecord>, String> {
        if new_lease_epoch == 0 {
            return Err("claim_orphaned_shards rejected: new_lease_epoch must be > 0".to_string());
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let mut claimed = Vec::new();
        let mut next_route = st.latest_route_epoch;

        for rec in st.sys_shards.values_mut() {
            if rec.state == "split" || rec.owner_node_id != dead_node_id {
                continue;
            }
            let fenced_epoch = if new_lease_epoch <= rec.host_lease_epoch {
                if dead_node_id == new_owner_node_id {
                    return Err(format!(
                        "claim_orphaned_shards rejected for shard {}: new_lease_epoch {} must be > {}",
                        rec.shard_id, new_lease_epoch, rec.host_lease_epoch
                    ));
                }
                rec.host_lease_epoch.saturating_add(1)
            } else {
                new_lease_epoch
            };
            next_route = next_route.saturating_add(1);
            rec.owner_node_id = new_owner_node_id;
            rec.owner_addr = new_owner_addr.to_string();
            rec.owner_lane = new_owner_lane;
            rec.host_lease_epoch = fenced_epoch;
            rec.route_epoch = next_route;
            claimed.push(rec.clone());
        }

        if !claimed.is_empty() {
            st.latest_route_epoch = next_route;
            drop(st);
            self.route_gen.fetch_add(1, Ordering::Release);
        }
        Ok(claimed)
    }

    /// Atomically transition a parent shard into two child shards and record shared SST refs.
    pub fn apply_split(
        &self,
        parent_shard_id: u64,
        split_key: &[u8],
        mut left_shard: ShardRecord,
        mut right_shard: ShardRecord,
        shared_ssts: &[u128],
    ) -> Result<u64, String> {
        if left_shard.shard_id == right_shard.shard_id {
            return Err(format!(
                "apply_split rejected: left and right shard IDs must differ (both {})",
                left_shard.shard_id
            ));
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let parent = st
            .sys_shards
            .get(&parent_shard_id)
            .ok_or_else(|| format!("parent shard {parent_shard_id} not found"))?
            .clone();
        if parent.state == "split" {
            return Err(format!("parent shard {parent_shard_id} already split"));
        }
        if split_key <= parent.low_key.as_slice() {
            return Err(format!(
                "apply_split rejected: split_key must be > parent.low_key for shard {parent_shard_id}"
            ));
        }
        if !parent.high_key.is_empty() && split_key >= parent.high_key.as_slice() {
            return Err(format!(
                "apply_split rejected: split_key must be < parent.high_key for shard {parent_shard_id}"
            ));
        }
        let next_epoch = st.latest_route_epoch.saturating_add(1);
        st.latest_route_epoch = next_epoch;

        left_shard.low_key = parent.low_key.clone();
        left_shard.high_key = split_key.to_vec();
        left_shard.route_epoch = next_epoch;
        left_shard.state = "active".to_string();

        right_shard.low_key = split_key.to_vec();
        right_shard.high_key = parent.high_key.clone();
        right_shard.route_epoch = next_epoch;
        right_shard.state = "active".to_string();

        if let Some(p) = st.sys_shards.get_mut(&parent_shard_id) {
            p.state = "split".to_string();
            p.route_epoch = next_epoch;
        }
        st.sys_shards.insert(left_shard.shard_id, left_shard);
        st.sys_shards.insert(right_shard.shard_id, right_shard);

        let ts = now_ms();
        for &cid in shared_ssts {
            let entry = st.sys_shared_sst_refs.entry(cid).or_insert(SharedSstRefRecord {
                chunk_id: cid,
                ref_count: 1,
                created_at_ms: ts,
            });
            entry.ref_count = entry.ref_count.saturating_add(1);
        }

        drop(st);
        self.route_gen.fetch_add(1, Ordering::Release);

        Ok(next_epoch)
    }

    /// Update a shared SST chunk reference count (`2 -> 1 -> 0`).
    /// Removes the record and returns `0` when the refcount reaches zero.
    pub fn update_shared_ref(&self, chunk_id: u128, delta: i64) -> u64 {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let ts = now_ms();
        let entry = st.sys_shared_sst_refs.entry(chunk_id).or_insert(SharedSstRefRecord {
            chunk_id,
            ref_count: 0,
            created_at_ms: ts,
        });
        let updated = if delta >= 0 {
            entry.ref_count.saturating_add(delta as u64)
        } else {
            entry.ref_count.saturating_sub(delta.unsigned_abs())
        };
        if updated == 0 {
            st.sys_shared_sst_refs.remove(&chunk_id);
        } else {
            entry.ref_count = updated;
        }
        updated
    }

    /// Return the current reference count of a shared SST chunk.
    pub fn shared_ref_count(&self, chunk_id: u128) -> u64 {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_shared_sst_refs
            .get(&chunk_id)
            .map(|r| r.ref_count)
            .unwrap_or(0)
    }

    /// Return all recorded DDL history entries.
    pub fn ddl_history(&self) -> Vec<DdlHistoryRecord> {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_ddl_history
            .clone()
    }

    /// Return all registered table groups.
    pub fn table_groups(&self) -> Vec<TableGroupRecord> {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_table_groups
            .values()
            .cloned()
            .collect()
    }

    /// Return all registered table groups formatted for wire `syncRoutes` responses.
    pub fn table_groups_info(&self) -> Vec<TableGroupInfo> {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_table_groups
            .values()
            .map(|g| TableGroupInfo {
                group_id: g.group_id,
                group_name: g.group_name.clone(),
                shard_strategy: g.shard_strategy.clone(),
                schema_version: g.schema_version,
                ddl_sql: g.ddl_sql.clone(),
            })
            .collect()
    }

    /// Return a `ShardZeroLogManifestStore` view backed by this `Shard 0`.
    pub fn log_manifest_store(&self) -> ShardZeroLogManifestStore {
        ShardZeroLogManifestStore {
            shard_zero: self.clone(),
        }
    }
}

/// Stores user shard `LogManifest` pointers inside `Shard 0` (never in `cnode` Raft).
#[derive(Clone)]
pub struct ShardZeroLogManifestStore {
    shard_zero: ShardZero,
}

impl ShardZeroLogManifestStore {
    pub fn put(&self, shard_id: u64, chunk_id: u128, generation: u64) {
        let mut st = self.shard_zero.inner.write().expect("shard 0 lock poisoned");
        st.log_manifests.insert(
            shard_id,
            LogManifestPointer {
                shard_id,
                chunk_id,
                generation,
                updated_at_ms: now_ms(),
            },
        );
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            rec.log_manifest_chunk_id = chunk_id;
        }
    }

    /// Persist the updated log manifest pointer in a durable `Shard 0` snapshot first,
    /// committing the in-memory update only after the root-pointer CAS succeeds.
    pub fn put_durable(
        &self,
        shard_id: u64,
        chunk_id: u128,
        generation: u64,
        store: &dyn ClusterMetaStore,
    ) -> Result<u128, String> {
        let updated_at_ms = now_ms();
        let (expected, bytes, next_gen, snap_chunk_id) = {
            let st = self.shard_zero.inner.read().expect("shard 0 lock poisoned");
            let expected = st.last_persisted_ptr.clone();
            let next_gen = st.snapshot_gen.saturating_add(1);
            let mut copy = st.clone();
            copy.snapshot_gen = next_gen;
            copy.log_manifests.insert(
                shard_id,
                LogManifestPointer {
                    shard_id,
                    chunk_id,
                    generation,
                    updated_at_ms,
                },
            );
            if let Some(rec) = copy.sys_shards.get_mut(&shard_id) {
                rec.log_manifest_chunk_id = chunk_id;
            }
            let snap_chunk_id =
                next_snapshot_chunk_id(self.shard_zero.snapshot_salt, next_gen);
            let bytes =
                serde_json::to_vec(&copy).map_err(|e| format!("encode shard 0 snapshot: {e}"))?;
            (expected, bytes, next_gen, snap_chunk_id)
        };
        store.put_chunk(snap_chunk_id, bytes)?;
        let ptr = snap_chunk_id.to_le_bytes();
        let won = match store.cas_root_meta_pointer(expected.as_deref(), &ptr) {
            Ok(won) => won,
            Err(e) => {
                let _ = store.delete_chunk(snap_chunk_id);
                return Err(e);
            }
        };
        if !won {
            let _ = store.delete_chunk(snap_chunk_id);
            return Err("shard 0 snapshot CAS failed: lost root pointer race".to_string());
        }
        {
            let mut st = self.shard_zero.inner.write().expect("shard 0 lock poisoned");
            st.snapshot_gen = st.snapshot_gen.max(next_gen);
            st.last_persisted_ptr = Some(ptr.to_vec());
            st.log_manifests.insert(
                shard_id,
                LogManifestPointer {
                    shard_id,
                    chunk_id,
                    generation,
                    updated_at_ms,
                },
            );
            if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
                rec.log_manifest_chunk_id = chunk_id;
            }
        }
        Ok(snap_chunk_id)
    }

    pub fn get(&self, shard_id: u64) -> Option<LogManifestPointer> {
        let st = self.shard_zero.inner.read().expect("shard 0 lock poisoned");
        st.log_manifests.get(&shard_id).cloned()
    }

    pub fn remove(&self, shard_id: u64) -> Option<LogManifestPointer> {
        let mut st = self.shard_zero.inner.write().expect("shard 0 lock poisoned");
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            rec.log_manifest_chunk_id = 0;
        }
        st.log_manifests.remove(&shard_id)
    }
}
