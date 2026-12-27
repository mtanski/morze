//! `ShardZero` system catalog backed by CRC32-framed LFS snapshots and a
//! 32-byte `cnode` root pointer CAS-fenced by the `ShardZero` leader lease.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::{Mutex, RwLock};

use morzedb_proto::{ShardRouteInfo, TableGroupInfo, MAX_ROUTES_PER_PAGE};

use crate::backend::{CasOutcome, DbFsBackend, DbStorageError, LeaseFence};
use crate::meta_codec::{
    DdlHistoryRecord, RootMetaPointer, ShardRecord, ShardZeroSnapshot, TableGroupRecord,
    ROOT_META_LEN,
};
use crate::paths::{root_meta_key, shard0_snapshot_path, shard0_snapshots_dir};

/// One paginated slice returned by [`ShardZero::sync_routes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRoutesPage {
    pub routes: Vec<ShardRouteInfo>,
    pub latest_route_epoch: u64,
    pub has_more: bool,
    pub next_route_epoch: u64,
    pub next_after_shard_id: u64,
}

#[derive(Debug, Default)]
struct ShardZeroState {
    next_group_id: u64,
    next_shard_id: u64,
    next_ddl_seq: u64,
    latest_route_epoch: u64,
    snapshot_gen: u64,
    persisted_gen: u64,
    last_persisted_ptr: Option<[u8; ROOT_META_LEN]>,
    table_groups: BTreeMap<u64, TableGroupRecord>,
    group_name_to_id: BTreeMap<String, u64>,
    shards: BTreeMap<u64, ShardRecord>,
    route_index: BTreeSet<(u64, u64)>,
    ddl_history: Vec<DdlHistoryRecord>,
}

impl ShardZeroState {
    fn new_empty() -> Self {
        Self {
            next_group_id: 1,
            next_shard_id: 1,
            next_ddl_seq: 1,
            latest_route_epoch: 1,
            snapshot_gen: 0,
            persisted_gen: 0,
            last_persisted_ptr: None,
            table_groups: BTreeMap::new(),
            group_name_to_id: BTreeMap::new(),
            shards: BTreeMap::new(),
            route_index: BTreeSet::new(),
            ddl_history: Vec::new(),
        }
    }

    fn to_snapshot(&self, next_gen: u64) -> ShardZeroSnapshot {
        ShardZeroSnapshot {
            snapshot_gen: next_gen,
            next_group_id: self.next_group_id,
            next_shard_id: self.next_shard_id,
            next_ddl_seq: self.next_ddl_seq,
            latest_route_epoch: self.latest_route_epoch,
            table_groups: self.table_groups.values().cloned().collect(),
            shards: self.shards.values().cloned().collect(),
            ddl_history: self.ddl_history.clone(),
        }
    }

    fn from_snapshot(snap: ShardZeroSnapshot, ptr_bytes: [u8; ROOT_META_LEN]) -> Self {
        let mut table_groups = BTreeMap::new();
        let mut group_name_to_id = BTreeMap::new();
        for g in snap.table_groups {
            group_name_to_id.insert(g.group_name.clone(), g.group_id);
            table_groups.insert(g.group_id, g);
        }
        let mut shards = BTreeMap::new();
        let mut route_index = BTreeSet::new();
        for s in snap.shards {
            let key = (s.route_epoch, s.shard_id);
            if let Some(prev) = shards.insert(s.shard_id, s) {
                route_index.remove(&(prev.route_epoch, prev.shard_id));
            }
            route_index.insert(key);
        }
        Self {
            next_group_id: snap.next_group_id,
            next_shard_id: snap.next_shard_id,
            next_ddl_seq: snap.next_ddl_seq,
            latest_route_epoch: snap.latest_route_epoch,
            snapshot_gen: snap.snapshot_gen,
            persisted_gen: snap.snapshot_gen,
            last_persisted_ptr: Some(ptr_bytes),
            table_groups,
            group_name_to_id,
            shards,
            route_index,
            ddl_history: snap.ddl_history,
        }
    }
}

/// In-memory + LFS-persisted system catalog (`ShardZero`).
///
/// [`Self::save_snapshot_durable`] drops the internal `RwLock` completely before
/// performing snapshot writes and `cnode` CAS, so concurrent readers are never
/// blocked by slow storage I/O.
pub struct ShardZero {
    tenant_id: String,
    state: RwLock<ShardZeroState>,
    save_lock: Mutex<()>,
}

impl ShardZero {
    /// Construct an empty `ShardZero` for `tenant_id`.
    pub fn new(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            state: RwLock::new(ShardZeroState::new_empty()),
            save_lock: Mutex::new(()),
        }
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Load `ShardZero` from `cnode` + LFS, or return an empty instance if no
    /// root pointer exists yet.
    pub fn load_or_new(
        tenant_id: impl Into<String>,
        backend: &dyn DbFsBackend,
    ) -> Result<Self, DbStorageError> {
        let tenant_id = tenant_id.into();
        let key = root_meta_key(&tenant_id);
        let Some(ptr_bytes) = backend.kv_get(&key)? else {
            return Ok(Self::new(tenant_id));
        };
        let ptr = RootMetaPointer::decode(&ptr_bytes)?;
        let snap_path = shard0_snapshot_path(&tenant_id, ptr.snapshot_gen);
        let raw = backend.read_file(&snap_path)?;
        let snap = ShardZeroSnapshot::decode(&raw)?;
        if snap.snapshot_gen != ptr.snapshot_gen {
            return Err(DbStorageError::Corrupt(format!(
                "shard0 snapshot gen mismatch: ptr={}, file={}",
                ptr.snapshot_gen, snap.snapshot_gen
            )));
        }
        let mut ptr_arr = [0u8; ROOT_META_LEN];
        ptr_arr.copy_from_slice(&ptr_bytes);
        Ok(Self {
            tenant_id,
            state: RwLock::new(ShardZeroState::from_snapshot(snap, ptr_arr)),
            save_lock: Mutex::new(()),
        })
    }

    /// Return the last durably committed snapshot generation (`0` if unsaved).
    pub fn persisted_gen(&self) -> u64 {
        self.state.read().map(|g| g.persisted_gen).unwrap_or(0)
    }

    /// Return the latest route epoch tracked by `ShardZero`.
    pub fn latest_route_epoch(&self) -> u64 {
        self.state
            .read()
            .map(|g| g.latest_route_epoch)
            .unwrap_or(1)
    }

    /// Persist a CRC32-framed snapshot to LFS and CAS-advance the root pointer.
    ///
    /// Releases the internal `RwLock` completely before writing to LFS or
    /// calling `cnode` CAS, and fails closed on ambiguous CAS outcomes.
    pub fn save_snapshot_durable(
        &self,
        backend: &dyn DbFsBackend,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<RootMetaPointer, DbStorageError> {
        let _save_guard = self
            .save_lock
            .lock()
            .map_err(|_| DbStorageError::Io("shard0 save lock poisoned".to_string()))?;

        let (next_gen, prev_ptr, snap_bytes) = {
            let guard = self
                .state
                .read()
                .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
            let next_gen = guard.snapshot_gen.max(guard.persisted_gen).saturating_add(1);
            let snap = guard.to_snapshot(next_gen);
            let bytes = snap.encode()?;
            (next_gen, guard.last_persisted_ptr, bytes)
        };
        // Read lock is completely released here so readers never stall on I/O.

        let dir = shard0_snapshots_dir(&self.tenant_id);
        backend.mkdir_p(&dir)?;
        let snap_path = shard0_snapshot_path(&self.tenant_id, next_gen);
        backend.put_file(&snap_path, &snap_bytes)?;

        let new_ptr = RootMetaPointer {
            snapshot_gen: next_gen,
            leader_epoch: lease_fence.map(|f| f.expected_epoch).unwrap_or(0),
        };
        let new_ptr_bytes = new_ptr.encode();
        let root_key = root_meta_key(&self.tenant_id);
        let expected_ref = prev_ptr.as_ref().map(|p| p.as_slice());

        match backend.kv_cas(&root_key, expected_ref, &new_ptr_bytes, lease_fence) {
            CasOutcome::Committed => {
                let mut guard = self
                    .state
                    .write()
                    .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
                if next_gen >= guard.persisted_gen {
                    guard.snapshot_gen = guard.snapshot_gen.max(next_gen);
                    guard.persisted_gen = next_gen;
                    guard.last_persisted_ptr = Some(new_ptr_bytes);
                }
                Ok(new_ptr)
            }
            CasOutcome::Rejected => {
                let _ = backend.unlink_and_gc(&snap_path);
                Err(DbStorageError::CasConflict(format!(
                    "shard0 root CAS rejected for snapshot_gen {next_gen}"
                )))
            }
            CasOutcome::Ambiguous(msg) => {
                match backend.kv_get(&root_key) {
                    Ok(Some(raw)) => match RootMetaPointer::decode(&raw) {
                        Ok(cur) if cur == new_ptr => {
                            let mut cached_ptr = new_ptr_bytes;
                            if raw.len() == ROOT_META_LEN {
                                cached_ptr.copy_from_slice(&raw);
                            }
                            let mut guard = self
                                .state
                                .write()
                                .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
                            if next_gen >= guard.persisted_gen {
                                guard.snapshot_gen = guard.snapshot_gen.max(next_gen);
                                guard.persisted_gen = next_gen;
                                guard.last_persisted_ptr = Some(cached_ptr);
                            }
                            Ok(cur)
                        }
                        Ok(cur) if cur.snapshot_gen == next_gen => {
                            // Fail closed: same generation with mismatched fields.
                            Err(DbStorageError::Ambiguous(format!(
                                "shard0 root CAS ambiguous: gen {next_gen} matches but fields differ: {msg}"
                            )))
                        }
                        Ok(cur) if cur.snapshot_gen < next_gen => {
                            let _ = backend.unlink_and_gc(&snap_path);
                            Err(DbStorageError::Ambiguous(format!(
                                "shard0 root CAS did not apply for gen {next_gen} (current {}): {msg}",
                                cur.snapshot_gen
                            )))
                        }
                        Ok(cur) => {
                            // Fail closed: a newer generation may have committed atop next_gen.
                            Err(DbStorageError::Ambiguous(format!(
                                "shard0 root CAS ambiguous with newer gen {} > {next_gen}: {msg}",
                                cur.snapshot_gen
                            )))
                        }
                        Err(_) => {
                            // Fail closed: keep snapshot file when pointer cannot be decoded.
                            Err(DbStorageError::Ambiguous(format!(
                                "shard0 root CAS ambiguous and pointer corrupt: {msg}"
                            )))
                        }
                    },
                    Ok(None) => {
                        let _ = backend.unlink_and_gc(&snap_path);
                        Err(DbStorageError::Ambiguous(format!(
                            "shard0 root CAS did not apply (pointer absent): {msg}"
                        )))
                    }
                    Err(_) => {
                        // Fail closed: keep snapshot file when re-read fails.
                        Err(DbStorageError::Ambiguous(format!(
                            "shard0 root CAS ambiguous and re-read failed: {msg}"
                        )))
                    }
                }
            }
        }
    }

    /// Paginate routes strictly in ascending `(route_epoch, shard_id)` order
    /// past `(since_route_epoch, after_shard_id)`.
    pub fn sync_routes(
        &self,
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    ) -> SyncRoutesPage {
        let Ok(guard) = self.state.read() else {
            return SyncRoutesPage {
                routes: Vec::new(),
                latest_route_epoch: 0,
                has_more: false,
                next_route_epoch: since_route_epoch,
                next_after_shard_id: after_shard_id,
            };
        };
        let cap = if limit == 0 {
            MAX_ROUTES_PER_PAGE
        } else {
            (limit as usize).min(MAX_ROUTES_PER_PAGE)
        };
        let mut page_items: Vec<ShardRouteInfo> = Vec::with_capacity(cap.min(64));
        let mut has_more = false;
        for &(_epoch, shard_id) in guard
            .route_index
            .range((Bound::Excluded((since_route_epoch, after_shard_id)), Bound::Unbounded))
            .take(cap.saturating_add(1))
        {
            if page_items.len() == cap {
                has_more = true;
                break;
            }
            if let Some(rec) = guard.shards.get(&shard_id) {
                page_items.push(rec.to_route_info());
            }
        }
        let (next_route_epoch, next_after_shard_id) = page_items
            .last()
            .map(|r| (r.route_epoch, r.shard_id))
            .unwrap_or((since_route_epoch, after_shard_id));

        SyncRoutesPage {
            routes: page_items,
            latest_route_epoch: guard.latest_route_epoch,
            has_more,
            next_route_epoch,
            next_after_shard_id,
        }
    }

    /// Register a table group and record its initial DDL history entry.
    pub fn register_table_group(
        &self,
        group_name: impl Into<String>,
        shard_strategy: impl Into<String>,
        ddl_sql: impl Into<String>,
        now_ms: u64,
    ) -> Result<TableGroupRecord, DbStorageError> {
        let group_name = group_name.into();
        let shard_strategy = shard_strategy.into();
        let ddl_sql = ddl_sql.into();
        let mut guard = self
            .state
            .write()
            .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
        if guard.group_name_to_id.contains_key(&group_name) {
            return Err(DbStorageError::AlreadyExists(format!(
                "table group '{group_name}' already exists"
            )));
        }
        let group_id = guard.next_group_id;
        guard.next_group_id = guard.next_group_id.saturating_add(1);
        let seq = guard.next_ddl_seq;
        guard.next_ddl_seq = guard.next_ddl_seq.saturating_add(1);
        let rec = TableGroupRecord {
            group_id,
            group_name: group_name.clone(),
            shard_strategy,
            ddl_sql: ddl_sql.clone(),
            schema_version: 1,
            created_at_ms: now_ms,
        };
        guard.group_name_to_id.insert(group_name, group_id);
        guard.table_groups.insert(group_id, rec.clone());
        guard.ddl_history.push(DdlHistoryRecord {
            seq,
            group_id,
            schema_version: 1,
            ddl_sql,
            applied_at_ms: now_ms,
        });
        Ok(rec)
    }

    /// Explicitly create a shard record (never auto-created on read).
    #[allow(clippy::too_many_arguments)]
    pub fn create_shard(
        &self,
        shard_id: u64,
        group_id: u64,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        owner_node_id: u64,
        owner_addr: String,
        owner_lane: u16,
        host_lease_epoch: u64,
    ) -> Result<ShardRecord, DbStorageError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
        if guard.shards.contains_key(&shard_id) {
            return Err(DbStorageError::AlreadyExists(format!(
                "shard {shard_id} already exists"
            )));
        }
        if shard_id >= guard.next_shard_id {
            guard.next_shard_id = shard_id.saturating_add(1);
        }
        guard.latest_route_epoch = guard.latest_route_epoch.saturating_add(1);
        let route_epoch = guard.latest_route_epoch;
        let rec = ShardRecord {
            shard_id,
            group_id,
            low_key,
            high_key,
            owner_node_id,
            owner_addr,
            owner_lane,
            host_lease_epoch,
            manifest_gen: 0,
            route_epoch,
            size_bytes: 0,
            state: "active".to_string(),
        };
        guard.route_index.insert((route_epoch, shard_id));
        guard.shards.insert(shard_id, rec.clone());
        Ok(rec)
    }

    /// Explicitly apply a shard split (`parent -> left, right`), assigning the
    /// same new `route_epoch` to parent (marked `"split"`) and both children.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_split(
        &self,
        parent_shard_id: u64,
        left_shard_id: u64,
        right_shard_id: u64,
        split_key: Vec<u8>,
        left_manifest_gen: u64,
        right_manifest_gen: u64,
    ) -> Result<(ShardRecord, ShardRecord, u64), DbStorageError> {
        if split_key.is_empty() {
            return Err(DbStorageError::InvalidArgument(
                "split_key must not be empty".to_string(),
            ));
        }
        if left_shard_id == right_shard_id
            || left_shard_id == parent_shard_id
            || right_shard_id == parent_shard_id
        {
            return Err(DbStorageError::InvalidArgument(
                "split shard IDs (parent, left, right) must be pairwise distinct".to_string(),
            ));
        }
        let mut guard = self
            .state
            .write()
            .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
        let Some(parent_bounds) = guard
            .shards
            .get(&parent_shard_id)
            .map(|p| (p.state.as_str(), p.low_key.as_slice(), p.high_key.as_slice()))
        else {
            return Err(DbStorageError::NotFound(format!(
                "parent shard {parent_shard_id} not found"
            )));
        };
        let (parent_state, parent_low, parent_high) = parent_bounds;
        if parent_state != "active" {
            return Err(DbStorageError::InvalidArgument(format!(
                "parent shard {parent_shard_id} is not active (state='{parent_state}')"
            )));
        }
        if (!parent_low.is_empty() && split_key.as_slice() <= parent_low)
            || (!parent_high.is_empty() && split_key.as_slice() >= parent_high)
        {
            return Err(DbStorageError::InvalidArgument(format!(
                "split_key out of bounds for parent shard {parent_shard_id}"
            )));
        }
        if guard.shards.contains_key(&left_shard_id)
            || guard.shards.contains_key(&right_shard_id)
        {
            return Err(DbStorageError::AlreadyExists(
                "split child shard ID already exists".to_string(),
            ));
        }
        guard.latest_route_epoch = guard.latest_route_epoch.saturating_add(1);
        let new_epoch = guard.latest_route_epoch;

        let (old_parent_epoch, parent_clone) = match guard.shards.get_mut(&parent_shard_id) {
            Some(p) => {
                let old_ep = p.route_epoch;
                p.state = "split".to_string();
                p.route_epoch = new_epoch;
                (old_ep, p.clone())
            }
            None => {
                return Err(DbStorageError::NotFound(format!(
                    "parent shard {parent_shard_id} not found"
                )));
            }
        };
        guard.route_index.remove(&(old_parent_epoch, parent_shard_id));
        guard.route_index.insert((new_epoch, parent_shard_id));

        let left = ShardRecord {
            shard_id: left_shard_id,
            group_id: parent_clone.group_id,
            low_key: parent_clone.low_key.clone(),
            high_key: split_key.clone(),
            owner_node_id: parent_clone.owner_node_id,
            owner_addr: parent_clone.owner_addr.clone(),
            owner_lane: parent_clone.owner_lane,
            host_lease_epoch: parent_clone.host_lease_epoch,
            manifest_gen: left_manifest_gen,
            route_epoch: new_epoch,
            size_bytes: parent_clone.size_bytes / 2,
            state: "active".to_string(),
        };
        let right = ShardRecord {
            shard_id: right_shard_id,
            group_id: parent_clone.group_id,
            low_key: split_key,
            high_key: parent_clone.high_key,
            owner_node_id: parent_clone.owner_node_id,
            owner_addr: parent_clone.owner_addr,
            owner_lane: parent_clone.owner_lane,
            host_lease_epoch: parent_clone.host_lease_epoch,
            manifest_gen: right_manifest_gen,
            route_epoch: new_epoch,
            size_bytes: parent_clone.size_bytes / 2,
            state: "active".to_string(),
        };
        guard.next_shard_id = guard
            .next_shard_id
            .max(left_shard_id.max(right_shard_id).saturating_add(1));
        guard.route_index.insert((new_epoch, left_shard_id));
        guard.route_index.insert((new_epoch, right_shard_id));
        guard.shards.insert(left_shard_id, left.clone());
        guard.shards.insert(right_shard_id, right.clone());
        Ok((left, right, new_epoch))
    }

    /// Update a shard's recorded `manifest_gen` and `size_bytes`.
    pub fn update_shard_manifest(
        &self,
        shard_id: u64,
        manifest_gen: u64,
        size_bytes: u64,
    ) -> Result<(), DbStorageError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
        let rec = guard
            .shards
            .get_mut(&shard_id)
            .ok_or_else(|| DbStorageError::NotFound(format!("shard {shard_id} not found")))?;
        rec.manifest_gen = rec.manifest_gen.max(manifest_gen);
        rec.size_bytes = size_bytes;
        Ok(())
    }

    /// Look up a shard record (returns `None` for unknown shard IDs).
    pub fn get_shard(&self, shard_id: u64) -> Option<ShardRecord> {
        self.state.read().ok()?.shards.get(&shard_id).cloned()
    }

    /// Return all known shard IDs in ascending order.
    pub fn all_shard_ids(&self) -> Vec<u64> {
        self.state
            .read()
            .map(|g| g.shards.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Allocate a fresh monotonic shard ID.
    pub fn alloc_shard_id(&self) -> Result<u64, DbStorageError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| DbStorageError::Io("shard0 lock poisoned".to_string()))?;
        let id = guard.next_shard_id;
        guard.next_shard_id = guard.next_shard_id.saturating_add(1);
        Ok(id)
    }

    /// Return all registered table groups as wire metadata.
    pub fn table_groups_info(&self) -> Vec<TableGroupInfo> {
        self.state
            .read()
            .map(|g| g.table_groups.values().map(TableGroupRecord::to_info).collect())
            .unwrap_or_default()
    }

    /// Return recorded DDL history entries.
    pub fn ddl_history(&self) -> Vec<DdlHistoryRecord> {
        self.state
            .read()
            .map(|g| g.ddl_history.clone())
            .unwrap_or_default()
    }
}
