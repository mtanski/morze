//! `ShardZero` system catalog backed by CRC32-framed LFS snapshots and a
//! 32-byte `cnode` root pointer CAS-fenced by the `ShardZero` leader lease.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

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
pub(crate) struct ShardZeroState {
    next_group_id: u64,
    next_shard_id: u64,
    next_ddl_seq: u64,
    latest_route_epoch: u64,
    pub(crate) snapshot_gen: u64,
    pub(crate) persisted_gen: u64,
    pub(crate) last_persisted_ptr: Option<[u8; ROOT_META_LEN]>,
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

    pub(crate) fn to_snapshot(&self, next_gen: u64) -> ShardZeroSnapshot {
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

    pub(crate) fn from_snapshot(snap: ShardZeroSnapshot, ptr_bytes: [u8; ROOT_META_LEN]) -> Self {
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

    pub(crate) fn patch_reassignments(&mut self, updates: &[ShardRecord]) {
        for rec in updates {
            let old_ep = self.shards.get(&rec.shard_id).map(|r| r.route_epoch);
            let should_apply = match old_ep {
                Some(ep) => rec.route_epoch >= ep,
                None => false,
            };
            if should_apply {
                if let Some(ep) = old_ep {
                    self.route_index.remove(&(ep, rec.shard_id));
                }
                self.route_index.insert((rec.route_epoch, rec.shard_id));
                self.latest_route_epoch = self.latest_route_epoch.max(rec.route_epoch);
                if let Some(dst) = self.shards.get_mut(&rec.shard_id) {
                    dst.owner_node_id = rec.owner_node_id;
                    dst.owner_addr = rec.owner_addr.clone();
                    dst.owner_lane = rec.owner_lane;
                    dst.host_lease_epoch = rec.host_lease_epoch;
                    dst.route_epoch = rec.route_epoch;
                }
            }
        }
    }

    pub(crate) fn patch_split(
        &mut self,
        parent_shard_id: u64,
        new_epoch: u64,
        left: ShardRecord,
        right: ShardRecord,
    ) {
        if let Some(parent) = self.shards.get_mut(&parent_shard_id) {
            let old_ep = parent.route_epoch;
            if new_epoch >= old_ep {
                self.route_index.remove(&(old_ep, parent_shard_id));
                parent.state = "split".to_string();
                parent.route_epoch = new_epoch;
                self.route_index.insert((new_epoch, parent_shard_id));
            }
        }
        let max_child = left.shard_id.max(right.shard_id).saturating_add(1);
        self.next_shard_id = self.next_shard_id.max(max_child);
        self.latest_route_epoch = self.latest_route_epoch.max(new_epoch);
        for child in [left, right] {
            let key = (child.route_epoch, child.shard_id);
            if let Some(prev) = self.shards.insert(child.shard_id, child) {
                self.route_index.remove(&(prev.route_epoch, prev.shard_id));
            }
            self.route_index.insert(key);
        }
    }
}

/// Immutable point-in-time routing and table-group snapshot broadcast to lane threads.
#[derive(Debug, Clone)]
pub struct RouteSnapshot {
    pub latest_route_epoch: u64,
    pub table_groups: BTreeMap<u64, TableGroupRecord>,
    pub group_name_to_id: BTreeMap<String, u64>,
    pub shards: BTreeMap<u64, ShardRecord>,
    pub route_index: BTreeSet<(u64, u64)>,
}

impl Default for RouteSnapshot {
    fn default() -> Self {
        Self {
            latest_route_epoch: 1,
            table_groups: BTreeMap::new(),
            group_name_to_id: BTreeMap::new(),
            shards: BTreeMap::new(),
            route_index: BTreeSet::new(),
        }
    }
}

fn sync_routes_from_maps(
    shards: &BTreeMap<u64, ShardRecord>,
    route_index: &BTreeSet<(u64, u64)>,
    latest_route_epoch: u64,
    since_route_epoch: u64,
    after_shard_id: u64,
    limit: u32,
) -> SyncRoutesPage {
    let cap = if limit == 0 {
        MAX_ROUTES_PER_PAGE
    } else {
        (limit as usize).min(MAX_ROUTES_PER_PAGE)
    };
    let mut page_items: Vec<ShardRouteInfo> = Vec::with_capacity(cap.min(64));
    let mut has_more = false;
    for &(_epoch, shard_id) in route_index
        .range((Bound::Excluded((since_route_epoch, after_shard_id)), Bound::Unbounded))
        .take(cap.saturating_add(1))
    {
        if page_items.len() == cap {
            has_more = true;
            break;
        }
        if let Some(rec) = shards.get(&shard_id) {
            page_items.push(rec.to_route_info());
        }
    }
    let (next_route_epoch, next_after_shard_id) = page_items
        .last()
        .map(|r| (r.route_epoch, r.shard_id))
        .unwrap_or((since_route_epoch, after_shard_id));

    SyncRoutesPage {
        routes: page_items,
        latest_route_epoch,
        has_more,
        next_route_epoch,
        next_after_shard_id,
    }
}

fn lookup_table_group_by_name<'a>(
    group_name_to_id: &BTreeMap<String, u64>,
    table_groups: &'a BTreeMap<u64, TableGroupRecord>,
    name: &str,
) -> Option<&'a TableGroupRecord> {
    let gid = group_name_to_id.get(name).copied().or_else(|| {
        group_name_to_id
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, &v)| v)
    })?;
    table_groups.get(&gid)
}

impl RouteSnapshot {
    pub fn latest_route_epoch(&self) -> u64 {
        self.latest_route_epoch
    }

    pub fn get_shard(&self, shard_id: u64) -> Option<ShardRecord> {
        self.shards.get(&shard_id).cloned()
    }

    pub fn sync_routes(
        &self,
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    ) -> SyncRoutesPage {
        sync_routes_from_maps(
            &self.shards,
            &self.route_index,
            self.latest_route_epoch,
            since_route_epoch,
            after_shard_id,
            limit,
        )
    }

    pub fn table_groups_info(&self) -> Vec<TableGroupInfo> {
        self.table_groups
            .values()
            .map(TableGroupRecord::to_info)
            .collect()
    }

    pub fn get_table_group_by_name(&self, name: &str) -> Option<&TableGroupRecord> {
        lookup_table_group_by_name(&self.group_name_to_id, &self.table_groups, name)
    }

    pub fn shards_in_group(&self, group_id: u64) -> Vec<ShardRecord> {
        self.shards
            .values()
            .filter(|s| s.group_id == group_id)
            .cloned()
            .collect()
    }

    pub fn shards_owned_by_node(&self, node_id: u64) -> Vec<ShardRecord> {
        self.shards
            .values()
            .filter(|s| s.owner_node_id == node_id)
            .cloned()
            .collect()
    }

    pub fn all_shard_ids(&self) -> Vec<u64> {
        self.shards.keys().copied().collect()
    }
}

/// Single-owner in-memory + LFS-persisted system catalog (`ShardZero`).
pub struct ShardZero {
    tenant_id: String,
    pub(crate) state: ShardZeroState,
}

impl ShardZero {
    /// Construct an empty `ShardZero` for `tenant_id`.
    pub fn new(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            state: ShardZeroState::new_empty(),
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
            state: ShardZeroState::from_snapshot(snap, ptr_arr),
        })
    }

    /// Build an immutable [`RouteSnapshot`] reflecting current catalog state.
    pub fn route_snapshot(&self) -> Arc<RouteSnapshot> {
        Arc::new(RouteSnapshot {
            latest_route_epoch: self.state.latest_route_epoch,
            table_groups: self.state.table_groups.clone(),
            group_name_to_id: self.state.group_name_to_id.clone(),
            shards: self.state.shards.clone(),
            route_index: self.state.route_index.clone(),
        })
    }

    /// Return the last durably committed snapshot generation (`0` if unsaved).
    pub fn persisted_gen(&self) -> u64 {
        self.state.persisted_gen
    }

    /// Return the latest route epoch tracked by `ShardZero`.
    pub fn latest_route_epoch(&self) -> u64 {
        self.state.latest_route_epoch
    }

    /// Persist a CRC32-framed snapshot to LFS and CAS-advance the root pointer.
    ///
    /// Fails closed on ambiguous CAS outcomes. Returns `(committed_pointer,
    /// superseded_snapshot_path)` so callers can enqueue the superseded
    /// generation into a `DeferredUnlinkQueue`.
    pub fn save_snapshot_durable(
        &mut self,
        backend: &dyn DbFsBackend,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<(RootMetaPointer, Option<String>), DbStorageError> {
        let next_gen = self
            .state
            .snapshot_gen
            .max(self.state.persisted_gen)
            .saturating_add(1);
        let snap = self.state.to_snapshot(next_gen);
        let snap_bytes = snap.encode()?;
        let prev_ptr = self.state.last_persisted_ptr;
        let superseded = prev_ptr
            .and_then(|raw| RootMetaPointer::decode(&raw).ok())
            .map(|p| p.snapshot_gen)
            .filter(|&g| g != 0 && g < next_gen)
            .map(|g| shard0_snapshot_path(&self.tenant_id, g));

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
                if next_gen >= self.state.persisted_gen {
                    self.state.snapshot_gen = self.state.snapshot_gen.max(next_gen);
                    self.state.persisted_gen = next_gen;
                    self.state.last_persisted_ptr = Some(new_ptr_bytes);
                }
                Ok((new_ptr, superseded))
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
                            if next_gen >= self.state.persisted_gen {
                                self.state.snapshot_gen = self.state.snapshot_gen.max(next_gen);
                                self.state.persisted_gen = next_gen;
                                self.state.last_persisted_ptr = Some(cached_ptr);
                            }
                            Ok((cur, superseded))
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
        sync_routes_from_maps(
            &self.state.shards,
            &self.state.route_index,
            self.state.latest_route_epoch,
            since_route_epoch,
            after_shard_id,
            limit,
        )
    }

    /// Register a table group and record its initial DDL history entry.
    pub fn register_table_group(
        &mut self,
        group_name: impl Into<String>,
        shard_strategy: impl Into<String>,
        ddl_sql: impl Into<String>,
        now_ms: u64,
    ) -> Result<TableGroupRecord, DbStorageError> {
        let group_name = group_name.into();
        let shard_strategy = shard_strategy.into();
        let ddl_sql = ddl_sql.into();
        if self.state.group_name_to_id.contains_key(&group_name) {
            return Err(DbStorageError::AlreadyExists(format!(
                "table group '{group_name}' already exists"
            )));
        }
        let group_id = self.state.next_group_id;
        self.state.next_group_id = self.state.next_group_id.saturating_add(1);
        let seq = self.state.next_ddl_seq;
        self.state.next_ddl_seq = self.state.next_ddl_seq.saturating_add(1);
        let rec = TableGroupRecord {
            group_id,
            group_name: group_name.clone(),
            shard_strategy,
            ddl_sql: ddl_sql.clone(),
            schema_version: 1,
            created_at_ms: now_ms,
        };
        self.state.group_name_to_id.insert(group_name, group_id);
        self.state.table_groups.insert(group_id, rec.clone());
        self.state.ddl_history.push(DdlHistoryRecord {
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
        &mut self,
        shard_id: u64,
        group_id: u64,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        owner_node_id: u64,
        owner_addr: String,
        owner_lane: u16,
        host_lease_epoch: u64,
    ) -> Result<ShardRecord, DbStorageError> {
        if self.state.shards.contains_key(&shard_id) {
            return Err(DbStorageError::AlreadyExists(format!(
                "shard {shard_id} already exists"
            )));
        }
        if shard_id >= self.state.next_shard_id {
            self.state.next_shard_id = shard_id.saturating_add(1);
        }
        self.state.latest_route_epoch = self.state.latest_route_epoch.saturating_add(1);
        let route_epoch = self.state.latest_route_epoch;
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
        self.state.route_index.insert((route_epoch, shard_id));
        self.state.shards.insert(shard_id, rec.clone());
        Ok(rec)
    }

    /// Explicitly apply a shard split (`parent -> left, right`), assigning the
    /// same new `route_epoch` to parent (marked `"split"`) and both children.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_split(
        &mut self,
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
        let Some(parent_bounds) = self
            .state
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
        if self.state.shards.contains_key(&left_shard_id)
            || self.state.shards.contains_key(&right_shard_id)
        {
            return Err(DbStorageError::AlreadyExists(
                "split child shard ID already exists".to_string(),
            ));
        }
        self.state.latest_route_epoch = self.state.latest_route_epoch.saturating_add(1);
        let new_epoch = self.state.latest_route_epoch;

        let (old_parent_epoch, parent_clone) = match self.state.shards.get_mut(&parent_shard_id) {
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
        self.state
            .route_index
            .remove(&(old_parent_epoch, parent_shard_id));
        self.state
            .route_index
            .insert((new_epoch, parent_shard_id));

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
        self.state.next_shard_id = self
            .state
            .next_shard_id
            .max(left_shard_id.max(right_shard_id).saturating_add(1));
        self.state.route_index.insert((new_epoch, left_shard_id));
        self.state.route_index.insert((new_epoch, right_shard_id));
        self.state.shards.insert(left_shard_id, left.clone());
        self.state.shards.insert(right_shard_id, right.clone());
        Ok((left, right, new_epoch))
    }

    /// Update a shard's recorded `manifest_gen` and `size_bytes`.
    pub fn update_shard_manifest(
        &mut self,
        shard_id: u64,
        manifest_gen: u64,
        size_bytes: u64,
    ) -> Result<(), DbStorageError> {
        let rec = self
            .state
            .shards
            .get_mut(&shard_id)
            .ok_or_else(|| DbStorageError::NotFound(format!("shard {shard_id} not found")))?;
        rec.manifest_gen = rec.manifest_gen.max(manifest_gen);
        rec.size_bytes = size_bytes;
        Ok(())
    }

    /// Reassign an active shard to a new owner node/lane/lease epoch and bump `route_epoch`.
    pub fn reassign_shard_owner(
        &mut self,
        shard_id: u64,
        new_owner_node_id: u64,
        new_owner_addr: String,
        new_owner_lane: u16,
        new_host_lease_epoch: u64,
    ) -> Result<ShardRecord, DbStorageError> {
        let old_epoch = match self.state.shards.get(&shard_id) {
            Some(r) if r.state == "active" => r.route_epoch,
            Some(r) => {
                return Err(DbStorageError::InvalidArgument(format!(
                    "shard {shard_id} is not active (state='{}')",
                    r.state
                )));
            }
            None => {
                return Err(DbStorageError::NotFound(format!("shard {shard_id} not found")));
            }
        };
        self.state.latest_route_epoch = self.state.latest_route_epoch.saturating_add(1);
        let new_epoch = self.state.latest_route_epoch;
        let updated = match self.state.shards.get_mut(&shard_id) {
            Some(rec) => {
                rec.owner_node_id = new_owner_node_id;
                rec.owner_addr = new_owner_addr;
                rec.owner_lane = new_owner_lane;
                rec.host_lease_epoch = new_host_lease_epoch;
                rec.route_epoch = new_epoch;
                rec.clone()
            }
            None => {
                return Err(DbStorageError::NotFound(format!("shard {shard_id} not found")));
            }
        };
        self.state.route_index.remove(&(old_epoch, shard_id));
        self.state.route_index.insert((new_epoch, shard_id));
        Ok(updated)
    }

    /// Reload in-memory catalog state from the durable snapshot pointed to by `cnode`.
    pub fn reload_from_backend(&mut self, backend: &dyn DbFsBackend) -> Result<bool, DbStorageError> {
        let key = root_meta_key(&self.tenant_id);
        let Some(ptr_bytes) = backend.kv_get(&key)? else {
            return Ok(false);
        };
        let ptr = RootMetaPointer::decode(&ptr_bytes)?;
        if ptr.snapshot_gen <= self.state.persisted_gen {
            return Ok(false);
        }
        let snap_path = shard0_snapshot_path(&self.tenant_id, ptr.snapshot_gen);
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
        let new_state = ShardZeroState::from_snapshot(snap, ptr_arr);
        if ptr.snapshot_gen > self.state.persisted_gen {
            self.state = new_state;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Remove a table group only if it has no associated shards (used on failed DDL rollback).
    pub fn remove_table_group_if_empty(&mut self, group_name: &str) -> bool {
        let Some((key, gid)) = self
            .state
            .group_name_to_id
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(group_name))
            .map(|(k, &v)| (k.clone(), v))
        else {
            return false;
        };
        if self.state.shards.values().any(|s| s.group_id == gid) {
            return false;
        }
        self.state.group_name_to_id.remove(&key);
        self.state.table_groups.remove(&gid);
        true
    }

    /// Look up a shard record (returns `None` for unknown shard IDs).
    pub fn get_shard(&self, shard_id: u64) -> Option<ShardRecord> {
        self.state.shards.get(&shard_id).cloned()
    }

    /// Return all known shard IDs in ascending order.
    pub fn all_shard_ids(&self) -> Vec<u64> {
        self.state.shards.keys().copied().collect()
    }

    /// Look up a table group record by name (case-insensitive fallback).
    pub fn get_table_group_by_name(&self, name: &str) -> Option<&TableGroupRecord> {
        lookup_table_group_by_name(&self.state.group_name_to_id, &self.state.table_groups, name)
    }

    /// Return all shards belonging to `group_id`.
    pub fn shards_in_group(&self, group_id: u64) -> Vec<ShardRecord> {
        self.state
            .shards
            .values()
            .filter(|s| s.group_id == group_id)
            .cloned()
            .collect()
    }

    /// Return all shards owned by `node_id`.
    pub fn shards_owned_by_node(&self, node_id: u64) -> Vec<ShardRecord> {
        self.state
            .shards
            .values()
            .filter(|s| s.owner_node_id == node_id)
            .cloned()
            .collect()
    }

    /// Allocate a fresh monotonic shard ID.
    pub fn alloc_shard_id(&mut self) -> Result<u64, DbStorageError> {
        let id = self.state.next_shard_id;
        self.state.next_shard_id = self.state.next_shard_id.saturating_add(1);
        Ok(id)
    }

    /// Return all registered table groups as wire metadata.
    pub fn table_groups_info(&self) -> Vec<TableGroupInfo> {
        self.state
            .table_groups
            .values()
            .map(TableGroupRecord::to_info)
            .collect()
    }

    /// Return recorded DDL history entries.
    pub fn ddl_history(&self) -> Vec<DdlHistoryRecord> {
        self.state.ddl_history.clone()
    }

    /// Append a committed DDL statement for `group_name` and advance the group's
    /// `schema_version` and monotonic `next_ddl_seq`.
    pub fn append_ddl_history(
        &mut self,
        group_name: &str,
        ddl_sql: impl Into<String>,
        now_ms: u64,
    ) -> Result<DdlHistoryRecord, DbStorageError> {
        let gid = lookup_table_group_by_name(
            &self.state.group_name_to_id,
            &self.state.table_groups,
            group_name,
        )
        .map(|g| g.group_id)
        .ok_or_else(|| DbStorageError::NotFound(format!("unknown table group '{group_name}'")))?;
        let seq = self.state.next_ddl_seq;
        self.state.next_ddl_seq = self.state.next_ddl_seq.saturating_add(1);
        let schema_version = if let Some(grp) = self.state.table_groups.get_mut(&gid) {
            grp.schema_version = grp.schema_version.saturating_add(1).max(2);
            grp.schema_version
        } else {
            2
        };
        let rec = DdlHistoryRecord {
            seq,
            group_id: gid,
            schema_version,
            ddl_sql: ddl_sql.into(),
            applied_at_ms: now_ms,
        };
        self.state.ddl_history.push(rec.clone());
        Ok(rec)
    }

    /// Roll back the most recently appended DDL history entry if persistence failed.
    pub fn pop_last_ddl_history(&mut self, seq: u64) {
        if self.state.ddl_history.last().is_some_and(|d| d.seq == seq) {
            if let Some(removed) = self.state.ddl_history.pop() {
                if let Some(grp) = self.state.table_groups.get_mut(&removed.group_id) {
                    grp.schema_version = grp.schema_version.saturating_sub(1).max(1);
                }
                if self.state.next_ddl_seq == seq.saturating_add(1) {
                    self.state.next_ddl_seq = seq;
                }
            }
        }
    }

    /// Return DDL history entries for `group_id` ordered by ascending `seq`.
    pub fn ddl_history_for_group(&self, group_id: u64) -> Vec<DdlHistoryRecord> {
        let mut out: Vec<DdlHistoryRecord> = self
            .state
            .ddl_history
            .iter()
            .filter(|d| d.group_id == group_id)
            .cloned()
            .collect();
        out.sort_by_key(|d| d.seq);
        out
    }
}

impl ShardRecord {
    /// Return the canonical owning lane index on a node with `num_lanes` lanes.
    #[inline]
    pub fn effective_lane(&self, num_lanes: usize) -> usize {
        self.owner_lane as usize % num_lanes.max(1)
    }
}
