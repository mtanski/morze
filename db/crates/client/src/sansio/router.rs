//! Pure sans-IO shard routing table (no locks, no I/O).

use std::collections::{BTreeMap, HashMap};

use morzedb_proto::{ShardRouteInfo, TableGroupInfo};

/// Single-owner shard routing table shared by the sans-IO core and the
/// thread-safe [`crate::router::ShardRouter`] wrapper.
#[derive(Debug, Default, Clone)]
pub struct RouteTable {
    latest_route_epoch: u64,
    group_names: HashMap<String, u64>,
    table_groups: HashMap<u64, TableGroupInfo>,
    by_shard_id: HashMap<u64, ShardRouteInfo>,
    by_group_id: HashMap<u64, BTreeMap<Vec<u8>, ShardRouteInfo>>,
}

impl RouteTable {
    /// Create an empty routing table.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a mapping from table-group name to numeric `group_id`.
    pub fn register_group(&mut self, name: &str, group_id: u64) {
        self.group_names.insert(name.to_string(), group_id);
        self.group_names
            .insert(name.to_ascii_lowercase(), group_id);
    }

    /// Applies discovered table-group metadata from `SyncRoutesResponse.table_groups`.
    pub fn apply_table_groups(&mut self, groups: &[TableGroupInfo]) {
        if groups.is_empty() {
            return;
        }
        for g in groups {
            let should_update = self
                .table_groups
                .get(&g.group_id)
                .is_none_or(|prev| g.schema_version >= prev.schema_version);
            if should_update {
                let new_lower = g.group_name.to_ascii_lowercase();
                if let Some(prev_name) = self
                    .table_groups
                    .get(&g.group_id)
                    .map(|p| p.group_name.clone())
                {
                    if prev_name != g.group_name
                        && self.group_names.get(&prev_name) == Some(&g.group_id)
                    {
                        self.group_names.remove(&prev_name);
                    }
                    let prev_lower = prev_name.to_ascii_lowercase();
                    if prev_lower != new_lower
                        && self.group_names.get(&prev_lower) == Some(&g.group_id)
                    {
                        self.group_names.remove(&prev_lower);
                    }
                }
                self.group_names.insert(g.group_name.clone(), g.group_id);
                self.group_names.insert(new_lower, g.group_id);
                self.table_groups.insert(g.group_id, g.clone());
            }
        }
    }

    /// Returns cached `TableGroupInfo` for a group name or numeric ID.
    pub fn table_group_info(&self, group: &str) -> Option<TableGroupInfo> {
        let id = self.resolve_group_id(group)?;
        self.table_groups.get(&id).cloned()
    }

    /// Lists all cached `TableGroupInfo` records sorted by `group_id`.
    pub fn table_groups(&self) -> Vec<TableGroupInfo> {
        let mut out: Vec<TableGroupInfo> = self.table_groups.values().cloned().collect();
        out.sort_by_key(|g| g.group_id);
        out
    }

    /// Returns the highest `route_epoch` observed from route sync responses.
    pub fn latest_route_epoch(&self) -> u64 {
        self.latest_route_epoch
    }

    /// Resolves a group string (registered name or decimal `group_id`).
    pub fn resolve_group_id(&self, group: &str) -> Option<u64> {
        if let Some(&id) = self.group_names.get(group) {
            return Some(id);
        }
        let lower = group.to_ascii_lowercase();
        if let Some(&id) = self.group_names.get(&lower) {
            return Some(id);
        }
        group.parse::<u64>().ok()
    }

    /// Resolves the shard owning `(group, key)`.
    pub fn resolve_key(&self, group: &str, key: &[u8]) -> Option<ShardRouteInfo> {
        let group_id = self.resolve_group_id(group)?;
        let intervals = self.by_group_id.get(&group_id)?;
        let (_, route) = intervals.range(..=key.to_vec()).next_back()?;
        if route.high_key.is_empty() || key < route.high_key.as_slice() {
            Some(route.clone())
        } else {
            None
        }
    }

    /// Looks up a cached shard by `shard_id`.
    pub fn resolve_shard(&self, shard_id: u64) -> Option<ShardRouteInfo> {
        self.by_shard_id.get(&shard_id).cloned()
    }

    /// Returns all cached shards overlapping `[low_key, high_key)` in key order.
    ///
    /// An empty `high_key` denotes an unbounded upper bound.
    pub fn shards_for_range(
        &self,
        group: &str,
        low_key: &[u8],
        high_key: &[u8],
    ) -> Vec<ShardRouteInfo> {
        let Some(group_id) = self.resolve_group_id(group) else {
            return Vec::new();
        };
        let Some(intervals) = self.by_group_id.get(&group_id) else {
            return Vec::new();
        };

        let mut out = Vec::new();
        for route in intervals.values() {
            let ends_after_low = route.high_key.is_empty() || route.high_key.as_slice() > low_key;
            let starts_before_high = high_key.is_empty() || route.low_key.as_slice() < high_key;
            if ends_after_low && starts_before_high {
                out.push(route.clone());
            }
        }
        out
    }

    /// Lists cached shards, optionally filtered by `group`.
    pub fn list_shards(&self, group: Option<&str>) -> Vec<ShardRouteInfo> {
        match group {
            None => {
                let mut routes: Vec<ShardRouteInfo> =
                    self.by_shard_id.values().cloned().collect();
                routes.sort_by_key(|r| (r.group_id, r.low_key.clone(), r.shard_id));
                routes
            }
            Some(g) => {
                let Some(group_id) = self.resolve_group_id(g) else {
                    return Vec::new();
                };
                self.by_group_id
                    .get(&group_id)
                    .map(|m| m.values().cloned().collect())
                    .unwrap_or_default()
            }
        }
    }

    /// Remove a cached shard entry by `shard_id` (e.g., on `NotOwner` when the
    /// new owner address is not yet known).
    pub fn invalidate_shard(&mut self, shard_id: u64) -> Option<ShardRouteInfo> {
        let removed = self.by_shard_id.remove(&shard_id)?;
        if let Some(group_map) = self.by_group_id.get_mut(&removed.group_id) {
            if group_map
                .get(&removed.low_key)
                .is_some_and(|r| r.shard_id == shard_id)
            {
                group_map.remove(&removed.low_key);
            }
        }
        Some(removed)
    }

    /// Applies a batch of routes directly into the cache.
    pub fn apply_routes(&mut self, routes: &[ShardRouteInfo], latest_route_epoch: u64) {
        self.apply_routes_inner(routes, latest_route_epoch, true);
    }

    /// Applies a batch of routes, optionally deferring `latest_route_epoch`
    /// advancement until a multi-page `SyncRoutes` finishes.
    pub fn apply_routes_inner(
        &mut self,
        routes: &[ShardRouteInfo],
        latest_route_epoch: u64,
        advance_epoch: bool,
    ) {
        for route in routes {
            let prev = self.by_shard_id.get(&route.shard_id).cloned();
            if let Some(ref prev) = prev {
                if route.route_epoch < prev.route_epoch {
                    continue;
                }
            }

            let overlapping: Vec<(Vec<u8>, u64, u64)> = self
                .by_group_id
                .get(&route.group_id)
                .map(|m| {
                    m.values()
                        .filter(|existing| {
                            existing.shard_id != route.shard_id
                                && existing.shard_id != 0
                                && route.shard_id != 0
                                && routes_overlap(existing, route)
                        })
                        .map(|existing| {
                            (
                                existing.low_key.clone(),
                                existing.shard_id,
                                existing.route_epoch,
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();

            if overlapping
                .iter()
                .any(|(_, _, epoch)| route.route_epoch < *epoch)
            {
                continue;
            }

            if let Some(prev) = prev {
                if prev.group_id != route.group_id || prev.low_key != route.low_key {
                    if let Some(old_map) = self.by_group_id.get_mut(&prev.group_id) {
                        if old_map
                            .get(&prev.low_key)
                            .is_some_and(|cur| cur.shard_id == prev.shard_id)
                        {
                            old_map.remove(&prev.low_key);
                        }
                    }
                }
            }

            if !overlapping.is_empty() {
                if let Some(group_map) = self.by_group_id.get_mut(&route.group_id) {
                    for (low_key, _, _) in &overlapping {
                        group_map.remove(low_key);
                    }
                }
                for (_, shard_id, _) in overlapping {
                    self.by_shard_id.remove(&shard_id);
                }
            }

            self.by_group_id
                .entry(route.group_id)
                .or_default()
                .insert(route.low_key.clone(), route.clone());
            self.by_shard_id.insert(route.shard_id, route.clone());
            if advance_epoch && route.route_epoch > self.latest_route_epoch {
                self.latest_route_epoch = route.route_epoch;
            }
        }
        if advance_epoch && latest_route_epoch > self.latest_route_epoch {
            self.latest_route_epoch = latest_route_epoch;
        }
    }
}

fn routes_overlap(a: &ShardRouteInfo, b: &ShardRouteInfo) -> bool {
    let a_ends_after_b_start = a.high_key.is_empty() || a.high_key.as_slice() > b.low_key.as_slice();
    let b_ends_after_a_start = b.high_key.is_empty() || b.high_key.as_slice() > a.low_key.as_slice();
    a_ends_after_b_start && b_ends_after_a_start
}
