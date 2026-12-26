use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use morzedb_proto::{
    RpcRequest, RpcResponse, ShardRouteInfo, TableGroupInfo, MAX_ROUTES_PER_PAGE,
};

use crate::error::MorzeDbError;
use crate::transport::RpcTransport;

#[derive(Default)]
struct RouterState {
    latest_route_epoch: u64,
    group_names: HashMap<String, u64>,
    table_groups: HashMap<u64, TableGroupInfo>,
    by_shard_id: HashMap<u64, ShardRouteInfo>,
    by_group_id: HashMap<u64, BTreeMap<Vec<u8>, ShardRouteInfo>>,
}

/// Client-side shard routing cache with delta sync via `SyncRoutes`.
pub struct ShardRouter {
    anchor_addrs: Vec<String>,
    transport: Arc<dyn RpcTransport>,
    request_timeout: Duration,
    next_anchor: AtomicUsize,
    state: RwLock<RouterState>,
}

impl ShardRouter {
    pub fn new(
        anchor_addrs: Vec<String>,
        transport: Arc<dyn RpcTransport>,
        request_timeout: Duration,
    ) -> Self {
        Self {
            anchor_addrs,
            transport,
            request_timeout,
            next_anchor: AtomicUsize::new(0),
            state: RwLock::new(RouterState::default()),
        }
    }

    /// Returns the anchor addresses configured on this router.
    pub fn anchor_addrs(&self) -> &[String] {
        &self.anchor_addrs
    }

    /// Registers a mapping from table-group name to numeric `group_id`.
    pub fn register_group(&self, name: &str, group_id: u64) {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        state.group_names.insert(name.to_string(), group_id);
        state
            .group_names
            .insert(name.to_ascii_lowercase(), group_id);
    }

    /// Applies discovered table-group metadata from `SyncRoutesResponse.table_groups`.
    pub fn apply_table_groups(&self, groups: &[TableGroupInfo]) {
        if groups.is_empty() {
            return;
        }
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        for g in groups {
            let should_update = state
                .table_groups
                .get(&g.group_id)
                .is_none_or(|prev| g.schema_version >= prev.schema_version);
            if should_update {
                let new_lower = g.group_name.to_ascii_lowercase();
                if let Some(prev_name) = state
                    .table_groups
                    .get(&g.group_id)
                    .map(|p| p.group_name.clone())
                {
                    if prev_name != g.group_name
                        && state.group_names.get(&prev_name) == Some(&g.group_id)
                    {
                        state.group_names.remove(&prev_name);
                    }
                    let prev_lower = prev_name.to_ascii_lowercase();
                    if prev_lower != new_lower
                        && state.group_names.get(&prev_lower) == Some(&g.group_id)
                    {
                        state.group_names.remove(&prev_lower);
                    }
                }
                state
                    .group_names
                    .insert(g.group_name.clone(), g.group_id);
                state.group_names.insert(new_lower, g.group_id);
                state.table_groups.insert(g.group_id, g.clone());
            }
        }
    }

    /// Returns cached `TableGroupInfo` for a group name or numeric ID.
    pub fn table_group_info(&self, group: &str) -> Option<TableGroupInfo> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        let id = resolve_group_id_locked(&state, group)?;
        state.table_groups.get(&id).cloned()
    }

    /// Lists all cached `TableGroupInfo` records sorted by `group_id`.
    pub fn table_groups(&self) -> Vec<TableGroupInfo> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<TableGroupInfo> = state.table_groups.values().cloned().collect();
        out.sort_by_key(|g| g.group_id);
        out
    }

    /// Returns the highest `route_epoch` observed from route sync responses.
    pub fn latest_route_epoch(&self) -> u64 {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        state.latest_route_epoch
    }

    /// Resolves a group string (registered name or decimal `group_id`).
    pub fn resolve_group_id(&self, group: &str) -> Option<u64> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        resolve_group_id_locked(&state, group)
    }

    /// Resolves the shard owning `(group, key)`.
    pub fn resolve_key(&self, group: &str, key: &[u8]) -> Option<ShardRouteInfo> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        let group_id = resolve_group_id_locked(&state, group)?;
        let intervals = state.by_group_id.get(&group_id)?;
        let (_, route) = intervals.range(..=key.to_vec()).next_back()?;
        if route.high_key.is_empty() || key < route.high_key.as_slice() {
            Some(route.clone())
        } else {
            None
        }
    }

    /// Looks up a cached shard by `shard_id`.
    pub fn resolve_shard(&self, shard_id: u64) -> Option<ShardRouteInfo> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        state.by_shard_id.get(&shard_id).cloned()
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
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        let Some(group_id) = resolve_group_id_locked(&state, group) else {
            return Vec::new();
        };
        let Some(intervals) = state.by_group_id.get(&group_id) else {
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
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        match group {
            None => {
                let mut routes: Vec<ShardRouteInfo> =
                    state.by_shard_id.values().cloned().collect();
                routes.sort_by_key(|r| (r.group_id, r.low_key.clone(), r.shard_id));
                routes
            }
            Some(g) => {
                let Some(group_id) = resolve_group_id_locked(&state, g) else {
                    return Vec::new();
                };
                state
                    .by_group_id
                    .get(&group_id)
                    .map(|m| m.values().cloned().collect())
                    .unwrap_or_default()
            }
        }
    }

    /// Applies a batch of routes directly into the cache.
    pub fn apply_routes(&self, routes: &[ShardRouteInfo], latest_route_epoch: u64) {
        self.apply_routes_inner(routes, latest_route_epoch, true);
    }

    fn apply_routes_inner(
        &self,
        routes: &[ShardRouteInfo],
        latest_route_epoch: u64,
        advance_epoch: bool,
    ) {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        for route in routes {
            let prev = state.by_shard_id.get(&route.shard_id).cloned();
            if let Some(ref prev) = prev {
                if route.route_epoch < prev.route_epoch {
                    continue;
                }
            }

            let overlapping: Vec<(Vec<u8>, u64, u64)> = state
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
                    if let Some(old_map) = state.by_group_id.get_mut(&prev.group_id) {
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
                if let Some(group_map) = state.by_group_id.get_mut(&route.group_id) {
                    for (low_key, _, _) in &overlapping {
                        group_map.remove(low_key);
                    }
                }
                for (_, shard_id, _) in overlapping {
                    state.by_shard_id.remove(&shard_id);
                }
            }

            state
                .by_group_id
                .entry(route.group_id)
                .or_default()
                .insert(route.low_key.clone(), route.clone());
            state.by_shard_id.insert(route.shard_id, route.clone());
            if advance_epoch && route.route_epoch > state.latest_route_epoch {
                state.latest_route_epoch = route.route_epoch;
            }
        }
        if advance_epoch && latest_route_epoch > state.latest_route_epoch {
            state.latest_route_epoch = latest_route_epoch;
        }
    }

    /// Delta-syncs route metadata from anchor nodes, cycling on failure.
    pub fn refresh(&self) -> Result<u64, MorzeDbError> {
        if self.anchor_addrs.is_empty() {
            return Err(MorzeDbError::Cluster(
                "no anchor addresses configured".to_string(),
            ));
        }

        let start = self.next_anchor.fetch_add(1, Ordering::Relaxed) % self.anchor_addrs.len();
        let mut last_err = None;

        for offset in 0..self.anchor_addrs.len() {
            let addr = &self.anchor_addrs[(start + offset) % self.anchor_addrs.len()];
            match self.sync_from_anchor(addr) {
                Ok(epoch) => return Ok(epoch),
                Err(err) => last_err = Some(err),
            }
        }

        Err(last_err
            .unwrap_or_else(|| MorzeDbError::Cluster("failed to refresh routes".to_string())))
    }

    fn sync_from_anchor(&self, addr: &str) -> Result<u64, MorzeDbError> {
        let mut since = self.latest_route_epoch();
        loop {
            let req = RpcRequest::SyncRoutes {
                since_route_epoch: since,
                limit: MAX_ROUTES_PER_PAGE as u32,
            };
            let resp = self.transport.call(addr, &req, self.request_timeout)?;
            match resp {
                RpcResponse::SyncRoutes {
                    routes,
                    latest_route_epoch,
                    has_more,
                    table_groups,
                } => {
                    let prev_since = since;
                    let page_max = routes
                        .iter()
                        .map(|r| r.route_epoch)
                        .max()
                        .unwrap_or(prev_since);
                    if !has_more {
                        self.apply_table_groups(&table_groups);
                        self.apply_routes_inner(&routes, latest_route_epoch, true);
                        return Ok(self.latest_route_epoch());
                    }
                    if routes.is_empty() || page_max <= prev_since {
                        return Err(MorzeDbError::Cluster(
                            "paginated sync_routes stalled without progress".to_string(),
                        ));
                    }
                    // Only advance latest_route_epoch once the full multi-page sync completes.
                    self.apply_table_groups(&table_groups);
                    self.apply_routes_inner(&routes, 0, false);
                    since = page_max;
                }
                RpcResponse::Error(payload) => return Err(MorzeDbError::from_rpc_error(payload)),
                other => {
                    return Err(MorzeDbError::Cluster(format!(
                        "unexpected response to SyncRoutes: {other:?}"
                    )));
                }
            }
        }
    }
}

fn routes_overlap(a: &ShardRouteInfo, b: &ShardRouteInfo) -> bool {
    let a_ends_after_b_start = a.high_key.is_empty() || a.high_key.as_slice() > b.low_key.as_slice();
    let b_ends_after_a_start = b.high_key.is_empty() || b.high_key.as_slice() > a.low_key.as_slice();
    a_ends_after_b_start && b_ends_after_a_start
}

fn resolve_group_id_locked(state: &RouterState, group: &str) -> Option<u64> {
    if let Some(&id) = state.group_names.get(group) {
        return Some(id);
    }
    let lower = group.to_ascii_lowercase();
    if let Some(&id) = state.group_names.get(&lower) {
        return Some(id);
    }
    group.parse::<u64>().ok()
}
