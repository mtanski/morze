//! Client-side shard routing table with lossless `(route_epoch, shard_id)` pagination.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::Bound;

use morzedb_proto::{ShardRouteInfo, TableGroupInfo};

use crate::error::DbClientError;
use crate::types::SyncRoutesPage;

/// In-memory route cache populated by `SyncRoutes` pages.
///
/// Tracks the composite `(route_epoch, shard_id)` cursor so same-epoch splits
/// and updates across multiple pages are never skipped.
#[derive(Debug, Clone, Default)]
pub struct RouteTable {
    routes: BTreeMap<u64, ShardRouteInfo>,
    group_index: BTreeMap<u64, BTreeMap<Vec<u8>, BTreeSet<u64>>>,
    table_groups: BTreeMap<u64, TableGroupInfo>,
    group_names: BTreeMap<String, u64>,
    last_route_epoch: u64,
    last_after_shard_id: u64,
    latest_route_epoch: u64,
}

impl RouteTable {
    /// Create an empty [`RouteTable`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Last applied composite cursor epoch.
    pub fn last_route_epoch(&self) -> u64 {
        self.last_route_epoch
    }

    /// Last applied composite cursor shard ID within `last_route_epoch`.
    pub fn last_after_shard_id(&self) -> u64 {
        self.last_after_shard_id
    }

    /// Current composite cursor `(route_epoch, after_shard_id)`.
    pub fn cursor(&self) -> (u64, u64) {
        (self.last_route_epoch, self.last_after_shard_id)
    }

    /// Highest `latest_route_epoch` observed from the cluster.
    pub fn latest_route_epoch(&self) -> u64 {
        self.latest_route_epoch
    }

    /// Number of cached shard route entries (including non-active entries).
    pub fn len(&self) -> usize {
        self.routes.len()
    }

    /// Returns `true` if no shard routes are cached.
    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    /// Apply one `SyncRoutes` page and advance the `(route_epoch, shard_id)` cursor.
    ///
    /// Rejects non-monotonic cursors when `page.has_more` is `true` so callers
    /// cannot loop infinitely or silently skip same-epoch shards.
    pub fn apply_sync_page(&mut self, page: SyncRoutesPage) -> Result<bool, DbClientError> {
        let prev_cursor = (self.last_route_epoch, self.last_after_shard_id);
        let next_cursor = (page.next_route_epoch, page.next_after_shard_id);

        if (page.has_more || !page.routes.is_empty()) && next_cursor <= prev_cursor {
            return Err(DbClientError::RouteSync(format!(
                "non-monotonic SyncRoutes cursor: prev=({}, {}), next=({}, {}), has_more={}, routes={}",
                prev_cursor.0,
                prev_cursor.1,
                next_cursor.0,
                next_cursor.1,
                page.has_more,
                page.routes.len()
            )));
        }

        for route in page.routes {
            self.upsert_route(route);
        }
        for group in page.table_groups {
            let new_key = group.group_name.to_ascii_lowercase();
            if let Some(prev) = self.table_groups.get(&group.group_id) {
                let old_key = prev.group_name.to_ascii_lowercase();
                if old_key != new_key
                    && self.group_names.get(&old_key) == Some(&group.group_id)
                {
                    self.group_names.remove(&old_key);
                }
            }
            self.group_names.insert(new_key, group.group_id);
            self.table_groups.insert(group.group_id, group);
        }

        self.latest_route_epoch = self.latest_route_epoch.max(page.latest_route_epoch);
        if next_cursor > prev_cursor {
            self.last_route_epoch = next_cursor.0;
            self.last_after_shard_id = next_cursor.1;
        }
        Ok(page.has_more)
    }

    fn upsert_route(&mut self, route: ShardRouteInfo) {
        if let Some(existing) = self.routes.get(&route.shard_id) {
            if route.route_epoch < existing.route_epoch {
                return;
            }
            if existing.state == "active" {
                if let Some(idx) = self.group_index.get_mut(&existing.group_id) {
                    let empty_bucket = if let Some(bucket) = idx.get_mut(&existing.low_key) {
                        bucket.remove(&existing.shard_id);
                        bucket.is_empty()
                    } else {
                        false
                    };
                    if empty_bucket {
                        idx.remove(&existing.low_key);
                    }
                    if idx.is_empty() {
                        self.group_index.remove(&existing.group_id);
                    }
                }
            }
        }
        if route.state == "active" {
            self.group_index
                .entry(route.group_id)
                .or_default()
                .entry(route.low_key.clone())
                .or_default()
                .insert(route.shard_id);
        }
        self.routes.insert(route.shard_id, route);
    }

    /// Look up the active shard covering `key` within `group_id`.
    pub fn route_for_key(&self, group_id: u64, key: &[u8]) -> Option<&ShardRouteInfo> {
        let idx = self.group_index.get(&group_id)?;
        for (_low, sids) in idx.range::<[u8], _>((Bound::Unbounded, Bound::Included(key))).rev() {
            for &shard_id in sids {
                let Some(route) = self.routes.get(&shard_id) else {
                    continue;
                };
                if route.state != "active" {
                    continue;
                }
                if key < route.low_key.as_slice() {
                    continue;
                }
                if !route.high_key.is_empty() && key >= route.high_key.as_slice() {
                    continue;
                }
                return Some(route);
            }
        }
        None
    }

    /// Look up a cached shard route directly by `shard_id`.
    pub fn route_for_shard(&self, shard_id: u64) -> Option<&ShardRouteInfo> {
        self.routes.get(&shard_id)
    }

    /// Look up a table group by name (ASCII case-insensitive).
    pub fn group_by_name(&self, name: &str) -> Option<&TableGroupInfo> {
        let gid = self.group_names.get(&name.to_ascii_lowercase())?;
        self.table_groups.get(gid)
    }

    /// Return all cached shard routes ordered by `shard_id`.
    pub fn all_routes(&self) -> Vec<&ShardRouteInfo> {
        self.routes.values().collect()
    }

    /// Return all active shard routes belonging to `group_id` ordered by `(low_key, shard_id)`.
    pub fn group_routes(&self, group_id: u64) -> Vec<&ShardRouteInfo> {
        let Some(idx) = self.group_index.get(&group_id) else {
            return Vec::new();
        };
        idx.values()
            .flat_map(|bucket| bucket.iter())
            .filter_map(|sid| self.routes.get(sid))
            .filter(|r| r.state == "active")
            .collect()
    }

    pub(crate) fn candidate_addrs(&self, seed_addrs: &[SocketAddr]) -> Vec<SocketAddr> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for &addr in seed_addrs {
            if seen.insert(addr) {
                out.push(addr);
            }
        }
        for route in self.routes.values() {
            if let Ok(addr) = route.owner_addr.parse::<SocketAddr>() {
                if seen.insert(addr) {
                    out.push(addr);
                }
            }
        }
        out
    }

    pub(crate) fn peer_for_shard(
        &self,
        seed_addrs: &[SocketAddr],
        shard_id: u64,
    ) -> Result<SocketAddr, DbClientError> {
        if let Some(route) = self.route_for_shard(shard_id) {
            if !route.owner_addr.is_empty() {
                if let Ok(addr) = route.owner_addr.parse::<SocketAddr>() {
                    return Ok(addr);
                }
            }
        }
        seed_addrs.first().copied().ok_or_else(|| {
            DbClientError::RouteSync(format!(
                "no route or seed address available for shard {shard_id}"
            ))
        })
    }

    pub(crate) fn route_epoch_for_shard(&self, shard_id: u64) -> u64 {
        self.route_for_shard(shard_id)
            .map(|r| r.route_epoch)
            .unwrap_or(0)
    }
}
