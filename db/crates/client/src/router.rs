use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use morzedb_proto::{
    RpcRequest, RpcResponse, ShardRouteInfo, TableGroupInfo, MAX_ROUTES_PER_PAGE,
};

use crate::error::MorzeDbError;
use crate::sansio::RouteTable;
use crate::transport::RpcTransport;

/// Thread-safe client-side shard routing cache with delta sync via `SyncRoutes`.
///
/// Wraps the pure sans-IO [`RouteTable`] behind an `RwLock`.
pub struct ShardRouter {
    anchor_addrs: Vec<String>,
    transport: Arc<dyn RpcTransport>,
    request_timeout: Duration,
    next_anchor: AtomicUsize,
    table: RwLock<RouteTable>,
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
            table: RwLock::new(RouteTable::new()),
        }
    }

    /// Returns the anchor addresses configured on this router.
    pub fn anchor_addrs(&self) -> &[String] {
        &self.anchor_addrs
    }

    /// Registers a mapping from table-group name to numeric `group_id`.
    pub fn register_group(&self, name: &str, group_id: u64) {
        self.table
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .register_group(name, group_id);
    }

    /// Applies discovered table-group metadata from `SyncRoutesResponse.table_groups`.
    pub fn apply_table_groups(&self, groups: &[TableGroupInfo]) {
        self.table
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .apply_table_groups(groups);
    }

    /// Returns cached `TableGroupInfo` for a group name or numeric ID.
    pub fn table_group_info(&self, group: &str) -> Option<TableGroupInfo> {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .table_group_info(group)
    }

    /// Lists all cached `TableGroupInfo` records sorted by `group_id`.
    pub fn table_groups(&self) -> Vec<TableGroupInfo> {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .table_groups()
    }

    /// Returns the highest `route_epoch` observed from route sync responses.
    pub fn latest_route_epoch(&self) -> u64 {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .latest_route_epoch()
    }

    /// Resolves a group string (registered name or decimal `group_id`).
    pub fn resolve_group_id(&self, group: &str) -> Option<u64> {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .resolve_group_id(group)
    }

    /// Resolves the shard owning `(group, key)`.
    pub fn resolve_key(&self, group: &str, key: &[u8]) -> Option<ShardRouteInfo> {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .resolve_key(group, key)
    }

    /// Looks up a cached shard by `shard_id`.
    pub fn resolve_shard(&self, shard_id: u64) -> Option<ShardRouteInfo> {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .resolve_shard(shard_id)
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
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .shards_for_range(group, low_key, high_key)
    }

    /// Lists cached shards, optionally filtered by `group`.
    pub fn list_shards(&self, group: Option<&str>) -> Vec<ShardRouteInfo> {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .list_shards(group)
    }

    /// Applies a batch of routes directly into the cache.
    pub fn apply_routes(&self, routes: &[ShardRouteInfo], latest_route_epoch: u64) {
        self.table
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .apply_routes(routes, latest_route_epoch);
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
                        let mut table = self.table.write().unwrap_or_else(|e| e.into_inner());
                        table.apply_table_groups(&table_groups);
                        table.apply_routes_inner(&routes, latest_route_epoch, true);
                        return Ok(table.latest_route_epoch());
                    }
                    if routes.is_empty() || page_max <= prev_since {
                        return Err(MorzeDbError::Cluster(
                            "paginated sync_routes stalled without progress".to_string(),
                        ));
                    }
                    // Only advance latest_route_epoch once the full multi-page sync completes.
                    let mut table = self.table.write().unwrap_or_else(|e| e.into_inner());
                    table.apply_table_groups(&table_groups);
                    table.apply_routes_inner(&routes, 0, false);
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
