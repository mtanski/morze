use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morze_cnode_client::CnodeClient;
use morze_cnode_proto::wire::AnchorPeer;
use morzedb_proto::{
    BatchStmt, BatchStmtResult, KvPair, OutboxWatermark, RpcRequest, RpcResponse, SavepointOp,
    ShardRouteInfo, SqlValue, MAX_ROWS_PER_PAGE,
};

use crate::error::MorzeDbError;
use crate::router::ShardRouter;
use crate::transport::{ClusterHealth, RpcTransport, TcpTransport};
use crate::types::{encode_partition_key, FromRow, Row};

const MAX_TENANT_ID_LEN: usize = 128;

fn validate_tenant_id(tenant_id: &str) -> Result<(), MorzeDbError> {
    if tenant_id.is_empty() {
        return Err(MorzeDbError::InvalidArgument(
            "tenant_id must not be empty".to_string(),
        ));
    }
    if tenant_id.len() > MAX_TENANT_ID_LEN {
        return Err(MorzeDbError::InvalidArgument(format!(
            "tenant_id length {} exceeds max {MAX_TENANT_ID_LEN}",
            tenant_id.len()
        )));
    }
    if !tenant_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(MorzeDbError::InvalidArgument(format!(
            "invalid tenant_id '{tenant_id}': only ASCII alphanumeric, '-', and '_' are allowed"
        )));
    }
    Ok(())
}

fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

/// Result returned by `PartitionHandle::exec_batch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecBatchResult {
    pub results: Vec<BatchStmtResult>,
    pub tx_seq: u64,
}

/// Result returned by `MorzeDb::query_outbox`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryOutboxResult {
    pub pending_count: u64,
    pub max_outbox_seq: u64,
    pub watermarks: Vec<OutboxWatermark>,
}

/// Result returned by `MorzeDb::drain_node`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainResult {
    pub drained_shards: u32,
    pub ok: bool,
}

/// Result returned by `MorzeDb::compact_shard_with_options`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactResult {
    pub files_compacted: u64,
    pub bytes_rewritten: u64,
}

/// Configuration for `MorzeDb` clients.
#[derive(Clone)]
pub struct ClientConfig {
    pub anchor_addrs: Vec<String>,
    pub request_timeout: Duration,
    pub max_retries: usize,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub auth_token: Option<Vec<u8>>,
}

impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig")
            .field("anchor_addrs", &self.anchor_addrs)
            .field("request_timeout", &self.request_timeout)
            .field("max_retries", &self.max_retries)
            .field("initial_backoff", &self.initial_backoff)
            .field("max_backoff", &self.max_backoff)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl ClientConfig {
    /// Creates a new `ClientConfig` with the given anchor addresses and default settings.
    pub fn new(anchors: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            anchor_addrs: anchors.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }

    /// Sets the per-request RPC timeout.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Sets the maximum retry attempts for retryable errors.
    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Sets the optional authentication token.
    pub fn with_auth_token(mut self, token: Vec<u8>) -> Self {
        self.auth_token = Some(token);
        self
    }
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            anchor_addrs: Vec::new(),
            request_timeout: Duration::from_secs(30),
            max_retries: 5,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(500),
            auth_token: None,
        }
    }
}

/// Reusable handle for a prepared SQL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedStmt {
    sql: String,
}

impl PreparedStmt {
    pub fn sql(&self) -> &str {
        &self.sql
    }
}

/// Synchronous `morzedb` client with route caching and idempotent retries.
pub struct MorzeDb {
    config: ClientConfig,
    transport: Arc<dyn RpcTransport>,
    router: ShardRouter,
    next_request_id: AtomicU64,
    jitter_state: AtomicU64,
}

impl MorzeDb {
    /// Connects using `TcpTransport` and performs an initial route sync.
    pub fn connect(config: ClientConfig) -> Result<Self, MorzeDbError> {
        if config.anchor_addrs.is_empty() {
            return Err(MorzeDbError::InvalidArgument(
                "anchor_addrs must not be empty".to_string(),
            ));
        }
        let transport: Arc<dyn RpcTransport> =
            Arc::new(TcpTransport::new().with_auth_token(config.auth_token.clone()));
        Self::with_transport(config, transport)
    }

    /// Discovers live `dbnode` anchors from a `cnode` cluster for `tenant_id`
    /// (`morzedb/<tenant_id>/lease/shard0` and `morzedb/<tenant_id>/lease/dbnode/`),
    /// merges them into `cfg.anchor_addrs` (with the `shard0` owner first), and
    /// connects via [`Self::connect`].
    ///
    /// Lease liveness is checked against the local wall clock (`lease_until_ms > now`),
    /// so client and cluster clocks should be kept reasonably synchronized (e.g. via NTP).
    pub fn connect_via_cnode_anchor(
        peers: Vec<AnchorPeer>,
        tenant_id: &str,
        mut cfg: ClientConfig,
    ) -> Result<Self, MorzeDbError> {
        validate_tenant_id(tenant_id)?;
        if peers.is_empty() {
            return Err(MorzeDbError::InvalidArgument(
                "cnode anchor peers must not be empty".to_string(),
            ));
        }

        let mut addrs = Vec::with_capacity(peers.len());
        let mut seen_ids = BTreeSet::new();
        for peer in &peers {
            if peer.id == 0 {
                return Err(MorzeDbError::InvalidArgument(
                    "cnode AnchorPeer id must be > 0".to_string(),
                ));
            }
            if !seen_ids.insert(peer.id) {
                return Err(MorzeDbError::InvalidArgument(format!(
                    "duplicate cnode AnchorPeer id {}",
                    peer.id
                )));
            }
            let addr: SocketAddr = peer.addr.parse().map_err(|e| {
                MorzeDbError::InvalidArgument(format!(
                    "invalid cnode AnchorPeer addr '{}': {e}",
                    peer.addr
                ))
            })?;
            addrs.push(addr);
        }

        let mut cnode = CnodeClient::from_peers(addrs)
            .map_err(|e| MorzeDbError::Cluster(format!("failed to connect to cnode: {e}")))?;

        let now = wall_now_ms();
        let mut discovered: Vec<String> = Vec::new();
        let mut seen_addrs: BTreeSet<String> = BTreeSet::new();
        let mut expired_count: usize = 0;
        let mut rpc_errors: usize = 0;
        let mut last_rpc_err: Option<String> = None;

        // Check shard0 leader lease first so its owner is placed at index 0.
        let shard0_lkey = format!("morzedb/{tenant_id}/lease/shard0");
        let shard0_akey = format!("morzedb/{tenant_id}/lease/shard0/addr");
        match cnode.lease_get(&shard0_lkey) {
            Ok(Some(rec)) => {
                if rec.owner.is_some() {
                    if rec.lease_until_ms > now {
                        match cnode.kv_get(&shard0_akey) {
                            Ok(Some(entry)) => {
                                if let Ok(addr_str) = String::from_utf8(entry.value) {
                                    let trimmed = addr_str.trim();
                                    if !trimmed.is_empty()
                                        && seen_addrs.insert(trimmed.to_string())
                                    {
                                        discovered.push(trimmed.to_string());
                                    }
                                }
                            }
                            Ok(None) => {}
                            Err(e) => {
                                rpc_errors += 1;
                                last_rpc_err = Some(format!("kv_get({shard0_akey}): {e}"));
                            }
                        }
                    } else {
                        expired_count += 1;
                    }
                }
            }
            Ok(None) => {}
            Err(e) => {
                rpc_errors += 1;
                last_rpc_err = Some(format!("lease_get({shard0_lkey}): {e}"));
            }
        }

        // List all live host leases under morzedb/<tenant_id>/lease/dbnode/.
        let prefix = format!("morzedb/{tenant_id}/lease/dbnode/");
        let records = cnode.lease_list(&prefix).map_err(|e| {
            MorzeDbError::Cluster(format!("failed to list dbnode leases from cnode: {e}"))
        })?;
        for (key, rec) in records {
            let Some(suffix) = key.strip_prefix(&prefix) else {
                continue;
            };
            let Ok(node_id) = suffix.parse::<u64>() else {
                continue;
            };
            if rec.owner.is_none() {
                continue;
            }
            if rec.lease_until_ms <= now {
                expired_count += 1;
                continue;
            }
            let akey = format!("morzedb/{tenant_id}/lease/dbnode/{node_id}/addr");
            match cnode.kv_get(&akey) {
                Ok(Some(entry)) => {
                    if let Ok(addr_str) = String::from_utf8(entry.value) {
                        let trimmed = addr_str.trim();
                        if !trimmed.is_empty() && seen_addrs.insert(trimmed.to_string()) {
                            discovered.push(trimmed.to_string());
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    rpc_errors += 1;
                    last_rpc_err = Some(format!("kv_get({akey}): {e}"));
                }
            }
        }

        if discovered.is_empty() {
            let mut msg = if expired_count > 0 {
                format!(
                    "no live dbnode anchors found in cnode for tenant '{tenant_id}' (skipped {expired_count} expired leases; verify client clock sync)"
                )
            } else {
                format!("no live dbnode anchors found in cnode for tenant '{tenant_id}'")
            };
            if rpc_errors > 0 {
                if let Some(last) = last_rpc_err {
                    msg.push_str(&format!(" ({rpc_errors} cnode RPC error(s); last: {last})"));
                } else {
                    msg.push_str(&format!(" ({rpc_errors} cnode RPC error(s))"));
                }
            }
            return Err(MorzeDbError::Cluster(msg));
        }

        // Append any caller-supplied anchors that were not already discovered.
        for addr in cfg.anchor_addrs {
            let trimmed = addr.trim();
            if !trimmed.is_empty() && seen_addrs.insert(trimmed.to_string()) {
                discovered.push(trimmed.to_string());
            }
        }
        cfg.anchor_addrs = discovered;
        Self::connect(cfg)
    }

    /// Creates a client backed by a caller-supplied `RpcTransport`.
    pub fn with_transport(
        config: ClientConfig,
        transport: Arc<dyn RpcTransport>,
    ) -> Result<Self, MorzeDbError> {
        let router = ShardRouter::new(
            config.anchor_addrs.clone(),
            Arc::clone(&transport),
            config.request_timeout,
        );
        let db = Self {
            config,
            transport,
            router,
            next_request_id: AtomicU64::new(crate::initial_request_id_seed()),
            jitter_state: AtomicU64::new(crate::initial_request_id_seed()),
        };
        if !db.config.anchor_addrs.is_empty() {
            db.router.refresh()?;
        }
        Ok(db)
    }

    /// Returns a reference to the client's `ShardRouter`.
    pub fn router(&self) -> &ShardRouter {
        &self.router
    }

    /// Registers a mapping from table-group name to `group_id`.
    pub fn register_group(&self, name: &str, group_id: u64) {
        self.router.register_group(name, group_id);
    }

    /// Begins an interactive single-shard transaction on the shard owning `(group, key)`.
    pub fn begin_tx(
        &self,
        group: &str,
        key: &[u8],
        ttl: Duration,
    ) -> Result<InteractiveTx<'_>, MorzeDbError> {
        let ttl_ms = u64::try_from(ttl.as_millis().max(1)).unwrap_or(u64::MAX);
        let (route, tx_id, expires_at_ms) = self.retry_with_refresh(|| {
            let route = self.resolve_route_with_refresh(group, key)?;
            let req = RpcRequest::TxBegin {
                shard_id: route.shard_id,
                route_epoch: route.route_epoch,
                ttl_ms,
            };
            let resp = self.transport.call_lane(
                &route.owner_addr,
                route.owner_lane,
                &req,
                self.config.request_timeout,
            )?;
            match resp {
                RpcResponse::TxBegin {
                    tx_id,
                    expires_at_ms,
                } => Ok((route, tx_id, expires_at_ms)),
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to TxBegin: {other:?}"
                ))),
            }
        })?;

        Ok(InteractiveTx {
            db: self,
            shard_id: route.shard_id,
            owner_addr: route.owner_addr,
            owner_lane: route.owner_lane,
            tx_id,
            expires_at_ms,
            finished: false,
        })
    }

    /// Returns a handle scoped to the shard owning `(group, key)`.
    pub fn partition<'a>(&'a self, group: &'a str, key: &'a [u8]) -> PartitionHandle<'a> {
        PartitionHandle {
            db: self,
            group,
            key: Cow::Borrowed(key),
        }
    }

    /// Returns a handle scoped to the shard owning `(group, values)`, encoding
    /// `values` with the exact ascending memcomparable format used by `morzedb`.
    pub fn partition_typed<'a>(
        &'a self,
        group: &'a str,
        values: &[SqlValue],
    ) -> Result<PartitionHandle<'a>, MorzeDbError> {
        let key = encode_partition_key(values)?;
        Ok(PartitionHandle {
            db: self,
            group,
            key: Cow::Owned(key),
        })
    }

    /// Prepares a SQL statement handle for reuse on partition handles.
    pub fn prepare(&self, sql: &str) -> Result<PreparedStmt, MorzeDbError> {
        if sql.trim().is_empty() {
            return Err(MorzeDbError::InvalidArgument(
                "SQL statement must not be empty".to_string(),
            ));
        }
        Ok(PreparedStmt {
            sql: sql.to_string(),
        })
    }

    /// Streams raw KV pairs across `[low_key, high_key)`, stitching across
    /// shard boundaries and re-resolving routes cleanly on mid-scan splits.
    pub fn scan_range<'a>(
        &'a self,
        group: &'a str,
        cf_id: u32,
        low_key: &'a [u8],
        high_key: &'a [u8],
        page_size: u32,
    ) -> RangeScanIter<'a> {
        RangeScanIter {
            db: self,
            group,
            cf_id,
            cursor: low_key.to_vec(),
            high_key: high_key.to_vec(),
            page_size: page_size.max(1),
            buffer: VecDeque::new(),
            last_key: None,
            done: false,
        }
    }

    /// Streams distinct prefixes of length `prefix_len` starting at `start_key`.
    pub fn skip_scan_prefixes<'a>(
        &'a self,
        group: &'a str,
        cf_id: u32,
        prefix_len: u32,
        start_key: &'a [u8],
        limit: u32,
    ) -> SkipScanIter<'a> {
        SkipScanIter {
            db: self,
            group,
            cf_id,
            prefix_len,
            cursor: start_key.to_vec(),
            remaining: limit,
            buffer: VecDeque::new(),
            last_prefix: None,
            done: limit == 0,
        }
    }

    /// Executes a SQL query against each key's owning partition concurrently
    /// across distinct owner hosts while preserving input key ordering.
    pub fn fan_out_partitions(
        &self,
        group: &str,
        keys: &[&[u8]],
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<Result<Vec<Row>, MorzeDbError>>, MorzeDbError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut results: Vec<Option<Result<Vec<Row>, MorzeDbError>>> =
            (0..keys.len()).map(|_| None).collect();
        let mut by_owner: BTreeMap<String, Vec<(usize, &[u8])>> = BTreeMap::new();

        for (idx, &key) in keys.iter().enumerate() {
            match self.resolve_route_with_refresh(group, key) {
                Ok(route) => {
                    by_owner
                        .entry(route.owner_addr)
                        .or_default()
                        .push((idx, key));
                }
                Err(err) => {
                    results[idx] = Some(Err(err));
                }
            }
        }

        if by_owner.len() <= 1 {
            for (_addr, group_keys) in by_owner {
                for (idx, key) in group_keys {
                    results[idx] = Some(self.partition(group, key).query(sql, params.clone()));
                }
            }
        } else {
            let chunk_results: Vec<Vec<(usize, Result<Vec<Row>, MorzeDbError>)>> =
                thread::scope(|scope| {
                    let handles: Vec<_> = by_owner
                        .into_values()
                        .map(|group_keys| {
                            let params = &params;
                            scope.spawn(move || {
                                let mut local = Vec::with_capacity(group_keys.len());
                                for (idx, key) in group_keys {
                                    let res = std::panic::catch_unwind(
                                        std::panic::AssertUnwindSafe(|| {
                                            self.partition(group, key).query(sql, params.clone())
                                        }),
                                    )
                                    .unwrap_or_else(|_| {
                                        Err(MorzeDbError::Cluster(
                                            "fan_out worker panicked".to_string(),
                                        ))
                                    });
                                    local.push((idx, res));
                                }
                                local
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| {
                            h.join().unwrap_or_else(|_| Vec::new())
                        })
                        .collect()
                });

            for batch in chunk_results {
                for (idx, res) in batch {
                    results[idx] = Some(res);
                }
            }
        }

        Ok(results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(MorzeDbError::Cluster("fan_out worker panicked".to_string()))))
            .collect())
    }

    /// Executes a DDL statement on an anchor node, returning the schema version.
    pub fn exec_ddl(&self, ddl_sql: &str) -> Result<u64, MorzeDbError> {
        let request_id = self.alloc_request_id();
        let req = RpcRequest::Ddl {
            group_name: String::new(),
            ddl_sql: ddl_sql.to_string(),
            request_id,
        };
        let resp = self.call_any_anchor(&req)?;
        match resp {
            RpcResponse::Ddl { schema_version } => Ok(schema_version),
            RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected response to Ddl: {other:?}"
            ))),
        }
    }

    /// Lists table groups from `sys_table_groups` via shard 0.
    pub fn list_table_groups(&self) -> Result<Vec<Row>, MorzeDbError> {
        let mut cursor = Vec::new();
        let mut out = Vec::new();
        loop {
            let (cols, rows, next_cursor, has_more) = self.retry_with_refresh(|| {
                let (addr, route_epoch, owner_lane) = self.resolve_shard0_target()?;
                let req = RpcRequest::Query {
                    shard_id: 0,
                    route_epoch,
                    sql: "SELECT * FROM sys_table_groups".to_string(),
                    params: Vec::new(),
                    limit: MAX_ROWS_PER_PAGE as u32,
                    cursor: cursor.clone(),
                };
                let resp = self.transport.call_lane(
                    &addr,
                    owner_lane,
                    &req,
                    self.config.request_timeout,
                )?;
                match resp {
                    RpcResponse::Query {
                        columns,
                        rows,
                        next_cursor,
                        has_more,
                    } => Ok((columns, rows, next_cursor, has_more)),
                    RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                    other => Err(MorzeDbError::Cluster(format!(
                        "unexpected response to list_table_groups: {other:?}"
                    ))),
                }
            })?;
            out.extend(rows_from_response(cols, rows));
            if !has_more || next_cursor.is_empty() || next_cursor == cursor {
                break;
            }
            cursor = next_cursor;
        }
        Ok(out)
    }

    /// Returns the DDL / description text for a named table group if it exists.
    pub fn describe_table_group(&self, name: &str) -> Result<Option<String>, MorzeDbError> {
        let (cols, rows) = self.retry_with_refresh(|| {
            let (addr, route_epoch, owner_lane) = self.resolve_shard0_target()?;
            let req = RpcRequest::Query {
                shard_id: 0,
                route_epoch,
                sql: "SELECT ddl_sql FROM sys_table_groups WHERE group_name = ?1".to_string(),
                params: vec![SqlValue::Text(name.to_string())],
                limit: 1,
                cursor: Vec::new(),
            };
            let resp = self.transport.call_lane(
                &addr,
                owner_lane,
                &req,
                self.config.request_timeout,
            )?;
            match resp {
                RpcResponse::Query { columns, rows, .. } => Ok((columns, rows)),
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to describe_table_group: {other:?}"
                ))),
            }
        })?;
        let Some(row) = rows_from_response(cols, rows).into_iter().next() else {
            return Ok(None);
        };
        if row.is_empty() {
            Ok(None)
        } else {
            Ok(Some(row.get::<String>(0)?))
        }
    }

    /// Refreshes and lists cached shard routes, optionally filtered by group.
    pub fn list_shards(&self, group: Option<&str>) -> Result<Vec<ShardRouteInfo>, MorzeDbError> {
        if !self.config.anchor_addrs.is_empty() {
            let _ = self.router.refresh();
        }
        Ok(self.router.list_shards(group))
    }

    /// Resolves and returns the shard route for `(group, key)`.
    pub fn explain_route(&self, group: &str, key: &[u8]) -> Result<ShardRouteInfo, MorzeDbError> {
        self.resolve_route_with_refresh(group, key)
    }

    /// Requests a manual split of `shard_id` at `split_key`.
    /// Returns `(left_shard_id, right_shard_id, route_epoch)`.
    pub fn split_shard(
        &self,
        shard_id: u64,
        split_key: &[u8],
    ) -> Result<(u64, u64, u64), MorzeDbError> {
        let request_id = self.alloc_request_id();
        self.retry_with_refresh(|| {
            let (addr, owner_lane) = self.resolve_shard_target(shard_id)?;
            let req = RpcRequest::Split {
                shard_id,
                split_key: split_key.to_vec(),
                request_id,
            };
            let resp = self.transport.call_lane(
                &addr,
                owner_lane,
                &req,
                self.config.request_timeout,
            )?;
            match resp {
                RpcResponse::Split {
                    left_shard_id,
                    right_shard_id,
                    route_epoch,
                } => Ok((left_shard_id, right_shard_id, route_epoch)),
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to Split: {other:?}"
                ))),
            }
        })
    }

    /// Requests compaction of `shard_id`, returning `(files_compacted, bytes_rewritten)`.
    pub fn compact_shard(
        &self,
        shard_id: u64,
        cf_id: Option<u32>,
        rewrite_clamped: bool,
    ) -> Result<(u64, u64), MorzeDbError> {
        let res = self.compact_shard_with_options(shard_id, cf_id, false, rewrite_clamped)?;
        Ok((res.files_compacted, res.bytes_rewritten))
    }

    /// Requests compaction of `shard_id` with full options including `major`.
    pub fn compact_shard_with_options(
        &self,
        shard_id: u64,
        cf_id: Option<u32>,
        major: bool,
        force_rewrite_clamped: bool,
    ) -> Result<CompactResult, MorzeDbError> {
        self.retry_with_refresh(|| {
            let (addr, owner_lane) = self.resolve_shard_target(shard_id)?;
            let req = RpcRequest::Compact {
                shard_id,
                cf_id,
                force_rewrite_clamped,
                major,
            };
            let resp = self.transport.call_lane(
                &addr,
                owner_lane,
                &req,
                self.config.request_timeout,
            )?;
            match resp {
                RpcResponse::Compact {
                    files_compacted,
                    bytes_rewritten,
                } => Ok(CompactResult {
                    files_compacted,
                    bytes_rewritten,
                }),
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to Compact: {other:?}"
                ))),
            }
        })
    }

    /// Queries outbox pending count and watermarks for `shard_id`.
    pub fn query_outbox(
        &self,
        shard_id: u64,
        limit: u32,
    ) -> Result<QueryOutboxResult, MorzeDbError> {
        self.retry_with_refresh(|| {
            let (addr, owner_lane) = self.resolve_shard_target(shard_id)?;
            let req = RpcRequest::QueryOutbox { shard_id, limit };
            let resp = self.transport.call_lane(
                &addr,
                owner_lane,
                &req,
                self.config.request_timeout,
            )?;
            match resp {
                RpcResponse::QueryOutbox {
                    pending_count,
                    max_outbox_seq,
                    watermarks,
                } => Ok(QueryOutboxResult {
                    pending_count,
                    max_outbox_seq,
                    watermarks,
                }),
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to QueryOutbox: {other:?}"
                ))),
            }
        })
    }

    /// Requests a graceful drain of all shards hosted by `addr`.
    pub fn drain_node(&self, addr: &str, timeout_ms: u64) -> Result<DrainResult, MorzeDbError> {
        let req = RpcRequest::Drain { timeout_ms };
        let resp = self
            .transport
            .call(addr, &req, self.config.request_timeout)?;
        match resp {
            RpcResponse::Drain { drained_shards, ok } => Ok(DrainResult { drained_shards, ok }),
            RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected response to Drain: {other:?}"
            ))),
        }
    }

    /// Requests a graceful drain of all shards hosted by `addr` using a `Duration` timeout.
    pub fn drain_node_for(&self, addr: &str, timeout: Duration) -> Result<DrainResult, MorzeDbError> {
        let timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self.drain_node(addr, timeout_ms)
    }

    /// Queries the health endpoint of a specific node address.
    pub fn cluster_health(&self, addr: &str) -> Result<ClusterHealth, MorzeDbError> {
        let resp = self
            .transport
            .call(addr, &RpcRequest::Health, self.config.request_timeout)?;
        match resp {
            RpcResponse::Health {
                node_id,
                shard_count,
                uptime_ms,
                status,
            } => Ok(ClusterHealth {
                node_id,
                shard_count,
                uptime_ms,
                status,
            }),
            RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected response to Health: {other:?}"
            ))),
        }
    }

    /// Issues a temporary pin lease on `addr`, returning `expires_at_ms`.
    pub fn temp_pin(
        &self,
        addr: &str,
        target_hash: &[u8],
        ttl_ms: u64,
    ) -> Result<u64, MorzeDbError> {
        let request_id = self.alloc_request_id();
        let req = RpcRequest::TempPin {
            target_hash: target_hash.to_vec(),
            ttl_ms,
            request_id,
        };
        let resp = self
            .transport
            .call(addr, &req, self.config.request_timeout)?;
        match resp {
            RpcResponse::TempPin { expires_at_ms } => Ok(expires_at_ms),
            RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected response to TempPin: {other:?}"
            ))),
        }
    }

    /// Issues a temporary pin lease on `addr` using a `Duration` TTL, returning `expires_at_ms`.
    pub fn temp_pin_for(
        &self,
        addr: &str,
        target_hash: &[u8],
        ttl: Duration,
    ) -> Result<u64, MorzeDbError> {
        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        self.temp_pin(addr, target_hash, ttl_ms)
    }

    pub(crate) fn alloc_request_id(&self) -> u64 {
        loop {
            let id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    /// Capped timeout for best-effort rollback RPCs on failed transaction steps
    /// so transient errors fail over promptly instead of stalling for the full
    /// `request_timeout`.
    pub(crate) fn tx_fast_rollback_timeout(&self) -> Duration {
        self.config.request_timeout.min(Duration::from_secs(2))
    }

    fn resolve_route_with_refresh(
        &self,
        group: &str,
        key: &[u8],
    ) -> Result<ShardRouteInfo, MorzeDbError> {
        if let Some(route) = self.router.resolve_key(group, key) {
            return Ok(route);
        }
        if !self.config.anchor_addrs.is_empty() {
            let _ = self.router.refresh();
        }
        self.router
            .resolve_key(group, key)
            .ok_or_else(|| MorzeDbError::NoRoute {
                group: group.to_string(),
                key: key.to_vec(),
            })
    }

    fn resolve_shard0_target(&self) -> Result<(String, u64, u16), MorzeDbError> {
        if let Some(route) = self.router.resolve_shard(0) {
            return Ok((route.owner_addr, route.route_epoch, route.owner_lane));
        }
        if !self.config.anchor_addrs.is_empty() {
            let _ = self.router.refresh();
            if let Some(route) = self.router.resolve_shard(0) {
                return Ok((route.owner_addr, route.route_epoch, route.owner_lane));
            }
            return Ok((self.config.anchor_addrs[0].clone(), 0, 0));
        }
        Err(MorzeDbError::Cluster(
            "no anchor addresses configured".to_string(),
        ))
    }

    fn resolve_shard_target(&self, shard_id: u64) -> Result<(String, u16), MorzeDbError> {
        if let Some(route) = self.router.resolve_shard(shard_id) {
            return Ok((route.owner_addr, route.owner_lane));
        }
        if !self.config.anchor_addrs.is_empty() {
            let _ = self.router.refresh();
            if let Some(route) = self.router.resolve_shard(shard_id) {
                return Ok((route.owner_addr, route.owner_lane));
            }
            return Ok((self.config.anchor_addrs[0].clone(), 0));
        }
        Err(MorzeDbError::Cluster(format!(
            "no route for shard_id={shard_id}"
        )))
    }

    fn call_any_anchor(&self, req: &RpcRequest) -> Result<RpcResponse, MorzeDbError> {
        if self.config.anchor_addrs.is_empty() {
            return Err(MorzeDbError::Cluster(
                "no anchor addresses configured".to_string(),
            ));
        }
        let mut last_err = None;
        for addr in &self.config.anchor_addrs {
            match self
                .transport
                .call(addr, req, self.config.request_timeout)
            {
                Ok(resp) => return Ok(resp),
                Err(err) => {
                    let retry = err.is_retryable();
                    last_err = Some(err);
                    if !retry {
                        break;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| MorzeDbError::Cluster("no anchor responded".to_string())))
    }

    fn retry_with_refresh<F, R>(&self, mut op: F) -> Result<R, MorzeDbError>
    where
        F: FnMut() -> Result<R, MorzeDbError>,
    {
        let mut attempt = 0usize;
        loop {
            match op() {
                Ok(val) => return Ok(val),
                Err(err) => {
                    if !err.is_retryable() || attempt >= self.config.max_retries {
                        return Err(err);
                    }
                    if err.needs_route_refresh() && !self.config.anchor_addrs.is_empty() {
                        let _ = self.router.refresh();
                    }
                    let delay = self.backoff_delay(attempt);
                    if !delay.is_zero() {
                        thread::sleep(delay);
                    }
                    attempt += 1;
                }
            }
        }
    }

    fn backoff_delay(&self, attempt: usize) -> Duration {
        if self.config.initial_backoff.is_zero() || self.config.max_backoff.is_zero() {
            return Duration::ZERO;
        }
        let shift = attempt.min(16) as u32;
        let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
        let base = self
            .config
            .initial_backoff
            .saturating_mul(factor)
            .min(self.config.max_backoff);

        let mut state = self.jitter_state.load(Ordering::Relaxed);
        let x = loop {
            let mut next = if state == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                state
            };
            next ^= next << 13;
            next ^= next >> 7;
            next ^= next << 17;
            match self.jitter_state.compare_exchange_weak(
                state,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break next,
                Err(actual) => state = actual,
            }
        };

        let base_nanos = base.as_nanos() as u64;
        let half = base_nanos / 2;
        let jitter = if half == 0 { 0 } else { x % (half + 1) };
        Duration::from_nanos(half + jitter)
    }
}

/// Handle scoped to a single partition key within a table group.
pub struct PartitionHandle<'a> {
    db: &'a MorzeDb,
    group: &'a str,
    key: Cow<'a, [u8]>,
}

impl<'a> PartitionHandle<'a> {
    /// Returns the cached `owner_lane` for the shard owning `(group, key)`, if present.
    pub fn owner_lane(&self) -> Option<u16> {
        self.db
            .router
            .resolve_key(self.group, self.key.as_ref())
            .map(|r| r.owner_lane)
    }

    /// Executes a write/DML statement with an idempotent `request_id` preserved across retries.
    pub fn exec(&self, sql: &str, params: Vec<SqlValue>) -> Result<u64, MorzeDbError> {
        let request_id = self.db.alloc_request_id();
        self.db.retry_with_refresh(|| {
            let route = self
                .db
                .resolve_route_with_refresh(self.group, self.key.as_ref())?;
            let req = RpcRequest::Exec {
                shard_id: route.shard_id,
                route_epoch: route.route_epoch,
                request_id,
                sql: sql.to_string(),
                params: params.clone(),
            };
            let resp = self.db.transport.call_lane(
                &route.owner_addr,
                route.owner_lane,
                &req,
                self.db.config.request_timeout,
            )?;
            match resp {
                RpcResponse::Exec { rows_affected, .. } => Ok(rows_affected),
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to Exec: {other:?}"
                ))),
            }
        })
    }

    /// Executes a query statement, paginating automatically through all result rows.
    pub fn query(&self, sql: &str, params: Vec<SqlValue>) -> Result<Vec<Row>, MorzeDbError> {
        let mut cursor = Vec::new();
        let mut out = Vec::new();
        loop {
            let (cols, rows, next_cursor, has_more) = self.db.retry_with_refresh(|| {
                let route = self
                    .db
                    .resolve_route_with_refresh(self.group, self.key.as_ref())?;
                let req = RpcRequest::Query {
                    shard_id: route.shard_id,
                    route_epoch: route.route_epoch,
                    sql: sql.to_string(),
                    params: params.clone(),
                    limit: MAX_ROWS_PER_PAGE as u32,
                    cursor: cursor.clone(),
                };
                let resp = self.db.transport.call_lane(
                    &route.owner_addr,
                    route.owner_lane,
                    &req,
                    self.db.config.request_timeout,
                )?;
                match resp {
                    RpcResponse::Query {
                        columns,
                        rows,
                        next_cursor,
                        has_more,
                    } => Ok((columns, rows, next_cursor, has_more)),
                    RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                    other => Err(MorzeDbError::Cluster(format!(
                        "unexpected response to Query: {other:?}"
                    ))),
                }
            })?;

            out.extend(rows_from_response(cols, rows));
            if !has_more || next_cursor.is_empty() || next_cursor == cursor {
                break;
            }
            cursor = next_cursor;
        }
        Ok(out)
    }

    /// Executes a query and converts each row via `FromRow`.
    pub fn query_as<T: FromRow>(
        &self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<T>, MorzeDbError> {
        let rows = self.query(sql, params)?;
        rows.iter().map(T::from_row).collect()
    }

    /// Executes a query expecting exactly one row.
    pub fn query_one<T: FromRow>(
        &self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<T, MorzeDbError> {
        let rows = self.query(sql, params)?;
        match rows.as_slice() {
            [] => Err(MorzeDbError::NoRows),
            [row] => T::from_row(row),
            _ => Err(MorzeDbError::TooManyRows),
        }
    }

    /// Executes a query expecting zero or one row.
    pub fn query_opt<T: FromRow>(
        &self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Option<T>, MorzeDbError> {
        let rows = self.query(sql, params)?;
        match rows.as_slice() {
            [] => Ok(None),
            [row] => T::from_row(row).map(Some),
            _ => Err(MorzeDbError::TooManyRows),
        }
    }

    /// Executes a prepared statement.
    pub fn exec_prepared(
        &self,
        stmt: &PreparedStmt,
        params: Vec<SqlValue>,
    ) -> Result<u64, MorzeDbError> {
        self.exec(stmt.sql(), params)
    }

    /// Queries with a prepared statement.
    pub fn query_prepared(
        &self,
        stmt: &PreparedStmt,
        params: Vec<SqlValue>,
    ) -> Result<Vec<Row>, MorzeDbError> {
        self.query(stmt.sql(), params)
    }

    /// Executes a batch of DML statements atomically in a single RPC round-trip
    /// with an auto-allocated non-zero idempotency `request_id`.
    pub fn exec_batch_auto(
        &self,
        stmts: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<ExecBatchResult, MorzeDbError> {
        let request_id = self.db.alloc_request_id();
        self.exec_batch(stmts, request_id)
    }

    /// Executes a batch of DML statements atomically in a single RPC round-trip
    /// with idempotent deduplication keyed by `request_id`.
    pub fn exec_batch(
        &self,
        stmts: Vec<(String, Vec<SqlValue>)>,
        request_id: u64,
    ) -> Result<ExecBatchResult, MorzeDbError> {
        if request_id == 0 {
            return Err(MorzeDbError::InvalidArgument(
                "request_id must be non-zero".to_string(),
            ));
        }
        if stmts.is_empty() {
            return Ok(ExecBatchResult {
                results: Vec::new(),
                tx_seq: 0,
            });
        }
        let statements: Vec<BatchStmt> = stmts
            .into_iter()
            .map(|(sql, params)| BatchStmt { sql, params })
            .collect();
        self.db.retry_with_refresh(|| {
            let route = self
                .db
                .resolve_route_with_refresh(self.group, self.key.as_ref())?;
            let req = RpcRequest::ExecBatch {
                shard_id: route.shard_id,
                route_epoch: route.route_epoch,
                request_id,
                statements: statements.clone(),
            };
            let resp = self.db.transport.call_lane(
                &route.owner_addr,
                route.owner_lane,
                &req,
                self.db.config.request_timeout,
            )?;
            match resp {
                RpcResponse::ExecBatch { results, tx_seq } => {
                    Ok(ExecBatchResult { results, tx_seq })
                }
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to ExecBatch: {other:?}"
                ))),
            }
        })
    }

    /// Runs a batched atomic single-shard transaction, retrying the full batch
    /// idempotently on stale routes, splits, lease loss, or transient I/O.
    ///
    /// Pure-write batches are sent in a single `ExecBatch` round-trip.
    /// For read-modify-write closures that inspect query rows before deciding
    /// subsequent writes, use [`Self::tx_rmw`].
    pub fn tx<F, R>(&self, mut f: F) -> Result<R, MorzeDbError>
    where
        F: FnMut(&mut TxBatch) -> Result<R, MorzeDbError>,
    {
        let mut batch = TxBatch { ops: Vec::new() };
        let result = f(&mut batch)?;
        if batch.ops.is_empty() {
            return Ok(result);
        }

        let commit_request_id = self.db.alloc_request_id();
        if batch.ops.iter().all(|op| !op.is_query) {
            let stmts = batch
                .ops
                .into_iter()
                .map(|op| (op.sql, op.params))
                .collect();
            self.exec_batch(stmts, commit_request_id)?;
            return Ok(result);
        }

        let ttl_ms =
            u64::try_from(self.db.config.request_timeout.as_millis().max(1000)).unwrap_or(u64::MAX);

        self.db.retry_with_refresh(|| {
            let route = self
                .db
                .resolve_route_with_refresh(self.group, self.key.as_ref())?;
            let begin_req = RpcRequest::TxBegin {
                shard_id: route.shard_id,
                route_epoch: route.route_epoch,
                ttl_ms,
            };
            let begin_resp = self.db.transport.call_lane(
                &route.owner_addr,
                route.owner_lane,
                &begin_req,
                self.db.config.request_timeout,
            )?;
            let tx_id = match begin_resp {
                RpcResponse::TxBegin { tx_id, .. } => tx_id,
                RpcResponse::Error(payload) => return Err(MorzeDbError::from_rpc_error(payload)),
                other => {
                    return Err(MorzeDbError::Cluster(format!(
                        "unexpected response to TxBegin: {other:?}"
                    )));
                }
            };

            for op in &batch.ops {
                let step_req = RpcRequest::TxStep {
                    shard_id: route.shard_id,
                    tx_id,
                    sql: op.sql.clone(),
                    params: op.params.clone(),
                    savepoint_op: SavepointOp::None,
                };
                let step_resp = self.db.transport.call_lane(
                    &route.owner_addr,
                    route.owner_lane,
                    &step_req,
                    self.db.config.request_timeout,
                );
                match step_resp {
                    Ok(RpcResponse::TxStep { .. }) => {}
                    Ok(RpcResponse::Error(payload)) => {
                        let _ = self.db.transport.call_lane(
                            &route.owner_addr,
                            route.owner_lane,
                            &RpcRequest::TxRollback {
                                shard_id: route.shard_id,
                                tx_id,
                            },
                            self.db.tx_fast_rollback_timeout(),
                        );
                        return Err(MorzeDbError::from_rpc_error(payload));
                    }
                    Ok(other) => {
                        let _ = self.db.transport.call_lane(
                            &route.owner_addr,
                            route.owner_lane,
                            &RpcRequest::TxRollback {
                                shard_id: route.shard_id,
                                tx_id,
                            },
                            self.db.tx_fast_rollback_timeout(),
                        );
                        return Err(MorzeDbError::Cluster(format!(
                            "unexpected response to TxStep: {other:?}"
                        )));
                    }
                    Err(err) => {
                        let _ = self.db.transport.call_lane(
                            &route.owner_addr,
                            route.owner_lane,
                            &RpcRequest::TxRollback {
                                shard_id: route.shard_id,
                                tx_id,
                            },
                            self.db.tx_fast_rollback_timeout(),
                        );
                        return Err(err);
                    }
                }
            }

            let commit_req = RpcRequest::TxCommit {
                shard_id: route.shard_id,
                tx_id,
                request_id: commit_request_id,
            };
            let commit_resp = self.db.transport.call_lane(
                &route.owner_addr,
                route.owner_lane,
                &commit_req,
                self.db.config.request_timeout,
            )?;
            match commit_resp {
                RpcResponse::TxCommit { .. } => Ok(()),
                RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                other => Err(MorzeDbError::Cluster(format!(
                    "unexpected response to TxCommit: {other:?}"
                ))),
            }
        })?;

        Ok(result)
    }

    /// Runs a read-modify-write interactive transaction with access to query rows
    /// inside the closure.
    ///
    /// On `Ok(val)`, commits the transaction and returns `val`. On `Err(err)`,
    /// rolls back cleanly.
    ///
    /// **Retry semantics:** The closure `f` may execute multiple times when
    /// `begin_tx` or a step fails with a retryable pre-commit error, or when
    /// `commit()` receives an explicit pre-commit server rejection
    /// (`NotOwner`, `StaleEpoch`, `LeaseLost`, `ShardSplitting`, `TxExpired`,
    /// or `Overloaded`). Keep external side effects out of `f`.
    ///
    /// If `commit()` fails with an ambiguous transport or timeout error (where
    /// the server may already have committed), `tx_rmw` returns that error
    /// immediately instead of retrying `f`.
    pub fn tx_rmw<F, R>(&self, mut f: F) -> Result<R, MorzeDbError>
    where
        F: FnMut(&mut InteractiveTx<'_>) -> Result<R, MorzeDbError>,
    {
        let ttl = self.db.config.request_timeout.max(Duration::from_secs(1));
        let mut attempt = 0usize;
        loop {
            let mut tx = match self.begin_tx(ttl) {
                Ok(tx) => tx,
                Err(err) => {
                    let retryable = err.is_retryable();
                    if !retryable || attempt >= self.db.config.max_retries {
                        return Err(err);
                    }
                    if err.needs_route_refresh() && !self.db.config.anchor_addrs.is_empty() {
                        let _ = self.db.router.refresh();
                    }
                    let delay = self.db.backoff_delay(attempt);
                    if !delay.is_zero() {
                        thread::sleep(delay);
                    }
                    attempt += 1;
                    continue;
                }
            };

            match f(&mut tx) {
                Ok(val) => {
                    let tx_shard_id = tx.shard_id;
                    let tx_owner_addr = tx.owner_addr.clone();
                    let tx_owner_lane = tx.owner_lane;
                    let tx_id = tx.tx_id;
                    match tx.commit() {
                        Ok(_) => return Ok(val),
                        Err(err) => {
                            let retryable = is_retryable_commit_rejection(&err);
                            if retryable {
                                // Best-effort rollback only on explicit pre-commit server rejections;
                                // never send rollback after ambiguous transport/timeout errors.
                                let _ = self.db.transport.call_lane(
                                    &tx_owner_addr,
                                    tx_owner_lane,
                                    &RpcRequest::TxRollback {
                                        shard_id: tx_shard_id,
                                        tx_id,
                                    },
                                    self.db.tx_fast_rollback_timeout(),
                                );
                            }
                            if !retryable || attempt >= self.db.config.max_retries {
                                return Err(err);
                            }
                            if err.needs_route_refresh() && !self.db.config.anchor_addrs.is_empty() {
                                let _ = self.db.router.refresh();
                            }
                            let delay = self.db.backoff_delay(attempt);
                            if !delay.is_zero() {
                                thread::sleep(delay);
                            }
                            attempt += 1;
                        }
                    }
                }
                Err(err) => {
                    let _ = tx.rollback_with_timeout(self.db.tx_fast_rollback_timeout());
                    let retryable =
                        err.is_retryable() || matches!(err, MorzeDbError::TxExpired(_));
                    if !retryable || attempt >= self.db.config.max_retries {
                        return Err(err);
                    }
                    if err.needs_route_refresh() && !self.db.config.anchor_addrs.is_empty() {
                        let _ = self.db.router.refresh();
                    }
                    let delay = self.db.backoff_delay(attempt);
                    if !delay.is_zero() {
                        thread::sleep(delay);
                    }
                    attempt += 1;
                }
            }
        }
    }

    /// Begins an interactive single-shard transaction with rollback-on-drop.
    pub fn begin_tx(&self, ttl: Duration) -> Result<InteractiveTx<'a>, MorzeDbError> {
        self.db.begin_tx(self.group, self.key.as_ref(), ttl)
    }
}

struct TxBatchOp {
    sql: String,
    params: Vec<SqlValue>,
    is_query: bool,
}

/// Accumulator for batched atomic single-shard transactions.
pub struct TxBatch {
    ops: Vec<TxBatchOp>,
}

impl TxBatch {
    pub fn exec(&mut self, sql: &str, params: Vec<SqlValue>) -> &mut Self {
        self.ops.push(TxBatchOp {
            sql: sql.to_string(),
            params,
            is_query: false,
        });
        self
    }

    pub fn query(&mut self, sql: &str, params: Vec<SqlValue>) -> &mut Self {
        self.ops.push(TxBatchOp {
            sql: sql.to_string(),
            params,
            is_query: true,
        });
        self
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
}

/// Interactive single-shard transaction. Automatically sends `TxRollback` on drop
/// if neither `commit` nor `rollback` was called.
pub struct InteractiveTx<'a> {
    db: &'a MorzeDb,
    shard_id: u64,
    owner_addr: String,
    owner_lane: u16,
    tx_id: u64,
    expires_at_ms: u64,
    finished: bool,
}

impl<'a> InteractiveTx<'a> {
    pub fn tx_id(&self) -> u64 {
        self.tx_id
    }

    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    pub fn owner_lane(&self) -> u16 {
        self.owner_lane
    }

    pub fn expires_at_ms(&self) -> u64 {
        self.expires_at_ms
    }

    /// Executes a write/DML statement within this transaction.
    pub fn exec(&mut self, sql: &str, params: Vec<SqlValue>) -> Result<u64, MorzeDbError> {
        let (rows_affected, _) = self.step(sql, params, SavepointOp::None)?;
        Ok(rows_affected)
    }

    /// Executes a query statement within this transaction.
    pub fn query(&mut self, sql: &str, params: Vec<SqlValue>) -> Result<Vec<Row>, MorzeDbError> {
        let (_, rows) = self.step(sql, params, SavepointOp::None)?;
        Ok(rows)
    }

    /// Executes a query statement within this transaction and converts each row via `FromRow`.
    pub fn query_as<T: FromRow>(
        &mut self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<T>, MorzeDbError> {
        let rows = self.query(sql, params)?;
        rows.iter().map(T::from_row).collect()
    }

    /// Executes a query statement within this transaction expecting exactly one row.
    pub fn query_one<T: FromRow>(
        &mut self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<T, MorzeDbError> {
        let rows = self.query(sql, params)?;
        match rows.as_slice() {
            [] => Err(MorzeDbError::NoRows),
            [row] => T::from_row(row),
            _ => Err(MorzeDbError::TooManyRows),
        }
    }

    /// Executes a query statement within this transaction expecting zero or one row.
    pub fn query_opt<T: FromRow>(
        &mut self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Option<T>, MorzeDbError> {
        let rows = self.query(sql, params)?;
        match rows.as_slice() {
            [] => Ok(None),
            [row] => T::from_row(row).map(Some),
            _ => Err(MorzeDbError::TooManyRows),
        }
    }

    /// Creates a named savepoint within this transaction.
    pub fn savepoint<'tx>(&'tx mut self, name: &str) -> Result<SavepointGuard<'tx, 'a>, MorzeDbError> {
        self.begin_savepoint(name)?;
        Ok(SavepointGuard {
            tx: self,
            name: name.to_string(),
            finished: false,
        })
    }

    /// Starts a named savepoint without holding a mutable borrow guard.
    pub fn begin_savepoint(&mut self, name: &str) -> Result<(), MorzeDbError> {
        self.step("", Vec::new(), SavepointOp::Begin(name.to_string()))?;
        Ok(())
    }

    /// Rolls back to a previously started savepoint.
    pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), MorzeDbError> {
        self.step("", Vec::new(), SavepointOp::RollbackTo(name.to_string()))?;
        Ok(())
    }

    /// Releases a previously started savepoint.
    pub fn release_savepoint(&mut self, name: &str) -> Result<(), MorzeDbError> {
        self.step("", Vec::new(), SavepointOp::Release(name.to_string()))?;
        Ok(())
    }

    /// Commits the transaction, returning `committed_seq`.
    pub fn commit(mut self) -> Result<u64, MorzeDbError> {
        self.finished = true;
        let request_id = self.db.alloc_request_id();
        let req = RpcRequest::TxCommit {
            shard_id: self.shard_id,
            tx_id: self.tx_id,
            request_id,
        };
        let resp = self.db.transport.call_lane(
            &self.owner_addr,
            self.owner_lane,
            &req,
            self.db.config.request_timeout,
        )?;
        match resp {
            RpcResponse::TxCommit { committed_seq } => Ok(committed_seq),
            RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected response to TxCommit: {other:?}"
            ))),
        }
    }

    /// Explicitly rolls back the transaction.
    pub fn rollback(self) -> Result<(), MorzeDbError> {
        let timeout = self.db.config.request_timeout;
        self.rollback_with_timeout(timeout)
    }

    fn rollback_with_timeout(mut self, timeout: Duration) -> Result<(), MorzeDbError> {
        self.finished = true;
        let req = RpcRequest::TxRollback {
            shard_id: self.shard_id,
            tx_id: self.tx_id,
        };
        let resp =
            self.db
                .transport
                .call_lane(&self.owner_addr, self.owner_lane, &req, timeout)?;
        match resp {
            RpcResponse::TxRollback => Ok(()),
            RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected response to TxRollback: {other:?}"
            ))),
        }
    }

    fn step(
        &mut self,
        sql: &str,
        params: Vec<SqlValue>,
        savepoint_op: SavepointOp,
    ) -> Result<(u64, Vec<Row>), MorzeDbError> {
        let req = RpcRequest::TxStep {
            shard_id: self.shard_id,
            tx_id: self.tx_id,
            sql: sql.to_string(),
            params,
            savepoint_op,
        };
        let resp = self.db.transport.call_lane(
            &self.owner_addr,
            self.owner_lane,
            &req,
            self.db.config.request_timeout,
        )?;
        match resp {
            RpcResponse::TxStep {
                rows_affected,
                columns,
                rows,
            } => Ok((rows_affected, rows_from_response(columns, rows))),
            RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected response to TxStep: {other:?}"
            ))),
        }
    }
}

impl Drop for InteractiveTx<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let req = RpcRequest::TxRollback {
                shard_id: self.shard_id,
                tx_id: self.tx_id,
            };
            let _ = self.db.transport.call_lane(
                &self.owner_addr,
                self.owner_lane,
                &req,
                self.db.tx_fast_rollback_timeout(),
            );
        }
    }
}

/// Returns `true` only for explicit server-side rejections on `TxCommit` that
/// prove the transaction was not committed. Ambiguous transport or timeout
/// errors return `false` so callers do not risk double-executing closures.
fn is_retryable_commit_rejection(err: &MorzeDbError) -> bool {
    matches!(
        err,
        MorzeDbError::StaleEpoch { .. }
            | MorzeDbError::NotOwner { .. }
            | MorzeDbError::LeaseLost(_)
            | MorzeDbError::ShardSplitting(_)
            | MorzeDbError::TxExpired(_)
            | MorzeDbError::Overloaded(_)
    )
}

/// Guard for a transaction savepoint. Automatically rolls back to the savepoint
/// on drop if neither `release` nor `rollback` was called.
pub struct SavepointGuard<'tx, 'a> {
    tx: &'tx mut InteractiveTx<'a>,
    name: String,
    finished: bool,
}

impl SavepointGuard<'_, '_> {
    pub fn release(mut self) -> Result<(), MorzeDbError> {
        self.finished = true;
        self.tx
            .step("", Vec::new(), SavepointOp::Release(self.name.clone()))?;
        Ok(())
    }

    pub fn rollback(mut self) -> Result<(), MorzeDbError> {
        self.finished = true;
        self.tx
            .step("", Vec::new(), SavepointOp::RollbackTo(self.name.clone()))?;
        Ok(())
    }
}

impl Drop for SavepointGuard<'_, '_> {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self
                .tx
                .step("", Vec::new(), SavepointOp::RollbackTo(self.name.clone()));
        }
    }
}

/// Multi-shard streaming range-scan iterator that stitches across shard
/// boundaries and re-resolves routes on mid-scan splits without duplicating
/// or skipping keys.
pub struct RangeScanIter<'a> {
    db: &'a MorzeDb,
    group: &'a str,
    cf_id: u32,
    cursor: Vec<u8>,
    high_key: Vec<u8>,
    page_size: u32,
    buffer: VecDeque<KvPair>,
    last_key: Option<Vec<u8>>,
    done: bool,
}

impl RangeScanIter<'_> {
    fn refill(&mut self) -> Result<(), MorzeDbError> {
        while self.buffer.is_empty() && !self.done {
            if !self.high_key.is_empty() && self.cursor >= self.high_key {
                self.done = true;
                return Ok(());
            }

            let (route, pairs, has_more) = self.db.retry_with_refresh(|| {
                let route = self.db.resolve_route_with_refresh(self.group, &self.cursor)?;
                let req_high = min_upper_bound(&self.high_key, &route.high_key);
                let req = RpcRequest::ScanRange {
                    shard_id: route.shard_id,
                    route_epoch: route.route_epoch,
                    cf_id: self.cf_id,
                    low_key: self.cursor.clone(),
                    high_key: req_high,
                    limit: self.page_size,
                };
                let resp = self.db.transport.call_lane(
                    &route.owner_addr,
                    route.owner_lane,
                    &req,
                    self.db.config.request_timeout,
                )?;
                match resp {
                    RpcResponse::ScanRange { pairs, has_more } => Ok((route, pairs, has_more)),
                    RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                    other => Err(MorzeDbError::Cluster(format!(
                        "unexpected response to ScanRange: {other:?}"
                    ))),
                }
            })?;

            let mut raw_last_in_page: Option<Vec<u8>> = None;
            for pair in pairs {
                if !self.high_key.is_empty() && pair.key >= self.high_key {
                    self.done = true;
                    break;
                }
                raw_last_in_page = Some(pair.key.clone());
                let is_dup = self
                    .last_key
                    .as_deref()
                    .is_some_and(|prev| pair.key.as_slice() <= prev);
                if !is_dup {
                    self.last_key = Some(pair.key.clone());
                    self.buffer.push_back(pair);
                }
            }

            if self.done {
                return Ok(());
            }

            if has_more {
                if let Some(last) = raw_last_in_page {
                    let mut next = last;
                    next.push(0);
                    self.cursor = next;
                } else {
                    self.advance_to_next_shard(&route);
                }
            } else {
                self.advance_to_next_shard(&route);
            }
        }
        Ok(())
    }

    fn advance_to_next_shard(&mut self, route: &ShardRouteInfo) {
        if route.high_key.is_empty()
            || (!self.high_key.is_empty() && route.high_key >= self.high_key)
        {
            self.done = true;
        } else {
            self.cursor = route.high_key.clone();
        }
    }
}

impl Iterator for RangeScanIter<'_> {
    type Item = Result<KvPair, MorzeDbError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.buffer.pop_front() {
            return Some(Ok(item));
        }
        if self.done {
            return None;
        }
        if let Err(err) = self.refill() {
            self.done = true;
            return Some(Err(err));
        }
        self.buffer.pop_front().map(Ok)
    }
}

/// Multi-shard streaming skip-scan iterator over distinct key prefixes.
pub struct SkipScanIter<'a> {
    db: &'a MorzeDb,
    group: &'a str,
    cf_id: u32,
    prefix_len: u32,
    cursor: Vec<u8>,
    remaining: u32,
    buffer: VecDeque<Vec<u8>>,
    last_prefix: Option<Vec<u8>>,
    done: bool,
}

impl SkipScanIter<'_> {
    fn refill(&mut self) -> Result<(), MorzeDbError> {
        while self.buffer.is_empty() && !self.done && self.remaining > 0 {
            let (route, prefixes, has_more) = self.db.retry_with_refresh(|| {
                let route = self.db.resolve_route_with_refresh(self.group, &self.cursor)?;
                let req = RpcRequest::SkipScanPrefixes {
                    shard_id: route.shard_id,
                    route_epoch: route.route_epoch,
                    cf_id: self.cf_id,
                    prefix_len: self.prefix_len,
                    start_key: self.cursor.clone(),
                    limit: self.remaining,
                };
                let resp = self.db.transport.call_lane(
                    &route.owner_addr,
                    route.owner_lane,
                    &req,
                    self.db.config.request_timeout,
                )?;
                match resp {
                    RpcResponse::SkipScanPrefixes { prefixes, has_more } => {
                        Ok((route, prefixes, has_more))
                    }
                    RpcResponse::Error(payload) => Err(MorzeDbError::from_rpc_error(payload)),
                    other => Err(MorzeDbError::Cluster(format!(
                        "unexpected response to SkipScanPrefixes: {other:?}"
                    ))),
                }
            })?;

            let mut raw_last_prefix: Option<Vec<u8>> = None;
            for prefix in prefixes {
                raw_last_prefix = Some(prefix.clone());
                let is_dup = self
                    .last_prefix
                    .as_deref()
                    .is_some_and(|prev| prefix.as_slice() <= prev);
                if !is_dup && self.remaining > 0 {
                    self.last_prefix = Some(prefix.clone());
                    self.buffer.push_back(prefix);
                    self.remaining -= 1;
                }
            }

            if self.remaining == 0 {
                self.done = true;
                return Ok(());
            }

            if has_more {
                if let Some(last) = raw_last_prefix {
                    match next_prefix_after(&last) {
                        Some(next) if route.high_key.is_empty() || next < route.high_key => {
                            self.cursor = next;
                            continue;
                        }
                        _ => {}
                    }
                }
            }
            self.advance_to_next_shard(&route);
        }
        Ok(())
    }

    fn advance_to_next_shard(&mut self, route: &ShardRouteInfo) {
        if route.high_key.is_empty() {
            self.done = true;
        } else {
            self.cursor = route.high_key.clone();
        }
    }
}

/// Computes the smallest lexicographical byte string that strictly follows all
/// keys sharing `prefix`. Returns `None` if `prefix` is empty or all `0xff`.
fn next_prefix_after(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut out = prefix.to_vec();
    while let Some(last) = out.pop() {
        if last < u8::MAX {
            out.push(last + 1);
            return Some(out);
        }
    }
    None
}

impl Iterator for SkipScanIter<'_> {
    type Item = Result<Vec<u8>, MorzeDbError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.buffer.pop_front() {
            return Some(Ok(item));
        }
        if self.done {
            return None;
        }
        if let Err(err) = self.refill() {
            self.done = true;
            return Some(Err(err));
        }
        self.buffer.pop_front().map(Ok)
    }
}

fn rows_from_response(columns: Vec<String>, rows: Vec<morzedb_proto::SqlRow>) -> Vec<Row> {
    rows.into_iter()
        .map(|row| Row::from_sql_row(columns.clone(), row))
        .collect()
}

/// Returns the tighter of two upper bounds (empty slice means unbounded).
fn min_upper_bound(a: &[u8], b: &[u8]) -> Vec<u8> {
    match (a.is_empty(), b.is_empty()) {
        (true, true) => Vec::new(),
        (true, false) => b.to_vec(),
        (false, true) => a.to_vec(),
        (false, false) => a.min(b).to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::MorzeDbError;
    use morzedb_proto::{RpcRequest, RpcResponse};

    struct NoopTransport;

    impl RpcTransport for NoopTransport {
        fn call(
            &self,
            _addr: &str,
            _req: &RpcRequest,
            _timeout: Duration,
        ) -> Result<RpcResponse, MorzeDbError> {
            Err(MorzeDbError::Cluster("noop".to_string()))
        }
    }

    #[test]
    fn request_id_seed_and_atomic_jitter_are_nonzero_and_thread_safe() {
        let cfg = ClientConfig::default();
        let db1 = MorzeDb::with_transport(cfg.clone(), Arc::new(NoopTransport)).unwrap();
        let db2 = MorzeDb::with_transport(cfg, Arc::new(NoopTransport)).unwrap();
        let r1 = db1.alloc_request_id();
        let r2 = db2.alloc_request_id();
        assert_ne!(r1, 0);
        assert_ne!(r2, 0);
        assert_ne!(r1, r2);

        thread::scope(|s| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(|| {
                        for i in 0..32 {
                            let d = db1.backoff_delay(i % 4);
                            assert!(d <= db1.config.max_backoff);
                        }
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
        });
        assert_ne!(db1.jitter_state.load(Ordering::Relaxed), 0);
    }
}
