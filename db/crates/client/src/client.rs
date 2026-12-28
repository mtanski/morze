//! Synchronous blocking client (`MorzeDbClient`) over `shinkansen` UDP.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use morze_cnode_client::CnodeClient;
use morzedb_proto::{BatchStmt, RpcRequest, RpcResponse, SqlValue};

pub use crate::config::{
    mint_client_instance_id, validate_tenant_id, DbClientConfig, RetryAction, RetryPolicy,
    DEFAULT_MAX_RETRIES, DEFAULT_REQUEST_TIMEOUT, DEFAULT_RETRY_BASE_BACKOFF,
    DEFAULT_RETRY_MAX_BACKOFF, DEFAULT_ROUTE_SYNC_LIMIT, DEFAULT_TX_TTL, MAX_TENANT_ID_LEN,
};
use crate::config::duration_to_ms_u64;
use crate::error::DbClientError;
use crate::op_machine::{
    CallTarget, DbMachine, DbNeed, DbResume, DbStep, QueryAllMachine, RefreshRoutesMachine,
    RetryCallMachine,
};
use crate::router::RouteTable;
use crate::transport::ShinkansenPeerPool;
use crate::tx::TxHandle;
use crate::types::{
    decode_compact, decode_ddl, decode_drain, decode_exec, decode_exec_batch, decode_health,
    decode_query, decode_query_outbox, decode_scan_range, decode_skip_scan_prefixes, decode_split,
    decode_sync_routes, decode_temp_pin, decode_tx_begin, BatchResult, CompactResult, DrainResult,
    ExecResult, HealthInfo, OutboxStatus, QueryPageAccumulator, QueryResult, ScanRangeResult,
    SkipScanResult, SplitResult, SyncRoutesPage,
};

/// Drain paginated [`QueryResult`] pages while enforcing cycle-free cursor
/// advancement and sharing a single `Arc<[String]>` column slice across pages.
pub fn collect_query_pages(
    mut fetch: impl FnMut(&[u8]) -> Result<QueryResult, DbClientError>,
) -> Result<QueryResult, DbClientError> {
    let mut acc = QueryPageAccumulator::new();
    loop {
        let page = fetch(acc.cursor())?;
        if let Some(done) = acc.push_page(page)? {
            return Ok(done);
        }
    }
}

/// Blocking `morzedb` client over `shinkansen` UDP (`OP_MORZEDB_RPC = 0x40`).
pub struct MorzeDbClient {
    config: DbClientConfig,
    client_instance_id: u64,
    next_request_id: AtomicU64,
    router: RouteTable,
    pool: ShinkansenPeerPool,
    retries: u64,
}

impl MorzeDbClient {
    /// Validate `config` and construct a [`MorzeDbClient`].
    pub fn connect(config: DbClientConfig) -> Result<Self, DbClientError> {
        config.validate()?;
        let pool = ShinkansenPeerPool::new(
            config.tenant_id.clone(),
            config.auth_token.clone(),
            config.transport_auth_token.clone(),
        );
        Ok(Self {
            config,
            client_instance_id: mint_client_instance_id(),
            next_request_id: AtomicU64::new(1),
            router: RouteTable::new(),
            pool,
            retries: 0,
        })
    }

    /// Total retry attempts triggered by this client's retry state machine.
    pub fn retry_count(&self) -> u64 {
        self.retries
    }

    pub(crate) fn record_retry(&mut self) {
        self.retries = self.retries.saturating_add(1);
    }

    /// This client's unique non-zero 64-bit idempotency instance ID.
    pub fn client_instance_id(&self) -> u64 {
        self.client_instance_id
    }

    /// Allocate the next monotonic non-zero `request_id`.
    pub fn next_request_id(&self) -> u64 {
        loop {
            let id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    /// Borrow the client's [`DbClientConfig`].
    pub fn config(&self) -> &DbClientConfig {
        &self.config
    }

    /// Borrow the client's cached [`RouteTable`].
    pub fn route_table(&self) -> &RouteTable {
        &self.router
    }

    /// Query `cnode` for active `dbnode` host lease keys when `cnode_anchor` is set.
    pub fn discover_host_leases_from_cnode(&self) -> Result<Vec<String>, DbClientError> {
        let Some(ref anchor) = self.config.cnode_anchor else {
            return Ok(Vec::new());
        };
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let prefix = format!("morzedb/{}/lease/dbnode/", self.config.tenant_id);
        let entries = cnode.kv_list(&prefix)?;
        Ok(entries.into_keys().collect())
    }

    pub(crate) fn peer_for_shard(&self, shard_id: u64) -> Result<SocketAddr, DbClientError> {
        self.router.peer_for_shard(&self.config.seed_addrs, shard_id)
    }

    pub(crate) fn call_peer(
        &mut self,
        addr: SocketAddr,
        req: RpcRequest,
        require_auth: bool,
    ) -> Result<RpcResponse, DbClientError> {
        let timeout = self.config.request_timeout;
        self.pool.call(addr, req, timeout, require_auth)
    }

    pub(crate) fn call_peer_with_timeout(
        &mut self,
        addr: SocketAddr,
        req: RpcRequest,
        timeout: Duration,
        require_auth: bool,
    ) -> Result<RpcResponse, DbClientError> {
        self.pool.call(addr, req, timeout, require_auth)
    }

    /// Synchronize one route page from `addr`.
    pub fn sync_routes(
        &mut self,
        addr: SocketAddr,
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    ) -> Result<SyncRoutesPage, DbClientError> {
        let req = RpcRequest::SyncRoutes {
            since_route_epoch,
            after_shard_id,
            limit,
        };
        decode_sync_routes(self.call_peer(addr, req, true)?)
    }

    fn drive_machine<T>(&mut self, mut machine: impl DbMachine<T>) -> Result<T, DbClientError> {
        let mut step = machine.start(&self.router);
        loop {
            match step {
                DbStep::Done(res) => return res,
                DbStep::Need(DbNeed::Call {
                    addr,
                    request,
                    require_auth,
                }) => {
                    let res = self.call_peer(addr, request, require_auth);
                    step = machine.resume(DbResume::Response(res), &self.router);
                }
                DbStep::Need(DbNeed::Sleep(delay)) => {
                    self.retries = self.retries.saturating_add(1);
                    if !delay.is_zero() {
                        std::thread::sleep(delay);
                    }
                    step = machine.resume(DbResume::Slept, &self.router);
                }
                DbStep::Need(DbNeed::RefreshRoutes) => {
                    self.retries = self.retries.saturating_add(1);
                    let res = self.refresh_routes();
                    step = machine.resume(DbResume::RoutesRefreshed(res), &self.router);
                }
            }
        }
    }

    fn retry_call<T>(
        &mut self,
        target: CallTarget,
        request: RpcRequest,
        decode: fn(RpcResponse) -> Result<T, DbClientError>,
    ) -> Result<T, DbClientError> {
        let machine = RetryCallMachine::new(
            target,
            request,
            true,
            self.config.seed_addrs.clone(),
            self.config.retry_policy(),
            decode,
        );
        self.drive_machine(machine)
    }

    /// Refresh the cached [`RouteTable`] across all available pages.
    pub fn refresh_routes(&mut self) -> Result<(), DbClientError> {
        if self
            .router
            .candidate_addrs(&self.config.seed_addrs)
            .is_empty()
        {
            let leases = self.discover_host_leases_from_cnode()?;
            return Err(DbClientError::RouteSync(format!(
                "no dbnode seed addresses available (discovered {} cnode host lease(s))",
                leases.len()
            )));
        }
        let mut machine = RefreshRoutesMachine::new(
            self.router.clone(),
            &self.config.seed_addrs,
            self.config.route_sync_limit,
        );
        let mut step = machine.start();
        loop {
            match step {
                DbStep::Done(Ok(staged)) => {
                    self.router = staged;
                    return Ok(());
                }
                DbStep::Done(Err(err)) => return Err(err),
                DbStep::Need(DbNeed::Call {
                    addr,
                    request,
                    require_auth,
                }) => {
                    step = machine.resume(self.call_peer(addr, request, require_auth));
                }
                DbStep::Need(other) => {
                    return Err(DbClientError::Protocol(format!(
                        "unexpected route refresh step: {other:?}"
                    )));
                }
            }
        }
    }

    /// Check node health on `addr` (unauthenticated RPC).
    pub fn health(&mut self, addr: SocketAddr) -> Result<HealthInfo, DbClientError> {
        decode_health(self.call_peer(addr, RpcRequest::Health, false)?)
    }

    /// Execute a single SQL write statement with automatic retry and idempotency.
    pub fn exec(
        &mut self,
        shard_id: u64,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<ExecResult, DbClientError> {
        let req = RpcRequest::Exec {
            shard_id,
            route_epoch: 0,
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
            sql: sql.to_string(),
            params,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_exec)
    }

    /// Execute a batch of SQL write statements atomically with idempotency.
    pub fn exec_batch(
        &mut self,
        shard_id: u64,
        statements: Vec<BatchStmt>,
    ) -> Result<BatchResult, DbClientError> {
        let req = RpcRequest::ExecBatch {
            shard_id,
            route_epoch: 0,
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
            statements,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_exec_batch)
    }

    /// Execute a single paginated read-only SQL query.
    pub fn query(
        &mut self,
        shard_id: u64,
        sql: &str,
        params: Vec<SqlValue>,
        limit: u32,
        cursor: &[u8],
    ) -> Result<QueryResult, DbClientError> {
        let req = RpcRequest::Query {
            shard_id,
            route_epoch: 0,
            sql: sql.to_string(),
            params,
            limit,
            cursor: cursor.to_vec(),
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_query)
    }

    /// Execute a query across all pages, rejecting stalled or cyclic cursors.
    pub fn query_all(
        &mut self,
        shard_id: u64,
        sql: &str,
        params: Vec<SqlValue>,
        page_size: u32,
    ) -> Result<QueryResult, DbClientError> {
        let machine = QueryAllMachine::new(
            shard_id,
            sql.to_string(),
            params,
            page_size,
            self.config.seed_addrs.clone(),
            self.config.retry_policy(),
        );
        self.drive_machine(machine)
    }

    /// Apply DDL to a table group across lanes with idempotency and peer failover.
    pub fn ddl(&mut self, group_name: &str, ddl_sql: &str) -> Result<u64, DbClientError> {
        let req = RpcRequest::Ddl {
            group_name: group_name.to_string(),
            ddl_sql: ddl_sql.to_string(),
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
        };
        self.retry_call(CallTarget::Candidates("DDL"), req, decode_ddl)
    }

    /// Begin an interactive transaction using the configured `tx_ttl`.
    pub fn begin_tx(&mut self, shard_id: u64) -> Result<TxHandle<'_>, DbClientError> {
        let ttl = self.config.tx_ttl;
        self.begin_tx_with_ttl(shard_id, ttl)
    }

    /// Begin an interactive transaction with an explicit TTL.
    pub fn begin_tx_with_ttl(
        &mut self,
        shard_id: u64,
        ttl: Duration,
    ) -> Result<TxHandle<'_>, DbClientError> {
        let req = RpcRequest::TxBegin {
            shard_id,
            route_epoch: 0,
            ttl_ms: duration_to_ms_u64(ttl),
        };
        let (tx_id, expires_at_ms) =
            self.retry_call(CallTarget::Shard(shard_id), req, decode_tx_begin)?;
        Ok(TxHandle::new(self, shard_id, tx_id, expires_at_ms))
    }

    /// Split `shard_id` at `split_key` with idempotency.
    pub fn split_shard(
        &mut self,
        shard_id: u64,
        split_key: Vec<u8>,
    ) -> Result<SplitResult, DbClientError> {
        let req = RpcRequest::Split {
            shard_id,
            split_key,
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_split)
    }

    /// Compact `shard_id` (optionally limited to `cf_id`).
    pub fn compact_shard(
        &mut self,
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
    ) -> Result<CompactResult, DbClientError> {
        let req = RpcRequest::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
            major,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_compact)
    }

    /// Perform a raw LSM range scan over `[low_key, high_key)`.
    pub fn scan_range(
        &mut self,
        shard_id: u64,
        cf_id: u32,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        limit: u32,
    ) -> Result<ScanRangeResult, DbClientError> {
        let req = RpcRequest::ScanRange {
            shard_id,
            route_epoch: 0,
            cf_id,
            low_key,
            high_key,
            limit,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_scan_range)
    }

    /// Perform a distinct-prefix skip scan starting at `start_key`.
    pub fn skip_scan_prefixes(
        &mut self,
        shard_id: u64,
        cf_id: u32,
        prefix_len: u32,
        start_key: Vec<u8>,
        limit: u32,
    ) -> Result<SkipScanResult, DbClientError> {
        let req = RpcRequest::SkipScanPrefixes {
            shard_id,
            route_epoch: 0,
            cf_id,
            prefix_len,
            start_key,
            limit,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_skip_scan_prefixes)
    }

    /// Inspect outbox backlog and applied watermarks for `shard_id`.
    pub fn query_outbox(
        &mut self,
        shard_id: u64,
        limit: u32,
    ) -> Result<OutboxStatus, DbClientError> {
        let req = RpcRequest::QueryOutbox { shard_id, limit };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_query_outbox)
    }

    /// Register a temporary GC pin with idempotency and peer failover.
    pub fn temp_pin(&mut self, target_hash: Vec<u8>, ttl: Duration) -> Result<u64, DbClientError> {
        let req = RpcRequest::TempPin {
            target_hash,
            ttl_ms: duration_to_ms_u64(ttl),
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
        };
        self.retry_call(CallTarget::Candidates("TempPin"), req, decode_temp_pin)
    }

    /// Flush and drain all open shards across every lane on `addr`.
    pub fn drain(
        &mut self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<DrainResult, DbClientError> {
        let req = RpcRequest::Drain {
            timeout_ms: duration_to_ms_u64(timeout),
        };
        decode_drain(self.call_peer(addr, req, true)?)
    }
}
