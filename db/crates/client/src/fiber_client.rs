//! Straight-line non-blocking `morzedb` handle executed inside a
//! [`crate::fiber::FiberDbReactor`].

use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use morzedb_proto::{BatchStmt, RpcRequest, RpcResponse, ShardRouteInfo, SqlValue};
use reactor::fiber::GenericFiberApi;

use crate::config::duration_to_ms_u64;
use crate::error::DbClientError;
use crate::fiber::{DbFiberOp, DbFiberOutcome, FiberSharedState};
use crate::op_machine::{
    CallTarget, DbMachine, DbNeed, DbResume, DbStep, QueryAllMachine, RefreshRoutesMachine,
    RetryCallMachine,
};
use crate::types::{
    decode_compact, decode_ddl, decode_drain, decode_exec, decode_exec_batch, decode_health,
    decode_query, decode_query_outbox, decode_scan_range, decode_skip_scan_prefixes, decode_split,
    decode_sync_routes, decode_temp_pin, BatchResult, CompactResult, DrainResult, ExecResult,
    HealthInfo, OutboxStatus, QueryResult, ScanRangeResult, SkipScanResult, SplitResult,
    SyncRoutesPage,
};

/// Straight-line non-blocking `morzedb` handle executed inside a [`crate::fiber::FiberDbReactor`].
pub struct FiberDbClient<'a, 'b> {
    api: &'a mut GenericFiberApi<'b, DbFiberOp, DbFiberOutcome>,
    shared: Rc<FiberSharedState>,
}

impl<'a, 'b> FiberDbClient<'a, 'b> {
    pub(crate) fn new(
        api: &'a mut GenericFiberApi<'b, DbFiberOp, DbFiberOutcome>,
        shared: Rc<FiberSharedState>,
    ) -> Self {
        Self { api, shared }
    }

    pub fn client_instance_id(&self) -> u64 {
        self.shared.client_instance_id
    }

    pub fn next_request_id(&self) -> u64 {
        self.shared.alloc_request_id()
    }

    pub fn route_for_shard(&self, shard_id: u64) -> Option<ShardRouteInfo> {
        self.shared.router.borrow().route_for_shard(shard_id).cloned()
    }

    pub fn route_for_key(&self, group_id: u64, key: &[u8]) -> Option<ShardRouteInfo> {
        self.shared
            .router
            .borrow()
            .route_for_key(group_id, key)
            .cloned()
    }

    pub fn call(
        &mut self,
        addr: SocketAddr,
        request: RpcRequest,
        require_auth: bool,
    ) -> Result<RpcResponse, DbClientError> {
        match self.api.yield_op(DbFiberOp::Call {
            addr,
            request,
            require_auth,
        }) {
            DbFiberOutcome::Response(res) => res,
        }
    }

    pub fn health(&mut self, addr: SocketAddr) -> Result<HealthInfo, DbClientError> {
        decode_health(self.call(addr, RpcRequest::Health, false)?)
    }

    pub fn sync_routes(
        &mut self,
        addr: SocketAddr,
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    ) -> Result<SyncRoutesPage, DbClientError> {
        decode_sync_routes(self.call(
            addr,
            RpcRequest::SyncRoutes {
                since_route_epoch,
                after_shard_id,
                limit,
            },
            true,
        )?)
    }

    fn drive_machine<T>(&mut self, mut machine: impl DbMachine<T>) -> Result<T, DbClientError> {
        let mut step = machine.start(&self.shared.router.borrow());
        loop {
            match step {
                DbStep::Done(res) => return res,
                DbStep::Need(DbNeed::Call {
                    addr,
                    request,
                    require_auth,
                }) => {
                    let res = self.call(addr, request, require_auth);
                    step = machine.resume(DbResume::Response(res), &self.shared.router.borrow());
                }
                DbStep::Need(DbNeed::Sleep(_)) => {
                    // Never block the single-threaded reactor; retry immediately
                    // within RetryPolicy's bounded attempt budget.
                    step = machine.resume(DbResume::Slept, &self.shared.router.borrow());
                }
                DbStep::Need(DbNeed::RefreshRoutes) => {
                    let res = self.refresh_routes();
                    step = machine.resume(
                        DbResume::RoutesRefreshed(res),
                        &self.shared.router.borrow(),
                    );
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
            self.shared.seed_addrs.clone(),
            self.shared.retry_policy,
            decode,
        );
        self.drive_machine(machine)
    }

    pub fn refresh_routes(&mut self) -> Result<(), DbClientError> {
        let base_router = self.shared.router.borrow().clone();
        let mut machine = RefreshRoutesMachine::new(
            base_router,
            &self.shared.seed_addrs,
            self.shared.route_sync_limit,
        );
        let mut step = machine.start();
        loop {
            match step {
                DbStep::Done(Ok(staged)) => {
                    *self.shared.router.borrow_mut() = staged;
                    return Ok(());
                }
                DbStep::Done(Err(err)) => return Err(err),
                DbStep::Need(DbNeed::Call {
                    addr,
                    request,
                    require_auth,
                }) => {
                    step = machine.resume(self.call(addr, request, require_auth));
                }
                DbStep::Need(other) => {
                    return Err(DbClientError::Protocol(format!(
                        "unexpected route refresh step: {other:?}"
                    )));
                }
            }
        }
    }

    pub fn ddl(&mut self, group_name: &str, ddl_sql: &str) -> Result<u64, DbClientError> {
        let req = RpcRequest::Ddl {
            group_name: group_name.to_string(),
            ddl_sql: ddl_sql.to_string(),
            client_instance_id: self.shared.client_instance_id,
            request_id: self.shared.alloc_request_id(),
        };
        self.retry_call(CallTarget::Candidates("DDL"), req, decode_ddl)
    }

    pub fn exec(
        &mut self,
        shard_id: u64,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<ExecResult, DbClientError> {
        let req = RpcRequest::Exec {
            shard_id,
            route_epoch: 0,
            client_instance_id: self.shared.client_instance_id,
            request_id: self.shared.alloc_request_id(),
            sql: sql.to_string(),
            params,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_exec)
    }

    pub fn exec_batch(
        &mut self,
        shard_id: u64,
        statements: Vec<BatchStmt>,
    ) -> Result<BatchResult, DbClientError> {
        let req = RpcRequest::ExecBatch {
            shard_id,
            route_epoch: 0,
            client_instance_id: self.shared.client_instance_id,
            request_id: self.shared.alloc_request_id(),
            statements,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_exec_batch)
    }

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
            self.shared.seed_addrs.clone(),
            self.shared.retry_policy,
        );
        self.drive_machine(machine)
    }

    pub fn split_shard(
        &mut self,
        shard_id: u64,
        split_key: Vec<u8>,
    ) -> Result<SplitResult, DbClientError> {
        let req = RpcRequest::Split {
            shard_id,
            split_key,
            client_instance_id: self.shared.client_instance_id,
            request_id: self.shared.alloc_request_id(),
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_split)
    }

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

    pub fn temp_pin(&mut self, target_hash: Vec<u8>, ttl: Duration) -> Result<u64, DbClientError> {
        let req = RpcRequest::TempPin {
            target_hash,
            ttl_ms: duration_to_ms_u64(ttl),
            client_instance_id: self.shared.client_instance_id,
            request_id: self.shared.alloc_request_id(),
        };
        self.retry_call(CallTarget::Candidates("TempPin"), req, decode_temp_pin)
    }

    pub fn drain(
        &mut self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<DrainResult, DbClientError> {
        let req = RpcRequest::Drain {
            timeout_ms: duration_to_ms_u64(timeout),
        };
        decode_drain(self.call(addr, req, true)?)
    }
}
