//! Runtime-agnostic multi-step state machines for `morzedb-client`.
//!
//! Blocking ([`crate::MorzeDbClient`]), cooperative fiber
//! ([`crate::FiberDbClient`]), and native Tokio ([`crate::TokioDbClient`])
//! adapters each drive these machines via a small effect loop.

use std::net::SocketAddr;
use std::time::Duration;

use morzedb_proto::{RpcRequest, RpcResponse, SqlValue};

use crate::config::{RetryAction, RetryPolicy};
use crate::error::DbClientError;
use crate::router::RouteTable;
use crate::types::{decode_query, decode_sync_routes, QueryPageAccumulator, QueryResult};

/// Outcome of advancing a sans-IO DB operation state machine by one step.
#[derive(Debug)]
pub(crate) enum DbStep<T> {
    Done(Result<T, DbClientError>),
    Need(DbNeed),
}

/// Effect requested by a sans-IO DB operation state machine.
#[derive(Debug)]
pub(crate) enum DbNeed {
    Call {
        addr: SocketAddr,
        request: RpcRequest,
        require_auth: bool,
    },
    Sleep(Duration),
    RefreshRoutes,
}

/// Completion event fed back into a [`DbMachine`] after executing a [`DbNeed`].
#[derive(Debug)]
pub(crate) enum DbResume {
    Response(Result<RpcResponse, DbClientError>),
    Slept,
    RoutesRefreshed(Result<(), DbClientError>),
}

/// Common interface implemented by multi-step DB state machines.
pub(crate) trait DbMachine<T> {
    fn start(&mut self, router: &RouteTable) -> DbStep<T>;
    fn resume(&mut self, input: DbResume, router: &RouteTable) -> DbStep<T>;
}

/// Target selection mode for [`RetryCallMachine`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum CallTarget {
    Shard(u64),
    Candidates(&'static str),
}

fn stamp_route_epoch(req: &RpcRequest, route_epoch: u64) -> RpcRequest {
    let mut cloned = req.clone();
    match &mut cloned {
        RpcRequest::Exec { route_epoch: e, .. }
        | RpcRequest::ExecBatch { route_epoch: e, .. }
        | RpcRequest::Query { route_epoch: e, .. }
        | RpcRequest::TxBegin { route_epoch: e, .. }
        | RpcRequest::ScanRange { route_epoch: e, .. }
        | RpcRequest::SkipScanPrefixes { route_epoch: e, .. } => *e = route_epoch,
        _ => {}
    }
    cloned
}

/// Multi-peer, paginated `SyncRoutes` state machine.
///
/// Walks candidate addresses from `base_router` and `seed_addrs`, staging
/// pages per peer so partial failures never corrupt the caller's table.
/// Aborts immediately on auth/permission errors.
pub(crate) struct RefreshRoutesMachine {
    addrs: Vec<SocketAddr>,
    next_addr_idx: usize,
    current_addr: Option<SocketAddr>,
    base_router: RouteTable,
    staged: RouteTable,
    limit: u32,
    last_err: Option<DbClientError>,
}

impl RefreshRoutesMachine {
    pub(crate) fn new(base_router: RouteTable, seed_addrs: &[SocketAddr], limit: u32) -> Self {
        let addrs = base_router.candidate_addrs(seed_addrs);
        Self {
            addrs,
            next_addr_idx: 0,
            current_addr: None,
            staged: base_router.clone(),
            base_router,
            limit,
            last_err: None,
        }
    }

    pub(crate) fn start(&mut self) -> DbStep<RouteTable> {
        if self.addrs.is_empty() {
            return DbStep::Done(Err(DbClientError::RouteSync(
                "no dbnode seed addresses available".to_string(),
            )));
        }
        self.begin_next_peer()
    }

    pub(crate) fn resume(
        &mut self,
        result: Result<RpcResponse, DbClientError>,
    ) -> DbStep<RouteTable> {
        let Some(addr) = self.current_addr else {
            return DbStep::Done(Err(DbClientError::Protocol(
                "route refresh resumed with no active peer".to_string(),
            )));
        };
        match result.and_then(decode_sync_routes) {
            Ok(page) => match self.staged.apply_sync_page(page) {
                Ok(true) => self.next_page_step(addr),
                Ok(false) => DbStep::Done(Ok(std::mem::take(&mut self.staged))),
                Err(err) => {
                    self.last_err = Some(err);
                    self.begin_next_peer()
                }
            },
            Err(err) if err.should_abort_route_refresh() => DbStep::Done(Err(err)),
            Err(err) => {
                self.last_err = Some(err);
                self.begin_next_peer()
            }
        }
    }

    fn begin_next_peer(&mut self) -> DbStep<RouteTable> {
        if self.next_addr_idx >= self.addrs.len() {
            self.current_addr = None;
            return DbStep::Done(Err(self.last_err.take().unwrap_or_else(|| {
                DbClientError::RouteSync("failed to refresh routes from any peer".to_string())
            })));
        }
        self.staged = self.base_router.clone();
        let addr = self.addrs[self.next_addr_idx];
        self.next_addr_idx += 1;
        self.current_addr = Some(addr);
        self.next_page_step(addr)
    }

    fn next_page_step(&self, addr: SocketAddr) -> DbStep<RouteTable> {
        let (since_route_epoch, after_shard_id) = self.staged.cursor();
        DbStep::Need(DbNeed::Call {
            addr,
            request: RpcRequest::SyncRoutes {
                since_route_epoch,
                after_shard_id,
                limit: self.limit,
            },
            require_auth: true,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryState {
    Idle,
    AwaitingCall,
    AwaitingRefresh,
    AwaitingSleep,
}

/// Retry state machine for a single RPC targeting either a shard owner or a
/// failover list of candidate peers.
pub(crate) struct RetryCallMachine<T> {
    target: CallTarget,
    request: RpcRequest,
    require_auth: bool,
    seed_addrs: Vec<SocketAddr>,
    policy: RetryPolicy,
    decode: fn(RpcResponse) -> Result<T, DbClientError>,
    attempt: usize,
    candidate_addrs: Vec<SocketAddr>,
    candidate_idx: usize,
    last_candidate_err: Option<DbClientError>,
    pending_sleep: Option<Duration>,
    state: RetryState,
}

impl<T> RetryCallMachine<T> {
    pub(crate) fn new(
        target: CallTarget,
        request: RpcRequest,
        require_auth: bool,
        seed_addrs: Vec<SocketAddr>,
        policy: RetryPolicy,
        decode: fn(RpcResponse) -> Result<T, DbClientError>,
    ) -> Self {
        Self {
            target,
            request,
            require_auth,
            seed_addrs,
            policy,
            decode,
            attempt: 0,
            candidate_addrs: Vec::new(),
            candidate_idx: 0,
            last_candidate_err: None,
            pending_sleep: None,
            state: RetryState::Idle,
        }
    }

    fn issue_attempt(&mut self, router: &RouteTable) -> DbStep<T> {
        match self.target {
            CallTarget::Shard(shard_id) => {
                let addr = match router.peer_for_shard(&self.seed_addrs, shard_id) {
                    Ok(addr) => addr,
                    Err(err) => return DbStep::Done(Err(err)),
                };
                let route_epoch = router.route_epoch_for_shard(shard_id);
                self.state = RetryState::AwaitingCall;
                DbStep::Need(DbNeed::Call {
                    addr,
                    request: stamp_route_epoch(&self.request, route_epoch),
                    require_auth: self.require_auth,
                })
            }
            CallTarget::Candidates(op_name) => {
                self.candidate_addrs = router.candidate_addrs(&self.seed_addrs);
                self.candidate_idx = 0;
                self.last_candidate_err = None;
                if self.candidate_addrs.is_empty() {
                    return DbStep::Done(Err(DbClientError::RouteSync(format!(
                        "no candidate address available for {op_name}"
                    ))));
                }
                self.issue_next_candidate(op_name, router)
            }
        }
    }

    fn issue_next_candidate(&mut self, op_name: &'static str, router: &RouteTable) -> DbStep<T> {
        if self.candidate_idx >= self.candidate_addrs.len() {
            let err = self.last_candidate_err.take().unwrap_or_else(|| {
                DbClientError::RouteSync(format!("all candidate peers failed for {op_name}"))
            });
            return self.handle_error(err, router);
        }
        let addr = self.candidate_addrs[self.candidate_idx];
        self.candidate_idx += 1;
        self.state = RetryState::AwaitingCall;
        DbStep::Need(DbNeed::Call {
            addr,
            request: self.request.clone(),
            require_auth: self.require_auth,
        })
    }

    fn handle_error(&mut self, err: DbClientError, router: &RouteTable) -> DbStep<T> {
        match self.policy.decide(&err, self.attempt) {
            RetryAction::NoRetry => DbStep::Done(Err(err)),
            RetryAction::RefreshAndRetry(delay) => {
                self.pending_sleep = (!delay.is_zero()).then_some(delay);
                self.state = RetryState::AwaitingRefresh;
                DbStep::Need(DbNeed::RefreshRoutes)
            }
            RetryAction::BackoffAndRetry(delay) => {
                if !delay.is_zero() {
                    self.state = RetryState::AwaitingSleep;
                    DbStep::Need(DbNeed::Sleep(delay))
                } else {
                    self.attempt = self.attempt.saturating_add(1);
                    self.issue_attempt(router)
                }
            }
        }
    }
}

impl<T> DbMachine<T> for RetryCallMachine<T> {
    fn start(&mut self, router: &RouteTable) -> DbStep<T> {
        self.issue_attempt(router)
    }

    fn resume(&mut self, input: DbResume, router: &RouteTable) -> DbStep<T> {
        match (self.state, input) {
            (RetryState::AwaitingCall, DbResume::Response(res)) => match res {
                Ok(resp) => match (self.decode)(resp) {
                    Ok(val) => DbStep::Done(Ok(val)),
                    Err(err) => self.handle_error(err, router),
                },
                Err(err) => {
                    if let CallTarget::Candidates(op_name) = self.target {
                        if err.is_session_drop() {
                            self.last_candidate_err = Some(err);
                            return self.issue_next_candidate(op_name, router);
                        }
                    }
                    self.handle_error(err, router)
                }
            },
            (RetryState::AwaitingRefresh, DbResume::RoutesRefreshed(res)) => match res {
                Ok(()) => {
                    if let Some(delay) = self.pending_sleep.take() {
                        self.state = RetryState::AwaitingSleep;
                        DbStep::Need(DbNeed::Sleep(delay))
                    } else {
                        self.attempt = self.attempt.saturating_add(1);
                        self.issue_attempt(router)
                    }
                }
                Err(err) => DbStep::Done(Err(err)),
            },
            (RetryState::AwaitingSleep, DbResume::Slept) => {
                self.attempt = self.attempt.saturating_add(1);
                self.issue_attempt(router)
            }
            _ => DbStep::Done(Err(DbClientError::Protocol(
                "invalid retry state machine transition".to_string(),
            ))),
        }
    }
}

/// Paginated `Query` state machine that retries each page via
/// [`RetryCallMachine`] and accumulates rows with [`QueryPageAccumulator`].
pub(crate) struct QueryAllMachine {
    shard_id: u64,
    sql: String,
    params: Vec<SqlValue>,
    page_size: u32,
    seed_addrs: Vec<SocketAddr>,
    policy: RetryPolicy,
    acc: QueryPageAccumulator,
    in_flight: Option<RetryCallMachine<QueryResult>>,
}

impl QueryAllMachine {
    pub(crate) fn new(
        shard_id: u64,
        sql: String,
        params: Vec<SqlValue>,
        page_size: u32,
        seed_addrs: Vec<SocketAddr>,
        policy: RetryPolicy,
    ) -> Self {
        Self {
            shard_id,
            sql,
            params,
            page_size,
            seed_addrs,
            policy,
            acc: QueryPageAccumulator::new(),
            in_flight: None,
        }
    }

    fn start_page(&mut self, router: &RouteTable) -> DbStep<QueryResult> {
        let req = RpcRequest::Query {
            shard_id: self.shard_id,
            route_epoch: 0,
            sql: self.sql.clone(),
            params: self.params.clone(),
            limit: self.page_size,
            cursor: self.acc.cursor().to_vec(),
        };
        let mut retry = RetryCallMachine::new(
            CallTarget::Shard(self.shard_id),
            req,
            true,
            self.seed_addrs.clone(),
            self.policy,
            decode_query,
        );
        let step = retry.start(router);
        self.handle_page_step(step, retry, router)
    }

    fn handle_page_step(
        &mut self,
        step: DbStep<QueryResult>,
        retry: RetryCallMachine<QueryResult>,
        router: &RouteTable,
    ) -> DbStep<QueryResult> {
        match step {
            DbStep::Need(need) => {
                self.in_flight = Some(retry);
                DbStep::Need(need)
            }
            DbStep::Done(Ok(page)) => match self.acc.push_page(page) {
                Ok(Some(done)) => DbStep::Done(Ok(done)),
                Ok(None) => self.start_page(router),
                Err(err) => DbStep::Done(Err(err)),
            },
            DbStep::Done(Err(err)) => DbStep::Done(Err(err)),
        }
    }
}

impl DbMachine<QueryResult> for QueryAllMachine {
    fn start(&mut self, router: &RouteTable) -> DbStep<QueryResult> {
        self.start_page(router)
    }

    fn resume(&mut self, input: DbResume, router: &RouteTable) -> DbStep<QueryResult> {
        let Some(mut retry) = self.in_flight.take() else {
            return DbStep::Done(Err(DbClientError::Protocol(
                "query_all machine resumed with no in-flight page".to_string(),
            )));
        };
        let step = retry.resume(input, router);
        self.handle_page_step(step, retry, router)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use morzedb_proto::{ErrorCode, RpcErrorPayload, ShardRouteInfo, SqlRow};

    use super::*;
    use crate::types::{decode_exec, SyncRoutesPage};

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn route(shard_id: u64, epoch: u64, port: u16) -> ShardRouteInfo {
        ShardRouteInfo {
            shard_id,
            group_id: 1,
            low_key: Vec::new(),
            high_key: Vec::new(),
            owner_node_id: u64::from(port),
            owner_addr: addr(port).to_string(),
            host_lease_epoch: 1,
            route_epoch: epoch,
            size_bytes: 0,
            state: "active".to_string(),
            owner_lane: 0,
        }
    }

    fn rpc_err(code: ErrorCode, msg: &str) -> RpcResponse {
        RpcResponse::Error(RpcErrorPayload {
            code,
            message: msg.to_string(),
            latest_route_epoch: 1,
            owner_node_id: 0,
            owner_addr: String::new(),
        })
    }

    fn policy(max_retries: usize) -> RetryPolicy {
        RetryPolicy {
            base_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(20),
            max_retries,
        }
    }

    #[test]
    fn refresh_routes_resets_staged_state_across_peer_failure() {
        let seeds = [addr(9001), addr(9002)];
        let mut m = RefreshRoutesMachine::new(RouteTable::new(), &seeds, 1);

        let first = m.start();
        assert!(matches!(
            first,
            DbStep::Need(DbNeed::Call { addr: a, request: RpcRequest::SyncRoutes { since_route_epoch: 0, after_shard_id: 0, limit: 1 }, require_auth: true }) if a == addr(9001)
        ));

        // Peer 1 returns page 1 with has_more=true, then times out on page 2.
        let step2 = m.resume(Ok(RpcResponse::SyncRoutes {
            routes: vec![route(1, 2, 9001)],
            latest_route_epoch: 2,
            next_route_epoch: 2,
            next_after_shard_id: 1,
            has_more: true,
            table_groups: Vec::new(),
        }));
        assert!(matches!(
            step2,
            DbStep::Need(DbNeed::Call { addr: a, request: RpcRequest::SyncRoutes { since_route_epoch: 2, after_shard_id: 1, .. }, .. }) if a == addr(9001)
        ));

        // Timeout moves to peer 2 starting cleanly from cursor (0, 0).
        let step3 = m.resume(Err(DbClientError::Timeout(Duration::from_millis(10))));
        assert!(matches!(
            step3,
            DbStep::Need(DbNeed::Call { addr: a, request: RpcRequest::SyncRoutes { since_route_epoch: 0, after_shard_id: 0, .. }, .. }) if a == addr(9002)
        ));

        let done = m.resume(Ok(RpcResponse::SyncRoutes {
            routes: vec![route(7, 5, 9002)],
            latest_route_epoch: 5,
            next_route_epoch: 5,
            next_after_shard_id: 7,
            has_more: false,
            table_groups: Vec::new(),
        }));
        match done {
            DbStep::Done(Ok(table)) => {
                assert!(table.route_for_shard(1).is_none());
                assert_eq!(table.route_for_shard(7).map(|r| r.route_epoch), Some(5));
            }
            other => panic!("expected Ok(table), got {other:?}"),
        }
    }

    #[test]
    fn refresh_routes_aborts_immediately_on_auth_error() {
        let seeds = [addr(9001), addr(9002)];
        let mut m = RefreshRoutesMachine::new(RouteTable::new(), &seeds, 10);
        let _ = m.start();
        let done = m.resume(Ok(rpc_err(ErrorCode::Unauthenticated, "bad token")));
        assert!(matches!(done, DbStep::Done(Err(DbClientError::Unauthenticated(_)))));
    }

    #[test]
    fn retry_call_refreshes_route_epoch_and_backs_off_on_overload() {
        let seeds = [addr(9001)];
        let mut router = RouteTable::new();
        router
            .apply_sync_page(SyncRoutesPage {
                routes: vec![route(4, 1, 9001)],
                latest_route_epoch: 1,
                next_route_epoch: 1,
                next_after_shard_id: 4,
                has_more: false,
                table_groups: Vec::new(),
            })
            .expect("seed route");

        let req = RpcRequest::Exec {
            shard_id: 4,
            route_epoch: 0,
            client_instance_id: 1,
            request_id: 9,
            sql: "INSERT INTO t VALUES (1)".to_string(),
            params: Vec::new(),
        };
        let mut m = RetryCallMachine::new(
            CallTarget::Shard(4),
            req,
            true,
            seeds.to_vec(),
            policy(3),
            decode_exec,
        );

        let s1 = m.start(&router);
        assert!(matches!(
            s1,
            DbStep::Need(DbNeed::Call { addr: a, request: RpcRequest::Exec { route_epoch: 1, .. }, .. }) if a == addr(9001)
        ));

        // NotOwner triggers RefreshRoutes.
        let s2 = m.resume(
            DbResume::Response(Ok(rpc_err(ErrorCode::NotOwner, "moved"))),
            &router,
        );
        assert!(matches!(s2, DbStep::Need(DbNeed::RefreshRoutes)));

        // After refresh updates route to epoch 2 on port 9002, next Call uses both.
        router
            .apply_sync_page(SyncRoutesPage {
                routes: vec![route(4, 2, 9002)],
                latest_route_epoch: 2,
                next_route_epoch: 2,
                next_after_shard_id: 4,
                has_more: false,
                table_groups: Vec::new(),
            })
            .expect("updated route");
        let s3 = m.resume(DbResume::RoutesRefreshed(Ok(())), &router);
        assert!(matches!(
            s3,
            DbStep::Need(DbNeed::Call { addr: a, request: RpcRequest::Exec { route_epoch: 2, .. }, .. }) if a == addr(9002)
        ));

        // Overloaded triggers Sleep(backoff) then retry.
        let s4 = m.resume(
            DbResume::Response(Ok(rpc_err(ErrorCode::Overloaded, "busy"))),
            &router,
        );
        assert!(matches!(s4, DbStep::Need(DbNeed::Sleep(d)) if d == Duration::from_millis(10)));

        let s5 = m.resume(DbResume::Slept, &router);
        assert!(matches!(s5, DbStep::Need(DbNeed::Call { addr: a, .. }) if a == addr(9002)));

        let done = m.resume(
            DbResume::Response(Ok(RpcResponse::Exec {
                rows_affected: 1,
                last_insert_rowid: 42,
            })),
            &router,
        );
        match done {
            DbStep::Done(Ok(res)) => {
                assert_eq!(res.rows_affected, 1);
                assert_eq!(res.last_insert_rowid, 42);
            }
            other => panic!("expected Ok(ExecResult), got {other:?}"),
        }
    }

    #[test]
    fn retry_call_candidates_fails_over_on_session_drop() {
        let seeds = [addr(9001), addr(9002)];
        let router = RouteTable::new();
        let req = RpcRequest::TempPin {
            target_hash: vec![1, 2, 3],
            ttl_ms: 1000,
            client_instance_id: 1,
            request_id: 2,
        };
        let mut m = RetryCallMachine::new(
            CallTarget::Candidates("TempPin"),
            req,
            true,
            seeds.to_vec(),
            policy(1),
            crate::types::decode_temp_pin,
        );
        assert!(matches!(m.start(&router), DbStep::Need(DbNeed::Call { addr: a, .. }) if a == addr(9001)));
        let s2 = m.resume(
            DbResume::Response(Err(DbClientError::Timeout(Duration::from_millis(5)))),
            &router,
        );
        assert!(matches!(s2, DbStep::Need(DbNeed::Call { addr: a, .. }) if a == addr(9002)));
        let done = m.resume(
            DbResume::Response(Ok(RpcResponse::TempPin { expires_at_ms: 99 })),
            &router,
        );
        assert!(matches!(done, DbStep::Done(Ok(99))));
    }

    #[test]
    fn query_all_machine_accumulates_pages_and_retries_mid_scan() {
        let seeds = [addr(9001)];
        let router = RouteTable::new();
        let mut m = QueryAllMachine::new(
            1,
            "SELECT id FROM t".to_string(),
            Vec::new(),
            1,
            seeds.to_vec(),
            policy(2),
        );

        assert!(matches!(
            m.start(&router),
            DbStep::Need(DbNeed::Call { request: RpcRequest::Query { cursor, .. }, .. }) if cursor.is_empty()
        ));

        // Page 1 returns row 1 with cursor "p2".
        let s2 = m.resume(
            DbResume::Response(Ok(RpcResponse::Query {
                columns: vec!["id".to_string()],
                rows: vec![SqlRow {
                    values: vec![SqlValue::Int(1)],
                }],
                next_cursor: b"p2".to_vec(),
                has_more: true,
            })),
            &router,
        );
        assert!(matches!(
            s2,
            DbStep::Need(DbNeed::Call { request: RpcRequest::Query { cursor, .. }, .. }) if cursor == b"p2"
        ));

        // Transient overload on page 2 sleeps and retries the same cursor.
        let s3 = m.resume(
            DbResume::Response(Ok(rpc_err(ErrorCode::Overloaded, "retry page"))),
            &router,
        );
        assert!(matches!(s3, DbStep::Need(DbNeed::Sleep(d)) if d == Duration::from_millis(5)));
        let s4 = m.resume(DbResume::Slept, &router);
        assert!(matches!(
            s4,
            DbStep::Need(DbNeed::Call { request: RpcRequest::Query { cursor, .. }, .. }) if cursor == b"p2"
        ));

        // Page 2 succeeds and finishes with shared Arc column slice.
        let done = m.resume(
            DbResume::Response(Ok(RpcResponse::Query {
                columns: vec!["id".to_string()],
                rows: vec![SqlRow {
                    values: vec![SqlValue::Int(2)],
                }],
                next_cursor: Vec::new(),
                has_more: false,
            })),
            &router,
        );
        match done {
            DbStep::Done(Ok(res)) => {
                assert_eq!(res.rows.len(), 2);
                assert!(Arc::ptr_eq(&res.columns, res.rows[0].columns()));
                assert!(Arc::ptr_eq(res.rows[0].columns(), res.rows[1].columns()));
                assert_eq!(res.rows[0].get_i64(0), Some(1));
                assert_eq!(res.rows[1].get_i64(0), Some(2));
            }
            other => panic!("expected Ok(QueryResult), got {other:?}"),
        }
    }
}
