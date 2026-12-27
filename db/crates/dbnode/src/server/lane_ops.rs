//! RPC dispatch, cross-lane steering, async query fiber spawning, and off-lane
//! split/compact submission for [`LaneReactor`].

use morzedb_proto::{
    decode_request_envelope, BatchStmt, BatchStmtResult, ErrorCode, RpcRequest, RpcResponse,
    SavepointOp, SqlValue, MAX_BATCH_STMTS, MAX_PREFIXES_PER_SKIP_SCAN, MAX_ROWS_PER_PAGE,
};
use morzedb_sql::{parse_statements, quote_ident, MorzeStmt};
use morzedb_turso_lsm::{RESP_EXEC, RESP_EXEC_BATCH};
use reactor::fiber::{GenericFiber, GenericFiberStatus};
use turso_core::RowStorageEngine;

use crate::lane::handlers_admin::validate_supported_split;
use crate::lane::handlers_ops::{execute_scan_range_async, execute_skip_scan_async};
use crate::lane::handlers_sql::{check_route_epoch, validate_dml_only_stmts};
use crate::lane::shard::{encode_catalog_bytes, DedupeOutcome};
use crate::lane::sql_helpers::{
    classify_sql, decode_query_cursor, encode_query_cursor, execute_query_bounded_async_owned,
    execute_step_bounded_async_owned, validate_savepoint_name, SqlKind,
};
use crate::lane::{
    BgOffloadReq, DbFiberOp, LaneState, CTR_AUTH_DENIED, CTR_DEDUPE_HITS, CTR_ERRORS,
    CTR_EXEC_COMMITS, CTR_REQUESTS,
};

use super::doorbell::IncomingRpc;
use super::lane_coord::{
    make_err_payload, request_target_shard, DmlFiberKind, DmlFiberResult, LaneMsg, PendingBgOp,
    PendingDmlFiber, PendingFwdEntry, PendingQueryFiber, ReplyDest, WaitingOpen, WalDoneAction,
};
use super::lane_loop::{panic_payload_msg, LaneReactor};

impl LaneReactor {
    pub(super) fn handle_external_rpc(&mut self, inc: IncomingRpc, now: u64) {
        let dest = ReplyDest::External {
            peer_key: inc.peer_key,
            request_id: inc.request_id,
        };
        let env = match decode_request_envelope(&inc.payload) {
            Ok(e) => e,
            Err(e) => {
                self.send_response(
                    dest,
                    self.err_resp(ErrorCode::InvalidArgument, format!("invalid request: {e}")),
                    now,
                );
                return;
            }
        };
        if env.deadline_ms != 0 && now > env.deadline_ms && !matches!(env.request, RpcRequest::Health)
        {
            self.send_response(
                dest,
                self.err_resp(ErrorCode::Overloaded, "request deadline exceeded".to_string()),
                now,
            );
            return;
        }
        if let Some(m) = self.lane.metrics.as_mut() {
            m.inc_counter_id(CTR_REQUESTS);
        }
        let mut eff_deadline_ms = env.deadline_ms;
        if let Some(action) = LaneState::required_action(&env.request) {
            match self
                .lane
                .auth
                .authorize_peer_with_expiry(inc.peer_key, action, now)
            {
                Ok(Some(exp)) => {
                    eff_deadline_ms = if eff_deadline_ms == 0 {
                        exp
                    } else {
                        eff_deadline_ms.min(exp)
                    };
                }
                Ok(None) => {}
                Err(code) => {
                    if let Some(m) = self.lane.metrics.as_mut() {
                        m.inc_counter_id(CTR_AUTH_DENIED);
                        m.inc_counter_id(CTR_ERRORS);
                    }
                    let msg = match code {
                        ErrorCode::Unauthenticated => "authentication required".to_string(),
                        _ => format!("action {action:?} not permitted"),
                    };
                    self.send_response(dest, self.err_resp(code, msg), now);
                    return;
                }
            }
        }
        match env.request {
            RpcRequest::Ddl {
                group_name,
                ddl_sql,
                client_instance_id,
                request_id,
            } => {
                self.start_ddl_coord(
                    dest,
                    group_name,
                    ddl_sql,
                    client_instance_id,
                    request_id,
                    eff_deadline_ms,
                    now,
                );
            }
            RpcRequest::Drain { timeout_ms } => {
                self.start_drain_coord(dest, timeout_ms, now);
            }
            req => {
                if let Some(shard_id) = request_target_shard(&req) {
                    let owner = self.owner_lane_for_shard(shard_id);
                    if owner != self.lane.lane_idx {
                        let corr_id = self.alloc_id();
                        let fwd_deadline = if eff_deadline_ms != 0 {
                            eff_deadline_ms
                        } else {
                            now.saturating_add(self.lane.cfg.reply_timeout_ms.max(100))
                        };
                        self.pending_fwd.insert(
                            corr_id,
                            PendingFwdEntry {
                                dest: dest.clone(),
                                deadline_ms: fwd_deadline,
                            },
                        );
                        let msg = LaneMsg::ForwardReq {
                            from_lane: self.lane.lane_idx,
                            corr_id,
                            peer_key: inc.peer_key,
                            req,
                            deadline_ms: eff_deadline_ms,
                        };
                        if !self.send_mesh(owner, msg) {
                            self.pending_fwd.remove(&corr_id);
                            self.send_response(
                                dest,
                                self.err_resp(
                                    ErrorCode::Overloaded,
                                    "cross-lane steering queue full".to_string(),
                                ),
                                now,
                            );
                        }
                        return;
                    }
                    self.dispatch_local_shard_req(
                        shard_id,
                        inc.peer_key,
                        req,
                        dest,
                        eff_deadline_ms,
                        now,
                    );
                } else {
                    let resp = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        self.lane.dispatch_rpc_authorized(inc.peer_key, req, now)
                    })) {
                        Ok(r) => r,
                        Err(payload) => {
                            let msg = panic_payload_msg(payload);
                            self.record_lane_panic(0, &msg, now);
                            self.err_resp(
                                ErrorCode::IoError,
                                format!("internal error during RPC dispatch: {msg}"),
                            )
                        }
                    };
                    self.send_response(dest, resp, now);
                }
            }
        }
    }

    pub(super) fn handle_mesh_msg(&mut self, msg: LaneMsg, now: u64) {
        match msg {
            LaneMsg::ForwardReq {
                from_lane,
                corr_id,
                peer_key,
                req,
                deadline_ms,
            } => {
                let dest = ReplyDest::Mesh { from_lane, corr_id };
                if let Some(shard_id) = request_target_shard(&req) {
                    self.dispatch_local_shard_req(shard_id, peer_key, req, dest, deadline_ms, now);
                } else {
                    let resp = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        self.lane.dispatch_rpc_authorized(peer_key, req, now)
                    })) {
                        Ok(r) => r,
                        Err(payload) => {
                            let msg = panic_payload_msg(payload);
                            self.record_lane_panic(0, &msg, now);
                            self.err_resp(
                                ErrorCode::IoError,
                                format!("internal error during RPC dispatch: {msg}"),
                            )
                        }
                    };
                    self.send_response(dest, resp, now);
                }
            }
            LaneMsg::ForwardResp { corr_id, resp } => {
                if let Some(entry) = self.pending_fwd.remove(&corr_id) {
                    self.send_response(entry.dest, resp, now);
                }
            }
            LaneMsg::PrepareDdl {
                from_lane,
                coord_id,
                client_instance_id,
                request_id,
                group_name,
                ddl_sql,
            } => {
                self.handle_local_prepare_ddl(
                    from_lane,
                    coord_id,
                    client_instance_id,
                    request_id,
                    group_name,
                    ddl_sql,
                    now,
                );
            }
            LaneMsg::PrepareDdlResp {
                coord_id,
                lane_idx,
                result,
            } => {
                self.on_prepare_ddl_resp(coord_id, lane_idx, result, now);
            }
            LaneMsg::CommitDdl {
                from_lane,
                coord_id,
                client_instance_id,
                request_id,
            } => {
                self.handle_local_commit_ddl(from_lane, coord_id, client_instance_id, request_id, now);
            }
            LaneMsg::CommitDdlResp {
                coord_id,
                lane_idx,
                result,
            } => {
                self.on_commit_ddl_resp(coord_id, lane_idx, result, now);
            }
            LaneMsg::AbortDdl {
                from_lane,
                coord_id,
                client_instance_id,
                request_id,
            } => {
                self.lane.abort_ddl(client_instance_id, request_id, now);
                self.send_mesh_or_warn(
                    from_lane,
                    LaneMsg::AbortDdlResp {
                        coord_id,
                        lane_idx: self.lane.lane_idx,
                    },
                    now,
                    "dropped AbortDdlResp on full mesh queue",
                );
            }
            LaneMsg::AbortDdlResp { coord_id, lane_idx } => {
                self.on_abort_ddl_resp(coord_id, lane_idx, now);
            }
            LaneMsg::DrainReq {
                from_lane,
                coord_id,
                timeout_ms,
            } => {
                self.handle_local_drain(from_lane, coord_id, timeout_ms, now);
            }
            LaneMsg::DrainResp {
                coord_id,
                lane_idx,
                drained_shards,
                ok,
            } => {
                self.on_drain_resp(coord_id, lane_idx, drained_shards, ok, now);
            }
        }
    }

    pub(super) fn needs_offlane_open(&self, shard_id: u64) -> bool {
        if self.lane.shards.contains(shard_id) {
            return false;
        }
        let Some(rec) = self.lane.routes.get_shard(shard_id) else {
            return false;
        };
        rec.state == "active"
            && rec.owner_node_id == self.lane.node_id
            && rec.effective_lane(self.lane.lanes) == self.lane.lane_idx
    }

    pub(super) fn dispatch_local_shard_req(
        &mut self,
        shard_id: u64,
        peer_key: u64,
        req: RpcRequest,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
    ) {
        if deadline_ms != 0 && now > deadline_ms {
            self.send_response(
                dest,
                self.err_resp(ErrorCode::Overloaded, "request deadline exceeded".to_string()),
                now,
            );
            return;
        }
        if LaneState::is_lease_fenced_rpc(&req) {
            if let Err(err) = self.lane.require_valid_host_lease(now) {
                self.send_response(dest, RpcResponse::Error(err), now);
                return;
            }
        }
        if let Some(rec) = self.lane.routes.get_shard(shard_id) {
            if rec.owner_node_id != self.lane.node_id
                || rec.effective_lane(self.lane.lanes) != self.lane.lane_idx
            {
                let latest_epoch = self.lane.routes.latest_route_epoch();
                self.send_response(
                    dest,
                    RpcResponse::Error(make_err_payload(
                        ErrorCode::NotOwner,
                        format!(
                            "shard {shard_id} owned by node {} lane {}, not node {} lane {}",
                            rec.owner_node_id, rec.owner_lane, self.lane.node_id, self.lane.lane_idx
                        ),
                        rec.route_epoch.max(latest_epoch),
                        rec.owner_node_id,
                        rec.owner_addr,
                    )),
                    now,
                );
                return;
            }
        }
        if self.needs_offlane_open(shard_id) {
            self.enqueue_shard_open(
                shard_id,
                WaitingOpen::Rpc {
                    peer_key,
                    req,
                    dest,
                    deadline_ms,
                },
            );
            return;
        }
        if let Some(shard) = self.lane.shards.get(shard_id) {
            if let Some(ref reason) = shard.wal_poisoned {
                self.send_response(
                    dest,
                    self.err_resp(ErrorCode::IoError, format!("shard {shard_id} WAL poisoned: {reason}")),
                    now,
                );
                return;
            }
            if shard.pending_evict
                && matches!(
                    req,
                    RpcRequest::Query { .. }
                        | RpcRequest::Exec { .. }
                        | RpcRequest::ExecBatch { .. }
                        | RpcRequest::TxBegin { .. }
                        | RpcRequest::ScanRange { .. }
                        | RpcRequest::SkipScanPrefixes { .. }
                )
            {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::NotOwner,
                        format!("shard {shard_id} is being evicted"),
                    ),
                    now,
                );
                return;
            }
            if shard.splitting {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::ShardSplitting,
                        format!("shard {shard_id} split in flight"),
                    ),
                    now,
                );
                return;
            }
            if shard.pending_wal_commit || shard.mutating_fiber_in_flight {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::Overloaded,
                        format!("shard {shard_id} has pending WAL commit or DML fiber"),
                    ),
                    now,
                );
                return;
            }
            if shard.active_query_readers > 0
                && !matches!(
                    req,
                    RpcRequest::Query { .. }
                        | RpcRequest::ScanRange { .. }
                        | RpcRequest::SkipScanPrefixes { .. }
                        | RpcRequest::QueryOutbox { .. }
                )
            {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::Overloaded,
                        format!("shard {shard_id} has active query reader"),
                    ),
                    now,
                );
                return;
            }
        }
        match req {
            RpcRequest::Exec {
                shard_id,
                route_epoch,
                client_instance_id,
                request_id,
                sql,
                params,
            } if self.lane.lfs_bridge.is_some() => {
                self.dispatch_async_exec(
                    shard_id,
                    route_epoch,
                    client_instance_id,
                    request_id,
                    sql,
                    params,
                    dest,
                    deadline_ms,
                    now,
                );
            }
            RpcRequest::ExecBatch {
                shard_id,
                route_epoch,
                client_instance_id,
                request_id,
                statements,
            } if self.lane.lfs_bridge.is_some() => {
                self.dispatch_async_exec_batch(
                    shard_id,
                    route_epoch,
                    client_instance_id,
                    request_id,
                    statements,
                    dest,
                    deadline_ms,
                    now,
                );
            }
            RpcRequest::TxStep {
                shard_id,
                tx_id,
                sql,
                params,
                savepoint_op,
            } if self.lane.lfs_bridge.is_some() => {
                self.dispatch_async_tx_step(
                    peer_key,
                    shard_id,
                    tx_id,
                    sql,
                    params,
                    savepoint_op,
                    dest,
                    deadline_ms,
                    now,
                );
            }
            RpcRequest::Query {
                shard_id,
                route_epoch,
                sql,
                params,
                limit,
                cursor,
            } if self.lane.lfs_bridge.is_some() => {
                self.dispatch_async_query(
                    shard_id,
                    route_epoch,
                    sql,
                    params,
                    limit,
                    cursor,
                    dest,
                    deadline_ms,
                    now,
                );
            }
            RpcRequest::ScanRange {
                shard_id,
                route_epoch,
                cf_id,
                low_key,
                high_key,
                limit,
            } if self.lane.lfs_bridge.is_some() => {
                self.dispatch_async_scan_range(
                    shard_id,
                    route_epoch,
                    cf_id,
                    low_key,
                    high_key,
                    limit,
                    dest,
                    deadline_ms,
                    now,
                );
            }
            RpcRequest::SkipScanPrefixes {
                shard_id,
                route_epoch,
                cf_id,
                prefix_len,
                start_key,
                limit,
            } if self.lane.lfs_bridge.is_some() => {
                self.dispatch_async_skip_scan(
                    shard_id,
                    route_epoch,
                    cf_id,
                    prefix_len,
                    start_key,
                    limit,
                    dest,
                    deadline_ms,
                    now,
                );
            }
            RpcRequest::Split {
                shard_id,
                split_key,
                client_instance_id,
                request_id,
            } => {
                self.dispatch_offlane_split(
                    shard_id,
                    split_key,
                    client_instance_id,
                    request_id,
                    dest,
                    now,
                );
            }
            RpcRequest::Compact {
                shard_id,
                cf_id,
                force_rewrite_clamped,
                major,
            } => {
                self.dispatch_offlane_compact(
                    shard_id,
                    cf_id,
                    force_rewrite_clamped,
                    major,
                    dest,
                    now,
                );
            }
            other => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.lane.dispatch_rpc_authorized(peer_key, other, now)
                })) {
                    Ok(resp) => {
                        self.finalize_with_wal_barrier(
                            shard_id,
                            WalDoneAction::Reply { dest, resp },
                            now,
                        );
                    }
                    Err(payload) => {
                        let msg = panic_payload_msg(payload);
                        self.record_lane_panic(shard_id, &msg, now);
                        self.lane.evict_poisoned_shard(shard_id, now);
                        self.send_response(
                            dest,
                            self.err_resp(
                                ErrorCode::IoError,
                                format!("internal error during shard RPC dispatch: {msg}"),
                            ),
                            now,
                        );
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_async_scan_range(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        cf_id: u32,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        limit: u32,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
    ) {
        let _ = self.lane.reap_shard_if_expired(shard_id, now);
        let Some(shard) = self.lane.shards.get(shard_id) else {
            let resp = self.lane.dispatch_rpc_authorized(
                0,
                RpcRequest::ScanRange {
                    shard_id,
                    route_epoch,
                    cf_id,
                    low_key,
                    high_key,
                    limit,
                },
                now,
            );
            self.send_response(dest, resp, now);
            return;
        };
        if shard.lock.is_held(now) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} is locked by an active transaction"),
                ),
                now,
            );
            return;
        }
        if let Err(r) = check_route_epoch(
            shard.route_epoch,
            route_epoch,
            self.lane.node_id,
            &self.lane.owner_addr,
        ) {
            self.send_response(dest, r, now);
            return;
        }
        let Some(bridge) = self.lane.lfs_bridge.as_ref() else {
            return;
        };
        let aio = bridge.async_sst_io(shard_id);
        let db = shard.db.clone();
        let owner_addr = self.lane.owner_addr.clone();
        let cap = if limit == 0 {
            MAX_ROWS_PER_PAGE
        } else {
            (limit as usize).min(MAX_ROWS_PER_PAGE)
        };
        let latest_epoch = self.lane.routes.latest_route_epoch();
        let node_id = self.lane.node_id;
        let fiber = GenericFiber::spawn(move |api| {
            match execute_scan_range_async(
                &db,
                cf_id,
                &low_key,
                &high_key,
                cap,
                aio.as_ref(),
                || {
                    let _ = api.yield_op(DbFiberOp::SstIoPump);
                    Ok(())
                },
            ) {
                Ok((pairs, has_more)) => RpcResponse::ScanRange { pairs, has_more },
                Err(e) => RpcResponse::Error(make_err_payload(
                    ErrorCode::IoError,
                    e,
                    latest_epoch,
                    node_id,
                    owner_addr,
                )),
            }
        });
        self.start_read_fiber(shard_id, dest, deadline_ms, now, fiber, "ScanRange");
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_async_skip_scan(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        cf_id: u32,
        prefix_len: u32,
        start_key: Vec<u8>,
        limit: u32,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
    ) {
        if prefix_len == 0 {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::InvalidArgument,
                    "prefix_len must be > 0".to_string(),
                ),
                now,
            );
            return;
        }
        let _ = self.lane.reap_shard_if_expired(shard_id, now);
        let Some(shard) = self.lane.shards.get(shard_id) else {
            let resp = self.lane.dispatch_rpc_authorized(
                0,
                RpcRequest::SkipScanPrefixes {
                    shard_id,
                    route_epoch,
                    cf_id,
                    prefix_len,
                    start_key,
                    limit,
                },
                now,
            );
            self.send_response(dest, resp, now);
            return;
        };
        if shard.lock.is_held(now) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} is locked by an active transaction"),
                ),
                now,
            );
            return;
        }
        if let Err(r) = check_route_epoch(
            shard.route_epoch,
            route_epoch,
            self.lane.node_id,
            &self.lane.owner_addr,
        ) {
            self.send_response(dest, r, now);
            return;
        }
        let Some(bridge) = self.lane.lfs_bridge.as_ref() else {
            return;
        };
        let aio = bridge.async_sst_io(shard_id);
        let db = shard.db.clone();
        let owner_addr = self.lane.owner_addr.clone();
        let cap = if limit == 0 {
            MAX_PREFIXES_PER_SKIP_SCAN
        } else {
            (limit as usize).min(MAX_PREFIXES_PER_SKIP_SCAN)
        };
        let plen = prefix_len as usize;
        let latest_epoch = self.lane.routes.latest_route_epoch();
        let node_id = self.lane.node_id;
        let fiber = GenericFiber::spawn(move |api| {
            match execute_skip_scan_async(&db, cf_id, plen, &start_key, cap, aio.as_ref(), || {
                let _ = api.yield_op(DbFiberOp::SstIoPump);
                Ok(())
            }) {
                Ok((prefixes, has_more)) => RpcResponse::SkipScanPrefixes { prefixes, has_more },
                Err(e) => RpcResponse::Error(make_err_payload(
                    ErrorCode::IoError,
                    e,
                    latest_epoch,
                    node_id,
                    owner_addr,
                )),
            }
        });
        self.start_read_fiber(shard_id, dest, deadline_ms, now, fiber, "SkipScanPrefixes");
    }

    fn start_read_fiber(
        &mut self,
        shard_id: u64,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
        mut fiber: GenericFiber<DbFiberOp, crate::lane::DbFiberOutcome, RpcResponse>,
        label: &str,
    ) {
        let start_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fiber.start()));
        match start_res {
            Ok(GenericFiberStatus::Done(resp)) => self.send_response(dest, resp, now),
            Ok(GenericFiberStatus::Waiting(_)) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.active_query_readers = shard.active_query_readers.saturating_add(1);
                }
                let q_deadline = if deadline_ms != 0 {
                    deadline_ms
                } else {
                    now.saturating_add(self.lane.cfg.reply_timeout_ms.max(100))
                };
                self.query_fibers.push(PendingQueryFiber {
                    shard_id,
                    dest,
                    deadline_ms: q_deadline,
                    fiber,
                });
            }
            Err(payload) => {
                let msg = panic_payload_msg(payload);
                self.record_lane_panic(shard_id, &msg, now);
                self.lane.evict_poisoned_shard(shard_id, now);
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::IoError,
                        format!("internal error during {label} execution: {msg}"),
                    ),
                    now,
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_async_query(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        sql: String,
        params: Vec<morzedb_proto::SqlValue>,
        limit: u32,
        cursor: Vec<u8>,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
    ) {
        if let Err(err) = self.lane.require_valid_host_lease(now) {
            self.send_response(dest, RpcResponse::Error(err), now);
            return;
        }
        let latest_epoch = self.lane.routes.latest_route_epoch();
        if let Some(rec) = self.lane.routes.get_shard(shard_id) {
            if rec.owner_node_id != self.lane.node_id
                || rec.effective_lane(self.lane.lanes) != self.lane.lane_idx
            {
                self.send_response(
                    dest,
                    RpcResponse::Error(make_err_payload(
                        ErrorCode::NotOwner,
                        format!(
                            "shard {shard_id} owned by node {} lane {}, not node {} lane {}",
                            rec.owner_node_id, rec.owner_lane, self.lane.node_id, self.lane.lane_idx
                        ),
                        rec.route_epoch.max(latest_epoch),
                        rec.owner_node_id,
                        rec.owner_addr,
                    )),
                    now,
                );
                return;
            }
        }
        match classify_sql(&sql) {
            Ok(SqlKind::ReadOnly) => {}
            Ok(other) => {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::InvalidArgument,
                        format!("Query only permits read-only SELECT/VALUES (got {other:?})"),
                    ),
                    now,
                );
                return;
            }
            Err(e) => {
                self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, e), now);
                return;
            }
        }
        let offset = match decode_query_cursor(&cursor) {
            Ok(o) => o as usize,
            Err(e) => {
                self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, e), now);
                return;
            }
        };
        let _ = self.lane.reap_shard_if_expired(shard_id, now);
        let Some(shard) = self.lane.shards.get(shard_id) else {
            let resp = self.lane.dispatch_rpc_authorized(
                0,
                RpcRequest::Query {
                    shard_id,
                    route_epoch,
                    sql,
                    params,
                    limit,
                    cursor,
                },
                now,
            );
            self.send_response(dest, resp, now);
            return;
        };
        if let Err(r) = check_route_epoch(
            shard.route_epoch,
            route_epoch,
            self.lane.node_id,
            &self.lane.owner_addr,
        ) {
            self.send_response(dest, r, now);
            return;
        }
        if shard.lock.is_held(now) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} is locked by an active transaction"),
                ),
                now,
            );
            return;
        }
        let db = shard.db.clone();
        let owner_addr = self.lane.owner_addr.clone();
        let max_vm_steps = self.lane.cfg.max_vm_steps;
        let page_limit = if limit == 0 {
            MAX_ROWS_PER_PAGE
        } else {
            (limit as usize).min(MAX_ROWS_PER_PAGE)
        };
        let latest_epoch = self.lane.routes.latest_route_epoch();
        let node_id = self.lane.node_id;
        let mut fiber = GenericFiber::spawn(move |api| {
            let res = execute_query_bounded_async_owned(
                &db,
                &sql,
                params,
                page_limit,
                offset,
                max_vm_steps,
                || {
                    let _ = api.yield_op(DbFiberOp::SstIoPump);
                    Ok(())
                },
            );
            match res {
                Ok((columns, rows, has_more)) => {
                    let next_cursor = if has_more {
                        encode_query_cursor(offset.saturating_add(rows.len()) as u64)
                    } else {
                        Vec::new()
                    };
                    RpcResponse::Query {
                        columns,
                        rows,
                        next_cursor,
                        has_more,
                    }
                }
                Err(e) => RpcResponse::Error(make_err_payload(
                    ErrorCode::SqlError,
                    e,
                    latest_epoch,
                    node_id,
                    owner_addr,
                )),
            }
        });
        let start_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fiber.start()));
        match start_res {
            Ok(GenericFiberStatus::Done(resp)) => self.send_response(dest, resp, now),
            Ok(GenericFiberStatus::Waiting(_)) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.active_query_readers = shard.active_query_readers.saturating_add(1);
                }
                let q_deadline = if deadline_ms != 0 {
                    deadline_ms
                } else {
                    now.saturating_add(self.lane.cfg.reply_timeout_ms.max(100))
                };
                self.query_fibers.push(PendingQueryFiber {
                    shard_id,
                    dest,
                    deadline_ms: q_deadline,
                    fiber,
                });
            }
            Err(payload) => {
                let msg = panic_payload_msg(payload);
                self.record_lane_panic(shard_id, &msg, now);
                self.lane.evict_poisoned_shard(shard_id, now);
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::IoError,
                        format!("internal error during query execution: {msg}"),
                    ),
                    now,
                );
            }
        }
    }

    fn dispatch_offlane_split(
        &mut self,
        parent_shard_id: u64,
        split_key: Vec<u8>,
        client_instance_id: u64,
        request_id: u64,
        dest: ReplyDest,
        now: u64,
    ) {
        if let Err(err) = self.lane.require_valid_host_lease(now) {
            self.send_response(dest, RpcResponse::Error(err), now);
            return;
        }
        if let Some(DedupeOutcome::Split {
            left_shard_id,
            right_shard_id,
            route_epoch,
        }) = self.lane.split_dedupe.get(client_instance_id, request_id)
        {
            if let Some(m) = self.lane.metrics.as_mut() {
                m.inc_counter_id(CTR_DEDUPE_HITS);
            }
            self.send_response(
                dest,
                RpcResponse::Split {
                    left_shard_id: *left_shard_id,
                    right_shard_id: *right_shard_id,
                    route_epoch: *route_epoch,
                },
                now,
            );
            return;
        }
        let _ = self.lane.reap_shard_if_expired(parent_shard_id, now);
        let Some(parent) = self.lane.shards.get(parent_shard_id) else {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::InvalidArgument,
                    format!("unknown or closed shard {parent_shard_id}"),
                ),
                now,
            );
            return;
        };
        if parent.splitting {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::ShardSplitting,
                    format!("parent shard {parent_shard_id} split already in flight"),
                ),
                now,
            );
            return;
        }
        if parent.flush_in_flight
            || parent.compact_in_flight
            || parent.pending_wal_commit
            || parent.mutating_fiber_in_flight
        {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("parent shard {parent_shard_id} has background work in flight"),
                ),
                now,
            );
            return;
        }
        if parent.lock.is_held(now) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("parent shard {parent_shard_id} locked by active transaction"),
                ),
                now,
            );
            return;
        }
        if parent.pending_reload.is_some() {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("parent shard {parent_shard_id} has pending manifest reload"),
                ),
                now,
            );
            return;
        }
        if let Some(group_info) = self
            .lane
            .routes
            .table_groups_info()
            .into_iter()
            .find(|g| g.group_id == parent.group_id)
        {
            let all_tables: Vec<_> = parent
                .catalog
                .groups()
                .flat_map(|g| g.tables.values().cloned())
                .collect();
            let split_err =
                if let Some(group_meta) = parent.catalog.get_group(&group_info.group_name) {
                    validate_supported_split(group_meta, &all_tables, &split_key).err()
                } else {
                    parent.catalog.groups().find_map(|group_meta| {
                        validate_supported_split(group_meta, &all_tables, &split_key).err()
                    })
                };
            if let Some(e) = split_err {
                self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, e), now);
                return;
            }
        }
        let (base_manifest, flushed_wal_seg, flushed_tx_seq, catalog_bytes, prev_ptr) = {
            let lm = match parent.db.engine.with_lsm(|l| l.manifest().clone()) {
                Ok(m) => m,
                Err(e) => {
                    self.send_response(
                        dest,
                        self.err_resp(ErrorCode::IoError, e.to_string()),
                        now,
                    );
                    return;
                }
            };
            let cat = match encode_catalog_bytes(&parent.catalog) {
                Ok(b) => b,
                Err(e) => {
                    self.send_response(dest, self.err_resp(ErrorCode::IoError, e), now);
                    return;
                }
            };
            (
                lm,
                parent.wal_seg_seq,
                parent.next_tx_seq.saturating_sub(1),
                cat,
                parent.manifest_ptr,
            )
        };
        let flush_batch = match self.lane.build_flush_batch_in_memory(parent_shard_id, now) {
            Ok(b) => b.map(Box::new),
            Err(e) => {
                self.send_response(dest, self.err_resp(ErrorCode::IoError, e), now);
                return;
            }
        };
        let req_id = self.alloc_id();
        if let Some(p) = self.lane.shards.get_mut(parent_shard_id) {
            p.splitting = true;
        }
        if !self.push_offload(BgOffloadReq::SplitShard {
            req_id,
            parent_shard_id,
            split_key,
            flush_batch,
            base_manifest,
            flushed_wal_seg,
            flushed_tx_seq,
            catalog_bytes,
            prev_ptr,
        }) {
            if let Some(p) = self.lane.shards.get_mut(parent_shard_id) {
                p.splitting = false;
            }
            self.lane.abort_flush_in_flight(parent_shard_id);
            self.send_response(
                dest,
                self.err_resp(ErrorCode::Overloaded, "offload queue full".to_string()),
                now,
            );
            return;
        }
        self.pending_bg.insert(
            req_id,
            PendingBgOp::Split {
                dest,
                parent_shard_id,
                client_instance_id,
                request_id,
            },
        );
    }

    fn dispatch_offlane_compact(
        &mut self,
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
        dest: ReplyDest,
        now: u64,
    ) {
        if let Err(err) = self.lane.require_valid_host_lease(now) {
            self.send_response(dest, RpcResponse::Error(err), now);
            return;
        }
        let _ = self.lane.reap_shard_if_expired(shard_id, now);
        let (needs_flush, prev_ptr, base_manifest, catalog_bytes) = {
            let Some(shard) = self.lane.shards.get(shard_id) else {
                self.send_response(
                    dest,
                    self.err_resp(ErrorCode::InvalidArgument, format!("shard {shard_id} not open")),
                    now,
                );
                return;
            };
            if shard.flush_in_flight
                || shard.compact_in_flight
                || shard.splitting
                || shard.pending_wal_commit
                || shard.mutating_fiber_in_flight
            {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::Overloaded,
                        format!("shard {shard_id} has flush/compaction/split/DML in flight"),
                    ),
                    now,
                );
                return;
            }
            if shard.pending_reload.is_some() {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::Overloaded,
                        format!("shard {shard_id} has pending manifest reload"),
                    ),
                    now,
                );
                return;
            }
            let cat = match encode_catalog_bytes(&shard.catalog) {
                Ok(b) => b,
                Err(e) => {
                    self.send_response(dest, self.err_resp(ErrorCode::IoError, e), now);
                    return;
                }
            };
            let lm = match shard.db.engine.with_lsm(|l| l.manifest().clone()) {
                Ok(m) => m,
                Err(e) => {
                    self.send_response(
                        dest,
                        self.err_resp(ErrorCode::IoError, e.to_string()),
                        now,
                    );
                    return;
                }
            };
            (
                shard.manifest_ptr.is_none() || shard.dirty,
                shard.manifest_ptr,
                lm,
                cat,
            )
        };
        if needs_flush {
            match self.lane.build_flush_batch_in_memory(shard_id, now) {
                Ok(Some(batch)) => {
                    let dropped_snap = batch.dropped_cfs_snapshot.clone();
                    let ssts_snap = batch.uncommitted_ssts_snapshot.clone();
                    let req_id = self.alloc_id();
                    if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                        shard.compact_in_flight = true;
                    }
                    if !self.push_offload(BgOffloadReq::FlushBuiltSsts {
                        req_id,
                        batch: Box::new(batch),
                        trim_wal: true,
                    }) {
                        if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                            shard.compact_in_flight = false;
                        }
                        self.lane.abort_flush_in_flight(shard_id);
                        self.send_response(
                            dest,
                            self.err_resp(ErrorCode::Overloaded, "offload queue full".to_string()),
                            now,
                        );
                        return;
                    }
                    self.pending_bg.insert(
                        req_id,
                        PendingBgOp::CompactFlush {
                            dest,
                            shard_id,
                            cf_id,
                            force_rewrite_clamped,
                            major,
                            dropped_cfs_snapshot: dropped_snap,
                            uncommitted_ssts_snapshot: ssts_snap,
                        },
                    );
                    return;
                }
                Ok(None) => {}
                Err(e) => {
                    self.send_response(dest, self.err_resp(ErrorCode::IoError, e), now);
                    return;
                }
            }
        }
        let Some(ptr) = prev_ptr else {
            self.send_response(
                dest,
                RpcResponse::Compact {
                    files_compacted: 0,
                    bytes_rewritten: 0,
                },
                now,
            );
            return;
        };
        let req_id = self.alloc_id();
        if let Some(shard) = self.lane.shards.get_mut(shard_id) {
            shard.compact_in_flight = true;
        }
        if !self.push_offload(BgOffloadReq::CompactShard {
            req_id,
            shard_id,
            cf_id,
            force_rewrite_clamped,
            major,
            prev_ptr: ptr,
            base_manifest,
            catalog_bytes,
        }) {
            if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                shard.compact_in_flight = false;
            }
            self.send_response(
                dest,
                self.err_resp(ErrorCode::Overloaded, "offload queue full".to_string()),
                now,
            );
            return;
        }
        self.pending_bg
            .insert(req_id, PendingBgOp::CompactRun { dest, shard_id });
    }

    fn is_shard_l0_backpressured(&self, shard_id: u64) -> bool {
        let Some(shard) = self.lane.shards.get(shard_id) else {
            return false;
        };
        shard
            .db
            .engine
            .with_lsm(|lsm| {
                lsm.is_l0_backpressured(0)
                    || lsm
                        .manifest()
                        .extra_cfs
                        .keys()
                        .any(|&cf| lsm.is_l0_backpressured(cf))
            })
            .unwrap_or(false)
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_async_exec(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        client_instance_id: u64,
        request_id: u64,
        sql: String,
        params: Vec<SqlValue>,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
    ) {
        if self.is_shard_l0_backpressured(shard_id) {
            self.maybe_trigger_auto_compaction(shard_id, now);
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    "L0 backpressure threshold exceeded".to_string(),
                ),
                now,
            );
            return;
        }
        if self.lane.is_memtable_backpressured() {
            self.maybe_trigger_memtable_flushes(now);
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    "lane memtable budget exceeded; flush in progress".to_string(),
                ),
                now,
            );
            return;
        }
        let owner_addr = self.lane.owner_addr.as_str();
        let node_id = self.lane.node_id;
        let max_vm_steps = self.lane.cfg.max_vm_steps;
        let Some(shard) = self.lane.shards.get_mut(shard_id) else {
            let resp = self.lane.dispatch_rpc_authorized(
                0,
                RpcRequest::Exec {
                    shard_id,
                    route_epoch,
                    client_instance_id,
                    request_id,
                    sql,
                    params,
                },
                now,
            );
            self.finalize_with_wal_barrier(shard_id, WalDoneAction::Reply { dest, resp }, now);
            return;
        };
        if let Err(r) = check_route_epoch(shard.route_epoch, route_epoch, node_id, &owner_addr) {
            self.send_response(dest, r, now);
            return;
        }
        match shard.dedupe.get(client_instance_id, request_id) {
            Some(DedupeOutcome::Exec {
                rows_affected,
                last_insert_rowid,
            }) => {
                let resp = RpcResponse::Exec {
                    rows_affected: *rows_affected,
                    last_insert_rowid: *last_insert_rowid,
                };
                if let Some(m) = self.lane.metrics.as_mut() {
                    m.inc_counter_id(CTR_DEDUPE_HITS);
                }
                self.send_response(dest, resp, now);
                return;
            }
            Some(_) => {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::InvalidArgument,
                        "idempotency key already used for a different RPC operation".to_string(),
                    ),
                    now,
                );
                return;
            }
            None => {}
        }
        if shard.lock.is_held(now) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} is locked by an active transaction"),
                ),
                now,
            );
            return;
        }
        let stmts = match parse_statements(&sql) {
            Ok(s) => s,
            Err(e) => {
                self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, e.to_string()), now);
                return;
            }
        };
        if let Err((code, msg)) = validate_dml_only_stmts(&stmts, true) {
            self.send_response(dest, self.err_resp(code, msg), now);
            return;
        }
        if !params.is_empty() && stmts.len() > 1 {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::InvalidArgument,
                    "positional parameters are only supported for single-statement Exec"
                        .to_string(),
                ),
                now,
            );
            return;
        }
        let mut sql_stmts = Vec::with_capacity(stmts.len());
        for stmt in stmts {
            match stmt {
                MorzeStmt::Sql(s) => sql_stmts.push(s),
                other => {
                    self.send_response(
                        dest,
                        self.err_resp(
                            ErrorCode::InvalidArgument,
                            format!("unsupported statement in Exec: {other:?}"),
                        ),
                        now,
                    );
                    return;
                }
            }
        }
        let snap = shard.snapshot_exec_state();
        if let Err(e) = shard.db.execute("BEGIN") {
            self.send_response(
                dest,
                self.err_resp(ErrorCode::SqlError, format!("BEGIN failed: {e}")),
                now,
            );
            return;
        }
        shard.mutating_fiber_in_flight = true;
        let db = shard.db.clone();
        let fiber = GenericFiber::spawn(move |api| {
            let mut total_rows = 0u64;
            let mut last_rowid = 0i64;
            let single = sql_stmts.len() == 1;
            let mut single_params = if single { Some(params) } else { None };
            for (idx, s) in sql_stmts.iter().enumerate() {
                let p = if idx == 0 {
                    single_params.take().unwrap_or_default()
                } else {
                    Vec::new()
                };
                match execute_step_bounded_async_owned(
                    &db,
                    s,
                    p,
                    MAX_ROWS_PER_PAGE,
                    max_vm_steps,
                    || {
                        let _ = api.yield_op(DbFiberOp::SstIoPump);
                        Ok(())
                    },
                ) {
                    Ok((changes, rowid, _, _)) => {
                        total_rows = total_rows.saturating_add(changes);
                        last_rowid = rowid;
                    }
                    Err(e) => return DmlFiberResult::Exec(Err(e)),
                }
            }
            DmlFiberResult::Exec(Ok((total_rows, last_rowid)))
        });
        self.start_dml_fiber(
            shard_id,
            dest,
            deadline_ms,
            now,
            DmlFiberKind::Exec {
                client_instance_id,
                request_id,
                snap,
            },
            fiber,
            "Exec",
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_async_exec_batch(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        client_instance_id: u64,
        request_id: u64,
        statements: Vec<BatchStmt>,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
    ) {
        if statements.is_empty() {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::InvalidArgument,
                    "ExecBatch requires at least one statement".to_string(),
                ),
                now,
            );
            return;
        }
        if statements.len() > MAX_BATCH_STMTS {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::InvalidArgument,
                    format!(
                        "ExecBatch statement count {} exceeds max {MAX_BATCH_STMTS}",
                        statements.len()
                    ),
                ),
                now,
            );
            return;
        }
        if self.is_shard_l0_backpressured(shard_id) {
            self.maybe_trigger_auto_compaction(shard_id, now);
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    "L0 backpressure threshold exceeded".to_string(),
                ),
                now,
            );
            return;
        }
        if self.lane.is_memtable_backpressured() {
            self.maybe_trigger_memtable_flushes(now);
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    "lane memtable budget exceeded; flush in progress".to_string(),
                ),
                now,
            );
            return;
        }
        let mut parsed_items: Vec<(String, Vec<SqlValue>)> = Vec::with_capacity(statements.len());
        for stmt in &statements {
            let parsed = match parse_statements(&stmt.sql) {
                Ok(s) => s,
                Err(e) => {
                    self.send_response(
                        dest,
                        self.err_resp(ErrorCode::InvalidArgument, e.to_string()),
                        now,
                    );
                    return;
                }
            };
            if let Err((code, msg)) = validate_dml_only_stmts(&parsed, false) {
                self.send_response(dest, self.err_resp(code, msg), now);
                return;
            }
            match parsed.into_iter().next() {
                Some(MorzeStmt::Sql(s)) => parsed_items.push((s, stmt.params.clone())),
                other => {
                    self.send_response(
                        dest,
                        self.err_resp(
                            ErrorCode::InvalidArgument,
                            format!("unsupported statement in ExecBatch: {other:?}"),
                        ),
                        now,
                    );
                    return;
                }
            }
        }
        let owner_addr = self.lane.owner_addr.as_str();
        let node_id = self.lane.node_id;
        let max_vm_steps = self.lane.cfg.max_vm_steps;
        let Some(shard) = self.lane.shards.get_mut(shard_id) else {
            let resp = self.lane.dispatch_rpc_authorized(
                0,
                RpcRequest::ExecBatch {
                    shard_id,
                    route_epoch,
                    client_instance_id,
                    request_id,
                    statements,
                },
                now,
            );
            self.finalize_with_wal_barrier(shard_id, WalDoneAction::Reply { dest, resp }, now);
            return;
        };
        if let Err(r) = check_route_epoch(shard.route_epoch, route_epoch, node_id, &owner_addr) {
            self.send_response(dest, r, now);
            return;
        }
        match shard.dedupe.get(client_instance_id, request_id) {
            Some(DedupeOutcome::ExecBatch { results, tx_seq }) => {
                let resp = RpcResponse::ExecBatch {
                    results: results.clone(),
                    tx_seq: *tx_seq,
                };
                if let Some(m) = self.lane.metrics.as_mut() {
                    m.inc_counter_id(CTR_DEDUPE_HITS);
                }
                self.send_response(dest, resp, now);
                return;
            }
            Some(_) => {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::InvalidArgument,
                        "idempotency key already used for a different RPC operation".to_string(),
                    ),
                    now,
                );
                return;
            }
            None => {}
        }
        if shard.lock.is_held(now) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} is locked by an active transaction"),
                ),
                now,
            );
            return;
        }
        let snap = shard.snapshot_exec_state();
        if let Err(e) = shard.db.execute("BEGIN") {
            self.send_response(
                dest,
                self.err_resp(ErrorCode::SqlError, format!("BEGIN failed: {e}")),
                now,
            );
            return;
        }
        shard.mutating_fiber_in_flight = true;
        let db = shard.db.clone();
        let fiber = GenericFiber::spawn(move |api| {
            let mut results = Vec::with_capacity(parsed_items.len());
            let mut total_rows = 0u64;
            for (s, p) in parsed_items {
                match execute_step_bounded_async_owned(
                    &db,
                    &s,
                    p,
                    MAX_ROWS_PER_PAGE,
                    max_vm_steps,
                    || {
                        let _ = api.yield_op(DbFiberOp::SstIoPump);
                        Ok(())
                    },
                ) {
                    Ok((changes, rowid, _, _)) => {
                        total_rows = total_rows.saturating_add(changes);
                        results.push(BatchStmtResult {
                            rows_affected: changes,
                            last_insert_rowid: rowid,
                        });
                    }
                    Err(e) => return DmlFiberResult::ExecBatch(Err(e)),
                }
            }
            DmlFiberResult::ExecBatch(Ok((total_rows, results)))
        });
        self.start_dml_fiber(
            shard_id,
            dest,
            deadline_ms,
            now,
            DmlFiberKind::ExecBatch {
                client_instance_id,
                request_id,
                snap,
            },
            fiber,
            "ExecBatch",
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_async_tx_step(
        &mut self,
        peer_key: u64,
        shard_id: u64,
        tx_id: u64,
        sql: String,
        params: Vec<SqlValue>,
        savepoint_op: SavepointOp,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
    ) {
        let _ = self.lane.reap_shard_if_expired(shard_id, now);
        let Some((entry_shard_id, entry_peer_key, expires_at_ms)) = self
            .lane
            .txs
            .get(tx_id)
            .map(|e| (e.shard_id, e.peer_key, e.expires_at_ms))
        else {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::TxExpired,
                    format!("transaction {tx_id} not found or expired"),
                ),
                now,
            );
            return;
        };
        if entry_peer_key != peer_key {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::PermissionDenied,
                    format!("transaction {tx_id} belongs to a different peer"),
                ),
                now,
            );
            return;
        }
        if entry_shard_id != shard_id {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::InvalidArgument,
                    format!("transaction {tx_id} belongs to shard {entry_shard_id}, not {shard_id}"),
                ),
                now,
            );
            return;
        }
        if now >= expires_at_ms {
            self.lane.txs.remove(tx_id);
            if self
                .lane
                .shards
                .get(shard_id)
                .is_some_and(|s| s.lock.owner() == Some(tx_id))
            {
                if self.lane.rollback_shard_or_evict(shard_id, now, true, false) {
                    if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                        shard.lock.release(tx_id);
                        let _ = shard.apply_pending_reload(now);
                    }
                }
            }
            self.send_response(
                dest,
                self.err_resp(ErrorCode::TxExpired, format!("transaction {tx_id} expired")),
                now,
            );
            return;
        }
        if !sql.trim().is_empty() {
            let parsed = match parse_statements(&sql) {
                Ok(s) => s,
                Err(e) => {
                    self.send_response(
                        dest,
                        self.err_resp(ErrorCode::InvalidArgument, e.to_string()),
                        now,
                    );
                    return;
                }
            };
            if let Err((code, msg)) = validate_dml_only_stmts(&parsed, false) {
                self.send_response(dest, self.err_resp(code, msg), now);
                return;
            }
        }
        let max_vm_steps = self.lane.cfg.max_vm_steps;
        let Some(shard) = self.lane.shards.get_mut(shard_id) else {
            self.send_response(
                dest,
                self.err_resp(ErrorCode::TxExpired, format!("shard {shard_id} closed")),
                now,
            );
            return;
        };
        if !shard.lock.check_owner(tx_id, now) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::TxExpired,
                    format!("transaction {tx_id} lost lock on shard {shard_id}"),
                ),
                now,
            );
            return;
        }
        match savepoint_op {
            SavepointOp::None => {}
            SavepointOp::Begin(ref name) => {
                if let Err(e) = validate_savepoint_name(name) {
                    self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, e), now);
                    return;
                }
                let cmd = format!("SAVEPOINT {}", quote_ident(name));
                if let Err(e) = shard.db.execute(&cmd) {
                    self.send_response(dest, self.err_resp(ErrorCode::SqlError, e.to_string()), now);
                    return;
                }
                if let Some(tx) = self.lane.txs.get_mut(tx_id) {
                    tx.savepoints.push(name.clone());
                }
            }
            SavepointOp::Release(ref name) => {
                if let Err(e) = validate_savepoint_name(name) {
                    self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, e), now);
                    return;
                }
                let cmd = format!("RELEASE SAVEPOINT {}", quote_ident(name));
                if let Err(e) = shard.db.execute(&cmd) {
                    self.send_response(dest, self.err_resp(ErrorCode::SqlError, e.to_string()), now);
                    return;
                }
                if let Some(tx) = self.lane.txs.get_mut(tx_id) {
                    tx.savepoints.retain(|sp| sp != name);
                }
            }
            SavepointOp::RollbackTo(ref name) => {
                if let Err(e) = validate_savepoint_name(name) {
                    self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, e), now);
                    return;
                }
                let cmd = format!("ROLLBACK TO SAVEPOINT {}", quote_ident(name));
                if let Err(e) = shard.db.execute(&cmd) {
                    self.send_response(dest, self.err_resp(ErrorCode::SqlError, e.to_string()), now);
                    return;
                }
            }
        }
        if sql.trim().is_empty() {
            self.send_response(
                dest,
                RpcResponse::TxStep {
                    rows_affected: 0,
                    columns: Vec::new(),
                    rows: Vec::new(),
                },
                now,
            );
            return;
        }
        shard.mutating_fiber_in_flight = true;
        let db = shard.db.clone();
        let fiber = GenericFiber::spawn(move |api| {
            match execute_step_bounded_async_owned(
                &db,
                &sql,
                params,
                MAX_ROWS_PER_PAGE,
                max_vm_steps,
                || {
                    let _ = api.yield_op(DbFiberOp::SstIoPump);
                    Ok(())
                },
            ) {
                Ok((rows_affected, _, columns, rows)) => {
                    DmlFiberResult::TxStep(Ok((rows_affected, columns, rows)))
                }
                Err(e) => DmlFiberResult::TxStep(Err(e)),
            }
        });
        self.start_dml_fiber(
            shard_id,
            dest,
            deadline_ms,
            now,
            DmlFiberKind::TxStep,
            fiber,
            "TxStep",
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn start_dml_fiber(
        &mut self,
        shard_id: u64,
        dest: ReplyDest,
        deadline_ms: u64,
        now: u64,
        kind: DmlFiberKind,
        mut fiber: GenericFiber<DbFiberOp, crate::lane::DbFiberOutcome, DmlFiberResult>,
        label: &str,
    ) {
        let start_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fiber.start()));
        match start_res {
            Ok(GenericFiberStatus::Done(result)) => {
                self.finish_dml_fiber(shard_id, kind, result, dest, now);
            }
            Ok(GenericFiberStatus::Waiting(_)) => {
                let d_deadline = if deadline_ms != 0 {
                    deadline_ms
                } else {
                    now.saturating_add(self.lane.cfg.reply_timeout_ms.max(100))
                };
                self.dml_fibers.push(PendingDmlFiber {
                    shard_id,
                    dest,
                    deadline_ms: d_deadline,
                    kind,
                    fiber,
                });
            }
            Err(payload) => {
                let msg = panic_payload_msg(payload);
                self.abort_dml_fiber(
                    shard_id,
                    kind,
                    ErrorCode::IoError,
                    format!("internal error during {label} execution: {msg}"),
                    dest,
                    now,
                    true,
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn abort_dml_fiber(
        &mut self,
        shard_id: u64,
        kind: DmlFiberKind,
        code: ErrorCode,
        message: String,
        dest: ReplyDest,
        now: u64,
        is_panic: bool,
    ) {
        if is_panic {
            self.record_lane_panic(shard_id, &message, now);
        }
        let rollback_snap = if let Some(shard) = self.lane.shards.get_mut(shard_id) {
            shard.mutating_fiber_in_flight = false;
            match kind {
                DmlFiberKind::Exec { snap, .. } | DmlFiberKind::ExecBatch { snap, .. } => {
                    Some(snap)
                }
                DmlFiberKind::TxStep => {
                    let _ = shard.apply_pending_reload(now);
                    None
                }
            }
        } else {
            None
        };
        if let Some(snap) = rollback_snap {
            if self
                .lane
                .rollback_shard_with_snap_or_evict(shard_id, now, true, Some(snap), true)
            {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    let _ = shard.apply_pending_reload(now);
                }
            }
        }
        self.lane.shards.refresh_shard_memtable_bytes(shard_id);
        let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
        if is_panic {
            self.lane.evict_poisoned_shard(shard_id, now);
        }
        self.send_response(dest, self.err_resp(code, message), now);
    }

    pub(super) fn finish_dml_fiber(
        &mut self,
        shard_id: u64,
        kind: DmlFiberKind,
        result: DmlFiberResult,
        dest: ReplyDest,
        now: u64,
    ) {
        let wal_sink = self.lane.wal_sinks.get(&shard_id).cloned();
        let node_id = self.lane.node_id;
        match (kind, result) {
            (
                DmlFiberKind::Exec {
                    client_instance_id,
                    request_id,
                    snap,
                },
                DmlFiberResult::Exec(Ok((rows_affected, last_insert_rowid))),
            ) => {
                let commit_res = if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.mutating_fiber_in_flight = false;
                    shard.db.engine.set_pending_commit_meta_with_kind(
                        client_instance_id,
                        request_id,
                        rows_affected,
                        RESP_EXEC,
                    );
                    if let Err(e) = shard
                        .db
                        .execute("COMMIT")
                        .and_then(|()| shard.db.engine.commit())
                    {
                        let epoch = shard.route_epoch;
                        if self.lane.rollback_shard_with_snap_or_evict(
                            shard_id,
                            now,
                            true,
                            Some(snap),
                            true,
                        ) {
                            if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                                let _ = shard.apply_pending_reload(now);
                            }
                        }
                        Err((epoch, format!("COMMIT failed: {e}")))
                    } else {
                        if let Ok(next_seq) = shard.db.engine.next_tx_seq() {
                            shard.next_tx_seq = next_seq;
                        }
                        if let Some(ws) = wal_sink {
                            shard.wal_seg_seq = shard.wal_seg_seq.max(ws.last_seg_seq());
                        }
                        shard.dirty = true;
                        shard.dedupe.insert(
                            client_instance_id,
                            request_id,
                            DedupeOutcome::Exec {
                                rows_affected,
                                last_insert_rowid,
                            },
                        );
                        let _ = shard.apply_pending_reload(now);
                        Ok(())
                    }
                } else {
                    Err((
                        self.lane.routes.latest_route_epoch(),
                        format!("shard {shard_id} closed"),
                    ))
                };
                self.lane.shards.refresh_shard_memtable_bytes(shard_id);
                match commit_res {
                    Ok(()) => {
                        if let Some(m) = self.lane.metrics.as_mut() {
                            m.inc_counter_id(CTR_EXEC_COMMITS);
                        }
                        let resp = RpcResponse::Exec {
                            rows_affected,
                            last_insert_rowid,
                        };
                        self.finalize_with_wal_barrier(
                            shard_id,
                            WalDoneAction::Reply { dest, resp },
                            now,
                        );
                    }
                    Err((epoch, msg)) => {
                        let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                        self.send_response(
                            dest,
                            RpcResponse::Error(make_err_payload(
                                ErrorCode::SqlError,
                                msg,
                                epoch,
                                node_id,
                                self.lane.owner_addr.clone(),
                            )),
                            now,
                        );
                    }
                }
            }
            (
                DmlFiberKind::Exec { snap, .. } | DmlFiberKind::ExecBatch { snap, .. },
                DmlFiberResult::Exec(Err(err_msg)) | DmlFiberResult::ExecBatch(Err(err_msg)),
            ) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.mutating_fiber_in_flight = false;
                }
                if self.lane.rollback_shard_with_snap_or_evict(
                    shard_id,
                    now,
                    true,
                    Some(snap),
                    true,
                ) {
                    if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                        let _ = shard.apply_pending_reload(now);
                    }
                }
                self.lane.shards.refresh_shard_memtable_bytes(shard_id);
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                self.send_response(dest, self.err_resp(ErrorCode::SqlError, err_msg), now);
            }
            (
                DmlFiberKind::ExecBatch {
                    client_instance_id,
                    request_id,
                    snap,
                },
                DmlFiberResult::ExecBatch(Ok((total_rows, results))),
            ) => {
                let commit_res = if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.mutating_fiber_in_flight = false;
                    shard.db.engine.set_pending_commit_meta_with_kind(
                        client_instance_id,
                        request_id,
                        total_rows,
                        RESP_EXEC_BATCH,
                    );
                    if let Err(e) = shard
                        .db
                        .execute("COMMIT")
                        .and_then(|()| shard.db.engine.commit())
                    {
                        let epoch = shard.route_epoch;
                        if self.lane.rollback_shard_with_snap_or_evict(
                            shard_id,
                            now,
                            true,
                            Some(snap),
                            true,
                        ) {
                            if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                                let _ = shard.apply_pending_reload(now);
                            }
                        }
                        Err((epoch, format!("COMMIT failed: {e}")))
                    } else {
                        let committed_seq = shard
                            .db
                            .engine
                            .next_tx_seq()
                            .map(|n| {
                                shard.next_tx_seq = n;
                                n.saturating_sub(1)
                            })
                            .unwrap_or(shard.next_tx_seq);
                        if let Some(ws) = wal_sink {
                            shard.wal_seg_seq = shard.wal_seg_seq.max(ws.last_seg_seq());
                        }
                        shard.dirty = true;
                        shard.dedupe.insert(
                            client_instance_id,
                            request_id,
                            DedupeOutcome::ExecBatch {
                                results: results.clone(),
                                tx_seq: committed_seq,
                            },
                        );
                        let _ = shard.apply_pending_reload(now);
                        Ok(committed_seq)
                    }
                } else {
                    Err((
                        self.lane.routes.latest_route_epoch(),
                        format!("shard {shard_id} closed"),
                    ))
                };
                self.lane.shards.refresh_shard_memtable_bytes(shard_id);
                match commit_res {
                    Ok(tx_seq) => {
                        if let Some(m) = self.lane.metrics.as_mut() {
                            m.inc_counter_id(CTR_EXEC_COMMITS);
                        }
                        let resp = RpcResponse::ExecBatch { results, tx_seq };
                        self.finalize_with_wal_barrier(
                            shard_id,
                            WalDoneAction::Reply { dest, resp },
                            now,
                        );
                    }
                    Err((epoch, msg)) => {
                        let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                        self.send_response(
                            dest,
                            RpcResponse::Error(make_err_payload(
                                ErrorCode::SqlError,
                                msg,
                                epoch,
                                node_id,
                                self.lane.owner_addr.clone(),
                            )),
                            now,
                        );
                    }
                }
            }
            (DmlFiberKind::TxStep, DmlFiberResult::TxStep(res)) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.mutating_fiber_in_flight = false;
                    let _ = shard.apply_pending_reload(now);
                }
                self.lane.shards.refresh_shard_memtable_bytes(shard_id);
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                let resp = match res {
                    Ok((rows_affected, columns, rows)) => RpcResponse::TxStep {
                        rows_affected,
                        columns,
                        rows,
                    },
                    Err(e) => self.err_resp(ErrorCode::SqlError, e),
                };
                self.send_response(dest, resp, now);
            }
            (kind, _) => {
                self.abort_dml_fiber(
                    shard_id,
                    kind,
                    ErrorCode::IoError,
                    "mismatched DML fiber kind and result".to_string(),
                    dest,
                    now,
                    false,
                );
            }
        }
    }
}
