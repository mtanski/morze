//! Per-lane non-blocking `io_uring` reactor loop driving `shinkansen`,
//! `LaneLfsBridge`, cooperative `GenericFiber`s, cross-lane `LaneMeshHandle` steering,
//! background worker channels, and `WakeDoorbell` parking.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use laneio::{ArmedDoorbell, Ring};
use morze_metrics::LaneMetricsWriter;
use morzedb_proto::{encode_response, ErrorCode, RpcResponse};
use reactor::{BroadcastReceiver, LaneMeshHandle, WakeReceiver, WakeSender};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, StatusCode};

use crate::backend::now_ms;
use crate::lane::{BgOffloadReq, LaneControl, LaneState};
use crate::lane_fs::WalAppendCompletion;
use crate::meta::RouteSnapshot;

use super::bg_maintenance::ServerBgResp;
use super::doorbell::{bytes_to_handler_outcome, IncomingQueue, IncomingRpc};
use super::lane_coord::{
    make_err_payload, DdlCoordState, DdlPhase, DrainCoordState, LaneMsg, LocalDrainState,
    PendingBgOp, PendingDdlWal, PendingDmlFiber, PendingFwdEntry, PendingQueryFiber,
    PendingWalCommit, ReplyDest, WaitingOpen, WalDoneAction,
};

pub(super) const WAKE_USER_DATA: u64 = 0xFFFF_0000_0000_0002;
pub(super) const WAKE_CANCEL_USER_DATA: u64 = 0xFFFF_0000_0000_0012;
const IDLE_WAIT_TIMEOUT_US: u64 = 5_000;
const METRICS_FLUSH_INTERVAL_MS: u64 = 50;
const REAP_INTERVAL_MS: u64 = 200;
const MAX_PENDING_OFFLOAD: usize = 1024;

pub(super) fn panic_payload_msg(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

/// Single-threaded per-lane reactor state owned exclusively by `dbnode-lane-{i}`.
pub struct LaneReactor {
    pub(super) lane: LaneState,
    pub(super) ring: Arc<Ring>,
    pub(super) session: Session<BatchIoUring>,
    pub(super) incoming: Arc<IncomingQueue>,
    pub(super) drain_buf: Vec<IncomingRpc>,
    pub(super) events: Vec<Event>,
    pub(super) mesh: LaneMeshHandle<LaneMsg>,
    pub(super) mesh_buf: Vec<LaneMsg>,
    pub(super) routes_rx: BroadcastReceiver<Arc<RouteSnapshot>>,
    pub(super) offload_tx: WakeSender<BgOffloadReq>,
    pub(super) offload_rx: WakeReceiver<ServerBgResp>,
    pub(super) ctrl_rx: WakeReceiver<LaneControl>,
    pub(super) metrics_writer: LaneMetricsWriter,
    pub(super) next_id: u64,
    pub(super) pending_fwd: HashMap<u64, PendingFwdEntry>,
    pub(super) pending_bg: HashMap<u64, PendingBgOp>,
    pub(super) open_in_flight: HashSet<u64>,
    pub(super) waiting_open: HashMap<u64, Vec<WaitingOpen>>,
    pub(super) ddl_coords: HashMap<u64, DdlCoordState>,
    pub(super) drain_coords: HashMap<u64, DrainCoordState>,
    pub(super) local_drains: HashMap<(usize, u64), LocalDrainState>,
    pub(super) pending_wal_commits: HashMap<u64, PendingWalCommit>,
    pub(super) wal_op_to_commit: HashMap<u64, u64>,
    pub(super) pending_ddl_wals: HashMap<(usize, u64), PendingDdlWal>,
    pub(super) wal_frames_scratch: Vec<Vec<u8>>,
    pub(super) wal_done_scratch: Vec<WalAppendCompletion>,
    pub(super) query_fibers: Vec<PendingQueryFiber>,
    pub(super) dml_fibers: Vec<PendingDmlFiber>,
    pub(super) evicted_peers_scratch: Vec<u64>,
    pub(super) last_metrics_flush: Instant,
    pub(super) last_reap_ms: u64,
    // Declared last so `ring` and attached clients drop before the eventfd closes.
    pub(super) wake: ArmedDoorbell,
}

impl LaneReactor {
    pub(super) fn refresh_routes(&mut self) {
        if self.routes_rx.refresh() {
            self.lane.routes = Arc::clone(self.routes_rx.get());
        }
    }

    pub(super) fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        id
    }

    pub(super) fn owner_lane_for_shard(&self, shard_id: u64) -> usize {
        if let Some(rec) = self.lane.routes.get_shard(shard_id) {
            rec.effective_lane(self.lane.lanes)
        } else {
            (shard_id as usize) % self.lane.lanes
        }
    }

    pub(super) fn has_pending_work(&self) -> bool {
        if !self.ctrl_rx.is_empty() || !self.offload_rx.is_empty() {
            return true;
        }
        if !self.query_fibers.is_empty()
            || !self.dml_fibers.is_empty()
            || !self.pending_wal_commits.is_empty()
        {
            return true;
        }
        if self.lane.lfs_bridge.as_ref().is_some_and(|b| b.pending_count() > 0) {
            return true;
        }
        self.mesh.has_pending_rx()
    }

    pub(super) fn send_mesh(&mut self, dst: usize, msg: LaneMsg) -> bool {
        self.mesh.send(dst, msg).is_ok()
    }

    pub(super) fn send_mesh_or_warn(&mut self, dst: usize, msg: LaneMsg, now: u64, label: &str) {
        if !self.send_mesh(dst, msg) {
            if let Some(log) = self.lane.logger.as_mut() {
                log.warn_fields(
                    now.saturating_mul(1000),
                    morze_logging::TAG_SYSTEM,
                    morze_logging::LogFields::new()
                        .shard_id(dst as u64)
                        .msg(label),
                );
            }
        }
    }

    pub(super) fn flush_mesh_retry(&mut self) -> bool {
        self.mesh.flush_pending() > 0
    }

    pub(super) fn push_offload(&mut self, req: BgOffloadReq) -> bool {
        self.offload_tx.send(req).is_ok()
    }

    pub(super) fn flush_offload_out(&mut self) -> bool {
        self.offload_tx.flush() > 0
    }

    pub(super) fn send_response(&mut self, dest: ReplyDest, resp: RpcResponse, now: u64) {
        match dest {
            ReplyDest::External {
                peer_key,
                request_id,
            } => {
                let outcome = match encode_response(&resp) {
                    Ok(bytes) => bytes_to_handler_outcome(bytes),
                    Err(e) => HandlerOutcome::Reply(Reply::err_owned(
                        StatusCode::Handler.as_u16(),
                        format!("encode response failed: {e}"),
                    )),
                };
                let _ = self
                    .session
                    .complete_by_key(peer_key, request_id, outcome, now, &mut self.events);
            }
            ReplyDest::Mesh { from_lane, corr_id } => {
                self.send_mesh_or_warn(
                    from_lane,
                    LaneMsg::ForwardResp { corr_id, resp },
                    now,
                    "dropped ForwardResp on full mesh queue",
                );
            }
            ReplyDest::LocalOutbox { req_id } => {
                let result = match resp {
                    RpcResponse::OutboxApply {
                        applied_count,
                        last_seq,
                    } => Ok((applied_count, last_seq)),
                    RpcResponse::Error(err) => Err(format!("{:?}: {}", err.code, err.message)),
                    other => Err(format!("unexpected outbox apply response: {other:?}")),
                };
                self.push_offload(BgOffloadReq::OutboxApplyAck { req_id, result });
            }
        }
    }

    pub(super) fn err_resp(&self, code: ErrorCode, message: String) -> RpcResponse {
        RpcResponse::Error(make_err_payload(
            code,
            message,
            self.lane.routes.latest_route_epoch(),
            self.lane.node_id,
            self.lane.owner_addr.clone(),
        ))
    }

    pub(super) fn enqueue_shard_open(&mut self, shard_id: u64, waiter: WaitingOpen) -> bool {
        let already_in_flight = self.open_in_flight.contains(&shard_id);
        if !already_in_flight {
            let req_id = self.alloc_id();
            if !self.push_offload(BgOffloadReq::OpenShard { req_id, shard_id }) {
                self.fail_open_waiters(vec![waiter], "offload queue full".to_string(), now_ms());
                return false;
            }
            self.open_in_flight.insert(shard_id);
            self.pending_bg
                .insert(req_id, PendingBgOp::OpenShard { shard_id });
        }
        self.waiting_open.entry(shard_id).or_default().push(waiter);
        true
    }

    /// Submit buffered WAL frames for `shard_id` via `LaneLfsBridge`, or execute
    /// `action` immediately if no frames were buffered.
    pub(super) fn finalize_with_wal_barrier(
        &mut self,
        shard_id: u64,
        action: WalDoneAction,
        now: u64,
    ) {
        self.wal_frames_scratch.clear();
        self.lane
            .drain_shard_wal_frames(shard_id, &mut self.wal_frames_scratch);
        if self.wal_frames_scratch.is_empty() {
            let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
            self.complete_wal_action(action, None, now);
            return;
        }
        let mut frames = std::mem::take(&mut self.wal_frames_scratch);
        let commit_id = self.alloc_id();
        let mut submitted = 0usize;
        let mut first_err: Option<String> = None;
        if let Some(ref mut bridge) = self.lane.lfs_bridge {
            for frame in frames.drain(..) {
                match bridge.submit_wal_append(shard_id, &frame, now) {
                    Ok(op_id) => {
                        self.wal_op_to_commit.insert(op_id, commit_id);
                        submitted += 1;
                    }
                    Err(e) => {
                        first_err = Some(e.to_string());
                        break;
                    }
                }
            }
        }
        self.wal_frames_scratch = frames;
        if submitted == 0 {
            if first_err.is_some() {
                self.lane.evict_poisoned_shard(shard_id, now);
            } else {
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
            }
            self.complete_wal_action(action, first_err, now);
            return;
        }
        if let Some(shard) = self.lane.shards.get_mut(shard_id) {
            shard.pending_wal_commit = true;
        }
        self.pending_wal_commits.insert(
            commit_id,
            PendingWalCommit {
                shard_id,
                remaining: submitted,
                max_seg_seq: 0,
                first_err,
                action,
            },
        );
    }

    pub(super) fn complete_wal_action(
        &mut self,
        action: WalDoneAction,
        err: Option<String>,
        now: u64,
    ) {
        match action {
            WalDoneAction::Reply { dest, resp } => {
                let final_resp = match err {
                    Some(msg) => self.err_resp(ErrorCode::IoError, format!("WAL append failed: {msg}")),
                    None => resp,
                };
                self.send_response(dest, final_resp, now);
            }
            WalDoneAction::OutboxAck {
                req_id,
                applied_count,
                last_seq,
            } => {
                let result = match err {
                    Some(msg) => Err(format!("WAL append failed: {msg}")),
                    None => Ok((applied_count, last_seq)),
                };
                self.push_offload(BgOffloadReq::OutboxApplyAck { req_id, result });
            }
            WalDoneAction::DdlCommitReply {
                from_lane,
                coord_id,
                lane_idx,
                result,
            } => {
                let err_payload = err.map(|msg| {
                    make_err_payload(
                        ErrorCode::IoError,
                        format!("DDL WAL append failed: {msg}"),
                        self.lane.routes.latest_route_epoch(),
                        self.lane.node_id,
                        self.lane.owner_addr.clone(),
                    )
                });
                let key = (from_lane, coord_id);
                if let Some(pending) = self.pending_ddl_wals.get_mut(&key) {
                    if let Ok(ver) = result {
                        pending.schema_version = pending.schema_version.max(ver);
                    } else if pending.first_err.is_none() {
                        pending.first_err = result.err();
                    }
                    if pending.first_err.is_none() {
                        pending.first_err = err_payload;
                    }
                    pending.remaining_shards = pending.remaining_shards.saturating_sub(1);
                    if pending.remaining_shards == 0 {
                        if let Some(pending) = self.pending_ddl_wals.remove(&key) {
                            let res = match pending.first_err {
                                Some(e) => Err(e),
                                None => Ok(pending.schema_version),
                            };
                            if from_lane == self.lane.lane_idx {
                                self.on_commit_ddl_resp(coord_id, lane_idx, res, now);
                            } else {
                                self.send_mesh_or_warn(
                                    from_lane,
                                    LaneMsg::CommitDdlResp {
                                        coord_id,
                                        lane_idx,
                                        result: res,
                                    },
                                    now,
                                    "dropped CommitDdlResp on full mesh queue",
                                );
                            }
                        }
                    }
                } else {
                    let res = match err_payload {
                        Some(e) => Err(e),
                        None => result,
                    };
                    if from_lane == self.lane.lane_idx {
                        self.on_commit_ddl_resp(coord_id, lane_idx, res, now);
                    } else {
                        self.send_mesh_or_warn(
                            from_lane,
                            LaneMsg::CommitDdlResp {
                                coord_id,
                                lane_idx,
                                result: res,
                            },
                            now,
                            "dropped CommitDdlResp on full mesh queue",
                        );
                    }
                }
            }
        }
    }

    fn poll_bridge(&mut self, now: u64) -> bool {
        let mut did_work = false;
        let (completed, pending_after) = if let Some(ref mut bridge) = self.lane.lfs_bridge {
            let c = bridge.drive_once(now);
            self.wal_done_scratch.clear();
            bridge.poll_wal_completions_into(&mut self.wal_done_scratch);
            (c, bridge.pending_count())
        } else {
            return false;
        };
        if completed > 0 || !self.wal_done_scratch.is_empty() {
            did_work = true;
        }
        let mut done_list = std::mem::take(&mut self.wal_done_scratch);
        for comp in done_list.drain(..) {
            if let Some(commit_id) = self.wal_op_to_commit.remove(&comp.op_id) {
                let finish = if let Some(pending) = self.pending_wal_commits.get_mut(&commit_id) {
                    if comp.seg_seq > pending.max_seg_seq {
                        pending.max_seg_seq = comp.seg_seq;
                    }
                    if let Err(ref e) = comp.result {
                        if pending.first_err.is_none() {
                            pending.first_err = Some(e.to_string());
                        }
                    }
                    pending.remaining = pending.remaining.saturating_sub(1);
                    pending.remaining == 0
                } else {
                    false
                };
                if finish {
                    if let Some(pending) = self.pending_wal_commits.remove(&commit_id) {
                        if pending.first_err.is_some() {
                            self.lane.evict_poisoned_shard(pending.shard_id, now);
                        } else {
                            if let Some(shard) = self.lane.shards.get_mut(pending.shard_id) {
                                shard.pending_wal_commit = false;
                                if pending.max_seg_seq > shard.wal_seg_seq {
                                    shard.wal_seg_seq = pending.max_seg_seq;
                                }
                            }
                            if let Some(ws) = self.lane.wal_sinks.get(&pending.shard_id) {
                                ws.set_last_seg_seq(pending.max_seg_seq);
                            }
                            let _ = self.lane.maybe_complete_pending_evict(pending.shard_id, now);
                        }
                        self.complete_wal_action(pending.action, pending.first_err, now);
                    }
                }
            }
        }
        self.wal_done_scratch = done_list;

        if !self.query_fibers.is_empty() && (completed > 0 || pending_after == 0) {
            did_work = true;
            let mut active = std::mem::take(&mut self.query_fibers);
            let mut keep = Vec::with_capacity(active.len());
            for mut qf in active.drain(..) {
                if qf.deadline_ms != 0 && now > qf.deadline_ms {
                    self.dec_query_reader(qf.shard_id, now);
                    self.send_response(
                        qf.dest,
                        self.err_resp(ErrorCode::Overloaded, "query deadline exceeded".to_string()),
                        now,
                    );
                    continue;
                }
                let resume_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    qf.fiber
                        .resume(crate::lane::DbFiberOutcome::SstBytes(Vec::new()))
                }));
                match resume_res {
                    Ok(reactor::fiber::GenericFiberStatus::Done(resp)) => {
                        self.dec_query_reader(qf.shard_id, now);
                        self.send_response(qf.dest, resp, now);
                    }
                    Ok(reactor::fiber::GenericFiberStatus::Waiting(_)) => {
                        keep.push(qf);
                    }
                    Err(payload) => {
                        let msg = panic_payload_msg(payload);
                        self.record_lane_panic(qf.shard_id, &msg, now);
                        self.dec_query_reader(qf.shard_id, now);
                        self.lane.evict_poisoned_shard(qf.shard_id, now);
                        self.send_response(
                            qf.dest,
                            self.err_resp(
                                ErrorCode::IoError,
                                format!("internal error during query execution: {msg}"),
                            ),
                            now,
                        );
                    }
                }
            }
            self.query_fibers = keep;
        }
        if !self.dml_fibers.is_empty() && (completed > 0 || pending_after == 0) {
            did_work = true;
            let mut active = std::mem::take(&mut self.dml_fibers);
            let mut keep = Vec::with_capacity(active.len());
            for mut df in active.drain(..) {
                if df.deadline_ms != 0 && now > df.deadline_ms {
                    self.abort_dml_fiber(
                        df.shard_id,
                        df.kind,
                        ErrorCode::Overloaded,
                        "DML statement deadline exceeded".to_string(),
                        df.dest,
                        now,
                        false,
                    );
                    continue;
                }
                let resume_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    df.fiber
                        .resume(crate::lane::DbFiberOutcome::SstBytes(Vec::new()))
                }));
                match resume_res {
                    Ok(reactor::fiber::GenericFiberStatus::Done(result)) => {
                        self.finish_dml_fiber(df.shard_id, df.kind, result, df.dest, now);
                    }
                    Ok(reactor::fiber::GenericFiberStatus::Waiting(_)) => {
                        keep.push(df);
                    }
                    Err(payload) => {
                        let msg = panic_payload_msg(payload);
                        self.abort_dml_fiber(
                            df.shard_id,
                            df.kind,
                            ErrorCode::IoError,
                            format!("internal error during DML execution: {msg}"),
                            df.dest,
                            now,
                            true,
                        );
                    }
                }
            }
            self.dml_fibers = keep;
        }
        did_work
    }

    pub(super) fn record_lane_panic(&mut self, shard_id: u64, msg: &str, now: u64) {
        if let Some(m) = self.lane.metrics.as_mut() {
            m.inc_counter_id(crate::lane::CTR_ERRORS);
        }
        if let Some(log) = self.lane.logger.as_mut() {
            log.warn_fields(
                now.saturating_mul(1000),
                morze_logging::TAG_SYSTEM,
                morze_logging::LogFields::new()
                    .shard_id(shard_id)
                    .msg(msg),
            );
        }
    }

    pub(super) fn dec_query_reader(&mut self, shard_id: u64, now: u64) {
        if let Some(shard) = self.lane.shards.get_mut(shard_id) {
            shard.active_query_readers = shard.active_query_readers.saturating_sub(1);
            if shard.active_query_readers == 0 {
                let _ = shard.apply_pending_reload(now);
            }
        }
        let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
    }

    fn reap_expired_coords(&mut self, now: u64) {
        let expired_fwd: Vec<u64> = self
            .pending_fwd
            .iter()
            .filter(|(_, e)| e.deadline_ms != 0 && now > e.deadline_ms)
            .map(|(&id, _)| id)
            .collect();
        for id in expired_fwd {
            if let Some(entry) = self.pending_fwd.remove(&id) {
                self.send_response(
                    entry.dest,
                    self.err_resp(
                        ErrorCode::Overloaded,
                        "forwarded request deadline exceeded".to_string(),
                    ),
                    now,
                );
            }
        }

        let expired_ddl: Vec<u64> = self
            .ddl_coords
            .iter()
            .filter(|(_, st)| st.deadline_ms != 0 && now > st.deadline_ms)
            .map(|(&id, _)| id)
            .collect();
        for id in expired_ddl {
            if let Some(st) = self.ddl_coords.remove(&id) {
                if st.phase == DdlPhase::Committing {
                    self.send_response(
                        st.dest,
                        self.err_resp(
                            ErrorCode::IoError,
                            "DDL commit timed out; outcome uncertain".to_string(),
                        ),
                        now,
                    );
                } else {
                    for target in st.prepared_ok {
                        if target == self.lane.lane_idx {
                            self.lane.abort_ddl(st.client_instance_id, st.request_id, now);
                        } else {
                            self.send_mesh_or_warn(
                                target,
                                LaneMsg::AbortDdl {
                                    from_lane: self.lane.lane_idx,
                                    coord_id: id,
                                    client_instance_id: st.client_instance_id,
                                    request_id: st.request_id,
                                },
                                now,
                                "dropped AbortDdl during coordinator timeout",
                            );
                        }
                    }
                    self.send_response(
                        st.dest,
                        self.err_resp(ErrorCode::Overloaded, "DDL coordination timed out".to_string()),
                        now,
                    );
                }
            }
        }

        let expired_drain: Vec<u64> = self
            .drain_coords
            .iter()
            .filter(|(_, st)| st.deadline_ms != 0 && now > st.deadline_ms)
            .map(|(&id, _)| id)
            .collect();
        for id in expired_drain {
            if let Some(st) = self.drain_coords.remove(&id) {
                self.send_response(
                    st.dest,
                    RpcResponse::Drain {
                        drained_shards: st.drained_shards,
                        ok: false,
                    },
                    now,
                );
            }
        }

        let expired_local_drain: Vec<(usize, u64)> = self
            .local_drains
            .iter()
            .filter(|(_, st)| st.deadline_ms != 0 && now > st.deadline_ms)
            .map(|(&k, _)| k)
            .collect();
        for k in expired_local_drain {
            if let Some(st) = self.local_drains.remove(&k) {
                self.finish_local_drain(st.from_lane, st.coord_id, st.drained_shards, false, now);
            }
        }

        if !self.query_fibers.is_empty() {
            let mut active = std::mem::take(&mut self.query_fibers);
            let mut keep = Vec::with_capacity(active.len());
            for qf in active.drain(..) {
                if qf.deadline_ms != 0 && now > qf.deadline_ms {
                    self.dec_query_reader(qf.shard_id, now);
                    self.send_response(
                        qf.dest,
                        self.err_resp(ErrorCode::Overloaded, "query deadline exceeded".to_string()),
                        now,
                    );
                } else {
                    keep.push(qf);
                }
            }
            self.query_fibers = keep;
        }
        if !self.dml_fibers.is_empty() {
            let mut active = std::mem::take(&mut self.dml_fibers);
            let mut keep = Vec::with_capacity(active.len());
            for df in active.drain(..) {
                if df.deadline_ms != 0 && now > df.deadline_ms {
                    self.abort_dml_fiber(
                        df.shard_id,
                        df.kind,
                        ErrorCode::Overloaded,
                        "DML statement deadline exceeded".to_string(),
                        df.dest,
                        now,
                        false,
                    );
                } else {
                    keep.push(df);
                }
            }
            self.dml_fibers = keep;
        }
    }

    pub(super) fn maybe_trigger_auto_compaction(&mut self, shard_id: u64, now: u64) {
        if self.offload_tx.pending_overflow() >= MAX_PENDING_OFFLOAD {
            return;
        }
        let (prev_ptr, base_manifest, catalog_bytes) = {
            let Some(shard) = self.lane.shards.get(shard_id) else {
                return;
            };
            if shard.compact_in_flight
                || shard.flush_in_flight
                || shard.splitting
                || shard.mutating_fiber_in_flight
                || shard.pending_reload.is_some()
            {
                return;
            }
            let Some(ptr) = shard.manifest_ptr else {
                return;
            };
            let needs_compact = shard
                .db
                .engine
                .with_lsm(|lsm| {
                    if lsm.pick_compaction_cf(0).is_some() {
                        return true;
                    }
                    lsm.manifest()
                        .extra_cfs
                        .keys()
                        .any(|&cf| lsm.pick_compaction_cf(cf).is_some())
                })
                .unwrap_or(false);
            if !needs_compact {
                return;
            }
            let Ok(cat) = crate::lane::shard::encode_catalog_bytes(&shard.catalog) else {
                return;
            };
            let Ok(lm) = shard.db.engine.with_lsm(|lsm| lsm.manifest().clone()) else {
                return;
            };
            (ptr, lm, cat)
        };
        let req_id = self.alloc_id();
        if let Some(shard) = self.lane.shards.get_mut(shard_id) {
            shard.compact_in_flight = true;
        }
        if !self.push_offload(BgOffloadReq::CompactShard {
            req_id,
            shard_id,
            cf_id: None,
            force_rewrite_clamped: false,
            major: false,
            prev_ptr,
            base_manifest,
            catalog_bytes,
        }) {
            if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                shard.compact_in_flight = false;
            }
            return;
        }
        self.pending_bg
            .insert(req_id, PendingBgOp::AutoCompact { shard_id });
        let _ = now;
    }

    pub(super) fn maybe_trigger_memtable_flushes(&mut self, now: u64) {
        let threshold = self.lane.cfg.memtable_flush_bytes;
        if threshold == 0 || self.lane.shards.total_memtable_bytes() < threshold {
            return;
        }
        if self.offload_tx.pending_overflow() >= MAX_PENDING_OFFLOAD {
            return;
        }
        let Some(sid) = self.lane.shards.pick_flush_candidate(now) else {
            return;
        };
        match self.lane.build_flush_batch_in_memory(sid, now) {
            Ok(Some(batch)) => {
                let dropped_cfs_snapshot = batch.dropped_cfs_snapshot.clone();
                let uncommitted_ssts_snapshot = batch.uncommitted_ssts_snapshot.clone();
                let req_id = self.alloc_id();
                if !self.push_offload(BgOffloadReq::FlushBuiltSsts {
                    req_id,
                    batch: Box::new(batch),
                    trim_wal: true,
                }) {
                    self.lane.abort_flush_in_flight(sid);
                    return;
                }
                self.pending_bg.insert(
                    req_id,
                    PendingBgOp::AutoFlush {
                        shard_id: sid,
                        dropped_cfs_snapshot,
                        uncommitted_ssts_snapshot,
                    },
                );
            }
            Ok(None) => {}
            Err(e) => {
                if let Some(log) = self.lane.logger.as_mut() {
                    log.warn_fields(
                        now.saturating_mul(1000),
                        morze_logging::TAG_SYSTEM,
                        morze_logging::LogFields::new().shard_id(sid).msg(&e),
                    );
                }
            }
        }
    }

    pub fn run(&mut self, stop: &AtomicBool) {
        let mut busy_spins = 0u32;
        while !stop.load(Ordering::Acquire) {
            let now = now_ms();
            let mut did_work = false;

            self.ring.reap_and_park();
            self.wake.drain_cqes();
            self.refresh_routes();

            self.events.clear();
            self.session.poll_into(now, &mut self.events);
            self.evicted_peers_scratch.clear();
            self.session
                .drain_evicted_peers_into(&mut self.evicted_peers_scratch);
            for pk in self.evicted_peers_scratch.drain(..) {
                self.lane.auth.remove_peer(pk);
            }
            self.incoming.drain_into(&mut self.drain_buf);
            if !self.drain_buf.is_empty() {
                did_work = true;
                self.refresh_routes();
                let mut reqs = std::mem::take(&mut self.drain_buf);
                for inc in reqs.drain(..) {
                    self.handle_external_rpc(inc, now);
                }
                self.drain_buf = reqs;
            }

            self.mesh_buf.clear();
            self.mesh.drain_into(&mut self.mesh_buf);
            if !self.mesh_buf.is_empty() {
                did_work = true;
                self.refresh_routes();
                let mut mesh_msgs = std::mem::take(&mut self.mesh_buf);
                for msg in mesh_msgs.drain(..) {
                    self.handle_mesh_msg(msg, now);
                }
                self.mesh_buf = mesh_msgs;
            }

            while let Some(ctrl) = self.ctrl_rx.try_recv() {
                did_work = true;
                self.handle_lane_control(ctrl, now);
            }

            while let Some(resp) = self.offload_rx.try_recv() {
                did_work = true;
                self.handle_offload_resp(resp, now);
            }

            did_work |= self.poll_bridge(now);
            did_work |= self.flush_mesh_retry();
            did_work |= self.flush_offload_out();

            if now.saturating_sub(self.last_reap_ms) >= REAP_INTERVAL_MS {
                self.lane.reap_expired_txs(now);
                self.lane.temp_pins.reap_expired(now);
                self.reap_expired_coords(now);
                self.maybe_trigger_memtable_flushes(now);
                let sids = self.lane.shards.shard_ids();
                for sid in sids {
                    self.maybe_trigger_auto_compaction(sid, now);
                }
                if let Some(log) = self.lane.logger.as_mut() {
                    log.flush_dropped();
                }
                self.last_reap_ms = now;
            }

            if self.last_metrics_flush.elapsed().as_millis() as u64 >= METRICS_FLUSH_INTERVAL_MS {
                self.metrics_writer.flush_to_shared();
                self.last_metrics_flush = Instant::now();
            }

            if did_work {
                busy_spins = 0;
            } else if busy_spins < 64 {
                busy_spins += 1;
                std::hint::spin_loop();
            } else {
                busy_spins = 0;
                self.wake.ensure_armed();
                self.wake.doorbell().set_sleeping(true);
                if self.has_pending_work() {
                    self.wake.doorbell().set_sleeping(false);
                    continue;
                }
                let _ = self.ring.wait(1, IDLE_WAIT_TIMEOUT_US);
                self.wake.doorbell().set_sleeping(false);
            }
        }
        self.metrics_writer.flush_to_shared();
    }
}
