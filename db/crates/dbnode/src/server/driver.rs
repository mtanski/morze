//! Per-lane `io_uring` TCP + fiber reactor driver (`LaneFiberDriver`).
//!
//! Built on [`laneio::stream::TcpStreamDriver`] so token tracking, accept,
//! partial sends, SQ-full cancel retries, and `Drop` drain/quarantine live in
//! one audited implementation shared across Morze services.

use std::collections::{HashMap, VecDeque};
use std::os::fd::OwnedFd;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use laneio::stream::{
    ListenerConfig, TcpConnId, TcpEvent, TcpListenerId, TcpOwnerTag, TcpStreamDriver, TcpStreamOp,
};
use laneio::tcp::TcpSource;
use laneio::{LaneMeshHandle, LaneWaker, DOMAIN_WAKE};
use morze_metrics::MetricsRegistry;
use morzedb_proto::{ErrorCode, RpcResponse};
use reactor::GenericFiberStatus;
use rtrb::{Consumer, Producer};

use crate::lane::{BgOffloadReq, BgOffloadResp, LaneControl, LaneState, LaneStepOutcome};

use super::conn_fiber::{
    err_resp, spawn_dbnode_conn_fiber, ConnCtx, DbnodeConnFiber, DbnodeConnOp, DbnodeConnRes,
};
use super::{CrossLaneMsg, MESH_RETRY_CAP, WAKE_TOKEN};

const DBNODE_OWNER_TAG: TcpOwnerTag = TcpOwnerTag(0x4442_4E44);

enum WaiterTarget {
    LocalFiber(TcpConnId),
    Remote { from_lane: usize, token: u64 },
}

struct PendingOffload {
    target: WaiterTarget,
    deadline_at: Instant,
}

struct PendingRemote {
    conn_id: TcpConnId,
    deadline_at: Instant,
}

struct PendingDrain {
    conn_id: TcpConnId,
    remaining: usize,
    total_drained: u32,
    all_ok: bool,
    deadline_at: Instant,
}

pub(super) struct LaneFiberDriver {
    pub(super) driver: TcpStreamDriver,
    listener_id: TcpListenerId,
    pub(super) waker: Arc<LaneWaker>,
    pub(super) wake_armed: bool,
    wake_scratch: Vec<(u64, i32)>,
    pub(super) lane_state: LaneState,
    mesh: LaneMeshHandle<CrossLaneMsg>,
    mesh_retry: VecDeque<(usize, CrossLaneMsg)>,
    bg_offload_tx: Producer<BgOffloadReq>,
    bg_offload_rx: Consumer<BgOffloadResp>,
    lane_ctrl_rx: Consumer<LaneControl>,
    conn_ctx: Arc<ConnCtx>,
    metrics: Arc<MetricsRegistry>,
    max_conns: usize,
    max_ingress_per_lane: usize,
    round_reqs: usize,
    reply_timeout: Duration,
    conns: HashMap<TcpConnId, DbnodeConnFiber>,
    pending_remotes: HashMap<u64, PendingRemote>,
    pending_offloads: HashMap<u64, PendingOffload>,
    pending_drains: HashMap<u64, PendingDrain>,
    next_wait_id: u64,
    events: Vec<TcpEvent>,
    inbox: Vec<CrossLaneMsg>,
    expired_scratch: Vec<u64>,
}

impl LaneFiberDriver {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        listen_fd: OwnedFd,
        tcp: TcpSource,
        waker: Arc<LaneWaker>,
        lane_state: LaneState,
        mesh: LaneMeshHandle<CrossLaneMsg>,
        bg_offload_tx: Producer<BgOffloadReq>,
        bg_offload_rx: Consumer<BgOffloadResp>,
        lane_ctrl_rx: Consumer<LaneControl>,
        conn_ctx: Arc<ConnCtx>,
        metrics: Arc<MetricsRegistry>,
        max_conns: usize,
        max_ingress_per_lane: usize,
        reply_timeout: Duration,
    ) -> Self {
        let mut driver = TcpStreamDriver::from_source(tcp, true);
        let listener_id = driver.add_listener(
            listen_fd,
            ListenerConfig {
                tcp_nodelay: true,
                owner: DBNODE_OWNER_TAG,
                ..ListenerConfig::default()
            },
        );
        Self {
            driver,
            listener_id,
            waker,
            wake_armed: false,
            wake_scratch: Vec::new(),
            lane_state,
            mesh,
            mesh_retry: VecDeque::new(),
            bg_offload_tx,
            bg_offload_rx,
            lane_ctrl_rx,
            conn_ctx,
            metrics,
            max_conns: max_conns.max(1),
            max_ingress_per_lane: max_ingress_per_lane.max(1),
            round_reqs: 0,
            reply_timeout,
            conns: HashMap::new(),
            pending_remotes: HashMap::new(),
            pending_offloads: HashMap::new(),
            pending_drains: HashMap::new(),
            next_wait_id: 1,
            events: Vec::new(),
            inbox: Vec::new(),
            expired_scratch: Vec::new(),
        }
    }

    fn admit_request(&mut self) -> bool {
        let in_flight = self
            .pending_remotes
            .len()
            .saturating_add(self.pending_offloads.len())
            .saturating_add(self.pending_drains.len());
        if in_flight >= self.max_ingress_per_lane || self.round_reqs >= self.max_ingress_per_lane {
            return false;
        }
        self.round_reqs += 1;
        true
    }

    fn flush_mesh_retry(&mut self) -> bool {
        let mut progressed = false;
        while let Some((dst, msg)) = self.mesh_retry.pop_front() {
            match self.mesh.try_send(dst, msg) {
                Ok(()) => progressed = true,
                Err(m) => {
                    self.mesh_retry.push_front((dst, m));
                    break;
                }
            }
        }
        progressed
    }

    fn send_mesh_reliable(&mut self, dst: usize, msg: CrossLaneMsg) -> bool {
        self.flush_mesh_retry();
        if self.mesh_retry.is_empty() {
            match self.mesh.try_send(dst, msg) {
                Ok(()) => return true,
                Err(m) => {
                    if self.mesh_retry.len() < MESH_RETRY_CAP {
                        self.mesh_retry.push_back((dst, m));
                        return true;
                    }
                    return false;
                }
            }
        }
        if self.mesh_retry.len() < MESH_RETRY_CAP {
            self.mesh_retry.push_back((dst, msg));
            true
        } else {
            false
        }
    }

    fn alloc_wait_id(&mut self) -> u64 {
        let id = self.next_wait_id;
        self.next_wait_id = self.next_wait_id.wrapping_add(1).max(1);
        id
    }

    pub(super) fn arm_wake(&mut self) {
        if !self.wake_armed
            && self
                .driver
                .ring()
                .push_for(DOMAIN_WAKE, self.waker.poll_add_sqe(WAKE_TOKEN))
        {
            self.wake_armed = true;
        }
    }

    fn drain_wake_completions(&mut self) -> bool {
        self.wake_scratch.clear();
        self.driver.ring().take(DOMAIN_WAKE, &mut self.wake_scratch);
        if self.wake_scratch.is_empty() {
            return false;
        }
        self.wake_armed = false;
        let _ = self.waker.drain();
        true
    }

    pub(super) fn has_pending_external(&self) -> bool {
        self.mesh.has_pending()
            || !self.mesh_retry.is_empty()
            || !self.bg_offload_rx.is_empty()
            || !self.lane_ctrl_rx.is_empty()
            || self.driver.ring().parked()
    }

    pub(super) fn run_round(&mut self) -> bool {
        let mut did_work = false;
        self.round_reqs = 0;
        self.lane_state.update_cached_ts();
        if self.flush_mesh_retry() {
            did_work = true;
        }
        self.arm_wake();

        // 1. Poll the shared TcpStreamDriver (reaping raw CQEs and parking
        //    foreign domains such as DOMAIN_WAKE).
        self.events.clear();
        if self.driver.poll_into(&mut self.events) > 0 {
            did_work = true;
        }
        if self.drain_wake_completions() {
            did_work = true;
            self.arm_wake();
        }
        let mut i = 0;
        while i < self.events.len() {
            let ev = std::mem::replace(
                &mut self.events[i],
                TcpEvent::AcceptError {
                    owner: DBNODE_OWNER_TAG,
                    listener: self.listener_id,
                    errno: 0,
                },
            );
            i += 1;
            match ev {
                TcpEvent::Accepted { conn, .. } => {
                    if self.conns.len() >= self.max_conns {
                        self.driver.close(conn);
                    } else {
                        let mut fiber = spawn_dbnode_conn_fiber(Arc::clone(&self.conn_ctx));
                        let status = fiber.start();
                        self.conns.insert(conn, fiber);
                        self.drive_fiber_status(conn, status);
                    }
                }
                TcpEvent::RawOpDone { conn, result, .. } => {
                    let status = if let Some(fiber) = self.conns.get_mut(&conn) {
                        fiber.resume(DbnodeConnRes::Io(result))
                    } else {
                        continue;
                    };
                    self.drive_fiber_status(conn, status);
                }
                TcpEvent::Closed { conn, .. } => {
                    self.conns.remove(&conn);
                }
                _ => {}
            }
        }

        // 2. Drain CrossLaneMesh inbox.
        self.inbox.clear();
        if self.mesh.drain_inbox(&mut self.inbox) > 0 {
            did_work = true;
            for j in 0..self.inbox.len() {
                let msg = std::mem::replace(
                    &mut self.inbox[j],
                    CrossLaneMsg::DrainResp {
                        token: 0,
                        drained_shards: 0,
                        ok: true,
                    },
                );
                self.handle_mesh_msg(msg);
            }
        }

        // 3. Drain BgOffloadResp ring.
        while let Ok(resp) = self.bg_offload_rx.pop() {
            did_work = true;
            if let Some(waiter) = self.pending_offloads.remove(&resp.token) {
                let rpc_resp = self.bg_offload_to_rpc(resp.result);
                self.complete_waiter(waiter.target, rpc_resp);
            }
        }

        // 4. Drain LaneControl ring.
        while let Ok(ctrl) = self.lane_ctrl_rx.pop() {
            did_work = true;
            let _ = self.lane_state.apply_lane_control(ctrl);
        }

        // 5. Reap expired interactive transactions and timed-out waiters.
        self.lane_state.reap_expired_txs();
        self.reap_expired_waiters();

        // 6. Submit queued SQEs.
        let _ = self.driver.ring().submit();
        did_work
            || self.driver.ring().parked()
            || self.mesh.has_pending()
            || !self.mesh_retry.is_empty()
    }

    fn bg_offload_to_rpc(&self, result: Result<u64, String>) -> RpcResponse {
        match result {
            Ok(expires_at_ms) => RpcResponse::TempPin { expires_at_ms },
            Err(e) => {
                let code = if e.starts_with("overloaded:") {
                    ErrorCode::Overloaded
                } else {
                    ErrorCode::IoError
                };
                err_resp(
                    code,
                    e,
                    &self.conn_ctx.shard_zero,
                    self.conn_ctx.node_id,
                    &self.conn_ctx.owner_addr,
                )
            }
        }
    }

    fn complete_waiter(&mut self, target: WaiterTarget, resp: RpcResponse) {
        match target {
            WaiterTarget::LocalFiber(conn_id) => {
                self.resume_conn_rpc(conn_id, resp);
            }
            WaiterTarget::Remote { from_lane, token } => {
                let _ = self.send_mesh_reliable(from_lane, CrossLaneMsg::Response { token, resp });
            }
        }
    }

    fn resume_conn_rpc(&mut self, conn_id: TcpConnId, resp: RpcResponse) {
        let status = {
            let Some(fiber) = self.conns.get_mut(&conn_id) else {
                return;
            };
            fiber.resume(DbnodeConnRes::Rpc(resp))
        };
        self.drive_fiber_status(conn_id, status);
    }

    fn handle_mesh_msg(&mut self, msg: CrossLaneMsg) {
        match msg {
            CrossLaneMsg::Request {
                from_lane,
                token,
                req,
                deadline_ms,
                auth_token,
            } => {
                if !self.admit_request() {
                    let resp = err_resp(
                        ErrorCode::Overloaded,
                        "lane ingress saturated".to_string(),
                        &self.conn_ctx.shard_zero,
                        self.conn_ctx.node_id,
                        &self.conn_ctx.owner_addr,
                    );
                    let _ =
                        self.send_mesh_reliable(from_lane, CrossLaneMsg::Response { token, resp });
                    return;
                }
                match self
                    .lane_state
                    .handle_request_with_bg_offload(req, deadline_ms, &auth_token)
                {
                    LaneStepOutcome::Done(resp) => {
                        let _ = self
                            .send_mesh_reliable(from_lane, CrossLaneMsg::Response { token, resp });
                    }
                    LaneStepOutcome::OffloadBg(job) => {
                        let oid = self.alloc_wait_id();
                        match self.bg_offload_tx.push(BgOffloadReq { token: oid, job }) {
                            Ok(()) => {
                                self.pending_offloads.insert(
                                    oid,
                                    PendingOffload {
                                        target: WaiterTarget::Remote { from_lane, token },
                                        deadline_at: Instant::now() + self.reply_timeout,
                                    },
                                );
                            }
                            Err(_) => {
                                let resp = err_resp(
                                    ErrorCode::Overloaded,
                                    "background offload ring full".to_string(),
                                    &self.conn_ctx.shard_zero,
                                    self.conn_ctx.node_id,
                                    &self.conn_ctx.owner_addr,
                                );
                                let _ = self.send_mesh_reliable(
                                    from_lane,
                                    CrossLaneMsg::Response { token, resp },
                                );
                            }
                        }
                    }
                }
            }
            CrossLaneMsg::Response { token, resp } => {
                if let Some(waiter) = self.pending_remotes.remove(&token) {
                    self.resume_conn_rpc(waiter.conn_id, resp);
                }
            }
            CrossLaneMsg::DrainReq { from_lane, token } => {
                if self.conn_ctx.stopping.load(Ordering::Acquire) {
                    let _ = self.send_mesh_reliable(
                        from_lane,
                        CrossLaneMsg::DrainResp {
                            token,
                            drained_shards: 0,
                            ok: false,
                        },
                    );
                    return;
                }
                let (drained_shards, ok) = self.lane_state.drain_shards();
                let _ = self.send_mesh_reliable(
                    from_lane,
                    CrossLaneMsg::DrainResp {
                        token,
                        drained_shards,
                        ok,
                    },
                );
            }
            CrossLaneMsg::DrainResp {
                token,
                drained_shards,
                ok,
            } => {
                let finished = if let Some(d) = self.pending_drains.get_mut(&token) {
                    d.total_drained = d.total_drained.saturating_add(drained_shards);
                    d.all_ok &= ok;
                    d.remaining = d.remaining.saturating_sub(1);
                    d.remaining == 0
                } else {
                    false
                };
                if finished {
                    if let Some(d) = self.pending_drains.remove(&token) {
                        self.resume_conn_rpc(
                            d.conn_id,
                            RpcResponse::Drain {
                                drained_shards: d.total_drained,
                                ok: d.all_ok,
                            },
                        );
                    }
                }
            }
        }
    }

    fn drive_fiber_status(
        &mut self,
        conn_id: TcpConnId,
        mut status: GenericFiberStatus<DbnodeConnOp, ()>,
    ) {
        loop {
            match status {
                GenericFiberStatus::Waiting(DbnodeConnOp::Stream(
                    op @ (TcpStreamOp::Recv { .. } | TcpStreamOp::Send { .. }),
                )) => {
                    // SAFETY: `self.conns[conn_id]` remains boxed and suspended
                    // until `TcpEvent::RawOpDone` arrives (or is quarantined in
                    // `Drop` via `DrainReport::unclosed_raw_conns`).
                    if !unsafe { self.driver.submit_raw_op(conn_id, op) } {
                        self.conns.remove(&conn_id);
                    }
                    return;
                }
                GenericFiberStatus::Waiting(DbnodeConnOp::Stream(TcpStreamOp::Close))
                | GenericFiberStatus::Done(()) => {
                    self.driver.close(conn_id);
                    self.conns.remove(&conn_id);
                    return;
                }
                GenericFiberStatus::Waiting(DbnodeConnOp::ExecLocal {
                    req,
                    deadline_ms,
                    auth_token,
                }) => {
                    if !self.admit_request() {
                        let resp = err_resp(
                            ErrorCode::Overloaded,
                            "lane ingress saturated".to_string(),
                            &self.conn_ctx.shard_zero,
                            self.conn_ctx.node_id,
                            &self.conn_ctx.owner_addr,
                        );
                        let Some(fiber) = self.conns.get_mut(&conn_id) else {
                            return;
                        };
                        status = fiber.resume(DbnodeConnRes::Rpc(resp));
                        continue;
                    }
                    match self
                        .lane_state
                        .handle_request_with_bg_offload(req, deadline_ms, &auth_token)
                    {
                        LaneStepOutcome::Done(resp) => {
                            let Some(fiber) = self.conns.get_mut(&conn_id) else {
                                return;
                            };
                            status = fiber.resume(DbnodeConnRes::Rpc(resp));
                            continue;
                        }
                        LaneStepOutcome::OffloadBg(job) => {
                            let oid = self.alloc_wait_id();
                            match self.bg_offload_tx.push(BgOffloadReq { token: oid, job }) {
                                Ok(()) => {
                                    self.pending_offloads.insert(
                                        oid,
                                        PendingOffload {
                                            target: WaiterTarget::LocalFiber(conn_id),
                                            deadline_at: Instant::now() + self.reply_timeout,
                                        },
                                    );
                                    return;
                                }
                                Err(_) => {
                                    let resp = err_resp(
                                        ErrorCode::Overloaded,
                                        "background offload ring full".to_string(),
                                        &self.conn_ctx.shard_zero,
                                        self.conn_ctx.node_id,
                                        &self.conn_ctx.owner_addr,
                                    );
                                    let Some(fiber) = self.conns.get_mut(&conn_id) else {
                                        return;
                                    };
                                    status = fiber.resume(DbnodeConnRes::Rpc(resp));
                                    continue;
                                }
                            }
                        }
                    }
                }
                GenericFiberStatus::Waiting(DbnodeConnOp::SteerRemote {
                    target_lane,
                    req,
                    deadline_ms,
                    auth_token,
                }) => {
                    if !self.admit_request() {
                        let resp = err_resp(
                            ErrorCode::Overloaded,
                            "lane ingress saturated".to_string(),
                            &self.conn_ctx.shard_zero,
                            self.conn_ctx.node_id,
                            &self.conn_ctx.owner_addr,
                        );
                        let Some(fiber) = self.conns.get_mut(&conn_id) else {
                            return;
                        };
                        status = fiber.resume(DbnodeConnRes::Rpc(resp));
                        continue;
                    }
                    let rtok = self.alloc_wait_id();
                    let msg = CrossLaneMsg::Request {
                        from_lane: self.conn_ctx.lane_idx,
                        token: rtok,
                        req,
                        deadline_ms,
                        auth_token,
                    };
                    match self.mesh.try_send(target_lane, msg) {
                        Ok(()) => {
                            self.pending_remotes.insert(
                                rtok,
                                PendingRemote {
                                    conn_id,
                                    deadline_at: Instant::now() + self.reply_timeout,
                                },
                            );
                            return;
                        }
                        Err(_) => {
                            let resp = err_resp(
                                ErrorCode::Overloaded,
                                "lane steering mesh saturated".to_string(),
                                &self.conn_ctx.shard_zero,
                                self.conn_ctx.node_id,
                                &self.conn_ctx.owner_addr,
                            );
                            let Some(fiber) = self.conns.get_mut(&conn_id) else {
                                return;
                            };
                            status = fiber.resume(DbnodeConnRes::Rpc(resp));
                            continue;
                        }
                    }
                }
                GenericFiberStatus::Waiting(DbnodeConnOp::DrainCluster {
                    req,
                    deadline_ms,
                    auth_token,
                }) => {
                    if let Err(resp) =
                        self.lane_state
                            .authorize_request(&req, deadline_ms, &auth_token)
                    {
                        let Some(fiber) = self.conns.get_mut(&conn_id) else {
                            return;
                        };
                        status = fiber.resume(DbnodeConnRes::Rpc(resp));
                        continue;
                    }
                    self.conn_ctx.draining.store(true, Ordering::Release);
                    self.metrics.set_ready(false);
                    let (local_drained, local_ok) = self.lane_state.drain_shards();
                    let other_lanes = self.conn_ctx.lane_count.saturating_sub(1);
                    if other_lanes == 0 {
                        let Some(fiber) = self.conns.get_mut(&conn_id) else {
                            return;
                        };
                        status = fiber.resume(DbnodeConnRes::Rpc(RpcResponse::Drain {
                            drained_shards: local_drained,
                            ok: local_ok,
                        }));
                        continue;
                    }
                    let dtok = self.alloc_wait_id();
                    let mut sent = 0usize;
                    let mut all_ok = local_ok;
                    for peer in 0..self.conn_ctx.lane_count {
                        if peer == self.conn_ctx.lane_idx {
                            continue;
                        }
                        if self.send_mesh_reliable(
                            peer,
                            CrossLaneMsg::DrainReq {
                                from_lane: self.conn_ctx.lane_idx,
                                token: dtok,
                            },
                        ) {
                            sent += 1;
                        } else {
                            all_ok = false;
                        }
                    }
                    if sent == 0 {
                        let Some(fiber) = self.conns.get_mut(&conn_id) else {
                            return;
                        };
                        status = fiber.resume(DbnodeConnRes::Rpc(RpcResponse::Drain {
                            drained_shards: local_drained,
                            ok: all_ok,
                        }));
                        continue;
                    }
                    self.pending_drains.insert(
                        dtok,
                        PendingDrain {
                            conn_id,
                            remaining: sent,
                            total_drained: local_drained,
                            all_ok,
                            deadline_at: Instant::now() + self.reply_timeout,
                        },
                    );
                    return;
                }
            }
        }
    }

    fn reap_expired_waiters(&mut self) {
        if self.pending_remotes.is_empty()
            && self.pending_offloads.is_empty()
            && self.pending_drains.is_empty()
        {
            return;
        }
        let now = Instant::now();

        if !self.pending_remotes.is_empty() {
            self.expired_scratch.clear();
            for (&k, w) in &self.pending_remotes {
                if now >= w.deadline_at {
                    self.expired_scratch.push(k);
                }
            }
            for i in 0..self.expired_scratch.len() {
                let tok = self.expired_scratch[i];
                if let Some(w) = self.pending_remotes.remove(&tok) {
                    let resp = err_resp(
                        ErrorCode::IoError,
                        "lane reply timed out".to_string(),
                        &self.conn_ctx.shard_zero,
                        self.conn_ctx.node_id,
                        &self.conn_ctx.owner_addr,
                    );
                    self.resume_conn_rpc(w.conn_id, resp);
                }
            }
        }

        if !self.pending_offloads.is_empty() {
            self.expired_scratch.clear();
            for (&k, w) in &self.pending_offloads {
                if now >= w.deadline_at {
                    self.expired_scratch.push(k);
                }
            }
            for i in 0..self.expired_scratch.len() {
                let tok = self.expired_scratch[i];
                if let Some(w) = self.pending_offloads.remove(&tok) {
                    let resp = err_resp(
                        ErrorCode::IoError,
                        "background offload timed out".to_string(),
                        &self.conn_ctx.shard_zero,
                        self.conn_ctx.node_id,
                        &self.conn_ctx.owner_addr,
                    );
                    self.complete_waiter(w.target, resp);
                }
            }
        }

        if !self.pending_drains.is_empty() {
            self.expired_scratch.clear();
            for (&k, w) in &self.pending_drains {
                if now >= w.deadline_at {
                    self.expired_scratch.push(k);
                }
            }
            for i in 0..self.expired_scratch.len() {
                let tok = self.expired_scratch[i];
                if let Some(d) = self.pending_drains.remove(&tok) {
                    self.resume_conn_rpc(
                        d.conn_id,
                        RpcResponse::Drain {
                            drained_shards: d.total_drained,
                            ok: false,
                        },
                    );
                }
            }
        }
    }
}

impl Drop for LaneFiberDriver {
    fn drop(&mut self) {
        let report = self.driver.shutdown_and_drain();
        for conn in report.unclosed_raw_conns {
            if let Some(fiber) = self.conns.remove(&conn) {
                std::mem::forget(fiber);
            }
        }
        self.conns.clear();
    }
}
