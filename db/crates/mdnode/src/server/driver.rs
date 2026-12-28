//! Per-lane `io_uring` TCP + fiber reactor driver (`LaneFiberDriver`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use laneio::tcp::{TcpCompletion, TcpSource, TCP_TOKEN_MASK};
use laneio::{LaneMeshHandle, LaneWaker, DOMAIN_WAKE};
use morze_metrics::MetricsRegistry;
use morzedb_proto::{ErrorCode, RpcResponse};
use reactor::GenericFiberStatus;
use rtrb::{Consumer, Producer};

use crate::lane::{BgOffloadReq, BgOffloadResp, LaneControl, LaneState, LaneStepOutcome};

use super::conn_fiber::{
    err_resp, spawn_mdnode_conn_fiber, ConnCtx, MdnodeConnFiber, MdnodeConnOp, MdnodeConnRes,
};
use super::{
    set_tcp_nodelay, CrossLaneMsg, ACCEPT_TOKEN, DROP_CANCEL_DEADLINE, DROP_CANCEL_MAX_ATTEMPTS,
    MESH_RETRY_CAP, WAKE_TOKEN,
};

enum WaiterTarget {
    LocalFiber(u64),
    Remote { from_lane: usize, token: u64 },
}

struct PendingOffload {
    target: WaiterTarget,
    deadline_at: Instant,
}

struct PendingRemote {
    conn_token: u64,
    deadline_at: Instant,
}

struct PendingDrain {
    conn_token: u64,
    remaining: usize,
    total_drained: u32,
    all_ok: bool,
    deadline_at: Instant,
}

struct ConnSlot {
    fd: RawFd,
    fiber: MdnodeConnFiber,
    closing: bool,
    close_pending: bool,
    op_in_flight: bool,
}

pub(super) struct LaneFiberDriver {
    listen_fd: OwnedFd,
    pub(super) tcp: TcpSource,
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
    conns: HashMap<u64, ConnSlot>,
    pending_closes: Vec<RawFd>,
    pending_remotes: HashMap<u64, PendingRemote>,
    pending_offloads: HashMap<u64, PendingOffload>,
    pending_drains: HashMap<u64, PendingDrain>,
    next_token: u64,
    next_wait_id: u64,
    accept_armed: bool,
    completions: Vec<TcpCompletion>,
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
        Self {
            listen_fd,
            tcp,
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
            pending_closes: Vec::new(),
            pending_remotes: HashMap::new(),
            pending_offloads: HashMap::new(),
            pending_drains: HashMap::new(),
            next_token: 1,
            next_wait_id: 1,
            accept_armed: false,
            completions: Vec::new(),
            inbox: Vec::new(),
            expired_scratch: Vec::new(),
        }
    }

    fn alloc_token(&mut self) -> u64 {
        loop {
            let tok = self.next_token & TCP_TOKEN_MASK;
            self.next_token = self.next_token.wrapping_add(1) & TCP_TOKEN_MASK;
            if tok == ACCEPT_TOKEN {
                continue;
            }
            if !self.conns.contains_key(&tok) {
                return tok;
            }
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

    fn arm_accept(&mut self) {
        if !self.accept_armed && self.tcp.queue_accept(self.listen_fd.as_raw_fd(), ACCEPT_TOKEN) {
            self.accept_armed = true;
        }
    }

    pub(super) fn arm_wake(&mut self) {
        if !self.wake_armed
            && self
                .tcp
                .ring()
                .push_for(DOMAIN_WAKE, self.waker.poll_add_sqe(WAKE_TOKEN))
        {
            self.wake_armed = true;
        }
    }

    fn drain_wake_completions(&mut self) -> bool {
        self.wake_scratch.clear();
        self.tcp.ring().take(DOMAIN_WAKE, &mut self.wake_scratch);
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
            || self.tcp.ring().parked()
    }

    fn retry_pending_closes(&mut self) {
        while !self.pending_closes.is_empty() {
            let fd = self.pending_closes[0];
            let token = self.alloc_token();
            if self.tcp.queue_close(fd, token) {
                self.pending_closes.swap_remove(0);
            } else {
                return;
            }
        }
        for (&token, slot) in &mut self.conns {
            if slot.close_pending {
                if self.tcp.queue_close(slot.fd, token) {
                    slot.close_pending = false;
                } else {
                    return;
                }
            }
        }
    }

    pub(super) fn run_round(&mut self) -> bool {
        let mut did_work = false;
        self.round_reqs = 0;
        self.lane_state.update_cached_ts();
        if self.flush_mesh_retry() {
            did_work = true;
        }
        self.retry_pending_closes();
        self.arm_accept();
        self.arm_wake();

        // 1. Harvest raw CQEs from the lane io_uring CQ (parking foreign domains)
        //    and drain all DOMAIN_TCP and DOMAIN_WAKE completions.
        self.completions.clear();
        self.tcp.drain_all_for_drop(&mut self.completions);
        if self.drain_wake_completions() {
            did_work = true;
            self.arm_wake();
        }
        if !self.completions.is_empty() {
            did_work = true;
        }
        for i in 0..self.completions.len() {
            let c = self.completions[i];
            if c.token == ACCEPT_TOKEN {
                self.accept_armed = false;
                if c.result >= 0 {
                    let fd = c.result;
                    if self.conns.len() >= self.max_conns {
                        let tok = self.alloc_token();
                        if !self.tcp.queue_close(fd, tok) {
                            self.pending_closes.push(fd);
                        }
                    } else {
                        set_tcp_nodelay(fd);
                        let tok = self.alloc_token();
                        let mut fiber = spawn_mdnode_conn_fiber(Arc::clone(&self.conn_ctx));
                        let status = fiber.start();
                        let slot = ConnSlot {
                            fd,
                            fiber,
                            closing: false,
                            close_pending: false,
                            op_in_flight: false,
                        };
                        self.conns.insert(tok, slot);
                        self.drive_fiber_status(tok, status);
                    }
                }
                self.arm_accept();
            } else if let Some(slot) = self.conns.get_mut(&c.token) {
                if slot.closing {
                    self.conns.remove(&c.token);
                    continue;
                }
                slot.op_in_flight = false;
                let status = slot.fiber.resume(MdnodeConnRes::Io(c.result));
                self.drive_fiber_status(c.token, status);
            }
        }

        // 2. Drain CrossLaneMesh inbox.
        self.inbox.clear();
        if self.mesh.drain_inbox(&mut self.inbox) > 0 {
            did_work = true;
            for i in 0..self.inbox.len() {
                let msg = std::mem::replace(
                    &mut self.inbox[i],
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
        let _ = self.tcp.ring().submit();
        did_work || self.tcp.ring().parked() || self.mesh.has_pending() || !self.mesh_retry.is_empty()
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
            WaiterTarget::LocalFiber(conn_tok) => {
                self.resume_conn_rpc(conn_tok, resp);
            }
            WaiterTarget::Remote { from_lane, token } => {
                let _ = self.send_mesh_reliable(from_lane, CrossLaneMsg::Response { token, resp });
            }
        }
    }

    fn resume_conn_rpc(&mut self, conn_tok: u64, resp: RpcResponse) {
        let status = {
            let Some(slot) = self.conns.get_mut(&conn_tok) else {
                return;
            };
            if slot.closing {
                return;
            }
            slot.fiber.resume(MdnodeConnRes::Rpc(resp))
        };
        self.drive_fiber_status(conn_tok, status);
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
                    self.resume_conn_rpc(waiter.conn_token, resp);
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
                            d.conn_token,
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
        conn_tok: u64,
        mut status: GenericFiberStatus<MdnodeConnOp, ()>,
    ) {
        loop {
            match status {
                GenericFiberStatus::Waiting(MdnodeConnOp::Recv { ptr, len }) => {
                    let Some(slot) = self.conns.get_mut(&conn_tok) else {
                        return;
                    };
                    // SAFETY: `slot.fiber` remains boxed and suspended inside
                    // `self.conns` until its completion arrives (or is canceled
                    // and reaped in `Drop`).
                    if unsafe { self.tcp.queue_recv(slot.fd, ptr, len, conn_tok) } {
                        slot.op_in_flight = true;
                    } else {
                        slot.op_in_flight = false;
                        slot.closing = true;
                        slot.close_pending = !self.tcp.queue_close(slot.fd, conn_tok);
                    }
                    return;
                }
                GenericFiberStatus::Waiting(MdnodeConnOp::Send { ptr, len }) => {
                    let Some(slot) = self.conns.get_mut(&conn_tok) else {
                        return;
                    };
                    // SAFETY: `slot.fiber` remains boxed and suspended inside
                    // `self.conns` until its completion arrives (or is canceled
                    // and reaped in `Drop`).
                    if unsafe { self.tcp.queue_send(slot.fd, ptr, len, conn_tok) } {
                        slot.op_in_flight = true;
                    } else {
                        slot.op_in_flight = false;
                        slot.closing = true;
                        slot.close_pending = !self.tcp.queue_close(slot.fd, conn_tok);
                    }
                    return;
                }
                GenericFiberStatus::Waiting(MdnodeConnOp::ExecLocal {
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
                        let Some(slot) = self.conns.get_mut(&conn_tok) else {
                            return;
                        };
                        status = slot.fiber.resume(MdnodeConnRes::Rpc(resp));
                        continue;
                    }
                    match self
                        .lane_state
                        .handle_request_with_bg_offload(req, deadline_ms, &auth_token)
                    {
                        LaneStepOutcome::Done(resp) => {
                            let Some(slot) = self.conns.get_mut(&conn_tok) else {
                                return;
                            };
                            status = slot.fiber.resume(MdnodeConnRes::Rpc(resp));
                            continue;
                        }
                        LaneStepOutcome::OffloadBg(job) => {
                            let oid = self.alloc_wait_id();
                            match self.bg_offload_tx.push(BgOffloadReq { token: oid, job }) {
                                Ok(()) => {
                                    self.pending_offloads.insert(
                                        oid,
                                        PendingOffload {
                                            target: WaiterTarget::LocalFiber(conn_tok),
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
                                    let Some(slot) = self.conns.get_mut(&conn_tok) else {
                                        return;
                                    };
                                    status = slot.fiber.resume(MdnodeConnRes::Rpc(resp));
                                    continue;
                                }
                            }
                        }
                    }
                }
                GenericFiberStatus::Waiting(MdnodeConnOp::SteerRemote {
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
                        let Some(slot) = self.conns.get_mut(&conn_tok) else {
                            return;
                        };
                        status = slot.fiber.resume(MdnodeConnRes::Rpc(resp));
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
                                    conn_token: conn_tok,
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
                            let Some(slot) = self.conns.get_mut(&conn_tok) else {
                                return;
                            };
                            status = slot.fiber.resume(MdnodeConnRes::Rpc(resp));
                            continue;
                        }
                    }
                }
                GenericFiberStatus::Waiting(MdnodeConnOp::DrainCluster {
                    req,
                    deadline_ms,
                    auth_token,
                }) => {
                    if let Err(resp) =
                        self.lane_state
                            .authorize_request(&req, deadline_ms, &auth_token)
                    {
                        let Some(slot) = self.conns.get_mut(&conn_tok) else {
                            return;
                        };
                        status = slot.fiber.resume(MdnodeConnRes::Rpc(resp));
                        continue;
                    }
                    self.conn_ctx.draining.store(true, Ordering::Release);
                    self.metrics.set_ready(false);
                    let (local_drained, local_ok) = self.lane_state.drain_shards();
                    let other_lanes = self.conn_ctx.lane_count.saturating_sub(1);
                    if other_lanes == 0 {
                        let Some(slot) = self.conns.get_mut(&conn_tok) else {
                            return;
                        };
                        status = slot.fiber.resume(MdnodeConnRes::Rpc(RpcResponse::Drain {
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
                        let Some(slot) = self.conns.get_mut(&conn_tok) else {
                            return;
                        };
                        status = slot.fiber.resume(MdnodeConnRes::Rpc(RpcResponse::Drain {
                            drained_shards: local_drained,
                            ok: all_ok,
                        }));
                        continue;
                    }
                    self.pending_drains.insert(
                        dtok,
                        PendingDrain {
                            conn_token: conn_tok,
                            remaining: sent,
                            total_drained: local_drained,
                            all_ok,
                            deadline_at: Instant::now() + self.reply_timeout,
                        },
                    );
                    return;
                }
                GenericFiberStatus::Waiting(MdnodeConnOp::Close) | GenericFiberStatus::Done(()) => {
                    if let Some(slot) = self.conns.get_mut(&conn_tok) {
                        slot.op_in_flight = false;
                        slot.closing = true;
                        slot.close_pending = !self.tcp.queue_close(slot.fd, conn_tok);
                    }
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
                    self.resume_conn_rpc(w.conn_token, resp);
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
                        d.conn_token,
                        RpcResponse::Drain {
                            drained_shards: d.total_drained,
                            ok: false,
                        },
                    );
                }
            }
        }
    }

    fn drain_tcp_for_drop(
        &mut self,
        pending_tokens: &mut HashSet<u64>,
        cancel_tokens: &mut HashSet<u64>,
        inflight_fds: &mut HashMap<u64, RawFd>,
        close_fds: &mut Vec<RawFd>,
    ) -> bool {
        self.completions.clear();
        self.tcp.drain_all_for_drop(&mut self.completions);
        if self.completions.is_empty() {
            return false;
        }
        for c in &self.completions {
            if cancel_tokens.remove(&c.token) {
                continue;
            }
            if pending_tokens.remove(&c.token) {
                if c.token == ACCEPT_TOKEN {
                    if c.result >= 0 {
                        close_fds.push(c.result);
                    }
                } else if let Some(fd) = inflight_fds.remove(&c.token) {
                    close_fds.push(fd);
                }
            }
        }
        true
    }
}

impl Drop for LaneFiberDriver {
    fn drop(&mut self) {
        let mut pending_tokens: HashSet<u64> = HashSet::new();
        let mut cancel_tokens: HashSet<u64> = HashSet::new();
        let mut inflight_fds: HashMap<u64, RawFd> = HashMap::new();
        let mut close_fds: Vec<RawFd> = Vec::new();
        let mut to_cancel: Vec<u64> = Vec::new();

        if self.accept_armed {
            pending_tokens.insert(ACCEPT_TOKEN);
            to_cancel.push(ACCEPT_TOKEN);
        }
        for (&token, slot) in &self.conns {
            if slot.op_in_flight {
                pending_tokens.insert(token);
                inflight_fds.insert(token, slot.fd);
                to_cancel.push(token);
            } else if slot.closing && !slot.close_pending {
                pending_tokens.insert(token);
            } else {
                close_fds.push(slot.fd);
            }
        }
        close_fds.extend(self.pending_closes.drain(..));

        if !pending_tokens.is_empty() {
            let ring = self.tcp.ring().clone();
            let _ = ring.submit();
            let deadline = Instant::now() + DROP_CANCEL_DEADLINE;

            for target_token in to_cancel {
                let ctok = self.alloc_token();
                let mut attempts = 0u32;
                let mut queued = false;
                while attempts < DROP_CANCEL_MAX_ATTEMPTS && Instant::now() < deadline {
                    if self.tcp.queue_cancel(target_token, ctok) {
                        queued = true;
                        break;
                    }
                    attempts += 1;
                    let _ = ring.submit();
                    self.drain_tcp_for_drop(
                        &mut pending_tokens,
                        &mut cancel_tokens,
                        &mut inflight_fds,
                        &mut close_fds,
                    );
                }
                if queued {
                    cancel_tokens.insert(ctok);
                }
            }

            let _ = ring.submit();
            let mut empty_waits = 0u32;
            while (!pending_tokens.is_empty() || !cancel_tokens.is_empty())
                && Instant::now() < deadline
            {
                let progressed = self.drain_tcp_for_drop(
                    &mut pending_tokens,
                    &mut cancel_tokens,
                    &mut inflight_fds,
                    &mut close_fds,
                );
                if pending_tokens.is_empty() && cancel_tokens.is_empty() {
                    break;
                }
                if !progressed {
                    match ring.wait(1, 50_000) {
                        Ok(0) => {
                            empty_waits += 1;
                            if empty_waits >= 20 {
                                break;
                            }
                        }
                        Ok(_) => {
                            empty_waits = 0;
                        }
                        Err(_) => break,
                    }
                }
            }
        }

        // Any remaining `pending_tokens` timed out before cancel completions arrived;
        // quarantine both their fiber stacks AND their fds so neither is recycled
        // while a kernel SQE could still reference them.
        if !pending_tokens.is_empty() {
            for token in pending_tokens {
                inflight_fds.remove(&token);
                if let Some(slot) = self.conns.remove(&token) {
                    std::mem::forget(slot.fiber);
                }
            }
        }

        for fd in close_fds {
            // SAFETY: `fd` is owned by this lane and no in-flight SQE references it.
            unsafe {
                TcpSource::close_fd_sync(fd);
            }
        }
        self.conns.clear();
        self.accept_armed = false;
    }
}
