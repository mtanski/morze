//! `MdnodeServer`: per-lane `io_uring` `SO_REUSEPORT` TCP server driving
//! shared-nothing lanes with multiplexed stackful `GenericFiber` connections,
//! lock-free `rtrb` `CrossLaneMesh` steering, cooperative `BgOffload`, and
//! live background compaction/auto-split execution.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use laneio::tcp::{TcpCompletion, TcpSource, TCP_TOKEN_MASK};
use laneio::{LaneMeshHandle, LaneRuntime, LaneRuntimeConfig, LaneWaker, DOMAIN_WAKE};
use morze_logging::{
    LogControl, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_COMPACT,
    TAG_FAILOVER, TAG_GC, TAG_LIFECYCLE, TAG_OUTBOX, TAG_SEAL, TAG_SPLIT,
};
use morze_lsm::{LsmConfig, LsmEngine, LsmManifest, LsmScan};
use morze_metrics::{
    GaugeAgg, GaugeDef, MetricsRegistry, MetricsServer, MetricsServerConfig,
};
use morzedb_proto::{
    decode_request_envelope, decode_response, encode_request_envelope, encode_response, ErrorCode,
    OutboxEntry, RequestEnvelope, RpcErrorPayload, RpcRequest, RpcResponse, MAX_FRAME_BYTES,
    PROTOCOL_VERSION,
};
use reactor::{AdaptiveSpinner, GenericFiber, GenericFiberApi, GenericFiberStatus};
use rtrb::{Consumer, Producer, RingBuffer};

use crate::chunk_id::next_bg_chunk_base;
pub use crate::chunk_id::{temp_pins_chunk_id, TEMP_PINS_CHUNK_ID};
use crate::cleanup::{
    defer_compaction_release, discard_staged_compaction, pick_split_key, stage_compaction_job,
    PendingManifestGc,
};
use crate::cluster::{
    now_ms, ClusterMetaStore, HostLeaseManager, InMemoryClusterStore, LeaseStatus,
};
use crate::config::MdnodeConfig;
use crate::lane::{
    BgJob, BgOffloadReq, BgOffloadResp, LaneAuth, LaneControl, LaneState, LaneStepOutcome,
    BG_RING_CAP, METRIC_COUNTERS, METRIC_GAUGES, METRIC_HISTOGRAMS,
};
use crate::meta::{ShardRecord, ShardZero};
use crate::nvme_cache::{NvmeCachingClusterStore, NvmeReadCache};
use crate::outbox::TempPinTable;

/// Optional runtime tuning and TLS settings for [`MdnodeServer`].
#[derive(Debug, Clone, Default)]
pub struct ServerRuntimeOptions {
    /// Adaptive busy-poll window in microseconds before parking on `eventfd`.
    /// Defaults to `0` (pure `eventfd` wakeup, ~5-15 us, 0% idle CPU).
    pub idle_poll_time_us: u64,
    #[cfg(feature = "http-tls")]
    pub http_tls_cert: Option<std::path::PathBuf>,
    #[cfg(feature = "http-tls")]
    pub http_tls_key: Option<std::path::PathBuf>,
}

const LISTEN_BACKLOG: i32 = 128;
const ACCEPT_TOKEN: u64 = 0;
const WAKE_TOKEN: u64 = 0;
const MESH_RING_CAP: usize = 1024;
const MESH_RETRY_CAP: usize = 1024;
const CTRL_RING_CAP: usize = 256;
const OFFLOAD_RING_CAP: usize = 256;
const OUTBOX_SENDER_CAP: usize = 64;
/// Safety-net `io_uring::wait` timeout (100 ms) solely for reaping expired
/// interactive transactions/waiters when idle. Cross-lane mesh messages,
/// `bg_offload` replies, `lane_ctrl` pushes, and shutdown wake immediately via
/// `LaneWaker` (`eventfd`).
const IDLE_SAFETY_TIMEOUT_US: u64 = 100_000;
const BG_IDLE_SLEEP_MS: u64 = 10;
const AUTO_SPLIT_RETRY_BACKOFF: Duration = Duration::from_millis(500);
const DROP_CANCEL_MAX_ATTEMPTS: u32 = 64;
const DROP_CANCEL_DEADLINE: Duration = Duration::from_millis(200);
const CONN_PAYLOAD_SHRINK_THRESHOLD: usize = 64 * 1024;
const CONN_PAYLOAD_SHRINK_TO: usize = 4 * 1024;
const OUTBOX_REMOTE_TIMEOUT: Duration = Duration::from_secs(2);

fn bind_reuseport_with_addr(addr: SocketAddr, backlog: i32) -> io::Result<(OwnedFd, SocketAddr)> {
    let owned = TcpSource::bind_reuseport(addr, backlog)?;
    // SAFETY: `owned` is a valid TCP listening socket; we briefly borrow it via
    // `TcpListener::from_raw_fd` solely to call `local_addr()` (`getsockname`),
    // then immediately convert back to `OwnedFd` without closing it.
    let listener = unsafe { TcpListener::from_raw_fd(owned.into_raw_fd()) };
    let local_addr = listener.local_addr()?;
    Ok((OwnedFd::from(listener), local_addr))
}

#[cfg(unix)]
fn set_tcp_nodelay(fd: RawFd) {
    const IPPROTO_TCP: i32 = 6;
    const TCP_NODELAY: i32 = 1;
    extern "C" {
        fn setsockopt(
            socket: i32,
            level: i32,
            option_name: i32,
            option_value: *const std::ffi::c_void,
            option_len: u32,
        ) -> i32;
    }
    let one: i32 = 1;
    // SAFETY: `fd` is a valid TCP socket owned by this lane; `one` lives for the call.
    unsafe {
        let _ = setsockopt(
            fd,
            IPPROTO_TCP,
            TCP_NODELAY,
            (&one as *const i32).cast(),
            std::mem::size_of::<i32>() as u32,
        );
    }
}

#[cfg(not(unix))]
fn set_tcp_nodelay(_fd: RawFd) {}

enum CrossLaneMsg {
    Request {
        from_lane: usize,
        token: u64,
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: Vec<u8>,
    },
    Response {
        token: u64,
        resp: RpcResponse,
    },
    DrainReq {
        from_lane: usize,
        token: u64,
    },
    DrainResp {
        token: u64,
        drained_shards: u32,
        ok: bool,
    },
}

enum MdnodeConnOp {
    Recv {
        ptr: *mut u8,
        len: u32,
    },
    Send {
        ptr: *const u8,
        len: u32,
    },
    ExecLocal {
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: Vec<u8>,
    },
    SteerRemote {
        target_lane: usize,
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: Vec<u8>,
    },
    DrainCluster {
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: Vec<u8>,
    },
    Close,
}

enum MdnodeConnRes {
    Io(i32),
    Rpc(RpcResponse),
}

type MdnodeConnFiber = GenericFiber<MdnodeConnOp, MdnodeConnRes, ()>;

struct ConnCtx {
    lane_idx: usize,
    lane_count: usize,
    node_id: u64,
    owner_addr: String,
    shard_zero: ShardZero,
    draining: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
}

fn err_resp(
    code: ErrorCode,
    message: String,
    shard_zero: &ShardZero,
    node_id: u64,
    owner_addr: &str,
) -> RpcResponse {
    RpcResponse::Error(RpcErrorPayload {
        code,
        message,
        latest_route_epoch: shard_zero.latest_route_epoch(),
        owner_node_id: node_id,
        owner_addr: owner_addr.to_string(),
    })
}

fn recv_exact_fiber(
    api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>,
    buf: &mut [u8],
) -> bool {
    let mut offset = 0usize;
    while offset < buf.len() {
        let len = (buf.len() - offset).min(u32::MAX as usize) as u32;
        let ptr = unsafe { buf.as_mut_ptr().add(offset) };
        match api.yield_op(MdnodeConnOp::Recv { ptr, len }) {
            MdnodeConnRes::Io(n) if n > 0 => {
                offset = offset.saturating_add((n as usize).min(buf.len() - offset));
            }
            _ => return false,
        }
    }
    true
}

fn send_all_fiber(
    api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>,
    mut data: &[u8],
) -> bool {
    while !data.is_empty() {
        let len = data.len().min(u32::MAX as usize) as u32;
        match api.yield_op(MdnodeConnOp::Send {
            ptr: data.as_ptr(),
            len,
        }) {
            MdnodeConnRes::Io(n) if n > 0 => {
                let sent = (n as usize).min(data.len());
                data = &data[sent..];
            }
            _ => return false,
        }
    }
    true
}

fn write_resp_fiber(
    api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>,
    resp: &RpcResponse,
    out: &mut Vec<u8>,
) -> bool {
    let bytes = match encode_response(resp) {
        Ok(b) => b,
        Err(_) => return false,
    };
    let len = match u32::try_from(bytes.len()) {
        Ok(l) => l,
        Err(_) => return false,
    };
    out.clear();
    out.reserve(4 + bytes.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&bytes);
    send_all_fiber(api, out)
}

fn spawn_mdnode_conn_fiber(ctx: Arc<ConnCtx>) -> MdnodeConnFiber {
    GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>| {
        let mut len_buf = [0u8; 4];
        let mut payload = Vec::with_capacity(512);
        let mut write_buf = Vec::with_capacity(512);
        loop {
            if !recv_exact_fiber(api, &mut len_buf) {
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            let frame_len = u32::from_le_bytes(len_buf) as usize;
            if frame_len == 0 || frame_len > MAX_FRAME_BYTES {
                let resp = err_resp(
                    ErrorCode::InvalidArgument,
                    format!("invalid frame length: {frame_len}"),
                    &ctx.shard_zero,
                    ctx.node_id,
                    &ctx.owner_addr,
                );
                let _ = write_resp_fiber(api, &resp, &mut write_buf);
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            payload.clear();
            if payload.try_reserve_exact(frame_len).is_err() {
                let resp = err_resp(
                    ErrorCode::Overloaded,
                    format!("cannot allocate frame buffer of {frame_len} bytes"),
                    &ctx.shard_zero,
                    ctx.node_id,
                    &ctx.owner_addr,
                );
                let _ = write_resp_fiber(api, &resp, &mut write_buf);
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            payload.resize(frame_len, 0);
            if !recv_exact_fiber(api, &mut payload[..frame_len]) {
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            let resp = match decode_request_envelope(&payload[..frame_len]) {
                Ok(env) => {
                    if env.protocol_version != 0 && env.protocol_version != PROTOCOL_VERSION {
                        err_resp(
                            ErrorCode::InvalidArgument,
                            format!(
                                "unsupported protocol version {} (expected {})",
                                env.protocol_version, PROTOCOL_VERSION
                            ),
                            &ctx.shard_zero,
                            ctx.node_id,
                            &ctx.owner_addr,
                        )
                    } else if matches!(env.request, RpcRequest::Drain { .. }) {
                        match api.yield_op(MdnodeConnOp::DrainCluster {
                            req: env.request,
                            deadline_ms: env.deadline_ms,
                            auth_token: env.auth_token,
                        }) {
                            MdnodeConnRes::Rpc(r) => r,
                            _ => err_resp(
                                ErrorCode::IoError,
                                "unexpected drain result".to_string(),
                                &ctx.shard_zero,
                                ctx.node_id,
                                &ctx.owner_addr,
                            ),
                        }
                    } else if ctx.draining.load(Ordering::Acquire) && is_write_request(&env.request)
                    {
                        err_resp(
                            ErrorCode::Overloaded,
                            "server is draining".to_string(),
                            &ctx.shard_zero,
                            ctx.node_id,
                            &ctx.owner_addr,
                        )
                    } else {
                        let target_lane = target_lane_for_request(&env.request, ctx.lane_count);
                        let op = if target_lane == ctx.lane_idx {
                            MdnodeConnOp::ExecLocal {
                                req: env.request,
                                deadline_ms: env.deadline_ms,
                                auth_token: env.auth_token,
                            }
                        } else {
                            MdnodeConnOp::SteerRemote {
                                target_lane,
                                req: env.request,
                                deadline_ms: env.deadline_ms,
                                auth_token: env.auth_token,
                            }
                        };
                        match api.yield_op(op) {
                            MdnodeConnRes::Rpc(r) => r,
                            _ => err_resp(
                                ErrorCode::IoError,
                                "unexpected rpc result".to_string(),
                                &ctx.shard_zero,
                                ctx.node_id,
                                &ctx.owner_addr,
                            ),
                        }
                    }
                }
                Err(e) => err_resp(
                    ErrorCode::InvalidArgument,
                    format!("decode request failed: {e}"),
                    &ctx.shard_zero,
                    ctx.node_id,
                    &ctx.owner_addr,
                ),
            };
            if payload.capacity() > CONN_PAYLOAD_SHRINK_THRESHOLD {
                payload.clear();
                payload.shrink_to(CONN_PAYLOAD_SHRINK_TO);
            }
            if !write_resp_fiber(api, &resp, &mut write_buf) {
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
        }
    })
}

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

struct LaneFiberDriver {
    listen_fd: OwnedFd,
    tcp: TcpSource,
    waker: Arc<LaneWaker>,
    wake_armed: bool,
    wake_scratch: Vec<(u64, i32)>,
    lane_state: LaneState,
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
    fn new(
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

    fn arm_wake(&mut self) {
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

    fn has_pending_external(&self) -> bool {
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

    fn run_round(&mut self) -> bool {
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

struct LaneInitBundle {
    listen_fd: OwnedFd,
    bg_tx: Producer<BgJob>,
    bg_offload_tx: Producer<BgOffloadReq>,
    bg_offload_rx: Consumer<BgOffloadResp>,
    lane_ctrl_rx: Consumer<LaneControl>,
    logger: morze_logging::LaneLogger,
}

/// Running `mdnode` server instance.
pub struct MdnodeServer {
    cfg: MdnodeConfig,
    local_addr: SocketAddr,
    metrics_addr: Option<SocketAddr>,
    cluster_store: Arc<dyn ClusterMetaStore>,
    nvme_cache: Option<Arc<NvmeReadCache>>,
    shard_zero: ShardZero,
    lease_mgr: Option<HostLeaseManager>,
    lease_status: Arc<LeaseStatus>,
    stopping: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    lane_runtime: Option<LaneRuntime>,
    bg_handle: Option<JoinHandle<()>>,
    bg_jobs_processed: Arc<AtomicU64>,
    shutdown_errors: Arc<AtomicU64>,
    metrics: Arc<MetricsRegistry>,
    metrics_server: Option<MetricsServer>,
    lifecycle_logger: Option<morze_logging::LaneLogger>,
    logger: Option<LoggerSystem>,
    log_control: Arc<LogControl>,
}

impl MdnodeServer {
    /// Start an `MdnodeServer` backed by `cluster_store` with default permissive auth.
    pub fn start_with_store(
        cfg: MdnodeConfig,
        cluster_store: Arc<dyn ClusterMetaStore>,
    ) -> Result<Self, String> {
        Self::start_with_store_and_auth(cfg, cluster_store, LaneAuth::default())
    }

    /// Start an `MdnodeServer` backed by `cluster_store` and pluggable [`LaneAuth`].
    pub fn start_with_store_and_auth(
        cfg: MdnodeConfig,
        cluster_store: Arc<dyn ClusterMetaStore>,
        auth: LaneAuth,
    ) -> Result<Self, String> {
        Self::start_with_store_and_options(
            cfg,
            cluster_store,
            auth,
            ServerRuntimeOptions::default(),
        )
    }

    /// Start an `MdnodeServer` backed by `cluster_store`, [`LaneAuth`], and
    /// [`ServerRuntimeOptions`] (adaptive spin window and optional HTTP TLS).
    pub fn start_with_store_and_options(
        cfg: MdnodeConfig,
        cluster_store: Arc<dyn ClusterMetaStore>,
        auth: LaneAuth,
        opts: ServerRuntimeOptions,
    ) -> Result<Self, String> {
        cfg.validate()?;
        let (listen0, local_addr) = bind_reuseport_with_addr(cfg.bind_addr, LISTEN_BACKLOG)
            .map_err(|e| format!("failed to bind {}: {e}", cfg.bind_addr))?;
        let _ = TcpSource::attach_reuseport_cbpf(listen0.as_raw_fd(), cfg.lanes);

        let mut listen_fds = Vec::with_capacity(cfg.lanes);
        listen_fds.push(listen0);
        for lane_idx in 1..cfg.lanes {
            let (fd, _) = bind_reuseport_with_addr(local_addr, LISTEN_BACKLOG).map_err(|e| {
                format!("failed to bind reuseport lane {lane_idx} on {local_addr}: {e}")
            })?;
            let _ = TcpSource::attach_reuseport_cbpf(fd.as_raw_fd(), cfg.lanes);
            listen_fds.push(fd);
        }

        let mut cfg = cfg;
        cfg.bind_addr = local_addr;

        // Start non-blocking structured logger system.
        let log_level = LogLevel::parse_level(&cfg.log_level).unwrap_or(LogLevel::Info);
        let log_output = match &cfg.log_file {
            Some(path) => LogOutput::File(path.clone()),
            None => LogOutput::None,
        };
        let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: cfg.lanes + 2,
            level: log_level,
            format: LogFormat::Kv,
            output: log_output,
            ..LoggerConfig::default()
        })
        .map_err(|e| format!("failed to start logger system: {e}"))?;
        let log_control = logger_sys.control();
        let logger_arc = Arc::new(logger_sys);

        // Start shared-nothing metrics registry and optional HTTP scrape/debug server.
        let gauge_defs: Vec<GaugeDef> = METRIC_GAUGES
            .iter()
            .map(|d| GaugeDef::new(d.name, d.help, GaugeAgg::Sum))
            .collect();
        let metrics = Arc::new(MetricsRegistry::new(
            "mdnode",
            METRIC_COUNTERS,
            &gauge_defs,
            METRIC_HISTOGRAMS,
            cfg.lanes,
        ));
        let mut metrics_addr = None;
        let metrics_server = if let Some(bind_addr) = cfg.metrics_bind {
            let fr_logger = Arc::clone(&logger_arc);
            let debug_fn = Arc::new(move |limit: usize, fmt: LogFormat| {
                fr_logger.dump_flight_recorder(limit, fmt)
            });
            let srv = MetricsServer::start(
                Arc::clone(&metrics),
                MetricsServerConfig {
                    bind_addr,
                    default_per_lane: cfg.metrics_per_lane,
                    log_control: Some(Arc::clone(&log_control)),
                    debug_logs_fn: Some(debug_fn),
                    debug_trace_fn: None,
                    #[cfg(feature = "http-tls")]
                    tls_cert: opts.http_tls_cert.clone(),
                    #[cfg(feature = "http-tls")]
                    tls_key: opts.http_tls_key.clone(),
                },
            )
            .map_err(|e| format!("failed to start metrics server on {bind_addr}: {e}"))?;
            metrics_addr = Some(srv.local_addr());
            Some(srv)
        } else {
            None
        };

        // Acquire initial host lease and launch isolated renewal thread.
        let lease_mgr = HostLeaseManager::start(
            cfg.node_id,
            local_addr.to_string(),
            cfg.lease_ttl_ms,
            Arc::clone(&cluster_store),
        )?;
        let lease_status = Arc::clone(lease_mgr.status());

        // Load or initialize Shard 0 metadata and enforce leader lease on MZR2 writes.
        let shard_zero = ShardZero::load_or_new(cluster_store.as_ref())?.with_node_id(cfg.node_id);
        shard_zero.require_leader_lease(true);
        let won_shard0_lease = shard_zero
            .try_acquire_shard0_lease(
                cluster_store.as_ref(),
                cfg.node_id,
                &local_addr.to_string(),
                cfg.lease_ttl_ms,
            )
            .is_ok();
        if won_shard0_lease {
            if shard_zero.get_shard(1).is_none() {
                shard_zero.ensure_shard(
                    1,
                    1,
                    cfg.node_id,
                    &local_addr.to_string(),
                    lease_status.epoch(),
                );
                shard_zero.set_owner_lane(1, (1usize % cfg.lanes.max(1)) as u16);
                if shard_zero.save_snapshot(cluster_store.as_ref()).is_err() {
                    let _ = shard_zero.reload_from_store(cluster_store.as_ref());
                }
            }
        } else {
            let _ = shard_zero.reload_from_store(cluster_store.as_ref());
        }

        let stopping = Arc::new(AtomicBool::new(false));
        let draining = Arc::new(AtomicBool::new(false));
        let bg_jobs_processed = Arc::new(AtomicU64::new(0));
        let shutdown_errors = Arc::new(AtomicU64::new(0));

        let mut bg_consumers: Vec<Consumer<BgJob>> = Vec::with_capacity(cfg.lanes);
        let mut bg_offload_req_rxs: Vec<Consumer<BgOffloadReq>> = Vec::with_capacity(cfg.lanes);
        let mut bg_offload_resp_txs: Vec<Producer<BgOffloadResp>> = Vec::with_capacity(cfg.lanes);
        let mut lane_ctrl_txs: Vec<Producer<LaneControl>> = Vec::with_capacity(cfg.lanes);

        let lane_bundles_slot: Arc<std::sync::Mutex<Vec<Option<LaneInitBundle>>>> =
            Arc::new(std::sync::Mutex::new(Vec::with_capacity(cfg.lanes)));
        {
            let mut guard = lane_bundles_slot.lock().expect("init bundles lock poisoned");
            for listen_fd in listen_fds {
                let (bg_tx, bg_rx) = RingBuffer::<BgJob>::new(BG_RING_CAP);
                let (off_req_tx, off_req_rx) = RingBuffer::<BgOffloadReq>::new(OFFLOAD_RING_CAP);
                let (off_resp_tx, off_resp_rx) = RingBuffer::<BgOffloadResp>::new(OFFLOAD_RING_CAP);
                let (ctrl_tx, ctrl_rx) = RingBuffer::<LaneControl>::new(CTRL_RING_CAP);
                bg_consumers.push(bg_rx);
                bg_offload_req_rxs.push(off_req_rx);
                bg_offload_resp_txs.push(off_resp_tx);
                lane_ctrl_txs.push(ctrl_tx);
                guard.push(Some(LaneInitBundle {
                    listen_fd,
                    bg_tx,
                    bg_offload_tx: off_req_tx,
                    bg_offload_rx: off_resp_rx,
                    lane_ctrl_rx: ctrl_rx,
                    logger: lane_loggers.remove(0),
                }));
            }
        }

        // Launch per-lane `LaneRuntime` threads BEFORE `mdnode-bg` so the
        // per-lane `LaneWaker` doorbells can be wired directly into `mdnode-bg`
        // for `lane_ctrl` and `bg_offload` wakeups.
        let lane_cfg_shared = cfg.clone();
        let lane_store_shared = Arc::clone(&cluster_store);
        let lane_s0_shared = shard_zero.clone();
        let lane_lease_shared = Arc::clone(&lease_status);
        let lane_auth_shared = auth;
        let lane_metrics_shared = Arc::clone(&metrics);
        let lane_drain_shared = Arc::clone(&draining);
        let lane_stop_shared = Arc::clone(&stopping);
        let lane_max_conns = (cfg.max_connections / cfg.lanes.max(1)).max(1);
        let lane_max_ingress = (cfg.ingress_channel_cap / cfg.lanes.max(1)).max(1);
        let lane_reply_timeout = Duration::from_millis(cfg.reply_timeout_ms.max(100));
        let lane_idle_poll_time_us = opts.idle_poll_time_us;
        let lane_owner_addr = local_addr.to_string();

        let runtime_cfg = LaneRuntimeConfig {
            num_lanes: cfg.lanes,
            ring_sq: 256,
            ring_cq: 512,
            pin_cores: false,
            mesh_ring_cap: MESH_RING_CAP,
        };
        let lane_runtime =
            LaneRuntime::spawn_with_mesh::<CrossLaneMsg, _>(runtime_cfg, move |lane, mesh| {
                let bundle = lane_bundles_slot
                    .lock()
                    .expect("init bundles lock poisoned")[lane.lane_id]
                    .take()
                    .expect("lane init bundle already taken");
                let tcp = TcpSource::new(Arc::clone(&lane.ring));
                let lane_state = LaneState::new(
                    lane.lane_id,
                    &lane_cfg_shared,
                    Arc::clone(&lane_store_shared),
                    lane_s0_shared.clone(),
                    Arc::clone(&lane_lease_shared),
                    bundle.bg_tx,
                    lane_auth_shared.clone(),
                    bundle.logger,
                    lane_metrics_shared.lane_writer(lane.lane_id),
                );
                let conn_ctx = Arc::new(ConnCtx {
                    lane_idx: lane.lane_id,
                    lane_count: lane_cfg_shared.lanes,
                    node_id: lane_cfg_shared.node_id,
                    owner_addr: lane_owner_addr.clone(),
                    shard_zero: lane_s0_shared.clone(),
                    draining: Arc::clone(&lane_drain_shared),
                    stopping: Arc::clone(&lane_stop_shared),
                });
                let mut driver = LaneFiberDriver::new(
                    bundle.listen_fd,
                    tcp,
                    Arc::clone(&lane.waker),
                    lane_state,
                    mesh,
                    bundle.bg_offload_tx,
                    bundle.bg_offload_rx,
                    bundle.lane_ctrl_rx,
                    conn_ctx,
                    Arc::clone(&lane_metrics_shared),
                    lane_max_conns,
                    lane_max_ingress,
                    lane_reply_timeout,
                );
                let mut spinner = AdaptiveSpinner::new(lane_idle_poll_time_us);
                while !lane.is_stopped() {
                    let did_work = driver.run_round();
                    if did_work || lane.is_stopped() {
                        spinner.reset();
                        continue;
                    }
                    if spinner.should_spin(false) {
                        std::hint::spin_loop();
                        continue;
                    }
                    driver.arm_wake();
                    let _ = driver.tcp.ring().submit();
                    if !driver.wake_armed {
                        driver.arm_wake();
                        if driver.wake_armed {
                            let _ = driver.tcp.ring().submit();
                        }
                    }
                    driver.waker.enter_sleep();
                    if !driver.has_pending_external() && !lane.is_stopped() {
                        if driver.wake_armed {
                            let _ = lane.ring.wait(1, IDLE_SAFETY_TIMEOUT_US);
                        } else {
                            let _ = lane.ring.wait(0, 0);
                        }
                    }
                    driver.waker.exit_sleep();
                    let _ = driver.waker.drain();
                }
                // Drain queued completions/messages before flushing shards on shutdown.
                let _ = driver.run_round();
                driver.lane_state.flush_and_shutdown();
            })
            .map_err(|e| format!("failed to spawn LaneRuntime: {e}"))?;
        let bg_lane_wakers: Vec<Arc<LaneWaker>> = lane_runtime.wakers().to_vec();

        // Background worker exclusively owning TempPinTable and executing live
        // compaction, auto-split, outbox, GC, and TempPin offload jobs.
        let bg_stop = Arc::clone(&stopping);
        let bg_count = Arc::clone(&bg_jobs_processed);
        let bg_shutdown_errors = Arc::clone(&shutdown_errors);
        let nvme_cache: Option<Arc<NvmeReadCache>> = match &cfg.nvme_cache_path {
            Some(path) => Some(Arc::new(
                NvmeReadCache::open(path, cfg.nvme_cache_max_bytes).map_err(|e| {
                    format!(
                        "failed to open nvme_cache at '{}': {e}",
                        path.display()
                    )
                })?,
            )),
            None => None,
        };
        let bg_store: Arc<dyn ClusterMetaStore> = match &nvme_cache {
            Some(cache) => Arc::new(NvmeCachingClusterStore::new(
                Arc::clone(&cluster_store),
                Arc::clone(cache),
            )),
            None => Arc::clone(&cluster_store),
        };
        let bg_raw_store = Arc::clone(&cluster_store);
        let bg_grace_ms = cfg.manifest_gc_grace_ms;
        let bg_lease_ttl_ms = cfg.lease_ttl_ms;
        let bg_node_id = cfg.node_id;
        let bg_addr = local_addr.to_string();
        let bg_lanes = cfg.lanes;
        let bg_failover_poll_ms = cfg.failover_poll_ms;
        let bg_lsm_cfg = cfg.lsm.clone();
        let bg_s0 = shard_zero.clone();
        let bg_lease = Arc::clone(&lease_status);
        let bg_pins_chunk_id = temp_pins_chunk_id(&cfg.tenant_id, cfg.node_id);
        let mut bg_logger = lane_loggers.remove(0);
        let lifecycle_logger = lane_loggers.remove(0);
        let initial_temp_pins = load_persisted_pins(bg_raw_store.as_ref(), bg_pins_chunk_id)?;

        let bg_handle = thread::Builder::new()
            .name(format!("mdnode-bg-{}", cfg.node_id))
            .spawn(move || {
                let bg_start = Instant::now();
                let mut pending_gc = PendingManifestGc::new(bg_grace_ms);
                let mut pending_durable_gc: Vec<u128> = Vec::new();
                let mut temp_pins = initial_temp_pins;
                let mut pins_dirty = false;
                let mut shard_zero_dirty = false;
                let mut last_failover_check = Instant::now();
                let renew_interval = Duration::from_millis((bg_lease_ttl_ms / 3).clamp(50, 5_000));
                let mut last_s0_lease_renew = Instant::now();
                let mut bg_next_sst_chunk_id = next_bg_chunk_base(0x2, bg_node_id);
                let mut bg_next_manifest_chunk_id = next_bg_chunk_base(0x3, bg_node_id);
                let mut sent_auto_splits: BTreeMap<u64, (u64, Instant)> = BTreeMap::new();
                let mut pending_ctrl: Vec<VecDeque<LaneControl>> =
                    (0..bg_lanes).map(|_| VecDeque::new()).collect();
                let mut pending_offload_resps: Vec<VecDeque<BgOffloadResp>> =
                    (0..bg_lanes).map(|_| VecDeque::new()).collect();

                // Dedicated bounded 1-thread sender for remote outbox RPC delivery so
                // `mdnode-bg` never blocks on remote TCP I/O.
                let (outbox_tx, outbox_rx) =
                    mpsc::sync_channel::<(SocketAddr, RpcRequest)>(OUTBOX_SENDER_CAP);
                let outbox_handle = thread::Builder::new()
                    .name(format!("mdnode-outbox-{bg_node_id}"))
                    .spawn(move || {
                        while let Ok((addr, req)) = outbox_rx.recv() {
                            let _ = send_framed_request(addr, req, OUTBOX_REMOTE_TIMEOUT);
                        }
                    })
                    .ok();

                while !bg_stop.load(Ordering::Acquire) {
                    let mut did_work = false;
                    let ts_us = bg_start.elapsed().as_micros() as u64;
                    if bg_lease.is_valid() && last_s0_lease_renew.elapsed() >= renew_interval {
                        last_s0_lease_renew = Instant::now();
                        match bg_s0.try_acquire_shard0_lease(
                            bg_raw_store.as_ref(),
                            bg_node_id,
                            &bg_addr,
                            bg_lease_ttl_ms,
                        ) {
                            Ok(_) => {}
                            Err(e) => {
                                if e.contains("held by node") {
                                    bg_s0.clear_leader_lease();
                                } else {
                                    bg_logger.warn(
                                        ts_us,
                                        TAG_LIFECYCLE,
                                        0,
                                        0,
                                        ErrorCode::IoError as i64,
                                        0,
                                        &format!("transient shard0 lease renewal error: {e}"),
                                    );
                                }
                            }
                        }
                    } else if !bg_lease.is_valid() {
                        bg_s0.clear_leader_lease();
                    }

                    // Retry draining pending control messages and offload responses before
                    // popping new work.
                    if flush_pending_ctrl(&mut lane_ctrl_txs, &mut pending_ctrl, &bg_lane_wakers) {
                        did_work = true;
                    }
                    if flush_pending_offload_resps(
                        &mut bg_offload_resp_txs,
                        &mut pending_offload_resps,
                        &bg_lane_wakers,
                    ) {
                        did_work = true;
                    }

                    // Drain cooperative BgOffload requests (non-blocking TempPin).
                    for lane_idx in 0..bg_offload_req_rxs.len() {
                        while let Ok(off) = bg_offload_req_rxs[lane_idx].pop() {
                            let res = match off.job {
                                BgJob::TempPin {
                                    target_hash,
                                    ttl_ms: _,
                                    expires_at_ms,
                                    reply,
                                } => {
                                    let r = process_temp_pin(
                                        bg_pins_chunk_id,
                                        target_hash,
                                        expires_at_ms,
                                        bg_raw_store.as_ref(),
                                        &mut temp_pins,
                                        &mut pins_dirty,
                                        &mut bg_logger,
                                        ts_us,
                                    );
                                    if let Some(tx) = reply {
                                        let _ = tx.try_send(r.clone());
                                    }
                                    r
                                }
                                other => {
                                    process_bg_job(
                                        bg_node_id,
                                        bg_lanes,
                                        bg_pins_chunk_id,
                                        &bg_lsm_cfg,
                                        &bg_s0,
                                        &mut bg_next_sst_chunk_id,
                                        &mut bg_next_manifest_chunk_id,
                                        &mut sent_auto_splits,
                                        &mut shard_zero_dirty,
                                        &mut lane_ctrl_txs,
                                        &mut pending_ctrl,
                                        &bg_lane_wakers,
                                        Some(&outbox_tx),
                                        other,
                                        &mut pending_gc,
                                        &mut pending_durable_gc,
                                        bg_store.as_ref(),
                                        bg_raw_store.as_ref(),
                                        &mut temp_pins,
                                        &mut pins_dirty,
                                        &mut bg_logger,
                                        ts_us,
                                    );
                                    Ok(0)
                                }
                            };
                            push_offload_resp(
                                lane_idx,
                                BgOffloadResp {
                                    token: off.token,
                                    result: res,
                                },
                                &mut bg_offload_resp_txs,
                                &mut pending_offload_resps,
                                &bg_lane_wakers,
                            );
                            bg_count.fetch_add(1, Ordering::Relaxed);
                            did_work = true;
                        }
                    }

                    // Drain regular per-lane BgJob rings.
                    for cons in &mut bg_consumers {
                        while let Ok(job) = cons.pop() {
                            if matches!(job, BgJob::ShardFlushed { .. }) {
                                shard_zero_dirty = true;
                            }
                            process_bg_job(
                                bg_node_id,
                                bg_lanes,
                                bg_pins_chunk_id,
                                &bg_lsm_cfg,
                                &bg_s0,
                                &mut bg_next_sst_chunk_id,
                                &mut bg_next_manifest_chunk_id,
                                &mut sent_auto_splits,
                                &mut shard_zero_dirty,
                                &mut lane_ctrl_txs,
                                &mut pending_ctrl,
                                &bg_lane_wakers,
                                Some(&outbox_tx),
                                job,
                                &mut pending_gc,
                                &mut pending_durable_gc,
                                bg_store.as_ref(),
                                bg_raw_store.as_ref(),
                                &mut temp_pins,
                                &mut pins_dirty,
                                &mut bg_logger,
                                ts_us,
                            );
                            bg_count.fetch_add(1, Ordering::Relaxed);
                            did_work = true;
                        }
                    }

                    if shard_zero_dirty {
                        if bg_s0.leader_lease_epoch().is_some() {
                            if let Ok(proof) = bg_s0.save_snapshot_with_proof(bg_raw_store.as_ref()) {
                                shard_zero_dirty = false;
                                let now = now_ms();
                                for cid in pending_durable_gc.drain(..) {
                                    pending_gc.enqueue_after_snapshot(cid, now, &proof);
                                }
                            }
                        } else if matches!(
                            bg_s0.reload_from_store(bg_raw_store.as_ref()),
                            Ok(true)
                        ) {
                            shard_zero_dirty = false;
                            pending_durable_gc.clear();
                        }
                    }
                    if pins_dirty {
                        if persist_pins(bg_raw_store.as_ref(), bg_pins_chunk_id, &temp_pins).is_ok()
                        {
                            pins_dirty = false;
                        }
                    }
                    if !shard_zero_dirty && !pending_gc.is_empty() {
                        drain_gc_with_pins(
                            &mut pending_gc,
                            bg_store.as_ref(),
                            &mut temp_pins,
                            &mut pins_dirty,
                            &mut bg_logger,
                            ts_us,
                        );
                    }
                    if bg_failover_poll_ms > 0
                        && last_failover_check.elapsed()
                            >= Duration::from_millis(bg_failover_poll_ms)
                    {
                        last_failover_check = Instant::now();
                        match reconcile_dead_leases_with(
                            bg_node_id,
                            &bg_addr,
                            bg_lanes,
                            bg_lease_ttl_ms,
                            bg_raw_store.as_ref(),
                            &bg_s0,
                            &bg_lease,
                        ) {
                            Ok(claimed) => {
                                if !claimed.is_empty() {
                                    bg_logger.info(
                                        ts_us,
                                        TAG_FAILOVER,
                                        0,
                                        0,
                                        claimed.len() as i64,
                                        0,
                                        "autonomous failover claimed orphaned shards",
                                    );
                                }
                            }
                            Err(e) => {
                                bg_logger.warn(
                                    ts_us,
                                    TAG_FAILOVER,
                                    0,
                                    0,
                                    ErrorCode::IoError as i64,
                                    0,
                                    &e,
                                );
                            }
                        }
                    }
                    if !did_work {
                        thread::sleep(Duration::from_millis(BG_IDLE_SLEEP_MS));
                    }
                }

                // Final drain on shutdown.
                let ts_us = bg_start.elapsed().as_micros() as u64;
                let _ = flush_pending_ctrl(&mut lane_ctrl_txs, &mut pending_ctrl, &bg_lane_wakers);
                let _ = flush_pending_offload_resps(
                    &mut bg_offload_resp_txs,
                    &mut pending_offload_resps,
                    &bg_lane_wakers,
                );
                for lane_idx in 0..bg_offload_req_rxs.len() {
                    while let Ok(off) = bg_offload_req_rxs[lane_idx].pop() {
                        let res = match off.job {
                            BgJob::TempPin {
                                target_hash,
                                ttl_ms: _,
                                expires_at_ms,
                                reply,
                            } => {
                                let r = process_temp_pin(
                                    bg_pins_chunk_id,
                                    target_hash,
                                    expires_at_ms,
                                    bg_raw_store.as_ref(),
                                    &mut temp_pins,
                                    &mut pins_dirty,
                                    &mut bg_logger,
                                    ts_us,
                                );
                                if let Some(tx) = reply {
                                    let _ = tx.try_send(r.clone());
                                }
                                r
                            }
                            BgJob::Compact { .. }
                            | BgJob::AutoSplit { .. }
                            | BgJob::DrainOutbox { .. }
                            | BgJob::ShardFlushed { .. }
                            | BgJob::GcManifests { .. } => Err("server shutting down".to_string()),
                        };
                        push_offload_resp(
                            lane_idx,
                            BgOffloadResp {
                                token: off.token,
                                result: res,
                            },
                            &mut bg_offload_resp_txs,
                            &mut pending_offload_resps,
                            &bg_lane_wakers,
                        );
                        bg_count.fetch_add(1, Ordering::Relaxed);
                    }
                }
                for cons in &mut bg_consumers {
                    while let Ok(job) = cons.pop() {
                        if matches!(job, BgJob::ShardFlushed { .. }) {
                            shard_zero_dirty = true;
                        }
                        process_bg_job(
                            bg_node_id,
                            bg_lanes,
                            bg_pins_chunk_id,
                            &bg_lsm_cfg,
                            &bg_s0,
                            &mut bg_next_sst_chunk_id,
                            &mut bg_next_manifest_chunk_id,
                            &mut sent_auto_splits,
                            &mut shard_zero_dirty,
                            &mut lane_ctrl_txs,
                            &mut pending_ctrl,
                            &bg_lane_wakers,
                            None,
                            job,
                            &mut pending_gc,
                            &mut pending_durable_gc,
                            bg_store.as_ref(),
                            bg_raw_store.as_ref(),
                            &mut temp_pins,
                            &mut pins_dirty,
                            &mut bg_logger,
                            ts_us,
                        );
                        bg_count.fetch_add(1, Ordering::Relaxed);
                    }
                }
                let _ = flush_pending_ctrl(&mut lane_ctrl_txs, &mut pending_ctrl, &bg_lane_wakers);
                let _ = flush_pending_offload_resps(
                    &mut bg_offload_resp_txs,
                    &mut pending_offload_resps,
                    &bg_lane_wakers,
                );
                drop(outbox_tx);
                if let Some(h) = outbox_handle {
                    let _ = h.join();
                }
                if pins_dirty {
                    if let Err(e) =
                        persist_pins(bg_raw_store.as_ref(), bg_pins_chunk_id, &temp_pins)
                    {
                        bg_logger.error(
                            ts_us,
                            TAG_LIFECYCLE,
                            0,
                            0,
                            ErrorCode::IoError as i64,
                            0,
                            &format!("shutdown persist_pins failed: {e}"),
                        );
                        bg_shutdown_errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if !shard_zero_dirty {
                    drain_gc_with_pins(
                        &mut pending_gc,
                        bg_store.as_ref(),
                        &mut temp_pins,
                        &mut pins_dirty,
                        &mut bg_logger,
                        ts_us,
                    );
                }
            })
            .map_err(|e| format!("failed to spawn bg worker thread: {e}"))?;

        metrics.set_ready(true);
        let _ = TAG_LIFECYCLE;

        let logger_opt = Arc::try_unwrap(logger_arc).ok();
        Ok(Self {
            cfg,
            local_addr,
            metrics_addr,
            cluster_store,
            nvme_cache,
            shard_zero,
            lease_mgr: Some(lease_mgr),
            lease_status,
            stopping,
            draining,
            lane_runtime: Some(runtime_from_ok(lane_runtime)),
            bg_handle: Some(bg_handle),
            bg_jobs_processed,
            shutdown_errors,
            metrics,
            metrics_server,
            lifecycle_logger: Some(lifecycle_logger),
            logger: logger_opt,
            log_control,
        })
    }

    /// Start an `MdnodeServer` using an isolated [`InMemoryClusterStore`].
    pub fn start_in_memory(cfg: MdnodeConfig) -> Result<(Self, InMemoryClusterStore), String> {
        let store = InMemoryClusterStore::new();
        let server = Self::start_with_store(cfg, Arc::new(store.clone()))?;
        Ok((server, store))
    }

    /// Actual bound TCP socket address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Bound metrics HTTP socket address if `metrics_bind` was configured.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    /// Shared metrics registry.
    pub fn metrics_registry(&self) -> &Arc<MetricsRegistry> {
        &self.metrics
    }

    /// Optional off-lane Tier-2 local NVMe ephemeral read cache.
    pub fn nvme_cache(&self) -> Option<&Arc<NvmeReadCache>> {
        self.nvme_cache.as_ref()
    }

    /// Shared runtime log control block.
    pub fn log_control(&self) -> &Arc<LogControl> {
        &self.log_control
    }

    /// Shared handle to `Shard 0` system metadata.
    pub fn shard_zero(&self) -> &ShardZero {
        &self.shard_zero
    }

    /// Shared host-lease status handle (useful for fault/fencing tests).
    pub fn lease_status(&self) -> &Arc<LeaseStatus> {
        &self.lease_status
    }

    /// Return `true` if a `Drain` RPC has transitioned the server into draining mode.
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// Number of background `rtrb` jobs processed so far.
    pub fn bg_jobs_processed(&self) -> u64 {
        self.bg_jobs_processed.load(Ordering::Relaxed)
    }

    /// Number of errors recorded during graceful shutdown (`save_snapshot` / `persist_pins`).
    pub fn shutdown_errors(&self) -> u64 {
        self.shutdown_errors.load(Ordering::Relaxed)
    }

    /// Node configuration.
    pub fn config(&self) -> &MdnodeConfig {
        &self.cfg
    }

    /// Reconcile dead host leases: seal manifest/WAL chunks (`OP_POOL_SEAL`) of
    /// orphaned shards owned by nodes without an active lease in `cluster_store`,
    /// then claim ownership before serving writes for those shards.
    pub fn reconcile_dead_leases(&self) -> Result<Vec<ShardRecord>, String> {
        reconcile_dead_leases_with(
            self.cfg.node_id,
            &self.local_addr.to_string(),
            self.cfg.lanes,
            self.cfg.lease_ttl_ms,
            self.cluster_store.as_ref(),
            &self.shard_zero,
            &self.lease_status,
        )
    }

    /// Gracefully stop ingress, flush lanes, snapshot `Shard 0`, stop metrics/logger,
    /// and release host lease.
    pub fn shutdown(&mut self) {
        self.draining.store(true, Ordering::Release);
        self.metrics.set_ready(false);
        if self.stopping.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(rt) = self.lane_runtime.take() {
            rt.shutdown();
        }
        if let Some(h) = self.bg_handle.take() {
            let _ = h.join();
        }
        if let Some(mut ms) = self.metrics_server.take() {
            ms.shutdown();
        }
        if let Some(s0_epoch) = self.shard_zero.leader_lease_epoch() {
            if let Err(e) = self.shard_zero.save_snapshot(self.cluster_store.as_ref()) {
                self.shutdown_errors.fetch_add(1, Ordering::Relaxed);
                if let Some(ref mut logger) = self.lifecycle_logger {
                    logger.error(
                        0,
                        TAG_LIFECYCLE,
                        0,
                        0,
                        ErrorCode::IoError as i64,
                        0,
                        &format!("shutdown save_snapshot failed: {e}"),
                    );
                }
            }
            let _ = self.cluster_store.release_shard0_lease(s0_epoch);
            self.shard_zero.clear_leader_lease();
        }
        if let Some(mut lm) = self.lease_mgr.take() {
            lm.shutdown();
        }
        drop(self.lifecycle_logger.take());
        if let Some(mut log_sys) = self.logger.take() {
            log_sys.shutdown();
        }
    }
}

#[inline]
fn runtime_from_ok(rt: LaneRuntime) -> LaneRuntime {
    rt
}

impl Drop for MdnodeServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn reconcile_dead_leases_with(
    my_id: u64,
    my_addr: &str,
    lanes: usize,
    lease_ttl_ms: u64,
    cluster_store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    lease_status: &LeaseStatus,
) -> Result<Vec<ShardRecord>, String> {
    if !lease_status.is_valid() {
        return Err("cannot reconcile dead leases: local host lease invalid".to_string());
    }
    let lane_count = lanes.max(1);
    let mut last_err = None;

    'retry: for _attempt in 0..4 {
        if !lease_status.is_valid() {
            return Err("cannot reconcile dead leases: local host lease invalid".to_string());
        }
        shard_zero.reload_from_store(cluster_store)?;
        let now = now_ms();
        let active_leases = cluster_store.list_leases(now)?;
        let live_nodes: BTreeSet<u64> = active_leases.into_iter().map(|(nid, ..)| nid).collect();

        let mut claim_epoch = lease_status.fencing_epoch().max(lease_status.epoch());

        let all_shards: Vec<ShardRecord> = shard_zero
            .all_shard_ids()
            .into_iter()
            .filter_map(|sid| shard_zero.get_shard(sid))
            .collect();

        let mut dead_nodes = BTreeSet::new();
        for rec in &all_shards {
            if rec.state != "split"
                && rec.owner_node_id != my_id
                && !live_nodes.contains(&rec.owner_node_id)
            {
                dead_nodes.insert(rec.owner_node_id);
            }
        }
        if dead_nodes.is_empty() {
            return Ok(Vec::new());
        }

        if shard_zero.leader_lease_epoch().is_none() {
            shard_zero.try_acquire_shard0_lease(cluster_store, my_id, my_addr, lease_ttl_ms)?;
        }

        let mut claimed_all = Vec::new();
        for dead_id in dead_nodes {
            let max_dead_shard_epoch = all_shards
                .iter()
                .filter(|r| r.state != "split" && r.owner_node_id == dead_id)
                .map(|r| r.host_lease_epoch)
                .max()
                .unwrap_or(0);

            if claim_epoch <= max_dead_shard_epoch {
                for _ in 0..16 {
                    let minted = cluster_store.next_cluster_epoch()?;
                    claim_epoch = claim_epoch.max(minted);
                    if claim_epoch > max_dead_shard_epoch {
                        break;
                    }
                }
                if claim_epoch <= max_dead_shard_epoch {
                    return Err(format!(
                        "failed to mint fencing epoch > {max_dead_shard_epoch} for dead node {dead_id}"
                    ));
                }
                if lease_status.was_lost() {
                    return Err(
                        "cannot reconcile dead leases: local host lease lost while minting epoch"
                            .to_string(),
                    );
                }
                lease_status.advance_epoch(claim_epoch);
            }

            // Fence stale writers by sealing all active manifest, log manifest,
            // and active/unsealed morze-log segment chunks BEFORE claiming ownership.
            for rec in all_shards
                .iter()
                .filter(|r| r.state != "split" && r.owner_node_id == dead_id)
            {
                let lm_cid = if rec.log_manifest_chunk_id != 0 {
                    rec.log_manifest_chunk_id
                } else {
                    shard_zero
                        .log_manifest_store()
                        .get(rec.shard_id)
                        .map(|p| p.chunk_id)
                        .unwrap_or(0)
                };
                for &cid in &[rec.manifest_chunk_id, lm_cid] {
                    if cid == 0 {
                        continue;
                    }
                    if let Err(e) = cluster_store.seal_chunk_opt(cid, claim_epoch) {
                        return Err(format!(
                            "failed to seal chunk {cid:#x} for dead node {dead_id} shard {}: {e}",
                            rec.shard_id
                        ));
                    }
                }
                if lm_cid != 0 {
                    match cluster_store.get_chunk(lm_cid) {
                        Ok(Some(bytes)) => {
                            let log_manifest = morze_log::decode_manifest(&bytes).map_err(|e| {
                                format!(
                                    "failed to decode log manifest chunk {lm_cid:#x} for dead node {dead_id} shard {}: {e}",
                                    rec.shard_id
                                )
                            })?;
                            for seg in log_manifest.segments {
                                if seg.chunk_id == 0 {
                                    continue;
                                }
                                if let Err(e) =
                                    cluster_store.seal_chunk_opt(seg.chunk_id, claim_epoch)
                                {
                                    return Err(format!(
                                        "failed to seal wal segment {:#x} for dead node {dead_id} shard {}: {e}",
                                        seg.chunk_id, rec.shard_id
                                    ));
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(e) => {
                            return Err(format!(
                                "failed to read log manifest chunk {lm_cid:#x} for dead node {dead_id} shard {}: {e}",
                                rec.shard_id
                            ));
                        }
                    }
                }
            }

            if !lease_status.is_valid() {
                return Err(
                    "cannot claim orphaned shards: local host lease lost during seal".to_string(),
                );
            }

            match shard_zero.claim_orphaned_shards_durable(
                dead_id,
                my_id,
                my_addr,
                lane_count,
                claim_epoch,
                cluster_store,
            ) {
                Ok(claimed) => claimed_all.extend(claimed),
                Err(e) if e.contains("CAS failed: lost root pointer race") => {
                    let _ = shard_zero.reload_from_store(cluster_store);
                    last_err = Some(e);
                    continue 'retry;
                }
                Err(e) => return Err(e),
            }
        }
        return Ok(claimed_all);
    }
    Err(last_err.unwrap_or_else(|| "shard 0 snapshot CAS failed after retries".to_string()))
}

fn load_persisted_pins(
    store: &dyn ClusterMetaStore,
    pins_chunk_id: u128,
) -> Result<TempPinTable, String> {
    match store.get_chunk(pins_chunk_id)? {
        Some(bytes) => TempPinTable::deserialize(&bytes).map_err(|e| {
            format!("corrupt persisted temp pin table at chunk {pins_chunk_id:#x}: {e}")
        }),
        None => Ok(TempPinTable::new()),
    }
}

fn persist_pins(
    store: &dyn ClusterMetaStore,
    pins_chunk_id: u128,
    pins: &TempPinTable,
) -> Result<(), String> {
    store.put_chunk(pins_chunk_id, pins.serialize())
}

#[allow(clippy::too_many_arguments)]
fn process_temp_pin(
    pins_chunk_id: u128,
    target_hash: Vec<u8>,
    expires_at_ms: u64,
    store: &dyn ClusterMetaStore,
    temp_pins: &mut TempPinTable,
    pins_dirty: &mut bool,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) -> Result<u64, String> {
    let now = now_ms();
    if let Err(e) = temp_pins.pin_until(target_hash, expires_at_ms, now) {
        logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::Overloaded as i64, 0, &e);
        return Err(format!("overloaded: {e}"));
    }
    *pins_dirty = true;
    if let Err(e) = persist_pins(store, pins_chunk_id, temp_pins) {
        logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::IoError as i64, 0, &e);
        Err(format!("io: {e}"))
    } else {
        *pins_dirty = false;
        Ok(expires_at_ms)
    }
}

fn drain_gc_with_pins(
    pending_gc: &mut PendingManifestGc,
    store: &dyn ClusterMetaStore,
    temp_pins: &mut TempPinTable,
    pins_dirty: &mut bool,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    let now = now_ms();
    if temp_pins.reap_expired(now) > 0 {
        *pins_dirty = true;
    }
    match pending_gc.drain_ready_checked(now, store, |chunk_id, ts| {
        temp_pins.is_pinned(&chunk_id.to_le_bytes(), ts)
    }) {
        Ok(deleted) => {
            if !deleted.is_empty() {
                logger.debug(
                    ts_us,
                    TAG_GC,
                    0,
                    0,
                    deleted.len() as i64,
                    0,
                    "gc deleted obsolete manifest chunks",
                );
            }
        }
        Err(e) => {
            logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::IoError as i64, 0, &e);
        }
    }
}

fn flush_pending_ctrl(
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
) -> bool {
    let mut progressed = false;
    for (idx, q) in pending_ctrl.iter_mut().enumerate() {
        let Some(tx) = lane_ctrl_txs.get_mut(idx) else {
            continue;
        };
        let mut pushed_any = false;
        while let Some(ctrl) = q.pop_front() {
            match tx.push(ctrl) {
                Ok(()) => {
                    progressed = true;
                    pushed_any = true;
                }
                Err(rtrb::PushError::Full(c)) => {
                    q.push_front(c);
                    break;
                }
            }
        }
        if pushed_any {
            if let Some(waker) = lane_wakers.get(idx) {
                waker.wake();
            }
        }
    }
    progressed
}

fn push_lane_ctrl(
    lane_idx: usize,
    ctrl: LaneControl,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
) -> bool {
    let Some(tx) = lane_ctrl_txs.get_mut(lane_idx) else {
        return false;
    };
    let Some(q) = pending_ctrl.get_mut(lane_idx) else {
        let ok = tx.push(ctrl).is_ok();
        if ok {
            if let Some(waker) = lane_wakers.get(lane_idx) {
                waker.wake();
            }
        }
        return ok;
    };
    let mut pushed_any = false;
    while let Some(front) = q.pop_front() {
        if let Err(rtrb::PushError::Full(c)) = tx.push(front) {
            q.push_front(c);
            q.push_back(ctrl);
            if pushed_any {
                if let Some(waker) = lane_wakers.get(lane_idx) {
                    waker.wake();
                }
            }
            return true;
        }
        pushed_any = true;
    }
    let result = match tx.push(ctrl) {
        Ok(()) => {
            pushed_any = true;
            true
        }
        Err(rtrb::PushError::Full(c)) => {
            q.push_back(c);
            true
        }
    };
    if pushed_any {
        if let Some(waker) = lane_wakers.get(lane_idx) {
            waker.wake();
        }
    }
    result
}

fn flush_pending_offload_resps(
    resp_txs: &mut [Producer<BgOffloadResp>],
    pending_resps: &mut [VecDeque<BgOffloadResp>],
    lane_wakers: &[Arc<LaneWaker>],
) -> bool {
    let mut progressed = false;
    for (idx, q) in pending_resps.iter_mut().enumerate() {
        let Some(tx) = resp_txs.get_mut(idx) else {
            continue;
        };
        let mut pushed_any = false;
        while let Some(resp) = q.pop_front() {
            match tx.push(resp) {
                Ok(()) => {
                    progressed = true;
                    pushed_any = true;
                }
                Err(rtrb::PushError::Full(r)) => {
                    q.push_front(r);
                    break;
                }
            }
        }
        if pushed_any {
            if let Some(waker) = lane_wakers.get(idx) {
                waker.wake();
            }
        }
    }
    progressed
}

fn push_offload_resp(
    lane_idx: usize,
    resp: BgOffloadResp,
    resp_txs: &mut [Producer<BgOffloadResp>],
    pending_resps: &mut [VecDeque<BgOffloadResp>],
    lane_wakers: &[Arc<LaneWaker>],
) {
    let Some(tx) = resp_txs.get_mut(lane_idx) else {
        return;
    };
    let Some(q) = pending_resps.get_mut(lane_idx) else {
        if tx.push(resp).is_ok() {
            if let Some(waker) = lane_wakers.get(lane_idx) {
                waker.wake();
            }
        }
        return;
    };
    let mut pushed_any = false;
    while let Some(front) = q.pop_front() {
        if let Err(rtrb::PushError::Full(r)) = tx.push(front) {
            q.push_front(r);
            q.push_back(resp);
            if pushed_any {
                if let Some(waker) = lane_wakers.get(lane_idx) {
                    waker.wake();
                }
            }
            return;
        }
        pushed_any = true;
    }
    match tx.push(resp) {
        Ok(()) => pushed_any = true,
        Err(rtrb::PushError::Full(r)) => {
            q.push_back(r);
        }
    }
    if pushed_any {
        if let Some(waker) = lane_wakers.get(lane_idx) {
            waker.wake();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_bg_compact(
    node_id: u64,
    lanes: usize,
    shard_id: u64,
    cf_id: Option<u32>,
    force_rewrite_clamped: bool,
    lsm_cfg: &LsmConfig,
    shard_zero: &ShardZero,
    bg_next_sst_chunk_id: &mut u128,
    bg_next_manifest_chunk_id: &mut u128,
    shard_zero_dirty: &mut bool,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    pending_gc: &mut PendingManifestGc,
    pending_durable_gc: &mut Vec<u128>,
    store: &dyn ClusterMetaStore,
    raw_store: &dyn ClusterMetaStore,
    temp_pins: &TempPinTable,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    // A follower must not compact and delete chunks whose manifest it cannot durably commit to MZR2.
    if shard_zero.leader_lease_epoch().is_none() {
        return;
    }
    let Some(initial_rec) = shard_zero.get_shard(shard_id) else {
        return;
    };
    if initial_rec.state == "split"
        || initial_rec.owner_node_id != node_id
        || initial_rec.manifest_chunk_id == 0
    {
        return;
    }
    let Ok(Some(bytes)) = store.get_chunk(initial_rec.manifest_chunk_id) else {
        return;
    };
    let Ok(manifest) = LsmManifest::decode(&bytes) else {
        return;
    };
    let mut lsm = LsmEngine::open(lsm_cfg.clone(), manifest);
    let cfs = match cf_id {
        Some(cf) => vec![cf],
        None => lsm.manifest().cf_ids(),
    };
    let now = now_ms();

    for cf in cfs {
        let Some(rec) = shard_zero.get_shard(shard_id) else {
            return;
        };
        if rec.state == "split" || rec.owner_node_id != node_id || rec.manifest_chunk_id == 0 {
            return;
        }
        let job = if force_rewrite_clamped {
            lsm.pick_clamped_rewrite_cf(cf)
                .or_else(|| lsm.pick_compaction_cf(cf))
        } else {
            lsm.pick_compaction_cf(cf)
                .or_else(|| lsm.pick_clamped_rewrite_cf(cf))
        };
        let Some(job) = job else {
            continue;
        };
        let mut staged =
            match stage_compaction_job(&mut lsm, cf, &job, store, bg_next_sst_chunk_id) {
                Ok(s) => s,
                Err(e) => {
                    logger.warn(
                        ts_us,
                        TAG_COMPACT,
                        0,
                        shard_id,
                        ErrorCode::IoError as i64,
                        0,
                        &format!("bg stage compaction failed: {e}"),
                    );
                    continue;
                }
            };

        let new_manifest_bytes = staged.new_manifest.encode();
        let new_manifest_cid = *bg_next_manifest_chunk_id;
        *bg_next_manifest_chunk_id = bg_next_manifest_chunk_id.saturating_add(1);
        if let Err(e) = store.put_chunk(new_manifest_cid, new_manifest_bytes) {
            discard_staged_compaction(&staged, store);
            logger.warn(
                ts_us,
                TAG_COMPACT,
                0,
                shard_id,
                ErrorCode::IoError as i64,
                0,
                &format!("bg persist compacted manifest failed: {e}"),
            );
            return;
        }

        let new_size_bytes: u64 = staged
            .new_manifest
            .iter_all_ssts()
            .map(|m| m.size_bytes)
            .fold(0u64, u64::saturating_add);

        match shard_zero.update_shard_manifest_fenced(
            shard_id,
            node_id,
            rec.host_lease_epoch,
            rec.manifest_gen,
            new_manifest_cid,
            new_size_bytes,
        ) {
            Ok(true) => {
                lsm.commit_compaction_cf(cf, staged.new_manifest.clone(), &staged.obsolete_ssts);
                staged.live_chunks = lsm.manifest().all_live_chunk_ids_128();
                defer_compaction_release(&mut staged, shard_zero);
                pending_durable_gc.push(rec.manifest_chunk_id);
                for cid in &staged.report.deferred_chunks {
                    pending_durable_gc.push(*cid);
                }
                if shard_zero.leader_lease_epoch().is_some() {
                    if let Ok(proof) = shard_zero.save_snapshot_with_proof(raw_store) {
                        *shard_zero_dirty = false;
                        for cid in pending_durable_gc.drain(..) {
                            pending_gc.enqueue_after_snapshot(cid, now, &proof);
                        }
                    } else {
                        *shard_zero_dirty = true;
                    }
                } else {
                    *shard_zero_dirty = true;
                }
                let _ = temp_pins;
                let manifest_gen = shard_zero
                    .get_shard(shard_id)
                    .map(|r| r.manifest_gen)
                    .unwrap_or(rec.manifest_gen.saturating_add(1));
                let owner_lane = (shard_id as usize) % lanes.max(1);
                let _ = push_lane_ctrl(
                    owner_lane,
                    LaneControl::ReloadManifest {
                        shard_id,
                        manifest_chunk_id: new_manifest_cid,
                        manifest_gen,
                    },
                    lane_ctrl_txs,
                    pending_ctrl,
                    lane_wakers,
                );
                logger.info(
                    ts_us,
                    TAG_COMPACT,
                    0,
                    shard_id,
                    staged.report.files_compacted as i64,
                    0,
                    "bg compaction committed manifest",
                );
            }
            Ok(false) => {
                // Concurrent flush/split/failover won the race; discard only our new
                // staged SSTs and new manifest so live SSTs and shared_refs are untouched.
                discard_staged_compaction(&staged, store);
                let _ = store.delete_chunk(new_manifest_cid);
                break;
            }
            Err(e) => {
                discard_staged_compaction(&staged, store);
                let _ = store.delete_chunk(new_manifest_cid);
                logger.warn(
                    ts_us,
                    TAG_COMPACT,
                    0,
                    shard_id,
                    ErrorCode::IoError as i64,
                    0,
                    &format!("bg update_shard_manifest_fenced failed: {e}"),
                );
                break;
            }
        }
    }
}

fn prune_sent_auto_splits(
    node_id: u64,
    shard_zero: &ShardZero,
    sent_auto_splits: &mut BTreeMap<u64, (u64, Instant)>,
) {
    sent_auto_splits.retain(|&sid, _| {
        shard_zero
            .get_shard(sid)
            .is_some_and(|r| r.state != "split" && r.owner_node_id == node_id)
    });
}

#[allow(clippy::too_many_arguments)]
fn execute_bg_auto_split(
    node_id: u64,
    lanes: usize,
    shard_id: u64,
    shard_zero: &ShardZero,
    sent_auto_splits: &mut BTreeMap<u64, (u64, Instant)>,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    store: &dyn ClusterMetaStore,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    prune_sent_auto_splits(node_id, shard_zero, sent_auto_splits);
    let Some(rec) = shard_zero.get_shard(shard_id) else {
        sent_auto_splits.remove(&shard_id);
        return;
    };
    if rec.state == "split" || rec.owner_node_id != node_id || rec.manifest_chunk_id == 0 {
        sent_auto_splits.remove(&shard_id);
        return;
    }
    let now = Instant::now();
    if let Some(&(last_gen, retry_after)) = sent_auto_splits.get(&shard_id) {
        if last_gen == rec.manifest_gen && now < retry_after {
            return;
        }
    }
    let Ok(Some(bytes)) = store.get_chunk(rec.manifest_chunk_id) else {
        return;
    };
    let Ok(manifest) = LsmManifest::decode(&bytes) else {
        return;
    };
    let Some(split_key) = pick_split_key(&manifest) else {
        return;
    };
    if !rec.low_key.is_empty() && split_key.as_slice() <= rec.low_key.as_slice() {
        return;
    }
    if !rec.high_key.is_empty() && split_key.as_slice() >= rec.high_key.as_slice() {
        return;
    }
    let owner_lane = (shard_id as usize) % lanes.max(1);
    if push_lane_ctrl(
        owner_lane,
        LaneControl::AutoSplit {
            shard_id,
            split_key,
        },
        lane_ctrl_txs,
        pending_ctrl,
        lane_wakers,
    ) {
        sent_auto_splits.insert(shard_id, (rec.manifest_gen, now + AUTO_SPLIT_RETRY_BACKOFF));
        logger.info(
            ts_us,
            TAG_SPLIT,
            0,
            shard_id,
            rec.manifest_gen as i64,
            0,
            "bg dispatched auto-split control",
        );
    }
}

/// Deliver an outbox batch to `target_shard_id`: local shards receive
/// `LaneControl::ApplyOutboxLocal` on their owning lane ring (with retry queue
/// fallback), while remote shards receive `RpcRequest::OutboxApply` via the
/// bounded non-blocking `outbox_tx` sender thread (`send_framed_request`).
#[allow(clippy::too_many_arguments)]
fn deliver_outbox_batch(
    node_id: u64,
    lanes: usize,
    shard_zero: &ShardZero,
    source_shard_id: u64,
    target_shard_id: u64,
    entries: Vec<OutboxEntry>,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    outbox_tx: Option<&SyncSender<(SocketAddr, RpcRequest)>>,
) -> bool {
    if entries.is_empty() {
        return false;
    }
    let Some(target_rec) = shard_zero.get_shard(target_shard_id) else {
        return false;
    };
    if target_rec.state == "split" {
        return false;
    }
    if target_rec.owner_node_id == node_id {
        let target_lane = (target_shard_id as usize) % lanes.max(1);
        push_lane_ctrl(
            target_lane,
            LaneControl::ApplyOutboxLocal {
                target_shard_id,
                source_shard_id,
                entries,
            },
            lane_ctrl_txs,
            pending_ctrl,
            lane_wakers,
        )
    } else if let Some(tx) = outbox_tx {
        let Ok(addr) = target_rec.owner_addr.parse::<SocketAddr>() else {
            return false;
        };
        tx.try_send((
            addr,
            RpcRequest::OutboxApply {
                target_shard_id,
                source_shard_id,
                entries,
            },
        ))
        .is_ok()
    } else {
        false
    }
}

/// Scan any flushed raw outbox records prefixed `ob/<target_shard_be>/<seq_be>`
/// from `source_shard_id`'s persisted `LsmManifest` (CF 0), returning entries
/// matching `target_shard_id`.
fn scan_flushed_outbox_entries(
    source_shard_id: u64,
    target_shard_id: u64,
    lsm_cfg: &LsmConfig,
    shard_zero: &ShardZero,
    store: &dyn ClusterMetaStore,
) -> Vec<OutboxEntry> {
    let Some(rec) = shard_zero.get_shard(source_shard_id) else {
        return Vec::new();
    };
    if rec.manifest_chunk_id == 0 {
        return Vec::new();
    }
    let Ok(Some(bytes)) = store.get_chunk(rec.manifest_chunk_id) else {
        return Vec::new();
    };
    let Ok(manifest) = LsmManifest::decode(&bytes) else {
        return Vec::new();
    };
    let mut lsm = LsmEngine::open(lsm_cfg.clone(), manifest);
    let mut prefix = Vec::with_capacity(11);
    prefix.extend_from_slice(b"ob/");
    prefix.extend_from_slice(&target_shard_id.to_be_bytes());
    let mut entries = Vec::new();
    let mut chunk_cache: HashMap<u128, Vec<u8>> = HashMap::new();
    for _step in 0..256 {
        match lsm.scan_prefix(&prefix, None, 64) {
            LsmScan::Done(rows) => {
                for (k, v) in rows {
                    if k.len() >= 19 && v.len() >= 9 {
                        let seq = u64::from_be_bytes(k[11..19].try_into().unwrap());
                        let op_kind = if v[0] == 1 { "dec" } else { "inc" }.to_string();
                        let delta = i64::from_le_bytes(v[1..9].try_into().unwrap());
                        let target_hash = v[9..].to_vec();
                        entries.push(OutboxEntry {
                            outbox_seq: seq,
                            op_kind,
                            target_hash,
                            delta,
                        });
                    }
                }
                break;
            }
            LsmScan::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = match chunk_cache.entry(chunk_id) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => match store.get_chunk(chunk_id)
                    {
                        Ok(Some(b)) => e.insert(b),
                        _ => break,
                    },
                };
                let start = offset as usize;
                let end = start.saturating_add(len as usize);
                if end > bytes.len() || lsm.on_meta_loaded(sst_id, &bytes[start..end]).is_err() {
                    break;
                }
            }
            LsmScan::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = match chunk_cache.entry(chunk_id) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => match store.get_chunk(chunk_id)
                    {
                        Ok(Some(b)) => e.insert(b),
                        _ => break,
                    },
                };
                let start = offset as usize;
                let end = start.saturating_add(len as usize);
                if end > bytes.len()
                    || lsm
                        .on_block_loaded(sst_id, offset, &bytes[start..end])
                        .is_err()
                {
                    break;
                }
            }
        }
    }
    entries
}

fn send_framed_request(
    addr: SocketAddr,
    req: RpcRequest,
    timeout: Duration,
) -> Result<RpcResponse, String> {
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let env = RequestEnvelope::new(req);
    let payload = encode_request_envelope(&env).map_err(|e| e.to_string())?;
    let len = u32::try_from(payload.len()).map_err(|_| "request too large".to_string())?;
    stream
        .write_all(&len.to_le_bytes())
        .and_then(|()| stream.write_all(&payload))
        .and_then(|()| stream.flush())
        .map_err(|e| format!("write {addr}: {e}"))?;
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .map_err(|e| format!("read len {addr}: {e}"))?;
    let resp_len = u32::from_le_bytes(len_buf) as usize;
    if resp_len == 0 || resp_len > MAX_FRAME_BYTES {
        return Err(format!("invalid response frame length {resp_len} from {addr}"));
    }
    let mut resp_buf = vec![0u8; resp_len];
    stream
        .read_exact(&mut resp_buf)
        .map_err(|e| format!("read body {addr}: {e}"))?;
    decode_response(&resp_buf).map_err(|e| e.to_string())
}

#[allow(clippy::too_many_arguments)]
fn process_bg_job(
    node_id: u64,
    lanes: usize,
    pins_chunk_id: u128,
    lsm_cfg: &LsmConfig,
    shard_zero: &ShardZero,
    bg_next_sst_chunk_id: &mut u128,
    bg_next_manifest_chunk_id: &mut u128,
    sent_auto_splits: &mut BTreeMap<u64, (u64, Instant)>,
    shard_zero_dirty: &mut bool,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    outbox_tx: Option<&SyncSender<(SocketAddr, RpcRequest)>>,
    job: BgJob,
    pending_gc: &mut PendingManifestGc,
    pending_durable_gc: &mut Vec<u128>,
    store: &dyn ClusterMetaStore,
    raw_store: &dyn ClusterMetaStore,
    temp_pins: &mut TempPinTable,
    pins_dirty: &mut bool,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    match job {
        BgJob::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
        } => {
            execute_bg_compact(
                node_id,
                lanes,
                shard_id,
                cf_id,
                force_rewrite_clamped,
                lsm_cfg,
                shard_zero,
                bg_next_sst_chunk_id,
                bg_next_manifest_chunk_id,
                shard_zero_dirty,
                lane_ctrl_txs,
                pending_ctrl,
                lane_wakers,
                pending_gc,
                pending_durable_gc,
                store,
                raw_store,
                temp_pins,
                logger,
                ts_us,
            );
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::AutoSplit {
            shard_id,
            size_bytes: _,
        } => {
            execute_bg_auto_split(
                node_id,
                lanes,
                shard_id,
                shard_zero,
                sent_auto_splits,
                lane_ctrl_txs,
                pending_ctrl,
                lane_wakers,
                store,
                logger,
                ts_us,
            );
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::DrainOutbox {
            source_shard_id,
            target_shard_id,
        } => {
            let entries = scan_flushed_outbox_entries(
                source_shard_id,
                target_shard_id,
                lsm_cfg,
                shard_zero,
                store,
            );
            let delivered = if !entries.is_empty() {
                deliver_outbox_batch(
                    node_id,
                    lanes,
                    shard_zero,
                    source_shard_id,
                    target_shard_id,
                    entries,
                    lane_ctrl_txs,
                    pending_ctrl,
                    lane_wakers,
                    outbox_tx,
                )
            } else {
                false
            };
            logger.debug(
                ts_us,
                TAG_OUTBOX,
                source_shard_id,
                target_shard_id,
                delivered as i64,
                0,
                "bg outbox drain processed",
            );
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::ShardFlushed {
            shard_id,
            manifest_chunk_id: _,
            size_bytes,
        } => {
            logger.debug(
                ts_us,
                TAG_SEAL,
                0,
                shard_id,
                size_bytes as i64,
                0,
                "bg shard flush recorded",
            );
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::GcManifests {
            obsolete_chunk_id,
            obsolete_at_ms: _,
        } => {
            if let Some(cid) = obsolete_chunk_id {
                pending_durable_gc.push(cid);
            }
            *shard_zero_dirty = true;
        }
        BgJob::TempPin {
            target_hash,
            ttl_ms: _,
            expires_at_ms,
            reply,
        } => {
            let res = process_temp_pin(
                pins_chunk_id,
                target_hash,
                expires_at_ms,
                raw_store,
                temp_pins,
                pins_dirty,
                logger,
                ts_us,
            );
            if let Some(tx) = reply {
                let _ = tx.try_send(res);
            }
        }
    }
}

fn target_lane_for_request(req: &RpcRequest, lane_count: usize) -> usize {
    if lane_count <= 1 {
        return 0;
    }
    let shard_id = match req {
        RpcRequest::Exec { shard_id, .. }
        | RpcRequest::ExecBatch { shard_id, .. }
        | RpcRequest::Query { shard_id, .. }
        | RpcRequest::TxBegin { shard_id, .. }
        | RpcRequest::TxStep { shard_id, .. }
        | RpcRequest::TxCommit { shard_id, .. }
        | RpcRequest::TxRollback { shard_id, .. }
        | RpcRequest::Split { shard_id, .. }
        | RpcRequest::Compact { shard_id, .. }
        | RpcRequest::ScanRange { shard_id, .. }
        | RpcRequest::SkipScanPrefixes { shard_id, .. }
        | RpcRequest::QueryOutbox { shard_id, .. } => *shard_id,
        RpcRequest::OutboxApply {
            target_shard_id, ..
        } => *target_shard_id,
        RpcRequest::Ddl { .. } => 1,
        RpcRequest::TempPin { .. }
        | RpcRequest::SyncRoutes { .. }
        | RpcRequest::Health
        | RpcRequest::Drain { .. } => 0,
    };
    (shard_id as usize) % lane_count
}

fn is_write_request(req: &RpcRequest) -> bool {
    matches!(
        req,
        RpcRequest::Exec { .. }
            | RpcRequest::ExecBatch { .. }
            | RpcRequest::TxBegin { .. }
            | RpcRequest::TxStep { .. }
            | RpcRequest::TxCommit { .. }
            | RpcRequest::Ddl { .. }
            | RpcRequest::Split { .. }
            | RpcRequest::OutboxApply { .. }
            | RpcRequest::TempPin { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconcile_dead_leases_aborts_on_corrupt_log_manifest() {
        let store = InMemoryClusterStore::new();
        let sz = ShardZero::new().with_node_id(1);
        let dead_node_id = 10u64;
        let my_node_id = 20u64;
        let lm_cid = 0xDEAD_1001_u128;

        store
            .put_chunk(lm_cid, b"not-a-valid-log-manifest".to_vec())
            .unwrap();
        sz.ensure_shard(1, 1, dead_node_id, "127.0.0.1:9010", 1);
        sz.log_manifest_store().put(1, lm_cid, 1);
        sz.save_snapshot(&store).unwrap();

        let my_epoch = store
            .acquire_or_renew_lease(my_node_id, "127.0.0.1:9020", 30_000, now_ms())
            .unwrap();
        let lease_status = LeaseStatus::new(my_epoch, u64::MAX / 2, true);
        let local_sz = ShardZero::load_or_new(&store).unwrap().with_node_id(my_node_id);

        let err = reconcile_dead_leases_with(
            my_node_id,
            "127.0.0.1:9020",
            2,
            30_000,
            &store,
            &local_sz,
            &lease_status,
        )
        .unwrap_err();
        assert!(
            err.contains("failed to decode log manifest"),
            "unexpected err: {err}"
        );
        // Shard must NOT have been claimed after corrupt log manifest error.
        assert_eq!(local_sz.get_shard(1).unwrap().owner_node_id, dead_node_id);
    }

    #[test]
    fn retry_queues_preserve_order_when_rings_full() {
        let (ctrl_tx, mut ctrl_rx) = RingBuffer::<LaneControl>::new(1);
        let mut txs = vec![ctrl_tx];
        let mut pending = vec![VecDeque::new()];

        assert!(push_lane_ctrl(
            0,
            LaneControl::ReloadManifest {
                shard_id: 1,
                manifest_chunk_id: 10,
                manifest_gen: 1,
            },
            &mut txs,
            &mut pending,
            &[],
        ));
        assert!(push_lane_ctrl(
            0,
            LaneControl::ReloadManifest {
                shard_id: 1,
                manifest_chunk_id: 11,
                manifest_gen: 2,
            },
            &mut txs,
            &mut pending,
            &[],
        ));
        assert_eq!(pending[0].len(), 1);

        match ctrl_rx.pop().unwrap() {
            LaneControl::ReloadManifest { manifest_gen, .. } => assert_eq!(manifest_gen, 1),
            other => panic!("unexpected ctrl: {other:?}"),
        }
        assert!(flush_pending_ctrl(&mut txs, &mut pending, &[]));
        assert!(pending[0].is_empty());
        match ctrl_rx.pop().unwrap() {
            LaneControl::ReloadManifest { manifest_gen, .. } => assert_eq!(manifest_gen, 2),
            other => panic!("unexpected ctrl: {other:?}"),
        }

        let (resp_tx, mut resp_rx) = RingBuffer::<BgOffloadResp>::new(1);
        let mut rtxs = vec![resp_tx];
        let mut rpending = vec![VecDeque::new()];
        push_offload_resp(
            0,
            BgOffloadResp {
                token: 1,
                result: Ok(100),
            },
            &mut rtxs,
            &mut rpending,
            &[],
        );
        push_offload_resp(
            0,
            BgOffloadResp {
                token: 2,
                result: Ok(200),
            },
            &mut rtxs,
            &mut rpending,
            &[],
        );
        assert_eq!(rpending[0].len(), 1);
        assert_eq!(resp_rx.pop().unwrap().token, 1);
        assert!(flush_pending_offload_resps(&mut rtxs, &mut rpending, &[]));
        assert_eq!(resp_rx.pop().unwrap().token, 2);
    }

    #[test]
    fn prune_sent_auto_splits_removes_split_absent_and_unowned() {
        let sz = ShardZero::new().with_node_id(1);
        sz.ensure_shard(1, 1, 1, "127.0.0.1:1", 1);
        sz.ensure_shard(2, 1, 1, "127.0.0.1:1", 1);
        sz.ensure_shard(3, 1, 2, "127.0.0.1:2", 1); // unowned
        let left = ShardRecord {
            shard_id: 20,
            group_id: 1,
            owner_node_id: 1,
            owner_addr: "127.0.0.1:1".to_string(),
            owner_lane: 0,
            route_epoch: 0,
            host_lease_epoch: 1,
            low_key: Vec::new(),
            high_key: b"m".to_vec(),
            manifest_chunk_id: 0,
            manifest_gen: 0,
            log_manifest_chunk_id: 0,
            state: "active".to_string(),
            size_bytes: 0,
        };
        let mut right = left.clone();
        right.shard_id = 21;
        right.low_key = b"m".to_vec();
        right.high_key = Vec::new();
        sz.apply_split(2, b"m", left, right, &[]).unwrap();

        let now = Instant::now();
        let mut sent = BTreeMap::new();
        sent.insert(1, (1, now));
        sent.insert(2, (1, now)); // split
        sent.insert(3, (1, now)); // unowned
        sent.insert(99, (1, now)); // absent

        prune_sent_auto_splits(1, &sz, &mut sent);
        assert!(sent.contains_key(&1));
        assert!(!sent.contains_key(&2));
        assert!(!sent.contains_key(&3));
        assert!(!sent.contains_key(&99));
    }

    #[test]
    fn drain_outbox_scans_and_delivers_local_and_remote() {
        let store = InMemoryClusterStore::new();
        let sz = ShardZero::new().with_node_id(1);
        sz.ensure_shard(1, 1, 1, "127.0.0.1:1", 1);
        sz.ensure_shard(2, 1, 1, "127.0.0.1:1", 1);
        sz.ensure_shard(3, 1, 2, "127.0.0.1:9999", 1);

        let lsm_cfg = LsmConfig::default();
        let mut lsm = LsmEngine::new(lsm_cfg.clone());
        let mut k = Vec::with_capacity(19);
        k.extend_from_slice(b"ob/");
        k.extend_from_slice(&2u64.to_be_bytes());
        k.extend_from_slice(&7u64.to_be_bytes());
        let mut v = Vec::new();
        v.push(0u8); // inc
        v.extend_from_slice(&5i64.to_le_bytes());
        v.extend_from_slice(b"hash-xyz");
        lsm.put_cf(0, k, v, 1);
        lsm.freeze_memtable_cf(0);
        let sst_cid: u128 = 0x8800_0000_0000_0001;
        let (meta, bytes) = lsm
            .build_l0_sst_cf(0, sst_cid as u64, (sst_cid >> 64) as u64)
            .expect("build sst");
        store.put_chunk(meta.chunk_id_128(), bytes).unwrap();
        lsm.commit_flush_cf(0, meta, 1);
        let m_cid: u128 = 0x8800_0000_0000_0010;
        store.put_chunk(m_cid, lsm.manifest().encode()).unwrap();
        sz.update_shard_manifest_fenced(1, 1, 1, 0, m_cid, 128)
            .unwrap();

        let entries = scan_flushed_outbox_entries(1, 2, &lsm_cfg, &sz, &store);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].outbox_seq, 7);
        assert_eq!(entries[0].op_kind, "inc");
        assert_eq!(entries[0].delta, 5);
        assert_eq!(entries[0].target_hash, b"hash-xyz");

        // Local delivery lands in owning lane's LaneControl ring.
        let (tx0, mut rx0) = RingBuffer::<LaneControl>::new(4);
        let (tx1, _rx1) = RingBuffer::<LaneControl>::new(4);
        let mut txs = vec![tx0, tx1];
        let mut pending = vec![VecDeque::new(), VecDeque::new()];
        assert!(deliver_outbox_batch(
            1,
            2,
            &sz,
            1,
            2,
            entries.clone(),
            &mut txs,
            &mut pending,
            &[],
            None
        ));
        match rx0.pop().unwrap() {
            LaneControl::ApplyOutboxLocal {
                target_shard_id,
                source_shard_id,
                entries: got,
            } => {
                assert_eq!(target_shard_id, 2);
                assert_eq!(source_shard_id, 1);
                assert_eq!(got.len(), 1);
                assert_eq!(got[0].outbox_seq, 7);
            }
            other => panic!("unexpected ctrl: {other:?}"),
        }

        // Remote delivery enqueues an OutboxApply RPC onto outbox_tx.
        let (otx, orx) = mpsc::sync_channel::<(SocketAddr, RpcRequest)>(4);
        assert!(deliver_outbox_batch(
            1,
            2,
            &sz,
            1,
            3,
            entries,
            &mut txs,
            &mut pending,
            &[],
            Some(&otx)
        ));
        let (dst, req) = orx.try_recv().expect("remote outbox queued");
        assert_eq!(dst, "127.0.0.1:9999".parse::<SocketAddr>().unwrap());
        assert!(matches!(
            req,
            RpcRequest::OutboxApply {
                target_shard_id: 3,
                source_shard_id: 1,
                ..
            }
        ));
    }

    #[test]
    fn gc_manifests_stages_into_pending_durable_gc_and_marks_shard_zero_dirty() {
        let store = InMemoryClusterStore::new();
        let sz = ShardZero::new().with_node_id(1);
        let lsm_cfg = LsmConfig::default();
        let mut bg_next_sst_chunk_id = 1u128;
        let mut bg_next_manifest_chunk_id = 1u128;
        let mut sent_auto_splits = BTreeMap::new();
        let mut shard_zero_dirty = false;
        let mut lane_ctrl_txs = Vec::new();
        let mut pending_ctrl = Vec::new();
        let mut pending_gc = PendingManifestGc::new(0);
        let mut pending_durable_gc = Vec::new();
        let mut temp_pins = TempPinTable::new();
        let mut pins_dirty = false;
        let (_logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: 1,
            level: LogLevel::Info,
            format: LogFormat::Kv,
            output: LogOutput::None,
            ..LoggerConfig::default()
        })
        .expect("start logger");
        let mut logger = lane_loggers.remove(0);
        let obsolete_cid = 0xDEAD_BEEF_0001_u128;

        store
            .put_chunk(obsolete_cid, b"old-manifest".to_vec())
            .unwrap();

        process_bg_job(
            1,
            1,
            0,
            &lsm_cfg,
            &sz,
            &mut bg_next_sst_chunk_id,
            &mut bg_next_manifest_chunk_id,
            &mut sent_auto_splits,
            &mut shard_zero_dirty,
            &mut lane_ctrl_txs,
            &mut pending_ctrl,
            &[],
            None,
            BgJob::GcManifests {
                obsolete_chunk_id: Some(obsolete_cid),
                obsolete_at_ms: 1234,
            },
            &mut pending_gc,
            &mut pending_durable_gc,
            &store,
            &store,
            &mut temp_pins,
            &mut pins_dirty,
            &mut logger,
            0,
        );

        assert!(shard_zero_dirty);
        assert_eq!(pending_durable_gc, vec![obsolete_cid]);
        assert!(pending_gc.is_empty());
        assert!(store.get_chunk(obsolete_cid).unwrap().is_some());
    }
}
