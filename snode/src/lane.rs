//! Lane reactor thread, RPC server wiring, and shared-nothing poll loop.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};

use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::reactor::trace;
use shinkansen::reactor::trace::{Ev, TraceRing};

use crate::pool_pg_ops::{PoolListPg, PoolRetag};
use crate::pool_table::{
    PoolAppend, PoolChunkTable, PoolDelete, PoolGet, PoolGetRange, PoolGetRangeVersioned,
    PoolGetVersioned, PoolList, PoolPut, PoolPutVersioned, PoolSeal,
};
use crate::{
    cluster_caps, get_outcome, rid_of, FsBackend, PendingReply, Submit, TicketOutcome,
    CODE_BAD_REQUEST, CODE_FS_ERR, CODE_LIST_ERR, OP_GET_ADMIT, OP_LIST, OP_PUT_ADMIT, OP_PUT_DONE,
    OP_PUT_ERR, SNODE_CTR_BYTES_IN, SNODE_CTR_BYTES_OUT, SNODE_CTR_ERRORS, SNODE_CTR_GETS,
    SNODE_CTR_OPS, SNODE_CTR_PUTS, SNODE_CTR_STALLS, SNODE_GAUGE_IN_FLIGHT,
    SNODE_GAUGE_STORAGE_PRESSURE_PCT,
};

const ATTACH_PENDING: u8 = 0;
const ATTACH_OK: u8 = 1;
const ATTACH_ERR: u8 = 2;

const RDMA_POLL_UD: u64 = 0x5244_4D41_0000_0001;
const RDMA_POLL_CANCEL_UD: u64 = 0x5244_4D41_0000_0002;

pub(crate) struct DeferredPut<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) trace: Option<Arc<TraceRing>>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) seg_scratch: Vec<bytes::Bytes>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for DeferredPut<B> {
    fn name(&self) -> &'static str {
        "put_chunk"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn wants_segments(&self) -> bool {
        true
    }

    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        let (id, payload_len, res) = if let Some(segs) = req.segments {
            if segs.is_empty() || segs[0].len() < 16 {
                return Reply::err(CODE_BAD_REQUEST, "payload shorter than 16 bytes").into();
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&segs[0][..16]);
            let payload_len = segs.iter().map(|s| s.len()).sum::<usize>() - 16;
            self.seg_scratch.clear();
            self.seg_scratch.push(segs[0].slice(16..));
            self.seg_scratch.extend_from_slice(&segs[1..]);
            let r = self.fs.submit_put_segments(id, &self.seg_scratch);
            self.seg_scratch.clear();
            (id, payload_len, r)
        } else {
            let body = req.payload;
            if body.len() < 16 {
                return Reply::err(CODE_BAD_REQUEST, "payload shorter than 16 bytes").into();
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&body[..16]);
            (id, body.len() - 16, self.fs.submit_put(id, &body[16..]))
        };
        match res {
            Ok(Submit::Ticket(ticket)) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                }
                let (pk, rid) = (req.peer_key, req.request_id);
                let trace = self.trace.clone();
                self.fs.register_completion(
                    ticket,
                    pk,
                    rid,
                    PendingReply::Put {
                        id,
                        payload_len,
                        trace,
                    },
                );
                HandlerOutcome::Pending
            }
            Ok(Submit::Refused(code)) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, code as u64);
                }
                Reply::err_owned(code, "put refused: overloaded".to_string()).into()
            }
            Ok(Submit::Done(Ok(()))) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_DONE, payload_len as u64);
                }
                Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
            }
            Ok(Submit::Done(Err(e))) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, CODE_FS_ERR as u64);
                }
                Reply::err_owned(CODE_FS_ERR, format!("put failed: {e}")).into()
            }
            Err(e) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, CODE_FS_ERR as u64);
                }
                Reply::err_owned(CODE_FS_ERR, format!("put failed: {e}")).into()
            }
        }
    }
}

pub(crate) struct ListChunks<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) trace: Option<Arc<TraceRing>>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for ListChunks<B> {
    fn name(&self) -> &'static str {
        "list_chunks"
    }
    fn tag(&self) -> u8 {
        0x12
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
        const LIST_PAGE_IDS: usize = 1024;
        let (cursor, limit) = if req.payload.is_empty() {
            (0u128, LIST_PAGE_IDS)
        } else if req.payload.len() == 20 {
            let cursor = u128::from_le_bytes(req.payload[..16].try_into().unwrap());
            let limit = u32::from_le_bytes(req.payload[16..20].try_into().unwrap()) as usize;
            (cursor, limit.min(LIST_PAGE_IDS))
        } else {
            return HandlerOutcome::Reply(Reply::err(
                CODE_BAD_REQUEST,
                "list_chunks expects empty payload or [cursor:16][limit:4]",
            ));
        };
        match self.fs.list_page(cursor, limit) {
            Ok(ids) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, req.request_id, OP_LIST, ids.len() as u64);
                }
                let mut out = Vec::with_capacity(4 + ids.len() * 16);
                out.extend_from_slice(&(ids.len() as u32).to_le_bytes());
                for id in &ids {
                    out.extend_from_slice(id);
                }
                HandlerOutcome::Reply(Reply::ok(out))
            }
            Err(e) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, req.request_id, OP_LIST, CODE_LIST_ERR as u64);
                }
                HandlerOutcome::Reply(Reply::err_owned(
                    CODE_LIST_ERR,
                    format!("list failed: {e}"),
                ))
            }
        }
    }
}

pub(crate) struct DeferredGet<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) trace: Option<Arc<TraceRing>>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for DeferredGet<B> {
    fn name(&self) -> &'static str {
        "get_chunk"
    }
    fn tag(&self) -> u8 {
        0x11
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        let (id, range) = if req.payload.len() == 16 {
            let mut id = [0u8; 16];
            id.copy_from_slice(req.payload);
            (id, None)
        } else if req.payload.len() == 28 {
            let mut id = [0u8; 16];
            id.copy_from_slice(&req.payload[0..16]);
            let offset = u64::from_le_bytes(req.payload[16..24].try_into().unwrap());
            let len = u32::from_le_bytes(req.payload[24..28].try_into().unwrap()) as usize;
            (id, Some((offset, len)))
        } else {
            return Reply::err(CODE_BAD_REQUEST, "payload must be 16 or 28 bytes").into();
        };
        if let Some(t) = &self.trace {
            trace!(t, Ev::Op, rid_of(&id), OP_GET_ADMIT, 0);
        }
        let trace = self.trace.clone();
        let res = match range {
            Some((offset, len)) => self.fs.submit_get_range(id, offset, len),
            None => self.fs.submit_get(id),
        };
        match res {
            Ok(Submit::Ticket(ticket)) => {
                let (pk, rid) = (req.peer_key, req.request_id);
                self.fs
                    .register_completion(ticket, pk, rid, PendingReply::Get { id, trace });
                shinkansen::rpc::dispatch::HandlerOutcome::Pending
            }
            Ok(Submit::Done(r)) => get_outcome(&self.trace, &id, TicketOutcome::Get(r)),
            Ok(Submit::Refused(code)) => shinkansen::rpc::dispatch::HandlerOutcome::Reply(
                Reply::err_owned(code, "get refused: overloaded".to_string()),
            ),
            Err(e) => get_outcome(&self.trace, &id, TicketOutcome::Get(Err(e))),
        }
    }
}

#[cfg(test)]
pub(crate) struct InstallEpoch {
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
}

#[cfg(test)]
impl shinkansen::rpc::dispatch::RpcHandler for InstallEpoch {
    fn name(&self) -> &'static str {
        "install_epoch"
    }
    fn tag(&self) -> u8 {
        0x13
    }

    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        let bytes: [u8; 8] = match req.payload.try_into() {
            Ok(b) => b,
            Err(_) => {
                return Reply::err(CODE_BAD_REQUEST, "install_epoch expects 8-byte u64 LE").into()
            }
        };
        let new_epoch = u64::from_le_bytes(bytes);
        match self.fence.install(new_epoch) {
            Ok(installed) => Reply::ok(installed.to_le_bytes().to_vec()).into(),
            Err(err) => Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into(),
        }
    }
}

pub fn build_server<B: FsBackend + ?Sized, T: Bearer>(
    bearer: T,
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
) -> Session<T> {
    build_server_with_limits(
        bearer,
        fs,
        trace,
        shinkansen::config::Limits::default(),
        0,
    )
}

pub fn build_server_with_limits<B: FsBackend + ?Sized, T: Bearer>(
    bearer: T,
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
    initial_map_epoch: u64,
) -> Session<T> {
    build_server_with_fence(bearer, fs, trace, limits, initial_map_epoch, 1).0
}

fn build_server_with_fence<B: FsBackend + ?Sized, T: Bearer>(
    bearer: T,
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
    initial_map_epoch: u64,
    lane_count: usize,
) -> (
    Session<T>,
    Arc<cluster_caps::LaneEpochFence>,
    Arc<PoolChunkTable>,
) {
    let frames = (limits.max_outstanding_smalls * 4).max(64);
    let mut limits = limits;
    if fs.pipelined() {
        limits.peer_max_pending = limits.peer_max_pending.max(limits.max_outstanding_smalls);
    }
    let mut server = Session::server(bearer, shinkansen::transport::Budget::new(frames, 65536));
    server.set_limits(limits);
    if let Some(t) = &trace {
        server.set_trace(t.clone());
    }

    let fence = Arc::new(cluster_caps::LaneEpochFence::new(initial_map_epoch));
    server.add_handler(Box::new(DeferredPut {
        fs: fs.clone(),
        trace: trace.clone(),
        fence: Arc::clone(&fence),
        seg_scratch: Vec::new(),
    }));
    server.add_handler(Box::new(DeferredGet {
        fs: fs.clone(),
        trace: trace.clone(),
    }));

    server.add_handler(Box::new(ListChunks {
        fs: fs.clone(),
        trace,
    }));
    #[cfg(test)]
    server.add_handler(Box::new(InstallEpoch {
        fence: Arc::clone(&fence),
    }));

    let pool_table = Arc::new(PoolChunkTable::new());
    server.add_handler(Box::new(PoolPut {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
        seg_scratch: Vec::new(),
    }));
    server.add_handler(Box::new(PoolGet {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolList {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolDelete {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
    }));
    server.add_handler(Box::new(PoolAppend {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
        scratch: Vec::new(),
    }));
    server.add_handler(Box::new(PoolSeal {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
    }));
    server.add_handler(Box::new(PoolGetRange {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolPutVersioned {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
        seg_scratch: Vec::new(),
    }));
    server.add_handler(Box::new(PoolGetVersioned {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolGetRangeVersioned {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolListPg {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolRetag {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
    }));
    server.add_handler(Box::new(crate::pool_pg_ops::PoolStat {
        fs,
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
    }));

    (server, fence, pool_table)
}

pub fn fnv1a(id: &[u8; 16]) -> u64 {
    let mut hash: u64 = 1469598103934665603;
    for &b in id {
        hash ^= b as u64;
        hash = hash.wrapping_mul(1099511628211);
    }
    hash
}

pub fn lane_for(id: &[u8; 16], lanes: u32) -> u32 {
    (fnv1a(id) as u32) % lanes
}

pub struct Lane {
    pub id: u32,
    pub port: u16,
    pub handle: std::thread::JoinHandle<()>,
    pub stop: Arc<AtomicBool>,
    pub outcome: Arc<OnceLock<Result<(), String>>>,
    pub census: Arc<OnceLock<String>>,
    attach_state: Arc<AtomicU8>,
    attach_err: Arc<OnceLock<String>>,
    pub stalls: Arc<AtomicU64>,
    pub busy_ns: Arc<AtomicU64>,
    pub idle_ns: Arc<AtomicU64>,
    pub rounds_with_work: Arc<AtomicU64>,
    pub rounds_idle: Arc<AtomicU64>,
    pub rx_errors: Arc<AtomicU64>,
    pub tx_failed: Arc<AtomicU64>,
}

impl Lane {
    /// Signal the lane thread to stop its reactor loop.
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// Block the supervisor thread until this lane finishes `attach_lane` and
    /// enters its serving loop, or fails to attach.
    pub fn wait_until_attached(&self) -> io::Result<()> {
        loop {
            match self.attach_state.load(Ordering::Acquire) {
                ATTACH_PENDING => {
                    if self.handle.is_finished() {
                        let msg = self
                            .attach_err
                            .get()
                            .cloned()
                            .unwrap_or_else(|| "lane thread exited before attaching".to_string());
                        return Err(io::Error::other(msg));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                ATTACH_OK => return Ok(()),
                ATTACH_ERR => {
                    let msg = self
                        .attach_err
                        .get()
                        .cloned()
                        .unwrap_or_else(|| "lane attach_lane failed".to_string());
                    return Err(io::Error::other(msg));
                }
                _ => return Err(io::Error::other("invalid lane attach state")),
            }
        }
    }

    /// Return `true` if the lane thread has exited.
    pub fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }

    /// Return the lane's recorded outcome once set.
    pub fn outcome(&self) -> Option<Result<(), String>> {
        self.outcome.get().cloned()
    }

    /// Return the lane ring's `io_uring`-enter census JSON once recorded.
    pub fn census(&self) -> String {
        self.census.get().cloned().unwrap_or_default()
    }
}

pub fn spawn_lanes_with<B: FsBackend + ?Sized, T: Bearer + Send + 'static>(
    lanes: u32,
    make_bearer: impl Fn(usize) -> io::Result<(T, SocketAddr)>,
    make_fs: impl Fn(usize) -> io::Result<Arc<B>>,
    trace: Option<Arc<TraceRing>>,
) -> io::Result<Vec<Lane>> {
    spawn_lanes_impl(
        lanes,
        make_bearer,
        make_fs,
        trace,
        shinkansen::config::Limits::default(),
    )
}

pub fn spawn_lanes_with_limits<B: FsBackend + ?Sized, T: Bearer + Send + 'static>(
    lanes: u32,
    make_bearer: impl Fn(usize) -> io::Result<(T, SocketAddr)>,
    make_fs: impl Fn(usize) -> io::Result<Arc<B>>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
) -> io::Result<Vec<Lane>> {
    spawn_lanes_impl(lanes, make_bearer, make_fs, trace, limits)
}

/// Configuration for spawning one server lane thread via [`spawn_lane`].
pub struct LaneConfig {
    pub local: SocketAddr,
    pub lane: usize,
    pub lane_count: usize,
    pub trace: Option<Arc<TraceRing>>,
    pub limits: shinkansen::config::Limits,
    pub profile: bool,
    pub stop: Arc<AtomicBool>,
    pub initial_map_epoch: u64,
    pub shared_epoch: Option<Arc<AtomicU64>>,
    pub metrics: Option<morze_metrics::LaneMetricsWriter>,
    pub logger: Option<morze_logging::LaneLogger>,
    pub auth_token: Option<Vec<u8>>,
    pub rdma_lane: Option<Arc<crate::rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>>,
}

/// Spawn one server lane thread driving a single [`LaneTask`].
pub fn spawn_lane<T: Bearer + Send + 'static, B: FsBackend + ?Sized>(
    bearer: T,
    fs: Arc<B>,
    cfg: LaneConfig,
) -> io::Result<Lane> {
    let LaneConfig {
        local,
        lane,
        lane_count,
        trace,
        limits,
        profile,
        stop,
        initial_map_epoch,
        shared_epoch,
        metrics,
        mut logger,
        auth_token,
        rdma_lane,
    } = cfg;
    let port = local.port();
    let fs_flush = Arc::clone(&fs);
    let lane_ring = bearer.shared_ring();
    let stalls = Arc::new(AtomicU64::new(0));
    let stalls_in = Arc::clone(&stalls);
    let busy_ns = Arc::new(AtomicU64::new(0));
    let idle_ns = Arc::new(AtomicU64::new(0));
    let rounds_with_work = Arc::new(AtomicU64::new(0));
    let rounds_idle = Arc::new(AtomicU64::new(0));
    let rx_errors = Arc::new(AtomicU64::new(0));
    let tx_failed = Arc::new(AtomicU64::new(0));
    let busy_ns_in = Arc::clone(&busy_ns);
    let idle_ns_in = Arc::clone(&idle_ns);
    let rounds_work_in = Arc::clone(&rounds_with_work);
    let rounds_idle_in = Arc::clone(&rounds_idle);
    let rx_errors_in = Arc::clone(&rx_errors);
    let tx_failed_in = Arc::clone(&tx_failed);

    let (mut server, fence, pool_table) = build_server_with_fence(
        bearer,
        fs,
        trace.clone(),
        limits,
        initial_map_epoch,
        lane_count,
    );
    if let Some(ref rdma) = rdma_lane {
        crate::rdma_lane::register_rdma_handlers(
            &mut server,
            Arc::clone(rdma),
            Arc::clone(&fs_flush),
            pool_table,
            Arc::clone(&fence),
            lane_count,
        );
    }
    if lane_count > 1 {
        server.set_lane_steering(lane, lane_count);
    }
    server.set_auth_token(auth_token);
    server.set_stage_timing(profile);
    server.set_clock_us(shinkansen::reactor::now_us);

    let stop_in = Arc::clone(&stop);
    let outcome = Arc::new(OnceLock::new());
    let outcome_in = Arc::clone(&outcome);
    let census = Arc::new(OnceLock::new());
    let census_in = Arc::clone(&census);
    let attach_state = Arc::new(AtomicU8::new(ATTACH_PENDING));
    let attach_state_in = Arc::clone(&attach_state);
    let attach_err = Arc::new(OnceLock::new());
    let attach_err_in = Arc::clone(&attach_err);

    let handle = std::thread::Builder::new()
        .name(format!("snode-lane-{lane}"))
        .spawn(move || {
        #[cfg(target_os = "linux")]
        if lane_count > 1 {
            unsafe {
                let mut set: libc::cpu_set_t = std::mem::zeroed();
                if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) == 0
                {
                    let mut allowed = Vec::new();
                    for cpu in 0..libc::CPU_SETSIZE as usize {
                        if libc::CPU_ISSET(cpu, &set) {
                            allowed.push(cpu);
                        }
                    }
                    if !allowed.is_empty() {
                        let target = allowed[lane % allowed.len()];
                        libc::CPU_ZERO(&mut set);
                        libc::CPU_SET(target, &mut set);
                        let _ = libc::sched_setaffinity(
                            0,
                            std::mem::size_of::<libc::cpu_set_t>(),
                            &set,
                        );
                    }
                }
            }
        } else {
            let _ = shinkansen::reactor::pin_next_thread();
        }
        #[cfg(not(target_os = "linux"))]
        let _ = shinkansen::reactor::pin_next_thread();

        if let Some(ring) = &lane_ring {
            if let Err(e) = fs_flush.attach_lane(Arc::clone(ring)) {
                let msg = format!("lane {lane}: attach_lane failed: {e}");
                if let Some(log) = logger.as_mut() {
                    let errno = e.raw_os_error().unwrap_or(-1) as i64;
                    log.error(
                        shinkansen::reactor::now_us(),
                        morze_logging::TAG_SYSTEM,
                        0,
                        lane as u64,
                        errno,
                        0,
                        &msg,
                    );
                    log.flush_dropped();
                }
                let _ = attach_err_in.set(msg.clone());
                attach_state_in.store(ATTACH_ERR, Ordering::Release);
                let _ = outcome_in.set(Err(msg));
                return;
            }
        }

        // From this point on, any blocking disk/DB call on this thread traps.
        reactor::enter_reactor_lane();
        attach_state_in.store(ATTACH_OK, Ordering::Release);

        let finished = Arc::new(AtomicBool::new(false));
        let mut reactor = shinkansen::reactor::Reactor::new_with_stop(Arc::clone(&finished));
        let rdma_poll_fd = match (
            rdma_lane.as_ref().and_then(|r| r.comp_channel_fd()),
            lane_ring.as_ref(),
        ) {
            (Some(fd), Some(ring)) if fd >= 0 => Some(laneio::ArmedFd::new(
                fd,
                Arc::clone(ring),
                RDMA_POLL_UD,
                RDMA_POLL_CANCEL_UD,
            )),
            _ => None,
        };
        reactor.spawn(LaneTask {
            server,
            fs: fs_flush,
            fence: Some(fence),
            shared_epoch,
            metrics,
            logger,
            rdma_poll_fd,
            rdma_lane,
            rdma_completions_buf: Vec::with_capacity(64),
            disconnected_peers_buf: Vec::with_capacity(16),
            profile,
            lane,
            trace,
            stop: stop_in,
            finished,
            outcome: outcome_in,
            census: census_in,
            events_buf: Vec::new(),
            completions_buf: Vec::new(),
            spin_rounds: 0,
            lane_rounds: 0,
            stalls: stalls_in,
            stall_rounds: 0,
            stall_reported: false,
            busy_ns: busy_ns_in,
            idle_ns: idle_ns_in,
            rounds_with_work: rounds_work_in,
            rounds_idle: rounds_idle_in,
            rx_errors: rx_errors_in,
            tx_failed: tx_failed_in,
            busy_acc_ns: 0,
            idle_acc_ns: 0,
            rounds_work_acc: 0,
            rounds_idle_acc: 0,
            prev_served: 0,
            prev_empty: 0,
            prev_claim: 0,
            prev_claimed: 0,
            prev_cqes: 0,
            prev_reaps: 0,
            prev_events: 0,
            prev_handled: 0,
            prev_metrics_handled: 0,
            prev_metrics_puts: 0,
            prev_metrics_put_bytes: 0,
            prev_metrics_gets: 0,
            prev_metrics_get_bytes: 0,
            prev_metrics_errors: 0,
            idle_flush_rounds: 0,
        });
        reactor.run();
    });

    Ok(Lane {
        id: lane as u32,
        port,
        handle: handle?,
        stop,
        outcome,
        census,
        attach_state,
        attach_err,
        stalls,
        busy_ns,
        idle_ns,
        rounds_with_work,
        rounds_idle,
        rx_errors,
        tx_failed,
    })
}

/// Consecutive unproductive rounds with outstanding work before a stall is logged.
pub const STALL_ROUNDS: u32 = 1000;

/// Non-blocking poll rounds armed after a productive round before parking.
pub const SPIN_ROUNDS_AFTER_WORK: u32 = 4;

pub(crate) struct LaneTask<B: FsBackend + ?Sized, T: Bearer> {
    pub(crate) server: Session<T>,
    pub(crate) fs: Arc<B>,
    pub(crate) fence: Option<Arc<cluster_caps::LaneEpochFence>>,
    pub(crate) shared_epoch: Option<Arc<AtomicU64>>,
    pub(crate) metrics: Option<morze_metrics::LaneMetricsWriter>,
    pub(crate) logger: Option<morze_logging::LaneLogger>,
    // Declared before `rdma_lane` so any pending `PollAdd` is canceled before the CQ fd drops.
    pub(crate) rdma_poll_fd: Option<laneio::ArmedFd>,
    pub(crate) rdma_lane: Option<Arc<crate::rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>>,
    pub(crate) rdma_completions_buf: Vec<crate::rdma_lane::RdmaCompletion>,
    pub(crate) disconnected_peers_buf: Vec<u64>,
    pub(crate) profile: bool,
    pub(crate) lane: usize,
    pub(crate) trace: Option<Arc<TraceRing>>,
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) finished: Arc<AtomicBool>,
    pub(crate) outcome: Arc<OnceLock<Result<(), String>>>,
    pub(crate) census: Arc<OnceLock<String>>,
    pub(crate) stalls: Arc<AtomicU64>,
    pub(crate) busy_ns: Arc<AtomicU64>,
    pub(crate) idle_ns: Arc<AtomicU64>,
    pub(crate) rounds_with_work: Arc<AtomicU64>,
    pub(crate) rounds_idle: Arc<AtomicU64>,
    pub(crate) rx_errors: Arc<AtomicU64>,
    pub(crate) tx_failed: Arc<AtomicU64>,
    pub(crate) busy_acc_ns: u64,
    pub(crate) idle_acc_ns: u64,
    pub(crate) rounds_work_acc: u64,
    pub(crate) rounds_idle_acc: u64,
    pub(crate) stall_rounds: u32,
    pub(crate) stall_reported: bool,
    pub(crate) events_buf: Vec<shinkansen::rpc::dispatch::Event>,
    pub(crate) completions_buf: Vec<(u64, u64, shinkansen::rpc::dispatch::HandlerOutcome)>,
    pub(crate) spin_rounds: u32,
    pub(crate) lane_rounds: u64,
    pub(crate) prev_served: u64,
    pub(crate) prev_empty: u64,
    pub(crate) prev_claim: u64,
    pub(crate) prev_claimed: u64,
    pub(crate) prev_cqes: u64,
    pub(crate) prev_reaps: u64,
    pub(crate) prev_events: u64,
    pub(crate) prev_handled: u64,
    pub(crate) prev_metrics_handled: u64,
    pub(crate) prev_metrics_puts: u64,
    pub(crate) prev_metrics_put_bytes: u64,
    pub(crate) prev_metrics_gets: u64,
    pub(crate) prev_metrics_get_bytes: u64,
    pub(crate) prev_metrics_errors: u64,
    pub(crate) idle_flush_rounds: u32,
}

impl<B: FsBackend + ?Sized, T: Bearer> shinkansen::reactor::PollTask for LaneTask<B, T> {
    fn poll(&mut self, now: u64) -> shinkansen::reactor::TaskStatus {
        if self.stop.load(Ordering::Relaxed) {
            self.busy_ns.store(self.busy_acc_ns, Ordering::Relaxed);
            self.idle_ns.store(self.idle_acc_ns, Ordering::Relaxed);
            self.rounds_with_work
                .store(self.rounds_work_acc, Ordering::Relaxed);
            self.rounds_idle
                .store(self.rounds_idle_acc, Ordering::Relaxed);
            let result = self.quiesce_and_drain(now).map_err(|e| e.to_string());
            self.update_lane_metrics(true);
            if let Some(log) = self.logger.as_mut() {
                log.flush_dropped();
            }
            self.rx_errors
                .store(self.server.bearer_ref().rx_errors().0, Ordering::Relaxed);
            self.tx_failed
                .store(self.server.bearer_ref().tx_failed().0, Ordering::Relaxed);
            let _ = self.outcome.set(result);
            self.finished.store(true, Ordering::Relaxed);
            return shinkansen::reactor::TaskStatus::Done;
        }

        let round_start = std::time::Instant::now();

        if let (Some(shared), Some(fence)) = (&self.shared_epoch, &self.fence) {
            let ep = shared.load(Ordering::Acquire);
            let installed = fence.installed();
            if ep != cluster_caps::FENCE_UNINITIALIZED
                && (installed == cluster_caps::FENCE_UNINITIALIZED || ep > installed)
            {
                let _ = fence.install(ep);
            }
        }

        self.server
            .set_storage_pressure_pct(self.fs.storage_pressure_pct());
        self.events_buf.clear();
        self.server.poll_into(now, &mut self.events_buf);
        let pumped = self.server.tx_flushed();

        self.fs.drain_completions_into(&mut self.completions_buf);
        let mut disk_tickets_done = self.completions_buf.len() as u64;
        if !self.completions_buf.is_empty() {
            self.server.begin_batched_sends();
            let mut batched = 0u32;
            for (pk, rid, reply) in self.completions_buf.drain(..) {
                if matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                    continue;
                }
                self.server
                    .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                batched += 1;
                if batched >= 32 {
                    self.server.end_batched_sends();
                    self.server.begin_batched_sends();
                    batched = 0;
                }
            }
            self.server.end_batched_sends();
        }

        if let Err(err) = self.fs.flush() {
            self.stalls.fetch_add(1, Ordering::Relaxed);
            if let Some(m) = self.metrics.as_mut() {
                m.inc_counter(SNODE_CTR_STALLS);
                m.inc_counter(SNODE_CTR_ERRORS);
            }
            if let Some(log) = self.logger.as_mut() {
                let errno = err.raw_os_error().unwrap_or(-1) as i64;
                let msg = format!("lane fs.flush failed: {err}");
                log.error(
                    shinkansen::reactor::now_us(),
                    morze_logging::TAG_SYSTEM,
                    0,
                    self.lane as u64,
                    errno,
                    0,
                    &msg,
                );
            }
            if err.kind() != io::ErrorKind::WouldBlock {
                self.fs.fail_parked_on_flush_error(&err);
                self.fs.drain_completions_into(&mut self.completions_buf);
                disk_tickets_done += self.completions_buf.len() as u64;
                if !self.completions_buf.is_empty() {
                    self.server.begin_batched_sends();
                    for (pk, rid, reply) in self.completions_buf.drain(..) {
                        if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                            self.server
                                .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                        }
                    }
                    self.server.end_batched_sends();
                }
            }
        }

        if self.fs.has_completions() {
            self.fs.drain_completions_into(&mut self.completions_buf);
            disk_tickets_done += self.completions_buf.len() as u64;
            if !self.completions_buf.is_empty() {
                self.server.begin_batched_sends();
                for (pk, rid, reply) in self.completions_buf.drain(..) {
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server
                            .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                    }
                }
                self.server.end_batched_sends();
            }
        }
        if let Some(ref rdma) = self.rdma_lane {
            self.server
                .drain_evicted_peers_into(&mut self.disconnected_peers_buf);
            for &peer_key in &self.disconnected_peers_buf {
                rdma.evict_peer_qps(peer_key);
            }
        }
        disk_tickets_done += self.poll_and_complete_rdma(now);

        let productive = !self.events_buf.is_empty();
        if productive || disk_tickets_done > 0 {
            self.stall_rounds = 0;
            self.stall_reported = false;
        } else {
            let (parked, queued) = match self.server.bearer_ref().shared_ring() {
                Some(ring) => (ring.parked(), ring.queued()),
                None => (false, false),
            };
            let tickets = self.fs.tickets_in_flight();
            if parked || queued || tickets > 0 {
                self.stall_rounds += 1;
                if self.stall_rounds >= STALL_ROUNDS && !self.stall_reported {
                    self.stall_reported = true;
                    let bits = (parked as u64)
                        | ((queued as u64) << 1)
                        | (((tickets > 0) as u64) << 2);
                    self.stalls.fetch_add(1, Ordering::Relaxed);
                    if let Some(m) = self.metrics.as_mut() {
                        m.inc_counter(SNODE_CTR_STALLS);
                    }
                    if let Some(log) = self.logger.as_mut() {
                        log.warn(
                            shinkansen::reactor::now_us(),
                            morze_logging::TAG_SYSTEM,
                            self.stall_rounds as u64,
                            self.lane as u64,
                            bits as i64,
                            0,
                            "lane stall episode detected",
                        );
                    }
                    if let Some(t) = &self.trace {
                        t.rec(Ev::Stall, 0, self.stall_rounds as u64, bits);
                    }
                }
            } else {
                self.stall_rounds = 0;
                self.stall_reported = false;
            }
        }

        if self.profile {
            self.lane_rounds += 1;
            if self.lane_rounds.is_multiple_of(1000) {
                let ns = self.server.stage_ns_drain();
                let m = self.server.bearer_ref().metrics();
                let served = m[0];
                let empty = m[1];
                let (ds, de, dc, dcl, dcs, dr) = (
                    served.saturating_sub(self.prev_served),
                    empty.saturating_sub(self.prev_empty),
                    m[2].saturating_sub(self.prev_claim),
                    m[3].saturating_sub(self.prev_claimed),
                    m[4].saturating_sub(self.prev_cqes),
                    m[5].saturating_sub(self.prev_reaps),
                );
                let poll_calls = ds + de;
                let disk_stats = self.fs.stats_line();
                let extra = if disk_stats.is_empty() {
                    String::new()
                } else {
                    format!(" | {disk_stats}")
                };
                let (tx_failed, tx_failed_errno, tx_failed_total, tx_failed_run) =
                    self.server.bearer_ref().tx_failed();
                let (rb_ready, rb_recycle, rb_dropq, rb_free, rb_kernel) =
                    self.server.bearer_ref().ring_buffers();
                let (rx_enobufs, rx_errno) = self.server.bearer_ref().rx_errors();
                let (rearm_failed, rearm_errno) = self.server.bearer_ref().rearm_failures();
                let lane_ops = self.server.handled();
                let busy_us_op = if lane_ops > 0 {
                    self.busy_acc_ns as f64 / 1000.0 / lane_ops as f64
                } else {
                    0.0
                };
                let acc_total = self.busy_acc_ns + self.idle_acc_ns;
                let idle_pct = if acc_total > 0 {
                    100.0 * self.idle_acc_ns as f64 / acc_total as f64
                } else {
                    0.0
                };
                if let Some(log) = self.logger.as_mut() {
                    let msg = format!(
                        "lane {lane} rounds={rounds} | served={ds} polls={poll_calls} depth={dc} claimed={dcl} cqes={dcs} reaps={dr} events={} handled={} | in_flight={} dedup={} resends={} adv={} | stage: handler={}ns dedup={}ns reply={}ns{extra} | tx: refused={} failed={tx_failed} errno={tx_failed_errno} rej_bytes={tx_failed_total} rej_segs={tx_failed_run} | rxbuf: ready={rb_ready} recycle={rb_recycle} dropq={rb_dropq} free={rb_free} kernel={rb_kernel} | rx: enobufs={rx_enobufs} errno={rx_errno} rearm_failed={rearm_failed} rearm_errno={rearm_errno} | busy={busy_us_op:.2}us/op idle={idle_pct:.1}%",
                        self.server.events_emitted().saturating_sub(self.prev_events),
                        self.server.handled().saturating_sub(self.prev_handled),
                        self.server.small_in_flight(),
                        self.server.dedup_len(),
                        self.server.resends_sent(),
                        self.server.advertised_smalls_min(),
                        ns[3],
                        ns[4],
                        ns[5],
                        self.server.tx_refused,
                        lane = self.lane,
                        rounds = self.lane_rounds,
                    );
                    log.info(
                        shinkansen::reactor::now_us(),
                        morze_logging::TAG_SYSTEM,
                        self.lane_rounds,
                        self.lane as u64,
                        0,
                        0,
                        &msg,
                    );
                }
                self.prev_served = served;
                self.prev_empty = empty;
                self.prev_claim = m[2];
                self.prev_claimed = m[3];
                self.prev_cqes = m[4];
                self.prev_reaps = m[5];
                self.prev_events = self.server.events_emitted();
                self.prev_handled = self.server.handled();
            }
        }

        let mut did_submit = false;
        let mut coalesce_wait = false;
        if let Some(ring) = self.server.bearer_ref().shared_ring() {
            if ring.queued() {
                if (pumped > 0 || disk_tickets_done > 0)
                    && self.fs.tickets_in_flight() == 0
                    && ring.queued_of(laneio::DOMAIN_DEVICE) == 0
                    && !ring.parked()
                    && !self.server.has_tx_backlog()
                {
                    coalesce_wait = true;
                } else {
                    let _ = ring.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                    did_submit = true;
                }
            }
        }

        let did_work = productive || disk_tickets_done > 0 || did_submit || pumped > 0;
        self.update_lane_metrics(did_work);
        if let Some(log) = self.logger.as_mut() {
            if did_work || self.idle_flush_rounds == 0 {
                log.flush_dropped();
            }
        }
        let work_end = std::time::Instant::now();
        if did_work {
            self.busy_acc_ns += (work_end - round_start).as_nanos() as u64;
            self.rounds_work_acc += 1;
        } else {
            self.rounds_idle_acc += 1;
        }
        let idle_start = if did_work { work_end } else { round_start };

        if coalesce_wait {
            self.spin_rounds = 0;
            let _ = self.server.bearer_ref_mut().wait_for_completion(1_000);
        } else if did_work {
            self.spin_rounds = SPIN_ROUNDS_AFTER_WORK;
        } else if self.spin_rounds > 0 {
            self.spin_rounds -= 1;
        } else {
            let ring = self.server.bearer_ref().shared_ring();
            let owed = self.server.has_tx_backlog()
                || match &ring {
                    Some(ring) => ring.has_pending() || ring.queued(),
                    None => false,
                };
            if !owed {
                debug_assert!(
                    !self
                        .server
                        .bearer_ref()
                        .shared_ring()
                        .is_some_and(|r| r.queued()),
                    "wait_only_when_idle violated: blocking wait with SQEs queued on the lane ring"
                );
                let should_park = match self.fs.prepare_park() {
                    Ok(false) => false,
                    Ok(true) => true,
                    Err(_) => true,
                };
                if should_park {
                    let rdma_inflight = self
                        .rdma_lane
                        .as_ref()
                        .is_some_and(|r| r.inflight_count() > 0);
                    let mut skip_wait = false;
                    if rdma_inflight {
                        if let Some(ref rdma) = self.rdma_lane {
                            let _ = rdma.arm_cq_notify();
                        }
                        if let Some(pf) = self.rdma_poll_fd.as_mut() {
                            pf.ensure_armed();
                        }
                        if let Some(r) = self.server.bearer_ref().shared_ring() {
                            if r.queued() {
                                let _ = r.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                            }
                        }
                        if self.poll_and_complete_rdma(now) > 0 {
                            skip_wait = true;
                        }
                    }
                    if !skip_wait {
                        let wait_us = if self.fs.tickets_in_flight() > 0 || rdma_inflight {
                            200
                        } else {
                            1_000
                        };
                        let _ = self.server.bearer_ref_mut().wait_for_completion(wait_us);
                        if let Some(pf) = self.rdma_poll_fd.as_mut() {
                            if pf.drain_cqes() {
                                if let Some(ref rdma) = self.rdma_lane {
                                    let _ = rdma.drain_cq_events();
                                }
                            }
                        }
                    }
                    self.fs.finish_park();
                }
            }
        }

        self.idle_acc_ns += (std::time::Instant::now() - idle_start).as_nanos() as u64;
        shinkansen::reactor::TaskStatus::Ready
    }
}

impl<B: FsBackend + ?Sized, T: Bearer> LaneTask<B, T> {
    fn poll_and_complete_rdma(&mut self, now: u64) -> u64 {
        let Some(ref rdma) = self.rdma_lane else {
            return 0;
        };
        self.rdma_completions_buf.clear();
        match rdma.poll_completions_into(&mut self.rdma_completions_buf, 64) {
            Ok(n) if n > 0 => {
                self.server.begin_batched_sends();
                for c in self.rdma_completions_buf.drain(..) {
                    let peer_key = c.peer_key;
                    let request_id = c.request_id;
                    let reply = rdma.complete_rdma_op(c, &*self.fs);
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server.complete_by_key(
                            peer_key,
                            request_id,
                            reply,
                            now,
                            &mut self.events_buf,
                        );
                    }
                }
                self.server.end_batched_sends();
                n as u64
            }
            Ok(_) => 0,
            Err(err) => {
                self.stalls.fetch_add(1, Ordering::Relaxed);
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter(SNODE_CTR_STALLS);
                    m.inc_counter(SNODE_CTR_ERRORS);
                }
                if let Some(log) = self.logger.as_mut() {
                    let msg = format!("lane rdma poll_completions_into failed: {err}");
                    log.error(
                        shinkansen::reactor::now_us(),
                        morze_logging::TAG_SYSTEM,
                        0,
                        self.lane as u64,
                        -1,
                        0,
                        &msg,
                    );
                }
                0
            }
        }
    }

    #[inline]
    fn update_lane_metrics(&mut self, did_work: bool) {
        let should_flush = if did_work {
            self.idle_flush_rounds = 0;
            true
        } else {
            self.idle_flush_rounds = self.idle_flush_rounds.wrapping_add(1);
            if self.idle_flush_rounds >= 64 {
                self.idle_flush_rounds = 0;
                true
            } else {
                false
            }
        };
        let Some(m) = self.metrics.as_mut() else {
            return;
        };
        let handled = self.server.handled();
        let d_handled = handled.saturating_sub(self.prev_metrics_handled);
        if d_handled > 0 {
            m.add_counter(SNODE_CTR_OPS, d_handled);
            self.prev_metrics_handled = handled;
        }
        let (puts, put_bytes, gets, get_bytes) = self.fs.payload_counters();
        let d_puts = puts.saturating_sub(self.prev_metrics_puts);
        let d_put_bytes = put_bytes.saturating_sub(self.prev_metrics_put_bytes);
        let d_gets = gets.saturating_sub(self.prev_metrics_gets);
        let d_get_bytes = get_bytes.saturating_sub(self.prev_metrics_get_bytes);
        if d_puts > 0 {
            m.add_counter(SNODE_CTR_PUTS, d_puts);
            self.prev_metrics_puts = puts;
        }
        if d_put_bytes > 0 {
            m.add_counter(SNODE_CTR_BYTES_IN, d_put_bytes);
            self.prev_metrics_put_bytes = put_bytes;
        }
        if d_gets > 0 {
            m.add_counter(SNODE_CTR_GETS, d_gets);
            self.prev_metrics_gets = gets;
        }
        if d_get_bytes > 0 {
            m.add_counter(SNODE_CTR_BYTES_OUT, d_get_bytes);
            self.prev_metrics_get_bytes = get_bytes;
        }
        let errors = self.server.errors() as u64;
        let d_errors = errors.saturating_sub(self.prev_metrics_errors);
        if d_errors > 0 {
            m.add_counter(SNODE_CTR_ERRORS, d_errors);
            self.prev_metrics_errors = errors;
        }
        m.set_gauge(
            SNODE_GAUGE_IN_FLIGHT,
            (self.server.small_in_flight() as u64).saturating_add(self.fs.tickets_in_flight()),
        );
        m.set_gauge(
            SNODE_GAUGE_STORAGE_PRESSURE_PCT,
            self.fs.storage_pressure_pct() as u64,
        );
        if should_flush {
            m.flush_to_shared();
        }
    }

    fn quiesce_and_drain(&mut self, now: u64) -> io::Result<()> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            self.fs.drain_completions_into(&mut self.completions_buf);
            if !self.completions_buf.is_empty() {
                self.server.begin_batched_sends();
                for (pk, rid, reply) in self.completions_buf.drain(..) {
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server
                            .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                    }
                }
                self.server.end_batched_sends();
            }
            self.fs.flush()?;
            if self.server.has_tx_backlog() {
                let _ = self.server.flush_tx();
            }
            let _ = self.server.bearer_ref_mut().reap_foreign();
            if let Some(ring) = self.server.bearer_ref().shared_ring() {
                if ring.queued() {
                    let _ = ring.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                }
            }
            if let Some(ref rdma) = self.rdma_lane {
                self.rdma_completions_buf.clear();
                match rdma.poll_completions_into(&mut self.rdma_completions_buf, 64) {
                    Ok(n) if n > 0 => {
                        self.server.begin_batched_sends();
                        for c in self.rdma_completions_buf.drain(..) {
                            let peer_key = c.peer_key;
                            let request_id = c.request_id;
                            let reply = rdma.complete_rdma_op(c, &*self.fs);
                            if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                                self.server.complete_by_key(
                                    peer_key,
                                    request_id,
                                    reply,
                                    now,
                                    &mut self.events_buf,
                                );
                            }
                        }
                        self.server.end_batched_sends();
                    }
                    Ok(_) => {}
                    Err(err) => {
                        if let Some(m) = self.metrics.as_mut() {
                            m.inc_counter(SNODE_CTR_ERRORS);
                        }
                        if let Some(log) = self.logger.as_mut() {
                            let msg =
                                format!("lane quiesce rdma poll_completions_into failed: {err}");
                            log.error(
                                shinkansen::reactor::now_us(),
                                morze_logging::TAG_SYSTEM,
                                0,
                                self.lane as u64,
                                -1,
                                0,
                                &msg,
                            );
                        }
                        return Err(io::Error::other(format!(
                            "rdma poll_completions_into failed during quiesce: {err}"
                        )));
                    }
                }
            }
            let tx_backlog = self.server.has_tx_backlog();
            let rdma_inflight = self
                .rdma_lane
                .as_ref()
                .is_some_and(|r| r.inflight_count() > 0);
            let quiesced = match self.fs.quiesce() {
                Ok(()) if !tx_backlog && !rdma_inflight => Ok(()),
                Ok(()) if rdma_inflight => Err("rdma ops not drained".to_string()),
                Ok(()) => Err("tx backlog not drained".to_string()),
                Err(what) => Err(what.to_string()),
            };
            match quiesced {
                Ok(()) => {
                    let ring_line = self
                        .server
                        .bearer_ref()
                        .shared_ring()
                        .map(|ring| laneio::enters::json(&ring.enters_snapshot()))
                        .unwrap_or_default();
                    let _ = self.census.set(ring_line.clone());
                    if let Some(log) = self.logger.as_mut() {
                        let msg = format!(
                            "lane {} io_enters: {} | {}",
                            self.lane,
                            ring_line,
                            self.fs.stats_line()
                        );
                        log.info(
                            shinkansen::reactor::now_us(),
                            morze_logging::TAG_SYSTEM,
                            0,
                            self.lane as u64,
                            0,
                            0,
                            &msg,
                        );
                    }
                    return Ok(());
                }
                Err(what) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(io::Error::other(format!(
                            "lane did not quiesce within 10 s: {what}"
                        )));
                    }
                }
            }
            let should_park = match self.fs.prepare_park() {
                Ok(false) => false,
                Ok(true) => true,
                Err(_) => true,
            };
            if should_park {
                let _ = self.server.bearer_ref_mut().wait_for_completion(1_000);
                self.fs.finish_park();
            }
        }
    }
}

fn spawn_lanes_impl<B: FsBackend + ?Sized, T: Bearer + Send + 'static>(
    lanes: u32,
    make_bearer: impl Fn(usize) -> io::Result<(T, SocketAddr)>,
    make_fs: impl Fn(usize) -> io::Result<Arc<B>>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
) -> io::Result<Vec<Lane>> {
    let mut out = Vec::with_capacity(lanes as usize);
    let profile = std::env::var_os("SNODE_PROFILE").is_some();
    for lane in 0..lanes as usize {
        let (bearer, local) = make_bearer(lane)?;
        let fs = make_fs(lane)?;
        let stop = Arc::new(AtomicBool::new(false));
        let lane = spawn_lane(
            bearer,
            fs,
            LaneConfig {
                local,
                lane,
                lane_count: 1,
                trace: trace.clone(),
                limits: limits.clone(),
                profile,
                stop,
                initial_map_epoch: 0,
                shared_epoch: None,
                metrics: None,
                logger: None,
                auth_token: None,
                rdma_lane: None,
            },
        )?;
        println!("lane {} listening on port 0x{:x}", lane.id, lane.port);
        out.push(lane);
    }
    Ok(out)
}
