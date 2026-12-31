//! Lane reactor thread, RPC server wiring, and shared-nothing poll loop.

mod handlers;
mod task;

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};

use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::reactor::trace::TraceRing;

use crate::pool_pg_ops::{PoolListPg, PoolRetag};
use crate::pool_table::{
    PoolAppend, PoolChunkTable, PoolDelete, PoolGet, PoolGetRange, PoolGetRangeVersioned,
    PoolGetVersioned, PoolList, PoolPut, PoolPutVersioned, PoolSeal,
};
use crate::{cluster_caps, FsBackend};

pub(crate) use handlers::{DeferredGet, DeferredPut, ListChunks};
#[cfg(test)]
pub(crate) use handlers::InstallEpoch;
pub(crate) use task::LaneTask;

const ATTACH_PENDING: u8 = 0;
const ATTACH_OK: u8 = 1;
const ATTACH_ERR: u8 = 2;

const RDMA_POLL_UD: u64 = 0x5244_4D41_0000_0001;
const RDMA_POLL_CANCEL_UD: u64 = 0x5244_4D41_0000_0002;

/// Consecutive unproductive rounds with outstanding work before a stall is logged.
pub const STALL_ROUNDS: u32 = 1000;

/// Non-blocking poll rounds armed after a productive round before parking.
pub const SPIN_ROUNDS_AFTER_WORK: u32 = 4;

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
