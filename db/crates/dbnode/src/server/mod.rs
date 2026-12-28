//! `DbnodeServer`: per-lane `io_uring` `SO_REUSEPORT` TCP server driving
//! shared-nothing lanes with multiplexed stackful `GenericFiber` connections,
//! lock-free `rtrb` `CrossLaneMesh` steering, cooperative `BgOffload`, and
//! live background compaction/auto-split execution.

mod bg_worker;
mod conn_fiber;
mod driver;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use laneio::tcp::TcpSource;
use laneio::{LaneRuntime, LaneRuntimeConfig, LaneWaker};
use morze_logging::{
    LogControl, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_FAILOVER,
    TAG_LIFECYCLE,
};
use morze_metrics::{MetricsRegistry, MetricsServer, MetricsServerConfig};
use morzedb_proto::{ErrorCode, RpcRequest, RpcResponse};
use reactor::AdaptiveSpinner;
use rtrb::{Consumer, Producer, RingBuffer};

use crate::chunk_id::next_bg_chunk_base;
pub use crate::chunk_id::{temp_pins_chunk_id, TEMP_PINS_CHUNK_ID};
use crate::cleanup::PendingManifestGc;
use crate::cluster::{
    now_ms, ClusterMetaStore, HostLeaseManager, InMemoryClusterStore, LeaseStatus,
};
use crate::config::DbnodeConfig;
use crate::lane::{
    BgJob, BgOffloadReq, BgOffloadResp, LaneAuth, LaneControl, LaneState, BG_RING_CAP,
    METRIC_COUNTERS, METRIC_GAUGES, METRIC_HISTOGRAMS,
};
use crate::meta::{ShardRecord, ShardZero};
use crate::nvme_cache::{NvmeCachingClusterStore, NvmeReadCache};

use self::bg_worker::{
    drain_gc_with_pins, flush_pending_ctrl, flush_pending_offload_resps, load_persisted_pins,
    persist_pins, process_bg_job, process_temp_pin, push_offload_resp, reconcile_dead_leases_with,
    send_framed_request,
};
use self::conn_fiber::ConnCtx;
use self::driver::LaneFiberDriver;

/// Optional runtime tuning and TLS settings for [`DbnodeServer`].
#[derive(Debug, Clone, Default)]
pub struct ServerRuntimeOptions {
    /// Adaptive busy-poll window in microseconds before parking on `eventfd`.
    /// Defaults to `0` (pure `eventfd` wakeup, ~5-15 us, 0% idle CPU).
    pub idle_poll_time_us: u64,
    /// Optional auth token forwarded on outbound peer RPCs (e.g. remote outbox delivery).
    pub auth_token: Option<Vec<u8>>,
    #[cfg(feature = "http-tls")]
    pub http_tls_cert: Option<std::path::PathBuf>,
    #[cfg(feature = "http-tls")]
    pub http_tls_key: Option<std::path::PathBuf>,
}

const LISTEN_BACKLOG: i32 = 128;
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

struct LaneInitBundle {
    listen_fd: OwnedFd,
    bg_tx: Producer<BgJob>,
    bg_offload_tx: Producer<BgOffloadReq>,
    bg_offload_rx: Consumer<BgOffloadResp>,
    lane_ctrl_rx: Consumer<LaneControl>,
    logger: morze_logging::LaneLogger,
}

/// Running `dbnode` server instance.
pub struct DbnodeServer {
    cfg: DbnodeConfig,
    local_addr: SocketAddr,
    metrics_addr: Option<SocketAddr>,
    cluster_store: Arc<dyn ClusterMetaStore>,
    nvme_cache: Option<Arc<NvmeReadCache>>,
    shard_zero: ShardZero,
    lease_mgr: Option<HostLeaseManager>,
    lease_status: Arc<LeaseStatus>,
    s0_lease_handle: Option<JoinHandle<()>>,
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

impl DbnodeServer {
    /// Start an `DbnodeServer` backed by `cluster_store` with default permissive auth.
    pub fn start_with_store(
        cfg: DbnodeConfig,
        cluster_store: Arc<dyn ClusterMetaStore>,
    ) -> Result<Self, String> {
        Self::start_with_store_and_auth(cfg, cluster_store, LaneAuth::default())
    }

    /// Start an `DbnodeServer` backed by `cluster_store` and pluggable [`LaneAuth`].
    pub fn start_with_store_and_auth(
        cfg: DbnodeConfig,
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

    /// Start an `DbnodeServer` backed by `cluster_store`, [`LaneAuth`], and
    /// [`ServerRuntimeOptions`] (adaptive spin window and optional HTTP TLS).
    pub fn start_with_store_and_options(
        cfg: DbnodeConfig,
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
            num_lanes: cfg.lanes + 3,
            level: log_level,
            format: LogFormat::Kv,
            output: log_output,
            ..LoggerConfig::default()
        })
        .map_err(|e| format!("failed to start logger system: {e}"))?;
        let log_control = logger_sys.control();
        let logger_arc = Arc::new(logger_sys);

        // Start shared-nothing metrics registry and optional HTTP scrape/debug server.
        let metrics = Arc::new(MetricsRegistry::new(
            "dbnode",
            METRIC_COUNTERS,
            METRIC_GAUGES,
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
                    debug_auth_token: None,
                    allow_debug_log_off: false,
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

        // Launch per-lane `LaneRuntime` threads BEFORE `dbnode-bg` so the
        // per-lane `LaneWaker` doorbells can be wired directly into `dbnode-bg`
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
                    let _ = driver.driver.ring().submit();
                    if !driver.wake_armed {
                        driver.arm_wake();
                        if driver.wake_armed {
                            let _ = driver.driver.ring().submit();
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
        let outbox_auth_token = opts.auth_token.clone().unwrap_or_default();
        let mut bg_logger = lane_loggers.remove(0);
        let mut s0_lease_logger = lane_loggers.remove(0);
        let lifecycle_logger = lane_loggers.remove(0);
        let initial_temp_pins = load_persisted_pins(bg_raw_store.as_ref(), bg_pins_chunk_id)?;

        // Dedicated lightweight Shard 0 leader-lease renewal thread so long
        // compactions on `dbnode-bg` cannot lapse the leader lease.
        let s0_lease_stop = Arc::clone(&stopping);
        let s0_lease_status = Arc::clone(&lease_status);
        let s0_lease_s0 = shard_zero.clone();
        let s0_lease_store = Arc::clone(&cluster_store);
        let s0_lease_node_id = cfg.node_id;
        let s0_lease_addr = local_addr.to_string();
        let s0_lease_ttl_ms = cfg.lease_ttl_ms;
        let s0_lease_handle = thread::Builder::new()
            .name(format!("dbnode-s0-lease-{}", cfg.node_id))
            .spawn(move || {
                let start = Instant::now();
                let renew_interval =
                    Duration::from_millis((s0_lease_ttl_ms / 3).clamp(50, 5_000));
                let sleep_step = Duration::from_millis(10).min(renew_interval);
                while !s0_lease_stop.load(Ordering::Acquire) {
                    let mut slept = Duration::ZERO;
                    while slept < renew_interval {
                        if s0_lease_stop.load(Ordering::Acquire) {
                            return;
                        }
                        thread::sleep(sleep_step);
                        slept += sleep_step;
                    }
                    if s0_lease_stop.load(Ordering::Acquire) {
                        return;
                    }
                    if s0_lease_status.is_valid() {
                        if let Err(e) = s0_lease_s0.try_acquire_shard0_lease(
                            s0_lease_store.as_ref(),
                            s0_lease_node_id,
                            &s0_lease_addr,
                            s0_lease_ttl_ms,
                        ) {
                            if e.contains("held by node") {
                                s0_lease_s0.clear_leader_lease();
                            } else {
                                let ts_us = start.elapsed().as_micros() as u64;
                                s0_lease_logger.warn(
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
                    } else {
                        s0_lease_s0.clear_leader_lease();
                    }
                }
            })
            .map_err(|e| format!("failed to spawn shard0 lease renewal thread: {e}"))?;

        let bg_handle = thread::Builder::new()
            .name(format!("dbnode-bg-{}", cfg.node_id))
            .spawn(move || {
                let bg_start = Instant::now();
                let mut pending_gc = PendingManifestGc::new(bg_grace_ms);
                let mut pending_durable_gc: Vec<u128> = Vec::new();
                let mut temp_pins = initial_temp_pins;
                let mut pins_dirty = false;
                let mut shard_zero_dirty = false;
                let mut last_failover_check = Instant::now();
                let mut bg_next_sst_chunk_id = next_bg_chunk_base(0x2, bg_node_id);
                let mut bg_next_manifest_chunk_id = next_bg_chunk_base(0x3, bg_node_id);
                let mut sent_auto_splits: BTreeMap<u64, (u64, Instant)> = BTreeMap::new();
                let mut pending_ctrl: Vec<VecDeque<LaneControl>> =
                    (0..bg_lanes).map(|_| VecDeque::new()).collect();
                let mut pending_offload_resps: Vec<VecDeque<BgOffloadResp>> =
                    (0..bg_lanes).map(|_| VecDeque::new()).collect();

                // Dedicated bounded 1-thread sender for remote outbox RPC delivery so
                // `dbnode-bg` never blocks on remote TCP I/O.
                let (outbox_tx, outbox_rx) =
                    mpsc::sync_channel::<(SocketAddr, RpcRequest)>(OUTBOX_SENDER_CAP);
                let outbox_err_count = Arc::new(AtomicU64::new(0));
                let outbox_err_log = Arc::clone(&outbox_err_count);
                let outbox_handle = thread::Builder::new()
                    .name(format!("dbnode-outbox-{bg_node_id}"))
                    .spawn(move || {
                        while let Ok((addr, req)) = outbox_rx.recv() {
                            if let Err(e) = send_framed_request(
                                addr,
                                req,
                                &outbox_auth_token,
                                OUTBOX_REMOTE_TIMEOUT,
                            ) {
                                let n = outbox_err_log.fetch_add(1, Ordering::Relaxed) + 1;
                                eprintln!(
                                    "dbnode-outbox: remote delivery to {addr} failed (total={n}): {e}"
                                );
                            }
                        }
                    })
                    .ok();

                while !bg_stop.load(Ordering::Acquire) {
                    let mut did_work = false;
                    let ts_us = bg_start.elapsed().as_micros() as u64;
                    if !bg_lease.is_valid() {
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
                            match bg_s0.save_snapshot_with_proof(bg_raw_store.as_ref()) {
                                Ok(proof) => {
                                    shard_zero_dirty = false;
                                    let now = now_ms();
                                    for cid in pending_durable_gc.drain(..) {
                                        pending_gc.enqueue_after_snapshot(cid, now, &proof);
                                    }
                                }
                                Err(e) => {
                                    bg_logger.warn(
                                        ts_us,
                                        TAG_LIFECYCLE,
                                        0,
                                        0,
                                        ErrorCode::IoError as i64,
                                        0,
                                        &format!("bg save_snapshot_with_proof failed: {e}"),
                                    );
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
            s0_lease_handle: Some(s0_lease_handle),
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

    /// Start an `DbnodeServer` using an isolated [`InMemoryClusterStore`].
    pub fn start_in_memory(cfg: DbnodeConfig) -> Result<(Self, InMemoryClusterStore), String> {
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
    pub fn config(&self) -> &DbnodeConfig {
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
        if let Some(h) = self.s0_lease_handle.take() {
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

impl Drop for DbnodeServer {
    fn drop(&mut self) {
        self.shutdown();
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
