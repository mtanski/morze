//! `MdnodeServer`: TCP framed RPC server driving shared-nothing lanes.

use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use morze_logging::{
    LogControl, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_COMPACT,
    TAG_FAILOVER, TAG_GC, TAG_LIFECYCLE, TAG_OUTBOX, TAG_SEAL, TAG_SPLIT,
};
use morze_metrics::{MetricsRegistry, MetricsServer, MetricsServerConfig};
use morzedb_proto::{
    decode_request_envelope, encode_response, ErrorCode, RpcErrorPayload, RpcRequest, RpcResponse,
    MAX_FRAME_BYTES, PROTOCOL_VERSION,
};
use rtrb::{Consumer, RingBuffer};

use crate::cleanup::PendingManifestGc;
use crate::cluster::{
    now_ms, ClusterMetaStore, HostLeaseManager, InMemoryClusterStore, LeaseStatus,
};
use crate::config::MdnodeConfig;
use crate::lane::{
    BgJob, LaneAuth, LaneRequest, LaneState, BG_RING_CAP, METRIC_COUNTERS, METRIC_GAUGES,
    METRIC_HISTOGRAMS,
};
use crate::meta::{ShardRecord, ShardZero};
use crate::outbox::TempPinTable;

/// Reserved chunk ID base tag for persisted `TempPinTable` (`MTP2`).
pub const TEMP_PINS_CHUNK_ID: u128 = 0x4000_0000_0000_0000_0000_0000_0000_0001;

/// Compute a deterministic, tenant- and node-namespaced chunk ID for the
/// persisted `TempPinTable` (`MTP2`) so multiple `mdnode`s never collide.
pub fn temp_pins_chunk_id(tenant_id: &str, node_id: u64) -> u128 {
    // FNV-1a 64-bit hash over tenant_id bytes.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in tenant_id.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    0x4000_0000_0000_0000_0000_0000_0000_0000u128
        | (((h & 0x00FF_FFFF_FFFF_FFFF) as u128) << 64)
        | (node_id as u128)
}

struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Running `mdnode` server instance.
pub struct MdnodeServer {
    cfg: MdnodeConfig,
    local_addr: SocketAddr,
    metrics_addr: Option<SocketAddr>,
    cluster_store: Arc<dyn ClusterMetaStore>,
    shard_zero: ShardZero,
    lease_mgr: Option<HostLeaseManager>,
    lease_status: Arc<LeaseStatus>,
    stopping: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    lane_senders: Vec<SyncSender<LaneRequest>>,
    lane_handles: Vec<JoinHandle<()>>,
    bg_handle: Option<JoinHandle<()>>,
    accept_handle: Option<JoinHandle<()>>,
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
        cfg.validate()?;
        let listener = TcpListener::bind(cfg.bind_addr)
            .map_err(|e| format!("failed to bind {}: {e}", cfg.bind_addr))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| format!("failed to read local_addr: {e}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| format!("failed to set listener nonblocking: {e}"))?;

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
        let metrics = Arc::new(MetricsRegistry::new(
            "mdnode",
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

        let mut lane_senders = Vec::with_capacity(cfg.lanes);
        let mut lane_handles = Vec::with_capacity(cfg.lanes);
        let mut bg_consumers: Vec<Consumer<BgJob>> = Vec::with_capacity(cfg.lanes);

        for lane_idx in 0..cfg.lanes {
            let (tx, rx): (SyncSender<LaneRequest>, Receiver<LaneRequest>) =
                mpsc::sync_channel(cfg.ingress_channel_cap);
            let (bg_tx, bg_rx) = RingBuffer::<BgJob>::new(BG_RING_CAP);
            lane_senders.push(tx);
            bg_consumers.push(bg_rx);

            let lane_cfg = cfg.clone();
            let lane_store = Arc::clone(&cluster_store);
            let lane_s0 = shard_zero.clone();
            let lane_lease = Arc::clone(&lease_status);
            let lane_stop = Arc::clone(&stopping);
            let lane_auth = auth.clone();
            let lane_logger = lane_loggers.remove(0);
            let lane_metrics = metrics.lane_writer(lane_idx);

            let handle = thread::Builder::new()
                .name(format!("mdnode-lane-{}-{lane_idx}", cfg.node_id))
                .spawn(move || {
                    let state = LaneState::new(
                        lane_idx,
                        &lane_cfg,
                        lane_store,
                        lane_s0,
                        lane_lease,
                        bg_tx,
                        lane_auth,
                        lane_logger,
                        lane_metrics,
                    );
                    while !lane_stop.load(Ordering::Acquire) {
                        match rx.recv_timeout(Duration::from_millis(25)) {
                            Ok(req) => {
                                let resp = state.handle_request_with_envelope(
                                    req.req,
                                    req.deadline_ms,
                                    &req.auth_token,
                                );
                                let _ = req.reply.send(resp);
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) => {
                                state.reap_expired_txs();
                            }
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        }
                    }
                    // Drain remaining queued requests before flushing on shutdown.
                    while let Ok(req) = rx.try_recv() {
                        let resp = state.handle_request_with_envelope(
                            req.req,
                            req.deadline_ms,
                            &req.auth_token,
                        );
                        let _ = req.reply.send(resp);
                    }
                    state.flush_and_shutdown();
                })
                .map_err(|e| format!("failed to spawn lane thread {lane_idx}: {e}"))?;
            lane_handles.push(handle);
        }

        // Background worker exclusively owning TempPinTable and draining rtrb SPSC rings.
        // Reuse the extra logger slot on the primary LoggerSystem so bg logs share
        // `cfg.log_file` and respect runtime `LogControl`.
        let bg_stop = Arc::clone(&stopping);
        let bg_count = Arc::clone(&bg_jobs_processed);
        let bg_shutdown_errors = Arc::clone(&shutdown_errors);
        let bg_store = Arc::clone(&cluster_store);
        let bg_grace_ms = cfg.manifest_gc_grace_ms;
        let bg_lease_ttl_ms = cfg.lease_ttl_ms;
        let bg_node_id = cfg.node_id;
        let bg_addr = local_addr.to_string();
        let bg_lanes = cfg.lanes;
        let bg_failover_poll_ms = cfg.failover_poll_ms;
        let bg_s0 = shard_zero.clone();
        let bg_lease = Arc::clone(&lease_status);
        let bg_pins_chunk_id = temp_pins_chunk_id(&cfg.tenant_id, cfg.node_id);
        let mut bg_logger = lane_loggers.remove(0);
        let lifecycle_logger = lane_loggers.remove(0);
        let initial_temp_pins = load_persisted_pins(bg_store.as_ref(), bg_pins_chunk_id)?;

        let bg_handle = thread::Builder::new()
            .name(format!("mdnode-bg-{}", cfg.node_id))
            .spawn(move || {
                let bg_start = Instant::now();
                let mut pending_gc = PendingManifestGc::new(bg_grace_ms);
                let mut temp_pins = initial_temp_pins;
                let mut pins_dirty = false;
                let mut shard_zero_dirty = false;
                let mut last_failover_check = Instant::now();
                let renew_interval = Duration::from_millis((bg_lease_ttl_ms / 3).clamp(50, 5_000));
                let mut last_s0_lease_renew = Instant::now();

                while !bg_stop.load(Ordering::Acquire) {
                    let mut did_work = false;
                    let ts_us = bg_start.elapsed().as_micros() as u64;
                    if bg_lease.is_valid() && last_s0_lease_renew.elapsed() >= renew_interval {
                        last_s0_lease_renew = Instant::now();
                        match bg_s0.try_acquire_shard0_lease(
                            bg_store.as_ref(),
                            bg_node_id,
                            &bg_addr,
                            bg_lease_ttl_ms,
                        ) {
                            Ok(_) => {}
                            Err(_) => {
                                bg_s0.clear_leader_lease();
                            }
                        }
                    }
                    for cons in &mut bg_consumers {
                        while let Ok(job) = cons.pop() {
                            if matches!(job, BgJob::ShardFlushed { .. }) {
                                shard_zero_dirty = true;
                            }
                            process_bg_job(
                                bg_node_id,
                                bg_pins_chunk_id,
                                job,
                                &mut pending_gc,
                                bg_store.as_ref(),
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
                        if bg_s0.leader_lease_epoch().is_some()
                            && bg_s0.save_snapshot(bg_store.as_ref()).is_ok()
                        {
                            shard_zero_dirty = false;
                        } else if matches!(bg_s0.reload_from_store(bg_store.as_ref()), Ok(true)) {
                            shard_zero_dirty = false;
                        }
                    }
                    if pins_dirty {
                        if persist_pins(bg_store.as_ref(), bg_pins_chunk_id, &temp_pins).is_ok() {
                            pins_dirty = false;
                        }
                    }
                    if !pending_gc.is_empty() {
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
                            bg_store.as_ref(),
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
                        thread::sleep(Duration::from_millis(10));
                    }
                }
                let ts_us = bg_start.elapsed().as_micros() as u64;
                for cons in &mut bg_consumers {
                    while let Ok(job) = cons.pop() {
                        process_bg_job(
                            bg_node_id,
                            bg_pins_chunk_id,
                            job,
                            &mut pending_gc,
                            bg_store.as_ref(),
                            &mut temp_pins,
                            &mut pins_dirty,
                            &mut bg_logger,
                            ts_us,
                        );
                        bg_count.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if pins_dirty {
                    if let Err(e) = persist_pins(bg_store.as_ref(), bg_pins_chunk_id, &temp_pins) {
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
                drain_gc_with_pins(
                    &mut pending_gc,
                    bg_store.as_ref(),
                    &mut temp_pins,
                    &mut pins_dirty,
                    &mut bg_logger,
                    ts_us,
                );
            })
            .map_err(|e| format!("failed to spawn bg worker thread: {e}"))?;

        // TCP accept loop dispatching bounded per-connection threads.
        let acc_stop = Arc::clone(&stopping);
        let acc_drain = Arc::clone(&draining);
        let acc_senders = lane_senders.clone();
        let acc_node_id = cfg.node_id;
        let acc_addr = local_addr.to_string();
        let acc_s0 = shard_zero.clone();
        let acc_metrics = Arc::clone(&metrics);
        let acc_max_conns = cfg.max_connections.max(1);
        let acc_reply_timeout = Duration::from_millis(cfg.reply_timeout_ms.max(100));
        let active_conns = Arc::new(AtomicUsize::new(0));
        let accept_handle = thread::Builder::new()
            .name(format!("mdnode-accept-{}", cfg.node_id))
            .spawn(move || {
                while !acc_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _peer)) => {
                            let prev = active_conns.fetch_add(1, Ordering::AcqRel);
                            if prev >= acc_max_conns {
                                active_conns.fetch_sub(1, Ordering::AcqRel);
                                drop(stream);
                                continue;
                            }
                            let _ = stream.set_nodelay(true);
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                            let conn_stop = Arc::clone(&acc_stop);
                            let conn_drain = Arc::clone(&acc_drain);
                            let conn_senders = acc_senders.clone();
                            let conn_addr = acc_addr.clone();
                            let conn_s0 = acc_s0.clone();
                            let conn_metrics = Arc::clone(&acc_metrics);
                            let conn_guard = ConnGuard(Arc::clone(&active_conns));
                            let _ = thread::Builder::new()
                                .name(format!("mdnode-conn-{acc_node_id}"))
                                .spawn(move || {
                                    let _guard = conn_guard;
                                    serve_connection(
                                        stream,
                                        conn_stop,
                                        conn_drain,
                                        conn_senders,
                                        acc_node_id,
                                        conn_addr,
                                        conn_s0,
                                        conn_metrics,
                                        acc_reply_timeout,
                                    );
                                });
                        }
                        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => {
                            if acc_stop.load(Ordering::Acquire) {
                                break;
                            }
                            thread::sleep(Duration::from_millis(10));
                        }
                    }
                }
            })
            .map_err(|e| format!("failed to spawn accept thread: {e}"))?;

        // Mark service ready once listening and leased.
        metrics.set_ready(true);
        let _ = TAG_LIFECYCLE;

        let logger_opt = Arc::try_unwrap(logger_arc).ok();
        Ok(Self {
            cfg,
            local_addr,
            metrics_addr,
            cluster_store,
            shard_zero,
            lease_mgr: Some(lease_mgr),
            lease_status,
            stopping,
            draining,
            lane_senders,
            lane_handles,
            bg_handle: Some(bg_handle),
            accept_handle: Some(accept_handle),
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
        if let Some(h) = self.accept_handle.take() {
            let _ = h.join();
        }
        self.lane_senders.clear();
        for h in self.lane_handles.drain(..) {
            let _ = h.join();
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

#[allow(clippy::too_many_arguments)]
fn process_bg_job(
    _node_id: u64,
    pins_chunk_id: u128,
    job: BgJob,
    pending_gc: &mut PendingManifestGc,
    store: &dyn ClusterMetaStore,
    temp_pins: &mut TempPinTable,
    pins_dirty: &mut bool,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    match job {
        BgJob::Compact { shard_id, .. } => {
            logger.debug(
                ts_us,
                TAG_COMPACT,
                0,
                shard_id,
                0,
                0,
                "bg compact hint received",
            );
            drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
        }
        BgJob::AutoSplit {
            shard_id,
            size_bytes,
        } => {
            logger.info(
                ts_us,
                TAG_SPLIT,
                0,
                shard_id,
                size_bytes as i64,
                0,
                "bg auto-split threshold reached",
            );
            drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
        }
        BgJob::DrainOutbox {
            source_shard_id,
            target_shard_id,
        } => {
            logger.debug(
                ts_us,
                TAG_OUTBOX,
                source_shard_id,
                target_shard_id,
                0,
                0,
                "bg outbox drain notification",
            );
            drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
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
            drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
        }
        BgJob::GcManifests {
            obsolete_chunk_id,
            obsolete_at_ms,
        } => {
            if let Some(cid) = obsolete_chunk_id {
                pending_gc.enqueue(cid, obsolete_at_ms);
            }
            drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
        }
        BgJob::TempPin {
            target_hash,
            ttl_ms: _,
            expires_at_ms,
            reply,
        } => {
            let now = now_ms();
            if let Err(e) = temp_pins.pin_until(target_hash, expires_at_ms, now) {
                logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::Overloaded as i64, 0, &e);
                if let Some(tx) = reply {
                    let _ = tx.try_send(Err(format!("overloaded: {e}")));
                }
                return;
            }
            *pins_dirty = true;
            if let Err(e) = persist_pins(store, pins_chunk_id, temp_pins) {
                logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::IoError as i64, 0, &e);
                if let Some(tx) = reply {
                    let _ = tx.try_send(Err(format!("io: {e}")));
                }
            } else {
                *pins_dirty = false;
                if let Some(tx) = reply {
                    let _ = tx.try_send(Ok(expires_at_ms));
                }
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

#[allow(clippy::too_many_arguments)]
fn serve_connection(
    mut stream: TcpStream,
    stopping: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    lane_senders: Vec<SyncSender<LaneRequest>>,
    node_id: u64,
    owner_addr: String,
    shard_zero: ShardZero,
    metrics: Arc<MetricsRegistry>,
    reply_timeout: Duration,
) {
    let mut len_buf = [0u8; 4];
    while !stopping.load(Ordering::Acquire) {
        match read_exact_or_timeout(&mut stream, &mut len_buf, &stopping) {
            Ok(true) => {}
            Ok(false) => return,
            Err(_) => return,
        }
        let frame_len = u32::from_le_bytes(len_buf) as usize;
        if frame_len == 0 || frame_len > MAX_FRAME_BYTES {
            let err_resp = RpcResponse::Error(RpcErrorPayload {
                code: ErrorCode::InvalidArgument,
                message: format!("invalid frame length: {frame_len}"),
                latest_route_epoch: shard_zero.latest_route_epoch(),
                owner_node_id: node_id,
                owner_addr: owner_addr.clone(),
            });
            let _ = write_frame(&mut stream, &err_resp);
            return;
        }
        let mut payload = vec![0u8; frame_len];
        match read_exact_or_timeout(&mut stream, &mut payload, &stopping) {
            Ok(true) => {}
            Ok(false) => return,
            Err(_) => return,
        }
        let resp = match decode_request_envelope(&payload) {
            Ok(env) => {
                if env.protocol_version != 0 && env.protocol_version != PROTOCOL_VERSION {
                    RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::InvalidArgument,
                        message: format!(
                            "unsupported protocol version {} (expected {})",
                            env.protocol_version, PROTOCOL_VERSION
                        ),
                        latest_route_epoch: shard_zero.latest_route_epoch(),
                        owner_node_id: node_id,
                        owner_addr: owner_addr.clone(),
                    })
                } else if matches!(env.request, RpcRequest::Drain { .. }) {
                    // Mark draining and unready, then broadcast drain to all lanes.
                    draining.store(true, Ordering::Release);
                    metrics.set_ready(false);
                    let mut total_drained = 0u32;
                    let mut all_ok = true;
                    for sender in &lane_senders {
                        let (reply_tx, reply_rx) = mpsc::channel();
                        match sender.try_send(LaneRequest {
                            req: env.request.clone(),
                            deadline_ms: env.deadline_ms,
                            auth_token: env.auth_token.clone(),
                            reply: reply_tx,
                        }) {
                            Ok(()) => match reply_rx.recv_timeout(reply_timeout) {
                                Ok(RpcResponse::Drain { drained_shards, ok }) => {
                                    total_drained = total_drained.saturating_add(drained_shards);
                                    all_ok &= ok;
                                }
                                Ok(_) => {}
                                Err(_) => all_ok = false,
                            },
                            Err(_) => all_ok = false,
                        }
                    }
                    RpcResponse::Drain {
                        drained_shards: total_drained,
                        ok: all_ok,
                    }
                } else if draining.load(Ordering::Acquire) && is_write_request(&env.request) {
                    RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::Overloaded,
                        message: "server is draining".to_string(),
                        latest_route_epoch: shard_zero.latest_route_epoch(),
                        owner_node_id: node_id,
                        owner_addr: owner_addr.clone(),
                    })
                } else {
                    let lane_idx = target_lane_for_request(&env.request, lane_senders.len());
                    let (reply_tx, reply_rx) = mpsc::channel();
                    match lane_senders[lane_idx].try_send(LaneRequest {
                        req: env.request,
                        deadline_ms: env.deadline_ms,
                        auth_token: env.auth_token,
                        reply: reply_tx,
                    }) {
                        Ok(()) => match reply_rx.recv_timeout(reply_timeout) {
                            Ok(r) => r,
                            Err(mpsc::RecvTimeoutError::Timeout) => {
                                RpcResponse::Error(RpcErrorPayload {
                                    code: ErrorCode::IoError,
                                    message: "lane reply timed out".to_string(),
                                    latest_route_epoch: shard_zero.latest_route_epoch(),
                                    owner_node_id: node_id,
                                    owner_addr: owner_addr.clone(),
                                })
                            }
                            Err(mpsc::RecvTimeoutError::Disconnected) => {
                                RpcResponse::Error(RpcErrorPayload {
                                    code: ErrorCode::IoError,
                                    message: "lane dropped reply channel".to_string(),
                                    latest_route_epoch: shard_zero.latest_route_epoch(),
                                    owner_node_id: node_id,
                                    owner_addr: owner_addr.clone(),
                                })
                            }
                        },
                        Err(TrySendError::Full(_)) => RpcResponse::Error(RpcErrorPayload {
                            code: ErrorCode::Overloaded,
                            message: "lane ingress channel saturated".to_string(),
                            latest_route_epoch: shard_zero.latest_route_epoch(),
                            owner_node_id: node_id,
                            owner_addr: owner_addr.clone(),
                        }),
                        Err(TrySendError::Disconnected(_)) => {
                            RpcResponse::Error(RpcErrorPayload {
                                code: ErrorCode::IoError,
                                message: "lane shutting down".to_string(),
                                latest_route_epoch: shard_zero.latest_route_epoch(),
                                owner_node_id: node_id,
                                owner_addr: owner_addr.clone(),
                            })
                        }
                    }
                }
            }
            Err(e) => RpcResponse::Error(RpcErrorPayload {
                code: ErrorCode::InvalidArgument,
                message: format!("decode request failed: {e}"),
                latest_route_epoch: shard_zero.latest_route_epoch(),
                owner_node_id: node_id,
                owner_addr: owner_addr.clone(),
            }),
        };
        if write_frame(&mut stream, &resp).is_err() {
            return;
        }
    }
}

fn read_exact_or_timeout(
    stream: &mut TcpStream,
    buf: &mut [u8],
    stopping: &AtomicBool,
) -> io::Result<bool> {
    let mut offset = 0usize;
    while offset < buf.len() {
        match stream.read(&mut buf[offset..]) {
            Ok(0) => return Ok(false),
            Ok(n) => offset += n,
            Err(ref e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut =>
            {
                if stopping.load(Ordering::Acquire) {
                    return Ok(false);
                }
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

fn write_frame(stream: &mut TcpStream, resp: &RpcResponse) -> io::Result<()> {
    let bytes = encode_response(resp)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "response too large"))?;
    stream.write_all(&len.to_le_bytes())?;
    stream.write_all(&bytes)?;
    stream.flush()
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
}
