//! Multi-lane `shinkansen` server, background worker coordination, and
//! `dbnode` UDP client.

pub mod bg_maintenance;
pub mod bg_worker;
pub mod client;
pub mod doorbell;
pub mod lane_completions;
pub mod lane_coord;
pub mod lane_ddl_drain;
pub mod lane_loop;
pub mod lane_ops;

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use cnode::wire::Anchor;
use laneio::{ArmedDoorbell, Ring};
use morze_cnode_client::CnodeClient;
use morze_logging::{LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE};
use morze_metrics::{MetricsRegistry, MetricsServer, MetricsServerConfig};
use reactor::{lane_mesh, wake_channel, BroadcastReceiver, WakeDoorbell};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::transport::Budget;

use crate::backend::{now_ms, DbFsBackend, DbStorageError};
use crate::backend_lfs::CnodeLeaseBackend;
use crate::config::DbnodeConfig;
use crate::lane::{
    BgJob, BgOffloadReq, LaneAuth, LaneControl, LaneState, BG_RING_CAP, METRIC_COUNTERS,
    METRIC_GAUGES, METRIC_HISTOGRAMS,
};
use crate::lane_fs::LaneLfsBridge;
use crate::leases::{HostLeaseManager, LeaseStatus, Shard0LeaseManager};
use crate::meta::RouteSnapshot;
use crate::meta_codec::{RootMetaPointer, ShardRecord, TableGroupRecord};
use crate::outbox::OutboxBatchItem;

use bg_maintenance::ServerBgResp;
use bg_worker::{spawn_bg_worker, BgExternalCmd, BgStats, BgWorkerArgs};
pub use client::DbnodeRpcClient;
use doorbell::{IncomingQueue, MorzedbRpcHandler};
use lane_coord::{LaneMsg, MAX_MESH_RETRY_PER_LANE};
use lane_loop::LaneReactor;

const SERVER_FRAME_SIZE: usize = 65_507;
const DEFAULT_MAX_INFLIGHT: usize = 64;
const DEFAULT_MTU: usize = 4096;
const MESH_RING_CAP: usize = 1024;
const CTRL_RING_CAP: usize = 256;
const OFFLOAD_RING_CAP: usize = 256;
const EXT_RING_CAP: usize = 1024;
const BG_OVERFLOW_CAP: usize = 1024;
const LANE_RING_SQ: u32 = 1024;
const LANE_RING_CQ: u32 = 2048;

/// Running multi-lane `dbnode` server backed by `shinkansen` UDP (`OP_MORZEDB_RPC`),
/// an `N x N` lock-free `LaneMeshHandle` steering mesh, and single-owner `dbnode-bg`.
pub struct DbnodeServer {
    node_id: u64,
    bind_addr: SocketAddr,
    metrics_addr: Option<SocketAddr>,
    metrics: Arc<MetricsRegistry>,
    bg_stats: Arc<BgStats>,
    ext_tx: SyncSender<BgExternalCmd>,
    bg_thread: thread::Thread,
    stop: Arc<AtomicBool>,
    doorbells: Vec<Arc<WakeDoorbell>>,
    lane_joins: Vec<JoinHandle<()>>,
    bg_join: Option<JoinHandle<()>>,
    host_lease: Option<HostLeaseManager>,
    host_lease_status: Arc<LeaseStatus>,
    metrics_server: Option<MetricsServer>,
    logger: Option<Arc<LoggerSystem>>,
}

impl DbnodeServer {
    /// Start a multi-lane `DbnodeServer` backed by any [`DbFsBackend`]
    /// (such as [`crate::InMemoryFsBackend`] in tests).
    ///
    /// Fails closed unless `cfg` supplies authentication credentials.
    pub fn start_with_backend(
        cfg: DbnodeConfig,
        backend: Arc<dyn DbFsBackend>,
        transport_auth_token: Option<Vec<u8>>,
    ) -> io::Result<Self> {
        let auth_factory = || {
            LaneAuth::from_config(&cfg).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
        };
        let _ = auth_factory()?;
        Self::start_inner(cfg, Some(backend), None, transport_auth_token, false)
    }

    /// Start a multi-lane `DbnodeServer` backed by `backend` with explicit opt-in
    /// permissive auth for local dev or non-auth tests.
    pub fn start_with_backend_allow_unauth(
        cfg: DbnodeConfig,
        backend: Arc<dyn DbFsBackend>,
        transport_auth_token: Option<Vec<u8>>,
    ) -> io::Result<Self> {
        Self::start_inner(cfg, Some(backend), None, transport_auth_token, true)
    }

    /// Start a multi-lane `DbnodeServer` connected to a real `cnode` + `lfsnode`
    /// cluster using `anchor` (inheriting `anchor.auth_token` if set).
    pub fn start_on_lfs(
        mut cfg: DbnodeConfig,
        anchor: Anchor,
        allow_unauthenticated: bool,
    ) -> io::Result<Self> {
        let transport_auth_token = anchor
            .auth_token
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(|t| t.as_bytes().to_vec());
        if cfg.auth_token.is_none() {
            cfg.auth_token = anchor.auth_token.clone().filter(|t| !t.is_empty());
        }
        if cfg.cluster_uuid == 0 {
            cfg.cluster_uuid = anchor.cluster_uuid;
        }
        if cfg.cnode_peers.is_empty() {
            let mut peers = Vec::with_capacity(anchor.peers.len());
            for p in &anchor.peers {
                let addr = p.addr.parse::<SocketAddr>().map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid cnode peer '{}': {e}", p.addr),
                    )
                })?;
                peers.push(addr);
            }
            cfg.cnode_peers = peers;
        }
        Self::start_inner(
            cfg,
            None,
            Some(anchor),
            transport_auth_token,
            allow_unauthenticated,
        )
    }

    fn start_inner(
        mut cfg: DbnodeConfig,
        backend: Option<Arc<dyn DbFsBackend>>,
        lfs_anchor: Option<Anchor>,
        transport_auth_token: Option<Vec<u8>>,
        allow_unauthenticated: bool,
    ) -> io::Result<Self> {
        cfg.validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        if !allow_unauthenticated && cfg.auth_token.is_none() && cfg.auth_tenants.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "authentication required: configure auth_token, auth_tenants, anchor auth_token, or --allow-unauthenticated",
            ));
        }

        let num_lanes = cfg.lanes.max(1);
        let cbpf_lanes = matches!(num_lanes, 1 | 2 | 4 | 8 | 16).then_some(num_lanes);

        let mut rings = Vec::with_capacity(num_lanes);
        let mut doorbells = Vec::with_capacity(num_lanes);
        let mut sessions = Vec::with_capacity(num_lanes);
        let mut queues = Vec::with_capacity(num_lanes);
        let mut bound_addr = cfg.bind_addr;

        for lane_idx in 0..num_lanes {
            let ring = Arc::new(Ring::new(LANE_RING_SQ, LANE_RING_CQ)?);
            let doorbell = Arc::new(WakeDoorbell::new()?);
            let bearer = BatchIoUring::bind_on_ring_reuseport(
                bound_addr,
                SERVER_FRAME_SIZE,
                Arc::clone(&ring),
                cbpf_lanes,
            )?;
            if lane_idx == 0 {
                bound_addr = bearer.local_addr();
                cfg.bind_addr = bound_addr;
            }
            let incoming = Arc::new(IncomingQueue::new());
            let mut session =
                Session::server(bearer, Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU));
            if cbpf_lanes.is_some() {
                session.set_lane_steering(lane_idx, num_lanes);
            }
            let mut limits = shinkansen::config::Limits::default();
            limits.max_tracked_peers = cfg.max_connections.max(1);
            session.set_limits(limits);
            session.set_auth_token(transport_auth_token.clone());
            session.add_handler(Box::new(MorzedbRpcHandler {
                queue: Arc::clone(&incoming),
                max_queued: (cfg.ingress_channel_cap / num_lanes).max(1),
            }));
            rings.push(ring);
            doorbells.push(doorbell);
            sessions.push(session);
            queues.push(incoming);
        }

        let host_lease = if let Some(ref anchor) = lfs_anchor {
            let lb = CnodeLeaseBackend::from_anchor(anchor)
                .map_err(|e| io::Error::other(e.to_string()))?;
            HostLeaseManager::start(
                cfg.tenant_id.clone(),
                cfg.node_id,
                cfg.lease_ttl_ms,
                lb,
            )
        } else {
            let b = backend
                .as_ref()
                .ok_or_else(|| io::Error::other("missing backend and anchor"))?;
            HostLeaseManager::start(
                cfg.tenant_id.clone(),
                cfg.node_id,
                cfg.lease_ttl_ms,
                Arc::clone(b),
            )
        }
        .map_err(|e| io::Error::other(e.to_string()))?;
        let host_lease_status = Arc::clone(host_lease.status());
        let shard0_lease = if let Some(ref anchor) = lfs_anchor {
            CnodeLeaseBackend::from_anchor(anchor).ok().and_then(|lb| {
                Shard0LeaseManager::start(
                    cfg.tenant_id.clone(),
                    cfg.node_id,
                    cfg.lease_ttl_ms,
                    lb,
                )
                .ok()
            })
        } else if let Some(ref b) = backend {
            Shard0LeaseManager::start(
                cfg.tenant_id.clone(),
                cfg.node_id,
                cfg.lease_ttl_ms,
                Arc::clone(b),
            )
            .ok()
        } else {
            None
        };

        let initial_map = if let Some(ref anchor) = lfs_anchor {
            let mut cnode = CnodeClient::from_anchor(anchor)
                .map_err(|e| io::Error::other(e.to_string()))?;
            Some(cnode.get_map(0).map_err(|e| io::Error::other(e.to_string()))?)
        } else {
            None
        };

        // Build N x N lock-free steering mesh using standard reactor primitives.
        let mesh_handles = lane_mesh::<LaneMsg>(
            num_lanes,
            MESH_RING_CAP,
            MAX_MESH_RETRY_PER_LANE,
            &doorbells,
        );

        // Per-lane doorbell-paired SPSC channels to/from dbnode-bg.
        let bg_doorbell = Arc::new(WakeDoorbell::new()?);
        let mut bg_job_txs = Vec::with_capacity(num_lanes);
        let mut bg_job_rxs = Vec::with_capacity(num_lanes);
        let mut offload_req_txs = Vec::with_capacity(num_lanes);
        let mut offload_req_rxs = Vec::with_capacity(num_lanes);
        let mut offload_resp_txs = Vec::with_capacity(num_lanes);
        let mut offload_resp_rxs = Vec::with_capacity(num_lanes);
        let mut ctrl_txs = Vec::with_capacity(num_lanes);
        let mut ctrl_rxs = Vec::with_capacity(num_lanes);
        for lane_db in &doorbells {
            let (jt, jr) =
                wake_channel::<BgJob>(BG_RING_CAP, BG_OVERFLOW_CAP, Arc::clone(&bg_doorbell));
            let (ort, orr) = wake_channel::<BgOffloadReq>(
                OFFLOAD_RING_CAP,
                BG_OVERFLOW_CAP,
                Arc::clone(&bg_doorbell),
            );
            let (opt, opr) = wake_channel::<ServerBgResp>(
                OFFLOAD_RING_CAP,
                BG_OVERFLOW_CAP,
                Arc::clone(lane_db),
            );
            let (ct, cr) =
                wake_channel::<LaneControl>(CTRL_RING_CAP, BG_OVERFLOW_CAP, Arc::clone(lane_db));
            bg_job_txs.push(jt);
            bg_job_rxs.push(jr);
            offload_req_txs.push(ort);
            offload_req_rxs.push(orr);
            offload_resp_txs.push(opt);
            offload_resp_rxs.push(opr);
            ctrl_txs.push(ct);
            ctrl_rxs.push(cr);
        }
        let (ext_tx, ext_rx) = mpsc::sync_channel::<BgExternalCmd>(EXT_RING_CAP);
        let (startup_tx, startup_rx) =
            mpsc::sync_channel::<Result<(Arc<RouteSnapshot>, Vec<BroadcastReceiver<Arc<RouteSnapshot>>>), String>>(1);

        let log_level = LogLevel::parse_level(&cfg.log_level).unwrap_or(LogLevel::Info);
        let log_output = match cfg.log_file.clone() {
            Some(path) => LogOutput::File(path),
            None => LogOutput::Stderr,
        };
        let (logger_sys, mut all_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: num_lanes + 1,
            level: log_level,
            output: log_output,
            ..LoggerConfig::default()
        })?;
        let logger = Arc::new(logger_sys);
        let mut lifecycle_log = all_loggers
            .pop()
            .ok_or_else(|| io::Error::other("missing lifecycle logger"))?;

        let metrics = Arc::new(MetricsRegistry::new(
            "dbnode",
            METRIC_COUNTERS,
            METRIC_GAUGES,
            METRIC_HISTOGRAMS,
            num_lanes,
        ));
        let (metrics_addr, mut metrics_server) = if let Some(mbind) = cfg.metrics_bind {
            let mut mcfg = MetricsServerConfig::new(mbind);
            mcfg.default_per_lane = cfg.metrics_per_lane;
            mcfg.log_control = Some(logger.control());
            mcfg.debug_auth_token = cfg.auth_token.clone();
            let srv = MetricsServer::start(Arc::clone(&metrics), mcfg)?;
            let addr = srv.local_addr();
            (Some(addr), Some(srv))
        } else {
            (None, None)
        };

        let stop = Arc::new(AtomicBool::new(false));
        let bg_stats = Arc::new(BgStats::default());
        let bg_join = spawn_bg_worker(BgWorkerArgs {
            cfg: cfg.clone(),
            transport_auth_token: transport_auth_token.clone(),
            lfs_anchor: lfs_anchor.clone(),
            backend: backend.clone(),
            host_lease_status: Arc::clone(&host_lease_status),
            shard0_lease,
            bg_job_rxs,
            offload_rxs: offload_req_rxs,
            offload_txs: offload_resp_txs,
            ctrl_txs,
            lane_doorbells: doorbells.clone(),
            ext_rx,
            startup_tx,
            stats: Arc::clone(&bg_stats),
            stop: Arc::clone(&stop),
        })?;
        let bg_thread = bg_join.thread().clone();

        let (initial_routes, routes_rxs) = match startup_rx.recv() {
            Ok(Ok(pair)) => pair,
            Ok(Err(err)) => {
                stop.store(true, Ordering::Release);
                bg_thread.unpark();
                let _ = bg_join.join();
                let mut hl = host_lease;
                hl.shutdown();
                if let Some(mut srv) = metrics_server.take() {
                    srv.shutdown();
                }
                if let Ok(mut sys) = Arc::try_unwrap(logger) {
                    sys.shutdown();
                }
                return Err(io::Error::other(err));
            }
            Err(_) => {
                stop.store(true, Ordering::Release);
                bg_thread.unpark();
                let _ = bg_join.join();
                let mut hl = host_lease;
                hl.shutdown();
                if let Some(mut srv) = metrics_server.take() {
                    srv.shutdown();
                }
                if let Ok(mut sys) = Arc::try_unwrap(logger) {
                    sys.shutdown();
                }
                return Err(io::Error::other("dbnode-bg startup channel closed unexpectedly"));
            }
        };

        let started_at_ms = now_ms();
        let mut lane_joins = Vec::with_capacity(num_lanes);

        let mut ring_iter = rings.into_iter();
        let mut sess_iter = sessions.into_iter();
        let mut queue_iter = queues.into_iter();
        let mut mesh_iter = mesh_handles.into_iter();
        let mut bg_job_tx_iter = bg_job_txs.into_iter();
        let mut offload_req_tx_iter = offload_req_txs.into_iter();
        let mut offload_resp_rx_iter = offload_resp_rxs.into_iter();
        let mut ctrl_rx_iter = ctrl_rxs.into_iter();
        let mut routes_rx_iter = routes_rxs.into_iter();
        let mut log_iter = all_loggers.into_iter();
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<(), String>>(num_lanes);

        for lane_idx in 0..num_lanes {
            let ring = ring_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane ring"))?;
            let session = sess_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane session"))?;
            let incoming = queue_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane queue"))?;
            let mesh = mesh_iter
                .next()
                .ok_or_else(|| io::Error::other("missing mesh handle"))?;
            let bg_tx = bg_job_tx_iter
                .next()
                .ok_or_else(|| io::Error::other("missing bg_tx"))?;
            let offload_tx = offload_req_tx_iter
                .next()
                .ok_or_else(|| io::Error::other("missing offload_tx"))?;
            let offload_rx = offload_resp_rx_iter
                .next()
                .ok_or_else(|| io::Error::other("missing offload_rx"))?;
            let ctrl_rx = ctrl_rx_iter
                .next()
                .ok_or_else(|| io::Error::other("missing ctrl_rx"))?;
            let routes_rx = routes_rx_iter
                .next()
                .ok_or_else(|| io::Error::other("missing routes_rx"))?;
            let lane_log = log_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane logger"))?;

            let lane_cfg = cfg.clone();
            let lane_auth = if allow_unauthenticated
                && lane_cfg.auth_token.is_none()
                && lane_cfg.auth_tenants.is_empty()
            {
                LaneAuth::allow_all_for_dev(lane_cfg.tenant_id.clone())
            } else {
                LaneAuth::from_config(&lane_cfg)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?
            };
            let lane_routes = Arc::clone(&initial_routes);
            let lane_backend = backend.clone();
            let lane_host_lease = Arc::clone(&host_lease_status);
            let lane_metrics_state = metrics.lane_writer(lane_idx);
            let lane_metrics_flush = metrics.lane_writer(lane_idx);
            let doorbell = Arc::clone(&doorbells[lane_idx]);
            let lane_stop = Arc::clone(&stop);
            let lane_anchor = lfs_anchor.clone();
            let lane_map = initial_map.clone();
            let lane_init_tx = init_tx.clone();

            let join = thread::Builder::new()
                .name(format!("dbnode-lane-{lane_idx}"))
                .spawn(move || {
                    let mut lane_state = LaneState::new_for_server(
                        lane_idx,
                        num_lanes,
                        lane_cfg.clone(),
                        lane_auth,
                        lane_routes,
                        lane_backend,
                        lane_host_lease,
                        bg_tx,
                        started_at_ms,
                    )
                    .with_metrics(lane_metrics_state)
                    .with_logger(lane_log);

                    if let (Some(anchor), Some(map)) = (lane_anchor, lane_map) {
                        match LaneLfsBridge::on_ring(
                            lane_cfg.tenant_id.clone(),
                            &anchor,
                            map,
                            Arc::clone(&ring),
                            lane_cfg.max_wal_seg_bytes,
                            lane_cfg.max_wal_seg_extents,
                        ) {
                            Ok(bridge) => {
                                lane_state = lane_state.with_lfs_bridge(
                                    bridge.with_timeout_ms(lane_cfg.reply_timeout_ms.max(100)),
                                );
                            }
                            Err(e) => {
                                let _ = lane_init_tx.send(Err(format!(
                                    "lane {lane_idx} LaneLfsBridge init failed: {e}"
                                )));
                                return;
                            }
                        }
                    }
                    let _ = lane_init_tx.send(Ok(()));

                    let wake = ArmedDoorbell::new(
                        doorbell,
                        Arc::clone(&ring),
                        lane_loop::WAKE_USER_DATA,
                        lane_loop::WAKE_CANCEL_USER_DATA,
                    );
                    let mut reactor = LaneReactor {
                        lane: lane_state,
                        ring,
                        wake,
                        session,
                        incoming,
                        drain_buf: Vec::new(),
                        events: Vec::new(),
                        mesh,
                        mesh_buf: Vec::new(),
                        routes_rx,
                        offload_tx,
                        offload_rx,
                        ctrl_rx,
                        metrics_writer: lane_metrics_flush,
                        next_id: 1,
                        pending_fwd: std::collections::HashMap::new(),
                        pending_bg: std::collections::HashMap::new(),
                        open_in_flight: std::collections::HashSet::new(),
                        waiting_open: std::collections::HashMap::new(),
                        ddl_coords: std::collections::HashMap::new(),
                        drain_coords: std::collections::HashMap::new(),
                        local_drains: std::collections::HashMap::new(),
                        pending_wal_commits: std::collections::HashMap::new(),
                        wal_op_to_commit: std::collections::HashMap::new(),
                        pending_ddl_wals: std::collections::HashMap::new(),
                        wal_frames_scratch: Vec::new(),
                        wal_done_scratch: Vec::new(),
                        query_fibers: Vec::new(),
                        dml_fibers: Vec::new(),
                        evicted_peers_scratch: Vec::new(),
                        last_metrics_flush: std::time::Instant::now(),
                        last_reap_ms: started_at_ms,
                    };
                    reactor.run(&lane_stop);
                })?;
            lane_joins.push(join);
        }
        drop(init_tx);
        for _ in 0..num_lanes {
            match init_rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    stop.store(true, Ordering::Release);
                    for db in &doorbells {
                        db.wake_if_sleeping();
                    }
                    bg_thread.unpark();
                    for j in lane_joins.drain(..) {
                        let _ = j.join();
                    }
                    let _ = bg_join.join();
                    let mut hl = host_lease;
                    hl.shutdown();
                    if let Some(mut srv) = metrics_server.take() {
                        srv.shutdown();
                    }
                    if let Ok(mut sys) = Arc::try_unwrap(logger) {
                        sys.shutdown();
                    }
                    return Err(io::Error::other(err));
                }
                Err(_) => {
                    stop.store(true, Ordering::Release);
                    for db in &doorbells {
                        db.wake_if_sleeping();
                    }
                    bg_thread.unpark();
                    for j in lane_joins.drain(..) {
                        let _ = j.join();
                    }
                    let _ = bg_join.join();
                    let mut hl = host_lease;
                    hl.shutdown();
                    if let Some(mut srv) = metrics_server.take() {
                        srv.shutdown();
                    }
                    if let Ok(mut sys) = Arc::try_unwrap(logger) {
                        sys.shutdown();
                    }
                    return Err(io::Error::other("lane startup channel closed unexpectedly"));
                }
            }
        }

        metrics.set_ready(true);
        lifecycle_log.info(
            now_ms().saturating_mul(1000),
            TAG_LIFECYCLE,
            0,
            0,
            cfg.node_id as i64,
            0,
            "dbnode started",
        );

        Ok(Self {
            node_id: cfg.node_id,
            bind_addr: bound_addr,
            metrics_addr,
            metrics,
            bg_stats,
            ext_tx,
            bg_thread,
            stop,
            doorbells,
            lane_joins,
            bg_join: Some(bg_join),
            host_lease: Some(host_lease),
            host_lease_status,
            metrics_server,
            logger: Some(logger),
        })
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn bind_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    pub fn metrics(&self) -> &Arc<MetricsRegistry> {
        &self.metrics
    }

    pub fn bg_stats(&self) -> &Arc<BgStats> {
        &self.bg_stats
    }

    pub fn host_lease_status(&self) -> &Arc<LeaseStatus> {
        &self.host_lease_status
    }

    /// Register a table group on `dbnode-bg` and broadcast the updated `RouteSnapshot`.
    pub fn register_table_group(
        &self,
        group_name: &str,
        shard_strategy: &str,
        shard_key_expr: &str,
        created_at_ms: u64,
    ) -> Result<TableGroupRecord, DbStorageError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.ext_tx
            .send(BgExternalCmd::RegisterTableGroup {
                group_name: group_name.to_string(),
                shard_strategy: shard_strategy.to_string(),
                shard_key_expr: shard_key_expr.to_string(),
                created_at_ms,
                reply: tx,
            })
            .map_err(|_| DbStorageError::Io("dbnode-bg channel closed".to_string()))?;
        self.bg_thread.unpark();
        rx.recv()
            .map_err(|_| DbStorageError::Io("dbnode-bg reply channel closed".to_string()))?
    }

    /// Create a shard record on `dbnode-bg` and broadcast the updated `RouteSnapshot`.
    #[allow(clippy::too_many_arguments)]
    pub fn create_shard(
        &self,
        shard_id: u64,
        group_id: u64,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        owner_node_id: u64,
        owner_addr: String,
        owner_lane: u16,
        host_lease_epoch: u64,
    ) -> Result<ShardRecord, DbStorageError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.ext_tx
            .send(BgExternalCmd::CreateShard {
                shard_id,
                group_id,
                low_key,
                high_key,
                owner_node_id,
                owner_addr,
                owner_lane,
                host_lease_epoch,
                reply: tx,
            })
            .map_err(|_| DbStorageError::Io("dbnode-bg channel closed".to_string()))?;
        self.bg_thread.unpark();
        rx.recv()
            .map_err(|_| DbStorageError::Io("dbnode-bg reply channel closed".to_string()))?
    }

    /// Reassign shard ownership on `dbnode-bg` and broadcast the updated `RouteSnapshot`.
    pub fn reassign_shard_owner(
        &self,
        shard_id: u64,
        owner_node_id: u64,
        owner_addr: String,
        owner_lane: u16,
        host_lease_epoch: u64,
    ) -> Result<ShardRecord, DbStorageError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.ext_tx
            .send(BgExternalCmd::ReassignShardOwner {
                shard_id,
                owner_node_id,
                owner_addr,
                owner_lane,
                host_lease_epoch,
                reply: tx,
            })
            .map_err(|_| DbStorageError::Io("dbnode-bg channel closed".to_string()))?;
        self.bg_thread.unpark();
        rx.recv()
            .map_err(|_| DbStorageError::Io("dbnode-bg reply channel closed".to_string()))?
    }

    /// Durably save `ShardZero`'s snapshot on `dbnode-bg` and broadcast routes.
    pub fn save_shard0_durable(&self) -> Result<(RootMetaPointer, Option<String>), DbStorageError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.ext_tx
            .send(BgExternalCmd::SaveShard0Durable { reply: tx })
            .map_err(|_| DbStorageError::Io("dbnode-bg channel closed".to_string()))?;
        self.bg_thread.unpark();
        rx.recv()
            .map_err(|_| DbStorageError::Io("dbnode-bg reply channel closed".to_string()))?
    }

    /// Fetch the latest `RouteSnapshot` from `dbnode-bg`.
    pub fn route_snapshot(&self) -> Arc<RouteSnapshot> {
        let (tx, rx) = mpsc::sync_channel(1);
        if self
            .ext_tx
            .send(BgExternalCmd::RouteSnapshot { reply: tx })
            .is_err()
        {
            return Arc::new(RouteSnapshot::default());
        }
        self.bg_thread.unpark();
        rx.recv()
            .unwrap_or_else(|_| Arc::new(RouteSnapshot::default()))
    }

    /// List directory entries via `dbnode-bg`'s exclusively owned backend.
    pub fn readdir_names(&self, path: &str) -> Result<Vec<String>, DbStorageError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.ext_tx
            .send(BgExternalCmd::ReaddirNames {
                path: path.to_string(),
                reply: tx,
            })
            .map_err(|_| DbStorageError::Io("dbnode-bg channel closed".to_string()))?;
        self.bg_thread.unpark();
        rx.recv()
            .map_err(|_| DbStorageError::Io("dbnode-bg reply channel closed".to_string()))?
    }

    /// Enqueue a cross-shard outbox item onto `dbnode-bg`'s `OutboxDrainer`.
    pub fn enqueue_outbox(
        &self,
        source_shard_id: u64,
        target_shard_id: u64,
        item: OutboxBatchItem,
    ) -> bool {
        let ok = self
            .ext_tx
            .try_send(BgExternalCmd::EnqueueOutbox {
                source_shard_id,
                target_shard_id,
                item,
            })
            .is_ok();
        if ok {
            self.bg_thread.unpark();
        }
        ok
    }

    /// Register a temporary pin on `dbnode-bg`.
    pub fn enqueue_temp_pin(&self, target_hash: Vec<u8>, ttl_ms: u64) -> bool {
        let ok = self
            .ext_tx
            .try_send(BgExternalCmd::TempPin {
                target_hash,
                ttl_ms,
            })
            .is_ok();
        if ok {
            self.bg_thread.unpark();
        }
        ok
    }

    /// Stop all lane reactors, background worker, metrics server, and lease threads.
    pub fn shutdown(&mut self) {
        self.metrics.set_ready(false);
        self.stop.store(true, Ordering::Release);
        for db in &self.doorbells {
            db.wake_if_sleeping();
        }
        self.bg_thread.unpark();
        for join in self.lane_joins.drain(..) {
            let _ = join.join();
        }
        if let Some(join) = self.bg_join.take() {
            let _ = join.join();
        }
        if let Some(mut lease) = self.host_lease.take() {
            lease.shutdown();
        }
        if let Some(mut srv) = self.metrics_server.take() {
            srv.shutdown();
        }
        if let Some(logger) = self.logger.take() {
            if let Ok(mut sys) = Arc::try_unwrap(logger) {
                sys.shutdown();
            }
        }
    }
}

impl Drop for DbnodeServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}
