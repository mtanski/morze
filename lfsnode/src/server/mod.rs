//! Thread-per-core multi-lane `lfsnode` metadata server.
//!
//! Each lane thread (`lfsnode-lane-{0..N-1}`) owns a single `Arc<laneio::Ring>`
//! shared by its inbound `shinkansen::Session<BatchIoUring>`, outbound
//! `AsyncCnodeClient`, outbound `AsyncSnodeClient`, and `eventfd` wakeup
//! doorbell. Cross-lane requests forward over an `N x N` lock-free SPSC mesh
//! (`reactor::lane_mesh`), and one background `lfsnode-{id}-ctrl` thread handles
//! `cnode` registration, resilient TTL-aware shard lease renewal, optional
//! standby following, and background LSM compaction.

pub mod control;
pub mod dedupe;
pub mod fibers;
pub mod lane;
mod lane_dispatch;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Instant;

use cnode::wire::Anchor;
use laneio::{ArmedDoorbell, Ring};
use morze_cnode_client::fiber_client::AsyncCnodeClient;
use morze_logging::{
    LaneLogger, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE,
};
use morze_snode_client::AsyncSnodeClient;
use reactor::{lane_mesh, wake_channel, WakeDoorbell};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::transport::Budget;

use crate::cnode_coord::CnodeCoordClient;
use crate::metrics::{MetricsRegistry, RunningMetricsServer};
use crate::snode_store::SnodeShardStore;
use crate::traits::CoordClient;
use crate::wire::{ALL_LFS_FS_OPS, OP_LFS_STATUS};

use control::{spawn_control_thread, try_register, ControlCmd, ControlEvent, ControlSpawnArgs};
use dedupe::DedupeCache;
use lane::{now_ms, ForwardedMsg, LaneState, LocalQueue, QueueHandler};

const SERVER_FRAME_SIZE: usize = 65_507;
const DEFAULT_MAX_INFLIGHT: usize = 64;
const DEFAULT_MTU: usize = 4096;
const FWD_RING_CAP: usize = 1024;
const MAX_PENDING_FWD_OUT: usize = 4096;
const CTRL_RING_CAP: usize = 256;
const CTRL_CMD_OVERFLOW_CAP: usize = 4096;
const CTRL_EVT_OVERFLOW_CAP: usize = 4096;
const DEDUPE_CACHE_CAP: usize = 65_536;
const DEFAULT_LEASE_TTL_MS: u64 = 30_000;
const LANE_RING_SQ: u32 = 1024;
const LANE_RING_CQ: u32 = 2048;

/// Default WAL offset threshold (bytes) at which a lane triggers a shard checkpoint.
pub const DEFAULT_WAL_CHECKPOINT_BYTES: u64 = 4 * 1024 * 1024;

/// Default maximum number of clean inodes kept in RAM per shard when LSM is enabled.
pub const DEFAULT_MAX_CACHED_INODES: usize = 1_000_000;

/// Configuration for spawning an [`LfsServer`].
#[derive(Debug, Clone)]
pub struct LfsConfig {
    pub id: u64,
    pub anchor: Anchor,
    pub bind: SocketAddr,
    pub lease_ttl_ms: u64,
    pub lanes: usize,
    pub follow_shards: bool,
    pub use_lsm: bool,
    pub max_cached_inodes: Option<usize>,
    pub auto_split: bool,
    pub wal_checkpoint_bytes: u64,
    pub merge_timeout_ms: u64,
    pub metrics_bind: Option<SocketAddr>,
    pub metrics_per_lane: bool,
    pub log_level: LogLevel,
    pub log_file: Option<PathBuf>,
}

impl LfsConfig {
    pub fn new(id: u64, anchor: Anchor, bind: SocketAddr) -> Self {
        Self {
            id,
            anchor,
            bind,
            lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
            lanes: 1,
            follow_shards: false,
            use_lsm: true,
            max_cached_inodes: None,
            auto_split: false,
            wal_checkpoint_bytes: DEFAULT_WAL_CHECKPOINT_BYTES,
            merge_timeout_ms: crate::shard_table::DEFAULT_MERGE_TIMEOUT_MS,
            metrics_bind: None,
            metrics_per_lane: false,
            log_level: LogLevel::Info,
            log_file: None,
        }
    }

    pub fn with_lanes(mut self, lanes: usize) -> Self {
        self.lanes = lanes.max(1);
        self
    }

    pub fn with_follow_shards(mut self, follow: bool) -> Self {
        self.follow_shards = follow;
        self
    }

    pub fn with_use_lsm(mut self, use_lsm: bool) -> Self {
        self.use_lsm = use_lsm;
        self
    }

    pub fn with_max_cached_inodes(mut self, cap: Option<usize>) -> Self {
        self.max_cached_inodes = cap;
        self
    }

    pub fn with_auto_split(mut self, auto_split: bool) -> Self {
        self.auto_split = auto_split;
        self
    }

    pub fn with_wal_checkpoint_bytes(mut self, bytes: u64) -> Self {
        self.wal_checkpoint_bytes = bytes;
        self
    }

    pub fn with_merge_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.merge_timeout_ms = timeout_ms;
        self
    }

    pub fn with_metrics_bind(mut self, addr: SocketAddr) -> Self {
        self.metrics_bind = Some(addr);
        self
    }

    pub fn with_metrics_per_lane(mut self, per_lane: bool) -> Self {
        self.metrics_per_lane = per_lane;
        self
    }

    pub fn with_log_level(mut self, level: LogLevel) -> Self {
        self.log_level = level;
        self
    }

    pub fn with_log_file(mut self, path: Option<PathBuf>) -> Self {
        self.log_file = path;
        self
    }
}

/// Handle to a running multi-lane [`LfsServer`].
pub struct LfsHandle {
    id: u64,
    lane_addrs: Vec<SocketAddr>,
    metrics_addr: Option<SocketAddr>,
    metrics: Arc<MetricsRegistry>,
    stop: Arc<AtomicBool>,
    doorbells: Vec<Arc<WakeDoorbell>>,
    joins: Vec<JoinHandle<()>>,
    ctrl_join: Option<JoinHandle<()>>,
    metrics_server: Option<RunningMetricsServer>,
    lifecycle_log: Option<LaneLogger>,
    logger: Option<Arc<LoggerSystem>>,
}

impl LfsHandle {
    /// Primary UDP address (lane 0).
    pub fn addr(&self) -> SocketAddr {
        self.lane_addrs[0]
    }

    /// All lane UDP addresses in lane-index order (`0..lanes`).
    pub fn lane_addrs(&self) -> &[SocketAddr] {
        &self.lane_addrs
    }

    /// Optional Prometheus `/metrics` HTTP bind address.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    /// Shared lock-free metrics registry.
    pub fn metrics(&self) -> &Arc<MetricsRegistry> {
        &self.metrics
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        for db in &self.doorbells {
            db.wake_if_sleeping();
        }
    }

    pub fn join(&mut self) {
        self.metrics.inner().set_ready(false);
        self.stop();
        if let Some(log) = self.lifecycle_log.as_mut() {
            log.info(
                now_ms().saturating_mul(1000),
                TAG_LIFECYCLE,
                0,
                0,
                self.id as i64,
                0,
                "lfsnode stopping",
            );
        }
        for handle in self.joins.drain(..) {
            let _ = handle.join();
        }
        if let Some(ctrl) = self.ctrl_join.take() {
            let _ = ctrl.join();
        }
        if let Some(mut srv) = self.metrics_server.take() {
            srv.shutdown();
        }
        self.lifecycle_log.take();
        if let Some(logger) = self.logger.take() {
            if let Ok(mut sys) = Arc::try_unwrap(logger) {
                sys.shutdown();
            }
        }
    }
}

impl Drop for LfsHandle {
    fn drop(&mut self) {
        self.join();
    }
}

/// Multi-lane `lfsnode` metadata server builder/runner.
pub struct LfsServer {
    config: LfsConfig,
}

impl LfsServer {
    pub fn new(config: LfsConfig) -> io::Result<Self> {
        Ok(Self { config })
    }

    /// Spawn `config.lanes` non-blocking lane threads (`lfsnode-lane-{0..N-1}`),
    /// an `N x N` lock-free SPSC forwarding mesh (`reactor::lane_mesh`), and one
    /// background control thread (`lfsnode-{id}-ctrl`).
    pub fn spawn(config: LfsConfig) -> io::Result<LfsHandle> {
        let num_lanes = config.lanes.max(1);
        let auth_token_str = config.anchor.auth_token.clone().filter(|t| !t.is_empty());
        let auth_token_bytes = auth_token_str.as_deref().map(|t| t.as_bytes().to_vec());
        let cnode_peers: Vec<SocketAddr> = config
            .anchor
            .peers
            .iter()
            .map(|p| {
                p.addr
                    .parse::<SocketAddr>()
                    .map_err(|e| io::Error::other(format!("invalid cnode peer {}: {e}", p.addr)))
            })
            .collect::<io::Result<Vec<_>>>()?;
        if cnode_peers.is_empty() {
            return Err(io::Error::other("anchor contains no cnode peers"));
        }

        let mut rings = Vec::with_capacity(num_lanes);
        let mut doorbells = Vec::with_capacity(num_lanes);
        let mut sessions = Vec::with_capacity(num_lanes);
        let mut queues = Vec::with_capacity(num_lanes);
        let mut lane_addrs = Vec::with_capacity(num_lanes);

        for lane_id in 0..num_lanes {
            let ring = Arc::new(Ring::new(LANE_RING_SQ, LANE_RING_CQ)?);
            let doorbell = Arc::new(WakeDoorbell::new()?);
            let bind_addr = if lane_id == 0 {
                config.bind
            } else {
                SocketAddr::new(config.bind.ip(), 0)
            };
            let bearer = BatchIoUring::bind_on_ring(bind_addr, SERVER_FRAME_SIZE, Arc::clone(&ring))?;
            let local_addr = bearer.local_addr();
            lane_addrs.push(local_addr);

            let incoming = Arc::new(LocalQueue::new());
            let mut session =
                Session::server(bearer, Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU));
            session.set_auth_token(auth_token_bytes.clone());
            session.add_handler(Box::new(QueueHandler {
                op: OP_LFS_STATUS,
                name: "lfs_status",
                queue: Arc::clone(&incoming),
            }));
            for &(op, name) in ALL_LFS_FS_OPS {
                session.add_handler(Box::new(QueueHandler {
                    op,
                    name,
                    queue: Arc::clone(&incoming),
                }));
            }
            rings.push(ring);
            doorbells.push(doorbell);
            sessions.push(session);
            queues.push(incoming);
        }

        // Build N x N lock-free SPSC forwarding mesh.
        let mesh_handles =
            lane_mesh::<ForwardedMsg>(num_lanes, FWD_RING_CAP, MAX_PENDING_FWD_OUT, &doorbells);

        // Per-lane doorbell-paired SPSC channels to the background control thread.
        let ctrl_doorbell = Arc::new(WakeDoorbell::new()?);
        let mut ctrl_cmd_txs = Vec::with_capacity(num_lanes);
        let mut ctrl_cmd_rxs = Vec::with_capacity(num_lanes);
        let mut ctrl_evt_txs = Vec::with_capacity(num_lanes);
        let mut ctrl_evt_rxs = Vec::with_capacity(num_lanes);
        for db in &doorbells {
            let (cmd_tx, cmd_rx) = wake_channel::<ControlCmd>(
                CTRL_RING_CAP,
                CTRL_CMD_OVERFLOW_CAP,
                Arc::clone(&ctrl_doorbell),
            );
            let (evt_tx, evt_rx) =
                wake_channel::<ControlEvent>(CTRL_RING_CAP, CTRL_EVT_OVERFLOW_CAP, Arc::clone(db));
            ctrl_cmd_txs.push(cmd_tx);
            ctrl_cmd_rxs.push(cmd_rx);
            ctrl_evt_txs.push(evt_tx);
            ctrl_evt_rxs.push(evt_rx);
        }

        let ctrl_coord = CnodeCoordClient::from_anchor(&config.anchor)
            .map_err(|e| io::Error::other(e.to_string()))?;
        let registered = try_register(&ctrl_coord, config.id, &lane_addrs);
        let initial_map = ctrl_coord.get_map().ok();
        let last_epoch_init = initial_map.as_ref().map(|m| m.map_epoch).unwrap_or(0);

        let ctrl_store = if config.follow_shards || config.use_lsm {
            Some(
                SnodeShardStore::from_anchor(&config.anchor)
                    .map_err(|e| io::Error::other(e.to_string()))?,
            )
        } else {
            None
        };

        let log_output = match config.log_file.clone() {
            Some(path) => LogOutput::File(path),
            None => LogOutput::Stderr,
        };
        // num_lanes lane loggers + 1 control logger + 1 lifecycle logger
        let (logger_sys, mut all_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: num_lanes + 2,
            level: config.log_level,
            output: log_output,
            ..LoggerConfig::default()
        })?;
        let logger = Arc::new(logger_sys);
        let mut lifecycle_log = all_loggers
            .pop()
            .ok_or_else(|| io::Error::other("missing lifecycle logger"))?;
        let ctrl_log = all_loggers
            .pop()
            .ok_or_else(|| io::Error::other("missing control logger"))?;

        let stop = Arc::new(AtomicBool::new(false));
        let ctrl_join = spawn_control_thread(ControlSpawnArgs {
            node_id: config.id,
            num_lanes,
            lane_addrs: lane_addrs.clone(),
            lease_ttl_ms: config.lease_ttl_ms,
            follow_shards: config.follow_shards,
            registered,
            last_epoch_init,
            ctrl_coord,
            ctrl_store,
            ctrl_cmd_rxs,
            ctrl_evt_txs,
            logger: ctrl_log,
            stop: Arc::clone(&stop),
        })?;

        let metrics = Arc::new(MetricsRegistry::new(num_lanes));
        let (metrics_addr, metrics_server) = if let Some(bind) = config.metrics_bind {
            let log_control = Some(logger.control());
            let log_for_dump = Arc::clone(&logger);
            let debug_logs_fn = Arc::new(move |limit: usize, format: LogFormat| {
                log_for_dump.dump_flight_recorder(limit, format)
            });
            let srv = RunningMetricsServer::start(
                bind,
                Arc::clone(&metrics),
                config.metrics_per_lane,
                log_control,
                Some(debug_logs_fn),
                auth_token_str.clone(),
            )?;
            let addr = srv.local_addr();
            (Some(addr), Some(srv))
        } else {
            (None, None)
        };

        let mut joins = Vec::with_capacity(num_lanes);
        let seed_ms = now_ms();

        let mut mesh_iter = mesh_handles.into_iter();
        let mut cmd_tx_iter = ctrl_cmd_txs.into_iter();
        let mut evt_rx_iter = ctrl_evt_rxs.into_iter();
        let mut sess_iter = sessions.into_iter();
        let mut queue_iter = queues.into_iter();
        let mut ring_iter = rings.into_iter();
        let mut lane_log_iter = all_loggers.into_iter();

        for lane_id in 0..num_lanes {
            let local_addr = lane_addrs[lane_id];
            let ring = ring_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane ring"))?;
            let doorbell = Arc::clone(&doorbells[lane_id]);
            let session = sess_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane session"))?;
            let incoming = queue_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane incoming queue"))?;
            let mesh = mesh_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane mesh handle"))?;
            let ctrl_tx = cmd_tx_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane ctrl_tx"))?;
            let ctrl_rx = evt_rx_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane ctrl_rx"))?;
            let lane_log = lane_log_iter
                .next()
                .ok_or_else(|| io::Error::other("missing lane logger"))?;

            let cnode_async = AsyncCnodeClient::on_ring(Arc::clone(&ring), cnode_peers.clone())
                .map_err(|e| io::Error::other(e.to_string()))?
                .with_auth_token(auth_token_str.clone())
                .with_timeout_ms(1_500);
            let snode_map = initial_map
                .clone()
                .ok_or_else(|| io::Error::other("failed to fetch initial cluster map from cnode"))?;
            let snode_async = AsyncSnodeClient::from_map_on_ring(snode_map, Arc::clone(&ring))
                .with_auth_token(auth_token_str.clone())
                .with_timeout_ms(1_500);

            let stop_clone = Arc::clone(&stop);
            let node_id = config.id;
            let lease_ttl_ms = config.lease_ttl_ms;
            let use_lsm = config.use_lsm;
            let max_cached_inodes = config.max_cached_inodes;
            let auto_split = config.auto_split;
            let wal_checkpoint_bytes = config.wal_checkpoint_bytes;
            let merge_timeout_ms = config.merge_timeout_ms;
            let cached_map = initial_map.clone().map(Arc::new);
            let lane_metrics = metrics.lane_writer(lane_id);

            let join = thread::Builder::new()
                .name(format!("lfsnode-lane-{lane_id}"))
                .spawn(move || {
                    reactor::pin_next_thread();
                    let wake = ArmedDoorbell::new(
                        doorbell,
                        Arc::clone(&ring),
                        lane::WAKE_USER_DATA,
                        lane::WAKE_CANCEL_USER_DATA,
                    );
                    let mut lane = LaneState {
                        id: node_id,
                        lane_id,
                        num_lanes,
                        lease_ttl_ms,
                        use_lsm,
                        max_cached_inodes,
                        auto_split,
                        wal_checkpoint_bytes,
                        merge_timeout_ms,
                        local_addr,
                        ring,
                        wake,
                        session,
                        incoming,
                        drain_buf: Vec::new(),
                        cnode_async,
                        cnode_completions: Vec::new(),
                        snode_async,
                        snode_completions: Vec::new(),
                        cached_map,
                        shards: BTreeMap::new(),
                        standby_shards: BTreeMap::new(),
                        fibers: HashMap::new(),
                        cnode_op_to_shard: HashMap::new(),
                        snode_fiber_op_to_shard: HashMap::new(),
                        shard_queues: HashMap::new(),
                        dirty_shards: VecDeque::new(),
                        dirty_shard_set: HashSet::new(),
                        dirty_auto_splits: VecDeque::new(),
                        wal_inflight_ops: HashMap::new(),
                        deferred_wal_completions: HashMap::new(),
                        inflight_dedupe: HashMap::new(),
                        dedupe: DedupeCache::new(DEDUPE_CACHE_CAP),
                        mesh,
                        fwd_drain_buf: Vec::new(),
                        ctrl_tx,
                        ctrl_rx,
                        lane_loads: vec![0u64; num_lanes],
                        metrics: lane_metrics,
                        logger: lane_log,
                        ops_total: 0,
                        last_load_report: Instant::now(),
                        last_metrics_flush: Instant::now(),
                        chunk_seq: 1,
                        seed_ms,
                        events: Vec::new(),
                    };
                    lane.run(&stop_clone);
                })?;
            joins.push(join);
        }

        metrics.inner().set_ready(true);
        lifecycle_log.info(
            now_ms().saturating_mul(1000),
            TAG_LIFECYCLE,
            0,
            0,
            config.id as i64,
            0,
            "lfsnode started",
        );

        Ok(LfsHandle {
            id: config.id,
            lane_addrs,
            metrics_addr,
            metrics,
            stop,
            doorbells,
            joins,
            ctrl_join: Some(ctrl_join),
            metrics_server,
            lifecycle_log: Some(lifecycle_log),
            logger: Some(logger),
        })
    }

    /// Spawn a server from an already-constructed `LfsServer`.
    pub fn start(self) -> io::Result<LfsHandle> {
        Self::spawn(self.config)
    }
}
